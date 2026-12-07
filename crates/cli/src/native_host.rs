//! Chrome/Edge/Firefox Native Messaging host bridge (`betterfdm native-host`) (v2.0).
//!
//! Speaks the standard 4-byte little-endian length-prefixed JSON framing over stdio,
//! forwarding browser download handoffs and `NeedsAuthRefresh` updates to `betterfdmd`.

use std::io::{self, Read, Write};
use std::path::Path;

use betterfdm_core::{CongestionProfile, CoreError, TransferId};
use betterfdm_proto::{
    AddTransferRequest, AuthRefreshRequest, ExtractionModeDto, PROTOCOL_VERSION,
};
use serde::{Deserialize, Serialize};

use crate::client::DaemonClient;

/// Safety cap on incoming Native Messaging JSON frames (1 MiB, per Chrome specification).
pub const MAX_NATIVE_MSG_BYTES: usize = 1024 * 1024;

/// Request payload sent by the BetterFDM Manifest V3 browser extension.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum NativeRequest {
    Ping,
    Status,
    Add {
        url: String,
        #[serde(default)]
        filename: Option<String>,
        #[serde(default)]
        output_dir: Option<String>,
        #[serde(default)]
        headers: Vec<(String, String)>,
        #[serde(default)]
        profile: Option<CongestionProfile>,
    },
    Refresh {
        id: u64,
        #[serde(default)]
        url: Option<String>,
        #[serde(default)]
        headers: Vec<(String, String)>,
    },
}

/// JSON response frame returned to the browser extension.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct NativeResponse {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub protocol_version: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
}

/// Reads a single 4-byte LE length-prefixed JSON frame from `reader`.
/// Returns `Ok(None)` on clean 0-byte EOF, and an error on truncated length headers.
pub fn read_native_message<R: Read>(mut reader: R) -> Result<Option<Vec<u8>>, CoreError> {
    let mut len_buf = [0u8; 4];
    let first_read = loop {
        match reader.read(&mut len_buf[..1]) {
            Ok(n) => break n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(CoreError::Io(err)),
        }
    };
    if first_read == 0 {
        return Ok(None);
    }
    reader.read_exact(&mut len_buf[1..])?;

    let len = u32::from_le_bytes(len_buf) as usize;
    if len == 0 || len > MAX_NATIVE_MSG_BYTES {
        return Err(CoreError::Http(format!(
            "native messaging frame length {len} out of bounds (1..={MAX_NATIVE_MSG_BYTES})"
        )));
    }

    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload)?;
    Ok(Some(payload))
}

/// Writes a 4-byte LE length-prefixed JSON response frame to `writer`.
pub fn write_native_message<W: Write>(
    mut writer: W,
    resp: &NativeResponse,
) -> Result<(), CoreError> {
    let encoded = serde_json::to_vec(resp)
        .map_err(|e| CoreError::Http(format!("native messaging JSON encode failed: {e}")))?;
    if encoded.len() > MAX_NATIVE_MSG_BYTES {
        return Err(CoreError::Http(format!(
            "native messaging response exceeds Chrome 1 MiB limit ({} bytes)",
            encoded.len()
        )));
    }
    let len = u32::try_from(encoded.len())
        .map_err(|_| CoreError::Http("native messaging response exceeds u32::MAX".to_owned()))?;
    writer.write_all(&len.to_le_bytes())?;
    writer.write_all(&encoded)?;
    writer.flush()?;
    Ok(())
}

/// Runs the stdio Native Messaging loop without blocking Tokio worker threads until the browser closes the pipe.
pub async fn run_native_host(
    daemon_url: String,
    token: Option<String>,
    token_file: Option<&Path>,
) -> Result<(), CoreError> {
    loop {
        let maybe_raw = tokio::task::spawn_blocking(|| {
            let stdin = io::stdin();
            read_native_message(stdin.lock())
        })
        .await
        .map_err(|e| CoreError::Http(format!("native host stdin task failed: {e}")))??;

        let Some(raw) = maybe_raw else {
            break;
        };

        let response = match serde_json::from_slice::<NativeRequest>(&raw) {
            Ok(req) => handle_request(req, &daemon_url, token.clone(), token_file).await,
            Err(err) => NativeResponse {
                ok: false,
                protocol_version: Some(PROTOCOL_VERSION),
                id: None,
                message: Some(format!("invalid native request JSON: {err}")),
                data: None,
            },
        };

        tokio::task::spawn_blocking(move || {
            let stdout = io::stdout();
            write_native_message(stdout.lock(), &response)
        })
        .await
        .map_err(|e| CoreError::Http(format!("native host stdout task failed: {e}")))??;
    }

    Ok(())
}

async fn handle_request(
    req: NativeRequest,
    daemon_url: &str,
    token: Option<String>,
    token_file: Option<&Path>,
) -> NativeResponse {
    if matches!(req, NativeRequest::Ping) {
        return NativeResponse {
            ok: true,
            protocol_version: Some(PROTOCOL_VERSION),
            id: None,
            message: Some("betterfdm native-host ready".to_owned()),
            data: None,
        };
    }

    let client = match DaemonClient::connect_config(daemon_url.to_owned(), token, token_file) {
        Ok(c) => c,
        Err(err) => {
            return NativeResponse {
                ok: false,
                protocol_version: Some(PROTOCOL_VERSION),
                id: None,
                message: Some(err.to_string()),
                data: None,
            };
        }
    };

    match req {
        NativeRequest::Ping => unreachable!(),
        NativeRequest::Status => match client.health().await {
            Ok(status) => NativeResponse {
                ok: true,
                protocol_version: Some(status.protocol_version),
                id: None,
                message: Some("connected".to_owned()),
                data: serde_json::to_value(status).ok(),
            },
            Err(err) => err_resp(err),
        },
        NativeRequest::Add {
            url,
            filename,
            output_dir,
            headers,
            profile,
        } => {
            let add_req = AddTransferRequest {
                primary_url: url,
                mirrors: Vec::new(),
                headers,
                output_dir,
                output_filename: filename,
                congestion_profile: profile.unwrap_or_default(),
                max_rate_bps: None,
                expected_hash: None,
                extraction_mode: ExtractionModeDto::None,
                priority: None,
                delta_seed_path: None,
                delta_manifest: None,
                apply_rules: Some(true),
            };
            match client.add_transfer(&add_req).await {
                Ok(id) => NativeResponse {
                    ok: true,
                    protocol_version: Some(PROTOCOL_VERSION),
                    id: Some(id.0),
                    message: Some(format!("enqueued transfer #{id}")),
                    data: None,
                },
                Err(err) => err_resp(err),
            }
        }
        NativeRequest::Refresh { id, url, headers } => {
            let refresh_req = AuthRefreshRequest {
                id: TransferId(id),
                updated_url: url,
                updated_headers: headers,
            };
            match client.refresh_auth(&refresh_req).await {
                Ok(ack) => NativeResponse {
                    ok: ack.ok,
                    protocol_version: Some(PROTOCOL_VERSION),
                    id: Some(id),
                    message: Some(ack.message),
                    data: None,
                },
                Err(err) => err_resp(err),
            }
        }
    }
}

fn err_resp(err: CoreError) -> NativeResponse {
    NativeResponse {
        ok: false,
        protocol_version: Some(PROTOCOL_VERSION),
        id: None,
        message: Some(err.to_string()),
        data: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn native_messaging_framing_round_trip() {
        let resp = NativeResponse {
            ok: true,
            protocol_version: Some(PROTOCOL_VERSION),
            id: Some(7),
            message: Some("enqueued".to_owned()),
            data: None,
        };
        let mut wire = Vec::new();
        write_native_message(&mut wire, &resp).unwrap();

        let mut cursor = Cursor::new(wire);
        let raw = read_native_message(&mut cursor).unwrap().unwrap();
        let decoded: NativeResponse = serde_json::from_slice(&raw).unwrap();
        assert_eq!(decoded, resp);

        // Next read hits clean EOF -> Ok(None)
        assert!(read_native_message(&mut cursor).unwrap().is_none());

        // Truncated 2-byte header must error rather than silently returning EOF
        let mut truncated = Cursor::new(vec![0x01u8, 0x00]);
        assert!(read_native_message(&mut truncated).is_err());

        // Zero-length or oversized frame header must error
        let mut zero_len = Cursor::new(0u32.to_le_bytes().to_vec());
        assert!(read_native_message(&mut zero_len).is_err());
    }
}
