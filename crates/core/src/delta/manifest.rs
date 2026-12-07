use std::fs::File;
use std::io::{BufReader, Read};
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::delta::fastcdc::{FastCdcConfig, MAX_FASTCDC_CHUNK_SIZE, stream_chunk_reader};
use crate::error::CoreError;
use crate::security::sanitize_filename;
use crate::storage::encode_hex;

/// Current version of the BetterFDM FastCDC delta manifest schema.
pub const DELTA_MANIFEST_VERSION: u32 = 1;

/// Safety cap on manifest chunk entries to prevent untrusted manifest OOM.
pub const MAX_MANIFEST_CHUNKS: usize = 2_000_000;

/// Single content-defined chunk record in a `DeltaManifest`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeltaChunkEntry {
    pub offset: u64,
    pub len: u32,
    pub blake3: String,
}

/// Versioned FastCDC + BLAKE3 manifest describing a remote artifact for HTTP Range delta-sync.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeltaManifest {
    pub version: u32,
    pub filename: String,
    pub total_bytes: u64,
    pub whole_file_blake3: String,
    pub chunk_config: FastCdcConfig,
    pub chunks: Vec<DeltaChunkEntry>,
}

impl DeltaManifest {
    /// Generates a `DeltaManifest` by streaming `path` through FastCDC + BLAKE3 (bounded RAM).
    pub fn from_file(path: &Path, cfg: FastCdcConfig) -> Result<Self, CoreError> {
        let raw_name = path
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or_else(|| CoreError::UnsafeFilename(path.display().to_string()))?;
        let safe_name = sanitize_filename(raw_name)?;
        let file = File::open(path)?;
        Self::from_reader(safe_name, BufReader::new(file), cfg)
    }

    /// Generates a `DeltaManifest` by streaming any `Read` source in a single pass.
    pub fn from_reader<R: Read>(
        filename: impl Into<String>,
        reader: R,
        cfg: FastCdcConfig,
    ) -> Result<Self, CoreError> {
        let safe_name = sanitize_filename(&filename.into())?;
        let mut chunks = Vec::new();
        let (total_bytes, whole_digest) = stream_chunk_reader(reader, cfg, |c| {
            if chunks.len() >= MAX_MANIFEST_CHUNKS {
                return Err(CoreError::Delta(format!(
                    "file exceeds maximum manifest chunk count ({MAX_MANIFEST_CHUNKS})"
                )));
            }
            let len_u32 = u32::try_from(c.len).map_err(|_| {
                CoreError::Delta(format!("chunk length {} exceeds u32::MAX", c.len))
            })?;
            chunks.push(DeltaChunkEntry {
                offset: c.offset,
                len: len_u32,
                blake3: encode_hex(&c.blake3),
            });
            Ok(())
        })?;

        let manifest = Self {
            version: DELTA_MANIFEST_VERSION,
            filename: safe_name,
            total_bytes,
            whole_file_blake3: encode_hex(&whole_digest),
            chunk_config: cfg,
            chunks,
        };
        manifest.validate()?;
        Ok(manifest)
    }

    /// Serializes this manifest to pretty-printed JSON.
    pub fn to_json_pretty(&self) -> Result<String, CoreError> {
        serde_json::to_string_pretty(self)
            .map_err(|e| CoreError::Delta(format!("failed to serialize delta manifest: {e}")))
    }

    /// Parses and strictly validates a JSON `DeltaManifest`.
    pub fn from_json(raw: &str) -> Result<Self, CoreError> {
        let manifest: Self = serde_json::from_str(raw)
            .map_err(|e| CoreError::Delta(format!("invalid delta manifest JSON: {e}")))?;
        manifest.validate()?;
        Ok(manifest)
    }

    /// Validates version, safe filename, FastCDC bounds, contiguous offsets, and hex digests.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.version != DELTA_MANIFEST_VERSION {
            return Err(CoreError::Delta(format!(
                "unsupported delta manifest version {} (expected {DELTA_MANIFEST_VERSION})",
                self.version
            )));
        }

        let sanitized = sanitize_filename(&self.filename)?;
        if sanitized != self.filename {
            return Err(CoreError::UnsafeFilename(self.filename.clone()));
        }

        self.chunk_config.validate()?;
        decode_blake3_hex(&self.whole_file_blake3)?;

        if self.chunks.len() > MAX_MANIFEST_CHUNKS {
            return Err(CoreError::Delta(format!(
                "delta manifest has {} chunks, exceeding safety limit {MAX_MANIFEST_CHUNKS}",
                self.chunks.len()
            )));
        }

        let max_allowed_chunk = self.chunk_config.max_size.min(MAX_FASTCDC_CHUNK_SIZE);
        let mut cursor = 0u64;
        for (idx, chunk) in self.chunks.iter().enumerate() {
            if chunk.len == 0 {
                return Err(CoreError::Delta(format!("chunk {idx} has zero length")));
            }
            if (chunk.len as usize) > max_allowed_chunk {
                return Err(CoreError::Delta(format!(
                    "chunk {idx} length {} exceeds max_size ({max_allowed_chunk})",
                    chunk.len
                )));
            }
            if chunk.offset != cursor {
                return Err(CoreError::Delta(format!(
                    "chunk {idx} offset {} is non-contiguous (expected {cursor})",
                    chunk.offset
                )));
            }
            decode_blake3_hex(&chunk.blake3)?;
            cursor = cursor.checked_add(u64::from(chunk.len)).ok_or_else(|| {
                CoreError::Delta("manifest total byte offset overflow".to_owned())
            })?;
        }

        if cursor != self.total_bytes {
            return Err(CoreError::Delta(format!(
                "manifest chunk sum ({cursor}) does not match total_bytes ({})",
                self.total_bytes
            )));
        }

        Ok(())
    }
}

/// Decodes a 64-character hex BLAKE3 digest into `[u8; 32]`.
pub fn decode_blake3_hex(hex: &str) -> Result<[u8; 32], CoreError> {
    if hex.len() != 64 {
        return Err(CoreError::Delta(format!(
            "invalid BLAKE3 digest length {} (expected 64 hex chars)",
            hex.len()
        )));
    }
    let mut out = [0u8; 32];
    for (slot, pair) in out.iter_mut().zip(hex.as_bytes().chunks_exact(2)) {
        let Some((&b0, &b1)) = pair.first().zip(pair.get(1)) else {
            return Err(CoreError::Delta("invalid BLAKE3 digest length".to_owned()));
        };
        let hi = hex_nibble(b0)?;
        let lo = hex_nibble(b1)?;
        *slot = (hi << 4) | lo;
    }
    Ok(out)
}

fn hex_nibble(b: u8) -> Result<u8, CoreError> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(CoreError::Delta(format!(
            "non-hex byte 0x{b:02x} in BLAKE3 digest"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_round_trip_and_validation() {
        let cfg = FastCdcConfig::new(256, 1024, 4096).unwrap();
        let data: Vec<u8> = (0..12_345u32)
            .map(|i| (i.wrapping_mul(31) & 0xFF) as u8)
            .collect();
        let manifest = DeltaManifest::from_reader("release.bin", data.as_slice(), cfg).unwrap();

        let json = manifest.to_json_pretty().unwrap();
        let parsed = DeltaManifest::from_json(&json).unwrap();
        assert_eq!(parsed, manifest);
        assert_eq!(parsed.total_bytes, data.len() as u64);

        // Reject tampered non-contiguous offset
        let mut bad = parsed.clone();
        bad.chunks[0].offset = 10;
        assert!(bad.validate().is_err());

        // Reject unsafe Windows reserved filename
        let mut bad_name = parsed.clone();
        bad_name.filename = "CON.txt".to_owned();
        assert!(bad_name.validate().is_err());

        // Reject chunk exceeding configured max_size (OOM defense)
        let mut bad_len = parsed;
        let oversize = (bad_len.chunk_config.max_size as u32) + 1;
        bad_len.chunks[0].len = oversize;
        bad_len.total_bytes = u64::from(oversize);
        bad_len.chunks.truncate(1);
        assert!(bad_len.validate().is_err());
    }
}
