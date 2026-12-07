use std::collections::HashMap;
use std::path::Path;

use betterfdm_core::rules::{BandwidthScheduleEntry, RoutingRule};
use betterfdm_core::{CoreError, TransferId, TransferState};
use betterfdm_proto::{
    ActionResponse, AddTransferRequest, AddTransferResponse, AuthRefreshRequest,
    BatchEnqueueRequest, BatchEnqueueResponse, CreateRoutingRuleRequest, CreateScheduleRequest,
    DaemonEvent, DaemonRuntimeConfig, DaemonStatsResponse, DaemonStatus, ErrorResponse,
    MetalinkImportRequest, MetalinkImportResponse, ResumeTransferRequest, TransferSummary,
    UpdateDaemonConfigRequest, UpdateTransferRequest, default_token_path,
};
use futures_util::StreamExt;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use url::Url;

/// HTTP+WebSocket client for communicating with a running `betterfdmd` instance.
pub struct DaemonClient {
    http: reqwest::Client,
    base_url: String,
    token: String,
}

impl DaemonClient {
    /// Constructs a `DaemonClient`, resolving the Bearer token from `token_override` or disk.
    pub fn connect_config(
        base_url: String,
        token_override: Option<String>,
        token_file: Option<&Path>,
    ) -> Result<Self, CoreError> {
        let token = match token_override.filter(|s| !s.trim().is_empty()) {
            Some(t) => t.trim().to_owned(),
            None => {
                let path = token_file
                    .map(Path::to_path_buf)
                    .unwrap_or_else(default_token_path);
                let raw = std::fs::read_to_string(&path).map_err(|e| {
                    CoreError::Http(format!(
                        "could not read daemon token file {}: {e} (pass --token or start betterfdmd first)",
                        path.display()
                    ))
                })?;
                let trimmed = raw.trim().to_owned();
                if trimmed.is_empty() {
                    return Err(CoreError::Http(format!(
                        "daemon token file {} is empty",
                        path.display()
                    )));
                }
                trimmed
            }
        };

        let mut default_headers = HeaderMap::new();
        let auth_val = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|e| CoreError::Http(format!("invalid Bearer token format: {e}")))?;
        default_headers.insert(AUTHORIZATION, auth_val);

        let http = reqwest::Client::builder()
            .default_headers(default_headers)
            .build()
            .map_err(|e| CoreError::Http(format!("failed to create daemon client: {e}")))?;

        Ok(Self {
            http,
            base_url: base_url.trim_end_matches('/').to_owned(),
            token,
        })
    }

    pub async fn health(&self) -> Result<DaemonStatus, CoreError> {
        let url = format!("{}/v1/health", self.base_url);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon health check failed: {e}")))?;
        parse_json_response(resp).await
    }

    pub async fn list_transfers(&self) -> Result<Vec<TransferSummary>, CoreError> {
        let url = format!("{}/v1/transfers", self.base_url);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon list request failed: {e}")))?;
        parse_json_response(resp).await
    }

    pub async fn add_transfer(&self, req: &AddTransferRequest) -> Result<TransferId, CoreError> {
        let url = format!("{}/v1/transfers", self.base_url);
        let body = serde_json::to_vec(req)
            .map_err(|e| CoreError::Http(format!("failed serializing enqueue request: {e}")))?;
        let resp = self
            .http
            .post(&url)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon enqueue request failed: {e}")))?;
        let parsed: AddTransferResponse = parse_json_response(resp).await?;
        Ok(parsed.id)
    }

    pub async fn batch_enqueue(
        &self,
        req: &BatchEnqueueRequest,
    ) -> Result<BatchEnqueueResponse, CoreError> {
        let url = format!("{}/v2/batch", self.base_url);
        let body = serde_json::to_vec(req)
            .map_err(|e| CoreError::Http(format!("failed serializing batch request: {e}")))?;
        let resp = self
            .http
            .post(&url)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon batch request failed: {e}")))?;
        parse_json_response(resp).await
    }

    pub async fn import_metalink(
        &self,
        req: &MetalinkImportRequest,
    ) -> Result<MetalinkImportResponse, CoreError> {
        let url = format!("{}/v2/metalink", self.base_url);
        let body = serde_json::to_vec(req)
            .map_err(|e| CoreError::Http(format!("failed serializing metalink request: {e}")))?;
        let resp = self
            .http
            .post(&url)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon metalink request failed: {e}")))?;
        parse_json_response(resp).await
    }

    pub async fn pause(&self, id: TransferId) -> Result<ActionResponse, CoreError> {
        let url = format!("{}/v1/transfers/{}/pause", self.base_url, id.0);
        let resp = self
            .http
            .post(&url)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon pause request failed: {e}")))?;
        parse_json_response(resp).await
    }

    pub async fn pause_all(&self) -> Result<ActionResponse, CoreError> {
        let url = format!("{}/v2/transfers/pause-all", self.base_url);
        let resp = self
            .http
            .post(&url)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon pause-all request failed: {e}")))?;
        parse_json_response(resp).await
    }

    pub async fn resume_all(&self) -> Result<ActionResponse, CoreError> {
        let url = format!("{}/v2/transfers/resume-all", self.base_url);
        let resp = self
            .http
            .post(&url)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon resume-all request failed: {e}")))?;
        parse_json_response(resp).await
    }

    pub async fn update_transfer(
        &self,
        id: TransferId,
        req: &UpdateTransferRequest,
    ) -> Result<TransferSummary, CoreError> {
        let url = format!("{}/v2/transfers/{}", self.base_url, id.0);
        let body = serde_json::to_vec(req)
            .map_err(|e| CoreError::Http(format!("failed serializing update request: {e}")))?;
        let resp = self
            .http
            .patch(&url)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon update transfer failed: {e}")))?;
        parse_json_response(resp).await
    }

    pub async fn resume(
        &self,
        id: TransferId,
        headers: Vec<(String, String)>,
    ) -> Result<ActionResponse, CoreError> {
        let url = format!("{}/v1/transfers/{}/resume", self.base_url, id.0);
        let body = serde_json::to_vec(&ResumeTransferRequest { headers })
            .map_err(|e| CoreError::Http(format!("failed serializing resume request: {e}")))?;
        let resp = self
            .http
            .post(&url)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon resume request failed: {e}")))?;
        parse_json_response(resp).await
    }

    pub async fn refresh_auth(
        &self,
        req: &AuthRefreshRequest,
    ) -> Result<ActionResponse, CoreError> {
        let url = format!("{}/v1/transfers/{}/refresh", self.base_url, req.id.0);
        let body = serde_json::to_vec(req)
            .map_err(|e| CoreError::Http(format!("failed serializing refresh request: {e}")))?;
        let resp = self
            .http
            .post(&url)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon refresh request failed: {e}")))?;
        parse_json_response(resp).await
    }

    pub async fn remove(&self, id: TransferId) -> Result<ActionResponse, CoreError> {
        let url = format!("{}/v1/transfers/{}", self.base_url, id.0);
        let resp = self
            .http
            .delete(&url)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon remove request failed: {e}")))?;
        parse_json_response(resp).await
    }

    pub async fn get_config(&self) -> Result<DaemonRuntimeConfig, CoreError> {
        let url = format!("{}/v2/config", self.base_url);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon get config failed: {e}")))?;
        parse_json_response(resp).await
    }

    pub async fn update_config(
        &self,
        req: &UpdateDaemonConfigRequest,
    ) -> Result<DaemonRuntimeConfig, CoreError> {
        let url = format!("{}/v2/config", self.base_url);
        let body = serde_json::to_vec(req)
            .map_err(|e| CoreError::Http(format!("failed serializing config update: {e}")))?;
        let resp = self
            .http
            .patch(&url)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon config update failed: {e}")))?;
        parse_json_response(resp).await
    }

    pub async fn stats(&self) -> Result<DaemonStatsResponse, CoreError> {
        let url = format!("{}/v2/stats", self.base_url);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon stats request failed: {e}")))?;
        parse_json_response(resp).await
    }

    pub async fn list_rules(&self) -> Result<Vec<RoutingRule>, CoreError> {
        let url = format!("{}/v2/rules", self.base_url);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon list rules failed: {e}")))?;
        parse_json_response(resp).await
    }

    pub async fn create_rule(
        &self,
        req: &CreateRoutingRuleRequest,
    ) -> Result<RoutingRule, CoreError> {
        let url = format!("{}/v2/rules", self.base_url);
        let body = serde_json::to_vec(req)
            .map_err(|e| CoreError::Http(format!("failed serializing rule: {e}")))?;
        let resp = self
            .http
            .post(&url)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon create rule failed: {e}")))?;
        parse_json_response(resp).await
    }

    pub async fn delete_rule(&self, id: u64) -> Result<ActionResponse, CoreError> {
        let url = format!("{}/v2/rules/{id}", self.base_url);
        let resp = self
            .http
            .delete(&url)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon delete rule failed: {e}")))?;
        parse_json_response(resp).await
    }

    pub async fn list_schedules(&self) -> Result<Vec<BandwidthScheduleEntry>, CoreError> {
        let url = format!("{}/v2/schedules", self.base_url);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon list schedules failed: {e}")))?;
        parse_json_response(resp).await
    }

    pub async fn create_schedule(
        &self,
        req: &CreateScheduleRequest,
    ) -> Result<BandwidthScheduleEntry, CoreError> {
        let url = format!("{}/v2/schedules", self.base_url);
        let body = serde_json::to_vec(req)
            .map_err(|e| CoreError::Http(format!("failed serializing schedule: {e}")))?;
        let resp = self
            .http
            .post(&url)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon create schedule failed: {e}")))?;
        parse_json_response(resp).await
    }

    pub async fn delete_schedule(&self, id: u64) -> Result<ActionResponse, CoreError> {
        let url = format!("{}/v2/schedules/{id}", self.base_url);
        let resp = self
            .http
            .delete(&url)
            .send()
            .await
            .map_err(|e| CoreError::Http(format!("daemon delete schedule failed: {e}")))?;
        parse_json_response(resp).await
    }

    /// Streams live `DaemonEvent` updates over WebSocket until `cancel` or server disconnect.
    pub async fn watch_events(&self, mut cancel: watch::Receiver<bool>) -> Result<(), CoreError> {
        let ws_url = build_ws_events_url(&self.base_url, &self.token)?;
        let (mut ws_stream, _) = tokio_tungstenite::connect_async(ws_url.as_str())
            .await
            .map_err(|e| CoreError::Http(format!("WebSocket connect failed: {e}")))?;

        let mut names: HashMap<TransferId, String> = HashMap::new();

        loop {
            tokio::select! {
                biased;
                _ = cancel.changed() => {
                    if *cancel.borrow() {
                        break;
                    }
                }
                msg = ws_stream.next() => {
                    let Some(frame_res) = msg else {
                        break;
                    };
                    let frame = frame_res.map_err(|e| CoreError::Http(format!("WebSocket error: {e}")))?;
                    match frame {
                        Message::Text(txt) => {
                            if let Ok(event) = serde_json::from_str::<DaemonEvent>(txt.as_ref()) {
                                match event {
                                    DaemonEvent::Snapshot { transfers } => {
                                        if transfers.is_empty() {
                                            println!("No transfers in daemon queue.");
                                        }
                                        for t in transfers {
                                            names.insert(t.id, t.filename.clone());
                                            print_summary_line(&t);
                                        }
                                    }
                                    DaemonEvent::Progress(p) => {
                                        let label = names
                                            .get(&p.id)
                                            .map_or("transfer", String::as_str);
                                        let pct = match p.total_bytes {
                                            Some(tot) if tot > 0 => format!("{:.1}%", (p.bytes_downloaded as f64 / tot as f64) * 100.0),
                                            _ => format!("{} B", p.bytes_downloaded),
                                        };
                                        let mbps = p.speed_bps / (1024.0 * 1024.0);
                                        println!(
                                            "[#{} {}] {} | {:.2} MB/s | {} conns | stolen: {} | rtt+{:.1}ms",
                                            p.id, label, pct, mbps, p.active_connections, p.stolen_chunks, p.queue_delay_ms
                                        );
                                    }
                                    DaemonEvent::StateChanged { id, state, message } => {
                                        let suffix = message.map_or(String::new(), |m| format!(" ({m})"));
                                        println!("[#{id}] state -> {state}{suffix}");
                                        if matches!(state, TransferState::NeedsAuthRefresh) {
                                            println!("Hint: run `betterfdm refresh {id} --url <NEW_URL>` to supply fresh auth.");
                                        }
                                    }
                                    DaemonEvent::ConfigChanged(cfg) => {
                                        println!(
                                            "[daemon] config -> profile: {:?} | global_cap: {:?} | max_concurrent: {} | schedule: {}",
                                            cfg.default_profile,
                                            cfg.global_max_rate_bps,
                                            cfg.max_concurrent_transfers,
                                            cfg.active_schedule.as_deref().unwrap_or("none")
                                        );
                                    }
                                }
                            }
                        }
                        Message::Close(_) => break,
                        _ => {}
                    }
                }
            }
        }

        Ok(())
    }
}

/// Prints a formatted summary table for `betterfdm status`.
pub fn print_transfers_table(status: &DaemonStatus, transfers: &[TransferSummary]) {
    let cap_label = status.global_max_rate_bps.map_or_else(
        || "unlimited".to_owned(),
        |bps| format!("{:.2} MB/s", bps as f64 / (1024.0 * 1024.0)),
    );
    println!(
        "betterfdmd (IPC v{}) — profile: {:?}, global cap: {cap_label}, active: {}, queued: {}, total: {}",
        status.protocol_version,
        status.default_profile,
        status.active_transfers,
        status.queued_transfers,
        transfers.len()
    );
    if let Some(ref sched) = status.active_schedule {
        println!("Active schedule: {sched}");
    }
    if transfers.is_empty() {
        println!("(no transfers)");
        return;
    }
    println!(
        "{:<5} {:<18} {:<26} {:<18} {:<10} {:<6} {:<5}",
        "ID", "STATE", "FILENAME", "PROGRESS", "SPEED", "CONNS", "PRIO"
    );
    for t in transfers {
        print_summary_line(t);
    }
}

fn print_summary_line(t: &TransferSummary) {
    let prog = match t.total_bytes {
        Some(tot) if tot > 0 => {
            let pct = (t.bytes_downloaded as f64 / tot as f64) * 100.0;
            format!("{pct:5.1}% ({}/{})", t.bytes_downloaded, tot)
        }
        _ => format!("{} B", t.bytes_downloaded),
    };
    let speed = format!("{:.2} MB/s", t.speed_bps / (1024.0 * 1024.0));
    println!(
        "{:<5} {:<18} {:<26} {:<18} {:<10} {:<6} {:<5}",
        t.id,
        t.state.to_string(),
        truncate_label(&t.filename, 26),
        prog,
        speed,
        t.active_connections,
        t.priority
    );
}

fn truncate_label(s: &str, max_chars: usize) -> String {
    let count = s.chars().count();
    if count <= max_chars {
        s.to_owned()
    } else {
        let mut out: String = s.chars().take(max_chars.saturating_sub(3)).collect();
        out.push_str("...");
        out
    }
}

fn build_ws_events_url(base_http: &str, token: &str) -> Result<Url, CoreError> {
    let mut url = Url::parse(base_http).map_err(|_| CoreError::InvalidUrl(base_http.to_owned()))?;
    let ws_scheme = match url.scheme() {
        "http" => "ws",
        "https" => "wss",
        other => {
            return Err(CoreError::InvalidUrl(format!(
                "unsupported scheme {other:?} for daemon WebSocket"
            )));
        }
    };
    url.set_scheme(ws_scheme)
        .map_err(|()| CoreError::InvalidUrl(base_http.to_owned()))?;
    url.set_path("/v1/events");
    url.query_pairs_mut().append_pair("token", token);
    Ok(url)
}

async fn parse_json_response<T: serde::de::DeserializeOwned>(
    resp: reqwest::Response,
) -> Result<T, CoreError> {
    let status = resp.status();
    let body = resp
        .text()
        .await
        .map_err(|e| CoreError::Http(format!("failed reading daemon response: {e}")))?;

    if !status.is_success() {
        if let Ok(err) = serde_json::from_str::<ErrorResponse>(&body) {
            return Err(CoreError::Http(format!(
                "daemon HTTP {status}: {}",
                err.error
            )));
        }
        return Err(CoreError::Http(format!("daemon HTTP {status}: {body}")));
    }

    serde_json::from_str::<T>(&body)
        .map_err(|e| CoreError::Http(format!("invalid JSON from daemon: {e}")))
}
