//! Shared IPC protocol types and path helpers for BetterFDM daemon, CLI, WebUI, and browser clients.

use std::path::PathBuf;

use betterfdm_core::engine::TransferProgress;
use betterfdm_core::pipeline::ExtractionMode;
use betterfdm_core::rules::{BandwidthScheduleEntry, RoutingRule};
use betterfdm_core::state::{AuditEvent, TransferStats};
use betterfdm_core::{CongestionProfile, HashAlgorithm, MirrorSpec, TransferId, TransferState};
use serde::{Deserialize, Serialize};

/// Wire protocol version for daemon/client IPC (v2 adds WebUI, rules, schedules, delta-sync, remote ZIP).
pub const PROTOCOL_VERSION: u32 = 2;

/// Default localhost/IPC port when TCP fallback is configured.
pub const DEFAULT_DAEMON_PORT: u16 = 47219;

/// Extraction mode DTO serialized across HTTP/JSON IPC.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExtractionModeDto {
    #[default]
    None,
    StreamTar,
    RemoteZip,
}

impl From<ExtractionModeDto> for ExtractionMode {
    fn from(value: ExtractionModeDto) -> Self {
        match value {
            ExtractionModeDto::None => Self::None,
            ExtractionModeDto::StreamTar => Self::StreamTar,
            ExtractionModeDto::RemoteZip => Self::RemoteZip,
        }
    }
}

/// Live mutable runtime configuration exposed via `/v2/config` and `DaemonStatus`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonRuntimeConfig {
    pub default_profile: CongestionProfile,
    pub global_max_rate_bps: Option<u64>,
    pub max_concurrent_transfers: usize,
    pub active_schedule: Option<String>,
}

/// Partial update payload for `PATCH /v2/config`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateDaemonConfigRequest {
    #[serde(default)]
    pub default_profile: Option<CongestionProfile>,
    #[serde(default)]
    pub global_max_rate_bps: Option<u64>,
    #[serde(default)]
    pub clear_global_max_rate: bool,
    #[serde(default)]
    pub max_concurrent_transfers: Option<usize>,
}

/// Health and runtime summary reported by `betterfdmd`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonStatus {
    pub protocol_version: u32,
    pub active_transfers: usize,
    pub queued_transfers: usize,
    #[serde(default)]
    pub default_profile: CongestionProfile,
    #[serde(default)]
    pub global_max_rate_bps: Option<u64>,
    #[serde(default)]
    pub max_concurrent_transfers: usize,
    #[serde(default)]
    pub active_schedule: Option<String>,
}

/// Status summary for an individual transfer returned by `/v1/transfers`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TransferSummary {
    pub id: TransferId,
    pub filename: String,
    #[serde(default)]
    pub primary_url: String,
    #[serde(default)]
    pub output_path: String,
    pub state: TransferState,
    pub bytes_downloaded: u64,
    pub total_bytes: Option<u64>,
    #[serde(default)]
    pub speed_bps: f64,
    #[serde(default)]
    pub active_connections: usize,
    #[serde(default)]
    pub queue_delay_ms: f64,
    #[serde(default)]
    pub priority: i32,
    #[serde(default)]
    pub delta_saved_bytes: u64,
}

/// Request payload to enqueue a new download (v1 + v2 delta-sync & rules extensions).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddTransferRequest {
    pub primary_url: String,
    #[serde(default)]
    pub mirrors: Vec<MirrorSpec>,
    #[serde(default)]
    pub headers: Vec<(String, String)>,
    #[serde(default)]
    pub output_dir: Option<String>,
    pub output_filename: Option<String>,
    #[serde(default)]
    pub congestion_profile: CongestionProfile,
    #[serde(default)]
    pub max_rate_bps: Option<u64>,
    #[serde(default)]
    pub expected_hash: Option<(HashAlgorithm, String)>,
    #[serde(default)]
    pub extraction_mode: ExtractionModeDto,
    #[serde(default)]
    pub priority: Option<i32>,
    #[serde(default)]
    pub delta_seed_path: Option<String>,
    #[serde(default)]
    pub delta_manifest: Option<String>,
    #[serde(default)]
    pub apply_rules: Option<bool>,
}

/// Response returned after successfully enqueueing a transfer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddTransferResponse {
    pub id: TransferId,
}

/// Request payload to update transfer metadata (`PATCH /v2/transfers/{id}`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateTransferRequest {
    #[serde(default)]
    pub priority: Option<i32>,
}

/// Request payload to resume a paused/crashed transfer with optional updated headers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeTransferRequest {
    #[serde(default)]
    pub headers: Vec<(String, String)>,
}

/// Request payload to refresh an expired URL or auth headers on a `NeedsAuthRefresh` transfer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthRefreshRequest {
    pub id: TransferId,
    pub updated_url: Option<String>,
    #[serde(default)]
    pub updated_headers: Vec<(String, String)>,
}

/// Request payload to enqueue a batch of URLs (`POST /v2/batch`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchEnqueueRequest {
    pub urls: Vec<String>,
    #[serde(default)]
    pub output_dir: Option<String>,
    #[serde(default)]
    pub headers: Vec<(String, String)>,
    #[serde(default)]
    pub congestion_profile: CongestionProfile,
    #[serde(default)]
    pub max_rate_bps: Option<u64>,
    #[serde(default)]
    pub priority: Option<i32>,
}

/// Response returned after batch enqueueing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchEnqueueResponse {
    pub ids: Vec<TransferId>,
    pub skipped: Vec<String>,
}

/// Request payload to import & enqueue a Metalink v4 document (`POST /v2/metalink`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetalinkImportRequest {
    /// Either a remote `http(s)://` `.meta4` URL or raw Metalink XML (`xml` field).
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub xml: Option<String>,
    #[serde(default)]
    pub headers: Vec<(String, String)>,
    #[serde(default)]
    pub output_dir: Option<String>,
    #[serde(default)]
    pub congestion_profile: CongestionProfile,
    #[serde(default)]
    pub max_rate_bps: Option<u64>,
}

/// Response returned after importing a Metalink v4 document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetalinkImportResponse {
    pub ids: Vec<TransferId>,
    pub filenames: Vec<String>,
}

/// Request payload to inspect a remote ZIP Central Directory via HTTP Range (`POST /v2/remote-zip/inspect`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteZipInspectRequest {
    pub url: String,
    #[serde(default)]
    pub headers: Vec<(String, String)>,
}

/// Single entry inside a remote ZIP archive.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteZipEntryDto {
    pub name: String,
    pub compressed_size: u64,
    pub uncompressed_size: u64,
    pub compression_method: u16,
}

/// Response returned by `POST /v2/remote-zip/inspect`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteZipInspectResponse {
    pub metadata_bytes_fetched: u64,
    pub entries: Vec<RemoteZipEntryDto>,
}

/// Request payload to selectively extract entries from a remote ZIP (`POST /v2/remote-zip/extract`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteZipExtractRequest {
    pub url: String,
    #[serde(default)]
    pub headers: Vec<(String, String)>,
    #[serde(default)]
    pub output_dir: Option<String>,
    /// Optional substring or exact entry names to extract (`None` & empty `entries` extracts all).
    #[serde(default)]
    pub pattern: Option<String>,
    #[serde(default)]
    pub entries: Vec<String>,
}

/// Response returned by `POST /v2/remote-zip/extract`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteZipExtractResponse {
    pub output_dir: String,
    pub extracted_files: Vec<String>,
    pub total_extracted_bytes: u64,
    pub range_bytes_fetched: u64,
}

/// Request payload to create a smart routing rule (`POST /v2/rules`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateRoutingRuleRequest {
    pub name: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub priority: i32,
    #[serde(default)]
    pub host_pattern: Option<String>,
    #[serde(default)]
    pub filename_pattern: Option<String>,
    #[serde(default)]
    pub url_pattern: Option<String>,
    #[serde(default)]
    pub target_subfolder: Option<String>,
    #[serde(default)]
    pub congestion_profile: Option<CongestionProfile>,
    #[serde(default)]
    pub max_rate_bps: Option<u64>,
    #[serde(default)]
    pub queue_priority: Option<i32>,
    #[serde(default)]
    pub extraction_mode: Option<String>,
}

impl From<CreateRoutingRuleRequest> for RoutingRule {
    fn from(req: CreateRoutingRuleRequest) -> Self {
        Self {
            id: 0,
            name: req.name,
            enabled: req.enabled,
            priority: req.priority,
            host_pattern: req.host_pattern,
            filename_pattern: req.filename_pattern,
            url_pattern: req.url_pattern,
            target_subfolder: req.target_subfolder,
            congestion_profile: req.congestion_profile,
            max_rate_bps: req.max_rate_bps,
            queue_priority: req.queue_priority,
            extraction_mode: req.extraction_mode,
        }
    }
}

/// Request payload to create a time-of-day bandwidth schedule (`POST /v2/schedules`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateScheduleRequest {
    pub name: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_all_days")]
    pub days_mask: u8,
    pub start_minute: u16,
    pub end_minute: u16,
    pub congestion_profile: CongestionProfile,
    #[serde(default)]
    pub global_max_rate_bps: Option<u64>,
}

impl From<CreateScheduleRequest> for BandwidthScheduleEntry {
    fn from(req: CreateScheduleRequest) -> Self {
        Self {
            id: 0,
            name: req.name,
            enabled: req.enabled,
            days_mask: req.days_mask,
            start_minute: req.start_minute,
            end_minute: req.end_minute,
            congestion_profile: req.congestion_profile,
            global_max_rate_bps: req.global_max_rate_bps,
        }
    }
}

const fn default_true() -> bool {
    true
}

const fn default_all_days() -> u8 {
    0x7F
}

/// Aggregate analytics + recent audit events returned by `GET /v2/stats`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonStatsResponse {
    pub stats: TransferStats,
    pub recent_events: Vec<AuditEvent>,
}

/// Generic success acknowledgment returned by control endpoints (`pause`, `resume`, `refresh`, `delete`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionResponse {
    pub ok: bool,
    pub message: String,
}

/// JSON error envelope returned by daemon HTTP endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorResponse {
    pub error: String,
}

/// Real-time events streamed over WebSocket `/v1/events`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DaemonEvent {
    Snapshot {
        transfers: Vec<TransferSummary>,
    },
    Progress(TransferProgress),
    StateChanged {
        id: TransferId,
        state: TransferState,
        message: Option<String>,
    },
    ConfigChanged(DaemonRuntimeConfig),
}

/// Constant-time byte-slice comparison for Bearer token verification.
#[must_use]
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Returns the per-user BetterFDM runtime data directory (SQLite WAL DB + auth token).
#[must_use]
pub fn default_data_dir() -> PathBuf {
    #[cfg(windows)]
    {
        if let Some(local) = std::env::var_os("LOCALAPPDATA") {
            return PathBuf::from(local).join("BetterFDM");
        }
        if let Some(profile) = std::env::var_os("USERPROFILE") {
            return PathBuf::from(profile)
                .join("AppData")
                .join("Local")
                .join("BetterFDM");
        }
    }
    #[cfg(not(windows))]
    {
        if let Some(xdg) = std::env::var_os("XDG_DATA_HOME") {
            return PathBuf::from(xdg).join("betterfdm");
        }
        if let Some(home) = std::env::var_os("HOME") {
            return PathBuf::from(home)
                .join(".local")
                .join("share")
                .join("betterfdm");
        }
    }
    PathBuf::from(".betterfdm")
}

/// Default file path where `betterfdmd` writes the local 256-bit Bearer token.
#[must_use]
pub fn default_token_path() -> PathBuf {
    default_data_dir().join("auth.token")
}

/// Default SQLite WAL database path used by the daemon/CLI when omitted.
#[must_use]
pub fn default_db_path() -> PathBuf {
    default_data_dir().join("state.db")
}

/// Formats the default local daemon HTTP base URL for `port`.
#[must_use]
pub fn default_daemon_url(port: u16) -> String {
    format!("http://127.0.0.1:{port}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protocol_constants_and_constant_time_eq_work() {
        assert_eq!(PROTOCOL_VERSION, 2);
        assert_ne!(DEFAULT_DAEMON_PORT, 0);
        assert!(constant_time_eq(b"secret-token-123", b"secret-token-123"));
        assert!(!constant_time_eq(b"secret-token-123", b"secret-token-124"));
        assert!(!constant_time_eq(b"short", b"longer"));
    }

    #[test]
    fn daemon_event_and_request_json_round_trip() {
        let req = AddTransferRequest {
            primary_url: "https://example.com/archive.tar.zst".to_owned(),
            mirrors: vec![MirrorSpec {
                url: "https://mirror.example.com/archive.tar.zst".to_owned(),
                priority: 1,
            }],
            headers: vec![("Authorization".to_owned(), "Bearer xyz".to_owned())],
            output_dir: Some("/tmp/out".to_owned()),
            output_filename: Some("archive.tar.zst".to_owned()),
            congestion_profile: CongestionProfile::Realtime,
            max_rate_bps: Some(1_048_576),
            expected_hash: Some((HashAlgorithm::Blake3, "a".repeat(64))),
            extraction_mode: ExtractionModeDto::StreamTar,
            priority: Some(10),
            delta_seed_path: Some("/tmp/old.bin".to_owned()),
            delta_manifest: Some("https://example.com/archive.bfdm-delta.json".to_owned()),
            apply_rules: Some(true),
        };
        let json = serde_json::to_string(&req).unwrap();
        let back: AddTransferRequest = serde_json::from_str(&json).unwrap();
        assert_eq!(req, back);

        let evt = DaemonEvent::StateChanged {
            id: TransferId(42),
            state: TransferState::Completed,
            message: Some("done".to_owned()),
        };
        let evt_json = serde_json::to_string(&evt).unwrap();
        assert!(evt_json.contains("\"type\":\"state_changed\""));
        let decoded: DaemonEvent = serde_json::from_str(&evt_json).unwrap();
        match decoded {
            DaemonEvent::StateChanged { id, state, message } => {
                assert_eq!(id, TransferId(42));
                assert_eq!(state, TransferState::Completed);
                assert_eq!(message.as_deref(), Some("done"));
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }
}
