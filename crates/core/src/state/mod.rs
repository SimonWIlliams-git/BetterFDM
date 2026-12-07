use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::error::CoreError;
use crate::rules::{BandwidthScheduleEntry, RoutingRule};
use crate::storage::ExpectedHash;
use crate::types::{
    ByteRange, CongestionProfile, HashAlgorithm, MirrorSpec, TransferId, TransferState,
};

/// Configuration for crash-safe SQLite WAL transfer persistence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistenceConfig {
    pub db_path: PathBuf,
    pub wal_mode: bool,
}

impl Default for PersistenceConfig {
    fn default() -> Self {
        Self {
            db_path: PathBuf::from("betterfdm.db"),
            wal_mode: true,
        }
    }
}

/// Persistent metadata and progress record for a transfer job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferRecord {
    pub id: TransferId,
    pub primary_url: String,
    pub mirrors: Vec<MirrorSpec>,
    pub output_path: PathBuf,
    pub part_path: PathBuf,
    pub state: TransferState,
    pub total_bytes: Option<u64>,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub completed_ranges: Vec<ByteRange>,
    pub expected_hash: Option<ExpectedHash>,
    pub priority: i32,
    pub delta_saved_bytes: u64,
}

/// Persistent audit/activity log entry stored in SQLite WAL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEvent {
    pub id: u64,
    pub transfer_id: Option<TransferId>,
    pub event_type: String,
    pub message: String,
    pub created_at: i64,
}

/// Aggregate transfer analytics computed from the SQLite WAL database.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct TransferStats {
    pub total_transfers: usize,
    pub completed_transfers: usize,
    pub failed_transfers: usize,
    pub active_transfers: usize,
    pub queued_transfers: usize,
    pub total_downloaded_bytes: u64,
    pub total_delta_saved_bytes: u64,
}

/// Sorts and merges overlapping or adjacent byte ranges into a canonical minimal set.
#[must_use]
pub fn coalesce_ranges(ranges: &[ByteRange]) -> Vec<ByteRange> {
    let mut non_empty: Vec<ByteRange> = ranges.iter().copied().filter(|r| !r.is_empty()).collect();
    non_empty.sort_by_key(|r| (r.start(), r.end()));

    let mut merged: Vec<ByteRange> = Vec::with_capacity(non_empty.len());
    for r in non_empty {
        if let Some(last) = merged.last_mut()
            && r.start() <= last.end()
        {
            let new_end = last.end().max(r.end());
            *last = ByteRange::new(last.start(), new_end).expect("merged bounds stay valid");
            continue;
        }
        merged.push(r);
    }
    merged
}

/// Computes remaining `[start, end)` gaps within `[0, total_bytes)` not covered by `completed`.
#[must_use]
pub fn missing_ranges(total_bytes: u64, completed: &[ByteRange]) -> Vec<ByteRange> {
    if total_bytes == 0 {
        return Vec::new();
    }

    let merged = coalesce_ranges(completed);
    let mut missing = Vec::new();
    let mut cursor = 0u64;

    for r in merged {
        let start = r.start().min(total_bytes);
        let end = r.end().min(total_bytes);
        if start > cursor {
            missing.push(ByteRange::new(cursor, start).expect("start > cursor"));
        }
        cursor = cursor.max(end);
        if cursor >= total_bytes {
            break;
        }
    }

    if cursor < total_bytes {
        missing.push(ByteRange::new(cursor, total_bytes).expect("cursor < total_bytes"));
    }

    missing
}

/// Returns total unique bytes covered by `completed`.
#[must_use]
pub fn total_completed_bytes(completed: &[ByteRange]) -> u64 {
    coalesce_ranges(completed)
        .into_iter()
        .map(|r| r.len())
        .sum()
}

fn hash_algo_to_str(algo: HashAlgorithm) -> &'static str {
    match algo {
        HashAlgorithm::Blake3 => "blake3",
        HashAlgorithm::Sha256 => "sha256",
    }
}

fn str_to_hash_algo(s: &str) -> Result<HashAlgorithm, CoreError> {
    match s {
        "blake3" => Ok(HashAlgorithm::Blake3),
        "sha256" => Ok(HashAlgorithm::Sha256),
        other => Err(CoreError::Database(format!(
            "unknown hash algorithm: {other}"
        ))),
    }
}

fn state_to_str(state: TransferState) -> &'static str {
    match state {
        TransferState::Queued => "queued",
        TransferState::Probing => "probing",
        TransferState::Running => "running",
        TransferState::Paused => "paused",
        TransferState::NeedsAuthRefresh => "needs_auth_refresh",
        TransferState::Verifying => "verifying",
        TransferState::Completed => "completed",
        TransferState::Failed => "failed",
    }
}

fn str_to_state(s: &str) -> Result<TransferState, CoreError> {
    match s {
        "queued" => Ok(TransferState::Queued),
        "probing" => Ok(TransferState::Probing),
        "running" => Ok(TransferState::Running),
        "paused" => Ok(TransferState::Paused),
        "needs_auth_refresh" => Ok(TransferState::NeedsAuthRefresh),
        "verifying" => Ok(TransferState::Verifying),
        "completed" => Ok(TransferState::Completed),
        "failed" => Ok(TransferState::Failed),
        other => Err(CoreError::Database(format!(
            "unknown transfer state: {other}"
        ))),
    }
}

fn profile_to_str(profile: CongestionProfile) -> &'static str {
    match profile {
        CongestionProfile::FullThrottle => "full_throttle",
        CongestionProfile::Balanced => "balanced",
        CongestionProfile::Realtime => "realtime",
    }
}

fn str_to_profile(s: &str) -> Result<CongestionProfile, CoreError> {
    match s {
        "full_throttle" => Ok(CongestionProfile::FullThrottle),
        "balanced" => Ok(CongestionProfile::Balanced),
        "realtime" => Ok(CongestionProfile::Realtime),
        other => Err(CoreError::Database(format!(
            "unknown congestion profile: {other}"
        ))),
    }
}

/// Crash-safe SQLite WAL persistence store for transfer state and completed byte ranges.
#[derive(Clone)]
pub struct StateStore {
    conn: Arc<Mutex<Connection>>,
}

impl StateStore {
    /// Opens or creates a SQLite database at `cfg.db_path`.
    pub fn open(cfg: &PersistenceConfig) -> Result<Self, CoreError> {
        if let Some(parent) = cfg.db_path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(&cfg.db_path)?;
        Self::init_connection(conn, cfg.wal_mode)
    }

    /// Creates an isolated in-memory SQLite database (primarily for tests).
    pub fn open_in_memory() -> Result<Self, CoreError> {
        let conn = Connection::open_in_memory()?;
        Self::init_connection(conn, false)
    }

    fn init_connection(conn: Connection, wal_mode: bool) -> Result<Self, CoreError> {
        if wal_mode {
            conn.pragma_update(None, "journal_mode", "WAL")?;
        }
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "busy_timeout", 5000)?;

        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS transfers (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                primary_url TEXT NOT NULL,
                mirrors_json TEXT NOT NULL,
                output_path TEXT NOT NULL,
                part_path TEXT NOT NULL,
                state TEXT NOT NULL,
                total_bytes INTEGER,
                etag TEXT,
                last_modified TEXT,
                completed_ranges_json TEXT NOT NULL,
                expected_hash_algo TEXT,
                expected_hash_hex TEXT,
                priority INTEGER NOT NULL DEFAULT 0,
                delta_saved_bytes INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL DEFAULT (unixepoch()),
                updated_at INTEGER NOT NULL DEFAULT (unixepoch())
            );
            CREATE TABLE IF NOT EXISTS routing_rules (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                enabled INTEGER NOT NULL DEFAULT 1,
                priority INTEGER NOT NULL DEFAULT 0,
                host_pattern TEXT,
                filename_pattern TEXT,
                url_pattern TEXT,
                target_subfolder TEXT,
                congestion_profile TEXT,
                max_rate_bps INTEGER,
                queue_priority INTEGER,
                extraction_mode TEXT,
                created_at INTEGER NOT NULL DEFAULT (unixepoch())
            );
            CREATE TABLE IF NOT EXISTS bandwidth_schedules (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                enabled INTEGER NOT NULL DEFAULT 1,
                days_mask INTEGER NOT NULL DEFAULT 127,
                start_minute INTEGER NOT NULL,
                end_minute INTEGER NOT NULL,
                congestion_profile TEXT NOT NULL,
                global_max_rate_bps INTEGER,
                created_at INTEGER NOT NULL DEFAULT (unixepoch())
            );
            CREATE TABLE IF NOT EXISTS transfer_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                transfer_id INTEGER,
                event_type TEXT NOT NULL,
                message TEXT NOT NULL,
                created_at INTEGER NOT NULL DEFAULT (unixepoch())
            );",
        )?;

        // Idempotent migrations for databases created in earlier versions.
        let mut stmt = conn.prepare("PRAGMA table_info(transfers)")?;
        let existing_cols: Vec<String> = stmt
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<Result<Vec<_>, _>>()?;
        drop(stmt);
        if !existing_cols.iter().any(|c| c == "expected_hash_algo") {
            conn.execute(
                "ALTER TABLE transfers ADD COLUMN expected_hash_algo TEXT",
                [],
            )?;
        }
        if !existing_cols.iter().any(|c| c == "expected_hash_hex") {
            conn.execute(
                "ALTER TABLE transfers ADD COLUMN expected_hash_hex TEXT",
                [],
            )?;
        }
        if !existing_cols.iter().any(|c| c == "priority") {
            conn.execute(
                "ALTER TABLE transfers ADD COLUMN priority INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        if !existing_cols.iter().any(|c| c == "delta_saved_bytes") {
            conn.execute(
                "ALTER TABLE transfers ADD COLUMN delta_saved_bytes INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    fn lock_conn(&self) -> Result<std::sync::MutexGuard<'_, Connection>, CoreError> {
        self.conn
            .lock()
            .map_err(|_| CoreError::Database("sqlite mutex poisoned".to_owned()))
    }

    /// Inserts a new transfer in `Queued` state and returns its persisted `TransferRecord`.
    pub fn create_transfer(
        &self,
        primary_url: &str,
        mirrors: &[MirrorSpec],
        output_path: &Path,
        part_path: &Path,
    ) -> Result<TransferRecord, CoreError> {
        let mirrors_json =
            serde_json::to_string(mirrors).map_err(|e| CoreError::Database(e.to_string()))?;
        let ranges_json = "[]";
        let out_str = output_path.to_string_lossy().into_owned();
        let part_str = part_path.to_string_lossy().into_owned();

        let id = {
            let conn = self.lock_conn()?;
            conn.execute(
                "INSERT INTO transfers (
                    primary_url, mirrors_json, output_path, part_path, state, completed_ranges_json
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    primary_url,
                    mirrors_json,
                    out_str,
                    part_str,
                    state_to_str(TransferState::Queued),
                    ranges_json
                ],
            )?;
            let raw_id = conn.last_insert_rowid();
            u64::try_from(raw_id)
                .map_err(|_| CoreError::Database(format!("negative rowid: {raw_id}")))?
        };

        self.load_transfer(TransferId(id))
    }

    /// Loads a transfer record by ID.
    pub fn load_transfer(&self, id: TransferId) -> Result<TransferRecord, CoreError> {
        let conn = self.lock_conn()?;
        let row_id = i64::try_from(id.0)
            .map_err(|_| CoreError::Database(format!("transfer id out of range: {}", id.0)))?;

        conn.query_row(
            "SELECT id, primary_url, mirrors_json, output_path, part_path, state,
                    total_bytes, etag, last_modified, completed_ranges_json,
                    expected_hash_algo, expected_hash_hex, priority, delta_saved_bytes
             FROM transfers WHERE id = ?1",
            params![row_id],
            row_to_record,
        )
        .optional()?
        .ok_or_else(|| CoreError::Database(format!("transfer {id} not found")))?
    }

    /// Lists all transfers ordered by priority descending, then ID ascending.
    pub fn list_transfers(&self) -> Result<Vec<TransferRecord>, CoreError> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT id, primary_url, mirrors_json, output_path, part_path, state,
                    total_bytes, etag, last_modified, completed_ranges_json,
                    expected_hash_algo, expected_hash_hex, priority, delta_saved_bytes
             FROM transfers ORDER BY priority DESC, id ASC",
        )?;
        let rows = stmt.query_map([], row_to_record)?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item??);
        }
        Ok(out)
    }

    /// Validates and persists a transfer state transition.
    pub fn transition_state(&self, id: TransferId, next: TransferState) -> Result<(), CoreError> {
        let conn = self.lock_conn()?;
        let row_id = i64::try_from(id.0)
            .map_err(|_| CoreError::Database(format!("transfer id out of range: {}", id.0)))?;

        let current_str: String = conn
            .query_row(
                "SELECT state FROM transfers WHERE id = ?1",
                params![row_id],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(|| CoreError::Database(format!("transfer {id} not found")))?;

        let current = str_to_state(&current_str)?;
        if current != next && !current.can_transition_to(next) {
            return Err(CoreError::InvalidStateTransition {
                from: current,
                to: next,
            });
        }

        conn.execute(
            "UPDATE transfers SET state = ?1, updated_at = unixepoch() WHERE id = ?2",
            params![state_to_str(next), row_id],
        )?;
        Ok(())
    }

    /// Updates probed remote metadata (`total_bytes`, `etag`, `last_modified`).
    pub fn update_metadata(
        &self,
        id: TransferId,
        total_bytes: Option<u64>,
        etag: Option<&str>,
        last_modified: Option<&str>,
    ) -> Result<(), CoreError> {
        let conn = self.lock_conn()?;
        let row_id = i64::try_from(id.0)
            .map_err(|_| CoreError::Database(format!("transfer id out of range: {}", id.0)))?;
        let total_i64 = total_bytes
            .map(i64::try_from)
            .transpose()
            .map_err(|_| CoreError::Database("total_bytes exceeds i64::MAX".to_owned()))?;

        let changed = conn.execute(
            "UPDATE transfers
             SET total_bytes = ?1, etag = ?2, last_modified = ?3, updated_at = unixepoch()
             WHERE id = ?4",
            params![total_i64, etag, last_modified, row_id],
        )?;
        if changed == 0 {
            return Err(CoreError::Database(format!("transfer {id} not found")));
        }
        Ok(())
    }

    /// Coalesces and persists completed byte ranges.
    pub fn save_completed_ranges(
        &self,
        id: TransferId,
        ranges: &[ByteRange],
    ) -> Result<(), CoreError> {
        let coalesced = coalesce_ranges(ranges);
        let json =
            serde_json::to_string(&coalesced).map_err(|e| CoreError::Database(e.to_string()))?;
        let conn = self.lock_conn()?;
        let row_id = i64::try_from(id.0)
            .map_err(|_| CoreError::Database(format!("transfer id out of range: {}", id.0)))?;

        let changed = conn.execute(
            "UPDATE transfers
             SET completed_ranges_json = ?1, updated_at = unixepoch()
             WHERE id = ?2",
            params![json, row_id],
        )?;
        if changed == 0 {
            return Err(CoreError::Database(format!("transfer {id} not found")));
        }
        Ok(())
    }

    /// Updates `primary_url` and `mirrors` (e.g. after `NeedsAuthRefresh`).
    pub fn update_sources(
        &self,
        id: TransferId,
        primary_url: &str,
        mirrors: &[MirrorSpec],
    ) -> Result<(), CoreError> {
        let mirrors_json =
            serde_json::to_string(mirrors).map_err(|e| CoreError::Database(e.to_string()))?;
        let conn = self.lock_conn()?;
        let row_id = i64::try_from(id.0)
            .map_err(|_| CoreError::Database(format!("transfer id out of range: {}", id.0)))?;

        let changed = conn.execute(
            "UPDATE transfers
             SET primary_url = ?1, mirrors_json = ?2, updated_at = unixepoch()
             WHERE id = ?3",
            params![primary_url, mirrors_json, row_id],
        )?;
        if changed == 0 {
            return Err(CoreError::Database(format!("transfer {id} not found")));
        }
        Ok(())
    }

    /// Persists or clears the expected cryptographic checksum for a transfer.
    pub fn set_expected_hash(
        &self,
        id: TransferId,
        expected: Option<&ExpectedHash>,
    ) -> Result<(), CoreError> {
        let conn = self.lock_conn()?;
        let row_id = i64::try_from(id.0)
            .map_err(|_| CoreError::Database(format!("transfer id out of range: {}", id.0)))?;
        let (algo, hex) = match expected {
            Some(h) => (
                Some(hash_algo_to_str(h.algorithm)),
                Some(h.hex_digest.as_str()),
            ),
            None => (None, None),
        };
        let changed = conn.execute(
            "UPDATE transfers
             SET expected_hash_algo = ?1, expected_hash_hex = ?2, updated_at = unixepoch()
             WHERE id = ?3",
            params![algo, hex, row_id],
        )?;
        if changed == 0 {
            return Err(CoreError::Database(format!("transfer {id} not found")));
        }
        Ok(())
    }

    /// Updates the resolved destination `output_path` and staging `part_path` for an existing record.
    pub fn update_paths(
        &self,
        id: TransferId,
        output_path: &Path,
        part_path: &Path,
    ) -> Result<(), CoreError> {
        let conn = self.lock_conn()?;
        let row_id = i64::try_from(id.0)
            .map_err(|_| CoreError::Database(format!("transfer id out of range: {}", id.0)))?;
        let out_str = output_path.to_string_lossy().into_owned();
        let part_str = part_path.to_string_lossy().into_owned();
        let changed = conn.execute(
            "UPDATE transfers
             SET output_path = ?1, part_path = ?2, updated_at = unixepoch()
             WHERE id = ?3",
            params![out_str, part_str, row_id],
        )?;
        if changed == 0 {
            return Err(CoreError::Database(format!("transfer {id} not found")));
        }
        Ok(())
    }

    /// Deletes a transfer record by ID.
    pub fn delete_transfer(&self, id: TransferId) -> Result<(), CoreError> {
        let conn = self.lock_conn()?;
        let row_id = i64::try_from(id.0)
            .map_err(|_| CoreError::Database(format!("transfer id out of range: {}", id.0)))?;
        let changed = conn.execute("DELETE FROM transfers WHERE id = ?1", params![row_id])?;
        if changed == 0 {
            return Err(CoreError::Database(format!("transfer {id} not found")));
        }
        Ok(())
    }

    /// Updates a transfer's queue priority (higher value = higher priority).
    pub fn set_priority(&self, id: TransferId, priority: i32) -> Result<(), CoreError> {
        let conn = self.lock_conn()?;
        let row_id = i64::try_from(id.0)
            .map_err(|_| CoreError::Database(format!("transfer id out of range: {}", id.0)))?;
        let changed = conn.execute(
            "UPDATE transfers SET priority = ?1, updated_at = unixepoch() WHERE id = ?2",
            params![priority, row_id],
        )?;
        if changed == 0 {
            return Err(CoreError::Database(format!("transfer {id} not found")));
        }
        Ok(())
    }

    /// Persists bytes saved via FastCDC delta-sync for analytics.
    pub fn set_delta_saved_bytes(&self, id: TransferId, saved_bytes: u64) -> Result<(), CoreError> {
        let conn = self.lock_conn()?;
        let row_id = i64::try_from(id.0)
            .map_err(|_| CoreError::Database(format!("transfer id out of range: {}", id.0)))?;
        let saved_i64 = i64::try_from(saved_bytes)
            .map_err(|_| CoreError::Database("delta_saved_bytes exceeds i64::MAX".to_owned()))?;
        let changed = conn.execute(
            "UPDATE transfers SET delta_saved_bytes = ?1, updated_at = unixepoch() WHERE id = ?2",
            params![saved_i64, row_id],
        )?;
        if changed == 0 {
            return Err(CoreError::Database(format!("transfer {id} not found")));
        }
        Ok(())
    }

    /// Transitions any transfers left in `queued`, `probing`, `running`, or `verifying`
    /// after an unclean daemon exit safely into `paused`, returning recovered transfer IDs.
    pub fn recover_interrupted_transfers(&self) -> Result<Vec<TransferId>, CoreError> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT id FROM transfers WHERE state IN ('queued', 'probing', 'running', 'verifying') ORDER BY priority DESC, id ASC",
        )?;
        let ids: Vec<TransferId> = stmt
            .query_map([], |r| r.get::<_, i64>(0))?
            .filter_map(Result::ok)
            .filter_map(|raw| u64::try_from(raw).ok().map(TransferId))
            .collect();
        drop(stmt);

        if !ids.is_empty() {
            conn.execute(
                "UPDATE transfers SET state = 'paused', updated_at = unixepoch()
                 WHERE state IN ('queued', 'probing', 'running', 'verifying')",
                [],
            )?;
        }
        Ok(ids)
    }

    /// Creates and persists a new smart routing rule.
    pub fn create_routing_rule(&self, mut rule: RoutingRule) -> Result<RoutingRule, CoreError> {
        rule.validate()?;
        let conn = self.lock_conn()?;
        let profile_str = rule.congestion_profile.map(profile_to_str);
        let rate_i64 = rule
            .max_rate_bps
            .map(i64::try_from)
            .transpose()
            .map_err(|_| CoreError::Database("max_rate_bps exceeds i64::MAX".to_owned()))?;
        conn.execute(
            "INSERT INTO routing_rules (
                name, enabled, priority, host_pattern, filename_pattern, url_pattern,
                target_subfolder, congestion_profile, max_rate_bps, queue_priority, extraction_mode
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                rule.name,
                i32::from(rule.enabled),
                rule.priority,
                rule.host_pattern,
                rule.filename_pattern,
                rule.url_pattern,
                rule.target_subfolder,
                profile_str,
                rate_i64,
                rule.queue_priority,
                rule.extraction_mode
            ],
        )?;
        let raw_id = conn.last_insert_rowid();
        rule.id = u64::try_from(raw_id)
            .map_err(|_| CoreError::Database(format!("negative rule id: {raw_id}")))?;
        Ok(rule)
    }

    /// Lists all routing rules ordered by priority descending, then ID ascending.
    pub fn list_routing_rules(&self) -> Result<Vec<RoutingRule>, CoreError> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT id, name, enabled, priority, host_pattern, filename_pattern, url_pattern,
                    target_subfolder, congestion_profile, max_rate_bps, queue_priority, extraction_mode
             FROM routing_rules ORDER BY priority DESC, id ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            let raw_id: i64 = row.get(0)?;
            let name: String = row.get(1)?;
            let enabled: i32 = row.get(2)?;
            let priority: i32 = row.get(3)?;
            let host_pattern: Option<String> = row.get(4)?;
            let filename_pattern: Option<String> = row.get(5)?;
            let url_pattern: Option<String> = row.get(6)?;
            let target_subfolder: Option<String> = row.get(7)?;
            let profile_opt: Option<String> = row.get(8)?;
            let max_rate_opt: Option<i64> = row.get(9)?;
            let queue_priority: Option<i32> = row.get(10)?;
            let extraction_mode: Option<String> = row.get(11)?;

            let res = (|| -> Result<RoutingRule, CoreError> {
                Ok(RoutingRule {
                    id: u64::try_from(raw_id)
                        .map_err(|_| CoreError::Database("negative rule id".to_owned()))?,
                    name,
                    enabled: enabled != 0,
                    priority,
                    host_pattern,
                    filename_pattern,
                    url_pattern,
                    target_subfolder,
                    congestion_profile: profile_opt.as_deref().map(str_to_profile).transpose()?,
                    max_rate_bps: max_rate_opt
                        .map(u64::try_from)
                        .transpose()
                        .map_err(|_| CoreError::Database("negative max_rate_bps".to_owned()))?,
                    queue_priority,
                    extraction_mode,
                })
            })();
            Ok(res)
        })?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item??);
        }
        Ok(out)
    }

    /// Deletes a routing rule by ID.
    pub fn delete_routing_rule(&self, id: u64) -> Result<(), CoreError> {
        let conn = self.lock_conn()?;
        let row_id = i64::try_from(id)
            .map_err(|_| CoreError::Database(format!("rule id out of range: {id}")))?;
        let changed = conn.execute("DELETE FROM routing_rules WHERE id = ?1", params![row_id])?;
        if changed == 0 {
            return Err(CoreError::Database(format!("routing rule {id} not found")));
        }
        Ok(())
    }

    /// Creates and persists a time-of-day bandwidth schedule entry.
    pub fn create_bandwidth_schedule(
        &self,
        mut entry: BandwidthScheduleEntry,
    ) -> Result<BandwidthScheduleEntry, CoreError> {
        entry.validate()?;
        let conn = self.lock_conn()?;
        let rate_i64 = entry
            .global_max_rate_bps
            .map(i64::try_from)
            .transpose()
            .map_err(|_| CoreError::Database("global_max_rate_bps exceeds i64::MAX".to_owned()))?;
        conn.execute(
            "INSERT INTO bandwidth_schedules (
                name, enabled, days_mask, start_minute, end_minute,
                congestion_profile, global_max_rate_bps
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                entry.name,
                i32::from(entry.enabled),
                i32::from(entry.days_mask),
                i32::from(entry.start_minute),
                i32::from(entry.end_minute),
                profile_to_str(entry.congestion_profile),
                rate_i64
            ],
        )?;
        let raw_id = conn.last_insert_rowid();
        entry.id = u64::try_from(raw_id)
            .map_err(|_| CoreError::Database(format!("negative schedule id: {raw_id}")))?;
        Ok(entry)
    }

    /// Lists all bandwidth schedule entries ordered by ID ascending.
    pub fn list_bandwidth_schedules(&self) -> Result<Vec<BandwidthScheduleEntry>, CoreError> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT id, name, enabled, days_mask, start_minute, end_minute,
                    congestion_profile, global_max_rate_bps
             FROM bandwidth_schedules ORDER BY id ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            let raw_id: i64 = row.get(0)?;
            let name: String = row.get(1)?;
            let enabled: i32 = row.get(2)?;
            let days_mask: i32 = row.get(3)?;
            let start_minute: i32 = row.get(4)?;
            let end_minute: i32 = row.get(5)?;
            let profile_str: String = row.get(6)?;
            let rate_opt: Option<i64> = row.get(7)?;
            let res = (|| -> Result<BandwidthScheduleEntry, CoreError> {
                Ok(BandwidthScheduleEntry {
                    id: u64::try_from(raw_id)
                        .map_err(|_| CoreError::Database("negative schedule id".to_owned()))?,
                    name,
                    enabled: enabled != 0,
                    days_mask: u8::try_from(days_mask)
                        .map_err(|_| CoreError::Database("invalid days_mask".to_owned()))?,
                    start_minute: u16::try_from(start_minute)
                        .map_err(|_| CoreError::Database("invalid start_minute".to_owned()))?,
                    end_minute: u16::try_from(end_minute)
                        .map_err(|_| CoreError::Database("invalid end_minute".to_owned()))?,
                    congestion_profile: str_to_profile(&profile_str)?,
                    global_max_rate_bps: rate_opt.map(u64::try_from).transpose().map_err(|_| {
                        CoreError::Database("negative global_max_rate_bps".to_owned())
                    })?,
                })
            })();
            Ok(res)
        })?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item??);
        }
        Ok(out)
    }

    /// Deletes a bandwidth schedule entry by ID.
    pub fn delete_bandwidth_schedule(&self, id: u64) -> Result<(), CoreError> {
        let conn = self.lock_conn()?;
        let row_id = i64::try_from(id)
            .map_err(|_| CoreError::Database(format!("schedule id out of range: {id}")))?;
        let changed = conn.execute(
            "DELETE FROM bandwidth_schedules WHERE id = ?1",
            params![row_id],
        )?;
        if changed == 0 {
            return Err(CoreError::Database(format!("schedule {id} not found")));
        }
        Ok(())
    }

    /// Appends a structured audit/activity event to `transfer_events`.
    pub fn record_event(
        &self,
        transfer_id: Option<TransferId>,
        event_type: &str,
        message: &str,
    ) -> Result<(), CoreError> {
        let conn = self.lock_conn()?;
        let tid_i64 = transfer_id
            .map(|t| i64::try_from(t.0))
            .transpose()
            .map_err(|_| CoreError::Database("transfer id out of range".to_owned()))?;
        conn.execute(
            "INSERT INTO transfer_events (transfer_id, event_type, message) VALUES (?1, ?2, ?3)",
            params![tid_i64, event_type, message],
        )?;
        Ok(())
    }

    /// Returns the most recent `limit` audit/activity events (newest first).
    pub fn list_recent_events(&self, limit: usize) -> Result<Vec<AuditEvent>, CoreError> {
        let conn = self.lock_conn()?;
        let lim = i64::try_from(limit.min(500)).unwrap_or(100);
        let mut stmt = conn.prepare(
            "SELECT id, transfer_id, event_type, message, created_at
             FROM transfer_events ORDER BY id DESC LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![lim], |row| {
            let raw_id: i64 = row.get(0)?;
            let tid_opt: Option<i64> = row.get(1)?;
            let event_type: String = row.get(2)?;
            let message: String = row.get(3)?;
            let created_at: i64 = row.get(4)?;
            Ok(AuditEvent {
                id: u64::try_from(raw_id).unwrap_or(0),
                transfer_id: tid_opt.and_then(|v| u64::try_from(v).ok()).map(TransferId),
                event_type,
                message,
                created_at,
            })
        })?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item?);
        }
        Ok(out)
    }

    /// Computes aggregate transfer statistics across the persistent store.
    pub fn stats(&self) -> Result<TransferStats, CoreError> {
        let records = self.list_transfers()?;
        let mut stats = TransferStats {
            total_transfers: records.len(),
            ..TransferStats::default()
        };
        for r in &records {
            match r.state {
                TransferState::Completed => stats.completed_transfers += 1,
                TransferState::Failed => stats.failed_transfers += 1,
                TransferState::Queued => stats.queued_transfers += 1,
                TransferState::Probing | TransferState::Running | TransferState::Verifying => {
                    stats.active_transfers += 1
                }
                TransferState::Paused | TransferState::NeedsAuthRefresh => {}
            }
            stats.total_downloaded_bytes = stats
                .total_downloaded_bytes
                .saturating_add(total_completed_bytes(&r.completed_ranges));
            stats.total_delta_saved_bytes = stats
                .total_delta_saved_bytes
                .saturating_add(r.delta_saved_bytes);
        }
        Ok(stats)
    }
}

fn row_to_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<Result<TransferRecord, CoreError>> {
    let raw_id: i64 = row.get(0)?;
    let primary_url: String = row.get(1)?;
    let mirrors_json: String = row.get(2)?;
    let output_path: String = row.get(3)?;
    let part_path: String = row.get(4)?;
    let state_str: String = row.get(5)?;
    let total_bytes_i64: Option<i64> = row.get(6)?;
    let etag: Option<String> = row.get(7)?;
    let last_modified: Option<String> = row.get(8)?;
    let ranges_json: String = row.get(9)?;
    let hash_algo_opt: Option<String> = row.get(10)?;
    let hash_hex_opt: Option<String> = row.get(11)?;
    let priority: i32 = row.get(12)?;
    let delta_saved_i64: i64 = row.get(13)?;

    let parsed = (|| -> Result<TransferRecord, CoreError> {
        let id = u64::try_from(raw_id)
            .map(TransferId)
            .map_err(|_| CoreError::Database(format!("negative transfer id: {raw_id}")))?;
        let mirrors: Vec<MirrorSpec> = serde_json::from_str(&mirrors_json)
            .map_err(|e| CoreError::Database(format!("invalid mirrors_json: {e}")))?;
        let state = str_to_state(&state_str)?;
        let total_bytes = total_bytes_i64
            .map(u64::try_from)
            .transpose()
            .map_err(|_| CoreError::Database("negative total_bytes in db".to_owned()))?;
        let completed_ranges: Vec<ByteRange> = serde_json::from_str(&ranges_json)
            .map_err(|e| CoreError::Database(format!("invalid completed_ranges_json: {e}")))?;
        let expected_hash = match (hash_algo_opt, hash_hex_opt) {
            (Some(algo_str), Some(hex)) => {
                let algo = str_to_hash_algo(&algo_str)?;
                Some(ExpectedHash::parse(algo, &hex)?)
            }
            (None, None) => None,
            _ => {
                return Err(CoreError::Database(
                    "corrupt expected_hash columns in transfers table".to_owned(),
                ));
            }
        };

        Ok(TransferRecord {
            id,
            primary_url,
            mirrors,
            output_path: PathBuf::from(output_path),
            part_path: PathBuf::from(part_path),
            state,
            total_bytes,
            etag,
            last_modified,
            completed_ranges,
            expected_hash,
            priority,
            delta_saved_bytes: u64::try_from(delta_saved_i64).unwrap_or(0),
        })
    })();

    Ok(parsed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn range_coalescing_and_missing_gaps() {
        let r1 = ByteRange::new(0, 100).unwrap();
        let r2 = ByteRange::new(100, 200).unwrap();
        let r3 = ByteRange::new(150, 250).unwrap();
        let r4 = ByteRange::new(400, 500).unwrap();
        let empty = ByteRange::new(300, 300).unwrap();

        let coalesced = coalesce_ranges(&[r4, r2, empty, r1, r3]);
        assert_eq!(
            coalesced,
            vec![
                ByteRange::new(0, 250).unwrap(),
                ByteRange::new(400, 500).unwrap()
            ]
        );
        assert_eq!(total_completed_bytes(&coalesced), 350);

        let missing = missing_ranges(600, &coalesced);
        assert_eq!(
            missing,
            vec![
                ByteRange::new(250, 400).unwrap(),
                ByteRange::new(500, 600).unwrap()
            ]
        );
    }

    #[test]
    fn sqlite_wal_persistence_and_crash_recovery() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("state.db");
        let cfg = PersistenceConfig {
            db_path: db_path.clone(),
            wal_mode: true,
        };

        let id = {
            let store = StateStore::open(&cfg).unwrap();
            let mode: String = store
                .lock_conn()
                .unwrap()
                .query_row("PRAGMA journal_mode;", [], |r| r.get(0))
                .unwrap();
            assert_eq!(mode.to_ascii_lowercase(), "wal");

            let created = store
                .create_transfer(
                    "https://example.com/file.bin",
                    &[MirrorSpec {
                        url: "https://mirror.example.com/file.bin".to_owned(),
                        priority: 1,
                    }],
                    &dir.path().join("file.bin"),
                    &dir.path().join("file.bin.part"),
                )
                .unwrap();
            assert_eq!(created.state, TransferState::Queued);

            store
                .transition_state(created.id, TransferState::Probing)
                .unwrap();
            store
                .transition_state(created.id, TransferState::Running)
                .unwrap();
            store
                .update_metadata(created.id, Some(1000), Some("\"abc\""), None)
                .unwrap();
            store
                .save_completed_ranges(
                    created.id,
                    &[
                        ByteRange::new(0, 200).unwrap(),
                        ByteRange::new(200, 500).unwrap(),
                    ],
                )
                .unwrap();
            store
                .transition_state(created.id, TransferState::NeedsAuthRefresh)
                .unwrap();

            // Invalid transition must be rejected.
            assert!(matches!(
                store.transition_state(created.id, TransferState::Completed),
                Err(CoreError::InvalidStateTransition { .. })
            ));

            created.id
        };

        // Reopen database to simulate restart/crash recovery.
        let reopened = StateStore::open(&cfg).unwrap();
        let loaded = reopened.load_transfer(id).unwrap();
        assert_eq!(loaded.state, TransferState::NeedsAuthRefresh);
        assert_eq!(loaded.total_bytes, Some(1000));
        assert_eq!(loaded.etag.as_deref(), Some("\"abc\""));
        assert_eq!(
            loaded.completed_ranges,
            vec![ByteRange::new(0, 500).unwrap()]
        );
    }

    #[test]
    fn sqlite_wal_v2_recovery_rules_schedules_and_stats() {
        let store = StateStore::open_in_memory().unwrap();
        let dir = tempdir().unwrap();

        let rec = store
            .create_transfer(
                "https://example.com/app.iso",
                &[],
                &dir.path().join("app.iso"),
                &dir.path().join("app.iso.part"),
            )
            .unwrap();
        store
            .transition_state(rec.id, TransferState::Probing)
            .unwrap();
        store
            .transition_state(rec.id, TransferState::Running)
            .unwrap();
        store.set_priority(rec.id, 15).unwrap();
        store.set_delta_saved_bytes(rec.id, 42_000).unwrap();

        let recovered = store.recover_interrupted_transfers().unwrap();
        assert_eq!(recovered, vec![rec.id]);
        let after = store.load_transfer(rec.id).unwrap();
        assert_eq!(after.state, TransferState::Paused);
        assert_eq!(after.priority, 15);
        assert_eq!(after.delta_saved_bytes, 42_000);

        let rule = store
            .create_routing_rule(RoutingRule {
                id: 0,
                name: "ISOs".to_owned(),
                enabled: true,
                priority: 5,
                host_pattern: None,
                filename_pattern: Some("*.iso".to_owned()),
                url_pattern: None,
                target_subfolder: Some("ISOs".to_owned()),
                congestion_profile: Some(CongestionProfile::Realtime),
                max_rate_bps: None,
                queue_priority: Some(10),
                extraction_mode: None,
            })
            .unwrap();
        assert_eq!(store.list_routing_rules().unwrap().len(), 1);
        store.delete_routing_rule(rule.id).unwrap();
        assert!(store.list_routing_rules().unwrap().is_empty());

        let sched = store
            .create_bandwidth_schedule(BandwidthScheduleEntry {
                id: 0,
                name: "Night".to_owned(),
                enabled: true,
                days_mask: 0x7F,
                start_minute: 23 * 60,
                end_minute: 7 * 60,
                congestion_profile: CongestionProfile::FullThrottle,
                global_max_rate_bps: None,
            })
            .unwrap();
        assert_eq!(store.list_bandwidth_schedules().unwrap().len(), 1);
        store.delete_bandwidth_schedule(sched.id).unwrap();

        store
            .record_event(Some(rec.id), "test_evt", "hello v2")
            .unwrap();
        assert_eq!(store.list_recent_events(10).unwrap().len(), 1);
        let stats = store.stats().unwrap();
        assert_eq!(stats.total_transfers, 1);
        assert_eq!(stats.total_delta_saved_bytes, 42_000);
    }
}
