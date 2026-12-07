use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use betterfdm_core::CoreError;
use betterfdm_core::congestion::{GlobalRateLimiter, PacerConfig};
use betterfdm_core::delta::DeltaManifestSource;
use betterfdm_core::engine::{DownloadRequest, TransferEngine, TransferOutcome, TransferProgress};
use betterfdm_core::metalink::parse_metalink_xml;
use betterfdm_core::pipeline::StreamExtractConfig;
use betterfdm_core::protocol::ProbeConfig;
use betterfdm_core::rules::{
    BandwidthScheduleEntry, RoutingRule, evaluate_bandwidth_schedule, evaluate_routing_rules,
    unix_secs_to_utc_weekday_minute,
};
use betterfdm_core::scheduler::SchedulerConfig;
use betterfdm_core::security::{
    filter_headers_for_target, is_sensitive_header_name, sanitize_filename,
};
use betterfdm_core::state::{PersistenceConfig, StateStore, TransferRecord, total_completed_bytes};
use betterfdm_core::storage::{ExpectedHash, StorageConfig, ZeroWasteFile};
use betterfdm_core::{CongestionProfile, TransferId, TransferState};
use betterfdm_proto::{
    AddTransferRequest, AuthRefreshRequest, BatchEnqueueRequest, BatchEnqueueResponse,
    CreateRoutingRuleRequest, CreateScheduleRequest, DEFAULT_DAEMON_PORT, DaemonEvent,
    DaemonRuntimeConfig, DaemonStatsResponse, DaemonStatus, ExtractionModeDto,
    MetalinkImportRequest, MetalinkImportResponse, PROTOCOL_VERSION, RemoteZipEntryDto,
    RemoteZipExtractRequest, RemoteZipExtractResponse, RemoteZipInspectRequest,
    RemoteZipInspectResponse, TransferSummary, UpdateDaemonConfigRequest, UpdateTransferRequest,
};
use tokio::sync::{Notify, broadcast, watch};
use tokio::task::JoinHandle;
use url::Url;

/// Runtime configuration for `betterfdmd` and `QueueManager`.
#[derive(Debug, Clone)]
pub struct DaemonConfig {
    pub bind_addr: SocketAddr,
    pub db_path: PathBuf,
    pub default_output_dir: PathBuf,
    pub token: String,
    pub token_path: Option<PathBuf>,
    pub max_concurrent_transfers: usize,
    pub default_profile: CongestionProfile,
    pub global_max_rate_bps: Option<u64>,
    pub auto_resume_recovered: bool,
    pub enable_webui: bool,
    pub scheduler_cfg: SchedulerConfig,
    pub storage_cfg: StorageConfig,
}

impl Default for DaemonConfig {
    fn default() -> Self {
        Self {
            bind_addr: SocketAddr::from(([127, 0, 0, 1], DEFAULT_DAEMON_PORT)),
            db_path: betterfdm_proto::default_db_path(),
            default_output_dir: std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
            token: String::new(),
            token_path: Some(betterfdm_proto::default_token_path()),
            max_concurrent_transfers: 4,
            default_profile: CongestionProfile::Balanced,
            global_max_rate_bps: None,
            auto_resume_recovered: false,
            enable_webui: true,
            scheduler_cfg: SchedulerConfig::default(),
            storage_cfg: StorageConfig::default(),
        }
    }
}

struct ActiveJob {
    run_id: u64,
    cancel_tx: watch::Sender<bool>,
    handle: JoinHandle<()>,
    live_progress: Option<TransferProgress>,
}

struct ConcurrencyState {
    active: usize,
    limit: usize,
}

/// Live-resizable concurrency gate that never over-subscribes when `max_concurrent_transfers`
/// is changed at runtime.
struct ConcurrencyGate {
    state: Mutex<ConcurrencyState>,
    notify: Notify,
}

struct ConcurrencyPermit {
    gate: Arc<ConcurrencyGate>,
}

impl Drop for ConcurrencyPermit {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.gate.state.lock() {
            guard.active = guard.active.saturating_sub(1);
        }
        self.gate.notify.notify_waiters();
    }
}

impl ConcurrencyGate {
    fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ConcurrencyState {
                active: 0,
                limit: limit.max(1),
            }),
            notify: Notify::new(),
        })
    }

    fn set_limit(&self, limit: usize) {
        if let Ok(mut guard) = self.state.lock() {
            guard.limit = limit.max(1);
        }
        self.notify.notify_waiters();
    }

    async fn acquire(self: &Arc<Self>) -> ConcurrencyPermit {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            // Register waiter BEFORE checking state under the lock to prevent missed wakeups.
            notified.as_mut().enable();
            {
                if let Ok(mut guard) = self.state.lock()
                    && guard.active < guard.limit
                {
                    guard.active += 1;
                    return ConcurrencyPermit {
                        gate: Arc::clone(self),
                    };
                }
            }
            notified.await;
        }
    }
}

#[derive(Debug, Clone)]
struct RuntimeSettings {
    base_profile: CongestionProfile,
    base_global_max_rate_bps: Option<u64>,
    effective_profile: CongestionProfile,
    effective_global_max_rate_bps: Option<u64>,
    max_concurrent_transfers: usize,
    active_schedule: Option<String>,
}

/// Manages queued, running, paused, and auth-waiting transfers across the daemon lifecycle.
pub struct QueueManager {
    engine: TransferEngine,
    store: StateStore,
    default_output_dir: PathBuf,
    global_limiter: Arc<GlobalRateLimiter>,
    settings: Mutex<RuntimeSettings>,
    concurrency: Arc<ConcurrencyGate>,
    job_seq: AtomicU64,
    jobs: Arc<Mutex<HashMap<TransferId, ActiveJob>>>,
    events_tx: broadcast::Sender<DaemonEvent>,
    scheduler_shutdown_tx: watch::Sender<bool>,
    forwarder_handle: Mutex<Option<JoinHandle<()>>>,
    schedule_handle: Mutex<Option<JoinHandle<()>>>,
}

impl QueueManager {
    /// Initializes SQLite WAL `StateStore`, crash recovery, `TransferEngine`, global rate limiter,
    /// time-of-day bandwidth scheduler, and live event broadcaster.
    pub fn new(cfg: &DaemonConfig) -> Result<Arc<Self>, CoreError> {
        let store = StateStore::open(&PersistenceConfig {
            db_path: cfg.db_path.clone(),
            wal_mode: true,
        })?;

        let recovered_ids = store.recover_interrupted_transfers()?;
        if !recovered_ids.is_empty() {
            let _ = store.record_event(
                None,
                "crash_recovery",
                &format!(
                    "recovered {} interrupted transfer(s) to paused state",
                    recovered_ids.len()
                ),
            );
        }

        let (progress_tx, mut progress_rx) = broadcast::channel::<TransferProgress>(512);
        let (events_tx, _) = broadcast::channel::<DaemonEvent>(1024);
        let global_limiter = GlobalRateLimiter::new(cfg.global_max_rate_bps);

        let engine = TransferEngine::new(
            store.clone(),
            ProbeConfig::default(),
            cfg.scheduler_cfg.clone(),
            cfg.storage_cfg.clone(),
        )?
        .with_pacer_config(PacerConfig {
            profile: cfg.default_profile,
            ..PacerConfig::default()
        })
        .with_global_limiter(Arc::clone(&global_limiter))
        .with_progress_sender(progress_tx);

        let jobs: Arc<Mutex<HashMap<TransferId, ActiveJob>>> = Arc::new(Mutex::new(HashMap::new()));
        let jobs_fwd = Arc::clone(&jobs);
        let events_fwd = events_tx.clone();

        let forwarder = tokio::spawn(async move {
            loop {
                match progress_rx.recv().await {
                    Ok(progress) => {
                        if let Ok(mut map) = jobs_fwd.lock()
                            && let Some(job) = map.get_mut(&progress.id)
                        {
                            job.live_progress = Some(progress.clone());
                        }
                        let _ = events_fwd.send(DaemonEvent::Progress(progress));
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });

        let max_conc = cfg.max_concurrent_transfers.max(1);
        let (sched_tx, sched_rx) = watch::channel(false);

        let manager = Arc::new(Self {
            engine,
            store,
            default_output_dir: cfg.default_output_dir.clone(),
            global_limiter,
            settings: Mutex::new(RuntimeSettings {
                base_profile: cfg.default_profile,
                base_global_max_rate_bps: cfg.global_max_rate_bps,
                effective_profile: cfg.default_profile,
                effective_global_max_rate_bps: cfg.global_max_rate_bps,
                max_concurrent_transfers: max_conc,
                active_schedule: None,
            }),
            concurrency: ConcurrencyGate::new(max_conc),
            job_seq: AtomicU64::new(1),
            jobs,
            events_tx,
            scheduler_shutdown_tx: sched_tx,
            forwarder_handle: Mutex::new(Some(forwarder)),
            schedule_handle: Mutex::new(None),
        });

        // Apply any active bandwidth schedule immediately and start periodic evaluator.
        let _ = manager.evaluate_schedules_now();
        let sched_mgr = Arc::clone(&manager);
        let sched_task = tokio::spawn(async move {
            let mut rx = sched_rx;
            let mut interval = tokio::time::interval(Duration::from_secs(30));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    res = rx.changed() => {
                        if res.is_err() || *rx.borrow() {
                            break;
                        }
                    }
                    _ = interval.tick() => {
                        let _ = sched_mgr.evaluate_schedules_now();
                    }
                }
            }
        });
        if let Ok(mut guard) = manager.schedule_handle.lock() {
            *guard = Some(sched_task);
        }

        if cfg.auto_resume_recovered {
            for id in recovered_ids {
                let _ = manager.resume(id, Vec::new());
            }
        }

        Ok(manager)
    }

    /// Subscribes to live `DaemonEvent` broadcasts.
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<DaemonEvent> {
        self.events_tx.subscribe()
    }

    /// Returns the current effective daemon runtime configuration.
    pub fn runtime_config(&self) -> Result<DaemonRuntimeConfig, CoreError> {
        let s = self
            .settings
            .lock()
            .map_err(|_| CoreError::Storage("daemon settings lock poisoned".to_owned()))?;
        Ok(DaemonRuntimeConfig {
            default_profile: s.effective_profile,
            global_max_rate_bps: s.effective_global_max_rate_bps,
            max_concurrent_transfers: s.max_concurrent_transfers,
            active_schedule: s.active_schedule.clone(),
        })
    }

    /// Updates mutable daemon runtime configuration dynamically without restarting.
    pub fn update_config(
        &self,
        req: UpdateDaemonConfigRequest,
    ) -> Result<DaemonRuntimeConfig, CoreError> {
        {
            let mut s = self
                .settings
                .lock()
                .map_err(|_| CoreError::Storage("daemon settings lock poisoned".to_owned()))?;

            if let Some(profile) = req.default_profile {
                s.base_profile = profile;
                if s.active_schedule.is_none() {
                    s.effective_profile = profile;
                }
            }
            if req.clear_global_max_rate {
                s.base_global_max_rate_bps = None;
                if s.active_schedule.is_none() {
                    s.effective_global_max_rate_bps = None;
                    self.global_limiter.set_limit_bps(None);
                }
            } else if let Some(rate) = req.global_max_rate_bps {
                let cap = if rate == 0 { None } else { Some(rate) };
                s.base_global_max_rate_bps = cap;
                if s.active_schedule.is_none() {
                    s.effective_global_max_rate_bps = cap;
                    self.global_limiter.set_limit_bps(cap);
                }
            }
            if let Some(conc) = req.max_concurrent_transfers {
                let clamped = conc.clamp(1, 64);
                s.max_concurrent_transfers = clamped;
                self.concurrency.set_limit(clamped);
            }
        }

        let cfg = self.runtime_config()?;
        let _ = self.store.record_event(
            None,
            "config_updated",
            &format!(
                "profile={:?} global_cap={:?} max_concurrent={}",
                cfg.default_profile, cfg.global_max_rate_bps, cfg.max_concurrent_transfers
            ),
        );
        let _ = self.events_tx.send(DaemonEvent::ConfigChanged(cfg.clone()));
        Ok(cfg)
    }

    /// Evaluates persisted bandwidth schedules at the current UTC time and applies changes.
    pub fn evaluate_schedules_now(&self) -> Result<(), CoreError> {
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let (weekday, minute) = unix_secs_to_utc_weekday_minute(now_secs);
        self.evaluate_schedules_at(weekday, minute)
    }

    /// Deterministic schedule evaluator for tests and runtime ticks.
    pub fn evaluate_schedules_at(
        &self,
        weekday_mon0: u8,
        minute_of_day: u16,
    ) -> Result<(), CoreError> {
        let entries = self.store.list_bandwidth_schedules()?;
        let active = evaluate_bandwidth_schedule(&entries, weekday_mon0, minute_of_day);

        let changed_cfg = {
            let mut s = self
                .settings
                .lock()
                .map_err(|_| CoreError::Storage("daemon settings lock poisoned".to_owned()))?;

            let (new_sched, new_profile, new_rate) = match active {
                Some(entry) => (
                    Some(entry.name.clone()),
                    entry.congestion_profile,
                    entry.global_max_rate_bps,
                ),
                None => (None, s.base_profile, s.base_global_max_rate_bps),
            };

            let changed = s.active_schedule != new_sched
                || s.effective_profile != new_profile
                || s.effective_global_max_rate_bps != new_rate;

            if changed {
                s.active_schedule = new_sched;
                s.effective_profile = new_profile;
                s.effective_global_max_rate_bps = new_rate;
                self.global_limiter.set_limit_bps(new_rate);
                Some(DaemonRuntimeConfig {
                    default_profile: s.effective_profile,
                    global_max_rate_bps: s.effective_global_max_rate_bps,
                    max_concurrent_transfers: s.max_concurrent_transfers,
                    active_schedule: s.active_schedule.clone(),
                })
            } else {
                None
            }
        };

        if let Some(cfg) = changed_cfg {
            let _ = self.events_tx.send(DaemonEvent::ConfigChanged(cfg));
        }
        Ok(())
    }

    fn concurrency_gate(&self) -> Arc<ConcurrencyGate> {
        Arc::clone(&self.concurrency)
    }

    /// Validates, applies smart routing rules, and enqueues a new transfer, returning its `TransferId`.
    pub fn enqueue(self: &Arc<Self>, req: AddTransferRequest) -> Result<TransferId, CoreError> {
        validate_http_url(&req.primary_url)?;
        for mirror in &req.mirrors {
            validate_http_url(&mirror.url)?;
        }

        let expected_hash = match &req.expected_hash {
            Some((algo, hex)) => Some(ExpectedHash::parse(*algo, hex)?),
            None => None,
        };

        let filename_override = match req.output_filename.as_deref() {
            Some(raw) => Some(sanitize_filename(raw)?),
            None => None,
        };

        let mut output_dir = match req.output_dir.as_deref() {
            Some(dir) if !dir.trim().is_empty() => PathBuf::from(dir.trim()),
            Some(_) => {
                return Err(CoreError::PathTraversal(
                    "output_dir must not be empty".to_owned(),
                ));
            }
            None => self.default_output_dir.clone(),
        };

        let effective_default_profile = self
            .settings
            .lock()
            .map(|s| s.effective_profile)
            .unwrap_or(CongestionProfile::Balanced);

        let mut profile = if req.congestion_profile == CongestionProfile::default() {
            effective_default_profile
        } else {
            req.congestion_profile
        };
        let mut max_rate_bps = req.max_rate_bps;
        let mut priority = req.priority.unwrap_or(0);
        let mut extraction_mode = req.extraction_mode.into();
        let mut matched_rule_name: Option<String> = None;

        // Evaluate persisted smart routing rules unless caller opted out.
        if req.apply_rules.unwrap_or(true) {
            let rules = self.store.list_routing_rules()?;
            if let Some(matched) = evaluate_routing_rules(
                &rules,
                &output_dir,
                &req.primary_url,
                filename_override.as_deref(),
            )? {
                matched_rule_name = Some(matched.rule_name);
                if let Some(dir) = matched.resolved_output_dir {
                    output_dir = dir;
                }
                if let Some(p) = matched.congestion_profile
                    && req.congestion_profile == CongestionProfile::default()
                {
                    profile = p;
                }
                if max_rate_bps.is_none() {
                    max_rate_bps = matched.max_rate_bps;
                }
                if req.priority.is_none()
                    && let Some(qp) = matched.queue_priority
                {
                    priority = qp;
                }
                if req.extraction_mode == ExtractionModeDto::None
                    && let Some(mode) = matched.extraction_mode
                {
                    extraction_mode = mode;
                }
            }
        }

        // Resolve optional FastCDC delta-sync seed + manifest pair.
        let delta_seed = match (
            req.delta_seed_path.as_deref(),
            req.delta_manifest.as_deref(),
        ) {
            (Some(seed), Some(manifest)) => {
                let seed_trimmed = seed.trim();
                let manifest_trimmed = manifest.trim();
                if seed_trimmed.is_empty() || manifest_trimmed.is_empty() {
                    return Err(CoreError::Delta(
                        "both delta_seed_path and delta_manifest must be non-empty".to_owned(),
                    ));
                }
                let src = if manifest_trimmed.starts_with("http://")
                    || manifest_trimmed.starts_with("https://")
                {
                    validate_http_url(manifest_trimmed)?;
                    DeltaManifestSource::RemoteUrl(manifest_trimmed.to_owned())
                } else {
                    DeltaManifestSource::LocalFile(PathBuf::from(manifest_trimmed))
                };
                Some((PathBuf::from(seed_trimmed), src))
            }
            (None, None) => None,
            _ => {
                return Err(CoreError::Delta(
                    "delta_seed_path and delta_manifest must both be provided together".to_owned(),
                ));
            }
        };

        let provisional_name = filename_override.as_deref().unwrap_or("download.bin");
        let provisional_out = output_dir.join(provisional_name);
        let provisional_part = ZeroWasteFile::part_path_for(&provisional_out);

        let record = self.store.create_transfer(
            &req.primary_url,
            &req.mirrors,
            &provisional_out,
            &provisional_part,
        )?;

        if priority != 0 {
            self.store.set_priority(record.id, priority)?;
        }
        if let Some(ref hash) = expected_hash {
            self.store.set_expected_hash(record.id, Some(hash))?;
        }

        let dl_req = DownloadRequest {
            primary_url: req.primary_url.clone(),
            mirrors: req.mirrors,
            headers: req.headers,
            output_dir,
            filename_override,
            expected_hash,
            pacer_config: Some(PacerConfig {
                profile,
                max_rate_bps,
                ..PacerConfig::default()
            }),
            extraction_mode,
            extract_config: StreamExtractConfig::default(),
            delta_seed,
        };

        let id = record.id;
        let rule_note = matched_rule_name
            .map(|n| format!(" (rule: {n})"))
            .unwrap_or_default();
        let _ = self.store.record_event(
            Some(id),
            "enqueued",
            &format!("queued {}{rule_note}", req.primary_url),
        );
        let _ = self.events_tx.send(DaemonEvent::StateChanged {
            id,
            state: TransferState::Queued,
            message: None,
        });

        let (cancel_tx, cancel_rx) = watch::channel(false);
        let manager = Arc::clone(self);
        let gate = self.concurrency_gate();
        let run_id = self.job_seq.fetch_add(1, Ordering::Relaxed);

        self.spawn_and_register_job(id, run_id, cancel_tx, move || {
            tokio::spawn(async move {
                let permit = tokio::select! {
                    biased;
                    _ = wait_for_cancel(cancel_rx.clone()) => {
                        let _ = manager.store.transition_state(id, TransferState::Paused);
                        manager.emit_state_changed(id, TransferState::Paused, Some("paused while queued".to_owned()));
                        manager.remove_active_job(id, run_id);
                        return;
                    }
                    p = gate.acquire() => p,
                };

                let outcome = manager
                    .engine
                    .execute_queued_transfer(id, dl_req, cancel_rx)
                    .await;
                drop(permit);
                manager.remove_active_job(id, run_id);
                manager.handle_execution_outcome(id, outcome);
            })
        })?;
        Ok(id)
    }

    /// Enqueues a batch of URLs, returning created IDs and any invalid/skipped lines.
    pub fn enqueue_batch(
        self: &Arc<Self>,
        req: BatchEnqueueRequest,
    ) -> Result<BatchEnqueueResponse, CoreError> {
        let mut ids = Vec::new();
        let mut skipped = Vec::new();

        for raw in req.urls {
            let trimmed = raw.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let add_req = AddTransferRequest {
                primary_url: trimmed.to_owned(),
                mirrors: Vec::new(),
                headers: req.headers.clone(),
                output_dir: req.output_dir.clone(),
                output_filename: None,
                congestion_profile: req.congestion_profile,
                max_rate_bps: req.max_rate_bps,
                expected_hash: None,
                extraction_mode: ExtractionModeDto::None,
                priority: req.priority,
                delta_seed_path: None,
                delta_manifest: None,
                apply_rules: Some(true),
            };
            match self.enqueue(add_req) {
                Ok(id) => ids.push(id),
                Err(err) => skipped.push(format!("{trimmed}: {err}")),
            }
        }

        Ok(BatchEnqueueResponse { ids, skipped })
    }

    /// Fetches or parses an RFC 5854 Metalink v4 document and enqueues all contained files.
    pub async fn import_metalink(
        self: &Arc<Self>,
        req: MetalinkImportRequest,
    ) -> Result<MetalinkImportResponse, CoreError> {
        let doc = if let Some(ref xml) = req.xml {
            parse_metalink_xml(xml)?
        } else if let Some(ref url) = req.url {
            validate_http_url(url)?;
            self.engine.fetch_metalink(url, &req.headers).await?
        } else {
            return Err(CoreError::Metalink(
                "either 'url' or 'xml' must be provided for metalink import".to_owned(),
            ));
        };

        let mut ids = Vec::with_capacity(doc.files.len());
        let mut filenames = Vec::with_capacity(doc.files.len());
        for file in doc.files {
            // Fail-closed: strip sensitive credentials for cross-origin URLs or inline XML imports.
            let target_headers = match req.url.as_deref() {
                Some(src_url) => {
                    filter_headers_for_target(src_url, &file.primary_url, &req.headers)
                }
                None => req
                    .headers
                    .iter()
                    .filter(|(k, _)| !is_sensitive_header_name(k))
                    .cloned()
                    .collect(),
            };
            let add = AddTransferRequest {
                primary_url: file.primary_url,
                mirrors: file.mirrors,
                headers: target_headers,
                output_dir: req.output_dir.clone(),
                output_filename: Some(file.filename.clone()),
                congestion_profile: req.congestion_profile,
                max_rate_bps: req.max_rate_bps,
                expected_hash: file.expected_hash,
                extraction_mode: ExtractionModeDto::None,
                priority: None,
                delta_seed_path: None,
                delta_manifest: None,
                apply_rules: Some(true),
            };
            let id = self.enqueue(add)?;
            ids.push(id);
            filenames.push(file.filename);
        }

        Ok(MetalinkImportResponse { ids, filenames })
    }

    /// Inspects a remote ZIP Central Directory via HTTP Range (<= 64 KiB tail fetch).
    pub async fn inspect_remote_zip(
        &self,
        req: RemoteZipInspectRequest,
    ) -> Result<RemoteZipInspectResponse, CoreError> {
        validate_http_url(&req.url)?;
        let archive = self.engine.open_remote_zip(&req.url, &req.headers).await?;
        let entries = archive
            .entries()
            .iter()
            .map(|e| RemoteZipEntryDto {
                name: e.name.clone(),
                compressed_size: e.compressed_size,
                uncompressed_size: e.uncompressed_size,
                compression_method: e.compression_method,
            })
            .collect();
        Ok(RemoteZipInspectResponse {
            metadata_bytes_fetched: archive.metadata_bytes_fetched(),
            entries,
        })
    }

    /// Selectively extracts matching entries from a remote ZIP archive via targeted HTTP Ranges.
    pub async fn extract_remote_zip(
        &self,
        req: RemoteZipExtractRequest,
    ) -> Result<RemoteZipExtractResponse, CoreError> {
        validate_http_url(&req.url)?;
        let output_dir = match req.output_dir.as_deref() {
            Some(dir) if !dir.trim().is_empty() => PathBuf::from(dir.trim()),
            _ => self.default_output_dir.clone(),
        };

        let archive = self.engine.open_remote_zip(&req.url, &req.headers).await?;
        let (_tx, rx) = watch::channel(false);
        let exact_set: std::collections::HashSet<String> = req.entries.into_iter().collect();
        let pattern = req.pattern.clone();

        let report = archive
            .extract_matching(
                &output_dir,
                |entry| {
                    if !exact_set.is_empty() {
                        exact_set.contains(&entry.name)
                    } else if let Some(ref pat) = pattern {
                        entry.name.contains(pat.as_str())
                    } else {
                        true
                    }
                },
                None,
                None,
                rx,
            )
            .await?;

        let _ = self.store.record_event(
            None,
            "remote_zip_extracted",
            &format!(
                "extracted {} file(s) ({} B fetched) from {}",
                report.extracted_files.len(),
                report.range_bytes_fetched,
                req.url
            ),
        );

        Ok(RemoteZipExtractResponse {
            output_dir: output_dir.to_string_lossy().into_owned(),
            extracted_files: report
                .extracted_files
                .iter()
                .map(|p| p.to_string_lossy().into_owned())
                .collect(),
            total_extracted_bytes: report.total_extracted_bytes,
            range_bytes_fetched: report.range_bytes_fetched,
        })
    }

    /// Updates transfer priority (`PATCH /v2/transfers/{id}`).
    pub fn update_transfer(
        &self,
        id: TransferId,
        req: UpdateTransferRequest,
    ) -> Result<TransferSummary, CoreError> {
        if let Some(priority) = req.priority {
            self.store.set_priority(id, priority)?;
        }
        self.get_transfer(id)
    }

    /// Pauses a `Queued` or `Running` transfer while preserving its `.part` file and SQLite state.
    pub fn pause(&self, id: TransferId) -> Result<(), CoreError> {
        let record = self.store.load_transfer(id)?;

        let signaled = {
            let guard = self
                .jobs
                .lock()
                .map_err(|_| CoreError::Storage("daemon jobs lock poisoned".to_owned()))?;
            if let Some(job) = guard.get(&id) {
                let _ = job.cancel_tx.send(true);
                true
            } else {
                false
            }
        };

        if signaled {
            return Ok(());
        }

        if record.state == TransferState::Paused {
            return Ok(());
        }
        if !record.state.can_transition_to(TransferState::Paused) {
            return Err(CoreError::InvalidStateTransition {
                from: record.state,
                to: TransferState::Paused,
            });
        }

        self.store.transition_state(id, TransferState::Paused)?;
        self.emit_state_changed(id, TransferState::Paused, Some("paused".to_owned()));
        Ok(())
    }

    /// Pauses all currently queued or active transfers, returning how many were paused.
    pub fn pause_all(&self) -> Result<usize, CoreError> {
        let records = self.store.list_transfers()?;
        let mut count = 0usize;
        for r in records {
            if matches!(
                r.state,
                TransferState::Queued
                    | TransferState::Probing
                    | TransferState::Running
                    | TransferState::Verifying
            ) && self.pause(r.id).is_ok()
            {
                count += 1;
            }
        }
        Ok(count)
    }

    /// Resumes all currently paused transfers, returning how many were resumed.
    pub fn resume_all(self: &Arc<Self>) -> Result<usize, CoreError> {
        let records = self.store.list_transfers()?;
        let mut count = 0usize;
        for r in records {
            if r.state == TransferState::Paused && self.resume(r.id, Vec::new()).is_ok() {
                count += 1;
            }
        }
        Ok(count)
    }

    /// Resumes a `Paused` (or previously interrupted) transfer by ID.
    pub fn resume(
        self: &Arc<Self>,
        id: TransferId,
        headers: Vec<(String, String)>,
    ) -> Result<(), CoreError> {
        let record = self.store.load_transfer(id)?;
        if record.state == TransferState::NeedsAuthRefresh {
            return Err(CoreError::InvalidStateTransition {
                from: record.state,
                to: TransferState::Running,
            });
        }
        if record.state == TransferState::Completed {
            return Ok(());
        }

        let (cancel_tx, cancel_rx) = watch::channel(false);
        let manager = Arc::clone(self);
        let gate = self.concurrency_gate();
        let run_id = self.job_seq.fetch_add(1, Ordering::Relaxed);

        self.spawn_and_register_job(id, run_id, cancel_tx, move || {
            tokio::spawn(async move {
                let permit = tokio::select! {
                    biased;
                    _ = wait_for_cancel(cancel_rx.clone()) => {
                        let _ = manager.store.transition_state(id, TransferState::Paused);
                        manager.emit_state_changed(id, TransferState::Paused, Some("paused while queued".to_owned()));
                        manager.remove_active_job(id, run_id);
                        return;
                    }
                    p = gate.acquire() => p,
                };

                let outcome = manager.engine.resume_transfer(id, headers, cancel_rx).await;
                drop(permit);
                manager.remove_active_job(id, run_id);
                manager.handle_execution_outcome(id, outcome);
            })
        })?;
        Ok(())
    }

    /// Supplies refreshed URL/headers for a `NeedsAuthRefresh` transfer and resumes it.
    pub fn refresh_auth(self: &Arc<Self>, req: AuthRefreshRequest) -> Result<(), CoreError> {
        let record = self.store.load_transfer(req.id)?;
        if record.state != TransferState::NeedsAuthRefresh {
            return Err(CoreError::InvalidStateTransition {
                from: record.state,
                to: TransferState::Running,
            });
        }
        if let Some(ref url) = req.updated_url {
            validate_http_url(url)?;
        }

        let id = req.id;
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let manager = Arc::clone(self);
        let gate = self.concurrency_gate();
        let run_id = self.job_seq.fetch_add(1, Ordering::Relaxed);

        self.spawn_and_register_job(id, run_id, cancel_tx, move || {
            tokio::spawn(async move {
                let permit = tokio::select! {
                    biased;
                    _ = wait_for_cancel(cancel_rx.clone()) => {
                        manager.remove_active_job(id, run_id);
                        return;
                    }
                    p = gate.acquire() => p,
                };

                let outcome = manager
                    .engine
                    .refresh_auth_and_resume(id, req.updated_url, req.updated_headers, cancel_rx)
                    .await;
                drop(permit);
                manager.remove_active_job(id, run_id);
                manager.handle_execution_outcome(id, outcome);
            })
        })?;
        let _ = self
            .store
            .record_event(Some(id), "auth_refreshed", "supplied fresh auth/URL");
        Ok(())
    }

    /// Signals cancellation if active and removes the transfer record from SQLite.
    pub fn remove(&self, id: TransferId) -> Result<(), CoreError> {
        if let Ok(mut guard) = self.jobs.lock()
            && let Some(job) = guard.remove(&id)
        {
            let _ = job.cancel_tx.send(true);
            job.handle.abort();
        }
        self.store.delete_transfer(id)?;
        Ok(())
    }

    /// Lists all transfers merged with live throughput/RTT telemetry.
    pub fn list_transfers(&self) -> Result<Vec<TransferSummary>, CoreError> {
        let records = self.store.list_transfers()?;
        let live_map: HashMap<TransferId, TransferProgress> = self
            .jobs
            .lock()
            .map_err(|_| CoreError::Storage("daemon jobs lock poisoned".to_owned()))?
            .iter()
            .filter_map(|(&id, job)| job.live_progress.clone().map(|p| (id, p)))
            .collect();

        Ok(records
            .iter()
            .map(|r| record_to_summary(r, live_map.get(&r.id)))
            .collect())
    }

    /// Loads a single transfer summary by ID.
    pub fn get_transfer(&self, id: TransferId) -> Result<TransferSummary, CoreError> {
        let record = self.store.load_transfer(id)?;
        let live = self
            .jobs
            .lock()
            .map_err(|_| CoreError::Storage("daemon jobs lock poisoned".to_owned()))?
            .get(&id)
            .and_then(|job| job.live_progress.clone());
        Ok(record_to_summary(&record, live.as_ref()))
    }

    /// Lists all smart routing rules.
    pub fn list_rules(&self) -> Result<Vec<RoutingRule>, CoreError> {
        self.store.list_routing_rules()
    }

    /// Creates a new smart routing rule.
    pub fn create_rule(&self, req: CreateRoutingRuleRequest) -> Result<RoutingRule, CoreError> {
        let rule = self.store.create_routing_rule(req.into())?;
        let _ = self.store.record_event(
            None,
            "rule_created",
            &format!("rule #{} {}", rule.id, rule.name),
        );
        Ok(rule)
    }

    /// Deletes a smart routing rule by ID.
    pub fn delete_rule(&self, id: u64) -> Result<(), CoreError> {
        self.store.delete_routing_rule(id)
    }

    /// Lists all time-of-day bandwidth schedules.
    pub fn list_schedules(&self) -> Result<Vec<BandwidthScheduleEntry>, CoreError> {
        self.store.list_bandwidth_schedules()
    }

    /// Creates a new bandwidth schedule and evaluates schedules immediately.
    pub fn create_schedule(
        &self,
        req: CreateScheduleRequest,
    ) -> Result<BandwidthScheduleEntry, CoreError> {
        let entry = self.store.create_bandwidth_schedule(req.into())?;
        let _ = self.evaluate_schedules_now();
        Ok(entry)
    }

    /// Deletes a bandwidth schedule and re-evaluates active schedules.
    pub fn delete_schedule(&self, id: u64) -> Result<(), CoreError> {
        self.store.delete_bandwidth_schedule(id)?;
        let _ = self.evaluate_schedules_now();
        Ok(())
    }

    /// Returns aggregate analytics + recent audit events.
    pub fn stats(&self) -> Result<DaemonStatsResponse, CoreError> {
        Ok(DaemonStatsResponse {
            stats: self.store.stats()?,
            recent_events: self.store.list_recent_events(50)?,
        })
    }

    /// Returns daemon protocol version, runtime config, and active/queued counts.
    pub fn status(&self) -> Result<DaemonStatus, CoreError> {
        let records = self.store.list_transfers()?;
        let active_transfers = records
            .iter()
            .filter(|r| {
                matches!(
                    r.state,
                    TransferState::Probing | TransferState::Running | TransferState::Verifying
                )
            })
            .count();
        let queued_transfers = records
            .iter()
            .filter(|r| r.state == TransferState::Queued)
            .count();
        let cfg = self.runtime_config()?;

        Ok(DaemonStatus {
            protocol_version: PROTOCOL_VERSION,
            active_transfers,
            queued_transfers,
            default_profile: cfg.default_profile,
            global_max_rate_bps: cfg.global_max_rate_bps,
            max_concurrent_transfers: cfg.max_concurrent_transfers,
            active_schedule: cfg.active_schedule,
        })
    }

    /// Signals pause on all active transfers and waits briefly for `.part`/SQLite WAL flush.
    pub async fn shutdown(&self) {
        let _ = self.scheduler_shutdown_tx.send(true);
        if let Ok(mut guard) = self.schedule_handle.lock()
            && let Some(h) = guard.take()
        {
            h.abort();
        }

        let mut handles: Vec<JoinHandle<()>> = {
            let Ok(mut guard) = self.jobs.lock() else {
                return;
            };
            guard
                .drain()
                .map(|(_, job)| {
                    let _ = job.cancel_tx.send(true);
                    job.handle
                })
                .collect()
        };

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        for h in &mut handles {
            if tokio::time::timeout_at(deadline, &mut *h).await.is_err() {
                h.abort();
            }
        }

        if let Ok(mut guard) = self.forwarder_handle.lock()
            && let Some(h) = guard.take()
        {
            h.abort();
        }
    }

    /// Atomically verifies `id` is not active, spawns the task, and registers it under a single
    /// lock acquisition so fast-exiting tasks can never leave zombie entries and concurrent
    /// `resume`/`refresh_auth` calls can never double-spawn.
    fn spawn_and_register_job<F>(
        &self,
        id: TransferId,
        run_id: u64,
        cancel_tx: watch::Sender<bool>,
        spawn_fn: F,
    ) -> Result<(), CoreError>
    where
        F: FnOnce() -> JoinHandle<()>,
    {
        let mut guard = self
            .jobs
            .lock()
            .map_err(|_| CoreError::Storage("daemon jobs lock poisoned".to_owned()))?;
        if let Some(existing) = guard.get(&id)
            && !existing.handle.is_finished()
        {
            return Err(CoreError::InvalidStateTransition {
                from: TransferState::Running,
                to: TransferState::Running,
            });
        }
        let handle = spawn_fn();
        guard.insert(
            id,
            ActiveJob {
                run_id,
                cancel_tx,
                handle,
                live_progress: None,
            },
        );
        Ok(())
    }

    fn remove_active_job(&self, id: TransferId, run_id: u64) {
        if let Ok(mut guard) = self.jobs.lock()
            && guard.get(&id).is_some_and(|job| job.run_id == run_id)
        {
            guard.remove(&id);
        }
    }

    fn emit_state_changed(&self, id: TransferId, state: TransferState, message: Option<String>) {
        let _ = self
            .events_tx
            .send(DaemonEvent::StateChanged { id, state, message });
    }

    fn handle_execution_outcome(
        &self,
        id: TransferId,
        outcome: Result<TransferOutcome, CoreError>,
    ) {
        match outcome {
            Ok(TransferOutcome::Completed {
                bytes_downloaded, ..
            }) => {
                let _ = self.store.record_event(
                    Some(id),
                    "completed",
                    &format!("completed ({bytes_downloaded} bytes)"),
                );
                self.emit_state_changed(id, TransferState::Completed, None);
            }
            Ok(TransferOutcome::Extracted {
                extracted_files, ..
            }) => {
                let msg = format!("extracted {} file(s)", extracted_files.len());
                let _ = self.store.record_event(Some(id), "extracted", &msg);
                self.emit_state_changed(id, TransferState::Completed, Some(msg));
            }
            Ok(TransferOutcome::DeltaSynced {
                reused_bytes,
                fetched_bytes,
                ..
            }) => {
                let msg =
                    format!("delta-synced (reused {reused_bytes} B, fetched {fetched_bytes} B)");
                let _ = self.store.record_event(Some(id), "delta_synced", &msg);
                self.emit_state_changed(id, TransferState::Completed, Some(msg));
            }
            Ok(TransferOutcome::Paused { .. }) => {
                self.emit_state_changed(id, TransferState::Paused, Some("paused".to_owned()));
            }
            Ok(TransferOutcome::NeedsAuthRefresh { .. }) => {
                let _ = self.store.record_event(
                    Some(id),
                    "needs_auth_refresh",
                    "authentication refresh required (401/403/410)",
                );
                self.emit_state_changed(
                    id,
                    TransferState::NeedsAuthRefresh,
                    Some("authentication refresh required".to_owned()),
                );
            }
            Err(err) => {
                let _ = self.store.transition_state(id, TransferState::Failed);
                let _ = self
                    .store
                    .record_event(Some(id), "failed", &err.to_string());
                self.emit_state_changed(id, TransferState::Failed, Some(err.to_string()));
            }
        }
    }
}

fn record_to_summary(record: &TransferRecord, live: Option<&TransferProgress>) -> TransferSummary {
    let filename = record
        .output_path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("download.bin")
        .to_owned();
    let stored_bytes = total_completed_bytes(&record.completed_ranges);

    let (bytes_downloaded, total_bytes, speed_bps, active_connections, queue_delay_ms) = match live
    {
        Some(p) => (
            p.bytes_downloaded.max(stored_bytes),
            p.total_bytes.or(record.total_bytes),
            p.speed_bps,
            p.active_connections,
            p.queue_delay_ms,
        ),
        None => (stored_bytes, record.total_bytes, 0.0, 0, 0.0),
    };

    TransferSummary {
        id: record.id,
        filename,
        primary_url: record.primary_url.clone(),
        output_path: record.output_path.to_string_lossy().into_owned(),
        state: record.state,
        bytes_downloaded,
        total_bytes,
        speed_bps,
        active_connections,
        queue_delay_ms,
        priority: record.priority,
        delta_saved_bytes: record.delta_saved_bytes,
    }
}

fn validate_http_url(raw: &str) -> Result<(), CoreError> {
    let parsed = Url::parse(raw).map_err(|_| CoreError::InvalidUrl(raw.to_owned()))?;
    match parsed.scheme() {
        "http" | "https" if parsed.has_host() => Ok(()),
        _ => Err(CoreError::InvalidUrl(raw.to_owned())),
    }
}

async fn wait_for_cancel(mut cancel: watch::Receiver<bool>) {
    if *cancel.borrow() {
        return;
    }
    while cancel.changed().await.is_ok() {
        if *cancel.borrow() {
            return;
        }
    }
    std::future::pending::<()>().await;
}
