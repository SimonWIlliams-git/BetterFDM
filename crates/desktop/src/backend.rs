use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use betterfdm_core::delta::{DeltaManifest, FastCdcConfig};
use betterfdm_core::rules::{BandwidthScheduleEntry, RoutingRule};
use betterfdm_core::{CongestionProfile, TransferId};
use betterfdm_daemon::{DaemonConfig, QueueManager};
use betterfdm_proto::{
    AddTransferRequest, AuthRefreshRequest, BatchEnqueueRequest, CreateRoutingRuleRequest,
    CreateScheduleRequest, DaemonEvent, DaemonRuntimeConfig, DaemonStatsResponse,
    MetalinkImportRequest, RemoteZipEntryDto, RemoteZipExtractRequest, RemoteZipInspectRequest,
    TransferSummary, UpdateDaemonConfigRequest, default_db_path,
};
use eframe::egui;
use tokio::runtime::Runtime;
use tokio::sync::broadcast;

use crate::theme::default_downloads_dir;

/// Live snapshot shared cleanly between the async Tokio engine and the `egui` UI thread.
#[derive(Debug, Clone)]
pub struct UiSnapshot {
    pub transfers: Vec<TransferSummary>,
    pub runtime_config: DaemonRuntimeConfig,
    pub rules: Vec<RoutingRule>,
    pub schedules: Vec<BandwidthScheduleEntry>,
    pub stats: Option<DaemonStatsResponse>,
    pub speed_history: VecDeque<f64>,
    pub total_speed_bps: f64,
    pub max_queue_delay_ms: f64,
    pub zip_loading: bool,
    pub zip_metadata_bytes: u64,
    pub zip_entries: Vec<RemoteZipEntryDto>,
    pub zip_status: Option<String>,
    pub delta_busy: bool,
    pub delta_status: Option<String>,
    pub banner: Option<(String, bool, Instant)>,
}

impl Default for UiSnapshot {
    fn default() -> Self {
        let mut hist = VecDeque::with_capacity(48);
        for _ in 0..48 {
            hist.push_back(0.0);
        }
        Self {
            transfers: Vec::new(),
            runtime_config: DaemonRuntimeConfig {
                default_profile: CongestionProfile::Balanced,
                global_max_rate_bps: None,
                max_concurrent_transfers: 4,
                active_schedule: None,
            },
            rules: Vec::new(),
            schedules: Vec::new(),
            stats: None,
            speed_history: hist,
            total_speed_bps: 0.0,
            max_queue_delay_ms: 0.0,
            zip_loading: false,
            zip_metadata_bytes: 0,
            zip_entries: Vec::new(),
            zip_status: None,
            delta_busy: false,
            delta_status: None,
            banner: None,
        }
    }
}

/// Non-blocking bridge to the embedded in-process BetterFDM `QueueManager` + Tokio runtime.
pub struct DesktopBackend {
    rt: Runtime,
    manager: Arc<QueueManager>,
    pub default_download_dir: PathBuf,
    snapshot: Arc<Mutex<UiSnapshot>>,
    repaint_ctx: Arc<Mutex<Option<egui::Context>>>,
}

impl DesktopBackend {
    /// Initializes the background Tokio runtime and in-process `QueueManager` (zero external daemon required).
    pub fn start() -> Result<Self, String> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("betterfdm-engine")
            .build()
            .map_err(|e| format!("failed to start async runtime: {e}"))?;

        let default_download_dir = default_downloads_dir();
        let cfg = DaemonConfig {
            db_path: default_db_path(),
            default_output_dir: default_download_dir.clone(),
            token_path: None,
            enable_webui: false,
            auto_resume_recovered: false,
            ..DaemonConfig::default()
        };

        let manager = {
            let _guard = rt.enter();
            QueueManager::new(&cfg).map_err(|e| format!("failed to initialize engine: {e}"))?
        };

        let snapshot = Arc::new(Mutex::new(UiSnapshot::default()));
        let repaint_ctx: Arc<Mutex<Option<egui::Context>>> = Arc::new(Mutex::new(None));

        let backend = Self {
            rt,
            manager,
            default_download_dir,
            snapshot,
            repaint_ctx,
        };
        backend.refresh_all_sync();
        backend.spawn_event_listener();
        Ok(backend)
    }

    /// Registers the `egui::Context` so background engine events trigger smooth UI repaints.
    pub fn attach_egui_ctx(&self, ctx: egui::Context) {
        if let Ok(mut guard) = self.repaint_ctx.lock() {
            *guard = Some(ctx);
        }
    }

    /// Returns a cloned snapshot for the current frame.
    #[must_use]
    pub fn snapshot(&self) -> UiSnapshot {
        self.snapshot.lock().map(|g| g.clone()).unwrap_or_default()
    }

    /// Displays a transient status banner (green if `is_ok`, rose if error).
    pub fn set_banner(&self, msg: impl Into<String>, is_ok: bool) {
        if let Ok(mut g) = self.snapshot.lock() {
            g.banner = Some((msg.into(), is_ok, Instant::now()));
        }
        self.request_repaint();
    }

    fn request_repaint(&self) {
        if let Ok(guard) = self.repaint_ctx.lock()
            && let Some(ref ctx) = *guard
        {
            ctx.request_repaint();
        }
    }

    fn spawn_event_listener(&self) {
        let manager = Arc::clone(&self.manager);
        let snap = Arc::clone(&self.snapshot);
        let repaint = Arc::clone(&self.repaint_ctx);

        self.rt.spawn(async move {
            let mut rx = manager.subscribe();
            let mut ticker = tokio::time::interval(Duration::from_millis(500));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    evt = rx.recv() => {
                        match evt {
                            Ok(DaemonEvent::Progress(_)) | Ok(DaemonEvent::StateChanged { .. }) | Ok(DaemonEvent::ConfigChanged(_)) | Ok(DaemonEvent::Snapshot { .. }) => {
                                sync_snapshot(&manager, &snap, false);
                                if let Ok(g) = repaint.lock()
                                    && let Some(ref ctx) = *g
                                {
                                    ctx.request_repaint();
                                }
                            }
                            Err(broadcast::error::RecvError::Lagged(_)) => {
                                sync_snapshot(&manager, &snap, false);
                            }
                            Err(broadcast::error::RecvError::Closed) => break,
                        }
                    }
                    _ = ticker.tick() => {
                        let had_activity = sync_snapshot(&manager, &snap, true);
                        if had_activity
                            && let Ok(g) = repaint.lock()
                            && let Some(ref ctx) = *g
                        {
                            ctx.request_repaint();
                        }
                    }
                }
            }
        });
    }

    /// Refreshes transfers, config, rules, schedules, and stats immediately.
    pub fn refresh_all_sync(&self) {
        sync_snapshot(&self.manager, &self.snapshot, false);
        if let Ok(mut g) = self.snapshot.lock() {
            if let Ok(rules) = self.manager.list_rules() {
                g.rules = rules;
            }
            if let Ok(schedules) = self.manager.list_schedules() {
                g.schedules = schedules;
            }
            if let Ok(stats) = self.manager.stats() {
                g.stats = Some(stats);
            }
        }
        self.request_repaint();
    }

    pub fn enqueue(&self, req: AddTransferRequest) {
        let _guard = self.rt.enter();
        match self.manager.enqueue(req) {
            Ok(id) => {
                self.set_banner(format!("Download #{id} started."), true);
                self.refresh_all_sync();
            }
            Err(err) => self.set_banner(format!("Could not start download: {err}"), false),
        }
    }

    pub fn import_batch_file(&self, path: PathBuf, output_dir: String, profile: CongestionProfile) {
        let raw = match std::fs::read_to_string(&path) {
            Ok(s) => s,
            Err(err) => {
                self.set_banner(format!("Could not read {}: {err}", path.display()), false);
                return;
            }
        };
        let urls: Vec<String> = raw
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .map(str::to_owned)
            .collect();
        let _guard = self.rt.enter();
        match self.manager.enqueue_batch(BatchEnqueueRequest {
            urls,
            output_dir: Some(output_dir),
            headers: Vec::new(),
            congestion_profile: profile,
            max_rate_bps: None,
            priority: None,
        }) {
            Ok(res) => {
                self.set_banner(
                    format!(
                        "Queued {} download(s) from batch file (skipped {}).",
                        res.ids.len(),
                        res.skipped.len()
                    ),
                    true,
                );
                self.refresh_all_sync();
            }
            Err(err) => self.set_banner(format!("Batch import failed: {err}"), false),
        }
    }

    pub fn import_metalink_file(
        &self,
        path: PathBuf,
        output_dir: String,
        profile: CongestionProfile,
    ) {
        let xml = match std::fs::read_to_string(&path) {
            Ok(s) => s,
            Err(err) => {
                self.set_banner(format!("Could not read Metalink: {err}"), false);
                return;
            }
        };
        let manager = Arc::clone(&self.manager);
        let snap = Arc::clone(&self.snapshot);
        let repaint = Arc::clone(&self.repaint_ctx);
        self.rt.spawn(async move {
            let res = manager
                .import_metalink(MetalinkImportRequest {
                    url: None,
                    xml: Some(xml),
                    headers: Vec::new(),
                    output_dir: Some(output_dir),
                    congestion_profile: profile,
                    max_rate_bps: None,
                })
                .await;
            if let Ok(mut g) = snap.lock() {
                match res {
                    Ok(ok) => {
                        g.banner = Some((
                            format!("Queued {} file(s) from Metalink.", ok.ids.len()),
                            true,
                            Instant::now(),
                        ));
                    }
                    Err(err) => {
                        g.banner = Some((format!("Metalink error: {err}"), false, Instant::now()));
                    }
                }
            }
            sync_snapshot(&manager, &snap, false);
            if let Ok(r) = repaint.lock()
                && let Some(ref ctx) = *r
            {
                ctx.request_repaint();
            }
        });
    }

    pub fn pause(&self, id: TransferId) {
        match self.manager.pause(id) {
            Ok(()) => self.refresh_all_sync(),
            Err(err) => self.set_banner(format!("Pause failed: {err}"), false),
        }
    }

    pub fn resume(&self, id: TransferId) {
        let _guard = self.rt.enter();
        match self.manager.resume(id, Vec::new()) {
            Ok(()) => self.refresh_all_sync(),
            Err(err) => self.set_banner(format!("Resume failed: {err}"), false),
        }
    }

    pub fn pause_all(&self) {
        match self.manager.pause_all() {
            Ok(n) => {
                self.set_banner(format!("Paused {n} transfer(s)."), true);
                self.refresh_all_sync();
            }
            Err(err) => self.set_banner(format!("Pause all failed: {err}"), false),
        }
    }

    pub fn resume_all(&self) {
        let _guard = self.rt.enter();
        match self.manager.resume_all() {
            Ok(n) => {
                self.set_banner(format!("Resumed {n} transfer(s)."), true);
                self.refresh_all_sync();
            }
            Err(err) => self.set_banner(format!("Resume all failed: {err}"), false),
        }
    }

    pub fn remove(&self, id: TransferId) {
        match self.manager.remove(id) {
            Ok(()) => self.refresh_all_sync(),
            Err(err) => self.set_banner(format!("Remove failed: {err}"), false),
        }
    }

    pub fn refresh_auth(
        &self,
        id: TransferId,
        updated_url: Option<String>,
        updated_headers: Vec<(String, String)>,
    ) {
        let _guard = self.rt.enter();
        match self.manager.refresh_auth(AuthRefreshRequest {
            id,
            updated_url,
            updated_headers,
        }) {
            Ok(()) => {
                self.set_banner(format!("Verified fresh link and resumed #{id}."), true);
                self.refresh_all_sync();
            }
            Err(err) => self.set_banner(format!("Link refresh failed: {err}"), false),
        }
    }

    pub fn update_config(&self, req: UpdateDaemonConfigRequest) {
        match self.manager.update_config(req) {
            Ok(cfg) => {
                self.set_banner(
                    format!("Speed mode set to {:?}.", cfg.default_profile),
                    true,
                );
                self.refresh_all_sync();
            }
            Err(err) => self.set_banner(format!("Config update failed: {err}"), false),
        }
    }

    pub fn create_rule(&self, req: CreateRoutingRuleRequest) {
        match self.manager.create_rule(req) {
            Ok(rule) => {
                self.set_banner(format!("Added auto-sort rule '{}'.", rule.name), true);
                self.refresh_all_sync();
            }
            Err(err) => self.set_banner(format!("Invalid rule: {err}"), false),
        }
    }

    pub fn delete_rule(&self, id: u64) {
        match self.manager.delete_rule(id) {
            Ok(()) => {
                self.set_banner(format!("Deleted rule #{id}."), true);
                self.refresh_all_sync();
            }
            Err(err) => self.set_banner(format!("Delete rule failed: {err}"), false),
        }
    }

    pub fn create_schedule(&self, req: CreateScheduleRequest) {
        match self.manager.create_schedule(req) {
            Ok(entry) => {
                self.set_banner(format!("Saved schedule '{}'.", entry.name), true);
                self.refresh_all_sync();
            }
            Err(err) => self.set_banner(format!("Invalid schedule: {err}"), false),
        }
    }

    pub fn delete_schedule(&self, id: u64) {
        match self.manager.delete_schedule(id) {
            Ok(()) => {
                self.set_banner(format!("Deleted schedule #{id}."), true);
                self.refresh_all_sync();
            }
            Err(err) => self.set_banner(format!("Delete schedule failed: {err}"), false),
        }
    }

    pub fn inspect_remote_zip(&self, url: String) {
        if let Ok(mut g) = self.snapshot.lock() {
            g.zip_loading = true;
            g.zip_status = Some("Fetching ZIP directory (<= 64 KB)...".to_owned());
            g.zip_entries.clear();
        }
        self.request_repaint();

        let manager = Arc::clone(&self.manager);
        let snap = Arc::clone(&self.snapshot);
        let repaint = Arc::clone(&self.repaint_ctx);

        self.rt.spawn(async move {
            let res = manager
                .inspect_remote_zip(RemoteZipInspectRequest {
                    url,
                    headers: Vec::new(),
                })
                .await;
            if let Ok(mut g) = snap.lock() {
                g.zip_loading = false;
                match res {
                    Ok(ok) => {
                        g.zip_metadata_bytes = ok.metadata_bytes_fetched;
                        g.zip_entries = ok.entries;
                        g.zip_status = Some(format!(
                            "Found {} file(s) using only {} of network traffic.",
                            g.zip_entries.len(),
                            crate::theme::fmt_bytes(g.zip_metadata_bytes)
                        ));
                    }
                    Err(err) => {
                        g.zip_status = Some(format!("Inspect failed: {err}"));
                    }
                }
            }
            if let Ok(r) = repaint.lock()
                && let Some(ref ctx) = *r
            {
                ctx.request_repaint();
            }
        });
    }

    pub fn extract_remote_zip(&self, url: String, output_dir: String, entries: Vec<String>) {
        if let Ok(mut g) = self.snapshot.lock() {
            g.zip_loading = true;
            g.zip_status = Some(format!("Extracting {} selected file(s)...", entries.len()));
        }
        self.request_repaint();

        let manager = Arc::clone(&self.manager);
        let snap = Arc::clone(&self.snapshot);
        let repaint = Arc::clone(&self.repaint_ctx);

        self.rt.spawn(async move {
            let res = manager
                .extract_remote_zip(RemoteZipExtractRequest {
                    url,
                    headers: Vec::new(),
                    output_dir: Some(output_dir),
                    pattern: None,
                    entries,
                })
                .await;
            if let Ok(mut g) = snap.lock() {
                g.zip_loading = false;
                match res {
                    Ok(ok) => {
                        g.zip_status = Some(format!(
                            "Extracted {} file(s) ({}) to {} using {} downloaded.",
                            ok.extracted_files.len(),
                            crate::theme::fmt_bytes(ok.total_extracted_bytes),
                            ok.output_dir,
                            crate::theme::fmt_bytes(ok.range_bytes_fetched)
                        ));
                    }
                    Err(err) => {
                        g.zip_status = Some(format!("Extraction failed: {err}"));
                    }
                }
            }
            if let Ok(r) = repaint.lock()
                && let Some(ref ctx) = *r
            {
                ctx.request_repaint();
            }
        });
    }

    pub fn create_delta_manifest(&self, input_file: PathBuf, avg_kb: usize) {
        if let Ok(mut g) = self.snapshot.lock() {
            g.delta_busy = true;
            g.delta_status = Some(format!("Indexing {}...", input_file.display()));
        }
        self.request_repaint();

        let snap = Arc::clone(&self.snapshot);
        let repaint = Arc::clone(&self.repaint_ctx);

        self.rt.spawn_blocking(move || {
            let outcome = (|| -> Result<String, String> {
                let cfg = FastCdcConfig::with_avg_size(avg_kb.saturating_mul(1024))
                    .map_err(|e| e.to_string())?;
                let manifest =
                    DeltaManifest::from_file(&input_file, cfg).map_err(|e| e.to_string())?;
                let json = manifest.to_json_pretty().map_err(|e| e.to_string())?;
                let out_path = PathBuf::from(format!("{}.bfdm-delta.json", input_file.display()));
                std::fs::write(&out_path, json).map_err(|e| e.to_string())?;
                Ok(format!(
                    "Created {} ({} chunks, {}).",
                    out_path.display(),
                    manifest.chunks.len(),
                    crate::theme::fmt_bytes(manifest.total_bytes)
                ))
            })();

            if let Ok(mut g) = snap.lock() {
                g.delta_busy = false;
                match outcome {
                    Ok(msg) => g.delta_status = Some(msg),
                    Err(err) => g.delta_status = Some(format!("Manifest creation failed: {err}")),
                }
            }
            if let Ok(r) = repaint.lock()
                && let Some(ref ctx) = *r
            {
                ctx.request_repaint();
            }
        });
    }

    /// Gracefully pauses active jobs and flushes SQLite WAL on window close.
    pub fn shutdown(&self) {
        self.rt.block_on(self.manager.shutdown());
    }
}

fn sync_snapshot(
    manager: &QueueManager,
    snap: &Mutex<UiSnapshot>,
    record_spark_sample: bool,
) -> bool {
    let transfers = manager.list_transfers().unwrap_or_default();
    let cfg = manager.runtime_config().ok();
    let stats = manager.stats().ok();

    let mut total_speed = 0.0f64;
    let mut max_rtt = 0.0f64;
    let mut any_active = false;
    for t in &transfers {
        if matches!(
            t.state,
            betterfdm_core::TransferState::Running
                | betterfdm_core::TransferState::Probing
                | betterfdm_core::TransferState::Verifying
        ) {
            any_active = true;
            total_speed += t.speed_bps;
            if t.queue_delay_ms > max_rtt {
                max_rtt = t.queue_delay_ms;
            }
        }
    }

    if let Ok(mut g) = snap.lock() {
        g.transfers = transfers;
        if let Some(c) = cfg {
            g.runtime_config = c;
        }
        if let Some(s) = stats {
            g.stats = Some(s);
        }
        g.total_speed_bps = total_speed;
        g.max_queue_delay_ms = max_rtt;
        if record_spark_sample {
            g.speed_history.push_back(total_speed);
            if g.speed_history.len() > 48 {
                g.speed_history.pop_front();
            }
        }
        if let Some((_, _, ts)) = g.banner
            && ts.elapsed() > Duration::from_secs(6)
        {
            g.banner = None;
        }
    }

    any_active
}
