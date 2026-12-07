use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, watch};
use tokio::task::{JoinHandle, JoinSet};
use url::Url;

use crate::congestion::{GlobalRateLimiter, PacerConfig, TokenBucketPacer};
use crate::delta::{
    DeltaManifestSource, DeltaSyncConfig, DeltaSyncReport, DeltaSyncRequest, execute_delta_sync,
};
use crate::error::CoreError;
use crate::metalink::{MetalinkDocument, fetch_metalink};
use crate::pipeline::{
    ExtractionMode, RemoteZipArchive, StreamExtractConfig, StreamFormat, stream_extract_from_http,
};
use crate::protocol::{HttpClient, MirrorPool, ProbeConfig, RemoteMetadata};
use crate::scheduler::{AdaptiveConcurrencyController, RangeScheduler, SchedulerConfig};
use crate::security::{filter_headers_for_target, sanitize_filename};
use crate::state::{StateStore, TransferRecord, total_completed_bytes};
use crate::storage::{
    BufferPool, DiskWriter, ExpectedHash, FrontierHasher, PooledBuffer, StorageConfig,
    ZeroWasteFile,
};
use crate::types::{ByteRange, MirrorSpec, TransferId, TransferState};

const VALIDATION_SAMPLE_BYTES: usize = 4096;

/// Ensures any background active-RTT probe loop is aborted immediately when a transfer exits.
struct ProbeLoopGuard(Option<JoinHandle<()>>);

impl Drop for ProbeLoopGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

/// Input specification for initiating a download through `TransferEngine`.
#[derive(Debug, Clone)]
pub struct DownloadRequest {
    pub primary_url: String,
    pub mirrors: Vec<MirrorSpec>,
    pub headers: Vec<(String, String)>,
    pub output_dir: PathBuf,
    pub filename_override: Option<String>,
    pub expected_hash: Option<ExpectedHash>,
    pub pacer_config: Option<PacerConfig>,
    pub extraction_mode: ExtractionMode,
    pub extract_config: StreamExtractConfig,
    /// Optional `(seed_path, manifest)` to run FastCDC HTTP Range delta-sync instead of full fetch.
    pub delta_seed: Option<(PathBuf, DeltaManifestSource)>,
}

impl DownloadRequest {
    /// Creates a standard download request with default Phase 4 options.
    #[must_use]
    pub fn new(primary_url: impl Into<String>, output_dir: PathBuf) -> Self {
        Self {
            primary_url: primary_url.into(),
            mirrors: Vec::new(),
            headers: Vec::new(),
            output_dir,
            filename_override: None,
            expected_hash: None,
            pacer_config: None,
            extraction_mode: ExtractionMode::None,
            extract_config: StreamExtractConfig::default(),
            delta_seed: None,
        }
    }
}

/// Terminal or pause outcome returned by `TransferEngine` execution methods.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransferOutcome {
    Completed {
        id: TransferId,
        output_path: PathBuf,
        bytes_downloaded: u64,
        stolen_chunks: u64,
        verified_hash: Option<String>,
    },
    Extracted {
        id: TransferId,
        output_dir: PathBuf,
        extracted_files: Vec<PathBuf>,
        total_extracted_bytes: u64,
        compressed_bytes: u64,
    },
    DeltaSynced {
        id: TransferId,
        output_path: PathBuf,
        total_bytes: u64,
        reused_bytes: u64,
        fetched_bytes: u64,
        verified_blake3: String,
    },
    Paused {
        id: TransferId,
        bytes_downloaded: u64,
        total_bytes: Option<u64>,
    },
    NeedsAuthRefresh {
        id: TransferId,
        bytes_downloaded: u64,
        total_bytes: Option<u64>,
    },
}

/// Live telemetry snapshot emitted by `TransferEngine` during active transfers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TransferProgress {
    pub id: TransferId,
    pub state: TransferState,
    pub bytes_downloaded: u64,
    pub total_bytes: Option<u64>,
    pub speed_bps: f64,
    pub active_connections: usize,
    pub stolen_chunks: u64,
    pub queue_delay_ms: f64,
    pub pacer_throttled: bool,
}

/// Coordinates probing, multi-mirror work-stealing downloads, RTT pacing, streaming verification,
/// zero-merge disk I/O, streaming extraction, and SQLite WAL persistence.
#[derive(Clone)]
pub struct TransferEngine {
    http: HttpClient,
    store: StateStore,
    scheduler_cfg: SchedulerConfig,
    storage_cfg: StorageConfig,
    pacer_cfg: PacerConfig,
    global_limiter: Option<Arc<GlobalRateLimiter>>,
    progress_tx: Option<broadcast::Sender<TransferProgress>>,
}

impl TransferEngine {
    /// Creates a new `TransferEngine` with default `PacerConfig`.
    pub fn new(
        store: StateStore,
        probe_cfg: ProbeConfig,
        scheduler_cfg: SchedulerConfig,
        storage_cfg: StorageConfig,
    ) -> Result<Self, CoreError> {
        let http = HttpClient::new(probe_cfg)?;
        Ok(Self {
            http,
            store,
            scheduler_cfg,
            storage_cfg,
            pacer_cfg: PacerConfig::default(),
            global_limiter: None,
            progress_tx: None,
        })
    }

    /// Attaches a daemon-wide shared `GlobalRateLimiter` enforced across all transfers.
    #[must_use]
    pub fn with_global_limiter(mut self, limiter: Arc<GlobalRateLimiter>) -> Self {
        self.global_limiter = Some(limiter);
        self
    }

    /// Configures the default anti-bufferbloat `PacerConfig` used by this engine.
    #[must_use]
    pub fn with_pacer_config(mut self, pacer_cfg: PacerConfig) -> Self {
        self.pacer_cfg = pacer_cfg;
        self
    }

    /// Attaches a broadcast channel to receive real-time `TransferProgress` telemetry.
    #[must_use]
    pub fn with_progress_sender(
        mut self,
        progress_tx: broadcast::Sender<TransferProgress>,
    ) -> Self {
        self.progress_tx = Some(progress_tx);
        self
    }

    fn emit_progress(&self, progress: TransferProgress) {
        if let Some(ref tx) = self.progress_tx {
            let _ = tx.send(progress);
        }
    }

    /// Exposes the underlying `HttpClient`.
    #[must_use]
    pub fn http(&self) -> &HttpClient {
        &self.http
    }

    /// Exposes the underlying `StateStore`.
    #[must_use]
    pub fn store(&self) -> &StateStore {
        &self.store
    }

    /// Opens a remote ZIP archive via HTTP `Range` (reads only tail Central Directory) for listing
    /// or selective extraction.
    pub async fn open_remote_zip(
        &self,
        url: &str,
        headers: &[(String, String)],
    ) -> Result<RemoteZipArchive, CoreError> {
        RemoteZipArchive::open(&self.http, url, headers).await
    }

    /// Executes a standalone FastCDC HTTP Range delta-sync transfer.
    pub async fn delta_sync(
        &self,
        request: DeltaSyncRequest,
        cfg: DeltaSyncConfig,
        cancel: watch::Receiver<bool>,
    ) -> Result<DeltaSyncReport, CoreError> {
        execute_delta_sync(&self.http, request, cfg, cancel).await
    }

    /// Fetches and validates a remote RFC 5854 Metalink v4 document.
    pub async fn fetch_metalink(
        &self,
        url: &str,
        headers: &[(String, String)],
    ) -> Result<MetalinkDocument, CoreError> {
        fetch_metalink(&self.http, url, headers).await
    }

    /// Probes, persists, and executes a new transfer until completion, extraction, pause, or auth refresh.
    pub async fn start_or_resume(
        &self,
        request: DownloadRequest,
        cancel: watch::Receiver<bool>,
    ) -> Result<TransferOutcome, CoreError> {
        let provisional_name = request
            .filename_override
            .as_deref()
            .and_then(|s| sanitize_filename(s).ok())
            .unwrap_or_else(|| "download.bin".to_owned());
        let provisional_out = request.output_dir.join(provisional_name);
        let provisional_part = ZeroWasteFile::part_path_for(&provisional_out);

        let record = self.store.create_transfer(
            &request.primary_url,
            &request.mirrors,
            &provisional_out,
            &provisional_part,
        )?;

        if let Some(ref expected) = request.expected_hash {
            self.store.set_expected_hash(record.id, Some(expected))?;
        }

        self.execute_queued_transfer(record.id, request, cancel)
            .await
    }

    /// Probes and executes a transfer that was already persisted in `Queued` state under `id`.
    pub async fn execute_queued_transfer(
        &self,
        id: TransferId,
        request: DownloadRequest,
        cancel: watch::Receiver<bool>,
    ) -> Result<TransferOutcome, CoreError> {
        if *cancel.borrow() {
            let _ = self.store.transition_state(id, TransferState::Paused);
            return Ok(TransferOutcome::Paused {
                id,
                bytes_downloaded: 0,
                total_bytes: None,
            });
        }

        self.store.transition_state(id, TransferState::Probing)?;
        self.emit_progress(TransferProgress {
            id,
            state: TransferState::Probing,
            bytes_downloaded: 0,
            total_bytes: None,
            speed_bps: 0.0,
            active_connections: 0,
            stolen_chunks: 0,
            queue_delay_ms: 0.0,
            pacer_throttled: false,
        });

        // If caller supplied a FastCDC seed + manifest, execute delta-sync directly.
        if let Some((seed_path, manifest_src)) = request.delta_seed {
            self.store.transition_state(id, TransferState::Running)?;
            let delta_req = DeltaSyncRequest {
                source_url: request.primary_url,
                mirrors: request.mirrors,
                headers: request.headers,
                seed_path,
                manifest: manifest_src,
                output_dir: request.output_dir,
                filename_override: request.filename_override,
            };
            let delta_cfg = DeltaSyncConfig {
                max_concurrent_fetches: self.scheduler_cfg.max_connections.clamp(1, 16),
                storage_cfg: self.storage_cfg.clone(),
                pacer_cfg: Some(
                    request
                        .pacer_config
                        .unwrap_or_else(|| self.pacer_cfg.clone()),
                ),
                ..DeltaSyncConfig::default()
            };
            match execute_delta_sync(&self.http, delta_req, delta_cfg, cancel).await {
                Ok(report) => {
                    let part = ZeroWasteFile::part_path_for(&report.output_path);
                    let _ = self.store.update_paths(id, &report.output_path, &part);
                    let _ = self
                        .store
                        .update_metadata(id, Some(report.total_bytes), None, None);
                    if report.total_bytes > 0
                        && let Ok(full_range) = ByteRange::new(0, report.total_bytes)
                    {
                        let _ = self.store.save_completed_ranges(id, &[full_range]);
                    }
                    if report.reused_bytes > 0 {
                        let _ = self.store.set_delta_saved_bytes(id, report.reused_bytes);
                    }
                    self.store.transition_state(id, TransferState::Completed)?;
                    self.emit_progress(TransferProgress {
                        id,
                        state: TransferState::Completed,
                        bytes_downloaded: report.total_bytes,
                        total_bytes: Some(report.total_bytes),
                        speed_bps: 0.0,
                        active_connections: 0,
                        stolen_chunks: 0,
                        queue_delay_ms: 0.0,
                        pacer_throttled: false,
                    });
                    return Ok(TransferOutcome::DeltaSynced {
                        id,
                        output_path: report.output_path,
                        total_bytes: report.total_bytes,
                        reused_bytes: report.reused_bytes,
                        fetched_bytes: report.fetched_bytes,
                        verified_blake3: report.verified_blake3,
                    });
                }
                Err(CoreError::Cancelled) => {
                    let _ = self.store.transition_state(id, TransferState::Paused);
                    return Ok(TransferOutcome::Paused {
                        id,
                        bytes_downloaded: 0,
                        total_bytes: None,
                    });
                }
                Err(CoreError::AuthRequired { .. }) => {
                    let _ = self
                        .store
                        .transition_state(id, TransferState::NeedsAuthRefresh);
                    return Ok(TransferOutcome::NeedsAuthRefresh {
                        id,
                        bytes_downloaded: 0,
                        total_bytes: None,
                    });
                }
                Err(err) => {
                    let _ = self.store.transition_state(id, TransferState::Failed);
                    return Err(err);
                }
            }
        }

        let mirror_pool = Arc::new(Mutex::new(MirrorPool::new(
            &request.primary_url,
            &request.mirrors,
        )));

        let (_mirror_idx, meta) = match self
            .probe_with_failover(&mirror_pool, &request.headers)
            .await
        {
            Ok(res) => res,
            Err(CoreError::AuthRequired { .. }) => {
                let _ = self
                    .store
                    .transition_state(id, TransferState::NeedsAuthRefresh);
                self.emit_progress(TransferProgress {
                    id,
                    state: TransferState::NeedsAuthRefresh,
                    bytes_downloaded: 0,
                    total_bytes: None,
                    speed_bps: 0.0,
                    active_connections: 0,
                    stolen_chunks: 0,
                    queue_delay_ms: 0.0,
                    pacer_throttled: false,
                });
                return Ok(TransferOutcome::NeedsAuthRefresh {
                    id,
                    bytes_downloaded: 0,
                    total_bytes: None,
                });
            }
            Err(err) => {
                let _ = self.store.transition_state(id, TransferState::Failed);
                return Err(err);
            }
        };

        let filename = match resolve_output_filename(
            request.filename_override.as_deref(),
            meta.suggested_filename.as_deref(),
            &meta.final_url,
        ) {
            Ok(name) => name,
            Err(err) => {
                let _ = self.store.transition_state(id, TransferState::Failed);
                return Err(err);
            }
        };
        let output_path = request.output_dir.join(&filename);
        let part_path = ZeroWasteFile::part_path_for(&output_path);

        self.store.update_paths(id, &output_path, &part_path)?;
        self.store.update_metadata(
            id,
            meta.content_length,
            meta.etag.as_deref(),
            meta.last_modified.as_deref(),
        )?;
        self.store.transition_state(id, TransferState::Running)?;
        self.emit_progress(TransferProgress {
            id,
            state: TransferState::Running,
            bytes_downloaded: 0,
            total_bytes: meta.content_length,
            speed_bps: 0.0,
            active_connections: 0,
            stolen_chunks: 0,
            queue_delay_ms: 0.0,
            pacer_throttled: false,
        });

        let pacer_cfg = request
            .pacer_config
            .clone()
            .unwrap_or_else(|| self.pacer_cfg.clone());
        let pacer = TokenBucketPacer::with_global(pacer_cfg, self.global_limiter.clone());
        let _probe_guard = ProbeLoopGuard(pacer.spawn_active_probe_loop(cancel.clone()));

        match request.extraction_mode {
            ExtractionMode::StreamTar => {
                let format = StreamFormat::detect_from_name(&filename).ok_or_else(|| {
                    let _ = self.store.transition_state(id, TransferState::Failed);
                    CoreError::Extraction(format!(
                        "cannot infer streaming archive format from filename {filename:?}"
                    ))
                })?;
                let safe_headers = filter_headers_for_target(
                    &request.primary_url,
                    &meta.final_url,
                    &request.headers,
                );

                match stream_extract_from_http(
                    &self.http,
                    &meta,
                    &safe_headers,
                    &filename,
                    format,
                    request.output_dir.clone(),
                    request.extract_config,
                    Some(pacer),
                    cancel,
                )
                .await
                {
                    Ok(report) => {
                        self.store.transition_state(id, TransferState::Completed)?;
                        self.emit_progress(TransferProgress {
                            id,
                            state: TransferState::Completed,
                            bytes_downloaded: report.compressed_bytes,
                            total_bytes: Some(report.compressed_bytes),
                            speed_bps: 0.0,
                            active_connections: 0,
                            stolen_chunks: 0,
                            queue_delay_ms: 0.0,
                            pacer_throttled: false,
                        });
                        return Ok(TransferOutcome::Extracted {
                            id,
                            output_dir: request.output_dir,
                            extracted_files: report.extracted_files,
                            total_extracted_bytes: report.total_extracted_bytes,
                            compressed_bytes: report.compressed_bytes,
                        });
                    }
                    Err(CoreError::Cancelled) => {
                        let _ = self.store.transition_state(id, TransferState::Paused);
                        return Ok(TransferOutcome::Paused {
                            id,
                            bytes_downloaded: 0,
                            total_bytes: meta.content_length,
                        });
                    }
                    Err(err) => {
                        let _ = self.store.transition_state(id, TransferState::Failed);
                        return Err(err);
                    }
                }
            }
            ExtractionMode::RemoteZip => {
                let safe_headers = filter_headers_for_target(
                    &request.primary_url,
                    &meta.final_url,
                    &request.headers,
                );
                let archive = match RemoteZipArchive::open(
                    &self.http,
                    &meta.final_url,
                    &safe_headers,
                )
                .await
                {
                    Ok(a) => a,
                    Err(err) => {
                        let _ = self.store.transition_state(id, TransferState::Failed);
                        return Err(err);
                    }
                };
                match archive
                    .extract_all(&request.output_dir, Some(pacer), cancel)
                    .await
                {
                    Ok(report) => {
                        self.store.transition_state(id, TransferState::Completed)?;
                        self.emit_progress(TransferProgress {
                            id,
                            state: TransferState::Completed,
                            bytes_downloaded: report.range_bytes_fetched,
                            total_bytes: Some(report.range_bytes_fetched),
                            speed_bps: 0.0,
                            active_connections: 0,
                            stolen_chunks: 0,
                            queue_delay_ms: 0.0,
                            pacer_throttled: false,
                        });
                        return Ok(TransferOutcome::Extracted {
                            id,
                            output_dir: request.output_dir,
                            extracted_files: report.extracted_files,
                            total_extracted_bytes: report.total_extracted_bytes,
                            compressed_bytes: report.range_bytes_fetched,
                        });
                    }
                    Err(CoreError::Cancelled) => {
                        let _ = self.store.transition_state(id, TransferState::Paused);
                        return Ok(TransferOutcome::Paused {
                            id,
                            bytes_downloaded: 0,
                            total_bytes: meta.content_length,
                        });
                    }
                    Err(err) => {
                        let _ = self.store.transition_state(id, TransferState::Failed);
                        return Err(err);
                    }
                }
            }
            ExtractionMode::None => {}
        }

        if meta.accepts_ranges
            && let Some(total_bytes) = meta.content_length
        {
            self.execute_ranged_transfer(
                id,
                output_path,
                total_bytes,
                &[],
                request.primary_url,
                mirror_pool,
                request.headers,
                request.expected_hash,
                pacer,
                cancel,
            )
            .await
        } else {
            self.execute_single_stream(
                id,
                output_path,
                meta.content_length,
                request.primary_url,
                mirror_pool,
                request.headers,
                request.expected_hash,
                pacer,
                cancel,
            )
            .await
        }
    }

    /// Resumes a previously `Paused` (or `Queued`/`Running` after crash) transfer from SQLite state.
    pub async fn resume_transfer(
        &self,
        id: TransferId,
        headers: Vec<(String, String)>,
        cancel: watch::Receiver<bool>,
    ) -> Result<TransferOutcome, CoreError> {
        let record = self.store.load_transfer(id)?;
        if matches!(record.state, TransferState::Completed) {
            return Ok(TransferOutcome::Completed {
                id: record.id,
                output_path: record.output_path,
                bytes_downloaded: total_completed_bytes(&record.completed_ranges),
                stolen_chunks: 0,
                verified_hash: None,
            });
        }
        if record.state == TransferState::NeedsAuthRefresh {
            return Err(CoreError::InvalidStateTransition {
                from: record.state,
                to: TransferState::Running,
            });
        }

        let mirror_pool = Arc::new(Mutex::new(MirrorPool::new(
            &record.primary_url,
            &record.mirrors,
        )));

        let (_idx, meta) = match self.probe_with_failover(&mirror_pool, &headers).await {
            Ok(res) => res,
            Err(CoreError::AuthRequired { .. }) => {
                self.store
                    .transition_state(id, TransferState::NeedsAuthRefresh)?;
                return Ok(TransferOutcome::NeedsAuthRefresh {
                    id,
                    bytes_downloaded: total_completed_bytes(&record.completed_ranges),
                    total_bytes: record.total_bytes,
                });
            }
            Err(err) => return Err(err),
        };

        self.validate_resume_target(&record, &record.primary_url, &meta, &headers)
            .await?;

        let total_bytes = meta.content_length.ok_or_else(|| {
            CoreError::ResumeValidationFailed("server did not report Content-Length".to_owned())
        })?;
        if !meta.accepts_ranges {
            return Err(CoreError::ResumeValidationFailed(
                "server no longer supports Range requests".to_owned(),
            ));
        }

        let pacer =
            TokenBucketPacer::with_global(self.pacer_cfg.clone(), self.global_limiter.clone());
        let _probe_guard = ProbeLoopGuard(pacer.spawn_active_probe_loop(cancel.clone()));

        self.store.transition_state(id, TransferState::Running)?;
        self.execute_ranged_transfer(
            id,
            record.output_path,
            total_bytes,
            &record.completed_ranges,
            record.primary_url,
            mirror_pool,
            headers,
            record.expected_hash,
            pacer,
            cancel,
        )
        .await
    }

    /// Refreshes expired auth/URL on a `NeedsAuthRefresh` transfer, validates identity, and resumes.
    pub async fn refresh_auth_and_resume(
        &self,
        id: TransferId,
        new_url: Option<String>,
        new_headers: Vec<(String, String)>,
        cancel: watch::Receiver<bool>,
    ) -> Result<TransferOutcome, CoreError> {
        let record = self.store.load_transfer(id)?;
        if record.state != TransferState::NeedsAuthRefresh {
            return Err(CoreError::InvalidStateTransition {
                from: record.state,
                to: TransferState::Running,
            });
        }

        let updated_primary = new_url.unwrap_or_else(|| record.primary_url.clone());
        let meta = self.http.probe(&updated_primary, &new_headers).await?;

        self.validate_resume_target(&record, &updated_primary, &meta, &new_headers)
            .await?;

        let total_bytes = meta.content_length.ok_or_else(|| {
            CoreError::ResumeValidationFailed("refreshed URL missing Content-Length".to_owned())
        })?;
        if !meta.accepts_ranges {
            return Err(CoreError::ResumeValidationFailed(
                "refreshed URL does not support Range requests".to_owned(),
            ));
        }

        self.store
            .update_sources(id, &updated_primary, &record.mirrors)?;
        self.store.update_metadata(
            id,
            meta.content_length,
            meta.etag.as_deref(),
            meta.last_modified.as_deref(),
        )?;
        self.store.transition_state(id, TransferState::Running)?;

        let mirror_pool = Arc::new(Mutex::new(MirrorPool::new(
            &updated_primary,
            &record.mirrors,
        )));
        let pacer =
            TokenBucketPacer::with_global(self.pacer_cfg.clone(), self.global_limiter.clone());
        let _probe_guard = ProbeLoopGuard(pacer.spawn_active_probe_loop(cancel.clone()));

        self.execute_ranged_transfer(
            id,
            record.output_path,
            total_bytes,
            &record.completed_ranges,
            updated_primary,
            mirror_pool,
            new_headers,
            record.expected_hash,
            pacer,
            cancel,
        )
        .await
    }

    async fn validate_resume_target(
        &self,
        record: &TransferRecord,
        source_url: &str,
        meta: &RemoteMetadata,
        headers: &[(String, String)],
    ) -> Result<(), CoreError> {
        if let (Some(expected_len), Some(actual_len)) = (record.total_bytes, meta.content_length)
            && expected_len != actual_len
        {
            return Err(CoreError::ResumeValidationFailed(format!(
                "Content-Length mismatch: expected {expected_len}, got {actual_len}"
            )));
        }

        let etag_verified = match (&record.etag, &meta.etag) {
            (Some(expected_etag), Some(actual_etag)) => {
                if expected_etag != actual_etag {
                    return Err(CoreError::ResumeValidationFailed(format!(
                        "ETag mismatch: expected {expected_etag}, got {actual_etag}"
                    )));
                }
                true
            }
            _ => false,
        };

        if !etag_verified
            && let Some(first_range) = record.completed_ranges.iter().find(|r| !r.is_empty())
        {
            let sample_len = usize::try_from(first_range.len().min(VALIDATION_SAMPLE_BYTES as u64))
                .unwrap_or(VALIDATION_SAMPLE_BYTES);
            let local_file = ZeroWasteFile::open(record.output_path.clone(), None, false)?;
            let local_sample = local_file.read_exact_at(first_range.start(), sample_len)?;
            drop(local_file);

            let safe_headers = filter_headers_for_target(source_url, &meta.final_url, headers);
            let remote_sample = self
                .http
                .fetch_sample(
                    &meta.final_url,
                    &safe_headers,
                    first_range.start(),
                    sample_len,
                )
                .await?;
            if local_sample != remote_sample {
                return Err(CoreError::ResumeValidationFailed(
                    "4 KiB payload sample mismatch against existing .part file".to_owned(),
                ));
            }
        }

        Ok(())
    }

    async fn probe_with_failover(
        &self,
        mirror_pool: &Arc<Mutex<MirrorPool>>,
        headers: &[(String, String)],
    ) -> Result<(usize, RemoteMetadata), CoreError> {
        let mut last_err: Option<CoreError> = None;
        let primary_url = mirror_pool
            .lock()
            .map_err(|_| CoreError::Storage("mirror pool poisoned".to_owned()))?
            .urls()
            .0;

        for _ in 0..8 {
            let selected = {
                let pool = mirror_pool
                    .lock()
                    .map_err(|_| CoreError::Storage("mirror pool poisoned".to_owned()))?;
                pool.select(Instant::now())
            };

            let Some((idx, url)) = selected else {
                let all_auth = mirror_pool.lock().is_ok_and(|pool| pool.all_auth_expired());
                if all_auth {
                    return Err(last_err.unwrap_or_else(|| CoreError::AuthRequired {
                        status: 403,
                        url: String::new(),
                    }));
                }
                return Err(last_err.unwrap_or(CoreError::NoAvailableMirrors));
            };

            let target_headers = filter_headers_for_target(&primary_url, &url, headers);
            match self.http.probe(&url, &target_headers).await {
                Ok(meta) => return Ok((idx, meta)),
                Err(CoreError::AuthRequired { status, url }) => {
                    if let Ok(mut pool) = mirror_pool.lock() {
                        pool.mark_auth_expired(idx);
                    }
                    last_err = Some(CoreError::AuthRequired { status, url });
                }
                Err(CoreError::RateLimited { retry_after_ms }) => {
                    if let Ok(mut pool) = mirror_pool.lock() {
                        pool.record_transient_failure(idx, retry_after_ms, Instant::now());
                    }
                    last_err = Some(CoreError::RateLimited { retry_after_ms });
                }
                Err(err) => {
                    if let Ok(mut pool) = mirror_pool.lock() {
                        pool.record_transient_failure(idx, None, Instant::now());
                    }
                    last_err = Some(err);
                }
            }
        }

        Err(last_err.unwrap_or(CoreError::NoAvailableMirrors))
    }

    async fn verify_and_finalize(
        &self,
        id: TransferId,
        writer: DiskWriter,
        total_bytes: u64,
        expected_hash: Option<&ExpectedHash>,
    ) -> Result<(PathBuf, Option<String>), CoreError> {
        let verified_hash = if let Some(expected) = expected_hash {
            self.store.transition_state(id, TransferState::Verifying)?;
            self.emit_progress(TransferProgress {
                id,
                state: TransferState::Verifying,
                bytes_downloaded: total_bytes,
                total_bytes: Some(total_bytes),
                speed_bps: 0.0,
                active_connections: 0,
                stolen_chunks: 0,
                queue_delay_ms: 0.0,
                pacer_throttled: false,
            });
            let actual = match writer.finish_hash(total_bytes).await {
                Ok(Some(digest)) => digest,
                Ok(None) => {
                    let _ = writer.close_preserving_part().await;
                    let _ = self.store.transition_state(id, TransferState::Failed);
                    return Err(CoreError::Storage(
                        "streaming hasher missing while verification was requested".to_owned(),
                    ));
                }
                Err(err) => {
                    let _ = writer.close_preserving_part().await;
                    let _ = self.store.transition_state(id, TransferState::Failed);
                    return Err(err);
                }
            };

            if !expected.matches_hex(&actual) {
                let _ = writer.close_preserving_part().await;
                let _ = self.store.transition_state(id, TransferState::Failed);
                return Err(CoreError::HashMismatch {
                    algorithm: expected.algorithm,
                    expected: expected.hex_digest.clone(),
                    actual,
                });
            }
            Some(actual)
        } else {
            None
        };

        let final_path = writer.finalize().await?;
        self.store.transition_state(id, TransferState::Completed)?;
        Ok((final_path, verified_hash))
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_ranged_transfer(
        &self,
        id: TransferId,
        output_path: PathBuf,
        total_bytes: u64,
        completed_initial: &[ByteRange],
        primary_url: String,
        mirror_pool: Arc<Mutex<MirrorPool>>,
        headers: Vec<(String, String)>,
        expected_hash: Option<ExpectedHash>,
        pacer: Arc<TokenBucketPacer>,
        cancel: watch::Receiver<bool>,
    ) -> Result<TransferOutcome, CoreError> {
        let hasher = expected_hash
            .as_ref()
            .map(|exp| FrontierHasher::new(exp.algorithm, completed_initial));
        let writer = Arc::new(DiskWriter::spawn_with_hasher(
            output_path.clone(),
            Some(total_bytes),
            self.storage_cfg.preallocate,
            hasher,
        )?);

        if total_bytes == 0
            || crate::state::missing_ranges(total_bytes, completed_initial).is_empty()
        {
            let writer = Arc::try_unwrap(writer)
                .map_err(|_| CoreError::Storage("writer still referenced".to_owned()))?;
            let (final_path, verified_hash) = self
                .verify_and_finalize(id, writer, total_bytes, expected_hash.as_ref())
                .await?;
            return Ok(TransferOutcome::Completed {
                id,
                output_path: final_path,
                bytes_downloaded: total_bytes,
                stolen_chunks: 0,
                verified_hash,
            });
        }

        let buffer_pool = BufferPool::new(&self.storage_cfg);
        let scheduler = Arc::new(Mutex::new(RangeScheduler::new(
            total_bytes,
            completed_initial,
            self.scheduler_cfg.clone(),
        )));
        let aimd = Arc::new(Mutex::new(AdaptiveConcurrencyController::new(
            self.scheduler_cfg.initial_connections,
            self.scheduler_cfg.max_connections,
        )));

        let auth_abort = Arc::new(AtomicBool::new(false));
        let fatal_abort = Arc::new(AtomicBool::new(false));
        let worker_seq = Arc::new(AtomicU64::new(1));
        let bytes_window = Arc::new(AtomicU64::new(0));
        let mut join_set: JoinSet<Result<(), CoreError>> = JoinSet::new();

        let initial_target = aimd.lock().map_or(1, |ctrl| ctrl.limit());
        for _ in 0..initial_target {
            let can_spawn = scheduler.lock().is_ok_and(|s| s.has_pending_or_stealable());
            if !can_spawn {
                break;
            }
            let wid = worker_seq.fetch_add(1, Ordering::Relaxed);
            join_set.spawn(run_ranged_worker(WorkerContext {
                worker_id: wid,
                http: self.http.clone(),
                primary_url: primary_url.clone(),
                mirror_pool: Arc::clone(&mirror_pool),
                headers: headers.clone(),
                scheduler: Arc::clone(&scheduler),
                aimd: Arc::clone(&aimd),
                pacer: Arc::clone(&pacer),
                buffer_pool: buffer_pool.clone(),
                writer: Arc::clone(&writer),
                cancel: cancel.clone(),
                auth_abort: Arc::clone(&auth_abort),
                fatal_abort: Arc::clone(&fatal_abort),
                bytes_window: Arc::clone(&bytes_window),
            }));
        }

        let mut fatal_err: Option<CoreError> = None;
        let mut tick = tokio::time::interval(Duration::from_millis(200));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_window = Instant::now();

        loop {
            if join_set.is_empty() {
                break;
            }

            tokio::select! {
                Some(res) = join_set.join_next() => {
                    match res {
                        Ok(Ok(())) => {}
                        Ok(Err(err)) => {
                            if fatal_err.is_none() {
                                fatal_err = Some(err);
                                fatal_abort.store(true, Ordering::Relaxed);
                            }
                        }
                        Err(join_err) => {
                            if fatal_err.is_none() {
                                fatal_err = Some(CoreError::Storage(format!("worker panicked: {join_err}")));
                                fatal_abort.store(true, Ordering::Relaxed);
                            }
                        }
                    }
                }
                _ = tick.tick() => {
                    if *cancel.borrow() || auth_abort.load(Ordering::Relaxed) || fatal_err.is_some() {
                        continue;
                    }

                    let elapsed = last_window.elapsed().as_secs_f64().max(0.05);
                    let window_bytes = bytes_window.swap(0, Ordering::Relaxed);
                    let bps = window_bytes as f64 / elapsed;
                    last_window = Instant::now();

                    let pacer_snap = pacer.snapshot();
                    let target_limit = aimd.lock().map_or(1, |mut ctrl| {
                        ctrl.on_window(bps, pacer_snap.throttled, Instant::now())
                    });

                    let (current_completed, live_bytes, live_stolen) = scheduler
                        .lock()
                        .ok()
                        .map_or((None, 0, 0), |s| {
                            (
                                Some(s.completed_ranges().to_vec()),
                                s.completed_bytes(),
                                s.stolen_chunks(),
                            )
                        });
                    if let Some(done) = current_completed {
                        let _ = self.store.save_completed_ranges(id, &done);
                    }
                    self.emit_progress(TransferProgress {
                        id,
                        state: TransferState::Running,
                        bytes_downloaded: live_bytes,
                        total_bytes: Some(total_bytes),
                        speed_bps: bps,
                        active_connections: join_set.len(),
                        stolen_chunks: live_stolen,
                        queue_delay_ms: pacer_snap.queue_delay_ms,
                        pacer_throttled: pacer_snap.throttled,
                    });

                    while join_set.len() < target_limit {
                        let should_spawn = scheduler
                            .lock()
                            .is_ok_and(|s| s.has_pending_or_stealable());
                        if !should_spawn {
                            break;
                        }
                        let wid = worker_seq.fetch_add(1, Ordering::Relaxed);
                        join_set.spawn(run_ranged_worker(WorkerContext {
                            worker_id: wid,
                            http: self.http.clone(),
                            primary_url: primary_url.clone(),
                            mirror_pool: Arc::clone(&mirror_pool),
                            headers: headers.clone(),
                            scheduler: Arc::clone(&scheduler),
                            aimd: Arc::clone(&aimd),
                            pacer: Arc::clone(&pacer),
                            buffer_pool: buffer_pool.clone(),
                            writer: Arc::clone(&writer),
                            cancel: cancel.clone(),
                            auth_abort: Arc::clone(&auth_abort),
                            fatal_abort: Arc::clone(&fatal_abort),
                            bytes_window: Arc::clone(&bytes_window),
                        }));
                    }
                }
            }
        }

        let (snapshot, is_complete, stolen_chunks) = {
            let guard = scheduler
                .lock()
                .map_err(|_| CoreError::Storage("scheduler lock poisoned".to_owned()))?;
            (
                guard.snapshot_completed_ranges(),
                guard.is_complete(),
                guard.stolen_chunks(),
            )
        };
        let bytes_downloaded = total_completed_bytes(&snapshot);

        let writer = Arc::try_unwrap(writer).map_err(|_| {
            CoreError::Storage("disk writer still referenced after workers joined".to_owned())
        })?;

        if auth_abort.load(Ordering::Relaxed) {
            writer.flush().await?;
            writer.close_preserving_part().await?;
            self.store.save_completed_ranges(id, &snapshot)?;
            self.store
                .transition_state(id, TransferState::NeedsAuthRefresh)?;
            self.emit_progress(TransferProgress {
                id,
                state: TransferState::NeedsAuthRefresh,
                bytes_downloaded,
                total_bytes: Some(total_bytes),
                speed_bps: 0.0,
                active_connections: 0,
                stolen_chunks,
                queue_delay_ms: pacer.snapshot().queue_delay_ms,
                pacer_throttled: false,
            });
            return Ok(TransferOutcome::NeedsAuthRefresh {
                id,
                bytes_downloaded,
                total_bytes: Some(total_bytes),
            });
        }

        if *cancel.borrow() && !is_complete {
            writer.flush().await?;
            writer.close_preserving_part().await?;
            self.store.save_completed_ranges(id, &snapshot)?;
            self.store.transition_state(id, TransferState::Paused)?;
            self.emit_progress(TransferProgress {
                id,
                state: TransferState::Paused,
                bytes_downloaded,
                total_bytes: Some(total_bytes),
                speed_bps: 0.0,
                active_connections: 0,
                stolen_chunks,
                queue_delay_ms: pacer.snapshot().queue_delay_ms,
                pacer_throttled: false,
            });
            return Ok(TransferOutcome::Paused {
                id,
                bytes_downloaded,
                total_bytes: Some(total_bytes),
            });
        }

        if let Some(err) = fatal_err {
            let _ = writer.flush().await;
            let _ = writer.close_preserving_part().await;
            let _ = self.store.save_completed_ranges(id, &snapshot);
            let _ = self.store.transition_state(id, TransferState::Failed);
            return Err(err);
        }

        if !is_complete {
            writer.close_preserving_part().await?;
            self.store.save_completed_ranges(id, &snapshot)?;
            self.store.transition_state(id, TransferState::Failed)?;
            return Err(CoreError::Http(
                "workers exited before completing all byte ranges".to_owned(),
            ));
        }

        self.store.save_completed_ranges(id, &snapshot)?;
        let (final_path, verified_hash) = self
            .verify_and_finalize(id, writer, total_bytes, expected_hash.as_ref())
            .await?;

        self.emit_progress(TransferProgress {
            id,
            state: TransferState::Completed,
            bytes_downloaded: total_bytes,
            total_bytes: Some(total_bytes),
            speed_bps: 0.0,
            active_connections: 0,
            stolen_chunks,
            queue_delay_ms: pacer.snapshot().queue_delay_ms,
            pacer_throttled: false,
        });

        Ok(TransferOutcome::Completed {
            id,
            output_path: final_path,
            bytes_downloaded: total_bytes,
            stolen_chunks,
            verified_hash,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_single_stream(
        &self,
        id: TransferId,
        output_path: PathBuf,
        expected_total: Option<u64>,
        primary_url: String,
        mirror_pool: Arc<Mutex<MirrorPool>>,
        headers: Vec<(String, String)>,
        expected_hash: Option<ExpectedHash>,
        pacer: Arc<TokenBucketPacer>,
        mut cancel: watch::Receiver<bool>,
    ) -> Result<TransferOutcome, CoreError> {
        let hasher = expected_hash
            .as_ref()
            .map(|exp| FrontierHasher::new(exp.algorithm, &[]));
        let writer = DiskWriter::spawn_with_hasher(
            output_path.clone(),
            expected_total,
            self.storage_cfg.preallocate,
            hasher,
        )?;
        let buffer_pool = BufferPool::new(&self.storage_cfg);

        let url = {
            let pool = mirror_pool
                .lock()
                .map_err(|_| CoreError::Storage("mirror pool poisoned".to_owned()))?;
            pool.select(Instant::now())
                .map(|(_, u)| u)
                .ok_or(CoreError::NoAvailableMirrors)?
        };
        let target_headers = filter_headers_for_target(&primary_url, &url, &headers);

        let req_start = Instant::now();
        let mut stream = match self
            .http
            .open_range_stream(&url, &target_headers, None)
            .await
        {
            Ok(s) => {
                pacer.record_rtt(req_start.elapsed());
                s
            }
            Err(CoreError::AuthRequired { .. }) => {
                writer.close_preserving_part().await?;
                self.store
                    .transition_state(id, TransferState::NeedsAuthRefresh)?;
                return Ok(TransferOutcome::NeedsAuthRefresh {
                    id,
                    bytes_downloaded: 0,
                    total_bytes: expected_total,
                });
            }
            Err(err) => {
                let _ = writer.close_preserving_part().await;
                let _ = self.store.transition_state(id, TransferState::Failed);
                return Err(err);
            }
        };

        let mut offset = 0u64;
        let mut pending = buffer_pool.acquire().await?;
        let mut pending_offset = 0u64;
        let mut last_tick = Instant::now();
        let mut last_tick_bytes = 0u64;
        let mut stream_err: Option<CoreError> = None;

        loop {
            tokio::select! {
                biased;
                _ = wait_for_cancel(&mut cancel) => {
                    if !pending.is_empty() {
                        writer.write_at(pending_offset, pending).await?;
                    }
                    writer.close_preserving_part().await?;
                    self.store.transition_state(id, TransferState::Paused)?;
                    self.emit_progress(TransferProgress {
                        id,
                        state: TransferState::Paused,
                        bytes_downloaded: offset,
                        total_bytes: expected_total,
                        speed_bps: 0.0,
                        active_connections: 0,
                        stolen_chunks: 0,
                        queue_delay_ms: pacer.snapshot().queue_delay_ms,
                        pacer_throttled: false,
                    });
                    return Ok(TransferOutcome::Paused {
                        id,
                        bytes_downloaded: offset,
                        total_bytes: expected_total,
                    });
                }
                maybe_chunk = stream.next() => {
                    let Some(chunk_res) = maybe_chunk else {
                        break;
                    };
                    let bytes = match chunk_res {
                        Ok(b) => b,
                        Err(err) => {
                            stream_err = Some(err);
                            break;
                        }
                    };
                    if !pacer.acquire(bytes.len(), &mut cancel).await {
                        if !pending.is_empty() {
                            writer.write_at(pending_offset, pending).await?;
                        }
                        writer.close_preserving_part().await?;
                        self.store.transition_state(id, TransferState::Paused)?;
                        self.emit_progress(TransferProgress {
                            id,
                            state: TransferState::Paused,
                            bytes_downloaded: offset,
                            total_bytes: expected_total,
                            speed_bps: 0.0,
                            active_connections: 0,
                            stolen_chunks: 0,
                            queue_delay_ms: pacer.snapshot().queue_delay_ms,
                            pacer_throttled: false,
                        });
                        return Ok(TransferOutcome::Paused {
                            id,
                            bytes_downloaded: offset,
                            total_bytes: expected_total,
                        });
                    }
                    let mut slice = bytes.as_ref();
                    while !slice.is_empty() {
                        if pending.is_empty() {
                            pending_offset = offset;
                        }
                        let space = buffer_pool.chunk_bytes().saturating_sub(pending.len());
                        let take = slice.len().min(space.max(1));
                        let (head, tail) = slice.split_at(take);
                        pending.as_mut_vec().extend_from_slice(head);
                        offset = offset.saturating_add(take as u64);
                        slice = tail;

                        if pending.len() >= buffer_pool.chunk_bytes() {
                            match buffer_pool.acquire().await {
                                Ok(next_buf) => {
                                    let full = std::mem::replace(&mut pending, next_buf);
                                    if let Err(err) = writer.write_at(pending_offset, full).await {
                                        stream_err = Some(err);
                                        break;
                                    }
                                }
                                Err(err) => {
                                    stream_err = Some(err);
                                    break;
                                }
                            }
                        }
                    }
                    if stream_err.is_some() {
                        break;
                    }

                    let since_tick = last_tick.elapsed();
                    if since_tick >= Duration::from_millis(150) {
                        let bps = offset.saturating_sub(last_tick_bytes) as f64
                            / since_tick.as_secs_f64().max(0.05);
                        let pacer_snap = pacer.snapshot();
                        self.emit_progress(TransferProgress {
                            id,
                            state: TransferState::Running,
                            bytes_downloaded: offset,
                            total_bytes: expected_total,
                            speed_bps: bps,
                            active_connections: 1,
                            stolen_chunks: 0,
                            queue_delay_ms: pacer_snap.queue_delay_ms,
                            pacer_throttled: pacer_snap.throttled,
                        });
                        last_tick = Instant::now();
                        last_tick_bytes = offset;
                    }
                }
            }
        }

        if let Some(err) = stream_err {
            drop(pending);
            let _ = writer.close_preserving_part().await;
            let _ = self.store.transition_state(id, TransferState::Failed);
            return Err(err);
        }

        if !pending.is_empty()
            && let Err(err) = writer.write_at(pending_offset, pending).await
        {
            let _ = writer.close_preserving_part().await;
            let _ = self.store.transition_state(id, TransferState::Failed);
            return Err(err);
        }

        if let Ok(r) = ByteRange::new(0, offset) {
            self.store.save_completed_ranges(id, &[r])?;
        }
        self.store.update_metadata(id, Some(offset), None, None)?;
        let (final_path, verified_hash) = self
            .verify_and_finalize(id, writer, offset, expected_hash.as_ref())
            .await?;

        self.emit_progress(TransferProgress {
            id,
            state: TransferState::Completed,
            bytes_downloaded: offset,
            total_bytes: Some(offset),
            speed_bps: 0.0,
            active_connections: 0,
            stolen_chunks: 0,
            queue_delay_ms: pacer.snapshot().queue_delay_ms,
            pacer_throttled: false,
        });

        Ok(TransferOutcome::Completed {
            id,
            output_path: final_path,
            bytes_downloaded: offset,
            stolen_chunks: 0,
            verified_hash,
        })
    }
}

struct WorkerContext {
    worker_id: u64,
    http: HttpClient,
    primary_url: String,
    mirror_pool: Arc<Mutex<MirrorPool>>,
    headers: Vec<(String, String)>,
    scheduler: Arc<Mutex<RangeScheduler>>,
    aimd: Arc<Mutex<AdaptiveConcurrencyController>>,
    pacer: Arc<TokenBucketPacer>,
    buffer_pool: BufferPool,
    writer: Arc<DiskWriter>,
    cancel: watch::Receiver<bool>,
    auth_abort: Arc<AtomicBool>,
    fatal_abort: Arc<AtomicBool>,
    bytes_window: Arc<AtomicU64>,
}

/// Resolves only once `cancel` becomes `true`; stays pending forever if the sender is dropped
/// while `false` (prevents `tokio::select! { biased; }` CPU livelocks).
async fn wait_for_cancel(cancel: &mut watch::Receiver<bool>) {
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

async fn flush_pending_buffer(
    writer: &DiskWriter,
    scheduler: &Arc<Mutex<RangeScheduler>>,
    worker_id: u64,
    pending_opt: &mut Option<(u64, PooledBuffer)>,
    extra_unbuffered_bytes: u64,
) -> Result<(), CoreError> {
    if let Some((offset, buf)) = pending_opt.take()
        && !buf.is_empty()
    {
        let buf_len = buf.len() as u64;
        if let Err(err) = writer.write_at(offset, buf).await {
            if let Ok(mut sched) = scheduler.lock() {
                sched.rollback_unflushed(worker_id, buf_len.saturating_add(extra_unbuffered_bytes));
                sched.finish_worker(worker_id);
            }
            return Err(err);
        }
    } else if pending_opt.is_some() {
        *pending_opt = None;
    }
    Ok(())
}

async fn run_ranged_worker(mut ctx: WorkerContext) -> Result<(), CoreError> {
    let mut consecutive_transient_errors = 0u32;

    loop {
        if *ctx.cancel.borrow()
            || ctx.auth_abort.load(Ordering::Relaxed)
            || ctx.fatal_abort.load(Ordering::Relaxed)
        {
            break;
        }

        let claimed = {
            let mut sched = ctx
                .scheduler
                .lock()
                .map_err(|_| CoreError::Storage("scheduler lock poisoned".to_owned()))?;
            sched.claim_work(ctx.worker_id, Instant::now())
        };

        let Some(range) = claimed else {
            break;
        };

        let selected = {
            let pool = ctx
                .mirror_pool
                .lock()
                .map_err(|_| CoreError::Storage("mirror pool poisoned".to_owned()))?;
            pool.select(Instant::now())
        };

        let Some((mirror_idx, mirror_url)) = selected else {
            if let Ok(mut sched) = ctx.scheduler.lock() {
                sched.finish_worker(ctx.worker_id);
            }
            let all_auth = ctx
                .mirror_pool
                .lock()
                .is_ok_and(|pool| pool.all_auth_expired());
            if all_auth {
                ctx.auth_abort.store(true, Ordering::Relaxed);
                break;
            }
            tokio::select! {
                biased;
                _ = wait_for_cancel(&mut ctx.cancel) => break,
                _ = tokio::time::sleep(Duration::from_millis(200)) => continue,
            }
        };

        let target_headers = filter_headers_for_target(&ctx.primary_url, &mirror_url, &ctx.headers);
        let req_start = Instant::now();
        let stream_res = tokio::select! {
            biased;
            _ = wait_for_cancel(&mut ctx.cancel) => {
                if let Ok(mut sched) = ctx.scheduler.lock() {
                    sched.finish_worker(ctx.worker_id);
                }
                break;
            }
            res = ctx.http.open_range_stream(&mirror_url, &target_headers, Some(range)) => res,
        };

        let mut stream = match stream_res {
            Ok(s) => {
                ctx.pacer.record_rtt(req_start.elapsed());
                consecutive_transient_errors = 0;
                s
            }
            Err(CoreError::AuthRequired { .. }) => {
                if let Ok(mut pool) = ctx.mirror_pool.lock() {
                    pool.mark_auth_expired(mirror_idx);
                    if pool.all_auth_expired() {
                        ctx.auth_abort.store(true, Ordering::Relaxed);
                    }
                }
                if let Ok(mut sched) = ctx.scheduler.lock() {
                    sched.finish_worker(ctx.worker_id);
                }
                continue;
            }
            Err(CoreError::RateLimited { retry_after_ms }) => {
                if let Ok(mut pool) = ctx.mirror_pool.lock() {
                    pool.record_transient_failure(mirror_idx, retry_after_ms, Instant::now());
                }
                if let Ok(mut aimd) = ctx.aimd.lock() {
                    aimd.on_rate_limit(retry_after_ms, Instant::now());
                }
                if let Ok(mut sched) = ctx.scheduler.lock() {
                    sched.finish_worker(ctx.worker_id);
                }
                consecutive_transient_errors += 1;
                if consecutive_transient_errors > 12 {
                    return Err(CoreError::RateLimited { retry_after_ms });
                }
                continue;
            }
            Err(err) => {
                if let Ok(mut pool) = ctx.mirror_pool.lock() {
                    pool.record_transient_failure(mirror_idx, None, Instant::now());
                }
                if let Ok(mut sched) = ctx.scheduler.lock() {
                    sched.finish_worker(ctx.worker_id);
                }
                consecutive_transient_errors += 1;
                if consecutive_transient_errors > 8 {
                    return Err(err);
                }
                continue;
            }
        };

        let stream_start = Instant::now();
        let mut stream_bytes = 0u64;
        let mut pending: Option<(u64, PooledBuffer)> = None;
        let mut stream_error: Option<CoreError> = None;

        loop {
            if ctx.fatal_abort.load(Ordering::Relaxed) || ctx.auth_abort.load(Ordering::Relaxed) {
                break;
            }
            let next_item = tokio::select! {
                biased;
                _ = wait_for_cancel(&mut ctx.cancel) => break,
                item = stream.next() => item,
            };

            let Some(chunk_res) = next_item else {
                break;
            };

            let chunk = match chunk_res {
                Ok(b) => b,
                Err(err) => {
                    stream_error = Some(err);
                    break;
                }
            };

            if chunk.is_empty() {
                continue;
            }

            // Crucial ordering: pace BEFORE advancing RangeScheduler cursor so cancellation
            // during pacing never leaves an unwritten hole in completed ranges.
            if !ctx.pacer.acquire(chunk.len(), &mut ctx.cancel).await {
                break;
            }

            let decision = {
                let mut sched = ctx
                    .scheduler
                    .lock()
                    .map_err(|_| CoreError::Storage("scheduler lock poisoned".to_owned()))?;
                sched.record_chunk(ctx.worker_id, chunk.len() as u64, Instant::now())
            };

            let Some((mut write_offset, clamped_len, finished)) = decision else {
                break;
            };

            if clamped_len > 0 {
                stream_bytes = stream_bytes.saturating_add(clamped_len as u64);
                ctx.bytes_window
                    .fetch_add(clamped_len as u64, Ordering::Relaxed);

                let mut remaining = chunk.get(..clamped_len).unwrap_or(&[]);
                while !remaining.is_empty() {
                    if pending.is_none() {
                        let buf = match ctx.buffer_pool.acquire().await {
                            Ok(b) => b,
                            Err(err) => {
                                if let Ok(mut sched) = ctx.scheduler.lock() {
                                    sched.rollback_unflushed(ctx.worker_id, remaining.len() as u64);
                                    sched.finish_worker(ctx.worker_id);
                                }
                                return Err(err);
                            }
                        };
                        pending = Some((write_offset, buf));
                    }

                    let should_flush = {
                        let (start_off, buf) = pending.as_mut().expect("pending initialized");
                        let contiguous = write_offset == start_off.saturating_add(buf.len() as u64);
                        if !contiguous {
                            true
                        } else {
                            let cap_left = ctx.buffer_pool.chunk_bytes().saturating_sub(buf.len());
                            if cap_left == 0 {
                                true
                            } else {
                                let take = remaining.len().min(cap_left);
                                let (head, tail) = remaining.split_at(take);
                                buf.as_mut_vec().extend_from_slice(head);
                                remaining = tail;
                                write_offset = write_offset.saturating_add(take as u64);
                                buf.len() >= ctx.buffer_pool.chunk_bytes()
                            }
                        }
                    };

                    if should_flush {
                        flush_pending_buffer(
                            &ctx.writer,
                            &ctx.scheduler,
                            ctx.worker_id,
                            &mut pending,
                            remaining.len() as u64,
                        )
                        .await?;
                    }
                }
            }

            if finished {
                break;
            }
        }

        // Crucial ordering: flush buffered bytes to DiskWriter BEFORE calling finish_worker!
        flush_pending_buffer(&ctx.writer, &ctx.scheduler, ctx.worker_id, &mut pending, 0).await?;

        if stream_bytes > 0 {
            let bps = stream_bytes as f64 / stream_start.elapsed().as_secs_f64().max(0.001);
            if let Ok(mut pool) = ctx.mirror_pool.lock() {
                pool.record_speed(mirror_idx, bps);
            }
        }

        if let Ok(mut sched) = ctx.scheduler.lock() {
            sched.finish_worker(ctx.worker_id);
        }

        if let Some(err) = stream_error {
            if let Ok(mut pool) = ctx.mirror_pool.lock() {
                pool.record_transient_failure(mirror_idx, None, Instant::now());
            }
            consecutive_transient_errors += 1;
            if consecutive_transient_errors > 8 {
                return Err(err);
            }
        }
    }

    Ok(())
}

fn resolve_output_filename(
    override_name: Option<&str>,
    content_disposition: Option<&str>,
    final_url: &str,
) -> Result<String, CoreError> {
    if let Some(raw) = override_name {
        return sanitize_filename(raw);
    }
    if let Some(cd) = content_disposition
        && let Ok(safe) = sanitize_filename(cd)
    {
        return Ok(safe);
    }
    if let Ok(parsed) = Url::parse(final_url)
        && let Some(segments) = parsed.path_segments()
        && let Some(last) = segments.rev().find(|s| !s.is_empty())
        && let Ok(safe) = sanitize_filename(last)
    {
        return Ok(safe);
    }
    Ok("download.bin".to_owned())
}
