use std::path::{Path, PathBuf};
use std::time::Duration;

use betterfdm_core::CoreError;
use betterfdm_core::congestion::PacerConfig;
use betterfdm_core::delta::{
    DeltaManifest, DeltaManifestSource, DeltaSyncConfig, DeltaSyncRequest, FastCdcConfig,
};
use betterfdm_core::engine::{DownloadRequest, TransferEngine, TransferOutcome, TransferProgress};
use betterfdm_core::metalink::parse_metalink_xml;
use betterfdm_core::pipeline::{ExtractionMode, StreamExtractConfig};
use betterfdm_core::protocol::ProbeConfig;
use betterfdm_core::scheduler::SchedulerConfig;
use betterfdm_core::security::{filter_headers_for_target, is_sensitive_header_name};
use betterfdm_core::state::{PersistenceConfig, StateStore};
use betterfdm_core::storage::{ExpectedHash, StorageConfig};
use betterfdm_core::{CongestionProfile, HashAlgorithm, MirrorSpec};
use betterfdm_proto::default_db_path;
use indicatif::{ProgressBar, ProgressStyle};
use tokio::sync::{broadcast, watch};

pub struct StandaloneOptions {
    pub url: String,
    pub mirrors: Vec<MirrorSpec>,
    pub headers: Vec<(String, String)>,
    pub output_dir: PathBuf,
    pub filename: Option<String>,
    pub db_path: Option<PathBuf>,
    pub profile: CongestionProfile,
    pub max_rate_bps: Option<u64>,
    pub max_connections: usize,
    pub expected_hash: Option<(HashAlgorithm, String)>,
    pub extraction_mode: ExtractionMode,
    pub delta_seed: Option<(PathBuf, DeltaManifestSource)>,
}

/// Executes a single download directly via `betterfdm_core::TransferEngine` with a live `indicatif` bar.
pub async fn run_standalone_download(opts: StandaloneOptions) -> Result<(), CoreError> {
    let db_path = opts.db_path.unwrap_or_else(default_db_path);
    let store = StateStore::open(&PersistenceConfig {
        db_path: db_path.clone(),
        wal_mode: true,
    })?;

    let expected_hash = match opts.expected_hash {
        Some((algo, hex)) => Some(ExpectedHash::parse(algo, &hex)?),
        None => None,
    };

    let (progress_tx, progress_rx) = broadcast::channel::<TransferProgress>(256);
    let engine = TransferEngine::new(
        store,
        ProbeConfig::default(),
        SchedulerConfig {
            max_connections: opts.max_connections.max(1),
            ..SchedulerConfig::default()
        },
        StorageConfig::default(),
    )?
    .with_progress_sender(progress_tx);

    let (cancel_tx, cancel_rx) = watch::channel(false);
    let ctrlc_cancel = cancel_tx.clone();
    let signal_task = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            let _ = ctrlc_cancel.send(true);
        }
    });

    let ui_task = tokio::spawn(drive_progress_bar(progress_rx));

    let req = DownloadRequest {
        primary_url: opts.url,
        mirrors: opts.mirrors,
        headers: opts.headers,
        output_dir: opts.output_dir,
        filename_override: opts.filename,
        expected_hash,
        pacer_config: Some(PacerConfig {
            profile: opts.profile,
            max_rate_bps: opts.max_rate_bps,
            ..PacerConfig::default()
        }),
        extraction_mode: opts.extraction_mode,
        extract_config: StreamExtractConfig::default(),
        delta_seed: opts.delta_seed,
    };

    let outcome = engine.start_or_resume(req, cancel_rx).await;
    signal_task.abort();
    // Drop `engine` (the only Sender) before awaiting `ui_task` so the broadcast channel closes cleanly.
    drop(engine);
    let _ = ui_task.await;

    match outcome? {
        TransferOutcome::Completed {
            id,
            output_path,
            bytes_downloaded,
            stolen_chunks,
            verified_hash,
        } => {
            println!(
                "Completed transfer #{id}: {} ({bytes_downloaded} bytes, {stolen_chunks} stolen chunks)",
                output_path.display()
            );
            if let Some(hash) = verified_hash {
                println!("Verified checksum: {hash}");
            }
        }
        TransferOutcome::Extracted {
            id,
            output_dir,
            extracted_files,
            total_extracted_bytes,
            compressed_bytes,
        } => {
            println!(
                "Extracted transfer #{id}: {} files ({total_extracted_bytes} bytes from {compressed_bytes} fetched bytes) -> {}",
                extracted_files.len(),
                output_dir.display()
            );
        }
        TransferOutcome::DeltaSynced {
            id,
            output_path,
            total_bytes,
            reused_bytes,
            fetched_bytes,
            verified_blake3,
        } => {
            let saved_pct = if total_bytes == 0 {
                100.0
            } else {
                (total_bytes.saturating_sub(fetched_bytes) as f64 / total_bytes as f64) * 100.0
            };
            println!(
                "Delta-synced transfer #{id}: {} ({total_bytes} B total, reused {reused_bytes} B, fetched {fetched_bytes} B, saved {saved_pct:.1}%)",
                output_path.display()
            );
            println!("Verified BLAKE3: {verified_blake3}");
        }
        TransferOutcome::Paused {
            id,
            bytes_downloaded,
            total_bytes,
        } => {
            let tot = total_bytes.map_or_else(|| "?".to_owned(), |v| v.to_string());
            println!(
                "Paused transfer #{id} at {bytes_downloaded}/{tot} bytes (state saved in {})",
                db_path.display()
            );
        }
        TransferOutcome::NeedsAuthRefresh {
            id,
            bytes_downloaded,
            total_bytes,
        } => {
            let tot = total_bytes.map_or_else(|| "?".to_owned(), |v| v.to_string());
            println!(
                "Transfer #{id} requires auth refresh at {bytes_downloaded}/{tot} bytes (state saved in {})",
                db_path.display()
            );
        }
    }

    Ok(())
}

/// Generates a FastCDC `.bfdm-delta.json` manifest for a local file.
pub fn run_delta_index(
    input_path: &Path,
    output_path: Option<&Path>,
    avg_kb: usize,
) -> Result<(), CoreError> {
    let cfg = FastCdcConfig::with_avg_size(avg_kb.saturating_mul(1024))?;
    let manifest = DeltaManifest::from_file(input_path, cfg)?;
    let json = manifest.to_json_pretty()?;

    let dest = match output_path {
        Some(p) => p.to_path_buf(),
        None => PathBuf::from(format!("{}.bfdm-delta.json", input_path.display())),
    };
    if let Some(parent) = dest.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(&dest, json)?;
    println!(
        "Indexed {} -> {} ({} chunks, {} bytes, BLAKE3={})",
        input_path.display(),
        dest.display(),
        manifest.chunks.len(),
        manifest.total_bytes,
        manifest.whole_file_blake3
    );
    Ok(())
}

/// Executes a standalone FastCDC HTTP Range delta-sync against a local seed file.
#[allow(clippy::too_many_arguments)]
pub async fn run_delta_sync(
    url: String,
    mirrors: Vec<MirrorSpec>,
    headers: Vec<(String, String)>,
    seed_path: PathBuf,
    manifest_spec: String,
    output_dir: PathBuf,
    filename: Option<String>,
    profile: CongestionProfile,
    max_rate_bps: Option<u64>,
    connections: usize,
) -> Result<(), CoreError> {
    let manifest = parse_manifest_source(&manifest_spec);
    let store = StateStore::open_in_memory()?;
    let engine = TransferEngine::new(
        store,
        ProbeConfig::default(),
        SchedulerConfig::default(),
        StorageConfig::default(),
    )?;

    let (cancel_tx, cancel_rx) = watch::channel(false);
    let sig = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            let _ = cancel_tx.send(true);
        }
    });

    let report = engine
        .delta_sync(
            DeltaSyncRequest {
                source_url: url,
                mirrors,
                headers,
                seed_path,
                manifest,
                output_dir,
                filename_override: filename,
            },
            DeltaSyncConfig {
                max_concurrent_fetches: connections.max(1),
                pacer_cfg: Some(PacerConfig {
                    profile,
                    max_rate_bps,
                    ..PacerConfig::default()
                }),
                ..DeltaSyncConfig::default()
            },
            cancel_rx,
        )
        .await;
    sig.abort();

    let report = report?;
    println!(
        "Delta-sync completed: {} ({} B total | reused {} B ({} chunks) | fetched {} B ({} chunks in {} HTTP Range reqs) | saved {:.1}%)",
        report.output_path.display(),
        report.total_bytes,
        report.reused_bytes,
        report.reused_chunks,
        report.fetched_bytes,
        report.fetched_chunks,
        report.http_requests,
        report.saved_ratio * 100.0
    );
    println!("Verified BLAKE3: {}", report.verified_blake3);
    Ok(())
}

/// Downloads all files described in a local or remote RFC 5854 Metalink v4 document in standalone mode.
pub async fn run_metalink_standalone(
    source: &str,
    headers: &[(String, String)],
    output_dir: &Path,
    profile: CongestionProfile,
    max_rate_bps: Option<u64>,
    connections: usize,
) -> Result<(), CoreError> {
    let is_remote = source.starts_with("http://") || source.starts_with("https://");
    let doc = if is_remote {
        let store = StateStore::open_in_memory()?;
        let engine = TransferEngine::new(
            store,
            ProbeConfig::default(),
            SchedulerConfig::default(),
            StorageConfig::default(),
        )?;
        engine.fetch_metalink(source, headers).await?
    } else {
        let xml = std::fs::read_to_string(source)?;
        parse_metalink_xml(&xml)?
    };

    println!("Metalink contains {} file(s).", doc.files.len());
    for file in doc.files {
        println!(
            "Downloading {} ({} mirror(s))...",
            file.filename,
            file.mirrors.len() + 1
        );
        // Fail-closed: strip sensitive headers for cross-origin targets or local .meta4 files.
        let file_headers = if is_remote {
            filter_headers_for_target(source, &file.primary_url, headers)
        } else {
            headers
                .iter()
                .filter(|(k, _)| !is_sensitive_header_name(k))
                .cloned()
                .collect()
        };
        run_standalone_download(StandaloneOptions {
            url: file.primary_url,
            mirrors: file.mirrors,
            headers: file_headers,
            output_dir: output_dir.to_path_buf(),
            filename: Some(file.filename),
            db_path: None,
            profile,
            max_rate_bps,
            max_connections: connections,
            expected_hash: file.expected_hash,
            extraction_mode: ExtractionMode::None,
            delta_seed: None,
        })
        .await?;
    }
    Ok(())
}

/// Parses a manifest CLI string into either a remote URL or local file path.
#[must_use]
pub fn parse_manifest_source(raw: &str) -> DeltaManifestSource {
    let trimmed = raw.trim();
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        DeltaManifestSource::RemoteUrl(trimmed.to_owned())
    } else {
        DeltaManifestSource::LocalFile(PathBuf::from(trimmed))
    }
}

/// Lists all entries inside a remote `.zip` archive via HTTP `Range` (only tail <= 64 KiB fetched).
pub async fn run_remote_zip_list(url: &str, headers: &[(String, String)]) -> Result<(), CoreError> {
    let store = StateStore::open_in_memory()?;
    let engine = TransferEngine::new(
        store,
        ProbeConfig::default(),
        SchedulerConfig::default(),
        StorageConfig::default(),
    )?;

    let archive = engine.open_remote_zip(url, headers).await?;
    println!(
        "Remote ZIP entries: {} (metadata fetched: {} bytes)",
        archive.entries().len(),
        archive.metadata_bytes_fetched()
    );
    println!("{:<10} {:<10} {:<8} NAME", "UNCOMP", "COMP", "METHOD");
    for entry in archive.entries() {
        let method = match entry.compression_method {
            0 => "stored",
            8 => "deflate",
            _ => "other",
        };
        println!(
            "{:<10} {:<10} {:<8} {}",
            entry.uncompressed_size, entry.compressed_size, method, entry.name
        );
    }
    Ok(())
}

/// Selectively extracts entries matching `pattern` (or all entries if `None`) from a remote `.zip`.
pub async fn run_remote_zip_extract(
    url: &str,
    headers: &[(String, String)],
    output_dir: &Path,
    pattern: Option<&str>,
) -> Result<(), CoreError> {
    let store = StateStore::open_in_memory()?;
    let engine = TransferEngine::new(
        store,
        ProbeConfig::default(),
        SchedulerConfig::default(),
        StorageConfig::default(),
    )?;

    let archive = engine.open_remote_zip(url, headers).await?;
    let (_tx, rx) = watch::channel(false);
    let report = archive
        .extract_matching(
            output_dir,
            |entry| pattern.is_none_or(|p| entry.name.contains(p)),
            None,
            None,
            rx,
        )
        .await?;

    println!(
        "Extracted {} files ({} bytes; total HTTP Range traffic: {} bytes) -> {}",
        report.extracted_files.len(),
        report.total_extracted_bytes,
        report.range_bytes_fetched,
        output_dir.display()
    );
    Ok(())
}

async fn drive_progress_bar(mut rx: broadcast::Receiver<TransferProgress>) {
    let pb = ProgressBar::new_spinner();
    pb.enable_steady_tick(Duration::from_millis(120));
    let mut sized = false;

    loop {
        match rx.recv().await {
            Ok(p) => {
                if !sized && let Some(total) = p.total_bytes {
                    pb.set_length(total);
                    if let Ok(style) = ProgressStyle::with_template(
                        "{spinner:.green} [{elapsed_precise}] [{wide_bar:.cyan/blue}] {bytes}/{total_bytes} ({bytes_per_sec}, {eta}) {msg}",
                    ) {
                        pb.set_style(style.progress_chars("=>-"));
                    }
                    sized = true;
                }
                pb.set_position(p.bytes_downloaded);
                let throttle_tag = if p.pacer_throttled { " paced" } else { "" };
                pb.set_message(format!(
                    "{} | {} conns | {} stolen | rtt+{:.0}ms{}",
                    p.state, p.active_connections, p.stolen_chunks, p.queue_delay_ms, throttle_tag
                ));
            }
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => break,
        }
    }
    pb.finish_and_clear();
}
