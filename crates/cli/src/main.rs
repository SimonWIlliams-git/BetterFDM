mod bench;
mod client;
mod native_host;
mod standalone;

use std::path::PathBuf;
use std::process::ExitCode;

use betterfdm_core::pipeline::ExtractionMode;
use betterfdm_core::rules::parse_hhmm;
use betterfdm_core::{CongestionProfile, CoreError, HashAlgorithm, MirrorSpec, TransferId};
use betterfdm_proto::{
    AddTransferRequest, AuthRefreshRequest, BatchEnqueueRequest, CreateRoutingRuleRequest,
    CreateScheduleRequest, DEFAULT_DAEMON_PORT, ExtractionModeDto, MetalinkImportRequest,
    PROTOCOL_VERSION, UpdateDaemonConfigRequest, UpdateTransferRequest, default_daemon_url,
    default_db_path, default_token_path,
};
use clap::{Parser, Subcommand, ValueEnum};
use tokio::sync::watch;

use client::{DaemonClient, print_transfers_table};
use standalone::{
    StandaloneOptions, parse_manifest_source, run_delta_index, run_delta_sync,
    run_metalink_standalone, run_remote_zip_extract, run_remote_zip_list, run_standalone_download,
};

#[derive(Debug, Clone, Copy, ValueEnum)]
enum ProfileArg {
    FullThrottle,
    Balanced,
    Realtime,
}

impl From<ProfileArg> for CongestionProfile {
    fn from(value: ProfileArg) -> Self {
        match value {
            ProfileArg::FullThrottle => Self::FullThrottle,
            ProfileArg::Balanced => Self::Balanced,
            ProfileArg::Realtime => Self::Realtime,
        }
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "betterfdm",
    version,
    about = "BetterFDM v2 transfer engine CLI (standalone, daemon client, delta-sync & native host)"
)]
struct Cli {
    /// Daemon HTTP base URL (e.g. http://127.0.0.1:47219).
    #[arg(long, global = true, default_value_t = default_daemon_url(DEFAULT_DAEMON_PORT))]
    daemon: String,

    /// Bearer token for daemon IPC (reads BETTERFDM_TOKEN or default auth.token if omitted).
    #[arg(long, global = true)]
    token: Option<String>,

    /// Explicit path to the daemon Bearer token file.
    #[arg(long, global = true)]
    token_file: Option<PathBuf>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Download a URL directly in standalone mode (zero daemon required).
    Get {
        url: String,
        #[arg(short = 'm', long = "mirror")]
        mirrors: Vec<String>,
        #[arg(short = 'H', long = "header", value_parser = parse_header_kv)]
        headers: Vec<(String, String)>,
        #[arg(short = 'd', long = "output-dir")]
        output_dir: Option<PathBuf>,
        #[arg(short = 'o', long = "output")]
        filename: Option<String>,
        #[arg(long)]
        db: Option<PathBuf>,
        #[arg(long, value_enum, default_value_t = ProfileArg::Balanced)]
        profile: ProfileArg,
        #[arg(long, value_parser = parse_rate_bps)]
        max_rate: Option<u64>,
        #[arg(short = 'n', long, default_value_t = 16)]
        connections: usize,
        #[arg(long, conflicts_with = "sha256")]
        blake3: Option<String>,
        #[arg(long, conflicts_with = "blake3")]
        sha256: Option<String>,
        #[arg(long, conflicts_with = "remote_zip")]
        extract_stream: bool,
        #[arg(long, conflicts_with = "extract_stream")]
        remote_zip: bool,
        /// Local seed file path for FastCDC HTTP Range delta-sync.
        #[arg(long, requires = "manifest")]
        seed: Option<PathBuf>,
        /// FastCDC `.bfdm-delta.json` manifest URL or local file path.
        #[arg(long, requires = "seed")]
        manifest: Option<String>,
    },
    /// Enqueue a transfer on the running `betterfdmd` daemon.
    Add {
        url: String,
        #[arg(short = 'm', long = "mirror")]
        mirrors: Vec<String>,
        #[arg(short = 'H', long = "header", value_parser = parse_header_kv)]
        headers: Vec<(String, String)>,
        #[arg(short = 'd', long = "output-dir")]
        output_dir: Option<PathBuf>,
        #[arg(short = 'o', long = "output")]
        filename: Option<String>,
        #[arg(long, value_enum, default_value_t = ProfileArg::Balanced)]
        profile: ProfileArg,
        #[arg(long, value_parser = parse_rate_bps)]
        max_rate: Option<u64>,
        #[arg(long)]
        priority: Option<i32>,
        #[arg(long, conflicts_with = "sha256")]
        blake3: Option<String>,
        #[arg(long, conflicts_with = "blake3")]
        sha256: Option<String>,
        #[arg(long, conflicts_with = "remote_zip")]
        extract_stream: bool,
        #[arg(long, conflicts_with = "extract_stream")]
        remote_zip: bool,
        /// Local seed file path for FastCDC HTTP Range delta-sync.
        #[arg(long, requires = "manifest")]
        seed: Option<PathBuf>,
        /// FastCDC `.bfdm-delta.json` manifest URL or local file path.
        #[arg(long, requires = "seed")]
        manifest: Option<String>,
    },
    /// Show daemon status and queued/active/completed transfers.
    Status,
    /// Stream real-time transfer telemetry from `betterfdmd` over WebSocket.
    Watch,
    /// Pause an active or queued transfer on `betterfdmd`.
    Pause { id: u64 },
    /// Pause all active/queued transfers on `betterfdmd`.
    PauseAll,
    /// Resume a paused transfer on `betterfdmd`.
    Resume {
        id: u64,
        #[arg(short = 'H', long = "header", value_parser = parse_header_kv)]
        headers: Vec<(String, String)>,
    },
    /// Resume all paused transfers on `betterfdmd`.
    ResumeAll,
    /// Update queue priority of a transfer on `betterfdmd`.
    Priority { id: u64, priority: i32 },
    /// Refresh expired URL/headers for a transfer in `needs_auth_refresh` state.
    Refresh {
        id: u64,
        #[arg(long)]
        url: Option<String>,
        #[arg(short = 'H', long = "header", value_parser = parse_header_kv)]
        headers: Vec<(String, String)>,
    },
    /// Cancel (if running) and remove a transfer record from `betterfdmd`.
    Remove { id: u64 },
    /// FastCDC content-defined chunking and HTTP Range delta-sync tools (v1.1).
    Delta {
        #[command(subcommand)]
        action: DeltaAction,
    },
    /// Download or enqueue files from an RFC 5854 Metalink v4 `.meta4` file or URL (v1.1).
    Metalink {
        source: String,
        /// Enqueue onto the running `betterfdmd` daemon instead of downloading standalone.
        #[arg(long)]
        daemon_add: bool,
        #[arg(short = 'H', long = "header", value_parser = parse_header_kv)]
        headers: Vec<(String, String)>,
        #[arg(short = 'd', long = "output-dir")]
        output_dir: Option<PathBuf>,
        #[arg(long, value_enum, default_value_t = ProfileArg::Balanced)]
        profile: ProfileArg,
        #[arg(long, value_parser = parse_rate_bps)]
        max_rate: Option<u64>,
        #[arg(short = 'n', long, default_value_t = 16)]
        connections: usize,
    },
    /// Enqueue or download a newline-separated batch URL list file (v1.1).
    Batch {
        file: PathBuf,
        /// Enqueue onto the running `betterfdmd` daemon instead of downloading standalone.
        #[arg(long)]
        daemon_add: bool,
        #[arg(short = 'H', long = "header", value_parser = parse_header_kv)]
        headers: Vec<(String, String)>,
        #[arg(short = 'd', long = "output-dir")]
        output_dir: Option<PathBuf>,
        #[arg(long, value_enum, default_value_t = ProfileArg::Balanced)]
        profile: ProfileArg,
        #[arg(long, value_parser = parse_rate_bps)]
        max_rate: Option<u64>,
        #[arg(long)]
        priority: Option<i32>,
    },
    /// Inspect or selectively extract entries from a remote ZIP via HTTP Range.
    Zip {
        #[command(subcommand)]
        action: ZipAction,
    },
    /// View or live-update `betterfdmd` runtime configuration (v2.0).
    Config {
        #[command(subcommand)]
        action: ConfigAction,
    },
    /// Manage smart auto-routing rules on `betterfdmd` (v2.0).
    Rules {
        #[command(subcommand)]
        action: RulesAction,
    },
    /// Manage time-of-day bandwidth schedules on `betterfdmd` (v2.0).
    Schedule {
        #[command(subcommand)]
        action: ScheduleAction,
    },
    /// Show aggregate transfer statistics, delta-sync savings, and audit activity (v2.0).
    Stats,
    /// Diagnose local BetterFDM installation, SQLite WAL state, and daemon connectivity (v2.0).
    Doctor,
    /// Run the Chromium/Firefox Native Messaging stdio bridge for the browser extension (v2.0).
    NativeHost,
    /// Run built-in local HTTP Range benchmark (work-stealing vs 1-conn vs curl).
    Bench {
        #[arg(long, default_value_t = 32)]
        size_mb: usize,
        #[arg(long, default_value_t = 4)]
        connections: usize,
        #[arg(long, default_value_t = 2)]
        delay_ms: u64,
    },
}

#[derive(Debug, Subcommand)]
enum DeltaAction {
    /// Index a local file into a FastCDC + BLAKE3 `.bfdm-delta.json` manifest.
    Index {
        file: PathBuf,
        #[arg(short = 'o', long = "output")]
        output: Option<PathBuf>,
        /// Target average chunk size in KiB (default: 64 KiB).
        #[arg(long, default_value_t = 64)]
        avg_kb: usize,
    },
    /// Synchronize a remote file using a local seed and FastCDC manifest via HTTP Range.
    Sync {
        url: String,
        #[arg(long)]
        seed: PathBuf,
        #[arg(long)]
        manifest: String,
        #[arg(short = 'm', long = "mirror")]
        mirrors: Vec<String>,
        #[arg(short = 'H', long = "header", value_parser = parse_header_kv)]
        headers: Vec<(String, String)>,
        #[arg(short = 'd', long = "output-dir")]
        output_dir: Option<PathBuf>,
        #[arg(short = 'o', long = "output")]
        filename: Option<String>,
        #[arg(long, value_enum, default_value_t = ProfileArg::Balanced)]
        profile: ProfileArg,
        #[arg(long, value_parser = parse_rate_bps)]
        max_rate: Option<u64>,
        #[arg(short = 'n', long, default_value_t = 8)]
        connections: usize,
    },
}

#[derive(Debug, Subcommand)]
enum ConfigAction {
    /// Display live `betterfdmd` runtime configuration.
    Get,
    /// Live-update `betterfdmd` profile, global bandwidth cap, or concurrency.
    Set {
        #[arg(long, value_enum)]
        profile: Option<ProfileArg>,
        #[arg(long, value_parser = parse_rate_bps)]
        global_max_rate: Option<u64>,
        /// Remove the global aggregate bandwidth cap.
        #[arg(long, default_value_t = false)]
        clear_rate: bool,
        #[arg(long)]
        max_concurrent: Option<usize>,
    },
}

#[derive(Debug, Subcommand)]
enum RulesAction {
    /// List smart auto-routing rules.
    List,
    /// Add a new smart auto-routing rule.
    Add {
        name: String,
        #[arg(long)]
        host: Option<String>,
        #[arg(long)]
        filename: Option<String>,
        #[arg(long)]
        url_pattern: Option<String>,
        #[arg(long)]
        subfolder: Option<String>,
        #[arg(long, value_enum)]
        profile: Option<ProfileArg>,
        #[arg(long, value_parser = parse_rate_bps)]
        max_rate: Option<u64>,
        #[arg(long)]
        priority: Option<i32>,
        #[arg(long)]
        extract: Option<String>,
    },
    /// Delete a smart auto-routing rule by ID.
    Remove { id: u64 },
}

#[derive(Debug, Subcommand)]
enum ScheduleAction {
    /// List configured time-of-day bandwidth schedules.
    List,
    /// Add a new UTC time-of-day bandwidth schedule.
    Add {
        name: String,
        /// Start time in HH:MM (UTC), e.g. 23:00.
        #[arg(long)]
        start: String,
        /// End time in HH:MM (UTC), e.g. 07:00.
        #[arg(long)]
        end: String,
        #[arg(long, value_enum)]
        profile: ProfileArg,
        #[arg(long, value_parser = parse_rate_bps)]
        global_max_rate: Option<u64>,
        /// Weekday bitmask (bit 0=Mon..bit 6=Sun, default 127 = every day).
        #[arg(long, default_value_t = 0x7F)]
        days_mask: u8,
    },
    /// Delete a bandwidth schedule by ID.
    Remove { id: u64 },
}

#[derive(Debug, Subcommand)]
enum ZipAction {
    /// List remote ZIP Central Directory entries fetching only the last <= 64 KiB.
    List {
        url: String,
        #[arg(short = 'H', long = "header", value_parser = parse_header_kv)]
        headers: Vec<(String, String)>,
    },
    /// Selectively extract matching remote ZIP entries via targeted HTTP Range fetches.
    Extract {
        url: String,
        #[arg(long = "match")]
        pattern: Option<String>,
        #[arg(short = 'd', long = "output-dir")]
        output_dir: Option<PathBuf>,
        #[arg(short = 'H', long = "header", value_parser = parse_header_kv)]
        headers: Vec<(String, String)>,
    },
}

/// Detects direct browser Native Messaging host invocation where Chrome/Edge passes
/// `chrome-extension://<id>/` (and optionally `--parent-window=...` on Windows) or Firefox passes
/// the manifest JSON path + extension ID, since browser manifests cannot pass CLI subcommands.
fn is_browser_native_host_invocation(args: &[String]) -> bool {
    let Some(first) = args.get(1) else {
        return false;
    };
    if first.starts_with("chrome-extension://") || first.starts_with("moz-extension://") {
        return true;
    }
    if first.ends_with(".json") && args.get(2).is_some_and(|a| !a.starts_with('-')) {
        return true;
    }
    args.iter()
        .skip(1)
        .any(|a| a.starts_with("--parent-window="))
}

#[tokio::main]
async fn main() -> ExitCode {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();

    let raw_args: Vec<String> = std::env::args().collect();
    if is_browser_native_host_invocation(&raw_args) {
        let daemon_url = std::env::var("BETTERFDM_DAEMON_URL")
            .unwrap_or_else(|_| default_daemon_url(DEFAULT_DAEMON_PORT));
        let token = std::env::var("BETTERFDM_TOKEN").ok();
        if let Err(err) = native_host::run_native_host(daemon_url, token, None).await {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
        return ExitCode::SUCCESS;
    }

    let cli = Cli::parse();
    if let Err(err) = dispatch(cli).await {
        eprintln!("error: {err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn dispatch(mut cli: Cli) -> Result<(), CoreError> {
    if cli.token.is_none() {
        cli.token = std::env::var("BETTERFDM_TOKEN").ok();
    }
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));

    match cli.command {
        Commands::Get {
            url,
            mirrors,
            headers,
            output_dir,
            filename,
            db,
            profile,
            max_rate,
            connections,
            blake3,
            sha256,
            extract_stream,
            remote_zip,
            seed,
            manifest,
        } => {
            let expected_hash = resolve_hash_flag(blake3, sha256);
            let extraction_mode = if extract_stream {
                ExtractionMode::StreamTar
            } else if remote_zip {
                ExtractionMode::RemoteZip
            } else {
                ExtractionMode::None
            };
            let delta_seed = match (seed, manifest) {
                (Some(s), Some(m)) => Some((s, parse_manifest_source(&m))),
                _ => None,
            };
            let mirror_specs = build_mirror_specs(&mirrors);
            run_standalone_download(StandaloneOptions {
                url,
                mirrors: mirror_specs,
                headers,
                output_dir: output_dir.unwrap_or(cwd),
                filename,
                db_path: db,
                profile: profile.into(),
                max_rate_bps: max_rate,
                max_connections: connections,
                expected_hash,
                extraction_mode,
                delta_seed,
            })
            .await
        }
        Commands::Add {
            url,
            mirrors,
            headers,
            output_dir,
            filename,
            profile,
            max_rate,
            priority,
            blake3,
            sha256,
            extract_stream,
            remote_zip,
            seed,
            manifest,
        } => {
            let client =
                DaemonClient::connect_config(cli.daemon, cli.token, cli.token_file.as_deref())?;
            let req = AddTransferRequest {
                primary_url: url,
                mirrors: build_mirror_specs(&mirrors),
                headers,
                output_dir: output_dir.map(|p| p.to_string_lossy().into_owned()),
                output_filename: filename,
                congestion_profile: profile.into(),
                max_rate_bps: max_rate,
                expected_hash: resolve_hash_flag(blake3, sha256),
                extraction_mode: if extract_stream {
                    ExtractionModeDto::StreamTar
                } else if remote_zip {
                    ExtractionModeDto::RemoteZip
                } else {
                    ExtractionModeDto::None
                },
                priority,
                delta_seed_path: seed.map(|p| p.to_string_lossy().into_owned()),
                delta_manifest: manifest,
                apply_rules: Some(true),
            };
            let id = client.add_transfer(&req).await?;
            println!("Enqueued transfer #{id}");
            Ok(())
        }
        Commands::Status => {
            let client =
                DaemonClient::connect_config(cli.daemon, cli.token, cli.token_file.as_deref())?;
            let status = client.health().await?;
            let transfers = client.list_transfers().await?;
            print_transfers_table(&status, &transfers);
            Ok(())
        }
        Commands::Watch => {
            let client =
                DaemonClient::connect_config(cli.daemon, cli.token, cli.token_file.as_deref())?;
            let (tx, rx) = watch::channel(false);
            let sig = tokio::spawn(async move {
                if tokio::signal::ctrl_c().await.is_ok() {
                    let _ = tx.send(true);
                }
            });
            let res = client.watch_events(rx).await;
            sig.abort();
            res
        }
        Commands::Pause { id } => {
            let client =
                DaemonClient::connect_config(cli.daemon, cli.token, cli.token_file.as_deref())?;
            let res = client.pause(TransferId(id)).await?;
            println!("{}", res.message);
            Ok(())
        }
        Commands::PauseAll => {
            let client =
                DaemonClient::connect_config(cli.daemon, cli.token, cli.token_file.as_deref())?;
            let res = client.pause_all().await?;
            println!("{}", res.message);
            Ok(())
        }
        Commands::Resume { id, headers } => {
            let client =
                DaemonClient::connect_config(cli.daemon, cli.token, cli.token_file.as_deref())?;
            let res = client.resume(TransferId(id), headers).await?;
            println!("{}", res.message);
            Ok(())
        }
        Commands::ResumeAll => {
            let client =
                DaemonClient::connect_config(cli.daemon, cli.token, cli.token_file.as_deref())?;
            let res = client.resume_all().await?;
            println!("{}", res.message);
            Ok(())
        }
        Commands::Priority { id, priority } => {
            let client =
                DaemonClient::connect_config(cli.daemon, cli.token, cli.token_file.as_deref())?;
            let updated = client
                .update_transfer(
                    TransferId(id),
                    &UpdateTransferRequest {
                        priority: Some(priority),
                    },
                )
                .await?;
            println!(
                "Updated transfer #{} ({}) priority -> {}",
                updated.id, updated.filename, updated.priority
            );
            Ok(())
        }
        Commands::Refresh { id, url, headers } => {
            let client =
                DaemonClient::connect_config(cli.daemon, cli.token, cli.token_file.as_deref())?;
            let res = client
                .refresh_auth(&AuthRefreshRequest {
                    id: TransferId(id),
                    updated_url: url,
                    updated_headers: headers,
                })
                .await?;
            println!("{}", res.message);
            Ok(())
        }
        Commands::Remove { id } => {
            let client =
                DaemonClient::connect_config(cli.daemon, cli.token, cli.token_file.as_deref())?;
            let res = client.remove(TransferId(id)).await?;
            println!("{}", res.message);
            Ok(())
        }
        Commands::Delta { action } => match action {
            DeltaAction::Index {
                file,
                output,
                avg_kb,
            } => run_delta_index(&file, output.as_deref(), avg_kb),
            DeltaAction::Sync {
                url,
                seed,
                manifest,
                mirrors,
                headers,
                output_dir,
                filename,
                profile,
                max_rate,
                connections,
            } => {
                run_delta_sync(
                    url,
                    build_mirror_specs(&mirrors),
                    headers,
                    seed,
                    manifest,
                    output_dir.unwrap_or(cwd),
                    filename,
                    profile.into(),
                    max_rate,
                    connections,
                )
                .await
            }
        },
        Commands::Metalink {
            source,
            daemon_add,
            headers,
            output_dir,
            profile,
            max_rate,
            connections,
        } => {
            if daemon_add {
                let client =
                    DaemonClient::connect_config(cli.daemon, cli.token, cli.token_file.as_deref())?;
                let (url, xml) = if source.starts_with("http://") || source.starts_with("https://")
                {
                    (Some(source), None)
                } else {
                    (None, Some(std::fs::read_to_string(&source)?))
                };
                let res = client
                    .import_metalink(&MetalinkImportRequest {
                        url,
                        xml,
                        headers,
                        output_dir: output_dir.map(|p| p.to_string_lossy().into_owned()),
                        congestion_profile: profile.into(),
                        max_rate_bps: max_rate,
                    })
                    .await?;
                println!(
                    "Enqueued {} file(s) from Metalink: {:?}",
                    res.ids.len(),
                    res.filenames
                );
                Ok(())
            } else {
                run_metalink_standalone(
                    &source,
                    &headers,
                    &output_dir.unwrap_or(cwd),
                    profile.into(),
                    max_rate,
                    connections,
                )
                .await
            }
        }
        Commands::Batch {
            file,
            daemon_add,
            headers,
            output_dir,
            profile,
            max_rate,
            priority,
        } => {
            let content = std::fs::read_to_string(&file)?;
            let urls: Vec<String> = content
                .lines()
                .map(str::trim)
                .filter(|l| !l.is_empty() && !l.starts_with('#'))
                .map(str::to_owned)
                .collect();
            if daemon_add {
                let client =
                    DaemonClient::connect_config(cli.daemon, cli.token, cli.token_file.as_deref())?;
                let res = client
                    .batch_enqueue(&BatchEnqueueRequest {
                        urls,
                        output_dir: output_dir.map(|p| p.to_string_lossy().into_owned()),
                        headers,
                        congestion_profile: profile.into(),
                        max_rate_bps: max_rate,
                        priority,
                    })
                    .await?;
                println!(
                    "Batch enqueued {} transfer(s) (skipped: {})",
                    res.ids.len(),
                    res.skipped.len()
                );
                for skip in res.skipped {
                    eprintln!("  skipped: {skip}");
                }
                Ok(())
            } else {
                let out_dir = output_dir.unwrap_or(cwd);
                for url in urls {
                    run_standalone_download(StandaloneOptions {
                        url,
                        mirrors: Vec::new(),
                        headers: headers.clone(),
                        output_dir: out_dir.clone(),
                        filename: None,
                        db_path: None,
                        profile: profile.into(),
                        max_rate_bps: max_rate,
                        max_connections: 16,
                        expected_hash: None,
                        extraction_mode: ExtractionMode::None,
                        delta_seed: None,
                    })
                    .await?;
                }
                Ok(())
            }
        }
        Commands::Zip { action } => match action {
            ZipAction::List { url, headers } => run_remote_zip_list(&url, &headers).await,
            ZipAction::Extract {
                url,
                pattern,
                output_dir,
                headers,
            } => {
                run_remote_zip_extract(
                    &url,
                    &headers,
                    &output_dir.unwrap_or(cwd),
                    pattern.as_deref(),
                )
                .await
            }
        },
        Commands::Config { action } => {
            let client =
                DaemonClient::connect_config(cli.daemon, cli.token, cli.token_file.as_deref())?;
            match action {
                ConfigAction::Get => {
                    let cfg = client.get_config().await?;
                    println!(
                        "profile: {:?}\nglobal_max_rate_bps: {:?}\nmax_concurrent_transfers: {}\nactive_schedule: {}",
                        cfg.default_profile,
                        cfg.global_max_rate_bps,
                        cfg.max_concurrent_transfers,
                        cfg.active_schedule.as_deref().unwrap_or("none")
                    );
                    Ok(())
                }
                ConfigAction::Set {
                    profile,
                    global_max_rate,
                    clear_rate,
                    max_concurrent,
                } => {
                    let cfg = client
                        .update_config(&UpdateDaemonConfigRequest {
                            default_profile: profile.map(Into::into),
                            global_max_rate_bps: global_max_rate,
                            clear_global_max_rate: clear_rate,
                            max_concurrent_transfers: max_concurrent,
                        })
                        .await?;
                    println!(
                        "Updated live config: profile={:?}, global_cap={:?}, max_concurrent={}",
                        cfg.default_profile, cfg.global_max_rate_bps, cfg.max_concurrent_transfers
                    );
                    Ok(())
                }
            }
        }
        Commands::Rules { action } => {
            let client =
                DaemonClient::connect_config(cli.daemon, cli.token, cli.token_file.as_deref())?;
            match action {
                RulesAction::List => {
                    let rules = client.list_rules().await?;
                    if rules.is_empty() {
                        println!("No smart routing rules configured.");
                    }
                    for r in rules {
                        println!(
                            "#{} {} | prio={} | host={:?} file={:?} -> dir={:?} profile={:?} extract={:?}",
                            r.id,
                            r.name,
                            r.priority,
                            r.host_pattern,
                            r.filename_pattern,
                            r.target_subfolder,
                            r.congestion_profile,
                            r.extraction_mode
                        );
                    }
                    Ok(())
                }
                RulesAction::Add {
                    name,
                    host,
                    filename,
                    url_pattern,
                    subfolder,
                    profile,
                    max_rate,
                    priority,
                    extract,
                } => {
                    let rule = client
                        .create_rule(&CreateRoutingRuleRequest {
                            name,
                            enabled: true,
                            priority: priority.unwrap_or(0),
                            host_pattern: host,
                            filename_pattern: filename,
                            url_pattern,
                            target_subfolder: subfolder,
                            congestion_profile: profile.map(Into::into),
                            max_rate_bps: max_rate,
                            queue_priority: priority,
                            extraction_mode: extract,
                        })
                        .await?;
                    println!("Created routing rule #{} ({})", rule.id, rule.name);
                    Ok(())
                }
                RulesAction::Remove { id } => {
                    let ack = client.delete_rule(id).await?;
                    println!("{}", ack.message);
                    Ok(())
                }
            }
        }
        Commands::Schedule { action } => {
            let client =
                DaemonClient::connect_config(cli.daemon, cli.token, cli.token_file.as_deref())?;
            match action {
                ScheduleAction::List => {
                    let items = client.list_schedules().await?;
                    if items.is_empty() {
                        println!("No bandwidth schedules configured.");
                    }
                    for s in items {
                        println!(
                            "#{} {} | {:02}:{:02}..{:02}:{:02} UTC | mask=0x{:02x} | {:?} | cap={:?}",
                            s.id,
                            s.name,
                            s.start_minute / 60,
                            s.start_minute % 60,
                            s.end_minute / 60,
                            s.end_minute % 60,
                            s.days_mask,
                            s.congestion_profile,
                            s.global_max_rate_bps
                        );
                    }
                    Ok(())
                }
                ScheduleAction::Add {
                    name,
                    start,
                    end,
                    profile,
                    global_max_rate,
                    days_mask,
                } => {
                    let start_minute = parse_hhmm(&start)?;
                    let end_minute = parse_hhmm(&end)?;
                    let entry = client
                        .create_schedule(&CreateScheduleRequest {
                            name,
                            enabled: true,
                            days_mask,
                            start_minute,
                            end_minute,
                            congestion_profile: profile.into(),
                            global_max_rate_bps: global_max_rate,
                        })
                        .await?;
                    println!("Created bandwidth schedule #{} ({})", entry.id, entry.name);
                    Ok(())
                }
                ScheduleAction::Remove { id } => {
                    let ack = client.delete_schedule(id).await?;
                    println!("{}", ack.message);
                    Ok(())
                }
            }
        }
        Commands::Stats => {
            let client =
                DaemonClient::connect_config(cli.daemon, cli.token, cli.token_file.as_deref())?;
            let data = client.stats().await?;
            println!(
                "Transfers: total={}, completed={}, active={}, queued={}, failed={}",
                data.stats.total_transfers,
                data.stats.completed_transfers,
                data.stats.active_transfers,
                data.stats.queued_transfers,
                data.stats.failed_transfers
            );
            println!(
                "Volume:    downloaded={} bytes | delta-sync saved={} bytes",
                data.stats.total_downloaded_bytes, data.stats.total_delta_saved_bytes
            );
            if !data.recent_events.is_empty() {
                println!("Recent activity:");
                for ev in data.recent_events.iter().take(15) {
                    let tid = ev
                        .transfer_id
                        .map_or_else(String::new, |t| format!("[#{t}] "));
                    println!("  {tid}{}: {}", ev.event_type, ev.message);
                }
            }
            Ok(())
        }
        Commands::Doctor => {
            println!(
                "BetterFDM CLI {} (IPC protocol v{})",
                env!("CARGO_PKG_VERSION"),
                PROTOCOL_VERSION
            );
            let db_path = default_db_path();
            let tok_path = cli.token_file.clone().unwrap_or_else(default_token_path);
            println!(
                "Default DB:    {} ({})",
                db_path.display(),
                if db_path.exists() {
                    "present"
                } else {
                    "not created yet"
                }
            );
            println!(
                "Token file:    {} ({})",
                tok_path.display(),
                if tok_path.exists() {
                    "present"
                } else {
                    "missing"
                }
            );
            match DaemonClient::connect_config(
                cli.daemon.clone(),
                cli.token,
                cli.token_file.as_deref(),
            ) {
                Ok(client) => match client.health().await {
                    Ok(status) => {
                        println!(
                            "Daemon:        ONLINE at {} (IPC v{}, profile {:?}, active {}, queued {})",
                            cli.daemon,
                            status.protocol_version,
                            status.default_profile,
                            status.active_transfers,
                            status.queued_transfers
                        );
                        println!("WebUI:         {}/", cli.daemon.trim_end_matches('/'));
                    }
                    Err(err) => {
                        println!("Daemon:        OFFLINE/UNREACHABLE ({err})");
                    }
                },
                Err(err) => {
                    println!("Daemon auth:   NOT READY ({err})");
                }
            }
            Ok(())
        }
        Commands::NativeHost => {
            native_host::run_native_host(cli.daemon, cli.token, cli.token_file.as_deref()).await
        }
        Commands::Bench {
            size_mb,
            connections,
            delay_ms,
        } => bench::run_benchmark(size_mb, connections, delay_ms).await,
    }
}

fn resolve_hash_flag(
    blake3: Option<String>,
    sha256: Option<String>,
) -> Option<(HashAlgorithm, String)> {
    if let Some(hex) = blake3 {
        Some((HashAlgorithm::Blake3, hex))
    } else {
        sha256.map(|hex| (HashAlgorithm::Sha256, hex))
    }
}

fn build_mirror_specs(mirrors: &[String]) -> Vec<MirrorSpec> {
    mirrors
        .iter()
        .enumerate()
        .map(|(i, url)| MirrorSpec {
            url: url.clone(),
            priority: u8::try_from(i + 1).unwrap_or(u8::MAX),
        })
        .collect()
}

/// Parses `"Header-Name: value"` CLI flags safely.
fn parse_header_kv(raw: &str) -> Result<(String, String), String> {
    let (name, value) = raw
        .split_once(':')
        .ok_or_else(|| "header must be formatted as 'Name: Value'".to_owned())?;
    let trimmed_name = name.trim();
    if trimmed_name.is_empty() {
        return Err("header name cannot be empty".to_owned());
    }
    Ok((trimmed_name.to_owned(), value.trim().to_owned()))
}

/// Parses byte-per-second limits such as `500K`, `10M`, `1G`, or raw integer bytes/sec.
fn parse_rate_bps(raw: &str) -> Result<u64, String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("rate limit cannot be empty".to_owned());
    }
    let (num_str, mult) = if let Some(n) = s.strip_suffix(['k', 'K']) {
        (n, 1024u64)
    } else if let Some(n) = s.strip_suffix(['m', 'M']) {
        (n, 1024u64 * 1024)
    } else if let Some(n) = s.strip_suffix(['g', 'G']) {
        (n, 1024u64 * 1024 * 1024)
    } else {
        (s, 1u64)
    };
    let val = num_str
        .trim()
        .parse::<u64>()
        .map_err(|_| format!("invalid rate specification {raw:?}; use e.g. 500K, 10M, 262144"))?;
    val.checked_mul(mult)
        .filter(|&v| v > 0)
        .ok_or_else(|| format!("rate {raw:?} out of bounds"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_rates_and_headers() {
        assert_eq!(parse_rate_bps("262144").unwrap(), 262_144);
        assert_eq!(parse_rate_bps("500K").unwrap(), 500 * 1024);
        assert_eq!(parse_rate_bps("10m").unwrap(), 10 * 1024 * 1024);
        assert!(parse_rate_bps("0M").is_err());
        assert!(parse_rate_bps("abc").is_err());

        assert_eq!(
            parse_header_kv("Authorization: Bearer abc").unwrap(),
            ("Authorization".to_owned(), "Bearer abc".to_owned())
        );
        assert!(parse_header_kv("InvalidHeader").is_err());

        assert!(is_browser_native_host_invocation(&[
            "betterfdm.exe".to_owned(),
            "chrome-extension://abcdefghijklmnop/".to_owned(),
        ]));
        assert!(!is_browser_native_host_invocation(&[
            "betterfdm.exe".to_owned(),
            "status".to_owned(),
        ]));
    }

    #[test]
    fn parses_cli_subcommands() {
        let get = Cli::try_parse_from([
            "betterfdm",
            "get",
            "https://example.com/file.iso",
            "--profile",
            "realtime",
            "--max-rate",
            "5M",
            "-n",
            "8",
        ])
        .unwrap();
        assert!(matches!(get.command, Commands::Get { connections: 8, .. }));

        let zip = Cli::try_parse_from([
            "betterfdm",
            "zip",
            "extract",
            "https://example.com/app.zip",
            "--match",
            "config/",
        ])
        .unwrap();
        assert!(matches!(
            zip.command,
            Commands::Zip {
                action: ZipAction::Extract { .. }
            }
        ));

        let delta = Cli::try_parse_from([
            "betterfdm",
            "delta",
            "sync",
            "https://example.com/v2.iso",
            "--seed",
            "v1.iso",
            "--manifest",
            "https://example.com/v2.iso.bfdm-delta.json",
        ])
        .unwrap();
        assert!(matches!(
            delta.command,
            Commands::Delta {
                action: DeltaAction::Sync { .. }
            }
        ));

        let sched = Cli::try_parse_from([
            "betterfdm",
            "schedule",
            "add",
            "Overnight",
            "--start",
            "23:00",
            "--end",
            "07:00",
            "--profile",
            "full-throttle",
        ])
        .unwrap();
        assert!(matches!(
            sched.command,
            Commands::Schedule {
                action: ScheduleAction::Add { .. }
            }
        ));
    }
}
