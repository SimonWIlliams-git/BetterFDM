use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use betterfdm_core::CongestionProfile;
use betterfdm_core::scheduler::SchedulerConfig;
use betterfdm_core::storage::StorageConfig;
use betterfdm_daemon::{DaemonConfig, RunningDaemon};
use betterfdm_proto::{DEFAULT_DAEMON_PORT, PROTOCOL_VERSION, default_db_path, default_token_path};
use clap::{Parser, ValueEnum};
use tracing_subscriber::EnvFilter;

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
    name = "betterfdmd",
    version,
    about = "BetterFDM v2 headless transfer daemon (Embedded WebUI + HTTP/WS IPC v2 + SQLite WAL)"
)]
struct Args {
    /// Socket address to bind for IPC HTTP+WebSocket API and embedded WebUI.
    #[arg(long, default_value_t = SocketAddr::from(([127, 0, 0, 1], DEFAULT_DAEMON_PORT)))]
    bind: SocketAddr,

    /// Path to SQLite WAL state database.
    #[arg(long)]
    db: Option<PathBuf>,

    /// Default output directory for downloaded files.
    #[arg(short = 'd', long)]
    output_dir: Option<PathBuf>,

    /// Explicit 256-bit Bearer token (reads BETTERFDM_TOKEN or generates a random token if omitted).
    #[arg(long)]
    token: Option<String>,

    /// File path where the active Bearer token is saved for local CLI clients.
    #[arg(long)]
    token_file: Option<PathBuf>,

    /// Print the active Bearer token (and WebUI fragment link) to stdout on startup.
    #[arg(long, default_value_t = false)]
    print_token: bool,

    /// Maximum concurrent downloads in the daemon queue.
    #[arg(long, default_value_t = 4)]
    max_concurrent: usize,

    /// Default anti-bufferbloat congestion profile.
    #[arg(long, value_enum, default_value_t = ProfileArg::Balanced)]
    profile: ProfileArg,

    /// Global aggregate download speed cap across all active transfers (e.g. 500K, 20M, 1G).
    #[arg(long, value_parser = parse_rate_bps)]
    global_max_rate: Option<u64>,

    /// Maximum HTTP connections per transfer.
    #[arg(long, default_value_t = 16)]
    max_connections: usize,

    /// Automatically resume transfers recovered from an unclean previous shutdown.
    #[arg(long, default_value_t = false)]
    auto_resume: bool,

    /// Disable the embedded WebUI dashboard (serve API endpoints only).
    #[arg(long, default_value_t = false)]
    no_webui: bool,
}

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
        .map_err(|_| format!("invalid rate specification {raw:?}; use e.g. 500K, 10M"))?;
    val.checked_mul(mult)
        .filter(|&v| v > 0)
        .ok_or_else(|| format!("rate {raw:?} out of bounds"))
}

#[tokio::main]
async fn main() -> ExitCode {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();

    let args = Args::parse();
    let token_path = args.token_file.unwrap_or_else(default_token_path);
    let db_path = args.db.unwrap_or_else(default_db_path);
    let default_output_dir = args
        .output_dir
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));

    let token = args
        .token
        .or_else(|| std::env::var("BETTERFDM_TOKEN").ok())
        .unwrap_or_default();

    let cfg = DaemonConfig {
        bind_addr: args.bind,
        db_path: db_path.clone(),
        default_output_dir: default_output_dir.clone(),
        token,
        token_path: Some(token_path.clone()),
        max_concurrent_transfers: args.max_concurrent.max(1),
        default_profile: args.profile.into(),
        global_max_rate_bps: args.global_max_rate,
        auto_resume_recovered: args.auto_resume,
        enable_webui: !args.no_webui,
        scheduler_cfg: SchedulerConfig {
            max_connections: args.max_connections.max(1),
            ..SchedulerConfig::default()
        },
        storage_cfg: StorageConfig::default(),
    };

    let daemon = match RunningDaemon::start(cfg).await {
        Ok(d) => d,
        Err(err) => {
            eprintln!("error: failed to start betterfdmd: {err}");
            return ExitCode::FAILURE;
        }
    };

    println!(
        "betterfdmd {} (IPC v{}) listening on http://{}",
        env!("CARGO_PKG_VERSION"),
        PROTOCOL_VERSION,
        daemon.addr
    );
    if daemon.webui_enabled {
        println!("WebUI:       http://{}/", daemon.addr);
    }
    println!("State DB:    {}", db_path.display());
    println!("Output dir:  {}", default_output_dir.display());
    println!("Token file:  {}", token_path.display());
    if args.print_token {
        println!("Bearer token: {}", daemon.token);
        if daemon.webui_enabled {
            println!(
                "WebUI link:   http://{}/#token={}",
                daemon.addr, daemon.token
            );
        }
    }

    if let Err(err) = tokio::signal::ctrl_c().await {
        eprintln!("warning: Ctrl+C signal listener error: {err}");
    } else {
        println!("\nShutting down betterfdmd cleanly...");
    }

    if let Err(err) = daemon.shutdown().await {
        eprintln!("error during daemon shutdown: {err}");
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_port_is_configured() {
        assert_eq!(DEFAULT_DAEMON_PORT, 47219);
    }

    #[test]
    fn cli_parses_defaults_and_overrides() {
        let parsed = Args::try_parse_from([
            "betterfdmd",
            "--bind",
            "127.0.0.1:48000",
            "--max-concurrent",
            "6",
            "--profile",
            "realtime",
            "--global-max-rate",
            "25M",
            "--auto-resume",
        ])
        .unwrap();
        assert_eq!(parsed.bind, SocketAddr::from(([127, 0, 0, 1], 48000)));
        assert_eq!(parsed.max_concurrent, 6);
        assert_eq!(parsed.global_max_rate, Some(25 * 1024 * 1024));
        assert!(parsed.auto_resume);
        assert!(matches!(parsed.profile, ProfileArg::Realtime));
    }
}
