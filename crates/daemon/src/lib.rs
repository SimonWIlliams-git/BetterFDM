//! Headless queue manager, embedded WebUI, and authenticated HTTP/WebSocket IPC v2 daemon.

pub mod manager;
pub mod server;
pub mod webui;

pub use manager::{DaemonConfig, QueueManager};
pub use server::{RunningDaemon, generate_auth_token, write_token_file};
