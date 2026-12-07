use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use axum::extract::ws::{Message, WebSocket};
use axum::extract::{Path as AxumPath, Query, Request, State, WebSocketUpgrade};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, patch, post};
use axum::{Json, Router};
use betterfdm_core::rules::{BandwidthScheduleEntry, RoutingRule};
use betterfdm_core::{CoreError, TransferId};
use betterfdm_proto::{
    ActionResponse, AddTransferRequest, AddTransferResponse, AuthRefreshRequest,
    BatchEnqueueRequest, BatchEnqueueResponse, CreateRoutingRuleRequest, CreateScheduleRequest,
    DaemonEvent, DaemonRuntimeConfig, DaemonStatsResponse, DaemonStatus, ErrorResponse,
    MetalinkImportRequest, MetalinkImportResponse, RemoteZipExtractRequest,
    RemoteZipExtractResponse, RemoteZipInspectRequest, RemoteZipInspectResponse,
    ResumeTransferRequest, TransferSummary, UpdateDaemonConfigRequest, UpdateTransferRequest,
    constant_time_eq,
};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;

use crate::manager::{DaemonConfig, QueueManager};
use crate::webui::webui_router;

struct AppState {
    manager: Arc<QueueManager>,
    token: String,
    shutdown_rx: watch::Receiver<bool>,
}

/// Generates a 256-bit cryptographically random hex Bearer token (64 characters).
pub fn generate_auth_token() -> Result<String, CoreError> {
    let mut bytes = [0u8; 32];
    getrandom::getrandom(&mut bytes)
        .map_err(|e| CoreError::Storage(format!("CSPRNG failed generating auth token: {e}")))?;
    Ok(betterfdm_core::storage::encode_hex(&bytes))
}

/// Writes the Bearer token to `path` (with `0600` permissions on Unix).
pub fn write_token_file(path: &Path, token: &str) -> Result<(), CoreError> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }

    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(path)?;
        // Also tighten permissions if the file already existed with broader mode bits.
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
        f.write_all(token.as_bytes())?;
    }

    #[cfg(not(unix))]
    {
        std::fs::write(path, token.as_bytes())?;
    }

    Ok(())
}

/// Handle to a running HTTP/WS `betterfdmd` IPC server + optional embedded WebUI.
pub struct RunningDaemon {
    pub addr: SocketAddr,
    pub token: String,
    pub manager: Arc<QueueManager>,
    pub webui_enabled: bool,
    shutdown_tx: watch::Sender<bool>,
    handle: JoinHandle<Result<(), CoreError>>,
}

impl RunningDaemon {
    /// Starts `QueueManager` and binds the HTTP+WebSocket IPC server on `cfg.bind_addr`.
    pub async fn start(cfg: DaemonConfig) -> Result<Self, CoreError> {
        let token = if cfg.token.trim().is_empty() {
            generate_auth_token()?
        } else {
            cfg.token.trim().to_owned()
        };

        if let Some(ref token_path) = cfg.token_path {
            write_token_file(token_path, &token)?;
        }

        let manager = QueueManager::new(&cfg)?;
        let listener = TcpListener::bind(cfg.bind_addr).await?;
        let addr = listener.local_addr()?;

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let state = Arc::new(AppState {
            manager: Arc::clone(&manager),
            token: token.clone(),
            shutdown_rx: shutdown_rx.clone(),
        });

        let router = build_router(state, cfg.enable_webui);
        let mut shutdown_wait = shutdown_rx;
        let handle = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    if *shutdown_wait.borrow() {
                        return;
                    }
                    while shutdown_wait.changed().await.is_ok() {
                        if *shutdown_wait.borrow() {
                            break;
                        }
                    }
                })
                .await
                .map_err(|e| CoreError::Http(format!("daemon HTTP server error: {e}")))
        });

        Ok(Self {
            addr,
            token,
            manager,
            webui_enabled: cfg.enable_webui,
            shutdown_tx,
            handle,
        })
    }

    /// Gracefully stops active transfers, closes the HTTP server, and waits for exit.
    pub async fn shutdown(self) -> Result<(), CoreError> {
        let _ = self.shutdown_tx.send(true);
        self.manager.shutdown().await;
        self.handle
            .await
            .map_err(|e| CoreError::Http(format!("daemon server task join failed: {e}")))?
    }
}

fn build_router(state: Arc<AppState>, enable_webui: bool) -> Router {
    let api_router = Router::new()
        // v1 API (fully backward compatible)
        .route("/v1/health", get(handle_health))
        .route(
            "/v1/transfers",
            get(handle_list_transfers).post(handle_add_transfer),
        )
        .route(
            "/v1/transfers/{id}",
            get(handle_get_transfer).delete(handle_delete_transfer),
        )
        .route("/v1/transfers/{id}/pause", post(handle_pause_transfer))
        .route("/v1/transfers/{id}/resume", post(handle_resume_transfer))
        .route("/v1/transfers/{id}/refresh", post(handle_refresh_auth))
        .route("/v1/events", get(handle_events_ws))
        // v2 API (live config, bulk controls, batch/metalink, remote ZIP, smart rules, schedules, stats)
        .route(
            "/v2/config",
            get(handle_get_config).patch(handle_patch_config),
        )
        .route("/v2/stats", get(handle_get_stats))
        .route("/v2/transfers/{id}", patch(handle_patch_transfer))
        .route("/v2/transfers/pause-all", post(handle_pause_all))
        .route("/v2/transfers/resume-all", post(handle_resume_all))
        .route("/v2/batch", post(handle_batch_enqueue))
        .route("/v2/metalink", post(handle_import_metalink))
        .route("/v2/remote-zip/inspect", post(handle_remote_zip_inspect))
        .route("/v2/remote-zip/extract", post(handle_remote_zip_extract))
        .route("/v2/rules", get(handle_list_rules).post(handle_create_rule))
        .route("/v2/rules/{id}", delete(handle_delete_rule))
        .route(
            "/v2/schedules",
            get(handle_list_schedules).post(handle_create_schedule),
        )
        .route("/v2/schedules/{id}", delete(handle_delete_schedule))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            require_bearer_auth,
        ))
        .with_state(state);

    if enable_webui {
        webui_router().merge(api_router)
    } else {
        api_router
    }
}

async fn require_bearer_auth(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Response {
    // CSWSH defense-in-depth: if a browser sends an `Origin` header on WebSocket upgrade,
    // verify it matches the requested `Host` (same-origin / loopback).
    if req.uri().path() == "/v1/events"
        && let Some(origin) = req
            .headers()
            .get(header::ORIGIN)
            .and_then(|v| v.to_str().ok())
    {
        let host = req
            .headers()
            .get(header::HOST)
            .and_then(|v| v.to_str().ok());
        if !is_allowed_ws_origin(origin, host) {
            return (
                StatusCode::FORBIDDEN,
                Json(ErrorResponse {
                    error: "forbidden: cross-origin WebSocket upgrade rejected".to_owned(),
                }),
            )
                .into_response();
        }
    }

    let header_token = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| raw.strip_prefix("Bearer ").map(str::trim));

    let query_token = if req.uri().path() == "/v1/events" {
        req.uri().query().and_then(extract_token_from_query)
    } else {
        None
    };

    let provided = header_token.map(str::to_owned).or(query_token);
    let authorized = provided
        .as_deref()
        .is_some_and(|candidate| constant_time_eq(candidate.as_bytes(), state.token.as_bytes()));

    if !authorized {
        return (
            StatusCode::UNAUTHORIZED,
            Json(ErrorResponse {
                error: "unauthorized: missing or invalid Bearer token".to_owned(),
            }),
        )
            .into_response();
    }

    next.run(req).await
}

fn is_allowed_ws_origin(origin: &str, host_hdr: Option<&str>) -> bool {
    let Ok(parsed) = url::Url::parse(origin) else {
        return false;
    };
    if !matches!(parsed.scheme(), "http" | "https") {
        return false;
    }
    let Some(origin_host) = parsed.host_str() else {
        return false;
    };
    let origin_authority = match parsed.port() {
        Some(p) => format!("{origin_host}:{p}"),
        None => origin_host.to_owned(),
    };
    if let Some(host) = host_hdr
        && origin_authority.eq_ignore_ascii_case(host.trim())
    {
        return true;
    }
    matches!(origin_host, "127.0.0.1" | "localhost" | "[::1]" | "::1")
}

fn extract_token_from_query(query: &str) -> Option<String> {
    url::form_urlencoded::parse(query.as_bytes())
        .find(|(k, v)| k == "token" && !v.is_empty())
        .map(|(_, v)| v.into_owned())
}

async fn handle_health(State(state): State<Arc<AppState>>) -> Result<Json<DaemonStatus>, ApiError> {
    Ok(Json(state.manager.status()?))
}

async fn handle_list_transfers(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<TransferSummary>>, ApiError> {
    Ok(Json(state.manager.list_transfers()?))
}

async fn handle_add_transfer(
    State(state): State<Arc<AppState>>,
    Json(req): Json<AddTransferRequest>,
) -> Result<(StatusCode, Json<AddTransferResponse>), ApiError> {
    let id = state.manager.enqueue(req)?;
    Ok((StatusCode::CREATED, Json(AddTransferResponse { id })))
}

async fn handle_get_transfer(
    State(state): State<Arc<AppState>>,
    AxumPath(id): AxumPath<u64>,
) -> Result<Json<TransferSummary>, ApiError> {
    Ok(Json(state.manager.get_transfer(TransferId(id))?))
}

async fn handle_patch_transfer(
    State(state): State<Arc<AppState>>,
    AxumPath(id): AxumPath<u64>,
    Json(req): Json<UpdateTransferRequest>,
) -> Result<Json<TransferSummary>, ApiError> {
    Ok(Json(state.manager.update_transfer(TransferId(id), req)?))
}

async fn handle_pause_transfer(
    State(state): State<Arc<AppState>>,
    AxumPath(id): AxumPath<u64>,
) -> Result<Json<ActionResponse>, ApiError> {
    state.manager.pause(TransferId(id))?;
    Ok(Json(ActionResponse {
        ok: true,
        message: format!("pause requested for transfer {id}"),
    }))
}

async fn handle_pause_all(
    State(state): State<Arc<AppState>>,
) -> Result<Json<ActionResponse>, ApiError> {
    let count = state.manager.pause_all()?;
    Ok(Json(ActionResponse {
        ok: true,
        message: format!("paused {count} transfer(s)"),
    }))
}

async fn handle_resume_all(
    State(state): State<Arc<AppState>>,
) -> Result<Json<ActionResponse>, ApiError> {
    let count = state.manager.resume_all()?;
    Ok(Json(ActionResponse {
        ok: true,
        message: format!("resumed {count} transfer(s)"),
    }))
}

async fn handle_resume_transfer(
    State(state): State<Arc<AppState>>,
    AxumPath(id): AxumPath<u64>,
    body: Option<Json<ResumeTransferRequest>>,
) -> Result<Json<ActionResponse>, ApiError> {
    let headers = body.map(|b| b.0.headers).unwrap_or_default();
    state.manager.resume(TransferId(id), headers)?;
    Ok(Json(ActionResponse {
        ok: true,
        message: format!("resumed transfer {id}"),
    }))
}

async fn handle_refresh_auth(
    State(state): State<Arc<AppState>>,
    AxumPath(id): AxumPath<u64>,
    Json(mut req): Json<AuthRefreshRequest>,
) -> Result<Json<ActionResponse>, ApiError> {
    req.id = TransferId(id);
    state.manager.refresh_auth(req)?;
    Ok(Json(ActionResponse {
        ok: true,
        message: format!("refreshed auth and resumed transfer {id}"),
    }))
}

async fn handle_delete_transfer(
    State(state): State<Arc<AppState>>,
    AxumPath(id): AxumPath<u64>,
) -> Result<Json<ActionResponse>, ApiError> {
    state.manager.remove(TransferId(id))?;
    Ok(Json(ActionResponse {
        ok: true,
        message: format!("removed transfer {id}"),
    }))
}

async fn handle_get_config(
    State(state): State<Arc<AppState>>,
) -> Result<Json<DaemonRuntimeConfig>, ApiError> {
    Ok(Json(state.manager.runtime_config()?))
}

async fn handle_patch_config(
    State(state): State<Arc<AppState>>,
    Json(req): Json<UpdateDaemonConfigRequest>,
) -> Result<Json<DaemonRuntimeConfig>, ApiError> {
    Ok(Json(state.manager.update_config(req)?))
}

async fn handle_get_stats(
    State(state): State<Arc<AppState>>,
) -> Result<Json<DaemonStatsResponse>, ApiError> {
    Ok(Json(state.manager.stats()?))
}

async fn handle_batch_enqueue(
    State(state): State<Arc<AppState>>,
    Json(req): Json<BatchEnqueueRequest>,
) -> Result<(StatusCode, Json<BatchEnqueueResponse>), ApiError> {
    let res = state.manager.enqueue_batch(req)?;
    Ok((StatusCode::CREATED, Json(res)))
}

async fn handle_import_metalink(
    State(state): State<Arc<AppState>>,
    Json(req): Json<MetalinkImportRequest>,
) -> Result<(StatusCode, Json<MetalinkImportResponse>), ApiError> {
    let res = state.manager.import_metalink(req).await?;
    Ok((StatusCode::CREATED, Json(res)))
}

async fn handle_remote_zip_inspect(
    State(state): State<Arc<AppState>>,
    Json(req): Json<RemoteZipInspectRequest>,
) -> Result<Json<RemoteZipInspectResponse>, ApiError> {
    Ok(Json(state.manager.inspect_remote_zip(req).await?))
}

async fn handle_remote_zip_extract(
    State(state): State<Arc<AppState>>,
    Json(req): Json<RemoteZipExtractRequest>,
) -> Result<Json<RemoteZipExtractResponse>, ApiError> {
    Ok(Json(state.manager.extract_remote_zip(req).await?))
}

async fn handle_list_rules(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<RoutingRule>>, ApiError> {
    Ok(Json(state.manager.list_rules()?))
}

async fn handle_create_rule(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CreateRoutingRuleRequest>,
) -> Result<(StatusCode, Json<RoutingRule>), ApiError> {
    let rule = state.manager.create_rule(req)?;
    Ok((StatusCode::CREATED, Json(rule)))
}

async fn handle_delete_rule(
    State(state): State<Arc<AppState>>,
    AxumPath(id): AxumPath<u64>,
) -> Result<Json<ActionResponse>, ApiError> {
    state.manager.delete_rule(id)?;
    Ok(Json(ActionResponse {
        ok: true,
        message: format!("deleted routing rule {id}"),
    }))
}

async fn handle_list_schedules(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<BandwidthScheduleEntry>>, ApiError> {
    Ok(Json(state.manager.list_schedules()?))
}

async fn handle_create_schedule(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CreateScheduleRequest>,
) -> Result<(StatusCode, Json<BandwidthScheduleEntry>), ApiError> {
    let entry = state.manager.create_schedule(req)?;
    Ok((StatusCode::CREATED, Json(entry)))
}

async fn handle_delete_schedule(
    State(state): State<Arc<AppState>>,
    AxumPath(id): AxumPath<u64>,
) -> Result<Json<ActionResponse>, ApiError> {
    state.manager.delete_schedule(id)?;
    Ok(Json(ActionResponse {
        ok: true,
        message: format!("deleted bandwidth schedule {id}"),
    }))
}

async fn handle_events_ws(
    State(state): State<Arc<AppState>>,
    Query(_params): Query<HashMap<String, String>>,
    ws: WebSocketUpgrade,
) -> Response {
    ws.on_upgrade(move |socket| serve_ws_client(socket, state))
}

async fn serve_ws_client(socket: WebSocket, state: Arc<AppState>) {
    let (mut sender, mut receiver) = socket.split();

    if let Ok(transfers) = state.manager.list_transfers() {
        let snap = DaemonEvent::Snapshot { transfers };
        if let Ok(json) = serde_json::to_string(&snap)
            && sender.send(Message::Text(json.into())).await.is_err()
        {
            return;
        }
    }

    let mut events_rx = state.manager.subscribe();
    let mut shutdown_rx = state.shutdown_rx.clone();

    loop {
        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    let _ = sender.send(Message::Close(None)).await;
                    break;
                }
            }
            incoming = receiver.next() => {
                match incoming {
                    Some(Ok(Message::Ping(payload))) => {
                        if sender.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                    Some(Ok(_)) => {}
                }
            }
            evt = events_rx.recv() => {
                match evt {
                    Ok(event) => {
                        if let Ok(json) = serde_json::to_string(&event)
                            && sender.send(Message::Text(json.into())).await.is_err()
                        {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
}

struct ApiError(CoreError);

impl From<CoreError> for ApiError {
    fn from(value: CoreError) -> Self {
        Self(value)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match &self.0 {
            CoreError::InvalidRange { .. }
            | CoreError::UnsafeFilename(_)
            | CoreError::PathTraversal(_)
            | CoreError::InvalidUrl(_)
            | CoreError::InvalidChecksum(_)
            | CoreError::Delta(_)
            | CoreError::Metalink(_)
            | CoreError::InvalidStateTransition { .. } => StatusCode::BAD_REQUEST,
            CoreError::Database(msg) if msg.contains("not found") => StatusCode::NOT_FOUND,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (
            status,
            Json(ErrorResponse {
                error: self.0.to_string(),
            }),
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn generates_64_char_hex_token_and_writes_file() {
        let t1 = generate_auth_token().unwrap();
        let t2 = generate_auth_token().unwrap();
        assert_eq!(t1.len(), 64);
        assert!(t1.bytes().all(|b| b.is_ascii_hexdigit()));
        assert_ne!(t1, t2);

        let dir = tempdir().unwrap();
        let tok_path = dir.path().join("auth.token");
        write_token_file(&tok_path, &t1).unwrap();
        assert_eq!(std::fs::read_to_string(&tok_path).unwrap(), t1);
    }

    #[test]
    fn validates_ws_origin_and_decodes_query_token() {
        assert!(is_allowed_ws_origin(
            "http://127.0.0.1:47219",
            Some("127.0.0.1:47219")
        ));
        assert!(is_allowed_ws_origin(
            "http://localhost:47219",
            Some("localhost:47219")
        ));
        assert!(!is_allowed_ws_origin(
            "https://evil.example.com",
            Some("127.0.0.1:47219")
        ));
        assert!(!is_allowed_ws_origin("null", Some("127.0.0.1:47219")));
        assert_eq!(
            extract_token_from_query("foo=1&token=abc%2B123"),
            Some("abc+123".to_owned())
        );
    }
}
