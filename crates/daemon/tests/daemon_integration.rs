use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use betterfdm_core::scheduler::SchedulerConfig;
use betterfdm_core::storage::{StorageConfig, hash_bytes_hex};
use betterfdm_core::{CongestionProfile, HashAlgorithm, TransferId, TransferState};
use betterfdm_daemon::{DaemonConfig, RunningDaemon};
use betterfdm_proto::{
    AddTransferRequest, AddTransferResponse, AuthRefreshRequest, DaemonEvent, ExtractionModeDto,
    TransferSummary,
};
use futures_util::StreamExt;
use reqwest::StatusCode;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{Notify, watch};
use tokio_tungstenite::tungstenite::Message;

fn deterministic_payload(len: usize, seed: u8) -> Arc<Vec<u8>> {
    let data: Vec<u8> = (0..len)
        .map(|i| {
            seed.wrapping_add((i % 251) as u8)
                .wrapping_add((i >> 8) as u8)
        })
        .collect();
    Arc::new(data)
}

#[derive(Clone)]
enum MockReply {
    Serve {
        payload: Arc<Vec<u8>>,
        etag: Option<String>,
        chunk_size: usize,
        initial_fast_bytes: usize,
        chunk_delay: Option<Duration>,
        truncate_after_bytes: Option<usize>,
        after_first_chunk: Option<Arc<Notify>>,
    },
    Status {
        code: u16,
        reason: &'static str,
        body: Vec<u8>,
    },
}

struct MockHttp {
    base_url: String,
    shutdown_tx: watch::Sender<bool>,
}

impl MockHttp {
    async fn start<F>(handler: F) -> Self
    where
        F: Fn(&str, &str) -> MockReply + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let handler = Arc::new(handler);

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    accepted = listener.accept() => {
                        let Ok((mut socket, _)) = accepted else {
                            break;
                        };
                        let h = Arc::clone(&handler);
                        tokio::spawn(async move {
                            let mut buf = [0u8; 4096];
                            let Ok(n) = socket.read(&mut buf).await else {
                                return;
                            };
                            if n == 0 {
                                return;
                            }
                            let raw = String::from_utf8_lossy(&buf[..n]);
                            let mut lines = raw.lines();
                            let req_line = lines.next().unwrap_or("");
                            let mut parts = req_line.split_whitespace();
                            let method = parts.next().unwrap_or("GET");
                            let path = parts.next().unwrap_or("/");
                            let range_hdr = lines.find_map(|line| {
                                let (k, v) = line.split_once(':')?;
                                if k.trim().eq_ignore_ascii_case("range") {
                                    Some(v.trim().to_owned())
                                } else {
                                    None
                                }
                            });

                            match h(method, path) {
                                MockReply::Status { code, reason, body } => {
                                    let head = format!(
                                        "HTTP/1.1 {code} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                        body.len()
                                    );
                                    let _ = socket.write_all(head.as_bytes()).await;
                                    let _ = socket.write_all(&body).await;
                                }
                                MockReply::Serve {
                                    payload,
                                    etag,
                                    chunk_size,
                                    initial_fast_bytes,
                                    chunk_delay,
                                    truncate_after_bytes,
                                    after_first_chunk,
                                } => {
                                    let total = payload.len();
                                    let (status_line, start, end_incl) = if let Some(spec) =
                                        range_hdr.as_deref().and_then(|r| r.strip_prefix("bytes="))
                                    {
                                        let (s_str, e_str) = spec.split_once('-').unwrap_or(("0", ""));
                                        let s = s_str.parse::<usize>().unwrap_or(0).min(total.saturating_sub(1));
                                        let e = if e_str.is_empty() {
                                            total.saturating_sub(1)
                                        } else {
                                            e_str.parse::<usize>().unwrap_or(total - 1).min(total - 1)
                                        };
                                        ("HTTP/1.1 206 Partial Content", s, e)
                                    } else {
                                        ("HTTP/1.1 200 OK", 0, total.saturating_sub(1))
                                    };

                                    let body_len = if total == 0 { 0 } else { end_incl - start + 1 };
                                    let cr = if status_line.contains("206") {
                                        format!("Content-Range: bytes {start}-{end_incl}/{total}\r\n")
                                    } else {
                                        String::new()
                                    };
                                    let etag_hdr = etag.map_or(String::new(), |e| format!("ETag: {e}\r\n"));
                                    let head = format!(
                                        "{status_line}\r\nAccept-Ranges: bytes\r\nContent-Length: {body_len}\r\n{cr}{etag_hdr}Connection: close\r\n\r\n"
                                    );
                                    if socket.write_all(head.as_bytes()).await.is_err() {
                                        return;
                                    }
                                    if method == "HEAD" || body_len == 0 {
                                        return;
                                    }

                                    let mut cursor = start;
                                    let mut sent = 0usize;
                                    let limit = end_incl + 1;
                                    let step = chunk_size.max(1024);

                                    while cursor < limit {
                                        if let Some(trunc) = truncate_after_bytes
                                            && sent >= trunc
                                        {
                                            break;
                                        }
                                        let next = (cursor + step).min(limit);
                                        if socket.write_all(&payload[cursor..next]).await.is_err() {
                                            return;
                                        }
                                        sent += next - cursor;
                                        cursor = next;
                                        if let Some(ref notify) = after_first_chunk
                                            && sent >= initial_fast_bytes
                                        {
                                            notify.notify_waiters();
                                        }
                                        if sent > initial_fast_bytes
                                            && let Some(delay) = chunk_delay
                                            && cursor < limit
                                        {
                                            tokio::time::sleep(delay).await;
                                        }
                                    }
                                }
                            }
                        });
                    }
                }
            }
        });

        Self {
            base_url: format!("http://{addr}"),
            shutdown_tx,
        }
    }
}

impl Drop for MockHttp {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

async fn start_test_daemon(dir: &std::path::Path) -> RunningDaemon {
    let cfg = DaemonConfig {
        bind_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        db_path: dir.join("daemon_state.db"),
        default_output_dir: dir.join("downloads"),
        token: String::new(),
        token_path: Some(dir.join("auth.token")),
        max_concurrent_transfers: 2,
        default_profile: CongestionProfile::Balanced,
        global_max_rate_bps: None,
        auto_resume_recovered: false,
        enable_webui: true,
        scheduler_cfg: SchedulerConfig {
            initial_connections: 2,
            max_connections: 4,
            min_split_size: 16 * 1024,
            min_steal_eta_ms: 80,
        },
        storage_cfg: StorageConfig {
            buffer_pool_bytes: 512 * 1024,
            write_chunk_bytes: 16 * 1024,
            preallocate: true,
        },
    };
    RunningDaemon::start(cfg).await.unwrap()
}

fn authed_client(token: &str) -> reqwest::Client {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        reqwest::header::AUTHORIZATION,
        format!("Bearer {token}").parse().unwrap(),
    );
    reqwest::Client::builder()
        .default_headers(headers)
        .build()
        .unwrap()
}

async fn post_json<T: serde::Serialize>(
    client: &reqwest::Client,
    url: String,
    payload: &T,
) -> reqwest::Response {
    client
        .post(url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(serde_json::to_vec(payload).unwrap())
        .send()
        .await
        .unwrap()
}

async fn read_json<T: serde::de::DeserializeOwned>(resp: reqwest::Response) -> T {
    let bytes = resp.bytes().await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

async fn wait_for_state(
    client: &reqwest::Client,
    base_url: &str,
    id: TransferId,
    target: TransferState,
) -> TransferSummary {
    for _ in 0..100 {
        let resp = client
            .get(format!("{base_url}/v1/transfers/{}", id.0))
            .send()
            .await
            .unwrap();
        if resp.status().is_success() {
            let summary: TransferSummary = read_json(resp).await;
            if summary.state == target {
                return summary;
            }
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    panic!("timed out waiting for transfer #{id} to reach state {target}");
}

#[tokio::test]
async fn daemon_rejects_missing_or_invalid_bearer_token() {
    let dir = tempdir().unwrap();
    let daemon = start_test_daemon(dir.path()).await;
    let base = format!("http://{}", daemon.addr);
    let client = reqwest::Client::new();

    let unauth = client
        .get(format!("{base}/v1/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    let wrong = client
        .get(format!("{base}/v1/transfers"))
        .header("Authorization", "Bearer wrong-token")
        .send()
        .await
        .unwrap();
    assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);

    let ok = client
        .get(format!("{base}/v1/health"))
        .header("Authorization", format!("Bearer {}", daemon.token))
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);

    daemon.shutdown().await.unwrap();
}

#[tokio::test]
async fn daemon_enqueue_streams_ws_events_and_completes_byte_identical() {
    let payload = deterministic_payload(192 * 1024, 13);
    let expected_b3 = hash_bytes_hex(HashAlgorithm::Blake3, &payload);
    let payload_srv = Arc::clone(&payload);

    let mock = MockHttp::start(move |_, _| MockReply::Serve {
        payload: Arc::clone(&payload_srv),
        etag: Some("\"daemon-ws\"".to_owned()),
        chunk_size: 16 * 1024,
        initial_fast_bytes: 192 * 1024,
        chunk_delay: None,
        truncate_after_bytes: None,
        after_first_chunk: None,
    })
    .await;

    let dir = tempdir().unwrap();
    let daemon = start_test_daemon(dir.path()).await;
    let base = format!("http://{}", daemon.addr);
    let client = authed_client(&daemon.token);

    let ws_url = format!("ws://{}/v1/events?token={}", daemon.addr, daemon.token);
    let (mut ws, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();

    // First WS frame must be the initial Snapshot.
    let first_msg = tokio::time::timeout(Duration::from_secs(3), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Message::Text(snap_txt) = first_msg else {
        panic!("expected text snapshot frame");
    };
    assert!(matches!(
        serde_json::from_str::<DaemonEvent>(snap_txt.as_ref()).unwrap(),
        DaemonEvent::Snapshot { .. }
    ));

    let add_req = AddTransferRequest {
        primary_url: format!("{}/release.bin", mock.base_url),
        mirrors: Vec::new(),
        headers: Vec::new(),
        output_dir: None,
        output_filename: Some("release.bin".to_owned()),
        congestion_profile: CongestionProfile::Balanced,
        max_rate_bps: None,
        expected_hash: Some((HashAlgorithm::Blake3, expected_b3)),
        extraction_mode: ExtractionModeDto::None,
        priority: None,
        delta_seed_path: None,
        delta_manifest: None,
        apply_rules: Some(true),
    };
    let add_resp = post_json(&client, format!("{base}/v1/transfers"), &add_req).await;
    assert_eq!(add_resp.status(), StatusCode::CREATED);
    let id = read_json::<AddTransferResponse>(add_resp).await.id;

    let mut saw_completed = false;
    for _ in 0..64 {
        let msg = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Message::Text(txt) = msg
            && let Ok(DaemonEvent::StateChanged {
                id: evt_id,
                state: TransferState::Completed,
                ..
            }) = serde_json::from_str::<DaemonEvent>(txt.as_ref())
            && evt_id == id
        {
            saw_completed = true;
            break;
        }
    }
    assert!(saw_completed, "expected Completed WebSocket event");

    let out_file = dir.path().join("downloads").join("release.bin");
    assert_eq!(std::fs::read(&out_file).unwrap(), *payload);

    drop(ws);
    daemon.shutdown().await.unwrap();
}

#[tokio::test]
async fn daemon_pause_and_resume_via_http_api() {
    let payload = deterministic_payload(256 * 1024, 71);
    let notify = Arc::new(Notify::new());
    let notify_srv = Arc::clone(&notify);
    let phase = Arc::new(AtomicUsize::new(0));
    let phase_srv = Arc::clone(&phase);
    let payload_srv = Arc::clone(&payload);

    let mock = MockHttp::start(move |method, _| {
        let slow = phase_srv.load(Ordering::Relaxed) == 0 && method == "GET";
        MockReply::Serve {
            payload: Arc::clone(&payload_srv),
            etag: Some("\"daemon-pause\"".to_owned()),
            chunk_size: 16 * 1024,
            initial_fast_bytes: 64 * 1024,
            chunk_delay: if slow {
                Some(Duration::from_millis(80))
            } else {
                None
            },
            truncate_after_bytes: None,
            after_first_chunk: if slow {
                Some(Arc::clone(&notify_srv))
            } else {
                None
            },
        }
    })
    .await;

    let dir = tempdir().unwrap();
    let daemon = start_test_daemon(dir.path()).await;
    let base = format!("http://{}", daemon.addr);
    let client = authed_client(&daemon.token);

    let notified = notify.notified();
    let add_req = AddTransferRequest {
        primary_url: format!("{}/pausable.bin", mock.base_url),
        mirrors: Vec::new(),
        headers: Vec::new(),
        output_dir: None,
        output_filename: Some("pausable.bin".to_owned()),
        congestion_profile: CongestionProfile::Balanced,
        max_rate_bps: None,
        expected_hash: None,
        extraction_mode: ExtractionModeDto::None,
        priority: None,
        delta_seed_path: None,
        delta_manifest: None,
        apply_rules: Some(true),
    };
    let add_resp = post_json(&client, format!("{base}/v1/transfers"), &add_req).await;
    assert_eq!(add_resp.status(), StatusCode::CREATED);
    let id = read_json::<AddTransferResponse>(add_resp).await.id;

    notified.await;
    tokio::time::sleep(Duration::from_millis(30)).await;

    let pause_resp = client
        .post(format!("{base}/v1/transfers/{}/pause", id.0))
        .send()
        .await
        .unwrap();
    assert_eq!(pause_resp.status(), StatusCode::OK);
    let paused = wait_for_state(&client, &base, id, TransferState::Paused).await;
    assert!(paused.bytes_downloaded >= 64 * 1024);

    phase.store(1, Ordering::Relaxed);
    let resume_resp = client
        .post(format!("{base}/v1/transfers/{}/resume", id.0))
        .send()
        .await
        .unwrap();
    assert_eq!(resume_resp.status(), StatusCode::OK);

    let done = wait_for_state(&client, &base, id, TransferState::Completed).await;
    assert_eq!(done.bytes_downloaded, payload.len() as u64);
    assert_eq!(
        std::fs::read(dir.path().join("downloads").join("pausable.bin")).unwrap(),
        *payload
    );

    daemon.shutdown().await.unwrap();
}

#[tokio::test]
async fn daemon_needs_auth_refresh_and_recovery_via_http_api() {
    let payload = deterministic_payload(128 * 1024, 55);
    let expired_calls = Arc::new(AtomicUsize::new(0));
    let payload_exp = Arc::clone(&payload);
    let payload_valid = Arc::clone(&payload);

    let mock = MockHttp::start(move |method, path| match path {
        "/expired" => {
            if method == "HEAD" {
                MockReply::Serve {
                    payload: Arc::clone(&payload_exp),
                    etag: None,
                    chunk_size: 8192,
                    initial_fast_bytes: 0,
                    chunk_delay: None,
                    truncate_after_bytes: None,
                    after_first_chunk: None,
                }
            } else if expired_calls.fetch_add(1, Ordering::Relaxed) == 0 {
                MockReply::Serve {
                    payload: Arc::clone(&payload_exp),
                    etag: None,
                    chunk_size: 8192,
                    initial_fast_bytes: 32 * 1024,
                    chunk_delay: None,
                    truncate_after_bytes: Some(32 * 1024),
                    after_first_chunk: None,
                }
            } else {
                MockReply::Status {
                    code: 403,
                    reason: "Forbidden",
                    body: b"expired".to_vec(),
                }
            }
        }
        "/fresh" => MockReply::Serve {
            payload: Arc::clone(&payload_valid),
            etag: None,
            chunk_size: 16 * 1024,
            initial_fast_bytes: 128 * 1024,
            chunk_delay: None,
            truncate_after_bytes: None,
            after_first_chunk: None,
        },
        _ => MockReply::Status {
            code: 404,
            reason: "Not Found",
            body: Vec::new(),
        },
    })
    .await;

    let dir = tempdir().unwrap();
    let cfg = DaemonConfig {
        bind_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        db_path: dir.path().join("auth_daemon.db"),
        default_output_dir: dir.path().join("downloads"),
        token: String::new(),
        token_path: Some(dir.path().join("auth.token")),
        max_concurrent_transfers: 1,
        default_profile: CongestionProfile::Balanced,
        global_max_rate_bps: None,
        auto_resume_recovered: false,
        enable_webui: true,
        scheduler_cfg: SchedulerConfig {
            initial_connections: 1,
            max_connections: 1,
            min_split_size: 16 * 1024,
            min_steal_eta_ms: 500,
        },
        storage_cfg: StorageConfig {
            buffer_pool_bytes: 256 * 1024,
            write_chunk_bytes: 8 * 1024,
            preallocate: true,
        },
    };
    let daemon = RunningDaemon::start(cfg).await.unwrap();
    let base = format!("http://{}", daemon.addr);
    let client = authed_client(&daemon.token);

    let add_req = AddTransferRequest {
        primary_url: format!("{}/expired", mock.base_url),
        mirrors: Vec::new(),
        headers: Vec::new(),
        output_dir: None,
        output_filename: Some("secret_model.bin".to_owned()),
        congestion_profile: CongestionProfile::Balanced,
        max_rate_bps: None,
        expected_hash: None,
        extraction_mode: ExtractionModeDto::None,
        priority: None,
        delta_seed_path: None,
        delta_manifest: None,
        apply_rules: Some(true),
    };
    let add_resp = post_json(&client, format!("{base}/v1/transfers"), &add_req).await;
    assert_eq!(add_resp.status(), StatusCode::CREATED);
    let id = read_json::<AddTransferResponse>(add_resp).await.id;

    let waiting = wait_for_state(&client, &base, id, TransferState::NeedsAuthRefresh).await;
    assert_eq!(waiting.bytes_downloaded, 32 * 1024);

    let refresh_resp = post_json(
        &client,
        format!("{base}/v1/transfers/{}/refresh", id.0),
        &AuthRefreshRequest {
            id,
            updated_url: Some(format!("{}/fresh", mock.base_url)),
            updated_headers: Vec::new(),
        },
    )
    .await;
    assert_eq!(refresh_resp.status(), StatusCode::OK);

    let done = wait_for_state(&client, &base, id, TransferState::Completed).await;
    assert_eq!(done.bytes_downloaded, payload.len() as u64);
    assert_eq!(
        std::fs::read(dir.path().join("downloads").join("secret_model.bin")).unwrap(),
        *payload
    );

    daemon.shutdown().await.unwrap();
}

#[tokio::test]
async fn daemon_v2_webui_rules_config_schedules_metalink_zip_and_delta_sync() {
    use betterfdm_core::delta::{DeltaManifest, FastCdcConfig};
    use betterfdm_core::pipeline::build_zip_archive;
    use betterfdm_proto::{
        CreateRoutingRuleRequest, CreateScheduleRequest, DaemonRuntimeConfig, DaemonStatsResponse,
        MetalinkImportRequest, MetalinkImportResponse, RemoteZipExtractRequest,
        RemoteZipExtractResponse, RemoteZipInspectRequest, RemoteZipInspectResponse,
        UpdateDaemonConfigRequest,
    };

    // Build v1 seed and v2 updated payload (insert 97 bytes at offset 4096 -> FastCDC resyncs!)
    let seed_bytes = deterministic_payload(96 * 1024, 17);
    let mut updated_vec = Vec::with_capacity(seed_bytes.len() + 97);
    updated_vec.extend_from_slice(&seed_bytes[..4096]);
    updated_vec.extend_from_slice(&[0x5Au8; 97]);
    updated_vec.extend_from_slice(&seed_bytes[4096..]);
    let updated_bytes = Arc::new(updated_vec);

    let manifest = DeltaManifest::from_reader(
        "patched.bin",
        updated_bytes.as_slice(),
        FastCdcConfig::new(512, 2048, 8192).unwrap(),
    )
    .unwrap();
    let manifest_bytes = Arc::new(manifest.to_json_pretty().unwrap().into_bytes());

    let iso_bytes = deterministic_payload(48 * 1024, 33);
    let iso_b3 = hash_bytes_hex(HashAlgorithm::Blake3, &iso_bytes);
    let zip_bytes = Arc::new(build_zip_archive(&[
        ("large.bin", &vec![0xCCu8; 90 * 1024], false),
        ("cfg/settings.toml", b"profile = \"realtime\"\n", true),
    ]));

    let upd_srv = Arc::clone(&updated_bytes);
    let man_srv = Arc::clone(&manifest_bytes);
    let iso_srv = Arc::clone(&iso_bytes);
    let zip_srv = Arc::clone(&zip_bytes);

    let mock = MockHttp::start(move |_method, path| {
        let payload = if path.ends_with(".bfdm-delta.json") {
            Arc::clone(&man_srv)
        } else if path.contains("patched.bin") {
            Arc::clone(&upd_srv)
        } else if path.ends_with(".zip") {
            Arc::clone(&zip_srv)
        } else {
            Arc::clone(&iso_srv)
        };
        MockReply::Serve {
            payload,
            etag: Some("\"v2-test\"".to_owned()),
            chunk_size: 16 * 1024,
            initial_fast_bytes: 512 * 1024,
            chunk_delay: None,
            truncate_after_bytes: None,
            after_first_chunk: None,
        }
    })
    .await;

    let dir = tempdir().unwrap();
    let seed_file = dir.path().join("seed_v1.bin");
    std::fs::write(&seed_file, seed_bytes.as_slice()).unwrap();

    let daemon = start_test_daemon(dir.path()).await;
    let base = format!("http://{}", daemon.addr);
    let client = authed_client(&daemon.token);
    let anon = reqwest::Client::new();

    // 1. Embedded WebUI serves HTML/CSS/JS with strict CSP & clickjacking protection, while API requires auth.
    let ui_resp = anon.get(format!("{base}/")).send().await.unwrap();
    assert_eq!(ui_resp.status(), StatusCode::OK);
    let csp = ui_resp
        .headers()
        .get("content-security-policy")
        .unwrap()
        .to_str()
        .unwrap();
    assert!(csp.contains("default-src 'self'"));
    assert_eq!(
        ui_resp
            .headers()
            .get("x-frame-options")
            .unwrap()
            .to_str()
            .unwrap(),
        "DENY"
    );
    let html = ui_resp.text().await.unwrap();
    assert!(html.contains("BetterFDM v2"));
    assert_eq!(
        anon.get(format!("{base}/v2/config"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    // 2. Live Config Update (`PATCH /v2/config`) + Bandwidth Schedule CRUD
    let patch_body = serde_json::to_vec(&UpdateDaemonConfigRequest {
        default_profile: Some(CongestionProfile::Realtime),
        global_max_rate_bps: Some(50 * 1024 * 1024),
        clear_global_max_rate: false,
        max_concurrent_transfers: Some(3),
    })
    .unwrap();
    let cfg_resp = client
        .patch(format!("{base}/v2/config"))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(patch_body)
        .send()
        .await
        .unwrap();
    assert_eq!(cfg_resp.status(), StatusCode::OK);
    let updated_cfg: DaemonRuntimeConfig = read_json(cfg_resp).await;
    assert_eq!(updated_cfg.default_profile, CongestionProfile::Realtime);
    assert_eq!(updated_cfg.global_max_rate_bps, Some(50 * 1024 * 1024));
    assert_eq!(updated_cfg.max_concurrent_transfers, 3);

    let sched_resp = post_json(
        &client,
        format!("{base}/v2/schedules"),
        &CreateScheduleRequest {
            name: "Night Boost".to_owned(),
            enabled: true,
            days_mask: 0x7F,
            start_minute: 23 * 60,
            end_minute: 7 * 60,
            congestion_profile: CongestionProfile::FullThrottle,
            global_max_rate_bps: None,
        },
    )
    .await;
    assert_eq!(sched_resp.status(), StatusCode::CREATED);

    // 3. Smart Routing Rule -> auto-routes `*.iso` into `ISOs/` subfolder + Metalink v4 import
    let rule_resp = post_json(
        &client,
        format!("{base}/v2/rules"),
        &CreateRoutingRuleRequest {
            name: "Route ISOs".to_owned(),
            enabled: true,
            priority: 10,
            host_pattern: None,
            filename_pattern: Some("*.iso".to_owned()),
            url_pattern: None,
            target_subfolder: Some("ISOs".to_owned()),
            congestion_profile: None,
            max_rate_bps: None,
            queue_priority: Some(25),
            extraction_mode: None,
        },
    )
    .await;
    assert_eq!(rule_resp.status(), StatusCode::CREATED);

    let meta4_xml = format!(
        r#"<metalink xmlns="urn:ietf:params:xml:ns:metalink">
            <file name="distro.iso">
                <hash type="blake3">{iso_b3}</hash>
                <url priority="1">{}/distro.iso</url>
            </file>
        </metalink>"#,
        mock.base_url
    );
    let ml_resp = post_json(
        &client,
        format!("{base}/v2/metalink"),
        &MetalinkImportRequest {
            url: None,
            xml: Some(meta4_xml),
            headers: Vec::new(),
            output_dir: None,
            congestion_profile: CongestionProfile::Balanced,
            max_rate_bps: None,
        },
    )
    .await;
    assert_eq!(ml_resp.status(), StatusCode::CREATED);
    let ml_body: MetalinkImportResponse = read_json(ml_resp).await;
    assert_eq!(ml_body.ids.len(), 1);
    let iso_id = ml_body.ids[0];
    let iso_done = wait_for_state(&client, &base, iso_id, TransferState::Completed).await;
    assert_eq!(iso_done.priority, 25);
    assert_eq!(
        std::fs::read(dir.path().join("downloads").join("ISOs").join("distro.iso")).unwrap(),
        *iso_bytes
    );

    // 4. Remote ZIP inspect + selective extract via `/v2/remote-zip/*`
    let inspect_resp = post_json(
        &client,
        format!("{base}/v2/remote-zip/inspect"),
        &RemoteZipInspectRequest {
            url: format!("{}/pkg.zip", mock.base_url),
            headers: Vec::new(),
        },
    )
    .await;
    assert_eq!(inspect_resp.status(), StatusCode::OK);
    let inspected: RemoteZipInspectResponse = read_json(inspect_resp).await;
    assert_eq!(inspected.entries.len(), 2);

    let extract_resp = post_json(
        &client,
        format!("{base}/v2/remote-zip/extract"),
        &RemoteZipExtractRequest {
            url: format!("{}/pkg.zip", mock.base_url),
            headers: Vec::new(),
            output_dir: Some(
                dir.path()
                    .join("zip_extracted")
                    .to_string_lossy()
                    .into_owned(),
            ),
            pattern: None,
            entries: vec!["cfg/settings.toml".to_owned()],
        },
    )
    .await;
    assert_eq!(extract_resp.status(), StatusCode::OK);
    let extracted: RemoteZipExtractResponse = read_json(extract_resp).await;
    assert_eq!(extracted.extracted_files.len(), 1);
    assert_eq!(
        std::fs::read(
            dir.path()
                .join("zip_extracted")
                .join("cfg")
                .join("settings.toml")
        )
        .unwrap(),
        b"profile = \"realtime\"\n"
    );

    // 5. FastCDC Delta-Sync via daemon queue -> verifies saved bytes recorded in `/v2/stats`
    let delta_req = AddTransferRequest {
        primary_url: format!("{}/patched.bin", mock.base_url),
        mirrors: Vec::new(),
        headers: Vec::new(),
        output_dir: None,
        output_filename: Some("patched.bin".to_owned()),
        congestion_profile: CongestionProfile::FullThrottle,
        max_rate_bps: None,
        expected_hash: None,
        extraction_mode: ExtractionModeDto::None,
        priority: None,
        delta_seed_path: Some(seed_file.to_string_lossy().into_owned()),
        delta_manifest: Some(format!("{}/patched.bfdm-delta.json", mock.base_url)),
        apply_rules: Some(false),
    };
    let delta_resp = post_json(&client, format!("{base}/v1/transfers"), &delta_req).await;
    assert_eq!(delta_resp.status(), StatusCode::CREATED);
    let delta_id = read_json::<AddTransferResponse>(delta_resp).await.id;
    let delta_done = wait_for_state(&client, &base, delta_id, TransferState::Completed).await;
    assert!(
        delta_done.delta_saved_bytes > 70 * 1024,
        "expected >70 KiB saved via FastCDC delta-sync, got {}",
        delta_done.delta_saved_bytes
    );
    assert_eq!(
        std::fs::read(dir.path().join("downloads").join("patched.bin")).unwrap(),
        *updated_bytes
    );

    let stats_resp = client.get(format!("{base}/v2/stats")).send().await.unwrap();
    assert_eq!(stats_resp.status(), StatusCode::OK);
    let stats_body: DaemonStatsResponse = read_json(stats_resp).await;
    assert!(stats_body.stats.completed_transfers >= 2);
    assert!(stats_body.stats.total_delta_saved_bytes > 70 * 1024);
    assert!(!stats_body.recent_events.is_empty());

    daemon.shutdown().await.unwrap();
}
