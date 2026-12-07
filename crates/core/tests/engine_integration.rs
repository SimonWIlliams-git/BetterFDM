mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use betterfdm_core::CoreError;
use betterfdm_core::congestion::PacerConfig;
use betterfdm_core::engine::{DownloadRequest, TransferEngine, TransferOutcome};
use betterfdm_core::pipeline::{ExtractionMode, StreamExtractConfig, build_zip_archive};
use betterfdm_core::protocol::ProbeConfig;
use betterfdm_core::scheduler::SchedulerConfig;
use betterfdm_core::state::{PersistenceConfig, StateStore};
use betterfdm_core::storage::{ExpectedHash, StorageConfig, ZeroWasteFile, hash_bytes_hex};
use betterfdm_core::{CongestionProfile, HashAlgorithm, MirrorSpec, TransferState};
use tempfile::tempdir;
use tokio::sync::{Notify, watch};

use support::{MockAction, MockServer, RecordedRequest};

fn deterministic_payload(len: usize, seed: u8) -> Arc<Vec<u8>> {
    let data: Vec<u8> = (0..len)
        .map(|i| {
            seed.wrapping_add((i % 251) as u8)
                .wrapping_add((i >> 8) as u8)
        })
        .collect();
    Arc::new(data)
}

#[tokio::test]
async fn multi_connection_work_stealing_completes_byte_identical() {
    let payload = deterministic_payload(512 * 1024, 17);
    let slow_get_count = Arc::new(AtomicUsize::new(0));
    let payload_srv = Arc::clone(&payload);

    let server = MockServer::start(Arc::new(move |req: &RecordedRequest, _| {
        let is_probe_0 = req.range.as_deref() == Some("bytes=0-0");
        let is_first_full_get = req.method == "GET"
            && !is_probe_0
            && req
                .range
                .as_deref()
                .is_some_and(|r| r.starts_with("bytes=0-"))
            && slow_get_count.fetch_add(1, Ordering::Relaxed) == 0;

        MockAction::Serve {
            payload: Arc::clone(&payload_srv),
            accept_ranges: true,
            etag: Some("\"ws-test\"".to_owned()),
            alt_svc: None,
            content_disposition: None,
            initial_fast_bytes: 32 * 1024,
            chunk_size: 8 * 1024,
            chunk_delay: if is_first_full_get {
                Some(Duration::from_millis(45))
            } else {
                None
            },
            truncate_after_bytes: None,
            after_first_chunk: None,
        }
    }))
    .await;

    let dir = tempdir().unwrap();
    let store = StateStore::open(&PersistenceConfig {
        db_path: dir.path().join("state.db"),
        wal_mode: true,
    })
    .unwrap();

    let engine = TransferEngine::new(
        store,
        ProbeConfig::default(),
        SchedulerConfig {
            initial_connections: 2,
            max_connections: 4,
            min_split_size: 32 * 1024,
            min_steal_eta_ms: 50,
        },
        StorageConfig {
            buffer_pool_bytes: 1024 * 1024,
            write_chunk_bytes: 16 * 1024,
            preallocate: true,
        },
    )
    .unwrap();

    let (_tx, rx) = watch::channel(false);
    let outcome = engine
        .start_or_resume(
            DownloadRequest::new(
                format!("{}/archive.bin", server.base_url()),
                dir.path().to_path_buf(),
            ),
            rx,
        )
        .await
        .unwrap();

    match outcome {
        TransferOutcome::Completed {
            output_path,
            bytes_downloaded,
            stolen_chunks,
            ..
        } => {
            assert_eq!(bytes_downloaded, payload.len() as u64);
            assert!(
                stolen_chunks >= 1,
                "expected work stealing to split slow stream, got {stolen_chunks}"
            );
            assert!(!ZeroWasteFile::part_path_for(&output_path).exists());
            assert_eq!(std::fs::read(&output_path).unwrap(), *payload);
        }
        other => panic!("expected Completed, got {other:?}"),
    }
}

#[tokio::test]
async fn pause_and_sqlite_wal_resume_skips_completed_ranges() {
    let payload = deterministic_payload(256 * 1024, 42);
    let first_chunk_notify = Arc::new(Notify::new());
    let notify_srv = Arc::clone(&first_chunk_notify);
    let payload_srv = Arc::clone(&payload);
    let phase_gate = Arc::new(AtomicUsize::new(0));
    let gate_srv = Arc::clone(&phase_gate);

    let server = MockServer::start(Arc::new(move |req: &RecordedRequest, _| {
        let slow = gate_srv.load(Ordering::Relaxed) == 0 && req.method == "GET";
        MockAction::Serve {
            payload: Arc::clone(&payload_srv),
            accept_ranges: true,
            etag: Some("\"resume-v1\"".to_owned()),
            alt_svc: None,
            content_disposition: None,
            initial_fast_bytes: 64 * 1024,
            chunk_size: 16 * 1024,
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
    }))
    .await;

    let dir = tempdir().unwrap();
    let db_path = dir.path().join("resume.db");
    let store = StateStore::open(&PersistenceConfig {
        db_path: db_path.clone(),
        wal_mode: true,
    })
    .unwrap();

    let engine = TransferEngine::new(
        store,
        ProbeConfig::default(),
        SchedulerConfig {
            initial_connections: 1,
            max_connections: 1,
            min_split_size: 32 * 1024,
            min_steal_eta_ms: 500,
        },
        StorageConfig {
            buffer_pool_bytes: 512 * 1024,
            write_chunk_bytes: 16 * 1024,
            preallocate: true,
        },
    )
    .unwrap();

    let (cancel_tx, cancel_rx) = watch::channel(false);
    let notified = first_chunk_notify.notified();
    let engine_task = engine.clone();
    let out_dir = dir.path().to_path_buf();
    let url = format!("{}/big.bin", server.base_url());

    let handle = tokio::spawn(async move {
        engine_task
            .start_or_resume(DownloadRequest::new(url, out_dir), cancel_rx)
            .await
    });

    notified.await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    let _ = cancel_tx.send(true);

    let paused = handle.await.unwrap().unwrap();
    let (id, downloaded_before_pause) = match paused {
        TransferOutcome::Paused {
            id,
            bytes_downloaded,
            total_bytes,
        } => {
            assert_eq!(total_bytes, Some(payload.len() as u64));
            assert!(
                bytes_downloaded >= 64 * 1024 && bytes_downloaded < payload.len() as u64,
                "unexpected paused bytes: {bytes_downloaded}"
            );
            (id, bytes_downloaded)
        }
        other => panic!("expected Paused, got {other:?}"),
    };

    // Switch mock server to fast mode and clear request log before resuming.
    phase_gate.store(1, Ordering::Relaxed);
    server.clear_requests();

    // Reopen StateStore from SQLite WAL file to simulate fresh daemon/CLI restart.
    let reopened_store = StateStore::open(&PersistenceConfig {
        db_path,
        wal_mode: true,
    })
    .unwrap();
    let resumed_engine = TransferEngine::new(
        reopened_store,
        ProbeConfig::default(),
        SchedulerConfig {
            initial_connections: 2,
            max_connections: 2,
            min_split_size: 32 * 1024,
            min_steal_eta_ms: 200,
        },
        StorageConfig {
            buffer_pool_bytes: 512 * 1024,
            write_chunk_bytes: 16 * 1024,
            preallocate: true,
        },
    )
    .unwrap();

    let (_tx2, rx2) = watch::channel(false);
    let final_outcome = resumed_engine
        .resume_transfer(id, Vec::new(), rx2)
        .await
        .unwrap();

    match final_outcome {
        TransferOutcome::Completed {
            output_path,
            bytes_downloaded,
            ..
        } => {
            assert_eq!(bytes_downloaded, payload.len() as u64);
            assert_eq!(std::fs::read(&output_path).unwrap(), *payload);
        }
        other => panic!("expected Completed on resume, got {other:?}"),
    }

    // Verify resume did not re-download [0, downloaded_before_pause).
    let resume_gets: Vec<RecordedRequest> = server
        .requests()
        .into_iter()
        .filter(|r| r.method == "GET")
        .collect();
    assert!(!resume_gets.is_empty());
    for req in resume_gets {
        let range = req.range.expect("resume GET must use Range");
        let start_str = range
            .strip_prefix("bytes=")
            .unwrap()
            .split('-')
            .next()
            .unwrap();
        let start: u64 = start_str.parse().unwrap();
        assert!(
            start >= downloaded_before_pause,
            "resume re-requested already downloaded byte {start} < {downloaded_before_pause}"
        );
    }
}

#[tokio::test]
async fn needs_auth_refresh_validates_sample_and_resumes() {
    let payload = deterministic_payload(128 * 1024, 99);
    let wrong_payload = deterministic_payload(128 * 1024, 7);
    let expired_get_calls = Arc::new(AtomicUsize::new(0));

    let payload_exp = Arc::clone(&payload);
    let payload_ok = Arc::clone(&payload);
    let payload_bad = Arc::clone(&wrong_payload);

    let server = MockServer::start(Arc::new(move |req: &RecordedRequest, _| {
        match req.path.as_str() {
            "/expired" => {
                if req.method == "HEAD" {
                    return MockAction::Serve {
                        payload: Arc::clone(&payload_exp),
                        accept_ranges: true,
                        // Omit ETag so refresh MUST validate via 4 KiB payload sample!
                        etag: None,
                        alt_svc: None,
                        content_disposition: None,
                        initial_fast_bytes: 0,
                        chunk_size: 8192,
                        chunk_delay: None,
                        truncate_after_bytes: None,
                        after_first_chunk: None,
                    };
                }
                let call = expired_get_calls.fetch_add(1, Ordering::Relaxed);
                if call == 0 {
                    // Serve first 32 KiB then cut connection so worker saves [0, 32KiB) and retries.
                    MockAction::Serve {
                        payload: Arc::clone(&payload_exp),
                        accept_ranges: true,
                        etag: None,
                        alt_svc: None,
                        content_disposition: None,
                        initial_fast_bytes: 32 * 1024,
                        chunk_size: 8192,
                        chunk_delay: None,
                        truncate_after_bytes: Some(32 * 1024),
                        after_first_chunk: None,
                    }
                } else {
                    MockAction::Status {
                        code: 403,
                        reason: "Forbidden",
                        headers: Vec::new(),
                        body: b"token expired".to_vec(),
                    }
                }
            }
            "/wrong" => MockAction::Serve {
                payload: Arc::clone(&payload_bad),
                accept_ranges: true,
                etag: None,
                alt_svc: None,
                content_disposition: None,
                initial_fast_bytes: 128 * 1024,
                chunk_size: 16 * 1024,
                chunk_delay: None,
                truncate_after_bytes: None,
                after_first_chunk: None,
            },
            "/valid" => MockAction::Serve {
                payload: Arc::clone(&payload_ok),
                accept_ranges: true,
                etag: None,
                alt_svc: None,
                content_disposition: None,
                initial_fast_bytes: 128 * 1024,
                chunk_size: 16 * 1024,
                chunk_delay: None,
                truncate_after_bytes: None,
                after_first_chunk: None,
            },
            _ => MockAction::Status {
                code: 404,
                reason: "Not Found",
                headers: Vec::new(),
                body: Vec::new(),
            },
        }
    }))
    .await;

    let dir = tempdir().unwrap();
    let store = StateStore::open(&PersistenceConfig {
        db_path: dir.path().join("auth.db"),
        wal_mode: true,
    })
    .unwrap();

    let engine = TransferEngine::new(
        store.clone(),
        ProbeConfig::default(),
        SchedulerConfig {
            initial_connections: 1,
            max_connections: 1,
            min_split_size: 16 * 1024,
            min_steal_eta_ms: 500,
        },
        StorageConfig {
            buffer_pool_bytes: 256 * 1024,
            write_chunk_bytes: 8 * 1024,
            preallocate: true,
        },
    )
    .unwrap();

    let (_tx, rx) = watch::channel(false);
    let mut auth_req = DownloadRequest::new(
        format!("{}/expired", server.base_url()),
        dir.path().to_path_buf(),
    );
    auth_req.filename_override = Some("model.bin".to_owned());
    let outcome = engine.start_or_resume(auth_req, rx).await.unwrap();

    let id = match outcome {
        TransferOutcome::NeedsAuthRefresh {
            id,
            bytes_downloaded,
            total_bytes,
        } => {
            assert_eq!(bytes_downloaded, 32 * 1024);
            assert_eq!(total_bytes, Some(payload.len() as u64));
            assert_eq!(
                store.load_transfer(id).unwrap().state,
                TransferState::NeedsAuthRefresh
            );
            id
        }
        other => panic!("expected NeedsAuthRefresh, got {other:?}"),
    };

    // Attempt refresh with a mismatched payload of identical length -> must reject!
    let (_tx_bad, rx_bad) = watch::channel(false);
    let err = engine
        .refresh_auth_and_resume(
            id,
            Some(format!("{}/wrong", server.base_url())),
            Vec::new(),
            rx_bad,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, CoreError::ResumeValidationFailed(_)),
        "expected ResumeValidationFailed, got {err:?}"
    );

    // Refresh with matching payload URL -> must validate 4 KiB sample and complete!
    let (_tx_ok, rx_ok) = watch::channel(false);
    let completed = engine
        .refresh_auth_and_resume(
            id,
            Some(format!("{}/valid", server.base_url())),
            Vec::new(),
            rx_ok,
        )
        .await
        .unwrap();

    match completed {
        TransferOutcome::Completed {
            output_path,
            bytes_downloaded,
            ..
        } => {
            assert_eq!(bytes_downloaded, payload.len() as u64);
            assert_eq!(std::fs::read(&output_path).unwrap(), *payload);
        }
        other => panic!("expected Completed after auth refresh, got {other:?}"),
    }
}

#[tokio::test]
async fn multi_mirror_failover_recovers_from_503() {
    let payload = deterministic_payload(64 * 1024, 55);
    let payload_m2 = Arc::clone(&payload);

    let broken_mirror = MockServer::start(Arc::new(|_, _| MockAction::Status {
        code: 503,
        reason: "Service Unavailable",
        headers: vec![("Retry-After".to_owned(), "0".to_owned())],
        body: b"overloaded".to_vec(),
    }))
    .await;

    let healthy_mirror = MockServer::start(Arc::new(move |_, _| MockAction::Serve {
        payload: Arc::clone(&payload_m2),
        accept_ranges: true,
        etag: Some("\"mirror-ok\"".to_owned()),
        alt_svc: None,
        content_disposition: None,
        initial_fast_bytes: 64 * 1024,
        chunk_size: 16 * 1024,
        chunk_delay: None,
        truncate_after_bytes: None,
        after_first_chunk: None,
    }))
    .await;

    let dir = tempdir().unwrap();
    let store = StateStore::open_in_memory().unwrap();
    let engine = TransferEngine::new(
        store,
        ProbeConfig::default(),
        SchedulerConfig::default(),
        StorageConfig::default(),
    )
    .unwrap();

    let (_tx, rx) = watch::channel(false);
    let mut mirror_req = DownloadRequest::new(
        format!("{}/pkg.tar.zst", broken_mirror.base_url()),
        dir.path().to_path_buf(),
    );
    mirror_req.mirrors = vec![MirrorSpec {
        url: format!("{}/pkg.tar.zst", healthy_mirror.base_url()),
        priority: 1,
    }];
    let outcome = engine.start_or_resume(mirror_req, rx).await.unwrap();

    match outcome {
        TransferOutcome::Completed { output_path, .. } => {
            assert_eq!(std::fs::read(&output_path).unwrap(), *payload);
        }
        other => panic!("expected Completed via mirror failover, got {other:?}"),
    }
}

#[tokio::test]
async fn cross_origin_redirect_strips_sensitive_headers() {
    let payload = deterministic_payload(32 * 1024, 11);
    let payload_b = Arc::clone(&payload);

    let server_b = MockServer::start(Arc::new(move |_, _| MockAction::Serve {
        payload: Arc::clone(&payload_b),
        accept_ranges: true,
        etag: Some("\"redir-b\"".to_owned()),
        alt_svc: None,
        content_disposition: None,
        initial_fast_bytes: 32 * 1024,
        chunk_size: 8192,
        chunk_delay: None,
        truncate_after_bytes: None,
        after_first_chunk: None,
    }))
    .await;

    let target_url = format!("{}/final.bin", server_b.base_url());
    let server_a = MockServer::start(Arc::new(move |_, _| MockAction::Redirect {
        code: 302,
        location: target_url.clone(),
    }))
    .await;

    let dir = tempdir().unwrap();
    let store = StateStore::open_in_memory().unwrap();
    let engine = TransferEngine::new(
        store,
        ProbeConfig::default(),
        SchedulerConfig::default(),
        StorageConfig::default(),
    )
    .unwrap();

    let (_tx, rx) = watch::channel(false);
    let mut redir_req = DownloadRequest::new(
        format!("{}/start.bin", server_a.base_url()),
        dir.path().to_path_buf(),
    );
    redir_req.headers = vec![
        ("Authorization".to_owned(), "Bearer top-secret".to_owned()),
        ("Cookie".to_owned(), "sid=abc123".to_owned()),
        ("X-Custom".to_owned(), "keep-me".to_owned()),
    ];
    let outcome = engine.start_or_resume(redir_req, rx).await.unwrap();

    match outcome {
        TransferOutcome::Completed { output_path, .. } => {
            assert_eq!(std::fs::read(&output_path).unwrap(), *payload);
        }
        other => panic!("expected Completed after redirect, got {other:?}"),
    }

    let reqs_a = server_a.requests();
    assert!(!reqs_a.is_empty());
    assert_eq!(
        reqs_a[0].headers.get("authorization").map(String::as_str),
        Some("Bearer top-secret")
    );
    assert_eq!(
        reqs_a[0].headers.get("cookie").map(String::as_str),
        Some("sid=abc123")
    );

    let reqs_b = server_b.requests();
    assert!(!reqs_b.is_empty());
    for req in reqs_b {
        assert!(!req.headers.contains_key("authorization"));
        assert!(!req.headers.contains_key("cookie"));
        assert_eq!(
            req.headers.get("x-custom").map(String::as_str),
            Some("keep-me")
        );
    }
}

#[tokio::test]
async fn non_range_server_single_stream_fallback_and_alt_svc_h3() {
    let payload = deterministic_payload(40 * 1024, 77);
    let payload_srv = Arc::clone(&payload);

    let server = MockServer::start(Arc::new(move |_, _| MockAction::Serve {
        payload: Arc::clone(&payload_srv),
        accept_ranges: false,
        etag: None,
        alt_svc: Some(r#"h3=":443"; ma=86400"#.to_owned()),
        content_disposition: Some(r#"attachment; filename="../../custom_fallback.bin""#.to_owned()),
        initial_fast_bytes: 40 * 1024,
        chunk_size: 8192,
        chunk_delay: None,
        truncate_after_bytes: None,
        after_first_chunk: None,
    }))
    .await;

    let dir = tempdir().unwrap();
    let store = StateStore::open_in_memory().unwrap();
    let engine = TransferEngine::new(
        store,
        ProbeConfig::default(),
        SchedulerConfig::default(),
        StorageConfig {
            buffer_pool_bytes: 64 * 1024,
            write_chunk_bytes: 8 * 1024,
            preallocate: true,
        },
    )
    .unwrap();

    let url = format!("{}/ignored_name.bin", server.base_url());
    let meta = engine.http().probe(&url, &[]).await.unwrap();
    assert!(!meta.accepts_ranges);
    assert!(meta.supports_http3);

    let (_tx, rx) = watch::channel(false);
    let outcome = engine
        .start_or_resume(DownloadRequest::new(url, dir.path().to_path_buf()), rx)
        .await
        .unwrap();

    match outcome {
        TransferOutcome::Completed {
            output_path,
            bytes_downloaded,
            ..
        } => {
            assert_eq!(
                output_path.file_name().and_then(|s| s.to_str()),
                Some("custom_fallback.bin")
            );
            assert_eq!(bytes_downloaded, payload.len() as u64);
            assert_eq!(std::fs::read(&output_path).unwrap(), *payload);
        }
        other => panic!("expected Completed single stream, got {other:?}"),
    }
}

#[tokio::test]
async fn streaming_hash_verification_blake3_sha256_and_mismatch_rejection() {
    let payload = deterministic_payload(256 * 1024, 33);
    let blake3_hex = hash_bytes_hex(HashAlgorithm::Blake3, &payload);
    let sha256_hex = hash_bytes_hex(HashAlgorithm::Sha256, &payload);
    let payload_srv = Arc::clone(&payload);

    let server = MockServer::start(Arc::new(move |_, _| MockAction::Serve {
        payload: Arc::clone(&payload_srv),
        accept_ranges: true,
        etag: Some("\"hash-test\"".to_owned()),
        alt_svc: None,
        content_disposition: None,
        initial_fast_bytes: 256 * 1024,
        chunk_size: 16 * 1024,
        chunk_delay: None,
        truncate_after_bytes: None,
        after_first_chunk: None,
    }))
    .await;

    let dir = tempdir().unwrap();
    let store = StateStore::open_in_memory().unwrap();
    let engine = TransferEngine::new(
        store.clone(),
        ProbeConfig::default(),
        SchedulerConfig {
            initial_connections: 2,
            max_connections: 4,
            min_split_size: 32 * 1024,
            min_steal_eta_ms: 100,
        },
        StorageConfig {
            buffer_pool_bytes: 512 * 1024,
            write_chunk_bytes: 16 * 1024,
            preallocate: true,
        },
    )
    .unwrap();

    // 1. BLAKE3 match
    let mut req_b3 = DownloadRequest::new(
        format!("{}/ok_b3.bin", server.base_url()),
        dir.path().to_path_buf(),
    );
    req_b3.expected_hash = Some(ExpectedHash::parse(HashAlgorithm::Blake3, &blake3_hex).unwrap());
    let (_tx, rx) = watch::channel(false);
    match engine.start_or_resume(req_b3, rx).await.unwrap() {
        TransferOutcome::Completed {
            output_path,
            verified_hash,
            ..
        } => {
            assert_eq!(verified_hash.as_deref(), Some(blake3_hex.as_str()));
            assert_eq!(std::fs::read(&output_path).unwrap(), *payload);
        }
        other => panic!("expected Completed with BLAKE3, got {other:?}"),
    }

    // 2. SHA-256 match
    let mut req_sha = DownloadRequest::new(
        format!("{}/ok_sha.bin", server.base_url()),
        dir.path().to_path_buf(),
    );
    req_sha.expected_hash = Some(ExpectedHash::parse(HashAlgorithm::Sha256, &sha256_hex).unwrap());
    let (_tx2, rx2) = watch::channel(false);
    match engine.start_or_resume(req_sha, rx2).await.unwrap() {
        TransferOutcome::Completed {
            output_path,
            verified_hash,
            ..
        } => {
            assert_eq!(verified_hash.as_deref(), Some(sha256_hex.as_str()));
            assert_eq!(std::fs::read(&output_path).unwrap(), *payload);
        }
        other => panic!("expected Completed with SHA-256, got {other:?}"),
    }

    // 3. Mismatched SHA-256 must fail WITHOUT renaming .part to final destination!
    let mut req_bad = DownloadRequest::new(
        format!("{}/bad_sha.bin", server.base_url()),
        dir.path().to_path_buf(),
    );
    req_bad.expected_hash =
        Some(ExpectedHash::parse(HashAlgorithm::Sha256, &"0".repeat(64)).unwrap());
    let (_tx3, rx3) = watch::channel(false);
    let err = engine.start_or_resume(req_bad, rx3).await.unwrap_err();
    assert!(
        matches!(
            err,
            CoreError::HashMismatch {
                algorithm: HashAlgorithm::Sha256,
                ..
            }
        ),
        "expected HashMismatch, got {err:?}"
    );
    let bad_final = dir.path().join("bad_sha.bin");
    assert!(
        !bad_final.exists(),
        "corrupt file must never be renamed to final path"
    );
    assert!(ZeroWasteFile::part_path_for(&bad_final).exists());
}

#[tokio::test]
async fn anti_bufferbloat_pacer_throttles_transfer_and_stops_active_probe() {
    let payload = deterministic_payload(192 * 1024, 21);
    let payload_srv = Arc::clone(&payload);

    let server = MockServer::start(Arc::new(move |_, _| MockAction::Serve {
        payload: Arc::clone(&payload_srv),
        accept_ranges: true,
        etag: Some("\"pacer-v1\"".to_owned()),
        alt_svc: None,
        content_disposition: None,
        initial_fast_bytes: 192 * 1024,
        chunk_size: 16 * 1024,
        chunk_delay: None,
        truncate_after_bytes: None,
        after_first_chunk: None,
    }))
    .await;

    let probe_addr = server
        .base_url()
        .strip_prefix("http://")
        .unwrap()
        .to_owned();

    let dir = tempdir().unwrap();
    let store = StateStore::open_in_memory().unwrap();
    let engine = TransferEngine::new(
        store,
        ProbeConfig::default(),
        SchedulerConfig::default(),
        StorageConfig {
            buffer_pool_bytes: 256 * 1024,
            write_chunk_bytes: 16 * 1024,
            preallocate: true,
        },
    )
    .unwrap();

    let mut req = DownloadRequest::new(
        format!("{}/paced.bin", server.base_url()),
        dir.path().to_path_buf(),
    );
    req.pacer_config = Some(PacerConfig {
        profile: CongestionProfile::Realtime,
        max_rate_bps: Some(512 * 1024), // 512 KiB/s (burst 128 KiB -> remaining 64 KiB takes ~125 ms)
        probe_interval_ms: 100,
        active_probe_targets: vec![probe_addr],
        ..PacerConfig::default()
    });

    let (_tx, rx) = watch::channel(false);
    let start = std::time::Instant::now();
    let outcome = engine.start_or_resume(req, rx).await.unwrap();
    let elapsed = start.elapsed();

    assert!(
        elapsed >= Duration::from_millis(80),
        "expected pacer to throttle transfer >= 80ms, finished in {elapsed:?}"
    );
    match outcome {
        TransferOutcome::Completed { output_path, .. } => {
            assert_eq!(std::fs::read(&output_path).unwrap(), *payload);
        }
        other => panic!("expected Completed, got {other:?}"),
    }
}

#[tokio::test]
async fn stream_tar_gz_extracts_directly_without_saving_archive_and_blocks_tar_slip() {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    let mut builder = tar::Builder::new(Vec::new());
    let file_a = b"alpha streaming payload".repeat(500);
    let file_b = b"beta streaming payload".repeat(300);
    for (name, data) in [
        ("pkg/a.txt", file_a.as_slice()),
        ("pkg/sub/b.txt", file_b.as_slice()),
    ] {
        let mut h = tar::Header::new_gnu();
        h.set_size(data.len() as u64);
        h.set_mode(0o644);
        h.set_cksum();
        builder.append_data(&mut h, name, data).unwrap();
    }
    let raw_tar = builder.into_inner().unwrap();
    let mut gz = GzEncoder::new(Vec::new(), Compression::fast());
    gz.write_all(&raw_tar).unwrap();
    let tar_gz = Arc::new(gz.finish().unwrap());

    // Malicious tar.gz with Tar-Slip entry "../pwned.txt"
    let mut evil_header = [0u8; 512];
    let bad_name = b"../pwned.txt";
    evil_header[..bad_name.len()].copy_from_slice(bad_name);
    evil_header[100..107].copy_from_slice(b"0000644");
    evil_header[124..135].copy_from_slice(b"00000000004");
    evil_header[136..147].copy_from_slice(b"00000000000");
    evil_header[156] = b'0';
    evil_header[148..156].fill(b' ');
    let sum: u32 = evil_header.iter().map(|&b| u32::from(b)).sum();
    evil_header[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
    let mut evil_tar = Vec::new();
    evil_tar.extend_from_slice(&evil_header);
    let mut data_blk = [0u8; 512];
    data_blk[..4].copy_from_slice(b"evil");
    evil_tar.extend_from_slice(&data_blk);
    evil_tar.extend_from_slice(&[0u8; 1024]);
    let mut evil_gz_enc = GzEncoder::new(Vec::new(), Compression::fast());
    evil_gz_enc.write_all(&evil_tar).unwrap();
    let evil_tar_gz = Arc::new(evil_gz_enc.finish().unwrap());

    let good_srv = Arc::clone(&tar_gz);
    let evil_srv = Arc::clone(&evil_tar_gz);
    let server = MockServer::start(Arc::new(move |req: &RecordedRequest, _| {
        let payload = if req.path.contains("evil") {
            Arc::clone(&evil_srv)
        } else {
            Arc::clone(&good_srv)
        };
        MockAction::Serve {
            payload,
            accept_ranges: true,
            etag: None,
            alt_svc: None,
            content_disposition: None,
            initial_fast_bytes: 1024 * 1024,
            chunk_size: 4096,
            chunk_delay: None,
            truncate_after_bytes: None,
            after_first_chunk: None,
        }
    }))
    .await;

    let dir = tempdir().unwrap();
    let out_dir = dir.path().join("extracted");
    let store = StateStore::open_in_memory().unwrap();
    let engine = TransferEngine::new(
        store,
        ProbeConfig::default(),
        SchedulerConfig::default(),
        StorageConfig::default(),
    )
    .unwrap();

    let mut req = DownloadRequest::new(
        format!("{}/release.tar.gz", server.base_url()),
        out_dir.clone(),
    );
    req.extraction_mode = ExtractionMode::StreamTar;
    req.extract_config = StreamExtractConfig {
        window_chunk_bytes: 16 * 1024,
        window_concurrency: 2,
        ..StreamExtractConfig::default()
    };

    let (_tx, rx) = watch::channel(false);
    match engine.start_or_resume(req, rx).await.unwrap() {
        TransferOutcome::Extracted {
            extracted_files,
            total_extracted_bytes,
            ..
        } => {
            assert_eq!(extracted_files.len(), 2);
            assert_eq!(total_extracted_bytes, (file_a.len() + file_b.len()) as u64);
            assert_eq!(std::fs::read(out_dir.join("pkg/a.txt")).unwrap(), file_a);
            assert_eq!(
                std::fs::read(out_dir.join("pkg/sub/b.txt")).unwrap(),
                file_b
            );
            assert!(
                !out_dir.join("release.tar.gz").exists(),
                "compressed archive must never be saved to disk in StreamTar mode"
            );
            assert!(!out_dir.join("release.tar.gz.part").exists());
        }
        other => panic!("expected Extracted, got {other:?}"),
    }

    // Now test Tar-Slip rejection over HTTP
    let evil_dir = dir.path().join("evil_target");
    let mut evil_req = DownloadRequest::new(
        format!("{}/evil.tar.gz", server.base_url()),
        evil_dir.clone(),
    );
    evil_req.extraction_mode = ExtractionMode::StreamTar;
    let (_tx2, rx2) = watch::channel(false);
    let err = engine.start_or_resume(evil_req, rx2).await.unwrap_err();
    assert!(
        matches!(err, CoreError::PathTraversal(_)),
        "expected PathTraversal on Tar-Slip archive, got {err:?}"
    );
    assert!(!dir.path().join("pwned.txt").exists());
}

#[tokio::test]
async fn remote_zip_selectively_extracts_via_range_and_blocks_zip_slip() {
    let huge_blob = vec![0xABu8; 220 * 1024];
    let config_payload = b"mode = \"realtime\"\nmax_connections = 8\n".to_vec();
    let notes_payload = b"BetterFDM Remote ZIP Range extraction!".to_vec();

    let good_zip = Arc::new(build_zip_archive(&[
        ("assets/huge.bin", &huge_blob, false),
        ("docs/notes.txt", &notes_payload, false),
        ("config/app.toml", &config_payload, true),
    ]));
    let evil_zip = Arc::new(build_zip_archive(&[("../escape.txt", b"nope", false)]));

    let good_srv = Arc::clone(&good_zip);
    let evil_srv = Arc::clone(&evil_zip);
    let server = MockServer::start(Arc::new(move |req: &RecordedRequest, _| {
        let payload = if req.path.contains("evil") {
            Arc::clone(&evil_srv)
        } else {
            Arc::clone(&good_srv)
        };
        MockAction::Serve {
            payload,
            accept_ranges: true,
            etag: Some("\"zip-v1\"".to_owned()),
            alt_svc: None,
            content_disposition: None,
            initial_fast_bytes: 512 * 1024,
            chunk_size: 16 * 1024,
            chunk_delay: None,
            truncate_after_bytes: None,
            after_first_chunk: None,
        }
    }))
    .await;

    let dir = tempdir().unwrap();
    let store = StateStore::open_in_memory().unwrap();
    let engine = TransferEngine::new(
        store,
        ProbeConfig::default(),
        SchedulerConfig::default(),
        StorageConfig::default(),
    )
    .unwrap();

    // Open remote ZIP and list all entries without downloading the 220 KiB blob.
    let zip_url = format!("{}/bundle.zip", server.base_url());
    let archive = engine.open_remote_zip(&zip_url, &[]).await.unwrap();
    assert_eq!(archive.entries().len(), 3);
    assert!(
        archive.metadata_bytes_fetched() < 70 * 1024,
        "opening remote ZIP fetched too many bytes: {}",
        archive.metadata_bytes_fetched()
    );

    // Selectively extract ONLY config/app.toml!
    let out_dir = dir.path().join("zip_out");
    let (_tx, rx) = watch::channel(false);
    let report = archive
        .extract_matching(
            &out_dir,
            |entry| entry.name == "config/app.toml",
            None,
            None,
            rx,
        )
        .await
        .unwrap();
    assert_eq!(report.extracted_files.len(), 1);
    assert_eq!(
        std::fs::read(out_dir.join("config/app.toml")).unwrap(),
        config_payload
    );
    assert!(!out_dir.join("assets/huge.bin").exists());
    assert!(
        report.range_bytes_fetched < 80 * 1024,
        "selective extraction should skip the 220 KiB blob, fetched {} bytes",
        report.range_bytes_fetched
    );

    // Zip-Slip archive must be rejected fail-closed!
    let evil_dir = dir.path().join("evil_zip_out");
    let mut evil_req = DownloadRequest::new(format!("{}/evil.zip", server.base_url()), evil_dir);
    evil_req.extraction_mode = ExtractionMode::RemoteZip;
    let (_tx2, rx2) = watch::channel(false);
    let err = engine.start_or_resume(evil_req, rx2).await.unwrap_err();
    assert!(
        matches!(err, CoreError::PathTraversal(_)),
        "expected PathTraversal on Zip-Slip archive, got {err:?}"
    );
    assert!(!dir.path().join("escape.txt").exists());
}

#[tokio::test]
async fn fastcdc_delta_sync_reuses_seed_and_fetches_minimal_http_ranges() {
    use betterfdm_core::delta::{
        DeltaManifest, DeltaManifestSource, DeltaSyncConfig, DeltaSyncRequest, FastCdcConfig,
    };

    // Generate deterministic 128 KiB v1 file, then create v2 by inserting 211 bytes at offset 8192
    // and modifying 128 bytes near the end.
    let mut v1 = vec![0u8; 128 * 1024];
    let mut s = 0xCAFE_BABE_1234_5678u64;
    for b in &mut v1 {
        s = s
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        *b = (s >> 56) as u8;
    }

    let mut v2 = Vec::with_capacity(v1.len() + 211);
    v2.extend_from_slice(&v1[..8192]);
    v2.extend_from_slice(&[0xEE; 211]);
    v2.extend_from_slice(&v1[8192..]);
    let tail_start = v2.len() - 1024;
    for b in &mut v2[tail_start..tail_start + 128] {
        *b ^= 0xFF;
    }

    let cfg = FastCdcConfig::new(512, 2048, 8192).unwrap();
    let manifest = DeltaManifest::from_reader("firmware-v2.img", v2.as_slice(), cfg).unwrap();
    let manifest_json = Arc::new(manifest.to_json_pretty().unwrap().into_bytes());
    let v2_arc = Arc::new(v2);

    let v2_srv = Arc::clone(&v2_arc);
    let man_srv = Arc::clone(&manifest_json);
    let server = MockServer::start(Arc::new(move |req: &RecordedRequest, _| {
        let payload = if req.path.ends_with(".bfdm-delta.json") {
            Arc::clone(&man_srv)
        } else {
            Arc::clone(&v2_srv)
        };
        MockAction::Serve {
            payload,
            accept_ranges: true,
            etag: Some("\"fw-v2\"".to_owned()),
            alt_svc: None,
            content_disposition: None,
            initial_fast_bytes: 1024 * 1024,
            chunk_size: 4096,
            chunk_delay: None,
            truncate_after_bytes: None,
            after_first_chunk: None,
        }
    }))
    .await;

    let dir = tempdir().unwrap();
    let seed_path = dir.path().join("firmware-v1.img");
    std::fs::write(&seed_path, &v1).unwrap();
    let out_dir = dir.path().join("out");

    let store = StateStore::open_in_memory().unwrap();
    let engine = TransferEngine::new(
        store,
        ProbeConfig::default(),
        SchedulerConfig::default(),
        StorageConfig::default(),
    )
    .unwrap();

    let (_tx, rx) = watch::channel(false);
    let report = engine
        .delta_sync(
            DeltaSyncRequest {
                source_url: format!("{}/firmware-v2.img", server.base_url()),
                mirrors: Vec::new(),
                headers: Vec::new(),
                seed_path,
                manifest: DeltaManifestSource::RemoteUrl(format!(
                    "{}/firmware-v2.img.bfdm-delta.json",
                    server.base_url()
                )),
                output_dir: out_dir.clone(),
                filename_override: None,
            },
            DeltaSyncConfig::default(),
            rx,
        )
        .await
        .unwrap();

    assert_eq!(report.total_bytes, v2_arc.len() as u64);
    assert!(
        report.saved_ratio > 0.80,
        "expected >80% bandwidth saved, got {:.1}% (fetched {} / {} bytes)",
        report.saved_ratio * 100.0,
        report.fetched_bytes,
        report.total_bytes
    );
    assert_eq!(std::fs::read(&report.output_path).unwrap(), *v2_arc);
    assert!(!out_dir.join("firmware-v2.img.part").exists());
}
