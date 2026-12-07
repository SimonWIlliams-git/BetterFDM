use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use betterfdm_core::CoreError;
use betterfdm_core::HashAlgorithm;
use betterfdm_core::engine::{DownloadRequest, TransferEngine, TransferOutcome};
use betterfdm_core::protocol::ProbeConfig;
use betterfdm_core::scheduler::SchedulerConfig;
use betterfdm_core::state::StateStore;
use betterfdm_core::storage::{StorageConfig, hash_bytes_hex};
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;

struct BenchResult {
    label: String,
    elapsed: Duration,
    throughput_mb_s: f64,
    stolen_chunks: u64,
    verified_ok: bool,
}

/// Runs a self-contained local loopback throughput benchmark comparing:
/// 1. BetterFDM multi-connection dynamic work-stealing + zero-merge I/O
/// 2. BetterFDM single-connection baseline
/// 3. System `curl` (if installed on PATH)
pub async fn run_benchmark(
    size_mb: usize,
    connections: usize,
    delay_ms: u64,
) -> Result<(), CoreError> {
    let total_bytes = size_mb.max(1) * 1024 * 1024;
    let payload: Arc<Vec<u8>> = Arc::new(
        (0..total_bytes)
            .map(|i| ((i.wrapping_mul(31).wrapping_add(i >> 7)) & 0xFF) as u8)
            .collect(),
    );
    let expected_hash = hash_bytes_hex(HashAlgorithm::Blake3, &payload);

    let (base_url, shutdown_tx, server_handle) =
        spawn_bench_server(Arc::clone(&payload), Duration::from_millis(delay_ms)).await?;
    let url = format!("{base_url}/bench_payload.bin");

    println!(
        "BetterFDM Benchmark — payload: {} MiB ({} bytes), per-64KiB chunk delay: {} ms",
        size_mb.max(1),
        total_bytes,
        delay_ms
    );

    let dir = tempdir()?;
    let mut results = Vec::new();

    // 1. BetterFDM multi-connection work-stealing + zero-merge I/O
    {
        let out_dir = dir.path().join("multi");
        let store = StateStore::open_in_memory()?;
        let engine = TransferEngine::new(
            store,
            ProbeConfig::default(),
            SchedulerConfig {
                initial_connections: connections.max(2),
                max_connections: connections.max(2),
                min_split_size: 256 * 1024,
                min_steal_eta_ms: 50,
            },
            StorageConfig::default(),
        )?;
        let mut req = DownloadRequest::new(&url, out_dir);
        req.filename_override = Some("multi.bin".to_owned());

        let (_tx, rx) = watch::channel(false);
        let t0 = Instant::now();
        let outcome = engine.start_or_resume(req, rx).await?;
        let elapsed = t0.elapsed();

        let (path, stolen) = match outcome {
            TransferOutcome::Completed {
                output_path,
                stolen_chunks,
                ..
            } => (output_path, stolen_chunks),
            other => {
                return Err(CoreError::Http(format!(
                    "unexpected multi-stream bench outcome: {other:?}"
                )));
            }
        };
        let actual_hash = hash_bytes_hex(HashAlgorithm::Blake3, &std::fs::read(&path)?);
        let mb_s = (total_bytes as f64 / (1024.0 * 1024.0)) / elapsed.as_secs_f64().max(0.0001);
        results.push(BenchResult {
            label: format!("BetterFDM ({} conns + work-stealing)", connections.max(2)),
            elapsed,
            throughput_mb_s: mb_s,
            stolen_chunks: stolen,
            verified_ok: actual_hash == expected_hash,
        });
    }

    // 2. BetterFDM single-connection baseline
    {
        let out_dir = dir.path().join("single");
        let store = StateStore::open_in_memory()?;
        let engine = TransferEngine::new(
            store,
            ProbeConfig::default(),
            SchedulerConfig {
                initial_connections: 1,
                max_connections: 1,
                ..SchedulerConfig::default()
            },
            StorageConfig::default(),
        )?;
        let mut req = DownloadRequest::new(&url, out_dir);
        req.filename_override = Some("single.bin".to_owned());

        let (_tx, rx) = watch::channel(false);
        let t0 = Instant::now();
        let outcome = engine.start_or_resume(req, rx).await?;
        let elapsed = t0.elapsed();

        let path = match outcome {
            TransferOutcome::Completed { output_path, .. } => output_path,
            other => {
                return Err(CoreError::Http(format!(
                    "unexpected single-stream bench outcome: {other:?}"
                )));
            }
        };
        let actual_hash = hash_bytes_hex(HashAlgorithm::Blake3, &std::fs::read(&path)?);
        let mb_s = (total_bytes as f64 / (1024.0 * 1024.0)) / elapsed.as_secs_f64().max(0.0001);
        results.push(BenchResult {
            label: "BetterFDM (1 conn baseline)".to_owned(),
            elapsed,
            throughput_mb_s: mb_s,
            stolen_chunks: 0,
            verified_ok: actual_hash == expected_hash,
        });
    }

    // 3. Optional system `curl` baseline (literal args, zero shell interpolation)
    let curl_out = dir.path().join("curl.bin");
    let t0 = Instant::now();
    if let Ok(status) = Command::new("curl")
        .arg("-sS")
        .arg("-f")
        .arg("-o")
        .arg(&curl_out)
        .arg(&url)
        .status()
        && status.success()
    {
        let elapsed = t0.elapsed();
        let actual_hash = hash_bytes_hex(HashAlgorithm::Blake3, &std::fs::read(&curl_out)?);
        let mb_s = (total_bytes as f64 / (1024.0 * 1024.0)) / elapsed.as_secs_f64().max(0.0001);
        results.push(BenchResult {
            label: "curl (system binary)".to_owned(),
            elapsed,
            throughput_mb_s: mb_s,
            stolen_chunks: 0,
            verified_ok: actual_hash == expected_hash,
        });
    }

    let _ = shutdown_tx.send(true);
    let _ = server_handle.await;

    println!();
    println!(
        "{:<36} {:>10} {:>12} {:>8} {:>9}",
        "ENGINE", "TIME (ms)", "THROUGHPUT", "STOLEN", "BLAKE3"
    );
    println!("{}", "-".repeat(80));
    for r in &results {
        println!(
            "{:<36} {:>10.1} {:>9.2} MB/s {:>8} {:>9}",
            r.label,
            r.elapsed.as_secs_f64() * 1000.0,
            r.throughput_mb_s,
            r.stolen_chunks,
            if r.verified_ok { "PASS" } else { "FAIL" }
        );
    }

    if let (Some(multi), Some(single)) = (results.first(), results.get(1))
        && single.elapsed.as_secs_f64() > 0.0
    {
        let speedup = single.elapsed.as_secs_f64() / multi.elapsed.as_secs_f64().max(0.0001);
        println!("\nSpeedup vs 1-connection baseline: {speedup:.2}x");
    }

    if results.iter().any(|r| !r.verified_ok) {
        return Err(CoreError::Storage(
            "benchmark output BLAKE3 verification failed".to_owned(),
        ));
    }

    Ok(())
}

async fn spawn_bench_server(
    payload: Arc<Vec<u8>>,
    chunk_delay: Duration,
) -> Result<(String, watch::Sender<bool>, tokio::task::JoinHandle<()>), CoreError> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                accept_res = listener.accept() => {
                    let Ok((mut socket, _)) = accept_res else {
                        break;
                    };
                    let data = Arc::clone(&payload);
                    tokio::spawn(async move {
                        let mut req_buf = [0u8; 4096];
                        let Ok(n) = socket.read(&mut req_buf).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        let req_text = String::from_utf8_lossy(req_buf.get(..n).unwrap_or(&[]));
                        let mut lines = req_text.lines();
                        let first_line = lines.next().unwrap_or("");
                        let is_head = first_line.starts_with("HEAD ");
                        let range_hdr = lines.find_map(|line| {
                            let (k, v) = line.split_once(':')?;
                            if k.trim().eq_ignore_ascii_case("range") {
                                Some(v.trim().to_owned())
                            } else {
                                None
                            }
                        });

                        let total = data.len();
                        let (status_line, start, end_inclusive) = if let Some(spec) =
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

                        let body_len = if total == 0 { 0 } else { end_inclusive - start + 1 };
                        let content_range = if status_line.contains("206") {
                            format!("Content-Range: bytes {start}-{end_inclusive}/{total}\r\n")
                        } else {
                            String::new()
                        };
                        let resp_head = format!(
                            "{status_line}\r\nAccept-Ranges: bytes\r\nContent-Length: {body_len}\r\n{content_range}ETag: \"bench-v1\"\r\nConnection: close\r\n\r\n"
                        );
                        if socket.write_all(resp_head.as_bytes()).await.is_err() {
                            return;
                        }
                        if is_head || body_len == 0 {
                            return;
                        }

                        let mut cursor = start;
                        let limit = end_inclusive + 1;
                        while cursor < limit {
                            let next = (cursor + 64 * 1024).min(limit);
                            let Some(chunk) = data.get(cursor..next) else {
                                return;
                            };
                            if socket.write_all(chunk).await.is_err() {
                                return;
                            }
                            cursor = next;
                            if !chunk_delay.is_zero() && cursor < limit {
                                tokio::time::sleep(chunk_delay).await;
                            }
                        }
                    });
                }
            }
        }
    });

    Ok((format!("http://{addr}"), shutdown_tx, handle))
}
