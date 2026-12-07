use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::JoinSet;

use crate::congestion::{PacerConfig, TokenBucketPacer};
use crate::delta::fastcdc::stream_chunk_reader;
use crate::delta::manifest::{DeltaManifest, decode_blake3_hex};
use crate::error::CoreError;
use crate::protocol::{HttpClient, MirrorPool};
use crate::security::{filter_headers_for_target, sanitize_filename};
use crate::storage::{
    BufferPool, DiskWriter, FrontierHasher, StorageConfig, ZeroWasteFile, encode_hex,
};
use crate::types::{ByteRange, HashAlgorithm, MirrorSpec};

/// Maximum allowed size of a remote JSON delta manifest (64 MiB).
const MAX_REMOTE_MANIFEST_BYTES: usize = 64 * 1024 * 1024;

/// Where the `DeltaManifest` is loaded from before executing delta-sync.
#[derive(Debug, Clone)]
pub enum DeltaManifestSource {
    Inline(DeltaManifest),
    LocalFile(PathBuf),
    RemoteUrl(String),
}

/// Tuning parameters for HTTP Range delta-sync.
#[derive(Debug, Clone)]
pub struct DeltaSyncConfig {
    /// Coalesce missing byte ranges separated by `<= merge_gap_bytes` to reduce HTTP round-trips.
    pub merge_gap_bytes: u64,
    /// Maximum concurrent HTTP Range requests fetching missing deltas.
    pub max_concurrent_fetches: usize,
    /// Storage config (`BufferPool`, `.part` preallocation, chunk size).
    pub storage_cfg: StorageConfig,
    /// Optional RTT-aware anti-bufferbloat pacer config.
    pub pacer_cfg: Option<PacerConfig>,
}

impl Default for DeltaSyncConfig {
    fn default() -> Self {
        Self {
            merge_gap_bytes: 16 * 1024,
            max_concurrent_fetches: 8,
            storage_cfg: StorageConfig::default(),
            pacer_cfg: None,
        }
    }
}

/// Request specification to synchronize a remote file against a local seed file.
#[derive(Debug, Clone)]
pub struct DeltaSyncRequest {
    pub source_url: String,
    pub mirrors: Vec<MirrorSpec>,
    pub headers: Vec<(String, String)>,
    pub seed_path: PathBuf,
    pub manifest: DeltaManifestSource,
    pub output_dir: PathBuf,
    pub filename_override: Option<String>,
}

/// Detailed efficiency and verification report from a completed delta-sync transfer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeltaSyncReport {
    pub output_path: PathBuf,
    pub total_bytes: u64,
    pub reused_bytes: u64,
    pub fetched_bytes: u64,
    pub reused_chunks: usize,
    pub fetched_chunks: usize,
    pub http_requests: usize,
    pub verified_blake3: String,
    pub saved_ratio: f64,
}

#[derive(Debug, Clone, Copy)]
struct SeedLocation {
    offset: u64,
    len: u32,
}

/// Coalesces missing byte ranges separated by `<= merge_gap_bytes` into efficient HTTP Range spans.
#[must_use]
pub fn coalesce_delta_ranges(ranges: &[ByteRange], merge_gap_bytes: u64) -> Vec<ByteRange> {
    let mut sorted: Vec<ByteRange> = ranges.iter().copied().filter(|r| !r.is_empty()).collect();
    sorted.sort_by_key(|r| (r.start(), r.end()));

    let mut merged: Vec<ByteRange> = Vec::with_capacity(sorted.len());
    for r in sorted {
        if let Some(last) = merged.last_mut()
            && r.start() <= last.end().saturating_add(merge_gap_bytes)
        {
            let new_end = last.end().max(r.end());
            *last = ByteRange::new(last.start(), new_end).expect("coalesced bounds stay valid");
            continue;
        }
        merged.push(r);
    }
    merged
}

/// Loads a `DeltaManifest` from inline data, a local file, or an HTTP(S) URL (bounded size).
pub async fn load_manifest(
    http: &HttpClient,
    source: &DeltaManifestSource,
    headers: &[(String, String)],
) -> Result<DeltaManifest, CoreError> {
    match source {
        DeltaManifestSource::Inline(m) => {
            m.validate()?;
            Ok(m.clone())
        }
        DeltaManifestSource::LocalFile(path) => {
            let meta = std::fs::metadata(path)?;
            if meta.len() > MAX_REMOTE_MANIFEST_BYTES as u64 {
                return Err(CoreError::Delta(format!(
                    "local manifest {} exceeds {MAX_REMOTE_MANIFEST_BYTES} bytes",
                    path.display()
                )));
            }
            let raw = std::fs::read_to_string(path)?;
            DeltaManifest::from_json(&raw)
        }
        DeltaManifestSource::RemoteUrl(url) => {
            let mut stream = http.open_range_stream(url, headers, None).await?;
            let mut raw = Vec::new();
            while let Some(chunk_res) = stream.next().await {
                let chunk = chunk_res?;
                if raw.len().saturating_add(chunk.len()) > MAX_REMOTE_MANIFEST_BYTES {
                    return Err(CoreError::Delta(format!(
                        "remote manifest exceeds safety limit ({MAX_REMOTE_MANIFEST_BYTES} bytes)"
                    )));
                }
                raw.extend_from_slice(&chunk);
            }
            let text = String::from_utf8(raw).map_err(|e| {
                CoreError::Delta(format!("remote manifest is not valid UTF-8: {e}"))
            })?;
            DeltaManifest::from_json(&text)
        }
    }
}

/// Executes a FastCDC HTTP Range delta-sync:
/// 1. Indexes `seed_path` with bounded streaming RAM using the manifest's FastCDC config.
/// 2. Copies verified matching chunks locally into `.part` via `DiskWriter` + `BufferPool`.
/// 3. Fetches coalesced missing byte spans in parallel via HTTP `Range` requests with RTT pacing.
/// 4. Streams whole-file BLAKE3 verification (`FrontierHasher`) and atomically renames `.part`.
pub async fn execute_delta_sync(
    http: &HttpClient,
    request: DeltaSyncRequest,
    cfg: DeltaSyncConfig,
    cancel: watch::Receiver<bool>,
) -> Result<DeltaSyncReport, CoreError> {
    if *cancel.borrow() {
        return Err(CoreError::Cancelled);
    }

    let manifest = load_manifest(http, &request.manifest, &request.headers).await?;
    let safe_name = match request.filename_override.as_deref() {
        Some(raw) => sanitize_filename(raw)?,
        None => sanitize_filename(&manifest.filename)?,
    };
    let output_path = request.output_dir.join(&safe_name);

    // Prevent corrupting the seed file in-place if output_path == seed_path:
    // Because we write to `<output>.part` first and only atomically rename after full verification,
    // writing to `.part` is safe even when updating an existing file in place!

    let seed_path = request.seed_path.clone();
    let chunk_cfg = manifest.chunk_config;

    // Pre-decode manifest digests so Step 1 only retains seed entries actually referenced
    // by the target manifest (bounds seed_index RAM strictly to manifest chunk count).
    let mut manifest_entries: Vec<(u64, u32, [u8; 32])> = Vec::with_capacity(manifest.chunks.len());
    let mut needed_digests: HashSet<[u8; 32]> = HashSet::with_capacity(manifest.chunks.len());
    for entry in &manifest.chunks {
        let digest = decode_blake3_hex(&entry.blake3)?;
        needed_digests.insert(digest);
        manifest_entries.push((entry.offset, entry.len, digest));
    }

    // Step 1: Stream-index the local seed file on a blocking worker thread (bounded RAM + cancellable).
    let cancel_idx = cancel.clone();
    let seed_index: HashMap<[u8; 32], SeedLocation> = tokio::task::spawn_blocking(
        move || -> Result<HashMap<[u8; 32], SeedLocation>, CoreError> {
            if !seed_path.exists() {
                return Ok(HashMap::new());
            }
            let file = File::open(&seed_path)?;
            let mut map = HashMap::with_capacity(needed_digests.len().min(65_536));
            stream_chunk_reader(BufReader::new(file), chunk_cfg, |c| {
                if *cancel_idx.borrow() {
                    return Err(CoreError::Cancelled);
                }
                if needed_digests.contains(&c.blake3)
                    && let Ok(len_u32) = u32::try_from(c.len)
                {
                    map.entry(c.blake3).or_insert(SeedLocation {
                        offset: c.offset,
                        len: len_u32,
                    });
                }
                Ok(())
            })?;
            Ok(map)
        },
    )
    .await
    .map_err(|e| CoreError::Delta(format!("seed indexing task failed: {e}")))??;

    // Step 2: Partition manifest chunks into reusable seed copies vs missing remote ranges.
    let mut local_copies: Vec<(u64, u64, u32, [u8; 32])> = Vec::new();
    let mut missing_chunk_ranges: Vec<ByteRange> = Vec::new();

    for (offset, len, digest) in manifest_entries {
        if let Some(seed_loc) = seed_index.get(&digest)
            && seed_loc.len == len
        {
            local_copies.push((offset, seed_loc.offset, len, digest));
        } else {
            let end = offset
                .checked_add(u64::from(len))
                .ok_or_else(|| CoreError::Delta("chunk end offset overflow".to_owned()))?;
            missing_chunk_ranges.push(ByteRange::new(offset, end)?);
        }
    }

    let buffer_pool = BufferPool::new(&cfg.storage_cfg);
    let hasher = FrontierHasher::new(HashAlgorithm::Blake3, &[]);
    let writer = Arc::new(DiskWriter::spawn_with_hasher(
        output_path.clone(),
        Some(manifest.total_bytes),
        cfg.storage_cfg.preallocate,
        Some(hasher),
    )?);

    // Step 3: Stream matched chunks from local seed into `.part` via a bounded channel
    // (strictly O(chunk_max_size) RAM regardless of file size), verifying each chunk's BLAKE3.
    let mut reused_bytes = 0u64;
    let mut reused_chunks = 0usize;
    let mut fallback_missing: Vec<ByteRange> = Vec::new();

    if !local_copies.is_empty() {
        enum SeedCopyItem {
            Verified { dst_off: u64, data: Vec<u8> },
            Mismatch { dst_off: u64, len: u64 },
        }

        let (tx, mut rx) = mpsc::channel::<Result<SeedCopyItem, CoreError>>(8);
        let seed_path_copy = request.seed_path.clone();
        let cancel_copy = cancel.clone();

        let copy_worker = tokio::task::spawn_blocking(move || {
            let mut seed_file = match File::open(&seed_path_copy) {
                Ok(f) => f,
                Err(err) => {
                    let _ = tx.blocking_send(Err(CoreError::Io(err)));
                    return;
                }
            };
            for (dst_off, src_off, len, expected_digest) in local_copies {
                if *cancel_copy.borrow() {
                    let _ = tx.blocking_send(Err(CoreError::Cancelled));
                    return;
                }
                let mut data = vec![0u8; len as usize];
                let ok = seed_file.seek(SeekFrom::Start(src_off)).is_ok()
                    && seed_file.read_exact(&mut data).is_ok()
                    && *blake3::hash(&data).as_bytes() == expected_digest;
                let msg = if ok {
                    SeedCopyItem::Verified { dst_off, data }
                } else {
                    SeedCopyItem::Mismatch {
                        dst_off,
                        len: u64::from(len),
                    }
                };
                if tx.blocking_send(Ok(msg)).is_err() {
                    return;
                }
            }
        });

        let mut stream_err: Option<CoreError> = None;
        while let Some(item_res) = rx.recv().await {
            if *cancel.borrow() {
                stream_err = Some(CoreError::Cancelled);
                break;
            }
            match item_res {
                Ok(SeedCopyItem::Verified { dst_off, data }) => {
                    let len = data.len() as u64;
                    if let Err(err) =
                        write_slice_pooled(&writer, &buffer_pool, dst_off, &data).await
                    {
                        stream_err = Some(err);
                        break;
                    }
                    reused_bytes += len;
                    reused_chunks += 1;
                }
                Ok(SeedCopyItem::Mismatch { dst_off, len }) => {
                    let end = match dst_off.checked_add(len) {
                        Some(e) => e,
                        None => {
                            stream_err =
                                Some(CoreError::Delta("fallback range end overflow".to_owned()));
                            break;
                        }
                    };
                    match ByteRange::new(dst_off, end) {
                        Ok(r) => fallback_missing.push(r),
                        Err(err) => {
                            stream_err = Some(err);
                            break;
                        }
                    }
                }
                Err(err) => {
                    stream_err = Some(err);
                    break;
                }
            }
        }
        drop(rx);
        let _ = copy_worker.await;
        if let Some(err) = stream_err {
            return Err(err);
        }
    }

    missing_chunk_ranges.extend(fallback_missing);
    let fetched_chunks = manifest.chunks.len().saturating_sub(reused_chunks);

    // Step 4: Coalesce missing ranges and fetch them concurrently via HTTP Range.
    let fetch_spans = coalesce_delta_ranges(&missing_chunk_ranges, cfg.merge_gap_bytes);
    let http_requests = fetch_spans.len();
    let mut fetched_bytes = 0u64;

    if !fetch_spans.is_empty() {
        let pacer = cfg.pacer_cfg.clone().map(TokenBucketPacer::new);
        let mirror_pool = Arc::new(Mutex::new(MirrorPool::new(
            &request.source_url,
            &request.mirrors,
        )));
        let sem = Arc::new(Semaphore::new(cfg.max_concurrent_fetches.max(1)));
        let mut join_set: JoinSet<Result<u64, CoreError>> = JoinSet::new();

        let primary_origin_url = request.source_url.clone();
        for span in fetch_spans {
            if *cancel.borrow() {
                join_set.abort_all();
                return Err(CoreError::Cancelled);
            }
            let permit = Arc::clone(&sem)
                .acquire_owned()
                .await
                .map_err(|_| CoreError::Delta("delta semaphore closed".to_owned()))?;
            let http_c = http.clone();
            let primary_c = primary_origin_url.clone();
            let mirror_pool_c = Arc::clone(&mirror_pool);
            let headers_c = request.headers.clone();
            let writer_c = Arc::clone(&writer);
            let pool_c = buffer_pool.clone();
            let pacer_c = pacer.clone();
            let cancel_c = cancel.clone();

            join_set.spawn(async move {
                let _permit = permit;
                fetch_delta_span(
                    &http_c,
                    &primary_c,
                    &mirror_pool_c,
                    &headers_c,
                    span,
                    &writer_c,
                    &pool_c,
                    pacer_c.as_deref(),
                    cancel_c,
                )
                .await
            });
        }

        while let Some(res) = join_set.join_next().await {
            let n =
                res.map_err(|e| CoreError::Delta(format!("delta worker join error: {e}")))??;
            fetched_bytes += n;
        }
    }

    if *cancel.borrow() {
        return Err(CoreError::Cancelled);
    }

    // Step 5: Verify whole-file BLAKE3 via FrontierHasher before atomic rename!
    writer.flush().await?;
    let computed_hex = writer
        .finish_hash(manifest.total_bytes)
        .await?
        .ok_or_else(|| {
            CoreError::Delta("frontier hasher missing during delta verification".to_owned())
        })?;

    if !computed_hex.eq_ignore_ascii_case(&manifest.whole_file_blake3) {
        return Err(CoreError::HashMismatch {
            algorithm: HashAlgorithm::Blake3,
            expected: manifest.whole_file_blake3.clone(),
            actual: computed_hex,
        });
    }

    // Extract Arc<DiskWriter> exclusively and atomically finalize `.part` -> `output_path`.
    let owned_writer = Arc::try_unwrap(writer)
        .map_err(|_| CoreError::Storage("delta DiskWriter still referenced".to_owned()))?;
    owned_writer.finalize().await?;

    let saved_ratio = if manifest.total_bytes == 0 {
        1.0
    } else {
        (manifest.total_bytes.saturating_sub(fetched_bytes) as f64) / (manifest.total_bytes as f64)
    };

    Ok(DeltaSyncReport {
        output_path,
        total_bytes: manifest.total_bytes,
        reused_bytes,
        fetched_bytes,
        reused_chunks,
        fetched_chunks,
        http_requests,
        verified_blake3: encode_hex(&decode_blake3_hex(&computed_hex)?),
        saved_ratio,
    })
}

#[allow(clippy::too_many_arguments)]
async fn fetch_delta_span(
    http: &HttpClient,
    primary_url: &str,
    mirror_pool: &Arc<Mutex<MirrorPool>>,
    headers: &[(String, String)],
    span: ByteRange,
    writer: &DiskWriter,
    buffer_pool: &BufferPool,
    pacer: Option<&TokenBucketPacer>,
    mut cancel: watch::Receiver<bool>,
) -> Result<u64, CoreError> {
    let mut attempts = 0usize;
    let max_attempts = 4usize;

    loop {
        if *cancel.borrow() {
            return Err(CoreError::Cancelled);
        }

        let (mirror_idx, url) = {
            let guard = mirror_pool
                .lock()
                .map_err(|_| CoreError::Delta("mirror pool lock poisoned".to_owned()))?;
            guard
                .select(Instant::now())
                .ok_or(CoreError::NoAvailableMirrors)?
        };

        let target_headers = filter_headers_for_target(primary_url, &url, headers);
        let start_req = Instant::now();
        match http
            .open_range_stream(&url, &target_headers, Some(span))
            .await
        {
            Ok(mut stream) => {
                if let Some(p) = pacer {
                    p.record_rtt(start_req.elapsed());
                }
                let mut cursor = span.start();
                let mut received = 0u64;
                let mut buf = buffer_pool.acquire().await?;

                while let Some(chunk_res) = stream.next().await {
                    if *cancel.borrow() {
                        return Err(CoreError::Cancelled);
                    }
                    let chunk = chunk_res?;
                    if let Some(p) = pacer
                        && !p.acquire(chunk.len(), &mut cancel).await
                    {
                        return Err(CoreError::Cancelled);
                    }
                    let remaining = span.end().saturating_sub(cursor) as usize;
                    let take = chunk.len().min(remaining);
                    if take == 0 {
                        break;
                    }

                    let mut slice = chunk.get(..take).unwrap_or(&[]);
                    while !slice.is_empty() {
                        let space = buffer_pool.chunk_bytes().saturating_sub(buf.len());
                        if space == 0 {
                            let write_len = buf.len() as u64;
                            let write_off = cursor - write_len;
                            writer.write_at(write_off, buf).await?;
                            buf = buffer_pool.acquire().await?;
                            continue;
                        }
                        let copy_n = space.min(slice.len());
                        let (head, tail) = slice.split_at(copy_n);
                        buf.as_mut_vec().extend_from_slice(head);
                        cursor += copy_n as u64;
                        received += copy_n as u64;
                        slice = tail;
                    }
                }

                if !buf.is_empty() {
                    let write_len = buf.len() as u64;
                    let write_off = cursor - write_len;
                    writer.write_at(write_off, buf).await?;
                }

                if received != span.len() {
                    attempts += 1;
                    if attempts >= max_attempts {
                        return Err(CoreError::Delta(format!(
                            "short HTTP Range read for span {}..{}: got {received}/{} bytes",
                            span.start(),
                            span.end(),
                            span.len()
                        )));
                    }
                    continue;
                }

                let secs = start_req.elapsed().as_secs_f64().max(1e-6);
                let bps = received as f64 / secs;
                if let Ok(mut guard) = mirror_pool.lock() {
                    guard.record_speed(mirror_idx, bps);
                }
                return Ok(received);
            }
            Err(CoreError::AuthRequired { status, url }) => {
                if let Ok(mut guard) = mirror_pool.lock() {
                    guard.mark_auth_expired(mirror_idx);
                    if !guard.all_auth_expired() {
                        continue;
                    }
                }
                return Err(CoreError::AuthRequired { status, url });
            }
            Err(CoreError::RateLimited { retry_after_ms }) => {
                if let Ok(mut guard) = mirror_pool.lock() {
                    guard.record_transient_failure(mirror_idx, retry_after_ms, Instant::now());
                }
                attempts += 1;
                if attempts >= max_attempts {
                    return Err(CoreError::RateLimited { retry_after_ms });
                }
            }
            Err(err) => {
                if let Ok(mut guard) = mirror_pool.lock() {
                    guard.record_transient_failure(mirror_idx, None, Instant::now());
                }
                attempts += 1;
                if attempts >= max_attempts {
                    return Err(err);
                }
            }
        }
    }
}

async fn write_slice_pooled(
    writer: &DiskWriter,
    pool: &BufferPool,
    mut offset: u64,
    mut data: &[u8],
) -> Result<(), CoreError> {
    let chunk_cap = pool.chunk_bytes();
    while !data.is_empty() {
        let take = data.len().min(chunk_cap);
        let (head, tail) = data.split_at(take);
        let mut buf = pool.acquire().await?;
        buf.as_mut_vec().extend_from_slice(head);
        writer.write_at(offset, buf).await?;
        offset += take as u64;
        data = tail;
    }
    Ok(())
}

/// Convenience helper returning `.part` path for a target output path during delta-sync.
#[must_use]
pub fn delta_part_path(output_path: &Path) -> PathBuf {
    ZeroWasteFile::part_path_for(output_path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coalesces_nearby_missing_ranges() {
        let r1 = ByteRange::new(0, 1000).unwrap();
        let r2 = ByteRange::new(1500, 3000).unwrap(); // gap = 500 <= 1024 -> merge
        let r3 = ByteRange::new(10_000, 12_000).unwrap(); // gap = 7000 > 1024 -> separate

        let merged = coalesce_delta_ranges(&[r3, r1, r2], 1024);
        assert_eq!(
            merged,
            vec![
                ByteRange::new(0, 3000).unwrap(),
                ByteRange::new(10_000, 12_000).unwrap()
            ]
        );
    }
}
