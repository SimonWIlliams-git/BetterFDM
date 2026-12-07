use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use flate2::read::GzDecoder;
use futures_util::StreamExt;
use ruzstd::decoding::StreamingDecoder;
use tar::{Archive, EntryType};
use tokio::sync::{mpsc, watch};

use crate::congestion::TokenBucketPacer;
use crate::error::CoreError;
use crate::protocol::{HttpClient, RemoteMetadata};
use crate::security::{resolve_safe_output_path, sanitize_filename};
use crate::types::ByteRange;

const DEFAULT_MAX_EXTRACTED_BYTES: u64 = 16 * 1024 * 1024 * 1024;
const DEFAULT_MAX_ENTRIES: usize = 100_000;
const DEFAULT_WINDOW_CHUNK_BYTES: u64 = 256 * 1024;
const DEFAULT_WINDOW_CONCURRENCY: usize = 4;

/// Detected streaming archive or single-stream compression format.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamFormat {
    Tar,
    TarGz,
    TarZst,
    Gz,
    Zst,
}

impl StreamFormat {
    /// Infers `StreamFormat` from a filename or URL path.
    #[must_use]
    pub fn detect_from_name(name: &str) -> Option<Self> {
        let lower = name.to_ascii_lowercase();
        if lower.ends_with(".tar.gz") || lower.ends_with(".tgz") {
            Some(Self::TarGz)
        } else if lower.ends_with(".tar.zst") || lower.ends_with(".tzst") {
            Some(Self::TarZst)
        } else if lower.ends_with(".tar") {
            Some(Self::Tar)
        } else if lower.ends_with(".gz") {
            Some(Self::Gz)
        } else if lower.ends_with(".zst") {
            Some(Self::Zst)
        } else {
            None
        }
    }

    /// Strips the single-stream `.gz` / `.zst` suffix to derive the decompressed output filename.
    #[must_use]
    pub fn strip_single_file_suffix(name: &str) -> String {
        let lower = name.to_ascii_lowercase();
        if lower.ends_with(".gz") && name.len() > 3 {
            name[..name.len() - 3].to_owned()
        } else if lower.ends_with(".zst") && name.len() > 4 {
            name[..name.len() - 4].to_owned()
        } else {
            format!("{name}.out")
        }
    }
}

/// Configuration for streaming extraction and decompression-bomb limits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamExtractConfig {
    pub max_extracted_bytes: u64,
    pub max_entries: usize,
    pub window_chunk_bytes: u64,
    pub window_concurrency: usize,
}

impl Default for StreamExtractConfig {
    fn default() -> Self {
        Self {
            max_extracted_bytes: DEFAULT_MAX_EXTRACTED_BYTES,
            max_entries: DEFAULT_MAX_ENTRIES,
            window_chunk_bytes: DEFAULT_WINDOW_CHUNK_BYTES,
            window_concurrency: DEFAULT_WINDOW_CONCURRENCY,
        }
    }
}

/// Summary returned after streaming archive or single-file decompression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtractionReport {
    pub format: StreamFormat,
    pub extracted_files: Vec<PathBuf>,
    pub total_extracted_bytes: u64,
    pub compressed_bytes: u64,
}

/// Blocking `io::Read` bridge fed in-order from a bounded Tokio channel.
struct ChannelReader {
    rx: mpsc::Receiver<Result<Bytes, CoreError>>,
    current: Bytes,
    pos: usize,
    eof: bool,
}

impl ChannelReader {
    fn new(rx: mpsc::Receiver<Result<Bytes, CoreError>>) -> Self {
        Self {
            rx,
            current: Bytes::new(),
            pos: 0,
            eof: false,
        }
    }
}

impl Read for ChannelReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        while self.pos >= self.current.len() {
            if self.eof {
                return Ok(0);
            }
            match self.rx.blocking_recv() {
                Some(Ok(bytes)) => {
                    if bytes.is_empty() {
                        continue;
                    }
                    self.current = bytes;
                    self.pos = 0;
                }
                Some(Err(err)) => {
                    self.eof = true;
                    return Err(io::Error::other(err.to_string()));
                }
                None => {
                    self.eof = true;
                    return Ok(0);
                }
            }
        }

        let available = self.current.get(self.pos..).unwrap_or(&[]);
        let take = available.len().min(buf.len());
        if let (Some(dst), Some(src)) = (buf.get_mut(..take), available.get(..take)) {
            dst.copy_from_slice(src);
        }
        self.pos += take;
        Ok(take)
    }
}

fn ensure_no_symlink_components(base_dir: &Path, target: &Path) -> Result<(), CoreError> {
    let rel = target
        .strip_prefix(base_dir)
        .map_err(|_| CoreError::PathTraversal(target.display().to_string()))?;
    let mut current = base_dir.to_path_buf();
    for comp in rel.components() {
        current.push(comp);
        if let Ok(meta) = fs::symlink_metadata(&current)
            && meta.file_type().is_symlink()
        {
            return Err(CoreError::PathTraversal(format!(
                "refusing to traverse symlink path component: {}",
                current.display()
            )));
        }
    }
    Ok(())
}

fn copy_bounded<R: Read, W: Write>(
    reader: &mut R,
    writer: &mut W,
    remaining_budget: &mut u64,
) -> Result<u64, CoreError> {
    let mut buf = [0u8; 64 * 1024];
    let mut copied = 0u64;

    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        let n_u64 = n as u64;
        if n_u64 > *remaining_budget {
            return Err(CoreError::Extraction(
                "decompression size limit exceeded (possible archive bomb)".to_owned(),
            ));
        }
        if let Some(chunk) = buf.get(..n) {
            writer.write_all(chunk)?;
        }
        *remaining_budget -= n_u64;
        copied = copied
            .checked_add(n_u64)
            .ok_or_else(|| CoreError::Extraction("extracted byte count overflow".to_owned()))?;
    }

    Ok(copied)
}

fn extract_tar_reader<R: Read>(
    reader: R,
    output_dir: &Path,
    cfg: &StreamExtractConfig,
) -> Result<(Vec<PathBuf>, u64), CoreError> {
    fs::create_dir_all(output_dir)?;

    let mut archive = Archive::new(reader);
    let mut extracted_files = Vec::new();
    let mut total_bytes = 0u64;
    let mut remaining_budget = cfg.max_extracted_bytes;
    let mut entry_count = 0usize;

    let entries = archive
        .entries()
        .map_err(|e| CoreError::Extraction(format!("failed reading tar stream: {e}")))?;

    for entry_res in entries {
        entry_count += 1;
        if entry_count > cfg.max_entries {
            return Err(CoreError::Extraction(format!(
                "archive exceeds maximum allowed entry count ({})",
                cfg.max_entries
            )));
        }

        let mut entry = entry_res
            .map_err(|e| CoreError::Extraction(format!("corrupt tar entry header: {e}")))?;
        let entry_type = entry.header().entry_type();

        // Reject links and special device nodes fail-closed to prevent Tar-Slip symlink escapes.
        if matches!(
            entry_type,
            EntryType::Symlink
                | EntryType::Link
                | EntryType::Char
                | EntryType::Block
                | EntryType::Fifo
        ) {
            return Err(CoreError::PathTraversal(format!(
                "rejected unsafe tar entry type {entry_type:?}"
            )));
        }

        let raw_path = entry
            .path()
            .map_err(|e| CoreError::Extraction(format!("invalid tar entry path: {e}")))?;
        let raw_path_str = raw_path.to_str().ok_or_else(|| {
            CoreError::PathTraversal("tar entry path is not valid UTF-8".to_owned())
        })?;

        // Tar archives frequently include a benign "." root directory entry.
        if raw_path_str == "." || raw_path_str == "./" {
            continue;
        }

        let safe_path = resolve_safe_output_path(output_dir, raw_path_str)?;
        ensure_no_symlink_components(output_dir, &safe_path)?;

        if entry_type.is_dir() {
            fs::create_dir_all(&safe_path)?;
        } else if entry_type.is_file() {
            if let Some(parent) = safe_path.parent() {
                fs::create_dir_all(parent)?;
                ensure_no_symlink_components(output_dir, parent)?;
            }
            let written = {
                let mut out_file = File::create(&safe_path)?;
                match copy_bounded(&mut entry, &mut out_file, &mut remaining_budget) {
                    Ok(n) => {
                        out_file.sync_data()?;
                        Ok(n)
                    }
                    Err(err) => {
                        drop(out_file);
                        let _ = fs::remove_file(&safe_path);
                        Err(err)
                    }
                }
            }?;
            total_bytes = total_bytes.checked_add(written).ok_or_else(|| {
                CoreError::Extraction("total extracted bytes overflow".to_owned())
            })?;
            extracted_files.push(safe_path);
        }
        // Ignore non-filesystem PAX/GNU metadata headers handled internally by `tar`.
    }

    Ok((extracted_files, total_bytes))
}

fn extract_single_reader<R: Read>(
    mut reader: R,
    output_dir: &Path,
    output_filename: &str,
    cfg: &StreamExtractConfig,
) -> Result<(Vec<PathBuf>, u64), CoreError> {
    fs::create_dir_all(output_dir)?;
    let safe_name = sanitize_filename(output_filename)?;
    let safe_path = resolve_safe_output_path(output_dir, &safe_name)?;
    ensure_no_symlink_components(output_dir, &safe_path)?;

    let mut remaining_budget = cfg.max_extracted_bytes;
    let written = {
        let mut out_file = File::create(&safe_path)?;
        match copy_bounded(&mut reader, &mut out_file, &mut remaining_budget) {
            Ok(n) => {
                out_file.sync_data()?;
                Ok(n)
            }
            Err(err) => {
                drop(out_file);
                let _ = fs::remove_file(&safe_path);
                Err(err)
            }
        }
    }?;

    Ok((vec![safe_path], written))
}

/// Extracts a streaming reader (`tar`, `tar.gz`, `tar.zst`, `gz`, or `zst`) directly into `output_dir`.
pub fn extract_from_reader<R: Read>(
    reader: R,
    format: StreamFormat,
    output_dir: &Path,
    source_filename: &str,
    cfg: &StreamExtractConfig,
) -> Result<(Vec<PathBuf>, u64), CoreError> {
    match format {
        StreamFormat::Tar => extract_tar_reader(reader, output_dir, cfg),
        StreamFormat::TarGz => {
            let gz = GzDecoder::new(reader);
            extract_tar_reader(gz, output_dir, cfg)
        }
        StreamFormat::TarZst => {
            let zst = StreamingDecoder::new(reader)
                .map_err(|e| CoreError::Extraction(format!("invalid zstd stream header: {e}")))?;
            extract_tar_reader(zst, output_dir, cfg)
        }
        StreamFormat::Gz => {
            let gz = GzDecoder::new(reader);
            let out_name = StreamFormat::strip_single_file_suffix(source_filename);
            extract_single_reader(gz, output_dir, &out_name, cfg)
        }
        StreamFormat::Zst => {
            let zst = StreamingDecoder::new(reader)
                .map_err(|e| CoreError::Extraction(format!("invalid zstd stream header: {e}")))?;
            let out_name = StreamFormat::strip_single_file_suffix(source_filename);
            extract_single_reader(zst, output_dir, &out_name, cfg)
        }
    }
}

/// Downloads and extracts a remote stream in-memory using a priority-ordered sliding window.
///
/// The compressed archive is never written to disk; only extracted output files touch storage.
#[allow(clippy::too_many_arguments)]
pub async fn stream_extract_from_http(
    http: &HttpClient,
    meta: &RemoteMetadata,
    headers: &[(String, String)],
    source_filename: &str,
    format: StreamFormat,
    output_dir: PathBuf,
    cfg: StreamExtractConfig,
    pacer: Option<Arc<TokenBucketPacer>>,
    mut cancel: watch::Receiver<bool>,
) -> Result<ExtractionReport, CoreError> {
    let channel_cap = (cfg.window_concurrency.max(1) * 4).clamp(4, 32);
    let (tx, rx) = mpsc::channel::<Result<Bytes, CoreError>>(channel_cap);

    let extract_dir = output_dir.clone();
    let src_name = source_filename.to_owned();
    let extract_cfg = cfg.clone();
    let extractor_handle = tokio::task::spawn_blocking(move || {
        let reader = ChannelReader::new(rx);
        extract_from_reader(reader, format, &extract_dir, &src_name, &extract_cfg)
    });

    let producer_res: Result<u64, CoreError> = if meta.accepts_ranges
        && let Some(total_len) = meta.content_length
        && total_len > 0
    {
        feed_sliding_window(
            http,
            &meta.final_url,
            headers,
            total_len,
            &cfg,
            pacer,
            &mut cancel,
            &tx,
        )
        .await
    } else {
        feed_single_stream(http, &meta.final_url, headers, pacer, &mut cancel, &tx).await
    };

    // Signal EOF to the blocking extractor before joining it.
    drop(tx);

    let extract_join = extractor_handle
        .await
        .map_err(|e| CoreError::Extraction(format!("extractor worker panicked: {e}")))?;

    let compressed_bytes = producer_res?;
    let (extracted_files, total_extracted_bytes) = extract_join?;

    Ok(ExtractionReport {
        format,
        extracted_files,
        total_extracted_bytes,
        compressed_bytes,
    })
}

async fn wait_for_cancel_true(cancel: &mut watch::Receiver<bool>) {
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

async fn feed_single_stream(
    http: &HttpClient,
    url: &str,
    headers: &[(String, String)],
    pacer: Option<Arc<TokenBucketPacer>>,
    cancel: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<Bytes, CoreError>>,
) -> Result<u64, CoreError> {
    let start = std::time::Instant::now();
    let mut stream = tokio::select! {
        biased;
        _ = wait_for_cancel_true(cancel) => return Err(CoreError::Cancelled),
        res = http.open_range_stream(url, headers, None) => res?,
    };
    if let Some(ref p) = pacer {
        p.record_rtt(start.elapsed());
    }

    let mut total = 0u64;
    loop {
        let item = tokio::select! {
            biased;
            _ = wait_for_cancel_true(cancel) => return Err(CoreError::Cancelled),
            next = stream.next() => next,
        };
        let Some(chunk_res) = item else {
            break;
        };
        let chunk = chunk_res?;
        if chunk.is_empty() {
            continue;
        }
        if let Some(ref p) = pacer
            && !p.acquire(chunk.len(), cancel).await
        {
            return Err(CoreError::Cancelled);
        }
        total = total.saturating_add(chunk.len() as u64);
        if tx.send(Ok(chunk)).await.is_err() {
            // Extractor exited early (e.g. Tar-Slip rejection or decompression error).
            break;
        }
    }
    Ok(total)
}

#[allow(clippy::too_many_arguments)]
async fn feed_sliding_window(
    http: &HttpClient,
    url: &str,
    headers: &[(String, String)],
    total_len: u64,
    cfg: &StreamExtractConfig,
    pacer: Option<Arc<TokenBucketPacer>>,
    cancel: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<Bytes, CoreError>>,
) -> Result<u64, CoreError> {
    let chunk_size = cfg.window_chunk_bytes.max(16 * 1024);
    let max_in_flight = cfg.window_concurrency.clamp(1, 8);

    let mut next_offset = 0u64;
    let mut in_flight: std::collections::VecDeque<
        tokio::task::JoinHandle<Result<Bytes, CoreError>>,
    > = std::collections::VecDeque::with_capacity(max_in_flight);

    let cancel_template = cancel.clone();
    let spawn_chunk = |range: ByteRange| {
        let http = http.clone();
        let url = url.to_owned();
        let headers = headers.to_vec();
        let pacer = pacer.clone();
        let mut cancel_rx = cancel_template.clone();

        tokio::spawn(async move {
            let start = std::time::Instant::now();
            let mut stream = tokio::select! {
                biased;
                _ = wait_for_cancel_true(&mut cancel_rx) => return Err(CoreError::Cancelled),
                res = http.open_range_stream(&url, &headers, Some(range)) => res?,
            };
            if let Some(ref p) = pacer {
                p.record_rtt(start.elapsed());
            }

            let expected_len = usize::try_from(range.len())
                .map_err(|_| CoreError::Extraction("window chunk exceeds usize".to_owned()))?;
            let mut buf = Vec::with_capacity(expected_len);

            loop {
                let next_item = tokio::select! {
                    biased;
                    _ = wait_for_cancel_true(&mut cancel_rx) => return Err(CoreError::Cancelled),
                    item = stream.next() => item,
                };
                let Some(item) = next_item else {
                    break;
                };
                let chunk = item?;
                if chunk.is_empty() {
                    continue;
                }
                if let Some(ref p) = pacer
                    && !p.acquire(chunk.len(), &mut cancel_rx).await
                {
                    return Err(CoreError::Cancelled);
                }
                let remaining = expected_len.saturating_sub(buf.len());
                if remaining == 0 {
                    break;
                }
                let take = chunk.len().min(remaining);
                if let Some(piece) = chunk.get(..take) {
                    buf.extend_from_slice(piece);
                }
                if buf.len() >= expected_len {
                    break;
                }
            }

            if buf.len() < expected_len {
                return Err(CoreError::Http(format!(
                    "truncated sliding-window chunk: expected {expected_len} bytes, got {}",
                    buf.len()
                )));
            }
            Ok(Bytes::from(buf))
        })
    };

    // Prime initial sliding window up to `max_in_flight`.
    while next_offset < total_len && in_flight.len() < max_in_flight {
        let end = next_offset.saturating_add(chunk_size).min(total_len);
        let range = ByteRange::new(next_offset, end)?;
        in_flight.push_back(spawn_chunk(range));
        next_offset = end;
    }

    let mut total_fed = 0u64;
    while let Some(mut front_task) = in_flight.pop_front() {
        let join_res = tokio::select! {
            biased;
            _ = wait_for_cancel_true(cancel) => {
                front_task.abort();
                for task in in_flight {
                    task.abort();
                }
                return Err(CoreError::Cancelled);
            }
            res = &mut front_task => res,
        };

        let chunk = match join_res {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(err)) => {
                for task in in_flight {
                    task.abort();
                }
                return Err(err);
            }
            Err(join_err) => {
                for task in in_flight {
                    task.abort();
                }
                return Err(CoreError::Extraction(format!(
                    "sliding window fetch panicked: {join_err}"
                )));
            }
        };

        // Keep window full strictly ahead of the extraction frontier.
        while next_offset < total_len && in_flight.len() < max_in_flight {
            let end = next_offset.saturating_add(chunk_size).min(total_len);
            let range = ByteRange::new(next_offset, end)?;
            in_flight.push_back(spawn_chunk(range));
            next_offset = end;
        }

        total_fed = total_fed.saturating_add(chunk.len() as u64);
        if tx.send(Ok(chunk)).await.is_err() {
            for task in in_flight {
                task.abort();
            }
            break;
        }
    }

    Ok(total_fed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use tempfile::tempdir;

    /// Wraps raw uncompressed bytes in a valid RFC 8878 Zstandard frame (Raw_Block) for testing.
    fn encode_zstd_raw_frame(payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        // Zstd magic number (little-endian 0xFD2FB528)
        out.extend_from_slice(&0xFD2F_B528u32.to_le_bytes());
        // Frame_Header_Descriptor: Single_Segment_Flag=1 (bit 5), FCS_Field_Size=0 (1-byte if <=255,
        // or use FCS_Field_Size=2 (4-byte content size): bits 7..6 = 0b10 -> 0xA0).
        out.push(0xA0);
        out.extend_from_slice(&(payload.len() as u32).to_le_bytes());

        // Emit raw blocks (max 128 KiB - 1 per block)
        let mut offset = 0usize;
        loop {
            let remaining = payload.len() - offset;
            let block_len = remaining.min(65_535);
            let is_last = offset + block_len == payload.len();
            // Block_Header (3 bytes LE): Last_Block (bit 0) | Block_Type=0 (Raw, bits 2..1) | Block_Size (bits 23..3)
            let header: u32 = ((block_len as u32) << 3) | u32::from(is_last);
            out.push((header & 0xFF) as u8);
            out.push(((header >> 8) & 0xFF) as u8);
            out.push(((header >> 16) & 0xFF) as u8);
            out.extend_from_slice(&payload[offset..offset + block_len]);
            offset += block_len;
            if is_last {
                break;
            }
        }
        out
    }

    fn build_tar_bytes(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut builder = tar::Builder::new(Vec::new());
        for &(path, data) in entries {
            let mut header = tar::Header::new_gnu();
            header.set_size(data.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder.append_data(&mut header, path, data).unwrap();
        }
        builder.into_inner().unwrap()
    }

    #[test]
    fn extracts_tar_gz_and_tar_zst_in_memory() {
        let raw_tar = build_tar_bytes(&[
            ("app/bin/hello.txt", b"hello betterfdm"),
            ("app/README.md", b"streaming extraction works"),
        ]);

        // .tar.gz
        let mut gz_enc = GzEncoder::new(Vec::new(), Compression::fast());
        gz_enc.write_all(&raw_tar).unwrap();
        let tar_gz = gz_enc.finish().unwrap();

        let dir_gz = tempdir().unwrap();
        let (files, bytes) = extract_from_reader(
            io::Cursor::new(tar_gz),
            StreamFormat::TarGz,
            dir_gz.path(),
            "release.tar.gz",
            &StreamExtractConfig::default(),
        )
        .unwrap();
        assert_eq!(files.len(), 2);
        assert_eq!(bytes, 15 + 26);
        assert_eq!(
            fs::read(dir_gz.path().join("app/bin/hello.txt")).unwrap(),
            b"hello betterfdm"
        );

        // .tar.zst
        let tar_zst = encode_zstd_raw_frame(&raw_tar);
        let dir_zst = tempdir().unwrap();
        let (files_zst, bytes_zst) = extract_from_reader(
            io::Cursor::new(tar_zst),
            StreamFormat::TarZst,
            dir_zst.path(),
            "release.tar.zst",
            &StreamExtractConfig::default(),
        )
        .unwrap();
        assert_eq!(files_zst.len(), 2);
        assert_eq!(bytes_zst, 15 + 26);
        assert_eq!(
            fs::read(dir_zst.path().join("app/README.md")).unwrap(),
            b"streaming extraction works"
        );
    }

    #[test]
    fn tar_slip_and_symlink_entries_are_rejected() {
        // Craft a malicious tar with "../escape.txt" by writing raw header bytes directly.
        let mut raw_header = [0u8; 512];
        let malicious_name = b"../escape.txt";
        raw_header[..malicious_name.len()].copy_from_slice(malicious_name);
        raw_header[100..107].copy_from_slice(b"0000644");
        raw_header[124..135].copy_from_slice(b"00000000004"); // 4 bytes
        raw_header[136..147].copy_from_slice(b"00000000000");
        raw_header[156] = b'0'; // regular file
        // Compute tar checksum with spaces in [148..156]
        raw_header[148..156].fill(b' ');
        let sum: u32 = raw_header.iter().map(|&b| u32::from(b)).sum();
        let cksum_str = format!("{sum:06o}\0 ");
        raw_header[148..156].copy_from_slice(cksum_str.as_bytes());

        let mut evil_tar = Vec::new();
        evil_tar.extend_from_slice(&raw_header);
        let mut data_block = [0u8; 512];
        data_block[..4].copy_from_slice(b"pwn!");
        evil_tar.extend_from_slice(&data_block);
        evil_tar.extend_from_slice(&[0u8; 1024]);

        let dir = tempdir().unwrap();
        let err = extract_from_reader(
            io::Cursor::new(evil_tar),
            StreamFormat::Tar,
            dir.path(),
            "evil.tar",
            &StreamExtractConfig::default(),
        )
        .unwrap_err();
        assert!(matches!(err, CoreError::PathTraversal(_)));

        // Also reject symlink entries inside tar archives.
        let mut builder = tar::Builder::new(Vec::new());
        let mut sym_header = tar::Header::new_gnu();
        sym_header.set_entry_type(EntryType::Symlink);
        sym_header.set_size(0);
        sym_header.set_mode(0o777);
        sym_header.set_cksum();
        builder
            .append_link(&mut sym_header, "link_out", "/etc/passwd")
            .unwrap();
        let sym_tar = builder.into_inner().unwrap();

        let err2 = extract_from_reader(
            io::Cursor::new(sym_tar),
            StreamFormat::Tar,
            dir.path(),
            "sym.tar",
            &StreamExtractConfig::default(),
        )
        .unwrap_err();
        assert!(matches!(err2, CoreError::PathTraversal(_)));
    }
}
