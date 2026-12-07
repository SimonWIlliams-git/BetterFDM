use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use flate2::read::DeflateDecoder;
use futures_util::StreamExt;
use tokio::sync::{mpsc, watch};

use crate::congestion::TokenBucketPacer;
use crate::error::CoreError;
use crate::protocol::HttpClient;
use crate::security::{filter_headers_for_target, resolve_safe_output_path};
use crate::types::ByteRange;

const EOCD_SIG: u32 = 0x0605_4b50;
const ZIP64_EOCD_LOCATOR_SIG: u32 = 0x0706_4b50;
const ZIP64_EOCD_SIG: u32 = 0x0606_4b50;
const CD_HEADER_SIG: u32 = 0x0201_4b50;
const LFH_SIG: u32 = 0x0403_4b50;

const EOCD_MIN_LEN: usize = 22;
const ZIP64_LOCATOR_LEN: usize = 20;
const ZIP64_EOCD_MIN_LEN: usize = 56;
const CD_HEADER_FIXED_LEN: usize = 46;
const LFH_FIXED_LEN: usize = 30;
const MAX_EOCD_TAIL_BYTES: u64 = 65_557; // 22 + 65535 max ZIP comment
const MAX_CENTRAL_DIRECTORY_BYTES: u64 = 64 * 1024 * 1024;
const MAX_ZIP_ENTRIES: usize = 200_000;
const DEFAULT_MAX_EXTRACTED_BYTES: u64 = 16 * 1024 * 1024 * 1024;
const LFH_SPECULATIVE_EXTRA_BYTES: u64 = 1024;
/// Entries up to 8 MiB compressed use the 1-RTT speculative fetch; larger entries stream over
/// a bounded channel so RAM stays strictly capped regardless of entry size.
const SPECULATIVE_INLINE_MAX_BYTES: u64 = 8 * 1024 * 1024;

/// Metadata for a single file or directory discovered in a remote ZIP Central Directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteZipEntry {
    pub name: String,
    pub compression_method: u16,
    pub crc32: u32,
    pub compressed_size: u64,
    pub uncompressed_size: u64,
    pub local_header_offset: u64,
    pub is_dir: bool,
    pub is_symlink: bool,
}

/// Summary of files extracted from a remote ZIP archive via HTTP `Range`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteZipReport {
    pub extracted_files: Vec<PathBuf>,
    pub total_extracted_bytes: u64,
    pub range_bytes_fetched: u64,
}

/// Remote ZIP reader that fetches only the tail Central Directory and requested entries via `Range`.
pub struct RemoteZipArchive {
    http: HttpClient,
    url: String,
    headers: Vec<(String, String)>,
    total_archive_bytes: u64,
    entries: Vec<RemoteZipEntry>,
    metadata_bytes_fetched: u64,
}

impl RemoteZipArchive {
    /// Probes the remote URL, reads its ZIP Central Directory from the final <= 64 KiB, and indexes entries.
    pub async fn open(
        http: &HttpClient,
        url: &str,
        headers: &[(String, String)],
    ) -> Result<Self, CoreError> {
        let meta = http.probe(url, headers).await?;
        let effective_headers = filter_headers_for_target(url, &meta.final_url, headers);
        if !meta.accepts_ranges {
            return Err(CoreError::Extraction(
                "remote server does not support HTTP Range requests for Remote ZIP".to_owned(),
            ));
        }
        let total_len = meta.content_length.ok_or_else(|| {
            CoreError::Extraction("remote ZIP server did not provide Content-Length".to_owned())
        })?;
        if total_len < EOCD_MIN_LEN as u64 {
            return Err(CoreError::Extraction(format!(
                "remote payload too small ({total_len} bytes) to be a valid ZIP archive"
            )));
        }

        let tail_len = usize::try_from(total_len.min(MAX_EOCD_TAIL_BYTES))
            .unwrap_or(MAX_EOCD_TAIL_BYTES as usize);
        let tail_offset = total_len - tail_len as u64;
        let tail = http
            .fetch_sample(&meta.final_url, &effective_headers, tail_offset, tail_len)
            .await?;
        let mut fetched = tail.len() as u64;

        let eocd = locate_eocd(&tail)?;
        let (cd_offset, cd_size, entry_count) = if eocd.needs_zip64() {
            let loc_pos = eocd
                .eocd_pos
                .checked_sub(ZIP64_LOCATOR_LEN)
                .ok_or_else(|| {
                    CoreError::Extraction(
                        "ZIP64 indicator set but ZIP64 locator missing".to_owned(),
                    )
                })?;
            let loc_slice = tail.get(loc_pos..eocd.eocd_pos).ok_or_else(|| {
                CoreError::Extraction("ZIP64 locator slice out of bounds".to_owned())
            })?;
            let zip64_eocd_offset = parse_zip64_locator(loc_slice)?;
            let zip64_end = zip64_eocd_offset
                .checked_add(ZIP64_EOCD_MIN_LEN as u64)
                .ok_or_else(|| CoreError::Extraction("ZIP64 EOCD offset overflow".to_owned()))?;
            if zip64_end > total_len {
                return Err(CoreError::Extraction(
                    "ZIP64 EOCD offset exceeds remote file size".to_owned(),
                ));
            }
            let z64_bytes = if zip64_eocd_offset >= tail_offset {
                let rel = usize::try_from(zip64_eocd_offset - tail_offset).map_err(|_| {
                    CoreError::Extraction("ZIP64 relative offset overflow".to_owned())
                })?;
                tail.get(rel..rel + ZIP64_EOCD_MIN_LEN)
                    .ok_or_else(|| {
                        CoreError::Extraction("ZIP64 EOCD slice out of bounds".to_owned())
                    })?
                    .to_vec()
            } else {
                let fetched_z64 = http
                    .fetch_sample(
                        &meta.final_url,
                        &effective_headers,
                        zip64_eocd_offset,
                        ZIP64_EOCD_MIN_LEN,
                    )
                    .await?;
                fetched = fetched.saturating_add(fetched_z64.len() as u64);
                fetched_z64
            };
            parse_zip64_eocd(&z64_bytes)?
        } else {
            (
                u64::from(eocd.cd_offset),
                u64::from(eocd.cd_size),
                u64::from(eocd.total_entries),
            )
        };

        if cd_size > MAX_CENTRAL_DIRECTORY_BYTES {
            return Err(CoreError::Extraction(format!(
                "ZIP Central Directory too large ({cd_size} bytes)"
            )));
        }
        if entry_count > MAX_ZIP_ENTRIES as u64 {
            return Err(CoreError::Extraction(format!(
                "ZIP contains too many entries ({entry_count})"
            )));
        }
        let cd_end = cd_offset.checked_add(cd_size).ok_or_else(|| {
            CoreError::Extraction("ZIP Central Directory range overflow".to_owned())
        })?;
        if cd_end > total_len {
            return Err(CoreError::Extraction(
                "ZIP Central Directory extends past end of archive".to_owned(),
            ));
        }

        let cd_bytes = if cd_offset >= tail_offset && cd_end <= total_len {
            let start = usize::try_from(cd_offset - tail_offset)
                .map_err(|_| CoreError::Extraction("CD slice start overflow".to_owned()))?;
            let end = usize::try_from(cd_end - tail_offset)
                .map_err(|_| CoreError::Extraction("CD slice end overflow".to_owned()))?;
            tail.get(start..end)
                .ok_or_else(|| {
                    CoreError::Extraction("ZIP Central Directory slice out of bounds".to_owned())
                })?
                .to_vec()
        } else {
            let cd_len = usize::try_from(cd_size)
                .map_err(|_| CoreError::Extraction("CD size exceeds usize".to_owned()))?;
            let fetched_cd = http
                .fetch_sample(&meta.final_url, &effective_headers, cd_offset, cd_len)
                .await?;
            fetched = fetched.saturating_add(fetched_cd.len() as u64);
            fetched_cd
        };

        let entries = parse_central_directory(&cd_bytes, entry_count as usize, total_len)?;

        Ok(Self {
            http: http.clone(),
            url: meta.final_url,
            headers: effective_headers,
            total_archive_bytes: total_len,
            entries,
            metadata_bytes_fetched: fetched,
        })
    }

    /// Returns all entries discovered in the remote ZIP Central Directory.
    #[must_use]
    pub fn entries(&self) -> &[RemoteZipEntry] {
        &self.entries
    }

    /// Total bytes fetched over HTTP `Range` so far just to index the Central Directory.
    #[must_use]
    pub const fn metadata_bytes_fetched(&self) -> u64 {
        self.metadata_bytes_fetched
    }

    /// Extracts all entries matching `predicate` into `output_dir` via targeted HTTP `Range` fetches.
    pub async fn extract_matching<F>(
        &self,
        output_dir: &Path,
        mut predicate: F,
        max_extracted_bytes: Option<u64>,
        pacer: Option<Arc<TokenBucketPacer>>,
        mut cancel: watch::Receiver<bool>,
    ) -> Result<RemoteZipReport, CoreError>
    where
        F: FnMut(&RemoteZipEntry) -> bool,
    {
        fs::create_dir_all(output_dir)?;

        let mut remaining_budget = max_extracted_bytes.unwrap_or(DEFAULT_MAX_EXTRACTED_BYTES);
        let mut extracted_files = Vec::new();
        let mut total_extracted_bytes = 0u64;
        let mut range_bytes_fetched = self.metadata_bytes_fetched;

        for entry in &self.entries {
            if *cancel.borrow() {
                return Err(CoreError::Cancelled);
            }
            if !predicate(entry) {
                continue;
            }
            if entry.is_symlink {
                return Err(CoreError::PathTraversal(format!(
                    "rejected symlink entry inside ZIP archive: {:?}",
                    entry.name
                )));
            }

            let safe_path = resolve_safe_output_path(output_dir, &entry.name)?;
            ensure_no_symlink_components(output_dir, &safe_path)?;

            if entry.is_dir {
                fs::create_dir_all(&safe_path)?;
                continue;
            }

            if entry.uncompressed_size > remaining_budget {
                return Err(CoreError::Extraction(format!(
                    "ZIP entry {:?} exceeds extraction byte budget",
                    entry.name
                )));
            }

            if entry.compression_method != 0 && entry.compression_method != 8 {
                return Err(CoreError::Extraction(format!(
                    "unsupported ZIP compression method {} for {:?}",
                    entry.compression_method, entry.name
                )));
            }

            let (written, fetched_now) = if entry.compressed_size <= SPECULATIVE_INLINE_MAX_BYTES {
                let (compressed_data, fetched_now) = self.fetch_entry_payload(entry).await?;
                if let Some(ref p) = pacer
                    && !p.acquire(compressed_data.len(), &mut cancel).await
                {
                    return Err(CoreError::Cancelled);
                }

                let expected_uncompressed = entry.uncompressed_size;
                let expected_crc = entry.crc32;
                let method = entry.compression_method;
                let target_path = safe_path.clone();
                let base_dir = output_dir.to_path_buf();
                let entry_name = entry.name.clone();

                let written = tokio::task::spawn_blocking(move || -> Result<u64, CoreError> {
                    if let Some(parent) = target_path.parent() {
                        fs::create_dir_all(parent)?;
                        ensure_no_symlink_components(&base_dir, parent)?;
                    }
                    decompress_and_verify_reader(
                        io::Cursor::new(compressed_data),
                        method,
                        expected_uncompressed,
                        expected_crc,
                        &target_path,
                        &entry_name,
                    )
                })
                .await
                .map_err(|e| {
                    CoreError::Extraction(format!("ZIP extract worker panicked: {e}"))
                })??;
                (written, fetched_now)
            } else {
                self.stream_extract_large_entry(
                    entry,
                    output_dir,
                    &safe_path,
                    pacer.as_deref(),
                    &mut cancel,
                )
                .await?
            };

            range_bytes_fetched = range_bytes_fetched.saturating_add(fetched_now);
            remaining_budget = remaining_budget.saturating_sub(written);
            total_extracted_bytes =
                total_extracted_bytes.checked_add(written).ok_or_else(|| {
                    CoreError::Extraction("extracted byte counter overflow".to_owned())
                })?;
            extracted_files.push(safe_path);
        }

        Ok(RemoteZipReport {
            extracted_files,
            total_extracted_bytes,
            range_bytes_fetched,
        })
    }

    /// Extracts all entries in the remote ZIP archive into `output_dir`.
    pub async fn extract_all(
        &self,
        output_dir: &Path,
        pacer: Option<Arc<TokenBucketPacer>>,
        cancel: watch::Receiver<bool>,
    ) -> Result<RemoteZipReport, CoreError> {
        self.extract_matching(output_dir, |_| true, None, pacer, cancel)
            .await
    }

    async fn fetch_entry_payload(
        &self,
        entry: &RemoteZipEntry,
    ) -> Result<(Vec<u8>, u64), CoreError> {
        let lfh_start = entry.local_header_offset;
        let min_lfh_end = lfh_start
            .checked_add(LFH_FIXED_LEN as u64)
            .ok_or_else(|| CoreError::Extraction("ZIP LFH offset overflow".to_owned()))?;
        if min_lfh_end > self.total_archive_bytes {
            return Err(CoreError::Extraction(
                "ZIP Local File Header offset exceeds archive size".to_owned(),
            ));
        }

        let speculative_end = lfh_start
            .saturating_add(LFH_FIXED_LEN as u64)
            .saturating_add(entry.name.len() as u64)
            .saturating_add(LFH_SPECULATIVE_EXTRA_BYTES)
            .saturating_add(entry.compressed_size)
            .min(self.total_archive_bytes);

        let fetch_len = usize::try_from(speculative_end - lfh_start).map_err(|_| {
            CoreError::Extraction("ZIP entry compressed size exceeds usize".to_owned())
        })?;
        let chunk = self
            .http
            .fetch_sample(&self.url, &self.headers, lfh_start, fetch_len)
            .await?;
        let mut total_fetched = chunk.len() as u64;

        if chunk.len() < LFH_FIXED_LEN || read_u32_le(&chunk, 0) != LFH_SIG {
            return Err(CoreError::Extraction(format!(
                "invalid Local File Header signature for {:?}",
                entry.name
            )));
        }

        let lfh_name_len = usize::from(read_u16_le(&chunk, 26));
        let lfh_extra_len = usize::from(read_u16_le(&chunk, 28));
        let data_rel_offset = LFH_FIXED_LEN
            .checked_add(lfh_name_len)
            .and_then(|v| v.checked_add(lfh_extra_len))
            .ok_or_else(|| CoreError::Extraction("ZIP LFH header length overflow".to_owned()))?;

        let comp_len = usize::try_from(entry.compressed_size).map_err(|_| {
            CoreError::Extraction("ZIP entry compressed size exceeds usize".to_owned())
        })?;
        let data_abs_offset = lfh_start
            .checked_add(data_rel_offset as u64)
            .ok_or_else(|| CoreError::Extraction("ZIP entry data offset overflow".to_owned()))?;
        let data_abs_end = data_abs_offset
            .checked_add(entry.compressed_size)
            .ok_or_else(|| CoreError::Extraction("ZIP entry data end overflow".to_owned()))?;
        if data_abs_end > self.total_archive_bytes {
            return Err(CoreError::Extraction(format!(
                "ZIP entry {:?} payload extends past end of archive",
                entry.name
            )));
        }

        if let Some(rel_end) = data_rel_offset.checked_add(comp_len)
            && let Some(payload_slice) = chunk.get(data_rel_offset..rel_end)
        {
            return Ok((payload_slice.to_vec(), total_fetched));
        }

        // Fallback when Local File Header extra field exceeded speculative buffer.
        let payload = self
            .http
            .fetch_sample(&self.url, &self.headers, data_abs_offset, comp_len)
            .await?;
        total_fetched = total_fetched.saturating_add(payload.len() as u64);
        Ok((payload, total_fetched))
    }

    async fn stream_extract_large_entry(
        &self,
        entry: &RemoteZipEntry,
        output_dir: &Path,
        safe_path: &Path,
        pacer: Option<&TokenBucketPacer>,
        cancel: &mut watch::Receiver<bool>,
    ) -> Result<(u64, u64), CoreError> {
        let lfh_start = entry.local_header_offset;
        let min_lfh_end = lfh_start
            .checked_add(LFH_FIXED_LEN as u64)
            .ok_or_else(|| CoreError::Extraction("ZIP LFH offset overflow".to_owned()))?;
        if min_lfh_end > self.total_archive_bytes {
            return Err(CoreError::Extraction(
                "ZIP Local File Header offset exceeds archive size".to_owned(),
            ));
        }
        let lfh_hdr = self
            .http
            .fetch_sample(&self.url, &self.headers, lfh_start, LFH_FIXED_LEN)
            .await?;
        let mut total_fetched = lfh_hdr.len() as u64;
        if lfh_hdr.len() < LFH_FIXED_LEN || read_u32_le(&lfh_hdr, 0) != LFH_SIG {
            return Err(CoreError::Extraction(format!(
                "invalid Local File Header signature for {:?}",
                entry.name
            )));
        }

        let lfh_name_len = u64::from(read_u16_le(&lfh_hdr, 26));
        let lfh_extra_len = u64::from(read_u16_le(&lfh_hdr, 28));
        let data_abs_offset = lfh_start
            .checked_add(LFH_FIXED_LEN as u64)
            .and_then(|v| v.checked_add(lfh_name_len))
            .and_then(|v| v.checked_add(lfh_extra_len))
            .ok_or_else(|| CoreError::Extraction("ZIP entry data offset overflow".to_owned()))?;
        let data_abs_end = data_abs_offset
            .checked_add(entry.compressed_size)
            .ok_or_else(|| CoreError::Extraction("ZIP entry data end overflow".to_owned()))?;
        if data_abs_end > self.total_archive_bytes {
            return Err(CoreError::Extraction(format!(
                "ZIP entry {:?} payload extends past end of archive",
                entry.name
            )));
        }

        let (tx, rx) = mpsc::channel::<Result<Bytes, CoreError>>(8);
        let expected_uncompressed = entry.uncompressed_size;
        let expected_crc = entry.crc32;
        let method = entry.compression_method;
        let target_path = safe_path.to_path_buf();
        let base_dir = output_dir.to_path_buf();
        let entry_name = entry.name.clone();

        let worker = tokio::task::spawn_blocking(move || -> Result<u64, CoreError> {
            if let Some(parent) = target_path.parent() {
                fs::create_dir_all(parent)?;
                ensure_no_symlink_components(&base_dir, parent)?;
            }
            decompress_and_verify_reader(
                ZipChannelReader::new(rx),
                method,
                expected_uncompressed,
                expected_crc,
                &target_path,
                &entry_name,
            )
        });

        let range = ByteRange::new(data_abs_offset, data_abs_end)?;
        let mut stream = self
            .http
            .open_range_stream(&self.url, &self.headers, Some(range))
            .await?;
        let mut remaining = entry.compressed_size;
        let mut stream_err: Option<CoreError> = None;

        while remaining > 0 {
            if *cancel.borrow() {
                stream_err = Some(CoreError::Cancelled);
                break;
            }
            match stream.next().await {
                Some(Ok(chunk)) => {
                    if chunk.is_empty() {
                        continue;
                    }
                    let take = usize::try_from(remaining.min(chunk.len() as u64)).unwrap_or(0);
                    let piece = chunk.slice(..take);
                    if let Some(p) = pacer
                        && !p.acquire(piece.len(), cancel).await
                    {
                        stream_err = Some(CoreError::Cancelled);
                        break;
                    }
                    total_fetched = total_fetched.saturating_add(piece.len() as u64);
                    remaining -= piece.len() as u64;
                    if tx.send(Ok(piece)).await.is_err() {
                        break;
                    }
                }
                Some(Err(err)) => {
                    let _ = tx.send(Err(CoreError::Http(err.to_string()))).await;
                    stream_err = Some(err);
                    break;
                }
                None => {
                    stream_err = Some(CoreError::Extraction(format!(
                        "truncated remote ZIP stream for {:?}",
                        entry.name
                    )));
                    break;
                }
            }
        }
        drop(tx);
        let worker_res = worker
            .await
            .map_err(|e| CoreError::Extraction(format!("ZIP extract worker panicked: {e}")))?;

        if let Some(err) = stream_err {
            return Err(err);
        }
        let written = worker_res?;
        Ok((written, total_fetched))
    }
}

struct ZipChannelReader {
    rx: mpsc::Receiver<Result<Bytes, CoreError>>,
    current: Bytes,
    pos: usize,
    eof: bool,
}

impl ZipChannelReader {
    fn new(rx: mpsc::Receiver<Result<Bytes, CoreError>>) -> Self {
        Self {
            rx,
            current: Bytes::new(),
            pos: 0,
            eof: false,
        }
    }
}

impl Read for ZipChannelReader {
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

fn decompress_and_verify_reader<R: Read>(
    mut reader: R,
    method: u16,
    expected_uncompressed: u64,
    expected_crc: u32,
    target_path: &Path,
    entry_name: &str,
) -> Result<u64, CoreError> {
    let write_res: Result<(u64, u32), CoreError> = (|| {
        let mut file = File::create(target_path)?;
        let mut crc = Crc32::new();
        let mut total_written = 0u64;
        let mut buf = [0u8; 64 * 1024];

        match method {
            0 => loop {
                let n = reader.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                let next_total = total_written
                    .checked_add(n as u64)
                    .ok_or_else(|| CoreError::Extraction("ZIP stored size overflow".to_owned()))?;
                if next_total > expected_uncompressed {
                    return Err(CoreError::Extraction(format!(
                        "stored ZIP entry {entry_name:?} exceeded declared size {expected_uncompressed}"
                    )));
                }
                if let Some(chunk) = buf.get(..n) {
                    crc.update(chunk);
                    file.write_all(chunk)?;
                }
                total_written = next_total;
            },
            8 => {
                let mut decoder = DeflateDecoder::new(reader);
                loop {
                    let n = decoder.read(&mut buf)?;
                    if n == 0 {
                        break;
                    }
                    let next_total = total_written.checked_add(n as u64).ok_or_else(|| {
                        CoreError::Extraction("ZIP decompressed size overflow".to_owned())
                    })?;
                    if next_total > expected_uncompressed {
                        return Err(CoreError::Extraction(format!(
                            "ZIP entry {entry_name:?} expanded past declared size {expected_uncompressed} (possible Zip bomb)"
                        )));
                    }
                    if let Some(chunk) = buf.get(..n) {
                        crc.update(chunk);
                        file.write_all(chunk)?;
                    }
                    total_written = next_total;
                }
            }
            other => {
                return Err(CoreError::Extraction(format!(
                    "unsupported ZIP compression method {other}"
                )));
            }
        }

        if total_written != expected_uncompressed {
            return Err(CoreError::Extraction(format!(
                "ZIP entry {entry_name:?} size mismatch: expected {expected_uncompressed}, got {total_written}"
            )));
        }

        let actual_crc = crc.finalize();
        if actual_crc != expected_crc {
            return Err(CoreError::Extraction(format!(
                "CRC-32 mismatch for ZIP entry {entry_name:?}: expected {expected_crc:#010x}, got {actual_crc:#010x}"
            )));
        }

        file.sync_data()?;
        Ok((total_written, actual_crc))
    })();

    // `file` is guaranteed to be closed/dropped before removal (critical on Windows!).
    match write_res {
        Ok((written, _)) => Ok(written),
        Err(err) => {
            let _ = fs::remove_file(target_path);
            Err(err)
        }
    }
}

#[derive(Debug)]
struct EocdRecord {
    eocd_pos: usize,
    total_entries: u16,
    cd_size: u32,
    cd_offset: u32,
}

impl EocdRecord {
    const fn needs_zip64(&self) -> bool {
        self.total_entries == u16::MAX || self.cd_size == u32::MAX || self.cd_offset == u32::MAX
    }
}

fn locate_eocd(tail: &[u8]) -> Result<EocdRecord, CoreError> {
    if tail.len() < EOCD_MIN_LEN {
        return Err(CoreError::Extraction(
            "buffer too small to contain ZIP EOCD".to_owned(),
        ));
    }
    let max_start = tail.len() - EOCD_MIN_LEN;
    for pos in (0..=max_start).rev() {
        if read_u32_le(tail, pos) == EOCD_SIG {
            let comment_len = usize::from(read_u16_le(tail, pos + 20));
            if pos + EOCD_MIN_LEN + comment_len == tail.len() {
                return Ok(EocdRecord {
                    eocd_pos: pos,
                    total_entries: read_u16_le(tail, pos + 10),
                    cd_size: read_u32_le(tail, pos + 12),
                    cd_offset: read_u32_le(tail, pos + 16),
                });
            }
        }
    }
    Err(CoreError::Extraction(
        "ZIP End of Central Directory signature not found".to_owned(),
    ))
}

fn parse_zip64_locator(slice: &[u8]) -> Result<u64, CoreError> {
    if slice.len() < ZIP64_LOCATOR_LEN || read_u32_le(slice, 0) != ZIP64_EOCD_LOCATOR_SIG {
        return Err(CoreError::Extraction(
            "invalid ZIP64 EOCD locator signature".to_owned(),
        ));
    }
    Ok(read_u64_le(slice, 8))
}

fn parse_zip64_eocd(slice: &[u8]) -> Result<(u64, u64, u64), CoreError> {
    if slice.len() < ZIP64_EOCD_MIN_LEN || read_u32_le(slice, 0) != ZIP64_EOCD_SIG {
        return Err(CoreError::Extraction(
            "invalid ZIP64 EOCD record signature".to_owned(),
        ));
    }
    let total_entries = read_u64_le(slice, 32);
    let cd_size = read_u64_le(slice, 40);
    let cd_offset = read_u64_le(slice, 48);
    Ok((cd_offset, cd_size, total_entries))
}

fn parse_central_directory(
    cd: &[u8],
    expected_entries: usize,
    total_archive_bytes: u64,
) -> Result<Vec<RemoteZipEntry>, CoreError> {
    let mut entries = Vec::with_capacity(expected_entries.min(4096));
    let mut pos = 0usize;

    while pos < cd.len() && entries.len() < expected_entries {
        if pos + CD_HEADER_FIXED_LEN > cd.len() {
            return Err(CoreError::Extraction(
                "truncated ZIP Central Directory header".to_owned(),
            ));
        }
        if read_u32_le(cd, pos) != CD_HEADER_SIG {
            return Err(CoreError::Extraction(
                "invalid ZIP Central Directory header signature".to_owned(),
            ));
        }

        let version_made_by = read_u16_le(cd, pos + 4);
        let compression_method = read_u16_le(cd, pos + 10);
        let crc32 = read_u32_le(cd, pos + 16);
        let comp_size_32 = read_u32_le(cd, pos + 20);
        let uncomp_size_32 = read_u32_le(cd, pos + 24);
        let name_len = usize::from(read_u16_le(cd, pos + 28));
        let extra_len = usize::from(read_u16_le(cd, pos + 30));
        let comment_len = usize::from(read_u16_le(cd, pos + 32));
        let external_attrs = read_u32_le(cd, pos + 38);
        let lfh_offset_32 = read_u32_le(cd, pos + 42);

        let name_start = pos + CD_HEADER_FIXED_LEN;
        let extra_start = name_start
            .checked_add(name_len)
            .ok_or_else(|| CoreError::Extraction("ZIP CD filename length overflow".to_owned()))?;
        let comment_start = extra_start
            .checked_add(extra_len)
            .ok_or_else(|| CoreError::Extraction("ZIP CD extra length overflow".to_owned()))?;
        let next_pos = comment_start
            .checked_add(comment_len)
            .ok_or_else(|| CoreError::Extraction("ZIP CD comment length overflow".to_owned()))?;
        if next_pos > cd.len() {
            return Err(CoreError::Extraction(
                "ZIP Central Directory entry extends past CD buffer".to_owned(),
            ));
        }

        let name_bytes = cd.get(name_start..extra_start).ok_or_else(|| {
            CoreError::Extraction("ZIP CD filename slice out of bounds".to_owned())
        })?;
        let name = std::str::from_utf8(name_bytes)
            .map_err(|_| {
                CoreError::PathTraversal("ZIP entry filename is not valid UTF-8".to_owned())
            })?
            .to_owned();

        let extra_slice = cd
            .get(extra_start..comment_start)
            .ok_or_else(|| CoreError::Extraction("ZIP CD extra slice out of bounds".to_owned()))?;
        let (uncompressed_size, compressed_size, local_header_offset) =
            resolve_zip64_extra(extra_slice, uncomp_size_32, comp_size_32, lfh_offset_32)?;

        if local_header_offset >= total_archive_bytes {
            return Err(CoreError::Extraction(format!(
                "ZIP entry {name:?} has out-of-bounds local header offset"
            )));
        }

        // Unix (3) and macOS/OSX (19) store POSIX mode bits in upper 16 bits of external_attrs.
        let is_posix = matches!(version_made_by >> 8, 3 | 19);
        let unix_mode = (external_attrs >> 16) & 0o170_000;
        let is_symlink = is_posix && unix_mode == 0o120_000;
        let is_dir = name.ends_with('/') || name.ends_with('\\');

        entries.push(RemoteZipEntry {
            name,
            compression_method,
            crc32,
            compressed_size,
            uncompressed_size,
            local_header_offset,
            is_dir,
            is_symlink,
        });

        pos = next_pos;
    }

    Ok(entries)
}

fn resolve_zip64_extra(
    extra: &[u8],
    uncomp_32: u32,
    comp_32: u32,
    lfh_32: u32,
) -> Result<(u64, u64, u64), CoreError> {
    let mut uncomp = u64::from(uncomp_32);
    let mut comp = u64::from(comp_32);
    let mut lfh = u64::from(lfh_32);

    if uncomp_32 != u32::MAX && comp_32 != u32::MAX && lfh_32 != u32::MAX {
        return Ok((uncomp, comp, lfh));
    }

    let mut pos = 0usize;
    while pos + 4 <= extra.len() {
        let header_id = read_u16_le(extra, pos);
        let data_size = usize::from(read_u16_le(extra, pos + 2));
        let data_start = pos + 4;
        let Some(data_end) = data_start.checked_add(data_size) else {
            break;
        };
        if data_end > extra.len() {
            break;
        }
        if header_id == 0x0001 {
            let mut cursor = data_start;
            if uncomp_32 == u32::MAX {
                if cursor + 8 > data_end {
                    return Err(CoreError::Extraction(
                        "truncated ZIP64 uncompressed size".to_owned(),
                    ));
                }
                uncomp = read_u64_le(extra, cursor);
                cursor += 8;
            }
            if comp_32 == u32::MAX {
                if cursor + 8 > data_end {
                    return Err(CoreError::Extraction(
                        "truncated ZIP64 compressed size".to_owned(),
                    ));
                }
                comp = read_u64_le(extra, cursor);
                cursor += 8;
            }
            if lfh_32 == u32::MAX {
                if cursor + 8 > data_end {
                    return Err(CoreError::Extraction(
                        "truncated ZIP64 local header offset".to_owned(),
                    ));
                }
                lfh = read_u64_le(extra, cursor);
            }
            return Ok((uncomp, comp, lfh));
        }
        pos = data_end;
    }

    Err(CoreError::Extraction(
        "ZIP64 sentinel present without matching ZIP64 extra field".to_owned(),
    ))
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

fn read_u16_le(buf: &[u8], offset: usize) -> u16 {
    buf.get(offset..offset + 2)
        .and_then(|s| <[u8; 2]>::try_from(s).ok())
        .map_or(0, u16::from_le_bytes)
}

fn read_u32_le(buf: &[u8], offset: usize) -> u32 {
    buf.get(offset..offset + 4)
        .and_then(|s| <[u8; 4]>::try_from(s).ok())
        .map_or(0, u32::from_le_bytes)
}

fn read_u64_le(buf: &[u8], offset: usize) -> u64 {
    buf.get(offset..offset + 8)
        .and_then(|s| <[u8; 8]>::try_from(s).ok())
        .map_or(0, u64::from_le_bytes)
}

#[allow(clippy::indexing_slicing)] // Compile-time const fn with strict `i < 256` loop bound.
const fn build_crc32_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

const CRC32_TABLE: [u32; 256] = build_crc32_table();

/// Table-accelerated pure-Rust IEEE 802.3 CRC-32 implementation for ZIP integrity verification.
struct Crc32 {
    state: u32,
}

impl Crc32 {
    const fn new() -> Self {
        Self { state: 0xFFFF_FFFF }
    }

    fn update(&mut self, bytes: &[u8]) {
        for &b in bytes {
            let idx = usize::from((self.state as u8) ^ b);
            let entry = CRC32_TABLE.get(idx).copied().unwrap_or(0);
            self.state = (self.state >> 8) ^ entry;
        }
    }

    const fn finalize(self) -> u32 {
        !self.state
    }
}

/// Builds a valid uncompressed/deflated ZIP archive in memory (used by unit & integration tests).
pub fn build_zip_archive(entries: &[(&str, &[u8], bool)]) -> Vec<u8> {
    use flate2::Compression;
    use flate2::write::DeflateEncoder;

    let mut out = Vec::new();
    let mut cd = Vec::new();

    for &(name, raw_data, deflate) in entries {
        let mut crc = Crc32::new();
        crc.update(raw_data);
        let crc_val = crc.finalize();

        let (method, payload): (u16, Vec<u8>) = if deflate {
            let mut enc = DeflateEncoder::new(Vec::new(), Compression::fast());
            enc.write_all(raw_data).expect("deflate write");
            (8, enc.finish().expect("deflate finish"))
        } else {
            (0, raw_data.to_vec())
        };

        let lfh_offset = out.len() as u32;
        let name_bytes = name.as_bytes();

        // Local File Header
        out.extend_from_slice(&LFH_SIG.to_le_bytes());
        out.extend_from_slice(&20u16.to_le_bytes()); // version needed
        out.extend_from_slice(&0u16.to_le_bytes()); // flags
        out.extend_from_slice(&method.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes()); // mod time
        out.extend_from_slice(&0u16.to_le_bytes()); // mod date
        out.extend_from_slice(&crc_val.to_le_bytes());
        out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        out.extend_from_slice(&(raw_data.len() as u32).to_le_bytes());
        out.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes()); // extra len
        out.extend_from_slice(name_bytes);
        out.extend_from_slice(&payload);

        // Central Directory Header
        cd.extend_from_slice(&CD_HEADER_SIG.to_le_bytes());
        cd.extend_from_slice(&((3u16 << 8) | 20u16).to_le_bytes()); // Unix + 2.0
        cd.extend_from_slice(&20u16.to_le_bytes());
        cd.extend_from_slice(&0u16.to_le_bytes());
        cd.extend_from_slice(&method.to_le_bytes());
        cd.extend_from_slice(&0u16.to_le_bytes());
        cd.extend_from_slice(&0u16.to_le_bytes());
        cd.extend_from_slice(&crc_val.to_le_bytes());
        cd.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        cd.extend_from_slice(&(raw_data.len() as u32).to_le_bytes());
        cd.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
        cd.extend_from_slice(&0u16.to_le_bytes()); // extra len
        cd.extend_from_slice(&0u16.to_le_bytes()); // comment len
        cd.extend_from_slice(&0u16.to_le_bytes()); // disk start
        cd.extend_from_slice(&0u16.to_le_bytes()); // internal attrs
        cd.extend_from_slice(&(0o100_644u32 << 16).to_le_bytes()); // regular file external attrs
        cd.extend_from_slice(&lfh_offset.to_le_bytes());
        cd.extend_from_slice(name_bytes);
    }

    let cd_offset = out.len() as u32;
    let cd_size = cd.len() as u32;
    out.extend_from_slice(&cd);

    // End of Central Directory
    out.extend_from_slice(&EOCD_SIG.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes()); // disk num
    out.extend_from_slice(&0u16.to_le_bytes()); // cd start disk
    out.extend_from_slice(&(entries.len() as u16).to_le_bytes());
    out.extend_from_slice(&(entries.len() as u16).to_le_bytes());
    out.extend_from_slice(&cd_size.to_le_bytes());
    out.extend_from_slice(&cd_offset.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes()); // comment len

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_eocd_and_central_directory_entries() {
        let zip_bytes = build_zip_archive(&[
            ("docs/readme.txt", b"hello zip world", false),
            ("bin/data.bin", &[0x5Au8; 4096], true),
        ]);
        let eocd = locate_eocd(&zip_bytes).unwrap();
        assert_eq!(eocd.total_entries, 2);
        let cd_start = eocd.cd_offset as usize;
        let cd_end = cd_start + eocd.cd_size as usize;
        let entries =
            parse_central_directory(&zip_bytes[cd_start..cd_end], 2, zip_bytes.len() as u64)
                .unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].name, "docs/readme.txt");
        assert_eq!(entries[0].compression_method, 0);
        assert_eq!(entries[1].name, "bin/data.bin");
        assert_eq!(entries[1].compression_method, 8);
        assert!(entries[1].compressed_size < entries[1].uncompressed_size);
    }

    #[test]
    fn crc32_matches_standard_check_vector() {
        let mut crc = Crc32::new();
        crc.update(b"123456789");
        assert_eq!(crc.finalize(), 0xCBF4_3926);
    }
}
