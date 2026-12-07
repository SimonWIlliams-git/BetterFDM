pub mod hash;

pub use hash::{ExpectedHash, FrontierHasher, encode_hex, hash_bytes_hex};

use std::ffi::OsString;
use std::fs::{File, OpenOptions};
use std::io::ErrorKind;
#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

use crate::error::CoreError;

/// Configuration for zero-merge positional disk I/O and bounded RAM buffering.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageConfig {
    pub buffer_pool_bytes: usize,
    pub write_chunk_bytes: usize,
    pub preallocate: bool,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            buffer_pool_bytes: 32 * 1024 * 1024,
            write_chunk_bytes: 2 * 1024 * 1024,
            preallocate: true,
        }
    }
}

/// Bounded memory pool for recycling write buffers without unbounded RSS growth.
#[derive(Clone)]
pub struct BufferPool {
    permits: Arc<Semaphore>,
    free_list: Arc<Mutex<Vec<Vec<u8>>>>,
    chunk_bytes: usize,
    max_buffers: usize,
}

impl BufferPool {
    /// Creates a new bounded `BufferPool` sized from `StorageConfig`.
    #[must_use]
    pub fn new(cfg: &StorageConfig) -> Self {
        let chunk_bytes = cfg.write_chunk_bytes.max(4096);
        let max_buffers = (cfg.buffer_pool_bytes / chunk_bytes).max(1);
        Self {
            permits: Arc::new(Semaphore::new(max_buffers)),
            free_list: Arc::new(Mutex::new(Vec::with_capacity(max_buffers))),
            chunk_bytes,
            max_buffers,
        }
    }

    /// Configured target chunk size in bytes.
    #[must_use]
    pub const fn chunk_bytes(&self) -> usize {
        self.chunk_bytes
    }

    /// Maximum number of concurrent buffers allowed by this pool.
    #[must_use]
    pub const fn max_buffers(&self) -> usize {
        self.max_buffers
    }

    /// Waits for a bounded permit and returns a recycled buffer.
    pub async fn acquire(&self) -> Result<PooledBuffer, CoreError> {
        let permit = self
            .permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|err| CoreError::Storage(format!("buffer pool closed: {err}")))?;

        let mut buf = {
            let mut guard = self
                .free_list
                .lock()
                .map_err(|_| CoreError::Storage("buffer pool lock poisoned".to_owned()))?;
            guard
                .pop()
                .unwrap_or_else(|| Vec::with_capacity(self.chunk_bytes))
        };
        buf.clear();

        Ok(PooledBuffer {
            data: Some(buf),
            free_list: Arc::clone(&self.free_list),
            max_buffers: self.max_buffers,
            chunk_bytes: self.chunk_bytes,
            _permit: permit,
        })
    }
}

/// A buffer leased from `BufferPool` that returns to the pool on drop.
pub struct PooledBuffer {
    data: Option<Vec<u8>>,
    free_list: Arc<Mutex<Vec<Vec<u8>>>>,
    max_buffers: usize,
    chunk_bytes: usize,
    _permit: OwnedSemaphorePermit,
}

impl PooledBuffer {
    /// Returns the populated bytes slice.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        self.data.as_deref().unwrap_or(&[])
    }

    /// Returns a mutable handle to the underlying `Vec<u8>`.
    pub fn as_mut_vec(&mut self) -> &mut Vec<u8> {
        self.data
            .as_mut()
            .expect("pooled buffer is present until drop")
    }

    /// Current byte length stored in the buffer.
    #[must_use]
    pub fn len(&self) -> usize {
        self.as_slice().len()
    }

    /// Returns `true` if no bytes are stored.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Drop for PooledBuffer {
    fn drop(&mut self) {
        if let Some(mut buf) = self.data.take() {
            buf.clear();
            if buf.capacity() <= self.chunk_bytes.saturating_mul(2)
                && let Ok(mut guard) = self.free_list.lock()
                && guard.len() < self.max_buffers
            {
                guard.push(buf);
            }
        }
    }
}

/// Positional `.part` file supporting zero-merge preallocated writes and atomic final rename.
pub struct ZeroWasteFile {
    file: File,
    part_path: PathBuf,
    final_path: PathBuf,
}

impl ZeroWasteFile {
    /// Computes the staging `.part` path for a target output path.
    #[must_use]
    pub fn part_path_for(final_path: &Path) -> PathBuf {
        let mut os: OsString = final_path.as_os_str().to_os_string();
        os.push(".part");
        PathBuf::from(os)
    }

    /// Opens or creates the `.part` file, optionally preallocating `preallocate_size`.
    pub fn open(
        final_path: PathBuf,
        preallocate_size: Option<u64>,
        preallocate: bool,
    ) -> Result<Self, CoreError> {
        if let Some(parent) = final_path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }

        let part_path = Self::part_path_for(&final_path);
        if let Ok(meta) = std::fs::symlink_metadata(&part_path)
            && meta.file_type().is_symlink()
        {
            return Err(CoreError::PathTraversal(format!(
                "refusing to open symlink .part path: {}",
                part_path.display()
            )));
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&part_path)?;

        if preallocate
            && let Some(size) = preallocate_size
            && file.metadata()?.len() < size
        {
            file.set_len(size)?;
        }

        Ok(Self {
            file,
            part_path,
            final_path,
        })
    }

    /// Path to the `.part` staging file.
    #[must_use]
    pub fn part_path(&self) -> &Path {
        &self.part_path
    }

    /// Final destination path after atomic rename.
    #[must_use]
    pub fn final_path(&self) -> &Path {
        &self.final_path
    }

    /// Writes `data` at exact byte `offset` without modifying the file cursor.
    pub fn write_all_at(&self, mut offset: u64, mut data: &[u8]) -> Result<(), CoreError> {
        while !data.is_empty() {
            let written = match write_positional(&self.file, offset, data) {
                Ok(0) => {
                    return Err(CoreError::Io(std::io::Error::new(
                        ErrorKind::WriteZero,
                        "failed to write any bytes at positional offset",
                    )));
                }
                Ok(n) => n,
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) => return Err(CoreError::Io(err)),
            };
            offset = offset
                .checked_add(written as u64)
                .ok_or_else(|| CoreError::Storage("file offset overflow".to_owned()))?;
            data = data.get(written..).unwrap_or(&[]);
        }
        Ok(())
    }

    /// Reads exact `out.len()` bytes starting at `offset` into a caller-provided buffer (zero alloc).
    pub fn read_exact_into_at(&self, mut offset: u64, mut out: &mut [u8]) -> Result<(), CoreError> {
        while !out.is_empty() {
            match read_positional(&self.file, offset, out) {
                Ok(0) => {
                    return Err(CoreError::ResumeValidationFailed(format!(
                        "partial file ended unexpectedly at offset {offset}"
                    )));
                }
                Ok(n) => {
                    offset = offset
                        .checked_add(n as u64)
                        .ok_or_else(|| CoreError::Storage("file offset overflow".to_owned()))?;
                    let (_, rest) = out.split_at_mut(n);
                    out = rest;
                }
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) => return Err(CoreError::Io(err)),
            }
        }
        Ok(())
    }

    /// Reads exact `len` bytes starting at `offset` (for resume/auth-refresh validation).
    pub fn read_exact_at(&self, offset: u64, len: usize) -> Result<Vec<u8>, CoreError> {
        let mut out = vec![0u8; len];
        self.read_exact_into_at(offset, &mut out)?;
        Ok(out)
    }

    /// Flushes OS file data buffers to disk.
    pub fn sync_data(&self) -> Result<(), CoreError> {
        self.file.sync_data()?;
        Ok(())
    }
}

#[cfg(windows)]
fn write_positional(file: &File, offset: u64, data: &[u8]) -> std::io::Result<usize> {
    file.seek_write(data, offset)
}

#[cfg(unix)]
fn write_positional(file: &File, offset: u64, data: &[u8]) -> std::io::Result<usize> {
    file.write_at(data, offset)
}

#[cfg(windows)]
fn read_positional(file: &File, offset: u64, buf: &mut [u8]) -> std::io::Result<usize> {
    file.seek_read(buf, offset)
}

#[cfg(unix)]
fn read_positional(file: &File, offset: u64, buf: &mut [u8]) -> std::io::Result<usize> {
    file.read_at(buf, offset)
}

enum WriteCommand {
    Write {
        offset: u64,
        buf: PooledBuffer,
        reply: oneshot::Sender<Result<(), CoreError>>,
    },
    Flush(oneshot::Sender<Result<(), CoreError>>),
    FinishHash {
        expected_total: u64,
        reply: oneshot::Sender<Result<Option<String>, CoreError>>,
    },
}

/// Asynchronous zero-merge disk writer consuming `PooledBuffer`s on a dedicated blocking task.
pub struct DiskWriter {
    tx: mpsc::Sender<WriteCommand>,
    worker: tokio::task::JoinHandle<Result<(PathBuf, PathBuf), CoreError>>,
}

impl DiskWriter {
    /// Spawns a `DiskWriter` for `final_path`, preallocating `.part` when configured.
    pub fn spawn(
        final_path: PathBuf,
        preallocate_size: Option<u64>,
        preallocate: bool,
    ) -> Result<Self, CoreError> {
        Self::spawn_with_hasher(final_path, preallocate_size, preallocate, None)
    }

    /// Spawns a `DiskWriter` with an optional in-stream `FrontierHasher` (BLAKE3 or SHA-256).
    pub fn spawn_with_hasher(
        final_path: PathBuf,
        preallocate_size: Option<u64>,
        preallocate: bool,
        mut hasher: Option<FrontierHasher>,
    ) -> Result<Self, CoreError> {
        let zero_file = ZeroWasteFile::open(final_path, preallocate_size, preallocate)?;
        let (tx, mut rx) = mpsc::channel::<WriteCommand>(64);

        let worker = tokio::task::spawn_blocking(move || {
            let part_path = zero_file.part_path().to_path_buf();
            let final_path = zero_file.final_path().to_path_buf();

            while let Some(cmd) = rx.blocking_recv() {
                match cmd {
                    WriteCommand::Write { offset, buf, reply } => {
                        let mut res = zero_file.write_all_at(offset, buf.as_slice());
                        if res.is_ok()
                            && let Some(ref mut h) = hasher
                        {
                            res = h.on_write(offset, buf.as_slice(), &zero_file);
                        }
                        drop(buf);
                        let _ = reply.send(res);
                    }
                    WriteCommand::Flush(reply) => {
                        let res = zero_file.sync_data();
                        let _ = reply.send(res);
                    }
                    WriteCommand::FinishHash {
                        expected_total,
                        reply,
                    } => {
                        let res = match hasher.take() {
                            Some(h) => h.finalize(expected_total, &zero_file).map(Some),
                            None => Ok(None),
                        };
                        let _ = reply.send(res);
                    }
                }
            }

            zero_file.sync_data()?;
            drop(zero_file);
            Ok((part_path, final_path))
        });

        Ok(Self { tx, worker })
    }

    /// Writes a pooled buffer at `offset`, returning the buffer to `BufferPool` immediately after write.
    pub async fn write_at(&self, offset: u64, buf: PooledBuffer) -> Result<(), CoreError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(WriteCommand::Write {
                offset,
                buf,
                reply: reply_tx,
            })
            .await
            .map_err(|_| CoreError::Storage("disk writer channel closed".to_owned()))?;
        reply_rx
            .await
            .map_err(|_| CoreError::Storage("disk writer dropped write reply".to_owned()))?
    }

    /// Drains queued writes and flushes data to disk while keeping `.part` open.
    pub async fn flush(&self) -> Result<(), CoreError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(WriteCommand::Flush(reply_tx))
            .await
            .map_err(|_| CoreError::Storage("disk writer channel closed".to_owned()))?;
        reply_rx
            .await
            .map_err(|_| CoreError::Storage("disk writer dropped flush reply".to_owned()))?
    }

    /// Finalizes the attached `FrontierHasher` (if any) across `[0, expected_total)`.
    pub async fn finish_hash(&self, expected_total: u64) -> Result<Option<String>, CoreError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(WriteCommand::FinishHash {
                expected_total,
                reply: reply_tx,
            })
            .await
            .map_err(|_| CoreError::Storage("disk writer channel closed".to_owned()))?;
        reply_rx
            .await
            .map_err(|_| CoreError::Storage("disk writer dropped finish_hash reply".to_owned()))?
    }

    /// Shuts down the writer (preserving `.part` for pause/resume) and flushes OS buffers.
    pub async fn close_preserving_part(self) -> Result<(), CoreError> {
        drop(self.tx);
        self.worker
            .await
            .map_err(|err| CoreError::Storage(format!("disk writer join failed: {err}")))??;
        Ok(())
    }

    /// Closes all file handles to `.part` and atomically renames it to the final destination.
    pub async fn finalize(self) -> Result<PathBuf, CoreError> {
        drop(self.tx);
        let (part_path, final_path) = self
            .worker
            .await
            .map_err(|err| CoreError::Storage(format!("disk writer join failed: {err}")))??;

        tokio::task::spawn_blocking(move || -> Result<PathBuf, CoreError> {
            if let Ok(meta) = std::fs::symlink_metadata(&final_path)
                && meta.file_type().is_symlink()
            {
                return Err(CoreError::PathTraversal(format!(
                    "refusing to overwrite symlink destination: {}",
                    final_path.display()
                )));
            }
            if std::fs::rename(&part_path, &final_path).is_err() {
                if let Ok(meta) = std::fs::symlink_metadata(&final_path) {
                    if meta.file_type().is_symlink() {
                        return Err(CoreError::PathTraversal(format!(
                            "refusing to overwrite symlink destination: {}",
                            final_path.display()
                        )));
                    }
                    std::fs::remove_file(&final_path)?;
                }
                std::fs::rename(&part_path, &final_path)?;
            }
            Ok(final_path)
        })
        .await
        .map_err(|err| CoreError::Storage(format!("finalize task failed: {err}")))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn buffer_pool_bounds_and_recycles() {
        let cfg = StorageConfig {
            buffer_pool_bytes: 8192,
            write_chunk_bytes: 4096,
            preallocate: true,
        };
        let pool = BufferPool::new(&cfg);
        assert_eq!(pool.max_buffers(), 2);

        let mut b1 = pool.acquire().await.unwrap();
        b1.as_mut_vec().extend_from_slice(b"hello");
        let b2 = pool.acquire().await.unwrap();

        // Third acquire must block while 2 permits are held.
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(25), pool.acquire())
                .await
                .is_err()
        );

        drop(b1);
        let b3 = pool.acquire().await.unwrap();
        assert!(b3.is_empty());
        drop(b2);
        drop(b3);
    }

    #[tokio::test]
    async fn disk_writer_out_of_order_zero_merge_and_finalize() {
        let dir = tempdir().unwrap();
        let final_path = dir.path().join("payload.bin");
        let part_path = ZeroWasteFile::part_path_for(&final_path);

        let cfg = StorageConfig {
            buffer_pool_bytes: 16_384,
            write_chunk_bytes: 4096,
            preallocate: true,
        };
        let pool = BufferPool::new(&cfg);
        let writer = DiskWriter::spawn(final_path.clone(), Some(11), true).unwrap();

        assert!(part_path.exists());

        // Write second half first, then first half.
        let mut second = pool.acquire().await.unwrap();
        second.as_mut_vec().extend_from_slice(b" world");
        writer.write_at(5, second).await.unwrap();

        let mut first = pool.acquire().await.unwrap();
        first.as_mut_vec().extend_from_slice(b"hello");
        writer.write_at(0, first).await.unwrap();

        writer.flush().await.unwrap();

        // Read sample directly from .part
        let reopened = ZeroWasteFile::open(final_path.clone(), None, false).unwrap();
        assert_eq!(reopened.read_exact_at(3, 4).unwrap(), b"lo w");
        drop(reopened);

        let result_path = writer.finalize().await.unwrap();
        assert_eq!(result_path, final_path);
        assert!(!part_path.exists());
        assert_eq!(std::fs::read(&final_path).unwrap(), b"hello world");
    }
}
