use sha2::{Digest, Sha256};

use crate::error::CoreError;
use crate::state::coalesce_ranges;
use crate::storage::ZeroWasteFile;
use crate::types::{ByteRange, HashAlgorithm};

const FRONTIER_READ_CHUNK_BYTES: usize = 256 * 1024;

/// Validated expected cryptographic checksum for a transfer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedHash {
    pub algorithm: HashAlgorithm,
    pub hex_digest: String,
}

impl ExpectedHash {
    /// Parses and validates a 64-character hex digest for BLAKE3 or SHA-256.
    pub fn parse(algorithm: HashAlgorithm, raw_hex: &str) -> Result<Self, CoreError> {
        let trimmed = raw_hex.trim();
        if trimmed.len() != 64 || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(CoreError::InvalidChecksum(format!(
                "expected 64 hex characters for {algorithm:?}, got {} characters",
                trimmed.len()
            )));
        }
        Ok(Self {
            algorithm,
            hex_digest: trimmed.to_ascii_lowercase(),
        })
    }

    /// Constant-time comparison against a computed lowercase hex digest.
    #[must_use]
    pub fn matches_hex(&self, actual_hex: &str) -> bool {
        let a = self.hex_digest.as_bytes();
        let b = actual_hex.as_bytes();
        if a.len() != b.len() {
            return false;
        }
        let mut diff = 0u8;
        for (&x, &y) in a.iter().zip(b.iter()) {
            diff |= x ^ y;
        }
        diff == 0
    }
}

/// Encodes raw bytes to lowercase hexadecimal.
#[must_use]
pub fn encode_hex(bytes: &[u8]) -> String {
    const LUT: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        if let Some(&hi) = LUT.get(usize::from(b >> 4)) {
            out.push(char::from(hi));
        }
        if let Some(&lo) = LUT.get(usize::from(b & 0x0f)) {
            out.push(char::from(lo));
        }
    }
    out
}

enum HasherImpl {
    Blake3(Box<blake3::Hasher>),
    Sha256(Box<Sha256>),
}

impl HasherImpl {
    fn new(algorithm: HashAlgorithm) -> Self {
        match algorithm {
            HashAlgorithm::Blake3 => Self::Blake3(Box::new(blake3::Hasher::new())),
            HashAlgorithm::Sha256 => Self::Sha256(Box::new(Sha256::new())),
        }
    }

    fn update(&mut self, data: &[u8]) {
        if data.is_empty() {
            return;
        }
        match self {
            Self::Blake3(h) => {
                h.update(data);
            }
            Self::Sha256(h) => {
                h.update(data);
            }
        }
    }

    fn finalize_hex(self) -> String {
        match self {
            Self::Blake3(h) => h.finalize().to_hex().to_string(),
            Self::Sha256(h) => encode_hex(&h.finalize()),
        }
    }
}

/// In-order frontier streaming hasher for BLAKE3 and SHA-256.
///
/// Chunks arriving at or crossing the current `frontier` are hashed directly from RAM with zero
/// disk reads. Out-of-order chunks written ahead of `frontier` are recorded and swept from the
/// warm OS page cache as soon as the contiguous gap closes.
pub struct FrontierHasher {
    algorithm: HashAlgorithm,
    hasher: HasherImpl,
    frontier: u64,
    ahead: Vec<ByteRange>,
    in_ram_bytes: u64,
    from_cache_bytes: u64,
}

impl FrontierHasher {
    /// Creates a new `FrontierHasher`, seeding any pre-existing resumed ranges already on disk.
    #[must_use]
    pub fn new(algorithm: HashAlgorithm, pre_existing_ranges: &[ByteRange]) -> Self {
        Self {
            algorithm,
            hasher: HasherImpl::new(algorithm),
            frontier: 0,
            ahead: coalesce_ranges(pre_existing_ranges),
            in_ram_bytes: 0,
            from_cache_bytes: 0,
        }
    }

    /// Algorithm used by this hasher.
    #[must_use]
    pub const fn algorithm(&self) -> HashAlgorithm {
        self.algorithm
    }

    /// Current contiguous byte offset hashed so far (`[0, frontier)`).
    #[must_use]
    pub const fn frontier(&self) -> u64 {
        self.frontier
    }

    /// Total bytes hashed directly from RAM without reading back from disk.
    #[must_use]
    pub const fn in_ram_bytes(&self) -> u64 {
        self.in_ram_bytes
    }

    /// Total bytes hashed from warm OS page cache when catching up across out-of-order writes.
    #[must_use]
    pub const fn from_cache_bytes(&self) -> u64 {
        self.from_cache_bytes
    }

    /// Absorbs a newly written buffer `[offset, offset + data.len())`, hashing in-RAM when it
    /// touches `frontier`, and advancing across any newly contiguous ahead ranges in `file`.
    pub fn on_write(
        &mut self,
        offset: u64,
        data: &[u8],
        file: &ZeroWasteFile,
    ) -> Result<(), CoreError> {
        if data.is_empty() {
            return Ok(());
        }
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or_else(|| CoreError::Storage("hasher write offset overflow".to_owned()))?;

        if end <= self.frontier {
            return Ok(());
        }

        if offset <= self.frontier {
            let skip = usize::try_from(self.frontier - offset).map_err(|_| {
                CoreError::Storage("frontier offset conversion overflow".to_owned())
            })?;
            let slice = data.get(skip..).unwrap_or(&[]);
            self.hasher.update(slice);
            self.in_ram_bytes = self.in_ram_bytes.saturating_add(slice.len() as u64);
            self.frontier = end;
            self.advance_from_file(file)?;
        } else if let Ok(range) = ByteRange::new(offset, end) {
            self.ahead.push(range);
            self.ahead = coalesce_ranges(&self.ahead);
        }

        Ok(())
    }

    /// Sweeps any ranges in `ahead` that are now contiguous with `frontier` from `file`.
    pub fn advance_from_file(&mut self, file: &ZeroWasteFile) -> Result<(), CoreError> {
        let mut scratch: Vec<u8> = Vec::new();
        let mut consumed = 0usize;

        while let Some(&first) = self.ahead.get(consumed) {
            if first.end() <= self.frontier {
                consumed += 1;
                continue;
            }
            if first.start() > self.frontier {
                break;
            }

            let mut cursor = self.frontier;
            let target_end = first.end();
            while cursor < target_end {
                let remaining = target_end - cursor;
                let to_read = usize::try_from(remaining.min(FRONTIER_READ_CHUNK_BYTES as u64))
                    .unwrap_or(FRONTIER_READ_CHUNK_BYTES);
                if scratch.len() < to_read {
                    scratch.resize(to_read, 0);
                }
                let Some(buf) = scratch.get_mut(..to_read) else {
                    break;
                };
                file.read_exact_into_at(cursor, buf)?;
                self.hasher.update(buf);
                self.from_cache_bytes = self.from_cache_bytes.saturating_add(to_read as u64);
                cursor = cursor.checked_add(to_read as u64).ok_or_else(|| {
                    CoreError::Storage("frontier read offset overflow".to_owned())
                })?;
            }
            self.frontier = target_end;
            consumed += 1;
        }

        if consumed > 0 {
            self.ahead.drain(..consumed);
        }
        Ok(())
    }

    /// Finalizes the digest after ensuring `[0, expected_total)` has been completely hashed.
    pub fn finalize(
        mut self,
        expected_total: u64,
        file: &ZeroWasteFile,
    ) -> Result<String, CoreError> {
        self.advance_from_file(file)?;
        if self.frontier != expected_total {
            return Err(CoreError::Storage(format!(
                "incomplete hash frontier: hashed {} of {} bytes",
                self.frontier, expected_total
            )));
        }
        Ok(self.hasher.finalize_hex())
    }
}

/// Computes a hex digest directly over an in-memory byte slice (useful for tests & small payloads).
#[must_use]
pub fn hash_bytes_hex(algorithm: HashAlgorithm, data: &[u8]) -> String {
    let mut h = HasherImpl::new(algorithm);
    h.update(data);
    h.finalize_hex()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn expected_hash_validates_hex_format_and_matches() {
        let digest = hash_bytes_hex(HashAlgorithm::Blake3, b"hello betterfdm");
        let parsed = ExpectedHash::parse(HashAlgorithm::Blake3, &digest.to_uppercase()).unwrap();
        assert!(parsed.matches_hex(&digest));
        assert!(!parsed.matches_hex(&hash_bytes_hex(HashAlgorithm::Blake3, b"other")));
        assert!(ExpectedHash::parse(HashAlgorithm::Sha256, "not-hex").is_err());
        assert!(ExpectedHash::parse(HashAlgorithm::Sha256, "abcd").is_err());
    }

    #[test]
    fn frontier_hasher_handles_out_of_order_and_overlap_for_both_algorithms() {
        let payload: Vec<u8> = (0..(128 * 1024))
            .map(|i| ((i * 31 + 7) % 256) as u8)
            .collect();

        for algo in [HashAlgorithm::Blake3, HashAlgorithm::Sha256] {
            let dir = tempdir().unwrap();
            let path = dir.path().join("file.bin");
            let file = ZeroWasteFile::open(path, Some(payload.len() as u64), true).unwrap();

            let mut hasher = FrontierHasher::new(algo, &[]);

            // Write chunks out of order: [64K..96K), [96K..128K), [0..48K), overlapping [32K..64K)
            let chunks: &[(usize, usize)] = &[
                (64 * 1024, 96 * 1024),
                (96 * 1024, 128 * 1024),
                (0, 48 * 1024),
                (32 * 1024, 64 * 1024),
            ];
            for &(start, end) in chunks {
                file.write_all_at(start as u64, &payload[start..end])
                    .unwrap();
                hasher
                    .on_write(start as u64, &payload[start..end], &file)
                    .unwrap();
            }

            // First 64 KiB was hashed in RAM, upper 64 KiB swept from warm page cache.
            assert_eq!(hasher.in_ram_bytes(), 64 * 1024);
            assert_eq!(hasher.from_cache_bytes(), 64 * 1024);

            let actual = hasher.finalize(payload.len() as u64, &file).unwrap();
            let expected = hash_bytes_hex(algo, &payload);
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn frontier_hasher_supports_resumed_pre_existing_ranges() {
        let payload = b"0123456789abcdef-resumed-payload-test".to_vec();
        let dir = tempdir().unwrap();
        let path = dir.path().join("resumed.bin");
        let file = ZeroWasteFile::open(path, Some(payload.len() as u64), true).unwrap();

        // Simulate bytes [0..16) already written before pause.
        file.write_all_at(0, &payload[..16]).unwrap();
        let pre = vec![ByteRange::new(0, 16).unwrap()];

        let mut hasher = FrontierHasher::new(HashAlgorithm::Sha256, &pre);
        // Write remaining [16..len)
        file.write_all_at(16, &payload[16..]).unwrap();
        hasher.on_write(16, &payload[16..], &file).unwrap();

        let actual = hasher.finalize(payload.len() as u64, &file).unwrap();
        assert_eq!(actual, hash_bytes_hex(HashAlgorithm::Sha256, &payload));
    }
}
