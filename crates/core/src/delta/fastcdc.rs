use std::io::Read;

use serde::{Deserialize, Serialize};

use crate::error::CoreError;

/// Deterministic 256-entry Gear hash table generated at compile time via SplitMix64.
#[allow(clippy::indexing_slicing)] // Compile-time const fn with strict `i < 256` loop bound.
const fn build_gear_table() -> [u64; 256] {
    let mut table = [0u64; 256];
    let mut state: u64 = 0x243F_6A88_85A3_08D3;
    let mut i = 0;
    while i < 256 {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        table[i] = z ^ (z >> 31);
        i += 1;
    }
    table
}

const GEAR_TABLE: [u64; 256] = build_gear_table();

/// Maximum allowed FastCDC chunk size (16 MiB) to keep streaming RAM strictly bounded.
pub const MAX_FASTCDC_CHUNK_SIZE: usize = 16 * 1024 * 1024;

/// Configuration for FastCDC content-defined chunking (normalized chunking).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FastCdcConfig {
    pub min_size: usize,
    pub avg_size: usize,
    pub max_size: usize,
}

impl Default for FastCdcConfig {
    fn default() -> Self {
        Self {
            min_size: 16 * 1024,
            avg_size: 64 * 1024,
            max_size: 256 * 1024,
        }
    }
}

impl FastCdcConfig {
    /// Creates a validated FastCDC configuration with power-of-two friendly sizes.
    pub fn new(min_size: usize, avg_size: usize, max_size: usize) -> Result<Self, CoreError> {
        let cfg = Self {
            min_size,
            avg_size,
            max_size,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    /// Creates a FastCDC configuration centered on `avg_size` (`min = avg/4`, `max = avg*4`).
    pub fn with_avg_size(avg_size: usize) -> Result<Self, CoreError> {
        let min_size = (avg_size / 4).max(64);
        let max_size = avg_size.saturating_mul(4);
        Self::new(min_size, avg_size, max_size)
    }

    /// Validates FastCDC chunk bounds.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.min_size < 64 {
            return Err(CoreError::Delta(format!(
                "FastCDC min_size ({}) must be >= 64 bytes",
                self.min_size
            )));
        }
        if self.avg_size <= self.min_size {
            return Err(CoreError::Delta(format!(
                "FastCDC avg_size ({}) must be > min_size ({})",
                self.avg_size, self.min_size
            )));
        }
        if self.max_size <= self.avg_size {
            return Err(CoreError::Delta(format!(
                "FastCDC max_size ({}) must be > avg_size ({})",
                self.max_size, self.avg_size
            )));
        }
        if self.max_size > MAX_FASTCDC_CHUNK_SIZE {
            return Err(CoreError::Delta(format!(
                "FastCDC max_size ({}) exceeds safety limit ({MAX_FASTCDC_CHUNK_SIZE})",
                self.max_size
            )));
        }
        Ok(())
    }

    /// Computes normalized chunking masks `(mask_s, mask_l)`:
    /// - `mask_s` has `bits + 1` ones (harder to cut before `avg_size`)
    /// - `mask_l` has `bits - 1` ones (easier to cut after `avg_size`)
    #[must_use]
    pub fn masks(&self) -> (u64, u64) {
        let avg = self.avg_size.max(64) as u64;
        let bits = (63 - avg.leading_zeros()).clamp(6, 24);
        let mask_s = spread_mask(bits + 1);
        let mask_l = spread_mask(bits - 1);
        (mask_s, mask_l)
    }
}

/// Builds a 64-bit mask with `ones` bits distributed across upper/middle positions for Gear hash.
const fn spread_mask(ones: u32) -> u64 {
    let mut mask = 0u64;
    let mut i = 0u32;
    while i < ones && i < 32 {
        // Place bits at positions 63, 61, 59, ... for rapid Gear shift mixing.
        mask |= 1u64 << (63 - i * 2);
        i += 1;
    }
    mask
}

/// Finds the next FastCDC cut point within `data`, returning the chunk length `1..=data.len()`.
#[must_use]
pub fn find_cut_point(data: &[u8], cfg: FastCdcConfig) -> usize {
    let n = data.len();
    if n <= cfg.min_size {
        return n;
    }

    let max_pos = n.min(cfg.max_size);
    let normal_size = cfg.avg_size.min(max_pos);
    let (mask_s, mask_l) = cfg.masks();

    let mut fp: u64 = 0;

    // Stage 1: [min_size, normal_size) with stronger mask_s
    if let Some(stage1) = data.get(cfg.min_size..normal_size) {
        for (offset, &byte) in stage1.iter().enumerate() {
            let gear = GEAR_TABLE.get(usize::from(byte)).copied().unwrap_or(0);
            fp = (fp << 1).wrapping_add(gear);
            if (fp & mask_s) == 0 {
                return cfg.min_size + offset + 1;
            }
        }
    }

    // Stage 2: [normal_size, max_pos) with weaker mask_l
    if let Some(stage2) = data.get(normal_size..max_pos) {
        for (offset, &byte) in stage2.iter().enumerate() {
            let gear = GEAR_TABLE.get(usize::from(byte)).copied().unwrap_or(0);
            fp = (fp << 1).wrapping_add(gear);
            if (fp & mask_l) == 0 {
                return normal_size + offset + 1;
            }
        }
    }

    max_pos
}

/// Metadata for a single content-defined chunk emitted by FastCDC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkInfo {
    pub offset: u64,
    pub len: usize,
    pub blake3: [u8; 32],
}

/// Streams a `Read` source through FastCDC with bounded RAM (`2 * max_size`), invoking `on_chunk`
/// for each chunk while simultaneously computing the whole-stream BLAKE3 digest.
pub fn stream_chunk_reader<R, F>(
    mut reader: R,
    cfg: FastCdcConfig,
    mut on_chunk: F,
) -> Result<(u64, [u8; 32]), CoreError>
where
    R: Read,
    F: FnMut(ChunkInfo) -> Result<(), CoreError>,
{
    cfg.validate()?;

    let buf_cap = cfg.max_size.saturating_mul(2);
    let mut buf = vec![0u8; buf_cap];
    let mut valid = 0usize;
    let mut offset = 0u64;
    let mut eof = false;
    let mut whole_hasher = blake3::Hasher::new();

    loop {
        if !eof && valid < cfg.max_size {
            while valid < buf_cap {
                let Some(dest) = buf.get_mut(valid..) else {
                    break;
                };
                match reader.read(dest) {
                    Ok(0) => {
                        eof = true;
                        break;
                    }
                    Ok(n) => {
                        if let Some(read_slice) = buf.get(valid..valid + n) {
                            whole_hasher.update(read_slice);
                        }
                        valid += n;
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(err) => return Err(CoreError::Io(err)),
                }
            }
        }

        if valid == 0 {
            break;
        }

        let Some(window) = buf.get(..valid) else {
            break;
        };
        let cut = if eof && valid <= cfg.min_size {
            valid
        } else {
            find_cut_point(window, cfg)
        };

        let chunk_slice = buf.get(..cut).unwrap_or(&[]);
        let digest = *blake3::hash(chunk_slice).as_bytes();
        on_chunk(ChunkInfo {
            offset,
            len: cut,
            blake3: digest,
        })?;

        offset = offset
            .checked_add(cut as u64)
            .ok_or_else(|| CoreError::Delta("stream offset overflow during chunking".to_owned()))?;

        if cut < valid {
            buf.copy_within(cut..valid, 0);
        }
        valid -= cut;
    }

    Ok((offset, *whole_hasher.finalize().as_bytes()))
}

/// Chunks an in-memory byte slice using FastCDC.
pub fn chunk_bytes(data: &[u8], cfg: FastCdcConfig) -> Result<Vec<ChunkInfo>, CoreError> {
    let mut out = Vec::new();
    stream_chunk_reader(data, cfg, |chunk| {
        out.push(chunk);
        Ok(())
    })?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fastcdc_preserves_chunks_after_insertion_shift() {
        let cfg = FastCdcConfig::new(256, 1024, 4096).unwrap();

        // Deterministic pseudo-random 64 KiB payload
        let mut original = vec![0u8; 64 * 1024];
        let mut s = 0x1234_5678_9ABC_DEF0u64;
        for b in &mut original {
            s = s.wrapping_mul(6364136223846793005).wrapping_add(1);
            *b = (s >> 56) as u8;
        }

        // Insert 137 bytes near the beginning (classic worst case for fixed-block rsync!)
        let mut mutated = Vec::with_capacity(original.len() + 137);
        mutated.extend_from_slice(&original[..2000]);
        mutated.extend_from_slice(&[0xAB; 137]);
        mutated.extend_from_slice(&original[2000..]);

        let c_orig = chunk_bytes(&original, cfg).unwrap();
        let c_mut = chunk_bytes(&mutated, cfg).unwrap();

        // Contiguous coverage check
        let covered: usize = c_orig.iter().map(|c| c.len).sum();
        assert_eq!(covered, original.len());

        let orig_hashes: std::collections::HashSet<[u8; 32]> =
            c_orig.iter().map(|c| c.blake3).collect();
        let matched_bytes: usize = c_mut
            .iter()
            .filter(|c| orig_hashes.contains(&c.blake3))
            .map(|c| c.len)
            .sum();

        // FastCDC must resynchronize quickly and reuse > 85% of bytes despite byte shift!
        let reuse_ratio = matched_bytes as f64 / mutated.len() as f64;
        assert!(
            reuse_ratio > 0.85,
            "expected >85% chunk reuse after insertion shift, got {:.1}%",
            reuse_ratio * 100.0
        );
    }

    #[test]
    fn fastcdc_rejects_invalid_configs() {
        assert!(FastCdcConfig::new(32, 1024, 4096).is_err());
        assert!(FastCdcConfig::new(1024, 1024, 4096).is_err());
        assert!(FastCdcConfig::new(1024, 4096, 4096).is_err());
        assert!(FastCdcConfig::new(1024, 4096, MAX_FASTCDC_CHUNK_SIZE + 1).is_err());
    }
}
