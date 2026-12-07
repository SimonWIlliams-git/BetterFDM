//! FastCDC content-defined chunking and HTTP Range delta-sync engine (v1.1).

pub mod fastcdc;
pub mod manifest;
pub mod sync;

pub use fastcdc::{ChunkInfo, FastCdcConfig, chunk_bytes, find_cut_point, stream_chunk_reader};
pub use manifest::{DELTA_MANIFEST_VERSION, DeltaChunkEntry, DeltaManifest, decode_blake3_hex};
pub use sync::{
    DeltaManifestSource, DeltaSyncConfig, DeltaSyncReport, DeltaSyncRequest, coalesce_delta_ranges,
    execute_delta_sync, load_manifest,
};
