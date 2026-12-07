//! Core transfer engine for BetterFDM.

pub mod congestion;
pub mod delta;
pub mod engine;
pub mod error;
pub mod metalink;
pub mod pipeline;
pub mod protocol;
pub mod rules;
pub mod scheduler;
pub mod security;
pub mod state;
pub mod storage;
pub mod types;

pub use error::CoreError;
pub use types::{
    ByteRange, CongestionProfile, HashAlgorithm, MirrorSpec, TransferId, TransferState,
};
