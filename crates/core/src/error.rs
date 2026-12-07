use std::fmt;

use crate::types::{HashAlgorithm, TransferState};

/// Errors produced by the BetterFDM core engine.
#[derive(Debug)]
pub enum CoreError {
    /// A byte range had `start > end`.
    InvalidRange { start: u64, end: u64 },
    /// A remote or user-supplied filename violated cross-platform safety rules.
    UnsafeFilename(String),
    /// A relative path attempted traversal, absolute escape, or reserved-name abuse.
    PathTraversal(String),
    /// A URL could not be parsed or lacked a valid scheme/authority.
    InvalidUrl(String),
    /// An invalid transfer lifecycle state transition was requested.
    InvalidStateTransition {
        from: TransferState,
        to: TransferState,
    },
    /// HTTP transport or protocol-level failure.
    Http(String),
    /// Remote endpoint returned 401, 403, or 410 requiring refreshed auth or URL.
    AuthRequired { status: u16, url: String },
    /// Remote endpoint returned 429 or 503 rate-limiting/overload signal.
    RateLimited { retry_after_ms: Option<u64> },
    /// Redirect chain exceeded configured maximum hops.
    RedirectLimitExceeded(u8),
    /// Resume or auth-refresh target did not match the existing partial payload.
    ResumeValidationFailed(String),
    /// No healthy or non-expired mirrors remain to serve the transfer.
    NoAvailableMirrors,
    /// Transfer was cancelled/paused by caller request.
    Cancelled,
    /// Computed cryptographic digest did not match the expected checksum.
    HashMismatch {
        algorithm: HashAlgorithm,
        expected: String,
        actual: String,
    },
    /// User-supplied expected checksum string was malformed.
    InvalidChecksum(String),
    /// Streaming archive decompression or remote ZIP extraction failure.
    Extraction(String),
    /// FastCDC manifest parsing or HTTP Range delta-sync failure.
    Delta(String),
    /// Metalink v4 parsing or validation failure.
    Metalink(String),
    /// Storage pipeline, buffer pool, or disk writer failure.
    Storage(String),
    /// SQLite state persistence failure.
    Database(String),
    /// Underlying filesystem or OS I/O error.
    Io(std::io::Error),
}

impl fmt::Display for CoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRange { start, end } => {
                write!(f, "invalid byte range: start ({start}) > end ({end})")
            }
            Self::UnsafeFilename(name) => write!(f, "unsafe filename rejected: {name:?}"),
            Self::PathTraversal(path) => write!(f, "unsafe path rejected: {path:?}"),
            Self::InvalidUrl(url) => write!(f, "invalid URL: {url:?}"),
            Self::InvalidStateTransition { from, to } => {
                write!(f, "invalid state transition from {from} to {to}")
            }
            Self::Http(msg) => write!(f, "HTTP error: {msg}"),
            Self::AuthRequired { status, url } => {
                write!(
                    f,
                    "authentication refresh required (HTTP {status}) for {url}"
                )
            }
            Self::RateLimited { retry_after_ms } => match retry_after_ms {
                Some(ms) => write!(f, "rate limited by remote server (retry after {ms} ms)"),
                None => write!(f, "rate limited by remote server"),
            },
            Self::RedirectLimitExceeded(max) => {
                write!(f, "redirect limit exceeded (max {max} hops)")
            }
            Self::ResumeValidationFailed(reason) => {
                write!(f, "resume validation failed: {reason}")
            }
            Self::NoAvailableMirrors => write!(f, "no available mirrors remaining"),
            Self::Cancelled => write!(f, "transfer cancelled"),
            Self::HashMismatch {
                algorithm,
                expected,
                actual,
            } => write!(
                f,
                "{algorithm:?} hash mismatch: expected {expected}, got {actual}"
            ),
            Self::InvalidChecksum(msg) => write!(f, "invalid expected checksum: {msg}"),
            Self::Extraction(msg) => write!(f, "archive extraction error: {msg}"),
            Self::Delta(msg) => write!(f, "delta-sync error: {msg}"),
            Self::Metalink(msg) => write!(f, "metalink error: {msg}"),
            Self::Storage(msg) => write!(f, "storage error: {msg}"),
            Self::Database(msg) => write!(f, "database error: {msg}"),
            Self::Io(err) => write!(f, "I/O error: {err}"),
        }
    }
}

impl std::error::Error for CoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<std::io::Error> for CoreError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<rusqlite::Error> for CoreError {
    fn from(err: rusqlite::Error) -> Self {
        Self::Database(err.to_string())
    }
}
