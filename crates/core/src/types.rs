use std::fmt;

use serde::{Deserialize, Serialize};

use crate::error::CoreError;

/// Unique identifier for a managed transfer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TransferId(pub u64);

impl fmt::Display for TransferId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Half-open byte interval `[start, end)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ByteRange {
    start: u64,
    end: u64,
}

impl ByteRange {
    /// Creates a validated half-open byte range `[start, end)`.
    pub fn new(start: u64, end: u64) -> Result<Self, CoreError> {
        if start > end {
            return Err(CoreError::InvalidRange { start, end });
        }
        Ok(Self { start, end })
    }

    /// Inclusive start offset.
    #[must_use]
    pub const fn start(&self) -> u64 {
        self.start
    }

    /// Exclusive end offset.
    #[must_use]
    pub const fn end(&self) -> u64 {
        self.end
    }

    /// Number of bytes covered by `[start, end)`.
    #[must_use]
    pub const fn len(&self) -> u64 {
        self.end - self.start
    }

    /// Returns `true` when `start == end`.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.start == self.end
    }

    /// Returns `true` when `offset` lies within `[start, end)`.
    #[must_use]
    pub const fn contains_offset(&self, offset: u64) -> bool {
        offset >= self.start && offset < self.end
    }

    /// Splits the range at its midpoint if both halves will meet `min_split_size`.
    ///
    /// Returns `None` when `self.len() < min_split_size.saturating_mul(2)` or `self.len() < 2`.
    #[must_use]
    pub const fn split_midpoint(&self, min_split_size: u64) -> Option<(Self, Self)> {
        let len = self.len();
        let min_total = min_split_size.saturating_mul(2);
        if len < 2 || len < min_total {
            return None;
        }
        let mid = self.start + (len / 2);
        Some((
            Self {
                start: self.start,
                end: mid,
            },
            Self {
                start: mid,
                end: self.end,
            },
        ))
    }
}

/// Lifecycle state of a transfer job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TransferState {
    Queued,
    Probing,
    Running,
    Paused,
    NeedsAuthRefresh,
    Verifying,
    Completed,
    Failed,
}

impl TransferState {
    /// Checks whether transitioning from `self` to `next` is valid.
    #[must_use]
    pub const fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Queued, Self::Probing | Self::Paused | Self::Failed)
                | (
                    Self::Probing,
                    Self::Running | Self::Paused | Self::NeedsAuthRefresh | Self::Failed
                )
                | (
                    Self::Running,
                    Self::Paused
                        | Self::NeedsAuthRefresh
                        | Self::Verifying
                        | Self::Completed
                        | Self::Failed
                )
                | (
                    Self::Paused,
                    Self::Queued | Self::Probing | Self::Running | Self::Failed
                )
                | (
                    Self::NeedsAuthRefresh,
                    Self::Probing | Self::Running | Self::Paused | Self::Failed
                )
                | (
                    Self::Verifying,
                    Self::Completed | Self::Failed | Self::Paused
                )
                | (Self::Failed, Self::Queued | Self::Probing)
        )
    }
}

impl fmt::Display for TransferState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::Queued => "queued",
            Self::Probing => "probing",
            Self::Running => "running",
            Self::Paused => "paused",
            Self::NeedsAuthRefresh => "needs_auth_refresh",
            Self::Verifying => "verifying",
            Self::Completed => "completed",
            Self::Failed => "failed",
        };
        f.write_str(label)
    }
}

/// Congestion pacing profile for latency-aware auto-throttling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum CongestionProfile {
    /// Disabled: saturate full link capacity without RTT backoff.
    FullThrottle,
    /// Default balanced target (+25 ms queue delay).
    #[default]
    Balanced,
    /// Low-latency mode for calls and gaming (+10 ms queue delay).
    Realtime,
}

impl CongestionProfile {
    /// Returns the target router queue delay threshold in milliseconds, if enabled.
    #[must_use]
    pub const fn target_queue_delay_ms(self) -> Option<u64> {
        match self {
            Self::FullThrottle => None,
            Self::Balanced => Some(25),
            Self::Realtime => Some(10),
        }
    }
}

/// Cryptographic digest algorithms supported for streaming verification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum HashAlgorithm {
    #[default]
    Blake3,
    Sha256,
}

/// A mirror source URL with scheduling priority (lower value = higher preference).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MirrorSpec {
    pub url: String,
    pub priority: u8,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_range_validation_and_split() {
        assert!(ByteRange::new(10, 5).is_err());

        let empty = ByteRange::new(10, 10).expect("equal bounds form empty range");
        assert!(empty.is_empty());
        assert_eq!(empty.len(), 0);
        assert!(empty.split_midpoint(1).is_none());

        let r = ByteRange::new(0, 2_097_152).expect("valid 2 MiB range");
        assert_eq!(r.len(), 2_097_152);
        let (left, right) = r
            .split_midpoint(1_048_576)
            .expect("2 MiB splits into two 1 MiB halves");
        assert_eq!(left, ByteRange::new(0, 1_048_576).unwrap());
        assert_eq!(right, ByteRange::new(1_048_576, 2_097_152).unwrap());

        assert!(r.split_midpoint(1_048_577).is_none());

        // Overflow safety when min_split_size is near u64::MAX
        let high = ByteRange::new(u64::MAX - 10, u64::MAX).unwrap();
        assert!(high.split_midpoint(u64::MAX).is_none());
        let two_bytes = ByteRange::new(0, 2).unwrap();
        assert!(two_bytes.split_midpoint(0).is_some());
    }

    #[test]
    fn transfer_state_transitions() {
        assert!(TransferState::Queued.can_transition_to(TransferState::Probing));
        assert!(TransferState::Running.can_transition_to(TransferState::NeedsAuthRefresh));
        assert!(TransferState::NeedsAuthRefresh.can_transition_to(TransferState::Running));
        assert!(!TransferState::Completed.can_transition_to(TransferState::Running));
        assert!(!TransferState::Queued.can_transition_to(TransferState::Completed));
    }
}
