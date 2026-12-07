use std::collections::{HashMap, VecDeque};
use std::time::Instant;

use crate::state::{coalesce_ranges, missing_ranges, total_completed_bytes};
use crate::types::ByteRange;

/// Configuration for dynamic work-stealing and adaptive concurrency scheduling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulerConfig {
    pub initial_connections: usize,
    pub max_connections: usize,
    pub min_split_size: u64,
    pub min_steal_eta_ms: u64,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            initial_connections: 2,
            max_connections: 16,
            min_split_size: 1_048_576,
            min_steal_eta_ms: 1_500,
        }
    }
}

#[derive(Debug, Clone)]
struct ActiveWork {
    initial_start: u64,
    cursor: u64,
    end: u64,
    ewma_bps: f64,
    last_update: Instant,
}

impl ActiveWork {
    fn remaining(&self) -> u64 {
        self.end.saturating_sub(self.cursor)
    }

    fn estimated_eta_ms(&self) -> Option<u64> {
        let rem = self.remaining();
        if self.ewma_bps <= 0.0 {
            None
        } else {
            Some(((rem as f64 / self.ewma_bps) * 1000.0) as u64)
        }
    }
}

/// Race-free range scheduler supporting dynamic work-stealing from slow active workers.
#[derive(Debug)]
pub struct RangeScheduler {
    total_bytes: u64,
    config: SchedulerConfig,
    pending: VecDeque<ByteRange>,
    active: HashMap<u64, ActiveWork>,
    completed: Vec<ByteRange>,
    stolen_chunks: u64,
}

impl RangeScheduler {
    /// Creates a new scheduler for `[0, total_bytes)` excluding `completed_initial`.
    #[must_use]
    pub fn new(total_bytes: u64, completed_initial: &[ByteRange], config: SchedulerConfig) -> Self {
        let completed = coalesce_ranges(completed_initial);
        let pending = VecDeque::from(missing_ranges(total_bytes, &completed));
        Self {
            total_bytes,
            config,
            pending,
            active: HashMap::new(),
            completed,
            stolen_chunks: 0,
        }
    }

    /// Claims the next pending range or steals the tail half of the slowest active worker.
    pub fn claim_work(&mut self, worker_id: u64, now: Instant) -> Option<ByteRange> {
        if let Some(range) = self.pending.pop_front() {
            if !range.is_empty() {
                self.active.insert(
                    worker_id,
                    ActiveWork {
                        initial_start: range.start(),
                        cursor: range.start(),
                        end: range.end(),
                        ewma_bps: 0.0,
                        last_update: now,
                    },
                );
                return Some(range);
            }
        }

        let min_total = self.config.min_split_size.saturating_mul(2).max(2);
        let victim_id = self
            .active
            .iter()
            .filter_map(|(&id, work)| {
                let rem = work.remaining();
                if rem < min_total {
                    return None;
                }
                let score = match work.estimated_eta_ms() {
                    Some(eta_ms) if eta_ms >= self.config.min_steal_eta_ms => eta_ms,
                    Some(_) => return None,
                    // Worker hasn't received bytes yet or stalled immediately: allow split.
                    None => u64::MAX / 2,
                };
                Some((id, score, rem))
            })
            .max_by_key(|&(_, score, rem)| (score, rem))
            .map(|(id, _, _)| id)?;

        let victim = self.active.get_mut(&victim_id)?;
        let remaining_range = ByteRange::new(victim.cursor, victim.end).ok()?;
        let (left, right) = remaining_range.split_midpoint(self.config.min_split_size)?;
        victim.end = left.end();

        self.active.insert(
            worker_id,
            ActiveWork {
                initial_start: right.start(),
                cursor: right.start(),
                end: right.end(),
                ewma_bps: 0.0,
                last_update: now,
            },
        );
        self.stolen_chunks = self.stolen_chunks.saturating_add(1);
        Some(right)
    }

    /// Records incoming bytes for `worker_id`, clamping to its possibly-stolen `end` bound.
    ///
    /// Returns `(write_offset, clamped_len, finished_range)`.
    pub fn record_chunk(
        &mut self,
        worker_id: u64,
        incoming_len: u64,
        now: Instant,
    ) -> Option<(u64, usize, bool)> {
        let work = self.active.get_mut(&worker_id)?;
        let remaining = work.remaining();
        if remaining == 0 {
            return Some((work.cursor, 0, true));
        }

        let clamped = incoming_len.min(remaining);
        let clamped_usize = usize::try_from(clamped).ok()?;
        let write_offset = work.cursor;
        work.cursor = work.cursor.saturating_add(clamped);

        let dt = now
            .saturating_duration_since(work.last_update)
            .as_secs_f64()
            .max(0.001);
        let inst_bps = clamped as f64 / dt;
        work.ewma_bps = if work.ewma_bps <= 0.0 {
            inst_bps
        } else {
            0.3 * inst_bps + 0.7 * work.ewma_bps
        };
        work.last_update = now;

        let finished = work.cursor >= work.end;
        Some((write_offset, clamped_usize, finished))
    }

    /// Rolls back `bytes` that failed to flush to disk so incomplete writes are never persisted.
    pub fn rollback_unflushed(&mut self, worker_id: u64, bytes: u64) {
        if let Some(work) = self.active.get_mut(&worker_id) {
            work.cursor = work.cursor.saturating_sub(bytes).max(work.initial_start);
        }
    }

    /// Completes `worker_id`, persisting `[initial_start, cursor)` and returning any gap to `pending`.
    pub fn finish_worker(&mut self, worker_id: u64) {
        let Some(work) = self.active.remove(&worker_id) else {
            return;
        };

        if work.cursor > work.initial_start
            && let Ok(done) = ByteRange::new(work.initial_start, work.cursor)
        {
            self.completed.push(done);
            self.completed = coalesce_ranges(&self.completed);
        }

        if work.cursor < work.end
            && let Ok(rem) = ByteRange::new(work.cursor, work.end)
            && !rem.is_empty()
        {
            self.pending.push_front(rem);
        }
    }

    /// Snapshots all completed ranges (including in-flight cursors for crash/pause persistence).
    #[must_use]
    pub fn snapshot_completed_ranges(&self) -> Vec<ByteRange> {
        let mut all = self.completed.clone();
        for work in self.active.values() {
            if work.cursor > work.initial_start
                && let Ok(done) = ByteRange::new(work.initial_start, work.cursor)
            {
                all.push(done);
            }
        }
        coalesce_ranges(&all)
    }

    /// Returns persisted completed ranges from finished workers.
    #[must_use]
    pub fn completed_ranges(&self) -> &[ByteRange] {
        &self.completed
    }

    /// Total unique bytes downloaded so far (including active worker cursors).
    #[must_use]
    pub fn completed_bytes(&self) -> u64 {
        total_completed_bytes(&self.snapshot_completed_ranges())
    }

    /// Returns `true` when all `[0, total_bytes)` intervals are completed.
    #[must_use]
    pub fn is_complete(&self) -> bool {
        missing_ranges(self.total_bytes, &self.completed).is_empty()
    }

    /// Number of dynamic work-stealing splits performed.
    #[must_use]
    pub const fn stolen_chunks(&self) -> u64 {
        self.stolen_chunks
    }

    /// Number of currently active workers.
    #[must_use]
    pub fn active_count(&self) -> usize {
        self.active.len()
    }

    /// Returns `true` if there is pending work or an active worker eligible to be stolen from.
    #[must_use]
    pub fn has_pending_or_stealable(&self) -> bool {
        if !self.pending.is_empty() {
            return true;
        }
        let min_total = self.config.min_split_size.saturating_mul(2).max(2);
        self.active.values().any(|work| {
            let rem = work.remaining();
            if rem < min_total {
                return false;
            }
            match work.estimated_eta_ms() {
                Some(eta) => eta >= self.config.min_steal_eta_ms,
                None => true,
            }
        })
    }
}

/// AIMD controller adjusting the active HTTP connection concurrency limit.
#[derive(Debug, Clone)]
pub struct AdaptiveConcurrencyController {
    limit: usize,
    max_limit: usize,
    last_window_bps: f64,
    cooldown_until: Option<Instant>,
}

impl AdaptiveConcurrencyController {
    /// Creates a new AIMD concurrency controller bounded by `max_limit`.
    #[must_use]
    pub fn new(initial: usize, max_limit: usize) -> Self {
        let max_limit = max_limit.max(1);
        let limit = initial.clamp(1, max_limit);
        Self {
            limit,
            max_limit,
            last_window_bps: 0.0,
            cooldown_until: None,
        }
    }

    /// Current allowed concurrent connections.
    #[must_use]
    pub const fn limit(&self) -> usize {
        self.limit
    }

    /// Evaluates a measurement window and scales up when throughput grows by >= 10%.
    pub fn on_window(&mut self, aggregate_bps: f64, had_errors: bool, now: Instant) -> usize {
        if had_errors {
            self.last_window_bps = aggregate_bps;
            return self.limit;
        }
        if let Some(until) = self.cooldown_until
            && now < until
        {
            self.last_window_bps = aggregate_bps;
            return self.limit;
        }

        let grew_enough = if self.last_window_bps <= 0.0 {
            aggregate_bps > 0.0
        } else {
            aggregate_bps >= self.last_window_bps * 1.10
        };

        if grew_enough && self.limit < self.max_limit {
            self.limit += 1;
        }
        self.last_window_bps = aggregate_bps;
        self.limit
    }

    /// Reacts to HTTP `429`/`503` by halving concurrency and setting a cooldown.
    pub fn on_rate_limit(&mut self, retry_after_ms: Option<u64>, now: Instant) -> usize {
        self.limit = (self.limit / 2).max(1);
        let cooldown_ms = retry_after_ms.unwrap_or(2_000).max(500);
        self.cooldown_until = Some(now + std::time::Duration::from_millis(cooldown_ms));
        self.limit
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn work_stealing_splits_slow_worker_and_prevents_overlap() {
        let cfg = SchedulerConfig {
            initial_connections: 2,
            max_connections: 4,
            min_split_size: 1024,
            min_steal_eta_ms: 1_000,
        };
        let t0 = Instant::now();
        let mut sched = RangeScheduler::new(10_240, &[], cfg);

        let r1 = sched.claim_work(1, t0).unwrap();
        assert_eq!(r1, ByteRange::new(0, 10_240).unwrap());

        // Worker 1 receives 1024 bytes over 1s -> ~1024 B/s -> ETA ~9000ms (> 1000ms)
        let t1 = t0 + Duration::from_secs(1);
        assert_eq!(sched.record_chunk(1, 1024, t1), Some((0, 1024, false)));

        // Worker 2 steals upper half of [1024, 10240) -> [5632, 10240)
        let r2 = sched.claim_work(2, t1).unwrap();
        assert_eq!(r2, ByteRange::new(5632, 10_240).unwrap());
        assert_eq!(sched.stolen_chunks(), 1);

        // Worker 1 tries to write 6000 bytes, must clamp at 5632 (4608 bytes left) and mark finished!
        let (off, len, done) = sched
            .record_chunk(1, 6000, t1 + Duration::from_millis(10))
            .unwrap();
        assert_eq!((off, len, done), (1024, 4608, true));
        sched.finish_worker(1);

        // Worker 2 aborts halfway -> remaining gap must return to pending
        assert_eq!(
            sched.record_chunk(2, 1000, t1 + Duration::from_millis(20)),
            Some((5632, 1000, false))
        );
        sched.finish_worker(2);
        assert!(!sched.is_complete());

        let r3 = sched.claim_work(3, t1 + Duration::from_millis(30)).unwrap();
        assert_eq!(r3, ByteRange::new(6632, 10_240).unwrap());
        assert_eq!(
            sched.record_chunk(3, 3608, t1 + Duration::from_millis(40)),
            Some((6632, 3608, true))
        );
        sched.finish_worker(3);
        assert!(sched.is_complete());
        assert_eq!(sched.completed_bytes(), 10_240);
    }

    #[test]
    fn aimd_controller_ramps_and_backs_off() {
        let t0 = Instant::now();
        let mut aimd = AdaptiveConcurrencyController::new(2, 8);
        assert_eq!(aimd.limit(), 2);

        assert_eq!(aimd.on_window(100_000.0, false, t0), 3);
        assert_eq!(aimd.on_window(105_000.0, false, t0), 3); // < +10%
        assert_eq!(aimd.on_window(130_000.0, false, t0), 4); // >= +10%

        assert_eq!(aimd.on_rate_limit(Some(1_000), t0), 2);
        // Inside cooldown: must not increase
        assert_eq!(
            aimd.on_window(500_000.0, false, t0 + Duration::from_millis(500)),
            2
        );
        // After cooldown: scales up again
        assert_eq!(
            aimd.on_window(800_000.0, false, t0 + Duration::from_millis(1_100)),
            3
        );
    }
}
