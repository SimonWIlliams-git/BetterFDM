use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::types::CongestionProfile;

/// Configuration for the RTT-aware anti-bufferbloat rate controller.
#[derive(Debug, Clone, PartialEq)]
pub struct PacerConfig {
    pub profile: CongestionProfile,
    pub probe_interval_ms: u64,
    pub additive_step_bps: u64,
    pub multiplicative_beta: f64,
    pub min_rate_bps: u64,
    pub initial_rate_bps: u64,
    pub max_rate_bps: Option<u64>,
    pub baseline_window_secs: u64,
    /// Optional `host:port` endpoints for non-privileged active TCP RTT probes while transferring.
    pub active_probe_targets: Vec<String>,
}

impl Default for PacerConfig {
    fn default() -> Self {
        Self {
            profile: CongestionProfile::Balanced,
            probe_interval_ms: 350,
            additive_step_bps: 262_144,
            multiplicative_beta: 0.75,
            min_rate_bps: 64 * 1024,
            initial_rate_bps: 10 * 1024 * 1024,
            max_rate_bps: None,
            baseline_window_secs: 60,
            active_probe_targets: Vec::new(),
        }
    }
}

/// Instantaneous snapshot of the anti-bufferbloat controller state.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PacerSnapshot {
    pub current_rate_bps: Option<u64>,
    pub baseline_rtt_ms: Option<f64>,
    pub ewma_rtt_ms: Option<f64>,
    pub queue_delay_ms: f64,
    pub observed_bps: f64,
    pub throttled: bool,
}

/// Sliding-window minimum RTT baseline and EWMA tracker for estimating router queue delay.
#[derive(Debug, Clone)]
pub struct RttBaselineTracker {
    window: Duration,
    samples: VecDeque<(Instant, f64)>,
    ewma_ms: Option<f64>,
}

impl RttBaselineTracker {
    /// Creates a new RTT baseline tracker with the specified sliding window duration.
    #[must_use]
    pub fn new(window: Duration) -> Self {
        Self {
            window: window.max(Duration::from_secs(1)),
            samples: VecDeque::new(),
            ewma_ms: None,
        }
    }

    /// Records a new RTT measurement at `now` and returns the estimated router queue delay in ms.
    pub fn observe(&mut self, rtt: Duration, now: Instant) -> f64 {
        let rtt_ms = rtt.as_secs_f64() * 1000.0;
        if !rtt_ms.is_finite() || rtt_ms < 0.0 {
            return self.queue_delay_ms();
        }

        while let Some(&(ts, _)) = self.samples.front() {
            if now.saturating_duration_since(ts) > self.window {
                self.samples.pop_front();
            } else {
                break;
            }
        }
        // Bound sample queue size even under very high request rates.
        if self.samples.len() >= 1024 {
            self.samples.pop_front();
        }
        self.samples.push_back((now, rtt_ms));

        self.ewma_ms = Some(match self.ewma_ms {
            None => rtt_ms,
            Some(prev) => 0.25 * rtt_ms + 0.75 * prev,
        });

        self.queue_delay_ms()
    }

    /// Minimum RTT observed within the active sliding window (milliseconds).
    #[must_use]
    pub fn baseline_ms(&self) -> Option<f64> {
        self.samples
            .iter()
            .map(|&(_, ms)| ms)
            .min_by(f64::total_cmp)
    }

    /// Current EWMA RTT estimate (milliseconds).
    #[must_use]
    pub const fn ewma_ms(&self) -> Option<f64> {
        self.ewma_ms
    }

    /// Estimated router queue delay: `max(0, rtt_ewma - rtt_min_baseline)`.
    #[must_use]
    pub fn queue_delay_ms(&self) -> f64 {
        match (self.ewma_ms, self.baseline_ms()) {
            (Some(ewma), Some(base)) => (ewma - base).max(0.0),
            _ => 0.0,
        }
    }
}

/// LEDBAT/CAKE-inspired delay-based rate controller.
#[derive(Debug, Clone)]
pub struct RateController {
    config: PacerConfig,
    rtt: RttBaselineTracker,
    /// `None` means unthrottled (link not experiencing queue buildup); `Some(bps)` caps throughput.
    dynamic_rate_bps: Option<u64>,
    last_adjustment: Option<Instant>,
}

impl RateController {
    /// Creates a new rate controller from `PacerConfig`.
    #[must_use]
    pub fn new(config: PacerConfig) -> Self {
        let window = Duration::from_secs(config.baseline_window_secs.max(5));
        Self {
            config,
            rtt: RttBaselineTracker::new(window),
            dynamic_rate_bps: None,
            last_adjustment: None,
        }
    }

    /// Feeds an RTT measurement along with recent observed aggregate throughput (`observed_bps`).
    pub fn on_rtt_sample(&mut self, rtt: Duration, observed_bps: f64, now: Instant) -> Option<u64> {
        let queue_delay_ms = self.rtt.observe(rtt, now);

        let Some(high_target_ms) = self.config.profile.target_queue_delay_ms() else {
            self.dynamic_rate_bps = None;
            return self.effective_rate_bps();
        };

        let adjust_interval = Duration::from_millis(self.config.probe_interval_ms.max(50));
        if let Some(last) = self.last_adjustment
            && now.saturating_duration_since(last) < adjust_interval
        {
            return self.effective_rate_bps();
        }

        let high_target = high_target_ms as f64;
        let low_target = high_target * 0.5;
        let beta = self.config.multiplicative_beta.clamp(0.25, 0.95);
        let floor = self.config.min_rate_bps.max(8 * 1024);

        if queue_delay_ms > high_target {
            let reference_bps = self.dynamic_rate_bps.unwrap_or_else(|| {
                if observed_bps.is_finite() && observed_bps >= floor as f64 {
                    observed_bps as u64
                } else {
                    self.config.initial_rate_bps.max(floor)
                }
            });
            let cut = ((reference_bps as f64) * beta).round() as u64;
            self.dynamic_rate_bps = Some(cut.max(floor));
            self.last_adjustment = Some(now);
        } else if queue_delay_ms < low_target
            && let Some(current) = self.dynamic_rate_bps
        {
            let raised = current.saturating_add(self.config.additive_step_bps.max(16 * 1024));
            let next = match self.config.max_rate_bps {
                Some(cap) => raised.min(cap.max(floor)),
                None => raised,
            };
            self.dynamic_rate_bps = Some(next);
            self.last_adjustment = Some(now);
        }

        self.effective_rate_bps()
    }

    /// Updates the static rate cap dynamically at runtime.
    pub fn set_max_rate_bps(&mut self, max_rate_bps: Option<u64>) {
        self.config.max_rate_bps = max_rate_bps;
    }

    /// Updates the congestion profile dynamically at runtime.
    pub fn set_profile(&mut self, profile: CongestionProfile) {
        self.config.profile = profile;
        if profile == CongestionProfile::FullThrottle {
            self.dynamic_rate_bps = None;
        }
    }

    /// Returns the effective byte-per-second ceiling, combining dynamic anti-bufferbloat and static cap.
    #[must_use]
    pub fn effective_rate_bps(&self) -> Option<u64> {
        match (self.dynamic_rate_bps, self.config.max_rate_bps) {
            (Some(dyn_rate), Some(cap)) => Some(dyn_rate.min(cap)),
            (Some(dyn_rate), None) => Some(dyn_rate),
            (None, Some(cap)) => Some(cap),
            (None, None) => None,
        }
    }

    /// Returns a diagnostic snapshot of the controller.
    #[must_use]
    pub fn snapshot(&self, observed_bps: f64) -> PacerSnapshot {
        PacerSnapshot {
            current_rate_bps: self.effective_rate_bps(),
            baseline_rtt_ms: self.rtt.baseline_ms(),
            ewma_rtt_ms: self.rtt.ewma_ms(),
            queue_delay_ms: self.rtt.queue_delay_ms(),
            observed_bps,
            throttled: self.dynamic_rate_bps.is_some(),
        }
    }
}

struct PacerState {
    controller: RateController,
    tokens: f64,
    last_refill: Instant,
    window_bytes: u64,
    window_start: Instant,
    observed_bps: f64,
}

impl PacerState {
    fn record_bytes(&mut self, bytes: u64, now: Instant) {
        self.window_bytes = self.window_bytes.saturating_add(bytes);
        let elapsed = now.saturating_duration_since(self.window_start);
        if elapsed >= Duration::from_millis(250) {
            let inst_bps = self.window_bytes as f64 / elapsed.as_secs_f64().max(0.05);
            self.observed_bps = if self.observed_bps <= 0.0 {
                inst_bps
            } else {
                0.35 * inst_bps + 0.65 * self.observed_bps
            };
            self.window_bytes = 0;
            self.window_start = now;
        }
    }

    fn refill(&mut self, rate_bps: u64, now: Instant) {
        let elapsed = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        self.last_refill = now;
        let burst = ((rate_bps as f64) * 0.25).max(65_536.0);
        self.tokens = (self.tokens + elapsed * rate_bps as f64).min(burst);
    }
}

/// Daemon-wide shared token bucket capping aggregate download throughput across all active jobs.
pub struct GlobalRateLimiter {
    /// Lock-free fast-path mirror of `state.max_rate_bps` (`0` = unlimited).
    limit_atomic: AtomicU64,
    state: Mutex<GlobalLimiterState>,
}

struct GlobalLimiterState {
    max_rate_bps: Option<u64>,
    tokens: f64,
    last_refill: Instant,
}

impl GlobalRateLimiter {
    /// Creates a new shared `GlobalRateLimiter` (`None` or `Some(0)` = unlimited).
    #[must_use]
    pub fn new(max_rate_bps: Option<u64>) -> Arc<Self> {
        let normalized = max_rate_bps.filter(|&v| v > 0);
        let now = Instant::now();
        let initial_tokens = normalized.map_or(65_536.0, |cap| ((cap as f64) * 0.25).max(65_536.0));
        Arc::new(Self {
            limit_atomic: AtomicU64::new(normalized.unwrap_or(0)),
            state: Mutex::new(GlobalLimiterState {
                max_rate_bps: normalized,
                tokens: initial_tokens,
                last_refill: now,
            }),
        })
    }

    /// Updates the global aggregate bandwidth limit dynamically (`None` or `Some(0)` removes the cap).
    pub fn set_limit_bps(&self, max_rate_bps: Option<u64>) {
        let normalized = max_rate_bps.filter(|&v| v > 0);
        if let Ok(mut guard) = self.state.lock() {
            guard.max_rate_bps = normalized;
            guard.last_refill = Instant::now();
            if let Some(cap) = guard.max_rate_bps {
                let burst = ((cap as f64) * 0.25).max(65_536.0);
                guard.tokens = guard.tokens.min(burst);
            }
            self.limit_atomic
                .store(normalized.unwrap_or(0), Ordering::Release);
        }
    }

    /// Returns the currently configured global bandwidth limit in bytes/sec, if any.
    #[must_use]
    pub fn limit_bps(&self) -> Option<u64> {
        let v = self.limit_atomic.load(Ordering::Acquire);
        if v == 0 { None } else { Some(v) }
    }

    /// Acquires `bytes` from the shared global token bucket; returns `false` if `cancel` fires.
    pub async fn acquire(&self, bytes: usize, cancel: &mut watch::Receiver<bool>) -> bool {
        if bytes == 0 || self.limit_atomic.load(Ordering::Acquire) == 0 {
            return true;
        }
        let mut remaining = bytes as f64;
        loop {
            if *cancel.borrow() {
                return false;
            }
            if self.limit_atomic.load(Ordering::Acquire) == 0 {
                return true;
            }
            let wait_dur = {
                let Ok(mut guard) = self.state.lock() else {
                    return true;
                };
                let Some(rate_bps) = guard.max_rate_bps else {
                    return true;
                };
                let rate_bps = rate_bps.max(1);
                let now = Instant::now();
                let elapsed = now
                    .saturating_duration_since(guard.last_refill)
                    .as_secs_f64();
                guard.last_refill = now;
                let burst = ((rate_bps as f64) * 0.25).max(65_536.0);
                guard.tokens = (guard.tokens + elapsed * rate_bps as f64).min(burst);

                if guard.tokens >= remaining {
                    guard.tokens -= remaining;
                    return true;
                }
                if guard.tokens > 0.0 {
                    remaining -= guard.tokens;
                    guard.tokens = 0.0;
                }
                let needed_secs = (remaining / rate_bps as f64).clamp(0.002, 0.05);
                Duration::from_secs_f64(needed_secs)
            };

            tokio::select! {
                biased;
                res = cancel.changed() => {
                    if res.is_err() || *cancel.borrow() {
                        return false;
                    }
                }
                _ = tokio::time::sleep(wait_dur) => {}
            }
        }
    }
}

/// Shared asynchronous token-bucket pacer driven by passive and optional active RTT signals.
pub struct TokenBucketPacer {
    config: PacerConfig,
    state: Mutex<PacerState>,
    global: Option<Arc<GlobalRateLimiter>>,
}

impl TokenBucketPacer {
    /// Creates a new shared `TokenBucketPacer`.
    #[must_use]
    pub fn new(config: PacerConfig) -> Arc<Self> {
        Self::with_global(config, None)
    }

    /// Creates a new shared `TokenBucketPacer` linked to an optional daemon-wide `GlobalRateLimiter`.
    #[must_use]
    pub fn with_global(config: PacerConfig, global: Option<Arc<GlobalRateLimiter>>) -> Arc<Self> {
        let now = Instant::now();
        let initial_tokens = config
            .max_rate_bps
            .map_or(65_536.0, |cap| ((cap as f64) * 0.25).max(65_536.0));
        Arc::new(Self {
            state: Mutex::new(PacerState {
                controller: RateController::new(config.clone()),
                tokens: initial_tokens,
                last_refill: now,
                window_bytes: 0,
                window_start: now,
                observed_bps: 0.0,
            }),
            config,
            global,
        })
    }

    /// Dynamically updates this pacer's per-transfer rate cap at runtime.
    pub fn set_max_rate_bps(&self, max_rate_bps: Option<u64>) {
        if let Ok(mut guard) = self.state.lock() {
            guard.controller.set_max_rate_bps(max_rate_bps);
        }
    }

    /// Dynamically updates this pacer's congestion profile at runtime.
    pub fn set_profile(&self, profile: CongestionProfile) {
        if let Ok(mut guard) = self.state.lock() {
            guard.controller.set_profile(profile);
        }
    }

    /// Records an observed RTT measurement (from HTTP headers/TTFB or active probe).
    pub fn record_rtt(&self, rtt: Duration) {
        self.record_rtt_at(rtt, Instant::now());
    }

    /// Deterministic variant of `record_rtt` for testing.
    pub fn record_rtt_at(&self, rtt: Duration, now: Instant) {
        if let Ok(mut guard) = self.state.lock() {
            let observed = guard.observed_bps;
            guard.controller.on_rtt_sample(rtt, observed, now);
        }
    }

    /// Returns a snapshot of current RTT metrics and pacing ceiling.
    #[must_use]
    pub fn snapshot(&self) -> PacerSnapshot {
        self.state.lock().map_or(
            PacerSnapshot {
                current_rate_bps: self.config.max_rate_bps,
                baseline_rtt_ms: None,
                ewma_rtt_ms: None,
                queue_delay_ms: 0.0,
                observed_bps: 0.0,
                throttled: false,
            },
            |guard| guard.controller.snapshot(guard.observed_bps),
        )
    }

    /// Acquires permission to consume `bytes` from the network without exceeding the pacer rate.
    ///
    /// Returns `false` if `cancel` becomes `true` while waiting for tokens.
    pub async fn acquire(&self, bytes: usize, cancel: &mut watch::Receiver<bool>) -> bool {
        if bytes == 0 {
            return true;
        }
        if let Some(ref global) = self.global
            && !global.acquire(bytes, cancel).await
        {
            return false;
        }
        let mut remaining = bytes as f64;

        loop {
            if *cancel.borrow() {
                return false;
            }

            let wait_dur = {
                let Ok(mut guard) = self.state.lock() else {
                    return true;
                };
                let now = Instant::now();
                let Some(rate_bps) = guard.controller.effective_rate_bps() else {
                    guard.record_bytes(bytes as u64, now);
                    return true;
                };
                let rate_bps = rate_bps.max(1);
                guard.refill(rate_bps, now);

                if guard.tokens >= remaining {
                    guard.tokens -= remaining;
                    guard.record_bytes(bytes as u64, now);
                    return true;
                }

                if guard.tokens > 0.0 {
                    remaining -= guard.tokens;
                    guard.tokens = 0.0;
                }

                let needed_secs = (remaining / rate_bps as f64).clamp(0.002, 0.05);
                Duration::from_secs_f64(needed_secs)
            };

            tokio::select! {
                biased;
                res = cancel.changed() => {
                    if res.is_err() || *cancel.borrow() {
                        return false;
                    }
                }
                _ = tokio::time::sleep(wait_dur) => {}
            }
        }
    }

    /// Spawns a non-privileged active TCP RTT probe loop when configured and not in `FullThrottle`.
    ///
    /// Stops automatically when `cancel` signals `true` or the returned handle is aborted.
    #[must_use]
    pub fn spawn_active_probe_loop(
        self: &Arc<Self>,
        mut cancel: watch::Receiver<bool>,
    ) -> Option<JoinHandle<()>> {
        if self.config.profile == CongestionProfile::FullThrottle
            || self.config.active_probe_targets.is_empty()
        {
            return None;
        }

        let pacer = Arc::clone(self);
        let targets = self.config.active_probe_targets.clone();
        let interval = Duration::from_millis(self.config.probe_interval_ms.max(100));

        Some(tokio::spawn(async move {
            let mut target_idx = 0usize;
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    biased;
                    res = cancel.changed() => {
                        if res.is_err() || *cancel.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        if *cancel.borrow() {
                            break;
                        }
                        let Some(target) = targets.get(target_idx % targets.len()) else {
                            break;
                        };
                        target_idx = target_idx.wrapping_add(1);

                        let start = Instant::now();
                        let connect_res = tokio::time::timeout(
                            Duration::from_millis(750),
                            TcpStream::connect(target),
                        )
                        .await;

                        if let Ok(Ok(stream)) = connect_res {
                            let rtt = start.elapsed();
                            drop(stream);
                            pacer.record_rtt(rtt);
                        }
                    }
                }
            }
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rate_controller_throttles_on_bufferbloat_and_recovers() {
        let cfg = PacerConfig {
            profile: CongestionProfile::Realtime, // +10 ms threshold
            probe_interval_ms: 100,
            additive_step_bps: 500_000,
            multiplicative_beta: 0.75,
            min_rate_bps: 100_000,
            initial_rate_bps: 4_000_000,
            max_rate_bps: None,
            baseline_window_secs: 60,
            active_probe_targets: Vec::new(),
        };
        let mut ctrl = RateController::new(cfg);
        let t0 = Instant::now();

        // Establish 20 ms clean baseline -> remains unthrottled.
        assert_eq!(
            ctrl.on_rtt_sample(Duration::from_millis(20), 8_000_000.0, t0),
            None
        );
        assert_eq!(
            ctrl.on_rtt_sample(
                Duration::from_millis(21),
                8_000_000.0,
                t0 + Duration::from_millis(150)
            ),
            None
        );

        // Spike RTT to 80 ms repeatedly so EWMA exceeds baseline + 10 ms -> must throttle!
        let mut throttled_rate = None;
        for step in 1..=6 {
            throttled_rate = ctrl.on_rtt_sample(
                Duration::from_millis(80),
                8_000_000.0,
                t0 + Duration::from_millis(150 * (step + 1)),
            );
        }
        let first_cut = throttled_rate.expect("controller should throttle under high queue delay");
        assert!(
            first_cut < 8_000_000,
            "expected multiplicative cut below observed 8 MB/s, got {first_cut}"
        );

        // RTT returns to baseline 20 ms -> EWMA drops below low_target (5 ms) and rate recovers.
        let mut recovered = first_cut;
        for step in 1..=15 {
            if let Some(r) = ctrl.on_rtt_sample(
                Duration::from_millis(20),
                recovered as f64,
                t0 + Duration::from_millis(1_500 + 150 * step),
            ) {
                recovered = r;
            }
        }
        assert!(
            recovered > first_cut,
            "expected additive recovery above {first_cut}, got {recovered}"
        );
    }

    #[test]
    fn full_throttle_never_applies_dynamic_rtt_backoff() {
        let cfg = PacerConfig {
            profile: CongestionProfile::FullThrottle,
            max_rate_bps: None,
            ..PacerConfig::default()
        };
        let mut ctrl = RateController::new(cfg);
        let t0 = Instant::now();
        assert_eq!(
            ctrl.on_rtt_sample(Duration::from_millis(10), 10_000_000.0, t0),
            None
        );
        for i in 1..=8 {
            assert_eq!(
                ctrl.on_rtt_sample(
                    Duration::from_millis(250),
                    10_000_000.0,
                    t0 + Duration::from_millis(400 * i)
                ),
                None
            );
        }
    }

    #[tokio::test]
    async fn token_bucket_pacer_enforces_configured_rate() {
        let pacer = TokenBucketPacer::new(PacerConfig {
            profile: CongestionProfile::FullThrottle,
            max_rate_bps: Some(500_000), // 500 KB/s (initial burst = 125 KB)
            ..PacerConfig::default()
        });
        let (_tx, mut rx) = watch::channel(false);

        let start = Instant::now();
        // Consume 225 KB -> 125 KB burst + 100 KB paced at 500 KB/s (~200 ms)
        assert!(pacer.acquire(125_000, &mut rx).await);
        assert!(pacer.acquire(100_000, &mut rx).await);
        let elapsed = start.elapsed();
        assert!(
            elapsed >= Duration::from_millis(140),
            "expected pacing delay >= 140ms, got {elapsed:?}"
        );
    }
}
