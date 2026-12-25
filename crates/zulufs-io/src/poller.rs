//! Adaptive hybrid busy-poll / event-sleep reactor poller.
//!
//! Spins with `std::hint::spin_loop()` (zero syscalls) while work is actively arriving,
//! and transitions smoothly into a parked `Condvar` event wait once idle duration exceeds
//! `spin_budget` (default `50 µs`) so idle CPU stays `< 1%`.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

/// Default busy-spin budget before transitioning into parked event wait (`50 µs`).
pub const DEFAULT_SPIN_BUDGET: Duration = Duration::from_micros(50);

/// Default number of spin iterations between clock checks on the hot spin path.
pub const DEFAULT_CLOCK_CHECK_STRIDE: u32 = 16;

/// Configuration for [`AdaptiveHybridPoller`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PollerConfig {
    /// Maximum continuous idle spin duration before parking on the condition variable.
    pub spin_budget: Duration,
    /// Optional upper bound on a single parked wait duration (useful for periodic heartbeats).
    pub max_sleep_duration: Option<Duration>,
    /// Number of empty spin iterations between monotonic clock checks (`>= 1`).
    pub clock_check_stride: u32,
}

impl Default for PollerConfig {
    fn default() -> Self {
        Self {
            spin_budget: DEFAULT_SPIN_BUDGET,
            max_sleep_duration: None,
            clock_check_stride: DEFAULT_CLOCK_CHECK_STRIDE,
        }
    }
}

/// Snapshot of [`AdaptiveHybridPoller`] execution counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PollerStats {
    /// Total poll iterations invoked on the hot path.
    pub spin_polls: u64,
    /// Number of times the poller transitioned from busy-spin to parked sleep.
    pub sleep_transitions: u64,
    /// Cumulative work items completed across all polls.
    pub work_completions: u64,
    /// Total wakeups delivered via [`PollerWaker::wake`].
    pub wakeups: u64,
}

struct WakeState {
    notified: Mutex<bool>,
    cv: Condvar,
    wakeups: AtomicU64,
}

/// Thread-safe handle used by producers or shutdown paths to wake a parked [`AdaptiveHybridPoller`].
#[derive(Clone)]
pub struct PollerWaker {
    state: Arc<WakeState>,
}

impl PollerWaker {
    /// Wakes the associated poller if parked (or records a pending wakeup so the next
    /// sleep transition returns immediately without lost wakeups).
    pub fn wake(&self) {
        self.state.wakeups.fetch_add(1, Ordering::Relaxed);
        let mut notified = self.state.notified.lock();
        *notified = true;
        self.state.cv.notify_one();
    }
}

impl std::fmt::Debug for PollerWaker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PollerWaker")
            .field("wakeups", &self.state.wakeups.load(Ordering::Relaxed))
            .finish()
    }
}

/// Hybrid busy-spin / event-wait poller for single-core reactor loops.
pub struct AdaptiveHybridPoller {
    config: PollerConfig,
    wake_state: Arc<WakeState>,
    idle_since: Option<Instant>,
    empty_spins_since_clock: u32,
    spin_polls: u64,
    sleep_transitions: u64,
    work_completions: u64,
}

impl AdaptiveHybridPoller {
    /// Creates a new poller with the provided [`PollerConfig`].
    pub fn new(mut config: PollerConfig) -> Self {
        if config.clock_check_stride == 0 {
            config.clock_check_stride = 1;
        }
        Self {
            config,
            wake_state: Arc::new(WakeState {
                notified: Mutex::new(false),
                cv: Condvar::new(),
                wakeups: AtomicU64::new(0),
            }),
            idle_since: None,
            empty_spins_since_clock: 0,
            spin_polls: 0,
            sleep_transitions: 0,
            work_completions: 0,
        }
    }

    /// Creates a new poller with the default `50 µs` spin budget.
    pub fn with_default_budget() -> Self {
        Self::new(PollerConfig::default())
    }

    /// Returns a cloneable [`PollerWaker`] bound to this poller.
    pub fn waker(&self) -> PollerWaker {
        PollerWaker {
            state: Arc::clone(&self.wake_state),
        }
    }

    /// Returns the active [`PollerConfig`].
    #[inline]
    pub fn config(&self) -> PollerConfig {
        self.config
    }

    /// Returns a snapshot of accumulated poller statistics.
    #[inline]
    pub fn stats(&self) -> PollerStats {
        PollerStats {
            spin_polls: self.spin_polls,
            sleep_transitions: self.sleep_transitions,
            work_completions: self.work_completions,
            wakeups: self.wake_state.wakeups.load(Ordering::Relaxed),
        }
    }

    /// Executes a single adaptive poll step.
    ///
    /// - If `poll_fn()` returns `n > 0`, resets the idle timer and returns `n` with zero syscalls.
    /// - If `poll_fn()` returns `0` within `spin_budget`, issues `std::hint::spin_loop()` and
    ///   returns `0` with zero syscalls.
    /// - Once continuous idle time reaches `spin_budget`, parks on the condition variable until
    ///   either [`PollerWaker::wake`] fires or `max_sleep_duration` elapses, then returns `0`.
    pub fn poll_once<F>(&mut self, mut poll_fn: F) -> usize
    where
        F: FnMut() -> usize,
    {
        self.spin_polls = self.spin_polls.saturating_add(1);
        let done = poll_fn();
        if done > 0 {
            self.work_completions = self.work_completions.saturating_add(done as u64);
            self.idle_since = None;
            self.empty_spins_since_clock = 0;
            return done;
        }

        if self.config.spin_budget.is_zero() {
            self.park(self.config.max_sleep_duration);
            return 0;
        }

        let idle_start = match self.idle_since {
            Some(ts) => ts,
            None => {
                let now = Instant::now();
                self.idle_since = Some(now);
                self.empty_spins_since_clock = 1;
                std::hint::spin_loop();
                return 0;
            }
        };

        self.empty_spins_since_clock = self.empty_spins_since_clock.saturating_add(1);
        if self.empty_spins_since_clock < self.config.clock_check_stride {
            std::hint::spin_loop();
            return 0;
        }
        self.empty_spins_since_clock = 0;

        if idle_start.elapsed() < self.config.spin_budget {
            std::hint::spin_loop();
            return 0;
        }

        self.park(self.config.max_sleep_duration);
        0
    }

    /// Polls until `poll_fn()` produces `> 0` items or `max_wait` expires.
    ///
    /// Spins with zero syscalls up to `spin_budget`, then sleeps on the condition variable for
    /// the remainder of `max_wait` (or indefinitely if `max_wait` is `None`).
    pub fn poll_until_work<F>(&mut self, mut poll_fn: F, max_wait: Option<Duration>) -> usize
    where
        F: FnMut() -> usize,
    {
        let deadline = max_wait.map(|d| Instant::now() + d);

        loop {
            self.spin_polls = self.spin_polls.saturating_add(1);
            let done = poll_fn();
            if done > 0 {
                self.work_completions = self.work_completions.saturating_add(done as u64);
                self.idle_since = None;
                self.empty_spins_since_clock = 0;
                return done;
            }

            if let Some(dl) = deadline {
                if Instant::now() >= dl {
                    return 0;
                }
            }

            let should_sleep = if self.config.spin_budget.is_zero() {
                true
            } else if let Some(idle_start) = self.idle_since {
                self.empty_spins_since_clock = self.empty_spins_since_clock.saturating_add(1);
                if self.empty_spins_since_clock >= self.config.clock_check_stride {
                    self.empty_spins_since_clock = 0;
                    idle_start.elapsed() >= self.config.spin_budget
                } else {
                    false
                }
            } else {
                self.idle_since = Some(Instant::now());
                self.empty_spins_since_clock = 1;
                false
            };

            if !should_sleep {
                std::hint::spin_loop();
                continue;
            }

            let wait_limit = match (deadline, self.config.max_sleep_duration) {
                (Some(dl), Some(cap)) => {
                    let rem = dl.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        return 0;
                    }
                    Some(rem.min(cap))
                }
                (Some(dl), None) => {
                    let rem = dl.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        return 0;
                    }
                    Some(rem)
                }
                (None, cap) => cap,
            };

            self.park(wait_limit);
        }
    }

    /// Runs a continuous adaptive poll loop until `should_stop()` returns `true`.
    pub fn run_until<F, S>(&mut self, mut poll_fn: F, mut should_stop: S)
    where
        F: FnMut() -> usize,
        S: FnMut() -> bool,
    {
        while !should_stop() {
            let _ = self.poll_once(&mut poll_fn);
        }
    }

    fn park(&mut self, timeout: Option<Duration>) {
        let mut notified = self.wake_state.notified.lock();
        if *notified {
            *notified = false;
            self.idle_since = None;
            self.empty_spins_since_clock = 0;
            return;
        }

        self.sleep_transitions = self.sleep_transitions.saturating_add(1);
        match timeout {
            Some(dur) => {
                let _ = self.wake_state.cv.wait_for(&mut notified, dur);
            }
            None => {
                self.wake_state.cv.wait(&mut notified);
            }
        }
        *notified = false;
        self.idle_since = None;
        self.empty_spins_since_clock = 0;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use super::*;

    #[test]
    fn busy_work_stays_in_zero_syscall_spin_mode() {
        let mut poller = AdaptiveHybridPoller::with_default_budget();
        let mut remaining = 200usize;
        while remaining > 0 {
            let done = poller.poll_once(|| {
                remaining -= 1;
                1
            });
            assert_eq!(done, 1);
        }

        let stats = poller.stats();
        assert_eq!(stats.spin_polls, 200);
        assert_eq!(stats.work_completions, 200);
        assert_eq!(stats.sleep_transitions, 0);
    }

    #[test]
    fn busy_to_sleep_transition_and_wakeup() {
        let mut poller = AdaptiveHybridPoller::new(PollerConfig {
            spin_budget: Duration::from_micros(50),
            max_sleep_duration: Some(Duration::from_millis(200)),
            clock_check_stride: 8,
        });
        let waker = poller.waker();
        let work_ready = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));

        // Phase 1: active burst stays out of sleep.
        for _ in 0..10 {
            assert_eq!(poller.poll_once(|| 1), 1);
        }
        assert_eq!(poller.stats().sleep_transitions, 0);

        // Phase 2: go idle; background thread delivers work after 15 ms and wakes poller.
        let work_ready_bg = Arc::clone(&work_ready);
        let stop_bg = Arc::clone(&stop);
        let bg = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(15));
            work_ready_bg.store(true, Ordering::Release);
            waker.wake();
            std::thread::sleep(Duration::from_millis(5));
            stop_bg.store(true, Ordering::Release);
            waker.wake();
        });

        let got = poller.poll_until_work(
            || usize::from(work_ready.swap(false, Ordering::AcqRel)),
            Some(Duration::from_secs(2)),
        );
        assert_eq!(got, 1);

        // Phase 3: run_until sleeps again until stop signal arrives.
        poller.run_until(|| 0, || stop.load(Ordering::Acquire));

        bg.join().expect("bg thread join");

        let stats = poller.stats();
        assert!(
            stats.sleep_transitions >= 1,
            "expected at least 1 sleep transition during idle window, got {stats:?}"
        );
        assert!(stats.wakeups >= 1);
        assert_eq!(stats.work_completions, 11);
    }
}
