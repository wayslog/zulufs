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
    external_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

/// Thread-safe handle used by producers or shutdown paths to wake a parked [`AdaptiveHybridPoller`].
#[derive(Clone)]
pub struct PollerWaker {
    state: Arc<WakeState>,
}

impl PollerWaker {
    /// Registers an optional external wakeup callback (e.g. writing to a Linux `eventfd`)
    /// invoked on every [`PollerWaker::wake`] so kernel-fd `poll(2)` / `io_uring` waits unblock immediately.
    pub fn set_wake_hook(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *self.state.external_hook.lock() = Some(hook);
    }

    /// Wakes the associated poller if parked (or records a pending wakeup so the next
    /// sleep transition returns immediately without lost wakeups).
    pub fn wake(&self) {
        self.state.wakeups.fetch_add(1, Ordering::Relaxed);
        let hook = {
            let mut notified = self.state.notified.lock();
            *notified = true;
            self.state.cv.notify_one();
            self.state.external_hook.lock().clone()
        };
        if let Some(hook) = hook {
            hook();
        }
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
                external_hook: Mutex::new(None),
            }),
            idle_since: None,
            empty_spins_since_clock: 0,
            spin_polls: 0,
            sleep_transitions: 0,
            work_completions: 0,
        }
    }

    /// Returns a cloneable [`PollerWaker`] bound to this poller.
    pub fn waker(&self) -> PollerWaker {
        PollerWaker {
            state: Arc::clone(&self.wake_state),
        }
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

    fn record_work(&mut self, done: usize) {
        self.work_completions = self.work_completions.saturating_add(done as u64);
        self.idle_since = None;
        self.empty_spins_since_clock = 0;
    }

    fn should_sleep_after_empty_poll(&mut self) -> bool {
        if self.config.spin_budget.is_zero() {
            return true;
        }
        let Some(idle_start) = self.idle_since else {
            self.idle_since = Some(Instant::now());
            self.empty_spins_since_clock = 1;
            return false;
        };
        self.empty_spins_since_clock = self.empty_spins_since_clock.saturating_add(1);
        if self.empty_spins_since_clock < self.config.clock_check_stride {
            return false;
        }
        self.empty_spins_since_clock = 0;
        idle_start.elapsed() >= self.config.spin_budget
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
            self.record_work(done);
            return done;
        }
        if !self.should_sleep_after_empty_poll() {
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
                self.record_work(done);
                return done;
            }
            if deadline.is_some_and(|dl| Instant::now() >= dl) {
                return 0;
            }
            if !self.should_sleep_after_empty_poll() {
                std::hint::spin_loop();
                continue;
            }

            let wait_limit = match (deadline, self.config.max_sleep_duration) {
                (Some(dl), cap) => {
                    let rem = dl.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        return 0;
                    }
                    Some(cap.map_or(rem, |c| rem.min(c)))
                }
                (None, cap) => cap,
            };
            self.park(wait_limit);
        }
    }

    /// Runs a single armed kernel-wait poll step (`spin -> arm -> post-arm re-poll -> wait_fn`),
    /// preventing lost interrupts between `ibv_req_notify_cq` and `poll(2)` / `io_uring` sleep.
    pub fn poll_once_armed<P, A, W>(
        &mut self,
        mut poll_fn: P,
        mut arm_fn: A,
        mut wait_fn: W,
    ) -> usize
    where
        P: FnMut() -> usize,
        A: FnMut(),
        W: FnMut(Option<Duration>),
    {
        self.spin_polls = self.spin_polls.saturating_add(1);
        let done = poll_fn();
        if done > 0 {
            self.record_work(done);
            return done;
        }
        if !self.should_sleep_after_empty_poll() {
            std::hint::spin_loop();
            return 0;
        }
        self.park_armed(
            &mut poll_fn,
            &mut arm_fn,
            &mut wait_fn,
            self.config.max_sleep_duration,
        )
    }

    /// Polls until `poll_fn()` produces `> 0` items or `max_wait` expires using an armed kernel-fd
    /// sleep callback (`ibv_comp_channel` + `wake_eventfd` / `io_uring`).
    pub fn poll_until_work_armed<P, A, W>(
        &mut self,
        mut poll_fn: P,
        mut arm_fn: A,
        mut wait_fn: W,
        max_wait: Option<Duration>,
    ) -> usize
    where
        P: FnMut() -> usize,
        A: FnMut(),
        W: FnMut(Option<Duration>),
    {
        let deadline = max_wait.map(|d| Instant::now() + d);

        loop {
            self.spin_polls = self.spin_polls.saturating_add(1);
            let done = poll_fn();
            if done > 0 {
                self.record_work(done);
                return done;
            }
            if deadline.is_some_and(|dl| Instant::now() >= dl) {
                return 0;
            }
            if !self.should_sleep_after_empty_poll() {
                std::hint::spin_loop();
                continue;
            }

            let wait_limit = match (deadline, self.config.max_sleep_duration) {
                (Some(dl), cap) => {
                    let rem = dl.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        return 0;
                    }
                    Some(cap.map_or(rem, |c| rem.min(c)))
                }
                (None, cap) => cap,
            };
            let post_arm = self.park_armed(&mut poll_fn, &mut arm_fn, &mut wait_fn, wait_limit);
            if post_arm > 0 {
                return post_arm;
            }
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

    fn park_armed<P, A, W>(
        &mut self,
        poll_fn: &mut P,
        arm_fn: &mut A,
        wait_fn: &mut W,
        timeout: Option<Duration>,
    ) -> usize
    where
        P: FnMut() -> usize,
        A: FnMut(),
        W: FnMut(Option<Duration>),
    {
        // Step 1: Arm kernel completion notifications (e.g., `ibv_req_notify_cq(cq, 0)`).
        arm_fn();
        // Step 2: Mandatory post-arm re-poll closes the lost-interrupt window.
        let post_arm_done = poll_fn();
        if post_arm_done > 0 {
            self.record_work(post_arm_done);
            return post_arm_done;
        }
        // Step 3: Check and consume pending software wakeup before entering kernel wait.
        {
            let mut notified = self.wake_state.notified.lock();
            if *notified {
                *notified = false;
                self.idle_since = None;
                self.empty_spins_since_clock = 0;
                return 0;
            }
        }
        // Step 4: Enter kernel wait (`poll(2)` / `io_uring`) on `[comp_channel_fd, wake_eventfd]`.
        // Do NOT clear `notified` after `wait_fn` returns, otherwise a concurrent `PollerWaker::wake()`
        // firing right as `wait_fn` returns would be lost!
        self.sleep_transitions = self.sleep_transitions.saturating_add(1);
        wait_fn(timeout);
        self.idle_since = None;
        self.empty_spins_since_clock = 0;
        0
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

    #[test]
    fn armed_poller_invokes_wake_hook_and_never_loses_wakeup() {
        let mut poller = AdaptiveHybridPoller::new(PollerConfig {
            spin_budget: Duration::from_micros(10),
            max_sleep_duration: Some(Duration::from_millis(50)),
            clock_check_stride: 1,
        });
        let waker = poller.waker();
        let hook_fires = Arc::new(AtomicU64::new(0));
        let hook_fires_c = Arc::clone(&hook_fires);
        waker.set_wake_hook(Arc::new(move || {
            hook_fires_c.fetch_add(1, Ordering::Relaxed);
        }));

        // Post-arm immediate work short-circuits before wait_fn.
        let polls = Arc::new(AtomicU64::new(0));
        let armed = Arc::new(AtomicU64::new(0));
        let waited = Arc::new(AtomicU64::new(0));
        let p_c = Arc::clone(&polls);
        let a_c = Arc::clone(&armed);
        let w_c = Arc::clone(&waited);
        let got = poller.poll_until_work_armed(
            move || {
                let n = p_c.fetch_add(1, Ordering::Relaxed);
                usize::from(n >= 3)
            },
            move || {
                a_c.fetch_add(1, Ordering::Relaxed);
            },
            move |_| {
                w_c.fetch_add(1, Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(2));
            },
            Some(Duration::from_millis(500)),
        );
        assert_eq!(got, 1);

        // Wake firing while wait_fn is returning must NOT be clobbered by park_armed!
        // Prime `idle_since` and wait past `spin_budget` so `got2` actually enters `park_armed`.
        assert_eq!(poller.poll_once_armed(|| 0, || {}, |_| {}), 0);
        std::thread::sleep(Duration::from_micros(50));
        let waker_bg = poller.waker();
        let armed2 = Arc::new(AtomicU64::new(0));
        let a2 = Arc::clone(&armed2);
        let got2 = poller.poll_once_armed(
            || 0,
            move || {
                a2.fetch_add(1, Ordering::Relaxed);
            },
            move |_| {
                waker_bg.wake();
            },
        );
        assert_eq!(got2, 0);
        assert_eq!(armed2.load(Ordering::Relaxed), 1);
        // Subsequent park_armed must observe the pending software wakeup and skip wait_fn.
        let waited_after_wake = Arc::new(AtomicU64::new(0));
        let ww = Arc::clone(&waited_after_wake);
        assert_eq!(poller.poll_once_armed(|| 0, || {}, |_| {}), 0);
        std::thread::sleep(Duration::from_micros(50));
        let _ = poller.poll_once_armed(
            || 0,
            || {},
            move |_| {
                ww.fetch_add(1, Ordering::Relaxed);
            },
        );
        assert_eq!(waited_after_wake.load(Ordering::Relaxed), 0);
        assert!(hook_fires.load(Ordering::Relaxed) >= 1);
    }
}
