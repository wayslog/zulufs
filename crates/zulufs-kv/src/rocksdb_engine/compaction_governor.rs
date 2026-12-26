//! Foreground-I/O-queue-aware [`DynamicCompactionGovernor`] and live RocksDB telemetry
//! (`ADR-0001` / Milestone M5 `#6`).
//!
//! Because `librocksdb-sys`'s C API (`c.h`) exposes open-time `set_auto_tuned_ratelimiter`
//! without a runtime `rocksdb_ratelimiter_set_bytes_per_second` symbol, runtime tail-latency
//! protection toggles RocksDB's supported live per-CF `disable_auto_compactions` option across
//! durable non-ephemeral column families while enforcing an L0 file-count emergency resume
//! safety valve so MemTable write stalls never occur.

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

/// Thresholds governing [`DynamicCompactionGovernor`] foreground burst protection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionGovernorConfig {
    /// Pause background auto-compactions when foreground in-flight writes reach this watermark.
    pub high_write_watermark: u32,
    /// Pause background auto-compactions when foreground in-flight reads reach this watermark.
    pub high_read_watermark: u32,
    /// Safety valve: immediately resume auto-compactions if any durable CF reaches this many L0 files.
    pub l0_emergency_resume_trigger: u64,
    /// Explicit positive rate limit (`<=` this value in bytes/sec) triggers compaction pause.
    pub throttle_threshold_bps: i64,
}

impl Default for CompactionGovernorConfig {
    fn default() -> Self {
        Self {
            high_write_watermark: 32,
            high_read_watermark: 64,
            l0_emergency_resume_trigger: 16,
            throttle_threshold_bps: 32 * 1024 * 1024,
        }
    }
}

/// Action taken by [`DynamicCompactionGovernor`] during a pressure evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompactionGovernorAction {
    /// Current pause/resume state was already optimal.
    Unchanged {
        compactions_paused: bool,
        max_l0_files: u64,
    },
    /// Durable CF auto-compactions were paused to protect foreground tail latency.
    PausedForForegroundBurst { max_l0_files: u64 },
    /// Durable CF auto-compactions were resumed after foreground burst subsided.
    ResumedNormal { max_l0_files: u64 },
    /// Durable CF auto-compactions were force-resumed because L0 approached stall threshold.
    EmergencyResumedForL0 { max_l0_files: u64 },
}

/// Live telemetry snapshot extracted from a [`crate::RocksDbEngine`] instance.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RocksDbTelemetrySnapshot {
    /// Sum of `rocksdb.total-sst-files-size` across all live column families.
    pub total_sst_files_bytes: u64,
    /// Sum of `rocksdb.cur-size-all-mem-tables` across all live column families.
    pub cur_memtable_bytes: u64,
    /// Sum of `rocksdb.estimate-pending-compaction-bytes` across all live column families.
    pub estimated_pending_compaction_bytes: u64,
    /// Maximum `rocksdb.num-files-at-level0` observed across durable non-ephemeral CFs.
    pub max_l0_files: u64,
    /// Cumulative logical key+value bytes written through this engine handle.
    pub logical_bytes_written: u64,
    /// Estimated write amplification factor (`(sst + memtable) / logical_bytes_written`).
    pub estimated_waf: f64,
    /// Whether durable CF auto-compactions are currently paused by the governor.
    pub compactions_paused: bool,
    /// Current logical compaction rate limit in bytes/sec (`0` = unlimited).
    pub configured_rate_limit_bytes_per_sec: i64,
    /// Number of transitions into paused state.
    pub pause_transitions: u64,
    /// Number of normal transitions back to resumed state.
    pub resume_transitions: u64,
    /// Number of emergency L0 safety-valve resumptions.
    pub emergency_l0_resumes: u64,
}

/// Coordinates live RocksDB compaction throttling and tracks engine write/compaction telemetry.
pub struct DynamicCompactionGovernor {
    config: CompactionGovernorConfig,
    compactions_paused: AtomicBool,
    configured_rate_limit_bps: AtomicI64,
    last_in_flight_writes: std::sync::atomic::AtomicU32,
    last_in_flight_reads: std::sync::atomic::AtomicU32,
    logical_bytes_written: AtomicU64,
    pause_transitions: AtomicU64,
    resume_transitions: AtomicU64,
    emergency_l0_resumes: AtomicU64,
    transition_lock: Mutex<()>,
}

impl DynamicCompactionGovernor {
    /// Creates a new governor initialized with `config` and open-time `initial_rate_limit_bps`.
    pub fn new(config: CompactionGovernorConfig, initial_rate_limit_bps: i64) -> Self {
        Self {
            config,
            compactions_paused: AtomicBool::new(false),
            configured_rate_limit_bps: AtomicI64::new(initial_rate_limit_bps.max(0)),
            last_in_flight_writes: std::sync::atomic::AtomicU32::new(0),
            last_in_flight_reads: std::sync::atomic::AtomicU32::new(0),
            logical_bytes_written: AtomicU64::new(0),
            pause_transitions: AtomicU64::new(0),
            resume_transitions: AtomicU64::new(0),
            emergency_l0_resumes: AtomicU64::new(0),
            transition_lock: Mutex::new(()),
        }
    }

    /// Returns the last observed `(in_flight_writes, in_flight_reads)` foreground pressure.
    #[inline]
    pub fn last_foreground_pressure(&self) -> (u32, u32) {
        (
            self.last_in_flight_writes.load(Ordering::Acquire),
            self.last_in_flight_reads.load(Ordering::Acquire),
        )
    }

    /// Returns the governor configuration.
    #[inline]
    pub fn config(&self) -> &CompactionGovernorConfig {
        &self.config
    }

    /// Runs `f(compactions_paused)` serialized under `transition_lock` so CF creation/recreation
    /// can never miss a concurrent pause/resume transition (`R1 P1-1`).
    pub(crate) fn with_transition_lock<R>(&self, f: impl FnOnce(bool) -> R) -> R {
        let _guard = self.transition_lock.lock();
        f(self.compactions_paused.load(Ordering::Acquire))
    }

    /// Returns whether durable CF auto-compactions are currently paused.
    #[inline]
    pub fn is_compactions_paused(&self) -> bool {
        self.compactions_paused.load(Ordering::Acquire)
    }

    /// Records logical bytes written for WAF estimation.
    #[inline]
    pub fn record_logical_bytes(&self, bytes: u64) {
        self.logical_bytes_written
            .fetch_add(bytes, Ordering::Relaxed);
    }

    /// Updates the configured logical rate limit (`0` = unlimited).
    #[inline]
    pub fn set_rate_limit_bps(&self, bytes_per_sec: i64) {
        self.configured_rate_limit_bps
            .store(bytes_per_sec.max(0), Ordering::Release);
    }

    /// Returns the current configured logical rate limit in bytes/sec.
    #[inline]
    pub fn rate_limit_bps(&self) -> i64 {
        self.configured_rate_limit_bps.load(Ordering::Acquire)
    }

    /// Updates the configured logical rate limit (`0` = unlimited) and atomically re-evaluates
    /// against the last observed foreground I/O pressure under `transition_lock` (`R3 P2-1`).
    pub fn set_rate_limit_and_evaluate<F>(
        &self,
        bytes_per_sec: i64,
        max_l0_files: u64,
        apply_fn: F,
    ) -> zulufs_common::Result<CompactionGovernorAction>
    where
        F: FnOnce(bool) -> zulufs_common::Result<()>,
    {
        let _guard = self.transition_lock.lock();
        self.configured_rate_limit_bps
            .store(bytes_per_sec.max(0), Ordering::Release);
        let in_flight_writes = self.last_in_flight_writes.load(Ordering::Acquire);
        let in_flight_reads = self.last_in_flight_reads.load(Ordering::Acquire);
        self.evaluate_and_apply_locked(in_flight_writes, in_flight_reads, max_l0_files, apply_fn)
    }

    /// Evaluates whether durable CFs should be paused and applies `apply_fn` atomically on state changes.
    pub fn evaluate_and_apply<F>(
        &self,
        in_flight_writes: u32,
        in_flight_reads: u32,
        max_l0_files: u64,
        apply_fn: F,
    ) -> zulufs_common::Result<CompactionGovernorAction>
    where
        F: FnOnce(bool) -> zulufs_common::Result<()>,
    {
        let _guard = self.transition_lock.lock();
        self.last_in_flight_writes
            .store(in_flight_writes, Ordering::Release);
        self.last_in_flight_reads
            .store(in_flight_reads, Ordering::Release);
        self.evaluate_and_apply_locked(in_flight_writes, in_flight_reads, max_l0_files, apply_fn)
    }

    fn evaluate_and_apply_locked<F>(
        &self,
        in_flight_writes: u32,
        in_flight_reads: u32,
        max_l0_files: u64,
        apply_fn: F,
    ) -> zulufs_common::Result<CompactionGovernorAction>
    where
        F: FnOnce(bool) -> zulufs_common::Result<()>,
    {
        let currently_paused = self.compactions_paused.load(Ordering::Acquire);
        let rate_bps = self.configured_rate_limit_bps.load(Ordering::Acquire);

        let l0_emergency = max_l0_files >= self.config.l0_emergency_resume_trigger;
        let under_burst = in_flight_writes >= self.config.high_write_watermark
            || in_flight_reads >= self.config.high_read_watermark
            || (rate_bps > 0 && rate_bps <= self.config.throttle_threshold_bps);

        let desired_pause = !l0_emergency && under_burst;
        if desired_pause == currently_paused {
            return Ok(CompactionGovernorAction::Unchanged {
                compactions_paused: currently_paused,
                max_l0_files,
            });
        }

        // Publish `desired_pause` before `apply_fn` under `transition_lock` (reverting on Err) so
        // any concurrent CF creation/recreation observes the new state (`R2 P2-12`).
        self.compactions_paused
            .store(desired_pause, Ordering::Release);
        if let Err(err) = apply_fn(desired_pause) {
            self.compactions_paused
                .store(currently_paused, Ordering::Release);
            return Err(err);
        }

        if desired_pause {
            self.pause_transitions.fetch_add(1, Ordering::Relaxed);
            Ok(CompactionGovernorAction::PausedForForegroundBurst { max_l0_files })
        } else if l0_emergency {
            self.emergency_l0_resumes.fetch_add(1, Ordering::Relaxed);
            Ok(CompactionGovernorAction::EmergencyResumedForL0 { max_l0_files })
        } else {
            self.resume_transitions.fetch_add(1, Ordering::Relaxed);
            Ok(CompactionGovernorAction::ResumedNormal { max_l0_files })
        }
    }

    /// Builds a [`RocksDbTelemetrySnapshot`] from aggregated live RocksDB property counters.
    pub fn snapshot(
        &self,
        total_sst_files_bytes: u64,
        cur_memtable_bytes: u64,
        estimated_pending_compaction_bytes: u64,
        max_l0_files: u64,
    ) -> RocksDbTelemetrySnapshot {
        let logical_bytes_written = self.logical_bytes_written.load(Ordering::Relaxed);
        let on_disk_and_mem = total_sst_files_bytes.saturating_add(cur_memtable_bytes);
        let estimated_waf = if logical_bytes_written == 0 {
            0.0
        } else {
            on_disk_and_mem as f64 / logical_bytes_written as f64
        };
        RocksDbTelemetrySnapshot {
            total_sst_files_bytes,
            cur_memtable_bytes,
            estimated_pending_compaction_bytes,
            max_l0_files,
            logical_bytes_written,
            estimated_waf,
            compactions_paused: self.compactions_paused.load(Ordering::Acquire),
            configured_rate_limit_bytes_per_sec: self
                .configured_rate_limit_bps
                .load(Ordering::Acquire),
            pause_transitions: self.pause_transitions.load(Ordering::Relaxed),
            resume_transitions: self.resume_transitions.load(Ordering::Relaxed),
            emergency_l0_resumes: self.emergency_l0_resumes.load(Ordering::Relaxed),
        }
    }
}
