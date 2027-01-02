//! Autonomous background daemon loops and foreground-I/O-aware health supervisor for a per-drive
//! `Storage Target` (`ADR-0001`, `ADR-0002`, `ADR-0003`, `ADR-0010`, `ADR-0012`):
//!
//! 1. **`IoHealthTracker` & `DynamicCompactionGovernor` bridge**: tracks live `in_flight` R/W
//!    queue depth and rolling `P99` local latency (`µs`), driving `KvEngine::notify_foreground_io_pressure`.
//! 2. **`< 1 ms` `Fenced In-Place` Fatal Media Self-Fencing**: revokes the local `TargetLeaseAnchor`
//!    immediately upon `EIO`/`ENODEV`/`EROFS` and retries `PlacementReportFatalIo` in the background.
//! 3. **Bounded-Concurrency `4a -> 4b -> Serving` & `PurgeRetiredChain` Worker**: polls
//!    `PlacementPollHealingTasks`, reports live `4a` byte progress for `4-Gate` pivots and
//!    `Target Drain`, and reclaims retired replica slots safely via `HopChannel::AdminBg`.
//! 4. **Chain-Neighbor `Perseus` + `Panorama` Health/Witness Prober**: probes direct CRAQ chain
//!    neighbors via `StoragePing` (`0` $O(N^2)$ cluster broadcasts) and reports QD-normalized P99.
//! 5. **Reactive Single-Chunk Bit-Rot Point-Repair + Foreground-Aware `BackgroundScrubber`**.
//! 6. **Idle-Gated `ProgressiveZeroWarmer` & Layer-4 Sparse-Slab Evacuation (`popcount <= 3`)**.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::{Notify, Semaphore, mpsc};
use zulufs_common::{
    CapacityFailedHealReport, CatchUpDeltaReport, CatchUpProgressReport, ChainId, ChunkId,
    ChunkVersion, HealingTask, PeerWitnessReport, PollHealingTasksReq, PollHealingTasksResp,
    RackId, ReportFatalIoReq, ReportHealthAndWitnessReq, RpcOpCode, SliceId, TargetId,
    WireFrameHeader, ZulufsError,
};
use zulufs_io::HopChannel;
use zulufs_kv::KvEngine;
use zulufs_transport::EndpointAddr;

use crate::craq::pipeline::fetch_chunk_raw_from_peer;
use crate::rpc_server::StorageRpcServer;

const LATENCY_RING_LEN: usize = 256;
const HEAL_RETRY_BASE_BACKOFF_MS: u64 = 250;
const HEAL_RETRY_MAX_BACKOFF_MS: u64 = 4_000;

#[inline]
const fn healing_task_chain_id(task: &HealingTask) -> ChainId {
    match *task {
        HealingTask::RunCatchUp4a { chain_id, .. }
        | HealingTask::RunPromote4b { chain_id, .. }
        | HealingTask::PurgeRetiredChain { chain_id, .. }
        | HealingTask::EstimateCatchUpDelta { chain_id } => chain_id,
    }
}

fn order_eligible_healing_tasks(
    tasks: &[HealingTask],
    active: &HashMap<ChainId, ActiveHealHandle>,
    retry_backoff: &HashMap<ChainId, (u32, Instant)>,
    now: Instant,
    rr_cursor: usize,
) -> Vec<HealingTask> {
    let mut eligible: Vec<HealingTask> = tasks
        .iter()
        .copied()
        .filter(|task| {
            let cid = healing_task_chain_id(task);
            if active.contains_key(&cid) {
                return false;
            }
            retry_backoff
                .get(&cid)
                .is_none_or(|&(_, next_eligible_at)| now >= next_eligible_at)
        })
        .collect();
    if eligible.len() > 1 {
        let shift = rr_cursor % eligible.len();
        eligible.rotate_left(shift);
    }
    eligible
}

fn capacity_failure_required_bytes(err: &ZulufsError) -> Option<u64> {
    match err {
        ZulufsError::NoSpaceHard { .. } => Some(0),
        ZulufsError::NoSpaceSoftWatermark { required_bytes, .. } => Some(*required_bytes),
        _ => None,
    }
}

#[derive(Clone, Copy)]
struct LatencySample {
    recorded_at: Instant,
    elapsed_us: u64,
    qd_at_sample: u32,
    reported: bool,
}

struct ActiveHealHandle {
    task: HealingTask,
    cancel: Arc<AtomicBool>,
}

fn same_healing_assignment(running: &HealingTask, current: &HealingTask) -> bool {
    match (running, current) {
        (
            HealingTask::RunCatchUp4a {
                chain_id: c1,
                replace_member: r1,
            },
            HealingTask::RunCatchUp4a {
                chain_id: c2,
                replace_member: r2,
            }
            | HealingTask::RunPromote4b {
                chain_id: c2,
                replace_member: r2,
                ..
            },
        ) => c1 == c2 && r1 == r2,
        (
            HealingTask::RunPromote4b {
                chain_id: c1,
                replace_member: r1,
                ..
            },
            HealingTask::RunPromote4b {
                chain_id: c2,
                replace_member: r2,
                ..
            },
        ) => c1 == c2 && r1 == r2,
        (
            HealingTask::PurgeRetiredChain { chain_id: c1, .. },
            HealingTask::PurgeRetiredChain { chain_id: c2, .. },
        ) => c1 == c2,
        (
            HealingTask::EstimateCatchUpDelta { chain_id: c1 },
            HealingTask::EstimateCatchUpDelta { chain_id: c2 },
        ) => c1 == c2,
        _ => false,
    }
}

/// Runtime configuration for [`StorageAutonomyState`] and its background daemon loops.
#[derive(Debug, Clone)]
pub struct StorageAutonomyConfig {
    /// Enable background autonomy loops (`true` by default).
    pub enabled: bool,
    /// Optional explicit rack identifier (`None` defaults to `RackId(host_id as u16)`).
    pub rack_id: Option<RackId>,
    /// Maximum concurrent `4a` / `4b` chain healing tasks on this drive.
    pub max_concurrent_heals: usize,
    /// Interval between `PlacementPollHealingTasks` checks.
    pub healing_poll_interval: Duration,
    /// Interval between `Perseus` + `Panorama` neighbor witness reports.
    pub health_report_interval: Duration,
    /// Interval between periodic full-drive `BackgroundScrubber` passes during idle windows.
    pub scrubber_interval: Duration,
    /// Per-chunk sleep throttle applied during periodic full-drive scrubbing.
    pub scrubber_throttle_per_chunk: Duration,
    /// Interval between idle `ProgressiveZeroWarmer` and Layer-4 sparse-slab evacuation steps.
    pub maintenance_interval: Duration,
    /// Byte budget per slice for each idle `ProgressiveZeroWarmer` step.
    pub zero_warm_step_bytes: u64,
    /// Foreground in-flight write watermark above which background maintenance pauses.
    pub burst_write_watermark: u32,
    /// Foreground in-flight read watermark above which background maintenance pauses.
    pub burst_read_watermark: u32,
}

impl Default for StorageAutonomyConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            rack_id: None,
            max_concurrent_heals: 2,
            healing_poll_interval: Duration::from_millis(200),
            health_report_interval: Duration::from_millis(1_000),
            scrubber_interval: Duration::from_secs(120),
            scrubber_throttle_per_chunk: Duration::from_millis(2),
            maintenance_interval: Duration::from_secs(2),
            zero_warm_step_bytes: 4 * 1024 * 1024,
            burst_write_watermark: 32,
            burst_read_watermark: 64,
        }
    }
}

/// Extracts a fatal physical media errno (`EIO=5`, `ENODEV=19`, `EROFS=30`) from a [`ZulufsError`],
/// strictly excluding space/transient errors (`ENOSPC`, `EAGAIN`, `ENOMEM`).
pub fn extract_fatal_media_errno(err: &ZulufsError) -> Option<(i32, String)> {
    match err {
        ZulufsError::Io(io_err) => {
            if let Some(code) = io_err.raw_os_error()
                && matches!(code, 5 | 19 | 30)
            {
                return Some((code, io_err.to_string()));
            }
            if io_err.kind() == io::ErrorKind::ReadOnlyFilesystem {
                return Some((30, io_err.to_string()));
            }
            None
        }
        ZulufsError::Kv(msg) => {
            let lower = msg.to_ascii_lowercase();
            if lower.contains("input/output error") || lower.contains("i/o error") {
                Some((5, msg.clone()))
            } else if lower.contains("read-only file system") {
                Some((30, msg.clone()))
            } else if lower.contains("no such device") {
                Some((19, msg.clone()))
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Foreground I/O queue-depth, time-bounded `P99` local storage latency window, and fatal-I/O
/// state shared with [`StorageRpcServer`].
pub struct StorageAutonomyState {
    config: StorageAutonomyConfig,
    in_flight_reads: AtomicU32,
    in_flight_writes: AtomicU32,
    latency_samples: Mutex<VecDeque<LatencySample>>,
    fatal_io_errno: AtomicI32,
    fatal_io_reported: AtomicBool,
    fatal_io_reason: Mutex<String>,
    fatal_io_notify: Notify,
    topology_notify: Notify,
    reactive_repairs_completed: AtomicU64,
    bad_chunk_tx: mpsc::Sender<(ChainId, ChunkId)>,
    live_4a_progress: Mutex<HashMap<ChainId, (u8, u64)>>,
    completed_delta_estimates: Mutex<HashMap<ChainId, u64>>,
    completed_purges: Mutex<HashSet<ChainId>>,
    capacity_failed_heals: Mutex<HashMap<ChainId, u64>>,
    active_heals: Mutex<HashMap<ChainId, ActiveHealHandle>>,
    heal_retry_backoff: Mutex<HashMap<ChainId, (u32, Instant)>>,
    heal_rr_cursor: AtomicUsize,
}

impl StorageAutonomyState {
    pub(crate) fn new(
        config: StorageAutonomyConfig,
    ) -> (Arc<Self>, mpsc::Receiver<(ChainId, ChunkId)>) {
        let (tx, rx) = mpsc::channel(256);
        (
            Arc::new(Self {
                config,
                in_flight_reads: AtomicU32::new(0),
                in_flight_writes: AtomicU32::new(0),
                latency_samples: Mutex::new(VecDeque::with_capacity(LATENCY_RING_LEN)),
                fatal_io_errno: AtomicI32::new(0),
                fatal_io_reported: AtomicBool::new(false),
                fatal_io_reason: Mutex::new(String::new()),
                fatal_io_notify: Notify::new(),
                topology_notify: Notify::new(),
                reactive_repairs_completed: AtomicU64::new(0),
                bad_chunk_tx: tx,
                live_4a_progress: Mutex::new(HashMap::new()),
                completed_delta_estimates: Mutex::new(HashMap::new()),
                completed_purges: Mutex::new(HashSet::new()),
                capacity_failed_heals: Mutex::new(HashMap::new()),
                active_heals: Mutex::new(HashMap::new()),
                heal_retry_backoff: Mutex::new(HashMap::new()),
                heal_rr_cursor: AtomicUsize::new(0),
            }),
            rx,
        )
    }

    pub(crate) fn record_heal_retry_failure(&self, chain_id: ChainId, now: Instant) {
        let mut backoff = self.heal_retry_backoff.lock();
        let failures = backoff
            .get(&chain_id)
            .map_or(1u32, |(prev, _)| prev.saturating_add(1));
        let delay_ms = HEAL_RETRY_BASE_BACKOFF_MS
            .saturating_mul(1u64 << failures.saturating_sub(1).min(4))
            .min(HEAL_RETRY_MAX_BACKOFF_MS);
        backoff.insert(chain_id, (failures, now + Duration::from_millis(delay_ms)));
    }

    pub(crate) fn clear_heal_retry_backoff(&self, chain_id: ChainId) {
        self.heal_retry_backoff.lock().remove(&chain_id);
    }

    #[inline]
    pub fn config(&self) -> &StorageAutonomyConfig {
        &self.config
    }

    #[inline]
    pub fn is_fenced_for_fatal_io(&self) -> bool {
        self.fatal_io_errno.load(Ordering::Acquire) != 0
    }

    #[inline]
    pub fn fatal_io_errno(&self) -> i32 {
        self.fatal_io_errno.load(Ordering::Acquire)
    }

    #[inline]
    pub fn reactive_repairs_completed(&self) -> u64 {
        self.reactive_repairs_completed.load(Ordering::Acquire)
    }

    #[inline]
    pub fn in_flight_counts(&self) -> (u32, u32) {
        (
            self.in_flight_writes.load(Ordering::Acquire),
            self.in_flight_reads.load(Ordering::Acquire),
        )
    }

    #[inline]
    pub fn is_under_foreground_burst(&self) -> bool {
        let (w, r) = self.in_flight_counts();
        w >= self.config.burst_write_watermark || r >= self.config.burst_read_watermark
    }

    /// Wakes the healing poller immediately when `ChainTable.table_epoch` advances.
    pub fn notify_topology_changed(&self) {
        self.topology_notify.notify_one();
    }

    /// Enqueues a corrupted `(chain_id, chunk_id)` for immediate single-chunk background repair.
    pub fn enqueue_reactive_chunk_repair(&self, chain_id: ChainId, chunk_id: ChunkId) {
        let _ = self.bad_chunk_tx.try_send((chain_id, chunk_id));
    }

    pub(crate) fn record_reactive_repair_completed(&self) {
        self.reactive_repairs_completed
            .fetch_add(1, Ordering::AcqRel);
    }

    #[inline]
    fn sample_ttl(&self) -> Duration {
        self.config
            .health_report_interval
            .saturating_mul(2)
            .max(Duration::from_millis(100))
    }

    fn prune_expired_samples(&self, ring: &mut VecDeque<LatencySample>, now: Instant) {
        let ttl = self.sample_ttl();
        while let Some(front) = ring.front() {
            if now.saturating_duration_since(front.recorded_at) > ttl {
                ring.pop_front();
            } else {
                break;
            }
        }
    }

    pub(crate) fn record_io_sample(&self, elapsed_us: u64) {
        let now = Instant::now();
        let (w, r) = self.in_flight_counts();
        let qd = w.saturating_add(r).max(1);
        let mut ring = self.latency_samples.lock();
        self.prune_expired_samples(&mut ring, now);
        if ring.len() >= LATENCY_RING_LEN {
            ring.pop_front();
        }
        ring.push_back(LatencySample {
            recorded_at: now,
            elapsed_us: elapsed_us.max(1),
            qd_at_sample: qd,
            reported: false,
        });
    }

    /// Computes live time-bounded `(p99_local_us, active_queue_depth)` over non-expired local
    /// completions (returning `p99_local_us == 0` once historical samples age past the window).
    pub fn sample_p99_and_qd(&self) -> (u64, u32) {
        let (w, r) = self.in_flight_counts();
        let qd = w.saturating_add(r);
        let now = Instant::now();
        let mut ring = self.latency_samples.lock();
        self.prune_expired_samples(&mut ring, now);
        if ring.is_empty() {
            return (0, qd);
        }
        let mut samples: Vec<u64> = ring.iter().map(|s| s.elapsed_us).collect();
        drop(ring);
        samples.sort_unstable();
        let p99_idx = ((samples.len() * 99) / 100).min(samples.len() - 1);
        (samples[p99_idx], qd)
    }

    /// Consumes ONLY fresh, non-expired local I/O completions recorded since the previous
    /// `Perseus` report. When zero fresh local operations completed in this interval, returns
    /// `(0, 0)` so stale historical bursts never repeatedly advance `Perseus` outlier timers while
    /// foreground RPCs wait on client RMA or downstream peers.
    pub fn take_fresh_p99_and_qd(&self) -> (u64, u32) {
        let (w, r) = self.in_flight_counts();
        let live_qd = w.saturating_add(r);
        let now = Instant::now();
        let mut ring = self.latency_samples.lock();
        self.prune_expired_samples(&mut ring, now);
        let mut fresh: Vec<u64> = Vec::with_capacity(ring.len());
        let mut max_sample_qd = 0u32;
        for s in ring.iter_mut() {
            if !s.reported {
                s.reported = true;
                fresh.push(s.elapsed_us);
                max_sample_qd = max_sample_qd.max(s.qd_at_sample);
            }
        }
        drop(ring);
        if fresh.is_empty() {
            return (0, 0);
        }
        fresh.sort_unstable();
        let p99_idx = ((fresh.len() * 99) / 100).min(fresh.len() - 1);
        (fresh[p99_idx], live_qd.max(max_sample_qd).max(1))
    }

    pub(crate) fn latch_fatal_io(&self, errno_code: i32, reason: String) -> bool {
        if !matches!(errno_code, 5 | 19 | 30) {
            return false;
        }
        let mut reason_guard = self.fatal_io_reason.lock();
        if self
            .fatal_io_errno
            .compare_exchange(0, errno_code, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            *reason_guard = reason;
            drop(reason_guard);
            // Use `notify_one()` so the wakeup permit is retained even if `latch_fatal_io` fires
            // before the background reporter registers its `notified()` waiter!
            self.fatal_io_notify.notify_one();
            true
        } else {
            false
        }
    }

    #[cfg(test)]
    pub(crate) async fn fatal_io_notified_for_test(&self) {
        self.fatal_io_notify.notified().await;
    }
}

/// RAII tracker incrementing foreground `in_flight` read/write counters and updating
/// `RocksDbEngine`'s [`zulufs_kv::DynamicCompactionGovernor`] on watermark transitions.
///
/// Whole-RPC duration is intentionally NOT recorded here: `Perseus` `p99_local_us` samples are
/// recorded exclusively at local `StorageTarget` / `ChunkMetaStore` completion boundaries so slow
/// client payload transfers or downstream CRAQ network hops never degrade healthy drives.
pub(crate) struct ForegroundIoScope<'a, K: KvEngine> {
    autonomy: &'a StorageAutonomyState,
    kv: &'a K,
    is_write: bool,
}

impl<'a, K: KvEngine> ForegroundIoScope<'a, K> {
    pub(crate) fn enter(autonomy: &'a StorageAutonomyState, kv: &'a K, is_write: bool) -> Self {
        let prev = if is_write {
            autonomy.in_flight_writes.fetch_add(1, Ordering::AcqRel)
        } else {
            autonomy.in_flight_reads.fetch_add(1, Ordering::AcqRel)
        };
        let wm = if is_write {
            autonomy.config.burst_write_watermark
        } else {
            autonomy.config.burst_read_watermark
        };
        if prev + 1 == wm {
            let (w, r) = autonomy.in_flight_counts();
            let _ = kv.notify_foreground_io_pressure(w, r);
        }
        Self {
            autonomy,
            kv,
            is_write,
        }
    }
}

impl<K: KvEngine> Drop for ForegroundIoScope<'_, K> {
    fn drop(&mut self) {
        let prev = if self.is_write {
            self.autonomy
                .in_flight_writes
                .fetch_sub(1, Ordering::AcqRel)
        } else {
            self.autonomy.in_flight_reads.fetch_sub(1, Ordering::AcqRel)
        };
        let wm = if self.is_write {
            self.autonomy.config.burst_write_watermark
        } else {
            self.autonomy.config.burst_read_watermark
        };
        if prev == wm {
            let (w, r) = self.autonomy.in_flight_counts();
            let _ = self.kv.notify_foreground_io_pressure(w, r);
        }
    }
}

/// Spawns all 6 background autonomy tasks attached to `server` and tied cleanly to `shutdown_rx`.
pub(crate) fn spawn_autonomy_loops<K: KvEngine>(
    server: Arc<StorageRpcServer<K>>,
    mut bad_chunk_rx: mpsc::Receiver<(ChainId, ChunkId)>,
    shutdown_rx: tokio::sync::watch::Receiver<bool>,
) {
    if !server.autonomy().config().enabled {
        return;
    }

    // 1. `< 1 s` Fatal Media Self-Fencing (`ReportFatalIo`) Loop.
    {
        let srv = Arc::clone(&server);
        let mut srx = shutdown_rx.clone();
        tokio::spawn(async move {
            loop {
                if *srx.borrow() {
                    return;
                }
                let mut notified = std::pin::pin!(srv.autonomy().fatal_io_notify.notified());
                notified.as_mut().enable();
                let errno = srv.autonomy().fatal_io_errno();
                if errno == 0 {
                    tokio::select! {
                        _ = srx.changed() => {
                            if *srx.borrow() {
                                return;
                            }
                        }
                        _ = &mut notified => {}
                    }
                    continue;
                }

                if !srv.has_meta_endpoints()
                    || srv.autonomy().fatal_io_reported.load(Ordering::Acquire)
                {
                    return;
                }
                let reason = srv.autonomy().fatal_io_reason.lock().clone();
                let req = ReportFatalIoReq {
                    target_id: srv.target_id(),
                    boot_instance_id: srv.boot_instance_id(),
                    errno_code: errno,
                    reason,
                };
                if let Ok(resp) = srv.report_fatal_io(req).await
                    && (resp.fenced
                        || resp
                            .chain_table
                            .targets
                            .get(&srv.target_id())
                            .is_some_and(|t| {
                                t.state == zulufs_common::TargetState::EvictedRebuilding
                            }))
                {
                    srv.autonomy()
                        .fatal_io_reported
                        .store(true, Ordering::Release);
                    return;
                }
                tokio::select! {
                    _ = srx.changed() => {
                        if *srx.borrow() {
                            return;
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_millis(150)) => {}
                }
            }
        });
    }

    // 2. Reactive Single-Chunk Bit-Rot Point-Repair Worker (high priority, never paused by bursts).
    {
        let srv = Arc::clone(&server);
        let mut srx = shutdown_rx.clone();
        tokio::spawn(async move {
            loop {
                let item = tokio::select! {
                    _ = srx.changed() => {
                        if *srx.borrow() {
                            return;
                        }
                        continue;
                    }
                    maybe = bad_chunk_rx.recv() => match maybe {
                        Some(v) => v,
                        None => return,
                    }
                };
                if srv.autonomy().is_fenced_for_fatal_io() {
                    continue;
                }
                let (chain_id, chunk_id) = item;
                if repair_single_corrupt_chunk(&srv, chain_id, chunk_id)
                    .await
                    .unwrap_or(false)
                {
                    srv.autonomy()
                        .reactive_repairs_completed
                        .fetch_add(1, Ordering::AcqRel);
                }
            }
        });
    }

    // 3. Autonomous `4a -> 4b -> Serving` & `PurgeRetiredChain` Healing Poller.
    if server.has_meta_endpoints() {
        let srv = Arc::clone(&server);
        let mut srx = shutdown_rx.clone();
        let poll_interval = srv.autonomy().config().healing_poll_interval;
        let admin_pages = srv.target().pool().quotas().admin_bg_pages;
        let eff_heals = srv
            .autonomy()
            .config()
            .max_concurrent_heals
            .max(1)
            .min((admin_pages / 2).max(1));
        let sem = Arc::new(Semaphore::new(eff_heals));
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = srx.changed() => {
                        if *srx.borrow() {
                            return;
                        }
                    }
                    _ = srv.autonomy().topology_notify.notified() => {}
                    _ = tokio::time::sleep(poll_interval) => {}
                }
                if *srx.borrow() {
                    return;
                }
                if srv.autonomy().is_fenced_for_fatal_io() {
                    continue;
                }
                let _ = poll_and_dispatch_healing_once(&srv, &sem).await;
            }
        });
    }

    // 4. Chain-Neighbor `Perseus` & `Panorama` Health/Witness Loop + CompactionGovernor Heartbeat.
    if server.has_meta_endpoints() {
        let srv = Arc::clone(&server);
        let mut srx = shutdown_rx.clone();
        let interval = srv.autonomy().config().health_report_interval;
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = srx.changed() => {
                        if *srx.borrow() {
                            return;
                        }
                    }
                    _ = tokio::time::sleep(interval) => {}
                }
                if *srx.borrow() {
                    return;
                }
                let (w, r) = srv.autonomy().in_flight_counts();
                let _ = srv.target().kv().notify_foreground_io_pressure(w, r);
                if srv.autonomy().is_fenced_for_fatal_io() {
                    continue;
                }
                let _ = probe_neighbors_and_report_health(&srv).await;
            }
        });
    }

    // 5. Foreground-Aware Periodic `BackgroundScrubber`.
    {
        let srv = Arc::clone(&server);
        let mut srx = shutdown_rx.clone();
        let interval = srv.autonomy().config().scrubber_interval;
        let throttle = srv.autonomy().config().scrubber_throttle_per_chunk;
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = srx.changed() => {
                        if *srx.borrow() {
                            return;
                        }
                    }
                    _ = tokio::time::sleep(interval) => {}
                }
                if *srx.borrow() {
                    return;
                }
                if srv.autonomy().is_fenced_for_fatal_io()
                    || srv.autonomy().is_under_foreground_burst()
                {
                    continue;
                }
                let _ = srv.run_scrubber_pass(throttle).await;
            }
        });
    }

    // 6. Idle-Gated `ProgressiveZeroWarmer` & Layer-4 Sparse-Slab Evacuation (`popcount <= 3`).
    {
        let srv = Arc::clone(&server);
        let mut srx = shutdown_rx;
        let interval = srv.autonomy().config().maintenance_interval;
        let budget = srv.autonomy().config().zero_warm_step_bytes;
        tokio::spawn(async move {
            let mut next_slice: u8 = 0;
            loop {
                tokio::select! {
                    _ = srx.changed() => {
                        if *srx.borrow() {
                            return;
                        }
                    }
                    _ = tokio::time::sleep(interval) => {}
                }
                if *srx.borrow() {
                    return;
                }
                let (w, r) = srv.autonomy().in_flight_counts();
                let _ = srv.target().kv().notify_foreground_io_pressure(w, r);
                if srv.autonomy().is_fenced_for_fatal_io()
                    || srv.autonomy().is_under_foreground_burst()
                {
                    continue;
                }
                let vs = srv.target().config().virtual_slices.max(1);
                let sid = SliceId(next_slice % vs);
                next_slice = next_slice.wrapping_add(1);
                if budget > 0 {
                    let _ = srv.target().drive_zero_warm_step(sid, budget).await;
                }
                let _ = srv.target().evacuate_sparse_slabs_step(1).await;
                let _ = srv.target().reap_all_unpinned_reclaims().await;
            }
        });
    }
}

async fn repair_single_corrupt_chunk<K: KvEngine>(
    server: &StorageRpcServer<K>,
    chain_id: ChainId,
    chunk_id: ChunkId,
) -> zulufs_common::Result<bool> {
    let Some(local_meta) = server
        .target()
        .meta_store()
        .get_chunk_meta(&**server.target().kv(), chain_id, chunk_id)
        .await?
    else {
        return Ok(false);
    };
    if local_meta.committed_version == ChunkVersion::ZERO || local_meta.logical_byte_len == 0 {
        return Ok(false);
    }
    let max_attempts = if server.has_meta_endpoints() { 2 } else { 1 };
    for attempt in 0..max_attempts {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_millis(60)).await;
            let _ = server.refresh_chain_table().await;
        }
        let (peers, epoch) = {
            let ct = server.chain_table_snapshot();
            let Some(entry) = ct.chains.get(&chain_id) else {
                if server.has_meta_endpoints() && attempt + 1 < max_attempts {
                    continue;
                }
                return Ok(false);
            };
            let eps: Vec<EndpointAddr> = entry
                .members
                .iter()
                .filter(|&&t| t != server.target_id())
                .filter_map(|t| ct.targets.get(t))
                .map(|info| EndpointAddr::from(info.endpoint.as_str()))
                .collect();
            (eps, entry.chain_epoch)
        };
        let mut saw_transient_topology = peers.is_empty() && server.has_meta_endpoints();
        for ep in peers {
            match fetch_chunk_raw_from_peer(
                server.peer_client(),
                server.target().pool(),
                HopChannel::AdminBg,
                &ep,
                chain_id,
                epoch,
                chunk_id,
                0,
                local_meta.logical_byte_len,
                local_meta.truncate_seq,
            )
            .await
            {
                Ok((raw_meta, bytes))
                    if raw_meta.committed_version >= local_meta.committed_version
                        && server
                            .target()
                            .repair_chunk_in_place_scoped(
                                chain_id,
                                chunk_id,
                                raw_meta.committed_version,
                                &bytes,
                            )
                            .await? =>
                {
                    return Ok(true);
                }
                Err(
                    ZulufsError::StaleChainEpoch { .. } | ZulufsError::TargetLeaseExpired { .. },
                ) => {
                    saw_transient_topology = true;
                }
                _ => {}
            }
        }
        if !saw_transient_topology {
            break;
        }
    }
    Ok(false)
}

async fn poll_and_dispatch_healing_once<K: KvEngine>(
    server: &Arc<StorageRpcServer<K>>,
    sem: &Arc<Semaphore>,
) -> zulufs_common::Result<()> {
    let progress_reports: Vec<CatchUpProgressReport> = server
        .autonomy()
        .live_4a_progress
        .lock()
        .iter()
        .map(
            |(&chain_id, &(progress_pct, remaining_bytes))| CatchUpProgressReport {
                chain_id,
                progress_pct,
                remaining_bytes,
            },
        )
        .collect();
    let delta_reports: Vec<CatchUpDeltaReport> = server
        .autonomy()
        .completed_delta_estimates
        .lock()
        .iter()
        .map(|(&chain_id, &delta_bytes)| CatchUpDeltaReport {
            chain_id,
            delta_bytes,
        })
        .collect();
    let purged_chains: Vec<ChainId> = server
        .autonomy()
        .completed_purges
        .lock()
        .iter()
        .copied()
        .collect();
    let capacity_failed_chains: Vec<CapacityFailedHealReport> = server
        .autonomy()
        .capacity_failed_heals
        .lock()
        .iter()
        .map(|(&chain_id, &required_bytes)| CapacityFailedHealReport {
            chain_id,
            required_bytes,
        })
        .collect();

    let req = PollHealingTasksReq {
        target_id: server.target_id(),
        boot_instance_id: server.boot_instance_id(),
        progress_reports,
        purged_chains: purged_chains.clone(),
        delta_reports: delta_reports.clone(),
        capacity_failed_chains: capacity_failed_chains.clone(),
    };

    let resp: PollHealingTasksResp = server
        .call_meta_leader_public(RpcOpCode::PlacementPollHealingTasks, &req)
        .await?;

    if !purged_chains.is_empty() {
        let mut g = server.autonomy().completed_purges.lock();
        for cid in &purged_chains {
            g.remove(cid);
        }
    }
    if !delta_reports.is_empty() {
        let mut g = server.autonomy().completed_delta_estimates.lock();
        for rep in &delta_reports {
            if g.get(&rep.chain_id) == Some(&rep.delta_bytes) {
                g.remove(&rep.chain_id);
            }
        }
    }
    if !capacity_failed_chains.is_empty() {
        let mut g = server.autonomy().capacity_failed_heals.lock();
        for rep in &capacity_failed_chains {
            if g.get(&rep.chain_id) == Some(&rep.required_bytes) {
                g.remove(&rep.chain_id);
            }
        }
    }
    server.apply_fresh_chain_table(resp.chain_table);

    // Cancel any active worker whose assignment was revoked or superseded (e.g., `4-Gate` pivot
    // froze this replacement target as standby or switched it to `PurgeRetiredChain`).
    {
        let active = server.autonomy().active_heals.lock();
        let mut prog = server.autonomy().live_4a_progress.lock();
        for (&cid, handle) in active.iter() {
            let still_assigned = resp
                .tasks
                .iter()
                .any(|t| same_healing_assignment(&handle.task, t));
            if !still_assigned {
                handle.cancel.store(true, Ordering::Release);
                prog.remove(&cid);
            }
        }
    }

    // Prune stale retry backoffs for chains that are no longer assigned to this target.
    {
        let assigned_chains: HashSet<ChainId> =
            resp.tasks.iter().map(healing_task_chain_id).collect();
        server
            .autonomy()
            .heal_retry_backoff
            .lock()
            .retain(|cid, _| assigned_chains.contains(cid));
    }

    let ordered_tasks = {
        let now = Instant::now();
        let rr_cursor = server.autonomy().heal_rr_cursor.load(Ordering::Relaxed);
        let active = server.autonomy().active_heals.lock();
        let backoff = server.autonomy().heal_retry_backoff.lock();
        order_eligible_healing_tasks(&resp.tasks, &active, &backoff, now, rr_cursor)
    };

    let mut dispatched = 0usize;
    for task in ordered_tasks {
        let chain_id = healing_task_chain_id(&task);
        if server
            .autonomy()
            .active_heals
            .lock()
            .contains_key(&chain_id)
        {
            continue;
        }
        let Ok(permit) = Arc::clone(sem).try_acquire_owned() else {
            break;
        };
        let cancel = Arc::new(AtomicBool::new(false));
        {
            let mut active = server.autonomy().active_heals.lock();
            if active.contains_key(&chain_id) {
                drop(permit);
                continue;
            }
            active.insert(
                chain_id,
                ActiveHealHandle {
                    task,
                    cancel: Arc::clone(&cancel),
                },
            );
        }
        dispatched += 1;

        let srv = Arc::clone(server);
        tokio::spawn(async move {
            let _permit = permit;
            let mut notify_reschedule = false;
            match task {
                HealingTask::RunCatchUp4a {
                    chain_id,
                    replace_member,
                } => {
                    let srv_prog = Arc::clone(&srv);
                    let cancel_prog = Arc::clone(&cancel);
                    let last_rem = Arc::new(AtomicU64::new(0));
                    let last_rem_cb = Arc::clone(&last_rem);
                    let res = srv
                        .run_probation_catchup_4a_cancellable(
                            chain_id,
                            Some(&cancel),
                            move |pct, rem| {
                                last_rem_cb.store(rem, Ordering::Release);
                                if !cancel_prog.load(Ordering::Acquire) {
                                    srv_prog
                                        .autonomy()
                                        .live_4a_progress
                                        .lock()
                                        .insert(chain_id, (pct, rem));
                                }
                            },
                        )
                        .await;
                    srv.autonomy().live_4a_progress.lock().remove(&chain_id);
                    match res {
                        Ok(cp) if !cancel.load(Ordering::Acquire) => {
                            if cp.attached {
                                match srv
                                    .run_tail_sync_4b_and_promote(chain_id, replace_member)
                                    .await
                                {
                                    Ok(_) => {
                                        srv.autonomy().clear_heal_retry_backoff(chain_id);
                                    }
                                    Err(ref prom_err) => {
                                        if let Some(req_hint) =
                                            capacity_failure_required_bytes(prom_err)
                                        {
                                            srv.detach_slow_4b_learner(
                                                chain_id,
                                                srv.target_id(),
                                                "4b catch-up capacity exhausted; rescheduling",
                                            )
                                            .await;
                                            let _ = srv.send_heartbeat_once().await;
                                            srv.autonomy()
                                                .capacity_failed_heals
                                                .lock()
                                                .insert(chain_id, req_hint);
                                            srv.autonomy().clear_heal_retry_backoff(chain_id);
                                        } else {
                                            srv.autonomy().record_heal_retry_failure(
                                                chain_id,
                                                Instant::now(),
                                            );
                                        }
                                        notify_reschedule = true;
                                    }
                                }
                            } else {
                                srv.autonomy().clear_heal_retry_backoff(chain_id);
                                if cp.retry_after_ms > 0 {
                                    tokio::time::sleep(Duration::from_millis(
                                        cp.retry_after_ms.min(1_000),
                                    ))
                                    .await;
                                }
                            }
                        }
                        Err(ref err) if !cancel.load(Ordering::Acquire) => {
                            if let Some(req_hint) = capacity_failure_required_bytes(err) {
                                let needed = last_rem.load(Ordering::Acquire).max(req_hint);
                                let _ = srv.send_heartbeat_once().await;
                                srv.autonomy()
                                    .capacity_failed_heals
                                    .lock()
                                    .insert(chain_id, needed);
                                srv.autonomy().clear_heal_retry_backoff(chain_id);
                            } else {
                                srv.autonomy()
                                    .record_heal_retry_failure(chain_id, Instant::now());
                            }
                            notify_reschedule = true;
                        }
                        _ => {}
                    }
                }
                HealingTask::RunPromote4b {
                    chain_id,
                    replace_member,
                    ..
                } => {
                    srv.autonomy().live_4a_progress.lock().remove(&chain_id);
                    if !cancel.load(Ordering::Acquire) {
                        match srv
                            .run_tail_sync_4b_and_promote(chain_id, replace_member)
                            .await
                        {
                            Ok(_) => {
                                srv.autonomy().clear_heal_retry_backoff(chain_id);
                            }
                            Err(ref prom_err) => {
                                if let Some(req_hint) = capacity_failure_required_bytes(prom_err) {
                                    srv.detach_slow_4b_learner(
                                        chain_id,
                                        srv.target_id(),
                                        "4b catch-up capacity exhausted; rescheduling",
                                    )
                                    .await;
                                    let _ = srv.send_heartbeat_once().await;
                                    srv.autonomy()
                                        .capacity_failed_heals
                                        .lock()
                                        .insert(chain_id, req_hint);
                                    srv.autonomy().clear_heal_retry_backoff(chain_id);
                                } else {
                                    srv.autonomy()
                                        .record_heal_retry_failure(chain_id, Instant::now());
                                }
                                notify_reschedule = true;
                            }
                        }
                    }
                }
                HealingTask::PurgeRetiredChain {
                    chain_id,
                    min_safe_table_epoch,
                } => {
                    if !cancel.load(Ordering::Acquire) {
                        match srv
                            .purge_retired_chain_chunks_cancellable(
                                chain_id,
                                min_safe_table_epoch,
                                Some(&cancel),
                            )
                            .await
                        {
                            Ok(Some(_)) => {
                                srv.autonomy().clear_heal_retry_backoff(chain_id);
                                srv.autonomy().completed_purges.lock().insert(chain_id);
                            }
                            Ok(None) | Err(_) => {
                                srv.autonomy()
                                    .record_heal_retry_failure(chain_id, Instant::now());
                                notify_reschedule = true;
                            }
                        }
                    }
                }
                HealingTask::EstimateCatchUpDelta { chain_id } => {
                    if !cancel.load(Ordering::Acquire) {
                        match srv.estimate_catchup_delta_bytes(chain_id).await {
                            Ok(delta) if !cancel.load(Ordering::Acquire) => {
                                srv.autonomy().clear_heal_retry_backoff(chain_id);
                                srv.autonomy()
                                    .completed_delta_estimates
                                    .lock()
                                    .insert(chain_id, delta);
                                srv.autonomy().notify_topology_changed();
                            }
                            Err(_) if !cancel.load(Ordering::Acquire) => {
                                srv.autonomy()
                                    .record_heal_retry_failure(chain_id, Instant::now());
                                notify_reschedule = true;
                            }
                            _ => {}
                        }
                    }
                }
            }
            let was_cancelled = cancel.load(Ordering::Acquire);
            if was_cancelled {
                srv.autonomy().clear_heal_retry_backoff(chain_id);
            }
            {
                let mut active = srv.autonomy().active_heals.lock();
                if active
                    .get(&chain_id)
                    .is_some_and(|h| Arc::ptr_eq(&h.cancel, &cancel))
                {
                    active.remove(&chain_id);
                }
            }
            if was_cancelled || notify_reschedule {
                srv.autonomy().notify_topology_changed();
            }
        });
    }
    if dispatched > 0 {
        server
            .autonomy()
            .heal_rr_cursor
            .fetch_add(dispatched, Ordering::Relaxed);
    }

    Ok(())
}

async fn probe_neighbors_and_report_health<K: KvEngine>(
    server: &StorageRpcServer<K>,
) -> zulufs_common::Result<()> {
    let my_tid = server.target_id();
    let ct = server.chain_table_snapshot();
    let mut neighbor_ids: BTreeSet<TargetId> = BTreeSet::new();
    for entry in ct.chains.values() {
        let participates = entry.members.contains(&my_tid) || entry.tail_learner == Some(my_tid);
        if participates {
            for &m in &entry.members {
                if m != my_tid {
                    neighbor_ids.insert(m);
                }
            }
            if let Some(l) = entry.tail_learner
                && l != my_tid
            {
                neighbor_ids.insert(l);
            }
        }
    }

    let mut peer_witnesses = Vec::with_capacity(neighbor_ids.len());
    for peer_tid in neighbor_ids {
        let Some(pinfo) = ct.targets.get(&peer_tid) else {
            continue;
        };
        if matches!(
            pinfo.state,
            zulufs_common::TargetState::TransientSuspect
                | zulufs_common::TargetState::EvictedRebuilding
        ) {
            continue;
        }
        let ep = EndpointAddr::from(pinfo.endpoint.as_str());
        let hdr = WireFrameHeader::new(
            RpcOpCode::StoragePing as u16,
            0,
            0,
            zulufs_common::ChainEpoch(0),
            ChunkVersion::ZERO,
            0,
            0,
        );
        let t0 = Instant::now();
        let ping_res = tokio::time::timeout(
            Duration::from_millis(400),
            server
                .peer_client()
                .call_rpc(&ep, hdr, Bytes::from_static(b"ping")),
        )
        .await;
        match ping_res {
            Ok(Ok(_)) => {
                peer_witnesses.push(PeerWitnessReport {
                    target_id: peer_tid,
                    reachable: true,
                    rtt_us: (t0.elapsed().as_micros() as u64).max(1),
                });
            }
            _ => {
                peer_witnesses.push(PeerWitnessReport {
                    target_id: peer_tid,
                    reachable: false,
                    rtt_us: 400_000,
                });
            }
        }
    }

    let (p99_local_us, queue_depth) = server.autonomy().take_fresh_p99_and_qd();
    let worker_progress_tickets = server.target().probe_workers_liveness().await;
    let req = ReportHealthAndWitnessReq {
        reporter_target_id: my_tid,
        reporter_rack_id: server.rack_id(),
        boot_instance_id: server.boot_instance_id(),
        p99_local_us,
        queue_depth,
        worker_progress_tickets,
        peer_witnesses,
    };
    let _ = server.report_health_and_witness(req).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn healing_scheduler_backs_off_failing_low_id_chains_and_rotates_fairly() {
        let (autonomy, _rx) = StorageAutonomyState::new(StorageAutonomyConfig::default());
        let tasks = vec![
            HealingTask::RunCatchUp4a {
                chain_id: ChainId(1),
                replace_member: TargetId(10),
            },
            HealingTask::RunCatchUp4a {
                chain_id: ChainId(2),
                replace_member: TargetId(11),
            },
            HealingTask::PurgeRetiredChain {
                chain_id: ChainId(3),
                min_safe_table_epoch: 5,
            },
        ];
        let active = HashMap::new();
        let t0 = Instant::now();

        // Round 1: ChainId(1) fails immediately (e.g. 0 active serving members on ChainId(1)).
        let r1 = {
            let b = autonomy.heal_retry_backoff.lock();
            order_eligible_healing_tasks(&tasks, &active, &b, t0, 0)
        };
        assert_eq!(healing_task_chain_id(&r1[0]), ChainId(1));
        autonomy.record_heal_retry_failure(ChainId(1), t0);

        // Round 2 (immediate reschedule): ChainId(1) is in backoff; ChainId(2) and Purge(3) run!
        let r2 = {
            let b = autonomy.heal_retry_backoff.lock();
            order_eligible_healing_tasks(&tasks, &active, &b, t0 + Duration::from_millis(50), 1)
        };
        let r2_cids: Vec<ChainId> = r2.iter().map(healing_task_chain_id).collect();
        assert_eq!(r2_cids.len(), 2);
        assert!(
            !r2_cids.contains(&ChainId(1)),
            "backed-off failing ChainId(1) must not starve ChainId(2) or PurgeRetiredChain(3)"
        );
        assert!(r2_cids.contains(&ChainId(2)));
        assert!(r2_cids.contains(&ChainId(3)));

        // Round 3 (after ChainId(1) backoff expires): round-robin cursor still ensures every chain
        // gets a turn at the head of the dispatch list.
        let t_after = t0 + Duration::from_millis(HEAL_RETRY_BASE_BACKOFF_MS + 10);
        let mut heads = Vec::new();
        for cursor in 0..3 {
            let ordered = {
                let b = autonomy.heal_retry_backoff.lock();
                order_eligible_healing_tasks(&tasks, &active, &b, t_after, cursor)
            };
            heads.push(healing_task_chain_id(&ordered[0]));
        }
        assert_eq!(heads, vec![ChainId(1), ChainId(2), ChainId(3)]);

        // Success clears backoff immediately.
        autonomy.clear_heal_retry_backoff(ChainId(1));
        assert!(autonomy.heal_retry_backoff.lock().is_empty());
    }
}
