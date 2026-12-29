//! `Read-Any` EWMA hedged reader (`ADR-0003`, `ADR-0012`, `P0-8`, `P1-2`):
//! - Prefers `HealthyActive` replicas (round-robin load spreading across equal-latency healthy
//!   replicas for `2.7x–3.0x` aggregate 3-replica read scaling; falls back to `DegradedSlow` only
//!   when no `HealthyActive` replica exists).
//! - `parking_lot::Mutex<HedgeBudget>` enforcing BOTH global `< 5%` in-flight cap AND rolling
//!   token bucket (`+1` token per `21` reads, max burst `2`).
//! - **Non-destructive spawned hedge**: NEVER drops a losing `call_rpc_with_rma` future inside
//!   `tokio::select!`, so healthy RDMA QPs are never torn down by `ExportCancelGuard` and the
//!   losing read records its true latency into EWMA!
//! - End-to-end post-DMA `4 KiB` `CRC32C` verification of `StorageReadChunkResp.checksums` with
//!   instant failover to the next healthy replica on `ChecksumMismatch`, `TargetLeaseExpired`, or
//!   `TransportClosed`.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use zulufs_common::{
    ChainEntry, ChainEpoch, ChainId, ChainTable, ChunkId, ChunkVersion, Result, RpcOpCode,
    SUBBLOCK_SIZE_BYTES, StorageReadChunkReq, StorageReadChunkResp, TINY_KV_MAX_BYTES, TargetId,
    TargetState, WireFrameHeader, ZulufsError,
};
use zulufs_io::{AlignedBufferPool, BufClass, HopChannel};
use zulufs_transport::{
    DualModeTransport, EndpointAddr, ExternalRmaSlice, RmaBufferOwner, UnfencedPeersHandle,
};

use crate::file_io::{compute_wire_write_checksums, compute_wire_write_checksums_external};

/// Result of a zero-copy DMA hedged read targeting an externally-pinned buffer (e.g., `/dev/shm`
/// USRBIO Read slab).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DmaReadOutcome {
    /// Primary replica DMA'd `n` verified bytes directly into the caller's `ExternalRmaSlice`
    /// with **0 intermediate heap copies**.
    DirectInPlace(usize),
    /// A hedged/fallback replica served the verified bytes via a staging buffer (leaving the
    /// original `ExternalRmaSlice` safely quarantined/untouched to avoid late-DMA races).
    FallbackBytes(Vec<u8>),
}

/// Configuration for [`HedgedReader`].
#[derive(Debug, Clone, Copy)]
pub struct HedgedReaderConfig {
    /// Minimum hedge trigger delay (prevents premature hedging on fast sub-millisecond reads).
    pub min_hedge_delay: Duration,
    /// Maximum hedge trigger delay cap.
    pub max_hedge_delay: Duration,
    /// Rolling token bucket refill cadence (`21` reads per `+1` hedge token -> `< 5%` max ratio).
    pub token_refill_reads: u32,
    /// Maximum burst hedge tokens (`2`).
    pub token_max_burst: u32,
}

impl Default for HedgedReaderConfig {
    fn default() -> Self {
        Self {
            min_hedge_delay: Duration::from_millis(5),
            max_hedge_delay: Duration::from_millis(50),
            token_refill_reads: 21,
            token_max_burst: 2,
        }
    }
}

/// Snapshot metrics exposed for SLO verification (`< 5%` hedge ratio, failover counts).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HedgedReaderStats {
    pub total_reads: u64,
    pub total_hedges: u64,
    pub hedge_wins: u64,
    pub crc_failovers: u64,
}

/// Idle window after which a penalized target's EWMA decays toward the active cluster baseline
/// so recovered replicas rejoin the `fast` read pool even on sub-200 µs RDMA fabrics (`A-P1-4`).
const EWMA_RECOVERY_IDLE_WINDOW: Duration = Duration::from_secs(2);

struct TargetLatencyTracker {
    ewma_us: u64,
    samples_us: Vec<u64>,
    cursor: usize,
    last_updated: Instant,
}

impl TargetLatencyTracker {
    fn new(initial_us: u64) -> Self {
        Self {
            ewma_us: initial_us,
            samples_us: vec![initial_us],
            cursor: 0,
            last_updated: Instant::now(),
        }
    }

    fn record(&mut self, sample_us: u64) {
        // Alpha = 1/4 EWMA in integer microseconds.
        self.ewma_us = (self.ewma_us.saturating_mul(3).saturating_add(sample_us)) / 4;
        self.last_updated = Instant::now();
        if self.samples_us.len() < 64 {
            self.samples_us.push(sample_us);
        } else {
            self.samples_us[self.cursor] = sample_us;
            self.cursor = (self.cursor + 1) % 64;
        }
    }

    /// Computes effective EWMA at `now`, exponentially decaying idle stragglers toward
    /// `baseline_us` (dynamic fast-peer floor) after `>= 2 s` idle (`A-P1-4`).
    fn effective_ewma_us(&self, now: Instant, baseline_us: u64) -> u64 {
        let idle = now.saturating_duration_since(self.last_updated);
        if idle < EWMA_RECOVERY_IDLE_WINDOW || self.ewma_us <= baseline_us {
            return self.ewma_us;
        }
        let steps = (idle.as_millis() / EWMA_RECOVERY_IDLE_WINDOW.as_millis()).min(16) as u32;
        baseline_us + (self.ewma_us.saturating_sub(baseline_us) >> steps)
    }

    fn p95_us(&self) -> u64 {
        if self.samples_us.is_empty() {
            return self.ewma_us;
        }
        let mut sorted = self.samples_us.clone();
        sorted.sort_unstable();
        let idx = ((sorted.len() * 95) / 100).min(sorted.len() - 1);
        sorted[idx]
    }
}

struct HedgeBudget {
    total_reads: u64,
    total_hedges: u64,
    hedge_wins: u64,
    crc_failovers: u64,
    in_flight_reads: u64,
    in_flight_hedges: u64,
    tokens: u32,
    reads_since_refill: u32,
    per_target: HashMap<TargetId, TargetLatencyTracker>,
}

impl HedgeBudget {
    fn new(initial_tokens: u32) -> Self {
        Self {
            total_reads: 0,
            total_hedges: 0,
            hedge_wins: 0,
            crc_failovers: 0,
            in_flight_reads: 0,
            in_flight_hedges: 0,
            tokens: initial_tokens,
            reads_since_refill: 0,
            per_target: HashMap::new(),
        }
    }

    fn on_read_start(&mut self, cfg: &HedgedReaderConfig) {
        self.total_reads = self.total_reads.saturating_add(1);
        self.in_flight_reads = self.in_flight_reads.saturating_add(1);
        self.reads_since_refill = self.reads_since_refill.saturating_add(1);
        if self.reads_since_refill >= cfg.token_refill_reads {
            self.reads_since_refill = 0;
            if self.tokens < cfg.token_max_burst {
                self.tokens += 1;
            }
        }
    }

    fn on_read_finish(&mut self) {
        self.in_flight_reads = self.in_flight_reads.saturating_sub(1);
    }

    fn try_acquire_hedge(&mut self) -> bool {
        if self.tokens == 0 {
            return false;
        }
        // Enforce global `< 5%` ratio on BOTH total reads and concurrent in-flight reads!
        let next_in_flight = self.in_flight_hedges.saturating_add(1);
        let in_flight_cap = (self.in_flight_reads / 20).max(1);
        if next_in_flight > in_flight_cap {
            return false;
        }
        let next_total = self.total_hedges.saturating_add(1);
        let total_cap = (self.total_reads / 20).max(1);
        if next_total > total_cap {
            return false;
        }
        self.tokens -= 1;
        self.in_flight_hedges = next_in_flight;
        self.total_hedges = next_total;
        true
    }

    fn on_hedge_finish(&mut self) {
        self.in_flight_hedges = self.in_flight_hedges.saturating_sub(1);
    }

    fn record_latency(&mut self, target_id: TargetId, elapsed: Duration) {
        let us = (elapsed.as_micros() as u64).max(1);
        self.per_target
            .entry(target_id)
            .and_modify(|t| t.record(us))
            .or_insert_with(|| TargetLatencyTracker::new(us));
    }

    fn compute_hedge_delay(
        &self,
        candidates: &[(TargetId, EndpointAddr)],
        cfg: &HedgedReaderConfig,
    ) -> Duration {
        let min_p95_us = candidates
            .iter()
            .filter_map(|(tid, _)| self.per_target.get(tid).map(TargetLatencyTracker::p95_us))
            .min();
        match min_p95_us {
            Some(us) => {
                // Trigger hedge at 2x fast-peer p95 (clamped to `[min_hedge_delay, max_hedge_delay]`).
                let d = Duration::from_micros(us.saturating_mul(2));
                d.clamp(cfg.min_hedge_delay, cfg.max_hedge_delay)
            }
            None => cfg.min_hedge_delay,
        }
    }
}

type ReadCandidate = (TargetId, EndpointAddr);

/// CRAQ `Read-Any` EWMA hedged reader shared across a `ZulufsClient`.
pub struct HedgedReader {
    config: HedgedReaderConfig,
    budget: Arc<Mutex<HedgeBudget>>,
    rr_cursor: AtomicU64,
}

impl HedgedReader {
    pub fn new(config: HedgedReaderConfig) -> Arc<Self> {
        Arc::new(Self {
            config,
            budget: Arc::new(Mutex::new(HedgeBudget::new(1))),
            rr_cursor: AtomicU64::new(0),
        })
    }

    pub fn with_defaults() -> Arc<Self> {
        Self::new(HedgedReaderConfig::default())
    }

    pub fn stats(&self) -> HedgedReaderStats {
        let g = self.budget.lock();
        HedgedReaderStats {
            total_reads: g.total_reads,
            total_hedges: g.total_hedges,
            hedge_wins: g.hedge_wins,
            crc_failovers: g.crc_failovers,
        }
    }

    /// Selects ordered primary read candidates (preferring `HealthyActive` peers, falling back to
    /// `DegradedSlow` only when no `HealthyActive` peer exists).
    pub fn select_read_candidates(
        &self,
        chain_table: &ChainTable,
        chain_entry: &ChainEntry,
    ) -> Vec<(TargetId, EndpointAddr)> {
        self.select_read_candidates_tiered(chain_table, chain_entry)
            .0
    }

    /// Returns `(primary_pool, degraded_error_fallback)`: normal/hedged reads stay strictly inside
    /// `primary_pool` (`HealthyActive` when available), while `degraded_error_fallback` retains
    /// `DegradedSlow` peers solely as a last-resort sequential failover tier on CRC/transport error
    /// (`A-P1-5`).
    fn select_read_candidates_tiered(
        &self,
        chain_table: &ChainTable,
        chain_entry: &ChainEntry,
    ) -> (Vec<ReadCandidate>, Vec<ReadCandidate>) {
        let mut healthy = Vec::new();
        let mut degraded = Vec::new();

        for &tid in &chain_entry.members {
            let Some(info) = chain_table.targets.get(&tid) else {
                continue;
            };
            let ep = EndpointAddr::from(info.endpoint.as_str());
            match info.state {
                TargetState::HealthyActive => healthy.push((tid, ep)),
                TargetState::DegradedSlow => degraded.push((tid, ep)),
                _ => {}
            }
        }

        let (mut primary_pool, degraded_fallback) = if !healthy.is_empty() {
            (healthy, degraded)
        } else {
            (degraded, Vec::new())
        };

        if primary_pool.len() > 1 {
            let now = Instant::now();
            let g = self.budget.lock();
            let active_baseline = primary_pool
                .iter()
                .filter_map(|(tid, _)| {
                    g.per_target.get(tid).and_then(|t| {
                        (now.saturating_duration_since(t.last_updated) < EWMA_RECOVERY_IDLE_WINDOW)
                            .then_some(t.ewma_us)
                    })
                })
                .min()
                .unwrap_or(100)
                .max(1);
            let min_ewma = primary_pool
                .iter()
                .filter_map(|(tid, _)| {
                    g.per_target
                        .get(tid)
                        .map(|t| t.effective_ewma_us(now, active_baseline))
                })
                .min()
                .unwrap_or(active_baseline)
                .max(100);
            // Partition into fast peers (<= 2.5x min_ewma or unmeasured/decayed) and slow stragglers.
            let (mut fast, mut slow): (Vec<_>, Vec<_>) =
                primary_pool.into_iter().partition(|(tid, _)| {
                    g.per_target.get(tid).is_none_or(|t| {
                        t.effective_ewma_us(now, active_baseline) <= min_ewma.saturating_mul(5) / 2
                    })
                });
            if !fast.is_empty() {
                let shift = (self.rr_cursor.fetch_add(1, Ordering::Relaxed) as usize) % fast.len();
                fast.rotate_left(shift);
                fast.append(&mut slow);
                primary_pool = fast;
            } else {
                let shift = (self.rr_cursor.fetch_add(1, Ordering::Relaxed) as usize) % slow.len();
                slow.rotate_left(shift);
                primary_pool = slow;
            }
        }

        (primary_pool, degraded_fallback)
    }

    /// Reads `[offset..offset+len)` from `chain_entry` using non-destructive spawned hedging,
    /// end-to-end `4 KiB` `CRC32C` verification, and automatic failover across replicas.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_chunk_hedged(
        &self,
        transport: &Arc<DualModeTransport>,
        pool: &Arc<AlignedBufferPool>,
        chain_table: &ChainTable,
        chain_entry: &ChainEntry,
        chunk_id: ChunkId,
        offset: u32,
        len: u32,
        min_valid_truncate_seq: u32,
    ) -> Result<Vec<u8>> {
        let (candidates, degraded_fallback) =
            self.select_read_candidates_tiered(chain_table, chain_entry);
        if candidates.is_empty() {
            return Err(ZulufsError::EntryNotFound(format!(
                "chain {:?} has no readable replicas",
                chain_entry.chain_id
            )));
        }

        {
            self.budget.lock().on_read_start(&self.config);
        }
        struct ReadFinishGuard(Arc<Mutex<HedgeBudget>>);
        impl Drop for ReadFinishGuard {
            fn drop(&mut self) {
                self.0.lock().on_read_finish();
            }
        }
        let _read_guard = ReadFinishGuard(Arc::clone(&self.budget));

        let hedge_delay = self
            .budget
            .lock()
            .compute_hedge_delay(&candidates, &self.config);

        // Spawn primary task (NEVER dropped on hedge win so RDMA QPs stay 100% healthy!).
        let (tx, mut rx) = tokio::sync::mpsc::channel::<(bool, TargetId, Result<Vec<u8>>)>(2);
        let (p_tid, p_ep) = candidates[0].clone();
        crate::file_io::record_active_peer(&p_ep);
        spawn_verified_read_task(
            Arc::clone(transport),
            Arc::clone(pool),
            Arc::clone(&self.budget),
            tx.clone(),
            false,
            p_tid,
            p_ep,
            chain_entry.chain_id,
            chain_entry.chain_epoch,
            chunk_id,
            offset,
            len,
            min_valid_truncate_seq,
        );

        let mut next_fallback_idx = 1usize;
        let mut last_err: Option<ZulufsError> = None;

        match tokio::time::timeout(hedge_delay, rx.recv()).await {
            Ok(Some((_is_hedge, _tid, Ok(bytes)))) => return Ok(bytes),
            Ok(Some((_is_hedge, _tid, Err(e)))) => {
                if matches!(e, ZulufsError::ChecksumMismatch { .. }) {
                    self.budget.lock().crc_failovers += 1;
                }
                if matches!(
                    e,
                    ZulufsError::ChunkNotFound(_)
                        | ZulufsError::StaleChainEpoch { .. }
                        | ZulufsError::ChunkRedirectedRefreshMeta { .. }
                ) {
                    return Err(e);
                }
                last_err = Some(e);
            }
            Ok(None) => {
                return Err(ZulufsError::TransportClosed(
                    "primary read task dropped".into(),
                ));
            }
            Err(_elapsed) => {
                // Hedge timeout fired! Try to spawn non-destructive hedge on `candidates[1]`.
                let hedged = candidates.len() >= 2 && self.budget.lock().try_acquire_hedge();
                if hedged {
                    let (h_tid, h_ep) = candidates[1].clone();
                    crate::file_io::record_active_peer(&h_ep);
                    next_fallback_idx = 2;
                    spawn_verified_read_task(
                        Arc::clone(transport),
                        Arc::clone(pool),
                        Arc::clone(&self.budget),
                        tx.clone(),
                        true,
                        h_tid,
                        h_ep,
                        chain_entry.chain_id,
                        chain_entry.chain_epoch,
                        chunk_id,
                        offset,
                        len,
                        min_valid_truncate_seq,
                    );
                    // Wait for up to 2 results (primary + hedge); return on first `Ok` without
                    // dropping the losing spawned task!
                    for _ in 0..2 {
                        let Some((is_hedge, _tid, res)) = rx.recv().await else {
                            break;
                        };
                        match res {
                            Ok(bytes) => {
                                if is_hedge {
                                    self.budget.lock().hedge_wins += 1;
                                }
                                return Ok(bytes);
                            }
                            Err(e) => {
                                if matches!(e, ZulufsError::ChecksumMismatch { .. }) {
                                    self.budget.lock().crc_failovers += 1;
                                }
                                if matches!(
                                    e,
                                    ZulufsError::ChunkNotFound(_)
                                        | ZulufsError::StaleChainEpoch { .. }
                                        | ZulufsError::ChunkRedirectedRefreshMeta { .. }
                                ) {
                                    return Err(e);
                                }
                                last_err = Some(e);
                            }
                        }
                    }
                } else {
                    // Hedge budget exhausted or single replica: await primary completion.
                    if let Some((_is_hedge, _tid, res)) = rx.recv().await {
                        match res {
                            Ok(bytes) => return Ok(bytes),
                            Err(e) => {
                                if matches!(e, ZulufsError::ChecksumMismatch { .. }) {
                                    self.budget.lock().crc_failovers += 1;
                                }
                                if matches!(
                                    e,
                                    ZulufsError::ChunkNotFound(_)
                                        | ZulufsError::StaleChainEpoch { .. }
                                        | ZulufsError::ChunkRedirectedRefreshMeta { .. }
                                ) {
                                    return Err(e);
                                }
                                last_err = Some(e);
                            }
                        }
                    }
                }
            }
        }

        // Sequential failover across any remaining healthy candidates, then `DegradedSlow`
        // fallback tier strictly on error (`A-P1-5`)!
        for (tid, ep) in candidates
            .iter()
            .skip(next_fallback_idx)
            .chain(degraded_fallback.iter())
        {
            crate::file_io::record_active_peer(ep);
            let t0 = Instant::now();
            match execute_verified_replica_read(
                transport,
                pool,
                ep,
                chain_entry.chain_id,
                chain_entry.chain_epoch,
                chunk_id,
                offset,
                len,
                min_valid_truncate_seq,
            )
            .await
            {
                Ok(bytes) => {
                    self.budget.lock().record_latency(*tid, t0.elapsed());
                    return Ok(bytes);
                }
                Err(e) => {
                    if matches!(e, ZulufsError::ChecksumMismatch { .. }) {
                        self.budget.lock().crc_failovers += 1;
                    }
                    if matches!(
                        e,
                        ZulufsError::ChunkNotFound(_)
                            | ZulufsError::StaleChainEpoch { .. }
                            | ZulufsError::ChunkRedirectedRefreshMeta { .. }
                    ) {
                        return Err(e);
                    }
                    last_err = Some(e);
                }
            }
        }

        Err(last_err.unwrap_or_else(|| {
            ZulufsError::TransportClosed("all CRAQ read candidates failed".into())
        }))
    }

    /// Zero-copy DMA hedged read: exports `dst` (`/dev/shm` Read slab) directly on the primary
    /// replica via `RmaBufferOwner::ExternalWriteOnly` (`0` heap copies on the 99%+ primary path!).
    /// If hedging or replica failover triggers, secondary replicas read into isolated
    /// `AlignedBufferPool` buffers and return [`DmaReadOutcome::FallbackBytes`] so no secondary
    /// write can ever race with late DMA into `dst`.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_chunk_hedged_into_dma(
        &self,
        transport: &Arc<DualModeTransport>,
        pool: &Arc<AlignedBufferPool>,
        chain_table: &ChainTable,
        chain_entry: &ChainEntry,
        chunk_id: ChunkId,
        offset: u32,
        dst: ExternalRmaSlice,
        min_valid_truncate_seq: u32,
    ) -> Result<DmaReadOutcome> {
        let len = dst.len() as u32;
        if len == 0 {
            return Ok(DmaReadOutcome::DirectInPlace(0));
        }
        let (candidates, degraded_fallback) =
            self.select_read_candidates_tiered(chain_table, chain_entry);
        if candidates.is_empty() {
            return Err(ZulufsError::EntryNotFound(format!(
                "chain {:?} has no readable replicas",
                chain_entry.chain_id
            )));
        }

        {
            self.budget.lock().on_read_start(&self.config);
        }
        struct ReadFinishGuard(Arc<Mutex<HedgeBudget>>);
        impl Drop for ReadFinishGuard {
            fn drop(&mut self) {
                self.0.lock().on_read_finish();
            }
        }
        let _read_guard = ReadFinishGuard(Arc::clone(&self.budget));

        let hedge_delay = self
            .budget
            .lock()
            .compute_hedge_delay(&candidates, &self.config);

        let (tx, mut rx) =
            tokio::sync::mpsc::channel::<(bool, TargetId, Result<DmaReadOutcome>)>(2);
        let (p_tid, p_ep) = candidates[0].clone();
        crate::file_io::record_active_peer(&p_ep);
        let (dma_done_tx, mut dma_done_rx) = tokio::sync::watch::channel(false);
        crate::file_io::register_active_dma_barrier(dma_done_rx.clone());

        struct DmaStoppedSignal(tokio::sync::watch::Sender<bool>);
        impl Drop for DmaStoppedSignal {
            fn drop(&mut self) {
                let _ = self.0.send(true);
            }
        }

        let primary_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        struct DetachedPrimaryDmaGuard {
            peer: EndpointAddr,
            primary_done: Arc<std::sync::atomic::AtomicBool>,
            unfenced: UnfencedPeersHandle,
            primary_handle: tokio::task::JoinHandle<()>,
        }
        impl Drop for DetachedPrimaryDmaGuard {
            fn drop(&mut self) {
                if !self.primary_done.load(Ordering::Acquire) {
                    let _ = self.unfenced.record_unfenced_peer(self.peer.clone());
                    crate::file_io::record_detached_dma_peer(&self.peer);
                    self.primary_handle.abort();
                }
            }
        }
        let dst_unfenced = dst.unfenced_handle();
        // Wrap `dma_done_tx` BEFORE `tokio::spawn` so even if `primary_handle.abort()` drops the
        // task before its first poll, `DmaStoppedSignal::drop` still resolves the barrier to `true`.
        let dma_stopped = DmaStoppedSignal(dma_done_tx);
        let primary_handle = {
            let transport_c = Arc::clone(transport);
            let budget_c = Arc::clone(&self.budget);
            let tx_c = tx.clone();
            let primary_done_c = Arc::clone(&primary_done);
            let p_ep_c = p_ep.clone();
            let chain_id = chain_entry.chain_id;
            let chain_epoch = chain_entry.chain_epoch;
            tokio::spawn(async move {
                // Bind `_dma_stopped` FIRST so Rust's reverse drop order drops
                // `execute_verified_replica_read_into_dma` (and its `ExportCancelGuard` + `dst`)
                // strictly BEFORE signalling `dma_done_tx = true` — even on `JoinHandle::abort()`!
                let _dma_stopped = dma_stopped;
                let start = Instant::now();
                let res = execute_verified_replica_read_into_dma(
                    &transport_c,
                    &p_ep_c,
                    chain_id,
                    chain_epoch,
                    chunk_id,
                    offset,
                    dst,
                    min_valid_truncate_seq,
                )
                .await
                .map(DmaReadOutcome::DirectInPlace);
                let elapsed = start.elapsed();
                if res.is_ok() {
                    budget_c.lock().record_latency(p_tid, elapsed);
                }
                // Store `primary_done = true` ONLY on normal completion after
                // `execute_verified_replica_read_into_dma` returns and drops `dst` (never in a
                // Drop impl that fires on task abort!).
                primary_done_c.store(true, Ordering::Release);
                let _ = tx_c.send((false, p_tid, res)).await;
            })
        };
        let _detached_guard = DetachedPrimaryDmaGuard {
            peer: p_ep,
            primary_done: Arc::clone(&primary_done),
            unfenced: dst_unfenced,
            primary_handle,
        };

        let outcome: Result<DmaReadOutcome> = async {
            let mut next_fallback_idx = 1usize;
            let mut last_err: Option<ZulufsError> = None;

            match tokio::time::timeout(hedge_delay, rx.recv()).await {
                Ok(Some((_is_hedge, _tid, Ok(outcome)))) => return Ok(outcome),
                Ok(Some((_is_hedge, _tid, Err(e)))) => {
                    if matches!(e, ZulufsError::ChecksumMismatch { .. }) {
                        self.budget.lock().crc_failovers += 1;
                    }
                    if matches!(
                        e,
                        ZulufsError::ChunkNotFound(_)
                            | ZulufsError::StaleChainEpoch { .. }
                            | ZulufsError::ChunkRedirectedRefreshMeta { .. }
                    ) {
                        return Err(e);
                    }
                    last_err = Some(e);
                }
                Ok(None) => {
                    return Err(ZulufsError::TransportClosed(
                        "primary DMA read task dropped".into(),
                    ));
                }
                Err(_elapsed) => {
                    let hedged = candidates.len() >= 2 && self.budget.lock().try_acquire_hedge();
                    if hedged {
                        let (h_tid, h_ep) = candidates[1].clone();
                        crate::file_io::record_active_peer(&h_ep);
                        next_fallback_idx = 2;
                        let transport_c = Arc::clone(transport);
                        let pool_c = Arc::clone(pool);
                        let budget_c = Arc::clone(&self.budget);
                        let tx_c = tx.clone();
                        let chain_id = chain_entry.chain_id;
                        let chain_epoch = chain_entry.chain_epoch;
                        tokio::spawn(async move {
                            let start = Instant::now();
                            let res = execute_verified_replica_read(
                                &transport_c,
                                &pool_c,
                                &h_ep,
                                chain_id,
                                chain_epoch,
                                chunk_id,
                                offset,
                                len,
                                min_valid_truncate_seq,
                            )
                            .await
                            .map(DmaReadOutcome::FallbackBytes);
                            let elapsed = start.elapsed();
                            {
                                let mut b = budget_c.lock();
                                if res.is_ok() {
                                    b.record_latency(h_tid, elapsed);
                                }
                                b.on_hedge_finish();
                            }
                            let _ = tx_c.send((true, h_tid, res)).await;
                        });
                        for _ in 0..2 {
                            let Some((is_hedge, _tid, res)) = rx.recv().await else {
                                break;
                            };
                            match res {
                                Ok(outcome) => {
                                    if is_hedge {
                                        self.budget.lock().hedge_wins += 1;
                                    }
                                    return Ok(outcome);
                                }
                                Err(e) => {
                                    if matches!(e, ZulufsError::ChecksumMismatch { .. }) {
                                        self.budget.lock().crc_failovers += 1;
                                    }
                                    if matches!(
                                        e,
                                        ZulufsError::ChunkNotFound(_)
                                            | ZulufsError::StaleChainEpoch { .. }
                                            | ZulufsError::ChunkRedirectedRefreshMeta { .. }
                                    ) {
                                        return Err(e);
                                    }
                                    last_err = Some(e);
                                }
                            }
                        }
                    } else if let Some((_is_hedge, _tid, res)) = rx.recv().await {
                        match res {
                            Ok(outcome) => return Ok(outcome),
                            Err(e) => {
                                if matches!(e, ZulufsError::ChecksumMismatch { .. }) {
                                    self.budget.lock().crc_failovers += 1;
                                }
                                if matches!(
                                    e,
                                    ZulufsError::ChunkNotFound(_)
                                        | ZulufsError::StaleChainEpoch { .. }
                                        | ZulufsError::ChunkRedirectedRefreshMeta { .. }
                                ) {
                                    return Err(e);
                                }
                                last_err = Some(e);
                            }
                        }
                    }
                }
            }

            for (tid, ep) in candidates
                .iter()
                .skip(next_fallback_idx)
                .chain(degraded_fallback.iter())
            {
                crate::file_io::record_active_peer(ep);
                let start = Instant::now();
                match execute_verified_replica_read(
                    transport,
                    pool,
                    ep,
                    chain_entry.chain_id,
                    chain_entry.chain_epoch,
                    chunk_id,
                    offset,
                    len,
                    min_valid_truncate_seq,
                )
                .await
                {
                    Ok(bytes) => {
                        let elapsed = start.elapsed();
                        self.budget.lock().record_latency(*tid, elapsed);
                        return Ok(DmaReadOutcome::FallbackBytes(bytes));
                    }
                    Err(e) => {
                        if matches!(e, ZulufsError::ChecksumMismatch { .. }) {
                            self.budget.lock().crc_failovers += 1;
                        }
                        if matches!(
                            e,
                            ZulufsError::ChunkNotFound(_)
                                | ZulufsError::StaleChainEpoch { .. }
                                | ZulufsError::ChunkRedirectedRefreshMeta { .. }
                        ) {
                            return Err(e);
                        }
                        last_err = Some(e);
                    }
                }
            }

            Err(last_err.unwrap_or_else(|| {
                ZulufsError::TransportClosed("all CRAQ read candidates failed".into())
            }))
        }
        .await;

        if !primary_done.load(Ordering::Acquire) {
            drop(_detached_guard);
            let _ = dma_done_rx.wait_for(|&done| done).await;
        }
        outcome
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_verified_read_task(
    transport: Arc<DualModeTransport>,
    pool: Arc<AlignedBufferPool>,
    budget: Arc<Mutex<HedgeBudget>>,
    tx: tokio::sync::mpsc::Sender<(bool, TargetId, Result<Vec<u8>>)>,
    is_hedge: bool,
    target_id: TargetId,
    ep: EndpointAddr,
    chain_id: ChainId,
    chain_epoch: ChainEpoch,
    chunk_id: ChunkId,
    offset: u32,
    len: u32,
    min_valid_truncate_seq: u32,
) {
    tokio::spawn(async move {
        let t0 = Instant::now();
        let res = execute_verified_replica_read(
            &transport,
            &pool,
            &ep,
            chain_id,
            chain_epoch,
            chunk_id,
            offset,
            len,
            min_valid_truncate_seq,
        )
        .await;
        let elapsed = t0.elapsed();
        {
            let mut g = budget.lock();
            let is_non_fault_err = matches!(
                res,
                Err(ZulufsError::ChunkNotFound(_))
                    | Err(ZulufsError::ChunkRedirectedRefreshMeta { .. })
                    | Err(ZulufsError::StaleChainEpoch { .. })
            );
            if res.is_ok() || is_non_fault_err {
                // Record actual fast latency for normal responses (including sparse ChunkNotFound, `A-P2-7`).
                g.record_latency(target_id, elapsed);
            } else {
                // Penalize failing/timed-out replica in EWMA so subsequent reads steer away.
                g.record_latency(target_id, elapsed.max(Duration::from_millis(200)));
            }
            if is_hedge {
                g.on_hedge_finish();
            }
        }
        let _ = tx.send((is_hedge, target_id, res)).await;
    });
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_verified_replica_read(
    transport: &Arc<DualModeTransport>,
    pool: &Arc<AlignedBufferPool>,
    replica_ep: &EndpointAddr,
    chain_id: ChainId,
    chain_epoch: ChainEpoch,
    chunk_id: ChunkId,
    offset: u32,
    len: u32,
    min_valid_truncate_seq: u32,
) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut read_off = 0u32;

    while read_off < len {
        let step = (len - read_off).min(SUBBLOCK_SIZE_BYTES as u32);
        let cur_off = offset + read_off;
        let hdr = WireFrameHeader::new(
            RpcOpCode::StorageReadChunk as u16,
            0,
            0,
            chain_epoch,
            ChunkVersion::ZERO,
            0,
            0,
        )
        .with_chain_scope(chain_id, chain_epoch, true);

        let (resp, step_bytes) = if step as usize <= TINY_KV_MAX_BYTES {
            let req = StorageReadChunkReq {
                chain_id,
                chain_epoch,
                chunk_id,
                offset: cur_off,
                len: step,
                min_valid_truncate_seq,
                rma_window: None,
            };
            let payload = zulufs_common::encode_compact_bytes(&req)?;
            let resp_bytes = transport.call_rpc(replica_ep, hdr, payload).await?;
            let resp: StorageReadChunkResp = zulufs_common::decode_compact(&resp_bytes)?;
            let bytes = resp.inline_data.clone().unwrap_or_default();
            // A-P2-3: Enforce strict length consistency on inline responses matching RMA branch!
            if bytes.len() != resp.bytes_read as usize || bytes.len() > step as usize {
                return Err(ZulufsError::Codec(format!(
                    "StorageReadChunkResp inline len {} != bytes_read {} (step {step})",
                    bytes.len(),
                    resp.bytes_read
                )));
            }
            (resp, bytes)
        } else {
            let rbuf = pool.alloc(HopChannel::ReadStaging, BufClass::for_len(step as usize)?)?;
            let (resp_bytes, owner) = transport
                .call_rpc_with_rma(
                    replica_ep,
                    hdr,
                    RmaBufferOwner::WriteOnly(rbuf),
                    step,
                    |desc| {
                        let req = StorageReadChunkReq {
                            chain_id,
                            chain_epoch,
                            chunk_id,
                            offset: cur_off,
                            len: step,
                            min_valid_truncate_seq,
                            rma_window: Some(desc),
                        };
                        zulufs_common::encode_compact_bytes(&req)
                    },
                )
                .await?;
            let resp: StorageReadChunkResp = zulufs_common::decode_compact(&resp_bytes)?;
            let got = resp.bytes_read as usize;
            let bytes = match owner {
                RmaBufferOwner::WriteOnly(b) => {
                    if got > step as usize || got > b.len() {
                        return Err(ZulufsError::Codec(format!(
                            "StorageReadChunkResp bytes_read {got} exceeds window len {} (step {step})",
                            b.len()
                        )));
                    }
                    b[..got].to_vec()
                }
                _ => unreachable!("allocated WriteOnly"),
            };
            (resp, bytes)
        };

        // End-to-end post-DMA `4 KiB` / edge `CRC32C` verification (`ADR-0002`, `ADR-0003`, `P2-4`)!
        if !step_bytes.is_empty() {
            let Some(ref wire_cs) = resp.checksums else {
                return Err(ZulufsError::ChecksumMismatch {
                    expected: 1,
                    actual: 0,
                    block_index: cur_off / zulufs_common::CRC_BLOCK_SIZE_BYTES as u32,
                });
            };
            let computed = compute_wire_write_checksums(cur_off, &step_bytes);
            if wire_cs.head_edge_crc32c != computed.head_edge_crc32c {
                return Err(ZulufsError::ChecksumMismatch {
                    expected: wire_cs.head_edge_crc32c.unwrap_or(0),
                    actual: computed.head_edge_crc32c.unwrap_or(0),
                    block_index: cur_off / zulufs_common::CRC_BLOCK_SIZE_BYTES as u32,
                });
            }
            if wire_cs.interior_block_crc32c.len() != computed.interior_block_crc32c.len() {
                return Err(ZulufsError::ChecksumMismatch {
                    expected: wire_cs.interior_block_crc32c.len() as u32,
                    actual: computed.interior_block_crc32c.len() as u32,
                    block_index: cur_off / zulufs_common::CRC_BLOCK_SIZE_BYTES as u32,
                });
            }
            let first_interior_blk =
                (cur_off as usize).div_ceil(zulufs_common::CRC_BLOCK_SIZE_BYTES) as u32;
            for (idx, (&exp, &act)) in wire_cs
                .interior_block_crc32c
                .iter()
                .zip(computed.interior_block_crc32c.iter())
                .enumerate()
            {
                if exp != act {
                    return Err(ZulufsError::ChecksumMismatch {
                        expected: exp,
                        actual: act,
                        block_index: first_interior_blk + idx as u32,
                    });
                }
            }
            if wire_cs.tail_edge_crc32c != computed.tail_edge_crc32c {
                let tail_off = cur_off.saturating_add(step_bytes.len().saturating_sub(1) as u32);
                return Err(ZulufsError::ChecksumMismatch {
                    expected: wire_cs.tail_edge_crc32c.unwrap_or(0),
                    actual: computed.tail_edge_crc32c.unwrap_or(0),
                    block_index: tail_off / zulufs_common::CRC_BLOCK_SIZE_BYTES as u32,
                });
            }
        }

        let got = step_bytes.len();
        out.extend_from_slice(&step_bytes);
        if (got as u32) < step {
            break;
        }
        read_off = read_off.saturating_add(step);
    }

    Ok(out)
}

#[allow(clippy::too_many_arguments)]
async fn execute_verified_replica_read_into_dma(
    transport: &Arc<DualModeTransport>,
    replica_ep: &EndpointAddr,
    chain_id: ChainId,
    chain_epoch: ChainEpoch,
    chunk_id: ChunkId,
    offset: u32,
    dst: ExternalRmaSlice,
    min_valid_truncate_seq: u32,
) -> Result<usize> {
    let total_len = dst.len() as u32;
    let mut read_off = 0u32;
    let mut total_got = 0usize;

    while read_off < total_len {
        let step = (total_len - read_off).min(SUBBLOCK_SIZE_BYTES as u32);
        let cur_off = offset + read_off;
        let sub_dst = dst.subslice(read_off as usize, step as usize)?;
        let hdr = WireFrameHeader::new(
            RpcOpCode::StorageReadChunk as u16,
            0,
            0,
            chain_epoch,
            ChunkVersion::ZERO,
            0,
            0,
        )
        .with_chain_scope(chain_id, chain_epoch, true);

        let (resp, got) = if step as usize <= TINY_KV_MAX_BYTES {
            let req = StorageReadChunkReq {
                chain_id,
                chain_epoch,
                chunk_id,
                offset: cur_off,
                len: step,
                min_valid_truncate_seq,
                rma_window: None,
            };
            let payload = zulufs_common::encode_compact_bytes(&req)?;
            let resp_bytes = transport.call_rpc(replica_ep, hdr, payload).await?;
            let resp: StorageReadChunkResp = zulufs_common::decode_compact(&resp_bytes)?;
            let inline_len = {
                let bytes = resp.inline_data.as_deref().unwrap_or(&[]);
                if bytes.len() != resp.bytes_read as usize || bytes.len() > step as usize {
                    return Err(ZulufsError::Codec(format!(
                        "StorageReadChunkResp inline len {} != bytes_read {} (step {step})",
                        bytes.len(),
                        resp.bytes_read
                    )));
                }
                if !bytes.is_empty() {
                    sub_dst.write_volatile_from(0, bytes)?;
                }
                bytes.len()
            };
            (resp, inline_len)
        } else {
            let (resp_bytes, owner) = transport
                .call_rpc_with_rma(
                    replica_ep,
                    hdr,
                    RmaBufferOwner::ExternalWriteOnly(sub_dst.clone()),
                    step,
                    |desc| {
                        let req = StorageReadChunkReq {
                            chain_id,
                            chain_epoch,
                            chunk_id,
                            offset: cur_off,
                            len: step,
                            min_valid_truncate_seq,
                            rma_window: Some(desc),
                        };
                        zulufs_common::encode_compact_bytes(&req)
                    },
                )
                .await?;
            let resp: StorageReadChunkResp = zulufs_common::decode_compact(&resp_bytes)?;
            let got = resp.bytes_read as usize;
            match owner {
                RmaBufferOwner::ExternalWriteOnly(returned) => {
                    if got > step as usize || got > returned.len() {
                        return Err(ZulufsError::Codec(format!(
                            "StorageReadChunkResp bytes_read {got} exceeds DMA window len {} (step {step})",
                            returned.len()
                        )));
                    }
                }
                _ => unreachable!("allocated ExternalWriteOnly"),
            }
            (resp, got)
        };

        // End-to-end post-DMA `4 KiB` / edge `CRC32C` verification directly over `/dev/shm` (`0` copies!).
        if got > 0 {
            let Some(ref wire_cs) = resp.checksums else {
                return Err(ZulufsError::ChecksumMismatch {
                    expected: 1,
                    actual: 0,
                    block_index: cur_off / zulufs_common::CRC_BLOCK_SIZE_BYTES as u32,
                });
            };
            let computed = compute_wire_write_checksums_external(cur_off, &sub_dst, got)?;
            if wire_cs.head_edge_crc32c != computed.head_edge_crc32c {
                return Err(ZulufsError::ChecksumMismatch {
                    expected: wire_cs.head_edge_crc32c.unwrap_or(0),
                    actual: computed.head_edge_crc32c.unwrap_or(0),
                    block_index: cur_off / zulufs_common::CRC_BLOCK_SIZE_BYTES as u32,
                });
            }
            if wire_cs.interior_block_crc32c.len() != computed.interior_block_crc32c.len() {
                return Err(ZulufsError::ChecksumMismatch {
                    expected: wire_cs.interior_block_crc32c.len() as u32,
                    actual: computed.interior_block_crc32c.len() as u32,
                    block_index: cur_off / zulufs_common::CRC_BLOCK_SIZE_BYTES as u32,
                });
            }
            let first_interior_blk =
                (cur_off as usize).div_ceil(zulufs_common::CRC_BLOCK_SIZE_BYTES) as u32;
            for (idx, (&exp, &act)) in wire_cs
                .interior_block_crc32c
                .iter()
                .zip(computed.interior_block_crc32c.iter())
                .enumerate()
            {
                if exp != act {
                    return Err(ZulufsError::ChecksumMismatch {
                        expected: exp,
                        actual: act,
                        block_index: first_interior_blk + idx as u32,
                    });
                }
            }
            if wire_cs.tail_edge_crc32c != computed.tail_edge_crc32c {
                let tail_off = cur_off.saturating_add(got.saturating_sub(1) as u32);
                return Err(ZulufsError::ChecksumMismatch {
                    expected: wire_cs.tail_edge_crc32c.unwrap_or(0),
                    actual: computed.tail_edge_crc32c.unwrap_or(0),
                    block_index: tail_off / zulufs_common::CRC_BLOCK_SIZE_BYTES as u32,
                });
            }
        }

        total_got += got;
        if (got as u32) < step {
            break;
        }
        read_off = read_off.saturating_add(step);
    }

    Ok(total_got)
}
