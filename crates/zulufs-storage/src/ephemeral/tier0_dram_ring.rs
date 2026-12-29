//! Pre-registered RDMA Super-Region [`Tier0DramRing`] supporting GB-scale configurable capacity
//! for variable `40 KiB–64 MiB` `Chunk KV` blocks, CQE-completion-bounded [`DramDmaReadLease`]
//! (`active_dma_pins`), high-watermark (`80%`) asynchronous background NVMe spilling, exact
//! O(active-spills) anti-ABA spill guards, and per-entry `ttl_ms` expiration (`ADR-0005`).

use std::any::Any;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use zulufs_common::{
    CHUNK_SIZE_BYTES, ChunkKvKey, DEFAULT_CHUNK_KV_MAX_TTL_MS, Result, SUBBLOCK_SIZE_BYTES,
    ZulufsError, ephemeral_block_xxh3_64, is_ephemeral_expired, monotonic_now_ms,
};
use zulufs_io::{
    AlignedBufferPool, BASE_PAGE_BYTES, BufClass, BufferPoolConfig, ChannelQuotas,
    DEFAULT_SUPER_REGION_BYTES, FixedBufMut, FixedBufSlice, HopChannel, available_cores,
};
use zulufs_kv::KvEngine;
use zulufs_transport::{ExternalDmaRegion, RdmaDualPdServer, UnregisteredExternalRegion};

use crate::engine::meta_store::EphemeralKey;
use crate::ephemeral::dma_lease::{DramDmaReadLease, PinnedDramRead};
use crate::worker::{
    EphemeralCaller, EphemeralReadOutcome, EphemeralReadReq, EphemeralWriteReq,
    PinnedEphemeralReadOutcome, StorageTarget,
};

/// Default total byte capacity of [`Tier0DramRing`] (`1 GiB` = `16 × 64 MiB` RDMA Super-Regions).
pub const DEFAULT_TIER0_CAPACITY_BYTES: usize = 1024 * 1024 * 1024;
/// Default high watermark percentage (`80%`) triggering background asynchronous NVMe spilling.
pub const DEFAULT_TIER0_HIGH_WATERMARK_PCT: u8 = 80;
/// Default low watermark percentage (`60%`) to which background spilling drains warm entries.
pub const DEFAULT_TIER0_LOW_WATERMARK_PCT: u8 = 60;
/// Default periodic sweep interval for background TTL expiration and watermark checks.
pub const DEFAULT_TIER0_BG_SWEEP_INTERVAL: Duration = Duration::from_millis(100);
/// Power-of-two number of per-key async NVMe mutation lock stripes (never touched on DRAM hot path).
const NVME_KEY_LOCK_STRIPES: usize = 256;
/// Upper bound on pinned/spilling expired heap entries temporarily skipped per victim
/// iteration in `drain_watermark_once` so pinned expired entries cannot cause O(P × V) lock work.
const MAX_LOOP_PINNED_EXPIRED_SKIPS: usize = 8;

/// Configuration for [`Tier0DramRing`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tier0DramRingConfig {
    /// Total byte capacity backed by RDMA-registered `AlignedBufferPool` Super-Regions
    /// (must be a non-zero multiple of `2 MiB` / `BASE_PAGE_BYTES`; default `1 GiB`).
    pub capacity_bytes: usize,
    /// Target byte size per `SuperRegion` (`2 MiB`-aligned multiple; default `64 MiB`,
    /// clamped to `capacity_bytes` when smaller, with `div_ceil` region count and exact channel quota).
    pub super_region_bytes: usize,
    /// Maximum single `Chunk KV` block size absorbed into DRAM (default `64 MiB` = `CHUNK_SIZE_BYTES`).
    pub max_block_bytes: usize,
    /// High watermark percentage (`1..=99`, default `80`) triggering background asynchronous NVMe spill.
    pub high_watermark_pct: u8,
    /// Low watermark percentage (`0..high_watermark_pct`, default `60`) drained to by the background worker.
    pub low_watermark_pct: u8,
    /// Optional cap on simultaneous live + pinned-detached entries in DRAM (`None` = byte-bounded).
    pub max_entries: Option<usize>,
    /// Daemon-configured maximum `ttl_ms` ceiling (`default = 24 h`). Caller `ttl_ms` above this
    /// ceiling is clamped to `max_ttl_ms`.
    pub max_ttl_ms: u64,
    /// Optional default `ttl_ms` applied when a caller omits `ttl_ms` (`None` = no TTL expiry).
    pub default_ttl_ms: Option<u64>,
    /// Periodic sweep interval for background TTL expiry and watermark checks.
    pub bg_sweep_interval: Duration,
    /// Number of per-core shards in the underlying `AlignedBufferPool` (`0` = auto-detect).
    pub pool_num_cores: usize,
}

impl Default for Tier0DramRingConfig {
    fn default() -> Self {
        Self {
            capacity_bytes: DEFAULT_TIER0_CAPACITY_BYTES,
            super_region_bytes: DEFAULT_SUPER_REGION_BYTES,
            max_block_bytes: CHUNK_SIZE_BYTES,
            high_watermark_pct: DEFAULT_TIER0_HIGH_WATERMARK_PCT,
            low_watermark_pct: DEFAULT_TIER0_LOW_WATERMARK_PCT,
            max_entries: None,
            max_ttl_ms: DEFAULT_CHUNK_KV_MAX_TTL_MS,
            default_ttl_ms: None,
            bg_sweep_interval: DEFAULT_TIER0_BG_SWEEP_INTERVAL,
            pool_num_cores: 0,
        }
    }
}

impl Tier0DramRingConfig {
    /// Creates a compact test-friendly config backed by `capacity_bytes` (rounded up to `2 MiB`).
    pub fn miniaturized_for_test(capacity_bytes: usize) -> Self {
        let cap = capacity_bytes
            .max(BASE_PAGE_BYTES)
            .next_multiple_of(BASE_PAGE_BYTES);
        Self {
            capacity_bytes: cap,
            super_region_bytes: DEFAULT_SUPER_REGION_BYTES.min(cap),
            max_block_bytes: CHUNK_SIZE_BYTES.min(cap),
            high_watermark_pct: DEFAULT_TIER0_HIGH_WATERMARK_PCT,
            low_watermark_pct: DEFAULT_TIER0_LOW_WATERMARK_PCT,
            max_entries: None,
            max_ttl_ms: DEFAULT_CHUNK_KV_MAX_TTL_MS,
            default_ttl_ms: None,
            bg_sweep_interval: DEFAULT_TIER0_BG_SWEEP_INTERVAL,
            pool_num_cores: 2,
        }
    }

    /// Validates all configuration bounds before allocating RDMA Super-Regions.
    pub fn validate(&self) -> Result<()> {
        if self.capacity_bytes < BASE_PAGE_BYTES
            || !self.capacity_bytes.is_multiple_of(BASE_PAGE_BYTES)
        {
            return Err(ZulufsError::InvalidArgument(format!(
                "Tier0DramRing capacity_bytes ({}) must be a non-zero multiple of {} (2 MiB)",
                self.capacity_bytes, BASE_PAGE_BYTES
            )));
        }
        if self.super_region_bytes < BASE_PAGE_BYTES
            || !self.super_region_bytes.is_multiple_of(BASE_PAGE_BYTES)
            || self.super_region_bytes > u32::MAX as usize
        {
            return Err(ZulufsError::InvalidArgument(format!(
                "Tier0DramRing super_region_bytes ({}) must be a non-zero multiple of {} and <= u32::MAX",
                self.super_region_bytes, BASE_PAGE_BYTES
            )));
        }
        if self.max_block_bytes == 0 || self.max_block_bytes > CHUNK_SIZE_BYTES {
            return Err(ZulufsError::InvalidArgument(format!(
                "Tier0DramRing max_block_bytes ({}) must be in 1..={CHUNK_SIZE_BYTES}",
                self.max_block_bytes
            )));
        }
        if self.high_watermark_pct == 0 || self.high_watermark_pct > 99 {
            return Err(ZulufsError::InvalidArgument(format!(
                "Tier0DramRing high_watermark_pct ({}) must be in 1..=99",
                self.high_watermark_pct
            )));
        }
        if self.low_watermark_pct >= self.high_watermark_pct {
            return Err(ZulufsError::InvalidArgument(format!(
                "Tier0DramRing low_watermark_pct ({}) must be < high_watermark_pct ({})",
                self.low_watermark_pct, self.high_watermark_pct
            )));
        }
        if self.max_entries == Some(0) {
            return Err(ZulufsError::InvalidArgument(
                "Tier0DramRing max_entries must be >= 1 when set".into(),
            ));
        }
        if self.max_ttl_ms == 0 {
            return Err(ZulufsError::InvalidArgument(
                "Tier0DramRing max_ttl_ms must be > 0".into(),
            ));
        }
        if self.default_ttl_ms == Some(0) {
            return Err(ZulufsError::InvalidArgument(
                "Tier0DramRing default_ttl_ms must be > 0 when set".into(),
            ));
        }
        if self.bg_sweep_interval.is_zero() {
            return Err(ZulufsError::InvalidArgument(
                "Tier0DramRing bg_sweep_interval must be > 0".into(),
            ));
        }
        Ok(())
    }
}

/// Outcome of a [`Tier0DramRing::put_or_spill`] or [`Tier0DramRing::put_or_spill_with_ttl`] write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tier0PutOutcome {
    pub stored_in_dram: bool,
    pub byte_len: u32,
    pub xxh3_64_digest: u64,
    /// Effective TTL applied after clamping to `config.max_ttl_ms` (`None` = no TTL expiry).
    pub effective_ttl_ms: Option<u64>,
}

/// Outcome of a [`Tier0DramRing::get_pinned_or_spill`] read.
#[derive(Debug)]
pub enum Tier0GetOutcome {
    /// Zero-copy DMA-pinned hit directly in RDMA-registered Tier-0 DRAM Ring.
    DramHit(PinnedDramRead),
    /// Verified `xxh3_64` hit spilled on NVMe `Ephemeral` tier.
    SpillHit {
        data: Bytes,
        xxh3_64_digest: u64,
        expires_at_ms: u64,
    },
    /// Clean `CacheMiss` (absent, expired via TTL, or NVMe anti-`NaN` digest mismatch).
    Miss,
}

/// Zero-copy RMA-oriented outcome of [`Tier0DramRing::get_pinned_or_spill_rma`] avoiding heap
/// bounce copies for `< 2 MiB` `Fifo4K` NVMe spill hits (`P1-2`).
pub enum Tier0RmaGetOutcome {
    /// Zero-copy DMA-pinned hit directly in RDMA-registered Tier-0 DRAM Ring (carrying hardware
    /// `lkey` per Super-Region when registered under `Client-Facing PD`).
    DramHit(PinnedDramRead),
    /// Zero-copy `AlignedBufferPool` `FixedBufSlice` hit spilled in NVMe `Fifo4K` (`0` copies!).
    SpillHitPinned {
        buf: FixedBufSlice,
        xxh3_64_digest: u64,
        expires_at_ms: u64,
    },
    /// Multi-subblock `Slot2M64M` hit spilled on NVMe.
    SpillHitBytes {
        data: Bytes,
        xxh3_64_digest: u64,
        expires_at_ms: u64,
    },
    /// Clean `CacheMiss`.
    Miss,
}

/// Live telemetry counters for [`Tier0DramRing`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Tier0DramRingStats {
    pub dram_hits: u64,
    pub dram_misses: u64,
    pub spill_hits: u64,
    pub spill_evictions: u64,
    pub bg_spill_evictions: u64,
    pub dram_bypasses: u64,
    pub anti_aba_aborts: u64,
    pub ttl_dram_drops: u64,
    pub ttl_spill_drops: u64,
    pub active_pinned_slots: usize,
    pub live_dram_entries: usize,
    pub live_spill_entries: usize,
    pub used_dram_bytes: usize,
    pub capacity_bytes: usize,
}

/// RAII handle owning the background high-watermark async NVMe spill worker task.
///
/// Dropping the handle signals the background task to stop cleanly; calling [`Self::shutdown`]
/// awaits task completion.
pub struct BackgroundSpillHandle {
    ring: Arc<Tier0DramRing>,
    worker_active_flag: Arc<AtomicBool>,
    shutdown_tx: watch::Sender<bool>,
    join_handle: Option<JoinHandle<()>>,
}

impl BackgroundSpillHandle {
    /// Signals the background spill worker to stop and awaits its completion.
    pub async fn shutdown(mut self) {
        self.signal_stop();
        if let Some(jh) = self.join_handle.take() {
            let _ = jh.await;
        }
    }

    /// Signals the background spill worker to stop without awaiting join.
    pub fn signal_stop(&self) {
        let _ = self.shutdown_tx.send(true);
        self.ring
            .deactivate_bg_worker_slot(&self.worker_active_flag);
        self.ring.spill_notify.notify_waiters();
    }
}

impl Drop for BackgroundSpillHandle {
    fn drop(&mut self) {
        self.signal_stop();
    }
}

struct DrainActiveGuard<'a> {
    ring: &'a Tier0DramRing,
}

impl<'a> DrainActiveGuard<'a> {
    fn enter(ring: &'a Tier0DramRing) -> Self {
        ring.bg_drain_active.fetch_add(1, Ordering::AcqRel);
        Self { ring }
    }
}

impl Drop for DrainActiveGuard<'_> {
    fn drop(&mut self) {
        if self.ring.bg_drain_active.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.ring.idle_notify.notify_waiters();
        }
    }
}

struct InFlightSpillGuard<'a> {
    ring: &'a Tier0DramRing,
}

impl<'a> InFlightSpillGuard<'a> {
    fn enter(ring: &'a Tier0DramRing) -> Self {
        ring.bg_spills_in_flight.fetch_add(1, Ordering::AcqRel);
        Self { ring }
    }
}

impl Drop for InFlightSpillGuard<'_> {
    fn drop(&mut self) {
        if self.ring.bg_spills_in_flight.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.ring.idle_notify.notify_waiters();
        }
    }
}

type BasePageKey = (u16, u32);

#[inline]
fn base_page_key_for_slice(seg: &FixedBufSlice) -> BasePageKey {
    (
        seg.super_region_id(),
        seg.region_offset() / BASE_PAGE_BYTES as u32,
    )
}

#[inline]
fn base_page_key_for_mut(buf: &FixedBufMut) -> BasePageKey {
    (
        buf.super_region_id(),
        buf.region_offset() / BASE_PAGE_BYTES as u32,
    )
}

struct DramEntry {
    entry_id: u64,
    entry_epoch: u64,
    segments: Arc<Vec<FixedBufSlice>>,
    logical_len: usize,
    reserved_bytes: usize,
    xxh3_64_digest: u64,
    active_dma_pins: Arc<AtomicU32>,
    /// Monotonic expiration timestamp in ms (`0` = no TTL expiry).
    expires_at_ms: u64,
    /// Second-chance clock bit set on DRAM read hits.
    referenced: bool,
    /// `true` while a background or foreground NVMe spill is actively writing this entry.
    spilling: bool,
}

impl DramEntry {
    #[inline]
    fn is_expired_at(&self, now_ms: u64) -> bool {
        is_ephemeral_expired(self.expires_at_ms, now_ms)
    }

    #[inline]
    fn is_pinned(&self) -> bool {
        self.active_dma_pins.load(Ordering::Acquire) > 0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SpillIndexEntry {
    spill_seq: u64,
    expires_at_ms: u64,
    nvme_token: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PendingNvmeDelete {
    /// Delete NVMe spill if key is still absent from `spill_index` and `in_flight_spills`.
    IfNoLiveSpill,
    /// Delete NVMe spill only if its on-target metadata is expired at `now_ms`.
    IfExpired { now_ms: u64 },
}

struct DetachedEntry {
    active_dma_pins: Arc<AtomicU32>,
    segments_weak: std::sync::Weak<Vec<FixedBufSlice>>,
    reserved_bytes: usize,
    page_keys: Vec<BasePageKey>,
}

struct RingInner {
    entries: HashMap<ChunkKvKey, DramEntry>,
    /// Second-chance FIFO/Clock eviction queue storing `(key, entry_id)`.
    eviction_queue: VecDeque<(ChunkKvKey, u64)>,
    /// Detached entries that were overwritten or deleted while holding active `DramDmaReadLease`s
    /// or cloned `SelectedVictim` segments, retaining page refcounts until BOTH `active_dma_pins`
    /// and `segments_weak.strong_count()` reach `0` (`R2 P1-2`).
    detached_pins: Vec<DetachedEntry>,
    /// Refcounts of distinct physical `2 MiB` base pages `(super_region_id, base_page_idx)`
    /// currently held by `Tier0DramRing` across live entries, `detached_pins`, and in-flight
    /// pre-install segment allocations (`R2 P1-2`).
    page_refcounts: HashMap<BasePageKey, usize>,
    /// Subset of `page_refcounts` held solely by `detached_pins` so shared-pool slab packing
    /// (`alloc_writable_segments`) never mistakes a retired/reused `(sr, pg)` for a live ring slab.
    detached_page_refcounts: HashMap<BasePageKey, usize>,
    /// In-flight allocations currently permitted to reserve a fresh `2 MiB` base page from
    /// `AlignedBufferPool` before registering its `BasePageKey` in `page_refcounts` (`R2 P1-2`).
    reserved_new_pages: usize,
    used_reserved_bytes: usize,
    /// Spilled NVMe keys mapped to `(spill_seq, expires_at_ms, nvme_token)` (`expires_at_ms == 0` = no expiry).
    spill_index: HashMap<ChunkKvKey, SpillIndexEntry>,
    /// Lazy min-heap of TTL-bearing DRAM entries `(expires_at_ms, entry_id, key)` (`expires_at_ms != 0`).
    dram_ttl_heap: BinaryHeap<Reverse<(u64, u64, ChunkKvKey)>>,
    live_dram_ttl_entries: usize,
    /// Lazy min-heap of TTL-bearing spilled entries `(expires_at_ms, spill_seq, key)` (`expires_at_ms != 0`).
    spill_ttl_heap: BinaryHeap<Reverse<(u64, u64, ChunkKvKey)>>,
    live_spill_ttl_entries: usize,
    /// Active out-of-lock NVMe spills (`key -> spill_seq`), O(concurrent spills) RAM.
    in_flight_spills: HashMap<ChunkKvKey, u64>,
    /// Deferred async NVMe deletions drained by the background worker so foreground DRAM puts
    /// and lazy expired reads never stall on `nvme_key_lock` or SSD deletes.
    pending_nvme_deletes: HashMap<ChunkKvKey, PendingNvmeDelete>,
    next_seq: u64,
    next_entry_id: u64,
}

impl RingInner {
    fn record_dram_ttl(&mut self, key: ChunkKvKey, entry_id: u64, expires_at_ms: u64) {
        if expires_at_ms != 0 {
            self.live_dram_ttl_entries = self.live_dram_ttl_entries.saturating_add(1);
            self.dram_ttl_heap
                .push(Reverse((expires_at_ms, entry_id, key)));
        }
    }

    fn maybe_compact_ttl_heap(&mut self) {
        let limit = self
            .live_dram_ttl_entries
            .saturating_mul(4)
            .saturating_add(64);
        if self.dram_ttl_heap.len() > limit {
            self.dram_ttl_heap.retain(|Reverse((_, eid, k))| {
                self.entries.get(k).is_some_and(|e| e.entry_id == *eid)
            });
        }
    }

    fn maybe_compact_spill_ttl_heap(&mut self) {
        let limit = self
            .live_spill_ttl_entries
            .saturating_mul(4)
            .saturating_add(64);
        if self.spill_ttl_heap.len() > limit {
            self.spill_ttl_heap.retain(|Reverse((_, seq, k))| {
                self.spill_index
                    .get(k)
                    .is_some_and(|e| e.spill_seq == *seq && e.expires_at_ms != 0)
            });
        }
    }

    fn insert_spill_entry(&mut self, key: ChunkKvKey, entry: SpillIndexEntry) {
        if let Some(prev) = self.spill_index.insert(key, entry)
            && prev.expires_at_ms != 0
        {
            self.live_spill_ttl_entries = self.live_spill_ttl_entries.saturating_sub(1);
        }
        if entry.expires_at_ms != 0 {
            self.live_spill_ttl_entries = self.live_spill_ttl_entries.saturating_add(1);
            self.spill_ttl_heap
                .push(Reverse((entry.expires_at_ms, entry.spill_seq, key)));
        }
        self.maybe_compact_spill_ttl_heap();
    }

    fn remove_spill_entry(&mut self, key: &ChunkKvKey) -> Option<SpillIndexEntry> {
        let prev = self.spill_index.remove(key)?;
        if prev.expires_at_ms != 0 {
            self.live_spill_ttl_entries = self.live_spill_ttl_entries.saturating_sub(1);
            self.maybe_compact_spill_ttl_heap();
        }
        Some(prev)
    }

    fn enqueue_nvme_delete(&mut self, key: ChunkKvKey, kind: PendingNvmeDelete) {
        match (self.pending_nvme_deletes.get(&key).copied(), kind) {
            (Some(PendingNvmeDelete::IfNoLiveSpill), _) => {}
            (
                Some(PendingNvmeDelete::IfExpired { now_ms: prev }),
                PendingNvmeDelete::IfExpired { now_ms },
            ) => {
                self.pending_nvme_deletes.insert(
                    key,
                    PendingNvmeDelete::IfExpired {
                        now_ms: prev.max(now_ms),
                    },
                );
            }
            _ => {
                self.pending_nvme_deletes.insert(key, kind);
            }
        }
    }

    fn prune_evicted_spills(&mut self, evicted_keys: &[(EphemeralKey, u64)]) {
        for &(ev_key, ev_token) in evicted_keys {
            if let EphemeralKey::ChunkKv(ck) = ev_key
                && self
                    .spill_index
                    .get(&ck)
                    .is_some_and(|e| e.nvme_token == ev_token)
            {
                self.remove_spill_entry(&ck);
            }
        }
    }
    fn next_token(&mut self) -> u64 {
        let tok = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1).max(1);
        tok
    }

    fn next_entry_id(&mut self) -> u64 {
        let id = self.next_entry_id;
        self.next_entry_id = self.next_entry_id.wrapping_add(1).max(1);
        id
    }

    fn inc_page_ref(&mut self, pk: BasePageKey) {
        *self.page_refcounts.entry(pk).or_insert(0) += 1;
    }

    fn dec_page_ref(&mut self, pk: BasePageKey) {
        if let Some(cnt) = self.page_refcounts.get_mut(&pk) {
            *cnt -= 1;
            if *cnt == 0 {
                self.page_refcounts.remove(&pk);
            }
        }
    }

    fn inc_detached_page_ref(&mut self, pk: BasePageKey) {
        *self.detached_page_refcounts.entry(pk).or_insert(0) += 1;
    }

    fn dec_detached_page_ref(&mut self, pk: BasePageKey) {
        if let Some(cnt) = self.detached_page_refcounts.get_mut(&pk) {
            *cnt -= 1;
            if *cnt == 0 {
                self.detached_page_refcounts.remove(&pk);
            }
        }
    }

    #[inline]
    fn is_live_owned_page(&self, pk: BasePageKey) -> bool {
        self.page_refcounts.get(&pk).copied().unwrap_or(0)
            > self.detached_page_refcounts.get(&pk).copied().unwrap_or(0)
    }

    #[inline]
    fn owned_page_count(&self) -> usize {
        self.page_refcounts.len()
    }

    fn prune_detached_pins(&mut self) {
        let mut i = 0;
        while i < self.detached_pins.len() {
            let entry = &self.detached_pins[i];
            if entry.active_dma_pins.load(Ordering::Acquire) == 0
                && entry.segments_weak.strong_count() == 0
            {
                let detached = self.detached_pins.swap_remove(i);
                for pk in detached.page_keys {
                    self.dec_detached_page_ref(pk);
                    self.dec_page_ref(pk);
                }
            } else {
                i += 1;
            }
        }
    }

    /// Removes `key` from `entries`, updates `used_reserved_bytes`, and either:
    /// - transfers `page_refcounts` ownership to `detached_pins` if DMA-pinned or another
    ///   `Arc<Vec<FixedBufSlice>>` clone (e.g., `SelectedVictim` mid-copy) is still alive, OR
    /// - drops the lock-free `FixedBufSlice`s immediately BEFORE decrementing `page_refcounts`
    ///   so physical `2 MiB` base pages are guaranteed returned to `AlignedBufferPool` before
    ///   `owned_page_count()` drops.
    ///
    /// Returns `None` if `key` was absent, `Some(None)` if removed and freed immediately, or
    /// `Some(Some(segs))` if removed and detached for out-of-lock drop.
    fn remove_dram_entry(&mut self, key: &ChunkKvKey) -> Option<Option<Arc<Vec<FixedBufSlice>>>> {
        let old = self.entries.remove(key)?;
        if old.expires_at_ms != 0 {
            self.live_dram_ttl_entries = self.live_dram_ttl_entries.saturating_sub(1);
        }
        self.used_reserved_bytes = self.used_reserved_bytes.saturating_sub(old.reserved_bytes);
        let page_keys: Vec<BasePageKey> =
            old.segments.iter().map(base_page_key_for_slice).collect();
        if old.is_pinned() || Arc::strong_count(&old.segments) > 1 {
            for &pk in &page_keys {
                self.inc_detached_page_ref(pk);
            }
            self.detached_pins.push(DetachedEntry {
                active_dma_pins: old.active_dma_pins,
                segments_weak: Arc::downgrade(&old.segments),
                reserved_bytes: old.reserved_bytes,
                page_keys,
            });
            Some(Some(old.segments))
        } else {
            drop(old.segments);
            for pk in page_keys {
                self.dec_page_ref(pk);
            }
            Some(None)
        }
    }

    fn detached_pinned_bytes(&self) -> usize {
        self.detached_pins.iter().map(|d| d.reserved_bytes).sum()
    }

    fn effective_used_bytes(&self) -> usize {
        self.used_reserved_bytes
            .saturating_add(self.detached_pinned_bytes())
    }

    fn effective_used_entries(&self) -> usize {
        self.entries.len().saturating_add(self.detached_pins.len())
    }

    /// Amortized `O(1)` compaction preventing unbounded `eviction_queue` and `dram_ttl_heap`
    /// growth under heavy overwrite, delete, or TTL-expiry churn below the high watermark.
    fn maybe_compact_eviction_queue(&mut self) {
        let limit = self.entries.len().saturating_mul(4).saturating_add(64);
        if self.eviction_queue.len() > limit {
            self.eviction_queue
                .retain(|(k, eid)| self.entries.get(k).is_some_and(|e| e.entry_id == *eid));
        }
        self.maybe_compact_ttl_heap();
    }
}

struct SelectedVictim {
    key: ChunkKvKey,
    entry_id: u64,
    spill_seq: u64,
    segments: Arc<Vec<FixedBufSlice>>,
    logical_len: usize,
    expires_at_ms: u64,
}

/// RAII permit reserving `1` new `2 MiB` base page slot in `RingInner::reserved_new_pages`
/// while `AlignedBufferPool::alloc` executes outside `self.inner.lock()` (`R2 P1-2`).
struct PendingNewPagePermit<'a> {
    inner: &'a Mutex<RingInner>,
    active: bool,
}

impl PendingNewPagePermit<'_> {
    fn disarm_locked(&mut self, inner: &mut RingInner) {
        if self.active {
            self.active = false;
            inner.reserved_new_pages = inner.reserved_new_pages.saturating_sub(1);
        }
    }
}

impl Drop for PendingNewPagePermit<'_> {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            let mut inner = self.inner.lock();
            inner.reserved_new_pages = inner.reserved_new_pages.saturating_sub(1);
        }
    }
}

/// RAII container of writable Super-Region segments whose `BasePageKey`s are already registered
/// in `RingInner::page_refcounts`.
struct WritableSegments<'a> {
    inner: &'a Mutex<RingInner>,
    wbufs: Vec<(FixedBufMut, usize)>,
    reserved_bytes: usize,
    page_keys: Vec<BasePageKey>,
}

impl<'a> WritableSegments<'a> {
    fn freeze_with_data(mut self, data: &[u8]) -> Result<AllocatedSegments<'a>> {
        let mut segs = Vec::with_capacity(self.wbufs.len());
        let mut off = 0usize;
        let wbufs = std::mem::take(&mut self.wbufs);
        for (mut wbuf, chunk_len) in wbufs {
            wbuf[..chunk_len].copy_from_slice(&data[off..off + chunk_len]);
            segs.push(wbuf.freeze_len(chunk_len)?);
            off += chunk_len;
        }
        let page_keys = std::mem::take(&mut self.page_keys);
        let reserved_bytes = self.reserved_bytes;
        Ok(AllocatedSegments {
            inner: self.inner,
            segments: Some(Arc::new(segs)),
            reserved_bytes,
            page_keys,
        })
    }
}

impl Drop for WritableSegments<'_> {
    fn drop(&mut self) {
        self.wbufs.clear();
        if !self.page_keys.is_empty() {
            let mut inner = self.inner.lock();
            for pk in self.page_keys.drain(..) {
                inner.dec_page_ref(pk);
            }
        }
    }
}

/// RAII container of frozen Super-Region segments whose `BasePageKey`s are already registered in
/// `RingInner::page_refcounts`. Dropping without installing frees buffers FIRST, then decrements
/// `page_refcounts` (`R2 P1-2`).
struct AllocatedSegments<'a> {
    inner: &'a Mutex<RingInner>,
    segments: Option<Arc<Vec<FixedBufSlice>>>,
    reserved_bytes: usize,
    page_keys: Vec<BasePageKey>,
}

impl AllocatedSegments<'_> {
    fn into_installed_locked(mut self) -> (Arc<Vec<FixedBufSlice>>, usize) {
        self.page_keys.clear();
        let segs = self.segments.take().expect("segments present");
        (segs, self.reserved_bytes)
    }
}

impl Drop for AllocatedSegments<'_> {
    fn drop(&mut self) {
        drop(self.segments.take());
        if !self.page_keys.is_empty() {
            let mut inner = self.inner.lock();
            for pk in self.page_keys.drain(..) {
                inner.dec_page_ref(pk);
            }
        }
    }
}

/// RAII cleanup guard ensuring cancelled futures never leak `in_flight_spills` or `entry.spilling`.
struct SpillCancelGuard<'a> {
    inner: &'a Mutex<RingInner>,
    spill_entry: Option<(ChunkKvKey, u64)>,
    spilling_entry: Option<(ChunkKvKey, u64)>,
}

impl<'a> SpillCancelGuard<'a> {
    fn disarm(&mut self) {
        self.spill_entry = None;
        self.spilling_entry = None;
    }
}

impl Drop for SpillCancelGuard<'_> {
    fn drop(&mut self) {
        if self.spill_entry.is_none() && self.spilling_entry.is_none() {
            return;
        }
        let mut inner = self.inner.lock();
        if let Some((k, seq)) = self.spill_entry
            && inner.in_flight_spills.get(&k) == Some(&seq)
        {
            inner.in_flight_spills.remove(&k);
        }
        if let Some((k, eid)) = self.spilling_entry
            && let Some(ent) = inner.entries.get_mut(&k)
            && ent.entry_id == eid
        {
            ent.spilling = false;
            inner.eviction_queue.push_back((k, eid));
        }
    }
}

/// Pre-registered RDMA Super-Region Tier-0 DRAM Ring with CQE-bounded `DramDmaReadLease`,
/// background high-watermark async NVMe spilling, anti-ABA guards, and `ttl_ms` expiration.
pub struct Tier0DramRing {
    config: Tier0DramRingConfig,
    pool: AlignedBufferPool,
    /// Per-SuperRegion hardware RDMA registration handles under `Client-Facing PD` (or
    /// `UnregisteredExternalRegion` fallbacks on TCP-only / non-RDMA hosts), ordered 1:1 with
    /// `pool.super_region_iovecs()` (`P1-2`).
    super_region_regions: Arc<Vec<Arc<dyn ExternalDmaRegion>>>,
    hop_channel: HopChannel,
    /// `true` when `pool` may be concurrently used by other channels or callers on `hop_channel`.
    is_shared_pool: bool,
    /// Shared-read / exclusive-write gate coordinating atomic in-place replacement of an
    /// existing unpinned entry on `BufferPoolExhausted` without allowing other keys to steal
    /// freshly released Super-Region pages. Lock order: ALWAYS `alloc_gate` before `inner`.
    alloc_gate: RwLock<()>,
    inner: Mutex<RingInner>,
    /// Striped async locks serializing NVMe-mutating operations (`write_ephemeral` / `delete_ephemeral`)
    /// per key without ever being acquired on DRAM read/write fast paths.
    nvme_key_locks: Box<[tokio::sync::Mutex<()>]>,
    spill_notify: Arc<Notify>,
    idle_notify: Arc<Notify>,
    bg_worker_count: AtomicUsize,
    bg_drain_active: AtomicUsize,
    force_spill_needed: AtomicBool,
    bg_spills_in_flight: AtomicUsize,
    dram_hits: AtomicU64,
    dram_misses: AtomicU64,
    spill_hits: AtomicU64,
    spill_evictions: AtomicU64,
    bg_spill_evictions: AtomicU64,
    dram_bypasses: AtomicU64,
    anti_aba_aborts: AtomicU64,
    ttl_dram_drops: AtomicU64,
    ttl_spill_drops: AtomicU64,
}

impl Tier0DramRing {
    /// Allocates a new [`Tier0DramRing`] backed by a dedicated RDMA-registerable
    /// [`AlignedBufferPool`] sized to `config.capacity_bytes`.
    pub fn try_new(config: Tier0DramRingConfig) -> Result<Self> {
        Self::try_new_with_rdma(config, None)
    }

    /// Allocates a new [`Tier0DramRing`] and, when `rdma` is `Some`, registers every
    /// `SuperRegion` under `RdmaDualPdServer`'s `Client-Facing PD` (`IBV_ACCESS_LOCAL_WRITE` only).
    pub fn try_new_with_rdma(
        config: Tier0DramRingConfig,
        rdma: Option<&RdmaDualPdServer>,
    ) -> Result<Self> {
        config.validate()?;
        let sr_bytes = config.super_region_bytes.min(config.capacity_bytes);
        let sr_count = config.capacity_bytes.div_ceil(sr_bytes);
        let total_pages = config.capacity_bytes / BASE_PAGE_BYTES;
        let num_cores = if config.pool_num_cores == 0 {
            // Cap auto-detected core shards so small/medium rings on many-core hosts do not
            // fragment physical 2 MiB base pages across idle per-core free lists.
            let max_useful_cores = (total_pages / 32).clamp(1, 16);
            available_cores().clamp(1, max_useful_cores)
        } else {
            config.pool_num_cores
        };
        let pool_cfg = BufferPoolConfig {
            super_region_bytes: sr_bytes,
            super_region_count: sr_count,
            num_cores,
            quotas: Some(ChannelQuotas {
                client_hop1_pages: total_pages,
                chain_hop2_pages: 0,
                tail_hop3_pages: 0,
                read_staging_pages: 0,
                admin_bg_pages: 0,
            }),
        };
        let pool = AlignedBufferPool::new(pool_cfg)?;
        Self::with_pool_and_rdma(config, pool, HopChannel::ClientHop1, rdma)
    }

    /// Convenience constructor panicking only if `config` is invalid or `mmap` fails.
    pub fn new(config: Tier0DramRingConfig) -> Self {
        Self::try_new(config).expect("valid Tier0DramRingConfig and SuperRegion mmap")
    }

    /// Convenience constructor optionally registering every `SuperRegion` under `rdma`'s
    /// `Client-Facing PD`, panicking only if `config` is invalid or `mmap` fails.
    pub fn new_with_rdma(config: Tier0DramRingConfig, rdma: Option<&RdmaDualPdServer>) -> Self {
        Self::try_new_with_rdma(config, rdma)
            .expect("valid Tier0DramRingConfig and SuperRegion mmap")
    }

    /// Creates a [`Tier0DramRing`] over a caller-provided RDMA-registered [`AlignedBufferPool`].
    ///
    /// Allows sharing the exact same `AlignedBufferPool` registered with `RdmaContext::open` so
    /// every cached `Chunk KV` block lives inside registered RDMA Memory Regions (`ibv_mr`).
    ///
    /// When `pool` is shared across multiple `HopChannel`s (e.g., `StorageTarget`'s buffer pool),
    /// `hop_channel` must retain at least `1 × 2 MiB` page of headroom above `config.capacity_bytes`
    /// so concurrent storage operations cannot starve on `BufferPoolExhausted`.
    pub fn with_pool(
        config: Tier0DramRingConfig,
        pool: AlignedBufferPool,
        hop_channel: HopChannel,
    ) -> Result<Self> {
        Self::with_pool_and_rdma(config, pool, hop_channel, None)
    }

    /// Creates a [`Tier0DramRing`] over `pool` and optionally registers each `SuperRegion`
    /// under `rdma`'s `Client-Facing PD` (`IBV_ACCESS_LOCAL_WRITE` only), falling back to
    /// [`UnregisteredExternalRegion`] on TCP-only hosts or registration error.
    pub fn with_pool_and_rdma(
        config: Tier0DramRingConfig,
        pool: AlignedBufferPool,
        hop_channel: HopChannel,
        rdma: Option<&RdmaDualPdServer>,
    ) -> Result<Self> {
        config.validate()?;
        let quotas = pool.quotas();
        let channel_pages = quotas.quota_for(hop_channel);
        let ring_pages = config.capacity_bytes / BASE_PAGE_BYTES;
        let has_other_channels = quotas.total_pages() > channel_pages;
        let min_required_pages = if has_other_channels {
            ring_pages.saturating_add(1)
        } else {
            ring_pages
        };
        if channel_pages < min_required_pages {
            return Err(ZulufsError::InvalidArgument(format!(
                "AlignedBufferPool quota for {hop_channel:?} ({} B / {channel_pages} pages) < required {} B ({min_required_pages} pages; shared_pool={has_other_channels})",
                channel_pages.saturating_mul(BASE_PAGE_BYTES),
                min_required_pages.saturating_mul(BASE_PAGE_BYTES),
            )));
        }
        let super_region_regions = build_super_region_dma_regions(&pool, rdma);
        let is_shared_pool = has_other_channels || channel_pages > ring_pages;
        Ok(Self {
            config,
            pool,
            super_region_regions,
            hop_channel,
            is_shared_pool,
            alloc_gate: RwLock::new(()),
            inner: Mutex::new(RingInner {
                entries: HashMap::new(),
                eviction_queue: VecDeque::new(),
                detached_pins: Vec::new(),
                page_refcounts: HashMap::new(),
                detached_page_refcounts: HashMap::new(),
                reserved_new_pages: 0,
                used_reserved_bytes: 0,
                spill_index: HashMap::new(),
                dram_ttl_heap: BinaryHeap::new(),
                live_dram_ttl_entries: 0,
                spill_ttl_heap: BinaryHeap::new(),
                live_spill_ttl_entries: 0,
                in_flight_spills: HashMap::new(),
                pending_nvme_deletes: HashMap::new(),
                next_seq: 1,
                next_entry_id: 1,
            }),
            nvme_key_locks: (0..NVME_KEY_LOCK_STRIPES)
                .map(|_| tokio::sync::Mutex::new(()))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            spill_notify: Arc::new(Notify::new()),
            idle_notify: Arc::new(Notify::new()),
            bg_worker_count: AtomicUsize::new(0),
            bg_drain_active: AtomicUsize::new(0),
            force_spill_needed: AtomicBool::new(false),
            bg_spills_in_flight: AtomicUsize::new(0),
            dram_hits: AtomicU64::new(0),
            dram_misses: AtomicU64::new(0),
            spill_hits: AtomicU64::new(0),
            spill_evictions: AtomicU64::new(0),
            bg_spill_evictions: AtomicU64::new(0),
            dram_bypasses: AtomicU64::new(0),
            anti_aba_aborts: AtomicU64::new(0),
            ttl_dram_drops: AtomicU64::new(0),
            ttl_spill_drops: AtomicU64::new(0),
        })
    }

    #[inline]
    pub const fn config(&self) -> Tier0DramRingConfig {
        self.config
    }

    /// Returns the underlying RDMA-registerable [`AlignedBufferPool`] backing this DRAM ring.
    #[inline]
    pub fn buffer_pool(&self) -> &AlignedBufferPool {
        &self.pool
    }

    /// Returns one `2 MiB`-aligned `libc::iovec` per `SuperRegion` suitable for `ibv_reg_mr` /
    /// `io_uring_register_buffers`.
    #[inline]
    pub fn super_region_iovecs(&self) -> Vec<libc::iovec> {
        self.pool.super_region_iovecs()
    }

    /// Returns `true` if a background high-watermark async spill worker is currently attached.
    #[inline]
    pub fn has_bg_worker(&self) -> bool {
        self.bg_worker_count.load(Ordering::Acquire) > 0
    }

    fn deactivate_bg_worker_slot(&self, active_flag: &AtomicBool) {
        if active_flag.swap(false, Ordering::AcqRel) {
            let prev = self.bg_worker_count.fetch_sub(1, Ordering::AcqRel);
            debug_assert!(prev > 0, "bg_worker_count underflow");
        }
    }

    /// Spawns the background high-watermark (`80%`) asynchronous NVMe spill and TTL sweeper task.
    ///
    /// When foreground `ChunkKvPut` pushes DRAM occupancy to `>= high_watermark_pct`, this worker
    /// wakes asynchronously, drops expired DRAM entries in place with zero SSD writes, and spills
    /// warm unpinned entries to NVMe until usage reaches `<= low_watermark_pct`.
    pub fn spawn_bg_spill_worker<K: KvEngine>(
        self: &Arc<Self>,
        target: Arc<StorageTarget<K>>,
    ) -> BackgroundSpillHandle {
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let worker_active_flag = Arc::new(AtomicBool::new(true));
        self.bg_worker_count.fetch_add(1, Ordering::AcqRel);
        let ring = Arc::clone(self);
        let task_active_flag = Arc::clone(&worker_active_flag);
        let sweep_interval = self.config.bg_sweep_interval;

        let join_handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = ring.spill_notify.notified() => {}
                    _ = tokio::time::sleep(sweep_interval) => {}
                }
                if *shutdown_rx.borrow() {
                    break;
                }
                let _ = ring.drain_watermark_once(&target, true).await;
            }
            ring.deactivate_bg_worker_slot(&task_active_flag);
            ring.idle_notify.notify_waiters();
        });

        BackgroundSpillHandle {
            ring: Arc::clone(self),
            worker_active_flag,
            shutdown_tx,
            join_handle: Some(join_handle),
        }
    }

    /// Runs one background-style TTL purge (DRAM + `spill_index`), deferred NVMe delete drain,
    /// and high-watermark-to-low-watermark NVMe spill pass.
    ///
    /// Returns the number of live warm entries spilled to NVMe during this pass.
    pub async fn drain_watermark_once<K: KvEngine>(
        &self,
        target: &StorageTarget<K>,
        from_bg_worker: bool,
    ) -> Result<usize> {
        // Fast path for idle/empty rings: avoid repeated lock acquisitions on periodic bg ticks.
        {
            let inner = self.inner.lock();
            if inner.entries.is_empty()
                && inner.spill_index.is_empty()
                && inner.pending_nvme_deletes.is_empty()
                && inner.detached_pins.is_empty()
                && !self.force_spill_needed.load(Ordering::Acquire)
            {
                return Ok(0);
            }
        }
        let _drain_guard = DrainActiveGuard::enter(self);
        let mut spilled = 0usize;

        // Step 1: Always drop expired unpinned DRAM entries in place without touching NVMe,
        // sweep expired `spill_index` entries, and drain any deferred NVMe deletes.
        let expired_dropped = self.purge_expired_in_place();
        drop(expired_dropped);
        self.sweep_expired_spills();
        self.drain_pending_nvme_deletes(target).await;

        // Step 2: Check whether high watermark or explicit allocation pressure requires spilling.
        let mut forced = self.force_spill_needed.swap(false, Ordering::AcqRel);
        let should_drain = {
            let mut inner = self.inner.lock();
            inner.prune_detached_pins();
            self.is_above_high_watermark_locked(&inner) || forced
        };
        if !should_drain {
            return Ok(0);
        }

        let quota_pages = self.ring_page_budget();
        let low_pages = self.low_watermark_pages();
        let mut forced_spilled = 0usize;

        // Step 3: Spill warm unpinned entries until usage <= low_watermark_pct AND Tier0DramRing's
        // own distinct physical 2 MiB base pages <= low_watermark_pages (or none available).
        loop {
            let now_ms = monotonic_now_ms();
            let mut deferred = Vec::new();
            let mut expired_dropped = 0usize;
            let victim = {
                let mut inner = self.inner.lock();
                inner.prune_detached_pins();
                let expired = self.collect_expired_unpinned_budgeted_locked(
                    &mut inner,
                    now_ms,
                    MAX_LOOP_PINNED_EXPIRED_SKIPS,
                );
                deferred.extend(expired);

                if forced {
                    if self.force_spill_needed.swap(false, Ordering::AcqRel) {
                        forced_spilled = 0;
                    }
                    let pages_in_use = inner.owned_page_count();
                    let drained_enough_pages = if quota_pages <= 1 {
                        forced_spilled > 0 && pages_in_use < quota_pages
                    } else {
                        pages_in_use <= low_pages
                    };
                    if drained_enough_pages {
                        forced = false;
                    }
                } else if self.force_spill_needed.swap(false, Ordering::AcqRel) {
                    forced = true;
                    forced_spilled = 0;
                }

                if self.is_at_or_below_low_watermark_locked(&inner) && !forced {
                    break;
                }
                match self.select_warm_victim_locked(
                    &mut inner,
                    now_ms,
                    !forced,
                    &mut deferred,
                    &mut expired_dropped,
                ) {
                    Some(v) => v,
                    None => {
                        drop(inner);
                        drop(deferred);
                        break;
                    }
                }
            };
            drop(deferred);

            let res = {
                let _inflight_guard = InFlightSpillGuard::enter(self);
                self.execute_victim_spill(target, victim, from_bg_worker)
                    .await
            };
            if res? {
                spilled += 1;
                if forced {
                    forced_spilled += 1;
                }
            }
        }
        Ok(spilled)
    }

    /// Waits up to `timeout` for DRAM usage to settle at or below `low_watermark_pct` and for any
    /// in-flight background NVMe spills and deferred deletes to complete. Useful for deterministic tests.
    pub async fn wait_bg_spills_idle(&self, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let settled = {
                let mut inner = self.inner.lock();
                inner.prune_detached_pins();
                let no_active_drain = self.bg_drain_active.load(Ordering::Acquire) == 0
                    && self.bg_spills_in_flight.load(Ordering::Acquire) == 0;
                let below_high = !self.is_above_high_watermark_locked(&inner)
                    && !self.force_spill_needed.load(Ordering::Acquire);
                let deletes_drained =
                    !self.has_bg_worker() || inner.pending_nvme_deletes.is_empty();
                let any_unpinned = inner
                    .entries
                    .values()
                    .any(|e| !e.spilling && !e.is_pinned());
                no_active_drain && deletes_drained && (below_high || !any_unpinned)
            };
            if settled {
                return true;
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return false;
            }
            let remaining = (deadline - now).min(Duration::from_millis(5));
            let _ = tokio::time::timeout(remaining, self.idle_notify.notified()).await;
        }
    }

    /// Inserts `data` for `key` without an explicit per-request TTL (uses `config.default_ttl_ms`
    /// if configured).
    pub async fn put_or_spill<K: KvEngine>(
        &self,
        target: &StorageTarget<K>,
        key: ChunkKvKey,
        data: &[u8],
    ) -> Result<Tier0PutOutcome> {
        self.put_or_spill_with_ttl(target, key, data, None).await
    }

    /// Inserts `data` (`1 B..=64 MiB`) for `key` with optional `ttl_ms` (clamped to
    /// `config.max_ttl_ms`) into RDMA-registered Tier-0 DRAM Ring.
    ///
    /// - Below `high_watermark_pct` (`80%`): completes purely in DRAM with **zero SSD writes**.
    /// - Crossing `high_watermark_pct` with an active background spill worker: completes
    ///   immediately in DRAM and wakes the background worker asynchronously (**zero foreground
    ///   NVMe stall**).
    /// - If DRAM is `100%` exhausted or `data.len() > max_block_bytes` or all entries hold active
    ///   `DMA Read Lease`s: cleanly bypasses to NVMe ephemeral spill (with `expires_at_ms`).
    pub async fn put_or_spill_with_ttl<K: KvEngine>(
        &self,
        target: &StorageTarget<K>,
        key: ChunkKvKey,
        data: &[u8],
        ttl_ms: Option<u64>,
    ) -> Result<Tier0PutOutcome> {
        if data.is_empty() {
            return Err(ZulufsError::InvalidArgument(
                "ChunkKvPut payload cannot be empty".to_owned(),
            ));
        }
        if data.len() > CHUNK_SIZE_BYTES {
            return Err(ZulufsError::InvalidArgument(format!(
                "ChunkKvPut payload {} B exceeds CHUNK_SIZE_BYTES ({CHUNK_SIZE_BYTES})",
                data.len()
            )));
        }
        if ttl_ms == Some(0) {
            return Err(ZulufsError::InvalidArgument(
                "ChunkKvPut ttl_ms must be > 0".to_owned(),
            ));
        }

        let effective_ttl_ms = ttl_ms
            .or(self.config.default_ttl_ms)
            .map(|ms| ms.min(self.config.max_ttl_ms));
        let digest = ephemeral_block_xxh3_64(data);
        let needed_reserved = aligned_reserved_bytes(data.len())?;

        // Blocks exceeding `max_block_bytes` or total ring capacity bypass straight to NVMe spill.
        if data.len() > self.config.max_block_bytes || needed_reserved > self.config.capacity_bytes
        {
            let spill_seq = {
                let mut inner = self.inner.lock();
                let detached = Self::invalidate_key_locked(&mut inner, &key);
                let seq = inner.next_token();
                inner.in_flight_spills.insert(key, seq);
                drop(inner);
                drop(detached);
                seq
            };
            return self
                .bypass_to_nvme_spill(target, key, data, digest, effective_ttl_ms, spill_seq)
                .await;
        }

        // Allocate RDMA-registered Super-Region segments OUTSIDE the ring mutex so `memcpy`
        // never contends with concurrent readers/writers.
        let mut alloc_res = self.alloc_segments(data);
        if matches!(alloc_res, Err(ZulufsError::BufferPoolExhausted { .. })) {
            let expired = self.purge_expired_in_place();
            drop(expired);
            alloc_res = self.alloc_segments(data);
        }

        // If overwriting an existing unpinned DRAM entry exhausted the pool (e.g., overwriting a
        // large block filling a tight ring), perform an atomic swap under `alloc_gate.write()` +
        // `inner.lock()` so concurrent readers never observe a transient `Miss`, other writers
        // cannot steal the freed pages, and cancellation/failure never drops the old entry.
        if matches!(alloc_res, Err(ZulufsError::BufferPoolExhausted { .. })) {
            match self.try_atomic_replace_existing(
                key,
                data,
                digest,
                needed_reserved,
                effective_ttl_ms,
            )? {
                AtomicReplaceOutcome::Installed {
                    had_spill,
                    trigger_bg,
                } => {
                    if trigger_bg || (had_spill && self.has_bg_worker()) {
                        self.spill_notify.notify_one();
                    }
                    if had_spill && !self.has_bg_worker() {
                        self.sync_delete_stale_spill(target, key).await;
                    }
                    return Ok(Tier0PutOutcome {
                        stored_in_dram: true,
                        byte_len: data.len() as u32,
                        xxh3_64_digest: digest,
                        effective_ttl_ms,
                    });
                }
                AtomicReplaceOutcome::Allocated(pair) => {
                    alloc_res = Ok(pair);
                }
                AtomicReplaceOutcome::NotReplaced => {}
            }
        }

        // If still exhausted and no background worker is attached, synchronously spill unpinned
        // victims to reclaim `AlignedBufferPool` pages before retrying.
        if matches!(alloc_res, Err(ZulufsError::BufferPoolExhausted { .. }))
            && !self.has_bg_worker()
        {
            loop {
                let mut deferred = Vec::new();
                let mut expired_dropped = 0usize;
                let victim = {
                    let mut inner = self.inner.lock();
                    inner.prune_detached_pins();
                    self.select_warm_victim_locked(
                        &mut inner,
                        monotonic_now_ms(),
                        false,
                        &mut deferred,
                        &mut expired_dropped,
                    )
                };
                let had_expired_drops = expired_dropped > 0;
                drop(deferred);
                let Some(v) = victim else {
                    if had_expired_drops {
                        alloc_res = self.alloc_segments(data);
                    }
                    break;
                };
                let _ = self.execute_victim_spill(target, v, false).await?;
                alloc_res = self.alloc_segments(data);
                if alloc_res.is_ok() {
                    break;
                }
            }
        }

        let mut alloc_opt = Some(match alloc_res {
            Ok(alloc) => alloc,
            Err(ZulufsError::BufferPoolExhausted { .. }) => {
                // Pool or ring page budget physically full (e.g., all pages held by active DMA
                // leases or burst ahead of background drain): wake bg worker and seamlessly bypass
                // this write to NVMe.
                self.force_spill_needed.store(true, Ordering::Release);
                self.spill_notify.notify_one();
                let spill_seq = {
                    let mut inner = self.inner.lock();
                    let detached = Self::invalidate_key_locked(&mut inner, &key);
                    let seq = inner.next_token();
                    inner.in_flight_spills.insert(key, seq);
                    drop(inner);
                    drop(detached);
                    seq
                };
                return self
                    .bypass_to_nvme_spill(target, key, data, digest, effective_ttl_ms, spill_seq)
                    .await;
            }
            Err(e) => return Err(e),
        });
        let reserved_bytes = alloc_opt.as_ref().expect("alloc present").reserved_bytes;

        // Install into DRAM under lock. If `max_entries` or `capacity_bytes` would be exceeded,
        // purge expired entries first, then either synchronously spill (sync mode) or bypass
        // without blocking foreground latency (bg-worker mode).
        loop {
            let mut deferred_drops: Vec<Arc<Vec<FixedBufSlice>>> = Vec::new();
            let decision = {
                let mut inner = self.inner.lock();
                inner.prune_detached_pins();
                // Cancel any older in-flight NVMe spill for `key`.
                inner.in_flight_spills.remove(&key);

                // If `key` already exists in DRAM, remove/detach it first before capacity check!
                if let Some(opt_segs) = inner.remove_dram_entry(&key) {
                    if let Some(old_segs) = opt_segs {
                        deferred_drops.push(old_segs);
                    }
                    inner.maybe_compact_eviction_queue();
                }

                let now_ms = monotonic_now_ms();
                // Purge any expired unpinned entries in place before checking capacity.
                if !self.fits_new_entry_locked(&inner, reserved_bytes) {
                    let dropped = self.collect_expired_unpinned_locked(&mut inner, now_ms);
                    deferred_drops.extend(dropped);
                }

                if self.fits_new_entry_locked(&inner, reserved_bytes) {
                    let (segments, reserved_bytes) = alloc_opt
                        .take()
                        .expect("alloc present")
                        .into_installed_locked();
                    let had_spill = inner.remove_spill_entry(&key).is_some();
                    if had_spill && self.has_bg_worker() {
                        inner.enqueue_nvme_delete(key, PendingNvmeDelete::IfNoLiveSpill);
                    }
                    // Anchor `expires_at_ms` strictly at publication time (`publish_now_ms`)
                    // after lock contention and cleanup so retries or lock waits cannot install
                    // already-expired ("born-dead") entries.
                    let publish_now_ms = monotonic_now_ms();
                    let expires_at_ms =
                        effective_ttl_ms.map_or(0, |ms| publish_now_ms.saturating_add(ms));
                    let entry_id = inner.next_entry_id();
                    let entry_epoch = inner.next_token();
                    inner.used_reserved_bytes =
                        inner.used_reserved_bytes.saturating_add(reserved_bytes);
                    inner.entries.insert(
                        key,
                        DramEntry {
                            entry_id,
                            entry_epoch,
                            segments,
                            logical_len: data.len(),
                            reserved_bytes,
                            xxh3_64_digest: digest,
                            active_dma_pins: Arc::new(AtomicU32::new(0)),
                            expires_at_ms,
                            referenced: false,
                            spilling: false,
                        },
                    );
                    inner.record_dram_ttl(key, entry_id, expires_at_ms);
                    inner.eviction_queue.push_back((key, entry_id));
                    let trigger_bg = self.is_above_high_watermark_locked(&inner);
                    InstallDecision::Installed {
                        had_spill,
                        trigger_bg,
                    }
                } else if self.has_bg_worker() {
                    // DRAM at 100% hard ceiling while bg worker is running: wake bg worker and
                    // bypass this overflow write to NVMe without stalling on victim eviction.
                    inner.remove_spill_entry(&key);
                    let spill_seq = inner.next_token();
                    inner.in_flight_spills.insert(key, spill_seq);
                    InstallDecision::Bypass { spill_seq }
                } else if let Some(victim) = {
                    let mut expired_dropped = 0usize;
                    self.select_warm_victim_locked(
                        &mut inner,
                        now_ms,
                        false,
                        &mut deferred_drops,
                        &mut expired_dropped,
                    )
                } {
                    InstallDecision::SyncSpillVictim(victim)
                } else {
                    // All live/detached entries are currently DMA-pinned -> bypass cleanly to NVMe!
                    inner.remove_spill_entry(&key);
                    let spill_seq = inner.next_token();
                    inner.in_flight_spills.insert(key, spill_seq);
                    InstallDecision::Bypass { spill_seq }
                }
            };

            drop(deferred_drops);

            match decision {
                InstallDecision::Installed {
                    had_spill,
                    trigger_bg,
                } => {
                    if trigger_bg || (had_spill && self.has_bg_worker()) {
                        self.spill_notify.notify_one();
                    }
                    if had_spill && !self.has_bg_worker() {
                        self.sync_delete_stale_spill(target, key).await;
                    }
                    return Ok(Tier0PutOutcome {
                        stored_in_dram: true,
                        byte_len: data.len() as u32,
                        xxh3_64_digest: digest,
                        effective_ttl_ms,
                    });
                }
                InstallDecision::SyncSpillVictim(victim) => {
                    let _ = self.execute_victim_spill(target, victim, false).await?;
                    // Loop and re-attempt installation now that space has been freed.
                }
                InstallDecision::Bypass { spill_seq } => {
                    // Release pre-allocated DRAM segments and page refcounts before bypassing to NVMe.
                    drop(alloc_opt);
                    self.force_spill_needed.store(true, Ordering::Release);
                    self.spill_notify.notify_one();
                    return self
                        .bypass_to_nvme_spill(
                            target,
                            key,
                            data,
                            digest,
                            effective_ttl_ms,
                            spill_seq,
                        )
                        .await;
                }
            }
        }
    }

    /// Reads `key`:
    /// 1. Fast path: checks DRAM entry; if expired (`now > expires_at`), lazily drops it in place
    ///    and returns `Tier0GetOutcome::Miss`; otherwise pins it with an RAII [`DramDmaReadLease`]
    ///    (`0` copies, pointing directly into RDMA-registered Super-Region memory).
    /// 2. Spill path: checks `spill_index` TTL; if expired, returns `Miss` with zero NVMe reads;
    ///    otherwise reads from `StorageTarget::read_ephemeral` with `xxh3_64` anti-`NaN` check.
    pub async fn get_pinned_or_spill<K: KvEngine>(
        &self,
        target: &StorageTarget<K>,
        key: ChunkKvKey,
    ) -> Result<Tier0GetOutcome> {
        let Some(seen_spill_seq) = (match self.lookup_dram_or_spill_seq(target, key).await {
            Ok(pinned) => return Ok(Tier0GetOutcome::DramHit(pinned)),
            Err(spill_seq) => spill_seq,
        }) else {
            return Ok(Tier0GetOutcome::Miss);
        };

        match target
            .read_ephemeral(EphemeralReadReq {
                key: EphemeralKey::ChunkKv(key),
                caller: EphemeralCaller::ChunkKv,
            })
            .await?
        {
            EphemeralReadOutcome::Hit {
                data,
                xxh3_64_digest,
                expires_at_ms,
            } => {
                self.spill_hits.fetch_add(1, Ordering::Relaxed);
                Ok(Tier0GetOutcome::SpillHit {
                    data,
                    xxh3_64_digest,
                    expires_at_ms,
                })
            }
            EphemeralReadOutcome::CacheMiss => {
                let mut inner = self.inner.lock();
                if inner
                    .spill_index
                    .get(&key)
                    .is_some_and(|e| e.spill_seq == seen_spill_seq)
                {
                    inner.remove_spill_entry(&key);
                }
                Ok(Tier0GetOutcome::Miss)
            }
        }
    }

    /// Zero-copy RMA-oriented read returning:
    /// 1. `DramHit(PinnedDramRead)` with `Client-Facing PD` `lkey` per Super-Region when present;
    /// 2. `SpillHitPinned` (`< 2 MiB` `Fifo4K` NVMe read kept directly in `AlignedBufferPool`);
    /// 3. `SpillHitBytes` (`> 2 MiB` `Slot2M64M` NVMe spill read);
    /// 4. `Miss` (absent, TTL-expired, or digest mismatch).
    pub async fn get_pinned_or_spill_rma<K: KvEngine>(
        &self,
        target: &StorageTarget<K>,
        key: ChunkKvKey,
    ) -> Result<Tier0RmaGetOutcome> {
        let Some(seen_spill_seq) = (match self.lookup_dram_or_spill_seq(target, key).await {
            Ok(pinned) => return Ok(Tier0RmaGetOutcome::DramHit(pinned)),
            Err(spill_seq) => spill_seq,
        }) else {
            return Ok(Tier0RmaGetOutcome::Miss);
        };

        match target
            .read_ephemeral_pinned(EphemeralReadReq {
                key: EphemeralKey::ChunkKv(key),
                caller: EphemeralCaller::ChunkKv,
            })
            .await?
        {
            PinnedEphemeralReadOutcome::HitPinned {
                buf,
                xxh3_64_digest,
                expires_at_ms,
            } => {
                self.spill_hits.fetch_add(1, Ordering::Relaxed);
                Ok(Tier0RmaGetOutcome::SpillHitPinned {
                    buf,
                    xxh3_64_digest,
                    expires_at_ms,
                })
            }
            PinnedEphemeralReadOutcome::HitBytes {
                data,
                xxh3_64_digest,
                expires_at_ms,
            } => {
                self.spill_hits.fetch_add(1, Ordering::Relaxed);
                Ok(Tier0RmaGetOutcome::SpillHitBytes {
                    data,
                    xxh3_64_digest,
                    expires_at_ms,
                })
            }
            PinnedEphemeralReadOutcome::CacheMiss => {
                let mut inner = self.inner.lock();
                if inner
                    .spill_index
                    .get(&key)
                    .is_some_and(|e| e.spill_seq == seen_spill_seq)
                {
                    inner.remove_spill_entry(&key);
                }
                Ok(Tier0RmaGetOutcome::Miss)
            }
        }
    }

    async fn lookup_dram_or_spill_seq<K: KvEngine>(
        &self,
        target: &StorageTarget<K>,
        key: ChunkKvKey,
    ) -> std::result::Result<PinnedDramRead, Option<u64>> {
        let now_ms = monotonic_now_ms();
        let mut dropped_expired_segments: Option<Arc<Vec<FixedBufSlice>>> = None;
        let mut sync_delete_expired_spill = false;
        let mut notify_bg_delete = false;

        let check_spill_seq = {
            let mut inner = self.inner.lock();
            if let Some(entry) = inner.entries.get_mut(&key) {
                if entry.is_expired_at(now_ms) {
                    // Cancel any in-flight NVMe spill for this expired entry so it cannot orphan
                    // `Slot2M64M` units or resurrect expired bytes into `spill_index`.
                    inner.in_flight_spills.remove(&key);
                    dropped_expired_segments = inner.remove_dram_entry(&key).flatten();
                    inner.maybe_compact_eviction_queue();
                    self.ttl_dram_drops.fetch_add(1, Ordering::Relaxed);
                    self.dram_misses.fetch_add(1, Ordering::Relaxed);
                    None
                } else {
                    entry.referenced = true;
                    let lease = DramDmaReadLease::acquire(
                        entry.entry_id,
                        entry.entry_epoch,
                        Arc::clone(&entry.active_dma_pins),
                    );
                    let pinned = PinnedDramRead::new(
                        lease,
                        Arc::clone(&entry.segments),
                        Arc::clone(&self.super_region_regions),
                        entry.logical_len,
                        entry.xxh3_64_digest,
                    );
                    self.dram_hits.fetch_add(1, Ordering::Relaxed);
                    return Ok(pinned);
                }
            } else {
                self.dram_misses.fetch_add(1, Ordering::Relaxed);
                match inner.spill_index.get(&key).copied() {
                    Some(entry) if is_ephemeral_expired(entry.expires_at_ms, now_ms) => {
                        inner.remove_spill_entry(&key);
                        self.ttl_spill_drops.fetch_add(1, Ordering::Relaxed);
                        if self.has_bg_worker() {
                            inner.enqueue_nvme_delete(key, PendingNvmeDelete::IfExpired { now_ms });
                            notify_bg_delete = true;
                        } else {
                            sync_delete_expired_spill = true;
                        }
                        None
                    }
                    Some(entry) => Some(entry.spill_seq),
                    None => None,
                }
            }
        };

        drop(dropped_expired_segments);
        if notify_bg_delete {
            self.spill_notify.notify_one();
        }
        if sync_delete_expired_spill {
            let _nvme_guard = self.nvme_key_lock(&key).await;
            let _ = target
                .delete_ephemeral_if_expired(EphemeralKey::ChunkKv(key), now_ms)
                .await;
        }
        Err(check_spill_seq)
    }

    /// Deletes `key` from DRAM (detaching anonymously if DMA-pinned) and NVMe ephemeral spill.
    pub async fn delete<K: KvEngine>(
        &self,
        target: &StorageTarget<K>,
        key: ChunkKvKey,
    ) -> Result<bool> {
        let (existed_local, dropped_segments) = {
            let mut inner = self.inner.lock();
            inner.in_flight_spills.remove(&key);
            inner.pending_nvme_deletes.remove(&key);
            let (in_dram, segs) = if let Some(opt_segs) = inner.remove_dram_entry(&key) {
                inner.maybe_compact_eviction_queue();
                (true, opt_segs)
            } else {
                (false, None)
            };
            let in_spill = inner.remove_spill_entry(&key).is_some();
            (in_dram || in_spill, segs)
        };
        drop(dropped_segments);
        let _nvme_guard = self.nvme_key_lock(&key).await;
        let still_no_live_spill = {
            let inner = self.inner.lock();
            !inner.spill_index.contains_key(&key) && !inner.in_flight_spills.contains_key(&key)
        };
        let existed_nvme = if still_no_live_spill {
            target.delete_ephemeral(EphemeralKey::ChunkKv(key)).await?
        } else {
            false
        };
        Ok(existed_local || existed_nvme)
    }

    /// Returns the number of distinct physical `2 MiB` base pages currently owned by this
    /// [`Tier0DramRing`] across live entries and detached DMA-pinned leases (`R2 P1-2`).
    pub fn owned_base_pages(&self) -> usize {
        let mut inner = self.inner.lock();
        inner.prune_detached_pins();
        inner.owned_page_count()
    }

    /// Returns a live telemetry snapshot of DRAM ring hits, spills, TTL drops, bypasses, and pins.
    pub fn stats(&self) -> Tier0DramRingStats {
        let mut inner = self.inner.lock();
        inner.prune_detached_pins();
        let live_pinned = inner.entries.values().filter(|e| e.is_pinned()).count();
        let detached_dma_pinned = inner
            .detached_pins
            .iter()
            .filter(|d| d.active_dma_pins.load(Ordering::Acquire) > 0)
            .count();
        let active_pinned_slots = live_pinned + detached_dma_pinned;
        Tier0DramRingStats {
            dram_hits: self.dram_hits.load(Ordering::Relaxed),
            dram_misses: self.dram_misses.load(Ordering::Relaxed),
            spill_hits: self.spill_hits.load(Ordering::Relaxed),
            spill_evictions: self.spill_evictions.load(Ordering::Relaxed),
            bg_spill_evictions: self.bg_spill_evictions.load(Ordering::Relaxed),
            dram_bypasses: self.dram_bypasses.load(Ordering::Relaxed),
            anti_aba_aborts: self.anti_aba_aborts.load(Ordering::Relaxed),
            ttl_dram_drops: self.ttl_dram_drops.load(Ordering::Relaxed),
            ttl_spill_drops: self.ttl_spill_drops.load(Ordering::Relaxed),
            active_pinned_slots,
            live_dram_entries: inner.entries.len(),
            live_spill_entries: inner.spill_index.len(),
            used_dram_bytes: inner.effective_used_bytes(),
            capacity_bytes: self.config.capacity_bytes,
        }
    }

    // ------------------------------------------------------------------------
    // Internal helpers
    // ------------------------------------------------------------------------

    async fn nvme_key_lock(&self, key: &ChunkKvKey) -> tokio::sync::MutexGuard<'_, ()> {
        self.nvme_key_locks[nvme_key_stripe(key)].lock().await
    }

    async fn sync_delete_stale_spill<K: KvEngine>(
        &self,
        target: &StorageTarget<K>,
        key: ChunkKvKey,
    ) {
        let _nvme_guard = self.nvme_key_lock(&key).await;
        let still_no_live_spill = {
            let inner = self.inner.lock();
            !inner.spill_index.contains_key(&key) && !inner.in_flight_spills.contains_key(&key)
        };
        if still_no_live_spill {
            let _ = target.delete_ephemeral(EphemeralKey::ChunkKv(key)).await;
        }
    }

    fn alloc_writable_segments(&self, len: usize) -> Result<WritableSegments<'_>> {
        let seg_count = len.div_ceil(SUBBLOCK_SIZE_BYTES);
        let mut batch = WritableSegments {
            inner: &self.inner,
            wbufs: Vec::with_capacity(seg_count),
            reserved_bytes: 0,
            page_keys: Vec::with_capacity(seg_count),
        };
        let ring_budget = self.ring_page_budget();
        let mut off = 0usize;
        while off < len {
            let chunk_len = (len - off).min(SUBBLOCK_SIZE_BYTES);
            let class = BufClass::for_len(chunk_len)?;

            // Sub-page fast path (`16K / 64K / 256K`): pack into `Tier0DramRing`'s own existing
            // partial slabs across all cores WITHOUT reserving a new `2 MiB` base page or touching
            // external `ClientHop1` slabs (`R2 P1-2`).
            let mut permit = {
                let mut inner = self.inner.lock();
                inner.prune_detached_pins();
                if class != BufClass::Size2M
                    && let Some(wbuf) = self.pool.try_alloc_from_existing_slabs(
                        self.hop_channel,
                        class,
                        |sr, pg| inner.is_live_owned_page((sr, pg)),
                    )
                {
                    let pk = base_page_key_for_mut(&wbuf);
                    inner.inc_page_ref(pk);
                    batch.reserved_bytes = batch.reserved_bytes.saturating_add(wbuf.capacity());
                    batch.page_keys.push(pk);
                    batch.wbufs.push((wbuf, chunk_len));
                    off += chunk_len;
                    continue;
                }
                if inner
                    .owned_page_count()
                    .saturating_add(inner.reserved_new_pages)
                    >= ring_budget
                {
                    return Err(ZulufsError::BufferPoolExhausted {
                        channel: self.hop_channel.as_str(),
                    });
                }
                inner.reserved_new_pages = inner.reserved_new_pages.saturating_add(1);
                PendingNewPagePermit {
                    inner: &self.inner,
                    active: true,
                }
            };

            let wbuf = self.pool.alloc(self.hop_channel, class)?;
            let pk = base_page_key_for_mut(&wbuf);
            {
                let mut inner = self.inner.lock();
                permit.disarm_locked(&mut inner);
                inner.inc_page_ref(pk);
            }
            batch.reserved_bytes = batch.reserved_bytes.saturating_add(wbuf.capacity());
            batch.page_keys.push(pk);
            batch.wbufs.push((wbuf, chunk_len));
            off += chunk_len;
        }
        Ok(batch)
    }

    fn alloc_segments(&self, data: &[u8]) -> Result<AllocatedSegments<'_>> {
        let wbatch = {
            let _rg = self.alloc_gate.read();
            self.alloc_writable_segments(data.len())?
        };
        wbatch.freeze_with_data(data)
    }

    fn try_atomic_replace_existing(
        &self,
        key: ChunkKvKey,
        data: &[u8],
        digest: u64,
        needed_reserved: usize,
        effective_ttl_ms: Option<u64>,
    ) -> Result<AtomicReplaceOutcome<'_>> {
        let _wg = self.alloc_gate.write();

        // Retry allocation first in case another task just released pages.
        if let Ok(wbatch) = self.alloc_writable_segments(data.len()) {
            drop(_wg);
            let alloc = wbatch.freeze_with_data(data)?;
            return Ok(AtomicReplaceOutcome::Allocated(alloc));
        }

        let mut needed_segs: Vec<(BufClass, usize)> =
            Vec::with_capacity(data.len().div_ceil(SUBBLOCK_SIZE_BYTES));
        let mut off = 0usize;
        while off < data.len() {
            let chunk_len = (data.len() - off).min(SUBBLOCK_SIZE_BYTES);
            needed_segs.push((BufClass::for_len(chunk_len)?, chunk_len));
            off += chunk_len;
        }

        let outcome = {
            let mut inner = self.inner.lock();
            inner.prune_detached_pins();

            let Some(old_ref) = inner.entries.get(&key) else {
                return Ok(AtomicReplaceOutcome::NotReplaced);
            };
            let basic_ok = !old_ref.is_pinned()
                && !old_ref.spilling
                && Arc::strong_count(&old_ref.segments) == 1
                && old_ref.segments.iter().all(|s| s.dma_pins() == 1)
                && inner
                    .effective_used_bytes()
                    .saturating_sub(old_ref.reserved_bytes)
                    .saturating_add(needed_reserved)
                    <= self.config.capacity_bytes
                && self
                    .config
                    .max_entries
                    .is_none_or(|m| inner.effective_used_entries().saturating_sub(1) < m);
            if !basic_ok {
                return Ok(AtomicReplaceOutcome::NotReplaced);
            }

            // Match `needed_segs` against `old_ref.segments` by exact `BufClass` so matching
            // segments can be reclaimed directly in-memory via `FixedBufSlice::try_into_mut`
            // without returning pages to the pool or allocating a `64 MiB` backup buffer (`R2 P2-2`).
            let mut matched_old = vec![false; old_ref.segments.len()];
            let mut missing_classes = 0usize;
            for &(need_cls, _) in &needed_segs {
                if let Some(pos) = old_ref
                    .segments
                    .iter()
                    .enumerate()
                    .position(|(i, s)| !matched_old[i] && s.buf_class() == need_cls)
                {
                    matched_old[pos] = true;
                } else {
                    missing_classes += 1;
                }
            }

            if missing_classes > 0 {
                // On a shared pool, bail out immediately rather than returning `old`'s pages to
                // the shared pool where external callers could steal them and break rollback.
                if self.is_shared_pool {
                    return Ok(AtomicReplaceOutcome::NotReplaced);
                }
                // On a dedicated pool (exclusively guarded by `_wg = alloc_gate.write()`), verify
                // that unmatched surplus segments exclusively own >= `missing_classes` whole
                // `2 MiB` base pages in BOTH `page_refcounts` AND `AlignedBufferPool::live_slots`
                // before mutating `old`, guaranteeing instant deterministic page retirement.
                let mut surplus_page_counts: HashMap<BasePageKey, (usize, u32)> = HashMap::new();
                for (i, seg) in old_ref.segments.iter().enumerate() {
                    if !matched_old[i] {
                        let entry = surplus_page_counts
                            .entry(base_page_key_for_slice(seg))
                            .or_insert((0, seg.base_page_live_slots()));
                        entry.0 += 1;
                    }
                }
                let exclusive_surplus_pages = surplus_page_counts
                    .iter()
                    .filter(|&(pk, &(cnt, live_slots))| {
                        inner.page_refcounts.get(pk).copied() == Some(cnt)
                            && live_slots as usize == cnt
                    })
                    .count();
                if exclusive_surplus_pages < missing_classes {
                    return Ok(AtomicReplaceOutcome::NotReplaced);
                }
            }

            let old = inner.entries.remove(&key).expect("just verified");
            if old.expires_at_ms != 0 {
                inner.live_dram_ttl_entries = inner.live_dram_ttl_entries.saturating_sub(1);
            }
            inner.used_reserved_bytes =
                inner.used_reserved_bytes.saturating_sub(old.reserved_bytes);
            let old_segs = Arc::try_unwrap(old.segments)
                .expect("Arc::strong_count == 1 verified under inner.lock()");

            let mut reusable_muts: Vec<FixedBufMut> = Vec::new();
            for (i, seg) in old_segs.into_iter().enumerate() {
                if matched_old[i] {
                    let wbuf = seg
                        .try_into_mut()
                        .expect("dma_pins == 1 verified under inner.lock()");
                    reusable_muts.push(wbuf);
                } else {
                    // Drop the segment strictly before decrementing `page_refcounts` so
                    // lock-free observers never see a transient page-count undercount.
                    let pk = base_page_key_for_slice(&seg);
                    drop(seg);
                    inner.dec_page_ref(pk);
                }
            }

            let mut new_segs: Vec<FixedBufSlice> = Vec::with_capacity(needed_segs.len());
            let mut new_reserved_bytes = 0usize;
            let mut data_off = 0usize;
            for &(need_cls, chunk_len) in &needed_segs {
                let mut wbuf = if let Some(pos) =
                    reusable_muts.iter().position(|b| b.buf_class() == need_cls)
                {
                    reusable_muts.swap_remove(pos)
                } else {
                    match self.pool.alloc(self.hop_channel, need_cls) {
                        Ok(freshly) => {
                            inner.inc_page_ref(base_page_key_for_mut(&freshly));
                            freshly
                        }
                        Err(err) => {
                            for rem in reusable_muts.drain(..) {
                                let pk = base_page_key_for_mut(&rem);
                                drop(rem);
                                inner.dec_page_ref(pk);
                            }
                            for done in new_segs.drain(..) {
                                let pk = base_page_key_for_slice(&done);
                                drop(done);
                                inner.dec_page_ref(pk);
                            }
                            inner.maybe_compact_eviction_queue();
                            return Err(err);
                        }
                    }
                };
                wbuf[..chunk_len].copy_from_slice(&data[data_off..data_off + chunk_len]);
                new_reserved_bytes = new_reserved_bytes.saturating_add(wbuf.capacity());
                new_segs.push(wbuf.freeze_len(chunk_len)?);
                data_off += chunk_len;
            }

            let now_ms = monotonic_now_ms();
            let expires_at_ms = effective_ttl_ms.map_or(0, |ms| now_ms.saturating_add(ms));
            inner.in_flight_spills.remove(&key);
            let had_spill = inner.remove_spill_entry(&key).is_some();
            if had_spill && self.has_bg_worker() {
                inner.enqueue_nvme_delete(key, PendingNvmeDelete::IfNoLiveSpill);
            }
            let entry_id = inner.next_entry_id();
            let entry_epoch = inner.next_token();
            inner.used_reserved_bytes =
                inner.used_reserved_bytes.saturating_add(new_reserved_bytes);
            inner.entries.insert(
                key,
                DramEntry {
                    entry_id,
                    entry_epoch,
                    segments: Arc::new(new_segs),
                    logical_len: data.len(),
                    reserved_bytes: new_reserved_bytes,
                    xxh3_64_digest: digest,
                    active_dma_pins: Arc::new(AtomicU32::new(0)),
                    expires_at_ms,
                    referenced: false,
                    spilling: false,
                },
            );
            inner.record_dram_ttl(key, entry_id, expires_at_ms);
            inner.eviction_queue.push_back((key, entry_id));
            inner.maybe_compact_eviction_queue();
            let trigger_bg = self.is_above_high_watermark_locked(&inner);
            AtomicReplaceOutcome::Installed {
                had_spill,
                trigger_bg,
            }
        };
        Ok(outcome)
    }

    fn fits_new_entry_locked(&self, inner: &RingInner, reserved_bytes: usize) -> bool {
        let bytes_ok = inner.effective_used_bytes().saturating_add(reserved_bytes)
            <= self.config.capacity_bytes;
        let entries_ok = self
            .config
            .max_entries
            .is_none_or(|m| inner.effective_used_entries() < m);
        bytes_ok && entries_ok
    }

    #[inline]
    fn ring_page_budget(&self) -> usize {
        (self.config.capacity_bytes / BASE_PAGE_BYTES).max(1)
    }

    #[inline]
    fn low_watermark_pages(&self) -> usize {
        let cap_pages = self.ring_page_budget();
        cap_pages
            .saturating_mul(usize::from(self.config.low_watermark_pct))
            .div_euclid(100)
            .max(1)
    }

    fn is_above_high_watermark_locked(&self, inner: &RingInner) -> bool {
        let bytes_high = inner.effective_used_bytes().saturating_mul(100)
            >= self
                .config
                .capacity_bytes
                .saturating_mul(usize::from(self.config.high_watermark_pct));
        let entries_high = self.config.max_entries.is_some_and(|m| {
            inner.effective_used_entries().saturating_mul(100)
                >= m.saturating_mul(usize::from(self.config.high_watermark_pct))
        });
        let cap_pages = self.ring_page_budget();
        let pages_in_use = inner.owned_page_count();
        let pages_high = pages_in_use > self.low_watermark_pages()
            && pages_in_use.saturating_mul(100)
                >= cap_pages.saturating_mul(usize::from(self.config.high_watermark_pct));
        bytes_high || entries_high || pages_high
    }

    fn is_at_or_below_low_watermark_locked(&self, inner: &RingInner) -> bool {
        let bytes_low = inner.effective_used_bytes().saturating_mul(100)
            <= self
                .config
                .capacity_bytes
                .saturating_mul(usize::from(self.config.low_watermark_pct));
        let entries_low = self.config.max_entries.is_none_or(|m| {
            inner.effective_used_entries().saturating_mul(100)
                <= m.saturating_mul(usize::from(self.config.low_watermark_pct))
        });
        let pages_in_use = inner.owned_page_count();
        let pages_low = pages_in_use <= self.low_watermark_pages();
        bytes_low && entries_low && pages_low
    }

    /// Sweeps expired entries out of `spill_index` via `spill_ttl_heap` (`O(1)` when none are
    /// expired or no entries carry a TTL) and queues safe NVMe deletion so `spill_index` never
    /// leaks RAM under continuous TTL expiry.
    fn sweep_expired_spills(&self) {
        let now_ms = monotonic_now_ms();
        let mut inner = self.inner.lock();
        let mut expired_count = 0u64;
        while let Some(&Reverse((expires_at_ms, spill_seq, key))) = inner.spill_ttl_heap.peek() {
            if !is_ephemeral_expired(expires_at_ms, now_ms) {
                break;
            }
            inner.spill_ttl_heap.pop();
            if inner
                .spill_index
                .get(&key)
                .is_some_and(|e| e.spill_seq == spill_seq && e.expires_at_ms != 0)
            {
                inner.spill_index.remove(&key);
                inner.live_spill_ttl_entries = inner.live_spill_ttl_entries.saturating_sub(1);
                inner.enqueue_nvme_delete(key, PendingNvmeDelete::IfExpired { now_ms });
                expired_count += 1;
            }
        }
        if expired_count > 0 {
            inner.maybe_compact_spill_ttl_heap();
            self.ttl_spill_drops
                .fetch_add(expired_count, Ordering::Relaxed);
        }
    }

    /// Drains deferred NVMe deletes safely under `nvme_key_lock`, verifying each key still has no
    /// live or in-flight spill before deleting from `StorageTarget`.
    async fn drain_pending_nvme_deletes<K: KvEngine>(&self, target: &StorageTarget<K>) {
        let batch: Vec<(ChunkKvKey, PendingNvmeDelete)> = {
            let mut inner = self.inner.lock();
            if inner.pending_nvme_deletes.is_empty() {
                return;
            }
            inner.pending_nvme_deletes.drain().collect()
        };
        for (key, kind) in batch {
            let _nvme_guard = self.nvme_key_lock(&key).await;
            let safe_to_delete = {
                let inner = self.inner.lock();
                !inner.spill_index.contains_key(&key) && !inner.in_flight_spills.contains_key(&key)
            };
            if !safe_to_delete {
                continue;
            }
            match kind {
                PendingNvmeDelete::IfNoLiveSpill => {
                    let _ = target.delete_ephemeral(EphemeralKey::ChunkKv(key)).await;
                }
                PendingNvmeDelete::IfExpired { now_ms } => {
                    let _ = target
                        .delete_ephemeral_if_expired(EphemeralKey::ChunkKv(key), now_ms)
                        .await;
                }
            }
        }
    }

    fn invalidate_key_locked(
        inner: &mut RingInner,
        key: &ChunkKvKey,
    ) -> Option<Arc<Vec<FixedBufSlice>>> {
        inner.in_flight_spills.remove(key);
        inner.remove_spill_entry(key);
        if let Some(opt_segs) = inner.remove_dram_entry(key) {
            inner.maybe_compact_eviction_queue();
            opt_segs
        } else {
            None
        }
    }

    /// Drains expired unpinned non-spilling DRAM entries from the TTL min-heap in place without
    /// scanning non-TTL entries or incurring NVMe I/O. Stops after encountering `max_pinned_skips`
    /// expired entries that are currently pinned or spilling so pinned expired entries cannot
    /// cause O(P × V) lock work inside `drain_watermark_once`.
    fn collect_expired_unpinned_budgeted_locked(
        &self,
        inner: &mut RingInner,
        now_ms: u64,
        max_pinned_skips: usize,
    ) -> Vec<Arc<Vec<FixedBufSlice>>> {
        let mut dropped = Vec::new();
        let mut skipped_pinned = Vec::new();
        let mut removed_any = false;
        while let Some(&Reverse((expires_at_ms, entry_id, key))) = inner.dram_ttl_heap.peek() {
            if !is_ephemeral_expired(expires_at_ms, now_ms) {
                break;
            }
            let item = inner.dram_ttl_heap.pop().expect("peeked item");
            match inner.entries.get(&key) {
                None => continue,
                Some(e) if e.entry_id != entry_id => continue,
                Some(e) if e.spilling || e.is_pinned() => {
                    skipped_pinned.push(item);
                    if skipped_pinned.len() >= max_pinned_skips {
                        break;
                    }
                    continue;
                }
                Some(_) => {}
            }
            if let Some(opt_segs) = inner.remove_dram_entry(&key) {
                inner.in_flight_spills.remove(&key);
                self.ttl_dram_drops.fetch_add(1, Ordering::Relaxed);
                removed_any = true;
                if let Some(old_segs) = opt_segs {
                    dropped.push(old_segs);
                }
            }
        }
        for item in skipped_pinned {
            inner.dram_ttl_heap.push(item);
        }
        if removed_any {
            inner.maybe_compact_eviction_queue();
        }
        dropped
    }

    fn collect_expired_unpinned_locked(
        &self,
        inner: &mut RingInner,
        now_ms: u64,
    ) -> Vec<Arc<Vec<FixedBufSlice>>> {
        self.collect_expired_unpinned_budgeted_locked(inner, now_ms, usize::MAX)
    }

    fn purge_expired_in_place(&self) -> Vec<Arc<Vec<FixedBufSlice>>> {
        let now_ms = monotonic_now_ms();
        let mut inner = self.inner.lock();
        inner.prune_detached_pins();
        self.collect_expired_unpinned_locked(&mut inner, now_ms)
    }

    /// Selects the oldest unpinned, non-spilling, non-expired warm victim via Second-Chance Clock.
    /// Any expired unpinned entries encountered are dropped immediately in place (`0` NVMe writes).
    fn select_warm_victim_locked(
        &self,
        inner: &mut RingInner,
        now_ms: u64,
        stop_if_low_watermark: bool,
        deferred_drops: &mut Vec<Arc<Vec<FixedBufSlice>>>,
        expired_dropped: &mut usize,
    ) -> Option<SelectedVictim> {
        // Bound scan to 2 full rotations (pass 1 clears `referenced`, pass 2 picks victim).
        let max_steps = inner.eviction_queue.len().saturating_mul(2);
        for _ in 0..max_steps {
            let Some((k, eid)) = inner.eviction_queue.pop_front() else {
                break;
            };
            let status = match inner.entries.get_mut(&k) {
                None => QueueItemStatus::Stale,
                Some(ent) if ent.entry_id != eid => QueueItemStatus::Stale,
                Some(ent) if ent.spilling || ent.is_pinned() => QueueItemStatus::SkipPinnedOrBusy,
                Some(ent) if ent.is_expired_at(now_ms) => QueueItemStatus::Expired,
                Some(ent) if ent.referenced => {
                    ent.referenced = false;
                    QueueItemStatus::SecondChance
                }
                Some(_) => QueueItemStatus::Select,
            };
            match status {
                QueueItemStatus::Stale => continue,
                QueueItemStatus::SkipPinnedOrBusy | QueueItemStatus::SecondChance => {
                    inner.eviction_queue.push_back((k, eid));
                }
                QueueItemStatus::Expired => {
                    if let Some(opt_segs) = inner.remove_dram_entry(&k) {
                        inner.in_flight_spills.remove(&k);
                        self.ttl_dram_drops.fetch_add(1, Ordering::Relaxed);
                        *expired_dropped = expired_dropped.saturating_add(1);
                        if let Some(old_segs) = opt_segs {
                            deferred_drops.push(old_segs);
                        }
                        if stop_if_low_watermark && self.is_at_or_below_low_watermark_locked(inner)
                        {
                            inner.maybe_compact_eviction_queue();
                            return None;
                        }
                    }
                }
                QueueItemStatus::Select => {
                    let spill_seq = inner.next_token();
                    inner.in_flight_spills.insert(k, spill_seq);
                    let ent = inner.entries.get_mut(&k).expect("just verified");
                    ent.spilling = true;
                    let segments = Arc::clone(&ent.segments);
                    let logical_len = ent.logical_len;
                    let expires_at_ms = ent.expires_at_ms;
                    if *expired_dropped > 0 {
                        inner.maybe_compact_eviction_queue();
                    }
                    return Some(SelectedVictim {
                        key: k,
                        entry_id: eid,
                        spill_seq,
                        segments,
                        logical_len,
                        expires_at_ms,
                    });
                }
            }
        }
        if *expired_dropped > 0 {
            inner.maybe_compact_eviction_queue();
        }
        None
    }

    /// Executes an out-of-lock NVMe spill for `victim` with anti-ABA verification and TTL check.
    ///
    /// Returns `Ok(true)` if the victim was spilled to NVMe and evicted from DRAM, or `Ok(false)`
    /// if it expired in RAM, got DMA-pinned mid-spill, or was superseded by a concurrent put/delete.
    async fn execute_victim_spill<K: KvEngine>(
        &self,
        target: &StorageTarget<K>,
        victim: SelectedVictim,
        from_bg_worker: bool,
    ) -> Result<bool> {
        let mut cancel_guard = SpillCancelGuard {
            inner: &self.inner,
            spill_entry: Some((victim.key, victim.spill_seq)),
            spilling_entry: Some((victim.key, victim.entry_id)),
        };

        // Re-check TTL right before touching NVMe: if expired in the meantime, drop in RAM with 0 SSD writes!
        if is_ephemeral_expired(victim.expires_at_ms, monotonic_now_ms()) {
            drop(victim.segments);
            let dropped = {
                let mut inner = self.inner.lock();
                cancel_guard.disarm();
                if inner.in_flight_spills.get(&victim.key) == Some(&victim.spill_seq) {
                    inner.in_flight_spills.remove(&victim.key);
                }
                if inner
                    .entries
                    .get(&victim.key)
                    .is_some_and(|e| e.entry_id == victim.entry_id)
                {
                    let old_segs = inner.remove_dram_entry(&victim.key).flatten();
                    inner.maybe_compact_ttl_heap();
                    self.ttl_dram_drops.fetch_add(1, Ordering::Relaxed);
                    old_segs
                } else {
                    None
                }
            };
            drop(dropped);
            return Ok(false);
        }

        // Copy immutable Super-Region segments into contiguous `Bytes` outside the ring lock.
        let mut payload = Vec::with_capacity(victim.logical_len);
        for seg in victim.segments.iter() {
            payload.extend_from_slice(seg);
        }
        drop(victim.segments);

        let _nvme_guard = self.nvme_key_lock(&victim.key).await;

        // Re-check before incurring SSD write: skip if superseded, expired, or newly DMA-pinned.
        {
            let mut inner = self.inner.lock();
            let token_valid = inner.in_flight_spills.get(&victim.key) == Some(&victim.spill_seq);
            if !token_valid {
                cancel_guard.disarm();
                self.anti_aba_aborts.fetch_add(1, Ordering::Relaxed);
                if let Some(ent) = inner.entries.get_mut(&victim.key)
                    && ent.entry_id == victim.entry_id
                {
                    ent.spilling = false;
                    inner
                        .eviction_queue
                        .push_back((victim.key, victim.entry_id));
                }
                return Ok(false);
            }
            if is_ephemeral_expired(victim.expires_at_ms, monotonic_now_ms()) {
                cancel_guard.disarm();
                inner.in_flight_spills.remove(&victim.key);
                let dropped = if inner
                    .entries
                    .get(&victim.key)
                    .is_some_and(|e| e.entry_id == victim.entry_id)
                {
                    let old_segs = inner.remove_dram_entry(&victim.key).flatten();
                    inner.maybe_compact_eviction_queue();
                    self.ttl_dram_drops.fetch_add(1, Ordering::Relaxed);
                    old_segs
                } else {
                    None
                };
                drop(inner);
                drop(dropped);
                return Ok(false);
            }
            if let Some(ent) = inner.entries.get_mut(&victim.key)
                && ent.entry_id == victim.entry_id
                && ent.is_pinned()
            {
                cancel_guard.disarm();
                ent.spilling = false;
                inner.in_flight_spills.remove(&victim.key);
                inner
                    .eviction_queue
                    .push_back((victim.key, victim.entry_id));
                return Ok(false);
            }
        }

        // Background spills retain the original DRAM publication deadline (`ttl_ms: None`).
        let spill_res = target
            .write_ephemeral(EphemeralWriteReq {
                key: EphemeralKey::ChunkKv(victim.key),
                data: Bytes::from(payload),
                expires_at_ms: victim.expires_at_ms,
                ttl_ms: None,
            })
            .await;

        let mut delete_nvme = false;
        let mut evicted_segments: Option<Arc<Vec<FixedBufSlice>>> = None;
        let spilled_ok = {
            let mut inner = self.inner.lock();
            cancel_guard.disarm();

            if let Ok(ref resp) = spill_res {
                inner.prune_evicted_spills(&resp.evicted_keys);
            }

            let token_valid = inner.in_flight_spills.get(&victim.key) == Some(&victim.spill_seq);
            if token_valid {
                inner.in_flight_spills.remove(&victim.key);
            }

            match (&spill_res, token_valid) {
                (Ok(resp), true) => {
                    let expired_mid_spill =
                        is_ephemeral_expired(victim.expires_at_ms, monotonic_now_ms());
                    if expired_mid_spill {
                        if inner
                            .entries
                            .get(&victim.key)
                            .is_some_and(|e| e.entry_id == victim.entry_id)
                        {
                            evicted_segments = inner.remove_dram_entry(&victim.key).flatten();
                            inner.maybe_compact_ttl_heap();
                            self.ttl_dram_drops.fetch_add(1, Ordering::Relaxed);
                        }
                        if resp.nvme_token.is_some() {
                            delete_nvme = !inner.in_flight_spills.contains_key(&victim.key);
                        }
                        false
                    } else if let Some(ent) = inner.entries.get_mut(&victim.key)
                        && ent.entry_id == victim.entry_id
                    {
                        if ent.is_pinned() {
                            // Entry became actively DMA-pinned while spill was in flight: keep it
                            // hot in DRAM and clean up the redundant NVMe spill!
                            ent.spilling = false;
                            inner
                                .eviction_queue
                                .push_back((victim.key, victim.entry_id));
                            delete_nvme = resp.nvme_token.is_some()
                                && !inner.in_flight_spills.contains_key(&victim.key);
                            false
                        } else {
                            evicted_segments = inner.remove_dram_entry(&victim.key).flatten();
                            inner.maybe_compact_ttl_heap();
                            inner.pending_nvme_deletes.remove(&victim.key);
                            if let Some(nvme_token) = resp.nvme_token {
                                inner.insert_spill_entry(
                                    victim.key,
                                    SpillIndexEntry {
                                        spill_seq: victim.spill_seq,
                                        expires_at_ms: victim.expires_at_ms,
                                        nvme_token,
                                    },
                                );
                            }
                            self.spill_evictions.fetch_add(1, Ordering::Relaxed);
                            if from_bg_worker {
                                self.bg_spill_evictions.fetch_add(1, Ordering::Relaxed);
                            }
                            true
                        }
                    } else {
                        // Entry disappeared while spill was in flight: delete written NVMe units
                        // so `Slot2M64M` units cannot be orphaned.
                        delete_nvme = resp.nvme_token.is_some()
                            && !inner.in_flight_spills.contains_key(&victim.key);
                        false
                    }
                }
                (Ok(resp), false) => {
                    // Anti-ABA guard (`R1 P0-3`): superseded spill wrote stale bytes to NVMe while
                    // holding `_nvme_guard`; delete the stale NVMe entry before releasing `_nvme_guard`
                    // so subsequent spills for newer values cannot be clobbered.
                    self.anti_aba_aborts.fetch_add(1, Ordering::Relaxed);
                    if inner
                        .spill_index
                        .get(&victim.key)
                        .is_some_and(|e| e.spill_seq <= victim.spill_seq)
                    {
                        inner.remove_spill_entry(&victim.key);
                    }
                    delete_nvme = resp.nvme_token.is_some();
                    if let Some(ent) = inner.entries.get_mut(&victim.key)
                        && ent.entry_id == victim.entry_id
                    {
                        ent.spilling = false;
                        inner
                            .eviction_queue
                            .push_back((victim.key, victim.entry_id));
                    }
                    false
                }
                (Err(_), _) => {
                    if let Some(ent) = inner.entries.get_mut(&victim.key)
                        && ent.entry_id == victim.entry_id
                    {
                        ent.spilling = false;
                        inner
                            .eviction_queue
                            .push_back((victim.key, victim.entry_id));
                    }
                    false
                }
            }
        };

        drop(evicted_segments);
        if delete_nvme {
            let _ = target
                .delete_ephemeral(EphemeralKey::ChunkKv(victim.key))
                .await;
        }
        drop(_nvme_guard);
        spill_res?;
        Ok(spilled_ok)
    }

    async fn bypass_to_nvme_spill<K: KvEngine>(
        &self,
        target: &StorageTarget<K>,
        key: ChunkKvKey,
        data: &[u8],
        digest: u64,
        effective_ttl_ms: Option<u64>,
        spill_seq: u64,
    ) -> Result<Tier0PutOutcome> {
        self.dram_bypasses.fetch_add(1, Ordering::Relaxed);
        let mut cancel_guard = SpillCancelGuard {
            inner: &self.inner,
            spill_entry: Some((key, spill_seq)),
            spilling_entry: None,
        };
        let _nvme_guard = self.nvme_key_lock(&key).await;

        // If already superseded before acquiring `_nvme_guard`, avoid a wasted NVMe write.
        {
            let inner = self.inner.lock();
            if inner.in_flight_spills.get(&key) != Some(&spill_seq) {
                cancel_guard.disarm();
                self.anti_aba_aborts.fetch_add(1, Ordering::Relaxed);
                return Ok(Tier0PutOutcome {
                    stored_in_dram: false,
                    byte_len: data.len() as u32,
                    xxh3_64_digest: digest,
                    effective_ttl_ms,
                });
            }
        }

        // Anchor relative `ttl_ms` at post-I/O publication commit inside `write_ephemeral` so
        // staging-buffer waits and NVMe write latency cannot cause a freshly published foreground
        // bypass entry to be born expired.
        let resp = target
            .write_ephemeral(EphemeralWriteReq {
                key: EphemeralKey::ChunkKv(key),
                data: Bytes::copy_from_slice(data),
                expires_at_ms: 0,
                ttl_ms: effective_ttl_ms,
            })
            .await?;

        let delete_stale = {
            let mut inner = self.inner.lock();
            cancel_guard.disarm();
            inner.prune_evicted_spills(&resp.evicted_keys);
            if inner.in_flight_spills.get(&key) == Some(&spill_seq) {
                inner.in_flight_spills.remove(&key);
                if let Some(nvme_token) = resp.nvme_token {
                    inner.pending_nvme_deletes.remove(&key);
                    inner.insert_spill_entry(
                        key,
                        SpillIndexEntry {
                            spill_seq,
                            expires_at_ms: resp.expires_at_ms,
                            nvme_token,
                        },
                    );
                }
                // If `resp.nvme_token` is `None`, the `Fifo4K` ring wrapped past this write before
                // commit (already overwritten on NVMe), so leave `spill_index` clean.
                false
            } else {
                // Superseded bypass write wrote stale bytes while holding `_nvme_guard`: delete
                // before releasing `_nvme_guard` so newer spills/bypasses cannot be clobbered.
                self.anti_aba_aborts.fetch_add(1, Ordering::Relaxed);
                if inner
                    .spill_index
                    .get(&key)
                    .is_some_and(|e| e.spill_seq <= spill_seq)
                {
                    inner.remove_spill_entry(&key);
                }
                resp.nvme_token.is_some()
            }
        };
        if delete_stale {
            let _ = target.delete_ephemeral(EphemeralKey::ChunkKv(key)).await;
        }
        drop(_nvme_guard);
        Ok(Tier0PutOutcome {
            stored_in_dram: false,
            byte_len: data.len() as u32,
            xxh3_64_digest: digest,
            effective_ttl_ms,
        })
    }
}

enum AtomicReplaceOutcome<'a> {
    Installed { had_spill: bool, trigger_bg: bool },
    Allocated(AllocatedSegments<'a>),
    NotReplaced,
}

enum InstallDecision {
    Installed { had_spill: bool, trigger_bg: bool },
    SyncSpillVictim(SelectedVictim),
    Bypass { spill_seq: u64 },
}

enum QueueItemStatus {
    Stale,
    SkipPinnedOrBusy,
    SecondChance,
    Expired,
    Select,
}

fn aligned_reserved_bytes(len: usize) -> Result<usize> {
    let full_2m = len / SUBBLOCK_SIZE_BYTES;
    let rem = len % SUBBLOCK_SIZE_BYTES;
    let mut total = full_2m.saturating_mul(BufClass::Size2M.bytes());
    if rem > 0 {
        total = total.saturating_add(BufClass::for_len(rem)?.bytes());
    }
    Ok(total)
}

#[inline]
const fn nvme_key_stripe(key: &ChunkKvKey) -> usize {
    let mut h = key.namespace_id.0
        ^ key.model_layout_salt.0.rotate_left(17)
        ^ (key.prefix_hash_128 as u64).rotate_left(31)
        ^ ((key.prefix_hash_128 >> 64) as u64).rotate_left(47);
    h ^= h >> 30;
    h = h.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94D0_49BB_1331_11EB);
    h ^= h >> 31;
    (h as usize) & (NVME_KEY_LOCK_STRIPES - 1)
}

fn build_super_region_dma_regions(
    pool: &AlignedBufferPool,
    rdma: Option<&RdmaDualPdServer>,
) -> Arc<Vec<Arc<dyn ExternalDmaRegion>>> {
    let backing: Arc<dyn Any + Send + Sync> = Arc::new(pool.clone());
    let iovecs = pool.super_region_iovecs();
    let mut regions = Vec::with_capacity(iovecs.len());
    for (idx, iov) in iovecs.into_iter().enumerate() {
        let ptr = iov.iov_base.cast::<u8>();
        let len = iov.iov_len;
        let region: Arc<dyn ExternalDmaRegion> = match rdma {
            Some(server) => {
                // SAFETY: `backing` retains a clone of `pool` keeping all Super-Region mmaps alive
                // strictly longer than every registered `ExternalDmaRegion`.
                match unsafe {
                    server.register_client_facing_local_region(ptr, len, Arc::clone(&backing))
                } {
                    Ok(mr) => mr,
                    Err(err) => {
                        tracing::warn!(
                            super_region_id = idx,
                            len,
                            error = %err,
                            "Tier0DramRing falling back to UnregisteredExternalRegion for SuperRegion"
                        );
                        // SAFETY: Same `backing` lifetime invariant as above.
                        unsafe { UnregisteredExternalRegion::new(ptr, len, Arc::clone(&backing)) }
                    }
                }
            }
            None => {
                // SAFETY: Same `backing` lifetime invariant as above.
                unsafe { UnregisteredExternalRegion::new(ptr, len, Arc::clone(&backing)) }
            }
        };
        regions.push(region);
    }
    Arc::new(regions)
}
