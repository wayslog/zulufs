//! Per-slice lock-free `(ChainId, ChunkId)`-scoped epoch/pin tables, segment handle cache,
//! deferred DMA-pin reclaim queue, active-scrub reclaim tracker, and shared target context.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use parking_lot::Mutex as SyncMutex;
use tokio::sync::Mutex as AsyncMutex;
use zulufs_common::{
    CHUNK_SIZE_BYTES, CRC_BLOCK_SIZE_BYTES, ChainId, ChunkDmaPinCounter, ChunkId, ChunkVersion,
    ExtentRun, LocalChunkMeta, PhysicalSlotAddr, Result, SUBBLOCK_SIZE_BYTES, SUBBLOCKS_PER_CHUNK,
    SUBSLOT_256K_BYTES, SliceId, SlotTier, ZulufsError,
};
use zulufs_io::{AlignedBufferPool, DirectFile, HopChannel, IoDriver};
use zulufs_kv::{KvEngine, SliceSegMetaDelta};

use crate::engine::meta_store::{ChainLogSeqTracker, ChunkMetaStore};
use crate::engine::segment::{SegmentFile, SegmentLayout, StorageTargetConfig};
use crate::engine::slot_allocator::{
    EphemeralFifoRing, EphemeralLargeSlotAllocator, SUBSLOTS_256K_PER_UNIT, SliceAllocator,
    UNITS_2M_PER_SLAB, expand_extent_runs,
};
use crate::engine::tiny_kv_store::TinyKvStore;
use crate::worker::local_mutex::LocalAsyncMutex;

/// Unified chain-scoped chunk identifier preventing shared-target rotated-chain collisions.
pub(crate) type ScopedChunkId = (ChainId, ChunkId);

/// Resource deferred from reclamation until `active_dma_pins` on `(chain_id, chunk_id)` reaches `0`.
#[derive(Debug, Clone)]
pub(crate) enum PendingReclaim {
    TinyKvVersion {
        chain_id: ChainId,
        chunk_id: ChunkId,
        version: ChunkVersion,
    },
    SubSlot256K {
        segment_id: u16,
        subslot_256k: u32,
    },
    Unit2M {
        segment_id: u16,
        unit_2m: u16,
    },
    Large64M {
        segment_id: u16,
        slab_idx: u16,
    },
}

/// Fixed stripe count for bounded O(1)-memory mutation epochs (`32 KiB` per virtual slice).
const EPOCH_STRIPES: usize = 4096;

#[inline]
fn epoch_stripe_idx(scoped: ScopedChunkId) -> usize {
    let (chain_id, chunk_id) = scoped;
    let mixed = chunk_id
        .inode_id
        .as_raw()
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        ^ (u64::from(chunk_id.chunk_index).wrapping_mul(0xBF58_476D_1CE4_E5B9))
        ^ (u64::from(chain_id.0).wrapping_mul(0x94D0_49BB_1331_11EB));
    ((mixed ^ (mixed >> 32)) as usize) & (EPOCH_STRIPES - 1)
}

/// Synchronous, never-held-across-`.await` per-slice coordination table (`ADR-0001`, `ADR-0010`).
#[derive(Debug)]
pub(crate) struct SliceEpochTable {
    pub(crate) epochs: Box<[u64; EPOCH_STRIPES]>,
    pub(crate) active_dirty: HashMap<ScopedChunkId, LocalChunkMeta>,
    pub(crate) pins: HashMap<ScopedChunkId, Arc<ChunkDmaPinCounter>>,
}

impl Default for SliceEpochTable {
    fn default() -> Self {
        Self {
            epochs: Box::new([0u64; EPOCH_STRIPES]),
            active_dirty: HashMap::new(),
            pins: HashMap::new(),
        }
    }
}

impl SliceEpochTable {
    pub(crate) fn chunk_epoch(&self, scoped: ScopedChunkId) -> u64 {
        self.epochs[epoch_stripe_idx(scoped)]
    }

    pub(crate) fn bump_epoch(&mut self, scoped: ScopedChunkId) -> u64 {
        let ep = &mut self.epochs[epoch_stripe_idx(scoped)];
        *ep = ep.saturating_add(1);
        *ep
    }

    pub(crate) fn pin_counter(&mut self, scoped: ScopedChunkId) -> Arc<ChunkDmaPinCounter> {
        Arc::clone(
            self.pins
                .entry(scoped)
                .or_insert_with(|| Arc::new(ChunkDmaPinCounter::new())),
        )
    }

    pub(crate) fn active_pins(&self, scoped: ScopedChunkId) -> u32 {
        self.pins
            .get(&scoped)
            .map_or(0, |counter| counter.active_pins())
    }

    pub(crate) fn prune_pin_if_unheld(&mut self, scoped: ScopedChunkId) {
        if let Some(counter) = self.pins.get(&scoped)
            && Arc::strong_count(counter) == 1
            && counter.active_pins() == 0
        {
            self.pins.remove(&scoped);
        }
    }
}

/// Mutable durable + ephemeral state owned exclusively by one virtual allocator slice (`0..V`).
pub(crate) struct SliceState {
    pub(crate) slice_id: SliceId,
    pub(crate) next_seq: u64,
    pub(crate) allocator: SliceAllocator,
    pub(crate) segments: BTreeMap<u16, Arc<SegmentFile>>,
    pub(crate) ephemeral_ring: EphemeralFifoRing,
    pub(crate) ephemeral_file: Option<DirectFile>,
    pub(crate) ephemeral_large_alloc: EphemeralLargeSlotAllocator,
    pub(crate) ephemeral_large_files: BTreeMap<u16, DirectFile>,
    /// Deferred reclaims keyed by `(ChainId, ChunkId)`, drained once `active_dma_pins == 0`.
    pub(crate) pending_reclaims: HashMap<ScopedChunkId, Vec<PendingReclaim>>,
    /// Reverse ownership index for Layer-4 sparse-slab evacuation (`(seg_id, unit_2m) -> ScopedChunkId`).
    pub(crate) unit_owner_2m: HashMap<(u16, u16), ScopedChunkId>,
    /// Reverse ownership index for `256 KiB` sub-slots (`(seg_id, sub_256k) -> ScopedChunkId`).
    pub(crate) unit_owner_256k: HashMap<(u16, u32), ScopedChunkId>,
    /// Tracks whether reverse ownership indexes have been hydrated after restart.
    pub(crate) owners_hydrated: bool,
}

/// Lightweight cross-thread metadata handle for one virtual slice (`0..V`).
///
/// NOTE: Mutable [`SliceState`] does NOT live here—it is owned exclusively (`!Send`, `!Sync`)
/// inside [`LocalSlice`] on the single pinned worker thread `worker_id = slice_id % W`.
pub(crate) struct SliceHandle {
    pub(crate) slice_id: SliceId,
    pub(crate) worker_id: usize,
    pub(crate) sync_state: Arc<SyncMutex<SliceEpochTable>>,
    /// Lock-free cached `available_new_chunk_2m_units` for non-blocking heartbeats (`P1-1`).
    pub(crate) cached_avail_new_2m: AtomicU32,
}

/// Thread-local (`!Send`, `!Sync`) runtime container for one virtual slice owned exclusively by
/// its pinned slice worker thread (`ADR-0010`), eliminating cross-core `SliceState` lock contention.
pub(crate) struct LocalSlice {
    pub(crate) slice_id: SliceId,
    pub(crate) worker_id: usize,
    pub(crate) sync_state: Arc<SyncMutex<SliceEpochTable>>,
    pub(crate) handle: Arc<SliceHandle>,
    pub(crate) state: LocalAsyncMutex<SliceState>,
}

impl LocalSlice {
    pub(crate) fn new(handle: Arc<SliceHandle>, state: SliceState) -> Self {
        Self {
            slice_id: handle.slice_id,
            worker_id: handle.worker_id,
            sync_state: Arc::clone(&handle.sync_state),
            handle,
            state: LocalAsyncMutex::new(state),
        }
    }

    #[inline]
    pub(crate) fn refresh_cached_free(&self, state: &SliceState) {
        self.handle.cached_avail_new_2m.store(
            state.allocator.stats().available_new_chunk_2m_units,
            Ordering::Relaxed,
        );
    }
}

/// Target-wide counters updated atomically across all slices.
#[derive(Debug, Default)]
pub(crate) struct TargetCounters {
    pub(crate) durable_writes: AtomicU64,
    pub(crate) durable_reads: AtomicU64,
    pub(crate) ephemeral_writes: AtomicU64,
    pub(crate) ephemeral_reads: AtomicU64,
    pub(crate) ephemeral_digest_mismatches: AtomicU64,
    pub(crate) truncate_sector_overwrites: AtomicU64,
    pub(crate) cold_sst_epoch_conflicts: AtomicU64,
}

/// Shared immutable target handles shared across all `W` pinned slice workers.
pub(crate) struct TargetShared<K: KvEngine> {
    pub(crate) config: StorageTargetConfig,
    pub(crate) layout: SegmentLayout,
    pub(crate) kv: Arc<K>,
    /// Master `AlignedBufferPool` (aggregate `1x` pool used for RDMA/network staging and split into
    /// disjoint worker partitions `0..W` for per-worker `io_uring` `FixedBuffers` registration).
    pub(crate) pool: AlignedBufferPool,
    pub(crate) meta_store: ChunkMetaStore,
    pub(crate) tiny_kv: TinyKvStore,
    pub(crate) clog_tracker: Arc<ChainLogSeqTracker>,
    pub(crate) worker_tickets: Vec<AtomicU64>,
    /// Serializes `BackgroundScrubber` snapshot windows so concurrent scrubbers never clobber `scrub_reaped`.
    pub(crate) scrub_lock: AsyncMutex<()>,
    /// When `Some`, records every slot reaped while a `BackgroundScrubber` snapshot is open so
    /// bitmap verification checks `pre_reclaims ∪ reaped_during_scrub ∪ post_reclaims` (`R3 P2-1`).
    pub(crate) scrub_reaped: SyncMutex<Option<Vec<(SliceId, PendingReclaim)>>>,
    pub(crate) counters: TargetCounters,
}

impl<K: KvEngine> TargetShared<K> {
    #[inline]
    pub(crate) fn tick_worker(&self, worker_id: usize) {
        if let Some(c) = self.worker_tickets.get(worker_id) {
            c.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn snapshot_worker_tickets(&self) -> Vec<u64> {
        self.worker_tickets
            .iter()
            .map(|c| c.load(Ordering::Relaxed))
            .collect()
    }
}

/// Per-worker I/O execution environment binding a pinned slice worker (`0..W`) to its own
/// `IoDriver` (per-worker `io_uring` `FixedBuffers` ring on Linux) and its own disjoint
/// [`AlignedBufferPool`] Super-Region partition (`1x` aggregate `RLIMIT_MEMLOCK`).
pub(crate) struct WorkerIoEnv<K: KvEngine> {
    pub(crate) target: Arc<TargetShared<K>>,
    pub(crate) driver: IoDriver,
    /// Partition-scoped [`AlignedBufferPool`] handle so all disk I/O buffers allocated on this
    /// worker belong exclusively to this worker's registered `io_uring` Super-Regions.
    pub(crate) pool: AlignedBufferPool,
}

impl<K: KvEngine> Deref for WorkerIoEnv<K> {
    type Target = TargetShared<K>;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.target
    }
}

impl<K: KvEngine> WorkerIoEnv<K> {
    /// Lazily opens (or returns cached) durable `SegmentFile` bound to this worker's [`IoDriver`].
    pub(crate) async fn get_or_open_segment(
        &self,
        state: &mut SliceState,
        segment_id: u16,
        hop: HopChannel,
    ) -> Result<Arc<SegmentFile>> {
        if let Some(seg) = state.segments.get(&segment_id) {
            return Ok(Arc::clone(seg));
        }
        let path = self.config.durable_segment_path(state.slice_id, segment_id);
        let seg = Arc::new(
            SegmentFile::open_or_create_with_hop(
                &self.driver,
                &self.pool,
                hop,
                &path,
                state.slice_id,
                segment_id,
                self.layout,
                self.config.direct_io,
            )
            .await?,
        );
        state.segments.insert(segment_id, Arc::clone(&seg));
        Ok(seg)
    }

    /// Lazily opens (or returns cached) ephemeral `DirectFile` bound to this worker's [`IoDriver`].
    pub(crate) fn get_or_open_ephemeral_file(&self, state: &mut SliceState) -> Result<DirectFile> {
        if let Some(file) = &state.ephemeral_file {
            return Ok(file.clone());
        }
        let path = self.config.ephemeral_segment_path(state.slice_id, 0);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = self.driver.open_segment(
            &path,
            state.ephemeral_ring.segment_bytes(),
            self.config.direct_io,
        )?;
        state.ephemeral_file = Some(file.clone());
        Ok(file)
    }

    /// Lazily opens (or returns cached) segregated large-ephemeral `DirectFile` (`seg_id >= 1`)
    /// bound to this worker's [`IoDriver`].
    pub(crate) fn get_or_open_ephemeral_large_file(
        &self,
        state: &mut SliceState,
        segment_id: u16,
    ) -> Result<DirectFile> {
        debug_assert!(
            segment_id >= 1,
            "large ephemeral segment_id must be >= 1 to stay segregated from Fifo4K seg 0"
        );
        if let Some(file) = state.ephemeral_large_files.get(&segment_id) {
            return Ok(file.clone());
        }
        let path = self
            .config
            .ephemeral_segment_path(state.slice_id, segment_id);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = self.driver.open_segment(
            &path,
            state.ephemeral_large_alloc.segment_bytes(),
            self.config.direct_io,
        )?;
        state.ephemeral_large_files.insert(segment_id, file.clone());
        Ok(file)
    }

    /// Drains all deferred reclaims on `slice` whose `active_dma_pins == 0`, committing
    /// freed `SliceSegMetaDelta`s and obsolete `tiny_kv` deletions atomically.
    pub(crate) async fn reap_unpinned_in_slice(
        &self,
        slice: &LocalSlice,
        state: &mut SliceState,
    ) -> Result<usize> {
        if state.pending_reclaims.is_empty() {
            return Ok(0);
        }
        let ready_chunks: Vec<ScopedChunkId> = {
            let sync = slice.sync_state.lock();
            state
                .pending_reclaims
                .keys()
                .copied()
                .filter(|scoped| sync.active_pins(*scoped) == 0)
                .collect()
        };
        if ready_chunks.is_empty() {
            return Ok(0);
        }

        let mut seg_deltas: Vec<(u16, SliceSegMetaDelta)> = Vec::new();
        let mut tiny_deletes: Vec<(ChainId, ChunkId, ChunkVersion)> = Vec::new();
        let mut seen_256k: HashSet<(u16, u32)> = HashSet::new();
        let mut seen_2m: HashSet<(u16, u16)> = HashSet::new();
        let mut seen_64m: HashSet<(u16, u16)> = HashSet::new();
        let mut carrier_decrements: HashMap<(u16, u32), u8> = HashMap::new();
        let mut reaped = 0usize;

        for &scoped in &ready_chunks {
            if let Some(items) = state.pending_reclaims.get(&scoped) {
                for item in items {
                    reaped += 1;
                    match *item {
                        PendingReclaim::TinyKvVersion {
                            chain_id,
                            chunk_id,
                            version,
                        } => {
                            tiny_deletes.push((chain_id, chunk_id, version));
                        }
                        PendingReclaim::SubSlot256K {
                            segment_id,
                            subslot_256k,
                        } => {
                            if !seen_256k.insert((segment_id, subslot_256k)) {
                                continue;
                            }
                            if let Some(seg) = state.allocator.segments().get(&segment_id)
                                && seg.meta.is_bit_256k_set(subslot_256k)
                            {
                                seg_deltas.push((
                                    segment_id,
                                    SliceSegMetaDelta::ClearBit256K(subslot_256k),
                                ));
                                let unit_2m = subslot_256k / SUBSLOTS_256K_PER_UNIT;
                                let dec =
                                    carrier_decrements.entry((segment_id, unit_2m)).or_insert(0);
                                *dec = dec.saturating_add(1);
                                if seg.unit_256k_popcount[unit_2m as usize] == *dec
                                    && seen_2m.insert((segment_id, unit_2m as u16))
                                {
                                    seg_deltas
                                        .push((segment_id, SliceSegMetaDelta::ClearBit2M(unit_2m)));
                                }
                            }
                        }
                        PendingReclaim::Unit2M {
                            segment_id,
                            unit_2m,
                        } => {
                            if !seen_2m.insert((segment_id, unit_2m)) {
                                continue;
                            }
                            if let Some(seg) = state.allocator.segments().get(&segment_id)
                                && seg.meta.is_bit_2m_set(u32::from(unit_2m))
                            {
                                seg_deltas.push((
                                    segment_id,
                                    SliceSegMetaDelta::ClearBit2M(u32::from(unit_2m)),
                                ));
                            }
                        }
                        PendingReclaim::Large64M {
                            segment_id,
                            slab_idx,
                        } => {
                            if !seen_64m.insert((segment_id, slab_idx)) {
                                continue;
                            }
                            if let Some(seg) = state.allocator.segments().get(&segment_id)
                                && seg.meta.is_bit_64m_set(u32::from(slab_idx))
                            {
                                seg_deltas.push((
                                    segment_id,
                                    SliceSegMetaDelta::ClearBit64M(u32::from(slab_idx)),
                                ));
                            }
                        }
                    }
                }
            }
        }

        if !seg_deltas.is_empty() || !tiny_deletes.is_empty() {
            let mut batch = self.kv.write_batch();
            self.meta_store
                .stage_seg_meta_deltas(&mut batch, state.slice_id, &seg_deltas);
            for (chain_id, cid, ver) in tiny_deletes {
                self.tiny_kv
                    .stage_delete_version(&mut batch, chain_id, cid, ver);
            }
            self.kv.commit_batch(batch, self.config.sync_wal).await?;
        }

        let mut scrub_guard = self.scrub_reaped.lock();
        for &scoped in &ready_chunks {
            if let Some(items) = state.pending_reclaims.remove(&scoped) {
                for item in items {
                    if let Some(ref mut log) = *scrub_guard {
                        log.push((state.slice_id, item.clone()));
                    }
                    match item {
                        PendingReclaim::TinyKvVersion { .. } => {}
                        PendingReclaim::SubSlot256K {
                            segment_id,
                            subslot_256k,
                        } => {
                            state.unit_owner_256k.remove(&(segment_id, subslot_256k));
                            let _ = state
                                .allocator
                                .free_subslot_256k(segment_id, subslot_256k)?;
                        }
                        PendingReclaim::Unit2M {
                            segment_id,
                            unit_2m,
                        } => {
                            state.unit_owner_2m.remove(&(segment_id, unit_2m));
                            let _ = state.allocator.free_medium_2m_unit(segment_id, unit_2m)?;
                        }
                        PendingReclaim::Large64M {
                            segment_id,
                            slab_idx,
                        } => {
                            let _ = state.allocator.free_large_64m(segment_id, slab_idx)?;
                        }
                    }
                }
            }
        }
        drop(scrub_guard);

        {
            let mut sync = slice.sync_state.lock();
            for scoped in ready_chunks {
                sync.prune_pin_if_unheld(scoped);
            }
        }
        Ok(reaped)
    }

    /// Populates reverse `unit_owner_2m` / `unit_owner_256k` maps on demand (e.g., after restart).
    pub(crate) async fn ensure_owners_hydrated(&self, state: &mut SliceState) -> Result<()> {
        if state.owners_hydrated {
            return Ok(());
        }
        let all = self.meta_store.scan_all_chunk_metas(&*self.kv).await?;
        state.unit_owner_2m.clear();
        state.unit_owner_256k.clear();
        for (scoped, meta) in all {
            if meta.slice_id != state.slice_id.0 {
                continue;
            }
            register_meta_owners(state, scoped, &meta);
        }
        state.owners_hydrated = true;
        Ok(())
    }
}

/// Registers reverse slot-to-chunk ownership entries for `meta`.
pub(crate) fn register_meta_owners(
    state: &mut SliceState,
    scoped: ScopedChunkId,
    meta: &LocalChunkMeta,
) {
    match meta.tier {
        SlotTier::SubSlot256K => {
            if let Some(addr) = meta.single_slot_addr {
                state
                    .unit_owner_256k
                    .insert((addr.segment_id, addr.unit_index), scoped);
            }
        }
        SlotTier::Medium2M => {
            for run in &meta.extent_runs {
                for i in 0..run.subblock_count {
                    state
                        .unit_owner_2m
                        .insert((run.segment_id, run.start_2m_unit + u16::from(i)), scoped);
                }
            }
        }
        _ => {}
    }
}

#[inline]
pub(crate) const fn subslot_256k_data_offset(addr: PhysicalSlotAddr) -> u64 {
    addr.unit_index as u64 * SUBSLOT_256K_BYTES as u64
}

#[inline]
pub(crate) const fn unit_2m_data_offset(unit_2m: u16) -> u64 {
    unit_2m as u64 * SUBBLOCK_SIZE_BYTES as u64
}

#[inline]
pub(crate) const fn slab_64m_data_offset(slab_idx: u16) -> u64 {
    slab_idx as u64 * CHUNK_SIZE_BYTES as u64
}

#[inline]
pub(crate) fn subblock_valid_len(logical_len: u32, sb: usize) -> usize {
    let sb_start = sb * SUBBLOCK_SIZE_BYTES;
    if (logical_len as usize) <= sb_start {
        return 0;
    }
    ((logical_len as usize) - sb_start).min(SUBBLOCK_SIZE_BYTES)
}

#[inline]
pub(crate) fn touched_subblock_mask(offset: u32, len: usize) -> u32 {
    if len == 0 {
        return 0;
    }
    let first = (offset as usize) / SUBBLOCK_SIZE_BYTES;
    let last = (offset as usize + len - 1) / SUBBLOCK_SIZE_BYTES;
    let mut mask = 0u32;
    for sb in first..=last.min(SUBBLOCKS_PER_CHUNK - 1) {
        mask |= 1u32 << sb;
    }
    mask
}

pub(crate) fn validate_chunk_range(offset: u32, len: usize) -> Result<u32> {
    let end = (offset as usize).checked_add(len).ok_or_else(|| {
        ZulufsError::InvalidArgument("chunk write offset+len overflow".to_owned())
    })?;
    if end > CHUNK_SIZE_BYTES {
        return Err(ZulufsError::InvalidArgument(format!(
            "chunk range {offset}..{end} exceeds CHUNK_SIZE_BYTES ({CHUNK_SIZE_BYTES})"
        )));
    }
    Ok(end as u32)
}

#[inline]
pub(crate) const fn align_up_4k(len: usize) -> usize {
    if len == 0 {
        0
    } else {
        len.next_multiple_of(CRC_BLOCK_SIZE_BYTES)
    }
}

pub(crate) fn collect_slot_reclaims(
    tier: SlotTier,
    single_addr: Option<PhysicalSlotAddr>,
    extent_runs: &[ExtentRun],
    out: &mut Vec<PendingReclaim>,
) {
    match tier {
        SlotTier::SubSlot256K => {
            if let Some(a) = single_addr {
                out.push(PendingReclaim::SubSlot256K {
                    segment_id: a.segment_id,
                    subslot_256k: a.unit_index,
                });
            }
        }
        SlotTier::Medium2M => {
            for run in extent_runs {
                for i in 0..run.subblock_count {
                    out.push(PendingReclaim::Unit2M {
                        segment_id: run.segment_id,
                        unit_2m: run.start_2m_unit + u16::from(i),
                    });
                }
            }
        }
        SlotTier::Large64M => {
            if let Some(a) = single_addr {
                out.push(PendingReclaim::Large64M {
                    segment_id: a.segment_id,
                    slab_idx: a.unit_index as u16,
                });
            }
        }
        SlotTier::TinyKv | SlotTier::Empty | SlotTier::EphemeralFifo4K => {}
    }
}

pub(crate) fn collect_meta_reclaims(
    chain_id: ChainId,
    chunk_id: ChunkId,
    meta: &LocalChunkMeta,
) -> Vec<PendingReclaim> {
    if meta.tier == SlotTier::TinyKv {
        let mut out = Vec::new();
        if meta.committed_version != ChunkVersion::ZERO {
            out.push(PendingReclaim::TinyKvVersion {
                chain_id,
                chunk_id,
                version: meta.committed_version,
            });
        }
        return out;
    }
    let mut out = Vec::new();
    collect_slot_reclaims(
        meta.tier,
        meta.single_slot_addr,
        &meta.extent_runs,
        &mut out,
    );
    out
}

pub(crate) fn resolve_subblock_unit(meta: &LocalChunkMeta, sb: usize) -> Option<(u16, u16)> {
    match meta.tier {
        SlotTier::Large64M => {
            let addr = meta.single_slot_addr?;
            let unit_2m = (addr.unit_index as u16) * (UNITS_2M_PER_SLAB as u16) + (sb as u16);
            Some((addr.segment_id, unit_2m))
        }
        SlotTier::Medium2M => {
            let map = expand_extent_runs(&meta.extent_runs);
            map[sb]
        }
        _ => None,
    }
}

pub(crate) fn replace_unit_in_extent_runs(
    runs: &[ExtentRun],
    old_seg: u16,
    old_unit: u16,
    new_seg: u16,
    new_unit: u16,
) -> Option<Vec<ExtentRun>> {
    let mut map = expand_extent_runs(runs);
    let mut found = false;
    for slot in &mut map {
        if *slot == Some((old_seg, old_unit)) {
            *slot = Some((new_seg, new_unit));
            found = true;
        }
    }
    found.then(|| crate::engine::slot_allocator::coalesce_extent_runs(&map))
}

#[inline]
pub(crate) const fn carrier_unit_2m_of_256k(subslot_256k: u32) -> u16 {
    (subslot_256k / SUBSLOTS_256K_PER_UNIT) as u16
}
