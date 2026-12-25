//! Per-slice lock-free epoch/pin tables, segment handle cache, deferred DMA-pin reclaim queue,
//! and shared target context used by `slice_write` and `slice_read`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use parking_lot::Mutex as SyncMutex;
use tokio::sync::Mutex as AsyncMutex;
use zulufs_common::{
    CHUNK_SIZE_BYTES, CHUNK_STATE_DIRTY, CRC_BLOCK_SIZE_BYTES, ChunkDmaPinCounter, ChunkId,
    ChunkVersion, ExtentRun, LocalChunkMeta, PhysicalSlotAddr, Result, SUBBLOCK_SIZE_BYTES,
    SUBBLOCKS_PER_CHUNK, SUBSLOT_256K_BYTES, SliceId, SlotTier, ZulufsError,
};
use zulufs_io::{AlignedBufferPool, DirectFile, IoDriver};
use zulufs_kv::{KvEngine, SliceSegMetaDelta};

use crate::engine::meta_store::ChunkMetaStore;
use crate::engine::segment::{SegmentFile, SegmentLayout, StorageTargetConfig};
use crate::engine::slot_allocator::{
    EphemeralFifoRing, SUBSLOTS_256K_PER_UNIT, SliceAllocator, UNITS_2M_PER_SLAB,
    expand_extent_runs,
};
use crate::engine::tiny_kv_store::TinyKvStore;

/// Resource deferred from reclamation until `active_dma_pins` on `chunk_id` reaches `0`.
#[derive(Debug, Clone)]
pub(crate) enum PendingReclaim {
    TinyKvVersion {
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
fn epoch_stripe_idx(chunk_id: ChunkId) -> usize {
    let mixed = chunk_id
        .inode_id
        .as_raw()
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        ^ (u64::from(chunk_id.chunk_index).wrapping_mul(0xBF58_476D_1CE4_E5B9));
    ((mixed ^ (mixed >> 32)) as usize) & (EPOCH_STRIPES - 1)
}

/// Synchronous, never-held-across-`.await` per-slice coordination table (`ADR-0001`, `ADR-0010`).
///
/// Mutations bump `chunk_mutation_epochs` synchronously BEFORE their first `.await`. Reads snapshot
/// `epoch_before`, `.await` `kv.get(...)`, then re-verify `epoch == epoch_before` synchronously
/// BEFORE incrementing `active_dma_pins`.
#[derive(Debug)]
pub(crate) struct SliceEpochTable {
    pub(crate) epochs: Box<[u64; EPOCH_STRIPES]>,
    pub(crate) active_dirty: HashMap<ChunkId, LocalChunkMeta>,
    pub(crate) pins: HashMap<ChunkId, Arc<ChunkDmaPinCounter>>,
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
    pub(crate) fn chunk_epoch(&self, chunk_id: ChunkId) -> u64 {
        self.epochs[epoch_stripe_idx(chunk_id)]
    }

    /// Synchronously bumps `chunk_mutation_epoch` (used both pre-`.await` and post-commit
    /// before checking `active_pins == 0` for deferred reclamation).
    pub(crate) fn bump_epoch(&mut self, chunk_id: ChunkId) -> u64 {
        let ep = &mut self.epochs[epoch_stripe_idx(chunk_id)];
        *ep = ep.saturating_add(1);
        *ep
    }

    pub(crate) fn pin_counter(&mut self, chunk_id: ChunkId) -> Arc<ChunkDmaPinCounter> {
        Arc::clone(
            self.pins
                .entry(chunk_id)
                .or_insert_with(|| Arc::new(ChunkDmaPinCounter::new())),
        )
    }

    pub(crate) fn active_pins(&self, chunk_id: ChunkId) -> u32 {
        self.pins
            .get(&chunk_id)
            .map_or(0, |counter| counter.active_pins())
    }

    /// Prunes `chunk_id`'s pin counter entry if no live `ChunkDmaReadLease` holds a clone.
    pub(crate) fn prune_pin_if_unheld(&mut self, chunk_id: ChunkId) {
        if let Some(counter) = self.pins.get(&chunk_id)
            && Arc::strong_count(counter) == 1
            && counter.active_pins() == 0
        {
            self.pins.remove(&chunk_id);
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
    /// Deferred reclaims keyed by `ChunkId`, drained once `active_dma_pins == 0`.
    pub(crate) pending_reclaims: HashMap<ChunkId, Vec<PendingReclaim>>,
    /// Reverse ownership index for Layer-4 sparse-slab evacuation (`(seg_id, unit_2m) -> ChunkId`).
    pub(crate) unit_owner_2m: HashMap<(u16, u16), ChunkId>,
    /// Reverse ownership index for `256 KiB` sub-slots (`(seg_id, sub_256k) -> ChunkId`).
    pub(crate) unit_owner_256k: HashMap<(u16, u32), ChunkId>,
    /// Tracks whether reverse ownership indexes have been hydrated after restart.
    pub(crate) owners_hydrated: bool,
}

/// Runtime container for one virtual slice (`sync_state` never held across `.await`).
pub(crate) struct SliceRuntime {
    pub(crate) slice_id: SliceId,
    pub(crate) worker_id: usize,
    pub(crate) sync_state: Arc<SyncMutex<SliceEpochTable>>,
    pub(crate) state: AsyncMutex<SliceState>,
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

/// Shared immutable handles passed to slice read/write routines.
pub(crate) struct TargetShared<K: KvEngine> {
    pub(crate) config: StorageTargetConfig,
    pub(crate) layout: SegmentLayout,
    pub(crate) kv: Arc<K>,
    pub(crate) driver: IoDriver,
    pub(crate) pool: AlignedBufferPool,
    pub(crate) meta_store: ChunkMetaStore,
    pub(crate) tiny_kv: TinyKvStore,
    pub(crate) counters: TargetCounters,
}

impl<K: KvEngine> TargetShared<K> {
    /// Lazily opens (or returns cached) durable `SegmentFile` for `(slice_id, segment_id)`.
    pub(crate) async fn get_or_open_segment(
        &self,
        state: &mut SliceState,
        segment_id: u16,
    ) -> Result<Arc<SegmentFile>> {
        if let Some(seg) = state.segments.get(&segment_id) {
            return Ok(Arc::clone(seg));
        }
        let path = self.config.durable_segment_path(state.slice_id, segment_id);
        let seg = Arc::new(
            SegmentFile::open_or_create(
                &self.driver,
                &self.pool,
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

    /// Lazily opens (or returns cached) ephemeral `DirectFile` for `state.slice_id`.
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

    /// Drains all deferred reclaims on `slice` whose `active_dma_pins == 0`, committing
    /// freed `SliceSegMetaDelta`s and obsolete `tiny_kv` deletions atomically.
    pub(crate) async fn reap_unpinned_in_slice(
        &self,
        slice: &SliceRuntime,
        state: &mut SliceState,
    ) -> Result<usize> {
        if state.pending_reclaims.is_empty() {
            return Ok(0);
        }
        let ready_chunks: Vec<ChunkId> = {
            let sync = slice.sync_state.lock();
            state
                .pending_reclaims
                .keys()
                .copied()
                .filter(|cid| sync.active_pins(*cid) == 0)
                .collect()
        };
        if ready_chunks.is_empty() {
            return Ok(0);
        }

        let mut seg_deltas: Vec<(u16, SliceSegMetaDelta)> = Vec::new();
        let mut tiny_deletes: Vec<(ChunkId, ChunkVersion)> = Vec::new();
        let mut seen_256k: HashSet<(u16, u32)> = HashSet::new();
        let mut seen_2m: HashSet<(u16, u16)> = HashSet::new();
        let mut seen_64m: HashSet<(u16, u16)> = HashSet::new();
        let mut carrier_decrements: HashMap<(u16, u32), u8> = HashMap::new();
        let mut reaped = 0usize;

        // Pre-compute all KV deltas WITHOUT mutating in-RAM allocator or pending_reclaims so a
        // failed `kv.commit_batch` leaves RAM and KV completely consistent.
        for &cid in &ready_chunks {
            if let Some(items) = state.pending_reclaims.get(&cid) {
                for item in items {
                    reaped += 1;
                    match *item {
                        PendingReclaim::TinyKvVersion { chunk_id, version } => {
                            tiny_deletes.push((chunk_id, version));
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
            for (cid, ver) in tiny_deletes {
                self.tiny_kv.stage_delete_version(&mut batch, cid, ver);
            }
            self.kv.commit_batch(batch, self.config.sync_wal).await?;
        }

        // KV commit succeeded: apply all in-RAM allocator releases and owner removals.
        for &cid in &ready_chunks {
            if let Some(items) = state.pending_reclaims.remove(&cid) {
                for item in items {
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
        {
            let mut sync = slice.sync_state.lock();
            for cid in ready_chunks {
                sync.prune_pin_if_unheld(cid);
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
        for (cid, meta) in all {
            if meta.slice_id != state.slice_id.0 {
                continue;
            }
            register_meta_owners(state, cid, &meta);
        }
        state.owners_hydrated = true;
        Ok(())
    }
}

/// Registers reverse slot-to-chunk ownership entries for `meta`.
pub(crate) fn register_meta_owners(
    state: &mut SliceState,
    chunk_id: ChunkId,
    meta: &LocalChunkMeta,
) {
    match meta.tier {
        SlotTier::SubSlot256K => {
            if let Some(addr) = meta.single_slot_addr {
                state
                    .unit_owner_256k
                    .insert((addr.segment_id, addr.unit_index), chunk_id);
            }
        }
        SlotTier::Medium2M => {
            for run in &meta.extent_runs {
                for i in 0..run.subblock_count {
                    state
                        .unit_owner_2m
                        .insert((run.segment_id, run.start_2m_unit + u16::from(i)), chunk_id);
                }
            }
        }
        _ => {}
    }
}

/// Byte offset inside a durable segment for a `SubSlot256K` (`unit_index` = `0..65_536`).
#[inline]
pub(crate) const fn subslot_256k_data_offset(addr: PhysicalSlotAddr) -> u64 {
    addr.unit_index as u64 * SUBSLOT_256K_BYTES as u64
}

/// Byte offset inside a durable segment for a `Medium2M` unit (`unit_2m` = `0..8_192`).
#[inline]
pub(crate) const fn unit_2m_data_offset(unit_2m: u16) -> u64 {
    unit_2m as u64 * SUBBLOCK_SIZE_BYTES as u64
}

/// Byte offset inside a durable segment for a `Large64M` slab (`slab_idx` = `0..256`).
#[inline]
pub(crate) const fn slab_64m_data_offset(slab_idx: u16) -> u64 {
    slab_idx as u64 * CHUNK_SIZE_BYTES as u64
}

/// Returns the valid byte length (`0..=2 MiB`) within sub-block `sb` for a chunk of `logical_len`.
#[inline]
pub(crate) fn subblock_valid_len(logical_len: u32, sb: usize) -> usize {
    let sb_start = sb * SUBBLOCK_SIZE_BYTES;
    if (logical_len as usize) <= sb_start {
        return 0;
    }
    ((logical_len as usize) - sb_start).min(SUBBLOCK_SIZE_BYTES)
}

/// Computes the bitmask of `2 MiB` sub-blocks touched by `[offset, offset + len)`.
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

/// Validates `[offset, offset + len)` fits inside a `64 MiB` chunk.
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

/// Rounds `len` up to the next `4 KiB` boundary (returns `0` when `len == 0`).
#[inline]
pub(crate) const fn align_up_4k(len: usize) -> usize {
    if len == 0 {
        0
    } else {
        len.next_multiple_of(CRC_BLOCK_SIZE_BYTES)
    }
}

/// Appends all durable physical slot coordinates from `(tier, single_addr, extent_runs)` into `out`.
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

/// Collects all primary durable slot coordinates (or `TinyKv` version(s)) owned by `meta`.
pub(crate) fn collect_meta_reclaims(
    chunk_id: ChunkId,
    meta: &LocalChunkMeta,
) -> Vec<PendingReclaim> {
    if meta.tier == SlotTier::TinyKv {
        let mut out = Vec::new();
        if meta.committed_version != ChunkVersion::ZERO {
            out.push(PendingReclaim::TinyKvVersion {
                chunk_id,
                version: meta.committed_version,
            });
        }
        // An uncommitted `v == 1` `TinyKv` chunk has `shadow_desc == None` and its payload lives
        // under `dirty_version` in `tiny_kv`.
        if (meta.state_flags & CHUNK_STATE_DIRTY) != 0
            && meta.shadow_desc.is_none()
            && meta.dirty_version != ChunkVersion::ZERO
            && meta.dirty_version != meta.committed_version
        {
            out.push(PendingReclaim::TinyKvVersion {
                chunk_id,
                version: meta.dirty_version,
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

/// Resolves the `(seg_id, unit_2m)` backing sub-block `sb` for a `Medium2M` or `Large64M` chunk.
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

/// Replaces one `(old_seg, old_unit)` with `(new_seg, new_unit)` inside `meta.extent_runs`.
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

/// Helper for computing the `2 MiB` carrier unit of a `256 KiB` sub-slot.
#[inline]
pub(crate) const fn carrier_unit_2m_of_256k(subslot_256k: u32) -> u16 {
    (subslot_256k / SUBSLOTS_256K_PER_UNIT) as u16
}
