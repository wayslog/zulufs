//! Per-drive `StorageTarget` mapping `V=16` virtual allocator slices `M:1` onto `W` worker
//! contexts with `< 2 ms` `O(1)` ephemeral reset, `< 15 ms` `SliceSegMeta` recovery, online
//! bitmap verification, progressive zero-warming, and Layer-4 sparse-slab evacuation.

pub mod slice_ops;
pub mod slice_read;
pub mod slice_state;
pub mod slice_write;
pub mod types;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use parking_lot::Mutex as SyncMutex;
use tokio::sync::Mutex as AsyncMutex;
use zulufs_common::{
    ChainId, ChunkId, ChunkVersion, LocalChunkMeta, Result, SliceId, SlotTier, ZulufsError,
};
use zulufs_io::{AlignedBufferPool, IoDriver};
use zulufs_kv::{KvEngine, RocksDbEngine, SliceSegMeta, SliceSegMetaDelta};

use crate::engine::meta_store::{ChunkMetaStore, EphemeralKey};
use crate::engine::segment::StorageTargetConfig;
use crate::engine::slot_allocator::{EphemeralFifoRing, SUBSLOTS_256K_PER_UNIT, SliceAllocator};
use crate::engine::tiny_kv_store::TinyKvStore;
use crate::engine::zero_warmer::{ProgressiveZeroWarmer, ZeroWarmStepReport};
use crate::worker::slice_state::{
    PendingReclaim, SliceEpochTable, SliceRuntime, SliceState, TargetCounters, TargetShared,
    carrier_unit_2m_of_256k,
};

pub use types::*;

/// Per-drive `Storage Target` owning one drive-local `KvEngine` (`chunk_meta`, `tiny_kv`,
/// `ephemeral_meta` CFs) and `V` (`default 16`) virtual allocator slices mapped `M:1` onto `W`
/// worker contexts (`ADR-0002`, `ADR-0005`, `ADR-0010`, `ADR-0011`).
pub struct StorageTarget<K: KvEngine = RocksDbEngine> {
    shared: Arc<TargetShared<K>>,
    slices: Vec<Arc<SliceRuntime>>,
    recovery_stats: RecoveryStats,
    zero_warmer: ProgressiveZeroWarmer,
}

impl StorageTarget<RocksDbEngine> {
    /// Opens a production per-drive `StorageTarget` backed by `RocksDbEngine` at `config.kv_dir()`
    /// and the default portable (or configured) `IoDriver`.
    pub async fn open_rocksdb(config: StorageTargetConfig) -> Result<Self> {
        config.validate()?;
        std::fs::create_dir_all(&config.root_dir)?;
        let kv = Arc::new(RocksDbEngine::open(
            config.kv_dir(),
            config.rocksdb_config.clone(),
        )?);
        let driver = IoDriver::with_default_portable()?;
        Self::open_with_kv(config, kv, driver).await
    }
}

impl<K: KvEngine> StorageTarget<K> {
    /// Opens a `StorageTarget` over an arbitrary [`KvEngine`] (`RocksDbEngine` or `MemoryEngine`)
    /// and explicit [`IoDriver`].
    pub async fn open_with_kv(
        config: StorageTargetConfig,
        kv: Arc<K>,
        driver: IoDriver,
    ) -> Result<Self> {
        config.validate()?;
        std::fs::create_dir_all(&config.root_dir)?;
        let layout = config.segment_layout()?;
        let pool = match driver.registered_pool() {
            Some(registered) => registered.clone(),
            None => AlignedBufferPool::new(config.buffer_pool_config)?,
        };
        let (meta_store, cfs) = ChunkMetaStore::initialize(&*kv).await?;
        let tiny_kv = TinyKvStore::new(cfs.tiny_kv);

        // 1. `< 2 ms` O(1) ephemeral_meta CF reset on startup (ADR-0005).
        let t_ephem = Instant::now();
        meta_store.reset_ephemeral_cf(&*kv).await?;
        let ephemeral_reset_duration = t_ephem.elapsed();

        // 2. `< 15 ms` SliceSegMeta recovery via bounded `scan_prefix(chunk_meta, b"seg_meta/")`.
        let t_recover = Instant::now();
        let all_seg_metas = meta_store.recover_all_seg_metas(&*kv).await?;
        let seg_meta_recovery_duration = t_recover.elapsed();
        let recovered_segments = all_seg_metas.len();

        let mut segs_by_slice: Vec<BTreeMap<u16, SliceSegMeta>> =
            vec![BTreeMap::new(); usize::from(config.virtual_slices)];
        for ((slice_id, seg_id), meta) in all_seg_metas {
            if let Some(bucket) = segs_by_slice.get_mut(usize::from(slice_id.0)) {
                bucket.insert(seg_id, meta);
            }
        }

        let initial_kv_sequence = kv.latest_sequence_number();
        let max_slabs = config.max_durable_slabs_per_slice();
        let cow_reserve = config.cow_reserve_slabs_per_slice();

        let mut slices = Vec::with_capacity(usize::from(config.virtual_slices));
        for (idx, recovered) in segs_by_slice.into_iter().enumerate() {
            let slice_id = SliceId(idx as u8);
            let worker_id = idx % config.workers;
            let persisted_seq = meta_store.load_slice_seq_watermark(&*kv, slice_id).await?;
            // Seed monotonic SliceSeq strictly above both `kv.latest_sequence_number()` and persisted watermark.
            let next_seq = persisted_seq.max(initial_kv_sequence).saturating_add(1);

            let allocator = SliceAllocator::recover_from_seg_metas(
                slice_id,
                layout,
                max_slabs,
                cow_reserve,
                recovered,
            )?;
            let ephemeral_ring = EphemeralFifoRing::new(slice_id, config.ephemeral_segment_bytes);

            let slice_state = SliceState {
                slice_id,
                next_seq,
                allocator,
                segments: BTreeMap::new(),
                ephemeral_ring,
                ephemeral_file: None,
                pending_reclaims: HashMap::new(),
                unit_owner_2m: HashMap::new(),
                unit_owner_256k: HashMap::new(),
                owners_hydrated: recovered_segments == 0,
            };

            slices.push(Arc::new(SliceRuntime {
                slice_id,
                worker_id,
                sync_state: Arc::new(SyncMutex::new(SliceEpochTable::default())),
                state: AsyncMutex::new(slice_state),
            }));
        }

        let zero_warmer = ProgressiveZeroWarmer::new(
            zulufs_common::SUBBLOCK_SIZE_BYTES,
            config.sync_data_on_write,
        );

        let shared = Arc::new(TargetShared {
            config,
            layout,
            kv,
            driver,
            pool,
            meta_store,
            tiny_kv,
            counters: TargetCounters::default(),
        });

        Ok(Self {
            shared,
            slices,
            recovery_stats: RecoveryStats {
                ephemeral_reset_duration,
                seg_meta_recovery_duration,
                recovered_segments,
                initial_kv_sequence,
            },
            zero_warmer,
        })
    }

    /// Returns the deterministic virtual [`SliceId`] owning `chunk_id`.
    #[inline]
    pub fn slice_for_chunk(&self, chunk_id: ChunkId) -> SliceId {
        chunk_id.virtual_slice(self.shared.config.virtual_slices)
    }

    /// Returns the deterministic virtual [`SliceId`] owning ephemeral `key`.
    #[inline]
    pub fn slice_for_ephemeral(&self, key: &EphemeralKey) -> SliceId {
        key.virtual_slice(self.shared.config.virtual_slices)
    }

    /// Returns the runtime worker index (`0..workers`) exclusively owning `slice_id` (`M:1`).
    #[inline]
    pub fn worker_for_slice(&self, slice_id: SliceId) -> usize {
        self.slices[usize::from(slice_id.0)].worker_id
    }

    #[inline]
    fn slice_runtime(&self, slice_id: SliceId) -> Result<&Arc<SliceRuntime>> {
        self.slices.get(usize::from(slice_id.0)).ok_or_else(|| {
            ZulufsError::InvalidArgument(format!("slice_id {:?} out of range", slice_id))
        })
    }

    /// Performs a durable write (supporting write-once `v==1` `TinyKV`, `v>=2` promotion to
    /// `256 KiB` / `2 MiB` / `64 MiB`, `O(1)` `64M -> 32x2M` demotion, and `Shadow Slot` CoW).
    pub async fn write_durable(&self, req: DurableWriteReq) -> Result<DurableWriteResp> {
        let slice = self.slice_runtime(self.slice_for_chunk(req.chunk_id))?;
        slice_write::write_durable(&self.shared, slice, req).await
    }

    /// Commits a previously staged `Dirty(version)` write to `Clean(version)`.
    pub async fn commit_clean_chunk(
        &self,
        chunk_id: ChunkId,
        version: ChunkVersion,
    ) -> Result<LocalChunkMeta> {
        let slice = self.slice_runtime(self.slice_for_chunk(chunk_id))?;
        slice_write::commit_clean_chunk(&self.shared, slice, chunk_id, version).await
    }

    /// Returns the shared pre-registered [`AlignedBufferPool`] owned by this `StorageTarget`.
    #[inline]
    pub fn pool(&self) -> &AlignedBufferPool {
        &self.shared.pool
    }

    /// Reads `[req.offset, req.offset + req.len)` from committed `Clean(v)` data of `req.chunk_id`.
    pub async fn read_range(&self, req: ReadRangeReq) -> Result<ReadRangeResp> {
        self.read_range_fenced(req, 0).await
    }

    /// Reads `[req.offset, req.offset + req.len)` while treating any local chunk with
    /// `meta.truncate_seq < min_valid_truncate_seq` as an empty pre-truncate zero-hole (`ADR-0009`).
    pub async fn read_range_fenced(
        &self,
        req: ReadRangeReq,
        min_valid_truncate_seq: u32,
    ) -> Result<ReadRangeResp> {
        let slice = self.slice_runtime(self.slice_for_chunk(req.chunk_id))?;
        slice_read::read_range(&self.shared, slice, req, min_valid_truncate_seq).await
    }

    /// Deletes a durable chunk, freeing its slots / `TinyKV` version once `active_dma_pins == 0`.
    pub async fn delete_chunk(&self, chunk_id: ChunkId) -> Result<bool> {
        self.delete_chunk_if_seq_lt(chunk_id, None).await
    }

    /// Atomically deletes `chunk_id` inside `slice.state.lock()` ONLY when
    /// `meta.truncate_seq < cutoff_truncate_seq` (or unconditionally if `None`).
    pub async fn delete_chunk_if_seq_lt(
        &self,
        chunk_id: ChunkId,
        cutoff_truncate_seq: Option<u32>,
    ) -> Result<bool> {
        let slice = self.slice_runtime(self.slice_for_chunk(chunk_id))?;
        slice_ops::delete_chunk_if_seq_lt(&self.shared, slice, chunk_id, cutoff_truncate_seq).await
    }

    /// Marks `chunk_id` with `CHUNK_STATE_REDIRECTED_TOMBSTONE` pointing to `new_chain_id`.
    pub async fn tombstone_redirected_chunk(
        &self,
        chunk_id: ChunkId,
        new_chain_id: ChainId,
        freeze_only: bool,
    ) -> Result<()> {
        let slice = self.slice_runtime(self.slice_for_chunk(chunk_id))?;
        slice_ops::tombstone_redirected_chunk(
            &self.shared,
            slice,
            chunk_id,
            new_chain_id,
            freeze_only,
        )
        .await
    }

    /// Shrinks a durable chunk via single-`4 KiB`-sector `DIO_OVERWRITE` zeroing (no hole punching).
    pub async fn truncate_chunk(&self, req: TruncateChunkReq) -> Result<TruncateChunkResp> {
        let slice = self.slice_runtime(self.slice_for_chunk(req.chunk_id))?;
        slice_ops::truncate_chunk(&self.shared, slice, req).await
    }

    /// Writes an `Ephemeral1NoFsync` block into the `4 KiB`-aligned FIFO spill ring (`xxh3_64`).
    pub async fn write_ephemeral(&self, req: EphemeralWriteReq) -> Result<EphemeralWriteResp> {
        let slice = self.slice_runtime(self.slice_for_ephemeral(&req.key))?;
        slice_read::write_ephemeral(&self.shared, slice, req).await
    }

    /// Reads an `Ephemeral1NoFsync` block with whole-block `xxh3_64` anti-`NaN` verification.
    pub async fn read_ephemeral(&self, req: EphemeralReadReq) -> Result<EphemeralReadOutcome> {
        let slice = self.slice_runtime(self.slice_for_ephemeral(&req.key))?;
        slice_read::read_ephemeral(&self.shared, slice, req).await
    }

    /// Acquires an epoch-verified [`ChunkDmaReadLease`] (`active_dma_pins += 1`) on `chunk_id`.
    pub async fn acquire_dma_read_lease(
        &self,
        chunk_id: ChunkId,
    ) -> Result<(LocalChunkMeta, ChunkDmaReadLease)> {
        let slice = self.slice_runtime(self.slice_for_chunk(chunk_id))?;
        slice_read::acquire_epoch_verified_meta_and_pin(&self.shared, slice, chunk_id).await
    }

    /// Drains all deferred slot / `TinyKV` reclaims across all slices whose `active_dma_pins == 0`.
    pub async fn reap_all_unpinned_reclaims(&self) -> Result<usize> {
        let mut total = 0usize;
        for slice in &self.slices {
            let mut st = slice.state.lock().await;
            total += self.shared.reap_unpinned_in_slice(slice, &mut st).await?;
        }
        Ok(total)
    }

    /// Drives one idle progressive physical zero-warming step on `slice_id` up to `budget_bytes`.
    pub async fn drive_zero_warm_step(
        &self,
        slice_id: SliceId,
        budget_bytes: u64,
    ) -> Result<ZeroWarmStepReport> {
        let slice = self.slice_runtime(slice_id)?;
        let mut st = slice.state.lock().await;
        let seg_ids: Vec<u16> = st.allocator.segments().keys().copied().collect();
        let mut remaining = budget_bytes;
        let mut report = ZeroWarmStepReport::default();

        for seg_id in seg_ids {
            if remaining == 0 {
                break;
            }
            let seg = self.shared.get_or_open_segment(&mut st, seg_id).await?;
            let warmed = self
                .zero_warmer
                .warm_segment_step(
                    &*self.shared.kv,
                    &self.shared.meta_store,
                    &self.shared.pool,
                    &mut st.allocator,
                    &seg,
                    remaining,
                    self.shared.config.sync_wal,
                )
                .await?;
            if warmed > 0 {
                report.bytes_warmed += warmed;
                report.segments_advanced += 1;
                remaining = remaining.saturating_sub(warmed);
            }
        }
        Ok(report)
    }

    /// Runs Layer-4 `popcount <= 3` sparse-slab idle evacuation across all slices up to `max_slabs`.
    pub async fn evacuate_sparse_slabs_step(&self, max_slabs: usize) -> Result<EvacuationReport> {
        let mut total = EvacuationReport::default();
        let mut remaining = max_slabs;
        for slice in &self.slices {
            if remaining == 0 {
                break;
            }
            let r =
                slice_ops::evacuate_sparse_slabs_in_slice(&self.shared, slice, remaining).await?;
            total.slabs_reclaimed += r.slabs_reclaimed;
            total.units_relocated += r.units_relocated;
            total.slabs_skipped_pinned += r.slabs_skipped_pinned;
            remaining = remaining.saturating_sub(r.slabs_reclaimed);
        }
        Ok(total)
    }

    /// Online bitmap verification cross-checking every slice's recovered `SliceSegMeta` bitmaps
    /// against all persisted `LocalChunkMeta` records (and any currently pinned pending reclaims).
    pub async fn verify_bitmaps_online(&self) -> Result<BitmapVerifyReport> {
        let all_chunks = self
            .shared
            .meta_store
            .scan_all_chunk_metas(&*self.shared.kv)
            .await?;

        let mut expected: BTreeMap<(SliceId, u16), SliceSegMeta> = BTreeMap::new();
        for (cid, meta) in &all_chunks {
            let sid = SliceId(meta.slice_id);
            apply_chunk_bits(&mut expected, sid, meta)?;
            let _ = cid;
        }

        // Also account for slots still pinned by live DMA leases (not yet reaped).
        for slice in &self.slices {
            let st = slice.state.lock().await;
            for items in st.pending_reclaims.values() {
                for item in items {
                    match *item {
                        PendingReclaim::SubSlot256K {
                            segment_id,
                            subslot_256k,
                        } => {
                            mark_seg_delta(
                                &mut expected,
                                slice.slice_id,
                                segment_id,
                                SliceSegMetaDelta::SetBit256K(subslot_256k),
                            )?;
                            mark_seg_delta(
                                &mut expected,
                                slice.slice_id,
                                segment_id,
                                SliceSegMetaDelta::SetBit2M(u32::from(carrier_unit_2m_of_256k(
                                    subslot_256k,
                                ))),
                            )?;
                        }
                        PendingReclaim::Unit2M {
                            segment_id,
                            unit_2m,
                        } => {
                            mark_seg_delta(
                                &mut expected,
                                slice.slice_id,
                                segment_id,
                                SliceSegMetaDelta::SetBit2M(u32::from(unit_2m)),
                            )?;
                        }
                        PendingReclaim::Large64M {
                            segment_id,
                            slab_idx,
                        } => {
                            mark_seg_delta(
                                &mut expected,
                                slice.slice_id,
                                segment_id,
                                SliceSegMetaDelta::SetBit64M(u32::from(slab_idx)),
                            )?;
                        }
                        PendingReclaim::TinyKvVersion { .. } => {}
                    }
                }
            }
        }

        let mut report = BitmapVerifyReport {
            chunks_checked: all_chunks.len(),
            segments_checked: 0,
            mismatches: Vec::new(),
        };

        for slice in &self.slices {
            let st = slice.state.lock().await;
            for (&seg_id, seg_st) in st.allocator.segments() {
                report.segments_checked += 1;
                let exp = expected
                    .get(&(slice.slice_id, seg_id))
                    .cloned()
                    .unwrap_or_else(|| {
                        SliceSegMeta::new(u32::from(seg_id), zulufs_common::SegmentRole::Durable)
                    });
                if seg_st.meta.bitmap_64m != exp.bitmap_64m {
                    report.mismatches.push(format!(
                        "slice {:?} seg {seg_id}: bitmap_64m mismatch",
                        slice.slice_id
                    ));
                }
                if seg_st.meta.bitmap_2m != exp.bitmap_2m {
                    report.mismatches.push(format!(
                        "slice {:?} seg {seg_id}: bitmap_2m mismatch",
                        slice.slice_id
                    ));
                }
                if seg_st.meta.bitmap_256k != exp.bitmap_256k {
                    report.mismatches.push(format!(
                        "slice {:?} seg {seg_id}: bitmap_256k mismatch",
                        slice.slice_id
                    ));
                }
            }
        }

        Ok(report)
    }

    /// Returns startup recovery stats.
    #[inline]
    pub const fn recovery_stats(&self) -> RecoveryStats {
        self.recovery_stats
    }

    /// Returns capacity/worker stats for a specific virtual slice.
    pub async fn slice_stats(&self, slice_id: SliceId) -> Result<SliceStats> {
        let slice = self.slice_runtime(slice_id)?;
        let st = slice.state.lock().await;
        let active_dirty = slice.sync_state.lock().active_dirty.len();
        let pending_reclaims = st.pending_reclaims.values().map(Vec::len).sum();
        Ok(SliceStats {
            slice_id,
            worker_id: slice.worker_id,
            next_seq: st.next_seq,
            active_dirty_chunks: active_dirty,
            pending_reclaims,
            allocator: st.allocator.stats(),
        })
    }

    /// Returns aggregate operational metrics across all virtual slices and open segments.
    pub async fn metrics(&self) -> TargetMetrics {
        let mut data_disk_reads = 0u64;
        let mut crc_header_disk_reads = 0u64;
        let mut data_disk_writes = 0u64;
        let mut crc_header_disk_writes = 0u64;
        let mut pending_reclaims_total = 0usize;

        for slice in &self.slices {
            let st = slice.state.lock().await;
            pending_reclaims_total += st.pending_reclaims.values().map(Vec::len).sum::<usize>();
            for seg in st.segments.values() {
                let c = seg.counters();
                data_disk_reads += c.data_reads.load(Ordering::Relaxed);
                crc_header_disk_reads += c.crc_header_reads.load(Ordering::Relaxed);
                data_disk_writes += c.data_writes.load(Ordering::Relaxed);
                crc_header_disk_writes += c.crc_header_writes.load(Ordering::Relaxed);
            }
        }

        TargetMetrics {
            tiny_kv_writes_v1: self.shared.tiny_kv.writes_v1(),
            tiny_kv_reads: self.shared.tiny_kv.reads(),
            tiny_kv_deletes: self.shared.tiny_kv.deletes(),
            durable_writes: self.shared.counters.durable_writes.load(Ordering::Relaxed),
            durable_reads: self.shared.counters.durable_reads.load(Ordering::Relaxed),
            ephemeral_writes: self
                .shared
                .counters
                .ephemeral_writes
                .load(Ordering::Relaxed),
            ephemeral_reads: self.shared.counters.ephemeral_reads.load(Ordering::Relaxed),
            ephemeral_digest_mismatches: self
                .shared
                .counters
                .ephemeral_digest_mismatches
                .load(Ordering::Relaxed),
            truncate_sector_overwrites: self
                .shared
                .counters
                .truncate_sector_overwrites
                .load(Ordering::Relaxed),
            cold_sst_epoch_conflicts: self
                .shared
                .counters
                .cold_sst_epoch_conflicts
                .load(Ordering::Relaxed),
            data_disk_reads,
            crc_header_disk_reads,
            data_disk_writes,
            crc_header_disk_writes,
            pending_reclaims_total,
        }
    }

    #[inline]
    pub fn config(&self) -> &StorageTargetConfig {
        &self.shared.config
    }

    #[inline]
    pub fn kv(&self) -> &Arc<K> {
        &self.shared.kv
    }

    #[inline]
    pub fn tiny_kv_store(&self) -> &TinyKvStore {
        &self.shared.tiny_kv
    }

    #[inline]
    pub fn meta_store(&self) -> &ChunkMetaStore {
        &self.shared.meta_store
    }
}

fn mark_seg_delta(
    expected: &mut BTreeMap<(SliceId, u16), SliceSegMeta>,
    sid: SliceId,
    seg_id: u16,
    delta: SliceSegMetaDelta,
) -> Result<()> {
    let seg = expected.entry((sid, seg_id)).or_insert_with(|| {
        SliceSegMeta::new(u32::from(seg_id), zulufs_common::SegmentRole::Durable)
    });
    seg.apply_delta(delta)
}

fn apply_chunk_bits(
    expected: &mut BTreeMap<(SliceId, u16), SliceSegMeta>,
    sid: SliceId,
    meta: &LocalChunkMeta,
) -> Result<()> {
    let mut mark_slot = |tier: SlotTier,
                         single: Option<zulufs_common::PhysicalSlotAddr>,
                         runs: &[zulufs_common::ExtentRun]|
     -> Result<()> {
        match tier {
            SlotTier::SubSlot256K => {
                if let Some(a) = single {
                    mark_seg_delta(
                        expected,
                        sid,
                        a.segment_id,
                        SliceSegMetaDelta::SetBit256K(a.unit_index),
                    )?;
                    mark_seg_delta(
                        expected,
                        sid,
                        a.segment_id,
                        SliceSegMetaDelta::SetBit2M(a.unit_index / SUBSLOTS_256K_PER_UNIT),
                    )?;
                }
            }
            SlotTier::Medium2M => {
                for run in runs {
                    for i in 0..run.subblock_count {
                        mark_seg_delta(
                            expected,
                            sid,
                            run.segment_id,
                            SliceSegMetaDelta::SetBit2M(
                                u32::from(run.start_2m_unit) + u32::from(i),
                            ),
                        )?;
                    }
                }
            }
            SlotTier::Large64M => {
                if let Some(a) = single {
                    mark_seg_delta(
                        expected,
                        sid,
                        a.segment_id,
                        SliceSegMetaDelta::SetBit64M(a.unit_index),
                    )?;
                }
            }
            _ => {}
        }
        Ok(())
    };

    mark_slot(meta.tier, meta.single_slot_addr, &meta.extent_runs)?;
    if let Some(shadow) = &meta.shadow_desc {
        mark_slot(
            shadow.shadow_tier,
            shadow.shadow_single_addr,
            &shadow.shadow_extent_runs,
        )?;
    }
    Ok(())
}
