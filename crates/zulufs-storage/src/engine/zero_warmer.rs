//! Background idle-time `ProgressiveZeroWarmer` advancing each durable segment's
//! `zero_warmed_frontier` via physical zero `WriteFixed` + `AdvanceZeroFrontier` `SliceSegMeta`
//! delta persistence (eliminating XFS unwritten-extent `XFS_ILOCK_EXCL` conversion stalls).

use zulufs_common::{CRC_BLOCK_SIZE_BYTES, Result, SUBBLOCK_SIZE_BYTES, crc32c_block_4k};
use zulufs_io::{AlignedBufferPool, BufClass, HopChannel};
use zulufs_kv::{KvEngine, SliceSegMetaDelta};

use crate::engine::meta_store::ChunkMetaStore;
use crate::engine::segment::SegmentFile;
use crate::engine::slot_allocator::SliceAllocator;

/// Summary returned by a single [`ProgressiveZeroWarmer::drive_zero_warm_step`] call.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ZeroWarmStepReport {
    pub bytes_warmed: u64,
    pub segments_advanced: usize,
}

/// Stateless/configurable progressive physical zero-warming driver (`ADR-0002`).
#[derive(Debug, Clone, Copy)]
pub struct ProgressiveZeroWarmer {
    /// Maximum chunk size written per single `DirectFile::write_fixed` call (`<= 2 MiB`).
    pub step_granularity_bytes: usize,
    /// Whether to call `sync_data` after warming a segment chunk.
    pub sync_data: bool,
}

impl Default for ProgressiveZeroWarmer {
    fn default() -> Self {
        Self {
            step_granularity_bytes: SUBBLOCK_SIZE_BYTES,
            sync_data: false,
        }
    }
}

impl ProgressiveZeroWarmer {
    /// Creates a warmer with custom step granularity (`4 KiB..=2 MiB`, `4 KiB`-aligned).
    pub fn new(step_granularity_bytes: usize, sync_data: bool) -> Self {
        let clamped = step_granularity_bytes
            .clamp(CRC_BLOCK_SIZE_BYTES, SUBBLOCK_SIZE_BYTES)
            .next_multiple_of(CRC_BLOCK_SIZE_BYTES)
            .min(SUBBLOCK_SIZE_BYTES);
        Self {
            step_granularity_bytes: clamped,
            sync_data,
        }
    }

    /// Advances `zero_warmed_frontier` across one durable segment by up to `budget_bytes`,
    /// writing physical zeros via `SegmentFile::write_blocks_with_crcs` and persisting
    /// `SliceSegMetaDelta::AdvanceZeroFrontier` into `chunk_meta`.
    #[allow(clippy::too_many_arguments)]
    pub async fn warm_segment_step<K: KvEngine>(
        &self,
        kv: &K,
        meta_store: &ChunkMetaStore,
        pool: &AlignedBufferPool,
        allocator: &mut SliceAllocator,
        segment: &SegmentFile,
        budget_bytes: u64,
        sync_wal: bool,
    ) -> Result<u64> {
        if budget_bytes == 0 {
            return Ok(0);
        }
        let seg_id = segment.segment_id();
        let data_bytes = segment.layout().data_bytes;
        let current_frontier = match allocator.segments().get(&seg_id) {
            Some(st) => st.meta.zero_warmed_frontier,
            None => return Ok(0),
        };
        if current_frontier >= data_bytes {
            return Ok(0);
        }

        let remaining_in_seg = data_bytes - current_frontier;
        let target_bytes = budget_bytes.min(remaining_in_seg);
        let aligned_target = (target_bytes / CRC_BLOCK_SIZE_BYTES as u64)
            * CRC_BLOCK_SIZE_BYTES as u64;
        if aligned_target == 0 {
            return Ok(0);
        }

        let zero_crc = crc32c_block_4k(&[0u8; CRC_BLOCK_SIZE_BYTES]);
        let mut cursor = current_frontier;
        let mut warmed = 0u64;

        while cursor < data_bytes && warmed < aligned_target {
            let unit_2m = (cursor / SUBBLOCK_SIZE_BYTES as u64) as u32;
            let slab_idx = unit_2m / 32;
            let unit_end = (u64::from(unit_2m) + 1) * SUBBLOCK_SIZE_BYTES as u64;
            let is_allocated = allocator.segments().get(&seg_id).is_some_and(|st| {
                st.meta.is_bit_64m_set(slab_idx) || st.meta.is_bit_2m_set(unit_2m)
            });
            if is_allocated {
                // Already written by live chunk data: never overwrite live data; advance past it.
                cursor = unit_end.min(data_bytes);
                continue;
            }

            let chunk_len = ((aligned_target - warmed) as usize)
                .min(self.step_granularity_bytes)
                .min((unit_end - cursor) as usize);
            let buf_class = BufClass::for_len(chunk_len)?;
            let mut zbuf = pool.alloc(HopChannel::AdminBg, buf_class)?;
            zbuf[..chunk_len].fill(0);
            let zslice = zbuf.freeze_len(chunk_len)?;
            let crcs = vec![zero_crc; chunk_len / CRC_BLOCK_SIZE_BYTES];

            segment
                .write_blocks_with_crcs(
                    pool,
                    HopChannel::AdminBg,
                    cursor,
                    zslice,
                    &crcs,
                    self.sync_data,
                )
                .await?;

            cursor += chunk_len as u64;
            warmed += chunk_len as u64;
        }

        if cursor == current_frontier {
            return Ok(0);
        }

        // Persist monotonic `AdvanceZeroFrontier` delta in `chunk_meta`.
        let delta = SliceSegMetaDelta::AdvanceZeroFrontier(cursor);
        let mut batch = kv.write_batch();
        meta_store.stage_seg_meta_deltas(&mut batch, allocator.slice_id(), &[(seg_id, delta)]);
        kv.commit_batch(batch, sync_wal).await?;

        if let Some(st) = allocator.segment_mut(seg_id) {
            st.meta.apply_delta(delta)?;
        }

        Ok(warmed)
    }
}
