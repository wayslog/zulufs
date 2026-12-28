//! Layer-3 throttled `BackgroundScrubber` (`ADR-0002`, `ADR-0003`, `P1-5`, `R3 P2-1`):
//! - Point-in-time `RocksDB` snapshot (`export_cfs_snapshot`) bitmap verification accounting for
//!   `pre_reclaims ∪ reaped_during_scrub ∪ post_reclaims` (zero false positives under live DMA pins!).
//! - Throttled `4 KiB` segment `CRC32C` + `320 B` `TinyKV` header integrity sweep using `AdminBg`.
//! - Automatic silent bit-rot repair from healthy CRAQ peers via `repair_chunk_in_place_scoped`
//!   (preserving `committed_version`, `truncate_seq`, and `TinyKV v=1` tier).

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use zulufs_common::{
    CHUNK_STATE_DIRTY, CHUNK_STATE_REDIRECTED_TOMBSTONE, ChainId, ChunkId, ChunkVersion,
    LocalChunkMeta, Result, SliceId, ZulufsError,
};
use zulufs_kv::{KvEngine, SliceSegMeta, SliceSegMetaDelta};

use crate::engine::meta_store::{
    CHUNK_META_PREFIX, DIRTY_SHADOW_PREFIX, DirtyShadowRecord, SEG_META_PREFIX,
    decode_chunk_meta_key, decode_seg_meta_key,
};
use crate::worker::slice_state::{PendingReclaim, carrier_unit_2m_of_256k};
use crate::worker::{
    BitmapVerifyReport, ReadRangeReq, StorageTarget, apply_chunk_bits, apply_slot_bits,
};

/// Result of one full `BackgroundScrubber` pass (snapshot bitmap check + CRC sweep & repair).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScrubReport {
    pub bitmap_report: BitmapVerifyReport,
    pub chunks_scrubbed: usize,
    pub corrupt_chunks_detected: usize,
    pub chunks_repaired: usize,
    pub repair_errors: Vec<String>,
}

/// Throttled L3 background scrubber operating strictly via `HopChannel::AdminBg`.
pub struct BackgroundScrubber<K: KvEngine> {
    target: Arc<StorageTarget<K>>,
    throttle_per_chunk: Duration,
}

impl<K: KvEngine> BackgroundScrubber<K> {
    pub fn new(target: Arc<StorageTarget<K>>, throttle_per_chunk: Duration) -> Self {
        Self {
            target,
            throttle_per_chunk,
        }
    }

    /// Executes point-in-time snapshot bitmap verification (`kv.export_cfs_snapshot`) verifying:
    /// 1. `expected_bits(chk/* ∪ dsh/*) ⊆ snapshot_seg_meta` (no live slot missing from bitmap)
    /// 2. `(snapshot_seg_meta \ expected_bits) ⊆ (pre_reclaims ∪ reaped_during_scrub ∪ post_reclaims)`
    ///    (no leaked orphaned slot, with ZERO false positives under concurrent live DMA pins & reaps!).
    pub async fn verify_snapshot_bitmaps(&self) -> Result<BitmapVerifyReport> {
        let _scrub_guard = self.target.acquire_scrub_lock().await;
        let cf_id = self.target.meta_store().cfs().chunk_meta;

        // Capture `pre_reclaims` and enable active `reaped_during_scrub` hook BEFORE snapshot.
        self.target.begin_scrub_reap_tracking();
        let pre_reclaims = self.target.snapshot_all_pending_reclaims().await;

        let snap_res = self.target.kv().export_cfs_snapshot(&[cf_id]);

        // Capture `post_reclaims` and stop `reaped_during_scrub` hook AFTER snapshot.
        let post_reclaims = self.target.snapshot_all_pending_reclaims().await;
        let reaped_during_scrub = self.target.end_scrub_reap_tracking();

        let snap_iter = snap_res.inspect_err(|e| self.target.inspect_local_io_error(e))?;
        let mut rows: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for rec_res in snap_iter {
            let rec = rec_res.inspect_err(|e| self.target.inspect_local_io_error(e))?;
            rows.push((rec.key.to_vec(), rec.value.to_vec()));
        }

        let mut snapshot_segs: BTreeMap<(SliceId, u16), SliceSegMeta> = BTreeMap::new();
        let mut expected_live: BTreeMap<(SliceId, u16), SliceSegMeta> = BTreeMap::new();
        let mut chunks_checked = 0usize;

        for (key, val) in &rows {
            if key.starts_with(SEG_META_PREFIX) {
                let (sid, seg_id) = decode_seg_meta_key(key)?;
                let meta = SliceSegMeta::decode(val)?;
                snapshot_segs.insert((sid, seg_id), meta);
            } else if key.starts_with(CHUNK_META_PREFIX) {
                let (_scoped, meta) = (decode_chunk_meta_key(key)?, LocalChunkMeta::decode(val)?);
                chunks_checked += 1;
                apply_chunk_bits(&mut expected_live, SliceId(meta.slice_id), &meta)?;
            } else if key.starts_with(DIRTY_SHADOW_PREFIX) {
                let dsh: DirtyShadowRecord = zulufs_common::decode_compact(val)?;
                apply_slot_bits(
                    &mut expected_live,
                    SliceId(dsh.slice_id),
                    dsh.tier,
                    dsh.single_slot_addr,
                    &dsh.extent_runs,
                )?;
            }
        }

        // Build upper-bound allowed bitmaps = expected_live ∪ pre_reclaims ∪ reaped_during_scrub ∪ post_reclaims.
        let mut allowed_upper = expected_live.clone();
        for (sid, item) in pre_reclaims
            .into_iter()
            .chain(reaped_during_scrub)
            .chain(post_reclaims)
        {
            apply_reclaim_bits(&mut allowed_upper, sid, &item)?;
        }

        let all_seg_keys: std::collections::BTreeSet<(SliceId, u16)> = snapshot_segs
            .keys()
            .copied()
            .chain(expected_live.keys().copied())
            .collect();

        let mut report = BitmapVerifyReport {
            chunks_checked,
            segments_checked: all_seg_keys.len(),
            mismatches: Vec::new(),
        };

        for (sid, seg_id) in all_seg_keys {
            let actual = snapshot_segs
                .get(&(sid, seg_id))
                .cloned()
                .unwrap_or_else(|| {
                    SliceSegMeta::new(u32::from(seg_id), zulufs_common::SegmentRole::Durable)
                });
            let live = expected_live
                .get(&(sid, seg_id))
                .cloned()
                .unwrap_or_else(|| {
                    SliceSegMeta::new(u32::from(seg_id), zulufs_common::SegmentRole::Durable)
                });
            let upper = allowed_upper
                .get(&(sid, seg_id))
                .cloned()
                .unwrap_or_else(|| {
                    SliceSegMeta::new(u32::from(seg_id), zulufs_common::SegmentRole::Durable)
                });

            if !is_subset_u64(&live.bitmap_64m, &actual.bitmap_64m)
                || !is_subset_u64(&actual.bitmap_64m, &upper.bitmap_64m)
            {
                report.mismatches.push(format!(
                    "snapshot slice {sid:?} seg {seg_id}: bitmap_64m mismatch"
                ));
            }
            if !is_subset_u64(&live.bitmap_2m, &actual.bitmap_2m)
                || !is_subset_u64(&actual.bitmap_2m, &upper.bitmap_2m)
            {
                report.mismatches.push(format!(
                    "snapshot slice {sid:?} seg {seg_id}: bitmap_2m mismatch"
                ));
            }
            if !is_subset_u64(&live.bitmap_256k, &actual.bitmap_256k)
                || !is_subset_u64(&actual.bitmap_256k, &upper.bitmap_256k)
            {
                report.mismatches.push(format!(
                    "snapshot slice {sid:?} seg {seg_id}: bitmap_256k mismatch"
                ));
            }
        }

        Ok(report)
    }

    /// Sweeps every clean chunk on this `StorageTarget`, verifying `4 KiB` segment `CRC32C`s and
    /// `320 B` `TinyKV` headers, and invokes `fetch_healthy_peer_bytes` -> `repair_chunk_in_place_scoped`
    /// whenever silent bit-rot (`ChecksumMismatch`) is detected!
    pub async fn run_full_scrub<F, Fut>(
        &self,
        mut fetch_healthy_peer_bytes: F,
    ) -> Result<ScrubReport>
    where
        F: FnMut(ChainId, ChunkId, ChunkVersion, u32) -> Fut,
        Fut: Future<Output = Result<Vec<u8>>>,
    {
        let bitmap_report = self.verify_snapshot_bitmaps().await?;
        let all_chunks = self
            .target
            .meta_store()
            .scan_all_chunk_metas(&**self.target.kv())
            .await?;

        let mut report = ScrubReport {
            bitmap_report,
            chunks_scrubbed: 0,
            corrupt_chunks_detected: 0,
            chunks_repaired: 0,
            repair_errors: Vec::new(),
        };

        for ((chain_id, chunk_id), meta) in all_chunks {
            if (meta.state_flags & (CHUNK_STATE_DIRTY | CHUNK_STATE_REDIRECTED_TOMBSTONE)) != 0
                || meta.committed_version == ChunkVersion::ZERO
                || meta.logical_byte_len == 0
            {
                continue;
            }
            report.chunks_scrubbed += 1;

            let read_res = self
                .target
                .read_range_with_hop_scoped(
                    chain_id,
                    ReadRangeReq {
                        chunk_id,
                        offset: 0,
                        len: meta.logical_byte_len,
                    },
                    meta.truncate_seq,
                    zulufs_io::HopChannel::AdminBg,
                )
                .await;

            if let Err(ZulufsError::ChecksumMismatch { .. }) = read_res {
                report.corrupt_chunks_detected += 1;
                match fetch_healthy_peer_bytes(
                    chain_id,
                    chunk_id,
                    meta.committed_version,
                    meta.logical_byte_len,
                )
                .await
                {
                    Ok(verified_bytes) => {
                        match self
                            .target
                            .repair_chunk_in_place_scoped(
                                chain_id,
                                chunk_id,
                                meta.committed_version,
                                &verified_bytes,
                            )
                            .await
                        {
                            Ok(true) => report.chunks_repaired += 1,
                            Ok(false) => {}
                            Err(e) => report
                                .repair_errors
                                .push(format!("{chain_id:?}/{chunk_id:?}: {e}")),
                        }
                    }
                    Err(e) => report
                        .repair_errors
                        .push(format!("peer fetch {chain_id:?}/{chunk_id:?}: {e}")),
                }
            }

            if !self.throttle_per_chunk.is_zero() {
                tokio::time::sleep(self.throttle_per_chunk).await;
            }
        }

        Ok(report)
    }
}

fn is_subset_u64(sub: &[u64], sup: &[u64]) -> bool {
    sub.iter().zip(sup.iter()).all(|(&a, &b)| (a & !b) == 0)
}

fn apply_reclaim_bits(
    map: &mut BTreeMap<(SliceId, u16), SliceSegMeta>,
    sid: SliceId,
    item: &PendingReclaim,
) -> Result<()> {
    match *item {
        PendingReclaim::SubSlot256K {
            segment_id,
            subslot_256k,
        } => {
            let seg = map.entry((sid, segment_id)).or_insert_with(|| {
                SliceSegMeta::new(u32::from(segment_id), zulufs_common::SegmentRole::Durable)
            });
            seg.apply_delta(SliceSegMetaDelta::SetBit256K(subslot_256k))?;
            seg.apply_delta(SliceSegMetaDelta::SetBit2M(u32::from(
                carrier_unit_2m_of_256k(subslot_256k),
            )))?;
        }
        PendingReclaim::Unit2M {
            segment_id,
            unit_2m,
        } => {
            let seg = map.entry((sid, segment_id)).or_insert_with(|| {
                SliceSegMeta::new(u32::from(segment_id), zulufs_common::SegmentRole::Durable)
            });
            seg.apply_delta(SliceSegMetaDelta::SetBit2M(u32::from(unit_2m)))?;
        }
        PendingReclaim::Large64M {
            segment_id,
            slab_idx,
        } => {
            let seg = map.entry((sid, segment_id)).or_insert_with(|| {
                SliceSegMeta::new(u32::from(segment_id), zulufs_common::SegmentRole::Durable)
            });
            seg.apply_delta(SliceSegMetaDelta::SetBit64M(u32::from(slab_idx)))?;
        }
        PendingReclaim::TinyKvVersion { .. } => {}
    }
    Ok(())
}
