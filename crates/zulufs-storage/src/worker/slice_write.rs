//! Durable write path: write-once `v == 1` `TinyKV`, `v >= 2` in-place promotion, `256K/2M/64M`
//! growth, `O(1)` `64M -> 32x2M` demotion, parallel disjoint `2 MiB` sub-block NVMe I/O (pre-release
//! `NewlyCreatedSegment` commit + lock-released NVMe data+CRC I/O + post-lock `LocalChunkMeta`
//! re-read), multi-version `dsh/` shadows keeping exact `64 B` `LocalChunkMeta`, strict ascending
//! prefix-complete `CommitClean` on `Head`/`Mid`/`Tail`, and in-place bit-rot repair (`ADR-0002`,
//! `ADR-0003`, `ADR-0012`).

use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use zulufs_common::{
    CHUNK_SIZE_BYTES, CHUNK_STATE_CLEAN, CHUNK_STATE_DIRTY, CHUNK_STATE_REDIRECTED_TOMBSTONE,
    CHUNK_STATE_WRITE_FROZEN, CRC_BLOCK_SIZE_BYTES, ChainId, ChainMutationEntry, ChainMutationKind,
    ChunkId, ChunkVersion, DirtyOpKind, LocalChunkMeta, PhysicalSlotAddr, Result,
    SUBBLOCK_SIZE_BYTES, SUBBLOCKS_PER_CHUNK, SUBSLOT_256K_BYTES, SliceSeq, SlotTier,
    TINY_KV_MAX_BYTES, ZulufsError, compute_subblock_crc_vec,
};
use zulufs_io::{BufClass, FixedBufSlice, HopChannel};
use zulufs_kv::{KvEngine, SliceSegMetaDelta};

use crate::engine::meta_store::{DirtyShadowRecord, PendingDirtyEntry};
use crate::engine::segment::{SegmentFile, alloc_with_backpressure};
use crate::engine::slot_allocator::{
    AllocIntent, Large64MAlloc, NewlyCreatedSegment, UNITS_2M_PER_SLAB, coalesce_extent_runs,
    expand_extent_runs,
};
use crate::worker::slice_ops::apply_truncate_in_batch;
use crate::worker::slice_state::{
    LocalSlice, PendingReclaim, SliceState, WorkerIoEnv, align_up_4k, collect_meta_reclaims,
    collect_slot_reclaims, register_meta_owners, resolve_subblock_unit, slab_64m_data_offset,
    subblock_valid_len, subslot_256k_data_offset, touched_subblock_mask, unit_2m_data_offset,
    validate_chunk_range,
};
use crate::worker::types::{DurableWriteReq, DurableWriteResp};

/// Pre-allocated destination plan built under `slice.state.lock()` so NVMe I/O runs lock-free.
enum ShadowAllocPlan {
    SubSlot256K {
        addr: PhysicalSlotAddr,
        dest_seg: Arc<SegmentFile>,
    },
    Large64M {
        addr: PhysicalSlotAddr,
        dest_seg: Arc<SegmentFile>,
    },
    Medium2M {
        subblock_mask: u32,
        dest_slots: Vec<(usize, u16, u16, Arc<SegmentFile>)>,
    },
}

/// Post-NVMe `Head` version stamper invoked under `slice.state.lock()` strictly AFTER slot
/// allocation and NVMe I/O succeed so local `ENOSPC` / `EIO` leaves `0` version holes (`P0-2`).
pub(crate) type HeadVersionStamper =
    dyn Fn(ChunkVersion, u64) -> Result<(ChunkVersion, ChunkVersion)> + Send + Sync;

/// Cancel-safe RAII rollback guard for tentative Phase 2a/2b allocator bits and newly created
/// segment handles across any `.await` cancellation or early error return (`B-P2-4`).
struct TentativeAllocGuard {
    slice: Rc<LocalSlice>,
    seg_deltas: Vec<(u16, zulufs_kv::SliceSegMetaDelta)>,
    new_segments: Vec<NewlyCreatedSegment>,
}

impl Drop for TentativeAllocGuard {
    fn drop(&mut self) {
        if self.seg_deltas.is_empty() && self.new_segments.is_empty() {
            return;
        }
        let deltas = std::mem::take(&mut self.seg_deltas);
        let new_segs = std::mem::take(&mut self.new_segments);
        let slice = Rc::clone(&self.slice);
        if let Some(mut state) = slice.state.try_lock() {
            state.allocator.rollback_tentative_alloc(&deltas, &new_segs);
            for ns in &new_segs {
                state.segments.remove(&ns.segment_id);
            }
            slice.refresh_cached_free(&state);
        } else {
            tokio::task::spawn_local(async move {
                let mut state = slice.state.lock().await;
                state.allocator.rollback_tentative_alloc(&deltas, &new_segs);
                for ns in &new_segs {
                    state.segments.remove(&ns.segment_id);
                }
                slice.refresh_cached_free(&state);
            });
        }
    }
}

/// Persists a durable write (and commits immediately when `req.commit_immediately == true`).
/// Returns `(DurableWriteResp, prev_version)` so `Head` knows the exact stamped predecessor version.
pub(crate) async fn write_durable_inner<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &Rc<LocalSlice>,
    req: DurableWriteReq,
    head_stamper: Option<&HeadVersionStamper>,
    pinned_data: Option<FixedBufSlice>,
    retain_pinned_for_caller: bool,
) -> Result<(
    DurableWriteResp,
    ChunkVersion,
    bytes::Bytes,
    Option<FixedBufSlice>,
)> {
    let raw_write_end = validate_chunk_range(req.offset, req.data.len())?;
    let write_end = if req.data.is_empty() {
        0
    } else {
        raw_write_end
    };
    req.checksums.verify(req.offset, &req.data)?;
    if req.truncate_seq < req.min_valid_truncate_seq {
        return Err(ZulufsError::StaleTruncateSeq {
            expected_min: req.min_valid_truncate_seq,
            actual: req.truncate_seq,
        });
    }

    let chain_id = req.chain_id;
    let chunk_id = req.chunk_id;
    let scoped = (chain_id, chunk_id);
    let hop = req.hop_channel;

    shared.tick_worker(slice.worker_id);
    shared
        .clog_tracker
        .ensure_chain_recovered(&*shared.kv, &shared.meta_store, chain_id)
        .await?;

    // ADR-0001 / ADR-0010: bump mutation epoch synchronously BEFORE the first `.await`.
    slice.sync_state.lock().bump_epoch(scoped);

    // Declare BEFORE acquiring `slice.state` so Rust drops `state` first on future cancellation,
    // allowing `TentativeAllocGuard::drop` to acquire `slice.state.try_lock()` synchronously.
    let mut tentative_guard = TentativeAllocGuard {
        slice: Rc::clone(slice),
        seg_deltas: Vec::new(),
        new_segments: Vec::new(),
    };

    // Phase 1: Acquire slice lock, validate fences, allocate slots, persist NewlyCreatedSegment
    // base `Put`s BEFORE releasing lock for parallel NVMe I/O (`P0-1`).
    let mut state = slice.state.lock().await;
    shared.reap_unpinned_in_slice(slice, &mut state).await?;

    let raw_prior_meta = shared
        .meta_store
        .get_chunk_meta(&*shared.kv, chain_id, chunk_id)
        .await?;
    let existing_dsh = shared
        .meta_store
        .scan_dirty_shadows_for_chunk(&*shared.kv, chain_id, chunk_id)
        .await?;

    let mut superseded_reclaims: Vec<PendingReclaim> = Vec::new();
    let mut superseded_dsh_vers: Vec<ChunkVersion> = Vec::new();
    let mut active_existing_dsh: Vec<&DirtyShadowRecord> = Vec::new();
    for dsh in &existing_dsh {
        if dsh.truncate_seq < req.min_valid_truncate_seq {
            collect_dsh_reclaims(dsh, &mut superseded_reclaims);
            superseded_dsh_vers.push(dsh.version);
        } else {
            active_existing_dsh.push(dsh);
        }
    }

    let prior_meta = if let Some(m) = raw_prior_meta {
        if (m.state_flags & (CHUNK_STATE_REDIRECTED_TOMBSTONE | CHUNK_STATE_WRITE_FROZEN)) != 0 {
            let new_chain_id = shared
                .meta_store
                .get_redirect_hint(&*shared.kv, chain_id, chunk_id)
                .await?;
            return Err(ZulufsError::ChunkRedirectedRefreshMeta {
                chunk_id,
                new_chain_id,
            });
        }
        if req.truncate_seq < m.truncate_seq {
            return Err(ZulufsError::StaleTruncateSeq {
                expected_min: m.truncate_seq,
                actual: req.truncate_seq,
            });
        }
        if m.truncate_seq < req.min_valid_truncate_seq {
            superseded_reclaims.extend(collect_meta_reclaims(chain_id, chunk_id, &m));
            None
        } else if req.assigned_version.is_none()
            && head_stamper.is_none()
            && (m.state_flags & CHUNK_STATE_DIRTY) != 0
        {
            return Err(ZulufsError::InvalidArgument(format!(
                "chunk {chunk_id:?} already has uncommitted Dirty version {:?}",
                m.dirty_version
            )));
        } else {
            Some(m)
        }
    } else {
        None
    };

    let pre_stamped: Option<(ChunkVersion, ChunkVersion, u64)> = if head_stamper.is_some() {
        None
    } else {
        match req.assigned_version {
            Some((av, pv)) => {
                if state.next_seq <= av.seq.0 {
                    state.next_seq = av.seq.0.saturating_add(1);
                }
                Some((av, pv, state.next_seq.saturating_sub(1)))
            }
            None => {
                let new_seq = state.next_seq;
                state.next_seq = new_seq.saturating_add(1);
                let av = ChunkVersion::new(req.chain_epoch, SliceSeq(new_seq));
                let pv = prior_meta
                    .as_ref()
                    .map_or(ChunkVersion::ZERO, |m| m.committed_version);
                Some((av, pv, new_seq))
            }
        }
    };

    // Idempotent check: if this exact `new_ver` is already committed or staged in `dsh/`, return cleanly.
    if let Some((new_ver, prev_ver, _)) = pre_stamped {
        if let Some(ref pm) = prior_meta
            && pm.committed_version >= new_ver
            && req.assigned_version.is_some()
        {
            let (rb, rp) = if retain_pinned_for_caller {
                (req.data, pinned_data)
            } else {
                (bytes::Bytes::new(), None)
            };
            return Ok((
                DurableWriteResp {
                    chunk_id,
                    version: pm.committed_version,
                    tier: pm.tier,
                    logical_byte_len: pm.logical_byte_len,
                    committed: true,
                },
                prev_ver,
                rb,
                rp,
            ));
        }
        if active_existing_dsh.iter().any(|d| d.version == new_ver) {
            if req.commit_immediately {
                let final_meta = commit_clean_up_to_locked(
                    shared, slice, &mut state, chain_id, chunk_id, new_ver, hop,
                )
                .await?;
                let (rb, rp) = if retain_pinned_for_caller {
                    (req.data, pinned_data)
                } else {
                    (bytes::Bytes::new(), None)
                };
                return Ok((
                    DurableWriteResp {
                        chunk_id,
                        version: final_meta.committed_version,
                        tier: final_meta.tier,
                        logical_byte_len: final_meta.logical_byte_len,
                        committed: true,
                    },
                    prev_ver,
                    rb,
                    rp,
                ));
            }
            let d = active_existing_dsh
                .iter()
                .find(|d| d.version == new_ver)
                .expect("found");
            let (rb, rp) = if retain_pinned_for_caller {
                (req.data, pinned_data)
            } else {
                (bytes::Bytes::new(), None)
            };
            return Ok((
                DurableWriteResp {
                    chunk_id,
                    version: new_ver,
                    tier: d.tier,
                    logical_byte_len: d.new_logical_len,
                    committed: false,
                },
                prev_ver,
                rb,
                rp,
            ));
        }
    }

    // Branch 1: Strict write-once `v == 1` TinyKV fast path (`prior_meta.is_none()`, no active `dsh`, `<= 64 KiB`).
    if prior_meta.is_none()
        && active_existing_dsh.is_empty()
        && (write_end as usize) <= TINY_KV_MAX_BYTES
    {
        let (new_ver, prev_ver, new_seq_watermark) = match pre_stamped {
            Some(triple) => triple,
            None => {
                let stamper = head_stamper.expect("head_stamper present");
                let alloc_seq = state.next_seq;
                let (av, pv) = stamper(ChunkVersion::ZERO, alloc_seq)?;
                if state.next_seq <= av.seq.0 {
                    state.next_seq = av.seq.0.saturating_add(1);
                }
                (av, pv, state.next_seq.saturating_sub(1))
            }
        };
        let mut payload = vec![0u8; write_end as usize];
        if !req.data.is_empty() {
            let off = req.offset as usize;
            payload[off..off + req.data.len()].copy_from_slice(&req.data);
        }

        let meta = LocalChunkMeta {
            committed_version: if req.commit_immediately {
                new_ver
            } else {
                ChunkVersion::ZERO
            },
            dirty_version: if req.commit_immediately {
                ChunkVersion::ZERO
            } else {
                new_ver
            },
            logical_byte_len: if req.commit_immediately { write_end } else { 0 },
            truncate_seq: req.truncate_seq,
            subblock_valid_bitmap: if req.commit_immediately && write_end > 0 {
                1
            } else {
                0
            },
            dirty_subblock_mask: if req.commit_immediately { 0 } else { 1 },
            tier: SlotTier::TinyKv,
            state_flags: if req.commit_immediately {
                CHUNK_STATE_CLEAN
            } else {
                CHUNK_STATE_DIRTY
            },
            slice_id: state.slice_id.0,
            extent_runs: Vec::new(),
            single_slot_addr: None,
            shadow_desc: None,
        };

        let mut batch = shared.kv.write_batch();
        shared.tiny_kv.stage_write_once_v1(
            &mut batch,
            chain_id,
            chunk_id,
            new_ver,
            req.truncate_seq,
            &payload,
        )?;
        for ver in &superseded_dsh_vers {
            shared
                .meta_store
                .stage_delete_dirty_shadow(&mut batch, chain_id, chunk_id, *ver);
            shared
                .meta_store
                .stage_delete_pending_dirty(&mut batch, chain_id, chunk_id, *ver);
        }
        let mut clog_seq_opt = None;
        if req.commit_immediately {
            let cseq = shared.clog_tracker.allocate(chain_id);
            let write_head = shared.clog_tracker.claim_clog_head_advance(chain_id, cseq);
            clog_seq_opt = Some(cseq);
            shared.meta_store.stage_put_clog_entry_monotonic(
                &mut batch,
                chain_id,
                &ChainMutationEntry {
                    seq: cseq,
                    chunk_id,
                    version: new_ver,
                    kind: ChainMutationKind::Upsert {
                        logical_byte_len: write_end,
                        truncate_seq: req.truncate_seq,
                    },
                },
                write_head,
            )?;
        } else {
            let dsh = DirtyShadowRecord {
                chain_id,
                chunk_id,
                slice_id: state.slice_id.0,
                op_kind: DirtyOpKind::Write,
                version: new_ver,
                prev_version: prev_ver,
                subblock_mask: 1,
                new_logical_len: write_end,
                truncate_seq: req.truncate_seq,
                min_valid_truncate_seq: req.min_valid_truncate_seq,
                tier: SlotTier::TinyKv,
                single_slot_addr: None,
                extent_runs: Vec::new(),
                tiny_kv_ver: Some(new_ver),
            };
            let pdirty = PendingDirtyEntry {
                chain_id,
                chunk_id,
                version: new_ver,
                prev_version: prev_ver,
                op_kind: DirtyOpKind::Write,
                expected_mask: 1,
                received_mask: 1,
                min_valid_truncate_seq: req.min_valid_truncate_seq,
                truncate_seq: req.truncate_seq,
                new_logical_len: write_end,
            };
            shared.meta_store.stage_put_dirty_shadow(&mut batch, &dsh)?;
            shared
                .meta_store
                .stage_put_pending_dirty(&mut batch, &pdirty)?;
        }
        shared
            .meta_store
            .stage_put_chunk_meta(&mut batch, chain_id, chunk_id, &meta)?;
        shared
            .meta_store
            .stage_slice_seq_watermark(&mut batch, state.slice_id, new_seq_watermark);
        if let Err(err) = shared.kv.commit_batch(batch, shared.config.sync_wal).await {
            if let Some(cseq) = clog_seq_opt {
                shared.clog_tracker.mark_aborted(chain_id, cseq);
            }
            return Err(err);
        }
        if let Some(cseq) = clog_seq_opt {
            shared.clog_tracker.mark_committed(chain_id, cseq);
        }

        {
            let mut sync = slice.sync_state.lock();
            if !req.commit_immediately {
                sync.active_dirty.insert(scoped, meta);
            } else {
                sync.active_dirty.remove(&scoped);
            }
            sync.bump_epoch(scoped);
        }
        if !superseded_reclaims.is_empty() {
            state
                .pending_reclaims
                .entry(scoped)
                .or_default()
                .extend(superseded_reclaims);
            shared.reap_unpinned_in_slice(slice, &mut state).await?;
        }
        slice.refresh_cached_free(&state);
        shared
            .counters
            .durable_writes
            .fetch_add(1, Ordering::Relaxed);
        let (rb, rp) = if retain_pinned_for_caller {
            (req.data, pinned_data)
        } else {
            (bytes::Bytes::new(), None)
        };
        return Ok((
            DurableWriteResp {
                chunk_id,
                version: new_ver,
                tier: SlotTier::TinyKv,
                logical_byte_len: write_end,
                committed: req.commit_immediately,
            },
            prev_ver,
            rb,
            rp,
        ));
    }

    // Branch 2: Physical Slots (`SubSlot256K` / `Medium2M` / `Large64M`).
    // Phase 2a (under `slice.state.lock()`): allocate slots, open segment handles, and commit
    // any `NewlyCreatedSegment` base `Put`s BEFORE releasing `slice.state.lock()` (`P0-1`).
    let old_len = prior_meta.as_ref().map_or(0, |m| m.logical_byte_len);
    let new_logical_len = old_len.max(write_end);
    let new_truncate_seq = prior_meta
        .as_ref()
        .map_or(req.truncate_seq, |m| m.truncate_seq.max(req.truncate_seq));

    let mut hydration_segs: HashMap<u16, Arc<SegmentFile>> = HashMap::new();

    let alloc_plan_res: Result<ShadowAllocPlan> = async {
        // Pre-open source segment handles for lock-free hydration if needed.
        if let Some(ref prev) = prior_meta {
            match prev.tier {
                SlotTier::SubSlot256K | SlotTier::Large64M => {
                    if let Some(addr) = prev.single_slot_addr {
                        let s = shared
                            .get_or_open_segment(&mut state, addr.segment_id, hop)
                            .await?;
                        hydration_segs.insert(addr.segment_id, s);
                    }
                }
                SlotTier::Medium2M => {
                    for run in &prev.extent_runs {
                        if let std::collections::hash_map::Entry::Vacant(v) =
                            hydration_segs.entry(run.segment_id)
                        {
                            let s = shared
                                .get_or_open_segment(&mut state, run.segment_id, hop)
                                .await?;
                            v.insert(s);
                        }
                    }
                }
                _ => {}
            }
        }

        if (new_logical_len as usize) <= SUBSLOT_256K_BYTES && active_existing_dsh.is_empty() {
            let intent = if prior_meta
                .as_ref()
                .is_some_and(|m| m.tier != SlotTier::Empty)
            {
                AllocIntent::CowTurnover
            } else {
                AllocIntent::NewChunk
            };
            let alloc = state.allocator.alloc_subslot_256k(intent)?;
            tentative_guard.seg_deltas.extend(alloc.deltas);
            tentative_guard.new_segments.extend(alloc.new_segments);
            let dest_seg = shared
                .get_or_open_segment(&mut state, alloc.addr.segment_id, hop)
                .await?;
            return Ok(ShadowAllocPlan::SubSlot256K {
                addr: alloc.addr,
                dest_seg,
            });
        }

        if req.offset == 0 && req.data.len() == CHUNK_SIZE_BYTES && active_existing_dsh.is_empty() {
            let intent = match prior_meta {
                Some(ref m) if m.tier == SlotTier::Large64M => AllocIntent::CowTurnover,
                _ => AllocIntent::NewChunk,
            };
            match state.allocator.alloc_large_64m(intent)? {
                Large64MAlloc::Contiguous {
                    addr,
                    deltas,
                    new_segments: ns,
                } => {
                    tentative_guard.seg_deltas.extend(deltas);
                    tentative_guard.new_segments.extend(ns);
                    let dest_seg = shared
                        .get_or_open_segment(&mut state, addr.segment_id, hop)
                        .await?;
                    return Ok(ShadowAllocPlan::Large64M { addr, dest_seg });
                }
                Large64MAlloc::ScatterGather {
                    runs,
                    deltas,
                    new_segments: ns,
                } => {
                    tentative_guard.seg_deltas.extend(deltas);
                    tentative_guard.new_segments.extend(ns);
                    let map = expand_extent_runs(&runs);
                    let mut dest_slots = Vec::with_capacity(SUBBLOCKS_PER_CHUNK);
                    for (sb, slot) in map.iter().enumerate() {
                        let (seg_id, unit_2m) = slot.expect("scatter-gather covers all 32");
                        let dest_seg = shared.get_or_open_segment(&mut state, seg_id, hop).await?;
                        dest_slots.push((sb, seg_id, unit_2m, dest_seg));
                    }
                    return Ok(ShadowAllocPlan::Medium2M {
                        subblock_mask: u32::MAX,
                        dest_slots,
                    });
                }
            }
        }

        // Composable Medium2M write / growth / 64M -> 32x2M CoW / concurrent 2 MiB sub-block pipeline.
        let mut subblock_mask = touched_subblock_mask(req.offset, req.data.len());
        if let Some(ref prev) = prior_meta {
            if matches!(prev.tier, SlotTier::TinyKv | SlotTier::SubSlot256K)
                && prev.logical_byte_len > 0
            {
                subblock_mask |= 1;
            }
            if matches!(prev.tier, SlotTier::Medium2M | SlotTier::Large64M)
                && prev.logical_byte_len > 0
            {
                let old_l = prev.logical_byte_len as usize;
                let old_last_sb = (old_l - 1) / SUBBLOCK_SIZE_BYTES;
                let old_rem = old_l % SUBBLOCK_SIZE_BYTES;
                let new_last_sb =
                    (new_logical_len as usize).saturating_sub(1) / SUBBLOCK_SIZE_BYTES;
                if old_rem != 0
                    && new_last_sb > old_last_sb
                    && (prev.subblock_valid_bitmap & (1u32 << old_last_sb)) != 0
                {
                    subblock_mask |= 1u32 << old_last_sb;
                }
            }
        }

        let mut dest_slots = Vec::new();
        for sb in 0..SUBBLOCKS_PER_CHUNK {
            if (subblock_mask & (1u32 << sb)) == 0 {
                continue;
            }
            let existed_before = prior_meta.as_ref().is_some_and(|m| {
                (m.subblock_valid_bitmap & (1u32 << sb)) != 0
                    || (sb == 0 && matches!(m.tier, SlotTier::TinyKv | SlotTier::SubSlot256K))
            });
            let intent = if existed_before {
                AllocIntent::CowTurnover
            } else {
                AllocIntent::NewChunk
            };
            let alloc = state.allocator.alloc_medium_2m_units(1, intent, None)?;
            tentative_guard.seg_deltas.extend(alloc.deltas);
            tentative_guard.new_segments.extend(alloc.new_segments);
            let (dest_seg_id, dest_unit_2m) = alloc.units[0];
            let dest_seg = shared
                .get_or_open_segment(&mut state, dest_seg_id, hop)
                .await?;
            dest_slots.push((sb, dest_seg_id, dest_unit_2m, dest_seg));
        }

        Ok(ShadowAllocPlan::Medium2M {
            subblock_mask,
            dest_slots,
        })
    }
    .await;

    let alloc_plan = match alloc_plan_res {
        Ok(p) => p,
        Err(err) => {
            let deltas = std::mem::take(&mut tentative_guard.seg_deltas);
            let new_segs = std::mem::take(&mut tentative_guard.new_segments);
            state.allocator.rollback_tentative_alloc(&deltas, &new_segs);
            for ns in &new_segs {
                state.segments.remove(&ns.segment_id);
            }
            slice.refresh_cached_free(&state);
            return Err(err);
        }
    };

    // P0-1: Commit any `NewlyCreatedSegment` base `Put`s BEFORE releasing `slice.state.lock()` so
    // sibling concurrent writers can safely allocate from those segments without late base-Put wipes!
    if !tentative_guard.new_segments.is_empty() {
        let mut init_batch = shared.kv.write_batch();
        for ns in &tentative_guard.new_segments {
            shared.meta_store.stage_put_seg_meta_base(
                &mut init_batch,
                state.slice_id,
                ns.segment_id,
                &ns.initial_meta,
            );
        }
        if let Err(err) = shared
            .kv
            .commit_batch(init_batch, shared.config.sync_wal)
            .await
        {
            let deltas = std::mem::take(&mut tentative_guard.seg_deltas);
            let new_segs = std::mem::take(&mut tentative_guard.new_segments);
            state.allocator.rollback_tentative_alloc(&deltas, &new_segs);
            for ns in &new_segs {
                state.segments.remove(&ns.segment_id);
            }
            slice.refresh_cached_free(&state);
            return Err(err);
        }
        tentative_guard.new_segments.clear();
    }

    let slice_id = state.slice_id;
    let prior_meta_snapshot = prior_meta.clone();
    // B-P0-2: Acquire a `ChunkDmaReadLease` BEFORE dropping `slice.state.lock()` whenever
    // Phase 2b will hydrate from `prior_meta_snapshot`, pinning `active_dma_pins > 0` so
    // concurrent sparse-slab evacuation or bit-rot repair can NEVER recycle source slots!
    let hydration_pin = if prior_meta_snapshot.is_some() {
        let counter = slice.sync_state.lock().pin_counter(scoped);
        Some(crate::worker::types::ChunkDmaReadLease::acquire(
            chain_id,
            chunk_id,
            counter,
            Arc::downgrade(&slice.sync_state),
        ))
    } else {
        None
    };
    // Release `slice.state.lock()` so disjoint `2 MiB` sub-block NVMe writes execute in parallel!
    // `tentative_guard` remains armed across Phase 2b/2c until `commit_batch` succeeds.
    drop(state);

    // Phase 2b (LOCK-FREE NVMe data + CRC I/O): hydrate + splice + write using `hop`.
    let (io_ver, io_prev) = pre_stamped
        .map(|(v, pv, _)| (v, pv))
        .unwrap_or((ChunkVersion::ZERO, ChunkVersion::ZERO));
    let io_res: Result<(DirtyShadowRecord, bytes::Bytes, Option<FixedBufSlice>)> =
        execute_shadow_nvme_io(
            shared,
            chain_id,
            chunk_id,
            slice_id,
            prior_meta_snapshot.as_ref(),
            &hydration_segs,
            alloc_plan,
            req.offset,
            req.data,
            pinned_data,
            new_logical_len,
            new_truncate_seq,
            req.min_valid_truncate_seq,
            io_ver,
            io_prev,
            hop,
            retain_pinned_for_caller,
        )
        .await;
    // Release hydration DMA pin now that NVMe hydration reads finished so Phase 2c can reap!
    drop(hydration_pin);

    // Phase 2c: Re-acquire `slice.state.lock()` while keeping `tentative_guard` ARMED until
    // `commit_batch` succeeds (or explicit rollback runs) so any early `?` or cancellation
    // across Phase 2c `.await` points rolls back tentative RAM bits cleanly (`R6 P1-1`)!
    let mut state = slice.state.lock().await;
    let (mut dsh, ret_bytes, ret_pinned) = match io_res {
        Ok(triple) => triple,
        Err(err) => {
            let deltas = std::mem::take(&mut tentative_guard.seg_deltas);
            state.allocator.rollback_tentative_alloc(&deltas, &[]);
            slice.refresh_cached_free(&state);
            return Err(err);
        }
    };

    // Re-read authoritative `LocalChunkMeta` & active `dsh/` under lock (`P0-1`, `B-P0-4`).
    let fresh_meta_opt = shared
        .meta_store
        .get_chunk_meta(&*shared.kv, chain_id, chunk_id)
        .await?;
    let fresh_dsh = shared
        .meta_store
        .scan_dirty_shadows_for_chunk(&*shared.kv, chain_id, chunk_id)
        .await?;

    // Re-validate fences against `fresh_meta_opt` before mutating state (`B-P0-4`, `B-P1-1`)!
    if let Some(ref fm) = fresh_meta_opt {
        if (fm.state_flags & (CHUNK_STATE_REDIRECTED_TOMBSTONE | CHUNK_STATE_WRITE_FROZEN)) != 0 {
            let deltas = std::mem::take(&mut tentative_guard.seg_deltas);
            state.allocator.rollback_tentative_alloc(&deltas, &[]);
            slice.refresh_cached_free(&state);
            let new_chain_id = shared
                .meta_store
                .get_redirect_hint(&*shared.kv, chain_id, chunk_id)
                .await?;
            return Err(ZulufsError::ChunkRedirectedRefreshMeta {
                chunk_id,
                new_chain_id,
            });
        }
        if req.truncate_seq < fm.truncate_seq {
            let deltas = std::mem::take(&mut tentative_guard.seg_deltas);
            state.allocator.rollback_tentative_alloc(&deltas, &[]);
            slice.refresh_cached_free(&state);
            return Err(ZulufsError::StaleTruncateSeq {
                expected_min: fm.truncate_seq,
                actual: req.truncate_seq,
            });
        }
        if let Some((nv, pv, _)) = pre_stamped
            && req.assigned_version.is_some()
            && fm.truncate_seq >= req.min_valid_truncate_seq
            && fm.committed_version >= nv
        {
            let deltas = std::mem::take(&mut tentative_guard.seg_deltas);
            state.allocator.rollback_tentative_alloc(&deltas, &[]);
            slice.refresh_cached_free(&state);
            return Ok((
                DurableWriteResp {
                    chunk_id,
                    version: fm.committed_version,
                    tier: fm.tier,
                    logical_byte_len: fm.logical_byte_len,
                    committed: true,
                },
                pv,
                ret_bytes,
                ret_pinned,
            ));
        }
    }

    // B-P0-3: Duplicate concurrent `CraqForwardWrite(assigned_version = nv)` idempotency check
    // in Phase 2c so overlapping retries NEVER overwrite `dsh/nv` and leak the first copy's slots!
    if let Some((nv, pv, _)) = pre_stamped
        && req.assigned_version.is_some()
        && let Some(existing_dsh) = fresh_dsh
            .iter()
            .find(|d| d.version == nv && d.truncate_seq >= req.min_valid_truncate_seq)
    {
        let deltas = std::mem::take(&mut tentative_guard.seg_deltas);
        state.allocator.rollback_tentative_alloc(&deltas, &[]);
        slice.refresh_cached_free(&state);
        if req.commit_immediately {
            let final_meta =
                commit_clean_up_to_locked(shared, slice, &mut state, chain_id, chunk_id, nv, hop)
                    .await?;
            return Ok((
                DurableWriteResp {
                    chunk_id,
                    version: final_meta.committed_version,
                    tier: final_meta.tier,
                    logical_byte_len: final_meta.logical_byte_len,
                    committed: true,
                },
                pv,
                ret_bytes,
                ret_pinned,
            ));
        }
        return Ok((
            DurableWriteResp {
                chunk_id,
                version: nv,
                tier: existing_dsh.tier,
                logical_byte_len: existing_dsh.new_logical_len,
                committed: false,
            },
            pv,
            ret_bytes,
            ret_pinned,
        ));
    }

    let eff_committed_fresh = fresh_meta_opt
        .as_ref()
        .filter(|m| m.truncate_seq >= req.min_valid_truncate_seq)
        .map_or(ChunkVersion::ZERO, |m| m.committed_version);
    let (new_ver, prev_ver, new_seq_watermark) = match pre_stamped {
        Some(triple) => triple,
        None => {
            let stamper = head_stamper.expect("head_stamper present");
            let alloc_seq = state.next_seq;
            let (av, pv) = match stamper(eff_committed_fresh, alloc_seq) {
                Ok(pair) => pair,
                Err(err) => {
                    let deltas = std::mem::take(&mut tentative_guard.seg_deltas);
                    state.allocator.rollback_tentative_alloc(&deltas, &[]);
                    slice.refresh_cached_free(&state);
                    return Err(err);
                }
            };
            if state.next_seq <= av.seq.0 {
                state.next_seq = av.seq.0.saturating_add(1);
            }
            (av, pv, state.next_seq.saturating_sub(1))
        }
    };
    dsh.version = new_ver;
    dsh.prev_version = prev_ver;

    // Collect superseded slots and shadows STRICTLY from `fresh_meta_opt` and `fresh_dsh`
    // under Phase 2c's uninterrupted lock (NEVER using Phase 1's pre-drop snapshot, `B-P0-4`)!
    let mut phase2c_reclaims: Vec<PendingReclaim> = Vec::new();
    let mut phase2c_superseded_dsh: Vec<ChunkVersion> = Vec::new();
    let mut combined_dirty_mask = dsh.subblock_mask;
    let mut max_dirty_ver = dsh.version;
    for existing in &fresh_dsh {
        if existing.truncate_seq >= req.min_valid_truncate_seq {
            combined_dirty_mask |= existing.subblock_mask;
            if existing.version > max_dirty_ver {
                max_dirty_ver = existing.version;
            }
        } else {
            collect_dsh_reclaims(existing, &mut phase2c_reclaims);
            phase2c_superseded_dsh.push(existing.version);
        }
    }

    let dirty_meta = match fresh_meta_opt {
        Some(mut prev) if prev.truncate_seq >= req.min_valid_truncate_seq => {
            prev.dirty_version = max_dirty_ver;
            prev.dirty_subblock_mask = combined_dirty_mask;
            prev.state_flags |= CHUNK_STATE_DIRTY;
            prev.shadow_desc = None; // exact 64 B fast path!
            prev
        }
        Some(prev) => {
            // `prev.truncate_seq < req.min_valid_truncate_seq`: atomically collect its superseded
            // physical/TinyKV slots once while replacing `chk/` in this same WriteBatch (`B-P0-4`).
            phase2c_reclaims.extend(collect_meta_reclaims(chain_id, chunk_id, &prev));
            LocalChunkMeta {
                committed_version: ChunkVersion::ZERO,
                dirty_version: max_dirty_ver,
                logical_byte_len: 0,
                truncate_seq: new_truncate_seq,
                subblock_valid_bitmap: 0,
                dirty_subblock_mask: combined_dirty_mask,
                tier: SlotTier::Empty,
                state_flags: CHUNK_STATE_DIRTY,
                slice_id: state.slice_id.0,
                extent_runs: Vec::new(),
                single_slot_addr: None,
                shadow_desc: None,
            }
        }
        None => LocalChunkMeta {
            committed_version: ChunkVersion::ZERO,
            dirty_version: max_dirty_ver,
            logical_byte_len: 0,
            truncate_seq: new_truncate_seq,
            subblock_valid_bitmap: 0,
            dirty_subblock_mask: combined_dirty_mask,
            tier: SlotTier::Empty,
            state_flags: CHUNK_STATE_DIRTY,
            slice_id: state.slice_id.0,
            extent_runs: Vec::new(),
            single_slot_addr: None,
            shadow_desc: None,
        },
    };

    let pdirty = PendingDirtyEntry {
        chain_id,
        chunk_id,
        version: dsh.version,
        prev_version: dsh.prev_version,
        op_kind: DirtyOpKind::Write,
        expected_mask: dsh.subblock_mask,
        received_mask: dsh.subblock_mask,
        min_valid_truncate_seq: dsh.min_valid_truncate_seq,
        truncate_seq: dsh.truncate_seq,
        new_logical_len: dsh.new_logical_len,
    };

    let mut batch = shared.kv.write_batch();
    for ver in &phase2c_superseded_dsh {
        shared
            .meta_store
            .stage_delete_dirty_shadow(&mut batch, chain_id, chunk_id, *ver);
        shared
            .meta_store
            .stage_delete_pending_dirty(&mut batch, chain_id, chunk_id, *ver);
    }
    shared.meta_store.stage_seg_meta_deltas(
        &mut batch,
        state.slice_id,
        &tentative_guard.seg_deltas,
    );
    shared.meta_store.stage_put_dirty_shadow(&mut batch, &dsh)?;
    shared
        .meta_store
        .stage_put_pending_dirty(&mut batch, &pdirty)?;
    shared
        .meta_store
        .stage_put_chunk_meta(&mut batch, chain_id, chunk_id, &dirty_meta)?;
    shared
        .meta_store
        .stage_slice_seq_watermark(&mut batch, state.slice_id, new_seq_watermark);
    if let Err(err) = shared.kv.commit_batch(batch, shared.config.sync_wal).await {
        let deltas = std::mem::take(&mut tentative_guard.seg_deltas);
        state.allocator.rollback_tentative_alloc(&deltas, &[]);
        slice.refresh_cached_free(&state);
        return Err(err);
    }
    // Disarm `tentative_guard` strictly AFTER RocksDB durably owns the allocated bits (`R6 P1-1`)!
    tentative_guard.seg_deltas.clear();

    {
        let mut sync = slice.sync_state.lock();
        sync.active_dirty.insert(scoped, dirty_meta);
        sync.bump_epoch(scoped);
    }
    if !phase2c_reclaims.is_empty() {
        state
            .pending_reclaims
            .entry(scoped)
            .or_default()
            .extend(phase2c_reclaims);
        shared.reap_unpinned_in_slice(slice, &mut state).await?;
    }
    slice.refresh_cached_free(&state);

    if req.commit_immediately {
        let final_meta =
            commit_clean_up_to_locked(shared, slice, &mut state, chain_id, chunk_id, new_ver, hop)
                .await?;
        shared
            .counters
            .durable_writes
            .fetch_add(1, Ordering::Relaxed);
        Ok((
            DurableWriteResp {
                chunk_id,
                version: final_meta.committed_version,
                tier: final_meta.tier,
                logical_byte_len: final_meta.logical_byte_len,
                committed: true,
            },
            prev_ver,
            ret_bytes,
            ret_pinned,
        ))
    } else {
        shared
            .counters
            .durable_writes
            .fetch_add(1, Ordering::Relaxed);
        Ok((
            DurableWriteResp {
                chunk_id,
                version: new_ver,
                tier: dsh.tier,
                logical_byte_len: new_logical_len,
                committed: false,
            },
            prev_ver,
            ret_bytes,
            ret_pinned,
        ))
    }
}

async fn alloc_shadow_with_pinned_pressure_fallback(
    pool: &zulufs_io::AlignedBufferPool,
    hop: HopChannel,
    class: BufClass,
    data_opt: &mut Option<bytes::Bytes>,
    pinned_data: &mut Option<FixedBufSlice>,
) -> Result<zulufs_io::FixedBufMut> {
    match pool.alloc(hop, class) {
        Ok(buf) => Ok(buf),
        Err(ZulufsError::BufferPoolExhausted { .. }) => {
            // Pressure fallback: detach pinned ingestion page into heap `Bytes` and drop ALL
            // local `FixedBufSlice` refs BEFORE waiting in `alloc_with_backpressure` so a
            // non-reusable write NEVER holds an ingestion page while waiting for a shadow page!
            if pinned_data.is_some() {
                if let Some(d) = data_opt.as_ref() {
                    let detached = bytes::Bytes::copy_from_slice(d);
                    *pinned_data = None;
                    *data_opt = Some(detached);
                } else {
                    *pinned_data = None;
                }
            }
            alloc_with_backpressure(pool, hop, class).await
        }
        Err(other) => Err(other),
    }
}

#[inline]
fn pinned_compatible_with_pool(
    pool: &zulufs_io::AlignedBufferPool,
    pinned: &FixedBufSlice,
) -> bool {
    pinned.pool_id() == pool.pool_id()
        && pool
            .bound_partition()
            .is_none_or(|expected| usize::from(pinned.partition_id()) == expected)
}

#[allow(clippy::too_many_arguments)]
async fn execute_shadow_nvme_io<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    chain_id: ChainId,
    chunk_id: ChunkId,
    slice_id: zulufs_common::SliceId,
    prior_meta: Option<&LocalChunkMeta>,
    hydration_segs: &HashMap<u16, Arc<SegmentFile>>,
    plan: ShadowAllocPlan,
    offset: u32,
    data: bytes::Bytes,
    mut pinned_data: Option<FixedBufSlice>,
    new_logical_len: u32,
    new_truncate_seq: u32,
    min_valid_truncate_seq: u32,
    version: ChunkVersion,
    prev_version: ChunkVersion,
    hop: HopChannel,
    retain_pinned_for_caller: bool,
) -> Result<(DirtyShadowRecord, bytes::Bytes, Option<FixedBufSlice>)> {
    let write_end = offset as usize + data.len();
    let mut data_opt = Some(data);

    let dsh = match plan {
        ShadowAllocPlan::SubSlot256K { addr, dest_seg } => {
            let aligned_len = align_up_4k(new_logical_len as usize).max(CRC_BLOCK_SIZE_BYTES);
            let can_reuse_pinned = pinned_data.as_ref().is_some_and(|p| {
                prior_meta.is_none()
                    && offset == 0
                    && p.len() == aligned_len
                    && pinned_compatible_with_pool(&shared.pool, p)
            });
            let slice_buf = if can_reuse_pinned {
                if !retain_pinned_for_caller {
                    // Drop `data_opt` (`Bytes::from_owner(pinned.clone())`) BEFORE moving `pinned`
                    // into `write_blocks_with_crcs` so `drop(data_slice)` releases the pool page
                    // immediately when the caller does not retain an extra clone!
                    drop(data_opt.take());
                    pinned_data.take().expect("checked is_some")
                } else {
                    pinned_data.as_ref().expect("checked is_some").clone()
                }
            } else {
                let mut buf = alloc_shadow_with_pinned_pressure_fallback(
                    &shared.pool,
                    hop,
                    BufClass::for_len(aligned_len)?,
                    &mut data_opt,
                    &mut pinned_data,
                )
                .await?;
                if let Some(prev) = prior_meta {
                    buf = hydrate_small_prefix_lockfree(
                        shared,
                        chain_id,
                        chunk_id,
                        prev,
                        hydration_segs,
                        buf,
                        aligned_len,
                    )
                    .await?;
                } else {
                    buf[..aligned_len].fill(0);
                }
                if let Some(data_ref) = data_opt.as_ref()
                    && !data_ref.is_empty()
                {
                    buf[offset as usize..write_end].copy_from_slice(data_ref);
                }
                if !retain_pinned_for_caller {
                    pinned_data = None;
                    data_opt = None;
                }
                buf.freeze_len(aligned_len)?
            };
            let crcs = compute_subblock_crc_vec(&slice_buf[..aligned_len]);
            dest_seg
                .write_blocks_with_crcs(
                    &shared.pool,
                    hop,
                    subslot_256k_data_offset(addr),
                    slice_buf,
                    &crcs,
                    shared.config.sync_data_on_write,
                )
                .await?;

            DirtyShadowRecord {
                chain_id,
                chunk_id,
                slice_id: slice_id.0,
                op_kind: DirtyOpKind::Write,
                version,
                prev_version,
                subblock_mask: 1,
                new_logical_len,
                truncate_seq: new_truncate_seq,
                min_valid_truncate_seq,
                tier: SlotTier::SubSlot256K,
                single_slot_addr: Some(addr),
                extent_runs: Vec::new(),
                tiny_kv_ver: None,
            }
        }
        ShadowAllocPlan::Large64M { addr, dest_seg } => {
            if !retain_pinned_for_caller {
                pinned_data = None;
            }
            let base_off = slab_64m_data_offset(addr.unit_index as u16);
            {
                let data_ref = data_opt.as_ref().expect("data present for Large64M write");
                for sb in 0..SUBBLOCKS_PER_CHUNK {
                    let sb_bytes =
                        &data_ref[sb * SUBBLOCK_SIZE_BYTES..(sb + 1) * SUBBLOCK_SIZE_BYTES];
                    write_2m_bytes(
                        shared,
                        &dest_seg,
                        base_off + (sb as u64) * SUBBLOCK_SIZE_BYTES as u64,
                        sb_bytes,
                        hop,
                    )
                    .await?;
                }
            }
            if !retain_pinned_for_caller {
                data_opt = None;
            }
            DirtyShadowRecord {
                chain_id,
                chunk_id,
                slice_id: slice_id.0,
                op_kind: DirtyOpKind::Write,
                version,
                prev_version,
                subblock_mask: u32::MAX,
                new_logical_len,
                truncate_seq: new_truncate_seq,
                min_valid_truncate_seq,
                tier: SlotTier::Large64M,
                single_slot_addr: Some(addr),
                extent_runs: Vec::new(),
                tiny_kv_ver: None,
            }
        }
        ShadowAllocPlan::Medium2M {
            subblock_mask,
            dest_slots,
        } => {
            let mut shadow_map = [None; SUBBLOCKS_PER_CHUNK];
            let total_slots = dest_slots.len();
            let single_slot = total_slots == 1;
            for (slot_idx, (sb, dest_seg_id, dest_unit_2m, dest_seg)) in
                dest_slots.into_iter().enumerate()
            {
                shadow_map[sb] = Some((dest_seg_id, dest_unit_2m));
                let sb_start = sb * SUBBLOCK_SIZE_BYTES;
                let sb_end = sb_start + SUBBLOCK_SIZE_BYTES;
                let overlap_start = (offset as usize).max(sb_start);
                let overlap_end = write_end.min(sb_end);

                let new_sb_valid = subblock_valid_len(new_logical_len, sb);
                let write_aligned = align_up_4k(new_sb_valid).max(CRC_BLOCK_SIZE_BYTES);

                let existed_before = prior_meta.is_some_and(|m| {
                    (m.subblock_valid_bitmap & (1u32 << sb)) != 0
                        || (sb == 0 && matches!(m.tier, SlotTier::TinyKv | SlotTier::SubSlot256K))
                });
                let full_overwrite = overlap_start == sb_start
                    && overlap_end >= sb_start + new_sb_valid
                    && overlap_end > overlap_start;

                let can_reuse_pinned = pinned_data.as_ref().is_some_and(|pinned| {
                    (!existed_before || full_overwrite)
                        && overlap_start == sb_start
                        && offset as usize == sb_start
                        && overlap_end - overlap_start == write_aligned
                        && pinned.len() == write_aligned
                        && pinned_compatible_with_pool(&shared.pool, pinned)
                });
                let slice_buf = if can_reuse_pinned {
                    // True zero-copy NVMe write directly from the RDMA-pinned `FixedBufSlice`!
                    // On single-slot writes without caller retention, drop `data_opt` and move
                    // `pinned_data` by value so `drop(data_slice)` inside `write_blocks_with_crcs`
                    // frees the pool page immediately when no external clone exists.
                    if single_slot && !retain_pinned_for_caller {
                        drop(data_opt.take());
                        pinned_data.take().expect("checked is_some")
                    } else {
                        pinned_data.as_ref().expect("checked is_some").clone()
                    }
                } else {
                    let mut buf = alloc_shadow_with_pinned_pressure_fallback(
                        &shared.pool,
                        hop,
                        BufClass::for_len(write_aligned)?,
                        &mut data_opt,
                        &mut pinned_data,
                    )
                    .await?;
                    if existed_before
                        && !full_overwrite
                        && let Some(prev) = prior_meta
                    {
                        buf = hydrate_subblock_lockfree(
                            shared,
                            chain_id,
                            chunk_id,
                            prev,
                            hydration_segs,
                            sb,
                            buf,
                            write_aligned,
                        )
                        .await?;
                    } else {
                        buf[..write_aligned].fill(0);
                    }

                    if overlap_end > overlap_start {
                        let src_start = overlap_start - offset as usize;
                        let src_end = overlap_end - offset as usize;
                        let dst_start = overlap_start - sb_start;
                        let dst_end = overlap_end - sb_start;
                        let data_ref = data_opt.as_ref().expect("data present for copy path");
                        buf[dst_start..dst_end].copy_from_slice(&data_ref[src_start..src_end]);
                    }
                    if !retain_pinned_for_caller && slot_idx + 1 == total_slots {
                        pinned_data = None;
                        data_opt = None;
                    }
                    buf.freeze_len(write_aligned)?
                };

                let crcs = compute_subblock_crc_vec(&slice_buf[..write_aligned]);
                dest_seg
                    .write_blocks_with_crcs(
                        &shared.pool,
                        hop,
                        unit_2m_data_offset(dest_unit_2m),
                        slice_buf,
                        &crcs,
                        shared.config.sync_data_on_write,
                    )
                    .await?;
            }

            DirtyShadowRecord {
                chain_id,
                chunk_id,
                slice_id: slice_id.0,
                op_kind: DirtyOpKind::Write,
                version,
                prev_version,
                subblock_mask,
                new_logical_len,
                truncate_seq: new_truncate_seq,
                min_valid_truncate_seq,
                tier: SlotTier::Medium2M,
                single_slot_addr: None,
                extent_runs: coalesce_extent_runs(&shadow_map),
                tiny_kv_ver: None,
            }
        }
    };

    Ok((dsh, data_opt.unwrap_or_default(), pinned_data))
}

async fn write_2m_bytes<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    seg: &SegmentFile,
    data_offset: u64,
    bytes: &[u8],
    hop: HopChannel,
) -> Result<()> {
    let mut buf = alloc_with_backpressure(&shared.pool, hop, BufClass::Size2M).await?;
    buf[..SUBBLOCK_SIZE_BYTES].copy_from_slice(bytes);
    let crcs = compute_subblock_crc_vec(&buf[..SUBBLOCK_SIZE_BYTES]);
    let slice_buf = buf.freeze();
    seg.write_blocks_with_crcs(
        &shared.pool,
        hop,
        data_offset,
        slice_buf,
        &crcs,
        shared.config.sync_data_on_write,
    )
    .await
}

async fn hydrate_small_prefix_lockfree<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    chain_id: ChainId,
    chunk_id: ChunkId,
    prev: &LocalChunkMeta,
    hydration_segs: &HashMap<u16, Arc<SegmentFile>>,
    mut buf: zulufs_io::FixedBufMut,
    aligned_len: usize,
) -> Result<zulufs_io::FixedBufMut> {
    let old_len = (prev.logical_byte_len as usize).min(aligned_len);
    if old_len == 0 {
        buf[..aligned_len].fill(0);
        return Ok(buf);
    }
    match prev.tier {
        SlotTier::TinyKv => {
            buf[..aligned_len].fill(0);
            if let Some((_hdr, bytes)) = shared
                .tiny_kv
                .get_verified(&*shared.kv, chain_id, chunk_id, prev.committed_version)
                .await?
            {
                let n = bytes.len().min(old_len);
                buf[..n].copy_from_slice(&bytes[..n]);
            }
        }
        SlotTier::SubSlot256K => {
            if let Some(addr) = prev.single_slot_addr
                && let Some(seg) = hydration_segs.get(&addr.segment_id)
            {
                let read_len = align_up_4k(old_len);
                buf = seg
                    .read_blocks_verified(subslot_256k_data_offset(addr), buf, read_len)
                    .await?;
                buf[old_len..aligned_len].fill(0);
            } else {
                buf[..aligned_len].fill(0);
            }
        }
        SlotTier::Medium2M | SlotTier::Large64M => {
            if (prev.subblock_valid_bitmap & 1) != 0
                && let Some((seg_id, unit_2m)) = resolve_subblock_unit(prev, 0)
                && let Some(seg) = hydration_segs.get(&seg_id)
            {
                let read_len = align_up_4k(old_len);
                buf = seg
                    .read_blocks_verified(unit_2m_data_offset(unit_2m), buf, read_len)
                    .await?;
                buf[old_len..aligned_len].fill(0);
            } else {
                buf[..aligned_len].fill(0);
            }
        }
        SlotTier::Empty | SlotTier::EphemeralFifo4K => {
            buf[..aligned_len].fill(0);
        }
    }
    Ok(buf)
}

#[allow(clippy::too_many_arguments)]
async fn hydrate_subblock_lockfree<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    chain_id: ChainId,
    chunk_id: ChunkId,
    prev: &LocalChunkMeta,
    hydration_segs: &HashMap<u16, Arc<SegmentFile>>,
    sb: usize,
    mut buf: zulufs_io::FixedBufMut,
    write_aligned: usize,
) -> Result<zulufs_io::FixedBufMut> {
    if sb == 0 && matches!(prev.tier, SlotTier::TinyKv | SlotTier::SubSlot256K) {
        return hydrate_small_prefix_lockfree(
            shared,
            chain_id,
            chunk_id,
            prev,
            hydration_segs,
            buf,
            write_aligned,
        )
        .await;
    }
    let old_sb_len = subblock_valid_len(prev.logical_byte_len, sb).min(write_aligned);
    if old_sb_len == 0 {
        buf[..write_aligned].fill(0);
        return Ok(buf);
    }
    let Some((seg_id, unit_2m)) = resolve_subblock_unit(prev, sb) else {
        buf[..write_aligned].fill(0);
        return Ok(buf);
    };
    let Some(seg) = hydration_segs.get(&seg_id) else {
        buf[..write_aligned].fill(0);
        return Ok(buf);
    };
    let read_len = align_up_4k(old_sb_len);
    buf = seg
        .read_blocks_verified(unit_2m_data_offset(unit_2m), buf, read_len)
        .await?;
    buf[old_sb_len..write_aligned].fill(0);
    Ok(buf)
}

/// Stages a chain-replicated `DirtyOpKind::Truncate` shadow (`subblock_mask = u32::MAX`) under lock.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn stage_dirty_truncate<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    chain_id: ChainId,
    chunk_id: ChunkId,
    assigned_version: ChunkVersion,
    prev_version: ChunkVersion,
    new_len: u32,
    truncate_seq: u32,
    min_valid_truncate_seq: u32,
) -> Result<()> {
    let scoped = (chain_id, chunk_id);
    slice.sync_state.lock().bump_epoch(scoped);
    let mut state = slice.state.lock().await;
    shared.reap_unpinned_in_slice(slice, &mut state).await?;

    let mut meta = shared
        .meta_store
        .get_chunk_meta(&*shared.kv, chain_id, chunk_id)
        .await?
        .unwrap_or(LocalChunkMeta {
            committed_version: ChunkVersion::ZERO,
            dirty_version: ChunkVersion::ZERO,
            logical_byte_len: 0,
            truncate_seq: 0,
            subblock_valid_bitmap: 0,
            dirty_subblock_mask: 0,
            tier: SlotTier::Empty,
            state_flags: CHUNK_STATE_CLEAN,
            slice_id: state.slice_id.0,
            extent_runs: Vec::new(),
            single_slot_addr: None,
            shadow_desc: None,
        });
    if (meta.state_flags & (CHUNK_STATE_REDIRECTED_TOMBSTONE | CHUNK_STATE_WRITE_FROZEN)) != 0 {
        let new_chain_id = shared
            .meta_store
            .get_redirect_hint(&*shared.kv, chain_id, chunk_id)
            .await?;
        return Err(ZulufsError::ChunkRedirectedRefreshMeta {
            chunk_id,
            new_chain_id,
        });
    }
    if meta.committed_version >= assigned_version {
        return Ok(());
    }
    if state.next_seq <= assigned_version.seq.0 {
        state.next_seq = assigned_version.seq.0.saturating_add(1);
    }

    let dsh = DirtyShadowRecord {
        chain_id,
        chunk_id,
        slice_id: state.slice_id.0,
        op_kind: DirtyOpKind::Truncate { new_len },
        version: assigned_version,
        prev_version,
        subblock_mask: u32::MAX,
        new_logical_len: new_len,
        truncate_seq,
        min_valid_truncate_seq,
        tier: meta.tier,
        single_slot_addr: None,
        extent_runs: Vec::new(),
        tiny_kv_ver: None,
    };
    let pdirty = PendingDirtyEntry {
        chain_id,
        chunk_id,
        version: assigned_version,
        prev_version,
        op_kind: DirtyOpKind::Truncate { new_len },
        expected_mask: u32::MAX,
        received_mask: u32::MAX,
        min_valid_truncate_seq,
        truncate_seq,
        new_logical_len: new_len,
    };

    meta.dirty_version = meta.dirty_version.max(assigned_version);
    meta.dirty_subblock_mask = u32::MAX;
    meta.state_flags |= CHUNK_STATE_DIRTY;
    meta.shadow_desc = None;

    let mut batch = shared.kv.write_batch();
    shared.meta_store.stage_put_dirty_shadow(&mut batch, &dsh)?;
    shared
        .meta_store
        .stage_put_pending_dirty(&mut batch, &pdirty)?;
    shared
        .meta_store
        .stage_put_chunk_meta(&mut batch, chain_id, chunk_id, &meta)?;
    shared.meta_store.stage_slice_seq_watermark(
        &mut batch,
        state.slice_id,
        state.next_seq.saturating_sub(1),
    );
    shared
        .kv
        .commit_batch(batch, shared.config.sync_wal)
        .await?;

    let mut sync = slice.sync_state.lock();
    sync.active_dirty.insert(scoped, meta);
    sync.bump_epoch(scoped);
    Ok(())
}

/// Stages a chain-replicated `DirtyOpKind::Delete` shadow (`subblock_mask = u32::MAX`) under lock.
pub(crate) async fn stage_dirty_delete<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    chain_id: ChainId,
    chunk_id: ChunkId,
    assigned_version: ChunkVersion,
    prev_version: ChunkVersion,
    cutoff_truncate_seq: Option<u32>,
) -> Result<()> {
    let scoped = (chain_id, chunk_id);
    slice.sync_state.lock().bump_epoch(scoped);
    let mut state = slice.state.lock().await;
    shared.reap_unpinned_in_slice(slice, &mut state).await?;

    let mut meta = shared
        .meta_store
        .get_chunk_meta(&*shared.kv, chain_id, chunk_id)
        .await?
        .unwrap_or(LocalChunkMeta {
            committed_version: ChunkVersion::ZERO,
            dirty_version: ChunkVersion::ZERO,
            logical_byte_len: 0,
            truncate_seq: 0,
            subblock_valid_bitmap: 0,
            dirty_subblock_mask: 0,
            tier: SlotTier::Empty,
            state_flags: CHUNK_STATE_CLEAN,
            slice_id: state.slice_id.0,
            extent_runs: Vec::new(),
            single_slot_addr: None,
            shadow_desc: None,
        });
    if cutoff_truncate_seq.is_some() && (meta.state_flags & CHUNK_STATE_REDIRECTED_TOMBSTONE) != 0 {
        let new_chain_id = shared
            .meta_store
            .get_redirect_hint(&*shared.kv, chain_id, chunk_id)
            .await?;
        return Err(ZulufsError::ChunkRedirectedRefreshMeta {
            chunk_id,
            new_chain_id,
        });
    }
    if state.next_seq <= assigned_version.seq.0 {
        state.next_seq = assigned_version.seq.0.saturating_add(1);
    }

    let dsh = DirtyShadowRecord {
        chain_id,
        chunk_id,
        slice_id: state.slice_id.0,
        op_kind: DirtyOpKind::Delete {
            cutoff_truncate_seq,
        },
        version: assigned_version,
        prev_version,
        subblock_mask: u32::MAX,
        new_logical_len: 0,
        truncate_seq: cutoff_truncate_seq.unwrap_or(0),
        min_valid_truncate_seq: 0,
        tier: SlotTier::Empty,
        single_slot_addr: None,
        extent_runs: Vec::new(),
        tiny_kv_ver: None,
    };
    let pdirty = PendingDirtyEntry {
        chain_id,
        chunk_id,
        version: assigned_version,
        prev_version,
        op_kind: DirtyOpKind::Delete {
            cutoff_truncate_seq,
        },
        expected_mask: u32::MAX,
        received_mask: u32::MAX,
        min_valid_truncate_seq: 0,
        truncate_seq: cutoff_truncate_seq.unwrap_or(0),
        new_logical_len: 0,
    };

    meta.dirty_version = meta.dirty_version.max(assigned_version);
    meta.dirty_subblock_mask = u32::MAX;
    meta.state_flags |= CHUNK_STATE_DIRTY;
    meta.shadow_desc = None;

    let mut batch = shared.kv.write_batch();
    shared.meta_store.stage_put_dirty_shadow(&mut batch, &dsh)?;
    shared
        .meta_store
        .stage_put_pending_dirty(&mut batch, &pdirty)?;
    shared
        .meta_store
        .stage_put_chunk_meta(&mut batch, chain_id, chunk_id, &meta)?;
    shared.meta_store.stage_slice_seq_watermark(
        &mut batch,
        state.slice_id,
        state.next_seq.saturating_sub(1),
    );
    shared
        .kv
        .commit_batch(batch, shared.config.sync_wal)
        .await?;

    let mut sync = slice.sync_state.lock();
    sync.active_dirty.insert(scoped, meta);
    sync.bump_epoch(scoped);
    Ok(())
}

/// Public entry point to commit all locally persisted `dsh/` shadows `<= target_version`
/// strictly in ascending `prev_version == effective_committed_version` prefix order (`P0-3`).
pub(crate) async fn commit_clean_up_to<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    chain_id: ChainId,
    chunk_id: ChunkId,
    target_version: ChunkVersion,
    hop: HopChannel,
) -> Result<LocalChunkMeta> {
    let scoped = (chain_id, chunk_id);
    slice.sync_state.lock().bump_epoch(scoped);
    let mut state = slice.state.lock().await;
    commit_clean_up_to_locked(
        shared,
        slice,
        &mut state,
        chain_id,
        chunk_id,
        target_version,
        hop,
    )
    .await
}

pub(crate) async fn commit_clean_up_to_locked<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    state: &mut SliceState,
    chain_id: ChainId,
    chunk_id: ChunkId,
    target_version: ChunkVersion,
    hop: HopChannel,
) -> Result<LocalChunkMeta> {
    let scoped = (chain_id, chunk_id);
    shared
        .clog_tracker
        .ensure_chain_recovered(&*shared.kv, &shared.meta_store, chain_id)
        .await?;

    let existing_meta = shared
        .meta_store
        .get_chunk_meta(&*shared.kv, chain_id, chunk_id)
        .await?;
    let all_dsh = shared
        .meta_store
        .scan_dirty_shadows_for_chunk(&*shared.kv, chain_id, chunk_id)
        .await?;

    if all_dsh.is_empty() {
        return match existing_meta {
            Some(m) if m.committed_version >= target_version => Ok(m),
            Some(_) => Err(ZulufsError::InvalidArgument(format!(
                "chunk {chunk_id:?} has no Dirty shadow matching {target_version:?}"
            ))),
            None => Err(ZulufsError::ChunkNotFound(chunk_id)),
        };
    }

    let mut cur_meta = existing_meta.ok_or(ZulufsError::ChunkNotFound(chunk_id))?;
    let mut batch = shared.kv.write_batch();
    let mut seg_deltas: Vec<(u16, SliceSegMetaDelta)> = Vec::new();
    let mut new_segments: Vec<NewlyCreatedSegment> = Vec::new();
    let mut deferred: Vec<PendingReclaim> = Vec::new();
    let mut pending_demotes: Vec<(u16, u16, u32)> = Vec::new();
    let mut clog_seqs: Vec<u64> = Vec::new();
    let mut committed_dsh_vers: Vec<ChunkVersion> = Vec::new();
    let mut deleted = false;
    let mut applied_any = false;

    for dsh in &all_dsh {
        if dsh.version > target_version {
            break;
        }
        let eff_committed = if deleted || cur_meta.truncate_seq < dsh.min_valid_truncate_seq {
            ChunkVersion::ZERO
        } else {
            cur_meta.committed_version
        };

        if dsh.version <= eff_committed {
            // Already committed idempotently; reclaim its allocated slots (`B-P1-1`) before
            // deleting the stale duplicate dsh/pdirty, protecting the live TinyKV key if identical.
            let mut stale_reclaims = Vec::new();
            collect_dsh_reclaims(dsh, &mut stale_reclaims);
            if cur_meta.tier == SlotTier::TinyKv {
                stale_reclaims.retain(|r| {
                    !matches!(
                        r,
                        PendingReclaim::TinyKvVersion { version, .. }
                            if *version == cur_meta.committed_version
                    )
                });
            }
            deferred.extend(stale_reclaims);
            committed_dsh_vers.push(dsh.version);
            continue;
        }

        // Strict prefix-complete ascending check (`P0-3`): NEVER commit past a missing predecessor!
        if dsh.prev_version != eff_committed {
            break;
        }

        // If `cur_meta` was pre-truncate dead data superseded by `dsh.min_valid_truncate_seq`,
        // collect its old slots before replacing.
        if !deleted && cur_meta.truncate_seq < dsh.min_valid_truncate_seq {
            deferred.extend(collect_meta_reclaims(chain_id, chunk_id, &cur_meta));
            cur_meta.committed_version = ChunkVersion::ZERO;
            cur_meta.logical_byte_len = 0;
            cur_meta.subblock_valid_bitmap = 0;
            cur_meta.tier = SlotTier::Empty;
            cur_meta.single_slot_addr = None;
            cur_meta.extent_runs.clear();
        }

        match dsh.op_kind {
            DirtyOpKind::Write => {
                deleted = false;
                let merged_len = cur_meta.logical_byte_len.max(dsh.new_logical_len);
                let merged_tseq = cur_meta.truncate_seq.max(dsh.truncate_seq);
                match dsh.tier {
                    SlotTier::TinyKv => {
                        cur_meta.committed_version = dsh.version;
                        cur_meta.logical_byte_len = merged_len;
                        cur_meta.truncate_seq = merged_tseq;
                        cur_meta.subblock_valid_bitmap = if merged_len > 0 { 1 } else { 0 };
                        cur_meta.tier = SlotTier::TinyKv;
                        cur_meta.single_slot_addr = None;
                        cur_meta.extent_runs.clear();
                    }
                    SlotTier::SubSlot256K | SlotTier::Large64M => {
                        deferred.extend(collect_meta_reclaims(chain_id, chunk_id, &cur_meta));
                        cur_meta.committed_version = dsh.version;
                        cur_meta.logical_byte_len = merged_len;
                        cur_meta.truncate_seq = merged_tseq;
                        cur_meta.subblock_valid_bitmap = dsh.subblock_mask;
                        cur_meta.tier = dsh.tier;
                        cur_meta.single_slot_addr = dsh.single_slot_addr;
                        cur_meta.extent_runs.clear();
                    }
                    SlotTier::Medium2M => {
                        let shadow_map = expand_extent_runs(&dsh.extent_runs);
                        let mut merged_map = [None; SUBBLOCKS_PER_CHUNK];

                        match cur_meta.tier {
                            SlotTier::Large64M => {
                                let old_addr =
                                    cur_meta.single_slot_addr.expect("Large64M has addr");
                                let old_slab = old_addr.unit_index as u16;
                                let base_unit = old_slab * (UNITS_2M_PER_SLAB as u16);
                                let mut keep_mask = 0u32;

                                for sb in 0..SUBBLOCKS_PER_CHUNK {
                                    if let Some(new_slot) = shadow_map[sb] {
                                        merged_map[sb] = Some(new_slot);
                                        keep_mask |= 1u32 << sb;
                                        deferred.push(PendingReclaim::Unit2M {
                                            segment_id: old_addr.segment_id,
                                            unit_2m: base_unit + sb as u16,
                                        });
                                    } else if (cur_meta.subblock_valid_bitmap & (1u32 << sb)) != 0 {
                                        keep_mask |= 1u32 << sb;
                                        merged_map[sb] =
                                            Some((old_addr.segment_id, base_unit + sb as u16));
                                    }
                                }
                                seg_deltas.extend(state.allocator.plan_demote_large_64m_to_2m(
                                    old_addr.segment_id,
                                    old_slab,
                                    keep_mask,
                                )?);
                                pending_demotes.push((old_addr.segment_id, old_slab, keep_mask));
                            }
                            SlotTier::Medium2M => {
                                let old_map = expand_extent_runs(&cur_meta.extent_runs);
                                for sb in 0..SUBBLOCKS_PER_CHUNK {
                                    if let Some(new_slot) = shadow_map[sb] {
                                        if let Some((old_seg, old_u)) = old_map[sb] {
                                            deferred.push(PendingReclaim::Unit2M {
                                                segment_id: old_seg,
                                                unit_2m: old_u,
                                            });
                                        }
                                        merged_map[sb] = Some(new_slot);
                                    } else if let Some(old_slot) = old_map[sb] {
                                        merged_map[sb] = Some(old_slot);
                                    }
                                }
                            }
                            _ => {
                                deferred
                                    .extend(collect_meta_reclaims(chain_id, chunk_id, &cur_meta));
                                merged_map = shadow_map;
                            }
                        }

                        let mut valid_bitmap = 0u32;
                        for (sb, slot) in merged_map.iter().enumerate() {
                            if slot.is_some() {
                                valid_bitmap |= 1u32 << sb;
                            }
                        }
                        cur_meta.committed_version = dsh.version;
                        cur_meta.logical_byte_len = merged_len;
                        cur_meta.truncate_seq = merged_tseq;
                        cur_meta.subblock_valid_bitmap = valid_bitmap;
                        cur_meta.tier = SlotTier::Medium2M;
                        cur_meta.single_slot_addr = None;
                        cur_meta.extent_runs = coalesce_extent_runs(&merged_map);
                    }
                    other => {
                        return Err(ZulufsError::Codec(format!(
                            "unsupported shadow tier {other:?} in CommitClean"
                        )));
                    }
                }
                let cseq = shared.clog_tracker.allocate(chain_id);
                let write_head = shared.clog_tracker.claim_clog_head_advance(chain_id, cseq);
                clog_seqs.push(cseq);
                shared.meta_store.stage_put_clog_entry_monotonic(
                    &mut batch,
                    chain_id,
                    &ChainMutationEntry {
                        seq: cseq,
                        chunk_id,
                        version: dsh.version,
                        kind: ChainMutationKind::Upsert {
                            logical_byte_len: cur_meta.logical_byte_len,
                            truncate_seq: cur_meta.truncate_seq,
                        },
                    },
                    write_head,
                )?;
            }
            DirtyOpKind::Truncate { new_len } => {
                if !deleted {
                    let trunc_res = apply_truncate_in_batch(
                        shared,
                        state,
                        &mut batch,
                        chain_id,
                        chunk_id,
                        &mut cur_meta,
                        new_len,
                        dsh.truncate_seq,
                        dsh.version,
                        hop,
                        &mut seg_deltas,
                        &mut new_segments,
                        &mut pending_demotes,
                        &mut deferred,
                    )
                    .await;
                    if let Err(err) = trunc_res {
                        for cseq in &clog_seqs {
                            shared.clog_tracker.mark_aborted(chain_id, *cseq);
                        }
                        state
                            .allocator
                            .rollback_tentative_alloc(&seg_deltas, &new_segments);
                        for ns in &new_segments {
                            state.segments.remove(&ns.segment_id);
                        }
                        return Err(err);
                    }
                }
                let cseq = shared.clog_tracker.allocate(chain_id);
                let write_head = shared.clog_tracker.claim_clog_head_advance(chain_id, cseq);
                clog_seqs.push(cseq);
                shared.meta_store.stage_put_clog_entry_monotonic(
                    &mut batch,
                    chain_id,
                    &ChainMutationEntry {
                        seq: cseq,
                        chunk_id,
                        version: dsh.version,
                        kind: ChainMutationKind::Truncate {
                            new_len: cur_meta.logical_byte_len,
                            truncate_seq: cur_meta.truncate_seq,
                        },
                    },
                    write_head,
                )?;
            }
            DirtyOpKind::Delete {
                cutoff_truncate_seq,
            } => {
                let should_delete = cutoff_truncate_seq.is_none_or(|c| cur_meta.truncate_seq < c);
                if should_delete && !deleted {
                    deferred.extend(collect_meta_reclaims(chain_id, chunk_id, &cur_meta));
                    // B-P1-5: Mark committed_version = ZERO so if a higher torn shadow remains and
                    // is later rolled back, `rollback_dirty_above` deletes `chk/` cleanly (`Absent`)!
                    cur_meta.committed_version = ChunkVersion::ZERO;
                    cur_meta.logical_byte_len = 0;
                    cur_meta.subblock_valid_bitmap = 0;
                    cur_meta.tier = SlotTier::Empty;
                    cur_meta.single_slot_addr = None;
                    cur_meta.extent_runs.clear();
                    deleted = true;
                } else if !should_delete && !deleted {
                    // Conditional delete kept the chunk (`truncate_seq >= cutoff`): advance
                    // `committed_version` so subsequent writes chained off `dsh.version` never stall.
                    cur_meta.committed_version = dsh.version;
                }
                let cseq = shared.clog_tracker.allocate(chain_id);
                let write_head = shared.clog_tracker.claim_clog_head_advance(chain_id, cseq);
                clog_seqs.push(cseq);
                shared.meta_store.stage_put_clog_entry_monotonic(
                    &mut batch,
                    chain_id,
                    &ChainMutationEntry {
                        seq: cseq,
                        chunk_id,
                        version: dsh.version,
                        kind: ChainMutationKind::Delete {
                            cutoff_truncate_seq,
                        },
                    },
                    write_head,
                )?;
            }
        }

        committed_dsh_vers.push(dsh.version);
        applied_any = true;
    }

    if !applied_any && committed_dsh_vers.is_empty() {
        return Ok(cur_meta);
    }

    // Recompute remaining uncommitted `dsh/` mask & dirty flags (`B-P2-1`: track explicit
    // `has_remaining_dsh` so a remaining `0`-byte write shadow never clears `CHUNK_STATE_DIRTY`).
    let mut has_remaining_dsh = false;
    let mut remaining_mask = 0u32;
    let mut remaining_max_ver = ChunkVersion::ZERO;
    for dsh in &all_dsh {
        if !committed_dsh_vers.contains(&dsh.version) {
            has_remaining_dsh = true;
            remaining_mask |= dsh.subblock_mask;
            if dsh.version > remaining_max_ver {
                remaining_max_ver = dsh.version;
            }
        }
    }

    for ver in &committed_dsh_vers {
        shared
            .meta_store
            .stage_delete_dirty_shadow(&mut batch, chain_id, chunk_id, *ver);
        shared
            .meta_store
            .stage_delete_pending_dirty(&mut batch, chain_id, chunk_id, *ver);
    }
    for ns in &new_segments {
        shared.meta_store.stage_put_seg_meta_base(
            &mut batch,
            state.slice_id,
            ns.segment_id,
            &ns.initial_meta,
        );
    }
    shared
        .meta_store
        .stage_seg_meta_deltas(&mut batch, state.slice_id, &seg_deltas);

    if deleted && !has_remaining_dsh {
        shared
            .meta_store
            .stage_delete_chunk_meta(&mut batch, chain_id, chunk_id);
        cur_meta.dirty_version = ChunkVersion::ZERO;
        cur_meta.dirty_subblock_mask = 0;
        cur_meta.state_flags = CHUNK_STATE_CLEAN;
    } else {
        cur_meta.dirty_version = remaining_max_ver;
        cur_meta.dirty_subblock_mask = remaining_mask;
        cur_meta.state_flags = if !has_remaining_dsh {
            CHUNK_STATE_CLEAN
        } else {
            CHUNK_STATE_DIRTY
        };
        cur_meta.shadow_desc = None;
        shared
            .meta_store
            .stage_put_chunk_meta(&mut batch, chain_id, chunk_id, &cur_meta)?;
    }

    if let Err(err) = shared.kv.commit_batch(batch, shared.config.sync_wal).await {
        for cseq in &clog_seqs {
            shared.clog_tracker.mark_aborted(chain_id, *cseq);
        }
        state
            .allocator
            .rollback_tentative_alloc(&seg_deltas, &new_segments);
        for ns in &new_segments {
            state.segments.remove(&ns.segment_id);
        }
        return Err(err);
    }

    for cseq in clog_seqs {
        shared.clog_tracker.mark_committed(chain_id, cseq);
    }
    for (seg_id, slab, keep_mask) in pending_demotes {
        let _ = state
            .allocator
            .demote_large_64m_to_2m(seg_id, slab, keep_mask)?;
    }
    if !deleted {
        register_meta_owners(state, scoped, &cur_meta);
    }

    {
        let mut sync = slice.sync_state.lock();
        if !has_remaining_dsh {
            sync.active_dirty.remove(&scoped);
        } else {
            sync.active_dirty.insert(scoped, cur_meta.clone());
        }
        sync.bump_epoch(scoped);
    }

    if !deferred.is_empty() {
        state
            .pending_reclaims
            .entry(scoped)
            .or_default()
            .extend(deferred);
        shared.reap_unpinned_in_slice(slice, state).await?;
    }
    slice.refresh_cached_free(state);

    Ok(cur_meta)
}

/// Selectively rolls back all dirty shadows strictly `> effective_ceiling` on `(chain_id, chunk_id)`,
/// reclaiming only their tentatively allocated slots and returning `(dropped_count, local_committed)`
/// measured atomically under `slice.state.lock()` (`R6 P0-2`).
pub(crate) async fn rollback_dirty_above<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    chain_id: ChainId,
    chunk_id: ChunkId,
    committed_ceiling: ChunkVersion,
    use_local_committed_floor: bool,
) -> Result<(usize, ChunkVersion)> {
    let scoped = (chain_id, chunk_id);
    slice.sync_state.lock().bump_epoch(scoped);
    let mut state = slice.state.lock().await;
    shared.reap_unpinned_in_slice(slice, &mut state).await?;

    let meta_opt = shared
        .meta_store
        .get_chunk_meta(&*shared.kv, chain_id, chunk_id)
        .await?;
    let local_committed = meta_opt
        .as_ref()
        .map_or(ChunkVersion::ZERO, |m| m.committed_version);
    let effective_ceiling = if use_local_committed_floor {
        local_committed.max(committed_ceiling)
    } else {
        committed_ceiling
    };

    let all_dsh = shared
        .meta_store
        .scan_dirty_shadows_for_chunk(&*shared.kv, chain_id, chunk_id)
        .await?;
    let mut to_drop = Vec::new();
    let mut has_remaining_dsh = false;
    let mut remaining_mask = 0u32;
    let mut remaining_max_ver = ChunkVersion::ZERO;
    for dsh in all_dsh {
        if dsh.version > effective_ceiling {
            to_drop.push(dsh);
        } else {
            has_remaining_dsh = true;
            remaining_mask |= dsh.subblock_mask;
            if dsh.version > remaining_max_ver {
                remaining_max_ver = dsh.version;
            }
        }
    }
    if to_drop.is_empty() {
        return Ok((0, local_committed));
    }

    let mut reclaims = Vec::new();
    let mut batch = shared.kv.write_batch();
    for dsh in &to_drop {
        collect_dsh_reclaims(dsh, &mut reclaims);
        shared
            .meta_store
            .stage_delete_dirty_shadow(&mut batch, chain_id, chunk_id, dsh.version);
        shared
            .meta_store
            .stage_delete_pending_dirty(&mut batch, chain_id, chunk_id, dsh.version);
    }

    let mut updated_dirty_cache: Option<LocalChunkMeta> = None;
    if let Some(mut meta) = meta_opt {
        if meta.committed_version == ChunkVersion::ZERO
            && !has_remaining_dsh
            && (meta.state_flags & (CHUNK_STATE_REDIRECTED_TOMBSTONE | CHUNK_STATE_WRITE_FROZEN))
                == 0
        {
            shared
                .meta_store
                .stage_delete_chunk_meta(&mut batch, chain_id, chunk_id);
        } else {
            meta.dirty_version = remaining_max_ver;
            meta.dirty_subblock_mask = remaining_mask;
            meta.state_flags = if !has_remaining_dsh {
                meta.state_flags & !CHUNK_STATE_DIRTY
            } else {
                meta.state_flags | CHUNK_STATE_DIRTY
            };
            meta.shadow_desc = None;
            shared
                .meta_store
                .stage_put_chunk_meta(&mut batch, chain_id, chunk_id, &meta)?;
            if has_remaining_dsh {
                updated_dirty_cache = Some(meta);
            }
        }
    }

    shared
        .kv
        .commit_batch(batch, shared.config.sync_wal)
        .await?;

    {
        let mut sync = slice.sync_state.lock();
        match updated_dirty_cache {
            Some(m) => {
                sync.active_dirty.insert(scoped, m);
            }
            None => {
                sync.active_dirty.remove(&scoped);
            }
        }
        sync.bump_epoch(scoped);
    }

    if !reclaims.is_empty() {
        state
            .pending_reclaims
            .entry(scoped)
            .or_default()
            .extend(reclaims);
        shared.reap_unpinned_in_slice(slice, &mut state).await?;
    }
    slice.refresh_cached_free(&state);
    Ok((to_drop.len(), local_committed))
}

/// Rolls back a single uncommitted `dsh/` shadow matching `target_version` on `(chain_id, chunk_id)`
/// without disturbing concurrent sibling sub-block shadows (`B-P0-2`).
pub(crate) async fn rollback_specific_dirty_version<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    chain_id: ChainId,
    chunk_id: ChunkId,
    target_version: ChunkVersion,
) -> Result<bool> {
    let scoped = (chain_id, chunk_id);
    slice.sync_state.lock().bump_epoch(scoped);
    let mut state = slice.state.lock().await;
    shared.reap_unpinned_in_slice(slice, &mut state).await?;

    let all_dsh = shared
        .meta_store
        .scan_dirty_shadows_for_chunk(&*shared.kv, chain_id, chunk_id)
        .await?;
    let mut dropped: Option<DirtyShadowRecord> = None;
    let mut has_remaining_dsh = false;
    let mut remaining_mask = 0u32;
    let mut remaining_max_ver = ChunkVersion::ZERO;
    for dsh in all_dsh {
        if dsh.version == target_version {
            dropped = Some(dsh);
        } else {
            has_remaining_dsh = true;
            remaining_mask |= dsh.subblock_mask;
            if dsh.version > remaining_max_ver {
                remaining_max_ver = dsh.version;
            }
        }
    }
    let Some(drop_rec) = dropped else {
        return Ok(false);
    };

    let mut reclaims = Vec::new();
    collect_dsh_reclaims(&drop_rec, &mut reclaims);
    let mut batch = shared.kv.write_batch();
    shared
        .meta_store
        .stage_delete_dirty_shadow(&mut batch, chain_id, chunk_id, target_version);
    shared
        .meta_store
        .stage_delete_pending_dirty(&mut batch, chain_id, chunk_id, target_version);

    let meta_opt = shared
        .meta_store
        .get_chunk_meta(&*shared.kv, chain_id, chunk_id)
        .await?;
    let mut updated_dirty_cache: Option<LocalChunkMeta> = None;
    if let Some(mut meta) = meta_opt {
        if meta.committed_version == ChunkVersion::ZERO
            && !has_remaining_dsh
            && (meta.state_flags & (CHUNK_STATE_REDIRECTED_TOMBSTONE | CHUNK_STATE_WRITE_FROZEN))
                == 0
        {
            shared
                .meta_store
                .stage_delete_chunk_meta(&mut batch, chain_id, chunk_id);
        } else {
            meta.dirty_version = remaining_max_ver;
            meta.dirty_subblock_mask = remaining_mask;
            meta.state_flags = if !has_remaining_dsh {
                meta.state_flags & !CHUNK_STATE_DIRTY
            } else {
                meta.state_flags | CHUNK_STATE_DIRTY
            };
            meta.shadow_desc = None;
            shared
                .meta_store
                .stage_put_chunk_meta(&mut batch, chain_id, chunk_id, &meta)?;
            if has_remaining_dsh {
                updated_dirty_cache = Some(meta);
            }
        }
    }

    shared
        .kv
        .commit_batch(batch, shared.config.sync_wal)
        .await?;

    {
        let mut sync = slice.sync_state.lock();
        match updated_dirty_cache {
            Some(m) => {
                sync.active_dirty.insert(scoped, m);
            }
            None => {
                sync.active_dirty.remove(&scoped);
            }
        }
        sync.bump_epoch(scoped);
    }

    if !reclaims.is_empty() {
        state
            .pending_reclaims
            .entry(scoped)
            .or_default()
            .extend(reclaims);
        shared.reap_unpinned_in_slice(slice, &mut state).await?;
    }
    slice.refresh_cached_free(&state);
    Ok(true)
}

/// In-place bit-rot repair preserving exact `committed_version`, `truncate_seq`, and `TinyKV v=1`
/// tier (`P1-5`), allocating replacement physical slots via `AllocIntent::CowTurnover` + `AdminBg`.
pub(crate) async fn repair_chunk_in_place<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    chain_id: ChainId,
    chunk_id: ChunkId,
    expected_version: ChunkVersion,
    verified_bytes: &[u8],
) -> Result<bool> {
    let scoped = (chain_id, chunk_id);
    slice.sync_state.lock().bump_epoch(scoped);
    let mut state = slice.state.lock().await;
    shared.reap_unpinned_in_slice(slice, &mut state).await?;

    let Some(mut meta) = shared
        .meta_store
        .get_chunk_meta(&*shared.kv, chain_id, chunk_id)
        .await?
    else {
        return Ok(false);
    };
    if meta.committed_version != expected_version || (meta.state_flags & CHUNK_STATE_DIRTY) != 0 {
        return Ok(false);
    }
    if verified_bytes.len() != meta.logical_byte_len as usize {
        return Err(ZulufsError::InvalidArgument(format!(
            "repair payload len {} != logical_byte_len {}",
            verified_bytes.len(),
            meta.logical_byte_len
        )));
    }

    // TinyKV v=1 repair: rewrite exact `(chain_id, chunk_id, expected_version)` without promoting!
    if meta.tier == SlotTier::TinyKv {
        let mut batch = shared.kv.write_batch();
        shared.tiny_kv.stage_repair_v1_in_place(
            &mut batch,
            chain_id,
            chunk_id,
            expected_version,
            meta.truncate_seq,
            verified_bytes,
        )?;
        shared
            .kv
            .commit_batch(batch, shared.config.sync_wal)
            .await?;
        slice.sync_state.lock().bump_epoch(scoped);
        return Ok(true);
    }

    let hop = HopChannel::AdminBg;
    let mut seg_deltas: Vec<(u16, SliceSegMetaDelta)> = Vec::new();
    let mut new_segments: Vec<NewlyCreatedSegment> = Vec::new();
    let mut deferred = collect_meta_reclaims(chain_id, chunk_id, &meta);

    let repair_res: Result<()> = async {
        match meta.tier {
            SlotTier::SubSlot256K => {
                let alloc = state
                    .allocator
                    .alloc_subslot_256k(AllocIntent::CowTurnover)?;
                seg_deltas.extend(alloc.deltas);
                new_segments.extend(alloc.new_segments);
                let seg = shared
                    .get_or_open_segment(&mut state, alloc.addr.segment_id, hop)
                    .await?;
                let aligned = align_up_4k(verified_bytes.len()).max(CRC_BLOCK_SIZE_BYTES);
                let mut buf = shared.pool.alloc(hop, BufClass::for_len(aligned)?)?;
                buf[..aligned].fill(0);
                buf[..verified_bytes.len()].copy_from_slice(verified_bytes);
                let crcs = compute_subblock_crc_vec(&buf[..aligned]);
                let wslice = buf.freeze_len(aligned)?;
                seg.write_blocks_with_crcs(
                    &shared.pool,
                    hop,
                    subslot_256k_data_offset(alloc.addr),
                    wslice,
                    &crcs,
                    shared.config.sync_data_on_write,
                )
                .await?;
                meta.single_slot_addr = Some(alloc.addr);
            }
            SlotTier::Medium2M | SlotTier::Large64M => {
                let mut new_map = [None; SUBBLOCKS_PER_CHUNK];
                for (sb, slot) in new_map.iter_mut().enumerate() {
                    if (meta.subblock_valid_bitmap & (1u32 << sb)) == 0 {
                        continue;
                    }
                    let sb_len = subblock_valid_len(meta.logical_byte_len, sb);
                    if sb_len == 0 {
                        continue;
                    }
                    let alloc =
                        state
                            .allocator
                            .alloc_medium_2m_units(1, AllocIntent::CowTurnover, None)?;
                    seg_deltas.extend(alloc.deltas);
                    new_segments.extend(alloc.new_segments);
                    let (dst_seg_id, dst_unit_2m) = alloc.units[0];
                    *slot = Some((dst_seg_id, dst_unit_2m));

                    let seg = shared
                        .get_or_open_segment(&mut state, dst_seg_id, hop)
                        .await?;
                    let aligned = align_up_4k(sb_len).max(CRC_BLOCK_SIZE_BYTES);
                    let mut buf = shared.pool.alloc(hop, BufClass::for_len(aligned)?)?;
                    buf[..aligned].fill(0);
                    let sb_off = sb * SUBBLOCK_SIZE_BYTES;
                    buf[..sb_len].copy_from_slice(&verified_bytes[sb_off..sb_off + sb_len]);
                    let crcs = compute_subblock_crc_vec(&buf[..aligned]);
                    let wslice = buf.freeze_len(aligned)?;
                    seg.write_blocks_with_crcs(
                        &shared.pool,
                        hop,
                        unit_2m_data_offset(dst_unit_2m),
                        wslice,
                        &crcs,
                        shared.config.sync_data_on_write,
                    )
                    .await?;
                }
                meta.tier = SlotTier::Medium2M;
                meta.single_slot_addr = None;
                meta.extent_runs = coalesce_extent_runs(&new_map);
            }
            SlotTier::Empty | SlotTier::TinyKv | SlotTier::EphemeralFifo4K => {
                deferred.clear();
            }
        }
        Ok(())
    }
    .await;

    if let Err(err) = repair_res {
        state
            .allocator
            .rollback_tentative_alloc(&seg_deltas, &new_segments);
        for ns in &new_segments {
            state.segments.remove(&ns.segment_id);
        }
        return Err(err);
    }

    let mut batch = shared.kv.write_batch();
    for ns in &new_segments {
        shared.meta_store.stage_put_seg_meta_base(
            &mut batch,
            state.slice_id,
            ns.segment_id,
            &ns.initial_meta,
        );
    }
    shared
        .meta_store
        .stage_seg_meta_deltas(&mut batch, state.slice_id, &seg_deltas);
    shared
        .meta_store
        .stage_put_chunk_meta(&mut batch, chain_id, chunk_id, &meta)?;
    if let Err(err) = shared.kv.commit_batch(batch, shared.config.sync_wal).await {
        state
            .allocator
            .rollback_tentative_alloc(&seg_deltas, &new_segments);
        for ns in &new_segments {
            state.segments.remove(&ns.segment_id);
        }
        return Err(err);
    }

    register_meta_owners(&mut state, scoped, &meta);
    slice.sync_state.lock().bump_epoch(scoped);
    if !deferred.is_empty() {
        state
            .pending_reclaims
            .entry(scoped)
            .or_default()
            .extend(deferred);
        shared.reap_unpinned_in_slice(slice, &mut state).await?;
    }
    slice.refresh_cached_free(&state);
    Ok(true)
}

pub(crate) fn collect_dsh_reclaims(dsh: &DirtyShadowRecord, out: &mut Vec<PendingReclaim>) {
    if let Some(ver) = dsh.tiny_kv_ver {
        out.push(PendingReclaim::TinyKvVersion {
            chain_id: dsh.chain_id,
            chunk_id: dsh.chunk_id,
            version: ver,
        });
    } else {
        collect_slot_reclaims(dsh.tier, dsh.single_slot_addr, &dsh.extent_runs, out);
    }
}
