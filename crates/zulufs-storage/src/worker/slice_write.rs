//! Durable write path: write-once `v == 1` `TinyKV`, `v >= 2` in-place promotion, `256K/2M/64M`
//! growth, `O(1)` `64M -> 32x2M` demotion + `Shadow Slot` hydrate-and-splice CoW, and `CommitClean`.

use std::sync::atomic::Ordering;

use zulufs_common::{
    CHUNK_SIZE_BYTES, CHUNK_STATE_CLEAN, CHUNK_STATE_DIRTY, CHUNK_STATE_REDIRECTED_TOMBSTONE,
    CHUNK_STATE_WRITE_FROZEN, CRC_BLOCK_SIZE_BYTES, ChunkId, ChunkVersion, LocalChunkMeta, Result,
    SUBBLOCK_SIZE_BYTES, SUBBLOCKS_PER_CHUNK, SUBSLOT_256K_BYTES, ShadowSlotDesc, SliceSeq,
    SlotTier, TINY_KV_MAX_BYTES, ZulufsError, compute_subblock_crc_vec,
};
use zulufs_io::{BufClass, HopChannel};
use zulufs_kv::{KvEngine, SliceSegMetaDelta};

use crate::engine::slot_allocator::{
    AllocIntent, Large64MAlloc, NewlyCreatedSegment, UNITS_2M_PER_SLAB, coalesce_extent_runs,
    expand_extent_runs,
};
use crate::worker::slice_state::{
    PendingReclaim, SliceRuntime, SliceState, TargetShared, align_up_4k, collect_meta_reclaims,
    collect_slot_reclaims, register_meta_owners, resolve_subblock_unit, slab_64m_data_offset,
    subblock_valid_len, subslot_256k_data_offset, touched_subblock_mask, unit_2m_data_offset,
    validate_chunk_range,
};
use crate::worker::types::{DurableWriteReq, DurableWriteResp};

/// Persists a durable write (and commits immediately when `req.commit_immediately == true`).
pub(crate) async fn write_durable<K: KvEngine>(
    shared: &TargetShared<K>,
    slice: &SliceRuntime,
    req: DurableWriteReq,
) -> Result<DurableWriteResp> {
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

    // ADR-0001 / ADR-0010: bump mutation epoch synchronously BEFORE the first `.await`.
    slice.sync_state.lock().bump_epoch(req.chunk_id);

    let mut state = slice.state.lock().await;
    shared.reap_unpinned_in_slice(slice, &mut state).await?;

    let cached_dirty = slice
        .sync_state
        .lock()
        .active_dirty
        .get(&req.chunk_id)
        .cloned();
    let raw_prior_meta = match cached_dirty {
        Some(m) => Some(m),
        None => {
            shared
                .meta_store
                .get_chunk_meta(&*shared.kv, req.chunk_id)
                .await?
        }
    };

    let mut superseded_reclaims: Vec<PendingReclaim> = Vec::new();
    let prior_meta = if let Some(m) = raw_prior_meta {
        if (m.state_flags & (CHUNK_STATE_REDIRECTED_TOMBSTONE | CHUNK_STATE_WRITE_FROZEN)) != 0 {
            let new_chain_id = shared
                .meta_store
                .get_redirect_hint(&*shared.kv, req.chunk_id)
                .await?;
            return Err(ZulufsError::ChunkRedirectedRefreshMeta {
                chunk_id: req.chunk_id,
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
            // Whole-tail chunk superseded by a newer `O(1)` truncate (`ADR-0009`): reclaim its
            // old committed and any orphaned pre-truncate shadow slots strictly AFTER commit +
            // Dekker `bump_epoch`, and treat as a fresh `v=1` write.
            superseded_reclaims.extend(collect_meta_reclaims(req.chunk_id, &m));
            if let Some(shadow) = &m.shadow_desc {
                collect_slot_reclaims(
                    shadow.shadow_tier,
                    shadow.shadow_single_addr,
                    &shadow.shadow_extent_runs,
                    &mut superseded_reclaims,
                );
            }
            None
        } else if (m.state_flags & CHUNK_STATE_DIRTY) != 0 {
            return Err(ZulufsError::InvalidArgument(format!(
                "chunk {:?} already has uncommitted Dirty version {:?}",
                req.chunk_id, m.dirty_version
            )));
        } else {
            Some(m)
        }
    } else {
        None
    };

    let new_seq = state.next_seq;
    let new_ver = ChunkVersion::new(req.chain_epoch, SliceSeq(new_seq));

    // Branch 1: Strict write-once `v == 1` TinyKV fast path (`prior_meta.is_none()`, `<= 64 KiB`).
    if prior_meta.is_none() && (write_end as usize) <= TINY_KV_MAX_BYTES {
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
            logical_byte_len: write_end,
            truncate_seq: req.truncate_seq,
            subblock_valid_bitmap: if write_end > 0 { 1 } else { 0 },
            dirty_subblock_mask: if req.commit_immediately || write_end == 0 {
                0
            } else {
                1
            },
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
            req.chunk_id,
            new_ver,
            req.truncate_seq,
            &payload,
        )?;
        shared
            .meta_store
            .stage_put_chunk_meta(&mut batch, req.chunk_id, &meta)?;
        shared
            .meta_store
            .stage_slice_seq_watermark(&mut batch, state.slice_id, new_seq);
        shared
            .kv
            .commit_batch(batch, shared.config.sync_wal)
            .await?;

        state.next_seq = new_seq.saturating_add(1);
        {
            let mut sync = slice.sync_state.lock();
            if !req.commit_immediately {
                sync.active_dirty.insert(req.chunk_id, meta.clone());
            } else {
                sync.active_dirty.remove(&req.chunk_id);
            }
            sync.bump_epoch(req.chunk_id);
        }
        if !superseded_reclaims.is_empty() {
            state
                .pending_reclaims
                .entry(req.chunk_id)
                .or_default()
                .extend(superseded_reclaims);
            shared.reap_unpinned_in_slice(slice, &mut state).await?;
        }
        shared
            .counters
            .durable_writes
            .fetch_add(1, Ordering::Relaxed);
        return Ok(DurableWriteResp {
            chunk_id: req.chunk_id,
            version: new_ver,
            tier: SlotTier::TinyKv,
            logical_byte_len: write_end,
            committed: req.commit_immediately,
        });
    }

    // Branch 2: All Physical Slot writes (new > 64 KiB, OR any v >= 2 mutation / promotion / CoW).
    let old_len = prior_meta.as_ref().map_or(0, |m| m.logical_byte_len);
    let new_logical_len = old_len.max(write_end);
    let new_truncate_seq = prior_meta
        .as_ref()
        .map_or(req.truncate_seq, |m| m.truncate_seq.max(req.truncate_seq));

    let mut seg_deltas: Vec<(u16, SliceSegMetaDelta)> = Vec::new();
    let mut new_segments: Vec<NewlyCreatedSegment> = Vec::new();

    let shadow_desc = match stage_physical_shadow(
        shared,
        &mut state,
        req.chunk_id,
        prior_meta.as_ref(),
        req.offset,
        &req.data,
        new_logical_len,
        new_truncate_seq,
        &mut seg_deltas,
        &mut new_segments,
    )
    .await
    {
        Ok(desc) => desc,
        Err(err) => {
            state
                .allocator
                .rollback_tentative_alloc(&seg_deltas, &new_segments);
            for ns in &new_segments {
                state.segments.remove(&ns.segment_id);
            }
            return Err(err);
        }
    };

    // Build Dirty(v_new) LocalChunkMeta keeping prior Clean(v_old) intact until CommitClean!
    let dirty_meta = match prior_meta {
        Some(mut prev) => {
            prev.dirty_version = new_ver;
            prev.dirty_subblock_mask = shadow_desc.shadow_subblock_mask;
            prev.state_flags |= CHUNK_STATE_DIRTY;
            prev.shadow_desc = Some(shadow_desc.clone());
            prev
        }
        None => LocalChunkMeta {
            committed_version: ChunkVersion::ZERO,
            dirty_version: new_ver,
            logical_byte_len: 0,
            truncate_seq: new_truncate_seq,
            subblock_valid_bitmap: 0,
            dirty_subblock_mask: shadow_desc.shadow_subblock_mask,
            tier: SlotTier::Empty,
            state_flags: CHUNK_STATE_DIRTY,
            slice_id: state.slice_id.0,
            extent_runs: Vec::new(),
            single_slot_addr: None,
            shadow_desc: Some(shadow_desc.clone()),
        },
    };

    // Persist new segment base puts + bitmap deltas + Dirty(v_new) LocalChunkMeta atomically.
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
        .stage_put_chunk_meta(&mut batch, req.chunk_id, &dirty_meta)?;
    shared
        .meta_store
        .stage_slice_seq_watermark(&mut batch, state.slice_id, new_seq);
    if let Err(err) = shared.kv.commit_batch(batch, shared.config.sync_wal).await {
        state
            .allocator
            .rollback_tentative_alloc(&seg_deltas, &new_segments);
        for ns in &new_segments {
            state.segments.remove(&ns.segment_id);
        }
        return Err(err);
    }

    state.next_seq = new_seq.saturating_add(1);
    {
        let mut sync = slice.sync_state.lock();
        sync.active_dirty.insert(req.chunk_id, dirty_meta);
        sync.bump_epoch(req.chunk_id);
    }
    if !superseded_reclaims.is_empty() {
        state
            .pending_reclaims
            .entry(req.chunk_id)
            .or_default()
            .extend(superseded_reclaims);
        shared.reap_unpinned_in_slice(slice, &mut state).await?;
    }

    if req.commit_immediately {
        let final_meta =
            commit_clean_locked(shared, slice, &mut state, req.chunk_id, new_ver).await?;
        shared
            .counters
            .durable_writes
            .fetch_add(1, Ordering::Relaxed);
        Ok(DurableWriteResp {
            chunk_id: req.chunk_id,
            version: new_ver,
            tier: final_meta.tier,
            logical_byte_len: final_meta.logical_byte_len,
            committed: true,
        })
    } else {
        shared
            .counters
            .durable_writes
            .fetch_add(1, Ordering::Relaxed);
        Ok(DurableWriteResp {
            chunk_id: req.chunk_id,
            version: new_ver,
            tier: shadow_desc.shadow_tier,
            logical_byte_len: new_logical_len,
            committed: false,
        })
    }
}

/// Allocates shadow slot(s) and writes hydrated+spliced data blocks + `4 KiB` CRCs to disk.
#[allow(clippy::too_many_arguments)]
async fn stage_physical_shadow<K: KvEngine>(
    shared: &TargetShared<K>,
    state: &mut SliceState,
    chunk_id: ChunkId,
    prior_meta: Option<&LocalChunkMeta>,
    offset: u32,
    data: &[u8],
    new_logical_len: u32,
    new_truncate_seq: u32,
    seg_deltas: &mut Vec<(u16, SliceSegMetaDelta)>,
    new_segments: &mut Vec<NewlyCreatedSegment>,
) -> Result<ShadowSlotDesc> {
    let write_end = offset as usize + data.len();

    // Case 1: Target fits in a single `256 KiB` SubSlot (new > 64 KiB, TinyKV -> 256 KiB, or 256 KiB CoW).
    if (new_logical_len as usize) <= SUBSLOT_256K_BYTES {
        let intent = if prior_meta.is_some_and(|m| m.tier != SlotTier::Empty) {
            AllocIntent::CowTurnover
        } else {
            AllocIntent::NewChunk
        };
        let alloc = state.allocator.alloc_subslot_256k(intent)?;
        seg_deltas.extend(alloc.deltas);
        new_segments.extend(alloc.new_segments);

        let aligned_len = align_up_4k(new_logical_len as usize).max(CRC_BLOCK_SIZE_BYTES);
        let mut buf = shared
            .pool
            .alloc(HopChannel::ClientHop1, BufClass::for_len(aligned_len)?)?;
        buf[..aligned_len].fill(0);

        if let Some(prev) = prior_meta {
            hydrate_small_prefix_into(shared, state, chunk_id, prev, &mut buf[..aligned_len])
                .await?;
        }
        if !data.is_empty() {
            buf[offset as usize..write_end].copy_from_slice(data);
        }
        let crcs = compute_subblock_crc_vec(&buf[..aligned_len]);
        let slice_buf = buf.freeze_len(aligned_len)?;

        let seg = shared
            .get_or_open_segment(state, alloc.addr.segment_id)
            .await?;
        seg.write_blocks_with_crcs(
            &shared.pool,
            HopChannel::ClientHop1,
            subslot_256k_data_offset(alloc.addr),
            slice_buf,
            &crcs,
            shared.config.sync_data_on_write,
        )
        .await?;

        return Ok(ShadowSlotDesc {
            shadow_tier: SlotTier::SubSlot256K,
            shadow_subblock_mask: 1,
            shadow_logical_byte_len: new_logical_len,
            shadow_truncate_seq: new_truncate_seq,
            shadow_single_addr: Some(alloc.addr),
            shadow_extent_runs: Vec::new(),
        });
    }

    // Case 2: Full `64 MiB` write (`offset == 0 && len == 64 MiB`) -> `Large64M` (or Layer-3 `32×2M`).
    if offset == 0 && data.len() == CHUNK_SIZE_BYTES {
        let intent = match prior_meta {
            Some(m) if m.tier == SlotTier::Large64M => AllocIntent::CowTurnover,
            _ => AllocIntent::NewChunk,
        };
        match state.allocator.alloc_large_64m(intent)? {
            Large64MAlloc::Contiguous {
                addr,
                deltas,
                new_segments: ns,
            } => {
                seg_deltas.extend(deltas);
                new_segments.extend(ns);
                let seg = shared.get_or_open_segment(state, addr.segment_id).await?;
                let base_off = slab_64m_data_offset(addr.unit_index as u16);
                for sb in 0..SUBBLOCKS_PER_CHUNK {
                    let sb_bytes = &data[sb * SUBBLOCK_SIZE_BYTES..(sb + 1) * SUBBLOCK_SIZE_BYTES];
                    write_2m_bytes(
                        shared,
                        &seg,
                        base_off + (sb as u64) * SUBBLOCK_SIZE_BYTES as u64,
                        sb_bytes,
                    )
                    .await?;
                }
                return Ok(ShadowSlotDesc {
                    shadow_tier: SlotTier::Large64M,
                    shadow_subblock_mask: u32::MAX,
                    shadow_logical_byte_len: new_logical_len,
                    shadow_truncate_seq: new_truncate_seq,
                    shadow_single_addr: Some(addr),
                    shadow_extent_runs: Vec::new(),
                });
            }
            Large64MAlloc::ScatterGather {
                runs,
                deltas,
                new_segments: ns,
            } => {
                seg_deltas.extend(deltas);
                new_segments.extend(ns);
                let map = expand_extent_runs(&runs);
                for (sb, slot) in map.iter().enumerate() {
                    let (seg_id, unit_2m) = slot.expect("scatter-gather covers all 32 sub-blocks");
                    let seg = shared.get_or_open_segment(state, seg_id).await?;
                    let sb_bytes = &data[sb * SUBBLOCK_SIZE_BYTES..(sb + 1) * SUBBLOCK_SIZE_BYTES];
                    write_2m_bytes(shared, &seg, unit_2m_data_offset(unit_2m), sb_bytes).await?;
                }
                return Ok(ShadowSlotDesc {
                    shadow_tier: SlotTier::Medium2M,
                    shadow_subblock_mask: u32::MAX,
                    shadow_logical_byte_len: new_logical_len,
                    shadow_truncate_seq: new_truncate_seq,
                    shadow_single_addr: None,
                    shadow_extent_runs: runs,
                });
            }
        }
    }

    // Case 3: Composable `Medium2M` (`1..32 × 2 MiB`) write / growth / `64M -> 32x2M` CoW.
    let mut subblock_mask = touched_subblock_mask(offset, data.len());
    if let Some(prev) = prior_meta {
        // When promoting from TinyKV or SubSlot256K into Medium2M, always carry sub-block 0 forward.
        if matches!(prev.tier, SlotTier::TinyKv | SlotTier::SubSlot256K)
            && prev.logical_byte_len > 0
        {
            subblock_mask |= 1;
        }
        // When extending past a partially filled last sub-block (e.g. after unaligned write or
        // truncate), CoW-hydrate that tail sub-block so `[old_len .. (old_last_sb+1)*2 MiB)` is
        // guaranteed zero-filled with valid CRCs (zero recycled-slot bleed or data resurrection).
        if matches!(prev.tier, SlotTier::Medium2M | SlotTier::Large64M) && prev.logical_byte_len > 0
        {
            let old_len = prev.logical_byte_len as usize;
            let old_last_sb = (old_len - 1) / SUBBLOCK_SIZE_BYTES;
            let old_rem = old_len % SUBBLOCK_SIZE_BYTES;
            let new_last_sb = (new_logical_len as usize).saturating_sub(1) / SUBBLOCK_SIZE_BYTES;
            if old_rem != 0
                && new_last_sb > old_last_sb
                && (prev.subblock_valid_bitmap & (1u32 << old_last_sb)) != 0
            {
                subblock_mask |= 1u32 << old_last_sb;
            }
        }
    }

    let mut shadow_map = [None; SUBBLOCKS_PER_CHUNK];
    for (sb, shadow_slot) in shadow_map.iter_mut().enumerate() {
        if (subblock_mask & (1u32 << sb)) == 0 {
            continue;
        }
        let existed_before = prior_meta.is_some_and(|m| {
            (m.subblock_valid_bitmap & (1u32 << sb)) != 0
                || (sb == 0 && matches!(m.tier, SlotTier::TinyKv | SlotTier::SubSlot256K))
        });
        let intent = if existed_before {
            AllocIntent::CowTurnover
        } else {
            AllocIntent::NewChunk
        };

        let alloc = state.allocator.alloc_medium_2m_units(1, intent, None)?;
        seg_deltas.extend(alloc.deltas);
        new_segments.extend(alloc.new_segments);
        let (dest_seg_id, dest_unit_2m) = alloc.units[0];
        *shadow_slot = Some((dest_seg_id, dest_unit_2m));

        let sb_start = sb * SUBBLOCK_SIZE_BYTES;
        let sb_end = sb_start + SUBBLOCK_SIZE_BYTES;
        let overlap_start = (offset as usize).max(sb_start);
        let overlap_end = write_end.min(sb_end);

        let new_sb_valid = subblock_valid_len(new_logical_len, sb);
        let write_aligned = align_up_4k(new_sb_valid).max(CRC_BLOCK_SIZE_BYTES);
        let mut buf = shared
            .pool
            .alloc(HopChannel::ClientHop1, BufClass::for_len(write_aligned)?)?;
        buf[..write_aligned].fill(0);

        let full_overwrite = overlap_start == sb_start
            && overlap_end >= sb_start + new_sb_valid
            && overlap_end > overlap_start;
        if existed_before
            && !full_overwrite
            && let Some(prev) = prior_meta
        {
            hydrate_subblock_into(shared, state, chunk_id, prev, sb, &mut buf[..write_aligned])
                .await?;
        }

        if overlap_end > overlap_start {
            let src_start = overlap_start - offset as usize;
            let src_end = overlap_end - offset as usize;
            let dst_start = overlap_start - sb_start;
            let dst_end = overlap_end - sb_start;
            buf[dst_start..dst_end].copy_from_slice(&data[src_start..src_end]);
        }

        let crcs = compute_subblock_crc_vec(&buf[..write_aligned]);
        let slice_buf = buf.freeze_len(write_aligned)?;
        let seg = shared.get_or_open_segment(state, dest_seg_id).await?;
        seg.write_blocks_with_crcs(
            &shared.pool,
            HopChannel::ClientHop1,
            unit_2m_data_offset(dest_unit_2m),
            slice_buf,
            &crcs,
            shared.config.sync_data_on_write,
        )
        .await?;
    }

    Ok(ShadowSlotDesc {
        shadow_tier: SlotTier::Medium2M,
        shadow_subblock_mask: subblock_mask,
        shadow_logical_byte_len: new_logical_len,
        shadow_truncate_seq: new_truncate_seq,
        shadow_single_addr: None,
        shadow_extent_runs: coalesce_extent_runs(&shadow_map),
    })
}

async fn write_2m_bytes<K: KvEngine>(
    shared: &TargetShared<K>,
    seg: &crate::engine::segment::SegmentFile,
    data_offset: u64,
    bytes: &[u8],
) -> Result<()> {
    let mut buf = shared
        .pool
        .alloc(HopChannel::ClientHop1, BufClass::Size2M)?;
    buf[..SUBBLOCK_SIZE_BYTES].copy_from_slice(bytes);
    let crcs = compute_subblock_crc_vec(&buf[..SUBBLOCK_SIZE_BYTES]);
    let slice_buf = buf.freeze();
    seg.write_blocks_with_crcs(
        &shared.pool,
        HopChannel::ClientHop1,
        data_offset,
        slice_buf,
        &crcs,
        shared.config.sync_data_on_write,
    )
    .await
}

async fn hydrate_small_prefix_into<K: KvEngine>(
    shared: &TargetShared<K>,
    state: &mut SliceState,
    chunk_id: ChunkId,
    prev: &LocalChunkMeta,
    dst: &mut [u8],
) -> Result<()> {
    let old_len = (prev.logical_byte_len as usize).min(dst.len());
    if old_len == 0 {
        return Ok(());
    }
    match prev.tier {
        SlotTier::TinyKv => {
            if let Some((_hdr, bytes)) = shared
                .tiny_kv
                .get_verified(&*shared.kv, chunk_id, prev.committed_version)
                .await?
            {
                let n = bytes.len().min(old_len);
                dst[..n].copy_from_slice(&bytes[..n]);
            }
        }
        SlotTier::SubSlot256K => {
            if let Some(addr) = prev.single_slot_addr {
                let seg = shared.get_or_open_segment(state, addr.segment_id).await?;
                let read_len = align_up_4k(old_len);
                let rbuf = shared
                    .pool
                    .alloc(HopChannel::ReadStaging, BufClass::for_len(read_len)?)?;
                let rbuf = seg
                    .read_blocks_verified(subslot_256k_data_offset(addr), rbuf, read_len)
                    .await?;
                dst[..old_len].copy_from_slice(&rbuf[..old_len]);
            }
        }
        SlotTier::Medium2M | SlotTier::Large64M => {
            if (prev.subblock_valid_bitmap & 1) != 0
                && let Some((seg_id, unit_2m)) = resolve_subblock_unit(prev, 0)
            {
                let seg = shared.get_or_open_segment(state, seg_id).await?;
                let read_len = align_up_4k(old_len);
                let rbuf = shared
                    .pool
                    .alloc(HopChannel::ReadStaging, BufClass::for_len(read_len)?)?;
                let rbuf = seg
                    .read_blocks_verified(unit_2m_data_offset(unit_2m), rbuf, read_len)
                    .await?;
                dst[..old_len].copy_from_slice(&rbuf[..old_len]);
            }
        }
        SlotTier::Empty | SlotTier::EphemeralFifo4K => {}
    }
    Ok(())
}

async fn hydrate_subblock_into<K: KvEngine>(
    shared: &TargetShared<K>,
    state: &mut SliceState,
    chunk_id: ChunkId,
    prev: &LocalChunkMeta,
    sb: usize,
    dst: &mut [u8],
) -> Result<()> {
    if sb == 0 && matches!(prev.tier, SlotTier::TinyKv | SlotTier::SubSlot256K) {
        return hydrate_small_prefix_into(shared, state, chunk_id, prev, dst).await;
    }
    let old_sb_len = subblock_valid_len(prev.logical_byte_len, sb).min(dst.len());
    if old_sb_len == 0 {
        return Ok(());
    }
    let Some((seg_id, unit_2m)) = resolve_subblock_unit(prev, sb) else {
        return Ok(());
    };
    let read_len = align_up_4k(old_sb_len);
    let seg = shared.get_or_open_segment(state, seg_id).await?;
    let rbuf = shared
        .pool
        .alloc(HopChannel::ReadStaging, BufClass::for_len(read_len)?)?;
    let rbuf = seg
        .read_blocks_verified(unit_2m_data_offset(unit_2m), rbuf, read_len)
        .await?;
    dst[..old_sb_len].copy_from_slice(&rbuf[..old_sb_len]);
    Ok(())
}

/// Public entry point to commit a previously staged `Dirty(version)` write to `Clean(version)`.
pub(crate) async fn commit_clean_chunk<K: KvEngine>(
    shared: &TargetShared<K>,
    slice: &SliceRuntime,
    chunk_id: ChunkId,
    version: ChunkVersion,
) -> Result<LocalChunkMeta> {
    slice.sync_state.lock().bump_epoch(chunk_id);
    let mut state = slice.state.lock().await;
    commit_clean_locked(shared, slice, &mut state, chunk_id, version).await
}

pub(crate) async fn commit_clean_locked<K: KvEngine>(
    shared: &TargetShared<K>,
    slice: &SliceRuntime,
    state: &mut SliceState,
    chunk_id: ChunkId,
    version: ChunkVersion,
) -> Result<LocalChunkMeta> {
    let cached_dirty = slice.sync_state.lock().active_dirty.get(&chunk_id).cloned();
    let dirty_meta = match cached_dirty {
        Some(m) => m,
        None => shared
            .meta_store
            .get_chunk_meta(&*shared.kv, chunk_id)
            .await?
            .ok_or(ZulufsError::ChunkNotFound(chunk_id))?,
    };
    if (dirty_meta.state_flags & CHUNK_STATE_DIRTY) == 0 || dirty_meta.dirty_version != version {
        return Err(ZulufsError::InvalidArgument(format!(
            "chunk {chunk_id:?} does not have matching Dirty version {version:?}"
        )));
    }

    // TinyKV uncommitted v=1 commit needs no slot swap (`logical_byte_len` & `truncate_seq`
    // are already persisted directly in `dirty_meta`).
    if dirty_meta.tier == SlotTier::TinyKv && dirty_meta.shadow_desc.is_none() {
        let mut clean = dirty_meta;
        clean.committed_version = version;
        clean.dirty_version = ChunkVersion::ZERO;
        clean.dirty_subblock_mask = 0;
        clean.state_flags = CHUNK_STATE_CLEAN;
        let mut batch = shared.kv.write_batch();
        shared
            .meta_store
            .stage_put_chunk_meta(&mut batch, chunk_id, &clean)?;
        shared
            .kv
            .commit_batch(batch, shared.config.sync_wal)
            .await?;
        {
            let mut sync = slice.sync_state.lock();
            sync.active_dirty.remove(&chunk_id);
            sync.bump_epoch(chunk_id);
        }
        return Ok(clean);
    }

    let shadow = dirty_meta.shadow_desc.clone().ok_or_else(|| {
        ZulufsError::Codec(format!("Dirty chunk {chunk_id:?} missing ShadowSlotDesc"))
    })?;
    let new_logical_len = shadow.shadow_logical_byte_len;
    let new_truncate_seq = shadow.shadow_truncate_seq;

    let mut seg_deltas: Vec<(u16, SliceSegMetaDelta)> = Vec::new();
    let mut deferred: Vec<PendingReclaim> = Vec::new();
    let mut pending_demote: Option<(u16, u16, u32)> = None;

    let final_meta = match shadow.shadow_tier {
        SlotTier::SubSlot256K | SlotTier::Large64M => {
            deferred.extend(collect_meta_reclaims(chunk_id, &dirty_meta));
            LocalChunkMeta {
                committed_version: version,
                dirty_version: ChunkVersion::ZERO,
                logical_byte_len: new_logical_len,
                truncate_seq: new_truncate_seq,
                subblock_valid_bitmap: shadow.shadow_subblock_mask,
                dirty_subblock_mask: 0,
                tier: shadow.shadow_tier,
                state_flags: CHUNK_STATE_CLEAN,
                slice_id: state.slice_id.0,
                extent_runs: Vec::new(),
                single_slot_addr: shadow.shadow_single_addr,
                shadow_desc: None,
            }
        }
        SlotTier::Medium2M => {
            let shadow_map = expand_extent_runs(&shadow.shadow_extent_runs);
            let mut merged_map = [None; SUBBLOCKS_PER_CHUNK];

            match dirty_meta.tier {
                SlotTier::Large64M => {
                    // O(1) zero-copy 64 MiB -> 32 x 2 MiB demotion!
                    let old_addr = dirty_meta.single_slot_addr.expect("Large64M has addr");
                    let old_slab = old_addr.unit_index as u16;
                    let base_unit = old_slab * (UNITS_2M_PER_SLAB as u16);
                    let mut keep_mask = 0u32;

                    for sb in 0..SUBBLOCKS_PER_CHUNK {
                        if let Some(new_slot) = shadow_map[sb] {
                            merged_map[sb] = Some(new_slot);
                            // Always keep replaced sub-block allocated across commit_batch +
                            // post-commit epoch bump so concurrent readers can never pin a freed slot.
                            keep_mask |= 1u32 << sb;
                            deferred.push(PendingReclaim::Unit2M {
                                segment_id: old_addr.segment_id,
                                unit_2m: base_unit + sb as u16,
                            });
                        } else if (dirty_meta.subblock_valid_bitmap & (1u32 << sb)) != 0 {
                            keep_mask |= 1u32 << sb;
                            merged_map[sb] = Some((old_addr.segment_id, base_unit + sb as u16));
                        }
                    }

                    seg_deltas.extend(state.allocator.plan_demote_large_64m_to_2m(
                        old_addr.segment_id,
                        old_slab,
                        keep_mask,
                    )?);
                    pending_demote = Some((old_addr.segment_id, old_slab, keep_mask));
                }
                SlotTier::Medium2M => {
                    let old_map = expand_extent_runs(&dirty_meta.extent_runs);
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
                    deferred.extend(collect_meta_reclaims(chunk_id, &dirty_meta));
                    merged_map = shadow_map;
                }
            }

            let mut valid_bitmap = 0u32;
            for (sb, slot) in merged_map.iter().enumerate() {
                if slot.is_some() {
                    valid_bitmap |= 1u32 << sb;
                }
            }
            LocalChunkMeta {
                committed_version: version,
                dirty_version: ChunkVersion::ZERO,
                logical_byte_len: new_logical_len,
                truncate_seq: new_truncate_seq,
                subblock_valid_bitmap: valid_bitmap,
                dirty_subblock_mask: 0,
                tier: SlotTier::Medium2M,
                state_flags: CHUNK_STATE_CLEAN,
                slice_id: state.slice_id.0,
                extent_runs: coalesce_extent_runs(&merged_map),
                single_slot_addr: None,
                shadow_desc: None,
            }
        }
        other => {
            return Err(ZulufsError::Codec(format!(
                "unsupported shadow tier {other:?} in CommitClean"
            )));
        }
    };

    let mut batch = shared.kv.write_batch();
    shared
        .meta_store
        .stage_put_chunk_meta(&mut batch, chunk_id, &final_meta)?;
    shared
        .meta_store
        .stage_seg_meta_deltas(&mut batch, state.slice_id, &seg_deltas);
    shared
        .kv
        .commit_batch(batch, shared.config.sync_wal)
        .await?;

    if let Some((seg_id, slab, keep_mask)) = pending_demote {
        let _ = state
            .allocator
            .demote_large_64m_to_2m(seg_id, slab, keep_mask)?;
    }
    register_meta_owners(state, chunk_id, &final_meta);

    // Bump epoch atomically with removing `active_dirty` BEFORE checking `active_pins == 0`
    // in `reap_unpinned_in_slice`, closing any reader-vs-reclaim window.
    {
        let mut sync = slice.sync_state.lock();
        sync.active_dirty.remove(&chunk_id);
        sync.bump_epoch(chunk_id);
    }

    if !deferred.is_empty() {
        state
            .pending_reclaims
            .entry(chunk_id)
            .or_default()
            .extend(deferred);
        shared.reap_unpinned_in_slice(slice, state).await?;
    }

    Ok(final_meta)
}
