//! Durable chunk lifecycle maintenance: `delete_chunk`, `truncate_chunk` (single-`4 KiB`-sector
//! `DIO_OVERWRITE` zeroing without hole-punching), and Layer-4 `popcount <= 3` sparse-slab evacuation.

use std::collections::HashSet;
use std::sync::atomic::Ordering;

use zulufs_common::{
    CHUNK_STATE_DIRTY, CHUNK_STATE_REDIRECTED_TOMBSTONE, CHUNK_STATE_WRITE_FROZEN,
    CRC_BLOCK_SIZE_BYTES, ChainId, ChunkId, ChunkVersion, LocalChunkMeta, Result,
    SUBBLOCK_SIZE_BYTES, SUBBLOCKS_PER_CHUNK, SliceSeq, SlotTier, ZulufsError,
    compute_subblock_crc_vec,
};
use zulufs_io::{BufClass, HopChannel};
use zulufs_kv::{KvEngine, SliceSegMetaDelta};

use crate::engine::slot_allocator::{
    AllocIntent, NewlyCreatedSegment, UNITS_2M_PER_SLAB, coalesce_extent_runs, expand_extent_runs,
};
use crate::worker::slice_state::{
    PendingReclaim, SliceRuntime, SliceState, TargetShared, align_up_4k, collect_meta_reclaims,
    collect_slot_reclaims, register_meta_owners, replace_unit_in_extent_runs,
    resolve_subblock_unit, subblock_valid_len, subslot_256k_data_offset, unit_2m_data_offset,
};
use crate::worker::types::{EvacuationReport, TruncateChunkReq, TruncateChunkResp};

/// Deletes a durable chunk, freeing its `TinyKV` version or `Physical Slot`(s) once
/// `active_dma_pins == 0`. When `cutoff_truncate_seq` is `Some(cutoff)`, deletion executes
/// atomically inside `slice.state.lock()` ONLY if `meta.truncate_seq < cutoff`.
pub(crate) async fn delete_chunk_if_seq_lt<K: KvEngine>(
    shared: &TargetShared<K>,
    slice: &SliceRuntime,
    chunk_id: ChunkId,
    cutoff_truncate_seq: Option<u32>,
) -> Result<bool> {
    slice.sync_state.lock().bump_epoch(chunk_id);

    let mut state = slice.state.lock().await;
    shared.reap_unpinned_in_slice(slice, &mut state).await?;

    let cached_dirty = slice.sync_state.lock().active_dirty.get(&chunk_id).cloned();
    let meta = match cached_dirty {
        Some(m) => Some(m),
        None => {
            shared
                .meta_store
                .get_chunk_meta(&*shared.kv, chunk_id)
                .await?
        }
    };
    let Some(meta) = meta else {
        return Ok(false);
    };
    if let Some(cutoff) = cutoff_truncate_seq {
        // Live-inode cutoff delete MUST NEVER wipe a `64 B` `RedirectedTombstone` on a rotated
        // sibling target while the inode is still alive (`ADR-0011`).
        if (meta.state_flags & CHUNK_STATE_REDIRECTED_TOMBSTONE) != 0 {
            let new_chain_id = shared
                .meta_store
                .get_redirect_hint(&*shared.kv, chunk_id)
                .await?;
            return Err(ZulufsError::ChunkRedirectedRefreshMeta {
                chunk_id,
                new_chain_id,
            });
        }
        if meta.truncate_seq >= cutoff {
            return Ok(false);
        }
    }

    let mut reclaims = collect_meta_reclaims(chunk_id, &meta);
    if let Some(shadow) = &meta.shadow_desc {
        collect_slot_reclaims(
            shadow.shadow_tier,
            shadow.shadow_single_addr,
            &shadow.shadow_extent_runs,
            &mut reclaims,
        );
    }

    let mut batch = shared.kv.write_batch();
    shared
        .meta_store
        .stage_delete_chunk_meta(&mut batch, chunk_id);
    shared
        .kv
        .commit_batch(batch, shared.config.sync_wal)
        .await?;
    {
        let mut sync = slice.sync_state.lock();
        sync.active_dirty.remove(&chunk_id);
        sync.bump_epoch(chunk_id);
        sync.prune_pin_if_unheld(chunk_id);
    }

    if !reclaims.is_empty() {
        state
            .pending_reclaims
            .entry(chunk_id)
            .or_default()
            .extend(reclaims);
        shared.reap_unpinned_in_slice(slice, &mut state).await?;
    }
    Ok(true)
}

/// Marks `chunk_id` with `CHUNK_STATE_REDIRECTED_TOMBSTONE` pointing to `new_chain_id` (creating
/// a `64 B` tombstone even if no local `LocalChunkMeta` existed yet). When `freeze_only == false`,
/// reclaims all physical slots / `TinyKV` payload post-commit + post-`bump_epoch` while leaving
/// the `64 B` tombstone alive until the inode is unlinked (`ADR-0011`).
pub(crate) async fn tombstone_redirected_chunk<K: KvEngine>(
    shared: &TargetShared<K>,
    slice: &SliceRuntime,
    chunk_id: ChunkId,
    new_chain_id: ChainId,
    freeze_only: bool,
) -> Result<()> {
    slice.sync_state.lock().bump_epoch(chunk_id);

    let mut state = slice.state.lock().await;
    shared.reap_unpinned_in_slice(slice, &mut state).await?;

    let cached_dirty = slice.sync_state.lock().active_dirty.get(&chunk_id).cloned();
    let prior_meta = match cached_dirty {
        Some(m) => Some(m),
        None => {
            shared
                .meta_store
                .get_chunk_meta(&*shared.kv, chunk_id)
                .await?
        }
    };

    let mut reclaims = Vec::new();
    let tombstone = match prior_meta {
        Some(mut prev) => {
            if freeze_only {
                // Never overwrite an already-finalized `RedirectedTombstone` with a write-freeze!
                if (prev.state_flags & CHUNK_STATE_REDIRECTED_TOMBSTONE) != 0 {
                    let existing_hint = shared
                        .meta_store
                        .get_redirect_hint(&*shared.kv, chunk_id)
                        .await?;
                    return Err(ZulufsError::ChunkRedirectedRefreshMeta {
                        chunk_id,
                        new_chain_id: existing_hint,
                    });
                }
                // Phase 1 freeze: cleanly discard any uncommitted `Dirty` state so `freeze_only=false`
                // cannot leak uncommitted `TinyKV` / shadow slots, while keeping committed bytes
                // readable for destination-chain hydration!
                if (prev.state_flags & CHUNK_STATE_DIRTY) != 0 {
                    if prev.tier == SlotTier::TinyKv && prev.dirty_version != ChunkVersion::ZERO {
                        reclaims.push(PendingReclaim::TinyKvVersion {
                            chunk_id,
                            version: prev.dirty_version,
                        });
                    }
                    if let Some(shadow) = prev.shadow_desc.take() {
                        collect_slot_reclaims(
                            shadow.shadow_tier,
                            shadow.shadow_single_addr,
                            &shadow.shadow_extent_runs,
                            &mut reclaims,
                        );
                    }
                    prev.dirty_version = ChunkVersion::ZERO;
                    prev.dirty_subblock_mask = 0;
                }
                prev.state_flags =
                    (prev.state_flags & !CHUNK_STATE_DIRTY) | CHUNK_STATE_WRITE_FROZEN;
                prev
            } else {
                reclaims.extend(collect_meta_reclaims(chunk_id, &prev));
                if let Some(shadow) = &prev.shadow_desc {
                    collect_slot_reclaims(
                        shadow.shadow_tier,
                        shadow.shadow_single_addr,
                        &shadow.shadow_extent_runs,
                        &mut reclaims,
                    );
                }
                prev.logical_byte_len = 0;
                prev.subblock_valid_bitmap = 0;
                prev.dirty_subblock_mask = 0;
                prev.dirty_version = ChunkVersion::ZERO;
                prev.tier = SlotTier::Empty;
                prev.single_slot_addr = None;
                prev.extent_runs.clear();
                prev.shadow_desc = None;
                prev.state_flags = (prev.state_flags
                    & !(CHUNK_STATE_DIRTY | CHUNK_STATE_WRITE_FROZEN))
                    | CHUNK_STATE_REDIRECTED_TOMBSTONE;
                prev
            }
        }
        None => LocalChunkMeta {
            committed_version: ChunkVersion::ZERO,
            dirty_version: ChunkVersion::ZERO,
            logical_byte_len: 0,
            truncate_seq: 0,
            subblock_valid_bitmap: 0,
            dirty_subblock_mask: 0,
            tier: SlotTier::Empty,
            state_flags: if freeze_only {
                CHUNK_STATE_WRITE_FROZEN
            } else {
                CHUNK_STATE_REDIRECTED_TOMBSTONE
            },
            slice_id: state.slice_id.0,
            extent_runs: Vec::new(),
            single_slot_addr: None,
            shadow_desc: None,
        },
    };

    let mut batch = shared.kv.write_batch();
    shared
        .meta_store
        .stage_put_chunk_meta(&mut batch, chunk_id, &tombstone)?;
    if !freeze_only {
        shared
            .meta_store
            .stage_put_redirect_hint(&mut batch, chunk_id, new_chain_id);
    }
    shared
        .kv
        .commit_batch(batch, shared.config.sync_wal)
        .await?;
    {
        let mut sync = slice.sync_state.lock();
        sync.active_dirty.remove(&chunk_id);
        sync.bump_epoch(chunk_id);
    }

    if !reclaims.is_empty() {
        state
            .pending_reclaims
            .entry(chunk_id)
            .or_default()
            .extend(reclaims);
        shared.reap_unpinned_in_slice(slice, &mut state).await?;
    }
    Ok(())
}

/// Shrinks `req.chunk_id` to `req.new_len` without ever invoking hole-punching (`ADR-0009`):
/// - Zero-fills ONLY the single straddled `4 KiB` sector via `DIO_OVERWRITE` (updating its `4 KiB` `CRC32C`),
/// - Clears upper `subblock_valid_bitmap` bits,
/// - Returns whole freed `2 MiB` tail sub-blocks directly to `FreeSlot` (respecting `active_dma_pins`).
pub(crate) async fn truncate_chunk<K: KvEngine>(
    shared: &TargetShared<K>,
    slice: &SliceRuntime,
    req: TruncateChunkReq,
) -> Result<TruncateChunkResp> {
    slice.sync_state.lock().bump_epoch(req.chunk_id);

    let mut state = slice.state.lock().await;
    shared.reap_unpinned_in_slice(slice, &mut state).await?;

    let mut meta = shared
        .meta_store
        .get_chunk_meta(&*shared.kv, req.chunk_id)
        .await?
        .ok_or(ZulufsError::ChunkNotFound(req.chunk_id))?;

    if (meta.state_flags & (CHUNK_STATE_REDIRECTED_TOMBSTONE | CHUNK_STATE_WRITE_FROZEN)) != 0 {
        let new_chain_id = shared
            .meta_store
            .get_redirect_hint(&*shared.kv, req.chunk_id)
            .await?;
        return Err(ZulufsError::ChunkRedirectedRefreshMeta {
            chunk_id: req.chunk_id,
            new_chain_id,
        });
    }

    if (meta.state_flags & CHUNK_STATE_DIRTY) != 0 {
        return Err(ZulufsError::InvalidArgument(format!(
            "cannot truncate chunk {:?} while Dirty",
            req.chunk_id
        )));
    }

    // Idempotent `<=` fence: a delayed or retried Graveyard `TruncateChunk(T)` arriving after a
    // synchronous drain barrier + post-truncate write at `truncate_seq == T` MUST NOT re-shrink!
    if req.truncate_seq > 0 && req.truncate_seq <= meta.truncate_seq {
        return Ok(TruncateChunkResp {
            chunk_id: req.chunk_id,
            old_len: meta.logical_byte_len,
            new_len: meta.logical_byte_len,
            freed_2m_subblocks: 0,
            zeroed_4k_sectors: 0,
        });
    }

    let old_len = meta.logical_byte_len;
    if req.new_len >= old_len {
        meta.truncate_seq = meta.truncate_seq.max(req.truncate_seq);
        let mut batch = shared.kv.write_batch();
        shared
            .meta_store
            .stage_put_chunk_meta(&mut batch, req.chunk_id, &meta)?;
        shared
            .kv
            .commit_batch(batch, shared.config.sync_wal)
            .await?;
        return Ok(TruncateChunkResp {
            chunk_id: req.chunk_id,
            old_len,
            new_len: old_len,
            freed_2m_subblocks: 0,
            zeroed_4k_sectors: 0,
        });
    }

    let new_seq = state.next_seq;
    let new_ver = ChunkVersion::new(meta.committed_version.epoch, SliceSeq(new_seq));
    let mut alloc_deltas: Vec<(u16, SliceSegMetaDelta)> = Vec::new();
    let mut demote_deltas: Vec<(u16, SliceSegMetaDelta)> = Vec::new();
    let mut new_segments: Vec<NewlyCreatedSegment> = Vec::new();
    let mut pending_demote: Option<(u16, u16, u32)> = None;
    let mut deferred: Vec<PendingReclaim> = Vec::new();
    let mut freed_2m_subblocks = 0u32;
    let mut zeroed_4k_sectors = 0u32;

    if req.new_len == 0 {
        deferred.extend(collect_meta_reclaims(req.chunk_id, &meta));
        if meta.tier == SlotTier::Medium2M {
            freed_2m_subblocks = meta.subblock_valid_bitmap.count_ones();
        } else if meta.tier == SlotTier::Large64M {
            freed_2m_subblocks = SUBBLOCKS_PER_CHUNK as u32;
        }
        meta.committed_version = new_ver;
        meta.logical_byte_len = 0;
        meta.truncate_seq = meta.truncate_seq.max(req.truncate_seq);
        meta.subblock_valid_bitmap = 0;
        meta.tier = SlotTier::Empty;
        meta.single_slot_addr = None;
        meta.extent_runs.clear();
    } else {
        match meta.tier {
            SlotTier::TinyKv => {
                // Promote out of `tiny_kv` on v >= 2 mutation (`0` v >= 2 `tiny_kv` writes!).
                let old_ver = meta.committed_version;
                let bytes = shared
                    .tiny_kv
                    .get_verified(&*shared.kv, req.chunk_id, old_ver)
                    .await?
                    .map(|(_, b)| b)
                    .unwrap_or_default();
                let alloc = state
                    .allocator
                    .alloc_subslot_256k(AllocIntent::CowTurnover)?;
                alloc_deltas.extend(alloc.deltas);
                new_segments.extend(alloc.new_segments);

                let aligned = align_up_4k(req.new_len as usize);
                let write_res: Result<()> = async {
                    let mut buf = shared
                        .pool
                        .alloc(HopChannel::ClientHop1, BufClass::for_len(aligned)?)?;
                    buf[..aligned].fill(0);
                    let copy_n = bytes.len().min(req.new_len as usize);
                    buf[..copy_n].copy_from_slice(&bytes[..copy_n]);
                    let crcs = compute_subblock_crc_vec(&buf[..aligned]);
                    let slice_buf = buf.freeze_len(aligned)?;

                    let seg = shared
                        .get_or_open_segment(&mut state, alloc.addr.segment_id)
                        .await?;
                    seg.write_blocks_with_crcs(
                        &shared.pool,
                        HopChannel::ClientHop1,
                        subslot_256k_data_offset(alloc.addr),
                        slice_buf,
                        &crcs,
                        shared.config.sync_data_on_write,
                    )
                    .await
                }
                .await;
                if let Err(err) = write_res {
                    state
                        .allocator
                        .rollback_tentative_alloc(&alloc_deltas, &new_segments);
                    for ns in &new_segments {
                        state.segments.remove(&ns.segment_id);
                    }
                    return Err(err);
                }
                if !(req.new_len as usize).is_multiple_of(CRC_BLOCK_SIZE_BYTES) {
                    zeroed_4k_sectors = 1;
                }

                deferred.push(PendingReclaim::TinyKvVersion {
                    chunk_id: req.chunk_id,
                    version: old_ver,
                });
                meta.committed_version = new_ver;
                meta.logical_byte_len = req.new_len;
                meta.truncate_seq = meta.truncate_seq.max(req.truncate_seq);
                meta.tier = SlotTier::SubSlot256K;
                meta.single_slot_addr = Some(alloc.addr);
                meta.subblock_valid_bitmap = 1;
            }
            SlotTier::SubSlot256K => {
                // CoW-stage straddled-4K zeroing so live slots and CRCs are never mutated while
                // a `ChunkDmaReadLease` is held or before `kv.commit_batch` succeeds.
                if let Some(old_addr) = meta.single_slot_addr
                    && !(req.new_len as usize).is_multiple_of(CRC_BLOCK_SIZE_BYTES)
                {
                    let alloc = state
                        .allocator
                        .alloc_subslot_256k(AllocIntent::CowTurnover)?;
                    alloc_deltas.extend(alloc.deltas);
                    new_segments.extend(alloc.new_segments);

                    let aligned = align_up_4k(req.new_len as usize);
                    let copy_res: Result<()> = async {
                        let old_seg = shared
                            .get_or_open_segment(&mut state, old_addr.segment_id)
                            .await?;
                        let rbuf = shared
                            .pool
                            .alloc(HopChannel::ClientHop1, BufClass::for_len(aligned)?)?;
                        let mut rbuf = old_seg
                            .read_blocks_verified(subslot_256k_data_offset(old_addr), rbuf, aligned)
                            .await?;
                        rbuf[req.new_len as usize..aligned].fill(0);
                        let crcs = compute_subblock_crc_vec(&rbuf[..aligned]);
                        let wslice = rbuf.freeze_len(aligned)?;
                        let new_seg = shared
                            .get_or_open_segment(&mut state, alloc.addr.segment_id)
                            .await?;
                        new_seg
                            .write_blocks_with_crcs(
                                &shared.pool,
                                HopChannel::ClientHop1,
                                subslot_256k_data_offset(alloc.addr),
                                wslice,
                                &crcs,
                                shared.config.sync_data_on_write,
                            )
                            .await
                    }
                    .await;
                    if let Err(err) = copy_res {
                        state
                            .allocator
                            .rollback_tentative_alloc(&alloc_deltas, &new_segments);
                        for ns in &new_segments {
                            state.segments.remove(&ns.segment_id);
                        }
                        return Err(err);
                    }
                    deferred.push(PendingReclaim::SubSlot256K {
                        segment_id: old_addr.segment_id,
                        subslot_256k: old_addr.unit_index,
                    });
                    meta.single_slot_addr = Some(alloc.addr);
                    zeroed_4k_sectors = 1;
                }
                meta.committed_version = new_ver;
                meta.logical_byte_len = req.new_len;
                meta.truncate_seq = meta.truncate_seq.max(req.truncate_seq);
            }
            SlotTier::Medium2M | SlotTier::Large64M => {
                let last_kept_sb = ((req.new_len - 1) as usize) / SUBBLOCK_SIZE_BYTES;
                let off_in_sb = (req.new_len as usize) - last_kept_sb * SUBBLOCK_SIZE_BYTES;
                let mut cow_tail: Option<(u16, u16)> = None;

                if !off_in_sb.is_multiple_of(CRC_BLOCK_SIZE_BYTES)
                    && (meta.subblock_valid_bitmap & (1u32 << last_kept_sb)) != 0
                    && let Some((old_seg_id, old_unit_2m)) =
                        resolve_subblock_unit(&meta, last_kept_sb)
                {
                    let alloc =
                        state
                            .allocator
                            .alloc_medium_2m_units(1, AllocIntent::CowTurnover, None)?;
                    alloc_deltas.extend(alloc.deltas);
                    new_segments.extend(alloc.new_segments);
                    let (new_seg_id, new_unit_2m) = alloc.units[0];

                    let aligned = align_up_4k(off_in_sb);
                    let copy_res: Result<()> = async {
                        let old_seg = shared.get_or_open_segment(&mut state, old_seg_id).await?;
                        let rbuf = shared
                            .pool
                            .alloc(HopChannel::ClientHop1, BufClass::for_len(aligned)?)?;
                        let mut rbuf = old_seg
                            .read_blocks_verified(unit_2m_data_offset(old_unit_2m), rbuf, aligned)
                            .await?;
                        rbuf[off_in_sb..aligned].fill(0);
                        let crcs = compute_subblock_crc_vec(&rbuf[..aligned]);
                        let wslice = rbuf.freeze_len(aligned)?;
                        let new_seg = shared.get_or_open_segment(&mut state, new_seg_id).await?;
                        new_seg
                            .write_blocks_with_crcs(
                                &shared.pool,
                                HopChannel::ClientHop1,
                                unit_2m_data_offset(new_unit_2m),
                                wslice,
                                &crcs,
                                shared.config.sync_data_on_write,
                            )
                            .await
                    }
                    .await;
                    if let Err(err) = copy_res {
                        state
                            .allocator
                            .rollback_tentative_alloc(&alloc_deltas, &new_segments);
                        for ns in &new_segments {
                            state.segments.remove(&ns.segment_id);
                        }
                        return Err(err);
                    }
                    cow_tail = Some((new_seg_id, new_unit_2m));
                    zeroed_4k_sectors = 1;
                }

                let keep_sb_mask: u32 = if last_kept_sb == SUBBLOCKS_PER_CHUNK - 1 {
                    u32::MAX
                } else {
                    (1u32 << (last_kept_sb + 1)) - 1
                };

                if meta.tier == SlotTier::Large64M
                    && (last_kept_sb < SUBBLOCKS_PER_CHUNK - 1 || cow_tail.is_some())
                {
                    let addr = meta.single_slot_addr.expect("Large64M addr");
                    let slab = addr.unit_index as u16;
                    let base_unit = slab * (UNITS_2M_PER_SLAB as u16);
                    let freed_mask = meta.subblock_valid_bitmap & !keep_sb_mask;
                    freed_2m_subblocks = freed_mask.count_ones();

                    // Always keep freed/replaced sub-blocks allocated until after commit_batch +
                    // post-commit epoch bump so concurrent readers never observe a freed slot.
                    let demote_keep = meta.subblock_valid_bitmap;
                    for sb in (last_kept_sb + 1)..SUBBLOCKS_PER_CHUNK {
                        if (freed_mask & (1u32 << sb)) != 0 {
                            deferred.push(PendingReclaim::Unit2M {
                                segment_id: addr.segment_id,
                                unit_2m: base_unit + sb as u16,
                            });
                        }
                    }
                    if cow_tail.is_some() {
                        deferred.push(PendingReclaim::Unit2M {
                            segment_id: addr.segment_id,
                            unit_2m: base_unit + last_kept_sb as u16,
                        });
                    }
                    demote_deltas = match state.allocator.plan_demote_large_64m_to_2m(
                        addr.segment_id,
                        slab,
                        demote_keep,
                    ) {
                        Ok(d) => d,
                        Err(err) => {
                            state
                                .allocator
                                .rollback_tentative_alloc(&alloc_deltas, &new_segments);
                            for ns in &new_segments {
                                state.segments.remove(&ns.segment_id);
                            }
                            return Err(err);
                        }
                    };
                    pending_demote = Some((addr.segment_id, slab, demote_keep));

                    let mut kept_map = [None; SUBBLOCKS_PER_CHUNK];
                    for (sb, slot) in kept_map.iter_mut().enumerate().take(last_kept_sb + 1) {
                        if sb == last_kept_sb
                            && let Some(new_slot) = cow_tail
                        {
                            *slot = Some(new_slot);
                        } else if (meta.subblock_valid_bitmap & (1u32 << sb)) != 0 {
                            *slot = Some((addr.segment_id, base_unit + sb as u16));
                        }
                    }
                    meta.tier = SlotTier::Medium2M;
                    meta.single_slot_addr = None;
                    meta.extent_runs = coalesce_extent_runs(&kept_map);
                    meta.subblock_valid_bitmap &= keep_sb_mask;
                } else if meta.tier == SlotTier::Medium2M {
                    let mut map = expand_extent_runs(&meta.extent_runs);
                    if let Some(new_slot) = cow_tail
                        && let Some((old_seg, old_u)) = map[last_kept_sb].replace(new_slot)
                    {
                        deferred.push(PendingReclaim::Unit2M {
                            segment_id: old_seg,
                            unit_2m: old_u,
                        });
                    }
                    for slot in map.iter_mut().skip(last_kept_sb + 1) {
                        if let Some((seg_id, unit_2m)) = slot.take() {
                            freed_2m_subblocks += 1;
                            deferred.push(PendingReclaim::Unit2M {
                                segment_id: seg_id,
                                unit_2m,
                            });
                        }
                    }
                    meta.extent_runs = coalesce_extent_runs(&map);
                    meta.subblock_valid_bitmap &= keep_sb_mask;
                }

                meta.committed_version = new_ver;
                meta.logical_byte_len = req.new_len;
                meta.truncate_seq = meta.truncate_seq.max(req.truncate_seq);
            }
            SlotTier::Empty | SlotTier::EphemeralFifo4K => {}
        }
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
        .stage_seg_meta_deltas(&mut batch, state.slice_id, &alloc_deltas);
    shared
        .meta_store
        .stage_seg_meta_deltas(&mut batch, state.slice_id, &demote_deltas);
    shared
        .meta_store
        .stage_put_chunk_meta(&mut batch, req.chunk_id, &meta)?;
    shared
        .meta_store
        .stage_slice_seq_watermark(&mut batch, state.slice_id, new_seq);
    if let Err(err) = shared.kv.commit_batch(batch, shared.config.sync_wal).await {
        state
            .allocator
            .rollback_tentative_alloc(&alloc_deltas, &new_segments);
        for ns in &new_segments {
            state.segments.remove(&ns.segment_id);
        }
        return Err(err);
    }
    if let Some((seg_id, slab, keep_mask)) = pending_demote {
        let _ = state
            .allocator
            .demote_large_64m_to_2m(seg_id, slab, keep_mask)?;
    }
    register_meta_owners(&mut state, req.chunk_id, &meta);
    if zeroed_4k_sectors > 0 {
        shared
            .counters
            .truncate_sector_overwrites
            .fetch_add(u64::from(zeroed_4k_sectors), Ordering::Relaxed);
    }
    {
        slice.sync_state.lock().bump_epoch(req.chunk_id);
    }
    state.next_seq = new_seq.saturating_add(1);

    if !deferred.is_empty() {
        state
            .pending_reclaims
            .entry(req.chunk_id)
            .or_default()
            .extend(deferred);
        shared.reap_unpinned_in_slice(slice, &mut state).await?;
    }

    Ok(TruncateChunkResp {
        chunk_id: req.chunk_id,
        old_len,
        new_len: req.new_len,
        freed_2m_subblocks,
        zeroed_4k_sectors,
    })
}

/// Layer-4 idle evacuation of `1 <= popcount <= 3` sparse slabs in one virtual slice.
///
/// Skips slabs with any pinned (`active_dma_pins > 0`) or `Dirty` chunk, CoW-relocates live
/// `2 MiB` / `256 KiB` slots into `partial_slabs[31..=4]` (or fuller non-source slabs via
/// `AllocIntent::CowTurnover`), atomically updates `LocalChunkMeta` + `SliceSegMeta`, and reclaims
/// contiguous `64 MiB` slabs!
pub(crate) async fn evacuate_sparse_slabs_in_slice<K: KvEngine>(
    shared: &TargetShared<K>,
    slice: &SliceRuntime,
    max_slabs: usize,
) -> Result<EvacuationReport> {
    if max_slabs == 0 {
        return Ok(EvacuationReport::default());
    }
    let mut state = slice.state.lock().await;
    shared.reap_unpinned_in_slice(slice, &mut state).await?;
    shared.ensure_owners_hydrated(&mut state).await?;

    let candidates = state.allocator.sparse_evacuation_candidates();
    let mut report = EvacuationReport::default();

    for (src_seg_id, src_slab_idx) in candidates {
        if report.slabs_reclaimed >= max_slabs {
            break;
        }
        let allocated = state
            .allocator
            .allocated_units_in_slab(src_seg_id, src_slab_idx);
        if allocated.is_empty() || allocated.len() > 3 {
            continue;
        }

        // Gather all owning chunks and verify none are pinned or Dirty.
        let mut owner_chunks = HashSet::new();
        let mut all_owners_known = true;
        for (unit_2m, subslots) in &allocated {
            if subslots.is_empty() {
                if let Some(&cid) = state.unit_owner_2m.get(&(src_seg_id, *unit_2m)) {
                    owner_chunks.insert(cid);
                } else {
                    all_owners_known = false;
                }
            } else {
                for &sub in subslots {
                    if let Some(&cid) = state.unit_owner_256k.get(&(src_seg_id, sub)) {
                        owner_chunks.insert(cid);
                    } else {
                        all_owners_known = false;
                    }
                }
            }
        }
        if !all_owners_known {
            continue;
        }

        let pinned_or_dirty = {
            let sync = slice.sync_state.lock();
            owner_chunks.iter().any(|&cid| {
                sync.active_pins(cid) > 0
                    || sync.active_dirty.contains_key(&cid)
                    || state.pending_reclaims.contains_key(&cid)
            })
        };
        if pinned_or_dirty {
            report.slabs_skipped_pinned += 1;
            continue;
        }

        // Relocate every occupied unit in this sparse slab.
        let mut slab_completely_moved = true;
        for (src_unit_2m, subslots) in allocated {
            if subslots.is_empty() {
                let cid = *state
                    .unit_owner_2m
                    .get(&(src_seg_id, src_unit_2m))
                    .expect("checked above");
                let Some(mut meta) = shared.meta_store.get_chunk_meta(&*shared.kv, cid).await?
                else {
                    state.unit_owner_2m.remove(&(src_seg_id, src_unit_2m));
                    slab_completely_moved = false;
                    break;
                };
                if (meta.state_flags
                    & (CHUNK_STATE_DIRTY
                        | CHUNK_STATE_REDIRECTED_TOMBSTONE
                        | CHUNK_STATE_WRITE_FROZEN))
                    != 0
                    || meta.tier != SlotTier::Medium2M
                {
                    slab_completely_moved = false;
                    break;
                }
                let Some(sb_idx) = expand_extent_runs(&meta.extent_runs)
                    .iter()
                    .position(|s| *s == Some((src_seg_id, src_unit_2m)))
                else {
                    state.unit_owner_2m.remove(&(src_seg_id, src_unit_2m));
                    slab_completely_moved = false;
                    break;
                };
                let Some(((dst_seg_id, dst_unit_2m), set_delta)) = state
                    .allocator
                    .alloc_evacuation_dest_2m((src_seg_id, src_slab_idx))?
                else {
                    slab_completely_moved = false;
                    break;
                };
                let new_runs = replace_unit_in_extent_runs(
                    &meta.extent_runs,
                    src_seg_id,
                    src_unit_2m,
                    dst_seg_id,
                    dst_unit_2m,
                )
                .expect("source unit verified present above");
                let copy_len = align_up_4k(subblock_valid_len(meta.logical_byte_len, sb_idx))
                    .max(CRC_BLOCK_SIZE_BYTES);
                meta.extent_runs = new_runs;

                relocate_slot_and_commit(
                    shared,
                    slice,
                    &mut state,
                    cid,
                    &meta,
                    (src_seg_id, unit_2m_data_offset(src_unit_2m)),
                    (dst_seg_id, unit_2m_data_offset(dst_unit_2m)),
                    copy_len,
                    &[set_delta],
                    PendingReclaim::Unit2M {
                        segment_id: src_seg_id,
                        unit_2m: src_unit_2m,
                    },
                )
                .await?;
                // Destination slot is durably committed: update reverse ownership BEFORE
                // attempting post-commit source-slot reap (never roll back `dst` if reap fails).
                state.unit_owner_2m.insert((dst_seg_id, dst_unit_2m), cid);
                report.units_relocated += 1;
                shared.reap_unpinned_in_slice(slice, &mut state).await?;
                if state.pending_reclaims.contains_key(&cid) {
                    slab_completely_moved = false;
                    report.slabs_skipped_pinned += 1;
                }
            } else {
                for sub_256k in subslots {
                    let cid = *state
                        .unit_owner_256k
                        .get(&(src_seg_id, sub_256k))
                        .expect("checked above");
                    let Some(mut meta) = shared.meta_store.get_chunk_meta(&*shared.kv, cid).await?
                    else {
                        state.unit_owner_256k.remove(&(src_seg_id, sub_256k));
                        slab_completely_moved = false;
                        break;
                    };
                    if (meta.state_flags
                        & (CHUNK_STATE_DIRTY
                            | CHUNK_STATE_REDIRECTED_TOMBSTONE
                            | CHUNK_STATE_WRITE_FROZEN))
                        != 0
                        || meta.tier != SlotTier::SubSlot256K
                    {
                        slab_completely_moved = false;
                        break;
                    }
                    let Some(src_addr) = meta.single_slot_addr else {
                        state.unit_owner_256k.remove(&(src_seg_id, sub_256k));
                        slab_completely_moved = false;
                        break;
                    };
                    if src_addr.segment_id != src_seg_id || src_addr.unit_index != sub_256k {
                        state.unit_owner_256k.remove(&(src_seg_id, sub_256k));
                        slab_completely_moved = false;
                        break;
                    }
                    let Some((dst_addr, set_deltas)) = state
                        .allocator
                        .alloc_evacuation_dest_256k((src_seg_id, src_slab_idx))?
                    else {
                        slab_completely_moved = false;
                        break;
                    };
                    let copy_len =
                        align_up_4k(meta.logical_byte_len as usize).max(CRC_BLOCK_SIZE_BYTES);
                    meta.single_slot_addr = Some(dst_addr);

                    relocate_slot_and_commit(
                        shared,
                        slice,
                        &mut state,
                        cid,
                        &meta,
                        (src_seg_id, subslot_256k_data_offset(src_addr)),
                        (dst_addr.segment_id, subslot_256k_data_offset(dst_addr)),
                        copy_len,
                        &set_deltas,
                        PendingReclaim::SubSlot256K {
                            segment_id: src_seg_id,
                            subslot_256k: sub_256k,
                        },
                    )
                    .await?;
                    // Destination slot is durably committed: update reverse ownership BEFORE
                    // attempting post-commit source-slot reap (never roll back `dst` if reap fails).
                    state
                        .unit_owner_256k
                        .insert((dst_addr.segment_id, dst_addr.unit_index), cid);
                    report.units_relocated += 1;
                    shared.reap_unpinned_in_slice(slice, &mut state).await?;
                    if state.pending_reclaims.contains_key(&cid) {
                        slab_completely_moved = false;
                        report.slabs_skipped_pinned += 1;
                    }
                }
            }
        }

        if slab_completely_moved {
            report.slabs_reclaimed += 1;
        }
    }

    Ok(report)
}

#[allow(clippy::too_many_arguments)]
async fn relocate_slot_and_commit<K: KvEngine>(
    shared: &TargetShared<K>,
    slice: &SliceRuntime,
    state: &mut SliceState,
    cid: ChunkId,
    meta: &LocalChunkMeta,
    (src_seg_id, src_off): (u16, u64),
    (dst_seg_id, dst_off): (u16, u64),
    copy_len: usize,
    set_deltas: &[(u16, SliceSegMetaDelta)],
    reclaim: PendingReclaim,
) -> Result<()> {
    let commit_res: Result<()> = async {
        let src_seg = shared.get_or_open_segment(state, src_seg_id).await?;
        let dst_seg = shared.get_or_open_segment(state, dst_seg_id).await?;
        let buf = shared.pool.alloc_for_len(HopChannel::AdminBg, copy_len)?;
        let buf = src_seg.read_blocks_verified(src_off, buf, copy_len).await?;
        let crcs = compute_subblock_crc_vec(&buf[..copy_len]);
        let wslice = buf.freeze_len(copy_len)?;
        dst_seg
            .write_blocks_with_crcs(
                &shared.pool,
                HopChannel::AdminBg,
                dst_off,
                wslice,
                &crcs,
                shared.config.sync_data_on_write,
            )
            .await?;

        slice.sync_state.lock().bump_epoch(cid);
        let mut batch = shared.kv.write_batch();
        shared
            .meta_store
            .stage_put_chunk_meta(&mut batch, cid, meta)?;
        shared
            .meta_store
            .stage_seg_meta_deltas(&mut batch, state.slice_id, set_deltas);
        shared
            .kv
            .commit_batch(batch, shared.config.sync_wal)
            .await?;
        Ok(())
    }
    .await;

    if let Err(err) = commit_res {
        state.allocator.rollback_tentative_alloc(set_deltas, &[]);
        return Err(err);
    }

    slice.sync_state.lock().bump_epoch(cid);
    state.pending_reclaims.entry(cid).or_default().push(reclaim);
    Ok(())
}
