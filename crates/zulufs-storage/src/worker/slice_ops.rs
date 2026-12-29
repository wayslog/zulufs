//! Durable chunk lifecycle maintenance: `delete_chunk`, `truncate_chunk` (single-`4 KiB`-sector
//! `DIO_OVERWRITE` zeroing without hole-punching), and Layer-4 `popcount <= 3` sparse-slab evacuation.

use std::collections::HashSet;
use std::sync::atomic::Ordering;

use zulufs_common::{
    CHUNK_STATE_DIRTY, CHUNK_STATE_REDIRECTED_TOMBSTONE, CHUNK_STATE_WRITE_FROZEN,
    CRC_BLOCK_SIZE_BYTES, ChainId, ChainMutationEntry, ChainMutationKind, ChunkId, ChunkVersion,
    LocalChunkMeta, Result, SUBBLOCK_SIZE_BYTES, SUBBLOCKS_PER_CHUNK, SliceSeq, SlotTier,
    ZulufsError, compute_subblock_crc_vec,
};
use zulufs_io::{BufClass, HopChannel};
use zulufs_kv::{KvEngine, SliceSegMetaDelta};

use crate::engine::slot_allocator::{
    AllocIntent, NewlyCreatedSegment, UNITS_2M_PER_SLAB, coalesce_extent_runs, expand_extent_runs,
};
use crate::worker::slice_state::{
    LocalSlice, PendingReclaim, ScopedChunkId, SliceState, WorkerIoEnv, align_up_4k,
    collect_meta_reclaims, collect_slot_reclaims, register_meta_owners,
    replace_unit_in_extent_runs, resolve_subblock_unit, subblock_valid_len,
    subslot_256k_data_offset, unit_2m_data_offset,
};
use crate::worker::slice_write::collect_dsh_reclaims;
use crate::worker::types::{EvacuationReport, TruncateChunkReq, TruncateChunkResp};

/// Deletes a durable chunk, freeing its `TinyKV` version or `Physical Slot`(s) once
/// `active_dma_pins == 0`. When `cutoff_truncate_seq` is `Some(cutoff)`, deletion executes
/// atomically inside `slice.state.lock()` ONLY if `meta.truncate_seq < cutoff`.
pub(crate) async fn delete_chunk_if_seq_lt<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    chain_id: ChainId,
    chunk_id: ChunkId,
    cutoff_truncate_seq: Option<u32>,
) -> Result<bool> {
    let scoped = (chain_id, chunk_id);
    shared.tick_worker(slice.worker_id);
    shared
        .clog_tracker
        .ensure_chain_recovered(&*shared.kv, &shared.meta_store, chain_id)
        .await?;
    slice.sync_state.lock().bump_epoch(scoped);

    let mut state = slice.state.lock().await;
    shared.reap_unpinned_in_slice(slice, &mut state).await?;

    let meta = shared
        .meta_store
        .get_chunk_meta(&*shared.kv, chain_id, chunk_id)
        .await?;
    let all_dsh = shared
        .meta_store
        .scan_dirty_shadows_for_chunk(&*shared.kv, chain_id, chunk_id)
        .await?;
    let Some(meta) = meta else {
        if all_dsh.is_empty() {
            return Ok(false);
        }
        let mut reclaims = Vec::new();
        let mut batch = shared.kv.write_batch();
        for dsh in &all_dsh {
            collect_dsh_reclaims(dsh, &mut reclaims);
            shared.meta_store.stage_delete_dirty_shadow(
                &mut batch,
                chain_id,
                chunk_id,
                dsh.version,
            );
            shared.meta_store.stage_delete_pending_dirty(
                &mut batch,
                chain_id,
                chunk_id,
                dsh.version,
            );
        }
        shared
            .kv
            .commit_batch(batch, shared.config.sync_wal)
            .await?;
        {
            // P2-4: Clear stale `active_dirty` cache entry and bump epoch on orphan-`dsh` delete.
            let mut sync = slice.sync_state.lock();
            sync.active_dirty.remove(&scoped);
            sync.bump_epoch(scoped);
            sync.prune_pin_if_unheld(scoped);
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
        return Ok(true);
    };
    if let Some(cutoff) = cutoff_truncate_seq {
        if (meta.state_flags & CHUNK_STATE_REDIRECTED_TOMBSTONE) != 0 {
            let new_chain_id = shared
                .meta_store
                .get_redirect_hint(&*shared.kv, chain_id, chunk_id)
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

    let mut reclaims = collect_meta_reclaims(chain_id, chunk_id, &meta);
    if let Some(shadow) = &meta.shadow_desc {
        collect_slot_reclaims(
            shadow.shadow_tier,
            shadow.shadow_single_addr,
            &shadow.shadow_extent_runs,
            &mut reclaims,
        );
    }
    for dsh in &all_dsh {
        collect_dsh_reclaims(dsh, &mut reclaims);
    }

    // P0-9: Allocate a strictly monotonic Delete version so `4a`/`4b` `ChainMutationLog` replay
    // NEVER skips a Delete entry with `entry.version <= local_ver`!
    let del_seq = state
        .next_seq
        .max(meta.committed_version.seq.0.saturating_add(1));
    state.next_seq = del_seq.saturating_add(1);
    let del_ver = ChunkVersion::new(meta.committed_version.epoch, SliceSeq(del_seq));

    let cseq = shared.clog_tracker.allocate(chain_id);
    let adv_head = shared.clog_tracker.claim_clog_head_advance(chain_id, cseq);
    let mut batch = shared.kv.write_batch();
    shared
        .meta_store
        .stage_delete_chunk_meta(&mut batch, chain_id, chunk_id);
    for dsh in &all_dsh {
        shared
            .meta_store
            .stage_delete_dirty_shadow(&mut batch, chain_id, chunk_id, dsh.version);
        shared
            .meta_store
            .stage_delete_pending_dirty(&mut batch, chain_id, chunk_id, dsh.version);
    }
    shared
        .meta_store
        .stage_slice_seq_watermark(&mut batch, state.slice_id, del_seq);
    shared.meta_store.stage_put_clog_entry_monotonic(
        &mut batch,
        chain_id,
        &ChainMutationEntry {
            seq: cseq,
            chunk_id,
            version: del_ver,
            kind: ChainMutationKind::Delete {
                cutoff_truncate_seq,
            },
        },
        adv_head,
    )?;
    if let Err(err) = shared.kv.commit_batch(batch, shared.config.sync_wal).await {
        shared.clog_tracker.mark_aborted(chain_id, cseq);
        return Err(err);
    }
    shared.clog_tracker.mark_committed(chain_id, cseq);
    {
        let mut sync = slice.sync_state.lock();
        sync.active_dirty.remove(&scoped);
        sync.bump_epoch(scoped);
        sync.prune_pin_if_unheld(scoped);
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

/// Marks `(chain_id, chunk_id)` with `CHUNK_STATE_REDIRECTED_TOMBSTONE` pointing to `new_chain_id`.
pub(crate) async fn tombstone_redirected_chunk<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    chain_id: ChainId,
    chunk_id: ChunkId,
    new_chain_id: ChainId,
    freeze_only: bool,
) -> Result<()> {
    let scoped = (chain_id, chunk_id);
    shared.tick_worker(slice.worker_id);
    shared
        .clog_tracker
        .ensure_chain_recovered(&*shared.kv, &shared.meta_store, chain_id)
        .await?;
    slice.sync_state.lock().bump_epoch(scoped);

    let mut state = slice.state.lock().await;
    shared.reap_unpinned_in_slice(slice, &mut state).await?;

    let prior_meta = shared
        .meta_store
        .get_chunk_meta(&*shared.kv, chain_id, chunk_id)
        .await?;
    let all_dsh = shared
        .meta_store
        .scan_dirty_shadows_for_chunk(&*shared.kv, chain_id, chunk_id)
        .await?;

    let mut reclaims = Vec::new();
    let tombstone = match prior_meta {
        Some(mut prev) => {
            if freeze_only {
                if (prev.state_flags & CHUNK_STATE_REDIRECTED_TOMBSTONE) != 0 {
                    let existing_hint = shared
                        .meta_store
                        .get_redirect_hint(&*shared.kv, chain_id, chunk_id)
                        .await?;
                    return Err(ZulufsError::ChunkRedirectedRefreshMeta {
                        chunk_id,
                        new_chain_id: existing_hint,
                    });
                }
                for dsh in &all_dsh {
                    collect_dsh_reclaims(dsh, &mut reclaims);
                }
                if (prev.state_flags & CHUNK_STATE_DIRTY) != 0 {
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
                reclaims.extend(collect_meta_reclaims(chain_id, chunk_id, &prev));
                for dsh in &all_dsh {
                    collect_dsh_reclaims(dsh, &mut reclaims);
                }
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

    let cseq_opt = if !freeze_only {
        Some(shared.clog_tracker.allocate(chain_id))
    } else {
        None
    };

    let mut batch = shared.kv.write_batch();
    for dsh in &all_dsh {
        shared
            .meta_store
            .stage_delete_dirty_shadow(&mut batch, chain_id, chunk_id, dsh.version);
        shared
            .meta_store
            .stage_delete_pending_dirty(&mut batch, chain_id, chunk_id, dsh.version);
    }
    shared
        .meta_store
        .stage_put_chunk_meta(&mut batch, chain_id, chunk_id, &tombstone)?;
    if !freeze_only {
        shared
            .meta_store
            .stage_put_redirect_hint(&mut batch, chain_id, chunk_id, new_chain_id);
        if let Some(cseq) = cseq_opt {
            let write_head = shared.clog_tracker.claim_clog_head_advance(chain_id, cseq);
            shared.meta_store.stage_put_clog_entry_monotonic(
                &mut batch,
                chain_id,
                &ChainMutationEntry {
                    seq: cseq,
                    chunk_id,
                    version: tombstone.committed_version,
                    kind: ChainMutationKind::Tombstone { new_chain_id },
                },
                write_head,
            )?;
        }
    }
    if let Err(err) = shared.kv.commit_batch(batch, shared.config.sync_wal).await {
        if let Some(cseq) = cseq_opt {
            shared.clog_tracker.mark_aborted(chain_id, cseq);
        }
        return Err(err);
    }
    if let Some(cseq) = cseq_opt {
        shared.clog_tracker.mark_committed(chain_id, cseq);
    }
    {
        let mut sync = slice.sync_state.lock();
        sync.active_dirty.remove(&scoped);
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
    Ok(())
}

/// Shared helper executing a shrink truncate mutation on `meta` (used by both `truncate_chunk`
/// and `commit_clean_up_to` for `DirtyOpKind::Truncate`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn apply_truncate_in_batch<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    state: &mut SliceState,
    batch: &mut K::Batch,
    chain_id: ChainId,
    chunk_id: ChunkId,
    meta: &mut LocalChunkMeta,
    new_len: u32,
    truncate_seq: u32,
    new_ver: ChunkVersion,
    hop: HopChannel,
    alloc_deltas: &mut Vec<(u16, SliceSegMetaDelta)>,
    new_segments: &mut Vec<NewlyCreatedSegment>,
    pending_demotes: &mut Vec<(u16, u16, u32)>,
    deferred: &mut Vec<PendingReclaim>,
) -> Result<(u32, u32)> {
    let old_len = meta.logical_byte_len;
    if (truncate_seq > 0 && truncate_seq <= meta.truncate_seq) || new_len >= old_len {
        let next_tseq = meta.truncate_seq.max(truncate_seq);
        if meta.tier == SlotTier::TinyKv
            && meta.committed_version != ChunkVersion::ZERO
            && meta.committed_version != new_ver
        {
            let old_ver = meta.committed_version;
            if let Some((_, bytes)) = shared
                .tiny_kv
                .get_verified(&*shared.kv, chain_id, chunk_id, old_ver)
                .await?
            {
                shared.tiny_kv.stage_repair_v1_in_place(
                    batch, chain_id, chunk_id, new_ver, next_tseq, &bytes,
                )?;
                deferred.push(PendingReclaim::TinyKvVersion {
                    chain_id,
                    chunk_id,
                    version: old_ver,
                });
            }
        }
        meta.committed_version = new_ver;
        meta.truncate_seq = next_tseq;
        return Ok((0, 0));
    }

    let mut freed_2m_subblocks = 0u32;
    let mut zeroed_4k_sectors = 0u32;

    if new_len == 0 {
        deferred.extend(collect_meta_reclaims(chain_id, chunk_id, meta));
        if meta.tier == SlotTier::Medium2M {
            freed_2m_subblocks = meta.subblock_valid_bitmap.count_ones();
        } else if meta.tier == SlotTier::Large64M {
            freed_2m_subblocks = SUBBLOCKS_PER_CHUNK as u32;
        }
        meta.committed_version = new_ver;
        meta.logical_byte_len = 0;
        meta.truncate_seq = meta.truncate_seq.max(truncate_seq);
        meta.subblock_valid_bitmap = 0;
        meta.tier = SlotTier::Empty;
        meta.single_slot_addr = None;
        meta.extent_runs.clear();
        return Ok((freed_2m_subblocks, 0));
    }

    match meta.tier {
        SlotTier::TinyKv => {
            let old_ver = meta.committed_version;
            let bytes = shared
                .tiny_kv
                .get_verified(&*shared.kv, chain_id, chunk_id, old_ver)
                .await?
                .map(|(_, b)| b)
                .unwrap_or_default();
            let alloc = state
                .allocator
                .alloc_subslot_256k(AllocIntent::CowTurnover)?;
            alloc_deltas.extend(alloc.deltas);
            new_segments.extend(alloc.new_segments);

            let seg = shared
                .get_or_open_segment(state, alloc.addr.segment_id, hop)
                .await?;
            let aligned = align_up_4k(new_len as usize);
            let mut buf = shared.pool.alloc(hop, BufClass::for_len(aligned)?)?;
            buf[..aligned].fill(0);
            let copy_n = bytes.len().min(new_len as usize);
            buf[..copy_n].copy_from_slice(&bytes[..copy_n]);
            let crcs = compute_subblock_crc_vec(&buf[..aligned]);
            let slice_buf = buf.freeze_len(aligned)?;
            seg.write_blocks_with_crcs(
                &shared.pool,
                hop,
                subslot_256k_data_offset(alloc.addr),
                slice_buf,
                &crcs,
                shared.config.sync_data_on_write,
            )
            .await?;
            if !(new_len as usize).is_multiple_of(CRC_BLOCK_SIZE_BYTES) {
                zeroed_4k_sectors = 1;
            }
            deferred.push(PendingReclaim::TinyKvVersion {
                chain_id,
                chunk_id,
                version: old_ver,
            });
            meta.committed_version = new_ver;
            meta.logical_byte_len = new_len;
            meta.truncate_seq = meta.truncate_seq.max(truncate_seq);
            meta.tier = SlotTier::SubSlot256K;
            meta.single_slot_addr = Some(alloc.addr);
            meta.subblock_valid_bitmap = 1;
        }
        SlotTier::SubSlot256K => {
            if let Some(old_addr) = meta.single_slot_addr
                && !(new_len as usize).is_multiple_of(CRC_BLOCK_SIZE_BYTES)
            {
                let alloc = state
                    .allocator
                    .alloc_subslot_256k(AllocIntent::CowTurnover)?;
                alloc_deltas.extend(alloc.deltas);
                new_segments.extend(alloc.new_segments);
                let aligned = align_up_4k(new_len as usize);
                let old_seg = shared
                    .get_or_open_segment(state, old_addr.segment_id, hop)
                    .await?;
                let new_seg = shared
                    .get_or_open_segment(state, alloc.addr.segment_id, hop)
                    .await?;
                let rbuf = shared.pool.alloc(hop, BufClass::for_len(aligned)?)?;
                let mut rbuf = old_seg
                    .read_blocks_verified(subslot_256k_data_offset(old_addr), rbuf, aligned)
                    .await?;
                rbuf[new_len as usize..aligned].fill(0);
                let crcs = compute_subblock_crc_vec(&rbuf[..aligned]);
                let wslice = rbuf.freeze_len(aligned)?;
                new_seg
                    .write_blocks_with_crcs(
                        &shared.pool,
                        hop,
                        subslot_256k_data_offset(alloc.addr),
                        wslice,
                        &crcs,
                        shared.config.sync_data_on_write,
                    )
                    .await?;
                deferred.push(PendingReclaim::SubSlot256K {
                    segment_id: old_addr.segment_id,
                    subslot_256k: old_addr.unit_index,
                });
                meta.single_slot_addr = Some(alloc.addr);
                zeroed_4k_sectors = 1;
            }
            meta.committed_version = new_ver;
            meta.logical_byte_len = new_len;
            meta.truncate_seq = meta.truncate_seq.max(truncate_seq);
        }
        SlotTier::Medium2M | SlotTier::Large64M => {
            let last_kept_sb = ((new_len - 1) as usize) / SUBBLOCK_SIZE_BYTES;
            let off_in_sb = (new_len as usize) - last_kept_sb * SUBBLOCK_SIZE_BYTES;
            let mut cow_tail: Option<(u16, u16)> = None;

            if !off_in_sb.is_multiple_of(CRC_BLOCK_SIZE_BYTES)
                && (meta.subblock_valid_bitmap & (1u32 << last_kept_sb)) != 0
                && let Some((old_seg_id, old_unit_2m)) = resolve_subblock_unit(meta, last_kept_sb)
            {
                let alloc =
                    state
                        .allocator
                        .alloc_medium_2m_units(1, AllocIntent::CowTurnover, None)?;
                alloc_deltas.extend(alloc.deltas);
                new_segments.extend(alloc.new_segments);
                let (new_seg_id, new_unit_2m) = alloc.units[0];
                let aligned = align_up_4k(off_in_sb);
                let old_seg = shared.get_or_open_segment(state, old_seg_id, hop).await?;
                let new_seg = shared.get_or_open_segment(state, new_seg_id, hop).await?;
                let rbuf = shared.pool.alloc(hop, BufClass::for_len(aligned)?)?;
                let mut rbuf = old_seg
                    .read_blocks_verified(unit_2m_data_offset(old_unit_2m), rbuf, aligned)
                    .await?;
                rbuf[off_in_sb..aligned].fill(0);
                let crcs = compute_subblock_crc_vec(&rbuf[..aligned]);
                let wslice = rbuf.freeze_len(aligned)?;
                new_seg
                    .write_blocks_with_crcs(
                        &shared.pool,
                        hop,
                        unit_2m_data_offset(new_unit_2m),
                        wslice,
                        &crcs,
                        shared.config.sync_data_on_write,
                    )
                    .await?;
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
                let dd = state.allocator.plan_demote_large_64m_to_2m(
                    addr.segment_id,
                    slab,
                    demote_keep,
                )?;
                alloc_deltas.extend(dd);
                pending_demotes.push((addr.segment_id, slab, demote_keep));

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
            meta.logical_byte_len = new_len;
            meta.truncate_seq = meta.truncate_seq.max(truncate_seq);
        }
        SlotTier::Empty | SlotTier::EphemeralFifo4K => {}
    }

    if zeroed_4k_sectors > 0 {
        shared
            .counters
            .truncate_sector_overwrites
            .fetch_add(u64::from(zeroed_4k_sectors), Ordering::Relaxed);
    }
    Ok((freed_2m_subblocks, zeroed_4k_sectors))
}

/// Shrinks `(chain_id, req.chunk_id)` to `req.new_len` without ever invoking hole-punching (`ADR-0009`).
pub(crate) async fn truncate_chunk<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    chain_id: ChainId,
    req: TruncateChunkReq,
) -> Result<TruncateChunkResp> {
    let scoped = (chain_id, req.chunk_id);
    shared.tick_worker(slice.worker_id);
    shared
        .clog_tracker
        .ensure_chain_recovered(&*shared.kv, &shared.meta_store, chain_id)
        .await?;
    slice.sync_state.lock().bump_epoch(scoped);

    let mut state = slice.state.lock().await;
    shared.reap_unpinned_in_slice(slice, &mut state).await?;

    let mut meta = shared
        .meta_store
        .get_chunk_meta(&*shared.kv, chain_id, req.chunk_id)
        .await?
        .ok_or(ZulufsError::ChunkNotFound(req.chunk_id))?;

    if (meta.state_flags & (CHUNK_STATE_REDIRECTED_TOMBSTONE | CHUNK_STATE_WRITE_FROZEN)) != 0 {
        let new_chain_id = shared
            .meta_store
            .get_redirect_hint(&*shared.kv, chain_id, req.chunk_id)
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
    let new_seq = state.next_seq;
    let new_ver = ChunkVersion::new(meta.committed_version.epoch, SliceSeq(new_seq));
    let mut alloc_deltas: Vec<(u16, SliceSegMetaDelta)> = Vec::new();
    let mut new_segments: Vec<NewlyCreatedSegment> = Vec::new();
    let mut pending_demotes: Vec<(u16, u16, u32)> = Vec::new();
    let mut deferred: Vec<PendingReclaim> = Vec::new();

    let mut batch = shared.kv.write_batch();
    let (freed_2m_subblocks, zeroed_4k_sectors) = match apply_truncate_in_batch(
        shared,
        &mut state,
        &mut batch,
        chain_id,
        req.chunk_id,
        &mut meta,
        req.new_len,
        req.truncate_seq,
        new_ver,
        HopChannel::ClientHop1,
        &mut alloc_deltas,
        &mut new_segments,
        &mut pending_demotes,
        &mut deferred,
    )
    .await
    {
        Ok(counts) => counts,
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

    let cseq = shared.clog_tracker.allocate(chain_id);
    let write_head = shared.clog_tracker.claim_clog_head_advance(chain_id, cseq);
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
        .stage_put_chunk_meta(&mut batch, chain_id, req.chunk_id, &meta)?;
    shared
        .meta_store
        .stage_slice_seq_watermark(&mut batch, state.slice_id, new_seq);
    shared.meta_store.stage_put_clog_entry_monotonic(
        &mut batch,
        chain_id,
        &ChainMutationEntry {
            seq: cseq,
            chunk_id: req.chunk_id,
            version: meta.committed_version,
            kind: ChainMutationKind::Truncate {
                new_len: meta.logical_byte_len,
                truncate_seq: meta.truncate_seq,
            },
        },
        write_head,
    )?;
    if let Err(err) = shared.kv.commit_batch(batch, shared.config.sync_wal).await {
        shared.clog_tracker.mark_aborted(chain_id, cseq);
        state
            .allocator
            .rollback_tentative_alloc(&alloc_deltas, &new_segments);
        for ns in &new_segments {
            state.segments.remove(&ns.segment_id);
        }
        return Err(err);
    }
    shared.clog_tracker.mark_committed(chain_id, cseq);
    for (seg_id, slab, keep_mask) in pending_demotes {
        let _ = state
            .allocator
            .demote_large_64m_to_2m(seg_id, slab, keep_mask)?;
    }
    register_meta_owners(&mut state, scoped, &meta);
    slice.sync_state.lock().bump_epoch(scoped);
    state.next_seq = new_seq.saturating_add(1);

    if !deferred.is_empty() {
        state
            .pending_reclaims
            .entry(scoped)
            .or_default()
            .extend(deferred);
        shared.reap_unpinned_in_slice(slice, &mut state).await?;
    }
    slice.refresh_cached_free(&state);

    Ok(TruncateChunkResp {
        chunk_id: req.chunk_id,
        old_len,
        new_len: meta.logical_byte_len,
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
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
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
                let scoped = *state
                    .unit_owner_2m
                    .get(&(src_seg_id, src_unit_2m))
                    .expect("checked above");
                let (chain_id, cid) = scoped;
                let Some(mut meta) = shared
                    .meta_store
                    .get_chunk_meta(&*shared.kv, chain_id, cid)
                    .await?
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
                    scoped,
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
                state
                    .unit_owner_2m
                    .insert((dst_seg_id, dst_unit_2m), scoped);
                report.units_relocated += 1;
                shared.reap_unpinned_in_slice(slice, &mut state).await?;
                if state.pending_reclaims.contains_key(&scoped) {
                    slab_completely_moved = false;
                    report.slabs_skipped_pinned += 1;
                }
            } else {
                for sub_256k in subslots {
                    let scoped = *state
                        .unit_owner_256k
                        .get(&(src_seg_id, sub_256k))
                        .expect("checked above");
                    let (chain_id, cid) = scoped;
                    let Some(mut meta) = shared
                        .meta_store
                        .get_chunk_meta(&*shared.kv, chain_id, cid)
                        .await?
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
                        scoped,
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
                    state
                        .unit_owner_256k
                        .insert((dst_addr.segment_id, dst_addr.unit_index), scoped);
                    report.units_relocated += 1;
                    shared.reap_unpinned_in_slice(slice, &mut state).await?;
                    if state.pending_reclaims.contains_key(&scoped) {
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
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    state: &mut SliceState,
    scoped: ScopedChunkId,
    meta: &LocalChunkMeta,
    (src_seg_id, src_off): (u16, u64),
    (dst_seg_id, dst_off): (u16, u64),
    copy_len: usize,
    set_deltas: &[(u16, SliceSegMetaDelta)],
    reclaim: PendingReclaim,
) -> Result<()> {
    let (chain_id, cid) = scoped;
    let commit_res: Result<()> = async {
        let src_seg = shared
            .get_or_open_segment(state, src_seg_id, HopChannel::AdminBg)
            .await?;
        let dst_seg = shared
            .get_or_open_segment(state, dst_seg_id, HopChannel::AdminBg)
            .await?;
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

        slice.sync_state.lock().bump_epoch(scoped);
        let mut batch = shared.kv.write_batch();
        shared
            .meta_store
            .stage_put_chunk_meta(&mut batch, chain_id, cid, meta)?;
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

    slice.sync_state.lock().bump_epoch(scoped);
    state
        .pending_reclaims
        .entry(scoped)
        .or_default()
        .push(reclaim);
    Ok(())
}

/// Unconditionally replaces `(chain_id, chunk_id)` with an authoritative full-chunk snapshot
/// pulled from `Tail` (`P0-8`: handles `0 B` empty chunks and shrinks `< old_len` cleanly without
/// retaining stale tail bytes or failing on equal `truncate_seq`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn install_full_chunk_snapshot<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    chain_id: ChainId,
    chunk_id: ChunkId,
    committed_version: ChunkVersion,
    truncate_seq: u32,
    bytes: &[u8],
    hop: HopChannel,
) -> Result<LocalChunkMeta> {
    if bytes.len() > zulufs_common::CHUNK_SIZE_BYTES {
        return Err(ZulufsError::InvalidArgument(format!(
            "snapshot len {} exceeds 64 MiB chunk size",
            bytes.len()
        )));
    }
    let scoped = (chain_id, chunk_id);
    shared.tick_worker(slice.worker_id);
    shared
        .clog_tracker
        .ensure_chain_recovered(&*shared.kv, &shared.meta_store, chain_id)
        .await?;
    slice.sync_state.lock().bump_epoch(scoped);

    let mut state = slice.state.lock().await;
    shared.reap_unpinned_in_slice(slice, &mut state).await?;

    let prior = shared
        .meta_store
        .get_chunk_meta(&*shared.kv, chain_id, chunk_id)
        .await?;
    let all_dsh = shared
        .meta_store
        .scan_dirty_shadows_for_chunk(&*shared.kv, chain_id, chunk_id)
        .await?;
    if let Some(ref pm) = prior
        && pm.committed_version >= committed_version
        && (pm.state_flags & CHUNK_STATE_DIRTY) == 0
    {
        return Ok(pm.clone());
    }

    let mut deferred = Vec::new();
    if let Some(ref pm) = prior {
        deferred.extend(collect_meta_reclaims(chain_id, chunk_id, pm));
    }
    for dsh in &all_dsh {
        collect_dsh_reclaims(dsh, &mut deferred);
    }
    // B-P1-4: If installing a TinyKV payload at the exact same `committed_version`, do NOT
    // schedule `TinyKvVersion(committed_version)` for deletion (which would immediately wipe the
    // freshly written TinyKV value during `reap_unpinned_in_slice`!).
    if !bytes.is_empty() && bytes.len() <= zulufs_common::TINY_KV_MAX_BYTES {
        deferred.retain(|r| {
            !matches!(
                r,
                PendingReclaim::TinyKvVersion { version, .. } if *version == committed_version
            )
        });
    }
    if state.next_seq <= committed_version.seq.0 {
        state.next_seq = committed_version.seq.0.saturating_add(1);
    }

    let mut seg_deltas: Vec<(u16, SliceSegMetaDelta)> = Vec::new();
    let mut new_segments: Vec<NewlyCreatedSegment> = Vec::new();
    let mut batch = shared.kv.write_batch();

    let new_meta = if bytes.is_empty() {
        LocalChunkMeta {
            committed_version,
            dirty_version: ChunkVersion::ZERO,
            logical_byte_len: 0,
            truncate_seq,
            subblock_valid_bitmap: 0,
            dirty_subblock_mask: 0,
            tier: SlotTier::Empty,
            state_flags: zulufs_common::CHUNK_STATE_CLEAN,
            slice_id: state.slice_id.0,
            extent_runs: Vec::new(),
            single_slot_addr: None,
            shadow_desc: None,
        }
    } else if bytes.len() <= zulufs_common::TINY_KV_MAX_BYTES {
        shared.tiny_kv.stage_repair_v1_in_place(
            &mut batch,
            chain_id,
            chunk_id,
            committed_version,
            truncate_seq,
            bytes,
        )?;
        LocalChunkMeta {
            committed_version,
            dirty_version: ChunkVersion::ZERO,
            logical_byte_len: bytes.len() as u32,
            truncate_seq,
            subblock_valid_bitmap: 1,
            dirty_subblock_mask: 0,
            tier: SlotTier::TinyKv,
            state_flags: zulufs_common::CHUNK_STATE_CLEAN,
            slice_id: state.slice_id.0,
            extent_runs: Vec::new(),
            single_slot_addr: None,
            shadow_desc: None,
        }
    } else if bytes.len() <= zulufs_common::SUBSLOT_256K_BYTES {
        let alloc = state
            .allocator
            .alloc_subslot_256k(AllocIntent::CowTurnover)?;
        seg_deltas.extend(alloc.deltas);
        new_segments.extend(alloc.new_segments);
        // R5 P1-1: Guard ALL fallible steps (`pool.alloc`, `get_or_open_segment`, NVMe write)
        // so any error rolls back `seg_deltas`, `new_segments`, and `state.segments` cleanly!
        let write_256k_res: Result<()> = async {
            let seg = shared
                .get_or_open_segment(&mut state, alloc.addr.segment_id, hop)
                .await?;
            let aligned = align_up_4k(bytes.len()).max(CRC_BLOCK_SIZE_BYTES);
            let mut buf = shared.pool.alloc(hop, BufClass::for_len(aligned)?)?;
            buf[..aligned].fill(0);
            buf[..bytes.len()].copy_from_slice(bytes);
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
            .await
        }
        .await;
        if let Err(err) = write_256k_res {
            state
                .allocator
                .rollback_tentative_alloc(&seg_deltas, &new_segments);
            for ns in &new_segments {
                state.segments.remove(&ns.segment_id);
            }
            return Err(err);
        }
        LocalChunkMeta {
            committed_version,
            dirty_version: ChunkVersion::ZERO,
            logical_byte_len: bytes.len() as u32,
            truncate_seq,
            subblock_valid_bitmap: 1,
            dirty_subblock_mask: 0,
            tier: SlotTier::SubSlot256K,
            state_flags: zulufs_common::CHUNK_STATE_CLEAN,
            slice_id: state.slice_id.0,
            extent_runs: Vec::new(),
            single_slot_addr: Some(alloc.addr),
            shadow_desc: None,
        }
    } else {
        let num_sbs = bytes
            .len()
            .div_ceil(SUBBLOCK_SIZE_BYTES)
            .min(SUBBLOCKS_PER_CHUNK);
        let mut map = [None; SUBBLOCKS_PER_CHUNK];
        let mut bitmap = 0u32;
        let write_res: Result<()> = async {
            for (sb, slot) in map.iter_mut().enumerate().take(num_sbs) {
                let sb_start = sb * SUBBLOCK_SIZE_BYTES;
                let sb_end = (sb_start + SUBBLOCK_SIZE_BYTES).min(bytes.len());
                let sb_bytes = &bytes[sb_start..sb_end];
                if sb_bytes.is_empty() {
                    continue;
                }
                let alloc =
                    state
                        .allocator
                        .alloc_medium_2m_units(1, AllocIntent::CowTurnover, None)?;
                seg_deltas.extend(alloc.deltas);
                new_segments.extend(alloc.new_segments);
                let (seg_id, unit_2m) = alloc.units[0];
                let seg = shared.get_or_open_segment(&mut state, seg_id, hop).await?;
                let aligned = align_up_4k(sb_bytes.len()).max(CRC_BLOCK_SIZE_BYTES);
                let mut buf = shared.pool.alloc(hop, BufClass::for_len(aligned)?)?;
                buf[..aligned].fill(0);
                buf[..sb_bytes.len()].copy_from_slice(sb_bytes);
                let crcs = compute_subblock_crc_vec(&buf[..aligned]);
                let wslice = buf.freeze_len(aligned)?;
                seg.write_blocks_with_crcs(
                    &shared.pool,
                    hop,
                    unit_2m_data_offset(unit_2m),
                    wslice,
                    &crcs,
                    shared.config.sync_data_on_write,
                )
                .await?;
                *slot = Some((seg_id, unit_2m));
                bitmap |= 1u32 << sb;
            }
            Ok(())
        }
        .await;
        if let Err(err) = write_res {
            state
                .allocator
                .rollback_tentative_alloc(&seg_deltas, &new_segments);
            for ns in &new_segments {
                state.segments.remove(&ns.segment_id);
            }
            return Err(err);
        }
        LocalChunkMeta {
            committed_version,
            dirty_version: ChunkVersion::ZERO,
            logical_byte_len: bytes.len() as u32,
            truncate_seq,
            subblock_valid_bitmap: bitmap,
            dirty_subblock_mask: 0,
            tier: SlotTier::Medium2M,
            state_flags: zulufs_common::CHUNK_STATE_CLEAN,
            slice_id: state.slice_id.0,
            extent_runs: crate::engine::slot_allocator::coalesce_extent_runs(&map),
            single_slot_addr: None,
            shadow_desc: None,
        }
    };

    for dsh in &all_dsh {
        shared
            .meta_store
            .stage_delete_dirty_shadow(&mut batch, chain_id, chunk_id, dsh.version);
        shared
            .meta_store
            .stage_delete_pending_dirty(&mut batch, chain_id, chunk_id, dsh.version);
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
    shared
        .meta_store
        .stage_put_chunk_meta(&mut batch, chain_id, chunk_id, &new_meta)?;
    shared.meta_store.stage_slice_seq_watermark(
        &mut batch,
        state.slice_id,
        state.next_seq.saturating_sub(1),
    );
    let cseq = shared.clog_tracker.allocate(chain_id);
    let adv_head = shared.clog_tracker.claim_clog_head_advance(chain_id, cseq);
    shared.meta_store.stage_put_clog_entry_monotonic(
        &mut batch,
        chain_id,
        &ChainMutationEntry {
            seq: cseq,
            chunk_id,
            version: committed_version,
            kind: ChainMutationKind::Upsert {
                logical_byte_len: new_meta.logical_byte_len,
                truncate_seq: new_meta.truncate_seq,
            },
        },
        adv_head,
    )?;

    if let Err(err) = shared.kv.commit_batch(batch, shared.config.sync_wal).await {
        shared.clog_tracker.mark_aborted(chain_id, cseq);
        state
            .allocator
            .rollback_tentative_alloc(&seg_deltas, &new_segments);
        for ns in &new_segments {
            state.segments.remove(&ns.segment_id);
        }
        return Err(err);
    }
    shared.clog_tracker.mark_committed(chain_id, cseq);
    register_meta_owners(&mut state, scoped, &new_meta);
    {
        let mut sync = slice.sync_state.lock();
        sync.active_dirty.remove(&scoped);
        sync.bump_epoch(scoped);
    }
    if !deferred.is_empty() {
        state
            .pending_reclaims
            .entry(scoped)
            .or_default()
            .extend(deferred);
        shared.reap_unpinned_in_slice(slice, &mut state).await?;
    }
    slice.refresh_cached_free(&state);
    Ok(new_meta)
}
