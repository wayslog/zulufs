//! Durable chunk lifecycle maintenance: `delete_chunk`, `truncate_chunk` (single-`4 KiB`-sector
//! `DIO_OVERWRITE` zeroing without hole-punching), and Layer-4 `popcount <= 3` sparse-slab evacuation.

use std::collections::HashSet;
use std::sync::atomic::Ordering;

use zulufs_common::{
    CHUNK_STATE_CLEAN, CHUNK_STATE_DIRTY, CRC_BLOCK_SIZE_BYTES, ChunkId, ChunkVersion, Result,
    SUBBLOCK_SIZE_BYTES, SUBBLOCKS_PER_CHUNK, SliceSeq, SlotTier, ZulufsError,
    compute_subblock_crc_vec, crc32c_block_4k,
};
use zulufs_io::{BufClass, HopChannel};
use zulufs_kv::{KvEngine, SliceSegMetaDelta};

use crate::engine::slot_allocator::{
    AllocIntent, UNITS_2M_PER_SLAB, coalesce_extent_runs, expand_extent_runs,
};
use crate::worker::slice_state::{
    PendingReclaim, SliceRuntime, TargetShared, align_up_4k, collect_meta_reclaims,
    register_meta_owners, replace_unit_in_extent_runs, resolve_subblock_unit, subblock_valid_len,
    subslot_256k_data_offset, unit_2m_data_offset,
};
use crate::worker::types::{EvacuationReport, TruncateChunkReq, TruncateChunkResp};

struct OpsMutationGuard<'a> {
    slice: &'a SliceRuntime,
    chunk_id: ChunkId,
}

impl Drop for OpsMutationGuard<'_> {
    fn drop(&mut self) {
        self.slice.sync_state.lock().end_mutation(self.chunk_id);
    }
}

/// Deletes a durable chunk, freeing its `TinyKV` version or `Physical Slot`(s) once `active_dma_pins == 0`.
pub(crate) async fn delete_chunk<K: KvEngine>(
    shared: &TargetShared<K>,
    slice: &SliceRuntime,
    chunk_id: ChunkId,
) -> Result<bool> {
    {
        slice.sync_state.lock().begin_mutation(chunk_id);
    }
    let _guard = OpsMutationGuard { slice, chunk_id };

    let mut state = slice.state.lock().await;
    shared.reap_unpinned_in_slice(slice, &mut state).await?;

    let cached_dirty = slice.sync_state.lock().active_dirty.remove(chunk_id);
    let meta = match cached_dirty {
        Some(m) => Some(m),
        None => shared
            .meta_store
            .get_chunk_meta(&*shared.kv, chunk_id)
            .await?,
    };
    let Some(meta) = meta else {
        return Ok(false);
    };
    state.dirty_new_logical_len.remove(&chunk_id);

    let mut reclaims = collect_meta_reclaims(chunk_id, &meta);
    if let Some(shadow) = &meta.shadow_desc {
        match shadow.shadow_tier {
            SlotTier::SubSlot256K => {
                if let Some(a) = shadow.shadow_single_addr {
                    reclaims.push(PendingReclaim::SubSlot256K {
                        segment_id: a.segment_id,
                        subslot_256k: a.unit_index,
                    });
                }
            }
            SlotTier::Medium2M => {
                for run in &shadow.shadow_extent_runs {
                    for i in 0..run.subblock_count {
                        reclaims.push(PendingReclaim::Unit2M {
                            segment_id: run.segment_id,
                            unit_2m: run.start_2m_unit + u16::from(i),
                        });
                    }
                }
            }
            SlotTier::Large64M => {
                if let Some(a) = shadow.shadow_single_addr {
                    reclaims.push(PendingReclaim::Large64M {
                        segment_id: a.segment_id,
                        slab_idx: a.unit_index as u16,
                    });
                }
            }
            _ => {}
        }
    }

    let mut batch = shared.kv.write_batch();
    shared
        .meta_store
        .stage_delete_chunk_meta(&mut batch, chunk_id);
    shared.kv.commit_batch(batch, shared.config.sync_wal).await?;
    {
        slice.sync_state.lock().bump_epoch(chunk_id);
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

/// Shrinks `req.chunk_id` to `req.new_len` without ever invoking hole-punching (`ADR-0009`):
/// - Zero-fills ONLY the single straddled `4 KiB` sector via `DIO_OVERWRITE` (updating its `4 KiB` `CRC32C`),
/// - Clears upper `subblock_valid_bitmap` bits,
/// - Returns whole freed `2 MiB` tail sub-blocks directly to `FreeSlot` (respecting `active_dma_pins`).
pub(crate) async fn truncate_chunk<K: KvEngine>(
    shared: &TargetShared<K>,
    slice: &SliceRuntime,
    req: TruncateChunkReq,
) -> Result<TruncateChunkResp> {
    {
        slice.sync_state.lock().begin_mutation(req.chunk_id);
    }
    let _guard = OpsMutationGuard {
        slice,
        chunk_id: req.chunk_id,
    };

    let mut state = slice.state.lock().await;
    shared.reap_unpinned_in_slice(slice, &mut state).await?;

    let mut meta = shared
        .meta_store
        .get_chunk_meta(&*shared.kv, req.chunk_id)
        .await?
        .ok_or(ZulufsError::ChunkNotFound(req.chunk_id))?;

    if (meta.state_flags & CHUNK_STATE_DIRTY) != 0 {
        return Err(ZulufsError::InvalidArgument(format!(
            "cannot truncate chunk {:?} while Dirty",
            req.chunk_id
        )));
    }

    let old_len = meta.logical_byte_len;
    if req.new_len >= old_len {
        meta.truncate_seq = meta.truncate_seq.max(req.truncate_seq);
        let mut batch = shared.kv.write_batch();
        shared
            .meta_store
            .stage_put_chunk_meta(&mut batch, req.chunk_id, &meta)?;
        shared.kv.commit_batch(batch, shared.config.sync_wal).await?;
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
    let mut seg_deltas: Vec<(u16, SliceSegMetaDelta)> = Vec::new();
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
                let alloc = state.allocator.alloc_subslot_256k(AllocIntent::CowTurnover)?;
                seg_deltas.extend(alloc.deltas);
                let mut base_puts = alloc.new_segments;

                let aligned = align_up_4k(req.new_len as usize);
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
                .await?;
                if req.new_len as usize % CRC_BLOCK_SIZE_BYTES != 0 {
                    zeroed_4k_sectors = 1;
                    shared
                        .counters
                        .truncate_sector_overwrites
                        .fetch_add(1, Ordering::Relaxed);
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
                register_meta_owners(&mut state, req.chunk_id, &meta);

                let mut batch = shared.kv.write_batch();
                for ns in base_puts.drain(..) {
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
                    .stage_put_chunk_meta(&mut batch, req.chunk_id, &meta)?;
                shared
                    .meta_store
                    .stage_slice_seq_watermark(&mut batch, state.slice_id, new_seq);
                shared.kv.commit_batch(batch, shared.config.sync_wal).await?;
                {
                    slice.sync_state.lock().bump_epoch(req.chunk_id);
                }
                state.next_seq = new_seq.saturating_add(1);
                state
                    .pending_reclaims
                    .entry(req.chunk_id)
                    .or_default()
                    .extend(deferred);
                shared.reap_unpinned_in_slice(slice, &mut state).await?;
                return Ok(TruncateChunkResp {
                    chunk_id: req.chunk_id,
                    old_len,
                    new_len: req.new_len,
                    freed_2m_subblocks,
                    zeroed_4k_sectors,
                });
            }
            SlotTier::SubSlot256K => {
                if let Some(addr) = meta.single_slot_addr
                    && req.new_len as usize % CRC_BLOCK_SIZE_BYTES != 0
                {
                    let sector_off = (req.new_len as usize / CRC_BLOCK_SIZE_BYTES)
                        * CRC_BLOCK_SIZE_BYTES;
                    let keep_in_sector = req.new_len as usize % CRC_BLOCK_SIZE_BYTES;
                    zero_single_4k_sector(
                        shared,
                        &mut state,
                        addr.segment_id,
                        subslot_256k_data_offset(addr) + sector_off as u64,
                        keep_in_sector,
                    )
                    .await?;
                    zeroed_4k_sectors = 1;
                }
                meta.committed_version = new_ver;
                meta.logical_byte_len = req.new_len;
                meta.truncate_seq = meta.truncate_seq.max(req.truncate_seq);
            }
            SlotTier::Medium2M | SlotTier::Large64M => {
                let last_kept_sb = ((req.new_len - 1) as usize) / SUBBLOCK_SIZE_BYTES;
                let off_in_sb = (req.new_len as usize) - last_kept_sb * SUBBLOCK_SIZE_BYTES;
                if off_in_sb % CRC_BLOCK_SIZE_BYTES != 0
                    && (meta.subblock_valid_bitmap & (1u32 << last_kept_sb)) != 0
                    && let Some((seg_id, unit_2m)) = resolve_subblock_unit(&meta, last_kept_sb)
                {
                    let sector_off = (off_in_sb / CRC_BLOCK_SIZE_BYTES) * CRC_BLOCK_SIZE_BYTES;
                    let keep_in_sector = off_in_sb % CRC_BLOCK_SIZE_BYTES;
                    zero_single_4k_sector(
                        shared,
                        &mut state,
                        seg_id,
                        unit_2m_data_offset(unit_2m) + sector_off as u64,
                        keep_in_sector,
                    )
                    .await?;
                    zeroed_4k_sectors = 1;
                }

                let keep_sb_mask: u32 = if last_kept_sb == SUBBLOCKS_PER_CHUNK - 1 {
                    u32::MAX
                } else {
                    (1u32 << (last_kept_sb + 1)) - 1
                };

                if meta.tier == SlotTier::Large64M && last_kept_sb < SUBBLOCKS_PER_CHUNK - 1 {
                    let addr = meta.single_slot_addr.expect("Large64M addr");
                    let slab = addr.unit_index as u16;
                    let base_unit = slab * (UNITS_2M_PER_SLAB as u16);
                    let freed_mask = meta.subblock_valid_bitmap & !keep_sb_mask;
                    freed_2m_subblocks = freed_mask.count_ones();

                    // Always keep freed tail sub-blocks allocated until after commit_batch +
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
                    seg_deltas.extend(state.allocator.demote_large_64m_to_2m(
                        addr.segment_id,
                        slab,
                        demote_keep,
                    )?);

                    let mut kept_map = [None; SUBBLOCKS_PER_CHUNK];
                    for (sb, slot) in kept_map.iter_mut().enumerate().take(last_kept_sb + 1) {
                        if (meta.subblock_valid_bitmap & (1u32 << sb)) != 0 {
                            *slot = Some((addr.segment_id, base_unit + sb as u16));
                        }
                    }
                    meta.tier = SlotTier::Medium2M;
                    meta.single_slot_addr = None;
                    meta.extent_runs = coalesce_extent_runs(&kept_map);
                    meta.subblock_valid_bitmap &= keep_sb_mask;
                    register_meta_owners(&mut state, req.chunk_id, &meta);
                } else if meta.tier == SlotTier::Medium2M {
                    let mut map = expand_extent_runs(&meta.extent_runs);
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
    shared
        .meta_store
        .stage_seg_meta_deltas(&mut batch, state.slice_id, &seg_deltas);
    shared
        .meta_store
        .stage_put_chunk_meta(&mut batch, req.chunk_id, &meta)?;
    shared
        .meta_store
        .stage_slice_seq_watermark(&mut batch, state.slice_id, new_seq);
    shared.kv.commit_batch(batch, shared.config.sync_wal).await?;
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

async fn zero_single_4k_sector<K: KvEngine>(
    shared: &TargetShared<K>,
    state: &mut crate::worker::slice_state::SliceState,
    segment_id: u16,
    data_offset: u64,
    keep_bytes: usize,
) -> Result<()> {
    let seg = shared.get_or_open_segment(state, segment_id).await?;
    let mut buf = shared
        .pool
        .alloc(HopChannel::ClientHop1, BufClass::Size16K)?;
    seg.read_blocks_verified(data_offset, &mut buf, CRC_BLOCK_SIZE_BYTES)
        .await?;
    buf[keep_bytes..CRC_BLOCK_SIZE_BYTES].fill(0);
    let new_crc = crc32c_block_4k(&buf[..CRC_BLOCK_SIZE_BYTES]);
    let slice_buf = buf.freeze_len(CRC_BLOCK_SIZE_BYTES)?;
    seg.write_blocks_with_crcs(
        &shared.pool,
        HopChannel::ClientHop1,
        data_offset,
        slice_buf,
        &[new_crc],
        shared.config.sync_data_on_write,
    )
    .await?;
    shared
        .counters
        .truncate_sector_overwrites
        .fetch_add(1, Ordering::Relaxed);
    Ok(())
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
            owner_chunks
                .iter()
                .any(|&cid| sync.active_pins(cid) > 0 || sync.active_dirty.get(cid).is_some())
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
                let Some(mut meta) = shared.meta_store.get_chunk_meta(&*shared.kv, cid).await? else {
                    slab_completely_moved = false;
                    break;
                };
                if (meta.state_flags & CHUNK_STATE_DIRTY) != 0 {
                    slab_completely_moved = false;
                    break;
                }

                let Some(((dst_seg_id, dst_unit_2m), set_delta)) = state
                    .allocator
                    .alloc_evacuation_dest_2m((src_seg_id, src_slab_idx))?
                else {
                    slab_completely_moved = false;
                    break;
                };

                // Find which sub-block of `cid` lives in `(src_seg_id, src_unit_2m)` to copy exact valid bytes.
                let map = expand_extent_runs(&meta.extent_runs);
                let sb_idx = map
                    .iter()
                    .position(|s| *s == Some((src_seg_id, src_unit_2m)))
                    .unwrap_or(0);
                let copy_len = align_up_4k(subblock_valid_len(meta.logical_byte_len, sb_idx))
                    .max(CRC_BLOCK_SIZE_BYTES);

                let src_seg = shared.get_or_open_segment(&mut state, src_seg_id).await?;
                let dst_seg = shared.get_or_open_segment(&mut state, dst_seg_id).await?;
                let mut buf = shared
                    .pool
                    .alloc(HopChannel::AdminBg, BufClass::for_len(copy_len)?)?;
                src_seg
                    .read_blocks_verified(unit_2m_data_offset(src_unit_2m), &mut buf, copy_len)
                    .await?;
                let crcs = compute_subblock_crc_vec(&buf[..copy_len]);
                let wslice = buf.freeze_len(copy_len)?;
                dst_seg
                    .write_blocks_with_crcs(
                        &shared.pool,
                        HopChannel::AdminBg,
                        unit_2m_data_offset(dst_unit_2m),
                        wslice,
                        &crcs,
                        shared.config.sync_data_on_write,
                    )
                    .await?;

                let Some(new_runs) = replace_unit_in_extent_runs(
                    &meta.extent_runs,
                    src_seg_id,
                    src_unit_2m,
                    dst_seg_id,
                    dst_unit_2m,
                ) else {
                    slab_completely_moved = false;
                    break;
                };
                meta.extent_runs = new_runs;
                meta.state_flags = CHUNK_STATE_CLEAN;

                {
                    slice.sync_state.lock().begin_mutation(cid);
                }
                let _guard = OpsMutationGuard {
                    slice,
                    chunk_id: cid,
                };
                let mut batch = shared.kv.write_batch();
                shared
                    .meta_store
                    .stage_put_chunk_meta(&mut batch, cid, &meta)?;
                shared
                    .meta_store
                    .stage_seg_meta_deltas(&mut batch, state.slice_id, &[set_delta]);
                shared.kv.commit_batch(batch, shared.config.sync_wal).await?;
                {
                    slice.sync_state.lock().bump_epoch(cid);
                }
                drop(_guard);

                state.unit_owner_2m.insert((dst_seg_id, dst_unit_2m), cid);
                state
                    .pending_reclaims
                    .entry(cid)
                    .or_default()
                    .push(PendingReclaim::Unit2M {
                        segment_id: src_seg_id,
                        unit_2m: src_unit_2m,
                    });
                shared.reap_unpinned_in_slice(slice, &mut state).await?;
                if state.pending_reclaims.contains_key(&cid) {
                    slab_completely_moved = false;
                    report.slabs_skipped_pinned += 1;
                }
                report.units_relocated += 1;
            } else {
                // Evacuate each 256 KiB sub-slot in this carrier unit.
                for sub_256k in subslots {
                    let cid = *state
                        .unit_owner_256k
                        .get(&(src_seg_id, sub_256k))
                        .expect("checked above");
                    let Some(mut meta) = shared.meta_store.get_chunk_meta(&*shared.kv, cid).await?
                    else {
                        slab_completely_moved = false;
                        break;
                    };
                    let Some((dst_addr, set_deltas)) = state
                        .allocator
                        .alloc_evacuation_dest_256k((src_seg_id, src_slab_idx))?
                    else {
                        slab_completely_moved = false;
                        break;
                    };
                    let copy_len = align_up_4k(meta.logical_byte_len as usize).max(CRC_BLOCK_SIZE_BYTES);
                    let src_addr = meta.single_slot_addr.expect("SubSlot256K addr");
                    let src_seg = shared.get_or_open_segment(&mut state, src_seg_id).await?;
                    let dst_seg = shared
                        .get_or_open_segment(&mut state, dst_addr.segment_id)
                        .await?;
                    let mut buf = shared
                        .pool
                        .alloc(HopChannel::AdminBg, BufClass::for_len(copy_len)?)?;
                    src_seg
                        .read_blocks_verified(subslot_256k_data_offset(src_addr), &mut buf, copy_len)
                        .await?;
                    let crcs = compute_subblock_crc_vec(&buf[..copy_len]);
                    let wslice = buf.freeze_len(copy_len)?;
                    dst_seg
                        .write_blocks_with_crcs(
                            &shared.pool,
                            HopChannel::AdminBg,
                            subslot_256k_data_offset(dst_addr),
                            wslice,
                            &crcs,
                            shared.config.sync_data_on_write,
                        )
                        .await?;

                    meta.single_slot_addr = Some(dst_addr);
                    {
                        slice.sync_state.lock().begin_mutation(cid);
                    }
                    let _guard = OpsMutationGuard {
                        slice,
                        chunk_id: cid,
                    };
                    let mut batch = shared.kv.write_batch();
                    shared
                        .meta_store
                        .stage_put_chunk_meta(&mut batch, cid, &meta)?;
                    shared
                        .meta_store
                        .stage_seg_meta_deltas(&mut batch, state.slice_id, &set_deltas);
                    shared.kv.commit_batch(batch, shared.config.sync_wal).await?;
                    {
                        slice.sync_state.lock().bump_epoch(cid);
                    }
                    drop(_guard);

                    state
                        .unit_owner_256k
                        .insert((dst_addr.segment_id, dst_addr.unit_index), cid);
                    state
                        .pending_reclaims
                        .entry(cid)
                        .or_default()
                        .push(PendingReclaim::SubSlot256K {
                            segment_id: src_seg_id,
                            subslot_256k: sub_256k,
                        });
                    shared.reap_unpinned_in_slice(slice, &mut state).await?;
                    if state.pending_reclaims.contains_key(&cid) {
                        slab_completely_moved = false;
                        report.slabs_skipped_pinned += 1;
                    }
                    report.units_relocated += 1;
                }
            }
        }

        if slab_completely_moved {
            report.slabs_reclaimed += 1;
        }
    }

    Ok(report)
}
