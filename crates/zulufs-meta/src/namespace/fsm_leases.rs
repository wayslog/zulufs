//! Lease, multi-handle open/close, non-blocking write-buffer downgrade, `flock`, `OrphanInode`,
//! `O(1)` `Truncate`, `Rename` (with `O(depth)` ancestor cycle detection), `ChunkStripe` override,
//! and two-stage `Graveyard` -> `PurgedInodeBitmap` state transitions for [`NamespaceFsm`].

use bytes::Bytes;
use zulufs_common::{
    CHUNK_SIZE_BYTES, ChainId, ChunkAllocMap, ChunkId, ChunkStripeRecord, DirEntry, ExpectedDentry,
    FileType, FlockMode, InodeAttr, InodeId, OpenFileResp, RenameReq, ReserveChunksResp,
    ReserveChunksV2Resp, Result, SealAndAtomicRenameReq, UnlinkReq, WriteBufferMode, ZulufsError,
    dir_name_hash16,
};
use zulufs_kv::{
    CHUNK_STRIPE_KEY_TAG, DirIndexStore, KvEngine, KvWriteBatch, PurgedInodeDelta, RmwOp,
    encode_chunk_stripe_key,
};

use crate::namespace::dir_partition::validate_partition_writable;
use crate::namespace::fsm::{
    DENTRY_GUARD_MISMATCH_PREFIX, NamespaceFsm, aligned_chunks_ceil, validate_name,
};
use crate::namespace::m5_enterprise::{
    MAX_DENSE_RESERVATION_CHUNKS, MAX_DENSE_STEP_CHUNKS, MAX_QUOTA_FILE_SIZE_BYTES,
    QuotaBatchCache, bump_inode_write_cap_gen, charge_inode_size_growth_cached,
    check_and_charge_quota, check_and_charge_quota_cached, clear_inode_write_cap_freeze,
    commit_chunk_reservation_charge_cached, effective_inode_quota_bytes,
    has_finite_byte_quota_cached, inode_max_writable_tail_bytes, load_dir_parent_gen,
    load_inode_quota_reserved_bytes, load_inode_write_cap_freeze, load_inode_write_cap_gen,
    load_shard_write_cap_epoch, plan_chunk_reservation_quota_headroom,
    release_inode_quota_reservation_cached, retire_deleted_directory, retire_inode_quota_bytes,
    stage_dir_parent_gen, stage_inode_quota_reserved_bytes, stage_outbox_item, stage_trash_move,
    try_reserve_chunk_tail_headroom_cached, validate_expected_size_chunks,
    validate_file_size_limit,
};
use crate::namespace::types::*;
use crate::raft_adaptor::GroupCfHandles;

#[inline]
fn has_tail_over_reserved(alloc_map: &ChunkAllocMap, kept: u32) -> bool {
    match alloc_map {
        ChunkAllocMap::Dense { chunk_count } => *chunk_count > kept,
        ChunkAllocMap::Sparse(bm) => bm.iter().any(|c| c >= kept),
    }
}

#[allow(clippy::too_many_arguments)]
fn stage_tail_chunk_reclaims<K: KvEngine>(
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    counters: &mut NamespaceCounters,
    inode_id: InodeId,
    stripe_seed: zulufs_common::StripeSeed,
    alloc_map: &ChunkAllocMap,
    kept: u32,
    cutoff_truncate_seq: u32,
) -> Result<bool> {
    match alloc_map {
        ChunkAllocMap::Dense { chunk_count } => {
            if *chunk_count > kept {
                let tid = counters.next_reclaim_task_id;
                counters.next_reclaim_task_id = counters.next_reclaim_task_id.saturating_add(1);
                stage_deferred_task(
                    cfs,
                    batch,
                    &DeferredReclaimTask::DeleteChunkRangeIfSeqLt {
                        task_id: tid,
                        inode_id,
                        stripe_seed,
                        start_chunk_idx: kept,
                        end_chunk_idx_exclusive: *chunk_count,
                        cutoff_truncate_seq,
                    },
                )?;
                Ok(true)
            } else {
                Ok(false)
            }
        }
        ChunkAllocMap::Sparse(bm) => {
            let mut staged = false;
            for chunk_idx in bm.iter().filter(|&c| c >= kept) {
                let tid = counters.next_reclaim_task_id;
                counters.next_reclaim_task_id = counters.next_reclaim_task_id.saturating_add(1);
                stage_deferred_task(
                    cfs,
                    batch,
                    &DeferredReclaimTask::DeleteChunkIfSeqLt {
                        task_id: tid,
                        inode_id,
                        stripe_seed,
                        chunk_idx,
                        cutoff_truncate_seq,
                    },
                )?;
                staged = true;
            }
            Ok(staged)
        }
    }
}

/// Moves an `nlink == 0` inode into either `OrphanInode` (if ANY reader OR writer handle is open)
/// or `GraveyardInode` (if `0` handles remain).
///
/// Returns `Ok(true)` if the inode remains alive as an open `OrphanInode` (quota stays charged
/// until the last handle closes or expires) and `Ok(false)` if it transitioned directly to
/// `GraveyardInode`.
pub(crate) async fn retire_unlinked_inode<K: KvEngine>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    attr: &InodeAttr,
) -> Result<bool> {
    let open_st = fsm.load_open_state(kv, cfs, attr.inode_id).await?;
    if open_st.has_any_open() {
        let orphan = OrphanInodeRecord {
            inode_id: attr.inode_id,
        };
        let raw = zulufs_common::encode_compact(&orphan)?;
        batch.put(cfs.state_cf, &encode_ino_key(b"R/", attr.inode_id), &raw);
        Ok(true)
    } else {
        enqueue_graveyard(cfs, batch, attr)?;
        Ok(false)
    }
}

fn enqueue_graveyard<B: KvWriteBatch>(
    cfs: GroupCfHandles,
    batch: &mut B,
    attr: &InodeAttr,
) -> Result<()> {
    batch.delete(cfs.state_cf, &encode_ino_key(b"R/", attr.inode_id));
    if attr.file_type == FileType::Regular {
        let rec = GraveyardInodeRecord {
            inode_id: attr.inode_id,
            stripe_seed: attr.stripe_seed,
            alloc_map: attr.alloc_map.clone(),
            has_stripe_overrides: attr.has_stripe_overrides,
        };
        let raw = zulufs_common::encode_compact(&rec)?;
        batch.put(cfs.state_cf, &encode_ino_key(b"G/", attr.inode_id), &raw);
    } else {
        // Symlinks have no physical chunks; drop metadata and any residual open/lock state.
        batch.delete(cfs.state_cf, &encode_ino_key(b"I/", attr.inode_id));
        batch.delete(cfs.state_cf, &encode_ino_key(b"O/", attr.inode_id));
        batch.delete(cfs.state_cf, &encode_ino_key(b"L/", attr.inode_id));
    }
    Ok(())
}

pub(crate) fn stage_deferred_task<B: KvWriteBatch>(
    cfs: GroupCfHandles,
    batch: &mut B,
    task: &DeferredReclaimTask,
) -> Result<()> {
    let raw = zulufs_common::encode_compact(task)?;
    batch.put(cfs.state_cf, &encode_u64_key(b"Q/", task.task_id()), &raw);
    Ok(())
}

async fn stage_pending_redirect_reclaims_from<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    counters: &mut NamespaceCounters,
    inode_id: InodeId,
    min_chunk_idx: u32,
    cutoff_truncate_seq: Option<u32>,
) -> Result<bool> {
    let cr_prefix = encode_pending_chunk_redirect_inode_prefix(inode_id);
    let mut staged = false;
    for (cr_k, cr_v) in kv.scan_prefix(cfs.state_cf, &cr_prefix).await? {
        if cr_k.len() != 15 {
            batch.delete(cfs.state_cf, &cr_k);
            continue;
        }
        let chunk_idx = u32::from_be_bytes(cr_k[11..15].try_into().expect("4 bytes"));
        if chunk_idx < min_chunk_idx {
            continue;
        }
        batch.delete(cfs.state_cf, &cr_k);
        let pending: PendingChunkRedirect = zulufs_common::decode_compact(&cr_v)?;
        let tid = counters.next_reclaim_task_id;
        counters.next_reclaim_task_id = tid.saturating_add(1);
        stage_deferred_task(
            cfs,
            batch,
            &DeferredReclaimTask::DeleteChunkOnChain {
                task_id: tid,
                chain_id: pending.candidate_chain,
                chunk_id: ChunkId::new(inode_id, chunk_idx),
                cutoff_truncate_seq: cutoff_truncate_seq
                    .unwrap_or_else(|| pending.truncate_seq.saturating_add(1)),
            },
        )?;
        staged = true;
    }
    Ok(staged)
}

#[inline]
fn reserved_bytes_fully_charged(attr: &InodeAttr) -> bool {
    u64::from(attr.alloc_map.reserved_upper_bound()).saturating_mul(CHUNK_SIZE_BYTES as u64)
        <= attr.size
}

/// Applies an `O(1)` shrink or expand on `attr` (`0` foreground storage RPCs, `ADR-0009`),
/// trimming `alloc_map` on shrink, preserving `pending_zero_offset` across expand, and staging
/// async `Graveyard` `DeleteChunkIfSeqLt` + boundary `TruncateBoundaryChunk` tasks.
pub(crate) async fn require_and_clear_write_cap_freeze<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    inode_id: InodeId,
    ts_ms: u64,
) -> Result<()> {
    match load_inode_write_cap_freeze(kv, cfs, inode_id).await? {
        Some(exp_ms) if ts_ms < exp_ms => {
            clear_inode_write_cap_freeze(cfs, batch, inode_id);
            Ok(())
        }
        _ => Err(ZulufsError::StaleHandle(format!(
            "WRITE_CAP_REVOKE_REQUIRED:{}",
            inode_id.as_raw()
        ))),
    }
}

#[allow(clippy::too_many_arguments)]
async fn apply_truncate_inner<K: KvEngine>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    counters: &mut NamespaceCounters,
    counters_dirty: &mut bool,
    quota_cache: &mut QuotaBatchCache,
    attr: &mut InodeAttr,
    open_st: &mut InodeOpenState,
    open_st_dirty: &mut bool,
    quota_base_size: u64,
    new_size: u64,
    ts_ms: u64,
    now_ns: i64,
) -> Result<(zulufs_common::InodeTruncateFence, u64)> {
    if attr.file_type != FileType::Regular {
        return Err(ZulufsError::IsADirectory(
            "cannot truncate non-regular file".into(),
        ));
    }
    validate_file_size_limit(new_size)?;
    let old_size = attr.size;
    let mut fence = fsm.load_truncate_fence(kv, cfs, attr.inode_id).await?;
    let has_reserved_above_zero = new_size == 0 && attr.alloc_map.reserved_upper_bound() > 0;
    let has_unreported_writer_chunks = (open_st.total_writer_handles() > 0
        || open_st.crashed_writer_pending_trim)
        && u64::from(attr.alloc_map.reserved_upper_bound()).saturating_mul(CHUNK_SIZE_BYTES as u64)
            > new_size;

    if new_size < old_size || has_reserved_above_zero || has_unreported_writer_chunks {
        let new_seq = attr.truncate_seq.saturating_add(1);
        attr.truncate_seq = new_seq;
        let kept = aligned_chunks_ceil(new_size);
        let old_alloc = attr.alloc_map.clone();

        // Trim `alloc_map` immediately to `kept` chunks so subsequent expands do NOT treat
        // dead pre-truncate chunks as allocated.
        attr.alloc_map = match &old_alloc {
            ChunkAllocMap::Dense { chunk_count } => ChunkAllocMap::Dense {
                chunk_count: (*chunk_count).min(kept),
            },
            ChunkAllocMap::Sparse(bm) => {
                let mut trimmed = bm.clone();
                if kept < u32::MAX {
                    trimmed.remove_range(kept..=u32::MAX);
                }
                ChunkAllocMap::Sparse(trimmed)
            }
        };

        let scheduled_tail_delete = stage_tail_chunk_reclaims::<K>(
            cfs,
            batch,
            counters,
            attr.inode_id,
            attr.stripe_seed,
            &old_alloc,
            kept,
            new_seq,
        )?;
        if scheduled_tail_delete {
            *counters_dirty = true;
        }
        // Record whole-tail cutoff `(kept, new_seq)` even if `old_alloc` was sparse/dense so
        // pre-truncate chunks >= `kept` read as empty zero-holes until Graveyard drains them!
        if scheduled_tail_delete || kept < aligned_chunks_ceil(old_size) {
            fence.cutoffs.push((kept, new_seq));
        }

        // Compute effective `pz = min(prev_pz, new_size)` so an earlier smaller unzeroed offset
        // is NEVER superseded by a later larger shrink (`shrink(8K)->expand->shrink(16K)`).
        let prev_pz = fence.pending_zero_offset;
        let clears_pz = new_size == 0
            || (new_size.is_multiple_of(CHUNK_SIZE_BYTES as u64)
                && prev_pz.is_none_or(|prev| new_size <= prev));

        if clears_pz {
            fence.pending_zero_offset = None;
            attr.pending_zero_offset = None;
        } else {
            let eff_pz = prev_pz.map_or(new_size, |prev| prev.min(new_size));
            let pz_rem = (eff_pz % CHUNK_SIZE_BYTES as u64) as u32;
            let pz_chunk = (eff_pz / CHUNK_SIZE_BYTES as u64) as u32;
            if pz_rem != 0 && old_alloc.is_allocated(pz_chunk) {
                fence.pending_zero_offset = Some(eff_pz);
                attr.pending_zero_offset = Some(eff_pz);
                let tid = counters.next_reclaim_task_id;
                counters.next_reclaim_task_id = counters.next_reclaim_task_id.saturating_add(1);
                *counters_dirty = true;
                stage_deferred_task(
                    cfs,
                    batch,
                    &DeferredReclaimTask::TruncateBoundaryChunk {
                        task_id: tid,
                        inode_id: attr.inode_id,
                        stripe_seed: attr.stripe_seed,
                        chunk_idx: pz_chunk,
                        new_len: pz_rem,
                        truncate_seq: new_seq,
                    },
                )?;
            }
        }
        if stage_pending_redirect_reclaims_from(
            kv,
            cfs,
            batch,
            counters,
            attr.inode_id,
            0,
            Some(new_seq),
        )
        .await?
        {
            *counters_dirty = true;
        }
    }
    // On expand (`new_size > old_size`): preserve `fence.pending_zero_offset` unchanged and leave
    // expanded tail sparse/unallocated (`P1-1`).

    // Charge or credit `DirQuota` delta relative to `quota_base_size + cur_qr` (the previously
    // accounted persisted size + chunk reservation before any uncharged `revoked_flushed` bump,
    // `R4 P1-2` + Cycle 16 atomic chunk reservation accounting).
    let cur_qr = load_inode_quota_reserved_bytes(kv, cfs, attr.inode_id).await?;
    let old_total = quota_base_size.saturating_add(cur_qr);
    let new_tail = inode_max_writable_tail_bytes(&attr.alloc_map, new_size);
    let new_qr = if open_st.total_writer_handles() == 0 {
        0
    } else {
        new_tail.min(old_total.saturating_sub(new_size))
    };
    let new_total = new_size.saturating_add(new_qr);
    let byte_delta =
        (new_total as i128 - old_total as i128).clamp(i64::MIN as i128, i64::MAX as i128) as i64;
    if byte_delta != 0 {
        check_and_charge_quota_cached(
            fsm,
            kv,
            cfs,
            batch,
            counters,
            quota_cache,
            attr.quota_root_ino,
            byte_delta,
            0,
        )
        .await?;
        *counters_dirty = true;
    }
    if new_qr != cur_qr {
        stage_inode_quota_reserved_bytes(cfs, batch, attr.inode_id, new_qr);
    }
    if new_size < old_size || (attr.quota_root_ino.is_some() && new_qr < cur_qr) {
        if attr.quota_root_ino.is_some() {
            require_and_clear_write_cap_freeze(kv, cfs, batch, attr.inode_id, ts_ms).await?;
        } else {
            let _ = bump_inode_write_cap_gen(kv, cfs, batch, attr.inode_id, ts_ms).await?;
        }
    }
    // Clear fence once quota succeeds on shrink OR expand (all reserved chunks are either trimmed
    // or fully covered and charged).
    if open_st.crashed_writer_pending_trim {
        open_st.crashed_writer_pending_trim = false;
        *open_st_dirty = true;
    }

    attr.size = new_size;
    attr.mtime_ns = now_ns;
    attr.ctime_ns = now_ns;
    attr.data_generation = attr.data_generation.saturating_add(1);
    fsm.stage_truncate_fence(cfs, batch, attr.inode_id, &fence)?;
    fsm.stage_inode(cfs, batch, attr)?;
    Ok((fence, new_qr))
}

pub(crate) struct RenameGuard {
    pub caller_uid: u32,
    pub expected_src_inode: InodeId,
    pub expected_dst: ExpectedDentry,
    pub remote_src_uid: Option<(InodeId, u32)>,
    pub remote_dst_uid: Option<(InodeId, u32)>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn apply_unlink<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: UnlinkReq,
    trash_retention_ms: u64,
    resolved_for_inode: Option<InodeId>,
    resolved_quota_root_ino: Option<InodeId>,
    resolved_quota_bytes: Option<u64>,
    checked_guard: Option<crate::namespace::fsm::CheckedEntryGuard>,
    ts_ms: u64,
    now_ns: i64,
) -> Result<Vec<u8>> {
    validate_name(&req.name)?;
    let h16 = dir_name_hash16(req.name.as_bytes());
    let mut parent_dm = fsm
        .load_existing_parent_dir_meta(kv, cfs, req.parent)
        .await?;
    validate_partition_writable(fsm.config().home_shard, &parent_dm, h16, ts_ms)?;

    let entry = kv
        .get_dentry(cfs.dir_cf, req.parent, h16, req.name.as_bytes())
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(req.name.clone()))?;
    if let Some((caller_uid, expected_inode, remote_target_uid)) = checked_guard {
        fsm.check_fsm_sticky_checked(
            kv,
            cfs,
            caller_uid,
            req.parent,
            entry.inode_id,
            remote_target_uid,
        )
        .await?;
        if entry.inode_id != expected_inode {
            return Err(ZulufsError::LockConflict(format!(
                "{DENTRY_GUARD_MISMATCH_PREFIX} unlink '{}' inode changed ({:?} != {:?})",
                req.name, entry.inode_id, expected_inode
            )));
        }
    }
    if entry.file_type == FileType::Directory {
        return Err(ZulufsError::IsADirectory(req.name));
    }

    fsm.stage_delete_dentry(cfs, batch, req.parent, &req.name);
    parent_dm.local_dentry_count = parent_dm.local_dentry_count.saturating_sub(1);
    fsm.stage_dir_meta(cfs, batch, req.parent, &parent_dm)?;
    if let Some(mut parent_attr) = fsm.load_inode(kv, cfs, req.parent).await? {
        parent_attr.mtime_ns = now_ns;
        parent_attr.ctime_ns = now_ns;
        fsm.stage_inode(cfs, batch, &parent_attr)?;
    }

    if trash_retention_ms > 0 {
        let local_attr = if entry.inode_id.home_shard() == fsm.config().home_shard {
            fsm.load_inode(kv, cfs, entry.inode_id).await?
        } else {
            None
        };
        let resolved_matches = resolved_for_inode == Some(entry.inode_id);
        let (qroot, qbytes, unresolved_quota_root) = if let Some(ref a) = local_attr {
            (
                a.quota_root_ino,
                effective_inode_quota_bytes(kv, cfs, a).await?,
                false,
            )
        } else if entry.inode_id.home_shard() == fsm.config().home_shard {
            (None, 0, false)
        } else if resolved_matches && let Some(bytes) = resolved_quota_bytes {
            (resolved_quota_root_ino, bytes, false)
        } else {
            (None, 0, true)
        };
        let mut counters = fsm.load_counters(kv, cfs).await?;
        let expires_at_ms = ts_ms.saturating_add(trash_retention_ms);
        let _ = stage_trash_move(
            fsm,
            cfs,
            batch,
            &mut counters,
            &entry,
            req.parent,
            &req.name,
            expires_at_ms,
            qroot,
            qbytes,
            unresolved_quota_root,
        )?;
        fsm.stage_counters(cfs, batch, &counters)?;
        return Ok(Vec::new());
    }

    if entry.inode_id.home_shard() != fsm.config().home_shard {
        let mut counters = fsm.load_counters(kv, cfs).await?;
        stage_outbox_item(
            fsm.config().home_shard,
            cfs,
            batch,
            &mut counters,
            entry.inode_id.home_shard(),
            zulufs_common::CrossShardOutboxOp::DecrementNlink {
                inode_id: entry.inode_id,
                quota_root_ino: parent_dm.quota_root_ino,
            },
        )?;
        fsm.stage_counters(cfs, batch, &counters)?;
        return Ok(Vec::new());
    }

    let mut attr = fsm
        .load_inode(kv, cfs, entry.inode_id)
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(req.name.clone()))?;
    attr.nlink = attr.nlink.saturating_sub(1);
    attr.ctime_ns = now_ns;
    if attr.nlink == 0 {
        let is_orphan = retire_unlinked_inode(fsm, kv, cfs, batch, &attr).await?;
        if is_orphan {
            fsm.stage_inode(cfs, batch, &attr)?;
        } else {
            if attr.file_type == FileType::Regular && attr.quota_root_ino.is_some() {
                require_and_clear_write_cap_freeze(kv, cfs, batch, attr.inode_id, ts_ms).await?;
            }
            let qroot = attr.quota_root_ino.take();
            fsm.stage_inode(cfs, batch, &attr)?;
            let retired_bytes = retire_inode_quota_bytes(kv, cfs, batch, &attr).await?;
            let mut counters = fsm.load_counters(kv, cfs).await?;
            check_and_charge_quota(fsm, kv, cfs, batch, &mut counters, qroot, retired_bytes, -1)
                .await?;
            fsm.stage_counters(cfs, batch, &counters)?;
        }
    } else {
        fsm.stage_inode(cfs, batch, &attr)?;
    }
    Ok(Vec::new())
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn apply_rename<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: RenameReq,
    guard: Option<RenameGuard>,
    ts_ms: u64,
    now_ns: i64,
) -> Result<Vec<u8>> {
    let mut counters = fsm.load_counters(kv, cfs).await?;
    let mut quota_cache = QuotaBatchCache::default();
    let res = apply_rename_with_state(
        fsm,
        kv,
        cfs,
        batch,
        &mut counters,
        &mut quota_cache,
        req,
        None,
        guard,
        ts_ms,
        now_ns,
    )
    .await?;
    fsm.stage_counters(cfs, batch, &counters)?;
    Ok(res)
}

#[allow(clippy::too_many_arguments)]
async fn apply_rename_with_state<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    counters: &mut NamespaceCounters,
    quota_cache: &mut QuotaBatchCache,
    req: RenameReq,
    sealed_src_override: Option<(&mut InodeAttr, u64, usize)>,
    guard: Option<RenameGuard>,
    ts_ms: u64,
    now_ns: i64,
) -> Result<Vec<u8>> {
    validate_name(&req.src_name)?;
    validate_name(&req.dst_name)?;

    // Validate partition ownership & writability BEFORE loading parent inodes or dentries so
    // post-split and non-home shard renames return `StaleDirPartitionEpoch` instead of `EntryNotFound`.
    let self_shard = fsm.config().home_shard;
    let src_h16 = dir_name_hash16(req.src_name.as_bytes());
    let dst_h16 = dir_name_hash16(req.dst_name.as_bytes());
    let mut sp_dm = fsm
        .load_existing_parent_dir_meta(kv, cfs, req.src_parent)
        .await?;
    validate_partition_writable(self_shard, &sp_dm, src_h16, ts_ms)?;
    let mut sp_attr = if req.src_parent.home_shard() == self_shard {
        let pa = fsm
            .load_inode(kv, cfs, req.src_parent)
            .await?
            .ok_or_else(|| ZulufsError::EntryNotFound(format!("{:?}", req.src_parent)))?;
        if pa.file_type != FileType::Directory {
            return Err(ZulufsError::NotADirectory(format!("{:?}", req.src_parent)));
        }
        Some(pa)
    } else {
        None
    };

    let mut dp_dm = if req.dst_parent == req.src_parent {
        sp_dm.clone()
    } else {
        fsm.load_existing_parent_dir_meta(kv, cfs, req.dst_parent)
            .await?
    };
    validate_partition_writable(self_shard, &dp_dm, dst_h16, ts_ms)?;
    let mut dp_attr = if req.dst_parent == req.src_parent {
        None
    } else if req.dst_parent.home_shard() == self_shard {
        let pa = fsm
            .load_inode(kv, cfs, req.dst_parent)
            .await?
            .ok_or_else(|| ZulufsError::EntryNotFound(format!("{:?}", req.dst_parent)))?;
        if pa.file_type != FileType::Directory {
            return Err(ZulufsError::NotADirectory(format!("{:?}", req.dst_parent)));
        }
        Some(pa)
    } else {
        None
    };

    let src_entry = kv
        .get_dentry(cfs.dir_cf, req.src_parent, src_h16, req.src_name.as_bytes())
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(req.src_name.clone()))?;
    let mut loaded_src_attr;
    let (src_attr, sealed_meta): (&mut InodeAttr, Option<(u64, usize)>) = match sealed_src_override
    {
        Some((sa, qr, w)) => (sa, Some((qr, w))),
        None => {
            if src_entry.inode_id.home_shard() != self_shard {
                return Err(ZulufsError::StaleDirPartitionEpoch {
                    expected: sp_dm.max_partition_epoch().saturating_add(1),
                    actual: sp_dm.max_partition_epoch(),
                });
            }
            loaded_src_attr = fsm
                .load_inode(kv, cfs, src_entry.inode_id)
                .await?
                .ok_or_else(|| ZulufsError::EntryNotFound(req.src_name.clone()))?;
            (&mut loaded_src_attr, None)
        }
    };

    let dst_entry = kv
        .get_dentry(cfs.dir_cf, req.dst_parent, dst_h16, req.dst_name.as_bytes())
        .await?;
    if let Some(g) = guard {
        fsm.check_fsm_sticky_checked(
            kv,
            cfs,
            g.caller_uid,
            req.src_parent,
            src_entry.inode_id,
            g.remote_src_uid,
        )
        .await?;
        if src_entry.inode_id != g.expected_src_inode {
            return Err(ZulufsError::LockConflict(format!(
                "{DENTRY_GUARD_MISMATCH_PREFIX} rename src '{}' inode changed ({:?} != {:?})",
                req.src_name, src_entry.inode_id, g.expected_src_inode
            )));
        }
        match (&dst_entry, g.expected_dst) {
            (Some(de), expected) => {
                fsm.check_fsm_sticky_checked(
                    kv,
                    cfs,
                    g.caller_uid,
                    req.dst_parent,
                    de.inode_id,
                    g.remote_dst_uid,
                )
                .await?;
                if expected != ExpectedDentry::Inode(de.inode_id) {
                    return Err(ZulufsError::LockConflict(format!(
                        "{DENTRY_GUARD_MISMATCH_PREFIX} rename dst '{}' changed (actual={:?}, expected={expected:?})",
                        req.dst_name, de.inode_id
                    )));
                }
            }
            (None, ExpectedDentry::Absent) => {}
            (None, ExpectedDentry::Inode(exp)) => {
                return Err(ZulufsError::LockConflict(format!(
                    "{DENTRY_GUARD_MISMATCH_PREFIX} rename dst '{}' disappeared (expected={exp:?})",
                    req.dst_name
                )));
            }
        }
    }
    let dst_existed = dst_entry.is_some();

    // POSIX: renaming a hardlink onto itself (same inode) is a no-op!
    if let Some(ref de) = dst_entry
        && de.inode_id == src_entry.inode_id
    {
        return Ok(Vec::new());
    }

    let src_dir_qroot = sp_dm.quota_root_ino;
    let dst_dir_qroot = dp_dm.quota_root_ino;
    let crosses_quota_domain = src_dir_qroot != dst_dir_qroot;
    if crosses_quota_domain && (src_attr.file_type == FileType::Directory || src_attr.nlink > 1) {
        return Err(ZulufsError::UnsupportedOperation(
            "cannot rename directory or multi-link inode across distinct directory quota domains"
                .into(),
        ));
    }
    if crosses_quota_domain && src_attr.file_type == FileType::Regular {
        match load_inode_write_cap_freeze(kv, cfs, src_attr.inode_id).await? {
            Some(exp_ms) if ts_ms < exp_ms => {
                clear_inode_write_cap_freeze(cfs, batch, src_attr.inode_id);
            }
            _ => {
                return Err(ZulufsError::StaleHandle(format!(
                    "WRITE_CAP_REVOKE_REQUIRED:{}",
                    src_attr.inode_id.as_raw()
                )));
            }
        }
    }

    // Guard active cross-shard directory renames (`b"DL/"`) for BOTH same-parent and cross-parent
    // directory renames, and perform O(depth) ancestor cycle checks when moving a directory to a
    // different parent (allowing pipelined directory renames while async `UpdateDirParent` lags).
    if src_attr.file_type == FileType::Directory
        && let Some(raw_lk) = kv
            .get(cfs.state_cf, &encode_ino_key3(b"DL/", src_entry.inode_id))
            .await?
        && let Ok(lk) = zulufs_common::decode_compact::<DirRenameLockRecord>(&raw_lk)
        && ts_ms < lk.expires_at_ms
    {
        return Err(ZulufsError::Busy(
            "directory is locked by an active cross-shard rename".into(),
        ));
    }
    if src_attr.file_type == FileType::Directory && req.src_parent != req.dst_parent {
        let mut cursor = req.dst_parent;
        let mut reached_root = false;
        for _ in 0..4096 {
            if cursor == src_entry.inode_id {
                return Err(ZulufsError::InvalidArgument(
                    "cannot rename directory into its own subtree".into(),
                ));
            }
            if cursor == InodeId::ROOT {
                reached_root = true;
                break;
            }
            if cursor.home_shard() != self_shard {
                return Err(ZulufsError::StaleDirPartitionEpoch {
                    expected: dp_dm.max_partition_epoch().saturating_add(1),
                    actual: dp_dm.max_partition_epoch(),
                });
            }
            if let Some(raw_lk) = kv
                .get(cfs.state_cf, &encode_ino_key3(b"DL/", cursor))
                .await?
                && let Ok(lk) = zulufs_common::decode_compact::<DirRenameLockRecord>(&raw_lk)
                && ts_ms < lk.expires_at_ms
            {
                return Err(ZulufsError::Busy(
                    "ancestor directory is locked by an active cross-shard rename".into(),
                ));
            }
            let dm = fsm.load_dir_meta(kv, cfs, cursor).await?.ok_or_else(|| {
                ZulufsError::EntryNotFound(format!(
                    "ancestor dir {cursor:?} missing during rename cycle check"
                ))
            })?;
            if dm.parent_ino == cursor {
                reached_root = true;
                break;
            }
            cursor = dm.parent_ino;
        }
        if !reached_root {
            return Err(ZulufsError::InvalidArgument(
                "directory depth exceeds rename cycle-check limit".into(),
            ));
        }
    }

    let mut replaced_dir = false;
    if let Some(de) = dst_entry {
        if de.inode_id.home_shard() != self_shard {
            return Err(ZulufsError::StaleDirPartitionEpoch {
                expected: dp_dm.max_partition_epoch().saturating_add(1),
                actual: dp_dm.max_partition_epoch(),
            });
        }
        let mut dst_attr = fsm
            .load_inode(kv, cfs, de.inode_id)
            .await?
            .ok_or_else(|| ZulufsError::EntryNotFound(req.dst_name.clone()))?;
        match (src_attr.file_type, dst_attr.file_type) {
            (FileType::Directory, FileType::Directory) => {
                if let Some(raw_lk) = kv
                    .get(cfs.state_cf, &encode_ino_key3(b"DL/", de.inode_id))
                    .await?
                    && let Ok(lk) = zulufs_common::decode_compact::<DirRenameLockRecord>(&raw_lk)
                    && ts_ms < lk.expires_at_ms
                {
                    return Err(ZulufsError::Busy(
                        "target directory is locked by an active cross-shard rename".into(),
                    ));
                }
                let dst_dm = fsm.load_dir_meta(kv, cfs, de.inode_id).await?;
                if let Some(ref d) = dst_dm
                    && d.local_dentry_count > 0
                {
                    return Err(ZulufsError::DirectoryNotEmpty(req.dst_name));
                }
                if kv
                    .get(cfs.state_cf, &encode_ino_key(b"W/", de.inode_id))
                    .await?
                    .is_some()
                {
                    return Err(ZulufsError::Busy(
                        "target directory has an unretired split intent".into(),
                    ));
                }
                if let Some(ref d) = dst_dm {
                    if (d.deleting && ts_ms < d.freeze_lease_expires_ms)
                        || (d.frozen_subrange.is_some() && ts_ms < d.freeze_lease_expires_ms)
                        || d.installing_subrange.is_some()
                        || d.staging_partition.is_some()
                    {
                        return Err(ZulufsError::Busy(
                            "target directory is frozen, splitting, or deleting".into(),
                        ));
                    }
                    if d.partitions.len() > 1
                        || d.partitions.iter().any(|p| p.owner_shard != self_shard)
                    {
                        return Err(ZulufsError::StaleDirPartitionEpoch {
                            expected: dp_dm.max_partition_epoch().saturating_add(1),
                            actual: dp_dm.max_partition_epoch(),
                        });
                    }
                }
                let _ = dst_attr;
                retire_deleted_directory(fsm, kv, cfs, batch, counters, quota_cache, de.inode_id)
                    .await?;
                replaced_dir = true;
            }
            (FileType::Directory, _) => {
                return Err(ZulufsError::NotADirectory(req.dst_name));
            }
            (_, FileType::Directory) => {
                return Err(ZulufsError::IsADirectory(req.dst_name));
            }
            _ => {
                dst_attr.nlink = dst_attr.nlink.saturating_sub(1);
                dst_attr.ctime_ns = now_ns;
                if dst_attr.nlink == 0 {
                    let is_orphan = retire_unlinked_inode(fsm, kv, cfs, batch, &dst_attr).await?;
                    if is_orphan {
                        fsm.stage_inode(cfs, batch, &dst_attr)?;
                    } else {
                        if dst_attr.file_type == FileType::Regular
                            && dst_attr.quota_root_ino.is_some()
                        {
                            require_and_clear_write_cap_freeze(
                                kv,
                                cfs,
                                batch,
                                dst_attr.inode_id,
                                ts_ms,
                            )
                            .await?;
                        }
                        let qroot = dst_attr.quota_root_ino.take();
                        fsm.stage_inode(cfs, batch, &dst_attr)?;
                        let retired_bytes =
                            retire_inode_quota_bytes(kv, cfs, batch, &dst_attr).await?;
                        check_and_charge_quota_cached(
                            fsm,
                            kv,
                            cfs,
                            batch,
                            counters,
                            quota_cache,
                            qroot,
                            retired_bytes,
                            -1,
                        )
                        .await?;
                    }
                } else {
                    fsm.stage_inode(cfs, batch, &dst_attr)?;
                }
            }
        }
    }

    if crosses_quota_domain {
        let (src_cur_qr, src_writers) = match sealed_meta {
            Some((qr, w)) => (qr, w),
            None => (
                load_inode_quota_reserved_bytes(kv, cfs, src_attr.inode_id).await?,
                fsm.load_open_state(kv, cfs, src_attr.inode_id)
                    .await?
                    .total_writer_handles(),
            ),
        };
        let move_size = if src_attr.file_type == FileType::Regular {
            i64::try_from(src_attr.size).map_err(|_| {
                ZulufsError::InvalidArgument(format!(
                    "cannot move file with size {} exceeding i64::MAX across quota domains",
                    src_attr.size
                ))
            })?
        } else {
            0
        };
        check_and_charge_quota_cached(
            fsm,
            kv,
            cfs,
            batch,
            counters,
            quota_cache,
            dst_dir_qroot,
            move_size,
            1,
        )
        .await?;
        let dst_qr = if src_attr.file_type == FileType::Regular
            && dst_dir_qroot.is_some()
            && src_writers > 0
        {
            let tail = inode_max_writable_tail_bytes(&src_attr.alloc_map, src_attr.size);
            if tail > 0 {
                let max_chunk = src_attr.alloc_map.reserved_upper_bound().max(1);
                let min_write_end = src_attr.size.saturating_add(tail).max(
                    u64::from(max_chunk - 1)
                        .saturating_mul(CHUNK_SIZE_BYTES as u64)
                        .saturating_add(1),
                );
                let plan = plan_chunk_reservation_quota_headroom(
                    fsm,
                    kv,
                    cfs,
                    quota_cache,
                    dst_dir_qroot,
                    src_attr.size,
                    0,
                    min_write_end,
                    max_chunk,
                    tail,
                    true,
                )
                .await?;
                if let Some((rem, _)) = plan
                    && rem > 0
                {
                    commit_chunk_reservation_charge_cached(
                        fsm,
                        kv,
                        cfs,
                        batch,
                        counters,
                        quota_cache,
                        dst_dir_qroot,
                        src_attr.inode_id,
                        &src_attr.alloc_map,
                        src_attr.size,
                        0,
                        rem,
                        false,
                    )
                    .await?
                } else {
                    0
                }
            } else {
                0
            }
        } else {
            0
        };
        if dst_qr == 0 && src_cur_qr > 0 {
            stage_inode_quota_reserved_bytes(cfs, batch, src_attr.inode_id, 0);
        }
        let src_credit_bytes = if src_attr.file_type == FileType::Regular {
            src_attr
                .size
                .saturating_add(src_cur_qr)
                .min(MAX_QUOTA_FILE_SIZE_BYTES) as i64
        } else {
            0
        };
        check_and_charge_quota_cached(
            fsm,
            kv,
            cfs,
            batch,
            counters,
            quota_cache,
            src_attr.quota_root_ino,
            -src_credit_bytes,
            -1,
        )
        .await?;
        src_attr.quota_root_ino = dst_dir_qroot;
    }

    fsm.stage_delete_dentry(cfs, batch, req.src_parent, &req.src_name);
    let new_entry = DirEntry {
        inode_id: src_entry.inode_id,
        file_type: src_attr.file_type,
        name: Bytes::from(req.dst_name.clone()),
    };
    fsm.stage_dentry(cfs, batch, req.dst_parent, &req.dst_name, &new_entry);

    if req.src_parent == req.dst_parent {
        if dst_existed {
            sp_dm.local_dentry_count = sp_dm.local_dentry_count.saturating_sub(1);
            if replaced_dir && let Some(ref mut p_attr) = sp_attr {
                p_attr.nlink = p_attr.nlink.saturating_sub(1).max(2);
            }
        }
        if let Some(ref mut p_attr) = sp_attr {
            p_attr.mtime_ns = now_ns;
            p_attr.ctime_ns = now_ns;
            fsm.stage_inode(cfs, batch, p_attr)?;
        }
        if src_attr.file_type == FileType::Directory
            && src_entry.inode_id.home_shard() == self_shard
            && let Some(mut moved_dm) = fsm.load_dir_meta(kv, cfs, src_entry.inode_id).await?
            && moved_dm.parent_ino != req.dst_parent
        {
            moved_dm.parent_ino = req.dst_parent;
            fsm.stage_dir_meta(cfs, batch, src_entry.inode_id, &moved_dm)?;
            let next_gen = load_dir_parent_gen(kv, cfs, src_entry.inode_id)
                .await?
                .saturating_add(1);
            stage_dir_parent_gen(cfs, batch, src_entry.inode_id, next_gen);
        }
        fsm.stage_dir_meta(cfs, batch, req.src_parent, &sp_dm)?;
    } else {
        sp_dm.local_dentry_count = sp_dm.local_dentry_count.saturating_sub(1);
        if !dst_existed {
            dp_dm.local_dentry_count = dp_dm.local_dentry_count.saturating_add(1);
        }
        if src_attr.file_type == FileType::Directory {
            if let Some(ref mut sa) = sp_attr {
                sa.nlink = sa.nlink.saturating_sub(1).max(2);
            }
            if !replaced_dir && let Some(ref mut da) = dp_attr {
                da.nlink = da.nlink.saturating_add(1);
            }
            if src_entry.inode_id.home_shard() == self_shard
                && let Some(mut moved_dm) = fsm.load_dir_meta(kv, cfs, src_entry.inode_id).await?
            {
                moved_dm.parent_ino = req.dst_parent;
                fsm.stage_dir_meta(cfs, batch, src_entry.inode_id, &moved_dm)?;
                let next_gen = load_dir_parent_gen(kv, cfs, src_entry.inode_id)
                    .await?
                    .saturating_add(1);
                stage_dir_parent_gen(cfs, batch, src_entry.inode_id, next_gen);
            }
        }
        if let Some(ref mut sa) = sp_attr {
            sa.mtime_ns = now_ns;
            sa.ctime_ns = now_ns;
            fsm.stage_inode(cfs, batch, sa)?;
        }
        fsm.stage_dir_meta(cfs, batch, req.src_parent, &sp_dm)?;
        if let Some(ref mut da) = dp_attr {
            da.mtime_ns = now_ns;
            da.ctime_ns = now_ns;
            fsm.stage_inode(cfs, batch, da)?;
        }
        fsm.stage_dir_meta(cfs, batch, req.dst_parent, &dp_dm)?;
    }

    src_attr.ctime_ns = now_ns;
    fsm.stage_inode(cfs, batch, src_attr)?;
    Ok(Vec::new())
}

pub(crate) async fn ensure_session_not_evicted<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    session_id: u64,
) -> Result<()> {
    if kv
        .get(cfs.state_cf, &encode_u64_key(b"Z/", session_id))
        .await?
        .is_some()
    {
        return Err(ZulufsError::ClientLeaseExpired { session_id });
    }
    Ok(())
}

pub(crate) async fn apply_lease_or_data_cmd<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    cmd: NamespaceCmd,
    ts_ms: u64,
    now_ns: i64,
) -> Result<Vec<u8>> {
    match cmd {
        NamespaceCmd::OpenRead {
            inode_id,
            session_id,
            handle_id,
            callback_endpoint,
            flushed_barrier,
            mark_over_quota_pending_trim,
        } => {
            ensure_session_not_evicted(kv, cfs, session_id).await?;
            let mut attr = fsm
                .load_inode(kv, cfs, inode_id)
                .await?
                .ok_or_else(|| ZulufsError::EntryNotFound(format!("{inode_id:?}")))?;
            if let Some((flushed_sz, obs_seq)) = flushed_barrier
                && obs_seq == attr.truncate_seq
                && flushed_sz > attr.size
            {
                let mut counters = fsm.load_counters(kv, cfs).await?;
                let mut quota_cache = QuotaBatchCache::default();
                let cur_qr = load_inode_quota_reserved_bytes(kv, cfs, inode_id).await?;
                let _ = charge_inode_size_growth_cached(
                    fsm,
                    kv,
                    cfs,
                    batch,
                    &mut counters,
                    &mut quota_cache,
                    attr.quota_root_ino,
                    inode_id,
                    attr.size,
                    flushed_sz,
                    cur_qr,
                )
                .await?;
                fsm.stage_counters(cfs, batch, &counters)?;
                attr.size = flushed_sz;
                attr.mtime_ns = now_ns;
                attr.data_generation = attr.data_generation.saturating_add(1);
                fsm.stage_inode(cfs, batch, &attr)?;
            }
            let mut open_st = fsm.load_open_state(kv, cfs, inode_id).await?;
            if mark_over_quota_pending_trim && open_st.total_writer_handles() > 0 {
                open_st.crashed_writer_pending_trim = true;
            }
            open_st
                .reader_handles
                .entry(session_id)
                .or_default()
                .insert(handle_id);
            fsm.stage_open_state(cfs, batch, inode_id, &open_st)?;

            let mut sess = fsm.load_session(kv, cfs, session_id).await?;
            if callback_endpoint.is_some() {
                sess.callback_endpoint = callback_endpoint;
            }
            sess.open_inodes.insert(inode_id);
            fsm.stage_session(cfs, batch, &sess)?;

            let fence = fsm.load_truncate_fence(kv, cfs, inode_id).await?;
            let dir_partition_epoch = if attr.file_type == FileType::Directory {
                fsm.load_dir_meta(kv, cfs, inode_id)
                    .await?
                    .map_or(1, |dm| dm.max_partition_epoch())
            } else {
                0
            };
            let resp = OpenFileResp {
                alloc_map: attr.alloc_map.clone(),
                attr,
                truncate_fence: fence,
                write_mode: open_st.write_mode,
                writer_count: open_st.total_writer_handles().min(u32::MAX as usize) as u32,
                dir_partition_epoch,
            };
            zulufs_common::encode_compact(&resp)
        }
        NamespaceCmd::BeginBufferRevoke {
            inode_id,
            holder_session,
        } => {
            let mut open_st = fsm.load_open_state(kv, cfs, inode_id).await?;
            if open_st.write_mode == (WriteBufferMode::ExclusiveBuffered { holder_session }) {
                open_st.write_mode = WriteBufferMode::Revoking { holder_session };
                fsm.stage_open_state(cfs, batch, inode_id, &open_st)?;
            }
            Ok(Vec::new())
        }
        NamespaceCmd::FinishBufferRevoke {
            inode_id,
            holder_session,
            revoked_flushed,
            skip_over_quota,
        } => {
            let mut open_st = fsm.load_open_state(kv, cfs, inode_id).await?;
            let mut open_st_dirty = false;
            if open_st.write_mode == (WriteBufferMode::Revoking { holder_session })
                || open_st.write_mode == (WriteBufferMode::ExclusiveBuffered { holder_session })
            {
                open_st.write_mode = if open_st.total_writer_handles() == 0 {
                    WriteBufferMode::None
                } else {
                    WriteBufferMode::DirectUnbuffered
                };
                open_st_dirty = true;
            }
            if let Some((flushed_sz, obs_seq)) = revoked_flushed
                && let Some(mut attr) = fsm.load_inode(kv, cfs, inode_id).await?
                && obs_seq == attr.truncate_seq
                && flushed_sz > attr.size
            {
                let mut counters = fsm.load_counters(kv, cfs).await?;
                let mut quota_cache = QuotaBatchCache::default();
                let cur_qr = load_inode_quota_reserved_bytes(kv, cfs, inode_id).await?;
                match charge_inode_size_growth_cached(
                    fsm,
                    kv,
                    cfs,
                    batch,
                    &mut counters,
                    &mut quota_cache,
                    attr.quota_root_ino,
                    inode_id,
                    attr.size,
                    flushed_sz,
                    cur_qr,
                )
                .await
                {
                    Ok(_) => {
                        fsm.stage_counters(cfs, batch, &counters)?;
                        attr.size = flushed_sz;
                        attr.mtime_ns = now_ns;
                        attr.data_generation = attr.data_generation.saturating_add(1);
                        fsm.stage_inode(cfs, batch, &attr)?;
                    }
                    Err(ZulufsError::QuotaExceeded(_)) if skip_over_quota => {
                        if open_st.total_writer_handles() > 0 {
                            open_st.crashed_writer_pending_trim = true;
                            open_st_dirty = true;
                        }
                    }
                    Err(ZulufsError::InvalidArgument(_)) if skip_over_quota => {
                        if open_st.total_writer_handles() > 0 {
                            open_st.crashed_writer_pending_trim = true;
                            open_st_dirty = true;
                        }
                    }
                    Err(e) => return Err(e),
                }
            }
            if open_st_dirty {
                fsm.stage_open_state(cfs, batch, inode_id, &open_st)?;
            }
            Ok(Vec::new())
        }
        NamespaceCmd::OpenWrite {
            inode_id,
            session_id,
            handle_id,
            trunc,
            callback_endpoint,
            expected_size,
            revoked_flushed,
            revoked_holder,
            mark_over_quota_pending_trim,
        } => {
            ensure_session_not_evicted(kv, cfs, session_id).await?;
            let expected_chunks = match expected_size {
                Some(exp) => Some(validate_expected_size_chunks(exp)?),
                None => None,
            };
            let mut attr = fsm
                .load_inode(kv, cfs, inode_id)
                .await?
                .ok_or_else(|| ZulufsError::EntryNotFound(format!("{inode_id:?}")))?;
            if attr.file_type != FileType::Regular {
                return Err(ZulufsError::IsADirectory(format!("{inode_id:?}")));
            }
            let mut open_st = fsm.load_open_state(kv, cfs, inode_id).await?;
            // Guard against concurrent `OpenWrite` TOCTOU races: NEVER downgrade another active
            // `ExclusiveBuffered` / `Revoking` holder to `DirectUnbuffered` unless the Leader has
            // explicitly completed `RevokeWriteBuffer` (or expired) that exact holder session!
            if let WriteBufferMode::ExclusiveBuffered { holder_session }
            | WriteBufferMode::Revoking { holder_session } = open_st.write_mode
                && holder_session != session_id
                && revoked_holder != Some(holder_session)
            {
                return Err(ZulufsError::LockConflict(format!(
                    "BUFFER_REVOKE_REQUIRED:{holder_session}"
                )));
            }
            let quota_base_size = attr.size;
            if let Some((flushed_sz, obs_seq)) = revoked_flushed
                && obs_seq == attr.truncate_seq
                && flushed_sz > attr.size
            {
                validate_file_size_limit(flushed_sz)?;
                attr.size = flushed_sz;
            }
            let mut updated_fence = None;
            let mut _open_st_dirty = false;
            let mut counters_opt: Option<NamespaceCounters> = None;
            let mut quota_cache = QuotaBatchCache::default();
            let mut cur_qr = load_inode_quota_reserved_bytes(kv, cfs, inode_id).await?;
            if trunc
                && (attr.size > 0
                    || attr.alloc_map.reserved_upper_bound() > 0
                    || cur_qr > 0
                    || open_st.crashed_writer_pending_trim)
            {
                let counters = counters_opt.insert(fsm.load_counters(kv, cfs).await?);
                let mut _trunc_counters_dirty = false;
                let (fence, next_qr) = apply_truncate_inner(
                    fsm,
                    kv,
                    cfs,
                    batch,
                    counters,
                    &mut _trunc_counters_dirty,
                    &mut quota_cache,
                    &mut attr,
                    &mut open_st,
                    &mut _open_st_dirty,
                    quota_base_size,
                    0,
                    ts_ms,
                    now_ns,
                )
                .await?;
                updated_fence = Some(fence);
                cur_qr = next_qr;
            } else if attr.size > quota_base_size {
                let counters = counters_opt.insert(fsm.load_counters(kv, cfs).await?);
                cur_qr = charge_inode_size_growth_cached(
                    fsm,
                    kv,
                    cfs,
                    batch,
                    counters,
                    &mut quota_cache,
                    attr.quota_root_ino,
                    inode_id,
                    quota_base_size,
                    attr.size,
                    cur_qr,
                )
                .await?;
            }
            let prev_writers = open_st.total_writer_handles();
            if let Some(need) = expected_chunks
                && need > attr.alloc_map.reserved_upper_bound()
                && matches!(attr.alloc_map, ChunkAllocMap::Dense { .. })
            {
                let chunk_bytes = CHUNK_SIZE_BYTES as u64;
                let min_write_end = expected_size.unwrap_or(0).max(
                    u64::from(need - 1)
                        .saturating_mul(chunk_bytes)
                        .saturating_add(1),
                );
                let desired_tail = u64::from(need)
                    .saturating_mul(chunk_bytes)
                    .saturating_sub(attr.size);
                let pref_extra = desired_tail.saturating_sub(cur_qr);
                let plan = plan_chunk_reservation_quota_headroom(
                    fsm,
                    kv,
                    cfs,
                    &mut quota_cache,
                    attr.quota_root_ino,
                    attr.size,
                    cur_qr,
                    min_write_end,
                    need,
                    pref_extra,
                    false,
                )
                .await?;
                let old_chunks = attr.alloc_map.reserved_upper_bound();
                let target_chunks = match plan {
                    Some((rem, _)) => (attr.size.saturating_add(cur_qr).saturating_add(rem)
                        / chunk_bytes)
                        .min(u64::from(need)) as u32,
                    None => need,
                };
                let expanded = target_chunks > old_chunks;
                if let ChunkAllocMap::Dense {
                    ref mut chunk_count,
                } = attr.alloc_map
                {
                    *chunk_count = (*chunk_count).max(target_chunks);
                }
                if let Some((rem, _)) = plan {
                    let counters = match counters_opt.as_mut() {
                        Some(c) => c,
                        None => counters_opt.insert(fsm.load_counters(kv, cfs).await?),
                    };
                    cur_qr = commit_chunk_reservation_charge_cached(
                        fsm,
                        kv,
                        cfs,
                        batch,
                        counters,
                        &mut quota_cache,
                        attr.quota_root_ino,
                        inode_id,
                        &attr.alloc_map,
                        attr.size,
                        cur_qr,
                        rem,
                        !expanded,
                    )
                    .await?;
                }
            } else if let Some(sz) = expected_size
                && sz > attr.size
            {
                let tail = inode_max_writable_tail_bytes(&attr.alloc_map, attr.size);
                let pref_extra = tail
                    .saturating_sub(cur_qr)
                    .max(sz.saturating_sub(attr.size.saturating_add(cur_qr)));
                let plan = plan_chunk_reservation_quota_headroom(
                    fsm,
                    kv,
                    cfs,
                    &mut quota_cache,
                    attr.quota_root_ino,
                    attr.size,
                    cur_qr,
                    sz,
                    attr.alloc_map.reserved_upper_bound().max(1),
                    pref_extra,
                    false,
                )
                .await?;
                if let Some((rem, _)) = plan {
                    let counters = match counters_opt.as_mut() {
                        Some(c) => c,
                        None => counters_opt.insert(fsm.load_counters(kv, cfs).await?),
                    };
                    cur_qr = commit_chunk_reservation_charge_cached(
                        fsm,
                        kv,
                        cfs,
                        batch,
                        counters,
                        &mut quota_cache,
                        attr.quota_root_ino,
                        inode_id,
                        &attr.alloc_map,
                        attr.size,
                        cur_qr,
                        rem,
                        true,
                    )
                    .await?;
                }
            } else if prev_writers == 0 && !mark_over_quota_pending_trim {
                let tail = inode_max_writable_tail_bytes(&attr.alloc_map, attr.size);
                if tail > cur_qr {
                    let counters = match counters_opt.as_mut() {
                        Some(c) => c,
                        None => counters_opt.insert(fsm.load_counters(kv, cfs).await?),
                    };
                    cur_qr = try_reserve_chunk_tail_headroom_cached(
                        fsm,
                        kv,
                        cfs,
                        batch,
                        counters,
                        &mut quota_cache,
                        attr.quota_root_ino,
                        inode_id,
                        &attr.alloc_map,
                        attr.size,
                        cur_qr,
                    )
                    .await?;
                }
            }
            let _ = cur_qr;
            if let Some(ref counters) = counters_opt {
                fsm.stage_counters(cfs, batch, counters)?;
            }

            if mark_over_quota_pending_trim {
                open_st.crashed_writer_pending_trim = true;
            }
            open_st
                .writer_handles
                .entry(session_id)
                .or_default()
                .insert(handle_id);

            // Preserve `Revoking { holder_session }` on a holder's own concurrent `OpenWrite` so
            // an in-progress `RevokeWriteBuffer` (from another writer or `Truncate`/`Setattr`)
            // cannot be bypassed prematurely before flushing or expiring the holder (`R4 P1-1`).
            open_st.write_mode = match open_st.write_mode {
                WriteBufferMode::Revoking { holder_session }
                    if revoked_holder != Some(holder_session) =>
                {
                    WriteBufferMode::Revoking { holder_session }
                }
                _ if open_st.distinct_writer_sessions() == 1 => {
                    WriteBufferMode::ExclusiveBuffered {
                        holder_session: session_id,
                    }
                }
                _ => WriteBufferMode::DirectUnbuffered,
            };
            if prev_writers == 0 {
                // First-bump on write-lease acquisition (`ADR-0006` dual data_generation bump).
                attr.data_generation = attr.data_generation.saturating_add(1);
            }
            fsm.stage_inode(cfs, batch, &attr)?;
            fsm.stage_open_state(cfs, batch, inode_id, &open_st)?;

            let mut sess = fsm.load_session(kv, cfs, session_id).await?;
            if callback_endpoint.is_some() {
                sess.callback_endpoint = callback_endpoint;
            }
            sess.open_inodes.insert(inode_id);
            fsm.stage_session(cfs, batch, &sess)?;

            let fence = match updated_fence {
                Some(f) => f,
                None => fsm.load_truncate_fence(kv, cfs, inode_id).await?,
            };
            let resp = OpenFileResp {
                alloc_map: attr.alloc_map.clone(),
                attr,
                truncate_fence: fence,
                write_mode: open_st.write_mode,
                writer_count: open_st.total_writer_handles().min(u32::MAX as usize) as u32,
                dir_partition_epoch: 0,
            };
            zulufs_common::encode_compact(&resp)
        }
        NamespaceCmd::CloseFile {
            req,
            mark_pending_trim,
        } => {
            if req.write && req.final_size.is_some() {
                ensure_session_not_evicted(kv, cfs, req.session_id).await?;
            }
            let mut open_st = fsm.load_open_state(kv, cfs, req.inode_id).await?;
            let prev_writers = open_st.total_writer_handles();
            let mut removed_writer_handle = false;
            if req.write {
                if let Some(handles) = open_st.writer_handles.get_mut(&req.session_id) {
                    removed_writer_handle = handles.remove(&req.handle_id);
                    if handles.is_empty() {
                        open_st.writer_handles.remove(&req.session_id);
                    }
                }
                if mark_pending_trim && removed_writer_handle {
                    open_st.crashed_writer_pending_trim = true;
                }
            } else if let Some(handles) = open_st.reader_handles.get_mut(&req.session_id) {
                handles.remove(&req.handle_id);
                if handles.is_empty() {
                    open_st.reader_handles.remove(&req.session_id);
                }
            }

            let cur_writers = open_st.total_writer_handles();
            if cur_writers == 0 {
                open_st.write_mode = WriteBufferMode::None;
            } else if !open_st.writer_handles.contains_key(&req.session_id)
                && matches!(
                    open_st.write_mode,
                    WriteBufferMode::ExclusiveBuffered { holder_session }
                        | WriteBufferMode::Revoking { holder_session }
                        if holder_session == req.session_id
                )
            {
                open_st.write_mode = WriteBufferMode::DirectUnbuffered;
            } else if open_st.distinct_writer_sessions() == 1
                && open_st.write_mode == WriteBufferMode::DirectUnbuffered
            {
                // Keep DirectUnbuffered until all writers close to avoid unexpected mode flips.
            }
            fsm.stage_open_state(cfs, batch, req.inode_id, &open_st)?;

            // Clean session's open_inodes entry if this session holds 0 handles to `inode_id`,
            // NEVER re-creating `E/{session_id}` if the session was already expired/evicted!
            let sess_still_open = open_st.reader_handles.contains_key(&req.session_id)
                || open_st.writer_handles.contains_key(&req.session_id);
            if !sess_still_open {
                let skey = encode_u64_key(b"E/", req.session_id);
                if let Some(raw) = kv.get(cfs.state_cf, &skey).await? {
                    let mut sess: ClientSessionRecord = zulufs_common::decode_compact(&raw)?;
                    sess.open_inodes.remove(&req.inode_id);
                    fsm.stage_session(cfs, batch, &sess)?;
                }
            }

            if let Some(mut attr) = fsm.load_inode(kv, cfs, req.inode_id).await? {
                let mut changed = false;
                let mut counters_opt: Option<NamespaceCounters> = None;
                let mut quota_cache = QuotaBatchCache::default();
                let mut cur_qr = load_inode_quota_reserved_bytes(kv, cfs, req.inode_id).await?;
                if req.write
                    && removed_writer_handle
                    && let Some(fsz) = req.final_size
                    && req.observed_truncate_seq == attr.truncate_seq
                    && fsz > attr.size
                {
                    let counters = match counters_opt.as_mut() {
                        Some(c) => c,
                        None => counters_opt.insert(fsm.load_counters(kv, cfs).await?),
                    };
                    cur_qr = charge_inode_size_growth_cached(
                        fsm,
                        kv,
                        cfs,
                        batch,
                        counters,
                        &mut quota_cache,
                        attr.quota_root_ino,
                        req.inode_id,
                        attr.size,
                        fsz,
                        cur_qr,
                    )
                    .await?;
                    attr.size = fsz;
                    attr.mtime_ns = now_ns;
                    changed = true;
                }
                if attr.nlink == 0 && !open_st.has_any_open() {
                    let qroot = attr.quota_root_ino.take();
                    if qroot.is_some() {
                        changed = true;
                    }
                    if cur_qr > 0
                        || req.write
                        || (attr.file_type == FileType::Regular && qroot.is_some())
                    {
                        require_and_clear_write_cap_freeze(kv, cfs, batch, req.inode_id, ts_ms)
                            .await?;
                    }
                    if cur_qr > 0 {
                        stage_inode_quota_reserved_bytes(cfs, batch, req.inode_id, 0);
                    }
                    if qroot.is_some() {
                        let retired_bytes = if attr.file_type == FileType::Regular {
                            -(attr
                                .size
                                .saturating_add(cur_qr)
                                .min(MAX_QUOTA_FILE_SIZE_BYTES)
                                as i64)
                        } else {
                            0
                        };
                        let counters = match counters_opt.as_mut() {
                            Some(c) => c,
                            None => counters_opt.insert(fsm.load_counters(kv, cfs).await?),
                        };
                        check_and_charge_quota_cached(
                            fsm,
                            kv,
                            cfs,
                            batch,
                            counters,
                            &mut quota_cache,
                            qroot,
                            retired_bytes,
                            -1,
                        )
                        .await?;
                    }
                    if open_st.crashed_writer_pending_trim {
                        open_st.crashed_writer_pending_trim = false;
                        fsm.stage_open_state(cfs, batch, req.inode_id, &open_st)?;
                    }
                    if let Some(counters) = counters_opt.as_ref() {
                        fsm.stage_counters(cfs, batch, counters)?;
                    }
                    if changed {
                        fsm.stage_inode(cfs, batch, &attr)?;
                    }
                    // Pass untrimmed `attr` directly to `GraveyardInode` so all allocated/uncommitted
                    // chunks and `historical_chains` tombstones are reclaimed in one unified pass!
                    enqueue_graveyard(cfs, batch, &attr)?;
                } else {
                    if req.write && prev_writers > 0 && cur_writers == 0 {
                        // Normal close trim of over-reserved watermark + second data_generation bump!
                        let kept = aligned_chunks_ceil(attr.size);
                        let has_over = has_tail_over_reserved(&attr.alloc_map, kept);
                        if cur_qr > 0 || has_over {
                            match load_inode_write_cap_freeze(kv, cfs, req.inode_id).await? {
                                Some(exp_ms) if ts_ms < exp_ms => {
                                    clear_inode_write_cap_freeze(cfs, batch, req.inode_id);
                                }
                                _ => {
                                    return Err(ZulufsError::StaleHandle(format!(
                                        "WRITE_CAP_REVOKE_REQUIRED:{}",
                                        req.inode_id.as_raw()
                                    )));
                                }
                            }
                        }
                        let refunding_quota = cur_qr > 0 && attr.quota_root_ino.is_some();
                        let needs_tail_trim =
                            open_st.crashed_writer_pending_trim || refunding_quota;
                        if needs_tail_trim {
                            if open_st.crashed_writer_pending_trim {
                                open_st.crashed_writer_pending_trim = false;
                                fsm.stage_open_state(cfs, batch, req.inode_id, &open_st)?;
                            }
                            let has_over = has_tail_over_reserved(&attr.alloc_map, kept);
                            let has_partial_tail =
                                attr.size > 0 && (attr.size % CHUNK_SIZE_BYTES as u64) != 0;
                            if has_over || has_partial_tail {
                                let cutoff_seq = attr.truncate_seq.saturating_add(1);
                                attr.truncate_seq = cutoff_seq;
                                let mut fence =
                                    fsm.load_truncate_fence(kv, cfs, req.inode_id).await?;
                                let counters = match counters_opt.as_mut() {
                                    Some(c) => c,
                                    None => counters_opt.insert(fsm.load_counters(kv, cfs).await?),
                                };
                                if has_over {
                                    fence.cutoffs.push((kept, cutoff_seq));
                                    let _ = stage_tail_chunk_reclaims::<K>(
                                        cfs,
                                        batch,
                                        counters,
                                        req.inode_id,
                                        attr.stripe_seed,
                                        &attr.alloc_map,
                                        kept,
                                        cutoff_seq,
                                    )?;
                                    let _ = stage_pending_redirect_reclaims_from(
                                        kv,
                                        cfs,
                                        batch,
                                        counters,
                                        req.inode_id,
                                        0,
                                        Some(cutoff_seq),
                                    )
                                    .await?;
                                }
                                if has_partial_tail {
                                    let pz = fence
                                        .pending_zero_offset
                                        .map_or(attr.size, |p| p.min(attr.size));
                                    let pz_rem = (pz % CHUNK_SIZE_BYTES as u64) as u32;
                                    let pz_chunk = (pz / CHUNK_SIZE_BYTES as u64) as u32;
                                    if pz_rem != 0 {
                                        fence.pending_zero_offset = Some(pz);
                                        attr.pending_zero_offset = Some(pz);
                                        let tid = counters.next_reclaim_task_id;
                                        counters.next_reclaim_task_id =
                                            counters.next_reclaim_task_id.saturating_add(1);
                                        stage_deferred_task(
                                            cfs,
                                            batch,
                                            &DeferredReclaimTask::TruncateBoundaryChunk {
                                                task_id: tid,
                                                inode_id: req.inode_id,
                                                stripe_seed: attr.stripe_seed,
                                                chunk_idx: pz_chunk,
                                                new_len: pz_rem,
                                                truncate_seq: cutoff_seq,
                                            },
                                        )?;
                                    }
                                }
                                fsm.stage_truncate_fence(cfs, batch, req.inode_id, &fence)?;
                            }
                        } else if has_tail_over_reserved(&attr.alloc_map, kept)
                            && !kv
                                .scan_prefix(
                                    cfs.state_cf,
                                    &encode_pending_chunk_redirect_inode_prefix(req.inode_id),
                                )
                                .await?
                                .is_empty()
                        {
                            let counters = match counters_opt.as_mut() {
                                Some(c) => c,
                                None => counters_opt.insert(fsm.load_counters(kv, cfs).await?),
                            };
                            let _ = stage_pending_redirect_reclaims_from(
                                kv,
                                cfs,
                                batch,
                                counters,
                                req.inode_id,
                                kept,
                                None,
                            )
                            .await?;
                        }
                        match &mut attr.alloc_map {
                            ChunkAllocMap::Dense { chunk_count } => {
                                if *chunk_count > kept {
                                    *chunk_count = kept;
                                }
                            }
                            ChunkAllocMap::Sparse(bm) => {
                                if kept < u32::MAX {
                                    bm.remove_range(kept..=u32::MAX);
                                }
                            }
                        }
                        if cur_qr > 0 {
                            let counters = match counters_opt.as_mut() {
                                Some(c) => c,
                                None => counters_opt.insert(fsm.load_counters(kv, cfs).await?),
                            };
                            let _ = release_inode_quota_reservation_cached(
                                fsm,
                                kv,
                                cfs,
                                batch,
                                counters,
                                &mut quota_cache,
                                attr.quota_root_ino,
                                req.inode_id,
                                cur_qr,
                                0,
                            )
                            .await?;
                        }
                        attr.data_generation = attr.data_generation.saturating_add(1);
                        changed = true;
                    }
                    if let Some(counters) = counters_opt.as_ref() {
                        fsm.stage_counters(cfs, batch, counters)?;
                    }
                    if changed {
                        fsm.stage_inode(cfs, batch, &attr)?;
                    }
                }
            }
            Ok(Vec::new())
        }
        NamespaceCmd::Setattr {
            req,
            revoked_flushed,
            revoked_holder,
        } => {
            let mut attr = fsm
                .load_inode(kv, cfs, req.inode_id)
                .await?
                .ok_or_else(|| ZulufsError::EntryNotFound(format!("{:?}", req.inode_id)))?;
            if let Some(m) = req.mode {
                attr.mode = m;
            }
            if let Some(u) = req.uid {
                attr.uid = u;
            }
            if let Some(g) = req.gid {
                attr.gid = g;
            }
            if let Some(at) = req.atime_ns {
                attr.atime_ns = at;
            }
            if let Some(mt) = req.mtime_ns {
                attr.mtime_ns = mt;
            }
            attr.ctime_ns = now_ns;
            if let Some(sz) = req.size {
                let mut open_st = fsm.load_open_state(kv, cfs, req.inode_id).await?;
                let mut open_st_dirty = false;
                if let WriteBufferMode::ExclusiveBuffered { holder_session }
                | WriteBufferMode::Revoking { holder_session } = open_st.write_mode
                    && revoked_holder != Some(holder_session)
                {
                    return Err(ZulufsError::LockConflict(format!(
                        "BUFFER_REVOKE_REQUIRED:{holder_session}"
                    )));
                }
                let quota_base_size = attr.size;
                if let Some((flushed_sz, obs_seq)) = revoked_flushed
                    && obs_seq == attr.truncate_seq
                    && flushed_sz > attr.size
                {
                    validate_file_size_limit(flushed_sz)?;
                    attr.size = flushed_sz;
                }
                if let Some(holder) = revoked_holder
                    && (open_st.write_mode
                        == (WriteBufferMode::Revoking {
                            holder_session: holder,
                        })
                        || open_st.write_mode
                            == (WriteBufferMode::ExclusiveBuffered {
                                holder_session: holder,
                            }))
                {
                    open_st.write_mode = if open_st.total_writer_handles() == 0 {
                        WriteBufferMode::None
                    } else {
                        WriteBufferMode::DirectUnbuffered
                    };
                    open_st_dirty = true;
                }
                let mut counters = fsm.load_counters(kv, cfs).await?;
                let mut counters_dirty = false;
                let mut quota_cache = QuotaBatchCache::default();
                let _ = apply_truncate_inner(
                    fsm,
                    kv,
                    cfs,
                    batch,
                    &mut counters,
                    &mut counters_dirty,
                    &mut quota_cache,
                    &mut attr,
                    &mut open_st,
                    &mut open_st_dirty,
                    quota_base_size,
                    sz,
                    ts_ms,
                    now_ns,
                )
                .await?;
                if counters_dirty {
                    fsm.stage_counters(cfs, batch, &counters)?;
                }
                if open_st_dirty {
                    fsm.stage_open_state(cfs, batch, req.inode_id, &open_st)?;
                }
            } else {
                fsm.stage_inode(cfs, batch, &attr)?;
            }
            if attr.file_type == FileType::Directory && (req.mode.is_some() || req.uid.is_some()) {
                let prev_ver = fsm
                    .load_dir_owner_mode(kv, cfs, attr.inode_id)
                    .await?
                    .map_or(0, |m| m.version);
                let rec = DirOwnerMode {
                    uid: attr.uid,
                    mode: attr.mode,
                    version: prev_ver.saturating_add(1),
                };
                fsm.stage_dir_owner_mode(cfs, batch, attr.inode_id, &rec)?;
            }
            zulufs_common::encode_compact(&attr)
        }
        NamespaceCmd::Truncate {
            req,
            revoked_flushed,
            revoked_holder,
        } => {
            let mut attr = fsm
                .load_inode(kv, cfs, req.inode_id)
                .await?
                .ok_or_else(|| ZulufsError::EntryNotFound(format!("{:?}", req.inode_id)))?;
            let mut open_st = fsm.load_open_state(kv, cfs, req.inode_id).await?;
            let mut open_st_dirty = false;
            if let WriteBufferMode::ExclusiveBuffered { holder_session }
            | WriteBufferMode::Revoking { holder_session } = open_st.write_mode
                && revoked_holder != Some(holder_session)
            {
                return Err(ZulufsError::LockConflict(format!(
                    "BUFFER_REVOKE_REQUIRED:{holder_session}"
                )));
            }
            let quota_base_size = attr.size;
            if let Some((flushed_sz, obs_seq)) = revoked_flushed
                && obs_seq == attr.truncate_seq
                && flushed_sz > attr.size
            {
                validate_file_size_limit(flushed_sz)?;
                attr.size = flushed_sz;
            }
            if let Some(holder) = revoked_holder
                && (open_st.write_mode
                    == (WriteBufferMode::Revoking {
                        holder_session: holder,
                    })
                    || open_st.write_mode
                        == (WriteBufferMode::ExclusiveBuffered {
                            holder_session: holder,
                        }))
            {
                open_st.write_mode = if open_st.total_writer_handles() == 0 {
                    WriteBufferMode::None
                } else {
                    WriteBufferMode::DirectUnbuffered
                };
                open_st_dirty = true;
            }
            let mut counters = fsm.load_counters(kv, cfs).await?;
            let mut counters_dirty = false;
            let mut quota_cache = QuotaBatchCache::default();
            let _ = apply_truncate_inner(
                fsm,
                kv,
                cfs,
                batch,
                &mut counters,
                &mut counters_dirty,
                &mut quota_cache,
                &mut attr,
                &mut open_st,
                &mut open_st_dirty,
                quota_base_size,
                req.new_size,
                ts_ms,
                now_ns,
            )
            .await?;
            if counters_dirty {
                fsm.stage_counters(cfs, batch, &counters)?;
            }
            if open_st_dirty {
                fsm.stage_open_state(cfs, batch, req.inode_id, &open_st)?;
            }
            zulufs_common::encode_compact(&attr)
        }
        NamespaceCmd::ClearPendingZero {
            inode_id,
            expected_truncate_seq,
        } => {
            if let Some(mut attr) = fsm.load_inode(kv, cfs, inode_id).await?
                && attr.truncate_seq == expected_truncate_seq
            {
                let mut fence = fsm.load_truncate_fence(kv, cfs, inode_id).await?;
                fence.pending_zero_offset = None;
                attr.pending_zero_offset = None;
                fsm.stage_truncate_fence(cfs, batch, inode_id, &fence)?;
                fsm.stage_inode(cfs, batch, &attr)?;
            }
            Ok(Vec::new())
        }
        cmd @ (NamespaceCmd::ReserveChunks(_) | NamespaceCmd::ReserveChunksV2(_)) => {
            let (inode_id, target_chunk_idx, sparse, requested_min_write_end, is_v2) = match cmd {
                NamespaceCmd::ReserveChunks(req) => {
                    (req.inode_id, req.target_chunk_idx, req.sparse, None, false)
                }
                NamespaceCmd::ReserveChunksV2(req) => (
                    req.inode_id,
                    req.target_chunk_idx,
                    req.sparse,
                    req.min_write_end,
                    true,
                ),
                _ => unreachable!(),
            };
            let Some(required_chunks) = target_chunk_idx.checked_add(1) else {
                return Err(ZulufsError::InvalidArgument(
                    "target_chunk_idx u32::MAX is not addressable".into(),
                ));
            };
            let chunk_bytes = CHUNK_SIZE_BYTES as u64;
            let chunk_start = u64::from(target_chunk_idx).saturating_mul(chunk_bytes);
            let chunk_end = u64::from(required_chunks).saturating_mul(chunk_bytes);
            if is_v2 && let Some(req_end) = requested_min_write_end {
                if req_end == 0 || req_end <= chunk_start {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "min_write_end {req_end} must be greater than target chunk {target_chunk_idx} start {chunk_start}"
                    )));
                }
                if req_end > chunk_end {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "min_write_end {req_end} exceeds target chunk {target_chunk_idx} end {chunk_end}"
                    )));
                }
            }
            if is_v2
                && let Some(freeze_exp) = load_inode_write_cap_freeze(kv, cfs, inode_id).await?
                && ts_ms < freeze_exp
            {
                return Err(ZulufsError::Busy(
                    "inode write capability revocation in progress; retry".into(),
                ));
            }
            let mut attr = fsm
                .load_inode(kv, cfs, inode_id)
                .await?
                .ok_or_else(|| ZulufsError::EntryNotFound(format!("{inode_id:?}")))?;
            let open_st = fsm.load_open_state(kv, cfs, inode_id).await?;
            if open_st.crashed_writer_pending_trim {
                return Err(ZulufsError::QuotaExceeded(format!(
                    "inode {:?} is fenced after exceeding directory quota; close or truncate before reserving additional chunks",
                    inode_id
                )));
            }
            let cur_qr = load_inode_quota_reserved_bytes(kv, cfs, inode_id).await?;
            let already_alloc = attr.alloc_map.is_allocated(target_chunk_idx);
            let cur_tail = inode_max_writable_tail_bytes(&attr.alloc_map, attr.size);
            let existing_upper_end =
                u64::from(attr.alloc_map.reserved_upper_bound()).saturating_mul(chunk_bytes);
            let paid = attr.size.saturating_add(cur_qr);
            let effective_min_end = if is_v2 {
                requested_min_write_end.unwrap_or(chunk_end)
            } else {
                // Legacy ReserveChunksResp cannot convey a sub-chunk paid_byte_limit, so every
                // chunk exposed in alloc_map must be 100% paid before returning.
                chunk_end.max(existing_upper_end)
            };
            let mut quota_cache = QuotaBatchCache::default();
            let plan = if !already_alloc || cur_qr < cur_tail || effective_min_end > paid {
                let preferred_extra = chunk_end.max(existing_upper_end).saturating_sub(paid);
                plan_chunk_reservation_quota_headroom(
                    fsm,
                    kv,
                    cfs,
                    &mut quota_cache,
                    attr.quota_root_ino,
                    attr.size,
                    cur_qr,
                    effective_min_end,
                    required_chunks,
                    preferred_extra,
                    false,
                )
                .await?
            } else {
                None
            };
            let quota_max_dense = plan.map(|(_, m)| m);
            if sparse {
                attr.alloc_map.mark_allocated(target_chunk_idx);
            } else {
                let current_res = attr.alloc_map.reserved_upper_bound();
                if required_chunks > MAX_DENSE_RESERVATION_CHUNKS
                    || target_chunk_idx > current_res.saturating_add(MAX_DENSE_STEP_CHUNKS)
                {
                    attr.alloc_map.mark_allocated_sparse(target_chunk_idx);
                } else {
                    let target_watermark =
                        ChunkAllocMap::next_reservation_watermark(current_res, required_chunks);
                    let dense_ceiling = quota_max_dense.map_or(MAX_DENSE_RESERVATION_CHUNKS, |m| {
                        m.max(required_chunks).min(MAX_DENSE_RESERVATION_CHUNKS)
                    });
                    let clamped_watermark = target_watermark.min(dense_ceiling);
                    match &mut attr.alloc_map {
                        ChunkAllocMap::Dense { chunk_count } => {
                            *chunk_count = (*chunk_count).max(clamped_watermark);
                        }
                        ChunkAllocMap::Sparse(bm) => {
                            bm.insert(target_chunk_idx);
                        }
                    }
                }
            }
            debug_assert!(attr.alloc_map.is_allocated(target_chunk_idx));
            let mut next_qr = cur_qr;
            if let Some((rem, _)) = plan
                && inode_max_writable_tail_bytes(&attr.alloc_map, attr.size) > cur_qr
            {
                let mut counters = fsm.load_counters(kv, cfs).await?;
                next_qr = commit_chunk_reservation_charge_cached(
                    fsm,
                    kv,
                    cfs,
                    batch,
                    &mut counters,
                    &mut quota_cache,
                    attr.quota_root_ino,
                    inode_id,
                    &attr.alloc_map,
                    attr.size,
                    cur_qr,
                    rem,
                    is_v2,
                )
                .await?;
                if next_qr != cur_qr {
                    fsm.stage_counters(cfs, batch, &counters)?;
                }
            }
            fsm.stage_inode(cfs, batch, &attr)?;
            if is_v2 {
                let has_finite_quota = plan.is_some()
                    || has_finite_byte_quota_cached(
                        fsm,
                        kv,
                        cfs,
                        &mut quota_cache,
                        attr.quota_root_ino,
                    )
                    .await?;
                let paid_byte_limit = has_finite_quota.then(|| attr.size.saturating_add(next_qr));
                let cap_gen = load_inode_write_cap_gen(kv, cfs, inode_id).await?;
                let shard_cap_epoch = load_shard_write_cap_epoch(kv, cfs).await?;
                let stripe_key = encode_chunk_stripe_key(
                    CHUNK_STRIPE_KEY_TAG,
                    ChunkId::new(inode_id, target_chunk_idx),
                );
                let override_current_chain = match kv.get(cfs.state_cf, &stripe_key).await? {
                    Some(raw) => Some(
                        zulufs_common::decode_compact::<ChunkStripeRecord>(&raw)?.current_chain,
                    ),
                    None => None,
                };
                let resp = ReserveChunksV2Resp {
                    alloc_map: attr.alloc_map,
                    truncate_seq: attr.truncate_seq,
                    size: attr.size,
                    pending_zero_offset: attr.pending_zero_offset,
                    paid_byte_limit,
                    write_cap: None,
                };
                zulufs_common::encode_compact(&(
                    resp,
                    cap_gen,
                    shard_cap_epoch,
                    attr.stripe_seed,
                    override_current_chain,
                ))
            } else {
                let resp = ReserveChunksResp {
                    alloc_map: attr.alloc_map,
                    truncate_seq: attr.truncate_seq,
                    size: attr.size,
                    pending_zero_offset: attr.pending_zero_offset,
                };
                zulufs_common::encode_compact(&resp)
            }
        }
        NamespaceCmd::RecordChunkStripeOverride(req) => {
            apply_record_chunk_stripe_override(fsm, kv, cfs, batch, req, ts_ms, false).await
        }
        NamespaceCmd::RecordAuthorizedChunkStripeOverride(req) => {
            apply_record_chunk_stripe_override(fsm, kv, cfs, batch, req, ts_ms, true).await
        }
        NamespaceCmd::CommitWriteBarrier(req) => {
            ensure_session_not_evicted(kv, cfs, req.session_id).await?;
            let mut attr = fsm
                .load_inode(kv, cfs, req.inode_id)
                .await?
                .ok_or_else(|| ZulufsError::EntryNotFound(format!("{:?}", req.inode_id)))?;
            if req.observed_truncate_seq == attr.truncate_seq {
                if req.min_size > attr.size {
                    let mut counters = fsm.load_counters(kv, cfs).await?;
                    let mut quota_cache = QuotaBatchCache::default();
                    let cur_qr = load_inode_quota_reserved_bytes(kv, cfs, req.inode_id).await?;
                    let _ = charge_inode_size_growth_cached(
                        fsm,
                        kv,
                        cfs,
                        batch,
                        &mut counters,
                        &mut quota_cache,
                        attr.quota_root_ino,
                        req.inode_id,
                        attr.size,
                        req.min_size,
                        cur_qr,
                    )
                    .await?;
                    fsm.stage_counters(cfs, batch, &counters)?;
                    attr.size = req.min_size;
                    attr.mtime_ns = now_ns;
                    attr.ctime_ns = now_ns;
                    fsm.stage_inode(cfs, batch, &attr)?;
                }
                if reserved_bytes_fully_charged(&attr) {
                    let mut open_st = fsm.load_open_state(kv, cfs, req.inode_id).await?;
                    if open_st.crashed_writer_pending_trim {
                        open_st.crashed_writer_pending_trim = false;
                        fsm.stage_open_state(cfs, batch, req.inode_id, &open_st)?;
                    }
                }
            }
            zulufs_common::encode_compact(&attr)
        }
        NamespaceCmd::SealAndAtomicRename(req) => {
            apply_seal_and_atomic_rename(fsm, kv, cfs, batch, req, None, ts_ms, now_ns).await
        }
        NamespaceCmd::SealAndAtomicRenameChecked {
            req: c,
            remote_tmp_uid,
            remote_dst_uid,
        } => {
            apply_seal_and_atomic_rename(
                fsm,
                kv,
                cfs,
                batch,
                c.req,
                Some(RenameGuard {
                    caller_uid: c.caller_uid,
                    expected_src_inode: c.expected_tmp_inode,
                    expected_dst: c.expected_dst,
                    remote_src_uid: remote_tmp_uid,
                    remote_dst_uid,
                }),
                ts_ms,
                now_ns,
            )
            .await
        }
        NamespaceCmd::ReportSessionState {
            session_id,
            callback_endpoint,
            reported_sizes,
            skip_over_quota,
        } => {
            ensure_session_not_evicted(kv, cfs, session_id).await?;
            let mut sess = fsm.load_session(kv, cfs, session_id).await?;
            if callback_endpoint.is_some() {
                sess.callback_endpoint = callback_endpoint;
            }
            fsm.stage_session(cfs, batch, &sess)?;
            let mut counters = fsm.load_counters(kv, cfs).await?;
            let mut quota_cache = QuotaBatchCache::default();
            let mut inode_cache: std::collections::HashMap<InodeId, Option<InodeAttr>> =
                std::collections::HashMap::new();
            let mut open_cache: std::collections::HashMap<InodeId, InodeOpenState> =
                std::collections::HashMap::new();
            let mut qr_cache: std::collections::HashMap<InodeId, u64> =
                std::collections::HashMap::new();
            let mut any_updated = false;
            let mut fenced_inodes: Vec<zulufs_common::FencedInodeNotice> = Vec::new();
            let upsert_fence_notice = |list: &mut Vec<zulufs_common::FencedInodeNotice>,
                                       inode_id: InodeId,
                                       truncate_seq: u32| {
                if let Some(existing) = list.iter_mut().find(|n| n.inode_id == inode_id) {
                    existing.truncate_seq = truncate_seq;
                } else {
                    list.push(zulufs_common::FencedInodeNotice {
                        inode_id,
                        truncate_seq,
                    });
                }
            };
            for rep in reported_sizes {
                if let std::collections::hash_map::Entry::Vacant(e) = open_cache.entry(rep.inode_id)
                {
                    let loaded = fsm.load_open_state(kv, cfs, rep.inode_id).await?;
                    e.insert(loaded);
                }
                let owns_writer = open_cache.get(&rep.inode_id).is_some_and(|st| {
                    st.writer_handles
                        .get(&session_id)
                        .is_some_and(|h| !h.is_empty())
                });
                if !owns_writer {
                    continue;
                }
                if let std::collections::hash_map::Entry::Vacant(e) =
                    inode_cache.entry(rep.inode_id)
                {
                    let loaded = fsm.load_inode(kv, cfs, rep.inode_id).await?;
                    e.insert(loaded);
                }
                if let Some(attr) = inode_cache.get_mut(&rep.inode_id).and_then(Option::as_mut)
                    && rep.observed_truncate_seq == attr.truncate_seq
                {
                    if rep.size > attr.size {
                        if let std::collections::hash_map::Entry::Vacant(e) =
                            qr_cache.entry(rep.inode_id)
                        {
                            let qr = load_inode_quota_reserved_bytes(kv, cfs, rep.inode_id).await?;
                            e.insert(qr);
                        }
                        let cur_qr = *qr_cache.get(&rep.inode_id).expect("inserted");
                        match charge_inode_size_growth_cached(
                            fsm,
                            kv,
                            cfs,
                            batch,
                            &mut counters,
                            &mut quota_cache,
                            attr.quota_root_ino,
                            rep.inode_id,
                            attr.size,
                            rep.size,
                            cur_qr,
                        )
                        .await
                        {
                            Ok(next_qr) => {
                                qr_cache.insert(rep.inode_id, next_qr);
                                attr.size = rep.size;
                                attr.mtime_ns = now_ns;
                                fsm.stage_inode(cfs, batch, attr)?;
                                any_updated = true;
                                let open_st = open_cache.get_mut(&rep.inode_id).expect("inserted");
                                if open_st.crashed_writer_pending_trim {
                                    if reserved_bytes_fully_charged(attr) {
                                        open_st.crashed_writer_pending_trim = false;
                                        fsm.stage_open_state(cfs, batch, rep.inode_id, open_st)?;
                                        fenced_inodes.retain(|n| n.inode_id != rep.inode_id);
                                    } else {
                                        upsert_fence_notice(
                                            &mut fenced_inodes,
                                            rep.inode_id,
                                            attr.truncate_seq,
                                        );
                                    }
                                }
                            }
                            Err(ZulufsError::QuotaExceeded(_)) if skip_over_quota => {
                                let open_st = open_cache.get_mut(&rep.inode_id).expect("inserted");
                                if open_st.total_writer_handles() > 0
                                    && !open_st.crashed_writer_pending_trim
                                {
                                    open_st.crashed_writer_pending_trim = true;
                                    fsm.stage_open_state(cfs, batch, rep.inode_id, open_st)?;
                                }
                                upsert_fence_notice(
                                    &mut fenced_inodes,
                                    rep.inode_id,
                                    attr.truncate_seq,
                                );
                            }
                            Err(ZulufsError::InvalidArgument(_)) if skip_over_quota => {
                                let open_st = open_cache.get_mut(&rep.inode_id).expect("inserted");
                                if open_st.total_writer_handles() > 0
                                    && !open_st.crashed_writer_pending_trim
                                {
                                    open_st.crashed_writer_pending_trim = true;
                                    fsm.stage_open_state(cfs, batch, rep.inode_id, open_st)?;
                                }
                                upsert_fence_notice(
                                    &mut fenced_inodes,
                                    rep.inode_id,
                                    attr.truncate_seq,
                                );
                            }
                            Err(e) => return Err(e),
                        }
                    } else {
                        let open_st = open_cache.get_mut(&rep.inode_id).expect("inserted");
                        if open_st.crashed_writer_pending_trim {
                            if reserved_bytes_fully_charged(attr) {
                                open_st.crashed_writer_pending_trim = false;
                                fsm.stage_open_state(cfs, batch, rep.inode_id, open_st)?;
                                fenced_inodes.retain(|n| n.inode_id != rep.inode_id);
                            } else {
                                upsert_fence_notice(
                                    &mut fenced_inodes,
                                    rep.inode_id,
                                    attr.truncate_seq,
                                );
                            }
                        }
                    }
                }
            }
            if any_updated {
                fsm.stage_counters(cfs, batch, &counters)?;
            }
            if fenced_inodes.is_empty() {
                Ok(Vec::new())
            } else {
                zulufs_common::encode_compact(&fenced_inodes)
            }
        }
        NamespaceCmd::Flock(req) => {
            if !matches!(req.mode, FlockMode::Unlock) {
                ensure_session_not_evicted(kv, cfs, req.session_id).await?;
            }
            let _ = fsm
                .load_inode(kv, cfs, req.inode_id)
                .await?
                .ok_or_else(|| ZulufsError::EntryNotFound(format!("{:?}", req.inode_id)))?;
            let key = encode_ino_key(b"L/", req.inode_id);
            let mut lock_st = match kv.get(cfs.state_cf, &key).await? {
                Some(raw) => zulufs_common::decode_compact::<InodeLockState>(&raw)?,
                None => InodeLockState::default(),
            };
            let holder = (req.session_id, req.owner_id);
            match req.mode {
                FlockMode::Unlock => {
                    lock_st.shared_holders.remove(&holder);
                    if lock_st.exclusive_holder == Some(holder) {
                        lock_st.exclusive_holder = None;
                    }
                }
                FlockMode::Shared => {
                    if let Some(ex) = lock_st.exclusive_holder {
                        if ex != holder {
                            return Err(ZulufsError::LockConflict(format!(
                                "inode {:?} held exclusively by {:?}",
                                req.inode_id, ex
                            )));
                        }
                        lock_st.exclusive_holder = None;
                    }
                    lock_st.shared_holders.insert(holder);
                }
                FlockMode::Exclusive => {
                    if let Some(ex) = lock_st.exclusive_holder
                        && ex != holder
                    {
                        return Err(ZulufsError::LockConflict(format!(
                            "inode {:?} held exclusively by {:?}",
                            req.inode_id, ex
                        )));
                    }
                    let other_shared = lock_st.shared_holders.iter().any(|&h| h != holder);
                    if other_shared {
                        return Err(ZulufsError::LockConflict(format!(
                            "inode {:?} has active shared holders",
                            req.inode_id
                        )));
                    }
                    lock_st.shared_holders.remove(&holder);
                    lock_st.exclusive_holder = Some(holder);
                }
            }
            let raw = zulufs_common::encode_compact(&lock_st)?;
            batch.put(cfs.state_cf, &key, &raw);

            let still_locked = lock_st
                .exclusive_holder
                .is_some_and(|(s, _)| s == req.session_id)
                || lock_st
                    .shared_holders
                    .iter()
                    .any(|&(s, _)| s == req.session_id);
            if still_locked {
                let mut sess = fsm.load_session(kv, cfs, req.session_id).await?;
                sess.locked_inodes.insert(req.inode_id);
                fsm.stage_session(cfs, batch, &sess)?;
            } else {
                // On Unlock, NEVER resurrect a deleted `E/{session_id}` row!
                let skey = encode_u64_key(b"E/", req.session_id);
                if let Some(raw) = kv.get(cfs.state_cf, &skey).await? {
                    let mut sess: ClientSessionRecord = zulufs_common::decode_compact(&raw)?;
                    sess.locked_inodes.remove(&req.inode_id);
                    fsm.stage_session(cfs, batch, &sess)?;
                }
            }
            Ok(Vec::new())
        }
        NamespaceCmd::ExpireClientSession { session_id } => {
            let sess = fsm.load_session(kv, cfs, session_id).await?;
            batch.delete(cfs.state_cf, &encode_u64_key(b"E/", session_id));
            // Persist Raft-replicated eviction tombstone so expired zombie sessions can NEVER
            // resurrect across leader failovers or snapshots (`ADR-0006` `R6 P1-1`).
            batch.put(cfs.state_cf, &encode_u64_key(b"Z/", session_id), &[1]);

            // 1. Release all `(session_id, *)` whole-file `flock` locks.
            for ino in &sess.locked_inodes {
                let key = encode_ino_key(b"L/", *ino);
                if let Some(raw) = kv.get(cfs.state_cf, &key).await? {
                    let mut lock_st: InodeLockState = zulufs_common::decode_compact(&raw)?;
                    lock_st.shared_holders.retain(|&(s, _)| s != session_id);
                    if lock_st
                        .exclusive_holder
                        .is_some_and(|(s, _)| s == session_id)
                    {
                        lock_st.exclusive_holder = None;
                    }
                    let enc = zulufs_common::encode_compact(&lock_st)?;
                    batch.put(cfs.state_cf, &key, &enc);
                }
            }

            // 2. Evict all reader & writer handles for `session_id`; trim & fence crashed writers!
            let mut counters = fsm.load_counters(kv, cfs).await?;
            let mut quota_cache = QuotaBatchCache::default();
            let mut counters_dirty = false;
            for ino in &sess.open_inodes {
                let mut open_st = fsm.load_open_state(kv, cfs, *ino).await?;
                let had_writer = open_st.writer_handles.remove(&session_id).is_some();
                open_st.reader_handles.remove(&session_id);
                let remaining_writers = open_st.total_writer_handles();
                if remaining_writers == 0 {
                    open_st.write_mode = WriteBufferMode::None;
                    open_st.crashed_writer_pending_trim = false;
                } else if matches!(
                    open_st.write_mode,
                    WriteBufferMode::ExclusiveBuffered { holder_session }
                        | WriteBufferMode::Revoking { holder_session }
                        if holder_session == session_id
                ) {
                    open_st.write_mode = WriteBufferMode::DirectUnbuffered;
                }
                fsm.stage_open_state(cfs, batch, *ino, &open_st)?;

                if let Some(mut attr) = fsm.load_inode(kv, cfs, *ino).await? {
                    if attr.nlink == 0 && !open_st.has_any_open() {
                        let qroot = attr.quota_root_ino.take();
                        let cur_qr = load_inode_quota_reserved_bytes(kv, cfs, *ino).await?;
                        if had_writer
                            || cur_qr > 0
                            || (attr.file_type == FileType::Regular && qroot.is_some())
                        {
                            require_and_clear_write_cap_freeze(kv, cfs, batch, *ino, ts_ms).await?;
                        }
                        let retired_bytes = retire_inode_quota_bytes(kv, cfs, batch, &attr).await?;
                        if qroot.is_some() {
                            check_and_charge_quota_cached(
                                fsm,
                                kv,
                                cfs,
                                batch,
                                &mut counters,
                                &mut quota_cache,
                                qroot,
                                retired_bytes,
                                -1,
                            )
                            .await?;
                            counters_dirty = true;
                            fsm.stage_inode(cfs, batch, &attr)?;
                        }
                        // Unlinked OrphanInode whose final handle just expired: pass the untrimmed
                        // `attr` straight to `GraveyardInode` so all allocated chunks and
                        // `historical_chains` tombstones are reclaimed in one unified pass!
                        enqueue_graveyard(cfs, batch, &attr)?;
                    } else if had_writer && remaining_writers == 0 {
                        let cur_qr = load_inode_quota_reserved_bytes(kv, cfs, *ino).await?;
                        let kept = aligned_chunks_ceil(attr.size);
                        let has_over = has_tail_over_reserved(&attr.alloc_map, kept);
                        if cur_qr > 0 || has_over || attr.quota_root_ino.is_some() {
                            require_and_clear_write_cap_freeze(kv, cfs, batch, *ino, ts_ms).await?;
                        } else if load_inode_write_cap_freeze(kv, cfs, *ino).await?.is_some() {
                            clear_inode_write_cap_freeze(cfs, batch, *ino);
                        }
                        if cur_qr > 0 {
                            let _ = release_inode_quota_reservation_cached(
                                fsm,
                                kv,
                                cfs,
                                batch,
                                &mut counters,
                                &mut quota_cache,
                                attr.quota_root_ino,
                                *ino,
                                cur_qr,
                                0,
                            )
                            .await?;
                            counters_dirty = true;
                        }
                        let has_partial_tail =
                            attr.size > 0 && (attr.size % CHUNK_SIZE_BYTES as u64) != 0;
                        attr.data_generation = attr.data_generation.saturating_add(1);

                        if has_over || has_partial_tail {
                            // Bump `truncate_seq` so delayed `FreeChunkIfExists` / boundary trim
                            // can NEVER wipe a subsequent Writer 2.
                            let cutoff_seq = attr.truncate_seq.saturating_add(1);
                            attr.truncate_seq = cutoff_seq;
                            let mut fence = fsm.load_truncate_fence(kv, cfs, *ino).await?;
                            if has_over {
                                let old_alloc = attr.alloc_map.clone();
                                match &mut attr.alloc_map {
                                    ChunkAllocMap::Dense { chunk_count } => {
                                        *chunk_count = (*chunk_count).min(kept);
                                    }
                                    ChunkAllocMap::Sparse(bm) => {
                                        if kept < u32::MAX {
                                            bm.remove_range(kept..=u32::MAX);
                                        }
                                    }
                                }
                                fence.cutoffs.push((kept, cutoff_seq));
                                if stage_tail_chunk_reclaims::<K>(
                                    cfs,
                                    batch,
                                    &mut counters,
                                    *ino,
                                    attr.stripe_seed,
                                    &old_alloc,
                                    kept,
                                    cutoff_seq,
                                )? {
                                    counters_dirty = true;
                                }
                                if stage_pending_redirect_reclaims_from(
                                    kv,
                                    cfs,
                                    batch,
                                    &mut counters,
                                    *ino,
                                    0,
                                    Some(cutoff_seq),
                                )
                                .await?
                                {
                                    counters_dirty = true;
                                }
                            }
                            if has_partial_tail {
                                let pz = fence
                                    .pending_zero_offset
                                    .map_or(attr.size, |p| p.min(attr.size));
                                let pz_rem = (pz % CHUNK_SIZE_BYTES as u64) as u32;
                                let pz_chunk = (pz / CHUNK_SIZE_BYTES as u64) as u32;
                                if pz_rem != 0 {
                                    fence.pending_zero_offset = Some(pz);
                                    attr.pending_zero_offset = Some(pz);
                                    let tid = counters.next_reclaim_task_id;
                                    counters.next_reclaim_task_id =
                                        counters.next_reclaim_task_id.saturating_add(1);
                                    counters_dirty = true;
                                    stage_deferred_task(
                                        cfs,
                                        batch,
                                        &DeferredReclaimTask::TruncateBoundaryChunk {
                                            task_id: tid,
                                            inode_id: *ino,
                                            stripe_seed: attr.stripe_seed,
                                            chunk_idx: pz_chunk,
                                            new_len: pz_rem,
                                            truncate_seq: cutoff_seq,
                                        },
                                    )?;
                                }
                            }
                            fsm.stage_truncate_fence(cfs, batch, *ino, &fence)?;
                        }
                        fsm.stage_inode(cfs, batch, &attr)?;
                    } else if had_writer && remaining_writers > 0 {
                        let freeze_exp = load_inode_write_cap_freeze(kv, cfs, *ino).await?;
                        if freeze_exp.is_some() {
                            clear_inode_write_cap_freeze(cfs, batch, *ino);
                        }
                        open_st.crashed_writer_pending_trim = true;
                        fsm.stage_open_state(cfs, batch, *ino, &open_st)?;
                    }
                }
            }
            if counters_dirty {
                fsm.stage_counters(cfs, batch, &counters)?;
            }
            Ok(Vec::new())
        }
        NamespaceCmd::CompleteGraveyardReclaim { inode_id } => {
            let gkey = encode_ino_key(b"G/", inode_id);
            if let Some(raw) = kv.get(cfs.state_cf, &gkey).await? {
                let rec: GraveyardInodeRecord = zulufs_common::decode_compact(&raw)?;
                batch.delete(cfs.state_cf, &gkey);
                batch.delete(cfs.state_cf, &encode_ino_key(b"I/", inode_id));
                batch.delete(cfs.state_cf, &encode_ino_key(b"T/", inode_id));
                batch.delete(cfs.state_cf, &encode_ino_key(b"O/", inode_id));
                batch.delete(cfs.state_cf, &encode_ino_key(b"L/", inode_id));
                batch.delete(cfs.state_cf, &encode_ino_key(b"R/", inode_id));
                batch.delete(cfs.state_cf, &encode_ino_key3(b"KB/", inode_id));
                clear_inode_write_cap_freeze(cfs, batch, inode_id);
                let cr_prefix = encode_pending_chunk_redirect_inode_prefix(inode_id);
                for (cr_k, _) in kv.scan_prefix(cfs.state_cf, &cr_prefix).await? {
                    batch.delete(cfs.state_cf, &cr_k);
                }

                // ADR-0009: Insert into `PurgedInodeBitmap` ONLY when `has_stripe_overrides == true`!
                if rec.has_stripe_overrides {
                    let delta = PurgedInodeDelta::single(inode_id).encode();
                    batch.rmw(
                        cfs.state_cf,
                        KEY_PURGED_BITMAP,
                        RmwOp::PurgedInodeDelta,
                        &delta,
                    );
                    fsm.pending_purged.lock().push(inode_id.as_raw());
                }
            }
            Ok(Vec::new())
        }
        NamespaceCmd::CompleteDeferredTask {
            task_id,
            prune_cutoff,
        } => {
            batch.delete(cfs.state_cf, &encode_u64_key(b"Q/", task_id));
            if let Some((ino, _from_chunk, seq)) = prune_cutoff {
                let tkey = encode_ino_key(b"T/", ino);
                if kv.get(cfs.state_cf, &tkey).await?.is_some() {
                    let mut fence = fsm.load_truncate_fence(kv, cfs, ino).await?;
                    fence.cutoffs.retain(|&(_fc, cs)| cs != seq);
                    fsm.stage_truncate_fence(cfs, batch, ino, &fence)?;
                }
            }
            Ok(Vec::new())
        }
        NamespaceCmd::AuthorizeChunkRedirect {
            req,
            default_chain,
            lease_ms,
        } => {
            let inode_id = req.chunk_id.inode_id;
            let chunk_idx = req.chunk_id.chunk_index;
            let chunk_bytes = CHUNK_SIZE_BYTES as u64;
            let chunk_start = u64::from(chunk_idx).saturating_mul(chunk_bytes);
            let chunk_end = u64::from(chunk_idx.saturating_add(1)).saturating_mul(chunk_bytes);
            if let Some(m) = req.min_write_end {
                if m == 0 || m <= chunk_start {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "min_write_end {m} must be greater than target chunk {chunk_idx} start {chunk_start}"
                    )));
                }
                if m > chunk_end {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "min_write_end {m} exceeds target chunk {chunk_idx} end {chunk_end}"
                    )));
                }
            }
            if let Some(freeze_exp) = load_inode_write_cap_freeze(kv, cfs, inode_id).await?
                && ts_ms < freeze_exp
            {
                return Err(ZulufsError::Busy(
                    "inode write capability revocation in progress; retry".into(),
                ));
            }
            let attr = fsm
                .load_inode(kv, cfs, inode_id)
                .await?
                .ok_or_else(|| ZulufsError::EntryNotFound(format!("{inode_id:?}")))?;
            if attr.truncate_seq != req.observed_truncate_seq {
                return Err(ZulufsError::StaleTruncateSeq {
                    expected_min: attr.truncate_seq,
                    actual: req.observed_truncate_seq,
                });
            }
            let open_st = fsm.load_open_state(kv, cfs, inode_id).await?;
            if open_st.total_writer_handles() == 0 {
                return Err(ZulufsError::PermissionDenied(format!(
                    "authorize_chunk_redirect requires an active writer handle on {inode_id:?}"
                )));
            }
            if open_st.crashed_writer_pending_trim {
                return Err(ZulufsError::QuotaExceeded(format!(
                    "inode {:?} is fenced after exceeding directory quota; close or truncate before redirect",
                    inode_id
                )));
            }
            if !attr.alloc_map.is_allocated(chunk_idx) {
                return Err(ZulufsError::InvalidArgument(format!(
                    "chunk {chunk_idx} is not allocated for {inode_id:?}"
                )));
            }
            let mut quota_cache = QuotaBatchCache::default();
            let cur_qr = load_inode_quota_reserved_bytes(kv, cfs, inode_id).await?;
            let has_finite =
                has_finite_byte_quota_cached(fsm, kv, cfs, &mut quota_cache, attr.quota_root_ino)
                    .await?;
            let paid_byte_limit = has_finite.then(|| attr.size.saturating_add(cur_qr));
            if let Some(lim) = paid_byte_limit {
                let need = req.min_write_end.unwrap_or(chunk_start.saturating_add(1));
                if need > lim {
                    return Err(ZulufsError::QuotaExceeded(format!(
                        "redirect min_write_end {need} exceeds paid_byte_limit {lim} for {inode_id:?}"
                    )));
                }
            }
            let alloc_limit = u64::from(attr.alloc_map.reserved_upper_bound())
                .saturating_mul(chunk_bytes)
                .max(attr.size);

            let stripe_key = encode_chunk_stripe_key(CHUNK_STRIPE_KEY_TAG, req.chunk_id);
            let stripe_rec = match kv.get(cfs.state_cf, &stripe_key).await? {
                Some(raw) => Some(zulufs_common::decode_compact::<ChunkStripeRecord>(&raw)?),
                None => None,
            };
            let actual_current_chain = stripe_rec
                .as_ref()
                .map_or(default_chain, |r| r.current_chain);
            if req.old_chain_id != actual_current_chain {
                return Err(ZulufsError::ChunkRedirectedRefreshMeta {
                    chunk_id: req.chunk_id,
                    new_chain_id: Some(actual_current_chain),
                });
            }

            let cr_key = encode_pending_chunk_redirect_key(req.chunk_id);
            let prev_cr = match kv.get(cfs.state_cf, &cr_key).await? {
                Some(raw) => Some(zulufs_common::decode_compact::<PendingChunkRedirect>(&raw)?),
                None => None,
            };
            let mut cap_gen = load_inode_write_cap_gen(kv, cfs, inode_id).await?;
            let shard_cap_epoch = load_shard_write_cap_epoch(kv, cfs).await?;
            let mut bumped_cap_gen: Option<u64> = None;
            let mut superseded: Option<(ChainId, u32, u64)> = None;
            if let Some(ref prev) = prev_cr
                && ts_ms >= prev.expires_at_ms
            {
                batch.delete(cfs.state_cf, &cr_key);
                if prev.candidate_chain != actual_current_chain
                    && prev.candidate_chain != default_chain
                    && stripe_rec
                        .as_ref()
                        .is_none_or(|r| !r.historical_chains.contains(&prev.candidate_chain))
                {
                    cap_gen = bump_inode_write_cap_gen(kv, cfs, batch, inode_id, ts_ms).await?;
                    bumped_cap_gen = Some(cap_gen);
                    let mut counters = fsm.load_counters(kv, cfs).await?;
                    let tid = counters.next_reclaim_task_id;
                    counters.next_reclaim_task_id = tid.saturating_add(1);
                    let cutoff = prev.truncate_seq.saturating_add(1);
                    stage_deferred_task(
                        cfs,
                        batch,
                        &DeferredReclaimTask::DeleteChunkOnChain {
                            task_id: tid,
                            chain_id: prev.candidate_chain,
                            chunk_id: req.chunk_id,
                            cutoff_truncate_seq: cutoff,
                        },
                    )?;
                    fsm.stage_counters(cfs, batch, &counters)?;
                    superseded = Some((prev.candidate_chain, cutoff, tid));
                }
                return zulufs_common::encode_compact(&(
                    paid_byte_limit,
                    alloc_limit,
                    attr.truncate_seq,
                    cap_gen,
                    shard_cap_epoch,
                    bumped_cap_gen,
                    superseded,
                    0u64,
                    true,
                ));
            }
            let mut pending_deletes_for_chunk: Vec<(u64, ChainId, u32)> = Vec::new();
            for (_qk, qv) in kv.scan_prefix(cfs.state_cf, b"Q/").await? {
                if let Ok(DeferredReclaimTask::DeleteChunkOnChain {
                    task_id,
                    chain_id,
                    chunk_id,
                    cutoff_truncate_seq,
                }) = zulufs_common::decode_compact::<DeferredReclaimTask>(&qv)
                    && chunk_id == req.chunk_id
                {
                    if chain_id == req.new_chain_id {
                        return Err(ZulufsError::Busy(format!(
                            "candidate chain {:?} has pending deletion task {task_id} for {:?}; retry or select another chain",
                            req.new_chain_id, req.chunk_id
                        )));
                    }
                    pending_deletes_for_chunk.push((task_id, chain_id, cutoff_truncate_seq));
                }
            }
            let candidate_expires_at_ms = if let Some(ref prev) = prev_cr
                && prev.candidate_chain == req.new_chain_id
                && prev.old_chain == actual_current_chain
                && prev.truncate_seq == attr.truncate_seq
                && prev.expires_at_ms > ts_ms
            {
                // Preserve existing deadline so repeated calls cannot extend a candidate lease.
                prev.expires_at_ms
            } else {
                const MAX_OUTSTANDING_REDIRECT_DELETE_TASKS_PER_CHUNK: usize = 2;
                let preserved_deadline = prev_cr
                    .as_ref()
                    .filter(|p| p.expires_at_ms > ts_ms)
                    .map(|p| p.expires_at_ms);
                if let Some(prev) = prev_cr
                    && prev.candidate_chain != req.new_chain_id
                    && prev.candidate_chain != actual_current_chain
                    && prev.candidate_chain != default_chain
                    && stripe_rec
                        .as_ref()
                        .is_none_or(|r| !r.historical_chains.contains(&prev.candidate_chain))
                {
                    let cutoff = prev.truncate_seq.saturating_add(1);
                    let outstanding_for_chunk = pending_deletes_for_chunk.len();
                    let existing_task_id = pending_deletes_for_chunk
                        .iter()
                        .find(|(_, cid, c_cutoff)| {
                            *cid == prev.candidate_chain && *c_cutoff >= cutoff
                        })
                        .map(|(tid, _, _)| *tid);
                    if existing_task_id.is_none()
                        && outstanding_for_chunk >= MAX_OUTSTANDING_REDIRECT_DELETE_TASKS_PER_CHUNK
                    {
                        return Err(ZulufsError::Busy(format!(
                            "too many pending redirect cleanup tasks for {:?}; retry",
                            req.chunk_id
                        )));
                    }
                    cap_gen = bump_inode_write_cap_gen(kv, cfs, batch, inode_id, ts_ms).await?;
                    bumped_cap_gen = Some(cap_gen);
                    let tid = if let Some(tid) = existing_task_id {
                        tid
                    } else {
                        let mut counters = fsm.load_counters(kv, cfs).await?;
                        let tid = counters.next_reclaim_task_id;
                        counters.next_reclaim_task_id = tid.saturating_add(1);
                        stage_deferred_task(
                            cfs,
                            batch,
                            &DeferredReclaimTask::DeleteChunkOnChain {
                                task_id: tid,
                                chain_id: prev.candidate_chain,
                                chunk_id: req.chunk_id,
                                cutoff_truncate_seq: cutoff,
                            },
                        )?;
                        fsm.stage_counters(cfs, batch, &counters)?;
                        tid
                    };
                    superseded = Some((prev.candidate_chain, cutoff, tid));
                }
                preserved_deadline.unwrap_or_else(|| ts_ms.saturating_add(lease_ms.max(1)))
            };
            let next_cr = PendingChunkRedirect {
                old_chain: actual_current_chain,
                candidate_chain: req.new_chain_id,
                truncate_seq: attr.truncate_seq,
                expires_at_ms: candidate_expires_at_ms,
            };
            let enc_cr = zulufs_common::encode_compact(&next_cr)?;
            batch.put(cfs.state_cf, &cr_key, &enc_cr);
            zulufs_common::encode_compact(&(
                paid_byte_limit,
                alloc_limit,
                attr.truncate_seq,
                cap_gen,
                shard_cap_epoch,
                bumped_cap_gen,
                superseded,
                candidate_expires_at_ms,
                false,
            ))
        }
        NamespaceCmd::ExpirePendingChunkRedirects { now_ms } => {
            let eff_now = ts_ms.max(now_ms);
            let rows = kv
                .scan_prefix(cfs.state_cf, PREFIX_PENDING_CHUNK_REDIRECT)
                .await?;
            let mut counters_opt: Option<NamespaceCounters> = None;
            let mut bumped_map: std::collections::BTreeMap<InodeId, u64> =
                std::collections::BTreeMap::new();
            for (cr_k, cr_v) in rows {
                if cr_k.len() != 15 {
                    continue;
                }
                let pending: PendingChunkRedirect = zulufs_common::decode_compact(&cr_v)?;
                if pending.expires_at_ms > eff_now {
                    continue;
                }
                let inode_id =
                    InodeId::from_raw(u64::from_be_bytes(cr_k[3..11].try_into().expect("8 bytes")));
                let chunk_idx = u32::from_be_bytes(cr_k[11..15].try_into().expect("4 bytes"));
                let chunk_id = ChunkId::new(inode_id, chunk_idx);
                batch.delete(cfs.state_cf, &cr_k);
                if let std::collections::btree_map::Entry::Vacant(e) = bumped_map.entry(inode_id) {
                    let new_gen =
                        bump_inode_write_cap_gen(kv, cfs, batch, inode_id, eff_now).await?;
                    e.insert(new_gen);
                }
                let stripe_key = encode_chunk_stripe_key(CHUNK_STRIPE_KEY_TAG, chunk_id);
                let is_tracked = match kv.get(cfs.state_cf, &stripe_key).await? {
                    Some(raw) => {
                        let rec: ChunkStripeRecord = zulufs_common::decode_compact(&raw)?;
                        rec.current_chain == pending.candidate_chain
                            || rec.historical_chains.contains(&pending.candidate_chain)
                    }
                    None => false,
                };
                if !is_tracked {
                    let counters = match counters_opt.as_mut() {
                        Some(c) => c,
                        None => counters_opt.insert(fsm.load_counters(kv, cfs).await?),
                    };
                    let tid = counters.next_reclaim_task_id;
                    counters.next_reclaim_task_id = tid.saturating_add(1);
                    stage_deferred_task(
                        cfs,
                        batch,
                        &DeferredReclaimTask::DeleteChunkOnChain {
                            task_id: tid,
                            chain_id: pending.candidate_chain,
                            chunk_id,
                            cutoff_truncate_seq: pending.truncate_seq.saturating_add(1),
                        },
                    )?;
                }
            }
            if let Some(ref counters) = counters_opt {
                fsm.stage_counters(cfs, batch, counters)?;
            }
            let bumped_inodes: Vec<(InodeId, u64)> = bumped_map.into_iter().collect();
            zulufs_common::encode_compact(&bumped_inodes)
        }
        _ => unreachable!("handled in NamespaceFsm::apply_namespace_cmd"),
    }
}

#[allow(clippy::too_many_arguments)]
async fn apply_record_chunk_stripe_override<K: KvEngine>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: zulufs_common::RecordChunkStripeOverrideReq,
    ts_ms: u64,
    require_authorized_candidate: bool,
) -> Result<Vec<u8>> {
    let mut attr = fsm
        .load_inode(kv, cfs, req.chunk_id.inode_id)
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(format!("{:?}", req.chunk_id.inode_id)))?;
    // P1-7: Reject pre-truncate redirect overrides so concurrent `O_TRUNC` + GC cannot
    // resurrect truncated chunks!
    if let Some(obs_seq) = req.observed_truncate_seq
        && obs_seq != attr.truncate_seq
    {
        return Err(ZulufsError::StaleTruncateSeq {
            expected_min: attr.truncate_seq,
            actual: obs_seq,
        });
    }
    // Tag `b'S'` (`CHUNK_STRIPE_KEY_TAG`) is reserved EXCLUSIVELY for `13 B` ChunkStripe rows!
    let key = encode_chunk_stripe_key(CHUNK_STRIPE_KEY_TAG, req.chunk_id);
    let mut existing_current: Option<ChainId> = None;
    let mut rec = match kv.get(cfs.state_cf, &key).await? {
        Some(raw) => {
            let existing = zulufs_common::decode_compact::<ChunkStripeRecord>(&raw)?;
            if existing.current_chain == req.new_chain_id {
                return Ok(Vec::new());
            }
            // Strict CAS on `req.old_chain_id` vs `existing.current_chain` so concurrent
            // multi-writer redirects never clobber an earlier winner!
            if req.old_chain_id != Some(existing.current_chain) {
                return Err(ZulufsError::ChunkRedirectedRefreshMeta {
                    chunk_id: req.chunk_id,
                    new_chain_id: Some(existing.current_chain),
                });
            }
            existing_current = Some(existing.current_chain);
            existing
        }
        None => ChunkStripeRecord {
            current_chain: req.new_chain_id,
            historical_chains: Vec::new(),
        },
    };

    let cr_key = encode_pending_chunk_redirect_key(req.chunk_id);
    let prev_cr = match kv.get(cfs.state_cf, &cr_key).await? {
        Some(cr_raw) => Some(zulufs_common::decode_compact::<PendingChunkRedirect>(
            &cr_raw,
        )?),
        None => None,
    };
    if require_authorized_candidate {
        let authorized = prev_cr.as_ref().is_some_and(|prev| {
            prev.candidate_chain == req.new_chain_id
                && prev.truncate_seq == attr.truncate_seq
                && req.old_chain_id.is_none_or(|o| o == prev.old_chain)
                && prev.expires_at_ms > 0
                && ts_ms < prev.expires_at_ms
        });
        if !authorized {
            return Err(ZulufsError::ChunkRedirectedRefreshMeta {
                chunk_id: req.chunk_id,
                new_chain_id: existing_current.or(req.old_chain_id),
            });
        }
    } else if let Some(ref prev) = prev_cr
        && prev.candidate_chain == req.new_chain_id
        && prev.expires_at_ms > 0
        && ts_ms >= prev.expires_at_ms
    {
        return Err(ZulufsError::ChunkRedirectedRefreshMeta {
            chunk_id: req.chunk_id,
            new_chain_id: existing_current.or(req.old_chain_id),
        });
    }

    if let Some(old_c) = req.old_chain_id
        && old_c != req.new_chain_id
        && !rec.historical_chains.contains(&old_c)
    {
        rec.historical_chains.push(old_c);
    }
    if rec.current_chain != req.new_chain_id && !rec.historical_chains.contains(&rec.current_chain)
    {
        rec.historical_chains.push(rec.current_chain);
    }
    rec.historical_chains.retain(|&c| c != req.new_chain_id);
    rec.current_chain = req.new_chain_id;

    let enc_rec = zulufs_common::encode_compact(&rec)?;
    batch.put(cfs.state_cf, &key, &enc_rec);

    let mut counters_opt: Option<NamespaceCounters> = None;
    let mut staged_cr_task = false;
    if let Some(prev) = prev_cr {
        batch.delete(cfs.state_cf, &cr_key);
        if prev.candidate_chain != req.new_chain_id
            && prev.candidate_chain != req.old_chain_id.unwrap_or(ChainId(0))
            && !rec.historical_chains.contains(&prev.candidate_chain)
        {
            let counters = counters_opt.insert(fsm.load_counters(kv, cfs).await?);
            let tid = counters.next_reclaim_task_id;
            counters.next_reclaim_task_id = tid.saturating_add(1);
            stage_deferred_task(
                cfs,
                batch,
                &DeferredReclaimTask::DeleteChunkOnChain {
                    task_id: tid,
                    chain_id: prev.candidate_chain,
                    chunk_id: req.chunk_id,
                    cutoff_truncate_seq: prev.truncate_seq.saturating_add(1),
                },
            )?;
            staged_cr_task = true;
        }
    }
    attr.has_stripe_overrides = true;
    if !attr.alloc_map.is_allocated(req.chunk_id.chunk_index) && attr.quota_root_ino.is_some() {
        let mut quota_cache = QuotaBatchCache::default();
        let cur_qr = load_inode_quota_reserved_bytes(kv, cfs, req.chunk_id.inode_id).await?;
        let chunk_bytes = CHUNK_SIZE_BYTES as u64;
        let chunk_end = u64::from(req.chunk_id.chunk_index)
            .saturating_add(1)
            .saturating_mul(chunk_bytes);
        let existing_upper_end =
            u64::from(attr.alloc_map.reserved_upper_bound()).saturating_mul(chunk_bytes);
        let min_write_end = chunk_end.max(existing_upper_end);
        let preferred_extra = min_write_end.saturating_sub(attr.size.saturating_add(cur_qr));
        let required_chunks = req.chunk_id.chunk_index.saturating_add(1);
        let plan = plan_chunk_reservation_quota_headroom(
            fsm,
            kv,
            cfs,
            &mut quota_cache,
            attr.quota_root_ino,
            attr.size,
            cur_qr,
            min_write_end,
            required_chunks,
            preferred_extra,
            false,
        )
        .await?;
        attr.alloc_map.mark_allocated(req.chunk_id.chunk_index);
        if let Some((rem, _)) = plan
            && inode_max_writable_tail_bytes(&attr.alloc_map, attr.size) > cur_qr
        {
            let counters = match counters_opt.as_mut() {
                Some(c) => c,
                None => counters_opt.insert(fsm.load_counters(kv, cfs).await?),
            };
            let next_qr = commit_chunk_reservation_charge_cached(
                fsm,
                kv,
                cfs,
                batch,
                counters,
                &mut quota_cache,
                attr.quota_root_ino,
                req.chunk_id.inode_id,
                &attr.alloc_map,
                attr.size,
                cur_qr,
                rem,
                false,
            )
            .await?;
            if next_qr == cur_qr && !staged_cr_task {
                counters_opt = None;
            }
        }
    } else {
        attr.alloc_map.mark_allocated(req.chunk_id.chunk_index);
    }
    fsm.stage_inode(cfs, batch, &attr)?;

    if let Some(old_chain) = req.old_chain_id {
        let counters = match counters_opt.as_mut() {
            Some(c) => c,
            None => counters_opt.insert(fsm.load_counters(kv, cfs).await?),
        };
        let tid = counters.next_reclaim_task_id;
        counters.next_reclaim_task_id = counters.next_reclaim_task_id.saturating_add(1);
        stage_deferred_task(
            cfs,
            batch,
            &DeferredReclaimTask::TombstoneRedirected {
                task_id: tid,
                old_chain,
                chunk_id: req.chunk_id,
                new_chain: req.new_chain_id,
            },
        )?;
    }
    if let Some(ref counters) = counters_opt {
        fsm.stage_counters(cfs, batch, counters)?;
    }
    Ok(Vec::new())
}

#[allow(clippy::too_many_arguments)]
async fn apply_seal_and_atomic_rename<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: SealAndAtomicRenameReq,
    checked: Option<RenameGuard>,
    ts_ms: u64,
    now_ns: i64,
) -> Result<Vec<u8>> {
    ensure_session_not_evicted(kv, cfs, req.session_id).await?;
    validate_name(&req.tmp_name)?;
    validate_name(&req.dst_name)?;
    let src_h16 = dir_name_hash16(req.tmp_name.as_bytes());
    let dst_h16 = dir_name_hash16(req.dst_name.as_bytes());
    let tmp_dm = fsm
        .load_existing_parent_dir_meta(kv, cfs, req.tmp_parent)
        .await?;
    let tmp_max_epoch = tmp_dm.max_partition_epoch();
    validate_partition_writable(fsm.config().home_shard, &tmp_dm, src_h16, ts_ms)?;
    let dst_dm = if req.dst_parent == req.tmp_parent {
        tmp_dm
    } else {
        fsm.load_existing_parent_dir_meta(kv, cfs, req.dst_parent)
            .await?
    };
    validate_partition_writable(fsm.config().home_shard, &dst_dm, dst_h16, ts_ms)?;
    let src_entry = kv
        .get_dentry(cfs.dir_cf, req.tmp_parent, src_h16, req.tmp_name.as_bytes())
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(req.tmp_name.clone()))?;
    if src_entry.inode_id.home_shard() != fsm.config().home_shard {
        return Err(ZulufsError::StaleDirPartitionEpoch {
            expected: tmp_max_epoch.saturating_add(1),
            actual: tmp_max_epoch,
        });
    }
    let mut attr = fsm
        .load_inode(kv, cfs, src_entry.inode_id)
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(req.tmp_name.clone()))?;
    if let Some(ref g) = checked {
        fsm.check_fsm_sticky_checked(
            kv,
            cfs,
            g.caller_uid,
            req.tmp_parent,
            src_entry.inode_id,
            g.remote_src_uid,
        )
        .await?;
        if src_entry.inode_id != g.expected_src_inode {
            return Err(ZulufsError::LockConflict(format!(
                "{DENTRY_GUARD_MISMATCH_PREFIX} seal tmp '{}' inode changed ({:?} != {:?})",
                req.tmp_name, src_entry.inode_id, g.expected_src_inode
            )));
        }
    }
    if attr.file_type == FileType::Directory {
        return Err(ZulufsError::IsADirectory(req.tmp_name));
    }
    if attr.file_type != FileType::Regular {
        return Err(ZulufsError::InvalidArgument(format!(
            "'{}' is not a regular file",
            req.tmp_name
        )));
    }
    let mut open_st = fsm.load_open_state(kv, cfs, attr.inode_id).await?;
    let owns_writer = open_st
        .writer_handles
        .get(&req.session_id)
        .is_some_and(|handles| handles.contains(&req.handle_id));
    if !owns_writer {
        return Err(ZulufsError::StaleHandle(format!(
            "writer handle ({}, {}) is not open on {:?}",
            req.session_id, req.handle_id, attr.inode_id
        )));
    }
    let mut counters = fsm.load_counters(kv, cfs).await?;
    let mut quota_cache = QuotaBatchCache::default();
    let mut cur_qr = load_inode_quota_reserved_bytes(kv, cfs, attr.inode_id).await?;
    if req.observed_truncate_seq == attr.truncate_seq && req.final_size > attr.size {
        cur_qr = charge_inode_size_growth_cached(
            fsm,
            kv,
            cfs,
            batch,
            &mut counters,
            &mut quota_cache,
            attr.quota_root_ino,
            attr.inode_id,
            attr.size,
            req.final_size,
            cur_qr,
        )
        .await?;
        attr.size = req.final_size;
    }

    // Close the writer handle first so `alloc_map` trimming and `data_generation` bump
    // happen ONLY when the final writer handle closes (`prev_writers > 0 && cur == 0`).
    let prev_writers = open_st.total_writer_handles();
    if let Some(handles) = open_st.writer_handles.get_mut(&req.session_id) {
        handles.remove(&req.handle_id);
        if handles.is_empty() {
            open_st.writer_handles.remove(&req.session_id);
        }
    }
    let cur_writers = open_st.total_writer_handles();
    if cur_writers == 0 {
        open_st.write_mode = WriteBufferMode::None;
    }
    fsm.stage_open_state(cfs, batch, attr.inode_id, &open_st)?;
    if !open_st.reader_handles.contains_key(&req.session_id)
        && !open_st.writer_handles.contains_key(&req.session_id)
    {
        let skey = encode_u64_key(b"E/", req.session_id);
        if let Some(raw) = kv.get(cfs.state_cf, &skey).await? {
            let mut sess: ClientSessionRecord = zulufs_common::decode_compact(&raw)?;
            sess.open_inodes.remove(&attr.inode_id);
            fsm.stage_session(cfs, batch, &sess)?;
        }
    }

    if prev_writers > 0 && cur_writers == 0 {
        let kept = aligned_chunks_ceil(attr.size);
        if open_st.crashed_writer_pending_trim {
            open_st.crashed_writer_pending_trim = false;
            fsm.stage_open_state(cfs, batch, attr.inode_id, &open_st)?;
            let has_over = has_tail_over_reserved(&attr.alloc_map, kept);
            let has_partial_tail = attr.size > 0 && (attr.size % CHUNK_SIZE_BYTES as u64) != 0;
            if has_over || has_partial_tail {
                let cutoff_seq = attr.truncate_seq.saturating_add(1);
                attr.truncate_seq = cutoff_seq;
                let mut fence = fsm.load_truncate_fence(kv, cfs, attr.inode_id).await?;
                if has_over {
                    fence.cutoffs.push((kept, cutoff_seq));
                    let _ = stage_tail_chunk_reclaims::<K>(
                        cfs,
                        batch,
                        &mut counters,
                        attr.inode_id,
                        attr.stripe_seed,
                        &attr.alloc_map,
                        kept,
                        cutoff_seq,
                    )?;
                    let _ = stage_pending_redirect_reclaims_from(
                        kv,
                        cfs,
                        batch,
                        &mut counters,
                        attr.inode_id,
                        0,
                        Some(cutoff_seq),
                    )
                    .await?;
                }
                if has_partial_tail {
                    let pz = fence
                        .pending_zero_offset
                        .map_or(attr.size, |p| p.min(attr.size));
                    let pz_rem = (pz % CHUNK_SIZE_BYTES as u64) as u32;
                    let pz_chunk = (pz / CHUNK_SIZE_BYTES as u64) as u32;
                    if pz_rem != 0 {
                        fence.pending_zero_offset = Some(pz);
                        attr.pending_zero_offset = Some(pz);
                        let tid = counters.next_reclaim_task_id;
                        counters.next_reclaim_task_id =
                            counters.next_reclaim_task_id.saturating_add(1);
                        stage_deferred_task(
                            cfs,
                            batch,
                            &DeferredReclaimTask::TruncateBoundaryChunk {
                                task_id: tid,
                                inode_id: attr.inode_id,
                                stripe_seed: attr.stripe_seed,
                                chunk_idx: pz_chunk,
                                new_len: pz_rem,
                                truncate_seq: cutoff_seq,
                            },
                        )?;
                    }
                }
                fsm.stage_truncate_fence(cfs, batch, attr.inode_id, &fence)?;
            }
        } else if has_tail_over_reserved(&attr.alloc_map, kept) {
            let _ = stage_pending_redirect_reclaims_from(
                kv,
                cfs,
                batch,
                &mut counters,
                attr.inode_id,
                kept,
                None,
            )
            .await?;
        }
        match &mut attr.alloc_map {
            ChunkAllocMap::Dense { chunk_count } => {
                if *chunk_count > kept {
                    *chunk_count = kept;
                }
            }
            ChunkAllocMap::Sparse(bm) => {
                if kept < u32::MAX {
                    bm.remove_range(kept..=u32::MAX);
                }
            }
        }
        let has_over_seal = has_tail_over_reserved(&attr.alloc_map, kept);
        if cur_qr > 0 || (has_over_seal && attr.quota_root_ino.is_some()) {
            require_and_clear_write_cap_freeze(kv, cfs, batch, attr.inode_id, ts_ms).await?;
        }
        if cur_qr > 0 {
            cur_qr = release_inode_quota_reservation_cached(
                fsm,
                kv,
                cfs,
                batch,
                &mut counters,
                &mut quota_cache,
                attr.quota_root_ino,
                attr.inode_id,
                cur_qr,
                0,
            )
            .await?;
        }
        attr.data_generation = attr.data_generation.saturating_add(1);
    }
    attr.mtime_ns = now_ns;
    attr.ctime_ns = now_ns;
    fsm.stage_inode(cfs, batch, &attr)?;

    // Perform atomic rename in the same single KvWriteBatch sharing `counters` and
    // `quota_cache` (`R2 P0-3`), then stage `counters` and sealed `attr` LAST!
    let _ = apply_rename_with_state(
        fsm,
        kv,
        cfs,
        batch,
        &mut counters,
        &mut quota_cache,
        RenameReq {
            src_parent: req.tmp_parent,
            src_name: req.tmp_name,
            dst_parent: req.dst_parent,
            dst_name: req.dst_name,
        },
        Some((&mut attr, cur_qr, cur_writers)),
        checked,
        ts_ms,
        now_ns,
    )
    .await?;
    fsm.stage_counters(cfs, batch, &counters)?;
    fsm.stage_inode(cfs, batch, &attr)?;
    zulufs_common::encode_compact(&attr)
}
