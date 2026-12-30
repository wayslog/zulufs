//! Crash-safe `xxh3` dynamic directory sharding, narrow-range Freeze-Ship-Switch half-split,
//! remote partition validation, split-directory `rmdir` fencing, and cross-shard rename commits
//! (`ADR-0008`, `ADR-0013`).

use zulufs_common::{
    CommitPartitionSplitReq, CrossShardOutboxOp, CrossShardRenameAction, CrossShardRenameCommitReq,
    CrossShardRenameCommitResp, DirMeta, DirectoryPartitionRange, ExpectedDentry, FileType,
    FreezeEmptyPartitionReq, FreezeEmptyPartitionResp, FreezeSubrangeReq, HomeShardId, InodeId,
    InstallPartitionEntriesReq, PreShardDirReq, Result, UnfreezePartitionReq, ZulufsError,
    dir_name_hash16,
};
use zulufs_kv::{DirIndexStore, KvEngine, KvWriteBatch};

use crate::namespace::fsm::{DENTRY_GUARD_MISMATCH_PREFIX, NamespaceFsm, validate_name};
use crate::namespace::fsm_leases::retire_unlinked_inode;
use crate::namespace::m5_enterprise::{
    check_and_charge_quota, mark_rename_dedup_done, rename_dedup_key, rename_src_auth_key,
    retired_quota_bytes, stage_outbox_item,
};
use crate::namespace::types::*;
use crate::raft_adaptor::GroupCfHandles;

/// Validates that `self_shard` owns `hash16` inside `dm`, and that neither a `FreezeSubrange`
/// nor a `FreezeEmptyPartition` (`deleting`) lease currently blocks writes to `hash16`.
pub(crate) fn validate_partition_writable(
    self_shard: HomeShardId,
    dm: &DirMeta,
    hash16: u16,
    ts_ms: u64,
) -> Result<()> {
    if dm.deleting && ts_ms < dm.freeze_lease_expires_ms {
        return Err(ZulufsError::Busy(
            "directory is frozen for split-directory rmdir".into(),
        ));
    }
    if let Some((f_start, f_end)) = dm.frozen_subrange
        && ts_ms < dm.freeze_lease_expires_ms
        && hash16 >= f_start
        && hash16 <= f_end
    {
        return Err(ZulufsError::StaleDirPartitionEpoch {
            expected: dm.max_partition_epoch().saturating_add(1),
            actual: dm.max_partition_epoch(),
        });
    }
    let owned_here = dm
        .partitions
        .iter()
        .any(|p| p.owner_shard == self_shard && p.contains(hash16));
    if !owned_here {
        return Err(ZulufsError::StaleDirPartitionEpoch {
            expected: dm.max_partition_epoch().saturating_add(1),
            actual: dm.max_partition_epoch(),
        });
    }
    Ok(())
}

/// Applies explicit directory pre-sharding (`zulufs.dir_shards = 2^k`) on an empty directory.
pub(crate) async fn apply_pre_shard_dir<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: PreShardDirReq,
) -> Result<Vec<u8>> {
    let k = req.shard_ids.len();
    if k == 0 || !k.is_power_of_two() || k > 256 {
        return Err(ZulufsError::InvalidArgument(format!(
            "pre-shard count {k} must be a power of two in 1..=256"
        )));
    }
    let mut dm = fsm
        .load_dir_meta(kv, cfs, req.dir_ino)
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(format!("dir {:?} not found", req.dir_ino)))?;
    if dm.local_dentry_count > 0 || dm.partitions.len() > 1 {
        return Err(ZulufsError::InvalidArgument(
            "pre-shard requires an empty unsplit directory".into(),
        ));
    }
    let next_epoch = dm.max_partition_epoch().saturating_add(1);
    let step = (65_536u32 / (k as u32)) as u16;
    let mut partitions = Vec::with_capacity(k);
    for (i, &shard) in req.shard_ids.iter().enumerate() {
        let start = (i as u32 * u32::from(step)) as u16;
        let end = if i + 1 == k {
            u16::MAX
        } else {
            ((i + 1) as u32 * u32::from(step) - 1) as u16
        };
        partitions.push(DirectoryPartitionRange {
            start_hash: start,
            end_hash: end,
            owner_shard: shard,
            partition_epoch: next_epoch,
        });
    }
    dm.partitions = partitions;
    fsm.stage_dir_meta(cfs, batch, req.dir_ino, &dm)?;
    zulufs_common::encode_compact(&dm)
}

/// Step 1 of Freeze-Ship-Switch: freezes `[freeze_start..=freeze_end]` on the source shard with a
/// bounded lease and persists `SplitIntentRecord` (`b"W/{dir_ino}"`).
pub(crate) async fn apply_freeze_subrange<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: FreezeSubrangeReq,
    ts_ms: u64,
) -> Result<Vec<u8>> {
    if req.freeze_start > req.freeze_end {
        return Err(ZulufsError::InvalidArgument(
            "freeze_start must be <= freeze_end".into(),
        ));
    }
    if req.dest_shard == fsm.config().home_shard {
        return Err(ZulufsError::InvalidArgument(
            "split dest_shard must differ from source shard".into(),
        ));
    }
    let mut dm = fsm
        .load_dir_meta(kv, cfs, req.dir_ino)
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(format!("dir {:?} not found", req.dir_ino)))?;
    if dm.deleting && ts_ms < dm.freeze_lease_expires_ms {
        return Err(ZulufsError::Busy("directory is frozen for rmdir".into()));
    }
    let lease_ms = req.lease_ms.clamp(500, 30_000);
    let expires_at_ms = ts_ms.saturating_add(lease_ms);
    dm.frozen_subrange = Some((req.freeze_start, req.freeze_end));
    dm.freeze_lease_expires_ms = expires_at_ms;
    // Bump epoch on the frozen local partition so retries after an aborted split never collide
    // with an earlier aborted `InstallPartitionEntries` epoch (`R2 P1-11`).
    let self_shard = fsm.config().home_shard;
    for p in &mut dm.partitions {
        if p.owner_shard == self_shard
            && p.start_hash <= req.freeze_start
            && p.end_hash >= req.freeze_end
        {
            p.partition_epoch = p.partition_epoch.saturating_add(1);
        }
    }

    let intent = SplitIntentRecord {
        dir_ino: req.dir_ino,
        freeze_start: req.freeze_start,
        freeze_end: req.freeze_end,
        dest_shard: req.dest_shard,
        expires_at_ms,
    };
    let intent_raw = zulufs_common::encode_compact(&intent)?;
    batch.put(
        cfs.state_cf,
        &encode_ino_key(b"W/", req.dir_ino),
        &intent_raw,
    );
    fsm.stage_dir_meta(cfs, batch, req.dir_ino, &dm)?;
    zulufs_common::encode_compact(&dm)
}

/// Step 2 of Freeze-Ship-Switch: idempotently installs shipped `DirEntry` rows + local `DirMeta`
/// onto `dest_shard`.
pub(crate) async fn apply_install_partition_entries<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: InstallPartitionEntriesReq,
) -> Result<Vec<u8>> {
    let mut dm = fsm
        .load_dir_meta(kv, cfs, req.dir_ino)
        .await?
        .unwrap_or_else(|| DirMeta {
            parent_ino: req.parent_ino,
            local_dentry_count: 0,
            partitions: Vec::new(),
            quota_root_ino: req.quota_root_ino,
            frozen_subrange: None,
            deleting: false,
            freeze_lease_expires_ms: 0,
        });

    // Reject/no-op any idempotent retry OR stale replay where any overlapping partition already
    // exists at `>= req.partition.partition_epoch` so live dentries or quota_root_ino are never
    // resurrected or clobbered (`R4 P1-1`).
    let stale_or_installed = dm.partitions.iter().any(|p| {
        p.start_hash <= req.partition.end_hash
            && p.end_hash >= req.partition.start_hash
            && p.partition_epoch >= req.partition.partition_epoch
    });
    if stale_or_installed {
        return zulufs_common::encode_compact(&dm);
    }

    // Prune any overlapping stale partitions/dentries left over from an aborted earlier split (`R2 P1-11`).
    let mut stale_removed = 0u64;
    let mut cursor = 0u64;
    loop {
        let page = kv
            .list_dir(
                cfs.dir_cf,
                req.dir_ino,
                req.partition.start_hash..=req.partition.end_hash,
                cursor,
                1024,
            )
            .await?;
        for old in &page.entries {
            if let Ok(old_name) = std::str::from_utf8(&old.name) {
                fsm.stage_delete_dentry(cfs, batch, req.dir_ino, old_name);
                stale_removed = stale_removed.saturating_add(1);
            }
        }
        match page.next_cursor {
            Some(next) => cursor = next,
            None => break,
        }
    }
    dm.local_dentry_count = dm.local_dentry_count.saturating_sub(stale_removed);
    // Remove or clip any overlapping partition range so `dm.partitions` stays disjoint.
    let (ns, ne) = (req.partition.start_hash, req.partition.end_hash);
    let mut rebuilt = Vec::with_capacity(dm.partitions.len() + 2);
    for p in dm.partitions.drain(..) {
        if p.end_hash < ns || p.start_hash > ne {
            rebuilt.push(p);
        } else {
            if p.start_hash < ns {
                let mut left = p;
                left.end_hash = ns - 1;
                rebuilt.push(left);
            }
            if p.end_hash > ne {
                let mut right = p;
                right.start_hash = ne + 1;
                rebuilt.push(right);
            }
        }
    }
    rebuilt.push(req.partition);
    rebuilt.sort_by_key(|p| p.start_hash);
    dm.partitions = rebuilt;
    dm.quota_root_ino = req.quota_root_ino;

    let mut newly_added = 0u64;
    for entry in &req.entries {
        let name = std::str::from_utf8(&entry.name)
            .map_err(|e| ZulufsError::InvalidArgument(format!("bad UTF-8 dentry: {e}")))?;
        newly_added = newly_added.saturating_add(1);
        fsm.stage_dentry(cfs, batch, req.dir_ino, name, entry);
    }
    dm.local_dentry_count = dm.local_dentry_count.saturating_add(newly_added);
    fsm.stage_dir_meta(cfs, batch, req.dir_ino, &dm)?;
    zulufs_common::encode_compact(&dm)
}

/// Step 3 of Freeze-Ship-Switch: verifies active freeze lease (`R1 P0-6`), atomically shrinks
/// local range, clears freeze/SplitIntent, deletes migrated local dentries, and updates
/// `dm.partitions` (or enqueues `UpdateDirPartitionTable` outbox to `dir_ino.home_shard()`).
pub(crate) async fn apply_commit_partition_split<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: CommitPartitionSplitReq,
    ts_ms: u64,
) -> Result<Vec<u8>> {
    let mut dm = fsm
        .load_dir_meta(kv, cfs, req.dir_ino)
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(format!("dir {:?} not found", req.dir_ino)))?;

    let expected_freeze = (
        req.shipped_partition.start_hash,
        req.shipped_partition.end_hash,
    );
    if dm.frozen_subrange != Some(expected_freeze) || ts_ms >= dm.freeze_lease_expires_ms {
        return Err(ZulufsError::Busy(format!(
            "split freeze lease expired or mismatched for dir {:?} before commit",
            req.dir_ino
        )));
    }

    let old_start = req.new_local_partition.start_hash;
    let old_end = req.shipped_partition.end_hash;

    // Delete migrated local dentries atomically in the SAME KvWriteBatch.
    let mut removed = 0u64;
    for name in &req.migrated_names {
        let h16 = dir_name_hash16(name.as_bytes());
        if kv
            .get_dentry(cfs.dir_cf, req.dir_ino, h16, name.as_bytes())
            .await?
            .is_some()
        {
            removed = removed.saturating_add(1);
            fsm.stage_delete_dentry(cfs, batch, req.dir_ino, name);
        }
    }
    dm.local_dentry_count = dm.local_dentry_count.saturating_sub(removed);
    dm.frozen_subrange = None;
    dm.freeze_lease_expires_ms = 0;

    // Replace old range with [new_local_partition, shipped_partition] on home shard,
    // or shrink local range and enqueue `UpdateDirPartitionTable` outbox if remote!
    if fsm.config().home_shard == req.dir_ino.home_shard() {
        dm.partitions
            .retain(|p| !(p.start_hash == old_start && p.end_hash == old_end));
        dm.partitions.push(req.new_local_partition);
        dm.partitions.push(req.shipped_partition);
        dm.partitions.sort_by_key(|p| p.start_hash);
    } else {
        dm.partitions
            .retain(|p| !(p.start_hash == old_start && p.end_hash == old_end));
        dm.partitions.push(req.new_local_partition);
        dm.partitions.sort_by_key(|p| p.start_hash);

        let mut counters = fsm.load_counters(kv, cfs).await?;
        stage_outbox_item(
            fsm.config().home_shard,
            cfs,
            batch,
            &mut counters,
            req.dir_ino.home_shard(),
            CrossShardOutboxOp::UpdateDirPartitionTable {
                dir_ino: req.dir_ino,
                old_range_start: old_start,
                old_range_end: old_end,
                new_left: req.new_local_partition,
                new_right: req.shipped_partition,
            },
        )?;
        fsm.stage_counters(cfs, batch, &counters)?;
    }

    batch.delete(cfs.state_cf, &encode_ino_key(b"W/", req.dir_ino));
    fsm.stage_dir_meta(cfs, batch, req.dir_ino, &dm)?;
    zulufs_common::encode_compact(&dm)
}

/// Clears an expired narrow-range split freeze if coordinator crashed mid-split.
pub(crate) async fn apply_expire_split_freeze<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    dir_ino: InodeId,
    ts_ms: u64,
) -> Result<Vec<u8>> {
    if let Some(mut dm) = fsm.load_dir_meta(kv, cfs, dir_ino).await?
        && dm.freeze_lease_expires_ms > 0
        && ts_ms >= dm.freeze_lease_expires_ms
    {
        dm.frozen_subrange = None;
        dm.deleting = false;
        dm.freeze_lease_expires_ms = 0;
        fsm.stage_dir_meta(cfs, batch, dir_ino, &dm)?;
        batch.delete(cfs.state_cf, &encode_ino_key(b"W/", dir_ino));
    }
    Ok(Vec::new())
}

/// Short-lease `FreezeEmptyPartition` fencing for split-directory `rmdir` (`ADR-0013`).
pub(crate) async fn apply_freeze_empty_partition<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: FreezeEmptyPartitionReq,
    ts_ms: u64,
) -> Result<Vec<u8>> {
    let mut dm = fsm
        .load_dir_meta(kv, cfs, req.dir_ino)
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(format!("dir {:?} not found", req.dir_ino)))?;
    if dm.local_dentry_count > 0 {
        return Err(ZulufsError::DirectoryNotEmpty(format!(
            "dir {:?} partition has {} entries",
            req.dir_ino, dm.local_dentry_count
        )));
    }
    if dm.frozen_subrange.is_some() && ts_ms < dm.freeze_lease_expires_ms {
        return Err(ZulufsError::Busy(
            "directory is undergoing dynamic split".into(),
        ));
    }
    let lease_ms = req.lease_ms.clamp(1_000, 10_000);
    let frozen_until_ms = ts_ms.saturating_add(lease_ms);
    dm.deleting = true;
    dm.freeze_lease_expires_ms = frozen_until_ms;
    fsm.stage_dir_meta(cfs, batch, req.dir_ino, &dm)?;
    let resp = FreezeEmptyPartitionResp { frozen_until_ms };
    zulufs_common::encode_compact(&resp)
}

/// Releases an empty-partition freeze on split-directory `rmdir` rollback.
pub(crate) async fn apply_unfreeze_partition<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: UnfreezePartitionReq,
) -> Result<Vec<u8>> {
    if let Some(mut dm) = fsm.load_dir_meta(kv, cfs, req.dir_ino).await? {
        dm.deleting = false;
        dm.freeze_lease_expires_ms = 0;
        fsm.stage_dir_meta(cfs, batch, req.dir_ino, &dm)?;
    }
    Ok(Vec::new())
}

/// Unlinks a verified-empty split directory from its parent and enqueues `DropEmptyPartition`
/// outbox items for all remote partition shards (`R1 P1-2`, `R1 P1-3`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn apply_rmdir_split_dir<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    parent: InodeId,
    name: &str,
    target_dir_ino: InodeId,
    partition_shards: Vec<HomeShardId>,
    expected_partition_epoch: u64,
    checked: Option<(u32, Option<(InodeId, u32)>)>,
    ts_ms: u64,
    now_ns: i64,
) -> Result<Vec<u8>> {
    validate_name(name)?;
    let h16 = dir_name_hash16(name.as_bytes());
    let mut parent_dm = fsm
        .load_dir_meta(kv, cfs, parent)
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(format!("{parent:?}")))?;
    validate_partition_writable(fsm.config().home_shard, &parent_dm, h16, ts_ms)?;
    let entry = kv
        .get_dentry(cfs.dir_cf, parent, h16, name.as_bytes())
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(name.to_owned()))?;
    if let Some((uid, remote_target_uid)) = checked {
        fsm.check_fsm_sticky_checked(kv, cfs, uid, parent, entry.inode_id, remote_target_uid)
            .await?;
        if entry.inode_id != target_dir_ino {
            return Err(ZulufsError::LockConflict(format!(
                "{DENTRY_GUARD_MISMATCH_PREFIX} split rmdir '{name}' target changed ({:?} != {:?})",
                entry.inode_id, target_dir_ino
            )));
        }
    }
    if entry.inode_id != target_dir_ino || entry.file_type != FileType::Directory {
        return Err(ZulufsError::StaleHandle(
            "split rmdir target changed concurrently".into(),
        ));
    }
    // Verify `target_dir_ino`'s partition epoch has not advanced concurrently (`R2 P1-5`).
    let self_shard = fsm.config().home_shard;
    if target_dir_ino.home_shard() == self_shard
        && let Some(tdm) = fsm.load_dir_meta(kv, cfs, target_dir_ino).await?
        && tdm.max_partition_epoch() != expected_partition_epoch
    {
        return Err(ZulufsError::StaleDirPartitionEpoch {
            expected: tdm.max_partition_epoch(),
            actual: expected_partition_epoch,
        });
    }

    let qroot = fsm
        .load_inode(kv, cfs, target_dir_ino)
        .await?
        .and_then(|a| a.quota_root_ino)
        .or(parent_dm.quota_root_ino);
    parent_dm.local_dentry_count = parent_dm.local_dentry_count.saturating_sub(1);
    fsm.stage_dir_meta(cfs, batch, parent, &parent_dm)?;
    if let Some(mut parent_attr) = fsm.load_inode(kv, cfs, parent).await? {
        parent_attr.nlink = parent_attr.nlink.saturating_sub(1);
        parent_attr.mtime_ns = now_ns;
        parent_attr.ctime_ns = now_ns;
        fsm.stage_inode(cfs, batch, &parent_attr)?;
    }
    fsm.stage_delete_dentry(cfs, batch, parent, name);

    let mut counters = fsm.load_counters(kv, cfs).await?;
    check_and_charge_quota(fsm, kv, cfs, batch, &mut counters, qroot, 0, -1).await?;
    for shard in partition_shards {
        if shard == self_shard {
            batch.delete(cfs.state_cf, &encode_ino_key(b"I/", target_dir_ino));
            batch.delete(cfs.state_cf, &encode_ino_key(b"D/", target_dir_ino));
            batch.delete(cfs.state_cf, &encode_ino_key(b"O/", target_dir_ino));
            batch.delete(cfs.state_cf, &encode_ino_key(b"L/", target_dir_ino));
            batch.delete(
                cfs.state_cf,
                &encode_ino_key(PREFIX_DIR_OWNER_MODE, target_dir_ino),
            );
        } else {
            stage_outbox_item(
                self_shard,
                cfs,
                batch,
                &mut counters,
                shard,
                CrossShardOutboxOp::DropEmptyPartition {
                    dir_ino: target_dir_ino,
                },
            )?;
        }
    }
    if target_dir_ino.home_shard() != self_shard {
        stage_outbox_item(
            self_shard,
            cfs,
            batch,
            &mut counters,
            target_dir_ino.home_shard(),
            CrossShardOutboxOp::DropEmptyPartition {
                dir_ino: target_dir_ino,
            },
        )?;
    }
    fsm.stage_counters(cfs, batch, &counters)?;
    Ok(Vec::new())
}

/// Applies one idempotent step of a cross-shard rename or hard-link on a partition shard
/// (`R1 P0-4`, `R1 P0-5`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn apply_cross_shard_rename_commit<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: CrossShardRenameCommitReq,
    remote_target_uid: Option<(InodeId, u32)>,
    ts_ms: u64,
    now_ns: i64,
) -> Result<Vec<u8>> {
    match req.action {
        CrossShardRenameAction::InstallDst {
            intent_id,
            dst_parent,
            dst_name,
            entry,
        } => {
            apply_install_dst(
                fsm, kv, cfs, batch, intent_id, dst_parent, dst_name, entry, None, ts_ms, now_ns,
            )
            .await
        }
        CrossShardRenameAction::InstallDstChecked {
            intent_id,
            dst_parent,
            dst_name,
            entry,
            caller_uid,
            expected_dst,
        } => {
            apply_install_dst(
                fsm,
                kv,
                cfs,
                batch,
                intent_id,
                dst_parent,
                dst_name,
                entry,
                Some((caller_uid, expected_dst, remote_target_uid)),
                ts_ms,
                now_ns,
            )
            .await
        }
        CrossShardRenameAction::RemoveSrc {
            intent_id,
            src_parent,
            src_name,
            expected_inode,
        } => {
            apply_remove_src(
                fsm,
                kv,
                cfs,
                batch,
                intent_id,
                src_parent,
                src_name,
                expected_inode,
                None,
                now_ns,
            )
            .await
        }
        CrossShardRenameAction::RemoveSrcChecked {
            intent_id,
            src_parent,
            src_name,
            expected_inode,
            caller_uid,
        } => {
            apply_remove_src(
                fsm,
                kv,
                cfs,
                batch,
                intent_id,
                src_parent,
                src_name,
                expected_inode,
                Some((caller_uid, remote_target_uid)),
                now_ns,
            )
            .await
        }
        CrossShardRenameAction::AuthorizeSrcChecked {
            intent_id,
            src_parent,
            src_name,
            expected_inode,
            caller_uid,
        } => {
            apply_authorize_src_checked(
                fsm,
                kv,
                cfs,
                batch,
                intent_id,
                src_parent,
                src_name,
                expected_inode,
                caller_uid,
                remote_target_uid,
                ts_ms,
            )
            .await
        }
        CrossShardRenameAction::InsertLink {
            dst_parent,
            dst_name,
            entry,
        } => {
            validate_name(&dst_name)?;
            let mut dst_dm = fsm
                .load_dir_meta(kv, cfs, dst_parent)
                .await?
                .ok_or_else(|| {
                    ZulufsError::EntryNotFound(format!("dst parent {:?} not found", dst_parent))
                })?;
            let h16 = dir_name_hash16(dst_name.as_bytes());
            validate_partition_writable(fsm.config().home_shard, &dst_dm, h16, ts_ms)?;
            if kv
                .get_dentry(cfs.dir_cf, dst_parent, h16, dst_name.as_bytes())
                .await?
                .is_some()
            {
                return Err(ZulufsError::AlreadyExists(dst_name));
            }
            dst_dm.local_dentry_count = dst_dm.local_dentry_count.saturating_add(1);
            let new_entry = zulufs_common::DirEntry {
                inode_id: entry.inode_id,
                file_type: entry.file_type,
                name: bytes::Bytes::from(dst_name.clone()),
            };
            fsm.stage_dentry(cfs, batch, dst_parent, &dst_name, &new_entry);
            fsm.stage_dir_meta(cfs, batch, dst_parent, &dst_dm)?;
            if let Some(mut pattr) = fsm.load_inode(kv, cfs, dst_parent).await? {
                pattr.mtime_ns = now_ns;
                pattr.ctime_ns = now_ns;
                fsm.stage_inode(cfs, batch, &pattr)?;
            }
            let resp = CrossShardRenameCommitResp { overwritten: None };
            zulufs_common::encode_compact(&resp)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn apply_authorize_src_checked<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    intent_id: u64,
    src_parent: InodeId,
    src_name: String,
    expected_inode: InodeId,
    caller_uid: u32,
    remote_target_uid: Option<(InodeId, u32)>,
    ts_ms: u64,
) -> Result<Vec<u8>> {
    validate_name(&src_name)?;
    let auth_key = rename_src_auth_key(intent_id);
    if let Some(raw) = kv.get(cfs.state_cf, &auth_key).await? {
        let rec: RenameSrcAuthRecord = zulufs_common::decode_compact(&raw)?;
        if rec.intent_id == intent_id
            && rec.src_parent == src_parent
            && rec.src_name == src_name
            && rec.expected_inode == expected_inode
            && rec.caller_uid == caller_uid
        {
            let resp = CrossShardRenameCommitResp { overwritten: None };
            return zulufs_common::encode_compact(&resp);
        }
        return Err(ZulufsError::InvalidArgument(
            "conflicting AuthorizeSrcChecked intent_id".into(),
        ));
    }
    if kv
        .get(cfs.state_cf, &rename_dedup_key(true, intent_id))
        .await?
        .is_some()
    {
        let resp = CrossShardRenameCommitResp { overwritten: None };
        return zulufs_common::encode_compact(&resp);
    }
    let src_dm = fsm
        .load_dir_meta(kv, cfs, src_parent)
        .await?
        .ok_or_else(|| {
            ZulufsError::EntryNotFound(format!("src parent {:?} not found", src_parent))
        })?;
    let h16 = dir_name_hash16(src_name.as_bytes());
    validate_partition_writable(fsm.config().home_shard, &src_dm, h16, ts_ms)?;
    let cur = kv
        .get_dentry(cfs.dir_cf, src_parent, h16, src_name.as_bytes())
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(src_name.clone()))?;
    fsm.check_fsm_sticky_checked(
        kv,
        cfs,
        caller_uid,
        src_parent,
        cur.inode_id,
        remote_target_uid,
    )
    .await?;
    if cur.inode_id != expected_inode {
        return Err(ZulufsError::LockConflict(format!(
            "{DENTRY_GUARD_MISMATCH_PREFIX} cross-shard rename src '{src_name}' inode changed ({:?} != {:?})",
            cur.inode_id, expected_inode
        )));
    }
    let rec = RenameSrcAuthRecord {
        intent_id,
        src_parent,
        src_name,
        expected_inode,
        caller_uid,
        expires_at_ms: ts_ms.saturating_add(600_000),
    };
    let raw = zulufs_common::encode_compact(&rec)?;
    batch.put(cfs.state_cf, &auth_key, &raw);
    let resp = CrossShardRenameCommitResp { overwritten: None };
    zulufs_common::encode_compact(&resp)
}

#[allow(clippy::too_many_arguments)]
async fn apply_remove_src<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    intent_id: u64,
    src_parent: InodeId,
    src_name: String,
    expected_inode: InodeId,
    guard: Option<(u32, Option<(InodeId, u32)>)>,
    now_ns: i64,
) -> Result<Vec<u8>> {
    validate_name(&src_name)?;
    if kv
        .get(cfs.state_cf, &rename_dedup_key(true, intent_id))
        .await?
        .is_some()
    {
        let resp = CrossShardRenameCommitResp { overwritten: None };
        return zulufs_common::encode_compact(&resp);
    }
    let auth_key = rename_src_auth_key(intent_id);
    let pre_authorized = match (guard, kv.get(cfs.state_cf, &auth_key).await?) {
        (Some((caller_uid, _)), Some(raw)) => {
            zulufs_common::decode_compact::<RenameSrcAuthRecord>(&raw).is_ok_and(|rec| {
                rec.intent_id == intent_id
                    && rec.src_parent == src_parent
                    && rec.src_name == src_name
                    && rec.expected_inode == expected_inode
                    && rec.caller_uid == caller_uid
            })
        }
        _ => false,
    };
    let h16 = dir_name_hash16(src_name.as_bytes());
    if let Some(cur) = kv
        .get_dentry(cfs.dir_cf, src_parent, h16, src_name.as_bytes())
        .await?
        && cur.inode_id == expected_inode
    {
        if let Some((caller_uid, remote_target_uid)) = guard
            && !pre_authorized
        {
            fsm.check_fsm_sticky_checked(
                kv,
                cfs,
                caller_uid,
                src_parent,
                cur.inode_id,
                remote_target_uid,
            )
            .await?;
        }
        fsm.stage_delete_dentry(cfs, batch, src_parent, &src_name);
        if let Some(mut sdm) = fsm.load_dir_meta(kv, cfs, src_parent).await? {
            sdm.local_dentry_count = sdm.local_dentry_count.saturating_sub(1);
            fsm.stage_dir_meta(cfs, batch, src_parent, &sdm)?;
        }
        if let Some(mut sattr) = fsm.load_inode(kv, cfs, src_parent).await? {
            sattr.mtime_ns = now_ns;
            sattr.ctime_ns = now_ns;
            fsm.stage_inode(cfs, batch, &sattr)?;
        }
    }
    batch.delete(cfs.state_cf, &auth_key);
    mark_rename_dedup_done(cfs, batch, true, intent_id);
    let resp = CrossShardRenameCommitResp { overwritten: None };
    zulufs_common::encode_compact(&resp)
}

type InstallDstGuard = (u32, ExpectedDentry, Option<(InodeId, u32)>);

#[allow(clippy::too_many_arguments)]
async fn apply_install_dst<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    intent_id: u64,
    dst_parent: InodeId,
    dst_name: String,
    entry: zulufs_common::DirEntry,
    guard: Option<InstallDstGuard>,
    ts_ms: u64,
    now_ns: i64,
) -> Result<Vec<u8>> {
    validate_name(&dst_name)?;
    if kv
        .get(cfs.state_cf, &rename_dedup_key(false, intent_id))
        .await?
        .is_some()
    {
        let resp = CrossShardRenameCommitResp { overwritten: None };
        return zulufs_common::encode_compact(&resp);
    }
    let mut dst_dm = fsm
        .load_dir_meta(kv, cfs, dst_parent)
        .await?
        .ok_or_else(|| {
            ZulufsError::EntryNotFound(format!("dst parent {:?} not found", dst_parent))
        })?;
    let h16 = dir_name_hash16(dst_name.as_bytes());
    validate_partition_writable(fsm.config().home_shard, &dst_dm, h16, ts_ms)?;

    let existing = kv
        .get_dentry(cfs.dir_cf, dst_parent, h16, dst_name.as_bytes())
        .await?;
    if let Some((caller_uid, expected_dst, remote_target_uid)) = guard {
        match (&existing, expected_dst) {
            (Some(ov), expected) => {
                fsm.check_fsm_sticky_checked(
                    kv,
                    cfs,
                    caller_uid,
                    dst_parent,
                    ov.inode_id,
                    remote_target_uid,
                )
                .await?;
                if expected != ExpectedDentry::Inode(ov.inode_id) {
                    return Err(ZulufsError::LockConflict(format!(
                        "{DENTRY_GUARD_MISMATCH_PREFIX} cross-shard rename dst '{dst_name}' changed (actual={:?}, expected={expected:?})",
                        ov.inode_id
                    )));
                }
            }
            (None, ExpectedDentry::Absent) => {}
            (None, ExpectedDentry::Inode(exp)) => {
                return Err(ZulufsError::LockConflict(format!(
                    "{DENTRY_GUARD_MISMATCH_PREFIX} cross-shard rename dst '{dst_name}' disappeared (expected={exp:?})"
                )));
            }
        }
    }
    let overwritten = if let Some(ov) = existing {
        if ov.inode_id == entry.inode_id {
            mark_rename_dedup_done(cfs, batch, false, intent_id);
            let resp = CrossShardRenameCommitResp { overwritten: None };
            return zulufs_common::encode_compact(&resp);
        }
        match (entry.file_type, ov.file_type) {
            (FileType::Directory, FileType::Directory) => {}
            (FileType::Directory, _) => return Err(ZulufsError::NotADirectory(dst_name)),
            (_, FileType::Directory) => return Err(ZulufsError::IsADirectory(dst_name)),
            _ => {}
        }
        let self_shard = fsm.config().home_shard;
        if ov.file_type == FileType::Directory {
            if ov.inode_id.home_shard() == self_shard {
                let ov_dm = fsm.load_dir_meta(kv, cfs, ov.inode_id).await?;
                if ov_dm
                    .as_ref()
                    .is_some_and(|d| d.local_dentry_count > 0 || d.partitions.len() > 1)
                {
                    return Err(ZulufsError::DirectoryNotEmpty(dst_name));
                }
                let qroot = fsm
                    .load_inode(kv, cfs, ov.inode_id)
                    .await?
                    .and_then(|a| a.quota_root_ino)
                    .or(dst_dm.quota_root_ino);
                batch.delete(cfs.state_cf, &encode_ino_key(b"I/", ov.inode_id));
                batch.delete(cfs.state_cf, &encode_ino_key(b"D/", ov.inode_id));
                batch.delete(cfs.state_cf, &encode_ino_key(b"O/", ov.inode_id));
                batch.delete(cfs.state_cf, &encode_ino_key(b"L/", ov.inode_id));
                batch.delete(
                    cfs.state_cf,
                    &encode_ino_key(PREFIX_DIR_OWNER_MODE, ov.inode_id),
                );
                let mut counters = fsm.load_counters(kv, cfs).await?;
                check_and_charge_quota(fsm, kv, cfs, batch, &mut counters, qroot, 0, -1).await?;
                fsm.stage_counters(cfs, batch, &counters)?;
            } else {
                batch.delete(
                    cfs.state_cf,
                    &encode_ino_key(PREFIX_DIR_OWNER_MODE, ov.inode_id),
                );
                let mut counters = fsm.load_counters(kv, cfs).await?;
                stage_outbox_item(
                    self_shard,
                    cfs,
                    batch,
                    &mut counters,
                    ov.inode_id.home_shard(),
                    CrossShardOutboxOp::DropEmptyPartition {
                        dir_ino: ov.inode_id,
                    },
                )?;
                // Debit overwritten remote directory inode from destination DirQuota (`R2 P1-10`).
                check_and_charge_quota(
                    fsm,
                    kv,
                    cfs,
                    batch,
                    &mut counters,
                    dst_dm.quota_root_ino,
                    0,
                    -1,
                )
                .await?;
                fsm.stage_counters(cfs, batch, &counters)?;
            }
        } else if ov.inode_id.home_shard() != self_shard {
            let mut counters = fsm.load_counters(kv, cfs).await?;
            stage_outbox_item(
                self_shard,
                cfs,
                batch,
                &mut counters,
                ov.inode_id.home_shard(),
                CrossShardOutboxOp::DecrementNlink {
                    inode_id: ov.inode_id,
                    quota_root_ino: dst_dm.quota_root_ino,
                },
            )?;
            fsm.stage_counters(cfs, batch, &counters)?;
        } else if let Some(mut ov_attr) = fsm.load_inode(kv, cfs, ov.inode_id).await? {
            ov_attr.nlink = ov_attr.nlink.saturating_sub(1);
            ov_attr.ctime_ns = now_ns;
            if ov_attr.nlink == 0 {
                let qroot = ov_attr.quota_root_ino.take().or(dst_dm.quota_root_ino);
                fsm.stage_inode(cfs, batch, &ov_attr)?;
                retire_unlinked_inode(fsm, kv, cfs, batch, &ov_attr).await?;
                let mut counters = fsm.load_counters(kv, cfs).await?;
                check_and_charge_quota(
                    fsm,
                    kv,
                    cfs,
                    batch,
                    &mut counters,
                    qroot,
                    retired_quota_bytes(&ov_attr),
                    -1,
                )
                .await?;
                fsm.stage_counters(cfs, batch, &counters)?;
            } else {
                fsm.stage_inode(cfs, batch, &ov_attr)?;
            }
        }
        Some(ov)
    } else {
        dst_dm.local_dentry_count = dst_dm.local_dentry_count.saturating_add(1);
        None
    };

    let new_entry = zulufs_common::DirEntry {
        inode_id: entry.inode_id,
        file_type: entry.file_type,
        name: bytes::Bytes::from(dst_name.clone()),
    };
    fsm.stage_dentry(cfs, batch, dst_parent, &dst_name, &new_entry);
    fsm.stage_dir_meta(cfs, batch, dst_parent, &dst_dm)?;
    if let Some(mut pattr) = fsm.load_inode(kv, cfs, dst_parent).await? {
        pattr.mtime_ns = now_ns;
        pattr.ctime_ns = now_ns;
        fsm.stage_inode(cfs, batch, &pattr)?;
    }
    mark_rename_dedup_done(cfs, batch, false, intent_id);

    let resp = CrossShardRenameCommitResp { overwritten };
    zulufs_common::encode_compact(&resp)
}
