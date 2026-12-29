//! Crash-safe `xxh3` dynamic directory sharding, narrow-range Freeze-Ship-Switch half-split,
//! remote partition validation, split-directory `rmdir` fencing, and cross-shard rename commits
//! (`ADR-0008`, `ADR-0013`).

use zulufs_common::{
    CommitPartitionSplitReq, CrossShardOutboxOp, CrossShardRenameAction, CrossShardRenameCommitReq,
    CrossShardRenameCommitResp, DirMeta, DirectoryPartitionRange, FileType,
    FreezeEmptyPartitionReq, FreezeEmptyPartitionResp, FreezeSubrangeReq, HomeShardId, InodeId,
    InstallPartitionEntriesReq, PreShardDirReq, Result, UnfreezePartitionReq, ZulufsError,
    dir_name_hash16,
};
use zulufs_kv::{DirIndexStore, KvEngine, KvWriteBatch};

use crate::namespace::fsm::{NamespaceFsm, validate_name};
use crate::namespace::fsm_leases::retire_unlinked_inode;
use crate::namespace::m5_enterprise::{
    QuotaBatchCache, check_and_charge_quota, link_dedup_key, load_aborted_split_epochs,
    load_dir_quota, load_quota_ledger, mark_rename_dedup_done, rename_dedup_key,
    retire_deleted_directory, retired_quota_bytes, stage_aborted_split_epochs, stage_outbox_item,
    stage_quota_ledger,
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
    if let Some((i_start, i_end)) = dm.installing_subrange
        && ts_ms < dm.installing_expires_ms
        && hash16 >= i_start
        && hash16 <= i_end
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
    let self_shard = fsm.config().home_shard;
    if req.dest_shard == self_shard {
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
    if dm.frozen_subrange.is_some() && ts_ms < dm.freeze_lease_expires_ms {
        return Err(ZulufsError::Busy(
            "directory already has an active split freeze".into(),
        ));
    }
    if dm.installing_subrange.is_some() && ts_ms < dm.installing_expires_ms {
        return Err(ZulufsError::Busy(
            "directory has an active partition installation in progress".into(),
        ));
    }
    let intent_key = encode_ino_key(b"W/", req.dir_ino);
    let mut expired_prev_intent: Option<SplitIntentRecord> = None;
    if let Some(raw_existing) = kv.get(cfs.state_cf, &intent_key).await?
        && let Ok(existing) = zulufs_common::decode_compact::<SplitIntentRecord>(&raw_existing)
    {
        if ts_ms < existing.expires_at_ms {
            return Err(ZulufsError::Busy(
                "directory already has an active split intent".into(),
            ));
        }
        expired_prev_intent = Some(existing);
    }

    let owns_subrange = dm.partitions.iter().any(|p| {
        p.owner_shard == self_shard
            && p.start_hash <= req.freeze_start
            && p.end_hash >= req.freeze_end
    });
    if !owns_subrange {
        return Err(ZulufsError::StaleDirPartitionEpoch {
            expected: dm.max_partition_epoch().saturating_add(1),
            actual: dm.max_partition_epoch(),
        });
    }

    // If an expired `b"W/{dir_ino}"` had not yet been swept by `ExpireSplitFreeze`, stage its
    // `AbortPartitionSplit` in the SAME `KvWriteBatch` before overwriting `b"W/{dir_ino}"`!
    let mut prev_shipped_epoch = 0u64;
    if let Some(prev) = expired_prev_intent {
        let abort_epoch = if prev.shipped_epoch > 0 {
            prev.shipped_epoch
        } else {
            dm.max_partition_epoch().saturating_add(1)
        };
        prev_shipped_epoch = abort_epoch;
        let mut counters = fsm.load_counters(kv, cfs).await?;
        stage_outbox_item(
            self_shard,
            cfs,
            batch,
            &mut counters,
            prev.dest_shard,
            CrossShardOutboxOp::AbortPartitionSplit {
                dir_ino: req.dir_ino,
                start_hash: prev.freeze_start,
                end_hash: prev.freeze_end,
                shipped_epoch: abort_epoch,
                restore_owner_shard: self_shard,
            },
        )?;
        fsm.stage_counters(cfs, batch, &counters)?;
    }

    let lease_ms = req.lease_ms.clamp(500, 30_000);
    let expires_at_ms = ts_ms.saturating_add(lease_ms);
    dm.frozen_subrange = Some((req.freeze_start, req.freeze_end));
    dm.freeze_lease_expires_ms = expires_at_ms;
    // Bump epoch on the frozen local partition strictly above `dm.max_partition_epoch()` AND any
    // previously issued `prev_shipped_epoch` so retries never collide with an earlier aborted
    // `InstallPartitionEntries` epoch (`R2 P1-11`).
    let base_max_epoch = dm.max_partition_epoch().max(prev_shipped_epoch);
    for p in &mut dm.partitions {
        if p.owner_shard == self_shard
            && p.start_hash <= req.freeze_start
            && p.end_hash >= req.freeze_end
        {
            p.partition_epoch = base_max_epoch.saturating_add(1);
        }
    }

    let shipped_epoch = dm.max_partition_epoch().saturating_add(1);
    let intent = SplitIntentRecord {
        dir_ino: req.dir_ino,
        freeze_start: req.freeze_start,
        freeze_end: req.freeze_end,
        dest_shard: req.dest_shard,
        expires_at_ms,
        shipped_epoch,
    };
    let intent_raw = zulufs_common::encode_compact(&intent)?;
    batch.put(cfs.state_cf, &intent_key, &intent_raw);
    fsm.stage_dir_meta(cfs, batch, req.dir_ino, &dm)?;
    zulufs_common::encode_compact(&dm)
}

fn activate_installed_partition(dm: &mut DirMeta, partition: DirectoryPartitionRange) {
    let (ns, ne) = (partition.start_hash, partition.end_hash);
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
    rebuilt.push(partition);
    rebuilt.sort_by_key(|p| p.start_hash);
    dm.partitions = rebuilt;
    dm.staging_partition = None;
}

/// Step 2 of Freeze-Ship-Switch: idempotently installs shipped `DirEntry` rows + local `DirMeta`
/// onto `dest_shard`.
pub(crate) async fn apply_install_partition_entries<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: InstallPartitionEntriesReq,
    ts_ms: u64,
) -> Result<Vec<u8>> {
    let mut aborted_ranges = load_aborted_split_epochs(kv, cfs, req.dir_ino).await?;
    if let Some(max_aborted_ep) = aborted_ranges
        .iter()
        .filter(|&&(ab_s, ab_e, ab_ep)| {
            ab_s <= req.partition.end_hash
                && ab_e >= req.partition.start_hash
                && req.partition.partition_epoch <= ab_ep
        })
        .map(|&(_, _, ab_ep)| ab_ep)
        .max()
    {
        return Err(ZulufsError::StaleDirPartitionEpoch {
            expected: max_aborted_ep.saturating_add(1),
            actual: req.partition.partition_epoch,
        });
    }

    let self_shard = fsm.config().home_shard;
    let is_dir_home = self_shard == req.dir_ino.home_shard();
    let pending_qroot_key = encode_ino_key3(b"DQ/", req.dir_ino);
    let pending_qroot = match kv.get(cfs.state_cf, &pending_qroot_key).await? {
        Some(raw) => {
            batch.delete(cfs.state_cf, &pending_qroot_key);
            zulufs_common::decode_compact::<Option<InodeId>>(&raw)
                .ok()
                .flatten()
        }
        None => None,
    };
    let effective_qroot = pending_qroot.or(req.quota_root_ino);
    let mut dm = fsm
        .load_dir_meta(kv, cfs, req.dir_ino)
        .await?
        .unwrap_or_else(|| DirMeta {
            parent_ino: req.parent_ino,
            local_dentry_count: 0,
            partitions: Vec::new(),
            quota_root_ino: effective_qroot,
            frozen_subrange: None,
            deleting: false,
            freeze_lease_expires_ms: 0,
            installing_subrange: None,
            installing_expires_ms: 0,
            staging_partition: None,
        });

    if req.append_batch {
        // Streamed continuation page for an in-progress Freeze-Ship-Switch transfer:
        // NEVER return `Ok` unless `staging_partition` (or an already-finalized retry of `final_batch`)
        // matches `req.partition`!
        let matches_staging = dm.staging_partition == Some(req.partition);
        let matches_active = dm.partitions.contains(&req.partition);
        if !matches_staging && !matches_active {
            return Err(ZulufsError::StaleDirPartitionEpoch {
                expected: req.partition.partition_epoch,
                actual: dm.max_partition_epoch(),
            });
        }
        // Once `final_batch` has already activated `req.partition` into `dm.partitions`
        // (`!matches_staging && matches_active`), treat any duplicate retry or delayed page from a
        // stepped-down leader as a pure read-only idempotent no-op so live dentries,
        // `local_dentry_count`, and `installing_subrange` can NEVER be clobbered or resurrected!
        if !matches_staging && matches_active {
            if effective_qroot.is_some() && dm.quota_root_ino != effective_qroot {
                dm.quota_root_ino = effective_qroot;
                fsm.stage_dir_meta(cfs, batch, req.dir_ino, &dm)?;
            }
            return zulufs_common::encode_compact(&dm);
        }
        let mut newly_added = 0u64;
        for entry in &req.entries {
            let name = std::str::from_utf8(&entry.name)
                .map_err(|e| ZulufsError::InvalidArgument(format!("bad UTF-8 dentry: {e}")))?;
            let h16 = dir_name_hash16(name.as_bytes());
            if kv
                .get_dentry(cfs.dir_cf, req.dir_ino, h16, name.as_bytes())
                .await?
                .is_none()
            {
                newly_added = newly_added.saturating_add(1);
            }
            fsm.stage_dentry(cfs, batch, req.dir_ino, name, entry);
        }
        if effective_qroot.is_some() {
            dm.quota_root_ino = effective_qroot;
        }
        dm.local_dentry_count = dm.local_dentry_count.saturating_add(newly_added);
        if req.final_batch {
            activate_installed_partition(&mut dm, req.partition);
            if !aborted_ranges.is_empty() {
                let prev_len = aborted_ranges.len();
                aborted_ranges.retain(|&(ab_s, ab_e, ab_ep)| {
                    !(ab_s >= req.partition.start_hash
                        && ab_e <= req.partition.end_hash
                        && ab_ep < req.partition.partition_epoch)
                });
                if aborted_ranges.len() != prev_len {
                    stage_aborted_split_epochs(cfs, batch, req.dir_ino, &aborted_ranges)?;
                }
            }
            if is_dir_home {
                // Keep `[start_hash..=end_hash]` fenced on `dir_ino.home_shard()` until
                // `source_shard` commits `CommitPartitionSplit` and delivers `UpdateDirPartitionTable`.
                dm.installing_subrange = Some((req.partition.start_hash, req.partition.end_hash));
                dm.installing_expires_ms = ts_ms.saturating_add(30_000);
            } else if dm.installing_subrange
                == Some((req.partition.start_hash, req.partition.end_hash))
            {
                dm.installing_subrange = None;
                dm.installing_expires_ms = 0;
            }
        } else {
            dm.installing_subrange = Some((req.partition.start_hash, req.partition.end_hash));
            dm.installing_expires_ms = ts_ms.saturating_add(30_000);
        }
        fsm.stage_dir_meta(cfs, batch, req.dir_ino, &dm)?;
        return zulufs_common::encode_compact(&dm);
    }

    // Reject/no-op any idempotent retry OR stale replay where any overlapping partition already
    // exists at `>= req.partition.partition_epoch` (or Page 1 was already staged) so live dentries
    // or quota_root_ino are never resurrected or clobbered (`R4 P1-1`).
    let stale_or_installed = dm.staging_partition == Some(req.partition)
        || dm.partitions.iter().any(|p| {
            p.start_hash <= req.partition.end_hash
                && p.end_hash >= req.partition.start_hash
                && (p.partition_epoch >= req.partition.partition_epoch
                    || p.owner_shard == self_shard)
        });
    if stale_or_installed {
        if effective_qroot.is_some() && dm.quota_root_ino != effective_qroot {
            dm.quota_root_ino = effective_qroot;
            fsm.stage_dir_meta(cfs, batch, req.dir_ino, &dm)?;
        }
        return zulufs_common::encode_compact(&dm);
    }

    // Prune any overlapping stale dentries left over from an aborted earlier split (`R2 P1-11`).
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
    if effective_qroot.is_some() {
        dm.quota_root_ino = effective_qroot;
    }
    if req.final_batch {
        activate_installed_partition(&mut dm, req.partition);
        if !aborted_ranges.is_empty() {
            let prev_len = aborted_ranges.len();
            aborted_ranges.retain(|&(ab_s, ab_e, ab_ep)| {
                !(ab_s >= req.partition.start_hash
                    && ab_e <= req.partition.end_hash
                    && ab_ep < req.partition.partition_epoch)
            });
            if aborted_ranges.len() != prev_len {
                stage_aborted_split_epochs(cfs, batch, req.dir_ino, &aborted_ranges)?;
            }
        }
        if is_dir_home {
            dm.installing_subrange = Some((req.partition.start_hash, req.partition.end_hash));
            dm.installing_expires_ms = ts_ms.saturating_add(30_000);
        } else {
            dm.installing_subrange = None;
            dm.installing_expires_ms = 0;
        }
    } else {
        dm.staging_partition = Some(req.partition);
        dm.installing_subrange = Some((req.partition.start_hash, req.partition.end_hash));
        dm.installing_expires_ms = ts_ms.saturating_add(30_000);
    }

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
    let self_shard = fsm.config().home_shard;
    let mut dm = fsm
        .load_dir_meta(kv, cfs, req.dir_ino)
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(format!("dir {:?} not found", req.dir_ino)))?;

    let intent_key = encode_ino_key(b"W/", req.dir_ino);
    let Some(raw_intent) = kv.get(cfs.state_cf, &intent_key).await? else {
        return Err(ZulufsError::Busy(format!(
            "missing split intent for dir {:?} before commit",
            req.dir_ino
        )));
    };
    let intent: SplitIntentRecord = zulufs_common::decode_compact(&raw_intent)?;

    let expected_freeze = (
        req.shipped_partition.start_hash,
        req.shipped_partition.end_hash,
    );
    let geometry_valid = req.new_local_partition.owner_shard == self_shard
        && req.new_local_partition.start_hash <= req.new_local_partition.end_hash
        && req.shipped_partition.start_hash <= req.shipped_partition.end_hash
        && req.new_local_partition.end_hash.checked_add(1)
            == Some(req.shipped_partition.start_hash);
    let intent_matches = intent.dir_ino == req.dir_ino
        && ts_ms < intent.expires_at_ms
        && (intent.freeze_start, intent.freeze_end) == expected_freeze
        && intent.dest_shard == req.shipped_partition.owner_shard
        && intent.shipped_epoch > 0
        && req.shipped_partition.partition_epoch == intent.shipped_epoch
        && req.new_local_partition.partition_epoch == intent.shipped_epoch;
    if !geometry_valid
        || !intent_matches
        || dm.frozen_subrange != Some(expected_freeze)
        || ts_ms >= dm.freeze_lease_expires_ms
    {
        return Err(ZulufsError::Busy(format!(
            "split freeze lease expired or mismatched for dir {:?} before commit",
            req.dir_ino
        )));
    }

    let old_start = req.new_local_partition.start_hash;
    let old_end = req.shipped_partition.end_hash;
    let has_old_partition = dm
        .partitions
        .iter()
        .any(|p| p.owner_shard == self_shard && p.start_hash == old_start && p.end_hash == old_end);
    if !has_old_partition {
        return Err(ZulufsError::StaleDirPartitionEpoch {
            expected: dm.max_partition_epoch().saturating_add(1),
            actual: req.shipped_partition.partition_epoch,
        });
    }

    // Delete migrated local dentries atomically in the SAME KvWriteBatch.
    let mut removed = 0u64;
    if req.delete_by_shipped_range {
        let mut cursor = 0u64;
        loop {
            let page = kv
                .list_dir(
                    cfs.dir_cf,
                    req.dir_ino,
                    req.shipped_partition.start_hash..=req.shipped_partition.end_hash,
                    cursor,
                    1024,
                )
                .await?;
            for entry in &page.entries {
                if let Ok(name) = std::str::from_utf8(&entry.name) {
                    removed = removed.saturating_add(1);
                    fsm.stage_delete_dentry(cfs, batch, req.dir_ino, name);
                }
            }
            match page.next_cursor {
                Some(next) => cursor = next,
                None => break,
            }
        }
    } else {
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
    }
    dm.local_dentry_count = dm.local_dentry_count.saturating_sub(removed);
    dm.frozen_subrange = None;
    dm.freeze_lease_expires_ms = 0;

    // Replace old range with [new_local_partition, shipped_partition] on home shard,
    // or shrink local range and enqueue `UpdateDirPartitionTable` outbox if remote!
    let mut counters_opt: Option<NamespaceCounters> = None;
    if self_shard == req.dir_ino.home_shard() {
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
            self_shard,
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
        counters_opt = Some(counters);
    }

    // If a concurrent `SetDirQuota` attached `quota_root_ino` while `InstallPartitionEntries` was
    // in flight, durably propagate `SetPartitionQuotaRoot` to `dest_shard` in the SAME batch!
    if dm.quota_root_ino.is_some() && req.shipped_partition.owner_shard != self_shard {
        let mut counters = match counters_opt.take() {
            Some(c) => c,
            None => fsm.load_counters(kv, cfs).await?,
        };
        stage_outbox_item(
            self_shard,
            cfs,
            batch,
            &mut counters,
            req.shipped_partition.owner_shard,
            CrossShardOutboxOp::SetPartitionQuotaRoot {
                dir_ino: req.dir_ino,
                quota_root_ino: dm.quota_root_ino,
            },
        )?;
        counters_opt = Some(counters);
        if self_shard == req.dir_ino.home_shard()
            && dm.quota_root_ino == Some(req.dir_ino)
            && load_dir_quota(kv, cfs, req.dir_ino).await?.is_some()
        {
            let mut ledger = load_quota_ledger(kv, cfs, req.dir_ino).await?;
            if let std::collections::btree_map::Entry::Vacant(e) = ledger
                .grants_by_shard
                .entry(req.shipped_partition.owner_shard)
            {
                e.insert((0, 0));
                stage_quota_ledger(cfs, batch, req.dir_ino, &ledger)?;
            }
        }
    }
    if let Some(counters) = counters_opt {
        fsm.stage_counters(cfs, batch, &counters)?;
    }

    batch.delete(cfs.state_cf, &encode_ino_key(b"W/", req.dir_ino));
    fsm.stage_dir_meta(cfs, batch, req.dir_ino, &dm)?;
    zulufs_common::encode_compact(&dm)
}

/// Clears an expired narrow-range split freeze if coordinator crashed mid-split, and reliably
/// stages `CrossShardOutboxOp::AbortPartitionSplit` to roll back any uncommitted staging on `dest_shard`.
pub(crate) async fn apply_expire_split_freeze<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    dir_ino: InodeId,
    ts_ms: u64,
) -> Result<Vec<u8>> {
    let self_shard = fsm.config().home_shard;
    let intent_key = encode_ino_key(b"W/", dir_ino);
    let raw_intent_opt = kv.get(cfs.state_cf, &intent_key).await?;
    let decoded_intent = raw_intent_opt
        .as_deref()
        .and_then(|raw| zulufs_common::decode_compact::<SplitIntentRecord>(raw).ok());
    let intent_expired = decoded_intent
        .as_ref()
        .is_some_and(|intent| ts_ms >= intent.expires_at_ms);

    if let Some(mut dm) = fsm.load_dir_meta(kv, cfs, dir_ino).await? {
        let dm_freeze_expired =
            dm.freeze_lease_expires_ms > 0 && ts_ms >= dm.freeze_lease_expires_ms;
        if dm_freeze_expired || intent_expired {
            if let Some(intent) = decoded_intent {
                let shipped_epoch = if intent.shipped_epoch > 0 {
                    intent.shipped_epoch
                } else {
                    dm.max_partition_epoch().saturating_add(1)
                };
                for p in &mut dm.partitions {
                    if p.owner_shard == self_shard
                        && p.start_hash <= intent.freeze_start
                        && p.end_hash >= intent.freeze_end
                    {
                        p.partition_epoch = p.partition_epoch.max(shipped_epoch);
                    }
                }
                let mut counters = fsm.load_counters(kv, cfs).await?;
                stage_outbox_item(
                    self_shard,
                    cfs,
                    batch,
                    &mut counters,
                    intent.dest_shard,
                    CrossShardOutboxOp::AbortPartitionSplit {
                        dir_ino,
                        start_hash: intent.freeze_start,
                        end_hash: intent.freeze_end,
                        shipped_epoch,
                        restore_owner_shard: self_shard,
                    },
                )?;
                fsm.stage_counters(cfs, batch, &counters)?;
                batch.delete(cfs.state_cf, &intent_key);
            } else if raw_intent_opt.is_some() {
                batch.delete(cfs.state_cf, &intent_key);
            }
            dm.frozen_subrange = None;
            if dm_freeze_expired {
                dm.deleting = false;
                dm.freeze_lease_expires_ms = 0;
            } else if !dm.deleting {
                dm.freeze_lease_expires_ms = 0;
            }
            fsm.stage_dir_meta(cfs, batch, dir_ino, &dm)?;
        }
    } else if intent_expired {
        batch.delete(cfs.state_cf, &intent_key);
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
    if let Some(mut dm) = fsm.load_dir_meta(kv, cfs, req.dir_ino).await?
        && dm.deleting
    {
        dm.deleting = false;
        if dm.frozen_subrange.is_none() {
            dm.freeze_lease_expires_ms = 0;
        }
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
    ts_ms: u64,
    now_ns: i64,
) -> Result<Vec<u8>> {
    validate_name(name)?;
    let h16 = dir_name_hash16(name.as_bytes());
    let mut parent_dm = fsm.load_existing_parent_dir_meta(kv, cfs, parent).await?;
    validate_partition_writable(fsm.config().home_shard, &parent_dm, h16, ts_ms)?;
    let entry = kv
        .get_dentry(cfs.dir_cf, parent, h16, name.as_bytes())
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(name.to_owned()))?;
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
    let mut quota_cache = QuotaBatchCache::default();
    let mut drop_targets = partition_shards;
    let home = target_dir_ino.home_shard();
    if !drop_targets.contains(&home) {
        drop_targets.push(home);
    }
    drop_targets.sort_by_key(|s| s.0);
    drop_targets.dedup();
    for shard in drop_targets {
        if shard == self_shard {
            retire_deleted_directory(
                fsm,
                kv,
                cfs,
                batch,
                &mut counters,
                &mut quota_cache,
                target_dir_ino,
            )
            .await?;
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
    fsm.stage_counters(cfs, batch, &counters)?;
    Ok(Vec::new())
}

/// Applies one idempotent step of a cross-shard rename or hard-link on a partition shard
/// (`R1 P0-4`, `R1 P0-5`).
pub(crate) async fn apply_cross_shard_rename_commit<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: CrossShardRenameCommitReq,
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
            validate_name(&dst_name)?;
            let dkey = rename_dedup_key(false, intent_id);
            if let Some(existing_state) = kv.get(cfs.state_cf, &dkey).await? {
                if existing_state.as_ref() == [1u8] {
                    let resp = CrossShardRenameCommitResp { overwritten: None };
                    return zulufs_common::encode_compact(&resp);
                }
                if existing_state.as_ref() == [2u8] {
                    return Err(ZulufsError::StaleHandle(
                        "cross-shard rename intent expired and aborted".into(),
                    ));
                }
            }
            let mut dst_dm = fsm
                .load_existing_parent_dir_meta(kv, cfs, dst_parent)
                .await?;
            let h16 = dir_name_hash16(dst_name.as_bytes());
            validate_partition_writable(fsm.config().home_shard, &dst_dm, h16, ts_ms)?;

            let existing = kv
                .get_dentry(cfs.dir_cf, dst_parent, h16, dst_name.as_bytes())
                .await?;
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
                        let mut counters = fsm.load_counters(kv, cfs).await?;
                        let mut quota_cache = QuotaBatchCache::default();
                        retire_deleted_directory(
                            fsm,
                            kv,
                            cfs,
                            batch,
                            &mut counters,
                            &mut quota_cache,
                            ov.inode_id,
                        )
                        .await?;
                        fsm.stage_counters(cfs, batch, &counters)?;
                    } else {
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
                        let qroot = ov_attr.quota_root_ino.take();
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
        CrossShardRenameAction::RemoveSrc {
            intent_id,
            src_parent,
            src_name,
            expected_inode,
        } => {
            validate_name(&src_name)?;
            if kv
                .get(cfs.state_cf, &rename_dedup_key(true, intent_id))
                .await?
                .is_some()
            {
                let resp = CrossShardRenameCommitResp { overwritten: None };
                return zulufs_common::encode_compact(&resp);
            }
            let mut sdm = fsm
                .load_existing_parent_dir_meta(kv, cfs, src_parent)
                .await?;
            let h16 = dir_name_hash16(src_name.as_bytes());
            validate_partition_writable(fsm.config().home_shard, &sdm, h16, ts_ms)?;
            if let Some(cur) = kv
                .get_dentry(cfs.dir_cf, src_parent, h16, src_name.as_bytes())
                .await?
                && cur.inode_id == expected_inode
            {
                fsm.stage_delete_dentry(cfs, batch, src_parent, &src_name);
                sdm.local_dentry_count = sdm.local_dentry_count.saturating_sub(1);
                fsm.stage_dir_meta(cfs, batch, src_parent, &sdm)?;
                if let Some(mut sattr) = fsm.load_inode(kv, cfs, src_parent).await? {
                    sattr.mtime_ns = now_ns;
                    sattr.ctime_ns = now_ns;
                    fsm.stage_inode(cfs, batch, &sattr)?;
                }
            }
            mark_rename_dedup_done(cfs, batch, true, intent_id);
            let resp = CrossShardRenameCommitResp { overwritten: None };
            zulufs_common::encode_compact(&resp)
        }
        CrossShardRenameAction::InsertLink {
            intent_id,
            dst_parent,
            dst_name,
            entry,
        } => {
            validate_name(&dst_name)?;
            let lkey = link_dedup_key(intent_id);
            if let Some(existing_state) = kv.get(cfs.state_cf, &lkey).await? {
                if existing_state.as_ref() == [1u8] {
                    let resp = CrossShardRenameCommitResp { overwritten: None };
                    return zulufs_common::encode_compact(&resp);
                }
                if existing_state.as_ref() == [2u8] {
                    return Err(ZulufsError::StaleHandle(
                        "cross-shard link intent expired and aborted".into(),
                    ));
                }
            }
            let mut dst_dm = fsm
                .load_existing_parent_dir_meta(kv, cfs, dst_parent)
                .await?;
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
            batch.put(cfs.state_cf, &lkey, &[1u8]);
            let resp = CrossShardRenameCommitResp { overwritten: None };
            zulufs_common::encode_compact(&resp)
        }
        CrossShardRenameAction::AbortLink {
            intent_id,
            dst_parent: _,
            dst_name,
            expected_inode,
        } => {
            let lkey = link_dedup_key(intent_id);
            if kv
                .get(cfs.state_cf, &lkey)
                .await?
                .is_some_and(|v| v.as_ref() == [1u8])
            {
                let resp = CrossShardRenameCommitResp {
                    overwritten: Some(zulufs_common::DirEntry {
                        inode_id: expected_inode,
                        file_type: FileType::Regular,
                        name: bytes::Bytes::from(dst_name),
                    }),
                };
                return zulufs_common::encode_compact(&resp);
            }
            batch.put(cfs.state_cf, &lkey, &[2u8]);
            let resp = CrossShardRenameCommitResp { overwritten: None };
            zulufs_common::encode_compact(&resp)
        }
        CrossShardRenameAction::AbortRenameInstall {
            intent_id,
            dst_parent: _,
            dst_name,
            expected_inode,
        } => {
            let dkey = rename_dedup_key(false, intent_id);
            if kv
                .get(cfs.state_cf, &dkey)
                .await?
                .is_some_and(|v| v.as_ref() == [1u8])
            {
                let resp = CrossShardRenameCommitResp {
                    overwritten: Some(zulufs_common::DirEntry {
                        inode_id: expected_inode,
                        file_type: FileType::Regular,
                        name: bytes::Bytes::from(dst_name),
                    }),
                };
                return zulufs_common::encode_compact(&resp);
            }
            batch.put(cfs.state_cf, &dkey, &[2u8]);
            let resp = CrossShardRenameCommitResp { overwritten: None };
            zulufs_common::encode_compact(&resp)
        }
        CrossShardRenameAction::RestoreTrashDentry {
            trash_shard,
            op_id,
            parent,
            name,
            entry,
        } => {
            validate_name(&name)?;
            let dedup_key = encode_trash_restore_dedup_key(trash_shard, op_id);
            if kv.get(cfs.state_cf, &dedup_key).await?.is_some() {
                let resp = CrossShardRenameCommitResp { overwritten: None };
                return zulufs_common::encode_compact(&resp);
            }
            let mut dm = fsm.load_existing_parent_dir_meta(kv, cfs, parent).await?;
            let h16 = dir_name_hash16(name.as_bytes());
            validate_partition_writable(fsm.config().home_shard, &dm, h16, ts_ms)?;
            if kv
                .get_dentry(cfs.dir_cf, parent, h16, name.as_bytes())
                .await?
                .is_some()
            {
                return Err(ZulufsError::AlreadyExists(name));
            }
            dm.local_dentry_count = dm.local_dentry_count.saturating_add(1);
            let new_entry = zulufs_common::DirEntry {
                inode_id: entry.inode_id,
                file_type: entry.file_type,
                name: bytes::Bytes::from(name.clone()),
            };
            fsm.stage_dentry(cfs, batch, parent, &name, &new_entry);
            fsm.stage_dir_meta(cfs, batch, parent, &dm)?;
            if let Some(mut pattr) = fsm.load_inode(kv, cfs, parent).await? {
                pattr.mtime_ns = now_ns;
                pattr.ctime_ns = now_ns;
                fsm.stage_inode(cfs, batch, &pattr)?;
            }
            batch.put(cfs.state_cf, &dedup_key, &[1u8]);
            let resp = CrossShardRenameCommitResp { overwritten: None };
            zulufs_common::encode_compact(&resp)
        }
    }
}
