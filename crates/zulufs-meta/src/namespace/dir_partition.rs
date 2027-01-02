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
    QuotaBatchCache, check_and_charge_quota, link_dedup_key, load_aborted_split_epochs,
    load_dir_quota, load_home_displaced_partitions, load_quota_ledger, mark_rename_dedup_done,
    merge_dir_quota_root, rename_dedup_key, rename_src_auth_key, retire_deleted_directory,
    retire_inode_quota_bytes, stage_aborted_split_epochs, stage_home_displaced_partitions,
    stage_outbox_item, stage_quota_ledger,
};
use crate::namespace::types::*;
use crate::raft_adaptor::GroupCfHandles;

pub(crate) const RENAME_OV_TARGET_MISMATCH_PREFIX: &str = "RENAME_OV_TARGET_MISMATCH:";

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

pub(crate) const MAX_PRE_SHARD_RANGES_PER_SHARD: usize = 2;
pub(crate) const MAX_PENDING_PRE_SHARD_OUTBOX_PER_TENANT: usize = 64;
pub(crate) const MAX_PENDING_PRE_SHARD_OUTBOX_GLOBAL: usize = 256;

/// Validates `shard_ids`, coalesces adjacent identical-shard ranges, and caps non-contiguous
/// ranges per shard so pre-sharding cannot amplify outbox fan-out with duplicate entries.
pub(crate) fn build_and_validate_pre_shard_partitions(
    shard_ids: &[HomeShardId],
    next_epoch: u64,
) -> Result<Vec<DirectoryPartitionRange>> {
    let k = shard_ids.len();
    if k == 0 || !k.is_power_of_two() || k > 256 {
        return Err(ZulufsError::InvalidArgument(format!(
            "pre-shard count {k} must be a power of two in 1..=256"
        )));
    }
    let step = 65_536u32 / (k as u32);
    let mut partitions: Vec<DirectoryPartitionRange> = Vec::with_capacity(k);
    for (i, &shard) in shard_ids.iter().enumerate() {
        let start = (i as u32 * step) as u16;
        let end = if i + 1 == k {
            u16::MAX
        } else {
            ((i + 1) as u32 * step - 1) as u16
        };
        if let Some(last) = partitions.last_mut()
            && last.owner_shard == shard
            && last.end_hash.checked_add(1) == Some(start)
        {
            last.end_hash = end;
        } else {
            partitions.push(DirectoryPartitionRange {
                start_hash: start,
                end_hash: end,
                owner_shard: shard,
                partition_epoch: next_epoch,
            });
        }
    }
    let mut counts: std::collections::BTreeMap<HomeShardId, usize> =
        std::collections::BTreeMap::new();
    for part in &partitions {
        let cnt = counts.entry(part.owner_shard).or_insert(0);
        *cnt += 1;
        if *cnt > MAX_PRE_SHARD_RANGES_PER_SHARD {
            return Err(ZulufsError::InvalidArgument(format!(
                "pre-shard target shard {:?} appears in more than {} non-contiguous ranges",
                part.owner_shard, MAX_PRE_SHARD_RANGES_PER_SHARD
            )));
        }
    }
    Ok(partitions)
}

/// Applies explicit directory pre-sharding (`zulufs.dir_shards = 2^k`) on an empty directory.
pub(crate) async fn apply_pre_shard_dir<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: PreShardDirReq,
    ts_ms: u64,
) -> Result<Vec<u8>> {
    let _ = build_and_validate_pre_shard_partitions(&req.shard_ids, 1)?;
    let self_shard = fsm.config().home_shard;
    if req.dir_ino.home_shard() != self_shard {
        return Err(ZulufsError::InvalidArgument(format!(
            "pre-shard for {:?} must execute on home shard {:?}, not {:?}",
            req.dir_ino,
            req.dir_ino.home_shard(),
            self_shard
        )));
    }
    let dir_attr = fsm
        .load_inode(kv, cfs, req.dir_ino)
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(format!("dir {:?} not found", req.dir_ino)))?;
    if dir_attr.file_type != FileType::Directory {
        return Err(ZulufsError::NotADirectory(format!("{:?}", req.dir_ino)));
    }
    let mut dm = fsm
        .load_dir_meta(kv, cfs, req.dir_ino)
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(format!("dir {:?} not found", req.dir_ino)))?;
    if kv
        .get(cfs.state_cf, &encode_ino_key(b"W/", req.dir_ino))
        .await?
        .is_some()
    {
        return Err(ZulufsError::Busy(
            "directory has an unretired split intent".into(),
        ));
    }
    if (dm.deleting && ts_ms < dm.freeze_lease_expires_ms)
        || (dm.frozen_subrange.is_some() && ts_ms < dm.freeze_lease_expires_ms)
        || dm.installing_subrange.is_some()
        || dm.staging_partition.is_some()
    {
        return Err(ZulufsError::Busy(
            "cannot pre-shard directory while frozen, splitting, or deleting".into(),
        ));
    }
    if dm.local_dentry_count > 0
        || dm.partitions.len() > 1
        || dm.partitions.iter().any(|p| p.owner_shard != self_shard)
    {
        return Err(ZulufsError::InvalidArgument(
            "pre-shard requires an empty unsplit directory owned by its home shard".into(),
        ));
    }
    let next_epoch = dm.max_partition_epoch().saturating_add(1);
    let partitions = build_and_validate_pre_shard_partitions(&req.shard_ids, next_epoch)?;
    let dom_version = fsm
        .load_dir_owner_mode(kv, cfs, req.dir_ino)
        .await?
        .map_or(0, |d| d.version);
    let mut remote_parts: Vec<DirectoryPartitionRange> = Vec::new();
    for &part in &partitions {
        if part.owner_shard != self_shard {
            remote_parts.push(part);
        }
    }
    if !remote_parts.is_empty() {
        let mut pending_global = 0usize;
        let mut pending_tenant = 0usize;
        for (_k, v) in kv.scan_prefix(cfs.state_cf, PREFIX_OUTBOX).await? {
            if let Ok(item) = crate::namespace::schema::decode_persisted_outbox_item(&v)
                && let CrossShardOutboxOp::InstallPreShardedPartition { quota_root_ino, .. } =
                    item.op
            {
                pending_global = pending_global.saturating_add(1);
                if quota_root_ino == dm.quota_root_ino {
                    pending_tenant = pending_tenant.saturating_add(1);
                }
            }
        }
        let (per_tenant_limit, global_limit) = fsm.pre_shard_outbox_limits();
        if pending_tenant.saturating_add(remote_parts.len()) > per_tenant_limit
            || pending_global.saturating_add(remote_parts.len()) > global_limit
        {
            return Err(ZulufsError::Busy(format!(
                "pending InstallPreShardedPartition outbox fan-out limit exceeded (tenant={pending_tenant}/{per_tenant_limit}, global={pending_global}/{global_limit}, requested={})",
                remote_parts.len()
            )));
        }
        let mut counters = fsm.load_counters(kv, cfs).await?;
        for part in &remote_parts {
            stage_outbox_item(
                self_shard,
                cfs,
                batch,
                &mut counters,
                part.owner_shard,
                CrossShardOutboxOp::InstallPreShardedPartition {
                    dir_ino: req.dir_ino,
                    parent_ino: dm.parent_ino,
                    partition: *part,
                    quota_root_ino: dm.quota_root_ino,
                    dir_uid: dir_attr.uid,
                    dir_mode: dir_attr.mode,
                    dir_owner_version: dom_version,
                },
            )?;
        }
        fsm.stage_counters(cfs, batch, &counters)?;
        if dm.quota_root_ino == Some(req.dir_ino)
            && load_dir_quota(kv, cfs, req.dir_ino).await?.is_some()
        {
            let mut ledger = load_quota_ledger(kv, cfs, req.dir_ino).await?;
            let mut dirty = false;
            for part in &remote_parts {
                if let std::collections::btree_map::Entry::Vacant(e) =
                    ledger.grants_by_shard.entry(part.owner_shard)
                {
                    e.insert((0, 0));
                    dirty = true;
                }
            }
            if dirty {
                stage_quota_ledger(cfs, batch, req.dir_ino, &ledger)?;
            }
        }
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
    if dm.installing_subrange.is_some() {
        return Err(ZulufsError::Busy(
            "directory has an active partition installation in progress".into(),
        ));
    }
    let intent_key = encode_ino_key(b"W/", req.dir_ino);
    let mut expired_prev_intent: Option<SplitIntentRecord> = None;
    if let Some(raw_existing) = kv.get(cfs.state_cf, &intent_key).await?
        && let Ok(existing) = super::schema::decode_persisted_split_intent(&raw_existing)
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
        let abort_op = CrossShardOutboxOp::AbortPartitionSplit {
            dir_ino: req.dir_ino,
            start_hash: prev.freeze_start,
            end_hash: prev.freeze_end,
            shipped_epoch: abort_epoch,
            restore_owner_shard: self_shard,
        };
        let mut counters = fsm.load_counters(kv, cfs).await?;
        stage_outbox_item(
            self_shard,
            cfs,
            batch,
            &mut counters,
            prev.dest_shard,
            abort_op.clone(),
        )?;
        let dir_home = req.dir_ino.home_shard();
        if self_shard != dir_home && prev.dest_shard != dir_home {
            stage_outbox_item(self_shard, cfs, batch, &mut counters, dir_home, abort_op)?;
        }
        fsm.stage_counters(cfs, batch, &counters)?;
    }

    let lease_ms = req.lease_ms.clamp(500, 30_000);
    let expires_at_ms = ts_ms.saturating_add(lease_ms);
    dm.deleting = false;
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

fn record_displaced_home_partitions(
    self_shard: HomeShardId,
    dm: &DirMeta,
    new_part: DirectoryPartitionRange,
    displaced: &mut Vec<DirectoryPartitionRange>,
) -> bool {
    let mut dirty = false;
    for p in &dm.partitions {
        if p.owner_shard != self_shard
            && p.start_hash <= new_part.end_hash
            && p.end_hash >= new_part.start_hash
        {
            let already_covered = displaced.iter().any(|orig| {
                orig.owner_shard == p.owner_shard
                    && orig.start_hash <= p.start_hash
                    && orig.end_hash >= p.end_hash
            });
            if !already_covered {
                displaced.retain(|orig| {
                    !(orig.owner_shard != p.owner_shard
                        && orig.start_hash >= p.start_hash
                        && orig.end_hash <= p.end_hash)
                });
                displaced.push(*p);
                dirty = true;
            }
        }
    }
    dirty
}

fn prune_displaced_home_partitions(
    self_shard: HomeShardId,
    dm: &DirMeta,
    displaced: &mut Vec<DirectoryPartitionRange>,
) -> bool {
    let prev_len = displaced.len();
    displaced.retain(|orig| {
        dm.partitions.iter().any(|p| {
            p.owner_shard == self_shard
                && p.start_hash <= orig.end_hash
                && p.end_hash >= orig.start_hash
        })
    });
    displaced.len() != prev_len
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

/// Coalesces inclusive `u16` intervals into sorted, pairwise-disjoint inclusive ranges.
pub(crate) fn merge_u16_ranges(mut ranges: Vec<(u16, u16)>) -> Vec<(u16, u16)> {
    ranges.retain(|(s, e)| s <= e);
    if ranges.len() <= 1 {
        return ranges;
    }
    ranges.sort_by_key(|&(s, _)| s);
    let mut merged: Vec<(u16, u16)> = Vec::with_capacity(ranges.len());
    for (s, e) in ranges {
        if let Some(last) = merged.last_mut()
            && s <= last.1.saturating_add(1)
        {
            last.1 = last.1.max(e);
        } else {
            merged.push((s, e));
        }
    }
    merged
}

/// Subtracts `[cut_s..=cut_e]` from a set of disjoint inclusive `u16` intervals.
pub(crate) fn subtract_u16_range(
    ranges: Vec<(u16, u16)>,
    cut_s: u16,
    cut_e: u16,
) -> Vec<(u16, u16)> {
    if cut_s > cut_e {
        return ranges;
    }
    let mut out = Vec::with_capacity(ranges.len() + 1);
    for (s, e) in ranges {
        if e < cut_s || s > cut_e {
            out.push((s, e));
        } else {
            if s < cut_s {
                out.push((s, cut_s - 1));
            }
            if e > cut_e {
                out.push((cut_e + 1, e));
            }
        }
    }
    out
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
    apply_install_partition_entries_inner(fsm, kv, cfs, batch, req, ts_ms, false).await
}

/// Inner partition installation transition; when `confirm_immediately` is `true` (used by durable
/// `InstallPreShardedPartition` outbox delivery where `dir_ino.home_shard()` already committed
/// the final partition table), the newly installed partition is immediately usable without leaving
/// an `installing_subrange` fence.
pub(crate) async fn apply_install_partition_entries_inner<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: InstallPartitionEntriesReq,
    ts_ms: u64,
    confirm_immediately: bool,
) -> Result<Vec<u8>> {
    if req.partition.start_hash > req.partition.end_hash {
        return Err(ZulufsError::InvalidArgument(
            "partition start_hash must be <= end_hash".into(),
        ));
    }
    let self_shard = fsm.config().home_shard;
    if req.partition.owner_shard != self_shard {
        return Err(ZulufsError::InvalidArgument(format!(
            "InstallPartitionEntries target owner {:?} does not match shard {:?}",
            req.partition.owner_shard, self_shard
        )));
    }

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

    let is_dir_home = self_shard == req.dir_ino.home_shard();
    let pending_qroot_key = encode_ino_key3(b"DQ/", req.dir_ino);
    let pending_qroot_raw = kv.get(cfs.state_cf, &pending_qroot_key).await?;
    let has_pending_qroot_key = pending_qroot_raw.is_some();
    let pending_qroot = pending_qroot_raw
        .as_deref()
        .and_then(|raw| zulufs_common::decode_compact::<Option<InodeId>>(raw).ok())
        .flatten();
    let effective_qroot = merge_dir_quota_root(req.dir_ino, pending_qroot, req.quota_root_ino);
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

    if dm.deleting && ts_ms < dm.freeze_lease_expires_ms {
        return Err(ZulufsError::Busy(
            "directory is frozen for split-directory rmdir".into(),
        ));
    }

    if req.append_batch {
        // Streamed continuation page for an in-progress Freeze-Ship-Switch transfer:
        // ONLY accept if `dm.staging_partition == Some(req.partition)`, OR treat an exact
        // `req.final_batch && dm.partitions.contains(&req.partition)` retry as a pure read-only
        // idempotent `Ok` (still rejecting `!req.final_batch` once activated!).
        let matches_staging = dm.staging_partition == Some(req.partition);
        let matches_finalized = req.final_batch && dm.partitions.contains(&req.partition);
        if !matches_staging && !matches_finalized {
            return Err(ZulufsError::StaleDirPartitionEpoch {
                expected: dm
                    .max_partition_epoch()
                    .max(req.partition.partition_epoch)
                    .saturating_add(1),
                actual: req.partition.partition_epoch,
            });
        }
        if has_pending_qroot_key {
            batch.delete(cfs.state_cf, &pending_qroot_key);
        }
        if !matches_staging && matches_finalized {
            let next_qroot = merge_dir_quota_root(req.dir_ino, dm.quota_root_ino, effective_qroot);
            if next_qroot != dm.quota_root_ino {
                dm.quota_root_ino = next_qroot;
                fsm.stage_dir_meta(cfs, batch, req.dir_ino, &dm)?;
            }
            return zulufs_common::encode_compact(&dm);
        }
        let mut newly_added = 0u64;
        let mut seen_names: std::collections::HashSet<&[u8]> =
            std::collections::HashSet::with_capacity(req.entries.len());
        for entry in &req.entries {
            let name = std::str::from_utf8(&entry.name)
                .map_err(|e| ZulufsError::InvalidArgument(format!("bad UTF-8 dentry: {e}")))?;
            if !seen_names.insert(name.as_bytes()) {
                continue;
            }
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
            dm.quota_root_ino =
                merge_dir_quota_root(req.dir_ino, dm.quota_root_ino, effective_qroot);
        }
        dm.local_dentry_count = dm.local_dentry_count.saturating_add(newly_added);
        let next_fence = if let Some((cur_s, cur_e)) = dm.installing_subrange {
            (
                cur_s.min(req.partition.start_hash),
                cur_e.max(req.partition.end_hash),
            )
        } else {
            (req.partition.start_hash, req.partition.end_hash)
        };
        if req.final_batch {
            let mut displaced = if is_dir_home {
                load_home_displaced_partitions(kv, cfs, req.dir_ino).await?
            } else {
                Vec::new()
            };
            let mut disp_dirty = false;
            if is_dir_home {
                disp_dirty |= record_displaced_home_partitions(
                    self_shard,
                    &dm,
                    req.partition,
                    &mut displaced,
                );
            }
            activate_installed_partition(&mut dm, req.partition);
            if is_dir_home {
                disp_dirty |= prune_displaced_home_partitions(self_shard, &dm, &mut displaced);
                if disp_dirty {
                    stage_home_displaced_partitions(cfs, batch, req.dir_ino, &displaced)?;
                }
            }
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
            // Keep `[start_hash..=end_hash]` (unioned with any active `installing_subrange`
            // fence bounds) fenced on BOTH home and non-home `dest_shard` until `source_shard`
            // commits `CommitPartitionSplit` and delivers `ConfirmPartitionSplit` / `UpdateDirPartitionTable`.
            dm.installing_subrange = Some(next_fence);
            dm.installing_expires_ms = ts_ms.saturating_add(30_000);
        } else {
            dm.installing_subrange = Some(next_fence);
            dm.installing_expires_ms = ts_ms.saturating_add(30_000);
        }
        fsm.stage_dir_meta(cfs, batch, req.dir_ino, &dm)?;
        return zulufs_common::encode_compact(&dm);
    }

    let (ns, ne, nep) = (
        req.partition.start_hash,
        req.partition.end_hash,
        req.partition.partition_epoch,
    );

    // 1. Exact idempotent retry check BEFORE consuming `b"DQ/{dir_ino}"` (`R5 Blocking 1`):
    //    NEVER short-circuit merely on `p.owner_shard == self_shard`, because a newer retry
    //    (`nep > old_epoch`) arriving ahead of `AbortPartitionSplit(old_epoch)` MUST install the
    //    new epoch + entries so the delayed `AbortPartitionSplit(old_epoch)` cannot wipe the shard!
    let exact_idempotent = (!req.final_batch && dm.staging_partition == Some(req.partition))
        || (req.final_batch && dm.partitions.contains(&req.partition));
    if exact_idempotent {
        if has_pending_qroot_key {
            batch.delete(cfs.state_cf, &pending_qroot_key);
        }
        let mut dm_dirty = false;
        let next_qroot = merge_dir_quota_root(req.dir_ino, dm.quota_root_ino, effective_qroot);
        if next_qroot != dm.quota_root_ino {
            dm.quota_root_ino = next_qroot;
            dm_dirty = true;
        }
        if confirm_immediately
            && req.final_batch
            && let Some((is, ie)) = dm.installing_subrange
        {
            let rem = subtract_u16_range(vec![(is, ie)], ns, ne);
            let next_inst = if rem.is_empty() {
                None
            } else {
                Some((rem.first().unwrap().0, rem.last().unwrap().1))
            };
            if next_inst != dm.installing_subrange {
                dm.installing_subrange = next_inst;
                if next_inst.is_none() {
                    dm.installing_expires_ms = 0;
                }
                dm_dirty = true;
            }
        }
        if dm_dirty {
            fsm.stage_dir_meta(cfs, batch, req.dir_ino, &dm)?;
        }
        return zulufs_common::encode_compact(&dm);
    }

    // 2. Reject any overlapping `staging_partition` or `partitions` entry with `epoch >= nep`
    //    (covers higher epoch, same-epoch different range/owner, and already-activated partition
    //    receiving `!req.final_batch`) WITHOUT consuming `b"DQ/{dir_ino}"`!
    let overlapping_staging_conflict = dm
        .staging_partition
        .filter(|sp| sp.start_hash <= ne && sp.end_hash >= ns && sp.partition_epoch >= nep)
        .map(|sp| sp.partition_epoch);
    let overlapping_active_conflict = dm
        .partitions
        .iter()
        .filter(|p| p.start_hash <= ne && p.end_hash >= ns && p.partition_epoch >= nep)
        .map(|p| p.partition_epoch)
        .max();
    if let Some(conflict_ep) = overlapping_staging_conflict.max(overlapping_active_conflict) {
        return Err(ZulufsError::StaleDirPartitionEpoch {
            expected: conflict_ep.saturating_add(1),
            actual: nep,
        });
    }

    // 3. Reject disjoint concurrent multi-page staging or active `installing_subrange` fences on
    //    the same `dest_shard` with `Busy` so `dm.staging_partition` / `dm.installing_subrange`
    //    are never clobbered mid-transfer!
    let disjoint_active_staging = ts_ms < dm.installing_expires_ms
        && dm
            .staging_partition
            .is_some_and(|sp| sp.end_hash < ns || sp.start_hash > ne);
    let disjoint_unconfirmed_installing = dm.installing_subrange.is_some_and(|(is, ie)| {
        if !(ie < ns || is > ne) {
            return false;
        }
        let purely_expired_staging = ts_ms >= dm.installing_expires_ms
            && dm
                .staging_partition
                .is_some_and(|sp| sp.start_hash == is && sp.end_hash == ie)
            && !dm
                .partitions
                .iter()
                .any(|p| p.owner_shard == self_shard && p.start_hash <= ie && p.end_hash >= is);
        !purely_expired_staging
    });
    if disjoint_active_staging || disjoint_unconfirmed_installing {
        return Err(ZulufsError::Busy(
            "another disjoint partition split installation is active on destination shard".into(),
        ));
    }

    // 4. Consume `b"DQ/{dir_ino}"` now that this installation is accepted, and clean up residual
    //    dentries across `[ns..=ne]` PLUS any uncovered subranges of an overwritten older
    //    `staging_partition` or older overlapping local `p.owner_shard == self_shard && p.partition_epoch < nep`.
    if has_pending_qroot_key {
        batch.delete(cfs.state_cf, &pending_qroot_key);
    }

    let mut displaced = if is_dir_home {
        load_home_displaced_partitions(kv, cfs, req.dir_ino).await?
    } else {
        Vec::new()
    };
    let mut displaced_dirty = false;
    let mut cleanup_ranges = vec![(ns, ne)];
    let mut fence_bounds = (ns, ne);
    if let Some(sp) = dm.staging_partition {
        let overlaps = sp.start_hash <= ne && sp.end_hash >= ns;
        if overlaps || ts_ms >= dm.installing_expires_ms {
            cleanup_ranges.push((sp.start_hash, sp.end_hash));
            dm.staging_partition = None;
        }
    }
    if !is_dir_home {
        // On non-home shards, any overlapping `p` owned by `self_shard` with `epoch < nep` is an
        // uncommitted installation from an aborted earlier split attempt; clean its ghost dentries
        // and remove it completely so uncovered subranges never claim ghost ownership ahead of
        // `AbortPartitionSplit`.
        for p in &dm.partitions {
            if p.owner_shard == self_shard
                && p.partition_epoch < nep
                && p.start_hash <= ne
                && p.end_hash >= ns
            {
                cleanup_ranges.push((p.start_hash, p.end_hash));
            }
        }
        dm.partitions.retain(|p| {
            !(p.owner_shard == self_shard
                && p.partition_epoch < nep
                && p.start_hash <= ne
                && p.end_hash >= ns)
        });
    } else if let Some((oi_s, oi_e)) = dm.installing_subrange
        && oi_s <= ne
        && oi_e >= ns
    {
        // On `dir_ino.home_shard()`, `dm.installing_subrange` marks the exact subrange of any
        // earlier pre-installed cascading split whose `UpdateDirPartitionTable` / `AbortPartitionSplit`
        // has not arrived yet. Revert any superseded `< nep` pre-installed subrange back to its
        // displaced remote source owner (`b"DP/{dir_ino}"`, or adjacent neighbor fallback) without
        // ever merging distinct adjacent partitions outside the original displaced partition bounds!
        let mut reverted_any = false;
        let mut revert_merge_bounds: Vec<(HomeShardId, u16, u16)> = Vec::new();
        let snapshot = dm.partitions.clone();
        let mut rebuilt: Vec<DirectoryPartitionRange> = Vec::with_capacity(snapshot.len() + 2);
        for p in snapshot {
            if p.owner_shard == self_shard
                && p.partition_epoch < nep
                && p.start_hash <= oi_e
                && p.end_hash >= oi_s
            {
                let sub_s = p.start_hash.max(oi_s);
                let sub_e = p.end_hash.min(oi_e);
                cleanup_ranges.push((sub_s, sub_e));
                let orig_target = displaced
                    .iter()
                    .find(|orig| {
                        orig.owner_shard != self_shard
                            && orig.start_hash <= sub_s
                            && orig.end_hash >= sub_e
                    })
                    .map(|orig| {
                        (
                            orig.owner_shard,
                            orig.partition_epoch,
                            orig.start_hash,
                            orig.end_hash,
                        )
                    })
                    .or_else(|| {
                        dm.partitions
                            .iter()
                            .find(|q| {
                                q.owner_shard != self_shard
                                    && q.end_hash.checked_add(1) == Some(sub_s)
                            })
                            .or_else(|| {
                                dm.partitions.iter().find(|q| {
                                    q.owner_shard != self_shard
                                        && sub_e.checked_add(1) == Some(q.start_hash)
                                })
                            })
                            .map(|q| {
                                (
                                    q.owner_shard,
                                    q.partition_epoch,
                                    q.start_hash.min(sub_s),
                                    q.end_hash.max(sub_e),
                                )
                            })
                    });
                if let Some((restore_owner, restore_ep, bound_s, bound_e)) = orig_target {
                    reverted_any = true;
                    revert_merge_bounds.push((restore_owner, bound_s, bound_e));
                    if p.start_hash < sub_s {
                        let mut left = p;
                        left.end_hash = sub_s - 1;
                        rebuilt.push(left);
                    }
                    rebuilt.push(DirectoryPartitionRange {
                        start_hash: sub_s,
                        end_hash: sub_e,
                        owner_shard: restore_owner,
                        partition_epoch: restore_ep,
                    });
                    if p.end_hash > sub_e {
                        let mut right = p;
                        right.start_hash = sub_e + 1;
                        rebuilt.push(right);
                    }
                } else {
                    fence_bounds.0 = fence_bounds.0.min(sub_s);
                    fence_bounds.1 = fence_bounds.1.max(sub_e);
                    rebuilt.push(p);
                }
            } else {
                rebuilt.push(p);
            }
        }
        if reverted_any {
            rebuilt.sort_by_key(|p| p.start_hash);
            let mut merged: Vec<DirectoryPartitionRange> = Vec::with_capacity(rebuilt.len());
            for p in rebuilt {
                let can_coalesce = if let Some(last) = merged.last() {
                    last.owner_shard != self_shard
                        && last.owner_shard == p.owner_shard
                        && last.end_hash.checked_add(1) == Some(p.start_hash)
                        && revert_merge_bounds.iter().any(|&(bo, bs, be)| {
                            bo == p.owner_shard && last.start_hash >= bs && p.end_hash <= be
                        })
                } else {
                    false
                };
                if can_coalesce {
                    let last = merged.last_mut().unwrap();
                    last.end_hash = p.end_hash;
                    last.partition_epoch = last.partition_epoch.max(p.partition_epoch);
                } else {
                    merged.push(p);
                }
            }
            dm.partitions = merged;
            displaced_dirty |= prune_displaced_home_partitions(self_shard, &dm, &mut displaced);
        }
    }

    let mut stale_removed = 0u64;
    for (cs, ce) in merge_u16_ranges(cleanup_ranges) {
        let mut cursor = 0u64;
        loop {
            let page = kv
                .list_dir(cfs.dir_cf, req.dir_ino, cs..=ce, cursor, 1024)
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
    }
    dm.local_dentry_count = dm.local_dentry_count.saturating_sub(stale_removed);
    if effective_qroot.is_some() {
        dm.quota_root_ino = merge_dir_quota_root(req.dir_ino, dm.quota_root_ino, effective_qroot);
    }
    if req.final_batch {
        if is_dir_home {
            displaced_dirty |=
                record_displaced_home_partitions(self_shard, &dm, req.partition, &mut displaced);
        }
        activate_installed_partition(&mut dm, req.partition);
        if is_dir_home {
            displaced_dirty |= prune_displaced_home_partitions(self_shard, &dm, &mut displaced);
        }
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
        if confirm_immediately {
            if let Some((is, ie)) = dm.installing_subrange {
                let rem = subtract_u16_range(vec![(is, ie)], ns, ne);
                if rem.is_empty() {
                    dm.installing_subrange = None;
                    dm.installing_expires_ms = 0;
                } else {
                    dm.installing_subrange = Some((rem.first().unwrap().0, rem.last().unwrap().1));
                }
            }
        } else {
            // Keep `[start_hash..=end_hash]` fenced on BOTH home and non-home `dest_shard` until
            // `source_shard` commits `CommitPartitionSplit` and delivers `ConfirmPartitionSplit` /
            // `UpdateDirPartitionTable`.
            dm.installing_subrange = Some(if is_dir_home { fence_bounds } else { (ns, ne) });
            dm.installing_expires_ms = ts_ms.saturating_add(30_000);
        }
    } else {
        dm.staging_partition = Some(req.partition);
        dm.installing_subrange = Some(if is_dir_home { fence_bounds } else { (ns, ne) });
        dm.installing_expires_ms = ts_ms.saturating_add(30_000);
    }

    let mut newly_added = 0u64;
    let mut seen_names: std::collections::HashSet<&[u8]> =
        std::collections::HashSet::with_capacity(req.entries.len());
    for entry in &req.entries {
        let name = std::str::from_utf8(&entry.name)
            .map_err(|e| ZulufsError::InvalidArgument(format!("bad UTF-8 dentry: {e}")))?;
        if seen_names.insert(name.as_bytes()) {
            newly_added = newly_added.saturating_add(1);
        }
        fsm.stage_dentry(cfs, batch, req.dir_ino, name, entry);
    }
    dm.local_dentry_count = dm.local_dentry_count.saturating_add(newly_added);
    if is_dir_home && displaced_dirty {
        stage_home_displaced_partitions(cfs, batch, req.dir_ino, &displaced)?;
    }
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
    let intent: SplitIntentRecord = super::schema::decode_persisted_split_intent(&raw_intent)?;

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
    dm.deleting = false;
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

    // Confirm the committed split to a non-home `dest_shard` so `installing_subrange` lifts ONLY
    // after `CommitPartitionSplit` is durable on `source_shard` (preventing split-brain with delayed
    // `AbortPartitionSplit`). When `dest_shard == dir_ino.home_shard()` and `self_shard != home`,
    // `UpdateDirPartitionTable` staged above already confirms and clears `installing_subrange`.
    if req.shipped_partition.owner_shard != self_shard
        && (self_shard == req.dir_ino.home_shard()
            || req.shipped_partition.owner_shard != req.dir_ino.home_shard())
    {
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
            CrossShardOutboxOp::ConfirmPartitionSplit {
                dir_ino: req.dir_ino,
                partition: req.shipped_partition,
            },
        )?;
        counters_opt = Some(counters);
    }

    // Route `SetPartitionQuotaRoot` propagation exclusively through `dir_ino.home_shard()`:
    // non-home split sources already staged `UpdateDirPartitionTable` above, which triggers
    // `dir_ino.home_shard()` to enqueue its authoritative `dm.quota_root_ino` to both split
    // shards without risking a stale inherited quota root clobbering a concurrent `SetDirQuota`!
    if self_shard == req.dir_ino.home_shard()
        && dm.quota_root_ino.is_some()
        && req.shipped_partition.owner_shard != self_shard
    {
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
        if dm.quota_root_ino == Some(req.dir_ino)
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
        .and_then(|raw| super::schema::decode_persisted_split_intent(raw).ok());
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
                let abort_op = CrossShardOutboxOp::AbortPartitionSplit {
                    dir_ino,
                    start_hash: intent.freeze_start,
                    end_hash: intent.freeze_end,
                    shipped_epoch,
                    restore_owner_shard: self_shard,
                };
                let mut counters = fsm.load_counters(kv, cfs).await?;
                stage_outbox_item(
                    self_shard,
                    cfs,
                    batch,
                    &mut counters,
                    intent.dest_shard,
                    abort_op.clone(),
                )?;
                let dir_home = dir_ino.home_shard();
                if self_shard != dir_home && intent.dest_shard != dir_home {
                    stage_outbox_item(self_shard, cfs, batch, &mut counters, dir_home, abort_op)?;
                }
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
        if let Some(intent) = decoded_intent {
            let shipped_epoch = intent.shipped_epoch.max(1);
            let abort_op = CrossShardOutboxOp::AbortPartitionSplit {
                dir_ino,
                start_hash: intent.freeze_start,
                end_hash: intent.freeze_end,
                shipped_epoch,
                restore_owner_shard: self_shard,
            };
            let mut counters = fsm.load_counters(kv, cfs).await?;
            stage_outbox_item(
                self_shard,
                cfs,
                batch,
                &mut counters,
                intent.dest_shard,
                abort_op.clone(),
            )?;
            let dir_home = dir_ino.home_shard();
            if self_shard != dir_home && intent.dest_shard != dir_home {
                stage_outbox_item(self_shard, cfs, batch, &mut counters, dir_home, abort_op)?;
            }
            fsm.stage_counters(cfs, batch, &counters)?;
        }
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
    if dm.deleting && ts_ms < dm.freeze_lease_expires_ms {
        return Err(ZulufsError::Busy(
            "directory is already frozen for empty-partition deletion".into(),
        ));
    }
    if dm.frozen_subrange.is_some() && ts_ms < dm.freeze_lease_expires_ms {
        return Err(ZulufsError::Busy(
            "directory is undergoing dynamic split".into(),
        ));
    }
    if kv
        .get(cfs.state_cf, &encode_ino_key(b"W/", req.dir_ino))
        .await?
        .is_some()
    {
        return Err(ZulufsError::Busy(
            "directory has an unretired split intent".into(),
        ));
    }
    if dm.installing_subrange.is_some() || dm.staging_partition.is_some() {
        return Err(ZulufsError::Busy(
            "directory has an active partition installation in progress".into(),
        ));
    }
    if req.dir_ino.home_shard() == fsm.config().home_shard
        && let Some(raw_lk) = kv
            .get(cfs.state_cf, &encode_ino_key3(b"DL/", req.dir_ino))
            .await?
        && let Ok(lk) = zulufs_common::decode_compact::<DirRenameLockRecord>(&raw_lk)
        && ts_ms < lk.expires_at_ms
    {
        return Err(ZulufsError::Busy(
            "directory is locked by an active cross-shard rename".into(),
        ));
    }
    if !req.expected_partitions.is_empty() {
        let self_shard = fsm.config().home_shard;
        let mut expected_self: Vec<DirectoryPartitionRange> = req
            .expected_partitions
            .iter()
            .copied()
            .filter(|p| p.owner_shard == self_shard)
            .collect();
        expected_self.sort_by_key(|p| p.start_hash);
        let mut actual_self: Vec<DirectoryPartitionRange> = dm
            .partitions
            .iter()
            .copied()
            .filter(|p| p.owner_shard == self_shard)
            .collect();
        actual_self.sort_by_key(|p| p.start_hash);
        let home_full_match = self_shard == req.dir_ino.home_shard()
            && actual_self.is_empty()
            && expected_self.is_empty()
            && dm.partitions == req.expected_partitions;
        if (!home_full_match && expected_self.is_empty()) || actual_self != expected_self {
            let req_max = req
                .expected_partitions
                .iter()
                .map(|p| p.partition_epoch)
                .max()
                .unwrap_or(0);
            return Err(ZulufsError::StaleDirPartitionEpoch {
                expected: dm.max_partition_epoch().max(req_max).saturating_add(1),
                actual: req_max,
            });
        }
    }
    if dm.local_dentry_count > 0 {
        return Err(ZulufsError::DirectoryNotEmpty(format!(
            "dir {:?} partition has {} entries",
            req.dir_ino, dm.local_dentry_count
        )));
    }
    let lease_ms = req.lease_ms.clamp(1_000, 10_000);
    let frozen_until_ms = ts_ms
        .saturating_add(lease_ms)
        .max(dm.freeze_lease_expires_ms.saturating_add(1));
    dm.frozen_subrange = None;
    dm.deleting = true;
    dm.freeze_lease_expires_ms = frozen_until_ms;
    fsm.stage_dir_meta(cfs, batch, req.dir_ino, &dm)?;
    let resp = FreezeEmptyPartitionResp { frozen_until_ms };
    zulufs_common::encode_compact(&resp)
}

/// Releases an empty-partition freeze on split-directory `rmdir` rollback (CAS-fenced when
/// `expected_frozen_until_ms` is `Some`).
pub(crate) async fn apply_unfreeze_partition<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: UnfreezePartitionReq,
) -> Result<Vec<u8>> {
    if let Some(mut dm) = fsm.load_dir_meta(kv, cfs, req.dir_ino).await?
        && dm.deleting
        && req
            .expected_frozen_until_ms
            .is_none_or(|exp| dm.freeze_lease_expires_ms == exp)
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
    expected_partitions: Vec<DirectoryPartitionRange>,
    freeze_expires_at_ms: u64,
    checked: Option<(u32, Option<(InodeId, u32)>)>,
    ts_ms: u64,
    now_ns: i64,
) -> Result<Vec<u8>> {
    validate_name(name)?;
    let h16 = dir_name_hash16(name.as_bytes());
    let mut parent_dm = fsm.load_existing_parent_dir_meta(kv, cfs, parent).await?;
    validate_partition_writable(fsm.config().home_shard, &parent_dm, h16, ts_ms)?;
    if ts_ms >= freeze_expires_at_ms {
        return Err(ZulufsError::Busy(
            "split-directory rmdir freeze lease expired before Raft commit".into(),
        ));
    }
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
    // Verify `target_dir_ino`'s full partition table and active split/installing fences on home shard.
    let self_shard = fsm.config().home_shard;
    if target_dir_ino.home_shard() == self_shard {
        if kv
            .get(cfs.state_cf, &encode_ino_key(b"W/", target_dir_ino))
            .await?
            .is_some()
        {
            return Err(ZulufsError::Busy(
                "split rmdir target has an unretired split intent".into(),
            ));
        }
        if let Some(tdm) = fsm.load_dir_meta(kv, cfs, target_dir_ino).await? {
            if (tdm.frozen_subrange.is_some() && ts_ms < tdm.freeze_lease_expires_ms)
                || tdm.installing_subrange.is_some()
                || tdm.staging_partition.is_some()
            {
                return Err(ZulufsError::Busy(
                    "split rmdir target has an active partition split or installation".into(),
                ));
            }
            if !expected_partitions.is_empty() && tdm.partitions != expected_partitions {
                let exp_max = expected_partitions
                    .iter()
                    .map(|p| p.partition_epoch)
                    .max()
                    .unwrap_or(0);
                return Err(ZulufsError::StaleDirPartitionEpoch {
                    expected: tdm.max_partition_epoch().max(exp_max).saturating_add(1),
                    actual: exp_max,
                });
            }
            if !tdm.deleting || ts_ms >= tdm.freeze_lease_expires_ms {
                return Err(ZulufsError::Busy(
                    "split rmdir target directory is not actively frozen for deletion".into(),
                ));
            }
            if tdm.local_dentry_count > 0 {
                return Err(ZulufsError::DirectoryNotEmpty(name.to_owned()));
            }
        }
    }

    parent_dm.local_dentry_count = parent_dm.local_dentry_count.saturating_sub(1);
    fsm.stage_dir_meta(cfs, batch, parent, &parent_dm)?;
    if parent.home_shard() == self_shard
        && let Some(mut parent_attr) = fsm.load_inode(kv, cfs, parent).await?
    {
        parent_attr.nlink = parent_attr.nlink.saturating_sub(1).max(2);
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
            overwritten_dir_freeze,
            dir_lock_expires_at_ms,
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
                overwritten_dir_freeze,
                dir_lock_expires_at_ms,
                None,
                ts_ms,
                now_ns,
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
            overwritten_dir_freeze,
            dir_lock_expires_at_ms,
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
                overwritten_dir_freeze,
                dir_lock_expires_at_ms,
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
            dir_lock_expires_at_ms,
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
                dir_lock_expires_at_ms,
                None,
                ts_ms,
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
            dir_lock_expires_at_ms,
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
                dir_lock_expires_at_ms,
                Some((caller_uid, remote_target_uid)),
                ts_ms,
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
            if dst_parent.home_shard() == fsm.config().home_shard
                && let Some(mut pattr) = fsm.load_inode(kv, cfs, dst_parent).await?
            {
                if entry.file_type == FileType::Directory {
                    pattr.nlink = pattr.nlink.saturating_add(1);
                }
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
            if let Some(existing) = kv.get(cfs.state_cf, &dkey).await? {
                if existing.as_ref() == [1u8] {
                    let resp = CrossShardRenameCommitResp {
                        overwritten: Some(zulufs_common::DirEntry {
                            inode_id: expected_inode,
                            file_type: FileType::Regular,
                            name: bytes::Bytes::from(dst_name),
                        }),
                    };
                    return zulufs_common::encode_compact(&resp);
                }
                if existing.as_ref() == [3u8] {
                    // Same-inode POSIX rename no-op: keep `[3u8]` intact and do NOT roll forward `RemoveSrc`.
                    let resp = CrossShardRenameCommitResp { overwritten: None };
                    return zulufs_common::encode_compact(&resp);
                }
            }
            batch.put(cfs.state_cf, &dkey, &[2u8]);
            let resp = CrossShardRenameCommitResp { overwritten: None };
            zulufs_common::encode_compact(&resp)
        }
        CrossShardRenameAction::ClearSrcAuth { intent_id } => {
            batch.delete(cfs.state_cf, &rename_src_auth_key(intent_id));
            let resp = CrossShardRenameCommitResp { overwritten: None };
            zulufs_common::encode_compact(&resp)
        }
        CrossShardRenameAction::RestoreTrashDentry {
            trash_shard,
            op_id,
            intent_id,
            parent,
            name,
            entry,
        } => {
            validate_name(&name)?;
            let eff_id = effective_trash_restore_id(op_id, intent_id);
            let dedup_key = encode_trash_restore_dedup_key(trash_shard, eff_id);
            if let Some(existing_state) = kv.get(cfs.state_cf, &dedup_key).await? {
                if existing_state.as_ref() == [1u8] {
                    let resp = CrossShardRenameCommitResp { overwritten: None };
                    return zulufs_common::encode_compact(&resp);
                }
                if existing_state.as_ref() == [2u8] {
                    return Err(ZulufsError::StaleHandle(
                        "cross-shard trash restore intent expired and aborted".into(),
                    ));
                }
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
        CrossShardRenameAction::AbortTrashRestore {
            trash_shard,
            op_id,
            intent_id,
            parent: _,
            name,
            expected_inode,
            expected_file_type,
        } => {
            let eff_id = effective_trash_restore_id(op_id, intent_id);
            let dedup_key = encode_trash_restore_dedup_key(trash_shard, eff_id);
            if kv
                .get(cfs.state_cf, &dedup_key)
                .await?
                .is_some_and(|v| v.as_ref() == [1u8])
            {
                let resp = CrossShardRenameCommitResp {
                    overwritten: Some(zulufs_common::DirEntry {
                        inode_id: expected_inode,
                        file_type: expected_file_type,
                        name: bytes::Bytes::from(name),
                    }),
                };
                return zulufs_common::encode_compact(&resp);
            }
            batch.put(cfs.state_cf, &dedup_key, &[2u8]);
            let resp = CrossShardRenameCommitResp { overwritten: None };
            zulufs_common::encode_compact(&resp)
        }
        CrossShardRenameAction::AbortRenameSrc {
            intent_id,
            src_parent,
            src_name,
            expected_inode,
        } => {
            validate_name(&src_name)?;
            let dkey = rename_dedup_key(true, intent_id);
            let auth_key = rename_src_auth_key(intent_id);
            if let Some(existing_state) = kv.get(cfs.state_cf, &dkey).await? {
                if existing_state.as_ref() == [1u8] {
                    let resp = CrossShardRenameCommitResp {
                        overwritten: Some(zulufs_common::DirEntry {
                            inode_id: expected_inode,
                            file_type: FileType::Directory,
                            name: bytes::Bytes::from(src_name),
                        }),
                    };
                    return zulufs_common::encode_compact(&resp);
                }
                batch.delete(cfs.state_cf, &auth_key);
                let resp = CrossShardRenameCommitResp { overwritten: None };
                return zulufs_common::encode_compact(&resp);
            }
            let sdm = fsm
                .load_existing_parent_dir_meta(kv, cfs, src_parent)
                .await?;
            let h16 = dir_name_hash16(src_name.as_bytes());
            validate_partition_writable(fsm.config().home_shard, &sdm, h16, ts_ms)?;
            batch.put(cfs.state_cf, &dkey, &[2u8]);
            batch.delete(cfs.state_cf, &auth_key);
            let resp = CrossShardRenameCommitResp { overwritten: None };
            zulufs_common::encode_compact(&resp)
        }
        CrossShardRenameAction::ReattachDirLink {
            intent_id,
            lock_intent_id,
            dst_parent,
            dst_name,
            entry,
            dir_lock_expires_at_ms,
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
                        "cross-shard directory reattach intent expired and aborted".into(),
                    ));
                }
            }
            let self_shard = fsm.config().home_shard;
            let mut dst_dm = fsm
                .load_existing_parent_dir_meta(kv, cfs, dst_parent)
                .await?;
            let h16 = dir_name_hash16(dst_name.as_bytes());
            validate_partition_writable(self_shard, &dst_dm, h16, ts_ms)?;
            if ts_ms >= dir_lock_expires_at_ms {
                return Err(ZulufsError::Busy(
                    "cross-shard directory rename lock lease expired before ReattachDirLink commit"
                        .into(),
                ));
            }
            for ino in [dst_parent, entry.inode_id] {
                if ino == InodeId::ROOT || ino.home_shard() != self_shard {
                    continue;
                }
                let key = encode_ino_key3(b"DL/", ino);
                let valid = match kv.get(cfs.state_cf, &key).await? {
                    Some(raw) => zulufs_common::decode_compact::<DirRenameLockRecord>(&raw)
                        .is_ok_and(|lk| lk.intent_id == lock_intent_id && ts_ms < lk.expires_at_ms),
                    None => false,
                };
                if !valid {
                    return Err(ZulufsError::Busy(format!(
                        "ReattachDirLink rename lock for {ino:?} intent {lock_intent_id} is missing, expired, or held by another intent"
                    )));
                }
            }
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
            if dst_parent.home_shard() == self_shard
                && let Some(mut pattr) = fsm.load_inode(kv, cfs, dst_parent).await?
            {
                if entry.file_type == FileType::Directory {
                    pattr.nlink = pattr.nlink.saturating_add(1);
                }
                pattr.mtime_ns = now_ns;
                pattr.ctime_ns = now_ns;
                fsm.stage_inode(cfs, batch, &pattr)?;
            }
            batch.put(cfs.state_cf, &lkey, &[1u8]);
            let resp = CrossShardRenameCommitResp { overwritten: None };
            zulufs_common::encode_compact(&resp)
        }
        CrossShardRenameAction::RevertDirDst {
            intent_id,
            lock_intent_id,
            src_parent,
            src_name,
            expected_inode,
            dir_lock_expires_at_ms,
        } => {
            validate_name(&src_name)?;
            let dkey = rename_dedup_key(true, intent_id);
            if let Some(existing_state) = kv.get(cfs.state_cf, &dkey).await? {
                if existing_state.as_ref() == [2u8] {
                    return Err(ZulufsError::StaleHandle(
                        "cross-shard directory revert intent fenced by prior abort".into(),
                    ));
                }
                let resp = CrossShardRenameCommitResp { overwritten: None };
                return zulufs_common::encode_compact(&resp);
            }
            let self_shard = fsm.config().home_shard;
            let mut sdm = fsm
                .load_existing_parent_dir_meta(kv, cfs, src_parent)
                .await?;
            let h16 = dir_name_hash16(src_name.as_bytes());
            validate_partition_writable(self_shard, &sdm, h16, ts_ms)?;
            if ts_ms >= dir_lock_expires_at_ms {
                return Err(ZulufsError::Busy(
                    "cross-shard directory rename lock lease expired before RevertDirDst commit"
                        .into(),
                ));
            }
            for ino in [src_parent, expected_inode] {
                if ino == InodeId::ROOT || ino.home_shard() != self_shard {
                    continue;
                }
                let key = encode_ino_key3(b"DL/", ino);
                let valid = match kv.get(cfs.state_cf, &key).await? {
                    Some(raw) => zulufs_common::decode_compact::<DirRenameLockRecord>(&raw)
                        .is_ok_and(|lk| lk.intent_id == lock_intent_id && ts_ms < lk.expires_at_ms),
                    None => false,
                };
                if !valid {
                    return Err(ZulufsError::Busy(format!(
                        "RevertDirDst rename lock for {ino:?} intent {lock_intent_id} is missing, expired, or held by another intent"
                    )));
                }
            }
            let overwritten = if let Some(cur) = kv
                .get_dentry(cfs.dir_cf, src_parent, h16, src_name.as_bytes())
                .await?
                && cur.inode_id == expected_inode
            {
                fsm.stage_delete_dentry(cfs, batch, src_parent, &src_name);
                sdm.local_dentry_count = sdm.local_dentry_count.saturating_sub(1);
                fsm.stage_dir_meta(cfs, batch, src_parent, &sdm)?;
                if src_parent.home_shard() == self_shard
                    && let Some(mut sattr) = fsm.load_inode(kv, cfs, src_parent).await?
                {
                    if cur.file_type == FileType::Directory {
                        sattr.nlink = sattr.nlink.saturating_sub(1).max(2);
                    }
                    sattr.mtime_ns = now_ns;
                    sattr.ctime_ns = now_ns;
                    fsm.stage_inode(cfs, batch, &sattr)?;
                }
                Some(cur)
            } else {
                None
            };
            mark_rename_dedup_done(cfs, batch, true, intent_id);
            let resp = CrossShardRenameCommitResp { overwritten };
            zulufs_common::encode_compact(&resp)
        }
    }
}

/// Acquires or releases a short-lease cross-shard directory rename/cycle-check intent lock
/// (`b"DL/{dir_ino}"`, `ADR-0013`).
pub(crate) async fn apply_dir_rename_lock<K: KvEngine>(
    _fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: zulufs_common::DirRenameLockReq,
    ts_ms: u64,
) -> Result<Vec<u8>> {
    let key = encode_ino_key3(b"DL/", req.dir_ino);
    let existing = match kv.get(cfs.state_cf, &key).await? {
        Some(raw) => zulufs_common::decode_compact::<DirRenameLockRecord>(&raw).ok(),
        None => None,
    };
    match req.action {
        zulufs_common::DirRenameLockAction::Acquire { lease_ms } => {
            if let Some(lk) = existing
                && ts_ms < lk.expires_at_ms
                && lk.intent_id != req.intent_id
            {
                return Err(ZulufsError::Busy(format!(
                    "dir {:?} is locked by rename intent {}",
                    req.dir_ino, lk.intent_id
                )));
            }
            let clamped = lease_ms.clamp(1_000, 15_000);
            let rec = DirRenameLockRecord {
                intent_id: req.intent_id,
                expires_at_ms: ts_ms.saturating_add(clamped),
            };
            let raw = zulufs_common::encode_compact(&rec)?;
            batch.put(cfs.state_cf, &key, &raw);
        }
        zulufs_common::DirRenameLockAction::Release => {
            if existing.is_some_and(|lk| lk.intent_id == req.intent_id) {
                batch.delete(cfs.state_cf, &key);
            }
        }
        zulufs_common::DirRenameLockAction::Renew { lease_ms } => {
            match existing {
                Some(lk) if lk.intent_id == req.intent_id && ts_ms < lk.expires_at_ms => {}
                _ => {
                    return Err(ZulufsError::Busy(format!(
                        "dir {:?} rename lock for intent {} is missing, expired, or held by another intent",
                        req.dir_ino, req.intent_id
                    )));
                }
            }
            let clamped = lease_ms.clamp(1_000, 15_000);
            let rec = DirRenameLockRecord {
                intent_id: req.intent_id,
                expires_at_ms: ts_ms.saturating_add(clamped),
            };
            let raw = zulufs_common::encode_compact(&rec)?;
            batch.put(cfs.state_cf, &key, &raw);
        }
    }
    Ok(Vec::new())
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
    if let Some(existing_state) = kv
        .get(cfs.state_cf, &rename_dedup_key(true, intent_id))
        .await?
    {
        if existing_state.as_ref() == [2u8] {
            return Err(ZulufsError::StaleHandle(
                "cross-shard rename AuthorizeSrc fenced by prior abort".into(),
            ));
        }
        let resp = CrossShardRenameCommitResp { overwritten: None };
        return zulufs_common::encode_compact(&resp);
    }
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
    let src_dm = fsm
        .load_existing_parent_dir_meta(kv, cfs, src_parent)
        .await?;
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
    dir_lock_expires_at_ms: Option<u64>,
    guard: Option<(u32, Option<(InodeId, u32)>)>,
    ts_ms: u64,
    now_ns: i64,
) -> Result<Vec<u8>> {
    validate_name(&src_name)?;
    if let Some(existing_state) = kv
        .get(cfs.state_cf, &rename_dedup_key(true, intent_id))
        .await?
    {
        if existing_state.as_ref() == [2u8] {
            return Err(ZulufsError::StaleHandle(
                "cross-shard rename RemoveSrc fenced by prior abort".into(),
            ));
        }
        let resp = CrossShardRenameCommitResp { overwritten: None };
        return zulufs_common::encode_compact(&resp);
    }
    let mut sdm = fsm
        .load_existing_parent_dir_meta(kv, cfs, src_parent)
        .await?;
    let h16 = dir_name_hash16(src_name.as_bytes());
    validate_partition_writable(fsm.config().home_shard, &sdm, h16, ts_ms)?;
    if let Some(lock_exp_ms) = dir_lock_expires_at_ms {
        if ts_ms >= lock_exp_ms {
            return Err(ZulufsError::Busy(
                "cross-shard directory rename lock lease expired before RemoveSrc commit".into(),
            ));
        }
        if expected_inode != InodeId::ROOT && expected_inode.home_shard() == fsm.config().home_shard
        {
            let key = encode_ino_key3(b"DL/", expected_inode);
            let valid = match kv.get(cfs.state_cf, &key).await? {
                Some(raw) => zulufs_common::decode_compact::<DirRenameLockRecord>(&raw)
                    .is_ok_and(|lk| lk.intent_id == intent_id && ts_ms < lk.expires_at_ms),
                None => false,
            };
            if !valid {
                return Err(ZulufsError::Busy(format!(
                    "cross-shard directory rename lock for {expected_inode:?} intent {intent_id} is missing, expired, or held by another intent"
                )));
            }
        }
    }
    let auth_key = rename_src_auth_key(intent_id);
    // Note: `rec.expires_at_ms` is solely the sweep GC TTL (`mod.rs`); it is intentionally NOT
    // enforced here so post-commit `InstallDstChecked` roll-forward can always remove the source.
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
        sdm.local_dentry_count = sdm.local_dentry_count.saturating_sub(1);
        fsm.stage_dir_meta(cfs, batch, src_parent, &sdm)?;
        if src_parent.home_shard() == fsm.config().home_shard
            && let Some(mut sattr) = fsm.load_inode(kv, cfs, src_parent).await?
        {
            if cur.file_type == FileType::Directory {
                sattr.nlink = sattr.nlink.saturating_sub(1).max(2);
            }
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
    overwritten_dir_freeze: Option<zulufs_common::OverwrittenDirFreeze>,
    dir_lock_expires_at_ms: Option<u64>,
    guard: Option<InstallDstGuard>,
    ts_ms: u64,
    now_ns: i64,
) -> Result<Vec<u8>> {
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
        if existing_state.as_ref() == [3u8] {
            let resp = CrossShardRenameCommitResp {
                overwritten: Some(entry),
            };
            return zulufs_common::encode_compact(&resp);
        }
    }
    let self_shard = fsm.config().home_shard;
    let mut dst_dm = fsm
        .load_existing_parent_dir_meta(kv, cfs, dst_parent)
        .await?;
    let h16 = dir_name_hash16(dst_name.as_bytes());
    validate_partition_writable(self_shard, &dst_dm, h16, ts_ms)?;
    if let Some(lock_exp_ms) = dir_lock_expires_at_ms {
        if ts_ms >= lock_exp_ms {
            return Err(ZulufsError::Busy(
                "cross-shard directory rename lock lease expired before InstallDst commit".into(),
            ));
        }
        for ino in [dst_parent, entry.inode_id] {
            if ino == InodeId::ROOT || ino.home_shard() != self_shard {
                continue;
            }
            let key = encode_ino_key3(b"DL/", ino);
            let valid = match kv.get(cfs.state_cf, &key).await? {
                Some(raw) => zulufs_common::decode_compact::<DirRenameLockRecord>(&raw)
                    .is_ok_and(|lk| lk.intent_id == intent_id && ts_ms < lk.expires_at_ms),
                None => false,
            };
            if !valid {
                return Err(ZulufsError::Busy(format!(
                    "cross-shard directory rename lock for {ino:?} intent {intent_id} is missing, expired, or held by another intent"
                )));
            }
        }
    }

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
    if let Some(ref freeze) = overwritten_dir_freeze {
        match existing.as_ref() {
            Some(ov) if ov.inode_id == freeze.ov_ino => {}
            _ => {
                return Err(ZulufsError::StaleHandle(format!(
                    "{RENAME_OV_TARGET_MISMATCH_PREFIX} overwritten target changed concurrently"
                )));
            }
        }
    }
    let overwritten = if let Some(ov) = existing {
        if ov.inode_id == entry.inode_id {
            // Same-inode POSIX rename is a no-op: record `[3u8]` so coordinator, replay,
            // `AbortRenameInstall`, and sweep never delete the source hard link.
            batch.put(cfs.state_cf, &dkey, &[3u8]);
            let resp = CrossShardRenameCommitResp {
                overwritten: Some(ov),
            };
            return zulufs_common::encode_compact(&resp);
        }
        match (entry.file_type, ov.file_type) {
            (FileType::Directory, FileType::Directory) => {}
            (FileType::Directory, _) => return Err(ZulufsError::NotADirectory(dst_name)),
            (_, FileType::Directory) => return Err(ZulufsError::IsADirectory(dst_name)),
            _ => {}
        }
        if ov.file_type == FileType::Directory {
            let Some(freeze) = overwritten_dir_freeze else {
                return Err(ZulufsError::StaleHandle(format!(
                    "{RENAME_OV_TARGET_MISMATCH_PREFIX} target directory appeared concurrently without freeze"
                )));
            };
            if ov.inode_id != freeze.ov_ino {
                return Err(ZulufsError::StaleHandle(format!(
                    "{RENAME_OV_TARGET_MISMATCH_PREFIX} overwritten directory inode changed concurrently"
                )));
            }
            if freeze.partition_shards.is_empty() || freeze.expected_partitions.is_empty() {
                return Err(ZulufsError::InvalidArgument(
                    "overwritten directory freeze metadata must include non-empty partition table"
                        .into(),
                ));
            }
            if ts_ms >= freeze.freeze_expires_at_ms {
                return Err(ZulufsError::Busy(
                    "cross-shard rename target directory freeze lease expired before Raft commit"
                        .into(),
                ));
            }
            if ov.inode_id.home_shard() == self_shard {
                if kv
                    .get(cfs.state_cf, &encode_ino_key(b"W/", ov.inode_id))
                    .await?
                    .is_some()
                {
                    return Err(ZulufsError::Busy(
                        "overwritten directory has an unretired split intent".into(),
                    ));
                }
                let ov_dm = fsm
                    .load_dir_meta(kv, cfs, ov.inode_id)
                    .await?
                    .ok_or_else(|| {
                        ZulufsError::StaleHandle(format!(
                            "{RENAME_OV_TARGET_MISMATCH_PREFIX} overwritten directory metadata missing"
                        ))
                    })?;
                if (ov_dm.frozen_subrange.is_some() && ts_ms < ov_dm.freeze_lease_expires_ms)
                    || ov_dm.installing_subrange.is_some()
                    || ov_dm.staging_partition.is_some()
                {
                    return Err(ZulufsError::Busy(
                        "overwritten directory has an active partition split or installation"
                            .into(),
                    ));
                }
                if !ov_dm.deleting || ts_ms >= ov_dm.freeze_lease_expires_ms {
                    return Err(ZulufsError::Busy(
                        "overwritten directory is not actively frozen for deletion".into(),
                    ));
                }
                if ov_dm.partitions != freeze.expected_partitions {
                    let exp_max = freeze
                        .expected_partitions
                        .iter()
                        .map(|p| p.partition_epoch)
                        .max()
                        .unwrap_or(0);
                    return Err(ZulufsError::StaleDirPartitionEpoch {
                        expected: ov_dm.max_partition_epoch().max(exp_max).saturating_add(1),
                        actual: exp_max,
                    });
                }
                if ov_dm.local_dentry_count > 0 {
                    return Err(ZulufsError::DirectoryNotEmpty(dst_name));
                }
            } else if freeze.partition_shards.contains(&self_shard) {
                if kv
                    .get(cfs.state_cf, &encode_ino_key(b"W/", ov.inode_id))
                    .await?
                    .is_some()
                {
                    return Err(ZulufsError::Busy(
                        "overwritten directory partition has an unretired split intent".into(),
                    ));
                }
                let local_ov_dm =
                    fsm.load_dir_meta(kv, cfs, ov.inode_id)
                        .await?
                        .ok_or_else(|| {
                            ZulufsError::Busy(
                                "overwritten directory partition metadata missing".into(),
                            )
                        })?;
                if (local_ov_dm.frozen_subrange.is_some()
                    && ts_ms < local_ov_dm.freeze_lease_expires_ms)
                    || local_ov_dm.installing_subrange.is_some()
                    || local_ov_dm.staging_partition.is_some()
                {
                    return Err(ZulufsError::Busy(
                        "overwritten directory partition has an active partition split or installation"
                            .into(),
                    ));
                }
                if local_ov_dm.local_dentry_count > 0 {
                    return Err(ZulufsError::DirectoryNotEmpty(dst_name));
                }
                if !local_ov_dm.deleting || ts_ms >= local_ov_dm.freeze_lease_expires_ms {
                    return Err(ZulufsError::Busy(
                        "overwritten directory partition is not actively frozen".into(),
                    ));
                }
                let mut expected_self: Vec<DirectoryPartitionRange> = freeze
                    .expected_partitions
                    .iter()
                    .copied()
                    .filter(|p| p.owner_shard == self_shard)
                    .collect();
                expected_self.sort_by_key(|p| p.start_hash);
                let mut actual_self: Vec<DirectoryPartitionRange> = local_ov_dm
                    .partitions
                    .iter()
                    .copied()
                    .filter(|p| p.owner_shard == self_shard)
                    .collect();
                actual_self.sort_by_key(|p| p.start_hash);
                if expected_self != actual_self {
                    let exp_max = freeze
                        .expected_partitions
                        .iter()
                        .map(|p| p.partition_epoch)
                        .max()
                        .unwrap_or(0);
                    return Err(ZulufsError::StaleDirPartitionEpoch {
                        expected: local_ov_dm
                            .max_partition_epoch()
                            .max(exp_max)
                            .saturating_add(1),
                        actual: exp_max,
                    });
                }
            }

            let mut counters = fsm.load_counters(kv, cfs).await?;
            let mut quota_cache = QuotaBatchCache::default();
            let mut drop_targets = freeze.partition_shards;
            let ov_home = ov.inode_id.home_shard();
            if !drop_targets.contains(&ov_home) {
                drop_targets.push(ov_home);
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
                        ov.inode_id,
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
                            dir_ino: ov.inode_id,
                        },
                    )?;
                }
            }
            fsm.stage_counters(cfs, batch, &counters)?;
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
                let is_orphan = retire_unlinked_inode(fsm, kv, cfs, batch, &ov_attr).await?;
                if is_orphan {
                    fsm.stage_inode(cfs, batch, &ov_attr)?;
                } else {
                    let qroot = ov_attr.quota_root_ino.take();
                    fsm.stage_inode(cfs, batch, &ov_attr)?;
                    let retired_bytes = retire_inode_quota_bytes(kv, cfs, batch, &ov_attr).await?;
                    let mut counters = fsm.load_counters(kv, cfs).await?;
                    check_and_charge_quota(
                        fsm,
                        kv,
                        cfs,
                        batch,
                        &mut counters,
                        qroot,
                        retired_bytes,
                        -1,
                    )
                    .await?;
                    fsm.stage_counters(cfs, batch, &counters)?;
                }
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
    if dst_parent.home_shard() == self_shard
        && let Some(mut pattr) = fsm.load_inode(kv, cfs, dst_parent).await?
    {
        if entry.file_type == FileType::Directory && overwritten.is_none() {
            pattr.nlink = pattr.nlink.saturating_add(1);
        }
        pattr.mtime_ns = now_ns;
        pattr.ctime_ns = now_ns;
        fsm.stage_inode(cfs, batch, &pattr)?;
    }
    mark_rename_dedup_done(cfs, batch, false, intent_id);

    let resp = CrossShardRenameCommitResp { overwritten };
    zulufs_common::encode_compact(&resp)
}
