//! M5 Enterprise FSM transitions: durable `CrossShardOutbox` (`b"U/"`), Raft idempotency dedup
//! (`b"V/"`), Directory Quotas (`b"K/"`, `EDQUOT`), and Delayed Trash (`b"H/"`, `--trash-hours`).
//!
//! Strictly avoids single-byte key prefix `b'S'` (`CHUNK_STRIPE_KEY_TAG`).

use std::collections::HashMap;

use bytes::Bytes;
use zulufs_common::{
    ApplyOutboxOpReq, CrossShardOutboxItem, CrossShardOutboxOp, DirEntry, DirQuota, FileType,
    HomeShardId, InodeAttr, InodeId, PurgeTrashReq, PurgeTrashResp, RestoreTrashReq, Result,
    SetDirQuotaReq, TrashRecord, ZulufsError, dir_name_hash16,
};
use zulufs_kv::{DirIndexStore, KvEngine, KvWriteBatch};

use crate::namespace::dir_partition::validate_partition_writable;
use crate::namespace::fsm::NamespaceFsm;
use crate::namespace::fsm_leases::retire_unlinked_inode;
use crate::namespace::types::*;
use crate::raft_adaptor::GroupCfHandles;

/// Marks `op_id` executed in `b"V/{op_id_be8}"` so re-delivered outbox operations are no-ops.
pub(crate) fn mark_dedup_done<B: KvWriteBatch>(cfs: GroupCfHandles, batch: &mut B, op_id: u64) {
    batch.put(cfs.state_cf, &encode_u64_key(b"V/", op_id), &[1u8]);
}

/// Builds a disjoint rename-action dedup key (`b"NI/{id}"` for `InstallDst`, `b"NR/{id}"` for
/// `RemoveSrc`) without bit-shifting `intent_id` (`R2 P0-2`).
pub(crate) fn rename_dedup_key(is_remove_src: bool, intent_id: u64) -> [u8; 11] {
    let mut key = [0u8; 11];
    key[0..3].copy_from_slice(if is_remove_src { b"NR/" } else { b"NI/" });
    key[3..11].copy_from_slice(&intent_id.to_be_bytes());
    key
}

/// Builds a source-side cross-shard rename authorization key (`b"NA/{intent_id_be8}"`).
pub(crate) fn rename_src_auth_key(intent_id: u64) -> [u8; 11] {
    let mut key = [0u8; 11];
    key[0..3].copy_from_slice(b"NA/");
    key[3..11].copy_from_slice(&intent_id.to_be_bytes());
    key
}

/// Marks a cross-shard rename action executed in `b"N/I/"` or `b"N/R/"` (`R2 P0-2`).
pub(crate) fn mark_rename_dedup_done<B: KvWriteBatch>(
    cfs: GroupCfHandles,
    batch: &mut B,
    is_remove_src: bool,
    intent_id: u64,
) {
    batch.put(
        cfs.state_cf,
        &rename_dedup_key(is_remove_src, intent_id),
        &[1u8],
    );
}

/// Mints a globally unique `(source_shard << 48) | seq` cross-shard `op_id` (`R1 P0-5`).
#[inline]
pub(crate) fn make_scoped_op_id(source_shard: HomeShardId, seq: u64) -> u64 {
    (u64::from(source_shard.0) << 48) | (seq & 0x0000_FFFF_FFFF_FFFF)
}

/// Allocates a globally unique shard-scoped `op_id` and stages a durable `CrossShardOutboxItem`
/// at `b"U/{op_id}"` (`R1 P0-5`).
pub(crate) fn stage_outbox_item<B: KvWriteBatch>(
    source_shard: HomeShardId,
    cfs: GroupCfHandles,
    batch: &mut B,
    counters: &mut NamespaceCounters,
    target_shard: HomeShardId,
    op: CrossShardOutboxOp,
) -> Result<u64> {
    let seq = counters.next_outbox_op_id;
    counters.next_outbox_op_id = counters.next_outbox_op_id.saturating_add(1);
    let op_id = make_scoped_op_id(source_shard, seq);
    let item = CrossShardOutboxItem {
        op_id,
        target_shard,
        op,
    };
    let raw = zulufs_common::encode_compact(&item)?;
    batch.put(cfs.state_cf, &encode_u64_key(b"U/", op_id), &raw);
    Ok(op_id)
}

pub(crate) async fn load_dir_quota<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    quota_root_ino: InodeId,
) -> Result<Option<DirQuota>> {
    match kv
        .get(cfs.state_cf, &encode_ino_key(b"K/", quota_root_ino))
        .await?
    {
        Some(raw) => Ok(Some(zulufs_common::decode_compact(&raw)?)),
        None => Ok(None),
    }
}

pub(crate) fn stage_dir_quota<B: KvWriteBatch>(
    cfs: GroupCfHandles,
    batch: &mut B,
    quota: &DirQuota,
) -> Result<()> {
    let raw = zulufs_common::encode_compact(quota)?;
    batch.put(
        cfs.state_cf,
        &encode_ino_key(b"K/", quota.quota_root_ino),
        &raw,
    );
    Ok(())
}

/// Returns the `DirQuota` byte credit for retiring an `nlink == 0` inode: regular files credit
/// `-attr.size`, while symlinks/directories (charged `0` bytes on creation) credit `0` (`R7 P1`).
#[inline]
pub(crate) fn retired_quota_bytes(attr: &InodeAttr) -> i64 {
    if attr.file_type == FileType::Regular {
        -(attr.size as i64)
    } else {
        0
    }
}

/// Checks & charges `(delta_bytes, delta_inodes)` against `quota_root_ino` when local to this shard
/// (returning `ZulufsError::QuotaExceeded` -> `EDQUOT`), or enqueues `CrossShardOutboxOp::AdjustQuota`
/// when `quota_root_ino` resides on a remote shard.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn check_and_charge_quota<K: KvEngine>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    counters: &mut NamespaceCounters,
    quota_root_ino: Option<InodeId>,
    delta_bytes: i64,
    delta_inodes: i64,
) -> Result<()> {
    let mut quota_cache = HashMap::new();
    check_and_charge_quota_cached(
        fsm,
        kv,
        cfs,
        batch,
        counters,
        &mut quota_cache,
        quota_root_ino,
        delta_bytes,
        delta_inodes,
    )
    .await
}

/// Cached variant of [`check_and_charge_quota`] preserving in-batch `DirQuota` mutations across
/// multiple updates within a single `KvWriteBatch` (`R2 P0-3`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn check_and_charge_quota_cached<K: KvEngine>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    counters: &mut NamespaceCounters,
    quota_cache: &mut HashMap<InodeId, Option<DirQuota>>,
    quota_root_ino: Option<InodeId>,
    delta_bytes: i64,
    delta_inodes: i64,
) -> Result<()> {
    let Some(qroot) = quota_root_ino else {
        return Ok(());
    };
    if qroot.home_shard() != fsm.config().home_shard {
        if delta_bytes != 0 || delta_inodes != 0 {
            stage_outbox_item(
                fsm.config().home_shard,
                cfs,
                batch,
                counters,
                qroot.home_shard(),
                CrossShardOutboxOp::AdjustQuota {
                    quota_root_ino: qroot,
                    delta_bytes,
                    delta_inodes,
                },
            )?;
        }
        return Ok(());
    }
    if let std::collections::hash_map::Entry::Vacant(e) = quota_cache.entry(qroot) {
        let loaded = load_dir_quota(kv, cfs, qroot).await?;
        e.insert(loaded);
    }
    let Some(quota) = quota_cache.get_mut(&qroot).and_then(Option::as_mut) else {
        return Ok(());
    };
    let next_bytes = if delta_bytes >= 0 {
        quota.used_bytes.saturating_add(delta_bytes as u64)
    } else {
        quota.used_bytes.saturating_sub(delta_bytes.unsigned_abs())
    };
    let next_inodes = if delta_inodes >= 0 {
        quota.used_inodes.saturating_add(delta_inodes as u64)
    } else {
        quota
            .used_inodes
            .saturating_sub(delta_inodes.unsigned_abs())
    };

    if delta_bytes > 0 && quota.max_bytes > 0 && next_bytes > quota.max_bytes {
        return Err(ZulufsError::QuotaExceeded(format!(
            "dir quota {:?} bytes exceeded: {next_bytes} > {}",
            qroot, quota.max_bytes
        )));
    }
    if delta_inodes > 0 && quota.max_inodes > 0 && next_inodes > quota.max_inodes {
        return Err(ZulufsError::QuotaExceeded(format!(
            "dir quota {:?} inodes exceeded: {next_inodes} > {}",
            qroot, quota.max_inodes
        )));
    }
    quota.used_bytes = next_bytes;
    quota.used_inodes = next_inodes;
    stage_dir_quota(cfs, batch, quota)
}

/// Applies `SetDirQuota` on `req.dir_ino.home_shard()`, attaching `quota_root_ino` to `DirMeta`
/// and `InodeAttr`.
pub(crate) async fn apply_set_dir_quota<K: KvEngine>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: SetDirQuotaReq,
) -> Result<Vec<u8>> {
    let mut attr = fsm
        .load_inode(kv, cfs, req.dir_ino)
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(format!("dir {:?} not found", req.dir_ino)))?;
    if attr.file_type != FileType::Directory {
        return Err(ZulufsError::NotADirectory(format!("{:?}", req.dir_ino)));
    }
    let mut quota = load_dir_quota(kv, cfs, req.dir_ino)
        .await?
        .unwrap_or(DirQuota {
            quota_root_ino: req.dir_ino,
            max_bytes: req.max_bytes,
            max_inodes: req.max_inodes,
            used_bytes: 0,
            used_inodes: 0,
        });
    quota.max_bytes = req.max_bytes;
    quota.max_inodes = req.max_inodes;
    stage_dir_quota(cfs, batch, &quota)?;

    attr.quota_root_ino = Some(req.dir_ino);
    fsm.stage_inode(cfs, batch, &attr)?;
    if let Some(mut dm) = fsm.load_dir_meta(kv, cfs, req.dir_ino).await? {
        dm.quota_root_ino = Some(req.dir_ino);
        fsm.stage_dir_meta(cfs, batch, req.dir_ino, &dm)?;
    }
    zulufs_common::encode_compact(&quota)
}

/// Executes an idempotent `CrossShardOutboxItem` on this shard (deduped via `b"V/{op_id}"`).
pub(crate) async fn apply_outbox_op<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: ApplyOutboxOpReq,
    now_ns: i64,
) -> Result<Vec<u8>> {
    let op_id = req.item.op_id;
    if kv
        .get(cfs.state_cf, &encode_u64_key(b"V/", op_id))
        .await?
        .is_some()
    {
        return Ok(Vec::new());
    }

    match req.item.op {
        CrossShardOutboxOp::DecrementNlink {
            inode_id,
            quota_root_ino,
        } => {
            if let Some(mut attr) = fsm.load_inode(kv, cfs, inode_id).await? {
                attr.nlink = attr.nlink.saturating_sub(1);
                attr.ctime_ns = now_ns;
                if attr.nlink == 0 {
                    let qroot = attr.quota_root_ino.take().or(quota_root_ino);
                    fsm.stage_inode(cfs, batch, &attr)?;
                    retire_unlinked_inode(fsm, kv, cfs, batch, &attr).await?;
                    let mut counters = fsm.load_counters(kv, cfs).await?;
                    check_and_charge_quota(
                        fsm,
                        kv,
                        cfs,
                        batch,
                        &mut counters,
                        qroot,
                        retired_quota_bytes(&attr),
                        -1,
                    )
                    .await?;
                    fsm.stage_counters(cfs, batch, &counters)?;
                } else {
                    fsm.stage_inode(cfs, batch, &attr)?;
                }
            }
        }
        CrossShardOutboxOp::IncrementNlink { inode_id } => {
            if let Some(mut attr) = fsm.load_inode(kv, cfs, inode_id).await? {
                attr.nlink = attr.nlink.saturating_add(1);
                attr.ctime_ns = now_ns;
                fsm.stage_inode(cfs, batch, &attr)?;
            }
        }
        CrossShardOutboxOp::UpdateDirParent {
            dir_ino,
            new_parent,
        } => {
            if let Some(mut dm) = fsm.load_dir_meta(kv, cfs, dir_ino).await? {
                dm.parent_ino = new_parent;
                fsm.stage_dir_meta(cfs, batch, dir_ino, &dm)?;
            }
        }
        CrossShardOutboxOp::UpdateDirPartitionTable {
            dir_ino,
            old_range_start,
            old_range_end,
            new_left,
            new_right,
        } => {
            if let Some(mut dm) = fsm.load_dir_meta(kv, cfs, dir_ino).await? {
                // Remove old range AND any matching new_left/new_right already installed when
                // `dest_shard == dir_ino.home_shard()` (`R1 P0-6`).
                dm.partitions.retain(|p| {
                    !(p.start_hash == old_range_start && p.end_hash == old_range_end)
                        && !(p.start_hash == new_left.start_hash && p.end_hash == new_left.end_hash)
                        && !(p.start_hash == new_right.start_hash
                            && p.end_hash == new_right.end_hash)
                });
                dm.partitions.push(new_left);
                dm.partitions.push(new_right);
                dm.partitions.sort_by_key(|p| p.start_hash);
                fsm.stage_dir_meta(cfs, batch, dir_ino, &dm)?;
            }
        }
        CrossShardOutboxOp::DropEmptyPartition { dir_ino } => {
            batch.delete(cfs.state_cf, &encode_ino_key(b"I/", dir_ino));
            batch.delete(cfs.state_cf, &encode_ino_key(b"D/", dir_ino));
            batch.delete(cfs.state_cf, &encode_ino_key(b"O/", dir_ino));
            batch.delete(cfs.state_cf, &encode_ino_key(b"L/", dir_ino));
            batch.delete(
                cfs.state_cf,
                &encode_ino_key(PREFIX_DIR_OWNER_MODE, dir_ino),
            );
        }
        CrossShardOutboxOp::AdjustQuota {
            quota_root_ino,
            delta_bytes,
            delta_inodes,
        } => {
            if let Some(mut quota) = load_dir_quota(kv, cfs, quota_root_ino).await? {
                quota.used_bytes = if delta_bytes >= 0 {
                    quota.used_bytes.saturating_add(delta_bytes as u64)
                } else {
                    quota.used_bytes.saturating_sub(delta_bytes.unsigned_abs())
                };
                quota.used_inodes = if delta_inodes >= 0 {
                    quota.used_inodes.saturating_add(delta_inodes as u64)
                } else {
                    quota
                        .used_inodes
                        .saturating_sub(delta_inodes.unsigned_abs())
                };
                stage_dir_quota(cfs, batch, &quota)?;
            }
        }
        CrossShardOutboxOp::SetPartitionQuotaRoot {
            dir_ino,
            quota_root_ino,
        } => {
            if let Some(mut dm) = fsm.load_dir_meta(kv, cfs, dir_ino).await? {
                dm.quota_root_ino = quota_root_ino;
                fsm.stage_dir_meta(cfs, batch, dir_ino, &dm)?;
            }
        }
    }

    mark_dedup_done(cfs, batch, op_id);
    Ok(Vec::new())
}

/// Stages a delayed-trash move (`--trash-hours > 0`) at `b"H/{op_id}"` preserving the inode's
/// `nlink` until restored or expired/purged.
pub(crate) fn stage_trash_move<B: KvWriteBatch>(
    cfs: GroupCfHandles,
    batch: &mut B,
    counters: &mut NamespaceCounters,
    entry: &DirEntry,
    original_parent: InodeId,
    original_name: &str,
    expires_at_ms: u64,
) -> Result<TrashRecord> {
    let op_id = counters.next_outbox_op_id;
    counters.next_outbox_op_id = counters.next_outbox_op_id.saturating_add(1);
    let trash_name = format!("{expires_at_ms}_{op_id}_{original_name}");
    let rec = TrashRecord {
        op_id,
        inode_id: entry.inode_id,
        file_type: entry.file_type,
        original_parent,
        original_name: original_name.to_owned(),
        trash_name,
        expires_at_ms,
    };
    let raw = zulufs_common::encode_compact(&rec)?;
    batch.put(cfs.state_cf, &encode_u64_key(b"H/", op_id), &raw);
    Ok(rec)
}

/// Restores a trashed entry back into its original parent directory (`R1 P1-3` writable check).
pub(crate) async fn apply_restore_trash<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: RestoreTrashReq,
    ts_ms: u64,
) -> Result<Vec<u8>> {
    let key = encode_u64_key(b"H/", req.op_id);
    let raw = kv
        .get(cfs.state_cf, &key)
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(format!("trash item {} not found", req.op_id)))?;
    let rec: TrashRecord = zulufs_common::decode_compact(&raw)?;

    let h16 = dir_name_hash16(rec.original_name.as_bytes());
    let mut dm = fsm
        .load_dir_meta(kv, cfs, rec.original_parent)
        .await?
        .ok_or_else(|| {
            ZulufsError::EntryNotFound(format!(
                "original parent dir {:?} no longer exists on this shard",
                rec.original_parent
            ))
        })?;
    validate_partition_writable(fsm.config().home_shard, &dm, h16, ts_ms)?;
    if kv
        .get_dentry(
            cfs.dir_cf,
            rec.original_parent,
            h16,
            rec.original_name.as_bytes(),
        )
        .await?
        .is_some()
    {
        return Err(ZulufsError::AlreadyExists(rec.original_name));
    }
    let dentry = DirEntry {
        inode_id: rec.inode_id,
        file_type: rec.file_type,
        name: Bytes::from(rec.original_name.clone()),
    };
    fsm.stage_dentry(cfs, batch, rec.original_parent, &rec.original_name, &dentry);
    dm.local_dentry_count = dm.local_dentry_count.saturating_add(1);
    fsm.stage_dir_meta(cfs, batch, rec.original_parent, &dm)?;
    batch.delete(cfs.state_cf, &key);
    zulufs_common::encode_compact(&rec)
}

/// Purges either a specific `op_id` or all expired trash items (`expires_at_ms <= ts_ms`),
/// decrementing `nlink` (locally or via `CrossShardOutbox`) and retiring unlinked inodes cleanly!
pub(crate) async fn apply_purge_trash<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: PurgeTrashReq,
    ts_ms: u64,
    now_ns: i64,
) -> Result<Vec<u8>> {
    let mut to_purge: Vec<TrashRecord> = Vec::new();
    if let Some(op_id) = req.op_id {
        let key = encode_u64_key(b"H/", op_id);
        if let Some(raw) = kv.get(cfs.state_cf, &key).await? {
            let rec: TrashRecord = zulufs_common::decode_compact(&raw)?;
            to_purge.push(rec);
        }
    } else {
        for (_k, v) in kv.scan_prefix(cfs.state_cf, PREFIX_TRASH).await? {
            if let Ok(rec) = zulufs_common::decode_compact::<TrashRecord>(&v)
                && ts_ms >= rec.expires_at_ms
            {
                to_purge.push(rec);
            }
        }
    }

    let mut counters = fsm.load_counters(kv, cfs).await?;
    let mut inode_cache: HashMap<InodeId, Option<InodeAttr>> = HashMap::new();
    let mut quota_cache: HashMap<InodeId, Option<DirQuota>> = HashMap::new();
    let mut purged = 0u64;
    for rec in to_purge {
        batch.delete(cfs.state_cf, &encode_u64_key(b"H/", rec.op_id));
        if rec.inode_id.home_shard() == fsm.config().home_shard {
            if let std::collections::hash_map::Entry::Vacant(e) = inode_cache.entry(rec.inode_id) {
                let loaded = fsm.load_inode(kv, cfs, rec.inode_id).await?;
                e.insert(loaded);
            }
            if let Some(attr) = inode_cache.get_mut(&rec.inode_id).and_then(Option::as_mut) {
                attr.nlink = attr.nlink.saturating_sub(1);
                attr.ctime_ns = now_ns;
                if attr.nlink == 0 {
                    let qroot = attr.quota_root_ino.take();
                    fsm.stage_inode(cfs, batch, attr)?;
                    retire_unlinked_inode(fsm, kv, cfs, batch, attr).await?;
                    check_and_charge_quota_cached(
                        fsm,
                        kv,
                        cfs,
                        batch,
                        &mut counters,
                        &mut quota_cache,
                        qroot,
                        retired_quota_bytes(attr),
                        -1,
                    )
                    .await?;
                } else {
                    fsm.stage_inode(cfs, batch, attr)?;
                }
            }
        } else {
            stage_outbox_item(
                fsm.config().home_shard,
                cfs,
                batch,
                &mut counters,
                rec.inode_id.home_shard(),
                CrossShardOutboxOp::DecrementNlink {
                    inode_id: rec.inode_id,
                    quota_root_ino: None,
                },
            )?;
        }
        purged = purged.saturating_add(1);
    }
    fsm.stage_counters(cfs, batch, &counters)?;
    let resp = PurgeTrashResp { purged };
    zulufs_common::encode_compact(&resp)
}
