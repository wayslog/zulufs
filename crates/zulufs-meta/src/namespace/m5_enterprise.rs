//! M5 Enterprise FSM transitions: durable `Cross-Shard Outbox` (`b"U/"`), watermark-pruned Raft
//! idempotency dedup (`b"V/"`, `b"VW/"`), Directory Quotas & adaptive `Quota Grant` batching
//! (`b"K/"`, `b"KL/"`, `b"KQ/"`, `EDQUOT`, `ADR-0016`), and timestamp-indexed `Trash Entry`
//! retention + quota-pressure FIFO eviction (`b"H/"`, `b"HE/"`, `--trash-hours`, `ADR-0016`).
//!
//! Strictly avoids single-byte key prefix `b'S'` (`CHUNK_STRIPE_KEY_TAG`).

use std::collections::HashMap;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use zulufs_common::{
    AcquireQuotaGrantReq, AcquireQuotaGrantResp, ApplyOutboxOpReq, CrossShardOutboxItem,
    CrossShardOutboxOp, DirEntry, DirQuota, FileType, HomeShardId, InodeAttr, InodeId,
    InstallPartitionEntriesReq, OutboxAckWatermark, PruneOutboxDedupReq, PruneOutboxDedupResp,
    PurgeTrashReq, PurgeTrashResp, RecallQuotaGrantReq, RecallQuotaGrantResp, RestoreTrashReq,
    Result, SetDirQuotaReq, TrashRecord, ZulufsError, dir_name_hash16,
};
use zulufs_kv::{DirIndexStore, KvEngine, KvWriteBatch};

use crate::namespace::dir_partition::{
    apply_install_partition_entries_inner, merge_u16_ranges, subtract_u16_range,
    validate_partition_writable,
};
use crate::namespace::fsm::{NamespaceFsm, PendingTrashIndexOp};
use crate::namespace::fsm_leases::retire_unlinked_inode;
use crate::namespace::types::*;
use crate::raft_adaptor::GroupCfHandles;

pub(crate) const QUOTA_GRANT_NEEDED_PREFIX: &str = "QUOTA_GRANT_NEEDED:";

/// Per-`KvWriteBatch` quota/grant state cache preserving intra-batch consistency and cumulative
/// batch deficit accounting across multi-inode commands (`ReportSessionState`, `SealAndAtomicRename`).
#[derive(Default)]
pub(crate) struct QuotaBatchCache {
    pub quotas: HashMap<InodeId, Option<DirQuota>>,
    pub initial_home_used: HashMap<InodeId, (u64, u64)>,
    pub grants: HashMap<InodeId, QuotaGrantRecord>,
    pub initial_grant_avail: HashMap<InodeId, (u64, u64)>,
}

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

/// Marks a cross-shard rename action executed in `b"NI/"` or `b"NR/"` (`R2 P0-2`).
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

/// Builds a disjoint cross-shard `InsertLink` / `AbortLink` dedup & fence key (`b"NL/{intent_id}"`).
pub(crate) fn link_dedup_key(intent_id: u64) -> [u8; 11] {
    encode_u64_key3(b"NL/", intent_id)
}

/// Mints a globally unique `(source_shard << 48) | seq` cross-shard `op_id` (`R1 P0-5`).
#[inline]
pub(crate) fn make_scoped_op_id(source_shard: HomeShardId, seq: u64) -> u64 {
    (u64::from(source_shard.0) << 48) | (seq & 0x0000_FFFF_FFFF_FFFF)
}

/// Decodes `op_id` into `(sender_shard, is_saga, seq_47bit)`.
#[inline]
pub(crate) fn decode_scoped_op_id(op_id: u64) -> (HomeShardId, bool, u64) {
    let shard = HomeShardId((op_id >> 48) as u16);
    let is_saga = ((op_id >> 47) & 1) == 1;
    let seq = op_id & 0x0000_7FFF_FFFF_FFFF;
    (shard, is_saga, seq)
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

pub(crate) async fn load_dedup_watermark<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    sender_shard: HomeShardId,
) -> Result<OutboxDedupWatermarkRecord> {
    match kv
        .get(cfs.state_cf, &encode_shard_watermark_key(sender_shard))
        .await?
    {
        Some(raw) => zulufs_common::decode_compact(&raw),
        None => Ok(OutboxDedupWatermarkRecord::default()),
    }
}

pub(crate) fn stage_dedup_watermark<B: KvWriteBatch>(
    cfs: GroupCfHandles,
    batch: &mut B,
    sender_shard: HomeShardId,
    wm: &OutboxDedupWatermarkRecord,
) -> Result<()> {
    let raw = zulufs_common::encode_compact(wm)?;
    batch.put(
        cfs.state_cf,
        &encode_shard_watermark_key(sender_shard),
        &raw,
    );
    Ok(())
}

pub(crate) const MAX_SCOPED_OP_SEQ: u64 = 0x0000_7FFF_FFFF_FFFF;

fn validate_outbox_ack_watermark(wm: OutboxAckWatermark) -> Result<()> {
    if wm.acked_outbox_seq > MAX_SCOPED_OP_SEQ || wm.acked_saga_seq > MAX_SCOPED_OP_SEQ {
        return Err(ZulufsError::InvalidArgument(format!(
            "outbox ack watermark exceeds 47-bit sequence bound ({MAX_SCOPED_OP_SEQ}): outbox={}, saga={}",
            wm.acked_outbox_seq, wm.acked_saga_seq
        )));
    }
    Ok(())
}

/// Monotonically advances `b"VW/{sender_shard}"` bounded by receiver-observed `(max_seen_outbox_seq,
/// max_seen_saga_seq)` and prunes all acknowledged `b"V/{op_id}"` keys whose sequence `<= watermark`
/// (`ADR-0016`).
pub(crate) async fn prune_dedup_up_to_watermark_with_wm<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    wm: &mut OutboxDedupWatermarkRecord,
    incoming: OutboxAckWatermark,
    force_stage_wm: bool,
) -> Result<u64> {
    validate_outbox_ack_watermark(incoming)?;
    let bounded_outbox = incoming.acked_outbox_seq.min(wm.max_seen_outbox_seq);
    let bounded_saga = incoming.acked_saga_seq.min(wm.max_seen_saga_seq);
    let next_outbox = wm.acked_outbox_seq.max(bounded_outbox);
    let next_saga = wm.acked_saga_seq.max(bounded_saga);
    if next_outbox == wm.acked_outbox_seq && next_saga == wm.acked_saga_seq {
        if force_stage_wm {
            stage_dedup_watermark(cfs, batch, incoming.sender_shard, wm)?;
        }
        return Ok(0);
    }
    let sender_prefix = encode_outbox_dedup_sender_prefix(incoming.sender_shard);
    let mut pruned = 0u64;
    for (k, _v) in kv.scan_prefix(cfs.state_cf, &sender_prefix).await? {
        if k.len() == 10 {
            let op_id = u64::from_be_bytes(k[2..10].try_into().expect("8"));
            let (_sh, is_saga, seq) = decode_scoped_op_id(op_id);
            let is_acked = if is_saga {
                seq <= next_saga
            } else {
                seq <= next_outbox
            };
            if is_acked {
                batch.delete(cfs.state_cf, &k);
                pruned = pruned.saturating_add(1);
            }
        }
    }
    wm.acked_outbox_seq = next_outbox;
    wm.acked_saga_seq = next_saga;
    stage_dedup_watermark(cfs, batch, incoming.sender_shard, wm)?;
    Ok(pruned)
}

pub(crate) async fn prune_dedup_up_to_watermark<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    incoming: OutboxAckWatermark,
) -> Result<(OutboxDedupWatermarkRecord, u64)> {
    let mut wm = load_dedup_watermark(kv, cfs, incoming.sender_shard).await?;
    let pruned =
        prune_dedup_up_to_watermark_with_wm(kv, cfs, batch, &mut wm, incoming, false).await?;
    Ok((wm, pruned))
}

pub(crate) async fn apply_prune_outbox_dedup<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: PruneOutboxDedupReq,
) -> Result<Vec<u8>> {
    let (_wm, pruned_count) = prune_dedup_up_to_watermark(kv, cfs, batch, req.watermark).await?;
    let resp = PruneOutboxDedupResp { pruned_count };
    zulufs_common::encode_compact(&resp)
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

pub(crate) async fn load_quota_ledger<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    quota_root_ino: InodeId,
) -> Result<QuotaRootLedger> {
    match kv
        .get(cfs.state_cf, &encode_ino_key3(b"KL/", quota_root_ino))
        .await?
    {
        Some(raw) => zulufs_common::decode_compact(&raw),
        None => Ok(QuotaRootLedger {
            quota_epoch: 1,
            ..QuotaRootLedger::default()
        }),
    }
}

pub(crate) fn stage_quota_ledger<B: KvWriteBatch>(
    cfs: GroupCfHandles,
    batch: &mut B,
    quota_root_ino: InodeId,
    ledger: &QuotaRootLedger,
) -> Result<()> {
    let raw = zulufs_common::encode_compact(ledger)?;
    batch.put(cfs.state_cf, &encode_ino_key3(b"KL/", quota_root_ino), &raw);
    Ok(())
}

pub(crate) async fn load_quota_grant<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    quota_root_ino: InodeId,
) -> Result<QuotaGrantRecord> {
    match kv
        .get(cfs.state_cf, &encode_ino_key3(b"KQ/", quota_root_ino))
        .await?
    {
        Some(raw) => zulufs_common::decode_compact(&raw),
        None => Ok(QuotaGrantRecord {
            quota_root_ino,
            ..QuotaGrantRecord::default()
        }),
    }
}

pub(crate) fn stage_quota_grant<B: KvWriteBatch>(
    cfs: GroupCfHandles,
    batch: &mut B,
    grant: &QuotaGrantRecord,
) -> Result<()> {
    let raw = zulufs_common::encode_compact(grant)?;
    batch.put(
        cfs.state_cf,
        &encode_ino_key3(b"KQ/", grant.quota_root_ino),
        &raw,
    );
    Ok(())
}

pub(crate) async fn load_aborted_split_epochs<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    dir_ino: InodeId,
) -> Result<Vec<(u16, u16, u64)>> {
    match kv
        .get(cfs.state_cf, &encode_ino_key3(b"DA/", dir_ino))
        .await?
    {
        Some(raw) => Ok(zulufs_common::decode_compact(&raw).unwrap_or_default()),
        None => Ok(Vec::new()),
    }
}

pub(crate) fn stage_aborted_split_epochs<B: KvWriteBatch>(
    cfs: GroupCfHandles,
    batch: &mut B,
    dir_ino: InodeId,
    ranges: &Vec<(u16, u16, u64)>,
) -> Result<()> {
    let key = encode_ino_key3(b"DA/", dir_ino);
    if ranges.is_empty() {
        batch.delete(cfs.state_cf, &key);
    } else {
        let raw = zulufs_common::encode_compact(ranges)?;
        batch.put(cfs.state_cf, &key, &raw);
    }
    Ok(())
}

pub(crate) async fn load_home_displaced_partitions<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    dir_ino: InodeId,
) -> Result<Vec<zulufs_common::DirectoryPartitionRange>> {
    match kv
        .get(cfs.state_cf, &encode_ino_key3(b"DP/", dir_ino))
        .await?
    {
        Some(raw) => Ok(zulufs_common::decode_compact(&raw).unwrap_or_default()),
        None => Ok(Vec::new()),
    }
}

pub(crate) fn stage_home_displaced_partitions<B: KvWriteBatch>(
    cfs: GroupCfHandles,
    batch: &mut B,
    dir_ino: InodeId,
    ranges: &Vec<zulufs_common::DirectoryPartitionRange>,
) -> Result<()> {
    let key = encode_ino_key3(b"DP/", dir_ino);
    if ranges.is_empty() {
        batch.delete(cfs.state_cf, &key);
    } else {
        let raw = zulufs_common::encode_compact(ranges)?;
        batch.put(cfs.state_cf, &key, &raw);
    }
    Ok(())
}

pub(crate) async fn load_home_pending_split_aborts<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    dir_ino: InodeId,
) -> Result<Vec<(HomeShardId, u16, u16, u64)>> {
    match kv
        .get(cfs.state_cf, &encode_ino_key3(b"DH/", dir_ino))
        .await?
    {
        Some(raw) => Ok(zulufs_common::decode_compact(&raw).unwrap_or_default()),
        None => Ok(Vec::new()),
    }
}

pub(crate) fn stage_home_pending_split_aborts<B: KvWriteBatch>(
    cfs: GroupCfHandles,
    batch: &mut B,
    dir_ino: InodeId,
    aborts: &Vec<(HomeShardId, u16, u16, u64)>,
) -> Result<()> {
    let key = encode_ino_key3(b"DH/", dir_ino);
    if aborts.is_empty() {
        batch.delete(cfs.state_cf, &key);
    } else {
        let raw = zulufs_common::encode_compact(aborts)?;
        batch.put(cfs.state_cf, &key, &raw);
    }
    Ok(())
}

#[inline]
pub(crate) fn encode_quota_grant_needed(qroot: InodeId, def_bytes: u64, def_inodes: u64) -> String {
    encode_quota_grant_needed_with_preferred(qroot, def_bytes, def_inodes, 0)
}

#[inline]
pub(crate) fn encode_quota_grant_needed_with_preferred(
    qroot: InodeId,
    def_bytes: u64,
    def_inodes: u64,
    preferred_bytes: u64,
) -> String {
    if preferred_bytes > 0 {
        format!(
            "{QUOTA_GRANT_NEEDED_PREFIX}{}:{def_bytes}:{def_inodes}:{preferred_bytes}",
            qroot.as_raw()
        )
    } else {
        format!(
            "{QUOTA_GRANT_NEEDED_PREFIX}{}:{def_bytes}:{def_inodes}",
            qroot.as_raw()
        )
    }
}

pub(crate) fn parse_quota_grant_needed(msg: &str) -> Option<(InodeId, u64, u64, u64)> {
    let rest = msg.strip_prefix(QUOTA_GRANT_NEEDED_PREFIX)?;
    let mut parts = rest.split(':');
    let raw = parts.next()?.parse::<u64>().ok()?;
    let def_b = parts.next()?.parse::<u64>().ok()?;
    let def_i = parts.next()?.parse::<u64>().ok()?;
    let pref_b = match parts.next() {
        Some(s) => s.parse::<u64>().ok()?,
        None => 0,
    };
    Some((InodeId::from_raw(raw), def_b, def_i, pref_b))
}

#[inline]
pub(crate) fn encode_home_quota_exceeded(
    qroot: InodeId,
    need_bytes: u64,
    need_inodes: u64,
    detail: &str,
) -> String {
    format!(
        "{detail} [qroot={};need_b={need_bytes};need_i={need_inodes}]",
        qroot.as_raw()
    )
}

pub(crate) fn parse_home_quota_exceeded(msg: &str) -> Option<(InodeId, u64, u64)> {
    let start = msg.rfind("[qroot=")? + "[qroot=".len();
    let end = msg[start..].find(']')? + start;
    let body = &msg[start..end];
    let mut parts = body.split(';');
    let qraw = parts.next()?.parse::<u64>().ok()?;
    let nb = parts.next()?.strip_prefix("need_b=")?.parse::<u64>().ok()?;
    let ni = parts.next()?.strip_prefix("need_i=")?.parse::<u64>().ok()?;
    Some((InodeId::from_raw(qraw), nb, ni))
}

/// Maximum regular file size supported by signed `DirQuota` byte deltas (`i64::MAX`).
pub(crate) const MAX_QUOTA_FILE_SIZE_BYTES: u64 = i64::MAX as u64;

/// Rejects regular file sizes exceeding [`MAX_QUOTA_FILE_SIZE_BYTES`] so signed quota
/// conversions can never wrap negative.
#[inline]
pub(crate) fn validate_file_size_limit(size: u64) -> Result<()> {
    if size > MAX_QUOTA_FILE_SIZE_BYTES {
        return Err(ZulufsError::InvalidArgument(format!(
            "file size {size} exceeds maximum supported size {MAX_QUOTA_FILE_SIZE_BYTES}"
        )));
    }
    Ok(())
}

/// Ceiling for contiguous `ChunkAllocMap::Dense` chunk reservations (`256 GiB`).
pub(crate) const MAX_DENSE_RESERVATION_CHUNKS: u32 = 4_096;

/// Maximum single contiguous jump allowed before promoting a reservation to `Sparse` (`16 GiB`).
pub(crate) const MAX_DENSE_STEP_CHUNKS: u32 = 256;

/// Validates an `expected_size` hint against both [`MAX_QUOTA_FILE_SIZE_BYTES`] and
/// [`MAX_DENSE_RESERVATION_CHUNKS`], returning the exact chunk count (never silently clamping).
#[inline]
pub(crate) fn validate_expected_size_chunks(size: u64) -> Result<u32> {
    validate_file_size_limit(size)?;
    let chunks = size.div_ceil(zulufs_common::CHUNK_SIZE_BYTES as u64);
    if chunks > u64::from(MAX_DENSE_RESERVATION_CHUNKS) {
        return Err(ZulufsError::InvalidArgument(format!(
            "expected_size {size} requires {chunks} chunks, exceeding dense reservation limit {MAX_DENSE_RESERVATION_CHUNKS}"
        )));
    }
    Ok(chunks as u32)
}

/// Computes a checked non-negative signed quota byte increase from `old_size` to `new_size`.
#[inline]
pub(crate) fn checked_quota_size_increase(old_size: u64, new_size: u64) -> Result<i64> {
    validate_file_size_limit(new_size)?;
    if new_size <= old_size {
        return Ok(0);
    }
    i64::try_from(new_size - old_size).map_err(|_| {
        ZulufsError::InvalidArgument(format!(
            "file size increase {old_size} -> {new_size} exceeds signed quota range"
        ))
    })
}

/// Loads the per-inode charged chunk reservation byte reserve (`b"KB/{ino}"`).
pub(crate) async fn load_inode_quota_reserved_bytes<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    ino: InodeId,
) -> Result<u64> {
    match kv.get(cfs.state_cf, &encode_ino_key3(b"KB/", ino)).await? {
        Some(raw) if raw.len() == 8 => {
            let mut buf = [0u8; 8];
            buf.copy_from_slice(&raw);
            Ok(u64::from_be_bytes(buf))
        }
        Some(raw) => Err(ZulufsError::Codec(format!(
            "corrupt b\"KB/\" reservation record length {} for {ino:?}",
            raw.len()
        ))),
        None => Ok(0),
    }
}

/// Persists (or deletes when `0`) the per-inode charged chunk reservation bytes (`b"KB/{ino}"`).
#[inline]
pub(crate) fn stage_inode_quota_reserved_bytes<B: KvWriteBatch>(
    cfs: GroupCfHandles,
    batch: &mut B,
    ino: InodeId,
    bytes: u64,
) {
    let key = encode_ino_key3(b"KB/", ino);
    if bytes > 0 {
        batch.put(cfs.state_cf, &key, &bytes.to_be_bytes());
    } else {
        batch.delete(cfs.state_cf, &key);
    }
}

/// Loads the per-inode monotonic `WriteCapToken` generation (`b"CG/{ino}"`, `u64 LE`).
/// Retention window for persisted per-inode write-cap revocation floors (3 minutes, covering
/// the 15s finite token lifetime plus clock skew and leader-failover rehydration).
pub(crate) const INODE_WRITE_CAP_REVOKE_RETENTION_MS: u64 = 180_000;

/// Decodes a persisted `b"CG/{ino}"` value into `(cap_gen, active_until_ms_opt)`.
/// Accepts both legacy 8-byte (`cap_gen` LE) and 16-byte (`cap_gen` LE + `active_until_ms` LE) formats.
#[inline]
pub(crate) fn decode_inode_write_cap_gen_record(raw: &[u8]) -> Option<(u64, Option<u64>)> {
    if raw.len() == 8 {
        let cap_gen = u64::from_le_bytes(raw[..8].try_into().ok()?);
        Some((cap_gen, None))
    } else if raw.len() == 16 {
        let cap_gen = u64::from_le_bytes(raw[..8].try_into().ok()?);
        let active_until_ms = u64::from_le_bytes(raw[8..16].try_into().ok()?);
        Some((cap_gen, Some(active_until_ms)))
    } else {
        None
    }
}

pub(crate) async fn load_inode_write_cap_gen<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    ino: InodeId,
) -> Result<u64> {
    match kv
        .get(
            cfs.state_cf,
            &encode_ino_key3(PREFIX_INODE_WRITE_CAP_GEN, ino),
        )
        .await?
    {
        Some(raw) => match decode_inode_write_cap_gen_record(&raw) {
            Some((cap_gen, _)) => Ok(cap_gen),
            None => Err(ZulufsError::Codec(format!(
                "corrupt b\"CG/\" write-cap generation length {} for {ino:?}",
                raw.len()
            ))),
        },
        None => Ok(0),
    }
}

/// Persists a per-inode `WriteCapToken` generation and its active revocation expiry
/// (`b"CG/{ino}"`, `cap_gen: u64 LE` + `active_until_ms: u64 LE`).
#[inline]
pub(crate) fn stage_inode_write_cap_gen<B: KvWriteBatch>(
    cfs: GroupCfHandles,
    batch: &mut B,
    ino: InodeId,
    cap_gen: u64,
    active_until_ms: u64,
) {
    let mut val = [0u8; 16];
    val[..8].copy_from_slice(&cap_gen.to_le_bytes());
    val[8..16].copy_from_slice(&active_until_ms.to_le_bytes());
    batch.put(
        cfs.state_cf,
        &encode_ino_key3(PREFIX_INODE_WRITE_CAP_GEN, ino),
        &val,
    );
}

/// Increments and stages `b"CG/{ino}"` with deterministic active revocation expiry, returning the
/// new monotonic generation.
pub(crate) async fn bump_inode_write_cap_gen<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    ino: InodeId,
    now_ms: u64,
) -> Result<u64> {
    let next = load_inode_write_cap_gen(kv, cfs, ino)
        .await?
        .saturating_add(1);
    let active_until_ms = now_ms.saturating_add(INODE_WRITE_CAP_REVOKE_RETENTION_MS);
    stage_inode_write_cap_gen(cfs, batch, ino, next, active_until_ms);
    Ok(next)
}

/// Loads an active per-inode write-cap freeze expiry (`b"CF/{ino}"`, `u64 LE`).
pub(crate) async fn load_inode_write_cap_freeze<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    ino: InodeId,
) -> Result<Option<u64>> {
    match kv
        .get(
            cfs.state_cf,
            &encode_ino_key3(PREFIX_INODE_WRITE_CAP_FREEZE, ino),
        )
        .await?
    {
        Some(raw) if raw.len() == 8 => {
            let mut buf = [0u8; 8];
            buf.copy_from_slice(&raw);
            Ok(Some(u64::from_le_bytes(buf)))
        }
        Some(raw) => Err(ZulufsError::Codec(format!(
            "corrupt b\"CF/\" write-cap freeze length {} for {ino:?}",
            raw.len()
        ))),
        None => Ok(None),
    }
}

/// Stages a temporary per-inode write-cap freeze fence (`b"CF/{ino}"`, `u64 LE`).
#[inline]
pub(crate) fn stage_inode_write_cap_freeze<B: KvWriteBatch>(
    cfs: GroupCfHandles,
    batch: &mut B,
    ino: InodeId,
    freeze_until_ms: u64,
) {
    batch.put(
        cfs.state_cf,
        &encode_ino_key3(PREFIX_INODE_WRITE_CAP_FREEZE, ino),
        &freeze_until_ms.to_le_bytes(),
    );
}

/// Clears a temporary per-inode write-cap freeze fence (`b"CF/{ino}"`).
#[inline]
pub(crate) fn clear_inode_write_cap_freeze<B: KvWriteBatch>(
    cfs: GroupCfHandles,
    batch: &mut B,
    ino: InodeId,
) {
    batch.delete(
        cfs.state_cf,
        &encode_ino_key3(PREFIX_INODE_WRITE_CAP_FREEZE, ino),
    );
}

/// Loads this shard's monotonic `WriteCapToken` revocation epoch (`b"CE/epoch"`, `u64 LE`).
pub(crate) async fn load_shard_write_cap_epoch<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
) -> Result<u64> {
    match kv.get(cfs.state_cf, KEY_SHARD_WRITE_CAP_EPOCH).await? {
        Some(raw) if raw.len() == 8 => {
            let mut buf = [0u8; 8];
            buf.copy_from_slice(&raw);
            Ok(u64::from_le_bytes(buf))
        }
        Some(raw) => Err(ZulufsError::Codec(format!(
            "corrupt b\"CE/epoch\" write-cap epoch length {}",
            raw.len()
        ))),
        None => Ok(0),
    }
}

/// Increments and stages this shard's `WriteCapToken` revocation epoch (`b"CE/epoch"`).
pub(crate) async fn bump_shard_write_cap_epoch<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
) -> Result<u64> {
    let next = load_shard_write_cap_epoch(kv, cfs).await?.saturating_add(1);
    batch.put(cfs.state_cf, KEY_SHARD_WRITE_CAP_EPOCH, &next.to_le_bytes());
    Ok(next)
}

/// Returns the maximum writable byte span covered by `alloc_map` strictly beyond `attr_size`.
pub(crate) fn inode_max_writable_tail_bytes(
    alloc_map: &zulufs_common::ChunkAllocMap,
    attr_size: u64,
) -> u64 {
    u64::from(alloc_map.reserved_upper_bound())
        .saturating_mul(zulufs_common::CHUNK_SIZE_BYTES as u64)
        .saturating_sub(attr_size)
}

/// Charges `old_size -> new_size` growth, first absorbing bytes already paid in `cur_qr`
/// (`b"KB/{ino}"`) so committed size + reservation remain conserved without double charging.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn charge_inode_size_growth_cached<K: KvEngine>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    counters: &mut NamespaceCounters,
    quota_cache: &mut QuotaBatchCache,
    qroot: Option<InodeId>,
    ino: InodeId,
    old_size: u64,
    new_size: u64,
    cur_qr: u64,
) -> Result<u64> {
    let raw_delta = checked_quota_size_increase(old_size, new_size)? as u64;
    let absorbed = raw_delta.min(cur_qr);
    let extra = raw_delta - absorbed;
    let next_qr = cur_qr - absorbed;
    if extra > 0 {
        check_and_charge_quota_cached(
            fsm,
            kv,
            cfs,
            batch,
            counters,
            quota_cache,
            qroot,
            extra as i64,
            0,
        )
        .await?;
    }
    if next_qr != cur_qr {
        stage_inode_quota_reserved_bytes(cfs, batch, ino, next_qr);
    }
    Ok(next_qr)
}

/// Releases any unused per-inode reservation bytes above `max_keep_qr` back to `DirQuota` or
/// remote `QuotaGrant`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn release_inode_quota_reservation_cached<K: KvEngine>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    counters: &mut NamespaceCounters,
    quota_cache: &mut QuotaBatchCache,
    qroot: Option<InodeId>,
    ino: InodeId,
    cur_qr: u64,
    max_keep_qr: u64,
) -> Result<u64> {
    if cur_qr <= max_keep_qr {
        return Ok(cur_qr);
    }
    let release = (cur_qr - max_keep_qr).min(i64::MAX as u64);
    check_and_charge_quota_cached(
        fsm,
        kv,
        cfs,
        batch,
        counters,
        quota_cache,
        qroot,
        -(release as i64),
        0,
    )
    .await?;
    let next_qr = cur_qr - release;
    stage_inode_quota_reserved_bytes(cfs, batch, ino, next_qr);
    Ok(next_qr)
}

/// Clears `b"KB/{ino}"` and returns the negative `DirQuota` byte credit for retiring an
/// `nlink == 0` inode: regular files credit `-(attr.size + cur_qr)` (capped at `i64::MAX` so
/// oversized legacy inodes never wrap positive), while symlinks/directories credit `0` (`R7 P1`).
pub(crate) async fn retire_inode_quota_bytes<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    attr: &InodeAttr,
) -> Result<i64> {
    let cur_qr = load_inode_quota_reserved_bytes(kv, cfs, attr.inode_id).await?;
    if cur_qr > 0 {
        stage_inode_quota_reserved_bytes(cfs, batch, attr.inode_id, 0);
    }
    if attr.file_type == FileType::Regular {
        Ok(-(attr
            .size
            .saturating_add(cur_qr)
            .min(MAX_QUOTA_FILE_SIZE_BYTES) as i64))
    } else {
        Ok(0)
    }
}

/// Returns the total quota bytes currently charged to `attr` (`attr.size + b"KB/{ino}"`
/// for regular files, `0` otherwise), matching what [`retire_inode_quota_bytes`] refunds.
pub(crate) async fn effective_inode_quota_bytes<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    attr: &InodeAttr,
) -> Result<u64> {
    if attr.file_type != FileType::Regular {
        return Ok(0);
    }
    let cur_qr = load_inode_quota_reserved_bytes(kv, cfs, attr.inode_id).await?;
    Ok(attr
        .size
        .saturating_add(cur_qr)
        .min(MAX_QUOTA_FILE_SIZE_BYTES))
}

/// Plans atomic chunk-reservation quota charging against remaining `DirQuota` (home shard) or
/// `QuotaGrant` (remote shard) headroom.
///
/// Returns `Ok(None)` when quota bytes are unlimited or the inode has no quota root, otherwise
/// returns `Ok(Some((rem_bytes, max_dense_chunks)))`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn plan_chunk_reservation_quota_headroom<K: KvEngine>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    quota_cache: &mut QuotaBatchCache,
    quota_root_ino: Option<InodeId>,
    attr_size: u64,
    cur_qr: u64,
    min_write_end: u64,
    required_chunks: u32,
    preferred_extra_bytes: u64,
    require_positive_delta: bool,
) -> Result<Option<(u64, u32)>> {
    let Some(qroot) = quota_root_ino else {
        return Ok(None);
    };
    let chunk_bytes = zulufs_common::CHUNK_SIZE_BYTES as u64;
    let paid = attr_size.saturating_add(cur_qr);
    let within_charged_size = min_write_end <= attr_size;
    let min_req = if require_positive_delta && !within_charged_size {
        min_write_end.saturating_sub(paid).max(1)
    } else {
        min_write_end.saturating_sub(paid)
    };
    let max_dense_for = |rem_bytes: u64| {
        let cap_bytes = if within_charged_size {
            attr_size
        } else {
            paid.saturating_add(rem_bytes)
        };
        (cap_bytes / chunk_bytes)
            .max(u64::from(required_chunks))
            .min(u64::from(MAX_DENSE_RESERVATION_CHUNKS)) as u32
    };

    if qroot.home_shard() == fsm.config().home_shard {
        if let std::collections::hash_map::Entry::Vacant(e) = quota_cache.quotas.entry(qroot) {
            let loaded = load_dir_quota(kv, cfs, qroot).await?;
            if let Some(ref q) = loaded {
                quota_cache
                    .initial_home_used
                    .insert(qroot, (q.used_bytes, q.used_inodes));
            }
            e.insert(loaded);
        }
        if let Some(q) = quota_cache.quotas.get(&qroot).and_then(Option::as_ref)
            && q.max_bytes > 0
        {
            let rem = q.max_bytes.saturating_sub(q.used_bytes);
            if min_req > rem {
                let (init_used_b, init_used_i) = quota_cache
                    .initial_home_used
                    .get(&qroot)
                    .copied()
                    .unwrap_or((q.used_bytes, q.used_inodes));
                let batch_need_b = q
                    .used_bytes
                    .saturating_add(min_req)
                    .saturating_sub(init_used_b)
                    .max(min_req);
                let batch_need_i = q.used_inodes.saturating_sub(init_used_i);
                return Err(ZulufsError::QuotaExceeded(encode_home_quota_exceeded(
                    qroot,
                    batch_need_b,
                    batch_need_i,
                    &format!("directory quota exceeded reserving chunk bytes for {qroot:?}"),
                )));
            }
            let max_dense = max_dense_for(rem);
            return Ok(Some((rem, max_dense)));
        }
        return Ok(None);
    }

    if let std::collections::hash_map::Entry::Vacant(e) = quota_cache.grants.entry(qroot) {
        let loaded = load_quota_grant(kv, cfs, qroot).await?;
        let init_avail = if loaded.initialized {
            (loaded.avail_bytes, loaded.avail_inodes)
        } else {
            (0, 0)
        };
        quota_cache.initial_grant_avail.insert(qroot, init_avail);
        e.insert(loaded);
    }
    let grant = quota_cache.grants.get(&qroot).expect("inserted");
    if !grant.initialized {
        if min_req == 0 {
            return Ok(Some((0, max_dense_for(0))));
        }
        return Err(ZulufsError::QuotaExceeded(
            encode_quota_grant_needed_with_preferred(
                qroot,
                min_req,
                0,
                preferred_extra_bytes.max(min_req),
            ),
        ));
    }
    if grant.unquoted || grant.max_bytes_unlimited {
        return Ok(None);
    }
    if grant.avail_bytes < min_req {
        let (init_b, init_i) = quota_cache
            .initial_grant_avail
            .get(&qroot)
            .copied()
            .unwrap_or((0, 0));
        let shortfall_b = min_req.saturating_sub(grant.avail_bytes);
        let total_need_b = init_b.saturating_add(shortfall_b);
        let total_need_i = init_i.saturating_sub(grant.avail_inodes);
        let total_pref_b = init_b
            .saturating_add(preferred_extra_bytes.saturating_sub(grant.avail_bytes))
            .max(total_need_b);
        return Err(ZulufsError::QuotaExceeded(
            encode_quota_grant_needed_with_preferred(
                qroot,
                total_need_b,
                total_need_i,
                total_pref_b,
            ),
        ));
    }
    let rem = grant.avail_bytes;
    let max_dense = max_dense_for(rem);
    Ok(Some((rem, max_dense)))
}

/// Returns `Ok(true)` when `quota_root_ino` is governed by a finite byte quota (home `DirQuota`
/// with `max_bytes > 0`, or remote uninitialized / finite `QuotaGrant`).
pub(crate) async fn has_finite_byte_quota_cached<K: KvEngine>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    quota_cache: &mut QuotaBatchCache,
    quota_root_ino: Option<InodeId>,
) -> Result<bool> {
    let Some(qroot) = quota_root_ino else {
        return Ok(false);
    };
    if qroot.home_shard() == fsm.config().home_shard {
        if let std::collections::hash_map::Entry::Vacant(e) = quota_cache.quotas.entry(qroot) {
            let loaded = load_dir_quota(kv, cfs, qroot).await?;
            if let Some(ref q) = loaded {
                quota_cache
                    .initial_home_used
                    .insert(qroot, (q.used_bytes, q.used_inodes));
            }
            e.insert(loaded);
        }
        return Ok(quota_cache
            .quotas
            .get(&qroot)
            .and_then(Option::as_ref)
            .is_some_and(|q| q.max_bytes > 0));
    }
    if let std::collections::hash_map::Entry::Vacant(e) = quota_cache.grants.entry(qroot) {
        let loaded = load_quota_grant(kv, cfs, qroot).await?;
        let init_avail = if loaded.initialized {
            (loaded.avail_bytes, loaded.avail_inodes)
        } else {
            (0, 0)
        };
        quota_cache.initial_grant_avail.insert(qroot, init_avail);
        e.insert(loaded);
    }
    let grant = quota_cache.grants.get(&qroot).expect("inserted");
    Ok(!grant.initialized || (!grant.unquoted && !grant.max_bytes_unlimited))
}

/// Charges newly reserved chunk bytes after updating `alloc_map` and persists `b"KB/{ino}"`.
///
/// When `allow_partial_tail == false`, callers that cannot return a sub-chunk `paid_byte_limit`
/// strictly require enough headroom to cover the full writable tail (rejecting with `EDQUOT`
/// rather than exposing unpaid chunk bytes).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn commit_chunk_reservation_charge_cached<K: KvEngine>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    counters: &mut NamespaceCounters,
    quota_cache: &mut QuotaBatchCache,
    qroot: Option<InodeId>,
    ino: InodeId,
    alloc_map: &zulufs_common::ChunkAllocMap,
    attr_size: u64,
    cur_qr: u64,
    rem: u64,
    allow_partial_tail: bool,
) -> Result<u64> {
    let desired_qr = inode_max_writable_tail_bytes(alloc_map, attr_size);
    if desired_qr <= cur_qr {
        return Ok(cur_qr);
    }
    let needed = desired_qr - cur_qr;
    if !allow_partial_tail && needed > rem {
        return Err(ZulufsError::QuotaExceeded(format!(
            "insufficient remaining quota headroom ({rem} < {needed}) to cover full chunk reservation tail for {ino:?}"
        )));
    }
    if rem == 0 {
        return Ok(cur_qr);
    }
    let charge = if allow_partial_tail {
        needed.min(rem)
    } else {
        needed
    }
    .min(i64::MAX as u64);
    if charge == 0 {
        return Ok(cur_qr);
    }
    check_and_charge_quota_cached(
        fsm,
        kv,
        cfs,
        batch,
        counters,
        quota_cache,
        qroot,
        charge as i64,
        0,
    )
    .await?;
    let next_qr = cur_qr.saturating_add(charge);
    stage_inode_quota_reserved_bytes(cfs, batch, ino, next_qr);
    Ok(next_qr)
}

/// Best-effort reserves any immediately available quota headroom for an already-allocated chunk
/// tail on `OpenWrite(trunc=false, expected_size=None)` without rejecting full-quota opens.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn try_reserve_chunk_tail_headroom_cached<K: KvEngine>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    counters: &mut NamespaceCounters,
    quota_cache: &mut QuotaBatchCache,
    quota_root_ino: Option<InodeId>,
    ino: InodeId,
    alloc_map: &zulufs_common::ChunkAllocMap,
    attr_size: u64,
    cur_qr: u64,
) -> Result<u64> {
    let Some(qroot) = quota_root_ino else {
        return Ok(cur_qr);
    };
    let rem = if qroot.home_shard() == fsm.config().home_shard {
        if let std::collections::hash_map::Entry::Vacant(e) = quota_cache.quotas.entry(qroot) {
            let loaded = load_dir_quota(kv, cfs, qroot).await?;
            if let Some(ref q) = loaded {
                quota_cache
                    .initial_home_used
                    .insert(qroot, (q.used_bytes, q.used_inodes));
            }
            e.insert(loaded);
        }
        match quota_cache.quotas.get(&qroot).and_then(Option::as_ref) {
            Some(q) if q.max_bytes > 0 => q.max_bytes.saturating_sub(q.used_bytes),
            _ => 0,
        }
    } else {
        if let std::collections::hash_map::Entry::Vacant(e) = quota_cache.grants.entry(qroot) {
            let loaded = load_quota_grant(kv, cfs, qroot).await?;
            let init_avail = if loaded.initialized {
                (loaded.avail_bytes, loaded.avail_inodes)
            } else {
                (0, 0)
            };
            quota_cache.initial_grant_avail.insert(qroot, init_avail);
            e.insert(loaded);
        }
        let grant = quota_cache.grants.get(&qroot).expect("inserted");
        if grant.initialized && !grant.unquoted && !grant.max_bytes_unlimited {
            grant.avail_bytes
        } else {
            0
        }
    };
    if rem == 0 {
        return Ok(cur_qr);
    }
    commit_chunk_reservation_charge_cached(
        fsm,
        kv,
        cfs,
        batch,
        counters,
        quota_cache,
        Some(qroot),
        ino,
        alloc_map,
        attr_size,
        cur_qr,
        rem,
        true,
    )
    .await
}

/// Checks & charges `(delta_bytes, delta_inodes)` against `quota_root_ino` locally (home `DirQuota`
/// or pre-allocated remote `Quota Grant`, `ADR-0016`).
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
    let mut quota_cache = QuotaBatchCache::default();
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

/// Cached variant of [`check_and_charge_quota`] enforcing strict local `EDQUOT` against home
/// `DirQuota` or remote `Quota Grant`s (`ADR-0016`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn check_and_charge_quota_cached<K: KvEngine>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    counters: &mut NamespaceCounters,
    quota_cache: &mut QuotaBatchCache,
    quota_root_ino: Option<InodeId>,
    delta_bytes: i64,
    delta_inodes: i64,
) -> Result<()> {
    let Some(qroot) = quota_root_ino else {
        return Ok(());
    };
    if delta_bytes == 0 && delta_inodes == 0 {
        return Ok(());
    }
    let self_shard = fsm.config().home_shard;

    // --- Remote Shard (`qroot.home_shard() != self_shard`): enforce against local `Quota Grant`! ---
    if qroot.home_shard() != self_shard {
        if let std::collections::hash_map::Entry::Vacant(e) = quota_cache.grants.entry(qroot) {
            let loaded = load_quota_grant(kv, cfs, qroot).await?;
            let init_avail = if loaded.initialized {
                (loaded.avail_bytes, loaded.avail_inodes)
            } else {
                (0, 0)
            };
            quota_cache.initial_grant_avail.insert(qroot, init_avail);
            e.insert(loaded);
        }
        let grant = quota_cache.grants.get_mut(&qroot).expect("inserted");
        if !grant.initialized {
            // Pure credits (`delta <= 0`) on an uninitialized shard can safely credit home via outbox;
            // any positive charge MUST acquire a `Quota Grant` from `qroot.home_shard()` first!
            if delta_bytes <= 0 && delta_inodes <= 0 {
                stage_outbox_item(
                    self_shard,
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
                return Ok(());
            }
            let need_b = delta_bytes.max(0) as u64;
            let need_i = delta_inodes.max(0) as u64;
            return Err(ZulufsError::QuotaExceeded(encode_quota_grant_needed(
                qroot, need_b, need_i,
            )));
        }
        if grant.unquoted {
            // Live directory on `qroot.home_shard()` currently has no active `DirQuota`: mirror
            // home-shard `load_dir_quota == None` no-op behavior until `SetDirQuota` recalls this epoch.
            return Ok(());
        }

        let need_b = if delta_bytes > 0 && !grant.max_bytes_unlimited {
            delta_bytes as u64
        } else {
            0
        };
        let need_i = if delta_inodes > 0 && !grant.max_inodes_unlimited {
            delta_inodes as u64
        } else {
            0
        };
        if grant.avail_bytes < need_b || grant.avail_inodes < need_i {
            let (init_b, init_i) = quota_cache
                .initial_grant_avail
                .get(&qroot)
                .copied()
                .unwrap_or((0, 0));
            let shortfall_b = need_b.saturating_sub(grant.avail_bytes);
            let shortfall_i = need_i.saturating_sub(grant.avail_inodes);
            let total_need_b = if shortfall_b > 0 {
                init_b.saturating_add(shortfall_b)
            } else {
                0
            };
            let total_need_i = if shortfall_i > 0 {
                init_i.saturating_add(shortfall_i)
            } else {
                0
            };
            return Err(ZulufsError::QuotaExceeded(encode_quota_grant_needed(
                qroot,
                total_need_b,
                total_need_i,
            )));
        }

        if delta_bytes >= 0 {
            if !grant.max_bytes_unlimited {
                grant.avail_bytes -= need_b;
            } else {
                grant.net_used_bytes = grant.net_used_bytes.saturating_add(delta_bytes);
            }
        } else {
            let cred_b = delta_bytes.unsigned_abs();
            if !grant.max_bytes_unlimited {
                grant.avail_bytes = grant.avail_bytes.saturating_add(cred_b);
            } else {
                grant.net_used_bytes = grant.net_used_bytes.saturating_add(delta_bytes);
            }
        }

        if delta_inodes >= 0 {
            if !grant.max_inodes_unlimited {
                grant.avail_inodes -= need_i;
            } else {
                grant.net_used_inodes = grant.net_used_inodes.saturating_add(delta_inodes);
            }
        } else {
            let cred_i = delta_inodes.unsigned_abs();
            if !grant.max_inodes_unlimited {
                grant.avail_inodes = grant.avail_inodes.saturating_add(cred_i);
            } else {
                grant.net_used_inodes = grant.net_used_inodes.saturating_add(delta_inodes);
            }
        }

        return stage_quota_grant(cfs, batch, grant);
    }

    // --- Home Shard (`qroot.home_shard() == self_shard`) ---
    if let std::collections::hash_map::Entry::Vacant(e) = quota_cache.quotas.entry(qroot) {
        let loaded = load_dir_quota(kv, cfs, qroot).await?;
        if let Some(ref q) = loaded {
            quota_cache
                .initial_home_used
                .insert(qroot, (q.used_bytes, q.used_inodes));
        }
        e.insert(loaded);
    }
    if quota_cache
        .quotas
        .get(&qroot)
        .and_then(Option::as_ref)
        .is_none()
    {
        return Ok(());
    }

    let need_b = delta_bytes.max(0) as u64;
    let need_i = delta_inodes.max(0) as u64;
    let (init_used_b, init_used_i) = quota_cache
        .initial_home_used
        .get(&qroot)
        .copied()
        .unwrap_or((0, 0));

    let quota = quota_cache
        .quotas
        .get_mut(&qroot)
        .and_then(Option::as_mut)
        .expect("present");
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
        let batch_need_b = next_bytes.saturating_sub(init_used_b).max(need_b);
        let batch_need_i = next_inodes.saturating_sub(init_used_i).max(need_i);
        let detail = format!(
            "dir quota {:?} bytes exceeded: {next_bytes} > {}",
            qroot, quota.max_bytes
        );
        return Err(ZulufsError::QuotaExceeded(encode_home_quota_exceeded(
            qroot,
            batch_need_b,
            batch_need_i,
            &detail,
        )));
    }
    if delta_inodes > 0 && quota.max_inodes > 0 && next_inodes > quota.max_inodes {
        let batch_need_b = next_bytes.saturating_sub(init_used_b).max(need_b);
        let batch_need_i = next_inodes.saturating_sub(init_used_i).max(need_i);
        let detail = format!(
            "dir quota {:?} inodes exceeded: {next_inodes} > {}",
            qroot, quota.max_inodes
        );
        return Err(ZulufsError::QuotaExceeded(encode_home_quota_exceeded(
            qroot,
            batch_need_b,
            batch_need_i,
            &detail,
        )));
    }
    quota.used_bytes = next_bytes;
    quota.used_inodes = next_inodes;
    stage_dir_quota(cfs, batch, quota)
}

/// Loads the monotonic `parent_ino` generation counter (`b"PG/{dir_ino}"`) on `dir_ino.home_shard()`.
pub(crate) async fn load_dir_parent_gen<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    dir_ino: InodeId,
) -> Result<u64> {
    let key = encode_ino_key3(b"PG/", dir_ino);
    match kv.get(cfs.state_cf, &key).await? {
        Some(raw) if raw.len() == 8 => Ok(u64::from_be_bytes(raw[0..8].try_into().expect("8"))),
        Some(raw) => zulufs_common::decode_compact(&raw),
        None => Ok(0),
    }
}

/// Stages an updated monotonic `parent_ino` generation counter (`b"PG/{dir_ino}"`).
#[inline]
pub(crate) fn stage_dir_parent_gen<B: KvWriteBatch>(
    cfs: GroupCfHandles,
    batch: &mut B,
    dir_ino: InodeId,
    parent_gen: u64,
) {
    batch.put(
        cfs.state_cf,
        &encode_ino_key3(b"PG/", dir_ino),
        &parent_gen.to_be_bytes(),
    );
}

/// Retires a deleted empty directory on `dir_ino.home_shard()` (or drops a remote empty split
/// partition on non-home shards), cleaning up any attached `DirQuota`/`QuotaRootLedger` records and
/// crediting `(0, -1)` strictly against `dir_attr.quota_root_ino` on `dir_ino.home_shard()`.
pub(crate) async fn retire_deleted_directory<K: KvEngine>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    counters: &mut NamespaceCounters,
    quota_cache: &mut QuotaBatchCache,
    dir_ino: InodeId,
) -> Result<()> {
    let self_shard = fsm.config().home_shard;
    let birth_qroot = if dir_ino.home_shard() == self_shard {
        fsm.load_inode(kv, cfs, dir_ino)
            .await?
            .and_then(|a| a.quota_root_ino)
            .filter(|&qr| qr != dir_ino)
    } else {
        None
    };
    batch.delete(cfs.state_cf, &encode_ino_key(b"I/", dir_ino));
    fsm.stage_delete_dir_meta(cfs, batch, dir_ino);
    batch.delete(cfs.state_cf, &encode_ino_key3(b"DQ/", dir_ino));
    batch.delete(cfs.state_cf, &encode_ino_key3(b"DA/", dir_ino));
    batch.delete(cfs.state_cf, &encode_ino_key3(b"DP/", dir_ino));
    batch.delete(cfs.state_cf, &encode_ino_key3(b"DH/", dir_ino));
    batch.delete(cfs.state_cf, &encode_ino_key3(b"DL/", dir_ino));
    batch.delete(cfs.state_cf, &encode_ino_key3(b"PG/", dir_ino));
    batch.delete(cfs.state_cf, &encode_ino_key(b"O/", dir_ino));
    batch.delete(cfs.state_cf, &encode_ino_key(b"L/", dir_ino));
    batch.delete(
        cfs.state_cf,
        &encode_ino_key(PREFIX_DIR_OWNER_MODE, dir_ino),
    );
    if dir_ino.home_shard() == self_shard {
        if let Some(raw_ledger) = kv
            .get(cfs.state_cf, &encode_ino_key3(b"KL/", dir_ino))
            .await?
            && let Ok(ledger) = zulufs_common::decode_compact::<QuotaRootLedger>(&raw_ledger)
        {
            for acked_ids in ledger.acked_recalls_by_shard.values() {
                for &rid in acked_ids {
                    batch.delete(cfs.state_cf, &encode_recall_release_dedup_key(rid));
                }
            }
            for &sh in ledger.grants_by_shard.keys() {
                if sh != self_shard {
                    stage_outbox_item(
                        self_shard,
                        cfs,
                        batch,
                        counters,
                        sh,
                        CrossShardOutboxOp::DropEmptyPartition { dir_ino },
                    )?;
                }
            }
        }
        batch.delete(cfs.state_cf, &encode_ino_key(b"K/", dir_ino));
        batch.delete(cfs.state_cf, &encode_ino_key3(b"KL/", dir_ino));
        if birth_qroot.is_some() {
            check_and_charge_quota_cached(
                fsm,
                kv,
                cfs,
                batch,
                counters,
                quota_cache,
                birth_qroot,
                0,
                -1,
            )
            .await?;
        }
    } else {
        purge_remote_quota_grant_keys(kv, cfs, batch, dir_ino).await?;
    }
    Ok(())
}

/// Deletes `b"KQ/{quota_root_ino}"` together with all associated `b"KG/*"` and `b"KR/*"` dedup keys
/// on a remote shard when `quota_root_ino` is retired.
pub(crate) async fn purge_remote_quota_grant_keys<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    quota_root_ino: InodeId,
) -> Result<()> {
    if let Some(raw_grant) = kv
        .get(cfs.state_cf, &encode_ino_key3(b"KQ/", quota_root_ino))
        .await?
        && let Ok(grant) = zulufs_common::decode_compact::<QuotaGrantRecord>(&raw_grant)
    {
        for &rid in grant.pending_ack_recalls.keys() {
            batch.delete(cfs.state_cf, &encode_u64_key3(b"KR/", rid));
        }
        for &rid in &grant.tracked_recall_dedup_ids {
            batch.delete(cfs.state_cf, &encode_u64_key3(b"KR/", rid));
        }
        for d in grant.pending_ack_recalls.values() {
            for &gid in &d.refunded_grant_ids {
                batch.delete(cfs.state_cf, &encode_u64_key3(b"KG/", gid));
            }
        }
        for &gid in &grant.pending_confirm_grant_ids {
            batch.delete(cfs.state_cf, &encode_u64_key3(b"KG/", gid));
        }
        for &gid in &grant.tracked_grant_dedup_ids {
            batch.delete(cfs.state_cf, &encode_u64_key3(b"KG/", gid));
        }
    }
    batch.delete(cfs.state_cf, &encode_ino_key3(b"KQ/", quota_root_ino));
    Ok(())
}

/// Inserts `(grant_id, resp)` into `QuotaRootLedger.issued_grants` using true FIFO commit order
/// (`issued_grant_order`) and evicting already-confirmed grants first so lower-numbered
/// `HomeShardId` grants are NEVER prematurely evicted by higher-numbered peer shards!
fn record_issued_grant(ledger: &mut QuotaRootLedger, grant_id: u64, resp: AcquireQuotaGrantResp) {
    if let std::collections::btree_map::Entry::Occupied(mut e) =
        ledger.issued_grants.entry(grant_id)
    {
        e.insert(resp);
        return;
    }
    while ledger.issued_grants.len() >= 256 {
        if let Some(pos) = ledger
            .issued_grant_order
            .iter()
            .position(|gid| !ledger.unconfirmed_grants.contains_key(gid))
        {
            let evicted = ledger.issued_grant_order.remove(pos);
            ledger.issued_grants.remove(&evicted);
        } else if ledger.issued_grants.len() >= 1024 && !ledger.issued_grant_order.is_empty() {
            let evicted = ledger.issued_grant_order.remove(0);
            ledger.issued_grants.remove(&evicted);
        } else if ledger.issued_grant_order.is_empty() {
            // Reconstruct order once if `issued_grant_order` was initially empty.
            if let Some(&confirmed_gid) = ledger
                .issued_grants
                .keys()
                .find(|gid| !ledger.unconfirmed_grants.contains_key(gid))
            {
                ledger.issued_grants.remove(&confirmed_gid);
            } else {
                break;
            }
        } else {
            break;
        }
    }
    ledger.issued_grant_order.push(grant_id);
    ledger.issued_grants.insert(grant_id, resp);
}

/// Monotonically merges `dm.quota_root_ino`: an explicit own quota root (`Some(dir_ino)`)
/// committed on `dir_ino.home_shard()` strictly dominates `None` and any inherited ancestor
/// quota root (`Some(ancestor)` with `ancestor != dir_ino`), preventing delayed split-source
/// `InstallPartitionEntries` or out-of-order `SetPartitionQuotaRoot` messages from reverting
/// `dir_ino` back to an ancestor quota root.
#[inline]
pub(crate) fn merge_dir_quota_root(
    dir_ino: InodeId,
    current: Option<InodeId>,
    incoming: Option<InodeId>,
) -> Option<InodeId> {
    if incoming == Some(dir_ino) || current == Some(dir_ino) {
        Some(dir_ino)
    } else {
        incoming.or(current)
    }
}

/// Applies `SetDirQuota` on `req.dir_ino.home_shard()`, attaching `quota_root_ino` to `DirMeta`
/// (preserving `req.dir_ino`'s own birth `InodeAttr.quota_root_ino` for outer quota roots),
/// bumping `QuotaRootLedger.quota_epoch`, and atomically staging durable `SetPartitionQuotaRoot`
/// items into `Cross-Shard Outbox` (`b"U/"`) for all remote partitions & active split destinations.
pub(crate) async fn apply_set_dir_quota<K: KvEngine>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: SetDirQuotaReq,
) -> Result<Vec<u8>> {
    let attr = fsm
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

    let self_shard = fsm.config().home_shard;
    let mut remote_shards: Vec<HomeShardId> = Vec::new();
    if let Some(mut dm) = fsm.load_dir_meta(kv, cfs, req.dir_ino).await? {
        dm.quota_root_ino = Some(req.dir_ino);
        for p in &dm.partitions {
            if p.owner_shard != self_shard && !remote_shards.contains(&p.owner_shard) {
                remote_shards.push(p.owner_shard);
            }
        }
        fsm.stage_dir_meta(cfs, batch, req.dir_ino, &dm)?;
    }
    if let Some(raw_intent) = kv
        .get(cfs.state_cf, &encode_ino_key(b"W/", req.dir_ino))
        .await?
        && let Ok(intent) = super::schema::decode_persisted_split_intent(&raw_intent)
        && intent.dest_shard != self_shard
        && !remote_shards.contains(&intent.dest_shard)
    {
        remote_shards.push(intent.dest_shard);
    }
    remote_shards.sort_by_key(|s| s.0);

    let mut ledger = load_quota_ledger(kv, cfs, req.dir_ino).await?;
    ledger.quota_epoch = ledger.quota_epoch.max(1).saturating_add(1);
    for &sh in &remote_shards {
        ledger.grants_by_shard.entry(sh).or_insert((0, 0));
    }
    stage_quota_ledger(cfs, batch, req.dir_ino, &ledger)?;
    let _ = bump_shard_write_cap_epoch(kv, cfs, batch).await?;

    if !remote_shards.is_empty() {
        let mut counters = fsm.load_counters(kv, cfs).await?;
        for sh in remote_shards {
            stage_outbox_item(
                self_shard,
                cfs,
                batch,
                &mut counters,
                sh,
                CrossShardOutboxOp::SetPartitionQuotaRoot {
                    dir_ino: req.dir_ino,
                    quota_root_ino: Some(req.dir_ino),
                },
            )?;
        }
        fsm.stage_counters(cfs, batch, &counters)?;
    }
    zulufs_common::encode_compact(&quota)
}

/// Pre-allocates an adaptive `Quota Grant` batch on `quota_root_ino.home_shard()`, stepping down
/// to exact `min_bytes` / `min_inodes` once remaining root headroom drops below `10%` (`ADR-0016`).
pub(crate) async fn apply_allocate_quota_grant<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: AcquireQuotaGrantReq,
    active_shard_count: usize,
) -> Result<Vec<u8>> {
    let mut ledger = load_quota_ledger(kv, cfs, req.quota_root_ino).await?;
    let quota_opt = load_dir_quota(kv, cfs, req.quota_root_ino).await?;
    if quota_opt.is_none()
        && kv
            .get(cfs.state_cf, &encode_ino_key(b"I/", req.quota_root_ino))
            .await?
            .is_none()
    {
        // `quota_root_ino` has already been permanently deleted (`rmdir` / directory overwrite):
        // NEVER resurrect or re-stage a zombie `b"KL/{qroot}"` ledger (even on idempotent RPC
        // retries)! Return `quota_epoch = 0, has_quota = false` so the requesting remote shard
        // detaches orphaned `quota_root_ino` references and purges any residual `KQ/`/`KG/`/`KR/`!
        if kv
            .get(cfs.state_cf, &encode_ino_key3(b"KL/", req.quota_root_ino))
            .await?
            .is_some()
        {
            for acked_ids in ledger.acked_recalls_by_shard.values() {
                for &rid in acked_ids {
                    batch.delete(cfs.state_cf, &encode_recall_release_dedup_key(rid));
                }
            }
            batch.delete(cfs.state_cf, &encode_ino_key3(b"KL/", req.quota_root_ino));
        }
        let resp = AcquireQuotaGrantResp {
            grant_id: req.grant_id,
            quota_root_ino: req.quota_root_ino,
            quota_epoch: 0,
            has_quota: false,
            max_bytes_unlimited: true,
            max_inodes_unlimited: true,
            granted_bytes: 0,
            granted_inodes: 0,
        };
        return zulufs_common::encode_compact(&resp);
    }

    let mut ledger_dirty = false;
    for cid in &req.confirmed_grant_ids {
        if ledger.unconfirmed_grants.remove(cid).is_some() {
            ledger_dirty = true;
        }
    }
    if let Some(&cached) = ledger.issued_grants.get(&req.grant_id) {
        if ledger_dirty {
            stage_quota_ledger(cfs, batch, req.quota_root_ino, &ledger)?;
        }
        return zulufs_common::encode_compact(&cached);
    }

    let shard_scoped_grant = (req.grant_id >> 48) == u64::from(req.requester_shard.0);
    if shard_scoped_grant {
        let max_seen = ledger
            .max_grant_id_by_shard
            .get(&req.requester_shard)
            .copied()
            .unwrap_or(0);
        if req.grant_id <= max_seen {
            return Err(ZulufsError::StaleHandle(format!(
                "stale out-of-order quota grant_id {} <= {} for shard {:?}",
                req.grant_id, max_seen, req.requester_shard
            )));
        }
    }

    let Some(mut quota) = quota_opt else {
        ledger.quota_epoch = ledger.quota_epoch.max(1);
        let resp = AcquireQuotaGrantResp {
            grant_id: req.grant_id,
            quota_root_ino: req.quota_root_ino,
            quota_epoch: ledger.quota_epoch,
            has_quota: false,
            max_bytes_unlimited: true,
            max_inodes_unlimited: true,
            granted_bytes: 0,
            granted_inodes: 0,
        };
        ledger
            .grants_by_shard
            .entry(req.requester_shard)
            .or_insert((0, 0));
        let ep = ledger
            .synced_epoch_by_shard
            .entry(req.requester_shard)
            .or_insert(0);
        *ep = (*ep).max(ledger.quota_epoch);
        if shard_scoped_grant {
            let max_ep = ledger
                .max_grant_id_by_shard
                .entry(req.requester_shard)
                .or_insert(0);
            *max_ep = (*max_ep).max(req.grant_id);
        }
        record_issued_grant(&mut ledger, req.grant_id, resp);
        stage_quota_ledger(cfs, batch, req.quota_root_ino, &ledger)?;
        return zulufs_common::encode_compact(&resp);
    };

    let n_shards = (active_shard_count.max(2)) as u64;
    let max_bytes_unlimited = quota.max_bytes == 0;
    let max_inodes_unlimited = quota.max_inodes == 0;

    let granted_bytes = if max_bytes_unlimited {
        0
    } else {
        let rem_b = quota.max_bytes.saturating_sub(quota.used_bytes);
        if rem_b < req.min_bytes {
            let need_i = if !max_inodes_unlimited {
                req.min_inodes
            } else {
                0
            };
            let detail = format!(
                "dir quota {:?} bytes exceeded on grant request ({} + {} > {})",
                req.quota_root_ino, quota.used_bytes, req.min_bytes, quota.max_bytes
            );
            return Err(ZulufsError::QuotaExceeded(encode_home_quota_exceeded(
                req.quota_root_ino,
                req.min_bytes,
                need_i,
                &detail,
            )));
        }
        if req.min_bytes == 0 && req.preferred_bytes == 0 {
            0
        } else {
            let want_b = req.preferred_bytes.max(req.min_bytes).min(rem_b);
            let rem_after_min = rem_b - req.min_bytes;
            let low_headroom = (u128::from(rem_b) * 10 < u128::from(quota.max_bytes))
                || (u128::from(rem_after_min) * 10 < u128::from(quota.max_bytes));
            if low_headroom {
                want_b
            } else {
                let fair = (rem_b / (2 * n_shards)).min(64 * 1024 * 1024);
                let mut g = fair.max(want_b).min(rem_b);
                let reserve_floor = quota.max_bytes / 20;
                if rem_b > reserve_floor && want_b <= rem_b - reserve_floor {
                    g = g.min(rem_b - reserve_floor).max(want_b);
                }
                g
            }
        }
    };

    let granted_inodes = if max_inodes_unlimited {
        0
    } else {
        let rem_i = quota.max_inodes.saturating_sub(quota.used_inodes);
        if rem_i < req.min_inodes {
            let need_b = if !max_bytes_unlimited {
                req.min_bytes
            } else {
                0
            };
            let detail = format!(
                "dir quota {:?} inodes exceeded on grant request ({} + {} > {})",
                req.quota_root_ino, quota.used_inodes, req.min_inodes, quota.max_inodes
            );
            return Err(ZulufsError::QuotaExceeded(encode_home_quota_exceeded(
                req.quota_root_ino,
                need_b,
                req.min_inodes,
                &detail,
            )));
        }
        if req.min_inodes == 0 {
            0
        } else {
            let rem_after_min = rem_i - req.min_inodes;
            let low_headroom = (u128::from(rem_i) * 10 < u128::from(quota.max_inodes))
                || (u128::from(rem_after_min) * 10 < u128::from(quota.max_inodes));
            if low_headroom {
                req.min_inodes
            } else {
                let fair = (rem_i / (2 * n_shards)).min(256);
                let mut g = fair.max(req.min_inodes).min(rem_i);
                let reserve_floor = quota.max_inodes / 20;
                if rem_i > reserve_floor && req.min_inodes <= rem_i - reserve_floor {
                    g = g.min(rem_i - reserve_floor).max(req.min_inodes);
                }
                g
            }
        }
    };

    quota.used_bytes = quota.used_bytes.saturating_add(granted_bytes);
    quota.used_inodes = quota.used_inodes.saturating_add(granted_inodes);
    stage_dir_quota(cfs, batch, &quota)?;

    let shard_entry = ledger
        .grants_by_shard
        .entry(req.requester_shard)
        .or_insert((0, 0));
    shard_entry.0 = shard_entry.0.saturating_add(granted_bytes);
    shard_entry.1 = shard_entry.1.saturating_add(granted_inodes);
    ledger.unconfirmed_grants.insert(
        req.grant_id,
        (req.requester_shard, granted_bytes, granted_inodes),
    );
    let resp = AcquireQuotaGrantResp {
        grant_id: req.grant_id,
        quota_root_ino: req.quota_root_ino,
        quota_epoch: ledger.quota_epoch,
        has_quota: true,
        max_bytes_unlimited,
        max_inodes_unlimited,
        granted_bytes,
        granted_inodes,
    };
    let ep = ledger
        .synced_epoch_by_shard
        .entry(req.requester_shard)
        .or_insert(0);
    *ep = (*ep).max(ledger.quota_epoch);
    if shard_scoped_grant {
        let max_ep = ledger
            .max_grant_id_by_shard
            .entry(req.requester_shard)
            .or_insert(0);
        *max_ep = (*max_ep).max(req.grant_id);
    }
    record_issued_grant(&mut ledger, req.grant_id, resp);
    stage_quota_ledger(cfs, batch, req.quota_root_ino, &ledger)?;
    zulufs_common::encode_compact(&resp)
}

pub(crate) const MAX_CONFIRMED_GRANT_IDS_PER_RPC: usize = 1024;
const MAX_TRACKED_GRANT_DEDUP_IDS: usize = 256;
const MAX_TRACKED_RECALL_DEDUP_IDS: usize = 256;

fn track_grant_dedup_id(grant: &mut QuotaGrantRecord, gid: u64) -> bool {
    if !grant.tracked_grant_dedup_ids.contains(&gid) {
        grant.tracked_grant_dedup_ids.push(gid);
        true
    } else {
        false
    }
}

fn track_recall_dedup_id(grant: &mut QuotaGrantRecord, rid: u64) -> bool {
    if !grant.tracked_recall_dedup_ids.contains(&rid) {
        grant.tracked_recall_dedup_ids.push(rid);
        true
    } else {
        false
    }
}

/// Bounds `tracked_grant_dedup_ids` (`<= 256`) and `tracked_recall_dedup_ids` (`<= 256`), deleting
/// evicted `b"KG/{grant_id}"` and `b"KR/{recall_id}"` keys from `state_cf` while NEVER dropping
/// unconfirmed IDs from `pending_confirm_grant_ids` or evicting any ID still referenced by
/// `pending_confirm_grant_ids` or `pending_ack_recalls`. Evicting a `b"KG/"` key advances
/// `evicted_grant_watermark` monotonically so a delayed grant at the same epoch can never resurrect.
fn prune_tracked_grant_dedup_ids<B: KvWriteBatch>(
    cfs: GroupCfHandles,
    batch: &mut B,
    grant: &mut QuotaGrantRecord,
) -> bool {
    let mut dirty = false;
    while grant.tracked_grant_dedup_ids.len() > MAX_TRACKED_GRANT_DEDUP_IDS {
        let evict_pos = grant
            .tracked_grant_dedup_ids
            .iter()
            .enumerate()
            .filter(|(_, gid)| {
                !grant.pending_confirm_grant_ids.contains(gid)
                    && !grant
                        .pending_ack_recalls
                        .values()
                        .any(|d| d.refunded_grant_ids.contains(gid))
            })
            .min_by_key(|(_, gid)| **gid)
            .map(|(idx, _)| idx);
        let Some(pos) = evict_pos else {
            break;
        };
        let evicted_gid = grant.tracked_grant_dedup_ids.remove(pos);
        grant.evicted_grant_watermark = grant.evicted_grant_watermark.max(evicted_gid);
        batch.delete(cfs.state_cf, &encode_u64_key3(b"KG/", evicted_gid));
        dirty = true;
    }
    while grant.tracked_recall_dedup_ids.len() > MAX_TRACKED_RECALL_DEDUP_IDS {
        let evict_pos = grant
            .tracked_recall_dedup_ids
            .iter()
            .position(|rid| !grant.pending_ack_recalls.contains_key(rid));
        let Some(pos) = evict_pos else {
            break;
        };
        let evicted_rid = grant.tracked_recall_dedup_ids.remove(pos);
        batch.delete(cfs.state_cf, &encode_u64_key3(b"KR/", evicted_rid));
        dirty = true;
    }
    dirty
}

/// Idempotently installs a pre-allocated `Quota Grant` batch onto a remote shard (`ADR-0016`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn apply_install_quota_grant<K: KvEngine>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    resp: AcquireQuotaGrantResp,
    confirmed_grant_ids: &[u64],
    detach_inodes: &[InodeId],
    detach_dirs: &[InodeId],
) -> Result<Vec<u8>> {
    if !resp.has_quota && resp.quota_epoch == 0 {
        // `resp.quota_root_ino` was permanently deleted on its home shard: purge any residual
        // `KQ/`/`KG/`/`KR/` state without writing new grant keys, and detach orphaned
        // `quota_root_ino` references on the local target inodes/directories so open-unlinked
        // files in Trash never loop on `QUOTA_GRANT_NEEDED` or leak zombie grant keys!
        purge_remote_quota_grant_keys(kv, cfs, batch, resp.quota_root_ino).await?;
        batch.delete(cfs.state_cf, &encode_u64_key3(b"KG/", resp.grant_id));
        for &cid in confirmed_grant_ids {
            batch.delete(cfs.state_cf, &encode_u64_key3(b"KG/", cid));
        }
        for &ino in detach_inodes {
            if let Some(mut attr) = fsm.load_inode(kv, cfs, ino).await?
                && attr.quota_root_ino == Some(resp.quota_root_ino)
            {
                attr.quota_root_ino = None;
                stage_inode_quota_reserved_bytes(cfs, batch, ino, 0);
                fsm.stage_inode(cfs, batch, &attr)?;
            }
        }
        for &dir_ino in detach_dirs {
            if let Some(mut dir_attr) = fsm.load_inode(kv, cfs, dir_ino).await?
                && dir_attr.quota_root_ino == Some(resp.quota_root_ino)
            {
                dir_attr.quota_root_ino = None;
                fsm.stage_inode(cfs, batch, &dir_attr)?;
            }
            if let Some(mut dm) = fsm.load_dir_meta(kv, cfs, dir_ino).await?
                && dm.quota_root_ino == Some(resp.quota_root_ino)
            {
                dm.quota_root_ino = None;
                fsm.stage_dir_meta(cfs, batch, dir_ino, &dm)?;
            }
            let pending_key = encode_ino_key3(b"DQ/", dir_ino);
            if let Some(raw_dq) = kv.get(cfs.state_cf, &pending_key).await?
                && let Ok(Some(pq)) = zulufs_common::decode_compact::<Option<InodeId>>(&raw_dq)
                && pq == resp.quota_root_ino
            {
                batch.delete(cfs.state_cf, &pending_key);
            }
        }
        return Ok(Vec::new());
    }

    let mut grant = load_quota_grant(kv, cfs, resp.quota_root_ino).await?;
    let mut grant_dirty = false;
    if !confirmed_grant_ids.is_empty() {
        let prev_len = grant.pending_confirm_grant_ids.len();
        grant
            .pending_confirm_grant_ids
            .retain(|id| *id == resp.grant_id || !confirmed_grant_ids.contains(id));
        if grant.pending_confirm_grant_ids.len() != prev_len {
            grant_dirty = true;
        }
    }
    let dedup_key = encode_u64_key3(b"KG/", resp.grant_id);
    if kv.get(cfs.state_cf, &dedup_key).await?.is_some() {
        grant_dirty |= track_grant_dedup_id(&mut grant, resp.grant_id);
        grant_dirty |= prune_tracked_grant_dedup_ids(cfs, batch, &mut grant);
        if grant_dirty {
            stage_quota_grant(cfs, batch, &grant)?;
        }
        return Ok(Vec::new());
    }
    if resp.grant_id <= grant.evicted_grant_watermark {
        grant_dirty |= prune_tracked_grant_dedup_ids(cfs, batch, &mut grant);
        if grant_dirty {
            stage_quota_grant(cfs, batch, &grant)?;
        }
        return Ok(Vec::new());
    }
    // Strictly reject stale-epoch grant responses so an in-flight earlier-epoch response can NEVER
    // overwrite bounded `max_*_unlimited` flags after `SetDirQuota` / `RecallQuotaGrant` advanced epoch!
    if resp.quota_epoch < grant.quota_epoch {
        batch.put(cfs.state_cf, &dedup_key, &[2u8]);
        track_grant_dedup_id(&mut grant, resp.grant_id);
        prune_tracked_grant_dedup_ids(cfs, batch, &mut grant);
        stage_quota_grant(cfs, batch, &grant)?;
        return Ok(Vec::new());
    }
    grant.quota_epoch = resp.quota_epoch;
    grant.initialized = true;
    grant.unquoted = !resp.has_quota;
    grant.max_bytes_unlimited = resp.max_bytes_unlimited;
    grant.max_inodes_unlimited = resp.max_inodes_unlimited;
    if resp.has_quota {
        grant.avail_bytes = grant.avail_bytes.saturating_add(resp.granted_bytes);
        grant.avail_inodes = grant.avail_inodes.saturating_add(resp.granted_inodes);
    } else {
        grant.avail_bytes = 0;
        grant.avail_inodes = 0;
        grant.net_used_bytes = 0;
        grant.net_used_inodes = 0;
    }
    if !grant.pending_confirm_grant_ids.contains(&resp.grant_id) {
        grant.pending_confirm_grant_ids.push(resp.grant_id);
    }
    batch.put(cfs.state_cf, &dedup_key, &[1u8]);
    track_grant_dedup_id(&mut grant, resp.grant_id);
    prune_tracked_grant_dedup_ids(cfs, batch, &mut grant);
    stage_quota_grant(cfs, batch, &grant)?;
    Ok(Vec::new())
}

/// Atomically recalls idle `Quota Grant` allowance on a remote shard (`ADR-0016`), reconciling
/// any unconfirmed grants so mid-RPC crashes never strand root quota capacity.
pub(crate) async fn apply_recall_quota_grant<K: KvEngine>(
    _fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: RecallQuotaGrantReq,
) -> Result<Vec<u8>> {
    if !req.has_quota
        && req.unconfirmed_grants.is_empty()
        && kv
            .get(cfs.state_cf, &encode_ino_key3(b"KQ/", req.quota_root_ino))
            .await?
            .is_none()
    {
        for &ack_id in &req.acked_recall_ids {
            batch.delete(cfs.state_cf, &encode_u64_key3(b"KR/", ack_id));
        }
        return zulufs_common::encode_compact(&RecallQuotaGrantResp::default());
    }

    let mut grant = load_quota_grant(kv, cfs, req.quota_root_ino).await?;
    let mut pruned_acked = false;
    for &ack_id in &req.acked_recall_ids {
        if grant.pending_ack_recalls.remove(&ack_id).is_some() {
            pruned_acked = true;
        }
        let prev_tracked = grant.tracked_recall_dedup_ids.len();
        grant.tracked_recall_dedup_ids.retain(|&id| id != ack_id);
        if grant.tracked_recall_dedup_ids.len() != prev_tracked {
            pruned_acked = true;
        }
        batch.delete(cfs.state_cf, &encode_u64_key3(b"KR/", ack_id));
    }

    let self_acked = req.acked_recall_ids.contains(&req.recall_id);
    let recall_dedup = encode_u64_key3(b"KR/", req.recall_id);
    if let Some(cached) = kv.get(cfs.state_cf, &recall_dedup).await? {
        let mut replay_dirty = pruned_acked;
        if pruned_acked {
            grant.recall_seq = grant.recall_seq.saturating_add(1);
        }
        if !self_acked {
            replay_dirty |= track_recall_dedup_id(&mut grant, req.recall_id);
        }
        replay_dirty |= prune_tracked_grant_dedup_ids(cfs, batch, &mut grant);
        if replay_dirty {
            stage_quota_grant(cfs, batch, &grant)?;
        }
        if pruned_acked
            && let Ok(mut resp) = zulufs_common::decode_compact::<RecallQuotaGrantResp>(&cached)
        {
            resp.pending_recalls = grant.pending_ack_recalls.values().cloned().collect();
            resp.response_seq = grant.recall_seq;
            let encoded = zulufs_common::encode_compact(&resp)?;
            if !self_acked {
                batch.put(cfs.state_cf, &recall_dedup, &encoded);
            }
            return Ok(encoded);
        }
        if self_acked {
            let resp = RecallQuotaGrantResp {
                recalled_bytes: 0,
                recalled_inodes: 0,
                net_unlimited_bytes: 0,
                net_unlimited_inodes: 0,
                pending_recalls: grant.pending_ack_recalls.values().cloned().collect(),
                flushed_outbox_items: 0,
                response_seq: grant.recall_seq,
            };
            return zulufs_common::encode_compact(&resp);
        }
        return Ok(cached.to_vec());
    }
    if self_acked {
        let mut dirty = pruned_acked;
        if pruned_acked {
            grant.recall_seq = grant.recall_seq.saturating_add(1);
        }
        dirty |= prune_tracked_grant_dedup_ids(cfs, batch, &mut grant);
        if dirty {
            stage_quota_grant(cfs, batch, &grant)?;
        }
        let resp = RecallQuotaGrantResp {
            recalled_bytes: 0,
            recalled_inodes: 0,
            net_unlimited_bytes: 0,
            net_unlimited_inodes: 0,
            pending_recalls: grant.pending_ack_recalls.values().cloned().collect(),
            flushed_outbox_items: 0,
            response_seq: grant.recall_seq,
        };
        return zulufs_common::encode_compact(&resp);
    }

    let mut recalled_bytes = 0u64;
    let mut recalled_inodes = 0u64;
    let mut refunded_grant_ids = Vec::new();
    let mut _grant_dirty = pruned_acked;

    // 1. Reconcile any unconfirmed grants from root:
    //    - `[1u8]` = installed locally (never refund, AND pin against FIFO eviction via
    //                `pending_ack_recalls` until root commits `ReleaseRecalledQuota` and acks
    //                `req.recall_id`, preventing delayed/retried recalls from seeing `None` and
    //                double-refunding after `> 256` subsequent grants!).
    //    - `[3u8]` = already refunded in an earlier `RecallQuotaGrant` (never double-refund; pin
    //                in `pending_ack_recalls` until root confirms receipt!).
    //    - `None` with `grant_id <= evicted_grant_watermark` = already evicted from the bounded
    //                `b"KG/"` window (never interpret as uninstalled/refundable, matching
    //                `apply_install_quota_grant`!).
    //    - `None` (above watermark) or `[2u8]` = uninstalled or stale-epoch rejected; transition
    //                to `[3u8]` and refund once in this recall's persisted `PendingRecalledDelta`!
    for spec in &req.unconfirmed_grants {
        let gkey = encode_u64_key3(b"KG/", spec.grant_id);
        let state = kv.get(cfs.state_cf, &gkey).await?;
        let evicted_grant = state.is_none() && spec.grant_id <= grant.evicted_grant_watermark;
        let installed_or_already_refunded = evicted_grant
            || state
                .as_ref()
                .is_some_and(|v| matches!(v.as_ref(), [1u8] | [3u8]));
        if !installed_or_already_refunded {
            batch.put(cfs.state_cf, &gkey, &[3u8]);
            recalled_bytes = recalled_bytes.saturating_add(spec.granted_bytes);
            recalled_inodes = recalled_inodes.saturating_add(spec.granted_inodes);
            refunded_grant_ids.push(spec.grant_id);
            _grant_dirty = true;
        } else if !evicted_grant
            && !grant
                .pending_ack_recalls
                .values()
                .any(|d| d.refunded_grant_ids.contains(&spec.grant_id))
        {
            refunded_grant_ids.push(spec.grant_id);
            _grant_dirty = true;
        }
        if !evicted_grant && (state.is_some() || !installed_or_already_refunded) {
            _grant_dirty |= track_grant_dedup_id(&mut grant, spec.grant_id);
        }
        let prev_len = grant.pending_confirm_grant_ids.len();
        grant
            .pending_confirm_grant_ids
            .retain(|&id| id != spec.grant_id);
        if grant.pending_confirm_grant_ids.len() != prev_len {
            _grant_dirty = true;
        }
    }

    // 2. Fence stale-epoch recall packets (`expected_quota_epoch < grant.quota_epoch`) so a
    //    delayed recall from an older epoch or stepped-down leader NEVER drains fresh grants
    //    installed at a newer epoch!
    if req.expected_quota_epoch > 0 && grant.quota_epoch > req.expected_quota_epoch {
        grant.recall_seq = grant.recall_seq.saturating_add(1);
        let this_seq = grant.recall_seq;
        if recalled_bytes > 0 || recalled_inodes > 0 || !refunded_grant_ids.is_empty() {
            grant.pending_ack_recalls.insert(
                req.recall_id,
                zulufs_common::PendingRecalledDelta {
                    recall_id: req.recall_id,
                    recalled_bytes,
                    recalled_inodes,
                    net_unlimited_bytes: 0,
                    net_unlimited_inodes: 0,
                    refunded_grant_ids,
                    recall_seq: this_seq,
                },
            );
        }
        track_recall_dedup_id(&mut grant, req.recall_id);
        prune_tracked_grant_dedup_ids(cfs, batch, &mut grant);
        stage_quota_grant(cfs, batch, &grant)?;
        let pending_recalls: Vec<zulufs_common::PendingRecalledDelta> =
            grant.pending_ack_recalls.values().cloned().collect();
        let resp = RecallQuotaGrantResp {
            recalled_bytes,
            recalled_inodes,
            net_unlimited_bytes: 0,
            net_unlimited_inodes: 0,
            pending_recalls,
            flushed_outbox_items: 0,
            response_seq: this_seq,
        };
        let encoded = zulufs_common::encode_compact(&resp)?;
        batch.put(cfs.state_cf, &recall_dedup, &encoded);
        return Ok(encoded);
    }

    // 3. Recall idle `avail_*` above `(keep_max_bytes, keep_max_inodes)`, flush any accumulated
    //    unlimited-dimension deltas back to `quota_root_ino.home_shard()`, and ALWAYS advance
    //    `grant.quota_epoch` (even when previously uninitialized) so late in-flight grants from
    //    an earlier epoch are strictly fenced and subsequent credits stay synchronous!
    let mut flushed_ub = 0i64;
    let mut flushed_ui = 0i64;
    if grant.initialized {
        if grant.avail_bytes > req.keep_max_bytes {
            let take_b = grant.avail_bytes - req.keep_max_bytes;
            grant.avail_bytes = req.keep_max_bytes;
            recalled_bytes = recalled_bytes.saturating_add(take_b);
        }
        if grant.avail_inodes > req.keep_max_inodes {
            let take_i = grant.avail_inodes - req.keep_max_inodes;
            grant.avail_inodes = req.keep_max_inodes;
            recalled_inodes = recalled_inodes.saturating_add(take_i);
        }
        flushed_ub = std::mem::take(&mut grant.net_used_bytes);
        flushed_ui = std::mem::take(&mut grant.net_used_inodes);
    }
    if req.expected_quota_epoch >= grant.quota_epoch {
        let policy_changed = req.expected_quota_epoch > grant.quota_epoch
            || grant.max_bytes_unlimited != req.max_bytes_unlimited
            || grant.unquoted == req.has_quota;
        // Only explicitly confirmed IDs (in `apply_install_quota_grant`) or explicitly reconciled
        // IDs (in `req.unconfirmed_grants` above) may be removed from `pending_confirm_grant_ids`
        // so concurrently installed grants omitted from this recall's snapshot retain eviction pins.
        grant.quota_epoch = req.expected_quota_epoch;
        if req.has_quota {
            grant.initialized = true;
            grant.unquoted = false;
            grant.max_bytes_unlimited = req.max_bytes_unlimited;
            grant.max_inodes_unlimited = req.max_inodes_unlimited;
        } else if req.expected_quota_epoch > 0 {
            grant.initialized = true;
            grant.unquoted = true;
            grant.max_bytes_unlimited = true;
            grant.max_inodes_unlimited = true;
            grant.avail_bytes = 0;
            grant.avail_inodes = 0;
        } else {
            grant.initialized = false;
            grant.unquoted = false;
            grant.avail_bytes = 0;
            grant.avail_inodes = 0;
        }
        if policy_changed {
            let _ = bump_shard_write_cap_epoch(kv, cfs, batch).await?;
        }
    }
    grant.recall_seq = grant.recall_seq.saturating_add(1);
    let this_seq = grant.recall_seq;
    if recalled_bytes > 0
        || recalled_inodes > 0
        || flushed_ub != 0
        || flushed_ui != 0
        || !refunded_grant_ids.is_empty()
    {
        grant.pending_ack_recalls.insert(
            req.recall_id,
            zulufs_common::PendingRecalledDelta {
                recall_id: req.recall_id,
                recalled_bytes,
                recalled_inodes,
                net_unlimited_bytes: flushed_ub,
                net_unlimited_inodes: flushed_ui,
                refunded_grant_ids,
                recall_seq: this_seq,
            },
        );
    }
    track_recall_dedup_id(&mut grant, req.recall_id);
    prune_tracked_grant_dedup_ids(cfs, batch, &mut grant);
    let pending_recalls: Vec<zulufs_common::PendingRecalledDelta> =
        grant.pending_ack_recalls.values().cloned().collect();
    stage_quota_grant(cfs, batch, &grant)?;

    let resp = RecallQuotaGrantResp {
        recalled_bytes,
        recalled_inodes,
        net_unlimited_bytes: flushed_ub,
        net_unlimited_inodes: flushed_ui,
        pending_recalls,
        flushed_outbox_items: 0,
        response_seq: this_seq,
    };
    let encoded = zulufs_common::encode_compact(&resp)?;
    batch.put(cfs.state_cf, &recall_dedup, &encoded);
    Ok(encoded)
}

fn encode_recall_release_dedup_key(recall_id: u64) -> [u8; 12] {
    let mut rkey = [0u8; 12];
    rkey[0..4].copy_from_slice(b"KRR/");
    rkey[4..12].copy_from_slice(&recall_id.to_be_bytes());
    rkey
}

/// Credits recalled remote `Quota Grant` capacity back to `quota_root_ino.home_shard()` (`ADR-0016`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn apply_release_recalled_quota<K: KvEngine>(
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    recall_id: u64,
    shard_id: HomeShardId,
    quota_root_ino: InodeId,
    quota_epoch: u64,
    recalled_bytes: u64,
    recalled_inodes: u64,
    flushed_unlimited_bytes: i64,
    flushed_unlimited_inodes: i64,
    uninstalled_grant_ids: &[u64],
    pending_recalls: &[zulufs_common::PendingRecalledDelta],
    response_seq: u64,
) -> Result<Vec<u8>> {
    let fallback_single;
    let deltas: &[zulufs_common::PendingRecalledDelta] = if !pending_recalls.is_empty() {
        pending_recalls
    } else if recalled_bytes > 0
        || recalled_inodes > 0
        || flushed_unlimited_bytes != 0
        || flushed_unlimited_inodes != 0
    {
        fallback_single = [zulufs_common::PendingRecalledDelta {
            recall_id,
            recalled_bytes,
            recalled_inodes,
            net_unlimited_bytes: flushed_unlimited_bytes,
            net_unlimited_inodes: flushed_unlimited_inodes,
            refunded_grant_ids: Vec::new(),
            recall_seq: 0,
        }];
        &fallback_single
    } else {
        &[]
    };

    let mut quota_opt = load_dir_quota(kv, cfs, quota_root_ino).await?;
    let mut ledger = load_quota_ledger(kv, cfs, quota_root_ino).await?;
    if quota_opt.is_none()
        && kv
            .get(cfs.state_cf, &encode_ino_key(b"I/", quota_root_ino))
            .await?
            .is_none()
    {
        for acked_ids in ledger.acked_recalls_by_shard.values() {
            for &rid in acked_ids {
                batch.delete(cfs.state_cf, &encode_recall_release_dedup_key(rid));
            }
        }
        batch.delete(cfs.state_cf, &encode_ino_key3(b"KL/", quota_root_ino));
        return Ok(Vec::new());
    }

    let last_rel = ledger
        .last_release_seq_by_shard
        .get(&shard_id)
        .copied()
        .unwrap_or(0);
    if (response_seq > 0 && response_seq <= last_rel) || (response_seq == 0 && last_rel > 0) {
        return Ok(Vec::new());
    }

    // Prune previously acknowledged `recall_id`s that the remote shard has already dropped from
    // `pending_recalls` (including when `pending_recalls` drains completely empty!), keeping both
    // `acked_recalls_by_shard` and `b"KRR/"` strictly bounded to `0` at steady state.
    if let Some(acked_vec) = ledger.acked_recalls_by_shard.get_mut(&shard_id) {
        let still_pending: std::collections::BTreeSet<u64> =
            deltas.iter().map(|d| d.recall_id).collect();
        let mut kept = Vec::with_capacity(acked_vec.len());
        for old_id in acked_vec.drain(..) {
            if still_pending.contains(&old_id) {
                kept.push(old_id);
            } else {
                batch.delete(cfs.state_cf, &encode_recall_release_dedup_key(old_id));
            }
        }
        *acked_vec = kept;
    }

    let mut sorted_deltas: Vec<&zulufs_common::PendingRecalledDelta> = deltas.iter().collect();
    sorted_deltas.sort_by_key(|d| (d.recall_seq, d.recall_id));
    let mut applied_seq = ledger
        .applied_recall_seq_by_shard
        .get(&shard_id)
        .copied()
        .unwrap_or(0);

    let mut quota_dirty = false;
    for delta in sorted_deltas {
        let rkey = encode_recall_release_dedup_key(delta.recall_id);
        let already_fenced = delta.recall_seq > 0 && delta.recall_seq <= applied_seq;
        if !already_fenced && kv.get(cfs.state_cf, &rkey).await?.is_none() {
            if let Some(ref mut quota) = quota_opt {
                quota.used_bytes = quota.used_bytes.saturating_sub(delta.recalled_bytes);
                quota.used_inodes = quota.used_inodes.saturating_sub(delta.recalled_inodes);
                if delta.net_unlimited_bytes >= 0 {
                    quota.used_bytes = quota
                        .used_bytes
                        .saturating_add(delta.net_unlimited_bytes as u64);
                } else {
                    quota.used_bytes = quota
                        .used_bytes
                        .saturating_sub(delta.net_unlimited_bytes.unsigned_abs());
                }
                if delta.net_unlimited_inodes >= 0 {
                    quota.used_inodes = quota
                        .used_inodes
                        .saturating_add(delta.net_unlimited_inodes as u64);
                } else {
                    quota.used_inodes = quota
                        .used_inodes
                        .saturating_sub(delta.net_unlimited_inodes.unsigned_abs());
                }
                quota_dirty = true;
            }
            let entry = ledger.grants_by_shard.entry(shard_id).or_insert((0, 0));
            entry.0 = entry.0.saturating_sub(delta.recalled_bytes);
            entry.1 = entry.1.saturating_sub(delta.recalled_inodes);
            for gid in &delta.refunded_grant_ids {
                ledger.unconfirmed_grants.remove(gid);
            }
            batch.put(cfs.state_cf, &rkey, &[1u8]);
            if delta.recall_seq > 0 {
                applied_seq = applied_seq.max(delta.recall_seq);
            }
        }
        let acked_list = ledger.acked_recalls_by_shard.entry(shard_id).or_default();
        if !acked_list.contains(&delta.recall_id) {
            acked_list.push(delta.recall_id);
        }
    }

    if quota_dirty && let Some(ref quota) = quota_opt {
        stage_dir_quota(cfs, batch, quota)?;
    }
    for gid in uninstalled_grant_ids {
        ledger.unconfirmed_grants.remove(gid);
    }
    ledger.grants_by_shard.entry(shard_id).or_insert((0, 0));
    let ep = ledger.synced_epoch_by_shard.entry(shard_id).or_insert(0);
    *ep = (*ep).max(quota_epoch);
    if applied_seq > 0 {
        ledger
            .applied_recall_seq_by_shard
            .insert(shard_id, applied_seq);
    }
    if response_seq > 0 {
        ledger
            .last_release_seq_by_shard
            .insert(shard_id, last_rel.max(response_seq));
    }
    stage_quota_ledger(cfs, batch, quota_root_ino, &ledger)?;
    Ok(Vec::new())
}

/// Executes an idempotent `CrossShardOutboxItem` on this shard (deduped via `b"V/{op_id}"` AND
/// monotonic sender-ACK watermark `b"VW/{sender_shard}"`, `ADR-0016`).
pub(crate) async fn apply_outbox_op<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: ApplyOutboxOpReq,
    ts_ms: u64,
    now_ns: i64,
) -> Result<Vec<u8>> {
    let op_id = req.item.op_id;
    let (op_sender, is_saga, seq) = decode_scoped_op_id(op_id);
    if let Some(in_wm) = req.sender_acked_watermark {
        validate_outbox_ack_watermark(in_wm)?;
    }
    let mut persisted_wm = load_dedup_watermark(kv, cfs, op_sender).await?;
    let eff_acked_outbox = match req.sender_acked_watermark {
        Some(in_wm) if in_wm.sender_shard == op_sender => persisted_wm
            .acked_outbox_seq
            .max(in_wm.acked_outbox_seq.min(persisted_wm.max_seen_outbox_seq)),
        _ => persisted_wm.acked_outbox_seq,
    };
    let eff_acked_saga = match req.sender_acked_watermark {
        Some(in_wm) if in_wm.sender_shard == op_sender => persisted_wm
            .acked_saga_seq
            .max(in_wm.acked_saga_seq.min(persisted_wm.max_seen_saga_seq)),
        _ => persisted_wm.acked_saga_seq,
    };
    let already_pruned_by_wm = if is_saga {
        seq > 0 && seq <= eff_acked_saga
    } else {
        seq > 0 && seq <= eff_acked_outbox
    };
    let existing_dedup = kv.get(cfs.state_cf, &encode_u64_key(b"V/", op_id)).await?;
    if existing_dedup.as_ref().is_some_and(|v| v.as_ref() == [2u8])
        && matches!(req.item.op, CrossShardOutboxOp::IncrementNlink { .. })
    {
        return Err(ZulufsError::StaleHandle(
            "cross-shard IncrementNlink fenced by prior rollback".into(),
        ));
    }
    if already_pruned_by_wm || existing_dedup.is_some() {
        let mut seen_dirty = false;
        if existing_dedup.is_some() && seq > 0 && seq <= MAX_SCOPED_OP_SEQ {
            if is_saga {
                if seq > persisted_wm.max_seen_saga_seq {
                    persisted_wm.max_seen_saga_seq = seq;
                    seen_dirty = true;
                }
            } else if seq > persisted_wm.max_seen_outbox_seq {
                persisted_wm.max_seen_outbox_seq = seq;
                seen_dirty = true;
            }
        }
        if let Some(incoming_wm) = req.sender_acked_watermark {
            if incoming_wm.sender_shard == op_sender {
                let _ = prune_dedup_up_to_watermark_with_wm(
                    kv,
                    cfs,
                    batch,
                    &mut persisted_wm,
                    incoming_wm,
                    seen_dirty,
                )
                .await?;
            } else {
                if seen_dirty {
                    stage_dedup_watermark(cfs, batch, op_sender, &persisted_wm)?;
                }
                let _ = prune_dedup_up_to_watermark(kv, cfs, batch, incoming_wm).await?;
            }
        } else if seen_dirty {
            stage_dedup_watermark(cfs, batch, op_sender, &persisted_wm)?;
        }
        return Ok(Vec::new());
    }

    let mut touched_dedup_op_ids = vec![op_id];

    match req.item.op {
        CrossShardOutboxOp::DecrementNlink {
            inode_id,
            quota_root_ino: _hint_qroot,
        } => {
            if let Some(mut attr) = fsm.load_inode(kv, cfs, inode_id).await? {
                attr.nlink = attr.nlink.saturating_sub(1);
                attr.ctime_ns = now_ns;
                if attr.nlink == 0 {
                    let is_orphan = retire_unlinked_inode(fsm, kv, cfs, batch, &attr).await?;
                    if is_orphan {
                        fsm.stage_inode(cfs, batch, &attr)?;
                    } else {
                        if attr.file_type == FileType::Regular && attr.quota_root_ino.is_some() {
                            crate::namespace::fsm_leases::require_and_clear_write_cap_freeze(
                                kv,
                                cfs,
                                batch,
                                attr.inode_id,
                                ts_ms,
                            )
                            .await?;
                        }
                        let qroot = attr.quota_root_ino.take();
                        fsm.stage_inode(cfs, batch, &attr)?;
                        let retired_bytes = retire_inode_quota_bytes(kv, cfs, batch, &attr).await?;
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
                    fsm.stage_inode(cfs, batch, &attr)?;
                }
            }
        }
        CrossShardOutboxOp::IncrementNlink { inode_id } => {
            let mut attr = fsm
                .load_inode(kv, cfs, inode_id)
                .await?
                .ok_or_else(|| ZulufsError::EntryNotFound(format!("{inode_id:?}")))?;
            if attr.nlink == 0 {
                return Err(ZulufsError::EntryNotFound(format!(
                    "cannot hardlink unlinked inode {inode_id:?}"
                )));
            }
            attr.nlink = attr.nlink.saturating_add(1);
            attr.ctime_ns = now_ns;
            fsm.stage_inode(cfs, batch, &attr)?;
        }
        CrossShardOutboxOp::RollbackIncrementNlink {
            inode_id,
            inc_op_id,
            quota_root_ino: _hint_qroot,
        } => {
            touched_dedup_op_ids.push(inc_op_id);
            let inc_key = encode_u64_key(b"V/", inc_op_id);
            match kv.get(cfs.state_cf, &inc_key).await? {
                Some(v) if v.as_ref() == [1u8] => {
                    batch.put(cfs.state_cf, &inc_key, &[3u8]);
                    if let Some(mut attr) = fsm.load_inode(kv, cfs, inode_id).await? {
                        attr.nlink = attr.nlink.saturating_sub(1);
                        attr.ctime_ns = now_ns;
                        if attr.nlink == 0 {
                            let is_orphan =
                                retire_unlinked_inode(fsm, kv, cfs, batch, &attr).await?;
                            if is_orphan {
                                fsm.stage_inode(cfs, batch, &attr)?;
                            } else {
                                if attr.file_type == FileType::Regular
                                    && attr.quota_root_ino.is_some()
                                {
                                    crate::namespace::fsm_leases::require_and_clear_write_cap_freeze(
                                        kv,
                                        cfs,
                                        batch,
                                        attr.inode_id,
                                        ts_ms,
                                    )
                                    .await?;
                                }
                                let qroot = attr.quota_root_ino.take();
                                fsm.stage_inode(cfs, batch, &attr)?;
                                let retired_bytes =
                                    retire_inode_quota_bytes(kv, cfs, batch, &attr).await?;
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
                            fsm.stage_inode(cfs, batch, &attr)?;
                        }
                    }
                }
                None => {
                    // `inc_op_id` never committed: pre-tombstone `b"V/{inc_op_id}" = [2u8]` so any
                    // delayed in-flight `IncrementNlink(inc_op_id)` is strictly rejected!
                    batch.put(cfs.state_cf, &inc_key, &[2u8]);
                }
                Some(_) => {}
            }
        }
        CrossShardOutboxOp::UpdateDirParent {
            dir_ino,
            new_parent,
            expected_old_parent,
            src_parent,
            observed_parent_gen,
            lock_intent_id,
            dir_lock_expires_at_ms,
        } => {
            if let Some(lock_exp_ms) = dir_lock_expires_at_ms {
                if ts_ms >= lock_exp_ms {
                    return Err(ZulufsError::Busy(
                        "UpdateDirParent directory rename lock lease expired before Raft commit"
                            .into(),
                    ));
                }
                let Some(expected_intent) = lock_intent_id else {
                    return Err(ZulufsError::Busy(
                        "UpdateDirParent missing lock_intent_id for fenced parent update".into(),
                    ));
                };
                let self_shard = fsm.config().home_shard;
                for ino in [dir_ino, new_parent] {
                    if ino == InodeId::ROOT || ino.home_shard() != self_shard {
                        continue;
                    }
                    let key = encode_ino_key3(b"DL/", ino);
                    let valid = match kv.get(cfs.state_cf, &key).await? {
                        Some(raw) => zulufs_common::decode_compact::<DirRenameLockRecord>(&raw)
                            .is_ok_and(|lk| {
                                lk.intent_id == expected_intent && ts_ms < lk.expires_at_ms
                            }),
                        None => false,
                    };
                    if !valid {
                        return Err(ZulufsError::Busy(format!(
                            "UpdateDirParent rename lock for {ino:?} intent {expected_intent} is missing, expired, or held by another intent"
                        )));
                    }
                }
            }
            if new_parent != dir_ino
                && let Some(mut dm) = fsm.load_dir_meta(kv, cfs, dir_ino).await?
            {
                let cur_gen = load_dir_parent_gen(kv, cfs, dir_ino).await?;
                let can_apply = match observed_parent_gen {
                    Some(obs_gen) => {
                        let obs_parent = expected_old_parent.or(src_parent);
                        let direct_match =
                            cur_gen == obs_gen && obs_parent.is_none_or(|op| dm.parent_ino == op);
                        let crash_recovery_match = match (obs_parent, src_parent) {
                            (Some(op), Some(sp)) if op != sp => {
                                cur_gen == obs_gen.saturating_add(1) && dm.parent_ino == sp
                            }
                            _ => false,
                        };
                        direct_match || crash_recovery_match
                    }
                    None => expected_old_parent.is_none_or(|exp| dm.parent_ino == exp),
                };
                if can_apply {
                    dm.parent_ino = new_parent;
                    fsm.stage_dir_meta(cfs, batch, dir_ino, &dm)?;
                    stage_dir_parent_gen(cfs, batch, dir_ino, cur_gen.saturating_add(1));
                }
            }
        }
        CrossShardOutboxOp::UpdateDirPartitionTable {
            dir_ino,
            old_range_start,
            old_range_end,
            mut new_left,
            mut new_right,
        } => {
            if let Some(mut dm) = fsm.load_dir_meta(kv, cfs, dir_ino).await? {
                let self_shard = fsm.config().home_shard;
                let is_home = self_shard == dir_ino.home_shard();
                let valid_geometry = old_range_start <= old_range_end
                    && new_left.start_hash == old_range_start
                    && new_left.start_hash <= new_left.end_hash
                    && new_right.start_hash <= new_right.end_hash
                    && new_right.end_hash == old_range_end
                    && new_left.end_hash.checked_add(1) == Some(new_right.start_hash);
                let mut overlapping: Vec<zulufs_common::DirectoryPartitionRange> = dm
                    .partitions
                    .iter()
                    .copied()
                    .filter(|p| p.start_hash <= old_range_end && p.end_hash >= old_range_start)
                    .collect();
                overlapping.sort_by_key(|p| p.start_hash);
                let exact_bounds_and_contiguous = !overlapping.is_empty()
                    && overlapping.first().unwrap().start_hash == old_range_start
                    && overlapping.last().unwrap().end_hash == old_range_end
                    && overlapping
                        .windows(2)
                        .all(|w| w[0].end_hash.checked_add(1) == Some(w[1].start_hash));
                let has_source_owner = overlapping.iter().any(|p| {
                    p.owner_shard == new_left.owner_shard
                        && p.partition_epoch < new_left.partition_epoch
                });
                let all_valid_predecessors = overlapping.iter().all(|p| {
                    (p.owner_shard == new_left.owner_shard
                        && p.partition_epoch < new_left.partition_epoch)
                        || (p.owner_shard == self_shard
                            && (p.partition_epoch < new_left.partition_epoch
                                || (new_right.owner_shard == self_shard
                                    && p.start_hash == new_right.start_hash
                                    && p.end_hash == new_right.end_hash
                                    && p.partition_epoch <= new_right.partition_epoch)))
                });
                if valid_geometry
                    && exact_bounds_and_contiguous
                    && has_source_owner
                    && all_valid_predecessors
                {
                    if is_home {
                        let mut pending_aborts =
                            load_home_pending_split_aborts(kv, cfs, dir_ino).await?;
                        if !pending_aborts.is_empty() {
                            for part in [&mut new_left, &mut new_right] {
                                for &(ab_owner, ab_s, ab_e, ab_ep) in &pending_aborts {
                                    if ab_owner == part.owner_shard
                                        && ab_s <= part.end_hash
                                        && ab_e >= part.start_hash
                                        && ab_ep > part.partition_epoch
                                    {
                                        part.partition_epoch = ab_ep;
                                    }
                                }
                            }
                        }
                        // Replace `[old_range_start..=old_range_end]` strictly without ever creating
                        // overlapping partition intervals (`R5 Blocking 2`).
                        dm.partitions.retain(|p| {
                            p.end_hash < old_range_start || p.start_hash > old_range_end
                        });
                        dm.partitions.push(new_left);
                        dm.partitions.push(new_right);
                        dm.partitions.sort_by_key(|p| p.start_hash);

                        if !pending_aborts.is_empty() {
                            let prev_ab_len = pending_aborts.len();
                            pending_aborts.retain(|&(ab_owner, ab_s, ab_e, ab_ep)| {
                                let mut rem = vec![(ab_s, ab_e)];
                                for p in &dm.partitions {
                                    if (p.owner_shard == ab_owner && p.partition_epoch >= ab_ep)
                                        || p.partition_epoch > ab_ep
                                    {
                                        rem = subtract_u16_range(rem, p.start_hash, p.end_hash);
                                    }
                                }
                                !rem.is_empty()
                            });
                            if pending_aborts.len() != prev_ab_len {
                                stage_home_pending_split_aborts(
                                    cfs,
                                    batch,
                                    dir_ino,
                                    &pending_aborts,
                                )?;
                            }
                        }

                        let mut displaced =
                            load_home_displaced_partitions(kv, cfs, dir_ino).await?;
                        if !displaced.is_empty() {
                            let prev_disp_len = displaced.len();
                            displaced.retain(|orig| {
                                !(orig.start_hash <= old_range_end
                                    && orig.end_hash >= old_range_start)
                                    && dm.partitions.iter().any(|p| {
                                        p.owner_shard == self_shard
                                            && p.start_hash <= orig.end_hash
                                            && p.end_hash >= orig.start_hash
                                    })
                            });
                            if displaced.len() != prev_disp_len {
                                stage_home_displaced_partitions(cfs, batch, dir_ino, &displaced)?;
                            }
                        }
                    } else {
                        dm.partitions.retain(|p| {
                            p.end_hash < old_range_start || p.start_hash > old_range_end
                        });
                        dm.partitions.push(new_left);
                        dm.partitions.push(new_right);
                        dm.partitions.sort_by_key(|p| p.start_hash);
                    }
                    if dm.staging_partition.is_some_and(|sp| {
                        sp.start_hash == new_right.start_hash && sp.end_hash == new_right.end_hash
                    }) {
                        dm.staging_partition = None;
                    }
                    if let Some((is, ie)) = dm.installing_subrange
                        && dm.staging_partition.is_none_or(|sp| {
                            sp.end_hash < old_range_start || sp.start_hash > old_range_end
                        })
                    {
                        let rem =
                            subtract_u16_range(vec![(is, ie)], old_range_start, old_range_end);
                        if rem.is_empty() {
                            dm.installing_subrange = None;
                            dm.installing_expires_ms = 0;
                        } else {
                            dm.installing_subrange =
                                Some((rem.first().unwrap().0, rem.last().unwrap().1));
                        }
                    }
                    let qroot = dm.quota_root_ino;
                    fsm.stage_dir_meta(cfs, batch, dir_ino, &dm)?;

                    // If `SetDirQuota` committed on `dir_ino.home_shard()` before a cascading remote split's
                    // `UpdateDirPartitionTable` arrived, durably propagate `SetPartitionQuotaRoot` to the
                    // newly-added partition shard(s) in the SAME atomic batch!
                    if qroot.is_some() {
                        let mut targets: Vec<HomeShardId> = Vec::new();
                        for sh in [new_left.owner_shard, new_right.owner_shard] {
                            if sh != self_shard && !targets.contains(&sh) {
                                targets.push(sh);
                            }
                        }
                        if !targets.is_empty() {
                            let mut counters = fsm.load_counters(kv, cfs).await?;
                            for &sh in &targets {
                                stage_outbox_item(
                                    self_shard,
                                    cfs,
                                    batch,
                                    &mut counters,
                                    sh,
                                    CrossShardOutboxOp::SetPartitionQuotaRoot {
                                        dir_ino,
                                        quota_root_ino: qroot,
                                    },
                                )?;
                            }
                            fsm.stage_counters(cfs, batch, &counters)?;
                            if self_shard == dir_ino.home_shard()
                                && qroot == Some(dir_ino)
                                && load_dir_quota(kv, cfs, dir_ino).await?.is_some()
                            {
                                let mut ledger = load_quota_ledger(kv, cfs, dir_ino).await?;
                                let mut dirty = false;
                                for sh in targets {
                                    if let std::collections::btree_map::Entry::Vacant(e) =
                                        ledger.grants_by_shard.entry(sh)
                                    {
                                        e.insert((0, 0));
                                        dirty = true;
                                    }
                                }
                                if dirty {
                                    stage_quota_ledger(cfs, batch, dir_ino, &ledger)?;
                                }
                            }
                        }
                    }
                }
            }
        }
        CrossShardOutboxOp::AbortPartitionSplit {
            dir_ino,
            start_hash,
            end_hash,
            shipped_epoch,
            restore_owner_shard,
        } => {
            if start_hash > end_hash {
                return Ok(Vec::new());
            }
            let self_shard = fsm.config().home_shard;
            let is_home = self_shard == dir_ino.home_shard();
            let dm_opt = fsm.load_dir_meta(kv, cfs, dir_ino).await?;
            let mut newer_covered: Vec<(u16, u16)> = Vec::new();
            if let Some(ref dm) = dm_opt {
                for p in &dm.partitions {
                    if (is_home || p.owner_shard == self_shard)
                        && p.partition_epoch > shipped_epoch
                        && p.start_hash <= end_hash
                        && p.end_hash >= start_hash
                    {
                        newer_covered
                            .push((p.start_hash.max(start_hash), p.end_hash.min(end_hash)));
                    }
                }
                if let Some(sp) = dm.staging_partition
                    && sp.partition_epoch > shipped_epoch
                    && sp.start_hash <= end_hash
                    && sp.end_hash >= start_hash
                {
                    newer_covered.push((sp.start_hash.max(start_hash), sp.end_hash.min(end_hash)));
                }
            }
            let newer_covered = merge_u16_ranges(newer_covered);
            let mut uncovered_subranges = vec![(start_hash, end_hash)];
            for &(cs, ce) in &newer_covered {
                uncovered_subranges = subtract_u16_range(uncovered_subranges, cs, ce);
            }

            if !uncovered_subranges.is_empty() {
                // Persist per-subrange aborted epoch fences (`b"DA/{dir_ino}"`) for every
                // uncovered subrange even when `DirMeta` does not exist yet or is deleted below,
                // so delayed pre-abort `InstallPartitionEntries(epoch <= shipped_epoch)` packets
                // overlapping any uncovered subrange are strictly rejected!
                let mut aborted_ranges = load_aborted_split_epochs(kv, cfs, dir_ino).await?;
                for &(sub_s, sub_e) in &uncovered_subranges {
                    if let Some(existing) = aborted_ranges
                        .iter_mut()
                        .find(|(s, e, _)| *s == sub_s && *e == sub_e)
                    {
                        existing.2 = existing.2.max(shipped_epoch);
                    } else {
                        if aborted_ranges.len() >= 64 {
                            aborted_ranges.remove(0);
                        }
                        aborted_ranges.push((sub_s, sub_e, shipped_epoch));
                    }
                }
                stage_aborted_split_epochs(cfs, batch, dir_ino, &aborted_ranges)?;
            }

            if let Some(mut dm) = dm_opt {
                let mut dentry_cleanup_ranges = uncovered_subranges.clone();
                let mut dm_changed = !dentry_cleanup_ranges.is_empty();
                if let Some(sp) = dm.staging_partition
                    && sp.partition_epoch <= shipped_epoch
                    && sp.start_hash <= end_hash
                    && sp.end_hash >= start_hash
                {
                    let mut sp_uncovered = vec![(sp.start_hash, sp.end_hash)];
                    for p in &dm.partitions {
                        if p.owner_shard == self_shard && p.partition_epoch > shipped_epoch {
                            sp_uncovered =
                                subtract_u16_range(sp_uncovered, p.start_hash, p.end_hash);
                        }
                    }
                    dentry_cleanup_ranges.extend(sp_uncovered);
                    dm.staging_partition = None;
                    dm_changed = true;
                }
                let dentry_cleanup_ranges = merge_u16_ranges(dentry_cleanup_ranges);
                let mut removed = 0u64;
                for (sub_s, sub_e) in dentry_cleanup_ranges {
                    let mut cursor = 0u64;
                    loop {
                        let page = kv
                            .list_dir(cfs.dir_cf, dir_ino, sub_s..=sub_e, cursor, 1024)
                            .await?;
                        for entry in &page.entries {
                            if let Ok(name) = std::str::from_utf8(&entry.name) {
                                fsm.stage_delete_dentry(cfs, batch, dir_ino, name);
                                removed = removed.saturating_add(1);
                            }
                        }
                        match page.next_cursor {
                            Some(next) => cursor = next,
                            None => break,
                        }
                    }
                }
                dm.local_dentry_count = dm.local_dentry_count.saturating_sub(removed);

                if let Some((is, ie)) = dm.installing_subrange
                    && dm.staging_partition.is_none()
                {
                    let mut rem_inst = vec![(is, ie)];
                    for &(sub_s, sub_e) in &uncovered_subranges {
                        rem_inst = subtract_u16_range(rem_inst, sub_s, sub_e);
                    }
                    if rem_inst.is_empty() {
                        dm.installing_subrange = None;
                        dm.installing_expires_ms = 0;
                        dm_changed = true;
                    } else {
                        let new_bounds = (rem_inst.first().unwrap().0, rem_inst.last().unwrap().1);
                        if new_bounds != (is, ie) {
                            dm.installing_subrange = Some(new_bounds);
                            dm_changed = true;
                        }
                    }
                }

                let mut displaced = if is_home {
                    load_home_displaced_partitions(kv, cfs, dir_ino).await?
                } else {
                    Vec::new()
                };
                let mut reverted_from_self: Vec<(HomeShardId, u16, u16)> = Vec::new();
                let mut rebuilt: Vec<zulufs_common::DirectoryPartitionRange> =
                    Vec::with_capacity(dm.partitions.len() + 2);
                for mut p in dm.partitions.drain(..) {
                    if p.owner_shard == self_shard
                        && p.partition_epoch <= shipped_epoch
                        && p.start_hash <= end_hash
                        && p.end_hash >= start_hash
                    {
                        dm_changed = true;
                        let sub_s = p.start_hash.max(start_hash);
                        let sub_e = p.end_hash.min(end_hash);
                        if p.start_hash < start_hash {
                            let mut left = p;
                            left.end_hash = start_hash - 1;
                            rebuilt.push(left);
                        }
                        if is_home {
                            let (eff_owner, eff_ep) = if let Some(orig) = displaced
                                .iter()
                                .find(|o| o.start_hash <= sub_s && o.end_hash >= sub_e)
                                && orig.owner_shard != restore_owner_shard
                            {
                                // Predecessor's `UpdateDirPartitionTable` transferring ownership to
                                // `restore_owner_shard` has not arrived yet: restore to `orig` so
                                // `all_valid_predecessors` stays valid and buffer `shipped_epoch`
                                // in `b"DH/{dir_ino}"` below!
                                (orig.owner_shard, orig.partition_epoch)
                            } else {
                                (restore_owner_shard, p.partition_epoch.max(shipped_epoch))
                            };
                            reverted_from_self.push((eff_owner, sub_s, sub_e));
                            rebuilt.push(zulufs_common::DirectoryPartitionRange {
                                start_hash: sub_s,
                                end_hash: sub_e,
                                owner_shard: eff_owner,
                                partition_epoch: eff_ep,
                            });
                        }
                        if p.end_hash > end_hash {
                            let mut right = p;
                            right.start_hash = end_hash + 1;
                            rebuilt.push(right);
                        }
                    } else if is_home
                        && restore_owner_shard != self_shard
                        && p.owner_shard == restore_owner_shard
                        && p.start_hash <= end_hash
                        && p.end_hash >= start_hash
                        && p.partition_epoch < shipped_epoch
                    {
                        p.partition_epoch = shipped_epoch;
                        dm_changed = true;
                        rebuilt.push(p);
                    } else {
                        rebuilt.push(p);
                    }
                }
                rebuilt.sort_by_key(|p| p.start_hash);
                if is_home {
                    if !reverted_from_self.is_empty() {
                        let mut merged: Vec<zulufs_common::DirectoryPartitionRange> =
                            Vec::with_capacity(rebuilt.len());
                        for p in rebuilt {
                            let can_coalesce = if let Some(last) = merged.last() {
                                last.owner_shard != self_shard
                                    && last.owner_shard == p.owner_shard
                                    && last.end_hash.checked_add(1) == Some(p.start_hash)
                                    && if !displaced.is_empty() {
                                        displaced.iter().any(|orig| {
                                            orig.owner_shard == p.owner_shard
                                                && last.start_hash >= orig.start_hash
                                                && p.end_hash <= orig.end_hash
                                        })
                                    } else {
                                        reverted_from_self.iter().any(|&(ro, rs, re)| {
                                            ro == p.owner_shard
                                                && (last.end_hash + 1 == rs
                                                    || re.checked_add(1) == Some(p.start_hash))
                                        })
                                    }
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
                    } else {
                        dm.partitions = rebuilt;
                    }

                    if !displaced.is_empty() {
                        let prev_disp_len = displaced.len();
                        displaced.retain(|orig| {
                            dm.partitions.iter().any(|p| {
                                p.owner_shard == self_shard
                                    && p.start_hash <= orig.end_hash
                                    && p.end_hash >= orig.start_hash
                            })
                        });
                        if displaced.len() != prev_disp_len {
                            stage_home_displaced_partitions(cfs, batch, dir_ino, &displaced)?;
                        }
                    }

                    if restore_owner_shard != self_shard {
                        let mut unapplied = vec![(start_hash, end_hash)];
                        for p in &dm.partitions {
                            if (p.owner_shard == restore_owner_shard
                                && p.partition_epoch >= shipped_epoch)
                                || p.partition_epoch > shipped_epoch
                            {
                                unapplied = subtract_u16_range(unapplied, p.start_hash, p.end_hash);
                            }
                        }
                        if !unapplied.is_empty() {
                            let mut pending_aborts =
                                load_home_pending_split_aborts(kv, cfs, dir_ino).await?;
                            for &(us, ue) in &unapplied {
                                if let Some(existing) =
                                    pending_aborts.iter_mut().find(|(sh, s, e, _)| {
                                        *sh == restore_owner_shard && *s == us && *e == ue
                                    })
                                {
                                    existing.3 = existing.3.max(shipped_epoch);
                                } else {
                                    if pending_aborts.len() >= 64 {
                                        pending_aborts.remove(0);
                                    }
                                    pending_aborts.push((
                                        restore_owner_shard,
                                        us,
                                        ue,
                                        shipped_epoch,
                                    ));
                                }
                            }
                            stage_home_pending_split_aborts(cfs, batch, dir_ino, &pending_aborts)?;
                        }
                    }

                    if dm_changed {
                        fsm.stage_dir_meta(cfs, batch, dir_ino, &dm)?;
                    }
                } else {
                    dm.partitions = rebuilt;
                    if dm.partitions.iter().all(|p| p.owner_shard != self_shard)
                        && dm.staging_partition.is_none()
                        && dm.local_dentry_count == 0
                    {
                        fsm.stage_delete_dir_meta(cfs, batch, dir_ino);
                    } else if dm_changed {
                        fsm.stage_dir_meta(cfs, batch, dir_ino, &dm)?;
                    }
                }
            }
        }
        CrossShardOutboxOp::DropEmptyPartition { dir_ino } => {
            let has_local_meta_entries = fsm
                .load_dir_meta(kv, cfs, dir_ino)
                .await?
                .is_some_and(|dm| dm.local_dentry_count > 0);
            let has_local_dir_entries = !kv
                .list_dir(cfs.dir_cf, dir_ino, 0..=u16::MAX, 0, 1)
                .await?
                .entries
                .is_empty();
            if has_local_meta_entries || has_local_dir_entries {
                tracing::warn!(
                    ?dir_ino,
                    has_local_meta_entries,
                    has_local_dir_entries,
                    "skipping DropEmptyPartition because local partition is non-empty"
                );
            } else {
                let mut counters = fsm.load_counters(kv, cfs).await?;
                let mut quota_cache = QuotaBatchCache::default();
                retire_deleted_directory(
                    fsm,
                    kv,
                    cfs,
                    batch,
                    &mut counters,
                    &mut quota_cache,
                    dir_ino,
                )
                .await?;
                fsm.stage_counters(cfs, batch, &counters)?;
            }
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
            let pending_key = encode_ino_key3(b"DQ/", dir_ino);
            if let Some(mut dm) = fsm.load_dir_meta(kv, cfs, dir_ino).await? {
                let prev_qroot = dm.quota_root_ino;
                if quota_root_ino.is_none() && dm.quota_root_ino != Some(dir_ino) {
                    dm.quota_root_ino = None;
                } else {
                    dm.quota_root_ino =
                        merge_dir_quota_root(dir_ino, dm.quota_root_ino, quota_root_ino);
                }
                fsm.stage_dir_meta(cfs, batch, dir_ino, &dm)?;
                batch.delete(cfs.state_cf, &pending_key);
                if dm.quota_root_ino != prev_qroot {
                    let _ = bump_shard_write_cap_epoch(kv, cfs, batch).await?;
                }
            } else {
                let existing_pending = kv
                    .get(cfs.state_cf, &pending_key)
                    .await?
                    .as_deref()
                    .and_then(|raw| zulufs_common::decode_compact::<Option<InodeId>>(raw).ok())
                    .flatten();
                let merged = if quota_root_ino.is_none() && existing_pending != Some(dir_ino) {
                    None
                } else {
                    merge_dir_quota_root(dir_ino, existing_pending, quota_root_ino)
                };
                if merged.is_some() {
                    let raw = zulufs_common::encode_compact(&merged)?;
                    batch.put(cfs.state_cf, &pending_key, &raw);
                } else {
                    batch.delete(cfs.state_cf, &pending_key);
                }
            }
        }
        CrossShardOutboxOp::ConfirmPartitionSplit { dir_ino, partition } => {
            apply_confirm_partition_split(fsm, kv, cfs, batch, dir_ino, partition).await?;
        }
        CrossShardOutboxOp::InstallPreShardedPartition {
            dir_ino,
            parent_ino,
            partition,
            quota_root_ino,
            dir_uid,
            dir_mode,
            dir_owner_version,
        } => {
            match apply_install_partition_entries_inner(
                fsm,
                kv,
                cfs,
                batch,
                InstallPartitionEntriesReq {
                    dir_ino,
                    parent_ino,
                    partition,
                    quota_root_ino,
                    entries: Vec::new(),
                    append_batch: false,
                    final_batch: true,
                },
                ts_ms,
                true,
            )
            .await
            {
                Ok(_) => {
                    if dir_ino.home_shard() != fsm.config().home_shard {
                        let should_stage = match fsm.load_dir_owner_mode(kv, cfs, dir_ino).await? {
                            Some(cur) => cur.version < dir_owner_version,
                            None => true,
                        };
                        if should_stage {
                            fsm.stage_dir_owner_mode(
                                cfs,
                                batch,
                                dir_ino,
                                &DirOwnerMode {
                                    uid: dir_uid,
                                    mode: dir_mode,
                                    version: dir_owner_version,
                                },
                            )?;
                        }
                    }
                }
                Err(ZulufsError::StaleDirPartitionEpoch { .. }) => {}
                Err(other) => return Err(other),
            }
        }
    }

    mark_dedup_done(cfs, batch, op_id);

    // Record receiver-observed `(max_seen_outbox_seq, max_seen_saga_seq)` AND prune acknowledged
    // `b"V/"` dedup keys AFTER executing `req.item.op` so `RollbackIncrementNlink` always inspects
    // unpruned `b"V/{inc_op_id}" = [1u8]` first, incoming watermarks can never jump past unseen
    // sender sequences, and any staged `[3u8]`/`[2u8]`/`[1u8]` key `<= acked` is deleted cleanly!
    let mut seen_by_sender: std::collections::BTreeMap<HomeShardId, (u64, u64)> =
        std::collections::BTreeMap::new();
    for &tid in &touched_dedup_op_ids {
        let (t_sender, t_is_saga, t_seq) = decode_scoped_op_id(tid);
        if t_seq > 0 && t_seq <= MAX_SCOPED_OP_SEQ {
            let entry = seen_by_sender.entry(t_sender).or_insert((0, 0));
            if t_is_saga {
                entry.1 = entry.1.max(t_seq);
            } else {
                entry.0 = entry.0.max(t_seq);
            }
        }
    }
    let mut final_wms: std::collections::BTreeMap<HomeShardId, OutboxDedupWatermarkRecord> =
        std::collections::BTreeMap::new();
    for (sender, (seen_outbox, seen_saga)) in seen_by_sender {
        let mut wm = if sender == op_sender {
            persisted_wm
        } else {
            load_dedup_watermark(kv, cfs, sender).await?
        };
        let mut dirty = false;
        if seen_outbox > wm.max_seen_outbox_seq {
            wm.max_seen_outbox_seq = seen_outbox;
            dirty = true;
        }
        if seen_saga > wm.max_seen_saga_seq {
            wm.max_seen_saga_seq = seen_saga;
            dirty = true;
        }
        if let Some(incoming_wm) = req.sender_acked_watermark
            && incoming_wm.sender_shard == sender
        {
            let _ =
                prune_dedup_up_to_watermark_with_wm(kv, cfs, batch, &mut wm, incoming_wm, dirty)
                    .await?;
        } else if dirty {
            stage_dedup_watermark(cfs, batch, sender, &wm)?;
        }
        final_wms.insert(sender, wm);
    }
    if let Some(incoming_wm) = req.sender_acked_watermark
        && !final_wms.contains_key(&incoming_wm.sender_shard)
    {
        let (wm, _pruned) = prune_dedup_up_to_watermark(kv, cfs, batch, incoming_wm).await?;
        final_wms.insert(incoming_wm.sender_shard, wm);
    }
    for tid in touched_dedup_op_ids {
        let (t_sender, t_is_saga, t_seq) = decode_scoped_op_id(tid);
        let final_wm = match final_wms.get(&t_sender).copied() {
            Some(wm) => wm,
            None if t_sender == op_sender => persisted_wm,
            None => load_dedup_watermark(kv, cfs, t_sender).await?,
        };
        let covered = if t_is_saga {
            t_seq > 0 && t_seq <= final_wm.acked_saga_seq
        } else {
            t_seq > 0 && t_seq <= final_wm.acked_outbox_seq
        };
        if covered {
            batch.delete(cfs.state_cf, &encode_u64_key(b"V/", tid));
        }
    }
    Ok(Vec::new())
}

/// Natively idempotent confirmation lifting `installing_subrange` once `partition` is durably
/// committed on its source shard (`ConfirmPartitionSplit` outbox op & `NsConfirmPartitionSplit` RPC).
pub(crate) async fn apply_confirm_partition_split<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    dir_ino: InodeId,
    partition: zulufs_common::DirectoryPartitionRange,
) -> Result<()> {
    let self_shard = fsm.config().home_shard;
    if let Some(mut dm) = fsm.load_dir_meta(kv, cfs, dir_ino).await?
        && let Some((is, ie)) = dm.installing_subrange
    {
        let has_confirmed_partition = dm.partitions.iter().any(|p| {
            p.owner_shard == self_shard
                && p.start_hash <= partition.end_hash
                && p.end_hash >= partition.start_hash
                && p.partition_epoch >= partition.partition_epoch
        });
        let staging_overlaps = dm.staging_partition.is_some_and(|sp| {
            sp.start_hash <= partition.end_hash && sp.end_hash >= partition.start_hash
        });
        if has_confirmed_partition && !staging_overlaps {
            let rem = subtract_u16_range(vec![(is, ie)], partition.start_hash, partition.end_hash);
            if rem.is_empty() {
                dm.installing_subrange = None;
                dm.installing_expires_ms = 0;
            } else {
                dm.installing_subrange = Some((rem.first().unwrap().0, rem.last().unwrap().1));
            }
            fsm.stage_dir_meta(cfs, batch, dir_ino, &dm)?;
        }
    }
    Ok(())
}

/// Stages a delayed-trash move (`--trash-hours > 0`) at `b"H/{op_id}"` + expiration-timestamp index
/// `b"HE/{expires_at_ms_be8}{op_id_be8}"`, preserving `nlink` and directory quota usage until
/// restored, expired, or quota-pressure evicted (`ADR-0016`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn stage_trash_move<B: KvWriteBatch>(
    fsm: &NamespaceFsm,
    cfs: GroupCfHandles,
    batch: &mut B,
    counters: &mut NamespaceCounters,
    entry: &DirEntry,
    original_parent: InodeId,
    original_name: &str,
    expires_at_ms: u64,
    quota_root_ino: Option<InodeId>,
    quota_bytes: u64,
    unresolved_quota_root: bool,
) -> Result<TrashRecord> {
    let seq = counters.next_outbox_op_id;
    counters.next_outbox_op_id = counters.next_outbox_op_id.saturating_add(1);
    let op_id = make_scoped_op_id(fsm.config().home_shard, seq);
    let trash_name = format!("{expires_at_ms}_{op_id}_{original_name}");
    let rec = TrashRecord {
        op_id,
        inode_id: entry.inode_id,
        file_type: entry.file_type,
        original_parent,
        original_name: original_name.to_owned(),
        trash_name,
        expires_at_ms,
        quota_root_ino,
        quota_bytes,
    };
    let raw = zulufs_common::encode_compact(&rec)?;
    batch.put(cfs.state_cf, &encode_u64_key(b"H/", op_id), &raw);

    let idx_val = TrashExpiryIndexVal { quota_root_ino };
    let idx_raw = zulufs_common::encode_compact(&idx_val)?;
    batch.put(
        cfs.state_cf,
        &encode_trash_expiry_key(expires_at_ms, op_id),
        &idx_raw,
    );
    if unresolved_quota_root {
        batch.put(
            cfs.state_cf,
            &encode_u64_key3(b"HU/", op_id),
            &expires_at_ms.to_be_bytes(),
        );
    }
    fsm.stage_trash_index_op(PendingTrashIndexOp::Insert {
        expires_at_ms,
        op_id,
        quota_root_ino,
        unresolved: unresolved_quota_root,
    });
    Ok(rec)
}

/// Reconciles an unresolved remote-home `Trash Entry`'s authoritative `(quota_root_ino, quota_bytes)`.
pub(crate) async fn apply_reconcile_trash_quota_root<K: KvEngine>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    op_id: u64,
    quota_root_ino: Option<InodeId>,
    quota_bytes: u64,
) -> Result<Vec<u8>> {
    batch.delete(cfs.state_cf, &encode_u64_key3(b"HU/", op_id));
    let key = encode_u64_key(b"H/", op_id);
    let Some(raw) = kv.get(cfs.state_cf, &key).await? else {
        fsm.stage_trash_index_op(PendingTrashIndexOp::ClearUnresolved { op_id });
        return Ok(Vec::new());
    };
    let mut rec: TrashRecord = super::schema::decode_persisted_trash_record(&raw)?;
    let old_quota_root_ino = rec.quota_root_ino;
    rec.quota_root_ino = quota_root_ino;
    rec.quota_bytes = quota_bytes;
    let updated_raw = zulufs_common::encode_compact(&rec)?;
    batch.put(cfs.state_cf, &key, &updated_raw);

    let idx_val = TrashExpiryIndexVal { quota_root_ino };
    let idx_raw = zulufs_common::encode_compact(&idx_val)?;
    batch.put(
        cfs.state_cf,
        &encode_trash_expiry_key(rec.expires_at_ms, rec.op_id),
        &idx_raw,
    );
    fsm.stage_trash_index_op(PendingTrashIndexOp::Reconcile {
        expires_at_ms: rec.expires_at_ms,
        op_id: rec.op_id,
        old_quota_root_ino,
        new_quota_root_ino: quota_root_ino,
    });
    Ok(Vec::new())
}

/// Restores a trashed entry back into its original parent directory on the local shard (`R1 P1-3`).
pub(crate) async fn apply_restore_trash<K: KvEngine + DirIndexStore>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    req: RestoreTrashReq,
    ts_ms: u64,
    now_ns: i64,
) -> Result<Vec<u8>> {
    let key = encode_u64_key(b"H/", req.op_id);
    let raw = kv
        .get(cfs.state_cf, &key)
        .await?
        .ok_or_else(|| ZulufsError::EntryNotFound(format!("trash item {} not found", req.op_id)))?;
    let rec: TrashRecord = super::schema::decode_persisted_trash_record(&raw)?;

    let h16 = dir_name_hash16(rec.original_name.as_bytes());
    let mut dm = fsm
        .load_existing_parent_dir_meta(kv, cfs, rec.original_parent)
        .await?;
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
    if rec.original_parent.home_shard() == fsm.config().home_shard
        && let Some(mut pattr) = fsm.load_inode(kv, cfs, rec.original_parent).await?
    {
        pattr.mtime_ns = now_ns;
        pattr.ctime_ns = now_ns;
        fsm.stage_inode(cfs, batch, &pattr)?;
    }
    batch.delete(cfs.state_cf, &key);
    batch.delete(
        cfs.state_cf,
        &encode_trash_expiry_key(rec.expires_at_ms, rec.op_id),
    );
    batch.delete(cfs.state_cf, &encode_u64_key3(b"HI/", rec.op_id));
    batch.delete(cfs.state_cf, &encode_u64_key3(b"HU/", rec.op_id));
    fsm.stage_trash_index_op(PendingTrashIndexOp::Remove {
        expires_at_ms: rec.expires_at_ms,
        op_id: rec.op_id,
        quota_root_ino: rec.quota_root_ino,
    });
    zulufs_common::encode_compact(&rec)
}

/// Completes a cross-shard `Trash Entry` restore by deleting `b"H/{op_id}"`, `b"HE/{exp}{op_id}"`,
/// and `b"HI/{op_id}"` after the restored dentry is durably installed on the post-split target shard.
pub(crate) async fn apply_complete_cross_shard_trash_restore<K: KvEngine>(
    fsm: &NamespaceFsm,
    kv: &K,
    cfs: GroupCfHandles,
    batch: &mut K::Batch,
    op_id: u64,
) -> Result<Vec<u8>> {
    let key = encode_u64_key(b"H/", op_id);
    batch.delete(cfs.state_cf, &encode_u64_key3(b"HI/", op_id));
    batch.delete(cfs.state_cf, &encode_u64_key3(b"HU/", op_id));
    let Some(raw) = kv.get(cfs.state_cf, &key).await? else {
        fsm.stage_trash_index_op(PendingTrashIndexOp::ClearUnresolved { op_id });
        return Ok(Vec::new());
    };
    let rec: TrashRecord = super::schema::decode_persisted_trash_record(&raw)?;
    batch.delete(cfs.state_cf, &key);
    batch.delete(
        cfs.state_cf,
        &encode_trash_expiry_key(rec.expires_at_ms, rec.op_id),
    );
    fsm.stage_trash_index_op(PendingTrashIndexOp::Remove {
        expires_at_ms: rec.expires_at_ms,
        op_id: rec.op_id,
        quota_root_ino: rec.quota_root_ino,
    });
    zulufs_common::encode_compact(&rec)
}

/// Purges either a specific `op_id` or all expired trash items (`expires_at_ms <= ts_ms`) via the
/// expiration-timestamp index (`O(k_expired)` point lookups, **zero** full-table scans of unexpired
/// items, `ADR-0009`, `ADR-0016`), decrementing `nlink` and retiring unlinked inodes cleanly!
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
        if kv
            .get(cfs.state_cf, &encode_u64_key3(b"HI/", op_id))
            .await?
            .is_none()
        {
            fsm.trash_purge_point_gets.fetch_add(1, Ordering::Relaxed);
            let key = encode_u64_key(b"H/", op_id);
            if let Some(raw) = kv.get(cfs.state_cf, &key).await? {
                let rec: TrashRecord = super::schema::decode_persisted_trash_record(&raw)?;
                to_purge.push(rec);
            }
        }
    } else {
        const MAX_BULK_PURGE_TRASH_PER_BATCH: usize = 256;
        for (exp_ms, op_id) in fsm.expired_trash_op_ids(ts_ms) {
            if to_purge.len() >= MAX_BULK_PURGE_TRASH_PER_BATCH {
                break;
            }
            if kv
                .get(cfs.state_cf, &encode_u64_key3(b"HI/", op_id))
                .await?
                .is_some()
            {
                continue;
            }
            fsm.trash_purge_point_gets.fetch_add(1, Ordering::Relaxed);
            let key = encode_u64_key(b"H/", op_id);
            if let Some(raw) = kv.get(cfs.state_cf, &key).await? {
                let rec: TrashRecord = super::schema::decode_persisted_trash_record(&raw)?;
                if ts_ms >= rec.expires_at_ms {
                    to_purge.push(rec);
                } else {
                    fsm.trash_purge_unexpired_reads
                        .fetch_add(1, Ordering::Relaxed);
                }
            } else {
                batch.delete(cfs.state_cf, &encode_trash_expiry_key(exp_ms, op_id));
                batch.delete(cfs.state_cf, &encode_u64_key3(b"HU/", op_id));
                fsm.stage_trash_index_op(PendingTrashIndexOp::Remove {
                    expires_at_ms: exp_ms,
                    op_id,
                    quota_root_ino: None,
                });
            }
        }
    }

    let mut counters = fsm.load_counters(kv, cfs).await?;
    let mut inode_cache: HashMap<InodeId, Option<InodeAttr>> = HashMap::new();
    let mut quota_cache = QuotaBatchCache::default();
    let mut purged = 0u64;
    for rec in to_purge {
        batch.delete(cfs.state_cf, &encode_u64_key(b"H/", rec.op_id));
        batch.delete(
            cfs.state_cf,
            &encode_trash_expiry_key(rec.expires_at_ms, rec.op_id),
        );
        batch.delete(cfs.state_cf, &encode_u64_key3(b"HU/", rec.op_id));
        fsm.stage_trash_index_op(PendingTrashIndexOp::Remove {
            expires_at_ms: rec.expires_at_ms,
            op_id: rec.op_id,
            quota_root_ino: rec.quota_root_ino,
        });

        if rec.inode_id.home_shard() == fsm.config().home_shard {
            if let std::collections::hash_map::Entry::Vacant(e) = inode_cache.entry(rec.inode_id) {
                let loaded = fsm.load_inode(kv, cfs, rec.inode_id).await?;
                e.insert(loaded);
            }
            if let Some(attr) = inode_cache.get_mut(&rec.inode_id).and_then(Option::as_mut) {
                let prev_nlink = attr.nlink;
                attr.nlink = attr.nlink.saturating_sub(1);
                attr.ctime_ns = now_ns;
                if prev_nlink > 0 && attr.nlink == 0 {
                    let is_orphan = retire_unlinked_inode(fsm, kv, cfs, batch, attr).await?;
                    if is_orphan {
                        fsm.stage_inode(cfs, batch, attr)?;
                    } else {
                        if attr.file_type == FileType::Regular && attr.quota_root_ino.is_some() {
                            crate::namespace::fsm_leases::require_and_clear_write_cap_freeze(
                                kv,
                                cfs,
                                batch,
                                attr.inode_id,
                                ts_ms,
                            )
                            .await?;
                        }
                        let qroot = attr.quota_root_ino.take();
                        fsm.stage_inode(cfs, batch, attr)?;
                        let retired_bytes = retire_inode_quota_bytes(kv, cfs, batch, attr).await?;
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
                    }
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
                    quota_root_ino: rec.quota_root_ino,
                },
            )?;
        }
        purged = purged.saturating_add(1);
    }
    fsm.stage_counters(cfs, batch, &counters)?;
    let resp = PurgeTrashResp { purged };
    zulufs_common::encode_compact(&resp)
}
