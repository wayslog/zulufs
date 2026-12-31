//! `NamespaceGroup` (`gid = HomeShardId + 1`) state keys, records, and deterministic Raft commands.
//!
//! Strictly enforces:
//! - `0 Bytes` regular-file data inline in `zulufs-meta` (`ADR-0002`).
//! - Single-byte tag `b'S'` (`CHUNK_STRIPE_KEY_TAG`) reserved EXCLUSIVELY for `13 B`
//!   `encode_chunk_stripe_key(b'S', chunk_id)` rows matching `PurgedInodeCompactionFilter`.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use zulufs_common::{
    AcquireQuotaGrantReq, AcquireQuotaGrantResp, ApplyOutboxOpReq, AuthorizeChunkRedirectReq,
    CHUNK_SIZE_BYTES, ChainId, CheckedRenameReq, CheckedRmdirReq, CheckedSealAndAtomicRenameReq,
    CheckedUnlinkReq, ChunkAllocMap, ChunkId, CloseFileReq, CommitPartitionSplitReq,
    CommitWriteBarrierReq, CreateReq, CrossShardRenameCommitReq, DirRenameLockReq, FlockReq,
    FreezeEmptyPartitionReq, FreezeSubrangeReq, HomeShardId, InodeId, InstallPartitionEntriesReq,
    LinkReq, MkdirReq, PreShardDirReq, PruneOutboxDedupReq, PurgeTrashReq, RecallQuotaGrantReq,
    RecordChunkStripeOverrideReq, RenameReq, ReportedInodeSize, ReserveChunksReq,
    ReserveChunksV2Req, RestoreTrashReq, RmdirReq, SealAndAtomicRenameReq, SetDirQuotaReq,
    SetattrReq, StripeSeed, SymlinkReq, SyncDirOwnerModeReq, TruncateReq, UnfreezePartitionReq,
    UnlinkReq, WriteBufferMode,
};

pub const PREFIX_INODE: &[u8] = b"I/";
pub const PREFIX_DIR_META: &[u8] = b"D/";
/// Replicated parent directory `(uid, mode)` on non-home partition shards for fail-closed
/// sticky-bit enforcement (`b"A/{dir_ino_be8}"`, strictly avoids `b'S'`).
pub const PREFIX_DIR_OWNER_MODE: &[u8; 2] = b"A/";
pub const PREFIX_TRUNC_FENCE: &[u8] = b"T/";
pub const PREFIX_OPEN_STATE: &[u8] = b"O/";
pub const PREFIX_LOCK_STATE: &[u8] = b"L/";
pub const PREFIX_SESSION: &[u8] = b"E/";
pub const PREFIX_EVICTED_SESSION: &[u8] = b"Z/";
pub const PREFIX_ORPHAN: &[u8] = b"R/";
pub const PREFIX_GRAVEYARD: &[u8] = b"G/";
pub const PREFIX_RECLAIM_TASK: &[u8] = b"Q/";
/// Persisted cross-shard async outbox items (`b"U/{op_id_be8}"`, strictly avoids `b'S'`).
pub const PREFIX_OUTBOX: &[u8] = b"U/";
/// Raft-persisted outbox & cross-shard rename idempotency dedup markers (`b"V/{op_id_be8}"`).
pub const PREFIX_OUTBOX_DEDUP: &[u8] = b"V/";
/// Persisted monotonic sender-ACK watermarks pruning `b"V/"` (`b"VW/{sender_shard_be2}"`).
pub const PREFIX_OUTBOX_DEDUP_WATERMARK: &[u8] = b"VW/";
/// Persisted short-lease cross-shard `RenameIntent` records (`b"M/{intent_id_be8}"`).
pub const PREFIX_RENAME_INTENT: &[u8] = b"M/";
/// Persisted short-lease cross-shard `LinkIntent` records (`b"ML/{intent_id_be8}"`, `ADR-0013`).
pub const PREFIX_LINK_INTENT: &[u8] = b"ML/";
/// Persisted source-side authorization tokens for cross-shard checked renames (`b"NA/{intent_id_be8}"`).
pub const PREFIX_RENAME_SRC_AUTH: &[u8] = b"NA/";
/// Persisted narrow-range Freeze-Ship-Switch `SplitIntent` records (`b"W/{dir_ino_be8}"`).
pub const PREFIX_SPLIT_INTENT: &[u8] = b"W/";
/// Persisted directory quota records (`b"K/{quota_root_ino_be8}"`).
pub const PREFIX_QUOTA: &[u8] = b"K/";
/// Pending `SetPartitionQuotaRoot` marker staged before `InstallPartitionEntries` creates `b"D/"` (`b"DQ/{dir_ino_be8}"`).
pub const PREFIX_PENDING_DIR_QUOTA_ROOT: &[u8] = b"DQ/";
/// Per-subrange aborted split epoch watermarks fencing delayed pre-abort `InstallPartitionEntries` (`b"DA/{dir_ino_be8}"`).
pub const PREFIX_ABORTED_SPLIT_EPOCHS: &[u8] = b"DA/";
/// Displaced remote-owner partition ranges on `dir_ino.home_shard()` before pre-installed splits (`b"DP/{dir_ino_be8}"`).
pub const PREFIX_HOME_DISPLACED_PARTITIONS: &[u8] = b"DP/";
/// Pending out-of-order cascading split abort epoch watermarks on `dir_ino.home_shard()` (`b"DH/{dir_ino_be8}"`).
pub const PREFIX_HOME_PENDING_SPLIT_ABORTS: &[u8] = b"DH/";
/// Short-lease cross-shard directory rename/cycle-check intent locks (`b"DL/{dir_ino_be8}"`, `ADR-0013`).
pub const PREFIX_DIR_RENAME_LOCK: &[u8] = b"DL/";
/// Monotonic directory `parent_ino` generation counter on `dir_ino.home_shard()` (`b"PG/{dir_ino_be8}"`).
pub const PREFIX_DIR_PARENT_GEN: &[u8] = b"PG/";
/// Persisted home-shard `Quota Grant` ledger (`b"KL/{quota_root_ino_be8}"`, `ADR-0016`).
pub const PREFIX_QUOTA_LEDGER: &[u8] = b"KL/";
/// Persisted remote-shard cached `Quota Grant` allowance (`b"KQ/{quota_root_ino_be8}"`, `ADR-0016`).
pub const PREFIX_QUOTA_GRANT: &[u8] = b"KQ/";
/// Persisted delayed-trash records (`b"H/{op_id_be8}"`).
pub const PREFIX_TRASH: &[u8] = b"H/";
/// Expiration-timestamp-prefixed `Trash Entry` index (`b"HE/{expires_at_ms_be8}{op_id_be8}"`, `ADR-0016`).
pub const PREFIX_TRASH_EXPIRY: &[u8] = b"HE/";
/// Persisted short-lease cross-shard `TrashRestoreIntent` records (`b"HI/{op_id_be8}"`).
pub const PREFIX_TRASH_RESTORE_INTENT: &[u8] = b"HI/";
/// Persisted cross-shard `RestoreTrashDentry` idempotency markers (`b"HR/{trash_shard_be2}{op_id_be8}"`).
pub const PREFIX_TRASH_RESTORE_DEDUP: &[u8] = b"HR/";
/// Persisted unresolved remote-home `Trash Entry` quota-root obligations (`b"HU/{op_id_be8}"`).
pub const PREFIX_TRASH_UNRESOLVED: &[u8] = b"HU/";
pub const KEY_PURGED_BITMAP: &[u8] = b"P/purged_bitmap";
pub const KEY_NS_COUNTERS: &[u8] = b"X/meta";
/// Per-inode monotonic `WriteCapToken` revocation generation (`b"CG/{inode_id_be8}" -> u64 LE`).
pub const PREFIX_INODE_WRITE_CAP_GEN: &[u8; 3] = b"CG/";
/// Short-lived per-inode `WriteCapToken` freeze fence during cross-quota rename (`b"CF/{inode_id_be8}" -> u64 LE expires_at_ms`).
pub const PREFIX_INODE_WRITE_CAP_FREEZE: &[u8; 3] = b"CF/";
/// Per-shard monotonic `WriteCapToken` revocation epoch bumped on quota policy changes (`b"CE/epoch" -> u64 LE`).
pub const KEY_SHARD_WRITE_CAP_EPOCH: &[u8] = b"CE/epoch";
/// Default short lease (`15 s`) for an authorized cross-chain redirect candidate (`b"CR/"`).
pub const DEFAULT_REDIRECT_CANDIDATE_LEASE_MS: u64 = 15_000;

/// Active pre-authorized cross-chain redirect candidate per chunk (`b"CR/{inode_id_be8}{chunk_idx_be4}"`).
pub const PREFIX_PENDING_CHUNK_REDIRECT: &[u8; 3] = b"CR/";

/// Durable record of the single authorized in-flight redirect candidate chain for a chunk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingChunkRedirect {
    pub old_chain: ChainId,
    pub candidate_chain: ChainId,
    pub truncate_seq: u32,
    #[serde(default)]
    pub expires_at_ms: u64,
}

#[inline]
pub fn encode_pending_chunk_redirect_key(chunk_id: ChunkId) -> [u8; 15] {
    let mut out = [0u8; 15];
    out[0..3].copy_from_slice(PREFIX_PENDING_CHUNK_REDIRECT);
    out[3..11].copy_from_slice(&chunk_id.inode_id.as_raw().to_be_bytes());
    out[11..15].copy_from_slice(&chunk_id.chunk_index.to_be_bytes());
    out
}

#[inline]
pub fn encode_pending_chunk_redirect_inode_prefix(ino: InodeId) -> [u8; 11] {
    let mut out = [0u8; 11];
    out[0..3].copy_from_slice(PREFIX_PENDING_CHUNK_REDIRECT);
    out[3..11].copy_from_slice(&ino.as_raw().to_be_bytes());
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirOwnerMode {
    pub uid: u32,
    pub mode: u32,
    pub version: u64,
}

/// Source-side pre-authorization token recorded by `AuthorizeSrcChecked` before `InstallDstChecked`
/// so cross-shard rename failures never roll back overwritten destinations or bypass sticky checks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenameSrcAuthRecord {
    pub intent_id: u64,
    pub src_parent: InodeId,
    pub src_name: String,
    pub expected_inode: InodeId,
    pub caller_uid: u32,
    pub expires_at_ms: u64,
}

#[inline]
pub fn encode_ino_key(prefix: &[u8; 2], ino: InodeId) -> [u8; 10] {
    let mut out = [0u8; 10];
    out[0..2].copy_from_slice(prefix);
    out[2..10].copy_from_slice(&ino.as_raw().to_be_bytes());
    out
}

#[inline]
pub fn encode_ino_key3(prefix: &[u8; 3], ino: InodeId) -> [u8; 11] {
    let mut out = [0u8; 11];
    out[0..3].copy_from_slice(prefix);
    out[3..11].copy_from_slice(&ino.as_raw().to_be_bytes());
    out
}

#[inline]
pub fn encode_u64_key(prefix: &[u8; 2], id: u64) -> [u8; 10] {
    let mut out = [0u8; 10];
    out[0..2].copy_from_slice(prefix);
    out[2..10].copy_from_slice(&id.to_be_bytes());
    out
}

#[inline]
pub fn encode_u64_key3(prefix: &[u8; 3], id: u64) -> [u8; 11] {
    let mut out = [0u8; 11];
    out[0..3].copy_from_slice(prefix);
    out[3..11].copy_from_slice(&id.to_be_bytes());
    out
}

#[inline]
pub fn encode_shard_watermark_key(sender_shard: HomeShardId) -> [u8; 5] {
    let mut out = [0u8; 5];
    out[0..3].copy_from_slice(b"VW/");
    out[3..5].copy_from_slice(&sender_shard.0.to_be_bytes());
    out
}

#[inline]
pub fn encode_outbox_dedup_sender_prefix(sender_shard: HomeShardId) -> [u8; 4] {
    let mut out = [0u8; 4];
    out[0..2].copy_from_slice(b"V/");
    out[2..4].copy_from_slice(&sender_shard.0.to_be_bytes());
    out
}

#[inline]
pub fn encode_trash_expiry_key(expires_at_ms: u64, op_id: u64) -> [u8; 19] {
    let mut out = [0u8; 19];
    out[0..3].copy_from_slice(b"HE/");
    out[3..11].copy_from_slice(&expires_at_ms.to_be_bytes());
    out[11..19].copy_from_slice(&op_id.to_be_bytes());
    out
}

#[inline]
pub fn decode_trash_expiry_key(key: &[u8]) -> Option<(u64, u64)> {
    if key.len() != 19 || &key[0..3] != b"HE/" {
        return None;
    }
    let exp = u64::from_be_bytes(key[3..11].try_into().ok()?);
    let op_id = u64::from_be_bytes(key[11..19].try_into().ok()?);
    Some((exp, op_id))
}

#[inline]
pub fn effective_trash_restore_id(op_id: u64, intent_id: u64) -> u64 {
    if intent_id != 0 { intent_id } else { op_id }
}

#[inline]
pub fn encode_trash_restore_dedup_key(trash_shard: HomeShardId, op_id: u64) -> [u8; 13] {
    let mut out = [0u8; 13];
    out[0..3].copy_from_slice(b"HR/");
    out[3..5].copy_from_slice(&trash_shard.0.to_be_bytes());
    out[5..13].copy_from_slice(&op_id.to_be_bytes());
    out
}

#[inline]
pub fn chunks_for_size(size: u64) -> u32 {
    size.div_ceil(CHUNK_SIZE_BYTES as u64)
        .min(u64::from(u32::MAX)) as u32
}

/// Configuration for a `NamespaceGroup` shard.
#[derive(Debug, Clone, Copy)]
pub struct NamespaceConfig {
    pub home_shard: HomeShardId,
    /// Coordinator client-session grace window (`3_500 ms` > `2_500 ms` local client write lease).
    pub session_grace_ms: u64,
    /// Automatic directory half-split threshold (`local_dentry_count >= split_threshold`).
    pub split_threshold: u64,
    /// Delayed trash retention in milliseconds (`0` = disabled; `--trash-hours * 3_600_000`).
    pub trash_retention_ms: u64,
}

impl Default for NamespaceConfig {
    fn default() -> Self {
        Self {
            home_shard: HomeShardId(0),
            session_grace_ms: zulufs_common::DEFAULT_CLIENT_SESSION_COORDINATOR_GRACE_MS,
            split_threshold: 65_536,
            trash_retention_ms: 0,
        }
    }
}

/// Persisted monotonic counters inside `g{gid}_state` (`b"X/meta"`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NamespaceCounters {
    pub next_local_seq: u64,
    pub next_reclaim_task_id: u64,
    pub next_outbox_op_id: u64,
    pub next_saga_seq: u64,
}

impl Default for NamespaceCounters {
    fn default() -> Self {
        Self {
            next_local_seq: 2, // 1 is reserved for InodeId::ROOT
            next_reclaim_task_id: 1,
            next_outbox_op_id: 1,
            next_saga_seq: 1,
        }
    }
}

/// Persisted narrow-range Freeze-Ship-Switch `SplitIntent` (`b"W/{dir_ino}"`, `ADR-0008`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplitIntentRecord {
    pub dir_ino: InodeId,
    pub freeze_start: u16,
    pub freeze_end: u16,
    pub dest_shard: HomeShardId,
    pub expires_at_ms: u64,
    pub shipped_epoch: u64,
}

/// Persisted short-lease cross-shard `RenameIntent` (`b"M/{intent_id}"`, `ADR-0013`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenameIntentRecord {
    pub intent_id: u64,
    pub src_parent: InodeId,
    pub src_name: String,
    pub src_partition_shard: HomeShardId,
    pub dst_parent: InodeId,
    pub dst_name: String,
    pub dst_partition_shard: HomeShardId,
    pub moved_inode: InodeId,
    pub moved_file_type: zulufs_common::FileType,
    pub expires_at_ms: u64,
    pub observed_parent: Option<InodeId>,
    pub observed_parent_gen: Option<u64>,
    pub locked_dirs: Vec<InodeId>,
}

/// Persisted short-lease cross-shard `LinkIntent` (`b"ML/{intent_id}"`, `ADR-0013`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinkIntentRecord {
    pub intent_id: u64,
    pub inc_op_id: u64,
    pub dec_op_id: u64,
    pub inode_id: InodeId,
    pub quota_root_ino: Option<InodeId>,
    pub new_parent: InodeId,
    pub new_name: String,
    pub dst_partition_shard: HomeShardId,
    pub tried_dst_shards: Vec<HomeShardId>,
    pub expires_at_ms: u64,
}

/// Persisted monotonic per-sender watermark for `Cross-Shard Outbox` dedup pruning (`b"VW/{shard}"`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxDedupWatermarkRecord {
    pub acked_outbox_seq: u64,
    pub acked_saga_seq: u64,
    pub max_seen_outbox_seq: u64,
    pub max_seen_saga_seq: u64,
}

/// Value payload stored under expiration-indexed trash keys (`b"HE/{expires_at_ms_be8}{op_id_be8}"`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrashExpiryIndexVal {
    pub quota_root_ino: Option<InodeId>,
}

/// Persisted short-lease cross-shard `Trash Entry` restore intent (`b"HI/{op_id_be8}"`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrashRestoreIntentRecord {
    pub op_id: u64,
    pub intent_id: u64,
    pub target_partition_shard: HomeShardId,
    pub original_parent: InodeId,
    pub original_name: String,
    pub inode_id: InodeId,
    pub file_type: zulufs_common::FileType,
    pub expires_at_ms: u64,
}

/// Persisted short-lease cross-shard directory rename/cycle-check intent lock (`b"DL/{dir_ino_be8}"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirRenameLockRecord {
    pub intent_id: u64,
    pub expires_at_ms: u64,
}

/// Home-shard ledger tracking pre-allocated remote `Quota Grant`s (`b"KL/{quota_root_ino_be8}"`, `ADR-0016`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaRootLedger {
    /// Monotonic configuration epoch incremented whenever `SetDirQuota` mutates limits.
    pub quota_epoch: u64,
    /// Active granted `(bytes, inodes)` per remote `HomeShardId`.
    pub grants_by_shard: BTreeMap<HomeShardId, (u64, u64)>,
    /// Unconfirmed `grant_id -> (requester_shard, granted_bytes, granted_inodes)` reconciled on next grant/recall.
    pub unconfirmed_grants: BTreeMap<u64, (HomeShardId, u64, u64)>,
    /// Cached previous allocations by `grant_id` for idempotent `AllocateQuotaGrant` retries.
    pub issued_grants: BTreeMap<u64, AcquireQuotaGrantResp>,
    /// True FIFO insertion order of `issued_grants` so shard-prefixed `grant_id`s never evict low-shard grants early.
    pub issued_grant_order: Vec<u64>,
    /// Confirmed `recall_id`s per remote shard piggybacked on the next `RecallQuotaGrantReq` to prune remote `pending_ack_recalls`.
    pub acked_recalls_by_shard: BTreeMap<HomeShardId, Vec<u64>>,
    /// Highest `quota_epoch` durably reconciled via `RecallQuotaGrant` + `ReleaseRecalledQuota` per remote shard.
    pub synced_epoch_by_shard: BTreeMap<HomeShardId, u64>,
    /// Highest shard-scoped `grant_id` allocated per requester shard so stale out-of-order grants are fenced.
    pub max_grant_id_by_shard: BTreeMap<HomeShardId, u64>,
    /// Highest remote `PendingRecalledDelta.recall_seq` durably applied per shard (survives `b"KRR/"` pruning).
    pub applied_recall_seq_by_shard: BTreeMap<HomeShardId, u64>,
    /// Highest remote `RecallQuotaGrantResp.response_seq` committed per shard (fences stale `ReleaseRecalledQuota`).
    pub last_release_seq_by_shard: BTreeMap<HomeShardId, u64>,
}

/// Remote-shard cached `Quota Grant` allowance (`b"KQ/{quota_root_ino_be8}"`, `ADR-0016`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaGrantRecord {
    pub quota_root_ino: InodeId,
    pub initialized: bool,
    pub quota_epoch: u64,
    pub max_bytes_unlimited: bool,
    pub max_inodes_unlimited: bool,
    pub avail_bytes: u64,
    pub avail_inodes: u64,
    pub net_used_bytes: i64,
    pub net_used_inodes: i64,
    pub pending_confirm_grant_ids: Vec<u64>,
    pub pending_ack_recalls: BTreeMap<u64, zulufs_common::PendingRecalledDelta>,
    pub tracked_grant_dedup_ids: Vec<u64>,
    /// `true` when `quota_root_ino` still exists on its home shard without an active `DirQuota`
    /// (`has_quota == false`), matching home-shard `load_dir_quota == None` no-op semantics until
    /// a subsequent `SetDirQuota` advances `quota_epoch` and recalls remote shards.
    pub unquoted: bool,
    /// Bounded FIFO tracker of `b"KR/{recall_id}"` dedup keys written for this quota root so
    /// zero-delta recalls never accumulate unbounded `b"KR/"` state and directory retirement
    /// (`DropEmptyPartition` / `DetachDeletedQuotaRoot`) purges 100% of `b"KR/"` keys.
    pub tracked_recall_dedup_ids: Vec<u64>,
    /// Monotonic high-water mark of evicted `b"KG/{grant_id}"` dedup keys so a delayed grant
    /// refunded at the same `quota_epoch` can never be resurrected after `b"KG/"` eviction.
    pub evicted_grant_watermark: u64,
    /// Monotonic sequence incremented for every remote recall / ack-prune state transition.
    pub recall_seq: u64,
}

/// Persisted per-inode open reader/writer handle sets & write-buffer mode (`b"O/{ino}"`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InodeOpenState {
    pub reader_handles: BTreeMap<u64, BTreeSet<u64>>,
    pub writer_handles: BTreeMap<u64, BTreeSet<u64>>,
    pub write_mode: WriteBufferMode,
    /// Set when a concurrent writer expired while another writer remained open, so the final
    /// writer's `CloseFile`/`SealAndAtomicRename` enqueues `cutoff_seq`-fenced tail cleanup!
    pub crashed_writer_pending_trim: bool,
}

impl Default for InodeOpenState {
    fn default() -> Self {
        Self {
            reader_handles: BTreeMap::new(),
            writer_handles: BTreeMap::new(),
            write_mode: WriteBufferMode::None,
            crashed_writer_pending_trim: false,
        }
    }
}

impl InodeOpenState {
    pub fn total_reader_handles(&self) -> usize {
        self.reader_handles.values().map(BTreeSet::len).sum()
    }

    pub fn total_writer_handles(&self) -> usize {
        self.writer_handles.values().map(BTreeSet::len).sum()
    }

    pub fn has_any_open(&self) -> bool {
        self.total_reader_handles() > 0 || self.total_writer_handles() > 0
    }

    pub fn distinct_writer_sessions(&self) -> usize {
        self.writer_handles.len()
    }
}

/// Persisted Raft advisory whole-file `flock` state keyed by `(session_id, owner_id)` (`b"L/{ino}"`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InodeLockState {
    pub shared_holders: BTreeSet<(u64, u64)>,
    pub exclusive_holder: Option<(u64, u64)>,
}

/// Persisted compute-node `ClientSessionLease` record (`b"E/{session_id}"`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientSessionRecord {
    pub session_id: u64,
    pub callback_endpoint: Option<String>,
    pub open_inodes: BTreeSet<InodeId>,
    pub locked_inodes: BTreeSet<InodeId>,
}

/// Persisted `OrphanInode` (`nlink == 0` with active open reader or writer handles, `b"R/{ino}"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrphanInodeRecord {
    pub inode_id: InodeId,
}

/// Persisted `GraveyardInode` (`nlink == 0` and `0` open handles, `b"G/{ino}"`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraveyardInodeRecord {
    pub inode_id: InodeId,
    pub stripe_seed: StripeSeed,
    pub alloc_map: ChunkAllocMap,
    pub has_stripe_overrides: bool,
}

/// Persisted background storage cleanup task (`b"Q/{task_id}"`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeferredReclaimTask {
    /// Reliably applies `CHUNK_STATE_REDIRECTED_TOMBSTONE` on `old_chain` while inode lives.
    TombstoneRedirected {
        task_id: u64,
        old_chain: ChainId,
        chunk_id: ChunkId,
        new_chain: ChainId,
    },
    /// Deletes a truncated or over-reserved chunk iff `local.truncate_seq < cutoff_truncate_seq`.
    DeleteChunkIfSeqLt {
        task_id: u64,
        inode_id: InodeId,
        stripe_seed: StripeSeed,
        chunk_idx: u32,
        cutoff_truncate_seq: u32,
    },
    /// Shrinks a straddled boundary chunk via single-`4 KiB`-sector `DIO_OVERWRITE` zeroing.
    TruncateBoundaryChunk {
        task_id: u64,
        inode_id: InodeId,
        stripe_seed: StripeSeed,
        chunk_idx: u32,
        new_len: u32,
        truncate_seq: u32,
    },
    /// Deletes a contiguous range `[start_chunk_idx .. end_chunk_idx_exclusive)` of truncated
    /// or over-reserved dense chunks iff `local.truncate_seq < cutoff_truncate_seq` without
    /// materializing an unbounded `Vec<u32>` or per-chunk KV batch in the Raft apply path.
    DeleteChunkRangeIfSeqLt {
        task_id: u64,
        inode_id: InodeId,
        stripe_seed: StripeSeed,
        start_chunk_idx: u32,
        end_chunk_idx_exclusive: u32,
        cutoff_truncate_seq: u32,
    },
    /// Deletes an orphaned chunk on a specific `chain_id` iff `local.truncate_seq < cutoff_truncate_seq`.
    DeleteChunkOnChain {
        task_id: u64,
        chain_id: ChainId,
        chunk_id: ChunkId,
        cutoff_truncate_seq: u32,
    },
}

impl DeferredReclaimTask {
    pub fn task_id(&self) -> u64 {
        match self {
            Self::TombstoneRedirected { task_id, .. }
            | Self::DeleteChunkIfSeqLt { task_id, .. }
            | Self::TruncateBoundaryChunk { task_id, .. }
            | Self::DeleteChunkRangeIfSeqLt { task_id, .. }
            | Self::DeleteChunkOnChain { task_id, .. } => *task_id,
        }
    }

    pub fn set_task_id(&mut self, id: u64) {
        match self {
            Self::TombstoneRedirected { task_id, .. }
            | Self::DeleteChunkIfSeqLt { task_id, .. }
            | Self::TruncateBoundaryChunk { task_id, .. }
            | Self::DeleteChunkRangeIfSeqLt { task_id, .. }
            | Self::DeleteChunkOnChain { task_id, .. } => *task_id = id,
        }
    }
}

/// Deterministic Raft commands committed into `NamespaceGroup` (`g{s+1}_{state,dir}`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum NamespaceCmd {
    BootstrapRoot,
    Mkdir(MkdirReq),
    Create(CreateReq),
    OpenRead {
        inode_id: InodeId,
        session_id: u64,
        handle_id: u64,
        callback_endpoint: Option<String>,
        flushed_barrier: Option<(u64, u32)>,
        mark_over_quota_pending_trim: bool,
    },
    BeginBufferRevoke {
        inode_id: InodeId,
        holder_session: u64,
    },
    OpenWrite {
        inode_id: InodeId,
        session_id: u64,
        handle_id: u64,
        trunc: bool,
        callback_endpoint: Option<String>,
        expected_size: Option<u64>,
        revoked_flushed: Option<(u64, u32)>,
        revoked_holder: Option<u64>,
        mark_over_quota_pending_trim: bool,
    },
    CloseFile {
        req: CloseFileReq,
        mark_pending_trim: bool,
    },
    Setattr {
        req: SetattrReq,
        revoked_flushed: Option<(u64, u32)>,
        revoked_holder: Option<u64>,
    },
    Unlink {
        req: UnlinkReq,
        trash_retention_ms: u64,
        resolved_for_inode: Option<InodeId>,
        resolved_quota_root_ino: Option<InodeId>,
        resolved_quota_bytes: Option<u64>,
    },
    Rmdir(RmdirReq),
    Truncate {
        req: TruncateReq,
        revoked_flushed: Option<(u64, u32)>,
        revoked_holder: Option<u64>,
    },
    ClearPendingZero {
        inode_id: InodeId,
        expected_truncate_seq: u32,
    },
    Rename(RenameReq),
    Symlink(SymlinkReq),
    Link(LinkReq),
    ReserveChunks(ReserveChunksReq),
    RecordChunkStripeOverride(RecordChunkStripeOverrideReq),
    CommitWriteBarrier(CommitWriteBarrierReq),
    SealAndAtomicRename(SealAndAtomicRenameReq),
    ReportSessionState {
        session_id: u64,
        callback_endpoint: Option<String>,
        reported_sizes: Vec<ReportedInodeSize>,
        skip_over_quota: bool,
    },
    Flock(FlockReq),
    ExpireClientSession {
        session_id: u64,
    },
    CompleteGraveyardReclaim {
        inode_id: InodeId,
    },
    CompleteDeferredTask {
        task_id: u64,
        prune_cutoff: Option<(InodeId, u32, u32)>,
    },
    // --- M5 Multi-Raft Sharding, Split, Outbox, Quota & Trash commands ---
    PreShardDir(PreShardDirReq),
    FreezeSubrange(FreezeSubrangeReq),
    InstallPartitionEntries(InstallPartitionEntriesReq),
    CommitPartitionSplit(CommitPartitionSplitReq),
    ExpireSplitFreeze {
        dir_ino: InodeId,
    },
    ApplyOutboxOp(ApplyOutboxOpReq),
    CompleteOutboxItem {
        op_id: u64,
    },
    FreezeEmptyPartition(FreezeEmptyPartitionReq),
    UnfreezePartition(UnfreezePartitionReq),
    SetDirQuota(SetDirQuotaReq),
    RestoreTrash(RestoreTrashReq),
    PurgeTrash(PurgeTrashReq),
    CrossShardRenameCommit(CrossShardRenameCommitReq),
    RecordRenameIntent(RenameIntentRecord),
    ClearRenameIntent {
        intent_id: u64,
        stage_parent_update_outbox: bool,
    },
    /// Unlinks an already-verified-empty split directory from its parent and enqueues
    /// `CrossShardOutboxOp::DropEmptyPartition` for all `K` partition shards.
    RmdirSplitDir {
        parent: InodeId,
        name: String,
        target_dir_ino: InodeId,
        partition_shards: Vec<HomeShardId>,
        expected_partitions: Vec<zulufs_common::DirectoryPartitionRange>,
        freeze_expires_at_ms: u64,
    },
    /// Appended after index 39 to preserve positional compact codec compatibility for existing Raft logs.
    UnlinkChecked {
        req: CheckedUnlinkReq,
        remote_target_uid: Option<(InodeId, u32)>,
        trash_retention_ms: u64,
        resolved_for_inode: Option<InodeId>,
        resolved_quota_root_ino: Option<InodeId>,
        resolved_quota_bytes: Option<u64>,
    },
    RmdirChecked {
        req: CheckedRmdirReq,
        remote_target_uid: Option<(InodeId, u32)>,
    },
    RmdirSplitDirChecked {
        parent: InodeId,
        name: String,
        target_dir_ino: InodeId,
        partition_shards: Vec<HomeShardId>,
        expected_partitions: Vec<zulufs_common::DirectoryPartitionRange>,
        freeze_expires_at_ms: u64,
        caller_uid: u32,
        remote_target_uid: Option<(InodeId, u32)>,
    },
    RenameChecked {
        req: CheckedRenameReq,
        remote_src_uid: Option<(InodeId, u32)>,
        remote_dst_uid: Option<(InodeId, u32)>,
    },
    SealAndAtomicRenameChecked {
        req: CheckedSealAndAtomicRenameReq,
        remote_tmp_uid: Option<(InodeId, u32)>,
        remote_dst_uid: Option<(InodeId, u32)>,
    },
    SyncDirOwnerMode(SyncDirOwnerModeReq),
    CrossShardRenameCommitChecked {
        req: CrossShardRenameCommitReq,
        remote_target_uid: Option<(InodeId, u32)>,
    },
    ClearRenameSrcAuth {
        intent_id: u64,
    },
    /// Monotonically prunes acknowledged `Cross-Shard Outbox` dedup keys (`b"V/"`) for a sender shard.
    PruneOutboxDedup(PruneOutboxDedupReq),
    /// Pre-allocates an adaptive `Quota Grant` batch on `quota_root_ino.home_shard()` (`ADR-0016`).
    AllocateQuotaGrant {
        req: AcquireQuotaGrantReq,
        active_shard_count: usize,
    },
    /// Installs a pre-allocated `Quota Grant` batch onto a remote shard (`ADR-0016`).
    InstallQuotaGrant(AcquireQuotaGrantResp),
    /// Installs a pre-allocated `Quota Grant` batch onto a remote shard while pruning previously
    /// confirmed `grant_id`s from `QuotaGrantRecord.pending_confirm_grant_ids`.
    InstallQuotaGrantConfirmed {
        resp: AcquireQuotaGrantResp,
        confirmed_grant_ids: Vec<u64>,
    },
    /// Recalls idle `Quota Grant` capacity from a remote shard when root headroom `< 10%` or exhausted.
    RecallQuotaGrant(RecallQuotaGrantReq),
    /// Credits recalled remote `Quota Grant` capacity back to `quota_root_ino.home_shard()`.
    ReleaseRecalledQuota {
        recall_id: u64,
        shard_id: HomeShardId,
        quota_root_ino: InodeId,
        quota_epoch: u64,
        recalled_bytes: u64,
        recalled_inodes: u64,
        flushed_unlimited_bytes: i64,
        flushed_unlimited_inodes: i64,
        uninstalled_grant_ids: Vec<u64>,
        pending_recalls: Vec<zulufs_common::PendingRecalledDelta>,
        response_seq: u64,
    },
    /// Records a crash-safe cross-shard `Trash Entry` restore intent before installing remote dentry.
    RecordTrashRestoreIntent(TrashRestoreIntentRecord),
    /// Deletes a local `Trash Entry` after its restored dentry is durably installed on a post-split shard.
    CompleteCrossShardTrashRestore {
        op_id: u64,
    },
    /// Clears an aborted cross-shard `Trash Entry` restore intent (if `expected_intent_id` is
    /// `Some`, deletes `b"HI/{op_id}"` only when the stored intent still matches that ID).
    ClearTrashRestoreIntent {
        op_id: u64,
        expected_intent_id: Option<u64>,
    },
    /// Reserves a persisted monotonic batch of coordinator saga sequence IDs in `NamespaceCounters` (`b"X/meta"`).
    ReserveSagaSeqBatch {
        count: u64,
    },
    /// Records a crash-safe cross-shard `LinkIntent` (`b"ML/{intent_id}"`) before `IncrementNlink`.
    RecordLinkIntent(LinkIntentRecord),
    /// Clears a completed or aborted cross-shard `LinkIntent`, optionally staging a durable
    /// `RollbackIncrementNlink` item into `Cross-Shard Outbox` (`b"U/"`) in the same Raft batch.
    ClearLinkIntent {
        intent_id: u64,
        stage_rollback_outbox: bool,
        required_fenced_shards: Option<Vec<HomeShardId>>,
    },
    /// Purges residual remote `Quota Grant` keys (`b"KQ/"`, `b"KG/"`, `b"KR/"`) and detaches
    /// orphaned `quota_root_ino` references when `quota_root_ino` was already deleted on home.
    DetachDeletedQuotaRoot {
        resp: AcquireQuotaGrantResp,
        confirmed_grant_ids: Vec<u64>,
        detach_inodes: Vec<InodeId>,
        detach_dirs: Vec<InodeId>,
    },
    /// Appended after index 39 so legacy `NamespaceCmd` indices `0..=39` match `41e22f6a` 1-to-1.
    FinishBufferRevoke {
        inode_id: InodeId,
        holder_session: u64,
        revoked_flushed: Option<(u64, u32)>,
        skip_over_quota: bool,
    },
    /// Acquires or releases a short-lease directory rename/cycle-check intent lock (`b"DL/"`).
    DirRenameLock(DirRenameLockReq),
    /// Natively idempotent confirmation lifting `installing_subrange` for a committed partition (`0x033F`).
    ConfirmPartitionSplit(zulufs_common::ConfirmPartitionSplitReq),
    /// Conditionally extends a live, unexpired `LinkIntentRecord` with a rerouted destination shard.
    UpdateLinkIntentDst {
        intent_id: u64,
        dst_partition_shard: HomeShardId,
    },
    /// Atomically extends an existing `RenameIntentRecord` (`b"M/{intent_id}"`) without ever
    /// resurrecting a cleared intent.
    RenewRenameIntent {
        intent_id: u64,
        new_expires_at_ms: u64,
        locked_dirs: Option<Vec<InodeId>>,
    },
    /// Reconciles an unresolved remote-home `Trash Entry`'s authoritative `(quota_root_ino, quota_bytes)`.
    ReconcileTrashQuotaRoot {
        op_id: u64,
        quota_root_ino: Option<InodeId>,
        quota_bytes: u64,
    },
    /// Reserves chunks with an optional sub-chunk `min_write_end` and returns `paid_byte_limit` (`0x0343`).
    ReserveChunksV2(ReserveChunksV2Req),
    /// Bumps an inode's write-capability generation and temporarily blocks new capability issuance
    /// while a cross-quota rename pushes revocation floors to storage targets.
    FreezeInodeWriteCap {
        inode_id: InodeId,
        freeze_until_ms: u64,
    },
    /// Clears a temporary per-inode write-capability freeze fence after abort or no-op rename.
    UnfreezeInodeWriteCap {
        inode_id: InodeId,
    },
    /// Stages a durable `DeferredReclaimTask` (e.g. losing-redirect orphan chunk cleanup).
    StageDeferredReclaimTask(DeferredReclaimTask),
    /// Pre-authorizes a single cross-chain redirect candidate (`b"CR/"`) and mints a
    /// `WRITE_CAP_FLAG_REDIRECT_HYDRATE` token bound to `req.new_chain_id`.
    AuthorizeChunkRedirect {
        req: AuthorizeChunkRedirectReq,
        default_chain: ChainId,
        lease_ms: u64,
    },
    /// Expires abandoned `b"CR/"` redirect candidates whose lease has elapsed, bumps `cap_gen`,
    /// and stages `DeferredReclaimTask::DeleteChunkOnChain` for non-active/non-historical copies.
    ExpirePendingChunkRedirects {
        now_ms: u64,
    },
    /// Storage-backed stripe override commit requiring an unexpired matching `b"CR/"` authorization.
    RecordAuthorizedChunkStripeOverride(RecordChunkStripeOverrideReq),
}
