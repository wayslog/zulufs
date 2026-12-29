//! `NamespaceGroup` (`gid = HomeShardId + 1`) state keys, records, and deterministic Raft commands.
//!
//! Strictly enforces:
//! - `0 Bytes` regular-file data inline in `zulufs-meta` (`ADR-0002`).
//! - Single-byte tag `b'S'` (`CHUNK_STRIPE_KEY_TAG`) reserved EXCLUSIVELY for `13 B`
//!   `encode_chunk_stripe_key(b'S', chunk_id)` rows matching `PurgedInodeCompactionFilter`.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use zulufs_common::{
    ApplyOutboxOpReq, CHUNK_SIZE_BYTES, ChainId, CheckedRenameReq, CheckedRmdirReq,
    CheckedSealAndAtomicRenameReq, CheckedUnlinkReq, ChunkAllocMap, ChunkId, CloseFileReq,
    CommitPartitionSplitReq, CommitWriteBarrierReq, CreateReq, CrossShardRenameCommitReq, FlockReq,
    FreezeEmptyPartitionReq, FreezeSubrangeReq, HomeShardId, InodeId, InstallPartitionEntriesReq,
    LinkReq, MkdirReq, PreShardDirReq, PurgeTrashReq, RecordChunkStripeOverrideReq, RenameReq,
    ReportedInodeSize, ReserveChunksReq, RestoreTrashReq, RmdirReq, SealAndAtomicRenameReq,
    SetDirQuotaReq, SetattrReq, StripeSeed, SymlinkReq, SyncDirOwnerModeReq, TruncateReq,
    UnfreezePartitionReq, UnlinkReq, WriteBufferMode,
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
/// Persisted short-lease cross-shard `RenameIntent` records (`b"M/{intent_id_be8}"`).
pub const PREFIX_RENAME_INTENT: &[u8] = b"M/";
/// Persisted source-side authorization tokens for cross-shard checked renames (`b"NA/{intent_id_be8}"`).
pub const PREFIX_RENAME_SRC_AUTH: &[u8] = b"NA/";
/// Persisted narrow-range Freeze-Ship-Switch `SplitIntent` records (`b"W/{dir_ino_be8}"`).
pub const PREFIX_SPLIT_INTENT: &[u8] = b"W/";
/// Persisted directory quota records (`b"K/{quota_root_ino_be8}"`).
pub const PREFIX_QUOTA: &[u8] = b"K/";
/// Persisted delayed-trash records (`b"H/{op_id_be8}"`).
pub const PREFIX_TRASH: &[u8] = b"H/";
pub const KEY_PURGED_BITMAP: &[u8] = b"P/purged_bitmap";
pub const KEY_NS_COUNTERS: &[u8] = b"X/meta";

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
pub fn encode_u64_key(prefix: &[u8; 2], id: u64) -> [u8; 10] {
    let mut out = [0u8; 10];
    out[0..2].copy_from_slice(prefix);
    out[2..10].copy_from_slice(&id.to_be_bytes());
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
}

impl Default for NamespaceCounters {
    fn default() -> Self {
        Self {
            next_local_seq: 2, // 1 is reserved for InodeId::ROOT
            next_reclaim_task_id: 1,
            next_outbox_op_id: 1,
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
}

impl DeferredReclaimTask {
    pub fn task_id(&self) -> u64 {
        match self {
            Self::TombstoneRedirected { task_id, .. }
            | Self::DeleteChunkIfSeqLt { task_id, .. }
            | Self::TruncateBoundaryChunk { task_id, .. } => *task_id,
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
    },
    CloseFile(CloseFileReq),
    Setattr {
        req: SetattrReq,
        revoked_flushed: Option<(u64, u32)>,
        revoked_holder: Option<u64>,
    },
    Unlink(UnlinkReq),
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
    },
    /// Unlinks an already-verified-empty split directory from its parent and enqueues
    /// `CrossShardOutboxOp::DropEmptyPartition` for all `K` partition shards.
    RmdirSplitDir {
        parent: InodeId,
        name: String,
        target_dir_ino: InodeId,
        partition_shards: Vec<HomeShardId>,
        expected_partition_epoch: u64,
    },
    /// Appended at end to preserve positional compact codec compatibility for existing Raft logs.
    UnlinkChecked {
        req: CheckedUnlinkReq,
        remote_target_uid: Option<(InodeId, u32)>,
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
        expected_partition_epoch: u64,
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
}
