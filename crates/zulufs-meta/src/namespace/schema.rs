//! Backward-compatible V1 (`b86bfa7`) -> current persisted metadata schema decoders.
//!
//! Compact binary codec v1 (`0x01`, `ADR-0014`) encodes structs positionally without field tags,
//! so `#[serde(default)]` provides no upgrade compatibility. Whenever a persisted RocksDB record
//! or Raft log command gains fields in this release, this module defines the exact parent-revision
//! (`b86bfa7`) V1 wire layout and attempts current decoding first, falling back to V1 decoding
//! and lossless upgrading on `Err`.

use serde::Deserialize;
use zulufs_common::{
    ApplyOutboxOpReq, CheckedRenameReq, CheckedRmdirReq, CheckedSealAndAtomicRenameReq,
    CheckedUnlinkReq, CloseFileReq, CommitPartitionSplitReq, CommitWriteBarrierReq, CreateReq,
    CrossShardOutboxItem, CrossShardOutboxOp, CrossShardRenameAction, CrossShardRenameCommitReq,
    DirEntry, DirMeta, DirectoryPartitionRange, ExpectedDentry, FileType, FlockReq,
    FreezeEmptyPartitionReq, FreezeSubrangeReq, HomeShardId, InodeId, InstallPartitionEntriesReq,
    LinkReq, MkdirReq, PreShardDirReq, PurgeTrashReq, RecordChunkStripeOverrideReq, RenameReq,
    ReportedInodeSize, ReserveChunksReq, RestoreTrashReq, Result, RmdirReq, SealAndAtomicRenameReq,
    SetDirQuotaReq, SetattrReq, SymlinkReq, SyncDirOwnerModeReq, TrashRecord, TruncateReq,
    UnfreezePartitionReq, UnlinkReq, decode_compact,
};

use crate::namespace::types::{
    NamespaceCmd, NamespaceCounters, RenameIntentRecord, SplitIntentRecord,
};

#[derive(Deserialize)]
struct DirMetaV1 {
    parent_ino: InodeId,
    local_dentry_count: u64,
    partitions: Vec<DirectoryPartitionRange>,
    quota_root_ino: Option<InodeId>,
    frozen_subrange: Option<(u16, u16)>,
    deleting: bool,
    freeze_lease_expires_ms: u64,
}

impl From<DirMetaV1> for DirMeta {
    fn from(v1: DirMetaV1) -> Self {
        Self {
            parent_ino: v1.parent_ino,
            local_dentry_count: v1.local_dentry_count,
            partitions: v1.partitions,
            quota_root_ino: v1.quota_root_ino,
            frozen_subrange: v1.frozen_subrange,
            deleting: v1.deleting,
            freeze_lease_expires_ms: v1.freeze_lease_expires_ms,
            installing_subrange: None,
            installing_expires_ms: 0,
            staging_partition: None,
        }
    }
}

#[derive(Deserialize)]
struct NamespaceCountersV1 {
    next_local_seq: u64,
    next_reclaim_task_id: u64,
    next_outbox_op_id: u64,
}

impl From<NamespaceCountersV1> for NamespaceCounters {
    fn from(v1: NamespaceCountersV1) -> Self {
        Self {
            next_local_seq: v1.next_local_seq,
            next_reclaim_task_id: v1.next_reclaim_task_id,
            next_outbox_op_id: v1.next_outbox_op_id,
            next_saga_seq: 1,
        }
    }
}

#[derive(Deserialize)]
struct TrashRecordV1 {
    op_id: u64,
    inode_id: InodeId,
    file_type: FileType,
    original_parent: InodeId,
    original_name: String,
    trash_name: String,
    expires_at_ms: u64,
}

impl From<TrashRecordV1> for TrashRecord {
    fn from(v1: TrashRecordV1) -> Self {
        Self {
            op_id: v1.op_id,
            inode_id: v1.inode_id,
            file_type: v1.file_type,
            original_parent: v1.original_parent,
            original_name: v1.original_name,
            trash_name: v1.trash_name,
            expires_at_ms: v1.expires_at_ms,
            quota_root_ino: None,
            quota_bytes: 0,
        }
    }
}

#[derive(Deserialize)]
struct SplitIntentRecordV1 {
    dir_ino: InodeId,
    freeze_start: u16,
    freeze_end: u16,
    dest_shard: HomeShardId,
    expires_at_ms: u64,
}

impl From<SplitIntentRecordV1> for SplitIntentRecord {
    fn from(v1: SplitIntentRecordV1) -> Self {
        Self {
            dir_ino: v1.dir_ino,
            freeze_start: v1.freeze_start,
            freeze_end: v1.freeze_end,
            dest_shard: v1.dest_shard,
            expires_at_ms: v1.expires_at_ms,
            shipped_epoch: 0,
        }
    }
}

#[derive(Deserialize)]
struct RenameIntentRecordV1 {
    intent_id: u64,
    src_parent: InodeId,
    src_name: String,
    src_partition_shard: HomeShardId,
    dst_parent: InodeId,
    dst_name: String,
    dst_partition_shard: HomeShardId,
    moved_inode: InodeId,
    moved_file_type: FileType,
    expires_at_ms: u64,
}

impl From<RenameIntentRecordV1> for RenameIntentRecord {
    fn from(v1: RenameIntentRecordV1) -> Self {
        Self {
            intent_id: v1.intent_id,
            src_parent: v1.src_parent,
            src_name: v1.src_name,
            src_partition_shard: v1.src_partition_shard,
            dst_parent: v1.dst_parent,
            dst_name: v1.dst_name,
            dst_partition_shard: v1.dst_partition_shard,
            moved_inode: v1.moved_inode,
            moved_file_type: v1.moved_file_type,
            expires_at_ms: v1.expires_at_ms,
            observed_parent: None,
            observed_parent_gen: None,
            locked_dirs: Vec::new(),
        }
    }
}

#[derive(Deserialize)]
enum CrossShardOutboxOpV1 {
    DecrementNlink {
        inode_id: InodeId,
        quota_root_ino: Option<InodeId>,
    },
    IncrementNlink {
        inode_id: InodeId,
    },
    UpdateDirParent {
        dir_ino: InodeId,
        new_parent: InodeId,
    },
    UpdateDirPartitionTable {
        dir_ino: InodeId,
        old_range_start: u16,
        old_range_end: u16,
        new_left: DirectoryPartitionRange,
        new_right: DirectoryPartitionRange,
    },
    DropEmptyPartition {
        dir_ino: InodeId,
    },
    AdjustQuota {
        quota_root_ino: InodeId,
        delta_bytes: i64,
        delta_inodes: i64,
    },
    SetPartitionQuotaRoot {
        dir_ino: InodeId,
        quota_root_ino: Option<InodeId>,
    },
}

impl From<CrossShardOutboxOpV1> for CrossShardOutboxOp {
    fn from(v1: CrossShardOutboxOpV1) -> Self {
        match v1 {
            CrossShardOutboxOpV1::DecrementNlink {
                inode_id,
                quota_root_ino,
            } => Self::DecrementNlink {
                inode_id,
                quota_root_ino,
            },
            CrossShardOutboxOpV1::IncrementNlink { inode_id } => Self::IncrementNlink { inode_id },
            CrossShardOutboxOpV1::UpdateDirParent {
                dir_ino,
                new_parent,
            } => Self::UpdateDirParent {
                dir_ino,
                new_parent,
                expected_old_parent: None,
                src_parent: None,
                observed_parent_gen: None,
                lock_intent_id: None,
                dir_lock_expires_at_ms: None,
            },
            CrossShardOutboxOpV1::UpdateDirPartitionTable {
                dir_ino,
                old_range_start,
                old_range_end,
                new_left,
                new_right,
            } => Self::UpdateDirPartitionTable {
                dir_ino,
                old_range_start,
                old_range_end,
                new_left,
                new_right,
            },
            CrossShardOutboxOpV1::DropEmptyPartition { dir_ino } => {
                Self::DropEmptyPartition { dir_ino }
            }
            CrossShardOutboxOpV1::AdjustQuota {
                quota_root_ino,
                delta_bytes,
                delta_inodes,
            } => Self::AdjustQuota {
                quota_root_ino,
                delta_bytes,
                delta_inodes,
            },
            CrossShardOutboxOpV1::SetPartitionQuotaRoot {
                dir_ino,
                quota_root_ino,
            } => Self::SetPartitionQuotaRoot {
                dir_ino,
                quota_root_ino,
            },
        }
    }
}

#[derive(Deserialize)]
struct CrossShardOutboxItemV1 {
    op_id: u64,
    target_shard: HomeShardId,
    op: CrossShardOutboxOpV1,
}

impl From<CrossShardOutboxItemV1> for CrossShardOutboxItem {
    fn from(v1: CrossShardOutboxItemV1) -> Self {
        Self {
            op_id: v1.op_id,
            target_shard: v1.target_shard,
            op: v1.op.into(),
        }
    }
}

#[derive(Deserialize)]
struct InstallPartitionEntriesReqV1 {
    dir_ino: InodeId,
    parent_ino: InodeId,
    partition: DirectoryPartitionRange,
    quota_root_ino: Option<InodeId>,
    entries: Vec<DirEntry>,
}

impl From<InstallPartitionEntriesReqV1> for InstallPartitionEntriesReq {
    fn from(v1: InstallPartitionEntriesReqV1) -> Self {
        Self {
            dir_ino: v1.dir_ino,
            parent_ino: v1.parent_ino,
            partition: v1.partition,
            quota_root_ino: v1.quota_root_ino,
            entries: v1.entries,
            append_batch: false,
            final_batch: true,
        }
    }
}

#[derive(Deserialize)]
struct CommitPartitionSplitReqV1 {
    dir_ino: InodeId,
    new_local_partition: DirectoryPartitionRange,
    shipped_partition: DirectoryPartitionRange,
    migrated_names: Vec<String>,
}

impl From<CommitPartitionSplitReqV1> for CommitPartitionSplitReq {
    fn from(v1: CommitPartitionSplitReqV1) -> Self {
        Self {
            dir_ino: v1.dir_ino,
            new_local_partition: v1.new_local_partition,
            shipped_partition: v1.shipped_partition,
            migrated_names: v1.migrated_names,
            delete_by_shipped_range: false,
        }
    }
}

#[derive(Deserialize)]
struct ApplyOutboxOpReqV1 {
    item: CrossShardOutboxItemV1,
}

impl From<ApplyOutboxOpReqV1> for ApplyOutboxOpReq {
    fn from(v1: ApplyOutboxOpReqV1) -> Self {
        Self {
            item: v1.item.into(),
            sender_acked_watermark: None,
        }
    }
}

#[derive(Deserialize)]
struct FreezeEmptyPartitionReqV1 {
    dir_ino: InodeId,
    lease_ms: u64,
}

impl From<FreezeEmptyPartitionReqV1> for FreezeEmptyPartitionReq {
    fn from(v1: FreezeEmptyPartitionReqV1) -> Self {
        Self {
            dir_ino: v1.dir_ino,
            lease_ms: v1.lease_ms,
            expected_partitions: Vec::new(),
        }
    }
}

#[derive(Deserialize)]
struct UnfreezePartitionReqV1 {
    dir_ino: InodeId,
}

impl From<UnfreezePartitionReqV1> for UnfreezePartitionReq {
    fn from(v1: UnfreezePartitionReqV1) -> Self {
        Self {
            dir_ino: v1.dir_ino,
            expected_frozen_until_ms: None,
        }
    }
}

#[derive(Deserialize)]
enum CrossShardRenameActionV1 {
    InstallDst {
        intent_id: u64,
        dst_parent: InodeId,
        dst_name: String,
        entry: DirEntry,
    },
    RemoveSrc {
        intent_id: u64,
        src_parent: InodeId,
        src_name: String,
        expected_inode: InodeId,
    },
    InsertLink {
        dst_parent: InodeId,
        dst_name: String,
        entry: DirEntry,
    },
    InstallDstChecked {
        intent_id: u64,
        dst_parent: InodeId,
        dst_name: String,
        entry: DirEntry,
        caller_uid: u32,
        expected_dst: ExpectedDentry,
    },
    RemoveSrcChecked {
        intent_id: u64,
        src_parent: InodeId,
        src_name: String,
        expected_inode: InodeId,
        caller_uid: u32,
    },
    AuthorizeSrcChecked {
        intent_id: u64,
        src_parent: InodeId,
        src_name: String,
        expected_inode: InodeId,
        caller_uid: u32,
    },
}

impl From<CrossShardRenameActionV1> for CrossShardRenameAction {
    fn from(v1: CrossShardRenameActionV1) -> Self {
        match v1 {
            CrossShardRenameActionV1::InstallDst {
                intent_id,
                dst_parent,
                dst_name,
                entry,
            } => Self::InstallDst {
                intent_id,
                dst_parent,
                dst_name,
                entry,
                overwritten_dir_freeze: None,
                dir_lock_expires_at_ms: None,
            },
            CrossShardRenameActionV1::RemoveSrc {
                intent_id,
                src_parent,
                src_name,
                expected_inode,
            } => Self::RemoveSrc {
                intent_id,
                src_parent,
                src_name,
                expected_inode,
                dir_lock_expires_at_ms: None,
            },
            CrossShardRenameActionV1::InsertLink {
                dst_parent,
                dst_name,
                entry,
            } => Self::InsertLink {
                dst_parent,
                dst_name,
                entry,
                intent_id: 0,
            },
            CrossShardRenameActionV1::InstallDstChecked {
                intent_id,
                dst_parent,
                dst_name,
                entry,
                caller_uid,
                expected_dst,
            } => Self::InstallDstChecked {
                intent_id,
                dst_parent,
                dst_name,
                entry,
                caller_uid,
                expected_dst,
                overwritten_dir_freeze: None,
                dir_lock_expires_at_ms: None,
            },
            CrossShardRenameActionV1::RemoveSrcChecked {
                intent_id,
                src_parent,
                src_name,
                expected_inode,
                caller_uid,
            } => Self::RemoveSrcChecked {
                intent_id,
                src_parent,
                src_name,
                expected_inode,
                caller_uid,
                dir_lock_expires_at_ms: None,
            },
            CrossShardRenameActionV1::AuthorizeSrcChecked {
                intent_id,
                src_parent,
                src_name,
                expected_inode,
                caller_uid,
            } => Self::AuthorizeSrcChecked {
                intent_id,
                src_parent,
                src_name,
                expected_inode,
                caller_uid,
            },
        }
    }
}

#[derive(Deserialize)]
struct CrossShardRenameCommitReqV1 {
    action: CrossShardRenameActionV1,
}

impl From<CrossShardRenameCommitReqV1> for CrossShardRenameCommitReq {
    fn from(v1: CrossShardRenameCommitReqV1) -> Self {
        Self {
            action: v1.action.into(),
        }
    }
}

/// Exact 48-variant parent-revision (`b86bfa7`) `NamespaceCmd` layout preserving indices `0..=47`.
#[derive(Deserialize)]
enum NamespaceCmdV1 {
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
    PreShardDir(PreShardDirReq),
    FreezeSubrange(FreezeSubrangeReq),
    InstallPartitionEntries(InstallPartitionEntriesReqV1),
    CommitPartitionSplit(CommitPartitionSplitReqV1),
    ExpireSplitFreeze {
        dir_ino: InodeId,
    },
    ApplyOutboxOp(ApplyOutboxOpReqV1),
    CompleteOutboxItem {
        op_id: u64,
    },
    FreezeEmptyPartition(FreezeEmptyPartitionReqV1),
    UnfreezePartition(UnfreezePartitionReqV1),
    SetDirQuota(SetDirQuotaReq),
    RestoreTrash(RestoreTrashReq),
    PurgeTrash(PurgeTrashReq),
    CrossShardRenameCommit(CrossShardRenameCommitReqV1),
    RecordRenameIntent(RenameIntentRecordV1),
    ClearRenameIntent {
        intent_id: u64,
    },
    RmdirSplitDir {
        parent: InodeId,
        name: String,
        target_dir_ino: InodeId,
        partition_shards: Vec<HomeShardId>,
        #[allow(dead_code)]
        expected_partition_epoch: u64,
    },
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
        #[allow(dead_code)]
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
        req: CrossShardRenameCommitReqV1,
        remote_target_uid: Option<(InodeId, u32)>,
    },
    ClearRenameSrcAuth {
        intent_id: u64,
    },
}

impl NamespaceCmdV1 {
    fn into_current(self, default_trash_retention_ms: u64) -> NamespaceCmd {
        match self {
            Self::BootstrapRoot => NamespaceCmd::BootstrapRoot,
            Self::Mkdir(req) => NamespaceCmd::Mkdir(req),
            Self::Create(req) => NamespaceCmd::Create(req),
            Self::OpenRead {
                inode_id,
                session_id,
                handle_id,
                callback_endpoint,
                flushed_barrier,
            } => NamespaceCmd::OpenRead {
                inode_id,
                session_id,
                handle_id,
                callback_endpoint,
                flushed_barrier,
                mark_over_quota_pending_trim: false,
            },
            Self::BeginBufferRevoke {
                inode_id,
                holder_session,
            } => NamespaceCmd::BeginBufferRevoke {
                inode_id,
                holder_session,
            },
            Self::OpenWrite {
                inode_id,
                session_id,
                handle_id,
                trunc,
                callback_endpoint,
                expected_size,
                revoked_flushed,
                revoked_holder,
            } => NamespaceCmd::OpenWrite {
                inode_id,
                session_id,
                handle_id,
                trunc,
                callback_endpoint,
                expected_size,
                revoked_flushed,
                revoked_holder,
                mark_over_quota_pending_trim: false,
            },
            Self::CloseFile(req) => NamespaceCmd::CloseFile {
                req,
                mark_pending_trim: false,
            },
            Self::Setattr {
                req,
                revoked_flushed,
                revoked_holder,
            } => NamespaceCmd::Setattr {
                req,
                revoked_flushed,
                revoked_holder,
            },
            Self::Unlink(req) => NamespaceCmd::Unlink {
                req,
                trash_retention_ms: default_trash_retention_ms,
                resolved_for_inode: None,
                resolved_quota_root_ino: None,
                resolved_quota_bytes: None,
            },
            Self::Rmdir(req) => NamespaceCmd::Rmdir(req),
            Self::Truncate {
                req,
                revoked_flushed,
                revoked_holder,
            } => NamespaceCmd::Truncate {
                req,
                revoked_flushed,
                revoked_holder,
            },
            Self::ClearPendingZero {
                inode_id,
                expected_truncate_seq,
            } => NamespaceCmd::ClearPendingZero {
                inode_id,
                expected_truncate_seq,
            },
            Self::Rename(req) => NamespaceCmd::Rename(req),
            Self::Symlink(req) => NamespaceCmd::Symlink(req),
            Self::Link(req) => NamespaceCmd::Link(req),
            Self::ReserveChunks(req) => NamespaceCmd::ReserveChunks(req),
            Self::RecordChunkStripeOverride(req) => NamespaceCmd::RecordChunkStripeOverride(req),
            Self::CommitWriteBarrier(req) => NamespaceCmd::CommitWriteBarrier(req),
            Self::SealAndAtomicRename(req) => NamespaceCmd::SealAndAtomicRename(req),
            Self::ReportSessionState {
                session_id,
                callback_endpoint,
                reported_sizes,
            } => NamespaceCmd::ReportSessionState {
                session_id,
                callback_endpoint,
                reported_sizes,
                skip_over_quota: false,
            },
            Self::Flock(req) => NamespaceCmd::Flock(req),
            Self::ExpireClientSession { session_id } => {
                NamespaceCmd::ExpireClientSession { session_id }
            }
            Self::CompleteGraveyardReclaim { inode_id } => {
                NamespaceCmd::CompleteGraveyardReclaim { inode_id }
            }
            Self::CompleteDeferredTask {
                task_id,
                prune_cutoff,
            } => NamespaceCmd::CompleteDeferredTask {
                task_id,
                prune_cutoff,
            },
            Self::PreShardDir(req) => NamespaceCmd::PreShardDir(req),
            Self::FreezeSubrange(req) => NamespaceCmd::FreezeSubrange(req),
            Self::InstallPartitionEntries(v1) => NamespaceCmd::InstallPartitionEntries(v1.into()),
            Self::CommitPartitionSplit(v1) => NamespaceCmd::CommitPartitionSplit(v1.into()),
            Self::ExpireSplitFreeze { dir_ino } => NamespaceCmd::ExpireSplitFreeze { dir_ino },
            Self::ApplyOutboxOp(v1) => NamespaceCmd::ApplyOutboxOp(v1.into()),
            Self::CompleteOutboxItem { op_id } => NamespaceCmd::CompleteOutboxItem { op_id },
            Self::FreezeEmptyPartition(v1) => NamespaceCmd::FreezeEmptyPartition(v1.into()),
            Self::UnfreezePartition(v1) => NamespaceCmd::UnfreezePartition(v1.into()),
            Self::SetDirQuota(req) => NamespaceCmd::SetDirQuota(req),
            Self::RestoreTrash(req) => NamespaceCmd::RestoreTrash(req),
            Self::PurgeTrash(req) => NamespaceCmd::PurgeTrash(req),
            Self::CrossShardRenameCommit(v1) => NamespaceCmd::CrossShardRenameCommit(v1.into()),
            Self::RecordRenameIntent(v1) => NamespaceCmd::RecordRenameIntent(v1.into()),
            Self::ClearRenameIntent { intent_id } => NamespaceCmd::ClearRenameIntent {
                intent_id,
                stage_parent_update_outbox: false,
            },
            Self::RmdirSplitDir {
                parent,
                name,
                target_dir_ino,
                partition_shards,
                expected_partition_epoch: _,
            } => NamespaceCmd::RmdirSplitDir {
                parent,
                name,
                target_dir_ino,
                partition_shards,
                expected_partitions: Vec::new(),
                freeze_expires_at_ms: u64::MAX,
            },
            Self::UnlinkChecked {
                req,
                remote_target_uid,
            } => NamespaceCmd::UnlinkChecked {
                req,
                remote_target_uid,
                trash_retention_ms: default_trash_retention_ms,
                resolved_for_inode: None,
                resolved_quota_root_ino: None,
                resolved_quota_bytes: None,
            },
            Self::RmdirChecked {
                req,
                remote_target_uid,
            } => NamespaceCmd::RmdirChecked {
                req,
                remote_target_uid,
            },
            Self::RmdirSplitDirChecked {
                parent,
                name,
                target_dir_ino,
                partition_shards,
                expected_partition_epoch: _,
                caller_uid,
                remote_target_uid,
            } => NamespaceCmd::RmdirSplitDirChecked {
                parent,
                name,
                target_dir_ino,
                partition_shards,
                expected_partitions: Vec::new(),
                freeze_expires_at_ms: u64::MAX,
                caller_uid,
                remote_target_uid,
            },
            Self::RenameChecked {
                req,
                remote_src_uid,
                remote_dst_uid,
            } => NamespaceCmd::RenameChecked {
                req,
                remote_src_uid,
                remote_dst_uid,
            },
            Self::SealAndAtomicRenameChecked {
                req,
                remote_tmp_uid,
                remote_dst_uid,
            } => NamespaceCmd::SealAndAtomicRenameChecked {
                req,
                remote_tmp_uid,
                remote_dst_uid,
            },
            Self::SyncDirOwnerMode(req) => NamespaceCmd::SyncDirOwnerMode(req),
            Self::CrossShardRenameCommitChecked {
                req,
                remote_target_uid,
            } => NamespaceCmd::CrossShardRenameCommitChecked {
                req: req.into(),
                remote_target_uid,
            },
            Self::ClearRenameSrcAuth { intent_id } => {
                NamespaceCmd::ClearRenameSrcAuth { intent_id }
            }
        }
    }
}

pub(crate) fn decode_persisted_dir_meta(raw: &[u8]) -> Result<DirMeta> {
    match decode_compact::<DirMeta>(raw) {
        Ok(val) => Ok(val),
        Err(primary_err) => decode_compact::<DirMetaV1>(raw)
            .map(Into::into)
            .map_err(|_| primary_err),
    }
}

pub(crate) fn decode_persisted_counters(raw: &[u8]) -> Result<NamespaceCounters> {
    match decode_compact::<NamespaceCounters>(raw) {
        Ok(val) => Ok(val),
        Err(primary_err) => decode_compact::<NamespaceCountersV1>(raw)
            .map(Into::into)
            .map_err(|_| primary_err),
    }
}

pub(crate) fn decode_persisted_trash_record(raw: &[u8]) -> Result<TrashRecord> {
    match decode_compact::<TrashRecord>(raw) {
        Ok(val) => Ok(val),
        Err(primary_err) => decode_compact::<TrashRecordV1>(raw)
            .map(Into::into)
            .map_err(|_| primary_err),
    }
}

pub(crate) fn decode_persisted_split_intent(raw: &[u8]) -> Result<SplitIntentRecord> {
    match decode_compact::<SplitIntentRecord>(raw) {
        Ok(val) => Ok(val),
        Err(primary_err) => decode_compact::<SplitIntentRecordV1>(raw)
            .map(Into::into)
            .map_err(|_| primary_err),
    }
}

pub(crate) fn decode_persisted_rename_intent(raw: &[u8]) -> Result<RenameIntentRecord> {
    match decode_compact::<RenameIntentRecord>(raw) {
        Ok(val) => Ok(val),
        Err(primary_err) => decode_compact::<RenameIntentRecordV1>(raw)
            .map(Into::into)
            .map_err(|_| primary_err),
    }
}

pub(crate) fn decode_persisted_outbox_item(raw: &[u8]) -> Result<CrossShardOutboxItem> {
    match decode_compact::<CrossShardOutboxItem>(raw) {
        Ok(val) => Ok(val),
        Err(primary_err) => decode_compact::<CrossShardOutboxItemV1>(raw)
            .map(Into::into)
            .map_err(|_| primary_err),
    }
}

pub(crate) fn decode_persisted_namespace_cmd(
    raw: &[u8],
    default_trash_retention_ms: u64,
) -> Result<NamespaceCmd> {
    match decode_compact::<NamespaceCmd>(raw) {
        Ok(val) => Ok(val),
        Err(primary_err) => decode_compact::<NamespaceCmdV1>(raw)
            .map(|v1| v1.into_current(default_trash_retention_ms))
            .map_err(|_| primary_err),
    }
}
