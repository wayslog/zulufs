//! Shared wire RPC op-codes, lossless error envelopes, and request/response contracts across
//! `zulufs-transport`, `zulufs-storage`, `zulufs-meta`, and `zulufs-client`.

use serde::{Deserialize, Serialize};

use crate::error::ZulufsError;
use crate::ids::{
    ChainEpoch, ChainId, ChunkId, ChunkKvKey, ChunkVersion, HomeShardId, HostId, InodeId, RackId,
    SliceId, TargetId,
};
use crate::inode::{ChunkAllocMap, DirEntry, FileType, InodeAttr};
use crate::protocol::{RmaWindowDesc, SlotTier};
use crate::topology::{AllocView, ChainTable, DirectoryPartitionRange};

/// Well-known `WireFrameHeader::op_code` values (`16-bit`).
#[repr(u16)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RpcOpCode {
    // --- Consensus / Multi-Raft (`0x01xx`) ---
    RaftAppendEntries = 0x0101,
    RaftVote = 0x0102,
    RaftInstallSnapshot = 0x0103,

    // --- PlacementGroup (`gid = 0`, `0x02xx`) ---
    PlacementRegisterTarget = 0x0201,
    PlacementTargetHeartbeat = 0x0202,
    PlacementGetChainTable = 0x0203,
    PlacementGetAllocView = 0x0204,
    PlacementBeginTailLearnerSync = 0x0205,
    PlacementPromoteTailLearner = 0x0206,
    PlacementDecommissionTarget = 0x0207,
    PlacementReportHealthAndWitness = 0x0208,
    PlacementReportFatalIo = 0x0209,
    PlacementTryPivotRebuild = 0x020A,
    PlacementCompleteProbation = 0x020B,
    PlacementDetachTailLearner = 0x020C,
    PlacementGetShardMap = 0x020D,
    PlacementRegisterShard = 0x020E,
    PlacementPollHealingTasks = 0x0220,
    PlacementStartTargetDrain = 0x0221,
    PlacementCancelTargetDrain = 0x0222,
    PlacementGetDrainStatus = 0x0223,
    PlacementGetClusterStatus = 0x0224,
    PlacementEnrollTarget = 0x0225,
    PlacementVerifyRetirementFence = 0x0226,
    PlacementGetWriteCapKey = 0x0227,
    PlacementGetPeerAuthKey = 0x0228,

    // --- NamespaceGroup (`gid = s + 1`, `0x03xx`) ---
    NsMkdir = 0x0301,
    NsCreate = 0x0302,
    NsOpenFile = 0x0303,
    NsCloseFile = 0x0304,
    NsLookup = 0x0305,
    NsGetattr = 0x0306,
    NsSetattr = 0x0307,
    NsUnlink = 0x0308,
    NsRmdir = 0x0309,
    NsTruncate = 0x030A,
    NsDrainPendingZero = 0x030B,
    NsReaddir = 0x030C,
    NsRename = 0x030D,
    NsSymlink = 0x030E,
    NsReadlink = 0x030F,
    NsLink = 0x0310,
    NsReserveChunks = 0x0311,
    NsRecordChunkStripeOverride = 0x0312,
    NsCommitWriteBarrier = 0x0313,
    NsSealAndAtomicRename = 0x0314,
    NsSessionHeartbeat = 0x0315,
    NsFlock = 0x0316,
    NsCheckUnsupportedOp = 0x0317,
    NsGetChunkRouting = 0x0318,
    NsBootstrapRoot = 0x0319,
    NsLookupDentry = 0x031A,
    NsGetDirMeta = 0x0320,
    NsPreShardDir = 0x0321,
    NsSplitDirSubrange = 0x0322,
    NsFreezeSubrange = 0x0323,
    NsInstallPartitionEntries = 0x0324,
    NsCommitPartitionSplit = 0x0325,
    NsApplyOutboxOp = 0x0326,
    NsFreezeEmptyPartition = 0x0327,
    NsUnfreezePartition = 0x0328,
    NsSetDirQuota = 0x0329,
    NsGetDirQuota = 0x032A,
    NsListTrash = 0x032B,
    NsRestoreTrash = 0x032C,
    NsPurgeTrash = 0x032D,
    NsListInodes = 0x032E,
    NsCrossShardRenameCommit = 0x032F,
    NsVerifyWriterHandle = 0x0330,
    NsUnlinkChecked = 0x0331,
    NsRmdirChecked = 0x0332,
    NsRenameChecked = 0x0333,
    NsSealAndAtomicRenameChecked = 0x0334,
    NsSyncDirOwnerMode = 0x0335,
    NsGetDirOwnerMode = 0x0336,
    NsGetShardLoad = 0x0337,
    NsPruneOutboxDedup = 0x0338,
    NsAcquireQuotaGrant = 0x0339,
    NsRecallQuotaGrant = 0x033A,
    NsGetQuotaGrantStatus = 0x033B,
    NsListQuotaTrash = 0x033C,
    NsCloseFilePendingTrim = 0x033D,
    NsDirRenameLock = 0x033E,
    NsConfirmPartitionSplit = 0x033F,
    NsProbeRenameSrcState = 0x0340,
    NsSessionHeartbeatV2 = 0x0341,
    NsGetInodeQuotaUsage = 0x0342,
    NsReserveChunksV2 = 0x0343,
    NsGetWriteCapEpoch = 0x0344,
    NsAuthorizeChunkRedirect = 0x0345,
    NsGetDirMetaV2 = 0x0346,
    NsSplitDirSubrangeV2 = 0x0347,
    NsPreShardDirV2 = 0x0348,
    NsListTrashV2 = 0x0349,
    NsRestoreTrashV2 = 0x034A,

    // --- Client Session Callbacks (`0x04xx`) ---
    ClientFlushWriteBuffer = 0x0401,
    ClientRevokeWriteBuffer = 0x0402,

    // --- StorageTarget Data-Plane (`0x05xx`) ---
    StorageWriteChunk = 0x0501,
    StorageReadChunk = 0x0502,
    StorageDeleteChunk = 0x0503,
    StorageTruncateChunk = 0x0504,
    StorageTombstoneRedirected = 0x0505,
    StoragePing = 0x0506,
    StorageStreamSubblock = 0x0507,
    CraqForwardWrite = 0x0508,
    CraqCommitClean = 0x0509,
    CraqQueryCommittedVersion = 0x050A,
    CraqSplicePendingDirty = 0x050B,
    CraqFetchMutationLog = 0x050C,
    CraqFetchChunkDigest = 0x050D,
    CraqFetchChunkRaw = 0x050E,
    CraqHydrateRedirect = 0x050F,
    CraqForwardTruncate = 0x0510,
    CraqForwardDelete = 0x0511,
    ChunkKvPut = 0x0520,
    ChunkKvGet = 0x0521,
    ChunkKvDelete = 0x0522,
    ChunkKvBatchGet = 0x0523,
    StorageListChunks = 0x0524,
    StorageTriggerScrub = 0x0530,
    StorageFenceChainRead = 0x0531,
    StorageRevokeWriteCap = 0x0532,

    // --- RDMA QP Handshake (`0x06xx`) ---
    RdmaExchangeQp = 0x0601,
    RdmaVerifyPeer = 0x0602,
}

impl RpcOpCode {
    /// Converts a raw `u16` wire op-code into [`RpcOpCode`].
    pub const fn from_u16(raw: u16) -> Option<Self> {
        match raw {
            0x0101 => Some(Self::RaftAppendEntries),
            0x0102 => Some(Self::RaftVote),
            0x0103 => Some(Self::RaftInstallSnapshot),
            0x0201 => Some(Self::PlacementRegisterTarget),
            0x0202 => Some(Self::PlacementTargetHeartbeat),
            0x0203 => Some(Self::PlacementGetChainTable),
            0x0204 => Some(Self::PlacementGetAllocView),
            0x0205 => Some(Self::PlacementBeginTailLearnerSync),
            0x0206 => Some(Self::PlacementPromoteTailLearner),
            0x0207 => Some(Self::PlacementDecommissionTarget),
            0x0208 => Some(Self::PlacementReportHealthAndWitness),
            0x0209 => Some(Self::PlacementReportFatalIo),
            0x020A => Some(Self::PlacementTryPivotRebuild),
            0x020B => Some(Self::PlacementCompleteProbation),
            0x020C => Some(Self::PlacementDetachTailLearner),
            0x020D => Some(Self::PlacementGetShardMap),
            0x020E => Some(Self::PlacementRegisterShard),
            0x0220 => Some(Self::PlacementPollHealingTasks),
            0x0221 => Some(Self::PlacementStartTargetDrain),
            0x0222 => Some(Self::PlacementCancelTargetDrain),
            0x0223 => Some(Self::PlacementGetDrainStatus),
            0x0224 => Some(Self::PlacementGetClusterStatus),
            0x0225 => Some(Self::PlacementEnrollTarget),
            0x0226 => Some(Self::PlacementVerifyRetirementFence),
            0x0227 => Some(Self::PlacementGetWriteCapKey),
            0x0228 => Some(Self::PlacementGetPeerAuthKey),
            0x0301 => Some(Self::NsMkdir),
            0x0302 => Some(Self::NsCreate),
            0x0303 => Some(Self::NsOpenFile),
            0x0304 => Some(Self::NsCloseFile),
            0x0305 => Some(Self::NsLookup),
            0x0306 => Some(Self::NsGetattr),
            0x0307 => Some(Self::NsSetattr),
            0x0308 => Some(Self::NsUnlink),
            0x0309 => Some(Self::NsRmdir),
            0x030A => Some(Self::NsTruncate),
            0x030B => Some(Self::NsDrainPendingZero),
            0x030C => Some(Self::NsReaddir),
            0x030D => Some(Self::NsRename),
            0x030E => Some(Self::NsSymlink),
            0x030F => Some(Self::NsReadlink),
            0x0310 => Some(Self::NsLink),
            0x0311 => Some(Self::NsReserveChunks),
            0x0312 => Some(Self::NsRecordChunkStripeOverride),
            0x0313 => Some(Self::NsCommitWriteBarrier),
            0x0314 => Some(Self::NsSealAndAtomicRename),
            0x0315 => Some(Self::NsSessionHeartbeat),
            0x0316 => Some(Self::NsFlock),
            0x0317 => Some(Self::NsCheckUnsupportedOp),
            0x0318 => Some(Self::NsGetChunkRouting),
            0x0319 => Some(Self::NsBootstrapRoot),
            0x031A => Some(Self::NsLookupDentry),
            0x0320 => Some(Self::NsGetDirMeta),
            0x0321 => Some(Self::NsPreShardDir),
            0x0322 => Some(Self::NsSplitDirSubrange),
            0x0323 => Some(Self::NsFreezeSubrange),
            0x0324 => Some(Self::NsInstallPartitionEntries),
            0x0325 => Some(Self::NsCommitPartitionSplit),
            0x0326 => Some(Self::NsApplyOutboxOp),
            0x0327 => Some(Self::NsFreezeEmptyPartition),
            0x0328 => Some(Self::NsUnfreezePartition),
            0x0329 => Some(Self::NsSetDirQuota),
            0x032A => Some(Self::NsGetDirQuota),
            0x032B => Some(Self::NsListTrash),
            0x032C => Some(Self::NsRestoreTrash),
            0x032D => Some(Self::NsPurgeTrash),
            0x032E => Some(Self::NsListInodes),
            0x032F => Some(Self::NsCrossShardRenameCommit),
            0x0330 => Some(Self::NsVerifyWriterHandle),
            0x0331 => Some(Self::NsUnlinkChecked),
            0x0332 => Some(Self::NsRmdirChecked),
            0x0333 => Some(Self::NsRenameChecked),
            0x0334 => Some(Self::NsSealAndAtomicRenameChecked),
            0x0335 => Some(Self::NsSyncDirOwnerMode),
            0x0336 => Some(Self::NsGetDirOwnerMode),
            0x0337 => Some(Self::NsGetShardLoad),
            0x0338 => Some(Self::NsPruneOutboxDedup),
            0x0339 => Some(Self::NsAcquireQuotaGrant),
            0x033A => Some(Self::NsRecallQuotaGrant),
            0x033B => Some(Self::NsGetQuotaGrantStatus),
            0x033C => Some(Self::NsListQuotaTrash),
            0x033D => Some(Self::NsCloseFilePendingTrim),
            0x033E => Some(Self::NsDirRenameLock),
            0x033F => Some(Self::NsConfirmPartitionSplit),
            0x0340 => Some(Self::NsProbeRenameSrcState),
            0x0341 => Some(Self::NsSessionHeartbeatV2),
            0x0342 => Some(Self::NsGetInodeQuotaUsage),
            0x0343 => Some(Self::NsReserveChunksV2),
            0x0344 => Some(Self::NsGetWriteCapEpoch),
            0x0345 => Some(Self::NsAuthorizeChunkRedirect),
            0x0346 => Some(Self::NsGetDirMetaV2),
            0x0347 => Some(Self::NsSplitDirSubrangeV2),
            0x0348 => Some(Self::NsPreShardDirV2),
            0x0349 => Some(Self::NsListTrashV2),
            0x034A => Some(Self::NsRestoreTrashV2),
            0x0401 => Some(Self::ClientFlushWriteBuffer),
            0x0402 => Some(Self::ClientRevokeWriteBuffer),
            0x0501 => Some(Self::StorageWriteChunk),
            0x0502 => Some(Self::StorageReadChunk),
            0x0503 => Some(Self::StorageDeleteChunk),
            0x0504 => Some(Self::StorageTruncateChunk),
            0x0505 => Some(Self::StorageTombstoneRedirected),
            0x0506 => Some(Self::StoragePing),
            0x0507 => Some(Self::StorageStreamSubblock),
            0x0508 => Some(Self::CraqForwardWrite),
            0x0509 => Some(Self::CraqCommitClean),
            0x050A => Some(Self::CraqQueryCommittedVersion),
            0x050B => Some(Self::CraqSplicePendingDirty),
            0x050C => Some(Self::CraqFetchMutationLog),
            0x050D => Some(Self::CraqFetchChunkDigest),
            0x050E => Some(Self::CraqFetchChunkRaw),
            0x050F => Some(Self::CraqHydrateRedirect),
            0x0510 => Some(Self::CraqForwardTruncate),
            0x0511 => Some(Self::CraqForwardDelete),
            0x0520 => Some(Self::ChunkKvPut),
            0x0521 => Some(Self::ChunkKvGet),
            0x0522 => Some(Self::ChunkKvDelete),
            0x0523 => Some(Self::ChunkKvBatchGet),
            0x0524 => Some(Self::StorageListChunks),
            0x0530 => Some(Self::StorageTriggerScrub),
            0x0531 => Some(Self::StorageFenceChainRead),
            0x0532 => Some(Self::StorageRevokeWriteCap),
            0x0601 => Some(Self::RdmaExchangeQp),
            0x0602 => Some(Self::RdmaVerifyPeer),
            _ => None,
        }
    }
}

/// Lossless serializable representation of [`ZulufsError`] over the wire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireRpcError {
    StaleChainEpoch {
        expected: ChainEpoch,
        actual: ChainEpoch,
    },
    TargetLeaseExpired {
        target_id: TargetId,
    },
    StaleDirPartitionEpoch {
        expected: u64,
        actual: u64,
    },
    ChunkRedirectedRefreshMeta {
        chunk_id: ChunkId,
        new_chain_id: Option<ChainId>,
    },
    ChecksumMismatch {
        expected: u32,
        actual: u32,
        block_index: u32,
    },
    EphemeralDigestMismatch {
        expected: u64,
        actual: u64,
    },
    NoSpaceSoftWatermark {
        slice_id: SliceId,
        available_bytes: u64,
        required_bytes: u64,
    },
    NoSpaceHard {
        reason: String,
    },
    QuotaExceeded(String),
    ColumnFamilyNotFound(String),
    ChunkNotFound(ChunkId),
    ChunkEpochConflict {
        chunk_id: ChunkId,
        expected: u64,
        actual: u64,
    },
    DmaPinActive {
        chunk_id: ChunkId,
        active_pins: u32,
    },
    BufferPoolExhausted {
        channel: String,
    },
    InvalidArgument(String),
    UnsupportedOperation(String),
    NotLeader {
        group_id: u32,
        leader_id: Option<u64>,
        leader_addr: Option<String>,
    },
    EntryNotFound(String),
    AlreadyExists(String),
    NotADirectory(String),
    IsADirectory(String),
    DirectoryNotEmpty(String),
    LockConflict(String),
    StaleTruncateSeq {
        expected_min: u32,
        actual: u32,
    },
    ClientLeaseExpired {
        session_id: u64,
    },
    PermissionDenied(String),
    SymlinkLoop(String),
    Busy(String),
    StaleHandle(String),
    RdmaUnavailable(String),
    TransportClosed(String),
    Io(String),
    Kv(String),
    Codec(String),
    /// Appended at the end because `zulufs_common::codec` encodes enum variants by declaration-order index.
    UringUnavailable(String),
}

impl From<&ZulufsError> for WireRpcError {
    fn from(err: &ZulufsError) -> Self {
        match err {
            ZulufsError::StaleChainEpoch { expected, actual } => Self::StaleChainEpoch {
                expected: *expected,
                actual: *actual,
            },
            ZulufsError::TargetLeaseExpired { target_id } => Self::TargetLeaseExpired {
                target_id: *target_id,
            },
            ZulufsError::StaleDirPartitionEpoch { expected, actual } => {
                Self::StaleDirPartitionEpoch {
                    expected: *expected,
                    actual: *actual,
                }
            }
            ZulufsError::ChunkRedirectedRefreshMeta {
                chunk_id,
                new_chain_id,
            } => Self::ChunkRedirectedRefreshMeta {
                chunk_id: *chunk_id,
                new_chain_id: *new_chain_id,
            },
            ZulufsError::ChecksumMismatch {
                expected,
                actual,
                block_index,
            } => Self::ChecksumMismatch {
                expected: *expected,
                actual: *actual,
                block_index: *block_index,
            },
            ZulufsError::EphemeralDigestMismatch { expected, actual } => {
                Self::EphemeralDigestMismatch {
                    expected: *expected,
                    actual: *actual,
                }
            }
            ZulufsError::NoSpaceSoftWatermark {
                slice_id,
                available_bytes,
                required_bytes,
            } => Self::NoSpaceSoftWatermark {
                slice_id: *slice_id,
                available_bytes: *available_bytes,
                required_bytes: *required_bytes,
            },
            ZulufsError::NoSpaceHard { reason } => Self::NoSpaceHard {
                reason: reason.clone(),
            },
            ZulufsError::QuotaExceeded(s) => Self::QuotaExceeded(s.clone()),
            ZulufsError::ColumnFamilyNotFound(s) => Self::ColumnFamilyNotFound(s.clone()),
            ZulufsError::ChunkNotFound(c) => Self::ChunkNotFound(*c),
            ZulufsError::ChunkEpochConflict {
                chunk_id,
                expected,
                actual,
            } => Self::ChunkEpochConflict {
                chunk_id: *chunk_id,
                expected: *expected,
                actual: *actual,
            },
            ZulufsError::DmaPinActive {
                chunk_id,
                active_pins,
            } => Self::DmaPinActive {
                chunk_id: *chunk_id,
                active_pins: *active_pins,
            },
            ZulufsError::BufferPoolExhausted { channel } => Self::BufferPoolExhausted {
                channel: (*channel).to_string(),
            },
            ZulufsError::InvalidArgument(s) => Self::InvalidArgument(s.clone()),
            ZulufsError::UnsupportedOperation(s) => Self::UnsupportedOperation(s.clone()),
            ZulufsError::NotLeader {
                group_id,
                leader_id,
                leader_addr,
            } => Self::NotLeader {
                group_id: *group_id,
                leader_id: *leader_id,
                leader_addr: leader_addr.clone(),
            },
            ZulufsError::EntryNotFound(s) => Self::EntryNotFound(s.clone()),
            ZulufsError::AlreadyExists(s) => Self::AlreadyExists(s.clone()),
            ZulufsError::NotADirectory(s) => Self::NotADirectory(s.clone()),
            ZulufsError::IsADirectory(s) => Self::IsADirectory(s.clone()),
            ZulufsError::DirectoryNotEmpty(s) => Self::DirectoryNotEmpty(s.clone()),
            ZulufsError::LockConflict(s) => Self::LockConflict(s.clone()),
            ZulufsError::StaleTruncateSeq {
                expected_min,
                actual,
            } => Self::StaleTruncateSeq {
                expected_min: *expected_min,
                actual: *actual,
            },
            ZulufsError::ClientLeaseExpired { session_id } => Self::ClientLeaseExpired {
                session_id: *session_id,
            },
            ZulufsError::PermissionDenied(s) => Self::PermissionDenied(s.clone()),
            ZulufsError::SymlinkLoop(s) => Self::SymlinkLoop(s.clone()),
            ZulufsError::Busy(s) => Self::Busy(s.clone()),
            ZulufsError::StaleHandle(s) => Self::StaleHandle(s.clone()),
            ZulufsError::RdmaUnavailable(s) => Self::RdmaUnavailable(s.clone()),
            ZulufsError::TransportClosed(s) => Self::TransportClosed(s.clone()),
            ZulufsError::Io(e) => Self::Io(e.to_string()),
            ZulufsError::Kv(s) => Self::Kv(s.clone()),
            ZulufsError::Codec(s) => Self::Codec(s.clone()),
            ZulufsError::UringUnavailable(s) => Self::UringUnavailable(s.clone()),
        }
    }
}

impl From<WireRpcError> for ZulufsError {
    fn from(err: WireRpcError) -> Self {
        match err {
            WireRpcError::StaleChainEpoch { expected, actual } => {
                Self::StaleChainEpoch { expected, actual }
            }
            WireRpcError::TargetLeaseExpired { target_id } => {
                Self::TargetLeaseExpired { target_id }
            }
            WireRpcError::StaleDirPartitionEpoch { expected, actual } => {
                Self::StaleDirPartitionEpoch { expected, actual }
            }
            WireRpcError::ChunkRedirectedRefreshMeta {
                chunk_id,
                new_chain_id,
            } => Self::ChunkRedirectedRefreshMeta {
                chunk_id,
                new_chain_id,
            },
            WireRpcError::ChecksumMismatch {
                expected,
                actual,
                block_index,
            } => Self::ChecksumMismatch {
                expected,
                actual,
                block_index,
            },
            WireRpcError::EphemeralDigestMismatch { expected, actual } => {
                Self::EphemeralDigestMismatch { expected, actual }
            }
            WireRpcError::NoSpaceSoftWatermark {
                slice_id,
                available_bytes,
                required_bytes,
            } => Self::NoSpaceSoftWatermark {
                slice_id,
                available_bytes,
                required_bytes,
            },
            WireRpcError::NoSpaceHard { reason } => Self::NoSpaceHard { reason },
            WireRpcError::QuotaExceeded(s) => Self::QuotaExceeded(s),
            WireRpcError::ColumnFamilyNotFound(s) => Self::ColumnFamilyNotFound(s),
            WireRpcError::ChunkNotFound(c) => Self::ChunkNotFound(c),
            WireRpcError::ChunkEpochConflict {
                chunk_id,
                expected,
                actual,
            } => Self::ChunkEpochConflict {
                chunk_id,
                expected,
                actual,
            },
            WireRpcError::DmaPinActive {
                chunk_id,
                active_pins,
            } => Self::DmaPinActive {
                chunk_id,
                active_pins,
            },
            WireRpcError::BufferPoolExhausted { channel } => Self::BufferPoolExhausted {
                channel: match channel.as_str() {
                    "read_staging" => "read_staging",
                    "client_hop1" => "client_hop1",
                    "chain_hop2" => "chain_hop2",
                    "tail_hop3" => "tail_hop3",
                    "admin_bg" => "admin_bg",
                    "stream_staging" => "stream_staging",
                    _ => "remote",
                },
            },
            WireRpcError::InvalidArgument(s) => Self::InvalidArgument(s),
            WireRpcError::UnsupportedOperation(s) => Self::UnsupportedOperation(s),
            WireRpcError::NotLeader {
                group_id,
                leader_id,
                leader_addr,
            } => Self::NotLeader {
                group_id,
                leader_id,
                leader_addr,
            },
            WireRpcError::EntryNotFound(s) => Self::EntryNotFound(s),
            WireRpcError::AlreadyExists(s) => Self::AlreadyExists(s),
            WireRpcError::NotADirectory(s) => Self::NotADirectory(s),
            WireRpcError::IsADirectory(s) => Self::IsADirectory(s),
            WireRpcError::DirectoryNotEmpty(s) => Self::DirectoryNotEmpty(s),
            WireRpcError::LockConflict(s) => Self::LockConflict(s),
            WireRpcError::StaleTruncateSeq {
                expected_min,
                actual,
            } => Self::StaleTruncateSeq {
                expected_min,
                actual,
            },
            WireRpcError::ClientLeaseExpired { session_id } => {
                Self::ClientLeaseExpired { session_id }
            }
            WireRpcError::PermissionDenied(s) => Self::PermissionDenied(s),
            WireRpcError::SymlinkLoop(s) => Self::SymlinkLoop(s),
            WireRpcError::Busy(s) => Self::Busy(s),
            WireRpcError::StaleHandle(s) => Self::StaleHandle(s),
            WireRpcError::RdmaUnavailable(s) => Self::RdmaUnavailable(s),
            WireRpcError::TransportClosed(s) => Self::TransportClosed(s),
            WireRpcError::Io(s) => Self::Io(std::io::Error::other(s)),
            WireRpcError::Kv(s) => Self::Kv(s),
            WireRpcError::Codec(s) => Self::Codec(s),
            WireRpcError::UringUnavailable(s) => Self::UringUnavailable(s),
        }
    }
}

/// Shared directory metadata record stored in `g{gid}_state` under `b"D/"` (`P1-4`, `ADR-0008`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirMeta {
    pub parent_ino: InodeId,
    pub local_dentry_count: u64,
    pub partitions: Vec<DirectoryPartitionRange>,
    /// Inherited directory quota root inode (`None` = no quota attached).
    pub quota_root_ino: Option<InodeId>,
    /// Active narrow-range freeze subrange during Freeze-Ship-Switch dynamic half-split.
    pub frozen_subrange: Option<(u16, u16)>,
    /// `true` while `FreezeEmptyPartition` fencing is held for split-directory `rmdir`.
    pub deleting: bool,
    /// Deterministic Raft timestamp (`ms`) after which a crashed split/rmdir freeze auto-expires.
    pub freeze_lease_expires_ms: u64,
    /// In-flight multi-page `InstallPartitionEntries` subrange `(start_hash, end_hash)` on `dest_shard`
    /// held non-readable/non-writable/non-splittable until `ConfirmPartitionSplit`,
    /// `UpdateDirPartitionTable`, or `AbortPartitionSplit` commits.
    pub installing_subrange: Option<(u16, u16)>,
    /// Deterministic Raft timestamp (`ms`) bounding disjoint staging supersession for an abandoned
    /// `staging_partition` / `installing_subrange` (never un-fences reads/writes on timeout).
    pub installing_expires_ms: u64,
    /// Uncommitted multi-page destination partition header staged before `final_batch == true` so
    /// aborted multi-page transfers never mutate active `partitions` routing prematurely.
    pub staging_partition: Option<DirectoryPartitionRange>,
}

/// Wire-compatible V1 [`DirMeta`] layout preserved for legacy `NsGetDirMeta` (`0x0320`) and
/// `NsSplitDirSubrange` (`0x0322`) responses during rolling upgrades (`ADR-0014`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirMetaV1 {
    pub parent_ino: InodeId,
    pub local_dentry_count: u64,
    pub partitions: Vec<DirectoryPartitionRange>,
    pub quota_root_ino: Option<InodeId>,
    pub frozen_subrange: Option<(u16, u16)>,
    pub deleting: bool,
    pub freeze_lease_expires_ms: u64,
}

impl From<&DirMeta> for DirMetaV1 {
    fn from(dm: &DirMeta) -> Self {
        Self {
            parent_ino: dm.parent_ino,
            local_dentry_count: dm.local_dentry_count,
            partitions: dm.partitions.clone(),
            quota_root_ino: dm.quota_root_ino,
            frozen_subrange: dm.frozen_subrange,
            deleting: dm.deleting,
            freeze_lease_expires_ms: dm.freeze_lease_expires_ms,
        }
    }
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

impl DirMeta {
    /// Constructs a fresh single-partition [`DirMeta`] with default M5 split/quota fields.
    pub fn single_partition(parent_ino: InodeId, partition: DirectoryPartitionRange) -> Self {
        Self {
            parent_ino,
            local_dentry_count: 0,
            partitions: vec![partition],
            quota_root_ino: None,
            frozen_subrange: None,
            deleting: false,
            freeze_lease_expires_ms: 0,
            installing_subrange: None,
            installing_expires_ms: 0,
            staging_partition: None,
        }
    }

    /// Returns the highest active directory partition epoch (defaults to `1`).
    pub fn max_partition_epoch(&self) -> u64 {
        self.partitions
            .iter()
            .map(|p| p.partition_epoch)
            .max()
            .unwrap_or(1)
    }

    /// Returns the highest active partition epoch owned by `shard` (defaults to `1`).
    pub fn shard_max_partition_epoch(&self, shard: HomeShardId) -> u64 {
        self.partitions
            .iter()
            .filter(|p| p.owner_shard == shard)
            .map(|p| p.partition_epoch)
            .max()
            .unwrap_or(1)
    }

    /// Resolves the [`HomeShardId`] owning `hash16` in `self.partitions`.
    pub fn shard_for_hash16(&self, hash16: u16) -> Option<HomeShardId> {
        self.partitions
            .iter()
            .find(|p| p.contains(hash16))
            .map(|p| p.owner_shard)
    }
}

/// Sparse `ChunkStripe` override record stored under key tag `b'S'` (`CHUNK_STRIPE_KEY_TAG`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkStripeRecord {
    pub current_chain: ChainId,
    pub historical_chains: Vec<ChainId>,
}

/// Per-inode `O(1)` async truncate fence state (`ADR-0009`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InodeTruncateFence {
    pub pending_zero_offset: Option<u64>,
    /// Pairs of `(from_chunk_idx, cutoff_truncate_seq)` still awaiting background `Graveyard` deletion.
    pub cutoffs: Vec<(u32, u32)>,
}

impl InodeTruncateFence {
    /// Computes the minimum valid `truncate_seq` for `chunk_idx` to prevent pre-truncate resurrection.
    pub fn min_valid_truncate_seq(&self, chunk_idx: u32) -> u32 {
        let mut max_cutoff = 0u32;
        for &(from_chunk, cutoff_seq) in &self.cutoffs {
            if chunk_idx >= from_chunk {
                max_cutoff = max_cutoff.max(cutoff_seq);
            }
        }
        max_cutoff
    }
}

/// Active write-buffer lease mode for an inode (`ADR-0006`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WriteBufferMode {
    None,
    ExclusiveBuffered { holder_session: u64 },
    Revoking { holder_session: u64 },
    DirectUnbuffered,
}

/// Advisory whole-file `flock` mode (`ADR-0006`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FlockMode {
    Shared,
    Exclusive,
    Unlock,
}

/// Unsupported POSIX operation kinds explicitly rejected per `ADR-0006`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum UnsupportedOpKind {
    ByteRangeWriteLock,
    SharedWritableMmap,
    MultiNodeAppend,
}

// ============================================================================
// PlacementGroup RPCs (`gid = 0`)
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterTargetReq {
    pub target_id: TargetId,
    pub host_id: HostId,
    pub rack_id: RackId,
    pub endpoint: String,
    pub boot_instance_id: u64,
    pub total_bytes: u64,
    pub free_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterTargetResp {
    pub chain_table: ChainTable,
    pub active_alloc_view_id: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TargetHeartbeatReq {
    pub target_id: TargetId,
    pub boot_instance_id: u64,
    pub heartbeat_seq: u64,
    pub free_bytes: u64,
    pub total_bytes: u64,
    /// Per-worker monotonic progress counters for pinned-worker stall detection (`audit.md` Defect 6).
    pub worker_progress_tickets: Vec<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TargetHeartbeatResp {
    pub heartbeat_seq: u64,
    pub chain_table: ChainTable,
    pub active_alloc_view_id: u32,
    /// Whether `PlacementGroup` renewed this target's coordinator lease (`false` on worker stall).
    pub lease_renewed: bool,
    /// Coordinator lease grace window (`ms`) so the storage target enforces
    /// `local_read_duration_ms < coordinator_grace_ms` (`ADR-0012`).
    pub coordinator_grace_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetChainTableReq {
    pub min_epoch: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetChainTableResp {
    pub chain_table: ChainTable,
    pub active_alloc_view_id: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetAllocViewReq {
    pub alloc_view_id: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetAllocViewResp {
    pub alloc_view: AllocView,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BeginTailLearnerSyncReq {
    pub chain_id: ChainId,
    pub learner_target: TargetId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PromoteTailLearnerReq {
    pub chain_id: ChainId,
    pub replace_member: TargetId,
    /// Optional `E_4b` epoch fence ensuring a delayed or detached learner cannot promote after
    /// `ChainEpoch` advanced (`B-P0-2`).
    pub expected_chain_epoch: Option<ChainEpoch>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecommissionTargetReq {
    pub target_id: TargetId,
}

/// Directed peer reachability observation for `Panorama` witness cross-checking (`ADR-0012`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerWitnessReport {
    pub target_id: TargetId,
    pub reachable: bool,
    pub rtt_us: u64,
}

/// Combined `Perseus` local QD-normalized latency + `Panorama` directed peer witness report (`0x0208`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReportHealthAndWitnessReq {
    pub reporter_target_id: TargetId,
    pub reporter_rack_id: RackId,
    pub boot_instance_id: u64,
    pub p99_local_us: u64,
    pub queue_depth: u32,
    pub worker_progress_tickets: Vec<u64>,
    pub peer_witnesses: Vec<PeerWitnessReport>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReportHealthAndWitnessResp {
    pub chain_table: ChainTable,
    pub active_alloc_view_id: u32,
}

/// `< 1 s` self-fencing report on hard media/WAL I/O error (`EIO`/`EROFS`/`ENODEV`, `0x0209`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReportFatalIoReq {
    pub target_id: TargetId,
    pub boot_instance_id: u64,
    pub errno_code: i32,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReportFatalIoResp {
    pub fenced: bool,
    pub chain_table: ChainTable,
    pub active_alloc_view_id: u32,
}

/// `4-Gate` single-shot mid-rebuild pivot evaluation request (`0x020A`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TryPivotRebuildReq {
    pub chain_id: ChainId,
    pub original_target: TargetId,
    pub replacement_target: TargetId,
    pub replacement_progress_pct: u8,
    pub replacement_remaining_bytes: u64,
    pub original_delta_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TryPivotRebuildResp {
    pub pivoted: bool,
    pub reason: String,
    pub chain_table: ChainTable,
    pub active_alloc_view_id: u32,
}

/// Transitions `(chain_id, target_id)` from `4a. ProbationCatchUp` -> `4b. TailSyncing` (`0x020B`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompleteProbationReq {
    pub chain_id: ChainId,
    pub target_id: TargetId,
    pub residual_delta_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompleteProbationResp {
    pub attached: bool,
    pub retry_after_ms: u64,
    pub chain_table: ChainTable,
    pub active_alloc_view_id: u32,
}

/// `Tail` fast circuit breaker detaching a slow/failing `4b` learner back to `4a` (`0x020C`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DetachTailLearnerReq {
    pub chain_id: ChainId,
    pub learner_target: TargetId,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DetachTailLearnerResp {
    pub detached: bool,
    pub chain_table: ChainTable,
    pub active_alloc_view_id: u32,
}

// ============================================================================
// NamespaceGroup RPCs (`gid = s + 1`)
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MkdirReq {
    pub parent: InodeId,
    pub name: String,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateReq {
    pub parent: InodeId,
    pub name: String,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub session_id: u64,
    pub handle_id: u64,
    pub callback_endpoint: Option<String>,
    pub expected_size: Option<u64>,
    pub alloc_view_id: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenFileReq {
    pub inode_id: InodeId,
    pub session_id: u64,
    pub handle_id: u64,
    pub write: bool,
    pub trunc: bool,
    pub callback_endpoint: Option<String>,
    pub expected_size: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenFileResp {
    pub attr: InodeAttr,
    pub alloc_map: ChunkAllocMap,
    pub truncate_fence: InodeTruncateFence,
    pub write_mode: WriteBufferMode,
    /// Number of currently open writer handles across the cluster (`ADR-0004` `L1` cache gate).
    pub writer_count: u32,
    /// Directory partition epoch when the opened inode is a directory (`0` for regular files).
    pub dir_partition_epoch: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CloseFileReq {
    pub inode_id: InodeId,
    pub session_id: u64,
    pub handle_id: u64,
    pub write: bool,
    pub final_size: Option<u64>,
    pub observed_truncate_seq: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyWriterHandleReq {
    pub inode_id: InodeId,
    pub session_id: u64,
    pub handle_id: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyWriterHandleResp {
    pub attr: InodeAttr,
    pub owns_writer: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LookupReq {
    pub parent: InodeId,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetattrReq {
    pub inode_id: InodeId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetattrResp {
    pub attr: InodeAttr,
    pub alloc_map: ChunkAllocMap,
    pub truncate_fence: InodeTruncateFence,
    /// Number of currently open writer handles across the cluster (`ADR-0004` `L1` cache gate).
    pub writer_count: u32,
    /// Directory partition epoch when `attr.file_type == Directory` (`0` for regular/symlink).
    pub dir_partition_epoch: u64,
}

/// Partition-epoch-tagged lookup response (`NsLookupDentry`, `0x031A`) returning the parent
/// directory's authoritative `parent_dir_partition_epoch` on BOTH hits and `None` (`ENOENT`) misses.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LookupDentryResp {
    pub attr: Option<InodeAttr>,
    pub parent_dir_partition_epoch: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetattrReq {
    pub inode_id: InodeId,
    pub mode: Option<u32>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub atime_ns: Option<i64>,
    pub mtime_ns: Option<i64>,
    pub size: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnlinkReq {
    pub parent: InodeId,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RmdirReq {
    pub parent: InodeId,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TruncateReq {
    pub inode_id: InodeId,
    pub new_size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DrainPendingZeroReq {
    pub inode_id: InodeId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReaddirReq {
    pub parent: InodeId,
    pub partition_epoch: Option<u64>,
    pub cursor: Option<u64>,
    pub limit: usize,
    /// Optional explicit partition hash range `(start_hash, end_hash)` when a shard hosts > 1
    /// non-contiguous partition for `parent` (`R1 P1-5`).
    pub hash_range: Option<(u16, u16)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReaddirResp {
    pub partition_epoch: u64,
    pub entries: Vec<DirEntry>,
    pub next_cursor: Option<u64>,
    pub local_dentry_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RenameReq {
    pub src_parent: InodeId,
    pub src_name: String,
    pub dst_parent: InodeId,
    pub dst_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SymlinkReq {
    pub parent: InodeId,
    pub name: String,
    pub target_path: String,
    pub uid: u32,
    pub gid: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadlinkReq {
    pub inode_id: InodeId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadlinkResp {
    pub target_path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LinkReq {
    pub inode_id: InodeId,
    pub new_parent: InodeId,
    pub new_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReserveChunksReq {
    pub inode_id: InodeId,
    pub target_chunk_idx: u32,
    pub sparse: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReserveChunksResp {
    pub alloc_map: ChunkAllocMap,
    pub truncate_seq: u32,
    pub size: u64,
    pub pending_zero_offset: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReserveChunksV2Req {
    pub inode_id: InodeId,
    pub target_chunk_idx: u32,
    pub sparse: bool,
    pub min_write_end: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReserveChunksV2Resp {
    pub alloc_map: ChunkAllocMap,
    pub truncate_seq: u32,
    pub size: u64,
    pub pending_zero_offset: Option<u64>,
    pub paid_byte_limit: Option<u64>,
    pub write_cap: Option<crate::auth::WriteCapToken>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct GetWriteCapEpochReq {
    pub shard_id: HomeShardId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetWriteCapEpochResp {
    pub shard_cap_epoch: u64,
    /// Unexpired per-inode `(inode_id, min_cap_gen, retention_until_ms)` revocation floors so
    /// fresh/replacement storage targets rehydrate active lifecycle revocations on bootstrap.
    #[serde(default)]
    pub inode_min_cap_gens: Vec<(InodeId, u64, u64)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthorizeChunkRedirectReq {
    pub chunk_id: ChunkId,
    pub old_chain_id: ChainId,
    pub new_chain_id: ChainId,
    pub observed_truncate_seq: u32,
    pub min_write_end: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthorizeChunkRedirectResp {
    pub write_cap: crate::auth::WriteCapToken,
    pub paid_byte_limit: Option<u64>,
    pub truncate_seq: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordChunkStripeOverrideReq {
    pub chunk_id: ChunkId,
    pub old_chain_id: Option<ChainId>,
    pub new_chain_id: ChainId,
    /// Optional writer-observed `inode.truncate_seq` to prevent pre-truncate chunk resurrection (`P1-7`).
    pub observed_truncate_seq: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetChunkRoutingReq {
    pub chunk_id: ChunkId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetChunkRoutingResp {
    pub override_chain: Option<ChainId>,
    pub truncate_fence: InodeTruncateFence,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommitWriteBarrierReq {
    pub inode_id: InodeId,
    pub session_id: u64,
    pub min_size: u64,
    pub observed_truncate_seq: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SealAndAtomicRenameReq {
    pub session_id: u64,
    pub handle_id: u64,
    pub tmp_parent: InodeId,
    pub tmp_name: String,
    pub dst_parent: InodeId,
    pub dst_name: String,
    pub final_size: u64,
    pub observed_truncate_seq: u32,
}

/// Expected state of a directory entry verified atomically inside the Namespace Raft FSM.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExpectedDentry {
    Absent,
    Inode(InodeId),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckedUnlinkReq {
    pub req: UnlinkReq,
    pub caller_uid: u32,
    pub expected_inode: InodeId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckedRmdirReq {
    pub req: RmdirReq,
    pub caller_uid: u32,
    pub expected_inode: InodeId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckedRenameReq {
    pub req: RenameReq,
    pub caller_uid: u32,
    pub expected_src_inode: InodeId,
    pub expected_dst: ExpectedDentry,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckedSealAndAtomicRenameReq {
    pub req: SealAndAtomicRenameReq,
    pub caller_uid: u32,
    pub expected_tmp_inode: InodeId,
    pub expected_dst: ExpectedDentry,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct SyncDirOwnerModeReq {
    pub dir_ino: InodeId,
    pub uid: u32,
    pub mode: u32,
    pub version: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct GetDirOwnerModeReq {
    pub dir_ino: InodeId,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct GetDirOwnerModeResp {
    pub uid: u32,
    pub mode: u32,
    pub version: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReportedInodeSize {
    pub inode_id: InodeId,
    pub size: u64,
    pub observed_truncate_seq: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionHeartbeatReq {
    pub session_id: u64,
    pub heartbeat_seq: u64,
    pub callback_endpoint: Option<String>,
    pub reported_sizes: Vec<ReportedInodeSize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionHeartbeatResp {
    pub heartbeat_seq: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FencedInodeNotice {
    pub inode_id: InodeId,
    pub truncate_seq: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionHeartbeatV2Resp {
    pub heartbeat_seq: u64,
    pub fenced_inodes: Vec<FencedInodeNotice>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlockReq {
    pub inode_id: InodeId,
    pub session_id: u64,
    pub owner_id: u64,
    pub mode: FlockMode,
    pub nonblocking: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckUnsupportedOpReq {
    pub kind: UnsupportedOpKind,
}

// ============================================================================
// Client Session Callback RPCs (`0x04xx`)
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlushWriteBufferReq {
    pub inode_id: InodeId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlushWriteBufferResp {
    pub inode_id: InodeId,
    pub flushed_size: u64,
    pub observed_truncate_seq: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RevokeWriteBufferReq {
    pub inode_id: InodeId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RevokeWriteBufferResp {
    pub inode_id: InodeId,
    pub flushed_size: u64,
    pub observed_truncate_seq: u32,
}

// ============================================================================
// StorageTarget Data-Plane RPCs (`0x05xx`)
// ============================================================================

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WireWriteChecksums {
    pub head_edge_crc32c: Option<u32>,
    pub interior_block_crc32c: Vec<u32>,
    pub tail_edge_crc32c: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageWriteChunkReq {
    pub chain_id: ChainId,
    pub chain_epoch: ChainEpoch,
    pub chunk_id: ChunkId,
    pub offset: u32,
    pub len: u32,
    pub truncate_seq: u32,
    pub min_valid_truncate_seq: u32,
    pub commit_immediately: bool,
    /// Optional client-assigned stream identifier distinguishing concurrent `StorageStreamSubblock`
    /// streams targeting the same `(peer, chunk_id)` (`0` for single-shot `StorageWriteChunk`).
    pub stream_id: u64,
    /// Explicit starting chunk offset for `StorageStreamSubblock` streams so reordered or retried
    /// tail subblocks can NEVER implicitly initialize a partial stream from a later offset.
    pub stream_base_offset: Option<u32>,
    pub checksums: WireWriteChecksums,
    /// Inline bytes for small control writes (`<= 64 KiB`), or `None` when using server-initiated RMA.
    #[serde(with = "crate::codec::opt_bytes")]
    pub inline_data: Option<Vec<u8>>,
    /// Client-exported Read-Only RMA window for server-initiated `rma_read_from_remote` (`ADR-0004`).
    pub rma_window: Option<RmaWindowDesc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageWriteChunkResp {
    pub chunk_id: ChunkId,
    pub version: ChunkVersion,
    pub tier: SlotTier,
    pub logical_byte_len: u32,
    pub committed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageReadChunkReq {
    pub chain_id: ChainId,
    pub chain_epoch: ChainEpoch,
    pub chunk_id: ChunkId,
    pub offset: u32,
    pub len: u32,
    pub min_valid_truncate_seq: u32,
    /// Client-exported Write-Only RMA window for server-initiated `rma_write_to_remote` (`ADR-0004`).
    pub rma_window: Option<RmaWindowDesc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageReadChunkResp {
    pub chunk_id: ChunkId,
    pub committed_version: ChunkVersion,
    pub tier: SlotTier,
    pub logical_byte_len: u32,
    pub bytes_read: u32,
    /// Present only when `rma_window` was `None` (inline control-plane read).
    #[serde(with = "crate::codec::opt_bytes")]
    pub inline_data: Option<Vec<u8>>,
    /// End-to-end per-`4 KiB` / edge `CRC32C` checksums for post-DMA client verification (`ADR-0002`/`ADR-0003`).
    pub checksums: Option<WireWriteChecksums>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageDeleteChunkReq {
    pub chain_id: ChainId,
    pub chain_epoch: ChainEpoch,
    pub chunk_id: ChunkId,
    pub cutoff_truncate_seq: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageDeleteChunkResp {
    pub deleted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageTruncateChunkReq {
    pub chain_id: ChainId,
    pub chain_epoch: ChainEpoch,
    pub chunk_id: ChunkId,
    pub new_len: u32,
    pub truncate_seq: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageTruncateChunkResp {
    pub old_len: u32,
    pub new_len: u32,
    pub freed_2m_subblocks: u32,
    pub zeroed_4k_sectors: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageTombstoneRedirectedReq {
    pub chain_id: ChainId,
    pub chain_epoch: ChainEpoch,
    pub chunk_id: ChunkId,
    pub new_chain_id: ChainId,
    pub freeze_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RdmaQpConnectInfo {
    pub qpn: u32,
    pub psn: u32,
    pub lid: u16,
    pub gid: [u8; 16],
    pub port_num: u8,
}

/// Hardware RDMA Protection Domain class negotiated during `RdmaExchangeQp` (`ADR-0015`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RdmaProtectionDomain {
    /// Storage node's `Client-Facing PD` (`IBV_ACCESS_LOCAL_WRITE` only; never exports `rkey`).
    /// Bound to all compute-node (`Mount Daemon` / `ZulufsClient`) Queue Pairs.
    ClientFacing,
    /// Storage node's `Peer-Cluster PD` (`IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ |
    /// IBV_ACCESS_REMOTE_WRITE`). Bound exclusively to storage-to-storage Queue Pairs for
    /// inter-replica CRAQ `Head -> Mid -> Tail` forwarding and peer hydration.
    PeerCluster,
}

/// Out-of-band QP/GID/PSN handshake request sent over the TCP `Control` lane (`0x0601`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RdmaExchangeQpReq {
    /// Calling peer's `TcpTransport::instance_id()`, correlating subsequent RPCs to this QP.
    pub peer_instance_id: u128,
    /// Server-side Protection Domain requested by the caller (`ADR-0015`).
    pub domain: RdmaProtectionDomain,
    /// Caller's local RC Queue Pair connection parameters (`qpn`, `psn`, `lid`, `gid`, `port_num`).
    pub connect_info: RdmaQpConnectInfo,
    /// Peer storage node's `TargetId` (required when `domain == RdmaProtectionDomain::PeerCluster`).
    pub sender_target_id: Option<TargetId>,
    /// Monotonic client-side QP generation preventing delayed `WIRE_FLAG_TCP_FALLBACK` frames
    /// from fencing a newer rebuilt Queue Pair.
    pub qp_generation: u64,
    /// Optional pre-shared cluster authentication token for `Peer-Cluster PD` admission (`ADR-0015`).
    pub cluster_token: Option<String>,
}

/// Out-of-band QP/GID/PSN handshake response (`0x0601`) carrying the server's RTS QP parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RdmaExchangeQpResp {
    /// Server's `TcpTransport::instance_id()`.
    pub server_instance_id: u128,
    /// Server-side Protection Domain bound to the newly established Queue Pair.
    pub domain: RdmaProtectionDomain,
    /// Server's newly created RC Queue Pair parameters transitioned to `RTR -> RTS`.
    pub connect_info: RdmaQpConnectInfo,
}

/// Lightweight `Control`-lane peer-identity callback (`0x0602`) verifying that the live
/// `StorageRpcServer` at a `PlacementGroup`-registered `target_info.endpoint` owns
/// `peer_instance_id` before granting `Peer-Cluster PD` QP admission (`ADR-0015`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RdmaVerifyPeerReq {
    pub expected_target_id: TargetId,
    pub peer_instance_id: u128,
}

/// Response to [`RdmaVerifyPeerReq`] (`0x0602`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RdmaVerifyPeerResp {
    pub target_id: TargetId,
    pub owns_peer_instance: bool,
}

/// Helper for `Create` / `Mkdir` / `Symlink` / `Lookup` returning `InodeAttr`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InodeAttrResp {
    pub attr: InodeAttr,
    pub file_type: FileType,
    /// Parent directory's authoritative partition epoch at lookup/create time.
    pub parent_dir_partition_epoch: u64,
}

// ============================================================================
// CRAQ Data-Plane & Healing RPCs (`0x0508..0x0511`)
// ============================================================================

/// Operation kind carried in multi-version dirty shadows (`dsh/`) and `PendingDirty` (`pdirty/`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DirtyOpKind {
    Write,
    Truncate { new_len: u32 },
    Delete { cutoff_truncate_seq: Option<u32> },
}

/// `Head -> Mid -> Tail` chain-replicated write forward (`0x0508`).
///
/// Strict wire size discipline: `inline_data` is permitted ONLY for `<= 64 KiB` (`TINY_KV_MAX_BYTES`);
/// payloads `> 64 KiB` travel via `rma_window` (`<= 2 MiB` per hop).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqForwardWriteReq {
    pub chain_id: ChainId,
    pub chain_epoch: ChainEpoch,
    pub chunk_id: ChunkId,
    pub assigned_version: ChunkVersion,
    pub prev_chunk_version: ChunkVersion,
    pub offset: u32,
    pub len: u32,
    pub subblock_mask: u32,
    pub truncate_seq: u32,
    pub min_valid_truncate_seq: u32,
    pub checksums: WireWriteChecksums,
    pub is_tiny_v1: bool,
    pub commit_immediately: bool,
    #[serde(with = "crate::codec::opt_bytes")]
    pub inline_data: Option<Vec<u8>>,
    pub rma_window: Option<RmaWindowDesc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqForwardWriteResp {
    pub chunk_id: ChunkId,
    pub committed_version: ChunkVersion,
    pub clean_subblock_mask: u32,
    pub tier: SlotTier,
    pub logical_byte_len: u32,
    pub committed: bool,
}

/// Explicit `Tail -> Mid -> Head` `CommitClean` notification (`0x0509`) or whole-chain
/// uncommitted-shadow rollback (`rollback_uncommitted_above == true`, `B-P0-2`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqCommitCleanReq {
    pub chain_id: ChainId,
    pub chain_epoch: ChainEpoch,
    pub chunk_id: ChunkId,
    pub committed_version: ChunkVersion,
    pub clean_subblock_mask: u32,
    pub rollback_uncommitted_above: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqCommitCleanResp {
    pub applied: bool,
    /// Authoritative `Tail` `committed_version` returned on whole-chain rollback (`B-P0-1`) so
    /// `Mid` and `Head` commit shadows `<= committed_version` and only roll back strictly above it!
    pub committed_version: ChunkVersion,
}

/// `50 µs` micro-batched `Version Arbiter` query sent to `Tail` on dirty sub-block reads (`0x050A`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqQueryCommittedVersionReq {
    pub chain_id: ChainId,
    pub chain_epoch: ChainEpoch,
    pub chunk_ids: Vec<ChunkId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CraqCommittedVersionItem {
    pub chunk_id: ChunkId,
    pub committed_version: ChunkVersion,
    pub logical_byte_len: u32,
    pub truncate_seq: u32,
    pub exists: bool,
    pub is_tombstone: bool,
    pub redirect_target: Option<ChainId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqQueryCommittedVersionResp {
    pub chain_epoch: ChainEpoch,
    pub items: Vec<CraqCommittedVersionItem>,
}

/// Authoritative post-splice chunk state returned by new `Tail` during `Epoch E+1` `Splice Handshake`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SpliceChunkState {
    Present {
        committed_version: ChunkVersion,
        truncate_seq: u32,
    },
    Tombstoned {
        new_chain_id: Option<ChainId>,
    },
    Absent,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpliceChunkEntry {
    pub chunk_id: ChunkId,
    pub state: SpliceChunkState,
}

/// `< 1 ms` `Epoch E+1` `PendingDirty` splice handshake (`0x050B`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqSplicePendingDirtyReq {
    pub chain_id: ChainId,
    pub chain_epoch: ChainEpoch,
    pub sender_pdirty_chunks: Vec<ChunkId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqSplicePendingDirtyResp {
    pub chain_epoch: ChainEpoch,
    pub entries: Vec<SpliceChunkEntry>,
}

/// Mutation entry persisted inside the `16,384`-entry point-key `ChainMutationLog`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChainMutationKind {
    Upsert {
        logical_byte_len: u32,
        truncate_seq: u32,
    },
    Truncate {
        new_len: u32,
        truncate_seq: u32,
    },
    Delete {
        cutoff_truncate_seq: Option<u32>,
    },
    Tombstone {
        new_chain_id: ChainId,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainMutationEntry {
    pub seq: u64,
    pub chunk_id: ChunkId,
    pub version: ChunkVersion,
    pub kind: ChainMutationKind,
}

/// Off-path `4a` & final `4b` range-scan-free `ChainMutationLog` delta fetch (`0x050C`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqFetchMutationLogReq {
    pub chain_id: ChainId,
    pub chain_epoch: ChainEpoch,
    pub from_seq: u64,
    pub max_entries: u32,
    pub required_chain_epoch: Option<ChainEpoch>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqFetchMutationLogResp {
    pub contiguous_committed_seq: u64,
    pub e4b_cut_seq: Option<u64>,
    pub log_expired: bool,
    pub entries: Vec<ChainMutationEntry>,
}

/// One chain-scoped chunk digest item returned by `CraqFetchChunkDigest` (`0x050D`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkDigestEntry {
    pub chunk_id: ChunkId,
    pub committed_version: ChunkVersion,
    pub logical_byte_len: u32,
    pub truncate_seq: u32,
    pub is_tombstone: bool,
    pub redirect_target: Option<ChainId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqFetchChunkDigestReq {
    pub chain_id: ChainId,
    pub chain_epoch: ChainEpoch,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqFetchChunkDigestResp {
    pub digest_base_seq: u64,
    pub entries: Vec<ChunkDigestEntry>,
}

/// Peer-to-peer `<= 2 MiB` chunk/sub-block raw pull (`0x050E`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqFetchChunkRawReq {
    pub chain_id: ChainId,
    pub chain_epoch: ChainEpoch,
    pub chunk_id: ChunkId,
    pub offset: u32,
    pub len: u32,
    pub min_valid_truncate_seq: u32,
    pub rma_window: Option<RmaWindowDesc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqFetchChunkRawResp {
    pub chunk_id: ChunkId,
    pub committed_version: ChunkVersion,
    pub tier: SlotTier,
    pub logical_byte_len: u32,
    pub truncate_seq: u32,
    pub bytes_read: u32,
    pub checksums: WireWriteChecksums,
    #[serde(with = "crate::codec::opt_bytes")]
    pub inline_data: Option<Vec<u8>>,
}

/// Server-driven destination-`Head` cross-chain hydration + patch splice (`0x050F`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqHydrateRedirectReq {
    pub old_chain_id: ChainId,
    pub old_head_endpoint: String,
    pub old_chain_epoch: ChainEpoch,
    pub new_chain_id: ChainId,
    pub new_chain_epoch: ChainEpoch,
    pub chunk_id: ChunkId,
    pub patch_offset: u32,
    pub patch_len: u32,
    pub truncate_seq: u32,
    pub min_valid_truncate_seq: u32,
    pub checksums: WireWriteChecksums,
    #[serde(with = "crate::codec::opt_bytes")]
    pub inline_data: Option<Vec<u8>>,
    pub rma_window: Option<RmaWindowDesc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqHydrateRedirectResp {
    pub chunk_id: ChunkId,
    pub version: ChunkVersion,
    pub tier: SlotTier,
    pub logical_byte_len: u32,
    pub committed: bool,
}

/// Chain-replicated `Head -> Mid -> Tail` truncate (`0x0510`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqForwardTruncateReq {
    pub chain_id: ChainId,
    pub chain_epoch: ChainEpoch,
    pub chunk_id: ChunkId,
    pub assigned_version: ChunkVersion,
    pub prev_chunk_version: ChunkVersion,
    pub new_len: u32,
    pub truncate_seq: u32,
    pub min_valid_truncate_seq: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqForwardTruncateResp {
    pub old_len: u32,
    pub new_len: u32,
    pub freed_2m_subblocks: u32,
    pub zeroed_4k_sectors: u32,
    pub committed_version: ChunkVersion,
}

/// Chain-replicated `Head -> Mid -> Tail` delete (`0x0511`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqForwardDeleteReq {
    pub chain_id: ChainId,
    pub chain_epoch: ChainEpoch,
    pub chunk_id: ChunkId,
    pub assigned_version: ChunkVersion,
    pub prev_chunk_version: ChunkVersion,
    pub cutoff_truncate_seq: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqForwardDeleteResp {
    pub deleted: bool,
    pub committed_version: ChunkVersion,
}

// ============================================================================
// Chunk KV Ephemeral Data-Plane RPCs (`0x0520..=0x0523`, ADR-0005)
// ============================================================================

/// Writes a `256-bit` KVCache block into Tier-0 DRAM Ring (or NVMe Ephemeral spill) (`0x0520`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkKvPutReq {
    pub key: ChunkKvKey,
    pub byte_len: u32,
    #[serde(with = "crate::codec::opt_bytes")]
    pub inline_data: Option<Vec<u8>>,
    pub rma_window: Option<RmaWindowDesc>,
    /// Multi-window `<= 2 MiB` RMA streaming offset for `Slot2M64M` payloads `> 2 MiB` (`R1 P0-9`).
    pub stream_offset: u32,
    /// Total payload size across multi-window RMA transfers (`None` for single-shot puts).
    pub total_byte_len: Option<u32>,
    /// When `total_byte_len.is_some()`, commits staged payload to `Tier0DramRing` on `Some(true)`.
    pub commit_final: Option<bool>,
    /// Monotonic per-put stream identifier isolating concurrent multi-window RMA puts for the
    /// same key originating from one `ZulufsClient` / `Mount Daemon` (`R2 P0-1`).
    pub stream_id: Option<u64>,
    /// Optional whole-payload `xxh3_64` digest attached on the final multi-window commit
    /// (`commit_final == Some(true)`) so torn/spliced reassembly is rejected before installation
    /// into `Tier0DramRing` (`ADR-0005` anti-`NaN` guard).
    pub expected_xxh3_64: Option<u64>,
    /// Optional per-entry TTL in milliseconds (bounded by the daemon-configured max TTL ceiling).
    pub ttl_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkKvPutResp {
    pub stored_in_dram: bool,
    pub byte_len: u32,
    pub xxh3_64_digest: u64,
    /// Effective TTL in milliseconds applied after daemon ceiling clamping (`None` = no expiry).
    pub effective_ttl_ms: Option<u64>,
}

/// Reads a `256-bit` KVCache block from Tier-0 DRAM Ring (DMA-pinned) or NVMe spill (`0x0521`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkKvGetReq {
    pub key: ChunkKvKey,
    pub rma_window: Option<RmaWindowDesc>,
    /// Optional byte offset for windowed `<= 2 MiB` RMA reads of `Slot2M64M` payloads (`R1 P0-9`).
    pub offset: u32,
    /// Optional byte cap for windowed `<= 2 MiB` RMA reads (`None` reads whole payload).
    pub max_len: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkKvGetResp {
    pub hit: bool,
    pub from_dram: bool,
    pub byte_len: u32,
    #[serde(with = "crate::codec::opt_bytes")]
    pub inline_data: Option<Vec<u8>>,
    /// Verified whole-block `xxh3_64` anti-`NaN` digest (`ADR-0005`), used by multi-window RMA
    /// readers to detect concurrent overwrites across `2 MiB` windows without returning torn data.
    pub xxh3_64_digest: Option<u64>,
}

/// Deletes a `256-bit` KVCache block from Tier-0 DRAM Ring and NVMe spill (`0x0522`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkKvDeleteReq {
    pub key: ChunkKvKey,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkKvDeleteResp {
    pub existed: bool,
}

/// One item in a [`ChunkKvBatchGetReq`] (`0x0523`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkKvBatchGetItemReq {
    pub key: ChunkKvKey,
    pub rma_window: Option<RmaWindowDesc>,
}

/// Batched KVCache lookup RPC (`0x0523`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkKvBatchGetReq {
    pub items: Vec<ChunkKvBatchGetItemReq>,
    /// Optional per-item byte cap for inline (`rma_window == None`) items so oversized values
    /// are never serialized over TCP Control or allowed to overflow USRBIO SHM slabs.
    pub max_item_len: Option<u32>,
}

/// One item in a [`ChunkKvBatchGetResp`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkKvBatchGetItemResp {
    pub hit: bool,
    pub from_dram: bool,
    pub byte_len: u32,
    #[serde(with = "crate::codec::opt_bytes")]
    pub inline_data: Option<Vec<u8>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkKvBatchGetResp {
    pub items: Vec<ChunkKvBatchGetItemResp>,
}

// ============================================================================
// M5 Multi-Raft Sharding, Directory Split, Outbox, Quota, Trash & Fsck RPCs
// ============================================================================

/// Registers a `NamespaceGroup` shard's Raft endpoints in `PlacementGroup` (`0x020E`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlacementRegisterShardReq {
    pub shard_id: HomeShardId,
    pub endpoints: Vec<String>,
}

/// Returns the cluster-wide `HomeShardId -> Vec<endpoint>` routing map (`0x020D`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PlacementGetShardMapResp {
    pub shard_routes: std::collections::BTreeMap<HomeShardId, Vec<String>>,
}

/// Fetches a directory's authoritative [`DirMeta`] (partition map, freeze state, quota root) (`0x0320`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetDirMetaReq {
    pub dir_ino: InodeId,
}

/// Legacy V1 wire-compatible response for `NsGetDirMeta` (`0x0320`) matching `origin/main` (`ADR-0014`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetDirMetaV1Resp {
    pub dir_meta: DirMetaV1,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetDirMetaResp {
    pub dir_meta: DirMeta,
    pub parent_gen: u64,
}

/// Explicitly pre-shards an empty directory across `shard_ids` (`K = 2^k`) (`0x0321`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreShardDirReq {
    pub dir_ino: InodeId,
    pub shard_ids: Vec<HomeShardId>,
}

/// Triggers a crash-safe Freeze-Ship-Switch narrow-range half-split of `dir_ino` onto `dest_shard` (`0x0322`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SplitDirSubrangeReq {
    pub dir_ino: InodeId,
    pub dest_shard: HomeShardId,
}

/// Legacy V1 wire-compatible response for `NsSplitDirSubrange` (`0x0322`) matching `origin/main` (`ADR-0014`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SplitDirSubrangeV1Resp {
    pub dir_meta: DirMetaV1,
    pub migrated_entries: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SplitDirSubrangeResp {
    pub dir_meta: DirMeta,
    pub migrated_entries: u64,
}

/// Step 1 of Freeze-Ship-Switch: freezes `[freeze_start..=freeze_end]` on source shard (`0x0323`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FreezeSubrangeReq {
    pub dir_ino: InodeId,
    pub freeze_start: u16,
    pub freeze_end: u16,
    pub dest_shard: HomeShardId,
    pub lease_ms: u64,
}

/// Step 2 of Freeze-Ship-Switch: idempotently installs shipped dentries onto `dest_shard` (`0x0324`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstallPartitionEntriesReq {
    pub dir_ino: InodeId,
    pub parent_ino: InodeId,
    pub partition: DirectoryPartitionRange,
    pub quota_root_ino: Option<InodeId>,
    pub entries: Vec<DirEntry>,
    /// When `true`, appends a streamed page of entries to an already-installed `partition.partition_epoch`
    /// without re-clearing entries written by earlier streamed pages (`ADR-0008`, `ADR-0013`).
    pub append_batch: bool,
    /// `true` on the final streamed page of `InstallPartitionEntries` so `dest_shard` atomically
    /// exposes the partition for reads, writes, and cascading auto-splits only once 100% of pages arrive.
    pub final_batch: bool,
}

/// Step 3 of Freeze-Ship-Switch: atomically shrinks source range, deletes migrated rows, and
/// enqueues `UpdateDirPartitionTable` outbox if `source_shard != dir_ino.home_shard()` (`0x0325`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommitPartitionSplitReq {
    pub dir_ino: InodeId,
    pub new_local_partition: DirectoryPartitionRange,
    pub shipped_partition: DirectoryPartitionRange,
    pub migrated_names: Vec<String>,
    /// When `true`, deletes all local dentries in `shipped_partition.start_hash..=shipped_partition.end_hash`
    /// directly inside `apply()` without shipping `32,768+` filenames in the Raft payload.
    pub delete_by_shipped_range: bool,
}

/// Durable cross-shard async outbox operation (`ADR-0013`, persisted under `b"U/"` in `g{gid}_state`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CrossShardOutboxOp {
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
        expected_old_parent: Option<InodeId>,
        src_parent: Option<InodeId>,
        observed_parent_gen: Option<u64>,
        lock_intent_id: Option<u64>,
        dir_lock_expires_at_ms: Option<u64>,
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
    /// Rolls back uncommitted/aborted `InstallPartitionEntries` state on `dest_shard` if a
    /// `SplitIntentRecord` expires on `source_shard` before `CommitPartitionSplit` commits.
    AbortPartitionSplit {
        dir_ino: InodeId,
        start_hash: u16,
        end_hash: u16,
        shipped_epoch: u64,
        restore_owner_shard: HomeShardId,
    },
    /// Conditionally rolls back an aborted cross-shard `link`'s `IncrementNlink(inc_op_id)` on
    /// `inode_id.home_shard()`: decrements `nlink` iff `b"V/{inc_op_id}" == [1u8]`, otherwise
    /// pre-tombstones `b"V/{inc_op_id}" = [2u8]` so a late `IncrementNlink` can never apply.
    RollbackIncrementNlink {
        inode_id: InodeId,
        inc_op_id: u64,
        quota_root_ino: Option<InodeId>,
    },
    /// Confirms that `CommitPartitionSplit` committed on the source shard so `dest_shard` may
    /// safely lift `installing_subrange` and serve reads/writes on `partition` (`ADR-0013`).
    ConfirmPartitionSplit {
        dir_ino: InodeId,
        partition: DirectoryPartitionRange,
    },
    /// Durably installs and immediately confirms an empty pre-sharded partition on `target_shard`
    /// (`apply_pre_shard_dir` already committed the final partition table on `dir_ino.home_shard()`),
    /// replicating `(dir_uid, dir_mode, dir_owner_version)` in the same atomic batch (`ADR-0013`).
    InstallPreShardedPartition {
        dir_ino: InodeId,
        parent_ino: InodeId,
        partition: DirectoryPartitionRange,
        quota_root_ino: Option<InodeId>,
        dir_uid: u32,
        dir_mode: u32,
        dir_owner_version: u64,
    },
}

/// Persisted cross-shard outbox item (`b"U/{op_id_be8}"`) delivered with at-least-once idempotency.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CrossShardOutboxItem {
    pub op_id: u64,
    pub target_shard: HomeShardId,
    pub op: CrossShardOutboxOp,
}

/// Monotonic sender-acknowledged sequence watermarks for pruning `Cross-Shard Outbox` dedup keys (`b"V/"`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxAckWatermark {
    pub sender_shard: HomeShardId,
    pub acked_outbox_seq: u64,
    pub acked_saga_seq: u64,
}

/// Executes an idempotent [`CrossShardOutboxItem`] on `target_shard` (deduped via `b"V/{op_id}"`) (`0x0326`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApplyOutboxOpReq {
    pub item: CrossShardOutboxItem,
    pub sender_acked_watermark: Option<OutboxAckWatermark>,
}

/// Short-lease empty-partition freeze for split-directory `rmdir` (`0x0327`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FreezeEmptyPartitionReq {
    pub dir_ino: InodeId,
    pub lease_ms: u64,
    pub expected_partitions: Vec<DirectoryPartitionRange>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FreezeEmptyPartitionResp {
    pub frozen_until_ms: u64,
}

/// Releases an empty-partition freeze on rollback (`0x0328`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnfreezePartitionReq {
    pub dir_ino: InodeId,
    /// Optional fencing token (`FreezeEmptyPartitionResp::frozen_until_ms`): when `Some(exp)`,
    /// clears `deleting` only if `dm.freeze_lease_expires_ms == exp`.
    pub expected_frozen_until_ms: Option<u64>,
}

/// Directory quota record stored under `b"K/{quota_root_ino}"` on `quota_root_ino.home_shard()`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirQuota {
    pub quota_root_ino: InodeId,
    pub max_bytes: u64,
    pub max_inodes: u64,
    pub used_bytes: u64,
    pub used_inodes: u64,
}

/// Sets or updates a directory quota (`0x0329`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetDirQuotaReq {
    pub dir_ino: InodeId,
    pub max_bytes: u64,
    pub max_inodes: u64,
}

/// Queries a directory quota (`0x032A`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetDirQuotaReq {
    pub dir_ino: InodeId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetDirQuotaResp {
    pub quota: Option<DirQuota>,
}

/// Delayed trash entry stored under `b"H/{op_id_be8}"` (and indexed by expiration under
/// `b"HE/{expires_at_ms_be8}{op_id_be8}"`) when `--trash-hours > 0`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrashRecord {
    pub op_id: u64,
    pub inode_id: InodeId,
    pub file_type: FileType,
    pub original_parent: InodeId,
    pub original_name: String,
    pub trash_name: String,
    pub expires_at_ms: u64,
    pub quota_root_ino: Option<InodeId>,
    pub quota_bytes: u64,
}

/// Legacy V1 wire representation of [`TrashRecord`] matching `origin/main` (`NsListTrash` `0x032B`
/// and `NsRestoreTrash` `0x032C`) so rolling upgrades never hit positional postcard EOF/trailing-bytes errors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrashRecordV1 {
    pub op_id: u64,
    pub inode_id: InodeId,
    pub file_type: FileType,
    pub original_parent: InodeId,
    pub original_name: String,
    pub trash_name: String,
    pub expires_at_ms: u64,
}

impl From<TrashRecord> for TrashRecordV1 {
    fn from(r: TrashRecord) -> Self {
        Self {
            op_id: r.op_id,
            inode_id: r.inode_id,
            file_type: r.file_type,
            original_parent: r.original_parent,
            original_name: r.original_name,
            trash_name: r.trash_name,
            expires_at_ms: r.expires_at_ms,
        }
    }
}

impl From<TrashRecordV1> for TrashRecord {
    fn from(r: TrashRecordV1) -> Self {
        Self {
            op_id: r.op_id,
            inode_id: r.inode_id,
            file_type: r.file_type,
            original_parent: r.original_parent,
            original_name: r.original_name,
            trash_name: r.trash_name,
            expires_at_ms: r.expires_at_ms,
            quota_root_ino: None,
            quota_bytes: 0,
        }
    }
}

/// Legacy V1 wire response for `NsListTrash` (`0x032B`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListTrashV1Resp {
    pub items: Vec<TrashRecordV1>,
}

impl From<ListTrashResp> for ListTrashV1Resp {
    fn from(r: ListTrashResp) -> Self {
        Self {
            items: r.items.into_iter().map(TrashRecordV1::from).collect(),
        }
    }
}

impl From<ListTrashV1Resp> for ListTrashResp {
    fn from(r: ListTrashV1Resp) -> Self {
        Self {
            items: r.items.into_iter().map(TrashRecord::from).collect(),
        }
    }
}

/// Lists active delayed-trash entries on a shard (`0x032B` V1 / `0x0349` V2).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListTrashReq {}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListTrashResp {
    pub items: Vec<TrashRecord>,
}

/// Restores a trashed entry back to its original parent/name (`0x032C` V1 / `0x034A` V2).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RestoreTrashReq {
    pub op_id: u64,
}

/// Immediately purges a trashed entry (or all expired entries when `op_id == None`) (`0x032D`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PurgeTrashReq {
    pub op_id: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PurgeTrashResp {
    pub purged: u64,
}

/// Lists live + graveyard inodes on a shard for online `zulufs fsck` (`0x032E`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListInodesReq {}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListInodesResp {
    pub live_inodes: Vec<InodeId>,
    pub graveyard_inodes: Vec<InodeId>,
}

/// Verified `FreezeEmptyPartition` lease metadata passed into `CrossShardRenameAction::InstallDst`
/// when overwriting an existing empty directory across shards/partitions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OverwrittenDirFreeze {
    pub ov_ino: InodeId,
    pub partition_shards: Vec<HomeShardId>,
    pub expected_partitions: Vec<DirectoryPartitionRange>,
    pub freeze_expires_at_ms: u64,
}

/// Cross-shard rename helper RPC (`0x032F`): installs/removes a single dentry idempotently by `intent_id`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CrossShardRenameAction {
    InstallDst {
        intent_id: u64,
        dst_parent: InodeId,
        dst_name: String,
        entry: DirEntry,
        overwritten_dir_freeze: Option<OverwrittenDirFreeze>,
        dir_lock_expires_at_ms: Option<u64>,
    },
    RemoveSrc {
        intent_id: u64,
        src_parent: InodeId,
        src_name: String,
        expected_inode: InodeId,
        dir_lock_expires_at_ms: Option<u64>,
    },
    InsertLink {
        dst_parent: InodeId,
        dst_name: String,
        entry: DirEntry,
        intent_id: u64,
    },
    /// Appended at end to preserve positional compact codec compatibility for existing variants.
    InstallDstChecked {
        intent_id: u64,
        dst_parent: InodeId,
        dst_name: String,
        entry: DirEntry,
        caller_uid: u32,
        expected_dst: ExpectedDentry,
        overwritten_dir_freeze: Option<OverwrittenDirFreeze>,
        dir_lock_expires_at_ms: Option<u64>,
    },
    RemoveSrcChecked {
        intent_id: u64,
        src_parent: InodeId,
        src_name: String,
        expected_inode: InodeId,
        caller_uid: u32,
        dir_lock_expires_at_ms: Option<u64>,
    },
    AuthorizeSrcChecked {
        intent_id: u64,
        src_parent: InodeId,
        src_name: String,
        expected_inode: InodeId,
        caller_uid: u32,
    },
    /// Idempotently restores a trashed dentry onto the partition shard currently owning `name`
    /// after `parent` split post-unlink (`ADR-0008`, `ADR-0016`).
    RestoreTrashDentry {
        trash_shard: HomeShardId,
        op_id: u64,
        intent_id: u64,
        parent: InodeId,
        name: String,
        entry: DirEntry,
    },
    /// Fences an expired/aborted cross-shard `InsertLink(intent_id)`: returns `overwritten: Some(_)`
    /// if `b"NL/{intent_id}" == [1u8]` (already committed), otherwise writes `b"NL/{intent_id}" = [2u8]`.
    AbortLink {
        intent_id: u64,
        dst_parent: InodeId,
        dst_name: String,
        expected_inode: InodeId,
    },
    /// Fences an expired/aborted cross-shard `InstallDst(intent_id)`: returns `overwritten: Some(_)`
    /// if `b"NI/{intent_id}" == [1u8]` (already committed — even if `dst_name` was subsequently
    /// unlinked, overwritten, or migrated), otherwise writes `b"NI/{intent_id}" = [2u8]`.
    AbortRenameInstall {
        intent_id: u64,
        dst_parent: InodeId,
        dst_name: String,
        expected_inode: InodeId,
    },
    /// Fences an expired/aborted cross-shard `RestoreTrashDentry`: returns `overwritten: Some(_)`
    /// if `b"HR/{trash_shard}{eff_id}" == [1u8]` (already committed — even if `name` was
    /// subsequently renamed, unlinked, or migrated), otherwise writes `b"HR/{trash_shard}{eff_id}" = [2u8]`.
    AbortTrashRestore {
        trash_shard: HomeShardId,
        op_id: u64,
        intent_id: u64,
        parent: InodeId,
        name: String,
        expected_inode: InodeId,
        expected_file_type: FileType,
    },
    /// Best-effort cleanup of a `RenameSrcAuthRecord` (`b"NA/{intent_id}"`) on the source
    /// partition shard when a checked cross-shard rename aborts or no-ops before `RemoveSrc`.
    ClearSrcAuth { intent_id: u64 },
    /// Fences an aborted cross-shard `RemoveSrc(intent_id)`: returns `overwritten: Some(_)` if
    /// `b"NR/{intent_id}" == [1u8]` (already committed), otherwise writes `b"NR/{intent_id}" = [2u8]`
    /// and clears `b"NA/{intent_id}"` so a stalled coordinator can never delete the source later.
    AbortRenameSrc {
        intent_id: u64,
        src_parent: InodeId,
        src_name: String,
        expected_inode: InodeId,
    },
    /// Lock-fenced directory re-attachment during post-`RemoveSrc` cycle compensation.
    ReattachDirLink {
        intent_id: u64,
        lock_intent_id: u64,
        dst_parent: InodeId,
        dst_name: String,
        entry: DirEntry,
        dir_lock_expires_at_ms: u64,
    },
    /// Lock-fenced destination removal during post-`RemoveSrc` cycle compensation.
    RevertDirDst {
        intent_id: u64,
        lock_intent_id: u64,
        src_parent: InodeId,
        src_name: String,
        expected_inode: InodeId,
        dir_lock_expires_at_ms: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CrossShardRenameCommitReq {
    pub action: CrossShardRenameAction,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CrossShardRenameCommitResp {
    pub overwritten: Option<DirEntry>,
}

/// Read-only probe for `b"NR/{intent_id}"` on a candidate source partition shard (`0x0340`).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct ProbeRenameSrcStateReq {
    pub intent_id: u64,
}

/// Durable state of `b"NR/{intent_id}"` on a candidate source partition shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RenameSrcDedupState {
    Absent,
    Removed,
    Aborted,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct ProbeRenameSrcStateResp {
    pub state: RenameSrcDedupState,
}

/// Scans durable chunks stored on a `StorageTarget` for online `zulufs fsck` (`0x0524`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StorageListChunksReq {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageChunkRecord {
    pub chain_id: ChainId,
    pub chunk_id: ChunkId,
    pub logical_byte_len: u32,
    pub truncate_seq: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StorageListChunksResp {
    pub target_id: TargetId,
    pub chunks: Vec<StorageChunkRecord>,
}

/// Queries shard dentry load for automatic `Directory Partition` split placement (`0x0337`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct GetShardLoadReq {
    pub dir_ino: Option<InodeId>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetShardLoadResp {
    pub shard_id: HomeShardId,
    pub total_dentries: u64,
    pub dir_local_dentries: u64,
    pub dir_partition_count: u32,
}

/// Prunes acknowledged `Cross-Shard Outbox` dedup keys (`b"V/"`) up to `watermark` (`0x0338`).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct PruneOutboxDedupReq {
    pub watermark: OutboxAckWatermark,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PruneOutboxDedupResp {
    pub pruned_count: u64,
}

/// Requests an adaptive `Quota Grant` batch from `quota_root_ino.home_shard()` (`0x0339`, `ADR-0016`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AcquireQuotaGrantReq {
    pub grant_id: u64,
    pub requester_shard: HomeShardId,
    pub quota_root_ino: InodeId,
    pub min_bytes: u64,
    pub min_inodes: u64,
    pub preferred_bytes: u64,
    pub confirmed_grant_ids: Vec<u64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcquireQuotaGrantResp {
    pub grant_id: u64,
    pub quota_root_ino: InodeId,
    pub quota_epoch: u64,
    pub has_quota: bool,
    pub max_bytes_unlimited: bool,
    pub max_inodes_unlimited: bool,
    pub granted_bytes: u64,
    pub granted_inodes: u64,
}

/// Unconfirmed grant descriptor reconciled during [`RecallQuotaGrantReq`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnconfirmedGrantSpec {
    pub grant_id: u64,
    pub granted_bytes: u64,
    pub granted_inodes: u64,
}

/// Unacknowledged recalled `Quota Grant` delta retained on a remote shard until confirmed by
/// `quota_root_ino.home_shard()` (`ADR-0016`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingRecalledDelta {
    pub recall_id: u64,
    pub recalled_bytes: u64,
    pub recalled_inodes: u64,
    pub net_unlimited_bytes: i64,
    pub net_unlimited_inodes: i64,
    pub refunded_grant_ids: Vec<u64>,
    pub recall_seq: u64,
}

/// Recalls idle `Quota Grant` allowance from a remote `Namespace Group` when root headroom `< 10%`
/// or exhausted (`0x033A`, `ADR-0016`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecallQuotaGrantReq {
    pub recall_id: u64,
    pub quota_root_ino: InodeId,
    pub expected_quota_epoch: u64,
    pub keep_max_bytes: u64,
    pub keep_max_inodes: u64,
    pub has_quota: bool,
    pub max_bytes_unlimited: bool,
    pub max_inodes_unlimited: bool,
    pub unconfirmed_grants: Vec<UnconfirmedGrantSpec>,
    pub acked_recall_ids: Vec<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecallQuotaGrantResp {
    pub recalled_bytes: u64,
    pub recalled_inodes: u64,
    pub net_unlimited_bytes: i64,
    pub net_unlimited_inodes: i64,
    pub pending_recalls: Vec<PendingRecalledDelta>,
    pub flushed_outbox_items: u64,
    pub response_seq: u64,
}

/// Queries a remote shard's local `Quota Grant` status for exact multi-shard `get_dir_quota` (`0x033B`).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct GetQuotaGrantStatusReq {
    pub quota_root_ino: InodeId,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetQuotaGrantStatusResp {
    pub initialized: bool,
    pub quota_epoch: u64,
    pub avail_bytes: u64,
    pub avail_inodes: u64,
    pub net_used_bytes: i64,
    pub net_used_inodes: i64,
    pub pending_recalls: Vec<PendingRecalledDelta>,
}

/// Maximum `Trash Entry` summaries returned per `NsListQuotaTrash` page (`<= 2,048`,
/// `< 100 KiB` compact wire payload — well below `4 MiB` `MAX_CONTROL_FRAME_BYTES`).
pub const MAX_QUOTA_TRASH_PAGE_LIMIT: usize = 2048;

/// Summary of a `Trash Entry` belonging to a specific `quota_root_ino` for FIFO quota-pressure eviction (`0x033C`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaTrashSummary {
    pub trash_shard: HomeShardId,
    pub op_id: u64,
    pub inode_id: InodeId,
    pub file_type: FileType,
    pub expires_at_ms: u64,
    pub quota_bytes: u64,
    /// Pre-verified `attr.nlink.max(1)` populated when `inode_id.home_shard() == trash_shard`
    /// (after confirming `attr.quota_root_ino == Some(req.quota_root_ino)`), eliminating redundant
    /// `NsGetattr` RPCs during FIFO quota-pressure eviction.
    pub verified_nlink: Option<u32>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct ListQuotaTrashReq {
    pub quota_root_ino: InodeId,
    pub limit: usize,
    /// Optional exclusive `(expires_at_ms, op_id)` cursor for bounded incremental pagination
    /// over `TrashIndexState::by_quota_root`.
    pub after: Option<(u64, u64)>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListQuotaTrashResp {
    pub items: Vec<QuotaTrashSummary>,
}

/// Internal `ClusterNode` RPC request (`0x0342`) querying an inode's authoritative quota
/// root, link count, committed size, and `b"KB/{ino}"` chunk reservation bytes for Trash
/// eviction planning (`ADR-0015`, `ADR-0016`).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct GetInodeQuotaUsageReq {
    pub inode_id: InodeId,
}

/// Response to [`GetInodeQuotaUsageReq`] (`0x0342`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetInodeQuotaUsageResp {
    pub file_type: FileType,
    pub quota_root_ino: Option<InodeId>,
    pub nlink: u32,
    pub size: u64,
    pub quota_reserved_bytes: u64,
}

impl GetInodeQuotaUsageResp {
    #[inline]
    pub fn total_quota_bytes(&self) -> u64 {
        if self.file_type == FileType::Regular {
            self.size.saturating_add(self.quota_reserved_bytes)
        } else {
            0
        }
    }
}

/// Short-lease cross-shard directory rename/cycle-check intent lock operation (`0x033E`, `ADR-0013`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DirRenameLockAction {
    Acquire { lease_ms: u64 },
    Release,
    Renew { lease_ms: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirRenameLockReq {
    pub dir_ino: InodeId,
    pub intent_id: u64,
    pub action: DirRenameLockAction,
}

/// Natively idempotent confirmation lifting `installing_subrange` once `partition` is durably
/// committed on its source shard (`0x033F`, `ADR-0013`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfirmPartitionSplitReq {
    pub dir_ino: InodeId,
    pub partition: DirectoryPartitionRange,
}

/// Live `4a` catch-up byte progress reported by a learner `Storage Target` (`0x0220`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatchUpProgressReport {
    pub chain_id: ChainId,
    pub progress_pct: u8,
    pub remaining_bytes: u64,
}

/// Estimated `4a` catch-up byte delta reported by a returning evicted original `Storage Target`
/// so `PlacementGroup` can evaluate actual `4-Gate` byte savings (`0x0220`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatchUpDeltaReport {
    pub chain_id: ChainId,
    pub delta_bytes: u64,
}

/// Autonomous healing or retired-slot reclamation task assigned to a `Storage Target` (`0x0220`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HealingTask {
    /// Run off-path `4a. ProbationCatchUp` for `chain_id` and transition to `4b` on completion.
    RunCatchUp4a {
        chain_id: ChainId,
        replace_member: TargetId,
    },
    /// Run on-path `4b. TailSyncing` final drain (`e4b_cut_seq`) and promote replacing `replace_member`.
    RunPromote4b {
        chain_id: ChainId,
        replace_member: TargetId,
        expected_chain_epoch: ChainEpoch,
    },
    /// Safely reclaim local slots of `chain_id` after full `RF` replication on distinct peers.
    PurgeRetiredChain {
        chain_id: ChainId,
        min_safe_table_epoch: u64,
    },
    /// Read-only `Tail` digest diff estimating `delta_bytes` on a soaking evicted original target.
    EstimateCatchUpDelta { chain_id: ChainId },
}

/// Learner-reported capacity exhaustion during `4a` / `4b` rebuild on `chain_id` (`0x0220`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapacityFailedHealReport {
    pub chain_id: ChainId,
    /// Known remaining bytes required on `chain_id` (`0` if unknown).
    pub required_bytes: u64,
}

/// Polls `PlacementGroup` for healing tasks while reporting `4a` progress, delta estimates,
/// completed purges, and capacity-failed rebuild assignments (`0x0220`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PollHealingTasksReq {
    pub target_id: TargetId,
    pub boot_instance_id: u64,
    pub progress_reports: Vec<CatchUpProgressReport>,
    pub purged_chains: Vec<ChainId>,
    pub delta_reports: Vec<CatchUpDeltaReport>,
    pub capacity_failed_chains: Vec<CapacityFailedHealReport>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PollHealingTasksResp {
    pub chain_table: ChainTable,
    pub active_alloc_view_id: u32,
    pub tasks: Vec<HealingTask>,
}

/// Planned drain lifecycle state of a `Storage Target` (`0x0221..=0x0224`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum TargetDrainPhase {
    #[default]
    NotDraining,
    Draining,
    Completed,
}

/// Starts a preflight-validated non-destructive `Target Drain` (or `--force` immediate eviction) (`0x0221`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartTargetDrainReq {
    pub target_id: TargetId,
    pub force: bool,
}

/// Cancels an in-progress `Target Drain` (`undrain`) and restores `AllocView` weights (`0x0222`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelTargetDrainReq {
    pub target_id: TargetId,
}

/// Queries the live `Target Drain` status of `target_id` (`0x0223`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetDrainStatusReq {
    pub target_id: TargetId,
}

/// Per-chain migration progress for a draining `Storage Target`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainDrainProgress {
    pub chain_id: ChainId,
    pub replacement_target: Option<TargetId>,
    pub progress_pct: u8,
    pub remaining_bytes: u64,
}

/// Live drain status returned by `PlacementStartTargetDrain` / `PlacementCancelTargetDrain` / `PlacementGetDrainStatus`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetDrainStatusResp {
    pub target_id: TargetId,
    pub phase: TargetDrainPhase,
    pub total_initial_chains: u32,
    pub remaining_chains: Vec<ChainDrainProgress>,
    pub active_alloc_view_id: u32,
    pub table_epoch: u64,
}

/// Queries cluster-wide topology, target 5-state health, chain healing, and `AllocView` distribution (`0x0224`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetClusterStatusReq {}

/// Per-target operational summary inside [`GetClusterStatusResp`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetStatusSummary {
    pub info: crate::topology::TargetInfo,
    pub drain_phase: TargetDrainPhase,
    pub flap_penalty: u64,
    pub flap_suppressed: bool,
    pub p99_local_us: u64,
    pub queue_depth: u32,
    pub leading_chains: u32,
    pub member_chains: u32,
}

/// Per-chain operational summary inside [`GetClusterStatusResp`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainStatusSummary {
    pub entry: crate::topology::ChainEntry,
    pub catchup_learner: Option<TargetId>,
    pub replace_member: Option<TargetId>,
    pub catchup_progress_pct: u8,
    pub alloc_view_slots: u32,
}

/// Cluster-wide status snapshot returned by `PlacementGetClusterStatus` (`0x0224`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetClusterStatusResp {
    pub table_epoch: u64,
    pub active_alloc_view_id: u32,
    pub replication_factor: u32,
    pub chains_per_target: u32,
    pub targets: Vec<TargetStatusSummary>,
    pub chains: Vec<ChainStatusSummary>,
    pub registered_shards: Vec<HomeShardId>,
}

/// Triggers an on-demand `BackgroundScrubber` pass on a `Storage Target` (`0x0530`), bound to the
/// destination `(target_id, boot_instance_id, endpoint)` and a single-use 128-bit `nonce` covered
/// by the `HMAC-SHA256` envelope MAC.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageTriggerScrubReq {
    pub target_id: TargetId,
    pub boot_instance_id: u64,
    pub endpoint: String,
    pub nonce: [u8; 16],
    pub throttle_per_chunk_ms: u64,
}

/// Structured telemetry returned by `StorageTriggerScrub` (`0x0530`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageTriggerScrubResp {
    pub target_id: TargetId,
    pub bitmap_consistent: bool,
    pub bitmap_chunks_checked: u64,
    pub bitmap_segments_checked: u64,
    pub bitmap_mismatches: Vec<String>,
    pub chunks_scrubbed: u64,
    pub corrupt_chunks_detected: u64,
    pub chunks_repaired: u64,
    pub repair_errors: Vec<String>,
}

/// Operator-managed target identity enrollment binding `(target_id -> host_id, rack_id, endpoint)` (`0x0225`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnrollTargetReq {
    pub target_id: TargetId,
    pub host_id: HostId,
    pub rack_id: RackId,
    pub endpoint: String,
}

/// Response to [`EnrollTargetReq`] (`0x0225`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnrollTargetResp {
    pub enrolled_count: u32,
    pub table_epoch: u64,
}

/// Per-chain read-retirement fence sent to a retiring replica before opening the promoted `ChainEpoch` (`0x0531`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageFenceChainReadReq {
    pub chain_id: ChainId,
    pub target_id: TargetId,
    pub expected_boot_instance_id: u64,
    pub fence_up_to_epoch: ChainEpoch,
    pub revoke_target_lease: bool,
}

/// Boot-instance-bound retirement acknowledgement returned by `StorageFenceChainRead` (`0x0531`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageFenceChainReadResp {
    pub target_id: TargetId,
    pub boot_instance_id: u64,
    pub fenced_up_to_epoch: ChainEpoch,
}

/// Queries linearizable `PlacementGroup` Leader confirmation that `(chain_id, target_id, boot_instance_id)`
/// currently has a quorum-committed pending retirement fence (`0x0226`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifyRetirementFenceReq {
    pub chain_id: ChainId,
    pub target_id: TargetId,
    pub boot_instance_id: u64,
}

/// Authoritative pending-retirement verification response returned by `PlacementVerifyRetirementFence` (`0x0226`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifyRetirementFenceResp {
    pub authorized: bool,
    pub fenced_up_to_epoch: ChainEpoch,
    pub revoke_target_lease: bool,
}

/// Target-authenticated request to retrieve the masked write-capability verification key (`0x0227`).
/// `target_id` MUST remain the first field so `decode_compact_prefix::<TargetId>` works.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetWriteCapKeyReq {
    pub target_id: TargetId,
    pub boot_instance_id: u64,
    pub mask_nonce: [u8; 16],
}

/// XOR-masked write-capability verification key returned by `PlacementGetWriteCapKey` (`0x0227`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetWriteCapKeyResp {
    pub masked_write_cap_key: [u8; 32],
}

/// Target-authenticated request to retrieve the masked storage-peer authentication key and
/// current per-shard write-capability revocation epochs (`0x0228`).
/// `target_id` MUST remain the first field so `decode_compact_prefix::<TargetId>` works.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetPeerAuthKeyReq {
    pub target_id: TargetId,
    pub boot_instance_id: u64,
    pub mask_nonce: [u8; 16],
}

/// XOR-masked Meta verifying key, shard revocation epoch snapshot, and per-target Ed25519
/// verifying keys (`0x0228`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetPeerAuthKeyResp {
    pub masked_storage_peer_key: [u8; 32],
    pub shard_cap_epochs: Vec<(HomeShardId, u64)>,
    #[serde(default)]
    pub peer_verifying_keys: Vec<(TargetId, [u8; 32])>,
    /// Unexpired per-inode `(inode_id, min_cap_gen, retention_until_ms)` revocation floors so
    /// fresh/replacement storage targets rehydrate lifecycle revocations on bootstrap.
    #[serde(default)]
    pub inode_min_cap_gens: Vec<(InodeId, u64, u64)>,
}

/// Meta-to-storage `StoragePeer`-authenticated write-capability revocation push (`0x0532`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageRevokeWriteCapReq {
    pub shard_id: HomeShardId,
    pub inode_min_cap_gen: Option<(InodeId, u64)>,
    pub min_shard_cap_epoch: Option<u64>,
    pub retention_until_ms: u64,
}

/// Acknowledgement returned by `StorageRevokeWriteCap` (`0x0532`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageRevokeWriteCapResp {
    pub applied: bool,
}
