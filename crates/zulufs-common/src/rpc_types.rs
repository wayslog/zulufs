//! Shared wire RPC op-codes, lossless error envelopes, and request/response contracts across
//! `zulufs-transport`, `zulufs-storage`, `zulufs-meta`, and `zulufs-client`.

use serde::{Deserialize, Serialize};

use crate::error::ZulufsError;
use crate::ids::{
    ChainEpoch, ChainId, ChunkId, ChunkVersion, HostId, InodeId, RackId, SliceId, TargetId,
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

    // --- RDMA QP Handshake (`0x06xx`) ---
    RdmaExchangeQp = 0x0601,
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
            0x0601 => Some(Self::RdmaExchangeQp),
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
        }
    }
}

/// Shared directory metadata record stored in `g{gid}_state` under `b"D/"` (`P1-4`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirMeta {
    pub parent_ino: InodeId,
    pub local_dentry_count: u64,
    pub partitions: Vec<DirectoryPartitionRange>,
}

impl DirMeta {
    /// Returns the highest active directory partition epoch (defaults to `1`).
    pub fn max_partition_epoch(&self) -> u64 {
        self.partitions
            .iter()
            .map(|p| p.partition_epoch)
            .max()
            .unwrap_or(1)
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
    #[serde(default)]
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
    #[serde(default)]
    pub worker_progress_tickets: Vec<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TargetHeartbeatResp {
    pub heartbeat_seq: u64,
    pub chain_table: ChainTable,
    pub active_alloc_view_id: u32,
    /// Whether `PlacementGroup` renewed this target's coordinator lease (`false` on worker stall).
    #[serde(default = "default_true_lease_renewed")]
    pub lease_renewed: bool,
    /// Coordinator lease grace window (`ms`) so the storage target enforces
    /// `local_read_duration_ms < coordinator_grace_ms` (`ADR-0012`).
    #[serde(default)]
    pub coordinator_grace_ms: u64,
}

const fn default_true_lease_renewed() -> bool {
    true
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
    #[serde(default)]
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
    #[serde(default)]
    pub worker_progress_tickets: Vec<u64>,
    #[serde(default)]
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
    #[serde(default)]
    pub writer_count: u32,
    /// Directory partition epoch when the opened inode is a directory (`0` for regular files).
    #[serde(default)]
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
    #[serde(default)]
    pub writer_count: u32,
    /// Directory partition epoch when `attr.file_type == Directory` (`0` for regular/symlink).
    #[serde(default)]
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
    #[serde(default)]
    pub truncate_seq: u32,
    #[serde(default)]
    pub size: u64,
    #[serde(default)]
    pub pending_zero_offset: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordChunkStripeOverrideReq {
    pub chunk_id: ChunkId,
    pub old_chain_id: Option<ChainId>,
    pub new_chain_id: ChainId,
    /// Optional writer-observed `inode.truncate_seq` to prevent pre-truncate chunk resurrection (`P1-7`).
    #[serde(default)]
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
    #[serde(default)]
    pub stream_id: u64,
    /// Explicit starting chunk offset for `StorageStreamSubblock` streams so reordered or retried
    /// tail subblocks can NEVER implicitly initialize a partial stream from a later offset.
    #[serde(default)]
    pub stream_base_offset: Option<u32>,
    pub checksums: WireWriteChecksums,
    /// Inline bytes for small control writes (`<= 64 KiB`), or `None` when using server-initiated RMA.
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
    pub inline_data: Option<Vec<u8>>,
    /// End-to-end per-`4 KiB` / edge `CRC32C` checksums for post-DMA client verification (`ADR-0002`/`ADR-0003`).
    #[serde(default)]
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RdmaQpConnectInfo {
    pub qpn: u32,
    pub psn: u32,
    pub lid: u16,
    pub gid: [u8; 16],
    pub port_num: u8,
}

/// Helper for `Create` / `Mkdir` / `Symlink` / `Lookup` returning `InodeAttr`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InodeAttrResp {
    pub attr: InodeAttr,
    pub file_type: FileType,
    /// Parent directory's authoritative partition epoch at lookup/create time.
    #[serde(default)]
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

fn default_true() -> bool {
    true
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
    #[serde(default = "default_true")]
    pub commit_immediately: bool,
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
    #[serde(default)]
    pub rollback_uncommitted_above: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CraqCommitCleanResp {
    pub applied: bool,
    /// Authoritative `Tail` `committed_version` returned on whole-chain rollback (`B-P0-1`) so
    /// `Mid` and `Head` commit shadows `<= committed_version` and only roll back strictly above it!
    #[serde(default)]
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
    #[serde(default)]
    pub is_tombstone: bool,
    #[serde(default)]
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
    #[serde(default)]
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
