//! Error types for `zulufs`.

use crate::ids::{ChainEpoch, ChainId, ChunkId, SliceId, TargetId};

/// Convenience result alias across all `zulufs` crates.
pub type Result<T> = std::result::Result<T, ZulufsError>;

/// Unified error type covering protocol fencing, KV, I/O, checksums, and storage engine states.
#[derive(Debug, thiserror::Error)]
pub enum ZulufsError {
    /// Request carried a `ChainEpoch` older than (or mismatched with) the replica's active epoch.
    #[error("stale chain epoch: expected {expected:?}, got {actual:?}")]
    StaleChainEpoch {
        expected: ChainEpoch,
        actual: ChainEpoch,
    },

    /// Storage target's non-overlapping local `TargetLease` has expired; cannot serve Read-Any.
    #[error("target lease expired for target {target_id:?}")]
    TargetLeaseExpired { target_id: TargetId },

    /// Directory partition epoch changed (e.g. after a narrow-range half-split).
    #[error("stale directory partition epoch: expected {expected}, got {actual}")]
    StaleDirPartitionEpoch { expected: u64, actual: u64 },

    /// Chunk was redirected to another chain; caller must refresh metadata/override mapping.
    #[error("chunk {chunk_id:?} redirected (new chain: {new_chain_id:?}); refresh metadata")]
    ChunkRedirectedRefreshMeta {
        chunk_id: ChunkId,
        new_chain_id: Option<ChainId>,
    },

    /// Castagnoli `CRC32C` verification failed on a header, 4 KiB block, or unaligned edge fragment.
    #[error(
        "CRC32C checksum mismatch at block {block_index}: expected 0x{expected:08x}, actual 0x{actual:08x}"
    )]
    ChecksumMismatch {
        expected: u32,
        actual: u32,
        block_index: u32,
    },

    /// Whole-block `xxh3_64` verification failed on an ephemeral `Chunk KV` / scratch read-back.
    #[error(
        "ephemeral block xxh3_64 digest mismatch: expected 0x{expected:016x}, actual 0x{actual:016x}"
    )]
    EphemeralDigestMismatch { expected: u64, actual: u64 },

    /// Virtual slice reached its soft new-chunk watermark (preserving CoW turnover & XFS headroom).
    #[error(
        "soft ENOSPC watermark hit on slice {slice_id:?}: available {available_bytes} B < required {required_bytes} B"
    )]
    NoSpaceSoftWatermark {
        slice_id: SliceId,
        available_bytes: u64,
        required_bytes: u64,
    },

    /// Hard out-of-space condition (even internal CoW / reserve slots are exhausted).
    #[error("hard ENOSPC: {reason}")]
    NoSpaceHard { reason: String },

    /// Directory quota exceeded (`EDQUOT`).
    #[error("quota exceeded: {0}")]
    QuotaExceeded(String),

    /// Requested `ColumnFamily` was not found or has already been dropped.
    #[error("column family not found: {0}")]
    ColumnFamilyNotFound(String),

    /// Requested chunk does not exist on the target.
    #[error("chunk not found: {0:?}")]
    ChunkNotFound(ChunkId),

    /// Per-slice chunk mutation epoch changed across an async offload boundary.
    #[error("chunk mutation epoch conflict for {chunk_id:?}: expected {expected}, actual {actual}")]
    ChunkEpochConflict {
        chunk_id: ChunkId,
        expected: u64,
        actual: u64,
    },

    /// Slot or DRAM ring entry still has active hardware DMA read pins and cannot be recycled.
    #[error("cannot recycle chunk {chunk_id:?}: {active_pins} active DMA read pin(s)")]
    DmaPinActive { chunk_id: ChunkId, active_pins: u32 },

    /// Virtual-channel buffer pool quota is exhausted.
    #[error("aligned buffer pool exhausted for channel '{channel}'")]
    BufferPoolExhausted { channel: &'static str },

    /// Caller supplied an invalid argument or violated a domain invariant.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// Operation is explicitly unsupported by `zulufs` design invariants (`ADR-0006`).
    #[error("unsupported operation: {0}")]
    UnsupportedOperation(String),

    /// Raft group node is not currently the Leader; caller should retry against the hinted leader.
    #[error("not leader for raft group {group_id} (leader_id={leader_id:?}, addr={leader_addr:?})")]
    NotLeader {
        group_id: u32,
        leader_id: Option<u64>,
        leader_addr: Option<String>,
    },

    /// Requested POSIX path / directory entry / inode does not exist (`ENOENT`).
    #[error("entry not found: {0}")]
    EntryNotFound(String),

    /// Target entry already exists (`EEXIST`).
    #[error("entry already exists: {0}")]
    AlreadyExists(String),

    /// Path component or target is not a directory (`ENOTDIR`).
    #[error("not a directory: {0}")]
    NotADirectory(String),

    /// Target is a directory where a non-directory was required (`EISDIR`).
    #[error("is a directory: {0}")]
    IsADirectory(String),

    /// Directory cannot be removed or overwritten while non-empty (`ENOTEMPTY`).
    #[error("directory not empty: {0}")]
    DirectoryNotEmpty(String),

    /// Whole-file advisory `flock` conflict (`EWOULDBLOCK` / `EAGAIN`).
    #[error("advisory lock conflict: {0}")]
    LockConflict(String),

    /// Write carried a `truncate_seq` older than the chunk's committed `truncate_seq`.
    #[error("stale write truncate_seq: expected >= {expected_min}, got {actual}")]
    StaleTruncateSeq { expected_min: u32, actual: u32 },

    /// Client session lease has expired (`2.5 s` local self-lock / `3.5 s` coordinator grace).
    #[error("client session lease expired for session {session_id}")]
    ClientLeaseExpired { session_id: u64 },

    /// Caller lacks permission or attempted a mount-root / tenant sandbox escape (`EACCES`).
    #[error("permission denied: {0}")]
    PermissionDenied(String),

    /// Too many levels of symbolic links during path resolution (`ELOOP`).
    #[error("too many levels of symbolic links: {0}")]
    SymlinkLoop(String),

    /// Resource or handle is currently busy (`EBUSY`).
    #[error("resource busy: {0}")]
    Busy(String),

    /// File handle or session state is stale (`ESTALE`).
    #[error("stale file handle: {0}")]
    StaleHandle(String),

    /// RDMA hardware or user-space verbs provider is unavailable; transport should use TCP fallback.
    #[error("RDMA unavailable: {0}")]
    RdmaUnavailable(String),

    /// Linux `io_uring` `FixedBuffers` backend is unavailable or misconfigured
    /// (e.g., `RLIMIT_MEMLOCK`, `CAP_IPC_LOCK`, seccomp, or feature disabled).
    #[error("io_uring unavailable: {0}")]
    UringUnavailable(String),

    /// Underlying network transport connection or peer is closed / unreachable.
    #[error("transport closed: {0}")]
    TransportClosed(String),

    /// Underlying OS/filesystem I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// Key-value storage engine error.
    #[error("KV engine error: {0}")]
    Kv(String),

    /// Binary wire or on-disk encoding/decoding error.
    #[error("codec error: {0}")]
    Codec(String),
}

/// Platform-neutral POSIX error category (Layer 0 remains strictly FFI/`libc`-free).
#[repr(u16)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PosixErrorKind {
    Enoent = 1,
    Eexist = 2,
    Enotdir = 3,
    Eisdir = 4,
    Enotempty = 5,
    Eagain = 6,
    Eopnotsupp = 7,
    Einval = 8,
    Enospc = 9,
    Eacces = 10,
    Eloop = 11,
    Ebusy = 12,
    Estale = 13,
    Eio = 14,
    Edquot = 15,
}

impl ZulufsError {
    /// Classifies this error into a platform-neutral [`PosixErrorKind`].
    pub fn posix_error_kind(&self) -> PosixErrorKind {
        match self {
            Self::EntryNotFound(_) | Self::ChunkNotFound(_) => PosixErrorKind::Enoent,
            Self::AlreadyExists(_) => PosixErrorKind::Eexist,
            Self::NotADirectory(_) => PosixErrorKind::Enotdir,
            Self::IsADirectory(_) => PosixErrorKind::Eisdir,
            Self::DirectoryNotEmpty(_) => PosixErrorKind::Enotempty,
            Self::LockConflict(_) | Self::BufferPoolExhausted { .. } => PosixErrorKind::Eagain,
            Self::UnsupportedOperation(_) => PosixErrorKind::Eopnotsupp,
            Self::InvalidArgument(_) => PosixErrorKind::Einval,
            Self::NoSpaceHard { .. } | Self::NoSpaceSoftWatermark { .. } => PosixErrorKind::Enospc,
            Self::QuotaExceeded(_) => PosixErrorKind::Edquot,
            Self::PermissionDenied(_) => PosixErrorKind::Eacces,
            Self::SymlinkLoop(_) => PosixErrorKind::Eloop,
            Self::Busy(_) | Self::DmaPinActive { .. } => PosixErrorKind::Ebusy,
            Self::StaleHandle(_)
            | Self::ClientLeaseExpired { .. }
            | Self::TargetLeaseExpired { .. }
            | Self::StaleChainEpoch { .. }
            | Self::StaleDirPartitionEpoch { .. }
            | Self::StaleTruncateSeq { .. } => PosixErrorKind::Estale,
            _ => PosixErrorKind::Eio,
        }
    }
}
