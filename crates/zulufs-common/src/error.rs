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
