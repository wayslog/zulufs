//! Layer 3 per-drive `Storage Target` chunk engine, write-once `tiny_kv` CF, composable 3-tier
//! `ChunkEngine` (`256 KiB / 2 MiB / 64 MiB`), and `4 KiB` Ephemeral FIFO spill ring.

pub mod autonomy;
pub mod craq;
pub mod engine;
pub mod ephemeral;
pub mod rpc_server;
pub mod scrubber;
pub mod worker;

pub use autonomy::{StorageAutonomyConfig, StorageAutonomyState, extract_fatal_media_errno};
pub use craq::{ChunkHeadCoordinator, SpliceGate, TailCommitQueue, VersionArbiterBatcher};
pub use engine::meta_store::{
    CF_CHUNK_META, CF_EPHEMERAL_META, CF_TINY_KV, CHAIN_MUTATION_LOG_CAPACITY, ChainLogSeqTracker,
    ChunkMetaStore, DirtyShadowRecord, EphemeralEntryMeta, EphemeralKey, PendingDirtyEntry,
    StorageCfHandles,
};
pub use engine::segment::{
    DEFAULT_COW_RESERVE_PCT, DEFAULT_DRIVE_BYTES, DEFAULT_MIN_COW_RESERVE_SLABS_PER_SLICE,
    DEFAULT_SEGMENT_CRC_HEADER_BYTES, DEFAULT_SEGMENT_DATA_BYTES, DEFAULT_SLABS_PER_SEGMENT,
    DEFAULT_XFS_HEADROOM_MIN_BYTES, DEFAULT_XFS_HEADROOM_PCT, IoDriverMode, SegmentFile,
    SegmentIoCounters, SegmentLayout, StorageTargetConfig,
};
pub use engine::slot_allocator::{
    AllocIntent, EphemeralFifoRing, EphemeralLargeSlotAllocator, Large64MAlloc, SliceAllocator,
    SliceAllocatorStats, coalesce_extent_runs, expand_extent_runs,
};
pub use engine::tiny_kv_store::{
    TINY_KV_KEY_LEN, TinyKvStore, decode_and_verify_tiny_kv_value, encode_tiny_kv_key,
    encode_tiny_kv_value,
};
pub use engine::zero_warmer::{ProgressiveZeroWarmer, ZeroWarmStepReport};
pub use ephemeral::{
    BackgroundSpillHandle, DEFAULT_TIER0_BG_SWEEP_INTERVAL, DEFAULT_TIER0_CAPACITY_BYTES,
    DEFAULT_TIER0_HIGH_WATERMARK_PCT, DEFAULT_TIER0_LOW_WATERMARK_PCT, DramDmaReadLease,
    PinnedDramRead, Tier0DramRing, Tier0DramRingConfig, Tier0DramRingStats, Tier0GetOutcome,
    Tier0PutOutcome, Tier0RmaGetOutcome,
};
pub use rpc_server::{StorageRpcServer, StorageRpcServerConfig};
pub use scrubber::{BackgroundScrubber, ScrubReport};
pub use worker::{
    ActiveIoBackend, BitmapVerifyReport, ChunkDmaReadLease, DurableWriteReq, DurableWriteResp,
    EphemeralCaller, EphemeralReadOutcome, EphemeralReadReq, EphemeralWriteReq, EphemeralWriteResp,
    EvacuationReport, PinnedReadResp, PinnedReadSegment, ReadRangeReq, ReadRangeResp,
    RecoveryStats, SliceStats, SliceWorkerOwnership, StorageTarget, TargetMetrics,
    TruncateChunkReq, TruncateChunkResp, WorkerRuntimeInfo, WriteChecksums,
};
