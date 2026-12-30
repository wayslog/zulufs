//! Public request, response, lease, and metrics types for [`crate::StorageTarget`].

use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex as SyncMutex;
use serde::{Deserialize, Serialize};
use zulufs_common::{
    CRC_BLOCK_SIZE_BYTES, ChainEpoch, ChainId, ChunkDmaPinCounter, ChunkId, ChunkVersion, Result,
    SliceId, SlotTier, ZulufsError, crc32c_block_4k, crc32c_exact,
};
use zulufs_io::HopChannel;

use crate::engine::meta_store::EphemeralKey;
use crate::engine::slot_allocator::SliceAllocatorStats;
use crate::worker::slice_state::SliceEpochTable;

/// End-to-end client-originated checksums accompanying a durable write (`ADR-0002`, `ADR-0003`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WriteChecksums {
    /// Byte-exact `CRC32C` of an unaligned head fragment (`offset % 4096 != 0`).
    pub head_edge_crc32c: Option<u32>,
    /// Per-`4 KiB` `CRC32C` checksums for all complete `4 KiB`-aligned interior blocks.
    pub interior_block_crc32c: Vec<u32>,
    /// Byte-exact `CRC32C` of an unaligned tail fragment (`(offset + len) % 4096 != 0`).
    pub tail_edge_crc32c: Option<u32>,
}

impl WriteChecksums {
    /// Computes end-to-end `head_edge_crc32c`, `interior_block_crc32c`, and `tail_edge_crc32c`
    /// for a write of `data` at chunk byte `offset`.
    pub fn compute(offset: u32, data: &[u8]) -> Self {
        if data.is_empty() {
            return Self::default();
        }
        let off = offset as usize;
        let end = off + data.len();
        let first_block = off / CRC_BLOCK_SIZE_BYTES;
        let last_block = (end - 1) / CRC_BLOCK_SIZE_BYTES;

        if first_block == last_block {
            if off.is_multiple_of(CRC_BLOCK_SIZE_BYTES) && data.len() == CRC_BLOCK_SIZE_BYTES {
                return Self {
                    head_edge_crc32c: None,
                    interior_block_crc32c: vec![crc32c_block_4k(data)],
                    tail_edge_crc32c: None,
                };
            }
            if !off.is_multiple_of(CRC_BLOCK_SIZE_BYTES) {
                return Self {
                    head_edge_crc32c: Some(crc32c_exact(data)),
                    interior_block_crc32c: Vec::new(),
                    tail_edge_crc32c: None,
                };
            }
            return Self {
                head_edge_crc32c: None,
                interior_block_crc32c: Vec::new(),
                tail_edge_crc32c: Some(crc32c_exact(data)),
            };
        }

        let head_len = if !off.is_multiple_of(CRC_BLOCK_SIZE_BYTES) {
            CRC_BLOCK_SIZE_BYTES - (off % CRC_BLOCK_SIZE_BYTES)
        } else {
            0
        };
        let head_edge_crc32c = (head_len > 0).then(|| crc32c_exact(&data[..head_len]));
        let rem = &data[head_len..];
        let full_blocks = rem.len() / CRC_BLOCK_SIZE_BYTES;
        let mut interior_block_crc32c = Vec::with_capacity(full_blocks);
        for i in 0..full_blocks {
            let blk = &rem[i * CRC_BLOCK_SIZE_BYTES..(i + 1) * CRC_BLOCK_SIZE_BYTES];
            interior_block_crc32c.push(crc32c_block_4k(blk));
        }
        let tail_rem = &rem[full_blocks * CRC_BLOCK_SIZE_BYTES..];
        let tail_edge_crc32c = (!tail_rem.is_empty()).then(|| crc32c_exact(tail_rem));

        Self {
            head_edge_crc32c,
            interior_block_crc32c,
            tail_edge_crc32c,
        }
    }

    /// Verifies `self` against `(offset, data)` in RAM before disk persistence.
    pub fn verify(&self, offset: u32, data: &[u8]) -> Result<()> {
        let computed = Self::compute(offset, data);
        if self.head_edge_crc32c != computed.head_edge_crc32c {
            return Err(ZulufsError::ChecksumMismatch {
                expected: self.head_edge_crc32c.unwrap_or(0),
                actual: computed.head_edge_crc32c.unwrap_or(0),
                block_index: offset / CRC_BLOCK_SIZE_BYTES as u32,
            });
        }
        if self.interior_block_crc32c.len() != computed.interior_block_crc32c.len() {
            return Err(ZulufsError::InvalidArgument(format!(
                "interior CRC count mismatch: expected {}, got {}",
                computed.interior_block_crc32c.len(),
                self.interior_block_crc32c.len()
            )));
        }
        let base_block = (offset as usize).div_ceil(CRC_BLOCK_SIZE_BYTES) as u32;
        for (i, (&exp, &act)) in self
            .interior_block_crc32c
            .iter()
            .zip(computed.interior_block_crc32c.iter())
            .enumerate()
        {
            if exp != act {
                return Err(ZulufsError::ChecksumMismatch {
                    expected: exp,
                    actual: act,
                    block_index: base_block + i as u32,
                });
            }
        }
        if self.tail_edge_crc32c != computed.tail_edge_crc32c {
            let end_block = (offset as usize + data.len().saturating_sub(1)) / CRC_BLOCK_SIZE_BYTES;
            return Err(ZulufsError::ChecksumMismatch {
                expected: self.tail_edge_crc32c.unwrap_or(0),
                actual: computed.tail_edge_crc32c.unwrap_or(0),
                block_index: end_block as u32,
            });
        }
        Ok(())
    }
}

/// Request to write durable bytes into a `StorageTarget` chunk.
#[derive(Debug, Clone)]
pub struct DurableWriteReq {
    /// Virtual CRAQ chain scoping this chunk (`ChainId(0)` for single-target unit tests).
    pub chain_id: ChainId,
    pub chunk_id: ChunkId,
    pub chain_epoch: ChainEpoch,
    pub offset: u32,
    pub data: Bytes,
    pub truncate_seq: u32,
    /// Minimum valid `truncate_seq` derived from `InodeTruncateFence`: if an existing local chunk
    /// carries `meta.truncate_seq < min_valid_truncate_seq`, it is pre-truncate dead data and is
    /// superseded (reclaimed post-commit + post-`bump_epoch`) rather than hydrated.
    pub min_valid_truncate_seq: u32,
    pub checksums: WriteChecksums,
    /// When `true`, transitions `Dirty(v) -> CommitClean(v)` in one call.
    /// When `false`, leaves the write in `Dirty(v)` so callers can observe prior `Clean(v_old)`
    /// concurrently and later call `commit_clean_chunk` (or `delete_chunk`).
    pub commit_immediately: bool,
    /// Virtual buffer-pool channel isolation tag (`ClientHop1`, `ChainHop2`, `TailHop3`, `AdminBg`).
    pub hop_channel: HopChannel,
    /// Optional `Head`-assigned `(assigned_version, prev_chunk_version)` for CRAQ replication
    /// and concurrent disjoint `2 MiB` sub-block pipelining.
    pub assigned_version: Option<(ChunkVersion, ChunkVersion)>,
}

impl DurableWriteReq {
    /// Convenience constructor computing end-to-end `CRC32C`s automatically (`commit_immediately = true`).
    pub fn new(
        chunk_id: ChunkId,
        chain_epoch: ChainEpoch,
        offset: u32,
        data: impl Into<Bytes>,
    ) -> Self {
        let data = data.into();
        let checksums = WriteChecksums::compute(offset, &data);
        Self {
            chain_id: ChainId(0),
            chunk_id,
            chain_epoch,
            offset,
            data,
            truncate_seq: 0,
            min_valid_truncate_seq: 0,
            checksums,
            commit_immediately: true,
            hop_channel: HopChannel::ClientHop1,
            assigned_version: None,
        }
    }

    /// Sets the owning `ChainId` scoping this chunk.
    pub fn with_chain_id(mut self, chain_id: ChainId) -> Self {
        self.chain_id = chain_id;
        self
    }

    /// Sets the `HopChannel` used for all buffer allocations and local hydrations.
    pub fn with_hop_channel(mut self, hop_channel: HopChannel) -> Self {
        self.hop_channel = hop_channel;
        self
    }

    /// Sets `Head`-assigned `(assigned_version, prev_chunk_version)` for CRAQ replication.
    pub fn with_assigned_version(
        mut self,
        assigned_version: ChunkVersion,
        prev_chunk_version: ChunkVersion,
    ) -> Self {
        self.assigned_version = Some((assigned_version, prev_chunk_version));
        self
    }

    /// Sets the `truncate_seq` carried by this write.
    pub fn with_truncate_seq(mut self, truncate_seq: u32) -> Self {
        self.truncate_seq = truncate_seq;
        self
    }

    /// Sets the per-chunk `min_valid_truncate_seq` fence from `InodeTruncateFence`.
    pub fn with_min_valid_truncate_seq(mut self, min_valid_truncate_seq: u32) -> Self {
        self.min_valid_truncate_seq = min_valid_truncate_seq;
        self
    }

    /// Controls whether the write stays `Dirty(v)` (`false`) or commits immediately (`true`).
    pub fn with_commit_immediately(mut self, commit_immediately: bool) -> Self {
        self.commit_immediately = commit_immediately;
        self
    }
}

/// Result of a durable write operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurableWriteResp {
    pub chunk_id: ChunkId,
    pub version: ChunkVersion,
    pub tier: SlotTier,
    pub logical_byte_len: u32,
    pub committed: bool,
}

/// Request to read a byte range from a durable chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadRangeReq {
    pub chunk_id: ChunkId,
    pub offset: u32,
    pub len: u32,
}

/// One zero-copy segment produced by [`crate::StorageTarget::read_range_pinned_scoped`].
#[derive(Clone)]
pub enum PinnedReadSegment {
    /// Pinned [`zulufs_io::AlignedBufferPool`] slice (`[offset .. offset + len)`) read directly
    /// from NVMe via `O_DIRECT` / `io_uring` with zero intermediate heap copies.
    PoolSlice {
        buf: zulufs_io::FixedBufSlice,
        offset: usize,
        len: usize,
    },
    /// Unwritten sparse sub-block hole (zero bytes on wire, zero disk I/O).
    ZeroFill { len: usize },
    /// Small inline payload (e.g., `TinyKV <= 64 KiB`).
    Inline(Bytes),
}

impl PinnedReadSegment {
    #[inline]
    pub fn len(&self) -> usize {
        match self {
            Self::PoolSlice { len, .. } | Self::ZeroFill { len } => *len,
            Self::Inline(b) => b.len(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Zero-copy result of reading a byte range from a durable chunk, retaining pinned
/// [`zulufs_io::FixedBufSlice`] handles directly for server-initiated `IBV_WR_RDMA_WRITE`.
#[derive(Clone)]
pub struct PinnedReadResp {
    pub chunk_id: ChunkId,
    pub committed_version: ChunkVersion,
    pub tier: SlotTier,
    pub logical_byte_len: u32,
    pub truncate_seq: u32,
    pub segments: Vec<PinnedReadSegment>,
    pub total_len: usize,
}

impl PinnedReadResp {
    pub fn empty(
        chunk_id: ChunkId,
        committed_version: ChunkVersion,
        tier: SlotTier,
        logical_byte_len: u32,
        truncate_seq: u32,
    ) -> Self {
        Self {
            chunk_id,
            committed_version,
            tier,
            logical_byte_len,
            truncate_seq,
            segments: Vec::new(),
            total_len: 0,
        }
    }

    pub fn from_bytes(
        chunk_id: ChunkId,
        committed_version: ChunkVersion,
        tier: SlotTier,
        logical_byte_len: u32,
        truncate_seq: u32,
        data: Bytes,
    ) -> Self {
        let total_len = data.len();
        let segments = if total_len == 0 {
            Vec::new()
        } else {
            vec![PinnedReadSegment::Inline(data)]
        };
        Self {
            chunk_id,
            committed_version,
            tier,
            logical_byte_len,
            truncate_seq,
            segments,
            total_len,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.total_len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.total_len == 0
    }

    /// Computes end-to-end `4 KiB` / edge `CRC32C` checksums directly across `self.segments`
    /// without copying segment payloads into a contiguous `Vec<u8>`.
    pub fn compute_checksums(&self, base_offset: u32) -> WriteChecksums {
        if self.total_len == 0 {
            return WriteChecksums::default();
        }
        let off = base_offset as usize;
        let end = off + self.total_len;
        let first_block = off / CRC_BLOCK_SIZE_BYTES;
        let last_block = (end - 1) / CRC_BLOCK_SIZE_BYTES;

        let head_len = if first_block == last_block {
            if off.is_multiple_of(CRC_BLOCK_SIZE_BYTES) && self.total_len == CRC_BLOCK_SIZE_BYTES {
                0
            } else if !off.is_multiple_of(CRC_BLOCK_SIZE_BYTES) {
                self.total_len
            } else {
                0
            }
        } else if !off.is_multiple_of(CRC_BLOCK_SIZE_BYTES) {
            CRC_BLOCK_SIZE_BYTES - (off % CRC_BLOCK_SIZE_BYTES)
        } else {
            0
        };
        let rem_after_head = self.total_len - head_len;
        let full_blocks = rem_after_head / CRC_BLOCK_SIZE_BYTES;
        let tail_len = rem_after_head % CRC_BLOCK_SIZE_BYTES;

        let mut head_crc = 0u32;
        let mut interior_block_crc32c = Vec::with_capacity(full_blocks);
        let mut cur_blk_crc = 0u32;
        let mut cur_blk_filled = 0usize;
        let mut tail_crc = 0u32;
        let mut pos = 0usize;
        let interior_end = head_len + full_blocks * CRC_BLOCK_SIZE_BYTES;
        const ZERO_PAGE: [u8; 4096] = [0u8; 4096];

        let mut feed = |mut slice: &[u8]| {
            while !slice.is_empty() {
                if pos < head_len {
                    let take = slice.len().min(head_len - pos);
                    head_crc = crc32c::crc32c_append(head_crc, &slice[..take]);
                    pos += take;
                    slice = &slice[take..];
                } else if pos < interior_end {
                    let take = slice
                        .len()
                        .min(CRC_BLOCK_SIZE_BYTES - cur_blk_filled)
                        .min(interior_end - pos);
                    cur_blk_crc = crc32c::crc32c_append(cur_blk_crc, &slice[..take]);
                    cur_blk_filled += take;
                    pos += take;
                    slice = &slice[take..];
                    if cur_blk_filled == CRC_BLOCK_SIZE_BYTES {
                        interior_block_crc32c.push(cur_blk_crc);
                        cur_blk_crc = 0;
                        cur_blk_filled = 0;
                    }
                } else {
                    let take = slice.len();
                    tail_crc = crc32c::crc32c_append(tail_crc, &slice[..take]);
                    pos += take;
                    slice = &slice[take..];
                }
            }
        };

        for seg in &self.segments {
            match seg {
                PinnedReadSegment::PoolSlice { buf, offset, len } => {
                    feed(&buf[*offset..*offset + *len]);
                }
                PinnedReadSegment::Inline(b) => {
                    feed(b);
                }
                PinnedReadSegment::ZeroFill { len } => {
                    let mut rem = *len;
                    while rem > 0 {
                        let step = rem.min(ZERO_PAGE.len());
                        feed(&ZERO_PAGE[..step]);
                        rem -= step;
                    }
                }
            }
        }

        WriteChecksums {
            head_edge_crc32c: (head_len > 0).then_some(head_crc),
            interior_block_crc32c,
            tail_edge_crc32c: (tail_len > 0).then_some(tail_crc),
        }
    }

    /// Flattens `self.segments` into a contiguous [`Bytes`] (used for small inline control
    /// responses `<= 64 KiB` or legacy [`ReadRangeResp`] callers).
    pub fn to_bytes(&self) -> Bytes {
        if self.total_len == 0 {
            return Bytes::new();
        }
        if self.segments.len() == 1
            && let PinnedReadSegment::Inline(ref b) = self.segments[0]
        {
            return b.clone();
        }
        let mut out = vec![0u8; self.total_len];
        let mut off = 0usize;
        for seg in &self.segments {
            match seg {
                PinnedReadSegment::PoolSlice { buf, offset, len } => {
                    out[off..off + *len].copy_from_slice(&buf[*offset..*offset + *len]);
                    off += *len;
                }
                PinnedReadSegment::Inline(b) => {
                    out[off..off + b.len()].copy_from_slice(b);
                    off += b.len();
                }
                PinnedReadSegment::ZeroFill { len } => {
                    off += *len;
                }
            }
        }
        Bytes::from(out)
    }

    pub fn into_read_range_resp(self) -> ReadRangeResp {
        let data = self.to_bytes();
        ReadRangeResp {
            chunk_id: self.chunk_id,
            committed_version: self.committed_version,
            tier: self.tier,
            logical_byte_len: self.logical_byte_len,
            truncate_seq: self.truncate_seq,
            data,
        }
    }
}

/// Result of reading a byte range from a durable chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadRangeResp {
    pub chunk_id: ChunkId,
    pub committed_version: ChunkVersion,
    pub tier: SlotTier,
    pub logical_byte_len: u32,
    pub truncate_seq: u32,
    pub data: Bytes,
}

/// Request to shrink a durable chunk (`ADR-0009` single-`4 KiB`-sector `DIO_OVERWRITE` zeroing).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TruncateChunkReq {
    pub chunk_id: ChunkId,
    pub new_len: u32,
    pub truncate_seq: u32,
}

/// Result of truncating a durable chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TruncateChunkResp {
    pub chunk_id: ChunkId,
    pub old_len: u32,
    pub new_len: u32,
    pub freed_2m_subblocks: u32,
    pub zeroed_4k_sectors: u32,
}

/// Caller identity controlling ephemeral `xxh3_64` corruption handling (`ADR-0005`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EphemeralCaller {
    /// Inference KVCache caller: digest mismatch cleanly converts to `CacheMiss`.
    ChunkKv,
    /// POSIX `Ephemeral1NoFsync` scratch file caller: digest mismatch returns `EphemeralDigestMismatch`.
    PosixScratch,
}

/// Request to write an `Ephemeral1NoFsync` block into the `4 KiB`-aligned FIFO spill ring
/// or segregated `Slot2M64M` ephemeral tier.
#[derive(Debug, Clone)]
pub struct EphemeralWriteReq {
    pub key: EphemeralKey,
    pub data: Bytes,
    /// Optional monotonic expiration deadline in ms (`0` = no TTL expiry; `> 0` = expires when
    /// `monotonic_now_ms() > expires_at_ms`). Ignored when `ttl_ms` is `Some`.
    pub expires_at_ms: u64,
    /// Optional relative TTL in ms anchored at post-I/O publication commit time
    /// (`monotonic_now_ms().saturating_add(ttl_ms)`). When `Some`, takes precedence over
    /// `expires_at_ms` so staging-buffer waits and NVMe write latency cannot cause a freshly
    /// published write to be born expired.
    pub ttl_ms: Option<u64>,
}

impl EphemeralWriteReq {
    /// Creates an ephemeral write request without TTL expiration (`expires_at_ms = 0`).
    pub fn new(key: EphemeralKey, data: impl Into<Bytes>) -> Self {
        Self {
            key,
            data: data.into(),
            expires_at_ms: 0,
            ttl_ms: None,
        }
    }

    /// Attaches a monotonic expiration deadline (`0` = no expiry).
    #[inline]
    pub const fn with_expires_at_ms(mut self, expires_at_ms: u64) -> Self {
        self.expires_at_ms = expires_at_ms;
        self
    }

    /// Attaches a relative TTL in ms anchored at post-I/O publication commit time.
    #[inline]
    pub const fn with_ttl_ms(mut self, ttl_ms: Option<u64>) -> Self {
        self.ttl_ms = ttl_ms;
        self
    }
}

/// Result of writing an ephemeral block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EphemeralWriteResp {
    pub slice_id: SliceId,
    pub physical_offset: u64,
    pub byte_len: u32,
    pub xxh3_64_digest: u64,
    /// Effective monotonic expiration deadline persisted in RAM allocator and `ephemeral_meta`
    /// (`0` = no expiry).
    pub expires_at_ms: u64,
    /// Monotonic tier-tagged token identifying this exact NVMe entry generation (`None` if the
    /// block was already expired on arrival and dropped without writing to NVMe, or if `Fifo4K`
    /// wrapped past the slot generation before `record_entry` completed).
    pub nvme_token: Option<u64>,
    /// Exact `(key, nvme_token)` entries evicted by ring wrap-around or `Slot2M64M` FIFO reclaim.
    pub evicted_keys: Vec<(EphemeralKey, u64)>,
}

/// Request to read an ephemeral block from the `4 KiB`-aligned FIFO spill ring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EphemeralReadReq {
    pub key: EphemeralKey,
    pub caller: EphemeralCaller,
}

/// Outcome of an ephemeral read with whole-block `xxh3_64` anti-`NaN` digest verification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EphemeralReadOutcome {
    Hit {
        data: Bytes,
        xxh3_64_digest: u64,
        expires_at_ms: u64,
    },
    CacheMiss,
}

/// Zero-copy pinned ephemeral read outcome keeping `< 2 MiB` `Fifo4K` hits directly in
/// `AlignedBufferPool` (`FixedBufSlice`) for zero-copy `RmaWriteSource::PinnedPool` (`P1-2`).
pub enum PinnedEphemeralReadOutcome {
    HitPinned {
        buf: zulufs_io::FixedBufSlice,
        xxh3_64_digest: u64,
        expires_at_ms: u64,
    },
    HitBytes {
        data: Bytes,
        xxh3_64_digest: u64,
        expires_at_ms: u64,
    },
    CacheMiss,
}

/// CQE-bounded RAII `DMA Read Lease` incrementing `active_dma_pins` on `(chain_id, chunk_id)`.
///
/// While alive, CoW/promotion/truncation/evacuation will NEVER recycle the chunk's prior
/// `TinyKV` version or `Physical Slot`; once dropped, deferred reclaims drain cleanly.
#[derive(Debug)]
pub struct ChunkDmaReadLease {
    chain_id: ChainId,
    chunk_id: ChunkId,
    counter: Arc<ChunkDmaPinCounter>,
    table: Weak<SyncMutex<SliceEpochTable>>,
}

impl ChunkDmaReadLease {
    pub(crate) fn acquire(
        chain_id: ChainId,
        chunk_id: ChunkId,
        counter: Arc<ChunkDmaPinCounter>,
        table: Weak<SyncMutex<SliceEpochTable>>,
    ) -> Self {
        let prev = counter.as_atomic().fetch_add(1, Ordering::AcqRel);
        assert!(prev != u32::MAX, "active_dma_pins overflow");
        Self {
            chain_id,
            chunk_id,
            counter,
            table,
        }
    }

    /// Chain owning the chunk guarded by this DMA Read Lease.
    #[inline]
    pub const fn chain_id(&self) -> ChainId {
        self.chain_id
    }

    /// Chunk guarded by this DMA Read Lease.
    #[inline]
    pub const fn chunk_id(&self) -> ChunkId {
        self.chunk_id
    }

    /// Current active DMA pin count on this chunk.
    #[inline]
    pub fn active_pins(&self) -> u32 {
        self.counter.active_pins()
    }
}

impl Drop for ChunkDmaReadLease {
    fn drop(&mut self) {
        let prev = self.counter.as_atomic().fetch_sub(1, Ordering::AcqRel);
        debug_assert!(prev > 0, "active_dma_pins underflow");
        if prev == 1
            && let Some(table) = self.table.upgrade()
        {
            let scoped = (self.chain_id, self.chunk_id);
            let mut sync = table.lock();
            if let Some(entry) = sync.pins.get(&scoped)
                && Arc::ptr_eq(entry, &self.counter)
                && Arc::strong_count(entry) == 2
                && entry.active_pins() == 0
            {
                sync.pins.remove(&scoped);
            }
        }
    }
}

/// Result of running Layer-4 `popcount <= 3` sparse-slab idle evacuation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EvacuationReport {
    pub slabs_reclaimed: usize,
    pub units_relocated: usize,
    pub slabs_skipped_pinned: usize,
}

/// Result of online bitmap verification (`verify_bitmaps_online`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BitmapVerifyReport {
    pub chunks_checked: usize,
    pub segments_checked: usize,
    pub mismatches: Vec<String>,
}

impl BitmapVerifyReport {
    #[inline]
    pub fn is_consistent(&self) -> bool {
        self.mismatches.is_empty()
    }
}

/// Active I/O backend reported by an opened [`crate::StorageTarget`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ActiveIoBackend {
    /// Per-worker pinned Linux `io_uring` `FixedBuffers` reactors (`1x` `RLIMIT_MEMLOCK`).
    LinuxUringFixedBuffers,
    /// Portable bounded-thread-pool `pread`/`pwrite` backend.
    Portable,
}

impl ActiveIoBackend {
    /// Human-readable short identifier for CLI/telemetry output.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LinuxUringFixedBuffers => "linux-io-uring-fixed-buffers",
            Self::Portable => "portable",
        }
    }
}

/// Runtime telemetry for one core-pinned single-threaded slice worker (`0..W`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerRuntimeInfo {
    pub worker_id: usize,
    pub pinned_core_id: Option<usize>,
    pub owned_slices: Vec<SliceId>,
    pub registered_memlock_bytes: usize,
    pub registered_iovec_count: usize,
    pub io_backend: ActiveIoBackend,
}

/// Diagnostic probe proving which dedicated OS thread executes a virtual slice (`M:1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SliceWorkerOwnership {
    pub slice_id: SliceId,
    pub worker_id: usize,
    pub thread_worker_id: usize,
    pub pinned_core_id: Option<usize>,
    pub thread_id_hash: u64,
    pub io_backend: ActiveIoBackend,
}

/// Startup recovery timings and counts recorded when opening a [`crate::StorageTarget`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RecoveryStats {
    pub ephemeral_reset_duration: Duration,
    pub seg_meta_recovery_duration: Duration,
    pub recovered_segments: usize,
    pub initial_kv_sequence: u64,
}

/// Per-slice status snapshot including its owning worker index (`M:1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SliceStats {
    pub slice_id: SliceId,
    pub worker_id: usize,
    pub next_seq: u64,
    pub active_dirty_chunks: usize,
    pub pending_reclaims: usize,
    pub allocator: SliceAllocatorStats,
}

/// Aggregate operational metrics for a [`crate::StorageTarget`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TargetMetrics {
    pub tiny_kv_writes_v1: u64,
    pub tiny_kv_reads: u64,
    pub tiny_kv_deletes: u64,
    pub durable_writes: u64,
    pub durable_reads: u64,
    pub ephemeral_writes: u64,
    pub ephemeral_reads: u64,
    pub ephemeral_digest_mismatches: u64,
    pub truncate_sector_overwrites: u64,
    pub cold_sst_epoch_conflicts: u64,
    pub data_disk_reads: u64,
    pub crc_header_disk_reads: u64,
    pub data_disk_writes: u64,
    pub crc_header_disk_writes: u64,
    pub pending_reclaims_total: usize,
}
