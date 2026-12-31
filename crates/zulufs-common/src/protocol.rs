//! Zero-copy network frame header (`64 B`), RMA descriptors (`16 B`), physical slot tiers,
//! compact `LocalChunkMeta` (`64 B` fast-path + optional inline trailers), and DMA pin guards.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Instant;

use serde::{Deserialize, Serialize};

use crate::error::{Result, ZulufsError};
use crate::ids::{
    ChainEpoch, ChainId, ChunkVersion, HomeShardId, SUBBLOCKS_PER_CHUNK, SliceId, SliceSeq,
};

/// Wire frame magic bytes (`"ZULU"` = `0x5A55_4C55`).
pub const WIRE_FRAME_MAGIC: u32 = 0x5A55_4C55;
/// Current protocol wire frame version.
pub const WIRE_FRAME_VERSION: u16 = 1;

/// Header flag: frame carries a per-chain `(ChainId, ChainEpoch)` scope for pre-payload interception.
pub const WIRE_FLAG_HAS_CHAIN_EPOCH: u32 = 1 << 0;
/// Header flag: read-path frame accepting `serving_since_epoch <= req_epoch <= local_epoch`.
pub const WIRE_FLAG_READ_COMPAT_EPOCH: u32 = 1 << 1;
/// Header flag: response frame (never intercepted as an inbound request).
pub const WIRE_FLAG_IS_RESPONSE: u32 = 1 << 2;
/// Header flag: response payload encodes a serialized `WireRpcError`.
pub const WIRE_FLAG_IS_ERROR: u32 = 1 << 3;
/// Header flag: mutating RPC eligible for server-side `RpcDedupCache` idempotency.
pub const WIRE_FLAG_MUTATING: u32 = 1 << 4;
/// Header flag: request was replayed over `TcpTransport` after RDMA circuit-breaker failover.
pub const WIRE_FLAG_TCP_FALLBACK: u32 = 1 << 5;
/// Header flag: upper 32 bits of `reserved` carry an explicit `HomeShardId` for Multi-Raft `Ns*` routing.
pub const WIRE_FLAG_HAS_TARGET_SHARD: u32 = 1 << 6;
/// Header flag: payload embeds a hardware RDMA `ibv_mr->rkey` and MUST be dispatched exclusively
/// to `RdmaDualPdServer` (NEVER routed to software `TcpTransport::ExportedRmaRegistry`).
pub const WIRE_FLAG_RDMA_RKEY: u32 = 1 << 7;
/// Header flag: payload begins with a `57 B` replay-bounded `HMAC-SHA256` [`crate::auth::ControlAuthRole`] envelope.
pub const WIRE_FLAG_HAS_AUTH_ENVELOPE: u32 = 1 << 8;
/// Header flag: payload begins with an `88 B` signed `HMAC-SHA256` [`crate::auth::WriteCapToken`] prefix.
pub const WIRE_FLAG_HAS_WRITE_CAP: u32 = 1 << 9;

/// Bitmask of `WireFrameHeader.flags` bits excluded from `RpcAuthHeaderContext`
/// (transport-layer retry / lane flags mutated below the RPC auth layer).
pub const AUTH_UNBOUND_WIRE_FLAGS_MASK: u32 = WIRE_FLAG_TCP_FALLBACK | WIRE_FLAG_RDMA_RKEY;

/// Security-relevant [`WireFrameHeader`] routing and fencing fields bound into
/// `HMAC-SHA256` control-plane request and response authenticators.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RpcAuthHeaderContext {
    pub bound_flags: u32,
    pub chain_epoch: u64,
    pub prev_chunk_epoch: u64,
    pub prev_chunk_seq: u64,
    pub trailer_len: u32,
    pub reserved: u64,
}

/// Exact fast-path encoded byte size of [`LocalChunkMeta`] (`<= 2` runs, no shadow trailer).
pub const LOCAL_CHUNK_META_FAST_PATH_LEN: usize = 64;

/// State flag: chunk is committed and clean.
pub const CHUNK_STATE_CLEAN: u8 = 0;
/// State flag: chunk currently has uncommitted `Dirty` sub-blocks.
pub const CHUNK_STATE_DIRTY: u8 = 1 << 0;
/// State flag: chunk has been redirected to another chain (`RedirectedTombstone`).
pub const CHUNK_STATE_REDIRECTED_TOMBSTONE: u8 = 1 << 1;
/// State flag: chunk writes are temporarily frozen during partial-chunk `ENOSPC` hydration
/// (allows reads of existing data while rejecting concurrent writes).
pub const CHUNK_STATE_WRITE_FROZEN: u8 = 1 << 2;

/// Exact `64 B`, `8 B`-aligned zero-copy RPC/data-plane wire frame header.
#[repr(C, align(8))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireFrameHeader {
    pub magic: u32,
    pub header_crc32c: u32,
    pub version: u16,
    pub op_code: u16,
    pub flags: u32,
    pub request_id: u64,
    pub chain_epoch: u64,
    pub prev_chunk_epoch: u64,
    pub prev_chunk_seq: u64,
    pub payload_len: u32,
    pub trailer_len: u32,
    pub reserved: u64,
}

const _: () = assert!(std::mem::size_of::<WireFrameHeader>() == 64);
const _: () = assert!(std::mem::align_of::<WireFrameHeader>() == 8);

impl WireFrameHeader {
    /// Exact wire size in bytes (`64 B`).
    pub const ENCODED_LEN: usize = 64;

    /// Constructs a new [`WireFrameHeader`] with `WIRE_FRAME_MAGIC` and `WIRE_FRAME_VERSION`.
    #[allow(clippy::too_many_arguments)]
    pub const fn new(
        op_code: u16,
        flags: u32,
        request_id: u64,
        chain_epoch: ChainEpoch,
        prev_chunk_version: ChunkVersion,
        payload_len: u32,
        trailer_len: u32,
    ) -> Self {
        Self {
            magic: WIRE_FRAME_MAGIC,
            header_crc32c: 0,
            version: WIRE_FRAME_VERSION,
            op_code,
            flags,
            request_id,
            chain_epoch: chain_epoch.0,
            prev_chunk_epoch: prev_chunk_version.epoch.0,
            prev_chunk_seq: prev_chunk_version.seq.0,
            payload_len,
            trailer_len,
            reserved: 0,
        }
    }

    /// Returns the fencing [`ChainEpoch`] carried in this frame header.
    #[inline]
    pub const fn chain_epoch(&self) -> ChainEpoch {
        ChainEpoch(self.chain_epoch)
    }

    /// Attaches a per-chain `(ChainId, ChainEpoch)` scope for pre-payload header validation.
    #[inline]
    pub const fn with_chain_scope(
        mut self,
        chain_id: ChainId,
        chain_epoch: ChainEpoch,
        is_read: bool,
    ) -> Self {
        self.flags |= WIRE_FLAG_HAS_CHAIN_EPOCH;
        if is_read {
            self.flags |= WIRE_FLAG_READ_COMPAT_EPOCH;
        } else {
            self.flags &= !WIRE_FLAG_READ_COMPAT_EPOCH;
        }
        self.chain_epoch = chain_epoch.0;
        self.reserved = (self.reserved & 0xFFFF_FFFF_0000_0000) | (chain_id.0 as u64);
        self
    }

    /// Returns the scoped [`ChainId`] if `WIRE_FLAG_HAS_CHAIN_EPOCH` is set on this header.
    #[inline]
    pub const fn chain_id(&self) -> Option<ChainId> {
        if (self.flags & WIRE_FLAG_HAS_CHAIN_EPOCH) == 0 {
            None
        } else {
            Some(ChainId((self.reserved & 0xFFFF_FFFF) as u32))
        }
    }

    /// Attaches a Multi-Raft [`HomeShardId`] in the upper 32 bits of `reserved` for O(1) `Ns*` routing.
    #[inline]
    pub const fn with_target_shard(mut self, shard: HomeShardId) -> Self {
        self.flags |= WIRE_FLAG_HAS_TARGET_SHARD;
        self.reserved = (self.reserved & 0x0000_0000_FFFF_FFFF) | ((shard.0 as u64) << 32);
        self
    }

    /// Returns the explicit [`HomeShardId`] carried in this frame header, if set.
    #[inline]
    pub const fn target_shard(&self) -> Option<HomeShardId> {
        if (self.flags & WIRE_FLAG_HAS_TARGET_SHARD) == 0 {
            None
        } else {
            Some(HomeShardId(((self.reserved >> 32) & 0xFFFF) as u16))
        }
    }

    /// Returns `true` if this frame is a response frame (`WIRE_FLAG_IS_RESPONSE`).
    #[inline]
    pub const fn is_response(&self) -> bool {
        (self.flags & WIRE_FLAG_IS_RESPONSE) != 0
    }

    /// Returns `true` if this frame carries a serialized `WireRpcError` (`WIRE_FLAG_IS_ERROR`).
    #[inline]
    pub const fn is_error(&self) -> bool {
        (self.flags & WIRE_FLAG_IS_ERROR) != 0
    }

    /// Returns `true` if this frame carries a read-compatible chain epoch check.
    #[inline]
    pub const fn is_read_compat_epoch(&self) -> bool {
        (self.flags & WIRE_FLAG_READ_COMPAT_EPOCH) != 0
    }

    /// Returns `true` if this request is mutating and eligible for server-side dedup caching.
    #[inline]
    pub const fn is_mutating(&self) -> bool {
        (self.flags & WIRE_FLAG_MUTATING) != 0
    }

    /// Returns the prior issued [`ChunkVersion`] (`prev_chunk_v`) carried in this frame header.
    #[inline]
    pub const fn prev_chunk_version(&self) -> ChunkVersion {
        ChunkVersion {
            epoch: ChainEpoch(self.prev_chunk_epoch),
            seq: SliceSeq(self.prev_chunk_seq),
        }
    }

    /// Extracts the security-relevant routing and fencing header fields bound into
    /// control-plane `HMAC-SHA256` request and response authenticators.
    #[inline]
    pub const fn auth_context(&self) -> RpcAuthHeaderContext {
        RpcAuthHeaderContext {
            bound_flags: self.flags & !AUTH_UNBOUND_WIRE_FLAGS_MASK,
            chain_epoch: self.chain_epoch,
            prev_chunk_epoch: self.prev_chunk_epoch,
            prev_chunk_seq: self.prev_chunk_seq,
            trailer_len: self.trailer_len,
            reserved: self.reserved,
        }
    }

    /// Zero-allocation encode into a `64 B` array, stamping the Castagnoli `CRC32C`.
    pub fn encode_into(&self, out: &mut [u8; Self::ENCODED_LEN]) {
        out[0..4].copy_from_slice(&self.magic.to_le_bytes());
        out[4..8].fill(0);
        out[8..10].copy_from_slice(&self.version.to_le_bytes());
        out[10..12].copy_from_slice(&self.op_code.to_le_bytes());
        out[12..16].copy_from_slice(&self.flags.to_le_bytes());
        out[16..24].copy_from_slice(&self.request_id.to_le_bytes());
        out[24..32].copy_from_slice(&self.chain_epoch.to_le_bytes());
        out[32..40].copy_from_slice(&self.prev_chunk_epoch.to_le_bytes());
        out[40..48].copy_from_slice(&self.prev_chunk_seq.to_le_bytes());
        out[48..52].copy_from_slice(&self.payload_len.to_le_bytes());
        out[52..56].copy_from_slice(&self.trailer_len.to_le_bytes());
        out[56..64].copy_from_slice(&self.reserved.to_le_bytes());
        let crc = crc32c::crc32c(out);
        out[4..8].copy_from_slice(&crc.to_le_bytes());
    }

    /// Zero-allocation decode from a `64 B` array, verifying magic, version, and `CRC32C`.
    pub fn decode_from(raw: &[u8; Self::ENCODED_LEN]) -> Result<Self> {
        let magic = u32::from_le_bytes(raw[0..4].try_into().expect("len 4"));
        if magic != WIRE_FRAME_MAGIC {
            return Err(ZulufsError::Codec(format!(
                "invalid WireFrameHeader magic: expected {WIRE_FRAME_MAGIC:#010x}, got {magic:#010x}"
            )));
        }
        let expected_crc = u32::from_le_bytes(raw[4..8].try_into().expect("len 4"));
        let mut scratch = *raw;
        scratch[4..8].fill(0);
        let actual_crc = crc32c::crc32c(&scratch);
        if actual_crc != expected_crc {
            return Err(ZulufsError::ChecksumMismatch {
                expected: expected_crc,
                actual: actual_crc,
                block_index: u32::MAX,
            });
        }
        let version = u16::from_le_bytes(raw[8..10].try_into().expect("len 2"));
        if version != WIRE_FRAME_VERSION {
            return Err(ZulufsError::Codec(format!(
                "unsupported WireFrameHeader version {version}"
            )));
        }
        Ok(Self {
            magic,
            header_crc32c: expected_crc,
            version,
            op_code: u16::from_le_bytes(raw[10..12].try_into().expect("len 2")),
            flags: u32::from_le_bytes(raw[12..16].try_into().expect("len 4")),
            request_id: u64::from_le_bytes(raw[16..24].try_into().expect("len 8")),
            chain_epoch: u64::from_le_bytes(raw[24..32].try_into().expect("len 8")),
            prev_chunk_epoch: u64::from_le_bytes(raw[32..40].try_into().expect("len 8")),
            prev_chunk_seq: u64::from_le_bytes(raw[40..48].try_into().expect("len 8")),
            payload_len: u32::from_le_bytes(raw[48..52].try_into().expect("len 4")),
            trailer_len: u32::from_le_bytes(raw[52..56].try_into().expect("len 4")),
            reserved: u64::from_le_bytes(raw[56..64].try_into().expect("len 8")),
        })
    }
}

/// Exact `16 B` one-sided RDMA memory window descriptor issued by a client or upstream chain peer.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub struct RmaWindowDesc {
    pub iova: u64,
    pub rkey: u32,
    pub len: u32,
}

const _: () = assert!(std::mem::size_of::<RmaWindowDesc>() == 16);

impl RmaWindowDesc {
    /// Exact encoded byte length (`16 B`).
    pub const ENCODED_LEN: usize = 16;

    /// Encodes into a 16-byte little-endian array.
    #[inline]
    pub fn encode_into(&self, out: &mut [u8; Self::ENCODED_LEN]) {
        out[0..8].copy_from_slice(&self.iova.to_le_bytes());
        out[8..12].copy_from_slice(&self.rkey.to_le_bytes());
        out[12..16].copy_from_slice(&self.len.to_le_bytes());
    }

    /// Decodes from a 16-byte little-endian array.
    #[inline]
    pub fn decode_from(raw: &[u8; Self::ENCODED_LEN]) -> Self {
        Self {
            iova: u64::from_le_bytes(raw[0..8].try_into().expect("len 8")),
            rkey: u32::from_le_bytes(raw[8..12].try_into().expect("len 4")),
            len: u32::from_le_bytes(raw[12..16].try_into().expect("len 4")),
        }
    }
}

/// Physical storage tier of a local chunk or KVCache entry.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum SlotTier {
    #[default]
    Empty = 0,
    TinyKv = 1,
    SubSlot256K = 2,
    Medium2M = 3,
    Large64M = 4,
    EphemeralFifo4K = 5,
}

impl TryFrom<u8> for SlotTier {
    type Error = ZulufsError;

    fn try_from(value: u8) -> Result<Self> {
        match value {
            0 => Ok(Self::Empty),
            1 => Ok(Self::TinyKv),
            2 => Ok(Self::SubSlot256K),
            3 => Ok(Self::Medium2M),
            4 => Ok(Self::Large64M),
            5 => Ok(Self::EphemeralFifo4K),
            other => Err(ZulufsError::Codec(format!("unknown SlotTier tag {other}"))),
        }
    }
}

/// Durability segregation role of a `16 GiB` `ChunkEngine` segment.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum SegmentRole {
    #[default]
    Durable = 0,
    Ephemeral = 1,
}

impl TryFrom<u8> for SegmentRole {
    type Error = ZulufsError;

    fn try_from(value: u8) -> Result<Self> {
        match value {
            0 => Ok(Self::Durable),
            1 => Ok(Self::Ephemeral),
            other => Err(ZulufsError::Codec(format!(
                "unknown SegmentRole tag {other}"
            ))),
        }
    }
}

/// Physical slot coordinate (`12 B` compact encoding, fits inline inside [`LocalChunkMeta`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub struct PhysicalSlotAddr {
    pub slice_id: SliceId,
    pub segment_id: u16,
    pub unit_index: u32,
    pub byte_offset_in_unit: u32,
}

impl PhysicalSlotAddr {
    /// Exact compact binary encoding length (`12 B`).
    pub const ENCODED_LEN: usize = 12;

    /// Encodes into a compact 12-byte little-endian array.
    #[inline]
    pub fn to_bytes(self) -> [u8; Self::ENCODED_LEN] {
        let mut out = [0u8; Self::ENCODED_LEN];
        out[0] = self.slice_id.0;
        out[1] = 0; // reserved
        out[2..4].copy_from_slice(&self.segment_id.to_le_bytes());
        out[4..8].copy_from_slice(&self.unit_index.to_le_bytes());
        out[8..12].copy_from_slice(&self.byte_offset_in_unit.to_le_bytes());
        out
    }

    /// Decodes from a 12-byte little-endian array.
    #[inline]
    pub fn from_bytes(raw: &[u8; Self::ENCODED_LEN]) -> Self {
        Self {
            slice_id: SliceId(raw[0]),
            segment_id: u16::from_le_bytes(raw[2..4].try_into().expect("len 2")),
            unit_index: u32::from_le_bytes(raw[4..8].try_into().expect("len 4")),
            byte_offset_in_unit: u32::from_le_bytes(raw[8..12].try_into().expect("len 4")),
        }
    }
}

/// Exact `6 B` contiguous run of `2 MiB` Medium Slots inside one `16 GiB` segment.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub struct ExtentRun {
    pub segment_id: u16,
    pub start_2m_unit: u16,
    pub start_subblock: u8,
    pub subblock_count: u8,
}

const _: () = assert!(std::mem::size_of::<ExtentRun>() == 6);

impl ExtentRun {
    /// Exact binary encoding length (`6 B`).
    pub const ENCODED_LEN: usize = 6;

    /// Encodes into a 6-byte little-endian array.
    #[inline]
    pub fn to_bytes(self) -> [u8; Self::ENCODED_LEN] {
        let mut out = [0u8; Self::ENCODED_LEN];
        out[0..2].copy_from_slice(&self.segment_id.to_le_bytes());
        out[2..4].copy_from_slice(&self.start_2m_unit.to_le_bytes());
        out[4] = self.start_subblock;
        out[5] = self.subblock_count;
        out
    }

    /// Decodes from a 6-byte little-endian array.
    #[inline]
    pub fn from_bytes(raw: &[u8; Self::ENCODED_LEN]) -> Self {
        Self {
            segment_id: u16::from_le_bytes(raw[0..2].try_into().expect("len 2")),
            start_2m_unit: u16::from_le_bytes(raw[2..4].try_into().expect("len 2")),
            start_subblock: raw[4],
            subblock_count: raw[5],
        }
    }
}

/// Optional trailer describing active `Dirty` CoW shadow allocations for modified sub-blocks/sub-slots.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShadowSlotDesc {
    pub shadow_tier: SlotTier,
    pub shadow_subblock_mask: u32,
    pub shadow_logical_byte_len: u32,
    pub shadow_truncate_seq: u32,
    pub shadow_single_addr: Option<PhysicalSlotAddr>,
    pub shadow_extent_runs: Vec<ExtentRun>,
}

impl ShadowSlotDesc {
    /// Appends binary encoding into `out`.
    pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
        if self.shadow_extent_runs.len() > SUBBLOCKS_PER_CHUNK {
            return Err(ZulufsError::InvalidArgument(format!(
                "ShadowSlotDesc cannot hold more than {SUBBLOCKS_PER_CHUNK} extent runs"
            )));
        }
        out.push(self.shadow_tier as u8);
        let flags = u8::from(self.shadow_single_addr.is_some());
        out.push(flags);
        out.push(self.shadow_extent_runs.len() as u8);
        out.push(0); // reserved
        out.extend_from_slice(&self.shadow_subblock_mask.to_le_bytes());
        out.extend_from_slice(&self.shadow_logical_byte_len.to_le_bytes());
        out.extend_from_slice(&self.shadow_truncate_seq.to_le_bytes());
        if let Some(addr) = self.shadow_single_addr {
            out.extend_from_slice(&addr.to_bytes());
        }
        for run in &self.shadow_extent_runs {
            out.extend_from_slice(&run.to_bytes());
        }
        Ok(())
    }

    /// Decodes from `bytes`, returning `(desc, bytes_consumed)`.
    pub fn decode_prefix(bytes: &[u8]) -> Result<(Self, usize)> {
        if bytes.len() < 16 {
            return Err(ZulufsError::Codec(
                "truncated ShadowSlotDesc header".to_owned(),
            ));
        }
        let shadow_tier = SlotTier::try_from(bytes[0])?;
        let has_single_addr = (bytes[1] & 1) != 0;
        let run_count = bytes[2] as usize;
        if run_count > SUBBLOCKS_PER_CHUNK {
            return Err(ZulufsError::Codec(format!(
                "ShadowSlotDesc run count {run_count} exceeds {SUBBLOCKS_PER_CHUNK}"
            )));
        }
        let shadow_subblock_mask = u32::from_le_bytes(bytes[4..8].try_into().expect("len 4"));
        let shadow_logical_byte_len = u32::from_le_bytes(bytes[8..12].try_into().expect("len 4"));
        let shadow_truncate_seq = u32::from_le_bytes(bytes[12..16].try_into().expect("len 4"));
        let mut cursor = 16;
        let shadow_single_addr = if has_single_addr {
            let slice = bytes
                .get(cursor..cursor + PhysicalSlotAddr::ENCODED_LEN)
                .ok_or_else(|| {
                    ZulufsError::Codec("truncated ShadowSlotDesc single_addr".to_owned())
                })?;
            cursor += PhysicalSlotAddr::ENCODED_LEN;
            Some(PhysicalSlotAddr::from_bytes(
                slice.try_into().expect("len 12"),
            ))
        } else {
            None
        };

        let runs_bytes = run_count * ExtentRun::ENCODED_LEN;
        let runs_slice = bytes
            .get(cursor..cursor + runs_bytes)
            .ok_or_else(|| ZulufsError::Codec("truncated ShadowSlotDesc extent runs".to_owned()))?;
        cursor += runs_bytes;

        let mut shadow_extent_runs = Vec::with_capacity(run_count);
        for chunk in runs_slice.as_chunks::<{ ExtentRun::ENCODED_LEN }>().0 {
            shadow_extent_runs.push(ExtentRun::from_bytes(chunk));
        }

        Ok((
            Self {
                shadow_tier,
                shadow_subblock_mask,
                shadow_logical_byte_len,
                shadow_truncate_seq,
                shadow_single_addr,
                shadow_extent_runs,
            },
            cursor,
        ))
    }
}

/// Storage-local chunk index stored in `chunk_meta` Column Family.
///
/// Uses an **exact `64 B` fast-path encoding** whenever `extent_runs.len() <= 2` and
/// `shadow_desc.is_none()`, appending optional inline `ExtentRun` (`3..=32`) and `ShadowSlotDesc`
/// trailers inside the same KV value when needed.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct LocalChunkMeta {
    pub committed_version: ChunkVersion,
    pub dirty_version: ChunkVersion,
    pub logical_byte_len: u32,
    pub truncate_seq: u32,
    pub subblock_valid_bitmap: u32,
    pub dirty_subblock_mask: u32,
    pub tier: SlotTier,
    pub state_flags: u8,
    pub slice_id: u8,
    pub extent_runs: Vec<ExtentRun>,
    pub single_slot_addr: Option<PhysicalSlotAddr>,
    pub shadow_desc: Option<ShadowSlotDesc>,
}

const INLINE_META_HAS_SHADOW_BIT: u8 = 1 << 7;
const INLINE_META_HAS_SINGLE_ADDR_BIT: u8 = 1 << 6;
const INLINE_META_RUN_COUNT_MASK: u8 = 0x3F;

impl LocalChunkMeta {
    /// Returns the typed [`SliceId`].
    #[inline]
    pub const fn slice(&self) -> SliceId {
        SliceId(self.slice_id)
    }

    /// Validates internal tier/slot invariants before serialization.
    pub fn validate(&self) -> Result<()> {
        if self.extent_runs.len() > SUBBLOCKS_PER_CHUNK {
            return Err(ZulufsError::InvalidArgument(format!(
                "LocalChunkMeta cannot contain more than {SUBBLOCKS_PER_CHUNK} extent runs, got {}",
                self.extent_runs.len()
            )));
        }
        if self.tier == SlotTier::Medium2M {
            if self.single_slot_addr.is_some() {
                return Err(ZulufsError::InvalidArgument(
                    "Medium2M LocalChunkMeta uses extent_runs, not single_slot_addr".to_owned(),
                ));
            }
        } else if !self.extent_runs.is_empty() {
            return Err(ZulufsError::InvalidArgument(format!(
                "{:?} LocalChunkMeta cannot carry Medium2M extent_runs",
                self.tier
            )));
        }
        Ok(())
    }

    /// Encodes into `64 B` on the fast path (`<= 2` runs and no shadow trailer), plus optional
    /// inline trailers in the same KV value.
    pub fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let extra_runs = self.extent_runs.len().saturating_sub(2);
        let mut out = Vec::with_capacity(
            LOCAL_CHUNK_META_FAST_PATH_LEN + extra_runs * ExtentRun::ENCODED_LEN,
        );

        let mut base = [0u8; LOCAL_CHUNK_META_FAST_PATH_LEN];
        base[0..16].copy_from_slice(&self.committed_version.to_be_bytes());
        base[16..32].copy_from_slice(&self.dirty_version.to_be_bytes());
        base[32..36].copy_from_slice(&self.logical_byte_len.to_le_bytes());
        base[36..40].copy_from_slice(&self.truncate_seq.to_le_bytes());
        base[40..44].copy_from_slice(&self.subblock_valid_bitmap.to_le_bytes());
        base[44..48].copy_from_slice(&self.dirty_subblock_mask.to_le_bytes());
        base[48] = self.tier as u8;
        base[49] = self.state_flags;
        base[50] = self.slice_id;

        let mut inline_meta = (self.extent_runs.len() as u8) & INLINE_META_RUN_COUNT_MASK;
        if self.shadow_desc.is_some() {
            inline_meta |= INLINE_META_HAS_SHADOW_BIT;
        }
        if self.single_slot_addr.is_some() {
            inline_meta |= INLINE_META_HAS_SINGLE_ADDR_BIT;
        }
        base[51] = inline_meta;

        if self.tier == SlotTier::Medium2M {
            if let Some(run0) = self.extent_runs.first() {
                base[52..58].copy_from_slice(&run0.to_bytes());
            }
            if let Some(run1) = self.extent_runs.get(1) {
                base[58..64].copy_from_slice(&run1.to_bytes());
            }
        } else if let Some(addr) = self.single_slot_addr {
            base[52..64].copy_from_slice(&addr.to_bytes());
        }

        out.extend_from_slice(&base);

        for run in self.extent_runs.iter().skip(2) {
            out.extend_from_slice(&run.to_bytes());
        }
        if let Some(shadow) = &self.shadow_desc {
            shadow.encode_into(&mut out)?;
        }

        Ok(out)
    }

    /// Decodes a [`LocalChunkMeta`] from its fast-path base header and any inline trailers.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < LOCAL_CHUNK_META_FAST_PATH_LEN {
            return Err(ZulufsError::Codec(format!(
                "LocalChunkMeta truncated: expected >= {LOCAL_CHUNK_META_FAST_PATH_LEN} B, got {}",
                bytes.len()
            )));
        }
        let committed_version = ChunkVersion::from_be_bytes(bytes[0..16].try_into().expect("16"));
        let dirty_version = ChunkVersion::from_be_bytes(bytes[16..32].try_into().expect("16"));
        let logical_byte_len = u32::from_le_bytes(bytes[32..36].try_into().expect("4"));
        let truncate_seq = u32::from_le_bytes(bytes[36..40].try_into().expect("4"));
        let subblock_valid_bitmap = u32::from_le_bytes(bytes[40..44].try_into().expect("4"));
        let dirty_subblock_mask = u32::from_le_bytes(bytes[44..48].try_into().expect("4"));
        let tier = SlotTier::try_from(bytes[48])?;
        let state_flags = bytes[49];
        let slice_id = bytes[50];
        let inline_meta = bytes[51];

        let run_count = (inline_meta & INLINE_META_RUN_COUNT_MASK) as usize;
        let has_single_addr = (inline_meta & INLINE_META_HAS_SINGLE_ADDR_BIT) != 0;
        let has_shadow = (inline_meta & INLINE_META_HAS_SHADOW_BIT) != 0;

        if run_count > SUBBLOCKS_PER_CHUNK {
            return Err(ZulufsError::Codec(format!(
                "LocalChunkMeta run_count {run_count} exceeds {SUBBLOCKS_PER_CHUNK}"
            )));
        }

        let mut cursor = LOCAL_CHUNK_META_FAST_PATH_LEN;
        let mut extent_runs = Vec::with_capacity(run_count);
        if tier == SlotTier::Medium2M && has_single_addr {
            return Err(ZulufsError::Codec(
                "LocalChunkMeta Medium2M cannot set has_single_addr".to_owned(),
            ));
        }
        if tier != SlotTier::Medium2M && run_count > 0 {
            return Err(ZulufsError::Codec(format!(
                "LocalChunkMeta tier {tier:?} cannot carry {run_count} extent_runs"
            )));
        }
        let single_slot_addr = if tier == SlotTier::Medium2M {
            if run_count >= 1 {
                extent_runs.push(ExtentRun::from_bytes(bytes[52..58].try_into().expect("6")));
            }
            if run_count >= 2 {
                extent_runs.push(ExtentRun::from_bytes(bytes[58..64].try_into().expect("6")));
            }
            let extra_runs = run_count.saturating_sub(2);
            let extra_bytes = extra_runs * ExtentRun::ENCODED_LEN;
            let extra_slice = bytes.get(cursor..cursor + extra_bytes).ok_or_else(|| {
                ZulufsError::Codec("truncated LocalChunkMeta extent_runs trailer".to_owned())
            })?;
            cursor += extra_bytes;
            for chunk in extra_slice.as_chunks::<{ ExtentRun::ENCODED_LEN }>().0 {
                extent_runs.push(ExtentRun::from_bytes(chunk));
            }
            None
        } else if has_single_addr {
            Some(PhysicalSlotAddr::from_bytes(
                bytes[52..64].try_into().expect("12"),
            ))
        } else {
            None
        };

        let shadow_desc = if has_shadow {
            let (desc, consumed) = ShadowSlotDesc::decode_prefix(&bytes[cursor..])?;
            cursor += consumed;
            Some(desc)
        } else {
            None
        };

        if cursor != bytes.len() {
            return Err(ZulufsError::Codec(format!(
                "LocalChunkMeta trailing bytes: consumed {cursor}, total {}",
                bytes.len()
            )));
        }

        let meta = Self {
            committed_version,
            dirty_version,
            logical_byte_len,
            truncate_seq,
            subblock_valid_bitmap,
            dirty_subblock_mask,
            tier,
            state_flags,
            slice_id,
            extent_runs,
            single_slot_addr,
            shadow_desc,
        };
        meta.validate()?;
        Ok(meta)
    }
}

/// Lock-free atomic counter tracking active outbound hardware DMA read pins (`DMA Read Lease`).
#[derive(Debug, Default)]
pub struct ChunkDmaPinCounter {
    active_dma_pins: AtomicU32,
}

impl ChunkDmaPinCounter {
    /// Creates a counter initialized to zero active pins.
    #[inline]
    pub const fn new() -> Self {
        Self {
            active_dma_pins: AtomicU32::new(0),
        }
    }

    /// Returns the current number of active in-flight DMA pins.
    #[inline]
    pub fn active_pins(&self) -> u32 {
        self.active_dma_pins.load(Ordering::Acquire)
    }

    /// Exposes the raw atomic reference for callers sharing pin counters directly.
    #[inline]
    pub const fn as_atomic(&self) -> &AtomicU32 {
        &self.active_dma_pins
    }
}

/// Default daemon-configured maximum `ttl_ms` ceiling for ephemeral `Chunk KV` entries (`24 h`).
pub const DEFAULT_CHUNK_KV_MAX_TTL_MS: u64 = 24 * 60 * 60 * 1_000;

static MONOTONIC_CLOCK_ORIGIN: OnceLock<Instant> = OnceLock::new();

/// Returns a strictly positive (`>= 1`) monotonic timestamp in milliseconds since first call.
///
/// Immune to NTP / wall-clock jumps and shared across `Tier0DramRing` and NVMe ephemeral spill
/// metadata (`EphemeralEntryMeta`), which are always wiped in `O(1)` on daemon restart.
#[inline]
pub fn monotonic_now_ms() -> u64 {
    let origin = MONOTONIC_CLOCK_ORIGIN.get_or_init(Instant::now);
    (origin.elapsed().as_millis() as u64).saturating_add(1)
}

/// Returns `true` iff an ephemeral entry with `expires_at_ms` (`0` = no expiry) has expired at
/// `now_ms` (`now > expires_at`).
#[inline]
pub const fn is_ephemeral_expired(expires_at_ms: u64, now_ms: u64) -> bool {
    expires_at_ms != 0 && now_ms > expires_at_ms
}
