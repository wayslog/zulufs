//! Core Layer 1 (`KvEngine`) and Layer 2 (`DirIndexStore`) traits, column family policies,
//! bitmap-only `RmwOp` delta codecs (`SliceSegMeta` / `PurgedInodeBitmap`), and
//! `KvCompactionFilter` abstractions.

use std::future::Future;
use std::ops::RangeInclusive;
use std::sync::Arc;

use bytes::Bytes;
use parking_lot::RwLock;
use roaring::RoaringTreemap;
use serde::{Deserialize, Serialize};
pub use zulufs_common::CfId;
use zulufs_common::{ChunkId, DirCursor, DirEntry, InodeId, Result, SegmentRole, ZulufsError};

use crate::snapshot::SnapshotRecord;

/// Automatic full-value `Put` base-checkpoint interval for bitmap-only `rmw` keys (ADR-0001).
pub const DEFAULT_MERGE_CHECKPOINT_INTERVAL: u32 = 4096;

/// Default 1-byte key tag prefixing sparse `ChunkStripe` override rows (`[tag_1b][inode_id_be8][chunk_idx_be4]`).
pub const CHUNK_STRIPE_KEY_TAG: u8 = b'S';

/// Number of `64 MiB` Large Slot bits per `16 GiB` segment (`16 GiB / 64 MiB = 256`).
pub const SLICE_SEG_BITS_64M: u32 = 256;
/// Number of `2 MiB` Medium Slot bits per `16 GiB` segment (`16 GiB / 2 MiB = 8,192`).
pub const SLICE_SEG_BITS_2M: u32 = 8_192;
/// Number of `256 KiB` sub-slot bits per `16 GiB` segment (`16 GiB / 256 KiB = 65,536`).
pub const SLICE_SEG_BITS_256K: u32 = 65_536;

/// Leading tag byte for a compact list-encoded [`PurgedInodeDelta`].
pub(crate) const PURGED_INODE_LIST_TAG: u8 = 0x50;
/// Leading tag byte for a `RoaringTreemap`-encoded [`PurgedInodeDelta`].
pub(crate) const PURGED_INODE_TREEMAP_TAG: u8 = 0x51;

/// Logical column family access pattern.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum CfKind {
    /// Fixed-length deterministic point lookups (`chunk_meta`, `tiny_kv`, `g{gid}_raft`, `g{gid}_state`).
    #[default]
    PointKv,
    /// Directory entry hash-range index (`g{gid}_dir`) with fixed 8-byte `parent_ino_be8` prefix extractor.
    DirIndex,
}

/// Write-ahead-log durability policy for a column family.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum WalPolicy {
    /// Persists writes into the drive's shared RocksDB WAL.
    #[default]
    Syncable,
    /// Bypasses WAL (`WriteOptions::disable_wal(true)`) for soft-state ephemeral metadata.
    BypassWal,
}

/// Block-cache isolation and pinning tier for a column family.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum CachePrio {
    /// High-priority metadata cache with L0 filter/index pinning (`chunk_meta`, `g{gid}_state`, `g{gid}_dir`).
    #[default]
    HighPinMeta,
    /// Isolated payload cache preventing small-file churn (`tiny_kv`) from evicting hot metadata.
    IsolatedPayload,
}

/// Per-column-family storage policy passed to [`KvEngine::create_cf`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub struct CfOptions {
    pub kind: CfKind,
    pub wal_policy: WalPolicy,
    pub cache_priority: CachePrio,
    pub ttl_fast_drop: bool,
}

impl CfOptions {
    /// Preset for high-priority durable point metadata (`chunk_meta`, `g{gid}_state`, `g{gid}_raft`).
    pub const fn point_meta() -> Self {
        Self {
            kind: CfKind::PointKv,
            wal_policy: WalPolicy::Syncable,
            cache_priority: CachePrio::HighPinMeta,
            ttl_fast_drop: false,
        }
    }

    /// Preset for directory hash-range indexes (`g{gid}_dir`).
    pub const fn dir_index() -> Self {
        Self {
            kind: CfKind::DirIndex,
            wal_policy: WalPolicy::Syncable,
            cache_priority: CachePrio::HighPinMeta,
            ttl_fast_drop: false,
        }
    }

    /// Preset for isolated `TinyKV` (`<= 64 KiB`) sealed small-file payloads (`tiny_kv`).
    pub const fn isolated_payload() -> Self {
        Self {
            kind: CfKind::PointKv,
            wal_policy: WalPolicy::Syncable,
            cache_priority: CachePrio::IsolatedPayload,
            ttl_fast_drop: false,
        }
    }

    /// Preset for ephemeral WAL-bypass metadata (`ephemeral_meta`).
    pub const fn ephemeral() -> Self {
        Self {
            kind: CfKind::PointKv,
            wal_policy: WalPolicy::BypassWal,
            cache_priority: CachePrio::IsolatedPayload,
            ttl_fast_drop: true,
        }
    }
}

/// Strictly scoped, bitmap-only idempotent read-modify-write operations (ADR-0001).
///
/// Hot point records (`LocalChunkMeta`, `InodeAttr`, `DirectoryPartition`) MUST always use
/// full-value `put` to preserve `MemTable` `O(1)` short-circuiting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RmwOp {
    /// One or more exact `12-Byte` [`SliceSegMetaDelta`] operations targeting a [`SliceSegMeta`] value.
    SliceSegMetaDelta,
    /// Encoded [`PurgedInodeDelta`] inserting 64-bit [`InodeId`]s into a `PurgedInodeBitmap` (`RoaringTreemap`).
    PurgedInodeDelta,
}

/// Exact `12-Byte` idempotent delta operation for [`SliceSegMeta`].
///
/// Wire/on-disk layout (`12 B` fixed): `[op_tag: u8 (1..=8)][reserved: 3 B][arg_le: u64]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SliceSegMetaDelta {
    SetBit256K(u32),
    ClearBit256K(u32),
    SetBit2M(u32),
    ClearBit2M(u32),
    SetBit64M(u32),
    ClearBit64M(u32),
    AdvanceZeroFrontier(u64),
    SetSegmentRole(SegmentRole),
}

impl SliceSegMetaDelta {
    /// Exact encoded byte length of a single delta (`12 B`).
    pub const ENCODED_LEN: usize = 12;

    const TAG_SET_256K: u8 = 1;
    const TAG_CLEAR_256K: u8 = 2;
    const TAG_SET_2M: u8 = 3;
    const TAG_CLEAR_2M: u8 = 4;
    const TAG_SET_64M: u8 = 5;
    const TAG_CLEAR_64M: u8 = 6;
    const TAG_ADVANCE_ZERO_FRONTIER: u8 = 7;
    const TAG_SET_SEGMENT_ROLE: u8 = 8;

    /// Returns `true` if `tag` belongs to the [`SliceSegMetaDelta`] tag namespace (`1..=8`).
    #[inline]
    pub const fn is_valid_tag(tag: u8) -> bool {
        tag >= Self::TAG_SET_256K && tag <= Self::TAG_SET_SEGMENT_ROLE
    }

    /// Validates bit bounds for this delta.
    pub fn validate(self) -> Result<()> {
        match self {
            Self::SetBit256K(bit) | Self::ClearBit256K(bit) if bit >= SLICE_SEG_BITS_256K => {
                Err(ZulufsError::InvalidArgument(format!(
                    "256K bit index {bit} out of range 0..{SLICE_SEG_BITS_256K}"
                )))
            }
            Self::SetBit2M(bit) | Self::ClearBit2M(bit) if bit >= SLICE_SEG_BITS_2M => {
                Err(ZulufsError::InvalidArgument(format!(
                    "2M bit index {bit} out of range 0..{SLICE_SEG_BITS_2M}"
                )))
            }
            Self::SetBit64M(bit) | Self::ClearBit64M(bit) if bit >= SLICE_SEG_BITS_64M => {
                Err(ZulufsError::InvalidArgument(format!(
                    "64M bit index {bit} out of range 0..{SLICE_SEG_BITS_64M}"
                )))
            }
            _ => Ok(()),
        }
    }

    /// Encodes into an exact `12-Byte` little-endian array.
    pub fn encode(self) -> [u8; Self::ENCODED_LEN] {
        let (tag, arg) = match self {
            Self::SetBit256K(bit) => (Self::TAG_SET_256K, u64::from(bit)),
            Self::ClearBit256K(bit) => (Self::TAG_CLEAR_256K, u64::from(bit)),
            Self::SetBit2M(bit) => (Self::TAG_SET_2M, u64::from(bit)),
            Self::ClearBit2M(bit) => (Self::TAG_CLEAR_2M, u64::from(bit)),
            Self::SetBit64M(bit) => (Self::TAG_SET_64M, u64::from(bit)),
            Self::ClearBit64M(bit) => (Self::TAG_CLEAR_64M, u64::from(bit)),
            Self::AdvanceZeroFrontier(frontier) => (Self::TAG_ADVANCE_ZERO_FRONTIER, frontier),
            Self::SetSegmentRole(role) => (Self::TAG_SET_SEGMENT_ROLE, u64::from(role as u8)),
        };
        let mut out = [0u8; Self::ENCODED_LEN];
        out[0] = tag;
        out[4..12].copy_from_slice(&arg.to_le_bytes());
        out
    }

    /// Decodes a single `12-Byte` delta, validating tag, reserved bytes, and bit bounds.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != Self::ENCODED_LEN {
            return Err(ZulufsError::Codec(format!(
                "SliceSegMetaDelta expects {} bytes, got {}",
                Self::ENCODED_LEN,
                bytes.len()
            )));
        }
        let tag = bytes[0];
        let arg = u64::from_le_bytes(bytes[4..12].try_into().expect("len 8"));
        let delta =
            match tag {
                Self::TAG_SET_256K => Self::SetBit256K(u32::try_from(arg).map_err(|_| {
                    ZulufsError::Codec(format!("256K bit index {arg} overflows u32"))
                })?),
                Self::TAG_CLEAR_256K => Self::ClearBit256K(u32::try_from(arg).map_err(|_| {
                    ZulufsError::Codec(format!("256K bit index {arg} overflows u32"))
                })?),
                Self::TAG_SET_2M => Self::SetBit2M(u32::try_from(arg).map_err(|_| {
                    ZulufsError::Codec(format!("2M bit index {arg} overflows u32"))
                })?),
                Self::TAG_CLEAR_2M => Self::ClearBit2M(u32::try_from(arg).map_err(|_| {
                    ZulufsError::Codec(format!("2M bit index {arg} overflows u32"))
                })?),
                Self::TAG_SET_64M => Self::SetBit64M(u32::try_from(arg).map_err(|_| {
                    ZulufsError::Codec(format!("64M bit index {arg} overflows u32"))
                })?),
                Self::TAG_CLEAR_64M => Self::ClearBit64M(u32::try_from(arg).map_err(|_| {
                    ZulufsError::Codec(format!("64M bit index {arg} overflows u32"))
                })?),
                Self::TAG_ADVANCE_ZERO_FRONTIER => Self::AdvanceZeroFrontier(arg),
                Self::TAG_SET_SEGMENT_ROLE => {
                    let role_u8 = u8::try_from(arg).map_err(|_| {
                        ZulufsError::Codec(format!("SegmentRole tag {arg} overflows u8"))
                    })?;
                    Self::SetSegmentRole(SegmentRole::try_from(role_u8)?)
                }
                other => {
                    return Err(ZulufsError::Codec(format!(
                        "unknown SliceSegMetaDelta tag {other}"
                    )));
                }
            };
        delta.validate()?;
        Ok(delta)
    }

    /// Decodes a packed sequence of one or more `12-Byte` deltas (as produced by `PartialMergeMulti`).
    pub fn decode_packed(bytes: &[u8]) -> Result<Vec<Self>> {
        if bytes.is_empty() || !bytes.len().is_multiple_of(Self::ENCODED_LEN) {
            return Err(ZulufsError::Codec(format!(
                "packed SliceSegMetaDelta operand length {} must be a non-zero multiple of {}",
                bytes.len(),
                Self::ENCODED_LEN
            )));
        }
        let mut out = Vec::with_capacity(bytes.len() / Self::ENCODED_LEN);
        for chunk in bytes.as_chunks::<{ Self::ENCODED_LEN }>().0 {
            out.push(Self::decode(chunk)?);
        }
        Ok(out)
    }
}

/// Per-segment persisted slot allocation bitmaps and pre-zeroing frontier (ADR-0002).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SliceSegMeta {
    pub segment_id: u32,
    pub role: SegmentRole,
    pub zero_warmed_frontier: u64,
    pub bitmap_64m: [u64; 4],
    pub bitmap_2m: [u64; 128],
    pub bitmap_256k: [u64; 1024],
}

impl Default for SliceSegMeta {
    fn default() -> Self {
        Self::new(0, SegmentRole::Durable)
    }
}

impl SliceSegMeta {
    const HEADER_VERSION: u8 = 1;
    /// Exact serialized byte length (`16 B header + 32 B + 1,024 B + 8,192 B = 9,264 B`).
    pub const ENCODED_LEN: usize = 16 + (4 * 8) + (128 * 8) + (1024 * 8);

    /// Creates a zeroed [`SliceSegMeta`] for `segment_id` and `role`.
    pub const fn new(segment_id: u32, role: SegmentRole) -> Self {
        Self {
            segment_id,
            role,
            zero_warmed_frontier: 0,
            bitmap_64m: [0u64; 4],
            bitmap_2m: [0u64; 128],
            bitmap_256k: [0u64; 1024],
        }
    }

    /// Applies an idempotent [`SliceSegMetaDelta`] in place.
    pub fn apply_delta(&mut self, delta: SliceSegMetaDelta) -> Result<()> {
        delta.validate()?;
        match delta {
            SliceSegMetaDelta::SetBit256K(bit) => {
                self.bitmap_256k[(bit >> 6) as usize] |= 1u64 << (bit & 63);
            }
            SliceSegMetaDelta::ClearBit256K(bit) => {
                self.bitmap_256k[(bit >> 6) as usize] &= !(1u64 << (bit & 63));
            }
            SliceSegMetaDelta::SetBit2M(bit) => {
                self.bitmap_2m[(bit >> 6) as usize] |= 1u64 << (bit & 63);
            }
            SliceSegMetaDelta::ClearBit2M(bit) => {
                self.bitmap_2m[(bit >> 6) as usize] &= !(1u64 << (bit & 63));
            }
            SliceSegMetaDelta::SetBit64M(bit) => {
                self.bitmap_64m[(bit >> 6) as usize] |= 1u64 << (bit & 63);
            }
            SliceSegMetaDelta::ClearBit64M(bit) => {
                self.bitmap_64m[(bit >> 6) as usize] &= !(1u64 << (bit & 63));
            }
            SliceSegMetaDelta::AdvanceZeroFrontier(frontier) => {
                self.zero_warmed_frontier = self.zero_warmed_frontier.max(frontier);
            }
            SliceSegMetaDelta::SetSegmentRole(role) => {
                self.role = role;
            }
        }
        Ok(())
    }

    /// Returns whether `bit` (`0..65_536`) is set in `bitmap_256k`.
    #[inline]
    pub fn is_bit_256k_set(&self, bit: u32) -> bool {
        bit < SLICE_SEG_BITS_256K
            && (self.bitmap_256k[(bit >> 6) as usize] & (1u64 << (bit & 63))) != 0
    }

    /// Returns whether `bit` (`0..8_192`) is set in `bitmap_2m`.
    #[inline]
    pub fn is_bit_2m_set(&self, bit: u32) -> bool {
        bit < SLICE_SEG_BITS_2M && (self.bitmap_2m[(bit >> 6) as usize] & (1u64 << (bit & 63))) != 0
    }

    /// Returns whether `bit` (`0..256`) is set in `bitmap_64m`.
    #[inline]
    pub fn is_bit_64m_set(&self, bit: u32) -> bool {
        bit < SLICE_SEG_BITS_64M
            && (self.bitmap_64m[(bit >> 6) as usize] & (1u64 << (bit & 63))) != 0
    }

    /// Total set bits in `bitmap_256k`.
    pub fn popcount_256k(&self) -> u32 {
        self.bitmap_256k.iter().map(|w| w.count_ones()).sum()
    }

    /// Total set bits in `bitmap_2m`.
    pub fn popcount_2m(&self) -> u32 {
        self.bitmap_2m.iter().map(|w| w.count_ones()).sum()
    }

    /// Total set bits in `bitmap_64m`.
    pub fn popcount_64m(&self) -> u32 {
        self.bitmap_64m.iter().map(|w| w.count_ones()).sum()
    }

    /// Deterministically encodes into [`Self::ENCODED_LEN`] bytes.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(Self::ENCODED_LEN);
        out.extend_from_slice(&self.segment_id.to_le_bytes());
        out.push(self.role as u8);
        out.push(Self::HEADER_VERSION);
        out.extend_from_slice(&[0u8; 2]);
        out.extend_from_slice(&self.zero_warmed_frontier.to_le_bytes());
        for word in self.bitmap_64m {
            out.extend_from_slice(&word.to_le_bytes());
        }
        for word in self.bitmap_2m {
            out.extend_from_slice(&word.to_le_bytes());
        }
        for word in self.bitmap_256k {
            out.extend_from_slice(&word.to_le_bytes());
        }
        debug_assert_eq!(out.len(), Self::ENCODED_LEN);
        out
    }

    /// Deterministically decodes from [`Self::ENCODED_LEN`] bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != Self::ENCODED_LEN {
            return Err(ZulufsError::Codec(format!(
                "SliceSegMeta expects {} bytes, got {}",
                Self::ENCODED_LEN,
                bytes.len()
            )));
        }
        let segment_id = u32::from_le_bytes(bytes[0..4].try_into().expect("len 4"));
        let role = SegmentRole::try_from(bytes[4])?;
        let version = bytes[5];
        if version != Self::HEADER_VERSION {
            return Err(ZulufsError::Codec(format!(
                "unsupported SliceSegMeta version {version}"
            )));
        }
        let zero_warmed_frontier = u64::from_le_bytes(bytes[8..16].try_into().expect("len 8"));
        let mut cursor = 16usize;

        let mut bitmap_64m = [0u64; 4];
        for word in &mut bitmap_64m {
            *word = u64::from_le_bytes(bytes[cursor..cursor + 8].try_into().expect("len 8"));
            cursor += 8;
        }
        let mut bitmap_2m = [0u64; 128];
        for word in &mut bitmap_2m {
            *word = u64::from_le_bytes(bytes[cursor..cursor + 8].try_into().expect("len 8"));
            cursor += 8;
        }
        let mut bitmap_256k = [0u64; 1024];
        for word in &mut bitmap_256k {
            *word = u64::from_le_bytes(bytes[cursor..cursor + 8].try_into().expect("len 8"));
            cursor += 8;
        }
        debug_assert_eq!(cursor, Self::ENCODED_LEN);

        Ok(Self {
            segment_id,
            role,
            zero_warmed_frontier,
            bitmap_64m,
            bitmap_2m,
            bitmap_256k,
        })
    }
}

/// Idempotent delta inserting one or more 64-bit [`InodeId`]s into a persisted
/// `PurgedInodeBitmap` (`RoaringTreemap`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PurgedInodeDelta {
    pub inodes: Vec<InodeId>,
}

impl PurgedInodeDelta {
    /// Creates a delta inserting a single purged [`InodeId`].
    pub fn single(inode_id: InodeId) -> Self {
        Self {
            inodes: vec![inode_id],
        }
    }

    /// Creates a delta inserting all given purged [`InodeId`]s.
    pub fn from_inodes(inodes: impl IntoIterator<Item = InodeId>) -> Self {
        Self {
            inodes: inodes.into_iter().collect(),
        }
    }

    /// Encodes as `[0x50][count_le4][ino_0_le8]...`.
    pub fn encode(&self) -> Vec<u8> {
        let count = u32::try_from(self.inodes.len()).expect("PurgedInodeDelta count fits in u32");
        let mut out = Vec::with_capacity(5 + self.inodes.len() * 8);
        out.push(PURGED_INODE_LIST_TAG);
        out.extend_from_slice(&count.to_le_bytes());
        for inode in &self.inodes {
            out.extend_from_slice(&inode.as_raw().to_le_bytes());
        }
        out
    }

    /// Encodes a pre-aggregated [`RoaringTreemap`] as `[0x51][roaring_treemap_bytes]`.
    pub fn encode_treemap(map: &RoaringTreemap) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(1 + map.serialized_size());
        out.push(PURGED_INODE_TREEMAP_TAG);
        map.serialize_into(&mut out)
            .map_err(|e| ZulufsError::Codec(format!("failed to serialize RoaringTreemap: {e}")))?;
        Ok(out)
    }

    /// Unions an encoded [`PurgedInodeDelta`] operand into `target`.
    pub fn apply_operand_to_treemap(bytes: &[u8], target: &mut RoaringTreemap) -> Result<()> {
        let (&tag, rest) = bytes
            .split_first()
            .ok_or_else(|| ZulufsError::Codec("empty PurgedInodeDelta operand".to_owned()))?;
        match tag {
            PURGED_INODE_LIST_TAG => {
                if rest.len() < 4 {
                    return Err(ZulufsError::Codec(
                        "truncated PurgedInodeDelta count".to_owned(),
                    ));
                }
                let count = u32::from_le_bytes(rest[0..4].try_into().expect("len 4")) as usize;
                let expected = 4usize.checked_add(count.saturating_mul(8)).ok_or_else(|| {
                    ZulufsError::Codec("PurgedInodeDelta count overflow".to_owned())
                })?;
                if rest.len() != expected {
                    return Err(ZulufsError::Codec(format!(
                        "PurgedInodeDelta length mismatch: expected {expected}, got {}",
                        rest.len()
                    )));
                }
                for chunk in rest[4..].as_chunks::<8>().0 {
                    let raw = u64::from_le_bytes(*chunk);
                    target.insert(raw);
                }
                Ok(())
            }
            PURGED_INODE_TREEMAP_TAG => {
                let other = RoaringTreemap::deserialize_from(rest).map_err(|e| {
                    ZulufsError::Codec(format!("corrupt PurgedInodeDelta treemap: {e}"))
                })?;
                *target |= other;
                Ok(())
            }
            other => Err(ZulufsError::Codec(format!(
                "unknown PurgedInodeDelta tag 0x{other:02x}"
            ))),
        }
    }
}

/// Serializes a persisted `PurgedInodeBitmap` (`RoaringTreemap`) base value.
pub fn encode_purged_inode_bitmap(map: &RoaringTreemap) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(map.serialized_size());
    map.serialize_into(&mut out)
        .map_err(|e| ZulufsError::Codec(format!("failed to encode PurgedInodeBitmap: {e}")))?;
    Ok(out)
}

/// Deserializes a persisted `PurgedInodeBitmap` (`RoaringTreemap`) base value.
pub fn decode_purged_inode_bitmap(bytes: &[u8]) -> Result<RoaringTreemap> {
    if bytes.is_empty() {
        return Ok(RoaringTreemap::new());
    }
    RoaringTreemap::deserialize_from(bytes)
        .map_err(|e| ZulufsError::Codec(format!("failed to decode PurgedInodeBitmap: {e}")))
}

/// Validates that `operand` is a well-formed payload for `op` and returns the logical delta count.
pub fn validate_rmw_operand(op: RmwOp, operand: &[u8]) -> Result<u32> {
    match op {
        RmwOp::SliceSegMetaDelta => {
            let deltas = SliceSegMetaDelta::decode_packed(operand)?;
            Ok(u32::try_from(deltas.len()).unwrap_or(u32::MAX))
        }
        RmwOp::PurgedInodeDelta => {
            let mut tmp = RoaringTreemap::new();
            PurgedInodeDelta::apply_operand_to_treemap(operand, &mut tmp)?;
            Ok(1)
        }
    }
}

/// Applies a sequence of `(op, operand)` mutations onto `existing`, decoding and re-encoding once.
pub fn apply_rmw_operands<'a>(
    existing: Option<&[u8]>,
    op: RmwOp,
    operands: impl IntoIterator<Item = &'a [u8]>,
) -> Result<Vec<u8>> {
    match op {
        RmwOp::SliceSegMetaDelta => {
            let mut meta = match existing {
                Some(bytes) => SliceSegMeta::decode(bytes)?,
                None => SliceSegMeta::default(),
            };
            for operand in operands {
                if operand.is_empty() {
                    continue;
                }
                for delta in SliceSegMetaDelta::decode_packed(operand)? {
                    meta.apply_delta(delta)?;
                }
            }
            Ok(meta.encode())
        }
        RmwOp::PurgedInodeDelta => {
            let mut map = match existing {
                Some(bytes) => decode_purged_inode_bitmap(bytes)?,
                None => RoaringTreemap::new(),
            };
            for operand in operands {
                if operand.is_empty() {
                    continue;
                }
                PurgedInodeDelta::apply_operand_to_treemap(operand, &mut map)?;
            }
            encode_purged_inode_bitmap(&map)
        }
    }
}

/// Applies a single `(op, operand)` mutation onto `existing` (used by both `MemoryEngine` and `RocksDbEngine`).
pub fn apply_rmw_to_value(existing: Option<&[u8]>, op: RmwOp, operand: &[u8]) -> Result<Vec<u8>> {
    apply_rmw_operands(existing, op, [operand])
}

/// Encodes a sparse `ChunkStripe` key as `[tag_1b][inode_id_be8][chunk_idx_be4]`.
#[inline]
pub fn encode_chunk_stripe_key(tag: u8, chunk_id: ChunkId) -> [u8; 13] {
    let mut out = [0u8; 13];
    out[0] = tag;
    out[1..13].copy_from_slice(&chunk_id.to_be_bytes());
    out
}

/// Decodes a sparse `ChunkStripe` key `[tag_1b][inode_id_be8][chunk_idx_be4]` if it matches `expected_tag`.
#[inline]
pub fn decode_chunk_stripe_key(key: &[u8], expected_tag: u8) -> Option<ChunkId> {
    if key.len() != 13 || key[0] != expected_tag {
        return None;
    }
    let arr: [u8; 12] = key[1..13].try_into().ok()?;
    Some(ChunkId::from_be_bytes(arr))
}

/// Lazy compaction filter invoked per column family (ADR-0009).
pub trait KvCompactionFilter: Send + Sync + 'static {
    /// Human-readable filter identifier for logging/RocksDB registration.
    fn name(&self) -> &str {
        "zulufs_compaction_filter"
    }

    /// Returns `true` if `(cf, key, value)` should be permanently dropped during compaction.
    fn should_remove(&self, cf: CfId, key: &[u8], value: &[u8]) -> bool;
}

/// Compaction filter that drops sparse `ChunkStripe` keys (`[tag_1b][inode_id_be8][chunk_idx_be4]`)
/// whose `inode_id` is present in the persisted `PurgedInodeBitmap` (`RoaringTreemap`).
#[derive(Debug, Clone)]
pub struct PurgedInodeCompactionFilter {
    purged_inodes: Arc<RwLock<RoaringTreemap>>,
    chunk_stripe_tag: u8,
}

impl PurgedInodeCompactionFilter {
    /// Creates a compaction filter matching keys prefixed by `chunk_stripe_tag`.
    pub fn new(purged_inodes: Arc<RwLock<RoaringTreemap>>, chunk_stripe_tag: u8) -> Self {
        Self {
            purged_inodes,
            chunk_stripe_tag,
        }
    }

    /// Creates a compaction filter using the default [`CHUNK_STRIPE_KEY_TAG`] (`b'S'`).
    pub fn with_default_tag(purged_inodes: Arc<RwLock<RoaringTreemap>>) -> Self {
        Self::new(purged_inodes, CHUNK_STRIPE_KEY_TAG)
    }
}

impl KvCompactionFilter for PurgedInodeCompactionFilter {
    fn name(&self) -> &str {
        "zulufs_purged_inode_compaction_filter"
    }

    fn should_remove(&self, _cf: CfId, key: &[u8], _value: &[u8]) -> bool {
        let Some(chunk_id) = decode_chunk_stripe_key(key, self.chunk_stripe_tag) else {
            return false;
        };
        self.purged_inodes
            .read()
            .contains(chunk_id.inode_id.as_raw())
    }
}

/// Encodes a composite directory entry key: `[parent_ino_be8][hash16_be2][name]`.
pub fn encode_dentry_key(parent: InodeId, hash16: u16, name: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(10 + name.len());
    out.extend_from_slice(&parent.as_raw().to_be_bytes());
    out.extend_from_slice(&hash16.to_be_bytes());
    out.extend_from_slice(name);
    out
}

/// Encodes the 10-byte seek prefix `[parent_ino_be8][hash16_be2]`.
#[inline]
pub fn encode_dentry_hash_prefix(parent: InodeId, hash16: u16) -> [u8; 10] {
    let mut out = [0u8; 10];
    out[0..8].copy_from_slice(&parent.as_raw().to_be_bytes());
    out[8..10].copy_from_slice(&hash16.to_be_bytes());
    out
}

/// Decodes a composite directory entry key into `(parent, hash16, name_slice)`.
pub fn decode_dentry_key(key: &[u8]) -> Option<(InodeId, u16, &[u8])> {
    if key.len() < 10 {
        return None;
    }
    let parent = InodeId::from_raw(u64::from_be_bytes(key[0..8].try_into().ok()?));
    let hash16 = u16::from_be_bytes(key[8..10].try_into().ok()?);
    Some((parent, hash16, &key[10..]))
}

/// Computes the 4-byte zero-padded big-endian prefix of `name` used inside [`DirCursor`].
#[inline]
pub fn dentry_name_prefix_be4(name: &[u8]) -> u32 {
    let mut prefix = [0u8; 4];
    let copy_len = name.len().min(4);
    prefix[..copy_len].copy_from_slice(&name[..copy_len]);
    u32::from_be_bytes(prefix)
}

/// Unified cross-column-family atomic write batch (`g{gid}_dir`, `g{gid}_state`, `g{gid}_raft`,
/// or `chunk_meta` + `tiny_kv`).
pub trait KvWriteBatch: Send {
    /// Stages a full-value `Put` into `cf`.
    fn put(&mut self, cf: CfId, key: &[u8], value: &[u8]);

    /// Stages a point `Delete` in `cf`.
    fn delete(&mut self, cf: CfId, key: &[u8]);

    /// Stages a bitmap-only idempotent `RmwOp` mutation in `cf`.
    fn rmw(&mut self, cf: CfId, key: &[u8], op: RmwOp, operand: &[u8]);

    /// Stages a directory entry insert/update in `dir_cf` under `[parent_ino_be8][hash16_be2][name]`.
    fn put_dentry(
        &mut self,
        dir_cf: CfId,
        parent: InodeId,
        hash16: u16,
        name: &[u8],
        entry: &DirEntry,
    ) {
        let key = encode_dentry_key(parent, hash16, name);
        let value = entry.encode();
        self.put(dir_cf, &key, &value);
    }

    /// Stages a directory entry removal in `dir_cf`.
    fn unlink_dentry(&mut self, dir_cf: CfId, parent: InodeId, hash16: u16, name: &[u8]) {
        let key = encode_dentry_key(parent, hash16, name);
        self.delete(dir_cf, &key);
    }
}

pub(crate) enum StagedBatchOp {
    Put {
        cf: CfId,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        cf: CfId,
        key: Vec<u8>,
    },
    Rmw {
        cf: CfId,
        key: Vec<u8>,
        op: RmwOp,
        operand: Vec<u8>,
    },
}

/// Unified staged cross-CF atomic write batch shared by `MemoryEngine` and `RocksDbEngine`.
#[derive(Default)]
pub struct StagedWriteBatch {
    pub(crate) ops: Vec<StagedBatchOp>,
}

impl KvWriteBatch for StagedWriteBatch {
    fn put(&mut self, cf: CfId, key: &[u8], value: &[u8]) {
        self.ops.push(StagedBatchOp::Put {
            cf,
            key: key.to_vec(),
            value: value.to_vec(),
        });
    }

    fn delete(&mut self, cf: CfId, key: &[u8]) {
        self.ops.push(StagedBatchOp::Delete {
            cf,
            key: key.to_vec(),
        });
    }

    fn rmw(&mut self, cf: CfId, key: &[u8], op: RmwOp, operand: &[u8]) {
        self.ops.push(StagedBatchOp::Rmw {
            cf,
            key: key.to_vec(),
            op,
            operand: operand.to_vec(),
        });
    }
}

/// Backward-compatible alias for [`StagedWriteBatch`] on `MemoryEngine`.
pub type MemoryWriteBatch = StagedWriteBatch;
/// Backward-compatible alias for [`StagedWriteBatch`] on `RocksDbEngine`.
pub type RocksDbWriteBatch = StagedWriteBatch;

/// Paginated response returned by [`DirIndexStore::list_dir`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirPage {
    /// Entries ordered by `(hash16, name)` within the requested `hash_range`.
    pub entries: Vec<DirEntry>,
    /// Stateless `63-bit` signed-safe resume cursor (`bit 63 == 0`), or `None` at end of range.
    pub next_cursor: Option<u64>,
}

/// Layer 1 asynchronous dynamic-column-family KV storage engine (`RocksDbEngine` + `MemoryEngine`).
pub trait KvEngine: Send + Sync + 'static {
    type Batch: KvWriteBatch;

    /// Creates a new column family with the specified storage policy (idempotent if already open with identical options).
    fn create_cf(&self, name: &str, opts: CfOptions) -> impl Future<Output = Result<CfId>> + Send;

    /// Returns the [`CfId`] of an existing column family by name, if present.
    fn open_cf(&self, name: &str) -> Option<CfId>;

    /// Drops a column family in `O(1)`, freeing its physical SSTs and metadata handle.
    fn drop_cf(&self, cf: CfId) -> impl Future<Output = Result<()>> + Send;

    /// Clears all entries of `cf` in `O(1)` (`< 2 ms` drop + recreate) while preserving [`CfOptions`]
    /// and any registered [`KvCompactionFilter`], without disturbing sibling column families.
    fn truncate_cf(&self, cf: CfId) -> impl Future<Output = Result<()>> + Send;

    /// Fetches `key` from `cf`.
    ///
    /// On `RocksDbEngine`, warm `MemTable`/`BlockCache` hits (and cached filter misses) return
    /// `Poll::Ready` synchronously on the first poll; only cold SST disk misses offload to the
    /// engine's dedicated bounded SST reader pool.
    fn get(&self, cf: CfId, key: &[u8]) -> impl Future<Output = Result<Option<Bytes>>> + Send;

    /// Writes a full value into `cf`.
    fn put(&self, cf: CfId, key: &[u8], value: &[u8]) -> impl Future<Output = Result<()>> + Send;

    /// Deletes a point key in `cf`.
    fn delete(&self, cf: CfId, key: &[u8]) -> impl Future<Output = Result<()>> + Send;

    /// Applies an idempotent bitmap-only [`RmwOp`] delta to `(cf, key)` with automatic full-value
    /// `Put` base-checkpoint truncation every `4,096` deltas per key.
    fn rmw(
        &self,
        cf: CfId,
        key: &[u8],
        op: RmwOp,
        operand: &[u8],
    ) -> impl Future<Output = Result<()>> + Send;

    /// Creates an empty cross-CF atomic [`KvWriteBatch`].
    fn write_batch(&self) -> Self::Batch;

    /// Atomically commits all staged operations across column families in a single WAL frame.
    fn commit_batch(
        &self,
        batch: Self::Batch,
        sync_wal: bool,
    ) -> impl Future<Output = Result<()>> + Send;

    /// Bounded fixed-prefix scan strictly scoped to startup metadata recovery (e.g. `seg_meta/`).
    fn scan_prefix(
        &self,
        cf: CfId,
        prefix: &[u8],
    ) -> impl Future<Output = Result<Vec<(Bytes, Bytes)>>> + Send;

    /// Registers a lazy compaction filter on `cf`.
    fn register_compaction_filter(&self, cf: CfId, filter: Arc<dyn KvCompactionFilter>);

    /// Dynamically updates (or records) the background compaction rate limit in bytes/sec.
    fn set_compaction_rate_limit_bytes_per_sec(&self, bytes_per_sec: i64) -> Result<()>;

    /// Notifies the engine of live foreground I/O queue depths so `RocksDbEngine` can govern
    /// background auto-compactions (`DynamicCompactionGovernor`, `ADR-0001`).
    fn notify_foreground_io_pressure(
        &self,
        _in_flight_writes: u32,
        _in_flight_reads: u32,
    ) -> Result<()> {
        Ok(())
    }

    /// Returns the engine's latest committed monotonic sequence number.
    fn latest_sequence_number(&self) -> u64;

    /// Flushes in-memory writes of `cf` to persistent SSTs (no-op on `MemoryEngine`).
    fn flush_cf(&self, cf: CfId) -> impl Future<Output = Result<()>> + Send;

    /// Triggers manual compaction of `cf`, invoking any registered [`KvCompactionFilter`].
    fn compact_cf(&self, cf: CfId) -> impl Future<Output = Result<()>> + Send;

    /// Exports a point-in-time consistent snapshot strictly covering `cfs`.
    fn export_cfs_snapshot(
        &self,
        cfs: &[CfId],
    ) -> Result<Box<dyn Iterator<Item = Result<SnapshotRecord>> + Send>>;

    /// Atomically replaces ONLY `cfs` from `stream` (leaving all sibling CFs untouched).
    fn import_cfs_snapshot(
        &self,
        cfs: &[CfId],
        stream: &mut dyn Iterator<Item = Result<SnapshotRecord>>,
    ) -> Result<()>;
}

/// Layer 2 asynchronous directory hash-range index store.
pub trait DirIndexStore: Send + Sync + 'static {
    /// Looks up a single directory entry by `(parent, hash16, name)`.
    fn get_dentry(
        &self,
        dir_cf: CfId,
        parent: InodeId,
        hash16: u16,
        name: &[u8],
    ) -> impl Future<Output = Result<Option<DirEntry>>> + Send;

    /// Lists directory entries under `parent` within `hash_range`, resuming from stateless `63-bit` `cursor`.
    fn list_dir(
        &self,
        dir_cf: CfId,
        parent: InodeId,
        hash_range: RangeInclusive<u16>,
        cursor: u64,
        limit: usize,
    ) -> impl Future<Output = Result<DirPage>> + Send;
}

/// Shared cursor-tracking helper used by both `MemoryEngine` and `RocksDbEngine` to scan
/// `(hash16, name, encoded_entry)` sequences under a single `parent` with exact `63-bit` [`DirCursor`]
/// semantics.
pub(crate) struct DirPageCollector {
    parent: InodeId,
    hash_end: u16,
    resume_pos: Option<(u16, u32, u16)>,
    limit: usize,
    prev_group: Option<(u16, u32)>,
    group_tie_idx: u16,
    entries: Vec<DirEntry>,
    next_cursor: Option<u64>,
}

impl DirPageCollector {
    /// Returns `Ok(None)` when `hash_range` is empty, `limit == 0`, or `cursor` lies past `hash_end`.
    pub(crate) fn new(
        parent: InodeId,
        hash_range: &RangeInclusive<u16>,
        cursor: u64,
        limit: usize,
    ) -> Result<Option<(u16, Self)>> {
        if hash_range.is_empty() || limit == 0 {
            return Ok(None);
        }
        let dir_cursor = DirCursor::from_raw(cursor)?;
        let resume_pos = if cursor == 0 {
            None
        } else {
            Some(dir_cursor.decode()?)
        };
        let hash_end = *hash_range.end();
        let seek_hash = match resume_pos {
            Some((c_hash, _, _)) => (*hash_range.start()).max(c_hash),
            None => *hash_range.start(),
        };
        if seek_hash > hash_end {
            return Ok(None);
        }
        Ok(Some((
            seek_hash,
            Self {
                parent,
                hash_end,
                resume_pos,
                limit,
                prev_group: None,
                group_tie_idx: 0,
                entries: Vec::with_capacity(limit.min(1024)),
                next_cursor: None,
            },
        )))
    }

    pub(crate) fn empty_page() -> DirPage {
        DirPage {
            entries: Vec::new(),
            next_cursor: None,
        }
    }

    /// Decodes a raw `(key, value)` pair, checking parent prefix and `hash_end` before collecting.
    /// Returns `Ok(true)` to continue scanning or `Ok(false)` to stop early.
    pub(crate) fn push_raw(&mut self, key: &[u8], value: &[u8]) -> Result<bool> {
        let Some((key_parent, hash16, name)) = decode_dentry_key(key) else {
            return Ok(false);
        };
        if key_parent != self.parent || hash16 > self.hash_end {
            return Ok(false);
        }

        let name_prefix = dentry_name_prefix_be4(name);
        let group = (hash16, name_prefix);
        if self.prev_group == Some(group) {
            self.group_tie_idx = self.group_tie_idx.saturating_add(1);
        } else {
            self.prev_group = Some(group);
            self.group_tie_idx = 0;
        }
        let cur_pos = (hash16, name_prefix, self.group_tie_idx);

        if let Some(resume) = self.resume_pos
            && cur_pos < resume
        {
            return Ok(true);
        }

        if self.entries.len() < self.limit {
            let entry = DirEntry::decode(value)?;
            self.entries.push(entry);
            Ok(true)
        } else {
            let cursor = DirCursor::encode(hash16, name_prefix, self.group_tie_idx)?;
            self.next_cursor = Some(cursor.as_raw());
            Ok(false)
        }
    }

    pub(crate) fn finish(self) -> DirPage {
        DirPage {
            entries: self.entries,
            next_cursor: self.next_cursor,
        }
    }
}
