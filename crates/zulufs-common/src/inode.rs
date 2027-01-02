//! Zero-inline inode attributes, deterministic `StripeSeed` routing, adaptive `ChunkAllocMap`,
//! and compact `DirEntry` binary codecs.

use std::ops::Range;

use bytes::Bytes;
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};
use xxhash_rust::xxh3::xxh3_64;

use crate::error::{Result, ZulufsError};
use crate::ids::{CHUNK_SIZE_BYTES, ChainId, InodeId};
use crate::topology::{ALLOC_VIEW_SLOTS, AllocView};

/// Per-directory inheritable and per-inode durability policy.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum DurabilityPolicy {
    #[default]
    DurableCraq3 = 0,
    Ephemeral1NoFsync = 1,
}

impl TryFrom<u8> for DurabilityPolicy {
    type Error = ZulufsError;

    fn try_from(value: u8) -> Result<Self> {
        match value {
            0 => Ok(Self::DurableCraq3),
            1 => Ok(Self::Ephemeral1NoFsync),
            other => Err(ZulufsError::Codec(format!(
                "unknown DurabilityPolicy tag {other}"
            ))),
        }
    }
}

/// POSIX inode file type.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum FileType {
    #[default]
    Regular = 0,
    Directory = 1,
    Symlink = 2,
}

impl TryFrom<u8> for FileType {
    type Error = ZulufsError;

    fn try_from(value: u8) -> Result<Self> {
        match value {
            0 => Ok(Self::Regular),
            1 => Ok(Self::Directory),
            2 => Ok(Self::Symlink),
            other => Err(ZulufsError::Codec(format!("unknown FileType tag {other}"))),
        }
    }
}

/// Exact 16-byte algorithmic stripe routing seed embedded in every [`InodeAttr`].
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub struct StripeSeed {
    pub alloc_view_id: u32,
    pub stripe_width: u16,
    pub flags: u16,
    pub seed: u64,
}

const _: () = assert!(std::mem::size_of::<StripeSeed>() == 16);

impl StripeSeed {
    /// Exact wire/on-disk size in bytes (`16 B`).
    pub const ENCODED_LEN: usize = 16;

    /// Encodes into a big-endian 16-byte array.
    #[inline]
    pub fn to_be_bytes(self) -> [u8; Self::ENCODED_LEN] {
        let mut out = [0u8; Self::ENCODED_LEN];
        out[0..4].copy_from_slice(&self.alloc_view_id.to_be_bytes());
        out[4..6].copy_from_slice(&self.stripe_width.to_be_bytes());
        out[6..8].copy_from_slice(&self.flags.to_be_bytes());
        out[8..16].copy_from_slice(&self.seed.to_be_bytes());
        out
    }

    /// Decodes from a big-endian 16-byte array.
    #[inline]
    pub fn from_be_bytes(bytes: [u8; Self::ENCODED_LEN]) -> Self {
        Self {
            alloc_view_id: u32::from_be_bytes(bytes[0..4].try_into().expect("len 4")),
            stripe_width: u16::from_be_bytes(bytes[4..6].try_into().expect("len 2")),
            flags: u16::from_be_bytes(bytes[6..8].try_into().expect("len 2")),
            seed: u64::from_be_bytes(bytes[8..16].try_into().expect("len 8")),
        }
    }

    /// Resolves `(self, chunk_index)` to a virtual [`ChainId`] in `O(1)` using the file's birth [`AllocView`].
    pub fn resolve_chain(&self, chunk_index: u32, view: &AllocView) -> ChainId {
        debug_assert_eq!(
            self.alloc_view_id, view.alloc_view_id,
            "StripeSeed::resolve_chain called with mismatched AllocView"
        );
        let stripe_idx = if self.stripe_width > 0 {
            chunk_index % u32::from(self.stripe_width)
        } else {
            chunk_index
        };
        let mut input = [0u8; 16];
        input[0..8].copy_from_slice(&self.seed.to_le_bytes());
        input[8..12].copy_from_slice(&stripe_idx.to_le_bytes());
        input[12..16].copy_from_slice(&self.alloc_view_id.to_le_bytes());
        let slot = (xxh3_64(&input) as usize) % ALLOC_VIEW_SLOTS;
        view.slots[slot]
    }
}

/// Adaptive allocated-chunk tracker (`Dense` by default; promotes to `RoaringBitmap` only on holes).
#[derive(Debug, Clone, PartialEq)]
pub enum ChunkAllocMap {
    Dense { chunk_count: u32 },
    Sparse(RoaringBitmap),
}

impl Eq for ChunkAllocMap {}

impl Default for ChunkAllocMap {
    fn default() -> Self {
        Self::Dense { chunk_count: 0 }
    }
}

impl ChunkAllocMap {
    /// Computes the next exponential write-reservation watermark (`1 -> 8 -> 64 -> 256`, then
    /// multiples of `256`) that covers at least `required_chunks`.
    pub const fn next_reservation_watermark(current_reserved: u32, required_chunks: u32) -> u32 {
        if required_chunks <= current_reserved {
            return current_reserved;
        }
        if required_chunks <= 1 {
            1
        } else if required_chunks <= 8 {
            8
        } else if required_chunks <= 64 {
            64
        } else if required_chunks <= 256 {
            256
        } else {
            let blocks = (required_chunks - 1) / 256 + 1;
            blocks.saturating_mul(256)
        }
    }

    /// Returns `true` if `chunk_index` is currently allocated or reserved.
    #[inline]
    pub fn is_allocated(&self, chunk_index: u32) -> bool {
        match self {
            Self::Dense { chunk_count } => chunk_index < *chunk_count,
            Self::Sparse(bm) => bm.contains(chunk_index),
        }
    }

    /// Returns the exclusive upper bound of allocated/reserved chunk indices (`0` if empty).
    #[inline]
    pub fn reserved_upper_bound(&self) -> u32 {
        match self {
            Self::Dense { chunk_count } => *chunk_count,
            Self::Sparse(bm) => bm.max().map_or(0, |m| m.saturating_add(1)),
        }
    }

    /// Computes the over-reserved chunk tail `[ceil(final_size / 64 MiB) .. reserved)` to be
    /// reclaimed via `Graveyard` `FreeChunkIfExists` upon close or writer lease expiry.
    pub fn over_reserved_tail(&self, final_size: u64) -> Range<u32> {
        let used = final_size
            .div_ceil(CHUNK_SIZE_BYTES as u64)
            .min(u64::from(u32::MAX)) as u32;
        let reserved = self.reserved_upper_bound();
        if reserved > used {
            used..reserved
        } else {
            used..used
        }
    }

    /// Marks `chunk_index` as allocated, promoting `Dense -> Sparse` automatically when writing a hole.
    pub fn mark_allocated(&mut self, chunk_index: u32) {
        match self {
            Self::Dense { chunk_count } => {
                if chunk_index < *chunk_count {
                    return;
                }
                if chunk_index == *chunk_count {
                    *chunk_count = chunk_count.saturating_add(1);
                } else {
                    let mut bm = RoaringBitmap::new();
                    if *chunk_count > 0 {
                        bm.insert_range(0..*chunk_count);
                    }
                    bm.insert(chunk_index);
                    *self = Self::Sparse(bm);
                }
            }
            Self::Sparse(bm) => {
                bm.insert(chunk_index);
            }
        }
    }

    /// Marks `chunk_index` as allocated while promoting `Dense -> Sparse` so large jumps never
    /// materialize millions of phantom dense chunks.
    pub fn mark_allocated_sparse(&mut self, chunk_index: u32) {
        match self {
            Self::Dense { chunk_count } => {
                if chunk_index < *chunk_count {
                    return;
                }
                let mut bm = RoaringBitmap::new();
                if *chunk_count > 0 {
                    bm.insert_range(0..*chunk_count);
                }
                bm.insert(chunk_index);
                *self = Self::Sparse(bm);
            }
            Self::Sparse(bm) => {
                bm.insert(chunk_index);
            }
        }
    }

    /// Encodes into a deterministic binary representation.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        self.encode_into(&mut out)?;
        Ok(out)
    }

    /// Appends the binary encoding into `out`.
    pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::Dense { chunk_count } => {
                out.push(0);
                out.extend_from_slice(&chunk_count.to_be_bytes());
            }
            Self::Sparse(bm) => {
                out.push(1);
                let mut bm_bytes = Vec::with_capacity(bm.serialized_size());
                bm.serialize_into(&mut bm_bytes).map_err(|e| {
                    ZulufsError::Codec(format!("failed to serialize RoaringBitmap: {e}"))
                })?;
                let len: u32 = bm_bytes.len().try_into().map_err(|_| {
                    ZulufsError::Codec("RoaringBitmap exceeds u32 length".to_owned())
                })?;
                out.extend_from_slice(&len.to_be_bytes());
                out.extend_from_slice(&bm_bytes);
            }
        }
        Ok(())
    }

    /// Decodes from a byte slice, verifying all bytes are consumed.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (&tag, rest) = bytes
            .split_first()
            .ok_or_else(|| ZulufsError::Codec("empty ChunkAllocMap buffer".to_owned()))?;
        let (map, consumed) = match tag {
            0 => {
                if rest.len() < 4 {
                    return Err(ZulufsError::Codec(
                        "truncated Dense ChunkAllocMap".to_owned(),
                    ));
                }
                let chunk_count = u32::from_be_bytes(rest[0..4].try_into().expect("len 4"));
                (Self::Dense { chunk_count }, 5)
            }
            1 => {
                if rest.len() < 4 {
                    return Err(ZulufsError::Codec(
                        "truncated Sparse ChunkAllocMap length".to_owned(),
                    ));
                }
                let len = u32::from_be_bytes(rest[0..4].try_into().expect("len 4")) as usize;
                let payload = rest.get(4..4 + len).ok_or_else(|| {
                    ZulufsError::Codec("truncated Sparse ChunkAllocMap payload".to_owned())
                })?;
                let bm = RoaringBitmap::deserialize_from(payload).map_err(|e| {
                    ZulufsError::Codec(format!("invalid RoaringBitmap in ChunkAllocMap: {e}"))
                })?;
                (Self::Sparse(bm), 5 + len)
            }
            other => {
                return Err(ZulufsError::Codec(format!(
                    "unknown ChunkAllocMap tag {other}"
                )));
            }
        };
        if consumed != bytes.len() {
            return Err(ZulufsError::Codec(format!(
                "ChunkAllocMap trailing bytes: consumed {consumed}, total {}",
                bytes.len()
            )));
        }
        Ok(map)
    }
}

impl Serialize for ChunkAllocMap {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let bytes = self.encode().map_err(serde::ser::Error::custom)?;
        serializer.serialize_bytes(&bytes)
    }
}

impl<'de> Deserialize<'de> for ChunkAllocMap {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        crate::codec::deserialize_bytes_with(deserializer, Self::decode)
    }
}

/// Zero-inline POSIX inode attribute record stored in `zulufs-meta` (`0 B` regular-file payload).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InodeAttr {
    pub inode_id: InodeId,
    pub file_type: FileType,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub nlink: u32,
    pub size: u64,
    pub atime_ns: i64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
    pub durability: DurabilityPolicy,
    pub data_generation: u64,
    pub truncate_seq: u32,
    pub pending_zero_offset: Option<u64>,
    pub stripe_seed: StripeSeed,
    pub has_stripe_overrides: bool,
    pub symlink_target: Option<Bytes>,
    /// Inherited directory quota root inode (`None` = no directory quota attached).
    pub quota_root_ino: Option<InodeId>,
    pub alloc_map: ChunkAllocMap,
}

impl InodeAttr {
    /// Validates domain invariants, strictly forbidding regular-file or directory inline payloads.
    pub fn validate(&self) -> Result<()> {
        if self.file_type != FileType::Symlink && self.symlink_target.is_some() {
            return Err(ZulufsError::InvalidArgument(format!(
                "zero-inline invariant violated: {:?} inode cannot carry symlink_target/inline payload",
                self.file_type
            )));
        }
        Ok(())
    }

    /// Deterministically encodes [`InodeAttr`] to bytes after validating zero-inline invariants.
    pub fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let mut out = Vec::with_capacity(128);
        out.extend_from_slice(&self.inode_id.as_raw().to_be_bytes());
        out.push(self.file_type as u8);
        out.push(self.durability as u8);
        let mut opt_flags = 0u8;
        if self.pending_zero_offset.is_some() {
            opt_flags |= 1 << 0;
        }
        if self.has_stripe_overrides {
            opt_flags |= 1 << 1;
        }
        if self.symlink_target.is_some() {
            opt_flags |= 1 << 2;
        }
        if self.quota_root_ino.is_some() {
            opt_flags |= 1 << 3;
        }
        out.push(opt_flags);
        out.push(0); // reserved alignment byte
        out.extend_from_slice(&self.mode.to_be_bytes());
        out.extend_from_slice(&self.uid.to_be_bytes());
        out.extend_from_slice(&self.gid.to_be_bytes());
        out.extend_from_slice(&self.nlink.to_be_bytes());
        out.extend_from_slice(&self.size.to_be_bytes());
        out.extend_from_slice(&self.atime_ns.to_be_bytes());
        out.extend_from_slice(&self.mtime_ns.to_be_bytes());
        out.extend_from_slice(&self.ctime_ns.to_be_bytes());
        out.extend_from_slice(&self.data_generation.to_be_bytes());
        out.extend_from_slice(&self.truncate_seq.to_be_bytes());
        out.extend_from_slice(&self.pending_zero_offset.unwrap_or(0).to_be_bytes());
        out.extend_from_slice(&self.stripe_seed.to_be_bytes());

        if let Some(target) = &self.symlink_target {
            let len: u32 = target
                .len()
                .try_into()
                .map_err(|_| ZulufsError::Codec("symlink_target exceeds u32 length".to_owned()))?;
            out.extend_from_slice(&len.to_be_bytes());
            out.extend_from_slice(target);
        }
        if let Some(qroot) = self.quota_root_ino {
            out.extend_from_slice(&qroot.as_raw().to_be_bytes());
        }

        self.alloc_map.encode_into(&mut out)?;
        Ok(out)
    }

    /// Decodes [`InodeAttr`] from bytes and enforces zero-inline invariants.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        const FIXED_LEN: usize = 8 + 4 + 4 * 4 + 8 * 5 + 4 + 8 + 16; // 96 bytes
        if bytes.len() < FIXED_LEN {
            return Err(ZulufsError::Codec(format!(
                "InodeAttr truncated: expected at least {FIXED_LEN} bytes, got {}",
                bytes.len()
            )));
        }

        let inode_id = InodeId::from_raw(u64::from_be_bytes(bytes[0..8].try_into().expect("8")));
        let file_type = FileType::try_from(bytes[8])?;
        let durability = DurabilityPolicy::try_from(bytes[9])?;
        let opt_flags = bytes[10];
        let mode = u32::from_be_bytes(bytes[12..16].try_into().expect("4"));
        let uid = u32::from_be_bytes(bytes[16..20].try_into().expect("4"));
        let gid = u32::from_be_bytes(bytes[20..24].try_into().expect("4"));
        let nlink = u32::from_be_bytes(bytes[24..28].try_into().expect("4"));
        let size = u64::from_be_bytes(bytes[28..36].try_into().expect("8"));
        let atime_ns = i64::from_be_bytes(bytes[36..44].try_into().expect("8"));
        let mtime_ns = i64::from_be_bytes(bytes[44..52].try_into().expect("8"));
        let ctime_ns = i64::from_be_bytes(bytes[52..60].try_into().expect("8"));
        let data_generation = u64::from_be_bytes(bytes[60..68].try_into().expect("8"));
        let truncate_seq = u32::from_be_bytes(bytes[68..72].try_into().expect("4"));
        let pending_zero_raw = u64::from_be_bytes(bytes[72..80].try_into().expect("8"));
        let pending_zero_offset = if (opt_flags & (1 << 0)) != 0 {
            Some(pending_zero_raw)
        } else {
            None
        };
        let has_stripe_overrides = (opt_flags & (1 << 1)) != 0;
        let has_symlink_target = (opt_flags & (1 << 2)) != 0;
        let has_quota_root = (opt_flags & (1 << 3)) != 0;
        let stripe_seed = StripeSeed::from_be_bytes(bytes[80..96].try_into().expect("16"));

        let mut cursor = FIXED_LEN;
        let symlink_target = if has_symlink_target {
            let len_slice = bytes.get(cursor..cursor + 4).ok_or_else(|| {
                ZulufsError::Codec("truncated InodeAttr symlink_target length".to_owned())
            })?;
            let len = u32::from_be_bytes(len_slice.try_into().expect("4")) as usize;
            cursor += 4;
            let target_slice = bytes.get(cursor..cursor + len).ok_or_else(|| {
                ZulufsError::Codec("truncated InodeAttr symlink_target bytes".to_owned())
            })?;
            cursor += len;
            Some(Bytes::copy_from_slice(target_slice))
        } else {
            None
        };
        let quota_root_ino = if has_quota_root {
            let qslice = bytes.get(cursor..cursor + 8).ok_or_else(|| {
                ZulufsError::Codec("truncated InodeAttr quota_root_ino".to_owned())
            })?;
            cursor += 8;
            Some(InodeId::from_raw(u64::from_be_bytes(
                qslice.try_into().expect("8"),
            )))
        } else {
            None
        };

        let alloc_map = ChunkAllocMap::decode(&bytes[cursor..])?;

        let attr = Self {
            inode_id,
            file_type,
            mode,
            uid,
            gid,
            nlink,
            size,
            atime_ns,
            mtime_ns,
            ctime_ns,
            durability,
            data_generation,
            truncate_seq,
            pending_zero_offset,
            stripe_seed,
            has_stripe_overrides,
            symlink_target,
            quota_root_ino,
            alloc_map,
        };
        attr.validate()?;
        Ok(attr)
    }
}

impl Serialize for InodeAttr {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let bytes = self.encode().map_err(serde::ser::Error::custom)?;
        serializer.serialize_bytes(&bytes)
    }
}

impl<'de> Deserialize<'de> for InodeAttr {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        crate::codec::deserialize_bytes_with(deserializer, Self::decode)
    }
}

/// Compact directory entry stored inside `g{gid}_dir` (`DirIndexStore`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirEntry {
    pub inode_id: InodeId,
    pub file_type: FileType,
    pub name: Bytes,
}

impl DirEntry {
    /// Encodes as `[inode_id_be8][file_type_u8][name_len_be4][name_bytes]`.
    pub fn encode(&self) -> Vec<u8> {
        let len = u32::try_from(self.name.len()).expect("DirEntry name length fits in u32");
        let mut out = Vec::with_capacity(13 + self.name.len());
        out.extend_from_slice(&self.inode_id.as_raw().to_be_bytes());
        out.push(self.file_type as u8);
        out.extend_from_slice(&len.to_be_bytes());
        out.extend_from_slice(&self.name);
        out
    }

    /// Decodes a [`DirEntry`] from its compact binary representation.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 13 {
            return Err(ZulufsError::Codec(format!(
                "DirEntry truncated: expected >= 13 bytes, got {}",
                bytes.len()
            )));
        }
        let inode_id = InodeId::from_raw(u64::from_be_bytes(bytes[0..8].try_into().expect("8")));
        let file_type = FileType::try_from(bytes[8])?;
        let name_len = u32::from_be_bytes(bytes[9..13].try_into().expect("4")) as usize;
        if bytes.len() != 13 + name_len {
            return Err(ZulufsError::Codec(format!(
                "DirEntry length mismatch: header declares {name_len} name bytes, buffer has {}",
                bytes.len() - 13
            )));
        }
        Ok(Self {
            inode_id,
            file_type,
            name: Bytes::copy_from_slice(&bytes[13..]),
        })
    }
}

impl Serialize for DirEntry {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.encode())
    }
}

impl<'de> Deserialize<'de> for DirEntry {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        crate::codec::deserialize_bytes_with(deserializer, Self::decode)
    }
}
