//! Strongly typed identifiers, layout constants, and big-endian key codecs.

use std::fmt;

use serde::{Deserialize, Serialize};
use xxhash_rust::xxh3::xxh3_64;

use crate::error::{Result, ZulufsError};

/// Fixed logical Chunk size (`64 MiB`).
pub const CHUNK_SIZE_BYTES: usize = 64 * 1024 * 1024;
/// Pipeline sub-block / Medium Slot unit size (`2 MiB`).
pub const SUBBLOCK_SIZE_BYTES: usize = 2 * 1024 * 1024;
/// Number of `2 MiB` sub-blocks per `64 MiB` Chunk.
pub const SUBBLOCKS_PER_CHUNK: usize = 32;
/// `256 KiB` sub-slot size for `(64 KiB, 2 MiB]` small-medium files.
pub const SUBSLOT_256K_BYTES: usize = 256 * 1024;
/// Maximum payload size for write-once `TinyKV` small files (`64 KiB`).
pub const TINY_KV_MAX_BYTES: usize = 64 * 1024;
/// End-to-end `CRC32C` checksum block granularity (`4 KiB`).
pub const CRC_BLOCK_SIZE_BYTES: usize = 4096;
/// Default number of format-time virtual allocator slices per `Storage Target`.
pub const DEFAULT_VIRTUAL_SLICES: u8 = 16;

/// Maximum 48-bit local sequence number inside an [`InodeId`].
pub const MAX_LOCAL_INODE_SEQ: u64 = 0x0000_FFFF_FFFF_FFFF;

/// Maximum allowed POSIX path byte length (`PATH_MAX = 4096`).
pub const MAX_POSIX_PATH_BYTES: usize = 4096;
/// Maximum allowed byte length of a single POSIX path component (`NAME_MAX = 255`).
pub const MAX_POSIX_COMPONENT_BYTES: usize = 255;
/// Maximum allowed non-empty slash-separated path components in a single path.
pub const MAX_POSIX_PATH_COMPONENTS: usize = 256;

/// Validates POSIX byte-length (`<= 4096 B`), component-length (`<= 255 B`), component-count
/// (`<= 256`), and NUL-byte limits without heap allocations, returning the non-empty component count.
pub fn validate_posix_path(path: &str) -> Result<usize> {
    if path.len() > MAX_POSIX_PATH_BYTES {
        return Err(ZulufsError::InvalidArgument(format!(
            "path length {} exceeds maximum {MAX_POSIX_PATH_BYTES} bytes",
            path.len()
        )));
    }
    if path.as_bytes().contains(&0) {
        return Err(ZulufsError::InvalidArgument(
            "path contains embedded NUL byte".into(),
        ));
    }
    let mut components = 0usize;
    for seg in path.split('/') {
        if seg.is_empty() {
            continue;
        }
        if seg.len() > MAX_POSIX_COMPONENT_BYTES {
            return Err(ZulufsError::InvalidArgument(format!(
                "path component length {} exceeds maximum {MAX_POSIX_COMPONENT_BYTES} bytes",
                seg.len()
            )));
        }
        components += 1;
        if components > MAX_POSIX_PATH_COMPONENTS {
            return Err(ZulufsError::InvalidArgument(format!(
                "path component count exceeds maximum {MAX_POSIX_PATH_COMPONENTS}"
            )));
        }
    }
    Ok(components)
}

/// 16-bit Namespace Group home shard identifier embedded in [`InodeId`].
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct HomeShardId(pub u16);

/// 64-bit home-shard-encoded inode identifier: `[16-bit HomeShardId | 48-bit LocalSeq]`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct InodeId(pub u64);

impl InodeId {
    /// Root directory inode (`HomeShardId(0)`, `local_seq = 1`).
    pub const ROOT_INODE: Self = Self(1);
    /// Alias for [`Self::ROOT_INODE`].
    pub const ROOT: Self = Self::ROOT_INODE;

    /// Constructs an [`InodeId`] from its birth [`HomeShardId`] and 48-bit `local_seq`.
    pub fn new(home_shard: HomeShardId, local_seq: u64) -> Result<Self> {
        if local_seq > MAX_LOCAL_INODE_SEQ {
            return Err(ZulufsError::InvalidArgument(format!(
                "local_seq {local_seq:#x} exceeds 48-bit maximum {MAX_LOCAL_INODE_SEQ:#x}"
            )));
        }
        Ok(Self((u64::from(home_shard.0) << 48) | local_seq))
    }

    /// Returns the embedded 16-bit birth [`HomeShardId`].
    #[inline]
    pub const fn home_shard(self) -> HomeShardId {
        HomeShardId((self.0 >> 48) as u16)
    }

    /// Returns the embedded 48-bit local sequence number.
    #[inline]
    pub const fn local_seq(self) -> u64 {
        self.0 & MAX_LOCAL_INODE_SEQ
    }

    /// Wraps a raw `u64` value directly.
    #[inline]
    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    /// Returns the underlying raw `u64` value.
    #[inline]
    pub const fn as_raw(self) -> u64 {
        self.0
    }
}

impl fmt::Display for InodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ino({}:{})", self.home_shard().0, self.local_seq())
    }
}

/// Physical NVMe `Storage Target` identifier.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct TargetId(pub u32);

/// Physical storage host identifier (used to enforce cross-host CRAQ placement).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct HostId(pub u32);

/// Physical rack identifier (used for cross-rack witnessing and rack-bounce exemptions).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct RackId(pub u16);

/// Permanent virtual `CRAQ Chain` identifier.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct ChainId(pub u32);

/// Dynamic `ColumnFamily` handle inside `zulufs-kv`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct CfId(pub u32);

/// Virtual allocator slice identifier (`0..V`, default `V = 16`) within a `Storage Target`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct SliceId(pub u8);

/// Logical Chunk address `(InodeId, chunk_index)` with an exact 12-byte big-endian key codec.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct ChunkId {
    pub inode_id: InodeId,
    pub chunk_index: u32,
}

impl ChunkId {
    /// Exact big-endian encoded byte length (`8 + 4 = 12 B`).
    pub const ENCODED_LEN: usize = 12;

    /// Creates a new [`ChunkId`].
    #[inline]
    pub const fn new(inode_id: InodeId, chunk_index: u32) -> Self {
        Self {
            inode_id,
            chunk_index,
        }
    }

    /// Encodes as big-endian `[inode_id_be8][chunk_index_be4]`.
    #[inline]
    pub fn to_be_bytes(self) -> [u8; Self::ENCODED_LEN] {
        let mut out = [0u8; Self::ENCODED_LEN];
        out[0..8].copy_from_slice(&self.inode_id.as_raw().to_be_bytes());
        out[8..12].copy_from_slice(&self.chunk_index.to_be_bytes());
        out
    }

    /// Decodes from big-endian `[inode_id_be8][chunk_index_be4]`.
    #[inline]
    pub fn from_be_bytes(bytes: [u8; Self::ENCODED_LEN]) -> Self {
        let inode_raw = u64::from_be_bytes(bytes[0..8].try_into().expect("slice len is 8"));
        let chunk_index = u32::from_be_bytes(bytes[8..12].try_into().expect("slice len is 4"));
        Self {
            inode_id: InodeId::from_raw(inode_raw),
            chunk_index,
        }
    }

    /// Decodes from a byte slice, verifying exact 12-byte length.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let arr: [u8; Self::ENCODED_LEN] = bytes.try_into().map_err(|_| {
            ZulufsError::Codec(format!(
                "ChunkId expects {} bytes, got {}",
                Self::ENCODED_LEN,
                bytes.len()
            ))
        })?;
        Ok(Self::from_be_bytes(arr))
    }

    /// Deterministically maps this chunk to one of `slice_count` virtual allocator slices via `xxh3_64`.
    pub fn virtual_slice(self, slice_count: u8) -> SliceId {
        assert!(slice_count > 0, "slice_count must be greater than zero");
        let hash = xxh3_64(&self.to_be_bytes());
        SliceId((hash % u64::from(slice_count)) as u8)
    }
}

/// Monotonically increasing CRAQ membership fencing epoch.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct ChainEpoch(pub u64);

/// Never-resetting per-slice 64-bit monotonic mutation sequence number stamped by `Head`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct SliceSeq(pub u64);

/// Lexicographically ordered `(ChainEpoch, SliceSeq)` chunk mutation version.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct ChunkVersion {
    pub epoch: ChainEpoch,
    pub seq: SliceSeq,
}

impl ChunkVersion {
    /// Zero / uninitialized version.
    pub const ZERO: Self = Self {
        epoch: ChainEpoch(0),
        seq: SliceSeq(0),
    };

    /// Exact big-endian encoded byte length (`8 + 8 = 16 B`).
    pub const ENCODED_LEN: usize = 16;

    /// Creates a new [`ChunkVersion`].
    #[inline]
    pub const fn new(epoch: ChainEpoch, seq: SliceSeq) -> Self {
        Self { epoch, seq }
    }

    /// Encodes as big-endian `[epoch_be8][seq_be8]`.
    #[inline]
    pub fn to_be_bytes(self) -> [u8; Self::ENCODED_LEN] {
        let mut out = [0u8; Self::ENCODED_LEN];
        out[0..8].copy_from_slice(&self.epoch.0.to_be_bytes());
        out[8..16].copy_from_slice(&self.seq.0.to_be_bytes());
        out
    }

    /// Decodes from big-endian `[epoch_be8][seq_be8]`.
    #[inline]
    pub fn from_be_bytes(bytes: [u8; Self::ENCODED_LEN]) -> Self {
        let epoch = u64::from_be_bytes(bytes[0..8].try_into().expect("slice len is 8"));
        let seq = u64::from_be_bytes(bytes[8..16].try_into().expect("slice len is 8"));
        Self {
            epoch: ChainEpoch(epoch),
            seq: SliceSeq(seq),
        }
    }

    /// Decodes from a byte slice, verifying exact 16-byte length.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let arr: [u8; Self::ENCODED_LEN] = bytes.try_into().map_err(|_| {
            ZulufsError::Codec(format!(
                "ChunkVersion expects {} bytes, got {}",
                Self::ENCODED_LEN,
                bytes.len()
            ))
        })?;
        Ok(Self::from_be_bytes(arr))
    }
}

/// Mount-Daemon-injected tenant namespace identifier for `Chunk KV`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct KvNamespaceId(pub u64);

/// Model weight/dtype/TP geometry layout salt for `Chunk KV`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct ModelLayoutSalt(pub u64);

/// 256-bit (`32 B`) composite content-addressed key for `Ephemeral1NoFsync` `Chunk KV`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct ChunkKvKey {
    pub namespace_id: KvNamespaceId,
    pub model_layout_salt: ModelLayoutSalt,
    pub prefix_hash_128: u128,
}

impl ChunkKvKey {
    /// Exact big-endian encoded byte length (`8 + 8 + 16 = 32 B`).
    pub const ENCODED_LEN: usize = 32;

    /// Creates a new 256-bit [`ChunkKvKey`].
    #[inline]
    pub const fn new(
        namespace_id: KvNamespaceId,
        model_layout_salt: ModelLayoutSalt,
        prefix_hash_128: u128,
    ) -> Self {
        Self {
            namespace_id,
            model_layout_salt,
            prefix_hash_128,
        }
    }

    /// Encodes as big-endian `[namespace_id_be8][model_layout_salt_be8][prefix_hash_128_be16]`.
    #[inline]
    pub fn to_be_bytes(self) -> [u8; Self::ENCODED_LEN] {
        let mut out = [0u8; Self::ENCODED_LEN];
        out[0..8].copy_from_slice(&self.namespace_id.0.to_be_bytes());
        out[8..16].copy_from_slice(&self.model_layout_salt.0.to_be_bytes());
        out[16..32].copy_from_slice(&self.prefix_hash_128.to_be_bytes());
        out
    }

    /// Decodes from big-endian 32-byte key representation.
    #[inline]
    pub fn from_be_bytes(bytes: [u8; Self::ENCODED_LEN]) -> Self {
        let namespace_id = u64::from_be_bytes(bytes[0..8].try_into().expect("slice len is 8"));
        let model_layout_salt =
            u64::from_be_bytes(bytes[8..16].try_into().expect("slice len is 8"));
        let prefix_hash_128 =
            u128::from_be_bytes(bytes[16..32].try_into().expect("slice len is 16"));
        Self {
            namespace_id: KvNamespaceId(namespace_id),
            model_layout_salt: ModelLayoutSalt(model_layout_salt),
            prefix_hash_128,
        }
    }

    /// Decodes from a byte slice, verifying exact 32-byte length.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let arr: [u8; Self::ENCODED_LEN] = bytes.try_into().map_err(|_| {
            ZulufsError::Codec(format!(
                "ChunkKvKey expects {} bytes, got {}",
                Self::ENCODED_LEN,
                bytes.len()
            ))
        })?;
        Ok(Self::from_be_bytes(arr))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_posix_path_enforces_byte_component_and_nul_limits() {
        assert_eq!(validate_posix_path("").unwrap(), 0);
        assert_eq!(validate_posix_path("/").unwrap(), 0);
        assert_eq!(validate_posix_path("///a//b/").unwrap(), 2);

        let exact_component = "c".repeat(MAX_POSIX_COMPONENT_BYTES);
        assert_eq!(validate_posix_path(&exact_component).unwrap(), 1);
        let over_component = "c".repeat(MAX_POSIX_COMPONENT_BYTES + 1);
        assert!(matches!(
            validate_posix_path(&over_component),
            Err(ZulufsError::InvalidArgument(_))
        ));

        let exact_components = vec!["a"; MAX_POSIX_PATH_COMPONENTS].join("/");
        assert_eq!(
            validate_posix_path(&exact_components).unwrap(),
            MAX_POSIX_PATH_COMPONENTS
        );
        let over_components = vec!["a"; MAX_POSIX_PATH_COMPONENTS + 1].join("/");
        assert!(matches!(
            validate_posix_path(&over_components),
            Err(ZulufsError::InvalidArgument(_))
        ));

        // Build an exact 4096-byte path with <= 255-byte components and <= 256 components.
        let mut exact_path = String::new();
        for _ in 0..16 {
            exact_path.push('/');
            exact_path.extend(std::iter::repeat_n('x', 255));
        }
        exact_path.truncate(MAX_POSIX_PATH_BYTES);
        assert_eq!(exact_path.len(), MAX_POSIX_PATH_BYTES);
        assert_eq!(validate_posix_path(&exact_path).unwrap(), 16);

        let mut over_path = exact_path.clone();
        over_path.push('z');
        assert_eq!(over_path.len(), MAX_POSIX_PATH_BYTES + 1);
        assert!(matches!(
            validate_posix_path(&over_path),
            Err(ZulufsError::InvalidArgument(_))
        ));

        assert!(matches!(
            validate_posix_path("/a\0b"),
            Err(ZulufsError::InvalidArgument(_))
        ));
    }
}
