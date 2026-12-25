//! End-to-end Castagnoli `CRC32C` block checksums, `TinyKvHeader` (`320 B`, `64 B`-aligned),
//! ephemeral `xxh3_64` whole-block digests, and `63-bit` signed-safe `DirCursor`.

use serde::{Deserialize, Serialize};
use xxhash_rust::xxh3::xxh3_64;

use crate::error::{Result, ZulufsError};
use crate::ids::{CRC_BLOCK_SIZE_BYTES, ChainEpoch, ChunkVersion, SliceSeq, TINY_KV_MAX_BYTES};

/// Magic tag for [`TinyKvHeader`] (`"ZTKV"`).
pub const TINY_KV_HEADER_MAGIC: u32 = 0x5A54_4B56;
/// Current wire/on-disk version of [`TinyKvHeader`].
pub const TINY_KV_HEADER_VERSION: u16 = 1;
/// Number of `4 KiB` CRC32C slots in [`TinyKvHeader`] (`16 * 4 KiB = 64 KiB`).
pub const TINY_KV_MAX_CRC_BLOCKS: usize = TINY_KV_MAX_BYTES / CRC_BLOCK_SIZE_BYTES;

static ZERO_BLOCK_4K: [u8; CRC_BLOCK_SIZE_BYTES] = [0u8; CRC_BLOCK_SIZE_BYTES];

/// Computes Castagnoli `CRC32C` over a `<= 4 KiB` block, virtually zero-padding any tail `< 4096 B`.
#[inline]
pub fn crc32c_block_4k(block: &[u8]) -> u32 {
    assert!(
        block.len() <= CRC_BLOCK_SIZE_BYTES,
        "crc32c_block_4k expects <= {CRC_BLOCK_SIZE_BYTES} bytes, got {}",
        block.len()
    );
    let crc = crc32c::crc32c(block);
    let pad = CRC_BLOCK_SIZE_BYTES - block.len();
    if pad > 0 {
        crc32c::crc32c_append(crc, &ZERO_BLOCK_4K[..pad])
    } else {
        crc
    }
}

/// Computes byte-exact Castagnoli `CRC32C` without padding (used for unaligned `edge_crc32c`).
#[inline]
pub fn crc32c_exact(bytes: &[u8]) -> u32 {
    crc32c::crc32c(bytes)
}

/// Computes per-`4 KiB` `CRC32C` checksums for a sub-block payload (tail `< 4 KiB` zero-padded).
pub fn compute_subblock_crc_vec(data: &[u8]) -> Vec<u32> {
    data.chunks(CRC_BLOCK_SIZE_BYTES)
        .map(crc32c_block_4k)
        .collect()
}

/// Verifies `data` against a slice of per-`4 KiB` Castagnoli `CRC32C` checksums.
pub fn verify_subblock_crcs(data: &[u8], expected_crcs: &[u32]) -> Result<()> {
    let block_count = data.chunks(CRC_BLOCK_SIZE_BYTES).len();
    if block_count != expected_crcs.len() {
        return Err(ZulufsError::InvalidArgument(format!(
            "sub-block CRC count mismatch: data has {block_count} 4 KiB blocks, expected_crcs has {}",
            expected_crcs.len()
        )));
    }
    for (idx, (block, &expected)) in data
        .chunks(CRC_BLOCK_SIZE_BYTES)
        .zip(expected_crcs.iter())
        .enumerate()
    {
        let actual = crc32c_block_4k(block);
        if actual != expected {
            return Err(ZulufsError::ChecksumMismatch {
                expected,
                actual,
                block_index: idx as u32,
            });
        }
    }
    Ok(())
}

/// Exact `320 B`, `64 B`-aligned header prefixed to every sealed `TinyKV` (`<= 64 KiB`) record.
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TinyKvHeader {
    pub magic: u32,
    pub version: u16,
    pub flags: u16,
    pub chunk_version_epoch: u64,
    pub chunk_version_seq: u64,
    pub logical_len: u32,
    pub truncate_seq: u32,
    pub block_crc32c: [u32; TINY_KV_MAX_CRC_BLOCKS],
    pub header_crc32c: u32,
    pub reserved: [u8; 220],
}

const _: () = assert!(std::mem::size_of::<TinyKvHeader>() == 320);
const _: () = assert!(std::mem::align_of::<TinyKvHeader>() == 64);

impl TinyKvHeader {
    /// Exact encoded byte size (`320 B`).
    pub const ENCODED_LEN: usize = 320;

    /// Builds a [`TinyKvHeader`] with populated `4 KiB` block `CRC32C`s and `header_crc32c`.
    pub fn for_payload(
        chunk_version: ChunkVersion,
        truncate_seq: u32,
        flags: u16,
        payload: &[u8],
    ) -> Result<Self> {
        if payload.len() > TINY_KV_MAX_BYTES {
            return Err(ZulufsError::InvalidArgument(format!(
                "TinyKV payload {} B exceeds maximum {} B",
                payload.len(),
                TINY_KV_MAX_BYTES
            )));
        }
        let mut block_crc32c = [0u32; TINY_KV_MAX_CRC_BLOCKS];
        for (idx, block) in payload.chunks(CRC_BLOCK_SIZE_BYTES).enumerate() {
            block_crc32c[idx] = crc32c_block_4k(block);
        }
        let mut header = Self {
            magic: TINY_KV_HEADER_MAGIC,
            version: TINY_KV_HEADER_VERSION,
            flags,
            chunk_version_epoch: chunk_version.epoch.0,
            chunk_version_seq: chunk_version.seq.0,
            logical_len: payload.len() as u32,
            truncate_seq,
            block_crc32c,
            header_crc32c: 0,
            reserved: [0u8; 220],
        };
        let mut raw = [0u8; Self::ENCODED_LEN];
        header.encode_into(&mut raw);
        header.header_crc32c = u32::from_le_bytes(raw[96..100].try_into().expect("len 4"));
        Ok(header)
    }

    /// Returns the embedded [`ChunkVersion`].
    #[inline]
    pub const fn chunk_version(&self) -> ChunkVersion {
        ChunkVersion {
            epoch: ChainEpoch(self.chunk_version_epoch),
            seq: SliceSeq(self.chunk_version_seq),
        }
    }

    /// Encodes into a `320 B` buffer and computes `header_crc32c` over the entire header.
    pub fn encode_into(&self, out: &mut [u8; Self::ENCODED_LEN]) {
        out[0..4].copy_from_slice(&self.magic.to_le_bytes());
        out[4..6].copy_from_slice(&self.version.to_le_bytes());
        out[6..8].copy_from_slice(&self.flags.to_le_bytes());
        out[8..16].copy_from_slice(&self.chunk_version_epoch.to_le_bytes());
        out[16..24].copy_from_slice(&self.chunk_version_seq.to_le_bytes());
        out[24..28].copy_from_slice(&self.logical_len.to_le_bytes());
        out[28..32].copy_from_slice(&self.truncate_seq.to_le_bytes());
        for (idx, crc) in self.block_crc32c.iter().enumerate() {
            let start = 32 + idx * 4;
            out[start..start + 4].copy_from_slice(&crc.to_le_bytes());
        }
        out[96..100].fill(0);
        out[100..320].copy_from_slice(&self.reserved);
        let computed = crc32c::crc32c(out);
        out[96..100].copy_from_slice(&computed.to_le_bytes());
    }

    /// Decodes a `320 B` buffer, verifying magic, version, `logical_len`, and `header_crc32c`.
    pub fn decode_from(raw: &[u8; Self::ENCODED_LEN]) -> Result<Self> {
        let magic = u32::from_le_bytes(raw[0..4].try_into().expect("len 4"));
        if magic != TINY_KV_HEADER_MAGIC {
            return Err(ZulufsError::Codec(format!(
                "invalid TinyKvHeader magic: expected {TINY_KV_HEADER_MAGIC:#010x}, got {magic:#010x}"
            )));
        }
        let version = u16::from_le_bytes(raw[4..6].try_into().expect("len 2"));
        if version != TINY_KV_HEADER_VERSION {
            return Err(ZulufsError::Codec(format!(
                "unsupported TinyKvHeader version {version}"
            )));
        }
        let expected_crc = u32::from_le_bytes(raw[96..100].try_into().expect("len 4"));
        let mut scratch = *raw;
        scratch[96..100].fill(0);
        let actual_crc = crc32c::crc32c(&scratch);
        if actual_crc != expected_crc {
            return Err(ZulufsError::ChecksumMismatch {
                expected: expected_crc,
                actual: actual_crc,
                block_index: u32::MAX,
            });
        }
        let logical_len = u32::from_le_bytes(raw[24..28].try_into().expect("len 4"));
        if logical_len as usize > TINY_KV_MAX_BYTES {
            return Err(ZulufsError::Codec(format!(
                "TinyKvHeader logical_len {logical_len} exceeds maximum {TINY_KV_MAX_BYTES}"
            )));
        }
        let mut block_crc32c = [0u32; TINY_KV_MAX_CRC_BLOCKS];
        for (idx, slot) in block_crc32c.iter_mut().enumerate() {
            let start = 32 + idx * 4;
            *slot = u32::from_le_bytes(raw[start..start + 4].try_into().expect("len 4"));
        }
        let mut reserved = [0u8; 220];
        reserved.copy_from_slice(&raw[100..320]);
        Ok(Self {
            magic,
            version,
            flags: u16::from_le_bytes(raw[6..8].try_into().expect("len 2")),
            chunk_version_epoch: u64::from_le_bytes(raw[8..16].try_into().expect("len 8")),
            chunk_version_seq: u64::from_le_bytes(raw[16..24].try_into().expect("len 8")),
            logical_len,
            truncate_seq: u32::from_le_bytes(raw[28..32].try_into().expect("len 4")),
            block_crc32c,
            header_crc32c: expected_crc,
            reserved,
        })
    }

    /// Verifies that `payload` matches `self.logical_len` and every populated `4 KiB` `CRC32C`.
    pub fn verify_payload(&self, payload: &[u8]) -> Result<()> {
        if payload.len() != self.logical_len as usize {
            return Err(ZulufsError::InvalidArgument(format!(
                "TinyKV payload length mismatch: header declares {} B, got {} B",
                self.logical_len,
                payload.len()
            )));
        }
        let used_blocks = payload.chunks(CRC_BLOCK_SIZE_BYTES).len();
        verify_subblock_crcs(payload, &self.block_crc32c[..used_blocks])
    }
}

/// Computes whole-block `xxh3_64` digest for `Ephemeral1NoFsync` `Chunk KV` / scratch blocks.
#[inline]
pub fn ephemeral_block_xxh3_64(data: &[u8]) -> u64 {
    xxh3_64(data)
}

/// Verifies an ephemeral block's whole-block `xxh3_64` digest to prevent silent `NaN` poisoning.
#[inline]
pub fn verify_ephemeral_block_xxh3_64(data: &[u8], expected: u64) -> Result<()> {
    let actual = ephemeral_block_xxh3_64(data);
    if actual != expected {
        return Err(ZulufsError::EphemeralDigestMismatch { expected, actual });
    }
    Ok(())
}

/// Canonical 16-bit filename partition hash: `(xxh3_64(name) >> 48) as u16`.
#[inline]
pub fn dir_name_hash16(name: &[u8]) -> u16 {
    (xxh3_64(name) >> 48) as u16
}

/// Maximum 15-bit tie-breaker index inside a [`DirCursor`].
pub const MAX_DIR_CURSOR_TIE_IDX: u16 = 0x7FFF;

/// 63-bit signed-safe directory listing cursor (`bit 63 == 0`).
///
/// Bit layout: `[0 (1b) | hash_pos (15b) | name_prefix_be4 (32b) | hash_lsb (1b) | tie_idx (15b)]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize)]
pub struct DirCursor(pub u64);

impl DirCursor {
    /// Cursor representing the beginning of a directory listing.
    pub const START: Self = Self(0);

    /// Encodes `(hash16, name_prefix_be4, tie_idx)` into a signed-safe 63-bit [`DirCursor`].
    pub fn encode(hash16: u16, name_prefix_be4: u32, tie_idx: u16) -> Result<Self> {
        if tie_idx > MAX_DIR_CURSOR_TIE_IDX {
            return Err(ZulufsError::InvalidArgument(format!(
                "DirCursor tie_idx {tie_idx:#x} exceeds 15-bit maximum {MAX_DIR_CURSOR_TIE_IDX:#x}"
            )));
        }
        let hash_pos = u64::from(hash16 >> 1);
        let hash_lsb = u64::from(hash16 & 1);
        let raw = (hash_pos << 48)
            | (u64::from(name_prefix_be4) << 16)
            | (hash_lsb << 15)
            | u64::from(tie_idx);
        debug_assert_eq!(raw >> 63, 0);
        Ok(Self(raw))
    }

    /// Encodes a [`DirCursor`] directly from a filename and collision `tie_idx`.
    pub fn from_name(name: &[u8], tie_idx: u16) -> Result<Self> {
        let hash16 = dir_name_hash16(name);
        let mut prefix = [0u8; 4];
        let copy_len = name.len().min(4);
        prefix[..copy_len].copy_from_slice(&name[..copy_len]);
        let name_prefix_be4 = u32::from_be_bytes(prefix);
        Self::encode(hash16, name_prefix_be4, tie_idx)
    }

    /// Wraps a raw `u64`, rejecting negative/64-bit values with bit 63 set.
    pub fn from_raw(raw: u64) -> Result<Self> {
        if (raw >> 63) != 0 {
            return Err(ZulufsError::InvalidArgument(format!(
                "DirCursor raw value {raw:#018x} has bit 63 set"
            )));
        }
        Ok(Self(raw))
    }

    /// Returns the underlying raw `u64` (guaranteed `< 2^63`).
    #[inline]
    pub const fn as_raw(self) -> u64 {
        self.0
    }

    /// Decodes into `(hash16, name_prefix_be4, tie_idx)`, verifying bit 63 is zero.
    pub fn decode(self) -> Result<(u16, u32, u16)> {
        if (self.0 >> 63) != 0 {
            return Err(ZulufsError::Codec(format!(
                "invalid DirCursor {:#018x}: bit 63 must be 0",
                self.0
            )));
        }
        let hash_pos = ((self.0 >> 48) & 0x7FFF) as u16;
        let name_prefix_be4 = ((self.0 >> 16) & 0xFFFF_FFFF) as u32;
        let hash_lsb = ((self.0 >> 15) & 1) as u16;
        let tie_idx = (self.0 & 0x7FFF) as u16;
        let hash16 = (hash_pos << 1) | hash_lsb;
        Ok((hash16, name_prefix_be4, tie_idx))
    }
}
