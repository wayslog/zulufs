//! Drive-local `ChunkMetaStore` over `zulufs-kv` (`chunk_meta`, `tiny_kv`, `ephemeral_meta` CFs).
//!
//! Responsibilities:
//! - Full-value `Put` for `64 B` fast-path `LocalChunkMeta` records (`b"chk/" + chunk_id_be12`).
//! - Idempotent `12 B` `SliceSegMetaDelta` `RmwOp` mutations (`b"seg_meta/" + slice_id + seg_id_be2`),
//!   automatically truncated by `KvEngine`'s `4,096`-delta full-`Put` checkpointing.
//! - Fast `< 15 ms` startup recovery via `scan_prefix(chunk_meta, b"seg_meta/")`, plus online
//!   bitmap verification (`verify_bitmaps_online`) cross-checking all `LocalChunkMeta` rows.
//! - Monotonic per-slice `SliceSeq` persistence (`b"slice_seq/" + slice_id`).
//! - `< 2 ms` `O(1)` `truncate_cf(ephemeral_meta)` reset on startup.

use std::collections::BTreeMap;

use zulufs_common::{
    CfId, ChainId, ChunkId, ChunkKvKey, LocalChunkMeta, Result, SliceId, ZulufsError,
};
use zulufs_kv::{CfOptions, KvEngine, KvWriteBatch, RmwOp, SliceSegMeta, SliceSegMetaDelta};

/// Column family name for `LocalChunkMeta`, `SliceSegMeta`, and slice sequence watermarks.
pub const CF_CHUNK_META: &str = "chunk_meta";
/// Column family name for isolated write-once `v == 1` small files (`<= 64 KiB`).
pub const CF_TINY_KV: &str = "tiny_kv";
/// Column family name for WAL-bypass soft-state ephemeral metadata (wiped in `O(1)` on startup).
pub const CF_EPHEMERAL_META: &str = "ephemeral_meta";

/// Prefix for `LocalChunkMeta` point keys (`b"chk/" + ChunkId::to_be_bytes()`).
pub const CHUNK_META_PREFIX: &[u8] = b"chk/";
/// Prefix for `SliceSegMeta` bitmap keys (`b"seg_meta/" + slice_id_u8 + seg_id_be2`).
pub const SEG_META_PREFIX: &[u8] = b"seg_meta/";
/// Prefix for per-slice monotonic `SliceSeq` watermark keys (`b"slice_seq/" + slice_id_u8`).
pub const SLICE_SEQ_PREFIX: &[u8] = b"slice_seq/";
/// Prefix for redirected-chunk target chain hints (`b"redir/" + chunk_id_be12`).
pub const REDIRECT_HINT_PREFIX: &[u8] = b"redir/";

const EPHEM_TAG_CHUNK_KV: u8 = b'K';
const EPHEM_TAG_POSIX_CHUNK: u8 = b'C';

/// Exact encoded key length for `LocalChunkMeta` (`4 + 12 = 16 B`).
pub const CHUNK_META_KEY_LEN: usize = 4 + ChunkId::ENCODED_LEN;
/// Exact encoded key length for `SliceSegMeta` (`9 + 1 + 2 = 12 B`).
pub const SEG_META_KEY_LEN: usize = 9 + 1 + 2;
/// Exact encoded key length for per-slice `SliceSeq` watermark (`10 + 1 = 11 B`).
pub const SLICE_SEQ_KEY_LEN: usize = 10 + 1;

/// Encodes a `chunk_meta` key for `chunk_id` (`16 B`).
#[inline]
pub fn encode_chunk_meta_key(chunk_id: ChunkId) -> [u8; CHUNK_META_KEY_LEN] {
    let mut out = [0u8; CHUNK_META_KEY_LEN];
    out[0..4].copy_from_slice(CHUNK_META_PREFIX);
    out[4..16].copy_from_slice(&chunk_id.to_be_bytes());
    out
}

/// Decodes a `chunk_meta` key into [`ChunkId`].
pub fn decode_chunk_meta_key(bytes: &[u8]) -> Result<ChunkId> {
    if bytes.len() != CHUNK_META_KEY_LEN || &bytes[0..4] != CHUNK_META_PREFIX {
        return Err(ZulufsError::Codec(format!(
            "invalid chunk_meta key of length {}",
            bytes.len()
        )));
    }
    ChunkId::decode(&bytes[4..16])
}

/// Encodes a `SliceSegMeta` key (`b"seg_meta/" + slice_id + seg_id_be2`).
#[inline]
pub fn encode_seg_meta_key(slice_id: SliceId, segment_id: u16) -> [u8; SEG_META_KEY_LEN] {
    let mut out = [0u8; SEG_META_KEY_LEN];
    out[0..9].copy_from_slice(SEG_META_PREFIX);
    out[9] = slice_id.0;
    out[10..12].copy_from_slice(&segment_id.to_be_bytes());
    out
}

/// Decodes a `SliceSegMeta` key into `(SliceId, segment_id)`.
pub fn decode_seg_meta_key(bytes: &[u8]) -> Result<(SliceId, u16)> {
    if bytes.len() != SEG_META_KEY_LEN || &bytes[0..9] != SEG_META_PREFIX {
        return Err(ZulufsError::Codec(format!(
            "invalid seg_meta key of length {}",
            bytes.len()
        )));
    }
    let slice_id = SliceId(bytes[9]);
    let segment_id = u16::from_be_bytes(bytes[10..12].try_into().expect("len 2"));
    Ok((slice_id, segment_id))
}

/// Encodes a per-slice `SliceSeq` watermark key (`b"slice_seq/" + slice_id`).
#[inline]
pub fn encode_slice_seq_key(slice_id: SliceId) -> [u8; SLICE_SEQ_KEY_LEN] {
    let mut out = [0u8; SLICE_SEQ_KEY_LEN];
    out[0..10].copy_from_slice(SLICE_SEQ_PREFIX);
    out[10] = slice_id.0;
    out
}

/// Encodes a redirected-chunk target chain hint key (`b"redir/" + ChunkId::to_be_bytes()`).
#[inline]
pub fn encode_redirect_hint_key(chunk_id: ChunkId) -> [u8; 6 + ChunkId::ENCODED_LEN] {
    let mut out = [0u8; 6 + ChunkId::ENCODED_LEN];
    out[0..6].copy_from_slice(REDIRECT_HINT_PREFIX);
    out[6..18].copy_from_slice(&chunk_id.to_be_bytes());
    out
}

/// Encodes an ephemeral key for `ephemeral_meta` CF.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EphemeralKey {
    /// Content-addressed `256-bit` Inference KVCache block (`Chunk KV`).
    ChunkKv(ChunkKvKey),
    /// POSIX `Ephemeral1NoFsync` scratch chunk (`ChunkId`).
    PosixChunk(ChunkId),
}

impl EphemeralKey {
    /// Encodes into a compact deterministic CF key.
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Self::ChunkKv(k) => {
                let mut out = Vec::with_capacity(1 + ChunkKvKey::ENCODED_LEN);
                out.push(EPHEM_TAG_CHUNK_KV);
                out.extend_from_slice(&k.to_be_bytes());
                out
            }
            Self::PosixChunk(cid) => {
                let mut out = Vec::with_capacity(1 + ChunkId::ENCODED_LEN);
                out.push(EPHEM_TAG_POSIX_CHUNK);
                out.extend_from_slice(&cid.to_be_bytes());
                out
            }
        }
    }

    /// Deterministically maps this ephemeral key to a virtual allocator slice (`0..slice_count`).
    pub fn virtual_slice(&self, slice_count: u8) -> SliceId {
        assert!(slice_count > 0, "slice_count must be > 0");
        match self {
            Self::PosixChunk(cid) => cid.virtual_slice(slice_count),
            Self::ChunkKv(k) => {
                let h = xxhash_rust::xxh3::xxh3_64(&k.to_be_bytes());
                SliceId((h % u64::from(slice_count)) as u8)
            }
        }
    }
}

/// Persisted WAL-bypass metadata for a block stored in an Ephemeral `4 KiB` FIFO spill ring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EphemeralEntryMeta {
    pub segment_id: u16,
    pub ring_generation_block: u64,
    pub physical_offset: u64,
    pub byte_len: u32,
    pub block_count_4k: u32,
    pub xxh3_64_digest: u64,
}

impl EphemeralEntryMeta {
    /// Exact encoded length (`2 + 8 + 8 + 4 + 4 + 8 = 34 B`).
    pub const ENCODED_LEN: usize = 34;

    /// Encodes into a 34-byte little-endian array.
    pub fn encode(&self) -> [u8; Self::ENCODED_LEN] {
        let mut out = [0u8; Self::ENCODED_LEN];
        out[0..2].copy_from_slice(&self.segment_id.to_le_bytes());
        out[2..10].copy_from_slice(&self.ring_generation_block.to_le_bytes());
        out[10..18].copy_from_slice(&self.physical_offset.to_le_bytes());
        out[18..22].copy_from_slice(&self.byte_len.to_le_bytes());
        out[22..26].copy_from_slice(&self.block_count_4k.to_le_bytes());
        out[26..34].copy_from_slice(&self.xxh3_64_digest.to_le_bytes());
        out
    }

    /// Decodes from a 34-byte slice.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != Self::ENCODED_LEN {
            return Err(ZulufsError::Codec(format!(
                "EphemeralEntryMeta expects {} bytes, got {}",
                Self::ENCODED_LEN,
                bytes.len()
            )));
        }
        Ok(Self {
            segment_id: u16::from_le_bytes(bytes[0..2].try_into().expect("2")),
            ring_generation_block: u64::from_le_bytes(bytes[2..10].try_into().expect("8")),
            physical_offset: u64::from_le_bytes(bytes[10..18].try_into().expect("8")),
            byte_len: u32::from_le_bytes(bytes[18..22].try_into().expect("4")),
            block_count_4k: u32::from_le_bytes(bytes[22..26].try_into().expect("4")),
            xxh3_64_digest: u64::from_le_bytes(bytes[26..34].try_into().expect("8")),
        })
    }
}

/// Column-family handles opened on the drive-local `KvEngine`.
#[derive(Debug, Clone, Copy)]
pub struct StorageCfHandles {
    pub chunk_meta: CfId,
    pub tiny_kv: CfId,
    pub ephemeral_meta: CfId,
}

/// Drive-local metadata accessor wrapping `chunk_meta` + `ephemeral_meta` CFs.
#[derive(Debug, Clone)]
pub struct ChunkMetaStore {
    cfs: StorageCfHandles,
}

impl ChunkMetaStore {
    /// Ensures `chunk_meta`, `tiny_kv`, and `ephemeral_meta` CFs exist with their exact ADR-0001/0002
    /// storage policies and returns `(ChunkMetaStore, StorageCfHandles)`.
    pub async fn initialize<K: KvEngine>(kv: &K) -> Result<(Self, StorageCfHandles)> {
        let chunk_meta = kv.create_cf(CF_CHUNK_META, CfOptions::point_meta()).await?;
        let tiny_kv = kv
            .create_cf(CF_TINY_KV, CfOptions::isolated_payload())
            .await?;
        let ephemeral_meta = kv
            .create_cf(CF_EPHEMERAL_META, CfOptions::ephemeral())
            .await?;
        let cfs = StorageCfHandles {
            chunk_meta,
            tiny_kv,
            ephemeral_meta,
        };
        Ok((Self { cfs }, cfs))
    }

    /// Returns the CF handles.
    #[inline]
    pub const fn cfs(&self) -> StorageCfHandles {
        self.cfs
    }

    /// Executes `< 2 ms` `O(1)` reset of `ephemeral_meta` CF on startup (`ADR-0005`).
    pub async fn reset_ephemeral_cf<K: KvEngine>(&self, kv: &K) -> Result<()> {
        kv.truncate_cf(self.cfs.ephemeral_meta).await
    }

    /// Recovers all persisted `SliceSegMeta` records via bounded `scan_prefix(chunk_meta, b"seg_meta/")`.
    pub async fn recover_all_seg_metas<K: KvEngine>(
        &self,
        kv: &K,
    ) -> Result<BTreeMap<(SliceId, u16), SliceSegMeta>> {
        let rows = kv.scan_prefix(self.cfs.chunk_meta, SEG_META_PREFIX).await?;
        let mut out = BTreeMap::new();
        for (key, val) in rows {
            let (slice_id, seg_id) = decode_seg_meta_key(&key)?;
            let meta = SliceSegMeta::decode(&val)?;
            out.insert((slice_id, seg_id), meta);
        }
        Ok(out)
    }

    /// Reads the persisted monotonic `SliceSeq` watermark for `slice_id`, if any.
    pub async fn load_slice_seq_watermark<K: KvEngine>(
        &self,
        kv: &K,
        slice_id: SliceId,
    ) -> Result<u64> {
        let key = encode_slice_seq_key(slice_id);
        match kv.get(self.cfs.chunk_meta, &key).await? {
            Some(bytes) if bytes.len() == 8 => {
                Ok(u64::from_le_bytes(bytes[..8].try_into().expect("len 8")))
            }
            Some(bytes) => Err(ZulufsError::Codec(format!(
                "corrupt slice_seq watermark length {}",
                bytes.len()
            ))),
            None => Ok(0),
        }
    }

    /// Point lookup of `LocalChunkMeta` for `chunk_id` (sync `Poll::Ready` on `BlockCache` hit).
    pub async fn get_chunk_meta<K: KvEngine>(
        &self,
        kv: &K,
        chunk_id: ChunkId,
    ) -> Result<Option<LocalChunkMeta>> {
        let key = encode_chunk_meta_key(chunk_id);
        let Some(raw) = kv.get(self.cfs.chunk_meta, &key).await? else {
            return Ok(None);
        };
        Ok(Some(LocalChunkMeta::decode(&raw)?))
    }

    /// Scans all `LocalChunkMeta` records (`b"chk/"`) for online bitmap verification / repair.
    pub async fn scan_all_chunk_metas<K: KvEngine>(
        &self,
        kv: &K,
    ) -> Result<Vec<(ChunkId, LocalChunkMeta)>> {
        let rows = kv
            .scan_prefix(self.cfs.chunk_meta, CHUNK_META_PREFIX)
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for (key, val) in rows {
            let chunk_id = decode_chunk_meta_key(&key)?;
            let meta = LocalChunkMeta::decode(&val)?;
            out.push((chunk_id, meta));
        }
        Ok(out)
    }

    /// Stages a full-value `Put` of `LocalChunkMeta` in `batch`.
    pub fn stage_put_chunk_meta<B: KvWriteBatch>(
        &self,
        batch: &mut B,
        chunk_id: ChunkId,
        meta: &LocalChunkMeta,
    ) -> Result<()> {
        let key = encode_chunk_meta_key(chunk_id);
        let encoded = meta.encode()?;
        batch.put(self.cfs.chunk_meta, &key, &encoded);
        Ok(())
    }

    /// Stages deletion of a `LocalChunkMeta` key in `batch`.
    pub fn stage_delete_chunk_meta<B: KvWriteBatch>(&self, batch: &mut B, chunk_id: ChunkId) {
        let key = encode_chunk_meta_key(chunk_id);
        batch.delete(self.cfs.chunk_meta, &key);
        let redir_key = encode_redirect_hint_key(chunk_id);
        batch.delete(self.cfs.chunk_meta, &redir_key);
    }

    /// Stages a redirected-chunk target `ChainId` hint alongside `CHUNK_STATE_REDIRECTED_TOMBSTONE`.
    pub fn stage_put_redirect_hint<B: KvWriteBatch>(
        &self,
        batch: &mut B,
        chunk_id: ChunkId,
        new_chain_id: ChainId,
    ) {
        let key = encode_redirect_hint_key(chunk_id);
        batch.put(self.cfs.chunk_meta, &key, &new_chain_id.0.to_le_bytes());
    }

    /// Reads the redirected target `ChainId` hint for `chunk_id`, if present.
    pub async fn get_redirect_hint<K: KvEngine>(
        &self,
        kv: &K,
        chunk_id: ChunkId,
    ) -> Result<Option<ChainId>> {
        let key = encode_redirect_hint_key(chunk_id);
        let Some(raw) = kv.get(self.cfs.chunk_meta, &key).await? else {
            return Ok(None);
        };
        if raw.len() != 4 {
            return Ok(None);
        }
        Ok(Some(ChainId(u32::from_le_bytes(
            raw[..4].try_into().expect("len 4"),
        ))))
    }

    /// Stages an initial full-value `Put` for a newly created `SliceSegMeta`.
    pub fn stage_put_seg_meta_base<B: KvWriteBatch>(
        &self,
        batch: &mut B,
        slice_id: SliceId,
        segment_id: u16,
        meta: &SliceSegMeta,
    ) {
        let key = encode_seg_meta_key(slice_id, segment_id);
        let encoded = meta.encode();
        batch.put(self.cfs.chunk_meta, &key, &encoded);
    }

    /// Stages one or more exact `12 B` `SliceSegMetaDelta` operations via `RmwOp::SliceSegMetaDelta`.
    ///
    /// Multiple deltas targeting the same `(slice_id, segment_id)` are packed into one contiguous
    /// `12 * N` byte operand, and `KvEngine` automatically truncates with a full base `Put` every
    /// `4,096` mutations per key.
    pub fn stage_seg_meta_deltas<B: KvWriteBatch>(
        &self,
        batch: &mut B,
        slice_id: SliceId,
        deltas: &[(u16, SliceSegMetaDelta)],
    ) {
        if deltas.is_empty() {
            return;
        }
        let mut by_seg: BTreeMap<u16, Vec<u8>> = BTreeMap::new();
        for &(seg_id, delta) in deltas {
            by_seg
                .entry(seg_id)
                .or_default()
                .extend_from_slice(&delta.encode());
        }
        for (seg_id, packed) in by_seg {
            let key = encode_seg_meta_key(slice_id, seg_id);
            batch.rmw(self.cfs.chunk_meta, &key, RmwOp::SliceSegMetaDelta, &packed);
        }
    }

    /// Stages the updated per-slice monotonic `SliceSeq` watermark in `batch`.
    pub fn stage_slice_seq_watermark<B: KvWriteBatch>(
        &self,
        batch: &mut B,
        slice_id: SliceId,
        seq: u64,
    ) {
        let key = encode_slice_seq_key(slice_id);
        batch.put(self.cfs.chunk_meta, &key, &seq.to_le_bytes());
    }

    /// Writes WAL-bypass ephemeral block metadata into `ephemeral_meta` CF.
    pub async fn put_ephemeral_meta<K: KvEngine>(
        &self,
        kv: &K,
        key: &EphemeralKey,
        meta: &EphemeralEntryMeta,
    ) -> Result<()> {
        kv.put(self.cfs.ephemeral_meta, &key.encode(), &meta.encode())
            .await
    }

    /// Reads ephemeral block metadata from `ephemeral_meta` CF.
    pub async fn get_ephemeral_meta<K: KvEngine>(
        &self,
        kv: &K,
        key: &EphemeralKey,
    ) -> Result<Option<EphemeralEntryMeta>> {
        let Some(raw) = kv.get(self.cfs.ephemeral_meta, &key.encode()).await? else {
            return Ok(None);
        };
        Ok(Some(EphemeralEntryMeta::decode(&raw)?))
    }

    /// Deletes ephemeral block metadata from `ephemeral_meta` CF.
    pub async fn delete_ephemeral_meta<K: KvEngine>(
        &self,
        kv: &K,
        key: &EphemeralKey,
    ) -> Result<()> {
        kv.delete(self.cfs.ephemeral_meta, &key.encode()).await
    }
}
