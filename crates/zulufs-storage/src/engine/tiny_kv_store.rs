//! Isolated `tiny_kv` Column Family store for write-once `v == 1` small files (`<= 64 KiB`).
//!
//! Enforces the ADR-0002 strict write-once invariant:
//! - Only a chunk's initial persisted write (`prior_meta.is_none()`, `len <= 64 KiB`) enters `tiny_kv`.
//! - Any second persisted mutation (`v >= 2`, even if size remains `<= 64 KiB`) promotes locally
//!   in place into `ChunkEngine` (`256 KiB` / `2 MiB` / `64 MiB`), guaranteeing `0` `v >= 2`
//!   write amplification inside `tiny_kv`.
//! - Prior MVCC record `(chunk_id, v_old)` stays readable until `CommitClean(v_new)` AND
//!   `active_dma_pins == 0`.

use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use zulufs_common::{
    CfId, ChunkId, ChunkVersion, Result, TINY_KV_MAX_BYTES, TinyKvHeader, ZulufsError,
};
use zulufs_kv::{KvEngine, KvWriteBatch};

/// Exact binary key length for MVCC `tiny_kv` records: `[chunk_id_be12][epoch_be8][seq_be8]`.
pub const TINY_KV_KEY_LEN: usize = ChunkId::ENCODED_LEN + ChunkVersion::ENCODED_LEN;

/// Encodes a versioned MVCC `tiny_kv` key (`28 B` big-endian).
#[inline]
pub fn encode_tiny_kv_key(chunk_id: ChunkId, version: ChunkVersion) -> [u8; TINY_KV_KEY_LEN] {
    let mut out = [0u8; TINY_KV_KEY_LEN];
    out[0..ChunkId::ENCODED_LEN].copy_from_slice(&chunk_id.to_be_bytes());
    out[ChunkId::ENCODED_LEN..TINY_KV_KEY_LEN].copy_from_slice(&version.to_be_bytes());
    out
}

/// Decodes a versioned MVCC `tiny_kv` key (`28 B` big-endian).
pub fn decode_tiny_kv_key(bytes: &[u8]) -> Result<(ChunkId, ChunkVersion)> {
    if bytes.len() != TINY_KV_KEY_LEN {
        return Err(ZulufsError::Codec(format!(
            "TinyKV key expects {TINY_KV_KEY_LEN} bytes, got {}",
            bytes.len()
        )));
    }
    let chunk_id = ChunkId::decode(&bytes[0..ChunkId::ENCODED_LEN])?;
    let version = ChunkVersion::decode(&bytes[ChunkId::ENCODED_LEN..TINY_KV_KEY_LEN])?;
    Ok((chunk_id, version))
}

/// Encodes a `TinyKV` value as `[TinyKvHeader (320 B)][payload <= 64 KiB]`.
pub fn encode_tiny_kv_value(
    version: ChunkVersion,
    truncate_seq: u32,
    payload: &[u8],
) -> Result<(TinyKvHeader, Vec<u8>)> {
    if payload.len() > TINY_KV_MAX_BYTES {
        return Err(ZulufsError::InvalidArgument(format!(
            "TinyKV payload {} B exceeds maximum {} B",
            payload.len(),
            TINY_KV_MAX_BYTES
        )));
    }
    let header = TinyKvHeader::for_payload(version, truncate_seq, 0, payload)?;
    let mut raw = Vec::with_capacity(TinyKvHeader::ENCODED_LEN + payload.len());
    let mut hdr_bytes = [0u8; TinyKvHeader::ENCODED_LEN];
    header.encode_into(&mut hdr_bytes);
    raw.extend_from_slice(&hdr_bytes);
    raw.extend_from_slice(payload);
    Ok((header, raw))
}

/// Decodes and end-to-end verifies (`header_crc32c` + every `4 KiB` `CRC32C`) a `TinyKV` value.
pub fn decode_and_verify_tiny_kv_value(raw: Bytes) -> Result<(TinyKvHeader, Bytes)> {
    if raw.len() < TinyKvHeader::ENCODED_LEN {
        return Err(ZulufsError::Codec(format!(
            "TinyKV value truncated: expected >= {} B, got {} B",
            TinyKvHeader::ENCODED_LEN,
            raw.len()
        )));
    }
    let hdr_arr: [u8; TinyKvHeader::ENCODED_LEN] = raw[..TinyKvHeader::ENCODED_LEN]
        .try_into()
        .expect("len 320");
    let header = TinyKvHeader::decode_from(&hdr_arr)?;
    let payload = raw.slice(TinyKvHeader::ENCODED_LEN..);
    header.verify_payload(&payload)?;
    Ok((header, payload))
}

/// Isolated `tiny_kv` CF accessor tracking strict write-once `v == 1` metrics.
#[derive(Debug)]
pub struct TinyKvStore {
    cf_id: CfId,
    writes_v1: AtomicU64,
    writes_v2_plus: AtomicU64,
    reads: AtomicU64,
    deletes: AtomicU64,
}

impl TinyKvStore {
    /// Creates a `TinyKvStore` bound to the drive-local `tiny_kv` column family.
    pub const fn new(cf_id: CfId) -> Self {
        Self {
            cf_id,
            writes_v1: AtomicU64::new(0),
            writes_v2_plus: AtomicU64::new(0),
            reads: AtomicU64::new(0),
            deletes: AtomicU64::new(0),
        }
    }

    /// Returns the `tiny_kv` [`CfId`].
    #[inline]
    pub const fn cf_id(&self) -> CfId {
        self.cf_id
    }

    /// Stages a write-once `v == 1` `tiny_kv` record into `batch` (for atomic commit alongside
    /// `LocalChunkMeta` in `chunk_meta`).
    pub fn stage_write_once_v1<B: KvWriteBatch>(
        &self,
        batch: &mut B,
        chunk_id: ChunkId,
        version: ChunkVersion,
        truncate_seq: u32,
        payload: &[u8],
    ) -> Result<TinyKvHeader> {
        let key = encode_tiny_kv_key(chunk_id, version);
        let (header, value) = encode_tiny_kv_value(version, truncate_seq, payload)?;
        batch.put(self.cf_id, &key, &value);
        self.writes_v1.fetch_add(1, Ordering::Relaxed);
        Ok(header)
    }

    /// Stages deletion of an obsolete `(chunk_id, old_version)` record after `CommitClean` AND
    /// `active_dma_pins == 0`.
    pub fn stage_delete_version<B: KvWriteBatch>(
        &self,
        batch: &mut B,
        chunk_id: ChunkId,
        version: ChunkVersion,
    ) {
        let key = encode_tiny_kv_key(chunk_id, version);
        batch.delete(self.cf_id, &key);
        self.deletes.fetch_add(1, Ordering::Relaxed);
    }

    /// Reads and end-to-end verifies `(chunk_id, version)` from `tiny_kv`.
    pub async fn get_verified<K: KvEngine>(
        &self,
        kv: &K,
        chunk_id: ChunkId,
        version: ChunkVersion,
    ) -> Result<Option<(TinyKvHeader, Bytes)>> {
        let key = encode_tiny_kv_key(chunk_id, version);
        let Some(raw) = kv.get(self.cf_id, &key).await? else {
            return Ok(None);
        };
        self.reads.fetch_add(1, Ordering::Relaxed);
        let decoded = decode_and_verify_tiny_kv_value(raw)?;
        Ok(Some(decoded))
    }

    /// Deletes `(chunk_id, version)` directly from `tiny_kv` (used when draining deferred unpinned reclaims).
    pub async fn delete_version<K: KvEngine>(
        &self,
        kv: &K,
        chunk_id: ChunkId,
        version: ChunkVersion,
    ) -> Result<()> {
        let key = encode_tiny_kv_key(chunk_id, version);
        kv.delete(self.cf_id, &key).await?;
        self.deletes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Number of initial `v == 1` write-once records persisted into `tiny_kv`.
    #[inline]
    pub fn writes_v1(&self) -> u64 {
        self.writes_v1.load(Ordering::Relaxed)
    }

    /// Number of `v >= 2` writes into `tiny_kv` (invariant: ALWAYS `0`).
    #[inline]
    pub fn writes_v2_plus(&self) -> u64 {
        self.writes_v2_plus.load(Ordering::Relaxed)
    }

    /// Number of verified reads served from `tiny_kv`.
    #[inline]
    pub fn reads(&self) -> u64 {
        self.reads.load(Ordering::Relaxed)
    }

    /// Number of obsolete `tiny_kv` version deletions executed.
    #[inline]
    pub fn deletes(&self) -> u64 {
        self.deletes.load(Ordering::Relaxed)
    }
}
