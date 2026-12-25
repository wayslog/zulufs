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
use zulufs_common::{CfId, ChainId, ChunkId, ChunkVersion, Result, TinyKvHeader, ZulufsError};
use zulufs_kv::{KvEngine, KvWriteBatch};

/// Exact binary key length for chain-scoped MVCC `tiny_kv` records:
/// `[chain_id_be4][chunk_id_be12][epoch_be8][seq_be8]`.
pub const TINY_KV_KEY_LEN: usize = 4 + ChunkId::ENCODED_LEN + ChunkVersion::ENCODED_LEN;

/// Encodes a chain-scoped versioned MVCC `tiny_kv` key (`32 B` big-endian).
#[inline]
pub fn encode_tiny_kv_key(
    chain_id: ChainId,
    chunk_id: ChunkId,
    version: ChunkVersion,
) -> [u8; TINY_KV_KEY_LEN] {
    let mut out = [0u8; TINY_KV_KEY_LEN];
    out[0..4].copy_from_slice(&chain_id.0.to_be_bytes());
    out[4..4 + ChunkId::ENCODED_LEN].copy_from_slice(&chunk_id.to_be_bytes());
    out[4 + ChunkId::ENCODED_LEN..TINY_KV_KEY_LEN].copy_from_slice(&version.to_be_bytes());
    out
}

/// Encodes a `TinyKV` value as `[TinyKvHeader (320 B)][payload <= 64 KiB]`.
pub fn encode_tiny_kv_value(
    version: ChunkVersion,
    truncate_seq: u32,
    payload: &[u8],
) -> Result<(TinyKvHeader, Vec<u8>)> {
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
    reads: AtomicU64,
    deletes: AtomicU64,
}

impl TinyKvStore {
    /// Creates a `TinyKvStore` bound to the drive-local `tiny_kv` column family.
    pub const fn new(cf_id: CfId) -> Self {
        Self {
            cf_id,
            writes_v1: AtomicU64::new(0),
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
        chain_id: ChainId,
        chunk_id: ChunkId,
        version: ChunkVersion,
        truncate_seq: u32,
        payload: &[u8],
    ) -> Result<TinyKvHeader> {
        let key = encode_tiny_kv_key(chain_id, chunk_id, version);
        let (header, value) = encode_tiny_kv_value(version, truncate_seq, payload)?;
        batch.put(self.cf_id, &key, &value);
        self.writes_v1.fetch_add(1, Ordering::Relaxed);
        Ok(header)
    }

    /// Rewrites an exact existing `(chain_id, chunk_id, v=1)` `tiny_kv` record during in-place
    /// scrubber bit-rot repair without counting as a new write-once write or promoting to `v >= 2`.
    pub fn stage_repair_v1_in_place<B: KvWriteBatch>(
        &self,
        batch: &mut B,
        chain_id: ChainId,
        chunk_id: ChunkId,
        version: ChunkVersion,
        truncate_seq: u32,
        payload: &[u8],
    ) -> Result<TinyKvHeader> {
        let key = encode_tiny_kv_key(chain_id, chunk_id, version);
        let (header, value) = encode_tiny_kv_value(version, truncate_seq, payload)?;
        batch.put(self.cf_id, &key, &value);
        Ok(header)
    }

    /// Stages deletion of an obsolete `(chain_id, chunk_id, old_version)` record after `CommitClean`
    /// AND `active_dma_pins == 0`.
    pub fn stage_delete_version<B: KvWriteBatch>(
        &self,
        batch: &mut B,
        chain_id: ChainId,
        chunk_id: ChunkId,
        version: ChunkVersion,
    ) {
        let key = encode_tiny_kv_key(chain_id, chunk_id, version);
        batch.delete(self.cf_id, &key);
        self.deletes.fetch_add(1, Ordering::Relaxed);
    }

    /// Reads and end-to-end verifies `(chain_id, chunk_id, version)` from `tiny_kv`.
    pub async fn get_verified<K: KvEngine>(
        &self,
        kv: &K,
        chain_id: ChainId,
        chunk_id: ChunkId,
        version: ChunkVersion,
    ) -> Result<Option<(TinyKvHeader, Bytes)>> {
        let key = encode_tiny_kv_key(chain_id, chunk_id, version);
        let Some(raw) = kv.get(self.cf_id, &key).await? else {
            return Ok(None);
        };
        self.reads.fetch_add(1, Ordering::Relaxed);
        let decoded = decode_and_verify_tiny_kv_value(raw)?;
        Ok(Some(decoded))
    }

    /// Number of initial `v == 1` write-once records persisted into `tiny_kv`.
    #[inline]
    pub fn writes_v1(&self) -> u64 {
        self.writes_v1.load(Ordering::Relaxed)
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
