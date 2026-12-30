//! Drive-local `ChunkMetaStore` over `zulufs-kv` (`chunk_meta`, `tiny_kv`, `ephemeral_meta` CFs).
//!
//! Responsibilities:
//! - Chain-scoped `(ChainId, ChunkId)` point keys for `LocalChunkMeta` (`b"chk/" + chain_be4 + chunk_be12`),
//!   multi-version `DirtyShadowRecord`s (`b"dsh/"`), `PendingDirtyEntry`s (`b"pdirty/"`), and
//!   redirect hints (`b"redir/"`).
//! - Range-scan-free `16,384`-entry point-key `ChainMutationLog` (`b"clog/" + chain_be4 + (seq % 16384)_be8`)
//!   with `ChainLogSeqTracker` & startup probe across concurrent cross-slice WAL commit reorderings.
//! - Idempotent `12 B` `SliceSegMetaDelta` `RmwOp` mutations (`b"seg_meta/" + slice_id + seg_id_be2`).
//! - `< 2 ms` `O(1)` `truncate_cf(ephemeral_meta)` reset on startup.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use parking_lot::Mutex as SyncMutex;
use serde::{Deserialize, Serialize};
use zulufs_common::{
    CfId, ChainId, ChainMutationEntry, ChunkId, ChunkKvKey, ChunkVersion, DirtyOpKind, ExtentRun,
    LocalChunkMeta, PhysicalSlotAddr, Result, SliceId, SlotTier, ZulufsError, is_ephemeral_expired,
};
use zulufs_kv::{CfOptions, KvEngine, KvWriteBatch, RmwOp, SliceSegMeta, SliceSegMetaDelta};

/// Column family name for `LocalChunkMeta`, `SliceSegMeta`, `dsh/`, `pdirty/`, `clog/`, and slice watermarks.
pub const CF_CHUNK_META: &str = "chunk_meta";
/// Column family name for isolated write-once `v == 1` small files (`<= 64 KiB`).
pub const CF_TINY_KV: &str = "tiny_kv";
/// Column family name for WAL-bypass soft-state ephemeral metadata (wiped in `O(1)` on startup).
pub const CF_EPHEMERAL_META: &str = "ephemeral_meta";

/// Prefix for chain-scoped `LocalChunkMeta` point keys (`b"chk/" + chain_be4 + chunk_be12`).
pub const CHUNK_META_PREFIX: &[u8] = b"chk/";
/// Prefix for `SliceSegMeta` bitmap keys (`b"seg_meta/" + slice_id_u8 + seg_id_be2`).
pub const SEG_META_PREFIX: &[u8] = b"seg_meta/";
/// Prefix for per-slice monotonic `SliceSeq` watermark keys (`b"slice_seq/" + slice_id_u8`).
pub const SLICE_SEQ_PREFIX: &[u8] = b"slice_seq/";
/// Prefix for chain-scoped redirected-chunk target chain hints (`b"redir/" + chain_be4 + chunk_be12`).
pub const REDIRECT_HINT_PREFIX: &[u8] = b"redir/";
/// Prefix for chain-scoped multi-version dirty shadows (`b"dsh/" + chain_be4 + chunk_be12 + ver_be16`).
pub const DIRTY_SHADOW_PREFIX: &[u8] = b"dsh/";
/// Prefix for chain-scoped `PendingDirty` splice entries (`b"pdirty/" + chain_be4 + chunk_be12 + ver_be16`).
pub const PENDING_DIRTY_PREFIX: &[u8] = b"pdirty/";
/// Prefix for range-scan-free `16,384`-entry point-key `ChainMutationLog` (`b"clog/" + chain_be4 + slot_be8`).
pub const CLOG_PREFIX: &[u8] = b"clog/";
/// Prefix for per-chain `ChainMutationLog` monotonic head watermark (`b"clog_head/" + chain_be4`).
pub const CLOG_HEAD_PREFIX: &[u8] = b"clog_head/";
/// Prefix for persisted per-inode `WriteCapToken` revocation floors (`b"wci/" + ino_be8 -> (min_cap_gen, retention_until_ms)` LE).
pub const WRITE_CAP_INODE_REVOKE_PREFIX: &[u8] = b"wci/";
/// Prefix for persisted per-shard `WriteCapToken` revocation epochs (`b"wcs/" + shard_be2 -> min_shard_cap_epoch` LE).
pub const WRITE_CAP_SHARD_EPOCH_PREFIX: &[u8] = b"wcs/";

/// Fixed ring capacity of each chain's point-key `ChainMutationLog` (`ADR-0012`).
pub const CHAIN_MUTATION_LOG_CAPACITY: u64 = 16_384;

const EPHEM_TAG_CHUNK_KV: u8 = b'K';
const EPHEM_TAG_POSIX_CHUNK: u8 = b'C';

/// Exact encoded key length for chain-scoped `LocalChunkMeta` (`4 + 4 + 12 = 20 B`).
pub const CHUNK_META_KEY_LEN: usize = 4 + 4 + ChunkId::ENCODED_LEN;
/// Exact encoded key length for `SliceSegMeta` (`9 + 1 + 2 = 12 B`).
pub const SEG_META_KEY_LEN: usize = 9 + 1 + 2;
/// Exact encoded key length for per-slice `SliceSeq` watermark (`10 + 1 = 11 B`).
pub const SLICE_SEQ_KEY_LEN: usize = 10 + 1;
/// Exact encoded key length for chain-scoped `DirtyShadowRecord` (`4 + 4 + 12 + 16 = 36 B`).
pub const DIRTY_SHADOW_KEY_LEN: usize = 4 + 4 + ChunkId::ENCODED_LEN + ChunkVersion::ENCODED_LEN;
/// Exact encoded key length for chain-scoped `PendingDirtyEntry` (`7 + 4 + 12 + 16 = 39 B`).
pub const PENDING_DIRTY_KEY_LEN: usize = 7 + 4 + ChunkId::ENCODED_LEN + ChunkVersion::ENCODED_LEN;

/// Encodes a chain-scoped `chunk_meta` key (`20 B`).
#[inline]
pub fn encode_chunk_meta_key(chain_id: ChainId, chunk_id: ChunkId) -> [u8; CHUNK_META_KEY_LEN] {
    let mut out = [0u8; CHUNK_META_KEY_LEN];
    out[0..4].copy_from_slice(CHUNK_META_PREFIX);
    out[4..8].copy_from_slice(&chain_id.0.to_be_bytes());
    out[8..20].copy_from_slice(&chunk_id.to_be_bytes());
    out
}

/// Encodes the `8 B` prefix for scanning all `LocalChunkMeta` rows belonging to `chain_id`.
#[inline]
pub fn encode_chain_chunk_prefix(chain_id: ChainId) -> [u8; 8] {
    let mut out = [0u8; 8];
    out[0..4].copy_from_slice(CHUNK_META_PREFIX);
    out[4..8].copy_from_slice(&chain_id.0.to_be_bytes());
    out
}

/// Decodes a chain-scoped `chunk_meta` key into `(ChainId, ChunkId)`.
pub fn decode_chunk_meta_key(bytes: &[u8]) -> Result<(ChainId, ChunkId)> {
    if bytes.len() != CHUNK_META_KEY_LEN || &bytes[0..4] != CHUNK_META_PREFIX {
        return Err(ZulufsError::Codec(format!(
            "invalid chunk_meta key of length {}",
            bytes.len()
        )));
    }
    let chain_id = ChainId(u32::from_be_bytes(bytes[4..8].try_into().expect("len 4")));
    let chunk_id = ChunkId::decode(&bytes[8..20])?;
    Ok((chain_id, chunk_id))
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

/// Encodes a chain-scoped redirected-chunk target chain hint key (`22 B`).
#[inline]
pub fn encode_redirect_hint_key(chain_id: ChainId, chunk_id: ChunkId) -> [u8; 22] {
    let mut out = [0u8; 22];
    out[0..6].copy_from_slice(REDIRECT_HINT_PREFIX);
    out[6..10].copy_from_slice(&chain_id.0.to_be_bytes());
    out[10..22].copy_from_slice(&chunk_id.to_be_bytes());
    out
}

/// Encodes a multi-version dirty shadow key (`b"dsh/" + chain_be4 + chunk_be12 + ver_be16`).
#[inline]
pub fn encode_dirty_shadow_key(
    chain_id: ChainId,
    chunk_id: ChunkId,
    version: ChunkVersion,
) -> [u8; DIRTY_SHADOW_KEY_LEN] {
    let mut out = [0u8; DIRTY_SHADOW_KEY_LEN];
    out[0..4].copy_from_slice(DIRTY_SHADOW_PREFIX);
    out[4..8].copy_from_slice(&chain_id.0.to_be_bytes());
    out[8..20].copy_from_slice(&chunk_id.to_be_bytes());
    out[20..36].copy_from_slice(&version.to_be_bytes());
    out
}

/// Encodes the `20 B` prefix scanning all active dirty shadows for `(chain_id, chunk_id)`.
#[inline]
pub fn encode_dirty_shadow_chunk_prefix(chain_id: ChainId, chunk_id: ChunkId) -> [u8; 20] {
    let mut out = [0u8; 20];
    out[0..4].copy_from_slice(DIRTY_SHADOW_PREFIX);
    out[4..8].copy_from_slice(&chain_id.0.to_be_bytes());
    out[8..20].copy_from_slice(&chunk_id.to_be_bytes());
    out
}

/// Encodes a `PendingDirty` splice record key (`b"pdirty/" + chain_be4 + chunk_be12 + ver_be16`).
#[inline]
pub fn encode_pending_dirty_key(
    chain_id: ChainId,
    chunk_id: ChunkId,
    version: ChunkVersion,
) -> [u8; PENDING_DIRTY_KEY_LEN] {
    let mut out = [0u8; PENDING_DIRTY_KEY_LEN];
    out[0..7].copy_from_slice(PENDING_DIRTY_PREFIX);
    out[7..11].copy_from_slice(&chain_id.0.to_be_bytes());
    out[11..23].copy_from_slice(&chunk_id.to_be_bytes());
    out[23..39].copy_from_slice(&version.to_be_bytes());
    out
}

/// Encodes the `11 B` prefix scanning all `pdirty/` entries for `chain_id`.
#[inline]
pub fn encode_pending_dirty_chain_prefix(chain_id: ChainId) -> [u8; 11] {
    let mut out = [0u8; 11];
    out[0..7].copy_from_slice(PENDING_DIRTY_PREFIX);
    out[7..11].copy_from_slice(&chain_id.0.to_be_bytes());
    out
}

/// Encodes a point-key `ChainMutationLog` slot (`b"clog/" + chain_be4 + (seq % 16_384)_be8`).
#[inline]
pub fn encode_clog_key(chain_id: ChainId, seq: u64) -> [u8; 17] {
    let mut out = [0u8; 17];
    out[0..5].copy_from_slice(CLOG_PREFIX);
    out[5..9].copy_from_slice(&chain_id.0.to_be_bytes());
    let slot = seq % CHAIN_MUTATION_LOG_CAPACITY;
    out[9..17].copy_from_slice(&slot.to_be_bytes());
    out
}

/// Encodes a per-chain `ChainMutationLog` head watermark key (`b"clog_head/" + chain_be4`).
#[inline]
pub fn encode_clog_head_key(chain_id: ChainId) -> [u8; 14] {
    let mut out = [0u8; 14];
    out[0..10].copy_from_slice(CLOG_HEAD_PREFIX);
    out[10..14].copy_from_slice(&chain_id.0.to_be_bytes());
    out
}

/// Multi-version dirty shadow descriptor stored under `b"dsh/"` while keeping `LocalChunkMeta`
/// at its exact `64 B` fast-path layout (`ADR-0002`, `ADR-0003`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirtyShadowRecord {
    pub chain_id: ChainId,
    pub chunk_id: ChunkId,
    pub slice_id: u8,
    pub op_kind: DirtyOpKind,
    pub version: ChunkVersion,
    pub prev_version: ChunkVersion,
    pub subblock_mask: u32,
    pub new_logical_len: u32,
    pub truncate_seq: u32,
    pub min_valid_truncate_seq: u32,
    pub tier: SlotTier,
    pub single_slot_addr: Option<PhysicalSlotAddr>,
    pub extent_runs: Vec<ExtentRun>,
    pub tiny_kv_ver: Option<ChunkVersion>,
}

/// Persisted `PendingDirty` splice entry stored under `b"pdirty/"` (`< 1 ms` `Epoch E+1` handshake).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingDirtyEntry {
    pub chain_id: ChainId,
    pub chunk_id: ChunkId,
    pub version: ChunkVersion,
    pub prev_version: ChunkVersion,
    pub op_kind: DirtyOpKind,
    pub expected_mask: u32,
    pub received_mask: u32,
    pub min_valid_truncate_seq: u32,
    pub truncate_seq: u32,
    pub new_logical_len: u32,
}

#[derive(Debug, Default)]
struct ChainLogChainState {
    next_seq: u64,
    in_flight: BTreeSet<u64>,
    aborted: BTreeSet<u64>,
    max_committed_seq: u64,
    persisted_head: u64,
    e4b_cut_seq: Option<(zulufs_common::ChainEpoch, u64)>,
}

/// Monotonic cross-slice `ChainMutationLog` sequence allocator & gap tracker (`P0-5`, `P1-2`, `P1-4`).
#[derive(Debug, Default)]
pub struct ChainLogSeqTracker {
    chains: SyncMutex<HashMap<ChainId, ChainLogChainState>>,
    recovery_locks: SyncMutex<HashMap<ChainId, std::sync::Arc<tokio::sync::Mutex<()>>>>,
}

impl ChainLogSeqTracker {
    pub fn new() -> Self {
        Self::default()
    }

    fn recovery_lock(&self, chain_id: ChainId) -> std::sync::Arc<tokio::sync::Mutex<()>> {
        let mut g = self.recovery_locks.lock();
        std::sync::Arc::clone(
            g.entry(chain_id)
                .or_insert_with(|| std::sync::Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    /// Seeds a chain's head from durable KV (`clog_head/` + full `64`-slot forward probe without
    /// breaking on single aborted gaps so concurrent cross-slice WAL commit reorderings recover
    /// the exact true max persisted `seq`). Serialized per `chain_id` (`P1-4`).
    pub async fn ensure_chain_recovered<K: KvEngine>(
        &self,
        kv: &K,
        meta_store: &ChunkMetaStore,
        chain_id: ChainId,
    ) -> Result<()> {
        if self.chains.lock().contains_key(&chain_id) {
            return Ok(());
        }
        let lock = self.recovery_lock(chain_id);
        let _guard = lock.lock().await;
        if self.chains.lock().contains_key(&chain_id) {
            return Ok(());
        }
        let persisted_head = meta_store.load_clog_head(kv, chain_id).await?;
        let mut true_head = persisted_head;
        for probe in (persisted_head + 1)..=(persisted_head + 64) {
            if let Some(entry) = meta_store.get_clog_entry(kv, chain_id, probe).await?
                && entry.seq == probe
            {
                true_head = true_head.max(probe);
            }
        }
        let mut g = self.chains.lock();
        g.entry(chain_id).or_insert_with(|| ChainLogChainState {
            next_seq: true_head.saturating_add(1),
            in_flight: BTreeSet::new(),
            aborted: BTreeSet::new(),
            max_committed_seq: true_head,
            persisted_head: true_head,
            e4b_cut_seq: None,
        });
        Ok(())
    }

    /// Allocates the next monotonic `seq` (`>= 1`) for `chain_id` and registers it in-flight.
    pub fn allocate(&self, chain_id: ChainId) -> u64 {
        let mut g = self.chains.lock();
        let st = g.entry(chain_id).or_insert_with(|| ChainLogChainState {
            next_seq: 1,
            in_flight: BTreeSet::new(),
            aborted: BTreeSet::new(),
            max_committed_seq: 0,
            persisted_head: 0,
            e4b_cut_seq: None,
        });
        if st.next_seq == 0 {
            st.next_seq = 1;
        }
        let seq = st.next_seq;
        st.next_seq = st.next_seq.saturating_add(1);
        st.in_flight.insert(seq);
        seq
    }

    /// Returns `true` iff `seq` strictly advances `persisted_head` for `chain_id` (monotonic
    /// `clog_head/` updates prevent cross-slice WAL commit reordering from regressing `clog_head/`).
    pub fn claim_clog_head_advance(&self, chain_id: ChainId, seq: u64) -> bool {
        let mut g = self.chains.lock();
        if let Some(st) = g.get_mut(&chain_id)
            && seq > st.persisted_head
        {
            st.persisted_head = seq;
            return true;
        }
        false
    }

    /// Waits briefly for any pre-existing in-flight `clog` reservations on `chain_id` to drain
    /// before capturing `e4b_cut_seq` (`P0-7`).
    pub async fn wait_in_flight_drained(&self, chain_id: ChainId, max_wait: std::time::Duration) {
        let deadline = std::time::Instant::now() + max_wait;
        loop {
            let empty = self
                .chains
                .lock()
                .get(&chain_id)
                .is_none_or(|st| st.in_flight.is_empty());
            if empty || std::time::Instant::now() >= deadline {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }

    /// Marks `seq` durably committed.
    pub fn mark_committed(&self, chain_id: ChainId, seq: u64) {
        let mut g = self.chains.lock();
        if let Some(st) = g.get_mut(&chain_id) {
            st.in_flight.remove(&seq);
            st.max_committed_seq = st.max_committed_seq.max(seq);
        }
    }

    /// Marks `seq` aborted (e.g. failed `commit_batch`) so `CraqFetchMutationLog` skips it cleanly.
    pub fn mark_aborted(&self, chain_id: ChainId, seq: u64) {
        let mut g = self.chains.lock();
        if let Some(st) = g.get_mut(&chain_id) {
            st.in_flight.remove(&seq);
            st.aborted.insert(seq);
            let floor = st
                .max_committed_seq
                .saturating_sub(CHAIN_MUTATION_LOG_CAPACITY);
            st.aborted.retain(|&s| s >= floor);
        }
    }

    /// Returns the highest sequence number such that all `<= seq` have finished (committed or aborted).
    pub fn contiguous_committed_seq(&self, chain_id: ChainId) -> u64 {
        let g = self.chains.lock();
        let Some(st) = g.get(&chain_id) else {
            return 0;
        };
        if let Some(&min_if) = st.in_flight.iter().next() {
            min_if.saturating_sub(1)
        } else {
            st.next_seq.saturating_sub(1)
        }
    }

    /// Returns `true` if `seq` was an aborted reservation rather than a wrap-around gap.
    pub fn is_aborted(&self, chain_id: ChainId, seq: u64) -> bool {
        self.chains
            .lock()
            .get(&chain_id)
            .is_some_and(|st| st.aborted.contains(&seq))
    }

    /// Captures the monotonic `e4b_cut_seq` for `(chain_id, epoch)` strictly AFTER
    /// `ensure_chain_recovered` and in-flight drain (`P0-7`).
    pub fn record_e4b_cut_seq(&self, chain_id: ChainId, epoch: zulufs_common::ChainEpoch) -> u64 {
        let mut g = self.chains.lock();
        let st = g.entry(chain_id).or_insert_with(|| ChainLogChainState {
            next_seq: 1,
            ..ChainLogChainState::default()
        });
        // Use `next_seq - 1` so any in-flight `E_4b - 1` reservation is INCLUDED in the cut
        // (caller waits until `contiguous_committed_seq >= e4b_cut_seq`).
        let cur = st.next_seq.saturating_sub(1);
        match st.e4b_cut_seq {
            Some((ep, seq)) if ep == epoch => seq,
            _ => {
                st.e4b_cut_seq = Some((epoch, cur));
                cur
            }
        }
    }

    /// Reads the captured `e4b_cut_seq` if it matches `epoch`.
    pub fn get_e4b_cut_seq(
        &self,
        chain_id: ChainId,
        epoch: zulufs_common::ChainEpoch,
    ) -> Option<u64> {
        self.chains
            .lock()
            .get(&chain_id)
            .and_then(|st| st.e4b_cut_seq)
            .and_then(|(ep, seq)| (ep == epoch).then_some(seq))
    }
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

/// Persisted WAL-bypass metadata for a block stored in Ephemeral NVMe spill (`ADR-0005`):
/// - `Fifo4K`: `< 2 MiB` blocks coalesced in `4 KiB`-aligned FIFO ring (`ephemeral_segment_path(slice_id, 0)`).
/// - `Slot2M64M`: `>= 2 MiB` blocks stored in segregated ephemeral `2 MiB` slot files (`ephemeral_segment_path(slice_id, 1+)`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EphemeralEntryMeta {
    Fifo4K {
        segment_id: u16,
        ring_generation_block: u64,
        physical_offset: u64,
        byte_len: u32,
        block_count_4k: u32,
        xxh3_64_digest: u64,
        /// Monotonic expiration timestamp in ms (`0` = no TTL expiry).
        expires_at_ms: u64,
    },
    Slot2M64M {
        segment_id: u16,
        extents: Vec<ExtentRun>,
        byte_len: u32,
        xxh3_64_digest: u64,
        /// Monotonic expiration timestamp in ms (`0` = no TTL expiry).
        expires_at_ms: u64,
    },
}

impl EphemeralEntryMeta {
    const TAG_FIFO_4K: u8 = 1;
    const TAG_SLOT_2M_64M: u8 = 2;

    /// Returns the `xxh3_64` whole-block anti-`NaN` digest.
    #[inline]
    pub const fn xxh3_64_digest(&self) -> u64 {
        match self {
            Self::Fifo4K { xxh3_64_digest, .. } | Self::Slot2M64M { xxh3_64_digest, .. } => {
                *xxh3_64_digest
            }
        }
    }

    /// Returns the exact logical payload byte length.
    #[inline]
    pub const fn byte_len(&self) -> u32 {
        match self {
            Self::Fifo4K { byte_len, .. } | Self::Slot2M64M { byte_len, .. } => *byte_len,
        }
    }

    /// Returns the monotonic expiration deadline in ms (`0` = no expiry).
    #[inline]
    pub const fn expires_at_ms(&self) -> u64 {
        match self {
            Self::Fifo4K { expires_at_ms, .. } | Self::Slot2M64M { expires_at_ms, .. } => {
                *expires_at_ms
            }
        }
    }

    /// Returns `true` iff this entry has expired at monotonic timestamp `now_ms`.
    #[inline]
    pub const fn is_expired_at(&self, now_ms: u64) -> bool {
        is_ephemeral_expired(self.expires_at_ms(), now_ms)
    }

    /// Returns `Some(ring_generation_block)` if this entry belongs to the `Fifo4K` ring.
    #[inline]
    pub const fn fifo_ring_gen(&self) -> Option<u64> {
        match self {
            Self::Fifo4K {
                ring_generation_block,
                ..
            } => Some(*ring_generation_block),
            Self::Slot2M64M { .. } => None,
        }
    }

    /// Encodes into a compact tagged binary buffer.
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Self::Fifo4K {
                segment_id,
                ring_generation_block,
                physical_offset,
                byte_len,
                block_count_4k,
                xxh3_64_digest,
                expires_at_ms,
            } => {
                let mut out = Vec::with_capacity(43);
                out.push(Self::TAG_FIFO_4K);
                out.extend_from_slice(&segment_id.to_le_bytes());
                out.extend_from_slice(&ring_generation_block.to_le_bytes());
                out.extend_from_slice(&physical_offset.to_le_bytes());
                out.extend_from_slice(&byte_len.to_le_bytes());
                out.extend_from_slice(&block_count_4k.to_le_bytes());
                out.extend_from_slice(&xxh3_64_digest.to_le_bytes());
                out.extend_from_slice(&expires_at_ms.to_le_bytes());
                out
            }
            Self::Slot2M64M {
                segment_id,
                extents,
                byte_len,
                xxh3_64_digest,
                expires_at_ms,
            } => {
                let mut out = Vec::with_capacity(25 + extents.len() * ExtentRun::ENCODED_LEN);
                out.push(Self::TAG_SLOT_2M_64M);
                out.extend_from_slice(&segment_id.to_le_bytes());
                out.extend_from_slice(&byte_len.to_le_bytes());
                out.extend_from_slice(&xxh3_64_digest.to_le_bytes());
                out.extend_from_slice(&expires_at_ms.to_le_bytes());
                out.extend_from_slice(&(extents.len() as u16).to_le_bytes());
                for run in extents {
                    out.extend_from_slice(&run.to_bytes());
                }
                out
            }
        }
    }

    /// Decodes from a tagged binary slice.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let Some((&tag, rest)) = bytes.split_first() else {
            return Err(ZulufsError::Codec("empty EphemeralEntryMeta".to_owned()));
        };
        match tag {
            Self::TAG_FIFO_4K => {
                if rest.len() != 42 {
                    return Err(ZulufsError::Codec(format!(
                        "EphemeralEntryMeta::Fifo4K expects 42 payload bytes, got {}",
                        rest.len()
                    )));
                }
                Ok(Self::Fifo4K {
                    segment_id: u16::from_le_bytes(rest[0..2].try_into().expect("2")),
                    ring_generation_block: u64::from_le_bytes(rest[2..10].try_into().expect("8")),
                    physical_offset: u64::from_le_bytes(rest[10..18].try_into().expect("8")),
                    byte_len: u32::from_le_bytes(rest[18..22].try_into().expect("4")),
                    block_count_4k: u32::from_le_bytes(rest[22..26].try_into().expect("4")),
                    xxh3_64_digest: u64::from_le_bytes(rest[26..34].try_into().expect("8")),
                    expires_at_ms: u64::from_le_bytes(rest[34..42].try_into().expect("8")),
                })
            }
            Self::TAG_SLOT_2M_64M => {
                if rest.len() < 24 {
                    return Err(ZulufsError::Codec(format!(
                        "EphemeralEntryMeta::Slot2M64M header truncated ({} bytes)",
                        rest.len()
                    )));
                }
                let segment_id = u16::from_le_bytes(rest[0..2].try_into().expect("2"));
                let byte_len = u32::from_le_bytes(rest[2..6].try_into().expect("4"));
                let xxh3_64_digest = u64::from_le_bytes(rest[6..14].try_into().expect("8"));
                let expires_at_ms = u64::from_le_bytes(rest[14..22].try_into().expect("8"));
                let count = u16::from_le_bytes(rest[22..24].try_into().expect("2")) as usize;
                let expected = 24 + count * ExtentRun::ENCODED_LEN;
                if rest.len() != expected {
                    return Err(ZulufsError::Codec(format!(
                        "EphemeralEntryMeta::Slot2M64M expects {expected} bytes, got {}",
                        rest.len()
                    )));
                }
                let mut extents = Vec::with_capacity(count);
                let mut pos = 24;
                for _ in 0..count {
                    let raw: [u8; ExtentRun::ENCODED_LEN] = rest[pos..pos + ExtentRun::ENCODED_LEN]
                        .try_into()
                        .expect("len 6");
                    extents.push(ExtentRun::from_bytes(&raw));
                    pos += ExtentRun::ENCODED_LEN;
                }
                Ok(Self::Slot2M64M {
                    segment_id,
                    extents,
                    byte_len,
                    xxh3_64_digest,
                    expires_at_ms,
                })
            }
            other => Err(ZulufsError::Codec(format!(
                "unknown EphemeralEntryMeta tag {other}"
            ))),
        }
    }
}

/// Optional per-drive hook invoked strictly at local disk / local `KvEngine` operation boundaries
/// so `Perseus` latency samples exclude client/network/downstream-CRAQ hops and fatal media
/// self-fencing (`EIO`/`ENODEV`/`EROFS`) never triggers on propagated remote peer errors.
pub(crate) struct LocalStorageHook {
    pub(crate) on_fg_elapsed_us: Box<dyn Fn(u64) + Send + Sync>,
    pub(crate) on_local_error: Box<dyn Fn(&ZulufsError) + Send + Sync>,
}

impl std::fmt::Debug for LocalStorageHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalStorageHook").finish_non_exhaustive()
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
    local_hook: std::sync::Arc<std::sync::OnceLock<std::sync::Arc<LocalStorageHook>>>,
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
        Ok((
            Self {
                cfs,
                local_hook: std::sync::Arc::new(std::sync::OnceLock::new()),
            },
            cfs,
        ))
    }

    #[inline]
    pub(crate) fn attach_local_hook(&self, hook: std::sync::Arc<LocalStorageHook>) {
        let _ = self.local_hook.set(hook);
    }

    #[inline]
    pub(crate) fn inspect_local_error(&self, err: &ZulufsError) {
        if let Some(h) = self.local_hook.get() {
            (h.on_local_error)(err);
        }
    }

    #[inline]
    pub(crate) fn record_fg_elapsed_us(&self, elapsed_us: u64) {
        if let Some(h) = self.local_hook.get() {
            (h.on_fg_elapsed_us)(elapsed_us);
        }
    }

    /// Returns the CF handles.
    #[inline]
    pub const fn cfs(&self) -> StorageCfHandles {
        self.cfs
    }

    /// Executes `< 2 ms` `O(1)` reset of `ephemeral_meta` CF on startup (`ADR-0005`).
    pub async fn reset_ephemeral_cf<K: KvEngine>(&self, kv: &K) -> Result<()> {
        kv.truncate_cf(self.cfs.ephemeral_meta)
            .await
            .inspect_err(|e| self.inspect_local_error(e))
    }

    /// Recovers all persisted `SliceSegMeta` records via bounded `scan_prefix(chunk_meta, b"seg_meta/")`.
    pub async fn recover_all_seg_metas<K: KvEngine>(
        &self,
        kv: &K,
    ) -> Result<BTreeMap<(SliceId, u16), SliceSegMeta>> {
        let rows = kv
            .scan_prefix(self.cfs.chunk_meta, SEG_META_PREFIX)
            .await
            .inspect_err(|e| self.inspect_local_error(e))?;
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
        match kv
            .get(self.cfs.chunk_meta, &key)
            .await
            .inspect_err(|e| self.inspect_local_error(e))?
        {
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

    /// Point lookup of `LocalChunkMeta` for `(chain_id, chunk_id)`.
    pub async fn get_chunk_meta<K: KvEngine>(
        &self,
        kv: &K,
        chain_id: ChainId,
        chunk_id: ChunkId,
    ) -> Result<Option<LocalChunkMeta>> {
        let key = encode_chunk_meta_key(chain_id, chunk_id);
        let Some(raw) = kv
            .get(self.cfs.chunk_meta, &key)
            .await
            .inspect_err(|e| self.inspect_local_error(e))?
        else {
            return Ok(None);
        };
        Ok(Some(LocalChunkMeta::decode(&raw)?))
    }

    /// Scans all `LocalChunkMeta` records (`b"chk/"`) across all chains.
    pub async fn scan_all_chunk_metas<K: KvEngine>(
        &self,
        kv: &K,
    ) -> Result<Vec<((ChainId, ChunkId), LocalChunkMeta)>> {
        let rows = kv
            .scan_prefix(self.cfs.chunk_meta, CHUNK_META_PREFIX)
            .await
            .inspect_err(|e| self.inspect_local_error(e))?;
        let mut out = Vec::with_capacity(rows.len());
        for (key, val) in rows {
            let scoped = decode_chunk_meta_key(&key)?;
            let meta = LocalChunkMeta::decode(&val)?;
            out.push((scoped, meta));
        }
        Ok(out)
    }

    /// Scans all `LocalChunkMeta` records belonging strictly to `chain_id` (`b"chk/" + chain_be4`).
    pub async fn scan_chain_chunk_metas<K: KvEngine>(
        &self,
        kv: &K,
        chain_id: ChainId,
    ) -> Result<Vec<(ChunkId, LocalChunkMeta)>> {
        let prefix = encode_chain_chunk_prefix(chain_id);
        let rows = kv
            .scan_prefix(self.cfs.chunk_meta, &prefix)
            .await
            .inspect_err(|e| self.inspect_local_error(e))?;
        let mut out = Vec::with_capacity(rows.len());
        for (key, val) in rows {
            let (_cid_chain, chunk_id) = decode_chunk_meta_key(&key)?;
            let meta = LocalChunkMeta::decode(&val)?;
            out.push((chunk_id, meta));
        }
        Ok(out)
    }

    /// Stages a full-value `Put` of `LocalChunkMeta` in `batch`.
    pub fn stage_put_chunk_meta<B: KvWriteBatch>(
        &self,
        batch: &mut B,
        chain_id: ChainId,
        chunk_id: ChunkId,
        meta: &LocalChunkMeta,
    ) -> Result<()> {
        let key = encode_chunk_meta_key(chain_id, chunk_id);
        let encoded = meta.encode()?;
        batch.put(self.cfs.chunk_meta, &key, &encoded);
        Ok(())
    }

    /// Stages deletion of a `LocalChunkMeta` and redirect hint key in `batch`.
    pub fn stage_delete_chunk_meta<B: KvWriteBatch>(
        &self,
        batch: &mut B,
        chain_id: ChainId,
        chunk_id: ChunkId,
    ) {
        let key = encode_chunk_meta_key(chain_id, chunk_id);
        batch.delete(self.cfs.chunk_meta, &key);
        let redir_key = encode_redirect_hint_key(chain_id, chunk_id);
        batch.delete(self.cfs.chunk_meta, &redir_key);
    }

    /// Stages a redirected-chunk target `ChainId` hint alongside `CHUNK_STATE_REDIRECTED_TOMBSTONE`.
    pub fn stage_put_redirect_hint<B: KvWriteBatch>(
        &self,
        batch: &mut B,
        chain_id: ChainId,
        chunk_id: ChunkId,
        new_chain_id: ChainId,
    ) {
        let key = encode_redirect_hint_key(chain_id, chunk_id);
        batch.put(self.cfs.chunk_meta, &key, &new_chain_id.0.to_le_bytes());
    }

    /// Persists a redirect hint directly (used for destination-`Head` multi-hop hydration
    /// in-progress markers, `B-P1-1`).
    pub async fn put_redirect_hint_direct<K: KvEngine>(
        &self,
        kv: &K,
        chain_id: ChainId,
        chunk_id: ChunkId,
        new_chain_id: ChainId,
        sync: bool,
    ) -> Result<()> {
        let mut batch = kv.write_batch();
        self.stage_put_redirect_hint(&mut batch, chain_id, chunk_id, new_chain_id);
        kv.commit_batch(batch, sync)
            .await
            .inspect_err(|e| self.inspect_local_error(e))
    }

    /// Deletes a redirect hint directly (clears destination-`Head` multi-hop hydration marker, `B-P1-1`).
    pub async fn delete_redirect_hint_direct<K: KvEngine>(
        &self,
        kv: &K,
        chain_id: ChainId,
        chunk_id: ChunkId,
        sync: bool,
    ) -> Result<()> {
        let mut batch = kv.write_batch();
        let key = encode_redirect_hint_key(chain_id, chunk_id);
        batch.delete(self.cfs.chunk_meta, &key);
        kv.commit_batch(batch, sync)
            .await
            .inspect_err(|e| self.inspect_local_error(e))
    }

    /// Reads the redirected target `ChainId` hint for `(chain_id, chunk_id)`, if present.
    pub async fn get_redirect_hint<K: KvEngine>(
        &self,
        kv: &K,
        chain_id: ChainId,
        chunk_id: ChunkId,
    ) -> Result<Option<ChainId>> {
        let key = encode_redirect_hint_key(chain_id, chunk_id);
        let Some(raw) = kv
            .get(self.cfs.chunk_meta, &key)
            .await
            .inspect_err(|e| self.inspect_local_error(e))?
        else {
            return Ok(None);
        };
        if raw.len() != 4 {
            return Ok(None);
        }
        Ok(Some(ChainId(u32::from_le_bytes(
            raw[..4].try_into().expect("len 4"),
        ))))
    }

    /// Scans all redirect target hints belonging strictly to `chain_id` (`b"redir/" + chain_be4`).
    pub async fn scan_chain_redirect_hints<K: KvEngine>(
        &self,
        kv: &K,
        chain_id: ChainId,
    ) -> Result<std::collections::HashMap<ChunkId, ChainId>> {
        let mut prefix = [0u8; 10];
        prefix[0..6].copy_from_slice(REDIRECT_HINT_PREFIX);
        prefix[6..10].copy_from_slice(&chain_id.0.to_be_bytes());
        let rows = kv
            .scan_prefix(self.cfs.chunk_meta, &prefix)
            .await
            .inspect_err(|e| self.inspect_local_error(e))?;
        let mut out = std::collections::HashMap::with_capacity(rows.len());
        for (k, v) in rows {
            if k.len() == 22
                && v.len() == 4
                && let Ok(cid) = ChunkId::decode(&k[10..22])
            {
                let target_chain = ChainId(u32::from_le_bytes(v[..4].try_into().expect("4")));
                out.insert(cid, target_chain);
            }
        }
        Ok(out)
    }

    /// Stages a multi-version `DirtyShadowRecord` (`b"dsh/"`).
    pub fn stage_put_dirty_shadow<B: KvWriteBatch>(
        &self,
        batch: &mut B,
        rec: &DirtyShadowRecord,
    ) -> Result<()> {
        let key = encode_dirty_shadow_key(rec.chain_id, rec.chunk_id, rec.version);
        let raw = zulufs_common::encode_compact(rec)?;
        batch.put(self.cfs.chunk_meta, &key, &raw);
        Ok(())
    }

    /// Stages deletion of a `DirtyShadowRecord`.
    pub fn stage_delete_dirty_shadow<B: KvWriteBatch>(
        &self,
        batch: &mut B,
        chain_id: ChainId,
        chunk_id: ChunkId,
        version: ChunkVersion,
    ) {
        let key = encode_dirty_shadow_key(chain_id, chunk_id, version);
        batch.delete(self.cfs.chunk_meta, &key);
    }

    /// Scans all active `DirtyShadowRecord`s for `(chain_id, chunk_id)` sorted ascending by `version`.
    pub async fn scan_dirty_shadows_for_chunk<K: KvEngine>(
        &self,
        kv: &K,
        chain_id: ChainId,
        chunk_id: ChunkId,
    ) -> Result<Vec<DirtyShadowRecord>> {
        let prefix = encode_dirty_shadow_chunk_prefix(chain_id, chunk_id);
        let rows = kv
            .scan_prefix(self.cfs.chunk_meta, &prefix)
            .await
            .inspect_err(|e| self.inspect_local_error(e))?;
        let mut out = Vec::with_capacity(rows.len());
        for (_k, v) in rows {
            let rec: DirtyShadowRecord = zulufs_common::decode_compact(&v)?;
            out.push(rec);
        }
        out.sort_by_key(|r| r.version);
        Ok(out)
    }

    /// Scans all `DirtyShadowRecord`s across all chains (for bitmap verification & scrubbing).
    pub async fn scan_all_dirty_shadows<K: KvEngine>(
        &self,
        kv: &K,
    ) -> Result<Vec<DirtyShadowRecord>> {
        let rows = kv
            .scan_prefix(self.cfs.chunk_meta, DIRTY_SHADOW_PREFIX)
            .await
            .inspect_err(|e| self.inspect_local_error(e))?;
        let mut out = Vec::with_capacity(rows.len());
        for (_k, v) in rows {
            let rec: DirtyShadowRecord = zulufs_common::decode_compact(&v)?;
            out.push(rec);
        }
        Ok(out)
    }

    /// Stages a `PendingDirtyEntry` (`b"pdirty/"`).
    pub fn stage_put_pending_dirty<B: KvWriteBatch>(
        &self,
        batch: &mut B,
        entry: &PendingDirtyEntry,
    ) -> Result<()> {
        let key = encode_pending_dirty_key(entry.chain_id, entry.chunk_id, entry.version);
        let raw = zulufs_common::encode_compact(entry)?;
        batch.put(self.cfs.chunk_meta, &key, &raw);
        Ok(())
    }

    /// Stages deletion of a `PendingDirtyEntry`.
    pub fn stage_delete_pending_dirty<B: KvWriteBatch>(
        &self,
        batch: &mut B,
        chain_id: ChainId,
        chunk_id: ChunkId,
        version: ChunkVersion,
    ) {
        let key = encode_pending_dirty_key(chain_id, chunk_id, version);
        batch.delete(self.cfs.chunk_meta, &key);
    }

    /// Scans all `PendingDirtyEntry` rows for `chain_id` sorted ascending by `(chunk_id, version)`.
    pub async fn scan_pending_dirty_for_chain<K: KvEngine>(
        &self,
        kv: &K,
        chain_id: ChainId,
    ) -> Result<Vec<PendingDirtyEntry>> {
        let prefix = encode_pending_dirty_chain_prefix(chain_id);
        let rows = kv
            .scan_prefix(self.cfs.chunk_meta, &prefix)
            .await
            .inspect_err(|e| self.inspect_local_error(e))?;
        let mut out = Vec::with_capacity(rows.len());
        for (_k, v) in rows {
            let entry: PendingDirtyEntry = zulufs_common::decode_compact(&v)?;
            out.push(entry);
        }
        out.sort_by_key(|e| (e.chunk_id, e.version));
        Ok(out)
    }

    /// Stages a point-key `ChainMutationEntry`, advancing `clog_head/` ONLY when `write_head` is true
    /// (preventing concurrent cross-slice WAL commits from regressing `clog_head/`, `P1-4`).
    pub fn stage_put_clog_entry_monotonic<B: KvWriteBatch>(
        &self,
        batch: &mut B,
        chain_id: ChainId,
        entry: &ChainMutationEntry,
        write_head: bool,
    ) -> Result<()> {
        let key = encode_clog_key(chain_id, entry.seq);
        let raw = zulufs_common::encode_compact(entry)?;
        batch.put(self.cfs.chunk_meta, &key, &raw);
        if write_head {
            let head_key = encode_clog_head_key(chain_id);
            batch.put(self.cfs.chunk_meta, &head_key, &entry.seq.to_le_bytes());
        }
        Ok(())
    }

    /// Stages a point-key `ChainMutationEntry` + `clog_head/` watermark in `batch`.
    pub fn stage_put_clog_entry<B: KvWriteBatch>(
        &self,
        batch: &mut B,
        chain_id: ChainId,
        entry: &ChainMutationEntry,
    ) -> Result<()> {
        self.stage_put_clog_entry_monotonic(batch, chain_id, entry, true)
    }

    /// Point-reads a single `ChainMutationEntry` at `(chain_id, seq % 16_384)`.
    pub async fn get_clog_entry<K: KvEngine>(
        &self,
        kv: &K,
        chain_id: ChainId,
        seq: u64,
    ) -> Result<Option<ChainMutationEntry>> {
        let key = encode_clog_key(chain_id, seq);
        let Some(raw) = kv
            .get(self.cfs.chunk_meta, &key)
            .await
            .inspect_err(|e| self.inspect_local_error(e))?
        else {
            return Ok(None);
        };
        let entry: ChainMutationEntry = zulufs_common::decode_compact(&raw)?;
        Ok(Some(entry))
    }

    /// Reads the persisted `clog_head/` watermark for `chain_id`.
    pub async fn load_clog_head<K: KvEngine>(&self, kv: &K, chain_id: ChainId) -> Result<u64> {
        let key = encode_clog_head_key(chain_id);
        match kv
            .get(self.cfs.chunk_meta, &key)
            .await
            .inspect_err(|e| self.inspect_local_error(e))?
        {
            Some(bytes) if bytes.len() == 8 => {
                Ok(u64::from_le_bytes(bytes[..8].try_into().expect("len 8")))
            }
            _ => Ok(0),
        }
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
            .inspect_err(|e| self.inspect_local_error(e))
    }

    /// Reads ephemeral block metadata from `ephemeral_meta` CF.
    pub async fn get_ephemeral_meta<K: KvEngine>(
        &self,
        kv: &K,
        key: &EphemeralKey,
    ) -> Result<Option<EphemeralEntryMeta>> {
        let Some(raw) = kv
            .get(self.cfs.ephemeral_meta, &key.encode())
            .await
            .inspect_err(|e| self.inspect_local_error(e))?
        else {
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
        kv.delete(self.cfs.ephemeral_meta, &key.encode())
            .await
            .inspect_err(|e| self.inspect_local_error(e))
    }

    /// Persists a monotonic per-inode `WriteCapToken` revocation floor (`b"wci/" + ino_be8`).
    pub async fn put_write_cap_inode_revoke<K: KvEngine>(
        &self,
        kv: &K,
        inode_id: zulufs_common::InodeId,
        min_cap_gen: u64,
        retention_until_ms: u64,
        sync_wal: bool,
    ) -> Result<()> {
        let mut key = [0u8; 12];
        key[0..4].copy_from_slice(WRITE_CAP_INODE_REVOKE_PREFIX);
        key[4..12].copy_from_slice(&inode_id.as_raw().to_be_bytes());
        let mut val = [0u8; 16];
        val[0..8].copy_from_slice(&min_cap_gen.to_le_bytes());
        val[8..16].copy_from_slice(&retention_until_ms.to_le_bytes());
        let mut batch = kv.write_batch();
        batch.put(self.cfs.chunk_meta, &key, &val);
        kv.commit_batch(batch, sync_wal)
            .await
            .inspect_err(|e| self.inspect_local_error(e))
    }

    /// Persists a monotonic per-shard `WriteCapToken` revocation epoch (`b"wcs/" + shard_be2`).
    pub async fn put_write_cap_shard_epoch<K: KvEngine>(
        &self,
        kv: &K,
        shard_id: zulufs_common::HomeShardId,
        min_shard_cap_epoch: u64,
        sync_wal: bool,
    ) -> Result<()> {
        let mut key = [0u8; 6];
        key[0..4].copy_from_slice(WRITE_CAP_SHARD_EPOCH_PREFIX);
        key[4..6].copy_from_slice(&shard_id.0.to_be_bytes());
        let val = min_shard_cap_epoch.to_le_bytes();
        let mut batch = kv.write_batch();
        batch.put(self.cfs.chunk_meta, &key, &val);
        kv.commit_batch(batch, sync_wal)
            .await
            .inspect_err(|e| self.inspect_local_error(e))
    }

    /// Loads persisted `(inode_revocations, shard_epochs)` from `chunk_meta` CF, pruning expired
    /// per-inode entries lazily.
    #[allow(clippy::type_complexity)]
    pub async fn load_write_cap_revocations<K: KvEngine>(
        &self,
        kv: &K,
        now_ms: u64,
    ) -> Result<(
        HashMap<zulufs_common::InodeId, (u64, u64)>,
        HashMap<zulufs_common::HomeShardId, u64>,
    )> {
        let mut inodes = HashMap::new();
        let mut expired_keys = Vec::new();
        for (k, v) in kv
            .scan_prefix(self.cfs.chunk_meta, WRITE_CAP_INODE_REVOKE_PREFIX)
            .await
            .inspect_err(|e| self.inspect_local_error(e))?
        {
            if k.len() == 12 && v.len() == 16 {
                let ino = zulufs_common::InodeId::from_raw(u64::from_be_bytes(
                    k[4..12].try_into().unwrap(),
                ));
                let min_gen = u64::from_le_bytes(v[0..8].try_into().unwrap());
                let retention_ms = u64::from_le_bytes(v[8..16].try_into().unwrap());
                if retention_ms >= now_ms {
                    inodes.insert(ino, (min_gen, retention_ms));
                } else {
                    expired_keys.push(k);
                }
            }
        }
        if !expired_keys.is_empty() {
            let mut batch = kv.write_batch();
            for k in expired_keys {
                batch.delete(self.cfs.chunk_meta, &k);
            }
            let _ = kv.commit_batch(batch, false).await;
        }
        let mut shards = HashMap::new();
        for (k, v) in kv
            .scan_prefix(self.cfs.chunk_meta, WRITE_CAP_SHARD_EPOCH_PREFIX)
            .await
            .inspect_err(|e| self.inspect_local_error(e))?
        {
            if k.len() == 6 && v.len() == 8 {
                let sh =
                    zulufs_common::HomeShardId(u16::from_be_bytes(k[4..6].try_into().unwrap()));
                let epoch = u64::from_le_bytes(v[0..8].try_into().unwrap());
                shards.insert(sh, epoch);
            }
        }
        Ok((inodes, shards))
    }
}
