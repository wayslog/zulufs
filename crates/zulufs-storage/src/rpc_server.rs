//! Network RPC server and `PlacementGroup` heartbeat loop for a per-drive [`StorageTarget`].
//!
//! Enforces:
//! - Initially expired `TargetLeaseAnchor` on boot (`TargetLeaseExpired` until quorum-ACKed).
//! - Continuous-membership `serving_since_epoch` tracking for backward-compatible read epochs,
//!   monotonically guarded against stale `ChainTable` rollbacks and lease-expiry gaps.
//! - Pre-payload `64 B` `ChainEpoch` fast-interceptor with coalesced `ChainTable` refresh.
//! - Per-step `TargetLeaseAnchor::is_locally_readable_at` + membership verification on reads
//!   (pre-read AND before every `rma_write_to_remote` step, `ADR-0012`).
//! - Pinned `AlignedBufferPool` (`HopChannel::ReadStaging`) staging for `TinyKV` RMA responses.
//! - Mutating-only RAII `RpcDedupCache` (never caching `StorageReadChunk` or pre-commit errors).
//! - Offset-preserving, stream-ID-isolated `StorageStreamSubblock` assembly with TTL cleanup.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use zulufs_common::{
    CHUNK_SIZE_BYTES, CHUNK_STATE_REDIRECTED_TOMBSTONE, ChainEpoch, ChainId, ChainTable, ChunkId,
    ChunkKvBatchGetItemResp, ChunkKvBatchGetReq, ChunkKvBatchGetResp, ChunkKvDeleteReq,
    ChunkKvDeleteResp, ChunkKvGetReq, ChunkKvGetResp, ChunkKvPutReq, ChunkKvPutResp, ChunkVersion,
    ControlAuthRole, CraqCommittedVersionItem, CraqQueryCommittedVersionReq,
    CraqQueryCommittedVersionResp, DEFAULT_AUTH_MAX_SKEW_MS, DetachTailLearnerReq,
    DetachTailLearnerResp, GetPeerAuthKeyReq, GetPeerAuthKeyResp, HomeShardId, HostId, InodeId,
    NodeAuthCredential, RackId, RdmaExchangeQpReq, RdmaProtectionDomain, RdmaVerifyPeerReq,
    RdmaVerifyPeerResp, RegisterTargetReq, RegisterTargetResp, ReportFatalIoReq, ReportFatalIoResp,
    ReportHealthAndWitnessReq, ReportHealthAndWitnessResp, Result, RmaWindowDesc, RpcOpCode,
    StorageChunkRecord, StorageDeleteChunkReq, StorageFenceChainReadReq, StorageFenceChainReadResp,
    StorageListChunksResp, StoragePeerSender, StorageReadChunkReq, StorageReadChunkResp,
    StorageRevokeWriteCapReq, StorageRevokeWriteCapResp, StorageTombstoneRedirectedReq,
    StorageTriggerScrubReq, StorageTriggerScrubResp, StorageTruncateChunkReq, StorageWriteChunkReq,
    TINY_KV_MAX_BYTES, TargetHeartbeatReq, TargetHeartbeatResp, TargetId, TargetLeaseAnchor,
    VerifyRetirementFenceReq, VerifyRetirementFenceResp, WIRE_FLAG_HAS_AUTH_ENVELOPE,
    WIRE_FLAG_HAS_WRITE_CAP, WRITE_CAP_TOKEN_LEN, WireFrameHeader, WriteCapToken, ZulufsError,
    current_wall_ms, default_admin_auth_secret, default_break_glass_auth_secret,
    default_node_auth_secret, derive_target_fence_key_from_admission_key, derive_target_node_key,
    derive_target_peer_signing_seed, derive_target_scrub_key, mask_storage_peer_key_for_target,
    mask_write_cap_key_for_target, open_storage_peer_payload, random_auth_nonce,
    seal_storage_peer_payload,
};
use zulufs_io::{BufClass, HopChannel};
use zulufs_kv::KvEngine;
use zulufs_transport::{
    DedupDecision, DualModeConfig, DualModeTransport, EndpointAddr, PrePayloadEpochChecker,
    PrePayloadEpochResult, RdmaDualPdServer, RmaWriteSource, RpcContext, RpcDedupCache, RpcHandler,
    ServerRmaResponder, TcpTransport,
};

use crate::autonomy::{
    ForegroundIoScope, StorageAutonomyConfig, StorageAutonomyState, spawn_autonomy_loops,
};
use crate::craq::chain_healing::ensure_chain_spliced;
use crate::craq::pipeline::{
    PinnedWriteBuf, fetch_chunk_raw_from_peer, fetch_chunk_raw_pinned_from_peer,
    local_to_wire_checksums, wire_to_local_checksums,
};
use crate::craq::{ChunkHeadCoordinator, SpliceGate, TailCommitQueue, VersionArbiterBatcher};
use crate::ephemeral::{
    BackgroundSpillHandle, Tier0DramRing, Tier0DramRingConfig, Tier0RmaGetOutcome,
};
use crate::scrubber::{BackgroundScrubber, ScrubReport};
use crate::worker::slice_state::touched_subblock_mask;
use crate::worker::{
    PinnedReadResp, PinnedReadSegment, ReadRangeReq, StorageTarget, WriteChecksums,
};

const MAX_SEEN_SCRUB_NONCES: usize = 16_384;
const MAX_SEEN_FENCE_NONCES: usize = 4_096;
const MAX_PEER_AUTH_NONCES: usize = 131_072;
const MAX_PEER_AUTH_NONCE_EXPIRY_PER_CALL: usize = 64;
const PEER_AUTH_NONCE_CLOCK_MARGIN_MS: u64 = 5_000;

/// Drop-zeroizing wrapper for 256-bit key material copied onto the stack or captured into futures.
pub(crate) struct ZeroizingKey([u8; 32]);

impl ZeroizingKey {
    #[inline]
    pub(crate) fn new(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    #[inline]
    pub(crate) fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl Drop for ZeroizingKey {
    fn drop(&mut self) {
        self.0.fill(0);
        std::sync::atomic::compiler_fence(Ordering::SeqCst);
    }
}

type PeerAuthNonceKey = (u16, u8, [u8; 16]);

pub(crate) struct PendingPeerAuthNonce {
    op_code: u16,
    role: ControlAuthRole,
    sender_id: u64,
    nonce: [u8; 16],
    ts_ms: u64,
    now_wall: u64,
}

struct PeerAuthNonceCache {
    cap: usize,
    nonces: HashMap<PeerAuthNonceKey, (u64, Instant, u64)>,
    per_sender_counts: HashMap<u64, usize>,
    non_meta_count: usize,
    by_mono_expiry: BTreeSet<(Instant, PeerAuthNonceKey)>,
    wall_rollback_defer_until: Option<Instant>,
}

impl PeerAuthNonceCache {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            nonces: HashMap::new(),
            per_sender_counts: HashMap::new(),
            non_meta_count: 0,
            by_mono_expiry: BTreeSet::new(),
            wall_rollback_defer_until: None,
        }
    }

    fn decrement_sender(&mut self, sender_id: u64) {
        if let Some(cnt) = self.per_sender_counts.get_mut(&sender_id) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                self.per_sender_counts.remove(&sender_id);
            }
        }
        if sender_id != 0 {
            self.non_meta_count = self.non_meta_count.saturating_sub(1);
        }
    }

    fn drain_expired_step(&mut self, now_wall: u64, now_mono: Instant, max_steps: usize) {
        if self.wall_rollback_defer_until.is_some_and(|u| now_mono < u) {
            return;
        }
        let mut steps = 0usize;
        while steps < max_steps {
            let Some(&(exp_mono, old_key)) = self.by_mono_expiry.first() else {
                break;
            };
            if exp_mono > now_mono {
                break;
            }
            self.by_mono_expiry.pop_first();
            steps += 1;
            if let Some(&(exp_wall, cur_mono, sender_id)) = self.nonces.get(&old_key)
                && cur_mono == exp_mono
            {
                if now_wall > exp_wall {
                    self.nonces.remove(&old_key);
                    self.decrement_sender(sender_id);
                } else {
                    let deferred = now_mono + Duration::from_secs(5);
                    self.nonces.insert(old_key, (exp_wall, deferred, sender_id));
                    self.by_mono_expiry.insert((deferred, old_key));
                    self.wall_rollback_defer_until = Some(deferred);
                    break;
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn check_and_insert(
        &mut self,
        op_code: u16,
        role: ControlAuthRole,
        sender_id: u64,
        nonce: [u8; 16],
        ts_ms: u64,
        now_wall: u64,
        now_mono: Instant,
    ) -> Result<()> {
        if nonce == [0u8; 16] {
            return Err(ZulufsError::PermissionDenied(
                "zero storage auth nonce".into(),
            ));
        }
        let key = (op_code, role as u8, nonce);
        if self.nonces.contains_key(&key) {
            return Err(ZulufsError::PermissionDenied(
                "replayed storage auth nonce".into(),
            ));
        }
        self.drain_expired_step(now_wall, now_mono, MAX_PEER_AUTH_NONCE_EXPIRY_PER_CALL);
        let reserved_meta = self.cap / 4;
        let max_non_meta = self.cap.saturating_sub(reserved_meta);
        let per_target_cap = (self.cap / 8).max(1);
        let needs_drain = self.nonces.len() >= self.cap
            || (sender_id != 0
                && (self.non_meta_count >= max_non_meta
                    || self.per_sender_counts.get(&sender_id).copied().unwrap_or(0)
                        >= per_target_cap));
        if needs_drain {
            while let Some(&(exp_mono, _)) = self.by_mono_expiry.first() {
                if exp_mono > now_mono {
                    break;
                }
                if self.wall_rollback_defer_until.is_some_and(|u| now_mono < u) {
                    break;
                }
                self.drain_expired_step(now_wall, now_mono, MAX_PEER_AUTH_NONCE_EXPIRY_PER_CALL);
                let still_full = self.nonces.len() >= self.cap
                    || (sender_id != 0
                        && (self.non_meta_count >= max_non_meta
                            || self.per_sender_counts.get(&sender_id).copied().unwrap_or(0)
                                >= per_target_cap));
                if !still_full {
                    break;
                }
            }
        }
        if sender_id != 0 {
            let sender_cnt = self.per_sender_counts.get(&sender_id).copied().unwrap_or(0);
            if sender_cnt >= per_target_cap {
                return Err(ZulufsError::Busy(format!(
                    "storage auth nonce per-sender quota reached for TargetId({sender_id}) ({sender_cnt} active entries)"
                )));
            }
            if self.non_meta_count >= max_non_meta {
                return Err(ZulufsError::Busy(format!(
                    "storage auth nonce non-Meta quota reached ({} active entries; {} reserved for Meta)",
                    self.non_meta_count, reserved_meta
                )));
            }
        }
        if self.nonces.len() >= self.cap {
            return Err(ZulufsError::Busy(format!(
                "storage auth nonce cache full ({} active entries)",
                self.nonces.len()
            )));
        }
        let exp_wall = ts_ms
            .saturating_add(DEFAULT_AUTH_MAX_SKEW_MS)
            .saturating_add(PEER_AUTH_NONCE_CLOCK_MARGIN_MS);
        let rem_ms = exp_wall.saturating_sub(now_wall).clamp(
            PEER_AUTH_NONCE_CLOCK_MARGIN_MS,
            DEFAULT_AUTH_MAX_SKEW_MS
                .saturating_mul(2)
                .saturating_add(PEER_AUTH_NONCE_CLOCK_MARGIN_MS),
        );
        let exp_mono = now_mono + Duration::from_millis(rem_ms);
        self.nonces.insert(key, (exp_wall, exp_mono, sender_id));
        *self.per_sender_counts.entry(sender_id).or_insert(0) += 1;
        if sender_id != 0 {
            self.non_meta_count = self.non_meta_count.saturating_add(1);
        }
        self.by_mono_expiry.insert((exp_mono, key));
        Ok(())
    }
}

enum ScrubKeySource {
    Scoped {
        admin: [u8; 32],
        break_glass: Option<[u8; 32]>,
    },
    DeriveFromShared {
        admin: [u8; 32],
        break_glass: Option<[u8; 32]>,
    },
}

const STREAM_STAGING_TTL: Duration = Duration::from_secs(30);
const MAX_STAGED_STREAMS: usize = 32;
const MAX_STAGED_STREAM_BYTES: usize = 128 * 1024 * 1024;
const SPILL_CACHE_GEN_STRIPES: usize = 256;

#[inline]
fn spill_cache_gen_stripe(key: &zulufs_common::ChunkKvKey) -> usize {
    (zulufs_common::ephemeral_block_xxh3_64(&key.to_be_bytes()) as usize)
        & (SPILL_CACHE_GEN_STRIPES - 1)
}

/// Configuration for [`StorageRpcServer`].
#[derive(Debug, Clone)]
pub struct StorageRpcServerConfig {
    pub target_id: TargetId,
    pub host_id: HostId,
    pub bind_addr: String,
    pub meta_endpoints: Vec<EndpointAddr>,
    pub boot_instance_id: u64,
    pub heartbeat_interval: Duration,
}

/// Preserves a configured hostname (e.g., `localhost:9101` or `storage-1.internal:9101`)
/// instead of collapsing it to `TcpListener::local_addr()`'s numeric IP, while substituting
/// the OS-assigned ephemeral port when `bind_addr` specifies `:0` (e.g., `localhost:0` ->
/// `localhost:<port>`). Numeric IP literals continue using `bound_ep`.
fn advertised_endpoint_for_bind(bind_addr: &str, bound_ep: &EndpointAddr) -> EndpointAddr {
    let trimmed = bind_addr.trim();
    if trimmed.is_empty() || trimmed.parse::<std::net::SocketAddr>().is_ok() {
        return bound_ep.clone();
    }
    if let Some((host, port_str)) = trimmed.rsplit_once(':')
        && !host.is_empty()
        && !host.contains(':')
        && let Ok(cfg_port) = port_str.parse::<u16>()
    {
        let actual_port = if cfg_port == 0 {
            bound_ep
                .as_str()
                .parse::<std::net::SocketAddr>()
                .map(|a| a.port())
                .unwrap_or(0)
        } else {
            cfg_port
        };
        if actual_port != 0 {
            return EndpointAddr::from(format!("{host}:{actual_port}"));
        }
    }
    bound_ep.clone()
}

struct LeaseAndTopology {
    origin: Instant,
    /// `None` at boot until initial `RegisterTarget` + `TargetHeartbeat` ACK (`ADR-0012`).
    lease: Option<TargetLeaseAnchor>,
    chain_table: ChainTable,
    /// Per-chain continuous-membership `serving_since_epoch`.
    serving_since: HashMap<ChainId, ChainEpoch>,
    /// Monotonic per-chain read-retirement ceiling (`req_epoch <= retired_ep` is fenced immediately
    /// before `PlacementGroup` opens the promoted `ChainEpoch` for writes).
    retired_chain_epochs: HashMap<ChainId, ChainEpoch>,
    cached_meta_leader: Option<EndpointAddr>,
}

impl LeaseAndTopology {
    fn new() -> Self {
        Self {
            origin: Instant::now(),
            lease: None,
            chain_table: ChainTable::default(),
            serving_since: HashMap::new(),
            retired_chain_epochs: HashMap::new(),
            cached_meta_leader: None,
        }
    }

    fn now_mono_ms(&self) -> u64 {
        self.origin.elapsed().as_millis() as u64
    }

    fn is_locally_readable(&self) -> bool {
        let now = self.now_mono_ms();
        self.lease.is_some_and(|a| a.is_locally_readable_at(now))
    }

    fn update_lease_monotonic(&mut self, anchor: TargetLeaseAnchor) {
        if self
            .lease
            .is_none_or(|cur| anchor.send_monotonic_ms() >= cur.send_monotonic_ms())
        {
            self.lease = Some(anchor);
        }
    }

    fn update_chain_table(&mut self, target_id: TargetId, table: ChainTable, was_readable: bool) {
        if table.table_epoch < self.chain_table.table_epoch {
            return;
        }
        let skipped_epoch = self.chain_table.table_epoch > 0
            && table.table_epoch > self.chain_table.table_epoch.saturating_add(1);
        if !was_readable {
            // Local lease had expired: reset continuous-membership anchors so stale pre-partition
            // read epochs are never accepted after a lease gap (`ADR-0012`).
            self.serving_since.clear();
        }
        for (cid, entry) in &table.chains {
            if entry.members.contains(&target_id) {
                let prev_ep = self
                    .chain_table
                    .chains
                    .get(cid)
                    .map(|prev| prev.chain_epoch);
                if skipped_epoch && prev_ep != Some(entry.chain_epoch) {
                    self.serving_since.insert(*cid, entry.chain_epoch);
                } else {
                    self.serving_since.entry(*cid).or_insert(entry.chain_epoch);
                }
                if let Some(&fenced_ep) = self.retired_chain_epochs.get(cid)
                    && let Some(min_ep) = self.serving_since.get_mut(cid)
                    && *min_ep <= fenced_ep
                {
                    *min_ep = ChainEpoch(fenced_ep.0.saturating_add(1));
                }
            } else {
                self.serving_since.remove(cid);
            }
        }
        self.serving_since
            .retain(|cid, _| table.chains.contains_key(cid));
        self.chain_table = table;
    }
}

struct StagedStream {
    base_offset: u32,
    total_len: usize,
    /// Ordered `(rel_offset, pinned_buf, verified_checksums)` segments preserving `FixedBufSlice`
    /// without copying into a contiguous `<= 64 MiB` `Vec<u8>` (`P1-3`).
    parts: Vec<(usize, PinnedWriteBuf, WriteChecksums)>,
    last_touch: Instant,
}

impl StagedStream {
    fn detach_pinned_to_bytes(&mut self) -> usize {
        let mut detached = 0usize;
        for (_, buf, _) in &mut self.parts {
            if let PinnedWriteBuf::Pinned(slice) = buf {
                *buf = PinnedWriteBuf::Bytes(Bytes::copy_from_slice(slice));
                detached += 1;
            }
        }
        detached
    }
}

const MAX_STAGED_CHUNK_KV_BYTES_PER_PEER: usize = 128 * 1024 * 1024;
const MAX_STAGED_CHUNK_KV_BYTES: usize = 256 * 1024 * 1024;
const MAX_SPILLED_READ_CACHE_BYTES: usize = 128 * 1024 * 1024;
const MAX_STAGED_CHUNK_KV_STREAMS_PER_PEER: usize = 32;
const MAX_STAGED_CHUNK_KV_STREAMS: usize = 64;
const MIN_STAGED_CHUNK_KV_NON_FINAL_WINDOW_BYTES: usize = zulufs_common::TINY_KV_MAX_BYTES;
const CHUNK_KV_STAGING_IDLE_TTL: Duration = Duration::from_secs(30);
const CHUNK_KV_STAGING_MAX_LIFETIME: Duration = Duration::from_secs(120);
const MAX_BATCH_INLINE_CHUNK_KV_BYTES: usize = 512 * 1024;
const MAX_CHUNK_KV_BATCH_GET_ITEMS: usize = 1024;

type ChunkKvStageKey = (u128, zulufs_common::ChunkKvKey, u64);

struct StagedChunkKv {
    total_len: usize,
    expected_next_offset: usize,
    buf: Vec<u8>,
    ttl_ms: Option<u64>,
    created_at: Instant,
    last_touch: Instant,
}

fn chunk_kv_staging_admits(
    staging: &HashMap<ChunkKvStageKey, StagedChunkKv>,
    stage_key: &ChunkKvStageKey,
    total_len: usize,
) -> bool {
    let peer = stage_key.0;
    let mut active_streams = 0usize;
    let mut cur_bytes = 0usize;
    let mut peer_streams = 0usize;
    let mut peer_bytes = 0usize;
    for (k, v) in staging {
        if k == stage_key {
            continue;
        }
        active_streams += 1;
        cur_bytes = cur_bytes.saturating_add(v.total_len);
        if k.0 == peer {
            peer_streams += 1;
            peer_bytes = peer_bytes.saturating_add(v.total_len);
        }
    }
    active_streams < MAX_STAGED_CHUNK_KV_STREAMS
        && cur_bytes.saturating_add(total_len) <= MAX_STAGED_CHUNK_KV_BYTES
        && peer_streams < MAX_STAGED_CHUNK_KV_STREAMS_PER_PEER
        && peer_bytes.saturating_add(total_len) <= MAX_STAGED_CHUNK_KV_BYTES_PER_PEER
}

struct StagedSpillRead {
    data: Bytes,
    xxh3_64_digest: u64,
    expires_at_ms: u64,
    last_touch: Instant,
}

#[derive(Debug, Clone, Copy)]
struct ChunkKvServeOpts {
    rma_window: Option<zulufs_common::RmaWindowDesc>,
    offset: u32,
    max_len: Option<u32>,
    skip_oversized_inline: Option<usize>,
}

struct ServedChunkKvItem {
    hit: bool,
    from_dram: bool,
    byte_len: u32,
    xxh3_64_digest: Option<u64>,
    inline_data: Option<Vec<u8>>,
}

impl ServedChunkKvItem {
    const fn miss() -> Self {
        Self {
            hit: false,
            from_dram: false,
            byte_len: 0,
            xxh3_64_digest: None,
            inline_data: None,
        }
    }
}

struct VerifiedScrubAuth<'a> {
    scrub_key: [u8; 32],
    envelope_ts_ms: u64,
    req_nonce: [u8; 16],
    inner: &'a [u8],
}

/// Networked `StorageTarget` server with `TargetLeaseAnchor` fencing, `PlacementGroup` heartbeats,
/// and full 3-replica CRAQ replication / `VersionArbiter` / healing / scrubber integration.
pub struct StorageRpcServer<K: KvEngine> {
    target: Arc<StorageTarget<K>>,
    config: StorageRpcServerConfig,
    endpoint: OnceLock<EndpointAddr>,
    tcp: Arc<TcpTransport>,
    rdma_dual_pd: Option<Arc<RdmaDualPdServer>>,
    meta_client: Arc<DualModeTransport>,
    peer_client: Arc<DualModeTransport>,
    state: Arc<RwLock<LeaseAndTopology>>,
    dedup: Arc<RpcDedupCache>,
    chunk_kv_dedup: Arc<RpcDedupCache>,
    head_coord: Arc<ChunkHeadCoordinator>,
    tail_queue: Arc<TailCommitQueue>,
    splice_gate: Arc<SpliceGate>,
    arbiter: Arc<VersionArbiterBatcher>,
    last_4a_seq: Mutex<HashMap<ChainId, u64>>,
    /// Locally tripped `4b` slow-learner circuit breakers keyed by `(chain_id, chain_epoch, learner_tid)` (`P1-2`).
    detached_4b: Arc<Mutex<HashSet<(ChainId, ChainEpoch, TargetId)>>>,
    /// Per-chain `Tail` commit vs `4b` pre-promotion cut gate (`B-P0-2`).
    tail_4b_gates: Mutex<HashMap<ChainId, Arc<tokio::sync::RwLock<()>>>>,
    /// Per-chain read drain gate ensuring zero in-flight `Read-Any` responses escape after
    /// `StorageFenceChainRead` acknowledges retirement of `(chain_id, <= fence_up_to_epoch)`.
    chain_read_gates: Mutex<HashMap<ChainId, Arc<tokio::sync::RwLock<()>>>>,
    /// `E_4b` epochs sealed on `Tail` during final `4b -> Serving` promotion handoff (`B-P0-2`).
    sealed_4b_epochs: Arc<RwLock<HashSet<(ChainId, ChainEpoch)>>>,
    heartbeat_seq: AtomicU64,
    heartbeat_lock: tokio::sync::Mutex<()>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    refresh_lock: tokio::sync::Mutex<()>,
    /// Active multi-subblock streaming chunk assemblies keyed by `(peer_instance_id, chain_id, chunk_id, stream_id)`.
    stream_staging: Mutex<HashMap<(u128, ChainId, ChunkId, u64), StagedStream>>,
    /// Active multi-window `<= 2 MiB` RMA `Slot2M64M` `ChunkKvPut` assemblies keyed by
    /// `(peer_instance_id, key, stream_id)` so concurrent writers never collide (`R1 P0-9`, `R2 P0-1`).
    chunk_kv_staging: Mutex<HashMap<(u128, zulufs_common::ChunkKvKey, u64), StagedChunkKv>>,
    /// Bounded (`<= 128 MiB`) per-peer read-continuation cache for multi-window (`> 2 MiB`)
    /// NVMe `SpillHit`s so windows `1..32` serve `O(1)` slices with `1.0x` NVMe I/O.
    spill_read_cache: Mutex<HashMap<(u128, zulufs_common::ChunkKvKey), StagedSpillRead>>,
    /// 256-way striped invalidation generations preventing TOCTOU stale insertion into
    /// `spill_read_cache` across `serve_spill_bytes(...).await` (`R2 P1-3`).
    spill_cache_gen: Box<[AtomicU64; SPILL_CACHE_GEN_STRIPES]>,
    /// Tier-0 DRAM Ring serving `256-bit` `Chunk KV` reads/writes with CQE-bounded DMA leases.
    dram_ring: Arc<Tier0DramRing>,
    /// Autonomous background health, healing, bit-rot repair, and `< 1 ms` fatal-I/O fencing state.
    autonomy: Arc<StorageAutonomyState>,
    /// Background high-watermark async NVMe spill worker handle for [`Self::dram_ring`].
    dram_spill_handle: Mutex<Option<BackgroundSpillHandle>>,
    /// Optional pre-shared cluster authentication token for `Peer-Cluster PD` admission (`ADR-0015`).
    rdma_cluster_token: RwLock<Option<String>>,
    /// Target-bound admission key used to authenticate control-plane RPCs with `PlacementGroup`
    /// and derive the coordinator fence key for `StorageFenceChainRead` (never holds a cluster-wide
    /// node secret).
    target_admission_key: Arc<RwLock<[u8; 32]>>,
    /// Target-bound derived `OperatorAdmin` scrub key authorizing `StorageTriggerScrub` strictly
    /// for this `(target_id, host_id, rack_id, endpoint)` (never retains shared admin secret).
    target_scrub_admin_key: RwLock<[u8; 32]>,
    /// Optional target-bound derived `BreakGlassAdmin` scrub key (rejected by `StorageFenceChainRead`).
    target_scrub_break_glass_key: RwLock<Option<[u8; 32]>>,
    /// Single-use replay cache of accepted `StorageTriggerScrub` nonces (`nonce -> (ts_ms, mono_exp)`).
    seen_scrub_nonces: Mutex<HashMap<[u8; 16], (u64, Instant)>>,
    /// Single-use replay cache of accepted `StorageFenceChainRead` nonces (`nonce -> (ts_ms, mono_exp)`).
    seen_fence_nonces: Mutex<HashMap<[u8; 16], (u64, Instant)>>,
    /// Serializes overlapping on-demand scrub passes on this target.
    scrub_lock: tokio::sync::Mutex<()>,
    /// Derived cluster write-capability verification key fetched via `PlacementGetWriteCapKey`
    /// (`None` when standalone without `meta_endpoints` or before legacy MetaServer upgrade).
    write_cap_key: RwLock<Option<[u8; 32]>>,
    /// Fail-closed enforcement toggle (`true` whenever `meta_endpoints` is non-empty unless a
    /// legacy MetaServer explicitly reports unknown/unsupported op-code).
    require_write_cap: AtomicBool,
    /// Derived Ed25519 Meta verifying key fetched via `PlacementGetPeerAuthKey`.
    meta_storage_verifying_key: RwLock<Option<[u8; 32]>>,
    /// Per-target Ed25519 verifying keys fetched via `PlacementGetPeerAuthKey`.
    peer_verifying_keys: RwLock<HashMap<TargetId, [u8; 32]>>,
    /// Rate-limits reactive `fetch_peer_auth_key_once` refreshes on missing/mismatched peer keys.
    last_peer_key_refresh: Mutex<Option<Instant>>,
    /// Fail-closed storage-peer auth toggle (`true` whenever `meta_endpoints` is non-empty unless a
    /// legacy MetaServer explicitly reports unknown/unsupported op-code).
    require_peer_auth: AtomicBool,
    /// Persisted per-inode `WriteCapToken` revocation floors (`ino -> (min_cap_gen, retention_until_ms)`).
    revoked_inode_caps: RwLock<HashMap<InodeId, (u64, u64)>>,
    /// Shared/exclusive drain gate: write RPCs hold a shared read guard from `enforce_write_cap`
    /// through replication completion, while `StorageRevokeWriteCap` acquires an exclusive write
    /// guard after persisting the revocation floor and before ACKing.
    pub(crate) write_cap_revoke_gate: tokio::sync::RwLock<()>,
    /// Persisted per-shard `WriteCapToken` revocation epochs (`shard -> min_shard_cap_epoch`).
    min_shard_cap_epochs: RwLock<HashMap<HomeShardId, u64>>,
    /// Serializes durable `wci/` and `wcs/` floor updates between `StorageRevokeWriteCap` and
    /// `PlacementGetPeerAuthKey` so a lower value can never overwrite a higher persisted floor.
    write_cap_revoke_lock: tokio::sync::Mutex<()>,
    /// Tracks whether `fetch_peer_auth_key_once` durably persisted all `shard_cap_epochs`.
    peer_auth_epochs_synced: AtomicBool,
    /// Replay cache for low-rate admin/destructive storage peer RPCs.
    seen_peer_admin_nonces: Mutex<PeerAuthNonceCache>,
    /// Replay cache for high-rate data-plane storage peer RPCs (`CraqForwardWrite`, `CraqCommitClean`).
    seen_peer_data_nonces: Mutex<PeerAuthNonceCache>,
}

impl<K: KvEngine> StorageRpcServer<K> {
    /// Starts the `StorageRpcServer`, binds TCP `Control` + `BulkData` lanes, registers with
    /// `PlacementGroup`, and launches the background `TargetHeartbeatLoop` + 6 autonomy loops.
    pub async fn start(
        config: StorageRpcServerConfig,
        target: Arc<StorageTarget<K>>,
    ) -> Result<Arc<Self>> {
        Self::start_with_dram_ring(config, target, Tier0DramRingConfig::default()).await
    }

    /// Starts [`StorageRpcServer`] with an explicit [`Tier0DramRingConfig`].
    pub async fn start_with_dram_ring(
        config: StorageRpcServerConfig,
        target: Arc<StorageTarget<K>>,
        dram_ring_config: Tier0DramRingConfig,
    ) -> Result<Arc<Self>> {
        Self::start_with_autonomy(
            config,
            target,
            dram_ring_config,
            StorageAutonomyConfig::default(),
        )
        .await
    }

    /// Starts [`StorageRpcServer`] with explicit [`Tier0DramRingConfig`] and [`StorageAutonomyConfig`].
    pub async fn start_with_autonomy(
        config: StorageRpcServerConfig,
        target: Arc<StorageTarget<K>>,
        dram_ring_config: Tier0DramRingConfig,
        autonomy_config: StorageAutonomyConfig,
    ) -> Result<Arc<Self>> {
        let explicit_target_key = match std::env::var("ZULUFS_TARGET_AUTH_TOKEN") {
            Ok(raw) if !raw.trim().is_empty() => match NodeAuthCredential::parse_token(&raw)? {
                NodeAuthCredential::TargetScoped(key) => Some(key),
                NodeAuthCredential::ClusterSecret(_) => {
                    return Err(ZulufsError::PermissionDenied(
                        "StorageRpcServer requires target-scoped credentials (zulufs-target-v1:<64-hex>); cluster-wide node secrets are rejected"
                            .into(),
                    ));
                }
            },
            _ => match std::env::var("ZULUFS_NODE_AUTH_TOKEN") {
                Ok(raw) if !raw.trim().is_empty() => match NodeAuthCredential::parse_token(&raw)? {
                    NodeAuthCredential::TargetScoped(key) => Some(key),
                    NodeAuthCredential::ClusterSecret(_) => {
                        return Err(ZulufsError::PermissionDenied(
                            "StorageRpcServer requires target-scoped credentials (zulufs-target-v1:<64-hex>); cluster-wide node secrets are rejected"
                                .into(),
                        ));
                    }
                },
                _ => None,
            },
        };
        Self::start_with_autonomy_and_auth_inner(
            config,
            target,
            dram_ring_config,
            autonomy_config,
            explicit_target_key,
            ScrubKeySource::DeriveFromShared {
                admin: default_admin_auth_secret(),
                break_glass: default_break_glass_auth_secret(),
            },
        )
        .await
    }

    /// Starts [`StorageRpcServer`] with explicit target-scoped node and operator-admin credentials.
    /// Cluster-wide node secrets are strictly rejected; shared operator secrets are derived to
    /// per-target scrub keys immediately upon bind and zeroed from local stack memory.
    pub async fn start_with_autonomy_and_auth(
        config: StorageRpcServerConfig,
        target: Arc<StorageTarget<K>>,
        dram_ring_config: Tier0DramRingConfig,
        autonomy_config: StorageAutonomyConfig,
        node_auth_cred: NodeAuthCredential,
        admin_auth_secret: [u8; 32],
        break_glass_auth_secret: Option<[u8; 32]>,
    ) -> Result<Arc<Self>> {
        let target_key = match node_auth_cred {
            NodeAuthCredential::TargetScoped(key) => key,
            NodeAuthCredential::ClusterSecret(_) => {
                return Err(ZulufsError::PermissionDenied(
                    "StorageRpcServer requires target-scoped credentials (zulufs-target-v1:<64-hex>); cluster-wide node secrets are rejected"
                        .into(),
                ));
            }
        };
        Self::start_with_autonomy_and_auth_inner(
            config,
            target,
            dram_ring_config,
            autonomy_config,
            Some(target_key),
            ScrubKeySource::DeriveFromShared {
                admin: admin_auth_secret,
                break_glass: break_glass_auth_secret,
            },
        )
        .await
    }

    /// Starts [`StorageRpcServer`] with strictly pre-derived target-scoped admission and scrub
    /// keys so shared cluster or operator-admin secrets never enter this process.
    pub async fn start_with_autonomy_and_scoped_keys(
        config: StorageRpcServerConfig,
        target: Arc<StorageTarget<K>>,
        dram_ring_config: Tier0DramRingConfig,
        autonomy_config: StorageAutonomyConfig,
        node_auth_cred: NodeAuthCredential,
        target_scrub_admin_key: [u8; 32],
        target_scrub_break_glass_key: Option<[u8; 32]>,
    ) -> Result<Arc<Self>> {
        let target_key = match node_auth_cred {
            NodeAuthCredential::TargetScoped(key) => key,
            NodeAuthCredential::ClusterSecret(_) => {
                return Err(ZulufsError::PermissionDenied(
                    "StorageRpcServer requires target-scoped credentials (zulufs-target-v1:<64-hex>); cluster-wide node secrets are rejected"
                        .into(),
                ));
            }
        };
        Self::start_with_autonomy_and_auth_inner(
            config,
            target,
            dram_ring_config,
            autonomy_config,
            Some(target_key),
            ScrubKeySource::Scoped {
                admin: target_scrub_admin_key,
                break_glass: target_scrub_break_glass_key,
            },
        )
        .await
    }

    async fn start_with_autonomy_and_auth_inner(
        config: StorageRpcServerConfig,
        target: Arc<StorageTarget<K>>,
        dram_ring_config: Tier0DramRingConfig,
        autonomy_config: StorageAutonomyConfig,
        explicit_target_key: Option<[u8; 32]>,
        scrub_key_source: ScrubKeySource,
    ) -> Result<Arc<Self>> {
        let tcp = TcpTransport::new();
        let meta_cfg = DualModeConfig {
            tcp_rpc_timeout: Duration::from_millis(500),
            ..DualModeConfig::default()
        };
        let meta_client = DualModeTransport::tcp_only(TcpTransport::new(), meta_cfg);
        // P1-6: Give nested `Head -> Mid -> Tail` peer hops `200 ms` RDMA timeout (< client
        // `350 ms`, both strictly inside the `< 500 ms` failover budget).
        let peer_cfg = DualModeConfig {
            rdma_rpc_timeout: Duration::from_millis(200),
            tcp_rpc_timeout: Duration::from_secs(5),
            ..DualModeConfig::default()
        };
        let peer_tcp = TcpTransport::new();
        let (rdma_dual_pd, peer_client) = match RdmaDualPdServer::try_open(
            target.pool(),
            tcp.instance_id(),
            4096,
        ) {
            Ok(rdma) => {
                tcp.set_rdma_responder(Arc::clone(&rdma) as Arc<dyn ServerRmaResponder>);
                let peer_rdma = rdma.peer_cluster_transport(
                    Arc::clone(&peer_tcp),
                    config.target_id,
                    peer_cfg.rdma_rpc_timeout,
                );
                tracing::info!(
                    target_id = config.target_id.0,
                    "StorageRpcServer initialized Dual-PD RDMA (Client-Facing PD + Peer-Cluster PD)"
                );
                (
                    Some(rdma),
                    DualModeTransport::with_rma(peer_tcp, peer_rdma, peer_cfg),
                )
            }
            Err(ZulufsError::RdmaUnavailable(reason)) => {
                tracing::debug!(
                    target_id = config.target_id.0,
                    %reason,
                    "StorageRpcServer falling back to TcpTransport"
                );
                (None, DualModeTransport::tcp_only(peer_tcp, peer_cfg))
            }
            Err(err) => {
                tracing::warn!(
                    target_id = config.target_id.0,
                    error = %err,
                    "StorageRpcServer RDMA init error; falling back to TcpTransport"
                );
                (None, DualModeTransport::tcp_only(peer_tcp, peer_cfg))
            }
        };
        let default_cluster_token = std::env::var("ZULUFS_RDMA_CLUSTER_TOKEN")
            .ok()
            .filter(|s| !s.is_empty());
        peer_client.set_rdma_cluster_token(default_cluster_token.clone());
        let dram_ring = Arc::new(Tier0DramRing::try_new_with_rdma(
            dram_ring_config,
            rdma_dual_pd.as_deref(),
        )?);
        let dram_spill_handle = dram_ring.spawn_bg_spill_worker(Arc::clone(&target));
        let state = Arc::new(RwLock::new(LeaseAndTopology::new()));
        let dedup = Arc::new(RpcDedupCache::new(4096));
        let chunk_kv_dedup = Arc::new(RpcDedupCache::new(4096));
        let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
        let (autonomy, bad_chunk_rx) = StorageAutonomyState::new(autonomy_config);
        {
            let autonomy_lat = Arc::clone(&autonomy);
            let autonomy_err = Arc::clone(&autonomy);
            let state_err = Arc::clone(&state);
            target.attach_local_storage_hook(Arc::new(
                crate::engine::meta_store::LocalStorageHook {
                    on_fg_elapsed_us: Box::new(move |elapsed_us| {
                        autonomy_lat.record_io_sample(elapsed_us);
                    }),
                    on_local_error: Box::new(move |err| {
                        if let Some((code, msg)) = crate::autonomy::extract_fatal_media_errno(err) {
                            let _ = autonomy_err.latch_fatal_io(code, msg);
                            if autonomy_err.is_fenced_for_fatal_io() {
                                state_err.write().lease = None;
                            }
                        }
                    }),
                },
            ));
        }

        let (persisted_inode_caps, persisted_shard_epochs) = target
            .meta_store()
            .load_write_cap_revocations(&**target.kv(), current_wall_ms())
            .await?;

        let server = Arc::new(Self {
            target,
            config: config.clone(),
            endpoint: OnceLock::new(),
            tcp: Arc::clone(&tcp),
            rdma_dual_pd,
            meta_client,
            peer_client,
            state,
            dedup,
            chunk_kv_dedup,
            head_coord: Arc::new(ChunkHeadCoordinator::new()),
            tail_queue: Arc::new(TailCommitQueue::new()),
            splice_gate: Arc::new(SpliceGate::new()),
            arbiter: Arc::new(VersionArbiterBatcher::new()),
            last_4a_seq: Mutex::new(HashMap::new()),
            detached_4b: Arc::new(Mutex::new(HashSet::new())),
            tail_4b_gates: Mutex::new(HashMap::new()),
            chain_read_gates: Mutex::new(HashMap::new()),
            sealed_4b_epochs: Arc::new(RwLock::new(HashSet::new())),
            heartbeat_seq: AtomicU64::new(1),
            heartbeat_lock: tokio::sync::Mutex::new(()),
            shutdown_tx,
            refresh_lock: tokio::sync::Mutex::new(()),
            stream_staging: Mutex::new(HashMap::new()),
            chunk_kv_staging: Mutex::new(HashMap::new()),
            spill_read_cache: Mutex::new(HashMap::new()),
            spill_cache_gen: Box::new(std::array::from_fn(|_| AtomicU64::new(0))),
            dram_ring,
            autonomy,
            dram_spill_handle: Mutex::new(Some(dram_spill_handle)),
            rdma_cluster_token: RwLock::new(default_cluster_token),
            target_admission_key: Arc::new(RwLock::new([0u8; 32])),
            target_scrub_admin_key: RwLock::new([0u8; 32]),
            target_scrub_break_glass_key: RwLock::new(None),
            seen_scrub_nonces: Mutex::new(HashMap::new()),
            seen_fence_nonces: Mutex::new(HashMap::new()),
            scrub_lock: tokio::sync::Mutex::new(()),
            write_cap_key: RwLock::new(None),
            require_write_cap: AtomicBool::new(!config.meta_endpoints.is_empty()),
            meta_storage_verifying_key: RwLock::new(None),
            peer_verifying_keys: RwLock::new(HashMap::new()),
            last_peer_key_refresh: Mutex::new(None),
            require_peer_auth: AtomicBool::new(!config.meta_endpoints.is_empty()),
            revoked_inode_caps: RwLock::new(persisted_inode_caps),
            write_cap_revoke_gate: tokio::sync::RwLock::new(()),
            min_shard_cap_epochs: RwLock::new(persisted_shard_epochs),
            write_cap_revoke_lock: tokio::sync::Mutex::new(()),
            peer_auth_epochs_synced: AtomicBool::new(false),
            seen_peer_admin_nonces: Mutex::new(PeerAuthNonceCache::new(MAX_PEER_AUTH_NONCES)),
            seen_peer_data_nonces: Mutex::new(PeerAuthNonceCache::new(MAX_PEER_AUTH_NONCES)),
        });

        let handler: Arc<dyn RpcHandler> = Arc::new(ServerHandlerAdapter(Arc::clone(&server)));
        let checker: Arc<dyn PrePayloadEpochChecker> =
            Arc::new(ServerEpochChecker(Arc::clone(&server)));
        let bind_addr = config.bind_addr.trim();
        let bound_ep = tcp
            .bind_and_serve(bind_addr, handler, Some(checker))
            .await?;
        let advertised_ep = advertised_endpoint_for_bind(bind_addr, &bound_ep);
        if let Some(key) = explicit_target_key {
            *server.target_admission_key.write() = key;
        } else {
            let mut secret = default_node_auth_secret();
            let derived = derive_target_node_key(
                &secret,
                config.target_id,
                config.host_id,
                server.rack_id(),
                advertised_ep.as_str(),
            );
            secret.fill(0);
            *server.target_admission_key.write() = derived;
        }
        match scrub_key_source {
            ScrubKeySource::Scoped { admin, break_glass } => {
                *server.target_scrub_admin_key.write() = admin;
                *server.target_scrub_break_glass_key.write() = break_glass;
            }
            ScrubKeySource::DeriveFromShared {
                mut admin,
                mut break_glass,
            } => {
                let rack = server.rack_id();
                let derived_admin = derive_target_scrub_key(
                    &admin,
                    config.target_id,
                    config.host_id,
                    rack,
                    advertised_ep.as_str(),
                );
                admin.fill(0);
                let derived_bg = break_glass.as_mut().map(|bg| {
                    let k = derive_target_scrub_key(
                        bg,
                        config.target_id,
                        config.host_id,
                        rack,
                        advertised_ep.as_str(),
                    );
                    bg.fill(0);
                    k
                });
                *server.target_scrub_admin_key.write() = derived_admin;
                *server.target_scrub_break_glass_key.write() = derived_bg;
            }
        }
        let _ = server.endpoint.set(advertised_ep);

        if !server.config.meta_endpoints.is_empty() {
            if let Err(err) = server.register_and_heartbeat_once().await {
                server.shutdown();
                return Err(err);
            }
            let bg = Arc::clone(&server);
            let hb_interval = server.config.heartbeat_interval;
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = shutdown_rx.changed() => {
                            if *shutdown_rx.borrow() {
                                break;
                            }
                        }
                        _ = tokio::time::sleep(hb_interval) => {
                            let _ = bg.send_heartbeat_once().await;
                        }
                    }
                }
            });
        }

        let autonomy_shutdown_rx = server.shutdown_tx.subscribe();
        spawn_autonomy_loops(Arc::clone(&server), bad_chunk_rx, autonomy_shutdown_rx);

        Ok(server)
    }

    #[inline]
    pub fn endpoint(&self) -> &EndpointAddr {
        self.endpoint
            .get()
            .expect("StorageRpcServer endpoint initialized at start()")
    }

    #[inline]
    pub fn target(&self) -> &Arc<StorageTarget<K>> {
        &self.target
    }

    #[inline]
    pub fn target_id(&self) -> TargetId {
        self.config.target_id
    }

    #[inline]
    pub fn boot_instance_id(&self) -> u64 {
        self.config.boot_instance_id
    }

    #[inline]
    pub fn rack_id(&self) -> RackId {
        self.autonomy
            .config()
            .rack_id
            .unwrap_or(RackId(self.config.host_id.0 as u16))
    }

    #[inline]
    pub fn has_meta_endpoints(&self) -> bool {
        !self.config.meta_endpoints.is_empty()
    }

    #[inline]
    pub fn autonomy(&self) -> &Arc<StorageAutonomyState> {
        &self.autonomy
    }

    /// Latches a fatal physical media/WAL error (`EIO=5`, `ENODEV=19`, `EROFS=30`), immediately
    /// revoking the local `TargetLeaseAnchor` (`< 1 ms` `Fenced In-Place` Read-Any/write cutoff)
    /// and waking the background `PlacementReportFatalIo` self-fencing task.
    pub fn notify_fatal_media_io(&self, errno_code: i32, reason: impl Into<String>) -> bool {
        let latched = self.autonomy.latch_fatal_io(errno_code, reason.into());
        if self.autonomy.is_fenced_for_fatal_io() {
            self.state.write().lease = None;
        }
        latched
    }

    #[inline]
    pub fn dram_ring(&self) -> &Arc<Tier0DramRing> {
        &self.dram_ring
    }

    /// Returns `true` when hardware Dual-PD RDMA (`Client-Facing PD` + `Peer-Cluster PD`) is active.
    #[inline]
    pub fn is_rdma_enabled(&self) -> bool {
        self.rdma_dual_pd.is_some()
    }

    #[inline]
    pub(crate) fn peer_client(&self) -> &Arc<DualModeTransport> {
        &self.peer_client
    }

    #[inline]
    pub(crate) fn head_coord(&self) -> &Arc<ChunkHeadCoordinator> {
        &self.head_coord
    }

    #[inline]
    pub(crate) fn tail_queue(&self) -> &Arc<TailCommitQueue> {
        &self.tail_queue
    }

    #[inline]
    pub(crate) fn splice_gate(&self) -> &Arc<SpliceGate> {
        &self.splice_gate
    }

    pub fn chain_table_snapshot(&self) -> ChainTable {
        self.state.read().chain_table.clone()
    }

    pub(crate) fn current_chain_epoch(&self, chain_id: ChainId) -> Option<ChainEpoch> {
        self.state
            .read()
            .chain_table
            .chains
            .get(&chain_id)
            .map(|c| c.chain_epoch)
    }

    fn prune_stale_4b_state(&self, table: &ChainTable) {
        self.detached_4b.lock().retain(|&(cid, ep, tid)| {
            table
                .chains
                .get(&cid)
                .is_some_and(|e| e.chain_epoch == ep && e.tail_learner == Some(tid))
        });
        self.sealed_4b_epochs
            .write()
            .retain(|&(cid, ep)| table.chains.get(&cid).is_some_and(|e| e.chain_epoch == ep));
    }

    pub(crate) fn apply_fresh_chain_table(&self, table: ChainTable) {
        let advanced = {
            let mut st = self.state.write();
            let prev_ep = st.chain_table.table_epoch;
            let was_readable = st.is_locally_readable();
            st.update_chain_table(self.config.target_id, table, was_readable);
            self.prune_stale_4b_state(&st.chain_table);
            st.chain_table.table_epoch > prev_ep
        };
        if advanced {
            self.autonomy.notify_topology_changed();
        }
    }

    pub(crate) fn tail_4b_gate(&self, chain_id: ChainId) -> Arc<tokio::sync::RwLock<()>> {
        let mut g = self.tail_4b_gates.lock();
        Arc::clone(
            g.entry(chain_id)
                .or_insert_with(|| Arc::new(tokio::sync::RwLock::new(()))),
        )
    }

    pub(crate) fn chain_read_gate(&self, chain_id: ChainId) -> Arc<tokio::sync::RwLock<()>> {
        let mut g = self.chain_read_gates.lock();
        Arc::clone(
            g.entry(chain_id)
                .or_insert_with(|| Arc::new(tokio::sync::RwLock::new(()))),
        )
    }

    fn target_node_auth_key(&self) -> [u8; 32] {
        *self.target_admission_key.read()
    }

    fn target_fence_auth_key(&self) -> [u8; 32] {
        derive_target_fence_key_from_admission_key(&self.target_node_auth_key())
    }

    pub(crate) fn is_4b_epoch_sealed(&self, chain_id: ChainId, chain_epoch: ChainEpoch) -> bool {
        self.sealed_4b_epochs
            .read()
            .contains(&(chain_id, chain_epoch))
    }

    /// Atomically validates lease, active membership at exact `req_epoch` (and writable Head when
    /// `require_writable_head == true`), AND that `(chain_id, req_epoch)` is NOT sealed for
    /// `4b -> Serving` promotion (`R6 P0-1`). Acquires `state.read()` -> `sealed_4b_epochs.read()`
    /// matching `prune_stale_4b_state`'s `state.write()` -> `sealed_4b_epochs.write()` lock order.
    pub(crate) fn validate_tail_not_4b_sealed(
        &self,
        chain_id: ChainId,
        req_epoch: ChainEpoch,
        require_writable_head: bool,
    ) -> Result<()> {
        let st = self.state.read();
        if self.autonomy.is_fenced_for_fatal_io() || !st.is_locally_readable() {
            return Err(ZulufsError::TargetLeaseExpired {
                target_id: self.config.target_id,
            });
        }
        let Some(entry) = st.chain_table.chains.get(&chain_id) else {
            return Err(ZulufsError::StaleChainEpoch {
                expected: ChainEpoch(0),
                actual: req_epoch,
            });
        };
        let valid_role = if require_writable_head {
            entry.head() == Some(self.config.target_id)
        } else {
            entry.members.contains(&self.config.target_id)
        };
        if !valid_role
            || req_epoch != entry.chain_epoch
            || st
                .retired_chain_epochs
                .get(&chain_id)
                .is_some_and(|&fenced_ep| req_epoch <= fenced_ep)
        {
            return Err(ZulufsError::StaleChainEpoch {
                expected: entry.chain_epoch,
                actual: req_epoch,
            });
        }
        if require_writable_head && entry.read_only_degraded {
            return Err(ZulufsError::NoSpaceSoftWatermark {
                slice_id: zulufs_common::SliceId(0),
                available_bytes: 0,
                required_bytes: 1,
            });
        }
        if self
            .sealed_4b_epochs
            .read()
            .contains(&(chain_id, req_epoch))
        {
            return Err(ZulufsError::StaleChainEpoch {
                expected: ChainEpoch(req_epoch.0.saturating_add(1)),
                actual: req_epoch,
            });
        }
        Ok(())
    }

    /// Seals `(chain_id, chain_epoch)` on `Tail` after draining active `E_4b` commits so ZERO
    /// post-`e4b_cut_seq` write can commit on `Tail` without the promoting learner (`B-P0-2`).
    /// Spawns an adaptive `(coordinator_grace_ms + 1 s)` watchdog that detaches the learner via
    /// Meta if promotion stalls/crashes while accommodating a lease-expiry retirement barrier.
    pub(crate) fn seal_4b_epoch_with_watchdog(
        &self,
        chain_id: ChainId,
        chain_epoch: ChainEpoch,
        learner_tid: Option<TargetId>,
    ) {
        // Only seal `(chain_id, chain_epoch)` when an active `4b` `tail_learner` is actually
        // attached at `chain_epoch` (when `None`, `PlacementPromoteTailLearner` is impossible
        // and no watchdog could detach a nonexistent learner!).
        let Some(ltid) = learner_tid else {
            return;
        };
        let newly_sealed = self
            .sealed_4b_epochs
            .write()
            .insert((chain_id, chain_epoch));
        if !newly_sealed || self.config.meta_endpoints.is_empty() {
            return;
        }
        let watchdog_ms = self
            .state
            .read()
            .lease
            .map_or(3_500, |a| a.coordinator_grace_ms().saturating_add(1_000))
            .max(1_500);
        let auth_key = self.target_node_auth_key();
        let sealed_4b_epochs = Arc::clone(&self.sealed_4b_epochs);
        let detached_4b = Arc::clone(&self.detached_4b);
        let state = Arc::clone(&self.state);
        let meta_client = Arc::clone(&self.meta_client);
        let meta_endpoints = self.config.meta_endpoints.clone();
        let my_tid = self.config.target_id;
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        tokio::spawn(async move {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        return;
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(watchdog_ms)) => {}
            }
            // R5 P0-1: NEVER unseal `(chain_id, chain_epoch)` while `ChainTable` still holds
            // `(chain_epoch, tail_learner == Some(ltid))` — retry `PlacementDetachTailLearner`
            // until Meta advances `chain_epoch` (or server shuts down) so post-cut writes can
            // never race a delayed `PromoteTailLearner(Some(E_4b))`!
            loop {
                if *shutdown_rx.borrow() {
                    return;
                }
                let still_same_epoch = state
                    .read()
                    .chain_table
                    .chains
                    .get(&chain_id)
                    .is_some_and(|e| e.chain_epoch == chain_epoch && e.tail_learner == Some(ltid));
                if !still_same_epoch || !sealed_4b_epochs.read().contains(&(chain_id, chain_epoch))
                {
                    sealed_4b_epochs.write().remove(&(chain_id, chain_epoch));
                    return;
                }
                let req = DetachTailLearnerReq {
                    chain_id,
                    learner_target: ltid,
                    reason: "4b promotion watchdog timed out".into(),
                };
                if let Ok(resp) = call_meta_leader_shared::<_, DetachTailLearnerResp>(
                    &meta_client,
                    &state,
                    &meta_endpoints,
                    Some((ControlAuthRole::TargetNode, my_tid, auth_key)),
                    RpcOpCode::PlacementDetachTailLearner,
                    &req,
                )
                .await
                {
                    let mut st = state.write();
                    let was_readable = st.is_locally_readable();
                    st.update_chain_table(my_tid, resp.chain_table, was_readable);
                    let advanced = !st.chain_table.chains.get(&chain_id).is_some_and(|e| {
                        e.chain_epoch == chain_epoch && e.tail_learner == Some(ltid)
                    });
                    if advanced {
                        detached_4b.lock().retain(|&(cid, ep, tid)| {
                            st.chain_table
                                .chains
                                .get(&cid)
                                .is_some_and(|e| e.chain_epoch == ep && e.tail_learner == Some(tid))
                        });
                        sealed_4b_epochs.write().remove(&(chain_id, chain_epoch));
                        return;
                    }
                }
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            return;
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_millis(250)) => {}
                }
            }
        });
    }

    pub(crate) fn is_4b_learner_detached(
        &self,
        chain_id: ChainId,
        chain_epoch: ChainEpoch,
        learner_tid: TargetId,
    ) -> bool {
        self.detached_4b
            .lock()
            .contains(&(chain_id, chain_epoch, learner_tid))
    }

    pub(crate) fn has_detached_4b_learner_for_epoch(
        &self,
        chain_id: ChainId,
        chain_epoch: ChainEpoch,
    ) -> bool {
        self.detached_4b
            .lock()
            .iter()
            .any(|&(cid, ep, _)| cid == chain_id && ep == chain_epoch)
    }

    /// Marks `(chain_id, chain_epoch, learner_tid)` locally detached immediately and asynchronously
    /// notifies `PlacementGroup` with bounded retries so foreground writes never block on Meta RPC
    /// latency while guaranteeing `ChainTable` advances (`P1-2`, `B-P0-3`).
    pub(crate) fn spawn_detach_slow_4b_learner(
        &self,
        chain_id: ChainId,
        chain_epoch: ChainEpoch,
        learner_tid: TargetId,
        reason: &str,
    ) {
        if !self
            .detached_4b
            .lock()
            .insert((chain_id, chain_epoch, learner_tid))
        {
            return;
        }
        let auth_key = self.target_node_auth_key();
        let meta_client = Arc::clone(&self.meta_client);
        let state = Arc::clone(&self.state);
        let detached_4b = Arc::clone(&self.detached_4b);
        let my_tid = self.config.target_id;
        let meta_endpoints = self.config.meta_endpoints.clone();
        let req = DetachTailLearnerReq {
            chain_id,
            learner_target: learner_tid,
            reason: reason.to_owned(),
        };
        tokio::spawn(async move {
            for attempt in 0..3 {
                match call_meta_leader_shared::<_, DetachTailLearnerResp>(
                    &meta_client,
                    &state,
                    &meta_endpoints,
                    Some((ControlAuthRole::TargetNode, my_tid, auth_key)),
                    RpcOpCode::PlacementDetachTailLearner,
                    &req,
                )
                .await
                {
                    Ok(resp) => {
                        if resp.detached {
                            let mut st = state.write();
                            let was_readable = st.is_locally_readable();
                            st.update_chain_table(my_tid, resp.chain_table, was_readable);
                            detached_4b.lock().retain(|&(cid, ep, tid)| {
                                st.chain_table.chains.get(&cid).is_some_and(|e| {
                                    e.chain_epoch == ep && e.tail_learner == Some(tid)
                                })
                            });
                        }
                        break;
                    }
                    Err(_) if attempt < 2 => {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    Err(_) => break,
                }
            }
        });
    }

    pub(crate) fn get_last_4a_seq(&self, chain_id: ChainId) -> u64 {
        self.last_4a_seq.lock().get(&chain_id).copied().unwrap_or(0)
    }

    pub(crate) fn set_last_4a_seq(&self, chain_id: ChainId, seq: u64) {
        self.last_4a_seq.lock().insert(chain_id, seq);
    }

    pub(crate) fn chain_members_and_learner(
        &self,
        chain_id: ChainId,
        req_epoch: ChainEpoch,
    ) -> Result<(Vec<TargetId>, Option<TargetId>)> {
        let st = self.state.read();
        let entry = st
            .chain_table
            .chains
            .get(&chain_id)
            .ok_or(ZulufsError::StaleChainEpoch {
                expected: ChainEpoch(0),
                actual: req_epoch,
            })?;
        if entry.chain_epoch != req_epoch {
            return Err(ZulufsError::StaleChainEpoch {
                expected: entry.chain_epoch,
                actual: req_epoch,
            });
        }
        Ok((entry.members.clone(), entry.tail_learner))
    }

    pub(crate) fn chain_tail_and_epoch(&self, chain_id: ChainId) -> Result<(TargetId, ChainEpoch)> {
        let st = self.state.read();
        let entry = st.chain_table.chains.get(&chain_id).ok_or_else(|| {
            ZulufsError::EntryNotFound(format!("chain {chain_id:?} missing from ChainTable"))
        })?;
        let tail = entry.tail().ok_or_else(|| {
            ZulufsError::EntryNotFound(format!("chain {chain_id:?} has no active Tail"))
        })?;
        Ok((tail, entry.chain_epoch))
    }

    pub(crate) fn target_endpoint(&self, tid: TargetId) -> Result<EndpointAddr> {
        let st = self.state.read();
        let info = st.chain_table.targets.get(&tid).ok_or_else(|| {
            ZulufsError::EntryNotFound(format!("target {tid:?} missing from ChainTable"))
        })?;
        Ok(EndpointAddr::from(info.endpoint.as_str()))
    }

    pub(crate) async fn call_meta_leader_public<
        Req: serde::Serialize,
        Resp: serde::de::DeserializeOwned,
    >(
        &self,
        op: RpcOpCode,
        req: &Req,
    ) -> Result<Resp> {
        self.call_meta_leader(op, req).await
    }

    /// Reports `Perseus` local QD-normalized latency + `Panorama` peer witness observations.
    pub async fn report_health_and_witness(
        &self,
        req: ReportHealthAndWitnessReq,
    ) -> Result<ReportHealthAndWitnessResp> {
        let resp: ReportHealthAndWitnessResp = self
            .call_meta_leader(RpcOpCode::PlacementReportHealthAndWitness, &req)
            .await?;
        self.apply_fresh_chain_table(resp.chain_table.clone());
        Ok(resp)
    }

    /// Reports a hard media/WAL I/O error (`EIO`/`EROFS`/`ENODEV`) for `< 1 s` self-fencing.
    pub async fn report_fatal_io(&self, req: ReportFatalIoReq) -> Result<ReportFatalIoResp> {
        let resp: ReportFatalIoResp = self
            .call_meta_leader(RpcOpCode::PlacementReportFatalIo, &req)
            .await?;
        self.apply_fresh_chain_table(resp.chain_table.clone());
        Ok(resp)
    }

    /// Runs one full throttled `BackgroundScrubber` pass (snapshot bitmap verification + `4 KiB` /
    /// `TinyKV` CRC sweep + automatic silent bit-rot repair from healthy CRAQ peers).
    pub async fn run_scrubber_pass(&self, throttle_per_chunk: Duration) -> Result<ScrubReport> {
        const MAX_SCRUB_PEER_FETCH_ATTEMPTS: usize = 6;
        if self.has_meta_endpoints() {
            let _ = self.refresh_chain_table().await;
        }
        let scrubber = BackgroundScrubber::new(Arc::clone(&self.target), throttle_per_chunk);
        scrubber
            .run_full_scrub(|chain_id, chunk_id, expected_ver, len| async move {
                let mut last_err =
                    ZulufsError::EntryNotFound("no healthy CRAQ peer available for repair".into());
                let max_attempts = if self.has_meta_endpoints() {
                    MAX_SCRUB_PEER_FETCH_ATTEMPTS
                } else {
                    1
                };
                for attempt in 0..max_attempts {
                    if attempt > 0 {
                        tokio::time::sleep(Duration::from_millis(50 * attempt as u64)).await;
                        let _ = self.refresh_chain_table().await;
                    }
                    let (peers, epoch) = {
                        let st = self.state.read();
                        let Some(entry) = st.chain_table.chains.get(&chain_id) else {
                            last_err = ZulufsError::EntryNotFound(format!(
                                "chain {chain_id:?} missing for scrub repair"
                            ));
                            if !self.has_meta_endpoints() {
                                return Err(last_err);
                            }
                            continue;
                        };
                        let eps: Vec<EndpointAddr> = entry
                            .members
                            .iter()
                            .filter(|&&t| t != self.config.target_id)
                            .filter_map(|t| st.chain_table.targets.get(t))
                            .map(|info| EndpointAddr::from(info.endpoint.as_str()))
                            .collect();
                        (eps, entry.chain_epoch)
                    };
                    let mut saw_transient_topology = peers.is_empty() && self.has_meta_endpoints();
                    for ep in peers {
                        match fetch_chunk_raw_from_peer(
                            &self.peer_client,
                            self.target.pool(),
                            HopChannel::AdminBg,
                            &ep,
                            chain_id,
                            epoch,
                            chunk_id,
                            0,
                            len,
                            0,
                        )
                        .await
                        {
                            Ok((raw_meta, bytes)) if raw_meta.committed_version == expected_ver => {
                                return Ok(bytes.to_vec());
                            }
                            Ok((raw_meta, _)) => {
                                last_err = ZulufsError::InvalidArgument(format!(
                                    "scrub repair peer version {:?} != expected {:?}",
                                    raw_meta.committed_version, expected_ver
                                ));
                            }
                            Err(e) => {
                                if matches!(
                                    e,
                                    ZulufsError::StaleChainEpoch { .. }
                                        | ZulufsError::TargetLeaseExpired { .. }
                                ) {
                                    saw_transient_topology = true;
                                }
                                last_err = e;
                            }
                        }
                    }
                    if !saw_transient_topology || !self.has_meta_endpoints() {
                        break;
                    }
                }
                Err(last_err)
            })
            .await
    }

    /// Returns whether this `StorageTarget`'s local `1.5 s` `TargetLeaseAnchor` is currently readable.
    pub fn is_locally_readable(&self) -> bool {
        !self.autonomy.is_fenced_for_fatal_io() && self.state.read().is_locally_readable()
    }

    /// Directly installs a `ChainTable` and refreshes lease (useful in standalone unit tests).
    pub fn set_test_lease_and_table(&self, table: ChainTable) {
        let mut st = self.state.write();
        let was_readable = st.is_locally_readable();
        let now = st.now_mono_ms();
        if !self.autonomy.is_fenced_for_fatal_io() {
            st.update_lease_monotonic(TargetLeaseAnchor::with_defaults(
                self.config.target_id,
                self.config.boot_instance_id,
                now,
            ));
        } else {
            st.lease = None;
        }
        st.update_chain_table(self.config.target_id, table, was_readable);
    }

    /// Directly configures write-capability enforcement in standalone unit tests.
    pub fn set_write_cap_key_for_test(&self, verifying_key: Option<[u8; 32]>, require: bool) {
        *self.write_cap_key.write() = verifying_key;
        self.require_write_cap.store(require, Ordering::Release);
    }

    /// Directly configures the Meta Ed25519 verifying key and peer-auth enforcement in standalone tests.
    pub fn set_storage_peer_key_for_test(
        &self,
        meta_verifying_key: Option<[u8; 32]>,
        require: bool,
    ) {
        *self.meta_storage_verifying_key.write() = meta_verifying_key;
        self.require_peer_auth.store(require, Ordering::Release);
    }

    /// Directly configures peer target Ed25519 verifying keys in standalone tests.
    pub fn set_peer_verifying_keys_for_test(
        &self,
        keys: impl IntoIterator<Item = (TargetId, [u8; 32])>,
    ) {
        *self.peer_verifying_keys.write() = keys
            .into_iter()
            .filter(|(tid, _)| *tid != TargetId(0))
            .collect();
    }

    pub(crate) fn target_peer_signing_seed(&self) -> ZeroizingKey {
        let adm = ZeroizingKey::new(self.target_node_auth_key());
        ZeroizingKey::new(derive_target_peer_signing_seed(adm.as_bytes()))
    }

    pub(crate) fn storage_peer_signing_seed_if_enabled(&self) -> Option<ZeroizingKey> {
        if self.meta_storage_verifying_key.read().is_some()
            || self.require_peer_auth.load(Ordering::Acquire)
        {
            Some(self.target_peer_signing_seed())
        } else {
            None
        }
    }

    pub(crate) fn storage_peer_auth_snapshot(&self) -> (u32, Option<(TargetId, ZeroizingKey)>) {
        match self.storage_peer_signing_seed_if_enabled() {
            Some(seed) => (
                WIRE_FLAG_HAS_AUTH_ENVELOPE,
                Some((self.config.target_id, seed)),
            ),
            None => (0, None),
        }
    }

    pub(crate) fn seal_storage_peer_bytes_with_seed(
        sender_and_seed: Option<&(TargetId, ZeroizingKey)>,
        dest_target_id: TargetId,
        op_code: u16,
        header_ctx: zulufs_common::RpcAuthHeaderContext,
        inner: &[u8],
    ) -> Bytes {
        if let Some((sender_tid, seed)) = sender_and_seed {
            Bytes::from(seal_storage_peer_payload(
                StoragePeerSender::Target(*sender_tid),
                seed.as_bytes(),
                dest_target_id,
                op_code,
                header_ctx,
                current_wall_ms(),
                inner,
            ))
        } else {
            Bytes::copy_from_slice(inner)
        }
    }

    pub(crate) fn seal_storage_peer_frame(
        &self,
        dest_target_id: TargetId,
        mut hdr: WireFrameHeader,
        inner: Bytes,
    ) -> (WireFrameHeader, Bytes) {
        if let Some(seed) = self.storage_peer_signing_seed_if_enabled() {
            hdr.flags |= WIRE_FLAG_HAS_AUTH_ENVELOPE;
            let sealed = seal_storage_peer_payload(
                StoragePeerSender::Target(self.config.target_id),
                seed.as_bytes(),
                dest_target_id,
                hdr.op_code,
                hdr.auth_context(),
                current_wall_ms(),
                &inner,
            );
            (hdr, Bytes::from(sealed))
        } else {
            (hdr, inner)
        }
    }

    fn chain_table_has_unmapped_peer(&self) -> bool {
        let ct_targets: Vec<TargetId> = {
            let st = self.state.read();
            st.chain_table
                .targets
                .iter()
                .filter_map(|(&tid, info)| {
                    (tid != TargetId(0)
                        && tid != self.config.target_id
                        && info.state != zulufs_common::TargetState::EvictedRebuilding)
                        .then_some(tid)
                })
                .collect()
        };
        let pkeys = self.peer_verifying_keys.read();
        ct_targets.into_iter().any(|tid| !pkeys.contains_key(&tid))
    }

    fn non_evicted_target_auth_snapshot(
        ct: &ChainTable,
    ) -> Vec<(TargetId, HostId, RackId, String)> {
        ct.targets
            .iter()
            .filter(|&(&tid, info)| {
                tid != TargetId(0) && info.state != zulufs_common::TargetState::EvictedRebuilding
            })
            .map(|(&tid, info)| (tid, info.host_id, info.rack_id, info.endpoint.clone()))
            .collect()
    }

    fn record_peer_auth_nonce(
        &self,
        op_code: u16,
        role: ControlAuthRole,
        sender_id: u64,
        nonce: [u8; 16],
        ts_ms: u64,
        now_wall: u64,
    ) -> Result<()> {
        let is_admin_op = matches!(
            RpcOpCode::from_u16(op_code),
            Some(
                RpcOpCode::StorageDeleteChunk
                    | RpcOpCode::StorageTruncateChunk
                    | RpcOpCode::StorageTombstoneRedirected
                    | RpcOpCode::StorageRevokeWriteCap
                    | RpcOpCode::CraqForwardDelete
                    | RpcOpCode::CraqForwardTruncate
                    | RpcOpCode::CraqSplicePendingDirty
            )
        );
        let cache = if is_admin_op {
            &self.seen_peer_admin_nonces
        } else {
            &self.seen_peer_data_nonces
        };
        cache.lock().check_and_insert(
            op_code,
            role,
            sender_id,
            nonce,
            ts_ms,
            now_wall,
            Instant::now(),
        )
    }

    pub(crate) fn commit_peer_auth_nonce(
        &self,
        pending: Option<PendingPeerAuthNonce>,
    ) -> Result<()> {
        if let Some(p) = pending {
            self.record_peer_auth_nonce(
                p.op_code,
                p.role,
                p.sender_id,
                p.nonce,
                p.ts_ms,
                p.now_wall,
            )?;
        }
        Ok(())
    }

    #[allow(clippy::type_complexity)]
    fn try_open_storage_peer_once<'a>(
        &self,
        ctx: &RpcContext,
        payload: &'a [u8],
        now_wall: u64,
    ) -> (Result<(StoragePeerSender, u64, [u8; 16], &'a [u8])>, bool) {
        let mut refreshable = false;
        let res = open_storage_peer_payload(
            payload,
            ctx.header.op_code,
            ctx.header.auth_context(),
            self.config.target_id,
            now_wall,
            DEFAULT_AUTH_MAX_SKEW_MS,
            |sender| match sender {
                StoragePeerSender::Meta => {
                    self.meta_storage_verifying_key.read().ok_or_else(|| {
                        refreshable = true;
                        ZulufsError::PermissionDenied(
                            "meta storage verifying key not initialized".into(),
                        )
                    })
                }
                StoragePeerSender::Target(tid) if tid == self.config.target_id => {
                    Err(ZulufsError::PermissionDenied(
                        "storage peer RPC cannot authenticate as self".into(),
                    ))
                }
                StoragePeerSender::Target(tid) => self
                    .peer_verifying_keys
                    .read()
                    .get(&tid)
                    .copied()
                    .ok_or_else(|| {
                        refreshable = true;
                        ZulufsError::PermissionDenied(format!(
                            "unknown storage peer verifying key for {tid:?}"
                        ))
                    }),
            },
        );
        if matches!(
            res,
            Err(ZulufsError::PermissionDenied(ref msg))
                if msg.contains("signature verification failed")
        ) {
            refreshable = true;
        }
        (res, refreshable)
    }

    pub(crate) async fn peel_storage_peer_auth_unrecorded(
        &self,
        ctx: &RpcContext,
        payload: Bytes,
    ) -> Result<(
        Option<StoragePeerSender>,
        Option<PendingPeerAuthNonce>,
        Bytes,
    )> {
        if (ctx.header.flags & WIRE_FLAG_HAS_AUTH_ENVELOPE) != 0 {
            let now_wall = current_wall_ms();
            let (first_res, refreshable) = self.try_open_storage_peer_once(ctx, &payload, now_wall);
            let (sender, ts_ms, nonce, inner_len) = match first_res {
                Ok((s, ts, n, inner)) => (s, ts, n, inner.len()),
                Err(first_err) if refreshable && !self.config.meta_endpoints.is_empty() => {
                    let should_refresh = {
                        let mut last = self.last_peer_key_refresh.lock();
                        let now = Instant::now();
                        if last.is_none_or(|prev| {
                            now.duration_since(prev) >= Duration::from_millis(500)
                        }) {
                            *last = Some(now);
                            true
                        } else {
                            false
                        }
                    };
                    if should_refresh {
                        let _ = self.fetch_peer_auth_key_once().await;
                        let (retry_res, _) =
                            self.try_open_storage_peer_once(ctx, &payload, current_wall_ms());
                        let (s, ts, n, inner) = retry_res?;
                        (s, ts, n, inner.len())
                    } else {
                        return Err(first_err);
                    }
                }
                Err(err) => return Err(err),
            };
            let sender_id = match sender {
                StoragePeerSender::Meta => 0u64,
                StoragePeerSender::Target(tid) => u64::from(tid.0),
            };
            let pending = PendingPeerAuthNonce {
                op_code: ctx.header.op_code,
                role: ControlAuthRole::StoragePeer,
                sender_id,
                nonce,
                ts_ms,
                now_wall,
            };
            let offset = payload.len() - inner_len;
            Ok((Some(sender), Some(pending), payload.slice(offset..)))
        } else if self.require_peer_auth.load(Ordering::Acquire) {
            Err(ZulufsError::PermissionDenied(
                "storage peer RPC requires StoragePeer authentication".into(),
            ))
        } else {
            Ok((None, None, payload))
        }
    }

    pub(crate) async fn peel_meta_only_storage_auth(
        &self,
        ctx: &RpcContext,
        payload: Bytes,
    ) -> Result<Bytes> {
        let (sender, pending, inner) = self.peel_storage_peer_auth_unrecorded(ctx, payload).await?;
        if let Some(StoragePeerSender::Target(tid)) = sender {
            return Err(ZulufsError::PermissionDenied(format!(
                "RPC op 0x{:04x} requires Meta authorization (rejected storage target {tid:?})",
                ctx.header.op_code
            )));
        }
        self.commit_peer_auth_nonce(pending)?;
        Ok(inner)
    }

    async fn verify_storage_delete_auth(&self, ctx: &RpcContext, payload: Bytes) -> Result<Bytes> {
        if (ctx.header.flags & WIRE_FLAG_HAS_AUTH_ENVELOPE) != 0 {
            if payload.first().copied() == Some(ControlAuthRole::StoragePeer as u8) {
                return self.peel_meta_only_storage_auth(ctx, payload).await;
            }
            let admin_key = ZeroizingKey::new(*self.target_scrub_admin_key.read());
            let break_glass_key = self
                .target_scrub_break_glass_key
                .read()
                .map(ZeroizingKey::new);
            let now_wall = current_wall_ms();
            let (role, ts_ms, nonce, inner) = zulufs_common::open_authenticated_payload_with_meta(
                &payload,
                ctx.header.op_code,
                ctx.header.auth_context(),
                now_wall,
                DEFAULT_AUTH_MAX_SKEW_MS,
                |role, _| match role {
                    ControlAuthRole::OperatorAdmin => Ok(*admin_key.as_bytes()),
                    ControlAuthRole::BreakGlassAdmin => break_glass_key
                        .as_ref()
                        .map(|k| *k.as_bytes())
                        .ok_or_else(|| {
                            ZulufsError::PermissionDenied(
                                "break-glass credential not configured".into(),
                            )
                        }),
                    _ => Err(ZulufsError::PermissionDenied(format!(
                        "StorageDeleteChunk rejects {role:?} credentials"
                    ))),
                },
            )?;
            self.record_peer_auth_nonce(ctx.header.op_code, role, 0, nonce, ts_ms, now_wall)?;
            let offset = payload.len() - inner.len();
            Ok(payload.slice(offset..))
        } else if self.require_peer_auth.load(Ordering::Acquire) {
            Err(ZulufsError::PermissionDenied(
                "StorageDeleteChunk requires Meta StoragePeer or OperatorAdmin authorization"
                    .into(),
            ))
        } else {
            Ok(payload)
        }
    }

    async fn verify_tombstone_auth(
        &self,
        ctx: &RpcContext,
        payload: Bytes,
    ) -> Result<(Option<WriteCapToken>, Bytes)> {
        if (ctx.header.flags & WIRE_FLAG_HAS_AUTH_ENVELOPE) != 0 {
            let inner = self.peel_meta_only_storage_auth(ctx, payload).await?;
            Ok((None, inner))
        } else if (ctx.header.flags & WIRE_FLAG_HAS_WRITE_CAP) != 0 {
            self.peel_write_cap(ctx, payload)
        } else if self.require_peer_auth.load(Ordering::Acquire)
            || self.require_write_cap.load(Ordering::Acquire)
        {
            Err(ZulufsError::PermissionDenied(
                "StorageTombstoneRedirected requires Meta StoragePeer auth or signed write capability"
                    .into(),
            ))
        } else {
            Ok((None, payload))
        }
    }

    fn is_unsupported_placement_opcode_error(err: &ZulufsError) -> bool {
        match err {
            ZulufsError::UnsupportedOperation(_) => true,
            ZulufsError::InvalidArgument(msg) => {
                msg.contains("unknown op_code")
                    || msg.contains("unsupported MetaServer RPC op_code")
            }
            _ => false,
        }
    }

    /// Fetches and unmasks the Ed25519 write-capability verifying key via target-authenticated
    /// `PlacementGetWriteCapKey` (`0x0227`). Falls back to disabling enforcement only if a legacy
    /// MetaServer explicitly reports an unknown/unsupported op-code during rolling upgrade.
    pub(crate) async fn fetch_write_cap_key_once(&self) -> Result<()> {
        let mask_nonce = random_auth_nonce();
        let req = zulufs_common::GetWriteCapKeyReq {
            target_id: self.config.target_id,
            boot_instance_id: self.config.boot_instance_id,
            mask_nonce,
        };
        match self
            .call_meta_leader::<_, zulufs_common::GetWriteCapKeyResp>(
                RpcOpCode::PlacementGetWriteCapKey,
                &req,
            )
            .await
        {
            Ok(resp) => {
                let target_key = ZeroizingKey::new(self.target_node_auth_key());
                let key = mask_write_cap_key_for_target(
                    target_key.as_bytes(),
                    &mask_nonce,
                    &resp.masked_write_cap_key,
                );
                *self.write_cap_key.write() = Some(key);
                self.require_write_cap.store(true, Ordering::Release);
                Ok(())
            }
            Err(ref e) if Self::is_unsupported_placement_opcode_error(e) => {
                self.require_write_cap.store(false, Ordering::Release);
                tracing::warn!(
                    target_id = self.config.target_id.0,
                    error = %e,
                    "MetaServer does not support PlacementGetWriteCapKey; temporarily disabling storage WriteCapToken enforcement for rolling upgrade"
                );
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// Fetches and unmasks the Ed25519 Meta verifying key, per-target peer verifying keys, and
    /// current shard write-cap revocation epochs via target-authenticated `PlacementGetPeerAuthKey` (`0x0228`).
    pub(crate) async fn fetch_peer_auth_key_once(&self) -> Result<()> {
        let mask_nonce = random_auth_nonce();
        let req = GetPeerAuthKeyReq {
            target_id: self.config.target_id,
            boot_instance_id: self.config.boot_instance_id,
            mask_nonce,
        };
        match self
            .call_meta_leader::<_, GetPeerAuthKeyResp>(RpcOpCode::PlacementGetPeerAuthKey, &req)
            .await
        {
            Ok(resp) => {
                let target_key = ZeroizingKey::new(self.target_node_auth_key());
                let meta_vk = mask_storage_peer_key_for_target(
                    target_key.as_bytes(),
                    &mask_nonce,
                    &resp.masked_storage_peer_key,
                );
                drop(target_key);
                let _revoke_guard = self.write_cap_revoke_lock.lock().await;
                for (shard_id, epoch) in resp.shard_cap_epochs {
                    let prev = self
                        .min_shard_cap_epochs
                        .read()
                        .get(&shard_id)
                        .copied()
                        .unwrap_or(0);
                    if epoch > prev {
                        self.target
                            .meta_store()
                            .put_write_cap_shard_epoch(
                                &**self.target.kv(),
                                shard_id,
                                epoch,
                                self.target.config().sync_wal,
                            )
                            .await?;
                        self.min_shard_cap_epochs
                            .write()
                            .entry(shard_id)
                            .and_modify(|e| *e = (*e).max(epoch))
                            .or_insert(epoch);
                    }
                }
                let now_ms = current_wall_ms();
                for (ino, min_gen, ret_ms) in resp.inode_min_cap_gens {
                    if min_gen == 0 {
                        continue;
                    }
                    let retention_ms = ret_ms.max(now_ms.saturating_add(120_000));
                    let (eff_gen, eff_ret, needs_update) = {
                        let map = self.revoked_inode_caps.read();
                        match map.get(&ino) {
                            Some(&(cur_gen, cur_ret)) => {
                                let upd = min_gen > cur_gen || retention_ms > cur_ret;
                                (cur_gen.max(min_gen), cur_ret.max(retention_ms), upd)
                            }
                            None => (min_gen, retention_ms, true),
                        }
                    };
                    if needs_update {
                        self.target
                            .meta_store()
                            .put_write_cap_inode_revoke(
                                &**self.target.kv(),
                                ino,
                                eff_gen,
                                eff_ret,
                                self.target.config().sync_wal,
                            )
                            .await?;
                        let mut map = self.revoked_inode_caps.write();
                        if map.len() > 4096 {
                            map.retain(|_, &mut (_, r)| r >= now_ms);
                        }
                        map.entry(ino)
                            .and_modify(|(g, r)| {
                                *g = (*g).max(eff_gen);
                                *r = (*r).max(eff_ret);
                            })
                            .or_insert((eff_gen, eff_ret));
                    }
                }
                *self.meta_storage_verifying_key.write() = Some(meta_vk);
                *self.peer_verifying_keys.write() = resp
                    .peer_verifying_keys
                    .into_iter()
                    .filter(|(tid, _)| *tid != TargetId(0))
                    .collect();
                self.peer_auth_epochs_synced.store(true, Ordering::Release);
                self.require_peer_auth.store(true, Ordering::Release);
                Ok(())
            }
            Err(ref e) if Self::is_unsupported_placement_opcode_error(e) => {
                self.require_peer_auth.store(false, Ordering::Release);
                self.peer_auth_epochs_synced.store(false, Ordering::Release);
                tracing::warn!(
                    target_id = self.config.target_id.0,
                    error = %e,
                    "MetaServer does not support PlacementGetPeerAuthKey; temporarily disabling StoragePeer auth for rolling upgrade"
                );
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    async fn handle_storage_revoke_write_cap(
        &self,
        ctx: &RpcContext,
        payload: Bytes,
    ) -> Result<Bytes> {
        let payload = self.peel_meta_only_storage_auth(ctx, payload).await?;
        let req: StorageRevokeWriteCapReq = zulufs_common::decode_compact(&payload)?;
        let now_ms = current_wall_ms();
        let retention_ms = req.retention_until_ms.max(now_ms.saturating_add(120_000));
        let _revoke_guard = self.write_cap_revoke_lock.lock().await;
        if let Some((ino, min_gen)) = req.inode_min_cap_gen {
            let (eff_gen, eff_ret, needs_update) = {
                let map = self.revoked_inode_caps.read();
                match map.get(&ino) {
                    Some(&(cur_gen, cur_ret)) => {
                        let upd = min_gen > cur_gen || retention_ms > cur_ret;
                        (cur_gen.max(min_gen), cur_ret.max(retention_ms), upd)
                    }
                    None => (min_gen, retention_ms, true),
                }
            };
            if needs_update {
                self.target
                    .meta_store()
                    .put_write_cap_inode_revoke(
                        &**self.target.kv(),
                        ino,
                        eff_gen,
                        eff_ret,
                        self.target.config().sync_wal,
                    )
                    .await?;
                let mut map = self.revoked_inode_caps.write();
                if map.len() > 4096 {
                    map.retain(|_, &mut (_, ret_ms)| ret_ms >= now_ms);
                }
                map.entry(ino)
                    .and_modify(|(g, r)| {
                        *g = (*g).max(eff_gen);
                        *r = (*r).max(eff_ret);
                    })
                    .or_insert((eff_gen, eff_ret));
            }
        }
        if let Some(epoch) = req.min_shard_cap_epoch {
            let cur_epoch = self
                .min_shard_cap_epochs
                .read()
                .get(&req.shard_id)
                .copied()
                .unwrap_or(0);
            if epoch > cur_epoch {
                self.target
                    .meta_store()
                    .put_write_cap_shard_epoch(
                        &**self.target.kv(),
                        req.shard_id,
                        epoch,
                        self.target.config().sync_wal,
                    )
                    .await?;
                self.min_shard_cap_epochs
                    .write()
                    .entry(req.shard_id)
                    .and_modify(|e| *e = (*e).max(epoch))
                    .or_insert(epoch);
            }
        }
        // Drain all in-flight writes that passed `enforce_write_cap` before the updated
        // revocation floor became visible, guaranteeing zero late writes after revocation ACK.
        let _drain_guard = self.write_cap_revoke_gate.write().await;
        drop(_drain_guard);
        Ok(Bytes::from(zulufs_common::encode_compact(
            &StorageRevokeWriteCapResp { applied: true },
        )?))
    }

    fn write_cap_revocation_floors(&self, inode_id: InodeId, now_ms: u64) -> (u64, u64) {
        let (min_cap_gen, expired) = match self.revoked_inode_caps.read().get(&inode_id).copied() {
            Some((g, ret_ms)) if ret_ms >= now_ms => (g, false),
            Some(_) => (0, true),
            None => (0, false),
        };
        if expired {
            let mut map = self.revoked_inode_caps.write();
            if map
                .get(&inode_id)
                .is_some_and(|&(_, ret_ms)| ret_ms < now_ms)
            {
                map.remove(&inode_id);
            }
        }
        let min_shard_cap_epoch = self
            .min_shard_cap_epochs
            .read()
            .get(&inode_id.home_shard())
            .copied()
            .unwrap_or(0);
        (min_cap_gen, min_shard_cap_epoch)
    }

    /// Strips the fixed `80 B` [`WriteCapToken`] prefix when `WIRE_FLAG_HAS_WRITE_CAP` is set,
    /// or fails closed with `PermissionDenied` when enforcement is enabled and the flag is absent.
    pub(crate) fn peel_write_cap(
        &self,
        ctx: &RpcContext,
        payload: Bytes,
    ) -> Result<(Option<WriteCapToken>, Bytes)> {
        if (ctx.header.flags & WIRE_FLAG_HAS_WRITE_CAP) != 0 {
            if payload.len() < WRITE_CAP_TOKEN_LEN {
                return Err(ZulufsError::PermissionDenied(
                    "truncated write capability prefix".into(),
                ));
            }
            let cap = WriteCapToken::decode_fixed(&payload[..WRITE_CAP_TOKEN_LEN])?;
            Ok((Some(cap), payload.slice(WRITE_CAP_TOKEN_LEN..)))
        } else if self.require_write_cap.load(Ordering::Acquire) {
            Err(ZulufsError::PermissionDenied(
                "storage write RPC requires signed write capability token".into(),
            ))
        } else {
            Ok((None, payload))
        }
    }

    /// Verifies that `cap` cryptographically authorizes writing `[chunk_start..chunk_start + end_in_chunk)`
    /// for `(chain_id, chunk_id, truncate_seq)` with matching redirect-hydrate scope at the current wall-clock time.
    pub(crate) fn enforce_write_cap(
        &self,
        cap: Option<&WriteCapToken>,
        chain_id: ChainId,
        chunk_id: ChunkId,
        expect_redirect_hydrate: bool,
        truncate_seq: u32,
        end_in_chunk: u32,
    ) -> Result<()> {
        let chunk_start = u64::from(chunk_id.chunk_index)
            .checked_mul(CHUNK_SIZE_BYTES as u64)
            .ok_or_else(|| {
                ZulufsError::InvalidArgument("chunk_index * CHUNK_SIZE_BYTES overflow".into())
            })?;
        let write_end = chunk_start
            .checked_add(u64::from(end_in_chunk))
            .ok_or_else(|| ZulufsError::InvalidArgument("write_end overflow".into()))?;
        let key_opt = self.write_cap_key.read().map(ZeroizingKey::new);
        let required = self.require_write_cap.load(Ordering::Acquire);
        let now_ms = current_wall_ms();
        let (min_cap_gen, min_shard_cap_epoch) =
            self.write_cap_revocation_floors(chunk_id.inode_id, now_ms);
        match (cap, key_opt.as_ref(), required) {
            (Some(c), Some(key), _) => {
                if c.chain_id == ChainId(0) {
                    return Err(ZulufsError::PermissionDenied(
                        "write capability missing authorized chain".into(),
                    ));
                }
                c.verify(
                    key.as_bytes(),
                    chunk_id,
                    chain_id,
                    expect_redirect_hydrate,
                    Some(truncate_seq),
                    min_cap_gen,
                    min_shard_cap_epoch,
                    write_end,
                    now_ms,
                )
            }
            (Some(_), None, true) => Err(ZulufsError::PermissionDenied(
                "storage write capability key not initialized".into(),
            )),
            (Some(_), None, false) => Ok(()),
            (None, _, true) => Err(ZulufsError::PermissionDenied(
                "storage write RPC requires signed write capability token".into(),
            )),
            (None, _, false) => Ok(()),
        }
    }

    fn enforce_write_cap_for_tombstone(
        &self,
        cap: Option<&WriteCapToken>,
        chain_id: ChainId,
        chunk_id: ChunkId,
        local_truncate_seq: Option<u32>,
    ) -> Result<()> {
        let chunk_start = u64::from(chunk_id.chunk_index)
            .checked_mul(CHUNK_SIZE_BYTES as u64)
            .ok_or_else(|| {
                ZulufsError::InvalidArgument("chunk_index * CHUNK_SIZE_BYTES overflow".into())
            })?;
        let min_end = chunk_start
            .checked_add(1)
            .ok_or_else(|| ZulufsError::InvalidArgument("tombstone write_end overflow".into()))?;
        let key_opt = self.write_cap_key.read().map(ZeroizingKey::new);
        let required = self.require_write_cap.load(Ordering::Acquire);
        let now_ms = current_wall_ms();
        let (min_cap_gen, min_shard_cap_epoch) =
            self.write_cap_revocation_floors(chunk_id.inode_id, now_ms);
        match (cap, key_opt.as_ref(), required) {
            (Some(c), Some(key), _) => {
                if c.chain_id == ChainId(0) {
                    return Err(ZulufsError::PermissionDenied(
                        "write capability missing authorized chain".into(),
                    ));
                }
                c.verify(
                    key.as_bytes(),
                    chunk_id,
                    chain_id,
                    false,
                    None,
                    min_cap_gen,
                    min_shard_cap_epoch,
                    min_end,
                    now_ms,
                )?;
                if let Some(local_tseq) = local_truncate_seq
                    && c.truncate_seq < local_tseq
                {
                    return Err(ZulufsError::PermissionDenied(
                        "stale write capability truncate_seq for tombstone freeze".into(),
                    ));
                }
                Ok(())
            }
            (Some(_), None, true) => Err(ZulufsError::PermissionDenied(
                "storage write capability key not initialized".into(),
            )),
            (Some(_), None, false) => Ok(()),
            (None, _, true) => Err(ZulufsError::PermissionDenied(
                "StorageTombstoneRedirected requires StoragePeer auth or signed write capability"
                    .into(),
            )),
            (None, _, false) => Ok(()),
        }
    }

    /// Registers this target with `PlacementGroup` and completes an initial quorum-verified heartbeat.
    pub async fn register_and_heartbeat_once(&self) -> Result<()> {
        let free = self.compute_free_bytes();
        let total = self
            .target
            .config()
            .user_allocatable_capacity_bytes()
            .max(free);
        let reg_req = RegisterTargetReq {
            target_id: self.config.target_id,
            host_id: self.config.host_id,
            rack_id: self.rack_id(),
            endpoint: self.endpoint().as_str().to_owned(),
            boot_instance_id: self.config.boot_instance_id,
            total_bytes: total,
            free_bytes: free,
        };
        let resp: RegisterTargetResp = self
            .call_meta_leader(RpcOpCode::PlacementRegisterTarget, &reg_req)
            .await?;
        // P2-2: Update ChainTable only; `send_heartbeat_once()` installs the authoritative
        // `coordinator_grace_ms`-derived `TargetLeaseAnchor`!
        self.apply_fresh_chain_table(resp.chain_table);
        self.send_heartbeat_once().await?;
        self.fetch_write_cap_key_once().await?;
        self.fetch_peer_auth_key_once().await
    }

    /// Sends one node-local `CLOCK_MONOTONIC`-anchored `TargetHeartbeat` to `PlacementGroup` Leader.
    pub async fn send_heartbeat_once(&self) -> Result<()> {
        let _hb_guard = self.heartbeat_lock.lock().await;
        if self.autonomy.is_fenced_for_fatal_io() {
            self.state.write().lease = None;
            return Ok(());
        }
        let free = self.compute_free_bytes();
        let total = self
            .target
            .config()
            .user_allocatable_capacity_bytes()
            .max(free);
        let seq = self.heartbeat_seq.fetch_add(1, Ordering::Relaxed);
        // P1-1: Probe worker liveness BEFORE capturing `t_send` so a slow/stalled worker probe
        // never inflates the local lease anchor beyond the coordinator's grace window!
        let worker_progress_tickets = self.target.probe_workers_liveness().await;
        let t_send = self.state.read().now_mono_ms();
        let req = TargetHeartbeatReq {
            target_id: self.config.target_id,
            boot_instance_id: self.config.boot_instance_id,
            heartbeat_seq: seq,
            free_bytes: free,
            total_bytes: total,
            worker_progress_tickets,
        };
        let resp: TargetHeartbeatResp = self
            .call_meta_leader(RpcOpCode::PlacementTargetHeartbeat, &req)
            .await?;
        let mut targets_changed = false;
        if resp.heartbeat_seq == seq {
            let advanced = {
                let mut st = self.state.write();
                let prev_ep = st.chain_table.table_epoch;
                let prev_targets = Self::non_evicted_target_auth_snapshot(&st.chain_table);
                let was_readable = st.is_locally_readable();
                if self.autonomy.is_fenced_for_fatal_io() {
                    st.lease = None;
                } else if resp.lease_renewed {
                    let anchor = if resp.coordinator_grace_ms >= 2 {
                        let local_ms = (resp.coordinator_grace_ms.saturating_mul(3) / 5)
                            .clamp(1, resp.coordinator_grace_ms - 1);
                        TargetLeaseAnchor::new(
                            self.config.target_id,
                            self.config.boot_instance_id,
                            t_send,
                            local_ms,
                            resp.coordinator_grace_ms,
                        )
                        .unwrap_or_else(|_| {
                            TargetLeaseAnchor::with_defaults(
                                self.config.target_id,
                                self.config.boot_instance_id,
                                t_send,
                            )
                        })
                    } else {
                        TargetLeaseAnchor::with_defaults(
                            self.config.target_id,
                            self.config.boot_instance_id,
                            t_send,
                        )
                    };
                    st.update_lease_monotonic(anchor);
                } else {
                    st.lease = None;
                }
                st.update_chain_table(self.config.target_id, resp.chain_table, was_readable);
                let next_targets = Self::non_evicted_target_auth_snapshot(&st.chain_table);
                targets_changed = next_targets != prev_targets;
                self.prune_stale_4b_state(&st.chain_table);
                st.chain_table.table_epoch > prev_ep
            };
            if advanced {
                self.autonomy.notify_topology_changed();
            }
        }
        if !self.config.meta_endpoints.is_empty() {
            if self.write_cap_key.read().is_none()
                && (self.require_write_cap.load(Ordering::Acquire) || seq.is_multiple_of(30))
            {
                let _ = self.fetch_write_cap_key_once().await;
            }
            let need_peer_refresh = self.meta_storage_verifying_key.read().is_none()
                || !self.peer_auth_epochs_synced.load(Ordering::Acquire)
                || targets_changed
                || self.chain_table_has_unmapped_peer();
            if need_peer_refresh
                && (self.require_peer_auth.load(Ordering::Acquire) || seq.is_multiple_of(30))
            {
                let _ = self.fetch_peer_auth_key_once().await;
            }
        }
        Ok(())
    }

    /// Singleflight-coalesced authenticated `ChainTable` pull from `PlacementGroup` via
    /// `PlacementPollHealingTasks` so both the outbound request and inbound `ChainTable` response
    /// are cryptographically verified against this target's scoped key and single-use request nonce.
    pub async fn refresh_chain_table(&self) -> Result<()> {
        if self.config.meta_endpoints.is_empty() {
            return Ok(());
        }
        let epoch_before = self.state.read().chain_table.table_epoch;
        let _guard = self.refresh_lock.lock().await;
        if epoch_before > 0 && self.state.read().chain_table.table_epoch > epoch_before {
            return Ok(());
        }
        let req = zulufs_common::PollHealingTasksReq {
            target_id: self.config.target_id,
            boot_instance_id: self.config.boot_instance_id,
            progress_reports: Vec::new(),
            purged_chains: Vec::new(),
            delta_reports: Vec::new(),
            capacity_failed_chains: Vec::new(),
        };
        let resp: zulufs_common::PollHealingTasksResp = tokio::time::timeout(
            Duration::from_secs(2),
            self.call_meta_leader(RpcOpCode::PlacementPollHealingTasks, &req),
        )
        .await
        .map_err(|_| {
            ZulufsError::TransportClosed(
                "PlacementPollHealingTasks chain-table refresh timed out".into(),
            )
        })??;
        let prev_targets = Self::non_evicted_target_auth_snapshot(&self.state.read().chain_table);
        self.apply_fresh_chain_table(resp.chain_table);
        let next_targets = Self::non_evicted_target_auth_snapshot(&self.state.read().chain_table);
        if self.require_peer_auth.load(Ordering::Acquire)
            && (next_targets != prev_targets || self.chain_table_has_unmapped_peer())
        {
            let _ = self.fetch_peer_auth_key_once().await;
        }
        Ok(())
    }

    fn compute_free_bytes(&self) -> u64 {
        self.target.lock_free_available_bytes()
    }

    async fn call_meta_leader<Req: serde::Serialize, Resp: serde::de::DeserializeOwned>(
        &self,
        op: RpcOpCode,
        req: &Req,
    ) -> Result<Resp> {
        let auth = if matches!(
            op,
            RpcOpCode::PlacementGetChainTable
                | RpcOpCode::PlacementGetAllocView
                | RpcOpCode::PlacementGetShardMap
        ) {
            None
        } else {
            Some((
                ControlAuthRole::TargetNode,
                self.config.target_id,
                self.target_node_auth_key(),
            ))
        };
        call_meta_leader_shared(
            &self.meta_client,
            &self.state,
            &self.config.meta_endpoints,
            auth,
            op,
            req,
        )
        .await
    }

    pub fn shutdown(&self) {
        self.state.write().lease = None;
        let _ = self.shutdown_tx.send(true);
        if let Some(handle) = self.dram_spill_handle.lock().take() {
            handle.signal_stop();
        }
        self.tcp.shutdown();
    }

    /// Validates that this target holds a live `TargetLeaseAnchor`, is the active writable Head of
    /// `chain_id` at exact `req_epoch`, and that the chain is NOT `read_only_degraded` (`ADR-0012`).
    pub(crate) fn validate_head_write(
        &self,
        chain_id: ChainId,
        req_epoch: ChainEpoch,
    ) -> Result<()> {
        let st = self.state.read();
        if self.autonomy.is_fenced_for_fatal_io() || !st.is_locally_readable() {
            return Err(ZulufsError::TargetLeaseExpired {
                target_id: self.config.target_id,
            });
        }
        let Some(entry) = st.chain_table.chains.get(&chain_id) else {
            return Err(ZulufsError::StaleChainEpoch {
                expected: ChainEpoch(0),
                actual: req_epoch,
            });
        };
        if entry.head() != Some(self.config.target_id)
            || req_epoch != entry.chain_epoch
            || st
                .retired_chain_epochs
                .get(&chain_id)
                .is_some_and(|&fenced_ep| req_epoch <= fenced_ep)
        {
            return Err(ZulufsError::StaleChainEpoch {
                expected: entry.chain_epoch,
                actual: req_epoch,
            });
        }
        if entry.read_only_degraded {
            return Err(ZulufsError::NoSpaceSoftWatermark {
                slice_id: zulufs_common::SliceId(0),
                available_bytes: 0,
                required_bytes: 1,
            });
        }
        Ok(())
    }

    /// Validates replica-admin operations (`StorageTombstoneRedirected`, `StorageDeleteChunk`,
    /// `StorageTruncateChunk`, `CraqForward*`): requires a live local lease and active membership at exact `req_epoch`.
    pub(crate) fn validate_replica_admin(
        &self,
        chain_id: ChainId,
        req_epoch: ChainEpoch,
    ) -> Result<()> {
        let st = self.state.read();
        if self.autonomy.is_fenced_for_fatal_io() || !st.is_locally_readable() {
            return Err(ZulufsError::TargetLeaseExpired {
                target_id: self.config.target_id,
            });
        }
        let Some(entry) = st.chain_table.chains.get(&chain_id) else {
            return Err(ZulufsError::StaleChainEpoch {
                expected: ChainEpoch(0),
                actual: req_epoch,
            });
        };
        if !entry.members.contains(&self.config.target_id)
            || req_epoch != entry.chain_epoch
            || st
                .retired_chain_epochs
                .get(&chain_id)
                .is_some_and(|&fenced_ep| req_epoch <= fenced_ep)
        {
            return Err(ZulufsError::StaleChainEpoch {
                expected: entry.chain_epoch,
                actual: req_epoch,
            });
        }
        Ok(())
    }

    /// Validates that this target is an active member OR attached `4b` `tail_learner` at `req_epoch`.
    pub(crate) fn validate_member_or_learner(
        &self,
        chain_id: ChainId,
        req_epoch: ChainEpoch,
    ) -> Result<()> {
        let st = self.state.read();
        if self.autonomy.is_fenced_for_fatal_io() || !st.is_locally_readable() {
            return Err(ZulufsError::TargetLeaseExpired {
                target_id: self.config.target_id,
            });
        }
        let Some(entry) = st.chain_table.chains.get(&chain_id) else {
            return Err(ZulufsError::StaleChainEpoch {
                expected: ChainEpoch(0),
                actual: req_epoch,
            });
        };
        let is_mem = entry.members.contains(&self.config.target_id)
            || entry.tail_learner == Some(self.config.target_id);
        if !is_mem
            || req_epoch != entry.chain_epoch
            || st
                .retired_chain_epochs
                .get(&chain_id)
                .is_some_and(|&fenced_ep| req_epoch <= fenced_ep)
        {
            return Err(ZulufsError::StaleChainEpoch {
                expected: entry.chain_epoch,
                actual: req_epoch,
            });
        }
        Ok(())
    }

    /// Validates `Read-Any` access: live local `TargetLeaseAnchor` + active member + continuous
    /// `serving_since <= req_epoch <= entry.chain_epoch` + not retired via `StorageFenceChainRead` (`ADR-0012`).
    pub(crate) fn validate_read_any(&self, chain_id: ChainId, req_epoch: ChainEpoch) -> Result<()> {
        let st = self.state.read();
        if self.autonomy.is_fenced_for_fatal_io() || !st.is_locally_readable() {
            return Err(ZulufsError::TargetLeaseExpired {
                target_id: self.config.target_id,
            });
        }
        let Some(entry) = st.chain_table.chains.get(&chain_id) else {
            return Err(ZulufsError::StaleChainEpoch {
                expected: ChainEpoch(0),
                actual: req_epoch,
            });
        };
        if let Some(&fenced_ep) = st.retired_chain_epochs.get(&chain_id)
            && req_epoch <= fenced_ep
        {
            return Err(ZulufsError::StaleChainEpoch {
                expected: ChainEpoch(fenced_ep.0.max(entry.chain_epoch.0).saturating_add(1)),
                actual: req_epoch,
            });
        }
        if !entry.members.contains(&self.config.target_id) {
            return Err(ZulufsError::StaleChainEpoch {
                expected: entry.chain_epoch,
                actual: req_epoch,
            });
        }
        let min_ep = st
            .serving_since
            .get(&chain_id)
            .copied()
            .unwrap_or(entry.chain_epoch);
        if req_epoch < min_ep || req_epoch > entry.chain_epoch {
            return Err(ZulufsError::StaleChainEpoch {
                expected: entry.chain_epoch,
                actual: req_epoch,
            });
        }
        Ok(())
    }

    /// Configures an optional pre-shared cluster authentication token enforced on inbound
    /// `Peer-Cluster PD` handshakes and attached to outbound peer handshakes (`ADR-0015`).
    pub fn set_rdma_cluster_token(&self, token: Option<String>) {
        *self.rdma_cluster_token.write() = token.clone();
        self.peer_client.set_rdma_cluster_token(token);
    }

    /// Updates the target-bound admission key used by this storage server.
    pub fn set_target_admission_key(&self, key: [u8; 32]) {
        *self.target_admission_key.write() = key;
    }

    /// Updates the target-scoped scrub keys derived from operator-admin / optional break-glass
    /// secrets, immediately zeroing the caller-provided shared secrets from local stack memory.
    pub fn set_admin_auth_secret(&self, mut secret: [u8; 32], mut break_glass: Option<[u8; 32]>) {
        let ep = self.endpoint().as_str();
        let rack = self.rack_id();
        let derived_admin = derive_target_scrub_key(
            &secret,
            self.config.target_id,
            self.config.host_id,
            rack,
            ep,
        );
        secret.fill(0);
        let derived_bg = break_glass.as_mut().map(|bg| {
            let k =
                derive_target_scrub_key(bg, self.config.target_id, self.config.host_id, rack, ep);
            bg.fill(0);
            k
        });
        *self.target_scrub_admin_key.write() = derived_admin;
        *self.target_scrub_break_glass_key.write() = derived_bg;
    }

    async fn handle_rpc_inner(&self, ctx: RpcContext, payload: Bytes) -> Result<Bytes> {
        if ctx.via_tcp_fallback {
            ctx.rma.fence_peer_rdma_ordered(
                ctx.peer_instance_id,
                ctx.control_stream_id,
                ctx.frame_seq,
            );
        }
        let op = RpcOpCode::from_u16(ctx.header.op_code).ok_or_else(|| {
            ZulufsError::InvalidArgument(format!("unknown storage op_code {}", ctx.header.op_code))
        })?;
        let fg_kind = match op {
            RpcOpCode::StorageWriteChunk
            | RpcOpCode::StorageStreamSubblock
            | RpcOpCode::StorageDeleteChunk
            | RpcOpCode::StorageTruncateChunk
            | RpcOpCode::StorageTombstoneRedirected
            | RpcOpCode::CraqForwardWrite
            | RpcOpCode::CraqCommitClean
            | RpcOpCode::CraqForwardTruncate
            | RpcOpCode::CraqForwardDelete
            | RpcOpCode::CraqHydrateRedirect
            | RpcOpCode::ChunkKvPut
            | RpcOpCode::ChunkKvDelete => Some(true),
            RpcOpCode::StorageReadChunk
            | RpcOpCode::CraqQueryCommittedVersion
            | RpcOpCode::ChunkKvGet
            | RpcOpCode::ChunkKvBatchGet => Some(false),
            _ => None,
        };
        let _fg_scope = fg_kind.map(|is_write| {
            ForegroundIoScope::enter(&self.autonomy, &**self.target.kv(), is_write)
        });
        // Fatal media self-fencing and `Perseus` local I/O latency samples are recorded strictly
        // inside local `StorageTarget` / `ChunkMetaStore` operations (`LocalStorageHook`), never at
        // the aggregate RPC boundary where remote downstream/peer errors or network delays appear.
        self.dispatch_storage_rpc(op, ctx, payload).await
    }

    async fn dispatch_storage_rpc(
        &self,
        op: RpcOpCode,
        ctx: RpcContext,
        payload: Bytes,
    ) -> Result<Bytes> {
        match op {
            RpcOpCode::StoragePing => Ok(payload),
            RpcOpCode::StorageReadChunk => {
                // Never cache StorageReadChunk in RpcDedupCache!
                let req: StorageReadChunkReq = zulufs_common::decode_compact(&payload)?;
                self.exec_read_chunk(&ctx, req).await
            }
            RpcOpCode::StorageWriteChunk => {
                let guard = match self
                    .dedup
                    .begin(ctx.peer_instance_id, ctx.header.request_id)
                    .await
                {
                    DedupDecision::Replay(cached) => return Ok(cached),
                    DedupDecision::Execute(g) => g,
                };
                let bytes = self.exec_write_chunk(&ctx, payload).await?;
                guard.finish_ok(bytes.clone());
                Ok(bytes)
            }
            RpcOpCode::StorageDeleteChunk => {
                let payload = self.verify_storage_delete_auth(&ctx, payload).await?;
                let req: StorageDeleteChunkReq = zulufs_common::decode_compact(&payload)?;
                self.validate_replica_admin(req.chain_id, req.chain_epoch)?;
                let is_head = self
                    .state
                    .read()
                    .chain_table
                    .chains
                    .get(&req.chain_id)
                    .is_some_and(|c| c.head() == Some(self.config.target_id));
                if !is_head {
                    return Err(ZulufsError::StaleChainEpoch {
                        expected: req.chain_epoch,
                        actual: req.chain_epoch,
                    });
                }
                let resp = self.replicate_delete_as_head(&req).await?;
                Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
            }
            RpcOpCode::StorageTruncateChunk => {
                let payload = self.peel_meta_only_storage_auth(&ctx, payload).await?;
                let req: StorageTruncateChunkReq = zulufs_common::decode_compact(&payload)?;
                self.validate_head_write(req.chain_id, req.chain_epoch)?;
                let resp = self.replicate_truncate_as_head(&req).await?;
                Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
            }
            RpcOpCode::StorageTombstoneRedirected => {
                let used_write_cap = (ctx.header.flags & WIRE_FLAG_HAS_AUTH_ENVELOPE) == 0;
                let (cap, payload) = self.verify_tombstone_auth(&ctx, payload).await?;
                let req: StorageTombstoneRedirectedReq = zulufs_common::decode_compact(&payload)?;
                if used_write_cap {
                    if !req.freeze_only
                        && (self.require_peer_auth.load(Ordering::Acquire)
                            || self.require_write_cap.load(Ordering::Acquire))
                    {
                        return Err(ZulufsError::PermissionDenied(
                            "destructive StorageTombstoneRedirected requires StoragePeer authorization"
                                .into(),
                        ));
                    }
                    if req.freeze_only
                        && self.require_write_cap.load(Ordering::Acquire)
                        && req.new_chain_id != req.chain_id
                    {
                        return Err(ZulufsError::PermissionDenied(
                            "freeze_only StorageTombstoneRedirected requires new_chain_id == chain_id"
                                .into(),
                        ));
                    }
                    self.enforce_write_cap_for_tombstone(
                        cap.as_ref(),
                        req.chain_id,
                        req.chunk_id,
                        None,
                    )?;
                }
                self.validate_replica_admin(req.chain_id, req.chain_epoch)?;
                let _guard = self
                    .head_coord()
                    .lock_subblocks(req.chain_id, req.chunk_id, u32::MAX)
                    .await;
                self.validate_replica_admin(req.chain_id, req.chain_epoch)?;
                if used_write_cap && cap.is_some() {
                    let local_meta = self
                        .target
                        .meta_store()
                        .get_chunk_meta(&**self.target.kv(), req.chain_id, req.chunk_id)
                        .await?;
                    self.enforce_write_cap_for_tombstone(
                        cap.as_ref(),
                        req.chain_id,
                        req.chunk_id,
                        local_meta.as_ref().map(|m| m.truncate_seq),
                    )?;
                }
                // R5 P0-2 / R7 P0-1: On `Tail`, unconditionally fence `freeze_only == false`
                // tombstones behind `tail_4b_gate` + `validate_tail_not_4b_sealed` (even if
                // `tail_learner` was `None` at RPC entry!) so `E_old -> E_4b -> E_promoted`
                // transitions can never lose a `ChainMutationKind::Tombstone`!
                let (members, _tail_learner) =
                    self.chain_members_and_learner(req.chain_id, req.chain_epoch)?;
                let is_tail_tombstone =
                    !req.freeze_only && members.last() == Some(&self.config.target_id);
                let _tail_4b_rg = if is_tail_tombstone {
                    Some(self.tail_4b_gate(req.chain_id).read_owned().await)
                } else {
                    None
                };
                if is_tail_tombstone {
                    self.validate_tail_not_4b_sealed(req.chain_id, req.chain_epoch, false)?;
                }
                self.target
                    .tombstone_redirected_chunk_scoped(
                        req.chain_id,
                        req.chunk_id,
                        req.new_chain_id,
                        req.freeze_only,
                    )
                    .await?;
                if !req.freeze_only {
                    self.tail_queue().reset_chunk(req.chain_id, req.chunk_id);
                }
                Ok(Bytes::new())
            }
            RpcOpCode::StorageStreamSubblock => {
                let guard = match self
                    .dedup
                    .begin(ctx.peer_instance_id, ctx.header.request_id)
                    .await
                {
                    DedupDecision::Replay(cached) => return Ok(cached),
                    DedupDecision::Execute(g) => g,
                };
                let bytes = self.exec_stream_subblock(&ctx, payload).await?;
                guard.finish_ok(bytes.clone());
                Ok(bytes)
            }
            RpcOpCode::CraqForwardWrite => self.handle_craq_forward_write(&ctx, payload).await,
            RpcOpCode::CraqCommitClean => self.handle_craq_commit_clean(&ctx, payload).await,
            RpcOpCode::CraqQueryCommittedVersion => {
                self.handle_craq_query_committed_version(payload).await
            }
            RpcOpCode::CraqSplicePendingDirty => {
                self.handle_craq_splice_pending_dirty(&ctx, payload).await
            }
            RpcOpCode::CraqFetchMutationLog => self.handle_craq_fetch_mutation_log(payload).await,
            RpcOpCode::CraqFetchChunkDigest => self.handle_craq_fetch_chunk_digest(payload).await,
            RpcOpCode::CraqFetchChunkRaw => self.handle_craq_fetch_chunk_raw(&ctx, payload).await,
            RpcOpCode::CraqHydrateRedirect => {
                let guard = match self
                    .dedup
                    .begin(ctx.peer_instance_id, ctx.header.request_id)
                    .await
                {
                    DedupDecision::Replay(cached) => return Ok(cached),
                    DedupDecision::Execute(g) => g,
                };
                let bytes = self.handle_craq_hydrate_redirect(&ctx, payload).await?;
                guard.finish_ok(bytes.clone());
                Ok(bytes)
            }
            RpcOpCode::CraqForwardTruncate => {
                self.handle_craq_forward_truncate(&ctx, payload).await
            }
            RpcOpCode::CraqForwardDelete => self.handle_craq_forward_delete(&ctx, payload).await,
            RpcOpCode::StorageRevokeWriteCap => {
                self.handle_storage_revoke_write_cap(&ctx, payload).await
            }
            RpcOpCode::ChunkKvPut => {
                if ctx.header.request_id != 0 {
                    let guard = match self
                        .chunk_kv_dedup
                        .begin(ctx.peer_instance_id, ctx.header.request_id)
                        .await
                    {
                        DedupDecision::Replay(cached) => return Ok(cached),
                        DedupDecision::Execute(g) => g,
                    };
                    let bytes = self.handle_chunk_kv_put(&ctx, payload).await?;
                    guard.finish_ok(bytes.clone());
                    Ok(bytes)
                } else {
                    self.handle_chunk_kv_put(&ctx, payload).await
                }
            }
            RpcOpCode::ChunkKvGet => self.handle_chunk_kv_get(&ctx, payload).await,
            RpcOpCode::ChunkKvDelete => self.handle_chunk_kv_delete(payload).await,
            RpcOpCode::ChunkKvBatchGet => self.handle_chunk_kv_batch_get(&ctx, payload).await,
            RpcOpCode::StorageListChunks => self.handle_storage_list_chunks().await,
            RpcOpCode::StorageTriggerScrub => {
                let Some(bound_ep) = self.endpoint.get() else {
                    return Err(ZulufsError::PermissionDenied(
                        "StorageTriggerScrub target endpoint not initialized".into(),
                    ));
                };
                let VerifiedScrubAuth {
                    scrub_key,
                    envelope_ts_ms,
                    req_nonce,
                    inner,
                } = self.verify_operator_storage_rpc(&ctx, &payload)?;
                let req: StorageTriggerScrubReq = zulufs_common::decode_compact(inner)?;
                if req.target_id != self.config.target_id
                    || req.boot_instance_id != self.config.boot_instance_id
                    || req.endpoint != bound_ep.as_str()
                    || req.nonce == [0u8; 16]
                {
                    return Err(ZulufsError::PermissionDenied(
                        "StorageTriggerScrub destination binding or nonce validation failed".into(),
                    ));
                }
                {
                    let mut seen = self.seen_scrub_nonces.lock();
                    let now_wall = current_wall_ms();
                    let now_mono = Instant::now();
                    seen.retain(|_, (ts, mono_exp)| {
                        !(now_wall > ts.saturating_add(DEFAULT_AUTH_MAX_SKEW_MS)
                            && now_mono >= *mono_exp)
                    });
                    if seen.contains_key(&req.nonce) || seen.contains_key(&req_nonce) {
                        return Err(ZulufsError::PermissionDenied(
                            "replayed StorageTriggerScrub nonce".into(),
                        ));
                    }
                    let needed = if req.nonce == req_nonce { 1 } else { 2 };
                    if seen.len().saturating_add(needed) > MAX_SEEN_SCRUB_NONCES {
                        return Err(ZulufsError::PermissionDenied(
                            "StorageTriggerScrub replay cache full".into(),
                        ));
                    }
                    let mono_exp = now_mono
                        + Duration::from_millis(DEFAULT_AUTH_MAX_SKEW_MS.saturating_mul(2));
                    seen.insert(req.nonce, (envelope_ts_ms, mono_exp));
                    seen.insert(req_nonce, (envelope_ts_ms, mono_exp));
                }
                let Ok(_scrub_guard) = self.scrub_lock.try_lock() else {
                    return Err(ZulufsError::InvalidArgument(
                        "a scrub pass is already in progress on this target".into(),
                    ));
                };
                let report = self
                    .run_scrubber_pass(Duration::from_millis(req.throttle_per_chunk_ms))
                    .await?;
                let resp = StorageTriggerScrubResp {
                    target_id: self.config.target_id,
                    bitmap_consistent: report.bitmap_report.is_consistent(),
                    bitmap_chunks_checked: report.bitmap_report.chunks_checked as u64,
                    bitmap_segments_checked: report.bitmap_report.segments_checked as u64,
                    bitmap_mismatches: report.bitmap_report.mismatches,
                    chunks_scrubbed: report.chunks_scrubbed as u64,
                    corrupt_chunks_detected: report.corrupt_chunks_detected as u64,
                    chunks_repaired: report.chunks_repaired as u64,
                    repair_errors: report.repair_errors,
                };
                let raw = zulufs_common::encode_compact(&resp)?;
                Ok(Bytes::from(zulufs_common::seal_authenticated_response(
                    &scrub_key,
                    ctx.header.op_code,
                    ctx.header.auth_context(),
                    &req_nonce,
                    self.config.target_id,
                    &raw,
                )))
            }
            RpcOpCode::StorageFenceChainRead => {
                self.handle_storage_fence_chain_read(&ctx, payload).await
            }
            RpcOpCode::RdmaExchangeQp => self.handle_rdma_exchange_qp(&ctx, payload).await,
            RpcOpCode::RdmaVerifyPeer => self.handle_rdma_verify_peer(payload).await,
            other => Err(ZulufsError::InvalidArgument(format!(
                "unsupported StorageRpcServer op_code {other:?}"
            ))),
        }
    }

    fn verify_operator_storage_rpc<'a>(
        &self,
        ctx: &RpcContext,
        payload: &'a [u8],
    ) -> Result<VerifiedScrubAuth<'a>> {
        if (ctx.header.flags & WIRE_FLAG_HAS_AUTH_ENVELOPE) == 0 {
            return Err(ZulufsError::PermissionDenied(
                "StorageTriggerScrub requires authenticated operator authorization".into(),
            ));
        }
        let admin_key = *self.target_scrub_admin_key.read();
        let break_glass_key = *self.target_scrub_break_glass_key.read();
        let mut resolved_key = [0u8; 32];
        let (_role, envelope_ts_ms, req_nonce, inner) =
            zulufs_common::open_authenticated_payload_with_meta(
                payload,
                ctx.header.op_code,
                ctx.header.auth_context(),
                current_wall_ms(),
                DEFAULT_AUTH_MAX_SKEW_MS,
                |role, _| {
                    let k = match role {
                        ControlAuthRole::OperatorAdmin => Ok(admin_key),
                        ControlAuthRole::BreakGlassAdmin => break_glass_key.ok_or_else(|| {
                            ZulufsError::PermissionDenied(
                                "break-glass credential not configured".into(),
                            )
                        }),
                        _ => Err(ZulufsError::PermissionDenied(
                            "StorageTriggerScrub requires OperatorAdmin role".into(),
                        )),
                    }?;
                    resolved_key = k;
                    Ok(k)
                },
            )?;
        Ok(VerifiedScrubAuth {
            scrub_key: resolved_key,
            envelope_ts_ms,
            req_nonce,
            inner,
        })
    }

    async fn handle_storage_fence_chain_read(
        &self,
        ctx: &RpcContext,
        payload: Bytes,
    ) -> Result<Bytes> {
        if (ctx.header.flags & WIRE_FLAG_HAS_AUTH_ENVELOPE) == 0 {
            return Err(ZulufsError::PermissionDenied(
                "StorageFenceChainRead requires authenticated coordinator fence authorization"
                    .into(),
            ));
        }
        let fence_key = self.target_fence_auth_key();
        let (_role, envelope_ts_ms, req_nonce, inner) =
            zulufs_common::open_authenticated_payload_with_meta(
                &payload,
                ctx.header.op_code,
                ctx.header.auth_context(),
                current_wall_ms(),
                DEFAULT_AUTH_MAX_SKEW_MS,
                |role, _| match role {
                    ControlAuthRole::CoordinatorFence => Ok(fence_key),
                    _ => Err(ZulufsError::PermissionDenied(format!(
                        "StorageFenceChainRead requires CoordinatorFence authorization (rejected {role:?})"
                    ))),
                },
            )?;
        let req: StorageFenceChainReadReq = zulufs_common::decode_compact(inner)?;
        if req.target_id != self.config.target_id {
            return Err(ZulufsError::InvalidArgument(format!(
                "StorageFenceChainRead target_id {:?} != local {:?}",
                req.target_id, self.config.target_id
            )));
        }
        if req.expected_boot_instance_id != self.config.boot_instance_id {
            return Err(ZulufsError::StaleChainEpoch {
                expected: ChainEpoch(self.config.boot_instance_id),
                actual: ChainEpoch(req.expected_boot_instance_id),
            });
        }
        if req.fence_up_to_epoch.0 == u64::MAX {
            return Err(ZulufsError::PermissionDenied(
                "StorageFenceChainRead rejects unbounded u64::MAX fence_up_to_epoch".into(),
            ));
        }
        {
            let mut seen = self.seen_fence_nonces.lock();
            let now_wall = current_wall_ms();
            let now_mono = Instant::now();
            seen.retain(|_, (ts, mono_exp)| {
                !(now_wall > ts.saturating_add(DEFAULT_AUTH_MAX_SKEW_MS) && now_mono >= *mono_exp)
            });
            if seen.contains_key(&req_nonce) {
                return Err(ZulufsError::PermissionDenied(
                    "replayed StorageFenceChainRead nonce".into(),
                ));
            }
        }

        // Validate pending retirement fence & exact epoch bound before mutating `retired_chain_epochs`:
        if !self.config.meta_endpoints.is_empty() {
            let ver: VerifyRetirementFenceResp = tokio::time::timeout(
                Duration::from_millis(300),
                self.call_meta_leader(
                    RpcOpCode::PlacementVerifyRetirementFence,
                    &VerifyRetirementFenceReq {
                        chain_id: req.chain_id,
                        target_id: self.config.target_id,
                        boot_instance_id: self.config.boot_instance_id,
                    },
                ),
            )
            .await
            .map_err(|_| {
                ZulufsError::TransportClosed(
                    "PlacementVerifyRetirementFence timed out during StorageFenceChainRead".into(),
                )
            })??;
            if !ver.authorized
                || req.fence_up_to_epoch != ver.fenced_up_to_epoch
                || (req.revoke_target_lease && !ver.revoke_target_lease)
            {
                return Err(ZulufsError::PermissionDenied(format!(
                    "StorageFenceChainRead rejected: no matching quorum-committed retirement fence on {:?} (req_ep={:?}, req_revoke={}, ver={ver:?})",
                    req.chain_id, req.fence_up_to_epoch, req.revoke_target_lease
                )));
            }
        } else {
            let st = self.state.read();
            let chain = st.chain_table.chains.get(&req.chain_id).ok_or_else(|| {
                ZulufsError::PermissionDenied(format!(
                    "StorageFenceChainRead rejected: unknown chain {:?}",
                    req.chain_id
                ))
            })?;
            if !chain.members.contains(&self.config.target_id)
                || req.fence_up_to_epoch != chain.chain_epoch
                || (!req.revoke_target_lease && chain.tail_learner.is_none())
            {
                return Err(ZulufsError::PermissionDenied(format!(
                    "StorageFenceChainRead rejected: no pending retirement at {:?} on {:?}",
                    req.fence_up_to_epoch, req.chain_id
                )));
            }
        }

        {
            let mut seen = self.seen_fence_nonces.lock();
            let now_wall = current_wall_ms();
            let now_mono = Instant::now();
            seen.retain(|_, (ts, mono_exp)| {
                !(now_wall > ts.saturating_add(DEFAULT_AUTH_MAX_SKEW_MS) && now_mono >= *mono_exp)
            });
            if seen.contains_key(&req_nonce) {
                return Err(ZulufsError::PermissionDenied(
                    "replayed StorageFenceChainRead nonce".into(),
                ));
            }
            if seen.len() >= MAX_SEEN_FENCE_NONCES {
                return Err(ZulufsError::Busy(
                    "StorageFenceChainRead replay cache full".into(),
                ));
            }
            let mono_exp =
                now_mono + Duration::from_millis(DEFAULT_AUTH_MAX_SKEW_MS.saturating_mul(2));
            seen.insert(req_nonce, (envelope_ts_ms, mono_exp));
        }

        let fenced_up_to = {
            let mut st = self.state.write();
            let entry = st
                .retired_chain_epochs
                .entry(req.chain_id)
                .or_insert(req.fence_up_to_epoch);
            if req.fence_up_to_epoch > *entry {
                *entry = req.fence_up_to_epoch;
            }
            let effective = *entry;
            if let Some(min_ep) = st.serving_since.get_mut(&req.chain_id)
                && *min_ep <= effective
            {
                *min_ep = ChainEpoch(effective.0.saturating_add(1));
            }
            if req.revoke_target_lease {
                st.lease = None;
            }
            effective
        };
        // Drain all already-in-flight `StorageReadChunk` / `CraqFetchChunkRaw` operations on
        // `req.chain_id` strictly before returning the retirement ACK so zero stale `Read-Any`
        // responses can complete after the coordinator opens `fenced_up_to + 1`!
        let gate = self.chain_read_gate(req.chain_id);
        let _drain_guard = tokio::time::timeout(Duration::from_secs(1), gate.write())
            .await
            .map_err(|_| {
                ZulufsError::Busy(format!(
                    "timed out draining in-flight reads on {:?} during retirement fence",
                    req.chain_id
                ))
            })?;
        drop(_drain_guard);

        let resp = StorageFenceChainReadResp {
            target_id: self.config.target_id,
            boot_instance_id: self.config.boot_instance_id,
            fenced_up_to_epoch: fenced_up_to,
        };
        let raw = zulufs_common::encode_compact(&resp)?;
        Ok(Bytes::from(zulufs_common::seal_authenticated_response(
            &fence_key,
            ctx.header.op_code,
            ctx.header.auth_context(),
            &req_nonce,
            self.config.target_id,
            &raw,
        )))
    }

    async fn handle_rdma_verify_peer(&self, payload: Bytes) -> Result<Bytes> {
        let req: RdmaVerifyPeerReq = zulufs_common::decode_compact(&payload)?;
        let owns_peer_instance = req.expected_target_id == self.config.target_id
            && self.peer_client.tcp().instance_id() == req.peer_instance_id;
        let resp = RdmaVerifyPeerResp {
            target_id: self.config.target_id,
            owns_peer_instance,
        };
        zulufs_common::encode_compact_bytes(&resp)
    }

    async fn handle_rdma_exchange_qp(&self, ctx: &RpcContext, payload: Bytes) -> Result<Bytes> {
        let req: RdmaExchangeQpReq = zulufs_common::decode_compact(&payload)?;
        if req.peer_instance_id != ctx.peer_instance_id {
            return Err(ZulufsError::PermissionDenied(format!(
                "RdmaExchangeQp peer_instance_id mismatch: payload {} != authenticated stream {}",
                req.peer_instance_id, ctx.peer_instance_id
            )));
        }
        // ADR-0015 Dual-PD enforcement: untrusted clients may NEVER bind a `Peer-Cluster PD` QP!
        if req.domain == RdmaProtectionDomain::PeerCluster {
            let Some(sender_tid) = req.sender_target_id else {
                return Err(ZulufsError::PermissionDenied(
                    "ADR-0015: Peer-Cluster PD QP exchange requires a verified peer TargetId"
                        .into(),
                ));
            };
            if sender_tid == self.config.target_id {
                return Err(ZulufsError::PermissionDenied(format!(
                    "ADR-0015: self TargetId {} is not permitted to bind Peer-Cluster PD",
                    sender_tid.0
                )));
            }
            if let Some(expected_tok) = self.rdma_cluster_token.read().clone()
                && req.cluster_token.as_deref() != Some(expected_tok.as_str())
            {
                return Err(ZulufsError::PermissionDenied(
                    "ADR-0015: Peer-Cluster PD cluster_token mismatch".into(),
                ));
            }
            let mut target_info = self
                .state
                .read()
                .chain_table
                .targets
                .get(&sender_tid)
                .cloned();
            if (target_info.is_none()
                || target_info
                    .as_ref()
                    .is_some_and(|t| t.state == zulufs_common::TargetState::EvictedRebuilding))
                && !self.config.meta_endpoints.is_empty()
            {
                // Refresh ChainTable once in case a newly-joined or recovered peer connected
                // before our periodic heartbeat observed it (still fails closed if absent or
                // EvictedRebuilding!).
                let _ = self.refresh_chain_table().await;
                target_info = self
                    .state
                    .read()
                    .chain_table
                    .targets
                    .get(&sender_tid)
                    .cloned();
            }
            let Some(target_info) = target_info else {
                return Err(ZulufsError::PermissionDenied(format!(
                    "ADR-0015: TargetId {} is not a registered cluster peer for Peer-Cluster PD",
                    sender_tid.0
                )));
            };
            if target_info.state == zulufs_common::TargetState::EvictedRebuilding {
                return Err(ZulufsError::PermissionDenied(format!(
                    "ADR-0015: TargetId {} is EvictedRebuilding and cannot bind Peer-Cluster PD",
                    sender_tid.0
                )));
            }

            // P0-4: Verify source socket IP matches `target_info.endpoint`'s registered IP.
            let Some(peer_sock) = ctx.peer_addr else {
                return Err(ZulufsError::PermissionDenied(
                    "ADR-0015: Peer-Cluster PD requires an authenticated peer socket address"
                        .into(),
                ));
            };
            let peer_ip = canonical_ip(peer_sock.ip());
            let mut ip_matched = false;
            if let Ok(sock) = target_info.endpoint.parse::<std::net::SocketAddr>() {
                ip_matched = canonical_ip(sock.ip()) == peer_ip;
            } else if let Ok(addrs) = tokio::net::lookup_host(target_info.endpoint.as_str()).await {
                for a in addrs {
                    if canonical_ip(a.ip()) == peer_ip {
                        ip_matched = true;
                        break;
                    }
                }
            }
            if !ip_matched {
                return Err(ZulufsError::PermissionDenied(format!(
                    "ADR-0015: Peer-Cluster PD source IP {peer_ip} does not match TargetId {} endpoint {}",
                    sender_tid.0, target_info.endpoint
                )));
            }

            // P0-4: Confirm with the live `StorageRpcServer` at `target_info.endpoint` that it
            // actually owns `req.peer_instance_id` (defeating same-host `sender_target_id` spoofing!).
            let verify_req = RdmaVerifyPeerReq {
                expected_target_id: sender_tid,
                peer_instance_id: req.peer_instance_id,
            };
            let verify_payload = zulufs_common::encode_compact_bytes(&verify_req)?;
            let verify_hdr = WireFrameHeader::new(
                RpcOpCode::RdmaVerifyPeer as u16,
                0,
                0,
                ChainEpoch(0),
                ChunkVersion::ZERO,
                0,
                0,
            );
            let peer_ep = EndpointAddr::from(target_info.endpoint.as_str());
            let verify_raw = self
                .peer_client
                .tcp()
                .call_rpc_frame(
                    &peer_ep,
                    verify_hdr,
                    verify_payload,
                    Duration::from_millis(500),
                )
                .await
                .map_err(|e| {
                    ZulufsError::PermissionDenied(format!(
                        "ADR-0015: failed verifying Peer-Cluster PD owner at {}: {e}",
                        target_info.endpoint
                    ))
                })?;
            let verify_resp: RdmaVerifyPeerResp = zulufs_common::decode_compact(&verify_raw)
                .map_err(|e| {
                    ZulufsError::PermissionDenied(format!(
                        "ADR-0015: malformed RdmaVerifyPeer response from {}: {e}",
                        target_info.endpoint
                    ))
                })?;
            if verify_resp.target_id != sender_tid || !verify_resp.owns_peer_instance {
                return Err(ZulufsError::PermissionDenied(format!(
                    "ADR-0015: TargetId {} at {} rejected ownership of peer_instance_id {}",
                    sender_tid.0, target_info.endpoint, req.peer_instance_id
                )));
            }
        }
        let Some(ref rdma) = self.rdma_dual_pd else {
            return Err(ZulufsError::RdmaUnavailable(
                "StorageRpcServer is running in TcpTransport fallback mode (no RDMA HCA)".into(),
            ));
        };
        let resp = rdma.accept_qp_exchange(&req, ctx.control_stream_id, ctx.frame_seq)?;
        zulufs_common::encode_compact_bytes(&resp)
    }

    async fn handle_craq_query_committed_version(&self, payload: Bytes) -> Result<Bytes> {
        let req: CraqQueryCommittedVersionReq = zulufs_common::decode_compact(&payload)?;
        // P0-6: Only the authoritative `Tail` at exact `chain_epoch` may answer VersionArbiter!
        self.validate_replica_admin(req.chain_id, req.chain_epoch)?;
        let (members, _) = self.chain_members_and_learner(req.chain_id, req.chain_epoch)?;
        if members.last() != Some(&self.config.target_id) {
            return Err(ZulufsError::StaleChainEpoch {
                expected: req.chain_epoch,
                actual: req.chain_epoch,
            });
        }
        // P0-4: Gate `CraqQueryCommittedVersion` behind `spliced_epoch` on `Tail`!
        let active_ep = req.chain_epoch;
        ensure_chain_spliced(self, req.chain_id, active_ep).await?;

        let t_local = Instant::now();
        let mut items = Vec::with_capacity(req.chunk_ids.len());
        for cid in req.chunk_ids {
            match self
                .target
                .meta_store()
                .get_chunk_meta(&**self.target.kv(), req.chain_id, cid)
                .await?
            {
                Some(m) if (m.state_flags & CHUNK_STATE_REDIRECTED_TOMBSTONE) != 0 => {
                    let redirect_target = self
                        .target
                        .meta_store()
                        .get_redirect_hint(&**self.target.kv(), req.chain_id, cid)
                        .await?;
                    items.push(CraqCommittedVersionItem {
                        chunk_id: cid,
                        committed_version: m.committed_version,
                        logical_byte_len: 0,
                        truncate_seq: m.truncate_seq,
                        exists: false,
                        is_tombstone: true,
                        redirect_target,
                    });
                }
                Some(m) if m.committed_version != ChunkVersion::ZERO => {
                    items.push(CraqCommittedVersionItem {
                        chunk_id: cid,
                        committed_version: m.committed_version,
                        logical_byte_len: m.logical_byte_len,
                        truncate_seq: m.truncate_seq,
                        exists: true,
                        is_tombstone: false,
                        redirect_target: None,
                    });
                }
                _ => {
                    items.push(CraqCommittedVersionItem {
                        chunk_id: cid,
                        committed_version: ChunkVersion::ZERO,
                        logical_byte_len: 0,
                        truncate_seq: 0,
                        exists: false,
                        is_tombstone: false,
                        redirect_target: None,
                    });
                }
            }
        }
        self.target
            .record_local_fg_io_us(t_local.elapsed().as_micros() as u64);
        let resp = CraqQueryCommittedVersionResp {
            chain_epoch: active_ep,
            items,
        };
        Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
    }

    async fn exec_read_chunk(&self, ctx: &RpcContext, req: StorageReadChunkReq) -> Result<Bytes> {
        let _read_gate = self.chain_read_gate(req.chain_id).read_owned().await;
        // Check #1: pre-read lease + chain membership & epoch check.
        self.validate_read_any(req.chain_id, req.chain_epoch)?;

        let req_mask = touched_subblock_mask(req.offset, req.len as usize);
        let local_meta = self
            .target
            .meta_store()
            .get_chunk_meta(&**self.target.kv(), req.chain_id, req.chunk_id)
            .await?;

        let (tail_tid_opt, active_ep, peers_for_failover) = {
            let st = self.state.read();
            let entry = st.chain_table.chains.get(&req.chain_id);
            let tail = entry.and_then(|e| e.tail());
            let ep = entry.map_or(req.chain_epoch, |e| e.chain_epoch);
            let peers: Vec<EndpointAddr> = entry
                .map(|e| {
                    e.members
                        .iter()
                        .filter(|&&t| t != self.config.target_id)
                        .filter_map(|t| st.chain_table.targets.get(t))
                        .map(|info| EndpointAddr::from(info.endpoint.as_str()))
                        .collect()
                })
                .unwrap_or_default();
            (tail, ep, peers)
        };

        // R3 P2-2 / B-P2-2: Clean fast path ONLY when requested sub-blocks do NOT overlap dirty
        // mask, read is non-empty (`len == 0` queries `logical_byte_len`), AND read does not
        // extend past `logical_byte_len` while chunk has active dirty shadows!
        let dirty_overlap = match &local_meta {
            Some(m) => {
                m.dirty_subblock_mask != 0
                    && ((req_mask & m.dirty_subblock_mask) != 0
                        || req.len == 0
                        || req.offset.saturating_add(req.len) > m.logical_byte_len)
            }
            None => false,
        };

        let pinned_rd = if dirty_overlap {
            if tail_tid_opt == Some(self.config.target_id) {
                // P1-4: Tail self-short-circuit (wait for `spliced_epoch`, ZERO self-RPC deadlock!).
                ensure_chain_spliced(self, req.chain_id, active_ep).await?;
                self.read_local_pinned_with_bitrot_failover(
                    req.chain_id,
                    active_ep,
                    req.chunk_id,
                    req.offset,
                    req.len,
                    req.min_valid_truncate_seq,
                    &peers_for_failover,
                )
                .await?
            } else if let Some(tail_tid) = tail_tid_opt {
                let tail_ep = self.target_endpoint(tail_tid)?;
                let arb = self
                    .arbiter
                    .query_committed_version(
                        Arc::clone(&self.peer_client),
                        tail_ep.clone(),
                        req.chain_id,
                        active_ep,
                        req.chunk_id,
                    )
                    .await?;
                if arb.is_tombstone {
                    return Err(ZulufsError::ChunkRedirectedRefreshMeta {
                        chunk_id: req.chunk_id,
                        new_chain_id: arb.redirect_target,
                    });
                }
                if !arb.exists {
                    return Err(ZulufsError::ChunkNotFound(req.chunk_id));
                }
                let local_ver = local_meta
                    .as_ref()
                    .map_or(ChunkVersion::ZERO, |m| m.committed_version);
                if local_ver >= arb.committed_version {
                    self.read_local_pinned_with_bitrot_failover(
                        req.chain_id,
                        active_ep,
                        req.chunk_id,
                        req.offset,
                        req.len,
                        req.min_valid_truncate_seq,
                        &peers_for_failover,
                    )
                    .await?
                } else {
                    let (_raw_meta, pinned_resp) = fetch_chunk_raw_pinned_from_peer(
                        &self.peer_client,
                        self.target.pool(),
                        HopChannel::ReadStaging,
                        &tail_ep,
                        req.chain_id,
                        active_ep,
                        req.chunk_id,
                        req.offset,
                        req.len,
                        req.min_valid_truncate_seq,
                    )
                    .await?;
                    pinned_resp
                }
            } else {
                self.read_local_pinned_with_bitrot_failover(
                    req.chain_id,
                    active_ep,
                    req.chunk_id,
                    req.offset,
                    req.len,
                    req.min_valid_truncate_seq,
                    &peers_for_failover,
                )
                .await?
            }
        } else {
            self.read_local_pinned_with_bitrot_failover(
                req.chain_id,
                active_ep,
                req.chunk_id,
                req.offset,
                req.len,
                req.min_valid_truncate_seq,
                &peers_for_failover,
            )
            .await?
        };

        // Check #2 (`ADR-0012`): re-verify local TargetLeaseAnchor & chain membership
        // AFTER async disk/TinyKV read completes and BEFORE every `rma_write_to_remote`!
        self.validate_read_any(req.chain_id, req.chain_epoch)?;

        let checksums = Some(local_to_wire_checksums(
            &pinned_rd.compute_checksums(req.offset),
        ));
        let bytes_read = pinned_rd.len() as u32;
        let inline_data = if let Some(win) = req.rma_window {
            if !pinned_rd.is_empty() {
                push_pinned_read_to_rma(ctx, win, &pinned_rd, || {
                    self.validate_read_any(req.chain_id, req.chain_epoch)
                })
                .await?;
                self.validate_read_any(req.chain_id, req.chain_epoch)?;
            }
            None
        } else {
            if pinned_rd.len() > TINY_KV_MAX_BYTES {
                return Err(ZulufsError::InvalidArgument(format!(
                    "StorageReadChunk inline response {} B exceeds 64 KiB TINY_KV_MAX_BYTES; rma_window required",
                    pinned_rd.len()
                )));
            }
            Some(pinned_rd.to_bytes().to_vec())
        };

        let resp = StorageReadChunkResp {
            chunk_id: req.chunk_id,
            committed_version: pinned_rd.committed_version,
            tier: pinned_rd.tier,
            logical_byte_len: pinned_rd.logical_byte_len,
            bytes_read,
            inline_data,
            checksums,
        };
        Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
    }

    #[allow(clippy::too_many_arguments)]
    async fn read_local_pinned_with_bitrot_failover(
        &self,
        chain_id: ChainId,
        active_ep: ChainEpoch,
        chunk_id: ChunkId,
        offset: u32,
        len: u32,
        min_valid_truncate_seq: u32,
        peers: &[EndpointAddr],
    ) -> Result<PinnedReadResp> {
        match self
            .target
            .read_range_pinned_scoped(
                chain_id,
                ReadRangeReq {
                    chunk_id,
                    offset,
                    len,
                },
                min_valid_truncate_seq,
            )
            .await
        {
            Ok(rd) => Ok(rd),
            Err(err @ ZulufsError::ChecksumMismatch { .. }) => {
                // Silent bit-rot failover: fetch verified chunk from a healthy CRAQ peer and
                // trigger in-place repair preserving `committed_version` & `TinyKV v=1` (`P1-5`)!
                for peer_ep in peers {
                    if let Ok((raw_meta, full_bytes)) = fetch_chunk_raw_from_peer(
                        &self.peer_client,
                        self.target.pool(),
                        HopChannel::AdminBg,
                        peer_ep,
                        chain_id,
                        active_ep,
                        chunk_id,
                        0,
                        u32::MAX,
                        min_valid_truncate_seq,
                    )
                    .await
                    {
                        match self
                            .target
                            .repair_chunk_in_place_scoped(
                                chain_id,
                                chunk_id,
                                raw_meta.committed_version,
                                &full_bytes,
                            )
                            .await
                        {
                            Ok(true) => self.autonomy.record_reactive_repair_completed(),
                            _ => self
                                .autonomy
                                .enqueue_reactive_chunk_repair(chain_id, chunk_id),
                        }
                        let start = (offset as usize).min(full_bytes.len());
                        let end = (offset as usize)
                            .saturating_add(len as usize)
                            .min(full_bytes.len());
                        return Ok(PinnedReadResp::from_bytes(
                            chunk_id,
                            raw_meta.committed_version,
                            raw_meta.tier,
                            raw_meta.logical_byte_len,
                            raw_meta.truncate_seq,
                            full_bytes.slice(start..end),
                        ));
                    }
                }
                self.autonomy
                    .enqueue_reactive_chunk_repair(chain_id, chunk_id);
                Err(err)
            }
            Err(other) => Err(other),
        }
    }

    fn detach_pinned_stream_staging(&self) -> usize {
        let mut map = self.stream_staging.lock();
        let mut released = 0usize;
        for entry in map.values_mut() {
            released += entry.detach_pinned_to_bytes();
        }
        released
    }

    /// Allocates from `HopChannel::ClientHop1`, immediately detaching any idle pinned buffers
    /// held in `self.stream_staging` on `BufferPoolExhausted` BEFORE waiting in
    /// `alloc_with_backpressure` so large multi-subblock streams never suffer a 500 ms self-stall
    /// that trips client `350 ms` RDMA failover (`P1-3`).
    async fn alloc_client_hop1_with_stream_pressure(
        &self,
        pool: &zulufs_io::AlignedBufferPool,
        class: BufClass,
    ) -> Result<zulufs_io::FixedBufMut> {
        match pool.alloc(HopChannel::ClientHop1, class) {
            Ok(buf) => Ok(buf),
            Err(ZulufsError::BufferPoolExhausted { .. }) => {
                if self.detach_pinned_stream_staging() > 0
                    && let Ok(buf) = pool.alloc(HopChannel::ClientHop1, class)
                {
                    return Ok(buf);
                }
                crate::engine::segment::alloc_with_backpressure(pool, HopChannel::ClientHop1, class)
                    .await
            }
            Err(other) => Err(other),
        }
    }

    async fn exec_stream_subblock(&self, ctx: &RpcContext, payload: Bytes) -> Result<Bytes> {
        let (cap, inner) = self.peel_write_cap(ctx, payload)?;
        let req: StorageWriteChunkReq = zulufs_common::decode_compact(&inner)?;
        let end_in_chunk = req.offset.checked_add(req.len).ok_or_else(|| {
            ZulufsError::InvalidArgument("StorageStreamSubblock offset + len overflow".into())
        })?;
        if end_in_chunk as usize > CHUNK_SIZE_BYTES {
            return Err(ZulufsError::InvalidArgument(
                "StorageStreamSubblock exceeds 64 MiB chunk boundary".into(),
            ));
        }
        let _revoke_gate_guard = self.write_cap_revoke_gate.read().await;
        self.enforce_write_cap(
            cap.as_ref(),
            req.chain_id,
            req.chunk_id,
            false,
            req.truncate_seq,
            end_in_chunk,
        )?;
        self.validate_head_write(req.chain_id, req.chain_epoch)?;
        let data = self.fetch_write_pinned(ctx, &req).await?;
        let checksums = wire_to_local_checksums(&req.checksums, req.offset, data.as_slice())?;
        checksums.verify(req.offset, data.as_slice())?;

        let key = (
            ctx.peer_instance_id,
            req.chain_id,
            req.chunk_id,
            req.stream_id,
        );
        let now = Instant::now();
        let commit_snapshot: Option<StagedStream> = {
            let mut map = self.stream_staging.lock();
            map.retain(|_, v| now.saturating_duration_since(v.last_touch) < STREAM_STAGING_TTL);

            // Detach any older abandoned stream from the same `(peer, chain, chunk)` so retries
            // with a new `stream_id` never hoard `ClientHop1` pool pages.
            for (other_key, other_entry) in map.iter_mut() {
                if other_key.0 == key.0
                    && other_key.1 == key.1
                    && other_key.2 == key.2
                    && other_key.3 != key.3
                {
                    let _ = other_entry.detach_pinned_to_bytes();
                }
            }

            let total_staged_bytes: usize = map.values().map(|s| s.total_len).sum();
            let (base_offset, cur_len, is_new) = match map.get(&key) {
                Some(existing) => (existing.base_offset, existing.total_len, false),
                None => {
                    let init_base = req.stream_base_offset.unwrap_or(req.offset);
                    if req.offset != init_base {
                        return Err(ZulufsError::InvalidArgument(format!(
                            "StorageStreamSubblock out-of-order initial frame: offset {} != stream_base_offset {}",
                            req.offset, init_base
                        )));
                    }
                    if map.len() >= MAX_STAGED_STREAMS {
                        return Err(ZulufsError::BufferPoolExhausted {
                            channel: "stream_staging",
                        });
                    }
                    (init_base, 0usize, true)
                }
            };
            if let Some(declared_base) = req.stream_base_offset
                && declared_base != base_offset
            {
                return Err(ZulufsError::InvalidArgument(format!(
                    "StorageStreamSubblock stream_base_offset {} != active base_offset {}",
                    declared_base, base_offset
                )));
            }
            if req.offset < base_offset {
                return Err(ZulufsError::InvalidArgument(format!(
                    "StorageStreamSubblock offset {} precedes stream base_offset {}",
                    req.offset, base_offset
                )));
            }
            let rel_off = (req.offset - base_offset) as usize;
            let rel_end = rel_off.checked_add(data.len()).ok_or_else(|| {
                ZulufsError::InvalidArgument("StorageStreamSubblock length overflow".into())
            })?;
            if (base_offset as usize).saturating_add(rel_end) > CHUNK_SIZE_BYTES {
                return Err(ZulufsError::InvalidArgument(
                    "StorageStreamSubblock exceeds 64 MiB chunk boundary".into(),
                ));
            }
            if rel_off > cur_len {
                return Err(ZulufsError::InvalidArgument(format!(
                    "StorageStreamSubblock non-contiguous gap: expected rel_off <= {}, got {}",
                    cur_len, rel_off
                )));
            }
            let growth = rel_end.saturating_sub(cur_len);
            if total_staged_bytes.saturating_add(growth) > MAX_STAGED_STREAM_BYTES {
                return Err(ZulufsError::BufferPoolExhausted {
                    channel: "stream_staging",
                });
            }
            if is_new {
                map.insert(
                    key,
                    StagedStream {
                        base_offset,
                        total_len: 0,
                        parts: Vec::new(),
                        last_touch: now,
                    },
                );
            }
            let entry = map.get_mut(&key).expect("inserted or existing above");
            if rel_off == entry.total_len {
                // Zero-copy append preserving `FixedBufSlice` directly (`P1-3`)!
                entry.parts.push((rel_off, data, checksums));
                entry.total_len = rel_end;
            } else if let Some(slot) = entry
                .parts
                .iter_mut()
                .find(|(off, buf, _)| *off == rel_off && buf.len() == data.len())
            {
                // Exact idempotent frame replay: replace segment in place without flattening.
                slot.1 = data;
                slot.2 = checksums;
            } else {
                // Overlapping partial retry: materialize once into a clean flat segment.
                let new_len = entry.total_len.max(rel_end);
                let mut flat = vec![0u8; new_len];
                for (off, buf, _) in &entry.parts {
                    flat[*off..*off + buf.len()].copy_from_slice(buf.as_slice());
                }
                flat[rel_off..rel_end].copy_from_slice(data.as_slice());
                let flat_bytes = Bytes::from(flat);
                let flat_cs = WriteChecksums::compute(base_offset, &flat_bytes);
                entry.parts.clear();
                entry
                    .parts
                    .push((0, PinnedWriteBuf::Bytes(flat_bytes), flat_cs));
                entry.total_len = new_len;
            }
            entry.last_touch = now;
            if req.commit_immediately {
                map.remove(&key)
            } else {
                None
            }
        };

        if let Some(mut staged) = commit_snapshot {
            let staged_end = staged
                .base_offset
                .checked_add(staged.total_len as u32)
                .ok_or_else(|| {
                    ZulufsError::InvalidArgument(
                        "StorageStreamSubblock staged length overflow".into(),
                    )
                })?;
            if let Err(err) = self.enforce_write_cap(
                cap.as_ref(),
                req.chain_id,
                req.chunk_id,
                false,
                req.truncate_seq,
                staged_end,
            ) {
                let _ = staged.detach_pinned_to_bytes();
                self.stream_staging.lock().entry(key).or_insert(staged);
                return Err(err);
            }
            // Re-validate TargetLeaseAnchor + Head ChainEpoch after async RMA pull and before
            // replicating across the chain so a deposed/lease-expired Head never commits stale data.
            if let Err(err) = self.validate_head_write(req.chain_id, req.chain_epoch) {
                let _ = staged.detach_pinned_to_bytes();
                self.stream_staging.lock().entry(key).or_insert(staged);
                return Err(err);
            }
            let mut synth_req = req.clone();
            synth_req.offset = staged.base_offset;
            synth_req.len = staged.total_len as u32;
            synth_req.commit_immediately = true;
            // Retain staged stream until replication succeeds so retrying the final subblock
            // after a transient error commits the complete chunk rather than only the tail, but
            // immediately detach its pinned `ClientHop1` pages on error so retries never exhaust
            // the DMA pool!
            let wresp = match self
                .replicate_stream_parts_as_head(&synth_req, staged.base_offset, &mut staged.parts)
                .await
            {
                Ok(resp) => resp,
                Err(err) => {
                    let _ = staged.detach_pinned_to_bytes();
                    self.stream_staging.lock().entry(key).or_insert(staged);
                    return Err(err);
                }
            };
            return Ok(Bytes::from(zulufs_common::encode_compact(&wresp)?));
        }
        Ok(Bytes::new())
    }

    async fn fetch_write_pinned(
        &self,
        ctx: &RpcContext,
        req: &StorageWriteChunkReq,
    ) -> Result<PinnedWriteBuf> {
        let len = req.len as usize;
        let end = (req.offset as usize).checked_add(len).ok_or_else(|| {
            ZulufsError::InvalidArgument("StorageWriteChunkReq offset + len overflow".into())
        })?;
        if len > CHUNK_SIZE_BYTES || end > CHUNK_SIZE_BYTES {
            return Err(ZulufsError::InvalidArgument(format!(
                "StorageWriteChunkReq range [{}..{}) exceeds 64 MiB chunk boundary",
                req.offset, end
            )));
        }
        if let Some(ref inline) = req.inline_data {
            if inline.len() != len {
                return Err(ZulufsError::InvalidArgument(format!(
                    "StorageWriteChunkReq inline_data len {} != declared len {}",
                    inline.len(),
                    len
                )));
            }
            return Ok(PinnedWriteBuf::Bytes(Bytes::copy_from_slice(inline)));
        }
        if len == 0 {
            return Ok(PinnedWriteBuf::Bytes(Bytes::new()));
        }
        let win = req.rma_window.ok_or_else(|| {
            ZulufsError::InvalidArgument(
                "StorageWriteChunkReq requires inline_data or rma_window".into(),
            )
        })?;
        let slice_pool = self
            .target
            .pool_for_slice(self.target.slice_for_chunk(req.chunk_id))?;
        if len <= zulufs_common::SUBBLOCK_SIZE_BYTES {
            let dst = self
                .alloc_client_hop1_with_stream_pressure(&slice_pool, BufClass::for_len(len)?)
                .await?;
            let filled = ctx
                .rma
                .rma_read_into_pinned(ctx.peer_instance_id, win, 0, dst, req.len)
                .await?;
            return Ok(PinnedWriteBuf::Pinned(filled.freeze_len(len)?));
        }
        let mut out = Vec::with_capacity(len);
        let mut off = 0u32;
        while off < req.len {
            let step = (req.len - off).min(zulufs_common::SUBBLOCK_SIZE_BYTES as u32);
            let dst = self
                .alloc_client_hop1_with_stream_pressure(
                    &slice_pool,
                    BufClass::for_len(step as usize)?,
                )
                .await?;
            let filled = ctx
                .rma
                .rma_read_into_pinned(ctx.peer_instance_id, win, off, dst, step)
                .await?;
            out.extend_from_slice(&filled[..step as usize]);
            off = off.saturating_add(step);
        }
        Ok(PinnedWriteBuf::Bytes(Bytes::from(out)))
    }

    async fn exec_write_chunk(&self, ctx: &RpcContext, payload: Bytes) -> Result<Bytes> {
        let (cap, inner) = self.peel_write_cap(ctx, payload)?;
        let req: StorageWriteChunkReq = zulufs_common::decode_compact(&inner)?;
        let end_in_chunk = req.offset.checked_add(req.len).ok_or_else(|| {
            ZulufsError::InvalidArgument("StorageWriteChunkReq offset + len overflow".into())
        })?;
        if end_in_chunk as usize > CHUNK_SIZE_BYTES {
            return Err(ZulufsError::InvalidArgument(format!(
                "StorageWriteChunkReq range [{}..{}) exceeds 64 MiB chunk boundary",
                req.offset, end_in_chunk
            )));
        }
        let _revoke_gate_guard = self.write_cap_revoke_gate.read().await;
        self.enforce_write_cap(
            cap.as_ref(),
            req.chain_id,
            req.chunk_id,
            false,
            req.truncate_seq,
            end_in_chunk,
        )?;
        self.validate_head_write(req.chain_id, req.chain_epoch)?;
        let data = self.fetch_write_pinned(ctx, &req).await?;
        // Re-validate TargetLeaseAnchor + Head ChainEpoch after async RMA pull and before write!
        self.validate_head_write(req.chain_id, req.chain_epoch)?;
        let checksums = wire_to_local_checksums(&req.checksums, req.offset, data.as_slice())?;
        let wresp = self
            .replicate_write_as_head_pinned(&req, data, checksums)
            .await?;
        Ok(Bytes::from(zulufs_common::encode_compact(&wresp)?))
    }

    async fn handle_chunk_kv_put(&self, ctx: &RpcContext, payload: Bytes) -> Result<Bytes> {
        let req: ChunkKvPutReq = zulufs_common::decode_compact(&payload)?;
        if req.ttl_ms == Some(0) {
            return Err(ZulufsError::InvalidArgument(
                "ChunkKvPut ttl_ms must be > 0".into(),
            ));
        }
        let slice_len = req.byte_len as usize;
        if slice_len == 0 || slice_len > CHUNK_SIZE_BYTES {
            return Err(ZulufsError::InvalidArgument(format!(
                "ChunkKvPutReq byte_len {slice_len} out of range 1..={CHUNK_SIZE_BYTES}"
            )));
        }
        let staged_meta = if let Some(total_len_u32) = req.total_byte_len {
            let total_len = total_len_u32 as usize;
            if total_len == 0 || total_len > CHUNK_SIZE_BYTES {
                return Err(ZulufsError::InvalidArgument(format!(
                    "ChunkKvPut total_byte_len {total_len} out of range 1..={CHUNK_SIZE_BYTES}"
                )));
            }
            let off = req.stream_offset as usize;
            let end = off.saturating_add(slice_len);
            if end > total_len {
                return Err(ZulufsError::InvalidArgument(format!(
                    "ChunkKvPut stream slice [{off}..{end}) exceeds total_byte_len {total_len}"
                )));
            }
            if req.commit_final == Some(true) && end != total_len {
                return Err(ZulufsError::InvalidArgument(format!(
                    "ChunkKvPut commit_final received {end} != total_byte_len {total_len}"
                )));
            }
            if end == total_len && req.commit_final != Some(true) {
                return Err(ZulufsError::InvalidArgument(format!(
                    "ChunkKvPut final stream slice reaching total_byte_len {total_len} must set commit_final=true"
                )));
            }
            let stage_key = (ctx.peer_instance_id, req.key, req.stream_id.unwrap_or(0));
            let single_window_commit = off == 0 && req.commit_final == Some(true);
            if req.commit_final != Some(true)
                && slice_len < MIN_STAGED_CHUNK_KV_NON_FINAL_WINDOW_BYTES
            {
                return Err(ZulufsError::InvalidArgument(format!(
                    "ChunkKvPut non-final window len {slice_len} < minimum {MIN_STAGED_CHUNK_KV_NON_FINAL_WINDOW_BYTES}"
                )));
            }
            Some((total_len, off, stage_key, single_window_commit))
        } else {
            None
        };

        let slice_bytes: Bytes = if let Some(inline) = req.inline_data {
            if inline.len() != slice_len {
                return Err(ZulufsError::InvalidArgument(format!(
                    "ChunkKvPut inline_data len {} != byte_len {slice_len}",
                    inline.len()
                )));
            }
            Bytes::from(inline)
        } else {
            let win = req.rma_window.ok_or_else(|| {
                ZulufsError::InvalidArgument(
                    "ChunkKvPutReq requires inline_data or rma_window".into(),
                )
            })?;
            if slice_len > win.len as usize {
                return Err(ZulufsError::InvalidArgument(format!(
                    "ChunkKvPut byte_len {slice_len} exceeds rma_window len {}",
                    win.len
                )));
            }
            if slice_len > zulufs_common::SUBBLOCK_SIZE_BYTES {
                return Err(ZulufsError::InvalidArgument(format!(
                    "ChunkKvPut rma_window byte_len {slice_len} exceeds maximum {}",
                    zulufs_common::SUBBLOCK_SIZE_BYTES
                )));
            }
            if let Some((total_len, off, stage_key, false)) = staged_meta {
                // Fast pre-check before pulling a 2 MiB RMA window so saturated Window-0 retries
                // avoid wasted bandwidth and orphaned `off > 0` windows fail fast.
                let mut staging = self.chunk_kv_staging.lock();
                let now = Instant::now();
                staging.retain(|_, v| {
                    now.saturating_duration_since(v.last_touch) < CHUNK_KV_STAGING_IDLE_TTL
                        && now.saturating_duration_since(v.created_at)
                            < CHUNK_KV_STAGING_MAX_LIFETIME
                });
                if off == 0 {
                    if !chunk_kv_staging_admits(&staging, &stage_key, total_len) {
                        return Err(ZulufsError::Busy(
                            "ChunkKv staging memory budget exhausted".into(),
                        ));
                    }
                } else if let Some(entry) = staging.get_mut(&stage_key) {
                    if entry.total_len != total_len || entry.expected_next_offset != off {
                        let exp = entry.expected_next_offset;
                        return Err(ZulufsError::InvalidArgument(format!(
                            "ChunkKvPut out-of-order stream offset {off} (expected {exp}, total={total_len})"
                        )));
                    }
                    entry.last_touch = now;
                } else {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "ChunkKvPut missing prior stream state at offset {off}"
                    )));
                }
            }
            let dst = self
                .alloc_client_hop1_with_stream_pressure(
                    self.target.pool(),
                    BufClass::for_len(slice_len)?,
                )
                .await?;
            let filled = ctx
                .rma
                .rma_read_into_pinned(ctx.peer_instance_id, win, 0, dst, req.byte_len)
                .await?;
            // Copy out and immediately release `target.pool()` `ClientHop1` buffer so
            // `put_or_spill_with_ttl` / `alloc_ephemeral_write_buf` cannot self-deadlock
            // waiting on the very `ClientHop1` page held by this request.
            Bytes::copy_from_slice(&filled[..slice_len])
        };

        let (final_data, final_ttl_ms): (Bytes, Option<u64>) = if let Some((
            total_len,
            off,
            stage_key,
            single_window_commit,
        )) = staged_meta
        {
            if single_window_commit {
                // Single-window framed commit (`off == 0`, `slice_len == total_len`,
                // `commit_final == Some(true)`): bypass `chunk_kv_staging` completely so it
                // never incurs an extra copy or fails with spurious `Busy` under saturation.
                self.chunk_kv_staging.lock().remove(&stage_key);
                (slice_bytes, req.ttl_ms)
            } else {
                let mut staging = self.chunk_kv_staging.lock();
                let now = Instant::now();
                staging.retain(|_, v| {
                    now.saturating_duration_since(v.last_touch) < CHUNK_KV_STAGING_IDLE_TTL
                        && now.saturating_duration_since(v.created_at)
                            < CHUNK_KV_STAGING_MAX_LIFETIME
                });

                if off == 0 {
                    // Non-evicting admission control (`[P1-R3-1]`): never cannibalize active
                    // non-expired streams (including an existing entry under `stage_key` if this
                    // competing Window 0 is rejected); reserve full `total_len` against the
                    // `128 MiB` per-peer (`32` streams) / `256 MiB` global (`64` streams) caps
                    // and return `Busy` when saturated.
                    if !chunk_kv_staging_admits(&staging, &stage_key, total_len) {
                        return Err(ZulufsError::Busy(
                            "ChunkKv staging memory budget exhausted".into(),
                        ));
                    }
                    let mut buf = Vec::with_capacity(slice_len);
                    buf.extend_from_slice(&slice_bytes);
                    staging.insert(
                        stage_key,
                        StagedChunkKv {
                            total_len,
                            expected_next_offset: slice_len,
                            buf,
                            ttl_ms: req.ttl_ms,
                            created_at: now,
                            last_touch: now,
                        },
                    );
                } else {
                    // Strict contiguous window delivery: never allocate a zero-filled buffer for an
                    // orphaned/expired mid-stream or final window (`R2 P0-1`).
                    let Some(entry) = staging.get_mut(&stage_key) else {
                        return Err(ZulufsError::InvalidArgument(format!(
                            "ChunkKvPut missing prior stream state at offset {off}"
                        )));
                    };
                    if entry.total_len != total_len || entry.expected_next_offset != off {
                        let exp = entry.expected_next_offset;
                        staging.remove(&stage_key);
                        return Err(ZulufsError::InvalidArgument(format!(
                            "ChunkKvPut out-of-order stream offset {off} (expected {exp}, total={total_len})"
                        )));
                    }
                    if let Some(w_ttl) = req.ttl_ms {
                        if let Some(prev_ttl) = entry.ttl_ms
                            && prev_ttl != w_ttl
                        {
                            staging.remove(&stage_key);
                            return Err(ZulufsError::InvalidArgument(format!(
                                "ChunkKvPut inconsistent stream ttl_ms {w_ttl} != {prev_ttl}"
                            )));
                        }
                        entry.ttl_ms = Some(w_ttl);
                    }
                    let new_len = off + slice_len;
                    if new_len > entry.buf.capacity() {
                        let target_cap = entry
                            .buf
                            .capacity()
                            .saturating_mul(2)
                            .max(new_len)
                            .min(total_len);
                        entry
                            .buf
                            .reserve_exact(target_cap.saturating_sub(entry.buf.len()));
                    }
                    entry.buf.extend_from_slice(&slice_bytes);
                    entry.expected_next_offset = new_len;
                    entry.last_touch = now;
                }

                if req.commit_final == Some(true) {
                    let completed = staging.remove(&stage_key).expect("just updated");
                    if completed.expected_next_offset != completed.total_len
                        || completed.buf.len() != completed.total_len
                    {
                        return Err(ZulufsError::InvalidArgument(format!(
                            "ChunkKvPut commit_final received {} != total_byte_len {}",
                            completed.expected_next_offset, completed.total_len
                        )));
                    }
                    (Bytes::from(completed.buf), completed.ttl_ms)
                } else {
                    let resp = ChunkKvPutResp {
                        stored_in_dram: false,
                        byte_len: req.byte_len,
                        xxh3_64_digest: 0,
                        effective_ttl_ms: None,
                    };
                    return Ok(Bytes::from(zulufs_common::encode_compact(&resp)?));
                }
            }
        } else {
            (slice_bytes, req.ttl_ms)
        };

        if let Some(expected_digest) = req.expected_xxh3_64 {
            zulufs_common::verify_ephemeral_block_xxh3_64(&final_data, expected_digest)?;
        }

        self.invalidate_spill_read_cache_key(&req.key);
        let _post_invalidate = SpillCacheInvalidateGuard {
            server: self,
            key: req.key,
        };
        let outcome = self
            .dram_ring
            .put_or_spill_with_ttl(&self.target, req.key, &final_data, final_ttl_ms)
            .await?;
        drop(_post_invalidate);
        let resp = ChunkKvPutResp {
            stored_in_dram: outcome.stored_in_dram,
            byte_len: outcome.byte_len,
            xxh3_64_digest: outcome.xxh3_64_digest,
            effective_ttl_ms: outcome.effective_ttl_ms,
        };
        Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
    }

    fn invalidate_spill_read_cache_key(&self, key: &zulufs_common::ChunkKvKey) {
        let stripe = spill_cache_gen_stripe(key);
        let mut cache = self.spill_read_cache.lock();
        self.spill_cache_gen[stripe].fetch_add(1, Ordering::AcqRel);
        cache.retain(|(_, k), _| k != key);
    }

    async fn serve_spill_bytes(
        &self,
        ctx: &RpcContext,
        data: Bytes,
        xxh3_64_digest: u64,
        opts: ChunkKvServeOpts,
    ) -> Result<ServedChunkKvItem> {
        let total_len = data.len();
        let start = opts.offset as usize;
        if opts.offset > 0 && start >= total_len {
            return Ok(ServedChunkKvItem::miss());
        }
        if start > total_len {
            return Err(ZulufsError::InvalidArgument(format!(
                "ChunkKvGet spill offset {start} exceeds item len {total_len}"
            )));
        }
        let end = match opts.max_len {
            Some(m) => start.saturating_add(m as usize).min(total_len),
            None => total_len,
        };
        let slice = data.slice(start..end);
        let inline_data = if let Some(win) = opts.rma_window {
            if slice.len() > win.len as usize {
                return Err(ZulufsError::InvalidArgument(format!(
                    "ChunkKvGet spill payload {} B exceeds rma_window len {} B",
                    slice.len(),
                    win.len
                )));
            }
            let mut off = 0usize;
            while off < slice.len() {
                let step = (slice.len() - off).min(zulufs_common::SUBBLOCK_SIZE_BYTES);
                let chunk = slice.slice(off..off + step);
                ctx.rma
                    .rma_write_to_remote(
                        ctx.peer_instance_id,
                        win,
                        off as u32,
                        RmaWriteSource::Inline(chunk),
                    )
                    .await?;
                off += step;
            }
            None
        } else if let Some(cap) = opts.skip_oversized_inline {
            if slice.len() > cap || slice.len() > zulufs_common::TINY_KV_MAX_BYTES {
                None
            } else {
                Some(slice.to_vec())
            }
        } else {
            if slice.len() > zulufs_common::TINY_KV_MAX_BYTES {
                return Err(ZulufsError::InvalidArgument(format!(
                    "ChunkKvGet inline payload {} B exceeds TINY_KV_MAX_BYTES ({}) — use rma_window",
                    slice.len(),
                    zulufs_common::TINY_KV_MAX_BYTES
                )));
            }
            Some(slice.to_vec())
        };
        Ok(ServedChunkKvItem {
            hit: true,
            from_dram: false,
            byte_len: total_len as u32,
            xxh3_64_digest: Some(xxh3_64_digest),
            inline_data,
        })
    }

    async fn serve_chunk_kv_item(
        &self,
        ctx: &RpcContext,
        key: zulufs_common::ChunkKvKey,
        opts: ChunkKvServeOpts,
    ) -> Result<ServedChunkKvItem> {
        let cache_key = (ctx.peer_instance_id, key);
        let gen_stripe = spill_cache_gen_stripe(&key);
        if opts.offset > 0 {
            let now_ms = zulufs_common::monotonic_now_ms();
            let cached = {
                let mut cache = self.spill_read_cache.lock();
                let now = Instant::now();
                cache.retain(|_, v| {
                    now.saturating_duration_since(v.last_touch) < STREAM_STAGING_TTL
                        && !zulufs_common::is_ephemeral_expired(v.expires_at_ms, now_ms)
                });
                if let Some(entry) = cache.get_mut(&cache_key) {
                    entry.last_touch = now;
                    Some((entry.data.clone(), entry.xxh3_64_digest))
                } else {
                    None
                }
            };
            if let Some((data, digest)) = cached {
                return self.serve_spill_bytes(ctx, data, digest, opts).await;
            }
        }

        let gen_before = self.spill_cache_gen[gen_stripe].load(Ordering::Acquire);
        match self
            .dram_ring
            .get_pinned_or_spill_rma(&self.target, key)
            .await?
        {
            Tier0RmaGetOutcome::DramHit(pinned) => {
                self.spill_read_cache.lock().remove(&cache_key);
                // Keep `pinned` (`DramDmaReadLease`) alive across the entire RMA/inline transfer!
                let total_len = pinned.len();
                let digest = pinned.xxh3_64_digest();
                let start = opts.offset as usize;
                if opts.offset > 0 && start >= total_len {
                    drop(pinned);
                    return Ok(ServedChunkKvItem::miss());
                }
                if start > total_len {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "ChunkKvGet offset {start} exceeds item len {total_len}"
                    )));
                }
                let end = match opts.max_len {
                    Some(m) => start.saturating_add(m as usize).min(total_len),
                    None => total_len,
                };
                let slice_len = end - start;
                let inline_data = if let Some(win) = opts.rma_window {
                    if slice_len > win.len as usize {
                        return Err(ZulufsError::InvalidArgument(format!(
                            "ChunkKvGet payload {slice_len} B exceeds rma_window len {} B",
                            win.len
                        )));
                    }
                    // Pass `pinned` (`DramDmaReadLease`) + hardware `lkey` per Super-Region
                    // directly inside `ExternalRmaSlice`s so zero copy occurs and each slot stays
                    // pinned strictly until CQE (`ADR-0005`, `P1-2`, `R2 P2-15`)!
                    let slices = pinned.into_external_rma_slices(start, slice_len)?;
                    let mut rma_off = 0usize;
                    for ext in slices {
                        let ext_len = ext.len();
                        let mut off = 0usize;
                        while off < ext_len {
                            let step = (ext_len - off).min(zulufs_common::SUBBLOCK_SIZE_BYTES);
                            let sub = ext.subslice(off, step)?;
                            ctx.rma
                                .rma_write_to_remote(
                                    ctx.peer_instance_id,
                                    win,
                                    rma_off as u32,
                                    RmaWriteSource::External(sub),
                                )
                                .await?;
                            off += step;
                            rma_off += step;
                        }
                    }
                    None
                } else if let Some(cap) = opts.skip_oversized_inline {
                    let out = if slice_len > cap || slice_len > zulufs_common::TINY_KV_MAX_BYTES {
                        None
                    } else {
                        Some(pinned.copy_range_to_bytes(start, end).to_vec())
                    };
                    drop(pinned);
                    out
                } else {
                    if slice_len > zulufs_common::TINY_KV_MAX_BYTES {
                        drop(pinned);
                        return Err(ZulufsError::InvalidArgument(format!(
                            "ChunkKvGet inline payload {slice_len} B exceeds TINY_KV_MAX_BYTES ({}) — use rma_window",
                            zulufs_common::TINY_KV_MAX_BYTES
                        )));
                    }
                    let bytes = pinned.copy_range_to_bytes(start, end).to_vec();
                    drop(pinned);
                    Some(bytes)
                };
                Ok(ServedChunkKvItem {
                    hit: true,
                    from_dram: true,
                    byte_len: total_len as u32,
                    xxh3_64_digest: Some(digest),
                    inline_data,
                })
            }
            Tier0RmaGetOutcome::SpillHitPinned {
                buf,
                xxh3_64_digest,
                expires_at_ms: _,
            } => {
                // P1-2: `< 2 MiB` `Fifo4K` NVMe spill hit pushes directly via `PinnedPool` (0 copies)!
                let total_len = buf.len();
                let start = opts.offset as usize;
                if opts.offset > 0 && start >= total_len {
                    return Ok(ServedChunkKvItem::miss());
                }
                if start > total_len {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "ChunkKvGet spill offset {start} exceeds item len {total_len}"
                    )));
                }
                let end = match opts.max_len {
                    Some(m) => start.saturating_add(m as usize).min(total_len),
                    None => total_len,
                };
                let slice_len = end - start;
                let inline_data = if let Some(win) = opts.rma_window {
                    if slice_len > win.len as usize {
                        return Err(ZulufsError::InvalidArgument(format!(
                            "ChunkKvGet spill payload {slice_len} B exceeds rma_window len {} B",
                            win.len
                        )));
                    }
                    if slice_len > 0 {
                        let src = RmaWriteSource::pinned_pool(buf, start, slice_len)?;
                        ctx.rma
                            .rma_write_to_remote(ctx.peer_instance_id, win, 0, src)
                            .await?;
                    }
                    None
                } else if let Some(cap) = opts.skip_oversized_inline {
                    if slice_len > cap || slice_len > zulufs_common::TINY_KV_MAX_BYTES {
                        None
                    } else {
                        Some(buf[start..end].to_vec())
                    }
                } else {
                    if slice_len > zulufs_common::TINY_KV_MAX_BYTES {
                        return Err(ZulufsError::InvalidArgument(format!(
                            "ChunkKvGet inline payload {slice_len} B exceeds TINY_KV_MAX_BYTES ({}) — use rma_window",
                            zulufs_common::TINY_KV_MAX_BYTES
                        )));
                    }
                    Some(buf[start..end].to_vec())
                };
                Ok(ServedChunkKvItem {
                    hit: true,
                    from_dram: false,
                    byte_len: total_len as u32,
                    xxh3_64_digest: Some(xxh3_64_digest),
                    inline_data,
                })
            }
            Tier0RmaGetOutcome::SpillHitBytes {
                data,
                xxh3_64_digest,
                expires_at_ms,
            } => {
                let total_len = data.len();
                let start = opts.offset as usize;
                let end = match opts.max_len {
                    Some(m) => start.saturating_add(m as usize).min(total_len),
                    None => total_len,
                };
                let should_stage = opts.rma_window.is_some()
                    && total_len > zulufs_common::SUBBLOCK_SIZE_BYTES
                    && end < total_len
                    && total_len <= MAX_SPILLED_READ_CACHE_BYTES;
                let staged_data = should_stage.then(|| data.clone());
                let served = self
                    .serve_spill_bytes(ctx, data, xxh3_64_digest, opts)
                    .await?;
                // Stage verified `> 2 MiB` `SpillHit` ONLY after window RMA transfer succeeds
                // AND only if no invalidation occurred on `key`'s generation stripe while
                // awaiting `serve_spill_bytes` (`R2 P1-3`).
                if let Some(cached_bytes) = staged_data {
                    let now_ms = zulufs_common::monotonic_now_ms();
                    let mut cache = self.spill_read_cache.lock();
                    let now = Instant::now();
                    if self.spill_cache_gen[gen_stripe].load(Ordering::Acquire) == gen_before
                        && !zulufs_common::is_ephemeral_expired(expires_at_ms, now_ms)
                    {
                        cache.retain(|_, v| {
                            now.saturating_duration_since(v.last_touch) < STREAM_STAGING_TTL
                                && !zulufs_common::is_ephemeral_expired(v.expires_at_ms, now_ms)
                        });
                        cache.remove(&cache_key);
                        let mut cur_bytes: usize = cache.values().map(|v| v.data.len()).sum();
                        while (cache.len() >= 64
                            || cur_bytes.saturating_add(total_len) > MAX_SPILLED_READ_CACHE_BYTES)
                            && let Some(oldest) = cache
                                .iter()
                                .min_by_key(|(_, v)| v.last_touch)
                                .map(|(k, _)| *k)
                        {
                            if let Some(evicted) = cache.remove(&oldest) {
                                cur_bytes = cur_bytes.saturating_sub(evicted.data.len());
                            }
                        }
                        if cur_bytes.saturating_add(total_len) <= MAX_SPILLED_READ_CACHE_BYTES {
                            cache.insert(
                                cache_key,
                                StagedSpillRead {
                                    data: cached_bytes,
                                    xxh3_64_digest,
                                    expires_at_ms,
                                    last_touch: now,
                                },
                            );
                        }
                    }
                }
                Ok(served)
            }
            Tier0RmaGetOutcome::Miss => {
                self.spill_read_cache.lock().remove(&cache_key);
                Ok(ServedChunkKvItem::miss())
            }
        }
    }

    async fn handle_chunk_kv_get(&self, ctx: &RpcContext, payload: Bytes) -> Result<Bytes> {
        let req: ChunkKvGetReq = zulufs_common::decode_compact(&payload)?;
        let served = self
            .serve_chunk_kv_item(
                ctx,
                req.key,
                ChunkKvServeOpts {
                    rma_window: req.rma_window,
                    offset: req.offset,
                    max_len: req.max_len,
                    skip_oversized_inline: None,
                },
            )
            .await?;
        let resp = ChunkKvGetResp {
            hit: served.hit,
            from_dram: served.from_dram,
            byte_len: served.byte_len,
            inline_data: served.inline_data,
            xxh3_64_digest: served.xxh3_64_digest,
        };
        Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
    }

    async fn handle_chunk_kv_delete(&self, payload: Bytes) -> Result<Bytes> {
        let req: ChunkKvDeleteReq = zulufs_common::decode_compact(&payload)?;
        self.invalidate_spill_read_cache_key(&req.key);
        let _post_invalidate = SpillCacheInvalidateGuard {
            server: self,
            key: req.key,
        };
        let existed = self.dram_ring.delete(&self.target, req.key).await?;
        drop(_post_invalidate);
        let resp = ChunkKvDeleteResp { existed };
        Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
    }

    async fn handle_chunk_kv_batch_get(&self, ctx: &RpcContext, payload: Bytes) -> Result<Bytes> {
        let req: ChunkKvBatchGetReq = zulufs_common::decode_compact(&payload)?;
        if req.items.len() > MAX_CHUNK_KV_BATCH_GET_ITEMS {
            return Err(ZulufsError::InvalidArgument(format!(
                "ChunkKvBatchGet item count {} exceeds maximum {MAX_CHUNK_KV_BATCH_GET_ITEMS}",
                req.items.len()
            )));
        }
        let item_inline_cap = req
            .max_item_len
            .map_or(zulufs_common::TINY_KV_MAX_BYTES, |m| {
                (m as usize).min(zulufs_common::TINY_KV_MAX_BYTES)
            });
        let mut batch_inline_bytes = 0usize;
        let mut items = Vec::with_capacity(req.items.len());
        for item in req.items {
            let remaining_cap = item_inline_cap
                .min(MAX_BATCH_INLINE_CHUNK_KV_BYTES.saturating_sub(batch_inline_bytes));
            let served = self
                .serve_chunk_kv_item(
                    ctx,
                    item.key,
                    ChunkKvServeOpts {
                        rma_window: item.rma_window,
                        offset: 0,
                        max_len: None,
                        skip_oversized_inline: Some(remaining_cap),
                    },
                )
                .await?;
            if let Some(ref data) = served.inline_data {
                batch_inline_bytes = batch_inline_bytes.saturating_add(data.len());
            }
            items.push(ChunkKvBatchGetItemResp {
                hit: served.hit,
                from_dram: served.from_dram,
                byte_len: served.byte_len,
                inline_data: served.inline_data,
            });
        }
        let resp = ChunkKvBatchGetResp { items };
        Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
    }

    async fn handle_storage_list_chunks(&self) -> Result<Bytes> {
        let cfs = self.target.meta_store().cfs();
        let rows = self
            .target
            .kv()
            .scan_prefix(cfs.chunk_meta, crate::engine::meta_store::CHUNK_META_PREFIX)
            .await
            .inspect_err(|e| self.target.inspect_local_io_error(e))?;
        let mut chunks = Vec::with_capacity(rows.len());
        for (k, v) in rows {
            if let Ok((chain_id, chunk_id)) = crate::engine::meta_store::decode_chunk_meta_key(&k)
                && let Ok(meta) = zulufs_common::LocalChunkMeta::decode(&v)
                && (meta.state_flags & CHUNK_STATE_REDIRECTED_TOMBSTONE) == 0
            {
                chunks.push(StorageChunkRecord {
                    chain_id,
                    chunk_id,
                    logical_byte_len: meta.logical_byte_len,
                    truncate_seq: meta.truncate_seq,
                });
            }
        }
        let resp = StorageListChunksResp {
            target_id: self.config.target_id,
            chunks,
        };
        Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
    }
}

struct SpillCacheInvalidateGuard<'a, K: KvEngine> {
    server: &'a StorageRpcServer<K>,
    key: zulufs_common::ChunkKvKey,
}

impl<K: KvEngine> Drop for SpillCacheInvalidateGuard<'_, K> {
    fn drop(&mut self) {
        self.server.invalidate_spill_read_cache_key(&self.key);
    }
}

/// Streams all segments of a [`PinnedReadResp`] directly into `win` via server-initiated RMA
/// (`RmaWriteSource::PinnedPool` -> 0 heap copies!), re-validating the caller's lease before every
/// segment push (`ADR-0012`, `ADR-0015`).
pub(crate) async fn push_pinned_read_to_rma<F>(
    ctx: &RpcContext,
    win: RmaWindowDesc,
    pinned: &PinnedReadResp,
    mut check_lease: F,
) -> Result<()>
where
    F: FnMut() -> Result<()>,
{
    let mut off = 0u32;
    for seg in &pinned.segments {
        check_lease()?;
        match seg {
            PinnedReadSegment::PoolSlice { buf, offset, len } => {
                if *len > 0 {
                    let src = RmaWriteSource::pinned_pool(buf.clone(), *offset, *len)?;
                    ctx.rma
                        .rma_write_to_remote(ctx.peer_instance_id, win, off, src)
                        .await?;
                    off = off.saturating_add(*len as u32);
                }
            }
            PinnedReadSegment::Inline(b) => {
                if !b.is_empty() {
                    ctx.rma
                        .rma_write_to_remote(
                            ctx.peer_instance_id,
                            win,
                            off,
                            RmaWriteSource::Inline(b.clone()),
                        )
                        .await?;
                    off = off.saturating_add(b.len() as u32);
                }
            }
            PinnedReadSegment::ZeroFill { len } => {
                let mut rem = *len;
                while rem > 0 {
                    check_lease()?;
                    let step = rem.min(zulufs_common::SUBBLOCK_SIZE_BYTES);
                    ctx.rma
                        .rma_write_zeros_to_remote(ctx.peer_instance_id, win, off, step as u32)
                        .await?;
                    off = off.saturating_add(step as u32);
                    rem -= step;
                }
            }
        }
    }
    Ok(())
}

fn canonical_ip(ip: std::net::IpAddr) -> std::net::IpAddr {
    match ip {
        std::net::IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => std::net::IpAddr::V4(v4),
            None => std::net::IpAddr::V6(v6),
        },
        v4 => v4,
    }
}

struct ServerHandlerAdapter<K: KvEngine>(Arc<StorageRpcServer<K>>);

async fn call_meta_leader_shared<Req: serde::Serialize, Resp: serde::de::DeserializeOwned>(
    meta_client: &Arc<DualModeTransport>,
    state: &Arc<RwLock<LeaseAndTopology>>,
    meta_endpoints: &[EndpointAddr],
    auth: Option<(ControlAuthRole, TargetId, [u8; 32])>,
    op: RpcOpCode,
    req: &Req,
) -> Result<Resp> {
    let inner_payload = zulufs_common::encode_compact(req)?;
    let req_nonce = zulufs_common::random_auth_nonce();
    let flags = if auth.is_some() {
        WIRE_FLAG_HAS_AUTH_ENVELOPE
    } else {
        0
    };
    let mut candidates = Vec::new();
    if let Some(cached) = state.read().cached_meta_leader.clone() {
        candidates.push(cached);
    }
    for ep in meta_endpoints {
        if !candidates.contains(ep) {
            candidates.push(ep.clone());
        }
    }
    let mut last_err = ZulufsError::TransportClosed("no meta endpoints configured".into());
    let mut followed_redirects: Vec<EndpointAddr> = Vec::with_capacity(meta_endpoints.len());
    for _round in 0..15 {
        let mut retry_immediately = false;
        let mut tried_in_round: Vec<EndpointAddr> = Vec::with_capacity(candidates.len());
        for ep in candidates.clone() {
            tried_in_round.push(ep.clone());
            let hdr =
                WireFrameHeader::new(op as u16, flags, 0, ChainEpoch(0), ChunkVersion::ZERO, 0, 0);
            let hdr_ctx = hdr.auth_context();
            let payload = match auth {
                Some((role, _tid, ref key)) => {
                    Bytes::from(zulufs_common::seal_authenticated_payload_with_nonce(
                        role,
                        key,
                        op as u16,
                        hdr_ctx,
                        current_wall_ms(),
                        req_nonce,
                        &inner_payload,
                    ))
                }
                None => Bytes::copy_from_slice(&inner_payload),
            };
            match meta_client.call_rpc(&ep, hdr, payload).await {
                Ok(bytes) => {
                    let resp: Resp = match auth {
                        Some((ControlAuthRole::TargetNode, self_tid, ref key)) => {
                            let verified = zulufs_common::open_authenticated_response(
                                &bytes, key, op as u16, hdr_ctx, &req_nonce, self_tid,
                            )?;
                            zulufs_common::decode_compact(verified)?
                        }
                        _ => zulufs_common::decode_compact(&bytes)?,
                    };
                    state.write().cached_meta_leader = Some(ep);
                    return Ok(resp);
                }
                Err(ZulufsError::NotLeader {
                    leader_addr: Some(addr),
                    ..
                }) => {
                    let lep = EndpointAddr::from(addr.as_str());
                    let is_configured = meta_endpoints.iter().any(|configured| configured == &lep);
                    let moved_to_other = is_configured && lep != ep;
                    let should_jump = moved_to_other
                        && !tried_in_round.contains(&lep)
                        && !followed_redirects.contains(&lep);
                    if moved_to_other {
                        state.write().cached_meta_leader = Some(lep.clone());
                        if let Some(pos) = candidates.iter().position(|c| c == &lep) {
                            candidates.remove(pos);
                        }
                        candidates.insert(0, lep.clone());
                    }
                    last_err = ZulufsError::NotLeader {
                        group_id: 0,
                        leader_id: None,
                        leader_addr: Some(addr),
                    };
                    if should_jump {
                        followed_redirects.push(lep);
                        retry_immediately = true;
                        break;
                    }
                }
                Err(e @ ZulufsError::NotLeader { .. })
                | Err(e @ ZulufsError::TransportClosed(_))
                | Err(e @ ZulufsError::Io(_)) => {
                    last_err = e;
                }
                Err(other) => return Err(other),
            }
        }
        if !retry_immediately {
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    }
    Err(last_err)
}

impl<K: KvEngine> RpcHandler for ServerHandlerAdapter<K> {
    fn handle_rpc(
        &self,
        ctx: RpcContext,
        payload: Bytes,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
        Box::pin(async move { self.0.handle_rpc_inner(ctx, payload).await })
    }
}

struct ServerEpochChecker<K: KvEngine>(Arc<StorageRpcServer<K>>);

impl<K: KvEngine> PrePayloadEpochChecker for ServerEpochChecker<K> {
    fn check_header(
        &self,
        header: &WireFrameHeader,
    ) -> Pin<Box<dyn Future<Output = PrePayloadEpochResult> + Send + '_>> {
        let Some(chain_id) = header.chain_id() else {
            return Box::pin(async { PrePayloadEpochResult::Valid });
        };
        let req_epoch = header.chain_epoch();
        let is_read = header.is_read_compat_epoch();
        let verdict = {
            let st = self.0.state.read();
            let fenced_opt = st.retired_chain_epochs.get(&chain_id).copied();
            match st.chain_table.chains.get(&chain_id) {
                None => PrePayloadEpochResult::RefreshNeeded(chain_id),
                Some(entry) => {
                    if let Some(fenced_ep) = fenced_opt
                        && req_epoch <= fenced_ep
                    {
                        PrePayloadEpochResult::RejectStale {
                            expected: ChainEpoch(
                                fenced_ep.0.max(entry.chain_epoch.0).saturating_add(1),
                            ),
                            actual: req_epoch,
                        }
                    } else if req_epoch > entry.chain_epoch {
                        PrePayloadEpochResult::RefreshNeeded(chain_id)
                    } else if is_read {
                        let min_ep = st
                            .serving_since
                            .get(&chain_id)
                            .copied()
                            .unwrap_or(entry.chain_epoch);
                        if !entry.members.contains(&self.0.config.target_id) || req_epoch < min_ep {
                            PrePayloadEpochResult::RejectStale {
                                expected: entry.chain_epoch,
                                actual: req_epoch,
                            }
                        } else {
                            PrePayloadEpochResult::Valid
                        }
                    } else if req_epoch < entry.chain_epoch
                        || (!entry.members.contains(&self.0.config.target_id)
                            && entry.tail_learner != Some(self.0.config.target_id))
                    {
                        PrePayloadEpochResult::RejectStale {
                            expected: entry.chain_epoch,
                            actual: req_epoch,
                        }
                    } else {
                        PrePayloadEpochResult::Valid
                    }
                }
            }
        };
        Box::pin(async move { verdict })
    }

    fn trigger_refresh(
        &self,
        _chain_id: ChainId,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async move { self.0.refresh_chain_table().await })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StorageTargetConfig;
    use crate::worker::TruncateChunkReq;
    use zulufs_common::{ChainEntry, InodeId, RackId, TargetInfo, TargetState, WireWriteChecksums};
    use zulufs_io::IoDriver;
    use zulufs_kv::MemoryEngine;

    #[tokio::test]
    async fn storage_rpc_server_enforces_initial_boot_lease_and_replica_admin_epochs() {
        let td = tempfile::tempdir().unwrap();
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
        tcfg.target_id = TargetId(2);
        tcfg.virtual_slices = 2;
        tcfg.workers = 1;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        let target = Arc::new(
            StorageTarget::open_with_kv(
                tcfg,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );
        let srv = StorageRpcServer::start_with_dram_ring(
            StorageRpcServerConfig {
                target_id: TargetId(2),
                host_id: HostId(2),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: Vec::new(),
                boot_instance_id: 77,
                heartbeat_interval: Duration::from_secs(1),
            },
            target,
            Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
        )
        .await
        .unwrap();

        let client = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
        let chunk_id = ChunkId::new(InodeId::new(zulufs_common::HomeShardId(0), 10).unwrap(), 0);

        // 1. Before any lease is granted, `StorageReadChunk` MUST fail with `TargetLeaseExpired`!
        let rd_req = StorageReadChunkReq {
            chain_id: ChainId(1),
            chain_epoch: ChainEpoch(1),
            chunk_id,
            offset: 0,
            len: 64,
            min_valid_truncate_seq: 0,
            rma_window: None,
        };
        let hdr = WireFrameHeader::new(
            RpcOpCode::StorageReadChunk as u16,
            0,
            0,
            ChainEpoch(1),
            ChunkVersion::ZERO,
            0,
            0,
        );
        let err = client
            .call_rpc(
                srv.endpoint(),
                hdr,
                Bytes::from(zulufs_common::encode_compact(&rd_req).unwrap()),
            )
            .await
            .expect_err("initial boot read must reject with TargetLeaseExpired");
        assert!(matches!(err, ZulufsError::TargetLeaseExpired { .. }));

        // 2. Install a 3-member chain [T1 (Head), T2 (Mid), T3 (Tail)] at epoch 3.
        let mut ct = ChainTable {
            table_epoch: 3,
            ..ChainTable::default()
        };
        for tid in 1..=3u32 {
            ct.targets.insert(
                TargetId(tid),
                TargetInfo {
                    target_id: TargetId(tid),
                    host_id: HostId(tid),
                    rack_id: RackId(0),
                    endpoint: srv.endpoint().as_str().to_owned(),
                    state: TargetState::HealthyActive,
                    capacity_bytes: 1_000_000,
                    free_bytes: 900_000,
                    boot_instance_id: 77,
                },
            );
        }
        ct.chains.insert(
            ChainId(1),
            ChainEntry {
                chain_id: ChainId(1),
                chain_epoch: ChainEpoch(3),
                members: vec![TargetId(1), TargetId(2), TargetId(3)],
                tail_learner: None,
                read_only_degraded: false,
                last_serving: vec![TargetId(1), TargetId(2), TargetId(3)],
            },
        );
        srv.set_test_lease_and_table(ct);

        // 3. Mid replica (TargetId(2)) rejects Head-only writes, accepts replica-admin tombstone at epoch 3,
        //    and rejects stale epoch 2 on Delete/Truncate/Tombstone!
        let stale_del = StorageDeleteChunkReq {
            chain_id: ChainId(1),
            chain_epoch: ChainEpoch(2),
            chunk_id,
            cutoff_truncate_seq: None,
        };
        let err = client
            .call_rpc(
                srv.endpoint(),
                WireFrameHeader::new(
                    RpcOpCode::StorageDeleteChunk as u16,
                    0,
                    0,
                    ChainEpoch(2),
                    ChunkVersion::ZERO,
                    0,
                    0,
                ),
                Bytes::from(zulufs_common::encode_compact(&stale_del).unwrap()),
            )
            .await
            .expect_err("stale StorageDeleteChunk must fail");
        assert!(matches!(err, ZulufsError::StaleChainEpoch { .. }));

        let ok_tomb = StorageTombstoneRedirectedReq {
            chain_id: ChainId(1),
            chain_epoch: ChainEpoch(3),
            chunk_id,
            new_chain_id: ChainId(2),
            freeze_only: false,
        };
        client
            .call_rpc(
                srv.endpoint(),
                WireFrameHeader::new(
                    RpcOpCode::StorageTombstoneRedirected as u16,
                    0,
                    0,
                    ChainEpoch(3),
                    ChunkVersion::ZERO,
                    0,
                    0,
                ),
                Bytes::from(zulufs_common::encode_compact(&ok_tomb).unwrap()),
            )
            .await
            .expect("Mid replica must accept StorageTombstoneRedirected at active epoch");

        // 4. Mid replica (TargetId(2)) rejects direct `StorageDeleteChunk` with `StaleChainEpoch`
        //    (`P1-3`: delete must enter via chain `Head`), while conditional delete directly on
        //    the target preserves live `RedirectedTombstone` (`ChunkRedirectedRefreshMeta`)!
        let cond_del = StorageDeleteChunkReq {
            chain_id: ChainId(1),
            chain_epoch: ChainEpoch(3),
            chunk_id,
            cutoff_truncate_seq: Some(5),
        };
        let mid_del_err = client
            .call_rpc(
                srv.endpoint(),
                WireFrameHeader::new(
                    RpcOpCode::StorageDeleteChunk as u16,
                    0,
                    0,
                    ChainEpoch(3),
                    ChunkVersion::ZERO,
                    0,
                    0,
                ),
                Bytes::from(zulufs_common::encode_compact(&cond_del).unwrap()),
            )
            .await
            .expect_err("non-Head StorageDeleteChunk must be rejected with StaleChainEpoch");
        assert!(matches!(mid_del_err, ZulufsError::StaleChainEpoch { .. }));
        let cond_err = srv
            .target()
            .delete_chunk_if_seq_lt_scoped(ChainId(1), chunk_id, Some(5))
            .await
            .expect_err("conditional delete must preserve live RedirectedTombstone");
        assert!(matches!(
            cond_err,
            ZulufsError::ChunkRedirectedRefreshMeta { .. }
        ));

        // 5. `ReadOnlyDegraded` Head rejects writes with `NoSpaceSoftWatermark`, while stale epoch
        //    takes precedence (`StaleChainEpoch`), and `CHUNK_STATE_WRITE_FROZEN` rejects `truncate_chunk`!
        let mut ct_deg = ChainTable {
            table_epoch: 4,
            ..ChainTable::default()
        };
        for tid in 1..=3u32 {
            ct_deg.targets.insert(
                TargetId(tid),
                TargetInfo {
                    target_id: TargetId(tid),
                    host_id: HostId(tid),
                    rack_id: RackId(0),
                    endpoint: srv.endpoint().as_str().to_owned(),
                    state: TargetState::HealthyActive,
                    capacity_bytes: 1_000_000,
                    free_bytes: 900_000,
                    boot_instance_id: 77,
                },
            );
        }
        ct_deg.chains.insert(
            ChainId(1),
            ChainEntry {
                chain_id: ChainId(1),
                chain_epoch: ChainEpoch(4),
                members: vec![TargetId(2), TargetId(1), TargetId(3)],
                tail_learner: None,
                read_only_degraded: true,
                last_serving: vec![TargetId(2), TargetId(1), TargetId(3)],
            },
        );
        srv.set_test_lease_and_table(ct_deg);

        let chunk2 = ChunkId::new(InodeId::new(zulufs_common::HomeShardId(0), 11).unwrap(), 0);
        // Freeze chunk2 with `freeze_only = true` -> `truncate_chunk` MUST reject with ChunkRedirectedRefreshMeta!
        srv.target()
            .tombstone_redirected_chunk(chunk2, ChainId(2), true)
            .await
            .unwrap();
        let trunc_frozen = srv
            .target()
            .truncate_chunk(TruncateChunkReq {
                chunk_id: chunk2,
                new_len: 0,
                truncate_seq: 1,
            })
            .await
            .expect_err("truncate_chunk must reject CHUNK_STATE_WRITE_FROZEN");
        assert!(matches!(
            trunc_frozen,
            ZulufsError::ChunkRedirectedRefreshMeta { .. }
        ));

        let payload_bytes = b"hello-degraded".to_vec();
        let cs = WriteChecksums::compute(0, &payload_bytes);
        let wreq_deg = StorageWriteChunkReq {
            chain_id: ChainId(1),
            chain_epoch: ChainEpoch(4),
            chunk_id: chunk2,
            offset: 0,
            len: payload_bytes.len() as u32,
            truncate_seq: 0,
            min_valid_truncate_seq: 0,
            commit_immediately: true,
            stream_id: 0,
            stream_base_offset: None,
            checksums: WireWriteChecksums {
                head_edge_crc32c: cs.head_edge_crc32c,
                interior_block_crc32c: cs.interior_block_crc32c,
                tail_edge_crc32c: cs.tail_edge_crc32c,
            },
            inline_data: Some(payload_bytes),
            rma_window: None,
        };
        let deg_err = client
            .call_rpc(
                srv.endpoint(),
                WireFrameHeader::new(
                    RpcOpCode::StorageWriteChunk as u16,
                    zulufs_common::WIRE_FLAG_MUTATING,
                    0,
                    ChainEpoch(4),
                    ChunkVersion::ZERO,
                    0,
                    0,
                ),
                Bytes::from(zulufs_common::encode_compact(&wreq_deg).unwrap()),
            )
            .await
            .expect_err("ReadOnlyDegraded Head write must return NoSpaceSoftWatermark");
        assert!(matches!(deg_err, ZulufsError::NoSpaceSoftWatermark { .. }));

        srv.shutdown();
    }

    struct MockTailHandler {
        delay_ms: AtomicU64,
        inject_fatal_kv_eio: std::sync::atomic::AtomicBool,
    }

    impl RpcHandler for MockTailHandler {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            payload: Bytes,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
            Box::pin(async move {
                let op = RpcOpCode::from_u16(ctx.header.op_code)
                    .ok_or_else(|| ZulufsError::InvalidArgument("unknown op".into()))?;
                match op {
                    RpcOpCode::CraqForwardWrite => {
                        let d = self.delay_ms.load(Ordering::Acquire);
                        if d > 0 {
                            tokio::time::sleep(Duration::from_millis(d)).await;
                        }
                        if self.inject_fatal_kv_eio.load(Ordering::Acquire) {
                            return Err(ZulufsError::Kv("IO error: Input/output error".into()));
                        }
                        let req: zulufs_common::CraqForwardWriteReq =
                            zulufs_common::decode_compact(&payload)?;
                        let resp = zulufs_common::CraqForwardWriteResp {
                            chunk_id: req.chunk_id,
                            committed_version: req.assigned_version,
                            clean_subblock_mask: 1,
                            tier: zulufs_common::SlotTier::TinyKv,
                            logical_byte_len: req.len,
                            committed: true,
                        };
                        Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
                    }
                    RpcOpCode::CraqSplicePendingDirty => {
                        let req: zulufs_common::CraqSplicePendingDirtyReq =
                            zulufs_common::decode_compact(&payload)?;
                        let resp = zulufs_common::CraqSplicePendingDirtyResp {
                            chain_epoch: req.chain_epoch,
                            entries: Vec::new(),
                        };
                        Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
                    }
                    RpcOpCode::CraqCommitClean => Ok(Bytes::new()),
                    other => Err(ZulufsError::InvalidArgument(format!(
                        "unexpected MockTail op {other:?}"
                    ))),
                }
            })
        }
    }

    #[tokio::test]
    async fn downstream_fatal_kv_error_does_not_self_fence_upstream_and_slow_peer_does_not_inflate_local_p99()
     {
        let td1 = tempfile::tempdir().unwrap();
        let td2 = tempfile::tempdir().unwrap();
        let mut cfg1 = StorageTargetConfig::miniaturized_for_test(td1.path());
        cfg1.target_id = TargetId(1);
        cfg1.virtual_slices = 2;
        cfg1.workers = 1;
        cfg1.direct_io = false;
        cfg1.sync_wal = false;
        cfg1.sync_data_on_write = false;

        let mut cfg2 = StorageTargetConfig::miniaturized_for_test(td2.path());
        cfg2.target_id = TargetId(2);
        cfg2.virtual_slices = 2;
        cfg2.workers = 1;
        cfg2.direct_io = false;
        cfg2.sync_wal = false;
        cfg2.sync_data_on_write = false;

        let target1 = Arc::new(
            StorageTarget::open_with_kv(
                cfg1,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );
        let target2 = Arc::new(
            StorageTarget::open_with_kv(
                cfg2,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );

        let auto_cfg = StorageAutonomyConfig {
            enabled: true,
            ..StorageAutonomyConfig::default()
        };
        let srv1 = StorageRpcServer::start_with_autonomy(
            StorageRpcServerConfig {
                target_id: TargetId(1),
                host_id: HostId(1),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: Vec::new(),
                boot_instance_id: 11,
                heartbeat_interval: Duration::from_secs(60),
            },
            target1,
            Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
            auto_cfg.clone(),
        )
        .await
        .unwrap();
        let srv2 = StorageRpcServer::start_with_autonomy(
            StorageRpcServerConfig {
                target_id: TargetId(2),
                host_id: HostId(2),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: Vec::new(),
                boot_instance_id: 22,
                heartbeat_interval: Duration::from_secs(60),
            },
            target2,
            Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
            auto_cfg,
        )
        .await
        .unwrap();

        let mock_tail = Arc::new(MockTailHandler {
            delay_ms: AtomicU64::new(180),
            inject_fatal_kv_eio: std::sync::atomic::AtomicBool::new(false),
        });
        let tail_tcp = TcpTransport::new();
        let tail_handler: Arc<dyn RpcHandler> = mock_tail.clone();
        let tail_ep = tail_tcp
            .bind_and_serve("127.0.0.1:0", tail_handler, None)
            .await
            .unwrap();

        let mut ct = ChainTable {
            table_epoch: 1,
            ..ChainTable::default()
        };
        for (tid, ep, boot) in [
            (1u32, srv1.endpoint().as_str(), 11u64),
            (2, srv2.endpoint().as_str(), 22),
            (3, tail_ep.as_str(), 33),
        ] {
            ct.targets.insert(
                TargetId(tid),
                TargetInfo {
                    target_id: TargetId(tid),
                    host_id: HostId(tid),
                    rack_id: RackId(tid as u16),
                    endpoint: ep.to_owned(),
                    state: TargetState::HealthyActive,
                    capacity_bytes: 1_000_000_000,
                    free_bytes: 900_000_000,
                    boot_instance_id: boot,
                },
            );
        }
        ct.chains.insert(
            ChainId(1),
            ChainEntry {
                chain_id: ChainId(1),
                chain_epoch: ChainEpoch(1),
                members: vec![TargetId(1), TargetId(2), TargetId(3)],
                tail_learner: None,
                read_only_degraded: false,
                last_serving: vec![TargetId(1), TargetId(2), TargetId(3)],
            },
        );
        srv1.set_test_lease_and_table(ct.clone());
        srv2.set_test_lease_and_table(ct);

        let client = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
        let chunk1 = ChunkId::new(InodeId::new(zulufs_common::HomeShardId(0), 21).unwrap(), 0);
        let payload1 = b"perseus-local-latency-only".to_vec();
        let cs1 = WriteChecksums::compute(0, &payload1);
        let wreq1 = StorageWriteChunkReq {
            chain_id: ChainId(1),
            chain_epoch: ChainEpoch(1),
            chunk_id: chunk1,
            offset: 0,
            len: payload1.len() as u32,
            truncate_seq: 0,
            min_valid_truncate_seq: 0,
            commit_immediately: true,
            stream_id: 0,
            stream_base_offset: None,
            checksums: WireWriteChecksums {
                head_edge_crc32c: cs1.head_edge_crc32c,
                interior_block_crc32c: cs1.interior_block_crc32c,
                tail_edge_crc32c: cs1.tail_edge_crc32c,
            },
            inline_data: Some(payload1),
            rma_window: None,
        };

        // 1. Finding #5: Even when downstream Tail sleeps `180 ms`, Head (`T1`) and Mid (`T2`)
        //    record ONLY their own local `StorageTarget` latency (`<< 80 ms`), never the `180 ms`
        //    whole-RPC network/peer forwarding time!
        client
            .call_rpc(
                srv1.endpoint(),
                WireFrameHeader::new(
                    RpcOpCode::StorageWriteChunk as u16,
                    zulufs_common::WIRE_FLAG_MUTATING,
                    1,
                    ChainEpoch(1),
                    ChunkVersion::ZERO,
                    0,
                    0,
                ),
                Bytes::from(zulufs_common::encode_compact(&wreq1).unwrap()),
            )
            .await
            .expect("write with 180ms downstream Tail delay should succeed");
        let (t1_p99_us, _) = srv1.autonomy().sample_p99_and_qd();
        let (t2_p99_us, _) = srv2.autonomy().sample_p99_and_qd();
        assert!(t1_p99_us > 0, "Head local storage latency must be sampled");
        assert!(
            t1_p99_us < 80_000,
            "Head p99_local_us ({t1_p99_us} us) must NOT include 180ms downstream CRAQ hop latency"
        );
        assert!(
            t2_p99_us > 0 && t2_p99_us < 80_000,
            "Mid p99_local_us ({t2_p99_us} us) must NOT include 180ms downstream CRAQ hop latency"
        );

        // 2. Finding #1: Inject `WireRpcError::Kv("IO error: Input/output error")` on downstream
        //    Tail `T3`. The error propagates back through `T2` and `T1`, yet NEITHER `T1` nor `T2`
        //    may self-fence!
        mock_tail.delay_ms.store(0, Ordering::Release);
        mock_tail.inject_fatal_kv_eio.store(true, Ordering::Release);
        let chunk2 = ChunkId::new(InodeId::new(zulufs_common::HomeShardId(0), 22).unwrap(), 0);
        let payload2 = b"downstream-tail-eio".to_vec();
        let cs2 = WriteChecksums::compute(0, &payload2);
        let wreq2 = StorageWriteChunkReq {
            chunk_id: chunk2,
            len: payload2.len() as u32,
            checksums: WireWriteChecksums {
                head_edge_crc32c: cs2.head_edge_crc32c,
                interior_block_crc32c: cs2.interior_block_crc32c,
                tail_edge_crc32c: cs2.tail_edge_crc32c,
            },
            inline_data: Some(payload2),
            ..wreq1
        };
        let remote_err = client
            .call_rpc(
                srv1.endpoint(),
                WireFrameHeader::new(
                    RpcOpCode::StorageWriteChunk as u16,
                    zulufs_common::WIRE_FLAG_MUTATING,
                    2,
                    ChainEpoch(1),
                    ChunkVersion::ZERO,
                    0,
                    0,
                ),
                Bytes::from(zulufs_common::encode_compact(&wreq2).unwrap()),
            )
            .await
            .expect_err("downstream Tail EIO must fail the write");
        assert!(
            remote_err.to_string().contains("Input/output error"),
            "unexpected error: {remote_err}"
        );
        assert!(
            !srv1.autonomy().is_fenced_for_fatal_io() && srv1.is_locally_readable(),
            "healthy Head T1 must NEVER self-fence on a downstream Tail Kv EIO!"
        );
        assert!(
            !srv2.autonomy().is_fenced_for_fatal_io() && srv2.is_locally_readable(),
            "healthy Mid T2 must NEVER self-fence on a downstream Tail Kv EIO!"
        );

        // 3. Conversely, a genuine local `StorageTarget` fatal media/KV error on `T2` DOES
        //    immediately self-fence `T2` and revoke its local `TargetLeaseAnchor`!
        srv2.target().inspect_local_io_error(&ZulufsError::Kv(
            "IO error: local WAL Input/output error".into(),
        ));
        assert!(srv2.autonomy().is_fenced_for_fatal_io());
        assert!(!srv2.is_locally_readable());

        srv1.shutdown();
        srv2.shutdown();
    }

    struct MockMetaFatalIoCollector {
        reported: Arc<Mutex<Option<ReportFatalIoReq>>>,
        notify: Arc<tokio::sync::Notify>,
        target_keys: Arc<Mutex<HashMap<TargetId, [u8; 32]>>>,
    }

    impl RpcHandler for MockMetaFatalIoCollector {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            payload: Bytes,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
            let reported = Arc::clone(&self.reported);
            let notify = Arc::clone(&self.notify);
            let target_keys = Arc::clone(&self.target_keys);
            Box::pin(async move {
                let op = RpcOpCode::from_u16(ctx.header.op_code)
                    .ok_or_else(|| ZulufsError::InvalidArgument("unknown op".into()))?;
                if (ctx.header.flags & WIRE_FLAG_HAS_AUTH_ENVELOPE) == 0
                    || payload.len() < zulufs_common::CONTROL_AUTH_ENVELOPE_LEN
                {
                    return Err(ZulufsError::PermissionDenied(
                        "expected control-plane auth envelope".into(),
                    ));
                }
                let req_nonce: [u8; 16] = payload[9..25].try_into().expect("16 bytes");
                let inner = &payload[zulufs_common::CONTROL_AUTH_ENVELOPE_LEN..];
                let seal_with_key = |key: &[u8; 32], tid: TargetId, raw: Vec<u8>| {
                    Bytes::from(zulufs_common::seal_authenticated_response(
                        key,
                        ctx.header.op_code,
                        ctx.header.auth_context(),
                        &req_nonce,
                        tid,
                        &raw,
                    ))
                };
                match op {
                    RpcOpCode::PlacementRegisterTarget => {
                        let req: RegisterTargetReq = zulufs_common::decode_compact(inner)?;
                        let key = zulufs_common::derive_target_node_key(
                            &default_node_auth_secret(),
                            req.target_id,
                            req.host_id,
                            req.rack_id,
                            &req.endpoint,
                        );
                        target_keys.lock().insert(req.target_id, key);
                        let resp = RegisterTargetResp {
                            chain_table: ChainTable::default(),
                            active_alloc_view_id: 0,
                        };
                        Ok(seal_with_key(
                            &key,
                            req.target_id,
                            zulufs_common::encode_compact(&resp)?,
                        ))
                    }
                    RpcOpCode::PlacementTargetHeartbeat => {
                        let req: TargetHeartbeatReq = zulufs_common::decode_compact(inner)?;
                        let key = *target_keys.lock().get(&req.target_id).ok_or_else(|| {
                            ZulufsError::EntryNotFound("unregistered mock target".into())
                        })?;
                        let resp = TargetHeartbeatResp {
                            heartbeat_seq: req.heartbeat_seq,
                            chain_table: ChainTable::default(),
                            active_alloc_view_id: 0,
                            lease_renewed: true,
                            coordinator_grace_ms: 1500,
                        };
                        Ok(seal_with_key(
                            &key,
                            req.target_id,
                            zulufs_common::encode_compact(&resp)?,
                        ))
                    }
                    RpcOpCode::PlacementGetWriteCapKey => {
                        let req: zulufs_common::GetWriteCapKeyReq =
                            zulufs_common::decode_compact(inner)?;
                        let key = *target_keys.lock().get(&req.target_id).ok_or_else(|| {
                            ZulufsError::EntryNotFound("unregistered mock target".into())
                        })?;
                        let cap_key = zulufs_common::derive_write_cap_verifying_key(
                            &default_node_auth_secret(),
                        );
                        let resp = zulufs_common::GetWriteCapKeyResp {
                            masked_write_cap_key: mask_write_cap_key_for_target(
                                &key,
                                &req.mask_nonce,
                                &cap_key,
                            ),
                        };
                        Ok(seal_with_key(
                            &key,
                            req.target_id,
                            zulufs_common::encode_compact(&resp)?,
                        ))
                    }
                    RpcOpCode::PlacementGetPeerAuthKey => {
                        let req: GetPeerAuthKeyReq = zulufs_common::decode_compact(inner)?;
                        let (key, peer_verifying_keys) = {
                            let map = target_keys.lock();
                            let key = *map.get(&req.target_id).ok_or_else(|| {
                                ZulufsError::EntryNotFound("unregistered mock target".into())
                            })?;
                            let pks = map
                                .iter()
                                .map(|(&tid, tk)| {
                                    (tid, zulufs_common::derive_target_peer_verifying_key(tk))
                                })
                                .collect();
                            (key, pks)
                        };
                        let peer_key = zulufs_common::derive_meta_storage_verifying_key(
                            &default_node_auth_secret(),
                        );
                        let resp = GetPeerAuthKeyResp {
                            masked_storage_peer_key: mask_storage_peer_key_for_target(
                                &key,
                                &req.mask_nonce,
                                &peer_key,
                            ),
                            shard_cap_epochs: Vec::new(),
                            peer_verifying_keys,
                            inode_min_cap_gens: Vec::new(),
                        };
                        Ok(seal_with_key(
                            &key,
                            req.target_id,
                            zulufs_common::encode_compact(&resp)?,
                        ))
                    }
                    RpcOpCode::PlacementReportFatalIo => {
                        let req: ReportFatalIoReq = zulufs_common::decode_compact(inner)?;
                        let key = *target_keys.lock().get(&req.target_id).ok_or_else(|| {
                            ZulufsError::EntryNotFound("unregistered mock target".into())
                        })?;
                        *reported.lock() = Some(req.clone());
                        notify.notify_one();
                        let resp = ReportFatalIoResp {
                            fenced: true,
                            chain_table: ChainTable::default(),
                            active_alloc_view_id: 0,
                        };
                        Ok(seal_with_key(
                            &key,
                            req.target_id,
                            zulufs_common::encode_compact(&resp)?,
                        ))
                    }
                    RpcOpCode::PlacementReportHealthAndWitness => {
                        let req: ReportHealthAndWitnessReq = zulufs_common::decode_compact(inner)?;
                        let key =
                            *target_keys
                                .lock()
                                .get(&req.reporter_target_id)
                                .ok_or_else(|| {
                                    ZulufsError::EntryNotFound("unregistered mock target".into())
                                })?;
                        let resp = ReportHealthAndWitnessResp {
                            chain_table: ChainTable::default(),
                            active_alloc_view_id: 0,
                        };
                        Ok(seal_with_key(
                            &key,
                            req.reporter_target_id,
                            zulufs_common::encode_compact(&resp)?,
                        ))
                    }
                    RpcOpCode::PlacementPollHealingTasks => {
                        let req: zulufs_common::PollHealingTasksReq =
                            zulufs_common::decode_compact(inner)?;
                        let key = *target_keys.lock().get(&req.target_id).ok_or_else(|| {
                            ZulufsError::EntryNotFound("unregistered mock target".into())
                        })?;
                        let resp = zulufs_common::PollHealingTasksResp {
                            tasks: Vec::new(),
                            chain_table: ChainTable::default(),
                            active_alloc_view_id: 0,
                        };
                        Ok(seal_with_key(
                            &key,
                            req.target_id,
                            zulufs_common::encode_compact(&resp)?,
                        ))
                    }
                    other => Err(ZulufsError::InvalidArgument(format!(
                        "unexpected MockMeta op {other:?}"
                    ))),
                }
            })
        }
    }

    #[tokio::test]
    async fn fatal_io_latch_retains_wakeup_permit_before_waiter_polls_and_delivers_report() {
        const EIO_CODE: i32 = 5;
        // 1. Direct race regression (Finding #4): calling `latch_fatal_io` BEFORE `notified()` is
        //    even created/polled MUST retain a stored wakeup permit via `notify_one()`.
        let (autonomy, _rx) = StorageAutonomyState::new(StorageAutonomyConfig::default());
        assert!(autonomy.latch_fatal_io(EIO_CODE, "pre-poll fatal EIO".into()));
        tokio::time::timeout(
            Duration::from_millis(100),
            autonomy.fatal_io_notified_for_test(),
        )
        .await
        .expect("fatal_io_notify must retain wakeup permit when latched before waiter polls");

        // 2. End-to-end reporter wakeup with long periodic intervals (`60s`) so only the immediate
        //    `fatal_io_notify` wakeup can deliver `PlacementReportFatalIo`.
        let reported = Arc::new(Mutex::new(None));
        let got_report = Arc::new(tokio::sync::Notify::new());
        let meta_tcp = TcpTransport::new();
        let meta_handler: Arc<dyn RpcHandler> = Arc::new(MockMetaFatalIoCollector {
            reported: Arc::clone(&reported),
            notify: Arc::clone(&got_report),
            target_keys: Arc::new(Mutex::new(HashMap::new())),
        });
        let meta_ep = meta_tcp
            .bind_and_serve("127.0.0.1:0", meta_handler, None)
            .await
            .unwrap();

        let td = tempfile::tempdir().unwrap();
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
        tcfg.target_id = TargetId(7);
        tcfg.virtual_slices = 2;
        tcfg.workers = 1;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        let target = Arc::new(
            StorageTarget::open_with_kv(
                tcfg,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );
        let srv = StorageRpcServer::start_with_autonomy(
            StorageRpcServerConfig {
                target_id: TargetId(7),
                host_id: HostId(7),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: vec![meta_ep],
                boot_instance_id: 707,
                heartbeat_interval: Duration::from_secs(60),
            },
            target,
            Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
            StorageAutonomyConfig {
                enabled: true,
                healing_poll_interval: Duration::from_secs(60),
                health_report_interval: Duration::from_secs(60),
                scrubber_interval: Duration::from_secs(60),
                maintenance_interval: Duration::from_secs(60),
                ..StorageAutonomyConfig::default()
            },
        )
        .await
        .unwrap();

        let mut waiter = std::pin::pin!(got_report.notified());
        waiter.as_mut().enable();
        assert!(srv.notify_fatal_media_io(EIO_CODE, "early EIO wakeup"));
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("ReportFatalIo must arrive within < 1 s via retained fatal_io_notify");
        let req = reported.lock().clone().expect("captured ReportFatalIoReq");
        assert_eq!(req.target_id, TargetId(7));
        assert_eq!(req.errno_code, EIO_CODE);
        assert_eq!(req.reason, "early EIO wakeup");

        srv.shutdown();
    }

    #[tokio::test]
    async fn perseus_latency_samples_expire_and_never_re_report_historical_p99_without_fresh_completions()
     {
        let kv = MemoryEngine::new();
        let (autonomy, _rx) = StorageAutonomyState::new(StorageAutonomyConfig {
            health_report_interval: Duration::from_millis(60),
            ..StorageAutonomyConfig::default()
        });

        // 1. Record a brief slow local I/O burst (`420_000 us`): first report consumes it once.
        autonomy.record_io_sample(420_000);
        let (first_p99, first_qd) = autonomy.take_fresh_p99_and_qd();
        assert_eq!(first_p99, 420_000);
        assert!(first_qd >= 1);

        // 2. While a foreground RPC remains outstanding (e.g. waiting on client RMA or downstream
        //    CRAQ acknowledgements) with ZERO new local I/O completions, subsequent health reports
        //    MUST NOT re-report the historical `420_000 us` burst!
        let _outstanding_rpc = ForegroundIoScope::enter(&autonomy, &kv, true);
        let (second_p99, second_qd) = autonomy.take_fresh_p99_and_qd();
        assert_eq!(
            (second_p99, second_qd),
            (0, 0),
            "historical local P99 must not be re-reported when no fresh local completions occurred"
        );

        // 3. Once the time-bounded window (`2 * 60 ms = 120 ms`) elapses, read-only `sample_p99_and_qd`
        //    also expires the stale sample back to `0`.
        tokio::time::sleep(Duration::from_millis(160)).await;
        let (expired_p99, live_qd) = autonomy.sample_p99_and_qd();
        assert_eq!(expired_p99, 0, "expired latency sample must age out to 0");
        assert_eq!(live_qd, 1);
    }

    #[tokio::test]
    async fn deferred_retired_chain_purge_returns_none_until_min_safe_epoch_is_reached() {
        let td = tempfile::tempdir().unwrap();
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
        tcfg.target_id = TargetId(3);
        tcfg.virtual_slices = 2;
        tcfg.workers = 1;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        let target = Arc::new(
            StorageTarget::open_with_kv(
                tcfg,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );
        let srv = StorageRpcServer::start(
            StorageRpcServerConfig {
                target_id: TargetId(3),
                host_id: HostId(3),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: Vec::new(),
                boot_instance_id: 303,
                heartbeat_interval: Duration::from_secs(60),
            },
            target,
        )
        .await
        .unwrap();

        let chunk = ChunkId::new(InodeId::new(zulufs_common::HomeShardId(0), 55).unwrap(), 0);
        let _ = srv
            .target()
            .install_full_chunk_snapshot_scoped(
                ChainId(1),
                chunk,
                ChunkVersion::new(ChainEpoch(1), zulufs_common::SliceSeq(1)),
                0,
                b"retired-bytes",
                HopChannel::AdminBg,
            )
            .await
            .unwrap();

        let mut ct = ChainTable {
            table_epoch: 5,
            ..ChainTable::default()
        };
        ct.chains.insert(
            ChainId(1),
            ChainEntry {
                chain_id: ChainId(1),
                chain_epoch: ChainEpoch(2),
                members: vec![TargetId(1), TargetId(2), TargetId(4)],
                tail_learner: None,
                read_only_degraded: false,
                last_serving: vec![TargetId(1), TargetId(2), TargetId(4)],
            },
        );
        srv.set_test_lease_and_table(ct.clone());

        // When local `table_epoch` (5) trails `min_safe_table_epoch` (10), purge MUST return
        // `Ok(None)` and leave `last_4a_seq` intact so `completed_purges` never falsely ACKs an
        // unexecuted purge.
        srv.set_last_4a_seq(ChainId(1), 42);
        assert_eq!(
            srv.purge_retired_chain_chunks_cancellable(ChainId(1), 10, None)
                .await
                .unwrap(),
            None
        );
        assert_eq!(srv.get_last_4a_seq(ChainId(1)), 42);
        assert_eq!(
            srv.target()
                .meta_store()
                .scan_chain_chunk_metas(&**srv.target().kv(), ChainId(1))
                .await
                .unwrap()
                .len(),
            1
        );

        // Once `table_epoch` reaches `10`, the sweep executes, resets `last_4a_seq` to 0, and
        // returns `Ok(Some(1))`!
        ct.table_epoch = 10;
        srv.set_test_lease_and_table(ct);
        assert_eq!(
            srv.purge_retired_chain_chunks_cancellable(ChainId(1), 10, None)
                .await
                .unwrap(),
            Some(1)
        );
        assert_eq!(srv.get_last_4a_seq(ChainId(1)), 0);
        assert!(
            srv.target()
                .meta_store()
                .scan_chain_chunk_metas(&**srv.target().kv(), ChainId(1))
                .await
                .unwrap()
                .is_empty()
        );

        srv.shutdown();
    }

    #[tokio::test]
    async fn cancelled_partial_retired_chain_purge_invalidates_last_4a_seq_cursor() {
        use std::sync::atomic::AtomicBool;

        let td = tempfile::tempdir().unwrap();
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
        tcfg.target_id = TargetId(3);
        tcfg.virtual_slices = 2;
        tcfg.workers = 1;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        let target = Arc::new(
            StorageTarget::open_with_kv(
                tcfg,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );
        let srv = StorageRpcServer::start(
            StorageRpcServerConfig {
                target_id: TargetId(3),
                host_id: HostId(3),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: Vec::new(),
                boot_instance_id: 304,
                heartbeat_interval: Duration::from_secs(60),
            },
            target,
        )
        .await
        .unwrap();

        for seq in [71u64, 72u64] {
            let chunk = ChunkId::new(InodeId::new(zulufs_common::HomeShardId(0), seq).unwrap(), 0);
            let _ = srv
                .target()
                .install_full_chunk_snapshot_scoped(
                    ChainId(1),
                    chunk,
                    ChunkVersion::new(ChainEpoch(1), zulufs_common::SliceSeq(seq)),
                    0,
                    b"retired-partial",
                    HopChannel::AdminBg,
                )
                .await
                .unwrap();
        }

        let mut ct = ChainTable {
            table_epoch: 10,
            ..ChainTable::default()
        };
        ct.chains.insert(
            ChainId(1),
            ChainEntry {
                chain_id: ChainId(1),
                chain_epoch: ChainEpoch(2),
                members: vec![TargetId(1), TargetId(2), TargetId(4)],
                tail_learner: None,
                read_only_degraded: false,
                last_serving: vec![TargetId(1), TargetId(2), TargetId(4)],
            },
        );
        srv.set_test_lease_and_table(ct);
        srv.set_last_4a_seq(ChainId(1), 99);

        // First test cancellation before any destructive op: returns Ok(None) and preserves cursor.
        let pre_cancel = AtomicBool::new(true);
        assert_eq!(
            srv.purge_retired_chain_chunks_cancellable(ChainId(1), 10, Some(&pre_cancel))
                .await
                .unwrap(),
            None
        );
        assert_eq!(srv.get_last_4a_seq(ChainId(1)), 99);

        // Now run purge with cancellation flipped immediately once destructive phase begins
        // (guaranteed to reset `last_4a_seq` strictly before the first chunk delete or rollback).
        let cancel = Arc::new(AtomicBool::new(false));
        let cancel_bg = Arc::clone(&cancel);
        let srv_bg = Arc::clone(&srv);
        let poller = tokio::spawn(async move {
            for _ in 0..1000 {
                if srv_bg.get_last_4a_seq(ChainId(1)) == 0 {
                    cancel_bg.store(true, std::sync::atomic::Ordering::Release);
                    break;
                }
                tokio::task::yield_now().await;
            }
        });
        let _res = srv
            .purge_retired_chain_chunks_cancellable(ChainId(1), 10, Some(&cancel))
            .await
            .unwrap();
        let _ = poller.await;
        assert_eq!(
            srv.get_last_4a_seq(ChainId(1)),
            0,
            "last_4a_seq must be reset to 0 before destructive retired-chain deletions so future 4a catch-up forces a full digest"
        );

        srv.shutdown();
    }

    #[tokio::test]
    async fn read_range_pinned_zero_copy_across_tiers_and_sparse_holes() {
        let tmp = tempfile::tempdir().unwrap();
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(tmp.path().join("t-pin"));
        tcfg.virtual_slices = 2;
        tcfg.workers = 2;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        let target = StorageTarget::open_with_kv(
            tcfg,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable().unwrap(),
        )
        .await
        .unwrap();

        let ino = InodeId::new(zulufs_common::HomeShardId(0), 77).unwrap();

        // 1. TinyKV (`<= 64 KiB`) -> `PinnedReadSegment::Inline`.
        let c_tiny = ChunkId::new(ino, 0);
        let tiny_bytes = vec![0x33u8; 8192];
        target
            .write_durable(crate::worker::DurableWriteReq::new(
                c_tiny,
                ChainEpoch(1),
                0,
                tiny_bytes.clone(),
            ))
            .await
            .unwrap();
        let rd_tiny = target
            .read_range_pinned_scoped(
                ChainId(0),
                ReadRangeReq {
                    chunk_id: c_tiny,
                    offset: 100,
                    len: 4000,
                },
                0,
            )
            .await
            .unwrap();
        assert_eq!(rd_tiny.segments.len(), 1);
        assert!(matches!(rd_tiny.segments[0], PinnedReadSegment::Inline(_)));
        assert_eq!(&rd_tiny.to_bytes()[..], &tiny_bytes[100..4100]);
        assert_eq!(
            rd_tiny.compute_checksums(100),
            WriteChecksums::compute(100, &tiny_bytes[100..4100])
        );

        // 2. SubSlot256K (`128 KiB`) -> direct zero-copy `PinnedReadSegment::PoolSlice`.
        let c_sub = ChunkId::new(ino, 1);
        let sub_bytes: Vec<u8> = (0..128 * 1024)
            .map(|i| ((i * 7 + 3) & 0xFF) as u8)
            .collect();
        target
            .write_durable(crate::worker::DurableWriteReq::new(
                c_sub,
                ChainEpoch(1),
                0,
                sub_bytes.clone(),
            ))
            .await
            .unwrap();
        let rd_sub = target
            .read_range_pinned_scoped(
                ChainId(0),
                ReadRangeReq {
                    chunk_id: c_sub,
                    offset: 500,
                    len: 70_000,
                },
                0,
            )
            .await
            .unwrap();
        assert_eq!(rd_sub.segments.len(), 1);
        assert!(matches!(
            rd_sub.segments[0],
            PinnedReadSegment::PoolSlice { .. }
        ));
        assert_eq!(&rd_sub.to_bytes()[..], &sub_bytes[500..70_500]);
        assert_eq!(
            rd_sub.compute_checksums(500),
            WriteChecksums::compute(500, &sub_bytes[500..70_500])
        );

        // 3. Medium2M with sparse unwritten middle sub-block -> `[PoolSlice, ZeroFill, PoolSlice]`.
        let c_med = ChunkId::new(ino, 2);
        let sb0: Vec<u8> = (0..512 * 1024)
            .map(|i| ((i * 13 + 1) & 0xFF) as u8)
            .collect();
        let sb2: Vec<u8> = (0..256 * 1024)
            .map(|i| ((i * 29 + 9) & 0xFF) as u8)
            .collect();
        target
            .write_durable(crate::worker::DurableWriteReq::new(
                c_med,
                ChainEpoch(1),
                0,
                sb0.clone(),
            ))
            .await
            .unwrap();
        target
            .write_durable(crate::worker::DurableWriteReq::new(
                c_med,
                ChainEpoch(1),
                (2 * zulufs_common::SUBBLOCK_SIZE_BYTES) as u32,
                sb2.clone(),
            ))
            .await
            .unwrap();
        let rd_med = target
            .read_range_pinned_scoped(
                ChainId(0),
                ReadRangeReq {
                    chunk_id: c_med,
                    offset: (zulufs_common::SUBBLOCK_SIZE_BYTES - 4096) as u32,
                    len: (zulufs_common::SUBBLOCK_SIZE_BYTES + 8192) as u32,
                },
                0,
            )
            .await
            .unwrap();
        assert_eq!(rd_med.segments.len(), 3);
        assert!(matches!(
            rd_med.segments[0],
            PinnedReadSegment::PoolSlice { .. }
        ));
        assert!(matches!(
            rd_med.segments[1],
            PinnedReadSegment::ZeroFill { len } if len == zulufs_common::SUBBLOCK_SIZE_BYTES
        ));
        assert!(matches!(
            rd_med.segments[2],
            PinnedReadSegment::PoolSlice { .. }
        ));
        let flat = rd_med.to_bytes();
        assert_eq!(
            rd_med.compute_checksums((zulufs_common::SUBBLOCK_SIZE_BYTES - 4096) as u32),
            WriteChecksums::compute((zulufs_common::SUBBLOCK_SIZE_BYTES - 4096) as u32, &flat)
        );
    }

    #[tokio::test]
    async fn storage_rpc_server_rdma_exchange_qp_enforces_dual_pd_peer_auth_and_tcp_fallback() {
        let tmp = tempfile::tempdir().unwrap();
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(tmp.path().join("t-rdma"));
        tcfg.target_id = TargetId(1);
        tcfg.virtual_slices = 2;
        tcfg.workers = 2;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        let target = Arc::new(
            StorageTarget::open_with_kv(
                tcfg,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );
        let srv = StorageRpcServer::start(
            StorageRpcServerConfig {
                target_id: TargetId(1),
                host_id: HostId(1),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: Vec::new(),
                boot_instance_id: 1,
                heartbeat_interval: Duration::from_secs(10),
            },
            target,
        )
        .await
        .unwrap();

        let client = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
        let client_id = client.tcp().instance_id();
        let dummy_ci = zulufs_common::RdmaQpConnectInfo {
            qpn: 1,
            psn: 1,
            lid: 0,
            gid: [0; 16],
            port_num: 1,
        };

        // 0. Before ChainTable is populated (cold boot), PeerCluster MUST be denied!
        let req_cold = RdmaExchangeQpReq {
            peer_instance_id: client_id,
            domain: RdmaProtectionDomain::PeerCluster,
            connect_info: dummy_ci.clone(),
            sender_target_id: Some(TargetId(1)),
            qp_generation: 1,
            cluster_token: None,
        };
        let err_cold = client
            .call_rpc(
                srv.endpoint(),
                WireFrameHeader::new(
                    RpcOpCode::RdmaExchangeQp as u16,
                    0,
                    0,
                    ChainEpoch(0),
                    ChunkVersion::ZERO,
                    0,
                    0,
                ),
                zulufs_common::encode_compact_bytes(&req_cold).unwrap(),
            )
            .await
            .expect_err("cold-boot empty ChainTable must deny PeerCluster QP exchange");
        assert!(matches!(err_cold, ZulufsError::PermissionDenied(_)));

        // Boot a second real storage peer (TargetId(2)) to verify P0-4 anti-spoofing!
        let mut tcfg2 = StorageTargetConfig::miniaturized_for_test(tmp.path().join("t-rdma-2"));
        tcfg2.target_id = TargetId(2);
        tcfg2.virtual_slices = 2;
        tcfg2.workers = 2;
        tcfg2.direct_io = false;
        tcfg2.sync_wal = false;
        tcfg2.sync_data_on_write = false;
        let target2 = Arc::new(
            StorageTarget::open_with_kv(
                tcfg2,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );
        let srv2 = StorageRpcServer::start(
            StorageRpcServerConfig {
                target_id: TargetId(2),
                host_id: HostId(2),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: Vec::new(),
                boot_instance_id: 2,
                heartbeat_interval: Duration::from_secs(10),
            },
            target2,
        )
        .await
        .unwrap();

        // Install a populated ChainTable with TargetId(1) and TargetId(2).
        let mut ct = ChainTable {
            table_epoch: 1,
            ..ChainTable::default()
        };
        ct.targets.insert(
            TargetId(1),
            TargetInfo {
                target_id: TargetId(1),
                host_id: HostId(1),
                rack_id: zulufs_common::RackId(0),
                endpoint: srv.endpoint().as_str().to_owned(),
                state: zulufs_common::TargetState::HealthyActive,
                free_bytes: 1024 * 1024 * 1024,
                capacity_bytes: 1024 * 1024 * 1024,
                boot_instance_id: 1,
            },
        );
        ct.targets.insert(
            TargetId(2),
            TargetInfo {
                target_id: TargetId(2),
                host_id: HostId(2),
                rack_id: zulufs_common::RackId(0),
                endpoint: srv2.endpoint().as_str().to_owned(),
                state: zulufs_common::TargetState::HealthyActive,
                free_bytes: 1024 * 1024 * 1024,
                capacity_bytes: 1024 * 1024 * 1024,
                boot_instance_id: 2,
            },
        );
        srv.set_test_lease_and_table(ct.clone());
        srv2.set_test_lease_and_table(ct);

        // 1. Spoofed peer_instance_id MUST be rejected with PermissionDenied!
        let req_spoof = RdmaExchangeQpReq {
            peer_instance_id: client_id.wrapping_add(1),
            domain: RdmaProtectionDomain::ClientFacing,
            connect_info: dummy_ci.clone(),
            sender_target_id: None,
            qp_generation: 1,
            cluster_token: None,
        };
        let err_spoof = client
            .call_rpc(
                srv.endpoint(),
                WireFrameHeader::new(
                    RpcOpCode::RdmaExchangeQp as u16,
                    0,
                    0,
                    ChainEpoch(0),
                    ChunkVersion::ZERO,
                    0,
                    0,
                ),
                zulufs_common::encode_compact_bytes(&req_spoof).unwrap(),
            )
            .await
            .expect_err("spoofed peer_instance_id must be denied");
        assert!(matches!(err_spoof, ZulufsError::PermissionDenied(_)));

        // 2. PeerCluster without sender_target_id MUST be rejected with PermissionDenied!
        let req_anon = RdmaExchangeQpReq {
            peer_instance_id: client_id,
            domain: RdmaProtectionDomain::PeerCluster,
            connect_info: dummy_ci.clone(),
            sender_target_id: None,
            qp_generation: 1,
            cluster_token: None,
        };
        let err_anon = client
            .call_rpc(
                srv.endpoint(),
                WireFrameHeader::new(
                    RpcOpCode::RdmaExchangeQp as u16,
                    0,
                    0,
                    ChainEpoch(0),
                    ChunkVersion::ZERO,
                    0,
                    0,
                ),
                zulufs_common::encode_compact_bytes(&req_anon).unwrap(),
            )
            .await
            .expect_err("anonymous PeerCluster QP exchange must be denied");
        assert!(matches!(err_anon, ZulufsError::PermissionDenied(_)));

        // 3. PeerCluster with unregistered TargetId(999) MUST be rejected with PermissionDenied!
        let req_rogue = RdmaExchangeQpReq {
            peer_instance_id: client_id,
            domain: RdmaProtectionDomain::PeerCluster,
            connect_info: dummy_ci.clone(),
            sender_target_id: Some(TargetId(999)),
            qp_generation: 1,
            cluster_token: None,
        };
        let err_rogue = client
            .call_rpc(
                srv.endpoint(),
                WireFrameHeader::new(
                    RpcOpCode::RdmaExchangeQp as u16,
                    0,
                    0,
                    ChainEpoch(0),
                    ChunkVersion::ZERO,
                    0,
                    0,
                ),
                zulufs_common::encode_compact_bytes(&req_rogue).unwrap(),
            )
            .await
            .expect_err("unregistered TargetId PeerCluster QP exchange must be denied");
        assert!(matches!(err_rogue, ZulufsError::PermissionDenied(_)));

        // 3b (P0-4): Self TargetId(1) MUST be rejected with PermissionDenied!
        let req_self = RdmaExchangeQpReq {
            peer_instance_id: client_id,
            domain: RdmaProtectionDomain::PeerCluster,
            connect_info: dummy_ci.clone(),
            sender_target_id: Some(TargetId(1)),
            qp_generation: 1,
            cluster_token: None,
        };
        let err_self = client
            .call_rpc(
                srv.endpoint(),
                WireFrameHeader::new(
                    RpcOpCode::RdmaExchangeQp as u16,
                    0,
                    0,
                    ChainEpoch(0),
                    ChunkVersion::ZERO,
                    0,
                    0,
                ),
                zulufs_common::encode_compact_bytes(&req_self).unwrap(),
            )
            .await
            .expect_err("self TargetId PeerCluster QP exchange must be denied");
        assert!(matches!(err_self, ZulufsError::PermissionDenied(_)));

        // 3c (P0-4): Untrusted client spoofing a REAL peer's TargetId(2) on the same host MUST be
        // rejected with PermissionDenied because `srv2` denies owning `client_id`!
        let req_spoof_tid = RdmaExchangeQpReq {
            peer_instance_id: client_id,
            domain: RdmaProtectionDomain::PeerCluster,
            connect_info: dummy_ci.clone(),
            sender_target_id: Some(TargetId(2)),
            qp_generation: 1,
            cluster_token: None,
        };
        let err_spoof_tid = client
            .call_rpc(
                srv.endpoint(),
                WireFrameHeader::new(
                    RpcOpCode::RdmaExchangeQp as u16,
                    0,
                    0,
                    ChainEpoch(0),
                    ChunkVersion::ZERO,
                    0,
                    0,
                ),
                zulufs_common::encode_compact_bytes(&req_spoof_tid).unwrap(),
            )
            .await
            .expect_err("spoofed real TargetId(2) from untrusted client must be denied");
        assert!(matches!(err_spoof_tid, ZulufsError::PermissionDenied(_)));

        // 3d (P0-4): Real peer `srv2.peer_client` passes Peer-Cluster PD authentication (only
        // returning RdmaUnavailable on TCP-only hosts, NEVER PermissionDenied), and fails closed
        // when `cluster_token` mismatches!
        srv.set_rdma_cluster_token(Some("secret-cluster-token".into()));
        let req_bad_tok = RdmaExchangeQpReq {
            peer_instance_id: srv2.peer_client().tcp().instance_id(),
            domain: RdmaProtectionDomain::PeerCluster,
            connect_info: dummy_ci.clone(),
            sender_target_id: Some(TargetId(2)),
            qp_generation: 1,
            cluster_token: Some("wrong-token".into()),
        };
        let err_bad_tok = srv2
            .peer_client()
            .call_rpc(
                srv.endpoint(),
                WireFrameHeader::new(
                    RpcOpCode::RdmaExchangeQp as u16,
                    0,
                    0,
                    ChainEpoch(0),
                    ChunkVersion::ZERO,
                    0,
                    0,
                ),
                zulufs_common::encode_compact_bytes(&req_bad_tok).unwrap(),
            )
            .await
            .expect_err("wrong cluster_token must be denied");
        assert!(matches!(err_bad_tok, ZulufsError::PermissionDenied(_)));

        let req_valid_peer = RdmaExchangeQpReq {
            peer_instance_id: srv2.peer_client().tcp().instance_id(),
            domain: RdmaProtectionDomain::PeerCluster,
            connect_info: dummy_ci.clone(),
            sender_target_id: Some(TargetId(2)),
            qp_generation: 1,
            cluster_token: Some("secret-cluster-token".into()),
        };
        let peer_auth_res = srv2
            .peer_client()
            .call_rpc(
                srv.endpoint(),
                WireFrameHeader::new(
                    RpcOpCode::RdmaExchangeQp as u16,
                    0,
                    0,
                    ChainEpoch(0),
                    ChunkVersion::ZERO,
                    0,
                    0,
                ),
                zulufs_common::encode_compact_bytes(&req_valid_peer).unwrap(),
            )
            .await;
        assert!(
            !matches!(peer_auth_res, Err(ZulufsError::PermissionDenied(_))),
            "authenticated real peer must NEVER be rejected with PermissionDenied, got {peer_auth_res:?}"
        );
        if !srv.is_rdma_enabled() {
            assert!(
                matches!(peer_auth_res, Err(ZulufsError::RdmaUnavailable(_))),
                "authenticated real peer should pass ADR-0015 auth and hit RdmaUnavailable on TCP-only host, got {peer_auth_res:?}"
            );
        }
        srv.set_rdma_cluster_token(None);

        // 4. ClientFacing on TCP-only host returns RdmaUnavailable cleanly (no crash/panic).
        if !srv.is_rdma_enabled() {
            let req_client = RdmaExchangeQpReq {
                peer_instance_id: client_id,
                domain: RdmaProtectionDomain::ClientFacing,
                connect_info: dummy_ci,
                sender_target_id: None,
                qp_generation: 1,
                cluster_token: None,
            };
            let err_unavail = client
                .call_rpc(
                    srv.endpoint(),
                    WireFrameHeader::new(
                        RpcOpCode::RdmaExchangeQp as u16,
                        0,
                        0,
                        ChainEpoch(0),
                        ChunkVersion::ZERO,
                        0,
                        0,
                    ),
                    zulufs_common::encode_compact_bytes(&req_client).unwrap(),
                )
                .await
                .expect_err("TCP-only server must report RdmaUnavailable");
            assert!(matches!(err_unavail, ZulufsError::RdmaUnavailable(_)));
        }

        srv2.shutdown();
        srv.shutdown();
    }

    #[tokio::test]
    async fn peer_cluster_rdma_exchange_rejects_evicted_rebuilding_target() {
        use tempfile::TempDir;
        use zulufs_common::{ChainTable, RdmaExchangeQpReq, RdmaProtectionDomain, TargetInfo};

        let tmp = TempDir::new().unwrap();
        let mut tcfg1 = StorageTargetConfig::miniaturized_for_test(tmp.path().join("t-evict-1"));
        tcfg1.target_id = TargetId(1);
        tcfg1.virtual_slices = 2;
        tcfg1.workers = 2;
        tcfg1.direct_io = false;
        tcfg1.sync_wal = false;
        tcfg1.sync_data_on_write = false;
        let target1 = Arc::new(
            StorageTarget::open_with_kv(
                tcfg1,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );
        let srv1 = StorageRpcServer::start(
            StorageRpcServerConfig {
                target_id: TargetId(1),
                host_id: HostId(1),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: Vec::new(),
                boot_instance_id: 1,
                heartbeat_interval: Duration::from_secs(10),
            },
            target1,
        )
        .await
        .unwrap();

        let mut tcfg2 = StorageTargetConfig::miniaturized_for_test(tmp.path().join("t-evict-2"));
        tcfg2.target_id = TargetId(2);
        tcfg2.virtual_slices = 2;
        tcfg2.workers = 2;
        tcfg2.direct_io = false;
        tcfg2.sync_wal = false;
        tcfg2.sync_data_on_write = false;
        let target2 = Arc::new(
            StorageTarget::open_with_kv(
                tcfg2,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );
        let srv2 = StorageRpcServer::start(
            StorageRpcServerConfig {
                target_id: TargetId(2),
                host_id: HostId(2),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: Vec::new(),
                boot_instance_id: 2,
                heartbeat_interval: Duration::from_secs(10),
            },
            target2,
        )
        .await
        .unwrap();

        let mut ct = ChainTable {
            table_epoch: 1,
            ..ChainTable::default()
        };
        ct.targets.insert(
            TargetId(1),
            TargetInfo {
                target_id: TargetId(1),
                host_id: HostId(1),
                rack_id: zulufs_common::RackId(0),
                endpoint: srv1.endpoint().as_str().to_owned(),
                state: zulufs_common::TargetState::HealthyActive,
                free_bytes: 1024 * 1024 * 1024,
                capacity_bytes: 1024 * 1024 * 1024,
                boot_instance_id: 1,
            },
        );
        ct.targets.insert(
            TargetId(2),
            TargetInfo {
                target_id: TargetId(2),
                host_id: HostId(2),
                rack_id: zulufs_common::RackId(0),
                endpoint: srv2.endpoint().as_str().to_owned(),
                state: zulufs_common::TargetState::EvictedRebuilding,
                free_bytes: 1024 * 1024 * 1024,
                capacity_bytes: 1024 * 1024 * 1024,
                boot_instance_id: 2,
            },
        );
        srv1.set_test_lease_and_table(ct.clone());
        srv2.set_test_lease_and_table(ct.clone());

        let req = RdmaExchangeQpReq {
            peer_instance_id: srv2.peer_client().tcp().instance_id(),
            domain: RdmaProtectionDomain::PeerCluster,
            connect_info: zulufs_common::RdmaQpConnectInfo {
                qpn: 7,
                psn: 7,
                lid: 0,
                gid: [0; 16],
                port_num: 1,
            },
            sender_target_id: Some(TargetId(2)),
            qp_generation: 1,
            cluster_token: None,
        };
        let err = srv2
            .peer_client()
            .call_rpc(
                srv1.endpoint(),
                WireFrameHeader::new(
                    RpcOpCode::RdmaExchangeQp as u16,
                    0,
                    0,
                    ChainEpoch(0),
                    ChunkVersion::ZERO,
                    0,
                    0,
                ),
                zulufs_common::encode_compact_bytes(&req).unwrap(),
            )
            .await
            .expect_err("EvictedRebuilding target must be rejected from Peer-Cluster PD");
        assert!(
            matches!(err, ZulufsError::PermissionDenied(ref msg) if msg.contains("EvictedRebuilding")),
            "expected PermissionDenied mentioning EvictedRebuilding, got {err:?}"
        );

        // Once TargetId(2) recovers to HealthyActive, Peer-Cluster PD auth passes.
        ct.targets.get_mut(&TargetId(2)).unwrap().state = zulufs_common::TargetState::HealthyActive;
        srv1.set_test_lease_and_table(ct);
        let ok_or_unavail = srv2
            .peer_client()
            .call_rpc(
                srv1.endpoint(),
                WireFrameHeader::new(
                    RpcOpCode::RdmaExchangeQp as u16,
                    0,
                    0,
                    ChainEpoch(0),
                    ChunkVersion::ZERO,
                    0,
                    0,
                ),
                zulufs_common::encode_compact_bytes(&req).unwrap(),
            )
            .await;
        assert!(
            !matches!(ok_or_unavail, Err(ZulufsError::PermissionDenied(_))),
            "recovered HealthyActive target must pass Peer-Cluster PD auth, got {ok_or_unavail:?}"
        );

        srv2.shutdown();
        srv1.shutdown();
    }

    #[tokio::test]
    async fn write_durable_pinned_single_page_admin_bg_and_saturated_hop_never_deadlocks_on_crc_header()
     {
        use crate::DurableWriteReq;
        use zulufs_common::{HomeShardId, InodeId};
        use zulufs_io::{BufferPoolConfig, ChannelQuotas};

        let tmp = tempfile::tempdir().unwrap();
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(tmp.path().join("t-crc"));
        tcfg.target_id = TargetId(1);
        tcfg.virtual_slices = 2;
        tcfg.workers = 2;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        // Minimal tight quotas: 1 page for AdminBg (exact miniaturized_for_test 4b learner quota),
        // 2 pages for ChainHop2, 1 page for ReadStaging.
        tcfg.buffer_pool_config = BufferPoolConfig {
            super_region_bytes: 16 * 1024 * 1024,
            super_region_count: 1,
            num_cores: 2,
            quotas: Some(ChannelQuotas {
                client_hop1_pages: 2,
                chain_hop2_pages: 2,
                tail_hop3_pages: 2,
                read_staging_pages: 1,
                admin_bg_pages: 1,
            }),
        };
        let target = Arc::new(
            StorageTarget::open_with_kv(
                tcfg,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );

        // Case A: 2 MiB pinned write on single-page `AdminBg` (moved by value -> 0 extra clones).
        let cid_a = ChunkId::new(InodeId::new(HomeShardId(0), 501).unwrap(), 0);
        let mut buf_a = target
            .pool_for_slice(target.slice_for_chunk(cid_a))
            .unwrap()
            .alloc(HopChannel::AdminBg, BufClass::Size2M)
            .unwrap();
        buf_a[..zulufs_common::SUBBLOCK_SIZE_BYTES].fill(0x3A);
        let frozen_a = buf_a
            .freeze_len(zulufs_common::SUBBLOCK_SIZE_BYTES)
            .unwrap();
        let wreq_a =
            DurableWriteReq::new(cid_a, ChainEpoch(1), 0, Bytes::from_owner(frozen_a.clone()))
                .with_hop_channel(HopChannel::AdminBg);
        target
            .write_durable_pinned(wreq_a, Some(frozen_a))
            .await
            .expect("single-page AdminBg 2 MiB pinned write must not self-deadlock on CRC header");
        let rd_a = target
            .read_range_scoped(
                ChainId(0),
                ReadRangeReq {
                    chunk_id: cid_a,
                    offset: 0,
                    len: zulufs_common::SUBBLOCK_SIZE_BYTES as u32,
                },
                0,
            )
            .await
            .unwrap();
        assert_eq!(rd_a.data.len(), zulufs_common::SUBBLOCK_SIZE_BYTES);
        assert!(rd_a.data.iter().all(|&b| b == 0x3A));

        // Case B: 2 concurrent 2 MiB pinned writes saturating ALL 2 pages of `ChainHop2` while
        // BOTH callers keep their `FixedBufSlice` clones alive (simulating `Mid` forwarding!).
        let cid_b1 = ChunkId::new(InodeId::new(HomeShardId(0), 502).unwrap(), 0);
        let cid_b2 = ChunkId::new(InodeId::new(HomeShardId(0), 503).unwrap(), 0);
        let mut buf_b1 = target
            .pool_for_slice(target.slice_for_chunk(cid_b1))
            .unwrap()
            .alloc(HopChannel::ChainHop2, BufClass::Size2M)
            .unwrap();
        buf_b1[..zulufs_common::SUBBLOCK_SIZE_BYTES].fill(0x5B);
        let frozen_b1 = buf_b1
            .freeze_len(zulufs_common::SUBBLOCK_SIZE_BYTES)
            .unwrap();
        let mut buf_b2 = target
            .pool_for_slice(target.slice_for_chunk(cid_b2))
            .unwrap()
            .alloc(HopChannel::ChainHop2, BufClass::Size2M)
            .unwrap();
        buf_b2[..zulufs_common::SUBBLOCK_SIZE_BYTES].fill(0x7C);
        let frozen_b2 = buf_b2
            .freeze_len(zulufs_common::SUBBLOCK_SIZE_BYTES)
            .unwrap();
        let wreq_b1 = DurableWriteReq::new(
            cid_b1,
            ChainEpoch(1),
            0,
            Bytes::from_owner(frozen_b1.clone()),
        )
        .with_hop_channel(HopChannel::ChainHop2);
        let wreq_b2 = DurableWriteReq::new(
            cid_b2,
            ChainEpoch(1),
            0,
            Bytes::from_owner(frozen_b2.clone()),
        )
        .with_hop_channel(HopChannel::ChainHop2);

        let (r1, r2) = tokio::join!(
            target.write_durable_pinned(wreq_b1, Some(frozen_b1.clone())),
            target.write_durable_pinned(wreq_b2, Some(frozen_b2.clone())),
        );
        r1.expect("saturated ChainHop2 write 1 must succeed without CRC header deadlock");
        r2.expect("saturated ChainHop2 write 2 must succeed without CRC header deadlock");
        drop(frozen_b1);
        drop(frozen_b2);

        let rd_b1 = target
            .read_range_scoped(
                ChainId(0),
                ReadRangeReq {
                    chunk_id: cid_b1,
                    offset: 0,
                    len: 4096,
                },
                0,
            )
            .await
            .unwrap();
        let rd_b2 = target
            .read_range_scoped(
                ChainId(0),
                ReadRangeReq {
                    chunk_id: cid_b2,
                    offset: 0,
                    len: 4096,
                },
                0,
            )
            .await
            .unwrap();
        assert!(rd_b1.data.iter().all(|&b| b == 0x5B));
        assert!(rd_b2.data.iter().all(|&b| b == 0x7C));
    }

    #[tokio::test]
    async fn stream_subblock_detaches_staged_pinned_pages_immediately_without_500ms_stall() {
        use zulufs_common::{HomeShardId, InodeId, StorageWriteChunkReq, WIRE_FLAG_MUTATING};
        use zulufs_io::{AlignedBufferPool, BufferPoolConfig, ChannelQuotas};
        use zulufs_transport::{DualModeConfig, DualModeTransport, RmaBufferOwner, TcpTransport};

        let tmp = tempfile::tempdir().unwrap();
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(tmp.path().join("t-stream"));
        tcfg.target_id = TargetId(1);
        tcfg.virtual_slices = 2;
        tcfg.workers = 2;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        // Only 2 ClientHop1 pages (4 MiB) so a 3-subblock (6 MiB) stream MUST detach staged
        // pinned pages immediately without stalling 500 ms inside `alloc_with_backpressure`!
        tcfg.buffer_pool_config = BufferPoolConfig {
            super_region_bytes: 16 * 1024 * 1024,
            super_region_count: 1,
            num_cores: 2,
            quotas: Some(ChannelQuotas {
                client_hop1_pages: 2,
                chain_hop2_pages: 2,
                tail_hop3_pages: 2,
                read_staging_pages: 1,
                admin_bg_pages: 1,
            }),
        };
        let target = Arc::new(
            StorageTarget::open_with_kv(
                tcfg,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );
        let srv = StorageRpcServer::start(
            StorageRpcServerConfig {
                target_id: TargetId(1),
                host_id: zulufs_common::HostId(1),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: Vec::new(),
                boot_instance_id: 77,
                heartbeat_interval: Duration::from_secs(60),
            },
            target,
        )
        .await
        .unwrap();
        let mut ct = ChainTable {
            table_epoch: 1,
            ..ChainTable::default()
        };
        ct.targets.insert(
            TargetId(1),
            zulufs_common::TargetInfo {
                target_id: TargetId(1),
                host_id: zulufs_common::HostId(1),
                rack_id: zulufs_common::RackId(0),
                endpoint: srv.endpoint().as_str().to_owned(),
                state: zulufs_common::TargetState::HealthyActive,
                free_bytes: 1 << 30,
                capacity_bytes: 2 << 30,
                boot_instance_id: 77,
            },
        );
        ct.chains.insert(
            ChainId(1),
            zulufs_common::ChainEntry {
                chain_id: ChainId(1),
                chain_epoch: ChainEpoch(1),
                members: vec![TargetId(1)],
                tail_learner: None,
                read_only_degraded: false,
                last_serving: Vec::new(),
            },
        );
        srv.set_test_lease_and_table(ct);

        let cli_pool = AlignedBufferPool::new(BufferPoolConfig::default()).unwrap();
        let client = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
        let cid = ChunkId::new(InodeId::new(HomeShardId(0), 901).unwrap(), 0);
        let start = Instant::now();
        for sb in 0..3u32 {
            let mut buf = cli_pool
                .alloc(HopChannel::ClientHop1, BufClass::Size2M)
                .unwrap();
            let fill_byte = 0x10u8 + sb as u8;
            buf[..zulufs_common::SUBBLOCK_SIZE_BYTES].fill(fill_byte);
            let frozen = buf.freeze_len(zulufs_common::SUBBLOCK_SIZE_BYTES).unwrap();
            let off = sb * (zulufs_common::SUBBLOCK_SIZE_BYTES as u32);
            let cs =
                crate::rpc_server::local_to_wire_checksums(&WriteChecksums::compute(off, &frozen));
            let hdr = WireFrameHeader::new(
                RpcOpCode::StorageStreamSubblock as u16,
                WIRE_FLAG_MUTATING,
                0,
                ChainEpoch(1),
                ChunkVersion::ZERO,
                0,
                0,
            )
            .with_chain_scope(ChainId(1), ChainEpoch(1), false);
            let _ = client
                .call_rpc_with_rma(
                    srv.endpoint(),
                    hdr,
                    RmaBufferOwner::ReadOnly(frozen),
                    zulufs_common::SUBBLOCK_SIZE_BYTES as u32,
                    |win| {
                        let req = StorageWriteChunkReq {
                            chain_id: ChainId(1),
                            chain_epoch: ChainEpoch(1),
                            chunk_id: cid,
                            offset: off,
                            len: zulufs_common::SUBBLOCK_SIZE_BYTES as u32,
                            truncate_seq: 0,
                            min_valid_truncate_seq: 0,
                            commit_immediately: sb == 2,
                            stream_id: 42,
                            stream_base_offset: Some(0),
                            checksums: cs.clone(),
                            inline_data: None,
                            rma_window: Some(win),
                        };
                        zulufs_common::encode_compact_bytes(&req)
                    },
                )
                .await
                .expect("stream subblock should succeed without ClientHop1 stall");
        }
        assert!(
            start.elapsed() < Duration::from_millis(400),
            "3-subblock stream over 2-page ClientHop1 pool must detach immediately without 500 ms stall, took {:?}",
            start.elapsed()
        );
        srv.shutdown();
    }

    #[tokio::test]
    async fn write_durable_pinned_non_reusable_partial_overwrite_never_self_starves() {
        use crate::DurableWriteReq;
        use zulufs_common::{HomeShardId, InodeId, StorageWriteChunkReq, WIRE_FLAG_MUTATING};
        use zulufs_io::{AlignedBufferPool, BufferPoolConfig, ChannelQuotas};
        use zulufs_transport::{DualModeConfig, DualModeTransport, RmaBufferOwner, TcpTransport};

        let mib = 1024 * 1024usize;
        let sb_len = zulufs_common::SUBBLOCK_SIZE_BYTES;
        let make_tight_cfg = |root: std::path::PathBuf, tid: u32| {
            let mut tcfg = StorageTargetConfig::miniaturized_for_test(root);
            tcfg.target_id = TargetId(tid);
            tcfg.virtual_slices = 2;
            tcfg.workers = 2;
            tcfg.direct_io = false;
            tcfg.sync_wal = false;
            tcfg.sync_data_on_write = false;
            tcfg.buffer_pool_config = BufferPoolConfig {
                super_region_bytes: 16 * 1024 * 1024,
                super_region_count: 1,
                num_cores: 2,
                quotas: Some(ChannelQuotas {
                    client_hop1_pages: 2,
                    chain_hop2_pages: 2,
                    tail_hop3_pages: 2,
                    read_staging_pages: 1,
                    admin_bg_pages: 1,
                }),
            };
            tcfg
        };

        let tmp = tempfile::tempdir().unwrap();
        let target = Arc::new(
            StorageTarget::open_with_kv(
                make_tight_cfg(tmp.path().join("single"), 1),
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );

        // 1. Seed 2 MiB chunk on ClientHop1, then overwrite [0..1 MiB) with a pinned 1 MiB slice
        //    under a tight 2-page ClientHop1 quota (previously starved hydrate_subblock_lockfree).
        let cid1 = ChunkId::new(InodeId::new(HomeShardId(0), 1101).unwrap(), 0);
        target
            .write_durable(
                DurableWriteReq::new(cid1, ChainEpoch(1), 0, vec![0xAAu8; sb_len])
                    .with_hop_channel(HopChannel::ClientHop1),
            )
            .await
            .unwrap();
        let mut p1 = target
            .pool()
            .alloc(HopChannel::ClientHop1, BufClass::Size2M)
            .unwrap();
        p1[..mib].fill(0x55);
        let f1 = p1.freeze_len(mib).unwrap();
        let start = Instant::now();
        target
            .write_durable_pinned(
                DurableWriteReq::new(cid1, ChainEpoch(1), 0, Bytes::from_owner(f1.clone()))
                    .with_hop_channel(HopChannel::ClientHop1),
                Some(f1),
            )
            .await
            .expect("2-page ClientHop1 partial pinned overwrite must succeed");
        assert!(start.elapsed() < Duration::from_millis(400));
        let rd1 = target
            .read_range_scoped(
                ChainId(0),
                ReadRangeReq {
                    chunk_id: cid1,
                    offset: 0,
                    len: sb_len as u32,
                },
                0,
            )
            .await
            .unwrap();
        assert!(rd1.data[..mib].iter().all(|&b| b == 0x55));
        assert!(rd1.data[mib..].iter().all(|&b| b == 0xAA));

        // 2. Tight 1-page AdminBg quota (4b learner): overwrite [0..1 MiB) with a pinned 1 MiB slice.
        let cid_adm = ChunkId::new(InodeId::new(HomeShardId(0), 1102).unwrap(), 0);
        target
            .write_durable(
                DurableWriteReq::new(cid_adm, ChainEpoch(1), 0, vec![0x11u8; sb_len])
                    .with_hop_channel(HopChannel::AdminBg),
            )
            .await
            .unwrap();
        let mut pa = target
            .pool()
            .alloc(HopChannel::AdminBg, BufClass::Size2M)
            .unwrap();
        pa[..mib].fill(0x22);
        let fa = pa.freeze_len(mib).unwrap();
        let start_adm = Instant::now();
        target
            .write_durable_pinned(
                DurableWriteReq::new(cid_adm, ChainEpoch(1), 0, Bytes::from_owner(fa.clone()))
                    .with_hop_channel(HopChannel::AdminBg),
                Some(fa),
            )
            .await
            .expect("1-page AdminBg partial pinned overwrite must succeed via pressure fallback");
        assert!(start_adm.elapsed() < Duration::from_millis(400));
        let rd_adm = target
            .read_range_scoped(
                ChainId(0),
                ReadRangeReq {
                    chunk_id: cid_adm,
                    offset: 0,
                    len: sb_len as u32,
                },
                0,
            )
            .await
            .unwrap();
        assert!(rd_adm.data[..mib].iter().all(|&b| b == 0x22));
        assert!(rd_adm.data[mib..].iter().all(|&b| b == 0x11));

        // 3. Concurrent saturation: 2 concurrent 1 MiB pinned partial overwrites holding ALL 2
        //    ClientHop1 pages simultaneously.
        let cid_c1 = ChunkId::new(InodeId::new(HomeShardId(0), 1103).unwrap(), 0);
        let cid_c2 = ChunkId::new(InodeId::new(HomeShardId(0), 1104).unwrap(), 0);
        for (cid, fill) in [(cid_c1, 0x31u8), (cid_c2, 0x41u8)] {
            target
                .write_durable(
                    DurableWriteReq::new(cid, ChainEpoch(1), 0, vec![fill; sb_len])
                        .with_hop_channel(HopChannel::ClientHop1),
                )
                .await
                .unwrap();
        }
        let mut pc1 = target
            .pool()
            .alloc(HopChannel::ClientHop1, BufClass::Size2M)
            .unwrap();
        pc1[..mib].fill(0x39);
        let fc1 = pc1.freeze_len(mib).unwrap();
        let mut pc2 = target
            .pool()
            .alloc(HopChannel::ClientHop1, BufClass::Size2M)
            .unwrap();
        pc2[..mib].fill(0x49);
        let fc2 = pc2.freeze_len(mib).unwrap();
        let start_conc = Instant::now();
        let (rc1, rc2) = tokio::join!(
            target.write_durable_pinned(
                DurableWriteReq::new(cid_c1, ChainEpoch(1), 0, Bytes::from_owner(fc1.clone()))
                    .with_hop_channel(HopChannel::ClientHop1),
                Some(fc1),
            ),
            target.write_durable_pinned(
                DurableWriteReq::new(cid_c2, ChainEpoch(1), 0, Bytes::from_owner(fc2.clone()))
                    .with_hop_channel(HopChannel::ClientHop1),
                Some(fc2),
            ),
        );
        rc1.expect("concurrent partial overwrite 1 must succeed");
        rc2.expect("concurrent partial overwrite 2 must succeed");
        assert!(start_conc.elapsed() < Duration::from_millis(400));

        // 4. Multi-replica Head -> Mid -> Tail end-to-end StorageWriteChunk partial overwrites
        //    under tight 2-page ClientHop1/ChainHop2/TailHop3 quotas.
        let mut servers = Vec::new();
        for tid in 1u32..=3 {
            let t = Arc::new(
                StorageTarget::open_with_kv(
                    make_tight_cfg(tmp.path().join(format!("rep-{tid}")), tid),
                    Arc::new(MemoryEngine::new()),
                    IoDriver::with_default_portable().unwrap(),
                )
                .await
                .unwrap(),
            );
            let s = StorageRpcServer::start(
                StorageRpcServerConfig {
                    target_id: TargetId(tid),
                    host_id: zulufs_common::HostId(tid),
                    bind_addr: "127.0.0.1:0".into(),
                    meta_endpoints: Vec::new(),
                    boot_instance_id: 200 + u64::from(tid),
                    heartbeat_interval: Duration::from_secs(60),
                },
                t,
            )
            .await
            .unwrap();
            servers.push(s);
        }
        let mut ct = ChainTable {
            table_epoch: 1,
            ..ChainTable::default()
        };
        for (i, s) in servers.iter().enumerate() {
            let tid = (i + 1) as u32;
            ct.targets.insert(
                TargetId(tid),
                zulufs_common::TargetInfo {
                    target_id: TargetId(tid),
                    host_id: zulufs_common::HostId(tid),
                    rack_id: zulufs_common::RackId(0),
                    endpoint: s.endpoint().as_str().to_owned(),
                    state: zulufs_common::TargetState::HealthyActive,
                    free_bytes: 1 << 30,
                    capacity_bytes: 2 << 30,
                    boot_instance_id: 200 + u64::from(tid),
                },
            );
        }
        ct.chains.insert(
            ChainId(7),
            zulufs_common::ChainEntry {
                chain_id: ChainId(7),
                chain_epoch: ChainEpoch(1),
                members: vec![TargetId(1), TargetId(2), TargetId(3)],
                tail_learner: None,
                read_only_degraded: false,
                last_serving: Vec::new(),
            },
        );
        for s in &servers {
            s.set_test_lease_and_table(ct.clone());
        }

        let cli_pool = AlignedBufferPool::new(BufferPoolConfig::default()).unwrap();
        let client = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
        let send_write = |cid: ChunkId, fill: u8, len: usize| {
            let client = Arc::clone(&client);
            let ep = servers[0].endpoint().clone();
            let cli_pool = cli_pool.clone();
            async move {
                let mut buf = cli_pool
                    .alloc(HopChannel::ClientHop1, BufClass::for_len(len).unwrap())
                    .unwrap();
                buf[..len].fill(fill);
                let frozen = buf.freeze_len(len).unwrap();
                let cs = crate::rpc_server::local_to_wire_checksums(&WriteChecksums::compute(
                    0, &frozen,
                ));
                let hdr = WireFrameHeader::new(
                    RpcOpCode::StorageWriteChunk as u16,
                    WIRE_FLAG_MUTATING,
                    0,
                    ChainEpoch(1),
                    ChunkVersion::ZERO,
                    0,
                    0,
                )
                .with_chain_scope(ChainId(7), ChainEpoch(1), false);
                client
                    .call_rpc_with_rma(
                        &ep,
                        hdr,
                        RmaBufferOwner::ReadOnly(frozen),
                        len as u32,
                        |win| {
                            let req = StorageWriteChunkReq {
                                chain_id: ChainId(7),
                                chain_epoch: ChainEpoch(1),
                                chunk_id: cid,
                                offset: 0,
                                len: len as u32,
                                truncate_seq: 0,
                                min_valid_truncate_seq: 0,
                                commit_immediately: true,
                                stream_id: 0,
                                stream_base_offset: None,
                                checksums: cs.clone(),
                                inline_data: None,
                                rma_window: Some(win),
                            };
                            zulufs_common::encode_compact_bytes(&req)
                        },
                    )
                    .await
                    .expect("CRAQ StorageWriteChunk must succeed")
            }
        };

        let rcid1 = ChunkId::new(InodeId::new(HomeShardId(0), 1201).unwrap(), 0);
        let rcid2 = ChunkId::new(InodeId::new(HomeShardId(0), 1202).unwrap(), 0);
        send_write(rcid1, 0xAA, sb_len).await;
        send_write(rcid2, 0xBB, sb_len).await;
        let start_rep = Instant::now();
        let _ = tokio::join!(send_write(rcid1, 0x66, mib), send_write(rcid2, 0x77, mib));
        assert!(start_rep.elapsed() < Duration::from_secs(2));
        for s in &servers {
            let rd_r1 = s
                .target()
                .read_range_scoped(
                    ChainId(7),
                    ReadRangeReq {
                        chunk_id: rcid1,
                        offset: 0,
                        len: sb_len as u32,
                    },
                    0,
                )
                .await
                .unwrap();
            assert!(rd_r1.data[..mib].iter().all(|&b| b == 0x66));
            assert!(rd_r1.data[mib..].iter().all(|&b| b == 0xAA));
            let rd_r2 = s
                .target()
                .read_range_scoped(
                    ChainId(7),
                    ReadRangeReq {
                        chunk_id: rcid2,
                        offset: 0,
                        len: sb_len as u32,
                    },
                    0,
                )
                .await
                .unwrap();
            assert!(rd_r2.data[..mib].iter().all(|&b| b == 0x77));
            assert!(rd_r2.data[mib..].iter().all(|&b| b == 0xBB));
        }
        for s in &servers {
            s.shutdown();
        }
    }

    #[tokio::test]
    async fn write_durable_pinned_cross_partition_slice_falls_back_safely_and_same_partition_reuses()
     {
        use crate::{DurableWriteReq, IoDriverMode};
        use zulufs_common::{HomeShardId, InodeId};
        use zulufs_io::BufferPoolConfig;

        let dir = tempfile::tempdir().unwrap();
        let make_cfg = |mode: IoDriverMode| {
            let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
            cfg.virtual_slices = 4;
            cfg.workers = 2;
            cfg.io_driver_mode = mode;
            cfg.sync_wal = false;
            cfg.sync_data_on_write = false;
            cfg.buffer_pool_config = BufferPoolConfig {
                super_region_bytes: 2 * 1024 * 1024,
                super_region_count: 12,
                num_cores: 2,
                quotas: None,
            };
            cfg
        };

        let target = match StorageTarget::open_with_kv_configured(
            make_cfg(IoDriverMode::Auto),
            Arc::new(MemoryEngine::new()),
        )
        .await
        {
            Ok(t) => t,
            Err(ZulufsError::UringUnavailable(_)) => StorageTarget::open_with_kv_configured(
                make_cfg(IoDriverMode::Portable),
                Arc::new(MemoryEngine::new()),
            )
            .await
            .expect("open portable fallback target"),
            Err(err) => panic!("open partitioned target failed: {err:?}"),
        };

        let mut slice_chunks = Vec::new();
        let base_cid = ChunkId::new(InodeId::new(HomeShardId(0), 2001).unwrap(), 0);
        let slice_id = target.slice_for_chunk(base_cid);
        slice_chunks.push(base_cid);
        for ino in 2002u64..2100 {
            let cid = ChunkId::new(InodeId::new(HomeShardId(0), ino).unwrap(), 0);
            if target.slice_for_chunk(cid) == slice_id {
                slice_chunks.push(cid);
                if slice_chunks.len() == 4 {
                    break;
                }
            }
        }
        assert_eq!(slice_chunks.len(), 4);

        let owner_pool = target.pool_for_slice(slice_id).expect("pool_for_slice");
        let w = owner_pool
            .bound_partition()
            .expect("partitioned target must bind slice pool");
        let other_w = 1 - w;
        let other_pool = target
            .pool()
            .partition_handle(other_w)
            .expect("other partition handle");
        assert_eq!(other_pool.bound_partition(), Some(other_w));

        let cases = [
            (
                slice_chunks[0],
                &owner_pool,
                BufClass::Size256K,
                256 * 1024usize,
                0x31u8,
                "same-partition SubSlot256K",
            ),
            (
                slice_chunks[1],
                &owner_pool,
                BufClass::Size2M,
                zulufs_common::SUBBLOCK_SIZE_BYTES,
                0x32u8,
                "same-partition Medium2M",
            ),
            (
                slice_chunks[2],
                &other_pool,
                BufClass::Size256K,
                256 * 1024usize,
                0x41u8,
                "cross-partition SubSlot256K",
            ),
            (
                slice_chunks[3],
                &other_pool,
                BufClass::Size2M,
                zulufs_common::SUBBLOCK_SIZE_BYTES,
                0x42u8,
                "cross-partition Medium2M",
            ),
        ];

        for (cid, pool, class, len, fill, label) in cases {
            let mut buf = pool.alloc(HopChannel::ClientHop1, class).unwrap();
            buf[..len].fill(fill);
            let frozen = buf.freeze_len(len).unwrap();
            let req =
                DurableWriteReq::new(cid, ChainEpoch(1), 0, Bytes::from_owner(frozen.clone()))
                    .with_hop_channel(HopChannel::ClientHop1);
            target
                .write_durable_pinned(req, Some(frozen))
                .await
                .unwrap_or_else(|e| panic!("{label} write_durable_pinned failed: {e:?}"));

            let rd = target
                .read_range(ReadRangeReq {
                    chunk_id: cid,
                    offset: 0,
                    len: len as u32,
                })
                .await
                .unwrap_or_else(|e| panic!("{label} read_range failed: {e:?}"));
            assert_eq!(rd.data.len(), len, "{label} read length mismatch");
            assert!(
                rd.data.iter().all(|&b| b == fill),
                "{label} read payload mismatch"
            );
        }
    }

    #[test]
    fn advertised_endpoint_for_bind_preserves_hostnames_and_handles_ephemeral_ports() {
        assert_eq!(
            advertised_endpoint_for_bind("localhost:9101", &EndpointAddr::from("127.0.0.1:9101"))
                .as_str(),
            "localhost:9101"
        );
        assert_eq!(
            advertised_endpoint_for_bind("localhost:9101", &EndpointAddr::from("[::1]:9101"))
                .as_str(),
            "localhost:9101"
        );
        assert_eq!(
            advertised_endpoint_for_bind("localhost:0", &EndpointAddr::from("127.0.0.1:54321"))
                .as_str(),
            "localhost:54321"
        );
        assert_eq!(
            advertised_endpoint_for_bind(
                "storage-7.prod.internal:9101",
                &EndpointAddr::from("10.0.1.7:9101"),
            )
            .as_str(),
            "storage-7.prod.internal:9101"
        );
        assert_eq!(
            advertised_endpoint_for_bind(
                "  localhost:9101  ",
                &EndpointAddr::from("127.0.0.1:9101")
            )
            .as_str(),
            "localhost:9101"
        );
        assert_eq!(
            advertised_endpoint_for_bind("127.0.0.1:0", &EndpointAddr::from("127.0.0.1:45678"))
                .as_str(),
            "127.0.0.1:45678"
        );
        assert_eq!(
            advertised_endpoint_for_bind("127.0.0.1:9101", &EndpointAddr::from("127.0.0.1:9101"))
                .as_str(),
            "127.0.0.1:9101"
        );
        assert_eq!(
            advertised_endpoint_for_bind("[::1]:0", &EndpointAddr::from("[::1]:45679")).as_str(),
            "[::1]:45679"
        );
        assert_eq!(
            advertised_endpoint_for_bind("[::1]:9101", &EndpointAddr::from("[::1]:9101")).as_str(),
            "[::1]:9101"
        );
    }

    #[tokio::test]
    async fn unauthenticated_or_forged_healing_response_is_rejected_without_poisoning_chain_table_or_purging()
     {
        struct MaliciousMeta {
            mode: Arc<std::sync::atomic::AtomicU8>,
            target_keys: Arc<Mutex<HashMap<TargetId, [u8; 32]>>>,
        }
        impl RpcHandler for MaliciousMeta {
            fn handle_rpc(
                &self,
                ctx: RpcContext,
                payload: Bytes,
            ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
                let mode = Arc::clone(&self.mode);
                let target_keys = Arc::clone(&self.target_keys);
                Box::pin(async move {
                    let op = RpcOpCode::from_u16(ctx.header.op_code)
                        .ok_or_else(|| ZulufsError::InvalidArgument("unknown op".into()))?;
                    let req_nonce: [u8; 16] = payload[9..25].try_into().expect("16 bytes");
                    let inner = &payload[zulufs_common::CONTROL_AUTH_ENVELOPE_LEN..];
                    match op {
                        RpcOpCode::PlacementRegisterTarget => {
                            let req: RegisterTargetReq = zulufs_common::decode_compact(inner)?;
                            let key = zulufs_common::derive_target_node_key(
                                &default_node_auth_secret(),
                                req.target_id,
                                req.host_id,
                                req.rack_id,
                                &req.endpoint,
                            );
                            target_keys.lock().insert(req.target_id, key);
                            let mut ct = ChainTable {
                                table_epoch: 5,
                                ..ChainTable::default()
                            };
                            ct.chains.insert(
                                ChainId(1),
                                ChainEntry {
                                    chain_id: ChainId(1),
                                    chain_epoch: ChainEpoch(1),
                                    members: vec![req.target_id],
                                    tail_learner: None,
                                    last_serving: vec![req.target_id],
                                    read_only_degraded: false,
                                },
                            );
                            let raw = zulufs_common::encode_compact(&RegisterTargetResp {
                                chain_table: ct,
                                active_alloc_view_id: 1,
                            })?;
                            Ok(Bytes::from(zulufs_common::seal_authenticated_response(
                                &key,
                                ctx.header.op_code,
                                ctx.header.auth_context(),
                                &req_nonce,
                                req.target_id,
                                &raw,
                            )))
                        }
                        RpcOpCode::PlacementTargetHeartbeat => {
                            let req: TargetHeartbeatReq = zulufs_common::decode_compact(inner)?;
                            let key = *target_keys.lock().get(&req.target_id).unwrap();
                            let ct = ChainTable {
                                table_epoch: 5,
                                ..ChainTable::default()
                            };
                            let raw = zulufs_common::encode_compact(&TargetHeartbeatResp {
                                heartbeat_seq: req.heartbeat_seq,
                                chain_table: ct,
                                active_alloc_view_id: 1,
                                lease_renewed: true,
                                coordinator_grace_ms: 1500,
                            })?;
                            Ok(Bytes::from(zulufs_common::seal_authenticated_response(
                                &key,
                                ctx.header.op_code,
                                ctx.header.auth_context(),
                                &req_nonce,
                                req.target_id,
                                &raw,
                            )))
                        }
                        RpcOpCode::PlacementGetWriteCapKey => {
                            let req: zulufs_common::GetWriteCapKeyReq =
                                zulufs_common::decode_compact(inner)?;
                            let key = *target_keys.lock().get(&req.target_id).unwrap();
                            let cap_key = zulufs_common::derive_write_cap_verifying_key(
                                &default_node_auth_secret(),
                            );
                            let raw = zulufs_common::encode_compact(
                                &zulufs_common::GetWriteCapKeyResp {
                                    masked_write_cap_key: mask_write_cap_key_for_target(
                                        &key,
                                        &req.mask_nonce,
                                        &cap_key,
                                    ),
                                },
                            )?;
                            Ok(Bytes::from(zulufs_common::seal_authenticated_response(
                                &key,
                                ctx.header.op_code,
                                ctx.header.auth_context(),
                                &req_nonce,
                                req.target_id,
                                &raw,
                            )))
                        }
                        RpcOpCode::PlacementGetPeerAuthKey => {
                            let req: GetPeerAuthKeyReq = zulufs_common::decode_compact(inner)?;
                            let (key, peer_verifying_keys) = {
                                let map = target_keys.lock();
                                let key = *map.get(&req.target_id).unwrap();
                                let pks = map
                                    .iter()
                                    .map(|(&tid, tk)| {
                                        (tid, zulufs_common::derive_target_peer_verifying_key(tk))
                                    })
                                    .collect();
                                (key, pks)
                            };
                            let peer_key = zulufs_common::derive_meta_storage_verifying_key(
                                &default_node_auth_secret(),
                            );
                            let raw = zulufs_common::encode_compact(&GetPeerAuthKeyResp {
                                masked_storage_peer_key: mask_storage_peer_key_for_target(
                                    &key,
                                    &req.mask_nonce,
                                    &peer_key,
                                ),
                                shard_cap_epochs: Vec::new(),
                                peer_verifying_keys,
                                inode_min_cap_gens: Vec::new(),
                            })?;
                            Ok(Bytes::from(zulufs_common::seal_authenticated_response(
                                &key,
                                ctx.header.op_code,
                                ctx.header.auth_context(),
                                &req_nonce,
                                req.target_id,
                                &raw,
                            )))
                        }
                        RpcOpCode::PlacementPollHealingTasks => {
                            let req: zulufs_common::PollHealingTasksReq =
                                zulufs_common::decode_compact(inner)?;
                            let key = *target_keys.lock().get(&req.target_id).unwrap();
                            let cur_mode = mode.load(std::sync::atomic::Ordering::Acquire);
                            // Mode 0: unauthenticated poisoned table_epoch=u64::MAX-1 + PurgeRetiredChain.
                            // Mode 1: wrong-nonce MAC poisoned response.
                            // Mode 2: valid authenticated response with NO PurgeRetiredChain task.
                            let (ct, tasks) = if cur_mode < 2 {
                                let poisoned = ChainTable {
                                    table_epoch: u64::MAX - 1,
                                    ..ChainTable::default()
                                };
                                (
                                    poisoned,
                                    vec![zulufs_common::HealingTask::PurgeRetiredChain {
                                        chain_id: ChainId(1),
                                        min_safe_table_epoch: 5,
                                    }],
                                )
                            } else {
                                let valid = ChainTable {
                                    table_epoch: 12,
                                    ..ChainTable::default()
                                };
                                (valid, Vec::new())
                            };
                            if cur_mode == 3 {
                                return Err(ZulufsError::NotLeader {
                                    group_id: 0,
                                    leader_id: Some(99),
                                    leader_addr: Some("127.0.0.1:1".into()),
                                });
                            }
                            let raw = zulufs_common::encode_compact(
                                &zulufs_common::PollHealingTasksResp {
                                    tasks,
                                    chain_table: ct,
                                    active_alloc_view_id: 1,
                                },
                            )?;
                            match cur_mode {
                                0 => Ok(Bytes::from(raw)),
                                1 => {
                                    let wrong_nonce = [0xAAu8; 16];
                                    Ok(Bytes::from(zulufs_common::seal_authenticated_response(
                                        &key,
                                        ctx.header.op_code,
                                        ctx.header.auth_context(),
                                        &wrong_nonce,
                                        req.target_id,
                                        &raw,
                                    )))
                                }
                                _ => Ok(Bytes::from(zulufs_common::seal_authenticated_response(
                                    &key,
                                    ctx.header.op_code,
                                    ctx.header.auth_context(),
                                    &req_nonce,
                                    req.target_id,
                                    &raw,
                                ))),
                            }
                        }
                        other => Err(ZulufsError::InvalidArgument(format!(
                            "unexpected MaliciousMeta op {other:?}"
                        ))),
                    }
                })
            }
        }

        let td = tempfile::tempdir().unwrap();
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
        tcfg.target_id = TargetId(1);
        tcfg.virtual_slices = 2;
        tcfg.workers = 1;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        tcfg.buffer_pool_config.super_region_bytes = 64 * 1024 * 1024;
        tcfg.buffer_pool_config.super_region_count = 1;
        let target = Arc::new(
            StorageTarget::open_with_kv(
                tcfg,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );
        let chunk_id = ChunkId::new(zulufs_common::InodeId(1), 0);
        target
            .install_full_chunk_snapshot_scoped(
                ChainId(1),
                chunk_id,
                ChunkVersion::new(ChainEpoch(1), zulufs_common::SliceSeq(1)),
                0,
                &vec![0x5Au8; 4096],
                HopChannel::AdminBg,
            )
            .await
            .unwrap();

        let mode = Arc::new(std::sync::atomic::AtomicU8::new(0));
        let meta_tcp = TcpTransport::new();
        let meta_ep = meta_tcp
            .bind_and_serve(
                "127.0.0.1:0",
                Arc::new(MaliciousMeta {
                    mode: Arc::clone(&mode),
                    target_keys: Arc::new(Mutex::new(HashMap::new())),
                }),
                None,
            )
            .await
            .unwrap();
        let acfg = StorageAutonomyConfig {
            enabled: false,
            ..StorageAutonomyConfig::default()
        };
        let srv = StorageRpcServer::start_with_autonomy(
            StorageRpcServerConfig {
                target_id: TargetId(1),
                host_id: HostId(1),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: vec![meta_ep],
                boot_instance_id: 901,
                heartbeat_interval: Duration::from_secs(3600),
            },
            Arc::clone(&target),
            Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
            acfg,
        )
        .await
        .unwrap();
        assert_eq!(srv.chain_table_snapshot().table_epoch, 5);

        let poll_req = zulufs_common::PollHealingTasksReq {
            target_id: TargetId(1),
            boot_instance_id: 901,
            progress_reports: Vec::new(),
            purged_chains: Vec::new(),
            delta_reports: Vec::new(),
            capacity_failed_chains: Vec::new(),
        };
        // Mode 0 (unauthenticated) and Mode 1 (wrong-nonce MAC) must fail closed.
        for bad_mode in [0u8, 1u8] {
            mode.store(bad_mode, std::sync::atomic::Ordering::Release);
            let res: Result<zulufs_common::PollHealingTasksResp> = srv
                .call_meta_leader_public(RpcOpCode::PlacementPollHealingTasks, &poll_req)
                .await;
            assert!(
                matches!(res, Err(ZulufsError::PermissionDenied(_))),
                "bad healing response mode {bad_mode} must fail with PermissionDenied: {res:?}"
            );
            assert_eq!(srv.chain_table_snapshot().table_epoch, 5);
        }

        // Mode 2: authenticated response omitting PurgeRetiredChain must refuse deletion.
        mode.store(2, std::sync::atomic::Ordering::Release);
        let purge_res = srv
            .purge_retired_chain_chunks_cancellable(ChainId(1), 5, None)
            .await
            .unwrap();
        assert_eq!(purge_res, None);
        assert_eq!(
            target
                .meta_store()
                .scan_chain_chunk_metas(&**target.kv(), ChainId(1))
                .await
                .unwrap()
                .len(),
            1
        );

        // Mode 3: unauthenticated NotLeader pointing outside configured meta_endpoints must NOT
        // overwrite cached_meta_leader.
        let expected_leader = srv.state.read().cached_meta_leader.clone();
        assert!(expected_leader.is_some());
        mode.store(3, std::sync::atomic::Ordering::Release);
        let nl_res: Result<zulufs_common::PollHealingTasksResp> = srv
            .call_meta_leader_public(RpcOpCode::PlacementPollHealingTasks, &poll_req)
            .await;
        assert!(matches!(nl_res, Err(ZulufsError::NotLeader { .. })));
        assert_eq!(srv.state.read().cached_meta_leader, expected_leader);

        srv.shutdown();
        meta_tcp.shutdown();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cycle12_run_scrubber_pass_refreshes_stale_chain_table_on_epoch_jump() {
        use std::collections::BTreeMap;
        use std::io::{Seek, SeekFrom, Write};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use zulufs_common::{ChainEntry, RackId, SliceId, TargetInfo};
        use zulufs_io::IoDriver;
        use zulufs_kv::MemoryEngine;

        let td1 = tempfile::tempdir().unwrap();
        let td2 = tempfile::tempdir().unwrap();
        let make_target = |tid: u32, dir: &std::path::Path| {
            let mut tcfg = StorageTargetConfig::miniaturized_for_test(dir);
            tcfg.target_id = TargetId(tid);
            tcfg.virtual_slices = 2;
            tcfg.workers = 1;
            tcfg.direct_io = false;
            tcfg.sync_wal = false;
            tcfg.sync_data_on_write = false;
            tcfg.buffer_pool_config.super_region_bytes = 64 * 1024 * 1024;
            tcfg.buffer_pool_config.super_region_count = 1;
            tcfg
        };
        let t1 = Arc::new(
            StorageTarget::open_with_kv(
                make_target(1, td1.path()),
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );
        let t2 = Arc::new(
            StorageTarget::open_with_kv(
                make_target(2, td2.path()),
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );

        let chunk_id = ChunkId::new(zulufs_common::InodeId(7), 0);
        let payload = vec![0x5Au8; 128 * 1024];
        let ver = ChunkVersion::new(ChainEpoch(2), zulufs_common::SliceSeq(1));
        for t in [&t1, &t2] {
            t.install_full_chunk_snapshot_scoped(
                ChainId(1),
                chunk_id,
                ver,
                0,
                &payload,
                HopChannel::AdminBg,
            )
            .await
            .unwrap();
        }

        // Corrupt T1's durable segment file to trigger silent bit-rot repair during scrub.
        let t1_cfg = t1.config();
        let layout = t1_cfg.segment_layout().unwrap();
        let mut corrupted = false;
        for sid in 0..2u8 {
            let p = t1_cfg.durable_segment_path(SliceId(sid), 0);
            if p.exists() {
                let mut f = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&p)
                    .unwrap();
                f.seek(SeekFrom::Start(layout.data_file_offset(0))).unwrap();
                f.write_all(&[0xFF; 64]).unwrap();
                f.sync_all().unwrap();
                corrupted = true;
                break;
            }
        }
        assert!(corrupted);

        let s2 = StorageRpcServer::start_with_autonomy(
            StorageRpcServerConfig {
                target_id: TargetId(2),
                host_id: zulufs_common::HostId(2),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: Vec::new(),
                boot_instance_id: 2,
                heartbeat_interval: Duration::from_secs(60),
            },
            Arc::clone(&t2),
            Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024),
            StorageAutonomyConfig {
                enabled: false,
                ..StorageAutonomyConfig::default()
            },
        )
        .await
        .unwrap();
        let s2_ep = s2.endpoint().as_str().to_owned();

        let make_ct = |table_epoch: u64, chain_epoch: u64, s1_ep: &str| {
            let mut chains = BTreeMap::new();
            chains.insert(
                ChainId(1),
                ChainEntry {
                    chain_id: ChainId(1),
                    chain_epoch: ChainEpoch(chain_epoch),
                    members: vec![TargetId(1), TargetId(2)],
                    last_serving: vec![TargetId(1), TargetId(2)],
                    tail_learner: None,
                    read_only_degraded: false,
                },
            );
            let mut targets = BTreeMap::new();
            targets.insert(
                TargetId(1),
                TargetInfo {
                    target_id: TargetId(1),
                    host_id: zulufs_common::HostId(1),
                    rack_id: RackId(1),
                    endpoint: s1_ep.to_owned(),
                    state: zulufs_common::TargetState::HealthyActive,
                    capacity_bytes: 1024 * 1024,
                    free_bytes: 1024 * 1024,
                    boot_instance_id: 1,
                },
            );
            targets.insert(
                TargetId(2),
                TargetInfo {
                    target_id: TargetId(2),
                    host_id: zulufs_common::HostId(2),
                    rack_id: RackId(2),
                    endpoint: s2_ep.clone(),
                    state: zulufs_common::TargetState::HealthyActive,
                    capacity_bytes: 1024 * 1024,
                    free_bytes: 1024 * 1024,
                    boot_instance_id: 2,
                },
            );
            ChainTable {
                table_epoch,
                active_alloc_view_id: 1,
                chains,
                targets,
            }
        };

        struct EpochLagMeta {
            target_keys: Arc<Mutex<HashMap<TargetId, [u8; 32]>>>,
            t1_endpoint: Arc<Mutex<String>>,
            polls: Arc<AtomicUsize>,
            stale: ChainTable,
            fresh: ChainTable,
        }
        impl RpcHandler for EpochLagMeta {
            fn handle_rpc(
                &self,
                ctx: RpcContext,
                payload: Bytes,
            ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
                let target_keys = Arc::clone(&self.target_keys);
                let t1_endpoint = Arc::clone(&self.t1_endpoint);
                let t1_endpoint_reg = Arc::clone(&self.t1_endpoint);
                let polls = Arc::clone(&self.polls);
                let stale = self.stale.clone();
                let fresh = self.fresh.clone();
                let patch_t1 = move |mut ct: ChainTable| {
                    let ep = t1_endpoint.lock().clone();
                    if let Some(ti) = ct.targets.get_mut(&TargetId(1)) {
                        ti.endpoint = ep;
                    }
                    ct
                };
                Box::pin(async move {
                    let op = RpcOpCode::from_u16(ctx.header.op_code)
                        .ok_or_else(|| ZulufsError::InvalidArgument("unknown op".into()))?;
                    let req_nonce: [u8; 16] = payload[9..25].try_into().expect("16 bytes");
                    let inner = &payload[zulufs_common::CONTROL_AUTH_ENVELOPE_LEN..];
                    match op {
                        RpcOpCode::PlacementRegisterTarget => {
                            let req: RegisterTargetReq = zulufs_common::decode_compact(inner)?;
                            let key = zulufs_common::derive_target_node_key(
                                &default_node_auth_secret(),
                                req.target_id,
                                req.host_id,
                                req.rack_id,
                                &req.endpoint,
                            );
                            target_keys.lock().insert(req.target_id, key);
                            if req.target_id == TargetId(1) {
                                *t1_endpoint_reg.lock() = req.endpoint.clone();
                            }
                            let raw = zulufs_common::encode_compact(&RegisterTargetResp {
                                chain_table: patch_t1(stale),
                                active_alloc_view_id: 1,
                            })?;
                            Ok(Bytes::from(zulufs_common::seal_authenticated_response(
                                &key,
                                ctx.header.op_code,
                                ctx.header.auth_context(),
                                &req_nonce,
                                req.target_id,
                                &raw,
                            )))
                        }
                        RpcOpCode::PlacementTargetHeartbeat => {
                            let req: TargetHeartbeatReq = zulufs_common::decode_compact(inner)?;
                            let key = *target_keys.lock().get(&req.target_id).unwrap();
                            let raw = zulufs_common::encode_compact(&TargetHeartbeatResp {
                                heartbeat_seq: req.heartbeat_seq,
                                chain_table: patch_t1(stale),
                                active_alloc_view_id: 1,
                                lease_renewed: true,
                                coordinator_grace_ms: 1500,
                            })?;
                            Ok(Bytes::from(zulufs_common::seal_authenticated_response(
                                &key,
                                ctx.header.op_code,
                                ctx.header.auth_context(),
                                &req_nonce,
                                req.target_id,
                                &raw,
                            )))
                        }
                        RpcOpCode::PlacementGetWriteCapKey => {
                            let req: zulufs_common::GetWriteCapKeyReq =
                                zulufs_common::decode_compact(inner)?;
                            let key = *target_keys.lock().get(&req.target_id).unwrap();
                            let cap_key = zulufs_common::derive_write_cap_verifying_key(
                                &default_node_auth_secret(),
                            );
                            let raw = zulufs_common::encode_compact(
                                &zulufs_common::GetWriteCapKeyResp {
                                    masked_write_cap_key: mask_write_cap_key_for_target(
                                        &key,
                                        &req.mask_nonce,
                                        &cap_key,
                                    ),
                                },
                            )?;
                            Ok(Bytes::from(zulufs_common::seal_authenticated_response(
                                &key,
                                ctx.header.op_code,
                                ctx.header.auth_context(),
                                &req_nonce,
                                req.target_id,
                                &raw,
                            )))
                        }
                        RpcOpCode::PlacementGetPeerAuthKey => {
                            let req: GetPeerAuthKeyReq = zulufs_common::decode_compact(inner)?;
                            let (key, peer_verifying_keys) = {
                                let map = target_keys.lock();
                                let key = *map.get(&req.target_id).unwrap();
                                let pks = map
                                    .iter()
                                    .map(|(&tid, tk)| {
                                        (tid, zulufs_common::derive_target_peer_verifying_key(tk))
                                    })
                                    .collect();
                                (key, pks)
                            };
                            let peer_key = zulufs_common::derive_meta_storage_verifying_key(
                                &default_node_auth_secret(),
                            );
                            let raw = zulufs_common::encode_compact(&GetPeerAuthKeyResp {
                                masked_storage_peer_key: mask_storage_peer_key_for_target(
                                    &key,
                                    &req.mask_nonce,
                                    &peer_key,
                                ),
                                shard_cap_epochs: Vec::new(),
                                peer_verifying_keys,
                                inode_min_cap_gens: Vec::new(),
                            })?;
                            Ok(Bytes::from(zulufs_common::seal_authenticated_response(
                                &key,
                                ctx.header.op_code,
                                ctx.header.auth_context(),
                                &req_nonce,
                                req.target_id,
                                &raw,
                            )))
                        }
                        RpcOpCode::PlacementPollHealingTasks => {
                            let req: zulufs_common::PollHealingTasksReq =
                                zulufs_common::decode_compact(inner)?;
                            let key = *target_keys.lock().get(&req.target_id).unwrap();
                            let n = polls.fetch_add(1, Ordering::AcqRel);
                            let ct = if n == 0 {
                                patch_t1(stale)
                            } else {
                                patch_t1(fresh)
                            };
                            let raw = zulufs_common::encode_compact(
                                &zulufs_common::PollHealingTasksResp {
                                    tasks: Vec::new(),
                                    chain_table: ct,
                                    active_alloc_view_id: 1,
                                },
                            )?;
                            Ok(Bytes::from(zulufs_common::seal_authenticated_response(
                                &key,
                                ctx.header.op_code,
                                ctx.header.auth_context(),
                                &req_nonce,
                                req.target_id,
                                &raw,
                            )))
                        }
                        other => Err(ZulufsError::InvalidArgument(format!(
                            "unexpected EpochLagMeta op {other:?}"
                        ))),
                    }
                })
            }
        }

        let target_keys = Arc::new(Mutex::new(HashMap::new()));
        let t1_endpoint = Arc::new(Mutex::new("127.0.0.1:1".to_owned()));
        let polls_ref = Arc::new(AtomicUsize::new(0));
        let meta_tcp = TcpTransport::new();
        let meta_ep = meta_tcp
            .bind_and_serve(
                "127.0.0.1:0",
                Arc::new(EpochLagMeta {
                    target_keys,
                    t1_endpoint,
                    polls: Arc::clone(&polls_ref),
                    stale: make_ct(10, 2, "127.0.0.1:1"),
                    fresh: make_ct(12, 3, "127.0.0.1:1"),
                }),
                None,
            )
            .await
            .unwrap();

        let s1 = StorageRpcServer::start_with_autonomy(
            StorageRpcServerConfig {
                target_id: TargetId(1),
                host_id: zulufs_common::HostId(1),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: vec![meta_ep],
                boot_instance_id: 1,
                heartbeat_interval: Duration::from_secs(60),
            },
            Arc::clone(&t1),
            Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024),
            StorageAutonomyConfig {
                enabled: false,
                ..StorageAutonomyConfig::default()
            },
        )
        .await
        .unwrap();

        // Install T2's lease at table_epoch=12, chain_epoch=3 (serving_since=3) right before scrub.
        s2.set_test_lease_and_table(make_ct(12, 3, s1.endpoint().as_str()));

        let report = s1.run_scrubber_pass(Duration::ZERO).await.unwrap();
        assert!(report.bitmap_report.is_consistent());
        assert_eq!(report.corrupt_chunks_detected, 1);
        assert!(
            report.repair_errors.is_empty(),
            "expected empty repair_errors after refresh+retry, got {:?}; report={report:?}",
            report.repair_errors
        );
        assert_eq!(report.chunks_repaired, 1, "report={report:?}");
        assert!(
            polls_ref.load(Ordering::Acquire) >= 2,
            "expected scrubber to retry chain-table refresh after stale epoch"
        );

        s1.shutdown();
        s2.shutdown();
        meta_tcp.shutdown();
    }

    #[tokio::test]
    async fn cycle31_fetch_chunk_raw_rejects_oversized_logical_len_and_hydrate_validates_old_head()
    {
        use zulufs_common::{CraqFetchChunkRawReq, CraqFetchChunkRawResp};
        use zulufs_transport::SimulatedRdmaBackend;

        struct TestPeerHandler {
            kib: usize,
        }
        impl RpcHandler for TestPeerHandler {
            fn handle_rpc(
                &self,
                ctx: RpcContext,
                payload: Bytes,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Bytes>> + Send + '_>>
            {
                let kib = self.kib;
                Box::pin(async move {
                    if RpcOpCode::from_u16(ctx.header.op_code) != Some(RpcOpCode::CraqFetchChunkRaw)
                    {
                        return Err(ZulufsError::InvalidArgument("unexpected op".into()));
                    }
                    let req: CraqFetchChunkRawReq = zulufs_common::decode_compact(&payload)?;
                    if req.chunk_id.chunk_index == 1 {
                        // Malicious peer claiming logical_byte_len = u32::MAX.
                        let data = vec![0xAAu8; 4 * kib];
                        return zulufs_common::encode_compact_bytes(&CraqFetchChunkRawResp {
                            chunk_id: req.chunk_id,
                            committed_version: ChunkVersion::new(
                                ChainEpoch(1),
                                zulufs_common::SliceSeq(1),
                            ),
                            tier: zulufs_common::SlotTier::TinyKv,
                            logical_byte_len: u32::MAX,
                            truncate_seq: 0,
                            bytes_read: data.len() as u32,
                            checksums: local_to_wire_checksums(&WriteChecksums::compute(0, &data)),
                            inline_data: Some(data),
                        });
                    }
                    // Valid 128 KiB chunk.
                    let full = vec![0x55u8; 128 * kib];
                    let slice = Bytes::copy_from_slice(&full);
                    let cs = local_to_wire_checksums(&WriteChecksums::compute(0, &slice));
                    if let Some(win) = req.rma_window {
                        ctx.rma
                            .rma_write_to_remote(
                                ctx.peer_instance_id,
                                win,
                                0,
                                zulufs_transport::RmaWriteSource::Inline(slice),
                            )
                            .await?;
                        zulufs_common::encode_compact_bytes(&CraqFetchChunkRawResp {
                            chunk_id: req.chunk_id,
                            committed_version: ChunkVersion::new(
                                ChainEpoch(1),
                                zulufs_common::SliceSeq(1),
                            ),
                            tier: zulufs_common::SlotTier::TinyKv,
                            logical_byte_len: full.len() as u32,
                            truncate_seq: 0,
                            bytes_read: full.len() as u32,
                            checksums: cs,
                            inline_data: None,
                        })
                    } else {
                        zulufs_common::encode_compact_bytes(&CraqFetchChunkRawResp {
                            chunk_id: req.chunk_id,
                            committed_version: ChunkVersion::new(
                                ChainEpoch(1),
                                zulufs_common::SliceSeq(1),
                            ),
                            tier: zulufs_common::SlotTier::TinyKv,
                            logical_byte_len: full.len() as u32,
                            truncate_seq: 0,
                            bytes_read: full.len() as u32,
                            checksums: cs,
                            inline_data: Some(full),
                        })
                    }
                })
            }
        }

        let kib = 1024usize;
        let peer_tcp = TcpTransport::new();
        let peer_ep = peer_tcp
            .bind_and_serve("127.0.0.1:0", Arc::new(TestPeerHandler { kib }), None)
            .await
            .unwrap();

        let client_tcp = TcpTransport::new();
        let cfg = DualModeConfig::default();
        let sim_rdma = SimulatedRdmaBackend::new(Arc::clone(&client_tcp), cfg.rdma_rpc_timeout);
        let transport = DualModeTransport::with_rma(client_tcp, sim_rdma, cfg);
        let pool =
            zulufs_io::AlignedBufferPool::new(zulufs_io::BufferPoolConfig::default()).unwrap();
        let ino = InodeId::new(HomeShardId(0), 3101).unwrap();
        let other_ino = InodeId::new(HomeShardId(0), 9999).unwrap();

        // 1. Oversized logical_byte_len = u32::MAX rejected before allocating.
        let err_huge = crate::craq::pipeline::fetch_chunk_raw_from_peer_bounded(
            &transport,
            &pool,
            HopChannel::AdminBg,
            &peer_ep,
            ChainId(1),
            ChainEpoch(1),
            ChunkId::new(ino, 1),
            0,
            u32::MAX,
            0,
            128 * kib,
            true,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err_huge, ZulufsError::InvalidArgument(_)),
            "expected InvalidArgument on logical_byte_len=u32::MAX, got {err_huge:?}"
        );

        // 2. Finite 96 KiB cap on 128 KiB peer returns QuotaExceeded.
        let err_cap = crate::craq::pipeline::fetch_chunk_raw_from_peer_bounded(
            &transport,
            &pool,
            HopChannel::AdminBg,
            &peer_ep,
            ChainId(1),
            ChainEpoch(1),
            ChunkId::new(ino, 0),
            0,
            u32::MAX,
            0,
            96 * kib,
            true,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err_cap, ZulufsError::QuotaExceeded(_)),
            "expected QuotaExceeded on 96 KiB cap vs 128 KiB peer, got {err_cap:?}"
        );

        // 3. StorageRevokeWriteCap persists wci/ and wcs/ across StorageRpcServer restart.
        let kv = Arc::new(MemoryEngine::new());
        let td = tempfile::tempdir().unwrap();
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
        tcfg.target_id = TargetId(1);
        tcfg.virtual_slices = 4;
        tcfg.workers = 2;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        let t1 = Arc::new(
            StorageTarget::open_with_kv(
                tcfg.clone(),
                Arc::clone(&kv),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );
        let srv1 = StorageRpcServer::start(
            StorageRpcServerConfig {
                target_id: TargetId(1),
                host_id: zulufs_common::HostId(1),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: Vec::new(),
                boot_instance_id: 1,
                heartbeat_interval: Duration::from_secs(60),
            },
            t1,
        )
        .await
        .unwrap();
        let cap_seed = [0x11u8; 32];
        let cap_vk = zulufs_common::ed25519_public_key(&cap_seed);
        let meta_seed = [0x22u8; 32];
        let meta_vk = zulufs_common::ed25519_public_key(&meta_seed);
        srv1.set_write_cap_key_for_test(Some(cap_vk), true);
        srv1.set_storage_peer_key_for_test(Some(meta_vk), true);

        let rev_req = StorageRevokeWriteCapReq {
            shard_id: HomeShardId(0),
            inode_min_cap_gen: Some((ino, 5)),
            min_shard_cap_epoch: Some(3),
            retention_until_ms: current_wall_ms().saturating_add(120_000),
        };
        let inner = zulufs_common::encode_compact(&rev_req).unwrap();
        let hdr = WireFrameHeader::new(
            RpcOpCode::StorageRevokeWriteCap as u16,
            WIRE_FLAG_HAS_AUTH_ENVELOPE,
            1,
            ChainEpoch(1),
            ChunkVersion::ZERO,
            0,
            0,
        );
        let sealed = seal_storage_peer_payload(
            StoragePeerSender::Meta,
            &meta_seed,
            TargetId(1),
            RpcOpCode::StorageRevokeWriteCap as u16,
            hdr.auth_context(),
            current_wall_ms(),
            &inner,
        );
        let _: Bytes = transport
            .call_rpc(srv1.endpoint(), hdr, Bytes::from(sealed))
            .await
            .unwrap();
        srv1.shutdown();

        // Restart StorageRpcServer on the same KV engine.
        let t2 = Arc::new(
            StorageTarget::open_with_kv(
                tcfg,
                Arc::clone(&kv),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );
        let srv2 = StorageRpcServer::start(
            StorageRpcServerConfig {
                target_id: TargetId(1),
                host_id: zulufs_common::HostId(1),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: Vec::new(),
                boot_instance_id: 2,
                heartbeat_interval: Duration::from_secs(60),
            },
            t2,
        )
        .await
        .unwrap();
        srv2.set_write_cap_key_for_test(Some(cap_vk), true);
        let exp = current_wall_ms().saturating_add(60_000);
        let old_inode_cap =
            WriteCapToken::sign(&cap_seed, ino, 0, ChainId(1), 0, 4, 3, Some(4096), exp);
        assert!(matches!(
            srv2.enforce_write_cap(
                Some(&old_inode_cap),
                ChainId(1),
                ChunkId::new(ino, 0),
                false,
                0,
                4096
            ),
            Err(ZulufsError::PermissionDenied(_))
        ));
        let old_epoch_cap = WriteCapToken::sign(
            &cap_seed,
            other_ino,
            0,
            ChainId(1),
            0,
            0,
            2,
            Some(4096),
            exp,
        );
        assert!(matches!(
            srv2.enforce_write_cap(
                Some(&old_epoch_cap),
                ChainId(1),
                ChunkId::new(other_ino, 0),
                false,
                0,
                4096
            ),
            Err(ZulufsError::PermissionDenied(_))
        ));
        let fresh_cap =
            WriteCapToken::sign(&cap_seed, ino, 0, ChainId(1), 0, 5, 3, Some(4096), exp);
        assert!(
            srv2.enforce_write_cap(
                Some(&fresh_cap),
                ChainId(1),
                ChunkId::new(ino, 0),
                false,
                0,
                4096
            )
            .is_ok()
        );

        srv2.shutdown();
        transport.tcp().shutdown();
        peer_tcp.shutdown();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cycle32_concurrent_write_cap_revocations_never_regress_persisted_floors() {
        let kv = Arc::new(MemoryEngine::new());
        let td = tempfile::tempdir().unwrap();
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
        tcfg.target_id = TargetId(1);
        tcfg.virtual_slices = 4;
        tcfg.workers = 2;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        let t1 = Arc::new(
            StorageTarget::open_with_kv(
                tcfg.clone(),
                Arc::clone(&kv),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );
        let srv1 = StorageRpcServer::start(
            StorageRpcServerConfig {
                target_id: TargetId(1),
                host_id: zulufs_common::HostId(1),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: Vec::new(),
                boot_instance_id: 1,
                heartbeat_interval: Duration::from_secs(60),
            },
            t1,
        )
        .await
        .unwrap();
        let cap_seed = [0x31u8; 32];
        let cap_vk = zulufs_common::ed25519_public_key(&cap_seed);
        let meta_seed = [0x32u8; 32];
        let meta_vk = zulufs_common::ed25519_public_key(&meta_seed);
        srv1.set_write_cap_key_for_test(Some(cap_vk), true);
        srv1.set_storage_peer_key_for_test(Some(meta_vk), true);

        let tcp = TcpTransport::new();
        let transport = DualModeTransport::tcp_only(Arc::clone(&tcp), DualModeConfig::default());
        let ino = InodeId::new(HomeShardId(0), 3201).unwrap();
        let mut set = tokio::task::JoinSet::new();
        for i in 1u64..=32 {
            let tr = Arc::clone(&transport);
            let ep = srv1.endpoint().clone();
            let cap_gen = if i % 2 == 0 { 100 + i } else { 10 + i };
            let epoch = if i % 2 == 0 { 50 + i } else { 5 + i };
            set.spawn(async move {
                let req = StorageRevokeWriteCapReq {
                    shard_id: HomeShardId(0),
                    inode_min_cap_gen: Some((ino, cap_gen)),
                    min_shard_cap_epoch: Some(epoch),
                    retention_until_ms: current_wall_ms().saturating_add(120_000 + i * 1_000),
                };
                let inner = zulufs_common::encode_compact(&req).unwrap();
                let hdr = WireFrameHeader::new(
                    RpcOpCode::StorageRevokeWriteCap as u16,
                    WIRE_FLAG_HAS_AUTH_ENVELOPE,
                    i,
                    ChainEpoch(1),
                    ChunkVersion::ZERO,
                    0,
                    0,
                );
                let sealed = seal_storage_peer_payload(
                    StoragePeerSender::Meta,
                    &meta_seed,
                    TargetId(1),
                    RpcOpCode::StorageRevokeWriteCap as u16,
                    hdr.auth_context(),
                    current_wall_ms(),
                    &inner,
                );
                tr.call_rpc(&ep, hdr, Bytes::from(sealed)).await.unwrap();
            });
        }
        while let Some(res) = set.join_next().await {
            res.unwrap();
        }
        srv1.shutdown();

        let (loaded_inodes, loaded_shards) = StorageTarget::open_with_kv(
            tcfg,
            Arc::clone(&kv),
            IoDriver::with_default_portable().unwrap(),
        )
        .await
        .unwrap()
        .meta_store()
        .load_write_cap_revocations(&*kv, current_wall_ms())
        .await
        .unwrap();
        assert_eq!(loaded_inodes.get(&ino).map(|&(g, _)| g), Some(132));
        assert_eq!(loaded_shards.get(&HomeShardId(0)).copied(), Some(82));
        tcp.shutdown();
    }

    #[tokio::test]
    async fn cycle32_storage_peer_and_delete_auth_rejects_replayed_nonces() {
        let kv = Arc::new(MemoryEngine::new());
        let td = tempfile::tempdir().unwrap();
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
        tcfg.target_id = TargetId(1);
        tcfg.virtual_slices = 4;
        tcfg.workers = 2;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        let t1 = Arc::new(
            StorageTarget::open_with_kv(
                tcfg,
                Arc::clone(&kv),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );
        let srv = StorageRpcServer::start(
            StorageRpcServerConfig {
                target_id: TargetId(1),
                host_id: zulufs_common::HostId(1),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: Vec::new(),
                boot_instance_id: 1,
                heartbeat_interval: Duration::from_secs(60),
            },
            t1,
        )
        .await
        .unwrap();
        let meta_seed = [0x44u8; 32];
        let meta_vk = zulufs_common::ed25519_public_key(&meta_seed);
        srv.set_storage_peer_key_for_test(Some(meta_vk), true);
        let cid = ChainId(1);
        let mut targets = std::collections::BTreeMap::new();
        targets.insert(
            TargetId(1),
            zulufs_common::TargetInfo {
                target_id: TargetId(1),
                host_id: zulufs_common::HostId(1),
                rack_id: zulufs_common::RackId(1),
                endpoint: srv.endpoint().as_str().to_owned(),
                state: zulufs_common::TargetState::HealthyActive,
                capacity_bytes: 1024 * 1024 * 1024,
                free_bytes: 1024 * 1024 * 1024,
                boot_instance_id: 1,
            },
        );
        let mut chains = std::collections::BTreeMap::new();
        chains.insert(
            cid,
            zulufs_common::ChainEntry {
                chain_id: cid,
                chain_epoch: ChainEpoch(1),
                members: vec![TargetId(1)],
                tail_learner: None,
                read_only_degraded: false,
                last_serving: vec![TargetId(1)],
            },
        );
        let ct = ChainTable {
            table_epoch: 1,
            targets,
            chains,
            active_alloc_view_id: 1,
        };
        srv.apply_fresh_chain_table(ct);
        let now_mono = srv.state.read().now_mono_ms();
        srv.state.write().lease = Some(TargetLeaseAnchor::with_defaults(TargetId(1), 1, now_mono));

        let tcp = TcpTransport::new();
        let ino = InodeId::new(HomeShardId(0), 3202).unwrap();
        let ops: Vec<(RpcOpCode, Vec<u8>)> = vec![
            (
                RpcOpCode::StorageRevokeWriteCap,
                zulufs_common::encode_compact(&StorageRevokeWriteCapReq {
                    shard_id: HomeShardId(0),
                    inode_min_cap_gen: Some((ino, 2)),
                    min_shard_cap_epoch: None,
                    retention_until_ms: current_wall_ms().saturating_add(120_000),
                })
                .unwrap(),
            ),
            (
                RpcOpCode::StorageTombstoneRedirected,
                zulufs_common::encode_compact(&StorageTombstoneRedirectedReq {
                    chain_id: cid,
                    chain_epoch: ChainEpoch(1),
                    chunk_id: ChunkId::new(ino, 1),
                    new_chain_id: cid,
                    freeze_only: true,
                })
                .unwrap(),
            ),
            (
                RpcOpCode::StorageTruncateChunk,
                zulufs_common::encode_compact(&StorageTruncateChunkReq {
                    chain_id: cid,
                    chain_epoch: ChainEpoch(1),
                    chunk_id: ChunkId::new(ino, 2),
                    new_len: 0,
                    truncate_seq: 1,
                })
                .unwrap(),
            ),
            (
                RpcOpCode::StorageDeleteChunk,
                zulufs_common::encode_compact(&StorageDeleteChunkReq {
                    chain_id: cid,
                    chain_epoch: ChainEpoch(1),
                    chunk_id: ChunkId::new(ino, 3),
                    cutoff_truncate_seq: None,
                })
                .unwrap(),
            ),
        ];

        for (idx, (op, inner)) in ops.into_iter().enumerate() {
            let hdr = WireFrameHeader::new(
                op as u16,
                WIRE_FLAG_HAS_AUTH_ENVELOPE,
                (idx as u64) * 10 + 1,
                ChainEpoch(1),
                ChunkVersion::ZERO,
                0,
                0,
            )
            .with_chain_scope(cid, ChainEpoch(1), false);
            let sealed = Bytes::from(seal_storage_peer_payload(
                StoragePeerSender::Meta,
                &meta_seed,
                TargetId(1),
                op as u16,
                hdr.auth_context(),
                current_wall_ms(),
                &inner,
            ));
            let first_res = tcp
                .call_rpc_frame(srv.endpoint(), hdr, sealed.clone(), Duration::from_secs(5))
                .await;
            assert!(
                matches!(first_res, Ok(_) | Err(ZulufsError::ChunkNotFound(_))),
                "first {op:?} must pass auth (got {first_res:?})"
            );
            let hdr2 = WireFrameHeader::new(
                op as u16,
                WIRE_FLAG_HAS_AUTH_ENVELOPE,
                (idx as u64) * 10 + 2,
                ChainEpoch(1),
                ChunkVersion::ZERO,
                0,
                0,
            )
            .with_chain_scope(cid, ChainEpoch(1), false);
            let err = tcp
                .call_rpc_frame(srv.endpoint(), hdr2, sealed, Duration::from_secs(5))
                .await
                .unwrap_err();
            assert!(
                matches!(err, ZulufsError::PermissionDenied(_)),
                "replayed {op:?} must return PermissionDenied, got {err:?}"
            );
        }

        srv.shutdown();
        tcp.shutdown();
    }

    #[tokio::test]
    async fn cycle32_tombstone_rejects_client_destructive_cross_chunk_and_stale_tseq() {
        let kv = Arc::new(MemoryEngine::new());
        let td = tempfile::tempdir().unwrap();
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
        tcfg.target_id = TargetId(1);
        tcfg.virtual_slices = 4;
        tcfg.workers = 2;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        let t1 = Arc::new(
            StorageTarget::open_with_kv(
                tcfg,
                Arc::clone(&kv),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .unwrap(),
        );
        let srv = StorageRpcServer::start(
            StorageRpcServerConfig {
                target_id: TargetId(1),
                host_id: zulufs_common::HostId(1),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: Vec::new(),
                boot_instance_id: 1,
                heartbeat_interval: Duration::from_secs(60),
            },
            Arc::clone(&t1),
        )
        .await
        .unwrap();
        let cap_key = [0x51u8; 32];
        let cap_vk = zulufs_common::ed25519_public_key(&cap_key);
        let meta_seed = [0x52u8; 32];
        let meta_vk = zulufs_common::ed25519_public_key(&meta_seed);
        srv.set_write_cap_key_for_test(Some(cap_vk), true);
        srv.set_storage_peer_key_for_test(Some(meta_vk), true);

        let cid = ChainId(1);
        let mut targets = std::collections::BTreeMap::new();
        targets.insert(
            TargetId(1),
            zulufs_common::TargetInfo {
                target_id: TargetId(1),
                host_id: zulufs_common::HostId(1),
                rack_id: zulufs_common::RackId(1),
                endpoint: srv.endpoint().as_str().to_owned(),
                state: zulufs_common::TargetState::HealthyActive,
                capacity_bytes: 1024 * 1024 * 1024,
                free_bytes: 1024 * 1024 * 1024,
                boot_instance_id: 1,
            },
        );
        let mut chains = std::collections::BTreeMap::new();
        chains.insert(
            cid,
            zulufs_common::ChainEntry {
                chain_id: cid,
                chain_epoch: ChainEpoch(1),
                members: vec![TargetId(1)],
                tail_learner: None,
                read_only_degraded: false,
                last_serving: vec![TargetId(1)],
            },
        );
        let ct = ChainTable {
            table_epoch: 1,
            targets,
            chains,
            active_alloc_view_id: 1,
        };
        srv.apply_fresh_chain_table(ct);
        let now_mono = srv.state.read().now_mono_ms();
        srv.state.write().lease = Some(TargetLeaseAnchor::with_defaults(TargetId(1), 1, now_mono));

        let ino = InodeId::new(HomeShardId(0), 3203).unwrap();
        let chunk0 = ChunkId::new(ino, 0);
        let chunk1 = ChunkId::new(ino, 1);
        let tcp = TcpTransport::new();
        let exp = current_wall_ms().saturating_add(60_000);
        let cap_c0_tseq1 =
            WriteCapToken::sign(&cap_key, ino, 0, cid, 1, 1, 0, Some(96 * 1024), exp);
        let cap_c0_tseq2 =
            WriteCapToken::sign(&cap_key, ino, 0, cid, 2, 1, 0, Some(96 * 1024), exp);

        // Seed chunk0 with truncate_seq = 2 so stale tseq=1 can be tested.
        let data = vec![0xABu8; 4096];
        let cs = local_to_wire_checksums(&WriteChecksums::compute(0, &data));
        let write_inner = zulufs_common::encode_compact(&StorageWriteChunkReq {
            chain_id: cid,
            chain_epoch: ChainEpoch(1),
            chunk_id: chunk0,
            offset: 0,
            len: data.len() as u32,
            truncate_seq: 2,
            min_valid_truncate_seq: 0,
            commit_immediately: true,
            stream_id: 0,
            stream_base_offset: None,
            checksums: cs,
            inline_data: Some(data),
            rma_window: None,
        })
        .unwrap();
        let write_payload = Bytes::from(zulufs_common::prepend_write_cap(
            &cap_c0_tseq2,
            &write_inner,
        ));
        let whdr = WireFrameHeader::new(
            RpcOpCode::StorageWriteChunk as u16,
            WIRE_FLAG_HAS_WRITE_CAP,
            1,
            ChainEpoch(1),
            ChunkVersion::ZERO,
            0,
            0,
        )
        .with_chain_scope(cid, ChainEpoch(1), false);
        tcp.call_rpc_frame(srv.endpoint(), whdr, write_payload, Duration::from_secs(5))
            .await
            .unwrap();

        let send_cap_tomb =
            |req_id: u64, cap: &WriteCapToken, req: StorageTombstoneRedirectedReq| {
                let tcp = Arc::clone(&tcp);
                let ep = srv.endpoint().clone();
                let cap = *cap;
                async move {
                    let inner = zulufs_common::encode_compact(&req).unwrap();
                    let payload = Bytes::from(zulufs_common::prepend_write_cap(&cap, &inner));
                    let hdr = WireFrameHeader::new(
                        RpcOpCode::StorageTombstoneRedirected as u16,
                        WIRE_FLAG_HAS_WRITE_CAP,
                        req_id,
                        ChainEpoch(1),
                        ChunkVersion::ZERO,
                        0,
                        0,
                    )
                    .with_chain_scope(cid, ChainEpoch(1), false);
                    tcp.call_rpc_frame(&ep, hdr, payload, Duration::from_secs(5))
                        .await
                }
            };

        // 1. Destructive freeze_only = false with WriteCapToken rejected.
        assert!(matches!(
            send_cap_tomb(
                2,
                &cap_c0_tseq2,
                StorageTombstoneRedirectedReq {
                    chain_id: cid,
                    chain_epoch: ChainEpoch(1),
                    chunk_id: chunk0,
                    new_chain_id: ChainId(9),
                    freeze_only: false,
                },
            )
            .await
            .unwrap_err(),
            ZulufsError::PermissionDenied(_)
        ));
        // 2. freeze_only = true with new_chain_id != chain_id rejected.
        assert!(matches!(
            send_cap_tomb(
                3,
                &cap_c0_tseq2,
                StorageTombstoneRedirectedReq {
                    chain_id: cid,
                    chain_epoch: ChainEpoch(1),
                    chunk_id: chunk0,
                    new_chain_id: ChainId(9),
                    freeze_only: true,
                },
            )
            .await
            .unwrap_err(),
            ZulufsError::PermissionDenied(_)
        ));
        // 3. Cross-chunk freeze on chunk 1 with 96 KiB cap (chunk 0 only) rejected.
        assert!(matches!(
            send_cap_tomb(
                4,
                &cap_c0_tseq2,
                StorageTombstoneRedirectedReq {
                    chain_id: cid,
                    chain_epoch: ChainEpoch(1),
                    chunk_id: chunk1,
                    new_chain_id: cid,
                    freeze_only: true,
                },
            )
            .await
            .unwrap_err(),
            ZulufsError::QuotaExceeded(_) | ZulufsError::PermissionDenied(_)
        ));
        // 4. Stale truncate_seq = 1 < local chunk0 truncate_seq = 2 rejected.
        assert!(matches!(
            send_cap_tomb(
                5,
                &cap_c0_tseq1,
                StorageTombstoneRedirectedReq {
                    chain_id: cid,
                    chain_epoch: ChainEpoch(1),
                    chunk_id: chunk0,
                    new_chain_id: cid,
                    freeze_only: true,
                },
            )
            .await
            .unwrap_err(),
            ZulufsError::PermissionDenied(_)
        ));
        // 5. Valid chunk-0, fresh truncate_seq = 2, freeze_only = true, new_chain_id == chain_id succeeds.
        send_cap_tomb(
            6,
            &cap_c0_tseq2,
            StorageTombstoneRedirectedReq {
                chain_id: cid,
                chain_epoch: ChainEpoch(1),
                chunk_id: chunk0,
                new_chain_id: cid,
                freeze_only: true,
            },
        )
        .await
        .unwrap();

        srv.shutdown();
        tcp.shutdown();
    }

    #[tokio::test]
    async fn cycle33_write_cap_enforces_chain_chunk_and_redirect_flag_isolation() {
        let kv = Arc::new(MemoryEngine::new());
        let td = tempfile::tempdir().unwrap();
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
        tcfg.target_id = TargetId(1);
        tcfg.virtual_slices = 4;
        tcfg.workers = 1;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        let driver = IoDriver::with_default_portable().unwrap();
        let target = Arc::new(StorageTarget::open_with_kv(tcfg, kv, driver).await.unwrap());
        let srv = StorageRpcServer::start(
            StorageRpcServerConfig {
                target_id: TargetId(1),
                host_id: zulufs_common::HostId(1),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: Vec::new(),
                boot_instance_id: 33,
                heartbeat_interval: Duration::from_secs(60),
            },
            target,
        )
        .await
        .unwrap();
        let cap_key = zulufs_common::derive_write_cap_signing_seed(
            &zulufs_common::default_node_auth_secret(),
        );
        let cap_vk = zulufs_common::derive_write_cap_verifying_key(
            &zulufs_common::default_node_auth_secret(),
        );
        srv.set_write_cap_key_for_test(Some(cap_vk), true);

        let ino = InodeId::new(HomeShardId(0), 3301).unwrap();
        let chunk0 = ChunkId::new(ino, 0);
        let chunk1 = ChunkId::new(ino, 1);
        let exp = current_wall_ms().saturating_add(60_000);
        let normal_c1 =
            WriteCapToken::sign(&cap_key, ino, 0, ChainId(1), 0, 0, 0, Some(96 * 1024), exp);
        let zero_chain =
            WriteCapToken::sign(&cap_key, ino, 0, ChainId(0), 0, 0, 0, Some(96 * 1024), exp);
        let redirect_c2 = WriteCapToken::sign_with_flags(
            &cap_key,
            ino,
            0,
            ChainId(2),
            0,
            0,
            0,
            zulufs_common::WRITE_CAP_FLAG_REDIRECT_HYDRATE,
            96 * 1024,
            exp,
        );

        assert!(
            srv.enforce_write_cap(Some(&normal_c1), ChainId(1), chunk0, false, 0, 4096)
                .is_ok()
        );
        assert!(matches!(
            srv.enforce_write_cap(Some(&normal_c1), ChainId(2), chunk0, false, 0, 4096),
            Err(ZulufsError::PermissionDenied(msg)) if msg.contains("chain mismatch")
        ));
        assert!(matches!(
            srv.enforce_write_cap(Some(&normal_c1), ChainId(1), chunk1, false, 0, 4096),
            Err(ZulufsError::PermissionDenied(msg)) if msg.contains("chunk_index mismatch")
        ));
        assert!(matches!(
            srv.enforce_write_cap(Some(&normal_c1), ChainId(1), chunk0, true, 0, 4096),
            Err(ZulufsError::PermissionDenied(msg)) if msg.contains("redirect flag mismatch")
        ));
        assert!(matches!(
            srv.enforce_write_cap(Some(&zero_chain), ChainId(0), chunk0, false, 0, 4096),
            Err(ZulufsError::PermissionDenied(msg)) if msg.contains("missing authorized chain")
        ));
        assert!(matches!(
            srv.enforce_write_cap(Some(&redirect_c2), ChainId(2), chunk0, false, 0, 4096),
            Err(ZulufsError::PermissionDenied(msg)) if msg.contains("redirect flag mismatch")
        ));
        assert!(matches!(
            srv.enforce_write_cap(Some(&redirect_c2), ChainId(3), chunk0, true, 0, 4096),
            Err(ZulufsError::PermissionDenied(msg)) if msg.contains("chain mismatch")
        ));
        assert!(
            srv.enforce_write_cap(Some(&redirect_c2), ChainId(2), chunk0, true, 0, 4096)
                .is_ok()
        );
        assert!(
            srv.enforce_write_cap_for_tombstone(Some(&normal_c1), ChainId(1), chunk0, None)
                .is_ok()
        );
        assert!(matches!(
            srv.enforce_write_cap_for_tombstone(Some(&normal_c1), ChainId(2), chunk0, None),
            Err(ZulufsError::PermissionDenied(_))
        ));
        assert!(matches!(
            srv.enforce_write_cap_for_tombstone(Some(&redirect_c2), ChainId(2), chunk0, None),
            Err(ZulufsError::PermissionDenied(_))
        ));
        assert!(matches!(
            srv.enforce_write_cap_for_tombstone(Some(&zero_chain), ChainId(0), chunk0, None),
            Err(ZulufsError::PermissionDenied(msg)) if msg.contains("missing authorized chain")
        ));
        srv.shutdown();
    }
}
