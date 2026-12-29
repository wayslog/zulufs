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

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use zulufs_common::{
    CHUNK_SIZE_BYTES, CHUNK_STATE_REDIRECTED_TOMBSTONE, ChainEpoch, ChainId, ChainTable, ChunkId,
    ChunkKvBatchGetItemResp, ChunkKvBatchGetReq, ChunkKvBatchGetResp, ChunkKvDeleteReq,
    ChunkKvDeleteResp, ChunkKvGetReq, ChunkKvGetResp, ChunkKvPutReq, ChunkKvPutResp, ChunkVersion,
    CraqCommittedVersionItem, CraqQueryCommittedVersionReq, CraqQueryCommittedVersionResp,
    DetachTailLearnerReq, DetachTailLearnerResp, GetChainTableReq, GetChainTableResp, HostId,
    RegisterTargetReq, RegisterTargetResp, ReportFatalIoReq, ReportFatalIoResp,
    ReportHealthAndWitnessReq, ReportHealthAndWitnessResp, Result, RpcOpCode, StorageChunkRecord,
    StorageDeleteChunkReq, StorageListChunksResp, StorageReadChunkReq, StorageReadChunkResp,
    StorageTombstoneRedirectedReq, StorageTruncateChunkReq, StorageWriteChunkReq,
    TINY_KV_MAX_BYTES, TargetHeartbeatReq, TargetHeartbeatResp, TargetId, TargetLeaseAnchor,
    WireFrameHeader, ZulufsError,
};
use zulufs_io::{BufClass, HopChannel};
use zulufs_kv::KvEngine;
use zulufs_transport::{
    DedupDecision, DualModeConfig, DualModeTransport, EndpointAddr, PrePayloadEpochChecker,
    PrePayloadEpochResult, RpcContext, RpcDedupCache, RpcHandler, TcpTransport,
};

use crate::craq::chain_healing::ensure_chain_spliced;
use crate::craq::pipeline::{
    fetch_chunk_raw_from_peer, local_to_wire_checksums, wire_to_local_checksums,
};
use crate::craq::{ChunkHeadCoordinator, SpliceGate, TailCommitQueue, VersionArbiterBatcher};
use crate::ephemeral::{
    BackgroundSpillHandle, Tier0DramRing, Tier0DramRingConfig, Tier0GetOutcome,
};
use crate::scrubber::{BackgroundScrubber, ScrubReport};
use crate::worker::slice_state::touched_subblock_mask;
use crate::worker::{ReadRangeReq, StorageTarget, WriteChecksums};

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

struct LeaseAndTopology {
    origin: Instant,
    /// `None` at boot until initial `RegisterTarget` + `TargetHeartbeat` ACK (`ADR-0012`).
    lease: Option<TargetLeaseAnchor>,
    chain_table: ChainTable,
    /// Per-chain continuous-membership `serving_since_epoch`.
    serving_since: HashMap<ChainId, ChainEpoch>,
    cached_meta_leader: Option<EndpointAddr>,
}

impl LeaseAndTopology {
    fn new() -> Self {
        Self {
            origin: Instant::now(),
            lease: None,
            chain_table: ChainTable::default(),
            serving_since: HashMap::new(),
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
    buf: Vec<u8>,
    last_touch: Instant,
}

const MAX_STAGED_CHUNK_KV_BYTES: usize = 128 * 1024 * 1024;
const MAX_STAGED_CHUNK_KV_STREAMS: usize = 64;
const INITIAL_STAGED_CHUNK_KV_CAP: usize = 8 * 1024 * 1024;
const MAX_BATCH_INLINE_CHUNK_KV_BYTES: usize = 512 * 1024;

type ChunkKvStageKey = (u128, zulufs_common::ChunkKvKey, u64);

struct StagedChunkKv {
    total_len: usize,
    expected_next_offset: usize,
    buf: Vec<u8>,
    ttl_ms: Option<u64>,
    last_touch: Instant,
}

fn chunk_kv_staging_admits(
    staging: &HashMap<ChunkKvStageKey, StagedChunkKv>,
    stage_key: &ChunkKvStageKey,
    total_len: usize,
) -> bool {
    let (active_streams, cur_bytes) = staging
        .iter()
        .filter(|(k, _)| *k != stage_key)
        .fold((0usize, 0usize), |(cnt, bytes), (_, v)| {
            (cnt + 1, bytes.saturating_add(v.total_len))
        });
    active_streams < MAX_STAGED_CHUNK_KV_STREAMS
        && cur_bytes.saturating_add(total_len) <= MAX_STAGED_CHUNK_KV_BYTES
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

/// Networked `StorageTarget` server with `TargetLeaseAnchor` fencing, `PlacementGroup` heartbeats,
/// and full 3-replica CRAQ replication / `VersionArbiter` / healing / scrubber integration.
pub struct StorageRpcServer<K: KvEngine> {
    target: Arc<StorageTarget<K>>,
    config: StorageRpcServerConfig,
    endpoint: OnceLock<EndpointAddr>,
    tcp: Arc<TcpTransport>,
    meta_client: Arc<DualModeTransport>,
    peer_client: Arc<DualModeTransport>,
    state: Arc<RwLock<LeaseAndTopology>>,
    dedup: Arc<RpcDedupCache>,
    head_coord: Arc<ChunkHeadCoordinator>,
    tail_queue: Arc<TailCommitQueue>,
    splice_gate: Arc<SpliceGate>,
    arbiter: Arc<VersionArbiterBatcher>,
    last_4a_seq: Mutex<HashMap<ChainId, u64>>,
    /// Locally tripped `4b` slow-learner circuit breakers keyed by `(chain_id, chain_epoch, learner_tid)` (`P1-2`).
    detached_4b: Arc<Mutex<HashSet<(ChainId, ChainEpoch, TargetId)>>>,
    /// Per-chain `Tail` commit vs `4b` pre-promotion cut gate (`B-P0-2`).
    tail_4b_gates: Mutex<HashMap<ChainId, Arc<tokio::sync::RwLock<()>>>>,
    /// `E_4b` epochs sealed on `Tail` during final `4b -> Serving` promotion handoff (`B-P0-2`).
    sealed_4b_epochs: Arc<RwLock<HashSet<(ChainId, ChainEpoch)>>>,
    heartbeat_seq: AtomicU64,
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
    /// Background high-watermark async NVMe spill worker handle for [`Self::dram_ring`].
    dram_spill_handle: Mutex<Option<BackgroundSpillHandle>>,
}

impl<K: KvEngine> StorageRpcServer<K> {
    /// Starts the `StorageRpcServer`, binds TCP `Control` + `BulkData` lanes, registers with
    /// `PlacementGroup`, and launches the background `TargetHeartbeatLoop`.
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
        let tcp = TcpTransport::new();
        let meta_cfg = DualModeConfig {
            tcp_rpc_timeout: Duration::from_millis(500),
            ..DualModeConfig::default()
        };
        let meta_client = DualModeTransport::tcp_only(TcpTransport::new(), meta_cfg);
        let peer_cfg = DualModeConfig {
            tcp_rpc_timeout: Duration::from_secs(5),
            ..DualModeConfig::default()
        };
        let peer_client = DualModeTransport::tcp_only(TcpTransport::new(), peer_cfg);
        let state = Arc::new(RwLock::new(LeaseAndTopology::new()));
        let dedup = Arc::new(RpcDedupCache::new(4096));
        let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);

        let dram_ring = Arc::new(Tier0DramRing::try_new(dram_ring_config)?);
        let dram_spill_handle = dram_ring.spawn_bg_spill_worker(Arc::clone(&target));

        let server = Arc::new(Self {
            target,
            config: config.clone(),
            endpoint: OnceLock::new(),
            tcp: Arc::clone(&tcp),
            meta_client,
            peer_client,
            state,
            dedup,
            head_coord: Arc::new(ChunkHeadCoordinator::new()),
            tail_queue: Arc::new(TailCommitQueue::new()),
            splice_gate: Arc::new(SpliceGate::new()),
            arbiter: Arc::new(VersionArbiterBatcher::new()),
            last_4a_seq: Mutex::new(HashMap::new()),
            detached_4b: Arc::new(Mutex::new(HashSet::new())),
            tail_4b_gates: Mutex::new(HashMap::new()),
            sealed_4b_epochs: Arc::new(RwLock::new(HashSet::new())),
            heartbeat_seq: AtomicU64::new(1),
            shutdown_tx,
            refresh_lock: tokio::sync::Mutex::new(()),
            stream_staging: Mutex::new(HashMap::new()),
            chunk_kv_staging: Mutex::new(HashMap::new()),
            spill_read_cache: Mutex::new(HashMap::new()),
            spill_cache_gen: Box::new(std::array::from_fn(|_| AtomicU64::new(0))),
            dram_ring,
            dram_spill_handle: Mutex::new(Some(dram_spill_handle)),
        });

        let handler: Arc<dyn RpcHandler> = Arc::new(ServerHandlerAdapter(Arc::clone(&server)));
        let checker: Arc<dyn PrePayloadEpochChecker> =
            Arc::new(ServerEpochChecker(Arc::clone(&server)));
        let bound_ep = tcp
            .bind_and_serve(&config.bind_addr, handler, Some(checker))
            .await?;
        let _ = server.endpoint.set(bound_ep);

        if !server.config.meta_endpoints.is_empty() {
            server.register_and_heartbeat_once().await?;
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
    pub fn dram_ring(&self) -> &Arc<Tier0DramRing> {
        &self.dram_ring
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
        let mut st = self.state.write();
        let was_readable = st.is_locally_readable();
        st.update_chain_table(self.config.target_id, table, was_readable);
        self.prune_stale_4b_state(&st.chain_table);
    }

    pub(crate) fn tail_4b_gate(&self, chain_id: ChainId) -> Arc<tokio::sync::RwLock<()>> {
        let mut g = self.tail_4b_gates.lock();
        Arc::clone(
            g.entry(chain_id)
                .or_insert_with(|| Arc::new(tokio::sync::RwLock::new(()))),
        )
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
        if !st.is_locally_readable() {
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
        if !valid_role || req_epoch != entry.chain_epoch {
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
    /// Spawns a `1.5 s` watchdog that detaches the learner via Meta if promotion stalls/crashes.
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
                _ = tokio::time::sleep(Duration::from_millis(1_500)) => {}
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
                    reason: "4b promotion watchdog timed out after 1.5s".into(),
                };
                if let Ok(resp) = call_meta_leader_shared::<_, DetachTailLearnerResp>(
                    &meta_client,
                    &state,
                    &meta_endpoints,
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
        let scrubber = BackgroundScrubber::new(Arc::clone(&self.target), throttle_per_chunk);
        scrubber
            .run_full_scrub(|chain_id, chunk_id, expected_ver, len| async move {
                let (peers, epoch) = {
                    let st = self.state.read();
                    let Some(entry) = st.chain_table.chains.get(&chain_id) else {
                        return Err(ZulufsError::EntryNotFound(format!(
                            "chain {chain_id:?} missing for scrub repair"
                        )));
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
                let mut last_err =
                    ZulufsError::EntryNotFound("no healthy CRAQ peer available for repair".into());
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
                        Err(e) => last_err = e,
                    }
                }
                Err(last_err)
            })
            .await
    }

    /// Returns whether this `StorageTarget`'s local `1.5 s` `TargetLeaseAnchor` is currently readable.
    pub fn is_locally_readable(&self) -> bool {
        self.state.read().is_locally_readable()
    }

    /// Directly installs a `ChainTable` and refreshes lease (useful in standalone unit tests).
    pub fn set_test_lease_and_table(&self, table: ChainTable) {
        let mut st = self.state.write();
        let was_readable = st.is_locally_readable();
        let now = st.now_mono_ms();
        st.update_lease_monotonic(TargetLeaseAnchor::with_defaults(
            self.config.target_id,
            self.config.boot_instance_id,
            now,
        ));
        st.update_chain_table(self.config.target_id, table, was_readable);
    }

    /// Registers this target with `PlacementGroup` and completes an initial quorum-verified heartbeat.
    pub async fn register_and_heartbeat_once(&self) -> Result<()> {
        let total = self.target.config().total_drive_bytes;
        let free = self.compute_free_bytes();
        let reg_req = RegisterTargetReq {
            target_id: self.config.target_id,
            host_id: self.config.host_id,
            rack_id: zulufs_common::RackId(self.config.host_id.0 as u16),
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
        self.send_heartbeat_once().await
    }

    /// Sends one node-local `CLOCK_MONOTONIC`-anchored `TargetHeartbeat` to `PlacementGroup` Leader.
    pub async fn send_heartbeat_once(&self) -> Result<()> {
        let total = self.target.config().total_drive_bytes;
        let free = self.compute_free_bytes();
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
        if resp.heartbeat_seq == seq {
            let mut st = self.state.write();
            let was_readable = st.is_locally_readable();
            if resp.lease_renewed {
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
            }
            st.update_chain_table(self.config.target_id, resp.chain_table, was_readable);
            self.prune_stale_4b_state(&st.chain_table);
        }
        Ok(())
    }

    /// Singleflight-coalesced `ChainTable` pull from `PlacementGroup` (invoked on
    /// `req_epoch > local_epoch` or explicit topology sync). Skips a duplicate RPC ONLY when a
    /// concurrent caller already advanced `table_epoch` while we waited on `refresh_lock`.
    pub async fn refresh_chain_table(&self) -> Result<()> {
        if self.config.meta_endpoints.is_empty() {
            return Ok(());
        }
        let epoch_before = self.state.read().chain_table.table_epoch;
        let _guard = self.refresh_lock.lock().await;
        if epoch_before > 0 && self.state.read().chain_table.table_epoch > epoch_before {
            return Ok(());
        }
        let resp: GetChainTableResp = tokio::time::timeout(
            Duration::from_secs(2),
            self.call_meta_leader(
                RpcOpCode::PlacementGetChainTable,
                &GetChainTableReq { min_epoch: None },
            ),
        )
        .await
        .map_err(|_| {
            ZulufsError::TransportClosed("PlacementGetChainTable refresh timed out".into())
        })??;
        {
            let mut st = self.state.write();
            let was_readable = st.is_locally_readable();
            st.update_chain_table(self.config.target_id, resp.chain_table, was_readable);
            self.prune_stale_4b_state(&st.chain_table);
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
        call_meta_leader_shared(
            &self.meta_client,
            &self.state,
            &self.config.meta_endpoints,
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
        if !st.is_locally_readable() {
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
        if entry.head() != Some(self.config.target_id) || req_epoch != entry.chain_epoch {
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
        if !st.is_locally_readable() {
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
        if !entry.members.contains(&self.config.target_id) || req_epoch != entry.chain_epoch {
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
        if !st.is_locally_readable() {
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
        if !is_mem || req_epoch != entry.chain_epoch {
            return Err(ZulufsError::StaleChainEpoch {
                expected: entry.chain_epoch,
                actual: req_epoch,
            });
        }
        Ok(())
    }

    /// Validates `Read-Any` access: live local `TargetLeaseAnchor` + active member + continuous
    /// `serving_since <= req_epoch <= entry.chain_epoch` (`ADR-0012`).
    pub(crate) fn validate_read_any(&self, chain_id: ChainId, req_epoch: ChainEpoch) -> Result<()> {
        let st = self.state.read();
        if !st.is_locally_readable() {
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

    async fn handle_rpc_inner(&self, ctx: RpcContext, payload: Bytes) -> Result<Bytes> {
        if ctx.via_tcp_fallback {
            ctx.rma.fence_peer_rdma(ctx.peer_instance_id);
        }
        let op = RpcOpCode::from_u16(ctx.header.op_code).ok_or_else(|| {
            ZulufsError::InvalidArgument(format!("unknown storage op_code {}", ctx.header.op_code))
        })?;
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
                let req: StorageTruncateChunkReq = zulufs_common::decode_compact(&payload)?;
                self.validate_head_write(req.chain_id, req.chain_epoch)?;
                let resp = self.replicate_truncate_as_head(&req).await?;
                Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
            }
            RpcOpCode::StorageTombstoneRedirected => {
                let req: StorageTombstoneRedirectedReq = zulufs_common::decode_compact(&payload)?;
                self.validate_replica_admin(req.chain_id, req.chain_epoch)?;
                let _guard = self
                    .head_coord()
                    .lock_subblocks(req.chain_id, req.chunk_id, u32::MAX)
                    .await;
                self.validate_replica_admin(req.chain_id, req.chain_epoch)?;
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
            RpcOpCode::CraqCommitClean => self.handle_craq_commit_clean(payload).await,
            RpcOpCode::CraqQueryCommittedVersion => {
                self.handle_craq_query_committed_version(payload).await
            }
            RpcOpCode::CraqSplicePendingDirty => {
                self.handle_craq_splice_pending_dirty(payload).await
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
            RpcOpCode::CraqForwardTruncate => self.handle_craq_forward_truncate(payload).await,
            RpcOpCode::CraqForwardDelete => self.handle_craq_forward_delete(payload).await,
            RpcOpCode::ChunkKvPut => self.handle_chunk_kv_put(&ctx, payload).await,
            RpcOpCode::ChunkKvGet => self.handle_chunk_kv_get(&ctx, payload).await,
            RpcOpCode::ChunkKvDelete => self.handle_chunk_kv_delete(payload).await,
            RpcOpCode::ChunkKvBatchGet => self.handle_chunk_kv_batch_get(&ctx, payload).await,
            RpcOpCode::StorageListChunks => self.handle_storage_list_chunks().await,
            other => Err(ZulufsError::InvalidArgument(format!(
                "unsupported StorageRpcServer op_code {other:?}"
            ))),
        }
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
        let resp = CraqQueryCommittedVersionResp {
            chain_epoch: active_ep,
            items,
        };
        Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
    }

    async fn exec_read_chunk(&self, ctx: &RpcContext, req: StorageReadChunkReq) -> Result<Bytes> {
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

        let (committed_version, tier, logical_byte_len, data) = if dirty_overlap {
            if tail_tid_opt == Some(self.config.target_id) {
                // P1-4: Tail self-short-circuit (wait for `spliced_epoch`, ZERO self-RPC deadlock!).
                ensure_chain_spliced(self, req.chain_id, active_ep).await?;
                let rd = self
                    .read_local_with_bitrot_failover(
                        req.chain_id,
                        active_ep,
                        req.chunk_id,
                        req.offset,
                        req.len,
                        req.min_valid_truncate_seq,
                        &peers_for_failover,
                    )
                    .await?;
                (rd.committed_version, rd.tier, rd.logical_byte_len, rd.data)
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
                    let rd = self
                        .read_local_with_bitrot_failover(
                            req.chain_id,
                            active_ep,
                            req.chunk_id,
                            req.offset,
                            req.len,
                            req.min_valid_truncate_seq,
                            &peers_for_failover,
                        )
                        .await?;
                    (rd.committed_version, rd.tier, rd.logical_byte_len, rd.data)
                } else {
                    let (raw_meta, bytes) = fetch_chunk_raw_from_peer(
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
                    (
                        raw_meta.committed_version,
                        raw_meta.tier,
                        raw_meta.logical_byte_len,
                        bytes,
                    )
                }
            } else {
                let rd = self
                    .read_local_with_bitrot_failover(
                        req.chain_id,
                        active_ep,
                        req.chunk_id,
                        req.offset,
                        req.len,
                        req.min_valid_truncate_seq,
                        &peers_for_failover,
                    )
                    .await?;
                (rd.committed_version, rd.tier, rd.logical_byte_len, rd.data)
            }
        } else {
            let rd = self
                .read_local_with_bitrot_failover(
                    req.chain_id,
                    active_ep,
                    req.chunk_id,
                    req.offset,
                    req.len,
                    req.min_valid_truncate_seq,
                    &peers_for_failover,
                )
                .await?;
            (rd.committed_version, rd.tier, rd.logical_byte_len, rd.data)
        };

        // Check #2 (`ADR-0012`): re-verify local TargetLeaseAnchor & chain membership
        // AFTER async disk/TinyKV read completes and BEFORE every `rma_write_to_remote`!
        self.validate_read_any(req.chain_id, req.chain_epoch)?;

        let checksums = Some(local_to_wire_checksums(&WriteChecksums::compute(
            req.offset, &data,
        )));
        let bytes_read = data.len() as u32;
        let inline_data = if let Some(win) = req.rma_window {
            if !data.is_empty() {
                let mut off = 0usize;
                while off < data.len() {
                    self.validate_read_any(req.chain_id, req.chain_epoch)?;
                    let step = (data.len() - off).min(zulufs_common::SUBBLOCK_SIZE_BYTES);
                    let mut pinned = self
                        .target
                        .pool()
                        .alloc(HopChannel::ReadStaging, BufClass::for_len(step)?)?;
                    pinned[..step].copy_from_slice(&data[off..off + step]);
                    let frozen = pinned.freeze_len(step)?;
                    let slice_bytes = Bytes::copy_from_slice(&frozen[..]);
                    ctx.rma
                        .rma_write_to_remote(ctx.peer_instance_id, win, off as u32, slice_bytes)
                        .await?;
                    drop(frozen);
                    off += step;
                }
            }
            None
        } else {
            if data.len() > TINY_KV_MAX_BYTES {
                return Err(ZulufsError::InvalidArgument(format!(
                    "StorageReadChunk inline response {} B exceeds 64 KiB TINY_KV_MAX_BYTES; rma_window required",
                    data.len()
                )));
            }
            Some(data.to_vec())
        };

        let resp = StorageReadChunkResp {
            chunk_id: req.chunk_id,
            committed_version,
            tier,
            logical_byte_len,
            bytes_read,
            inline_data,
            checksums,
        };
        Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
    }

    #[allow(clippy::too_many_arguments)]
    async fn read_local_with_bitrot_failover(
        &self,
        chain_id: ChainId,
        active_ep: ChainEpoch,
        chunk_id: ChunkId,
        offset: u32,
        len: u32,
        min_valid_truncate_seq: u32,
        peers: &[EndpointAddr],
    ) -> Result<crate::worker::ReadRangeResp> {
        match self
            .target
            .read_range_scoped(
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
                        let _ = self
                            .target
                            .repair_chunk_in_place_scoped(
                                chain_id,
                                chunk_id,
                                raw_meta.committed_version,
                                &full_bytes,
                            )
                            .await;
                        let start = (offset as usize).min(full_bytes.len());
                        let end = (offset as usize)
                            .saturating_add(len as usize)
                            .min(full_bytes.len());
                        return Ok(crate::worker::ReadRangeResp {
                            chunk_id,
                            committed_version: raw_meta.committed_version,
                            tier: raw_meta.tier,
                            logical_byte_len: raw_meta.logical_byte_len,
                            truncate_seq: raw_meta.truncate_seq,
                            data: full_bytes.slice(start..end),
                        });
                    }
                }
                Err(err)
            }
            Err(other) => Err(other),
        }
    }

    async fn exec_stream_subblock(&self, ctx: &RpcContext, payload: Bytes) -> Result<Bytes> {
        let req: StorageWriteChunkReq = zulufs_common::decode_compact(&payload)?;
        self.validate_head_write(req.chain_id, req.chain_epoch)?;
        let data = self.fetch_write_bytes(ctx, &req).await?;
        let checksums = wire_to_local_checksums(&req.checksums, req.offset, &data)?;
        checksums.verify(req.offset, &data)?;

        let key = (
            ctx.peer_instance_id,
            req.chain_id,
            req.chunk_id,
            req.stream_id,
        );
        let now = Instant::now();
        let commit_snapshot: Option<(u32, Vec<u8>)> = {
            let mut map = self.stream_staging.lock();
            map.retain(|_, v| now.saturating_duration_since(v.last_touch) < STREAM_STAGING_TTL);

            let total_staged_bytes: usize = map.values().map(|s| s.buf.len()).sum();
            let (base_offset, cur_len, is_new) = match map.get(&key) {
                Some(existing) => (existing.base_offset, existing.buf.len(), false),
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
                        buf: Vec::new(),
                        last_touch: now,
                    },
                );
            }
            let entry = map.get_mut(&key).expect("inserted or existing above");
            if rel_end > cur_len {
                entry.buf.resize(rel_end, 0);
            }
            entry.buf[rel_off..rel_end].copy_from_slice(&data);
            entry.last_touch = now;
            if req.commit_immediately {
                Some((base_offset, entry.buf.clone()))
            } else {
                None
            }
        };

        if let Some((base_offset, full_buf)) = commit_snapshot {
            // Re-validate TargetLeaseAnchor + Head ChainEpoch after async RMA pull and before
            // replicating across the chain so a deposed/lease-expired Head never commits stale data.
            self.validate_head_write(req.chain_id, req.chain_epoch)?;
            let full_bytes = Bytes::from(full_buf);
            let full_cs = WriteChecksums::compute(base_offset, &full_bytes);
            let mut synth_req = req.clone();
            synth_req.offset = base_offset;
            synth_req.len = full_bytes.len() as u32;
            synth_req.commit_immediately = true;
            // Retain staged stream until replication succeeds so retrying the final subblock
            // after a transient error commits the complete chunk rather than only the tail!
            let wresp = self
                .replicate_write_as_head(&synth_req, full_bytes, full_cs)
                .await?;
            self.stream_staging.lock().remove(&key);
            return Ok(Bytes::from(zulufs_common::encode_compact(&wresp)?));
        }
        Ok(Bytes::new())
    }

    async fn fetch_write_bytes(
        &self,
        ctx: &RpcContext,
        req: &StorageWriteChunkReq,
    ) -> Result<Bytes> {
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
            return Ok(Bytes::copy_from_slice(inline));
        }
        if len == 0 {
            return Ok(Bytes::new());
        }
        let win = req.rma_window.ok_or_else(|| {
            ZulufsError::InvalidArgument(
                "StorageWriteChunkReq requires inline_data or rma_window".into(),
            )
        })?;
        let mut out = Vec::with_capacity(len);
        let mut off = 0u32;
        while off < req.len {
            let step = (req.len - off).min(zulufs_common::SUBBLOCK_SIZE_BYTES as u32);
            let slice = ctx
                .rma
                .rma_read_from_remote(ctx.peer_instance_id, win, off, step)
                .await?;
            out.extend_from_slice(&slice);
            off = off.saturating_add(step);
        }
        Ok(Bytes::from(out))
    }

    async fn exec_write_chunk(&self, ctx: &RpcContext, payload: Bytes) -> Result<Bytes> {
        let req: StorageWriteChunkReq = zulufs_common::decode_compact(&payload)?;
        self.validate_head_write(req.chain_id, req.chain_epoch)?;
        let data = self.fetch_write_bytes(ctx, &req).await?;
        // Re-validate TargetLeaseAnchor + Head ChainEpoch after async RMA pull and before write!
        self.validate_head_write(req.chain_id, req.chain_epoch)?;
        let checksums = wire_to_local_checksums(&req.checksums, req.offset, &data)?;
        let wresp = self.replicate_write_as_head(&req, data, checksums).await?;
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
            if let Some((total_len, 0, stage_key, false)) = staged_meta {
                // Fast admission pre-check before pulling a 2 MiB RMA window so `Busy` retries
                // avoid unnecessary data-plane bandwidth without evicting active streams.
                let mut staging = self.chunk_kv_staging.lock();
                let now = Instant::now();
                staging.retain(|_, v| {
                    now.saturating_duration_since(v.last_touch) < STREAM_STAGING_TTL
                });
                if !chunk_kv_staging_admits(&staging, &stage_key, total_len) {
                    return Err(ZulufsError::Busy(
                        "ChunkKv staging memory budget exhausted".into(),
                    ));
                }
            }
            let mut out = Vec::with_capacity(slice_len);
            let mut off = 0u32;
            while off < req.byte_len {
                let step = (req.byte_len - off).min(zulufs_common::SUBBLOCK_SIZE_BYTES as u32);
                let slice = ctx
                    .rma
                    .rma_read_from_remote(ctx.peer_instance_id, win, off, step)
                    .await?;
                out.extend_from_slice(&slice);
                off = off.saturating_add(step);
            }
            Bytes::from(out)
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
                    now.saturating_duration_since(v.last_touch) < STREAM_STAGING_TTL
                });

                if off == 0 {
                    // Non-evicting admission control (`[P1-R3-1]`): never cannibalize active
                    // non-expired streams (including an existing entry under `stage_key` if this
                    // competing Window 0 is rejected); reserve full `total_len` against the
                    // 128 MiB / 64-stream cap and return `Busy` when saturated.
                    if !chunk_kv_staging_admits(&staging, &stage_key, total_len) {
                        return Err(ZulufsError::Busy(
                            "ChunkKv staging memory budget exhausted".into(),
                        ));
                    }
                    let initial_cap = total_len.min(INITIAL_STAGED_CHUNK_KV_CAP).max(slice_len);
                    let mut buf = Vec::with_capacity(initial_cap);
                    buf.extend_from_slice(&slice_bytes);
                    staging.insert(
                        stage_key,
                        StagedChunkKv {
                            total_len,
                            expected_next_offset: slice_len,
                            buf,
                            ttl_ms: req.ttl_ms,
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
                    .rma_write_to_remote(ctx.peer_instance_id, win, off as u32, chunk)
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
            .get_pinned_or_spill(&self.target, key)
            .await?
        {
            Tier0GetOutcome::DramHit(pinned) => {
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
                    // Stream directly out of pinned Super-Region `FixedBufSlice` segments without
                    // materializing an extra full-block heap copy.
                    let mut seg_start = 0usize;
                    let mut rma_off = 0usize;
                    for seg in pinned.segments() {
                        let seg_len = seg.len();
                        let seg_end = seg_start + seg_len;
                        if seg_end > start && seg_start < end {
                            let lo = start.saturating_sub(seg_start);
                            let hi = (end - seg_start).min(seg_len);
                            let mut pos = lo;
                            while pos < hi {
                                let step = (hi - pos).min(zulufs_common::SUBBLOCK_SIZE_BYTES);
                                let chunk = Bytes::copy_from_slice(&seg[pos..pos + step]);
                                ctx.rma
                                    .rma_write_to_remote(
                                        ctx.peer_instance_id,
                                        win,
                                        rma_off as u32,
                                        chunk,
                                    )
                                    .await?;
                                rma_off += step;
                                pos += step;
                            }
                        }
                        seg_start = seg_end;
                        if seg_start >= end {
                            break;
                        }
                    }
                    None
                } else if let Some(cap) = opts.skip_oversized_inline {
                    if slice_len > cap || slice_len > zulufs_common::TINY_KV_MAX_BYTES {
                        None
                    } else {
                        Some(pinned.copy_range_to_bytes(start, end).to_vec())
                    }
                } else {
                    if slice_len > zulufs_common::TINY_KV_MAX_BYTES {
                        return Err(ZulufsError::InvalidArgument(format!(
                            "ChunkKvGet inline payload {slice_len} B exceeds TINY_KV_MAX_BYTES ({}) — use rma_window",
                            zulufs_common::TINY_KV_MAX_BYTES
                        )));
                    }
                    Some(pinned.copy_range_to_bytes(start, end).to_vec())
                };
                // Explicitly drop `pinned` (`DramDmaReadLease`) ONLY after RMA write completes!
                drop(pinned);
                Ok(ServedChunkKvItem {
                    hit: true,
                    from_dram: true,
                    byte_len: total_len as u32,
                    xxh3_64_digest: Some(digest),
                    inline_data,
                })
            }
            Tier0GetOutcome::SpillHit {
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
                    && total_len <= MAX_STAGED_CHUNK_KV_BYTES;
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
                            || cur_bytes.saturating_add(total_len) > MAX_STAGED_CHUNK_KV_BYTES)
                            && let Some(oldest) = cache
                                .iter()
                                .min_by_key(|(_, v)| v.last_touch)
                                .map(|(k, _)| *k)
                        {
                            if let Some(evicted) = cache.remove(&oldest) {
                                cur_bytes = cur_bytes.saturating_sub(evicted.data.len());
                            }
                        }
                        if cur_bytes.saturating_add(total_len) <= MAX_STAGED_CHUNK_KV_BYTES {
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
            Tier0GetOutcome::Miss => {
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
            .await?;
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

struct ServerHandlerAdapter<K: KvEngine>(Arc<StorageRpcServer<K>>);

async fn call_meta_leader_shared<Req: serde::Serialize, Resp: serde::de::DeserializeOwned>(
    meta_client: &Arc<DualModeTransport>,
    state: &Arc<RwLock<LeaseAndTopology>>,
    meta_endpoints: &[EndpointAddr],
    op: RpcOpCode,
    req: &Req,
) -> Result<Resp> {
    let payload = Bytes::from(zulufs_common::encode_compact(req)?);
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
    for round in 0..15 {
        let mut retry_immediately = false;
        for ep in candidates.clone() {
            let hdr =
                WireFrameHeader::new(op as u16, 0, 0, ChainEpoch(0), ChunkVersion::ZERO, 0, 0);
            match meta_client.call_rpc(&ep, hdr, payload.clone()).await {
                Ok(bytes) => {
                    state.write().cached_meta_leader = Some(ep);
                    return zulufs_common::decode_compact(&bytes);
                }
                Err(ZulufsError::NotLeader {
                    leader_addr: Some(addr),
                    ..
                }) => {
                    let lep = EndpointAddr::from(addr.as_str());
                    let moved_to_other = lep != ep;
                    state.write().cached_meta_leader = Some(lep.clone());
                    if let Some(pos) = candidates.iter().position(|c| c == &lep) {
                        candidates.remove(pos);
                    }
                    candidates.insert(0, lep);
                    if moved_to_other && round < 2 {
                        retry_immediately = true;
                    }
                    last_err = ZulufsError::NotLeader {
                        group_id: 0,
                        leader_id: None,
                        leader_addr: Some(addr),
                    };
                    break;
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
            match st.chain_table.chains.get(&chain_id) {
                None => PrePayloadEpochResult::RefreshNeeded(chain_id),
                Some(entry) => {
                    if req_epoch > entry.chain_epoch {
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
}
