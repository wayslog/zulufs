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

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use zulufs_common::{
    CHUNK_SIZE_BYTES, ChainEpoch, ChainId, ChainTable, ChunkId, ChunkVersion, GetChainTableReq,
    GetChainTableResp, HostId, RegisterTargetReq, RegisterTargetResp, Result, RpcOpCode,
    StorageDeleteChunkReq, StorageDeleteChunkResp, StorageReadChunkReq, StorageReadChunkResp,
    StorageTombstoneRedirectedReq, StorageTruncateChunkReq, StorageTruncateChunkResp,
    StorageWriteChunkReq, StorageWriteChunkResp, TargetHeartbeatReq, TargetHeartbeatResp, TargetId,
    TargetLeaseAnchor, WireFrameHeader, WireWriteChecksums, ZulufsError,
};
use zulufs_io::{BufClass, HopChannel};
use zulufs_kv::KvEngine;
use zulufs_transport::{
    DedupDecision, DualModeConfig, DualModeTransport, EndpointAddr, PrePayloadEpochChecker,
    PrePayloadEpochResult, RpcContext, RpcDedupCache, RpcHandler, TcpTransport,
};

use crate::worker::{
    DurableWriteReq, ReadRangeReq, StorageTarget, TruncateChunkReq, WriteChecksums,
};

const STREAM_STAGING_TTL: Duration = Duration::from_secs(30);
const REFRESH_COALESCE_WINDOW: Duration = Duration::from_millis(20);
const MAX_STAGED_STREAMS: usize = 32;
const MAX_STAGED_STREAM_BYTES: usize = 128 * 1024 * 1024;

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

/// Networked `StorageTarget` server with `TargetLeaseAnchor` fencing and `PlacementGroup` heartbeats.
pub struct StorageRpcServer<K: KvEngine> {
    target: Arc<StorageTarget<K>>,
    config: StorageRpcServerConfig,
    endpoint: OnceLock<EndpointAddr>,
    tcp: Arc<TcpTransport>,
    meta_client: Arc<DualModeTransport>,
    state: Arc<RwLock<LeaseAndTopology>>,
    dedup: Arc<RpcDedupCache>,
    heartbeat_seq: AtomicU64,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    refresh_lock: tokio::sync::Mutex<()>,
    last_refresh: Mutex<Option<Instant>>,
    /// Active multi-subblock streaming chunk assemblies keyed by `(peer_instance_id, chunk_id, stream_id)`.
    stream_staging: Mutex<HashMap<(u128, ChunkId, u64), StagedStream>>,
}

impl<K: KvEngine> StorageRpcServer<K> {
    /// Starts the `StorageRpcServer`, binds TCP `Control` + `BulkData` lanes, registers with
    /// `PlacementGroup`, and launches the background `TargetHeartbeatLoop`.
    pub async fn start(
        config: StorageRpcServerConfig,
        target: Arc<StorageTarget<K>>,
    ) -> Result<Arc<Self>> {
        let tcp = TcpTransport::new();
        let meta_cfg = DualModeConfig {
            tcp_rpc_timeout: Duration::from_millis(500),
            ..DualModeConfig::default()
        };
        let meta_client = DualModeTransport::tcp_only(TcpTransport::new(), meta_cfg);
        let state = Arc::new(RwLock::new(LeaseAndTopology::new()));
        let dedup = Arc::new(RpcDedupCache::new(4096));
        let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);

        let server = Arc::new(Self {
            target,
            config: config.clone(),
            endpoint: OnceLock::new(),
            tcp: Arc::clone(&tcp),
            meta_client,
            state,
            dedup,
            heartbeat_seq: AtomicU64::new(1),
            shutdown_tx,
            refresh_lock: tokio::sync::Mutex::new(()),
            last_refresh: Mutex::new(None),
            stream_staging: Mutex::new(HashMap::new()),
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
        let free = self.compute_free_bytes().await;
        let reg_req = RegisterTargetReq {
            target_id: self.config.target_id,
            host_id: self.config.host_id,
            endpoint: self.endpoint().as_str().to_owned(),
            boot_instance_id: self.config.boot_instance_id,
            total_bytes: total,
            free_bytes: free,
        };
        let t_send = self.state.read().now_mono_ms();
        let resp: RegisterTargetResp = self
            .call_meta_leader(RpcOpCode::PlacementRegisterTarget, &reg_req)
            .await?;
        {
            let mut st = self.state.write();
            let was_readable = st.is_locally_readable();
            st.update_lease_monotonic(TargetLeaseAnchor::with_defaults(
                self.config.target_id,
                self.config.boot_instance_id,
                t_send,
            ));
            st.update_chain_table(self.config.target_id, resp.chain_table, was_readable);
        }
        self.send_heartbeat_once().await
    }

    /// Sends one node-local `CLOCK_MONOTONIC`-anchored `TargetHeartbeat` to `PlacementGroup` Leader.
    pub async fn send_heartbeat_once(&self) -> Result<()> {
        let total = self.target.config().total_drive_bytes;
        let free = self.compute_free_bytes().await;
        let seq = self.heartbeat_seq.fetch_add(1, Ordering::Relaxed);
        let t_send = self.state.read().now_mono_ms();
        let req = TargetHeartbeatReq {
            target_id: self.config.target_id,
            boot_instance_id: self.config.boot_instance_id,
            heartbeat_seq: seq,
            free_bytes: free,
            total_bytes: total,
        };
        let resp: TargetHeartbeatResp = self
            .call_meta_leader(RpcOpCode::PlacementTargetHeartbeat, &req)
            .await?;
        if resp.heartbeat_seq == seq {
            let mut st = self.state.write();
            let was_readable = st.is_locally_readable();
            st.update_lease_monotonic(TargetLeaseAnchor::with_defaults(
                self.config.target_id,
                self.config.boot_instance_id,
                t_send,
            ));
            st.update_chain_table(self.config.target_id, resp.chain_table, was_readable);
        }
        Ok(())
    }

    /// Coalesced `ChainTable` pull from `PlacementGroup` (invoked on `req_epoch > local_epoch`).
    pub async fn refresh_chain_table(&self) -> Result<()> {
        if self.config.meta_endpoints.is_empty() {
            return Ok(());
        }
        let _guard = self.refresh_lock.lock().await;
        if let Some(last) = *self.last_refresh.lock()
            && last.elapsed() < REFRESH_COALESCE_WINDOW
        {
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
        }
        *self.last_refresh.lock() = Some(Instant::now());
        Ok(())
    }

    async fn compute_free_bytes(&self) -> u64 {
        let mut avail_2m: u64 = 0;
        for s in 0..self.target.config().virtual_slices {
            if let Ok(st) = self.target.slice_stats(zulufs_common::SliceId(s)).await {
                avail_2m =
                    avail_2m.saturating_add(u64::from(st.allocator.available_new_chunk_2m_units));
            }
        }
        avail_2m
            .saturating_mul(zulufs_common::SUBBLOCK_SIZE_BYTES as u64)
            .max(1)
    }

    async fn call_meta_leader<Req: serde::Serialize, Resp: serde::de::DeserializeOwned>(
        &self,
        op: RpcOpCode,
        req: &Req,
    ) -> Result<Resp> {
        let payload =
            Bytes::from(serde_json::to_vec(req).map_err(|e| ZulufsError::Codec(e.to_string()))?);
        let mut candidates = Vec::new();
        if let Some(cached) = self.state.read().cached_meta_leader.clone() {
            candidates.push(cached);
        }
        for ep in &self.config.meta_endpoints {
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
                match self.meta_client.call_rpc(&ep, hdr, payload.clone()).await {
                    Ok(bytes) => {
                        self.state.write().cached_meta_leader = Some(ep);
                        return serde_json::from_slice(&bytes)
                            .map_err(|e| ZulufsError::Codec(e.to_string()));
                    }
                    Err(ZulufsError::NotLeader {
                        leader_addr: Some(addr),
                        ..
                    }) => {
                        let lep = EndpointAddr::from(addr.as_str());
                        let moved_to_other = lep != ep;
                        self.state.write().cached_meta_leader = Some(lep.clone());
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

    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        self.tcp.shutdown();
    }

    /// Validates that this target holds a live `TargetLeaseAnchor`, is the active writable Head of
    /// `chain_id` at exact `req_epoch`, and that the chain is NOT `read_only_degraded` (`ADR-0012`).
    fn validate_head_write(&self, chain_id: ChainId, req_epoch: ChainEpoch) -> Result<()> {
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
    /// `StorageTruncateChunk`): requires a live local lease and active membership at exact `req_epoch`.
    fn validate_replica_admin(&self, chain_id: ChainId, req_epoch: ChainEpoch) -> Result<()> {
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

    /// Validates `Read-Any` access: live local `TargetLeaseAnchor` + active member + continuous
    /// `serving_since <= req_epoch <= entry.chain_epoch` (`ADR-0012`).
    fn validate_read_any(&self, chain_id: ChainId, req_epoch: ChainEpoch) -> Result<()> {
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
                let req: StorageReadChunkReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                // Check #1: pre-read lease + chain membership & epoch check.
                self.validate_read_any(req.chain_id, req.chain_epoch)?;

                let rd = self
                    .target
                    .read_range_fenced(
                        ReadRangeReq {
                            chunk_id: req.chunk_id,
                            offset: req.offset,
                            len: req.len,
                        },
                        req.min_valid_truncate_seq,
                    )
                    .await?;

                // Check #2 (`ADR-0012`): re-verify local TargetLeaseAnchor & chain membership
                // AFTER async disk/TinyKV read completes and BEFORE every `rma_write_to_remote`!
                self.validate_read_any(req.chain_id, req.chain_epoch)?;

                let bytes_read = rd.data.len() as u32;
                let inline_data = if let Some(win) = req.rma_window {
                    if !rd.data.is_empty() {
                        let mut off = 0usize;
                        while off < rd.data.len() {
                            self.validate_read_any(req.chain_id, req.chain_epoch)?;
                            let step =
                                (rd.data.len() - off).min(zulufs_common::SUBBLOCK_SIZE_BYTES);
                            let mut pinned = self
                                .target
                                .pool()
                                .alloc(HopChannel::ReadStaging, BufClass::for_len(step)?)?;
                            pinned[..step].copy_from_slice(&rd.data[off..off + step]);
                            let frozen = pinned.freeze_len(step)?;
                            let slice_bytes = Bytes::copy_from_slice(&frozen[..]);
                            ctx.rma
                                .rma_write_to_remote(
                                    ctx.peer_instance_id,
                                    win,
                                    off as u32,
                                    slice_bytes,
                                )
                                .await?;
                            drop(frozen);
                            off += step;
                        }
                    }
                    None
                } else {
                    Some(rd.data.to_vec())
                };

                let resp = StorageReadChunkResp {
                    chunk_id: rd.chunk_id,
                    committed_version: rd.committed_version,
                    tier: rd.tier,
                    logical_byte_len: rd.logical_byte_len,
                    bytes_read,
                    inline_data,
                };
                Ok(Bytes::from(
                    serde_json::to_vec(&resp).map_err(|e| ZulufsError::Codec(e.to_string()))?,
                ))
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
                let req: StorageDeleteChunkReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                self.validate_replica_admin(req.chain_id, req.chain_epoch)?;
                let deleted = self
                    .target
                    .delete_chunk_if_seq_lt(req.chunk_id, req.cutoff_truncate_seq)
                    .await?;
                Ok(Bytes::from(
                    serde_json::to_vec(&StorageDeleteChunkResp { deleted })
                        .map_err(|e| ZulufsError::Codec(e.to_string()))?,
                ))
            }
            RpcOpCode::StorageTruncateChunk => {
                let req: StorageTruncateChunkReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                self.validate_replica_admin(req.chain_id, req.chain_epoch)?;
                let resp = self
                    .target
                    .truncate_chunk(TruncateChunkReq {
                        chunk_id: req.chunk_id,
                        new_len: req.new_len,
                        truncate_seq: req.truncate_seq,
                    })
                    .await?;
                Ok(Bytes::from(
                    serde_json::to_vec(&StorageTruncateChunkResp {
                        old_len: resp.old_len,
                        new_len: resp.new_len,
                        freed_2m_subblocks: resp.freed_2m_subblocks,
                        zeroed_4k_sectors: resp.zeroed_4k_sectors,
                    })
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?,
                ))
            }
            RpcOpCode::StorageTombstoneRedirected => {
                let req: StorageTombstoneRedirectedReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                self.validate_replica_admin(req.chain_id, req.chain_epoch)?;
                self.target
                    .tombstone_redirected_chunk(req.chunk_id, req.new_chain_id, req.freeze_only)
                    .await?;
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
            other => Err(ZulufsError::InvalidArgument(format!(
                "unsupported StorageRpcServer op_code {other:?}"
            ))),
        }
    }

    async fn exec_stream_subblock(&self, ctx: &RpcContext, payload: Bytes) -> Result<Bytes> {
        let req: StorageWriteChunkReq =
            serde_json::from_slice(&payload).map_err(|e| ZulufsError::Codec(e.to_string()))?;
        self.validate_head_write(req.chain_id, req.chain_epoch)?;
        let data = self.fetch_write_bytes(ctx, &req).await?;
        let checksums = wire_to_local_checksums(&req.checksums, req.offset, &data)?;
        checksums.verify(req.offset, &data)?;

        let key = (ctx.peer_instance_id, req.chunk_id, req.stream_id);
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
            // persisting to disk so a deposed/lease-expired Head never commits stale-epoch data.
            self.validate_head_write(req.chain_id, req.chain_epoch)?;
            let wreq = DurableWriteReq::new(req.chunk_id, req.chain_epoch, base_offset, full_buf)
                .with_truncate_seq(req.truncate_seq)
                .with_min_valid_truncate_seq(req.min_valid_truncate_seq);
            // Retain staged stream until `write_durable` succeeds so retrying the final subblock
            // after a transient error commits the complete chunk rather than only the tail!
            let wresp = self.target.write_durable(wreq).await?;
            self.stream_staging.lock().remove(&key);
            return Ok(Bytes::from(
                serde_json::to_vec(&StorageWriteChunkResp {
                    chunk_id: wresp.chunk_id,
                    version: wresp.version,
                    tier: wresp.tier,
                    logical_byte_len: wresp.logical_byte_len,
                    committed: wresp.committed,
                })
                .map_err(|e| ZulufsError::Codec(e.to_string()))?,
            ));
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
        let req: StorageWriteChunkReq =
            serde_json::from_slice(&payload).map_err(|e| ZulufsError::Codec(e.to_string()))?;
        self.validate_head_write(req.chain_id, req.chain_epoch)?;
        let data = self.fetch_write_bytes(ctx, &req).await?;
        // Re-validate TargetLeaseAnchor + Head ChainEpoch after async RMA pull and before write!
        self.validate_head_write(req.chain_id, req.chain_epoch)?;
        let checksums = wire_to_local_checksums(&req.checksums, req.offset, &data)?;
        let wreq = DurableWriteReq {
            chunk_id: req.chunk_id,
            chain_epoch: req.chain_epoch,
            offset: req.offset,
            data,
            truncate_seq: req.truncate_seq,
            min_valid_truncate_seq: req.min_valid_truncate_seq,
            checksums,
            commit_immediately: req.commit_immediately,
        };
        let wresp = self.target.write_durable(wreq).await?;
        Ok(Bytes::from(
            serde_json::to_vec(&StorageWriteChunkResp {
                chunk_id: wresp.chunk_id,
                version: wresp.version,
                tier: wresp.tier,
                logical_byte_len: wresp.logical_byte_len,
                committed: wresp.committed,
            })
            .map_err(|e| ZulufsError::Codec(e.to_string()))?,
        ))
    }
}

fn wire_to_local_checksums(
    w: &WireWriteChecksums,
    offset: u32,
    data: &[u8],
) -> Result<WriteChecksums> {
    if data.is_empty() {
        return Ok(WriteChecksums::compute(offset, data));
    }
    if w.head_edge_crc32c.is_none()
        && w.interior_block_crc32c.is_empty()
        && w.tail_edge_crc32c.is_none()
    {
        return Err(ZulufsError::InvalidArgument(
            "non-empty durable write requires client-originated CRC32C checksums (ADR-0002)".into(),
        ));
    }
    Ok(WriteChecksums {
        head_edge_crc32c: w.head_edge_crc32c,
        interior_block_crc32c: w.interior_block_crc32c.clone(),
        tail_edge_crc32c: w.tail_edge_crc32c,
    })
}

struct ServerHandlerAdapter<K: KvEngine>(Arc<StorageRpcServer<K>>);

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
                    } else if req_epoch < entry.chain_epoch {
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
    use zulufs_common::{ChainEntry, InodeId, RackId, TargetInfo, TargetState};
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
        let srv = StorageRpcServer::start(
            StorageRpcServerConfig {
                target_id: TargetId(2),
                host_id: HostId(2),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: Vec::new(),
                boot_instance_id: 77,
                heartbeat_interval: Duration::from_secs(1),
            },
            target,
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
                Bytes::from(serde_json::to_vec(&rd_req).unwrap()),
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
                Bytes::from(serde_json::to_vec(&stale_del).unwrap()),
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
                Bytes::from(serde_json::to_vec(&ok_tomb).unwrap()),
            )
            .await
            .expect("Mid replica must accept StorageTombstoneRedirected at active epoch");

        // 4. Live-inode conditional delete (`cutoff = Some(5)`) MUST preserve `RedirectedTombstone`
        //    on a rotated sibling target (returning `ChunkRedirectedRefreshMeta`)!
        let cond_del = StorageDeleteChunkReq {
            chain_id: ChainId(1),
            chain_epoch: ChainEpoch(3),
            chunk_id,
            cutoff_truncate_seq: Some(5),
        };
        let cond_err = client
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
                Bytes::from(serde_json::to_vec(&cond_del).unwrap()),
            )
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
                Bytes::from(serde_json::to_vec(&wreq_deg).unwrap()),
            )
            .await
            .expect_err("ReadOnlyDegraded Head write must return NoSpaceSoftWatermark");
        assert!(matches!(deg_err, ZulufsError::NoSpaceSoftWatermark { .. }));

        srv.shutdown();
    }
}
