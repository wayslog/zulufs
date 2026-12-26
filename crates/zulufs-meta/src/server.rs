//! Co-located `MetaServer` hosting `PlacementGroup` (`gid = 0`) + `NamespaceGroup(HomeShardId(0))`
//! (`gid = 1`) over ONE shared `KvEngine + DirIndexStore` and ONE `zulufs-transport` endpoint.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use openraft::raft::{AppendEntriesRequest, InstallSnapshotRequest, VoteRequest};
use openraft::{BasicNode, Config as RaftConfig, Raft};
use parking_lot::RwLock;
use roaring::RoaringTreemap;
use serde::Serialize;
use zulufs_common::{HomeShardId, Result, RpcOpCode, ZulufsError};
use zulufs_kv::{DirIndexStore, KvEngine, PurgedInodeCompactionFilter};
use zulufs_transport::{
    DedupDecision, DualModeConfig, DualModeTransport, EndpointAddr, RpcContext, RpcDedupCache,
    RpcHandler, TcpTransport,
};

use crate::namespace::{NamespaceConfig, NamespaceFsm, NamespaceService};
use crate::placement::{PlacementConfig, PlacementFsm, PlacementService};
use crate::raft_adaptor::{
    KvRaftLogStore, KvRaftStateMachine, MetaTypeConfig, PLACEMENT_GROUP_ID, RaftGroupWireReq,
    TransportRaftNetworkFactory, namespace_group_id, open_group_cfs,
};

/// Configuration for a co-located `zulufs-meta` node.
#[derive(Debug, Clone)]
pub struct MetaServerConfig {
    pub node_id: u64,
    pub bind_addr: String,
    pub placement: PlacementConfig,
    pub namespace: NamespaceConfig,
    pub election_timeout_min_ms: u64,
    pub election_timeout_max_ms: u64,
    pub heartbeat_interval_ms: u64,
    pub snapshot_logs_since_last: u64,
    pub background_sweep_interval: Duration,
}

impl Default for MetaServerConfig {
    fn default() -> Self {
        Self {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            placement: PlacementConfig::default(),
            namespace: NamespaceConfig::default(),
            election_timeout_min_ms: 250,
            election_timeout_max_ms: 500,
            heartbeat_interval_ms: 80,
            snapshot_logs_since_last: 500,
            background_sweep_interval: Duration::from_millis(100),
        }
    }
}

/// Co-located `zulufs-meta` daemon instance.
pub struct MetaServer<K: KvEngine + DirIndexStore> {
    node_id: u64,
    endpoint: EndpointAddr,
    kv: Arc<K>,
    transport: Arc<DualModeTransport>,
    placement: Arc<PlacementService>,
    namespace: Arc<NamespaceService<K>>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
}

impl<K: KvEngine + DirIndexStore> MetaServer<K> {
    /// Starts a co-located `MetaServer` (`PlacementGroup` `gid=0` + `NamespaceGroup` `gid=1`)
    /// on a single shared `kv` engine and single network listener.
    pub async fn start(config: MetaServerConfig, kv: Arc<K>) -> Result<Arc<Self>> {
        let tcp = TcpTransport::new();
        let transport = DualModeTransport::tcp_only(Arc::clone(&tcp), DualModeConfig::default());

        let raft_cfg = Arc::new(
            RaftConfig {
                cluster_name: "zulufs-meta".into(),
                heartbeat_interval: config.heartbeat_interval_ms,
                election_timeout_min: config.election_timeout_min_ms,
                election_timeout_max: config.election_timeout_max_ms,
                snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(
                    config.snapshot_logs_since_last,
                ),
                snapshot_max_chunk_size: 512 * 1024,
                max_in_snapshot_log_to_keep: 100,
                ..Default::default()
            }
            .validate()
            .map_err(|e| ZulufsError::InvalidArgument(format!("invalid RaftConfig: {e}")))?,
        );

        // 1. PlacementGroup (`gid = 0`: g0_raft, g0_state, g0_dir)
        let p_cfs = open_group_cfs(kv.as_ref(), PLACEMENT_GROUP_ID, None).await?;
        let p_log = KvRaftLogStore::open(Arc::clone(&kv), p_cfs.raft_cf).await?;
        let p_fsm = Arc::new(PlacementFsm::new(config.placement));
        let p_sm = KvRaftStateMachine::open(Arc::clone(&kv), p_cfs, Arc::clone(&p_fsm)).await?;
        let p_net = TransportRaftNetworkFactory::new(PLACEMENT_GROUP_ID, Arc::clone(&transport));
        let p_raft = Raft::new(config.node_id, Arc::clone(&raft_cfg), p_net, p_log, p_sm)
            .await
            .map_err(|e| ZulufsError::Kv(format!("PlacementGroup Raft::new failed: {e}")))?;
        let placement = PlacementService::new(p_raft, p_fsm);

        // 2. NamespaceGroup (`gid = s + 1`: g1_raft, g1_state with PurgedInodeCompactionFilter, g1_dir)
        let ns_gid = namespace_group_id(config.namespace.home_shard);
        let purged_bitmap = Arc::new(RwLock::new(RoaringTreemap::new()));
        let compaction_filter = Arc::new(PurgedInodeCompactionFilter::with_default_tag(
            Arc::clone(&purged_bitmap),
        ));
        let n_cfs = open_group_cfs(kv.as_ref(), ns_gid, Some(compaction_filter)).await?;
        let n_log = KvRaftLogStore::open(Arc::clone(&kv), n_cfs.raft_cf).await?;
        let n_fsm = Arc::new(NamespaceFsm::new(config.namespace, purged_bitmap));
        let n_sm = KvRaftStateMachine::open(Arc::clone(&kv), n_cfs, Arc::clone(&n_fsm)).await?;
        let n_net = TransportRaftNetworkFactory::new(ns_gid, Arc::clone(&transport));
        let n_raft = Raft::new(config.node_id, raft_cfg, n_net, n_log, n_sm)
            .await
            .map_err(|e| ZulufsError::Kv(format!("NamespaceGroup Raft::new failed: {e}")))?;
        let namespace = NamespaceService::new(
            n_raft,
            Arc::clone(&kv),
            n_cfs,
            n_fsm,
            Arc::clone(&transport),
            Arc::clone(&placement),
        );

        // 3. Bind multiplexed TCP transport handler.
        let handler = Arc::new(MetaRpcHandler {
            placement: Arc::clone(&placement),
            namespace: Arc::clone(&namespace),
            ns_gid,
            dedup: Arc::new(RpcDedupCache::new(4096)),
        });
        let endpoint = tcp.bind_and_serve(&config.bind_addr, handler, None).await?;

        let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
        let p_bg = Arc::clone(&placement);
        let n_bg = Arc::clone(&namespace);
        let sweep_interval = config.background_sweep_interval;
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = tokio::time::sleep(sweep_interval) => {
                        let _ = p_bg.sweep_expired_targets_once().await;
                        let _ = n_bg.sweep_expired_sessions_once().await;
                        let _ = n_bg.run_graveyard_pass().await;
                    }
                }
            }
        });

        Ok(Arc::new(Self {
            node_id: config.node_id,
            endpoint,
            kv,
            transport,
            placement,
            namespace,
            shutdown_tx,
        }))
    }

    #[inline]
    pub fn node_id(&self) -> u64 {
        self.node_id
    }

    #[inline]
    pub fn endpoint(&self) -> &EndpointAddr {
        &self.endpoint
    }

    #[inline]
    pub fn kv(&self) -> &Arc<K> {
        &self.kv
    }

    #[inline]
    pub fn placement(&self) -> &Arc<PlacementService> {
        &self.placement
    }

    #[inline]
    pub fn namespace(&self) -> &Arc<NamespaceService<K>> {
        &self.namespace
    }

    /// Initializes both Raft groups (`PlacementGroup` + `NamespaceGroup`) with the given cluster
    /// members (`node_id -> EndpointAddr`) and bootstraps the root `/` directory once elected.
    pub async fn initialize_cluster(&self, members: BTreeMap<u64, EndpointAddr>) -> Result<()> {
        let nodes: BTreeMap<u64, BasicNode> = members
            .into_iter()
            .map(|(id, ep)| (id, BasicNode::new(ep.as_str())))
            .collect();
        self.placement
            .raft()
            .initialize(nodes.clone())
            .await
            .map_err(|e| ZulufsError::Kv(format!("PlacementGroup initialize failed: {e}")))?;
        self.namespace
            .raft()
            .initialize(nodes)
            .await
            .map_err(|e| ZulufsError::Kv(format!("NamespaceGroup initialize failed: {e}")))?;
        Ok(())
    }

    /// Gracefully shuts down both Raft groups, background sweepers, and the network listener.
    pub async fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.placement.raft().shutdown().await;
        let _ = self.namespace.raft().shutdown().await;
        self.transport.tcp().shutdown();
    }
}

struct MetaRpcHandler<K: KvEngine + DirIndexStore> {
    placement: Arc<PlacementService>,
    namespace: Arc<NamespaceService<K>>,
    ns_gid: u32,
    dedup: Arc<RpcDedupCache>,
}

fn encode_ok<T: Serialize>(val: &T) -> Result<Bytes> {
    serde_json::to_vec(val)
        .map(Bytes::from)
        .map_err(|e| ZulufsError::Codec(e.to_string()))
}

impl<K: KvEngine + DirIndexStore> MetaRpcHandler<K> {
    fn raft_for_group(&self, gid: u32) -> Result<&Raft<MetaTypeConfig>> {
        if gid == PLACEMENT_GROUP_ID {
            Ok(self.placement.raft())
        } else if gid == self.ns_gid {
            Ok(self.namespace.raft())
        } else {
            Err(ZulufsError::InvalidArgument(format!(
                "unknown Raft group_id {gid} on this MetaServer (expected 0 or {})",
                self.ns_gid
            )))
        }
    }

    async fn dispatch(&self, op: RpcOpCode, payload: Bytes) -> Result<Bytes> {
        match op {
            // --- Multi-Raft consensus RPCs (preserve `Result<Resp, RaftError>` losslessly!) ---
            RpcOpCode::RaftAppendEntries => {
                let req: RaftGroupWireReq<AppendEntriesRequest<MetaTypeConfig>> =
                    serde_json::from_slice(&payload)
                        .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let res = self
                    .raft_for_group(req.group_id)?
                    .append_entries(req.rpc)
                    .await;
                encode_ok(&res)
            }
            RpcOpCode::RaftVote => {
                let req: RaftGroupWireReq<VoteRequest<u64>> = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let res = self.raft_for_group(req.group_id)?.vote(req.rpc).await;
                encode_ok(&res)
            }
            RpcOpCode::RaftInstallSnapshot => {
                let req: RaftGroupWireReq<InstallSnapshotRequest<MetaTypeConfig>> =
                    serde_json::from_slice(&payload)
                        .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let res = self
                    .raft_for_group(req.group_id)?
                    .install_snapshot(req.rpc)
                    .await;
                encode_ok(&res)
            }

            // --- PlacementGroup RPCs ---
            RpcOpCode::PlacementRegisterTarget => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.placement.register_target(req).await?)
            }
            RpcOpCode::PlacementTargetHeartbeat => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.placement.target_heartbeat(req).await?)
            }
            RpcOpCode::PlacementGetChainTable => {
                encode_ok(&self.placement.get_chain_table().await?)
            }
            RpcOpCode::PlacementGetAllocView => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.placement.get_alloc_view(req).await?)
            }
            RpcOpCode::PlacementBeginTailLearnerSync => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.placement.begin_tail_learner_sync(req).await?)
            }
            RpcOpCode::PlacementPromoteTailLearner => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.placement.promote_tail_learner(req).await?)
            }
            RpcOpCode::PlacementDecommissionTarget => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.placement.decommission_target(req).await?)
            }
            RpcOpCode::PlacementReportHealthAndWitness => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.placement.report_health_and_witness(req).await?)
            }
            RpcOpCode::PlacementReportFatalIo => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.placement.report_fatal_io(req).await?)
            }
            RpcOpCode::PlacementTryPivotRebuild => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.placement.try_pivot_rebuild(req).await?)
            }
            RpcOpCode::PlacementCompleteProbation => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.placement.complete_probation(req).await?)
            }
            RpcOpCode::PlacementDetachTailLearner => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.placement.detach_tail_learner(req).await?)
            }

            // --- NamespaceGroup RPCs ---
            RpcOpCode::NsMkdir => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.namespace.mkdir(req).await?)
            }
            RpcOpCode::NsCreate => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.namespace.create(req).await?)
            }
            RpcOpCode::NsOpenFile => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.namespace.open_file(req).await?)
            }
            RpcOpCode::NsCloseFile => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                self.namespace.close_file(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsLookup => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.namespace.lookup(req).await?)
            }
            RpcOpCode::NsLookupDentry => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.namespace.lookup_dentry(req).await?)
            }
            RpcOpCode::NsGetattr => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.namespace.getattr(req).await?)
            }
            RpcOpCode::NsSetattr => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.namespace.setattr(req).await?)
            }
            RpcOpCode::NsUnlink => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                self.namespace.unlink(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsRmdir => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                self.namespace.rmdir(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsTruncate => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.namespace.truncate(req).await?)
            }
            RpcOpCode::NsDrainPendingZero => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                self.namespace.drain_pending_zero(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsReaddir => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.namespace.readdir(req).await?)
            }
            RpcOpCode::NsRename => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                self.namespace.rename(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsSymlink => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.namespace.symlink(req).await?)
            }
            RpcOpCode::NsReadlink => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.namespace.readlink(req).await?)
            }
            RpcOpCode::NsLink => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.namespace.link(req).await?)
            }
            RpcOpCode::NsReserveChunks => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.namespace.reserve_chunks(req).await?)
            }
            RpcOpCode::NsRecordChunkStripeOverride => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                self.namespace.record_chunk_stripe_override(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsGetChunkRouting => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.namespace.get_chunk_routing(req).await?)
            }
            RpcOpCode::NsCommitWriteBarrier => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.namespace.commit_write_barrier(req).await?)
            }
            RpcOpCode::NsSealAndAtomicRename => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.namespace.seal_and_atomic_rename(req).await?)
            }
            RpcOpCode::NsSessionHeartbeat => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.namespace.session_heartbeat(req).await?)
            }
            RpcOpCode::NsFlock => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                self.namespace.flock(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsCheckUnsupportedOp => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                self.namespace.check_unsupported_op(req)?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsBootstrapRoot => {
                self.namespace.bootstrap_root().await?;
                Ok(Bytes::new())
            }
            other => Err(ZulufsError::InvalidArgument(format!(
                "unsupported MetaServer RPC op_code {other:?}"
            ))),
        }
    }
}

impl<K: KvEngine + DirIndexStore> RpcHandler for MetaRpcHandler<K> {
    fn handle_rpc(
        &self,
        ctx: RpcContext,
        payload: Bytes,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
        Box::pin(async move {
            let op = RpcOpCode::from_u16(ctx.header.op_code).ok_or_else(|| {
                ZulufsError::InvalidArgument(format!("unknown op_code {}", ctx.header.op_code))
            })?;
            let use_dedup = ctx.header.is_mutating();
            let guard = if use_dedup {
                match self
                    .dedup
                    .begin(ctx.peer_instance_id, ctx.header.request_id)
                    .await
                {
                    DedupDecision::Replay(cached) => return Ok(cached),
                    DedupDecision::Execute(g) => Some(g),
                }
            } else {
                None
            };
            let bytes = self.dispatch(op, payload).await?;
            if let Some(g) = guard {
                g.finish_ok(bytes.clone());
            }
            Ok(bytes)
        })
    }
}

/// Convenience helper returning the default M2 single-shard `HomeShardId(0)`.
pub const fn default_home_shard() -> HomeShardId {
    HomeShardId(0)
}
