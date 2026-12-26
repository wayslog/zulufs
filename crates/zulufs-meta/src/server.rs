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
    /// Multi-Raft `NamespaceGroup` shards hosted on this node (defaults to `[namespace.home_shard]`).
    pub shards: Vec<HomeShardId>,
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
            shards: vec![HomeShardId(0)],
            election_timeout_min_ms: 250,
            election_timeout_max_ms: 500,
            heartbeat_interval_ms: 80,
            snapshot_logs_since_last: 500,
            background_sweep_interval: Duration::from_millis(100),
        }
    }
}

/// Co-located `zulufs-meta` daemon instance hosting `PlacementGroup` + `1..N` `NamespaceGroup` shards.
pub struct MetaServer<K: KvEngine + DirIndexStore> {
    node_id: u64,
    endpoint: EndpointAddr,
    kv: Arc<K>,
    transport: Arc<DualModeTransport>,
    placement: Arc<PlacementService>,
    default_shard: HomeShardId,
    shards: BTreeMap<HomeShardId, Arc<NamespaceService<K>>>,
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

        // 2. Open all configured `NamespaceGroup` shards (`gid = s + 1`).
        let mut shard_ids = if config.shards.is_empty() {
            vec![config.namespace.home_shard]
        } else {
            config.shards.clone()
        };
        if !shard_ids.contains(&config.namespace.home_shard) {
            shard_ids.insert(0, config.namespace.home_shard);
        }
        shard_ids.sort_by_key(|s| s.0);
        shard_ids.dedup();
        let default_shard = config.namespace.home_shard;

        let mut shards: BTreeMap<HomeShardId, Arc<NamespaceService<K>>> = BTreeMap::new();
        let mut gid_to_shard: BTreeMap<u32, HomeShardId> = BTreeMap::new();
        for shard_id in shard_ids {
            let ns_gid = namespace_group_id(shard_id);
            let purged_bitmap = Arc::new(RwLock::new(RoaringTreemap::new()));
            let compaction_filter = Arc::new(PurgedInodeCompactionFilter::with_default_tag(
                Arc::clone(&purged_bitmap),
            ));
            let n_cfs = open_group_cfs(kv.as_ref(), ns_gid, Some(compaction_filter)).await?;
            let n_log = KvRaftLogStore::open(Arc::clone(&kv), n_cfs.raft_cf).await?;
            let mut scfg = config.namespace;
            scfg.home_shard = shard_id;
            let n_fsm = Arc::new(NamespaceFsm::new(scfg, purged_bitmap));
            let n_sm = KvRaftStateMachine::open(Arc::clone(&kv), n_cfs, Arc::clone(&n_fsm)).await?;
            let n_net = TransportRaftNetworkFactory::new(ns_gid, Arc::clone(&transport));
            let n_raft = Raft::new(config.node_id, Arc::clone(&raft_cfg), n_net, n_log, n_sm)
                .await
                .map_err(|e| ZulufsError::Kv(format!("NamespaceGroup Raft::new failed: {e}")))?;
            let ns = NamespaceService::new(
                n_raft,
                Arc::clone(&kv),
                n_cfs,
                n_fsm,
                Arc::clone(&transport),
                Arc::clone(&placement),
            );
            gid_to_shard.insert(ns_gid, shard_id);
            shards.insert(shard_id, ns);
        }

        // 3. Bind multiplexed TCP transport handler.
        let handler = Arc::new(MetaRpcHandler {
            placement: Arc::clone(&placement),
            shards: shards.clone(),
            gid_to_shard,
            default_shard,
            dedup: Arc::new(RpcDedupCache::new(4096)),
        });
        let endpoint = tcp.bind_and_serve(&config.bind_addr, handler, None).await?;

        let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
        let p_bg = Arc::clone(&placement);
        let bg_shards: Vec<Arc<NamespaceService<K>>> = shards.values().cloned().collect();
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
                        for ns in &bg_shards {
                            let _ = ns.sweep_expired_sessions_once().await;
                            let _ = ns.run_graveyard_pass().await;
                            let _ = ns.run_outbox_delivery_pass().await;
                            let _ = ns.sweep_expired_freezes_and_trash().await;
                        }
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
            default_shard,
            shards,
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
        self.shards
            .get(&self.default_shard)
            .expect("default shard always present")
    }

    #[inline]
    pub fn namespace_shard(&self, shard_id: HomeShardId) -> Option<&Arc<NamespaceService<K>>> {
        self.shards.get(&shard_id)
    }

    #[inline]
    pub fn shards(&self) -> &BTreeMap<HomeShardId, Arc<NamespaceService<K>>> {
        &self.shards
    }

    /// Initializes `PlacementGroup` and ALL hosted `NamespaceGroup` shards with `members`.
    pub async fn initialize_cluster(&self, members: BTreeMap<u64, EndpointAddr>) -> Result<()> {
        let ep_list: Vec<String> = members.values().map(|e| e.as_str().to_owned()).collect();
        let nodes: BTreeMap<u64, BasicNode> = members
            .into_iter()
            .map(|(id, ep)| (id, BasicNode::new(ep.as_str())))
            .collect();
        self.placement
            .raft()
            .initialize(nodes.clone())
            .await
            .map_err(|e| ZulufsError::Kv(format!("PlacementGroup initialize failed: {e}")))?;
        for ns in self.shards.values() {
            ns.raft()
                .initialize(nodes.clone())
                .await
                .map_err(|e| ZulufsError::Kv(format!("NamespaceGroup initialize failed: {e}")))?;
        }
        // Register hosted shards with whichever node wins the `PlacementGroup` election (`R1 P1-7`).
        let mut leader_ep: Option<EndpointAddr> = None;
        for &shard_id in self.shards.keys() {
            let req = zulufs_common::PlacementRegisterShardReq {
                shard_id,
                endpoints: ep_list.clone(),
            };
            let payload = Bytes::from(
                serde_json::to_vec(&req).map_err(|e| ZulufsError::Codec(e.to_string()))?,
            );
            let mut registered = false;
            for _attempt in 0..40 {
                if self.placement.is_leader()
                    && self.placement.register_shard(req.clone()).await.is_ok()
                {
                    registered = true;
                    break;
                }
                let mut candidates: Vec<EndpointAddr> = Vec::with_capacity(ep_list.len() + 1);
                if let Some(ref l) = leader_ep {
                    candidates.push(l.clone());
                }
                for ep_str in &ep_list {
                    let ep = EndpointAddr::from(ep_str.as_str());
                    if !candidates.contains(&ep) {
                        candidates.push(ep);
                    }
                }
                for ep in candidates {
                    let hdr = zulufs_common::WireFrameHeader::new(
                        RpcOpCode::PlacementRegisterShard as u16,
                        zulufs_common::WIRE_FLAG_MUTATING,
                        self.transport.tcp().next_request_id(),
                        zulufs_common::ChainEpoch(0),
                        zulufs_common::ChunkVersion::ZERO,
                        payload.len() as u32,
                        0,
                    );
                    match self.transport.call_rpc(&ep, hdr, payload.clone()).await {
                        Ok(_) => {
                            leader_ep = Some(ep);
                            registered = true;
                            break;
                        }
                        Err(ZulufsError::NotLeader {
                            leader_addr: Some(addr),
                            ..
                        }) => {
                            leader_ep = Some(EndpointAddr::from(addr.as_str()));
                        }
                        Err(_) => {}
                    }
                }
                if registered {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            if !registered {
                tracing::warn!(
                    shard = shard_id.0,
                    "PlacementRegisterShard did not converge during initialize_cluster"
                );
            }
        }
        Ok(())
    }

    /// Gracefully shuts down all Raft groups, background sweepers, and the network listener.
    pub async fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.placement.raft().shutdown().await;
        for ns in self.shards.values() {
            let _ = ns.raft().shutdown().await;
        }
        self.transport.tcp().shutdown();
    }
}

struct MetaRpcHandler<K: KvEngine + DirIndexStore> {
    placement: Arc<PlacementService>,
    shards: BTreeMap<HomeShardId, Arc<NamespaceService<K>>>,
    gid_to_shard: BTreeMap<u32, HomeShardId>,
    default_shard: HomeShardId,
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
        } else if let Some(shard_id) = self.gid_to_shard.get(&gid)
            && let Some(ns) = self.shards.get(shard_id)
        {
            Ok(ns.raft())
        } else {
            Err(ZulufsError::InvalidArgument(format!(
                "unknown Raft group_id {gid} on this MetaServer"
            )))
        }
    }

    fn ns_for_shard(&self, target_shard: Option<HomeShardId>) -> Result<&Arc<NamespaceService<K>>> {
        let shard = target_shard.unwrap_or(self.default_shard);
        self.shards.get(&shard).ok_or_else(|| {
            ZulufsError::EntryNotFound(format!(
                "NamespaceGroup shard {shard:?} is not hosted on this MetaServer"
            ))
        })
    }

    async fn dispatch(
        &self,
        op: RpcOpCode,
        target_shard: Option<HomeShardId>,
        payload: Bytes,
    ) -> Result<Bytes> {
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
            RpcOpCode::PlacementGetShardMap => encode_ok(&self.placement.get_shard_map().await?),
            RpcOpCode::PlacementRegisterShard => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.placement.register_shard(req).await?)
            }

            // --- NamespaceGroup RPCs ---
            RpcOpCode::NsMkdir => {
                let req: zulufs_common::MkdirReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.parent.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.mkdir(req).await?)
            }
            RpcOpCode::NsCreate => {
                let req: zulufs_common::CreateReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.parent.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.create(req).await?)
            }
            RpcOpCode::NsOpenFile => {
                let req: zulufs_common::OpenFileReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.open_file(req).await?)
            }
            RpcOpCode::NsCloseFile => {
                let req: zulufs_common::CloseFileReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                self.ns_for_shard(sh)?.close_file(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsLookup => {
                let req: zulufs_common::LookupReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.parent.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.lookup(req).await?)
            }
            RpcOpCode::NsLookupDentry => {
                let req: zulufs_common::LookupReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.parent.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.lookup_dentry(req).await?)
            }
            RpcOpCode::NsGetattr => {
                let req: zulufs_common::GetattrReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.getattr(req).await?)
            }
            RpcOpCode::NsSetattr => {
                let req: zulufs_common::SetattrReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.setattr(req).await?)
            }
            RpcOpCode::NsUnlink => {
                let req: zulufs_common::UnlinkReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.parent.home_shard()));
                self.ns_for_shard(sh)?.unlink(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsRmdir => {
                let req: zulufs_common::RmdirReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.parent.home_shard()));
                self.ns_for_shard(sh)?.rmdir(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsTruncate => {
                let req: zulufs_common::TruncateReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.truncate(req).await?)
            }
            RpcOpCode::NsDrainPendingZero => {
                let req: zulufs_common::DrainPendingZeroReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                self.ns_for_shard(sh)?.drain_pending_zero(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsReaddir => {
                let req: zulufs_common::ReaddirReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.parent.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.readdir(req).await?)
            }
            RpcOpCode::NsRename => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                self.ns_for_shard(target_shard)?.rename(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsSymlink => {
                let req: zulufs_common::SymlinkReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.parent.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.symlink(req).await?)
            }
            RpcOpCode::NsReadlink => {
                let req: zulufs_common::ReadlinkReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.readlink(req).await?)
            }
            RpcOpCode::NsLink => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.ns_for_shard(target_shard)?.link(req).await?)
            }
            RpcOpCode::NsReserveChunks => {
                let req: zulufs_common::ReserveChunksReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.reserve_chunks(req).await?)
            }
            RpcOpCode::NsRecordChunkStripeOverride => {
                let req: zulufs_common::RecordChunkStripeOverrideReq =
                    serde_json::from_slice(&payload)
                        .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.chunk_id.inode_id.home_shard()));
                self.ns_for_shard(sh)?
                    .record_chunk_stripe_override(req)
                    .await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsGetChunkRouting => {
                let req: zulufs_common::GetChunkRoutingReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.chunk_id.inode_id.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.get_chunk_routing(req).await?)
            }
            RpcOpCode::NsCommitWriteBarrier => {
                let req: zulufs_common::CommitWriteBarrierReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.commit_write_barrier(req).await?)
            }
            RpcOpCode::NsSealAndAtomicRename => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .seal_and_atomic_rename(req)
                        .await?,
                )
            }
            RpcOpCode::NsSessionHeartbeat => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .session_heartbeat(req)
                        .await?,
                )
            }
            RpcOpCode::NsFlock => {
                let req: zulufs_common::FlockReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                self.ns_for_shard(sh)?.flock(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsCheckUnsupportedOp => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                self.ns_for_shard(target_shard)?.check_unsupported_op(req)?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsBootstrapRoot => {
                self.ns_for_shard(target_shard)?.bootstrap_root().await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsGetDirMeta => {
                let req: zulufs_common::GetDirMetaReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.dir_ino.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.get_dir_meta(req).await?)
            }
            RpcOpCode::NsPreShardDir => {
                let req: zulufs_common::PreShardDirReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.dir_ino.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.pre_shard_dir(req).await?)
            }
            RpcOpCode::NsSplitDirSubrange => {
                let req: zulufs_common::SplitDirSubrangeReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.dir_ino.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.split_dir_subrange(req).await?)
            }
            RpcOpCode::NsFreezeSubrange => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .freeze_subrange(req)
                        .await?,
                )
            }
            RpcOpCode::NsInstallPartitionEntries => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .install_partition_entries(req)
                        .await?,
                )
            }
            RpcOpCode::NsCommitPartitionSplit => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .commit_partition_split(req)
                        .await?,
                )
            }
            RpcOpCode::NsApplyOutboxOp => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                self.ns_for_shard(target_shard)?
                    .apply_outbox_op(req)
                    .await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsFreezeEmptyPartition => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .freeze_empty_partition(req)
                        .await?,
                )
            }
            RpcOpCode::NsUnfreezePartition => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                self.ns_for_shard(target_shard)?
                    .unfreeze_partition(req)
                    .await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsSetDirQuota => {
                let req: zulufs_common::SetDirQuotaReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.dir_ino.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.set_dir_quota(req).await?)
            }
            RpcOpCode::NsGetDirQuota => {
                let req: zulufs_common::GetDirQuotaReq = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                let sh = target_shard.or(Some(req.dir_ino.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.get_dir_quota(req).await?)
            }
            RpcOpCode::NsListTrash => {
                encode_ok(&self.ns_for_shard(target_shard)?.list_trash().await?)
            }
            RpcOpCode::NsRestoreTrash => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.ns_for_shard(target_shard)?.restore_trash(req).await?)
            }
            RpcOpCode::NsPurgeTrash => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(&self.ns_for_shard(target_shard)?.purge_trash(req).await?)
            }
            RpcOpCode::NsListInodes => {
                encode_ok(&self.ns_for_shard(target_shard)?.list_inodes().await?)
            }
            RpcOpCode::NsCrossShardRenameCommit => {
                let req = serde_json::from_slice(&payload)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .cross_shard_rename_commit(req)
                        .await?,
                )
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
            let bytes = self
                .dispatch(op, ctx.header.target_shard(), payload)
                .await?;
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
