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

/// Configuration for a co-located or dedicated-shard `zulufs-meta` node.
#[derive(Debug, Clone)]
pub struct MetaServerConfig {
    pub node_id: u64,
    pub bind_addr: String,
    pub placement: PlacementConfig,
    pub namespace: NamespaceConfig,
    /// Multi-Raft `NamespaceGroup` shards hosted on this node (defaults to `[namespace.home_shard]`).
    pub shards: Vec<HomeShardId>,
    /// Whether this node participates in `PlacementGroup` (`gid = 0`, defaults to `true`).
    /// Set `false` for dedicated `Namespace Group` shard node sets discovering topology via `placement_endpoints`.
    pub host_placement: bool,
    /// Seed endpoints for `PlacementGroup` when hosted on a separate node set.
    pub placement_endpoints: Vec<EndpointAddr>,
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
            host_placement: true,
            placement_endpoints: Vec::new(),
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
        let placement = PlacementService::with_cluster_routing(
            p_raft,
            p_fsm,
            Some(Arc::clone(&transport)),
            config.host_placement,
            config.placement_endpoints.clone(),
        );

        // 2. Open strictly the configured `NamespaceGroup` shards (`gid = s + 1`), allowing
        //    dedicated node sets to host e.g. `[HomeShardId(1)]` without forcing `HomeShardId(0)`.
        let mut shard_ids = if config.shards.is_empty() {
            vec![config.namespace.home_shard]
        } else {
            config.shards.clone()
        };
        shard_ids.sort_by_key(|s| s.0);
        shard_ids.dedup();
        let default_shard = if shard_ids.contains(&config.namespace.home_shard) {
            config.namespace.home_shard
        } else {
            shard_ids[0]
        };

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
        // Spawn a dedicated background auto-split watcher per hosted `Namespace Group` so
        // `local_dentry_count >= split_threshold` triggers `Freeze-Ship-Switch` asynchronously
        // without blocking foreground `create` or delaying session/outbox sweeps!
        for ns_ref in shards.values() {
            if ns_ref.fsm().config().split_threshold == 0 {
                continue;
            }
            let ns_split = Arc::clone(ns_ref);
            let mut split_shutdown = shutdown_rx.clone();
            let split_tick = config.background_sweep_interval;
            tokio::spawn(async move {
                let notify = Arc::clone(ns_split.fsm().auto_split_notify());
                loop {
                    tokio::select! {
                        _ = split_shutdown.changed() => {
                            if *split_shutdown.borrow() {
                                break;
                            }
                        }
                        _ = notify.notified() => {
                            let _ = ns_split.run_auto_split_pass().await;
                        }
                        _ = tokio::time::sleep(split_tick) => {
                            let _ = ns_split.run_auto_split_pass().await;
                        }
                    }
                }
            });
        }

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
                        if p_bg.hosts_placement() {
                            let _ = p_bg.sweep_expired_targets_once().await;
                        }
                        for ns in &bg_shards {
                            let _ = ns.ensure_shard_registered_once().await;
                            let _ = ns.sweep_expired_sessions_once().await;
                            let _ = ns.run_graveyard_pass().await;
                            let _ = ns.run_outbox_delivery_pass().await;
                            let _ = ns.run_quota_epoch_sync_pass().await;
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

    /// Initializes `PlacementGroup` (when `hosts_placement()` is true) and ALL hosted
    /// `NamespaceGroup` shards with `members`, registering hosted shards in `PlacementGroup`.
    pub async fn initialize_cluster(&self, members: BTreeMap<u64, EndpointAddr>) -> Result<()> {
        let ep_list: Vec<String> = members.values().map(|e| e.as_str().to_owned()).collect();
        let nodes: BTreeMap<u64, BasicNode> = members
            .into_iter()
            .map(|(id, ep)| (id, BasicNode::new(ep.as_str())))
            .collect();
        if self.placement.hosts_placement() {
            self.placement
                .raft()
                .initialize(nodes.clone())
                .await
                .map_err(|e| ZulufsError::Kv(format!("PlacementGroup initialize failed: {e}")))?;
        }
        for ns in self.shards.values() {
            ns.raft()
                .initialize(nodes.clone())
                .await
                .map_err(|e| ZulufsError::Kv(format!("NamespaceGroup initialize failed: {e}")))?;
        }
        // Register hosted shards with `PlacementGroup` (locally or via `placement_endpoints`).
        for &shard_id in self.shards.keys() {
            let req = zulufs_common::PlacementRegisterShardReq {
                shard_id,
                endpoints: ep_list.clone(),
            };
            if self
                .placement
                .register_shard_anywhere(req, 40)
                .await
                .is_err()
            {
                tracing::warn!(
                    shard = shard_id.0,
                    "PlacementRegisterShard did not converge during initialize_cluster (background leader sync will retry)"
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
    zulufs_common::encode_compact_bytes(val)
}

impl<K: KvEngine + DirIndexStore> MetaRpcHandler<K> {
    fn raft_for_group(&self, gid: u32) -> Result<&Raft<MetaTypeConfig>> {
        if gid == PLACEMENT_GROUP_ID && self.placement.hosts_placement() {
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
                    zulufs_common::decode_compact(&payload)?;
                let res = self
                    .raft_for_group(req.group_id)?
                    .append_entries(req.rpc)
                    .await;
                encode_ok(&res)
            }
            RpcOpCode::RaftVote => {
                let req: RaftGroupWireReq<VoteRequest<u64>> =
                    zulufs_common::decode_compact(&payload)?;
                let res = self.raft_for_group(req.group_id)?.vote(req.rpc).await;
                encode_ok(&res)
            }
            RpcOpCode::RaftInstallSnapshot => {
                let req: RaftGroupWireReq<InstallSnapshotRequest<MetaTypeConfig>> =
                    zulufs_common::decode_compact(&payload)?;
                let res = self
                    .raft_for_group(req.group_id)?
                    .install_snapshot(req.rpc)
                    .await;
                encode_ok(&res)
            }

            // --- PlacementGroup RPCs ---
            RpcOpCode::PlacementRegisterTarget => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(&self.placement.register_target(req).await?)
            }
            RpcOpCode::PlacementTargetHeartbeat => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(&self.placement.target_heartbeat(req).await?)
            }
            RpcOpCode::PlacementGetChainTable => {
                encode_ok(&self.placement.get_chain_table().await?)
            }
            RpcOpCode::PlacementGetAllocView => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(&self.placement.get_alloc_view(req).await?)
            }
            RpcOpCode::PlacementBeginTailLearnerSync => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(&self.placement.begin_tail_learner_sync(req).await?)
            }
            RpcOpCode::PlacementPromoteTailLearner => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(&self.placement.promote_tail_learner(req).await?)
            }
            RpcOpCode::PlacementDecommissionTarget => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(&self.placement.decommission_target(req).await?)
            }
            RpcOpCode::PlacementReportHealthAndWitness => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(&self.placement.report_health_and_witness(req).await?)
            }
            RpcOpCode::PlacementReportFatalIo => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(&self.placement.report_fatal_io(req).await?)
            }
            RpcOpCode::PlacementTryPivotRebuild => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(&self.placement.try_pivot_rebuild(req).await?)
            }
            RpcOpCode::PlacementCompleteProbation => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(&self.placement.complete_probation(req).await?)
            }
            RpcOpCode::PlacementDetachTailLearner => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(&self.placement.detach_tail_learner(req).await?)
            }
            RpcOpCode::PlacementGetShardMap => encode_ok(&self.placement.get_shard_map().await?),
            RpcOpCode::PlacementRegisterShard => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(&self.placement.register_shard(req).await?)
            }

            // --- NamespaceGroup RPCs ---
            RpcOpCode::NsMkdir => {
                let req: zulufs_common::MkdirReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.parent.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.mkdir(req).await?)
            }
            RpcOpCode::NsCreate => {
                let req: zulufs_common::CreateReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.parent.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.create(req).await?)
            }
            RpcOpCode::NsOpenFile => {
                let req: zulufs_common::OpenFileReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.open_file(req).await?)
            }
            RpcOpCode::NsCloseFile => {
                let req: zulufs_common::CloseFileReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                self.ns_for_shard(sh)?.close_file(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsCloseFilePendingTrim => {
                let req: zulufs_common::CloseFileReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                self.ns_for_shard(sh)?.close_file_pending_trim(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsDirRenameLock => {
                let req: zulufs_common::DirRenameLockReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.dir_ino.home_shard()));
                self.ns_for_shard(sh)?.dir_rename_lock(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsConfirmPartitionSplit => {
                let req: zulufs_common::ConfirmPartitionSplitReq =
                    zulufs_common::decode_compact(&payload)?;
                self.ns_for_shard(target_shard)?
                    .confirm_partition_split(req)
                    .await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsProbeRenameSrcState => {
                let req: zulufs_common::ProbeRenameSrcStateReq =
                    zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .probe_rename_src_state(req)
                        .await?,
                )
            }
            RpcOpCode::NsLookup => {
                let req: zulufs_common::LookupReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.parent.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.lookup(req).await?)
            }
            RpcOpCode::NsLookupDentry => {
                let req: zulufs_common::LookupReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.parent.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.lookup_dentry(req).await?)
            }
            RpcOpCode::NsGetattr => {
                let req: zulufs_common::GetattrReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.getattr(req).await?)
            }
            RpcOpCode::NsSetattr => {
                let req: zulufs_common::SetattrReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.setattr(req).await?)
            }
            RpcOpCode::NsUnlink => {
                let req: zulufs_common::UnlinkReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.parent.home_shard()));
                self.ns_for_shard(sh)?.unlink(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsRmdir => {
                let req: zulufs_common::RmdirReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.parent.home_shard()));
                self.ns_for_shard(sh)?.rmdir(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsTruncate => {
                let req: zulufs_common::TruncateReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.truncate(req).await?)
            }
            RpcOpCode::NsDrainPendingZero => {
                let req: zulufs_common::DrainPendingZeroReq =
                    zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                self.ns_for_shard(sh)?.drain_pending_zero(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsReaddir => {
                let req: zulufs_common::ReaddirReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.parent.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.readdir(req).await?)
            }
            RpcOpCode::NsRename => {
                let req = zulufs_common::decode_compact(&payload)?;
                self.ns_for_shard(target_shard)?.rename(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsSymlink => {
                let req: zulufs_common::SymlinkReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.parent.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.symlink(req).await?)
            }
            RpcOpCode::NsReadlink => {
                let req: zulufs_common::ReadlinkReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.readlink(req).await?)
            }
            RpcOpCode::NsLink => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(&self.ns_for_shard(target_shard)?.link(req).await?)
            }
            RpcOpCode::NsReserveChunks => {
                let req: zulufs_common::ReserveChunksReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.reserve_chunks(req).await?)
            }
            RpcOpCode::NsRecordChunkStripeOverride => {
                let req: zulufs_common::RecordChunkStripeOverrideReq =
                    zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.chunk_id.inode_id.home_shard()));
                self.ns_for_shard(sh)?
                    .record_chunk_stripe_override(req)
                    .await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsGetChunkRouting => {
                let req: zulufs_common::GetChunkRoutingReq =
                    zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.chunk_id.inode_id.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.get_chunk_routing(req).await?)
            }
            RpcOpCode::NsCommitWriteBarrier => {
                let req: zulufs_common::CommitWriteBarrierReq =
                    zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.commit_write_barrier(req).await?)
            }
            RpcOpCode::NsSealAndAtomicRename => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .seal_and_atomic_rename(req)
                        .await?,
                )
            }
            RpcOpCode::NsSessionHeartbeat => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .session_heartbeat(req)
                        .await?,
                )
            }
            RpcOpCode::NsFlock => {
                let req: zulufs_common::FlockReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                self.ns_for_shard(sh)?.flock(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsCheckUnsupportedOp => {
                let req = zulufs_common::decode_compact(&payload)?;
                self.ns_for_shard(target_shard)?.check_unsupported_op(req)?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsBootstrapRoot => {
                self.ns_for_shard(target_shard)?.bootstrap_root().await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsGetDirMeta => {
                let req: zulufs_common::GetDirMetaReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.dir_ino.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.get_dir_meta(req).await?)
            }
            RpcOpCode::NsPreShardDir => {
                let req: zulufs_common::PreShardDirReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.dir_ino.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.pre_shard_dir(req).await?)
            }
            RpcOpCode::NsSplitDirSubrange => {
                let req: zulufs_common::SplitDirSubrangeReq =
                    zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.dir_ino.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.split_dir_subrange(req).await?)
            }
            RpcOpCode::NsFreezeSubrange => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .freeze_subrange(req)
                        .await?,
                )
            }
            RpcOpCode::NsInstallPartitionEntries => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .install_partition_entries(req)
                        .await?,
                )
            }
            RpcOpCode::NsCommitPartitionSplit => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .commit_partition_split(req)
                        .await?,
                )
            }
            RpcOpCode::NsApplyOutboxOp => {
                let req = zulufs_common::decode_compact(&payload)?;
                self.ns_for_shard(target_shard)?
                    .apply_outbox_op(req)
                    .await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsFreezeEmptyPartition => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .freeze_empty_partition(req)
                        .await?,
                )
            }
            RpcOpCode::NsUnfreezePartition => {
                let req = zulufs_common::decode_compact(&payload)?;
                self.ns_for_shard(target_shard)?
                    .unfreeze_partition(req)
                    .await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsSetDirQuota => {
                let req: zulufs_common::SetDirQuotaReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.dir_ino.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.set_dir_quota(req).await?)
            }
            RpcOpCode::NsGetDirQuota => {
                let req: zulufs_common::GetDirQuotaReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.dir_ino.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.get_dir_quota(req).await?)
            }
            RpcOpCode::NsListTrash => {
                encode_ok(&self.ns_for_shard(target_shard)?.list_trash().await?)
            }
            RpcOpCode::NsRestoreTrash => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(&self.ns_for_shard(target_shard)?.restore_trash(req).await?)
            }
            RpcOpCode::NsPurgeTrash => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(&self.ns_for_shard(target_shard)?.purge_trash(req).await?)
            }
            RpcOpCode::NsListInodes => {
                encode_ok(&self.ns_for_shard(target_shard)?.list_inodes().await?)
            }
            RpcOpCode::NsCrossShardRenameCommit => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .cross_shard_rename_commit(req)
                        .await?,
                )
            }
            RpcOpCode::NsVerifyWriterHandle => {
                let req: zulufs_common::VerifyWriterHandleReq =
                    zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.verify_writer_handle(req).await?)
            }
            RpcOpCode::NsUnlinkChecked => {
                let req: zulufs_common::CheckedUnlinkReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.req.parent.home_shard()));
                self.ns_for_shard(sh)?.unlink_checked(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsRmdirChecked => {
                let req: zulufs_common::CheckedRmdirReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.req.parent.home_shard()));
                self.ns_for_shard(sh)?.rmdir_checked(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsRenameChecked => {
                let req = zulufs_common::decode_compact(&payload)?;
                self.ns_for_shard(target_shard)?.rename_checked(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsSealAndAtomicRenameChecked => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .seal_and_atomic_rename_checked(req)
                        .await?,
                )
            }
            RpcOpCode::NsSyncDirOwnerMode => {
                let req: zulufs_common::SyncDirOwnerModeReq =
                    zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.dir_ino.home_shard()));
                self.ns_for_shard(sh)?.sync_dir_owner_mode(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsGetDirOwnerMode => {
                let req: zulufs_common::GetDirOwnerModeReq =
                    zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.dir_ino.home_shard()));
                let resp = self.ns_for_shard(sh)?.get_dir_owner_mode(req).await?;
                Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
            }
            RpcOpCode::NsGetShardLoad => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(&self.ns_for_shard(target_shard)?.get_shard_load(req).await?)
            }
            RpcOpCode::NsPruneOutboxDedup => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .prune_outbox_dedup(req)
                        .await?,
                )
            }
            RpcOpCode::NsAcquireQuotaGrant => {
                let req: zulufs_common::AcquireQuotaGrantReq =
                    zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.quota_root_ino.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.acquire_quota_grant(req).await?)
            }
            RpcOpCode::NsRecallQuotaGrant => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .recall_quota_grant(req)
                        .await?,
                )
            }
            RpcOpCode::NsGetQuotaGrantStatus => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .get_quota_grant_status(req)
                        .await?,
                )
            }
            RpcOpCode::NsListQuotaTrash => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .list_quota_trash(req)
                        .await?,
                )
            }
            RpcOpCode::RdmaExchangeQp => Err(ZulufsError::RdmaUnavailable(
                "MetaServer serves control-plane RPCs over the TCP Control lane (ADR-0004)".into(),
            )),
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
