//! Co-located `MetaServer` hosting `PlacementGroup` (`gid = 0`) + `NamespaceGroup(HomeShardId(0))`
//! (`gid = 1`) over ONE shared `KvEngine + DirIndexStore` and ONE `zulufs-transport` endpoint.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use openraft::raft::{AppendEntriesRequest, InstallSnapshotRequest, VoteRequest};
use openraft::{BasicNode, Config as RaftConfig, Raft};
use parking_lot::RwLock;
use roaring::RoaringTreemap;
use serde::Serialize;
use zulufs_common::{
    CONTROL_AUTH_ENVELOPE_LEN, CompleteProbationReq, ControlAuthRole, DEFAULT_AUTH_MAX_SKEW_MS,
    DetachTailLearnerReq, HomeShardId, HostId, PollHealingTasksReq, PromoteTailLearnerReq, RackId,
    RegisterTargetReq, ReportFatalIoReq, ReportHealthAndWitnessReq, Result, RpcOpCode,
    StartTargetDrainReq, TargetHeartbeatReq, TargetId, VerifyRetirementFenceReq,
    WIRE_FLAG_HAS_AUTH_ENVELOPE, ZulufsError, ct_eq_32, current_wall_ms, default_admin_auth_secret,
    default_break_glass_auth_secret, default_node_auth_secret, derive_target_node_key,
    endpoint_host_part, format_target_node_token, open_authenticated_admin_response,
    random_auth_nonce, seal_authenticated_admin_response, seal_authenticated_payload_with_nonce,
};
use zulufs_kv::{DirIndexStore, KvEngine, PurgedInodeCompactionFilter};
use zulufs_transport::{
    DedupDecision, DualModeConfig, DualModeTransport, EndpointAddr, RpcContext, RpcDedupCache,
    RpcHandler, TcpTransport,
};

use crate::namespace::{NamespaceConfig, NamespaceFsm, NamespaceService};
use crate::placement::{PlacementConfig, PlacementFsm, PlacementService, PlacementState};
use crate::raft_adaptor::{
    KvRaftLogStore, KvRaftStateMachine, MetaTypeConfig, PLACEMENT_GROUP_ID, RaftGroupWireReq,
    TransportRaftNetworkFactory, namespace_group_id, open_group_cfs,
};

/// Role-separated cryptographic authentication credentials for `MetaServer` (`ADR-0004`).
///
/// - `node_secret`: authenticates intra-cluster Raft RPCs (`ClusterNode`) and derives per-target
///   `TargetNode` keys bound strictly to `(TargetId, HostId, RackId, endpoint)`.
/// - `admin_secret`: distinct operator credential required for administrative RPCs (`drain`,
///   `undrain`, `enroll`, `pivot-rebuild`, `drain-status`, `cluster status`).
/// - `break_glass_secret`: optional high-privilege credential (`None` = disabled by default!)
///   required for availability/durability-reducing overrides (`StartTargetDrain { force: true }`
///   and `DecommissionTarget`).
#[derive(Clone)]
pub struct MetaAuthConfig {
    pub node_secret: [u8; 32],
    pub admin_secret: [u8; 32],
    pub break_glass_secret: Option<[u8; 32]>,
}

impl fmt::Debug for MetaAuthConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetaAuthConfig")
            .field("node_secret", &"<redacted-256bit>")
            .field("admin_secret", &"<redacted-256bit>")
            .field("break_glass_enabled", &self.break_glass_secret.is_some())
            .finish()
    }
}

impl Default for MetaAuthConfig {
    fn default() -> Self {
        Self {
            node_secret: default_node_auth_secret(),
            admin_secret: default_admin_auth_secret(),
            break_glass_secret: default_break_glass_auth_secret(),
        }
    }
}

impl MetaAuthConfig {
    pub fn validate(&self) -> Result<()> {
        if ct_eq_32(&self.node_secret, &[0u8; 32]) {
            return Err(ZulufsError::InvalidArgument(
                "MetaAuthConfig::node_secret must not be all zeros".into(),
            ));
        }
        if ct_eq_32(&self.admin_secret, &[0u8; 32]) {
            return Err(ZulufsError::InvalidArgument(
                "MetaAuthConfig::admin_secret must not be all zeros".into(),
            ));
        }
        if ct_eq_32(&self.node_secret, &self.admin_secret) {
            return Err(ZulufsError::InvalidArgument(
                "MetaAuthConfig requires distinct node_secret and admin_secret for privilege separation".into(),
            ));
        }
        if let Some(ref bg) = self.break_glass_secret {
            if ct_eq_32(bg, &[0u8; 32]) {
                return Err(ZulufsError::InvalidArgument(
                    "MetaAuthConfig::break_glass_secret must not be all zeros".into(),
                ));
            }
            if ct_eq_32(bg, &self.node_secret) || ct_eq_32(bg, &self.admin_secret) {
                return Err(ZulufsError::InvalidArgument(
                    "MetaAuthConfig::break_glass_secret must be distinct from node_secret and admin_secret".into(),
                ));
            }
        }
        Ok(())
    }
}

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
    pub auth: MetaAuthConfig,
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
            auth: MetaAuthConfig::default(),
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
    auth: MetaAuthConfig,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
}

impl<K: KvEngine + DirIndexStore> MetaServer<K> {
    /// Starts a co-located `MetaServer` (`PlacementGroup` `gid=0` + `NamespaceGroup` `gid=1`)
    /// on a single shared `kv` engine and single network listener.
    pub async fn start(config: MetaServerConfig, kv: Arc<K>) -> Result<Arc<Self>> {
        if config.node_id == 0 {
            return Err(ZulufsError::InvalidArgument(
                "MetaServerConfig::node_id must be non-zero".into(),
            ));
        }
        config.auth.validate()?;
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
        let p_net = TransportRaftNetworkFactory::new_with_auth(
            PLACEMENT_GROUP_ID,
            Arc::clone(&transport),
            config.auth.node_secret,
        );
        let p_raft = Raft::new(config.node_id, Arc::clone(&raft_cfg), p_net, p_log, p_sm)
            .await
            .map_err(|e| ZulufsError::Kv(format!("PlacementGroup Raft::new failed: {e}")))?;
        let placement = PlacementService::new_with_transport(
            p_raft,
            p_fsm,
            Arc::clone(&transport),
            config.auth.node_secret,
        );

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
            let n_net = TransportRaftNetworkFactory::new_with_auth(
                ns_gid,
                Arc::clone(&transport),
                config.auth.node_secret,
            );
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
            node_id: config.node_id,
            placement: Arc::clone(&placement),
            shards: shards.clone(),
            gid_to_shard,
            default_shard,
            auth: config.auth.clone(),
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
            auth: config.auth,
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
    pub fn auth_config(&self) -> &MetaAuthConfig {
        &self.auth
    }

    /// Mints a target-scoped admission token (`zulufs-target-v1:<64-hex>`) cryptographically bound
    /// strictly to `(target_id, host_id, rack_id, endpoint)` without exposing `node_secret`.
    pub fn issue_target_admission_token(
        &self,
        target_id: TargetId,
        host_id: HostId,
        rack_id: RackId,
        endpoint: &str,
    ) -> String {
        format_target_node_token(
            &self.auth.node_secret,
            target_id,
            host_id,
            rack_id,
            endpoint,
        )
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
            let raw_req = zulufs_common::encode_compact(&req)?;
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
                    let req_nonce = random_auth_nonce();
                    let sealed = Bytes::from(seal_authenticated_payload_with_nonce(
                        ControlAuthRole::ClusterNode,
                        &self.auth.node_secret,
                        RpcOpCode::PlacementRegisterShard as u16,
                        current_wall_ms(),
                        req_nonce,
                        &raw_req,
                    ));
                    let hdr = zulufs_common::WireFrameHeader::new(
                        RpcOpCode::PlacementRegisterShard as u16,
                        zulufs_common::WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
                        self.transport.tcp().next_request_id(),
                        zulufs_common::ChainEpoch(0),
                        zulufs_common::ChunkVersion::ZERO,
                        sealed.len() as u32,
                        0,
                    );
                    match self.transport.call_rpc(&ep, hdr, sealed).await {
                        Ok(raw) => {
                            if let Ok((_responder_id, verified)) = open_authenticated_admin_response(
                                &raw,
                                &self.auth.node_secret,
                                ControlAuthRole::ClusterNode,
                                RpcOpCode::PlacementRegisterShard as u16,
                                &req_nonce,
                            ) && zulufs_common::decode_compact::<
                                zulufs_common::PlacementGetShardMapResp,
                            >(verified)
                            .is_ok()
                            {
                                leader_ep = Some(ep);
                                registered = true;
                                break;
                            }
                        }
                        Err(ZulufsError::NotLeader {
                            leader_addr: Some(addr),
                            ..
                        }) => {
                            let lep = EndpointAddr::from(addr.as_str());
                            if ep_list.iter().any(|s| s == lep.as_str()) {
                                leader_ep = Some(lep);
                            }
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
    node_id: u64,
    placement: Arc<PlacementService>,
    shards: BTreeMap<HomeShardId, Arc<NamespaceService<K>>>,
    gid_to_shard: BTreeMap<u32, HomeShardId>,
    default_shard: HomeShardId,
    auth: MetaAuthConfig,
    dedup: Arc<RpcDedupCache>,
}

struct VerifiedAuth {
    inner_payload: Bytes,
    auth_nonce: Option<crate::placement::AuthNonce>,
    target_resp_seal: Option<([u8; 32], TargetId, [u8; 16])>,
    peer_resp_seal: Option<([u8; 32], u64, [u8; 16])>,
    admin_resp_seal: Option<([u8; 32], ControlAuthRole, u64, [u8; 16])>,
}

fn encode_ok<T: Serialize>(val: &T) -> Result<Bytes> {
    zulufs_common::encode_compact_bytes(val)
}

fn canonical_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(v6),
        },
        v4 => v4,
    }
}

fn verify_peer_matches_advertised_endpoint(
    peer_addr: Option<SocketAddr>,
    endpoint: &str,
) -> Result<()> {
    let host = endpoint_host_part(endpoint);
    if host.is_empty() {
        return Err(ZulufsError::InvalidArgument(
            "target endpoint must include a non-empty host:port".into(),
        ));
    }
    let Some(peer) = peer_addr else {
        return Ok(());
    };
    let peer_ip = canonical_ip(peer.ip());
    if let Ok(adv_raw) = host.parse::<IpAddr>() {
        let adv_ip = canonical_ip(adv_raw);
        if adv_ip.is_unspecified() {
            return Err(ZulufsError::InvalidArgument(format!(
                "target endpoint {endpoint} must advertise a concrete routable address"
            )));
        }
        if (adv_ip.is_loopback() && peer_ip.is_loopback()) || adv_ip == peer_ip {
            return Ok(());
        }
        return Err(ZulufsError::PermissionDenied(format!(
            "peer socket IP {peer_ip} does not match advertised target endpoint {endpoint}"
        )));
    }
    if host.eq_ignore_ascii_case("localhost") && !peer_ip.is_loopback() {
        return Err(ZulufsError::PermissionDenied(format!(
            "non-loopback peer {peer_ip} cannot advertise localhost endpoint {endpoint}"
        )));
    }
    Ok(())
}

impl<K: KvEngine + DirIndexStore> MetaRpcHandler<K> {
    fn resolve_registered_target_key(
        &self,
        st: &PlacementState,
        target_id: TargetId,
    ) -> Result<[u8; 32]> {
        if let Some(info) = st.chain_table.targets.get(&target_id) {
            return Ok(derive_target_node_key(
                &self.auth.node_secret,
                info.target_id,
                info.host_id,
                info.rack_id,
                &info.endpoint,
            ));
        }
        if !self.placement.is_leader() {
            return Err(self.placement.not_leader_err());
        }
        Err(ZulufsError::PermissionDenied(format!(
            "unregistered StorageTarget {target_id:?} cannot authenticate control-plane RPC"
        )))
    }

    fn require_break_glass_key(&self, action: &str) -> Result<[u8; 32]> {
        self.auth.break_glass_secret.ok_or_else(|| {
            ZulufsError::PermissionDenied(format!(
                "{action} requires break-glass operator authorization, which is disabled on this MetaServer"
            ))
        })
    }

    fn authorize_and_unwrap(
        &self,
        op: RpcOpCode,
        ctx: &RpcContext,
        payload: Bytes,
    ) -> Result<VerifiedAuth> {
        let has_env = (ctx.header.flags & WIRE_FLAG_HAS_AUTH_ENVELOPE) != 0;
        let requires_auth = matches!(
            op,
            RpcOpCode::RaftAppendEntries
                | RpcOpCode::RaftVote
                | RpcOpCode::RaftInstallSnapshot
                | RpcOpCode::PlacementRegisterTarget
                | RpcOpCode::PlacementTargetHeartbeat
                | RpcOpCode::PlacementBeginTailLearnerSync
                | RpcOpCode::PlacementPromoteTailLearner
                | RpcOpCode::PlacementDecommissionTarget
                | RpcOpCode::PlacementReportHealthAndWitness
                | RpcOpCode::PlacementReportFatalIo
                | RpcOpCode::PlacementTryPivotRebuild
                | RpcOpCode::PlacementCompleteProbation
                | RpcOpCode::PlacementDetachTailLearner
                | RpcOpCode::PlacementRegisterShard
                | RpcOpCode::PlacementPollHealingTasks
                | RpcOpCode::PlacementStartTargetDrain
                | RpcOpCode::PlacementCancelTargetDrain
                | RpcOpCode::PlacementGetDrainStatus
                | RpcOpCode::PlacementGetClusterStatus
                | RpcOpCode::PlacementEnrollTarget
                | RpcOpCode::PlacementVerifyRetirementFence
        );

        if !requires_auth && !has_env {
            return Ok(VerifiedAuth {
                inner_payload: payload,
                auth_nonce: None,
                target_resp_seal: None,
                peer_resp_seal: None,
                admin_resp_seal: None,
            });
        }
        if !has_env {
            return Err(ZulufsError::PermissionDenied(format!(
                "RPC {op:?} requires authenticated control-plane authorization"
            )));
        }

        let now_ms = current_wall_ms();
        let is_raft = matches!(
            op,
            RpcOpCode::RaftAppendEntries | RpcOpCode::RaftVote | RpcOpCode::RaftInstallSnapshot
        );

        // `PlacementDetachTailLearner` may be invoked under `TargetNode` either by `learner_target`
        // (self-detach on log expiry / capacity failure) or by the chain's `Tail` (detaching a
        // stalled `4b` learner).
        if op == RpcOpCode::PlacementDetachTailLearner
            && payload.len() >= CONTROL_AUTH_ENVELOPE_LEN
            && ControlAuthRole::from_u8(payload[0]) == Some(ControlAuthRole::TargetNode)
        {
            let req: DetachTailLearnerReq =
                zulufs_common::decode_compact(&payload[CONTROL_AUTH_ENVELOPE_LEN..])?;
            let st = self.placement.fsm().snapshot_state();
            let mut candidates = vec![req.learner_target];
            if let Some(tail) = st
                .chain_table
                .chains
                .get(&req.chain_id)
                .and_then(|c| c.tail())
                && !candidates.contains(&tail)
            {
                candidates.push(tail);
            }
            let mut saw_known_target = false;
            for cand in candidates {
                if let Some(info) = st.chain_table.targets.get(&cand) {
                    saw_known_target = true;
                    let key = derive_target_node_key(
                        &self.auth.node_secret,
                        info.target_id,
                        info.host_id,
                        info.rack_id,
                        &info.endpoint,
                    );
                    if let Ok((_role, ts_ms, nonce, inner)) =
                        zulufs_common::open_authenticated_payload_with_meta(
                            &payload,
                            ctx.header.op_code,
                            now_ms,
                            DEFAULT_AUTH_MAX_SKEW_MS,
                            |_, _| Ok(key),
                        )
                    {
                        let exp_wall = ts_ms
                            .saturating_add(DEFAULT_AUTH_MAX_SKEW_MS)
                            .saturating_add(crate::placement::autonomy::AUTH_NONCE_CLOCK_MARGIN_MS);
                        return Ok(VerifiedAuth {
                            inner_payload: Bytes::copy_from_slice(inner),
                            auth_nonce: Some((
                                crate::placement::AuthNonceScope::Target(cand),
                                nonce,
                                exp_wall,
                            )),
                            target_resp_seal: Some((key, cand, nonce)),
                            peer_resp_seal: None,
                            admin_resp_seal: None,
                        });
                    }
                }
            }
            if !saw_known_target && !self.placement.is_leader() {
                return Err(self.placement.not_leader_err());
            }
            return Err(ZulufsError::PermissionDenied(
                "PlacementDetachTailLearner TargetNode authentication failed".into(),
            ));
        }

        let mut post_check_endpoint: Option<String> = None;
        let mut resolved_target_seal: Option<([u8; 32], TargetId)> = None;
        let mut resolved_key_out = [0u8; 32];
        let (role, ts_ms, nonce, inner) = zulufs_common::open_authenticated_payload_with_meta(
            &payload,
            ctx.header.op_code,
            now_ms,
            DEFAULT_AUTH_MAX_SKEW_MS,
            |role, inner_bytes| {
                let k = match op {
                    RpcOpCode::RaftAppendEntries
                    | RpcOpCode::RaftVote
                    | RpcOpCode::RaftInstallSnapshot => match role {
                        ControlAuthRole::ClusterNode => Ok(self.auth.node_secret),
                        _ => Err(ZulufsError::PermissionDenied(format!(
                            "{op:?} requires ClusterNode authorization"
                        ))),
                    },
                    RpcOpCode::PlacementRegisterTarget => {
                        let req: RegisterTargetReq = zulufs_common::decode_compact(inner_bytes)?;
                        post_check_endpoint = Some(req.endpoint.clone());
                        match role {
                        ControlAuthRole::TargetNode => {
                            let key = derive_target_node_key(
                                &self.auth.node_secret,
                                req.target_id,
                                req.host_id,
                                req.rack_id,
                                &req.endpoint,
                            );
                            resolved_target_seal = Some((key, req.target_id));
                            Ok(key)
                        }
                        _ => Err(ZulufsError::PermissionDenied(
                            "PlacementRegisterTarget requires target-scoped TargetNode credentials (ClusterNode secrets rejected)"
                                .into(),
                        )),
                    }
                    }
                    RpcOpCode::PlacementTargetHeartbeat => {
                        let req: TargetHeartbeatReq = zulufs_common::decode_compact(inner_bytes)?;
                        match role {
                        ControlAuthRole::TargetNode => {
                            let st = self.placement.fsm().snapshot_state();
                            let key = self.resolve_registered_target_key(&st, req.target_id)?;
                            resolved_target_seal = Some((key, req.target_id));
                            Ok(key)
                        }
                        _ => Err(ZulufsError::PermissionDenied(
                            "PlacementTargetHeartbeat requires target-scoped TargetNode credentials (ClusterNode secrets rejected)"
                                .into(),
                        )),
                    }
                    }
                    RpcOpCode::PlacementReportHealthAndWitness => {
                        let req: ReportHealthAndWitnessReq =
                            zulufs_common::decode_compact(inner_bytes)?;
                        match role {
                        ControlAuthRole::TargetNode => {
                            let st = self.placement.fsm().snapshot_state();
                            let key = self
                                .resolve_registered_target_key(&st, req.reporter_target_id)?;
                            resolved_target_seal = Some((key, req.reporter_target_id));
                            Ok(key)
                        }
                        _ => Err(ZulufsError::PermissionDenied(
                            "PlacementReportHealthAndWitness requires target-scoped TargetNode credentials"
                                .into(),
                        )),
                    }
                    }
                    RpcOpCode::PlacementReportFatalIo => {
                        let req: ReportFatalIoReq = zulufs_common::decode_compact(inner_bytes)?;
                        match role {
                        ControlAuthRole::TargetNode => {
                            let st = self.placement.fsm().snapshot_state();
                            let key = self.resolve_registered_target_key(&st, req.target_id)?;
                            resolved_target_seal = Some((key, req.target_id));
                            Ok(key)
                        }
                        _ => Err(ZulufsError::PermissionDenied(
                            "PlacementReportFatalIo requires target-scoped TargetNode credentials"
                                .into(),
                        )),
                    }
                    }
                    RpcOpCode::PlacementPollHealingTasks => {
                        let req: PollHealingTasksReq = zulufs_common::decode_compact(inner_bytes)?;
                        match role {
                        ControlAuthRole::TargetNode => {
                            let st = self.placement.fsm().snapshot_state();
                            let key = self.resolve_registered_target_key(&st, req.target_id)?;
                            resolved_target_seal = Some((key, req.target_id));
                            Ok(key)
                        }
                        _ => Err(ZulufsError::PermissionDenied(
                            "PlacementPollHealingTasks requires target-scoped TargetNode credentials"
                                .into(),
                        )),
                    }
                    }
                    RpcOpCode::PlacementCompleteProbation => {
                        let req: CompleteProbationReq = zulufs_common::decode_compact(inner_bytes)?;
                        match role {
                        ControlAuthRole::TargetNode => {
                            let st = self.placement.fsm().snapshot_state();
                            let key = self.resolve_registered_target_key(&st, req.target_id)?;
                            resolved_target_seal = Some((key, req.target_id));
                            Ok(key)
                        }
                        _ => Err(ZulufsError::PermissionDenied(
                            "PlacementCompleteProbation requires target-scoped TargetNode credentials"
                                .into(),
                        )),
                    }
                    }
                    RpcOpCode::PlacementVerifyRetirementFence => {
                        let req: VerifyRetirementFenceReq =
                            zulufs_common::decode_compact(inner_bytes)?;
                        match role {
                        ControlAuthRole::TargetNode => {
                            let st = self.placement.fsm().snapshot_state();
                            let key = self.resolve_registered_target_key(&st, req.target_id)?;
                            resolved_target_seal = Some((key, req.target_id));
                            Ok(key)
                        }
                        _ => Err(ZulufsError::PermissionDenied(
                            "PlacementVerifyRetirementFence requires target-scoped TargetNode credentials"
                                .into(),
                        )),
                    }
                    }
                    RpcOpCode::PlacementPromoteTailLearner => {
                        let req: PromoteTailLearnerReq =
                            zulufs_common::decode_compact(inner_bytes)?;
                        match role {
                            ControlAuthRole::TargetNode => {
                                let st = self.placement.fsm().snapshot_state();
                                if let Some(chain) = st.chain_table.chains.get(&req.chain_id)
                                    && let Some(learner_tid) = chain.tail_learner
                                {
                                    let evicting_live_member =
                                        chain.members.contains(&req.replace_member);
                                    let plan_matches =
                                        st.ext.healing_plans.get(&req.chain_id.0).is_some_and(
                                            |p| {
                                                p.learner_target == learner_tid
                                                    && p.replace_member == req.replace_member
                                            },
                                        );
                                    let plan_mismatches =
                                        st.ext.healing_plans.get(&req.chain_id.0).is_some_and(
                                            |p| {
                                                p.learner_target != learner_tid
                                                    || p.replace_member != req.replace_member
                                            },
                                        );
                                    if plan_mismatches || (evicting_live_member && !plan_matches) {
                                        if !self.placement.is_leader() {
                                            return Err(self.placement.not_leader_err());
                                        }
                                        return Err(ZulufsError::PermissionDenied(format!(
                                            "TargetNode tail_learner {:?} is not authorized to evict {:?} on {:?}",
                                            learner_tid, req.replace_member, req.chain_id
                                        )));
                                    }
                                    let key =
                                        self.resolve_registered_target_key(&st, learner_tid)?;
                                    resolved_target_seal = Some((key, learner_tid));
                                    Ok(key)
                                } else if !self.placement.is_leader() {
                                    Err(self.placement.not_leader_err())
                                } else {
                                    Err(ZulufsError::PermissionDenied(format!(
                                        "no active tail_learner authorized to promote on {:?}",
                                        req.chain_id
                                    )))
                                }
                            }
                            ControlAuthRole::ClusterNode => Ok(self.auth.node_secret),
                            ControlAuthRole::BreakGlassAdmin => {
                                self.require_break_glass_key("PlacementPromoteTailLearner")
                            }
                            ControlAuthRole::OperatorAdmin | ControlAuthRole::CoordinatorFence => {
                                Err(ZulufsError::PermissionDenied(format!(
                                    "PlacementPromoteTailLearner does not accept {role:?} credentials"
                                )))
                            }
                        }
                    }
                    RpcOpCode::PlacementDetachTailLearner
                    | RpcOpCode::PlacementBeginTailLearnerSync => match role {
                        ControlAuthRole::ClusterNode => Ok(self.auth.node_secret),
                        ControlAuthRole::BreakGlassAdmin => {
                            self.require_break_glass_key("Placement chain mutation")
                        }
                        ControlAuthRole::TargetNode
                        | ControlAuthRole::OperatorAdmin
                        | ControlAuthRole::CoordinatorFence => Err(ZulufsError::PermissionDenied(
                            format!("{op:?} does not accept {role:?} credentials"),
                        )),
                    },
                    RpcOpCode::PlacementRegisterShard => match role {
                        ControlAuthRole::ClusterNode => Ok(self.auth.node_secret),
                        ControlAuthRole::OperatorAdmin => Ok(self.auth.admin_secret),
                        ControlAuthRole::BreakGlassAdmin => {
                            self.require_break_glass_key("Placement admin mutation")
                        }
                        ControlAuthRole::TargetNode | ControlAuthRole::CoordinatorFence => {
                            Err(ZulufsError::PermissionDenied(format!(
                                "{op:?} does not accept {role:?} credentials"
                            )))
                        }
                    },
                    RpcOpCode::PlacementStartTargetDrain => {
                        let req: StartTargetDrainReq = zulufs_common::decode_compact(inner_bytes)?;
                        if req.force {
                            match role {
                            ControlAuthRole::BreakGlassAdmin => {
                                self.require_break_glass_key("PlacementStartTargetDrain(force=true)")
                            }
                            _ => Err(ZulufsError::PermissionDenied(
                                "PlacementStartTargetDrain(force=true) requires BreakGlassAdmin authorization"
                                    .into(),
                            )),
                        }
                        } else {
                            match role {
                            ControlAuthRole::OperatorAdmin => Ok(self.auth.admin_secret),
                            ControlAuthRole::BreakGlassAdmin => {
                                self.require_break_glass_key("PlacementStartTargetDrain")
                            }
                            _ => Err(ZulufsError::PermissionDenied(
                                "PlacementStartTargetDrain requires OperatorAdmin authorization (node credentials rejected)"
                                    .into(),
                            )),
                        }
                        }
                    }
                    RpcOpCode::PlacementDecommissionTarget => match role {
                        ControlAuthRole::BreakGlassAdmin => {
                            self.require_break_glass_key("PlacementDecommissionTarget")
                        }
                        _ => Err(ZulufsError::PermissionDenied(
                            "PlacementDecommissionTarget requires BreakGlassAdmin authorization"
                                .into(),
                        )),
                    },
                    RpcOpCode::PlacementCancelTargetDrain
                    | RpcOpCode::PlacementTryPivotRebuild
                    | RpcOpCode::PlacementGetDrainStatus
                    | RpcOpCode::PlacementGetClusterStatus
                    | RpcOpCode::PlacementEnrollTarget => match role {
                        ControlAuthRole::OperatorAdmin => Ok(self.auth.admin_secret),
                        ControlAuthRole::BreakGlassAdmin => {
                            self.require_break_glass_key("Placement operator admin RPC")
                        }
                        _ => Err(ZulufsError::PermissionDenied(format!(
                            "{op:?} requires OperatorAdmin authorization (node credentials rejected)"
                        ))),
                    },
                    RpcOpCode::PlacementGetChainTable
                    | RpcOpCode::PlacementGetAllocView
                    | RpcOpCode::PlacementGetShardMap => match role {
                        ControlAuthRole::ClusterNode => Ok(self.auth.node_secret),
                        ControlAuthRole::OperatorAdmin => Ok(self.auth.admin_secret),
                        ControlAuthRole::BreakGlassAdmin => {
                            self.require_break_glass_key("BreakGlassAdmin RPC")
                        }
                        ControlAuthRole::TargetNode | ControlAuthRole::CoordinatorFence => {
                            Err(ZulufsError::PermissionDenied(format!(
                                "{op:?} does not accept {role:?} auth envelopes"
                            )))
                        }
                    },
                    _ => Err(ZulufsError::PermissionDenied(format!(
                        "{op:?} does not accept control-plane auth envelopes"
                    ))),
                }?;
                resolved_key_out = k;
                Ok(k)
            },
        )?;

        if let Some(ep) = post_check_endpoint {
            verify_peer_matches_advertised_endpoint(ctx.peer_addr, &ep)?;
        }

        let scope = match resolved_target_seal {
            Some((_, tid)) => crate::placement::AuthNonceScope::Target(tid),
            None if role == ControlAuthRole::ClusterNode => {
                crate::placement::AuthNonceScope::ClusterNode
            }
            None => crate::placement::AuthNonceScope::Admin,
        };
        let exp_wall = ts_ms
            .saturating_add(DEFAULT_AUTH_MAX_SKEW_MS)
            .saturating_add(crate::placement::autonomy::AUTH_NONCE_CLOCK_MARGIN_MS);
        let auth_nonce = (!is_raft).then_some((scope, nonce, exp_wall));
        let peer_resp_seal = is_raft.then_some((self.auth.node_secret, self.node_id, nonce));
        let target_resp_seal = resolved_target_seal.map(|(k, tid)| (k, tid, nonce));
        let admin_resp_seal = (!is_raft && target_resp_seal.is_none()).then_some((
            resolved_key_out,
            role,
            self.node_id,
            nonce,
        ));
        Ok(VerifiedAuth {
            inner_payload: Bytes::copy_from_slice(inner),
            auth_nonce,
            target_resp_seal,
            peer_resp_seal,
            admin_resp_seal,
        })
    }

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
        auth_nonce: Option<crate::placement::AuthNonce>,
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
                encode_ok(
                    &self
                        .placement
                        .register_target_with_nonce(req, auth_nonce)
                        .await?,
                )
            }
            RpcOpCode::PlacementTargetHeartbeat => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .placement
                        .target_heartbeat_with_nonce(req, auth_nonce)
                        .await?,
                )
            }
            RpcOpCode::PlacementGetChainTable => encode_ok(
                &self
                    .placement
                    .get_chain_table_with_nonce(auth_nonce)
                    .await?,
            ),
            RpcOpCode::PlacementGetAllocView => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .placement
                        .get_alloc_view_with_nonce(req, auth_nonce)
                        .await?,
                )
            }
            RpcOpCode::PlacementBeginTailLearnerSync => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .placement
                        .begin_tail_learner_sync_with_nonce(req, auth_nonce)
                        .await?,
                )
            }
            RpcOpCode::PlacementPromoteTailLearner => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .placement
                        .promote_tail_learner_with_nonce(req, auth_nonce)
                        .await?,
                )
            }
            RpcOpCode::PlacementDecommissionTarget => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .placement
                        .decommission_target_with_nonce(req, auth_nonce)
                        .await?,
                )
            }
            RpcOpCode::PlacementReportHealthAndWitness => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .placement
                        .report_health_and_witness_with_nonce(req, auth_nonce)
                        .await?,
                )
            }
            RpcOpCode::PlacementReportFatalIo => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .placement
                        .report_fatal_io_with_nonce(req, auth_nonce)
                        .await?,
                )
            }
            RpcOpCode::PlacementTryPivotRebuild => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .placement
                        .try_pivot_rebuild_with_nonce(req, auth_nonce)
                        .await?,
                )
            }
            RpcOpCode::PlacementCompleteProbation => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .placement
                        .complete_probation_with_nonce(req, auth_nonce)
                        .await?,
                )
            }
            RpcOpCode::PlacementDetachTailLearner => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .placement
                        .detach_tail_learner_with_nonce(req, auth_nonce)
                        .await?,
                )
            }
            RpcOpCode::PlacementGetShardMap => {
                encode_ok(&self.placement.get_shard_map_with_nonce(auth_nonce).await?)
            }
            RpcOpCode::PlacementRegisterShard => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .placement
                        .register_shard_with_nonce(req, auth_nonce)
                        .await?,
                )
            }
            RpcOpCode::PlacementPollHealingTasks => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .placement
                        .poll_healing_tasks_with_nonce(req, auth_nonce)
                        .await?,
                )
            }
            RpcOpCode::PlacementStartTargetDrain => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .placement
                        .start_target_drain_with_nonce(req, auth_nonce)
                        .await?,
                )
            }
            RpcOpCode::PlacementCancelTargetDrain => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .placement
                        .cancel_target_drain_with_nonce(req, auth_nonce)
                        .await?,
                )
            }
            RpcOpCode::PlacementGetDrainStatus => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .placement
                        .get_drain_status_with_nonce(req, auth_nonce)
                        .await?,
                )
            }
            RpcOpCode::PlacementGetClusterStatus => encode_ok(
                &self
                    .placement
                    .get_cluster_status_with_nonce(auth_nonce)
                    .await?,
            ),
            RpcOpCode::PlacementEnrollTarget => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .placement
                        .enroll_target_with_nonce(req, auth_nonce)
                        .await?,
                )
            }
            RpcOpCode::PlacementVerifyRetirementFence => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .placement
                        .verify_retirement_fence_with_nonce(req, auth_nonce)
                        .await?,
                )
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
            let verified = self.authorize_and_unwrap(op, &ctx, payload)?;
            let use_dedup = ctx.header.is_mutating()
                && verified.auth_nonce.is_none()
                && verified.target_resp_seal.is_none()
                && verified.peer_resp_seal.is_none()
                && verified.admin_resp_seal.is_none();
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
                .dispatch(
                    op,
                    ctx.header.target_shard(),
                    verified.inner_payload,
                    verified.auth_nonce,
                )
                .await?;
            if let Some(g) = guard {
                g.finish_ok(bytes.clone());
            }
            if let Some((key, tid, req_nonce)) = verified.target_resp_seal {
                Ok(Bytes::from(zulufs_common::seal_authenticated_response(
                    &key,
                    ctx.header.op_code,
                    &req_nonce,
                    tid,
                    &bytes,
                )))
            } else if let Some((key, peer_id, req_nonce)) = verified.peer_resp_seal {
                Ok(Bytes::from(
                    zulufs_common::seal_authenticated_peer_response(
                        &key,
                        ctx.header.op_code,
                        &req_nonce,
                        peer_id,
                        &bytes,
                    ),
                ))
            } else if let Some((key, role, node_id, req_nonce)) = verified.admin_resp_seal {
                Ok(Bytes::from(seal_authenticated_admin_response(
                    &key,
                    role,
                    ctx.header.op_code,
                    &req_nonce,
                    node_id,
                    &bytes,
                )))
            } else {
                Ok(bytes)
            }
        })
    }
}

/// Convenience helper returning the default M2 single-shard `HomeShardId(0)`.
pub const fn default_home_shard() -> HomeShardId {
    HomeShardId(0)
}
