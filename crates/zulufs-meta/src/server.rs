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
use serde::{Deserialize, Serialize};
use zulufs_common::{
    CONTROL_AUTH_ENVELOPE_LEN, ChainId, ControlAuthRole, DEFAULT_AUTH_MAX_SKEW_MS, HomeShardId,
    HostId, RackId, Result, RpcOpCode, StartTargetDrainReq, TargetId, WIRE_FLAG_HAS_AUTH_ENVELOPE,
    ZulufsError, ct_eq_32, current_wall_ms, decode_compact_prefix, default_admin_auth_secret,
    default_break_glass_auth_secret, default_node_auth_secret, derive_target_node_key,
    endpoint_host_part, format_target_node_token, seal_authenticated_admin_response,
};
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
            host_placement: true,
            placement_endpoints: Vec::new(),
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
        let placement = PlacementService::with_cluster_routing(
            p_raft,
            p_fsm,
            Arc::clone(&transport),
            config.auth.node_secret,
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
            let n_net = TransportRaftNetworkFactory::new_with_auth(
                ns_gid,
                Arc::clone(&transport),
                config.auth.node_secret,
            );
            let n_raft = Raft::new(config.node_id, Arc::clone(&raft_cfg), n_net, n_log, n_sm)
                .await
                .map_err(|e| ZulufsError::Kv(format!("NamespaceGroup Raft::new failed: {e}")))?;
            let ns = NamespaceService::new_with_auth(
                n_raft,
                Arc::clone(&kv),
                n_cfs,
                n_fsm,
                Arc::clone(&transport),
                Arc::clone(&placement),
                config.auth.node_secret,
            );
            gid_to_shard.insert(ns_gid, shard_id);
            shards.insert(shard_id, ns);
        }

        // 3. Bind multiplexed TCP transport handler.
        let handler = Arc::new(MetaRpcHandler {
            node_id: config.node_id,
            placement: Arc::clone(&placement),
            transport: Arc::clone(&transport),
            shards: shards.clone(),
            gid_to_shard,
            default_shard,
            auth: config.auth.clone(),
            write_cap_verifying_key: zulufs_common::derive_write_cap_verifying_key(
                &config.auth.node_secret,
            ),
            meta_storage_verifying_key: zulufs_common::derive_meta_storage_verifying_key(
                &config.auth.node_secret,
            ),
            dedup: Arc::new(RpcDedupCache::new(4096)),
            ns_cluster_nonces: parking_lot::Mutex::new(NsClusterNonceCache::new(
                MAX_NS_CLUSTER_AUTH_NONCES,
            )),
            peer_auth_key_sem: Arc::new(tokio::sync::Semaphore::new(16)),
            peer_auth_key_rate: parking_lot::Mutex::new(std::collections::HashMap::new()),
            dir_quota_rate: parking_lot::Mutex::new(std::collections::HashMap::new()),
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
                            let _ = ns.flush_pending_shard_write_cap_epoch().await;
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

pub(crate) const fn is_cluster_node_ns_rpc(op: RpcOpCode) -> bool {
    matches!(
        op,
        RpcOpCode::NsFreezeSubrange
            | RpcOpCode::NsInstallPartitionEntries
            | RpcOpCode::NsCommitPartitionSplit
            | RpcOpCode::NsConfirmPartitionSplit
            | RpcOpCode::NsApplyOutboxOp
            | RpcOpCode::NsFreezeEmptyPartition
            | RpcOpCode::NsUnfreezePartition
            | RpcOpCode::NsCrossShardRenameCommit
            | RpcOpCode::NsSyncDirOwnerMode
            | RpcOpCode::NsPruneOutboxDedup
            | RpcOpCode::NsAcquireQuotaGrant
            | RpcOpCode::NsRecallQuotaGrant
            | RpcOpCode::NsGetQuotaGrantStatus
            | RpcOpCode::NsListQuotaTrash
            | RpcOpCode::NsDirRenameLock
            | RpcOpCode::NsVerifyWriterHandle
            | RpcOpCode::NsGetDirOwnerMode
            | RpcOpCode::NsGetShardLoad
            | RpcOpCode::NsProbeRenameSrcState
            | RpcOpCode::NsGetInodeQuotaUsage
            | RpcOpCode::NsGetWriteCapEpoch
    )
}

pub(crate) const fn is_operator_admin_ns_rpc(op: RpcOpCode) -> bool {
    matches!(
        op,
        RpcOpCode::NsPreShardDir
            | RpcOpCode::NsPreShardDirV2
            | RpcOpCode::NsSplitDirSubrange
            | RpcOpCode::NsSplitDirSubrangeV2
            | RpcOpCode::NsSetDirQuota
            | RpcOpCode::NsGetDirQuota
            | RpcOpCode::NsListTrash
            | RpcOpCode::NsListTrashV2
            | RpcOpCode::NsRestoreTrash
            | RpcOpCode::NsRestoreTrashV2
            | RpcOpCode::NsPurgeTrash
            | RpcOpCode::NsListInodes
    )
}

/// Hard capacity bound for authenticated `ClusterNode` shard-to-shard Namespace RPC replay
/// protection (~16 MiB max), preventing unbounded memory growth and O(N) mutex scans.
const MAX_NS_CLUSTER_AUTH_NONCES: usize = 131_072;
const MAX_NS_CLUSTER_NONCE_EXPIRY_PER_CALL: usize = 64;

struct NsClusterNonceCache {
    cap: usize,
    nonces: std::collections::HashMap<[u8; 16], (u64, std::time::Instant)>,
    by_mono_expiry: std::collections::BTreeSet<(std::time::Instant, [u8; 16])>,
    wall_rollback_defer_until: Option<std::time::Instant>,
}

impl NsClusterNonceCache {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            nonces: std::collections::HashMap::new(),
            by_mono_expiry: std::collections::BTreeSet::new(),
            wall_rollback_defer_until: None,
        }
    }

    fn drain_expired_step(
        &mut self,
        now_wall: u64,
        now_mono: std::time::Instant,
        max_steps: usize,
    ) {
        if self.wall_rollback_defer_until.is_some_and(|u| now_mono < u) {
            return;
        }
        let mut steps = 0usize;
        while steps < max_steps {
            let Some(&(exp_mono, old_nonce)) = self.by_mono_expiry.first() else {
                break;
            };
            if exp_mono > now_mono {
                break;
            }
            self.by_mono_expiry.pop_first();
            steps += 1;
            if let Some(&(exp_wall, cur_mono)) = self.nonces.get(&old_nonce)
                && cur_mono == exp_mono
            {
                if now_wall > exp_wall {
                    self.nonces.remove(&old_nonce);
                } else {
                    // Wall clock stepped backward relative to monotonic timer: defer re-check by 5 s
                    // and short-circuit further scanning so a full cache stays O(1) under the mutex.
                    let deferred = now_mono + std::time::Duration::from_secs(5);
                    self.nonces.insert(old_nonce, (exp_wall, deferred));
                    self.by_mono_expiry.insert((deferred, old_nonce));
                    self.wall_rollback_defer_until = Some(deferred);
                    break;
                }
            }
        }
    }

    fn check_and_insert(
        &mut self,
        op: RpcOpCode,
        nonce: [u8; 16],
        exp_wall: u64,
        now_wall: u64,
        now_mono: std::time::Instant,
    ) -> Result<()> {
        if nonce == [0u8; 16] {
            return Err(ZulufsError::PermissionDenied(format!(
                "{op:?} rejected zero ClusterNode auth nonce"
            )));
        }
        if self.nonces.contains_key(&nonce) {
            return Err(ZulufsError::PermissionDenied(format!(
                "{op:?} rejected replayed ClusterNode auth nonce"
            )));
        }
        self.drain_expired_step(now_wall, now_mono, MAX_NS_CLUSTER_NONCE_EXPIRY_PER_CALL);
        if self.nonces.len() >= self.cap {
            while let Some(&(exp_mono, _)) = self.by_mono_expiry.first() {
                if exp_mono > now_mono || self.nonces.len() < self.cap {
                    break;
                }
                if self.wall_rollback_defer_until.is_some_and(|u| now_mono < u) {
                    break;
                }
                self.drain_expired_step(now_wall, now_mono, MAX_NS_CLUSTER_NONCE_EXPIRY_PER_CALL);
            }
        }
        if self.nonces.len() >= self.cap {
            return Err(ZulufsError::Busy(format!(
                "{op:?} ClusterNode auth nonce cache full ({} active entries)",
                self.nonces.len()
            )));
        }
        let rem_ms = exp_wall.saturating_sub(now_wall).clamp(
            crate::placement::autonomy::AUTH_NONCE_CLOCK_MARGIN_MS,
            DEFAULT_AUTH_MAX_SKEW_MS
                .saturating_mul(2)
                .saturating_add(crate::placement::autonomy::AUTH_NONCE_CLOCK_MARGIN_MS),
        );
        let exp_mono = now_mono + std::time::Duration::from_millis(rem_ms);
        self.nonces.insert(nonce, (exp_wall, exp_mono));
        self.by_mono_expiry.insert((exp_mono, nonce));
        Ok(())
    }
}

struct MetaRpcHandler<K: KvEngine + DirIndexStore> {
    node_id: u64,
    placement: Arc<PlacementService>,
    transport: Arc<DualModeTransport>,
    shards: BTreeMap<HomeShardId, Arc<NamespaceService<K>>>,
    gid_to_shard: BTreeMap<u32, HomeShardId>,
    default_shard: HomeShardId,
    auth: MetaAuthConfig,
    write_cap_verifying_key: [u8; 32],
    meta_storage_verifying_key: [u8; 32],
    dedup: Arc<RpcDedupCache>,
    ns_cluster_nonces: parking_lot::Mutex<NsClusterNonceCache>,
    peer_auth_key_sem: Arc<tokio::sync::Semaphore>,
    peer_auth_key_rate:
        parking_lot::Mutex<std::collections::HashMap<TargetId, (std::time::Instant, u32)>>,
    dir_quota_rate:
        parking_lot::Mutex<std::collections::HashMap<IpAddr, (std::time::Instant, u32)>>,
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

/// Maximum frame size accepted for non-Raft authenticated control-plane RPCs (`1 MiB`) so forged
/// frames cannot trigger multi-megabyte `HMAC-SHA256` hashing before rejection.
const MAX_CONTROL_AUTH_FRAME_BYTES: usize = 1024 * 1024;

/// Maximum advertised endpoint byte length accepted during zero-copy `PlacementRegisterTarget`
/// prefix decoding before MAC verification.
const MAX_REGISTER_ENDPOINT_BYTES: usize = 512;

#[derive(Deserialize)]
struct RegisterTargetAuthPrefix<'a> {
    target_id: TargetId,
    host_id: HostId,
    rack_id: RackId,
    #[serde(borrow)]
    endpoint: &'a str,
}

#[derive(Clone, Copy)]
enum PromoteAuthCheck {
    Authorized(TargetId),
    NotAuthorized,
    NoActiveLearner,
}

impl<K: KvEngine + DirIndexStore> MetaRpcHandler<K> {
    fn resolve_registered_target_key(&self, target_id: TargetId) -> Result<[u8; 32]> {
        if let Some(key) = self.placement.lookup_registered_target_key(target_id) {
            return Ok(key);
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
        let is_cluster_ns = is_cluster_node_ns_rpc(op);
        let is_admin_ns = is_operator_admin_ns_rpc(op);
        let requires_auth = is_cluster_ns
            || is_admin_ns
            || matches!(
                op,
                RpcOpCode::RaftAppendEntries
                    | RpcOpCode::RaftVote
                    | RpcOpCode::RaftInstallSnapshot
                    | RpcOpCode::PlacementRegisterTarget
                    | RpcOpCode::PlacementTargetHeartbeat
                    | RpcOpCode::PlacementGetWriteCapKey
                    | RpcOpCode::PlacementGetPeerAuthKey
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

        let is_raft = matches!(
            op,
            RpcOpCode::RaftAppendEntries | RpcOpCode::RaftVote | RpcOpCode::RaftInstallSnapshot
        );
        if !is_raft && payload.len() > MAX_CONTROL_AUTH_FRAME_BYTES {
            return Err(ZulufsError::InvalidArgument(format!(
                "authenticated control-plane RPC {op:?} payload ({} bytes) exceeds {} byte limit",
                payload.len(),
                MAX_CONTROL_AUTH_FRAME_BYTES
            )));
        }

        let now_ms = current_wall_ms();

        // `PlacementDetachTailLearner` may be invoked under `TargetNode` either by `learner_target`
        // (self-detach on log expiry / capacity failure) or by the chain's `Tail` (detaching a
        // stalled `4b` learner). Decode only the fixed 8-byte `(ChainId, TargetId)` prefix and use
        // the `O(1)` precomputed auth-key cache without cloning `PlacementState` or allocating `reason`.
        if op == RpcOpCode::PlacementDetachTailLearner
            && payload.len() >= CONTROL_AUTH_ENVELOPE_LEN
            && ControlAuthRole::from_u8(payload[0]) == Some(ControlAuthRole::TargetNode)
        {
            let (chain_id, learner_target): (ChainId, TargetId) =
                decode_compact_prefix(&payload[CONTROL_AUTH_ENVELOPE_LEN..])?;
            let tail_opt = self
                .placement
                .fsm()
                .with_state(|st| st.chain_table.chains.get(&chain_id).and_then(|c| c.tail()));
            let mut candidates = [Some(learner_target), None];
            if let Some(tail) = tail_opt
                && tail != learner_target
            {
                candidates[1] = Some(tail);
            }
            let mut saw_known_target = false;
            for cand in candidates.into_iter().flatten() {
                if let Some(key) = self.placement.lookup_registered_target_key(cand) {
                    saw_known_target = true;
                    if let Ok((_role, ts_ms, nonce, _inner)) =
                        zulufs_common::open_authenticated_payload_with_meta(
                            &payload,
                            ctx.header.op_code,
                            ctx.header.auth_context(),
                            now_ms,
                            DEFAULT_AUTH_MAX_SKEW_MS,
                            |_, _| Ok(key),
                        )
                    {
                        let exp_wall = ts_ms
                            .saturating_add(DEFAULT_AUTH_MAX_SKEW_MS)
                            .saturating_add(crate::placement::autonomy::AUTH_NONCE_CLOCK_MARGIN_MS);
                        return Ok(VerifiedAuth {
                            inner_payload: payload.slice(CONTROL_AUTH_ENVELOPE_LEN..),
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

        let mut resolved_target_seal: Option<([u8; 32], TargetId)> = None;
        let mut resolved_key_out = [0u8; 32];
        let (role, ts_ms, nonce, inner) = zulufs_common::open_authenticated_payload_with_meta(
            &payload,
            ctx.header.op_code,
            ctx.header.auth_context(),
            now_ms,
            DEFAULT_AUTH_MAX_SKEW_MS,
            |role, inner_bytes| {
                if role == ControlAuthRole::StoragePeer {
                    return Err(ZulufsError::PermissionDenied(format!(
                        "{op:?} rejects StoragePeer credentials"
                    )));
                }
                let k = match op {
                    RpcOpCode::RaftAppendEntries
                    | RpcOpCode::RaftVote
                    | RpcOpCode::RaftInstallSnapshot => match role {
                        ControlAuthRole::ClusterNode => Ok(self.auth.node_secret),
                        _ => Err(ZulufsError::PermissionDenied(format!(
                            "{op:?} requires ClusterNode authorization"
                        ))),
                    },
                    op if is_cluster_node_ns_rpc(op) => match role {
                        ControlAuthRole::ClusterNode => Ok(self.auth.node_secret),
                        _ => Err(ZulufsError::PermissionDenied(format!(
                            "{op:?} requires ClusterNode authorization"
                        ))),
                    },
                    op if is_operator_admin_ns_rpc(op) => match role {
                        ControlAuthRole::OperatorAdmin => Ok(self.auth.admin_secret),
                        ControlAuthRole::BreakGlassAdmin => {
                            self.require_break_glass_key("Namespace admin RPC")
                        }
                        ControlAuthRole::ClusterNode => Ok(self.auth.node_secret),
                        ControlAuthRole::TargetNode
                        | ControlAuthRole::CoordinatorFence
                        | ControlAuthRole::StoragePeer => Err(ZulufsError::PermissionDenied(
                            format!(
                                "{op:?} requires OperatorAdmin authorization ({role:?} credentials rejected)"
                            ),
                        )),
                    },
                    RpcOpCode::PlacementRegisterTarget => match role {
                        ControlAuthRole::TargetNode => {
                            let prefix: RegisterTargetAuthPrefix<'_> =
                                decode_compact_prefix(inner_bytes)?;
                            if prefix.endpoint.len() > MAX_REGISTER_ENDPOINT_BYTES {
                                return Err(ZulufsError::InvalidArgument(format!(
                                    "PlacementRegisterTarget endpoint length ({}) exceeds {} byte limit",
                                    prefix.endpoint.len(),
                                    MAX_REGISTER_ENDPOINT_BYTES
                                )));
                            }
                            let key = derive_target_node_key(
                                &self.auth.node_secret,
                                prefix.target_id,
                                prefix.host_id,
                                prefix.rack_id,
                                prefix.endpoint,
                            );
                            resolved_target_seal = Some((key, prefix.target_id));
                            Ok(key)
                        }
                        _ => Err(ZulufsError::PermissionDenied(
                            "PlacementRegisterTarget requires target-scoped TargetNode credentials (ClusterNode secrets rejected)"
                                .into(),
                        )),
                    },
                    RpcOpCode::PlacementTargetHeartbeat => match role {
                        ControlAuthRole::TargetNode => {
                            let target_id: TargetId = decode_compact_prefix(inner_bytes)?;
                            let key = self.resolve_registered_target_key(target_id)?;
                            resolved_target_seal = Some((key, target_id));
                            Ok(key)
                        }
                        _ => Err(ZulufsError::PermissionDenied(
                            "PlacementTargetHeartbeat requires target-scoped TargetNode credentials (ClusterNode secrets rejected)"
                                .into(),
                        )),
                    },
                    RpcOpCode::PlacementGetWriteCapKey | RpcOpCode::PlacementGetPeerAuthKey => {
                        match role {
                            ControlAuthRole::TargetNode => {
                                let target_id: TargetId = decode_compact_prefix(inner_bytes)?;
                                let key = self.resolve_registered_target_key(target_id)?;
                                resolved_target_seal = Some((key, target_id));
                                Ok(key)
                            }
                            _ => Err(ZulufsError::PermissionDenied(format!(
                                "{op:?} requires target-scoped TargetNode credentials (ClusterNode secrets rejected)"
                            ))),
                        }
                    }
                    RpcOpCode::PlacementReportHealthAndWitness => match role {
                        ControlAuthRole::TargetNode => {
                            let reporter_target_id: TargetId = decode_compact_prefix(inner_bytes)?;
                            let key = self.resolve_registered_target_key(reporter_target_id)?;
                            resolved_target_seal = Some((key, reporter_target_id));
                            Ok(key)
                        }
                        _ => Err(ZulufsError::PermissionDenied(
                            "PlacementReportHealthAndWitness requires target-scoped TargetNode credentials"
                                .into(),
                        )),
                    },
                    RpcOpCode::PlacementReportFatalIo => match role {
                        ControlAuthRole::TargetNode => {
                            let target_id: TargetId = decode_compact_prefix(inner_bytes)?;
                            let key = self.resolve_registered_target_key(target_id)?;
                            resolved_target_seal = Some((key, target_id));
                            Ok(key)
                        }
                        _ => Err(ZulufsError::PermissionDenied(
                            "PlacementReportFatalIo requires target-scoped TargetNode credentials"
                                .into(),
                        )),
                    },
                    RpcOpCode::PlacementPollHealingTasks => match role {
                        ControlAuthRole::TargetNode => {
                            let target_id: TargetId = decode_compact_prefix(inner_bytes)?;
                            let key = self.resolve_registered_target_key(target_id)?;
                            resolved_target_seal = Some((key, target_id));
                            Ok(key)
                        }
                        _ => Err(ZulufsError::PermissionDenied(
                            "PlacementPollHealingTasks requires target-scoped TargetNode credentials"
                                .into(),
                        )),
                    },
                    RpcOpCode::PlacementCompleteProbation => match role {
                        ControlAuthRole::TargetNode => {
                            let (_chain_id, target_id): (ChainId, TargetId) =
                                decode_compact_prefix(inner_bytes)?;
                            let key = self.resolve_registered_target_key(target_id)?;
                            resolved_target_seal = Some((key, target_id));
                            Ok(key)
                        }
                        _ => Err(ZulufsError::PermissionDenied(
                            "PlacementCompleteProbation requires target-scoped TargetNode credentials"
                                .into(),
                        )),
                    },
                    RpcOpCode::PlacementVerifyRetirementFence => match role {
                        ControlAuthRole::TargetNode => {
                            let (_chain_id, target_id): (ChainId, TargetId) =
                                decode_compact_prefix(inner_bytes)?;
                            let key = self.resolve_registered_target_key(target_id)?;
                            resolved_target_seal = Some((key, target_id));
                            Ok(key)
                        }
                        _ => Err(ZulufsError::PermissionDenied(
                            "PlacementVerifyRetirementFence requires target-scoped TargetNode credentials"
                                .into(),
                        )),
                    },
                    RpcOpCode::PlacementPromoteTailLearner => match role {
                        ControlAuthRole::TargetNode => {
                            let (chain_id, replace_member): (ChainId, TargetId) =
                                decode_compact_prefix(inner_bytes)?;
                            let check = self.placement.fsm().with_state(|st| {
                                if let Some(chain) = st.chain_table.chains.get(&chain_id)
                                    && let Some(learner_tid) = chain.tail_learner
                                {
                                    let evicting_live_member =
                                        chain.members.contains(&replace_member);
                                    let plan_matches =
                                        st.ext.healing_plans.get(&chain_id.0).is_some_and(|p| {
                                            p.learner_target == learner_tid
                                                && p.replace_member == replace_member
                                        });
                                    let plan_mismatches =
                                        st.ext.healing_plans.get(&chain_id.0).is_some_and(|p| {
                                            p.learner_target != learner_tid
                                                || p.replace_member != replace_member
                                        });
                                    if plan_mismatches || (evicting_live_member && !plan_matches) {
                                        PromoteAuthCheck::NotAuthorized
                                    } else {
                                        PromoteAuthCheck::Authorized(learner_tid)
                                    }
                                } else {
                                    PromoteAuthCheck::NoActiveLearner
                                }
                            });
                            match check {
                                PromoteAuthCheck::Authorized(learner_tid) => {
                                    let key = self.resolve_registered_target_key(learner_tid)?;
                                    resolved_target_seal = Some((key, learner_tid));
                                    Ok(key)
                                }
                                PromoteAuthCheck::NotAuthorized => {
                                    if !self.placement.is_leader() {
                                        Err(self.placement.not_leader_err())
                                    } else {
                                        Err(ZulufsError::PermissionDenied(format!(
                                            "TargetNode tail_learner on {chain_id:?} is not authorized to evict {replace_member:?}"
                                        )))
                                    }
                                }
                                PromoteAuthCheck::NoActiveLearner => {
                                    if !self.placement.is_leader() {
                                        Err(self.placement.not_leader_err())
                                    } else {
                                        Err(ZulufsError::PermissionDenied(format!(
                                            "no active tail_learner authorized to promote on {chain_id:?}"
                                        )))
                                    }
                                }
                            }
                        }
                        ControlAuthRole::ClusterNode => Ok(self.auth.node_secret),
                        ControlAuthRole::BreakGlassAdmin => {
                            self.require_break_glass_key("PlacementPromoteTailLearner")
                        }
                        ControlAuthRole::OperatorAdmin
                        | ControlAuthRole::CoordinatorFence
                        | ControlAuthRole::StoragePeer => Err(ZulufsError::PermissionDenied(
                            format!(
                                "PlacementPromoteTailLearner does not accept {role:?} credentials"
                            ),
                        )),
                    },
                    RpcOpCode::PlacementDetachTailLearner
                    | RpcOpCode::PlacementBeginTailLearnerSync => match role {
                        ControlAuthRole::ClusterNode => Ok(self.auth.node_secret),
                        ControlAuthRole::BreakGlassAdmin => {
                            self.require_break_glass_key("Placement chain mutation")
                        }
                        ControlAuthRole::TargetNode
                        | ControlAuthRole::OperatorAdmin
                        | ControlAuthRole::CoordinatorFence
                        | ControlAuthRole::StoragePeer => Err(ZulufsError::PermissionDenied(
                            format!("{op:?} does not accept {role:?} credentials"),
                        )),
                    },
                    RpcOpCode::PlacementRegisterShard => match role {
                        ControlAuthRole::ClusterNode => Ok(self.auth.node_secret),
                        ControlAuthRole::OperatorAdmin => Ok(self.auth.admin_secret),
                        ControlAuthRole::BreakGlassAdmin => {
                            self.require_break_glass_key("Placement admin mutation")
                        }
                        ControlAuthRole::TargetNode
                        | ControlAuthRole::CoordinatorFence
                        | ControlAuthRole::StoragePeer => Err(ZulufsError::PermissionDenied(
                            format!("{op:?} does not accept {role:?} credentials"),
                        )),
                    },
                    RpcOpCode::PlacementStartTargetDrain => match role {
                        ControlAuthRole::OperatorAdmin | ControlAuthRole::BreakGlassAdmin => {
                            let req: StartTargetDrainReq = decode_compact_prefix(inner_bytes)?;
                            if req.force {
                                match role {
                                    ControlAuthRole::BreakGlassAdmin => self.require_break_glass_key(
                                        "PlacementStartTargetDrain(force=true)",
                                    ),
                                    _ => Err(ZulufsError::PermissionDenied(
                                        "PlacementStartTargetDrain(force=true) requires BreakGlassAdmin authorization"
                                            .into(),
                                    )),
                                }
                            } else if role == ControlAuthRole::OperatorAdmin {
                                Ok(self.auth.admin_secret)
                            } else {
                                self.require_break_glass_key("PlacementStartTargetDrain")
                            }
                        }
                        _ => Err(ZulufsError::PermissionDenied(
                            "PlacementStartTargetDrain requires OperatorAdmin authorization (node credentials rejected)"
                                .into(),
                        )),
                    },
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
                        ControlAuthRole::TargetNode
                        | ControlAuthRole::CoordinatorFence
                        | ControlAuthRole::StoragePeer => Err(ZulufsError::PermissionDenied(
                            format!("{op:?} does not accept {role:?} auth envelopes"),
                        )),
                    },
                    _ if (op as u16 & 0xFF00) == 0x0300
                        && role == ControlAuthRole::ClusterNode =>
                    {
                        Ok(self.auth.node_secret)
                    }
                    _ => Err(ZulufsError::PermissionDenied(format!(
                        "{op:?} does not accept control-plane auth envelopes"
                    ))),
                }?;
                resolved_key_out = k;
                Ok(k)
            },
        )?;

        if op == RpcOpCode::PlacementRegisterTarget {
            let prefix: RegisterTargetAuthPrefix<'_> = decode_compact_prefix(inner)?;
            verify_peer_matches_advertised_endpoint(ctx.peer_addr, prefix.endpoint)?;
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
        let is_authenticated_ns = is_cluster_ns
            || is_admin_ns
            || ((op as u16 & 0xFF00) == 0x0300 && role == ControlAuthRole::ClusterNode);
        if is_admin_ns
            && let Ok(ns) = self.ns_for_shard(ctx.header.target_shard())
            && !ns.is_leader()
        {
            return Err(ns.not_leader_err());
        }
        if is_authenticated_ns {
            let mut nonces = self.ns_cluster_nonces.lock();
            nonces.check_and_insert(op, nonce, exp_wall, now_ms, std::time::Instant::now())?;
        }
        let auth_nonce = (!is_raft && !is_authenticated_ns).then_some((scope, nonce, exp_wall));
        let peer_resp_seal = is_raft.then_some((self.auth.node_secret, self.node_id, nonce));
        let target_resp_seal = resolved_target_seal.map(|(k, tid)| (k, tid, nonce));
        let admin_resp_seal = (!is_raft && target_resp_seal.is_none()).then_some((
            resolved_key_out,
            role,
            self.node_id,
            nonce,
        ));
        Ok(VerifiedAuth {
            inner_payload: payload.slice(CONTROL_AUTH_ENVELOPE_LEN..),
            auth_nonce,
            target_resp_seal,
            peer_resp_seal,
            admin_resp_seal,
        })
    }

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

    fn verify_resource_home_shard(
        op: RpcOpCode,
        target_shard: Option<HomeShardId>,
        expected_shard: HomeShardId,
    ) -> Result<HomeShardId> {
        if let Some(sh) = target_shard
            && sh != expected_shard
        {
            return Err(ZulufsError::InvalidArgument(format!(
                "{op:?} target_shard {sh:?} does not match resource home shard {expected_shard:?}"
            )));
        }
        Ok(expected_shard)
    }

    async fn dispatch(
        &self,
        op: RpcOpCode,
        target_shard: Option<HomeShardId>,
        payload: Bytes,
        auth_nonce: Option<crate::placement::AuthNonce>,
        peer_addr: Option<SocketAddr>,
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
            RpcOpCode::PlacementGetWriteCapKey => {
                let req: zulufs_common::GetWriteCapKeyReq =
                    zulufs_common::decode_compact(&payload)?;
                if req.mask_nonce == [0u8; 16] {
                    return Err(ZulufsError::InvalidArgument(
                        "PlacementGetWriteCapKey mask_nonce must be non-zero".into(),
                    ));
                }
                self.placement
                    .verify_registered_target_boot_with_nonce(
                        req.target_id,
                        req.boot_instance_id,
                        auth_nonce,
                    )
                    .await?;
                let mut target_key = self.resolve_registered_target_key(req.target_id)?;
                let masked_write_cap_key = zulufs_common::mask_write_cap_key_for_target(
                    &target_key,
                    &req.mask_nonce,
                    &self.write_cap_verifying_key,
                );
                target_key.fill(0);
                std::sync::atomic::compiler_fence(std::sync::atomic::Ordering::SeqCst);
                encode_ok(&zulufs_common::GetWriteCapKeyResp {
                    masked_write_cap_key,
                })
            }
            RpcOpCode::PlacementGetPeerAuthKey => {
                let req: zulufs_common::GetPeerAuthKeyReq =
                    zulufs_common::decode_compact(&payload)?;
                if req.mask_nonce == [0u8; 16] {
                    return Err(ZulufsError::InvalidArgument(
                        "PlacementGetPeerAuthKey mask_nonce must be non-zero".into(),
                    ));
                }
                self.placement
                    .verify_registered_target_boot_with_nonce(
                        req.target_id,
                        req.boot_instance_id,
                        auth_nonce,
                    )
                    .await?;
                const MAX_PEER_AUTH_KEY_PER_TARGET_PER_SEC: u32 = 4;
                const PEER_AUTH_KEY_RATE_WINDOW: std::time::Duration =
                    std::time::Duration::from_secs(1);
                {
                    let now = std::time::Instant::now();
                    let mut rate = self.peer_auth_key_rate.lock();
                    if rate.len() > 4096 {
                        rate.retain(|_, (win_start, _)| {
                            now.saturating_duration_since(*win_start) < PEER_AUTH_KEY_RATE_WINDOW
                        });
                    }
                    let entry = rate.entry(req.target_id).or_insert((now, 0));
                    if now.saturating_duration_since(entry.0) >= PEER_AUTH_KEY_RATE_WINDOW {
                        *entry = (now, 1);
                    } else if entry.1 >= MAX_PEER_AUTH_KEY_PER_TARGET_PER_SEC {
                        return Err(ZulufsError::Busy(format!(
                            "PlacementGetPeerAuthKey rate limit exceeded for {:?}; retry",
                            req.target_id
                        )));
                    } else {
                        entry.1 = entry.1.saturating_add(1);
                    }
                }
                let _peer_key_permit = self.peer_auth_key_sem.try_acquire().map_err(|_| {
                    ZulufsError::Busy(
                        "PlacementGetPeerAuthKey concurrency limit reached; retry".into(),
                    )
                })?;
                let mut target_key = self.resolve_registered_target_key(req.target_id)?;
                let masked_storage_peer_key = zulufs_common::mask_storage_peer_key_for_target(
                    &target_key,
                    &req.mask_nonce,
                    &self.meta_storage_verifying_key,
                );
                target_key.fill(0);
                let chain_table = self.placement.fsm().snapshot_chain_table().0;
                let mut peer_verifying_keys = Vec::with_capacity(chain_table.targets.len());
                for (&tid, info) in &chain_table.targets {
                    if tid == TargetId(0)
                        || info.state == zulufs_common::TargetState::EvictedRebuilding
                    {
                        continue;
                    }
                    let mut tk = zulufs_common::derive_target_node_key(
                        &self.auth.node_secret,
                        info.target_id,
                        info.host_id,
                        info.rack_id,
                        &info.endpoint,
                    );
                    let vk = zulufs_common::derive_target_peer_verifying_key(&tk);
                    tk.fill(0);
                    peer_verifying_keys.push((tid, vk));
                }
                std::sync::atomic::compiler_fence(std::sync::atomic::Ordering::SeqCst);
                let shard_map = self.placement.get_shard_map().await?;
                let mut all_shards: std::collections::BTreeSet<HomeShardId> =
                    shard_map.shard_routes.keys().copied().collect();
                all_shards.extend(self.shards.keys().copied());
                let mut shard_cap_epochs = Vec::with_capacity(all_shards.len());
                let mut inode_min_cap_gens: Vec<(zulufs_common::InodeId, u64, u64)> = Vec::new();
                for shard_id in all_shards {
                    let (epoch, floors) = if let Some(ns) = self.shards.get(&shard_id)
                        && ns.is_leader()
                    {
                        ns.linearizable_write_cap_revocation_snapshot().await?
                    } else if shard_map
                        .shard_routes
                        .get(&shard_id)
                        .is_some_and(|eps| !eps.is_empty())
                    {
                        match NamespaceService::<K>::call_remote_shard_with::<
                            _,
                            zulufs_common::GetWriteCapEpochResp,
                        >(
                            &self.placement,
                            &self.transport,
                            &self.auth.node_secret,
                            shard_id,
                            RpcOpCode::NsGetWriteCapEpoch,
                            false,
                            &zulufs_common::GetWriteCapEpochReq { shard_id },
                        )
                        .await
                        {
                            Ok(resp) => (resp.shard_cap_epoch, resp.inode_min_cap_gens),
                            Err(ZulufsError::UnsupportedOperation(_)) => {
                                tracing::warn!(
                                    shard_id = shard_id.0,
                                    "Remote NamespaceGroup shard does not support NsGetWriteCapEpoch; assuming 0 for rolling upgrade"
                                );
                                (0, Vec::new())
                            }
                            Err(ZulufsError::InvalidArgument(ref msg))
                                if msg.contains("unknown op_code")
                                    || msg.contains("unsupported MetaServer RPC op_code") =>
                            {
                                tracing::warn!(
                                    shard_id = shard_id.0,
                                    "Remote NamespaceGroup shard does not support NsGetWriteCapEpoch; assuming 0 for rolling upgrade"
                                );
                                (0, Vec::new())
                            }
                            Err(e) => return Err(e),
                        }
                    } else if let Some(ns) = self.shards.get(&shard_id) {
                        if ns.has_raft_membership() {
                            return Err(ns.not_leader_err());
                        }
                        ns.current_write_cap_revocation_snapshot().await?
                    } else {
                        return Err(ZulufsError::TransportClosed(format!(
                            "shard {shard_id:?} has no registered endpoints for write-cap epoch query"
                        )));
                    };
                    if epoch > 0 {
                        shard_cap_epochs.push((shard_id, epoch));
                    }
                    inode_min_cap_gens.extend(floors);
                }
                encode_ok(&zulufs_common::GetPeerAuthKeyResp {
                    masked_storage_peer_key,
                    shard_cap_epochs,
                    peer_verifying_keys,
                    inode_min_cap_gens,
                })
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
            RpcOpCode::NsCloseFilePendingTrim => {
                let req: zulufs_common::CloseFileReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                self.ns_for_shard(sh)?.close_file_pending_trim(req).await?;
                Ok(Bytes::new())
            }
            RpcOpCode::NsDirRenameLock => {
                let req: zulufs_common::DirRenameLockReq = zulufs_common::decode_compact(&payload)?;
                let sh =
                    Self::verify_resource_home_shard(op, target_shard, req.dir_ino.home_shard())?;
                self.ns_for_shard(Some(sh))?.dir_rename_lock(req).await?;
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
            RpcOpCode::NsGetInodeQuotaUsage => {
                let req: zulufs_common::GetInodeQuotaUsageReq =
                    zulufs_common::decode_compact(&payload)?;
                let sh =
                    Self::verify_resource_home_shard(op, target_shard, req.inode_id.home_shard())?;
                encode_ok(
                    &self
                        .ns_for_shard(Some(sh))?
                        .get_inode_quota_usage(req)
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
            RpcOpCode::NsReserveChunksV2 => {
                let req: zulufs_common::ReserveChunksV2Req =
                    zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.inode_id.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.reserve_chunks_v2(req).await?)
            }
            RpcOpCode::NsGetWriteCapEpoch => {
                let req: zulufs_common::GetWriteCapEpochReq =
                    zulufs_common::decode_compact(&payload)?;
                let sh = Self::verify_resource_home_shard(op, target_shard, req.shard_id)?;
                let (epoch, inode_min_cap_gens) = self
                    .ns_for_shard(Some(sh))?
                    .linearizable_write_cap_revocation_snapshot()
                    .await?;
                encode_ok(&zulufs_common::GetWriteCapEpochResp {
                    shard_cap_epoch: epoch,
                    inode_min_cap_gens,
                })
            }
            RpcOpCode::NsAuthorizeChunkRedirect => {
                let req: zulufs_common::AuthorizeChunkRedirectReq =
                    zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.chunk_id.inode_id.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.authorize_chunk_redirect(req).await?)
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
            RpcOpCode::NsSessionHeartbeatV2 => {
                let req = zulufs_common::decode_compact(&payload)?;
                encode_ok(
                    &self
                        .ns_for_shard(target_shard)?
                        .session_heartbeat_v2(req)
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
                let resp = self.ns_for_shard(sh)?.get_dir_meta(req).await?;
                encode_ok(&zulufs_common::GetDirMetaV1Resp {
                    dir_meta: zulufs_common::DirMetaV1::from(&resp.dir_meta),
                })
            }
            RpcOpCode::NsGetDirMetaV2 => {
                let req: zulufs_common::GetDirMetaReq = zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.dir_ino.home_shard()));
                encode_ok(&self.ns_for_shard(sh)?.get_dir_meta(req).await?)
            }
            RpcOpCode::NsPreShardDir => {
                let req: zulufs_common::PreShardDirReq = zulufs_common::decode_compact(&payload)?;
                let sh =
                    Self::verify_resource_home_shard(op, target_shard, req.dir_ino.home_shard())?;
                let resp = self.ns_for_shard(Some(sh))?.pre_shard_dir(req).await?;
                encode_ok(&zulufs_common::GetDirMetaV1Resp {
                    dir_meta: zulufs_common::DirMetaV1::from(&resp.dir_meta),
                })
            }
            RpcOpCode::NsPreShardDirV2 => {
                let req: zulufs_common::PreShardDirReq = zulufs_common::decode_compact(&payload)?;
                let sh =
                    Self::verify_resource_home_shard(op, target_shard, req.dir_ino.home_shard())?;
                encode_ok(&self.ns_for_shard(Some(sh))?.pre_shard_dir(req).await?)
            }
            RpcOpCode::NsSplitDirSubrange => {
                let req: zulufs_common::SplitDirSubrangeReq =
                    zulufs_common::decode_compact(&payload)?;
                let sh = target_shard.or(Some(req.dir_ino.home_shard()));
                let resp = self.ns_for_shard(sh)?.split_dir_subrange(req).await?;
                encode_ok(&zulufs_common::SplitDirSubrangeV1Resp {
                    dir_meta: zulufs_common::DirMetaV1::from(&resp.dir_meta),
                    migrated_entries: resp.migrated_entries,
                })
            }
            RpcOpCode::NsSplitDirSubrangeV2 => {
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
                let req: zulufs_common::ApplyOutboxOpReq = zulufs_common::decode_compact(&payload)?;
                let sh = Self::verify_resource_home_shard(op, target_shard, req.item.target_shard)?;
                self.ns_for_shard(Some(sh))?.apply_outbox_op(req).await?;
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
                let sh =
                    Self::verify_resource_home_shard(op, target_shard, req.dir_ino.home_shard())?;
                encode_ok(&self.ns_for_shard(Some(sh))?.set_dir_quota(req).await?)
            }
            RpcOpCode::NsGetDirQuota => {
                const MAX_DIR_QUOTA_PER_IP_PER_SEC: u32 = 16;
                const DIR_QUOTA_RATE_WINDOW: std::time::Duration =
                    std::time::Duration::from_secs(1);
                let client_ip = peer_addr
                    .map(|p| canonical_ip(p.ip()))
                    .unwrap_or(IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED));
                {
                    let now = std::time::Instant::now();
                    let mut rate = self.dir_quota_rate.lock();
                    if rate.len() > 4096 {
                        rate.retain(|_, (win_start, _)| {
                            now.saturating_duration_since(*win_start) < DIR_QUOTA_RATE_WINDOW
                        });
                    }
                    let entry = rate.entry(client_ip).or_insert((now, 0));
                    if now.saturating_duration_since(entry.0) >= DIR_QUOTA_RATE_WINDOW {
                        *entry = (now, 1);
                    } else if entry.1 >= MAX_DIR_QUOTA_PER_IP_PER_SEC {
                        return Err(ZulufsError::Busy(
                            "NsGetDirQuota per-client rate limit exceeded; retry".into(),
                        ));
                    } else {
                        entry.1 = entry.1.saturating_add(1);
                    }
                }
                let req: zulufs_common::GetDirQuotaReq = zulufs_common::decode_compact(&payload)?;
                let sh =
                    Self::verify_resource_home_shard(op, target_shard, req.dir_ino.home_shard())?;
                encode_ok(&self.ns_for_shard(Some(sh))?.get_dir_quota(req).await?)
            }
            RpcOpCode::NsListTrash => {
                let resp = self.ns_for_shard(target_shard)?.list_trash().await?;
                encode_ok(&zulufs_common::ListTrashV1Resp::from(resp))
            }
            RpcOpCode::NsListTrashV2 => {
                encode_ok(&self.ns_for_shard(target_shard)?.list_trash().await?)
            }
            RpcOpCode::NsRestoreTrash => {
                let req = zulufs_common::decode_compact(&payload)?;
                let resp = self.ns_for_shard(target_shard)?.restore_trash(req).await?;
                encode_ok(&zulufs_common::TrashRecordV1::from(resp))
            }
            RpcOpCode::NsRestoreTrashV2 => {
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
                let sh =
                    Self::verify_resource_home_shard(op, target_shard, req.inode_id.home_shard())?;
                encode_ok(
                    &self
                        .ns_for_shard(Some(sh))?
                        .verify_writer_handle(req)
                        .await?,
                )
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
                let sh =
                    Self::verify_resource_home_shard(op, target_shard, req.dir_ino.home_shard())?;
                let resp = self.ns_for_shard(Some(sh))?.get_dir_owner_mode(req).await?;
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
                let sh = Self::verify_resource_home_shard(
                    op,
                    target_shard,
                    req.quota_root_ino.home_shard(),
                )?;
                encode_ok(
                    &self
                        .ns_for_shard(Some(sh))?
                        .acquire_quota_grant(req)
                        .await?,
                )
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
                    ctx.peer_addr,
                )
                .await?;
            if let Some(g) = guard {
                g.finish_ok(bytes.clone());
            }
            let hdr_ctx = ctx.header.auth_context();
            if let Some((key, tid, req_nonce)) = verified.target_resp_seal {
                Ok(Bytes::from(zulufs_common::seal_authenticated_response(
                    &key,
                    ctx.header.op_code,
                    hdr_ctx,
                    &req_nonce,
                    tid,
                    &bytes,
                )))
            } else if let Some((key, peer_id, req_nonce)) = verified.peer_resp_seal {
                Ok(Bytes::from(
                    zulufs_common::seal_authenticated_peer_response(
                        &key,
                        ctx.header.op_code,
                        hdr_ctx,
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
                    hdr_ctx,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ns_cluster_nonce_cache_bounds_memory_evicts_expired_and_handles_clock_rollback() {
        let t0 = std::time::Instant::now();
        let now_wall = 1_000_000u64;
        let exp_wall = now_wall
            + DEFAULT_AUTH_MAX_SKEW_MS
            + crate::placement::autonomy::AUTH_NONCE_CLOCK_MARGIN_MS;
        let mut cache = NsClusterNonceCache::new(4);

        // 1. Zero nonce rejected.
        let err_zero =
            cache.check_and_insert(RpcOpCode::NsGetShardLoad, [0u8; 16], exp_wall, now_wall, t0);
        assert!(matches!(err_zero, Err(ZulufsError::PermissionDenied(_))));

        // 2. Duplicate nonce rejected.
        let n1 = [1u8; 16];
        cache
            .check_and_insert(RpcOpCode::NsGetShardLoad, n1, exp_wall, now_wall, t0)
            .unwrap();
        let err_dup = cache.check_and_insert(RpcOpCode::NsGetShardLoad, n1, exp_wall, now_wall, t0);
        assert!(matches!(err_dup, Err(ZulufsError::PermissionDenied(_))));

        // 3. Fill cache to cap=4; 5th distinct nonce returns Busy while replays remain denied.
        let n2 = [2u8; 16];
        let n3 = [3u8; 16];
        let n4 = [4u8; 16];
        let n5 = [5u8; 16];
        cache
            .check_and_insert(RpcOpCode::NsGetShardLoad, n2, exp_wall, now_wall, t0)
            .unwrap();
        cache
            .check_and_insert(RpcOpCode::NsGetShardLoad, n3, exp_wall, now_wall, t0)
            .unwrap();
        cache
            .check_and_insert(RpcOpCode::NsGetShardLoad, n4, exp_wall, now_wall, t0)
            .unwrap();
        assert_eq!(cache.nonces.len(), 4);
        let err_full =
            cache.check_and_insert(RpcOpCode::NsGetShardLoad, n5, exp_wall, now_wall, t0);
        assert!(matches!(err_full, Err(ZulufsError::Busy(_))));
        let err_replay_full =
            cache.check_and_insert(RpcOpCode::NsGetShardLoad, n2, exp_wall, now_wall, t0);
        assert!(matches!(
            err_replay_full,
            Err(ZulufsError::PermissionDenied(_))
        ));

        // 4. Backward wall-clock jump defers entries without dropping them or looping infinitely.
        let t_mono_past_exp = t0 + std::time::Duration::from_secs(360);
        let wall_before_exp = exp_wall - 1;
        let err_rollback = cache.check_and_insert(
            RpcOpCode::NsGetShardLoad,
            n5,
            exp_wall + 60_000,
            wall_before_exp,
            t_mono_past_exp,
        );
        assert!(matches!(err_rollback, Err(ZulufsError::Busy(_))));
        assert_eq!(cache.nonces.len(), 4);
        assert_eq!(cache.by_mono_expiry.len(), 4);
        let err_replay_deferred = cache.check_and_insert(
            RpcOpCode::NsGetShardLoad,
            n1,
            exp_wall + 60_000,
            wall_before_exp,
            t_mono_past_exp,
        );
        assert!(matches!(
            err_replay_deferred,
            Err(ZulufsError::PermissionDenied(_))
        ));

        // 5. True wall + monotonic expiry reclaims expired entries and admits a fresh nonce.
        let t_mono_expired = t0 + std::time::Duration::from_secs(370);
        let wall_expired = exp_wall + 1;
        cache
            .check_and_insert(
                RpcOpCode::NsGetShardLoad,
                n5,
                wall_expired + DEFAULT_AUTH_MAX_SKEW_MS,
                wall_expired,
                t_mono_expired,
            )
            .unwrap();
        assert_eq!(cache.nonces.len(), 1);
        assert!(cache.nonces.len() <= cache.cap);
        assert_eq!(cache.by_mono_expiry.len(), 1);
    }
}
