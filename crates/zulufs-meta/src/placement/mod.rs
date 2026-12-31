//! `PlacementGroup` (`gid = 0`) Raft service with Leader-local monotonic lease tracking
//! (`2.5 s` coordinator grace > `1.5 s` target local read lease), Leader-election grace seeding,
//! and quorum-verified linearizable heartbeats & topology reads (`P0-4`, `P1-2`).

pub mod autonomy;
pub mod fault_state;
pub mod fsm;
pub mod types;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use openraft::{BasicNode, Raft};
use parking_lot::{Mutex, RwLock};
use zulufs_common::{
    BeginTailLearnerSyncReq, CancelTargetDrainReq, ChainEpoch, ChainId, ChunkVersion,
    CompleteProbationReq, CompleteProbationResp, ControlAuthRole, DecommissionTargetReq,
    DetachTailLearnerReq, DetachTailLearnerResp, EnrollTargetReq, EnrollTargetResp,
    GetAllocViewReq, GetAllocViewResp, GetChainTableResp, GetClusterStatusResp, GetDrainStatusReq,
    HomeShardId, PlacementGetShardMapResp, PlacementRegisterShardReq, PollHealingTasksReq,
    PollHealingTasksResp, PromoteTailLearnerReq, RegisterTargetReq, RegisterTargetResp,
    ReportFatalIoReq, ReportFatalIoResp, ReportHealthAndWitnessReq, ReportHealthAndWitnessResp,
    Result, RpcOpCode, StartTargetDrainReq, StorageFenceChainReadReq, StorageFenceChainReadResp,
    TargetDrainStatusResp, TargetHeartbeatReq, TargetHeartbeatResp, TargetId, TargetInfo,
    TargetState, TryPivotRebuildReq, TryPivotRebuildResp, VerifyRetirementFenceReq,
    VerifyRetirementFenceResp, WIRE_FLAG_HAS_AUTH_ENVELOPE, WIRE_FLAG_MUTATING, WireFrameHeader,
    ZulufsError, current_wall_ms, default_node_auth_secret, derive_target_fence_key,
    derive_target_node_key, open_authenticated_admin_response, random_auth_nonce,
    seal_authenticated_payload_with_nonce,
};
use zulufs_transport::{DualModeConfig, DualModeTransport, EndpointAddr, TcpTransport};

pub use autonomy::{
    ChainHealingPlan, ChainRetirementFence, EnrolledTargetIdentity, KEY_PLACEMENT_EXT_STATE,
    PlacementExtState, TargetDrainRecord,
};
pub use fault_state::{
    ChainMemberStage, FaultConfig, FaultTrackerState, decay_penalty, deterministic_stagger_ms,
    is_active_serving_state, is_fatal_media_errno, ms_until_reuse,
};
pub use fsm::PlacementFsm;
pub use types::{AuthNonceScope, PlacementCmd, PlacementConfig, PlacementState};

use crate::raft_adaptor::{MetaRaftRequest, MetaRaftResponse, MetaTypeConfig, PLACEMENT_GROUP_ID};

/// Maximum number of `NotLeader` redirect hops chased per `PlacementGroup` RPC round.
pub(crate) const MAX_PLACEMENT_REDIRECT_HOPS: usize = 4;

fn now_wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

struct LeaderTargetLeases {
    epoch_origin: Instant,
    seeded_term: u64,
    expiries_ms: HashMap<TargetId, u64>,
    /// Tracks `(boot_instance_id, last_tickets, per_worker_stall_counts)` for pinned-worker stall
    /// detection (`audit.md` Defect 6, `A-P1-2`, `A-P1-4`). Per-worker stall tracking ensures a
    /// single deadlocked worker thread is never masked by healthy sibling workers!
    worker_tickets: HashMap<TargetId, (u64, Vec<u64>, Vec<u32>)>,
    /// Tracks `(boot_instance_id, max_heartbeat_seq)` for authenticated replay rejection across
    /// leader-local fast-path heartbeats.
    last_heartbeat_seq: HashMap<TargetId, (u64, u64)>,
}

impl LeaderTargetLeases {
    fn new() -> Self {
        Self {
            epoch_origin: Instant::now(),
            seeded_term: 0,
            expiries_ms: HashMap::new(),
            worker_tickets: HashMap::new(),
            last_heartbeat_seq: HashMap::new(),
        }
    }

    fn now_mono_ms(&self) -> u64 {
        self.epoch_origin.elapsed().as_millis() as u64
    }

    /// Read-only check verifying `seq` is strictly monotonic within `boot_instance_id`
    /// (`seq == 0` is ignored for unsequenced synthetic callers).
    fn is_heartbeat_seq_fresh(&self, target_id: TargetId, boot_instance_id: u64, seq: u64) -> bool {
        if seq == 0 {
            return true;
        }
        !self
            .last_heartbeat_seq
            .get(&target_id)
            .is_some_and(|&(prev_boot, prev_seq)| {
                boot_instance_id < prev_boot || (boot_instance_id == prev_boot && seq <= prev_seq)
            })
    }

    fn record_heartbeat_seq(&mut self, target_id: TargetId, boot_instance_id: u64, seq: u64) {
        if seq == 0 {
            return;
        }
        if self.is_heartbeat_seq_fresh(target_id, boot_instance_id, seq) {
            self.last_heartbeat_seq
                .insert(target_id, (boot_instance_id, seq));
        }
    }

    /// Returns `true` if ANY pinned worker thread stalled across `>= max_stalls` heartbeats.
    fn record_worker_tickets(
        &mut self,
        target_id: TargetId,
        boot_instance_id: u64,
        tickets: &[u64],
        max_stalls: u32,
    ) -> bool {
        if tickets.is_empty() {
            return false;
        }
        let entry = self
            .worker_tickets
            .entry(target_id)
            .or_insert_with(|| (boot_instance_id, Vec::new(), Vec::new()));
        if entry.0 != boot_instance_id || entry.1.len() != tickets.len() {
            entry.0 = boot_instance_id;
            entry.1.clear();
            entry.1.extend_from_slice(tickets);
            entry.2.clear();
            entry.2.resize(tickets.len(), 0);
            return false;
        }
        let mut any_stalled = false;
        for (i, &cur) in tickets.iter().enumerate() {
            if cur <= entry.1[i] {
                entry.2[i] = entry.2[i].saturating_add(1);
                if entry.2[i] >= max_stalls {
                    any_stalled = true;
                }
            } else {
                entry.1[i] = cur;
                entry.2[i] = 0;
            }
        }
        any_stalled
    }
}

type CachedShardRoutes = (Option<Instant>, BTreeMap<HomeShardId, Vec<String>>);

/// Consumed authentication nonce metadata `(scope, nonce, expires_at_wall_ms)`.
pub(crate) type AuthNonce = (AuthNonceScope, [u8; 16], u64);

#[inline]
fn cap_for_local_scope(scope: AuthNonceScope) -> usize {
    match scope {
        AuthNonceScope::Admin | AuthNonceScope::ClusterNode => {
            autonomy::MAX_ADMIN_CONSUMED_AUTH_NONCES
        }
        AuthNonceScope::Target(_) => autonomy::MAX_LOCAL_NONCES_PER_TARGET,
    }
}

#[derive(Default)]
struct LocalScopeNonceBucket {
    nonces: HashMap<[u8; 16], (u64, Instant)>,
    by_mono_expiry: BTreeSet<(Instant, [u8; 16])>,
}

#[derive(Default)]
struct LocalNonceCache {
    scopes: HashMap<AuthNonceScope, LocalScopeNonceBucket>,
}

/// High-level `PlacementGroup` (`gid = 0`) Raft service.
pub struct PlacementService {
    raft: Raft<MetaTypeConfig>,
    fsm: Arc<PlacementFsm>,
    transport: Arc<DualModeTransport>,
    has_cluster_transport: bool,
    node_secret: [u8; 32],
    /// Precomputed `TargetId -> [u8; 32]` `TargetNode` auth keys synced monotonically with
    /// `PlacementFsm::state_generation()` so pre-MAC verification is `O(1)` with zero state cloning.
    target_auth_keys: RwLock<(u64, HashMap<TargetId, [u8; 32]>)>,
    leases: Mutex<LeaderTargetLeases>,
    /// Leader-local per-scope replay cache for read-only / non-mutating authenticated control RPCs.
    seen_nonces: Mutex<LocalNonceCache>,
    /// Serializes `target_heartbeat` lease renewals against `sweep_expired_targets_once` fencing
    /// so an ACK can never race an in-flight `FenceExpiredTargets` Raft entry (`ADR-0012`).
    lease_op_lock: tokio::sync::Mutex<()>,
    host_placement: bool,
    remote_seeds: RwLock<Vec<EndpointAddr>>,
    remote_seed_cursor: AtomicUsize,
    remote_leader_hint: RwLock<Option<EndpointAddr>>,
    cached_remote_shard_routes: RwLock<CachedShardRoutes>,
}

impl PlacementService {
    pub fn new(raft: Raft<MetaTypeConfig>, fsm: Arc<PlacementFsm>) -> Arc<Self> {
        let tcp = TcpTransport::new();
        let transport = DualModeTransport::tcp_only(tcp, DualModeConfig::default());
        Self::with_cluster_routing_inner(
            raft,
            fsm,
            transport,
            false,
            default_node_auth_secret(),
            true,
            Vec::new(),
        )
    }

    pub fn new_with_transport(
        raft: Raft<MetaTypeConfig>,
        fsm: Arc<PlacementFsm>,
        transport: Arc<DualModeTransport>,
        node_secret: [u8; 32],
    ) -> Arc<Self> {
        Self::with_cluster_routing(raft, fsm, transport, node_secret, true, Vec::new())
    }

    pub fn with_cluster_routing(
        raft: Raft<MetaTypeConfig>,
        fsm: Arc<PlacementFsm>,
        transport: Arc<DualModeTransport>,
        node_secret: [u8; 32],
        host_placement: bool,
        remote_seeds: Vec<EndpointAddr>,
    ) -> Arc<Self> {
        Self::with_cluster_routing_inner(
            raft,
            fsm,
            transport,
            true,
            node_secret,
            host_placement,
            remote_seeds,
        )
    }

    fn with_cluster_routing_inner(
        raft: Raft<MetaTypeConfig>,
        fsm: Arc<PlacementFsm>,
        transport: Arc<DualModeTransport>,
        has_cluster_transport: bool,
        node_secret: [u8; 32],
        host_placement: bool,
        remote_seeds: Vec<EndpointAddr>,
    ) -> Arc<Self> {
        Arc::new(Self {
            raft,
            fsm,
            transport,
            has_cluster_transport,
            node_secret,
            target_auth_keys: RwLock::new((0, HashMap::new())),
            leases: Mutex::new(LeaderTargetLeases::new()),
            seen_nonces: Mutex::new(LocalNonceCache::default()),
            lease_op_lock: tokio::sync::Mutex::new(()),
            host_placement,
            remote_seeds: RwLock::new(remote_seeds),
            remote_seed_cursor: AtomicUsize::new(0),
            remote_leader_hint: RwLock::new(None),
            cached_remote_shard_routes: RwLock::new((None, BTreeMap::new())),
        })
    }

    pub fn hosts_placement(&self) -> bool {
        self.host_placement
    }

    pub fn observe_remote_leader(&self, addr: &str) {
        *self.remote_leader_hint.write() = Some(EndpointAddr::from(addr));
    }

    pub fn invalidate_remote_leader(&self, failed_ep: &EndpointAddr) {
        let mut hint = self.remote_leader_hint.write();
        if hint.as_ref() == Some(failed_ep) {
            *hint = None;
        }
    }

    pub fn placement_rpc_candidates(&self) -> Vec<EndpointAddr> {
        let mut out = Vec::new();
        if let Some(ep) = self.leader_endpoint() {
            out.push(ep);
        }
        if let Some(ep) = self.remote_leader_hint.read().clone()
            && !out.contains(&ep)
        {
            out.push(ep);
        }
        {
            let seeds = self.remote_seeds.read();
            if !seeds.is_empty() {
                let start = self.remote_seed_cursor.fetch_add(1, Ordering::Relaxed) % seeds.len();
                for offset in 0..seeds.len() {
                    let ep = &seeds[(start + offset) % seeds.len()];
                    if !out.contains(ep) {
                        out.push(ep.clone());
                    }
                }
            }
        }
        if self.host_placement {
            let m = self.raft.metrics().borrow().clone();
            for (_nid, node) in m.membership_config.membership().nodes() {
                let ep = EndpointAddr::from(node.addr.as_str());
                if !out.contains(&ep) {
                    out.push(ep);
                }
            }
        }
        out
    }

    pub fn raft(&self) -> &Raft<MetaTypeConfig> {
        &self.raft
    }

    pub fn fsm(&self) -> &Arc<PlacementFsm> {
        &self.fsm
    }

    pub(crate) const fn node_secret(&self) -> &[u8; 32] {
        &self.node_secret
    }

    /// Resolves a registered target's precomputed `TargetNode` `HMAC-SHA256` key in `O(1)` from a
    /// generation-synced auth-key map without cloning `PlacementState`.
    pub fn lookup_registered_target_key(&self, target_id: TargetId) -> Option<[u8; 32]> {
        let cur_gen = self.fsm.state_generation();
        {
            let r = self.target_auth_keys.read();
            if r.0 == cur_gen {
                return r.1.get(&target_id).copied();
            }
        }
        let mut w = self.target_auth_keys.write();
        let cur_gen = self.fsm.state_generation();
        if w.0 != cur_gen {
            let (exact_gen, next_map) = self.fsm.with_state(|st| {
                let exact = self.fsm.state_generation();
                let mut map = HashMap::with_capacity(st.chain_table.targets.len());
                for (&tid, info) in &st.chain_table.targets {
                    map.insert(
                        tid,
                        derive_target_node_key(
                            &self.node_secret,
                            info.target_id,
                            info.host_id,
                            info.rack_id,
                            &info.endpoint,
                        ),
                    );
                }
                (exact, map)
            });
            if exact_gen >= w.0 {
                *w = (exact_gen, next_map);
            }
        }
        w.1.get(&target_id).copied()
    }

    /// Returns the currently known PlacementGroup Leader network endpoint, if elected.
    pub fn is_leader(&self) -> bool {
        if !self.host_placement {
            return false;
        }
        let metrics = self.raft.metrics();
        let m = metrics.borrow();
        m.running_state.is_ok() && m.current_leader == Some(m.id)
    }

    pub fn leader_endpoint_with_id(&self) -> Option<(u64, zulufs_transport::EndpointAddr)> {
        if !self.host_placement {
            return None;
        }
        let m = self.raft.metrics().borrow().clone();
        if m.running_state.is_err() {
            return None;
        }
        let lid = m.current_leader?;
        m.membership_config
            .membership()
            .get_node(&lid)
            .map(|n: &BasicNode| (lid, zulufs_transport::EndpointAddr::from(n.addr.as_str())))
    }

    pub fn leader_endpoint(&self) -> Option<zulufs_transport::EndpointAddr> {
        self.leader_endpoint_with_id().map(|(_, ep)| ep)
    }

    fn next_rotated_remote_seed(&self) -> Option<EndpointAddr> {
        let seeds = self.remote_seeds.read();
        if seeds.is_empty() {
            None
        } else {
            let idx = self.remote_seed_cursor.fetch_add(1, Ordering::Relaxed) % seeds.len();
            Some(seeds[idx].clone())
        }
    }

    pub(crate) fn not_leader_err(&self) -> ZulufsError {
        let m = self.raft.metrics().borrow().clone();
        let leader_id = if self.host_placement && m.running_state.is_ok() {
            m.current_leader.filter(|&lid| lid != m.id)
        } else {
            None
        };
        let leader_addr = leader_id
            .and_then(|lid| {
                m.membership_config
                    .membership()
                    .get_node(&lid)
                    .map(|n: &BasicNode| n.addr.clone())
            })
            .or_else(|| {
                if !self.host_placement {
                    self.remote_leader_hint
                        .read()
                        .clone()
                        .or_else(|| self.next_rotated_remote_seed())
                        .map(|ep| ep.as_str().to_owned())
                } else {
                    None
                }
            });
        ZulufsError::NotLeader {
            group_id: PLACEMENT_GROUP_ID,
            leader_id,
            leader_addr,
        }
    }

    /// Probes `placement_rpc_candidates()` on dedicated shard-only nodes (`host_placement == false`)
    /// so BOTH follower and leader shard nodes immediately evict dead `remote_leader_hint`s and
    /// redirect callers to a verified live `PlacementGroup` leader without getting stuck on `remote_seeds[0]`.
    async fn discover_remote_placement_leader_err(&self) -> ZulufsError {
        if self.has_cluster_transport {
            let mut queue = self.placement_rpc_candidates();
            let mut tried: Vec<EndpointAddr> = Vec::with_capacity(queue.len() + 2);
            let mut redirect_hops = 0usize;
            let mut idx = 0usize;
            while idx < queue.len() {
                let ep = queue[idx].clone();
                idx += 1;
                if tried.contains(&ep) {
                    continue;
                }
                tried.push(ep.clone());
                let req_nonce = random_auth_nonce();
                let mut hdr = WireFrameHeader::new(
                    RpcOpCode::PlacementGetShardMap as u16,
                    WIRE_FLAG_HAS_AUTH_ENVELOPE,
                    self.transport.tcp().next_request_id(),
                    ChainEpoch(0),
                    ChunkVersion::ZERO,
                    0,
                    0,
                );
                let hdr_ctx = hdr.auth_context();
                let sealed = seal_authenticated_payload_with_nonce(
                    ControlAuthRole::ClusterNode,
                    &self.node_secret,
                    RpcOpCode::PlacementGetShardMap as u16,
                    hdr_ctx,
                    current_wall_ms(),
                    req_nonce,
                    &[],
                );
                hdr.payload_len = sealed.len() as u32;
                match self.transport.call_rpc(&ep, hdr, Bytes::from(sealed)).await {
                    Ok(bytes) => {
                        if let Ok((_responder_id, verified)) = open_authenticated_admin_response(
                            &bytes,
                            &self.node_secret,
                            ControlAuthRole::ClusterNode,
                            RpcOpCode::PlacementGetShardMap as u16,
                            hdr_ctx,
                            &req_nonce,
                        ) && let Ok(resp) =
                            zulufs_common::decode_compact::<PlacementGetShardMapResp>(verified)
                        {
                            self.observe_remote_leader(ep.as_str());
                            *self.cached_remote_shard_routes.write() =
                                (Some(Instant::now()), resp.shard_routes);
                            return ZulufsError::NotLeader {
                                group_id: PLACEMENT_GROUP_ID,
                                leader_id: None,
                                leader_addr: Some(ep.as_str().to_owned()),
                            };
                        }
                        self.invalidate_remote_leader(&ep);
                    }
                    Err(ZulufsError::NotLeader {
                        leader_addr: Some(addr),
                        ..
                    }) => {
                        self.invalidate_remote_leader(&ep);
                        let hinted = EndpointAddr::from(addr.as_str());
                        if hinted != ep
                            && !tried.contains(&hinted)
                            && !queue[idx..].contains(&hinted)
                            && redirect_hops < MAX_PLACEMENT_REDIRECT_HOPS
                        {
                            redirect_hops += 1;
                            // Probe the hinted leader directly before returning it so a follower's
                            // stale pre-heartbeat guess of a crashed leader never poisons callers!
                            queue.insert(idx, hinted);
                        } else if hinted == ep {
                            self.invalidate_remote_leader(&hinted);
                        }
                    }
                    Err(ZulufsError::TransportClosed(_))
                    | Err(ZulufsError::NotLeader {
                        leader_addr: None, ..
                    }) => {
                        self.invalidate_remote_leader(&ep);
                    }
                    Err(_) => {}
                }
            }
        }
        self.not_leader_err()
    }

    /// Verifies quorum linearizability (`openraft 0.9.26` `ensure_linearizable()`) and seeds
    /// a full `target_grace_ms` (`2.5 s`) window for all persisted active targets upon Leader term change,
    /// withholding leases for any target undergoing a lease-withholding retirement barrier.
    async fn ensure_linearizable_leader(&self) -> Result<u64> {
        if !self.host_placement {
            return Err(self.discover_remote_placement_leader_err().await);
        }
        self.raft
            .ensure_linearizable()
            .await
            .map_err(|_| self.not_leader_err())?;
        let term = self.raft.metrics().borrow().current_term;
        let grace = self.fsm.config().target_grace_ms;
        {
            let leases = self.leases.lock();
            if leases.seeded_term == term {
                return Ok(leases.now_mono_ms());
            }
        }
        self.fsm.with_state(|st| {
            let mut leases = self.leases.lock();
            let now_ms = leases.now_mono_ms();
            if leases.seeded_term != term {
                leases.seeded_term = term;
                leases.expiries_ms.clear();
                for (&tid, info) in &st.chain_table.targets {
                    if !matches!(
                        info.state,
                        TargetState::TransientSuspect | TargetState::EvictedRebuilding
                    ) && !st.ext.has_lease_withholding_retirement(tid)
                    {
                        leases.expiries_ms.insert(tid, now_ms.saturating_add(grace));
                    }
                }
            }
            Ok(now_ms)
        })
    }

    async fn propose(&self, cmd: PlacementCmd) -> Result<Vec<u8>> {
        self.propose_with_nonce(cmd, None).await
    }

    async fn propose_with_nonce(
        &self,
        cmd: PlacementCmd,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<Vec<u8>> {
        if let Some((scope, ref nonce, _)) = auth_nonce {
            let seen_locally = self
                .seen_nonces
                .lock()
                .scopes
                .get(&scope)
                .is_some_and(|b| b.nonces.contains_key(nonce));
            if seen_locally {
                return Err(ZulufsError::PermissionDenied(
                    "replayed control-plane auth nonce rejected".into(),
                ));
            }
        }
        let wrapped = match auth_nonce {
            Some((scope, nonce, expires_at_wall_ms)) => PlacementCmd::WithAuthNonce {
                scope,
                nonce,
                expires_at_wall_ms,
                inner: Box::new(cmd),
            },
            None => cmd,
        };
        let payload = zulufs_common::encode_compact(&wrapped)?;
        let req = MetaRaftRequest {
            proposed_ts_ms: now_wall_ms(),
            payload,
        };
        let write_resp = self
            .raft
            .client_write(req)
            .await
            .map_err(|_| self.not_leader_err())?;
        match write_resp.data {
            MetaRaftResponse::Ok(bytes) => Ok(bytes),
            MetaRaftResponse::Err(werr) => Err(ZulufsError::from(werr)),
        }
    }

    async fn consume_auth_nonce_cluster_wide(&self, auth_nonce: Option<AuthNonce>) -> Result<()> {
        if let Some((scope, nonce, expires_at_wall_ms)) = auth_nonce {
            let _ = self
                .propose(PlacementCmd::ConsumeAuthNonce {
                    scope,
                    nonce,
                    expires_at_wall_ms,
                })
                .await?;
        }
        Ok(())
    }

    fn consume_local_auth_nonce(&self, auth_nonce: Option<AuthNonce>) -> Result<()> {
        let Some((scope, nonce, expires_at_wall_ms)) = auth_nonce else {
            return Ok(());
        };
        if nonce == [0u8; 16] {
            return Err(ZulufsError::PermissionDenied(
                "control-plane auth nonce must be non-zero".into(),
            ));
        }
        if self.fsm.has_consumed_auth_nonce(scope, &nonce) {
            return Err(ZulufsError::PermissionDenied(
                "replayed control-plane auth nonce rejected".into(),
            ));
        }
        let now_wall = now_wall_ms();
        let now_mono = Instant::now();
        let mut cache = self.seen_nonces.lock();
        let remove_bucket = if let Some(bucket) = cache.scopes.get_mut(&scope) {
            if bucket.nonces.contains_key(&nonce) {
                return Err(ZulufsError::PermissionDenied(
                    "replayed control-plane auth nonce rejected".into(),
                ));
            }
            let mut due = Vec::new();
            for &(exp_mono, old_nonce) in &bucket.by_mono_expiry {
                if exp_mono <= now_mono {
                    due.push((exp_mono, old_nonce));
                } else {
                    break;
                }
            }
            for (exp_mono, old_nonce) in due {
                bucket.by_mono_expiry.remove(&(exp_mono, old_nonce));
                if let Some(&(exp_wall, cur_mono)) = bucket.nonces.get(&old_nonce)
                    && cur_mono == exp_mono
                {
                    if now_wall > exp_wall {
                        bucket.nonces.remove(&old_nonce);
                    } else {
                        // Wall clock moved backward relative to monotonic timer: defer re-check by 5 s.
                        let deferred = now_mono + Duration::from_secs(5);
                        bucket.nonces.insert(old_nonce, (exp_wall, deferred));
                        bucket.by_mono_expiry.insert((deferred, old_nonce));
                    }
                }
            }
            bucket.nonces.is_empty()
        } else {
            false
        };
        if remove_bucket {
            cache.scopes.remove(&scope);
        }
        let bucket = cache.scopes.entry(scope).or_default();
        if bucket.nonces.len() >= cap_for_local_scope(scope) {
            return Err(ZulufsError::Busy(format!(
                "leader control-plane auth nonce cache full for scope {scope:?}"
            )));
        }
        let rem_ms = expires_at_wall_ms.saturating_sub(now_wall).clamp(
            autonomy::AUTH_NONCE_CLOCK_MARGIN_MS,
            zulufs_common::DEFAULT_AUTH_MAX_SKEW_MS
                .saturating_mul(2)
                .saturating_add(autonomy::AUTH_NONCE_CLOCK_MARGIN_MS),
        );
        let exp_mono = now_mono + Duration::from_millis(rem_ms);
        bucket.nonces.insert(nonce, (expires_at_wall_ms, exp_mono));
        bucket.by_mono_expiry.insert((exp_mono, nonce));
        Ok(())
    }

    pub async fn enroll_target(&self, req: EnrollTargetReq) -> Result<EnrollTargetResp> {
        self.enroll_target_with_nonce(req, None).await
    }

    pub(crate) async fn enroll_target_with_nonce(
        &self,
        req: EnrollTargetReq,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<EnrollTargetResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let _ = self.ensure_linearizable_leader().await?;
        let raw = self
            .propose_with_nonce(PlacementCmd::EnrollTarget(req), auth_nonce)
            .await?;
        zulufs_common::decode_compact(&raw)
    }

    async fn send_storage_fence_chain_read(
        &self,
        info: &TargetInfo,
        chain_id: ChainId,
        fence_up_to_epoch: ChainEpoch,
        revoke_target_lease: bool,
    ) -> Result<StorageFenceChainReadResp> {
        let req = StorageFenceChainReadReq {
            chain_id,
            target_id: info.target_id,
            expected_boot_instance_id: info.boot_instance_id,
            fence_up_to_epoch,
            revoke_target_lease,
        };
        let inner = zulufs_common::encode_compact(&req)?;
        let fence_key = derive_target_fence_key(
            &self.node_secret,
            info.target_id,
            info.host_id,
            info.rack_id,
            &info.endpoint,
        );
        let req_nonce = zulufs_common::random_auth_nonce();
        let mut hdr = WireFrameHeader::new(
            RpcOpCode::StorageFenceChainRead as u16,
            WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
            self.transport.tcp().next_request_id(),
            fence_up_to_epoch,
            ChunkVersion::ZERO,
            0,
            0,
        );
        let hdr_ctx = hdr.auth_context();
        let sealed = zulufs_common::seal_authenticated_payload_with_nonce(
            ControlAuthRole::CoordinatorFence,
            &fence_key,
            RpcOpCode::StorageFenceChainRead as u16,
            hdr_ctx,
            current_wall_ms(),
            req_nonce,
            &inner,
        );
        hdr.payload_len = sealed.len() as u32;
        let ep = EndpointAddr::from(info.endpoint.as_str());
        let resp_bytes = tokio::time::timeout(
            Duration::from_millis(400),
            self.transport.call_rpc(&ep, hdr, Bytes::from(sealed)),
        )
        .await
        .map_err(|_| {
            ZulufsError::TransportClosed(format!(
                "StorageFenceChainRead timed out against {:?} at {}",
                info.target_id, info.endpoint
            ))
        })??;
        let verified = zulufs_common::open_authenticated_response(
            &resp_bytes,
            &fence_key,
            RpcOpCode::StorageFenceChainRead as u16,
            hdr_ctx,
            &req_nonce,
            info.target_id,
        )?;
        let ack: StorageFenceChainReadResp = zulufs_common::decode_compact(verified)?;
        if ack.target_id != info.target_id {
            return Err(ZulufsError::PermissionDenied(format!(
                "StorageFenceChainRead ACK target_id {:?} != expected {:?}",
                ack.target_id, info.target_id
            )));
        }
        Ok(ack)
    }

    /// Verifies linearizably on `PlacementGroup` Leader whether `(chain_id, target_id, boot_instance_id)`
    /// has a quorum-committed pending retirement fence at the chain's current `chain_epoch`.
    pub async fn verify_retirement_fence(
        &self,
        req: VerifyRetirementFenceReq,
    ) -> Result<VerifyRetirementFenceResp> {
        self.verify_retirement_fence_with_nonce(req, None).await
    }

    pub(crate) async fn verify_retirement_fence_with_nonce(
        &self,
        req: VerifyRetirementFenceReq,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<VerifyRetirementFenceResp> {
        let _ = self.ensure_linearizable_leader().await?;
        self.consume_local_auth_nonce(auth_nonce)?;
        let st = self.fsm.snapshot_state();
        let auth_info = st.chain_table.chains.get(&req.chain_id).and_then(|chain| {
            if !chain.members.contains(&req.target_id) {
                return None;
            }
            st.ext.verify_pending_retirement_fence(
                req.chain_id,
                req.target_id,
                req.boot_instance_id,
                chain.chain_epoch,
            )
        });
        match auth_info {
            Some((fenced_up_to_epoch, revoke_target_lease)) => Ok(VerifyRetirementFenceResp {
                authorized: true,
                fenced_up_to_epoch,
                revoke_target_lease,
            }),
            None => Ok(VerifyRetirementFenceResp {
                authorized: false,
                fenced_up_to_epoch: ChainEpoch(0),
                revoke_target_lease: false,
            }),
        }
    }

    pub async fn register_target(&self, req: RegisterTargetReq) -> Result<RegisterTargetResp> {
        self.register_target_with_nonce(req, None).await
    }

    pub(crate) async fn register_target_with_nonce(
        &self,
        req: RegisterTargetReq,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<RegisterTargetResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let target_id = req.target_id;
        let boot_instance_id = req.boot_instance_id;
        // Verify leadership and properly clear/re-seed all active target leases on term change
        // BEFORE registering so stale expired timestamps from an earlier term are wiped cleanly!
        let _ = self.ensure_linearizable_leader().await?;
        let raw = self
            .propose_with_nonce(PlacementCmd::RegisterTarget(req), auth_nonce)
            .await?;
        let resp: RegisterTargetResp = zulufs_common::decode_compact(&raw)?;
        let grace = self.fsm.config().target_grace_ms;
        let st_after = self.fsm.snapshot_state();
        let allow_lease = resp.chain_table.targets.get(&target_id).is_some_and(|t| {
            !matches!(
                t.state,
                TargetState::TransientSuspect | TargetState::EvictedRebuilding
            )
        }) && !st_after.ext.has_lease_withholding_retirement(target_id);
        {
            let mut leases = self.leases.lock();
            // P1-8 / A-P1-2: Clear stale worker stall history ONLY when `boot_instance_id` changed!
            if leases
                .worker_tickets
                .get(&target_id)
                .is_some_and(|(prev_boot, _, _)| *prev_boot != boot_instance_id)
            {
                leases.worker_tickets.remove(&target_id);
            }
            if leases
                .last_heartbeat_seq
                .get(&target_id)
                .is_some_and(|(prev_boot, _)| *prev_boot != boot_instance_id)
            {
                leases.last_heartbeat_seq.remove(&target_id);
            }
            if allow_lease {
                let now_ms = leases.now_mono_ms();
                let new_exp = now_ms.saturating_add(grace);
                let entry = leases.expiries_ms.entry(target_id).or_insert(0);
                if new_exp > *entry {
                    *entry = new_exp;
                }
            } else {
                leases.expiries_ms.remove(&target_id);
            }
        }
        Ok(resp)
    }

    /// Handles `TargetHeartbeat`: verifies linearizable leadership BEFORE inspecting local state,
    /// checks pinned-worker progress stall detection (`audit.md` Defect 6), serializes with expiry
    /// sweeps via `lease_op_lock`, and anchors `t_recv_leader_mono` before returning ACK (`ADR-0012`).
    pub async fn target_heartbeat(&self, req: TargetHeartbeatReq) -> Result<TargetHeartbeatResp> {
        self.target_heartbeat_with_nonce(req, None).await
    }

    pub(crate) async fn verify_registered_target_boot_with_nonce(
        &self,
        target_id: TargetId,
        boot_instance_id: u64,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<()> {
        let _ = self.ensure_linearizable_leader().await?;
        let boot_check = {
            let st = self.fsm.snapshot_state();
            st.chain_table
                .targets
                .get(&target_id)
                .map(|info| info.boot_instance_id)
        };
        match boot_check {
            None => {
                self.consume_auth_nonce_cluster_wide(auth_nonce).await?;
                Err(ZulufsError::EntryNotFound(format!(
                    "unregistered StorageTarget {target_id:?}"
                )))
            }
            Some(cur_boot) if boot_instance_id < cur_boot => {
                self.consume_local_auth_nonce(auth_nonce)?;
                Err(ZulufsError::TargetLeaseExpired { target_id })
            }
            Some(_) => {
                self.consume_local_auth_nonce(auth_nonce)?;
                Ok(())
            }
        }
    }

    pub(crate) async fn target_heartbeat_with_nonce(
        &self,
        req: TargetHeartbeatReq,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<TargetHeartbeatResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let t_recv = self.ensure_linearizable_leader().await?;

        let needs_write = {
            let st = self.fsm.snapshot_state();
            match st.chain_table.targets.get(&req.target_id) {
                None => {
                    self.consume_auth_nonce_cluster_wide(auth_nonce).await?;
                    return Err(ZulufsError::EntryNotFound(format!(
                        "unregistered StorageTarget {:?}",
                        req.target_id
                    )));
                }
                Some(info) => {
                    // A-P1-2: Reject delayed pre-reboot heartbeats strictly BEFORE recording
                    // `worker_progress_tickets` so stale packets can never wipe live stall counts!
                    if req.boot_instance_id < info.boot_instance_id {
                        self.consume_local_auth_nonce(auth_nonce)?;
                        return Err(ZulufsError::TargetLeaseExpired {
                            target_id: req.target_id,
                        });
                    }
                    // P0-2: Non-stalled heartbeat from a `TransientSuspect` target transitions it
                    // via Raft `UpdateTargetCapacity` -> `ProbationCatchUp` instead of locking it out!
                    let recovering_transient = info.state == TargetState::TransientSuspect;
                    let evicted_needs_soak_stamp = info.state == TargetState::EvictedRebuilding
                        && st
                            .fault
                            .flap
                            .get(&req.target_id.0)
                            .and_then(|r| r.soak_healthy_since_ms)
                            .is_none();
                    recovering_transient
                        || info.boot_instance_id != req.boot_instance_id
                        || info.free_bytes != req.free_bytes
                        || info.capacity_bytes != req.total_bytes
                        || evicted_needs_soak_stamp
                }
            }
        };

        if auth_nonce.is_some()
            && !self.leases.lock().is_heartbeat_seq_fresh(
                req.target_id,
                req.boot_instance_id,
                req.heartbeat_seq,
            )
        {
            self.consume_local_auth_nonce(auth_nonce)?;
            return Err(ZulufsError::PermissionDenied(
                "stale or replayed heartbeat_seq rejected".into(),
            ));
        }

        let (chain_table, active_alloc_view_id) = if needs_write {
            let max_stalls = self.fsm.config().fault.worker_stall_max_heartbeats;
            let worker_stalled = self.leases.lock().record_worker_tickets(
                req.target_id,
                req.boot_instance_id,
                &req.worker_progress_tickets,
                max_stalls,
            );
            if worker_stalled {
                self.consume_local_auth_nonce(auth_nonce)?;
                if auth_nonce.is_some() {
                    self.leases.lock().record_heartbeat_seq(
                        req.target_id,
                        req.boot_instance_id,
                        req.heartbeat_seq,
                    );
                }
                return Err(ZulufsError::TargetLeaseExpired {
                    target_id: req.target_id,
                });
            }
            let raw = self
                .propose_with_nonce(
                    PlacementCmd::UpdateTargetCapacity {
                        target_id: req.target_id,
                        boot_instance_id: req.boot_instance_id,
                        free_bytes: req.free_bytes,
                        total_bytes: req.total_bytes,
                    },
                    auth_nonce,
                )
                .await?;
            if auth_nonce.is_some() {
                self.leases.lock().record_heartbeat_seq(
                    req.target_id,
                    req.boot_instance_id,
                    req.heartbeat_seq,
                );
            }
            let resp: GetChainTableResp = zulufs_common::decode_compact(&raw)?;
            (resp.chain_table, resp.active_alloc_view_id)
        } else {
            self.consume_local_auth_nonce(auth_nonce)?;
            if auth_nonce.is_some() {
                self.leases.lock().record_heartbeat_seq(
                    req.target_id,
                    req.boot_instance_id,
                    req.heartbeat_seq,
                );
            }
            let max_stalls = self.fsm.config().fault.worker_stall_max_heartbeats;
            let worker_stalled = self.leases.lock().record_worker_tickets(
                req.target_id,
                req.boot_instance_id,
                &req.worker_progress_tickets,
                max_stalls,
            );
            if worker_stalled {
                // Withhold lease renewal when pinned workers are deadlocked (`audit.md` Defect 6).
                return Err(ZulufsError::TargetLeaseExpired {
                    target_id: req.target_id,
                });
            }
            self.fsm.snapshot_chain_table()
        };

        // Evaluate lease eligibility AFTER `UpdateTargetCapacity` commits so a restarted draining
        // target fenced to `EvictedRebuilding` or undergoing a lease-withholding retirement barrier
        // never receives a renewed coordinator lease!
        let has_lease_withholding_retirement = self
            .fsm
            .snapshot_state()
            .ext
            .has_lease_withholding_retirement(req.target_id);
        let allow_lease_renew = !has_lease_withholding_retirement
            && chain_table.targets.get(&req.target_id).is_some_and(|t| {
                !matches!(
                    t.state,
                    TargetState::TransientSuspect | TargetState::EvictedRebuilding
                )
            });
        let grace = self.fsm.config().target_grace_ms;
        if allow_lease_renew {
            let new_exp = t_recv.saturating_add(grace);
            let mut leases = self.leases.lock();
            let entry = leases.expiries_ms.entry(req.target_id).or_insert(0);
            if new_exp > *entry {
                *entry = new_exp;
            }
        } else {
            self.leases.lock().expiries_ms.remove(&req.target_id);
        }

        Ok(TargetHeartbeatResp {
            heartbeat_seq: req.heartbeat_seq,
            chain_table,
            active_alloc_view_id,
            lease_renewed: allow_lease_renew,
            coordinator_grace_ms: grace,
        })
    }

    pub async fn report_health_and_witness(
        &self,
        req: ReportHealthAndWitnessReq,
    ) -> Result<ReportHealthAndWitnessResp> {
        self.report_health_and_witness_with_nonce(req, None).await
    }

    pub(crate) async fn report_health_and_witness_with_nonce(
        &self,
        req: ReportHealthAndWitnessReq,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<ReportHealthAndWitnessResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let _ = self.ensure_linearizable_leader().await?;
        let raw = self
            .propose_with_nonce(PlacementCmd::ReportHealthAndWitness(req), auth_nonce)
            .await?;
        let resp: ReportHealthAndWitnessResp = zulufs_common::decode_compact(&raw)?;
        self.prune_fenced_leases(&resp.chain_table);
        Ok(resp)
    }

    pub async fn report_fatal_io(&self, req: ReportFatalIoReq) -> Result<ReportFatalIoResp> {
        self.report_fatal_io_with_nonce(req, None).await
    }

    pub(crate) async fn report_fatal_io_with_nonce(
        &self,
        req: ReportFatalIoReq,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<ReportFatalIoResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let _ = self.ensure_linearizable_leader().await?;
        let raw = self
            .propose_with_nonce(PlacementCmd::ReportFatalIo(req), auth_nonce)
            .await?;
        let resp: ReportFatalIoResp = zulufs_common::decode_compact(&raw)?;
        self.prune_fenced_leases(&resp.chain_table);
        Ok(resp)
    }

    pub async fn try_pivot_rebuild(&self, req: TryPivotRebuildReq) -> Result<TryPivotRebuildResp> {
        self.try_pivot_rebuild_with_nonce(req, None).await
    }

    pub(crate) async fn try_pivot_rebuild_with_nonce(
        &self,
        req: TryPivotRebuildReq,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<TryPivotRebuildResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let now_ms = self.ensure_linearizable_leader().await?;
        let orig_tid = req.original_target;
        let raw = self
            .propose_with_nonce(PlacementCmd::TryPivotRebuild(req), auth_nonce)
            .await?;
        let resp: TryPivotRebuildResp = zulufs_common::decode_compact(&raw)?;
        if resp.pivoted
            && !self
                .fsm
                .snapshot_state()
                .ext
                .has_lease_withholding_retirement(orig_tid)
        {
            // P1-8: Seed lease expiry for pivoted original target so crash before next heartbeat is fenced!
            let grace = self.fsm.config().target_grace_ms;
            let mut leases = self.leases.lock();
            leases
                .expiries_ms
                .insert(orig_tid, now_ms.saturating_add(grace));
        }
        Ok(resp)
    }

    pub async fn complete_probation(
        &self,
        req: CompleteProbationReq,
    ) -> Result<CompleteProbationResp> {
        self.complete_probation_with_nonce(req, None).await
    }

    pub(crate) async fn complete_probation_with_nonce(
        &self,
        req: CompleteProbationReq,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<CompleteProbationResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let _ = self.ensure_linearizable_leader().await?;
        let raw = self
            .propose_with_nonce(PlacementCmd::CompleteProbation(req), auth_nonce)
            .await?;
        zulufs_common::decode_compact(&raw)
    }

    pub async fn detach_tail_learner(
        &self,
        req: DetachTailLearnerReq,
    ) -> Result<DetachTailLearnerResp> {
        self.detach_tail_learner_with_nonce(req, None).await
    }

    pub(crate) async fn detach_tail_learner_with_nonce(
        &self,
        req: DetachTailLearnerReq,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<DetachTailLearnerResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let _ = self.ensure_linearizable_leader().await?;
        let raw = self
            .propose_with_nonce(PlacementCmd::DetachTailLearner(req), auth_nonce)
            .await?;
        zulufs_common::decode_compact(&raw)
    }

    fn prune_fenced_leases(&self, ct: &zulufs_common::ChainTable) {
        let st = self.fsm.snapshot_state();
        let mut leases = self.leases.lock();
        leases.expiries_ms.retain(|tid, _| {
            !st.ext.has_lease_withholding_retirement(*tid)
                && ct.targets.get(tid).is_some_and(|t| {
                    !matches!(
                        t.state,
                        TargetState::TransientSuspect | TargetState::EvictedRebuilding
                    )
                })
        });
    }

    pub async fn get_chain_table(&self) -> Result<GetChainTableResp> {
        self.get_chain_table_with_nonce(None).await
    }

    pub(crate) async fn get_chain_table_with_nonce(
        &self,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<GetChainTableResp> {
        let _ = self.ensure_linearizable_leader().await?;
        self.consume_local_auth_nonce(auth_nonce)?;
        let (chain_table, active_alloc_view_id) = self.fsm.snapshot_chain_table();
        Ok(GetChainTableResp {
            chain_table,
            active_alloc_view_id,
        })
    }

    pub async fn get_alloc_view(&self, req: GetAllocViewReq) -> Result<GetAllocViewResp> {
        self.get_alloc_view_with_nonce(req, None).await
    }

    pub(crate) async fn get_alloc_view_with_nonce(
        &self,
        req: GetAllocViewReq,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<GetAllocViewResp> {
        let _ = self.ensure_linearizable_leader().await?;
        self.consume_local_auth_nonce(auth_nonce)?;
        let alloc_view = self.fsm.get_alloc_view(req.alloc_view_id).ok_or_else(|| {
            ZulufsError::EntryNotFound(format!("AllocView {} not found", req.alloc_view_id))
        })?;
        Ok(GetAllocViewResp { alloc_view })
    }

    pub async fn begin_tail_learner_sync(
        &self,
        req: BeginTailLearnerSyncReq,
    ) -> Result<GetChainTableResp> {
        self.begin_tail_learner_sync_with_nonce(req, None).await
    }

    pub(crate) async fn begin_tail_learner_sync_with_nonce(
        &self,
        req: BeginTailLearnerSyncReq,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<GetChainTableResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let _ = self.ensure_linearizable_leader().await?;
        let raw = self
            .propose_with_nonce(PlacementCmd::BeginTailLearnerSync(req), auth_nonce)
            .await?;
        zulufs_common::decode_compact(&raw)
    }

    /// Promotes an in-sync `TailLearner` to full chain member ONLY after recording an authoritative
    /// pending retirement fence in Raft and fencing `req.replace_member` out of `Read-Any` at the
    /// pre-promotion `ChainEpoch` via `StorageFenceChainRead` (`< 1 ms` fast path) or a full
    /// `target_grace_ms` lease-expiry barrier with Raft-persisted lease withholding.
    pub async fn promote_tail_learner(
        &self,
        req: PromoteTailLearnerReq,
    ) -> Result<GetChainTableResp> {
        self.promote_tail_learner_with_nonce(req, None).await
    }

    pub(crate) async fn promote_tail_learner_with_nonce(
        &self,
        req: PromoteTailLearnerReq,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<GetChainTableResp> {
        let fence_target: Option<(TargetInfo, ChainEpoch)> = {
            let _op_guard = self.lease_op_lock.lock().await;
            let _ = self.ensure_linearizable_leader().await?;
            self.consume_auth_nonce_cluster_wide(auth_nonce).await?;
            let st = self.fsm.snapshot_state();
            let chain = st.chain_table.chains.get(&req.chain_id).ok_or_else(|| {
                ZulufsError::EntryNotFound(format!("chain {:?} not found", req.chain_id))
            })?;
            if let Some(expected_ep) = req.expected_chain_epoch
                && chain.chain_epoch != expected_ep
            {
                return Err(ZulufsError::StaleChainEpoch {
                    expected: chain.chain_epoch,
                    actual: expected_ep,
                });
            }
            let learner = chain.tail_learner.ok_or_else(|| {
                ZulufsError::InvalidArgument(format!(
                    "chain {:?} has no tail_learner to promote",
                    req.chain_id
                ))
            })?;
            if let Some(plan) = st.ext.healing_plans.get(&req.chain_id.0)
                && (plan.learner_target != learner || plan.replace_member != req.replace_member)
            {
                return Err(ZulufsError::InvalidArgument(format!(
                    "tail learner {:?} / replace_member {:?} mismatch active healing plan on {:?}",
                    learner, req.replace_member, req.chain_id
                )));
            }
            if chain.members.contains(&req.replace_member)
                && req.replace_member != learner
                && let Some(rep_info) = st.chain_table.targets.get(&req.replace_member)
                && is_active_serving_state(rep_info.state)
                && !st.ext.is_retirement_fence_confirmed(
                    req.chain_id,
                    req.replace_member,
                    rep_info.boot_instance_id,
                    chain.chain_epoch,
                )
            {
                let fence_epoch = chain.chain_epoch;
                let rep_clone = rep_info.clone();
                // Commit authoritative pending per-chain retirement fence in Raft BEFORE sending
                // `StorageFenceChainRead` (`withhold_lease: false` so non-retired sibling chains on
                // `replace_member` keep their local lease during the `< 1 ms` RPC fast path).
                let _ = self
                    .propose(PlacementCmd::InitiateChainMemberRetirement {
                        chain_id: req.chain_id,
                        target_id: req.replace_member,
                        expected_chain_epoch: fence_epoch,
                        revoke_target_lease: false,
                        withhold_lease: false,
                    })
                    .await?;
                Some((rep_clone, fence_epoch))
            } else {
                let raw = self.propose(PlacementCmd::PromoteTailLearner(req)).await?;
                return zulufs_common::decode_compact(&raw);
            }
        };

        let (rep_info, fence_epoch) = fence_target.expect("checked Some");
        let fence_rpc_res = self
            .send_storage_fence_chain_read(&rep_info, req.chain_id, fence_epoch, false)
            .await;

        if let Ok(ack) = fence_rpc_res
            && ack.boot_instance_id == rep_info.boot_instance_id
            && ack.fenced_up_to_epoch == fence_epoch
        {
            let _op_guard = self.lease_op_lock.lock().await;
            let now_ms = self.ensure_linearizable_leader().await?;
            let _ = self
                .propose(PlacementCmd::ConfirmChainMemberRetirement {
                    chain_id: req.chain_id,
                    target_id: req.replace_member,
                    boot_instance_id: ack.boot_instance_id,
                    fenced_up_to_epoch: ack.fenced_up_to_epoch,
                    via_lease_expiry: false,
                })
                .await?;
            let raw = self.propose(PlacementCmd::PromoteTailLearner(req)).await?;
            let resp: GetChainTableResp = zulufs_common::decode_compact(&raw)?;
            self.prune_fenced_leases(&resp.chain_table);
            self.seed_missing_leases_for_active_targets(&resp.chain_table, now_ms);
            return Ok(resp);
        }

        // Fallback path (`replace_member` unreachable/partitioned): escalate pending retirement to
        // `withhold_lease: true` in Raft so ALL Leaders withhold lease renewal for `replace_member`,
        // then wait out the full `target_grace_ms` coordinator grace window (`> 1.5 s` local lease).
        let grace_ms = self.fsm.config().target_grace_ms;
        let initiated_wall_ms = {
            let _op_guard = self.lease_op_lock.lock().await;
            let _ = self.ensure_linearizable_leader().await?;
            let _ = self
                .propose(PlacementCmd::InitiateChainMemberRetirement {
                    chain_id: req.chain_id,
                    target_id: req.replace_member,
                    expected_chain_epoch: fence_epoch,
                    revoke_target_lease: false,
                    withhold_lease: true,
                })
                .await?;
            self.leases.lock().expiries_ms.remove(&req.replace_member);
            self.fsm
                .snapshot_state()
                .ext
                .fenced_retiring_members
                .get(&req.chain_id.0)
                .map_or_else(now_wall_ms, |f| f.initiated_ts_ms)
        };

        tokio::time::sleep(Duration::from_millis(grace_ms.saturating_add(30))).await;
        while now_wall_ms().saturating_sub(initiated_wall_ms) < grace_ms {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let _op_guard = self.lease_op_lock.lock().await;
        let now_ms = self.ensure_linearizable_leader().await?;
        {
            let st = self.fsm.snapshot_state();
            if let Some(chain) = st.chain_table.chains.get(&req.chain_id)
                && chain.members.contains(&req.replace_member)
                && let Some(cur_rep) = st.chain_table.targets.get(&req.replace_member)
                && is_active_serving_state(cur_rep.state)
                && !st.ext.is_retirement_fence_confirmed(
                    req.chain_id,
                    req.replace_member,
                    cur_rep.boot_instance_id,
                    fence_epoch,
                )
            {
                let _ = self
                    .propose(PlacementCmd::ConfirmChainMemberRetirement {
                        chain_id: req.chain_id,
                        target_id: req.replace_member,
                        boot_instance_id: cur_rep.boot_instance_id,
                        fenced_up_to_epoch: fence_epoch,
                        via_lease_expiry: true,
                    })
                    .await?;
            }
        }
        let raw = self.propose(PlacementCmd::PromoteTailLearner(req)).await?;
        let resp: GetChainTableResp = zulufs_common::decode_compact(&raw)?;
        self.prune_fenced_leases(&resp.chain_table);
        self.seed_missing_leases_for_active_targets(&resp.chain_table, now_ms);
        Ok(resp)
    }

    async fn fence_target_before_destructive_eviction(&self, tid: TargetId) -> Result<()> {
        let plan = {
            let _op_guard = self.lease_op_lock.lock().await;
            let _ = self.ensure_linearizable_leader().await?;
            let st = self.fsm.snapshot_state();
            let rf = self.fsm.config().replication_factor.max(1);
            match st.chain_table.targets.get(&tid) {
                Some(info) if is_active_serving_state(info.state) => {
                    let mut chains = Vec::new();
                    for (&cid, chain) in &st.chain_table.chains {
                        if chain.members.contains(&tid) {
                            let rem_active = chain
                                .members
                                .iter()
                                .filter(|&&m| {
                                    m != tid
                                        && st
                                            .chain_table
                                            .targets
                                            .get(&m)
                                            .is_some_and(|t| is_active_serving_state(t.state))
                                })
                                .count();
                            let stays_writable = if rf >= 2 {
                                rem_active >= 2
                            } else {
                                rem_active >= 1
                            };
                            chains.push((cid, chain.chain_epoch, stays_writable));
                        }
                    }
                    if chains.is_empty() {
                        None
                    } else {
                        let info_clone = info.clone();
                        for &(cid, ep, _) in &chains {
                            let _ = self
                                .propose(PlacementCmd::InitiateChainMemberRetirement {
                                    chain_id: cid,
                                    target_id: tid,
                                    expected_chain_epoch: ep,
                                    revoke_target_lease: true,
                                    withhold_lease: true,
                                })
                                .await?;
                        }
                        self.leases.lock().expiries_ms.remove(&tid);
                        let initiated_mono = Instant::now();
                        Some((info_clone, chains, initiated_mono))
                    }
                }
                _ => None,
            }
        };

        let Some((info, chains, initiated_mono)) = plan else {
            return Ok(());
        };

        let mut all_acked = true;
        for &(cid, ep, _) in &chains {
            match self
                .send_storage_fence_chain_read(&info, cid, ep, true)
                .await
            {
                Ok(ack)
                    if ack.boot_instance_id == info.boot_instance_id
                        && ack.fenced_up_to_epoch == ep => {}
                _ => {
                    all_acked = false;
                    break;
                }
            }
        }

        if !all_acked && chains.iter().any(|(_, _, writable)| *writable) {
            let grace_ms = self.fsm.config().target_grace_ms;
            let mono_elapsed = initiated_mono.elapsed().as_millis() as u64;
            let target_wait = grace_ms.saturating_add(30);
            if mono_elapsed < target_wait {
                tokio::time::sleep(Duration::from_millis(
                    target_wait.saturating_sub(mono_elapsed),
                ))
                .await;
            }
        }
        Ok(())
    }

    pub async fn decommission_target(
        &self,
        req: DecommissionTargetReq,
    ) -> Result<GetChainTableResp> {
        self.decommission_target_with_nonce(req, None).await
    }

    pub(crate) async fn decommission_target_with_nonce(
        &self,
        req: DecommissionTargetReq,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<GetChainTableResp> {
        let tid = req.target_id;
        {
            let _op_guard = self.lease_op_lock.lock().await;
            let _ = self.ensure_linearizable_leader().await?;
            self.consume_auth_nonce_cluster_wide(auth_nonce).await?;
        }
        self.fence_target_before_destructive_eviction(tid).await?;
        let _op_guard = self.lease_op_lock.lock().await;
        let _ = self.ensure_linearizable_leader().await?;
        let raw = self.propose(PlacementCmd::DecommissionTarget(req)).await?;
        self.leases.lock().expiries_ms.remove(&tid);
        zulufs_common::decode_compact(&raw)
    }

    /// Registers a `NamespaceGroup` shard's Raft endpoints in `PlacementGroup`.
    pub async fn register_shard(
        &self,
        req: zulufs_common::PlacementRegisterShardReq,
    ) -> Result<zulufs_common::PlacementGetShardMapResp> {
        self.register_shard_with_nonce(req, None).await
    }

    pub(crate) async fn register_shard_with_nonce(
        &self,
        req: zulufs_common::PlacementRegisterShardReq,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<zulufs_common::PlacementGetShardMapResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let raw = self
            .propose_with_nonce(PlacementCmd::RegisterShard(req), auth_nonce)
            .await?;
        zulufs_common::decode_compact(&raw)
    }

    /// Returns the cluster-wide `NamespaceGroup` shard routing map.
    pub async fn get_shard_map(&self) -> Result<zulufs_common::PlacementGetShardMapResp> {
        self.get_shard_map_with_nonce(None).await
    }

    pub(crate) async fn get_shard_map_with_nonce(
        &self,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<zulufs_common::PlacementGetShardMapResp> {
        let _ = self.ensure_linearizable_leader().await?;
        self.consume_local_auth_nonce(auth_nonce)?;
        let shard_routes = self.fsm.with_state(|st| st.shard_routes.clone());
        Ok(zulufs_common::PlacementGetShardMapResp { shard_routes })
    }

    /// Returns a lock-free snapshot of `shard_routes` for intra-cluster Meta routing.
    pub fn snapshot_shard_routes(&self) -> BTreeMap<HomeShardId, Vec<String>> {
        let local = self.fsm.snapshot_state().shard_routes;
        let cached = self.cached_remote_shard_routes.read().1.clone();
        if cached.len() > local.len() {
            cached
        } else if !local.is_empty() {
            local
        } else {
            cached
        }
    }

    /// Resolves `shard_routes` locally when co-located with `PlacementGroup` or over RPC via
    /// `placement_rpc_candidates()` when hosted on a dedicated `Namespace Group` node set.
    ///
    /// When `need_shard.is_none()` (cluster-wide shard enumeration for auto-split, quota grants,
    /// peer outbox flush, or global FIFO trash eviction), non-leader / dedicated shard node sets
    /// refresh cached routes on a short `250 ms` TTL so newly joined shard node sets are always
    /// discovered dynamically.
    pub async fn resolve_shard_routes(
        &self,
        need_shard: Option<HomeShardId>,
        force_refresh: bool,
    ) -> BTreeMap<HomeShardId, Vec<String>> {
        if self.is_leader() {
            return self.fsm.snapshot_state().shard_routes;
        }
        let local = self.fsm.snapshot_state().shard_routes;
        if !force_refresh {
            if let Some(sh) = need_shard {
                if local.contains_key(&sh) {
                    return local;
                }
                let cached = self.cached_remote_shard_routes.read().1.clone();
                if cached.contains_key(&sh) {
                    return cached;
                }
            } else {
                let (cached_at, cached) = self.cached_remote_shard_routes.read().clone();
                let fresh_cache =
                    cached_at.is_some_and(|t| t.elapsed() < Duration::from_millis(250));
                if fresh_cache && !cached.is_empty() {
                    return cached;
                }
                if self.host_placement && !self.has_cluster_transport && !local.is_empty() {
                    return local;
                }
            }
        }
        if self.has_cluster_transport {
            let expected_leader = self.leader_endpoint_with_id();
            for _attempt in 0..4u8 {
                let mut candidates = self.placement_rpc_candidates();
                if candidates.is_empty() {
                    break;
                }
                let mut tried: Vec<EndpointAddr> = Vec::with_capacity(candidates.len() + 2);
                let mut redirect_hops = 0usize;
                let mut idx = 0usize;
                while idx < candidates.len() {
                    let ep = candidates[idx].clone();
                    idx += 1;
                    if tried.contains(&ep) {
                        continue;
                    }
                    tried.push(ep.clone());
                    let req_nonce = random_auth_nonce();
                    let mut hdr = WireFrameHeader::new(
                        RpcOpCode::PlacementGetShardMap as u16,
                        WIRE_FLAG_HAS_AUTH_ENVELOPE,
                        self.transport.tcp().next_request_id(),
                        ChainEpoch(0),
                        ChunkVersion::ZERO,
                        0,
                        0,
                    );
                    let hdr_ctx = hdr.auth_context();
                    let sealed = seal_authenticated_payload_with_nonce(
                        ControlAuthRole::ClusterNode,
                        &self.node_secret,
                        RpcOpCode::PlacementGetShardMap as u16,
                        hdr_ctx,
                        current_wall_ms(),
                        req_nonce,
                        &[],
                    );
                    hdr.payload_len = sealed.len() as u32;
                    match self.transport.call_rpc(&ep, hdr, Bytes::from(sealed)).await {
                        Ok(bytes) => {
                            if let Ok((responder_id, verified)) = open_authenticated_admin_response(
                                &bytes,
                                &self.node_secret,
                                ControlAuthRole::ClusterNode,
                                RpcOpCode::PlacementGetShardMap as u16,
                                hdr_ctx,
                                &req_nonce,
                            ) {
                                let leader_id_ok = match expected_leader.as_ref() {
                                    Some((expected_lid, leader_ep)) if leader_ep == &ep => {
                                        responder_id == *expected_lid
                                    }
                                    _ => true,
                                };
                                if leader_id_ok
                                    && let Ok(resp) = zulufs_common::decode_compact::<
                                        PlacementGetShardMapResp,
                                    >(verified)
                                {
                                    self.observe_remote_leader(ep.as_str());
                                    *self.cached_remote_shard_routes.write() =
                                        (Some(Instant::now()), resp.shard_routes.clone());
                                    return resp.shard_routes;
                                }
                            }
                            self.invalidate_remote_leader(&ep);
                        }
                        Err(ZulufsError::NotLeader {
                            leader_addr: Some(addr),
                            ..
                        }) => {
                            self.invalidate_remote_leader(&ep);
                            let hinted = EndpointAddr::from(addr.as_str());
                            if hinted == ep {
                                self.invalidate_remote_leader(&hinted);
                            } else if !tried.contains(&hinted)
                                && !candidates[idx..].contains(&hinted)
                                && redirect_hops < MAX_PLACEMENT_REDIRECT_HOPS
                            {
                                redirect_hops += 1;
                                candidates.insert(idx, hinted);
                            }
                        }
                        Err(ZulufsError::TransportClosed(_))
                        | Err(ZulufsError::NotLeader {
                            leader_addr: None, ..
                        }) => {
                            self.invalidate_remote_leader(&ep);
                        }
                        Err(_) => {}
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        let cached = self.cached_remote_shard_routes.read().1.clone();
        if cached.len() > local.len() {
            cached
        } else if !local.is_empty() {
            local
        } else {
            cached
        }
    }

    /// Registers a `Namespace Group` shard in `PlacementGroup` either locally (when leader) or
    /// over authenticated `ClusterNode` RPC via `placement_rpc_candidates()`.
    pub async fn register_shard_anywhere(
        &self,
        req: PlacementRegisterShardReq,
        max_attempts: usize,
    ) -> Result<PlacementGetShardMapResp> {
        let inner = zulufs_common::encode_compact(&req)?;
        let attempts = max_attempts.max(1);
        let mut last_err = ZulufsError::TransportClosed("PlacementGroup unreachable".into());
        for attempt in 0..attempts {
            if self.is_leader()
                && let Ok(resp) = self.register_shard(req.clone()).await
            {
                *self.cached_remote_shard_routes.write() =
                    (Some(Instant::now()), resp.shard_routes.clone());
                return Ok(resp);
            }
            if self.has_cluster_transport {
                let expected_leader = self.leader_endpoint_with_id();
                let mut candidates = self.placement_rpc_candidates();
                let mut tried: Vec<EndpointAddr> = Vec::with_capacity(candidates.len() + 2);
                let mut redirect_hops = 0usize;
                let mut idx = 0usize;
                while idx < candidates.len() {
                    let ep = candidates[idx].clone();
                    idx += 1;
                    if tried.contains(&ep) {
                        continue;
                    }
                    tried.push(ep.clone());
                    let req_nonce = random_auth_nonce();
                    let req_ts_ms = current_wall_ms();
                    let mut hdr = WireFrameHeader::new(
                        RpcOpCode::PlacementRegisterShard as u16,
                        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
                        self.transport.tcp().next_request_id(),
                        ChainEpoch(0),
                        ChunkVersion::ZERO,
                        0,
                        0,
                    );
                    let hdr_ctx = hdr.auth_context();
                    let sealed = Bytes::from(seal_authenticated_payload_with_nonce(
                        ControlAuthRole::ClusterNode,
                        &self.node_secret,
                        RpcOpCode::PlacementRegisterShard as u16,
                        hdr_ctx,
                        req_ts_ms,
                        req_nonce,
                        &inner,
                    ));
                    hdr.payload_len = sealed.len() as u32;
                    match self.transport.call_rpc(&ep, hdr, sealed).await {
                        Ok(bytes) => {
                            let (responder_id, verified) = match open_authenticated_admin_response(
                                &bytes,
                                &self.node_secret,
                                ControlAuthRole::ClusterNode,
                                RpcOpCode::PlacementRegisterShard as u16,
                                hdr_ctx,
                                &req_nonce,
                            ) {
                                Ok(v) => v,
                                Err(e) => {
                                    self.invalidate_remote_leader(&ep);
                                    last_err = e;
                                    continue;
                                }
                            };
                            if let Some((expected_lid, leader_ep)) = expected_leader.as_ref()
                                && leader_ep == &ep
                                && responder_id != *expected_lid
                            {
                                self.invalidate_remote_leader(&ep);
                                last_err = ZulufsError::PermissionDenied(
                                    "PlacementRegisterShard responder node ID mismatch".into(),
                                );
                                continue;
                            }
                            let resp: PlacementGetShardMapResp =
                                match zulufs_common::decode_compact(verified) {
                                    Ok(r) => r,
                                    Err(e) => {
                                        self.invalidate_remote_leader(&ep);
                                        last_err = e;
                                        continue;
                                    }
                                };
                            self.observe_remote_leader(ep.as_str());
                            *self.cached_remote_shard_routes.write() =
                                (Some(Instant::now()), resp.shard_routes.clone());
                            return Ok(resp);
                        }
                        Err(ZulufsError::NotLeader {
                            leader_addr: Some(addr),
                            ..
                        }) => {
                            self.invalidate_remote_leader(&ep);
                            let hinted = EndpointAddr::from(addr.as_str());
                            if hinted == ep {
                                self.invalidate_remote_leader(&hinted);
                                last_err = ZulufsError::NotLeader {
                                    group_id: PLACEMENT_GROUP_ID,
                                    leader_id: None,
                                    leader_addr: None,
                                };
                            } else {
                                if !tried.contains(&hinted)
                                    && !candidates[idx..].contains(&hinted)
                                    && redirect_hops < MAX_PLACEMENT_REDIRECT_HOPS
                                {
                                    redirect_hops += 1;
                                    candidates.insert(idx, hinted);
                                }
                                last_err = ZulufsError::NotLeader {
                                    group_id: PLACEMENT_GROUP_ID,
                                    leader_id: None,
                                    leader_addr: Some(addr),
                                };
                            }
                        }
                        Err(e) => {
                            if matches!(
                                e,
                                ZulufsError::TransportClosed(_)
                                    | ZulufsError::NotLeader {
                                        leader_addr: None,
                                        ..
                                    }
                            ) {
                                self.invalidate_remote_leader(&ep);
                            }
                            last_err = e;
                        }
                    }
                }
            }
            if attempt + 1 < attempts {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
        Err(last_err)
    }

    /// Sweeps any `StorageTarget` whose Leader-anchored `2.5 s` coordinator grace window elapsed,
    /// and escalates `TransientSuspect` targets offline `>= evict_after_offline_ms` (`10 min`) to
    /// `EvictedRebuilding`.
    pub async fn sweep_expired_targets_once(&self) -> Result<usize> {
        if !self.host_placement {
            return Ok(0);
        }
        let _op_guard = self.lease_op_lock.lock().await;
        let Ok(now_ms) = self.ensure_linearizable_leader().await else {
            return Ok(0);
        };
        let expired: Vec<TargetId> = {
            let leases = self.leases.lock();
            leases
                .expiries_ms
                .iter()
                .filter_map(|(&tid, &exp)| (now_ms >= exp).then_some(tid))
                .collect()
        };
        let mut count = 0usize;
        if !expired.is_empty() {
            count = expired.len();
            let _ = self
                .propose(PlacementCmd::FenceExpiredTargets {
                    target_ids: expired.clone(),
                })
                .await?;
            let mut leases = self.leases.lock();
            for tid in expired {
                leases.expiries_ms.remove(&tid);
                // A-P1-2: Do NOT clear `worker_tickets` here so a permanently deadlocked process
                // cannot reset `stall_count` on its next heartbeat and oscillate infinitely!
            }
        }
        // Check if any `TransientSuspect` target has crossed `evict_after_offline_ms`.
        let has_due_escalation = {
            let st = self.fsm.snapshot_state();
            let wall_now = now_wall_ms();
            let evict_ms = self.fsm.config().fault.evict_after_offline_ms;
            st.chain_table.targets.iter().any(|(&tid, info)| {
                info.state == TargetState::TransientSuspect
                    && st
                        .fault
                        .flap
                        .get(&tid.0)
                        .and_then(|r| r.fenced_since_ms)
                        .is_some_and(|since| wall_now.saturating_sub(since) >= evict_ms)
            })
        };
        if has_due_escalation {
            let _ = self.propose(PlacementCmd::EscalateOfflineTargets).await?;
        }

        // Reconcile pending healing assignments, `EvictedRebuilding` spare selection, `4-Gate`
        // pivots, and non-destructive `Target Drain` completions (`0` Raft writes when idle!).
        let needs_reconcile = {
            let mut sim = self.fsm.snapshot_state();
            let (mutated, _) = autonomy::reconcile_healing_and_drains_in_state(
                &mut sim,
                self.fsm.config(),
                now_wall_ms(),
            );
            mutated
        };
        if needs_reconcile {
            let raw = self
                .propose(PlacementCmd::ReconcileHealingAndDrains)
                .await?;
            let resp: GetChainTableResp = zulufs_common::decode_compact(&raw)?;
            self.prune_fenced_leases(&resp.chain_table);
            self.seed_missing_leases_for_active_targets(&resp.chain_table, now_ms);
        }
        Ok(count)
    }

    fn seed_missing_leases_for_active_targets(&self, ct: &zulufs_common::ChainTable, now_ms: u64) {
        let grace = self.fsm.config().target_grace_ms;
        let deadline = now_ms.saturating_add(grace);
        let st = self.fsm.snapshot_state();
        let mut leases = self.leases.lock();
        for (&tid, info) in &ct.targets {
            if !matches!(
                info.state,
                TargetState::TransientSuspect | TargetState::EvictedRebuilding
            ) && !st.ext.has_lease_withholding_retirement(tid)
            {
                leases.expiries_ms.entry(tid).or_insert(deadline);
            }
        }
    }

    /// Polls assigned `4a` / `4b` / `PurgeRetiredChain` / `EstimateCatchUpDelta` tasks for
    /// `req.target_id`, proposing a Raft commit only when progress/purge/delta reports or new
    /// reconciliation plans mutate state.
    pub async fn poll_healing_tasks(
        &self,
        req: PollHealingTasksReq,
    ) -> Result<PollHealingTasksResp> {
        self.poll_healing_tasks_with_nonce(req, None).await
    }

    pub(crate) async fn poll_healing_tasks_with_nonce(
        &self,
        req: PollHealingTasksReq,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<PollHealingTasksResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let now_ms = self.ensure_linearizable_leader().await?;

        let needs_commit = if !req.progress_reports.is_empty()
            || !req.purged_chains.is_empty()
            || !req.delta_reports.is_empty()
            || !req.capacity_failed_chains.is_empty()
        {
            true
        } else {
            let mut sim = self.fsm.snapshot_state();
            let (mutated, _) = autonomy::reconcile_healing_and_drains_in_state(
                &mut sim,
                self.fsm.config(),
                now_wall_ms(),
            );
            if !mutated {
                self.consume_local_auth_nonce(auth_nonce)?;
                let valid_instance = sim
                    .chain_table
                    .targets
                    .get(&req.target_id)
                    .is_some_and(|t| t.boot_instance_id == req.boot_instance_id);
                let tasks = if valid_instance {
                    autonomy::collect_healing_tasks_for_target(
                        &sim,
                        self.fsm.config().replication_factor.max(1),
                        req.target_id,
                    )
                } else {
                    Vec::new()
                };
                return Ok(PollHealingTasksResp {
                    chain_table: sim.chain_table,
                    active_alloc_view_id: sim.active_alloc_view_id,
                    tasks,
                });
            }
            true
        };

        debug_assert!(needs_commit);
        let raw = self
            .propose_with_nonce(PlacementCmd::PollHealingTasks(req), auth_nonce)
            .await?;
        let resp: PollHealingTasksResp = zulufs_common::decode_compact(&raw)?;
        self.prune_fenced_leases(&resp.chain_table);
        self.seed_missing_leases_for_active_targets(&resp.chain_table, now_ms);
        Ok(resp)
    }

    /// Starts a preflight-validated non-destructive `Target Drain` (or `--force` immediate eviction).
    pub async fn start_target_drain(
        &self,
        req: StartTargetDrainReq,
    ) -> Result<TargetDrainStatusResp> {
        self.start_target_drain_with_nonce(req, None).await
    }

    pub(crate) async fn start_target_drain_with_nonce(
        &self,
        req: StartTargetDrainReq,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<TargetDrainStatusResp> {
        let force = req.force;
        let tid = req.target_id;
        if force {
            {
                let _op_guard = self.lease_op_lock.lock().await;
                let _ = self.ensure_linearizable_leader().await?;
                self.consume_auth_nonce_cluster_wide(auth_nonce).await?;
            }
            self.fence_target_before_destructive_eviction(tid).await?;
        }
        let _op_guard = self.lease_op_lock.lock().await;
        let _ = self.ensure_linearizable_leader().await?;
        let raw = if force {
            self.propose(PlacementCmd::StartTargetDrain(req)).await?
        } else {
            self.propose_with_nonce(PlacementCmd::StartTargetDrain(req), auth_nonce)
                .await?
        };
        let resp: TargetDrainStatusResp = zulufs_common::decode_compact(&raw)?;
        if force || resp.phase == zulufs_common::TargetDrainPhase::Completed {
            self.leases.lock().expiries_ms.remove(&tid);
        }
        Ok(resp)
    }

    /// Cancels an active `Target Drain` (`undrain`) and restores normal `AllocView` weights.
    pub async fn cancel_target_drain(
        &self,
        req: CancelTargetDrainReq,
    ) -> Result<TargetDrainStatusResp> {
        self.cancel_target_drain_with_nonce(req, None).await
    }

    pub(crate) async fn cancel_target_drain_with_nonce(
        &self,
        req: CancelTargetDrainReq,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<TargetDrainStatusResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let now_ms = self.ensure_linearizable_leader().await?;
        let raw = self
            .propose_with_nonce(PlacementCmd::CancelTargetDrain(req), auth_nonce)
            .await?;
        let resp: TargetDrainStatusResp = zulufs_common::decode_compact(&raw)?;
        let (ct, _) = self.fsm.snapshot_chain_table();
        self.prune_fenced_leases(&ct);
        self.seed_missing_leases_for_active_targets(&ct, now_ms);
        Ok(resp)
    }

    /// Queries linearizable `Target Drain` progress for `req.target_id`.
    pub async fn get_drain_status(&self, req: GetDrainStatusReq) -> Result<TargetDrainStatusResp> {
        self.get_drain_status_with_nonce(req, None).await
    }

    pub(crate) async fn get_drain_status_with_nonce(
        &self,
        req: GetDrainStatusReq,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<TargetDrainStatusResp> {
        let _ = self.ensure_linearizable_leader().await?;
        self.consume_local_auth_nonce(auth_nonce)?;
        let st = self.fsm.snapshot_state();
        if !st.chain_table.targets.contains_key(&req.target_id) {
            return Err(ZulufsError::EntryNotFound(format!(
                "StorageTarget {:?} not found",
                req.target_id
            )));
        }
        let rf = self.fsm.config().replication_factor.max(1);
        Ok(autonomy::build_drain_status_resp(&st, rf, req.target_id))
    }

    /// Queries linearizable cluster-wide topology, target health, healing plans, and `AllocView` slots.
    pub async fn get_cluster_status(&self) -> Result<GetClusterStatusResp> {
        self.get_cluster_status_with_nonce(None).await
    }

    pub(crate) async fn get_cluster_status_with_nonce(
        &self,
        auth_nonce: Option<AuthNonce>,
    ) -> Result<GetClusterStatusResp> {
        let _ = self.ensure_linearizable_leader().await?;
        self.consume_local_auth_nonce(auth_nonce)?;
        let st = self.fsm.snapshot_state();
        Ok(autonomy::build_cluster_status_resp(
            &st,
            self.fsm.config(),
            now_wall_ms(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft_adaptor::{
        KvRaftLogStore, KvRaftStateMachine, TransportRaftNetworkFactory, open_group_cfs,
    };
    use openraft::Config as RaftConfig;
    use std::collections::BTreeMap;
    use zulufs_common::{HostId, RackId};
    use zulufs_kv::MemoryEngine;

    #[tokio::test]
    async fn lease_withheld_after_expiry_confirmation_across_leader_term_until_promotion_commits() {
        let kv = Arc::new(MemoryEngine::new());
        let p_cfs = open_group_cfs(kv.as_ref(), PLACEMENT_GROUP_ID, None)
            .await
            .unwrap();
        let p_log = KvRaftLogStore::open(Arc::clone(&kv), p_cfs.raft_cf)
            .await
            .unwrap();
        let cfg = PlacementConfig {
            replication_factor: 3,
            target_grace_ms: 80,
            ..PlacementConfig::default()
        };
        let p_fsm = Arc::new(PlacementFsm::new(cfg));
        let p_sm = KvRaftStateMachine::open(Arc::clone(&kv), p_cfs, Arc::clone(&p_fsm))
            .await
            .unwrap();
        let transport = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
        let p_net = TransportRaftNetworkFactory::new_with_auth(
            PLACEMENT_GROUP_ID,
            Arc::clone(&transport),
            default_node_auth_secret(),
        );
        let raft_cfg = Arc::new(
            RaftConfig {
                cluster_name: "zulufs-placement-test".into(),
                heartbeat_interval: 50,
                election_timeout_min: 150,
                election_timeout_max: 300,
                ..Default::default()
            }
            .validate()
            .unwrap(),
        );
        let raft = Raft::new(1, raft_cfg, p_net, p_log, p_sm).await.unwrap();
        raft.initialize(BTreeMap::from([(
            1u64,
            BasicNode {
                addr: "127.0.0.1:0".into(),
            },
        )]))
        .await
        .unwrap();
        let placement = PlacementService::new_with_transport(
            raft,
            p_fsm,
            transport,
            default_node_auth_secret(),
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        while !placement.is_leader() {
            assert!(
                Instant::now() < deadline,
                "single-node PlacementGroup failed to elect leader"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // Register 4 targets (RF=3) so there is a chain excluding TargetId(4).
        for tid in 1u32..=4 {
            placement
                .register_target(RegisterTargetReq {
                    target_id: TargetId(tid),
                    host_id: HostId(tid),
                    rack_id: RackId(tid as u16),
                    endpoint: format!("127.0.0.1:{}", 31000 + tid),
                    boot_instance_id: 1,
                    total_bytes: 100 * 1024 * 1024 * 1024,
                    free_bytes: 90 * 1024 * 1024 * 1024,
                })
                .await
                .unwrap();
        }
        let st0 = placement.fsm().snapshot_state();
        let (cid, retiring) = st0
            .chain_table
            .chains
            .values()
            .find(|c| !c.members.contains(&TargetId(4)))
            .map(|c| (c.chain_id, c.members[2]))
            .expect("chain without TargetId(4)");

        placement
            .begin_tail_learner_sync(BeginTailLearnerSyncReq {
                chain_id: cid,
                learner_target: TargetId(4),
            })
            .await
            .unwrap();
        let ep_4b = placement.fsm().snapshot_state().chain_table.chains[&cid].chain_epoch;

        // Commit lease-withholding retirement fence, wait out grace, and commit confirmation
        // WITHOUT promoting yet.
        placement
            .propose(PlacementCmd::InitiateChainMemberRetirement {
                chain_id: cid,
                target_id: retiring,
                expected_chain_epoch: ep_4b,
                revoke_target_lease: false,
                withhold_lease: true,
            })
            .await
            .unwrap();
        placement.leases.lock().expiries_ms.remove(&retiring);
        tokio::time::sleep(Duration::from_millis(110)).await;
        let retiring_boot =
            placement.fsm().snapshot_state().chain_table.targets[&retiring].boot_instance_id;
        placement
            .propose(PlacementCmd::ConfirmChainMemberRetirement {
                chain_id: cid,
                target_id: retiring,
                boot_instance_id: retiring_boot,
                fenced_up_to_epoch: ep_4b,
                via_lease_expiry: true,
            })
            .await
            .unwrap();
        assert!(
            placement
                .fsm()
                .snapshot_state()
                .ext
                .has_lease_withholding_retirement(retiring)
        );

        // Simulate Raft leadership change: new leader re-seeds term leases and receives heartbeat.
        placement.leases.lock().seeded_term = 0;
        let hb_before_promote = placement
            .target_heartbeat(TargetHeartbeatReq {
                target_id: retiring,
                boot_instance_id: retiring_boot,
                heartbeat_seq: 1,
                free_bytes: 90 * 1024 * 1024 * 1024,
                total_bytes: 100 * 1024 * 1024 * 1024,
                worker_progress_tickets: Vec::new(),
            })
            .await
            .unwrap();
        assert!(
            !hb_before_promote.lease_renewed,
            "new leader must withhold lease renewal after expiry confirmation until PromoteTailLearner commits"
        );
        assert!(
            !placement.leases.lock().expiries_ms.contains_key(&retiring),
            "retiring target must not be seeded in new leader expiries_ms before promotion commits"
        );

        // Once PromoteTailLearner commits and removes the retirement record, renewal resumes with
        // the post-promotion ChainTable excluding `retiring` from `cid`.
        placement
            .promote_tail_learner(PromoteTailLearnerReq {
                chain_id: cid,
                replace_member: retiring,
                expected_chain_epoch: Some(ep_4b),
            })
            .await
            .unwrap();
        let hb_after_promote = placement
            .target_heartbeat(TargetHeartbeatReq {
                target_id: retiring,
                boot_instance_id: retiring_boot,
                heartbeat_seq: 2,
                free_bytes: 90 * 1024 * 1024 * 1024,
                total_bytes: 100 * 1024 * 1024 * 1024,
                worker_progress_tickets: Vec::new(),
            })
            .await
            .unwrap();
        assert!(hb_after_promote.lease_renewed);
        assert!(
            !hb_after_promote.chain_table.chains[&cid]
                .members
                .contains(&retiring)
        );
        let _ = placement.raft().shutdown().await;
    }
}
