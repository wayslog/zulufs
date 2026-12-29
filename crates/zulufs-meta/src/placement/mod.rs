//! `PlacementGroup` (`gid = 0`) Raft service with Leader-local monotonic lease tracking
//! (`2.5 s` coordinator grace > `1.5 s` target local read lease), Leader-election grace seeding,
//! and quorum-verified linearizable heartbeats & topology reads (`P0-4`, `P1-2`).

pub mod fault_state;
pub mod fsm;
pub mod types;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use openraft::{BasicNode, Raft};
use parking_lot::{Mutex, RwLock};
use zulufs_common::{
    BeginTailLearnerSyncReq, ChainEpoch, ChunkVersion, CompleteProbationReq, CompleteProbationResp,
    DecommissionTargetReq, DetachTailLearnerReq, DetachTailLearnerResp, GetAllocViewReq,
    GetAllocViewResp, GetChainTableResp, HomeShardId, PlacementGetShardMapResp,
    PlacementRegisterShardReq, PromoteTailLearnerReq, RegisterTargetReq, RegisterTargetResp,
    ReportFatalIoReq, ReportFatalIoResp, ReportHealthAndWitnessReq, ReportHealthAndWitnessResp,
    Result, RpcOpCode, TargetHeartbeatReq, TargetHeartbeatResp, TargetId, TargetState,
    TryPivotRebuildReq, TryPivotRebuildResp, WIRE_FLAG_MUTATING, WireFrameHeader, ZulufsError,
};
use zulufs_transport::{DualModeTransport, EndpointAddr};

pub use fault_state::{
    ChainMemberStage, FaultConfig, FaultTrackerState, decay_penalty, deterministic_stagger_ms,
    is_active_serving_state, is_fatal_media_errno, ms_until_reuse,
};
pub use fsm::PlacementFsm;
pub use types::{PlacementCmd, PlacementConfig, PlacementState};

use crate::raft_adaptor::{MetaRaftRequest, MetaRaftResponse, MetaTypeConfig, PLACEMENT_GROUP_ID};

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
}

impl LeaderTargetLeases {
    fn new() -> Self {
        Self {
            epoch_origin: Instant::now(),
            seeded_term: 0,
            expiries_ms: HashMap::new(),
            worker_tickets: HashMap::new(),
        }
    }

    fn now_mono_ms(&self) -> u64 {
        self.epoch_origin.elapsed().as_millis() as u64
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

/// High-level `PlacementGroup` (`gid = 0`) Raft service.
pub struct PlacementService {
    raft: Raft<MetaTypeConfig>,
    fsm: Arc<PlacementFsm>,
    leases: Mutex<LeaderTargetLeases>,
    /// Serializes `target_heartbeat` lease renewals against `sweep_expired_targets_once` fencing
    /// so an ACK can never race an in-flight `FenceExpiredTargets` Raft entry (`ADR-0012`).
    lease_op_lock: tokio::sync::Mutex<()>,
    host_placement: bool,
    transport: Option<Arc<DualModeTransport>>,
    remote_seeds: RwLock<Vec<EndpointAddr>>,
    remote_seed_cursor: AtomicUsize,
    remote_leader_hint: RwLock<Option<EndpointAddr>>,
    cached_remote_shard_routes: RwLock<CachedShardRoutes>,
}

impl PlacementService {
    pub fn new(raft: Raft<MetaTypeConfig>, fsm: Arc<PlacementFsm>) -> Arc<Self> {
        Self::with_cluster_routing(raft, fsm, None, true, Vec::new())
    }

    pub fn with_cluster_routing(
        raft: Raft<MetaTypeConfig>,
        fsm: Arc<PlacementFsm>,
        transport: Option<Arc<DualModeTransport>>,
        host_placement: bool,
        remote_seeds: Vec<EndpointAddr>,
    ) -> Arc<Self> {
        Arc::new(Self {
            raft,
            fsm,
            leases: Mutex::new(LeaderTargetLeases::new()),
            lease_op_lock: tokio::sync::Mutex::new(()),
            host_placement,
            transport,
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

    /// Returns the currently known PlacementGroup Leader network endpoint, if elected.
    pub fn is_leader(&self) -> bool {
        if !self.host_placement {
            return false;
        }
        let metrics = self.raft.metrics();
        let m = metrics.borrow();
        m.running_state.is_ok() && m.current_leader == Some(m.id)
    }

    pub fn leader_endpoint(&self) -> Option<zulufs_transport::EndpointAddr> {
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
            .map(|n: &BasicNode| zulufs_transport::EndpointAddr::from(n.addr.as_str()))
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

    fn not_leader_err(&self) -> ZulufsError {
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
        if let Some(ref transport) = self.transport {
            let mut queue = self.placement_rpc_candidates();
            let mut tried: Vec<EndpointAddr> = Vec::with_capacity(queue.len() + 2);
            let mut idx = 0usize;
            while idx < queue.len() {
                let ep = queue[idx].clone();
                idx += 1;
                if tried.contains(&ep) {
                    continue;
                }
                tried.push(ep.clone());
                let hdr = WireFrameHeader::new(
                    RpcOpCode::PlacementGetShardMap as u16,
                    0,
                    transport.tcp().next_request_id(),
                    ChainEpoch(0),
                    ChunkVersion::ZERO,
                    0,
                    0,
                );
                match transport.call_rpc(&ep, hdr, Bytes::new()).await {
                    Ok(bytes) => {
                        self.observe_remote_leader(ep.as_str());
                        if let Ok(resp) =
                            zulufs_common::decode_compact::<PlacementGetShardMapResp>(&bytes)
                        {
                            *self.cached_remote_shard_routes.write() =
                                (Some(Instant::now()), resp.shard_routes);
                        }
                        return ZulufsError::NotLeader {
                            group_id: PLACEMENT_GROUP_ID,
                            leader_id: None,
                            leader_addr: Some(ep.as_str().to_owned()),
                        };
                    }
                    Err(ZulufsError::NotLeader {
                        leader_addr: Some(addr),
                        ..
                    }) => {
                        let hinted = EndpointAddr::from(addr.as_str());
                        if hinted != ep && !tried.contains(&hinted) {
                            // Probe the hinted leader directly before returning it so a follower's
                            // stale pre-heartbeat guess of a crashed leader never poisons callers!
                            if !queue[idx..].contains(&hinted) {
                                queue.insert(idx, hinted);
                            }
                        } else {
                            self.invalidate_remote_leader(&ep);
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
    /// a full `target_grace_ms` (`2.5 s`) window for all persisted active targets upon Leader term change.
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
        let mut leases = self.leases.lock();
        let now_ms = leases.now_mono_ms();
        if leases.seeded_term != term {
            leases.seeded_term = term;
            leases.expiries_ms.clear();
            for tid in self.fsm.active_target_ids() {
                leases.expiries_ms.insert(tid, now_ms.saturating_add(grace));
            }
        }
        Ok(now_ms)
    }

    async fn propose(&self, cmd: PlacementCmd) -> Result<Vec<u8>> {
        let payload = zulufs_common::encode_compact(&cmd)?;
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

    pub async fn register_target(&self, req: RegisterTargetReq) -> Result<RegisterTargetResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let target_id = req.target_id;
        let boot_instance_id = req.boot_instance_id;
        // Verify leadership and properly clear/re-seed all active target leases on term change
        // BEFORE registering so stale expired timestamps from an earlier term are wiped cleanly!
        let _ = self.ensure_linearizable_leader().await?;
        let raw = self.propose(PlacementCmd::RegisterTarget(req)).await?;
        let grace = self.fsm.config().target_grace_ms;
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
            let now_ms = leases.now_mono_ms();
            let new_exp = now_ms.saturating_add(grace);
            let entry = leases.expiries_ms.entry(target_id).or_insert(0);
            if new_exp > *entry {
                *entry = new_exp;
            }
        }
        zulufs_common::decode_compact(&raw)
    }

    /// Handles `TargetHeartbeat`: verifies linearizable leadership BEFORE inspecting local state,
    /// checks pinned-worker progress stall detection (`audit.md` Defect 6), serializes with expiry
    /// sweeps via `lease_op_lock`, and anchors `t_recv_leader_mono` before returning ACK (`ADR-0012`).
    pub async fn target_heartbeat(&self, req: TargetHeartbeatReq) -> Result<TargetHeartbeatResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let t_recv = self.ensure_linearizable_leader().await?;

        let (needs_write, allow_lease_renew) = {
            let st = self.fsm.snapshot_state();
            match st.chain_table.targets.get(&req.target_id) {
                None => {
                    return Err(ZulufsError::EntryNotFound(format!(
                        "unregistered StorageTarget {:?}",
                        req.target_id
                    )));
                }
                Some(info) => {
                    // A-P1-2: Reject delayed pre-reboot heartbeats strictly BEFORE recording
                    // `worker_progress_tickets` so stale packets can never wipe live stall counts!
                    if req.boot_instance_id < info.boot_instance_id {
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
                    let changed = recovering_transient
                        || info.boot_instance_id != req.boot_instance_id
                        || info.free_bytes != req.free_bytes
                        || info.capacity_bytes != req.total_bytes
                        || evicted_needs_soak_stamp;
                    let renew = info.state != TargetState::EvictedRebuilding;
                    (changed, renew)
                }
            }
        };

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

        let (chain_table, active_alloc_view_id) = if needs_write {
            let raw = self
                .propose(PlacementCmd::UpdateTargetCapacity {
                    target_id: req.target_id,
                    boot_instance_id: req.boot_instance_id,
                    free_bytes: req.free_bytes,
                    total_bytes: req.total_bytes,
                })
                .await?;
            let resp: GetChainTableResp = zulufs_common::decode_compact(&raw)?;
            (resp.chain_table, resp.active_alloc_view_id)
        } else {
            self.fsm.snapshot_chain_table()
        };

        let grace = self.fsm.config().target_grace_ms;
        if allow_lease_renew {
            let new_exp = t_recv.saturating_add(grace);
            let mut leases = self.leases.lock();
            let entry = leases.expiries_ms.entry(req.target_id).or_insert(0);
            if new_exp > *entry {
                *entry = new_exp;
            }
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
        let _op_guard = self.lease_op_lock.lock().await;
        let _ = self.ensure_linearizable_leader().await?;
        let raw = self
            .propose(PlacementCmd::ReportHealthAndWitness(req))
            .await?;
        let resp: ReportHealthAndWitnessResp = zulufs_common::decode_compact(&raw)?;
        self.prune_fenced_leases(&resp.chain_table);
        Ok(resp)
    }

    pub async fn report_fatal_io(&self, req: ReportFatalIoReq) -> Result<ReportFatalIoResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let _ = self.ensure_linearizable_leader().await?;
        let raw = self.propose(PlacementCmd::ReportFatalIo(req)).await?;
        let resp: ReportFatalIoResp = zulufs_common::decode_compact(&raw)?;
        self.prune_fenced_leases(&resp.chain_table);
        Ok(resp)
    }

    pub async fn try_pivot_rebuild(&self, req: TryPivotRebuildReq) -> Result<TryPivotRebuildResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let now_ms = self.ensure_linearizable_leader().await?;
        let orig_tid = req.original_target;
        let raw = self.propose(PlacementCmd::TryPivotRebuild(req)).await?;
        let resp: TryPivotRebuildResp = zulufs_common::decode_compact(&raw)?;
        if resp.pivoted {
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
        let _op_guard = self.lease_op_lock.lock().await;
        let _ = self.ensure_linearizable_leader().await?;
        let raw = self.propose(PlacementCmd::CompleteProbation(req)).await?;
        zulufs_common::decode_compact(&raw)
    }

    pub async fn detach_tail_learner(
        &self,
        req: DetachTailLearnerReq,
    ) -> Result<DetachTailLearnerResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let _ = self.ensure_linearizable_leader().await?;
        let raw = self.propose(PlacementCmd::DetachTailLearner(req)).await?;
        zulufs_common::decode_compact(&raw)
    }

    fn prune_fenced_leases(&self, ct: &zulufs_common::ChainTable) {
        let mut leases = self.leases.lock();
        leases.expiries_ms.retain(|tid, _| {
            ct.targets.get(tid).is_some_and(|t| {
                !matches!(
                    t.state,
                    TargetState::TransientSuspect | TargetState::EvictedRebuilding
                )
            })
        });
    }

    pub async fn get_chain_table(&self) -> Result<GetChainTableResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let (chain_table, active_alloc_view_id) = self.fsm.snapshot_chain_table();
        Ok(GetChainTableResp {
            chain_table,
            active_alloc_view_id,
        })
    }

    pub async fn get_alloc_view(&self, req: GetAllocViewReq) -> Result<GetAllocViewResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let alloc_view = self.fsm.get_alloc_view(req.alloc_view_id).ok_or_else(|| {
            ZulufsError::EntryNotFound(format!("AllocView {} not found", req.alloc_view_id))
        })?;
        Ok(GetAllocViewResp { alloc_view })
    }

    pub async fn begin_tail_learner_sync(
        &self,
        req: BeginTailLearnerSyncReq,
    ) -> Result<GetChainTableResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let _ = self.ensure_linearizable_leader().await?;
        let raw = self
            .propose(PlacementCmd::BeginTailLearnerSync(req))
            .await?;
        zulufs_common::decode_compact(&raw)
    }

    pub async fn promote_tail_learner(
        &self,
        req: PromoteTailLearnerReq,
    ) -> Result<GetChainTableResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let _ = self.ensure_linearizable_leader().await?;
        let raw = self.propose(PlacementCmd::PromoteTailLearner(req)).await?;
        zulufs_common::decode_compact(&raw)
    }

    pub async fn decommission_target(
        &self,
        req: DecommissionTargetReq,
    ) -> Result<GetChainTableResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let _ = self.ensure_linearizable_leader().await?;
        let tid = req.target_id;
        let raw = self.propose(PlacementCmd::DecommissionTarget(req)).await?;
        self.leases.lock().expiries_ms.remove(&tid);
        zulufs_common::decode_compact(&raw)
    }

    /// Registers a `NamespaceGroup` shard's Raft endpoints in `PlacementGroup`.
    pub async fn register_shard(
        &self,
        req: zulufs_common::PlacementRegisterShardReq,
    ) -> Result<zulufs_common::PlacementGetShardMapResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let raw = self.propose(PlacementCmd::RegisterShard(req)).await?;
        zulufs_common::decode_compact(&raw)
    }

    /// Returns the cluster-wide `NamespaceGroup` shard routing map.
    pub async fn get_shard_map(&self) -> Result<zulufs_common::PlacementGetShardMapResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let st = self.fsm.snapshot_state();
        Ok(zulufs_common::PlacementGetShardMapResp {
            shard_routes: st.shard_routes,
        })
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
                if self.host_placement && self.transport.is_none() && !local.is_empty() {
                    return local;
                }
            }
        }
        if let Some(ref transport) = self.transport {
            let payload = Bytes::new();
            for _attempt in 0..4u8 {
                let mut candidates = self.placement_rpc_candidates();
                if candidates.is_empty() {
                    break;
                }
                let mut idx = 0usize;
                while idx < candidates.len() {
                    let ep = candidates[idx].clone();
                    idx += 1;
                    let hdr = WireFrameHeader::new(
                        RpcOpCode::PlacementGetShardMap as u16,
                        0,
                        transport.tcp().next_request_id(),
                        ChainEpoch(0),
                        ChunkVersion::ZERO,
                        payload.len() as u32,
                        0,
                    );
                    match transport.call_rpc(&ep, hdr, payload.clone()).await {
                        Ok(bytes) => {
                            if let Ok(resp) =
                                zulufs_common::decode_compact::<PlacementGetShardMapResp>(&bytes)
                            {
                                self.observe_remote_leader(ep.as_str());
                                *self.cached_remote_shard_routes.write() =
                                    (Some(Instant::now()), resp.shard_routes.clone());
                                return resp.shard_routes;
                            }
                        }
                        Err(ZulufsError::NotLeader {
                            leader_addr: Some(addr),
                            ..
                        }) => {
                            let hinted = EndpointAddr::from(addr.as_str());
                            if hinted == ep {
                                self.invalidate_remote_leader(&ep);
                            } else {
                                self.observe_remote_leader(&addr);
                                if !candidates.contains(&hinted) {
                                    candidates.insert(idx, hinted);
                                }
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
    /// over RPC via `placement_rpc_candidates()`.
    pub async fn register_shard_anywhere(
        &self,
        req: PlacementRegisterShardReq,
        max_attempts: usize,
    ) -> Result<PlacementGetShardMapResp> {
        let payload = zulufs_common::encode_compact_bytes(&req)?;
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
            if let Some(ref transport) = self.transport {
                let mut candidates = self.placement_rpc_candidates();
                let mut idx = 0usize;
                while idx < candidates.len() {
                    let ep = candidates[idx].clone();
                    idx += 1;
                    let hdr = WireFrameHeader::new(
                        RpcOpCode::PlacementRegisterShard as u16,
                        WIRE_FLAG_MUTATING,
                        transport.tcp().next_request_id(),
                        ChainEpoch(0),
                        ChunkVersion::ZERO,
                        payload.len() as u32,
                        0,
                    );
                    match transport.call_rpc(&ep, hdr, payload.clone()).await {
                        Ok(bytes) => {
                            let resp: PlacementGetShardMapResp =
                                zulufs_common::decode_compact(&bytes)?;
                            self.observe_remote_leader(ep.as_str());
                            *self.cached_remote_shard_routes.write() =
                                (Some(Instant::now()), resp.shard_routes.clone());
                            return Ok(resp);
                        }
                        Err(ZulufsError::NotLeader {
                            leader_addr: Some(addr),
                            ..
                        }) => {
                            let hinted = EndpointAddr::from(addr.as_str());
                            if hinted == ep {
                                self.invalidate_remote_leader(&ep);
                                last_err = ZulufsError::NotLeader {
                                    group_id: PLACEMENT_GROUP_ID,
                                    leader_id: None,
                                    leader_addr: None,
                                };
                            } else {
                                self.observe_remote_leader(&addr);
                                if !candidates.contains(&hinted) {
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
        Ok(count)
    }
}
