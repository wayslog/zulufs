//! `PlacementGroup` (`gid = 0`) Raft service with Leader-local monotonic lease tracking
//! (`2.5 s` coordinator grace > `1.5 s` target local read lease), Leader-election grace seeding,
//! and quorum-verified linearizable heartbeats & topology reads (`P0-4`, `P1-2`).

pub mod autonomy;
pub mod fault_state;
pub mod fsm;
pub mod types;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use openraft::{BasicNode, Raft};
use parking_lot::Mutex;
use zulufs_common::{
    BeginTailLearnerSyncReq, CancelTargetDrainReq, CompleteProbationReq, CompleteProbationResp,
    DecommissionTargetReq, DetachTailLearnerReq, DetachTailLearnerResp, GetAllocViewReq,
    GetAllocViewResp, GetChainTableResp, GetClusterStatusResp, GetDrainStatusReq,
    PollHealingTasksReq, PollHealingTasksResp, PromoteTailLearnerReq, RegisterTargetReq,
    RegisterTargetResp, ReportFatalIoReq, ReportFatalIoResp, ReportHealthAndWitnessReq,
    ReportHealthAndWitnessResp, Result, StartTargetDrainReq, TargetDrainStatusResp,
    TargetHeartbeatReq, TargetHeartbeatResp, TargetId, TargetState, TryPivotRebuildReq,
    TryPivotRebuildResp, ZulufsError,
};

pub use autonomy::{
    ChainHealingPlan, KEY_PLACEMENT_EXT_STATE, PlacementExtState, TargetDrainRecord,
};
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

/// High-level `PlacementGroup` (`gid = 0`) Raft service.
pub struct PlacementService {
    raft: Raft<MetaTypeConfig>,
    fsm: Arc<PlacementFsm>,
    leases: Mutex<LeaderTargetLeases>,
    /// Serializes `target_heartbeat` lease renewals against `sweep_expired_targets_once` fencing
    /// so an ACK can never race an in-flight `FenceExpiredTargets` Raft entry (`ADR-0012`).
    lease_op_lock: tokio::sync::Mutex<()>,
}

impl PlacementService {
    pub fn new(raft: Raft<MetaTypeConfig>, fsm: Arc<PlacementFsm>) -> Arc<Self> {
        Arc::new(Self {
            raft,
            fsm,
            leases: Mutex::new(LeaderTargetLeases::new()),
            lease_op_lock: tokio::sync::Mutex::new(()),
        })
    }

    pub fn raft(&self) -> &Raft<MetaTypeConfig> {
        &self.raft
    }

    pub fn fsm(&self) -> &Arc<PlacementFsm> {
        &self.fsm
    }

    /// Returns the currently known PlacementGroup Leader network endpoint, if elected.
    pub fn is_leader(&self) -> bool {
        let metrics = self.raft.metrics();
        let m = metrics.borrow();
        m.current_leader == Some(m.id)
    }

    pub fn leader_endpoint(&self) -> Option<zulufs_transport::EndpointAddr> {
        let m = self.raft.metrics().borrow().clone();
        let lid = m.current_leader?;
        m.membership_config
            .membership()
            .get_node(&lid)
            .map(|n: &BasicNode| zulufs_transport::EndpointAddr::from(n.addr.as_str()))
    }

    fn not_leader_err(&self) -> ZulufsError {
        let m = self.raft.metrics().borrow().clone();
        let leader_id = m.current_leader;
        let leader_addr = leader_id.and_then(|lid| {
            m.membership_config
                .membership()
                .get_node(&lid)
                .map(|n: &BasicNode| n.addr.clone())
        });
        ZulufsError::NotLeader {
            group_id: PLACEMENT_GROUP_ID,
            leader_id,
            leader_addr,
        }
    }

    /// Verifies quorum linearizability (`openraft 0.9.26` `ensure_linearizable()`) and seeds
    /// a full `target_grace_ms` (`2.5 s`) window for all persisted active targets upon Leader term change.
    async fn ensure_linearizable_leader(&self) -> Result<u64> {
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
        let resp: RegisterTargetResp = zulufs_common::decode_compact(&raw)?;
        let grace = self.fsm.config().target_grace_ms;
        let allow_lease = resp.chain_table.targets.get(&target_id).is_some_and(|t| {
            !matches!(
                t.state,
                TargetState::TransientSuspect | TargetState::EvictedRebuilding
            )
        });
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
        let _op_guard = self.lease_op_lock.lock().await;
        let t_recv = self.ensure_linearizable_leader().await?;

        let needs_write = {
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
                    recovering_transient
                        || info.boot_instance_id != req.boot_instance_id
                        || info.free_bytes != req.free_bytes
                        || info.capacity_bytes != req.total_bytes
                        || evicted_needs_soak_stamp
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

        // Evaluate lease eligibility AFTER `UpdateTargetCapacity` commits so a restarted draining
        // target fenced to `EvictedRebuilding` never receives a renewed coordinator lease!
        let allow_lease_renew = chain_table.targets.get(&req.target_id).is_some_and(|t| {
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
    pub fn snapshot_shard_routes(
        &self,
    ) -> std::collections::BTreeMap<zulufs_common::HomeShardId, Vec<String>> {
        self.fsm.snapshot_state().shard_routes
    }

    /// Sweeps any `StorageTarget` whose Leader-anchored `2.5 s` coordinator grace window elapsed,
    /// and escalates `TransientSuspect` targets offline `>= evict_after_offline_ms` (`10 min`) to
    /// `EvictedRebuilding`.
    pub async fn sweep_expired_targets_once(&self) -> Result<usize> {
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
        let mut leases = self.leases.lock();
        for (&tid, info) in &ct.targets {
            if !matches!(
                info.state,
                TargetState::TransientSuspect | TargetState::EvictedRebuilding
            ) {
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
        let _op_guard = self.lease_op_lock.lock().await;
        let now_ms = self.ensure_linearizable_leader().await?;

        let needs_commit = if !req.progress_reports.is_empty()
            || !req.purged_chains.is_empty()
            || !req.delta_reports.is_empty()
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
        let raw = self.propose(PlacementCmd::PollHealingTasks(req)).await?;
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
        let _op_guard = self.lease_op_lock.lock().await;
        let _ = self.ensure_linearizable_leader().await?;
        let force = req.force;
        let tid = req.target_id;
        let raw = self.propose(PlacementCmd::StartTargetDrain(req)).await?;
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
        let _op_guard = self.lease_op_lock.lock().await;
        let now_ms = self.ensure_linearizable_leader().await?;
        let raw = self.propose(PlacementCmd::CancelTargetDrain(req)).await?;
        let resp: TargetDrainStatusResp = zulufs_common::decode_compact(&raw)?;
        let (ct, _) = self.fsm.snapshot_chain_table();
        self.prune_fenced_leases(&ct);
        self.seed_missing_leases_for_active_targets(&ct, now_ms);
        Ok(resp)
    }

    /// Queries linearizable `Target Drain` progress for `req.target_id`.
    pub async fn get_drain_status(&self, req: GetDrainStatusReq) -> Result<TargetDrainStatusResp> {
        let _ = self.ensure_linearizable_leader().await?;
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
        let _ = self.ensure_linearizable_leader().await?;
        let st = self.fsm.snapshot_state();
        Ok(autonomy::build_cluster_status_resp(
            &st,
            self.fsm.config(),
            now_wall_ms(),
        ))
    }
}
