//! `PlacementGroup` (`gid = 0`) Raft service with Leader-local monotonic lease tracking
//! (`2.5 s` coordinator grace > `1.5 s` target local read lease), Leader-election grace seeding,
//! and quorum-verified linearizable heartbeats & topology reads (`P0-4`, `P1-2`).

pub mod fsm;
pub mod types;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use openraft::{BasicNode, Raft};
use parking_lot::Mutex;
use zulufs_common::{
    BeginTailLearnerSyncReq, DecommissionTargetReq, GetAllocViewReq, GetAllocViewResp,
    GetChainTableResp, PromoteTailLearnerReq, RegisterTargetReq, RegisterTargetResp, Result,
    TargetHeartbeatReq, TargetHeartbeatResp, TargetId, ZulufsError,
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
}

impl LeaderTargetLeases {
    fn new() -> Self {
        Self {
            epoch_origin: Instant::now(),
            seeded_term: 0,
            expiries_ms: HashMap::new(),
        }
    }

    fn now_mono_ms(&self) -> u64 {
        self.epoch_origin.elapsed().as_millis() as u64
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
        let payload = serde_json::to_vec(&cmd).map_err(|e| ZulufsError::Codec(e.to_string()))?;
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
        // Verify leadership and properly clear/re-seed all active target leases on term change
        // BEFORE registering so stale expired timestamps from an earlier term are wiped cleanly!
        let _ = self.ensure_linearizable_leader().await?;
        let raw = self.propose(PlacementCmd::RegisterTarget(req)).await?;
        let grace = self.fsm.config().target_grace_ms;
        {
            let mut leases = self.leases.lock();
            let now_ms = leases.now_mono_ms();
            let new_exp = now_ms.saturating_add(grace);
            let entry = leases.expiries_ms.entry(target_id).or_insert(0);
            if new_exp > *entry {
                *entry = new_exp;
            }
        }
        serde_json::from_slice(&raw).map_err(|e| ZulufsError::Codec(e.to_string()))
    }

    /// Handles `TargetHeartbeat`: verifies linearizable leadership BEFORE inspecting local state,
    /// serializes with expiry sweeps via `lease_op_lock`, and anchors `t_recv_leader_mono` before
    /// returning ACK (`ADR-0012`).
    pub async fn target_heartbeat(&self, req: TargetHeartbeatReq) -> Result<TargetHeartbeatResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let t_recv = self.ensure_linearizable_leader().await?;
        let needs_write = {
            let (ct, _) = self.fsm.snapshot_chain_table();
            match ct.targets.get(&req.target_id) {
                None => {
                    return Err(ZulufsError::EntryNotFound(format!(
                        "unregistered StorageTarget {:?}",
                        req.target_id
                    )));
                }
                Some(info) => {
                    if info.state == zulufs_common::TargetState::EvictedRebuilding {
                        return Err(ZulufsError::TargetLeaseExpired {
                            target_id: req.target_id,
                        });
                    }
                    info.boot_instance_id != req.boot_instance_id
                        || info.free_bytes != req.free_bytes
                        || info.capacity_bytes != req.total_bytes
                        || info.state != zulufs_common::TargetState::HealthyActive
                }
            }
        };

        let (chain_table, active_alloc_view_id) = if needs_write {
            let raw = self
                .propose(PlacementCmd::UpdateTargetCapacity {
                    target_id: req.target_id,
                    boot_instance_id: req.boot_instance_id,
                    free_bytes: req.free_bytes,
                    total_bytes: req.total_bytes,
                })
                .await?;
            let resp: GetChainTableResp =
                serde_json::from_slice(&raw).map_err(|e| ZulufsError::Codec(e.to_string()))?;
            (resp.chain_table, resp.active_alloc_view_id)
        } else {
            self.fsm.snapshot_chain_table()
        };

        let grace = self.fsm.config().target_grace_ms;
        let new_exp = t_recv.saturating_add(grace);
        {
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
        })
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
        let raw = self
            .propose(PlacementCmd::BeginTailLearnerSync(req))
            .await?;
        serde_json::from_slice(&raw).map_err(|e| ZulufsError::Codec(e.to_string()))
    }

    pub async fn promote_tail_learner(
        &self,
        req: PromoteTailLearnerReq,
    ) -> Result<GetChainTableResp> {
        let raw = self.propose(PlacementCmd::PromoteTailLearner(req)).await?;
        serde_json::from_slice(&raw).map_err(|e| ZulufsError::Codec(e.to_string()))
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
        serde_json::from_slice(&raw).map_err(|e| ZulufsError::Codec(e.to_string()))
    }

    /// Sweeps any `StorageTarget` whose Leader-anchored `2.5 s` coordinator grace window elapsed.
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
        if expired.is_empty() {
            return Ok(0);
        }
        let count = expired.len();
        let _ = self
            .propose(PlacementCmd::FenceExpiredTargets {
                target_ids: expired.clone(),
            })
            .await?;
        let mut leases = self.leases.lock();
        for tid in expired {
            leases.expiries_ms.remove(&tid);
        }
        Ok(count)
    }
}
