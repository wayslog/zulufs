//! Autonomous scale-out chain expansion, fault-driven spare rebuild assignment, `4-Gate` pivot
//! evaluation, non-destructive `Target Drain`, and cluster status aggregation for `PlacementGroup`.
//!
//! Persisted under an isolated key (`b"placement/ext_state"`) in `g0_state` using strictly
//! positional-codec-safe types (zero `#[serde(default)]` / `#[serde(flatten)]` /
//! `#[serde(skip_serializing_if)]`) so existing `ChainEntry` and `PlacementState` layouts remain
//! untouched across parallel branches.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use serde::{Deserialize, Serialize};
use zulufs_common::{
    AllocView, CancelTargetDrainReq, CapacityFailedHealReport, CatchUpDeltaReport,
    CatchUpProgressReport, ChainDrainProgress, ChainEntry, ChainEpoch, ChainId, ChainStatusSummary,
    GetClusterStatusResp, HealingTask, HomeShardId, HostId, PollHealingTasksReq,
    PollHealingTasksResp, RackId, Result, StartTargetDrainReq, TargetDrainPhase,
    TargetDrainStatusResp, TargetId, TargetInfo, TargetState, TargetStatusSummary,
    TryPivotRebuildReq, ZulufsError,
};

use crate::placement::fault_state::{
    ChainMemberStage, FaultConfig, check_min_in_ratio, is_active_serving_state,
};
use crate::placement::types::{PlacementConfig, PlacementState};

/// RocksDB key in `g0_state` storing [`PlacementExtState`].
pub const KEY_PLACEMENT_EXT_STATE: &[u8] = b"placement/ext_state";

/// Active per-chain healing assignment coordinated by `PlacementGroup`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainHealingPlan {
    pub chain_id: ChainId,
    pub learner_target: TargetId,
    pub replace_member: TargetId,
    pub evicted_original: Option<TargetId>,
    pub progress_pct: u8,
    pub remaining_bytes: u64,
    /// Estimated `4a` catch-up byte delta on `evicted_original` (`None` until probed).
    pub original_delta_bytes: Option<u64>,
}

/// Persisted planned-drain record for a `Storage Target`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetDrainRecord {
    pub target_id: TargetId,
    pub phase: TargetDrainPhase,
    pub total_initial_chains: u32,
    /// Initial chains being evacuated so a draining target fenced/restarted mid-drain never marks
    /// `Completed` before replacement replicas finish rebuilding back to `RF`.
    pub draining_chains: Vec<ChainId>,
}

/// Persisted operator-enrolled or first-admission-pinned identity for a `Storage Target`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnrolledTargetIdentity {
    pub target_id: TargetId,
    pub host_id: HostId,
    pub rack_id: RackId,
    pub endpoint: String,
    /// When `true`, `(host_id, rack_id, endpoint)` was explicitly enrolled by an operator and
    /// `endpoint` must match verbatim; when `false`, `(host_id, rack_id, endpoint_host_part)` was
    /// pinned upon authenticated initial admission.
    pub operator_locked: bool,
}

/// Persisted per-chain read-retirement fence ensuring a live retiring replica has stopped serving
/// `Read-Any` reads (`StorageFenceChainRead` ACK or `target_grace_ms` lease-expiry barrier) before
/// `PromoteTailLearner` opens the promoted `ChainEpoch` for writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainRetirementFence {
    pub chain_id: ChainId,
    pub target_id: TargetId,
    pub boot_instance_id: u64,
    pub fenced_up_to_epoch: ChainEpoch,
    pub revoke_target_lease: bool,
    pub withhold_lease: bool,
    pub confirmed: bool,
    pub initiated_ts_ms: u64,
}

/// Maximum cluster-wide or leader-local single-use nonces reserved exclusively for
/// privileged `OperatorAdmin`, `BreakGlassAdmin`, and `ClusterNode` control RPCs.
pub const MAX_ADMIN_CONSUMED_AUTH_NONCES: usize = 16_384;
/// Maximum cluster-wide Raft-persisted nonces per `TargetId` (~3-4 mutating RPCs/s * 330 s = ~1,320).
pub const MAX_RAFT_NONCES_PER_TARGET: usize = 4_096;
/// Maximum leader-local nonces per `TargetId` (~7 fast-path RPCs/s * 330 s = ~2,310).
pub const MAX_LOCAL_NONCES_PER_TARGET: usize = 8_192;
/// Extra 30 s retention margin beyond `ts_ms + DEFAULT_AUTH_MAX_SKEW_MS` for minor cross-node drift.
pub const AUTH_NONCE_CLOCK_MARGIN_MS: u64 = 30_000;

/// Extended `PlacementGroup` orchestration state persisted under [`KEY_PLACEMENT_EXT_STATE`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacementExtState {
    /// Active per-chain healing plans (`chain_id.0 -> plan`).
    pub healing_plans: BTreeMap<u32, ChainHealingPlan>,
    /// Planned target drains (`target_id.0 -> record`).
    pub drains: BTreeMap<u32, TargetDrainRecord>,
    /// Pending retired-chain slot purges (`target_id.0 -> (chain_id.0 -> min_safe_table_epoch)`).
    pub pending_purges: BTreeMap<u32, BTreeMap<u32, u64>>,
    /// Evicted former members per chain awaiting spare rebuild (`chain_id.0 -> Vec<TargetId>`).
    pub evicted_missing: BTreeMap<u32, Vec<TargetId>>,
    /// Operator-enrolled or admission-pinned target identities (`target_id.0 -> identity`).
    pub enrolled_targets: BTreeMap<u32, EnrolledTargetIdentity>,
    /// Per-chain read-retirement barriers (`chain_id.0 -> fence`).
    pub fenced_retiring_members: BTreeMap<u32, ChainRetirementFence>,
    /// Measured or reported byte requirement hints per chain (`chain_id.0 -> bytes`).
    pub chain_rebuild_bytes_hint: BTreeMap<u32, u64>,
    /// Learners that failed catch-up on `chain_id` due to `ENOSPC` (`chain_id.0 -> (target_id.0 -> free_bytes_at_failure)`).
    pub capacity_rejected_learners: BTreeMap<u32, BTreeMap<u32, u64>>,
}

impl PlacementExtState {
    #[inline]
    pub fn drain_phase(&self, target_id: TargetId) -> TargetDrainPhase {
        self.drains
            .get(&target_id.0)
            .map_or(TargetDrainPhase::NotDraining, |r| r.phase)
    }

    #[inline]
    pub fn is_draining(&self, target_id: TargetId) -> bool {
        self.drain_phase(target_id) == TargetDrainPhase::Draining
    }

    /// Returns `true` when `target_id` is either actively `Draining` or has `Completed` an
    /// administrative drain (excluding it from automatic pivots, re-joins, and new assignments
    /// unless explicitly un-drained).
    #[inline]
    pub fn is_draining_or_drained(&self, target_id: TargetId) -> bool {
        self.drain_phase(target_id) != TargetDrainPhase::NotDraining
    }

    /// Verifies that `info` matches its pinned/enrolled `(target_id, host_id, rack_id, endpoint)`
    /// record before admitting it into automatic chain expansion (`maybe_expand_chains`).
    pub fn is_target_identity_enrolled(
        &self,
        info: &TargetInfo,
        require_operator_locked: bool,
    ) -> bool {
        let Some(id_rec) = self.enrolled_targets.get(&info.target_id.0) else {
            return false;
        };
        if require_operator_locked && !id_rec.operator_locked {
            return false;
        }
        if id_rec.host_id != info.host_id || id_rec.rack_id != info.rack_id {
            return false;
        }
        if id_rec.operator_locked {
            id_rec.endpoint == info.endpoint
        } else {
            zulufs_common::endpoint_host_part(&id_rec.endpoint)
                == zulufs_common::endpoint_host_part(&info.endpoint)
        }
    }

    /// Returns `true` if `target_id` currently has a retirement barrier requiring target-wide
    /// lease renewal withholding (`f.withhold_lease`), including after `confirmed = true` until
    /// `PromoteTailLearner` commits and removes the record (or detach/eviction clears it).
    pub fn has_lease_withholding_retirement(&self, target_id: TargetId) -> bool {
        self.fenced_retiring_members
            .values()
            .any(|f| f.target_id == target_id && f.withhold_lease)
    }

    /// Verifies whether `target_id` at `boot_instance_id` has an active quorum-committed retirement
    /// fence on `chain_id` at exact `chain_epoch`, returning `Some((fenced_up_to_epoch, revoke_target_lease))`.
    pub fn verify_pending_retirement_fence(
        &self,
        chain_id: ChainId,
        target_id: TargetId,
        boot_instance_id: u64,
        chain_epoch: ChainEpoch,
    ) -> Option<(ChainEpoch, bool)> {
        let f = self.fenced_retiring_members.get(&chain_id.0)?;
        if f.target_id == target_id
            && f.boot_instance_id == boot_instance_id
            && f.fenced_up_to_epoch == chain_epoch
        {
            Some((f.fenced_up_to_epoch, f.revoke_target_lease))
        } else {
            None
        }
    }

    /// Returns `true` when `target_id` at `boot_instance_id` has a confirmed read-retirement fence
    /// on `chain_id` covering `>= chain_epoch`.
    pub fn is_retirement_fence_confirmed(
        &self,
        chain_id: ChainId,
        target_id: TargetId,
        boot_instance_id: u64,
        chain_epoch: ChainEpoch,
    ) -> bool {
        self.fenced_retiring_members
            .get(&chain_id.0)
            .is_some_and(|f| {
                f.confirmed
                    && f.target_id == target_id
                    && f.boot_instance_id == boot_instance_id
                    && f.fenced_up_to_epoch >= chain_epoch
            })
    }

    /// Returns `true` when `learner` is actively replacing a `Draining` member on a full `RF` chain.
    pub fn is_authorized_drain_replacement(
        &self,
        chain_id: ChainId,
        learner: TargetId,
        current_members: &[TargetId],
    ) -> bool {
        self.healing_plans.get(&chain_id.0).is_some_and(|plan| {
            plan.learner_target == learner
                && current_members.contains(&plan.replace_member)
                && self.is_draining(plan.replace_member)
        })
    }

    /// Records that `evicted_target` was permanently evicted from `chain_id`.
    pub fn record_evicted_from_chain(&mut self, chain_id: ChainId, evicted_target: TargetId) {
        let list = self.evicted_missing.entry(chain_id.0).or_default();
        if !list.contains(&evicted_target) {
            list.push(evicted_target);
        }
    }

    /// Queues a retired-chain purge task for `target_id` once `chain_id` reaches full `RF` health.
    pub fn queue_pending_purge(
        &mut self,
        target_id: TargetId,
        chain_id: ChainId,
        min_safe_table_epoch: u64,
    ) {
        let entry = self
            .pending_purges
            .entry(target_id.0)
            .or_default()
            .entry(chain_id.0)
            .or_insert(min_safe_table_epoch);
        *entry = (*entry).max(min_safe_table_epoch);
    }

    /// Returns `true` if `(target_id, chain_id)` has a queued retired-chain purge.
    #[inline]
    pub fn has_pending_purge(&self, target_id: TargetId, chain_id: ChainId) -> bool {
        self.pending_purges
            .get(&target_id.0)
            .is_some_and(|m| m.contains_key(&chain_id.0))
    }

    /// Clears any queued retired-chain purge for `(target_id, chain_id)` when `target_id` is
    /// freshly assigned to heal `chain_id`.
    pub fn clear_pending_purge(&mut self, target_id: TargetId, chain_id: ChainId) {
        if let Some(m) = self.pending_purges.get_mut(&target_id.0) {
            m.remove(&chain_id.0);
            if m.is_empty() {
                self.pending_purges.remove(&target_id.0);
            }
        }
    }

    /// Invalidates cached `original_delta_bytes` estimates whenever `target_id` reboots with a new
    /// `boot_instance_id` (e.g. physical drive swap), forcing a fresh `Tail` digest diff.
    pub fn invalidate_original_delta_estimates(&mut self, target_id: TargetId) {
        for plan in self.healing_plans.values_mut() {
            if plan.evicted_original == Some(target_id) {
                plan.original_delta_bytes = None;
            }
        }
    }
}

fn count_active_members(st: &PlacementState, chain: &ChainEntry) -> usize {
    chain
        .members
        .iter()
        .filter(|m| {
            st.chain_table
                .targets
                .get(m)
                .is_some_and(|t| is_active_serving_state(t.state))
        })
        .count()
}

fn chain_free_weight(st: &PlacementState, chain: &ChainEntry) -> u64 {
    let min_free = chain
        .members
        .iter()
        .filter_map(|tid| st.chain_table.targets.get(tid))
        .filter(|t| is_active_serving_state(t.state))
        .map(|t| t.free_bytes)
        .min()
        .unwrap_or(1);
    min_free.max(1)
}

/// Mints a new content-immutable [`AllocView`] steering new allocations away from `0`-active-member
/// chains and chains containing `Draining` targets (falling back cleanly if all chains are draining).
pub fn mint_alloc_view_drain_aware(
    st: &mut PlacementState,
    proposed_ts_ms: u64,
) -> Result<Option<AllocView>> {
    if st.chain_table.chains.is_empty() {
        return Ok(None);
    }
    let mut non_draining_weighted: Vec<(ChainId, u64)> = Vec::new();
    let mut fallback_weighted: Vec<(ChainId, u64)> = Vec::new();

    for c in st.chain_table.chains.values() {
        let active_cnt = count_active_members(st, c);
        if active_cnt == 0 {
            continue;
        }
        let w = chain_free_weight(st, c);
        fallback_weighted.push((c.chain_id, w));
        let touches_draining = c.members.iter().any(|&tid| st.ext.is_draining(tid));
        if !touches_draining && !c.read_only_degraded {
            non_draining_weighted.push((c.chain_id, w));
        }
    }

    let chosen = if !non_draining_weighted.is_empty() {
        non_draining_weighted
    } else if !fallback_weighted.is_empty() {
        fallback_weighted
    } else {
        st.chain_table
            .chains
            .values()
            .map(|c| (c.chain_id, 1u64))
            .collect()
    };

    let next_id = st.active_alloc_view_id.saturating_add(1);
    let view = AllocView::build_weighted(next_id, &chosen)?;
    st.active_alloc_view_id = next_id;
    st.chain_table.active_alloc_view_id = next_id;
    st.last_alloc_view_mint_ts_ms = proposed_ts_ms;
    st.alloc_views.insert(next_id, view.clone());
    Ok(Some(view))
}

/// Computes total chain participation count (active member + `tail_learner` + planned learner) per target.
fn compute_target_chain_loads(st: &PlacementState) -> BTreeMap<TargetId, usize> {
    let mut loads: BTreeMap<TargetId, usize> = st
        .chain_table
        .targets
        .keys()
        .map(|&tid| (tid, 0usize))
        .collect();
    for c in st.chain_table.chains.values() {
        for &m in &c.members {
            *loads.entry(m).or_insert(0) += 1;
        }
        if let Some(l) = c.tail_learner {
            *loads.entry(l).or_insert(0) += 1;
        }
    }
    for plan in st.ext.healing_plans.values() {
        let already_counted = st.chain_table.chains.get(&plan.chain_id).is_some_and(|c| {
            c.members.contains(&plan.learner_target) || c.tail_learner == Some(plan.learner_target)
        });
        if !already_counted {
            *loads.entry(plan.learner_target).or_insert(0) += 1;
        }
    }
    loads
}

/// Incrementally appends balanced distinct-`HostId` (and rack-preferring) permanent virtual
/// `ChainId`s whenever new `HealthyActive` non-draining targets lack `chains_per_target` Head chains.
///
/// Only targets with bound/enrolled `(target_id, host_id, rack_id, endpoint)` identities are
/// eligible for chain formation and expansion.
pub fn maybe_expand_chains(st: &mut PlacementState, cfg: PlacementConfig) -> Result<bool> {
    let rf = cfg.replication_factor.max(1);
    let target_head_chains = cfg.chains_per_target.max(1);

    let healthy_non_draining: Vec<TargetInfo> = st
        .chain_table
        .targets
        .values()
        .filter(|t| {
            t.state == TargetState::HealthyActive
                && !st.ext.is_draining_or_drained(t.target_id)
                && st
                    .ext
                    .is_target_identity_enrolled(t, cfg.require_target_enrollment)
        })
        .cloned()
        .collect();

    let distinct_hosts: BTreeSet<HostId> = healthy_non_draining.iter().map(|t| t.host_id).collect();
    if distinct_hosts.len() < rf {
        return Ok(false);
    }

    let mut created_any = false;

    // Bootstrap path: preserve deterministic rotational host-slot pairing on a brand-new cluster.
    if st.chain_table.chains.is_empty() {
        let mut by_host: BTreeMap<u32, Vec<TargetId>> = BTreeMap::new();
        for info in &healthy_non_draining {
            by_host
                .entry(info.host_id.0)
                .or_default()
                .push(info.target_id);
        }
        let host_drives: Vec<Vec<TargetId>> = by_host.into_values().collect();
        let max_drives_per_host = host_drives.iter().map(Vec::len).max().unwrap_or(1);
        let num_hosts = host_drives.len();
        for _round in 0..target_head_chains {
            for drive_slot in 0..max_drives_per_host {
                for rot in 0..num_hosts {
                    let mut members = Vec::with_capacity(rf);
                    let mut used_hosts = HashSet::new();
                    for offset in 0..rf {
                        let drives = &host_drives[(rot + offset) % num_hosts];
                        let tid = drives[drive_slot % drives.len()];
                        let host = st.chain_table.targets[&tid].host_id;
                        if used_hosts.insert(host) {
                            members.push(tid);
                        }
                    }
                    append_new_chain(st, members)?;
                    created_any = true;
                }
            }
        }
        return Ok(created_any);
    }

    if !cfg.auto_expand_chains {
        return Ok(false);
    }

    // Incremental scale-out path: cap total permanent virtual chains strictly at
    // `healthy_non_draining.len() * chains_per_target` so target bounces (where a former Head
    // recovers at the Tail position) never inflate chain count, while newly added drives (`load == 0`)
    // are immediately selected to lead the new scale-out chains!
    let desired_total_chains = healthy_non_draining
        .len()
        .saturating_mul(target_head_chains);
    if st.chain_table.chains.len() >= desired_total_chains {
        return Ok(false);
    }
    let to_create = desired_total_chains - st.chain_table.chains.len();

    let mut head_counts: BTreeMap<TargetId, usize> = healthy_non_draining
        .iter()
        .map(|t| (t.target_id, 0usize))
        .collect();
    for c in st.chain_table.chains.values() {
        if let Some(h) = c.head()
            && let Some(cnt) = head_counts.get_mut(&h)
        {
            *cnt += 1;
        }
    }

    let mut loads = compute_target_chain_loads(st);

    for _ in 0..to_create {
        let Some(head_info) = healthy_non_draining
            .iter()
            .min_by(|a, b| {
                let a_load = loads.get(&a.target_id).copied().unwrap_or(0);
                let b_load = loads.get(&b.target_id).copied().unwrap_or(0);
                let a_heads = head_counts.get(&a.target_id).copied().unwrap_or(0);
                let b_heads = head_counts.get(&b.target_id).copied().unwrap_or(0);
                a_load
                    .cmp(&b_load)
                    .then_with(|| a_heads.cmp(&b_heads))
                    .then_with(|| b.free_bytes.cmp(&a.free_bytes))
                    .then_with(|| a.target_id.cmp(&b.target_id))
            })
            .cloned()
        else {
            break;
        };

        let mut members = Vec::with_capacity(rf);
        let mut used_hosts = HashSet::with_capacity(rf);
        let mut used_racks = HashSet::with_capacity(rf);
        members.push(head_info.target_id);
        used_hosts.insert(head_info.host_id);
        used_racks.insert(head_info.rack_id);

        for _slot in 1..rf {
            let best = healthy_non_draining
                .iter()
                .filter(|cand| !used_hosts.contains(&cand.host_id))
                .min_by(|a, b| {
                    let a_diff_rack = !used_racks.contains(&a.rack_id);
                    let b_diff_rack = !used_racks.contains(&b.rack_id);
                    let a_load = loads.get(&a.target_id).copied().unwrap_or(0);
                    let b_load = loads.get(&b.target_id).copied().unwrap_or(0);
                    b_diff_rack
                        .cmp(&a_diff_rack)
                        .then_with(|| a_load.cmp(&b_load))
                        .then_with(|| b.free_bytes.cmp(&a.free_bytes))
                        .then_with(|| a.target_id.cmp(&b.target_id))
                });
            let Some(peer) = best else {
                break;
            };
            members.push(peer.target_id);
            used_hosts.insert(peer.host_id);
            used_racks.insert(peer.rack_id);
        }

        if members.len() == rf {
            for &m in &members {
                *loads.entry(m).or_insert(0) += 1;
            }
            *head_counts.entry(head_info.target_id).or_insert(0) += 1;
            append_new_chain(st, members)?;
            created_any = true;
        } else {
            break;
        }
    }

    Ok(created_any)
}

fn append_new_chain(st: &mut PlacementState, members: Vec<TargetId>) -> Result<ChainId> {
    let cid = ChainId(st.next_chain_id);
    st.next_chain_id = st.next_chain_id.saturating_add(1);
    let entry = ChainEntry {
        chain_id: cid,
        chain_epoch: ChainEpoch(1),
        last_serving: members.clone(),
        members: members.clone(),
        tail_learner: None,
        read_only_degraded: false,
    };
    entry.validate_distinct_hosts(&st.chain_table.targets)?;
    st.chain_table.chains.insert(cid, entry);
    st.chain_serving_since.insert(cid.0, 1);
    for tid in members {
        st.fault
            .set_chain_stage(cid, tid, ChainMemberStage::Serving);
    }
    Ok(cid)
}

/// Clamps learner-reported rebuild/remaining byte hints to the largest `used_bytes`
/// (`capacity_bytes.saturating_sub(free_bytes)`) among active serving members of `chain`
/// (falling back to all `chain.members` if no active serving member has `used > 0`) so a
/// compromised or buggy assigned learner cannot poison capacity scheduling with unbounded values.
fn cap_chain_rebuild_hint(st: &PlacementState, chain: &ChainEntry, reported: u64) -> u64 {
    if reported == 0 || reported == u64::MAX {
        return 0;
    }
    let active_max_used = chain
        .members
        .iter()
        .filter_map(|m| st.chain_table.targets.get(m))
        .filter(|t| is_active_serving_state(t.state))
        .map(|t| t.capacity_bytes.saturating_sub(t.free_bytes))
        .max();
    let max_used = active_max_used
        .filter(|&u| u > 0)
        .or_else(|| {
            chain
                .members
                .iter()
                .filter_map(|m| st.chain_table.targets.get(m))
                .map(|t| t.capacity_bytes.saturating_sub(t.free_bytes))
                .max()
        })
        .unwrap_or(0);
    if max_used == 0 {
        0
    } else {
        reported.min(max_used)
    }
}

/// Clamps learner-reported `plan.remaining_bytes` (preserving `u64::MAX` sentinel) to the largest
/// `capacity_bytes` among active serving members of `chain` (falling back to all `chain.members`)
/// so a rogue learner cannot overflow `compute_reserved_rebuild_bytes`.
fn cap_chain_member_capacity(st: &PlacementState, chain: &ChainEntry, reported: u64) -> u64 {
    if reported == u64::MAX {
        return u64::MAX;
    }
    let active_max_cap = chain
        .members
        .iter()
        .filter_map(|m| st.chain_table.targets.get(m))
        .filter(|t| is_active_serving_state(t.state))
        .map(|t| t.capacity_bytes)
        .max();
    let max_cap = active_max_cap
        .filter(|&c| c > 0)
        .or_else(|| {
            chain
                .members
                .iter()
                .filter_map(|m| st.chain_table.targets.get(m))
                .map(|t| t.capacity_bytes)
                .max()
        })
        .unwrap_or(0);
    if max_cap == 0 {
        0
    } else {
        reported.min(max_cap)
    }
}

/// Recomputes `target_id`'s global state after a per-chain recovery stage is removed, clearing
/// `ProbationCatchUp` / `TailSyncing` to `HealthyActive` (or downgrading `TailSyncing` to
/// `ProbationCatchUp` when only `CatchUp4a` stages remain) and bumping `table_epoch` on change.
fn clear_probation_if_no_stages(st: &mut PlacementState, target_id: TargetId) {
    let any_stage = st
        .fault
        .chain_stages
        .values()
        .any(|m| m.contains_key(&target_id.0));
    if let Some(tinfo) = st.chain_table.targets.get_mut(&target_id)
        && matches!(
            tinfo.state,
            TargetState::ProbationCatchUp | TargetState::TailSyncing
        )
    {
        let next = if any_stage {
            st.fault
                .compute_global_recovery_state(target_id, TargetState::ProbationCatchUp)
        } else {
            TargetState::HealthyActive
        };
        if tinfo.state != next {
            tinfo.state = next;
            st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
        }
    }
}

/// Estimates `(min_required_bytes, upper_bound_bytes)` needed on a replacement learner to rebuild
/// `chain`. Prefers authoritative `chain_rebuild_bytes_hint` when available; otherwise derives
/// per-chain fair-share lower bound and full-member-used upper bound across active members.
pub fn estimate_chain_rebuild_bytes(st: &PlacementState, chain: &ChainEntry) -> (u64, u64) {
    if let Some(&hint) = st.ext.chain_rebuild_bytes_hint.get(&chain.chain_id.0) {
        let capped = cap_chain_rebuild_hint(st, chain, hint);
        if capped > 0 {
            return (capped, capped);
        }
    }

    let member_target_info = |t: &TargetInfo| {
        let used = t.capacity_bytes.saturating_sub(t.free_bytes);
        let member_chains = st
            .chain_table
            .chains
            .values()
            .filter(|c| c.members.contains(&t.target_id))
            .count()
            .max(1) as u64;
        let share = if used == 0 {
            0
        } else {
            (used / member_chains).max(1)
        };
        (share, used)
    };

    let mut min_share: Option<u64> = None;
    let mut min_used: Option<u64> = None;
    for &m in &chain.members {
        if let Some(t) = st.chain_table.targets.get(&m)
            && is_active_serving_state(t.state)
        {
            let (share, used) = member_target_info(t);
            min_share = Some(min_share.map_or(share, |cur| cur.min(share)));
            min_used = Some(min_used.map_or(used, |cur| cur.min(used)));
        }
    }
    if min_share.is_none() {
        for &m in &chain.members {
            if let Some(t) = st.chain_table.targets.get(&m) {
                let (share, used) = member_target_info(t);
                min_share = Some(min_share.map_or(share, |cur| cur.min(share)));
                min_used = Some(min_used.map_or(used, |cur| cur.min(used)));
            }
        }
    }

    let req_min = min_share.unwrap_or(0).max(1);
    let upper = min_used.unwrap_or(0).max(req_min);
    (req_min, upper)
}

/// Computes aggregate rebuild bytes already reserved per learner across active `healing_plans`.
fn compute_reserved_rebuild_bytes(st: &PlacementState) -> BTreeMap<TargetId, u64> {
    let mut reserved: BTreeMap<TargetId, u64> = BTreeMap::new();
    for plan in st.ext.healing_plans.values() {
        let Some(chain) = st.chain_table.chains.get(&plan.chain_id) else {
            continue;
        };
        if chain.members.contains(&plan.learner_target) {
            continue;
        }
        let rem = if plan.remaining_bytes != u64::MAX {
            plan.remaining_bytes
        } else {
            estimate_chain_rebuild_bytes(st, chain).0
        };
        let entry = reserved.entry(plan.learner_target).or_insert(0);
        *entry = entry.saturating_add(rem);
    }
    reserved
}

/// Checks whether `cand` has sufficient unreserved free bytes to rebuild `chain_id` and is not
/// suppressed by a prior `ENOSPC` failure at `>= cand.free_bytes`.
fn is_candidate_capacity_eligible(
    st: &PlacementState,
    chain_id: ChainId,
    cand: &TargetInfo,
    reserved_bytes: u64,
    min_required_bytes: u64,
) -> bool {
    let avail = cand.free_bytes.saturating_sub(reserved_bytes);
    if cand.free_bytes == 0 || avail < min_required_bytes.max(1) {
        return false;
    }
    if let Some(&failed_free) = st
        .ext
        .capacity_rejected_learners
        .get(&chain_id.0)
        .and_then(|m| m.get(&cand.target_id.0))
        && cand.free_bytes <= failed_free
    {
        return false;
    }
    true
}

/// Selects the best `HealthyActive` non-draining replacement target for `chain`, strictly excluding
/// all physical `HostId`s currently present in `chain.members` (and `chain.tail_learner`) as well
/// as targets lacking available rebuild capacity.
pub fn select_best_replacement_target(
    st: &PlacementState,
    chain: &ChainEntry,
    loads: &BTreeMap<TargetId, usize>,
) -> Option<TargetId> {
    let reserved = compute_reserved_rebuild_bytes(st);
    select_best_replacement_target_with_reservations(st, chain, loads, &reserved)
}

fn select_best_replacement_target_with_reservations(
    st: &PlacementState,
    chain: &ChainEntry,
    loads: &BTreeMap<TargetId, usize>,
    reserved: &BTreeMap<TargetId, u64>,
) -> Option<TargetId> {
    let mut forbidden_hosts: HashSet<HostId> = HashSet::with_capacity(chain.members.len() + 1);
    let mut current_racks: HashSet<RackId> = HashSet::with_capacity(chain.members.len() + 1);
    for tid in chain.members.iter().copied().chain(chain.tail_learner) {
        if let Some(t) = st.chain_table.targets.get(&tid) {
            forbidden_hosts.insert(t.host_id);
            current_racks.insert(t.rack_id);
        }
    }

    let (min_required, upper_bound) = estimate_chain_rebuild_bytes(st, chain);

    st.chain_table
        .targets
        .values()
        .filter(|cand| {
            let cand_res = reserved.get(&cand.target_id).copied().unwrap_or(0);
            cand.state == TargetState::HealthyActive
                && !st.ext.is_draining_or_drained(cand.target_id)
                && !chain.members.contains(&cand.target_id)
                && !forbidden_hosts.contains(&cand.host_id)
                && st.ext.is_target_identity_enrolled(cand, false)
                && is_candidate_capacity_eligible(st, chain.chain_id, cand, cand_res, min_required)
        })
        .min_by(|a, b| {
            let a_avail = a
                .free_bytes
                .saturating_sub(reserved.get(&a.target_id).copied().unwrap_or(0));
            let b_avail = b
                .free_bytes
                .saturating_sub(reserved.get(&b.target_id).copied().unwrap_or(0));
            let a_fits_upper = a_avail >= upper_bound;
            let b_fits_upper = b_avail >= upper_bound;
            let a_diff_rack = !current_racks.contains(&a.rack_id);
            let b_diff_rack = !current_racks.contains(&b.rack_id);
            let a_load = loads.get(&a.target_id).copied().unwrap_or(0);
            let b_load = loads.get(&b.target_id).copied().unwrap_or(0);
            b_fits_upper
                .cmp(&a_fits_upper)
                .then_with(|| b_diff_rack.cmp(&a_diff_rack))
                .then_with(|| a_load.cmp(&b_load))
                .then_with(|| b_avail.cmp(&a_avail))
                .then_with(|| a.target_id.cmp(&b.target_id))
        })
        .map(|t| t.target_id)
}

/// Returns the commissioned target map excluding drives that have finished a planned `Target Drain`
/// with zero remaining under-replicated chains, so planned hardware retirements never consume
/// unplanned `min_up_ratio` / `min_in_ratio` fault circuit-breaker budget.
pub fn active_fleet_targets(st: &PlacementState) -> BTreeMap<TargetId, TargetInfo> {
    st.chain_table
        .targets
        .iter()
        .filter(|&(&tid, _)| {
            let completed_clean_drain = st.ext.drain_phase(tid) == TargetDrainPhase::Completed
                && !st.ext.evicted_missing.values().any(|v| v.contains(&tid));
            !completed_clean_drain
        })
        .map(|(&tid, info)| (tid, info.clone()))
        .collect()
}

/// Starts a non-destructive `Target Drain` (or `--force` immediate eviction), validating preflight
/// distinct-host replacement availability and minting a zero-weight `AllocView`.
pub fn apply_start_target_drain(
    st: &mut PlacementState,
    cfg: PlacementConfig,
    req: StartTargetDrainReq,
    proposed_ts_ms: u64,
    force_evict_fn: impl FnOnce(&mut PlacementState, TargetId),
) -> Result<(TargetDrainStatusResp, Option<AllocView>)> {
    let target_info = st
        .chain_table
        .targets
        .get(&req.target_id)
        .ok_or_else(|| {
            ZulufsError::EntryNotFound(format!("StorageTarget {:?} not found", req.target_id))
        })?
        .clone();

    let rf = cfg.replication_factor.max(1);
    let cur_phase = st.ext.drain_phase(req.target_id);
    if cur_phase == TargetDrainPhase::Completed
        && target_info.state == TargetState::EvictedRebuilding
    {
        return Ok((build_drain_status_resp(st, rf, req.target_id), None));
    }
    if !req.force && cur_phase == TargetDrainPhase::Draining {
        let (_, minted) = reconcile_healing_and_drains_in_state(st, cfg, proposed_ts_ms);
        return Ok((build_drain_status_resp(st, rf, req.target_id), minted));
    }

    let member_chains: Vec<ChainId> = st
        .chain_table
        .chains
        .values()
        .filter(|c| c.members.contains(&req.target_id))
        .map(|c| c.chain_id)
        .collect();

    let mut bounced_member_chains: Vec<ChainId> = Vec::new();
    let mut retired_learner_chains: Vec<ChainId> = Vec::new();
    for (&cid, chain) in &st.chain_table.chains {
        if chain.members.contains(&req.target_id) {
            continue;
        }
        let plan_for_target = st
            .ext
            .healing_plans
            .get(&cid.0)
            .filter(|p| p.learner_target == req.target_id);
        let has_stage = st
            .fault
            .chain_stages
            .get(&cid.0)
            .is_some_and(|m| m.contains_key(&req.target_id.0));
        let is_tail_learner = chain.tail_learner == Some(req.target_id);
        let is_standby = st
            .fault
            .chain_pivots
            .get(&cid.0)
            .is_some_and(|pv| pv.standby_replacement == Some(req.target_id));

        if plan_for_target.is_some() || has_stage || is_tail_learner || is_standby {
            retired_learner_chains.push(cid);
            let other_missing_tracked = st.ext.evicted_missing.get(&cid.0).is_some_and(|v| {
                v.iter()
                    .any(|&t| t != req.target_id && !chain.members.contains(&t))
            }) || st.fault.chain_stages.get(&cid.0).is_some_and(|m| {
                m.keys().any(|&raw_t| {
                    let t = TargetId(raw_t);
                    t != req.target_id && !chain.members.contains(&t)
                })
            });
            let is_bounced_member = if let Some(plan) = plan_for_target {
                plan.replace_member == req.target_id && chain.members.len() < rf
            } else {
                has_stage
                    && !is_standby
                    && chain.members.len() < rf
                    && !st.ext.healing_plans.contains_key(&cid.0)
                    && !other_missing_tracked
            };
            if is_bounced_member {
                bounced_member_chains.push(cid);
            }
        }
    }

    let mut evacuating_chains = member_chains.clone();
    for &cid in &bounced_member_chains {
        if !evacuating_chains.contains(&cid) {
            evacuating_chains.push(cid);
        }
    }

    if req.force {
        if !check_min_in_ratio(&st.chain_table.targets, req.target_id, &cfg.fault)
            && st.chain_table.targets.len() > 3
        {
            // `--force` explicitly overrides normal preflight when requested by operator,
            // recording evicted_missing so replacements can still heal remaining replicas.
        }
        let prev_initial = st
            .ext
            .drains
            .get(&req.target_id.0)
            .map_or(0, |r| r.total_initial_chains);
        for &cid in &evacuating_chains {
            st.ext.record_evicted_from_chain(cid, req.target_id);
        }
        force_evict_fn(st, req.target_id);
        st.ext
            .healing_plans
            .retain(|_, p| p.learner_target != req.target_id);
        for stage_map in st.fault.chain_stages.values_mut() {
            stage_map.remove(&req.target_id.0);
        }
        for pv in st.fault.chain_pivots.values_mut() {
            if pv.standby_replacement == Some(req.target_id) {
                pv.standby_replacement = None;
            }
        }
        let min_safe_ep = st.chain_table.table_epoch;
        for &cid in member_chains.iter().chain(retired_learner_chains.iter()) {
            st.ext.queue_pending_purge(req.target_id, cid, min_safe_ep);
        }
        st.ext.drains.insert(
            req.target_id.0,
            TargetDrainRecord {
                target_id: req.target_id,
                phase: TargetDrainPhase::Completed,
                total_initial_chains: prev_initial.max(evacuating_chains.len() as u32),
                draining_chains: Vec::new(),
            },
        );
        let _ = reconcile_healing_and_drains_in_state(st, cfg, proposed_ts_ms);
        let minted = mint_alloc_view_drain_aware(st, proposed_ts_ms)?;
        return Ok((build_drain_status_resp(st, rf, req.target_id), minted));
    }

    // Preflight validation: before entering `Draining`, ensure every evacuating chain has at least
    // 1 other active replica AND an eligible distinct-host replacement target with sufficient
    // available rebuild capacity!
    let mut simulated_draining = st.ext.drains.clone();
    simulated_draining.insert(
        req.target_id.0,
        TargetDrainRecord {
            target_id: req.target_id,
            phase: TargetDrainPhase::Draining,
            total_initial_chains: evacuating_chains.len() as u32,
            draining_chains: evacuating_chains.clone(),
        },
    );
    let mut sim_reserved = compute_reserved_rebuild_bytes(st);
    let mut sim_loads = compute_target_chain_loads(st);

    for &cid in &evacuating_chains {
        let chain = &st.chain_table.chains[&cid];
        let other_active = chain
            .members
            .iter()
            .filter(|&&m| {
                m != req.target_id
                    && st
                        .chain_table
                        .targets
                        .get(&m)
                        .is_some_and(|t| is_active_serving_state(t.state))
            })
            .count();
        if cfg.replication_factor >= 2 && other_active == 0 {
            return Err(ZulufsError::InvalidArgument(format!(
                "preflight failed: draining {:?} on {:?} has 0 other active replicas; pass --force to override",
                req.target_id, cid
            )));
        }

        let mut forbidden_hosts: HashSet<HostId> = HashSet::new();
        let mut current_racks: HashSet<RackId> = HashSet::new();
        let active_4a_learner = st
            .ext
            .healing_plans
            .get(&cid.0)
            .map(|p| p.learner_target)
            .filter(|&tl| tl != req.target_id);
        for m in chain
            .members
            .iter()
            .copied()
            .chain(chain.tail_learner.filter(|&tl| tl != req.target_id))
            .chain(active_4a_learner)
        {
            if let Some(t) = st.chain_table.targets.get(&m) {
                forbidden_hosts.insert(t.host_id);
                current_racks.insert(t.rack_id);
            }
        }
        let (min_required, upper_bound) = estimate_chain_rebuild_bytes(st, chain);
        let chosen_cand = st
            .chain_table
            .targets
            .values()
            .filter(|cand| {
                let cand_draining_or_drained = simulated_draining
                    .get(&cand.target_id.0)
                    .is_some_and(|r| r.phase != TargetDrainPhase::NotDraining);
                let cand_res = sim_reserved.get(&cand.target_id).copied().unwrap_or(0);
                cand.target_id != req.target_id
                    && cand.state == TargetState::HealthyActive
                    && !cand_draining_or_drained
                    && !chain.members.contains(&cand.target_id)
                    && !forbidden_hosts.contains(&cand.host_id)
                    && st.ext.is_target_identity_enrolled(cand, false)
                    && is_candidate_capacity_eligible(st, cid, cand, cand_res, min_required)
            })
            .min_by(|a, b| {
                let a_avail = a
                    .free_bytes
                    .saturating_sub(sim_reserved.get(&a.target_id).copied().unwrap_or(0));
                let b_avail = b
                    .free_bytes
                    .saturating_sub(sim_reserved.get(&b.target_id).copied().unwrap_or(0));
                let a_fits_upper = a_avail >= upper_bound;
                let b_fits_upper = b_avail >= upper_bound;
                let a_diff_rack = !current_racks.contains(&a.rack_id);
                let b_diff_rack = !current_racks.contains(&b.rack_id);
                let a_load = sim_loads.get(&a.target_id).copied().unwrap_or(0);
                let b_load = sim_loads.get(&b.target_id).copied().unwrap_or(0);
                b_fits_upper
                    .cmp(&a_fits_upper)
                    .then_with(|| b_diff_rack.cmp(&a_diff_rack))
                    .then_with(|| a_load.cmp(&b_load))
                    .then_with(|| b_avail.cmp(&a_avail))
                    .then_with(|| a.target_id.cmp(&b.target_id))
            })
            .map(|t| t.target_id);
        let Some(rep_tid) = chosen_cand else {
            return Err(ZulufsError::InvalidArgument(format!(
                "preflight failed: chain {:?} has no eligible HealthyActive non-draining replacement target on a distinct host with sufficient free capacity (>= {} B); add capacity/hosts first or pass --force",
                cid, min_required
            )));
        };
        let entry = sim_reserved.entry(rep_tid).or_insert(0);
        *entry = entry.saturating_add(min_required);
        *sim_loads.entry(rep_tid).or_insert(0) += 1;
    }

    // Retire any 4a/4b learner or standby assignment held by `req.target_id`, clearing recovery
    // stages, detaching `tail_learner`, and queueing `pending_purges` so partially copied Physical
    // Slots are reclaimed once another replacement restores full replication (`RF`).
    let mut bumped_table = false;
    for &cid in &retired_learner_chains {
        if let Some(chain) = st.chain_table.chains.get_mut(&cid)
            && chain.tail_learner == Some(req.target_id)
        {
            chain.tail_learner = None;
            chain.chain_epoch = ChainEpoch(chain.chain_epoch.0.saturating_add(1));
        }
        if st
            .ext
            .healing_plans
            .get(&cid.0)
            .is_some_and(|p| p.learner_target == req.target_id)
        {
            st.ext.healing_plans.remove(&cid.0);
        }
        st.fault.remove_chain_stage(cid, req.target_id);
        if let Some(pv) = st.fault.chain_pivots.get_mut(&cid.0)
            && pv.standby_replacement == Some(req.target_id)
        {
            pv.standby_replacement = None;
        }
        bumped_table = true;
    }
    for &cid in &bounced_member_chains {
        st.ext.record_evicted_from_chain(cid, req.target_id);
        bumped_table = true;
    }
    if let Some(linfo) = st.chain_table.targets.get_mut(&req.target_id)
        && matches!(
            linfo.state,
            TargetState::ProbationCatchUp | TargetState::TailSyncing
        )
    {
        linfo.state = st
            .fault
            .compute_global_recovery_state(req.target_id, TargetState::HealthyActive);
        bumped_table = true;
    }

    if evacuating_chains.is_empty() {
        if let Some(tmut) = st.chain_table.targets.get_mut(&req.target_id) {
            tmut.state = TargetState::EvictedRebuilding;
            bumped_table = true;
        }
        st.ext.drains.insert(
            req.target_id.0,
            TargetDrainRecord {
                target_id: req.target_id,
                phase: TargetDrainPhase::Completed,
                total_initial_chains: 0,
                draining_chains: Vec::new(),
            },
        );
    } else {
        st.ext.drains.insert(
            req.target_id.0,
            TargetDrainRecord {
                target_id: req.target_id,
                phase: TargetDrainPhase::Draining,
                total_initial_chains: evacuating_chains.len() as u32,
                draining_chains: evacuating_chains,
            },
        );
        bumped_table = true;
    }

    if bumped_table {
        st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
    }
    let min_safe_ep = st.chain_table.table_epoch;
    for &cid in &retired_learner_chains {
        st.ext.queue_pending_purge(req.target_id, cid, min_safe_ep);
    }
    let _ = reconcile_healing_and_drains_in_state(st, cfg, proposed_ts_ms);
    let minted = mint_alloc_view_drain_aware(st, proposed_ts_ms)?;
    Ok((build_drain_status_resp(st, rf, req.target_id), minted))
}

/// Cancels an active or completed `Target Drain` (`undrain`), detaching any in-flight drain learner
/// on chains where `req.target_id` is still an active member and re-commissioning empty healthy drives.
pub fn apply_cancel_target_drain(
    st: &mut PlacementState,
    cfg: PlacementConfig,
    req: CancelTargetDrainReq,
    proposed_ts_ms: u64,
) -> Result<(TargetDrainStatusResp, Option<AllocView>)> {
    let rf = cfg.replication_factor.max(1);
    if !st.chain_table.targets.contains_key(&req.target_id) {
        return Err(ZulufsError::EntryNotFound(format!(
            "StorageTarget {:?} not found",
            req.target_id
        )));
    }
    let prev_phase = st.ext.drain_phase(req.target_id);
    st.ext.drains.remove(&req.target_id.0);

    if prev_phase == TargetDrainPhase::NotDraining {
        return Ok((build_drain_status_resp(st, rf, req.target_id), None));
    }

    if prev_phase == TargetDrainPhase::Draining {
        // Abort any healing plans that were replacing `req.target_id` ONLY on chains where
        // `req.target_id` is still an active serving member (never abort a replacement rebuild if
        // `req.target_id` already restarted/fenced out of `chain.members`!).
        let aborted_plans: Vec<ChainHealingPlan> = st
            .ext
            .healing_plans
            .values()
            .filter(|p| {
                p.replace_member == req.target_id
                    && st
                        .chain_table
                        .chains
                        .get(&p.chain_id)
                        .is_some_and(|c| c.members.contains(&req.target_id))
            })
            .cloned()
            .collect();

        for plan in aborted_plans {
            st.ext.healing_plans.remove(&plan.chain_id.0);
            st.fault
                .remove_chain_stage(plan.chain_id, plan.learner_target);
            if let Some(chain) = st.chain_table.chains.get_mut(&plan.chain_id)
                && chain.tail_learner == Some(plan.learner_target)
            {
                chain.tail_learner = None;
                chain.chain_epoch = ChainEpoch(chain.chain_epoch.0.saturating_add(1));
            }
            if let Some(linfo) = st.chain_table.targets.get_mut(&plan.learner_target)
                && matches!(
                    linfo.state,
                    TargetState::ProbationCatchUp | TargetState::TailSyncing
                )
            {
                linfo.state = st
                    .fault
                    .compute_global_recovery_state(plan.learner_target, TargetState::HealthyActive);
            }
            let next_ep = st.chain_table.table_epoch.saturating_add(1);
            st.ext
                .queue_pending_purge(plan.learner_target, plan.chain_id, next_ep);
        }
    }

    // Re-enable 4-Gate pivot eligibility on any in-flight spare healing plans replacing `req.target_id`,
    // and if `req.target_id` was `EvictedRebuilding` strictly due to administrative drain/restart-during-drain
    // (with a live healthy heartbeat and zero active memberships), allow it to catch up or re-enter service!
    for plan in st.ext.healing_plans.values_mut() {
        if plan.replace_member == req.target_id && plan.evicted_original.is_none() {
            plan.evicted_original = Some(req.target_id);
        }
    }
    let has_healthy_soak = st
        .fault
        .flap
        .get(&req.target_id.0)
        .and_then(|r| r.soak_healthy_since_ms)
        .is_some();
    let in_any_chain = st
        .chain_table
        .chains
        .values()
        .any(|c| c.members.contains(&req.target_id) || c.tail_learner == Some(req.target_id));
    if has_healthy_soak
        && !in_any_chain
        && st
            .chain_table
            .targets
            .get(&req.target_id)
            .is_some_and(|t| t.state == TargetState::EvictedRebuilding)
    {
        let mut needs_catchup = false;
        for (&raw_cid, missing) in &st.ext.evicted_missing {
            let cid = ChainId(raw_cid);
            if missing.contains(&req.target_id)
                && !st.ext.healing_plans.contains_key(&raw_cid)
                && st
                    .chain_table
                    .chains
                    .get(&cid)
                    .is_some_and(|c| c.members.len() < rf)
            {
                st.fault
                    .set_chain_stage(cid, req.target_id, ChainMemberStage::CatchUp4a);
                needs_catchup = true;
            }
        }
        let still_missing_any = st.ext.evicted_missing.iter().any(|(&raw_cid, v)| {
            v.contains(&req.target_id)
                && st
                    .chain_table
                    .chains
                    .get(&ChainId(raw_cid))
                    .is_some_and(|c| c.members.len() < rf)
        });
        if needs_catchup {
            if let Some(tmut) = st.chain_table.targets.get_mut(&req.target_id) {
                tmut.state = TargetState::ProbationCatchUp;
            }
        } else if !still_missing_any {
            if let Some(tmut) = st.chain_table.targets.get_mut(&req.target_id) {
                tmut.state = TargetState::HealthyActive;
            }
            let _ = maybe_expand_chains(st, cfg)?;
        }
    }

    let _ = reconcile_healing_and_drains_in_state(st, cfg, proposed_ts_ms);
    st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
    let minted = mint_alloc_view_drain_aware(st, proposed_ts_ms)?;
    Ok((build_drain_status_resp(st, rf, req.target_id), minted))
}

fn is_chain_pending_drain_for_target(
    st: &PlacementState,
    rf: usize,
    target_id: TargetId,
    chain: &ChainEntry,
) -> bool {
    if chain.members.contains(&target_id) || chain.tail_learner == Some(target_id) {
        return true;
    }
    let Some(rec) = st.ext.drains.get(&target_id.0) else {
        return false;
    };
    if rec.phase != TargetDrainPhase::Draining {
        return false;
    }
    st.ext
        .healing_plans
        .get(&chain.chain_id.0)
        .is_some_and(|p| p.replace_member == target_id)
        || (chain.members.len() < rf && rec.draining_chains.contains(&chain.chain_id))
}

/// Builds a [`TargetDrainStatusResp`] snapshot for `target_id`.
pub fn build_drain_status_resp(
    st: &PlacementState,
    rf: usize,
    target_id: TargetId,
) -> TargetDrainStatusResp {
    let (phase, total_initial_chains) = st
        .ext
        .drains
        .get(&target_id.0)
        .map_or((TargetDrainPhase::NotDraining, 0), |r| {
            (r.phase, r.total_initial_chains)
        });

    let mut remaining_chains = Vec::new();
    for c in st.chain_table.chains.values() {
        if is_chain_pending_drain_for_target(st, rf, target_id, c) {
            let plan = st
                .ext
                .healing_plans
                .get(&c.chain_id.0)
                .filter(|p| p.replace_member == target_id);
            let progress_pct = if let Some(p) = plan {
                if c.tail_learner == Some(p.learner_target) {
                    99
                } else {
                    p.progress_pct
                }
            } else {
                0
            };
            remaining_chains.push(ChainDrainProgress {
                chain_id: c.chain_id,
                replacement_target: plan.map(|p| p.learner_target),
                progress_pct,
                remaining_bytes: plan.map_or(0, |p| p.remaining_bytes),
            });
        }
    }

    TargetDrainStatusResp {
        target_id,
        phase,
        total_initial_chains,
        remaining_chains,
        active_alloc_view_id: st.active_alloc_view_id,
        table_epoch: st.chain_table.table_epoch,
    }
}

/// Reconciles all healing plans, automatic spare assignments for `EvictedRebuilding` chains,
/// `4-Gate` `TryPivotRebuild` opportunities, non-destructive `Target Drain` completions, and
/// `PurgeRetiredChain` notifications.
///
/// Returns `(mutated_any, newly_minted_alloc_view)`.
pub fn reconcile_healing_and_drains_in_state(
    st: &mut PlacementState,
    cfg: PlacementConfig,
    proposed_ts_ms: u64,
) -> (bool, Option<AllocView>) {
    let rf = cfg.replication_factor.max(1);
    let fcfg = &cfg.fault;
    let mut mutated = false;
    let mut need_mint_view = false;

    // 1. Prune completed or obsolete healing plans (including capacity-exhausted learners).
    let plan_cids: Vec<u32> = st.ext.healing_plans.keys().copied().collect();
    for raw_cid in plan_cids {
        let cid = ChainId(raw_cid);
        let Some(plan) = st.ext.healing_plans.get(&raw_cid).cloned() else {
            continue;
        };
        let Some(chain) = st.chain_table.chains.get(&cid).cloned() else {
            st.ext.healing_plans.remove(&raw_cid);
            st.ext.chain_rebuild_bytes_hint.remove(&raw_cid);
            st.ext.capacity_rejected_learners.remove(&raw_cid);
            mutated = true;
            continue;
        };
        // Completed if learner is now in `chain.members`!
        if chain.members.contains(&plan.learner_target) {
            st.ext.healing_plans.remove(&raw_cid);
            st.ext.chain_rebuild_bytes_hint.remove(&raw_cid);
            st.ext.capacity_rejected_learners.remove(&raw_cid);
            if plan.replace_member != plan.learner_target {
                st.ext
                    .queue_pending_purge(plan.replace_member, cid, st.chain_table.table_epoch);
            }
            mutated = true;
            continue;
        }
        // Invalidated if learner became fenced/evicted, draining/drained, or capacity-exhausted!
        let learner_info = st.chain_table.targets.get(&plan.learner_target);
        let learner_state = learner_info.map(|t| t.state);
        let learner_free = learner_info.map_or(0, |t| t.free_bytes);
        let learner_draining = st.ext.is_draining_or_drained(plan.learner_target);
        let learner_usable = learner_state.is_some_and(|s| {
            !matches!(
                s,
                TargetState::TransientSuspect
                    | TargetState::EvictedRebuilding
                    | TargetState::DegradedSlow
            )
        }) && !learner_draining;

        let known_rem = (plan.remaining_bytes != u64::MAX).then_some(plan.remaining_bytes);
        let learner_capacity_failed = st
            .ext
            .capacity_rejected_learners
            .get(&raw_cid)
            .and_then(|m| m.get(&plan.learner_target.0))
            .is_some_and(|&failed_free| learner_free <= failed_free);

        if !learner_usable || learner_capacity_failed {
            if learner_capacity_failed {
                st.ext
                    .capacity_rejected_learners
                    .entry(raw_cid)
                    .or_default()
                    .entry(plan.learner_target.0)
                    .and_modify(|f| *f = (*f).max(learner_free))
                    .or_insert(learner_free);
                if let Some(rem) = known_rem.filter(|&r| r > 0) {
                    let capped_rem = cap_chain_rebuild_hint(st, &chain, rem);
                    if capped_rem > 0 {
                        st.ext
                            .chain_rebuild_bytes_hint
                            .entry(raw_cid)
                            .and_modify(|h| *h = (*h).max(capped_rem))
                            .or_insert(capped_rem);
                    }
                }
            }
            st.ext.healing_plans.remove(&raw_cid);
            if let Some(cmut) = st.chain_table.chains.get_mut(&cid)
                && cmut.tail_learner == Some(plan.learner_target)
            {
                cmut.tail_learner = None;
                cmut.chain_epoch = ChainEpoch(cmut.chain_epoch.0.saturating_add(1));
                if st
                    .ext
                    .fenced_retiring_members
                    .get(&raw_cid)
                    .is_some_and(|f| !f.revoke_target_lease)
                {
                    st.ext.fenced_retiring_members.remove(&raw_cid);
                }
                st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
            }
            if plan.replace_member != plan.learner_target {
                st.fault.remove_chain_stage(cid, plan.learner_target);
                clear_probation_if_no_stages(st, plan.learner_target);
                st.ext
                    .queue_pending_purge(plan.learner_target, cid, st.chain_table.table_epoch);
            } else if learner_draining
                || learner_state == Some(TargetState::EvictedRebuilding)
                || learner_capacity_failed
            {
                st.fault.remove_chain_stage(cid, plan.learner_target);
                clear_probation_if_no_stages(st, plan.learner_target);
                if chain.members.len() < rf {
                    st.ext.record_evicted_from_chain(cid, plan.learner_target);
                }
                st.ext
                    .queue_pending_purge(plan.learner_target, cid, st.chain_table.table_epoch);
            } else {
                // Former bounced member (`replace_member == learner_target`) had another transient
                // blip (`TransientSuspect`): preserve `CatchUp4a` stage so it can either resume
                // catch-up upon returning within `evict_after_offline_ms` or be recorded by
                // `EscalateOfflineTargets` if it stays offline.
                st.fault
                    .set_chain_stage(cid, plan.learner_target, ChainMemberStage::CatchUp4a);
            }
            mutated = true;
            continue;
        }
        // Automatic 4-Gate `TryPivotRebuild` check while replacement is still in `4a` (`< 70%`)!
        if let Some(orig_tid) = plan.evicted_original
            && orig_tid != plan.learner_target
            && chain.tail_learner != Some(plan.learner_target)
            && !chain.members.contains(&orig_tid)
            && can_auto_pivot_4_gate(st, &chain, orig_tid, &plan, proposed_ts_ms, fcfg)
        {
            let pv = st.fault.chain_pivots.entry(cid.0).or_default();
            pv.pivot_count = 1;
            pv.standby_replacement = Some(plan.learner_target);
            pv.pivoted_to_original = Some(orig_tid);
            st.fault.remove_chain_stage(cid, plan.learner_target);
            clear_probation_if_no_stages(st, plan.learner_target);
            st.fault
                .set_chain_stage(cid, orig_tid, ChainMemberStage::CatchUp4a);
            if let Some(orig_info) = st.chain_table.targets.get_mut(&orig_tid)
                && matches!(
                    orig_info.state,
                    TargetState::EvictedRebuilding | TargetState::TransientSuspect
                )
            {
                orig_info.state = TargetState::ProbationCatchUp;
            }
            st.ext.queue_pending_purge(
                plan.learner_target,
                cid,
                st.chain_table.table_epoch.saturating_add(1),
            );
            st.ext.clear_pending_purge(orig_tid, cid);
            st.ext.healing_plans.insert(
                raw_cid,
                ChainHealingPlan {
                    chain_id: cid,
                    learner_target: orig_tid,
                    replace_member: orig_tid,
                    evicted_original: None,
                    progress_pct: 0,
                    remaining_bytes: plan.original_delta_bytes.unwrap_or(0),
                    original_delta_bytes: plan.original_delta_bytes,
                },
            );
            st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
            mutated = true;
        }
    }

    // 2. Schedule new healing plans for:
    //    (a) Under-replicated chains (`members.len() < rf`, `count_active_members > 0`, `tail_learner == None`):
    //        - Returning member in `CatchUp4a` (bounced target recovery); OR
    //        - Spare `HealthyActive` target when missing member is `EvictedRebuilding`.
    //    (b) Full chains (`members.len() >= rf`, `tail_learner == None`) containing a `Draining` member.
    let mut loads = compute_target_chain_loads(st);
    let mut reserved = compute_reserved_rebuild_bytes(st);
    let chain_ids: Vec<ChainId> = st.chain_table.chains.keys().copied().collect();

    for cid in chain_ids {
        if st.ext.healing_plans.contains_key(&cid.0) {
            continue;
        }
        let chain = st.chain_table.chains[&cid].clone();
        if count_active_members(st, &chain) == 0 {
            continue;
        }
        // If a `tail_learner` was already attached manually (e.g., via `BeginTailLearnerSync`), do not clobber it.
        if chain.tail_learner.is_some() {
            continue;
        }

        if chain.members.len() < rf {
            let member_hosts: HashSet<HostId> = chain
                .members
                .iter()
                .filter_map(|m| st.chain_table.targets.get(m).map(|t| t.host_id))
                .collect();

            // Priority 2a-1: returning bounced target already marked `CatchUp4a` on this chain!
            let returning = st.fault.chain_stages.get(&cid.0).and_then(|stage_map| {
                stage_map.iter().find_map(|(&raw_tid, &stage)| {
                    let tid = TargetId(raw_tid);
                    if stage != ChainMemberStage::CatchUp4a || chain.members.contains(&tid) {
                        return None;
                    }
                    let info = st.chain_table.targets.get(&tid)?;
                    let cand_res = reserved.get(&tid).copied().unwrap_or(0);
                    if matches!(
                        info.state,
                        TargetState::ProbationCatchUp | TargetState::HealthyActive
                    ) && !st.ext.is_draining_or_drained(tid)
                        && !member_hosts.contains(&info.host_id)
                        && is_candidate_capacity_eligible(st, cid, info, cand_res, 1)
                    {
                        Some(tid)
                    } else {
                        None
                    }
                })
            });

            if let Some(ret_tid) = returning {
                st.ext.clear_pending_purge(ret_tid, cid);
                if let Some(pv) = st.fault.chain_pivots.get_mut(&cid.0)
                    && pv.standby_replacement == Some(ret_tid)
                {
                    pv.standby_replacement = None;
                }
                st.ext.healing_plans.insert(
                    cid.0,
                    ChainHealingPlan {
                        chain_id: cid,
                        learner_target: ret_tid,
                        replace_member: ret_tid,
                        evicted_original: None,
                        progress_pct: 0,
                        remaining_bytes: 0,
                        original_delta_bytes: None,
                    },
                );
                *loads.entry(ret_tid).or_insert(0) += 1;
                mutated = true;
                continue;
            }

            // Priority 2a-2: chain lost an `EvictedRebuilding` member -> assign distinct-host spare!
            let evicted_orig = st
                .ext
                .evicted_missing
                .get(&cid.0)
                .and_then(|v| v.iter().copied().find(|tid| !chain.members.contains(tid)))
                .or_else(|| {
                    st.fault.chain_stages.get(&cid.0).and_then(|m| {
                        m.keys().find_map(|&raw_tid| {
                            let tid = TargetId(raw_tid);
                            (!chain.members.contains(&tid)
                                && st
                                    .chain_table
                                    .targets
                                    .get(&tid)
                                    .is_some_and(|t| t.state == TargetState::EvictedRebuilding))
                            .then_some(tid)
                        })
                    })
                });

            if let Some(orig_tid) = evicted_orig
                && let Some(rep_tid) =
                    select_best_replacement_target_with_reservations(st, &chain, &loads, &reserved)
            {
                let (min_req, _) = estimate_chain_rebuild_bytes(st, &chain);
                let pivotable_orig = (!st.ext.is_draining_or_drained(orig_tid)).then_some(orig_tid);
                st.fault
                    .set_chain_stage(cid, rep_tid, ChainMemberStage::CatchUp4a);
                st.ext.clear_pending_purge(rep_tid, cid);
                if let Some(pv) = st.fault.chain_pivots.get_mut(&cid.0)
                    && pv.standby_replacement == Some(rep_tid)
                {
                    pv.standby_replacement = None;
                }
                st.ext.healing_plans.insert(
                    cid.0,
                    ChainHealingPlan {
                        chain_id: cid,
                        learner_target: rep_tid,
                        replace_member: orig_tid,
                        evicted_original: pivotable_orig,
                        progress_pct: 0,
                        remaining_bytes: u64::MAX,
                        original_delta_bytes: None,
                    },
                );
                *loads.entry(rep_tid).or_insert(0) += 1;
                let res_entry = reserved.entry(rep_tid).or_insert(0);
                *res_entry = res_entry.saturating_add(min_req);
                mutated = true;
            }
        } else {
            // Priority 2b: non-destructive `Target Drain` on a full `RF` chain!
            let draining_member = chain
                .members
                .iter()
                .copied()
                .find(|&m| st.ext.is_draining(m));
            if let Some(drain_tid) = draining_member
                && let Some(rep_tid) =
                    select_best_replacement_target_with_reservations(st, &chain, &loads, &reserved)
            {
                let (min_req, _) = estimate_chain_rebuild_bytes(st, &chain);
                st.fault
                    .set_chain_stage(cid, rep_tid, ChainMemberStage::CatchUp4a);
                st.ext.clear_pending_purge(rep_tid, cid);
                if let Some(pv) = st.fault.chain_pivots.get_mut(&cid.0)
                    && pv.standby_replacement == Some(rep_tid)
                {
                    pv.standby_replacement = None;
                }
                st.ext.healing_plans.insert(
                    cid.0,
                    ChainHealingPlan {
                        chain_id: cid,
                        learner_target: rep_tid,
                        replace_member: drain_tid,
                        evicted_original: None,
                        progress_pct: 0,
                        remaining_bytes: u64::MAX,
                        original_delta_bytes: None,
                    },
                );
                *loads.entry(rep_tid).or_insert(0) += 1;
                let res_entry = reserved.entry(rep_tid).or_insert(0);
                *res_entry = res_entry.saturating_add(min_req);
                mutated = true;
            }
        }
    }

    // 3. Finalize any `Draining` target once all of its chains have evacuated `dtid` AND
    //    completed replacement promotion back to `RF`!
    let draining_tids: Vec<TargetId> = st
        .ext
        .drains
        .values()
        .filter(|r| r.phase == TargetDrainPhase::Draining)
        .map(|r| r.target_id)
        .collect();
    for dtid in draining_tids {
        let still_pending = st
            .chain_table
            .chains
            .values()
            .any(|c| is_chain_pending_drain_for_target(st, rf, dtid, c));
        if !still_pending {
            if let Some(rec) = st.ext.drains.get_mut(&dtid.0) {
                rec.phase = TargetDrainPhase::Completed;
            }
            if let Some(info) = st.chain_table.targets.get_mut(&dtid)
                && info.state != TargetState::EvictedRebuilding
            {
                info.state = TargetState::EvictedRebuilding;
                st.fault.perseus.remove(&dtid.0);
                st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
                need_mint_view = true;
            }
            mutated = true;
        }
    }

    // 4. Clean `evicted_missing`, capacity hints, and obsolete `fenced_retiring_members`.
    st.ext.evicted_missing.retain(|&raw_cid, list| {
        let Some(c) = st.chain_table.chains.get(&ChainId(raw_cid)) else {
            return false;
        };
        if c.members.len() >= rf {
            return false;
        }
        list.retain(|tid| !c.members.contains(tid));
        !list.is_empty()
    });
    let keep_cap_tracking =
        |raw_cid: u32,
         chains: &BTreeMap<ChainId, ChainEntry>,
         plans: &BTreeMap<u32, ChainHealingPlan>,
         drains: &BTreeMap<u32, TargetDrainRecord>| {
            plans.contains_key(&raw_cid)
                || chains.get(&ChainId(raw_cid)).is_some_and(|c| {
                    c.members.len() < rf
                        || c.members.iter().any(|m| {
                            drains
                                .get(&m.0)
                                .is_some_and(|r| r.phase == TargetDrainPhase::Draining)
                        })
                })
        };
    let before_hints = st.ext.chain_rebuild_bytes_hint.len();
    let before_rej = st.ext.capacity_rejected_learners.len();
    {
        let chains_ref = &st.chain_table.chains;
        let plans_ref = &st.ext.healing_plans;
        let drains_ref = &st.ext.drains;
        st.ext
            .chain_rebuild_bytes_hint
            .retain(|&raw_cid, _| keep_cap_tracking(raw_cid, chains_ref, plans_ref, drains_ref));
        st.ext
            .capacity_rejected_learners
            .retain(|&raw_cid, _| keep_cap_tracking(raw_cid, chains_ref, plans_ref, drains_ref));
    }
    if st.ext.chain_rebuild_bytes_hint.len() != before_hints
        || st.ext.capacity_rejected_learners.len() != before_rej
    {
        mutated = true;
    }

    let before_fences = st.ext.fenced_retiring_members.len();
    st.ext.fenced_retiring_members.retain(|&raw_cid, f| {
        st.chain_table
            .chains
            .get(&ChainId(raw_cid))
            .is_some_and(|c| {
                c.members.contains(&f.target_id)
                    && ((f.revoke_target_lease
                        && proposed_ts_ms.saturating_sub(f.initiated_ts_ms)
                            <= cfg.target_grace_ms.saturating_mul(4).max(10_000))
                        || (c.chain_epoch == f.fenced_up_to_epoch && c.tail_learner.is_some()))
            })
    });
    if st.ext.fenced_retiring_members.len() != before_fences {
        mutated = true;
    }

    let minted = if need_mint_view {
        mint_alloc_view_drain_aware(st, proposed_ts_ms)
            .ok()
            .flatten()
    } else {
        None
    };

    (mutated, minted)
}

fn eval_target_flap_readonly(
    st: &PlacementState,
    tid: TargetId,
    now_ms: u64,
    fcfg: &FaultConfig,
) -> (u64, bool) {
    let Some(rec) = st.fault.flap.get(&tid.0) else {
        return (0, false);
    };
    let decayed = crate::placement::fault_state::decay_penalty(
        rec.penalty,
        now_ms.saturating_sub(rec.last_update_ms),
        fcfg.flap_half_life_ms,
    );
    let suppressed = rec.suppressed && decayed > fcfg.flap_reuse_threshold;
    (decayed, suppressed)
}

fn can_auto_pivot_4_gate(
    st: &PlacementState,
    chain: &ChainEntry,
    orig_tid: TargetId,
    plan: &ChainHealingPlan,
    proposed_ts_ms: u64,
    fcfg: &FaultConfig,
) -> bool {
    if st.ext.is_draining_or_drained(orig_tid) {
        return false;
    }
    let Some(orig_info) = st.chain_table.targets.get(&orig_tid) else {
        return false;
    };
    let member_hosts: HashSet<HostId> = chain
        .members
        .iter()
        .filter_map(|m| st.chain_table.targets.get(m).map(|t| t.host_id))
        .collect();
    if member_hosts.contains(&orig_info.host_id) {
        return false;
    }
    let pivot = st
        .fault
        .chain_pivots
        .get(&chain.chain_id.0)
        .cloned()
        .unwrap_or_default();
    if pivot.pivot_count > 0 {
        return false;
    }
    if plan.progress_pct >= 70 || plan.remaining_bytes == u64::MAX {
        return false;
    }
    let Some(orig_delta_bytes) = plan.original_delta_bytes else {
        return false;
    };
    if !is_candidate_capacity_eligible(st, chain.chain_id, orig_info, 0, orig_delta_bytes.max(1)) {
        return false;
    }
    let (_, suppressed) = eval_target_flap_readonly(st, orig_tid, proposed_ts_ms, fcfg);
    let soak_ms = st
        .fault
        .flap
        .get(&orig_tid.0)
        .and_then(|r| r.soak_healthy_since_ms)
        .map_or(0, |s| proposed_ts_ms.saturating_sub(s));
    if suppressed || soak_ms < fcfg.pivot_original_soak_ms {
        return false;
    }
    plan.remaining_bytes >= orig_delta_bytes.saturating_add(fcfg.pivot_min_savings_bytes)
}

/// Applies learner-reported `4a` catch-up progress, capacity-exhausted rebuild reports, original
/// catch-up delta estimates, and completed retired-chain purge ACKs, then computes the current
/// [`HealingTask`] list assigned to `req.target_id`.
pub fn apply_poll_healing_tasks(
    st: &mut PlacementState,
    cfg: PlacementConfig,
    req: &PollHealingTasksReq,
    proposed_ts_ms: u64,
) -> (PollHealingTasksResp, bool, Option<AllocView>) {
    let mut mutated = false;
    let valid_instance = st
        .chain_table
        .targets
        .get(&req.target_id)
        .is_some_and(|t| t.boot_instance_id == req.boot_instance_id);

    if valid_instance {
        for CatchUpProgressReport {
            chain_id,
            progress_pct,
            remaining_bytes,
        } in &req.progress_reports
        {
            let is_assigned_learner = st
                .ext
                .healing_plans
                .get(&chain_id.0)
                .is_some_and(|p| p.learner_target == req.target_id);
            if is_assigned_learner {
                let chain_opt = st.chain_table.chains.get(chain_id).cloned();
                if *progress_pct == 0 {
                    let capped_hint = chain_opt
                        .as_ref()
                        .map_or(0, |c| cap_chain_rebuild_hint(st, c, *remaining_bytes));
                    if capped_hint > 0 {
                        st.ext
                            .chain_rebuild_bytes_hint
                            .entry(chain_id.0)
                            .and_modify(|h| *h = (*h).max(capped_hint))
                            .or_insert(capped_hint);
                    }
                }
                let stored_rem = chain_opt.as_ref().map_or(*remaining_bytes, |c| {
                    cap_chain_member_capacity(st, c, *remaining_bytes)
                });
                let clamped_pct = (*progress_pct).min(100);
                if let Some(plan) = st.ext.healing_plans.get_mut(&chain_id.0)
                    && (plan.progress_pct != clamped_pct || plan.remaining_bytes != stored_rem)
                {
                    plan.progress_pct = clamped_pct;
                    plan.remaining_bytes = stored_rem;
                    mutated = true;
                }
            }
        }

        let caller_free = st
            .chain_table
            .targets
            .get(&req.target_id)
            .map_or(0, |t| t.free_bytes);
        for CapacityFailedHealReport {
            chain_id,
            required_bytes,
        } in &req.capacity_failed_chains
        {
            let authorized_for_chain = st
                .ext
                .healing_plans
                .get(&chain_id.0)
                .is_some_and(|p| p.learner_target == req.target_id)
                || st
                    .chain_table
                    .chains
                    .get(chain_id)
                    .is_some_and(|c| c.tail_learner == Some(req.target_id));
            if authorized_for_chain {
                st.ext
                    .capacity_rejected_learners
                    .entry(chain_id.0)
                    .or_default()
                    .entry(req.target_id.0)
                    .and_modify(|f| *f = (*f).max(caller_free))
                    .or_insert(caller_free);
                let chain_opt = st.chain_table.chains.get(chain_id).cloned();
                let capped_req = chain_opt
                    .as_ref()
                    .map_or(0, |c| cap_chain_rebuild_hint(st, c, *required_bytes));
                if capped_req > 0 {
                    st.ext
                        .chain_rebuild_bytes_hint
                        .entry(chain_id.0)
                        .and_modify(|h| *h = (*h).max(capped_req))
                        .or_insert(capped_req);
                }
                mutated = true;
            }
        }

        let caller_drained = st.ext.is_draining_or_drained(req.target_id);
        if !caller_drained {
            for CatchUpDeltaReport {
                chain_id,
                delta_bytes,
            } in &req.delta_reports
            {
                if let Some(plan) = st.ext.healing_plans.get_mut(&chain_id.0)
                    && plan.evicted_original == Some(req.target_id)
                    && plan.original_delta_bytes != Some(*delta_bytes)
                {
                    plan.original_delta_bytes = Some(*delta_bytes);
                    mutated = true;
                }
            }
        }

        if !req.purged_chains.is_empty()
            && let Some(purge_map) = st.ext.pending_purges.get_mut(&req.target_id.0)
        {
            for cid in &req.purged_chains {
                if purge_map.remove(&cid.0).is_some() {
                    mutated = true;
                }
            }
            if purge_map.is_empty() {
                st.ext.pending_purges.remove(&req.target_id.0);
            }
        }
    }

    let (rec_mutated, minted) = reconcile_healing_and_drains_in_state(st, cfg, proposed_ts_ms);
    if rec_mutated {
        mutated = true;
    }

    let tasks = if valid_instance {
        collect_healing_tasks_for_target(st, cfg.replication_factor.max(1), req.target_id)
    } else {
        Vec::new()
    };

    let resp = PollHealingTasksResp {
        chain_table: st.chain_table.clone(),
        active_alloc_view_id: st.active_alloc_view_id,
        tasks,
    };
    (resp, mutated, minted)
}

/// Read-only fast path computing [`HealingTask`]s for `target_id` when no state mutation is needed.
pub fn collect_healing_tasks_for_target(
    st: &PlacementState,
    rf: usize,
    target_id: TargetId,
) -> Vec<HealingTask> {
    let mut tasks = Vec::new();

    for plan in st.ext.healing_plans.values() {
        let Some(chain) = st.chain_table.chains.get(&plan.chain_id) else {
            continue;
        };
        if plan.learner_target == target_id {
            if chain.members.contains(&target_id) {
                continue;
            }
            if chain.tail_learner == Some(target_id) {
                tasks.push(HealingTask::RunPromote4b {
                    chain_id: plan.chain_id,
                    replace_member: plan.replace_member,
                    expected_chain_epoch: chain.chain_epoch,
                });
            } else {
                tasks.push(HealingTask::RunCatchUp4a {
                    chain_id: plan.chain_id,
                    replace_member: plan.replace_member,
                });
            }
        } else if plan.evicted_original == Some(target_id)
            && !st.ext.is_draining_or_drained(target_id)
            && plan.original_delta_bytes.is_none()
            && plan.progress_pct < 70
            && chain.tail_learner != Some(plan.learner_target)
            && !chain.members.contains(&target_id)
            && st
                .fault
                .chain_pivots
                .get(&plan.chain_id.0)
                .is_none_or(|pv| pv.pivot_count == 0)
        {
            tasks.push(HealingTask::EstimateCatchUpDelta {
                chain_id: plan.chain_id,
            });
        }
    }

    if let Some(purges) = st.ext.pending_purges.get(&target_id.0) {
        for (&raw_cid, &min_ep) in purges {
            let cid = ChainId(raw_cid);
            if let Some(chain) = st.chain_table.chains.get(&cid) {
                let full_healthy =
                    chain.members.len() >= rf && count_active_members(st, chain) >= rf;
                let absent_everywhere = !chain.members.contains(&target_id)
                    && chain.tail_learner != Some(target_id)
                    && !chain.last_serving.contains(&target_id)
                    && st
                        .ext
                        .healing_plans
                        .get(&raw_cid)
                        .is_none_or(|p| p.learner_target != target_id);
                if full_healthy && absent_everywhere {
                    tasks.push(HealingTask::PurgeRetiredChain {
                        chain_id: cid,
                        min_safe_table_epoch: min_ep,
                    });
                }
            }
        }
    }

    tasks
}

/// Synchronizes `PlacementExtState` when an explicit `TryPivotRebuild` succeeds.
pub fn on_explicit_pivot_succeeded(st: &mut PlacementState, req: &TryPivotRebuildReq) {
    st.fault
        .remove_chain_stage(req.chain_id, req.replacement_target);
    clear_probation_if_no_stages(st, req.replacement_target);
    st.ext.queue_pending_purge(
        req.replacement_target,
        req.chain_id,
        st.chain_table.table_epoch,
    );
    st.ext
        .clear_pending_purge(req.original_target, req.chain_id);
    st.ext.healing_plans.insert(
        req.chain_id.0,
        ChainHealingPlan {
            chain_id: req.chain_id,
            learner_target: req.original_target,
            replace_member: req.original_target,
            evicted_original: None,
            progress_pct: 0,
            remaining_bytes: req.original_delta_bytes,
            original_delta_bytes: Some(req.original_delta_bytes),
        },
    );
}

/// Builds a rich [`GetClusterStatusResp`] snapshot for `zulufs cluster status`.
pub fn build_cluster_status_resp(
    st: &PlacementState,
    cfg: PlacementConfig,
    now_ms: u64,
) -> GetClusterStatusResp {
    let mut slot_counts: BTreeMap<ChainId, u32> = BTreeMap::new();
    if let Some(view) = st.alloc_views.get(&st.active_alloc_view_id) {
        for &cid in view.slots.iter() {
            *slot_counts.entry(cid).or_insert(0) += 1;
        }
    }

    let mut leading_counts: BTreeMap<TargetId, u32> = BTreeMap::new();
    let mut member_counts: BTreeMap<TargetId, u32> = BTreeMap::new();
    for c in st.chain_table.chains.values() {
        if let Some(h) = c.head() {
            *leading_counts.entry(h).or_insert(0) += 1;
        }
        for &m in &c.members {
            *member_counts.entry(m).or_insert(0) += 1;
        }
    }

    let mut targets = Vec::with_capacity(st.chain_table.targets.len());
    for (&tid, info) in &st.chain_table.targets {
        let (flap_penalty, suppressed) = eval_target_flap_readonly(st, tid, now_ms, &cfg.fault);
        let (p99_local_us, queue_depth) = st
            .fault
            .perseus
            .get(&tid.0)
            .map_or((0, 0), |p| (p.p99_local_us, p.queue_depth));
        targets.push(TargetStatusSummary {
            info: info.clone(),
            drain_phase: st.ext.drain_phase(tid),
            flap_penalty,
            flap_suppressed: suppressed,
            p99_local_us,
            queue_depth,
            leading_chains: leading_counts.get(&tid).copied().unwrap_or(0),
            member_chains: member_counts.get(&tid).copied().unwrap_or(0),
        });
    }

    let mut chains = Vec::with_capacity(st.chain_table.chains.len());
    for (&cid, entry) in &st.chain_table.chains {
        let plan = st.ext.healing_plans.get(&cid.0);
        let (catchup_learner, replace_member, catchup_progress_pct) = match plan {
            Some(p) => {
                let pct = if entry.tail_learner == Some(p.learner_target) {
                    99
                } else {
                    p.progress_pct
                };
                (Some(p.learner_target), Some(p.replace_member), pct)
            }
            None => (
                entry.tail_learner,
                None,
                if entry.tail_learner.is_some() {
                    99
                } else {
                    100
                },
            ),
        };
        chains.push(ChainStatusSummary {
            entry: entry.clone(),
            catchup_learner,
            replace_member,
            catchup_progress_pct,
            alloc_view_slots: slot_counts.get(&cid).copied().unwrap_or(0),
        });
    }

    let registered_shards: Vec<HomeShardId> = st.shard_routes.keys().copied().collect();

    GetClusterStatusResp {
        table_epoch: st.chain_table.table_epoch,
        active_alloc_view_id: st.active_alloc_view_id,
        replication_factor: cfg.replication_factor as u32,
        chains_per_target: cfg.chains_per_target.max(1) as u32,
        targets,
        chains,
        registered_shards,
    }
}
