//! Deterministic `PlacementGroup` (`gid = 0`) FSM implementing:
//! - Distinct-`HostId` per-drive `StorageTarget` registration & `boot_instance_id` restart fencing
//! - Permanent virtual `ChainId`s (rotated 3-host triplets; never deleted)
//! - `TailSyncing -> PromoteTailLearner` replica migration bumping `ChainEpoch`
//! - Gated content-immutable `2,048`-slot `AllocView` minting (`>= 20%` skew + `>= 1 h` cooldown)

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::{Mutex, RwLock};
use zulufs_common::{
    AllocView, CfId, ChainEntry, ChainEpoch, ChainId, ChainTable, CompleteProbationResp,
    DetachTailLearnerResp, EnrollTargetResp, GetChainTableResp, RegisterTargetResp,
    ReportFatalIoResp, ReportHealthAndWitnessResp, Result, TargetId, TargetInfo, TargetState,
    TryPivotRebuildResp, WireRpcError, ZulufsError, endpoint_host_part,
};
use zulufs_kv::{DirIndexStore, KvEngine, KvWriteBatch};

use crate::placement::autonomy::{
    ChainRetirementFence, EnrolledTargetIdentity, MAX_ADMIN_CONSUMED_AUTH_NONCES,
    MAX_RAFT_NONCES_PER_TARGET,
};
use crate::placement::fault_state::{
    ChainMemberStage, check_min_in_ratio, is_active_serving_state, is_fatal_media_errno,
};
use crate::placement::types::{AuthNonceScope, PlacementCmd, PlacementConfig, PlacementState};
use crate::raft_adaptor::{GroupCfHandles, GroupFsm, MetaRaftRequest, MetaRaftResponse};

const KEY_PLACEMENT_STATE: &[u8] = b"placement/state";
const PREFIX_ALLOC_VIEW: &[u8] = b"alloc_view/";
const PREFIX_AUTH_NONCE: &[u8] = b"placement/auth_nonce/";
const AUTH_NONCE_KEY_LEN: usize = PREFIX_AUTH_NONCE.len() + 21;

fn encode_alloc_view_key(id: u32) -> [u8; 15] {
    let mut out = [0u8; 15];
    out[0..11].copy_from_slice(PREFIX_ALLOC_VIEW);
    out[11..15].copy_from_slice(&id.to_be_bytes());
    out
}

fn encode_auth_nonce_key(scope: AuthNonceScope, nonce: &[u8; 16]) -> [u8; AUTH_NONCE_KEY_LEN] {
    let mut out = [0u8; AUTH_NONCE_KEY_LEN];
    let p = PREFIX_AUTH_NONCE.len();
    out[..p].copy_from_slice(PREFIX_AUTH_NONCE);
    match scope {
        AuthNonceScope::Admin => {
            out[p] = 0;
            out[p + 1..p + 5].copy_from_slice(&0u32.to_be_bytes());
        }
        AuthNonceScope::Target(tid) => {
            out[p] = 1;
            out[p + 1..p + 5].copy_from_slice(&tid.0.to_be_bytes());
        }
        AuthNonceScope::ClusterNode => {
            out[p] = 2;
            out[p + 1..p + 5].copy_from_slice(&0u32.to_be_bytes());
        }
    }
    out[p + 5..p + 21].copy_from_slice(nonce);
    out
}

fn decode_auth_nonce_key(key: &[u8]) -> Result<(AuthNonceScope, [u8; 16])> {
    let p = PREFIX_AUTH_NONCE.len();
    if key.len() != AUTH_NONCE_KEY_LEN || !key.starts_with(PREFIX_AUTH_NONCE) {
        return Err(ZulufsError::Codec(format!(
            "invalid auth nonce key length {}",
            key.len()
        )));
    }
    let id = u32::from_be_bytes(key[p + 1..p + 5].try_into().expect("4 bytes"));
    let scope = match key[p] {
        0 => AuthNonceScope::Admin,
        1 => AuthNonceScope::Target(TargetId(id)),
        2 => AuthNonceScope::ClusterNode,
        tag => {
            return Err(ZulufsError::Codec(format!(
                "invalid auth nonce scope tag {tag}"
            )));
        }
    };
    let nonce: [u8; 16] = key[p + 5..p + 21].try_into().expect("16 bytes");
    Ok((scope, nonce))
}

#[inline]
fn cap_for_raft_scope(scope: AuthNonceScope) -> usize {
    match scope {
        AuthNonceScope::Admin | AuthNonceScope::ClusterNode => MAX_ADMIN_CONSUMED_AUTH_NONCES,
        AuthNonceScope::Target(_) => MAX_RAFT_NONCES_PER_TARGET,
    }
}

#[derive(Default)]
struct ScopeNonceBucket {
    nonces: HashMap<[u8; 16], u64>,
    by_expiry: BTreeSet<(u64, [u8; 16])>,
}

#[derive(Default)]
struct AuthNonceLedger {
    scopes: HashMap<AuthNonceScope, ScopeNonceBucket>,
}

struct StagedNonceDelta {
    scope: AuthNonceScope,
    nonce: [u8; 16],
    expires_at_wall_ms: u64,
    pruned: Vec<(u64, [u8; 16])>,
}

fn apply_staged_nonce_delta(ledger: &mut AuthNonceLedger, delta: StagedNonceDelta) {
    let remove_bucket = if let Some(bucket) = ledger.scopes.get_mut(&delta.scope) {
        for (exp, old_nonce) in delta.pruned {
            bucket.by_expiry.remove(&(exp, old_nonce));
            if bucket.nonces.get(&old_nonce) == Some(&exp) {
                bucket.nonces.remove(&old_nonce);
            }
        }
        bucket.nonces.is_empty()
    } else {
        false
    };
    if remove_bucket {
        ledger.scopes.remove(&delta.scope);
    }
    let bucket = ledger.scopes.entry(delta.scope).or_default();
    if let Some(prev_exp) = bucket.nonces.insert(delta.nonce, delta.expires_at_wall_ms) {
        bucket.by_expiry.remove(&(prev_exp, delta.nonce));
    }
    bucket
        .by_expiry
        .insert((delta.expires_at_wall_ms, delta.nonce));
}

fn stage_nonce_delta_in_batch<B: KvWriteBatch>(
    batch: &mut B,
    state_cf: CfId,
    delta: &StagedNonceDelta,
) {
    for &(_exp, old_nonce) in &delta.pruned {
        let old_key = encode_auth_nonce_key(delta.scope, &old_nonce);
        batch.delete(state_cf, &old_key);
    }
    let new_key = encode_auth_nonce_key(delta.scope, &delta.nonce);
    batch.put(state_cf, &new_key, &delta.expires_at_wall_ms.to_le_bytes());
}

/// Thread-safe deterministic FSM for `PlacementGroup` (`gid = 0`).
pub struct PlacementFsm {
    config: PlacementConfig,
    state: RwLock<PlacementState>,
    /// Monotonic generation bumped under `state.write()` whenever `PlacementState` changes.
    state_gen: AtomicU64,
    /// Diagnostic counter tracking full `snapshot_state()` clones for DoS regression verification.
    snapshot_clone_count: AtomicU64,
    /// Per-scope cluster-wide single-use auth nonces persisted under `PREFIX_AUTH_NONCE`.
    nonces: RwLock<AuthNonceLedger>,
    /// Candidate state staged during `apply_command()` and swapped into `state` strictly in
    /// `post_commit()` so a failed `commit_batch` never diverges RAM from durable WAL.
    staged: Mutex<Option<PlacementState>>,
    /// Staged auth nonce delta swapped into `nonces` strictly in `post_commit()`.
    staged_nonce: Mutex<Option<StagedNonceDelta>>,
}

impl PlacementFsm {
    pub fn new(config: PlacementConfig) -> Self {
        Self {
            config,
            state: RwLock::new(PlacementState {
                next_chain_id: 1,
                ..PlacementState::default()
            }),
            state_gen: AtomicU64::new(1),
            snapshot_clone_count: AtomicU64::new(0),
            nonces: RwLock::new(AuthNonceLedger::default()),
            staged: Mutex::new(None),
            staged_nonce: Mutex::new(None),
        }
    }

    pub fn config(&self) -> PlacementConfig {
        self.config
    }

    #[inline]
    pub fn state_generation(&self) -> u64 {
        self.state_gen.load(Ordering::Acquire)
    }

    /// Runs `f` against a shared `&PlacementState` read guard with zero heap cloning.
    #[inline]
    pub fn with_state<R>(&self, f: impl FnOnce(&PlacementState) -> R) -> R {
        let g = self.state.read();
        f(&g)
    }

    #[doc(hidden)]
    #[inline]
    pub fn debug_snapshot_state_calls(&self) -> u64 {
        self.snapshot_clone_count.load(Ordering::Relaxed)
    }

    pub fn snapshot_chain_table(&self) -> (ChainTable, u32) {
        let g = self.state.read();
        (g.chain_table.clone(), g.active_alloc_view_id)
    }

    pub fn get_alloc_view(&self, id: u32) -> Option<AllocView> {
        self.state.read().alloc_views.get(&id).cloned()
    }

    pub fn has_consumed_auth_nonce(&self, scope: AuthNonceScope, nonce: &[u8; 16]) -> bool {
        self.nonces
            .read()
            .scopes
            .get(&scope)
            .is_some_and(|b| b.nonces.contains_key(nonce))
    }

    fn prepare_auth_nonce(
        &self,
        scope: AuthNonceScope,
        nonce: [u8; 16],
        expires_at_wall_ms: u64,
        proposed_ts_ms: u64,
    ) -> Result<StagedNonceDelta> {
        if nonce == [0u8; 16] {
            return Err(ZulufsError::PermissionDenied(
                "control-plane auth nonce must be non-zero".into(),
            ));
        }
        let guard = self.nonces.read();
        let mut pruned = Vec::new();
        let mut cur_len = 0usize;
        if let Some(bucket) = guard.scopes.get(&scope) {
            if bucket.nonces.contains_key(&nonce) {
                return Err(ZulufsError::PermissionDenied(
                    "replayed control-plane auth nonce rejected".into(),
                ));
            }
            cur_len = bucket.nonces.len();
            for &(exp, old_nonce) in &bucket.by_expiry {
                if exp < proposed_ts_ms {
                    pruned.push((exp, old_nonce));
                } else {
                    break;
                }
            }
        }
        let remaining = cur_len.saturating_sub(pruned.len());
        if remaining >= cap_for_raft_scope(scope) {
            return Err(ZulufsError::Busy(format!(
                "cluster-wide control-plane auth nonce cache full for scope {scope:?}"
            )));
        }
        Ok(StagedNonceDelta {
            scope,
            nonce,
            expires_at_wall_ms,
            pruned,
        })
    }

    pub fn active_target_ids(&self) -> Vec<TargetId> {
        self.state
            .read()
            .chain_table
            .targets
            .iter()
            .filter_map(|(id, info)| {
                matches!(
                    info.state,
                    TargetState::HealthyActive
                        | TargetState::DegradedSlow
                        | TargetState::ProbationCatchUp
                        | TargetState::TailSyncing
                )
                .then_some(*id)
            })
            .collect()
    }

    pub fn snapshot_state(&self) -> PlacementState {
        self.snapshot_clone_count.fetch_add(1, Ordering::Relaxed);
        self.state.read().clone()
    }

    /// Direct deterministic FSM application helper for unit tests and Raft apply path.
    pub fn apply_cmd_for_test(&self, cmd: PlacementCmd, proposed_ts_ms: u64) -> Result<Vec<u8>> {
        match cmd {
            PlacementCmd::ConsumeAuthNonce {
                scope,
                nonce,
                expires_at_wall_ms,
            } => {
                let delta =
                    self.prepare_auth_nonce(scope, nonce, expires_at_wall_ms, proposed_ts_ms)?;
                apply_staged_nonce_delta(&mut self.nonces.write(), delta);
                Ok(Vec::new())
            }
            PlacementCmd::WithAuthNonce {
                scope,
                nonce,
                expires_at_wall_ms,
                inner,
            } => {
                let delta =
                    self.prepare_auth_nonce(scope, nonce, expires_at_wall_ms, proposed_ts_ms)?;
                let mut candidate = self.state.read().clone();
                match self.apply_inner(&mut candidate, *inner, proposed_ts_ms) {
                    Ok((resp, _)) => {
                        {
                            let mut w = self.state.write();
                            *w = candidate;
                            self.state_gen.fetch_add(1, Ordering::Release);
                        }
                        apply_staged_nonce_delta(&mut self.nonces.write(), delta);
                        Ok(resp)
                    }
                    Err(err) => {
                        apply_staged_nonce_delta(&mut self.nonces.write(), delta);
                        Err(err)
                    }
                }
            }
            other => {
                let mut candidate = self.state.read().clone();
                let (resp, _) = self.apply_inner(&mut candidate, other, proposed_ts_ms)?;
                {
                    let mut w = self.state.write();
                    *w = candidate;
                    self.state_gen.fetch_add(1, Ordering::Release);
                }
                Ok(resp)
            }
        }
    }

    fn apply_inner(
        &self,
        st: &mut PlacementState,
        cmd: PlacementCmd,
        proposed_ts_ms: u64,
    ) -> Result<(Vec<u8>, Option<AllocView>)> {
        let mut newly_minted_view: Option<AllocView> = None;
        let fcfg = self.config.fault;

        match cmd {
            PlacementCmd::RegisterTarget(req) => {
                if req.endpoint.trim().is_empty() {
                    return Err(ZulufsError::InvalidArgument(
                        "RegisterTarget endpoint must not be empty".into(),
                    ));
                }
                if let Some((&other_tid, _)) = st
                    .chain_table
                    .targets
                    .iter()
                    .find(|&(&tid, t)| tid != req.target_id && t.endpoint == req.endpoint)
                {
                    return Err(ZulufsError::PermissionDenied(format!(
                        "endpoint {} is already bound to {:?}",
                        req.endpoint, other_tid
                    )));
                }
                if let Some((&other_raw, _)) =
                    st.ext.enrolled_targets.iter().find(|&(&raw_tid, e)| {
                        TargetId(raw_tid) != req.target_id && e.endpoint == req.endpoint
                    })
                {
                    return Err(ZulufsError::PermissionDenied(format!(
                        "endpoint {} is already enrolled for TargetId({other_raw})",
                        req.endpoint
                    )));
                }

                let prev_enrolled = st.ext.enrolled_targets.get(&req.target_id.0).cloned();
                if let Some(ref enrolled) = prev_enrolled {
                    if enrolled.host_id != req.host_id || enrolled.rack_id != req.rack_id {
                        return Err(ZulufsError::PermissionDenied(format!(
                            "{:?} identity mismatch: claimed ({:?}, {:?}) != bound ({:?}, {:?})",
                            req.target_id,
                            req.host_id,
                            req.rack_id,
                            enrolled.host_id,
                            enrolled.rack_id
                        )));
                    }
                    let ep_ok = if enrolled.operator_locked {
                        enrolled.endpoint == req.endpoint
                    } else {
                        endpoint_host_part(&enrolled.endpoint) == endpoint_host_part(&req.endpoint)
                    };
                    if !ep_ok {
                        return Err(ZulufsError::PermissionDenied(format!(
                            "{:?} endpoint {} does not match bound identity {}",
                            req.target_id, req.endpoint, enrolled.endpoint
                        )));
                    }
                } else if self.config.require_target_enrollment {
                    return Err(ZulufsError::PermissionDenied(format!(
                        "{:?} is not enrolled in PlacementGroup target allowlist",
                        req.target_id
                    )));
                }

                let prev_opt = st.chain_table.targets.get(&req.target_id).cloned();
                if let Some(ref prev) = prev_opt {
                    if prev.host_id != req.host_id || prev.rack_id != req.rack_id {
                        return Err(ZulufsError::PermissionDenied(format!(
                            "cannot hijack existing {:?} ({:?}, {:?}) with ({:?}, {:?})",
                            req.target_id, prev.host_id, prev.rack_id, req.host_id, req.rack_id
                        )));
                    }
                    if req.boot_instance_id < prev.boot_instance_id {
                        return Err(ZulufsError::PermissionDenied(format!(
                            "stale RegisterTarget boot_instance_id {} < current {} for {:?}",
                            req.boot_instance_id, prev.boot_instance_id, req.target_id
                        )));
                    }
                }
                let operator_locked = prev_enrolled.as_ref().is_some_and(|e| e.operator_locked);
                st.ext.enrolled_targets.insert(
                    req.target_id.0,
                    EnrolledTargetIdentity {
                        target_id: req.target_id,
                        host_id: req.host_id,
                        rack_id: req.rack_id,
                        endpoint: req.endpoint.clone(),
                        operator_locked,
                    },
                );

                let restarted = prev_opt
                    .as_ref()
                    .is_some_and(|prev| prev.boot_instance_id != req.boot_instance_id);
                let was_evicted = prev_opt
                    .as_ref()
                    .is_some_and(|prev| prev.state == TargetState::EvictedRebuilding);
                let returning_from_transient = prev_opt
                    .as_ref()
                    .is_some_and(|prev| prev.state == TargetState::TransientSuspect);

                let initial_state = if prev_opt.is_none() {
                    TargetState::HealthyActive
                } else if was_evicted {
                    // P1-1: Evicted/hard-EIO/decommissioned targets stay `EvictedRebuilding` on
                    // restart and must pass `TryPivotRebuild` 4-Gate checks to re-enter service!
                    TargetState::EvictedRebuilding
                } else if restarted || returning_from_transient {
                    TargetState::ProbationCatchUp
                } else {
                    prev_opt
                        .as_ref()
                        .map_or(TargetState::HealthyActive, |p| p.state)
                };

                let info = TargetInfo {
                    target_id: req.target_id,
                    host_id: req.host_id,
                    rack_id: req.rack_id,
                    endpoint: req.endpoint,
                    state: initial_state,
                    capacity_bytes: req.total_bytes,
                    free_bytes: req.free_bytes,
                    boot_instance_id: req.boot_instance_id,
                };
                st.chain_table.targets.insert(req.target_id, info);
                let total_targets = st.chain_table.targets.len().max(1);
                let rack_targets = count_targets_in_rack(&st.chain_table.targets, req.rack_id);

                {
                    let flap_rec = st.fault.flap.entry(req.target_id.0).or_default();
                    if !was_evicted {
                        flap_rec.fenced_since_ms = None;
                    }
                    if flap_rec.soak_healthy_since_ms.is_none()
                        || restarted
                        || returning_from_transient
                    {
                        flap_rec.soak_healthy_since_ms = Some(proposed_ts_ms);
                    }
                }

                if restarted {
                    st.ext.invalidate_original_delta_estimates(req.target_id);
                }

                if !was_evicted && (restarted || returning_from_transient) {
                    if restarted {
                        st.fault.perseus.remove(&req.target_id.0);
                        st.fault.record_flap(
                            req.target_id,
                            req.rack_id,
                            rack_targets,
                            total_targets,
                            proposed_ts_ms,
                            &fcfg,
                        );
                    }
                    if st.ext.is_draining_or_drained(req.target_id) {
                        if let Some(minted) = fence_restarted_draining_target(
                            st,
                            req.target_id,
                            self.config,
                            proposed_ts_ms,
                        ) {
                            newly_minted_view = Some(minted);
                        }
                    } else {
                        rejoin_target_on_chains(st, req.target_id, self.config.replication_factor);
                    }
                }

                // Form initial or incremental scale-out virtual chains once `>= replication_factor` distinct hosts exist.
                let formed_new = crate::placement::autonomy::maybe_expand_chains(st, self.config)?;
                if formed_new {
                    newly_minted_view = crate::placement::autonomy::mint_alloc_view_drain_aware(
                        st,
                        proposed_ts_ms,
                    )?;
                }
                st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);

                let resp = RegisterTargetResp {
                    chain_table: st.chain_table.clone(),
                    active_alloc_view_id: st.active_alloc_view_id,
                };
                let bytes = zulufs_common::encode_compact(&resp)?;
                Ok((bytes, newly_minted_view))
            }
            PlacementCmd::UpdateTargetCapacity {
                target_id,
                boot_instance_id,
                free_bytes,
                total_bytes,
            } => {
                let total_targets = st.chain_table.targets.len().max(1);
                let Some(prev) = st.chain_table.targets.get(&target_id).cloned() else {
                    return Err(ZulufsError::EntryNotFound(format!(
                        "unregistered StorageTarget {target_id:?}"
                    )));
                };
                let restarted = prev.boot_instance_id != boot_instance_id;
                if restarted {
                    st.ext.invalidate_original_delta_estimates(target_id);
                }
                let info = st.chain_table.targets.get_mut(&target_id).expect("checked");
                info.boot_instance_id = boot_instance_id;
                info.free_bytes = free_bytes;
                info.capacity_bytes = total_bytes;

                if info.state == TargetState::EvictedRebuilding {
                    // Evicted targets are allowed to soak healthy heartbeats (`4-Gate` Gate 3)
                    // WITHOUT flipping back to `HealthyActive` or rejoining chains silently!
                    let flap_rec = st.fault.flap.entry(target_id.0).or_default();
                    if flap_rec.soak_healthy_since_ms.is_none() || restarted {
                        flap_rec.soak_healthy_since_ms = Some(proposed_ts_ms);
                    }
                    let resp = GetChainTableResp {
                        chain_table: st.chain_table.clone(),
                        active_alloc_view_id: st.active_alloc_view_id,
                    };
                    let bytes = zulufs_common::encode_compact(&resp)?;
                    return Ok((bytes, None));
                }

                let returning_from_transient = prev.state == TargetState::TransientSuspect;
                if restarted || returning_from_transient {
                    let rack_id = prev.rack_id;
                    let rack_targets = count_targets_in_rack(&st.chain_table.targets, rack_id);
                    if restarted {
                        st.fault.perseus.remove(&target_id.0);
                        st.fault.record_flap(
                            target_id,
                            rack_id,
                            rack_targets,
                            total_targets,
                            proposed_ts_ms,
                            &fcfg,
                        );
                    }
                    {
                        let rec = st.fault.flap.entry(target_id.0).or_default();
                        rec.fenced_since_ms = None;
                        rec.soak_healthy_since_ms = Some(proposed_ts_ms);
                    }
                    if st.ext.is_draining_or_drained(target_id) {
                        if let Some(minted) = fence_restarted_draining_target(
                            st,
                            target_id,
                            self.config,
                            proposed_ts_ms,
                        ) {
                            newly_minted_view = Some(minted);
                        }
                    } else {
                        if let Some(tmut) = st.chain_table.targets.get_mut(&target_id) {
                            tmut.state = TargetState::ProbationCatchUp;
                        }
                        rejoin_target_on_chains(st, target_id, self.config.replication_factor);
                    }
                    st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
                }

                let formed_new = crate::placement::autonomy::maybe_expand_chains(st, self.config)?;
                if formed_new {
                    st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
                    newly_minted_view = crate::placement::autonomy::mint_alloc_view_drain_aware(
                        st,
                        proposed_ts_ms,
                    )?;
                } else if should_mint_skew_alloc_view(st, self.config, proposed_ts_ms) {
                    newly_minted_view = crate::placement::autonomy::mint_alloc_view_drain_aware(
                        st,
                        proposed_ts_ms,
                    )?;
                }
                let resp = GetChainTableResp {
                    chain_table: st.chain_table.clone(),
                    active_alloc_view_id: st.active_alloc_view_id,
                };
                let bytes = zulufs_common::encode_compact(&resp)?;
                Ok((bytes, newly_minted_view))
            }
            PlacementCmd::FenceExpiredTargets { target_ids } => {
                let mut changed = false;
                for tid in target_ids {
                    if fence_target_transient_suspect(
                        st,
                        tid,
                        proposed_ts_ms,
                        self.config.replication_factor,
                        &fcfg,
                    ) {
                        changed = true;
                    }
                }
                if changed {
                    st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
                }
                Ok((Vec::new(), None))
            }
            PlacementCmd::EscalateOfflineTargets => {
                let mut to_evict = Vec::new();
                for (&tid, info) in &st.chain_table.targets {
                    if info.state == TargetState::TransientSuspect
                        && let Some(rec) = st.fault.flap.get(&tid.0)
                        && let Some(since) = rec.fenced_since_ms
                        && proposed_ts_ms.saturating_sub(since) >= fcfg.evict_after_offline_ms
                    {
                        to_evict.push(tid);
                    }
                }
                let mut changed = false;
                for tid in to_evict {
                    let active_fleet = crate::placement::autonomy::active_fleet_targets(st);
                    if check_min_in_ratio(&active_fleet, tid, &fcfg) {
                        if let Some(info) = st.chain_table.targets.get_mut(&tid) {
                            info.state = TargetState::EvictedRebuilding;
                            changed = true;
                        }
                        if let Some(rec) = st.fault.flap.get_mut(&tid.0) {
                            rec.soak_healthy_since_ms = None;
                        }
                        let affected_cids: Vec<ChainId> = st
                            .fault
                            .chain_stages
                            .iter()
                            .filter_map(|(&raw_cid, m)| {
                                m.contains_key(&tid.0).then_some(ChainId(raw_cid))
                            })
                            .collect();
                        for cid in affected_cids {
                            st.ext.record_evicted_from_chain(cid, tid);
                        }
                    }
                }
                if changed {
                    st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
                }
                let resp = GetChainTableResp {
                    chain_table: st.chain_table.clone(),
                    active_alloc_view_id: st.active_alloc_view_id,
                };
                let bytes = zulufs_common::encode_compact(&resp)?;
                Ok((bytes, None))
            }
            PlacementCmd::ReportHealthAndWitness(req) => {
                let Some(reporter) = st.chain_table.targets.get(&req.reporter_target_id).cloned()
                else {
                    return Err(ZulufsError::EntryNotFound(format!(
                        "unregistered reporter {:?}",
                        req.reporter_target_id
                    )));
                };
                // P1-8: Ignore stale pre-reboot health/witness reports cleanly!
                if req.boot_instance_id != reporter.boot_instance_id {
                    let resp = ReportHealthAndWitnessResp {
                        chain_table: st.chain_table.clone(),
                        active_alloc_view_id: st.active_alloc_view_id,
                    };
                    let bytes = zulufs_common::encode_compact(&resp)?;
                    return Ok((bytes, None));
                }
                let mut table_changed = false;

                // 1. Perseus QD-normalized latency evaluation (`4x -> DegradedSlow`, `<2x 10s -> HealthyActive`, `>3s & >=8x -> TransientSuspect`).
                let active_fleet_perseus = crate::placement::autonomy::active_fleet_targets(st);
                if is_active_serving_state(reporter.state)
                    && let Some(next_state) = st.fault.evaluate_perseus(
                        req.reporter_target_id,
                        reporter.state,
                        req.p99_local_us,
                        req.queue_depth,
                        proposed_ts_ms,
                        &active_fleet_perseus,
                        &fcfg,
                    )
                {
                    match next_state {
                        TargetState::DegradedSlow | TargetState::HealthyActive => {
                            if let Some(info) =
                                st.chain_table.targets.get_mut(&req.reporter_target_id)
                            {
                                // ADR-0012: `DegradedSlow` / recovery causes `0` ChainEpoch bumps!
                                info.state = next_state;
                                table_changed = true;
                            }
                        }
                        TargetState::TransientSuspect
                            if fence_target_transient_suspect(
                                st,
                                req.reporter_target_id,
                                proposed_ts_ms,
                                self.config.replication_factor,
                                &fcfg,
                            ) =>
                        {
                            st.fault.record_fence_event(proposed_ts_ms);
                            table_changed = true;
                        }
                        _ => {}
                    }
                }

                // 2. Panorama 2-rack witness cross-check & asymmetric-observer blame inversion.
                // Enforce `min_up_ratio` and `<= 1%/min` rate limit incrementally per target (`P1-4`)!
                // Use authoritative `reporter.rack_id` from ChainTable rather than caller-supplied rack (`A-P2-8`).
                if !req.peer_witnesses.is_empty() {
                    let active_fleet_pan = crate::placement::autonomy::active_fleet_targets(st);
                    let candidates = st.fault.evaluate_panorama(
                        req.reporter_target_id,
                        reporter.rack_id,
                        &req.peer_witnesses,
                        proposed_ts_ms,
                        &active_fleet_pan,
                        &fcfg,
                    );
                    for tid in candidates {
                        let active_now = crate::placement::autonomy::active_fleet_targets(st);
                        let total = active_now.len();
                        if crate::placement::fault_state::check_min_up_ratio(
                            &active_now,
                            tid,
                            &fcfg,
                        ) && st
                            .fault
                            .allow_rate_limited_fence(total, proposed_ts_ms, &fcfg)
                            && fence_target_transient_suspect(
                                st,
                                tid,
                                proposed_ts_ms,
                                self.config.replication_factor,
                                &fcfg,
                            )
                        {
                            st.fault.record_fence_event(proposed_ts_ms);
                            table_changed = true;
                        }
                    }
                }

                if table_changed {
                    st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
                }
                let resp = ReportHealthAndWitnessResp {
                    chain_table: st.chain_table.clone(),
                    active_alloc_view_id: st.active_alloc_view_id,
                };
                let bytes = zulufs_common::encode_compact(&resp)?;
                Ok((bytes, None))
            }
            PlacementCmd::ReportFatalIo(req) => {
                let Some(info) = st.chain_table.targets.get(&req.target_id).cloned() else {
                    return Err(ZulufsError::EntryNotFound(format!(
                        "unregistered target {:?}",
                        req.target_id
                    )));
                };
                let mut fenced = false;
                let active_fleet = crate::placement::autonomy::active_fleet_targets(st);
                if req.boot_instance_id == info.boot_instance_id
                    && is_fatal_media_errno(req.errno_code)
                    && info.state != TargetState::EvictedRebuilding
                    && check_min_in_ratio(&active_fleet, req.target_id, &fcfg)
                {
                    let rf = self.config.replication_factor.max(1);
                    let mut affected_cids: Vec<ChainId> = st
                        .chain_table
                        .chains
                        .values()
                        .filter(|c| c.members.contains(&req.target_id))
                        .map(|c| c.chain_id)
                        .collect();
                    let mut spare_learner_cids: Vec<ChainId> = Vec::new();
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
                        let is_tail = chain.tail_learner == Some(req.target_id);
                        let is_standby = st
                            .fault
                            .chain_pivots
                            .get(&cid.0)
                            .is_some_and(|pv| pv.standby_replacement == Some(req.target_id));
                        if let Some(plan) = plan_for_target {
                            if plan.replace_member == req.target_id && chain.members.len() < rf {
                                affected_cids.push(cid);
                            } else {
                                spare_learner_cids.push(cid);
                            }
                        } else if has_stage || is_tail || is_standby {
                            let other_missing =
                                st.ext.evicted_missing.get(&cid.0).is_some_and(|v| {
                                    v.iter()
                                        .any(|&t| t != req.target_id && !chain.members.contains(&t))
                                }) || st.fault.chain_stages.get(&cid.0).is_some_and(|m| {
                                    m.keys().any(|&raw_t| {
                                        let t = TargetId(raw_t);
                                        t != req.target_id && !chain.members.contains(&t)
                                    })
                                });
                            if has_stage
                                && !is_standby
                                && chain.members.len() < rf
                                && !st.ext.healing_plans.contains_key(&cid.0)
                                && !other_missing
                            {
                                affected_cids.push(cid);
                            } else {
                                spare_learner_cids.push(cid);
                            }
                        }
                    }
                    if let Some(tmut) = st.chain_table.targets.get_mut(&req.target_id) {
                        tmut.state = TargetState::EvictedRebuilding;
                    }
                    st.fault.perseus.remove(&req.target_id.0);
                    remove_target_from_chains(st, req.target_id, self.config.replication_factor);
                    st.fault
                        .flap
                        .entry(req.target_id.0)
                        .or_default()
                        .soak_healthy_since_ms = None;
                    st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
                    let min_safe_ep = st.chain_table.table_epoch;
                    for cid in affected_cids {
                        st.ext.record_evicted_from_chain(cid, req.target_id);
                    }
                    for cid in spare_learner_cids {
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
                        st.ext.queue_pending_purge(req.target_id, cid, min_safe_ep);
                    }
                    fenced = true;
                }
                let resp = ReportFatalIoResp {
                    fenced,
                    chain_table: st.chain_table.clone(),
                    active_alloc_view_id: st.active_alloc_view_id,
                };
                let bytes = zulufs_common::encode_compact(&resp)?;
                Ok((bytes, None))
            }
            PlacementCmd::TryPivotRebuild(req) => {
                let chain = st
                    .chain_table
                    .chains
                    .get(&req.chain_id)
                    .ok_or_else(|| {
                        ZulufsError::EntryNotFound(format!("chain {:?} not found", req.chain_id))
                    })?
                    .clone();
                if !st.chain_table.targets.contains_key(&req.original_target) {
                    return Err(ZulufsError::EntryNotFound(format!(
                        "original target {:?} not found",
                        req.original_target
                    )));
                }
                let pivot = st
                    .fault
                    .chain_pivots
                    .get(&req.chain_id.0)
                    .cloned()
                    .unwrap_or_default();

                let (suppressed, _) =
                    st.fault
                        .is_suppressed(req.original_target, proposed_ts_ms, &fcfg);
                let soak_elapsed_ms = st
                    .fault
                    .flap
                    .get(&req.original_target.0)
                    .and_then(|r| r.soak_healthy_since_ms)
                    .map_or(0, |s| proposed_ts_ms.saturating_sub(s));

                let orig_host_conflict = st
                    .chain_table
                    .targets
                    .get(&req.original_target)
                    .is_some_and(|orig| {
                        chain.members.iter().any(|m| {
                            st.chain_table
                                .targets
                                .get(m)
                                .is_some_and(|mt| mt.host_id == orig.host_id)
                        })
                    });

                let (pivoted, reason) = if pivot.pivot_count > 0 {
                    (false, "gate 1 failed: pivot already executed once".into())
                } else if st.ext.is_draining_or_drained(req.original_target) {
                    (
                        false,
                        "gate 3 failed: original target was administratively drained".into(),
                    )
                } else if orig_host_conflict {
                    (
                        false,
                        "gate 3 failed: original target shares host with active chain member"
                            .into(),
                    )
                } else if req.replacement_target == req.original_target
                    || req.replacement_progress_pct >= 70
                    || chain.tail_learner == Some(req.replacement_target)
                    || chain.members.contains(&req.replacement_target)
                {
                    (
                        false,
                        "gate 2 failed: replacement equals original, progress >= 70%, or already attached/serving"
                            .into(),
                    )
                } else if suppressed || soak_elapsed_ms < fcfg.pivot_original_soak_ms {
                    (
                        false,
                        format!(
                            "gate 3 failed: original suppressed={suppressed} soak_ms={soak_elapsed_ms} < {}",
                            fcfg.pivot_original_soak_ms
                        ),
                    )
                } else if req.replacement_remaining_bytes
                    < req
                        .original_delta_bytes
                        .saturating_add(fcfg.pivot_min_savings_bytes)
                {
                    (
                        false,
                        "gate 4 failed: insufficient byte savings (< 256 GiB)".into(),
                    )
                } else {
                    // All 4 gates passed! Execute single-shot pivot and freeze replacement as standby.
                    let entry = st.fault.chain_pivots.entry(req.chain_id.0).or_default();
                    entry.pivot_count = 1;
                    entry.standby_replacement = Some(req.replacement_target);
                    entry.pivoted_to_original = Some(req.original_target);
                    st.fault.set_chain_stage(
                        req.chain_id,
                        req.original_target,
                        ChainMemberStage::CatchUp4a,
                    );
                    if let Some(orig) = st.chain_table.targets.get_mut(&req.original_target)
                        && matches!(
                            orig.state,
                            TargetState::EvictedRebuilding | TargetState::TransientSuspect
                        )
                    {
                        orig.state = TargetState::ProbationCatchUp;
                    }
                    st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
                    crate::placement::autonomy::on_explicit_pivot_succeeded(st, &req);
                    (
                        true,
                        "pivoted to original target; replacement frozen as standby".into(),
                    )
                };

                let resp = TryPivotRebuildResp {
                    pivoted,
                    reason,
                    chain_table: st.chain_table.clone(),
                    active_alloc_view_id: st.active_alloc_view_id,
                };
                let bytes = zulufs_common::encode_compact(&resp)?;
                Ok((bytes, None))
            }
            PlacementCmd::CompleteProbation(req) => {
                let chain = st
                    .chain_table
                    .chains
                    .get(&req.chain_id)
                    .ok_or_else(|| {
                        ZulufsError::EntryNotFound(format!("chain {:?} not found", req.chain_id))
                    })?
                    .clone();
                let target_info = st
                    .chain_table
                    .targets
                    .get(&req.target_id)
                    .ok_or_else(|| {
                        ZulufsError::EntryNotFound(format!("target {:?} not found", req.target_id))
                    })?
                    .clone();
                if matches!(
                    target_info.state,
                    TargetState::TransientSuspect
                        | TargetState::EvictedRebuilding
                        | TargetState::DegradedSlow
                ) {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "target {:?} in state {:?} cannot complete probation",
                        req.target_id, target_info.state
                    )));
                }
                if req.residual_delta_bytes >= fcfg.probation_max_residual_bytes {
                    let resp = CompleteProbationResp {
                        attached: false,
                        retry_after_ms: 1_000,
                        chain_table: st.chain_table.clone(),
                        active_alloc_view_id: st.active_alloc_view_id,
                    };
                    let bytes = zulufs_common::encode_compact(&resp)?;
                    return Ok((bytes, None));
                }

                let active_cnt = count_active_chain_members(st, &chain);
                let preempt_timer = active_cnt < 2 && chain.last_serving.contains(&req.target_id);
                let (suppressed, wait_ms) =
                    st.fault.is_suppressed(req.target_id, proposed_ts_ms, &fcfg);
                if suppressed && !preempt_timer {
                    let resp = CompleteProbationResp {
                        attached: false,
                        retry_after_ms: wait_ms.max(1),
                        chain_table: st.chain_table.clone(),
                        active_alloc_view_id: st.active_alloc_view_id,
                    };
                    let bytes = zulufs_common::encode_compact(&resp)?;
                    return Ok((bytes, None));
                }

                let replacing_draining = st.ext.is_authorized_drain_replacement(
                    req.chain_id,
                    req.target_id,
                    &chain.members,
                );
                let revoked_by_plan_or_pivot = st.ext.is_draining_or_drained(req.target_id)
                    || st
                        .ext
                        .healing_plans
                        .get(&req.chain_id.0)
                        .is_some_and(|p| p.learner_target != req.target_id)
                    || st
                        .fault
                        .chain_pivots
                        .get(&req.chain_id.0)
                        .is_some_and(|pv| pv.standby_replacement == Some(req.target_id))
                    || st.ext.has_pending_purge(req.target_id, req.chain_id);
                if revoked_by_plan_or_pivot
                    || (chain.members.len() >= self.config.replication_factor
                        && !replacing_draining)
                {
                    // Revoked/pivoted standby learner OR chain is already at full replication factor:
                    // clear stale CatchUp4a stage and refuse attachment (`P1-5`, `A-P2-1`).
                    st.fault.remove_chain_stage(req.chain_id, req.target_id);
                    if let Some(tmut) = st.chain_table.targets.get_mut(&req.target_id) {
                        let fallback = if tmut.state == TargetState::DegradedSlow {
                            TargetState::DegradedSlow
                        } else if st
                            .fault
                            .chain_stages
                            .values()
                            .any(|m| m.contains_key(&req.target_id.0))
                        {
                            TargetState::ProbationCatchUp
                        } else {
                            TargetState::HealthyActive
                        };
                        let next_state = st
                            .fault
                            .compute_global_recovery_state(req.target_id, fallback);
                        if tmut.state != next_state {
                            tmut.state = next_state;
                            st.chain_table.table_epoch =
                                st.chain_table.table_epoch.saturating_add(1);
                        }
                    }
                    let resp = CompleteProbationResp {
                        attached: false,
                        retry_after_ms: 0,
                        chain_table: st.chain_table.clone(),
                        active_alloc_view_id: st.active_alloc_view_id,
                    };
                    let bytes = zulufs_common::encode_compact(&resp)?;
                    return Ok((bytes, None));
                }

                attach_tail_learner(st, req.chain_id, req.target_id)?;
                let resp = CompleteProbationResp {
                    attached: true,
                    retry_after_ms: 0,
                    chain_table: st.chain_table.clone(),
                    active_alloc_view_id: st.active_alloc_view_id,
                };
                let bytes = zulufs_common::encode_compact(&resp)?;
                Ok((bytes, None))
            }
            PlacementCmd::DetachTailLearner(req) => {
                let chain = st
                    .chain_table
                    .chains
                    .get_mut(&req.chain_id)
                    .ok_or_else(|| {
                        ZulufsError::EntryNotFound(format!("chain {:?} not found", req.chain_id))
                    })?;
                let mut detached = false;
                if chain.tail_learner == Some(req.learner_target) {
                    chain.tail_learner = None;
                    chain.chain_epoch = ChainEpoch(chain.chain_epoch.0.saturating_add(1));
                    detached = true;
                }
                if detached {
                    let total_targets = st.chain_table.targets.len().max(1);
                    let rack_id = st
                        .chain_table
                        .targets
                        .get(&req.learner_target)
                        .map_or(zulufs_common::RackId(0), |t| t.rack_id);
                    let rack_targets = count_targets_in_rack(&st.chain_table.targets, rack_id);
                    st.fault.record_flap(
                        req.learner_target,
                        rack_id,
                        rack_targets,
                        total_targets,
                        proposed_ts_ms,
                        &fcfg,
                    );
                    detach_learner_to_4a(st, req.chain_id, req.learner_target);
                    if st
                        .ext
                        .fenced_retiring_members
                        .get(&req.chain_id.0)
                        .is_some_and(|f| !f.revoke_target_lease)
                    {
                        st.ext.fenced_retiring_members.remove(&req.chain_id.0);
                    }
                    st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
                }
                let resp = DetachTailLearnerResp {
                    detached,
                    chain_table: st.chain_table.clone(),
                    active_alloc_view_id: st.active_alloc_view_id,
                };
                let bytes = zulufs_common::encode_compact(&resp)?;
                Ok((bytes, None))
            }
            PlacementCmd::BeginTailLearnerSync(req) => {
                let learner_info = st
                    .chain_table
                    .targets
                    .get(&req.learner_target)
                    .ok_or_else(|| {
                        ZulufsError::EntryNotFound(format!(
                            "learner target {:?} not found",
                            req.learner_target
                        ))
                    })?
                    .clone();
                if !matches!(
                    learner_info.state,
                    TargetState::HealthyActive
                        | TargetState::ProbationCatchUp
                        | TargetState::TailSyncing
                ) || st.ext.is_draining_or_drained(req.learner_target)
                {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "learner target {:?} is not eligible for TailSyncing (state={:?})",
                        req.learner_target, learner_info.state
                    )));
                }
                if st
                    .ext
                    .healing_plans
                    .get(&req.chain_id.0)
                    .is_some_and(|p| p.learner_target != req.learner_target)
                    || st
                        .fault
                        .chain_pivots
                        .get(&req.chain_id.0)
                        .is_some_and(|pv| pv.standby_replacement == Some(req.learner_target))
                {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "learner {:?} authority on {:?} was superseded by another healing plan",
                        req.learner_target, req.chain_id
                    )));
                }
                let chain = st
                    .chain_table
                    .chains
                    .get(&req.chain_id)
                    .ok_or_else(|| {
                        ZulufsError::EntryNotFound(format!("chain {:?} not found", req.chain_id))
                    })?
                    .clone();
                let active_cnt = count_active_chain_members(st, &chain);
                let preempt_timer =
                    active_cnt < 2 && chain.last_serving.contains(&req.learner_target);
                let (suppressed, wait_ms) =
                    st.fault
                        .is_suppressed(req.learner_target, proposed_ts_ms, &fcfg);
                if suppressed && !preempt_timer {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "learner {:?} is flap-suppressed for {wait_ms} ms",
                        req.learner_target
                    )));
                }
                attach_tail_learner(st, req.chain_id, req.learner_target)?;

                let resp = GetChainTableResp {
                    chain_table: st.chain_table.clone(),
                    active_alloc_view_id: st.active_alloc_view_id,
                };
                let bytes = zulufs_common::encode_compact(&resp)?;
                Ok((bytes, None))
            }
            PlacementCmd::PromoteTailLearner(req) => {
                let chain = st
                    .chain_table
                    .chains
                    .get(&req.chain_id)
                    .ok_or_else(|| {
                        ZulufsError::EntryNotFound(format!("chain {:?} not found", req.chain_id))
                    })?
                    .clone();
                if let Some(exp_ep) = req.expected_chain_epoch
                    && chain.chain_epoch != exp_ep
                {
                    return Err(ZulufsError::StaleChainEpoch {
                        expected: chain.chain_epoch,
                        actual: exp_ep,
                    });
                }
                let learner = chain.tail_learner.ok_or_else(|| {
                    ZulufsError::InvalidArgument(format!(
                        "chain {:?} has no active TailSyncing learner",
                        req.chain_id
                    ))
                })?;
                if st.ext.is_draining_or_drained(learner)
                    || st.ext.healing_plans.get(&req.chain_id.0).is_some_and(|p| {
                        p.learner_target != learner || p.replace_member != req.replace_member
                    })
                    || st
                        .fault
                        .chain_pivots
                        .get(&req.chain_id.0)
                        .is_some_and(|pv| pv.standby_replacement == Some(learner))
                {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "tail learner {:?} / replace_member {:?} authority on {:?} was revoked or mismatched",
                        learner, req.replace_member, req.chain_id
                    )));
                }
                // A-P0-1: Refuse promoting a `TailLearner` into a `0`-active-member chain so a
                // stale learner can NEVER bypass `LASTSRV` Head reformation!
                if count_active_chain_members(st, &chain) == 0 {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "chain {:?} has 0 active serving members; cannot promote TailLearner {:?}",
                        req.chain_id, learner
                    )));
                }
                if !st.chain_table.targets.get(&learner).is_some_and(|t| {
                    matches!(
                        t.state,
                        TargetState::HealthyActive | TargetState::TailSyncing
                    )
                }) {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "tail learner {:?} is not HealthyActive/TailSyncing and cannot be promoted",
                        learner
                    )));
                }
                let mut new_members: Vec<TargetId> = if chain.members.contains(&req.replace_member)
                {
                    if req.replace_member != learner
                        && let Some(rep_info) = st.chain_table.targets.get(&req.replace_member)
                        && is_active_serving_state(rep_info.state)
                        && !st.ext.is_retirement_fence_confirmed(
                            req.chain_id,
                            req.replace_member,
                            rep_info.boot_instance_id,
                            chain.chain_epoch,
                        )
                    {
                        return Err(ZulufsError::LockConflict(format!(
                            "retiring replica {:?} on {:?} must acknowledge StorageFenceChainRead or pass lease-expiry barrier at {:?} before opening promoted ChainEpoch",
                            req.replace_member, req.chain_id, chain.chain_epoch
                        )));
                    }
                    chain
                        .members
                        .into_iter()
                        .filter(|&m| m != req.replace_member)
                        .collect()
                } else if chain.members.len() < self.config.replication_factor
                    && st.chain_table.targets.contains_key(&req.replace_member)
                {
                    // Allow promoting a learner into a slot already vacated by an evicted/re-registered target.
                    chain.members
                } else {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "replace_member {:?} is not a member of {:?}",
                        req.replace_member, req.chain_id
                    )));
                };
                new_members.push(learner);
                st.ext.fenced_retiring_members.remove(&req.chain_id.0);

                if let Some(tmut) = st.chain_table.targets.get_mut(&learner)
                    && tmut.state != TargetState::DegradedSlow
                {
                    tmut.state = TargetState::HealthyActive;
                }
                st.fault
                    .set_chain_stage(req.chain_id, learner, ChainMemberStage::Serving);
                if let Some(missing) = st.ext.evicted_missing.get_mut(&req.chain_id.0) {
                    missing.retain(|&tid| tid != learner && tid != req.replace_member);
                    if missing.is_empty() {
                        st.ext.evicted_missing.remove(&req.chain_id.0);
                    }
                }
                if req.replace_member != learner {
                    st.fault
                        .remove_chain_stage(req.chain_id, req.replace_member);
                    st.ext.queue_pending_purge(
                        req.replace_member,
                        req.chain_id,
                        st.chain_table.table_epoch.saturating_add(1),
                    );
                }
                if new_members.len() >= self.config.replication_factor {
                    // Rebuild round finished: reset per-chain 4-Gate pivot counter for future rounds (`P1-5`).
                    st.fault.chain_pivots.remove(&req.chain_id.0);
                } else if let Some(pv) = st.fault.chain_pivots.get_mut(&req.chain_id.0)
                    && pv.pivoted_to_original == Some(learner)
                {
                    pv.standby_replacement = None;
                }

                let active_cnt = new_members
                    .iter()
                    .filter(|m| {
                        st.chain_table
                            .targets
                            .get(m)
                            .is_some_and(|t| is_active_serving_state(t.state))
                    })
                    .count();
                let updated = ChainEntry {
                    chain_id: chain.chain_id,
                    chain_epoch: ChainEpoch(chain.chain_epoch.0.saturating_add(1)),
                    last_serving: new_members.clone(),
                    members: new_members,
                    tail_learner: None,
                    read_only_degraded: self.config.replication_factor >= 2 && active_cnt < 2,
                };
                updated.validate_distinct_hosts(&st.chain_table.targets)?;
                let new_ep = updated.chain_epoch.0;
                st.chain_table.chains.insert(req.chain_id, updated);
                st.chain_serving_since.insert(req.chain_id.0, new_ep);
                st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);

                let (_, drain_minted) =
                    crate::placement::autonomy::reconcile_healing_and_drains_in_state(
                        st,
                        self.config,
                        proposed_ts_ms,
                    );
                if drain_minted.is_some() {
                    newly_minted_view = drain_minted;
                }

                let resp = GetChainTableResp {
                    chain_table: st.chain_table.clone(),
                    active_alloc_view_id: st.active_alloc_view_id,
                };
                let bytes = zulufs_common::encode_compact(&resp)?;
                Ok((bytes, newly_minted_view))
            }
            PlacementCmd::DecommissionTarget(req) => {
                if st.chain_table.targets.contains_key(&req.target_id) {
                    let rf = self.config.replication_factor.max(1);
                    let mut evicted_member_cids: Vec<ChainId> = st
                        .chain_table
                        .chains
                        .values()
                        .filter(|c| c.members.contains(&req.target_id))
                        .map(|c| c.chain_id)
                        .collect();
                    let mut all_purge_cids: Vec<ChainId> = evicted_member_cids.clone();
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
                        let is_tail = chain.tail_learner == Some(req.target_id);
                        let is_standby = st
                            .fault
                            .chain_pivots
                            .get(&cid.0)
                            .is_some_and(|pv| pv.standby_replacement == Some(req.target_id));
                        if plan_for_target.is_some() || has_stage || is_tail || is_standby {
                            all_purge_cids.push(cid);
                            let other_missing =
                                st.ext.evicted_missing.get(&cid.0).is_some_and(|v| {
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
                                    && !other_missing
                            };
                            if is_bounced_member {
                                evicted_member_cids.push(cid);
                            }
                        }
                    }
                    if let Some(info) = st.chain_table.targets.get_mut(&req.target_id) {
                        info.state = TargetState::EvictedRebuilding;
                    }
                    st.fault.perseus.remove(&req.target_id.0);
                    remove_target_from_chains(st, req.target_id, self.config.replication_factor);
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
                    st.fault
                        .flap
                        .entry(req.target_id.0)
                        .or_default()
                        .soak_healthy_since_ms = None;
                    st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
                    let min_safe_ep = st.chain_table.table_epoch;
                    for cid in evicted_member_cids {
                        st.ext.record_evicted_from_chain(cid, req.target_id);
                    }
                    for cid in all_purge_cids {
                        st.ext.queue_pending_purge(req.target_id, cid, min_safe_ep);
                    }
                    newly_minted_view = crate::placement::autonomy::mint_alloc_view_drain_aware(
                        st,
                        proposed_ts_ms,
                    )?;
                }
                let resp = GetChainTableResp {
                    chain_table: st.chain_table.clone(),
                    active_alloc_view_id: st.active_alloc_view_id,
                };
                let bytes = zulufs_common::encode_compact(&resp)?;
                Ok((bytes, newly_minted_view))
            }
            PlacementCmd::RegisterShard(req) => {
                if req.endpoints.is_empty() {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "shard {:?} must register at least one endpoint",
                        req.shard_id
                    )));
                }
                st.shard_routes.insert(req.shard_id, req.endpoints);
                let resp = zulufs_common::PlacementGetShardMapResp {
                    shard_routes: st.shard_routes.clone(),
                };
                let bytes = zulufs_common::encode_compact(&resp)?;
                Ok((bytes, None))
            }
            PlacementCmd::PollHealingTasks(req) => {
                let (resp, _, minted) = crate::placement::autonomy::apply_poll_healing_tasks(
                    st,
                    self.config,
                    &req,
                    proposed_ts_ms,
                );
                let bytes = zulufs_common::encode_compact(&resp)?;
                Ok((bytes, minted))
            }
            PlacementCmd::StartTargetDrain(req) => {
                let rf = self.config.replication_factor;
                let (resp, minted) = crate::placement::autonomy::apply_start_target_drain(
                    st,
                    self.config,
                    req,
                    proposed_ts_ms,
                    |s, tid| {
                        if let Some(info) = s.chain_table.targets.get_mut(&tid) {
                            info.state = TargetState::EvictedRebuilding;
                        }
                        s.fault.perseus.remove(&tid.0);
                        remove_target_from_chains(s, tid, rf);
                        s.fault.flap.entry(tid.0).or_default().soak_healthy_since_ms = None;
                        s.chain_table.table_epoch = s.chain_table.table_epoch.saturating_add(1);
                    },
                )?;
                let bytes = zulufs_common::encode_compact(&resp)?;
                Ok((bytes, minted))
            }
            PlacementCmd::CancelTargetDrain(req) => {
                let (resp, minted) = crate::placement::autonomy::apply_cancel_target_drain(
                    st,
                    self.config,
                    req,
                    proposed_ts_ms,
                )?;
                let bytes = zulufs_common::encode_compact(&resp)?;
                Ok((bytes, minted))
            }
            PlacementCmd::ReconcileHealingAndDrains => {
                let (_, minted) = crate::placement::autonomy::reconcile_healing_and_drains_in_state(
                    st,
                    self.config,
                    proposed_ts_ms,
                );
                let resp = GetChainTableResp {
                    chain_table: st.chain_table.clone(),
                    active_alloc_view_id: st.active_alloc_view_id,
                };
                let bytes = zulufs_common::encode_compact(&resp)?;
                Ok((bytes, minted))
            }
            PlacementCmd::EnrollTarget(req) => {
                if req.endpoint.trim().is_empty() {
                    return Err(ZulufsError::InvalidArgument(
                        "EnrollTarget endpoint must not be empty".into(),
                    ));
                }
                if let Some((&other_tid, _)) = st
                    .chain_table
                    .targets
                    .iter()
                    .find(|&(&tid, t)| tid != req.target_id && t.endpoint == req.endpoint)
                {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "endpoint {} is already registered to {:?}",
                        req.endpoint, other_tid
                    )));
                }
                if let Some((&other_raw, _)) =
                    st.ext.enrolled_targets.iter().find(|&(&raw_tid, e)| {
                        TargetId(raw_tid) != req.target_id && e.endpoint == req.endpoint
                    })
                {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "endpoint {} is already enrolled for TargetId({other_raw})",
                        req.endpoint
                    )));
                }
                if let Some(existing) = st.chain_table.targets.get(&req.target_id)
                    && existing.host_id != req.host_id
                {
                    let mut sim_targets = st.chain_table.targets.clone();
                    if let Some(t) = sim_targets.get_mut(&req.target_id) {
                        t.host_id = req.host_id;
                        t.rack_id = req.rack_id;
                        t.endpoint = req.endpoint.clone();
                    }
                    for c in st.chain_table.chains.values() {
                        if c.members.contains(&req.target_id)
                            || c.tail_learner == Some(req.target_id)
                        {
                            c.validate_distinct_hosts(&sim_targets)?;
                        }
                    }
                }
                if let Some(tmut) = st.chain_table.targets.get_mut(&req.target_id) {
                    tmut.host_id = req.host_id;
                    tmut.rack_id = req.rack_id;
                    tmut.endpoint = req.endpoint.clone();
                    st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
                }
                st.ext.enrolled_targets.insert(
                    req.target_id.0,
                    EnrolledTargetIdentity {
                        target_id: req.target_id,
                        host_id: req.host_id,
                        rack_id: req.rack_id,
                        endpoint: req.endpoint,
                        operator_locked: true,
                    },
                );
                if crate::placement::autonomy::maybe_expand_chains(st, self.config)? {
                    st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
                    newly_minted_view = crate::placement::autonomy::mint_alloc_view_drain_aware(
                        st,
                        proposed_ts_ms,
                    )?;
                }
                let resp = EnrollTargetResp {
                    enrolled_count: st.ext.enrolled_targets.len() as u32,
                    table_epoch: st.chain_table.table_epoch,
                };
                let bytes = zulufs_common::encode_compact(&resp)?;
                Ok((bytes, newly_minted_view))
            }
            PlacementCmd::InitiateChainMemberRetirement {
                chain_id,
                target_id,
                expected_chain_epoch,
                revoke_target_lease,
                withhold_lease,
            } => {
                let chain = st.chain_table.chains.get(&chain_id).ok_or_else(|| {
                    ZulufsError::EntryNotFound(format!("chain {chain_id:?} not found"))
                })?;
                if chain.chain_epoch != expected_chain_epoch {
                    return Err(ZulufsError::StaleChainEpoch {
                        expected: chain.chain_epoch,
                        actual: expected_chain_epoch,
                    });
                }
                if !chain.members.contains(&target_id) {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "target {target_id:?} is not an active member of {chain_id:?}"
                    )));
                }
                if !revoke_target_lease {
                    let learner = chain.tail_learner.ok_or_else(|| {
                        ZulufsError::InvalidArgument(format!(
                            "per-chain retirement on {chain_id:?} requires an active tail_learner"
                        ))
                    })?;
                    if let Some(plan) = st.ext.healing_plans.get(&chain_id.0)
                        && (plan.learner_target != learner || plan.replace_member != target_id)
                    {
                        return Err(ZulufsError::InvalidArgument(format!(
                            "per-chain retirement target {target_id:?} mismatches healing plan on {chain_id:?}"
                        )));
                    }
                }
                let info = st.chain_table.targets.get(&target_id).ok_or_else(|| {
                    ZulufsError::EntryNotFound(format!("target {target_id:?} not found"))
                })?;
                let next_fence = match st.ext.fenced_retiring_members.get(&chain_id.0).copied() {
                    Some(existing)
                        if existing.target_id == target_id
                            && existing.boot_instance_id == info.boot_instance_id
                            && existing.fenced_up_to_epoch == expected_chain_epoch =>
                    {
                        let newly_withheld = (withhold_lease && !existing.withhold_lease)
                            || (revoke_target_lease && !existing.revoke_target_lease);
                        ChainRetirementFence {
                            chain_id,
                            target_id,
                            boot_instance_id: info.boot_instance_id,
                            fenced_up_to_epoch: expected_chain_epoch,
                            revoke_target_lease: existing.revoke_target_lease
                                || revoke_target_lease,
                            withhold_lease: existing.withhold_lease || withhold_lease,
                            confirmed: existing.confirmed,
                            initiated_ts_ms: if newly_withheld {
                                proposed_ts_ms
                            } else {
                                existing.initiated_ts_ms
                            },
                        }
                    }
                    _ => ChainRetirementFence {
                        chain_id,
                        target_id,
                        boot_instance_id: info.boot_instance_id,
                        fenced_up_to_epoch: expected_chain_epoch,
                        revoke_target_lease,
                        withhold_lease,
                        confirmed: false,
                        initiated_ts_ms: proposed_ts_ms,
                    },
                };
                st.ext
                    .fenced_retiring_members
                    .insert(chain_id.0, next_fence);
                Ok((Vec::new(), None))
            }
            PlacementCmd::ConfirmChainMemberRetirement {
                chain_id,
                target_id,
                boot_instance_id,
                fenced_up_to_epoch,
                via_lease_expiry,
            } => {
                let chain = st.chain_table.chains.get(&chain_id).ok_or_else(|| {
                    ZulufsError::EntryNotFound(format!("chain {chain_id:?} not found"))
                })?;
                if fenced_up_to_epoch != chain.chain_epoch {
                    return Err(ZulufsError::StaleChainEpoch {
                        expected: chain.chain_epoch,
                        actual: fenced_up_to_epoch,
                    });
                }
                let info = st.chain_table.targets.get(&target_id).ok_or_else(|| {
                    ZulufsError::EntryNotFound(format!("target {target_id:?} not found"))
                })?;
                if via_lease_expiry {
                    let existing = st
                        .ext
                        .fenced_retiring_members
                        .get(&chain_id.0)
                        .copied()
                        .ok_or_else(|| {
                            ZulufsError::InvalidArgument(format!(
                                "lease-expiry retirement confirmation requires prior InitiateChainMemberRetirement on {chain_id:?}"
                            ))
                        })?;
                    if existing.target_id != target_id
                        || existing.fenced_up_to_epoch != chain.chain_epoch
                        || !existing.withhold_lease
                    {
                        return Err(ZulufsError::InvalidArgument(format!(
                            "retirement barrier target/epoch/withhold mismatch on {chain_id:?}"
                        )));
                    }
                    let elapsed_ms = proposed_ts_ms.saturating_sub(existing.initiated_ts_ms);
                    if elapsed_ms < self.config.target_grace_ms {
                        return Err(ZulufsError::LockConflict(format!(
                            "retiring replica {target_id:?} lease-expiry barrier incomplete ({elapsed_ms} ms < {} ms)",
                            self.config.target_grace_ms
                        )));
                    }
                    st.ext.fenced_retiring_members.insert(
                        chain_id.0,
                        ChainRetirementFence {
                            chain_id,
                            target_id,
                            boot_instance_id: info.boot_instance_id,
                            fenced_up_to_epoch: chain.chain_epoch,
                            revoke_target_lease: existing.revoke_target_lease,
                            withhold_lease: existing.withhold_lease,
                            confirmed: true,
                            initiated_ts_ms: existing.initiated_ts_ms,
                        },
                    );
                } else {
                    if info.boot_instance_id != boot_instance_id {
                        return Err(ZulufsError::StaleChainEpoch {
                            expected: ChainEpoch(info.boot_instance_id),
                            actual: ChainEpoch(boot_instance_id),
                        });
                    }
                    let prev = st.ext.fenced_retiring_members.get(&chain_id.0).copied();
                    let (revoke_lease, withhold, init_ts) = match prev {
                        Some(ex)
                            if ex.target_id == target_id
                                && ex.boot_instance_id == boot_instance_id
                                && ex.fenced_up_to_epoch == fenced_up_to_epoch =>
                        {
                            (
                                ex.revoke_target_lease,
                                ex.withhold_lease,
                                ex.initiated_ts_ms,
                            )
                        }
                        _ => (false, false, proposed_ts_ms),
                    };
                    st.ext.fenced_retiring_members.insert(
                        chain_id.0,
                        ChainRetirementFence {
                            chain_id,
                            target_id,
                            boot_instance_id,
                            fenced_up_to_epoch,
                            revoke_target_lease: revoke_lease,
                            withhold_lease: withhold,
                            confirmed: true,
                            initiated_ts_ms: init_ts,
                        },
                    );
                }
                Ok((Vec::new(), None))
            }
            PlacementCmd::ConsumeAuthNonce { .. } | PlacementCmd::WithAuthNonce { .. } => {
                Err(ZulufsError::InvalidArgument(
                    "auth nonce wrapper must be handled at PlacementFsm entry point".into(),
                ))
            }
        }
    }
}

fn fence_restarted_draining_target(
    st: &mut PlacementState,
    target_id: TargetId,
    cfg: PlacementConfig,
    proposed_ts_ms: u64,
) -> Option<AllocView> {
    let mut affected_cids: Vec<ChainId> = st
        .chain_table
        .chains
        .values()
        .filter(|c| c.members.contains(&target_id) || c.tail_learner == Some(target_id))
        .map(|c| c.chain_id)
        .collect();
    for (&raw_cid, m) in &st.fault.chain_stages {
        let cid = ChainId(raw_cid);
        if m.contains_key(&target_id.0) && !affected_cids.contains(&cid) {
            affected_cids.push(cid);
        }
    }
    remove_target_from_chains(st, target_id, cfg.replication_factor);
    for stage_map in st.fault.chain_stages.values_mut() {
        stage_map.remove(&target_id.0);
    }
    let min_safe_ep = st.chain_table.table_epoch.saturating_add(1);
    for cid in affected_cids {
        st.ext.record_evicted_from_chain(cid, target_id);
        st.ext.queue_pending_purge(target_id, cid, min_safe_ep);
    }
    st.fault.perseus.remove(&target_id.0);
    if let Some(tmut) = st.chain_table.targets.get_mut(&target_id) {
        tmut.state = TargetState::EvictedRebuilding;
    }
    let (_, minted) =
        crate::placement::autonomy::reconcile_healing_and_drains_in_state(st, cfg, proposed_ts_ms);
    minted
}

fn count_active_chain_members(st: &PlacementState, chain: &ChainEntry) -> usize {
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

fn fence_target_transient_suspect(
    st: &mut PlacementState,
    target_id: TargetId,
    now_ms: u64,
    replication_factor: usize,
    fcfg: &crate::placement::fault_state::FaultConfig,
) -> bool {
    let total_targets = st.chain_table.targets.len().max(1);
    let Some(info) = st.chain_table.targets.get(&target_id).cloned() else {
        return false;
    };
    if matches!(
        info.state,
        TargetState::TransientSuspect | TargetState::EvictedRebuilding
    ) {
        return false;
    }
    let affected_cids: Vec<ChainId> = st
        .chain_table
        .chains
        .values()
        .filter(|c| c.members.contains(&target_id))
        .map(|c| c.chain_id)
        .collect();
    if let Some(tmut) = st.chain_table.targets.get_mut(&target_id) {
        tmut.state = TargetState::TransientSuspect;
    }
    st.fault.perseus.remove(&target_id.0);
    let rack_targets = count_targets_in_rack(&st.chain_table.targets, info.rack_id);
    st.fault.record_flap(
        target_id,
        info.rack_id,
        rack_targets,
        total_targets,
        now_ms,
        fcfg,
    );
    {
        let rec = st.fault.flap.entry(target_id.0).or_default();
        rec.fenced_since_ms = Some(now_ms);
        rec.soak_healthy_since_ms = None;
    }
    remove_target_from_chains(st, target_id, replication_factor);
    if st.ext.is_draining_or_drained(target_id) {
        for stage_map in st.fault.chain_stages.values_mut() {
            stage_map.remove(&target_id.0);
        }
        let min_safe_ep = st.chain_table.table_epoch.saturating_add(1);
        for cid in affected_cids {
            st.ext.record_evicted_from_chain(cid, target_id);
            st.ext.queue_pending_purge(target_id, cid, min_safe_ep);
        }
    }
    true
}

fn count_targets_in_rack(
    targets: &BTreeMap<TargetId, TargetInfo>,
    rack_id: zulufs_common::RackId,
) -> usize {
    targets.values().filter(|t| t.rack_id == rack_id).count()
}

fn detach_learner_to_4a(st: &mut PlacementState, cid: ChainId, learner: TargetId) {
    st.fault
        .set_chain_stage(cid, learner, ChainMemberStage::CatchUp4a);
    if let Some(info) = st.chain_table.targets.get_mut(&learner)
        && info.state == TargetState::TailSyncing
    {
        info.state = st
            .fault
            .compute_global_recovery_state(learner, TargetState::ProbationCatchUp);
    }
}

fn remove_target_from_chains(
    st: &mut PlacementState,
    target_id: TargetId,
    replication_factor: usize,
) {
    let chain_ids: Vec<ChainId> = st.chain_table.chains.keys().copied().collect();
    for cid in chain_ids {
        let mut bumped = false;
        let mut detached_other_learner: Option<TargetId> = None;
        let active_members_snapshot: Vec<TargetId>;
        {
            let chain = st.chain_table.chains.get_mut(&cid).expect("checked");
            if chain.tail_learner == Some(target_id) {
                chain.tail_learner = None;
                chain.chain_epoch = ChainEpoch(chain.chain_epoch.0.saturating_add(1));
                bumped = true;
            }
            if chain.members.contains(&target_id) {
                if chain.members.len() > 1 {
                    let prev_members = chain.members.clone();
                    chain.members.retain(|&m| m != target_id);
                    // P0-1: Narrow `last_serving` whenever the remaining chain stays WRITABLE
                    // (`>= 2` active members for `RF >= 2`, or `>= 1` for `RF == 1`) so stale
                    // earlier-fenced targets can NEVER reform Head on a later full outage!
                    // When transitioning `2 -> 1` (`read_only_degraded`), `0` new writes can commit
                    // on the sole survivor, so preserve `prev_members` (`[survivor, target_id]`)
                    // allowing `target_id` to preempt flap cooldown and restore writability while
                    // still excluding any earlier-fenced stale replica!
                    if replication_factor < 2 || chain.members.len() >= 2 {
                        chain.last_serving = chain.members.clone();
                    } else {
                        // `2 -> 1` into `read_only_degraded`: `prev_members` is the exact last
                        // writable epoch (`A-P0-1`), unconditionally excluding earlier fenced peers!
                        chain.last_serving = prev_members;
                    }
                } else {
                    // Transitioning `1 -> 0`: preserve existing `last_serving` (which already
                    // holds strictly the last writable epoch members, or `[target_id]` if empty),
                    // and detach any incompletely synced `tail_learner` so it cannot promote into
                    // an empty chain (`A-P0-1`, `A-P2-1`)!
                    if chain.last_serving.is_empty() {
                        chain.last_serving = vec![target_id];
                    }
                    chain.members.clear();
                    detached_other_learner = chain.tail_learner.take();
                }
                if !bumped {
                    chain.chain_epoch = ChainEpoch(chain.chain_epoch.0.saturating_add(1));
                }
                bumped = true;
            }
            active_members_snapshot = chain.members.clone();
        }
        if let Some(learner) = detached_other_learner {
            detach_learner_to_4a(st, cid, learner);
        }
        if bumped {
            let active_cnt = active_members_snapshot
                .iter()
                .filter(|m| {
                    st.chain_table
                        .targets
                        .get(m)
                        .is_some_and(|t| is_active_serving_state(t.state))
                })
                .count();
            let chain = st.chain_table.chains.get_mut(&cid).expect("checked");
            chain.read_only_degraded = replication_factor >= 2 && active_cnt < 2;
            st.fault
                .set_chain_stage(cid, target_id, ChainMemberStage::CatchUp4a);
        }
    }
    st.ext
        .fenced_retiring_members
        .retain(|_, f| f.target_id != target_id);
}

fn rejoin_target_on_chains(
    st: &mut PlacementState,
    target_id: TargetId,
    replication_factor: usize,
) {
    let chain_ids: Vec<ChainId> = st.chain_table.chains.keys().copied().collect();
    let mut reformed_head = false;
    for cid in chain_ids {
        let was_member;
        let was_learner;
        let in_last_serving;
        let active_cnt_other;
        {
            let chain = st.chain_table.chains.get(&cid).expect("checked");
            was_member = chain.members.contains(&target_id);
            was_learner = chain.tail_learner == Some(target_id);
            in_last_serving = chain.last_serving.contains(&target_id);
            active_cnt_other = chain
                .members
                .iter()
                .filter(|&&m| {
                    m != target_id
                        && st
                            .chain_table
                            .targets
                            .get(&m)
                            .is_some_and(|t| is_active_serving_state(t.state))
                })
                .count();
        }

        if active_cnt_other == 0 && (in_last_serving || was_member) {
            // `0`-active-member outage recovery (`ADR-0012`): returning `LASTSRV` member reforms
            // the sole `read_only_degraded` `HealthyActive` Head!
            // Preserve existing `last_serving` on `RF >= 2` `read_only_degraded` recovery (`A-P1-1`)
            // because 0 new writes can commit on 1 member alone and co-survivors still hold the
            // exact last writable epoch lineage!
            let prev_learner = {
                let chain = st.chain_table.chains.get_mut(&cid).expect("checked");
                chain.members = vec![target_id];
                if replication_factor < 2 || chain.last_serving.is_empty() {
                    chain.last_serving = vec![target_id];
                }
                let pl = chain.tail_learner.take();
                chain.chain_epoch = ChainEpoch(chain.chain_epoch.0.saturating_add(1));
                chain.read_only_degraded = replication_factor >= 2;
                st.chain_serving_since.insert(cid.0, chain.chain_epoch.0);
                pl
            };
            if let Some(l) = prev_learner
                && l != target_id
            {
                detach_learner_to_4a(st, cid, l);
            }
            st.fault
                .set_chain_stage(cid, target_id, ChainMemberStage::Serving);
            reformed_head = true;
        } else if was_member || was_learner || in_last_serving {
            let chain = st.chain_table.chains.get_mut(&cid).expect("checked");
            let mut mutated = false;
            if chain.tail_learner == Some(target_id) {
                chain.tail_learner = None;
                mutated = true;
            }
            if chain.members.contains(&target_id) {
                let prev_members = chain.members.clone();
                chain.members.retain(|&m| m != target_id);
                // A-P0-1: Keep `last_serving` pinned strictly to the most recent WRITABLE epoch
                // when a fast-restarted member (`boot_instance_id` changed) leaves a writable chain!
                if replication_factor < 2 || chain.members.len() >= 2 {
                    chain.last_serving = chain.members.clone();
                } else if chain.members.len() == 1 {
                    chain.last_serving = prev_members;
                }
                mutated = true;
            }
            if mutated {
                chain.chain_epoch = ChainEpoch(chain.chain_epoch.0.saturating_add(1));
                chain.read_only_degraded = replication_factor >= 2 && active_cnt_other < 2;
            }
            st.fault
                .set_chain_stage(cid, target_id, ChainMemberStage::CatchUp4a);
        }
    }

    if let Some(info) = st.chain_table.targets.get_mut(&target_id) {
        if reformed_head {
            info.state = TargetState::HealthyActive;
        } else {
            let has_any_stage = st
                .fault
                .chain_stages
                .values()
                .any(|m| m.contains_key(&target_id.0));
            if !has_any_stage && info.state == TargetState::ProbationCatchUp {
                // P2-2: Spare target belonging to zero chains restores cleanly to `HealthyActive`!
                info.state = TargetState::HealthyActive;
            } else {
                let computed = st
                    .fault
                    .compute_global_recovery_state(target_id, info.state);
                info.state = computed;
            }
        }
    }
}

fn attach_tail_learner(
    st: &mut PlacementState,
    chain_id: ChainId,
    learner_target: TargetId,
) -> Result<()> {
    let learner_info = st
        .chain_table
        .targets
        .get(&learner_target)
        .ok_or_else(|| {
            ZulufsError::EntryNotFound(format!("learner target {learner_target:?} not found"))
        })?
        .clone();
    let learner_host = learner_info.host_id;
    let chain = st
        .chain_table
        .chains
        .get(&chain_id)
        .ok_or_else(|| ZulufsError::EntryNotFound(format!("chain {chain_id:?} not found")))?;
    // A-P0-1: A `TailLearner` requires at least 1 active serving member to sync from; never attach
    // to a `0`-active-member chain (`LASTSRV` recovery only)!
    if count_active_chain_members(st, chain) == 0 {
        return Err(ZulufsError::InvalidArgument(format!(
            "chain {chain_id:?} has 0 active serving members; cannot attach TailLearner {learner_target:?}"
        )));
    }
    if chain.members.contains(&learner_target) {
        return Err(ZulufsError::InvalidArgument(format!(
            "target {learner_target:?} is already a member of {chain_id:?}"
        )));
    }
    // P1-5: Idempotent when `learner_target` is already attached; refuse overwriting another learner!
    if chain.tail_learner == Some(learner_target) {
        return Ok(());
    }
    if let Some(existing) = chain.tail_learner {
        return Err(ZulufsError::LockConflict(format!(
            "chain {chain_id:?} already has active tail_learner {existing:?}"
        )));
    }
    for m in &chain.members {
        if let Some(info) = st.chain_table.targets.get(m)
            && is_active_serving_state(info.state)
            && info.host_id == learner_host
        {
            return Err(ZulufsError::InvalidArgument(format!(
                "learner {learner_target:?} shares host {learner_host:?} with active member {m:?}"
            )));
        }
    }
    let chain_mut = st.chain_table.chains.get_mut(&chain_id).expect("checked");
    chain_mut.tail_learner = Some(learner_target);
    chain_mut.chain_epoch = ChainEpoch(chain_mut.chain_epoch.0.saturating_add(1));
    st.fault
        .set_chain_stage(chain_id, learner_target, ChainMemberStage::TailSyncing4b);
    if let Some(info) = st.chain_table.targets.get_mut(&learner_target)
        && info.state == TargetState::ProbationCatchUp
    {
        info.state = TargetState::TailSyncing;
    }
    st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
    Ok(())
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

fn should_mint_skew_alloc_view(
    st: &PlacementState,
    cfg: PlacementConfig,
    proposed_ts_ms: u64,
) -> bool {
    if st.chain_table.chains.len() < 2 || st.active_alloc_view_id == 0 {
        return false;
    }
    if proposed_ts_ms.saturating_sub(st.last_alloc_view_mint_ts_ms) < cfg.alloc_view_cooldown_ms {
        return false;
    }
    let weights: Vec<u64> = st
        .chain_table
        .chains
        .values()
        .map(|c| chain_free_weight(st, c))
        .collect();
    let min_w = *weights.iter().min().unwrap_or(&0);
    let max_w = *weights.iter().max().unwrap_or(&0);
    let sum_w: u128 = weights.iter().map(|&w| u128::from(w)).sum();
    if sum_w == 0 {
        return false;
    }
    // P2-4: Deterministic integer `u128` skew comparison (`(max - min) / (sum / n) >= threshold`).
    let threshold_ppm = (cfg.alloc_view_skew_threshold.clamp(0.0, 100.0) * 1_000_000.0) as u128;
    let lhs = u128::from(max_w.saturating_sub(min_w))
        .saturating_mul(u128::from(weights.len() as u64))
        .saturating_mul(1_000_000);
    let rhs = sum_w.saturating_mul(threshold_ppm);
    lhs >= rhs
}

impl<K: KvEngine + DirIndexStore> GroupFsm<K> for PlacementFsm {
    async fn apply_command(
        &self,
        _kv: &K,
        cfs: GroupCfHandles,
        batch: &mut K::Batch,
        req: &MetaRaftRequest,
    ) -> MetaRaftResponse {
        *self.staged.lock() = None;
        *self.staged_nonce.lock() = None;
        let cmd: PlacementCmd = match zulufs_common::decode_compact(&req.payload) {
            Ok(c) => c,
            Err(e) => return MetaRaftResponse::Err(WireRpcError::Codec(e.to_string())),
        };
        let (nonce_delta, inner_cmd) = match cmd {
            PlacementCmd::ConsumeAuthNonce {
                scope,
                nonce,
                expires_at_wall_ms,
            } => {
                let delta = match self.prepare_auth_nonce(
                    scope,
                    nonce,
                    expires_at_wall_ms,
                    req.proposed_ts_ms,
                ) {
                    Ok(d) => d,
                    Err(err) => return MetaRaftResponse::Err(WireRpcError::from(&err)),
                };
                stage_nonce_delta_in_batch(batch, cfs.state_cf, &delta);
                *self.staged_nonce.lock() = Some(delta);
                return MetaRaftResponse::Ok(Vec::new());
            }
            PlacementCmd::WithAuthNonce {
                scope,
                nonce,
                expires_at_wall_ms,
                inner,
            } => {
                let delta = match self.prepare_auth_nonce(
                    scope,
                    nonce,
                    expires_at_wall_ms,
                    req.proposed_ts_ms,
                ) {
                    Ok(d) => d,
                    Err(err) => return MetaRaftResponse::Err(WireRpcError::from(&err)),
                };
                (Some(delta), *inner)
            }
            other => (None, other),
        };
        let mut candidate = self.state.read().clone();
        match self.apply_inner(&mut candidate, inner_cmd, req.proposed_ts_ms) {
            Ok((resp_bytes, newly_minted)) => {
                let Ok(encoded_state) = zulufs_common::encode_compact(&candidate) else {
                    return MetaRaftResponse::Err(WireRpcError::Codec(
                        "failed encoding PlacementState".into(),
                    ));
                };
                let Ok(encoded_ext) = zulufs_common::encode_compact(&candidate.ext) else {
                    return MetaRaftResponse::Err(WireRpcError::Codec(
                        "failed encoding PlacementExtState".into(),
                    ));
                };
                batch.put(cfs.state_cf, KEY_PLACEMENT_STATE, &encoded_state);
                batch.put(
                    cfs.state_cf,
                    crate::placement::autonomy::KEY_PLACEMENT_EXT_STATE,
                    &encoded_ext,
                );
                if let Some(view) = newly_minted {
                    let key = encode_alloc_view_key(view.alloc_view_id);
                    batch.put(cfs.state_cf, &key, &view.encode());
                }
                if let Some(delta) = nonce_delta {
                    stage_nonce_delta_in_batch(batch, cfs.state_cf, &delta);
                    *self.staged_nonce.lock() = Some(delta);
                }
                *self.staged.lock() = Some(candidate);
                MetaRaftResponse::Ok(resp_bytes)
            }
            Err(err) => {
                *self.staged.lock() = None;
                if let Some(delta) = nonce_delta {
                    stage_nonce_delta_in_batch(batch, cfs.state_cf, &delta);
                    *self.staged_nonce.lock() = Some(delta);
                }
                MetaRaftResponse::Err(WireRpcError::from(&err))
            }
        }
    }

    fn post_commit(&self) {
        if let Some(committed) = self.staged.lock().take() {
            let mut w = self.state.write();
            *w = committed;
            self.state_gen.fetch_add(1, Ordering::Release);
        }
        if let Some(delta) = self.staged_nonce.lock().take() {
            apply_staged_nonce_delta(&mut self.nonces.write(), delta);
        }
    }

    fn has_staged_commit_on_err(&self) -> bool {
        self.staged_nonce.lock().is_some()
    }

    async fn reload_from_kv(&self, kv: &K, cfs: GroupCfHandles) -> Result<()> {
        *self.staged.lock() = None;
        *self.staged_nonce.lock() = None;
        let mut loaded = match kv.get(cfs.state_cf, KEY_PLACEMENT_STATE).await? {
            Some(raw) => zulufs_common::decode_compact::<PlacementState>(&raw)?,
            None => PlacementState {
                next_chain_id: 1,
                ..PlacementState::default()
            },
        };
        if let Some(raw_ext) = kv
            .get(
                cfs.state_cf,
                crate::placement::autonomy::KEY_PLACEMENT_EXT_STATE,
            )
            .await?
        {
            loaded.ext = zulufs_common::decode_compact(&raw_ext)?;
        }
        let view_rows = kv.scan_prefix(cfs.state_cf, PREFIX_ALLOC_VIEW).await?;
        for (_k, v) in view_rows {
            let view = AllocView::decode(&v)?;
            loaded.alloc_views.insert(view.alloc_view_id, view);
        }
        let mut loaded_nonces = AuthNonceLedger::default();
        let nonce_rows = kv.scan_prefix(cfs.state_cf, PREFIX_AUTH_NONCE).await?;
        for (k, v) in nonce_rows {
            if v.len() != 8 {
                return Err(ZulufsError::Codec(format!(
                    "invalid auth nonce value length {}",
                    v.len()
                )));
            }
            let (scope, nonce) = decode_auth_nonce_key(&k)?;
            let exp_wall = u64::from_le_bytes(v[..8].try_into().expect("8 bytes"));
            let bucket = loaded_nonces.scopes.entry(scope).or_default();
            if let Some(prev_exp) = bucket.nonces.insert(nonce, exp_wall) {
                bucket.by_expiry.remove(&(prev_exp, nonce));
            }
            bucket.by_expiry.insert((exp_wall, nonce));
        }
        {
            let mut w = self.state.write();
            *w = loaded;
            self.state_gen.fetch_add(1, Ordering::Release);
        }
        *self.nonces.write() = loaded_nonces;
        Ok(())
    }
}
