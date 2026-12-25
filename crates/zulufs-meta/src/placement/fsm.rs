//! Deterministic `PlacementGroup` (`gid = 0`) FSM implementing:
//! - Distinct-`HostId` per-drive `StorageTarget` registration & `boot_instance_id` restart fencing
//! - Permanent virtual `ChainId`s (rotated 3-host triplets; never deleted)
//! - `TailSyncing -> PromoteTailLearner` replica migration bumping `ChainEpoch`
//! - Gated content-immutable `2,048`-slot `AllocView` minting (`>= 20%` skew + `>= 1 h` cooldown)

use std::collections::{BTreeMap, HashSet};

use parking_lot::{Mutex, RwLock};
use zulufs_common::{
    AllocView, ChainEntry, ChainEpoch, ChainId, ChainTable, GetChainTableResp, RackId,
    RegisterTargetResp, Result, TargetId, TargetInfo, TargetState, WireRpcError, ZulufsError,
};
use zulufs_kv::{DirIndexStore, KvEngine, KvWriteBatch};

use crate::placement::types::{PlacementCmd, PlacementConfig, PlacementState};
use crate::raft_adaptor::{GroupCfHandles, GroupFsm, MetaRaftRequest, MetaRaftResponse};

const KEY_PLACEMENT_STATE: &[u8] = b"placement/state";
const PREFIX_ALLOC_VIEW: &[u8] = b"alloc_view/";

fn encode_alloc_view_key(id: u32) -> [u8; 15] {
    let mut out = [0u8; 15];
    out[0..11].copy_from_slice(PREFIX_ALLOC_VIEW);
    out[11..15].copy_from_slice(&id.to_be_bytes());
    out
}

/// Thread-safe deterministic FSM for `PlacementGroup` (`gid = 0`).
pub struct PlacementFsm {
    config: PlacementConfig,
    state: RwLock<PlacementState>,
    /// Candidate state staged during `apply_command()` and swapped into `state` strictly in
    /// `post_commit()` so a failed `commit_batch` never diverges RAM from durable WAL.
    staged: Mutex<Option<PlacementState>>,
}

impl PlacementFsm {
    pub fn new(config: PlacementConfig) -> Self {
        Self {
            config,
            state: RwLock::new(PlacementState {
                next_chain_id: 1,
                ..PlacementState::default()
            }),
            staged: Mutex::new(None),
        }
    }

    pub fn config(&self) -> PlacementConfig {
        self.config
    }

    pub fn snapshot_chain_table(&self) -> (ChainTable, u32) {
        let g = self.state.read();
        (g.chain_table.clone(), g.active_alloc_view_id)
    }

    pub fn get_alloc_view(&self, id: u32) -> Option<AllocView> {
        self.state.read().alloc_views.get(&id).cloned()
    }

    pub fn active_target_ids(&self) -> Vec<TargetId> {
        self.state
            .read()
            .chain_table
            .targets
            .iter()
            .filter_map(|(id, info)| (info.state == TargetState::HealthyActive).then_some(*id))
            .collect()
    }

    fn apply_inner(
        &self,
        st: &mut PlacementState,
        cmd: PlacementCmd,
        proposed_ts_ms: u64,
    ) -> Result<(Vec<u8>, Option<AllocView>)> {
        let mut newly_minted_view: Option<AllocView> = None;

        match cmd {
            PlacementCmd::RegisterTarget(req) => {
                let prev_opt = st.chain_table.targets.get(&req.target_id).cloned();
                let restarted = prev_opt
                    .as_ref()
                    .is_some_and(|prev| prev.boot_instance_id != req.boot_instance_id);
                let state_changed = prev_opt
                    .as_ref()
                    .is_some_and(|prev| prev.state != TargetState::HealthyActive);

                let info = TargetInfo {
                    target_id: req.target_id,
                    host_id: req.host_id,
                    rack_id: RackId(0),
                    endpoint: req.endpoint,
                    state: TargetState::HealthyActive,
                    capacity_bytes: req.total_bytes,
                    free_bytes: req.free_bytes,
                    boot_instance_id: req.boot_instance_id,
                };
                st.chain_table.targets.insert(req.target_id, info);

                if restarted || state_changed {
                    bump_epochs_for_target(st, req.target_id, true, self.config.replication_factor);
                }

                // Form initial permanent virtual chains once we have `>= replication_factor` distinct hosts.
                let formed_new = maybe_form_initial_chains(st, self.config.replication_factor)?;
                if formed_new {
                    newly_minted_view = Some(mint_alloc_view(st, proposed_ts_ms)?);
                }
                st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);

                let resp = RegisterTargetResp {
                    chain_table: st.chain_table.clone(),
                    active_alloc_view_id: st.active_alloc_view_id,
                };
                let bytes =
                    serde_json::to_vec(&resp).map_err(|e| ZulufsError::Codec(e.to_string()))?;
                Ok((bytes, newly_minted_view))
            }
            PlacementCmd::UpdateTargetCapacity {
                target_id,
                boot_instance_id,
                free_bytes,
                total_bytes,
            } => {
                let Some(info) = st.chain_table.targets.get_mut(&target_id) else {
                    return Err(ZulufsError::EntryNotFound(format!(
                        "unregistered StorageTarget {target_id:?}"
                    )));
                };
                if info.state == TargetState::EvictedRebuilding {
                    // Fenced or decommissioned targets CANNOT silently flip back to `HealthyActive`
                    // via routine capacity heartbeats; they must re-admit via explicit registration
                    // / `TailLearner` sync (`ADR-0012`).
                    return Err(ZulufsError::TargetLeaseExpired { target_id });
                }
                let restarted = info.boot_instance_id != boot_instance_id;
                info.boot_instance_id = boot_instance_id;
                info.free_bytes = free_bytes;
                info.capacity_bytes = total_bytes;
                if restarted {
                    bump_epochs_for_target(st, target_id, true, self.config.replication_factor);
                    st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
                }

                if should_mint_skew_alloc_view(st, self.config, proposed_ts_ms) {
                    newly_minted_view = Some(mint_alloc_view(st, proposed_ts_ms)?);
                }
                let resp = GetChainTableResp {
                    chain_table: st.chain_table.clone(),
                    active_alloc_view_id: st.active_alloc_view_id,
                };
                let bytes =
                    serde_json::to_vec(&resp).map_err(|e| ZulufsError::Codec(e.to_string()))?;
                Ok((bytes, newly_minted_view))
            }
            PlacementCmd::FenceExpiredTargets { target_ids } => {
                let mut changed = false;
                for tid in target_ids {
                    if let Some(info) = st.chain_table.targets.get_mut(&tid)
                        && info.state != TargetState::EvictedRebuilding
                    {
                        info.state = TargetState::EvictedRebuilding;
                        bump_epochs_for_target(st, tid, false, self.config.replication_factor);
                        changed = true;
                    }
                }
                if changed {
                    st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
                }
                Ok((Vec::new(), None))
            }
            PlacementCmd::BeginTailLearnerSync(req) => {
                let learner_info =
                    st.chain_table
                        .targets
                        .get(&req.learner_target)
                        .ok_or_else(|| {
                            ZulufsError::EntryNotFound(format!(
                                "learner target {:?} not found",
                                req.learner_target
                            ))
                        })?;
                if learner_info.state != TargetState::HealthyActive {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "learner target {:?} is not HealthyActive (state={:?})",
                        req.learner_target, learner_info.state
                    )));
                }
                let learner_host = learner_info.host_id;
                let chain = st.chain_table.chains.get(&req.chain_id).ok_or_else(|| {
                    ZulufsError::EntryNotFound(format!("chain {:?} not found", req.chain_id))
                })?;
                if chain.members.contains(&req.learner_target) {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "target {:?} is already a member of {:?}",
                        req.learner_target, req.chain_id
                    )));
                }
                // Check distinct HostId from existing healthy members.
                for m in &chain.members {
                    if let Some(info) = st.chain_table.targets.get(m)
                        && info.state == TargetState::HealthyActive
                        && info.host_id == learner_host
                    {
                        return Err(ZulufsError::InvalidArgument(format!(
                            "learner {:?} shares host {:?} with active member {:?}",
                            req.learner_target, learner_host, m
                        )));
                    }
                }
                let chain_mut = st
                    .chain_table
                    .chains
                    .get_mut(&req.chain_id)
                    .expect("checked");
                chain_mut.tail_learner = Some(req.learner_target);
                st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);

                let resp = GetChainTableResp {
                    chain_table: st.chain_table.clone(),
                    active_alloc_view_id: st.active_alloc_view_id,
                };
                let bytes =
                    serde_json::to_vec(&resp).map_err(|e| ZulufsError::Codec(e.to_string()))?;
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
                let learner = chain.tail_learner.ok_or_else(|| {
                    ZulufsError::InvalidArgument(format!(
                        "chain {:?} has no active TailSyncing learner",
                        req.chain_id
                    ))
                })?;
                if !st
                    .chain_table
                    .targets
                    .get(&learner)
                    .is_some_and(|t| t.state == TargetState::HealthyActive)
                {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "tail learner {:?} is not HealthyActive and cannot be promoted",
                        learner
                    )));
                }
                let mut new_members: Vec<TargetId> = if chain.members.contains(&req.replace_member)
                {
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

                let active_cnt = new_members
                    .iter()
                    .filter(|m| {
                        st.chain_table
                            .targets
                            .get(m)
                            .is_some_and(|t| t.state == TargetState::HealthyActive)
                    })
                    .count();
                let updated = ChainEntry {
                    chain_id: chain.chain_id,
                    chain_epoch: ChainEpoch(chain.chain_epoch.0.saturating_add(1)),
                    members: new_members,
                    tail_learner: None,
                    read_only_degraded: self.config.replication_factor >= 2 && active_cnt < 2,
                };
                updated.validate_distinct_hosts(&st.chain_table.targets)?;
                let new_ep = updated.chain_epoch.0;
                st.chain_table.chains.insert(req.chain_id, updated);
                st.chain_serving_since.insert(req.chain_id.0, new_ep);
                st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);

                let resp = GetChainTableResp {
                    chain_table: st.chain_table.clone(),
                    active_alloc_view_id: st.active_alloc_view_id,
                };
                let bytes =
                    serde_json::to_vec(&resp).map_err(|e| ZulufsError::Codec(e.to_string()))?;
                Ok((bytes, None))
            }
            PlacementCmd::DecommissionTarget(req) => {
                if let Some(info) = st.chain_table.targets.get_mut(&req.target_id) {
                    info.state = TargetState::EvictedRebuilding;
                    bump_epochs_for_target(
                        st,
                        req.target_id,
                        false,
                        self.config.replication_factor,
                    );
                    st.chain_table.table_epoch = st.chain_table.table_epoch.saturating_add(1);
                }
                let resp = GetChainTableResp {
                    chain_table: st.chain_table.clone(),
                    active_alloc_view_id: st.active_alloc_view_id,
                };
                let bytes =
                    serde_json::to_vec(&resp).map_err(|e| ZulufsError::Codec(e.to_string()))?;
                Ok((bytes, None))
            }
        }
    }
}

fn bump_epochs_for_target(
    st: &mut PlacementState,
    target_id: TargetId,
    is_restart: bool,
    replication_factor: usize,
) {
    for chain in st.chain_table.chains.values_mut() {
        if !is_restart && chain.tail_learner == Some(target_id) {
            chain.tail_learner = None;
        }
        if chain.members.contains(&target_id) {
            if !is_restart && chain.members.len() > 1 {
                chain.members.retain(|&m| m != target_id);
            }
            chain.chain_epoch = ChainEpoch(chain.chain_epoch.0.saturating_add(1));
            if is_restart {
                st.chain_serving_since
                    .insert(chain.chain_id.0, chain.chain_epoch.0);
            }
            let active_cnt = chain
                .members
                .iter()
                .filter(|m| {
                    st.chain_table
                        .targets
                        .get(m)
                        .is_some_and(|t| t.state == TargetState::HealthyActive)
                })
                .count();
            chain.read_only_degraded = replication_factor >= 2 && active_cnt < 2;
        }
    }
}

fn maybe_form_initial_chains(st: &mut PlacementState, replication_factor: usize) -> Result<bool> {
    if !st.chain_table.chains.is_empty() {
        return Ok(false);
    }
    let rf = replication_factor.max(1);
    // Group all healthy targets by HostId so multi-drive hosts contribute every drive in
    // distinct-host triplets!
    let mut by_host: BTreeMap<u32, Vec<TargetId>> = BTreeMap::new();
    for info in st.chain_table.targets.values() {
        if info.state == TargetState::HealthyActive {
            by_host
                .entry(info.host_id.0)
                .or_default()
                .push(info.target_id);
        }
    }
    if by_host.len() < rf {
        return Ok(false);
    }
    let host_drives: Vec<Vec<TargetId>> = by_host.into_values().collect();
    let max_drives_per_host = host_drives.iter().map(Vec::len).max().unwrap_or(1);
    let num_hosts = host_drives.len();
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
            let cid = ChainId(st.next_chain_id);
            st.next_chain_id = st.next_chain_id.saturating_add(1);
            let entry = ChainEntry {
                chain_id: cid,
                chain_epoch: ChainEpoch(1),
                members,
                tail_learner: None,
                read_only_degraded: false,
            };
            entry.validate_distinct_hosts(&st.chain_table.targets)?;
            st.chain_table.chains.insert(cid, entry);
            st.chain_serving_since.insert(cid.0, 1);
        }
    }
    Ok(true)
}

fn chain_free_weight(st: &PlacementState, chain: &ChainEntry) -> u64 {
    let min_free = chain
        .members
        .iter()
        .filter_map(|tid| st.chain_table.targets.get(tid))
        .filter(|t| t.state == TargetState::HealthyActive)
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
    let min_w = *weights.iter().min().unwrap_or(&0) as f64;
    let max_w = *weights.iter().max().unwrap_or(&0) as f64;
    let avg_w = weights.iter().sum::<u64>() as f64 / (weights.len() as f64);
    if avg_w <= 0.0 {
        return false;
    }
    (max_w - min_w) / avg_w >= cfg.alloc_view_skew_threshold
}

fn mint_alloc_view(st: &mut PlacementState, proposed_ts_ms: u64) -> Result<AllocView> {
    let next_id = st.active_alloc_view_id.saturating_add(1);
    let weighted: Vec<(ChainId, u64)> = st
        .chain_table
        .chains
        .values()
        .map(|c| (c.chain_id, chain_free_weight(st, c)))
        .collect();
    let view = AllocView::build_weighted(next_id, &weighted)?;
    st.active_alloc_view_id = next_id;
    st.chain_table.active_alloc_view_id = next_id;
    st.last_alloc_view_mint_ts_ms = proposed_ts_ms;
    st.alloc_views.insert(next_id, view.clone());
    Ok(view)
}

impl<K: KvEngine + DirIndexStore> GroupFsm<K> for PlacementFsm {
    async fn apply_command(
        &self,
        _kv: &K,
        cfs: GroupCfHandles,
        batch: &mut K::Batch,
        req: &MetaRaftRequest,
    ) -> MetaRaftResponse {
        let cmd: PlacementCmd = match serde_json::from_slice(&req.payload) {
            Ok(c) => c,
            Err(e) => return MetaRaftResponse::Err(WireRpcError::Codec(e.to_string())),
        };
        let mut candidate = self.state.read().clone();
        match self.apply_inner(&mut candidate, cmd, req.proposed_ts_ms) {
            Ok((resp_bytes, newly_minted)) => {
                let Ok(encoded_state) = serde_json::to_vec(&candidate) else {
                    return MetaRaftResponse::Err(WireRpcError::Codec(
                        "failed encoding PlacementState".into(),
                    ));
                };
                batch.put(cfs.state_cf, KEY_PLACEMENT_STATE, &encoded_state);
                if let Some(view) = newly_minted {
                    let key = encode_alloc_view_key(view.alloc_view_id);
                    batch.put(cfs.state_cf, &key, &view.encode());
                }
                *self.staged.lock() = Some(candidate);
                MetaRaftResponse::Ok(resp_bytes)
            }
            Err(err) => {
                *self.staged.lock() = None;
                MetaRaftResponse::Err(WireRpcError::from(&err))
            }
        }
    }

    fn post_commit(&self) {
        if let Some(committed) = self.staged.lock().take() {
            *self.state.write() = committed;
        }
    }

    async fn reload_from_kv(&self, kv: &K, cfs: GroupCfHandles) -> Result<()> {
        *self.staged.lock() = None;
        let mut loaded = match kv.get(cfs.state_cf, KEY_PLACEMENT_STATE).await? {
            Some(raw) => serde_json::from_slice::<PlacementState>(&raw)
                .map_err(|e| ZulufsError::Codec(e.to_string()))?,
            None => PlacementState {
                next_chain_id: 1,
                ..PlacementState::default()
            },
        };
        let view_rows = kv.scan_prefix(cfs.state_cf, PREFIX_ALLOC_VIEW).await?;
        for (_k, v) in view_rows {
            let view = AllocView::decode(&v)?;
            loaded.alloc_views.insert(view.alloc_view_id, view);
        }
        *self.state.write() = loaded;
        Ok(())
    }
}
