//! `PlacementGroup` (`gid = 0`) configuration, deterministic Raft commands, and persisted state.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use zulufs_common::{
    AllocView, BeginTailLearnerSyncReq, CancelTargetDrainReq, ChainEpoch, ChainId, ChainTable,
    CompleteProbationReq, DecommissionTargetReq, DetachTailLearnerReq, EnrollTargetReq,
    HomeShardId, PlacementRegisterShardReq, PollHealingTasksReq, PromoteTailLearnerReq,
    RegisterTargetReq, ReportFatalIoReq, ReportHealthAndWitnessReq, StartTargetDrainReq, TargetId,
    TryPivotRebuildReq,
};

use crate::placement::autonomy::PlacementExtState;
use crate::placement::fault_state::{FaultConfig, FaultTrackerState};

/// Configuration parameters for `PlacementGroup` (`gid = 0`).
#[derive(Debug, Clone, Copy)]
pub struct PlacementConfig {
    /// Target replica count per virtual CRAQ chain (`3` in production/3-storage E2E, `1` for 1-target unit tests).
    pub replication_factor: usize,
    /// Minimum Head-led virtual CRAQ chains assigned per `HealthyActive` `Storage Target` (`1` default).
    pub chains_per_target: usize,
    /// Automatically expand permanent virtual chains & mint a new `AllocView` when new targets join.
    pub auto_expand_chains: bool,
    /// Require targets to be pre-enrolled by an operator (`PlacementEnrollTarget`) before admission
    /// and automatic chain expansion (`false` allows authenticated node admission to auto-pin
    /// `(target_id -> host_id, rack_id, endpoint_host)` on first registration).
    pub require_target_enrollment: bool,
    /// Minimum capacity skew ratio before minting a new `AllocView` (`0.20` = `20%`).
    pub alloc_view_skew_threshold: f64,
    /// Minimum deterministic `proposed_ts_ms` cooldown between skew-triggered `AllocView` mints (`3_600_000 ms` = `1 h`).
    pub alloc_view_cooldown_ms: u64,
    /// Coordinator lease grace window in milliseconds (`2_500 ms` > `1_500 ms` target local read lease).
    pub target_grace_ms: u64,
    /// Five-state fault isolation, `RFC 7196`, `Perseus`, `Panorama`, and `4-Gate` pivot configuration.
    pub fault: FaultConfig,
}

impl Default for PlacementConfig {
    fn default() -> Self {
        Self {
            replication_factor: 3,
            chains_per_target: 1,
            auto_expand_chains: true,
            require_target_enrollment: false,
            alloc_view_skew_threshold: 0.20,
            alloc_view_cooldown_ms: 3_600_000,
            target_grace_ms: zulufs_common::DEFAULT_TARGET_LEASE_COORDINATOR_GRACE_MS,
            fault: FaultConfig::default(),
        }
    }
}

/// Deterministic Raft commands committed into `PlacementGroup` (`g0_state`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum PlacementCmd {
    RegisterTarget(RegisterTargetReq),
    UpdateTargetCapacity {
        target_id: TargetId,
        boot_instance_id: u64,
        free_bytes: u64,
        total_bytes: u64,
    },
    FenceExpiredTargets {
        target_ids: Vec<TargetId>,
    },
    EscalateOfflineTargets,
    ReportHealthAndWitness(ReportHealthAndWitnessReq),
    ReportFatalIo(ReportFatalIoReq),
    TryPivotRebuild(TryPivotRebuildReq),
    CompleteProbation(CompleteProbationReq),
    DetachTailLearner(DetachTailLearnerReq),
    BeginTailLearnerSync(BeginTailLearnerSyncReq),
    PromoteTailLearner(PromoteTailLearnerReq),
    DecommissionTarget(DecommissionTargetReq),
    RegisterShard(PlacementRegisterShardReq),
    PollHealingTasks(PollHealingTasksReq),
    StartTargetDrain(StartTargetDrainReq),
    CancelTargetDrain(CancelTargetDrainReq),
    ReconcileHealingAndDrains,
    EnrollTarget(EnrollTargetReq),
    InitiateChainMemberRetirement {
        chain_id: ChainId,
        target_id: TargetId,
        expected_chain_epoch: ChainEpoch,
        revoke_target_lease: bool,
        withhold_lease: bool,
    },
    ConfirmChainMemberRetirement {
        chain_id: ChainId,
        target_id: TargetId,
        boot_instance_id: u64,
        fenced_up_to_epoch: ChainEpoch,
        via_lease_expiry: bool,
    },
    /// Appended at end to preserve positional compact codec indices for existing variants.
    ConsumeAuthNonce {
        scope: AuthNonceScope,
        nonce: [u8; 16],
        expires_at_wall_ms: u64,
    },
    WithAuthNonce {
        scope: AuthNonceScope,
        nonce: [u8; 16],
        expires_at_wall_ms: u64,
        inner: Box<PlacementCmd>,
    },
}

/// Partitioning scope isolating high-frequency per-target auth nonces from privileged admin nonces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum AuthNonceScope {
    Admin,
    Target(TargetId),
    ClusterNode,
}

/// Persisted `PlacementGroup` state stored under `b"placement/state"` in `g0_state`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PlacementState {
    pub chain_table: ChainTable,
    pub active_alloc_view_id: u32,
    pub last_alloc_view_mint_ts_ms: u64,
    pub next_chain_id: u32,
    /// Per-target `serving_since_epoch` tracking backward-compatible read epochs per chain.
    pub chain_serving_since: BTreeMap<u32, u64>,
    /// Five-state fault isolation, `RFC 7196`, `Perseus`, `Panorama`, and `4-Gate` pivot state.
    pub fault: FaultTrackerState,
    /// Multi-Raft `NamespaceGroup` shard routing map (`HomeShardId -> Vec<endpoint>`).
    pub shard_routes: BTreeMap<HomeShardId, Vec<String>>,
    /// Cached immutable `AllocView`s indexed by `alloc_view_id`.
    #[serde(skip)]
    pub alloc_views: BTreeMap<u32, AllocView>,
    /// Extended healing, drain, and retired-purge state persisted separately under `b"placement/ext_state"`.
    #[serde(skip)]
    pub ext: PlacementExtState,
}
