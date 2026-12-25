//! Deterministic 5-state `StorageTarget` fault isolation engine (`ADR-0012` & `craq-fault-state-machine-audit.md`):
//! - Per-`(ChainId, TargetId)` recovery stage (`CatchUp4a`, `TailSyncing4b`, `Serving`)
//! - Bit-exact integer fixed-point `RFC 7196` `180 s` half-life flap dampening + deterministic stagger
//! - Correlated rack/cluster bounce `+0` exemption & `< 2`-replica `LASTSRV` timer preemption
//! - `Perseus` QD-normalized `4x`/`8x + >3s` slow/severe detection + `10 s` `< 2x` recovery hysteresis
//! - `Panorama` 2-rack witness fencing + asymmetric-observer blame inversion
//! - Circuit breakers (`<= 1%/min` rate limit, `min_up_ratio = 0.70`, `min_in_ratio = 0.75`, small-cluster `<= 3` rule)
//! - `4-Gate` `< 70%` single-shot mid-rebuild pivot freezing replacement as standby

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use zulufs_common::{
    ChainEpoch, ChainId, PeerWitnessReport, RackId, TargetId, TargetInfo, TargetState,
};

/// Fixed-point flap penalty unit (`1_000 = 1.0` flap).
pub const FLAP_PENALTY_UNIT: u64 = 1_000;
/// Default `RFC 7196` half-life (`180 s`).
pub const DEFAULT_FLAP_HALF_LIFE_MS: u64 = 180_000;
/// Suppress threshold (`1.75` flap units — allows 1 clean rolling restart without suppression,
/// while 2 rapid flaps within `<= 60 s` reliably trigger `RFC 7196` suppression).
pub const DEFAULT_FLAP_SUPPRESS_THRESHOLD: u64 = 1_750;
/// Reuse threshold (`0.75` flap units).
pub const DEFAULT_FLAP_REUSE_THRESHOLD: u64 = 750;
/// Maximum capped penalty (`12.0` flap units).
pub const DEFAULT_FLAP_MAX_PENALTY: u64 = 12_000;
/// Correlated bounce sliding window (`5 s`).
pub const DEFAULT_CORRELATED_BOUNCE_WINDOW_MS: u64 = 5_000;
/// Minimum residual delta threshold (`64 MiB`) to transition `4a -> 4b`.
pub const DEFAULT_PROBATION_MAX_RESIDUAL_BYTES: u64 = 64 * 1024 * 1024;
/// Default `TransientSuspect -> EvictedRebuilding` escalation timeout (`10 min`).
pub const DEFAULT_EVICT_AFTER_OFFLINE_MS: u64 = 600_000;
/// Default `4-Gate` original soak duration (`30 s`).
pub const DEFAULT_PIVOT_ORIGINAL_SOAK_MS: u64 = 30_000;
/// Default `4-Gate` minimum byte savings (`256 GiB`).
pub const DEFAULT_PIVOT_MIN_SAVINGS_BYTES: u64 = 256 * 1024 * 1024 * 1024;

/// 17-entry fixed-point `Q16` lookup table for `2^(-k/16)` (`k = 0..=16`, scale `65536`).
const POW2_NEG_SIXTEENTHS_Q16: [u64; 17] = [
    65_536, 62_757, 60_096, 57_548, 55_109, 52_773, 50_535, 48_393, 46_341, 44_376, 42_495, 40_693,
    38_968, 37_315, 35_733, 34_218, 32_768,
];

/// Per-`(ChainId, TargetId)` recovery stage so multi-chain targets never clobber sibling chains.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChainMemberStage {
    CatchUp4a,
    TailSyncing4b,
    Serving,
}

/// Configurable thresholds for the 5-state fault isolation engine (all deterministic integer math).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct FaultConfig {
    pub flap_half_life_ms: u64,
    pub flap_suppress_threshold: u64,
    pub flap_reuse_threshold: u64,
    pub flap_max_penalty: u64,
    pub correlated_bounce_window_ms: u64,
    pub probation_max_residual_bytes: u64,
    pub evict_after_offline_ms: u64,
    pub perseus_slow_ratio_x1000: u64,
    pub perseus_severe_ratio_x1000: u64,
    pub perseus_recover_ratio_x1000: u64,
    pub perseus_slow_duration_ms: u64,
    pub perseus_severe_duration_ms: u64,
    pub perseus_recover_duration_ms: u64,
    /// Minimum queue depth (`Q_min`, default `1`) so idle cold drives (`QD == 0`) never poison peer median.
    pub perseus_min_queue_depth: u32,
    /// Absolute local I/O latency floor (`> 3 s` = `3_000_000 µs`) required before Perseus fences a drive.
    pub perseus_severe_min_p99_us: u64,
    pub panorama_window_ms: u64,
    pub min_up_ratio_x1000: u64,
    pub min_in_ratio_x1000: u64,
    pub max_evict_pct_per_min_x100: u64,
    pub pivot_original_soak_ms: u64,
    pub pivot_min_savings_bytes: u64,
    pub worker_stall_max_heartbeats: u32,
}

impl Default for FaultConfig {
    fn default() -> Self {
        Self {
            flap_half_life_ms: DEFAULT_FLAP_HALF_LIFE_MS,
            flap_suppress_threshold: DEFAULT_FLAP_SUPPRESS_THRESHOLD,
            flap_reuse_threshold: DEFAULT_FLAP_REUSE_THRESHOLD,
            flap_max_penalty: DEFAULT_FLAP_MAX_PENALTY,
            correlated_bounce_window_ms: DEFAULT_CORRELATED_BOUNCE_WINDOW_MS,
            probation_max_residual_bytes: DEFAULT_PROBATION_MAX_RESIDUAL_BYTES,
            evict_after_offline_ms: DEFAULT_EVICT_AFTER_OFFLINE_MS,
            perseus_slow_ratio_x1000: 4_000,
            perseus_severe_ratio_x1000: 8_000,
            perseus_recover_ratio_x1000: 2_000,
            perseus_slow_duration_ms: 3_000,
            perseus_severe_duration_ms: 3_000,
            perseus_recover_duration_ms: 10_000,
            perseus_min_queue_depth: 1,
            perseus_severe_min_p99_us: 3_000_000,
            panorama_window_ms: 10_000,
            min_up_ratio_x1000: 700,
            min_in_ratio_x1000: 750,
            max_evict_pct_per_min_x100: 100, // 1.00% / min
            pivot_original_soak_ms: DEFAULT_PIVOT_ORIGINAL_SOAK_MS,
            pivot_min_savings_bytes: DEFAULT_PIVOT_MIN_SAVINGS_BYTES,
            worker_stall_max_heartbeats: 3,
        }
    }
}

/// Per-target `RFC 7196` flap dampening & offline/soak timestamps.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetFlapRecord {
    pub penalty: u64,
    pub last_update_ms: u64,
    pub suppressed: bool,
    pub fenced_since_ms: Option<u64>,
    pub soak_healthy_since_ms: Option<u64>,
}

/// Per-target `Perseus` QD-normalized latency tracking.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PerseusTargetSample {
    pub last_ts_ms: u64,
    pub p99_local_us: u64,
    pub queue_depth: u32,
    pub normalized_us_x1000: u64,
    pub slow_since_ms: Option<u64>,
    pub severe_since_ms: Option<u64>,
    pub recovered_since_ms: Option<u64>,
}

/// Directed reachability observation recorded by an observer target (`Panorama`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WitnessObservation {
    pub observer_rack_id: RackId,
    pub reachable: bool,
    pub rtt_us: u64,
    pub ts_ms: u64,
}

/// Bounce event recorded for correlated rack/cluster storm detection (with retroactive refund).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BounceEvent {
    pub target_id: TargetId,
    pub rack_id: RackId,
    pub ts_ms: u64,
    #[serde(default)]
    pub penalty_added: u64,
    #[serde(default)]
    pub was_suppressed_before: bool,
}

/// Per-chain `4-Gate` single-shot mid-rebuild pivot tracking.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainPivotState {
    pub pivot_count: u8,
    pub standby_replacement: Option<TargetId>,
    pub pivoted_to_original: Option<TargetId>,
}

/// Persisted fault-isolation state embedded inside `PlacementState`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FaultTrackerState {
    /// Per-`(chain_id, target_id)` recovery stage (`chain_id -> target_id -> stage`).
    #[serde(default)]
    pub chain_stages: BTreeMap<u32, BTreeMap<u32, ChainMemberStage>>,
    /// Per-target `RFC 7196` penalty & timestamps (`target_id -> record`).
    #[serde(default)]
    pub flap: BTreeMap<u32, TargetFlapRecord>,
    /// Recent bounce events within `correlated_bounce_window_ms` for `+0` storm exemption.
    #[serde(default)]
    pub recent_bounces: Vec<BounceEvent>,
    /// Per-target `Perseus` latency samples (`target_id -> sample`).
    #[serde(default)]
    pub perseus: BTreeMap<u32, PerseusTargetSample>,
    /// `Panorama` directed witness matrix (`observer_id -> target_id -> observation`).
    #[serde(default)]
    pub witnesses: BTreeMap<u32, BTreeMap<u32, WitnessObservation>>,
    /// Recent fencing/eviction timestamps (ms) for `<= 1%/min` rate-limit circuit breaker.
    #[serde(default)]
    pub recent_eviction_ts_ms: Vec<u64>,
    /// Per-chain `4-Gate` single-shot pivot state (`chain_id -> state`).
    #[serde(default)]
    pub chain_pivots: BTreeMap<u32, ChainPivotState>,
}

/// Returns `true` for active serving states (`HealthyActive | DegradedSlow`), per `ADR-0012`.
#[inline]
pub const fn is_active_serving_state(state: TargetState) -> bool {
    matches!(
        state,
        TargetState::HealthyActive | TargetState::DegradedSlow
    )
}

/// Returns `true` for hard media/WAL errnos (`EIO=5`, `ENODEV=19`, `EROFS=30`) that justify
/// `< 1 s` immediate self-fencing into `EvictedRebuilding`, explicitly excluding transient/space
/// errors (`ENOSPC=28`, `ENOMEM=12`, `EAGAIN=11|35`).
#[inline]
pub const fn is_fatal_media_errno(errno: i32) -> bool {
    matches!(errno, 5 | 19 | 30)
}

/// Pure integer fixed-point exponential half-life decay (`penalty * 2^(-elapsed / half_life)`).
/// Bit-exact across macOS ARM64 and Linux x86_64 (`0` floating-point instructions).
pub fn decay_penalty(penalty: u64, elapsed_ms: u64, half_life_ms: u64) -> u64 {
    if penalty == 0 || elapsed_ms == 0 || half_life_ms == 0 {
        return penalty;
    }
    let full_halves = elapsed_ms / half_life_ms;
    if full_halves >= 64 {
        return 0;
    }
    let shifted = penalty >> full_halves;
    if shifted == 0 {
        return 0;
    }
    let rem_ms = elapsed_ms % half_life_ms;
    if rem_ms == 0 {
        return shifted;
    }
    // Map `rem_ms / half_life_ms` into `[0, 16)` with exact integer linear interpolation.
    let scaled = u128::from(rem_ms) * 16;
    let idx = (scaled / u128::from(half_life_ms)) as usize;
    let frac = scaled % u128::from(half_life_ms);
    let y0 = u128::from(POW2_NEG_SIXTEENTHS_Q16[idx.min(16)]);
    let y1 = u128::from(POW2_NEG_SIXTEENTHS_Q16[(idx + 1).min(16)]);
    let interp_q16 = y0 - ((y0 - y1) * frac) / u128::from(half_life_ms);
    ((u128::from(shifted) * interp_q16) >> 16) as u64
}

/// Computes exact milliseconds remaining until `decay_penalty(penalty, dt, half_life_ms) <= reuse_threshold`.
pub fn ms_until_reuse(penalty: u64, reuse_threshold: u64, half_life_ms: u64) -> u64 {
    if penalty <= reuse_threshold || half_life_ms == 0 {
        return 0;
    }
    let mut lo = 0u64;
    let mut hi = half_life_ms.saturating_mul(16);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if decay_penalty(penalty, mid, half_life_ms) <= reuse_threshold {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    lo
}

/// Deterministic integer reconnect stagger (`0..=5_000 ms`) preventing thundering-herd storms.
pub fn deterministic_stagger_ms(target_id: TargetId, chain_epoch: ChainEpoch) -> u64 {
    let mut x =
        ((u64::from(target_id.0)) << 32) ^ chain_epoch.0.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x ^= x >> 30;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^= x >> 31;
    x % 5_001
}

/// Evaluates `min_up_ratio` (`0.70` default) before fencing `candidate` out of active states.
/// On small clusters (`total <= 3`), allows up to `1` fault so 3-node clusters can still fence 1 bad drive.
pub fn check_min_up_ratio(
    targets: &BTreeMap<TargetId, TargetInfo>,
    candidate: TargetId,
    cfg: &FaultConfig,
) -> bool {
    let total = targets.len();
    if total == 0 {
        return false;
    }
    let up_after = targets
        .iter()
        .filter(|(tid, info)| **tid != candidate && is_active_serving_state(info.state))
        .count();
    if total <= 3 {
        return up_after >= total.saturating_sub(1);
    }
    (up_after as u64).saturating_mul(1_000) >= (total as u64).saturating_mul(cfg.min_up_ratio_x1000)
}

/// Evaluates `min_in_ratio` (`0.75` default) before evicting `candidate` into `EvictedRebuilding`.
/// On small clusters (`total <= 3`), allows up to `1` evicted drive.
pub fn check_min_in_ratio(
    targets: &BTreeMap<TargetId, TargetInfo>,
    candidate: TargetId,
    cfg: &FaultConfig,
) -> bool {
    let total = targets.len();
    if total == 0 {
        return false;
    }
    let in_after = targets
        .iter()
        .filter(|(tid, info)| **tid != candidate && info.state != TargetState::EvictedRebuilding)
        .count();
    if total <= 3 {
        return in_after >= total.saturating_sub(1);
    }
    (in_after as u64).saturating_mul(1_000) >= (total as u64).saturating_mul(cfg.min_in_ratio_x1000)
}

impl FaultTrackerState {
    pub fn set_chain_stage(
        &mut self,
        chain_id: ChainId,
        target_id: TargetId,
        stage: ChainMemberStage,
    ) {
        self.chain_stages
            .entry(chain_id.0)
            .or_default()
            .insert(target_id.0, stage);
    }

    pub fn remove_chain_stage(&mut self, chain_id: ChainId, target_id: TargetId) {
        if let Some(m) = self.chain_stages.get_mut(&chain_id.0) {
            m.remove(&target_id.0);
        }
    }

    pub fn chain_stage(&self, chain_id: ChainId, target_id: TargetId) -> Option<ChainMemberStage> {
        self.chain_stages
            .get(&chain_id.0)
            .and_then(|m| m.get(&target_id.0).copied())
    }

    /// Recomputes a target's global [`TargetState`] without EVER downgrading `HealthyActive`
    /// (or `DegradedSlow`) merely because a sibling chain is in `4a`/`4b` recovery.
    pub fn compute_global_recovery_state(
        &self,
        target_id: TargetId,
        current_state: TargetState,
    ) -> TargetState {
        if matches!(
            current_state,
            TargetState::TransientSuspect | TargetState::EvictedRebuilding
        ) {
            return current_state;
        }
        let mut any_serving = false;
        let mut any_4b = false;
        let mut any_4a = false;
        for chain_map in self.chain_stages.values() {
            if let Some(&stage) = chain_map.get(&target_id.0) {
                match stage {
                    ChainMemberStage::Serving => any_serving = true,
                    ChainMemberStage::TailSyncing4b => any_4b = true,
                    ChainMemberStage::CatchUp4a => any_4a = true,
                }
            }
        }
        if current_state == TargetState::DegradedSlow {
            TargetState::DegradedSlow
        } else if any_serving || current_state == TargetState::HealthyActive {
            TargetState::HealthyActive
        } else if any_4b {
            TargetState::TailSyncing
        } else if any_4a {
            TargetState::ProbationCatchUp
        } else {
            current_state
        }
    }

    /// Decays `target_id`'s flap penalty up to `now_ms`, updating `suppressed` if decayed `<= reuse`.
    pub fn decay_target_flap(
        &mut self,
        target_id: TargetId,
        now_ms: u64,
        cfg: &FaultConfig,
    ) -> u64 {
        let rec = self.flap.entry(target_id.0).or_default();
        if now_ms > rec.last_update_ms {
            let elapsed = now_ms - rec.last_update_ms;
            rec.penalty = decay_penalty(rec.penalty, elapsed, cfg.flap_half_life_ms);
            rec.last_update_ms = now_ms;
        }
        if rec.suppressed && rec.penalty <= cfg.flap_reuse_threshold {
            rec.suppressed = false;
        }
        rec.penalty
    }

    /// Records a bounce/flap event for `target_id`. Applies `+0` penalty (and retroactively refunds
    /// penalties for earlier targets in the same bounce window!) if a correlated rack (`>= 50%` of
    /// rack targets, min 2) or cluster (`>= 20%` of cluster targets, min 3) outage storm is detected.
    #[allow(clippy::too_many_arguments)]
    pub fn record_flap(
        &mut self,
        target_id: TargetId,
        rack_id: RackId,
        rack_target_count: usize,
        total_targets: usize,
        now_ms: u64,
        cfg: &FaultConfig,
    ) -> bool {
        let window_start = now_ms.saturating_sub(cfg.correlated_bounce_window_ms);
        self.recent_bounces.retain(|b| b.ts_ms >= window_start);
        let _ = self.decay_target_flap(target_id, now_ms, cfg);
        let was_suppressed_before = self.flap.get(&target_id.0).is_some_and(|r| r.suppressed);
        if !self
            .recent_bounces
            .iter()
            .any(|b| b.target_id == target_id && b.ts_ms == now_ms)
        {
            self.recent_bounces.push(BounceEvent {
                target_id,
                rack_id,
                ts_ms: now_ms,
                penalty_added: 0,
                was_suppressed_before,
            });
        }

        let distinct_in_rack: BTreeSet<u32> = self
            .recent_bounces
            .iter()
            .filter(|b| b.rack_id == rack_id)
            .map(|b| b.target_id.0)
            .collect();
        let distinct_in_cluster: BTreeSet<u32> =
            self.recent_bounces.iter().map(|b| b.target_id.0).collect();

        let correlated_rack = distinct_in_rack.len() >= 2
            && distinct_in_rack.len().saturating_mul(2) >= rack_target_count.max(2);
        let correlated_cluster = distinct_in_cluster.len() >= 3
            && (distinct_in_cluster.len() as u64).saturating_mul(5)
                >= (total_targets.max(1) as u64);

        if correlated_rack || correlated_cluster {
            // Correlated rack/cluster power or ToR bounce: `+0` penalty exemption AND retroactive
            // refund for earlier targets in the same correlated storm window (restoring unsuppressed
            // state if the refunded correlated bounce was what pushed penalty past suppress, `A-P2-2`)!
            let mut refunds: Vec<(TargetId, u64, bool)> = Vec::new();
            for ev in &mut self.recent_bounces {
                if ev.penalty_added > 0 && (correlated_cluster || ev.rack_id == rack_id) {
                    refunds.push((ev.target_id, ev.penalty_added, ev.was_suppressed_before));
                    ev.penalty_added = 0;
                }
            }
            for (tid, amt, was_supp_before) in refunds {
                let _ = self.decay_target_flap(tid, now_ms, cfg);
                if let Some(rec) = self.flap.get_mut(&tid.0) {
                    rec.penalty = rec.penalty.saturating_sub(amt);
                    if rec.suppressed
                        && (rec.penalty <= cfg.flap_reuse_threshold
                            || (!was_supp_before && rec.penalty < cfg.flap_suppress_threshold))
                    {
                        rec.suppressed = false;
                    }
                }
            }
            return false;
        }

        let rec = self.flap.entry(target_id.0).or_default();
        let before = rec.penalty;
        rec.penalty = rec
            .penalty
            .saturating_add(FLAP_PENALTY_UNIT)
            .min(cfg.flap_max_penalty);
        let added = rec.penalty.saturating_sub(before);
        rec.last_update_ms = now_ms;
        if rec.penalty >= cfg.flap_suppress_threshold {
            rec.suppressed = true;
        }
        if let Some(ev) = self
            .recent_bounces
            .iter_mut()
            .rev()
            .find(|b| b.target_id == target_id && b.ts_ms == now_ms)
        {
            ev.penalty_added = ev.penalty_added.saturating_add(added);
        }
        true
    }

    pub fn is_suppressed(
        &mut self,
        target_id: TargetId,
        now_ms: u64,
        cfg: &FaultConfig,
    ) -> (bool, u64) {
        let p = self.decay_target_flap(target_id, now_ms, cfg);
        let suppressed = self.flap.get(&target_id.0).is_some_and(|r| r.suppressed);
        if !suppressed {
            return (false, 0);
        }
        let wait = ms_until_reuse(p, cfg.flap_reuse_threshold, cfg.flap_half_life_ms);
        (true, wait)
    }

    /// Checks and records against the `<= 1%/min` cluster-wide eviction rate limit.
    pub fn allow_rate_limited_fence(
        &mut self,
        total_targets: usize,
        now_ms: u64,
        cfg: &FaultConfig,
    ) -> bool {
        let cutoff = now_ms.saturating_sub(60_000);
        self.recent_eviction_ts_ms.retain(|&ts| ts >= cutoff);
        // `max_evict_pct_per_min_x100 = 100` -> 1.00% of total_targets, floored at 1 so a
        // cluster with < 100 targets can still fence 1 genuinely failed drive per minute.
        let allowed = (((total_targets as u64).saturating_mul(cfg.max_evict_pct_per_min_x100))
            / 10_000)
            .max(1) as usize;
        self.recent_eviction_ts_ms.len() < allowed
    }

    pub fn record_fence_event(&mut self, now_ms: u64) {
        let cutoff = now_ms.saturating_sub(60_000);
        self.recent_eviction_ts_ms.retain(|&ts| ts >= cutoff);
        self.recent_eviction_ts_ms.push(now_ms);
    }

    /// Evaluates `Perseus` QD-normalized latency sample for `reporter_id`.
    /// Returns `Some(TargetState)` when a state transition (`DegradedSlow`, `HealthyActive`, or
    /// `TransientSuspect`) should occur.
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_perseus(
        &mut self,
        reporter_id: TargetId,
        current_state: TargetState,
        p99_local_us: u64,
        queue_depth: u32,
        now_ms: u64,
        targets: &BTreeMap<TargetId, TargetInfo>,
        cfg: &FaultConfig,
    ) -> Option<TargetState> {
        // Ignore idle cold drives (`QD < Q_min`) so `0 µs` samples never poison peer median,
        // and clear in-progress outlier/recovery timers so an idle period cannot bridge two
        // isolated samples into a false 0-ms transition (`A-P2-2`)!
        if queue_depth < cfg.perseus_min_queue_depth {
            if let Some(entry) = self.perseus.get_mut(&reporter_id.0) {
                entry.slow_since_ms = None;
                entry.severe_since_ms = None;
                entry.recovered_since_ms = None;
            }
            return None;
        }
        let norm = p99_local_us.saturating_mul(1_000) / u64::from(queue_depth);

        // Compute peer median from all other active reporting targets (fallback to all reporting).
        let mut peer_norms: Vec<u64> = self
            .perseus
            .iter()
            .filter(|(tid, s)| {
                **tid != reporter_id.0
                    && now_ms.saturating_sub(s.last_ts_ms)
                        <= cfg.panorama_window_ms.saturating_mul(3)
                    && targets
                        .get(&TargetId(**tid))
                        .is_some_and(|t| is_active_serving_state(t.state))
            })
            .map(|(_, s)| s.normalized_us_x1000)
            .collect();

        let entry = self.perseus.entry(reporter_id.0).or_default();
        // A-P1-5: Reset stale outlier/recovery timers across idle gaps (`QD == 0` / long silence)
        // so a single slow sample after an idle period never triggers 0-ms immediate downgrade!
        let stale_gap_ms = cfg
            .perseus_slow_duration_ms
            .max(cfg.panorama_window_ms)
            .saturating_mul(2);
        if entry.last_ts_ms > 0 && now_ms.saturating_sub(entry.last_ts_ms) > stale_gap_ms {
            entry.slow_since_ms = None;
            entry.severe_since_ms = None;
            entry.recovered_since_ms = None;
        }
        entry.last_ts_ms = now_ms;
        entry.p99_local_us = p99_local_us;
        entry.queue_depth = queue_depth;
        entry.normalized_us_x1000 = norm;

        if peer_norms.is_empty() {
            return None;
        }
        peer_norms.sort_unstable();
        let median = peer_norms[peer_norms.len() / 2].max(1);
        let ratio_x1000 = norm.saturating_mul(1_000) / median;

        if ratio_x1000 >= cfg.perseus_severe_ratio_x1000 {
            let slow_since = *entry.slow_since_ms.get_or_insert(now_ms);
            entry.recovered_since_ms = None;
            let severe_triggered = if p99_local_us > cfg.perseus_severe_min_p99_us {
                let since = *entry.severe_since_ms.get_or_insert(now_ms);
                now_ms.saturating_sub(since) > cfg.perseus_severe_duration_ms
                    && is_active_serving_state(current_state)
            } else {
                entry.severe_since_ms = None;
                false
            };
            if severe_triggered {
                let total = targets.len();
                if self.allow_rate_limited_fence(total, now_ms, cfg)
                    && check_min_up_ratio(targets, reporter_id, cfg)
                    && check_min_in_ratio(targets, reporter_id, cfg)
                {
                    return Some(TargetState::TransientSuspect);
                }
            }
            if current_state == TargetState::HealthyActive
                && now_ms.saturating_sub(slow_since) >= cfg.perseus_slow_duration_ms
            {
                return Some(TargetState::DegradedSlow);
            }
        } else if ratio_x1000 >= cfg.perseus_slow_ratio_x1000 {
            entry.severe_since_ms = None;
            entry.recovered_since_ms = None;
            let since = *entry.slow_since_ms.get_or_insert(now_ms);
            if current_state == TargetState::HealthyActive
                && now_ms.saturating_sub(since) >= cfg.perseus_slow_duration_ms
            {
                return Some(TargetState::DegradedSlow);
            }
        } else if ratio_x1000 < cfg.perseus_recover_ratio_x1000 {
            entry.slow_since_ms = None;
            entry.severe_since_ms = None;
            if current_state == TargetState::DegradedSlow {
                let since = *entry.recovered_since_ms.get_or_insert(now_ms);
                if now_ms.saturating_sub(since) >= cfg.perseus_recover_duration_ms {
                    entry.recovered_since_ms = None;
                    return Some(TargetState::HealthyActive);
                }
            } else {
                entry.recovered_since_ms = None;
            }
        } else {
            // Between 2x and 4x: reset slow, severe, and recovery hysteresis timers.
            entry.slow_since_ms = None;
            entry.severe_since_ms = None;
            entry.recovered_since_ms = None;
        }
        None
    }

    /// Records `Panorama` directed peer reachability observations from `reporter_id` and evaluates:
    /// 1. Asymmetric-observer **blame inversion** (single observer claiming `>= 3` targets across
    ///    `>= 2` racks unreachable while other observers witness them healthy -> fence observer!).
    /// 2. **2-rack witness fencing** (`>= 2` distinct non-blamed observer racks witnessing a target
    ///    unreachable -> fence suspect!).
    ///
    /// Returns list of `TargetId`s to fence into `TransientSuspect`.
    pub fn evaluate_panorama(
        &mut self,
        reporter_id: TargetId,
        reporter_rack_id: RackId,
        reports: &[PeerWitnessReport],
        now_ms: u64,
        targets: &BTreeMap<TargetId, TargetInfo>,
        cfg: &FaultConfig,
    ) -> Vec<TargetId> {
        let cutoff = now_ms.saturating_sub(cfg.panorama_window_ms);
        for obs_map in self.witnesses.values_mut() {
            obs_map.retain(|_, obs| obs.ts_ms >= cutoff);
        }
        self.witnesses.retain(|_, obs_map| !obs_map.is_empty());

        let obs_entry = self.witnesses.entry(reporter_id.0).or_default();
        for rep in reports {
            if rep.target_id == reporter_id {
                continue;
            }
            obs_entry.insert(
                rep.target_id.0,
                WitnessObservation {
                    observer_rack_id: reporter_rack_id,
                    reachable: rep.reachable,
                    rtt_us: rep.rtt_us,
                    ts_ms: now_ms,
                },
            );
        }

        // Step 1: Blame inversion check for `reporter_id`.
        let mut accused_targets: Vec<TargetId> = Vec::new();
        let mut accused_racks: BTreeSet<u16> = BTreeSet::new();
        if let Some(my_obs) = self.witnesses.get(&reporter_id.0) {
            for (&tid, obs) in my_obs {
                if !obs.reachable {
                    accused_targets.push(TargetId(tid));
                    if let Some(tinfo) = targets.get(&TargetId(tid)) {
                        accused_racks.insert(tinfo.rack_id.0);
                    }
                }
            }
        }
        if accused_targets.len() >= 3 && accused_racks.len() >= 2 {
            // Verify that at least one other observer sees at least one of these accused targets
            // as reachable (proving asymmetric local NIC/ToR issue on `reporter_id`).
            let contradicted_by_others = accused_targets.iter().any(|t| {
                self.witnesses.iter().any(|(&other_obs, m)| {
                    other_obs != reporter_id.0 && m.get(&t.0).is_some_and(|o| o.reachable)
                })
            });
            if contradicted_by_others {
                // Discard suspect observer's accusations and return `reporter_id` as candidate
                // (caller enforces incremental `min_up_ratio` + `<= 1%/min` rate limit!).
                self.witnesses.remove(&reporter_id.0);
                if targets
                    .get(&reporter_id)
                    .is_some_and(|t| is_active_serving_state(t.state))
                {
                    return vec![reporter_id];
                }
                return Vec::new();
            }
        }

        // Step 2: 2-rack witness check across all active targets accused in `reports`.
        // Caller enforces incremental `min_up_ratio` + `<= 1%/min` rate limit per fenced target!
        let mut to_fence = Vec::new();
        for rep in reports {
            if rep.reachable || rep.target_id == reporter_id {
                continue;
            }
            if !targets
                .get(&rep.target_id)
                .is_some_and(|t| is_active_serving_state(t.state))
            {
                continue;
            }
            let mut accusing_racks: BTreeSet<u16> = BTreeSet::new();
            for (&obs_id, m) in &self.witnesses {
                if obs_id == rep.target_id.0 {
                    continue;
                }
                if !targets
                    .get(&TargetId(obs_id))
                    .is_some_and(|t| is_active_serving_state(t.state))
                {
                    continue;
                }
                if let Some(obs) = m.get(&rep.target_id.0)
                    && !obs.reachable
                {
                    accusing_racks.insert(obs.observer_rack_id.0);
                }
            }
            if accusing_racks.len() >= 2 && !to_fence.contains(&rep.target_id) {
                to_fence.push(rep.target_id);
            }
        }
        to_fence
    }
}
