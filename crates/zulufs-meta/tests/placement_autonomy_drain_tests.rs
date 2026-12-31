//! Integration and deterministic FSM tests for `PlacementGroup` dynamic scale-out chain expansion,
//! non-destructive `Target Drain` (`preflight`, zero-weight `AllocView` traffic steering, `undrain`,
//! 3-replica `4a -> 4b -> Serving` swap), autonomous `4-Gate` `TryPivotRebuild`, `PurgeRetiredChain`,
//! and Raft `KEY_PLACEMENT_EXT_STATE` persistence across restarts.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use zulufs_common::{
    CancelTargetDrainReq, CatchUpDeltaReport, CatchUpProgressReport, ChainId, CompleteProbationReq,
    CompleteProbationResp, HealingTask, HostId, PollHealingTasksReq, PollHealingTasksResp,
    PromoteTailLearnerReq, RackId, RegisterTargetReq, ReportFatalIoReq, StartTargetDrainReq,
    TargetDrainPhase, TargetDrainStatusResp, TargetId, TargetState, TryPivotRebuildReq,
    ZulufsError,
};
use zulufs_kv::{RocksDbConfig, RocksDbEngine};
use zulufs_meta::placement::{FaultConfig, PlacementCmd, PlacementConfig, PlacementFsm};
use zulufs_meta::{MetaServer, MetaServerConfig};

fn reg_req(tid: u32, host_id: u32, rack_id: u16, boot: u64) -> RegisterTargetReq {
    RegisterTargetReq {
        target_id: TargetId(tid),
        host_id: HostId(host_id),
        rack_id: RackId(rack_id),
        endpoint: format!("127.0.0.1:{}", 24000 + tid),
        boot_instance_id: boot,
        total_bytes: 1_000_000_000_000,
        free_bytes: 900_000_000_000,
    }
}

#[test]
fn dynamic_scaleout_forms_distinct_host_rack_aware_chains_and_preserves_old_alloc_views() {
    let fsm = PlacementFsm::new(PlacementConfig::default());

    // 1. Register 3 initial targets across 3 hosts/racks -> 3 chains + AllocView(1).
    for i in 1..=3u32 {
        fsm.apply_cmd_for_test(
            PlacementCmd::RegisterTarget(reg_req(i, i, i as u16, 1)),
            1_000,
        )
        .unwrap();
    }
    let st1 = fsm.snapshot_state();
    assert_eq!(st1.chain_table.chains.len(), 3);
    assert_eq!(st1.active_alloc_view_id, 1);
    let view1 = st1.alloc_views[&1].clone();

    // 2. Add a 2nd NVMe drive `T10` on existing `HostId(1)` (`RackId(1)`):
    //    `4` healthy targets across `3` distinct hosts => scales to `4` chains, and EVERY chain
    //    strictly obeys `validate_distinct_hosts` (`T1` and `T10` never co-reside on one chain!).
    fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(10, 1, 1, 1)), 2_000)
        .unwrap();
    let st2 = fsm.snapshot_state();
    assert_eq!(st2.chain_table.chains.len(), 4);
    assert_eq!(st2.active_alloc_view_id, 2);
    for entry in st2.chain_table.chains.values() {
        entry
            .validate_distinct_hosts(&st2.chain_table.targets)
            .expect("strict distinct-HostId invariant must hold across multi-drive hosts");
    }

    // 3. Scale out with 3 new hosts (`T4..=T6` across `RackId(1..=3)`):
    //    `7` targets -> `7` chains, `AllocView` advances immediately for new files, while
    //    historical `AllocView(1)` remains bit-for-bit immutable (zero migration of existing files!).
    for (tid, rack) in [(4u32, 2u16), (5, 3), (6, 1)] {
        fsm.apply_cmd_for_test(
            PlacementCmd::RegisterTarget(reg_req(tid, tid, rack, 1)),
            3_000 + u64::from(tid),
        )
        .unwrap();
    }
    let st3 = fsm.snapshot_state();
    assert_eq!(st3.chain_table.chains.len(), 7);
    assert!(st3.active_alloc_view_id >= 5);
    assert_eq!(
        st3.alloc_views[&1], view1,
        "historical AllocView(1) must remain immutable so existing InodeStripeSeed files never migrate"
    );
    let active_view = &st3.alloc_views[&st3.active_alloc_view_id];
    let routed_chains: HashSet<ChainId> = active_view.slots.iter().copied().collect();
    assert_eq!(
        routed_chains.len(),
        7,
        "newly minted AllocView must immediately distribute new files across all 7 healthy chains"
    );
    for entry in st3.chain_table.chains.values() {
        entry
            .validate_distinct_hosts(&st3.chain_table.targets)
            .unwrap();
        let racks: HashSet<RackId> = entry
            .members
            .iter()
            .map(|m| st3.chain_table.targets[m].rack_id)
            .collect();
        assert_eq!(
            racks.len(),
            3,
            "with >= 3 healthy racks available, chain {:?} should span 3 distinct racks",
            entry.chain_id
        );
    }
}

#[test]
fn target_drain_preflight_zero_weight_steering_undrain_and_nondestructive_3_replica_swap() {
    let fsm = PlacementFsm::new(PlacementConfig::default());
    for i in 1..=3u32 {
        fsm.apply_cmd_for_test(
            PlacementCmd::RegisterTarget(reg_req(i, i, i as u16, 1)),
            1_000,
        )
        .unwrap();
    }

    // 1. Preflight check on a 3-host RF=3 cluster MUST reject non-force `Target Drain`!
    let err = fsm
        .apply_cmd_for_test(
            PlacementCmd::StartTargetDrain(StartTargetDrainReq {
                target_id: TargetId(3),
                force: false,
            }),
            2_000,
        )
        .expect_err("3-host RF=3 cluster has no distinct-host replacement without --force");
    assert!(
        err.to_string().contains("preflight failed"),
        "unexpected error: {err}"
    );

    // 2. Scale out with `T4` (`HostId(4)`, `RackId(4)`): now 4 chains exist, and at least one
    //    chain (`ChainId(4)`) does NOT contain `TargetId(3)`.
    fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(4, 4, 4, 1)), 3_000)
        .unwrap();
    let st_4 = fsm.snapshot_state();
    assert_eq!(st_4.chain_table.chains.len(), 4);

    // 3. Start non-destructive `Target Drain` on `TargetId(3)`:
    let raw_start = fsm
        .apply_cmd_for_test(
            PlacementCmd::StartTargetDrain(StartTargetDrainReq {
                target_id: TargetId(3),
                force: false,
            }),
            4_000,
        )
        .unwrap();
    let start_resp: TargetDrainStatusResp = zulufs_common::decode_compact(&raw_start).unwrap();
    assert_eq!(start_resp.phase, TargetDrainPhase::Draining);
    assert!(!start_resp.remaining_chains.is_empty());

    let st_draining = fsm.snapshot_state();
    assert_eq!(
        st_draining.chain_table.targets[&TargetId(3)].state,
        TargetState::HealthyActive,
        "draining target must remain HealthyActive (3 replicas live) until replacement finishes 4a+4b!"
    );
    let drain_view = &st_draining.alloc_views[&st_draining.active_alloc_view_id];
    for &cid in drain_view.slots.iter() {
        assert!(
            !st_draining.chain_table.chains[&cid]
                .members
                .contains(&TargetId(3)),
            "zero-weight AllocView traffic steering must route 0 new slots to draining T3!"
        );
    }

    // 4. Cancel drain (`undrain`): restores `AllocView` weight for `T3` and clears drain plan!
    let raw_cancel = fsm
        .apply_cmd_for_test(
            PlacementCmd::CancelTargetDrain(CancelTargetDrainReq {
                target_id: TargetId(3),
            }),
            4_500,
        )
        .unwrap();
    let cancel_resp: TargetDrainStatusResp = zulufs_common::decode_compact(&raw_cancel).unwrap();
    assert_eq!(cancel_resp.phase, TargetDrainPhase::NotDraining);
    let st_undrained = fsm.snapshot_state();
    let undrained_view = &st_undrained.alloc_views[&st_undrained.active_alloc_view_id];
    assert!(
        undrained_view.slots.iter().any(|cid| {
            st_undrained.chain_table.chains[cid]
                .members
                .contains(&TargetId(3))
        }),
        "undrain must restore AllocView slots to chains containing T3"
    );

    // 5. Re-start `Target Drain` on `T3` and drive `T4`'s assigned `4a -> 4b -> PromoteTailLearner`
    //    tasks to completion while every chain keeps `3` active members throughout!
    fsm.apply_cmd_for_test(
        PlacementCmd::StartTargetDrain(StartTargetDrainReq {
            target_id: TargetId(3),
            force: false,
        }),
        5_000,
    )
    .unwrap();

    for step in 0..8u64 {
        let poll_raw = fsm
            .apply_cmd_for_test(
                PlacementCmd::PollHealingTasks(PollHealingTasksReq {
                    target_id: TargetId(4),
                    boot_instance_id: 1,
                    progress_reports: Vec::new(),
                    delta_reports: Vec::new(),
                    purged_chains: Vec::new(),
                    capacity_failed_chains: Vec::new(),
                }),
                6_000 + step * 100,
            )
            .unwrap();
        let poll: PollHealingTasksResp = zulufs_common::decode_compact(&poll_raw).unwrap();
        if poll.tasks.is_empty() {
            break;
        }
        for task in poll.tasks {
            match task {
                HealingTask::RunCatchUp4a {
                    chain_id,
                    replace_member,
                } => {
                    assert_eq!(replace_member, TargetId(3));
                    assert_eq!(
                        fsm.snapshot_state().chain_table.chains[&chain_id]
                            .members
                            .len(),
                        3,
                        "full 3-member chain must stay intact during 4a catch-up"
                    );
                    let cp_raw = fsm
                        .apply_cmd_for_test(
                            PlacementCmd::CompleteProbation(CompleteProbationReq {
                                chain_id,
                                target_id: TargetId(4),
                                residual_delta_bytes: 0,
                            }),
                            6_050 + step * 100,
                        )
                        .unwrap();
                    let cp: CompleteProbationResp = zulufs_common::decode_compact(&cp_raw).unwrap();
                    assert!(
                        cp.attached,
                        "authorized drain replacement must attach onto RF=3 chain"
                    );
                    let ep = cp.chain_table.chains[&chain_id].chain_epoch;
                    let unconfirmed = fsm.apply_cmd_for_test(
                        PlacementCmd::PromoteTailLearner(PromoteTailLearnerReq {
                            chain_id,
                            replace_member: TargetId(3),
                            expected_chain_epoch: Some(ep),
                        }),
                        6_060 + step * 100,
                    );
                    assert!(
                        matches!(unconfirmed, Err(ZulufsError::LockConflict(_))),
                        "PromoteTailLearner must refuse opening promoted epoch before retiring replica T3 acknowledges read fence: {unconfirmed:?}"
                    );
                    fsm.apply_cmd_for_test(
                        PlacementCmd::ConfirmChainMemberRetirement {
                            chain_id,
                            target_id: TargetId(3),
                            boot_instance_id: 1,
                            fenced_up_to_epoch: ep,
                            via_lease_expiry: false,
                        },
                        6_070 + step * 100,
                    )
                    .unwrap();
                    fsm.apply_cmd_for_test(
                        PlacementCmd::PromoteTailLearner(PromoteTailLearnerReq {
                            chain_id,
                            replace_member: TargetId(3),
                            expected_chain_epoch: Some(ep),
                        }),
                        6_080 + step * 100,
                    )
                    .unwrap();
                }
                HealingTask::RunPromote4b {
                    chain_id,
                    replace_member,
                    expected_chain_epoch,
                } => {
                    fsm.apply_cmd_for_test(
                        PlacementCmd::ConfirmChainMemberRetirement {
                            chain_id,
                            target_id: replace_member,
                            boot_instance_id: 1,
                            fenced_up_to_epoch: expected_chain_epoch,
                            via_lease_expiry: false,
                        },
                        6_085 + step * 100,
                    )
                    .unwrap();
                    fsm.apply_cmd_for_test(
                        PlacementCmd::PromoteTailLearner(PromoteTailLearnerReq {
                            chain_id,
                            replace_member,
                            expected_chain_epoch: Some(expected_chain_epoch),
                        }),
                        6_090 + step * 100,
                    )
                    .unwrap();
                }
                HealingTask::PurgeRetiredChain { .. }
                | HealingTask::EstimateCatchUpDelta { .. } => {}
            }
        }
    }

    let st_done = fsm.snapshot_state();
    assert_eq!(
        st_done.ext.drain_phase(TargetId(3)),
        TargetDrainPhase::Completed
    );
    assert_eq!(
        st_done.chain_table.targets[&TargetId(3)].state,
        TargetState::EvictedRebuilding
    );
    for entry in st_done.chain_table.chains.values() {
        assert!(!entry.members.contains(&TargetId(3)));
        assert_eq!(entry.members.len(), 3);
        entry
            .validate_distinct_hosts(&st_done.chain_table.targets)
            .unwrap();
    }
}

#[test]
fn evicted_rebuild_auto_4_gate_pivot_freezes_standby_and_emits_purge_retired_chain() {
    let fsm = PlacementFsm::new(PlacementConfig {
        auto_expand_chains: false,
        ..PlacementConfig::default()
    });
    for i in 1..=4u32 {
        fsm.apply_cmd_for_test(
            PlacementCmd::RegisterTarget(reg_req(i, i, i as u16, 1)),
            1_000,
        )
        .unwrap();
    }

    // 1. `T3` suffers `ReportFatalIo` -> immediately fenced to `EvictedRebuilding`.
    fsm.apply_cmd_for_test(
        PlacementCmd::ReportFatalIo(ReportFatalIoReq {
            target_id: TargetId(3),
            boot_instance_id: 1,
            errno_code: 5,
            reason: "simulated EIO".into(),
        }),
        2_000,
    )
    .unwrap();

    // 2. Spare `T4` polls healing tasks -> automatically assigned `RunCatchUp4a` for `ChainId(1..=3)`.
    //    `T4` reports `25%` progress with `512 GiB` remaining.
    let poll1_raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::PollHealingTasks(PollHealingTasksReq {
                target_id: TargetId(4),
                boot_instance_id: 1,
                progress_reports: Vec::new(),
                delta_reports: Vec::new(),
                purged_chains: Vec::new(),
                capacity_failed_chains: Vec::new(),
            }),
            2_500,
        )
        .unwrap();
    let poll1: PollHealingTasksResp = zulufs_common::decode_compact(&poll1_raw).unwrap();
    assert_eq!(poll1.tasks.len(), 3);

    let gib = 1024 * 1024 * 1024u64;
    let big_rem = 512 * gib;
    fsm.apply_cmd_for_test(
        PlacementCmd::PollHealingTasks(PollHealingTasksReq {
            target_id: TargetId(4),
            boot_instance_id: 1,
            progress_reports: vec![
                CatchUpProgressReport {
                    chain_id: ChainId(1),
                    progress_pct: 25,
                    remaining_bytes: big_rem,
                },
                CatchUpProgressReport {
                    chain_id: ChainId(2),
                    progress_pct: 25,
                    remaining_bytes: big_rem,
                },
                CatchUpProgressReport {
                    chain_id: ChainId(3),
                    progress_pct: 25,
                    remaining_bytes: big_rem,
                },
            ],
            delta_reports: Vec::new(),
            purged_chains: Vec::new(),
            capacity_failed_chains: Vec::new(),
        }),
        3_000,
    )
    .unwrap();

    // 3a. `T3` reboots (`boot_instance_id = 2`) and soaks for `>= 30 s` (`40_000 ms`):
    //     Before `T3` reports `original_delta_bytes`, auto-pivot MUST be deferred and `T3`
    //     must receive `EstimateCatchUpDelta` for `ChainId(1..=3)`.
    fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(3, 3, 3, 2)), 4_000)
        .unwrap();
    let poll_est_raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::PollHealingTasks(PollHealingTasksReq {
                target_id: TargetId(3),
                boot_instance_id: 2,
                progress_reports: Vec::new(),
                delta_reports: Vec::new(),
                purged_chains: Vec::new(),
                capacity_failed_chains: Vec::new(),
            }),
            40_000,
        )
        .unwrap();
    let poll_est: PollHealingTasksResp = zulufs_common::decode_compact(&poll_est_raw).unwrap();
    assert_eq!(poll_est.tasks.len(), 3);
    assert!(
        poll_est
            .tasks
            .iter()
            .all(|t| matches!(t, HealingTask::EstimateCatchUpDelta { .. })),
        "soaking evicted original without delta estimate must receive EstimateCatchUpDelta first: {:?}",
        poll_est.tasks
    );
    assert_eq!(
        fsm.snapshot_state().ext.healing_plans[&1].learner_target,
        TargetId(4),
        "auto-pivot must defer while original_delta_bytes is unknown"
    );

    // 3b. If `T3` reports a huge catch-up delta (`300 GiB`, so `512 GiB - 300 GiB = 212 GiB < 256 GiB`
    //     minimum net savings), the 4-Gate savings check MUST reject pivoting!
    let poll_huge_delta_raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::PollHealingTasks(PollHealingTasksReq {
                target_id: TargetId(3),
                boot_instance_id: 2,
                progress_reports: Vec::new(),
                delta_reports: (1..=3u32)
                    .map(|c| CatchUpDeltaReport {
                        chain_id: ChainId(c),
                        delta_bytes: 300 * gib,
                    })
                    .collect(),
                purged_chains: Vec::new(),
                capacity_failed_chains: Vec::new(),
            }),
            40_500,
        )
        .unwrap();
    let poll_huge_delta: PollHealingTasksResp =
        zulufs_common::decode_compact(&poll_huge_delta_raw).unwrap();
    assert!(
        poll_huge_delta.tasks.is_empty(),
        "insufficient net byte savings (512 GiB - 300 GiB < 256 GiB) must NOT trigger auto-pivot"
    );
    assert_eq!(
        fsm.snapshot_state().ext.healing_plans[&1].learner_target,
        TargetId(4)
    );

    // 3c. `T3` reboots on restored storage (`boot_instance_id = 3`), invalidating stale delta
    //     estimates, soaks `>= 30 s`, and reports a small `10 GiB` catch-up delta
    //     (`512 GiB >= 10 GiB + 256 GiB`): auto-pivot fires and assigns `RunCatchUp4a` to `T3`!
    fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(3, 3, 3, 3)), 45_000)
        .unwrap();
    assert!(
        fsm.snapshot_state().ext.healing_plans[&1]
            .original_delta_bytes
            .is_none(),
        "rebooting original target must invalidate cached original_delta_bytes"
    );
    let poll_t3_raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::PollHealingTasks(PollHealingTasksReq {
                target_id: TargetId(3),
                boot_instance_id: 3,
                progress_reports: Vec::new(),
                delta_reports: (1..=3u32)
                    .map(|c| CatchUpDeltaReport {
                        chain_id: ChainId(c),
                        delta_bytes: 10 * gib,
                    })
                    .collect(),
                purged_chains: Vec::new(),
                capacity_failed_chains: Vec::new(),
            }),
            80_000,
        )
        .unwrap();
    let poll_t3: PollHealingTasksResp = zulufs_common::decode_compact(&poll_t3_raw).unwrap();
    assert_eq!(
        poll_t3.tasks.len(),
        3,
        "after 30s soak and >=256GiB net savings over 10GiB delta, 4-Gate auto-pivot must assign CatchUp4a back to T3"
    );
    assert!(
        poll_t3
            .tasks
            .iter()
            .all(|t| matches!(t, HealingTask::RunCatchUp4a { .. }))
    );
    let st_pivoted = fsm.snapshot_state();
    assert_eq!(
        st_pivoted.fault.chain_pivots[&1].standby_replacement,
        Some(TargetId(4))
    );

    // 3d. A stale in-flight `CompleteProbation` from superseded worker `T4` MUST be rejected
    //     (`attached == false`) so `T4` cannot attach as `tail_learner` ahead of pivoted `T3`!
    let stale_t4_cp_raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::CompleteProbation(CompleteProbationReq {
                chain_id: ChainId(1),
                target_id: TargetId(4),
                residual_delta_bytes: 0,
            }),
            80_500,
        )
        .unwrap();
    let stale_t4_cp: CompleteProbationResp =
        zulufs_common::decode_compact(&stale_t4_cp_raw).unwrap();
    assert!(
        !stale_t4_cp.attached,
        "revoked standby worker T4 must not be allowed to CompleteProbation after pivot to T3"
    );
    assert_eq!(
        fsm.snapshot_state().chain_table.chains[&ChainId(1)].tail_learner,
        None
    );

    // 4. Once `T3` promotes back to `Serving`, `T4` receives `PurgeRetiredChain` to reclaim partial 4a chunks!
    for cid_num in 1..=3u32 {
        let cid = ChainId(cid_num);
        let cp_raw = fsm
            .apply_cmd_for_test(
                PlacementCmd::CompleteProbation(CompleteProbationReq {
                    chain_id: cid,
                    target_id: TargetId(3),
                    residual_delta_bytes: 0,
                }),
                81_000 + u64::from(cid_num),
            )
            .unwrap();
        let cp: CompleteProbationResp = zulufs_common::decode_compact(&cp_raw).unwrap();
        assert!(cp.attached);
        let ep = cp.chain_table.chains[&cid].chain_epoch;
        fsm.apply_cmd_for_test(
            PlacementCmd::PromoteTailLearner(PromoteTailLearnerReq {
                chain_id: cid,
                replace_member: TargetId(3),
                expected_chain_epoch: Some(ep),
            }),
            82_000 + u64::from(cid_num),
        )
        .unwrap();
    }

    let poll_t4_purge_raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::PollHealingTasks(PollHealingTasksReq {
                target_id: TargetId(4),
                boot_instance_id: 1,
                progress_reports: Vec::new(),
                delta_reports: Vec::new(),
                purged_chains: Vec::new(),
                capacity_failed_chains: Vec::new(),
            }),
            85_000,
        )
        .unwrap();
    let poll_t4_purge: PollHealingTasksResp =
        zulufs_common::decode_compact(&poll_t4_purge_raw).unwrap();
    let purge_chains: HashSet<ChainId> = poll_t4_purge
        .tasks
        .iter()
        .filter_map(|t| match t {
            HealingTask::PurgeRetiredChain { chain_id, .. } => Some(*chain_id),
            _ => None,
        })
        .collect();
    assert_eq!(purge_chains.len(), 3);
}

#[tokio::test]
async fn force_drained_original_never_auto_pivots_and_auto_pivot_seeds_coordinator_lease() {
    // Part A (Finding #7): `--force` drained target (`Completed` + `EvictedRebuilding`) that keeps
    // heartbeating/soaking MUST NOT receive `EstimateCatchUpDelta`, auto-pivot, or explicit pivot!
    let fsm = PlacementFsm::new(PlacementConfig {
        auto_expand_chains: false,
        ..PlacementConfig::default()
    });
    for i in 1..=4u32 {
        fsm.apply_cmd_for_test(
            PlacementCmd::RegisterTarget(reg_req(i, i, i as u16, 1)),
            1_000,
        )
        .unwrap();
    }
    let force_raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::StartTargetDrain(StartTargetDrainReq {
                target_id: TargetId(3),
                force: true,
            }),
            2_000,
        )
        .unwrap();
    let force_st: TargetDrainStatusResp = zulufs_common::decode_compact(&force_raw).unwrap();
    assert_eq!(force_st.phase, TargetDrainPhase::Completed);

    let gib = 1024 * 1024 * 1024u64;
    fsm.apply_cmd_for_test(
        PlacementCmd::PollHealingTasks(PollHealingTasksReq {
            target_id: TargetId(4),
            boot_instance_id: 1,
            progress_reports: (1..=3u32)
                .map(|c| CatchUpProgressReport {
                    chain_id: ChainId(c),
                    progress_pct: 20,
                    remaining_bytes: 512 * gib,
                })
                .collect(),
            delta_reports: Vec::new(),
            purged_chains: Vec::new(),
            capacity_failed_chains: Vec::new(),
        }),
        2_500,
    )
    .unwrap();

    // Force-drained `T3` re-registers (`boot_instance_id = 2`) and soaks `>= 30 s` (`45_000 ms`):
    fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(3, 3, 3, 2)), 3_000)
        .unwrap();
    let drained_poll_raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::PollHealingTasks(PollHealingTasksReq {
                target_id: TargetId(3),
                boot_instance_id: 2,
                progress_reports: Vec::new(),
                delta_reports: (1..=3u32)
                    .map(|c| CatchUpDeltaReport {
                        chain_id: ChainId(c),
                        delta_bytes: 0,
                    })
                    .collect(),
                purged_chains: Vec::new(),
                capacity_failed_chains: Vec::new(),
            }),
            45_000,
        )
        .unwrap();
    let drained_poll: PollHealingTasksResp =
        zulufs_common::decode_compact(&drained_poll_raw).unwrap();
    assert!(
        drained_poll
            .tasks
            .iter()
            .all(|t| matches!(t, HealingTask::PurgeRetiredChain { .. })),
        "administratively force-drained T3 must never receive EstimateCatchUpDelta or RunCatchUp4a: {:?}",
        drained_poll.tasks
    );
    assert_eq!(
        fsm.snapshot_state().chain_table.targets[&TargetId(3)].state,
        TargetState::EvictedRebuilding
    );
    assert_eq!(
        fsm.snapshot_state().ext.healing_plans[&1].learner_target,
        TargetId(4),
        "replacement T4 must remain active learner without auto-pivoting back to drained T3"
    );
    let explicit_pivot_raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::TryPivotRebuild(TryPivotRebuildReq {
                chain_id: ChainId(1),
                original_target: TargetId(3),
                replacement_target: TargetId(4),
                replacement_progress_pct: 20,
                replacement_remaining_bytes: 512 * gib,
                original_delta_bytes: 0,
            }),
            46_000,
        )
        .unwrap();
    let explicit_pivot_resp: zulufs_common::TryPivotRebuildResp =
        zulufs_common::decode_compact(&explicit_pivot_raw).unwrap();
    assert!(
        !explicit_pivot_resp.pivoted && explicit_pivot_resp.reason.contains("drained"),
        "TryPivotRebuild onto a drained target without undrain must be rejected: {explicit_pivot_resp:?}"
    );

    // Part B (Finding #6): On a live `MetaServer`, when automatic 4-Gate pivot revives a faulted
    // (`EvictedRebuilding`, lease-pruned) original target `T3` back to `ProbationCatchUp`,
    // `PlacementService` MUST seed a fresh coordinator lease so if `T3` immediately stops
    // heartbeating, `sweep_expired_targets_once` fences `T3` after `target_grace_ms`!
    let kv = Arc::new(zulufs_kv::MemoryEngine::new());
    let srv = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            placement: PlacementConfig {
                auto_expand_chains: false,
                target_grace_ms: 250,
                fault: FaultConfig {
                    pivot_original_soak_ms: 80,
                    ..FaultConfig::default()
                },
                ..PlacementConfig::default()
            },
            // Disable background auto-sweep so we control sweep timing deterministically.
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        kv,
    )
    .await
    .unwrap();
    let mut members = BTreeMap::new();
    members.insert(1, srv.endpoint().clone());
    srv.initialize_cluster(members).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !srv.placement().is_leader() {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    for i in 1..=4u32 {
        srv.placement()
            .register_target(reg_req(i, i, i as u16, 1))
            .await
            .unwrap();
    }
    srv.placement()
        .report_fatal_io(ReportFatalIoReq {
            target_id: TargetId(3),
            boot_instance_id: 1,
            errno_code: 5,
            reason: "EIO before reboot".into(),
        })
        .await
        .unwrap();

    // `T4` starts 4a (`20%`, `512 GiB` remaining).
    srv.placement()
        .poll_healing_tasks(PollHealingTasksReq {
            target_id: TargetId(4),
            boot_instance_id: 1,
            progress_reports: Vec::new(),
            delta_reports: Vec::new(),
            purged_chains: Vec::new(),
            capacity_failed_chains: Vec::new(),
        })
        .await
        .unwrap();
    srv.placement()
        .poll_healing_tasks(PollHealingTasksReq {
            target_id: TargetId(4),
            boot_instance_id: 1,
            progress_reports: (1..=3u32)
                .map(|c| CatchUpProgressReport {
                    chain_id: ChainId(c),
                    progress_pct: 20,
                    remaining_bytes: 512 * gib,
                })
                .collect(),
            delta_reports: Vec::new(),
            purged_chains: Vec::new(),
            capacity_failed_chains: Vec::new(),
        })
        .await
        .unwrap();

    // `T3` reboots (`boot_instance_id = 2`): still `EvictedRebuilding` while soaking, so its
    // coordinator lease is pruned during soak.
    srv.placement()
        .register_target(reg_req(3, 3, 3, 2))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;

    // Keep `T1`, `T2`, `T4` heartbeating, then trigger auto-pivot via `T3`'s `poll_healing_tasks`
    // with `delta_bytes = 0` (note `poll_healing_tasks` does NOT call `register_target` or
    // `update_target_capacity`!).
    for tid in [1u32, 2, 4] {
        srv.placement()
            .register_target(reg_req(tid, tid, tid as u16, 1))
            .await
            .unwrap();
    }
    let pivoted_poll = srv
        .placement()
        .poll_healing_tasks(PollHealingTasksReq {
            target_id: TargetId(3),
            boot_instance_id: 2,
            progress_reports: Vec::new(),
            delta_reports: (1..=3u32)
                .map(|c| CatchUpDeltaReport {
                    chain_id: ChainId(c),
                    delta_bytes: 0,
                })
                .collect(),
            purged_chains: Vec::new(),
            capacity_failed_chains: Vec::new(),
        })
        .await
        .unwrap();
    assert_eq!(pivoted_poll.tasks.len(), 3);
    assert_eq!(
        srv.placement()
            .get_chain_table()
            .await
            .unwrap()
            .chain_table
            .targets[&TargetId(3)]
            .state,
        TargetState::ProbationCatchUp,
        "auto-pivot must revive T3 to ProbationCatchUp"
    );

    // Now `T3` stops heartbeating while `T1`, `T2`, `T4` stay alive past `target_grace_ms` (`250 ms`).
    tokio::time::sleep(Duration::from_millis(160)).await;
    for tid in [1u32, 2, 4] {
        srv.placement()
            .register_target(reg_req(tid, tid, tid as u16, 1))
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(150)).await;

    let fenced_count = srv.placement().sweep_expired_targets_once().await.unwrap();
    assert_eq!(
        fenced_count, 1,
        "auto-pivoted T3 must have a seeded coordinator lease that expires when T3 stops heartbeating"
    );
    assert_ne!(
        srv.placement()
            .get_chain_table()
            .await
            .unwrap()
            .chain_table
            .targets[&TargetId(3)]
            .state,
        TargetState::ProbationCatchUp,
        "expired T3 lease must fence T3 out of ProbationCatchUp"
    );
    srv.shutdown().await;
}

#[tokio::test]
async fn placement_ext_state_persists_across_rocksdb_meta_server_restart() {
    let td = tempfile::tempdir().unwrap();
    let addr_str;
    let weak_kv;
    {
        let kv = Arc::new(RocksDbEngine::open(td.path(), RocksDbConfig::default()).unwrap());
        weak_kv = Arc::downgrade(&kv);
        let srv = MetaServer::start(
            MetaServerConfig {
                node_id: 1,
                bind_addr: "127.0.0.1:0".into(),
                ..MetaServerConfig::default()
            },
            kv,
        )
        .await
        .unwrap();
        addr_str = srv.endpoint().as_str().to_owned();
        let mut members = BTreeMap::new();
        members.insert(1, srv.endpoint().clone());
        srv.initialize_cluster(members).await.unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while !srv.placement().is_leader() {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        for i in 1..=4u32 {
            srv.placement()
                .register_target(reg_req(i, i, i as u16, 1))
                .await
                .unwrap();
        }
        let drain_st = srv
            .placement()
            .start_target_drain(StartTargetDrainReq {
                target_id: TargetId(3),
                force: false,
            })
            .await
            .unwrap();
        assert_eq!(drain_st.phase, TargetDrainPhase::Draining);
        srv.shutdown().await;
    }

    let drop_deadline = Instant::now() + Duration::from_secs(3);
    while weak_kv.upgrade().is_some() {
        assert!(
            Instant::now() < drop_deadline,
            "RocksDbEngine Arc still held"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Reopen `MetaServer` from the same RocksDB directory and verify `TargetDrainPhase::Draining`
    // and healing plans were atomically persisted under `b"placement/ext_state"`!
    let kv2 = Arc::new(RocksDbEngine::open(td.path(), RocksDbConfig::default()).unwrap());
    let srv2 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: addr_str,
            ..MetaServerConfig::default()
        },
        kv2,
    )
    .await
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !srv2.placement().is_leader() {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let drain_after = srv2
        .placement()
        .get_drain_status(zulufs_common::GetDrainStatusReq {
            target_id: TargetId(3),
        })
        .await
        .unwrap();
    assert_eq!(drain_after.phase, TargetDrainPhase::Draining);
    let cluster_st = srv2.placement().get_cluster_status().await.unwrap();
    assert_eq!(cluster_st.chains.len(), 4);
    srv2.shutdown().await;
}

#[tokio::test]
async fn restarted_draining_member_is_fenced_without_lease_renewal_and_drain_waits_for_rf_rebuild()
{
    let kv = Arc::new(zulufs_kv::MemoryEngine::new());
    let srv = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            placement: PlacementConfig {
                auto_expand_chains: true,
                target_grace_ms: 400,
                ..PlacementConfig::default()
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        kv,
    )
    .await
    .unwrap();
    let mut members = BTreeMap::new();
    members.insert(1, srv.endpoint().clone());
    srv.initialize_cluster(members).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !srv.placement().is_leader() {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    for i in 1..=4u32 {
        srv.placement()
            .register_target(reg_req(i, i, i as u16, 1))
            .await
            .unwrap();
    }

    // Begin non-destructive drain on `TargetId(3)` while `T3` is still active on 3 chains.
    let start_drain = srv
        .placement()
        .start_target_drain(StartTargetDrainReq {
            target_id: TargetId(3),
            force: false,
        })
        .await
        .unwrap();
    assert_eq!(start_drain.phase, TargetDrainPhase::Draining);
    let initial_draining_cids: Vec<ChainId> = start_drain
        .remaining_chains
        .iter()
        .map(|p| p.chain_id)
        .collect();
    assert!(!initial_draining_cids.is_empty());

    let epochs_before: BTreeMap<ChainId, u64> = {
        let ct = srv.placement().get_chain_table().await.unwrap().chain_table;
        initial_draining_cids
            .iter()
            .map(|&cid| (cid, ct.chains[&cid].chain_epoch.0))
            .collect()
    };

    // 1. `TargetId(3)` restarts mid-drain (`boot_instance_id = 2`) and sends a heartbeat
    //    (and then `register_target` with `boot_instance_id = 3`):
    //    - `T3` MUST be immediately removed from `chain.members` with `chain_epoch` bumped;
    //    - `T3` MUST transition to `EvictedRebuilding` and receive `lease_renewed == false`;
    //    - `TargetDrainPhase` MUST remain `Draining` (NOT prematurely `Completed`!) until
    //      replacement `T4` finishes rebuilding all evacuated chains back to `RF = 3`!
    let hb_resp = srv
        .placement()
        .target_heartbeat(zulufs_common::TargetHeartbeatReq {
            target_id: TargetId(3),
            boot_instance_id: 2,
            heartbeat_seq: 1,
            free_bytes: 900_000_000_000,
            total_bytes: 1_000_000_000_000,
            worker_progress_tickets: vec![1, 1],
        })
        .await
        .unwrap();
    assert!(
        !hb_resp.lease_renewed,
        "restarted draining member must NOT have its coordinator lease renewed"
    );
    assert_eq!(
        hb_resp.chain_table.targets[&TargetId(3)].state,
        TargetState::EvictedRebuilding
    );
    for &cid in &initial_draining_cids {
        let entry = &hb_resp.chain_table.chains[&cid];
        assert!(
            !entry.members.contains(&TargetId(3)),
            "restarted draining member T3 must be immediately fenced out of {cid:?}"
        );
        assert!(
            entry.chain_epoch.0 > epochs_before[&cid],
            "fencing restarted draining member must bump ChainEpoch on {cid:?}"
        );
    }

    // Verify `register_target` on a fresh `Draining` restart (`T2` draining -> `register_target`
    // with new `boot_instance_id`) ALSO fences memberships and withholds lease renewal!
    let reg_restarted = srv
        .placement()
        .register_target(reg_req(3, 3, 3, 3))
        .await
        .unwrap();
    assert_eq!(
        reg_restarted.chain_table.targets[&TargetId(3)].state,
        TargetState::EvictedRebuilding
    );

    let mid_status = srv
        .placement()
        .get_drain_status(zulufs_common::GetDrainStatusReq {
            target_id: TargetId(3),
        })
        .await
        .unwrap();
    assert_eq!(
        mid_status.phase,
        TargetDrainPhase::Draining,
        "drain must stay Draining while evacuated chains are still < RF awaiting T4 rebuild"
    );
    assert_eq!(
        mid_status.remaining_chains.len(),
        initial_draining_cids.len()
    );

    // 2. Replacement `T4` finishes `4a -> 4b -> PromoteTailLearner` on all evacuated chains:
    //    NOW `get_drain_status(T3)` transitions cleanly to `Completed` (`0` remaining chains)!
    for _round in 0..8 {
        let poll = srv
            .placement()
            .poll_healing_tasks(PollHealingTasksReq {
                target_id: TargetId(4),
                boot_instance_id: 1,
                progress_reports: Vec::new(),
                delta_reports: Vec::new(),
                purged_chains: Vec::new(),
                capacity_failed_chains: Vec::new(),
            })
            .await
            .unwrap();
        if poll.tasks.is_empty() {
            break;
        }
        for task in poll.tasks {
            if let HealingTask::RunCatchUp4a {
                chain_id,
                replace_member,
            } = task
            {
                let cp = srv
                    .placement()
                    .complete_probation(CompleteProbationReq {
                        chain_id,
                        target_id: TargetId(4),
                        residual_delta_bytes: 0,
                    })
                    .await
                    .unwrap();
                assert!(cp.attached);
                let ep = cp.chain_table.chains[&chain_id].chain_epoch;
                srv.placement()
                    .promote_tail_learner(PromoteTailLearnerReq {
                        chain_id,
                        replace_member,
                        expected_chain_epoch: Some(ep),
                    })
                    .await
                    .unwrap();
            }
        }
    }

    let final_status = srv
        .placement()
        .get_drain_status(zulufs_common::GetDrainStatusReq {
            target_id: TargetId(3),
        })
        .await
        .unwrap();
    assert_eq!(final_status.phase, TargetDrainPhase::Completed);
    assert!(final_status.remaining_chains.is_empty());

    // 3. Running `cancel_target_drain` (`undrain`) on the cleanly drained healthy drive re-commissions it!
    let undrained = srv
        .placement()
        .cancel_target_drain(CancelTargetDrainReq {
            target_id: TargetId(3),
        })
        .await
        .unwrap();
    assert_eq!(undrained.phase, TargetDrainPhase::NotDraining);
    assert_eq!(
        srv.placement()
            .get_chain_table()
            .await
            .unwrap()
            .chain_table
            .targets[&TargetId(3)]
            .state,
        TargetState::HealthyActive
    );
    srv.shutdown().await;
}

#[test]
fn draining_or_fencing_4a_4b_learner_clears_stages_queues_purges_and_survives_undrain() {
    let fsm = PlacementFsm::new(PlacementConfig {
        auto_expand_chains: false,
        ..PlacementConfig::default()
    });
    for i in 1..=4u32 {
        fsm.apply_cmd_for_test(
            PlacementCmd::RegisterTarget(reg_req(i, i, i as u16, 1)),
            1_000,
        )
        .unwrap();
    }

    // 1. Evict `T3` via `ReportFatalIo`, then poll as `T4` so `T4` becomes `4a` learner on `ChainId(1..=3)`.
    fsm.apply_cmd_for_test(
        PlacementCmd::ReportFatalIo(ReportFatalIoReq {
            target_id: TargetId(3),
            boot_instance_id: 1,
            errno_code: 5,
            reason: "EIO".into(),
        }),
        2_000,
    )
    .unwrap();
    let poll_t4_raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::PollHealingTasks(PollHealingTasksReq {
                target_id: TargetId(4),
                boot_instance_id: 1,
                progress_reports: Vec::new(),
                delta_reports: Vec::new(),
                purged_chains: Vec::new(),
                capacity_failed_chains: Vec::new(),
            }),
            2_500,
        )
        .unwrap();
    let poll_t4: PollHealingTasksResp = zulufs_common::decode_compact(&poll_t4_raw).unwrap();
    assert_eq!(poll_t4.tasks.len(), 3);

    // Advance `ChainId(1)` on `T4` to `4b. TailSyncing` while `ChainId(2..=3)` remain in `4a`.
    let cp_raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::CompleteProbation(CompleteProbationReq {
                chain_id: ChainId(1),
                target_id: TargetId(4),
                residual_delta_bytes: 0,
            }),
            2_800,
        )
        .unwrap();
    let cp: CompleteProbationResp = zulufs_common::decode_compact(&cp_raw).unwrap();
    assert!(cp.attached);
    let ep_before_drain = cp.chain_table.chains[&ChainId(1)].chain_epoch;

    // Add spare `T5`, then drain `T4` while it is acting as `4b` `tail_learner` on `ChainId(1)`
    // and `4a` learner on `ChainId(2..=3)`!
    fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(5, 5, 5, 1)), 2_900)
        .unwrap();
    let drain_t4_raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::StartTargetDrain(StartTargetDrainReq {
                target_id: TargetId(4),
                force: false,
            }),
            3_000,
        )
        .unwrap();
    let drain_t4: TargetDrainStatusResp = zulufs_common::decode_compact(&drain_t4_raw).unwrap();
    assert_eq!(drain_t4.phase, TargetDrainPhase::Completed);

    let st_after_drain = fsm.snapshot_state();
    assert_eq!(
        st_after_drain.chain_table.chains[&ChainId(1)].tail_learner,
        None,
        "draining 4b learner must detach tail_learner"
    );
    assert!(
        st_after_drain.chain_table.chains[&ChainId(1)].chain_epoch > ep_before_drain,
        "detaching draining 4b tail_learner must bump ChainEpoch"
    );
    for raw_cid in 1..=3u32 {
        let cid = ChainId(raw_cid);
        assert_eq!(
            st_after_drain.fault.chain_stage(cid, TargetId(4)),
            None,
            "draining learner T4 must clear recovery stage on {cid:?}"
        );
        assert!(
            st_after_drain.ext.has_pending_purge(TargetId(4), cid),
            "draining learner T4 must queue pending_purge on {cid:?} before discarding healing plan"
        );
        assert_eq!(
            st_after_drain.ext.healing_plans[&raw_cid].learner_target,
            TargetId(5),
            "another healthy spare T5 must immediately take over rebuilding {cid:?}"
        );
    }

    // 3. Undrain `T4` BEFORE `T5` finishes rebuilding `ChainId(1..=3)`:
    //    `T4` re-enters `HealthyActive` with zero stale stages, and its `pending_purges` remain intact
    //    (waiting until `ChainId(1..=3)` are restored to full `RF = 3` before emitting `PurgeRetiredChain`).
    let undrain_raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::CancelTargetDrain(CancelTargetDrainReq {
                target_id: TargetId(4),
            }),
            3_200,
        )
        .unwrap();
    let undrain_resp: TargetDrainStatusResp = zulufs_common::decode_compact(&undrain_raw).unwrap();
    assert_eq!(undrain_resp.phase, TargetDrainPhase::NotDraining);
    assert_eq!(
        fsm.snapshot_state().chain_table.targets[&TargetId(4)].state,
        TargetState::HealthyActive
    );

    let pre_rf_poll_raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::PollHealingTasks(PollHealingTasksReq {
                target_id: TargetId(4),
                boot_instance_id: 1,
                progress_reports: Vec::new(),
                delta_reports: Vec::new(),
                purged_chains: Vec::new(),
                capacity_failed_chains: Vec::new(),
            }),
            3_300,
        )
        .unwrap();
    let pre_rf_poll: PollHealingTasksResp =
        zulufs_common::decode_compact(&pre_rf_poll_raw).unwrap();
    assert!(
        pre_rf_poll.tasks.is_empty(),
        "PurgeRetiredChain must wait until T5 restores chains to full RF=3"
    );

    // 4. `T5` completes `4a -> 4b -> PromoteTailLearner` on `ChainId(1..=3)`:
    //    Now `PollHealingTasks(T4)` MUST emit `PurgeRetiredChain` for all 3 retired learner chains!
    for raw_cid in 1..=3u32 {
        let cid = ChainId(raw_cid);
        let cp5_raw = fsm
            .apply_cmd_for_test(
                PlacementCmd::CompleteProbation(CompleteProbationReq {
                    chain_id: cid,
                    target_id: TargetId(5),
                    residual_delta_bytes: 0,
                }),
                4_000 + u64::from(raw_cid) * 10,
            )
            .unwrap();
        let cp5: CompleteProbationResp = zulufs_common::decode_compact(&cp5_raw).unwrap();
        assert!(cp5.attached);
        let ep5 = cp5.chain_table.chains[&cid].chain_epoch;
        fsm.apply_cmd_for_test(
            PlacementCmd::PromoteTailLearner(PromoteTailLearnerReq {
                chain_id: cid,
                replace_member: TargetId(3),
                expected_chain_epoch: Some(ep5),
            }),
            4_005 + u64::from(raw_cid) * 10,
        )
        .unwrap();
    }

    let purge_poll_raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::PollHealingTasks(PollHealingTasksReq {
                target_id: TargetId(4),
                boot_instance_id: 1,
                progress_reports: Vec::new(),
                delta_reports: Vec::new(),
                purged_chains: Vec::new(),
                capacity_failed_chains: Vec::new(),
            }),
            4_500,
        )
        .unwrap();
    let purge_poll: PollHealingTasksResp = zulufs_common::decode_compact(&purge_poll_raw).unwrap();
    let mut purge_cids: Vec<ChainId> = purge_poll
        .tasks
        .iter()
        .filter_map(|t| match t {
            HealingTask::PurgeRetiredChain { chain_id, .. } => Some(*chain_id),
            _ => None,
        })
        .collect();
    purge_cids.sort_by_key(|c| c.0);
    assert_eq!(
        purge_cids,
        vec![ChainId(1), ChainId(2), ChainId(3)],
        "undrained T4 must receive PurgeRetiredChain for every discarded 4a/4b learner chain once RF=3 is restored"
    );

    // Acknowledge purges -> `pending_purges` cleared cleanly.
    let ack_poll_raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::PollHealingTasks(PollHealingTasksReq {
                target_id: TargetId(4),
                boot_instance_id: 1,
                progress_reports: Vec::new(),
                delta_reports: Vec::new(),
                purged_chains: vec![ChainId(1), ChainId(2), ChainId(3)],
                capacity_failed_chains: Vec::new(),
            }),
            4_600,
        )
        .unwrap();
    let ack_poll: PollHealingTasksResp = zulufs_common::decode_compact(&ack_poll_raw).unwrap();
    assert!(ack_poll.tasks.is_empty());

    // 5. Verify a bounced original member (`T1` on `ChainId(1)`) suffering a second `TransientSuspect`
    //    blip while in `CatchUp4a` preserves its `CatchUp4a` stage and resumes catch-up on recovery!
    fsm.apply_cmd_for_test(
        PlacementCmd::FenceExpiredTargets {
            target_ids: vec![TargetId(1)],
        },
        5_000,
    )
    .unwrap();
    fsm.apply_cmd_for_test(
        PlacementCmd::UpdateTargetCapacity {
            target_id: TargetId(1),
            boot_instance_id: 1,
            free_bytes: 800_000_000_000,
            total_bytes: 1_000_000_000_000,
        },
        5_200,
    )
    .unwrap();
    let _ = fsm
        .apply_cmd_for_test(
            PlacementCmd::PollHealingTasks(PollHealingTasksReq {
                target_id: TargetId(1),
                boot_instance_id: 1,
                progress_reports: Vec::new(),
                delta_reports: Vec::new(),
                purged_chains: Vec::new(),
                capacity_failed_chains: Vec::new(),
            }),
            5_300,
        )
        .unwrap();
    // Second transient blip on `T1` while `T1` has an active `CatchUp4a` healing plan, followed by
    // reconciliation from peer `T2` while `T1` is `TransientSuspect`:
    fsm.apply_cmd_for_test(
        PlacementCmd::FenceExpiredTargets {
            target_ids: vec![TargetId(1)],
        },
        5_500,
    )
    .unwrap();
    let _ = fsm
        .apply_cmd_for_test(
            PlacementCmd::PollHealingTasks(PollHealingTasksReq {
                target_id: TargetId(2),
                boot_instance_id: 1,
                progress_reports: Vec::new(),
                delta_reports: Vec::new(),
                purged_chains: Vec::new(),
                capacity_failed_chains: Vec::new(),
            }),
            5_600,
        )
        .unwrap();
    // `T1` returns within 10 minutes -> must resume `RunCatchUp4a` on `ChainId(1..=3)`!
    fsm.apply_cmd_for_test(
        PlacementCmd::UpdateTargetCapacity {
            target_id: TargetId(1),
            boot_instance_id: 1,
            free_bytes: 800_000_000_000,
            total_bytes: 1_000_000_000_000,
        },
        5_800,
    )
    .unwrap();
    let resume_raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::PollHealingTasks(PollHealingTasksReq {
                target_id: TargetId(1),
                boot_instance_id: 1,
                progress_reports: Vec::new(),
                delta_reports: Vec::new(),
                purged_chains: Vec::new(),
                capacity_failed_chains: Vec::new(),
            }),
            6_000,
        )
        .unwrap();
    let resume_poll: PollHealingTasksResp = zulufs_common::decode_compact(&resume_raw).unwrap();
    assert_eq!(
        resume_poll.tasks.len(),
        3,
        "bounced member T1 recovering from second transient blip must resume CatchUp4a on all 3 chains"
    );
}

#[test]
fn fsm_retirement_fence_lease_expiry_barrier_and_target_enrollment_pinning() {
    let fsm = PlacementFsm::new(PlacementConfig {
        replication_factor: 3,
        chains_per_target: 1,
        auto_expand_chains: true,
        require_target_enrollment: true,
        target_grace_ms: 2_500,
        ..PlacementConfig::default()
    });

    // 1. With `require_target_enrollment: true`, un-enrolled `RegisterTarget` is rejected with
    //    `PermissionDenied` and CANNOT trigger automatic chain expansion!
    let un_enrolled =
        fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(1, 1, 1, 1)), 1_000);
    assert!(
        matches!(un_enrolled, Err(ZulufsError::PermissionDenied(_))),
        "un-enrolled target must be rejected when require_target_enrollment=true: {un_enrolled:?}"
    );
    assert!(fsm.snapshot_state().chain_table.chains.is_empty());

    // 2. Operator enrolls T1..=T4 with pinned `(host_id, rack_id, endpoint)` identities.
    for i in 1..=4u32 {
        fsm.apply_cmd_for_test(
            PlacementCmd::EnrollTarget(zulufs_common::EnrollTargetReq {
                target_id: TargetId(i),
                host_id: HostId(i),
                rack_id: RackId(i as u16),
                endpoint: format!("127.0.0.1:{}", 24000 + i),
            }),
            1_010 + u64::from(i),
        )
        .unwrap();
    }

    // Mismatched `host_id` / `rack_id` / `endpoint` claims against enrolled identity MUST fail!
    let spoofed_host =
        fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(1, 99, 1, 1)), 1_100);
    assert!(matches!(
        spoofed_host,
        Err(ZulufsError::PermissionDenied(_))
    ));

    let spoofed_rack =
        fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(1, 1, 99, 1)), 1_101);
    assert!(matches!(
        spoofed_rack,
        Err(ZulufsError::PermissionDenied(_))
    ));

    let mut wrong_ep_req = reg_req(1, 1, 1, 1);
    wrong_ep_req.endpoint = "127.0.0.1:19001".into();
    let spoofed_ep = fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(wrong_ep_req), 1_102);
    assert!(matches!(spoofed_ep, Err(ZulufsError::PermissionDenied(_))));

    for i in 1..=4u32 {
        fsm.apply_cmd_for_test(
            PlacementCmd::RegisterTarget(reg_req(i, i, i as u16, 10)),
            1_200 + u64::from(i),
        )
        .unwrap();
    }
    assert_eq!(fsm.snapshot_state().chain_table.chains.len(), 4);

    // Monotonic `boot_instance_id` check: stale pre-reboot registration packet is rejected!
    let stale_reg =
        fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(4, 4, 4, 9)), 1_305);
    assert!(matches!(stale_reg, Err(ZulufsError::PermissionDenied(_))));

    // 3. Test lease-expiry retirement barrier (`InitiateChainMemberRetirement` -> `ConfirmChainMemberRetirement(via_lease_expiry=true)`):
    let cid = ChainId(1);
    let orig_members = fsm.snapshot_state().chain_table.chains[&cid]
        .members
        .clone();
    let retiring = *orig_members
        .iter()
        .find(|&&m| m != TargetId(4))
        .expect("member != T4");
    assert!(!orig_members.contains(&TargetId(4)) || retiring != TargetId(4));
    // Pick a chain where T4 is NOT already a member so T4 can attach as TailLearner.
    let (test_cid, test_retiring) = fsm
        .snapshot_state()
        .chain_table
        .chains
        .values()
        .find(|c| !c.members.contains(&TargetId(4)))
        .map(|c| (c.chain_id, c.members[2]))
        .expect("chain without T4");

    fsm.apply_cmd_for_test(
        PlacementCmd::BeginTailLearnerSync(zulufs_common::BeginTailLearnerSyncReq {
            chain_id: test_cid,
            learner_target: TargetId(4),
        }),
        2_000,
    )
    .unwrap();
    let ep_4b = fsm.snapshot_state().chain_table.chains[&test_cid].chain_epoch;

    // `ConfirmChainMemberRetirement(via_lease_expiry=true)` without prior `InitiateChainMemberRetirement` fails!
    let without_init = fsm.apply_cmd_for_test(
        PlacementCmd::ConfirmChainMemberRetirement {
            chain_id: test_cid,
            target_id: test_retiring,
            boot_instance_id: 1,
            fenced_up_to_epoch: ep_4b,
            via_lease_expiry: true,
        },
        5_000,
    );
    assert!(without_init.is_err());

    // Stage 1 (`withhold_lease: false`): pending fence is verifiable for `StorageFenceChainRead`,
    // while target-wide lease renewal is NOT withheld yet and `via_lease_expiry` confirmation is barred!
    fsm.apply_cmd_for_test(
        PlacementCmd::InitiateChainMemberRetirement {
            chain_id: test_cid,
            target_id: test_retiring,
            expected_chain_epoch: ep_4b,
            revoke_target_lease: false,
            withhold_lease: false,
        },
        4_800,
    )
    .unwrap();
    assert_eq!(
        fsm.snapshot_state()
            .ext
            .verify_pending_retirement_fence(test_cid, test_retiring, 1, ep_4b),
        None,
        "mismatched boot_instance_id must never authorize a pending retirement fence"
    );
    assert_eq!(
        fsm.snapshot_state().ext.verify_pending_retirement_fence(
            test_cid,
            test_retiring,
            10,
            ep_4b
        ),
        Some((ep_4b, false))
    );
    assert!(
        !fsm.snapshot_state()
            .ext
            .has_lease_withholding_retirement(test_retiring),
        "fast-path pending retirement must not withhold target-wide lease for sibling chains"
    );
    assert!(
        fsm.apply_cmd_for_test(
            PlacementCmd::ConfirmChainMemberRetirement {
                chain_id: test_cid,
                target_id: test_retiring,
                boot_instance_id: 1,
                fenced_up_to_epoch: ep_4b,
                via_lease_expiry: true,
            },
            8_000,
        )
        .is_err(),
        "via_lease_expiry confirmation must fail unless withhold_lease was committed"
    );

    // Stage 2 (`withhold_lease: true` at t=5_000): stamps `initiated_ts_ms = 5_000` and withholds lease!
    fsm.apply_cmd_for_test(
        PlacementCmd::InitiateChainMemberRetirement {
            chain_id: test_cid,
            target_id: test_retiring,
            expected_chain_epoch: ep_4b,
            revoke_target_lease: false,
            withhold_lease: true,
        },
        5_000,
    )
    .unwrap();
    assert!(
        fsm.snapshot_state()
            .ext
            .has_lease_withholding_retirement(test_retiring)
    );

    // Premature confirmation (`elapsed = 2_499 ms < 2_500 ms target_grace_ms` from t=5_000, NOT t=4_800!) MUST be rejected!
    let too_early = fsm.apply_cmd_for_test(
        PlacementCmd::ConfirmChainMemberRetirement {
            chain_id: test_cid,
            target_id: test_retiring,
            boot_instance_id: 1,
            fenced_up_to_epoch: ep_4b,
            via_lease_expiry: true,
        },
        7_499,
    );
    assert!(
        matches!(too_early, Err(ZulufsError::LockConflict(_))),
        "lease-expiry barrier must block until full target_grace_ms elapses after withhold_lease=true: {too_early:?}"
    );

    // Bounded epoch check: forged `u64::MAX` confirmation MUST be rejected!
    let unbounded_confirm = fsm.apply_cmd_for_test(
        PlacementCmd::ConfirmChainMemberRetirement {
            chain_id: test_cid,
            target_id: test_retiring,
            boot_instance_id: 1,
            fenced_up_to_epoch: zulufs_common::ChainEpoch(u64::MAX),
            via_lease_expiry: false,
        },
        7_500,
    );
    assert!(matches!(
        unbounded_confirm,
        Err(ZulufsError::StaleChainEpoch { .. })
    ));

    // At `elapsed = 2_500 ms`, confirmation succeeds, but lease renewal MUST remain withheld
    // until `PromoteTailLearner` commits and removes the retirement record!
    fsm.apply_cmd_for_test(
        PlacementCmd::ConfirmChainMemberRetirement {
            chain_id: test_cid,
            target_id: test_retiring,
            boot_instance_id: 1,
            fenced_up_to_epoch: ep_4b,
            via_lease_expiry: true,
        },
        7_500,
    )
    .unwrap();
    assert!(
        fsm.snapshot_state()
            .ext
            .has_lease_withholding_retirement(test_retiring),
        "lease renewal must remain withheld after expiry confirmation until PromoteTailLearner commits"
    );

    fsm.apply_cmd_for_test(
        PlacementCmd::PromoteTailLearner(PromoteTailLearnerReq {
            chain_id: test_cid,
            replace_member: test_retiring,
            expected_chain_epoch: Some(ep_4b),
        }),
        7_501,
    )
    .unwrap();
    let after = fsm.snapshot_state();
    assert!(
        !after.ext.has_lease_withholding_retirement(test_retiring),
        "PromoteTailLearner must clear lease-withholding retirement record"
    );
    assert!(
        !after.ext.fenced_retiring_members.contains_key(&test_cid.0),
        "PromoteTailLearner must remove fenced_retiring_members entry"
    );
    assert_eq!(
        after.chain_table.chains[&test_cid].chain_epoch,
        zulufs_common::ChainEpoch(ep_4b.0 + 1)
    );
    assert!(
        !after.chain_table.chains[&test_cid]
            .members
            .contains(&test_retiring)
    );
    assert!(
        after.chain_table.chains[&test_cid]
            .members
            .contains(&TargetId(4))
    );

    // 4. Aborting a pending promotion via `DetachTailLearner` must immediately clear any
    //    non-`revoke_target_lease` lease-withholding retirement fence for that chain.
    fsm.apply_cmd_for_test(
        PlacementCmd::BeginTailLearnerSync(zulufs_common::BeginTailLearnerSyncReq {
            chain_id: test_cid,
            learner_target: test_retiring,
        }),
        8_000,
    )
    .unwrap();
    let detach_ep = fsm.snapshot_state().chain_table.chains[&test_cid].chain_epoch;
    let detach_victim = fsm.snapshot_state().chain_table.chains[&test_cid].members[0];
    fsm.apply_cmd_for_test(
        PlacementCmd::InitiateChainMemberRetirement {
            chain_id: test_cid,
            target_id: detach_victim,
            expected_chain_epoch: detach_ep,
            revoke_target_lease: false,
            withhold_lease: true,
        },
        8_100,
    )
    .unwrap();
    assert!(
        fsm.snapshot_state()
            .ext
            .has_lease_withholding_retirement(detach_victim)
    );
    fsm.apply_cmd_for_test(
        PlacementCmd::DetachTailLearner(zulufs_common::DetachTailLearnerReq {
            chain_id: test_cid,
            learner_target: test_retiring,
            reason: "test abort promotion".into(),
        }),
        8_200,
    )
    .unwrap();
    assert!(
        !fsm.snapshot_state()
            .ext
            .has_lease_withholding_retirement(detach_victim),
        "DetachTailLearner must clear non-revoke_target_lease retirement barrier immediately"
    );
    assert!(
        !fsm.snapshot_state()
            .ext
            .fenced_retiring_members
            .contains_key(&test_cid.0)
    );

    // 5. Conversely, a destructive `revoke_target_lease: true` fence MUST survive both
    //    `DetachTailLearner` (which clears `tail_learner` and bumps `chain_epoch`) and
    //    `ReconcileHealingAndDrains` within the bounded grace window, expiring only after it.
    fsm.apply_cmd_for_test(
        PlacementCmd::BeginTailLearnerSync(zulufs_common::BeginTailLearnerSyncReq {
            chain_id: test_cid,
            learner_target: test_retiring,
        }),
        8_300,
    )
    .unwrap();
    let rev_ep = fsm.snapshot_state().chain_table.chains[&test_cid].chain_epoch;
    fsm.apply_cmd_for_test(
        PlacementCmd::InitiateChainMemberRetirement {
            chain_id: test_cid,
            target_id: detach_victim,
            expected_chain_epoch: rev_ep,
            revoke_target_lease: true,
            withhold_lease: true,
        },
        8_400,
    )
    .unwrap();
    fsm.apply_cmd_for_test(
        PlacementCmd::DetachTailLearner(zulufs_common::DetachTailLearnerReq {
            chain_id: test_cid,
            learner_target: test_retiring,
            reason: "test destructive fence survival".into(),
        }),
        8_500,
    )
    .unwrap();
    fsm.apply_cmd_for_test(PlacementCmd::ReconcileHealingAndDrains, 9_000)
        .unwrap();
    assert!(
        fsm.snapshot_state()
            .ext
            .has_lease_withholding_retirement(detach_victim),
        "revoke_target_lease fence must survive DetachTailLearner + reconcile within grace window"
    );
    assert!(
        fsm.snapshot_state()
            .ext
            .fenced_retiring_members
            .contains_key(&test_cid.0)
    );
    // Past the bounded grace window (`target_grace_ms * 4`, min `10_000 ms`), reconcile clears it.
    fsm.apply_cmd_for_test(PlacementCmd::ReconcileHealingAndDrains, 18_500)
        .unwrap();
    assert!(
        !fsm.snapshot_state()
            .ext
            .has_lease_withholding_retirement(detach_victim)
    );
    assert!(
        !fsm.snapshot_state()
            .ext
            .fenced_retiring_members
            .contains_key(&test_cid.0)
    );
}

#[test]
fn rebuild_selection_excludes_capacity_exhausted_targets_and_reschedules_on_nospace() {
    use zulufs_common::CapacityFailedHealReport;
    use zulufs_meta::placement::autonomy::select_best_replacement_target;

    let gib = 1024 * 1024 * 1024u64;
    let make_reg = |tid: u32, host_id: u32, rack_id: u16, free_gib: u64| RegisterTargetReq {
        target_id: TargetId(tid),
        host_id: HostId(host_id),
        rack_id: RackId(rack_id),
        endpoint: format!("127.0.0.1:{}", 25000 + tid),
        boot_instance_id: 1,
        total_bytes: 1_000 * gib,
        free_bytes: free_gib * gib,
    };

    // Part A: Preflight and learner selection exclude capacity-exhausted rack-preferred spares.
    let fsm = PlacementFsm::new(PlacementConfig {
        replication_factor: 3,
        chains_per_target: 1,
        auto_expand_chains: false,
        ..PlacementConfig::default()
    });
    for i in 1..=3u32 {
        fsm.apply_cmd_for_test(
            PlacementCmd::RegisterTarget(make_reg(i, i, i as u16, 700)),
            1_000,
        )
        .unwrap();
    }
    assert_eq!(fsm.snapshot_state().chain_table.chains.len(), 3);

    // Distinct-rack spare T4 has only 10 GiB free (< 100 GiB per-chain share of 300 GiB used).
    fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(make_reg(4, 4, 4, 10)), 1_100)
        .unwrap();
    let drain_err = fsm.apply_cmd_for_test(
        PlacementCmd::StartTargetDrain(StartTargetDrainReq {
            target_id: TargetId(3),
            force: false,
        }),
        1_200,
    );
    assert!(
        matches!(drain_err, Err(ZulufsError::InvalidArgument(ref m)) if m.contains("capacity")),
        "drain preflight must reject when only spare lacks capacity: {drain_err:?}"
    );

    // Same-rack spare T5 has 900 GiB free -> preflight passes and all 3 chains pick T5 over T4!
    fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(make_reg(5, 5, 1, 900)), 1_300)
        .unwrap();
    fsm.apply_cmd_for_test(
        PlacementCmd::StartTargetDrain(StartTargetDrainReq {
            target_id: TargetId(3),
            force: false,
        }),
        1_400,
    )
    .unwrap();
    let poll_t4: PollHealingTasksResp = zulufs_common::decode_compact(
        &fsm.apply_cmd_for_test(
            PlacementCmd::PollHealingTasks(PollHealingTasksReq {
                target_id: TargetId(4),
                boot_instance_id: 1,
                progress_reports: Vec::new(),
                purged_chains: Vec::new(),
                delta_reports: Vec::new(),
                capacity_failed_chains: Vec::new(),
            }),
            1_500,
        )
        .unwrap(),
    )
    .unwrap();
    assert!(
        poll_t4.tasks.is_empty(),
        "capacity-exhausted rack-preferred T4 must receive zero rebuild tasks: {:?}",
        poll_t4.tasks
    );
    let poll_t5: PollHealingTasksResp = zulufs_common::decode_compact(
        &fsm.apply_cmd_for_test(
            PlacementCmd::PollHealingTasks(PollHealingTasksReq {
                target_id: TargetId(5),
                boot_instance_id: 1,
                progress_reports: Vec::new(),
                purged_chains: Vec::new(),
                delta_reports: Vec::new(),
                capacity_failed_chains: Vec::new(),
            }),
            1_500,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(poll_t5.tasks.len(), 3);

    // Part B: Dynamic NoSpace failure reporting revokes plan, queues purge, reschedules onto T5,
    // and re-enables T4 once it frees space above both failed_free and required_bytes.
    let fsm2 = PlacementFsm::new(PlacementConfig {
        replication_factor: 3,
        chains_per_target: 1,
        auto_expand_chains: false,
        ..PlacementConfig::default()
    });
    // T1..T3 have 450 GiB used (`total = 1_000 GiB`, `free = 550 GiB`, `min_share = 150 GiB`, `upper_bound = 450 GiB`).
    for i in 1..=3u32 {
        fsm2.apply_cmd_for_test(
            PlacementCmd::RegisterTarget(make_reg(i, i, i as u16, 550)),
            1_000,
        )
        .unwrap();
    }
    // T4 fits upper_bound (460 >= 450 GiB) and is on distinct rack 4 -> selected ahead of T5 (800 GiB, rack 1).
    fsm2.apply_cmd_for_test(PlacementCmd::RegisterTarget(make_reg(4, 4, 4, 460)), 1_100)
        .unwrap();
    fsm2.apply_cmd_for_test(PlacementCmd::RegisterTarget(make_reg(5, 5, 1, 800)), 1_101)
        .unwrap();
    fsm2.apply_cmd_for_test(
        PlacementCmd::StartTargetDrain(StartTargetDrainReq {
            target_id: TargetId(3),
            force: false,
        }),
        1_200,
    )
    .unwrap();
    let assigned_cid = fsm2
        .snapshot_state()
        .ext
        .healing_plans
        .values()
        .find(|p| p.learner_target == TargetId(4))
        .expect("rack-preferred T4 must be initially assigned at least one chain")
        .chain_id;

    // T4 drops to 350 GiB free and hits NoSpace requiring 400 GiB (<= max_used = 450 GiB)
    // -> plan revoked, purge queued on T4, rescheduled to T5!
    fsm2.apply_cmd_for_test(
        PlacementCmd::UpdateTargetCapacity {
            target_id: TargetId(4),
            boot_instance_id: 1,
            free_bytes: 350 * gib,
            total_bytes: 1_000 * gib,
        },
        1_250,
    )
    .unwrap();
    let fail_resp: PollHealingTasksResp = zulufs_common::decode_compact(
        &fsm2
            .apply_cmd_for_test(
                PlacementCmd::PollHealingTasks(PollHealingTasksReq {
                    target_id: TargetId(4),
                    boot_instance_id: 1,
                    progress_reports: Vec::new(),
                    purged_chains: Vec::new(),
                    delta_reports: Vec::new(),
                    capacity_failed_chains: vec![CapacityFailedHealReport {
                        chain_id: assigned_cid,
                        required_bytes: 400 * gib,
                    }],
                }),
                1_300,
            )
            .unwrap(),
    )
    .unwrap();
    let st_after_fail = fsm2.snapshot_state();
    assert_eq!(
        st_after_fail.ext.healing_plans[&assigned_cid.0].learner_target,
        TargetId(5),
        "capacity-failed chain must immediately reschedule from T4 to T5"
    );
    assert!(
        st_after_fail
            .ext
            .has_pending_purge(TargetId(4), assigned_cid),
        "revoked capacity-failed learner T4 must receive PurgeRetiredChain"
    );
    assert!(
        fail_resp
            .tasks
            .iter()
            .any(|t| matches!(t, HealingTask::PurgeRetiredChain { chain_id, .. } if *chain_id == assigned_cid)),
        "poll response for T4 must include PurgeRetiredChain for {assigned_cid:?}: {:?}",
        fail_resp.tasks
    );

    // While T4 stays at 350 GiB free, re-evaluating assignment for assigned_cid must pick T5 (never T4).
    let chain_entry = st_after_fail.chain_table.chains[&assigned_cid].clone();
    let mut st_reselect_after_fail = st_after_fail.clone();
    st_reselect_after_fail
        .ext
        .healing_plans
        .remove(&assigned_cid.0);
    assert_eq!(
        select_best_replacement_target(&st_reselect_after_fail, &chain_entry, &BTreeMap::new()),
        Some(TargetId(5))
    );

    // Once T4 frees space to 500 GiB (> 350 GiB failed_free and >= 400 GiB required_bytes), it is eligible again.
    fsm2.apply_cmd_for_test(
        PlacementCmd::UpdateTargetCapacity {
            target_id: TargetId(4),
            boot_instance_id: 1,
            free_bytes: 500 * gib,
            total_bytes: 1_000 * gib,
        },
        1_400,
    )
    .unwrap();
    let mut st_freed = fsm2.snapshot_state();
    st_freed.ext.healing_plans.remove(&assigned_cid.0);
    assert_eq!(
        select_best_replacement_target(&st_freed, &chain_entry, &BTreeMap::new()),
        Some(TargetId(4)),
        "once T4 frees space above failed_free and required_bytes, rack-preferred T4 becomes eligible again"
    );
}

#[test]
fn capacity_rebuild_guards_against_mid_pull_eviction_probation_strand_and_hint_poisoning() {
    use zulufs_common::CapacityFailedHealReport;
    use zulufs_meta::placement::autonomy::{
        estimate_chain_rebuild_bytes, select_best_replacement_target,
    };

    let gib = 1024 * 1024 * 1024u64;
    let make_reg =
        |tid: u32, host_id: u32, rack_id: u16, boot: u64, free_gib: u64| RegisterTargetReq {
            target_id: TargetId(tid),
            host_id: HostId(host_id),
            rack_id: RackId(rack_id),
            endpoint: format!("127.0.0.1:{}", 26000 + tid),
            boot_instance_id: boot,
            total_bytes: 1_000 * gib,
            free_bytes: free_gib * gib,
        };

    // Case 1 (P1-1): Healthy learner T4 with 120 GiB free reports (0%, 100 GiB), then heartbeats
    // 70 GiB free mid-pull while remaining_bytes is still stale 100 GiB -> MUST NOT be evicted!
    let fsm1 = PlacementFsm::new(PlacementConfig {
        replication_factor: 3,
        chains_per_target: 1,
        auto_expand_chains: false,
        ..PlacementConfig::default()
    });
    for i in 1..=3u32 {
        fsm1.apply_cmd_for_test(
            PlacementCmd::RegisterTarget(make_reg(i, i, i as u16, 1, 900)),
            1_000,
        )
        .unwrap();
    }
    fsm1.apply_cmd_for_test(
        PlacementCmd::RegisterTarget(make_reg(4, 4, 4, 1, 120)),
        1_100,
    )
    .unwrap();
    fsm1.apply_cmd_for_test(
        PlacementCmd::StartTargetDrain(StartTargetDrainReq {
            target_id: TargetId(3),
            force: false,
        }),
        1_200,
    )
    .unwrap();
    let cid1 = fsm1
        .snapshot_state()
        .ext
        .healing_plans
        .values()
        .find(|p| p.learner_target == TargetId(4))
        .expect("T4 must receive a drain healing plan")
        .chain_id;
    fsm1.apply_cmd_for_test(
        PlacementCmd::PollHealingTasks(PollHealingTasksReq {
            target_id: TargetId(4),
            boot_instance_id: 1,
            progress_reports: vec![CatchUpProgressReport {
                chain_id: cid1,
                progress_pct: 0,
                remaining_bytes: 100 * gib,
            }],
            purged_chains: Vec::new(),
            delta_reports: Vec::new(),
            capacity_failed_chains: Vec::new(),
        }),
        1_250,
    )
    .unwrap();
    // Heartbeat reports free_bytes dropping from 120 GiB -> 70 GiB mid-pull (stale remaining = 100 GiB).
    fsm1.apply_cmd_for_test(
        PlacementCmd::UpdateTargetCapacity {
            target_id: TargetId(4),
            boot_instance_id: 1,
            free_bytes: 70 * gib,
            total_bytes: 1_000 * gib,
        },
        1_300,
    )
    .unwrap();
    fsm1.apply_cmd_for_test(
        PlacementCmd::PollHealingTasks(PollHealingTasksReq {
            target_id: TargetId(4),
            boot_instance_id: 1,
            progress_reports: Vec::new(),
            purged_chains: Vec::new(),
            delta_reports: Vec::new(),
            capacity_failed_chains: Vec::new(),
        }),
        1_350,
    )
    .unwrap();
    let st1 = fsm1.snapshot_state();
    assert_eq!(
        st1.ext.healing_plans[&cid1.0].learner_target,
        TargetId(4),
        "live heartbeat drop below stale remaining_bytes must never falsely evict learner T4"
    );
    assert!(
        !st1.ext.has_pending_purge(TargetId(4), cid1),
        "healthy learner T4 must not be queued for purge mid-catch-up"
    );
    assert!(
        st1.ext.capacity_rejected_learners.is_empty(),
        "capacity_rejected_learners must stay empty without an explicit capacity failure report"
    );

    // Case 2 (P1-2): Returning bounced former member (replace_member == learner_target) in
    // ProbationCatchUp reporting CapacityFailedHealReport across all its chains transitions back
    // to HealthyActive instead of stranding in ProbationCatchUp.
    let fsm2 = PlacementFsm::new(PlacementConfig {
        replication_factor: 3,
        chains_per_target: 1,
        auto_expand_chains: false,
        ..PlacementConfig::default()
    });
    for i in 1..=3u32 {
        fsm2.apply_cmd_for_test(
            PlacementCmd::RegisterTarget(make_reg(i, i, i as u16, 1, 550)),
            1_000,
        )
        .unwrap();
    }
    // Restart T3 (boot=2) without ReportFatalIo -> rejoins as ProbationCatchUp with CatchUp4a.
    fsm2.apply_cmd_for_test(
        PlacementCmd::RegisterTarget(make_reg(3, 3, 3, 2, 550)),
        2_000,
    )
    .unwrap();
    fsm2.apply_cmd_for_test(
        PlacementCmd::PollHealingTasks(PollHealingTasksReq {
            target_id: TargetId(3),
            boot_instance_id: 2,
            progress_reports: Vec::new(),
            purged_chains: Vec::new(),
            delta_reports: Vec::new(),
            capacity_failed_chains: Vec::new(),
        }),
        2_050,
    )
    .unwrap();
    let st2_pre = fsm2.snapshot_state();
    assert_eq!(
        st2_pre.chain_table.targets[&TargetId(3)].state,
        TargetState::ProbationCatchUp
    );
    let t3_chains: Vec<ChainId> = st2_pre
        .ext
        .healing_plans
        .values()
        .filter(|p| p.learner_target == TargetId(3) && p.replace_member == TargetId(3))
        .map(|p| p.chain_id)
        .collect();
    assert_eq!(t3_chains.len(), 3);
    fsm2.apply_cmd_for_test(
        PlacementCmd::PollHealingTasks(PollHealingTasksReq {
            target_id: TargetId(3),
            boot_instance_id: 2,
            progress_reports: Vec::new(),
            purged_chains: Vec::new(),
            delta_reports: Vec::new(),
            capacity_failed_chains: t3_chains
                .iter()
                .map(|&chain_id| CapacityFailedHealReport {
                    chain_id,
                    required_bytes: 100 * gib,
                })
                .collect(),
        }),
        2_100,
    )
    .unwrap();
    let st2_post = fsm2.snapshot_state();
    assert_eq!(
        st2_post.chain_table.targets[&TargetId(3)].state,
        TargetState::HealthyActive,
        "returning target revoked for capacity failure with no remaining stages must leave ProbationCatchUp"
    );
    for cid in t3_chains {
        assert!(st2_post.ext.has_pending_purge(TargetId(3), cid));
    }

    // Case 3 (P1-3): Assigned learner attempting to poison chain_rebuild_bytes_hint and
    // plan.remaining_bytes with u64::MAX - 1 is clamped to active member max_used / max_cap, so a
    // healthy spare with max_used < free < capacity remains eligible.
    let fsm3 = PlacementFsm::new(PlacementConfig {
        replication_factor: 3,
        chains_per_target: 1,
        auto_expand_chains: false,
        ..PlacementConfig::default()
    });
    // T1..T3 have max_used = 200 GiB (capacity = 1_000 GiB, free = 800 GiB).
    for i in 1..=3u32 {
        fsm3.apply_cmd_for_test(
            PlacementCmd::RegisterTarget(make_reg(i, i, i as u16, 1, 800)),
            1_000,
        )
        .unwrap();
    }
    fsm3.apply_cmd_for_test(
        PlacementCmd::RegisterTarget(make_reg(4, 4, 4, 1, 500)),
        1_100,
    )
    .unwrap();
    fsm3.apply_cmd_for_test(
        PlacementCmd::RegisterTarget(make_reg(5, 5, 1, 1, 300)),
        1_101,
    )
    .unwrap();
    fsm3.apply_cmd_for_test(
        PlacementCmd::StartTargetDrain(StartTargetDrainReq {
            target_id: TargetId(3),
            force: false,
        }),
        1_200,
    )
    .unwrap();
    let cid3 = fsm3
        .snapshot_state()
        .ext
        .healing_plans
        .values()
        .find(|p| p.learner_target == TargetId(4))
        .expect("T4 must receive a drain healing plan")
        .chain_id;
    fsm3.apply_cmd_for_test(
        PlacementCmd::PollHealingTasks(PollHealingTasksReq {
            target_id: TargetId(4),
            boot_instance_id: 1,
            progress_reports: vec![CatchUpProgressReport {
                chain_id: cid3,
                progress_pct: 0,
                remaining_bytes: u64::MAX - 1,
            }],
            purged_chains: Vec::new(),
            delta_reports: Vec::new(),
            capacity_failed_chains: vec![CapacityFailedHealReport {
                chain_id: cid3,
                required_bytes: u64::MAX - 1,
            }],
        }),
        1_300,
    )
    .unwrap();
    let st3 = fsm3.snapshot_state();
    assert_eq!(
        st3.ext.chain_rebuild_bytes_hint.get(&cid3.0).copied(),
        Some(200 * gib),
        "poisoned hint must be clamped to active member max_used (200 GiB)"
    );
    let chain3 = st3.chain_table.chains[&cid3].clone();
    assert_eq!(
        estimate_chain_rebuild_bytes(&st3, &chain3),
        (200 * gib, 200 * gib)
    );
    assert_eq!(
        st3.ext.healing_plans[&cid3.0].learner_target,
        TargetId(5),
        "healthy spare T5 with 300 GiB free (max_used < 300 < 1_000 GiB) must still be selected"
    );
    let mut st3_reselect = st3.clone();
    st3_reselect.ext.healing_plans.remove(&cid3.0);
    assert_eq!(
        select_best_replacement_target(&st3_reselect, &chain3, &BTreeMap::new()),
        Some(TargetId(5))
    );

    // Case 4 (R2 P1): Returning target T3 attached as 4b TailSyncing on ChainId(1) while still
    // CatchUp4a on ChainId(2..=3) hits 4b capacity failure racing ahead of DetachTailLearner:
    // - After ChainId(1) fails -> downgrades TailSyncing -> ProbationCatchUp (tail_learner cleared).
    // - After ChainId(2..=3) fail -> clears ProbationCatchUp -> HealthyActive.
    let fsm4 = PlacementFsm::new(PlacementConfig {
        replication_factor: 3,
        chains_per_target: 1,
        auto_expand_chains: false,
        ..PlacementConfig::default()
    });
    for i in 1..=3u32 {
        fsm4.apply_cmd_for_test(
            PlacementCmd::RegisterTarget(make_reg(i, i, i as u16, 1, 550)),
            1_000,
        )
        .unwrap();
    }
    fsm4.apply_cmd_for_test(
        PlacementCmd::RegisterTarget(make_reg(3, 3, 3, 2, 550)),
        2_000,
    )
    .unwrap();
    fsm4.apply_cmd_for_test(
        PlacementCmd::PollHealingTasks(PollHealingTasksReq {
            target_id: TargetId(3),
            boot_instance_id: 2,
            progress_reports: Vec::new(),
            purged_chains: Vec::new(),
            delta_reports: Vec::new(),
            capacity_failed_chains: Vec::new(),
        }),
        2_050,
    )
    .unwrap();
    fsm4.apply_cmd_for_test(
        PlacementCmd::CompleteProbation(CompleteProbationReq {
            chain_id: ChainId(1),
            target_id: TargetId(3),
            residual_delta_bytes: 0,
        }),
        2_100,
    )
    .unwrap();
    assert_eq!(
        fsm4.snapshot_state().chain_table.targets[&TargetId(3)].state,
        TargetState::TailSyncing
    );
    assert_eq!(
        fsm4.snapshot_state().chain_table.chains[&ChainId(1)].tail_learner,
        Some(TargetId(3))
    );
    // Simulate 4b ENOSPC arriving via PollHealingTasks without DetachTailLearner succeeding first.
    fsm4.apply_cmd_for_test(
        PlacementCmd::PollHealingTasks(PollHealingTasksReq {
            target_id: TargetId(3),
            boot_instance_id: 2,
            progress_reports: Vec::new(),
            purged_chains: Vec::new(),
            delta_reports: Vec::new(),
            capacity_failed_chains: vec![CapacityFailedHealReport {
                chain_id: ChainId(1),
                required_bytes: 100 * gib,
            }],
        }),
        2_150,
    )
    .unwrap();
    let st4_mid = fsm4.snapshot_state();
    assert_eq!(
        st4_mid.chain_table.chains[&ChainId(1)].tail_learner,
        None,
        "4b capacity failure must detach tail_learner"
    );
    assert_eq!(
        st4_mid.chain_table.targets[&TargetId(3)].state,
        TargetState::ProbationCatchUp,
        "removing sole 4b stage while 4a stages remain must downgrade TailSyncing -> ProbationCatchUp"
    );
    fsm4.apply_cmd_for_test(
        PlacementCmd::PollHealingTasks(PollHealingTasksReq {
            target_id: TargetId(3),
            boot_instance_id: 2,
            progress_reports: Vec::new(),
            purged_chains: Vec::new(),
            delta_reports: Vec::new(),
            capacity_failed_chains: vec![
                CapacityFailedHealReport {
                    chain_id: ChainId(2),
                    required_bytes: 100 * gib,
                },
                CapacityFailedHealReport {
                    chain_id: ChainId(3),
                    required_bytes: 100 * gib,
                },
            ],
        }),
        2_200,
    )
    .unwrap();
    assert_eq!(
        fsm4.snapshot_state().chain_table.targets[&TargetId(3)].state,
        TargetState::HealthyActive,
        "removing final recovery stages must clear state back to HealthyActive"
    );
}

#[test]
fn degraded_slow_unattached_learner_is_reassigned_to_healthy_spare() {
    use zulufs_common::ReportHealthAndWitnessReq;

    let gib = 1024u64 * 1024 * 1024;
    let make_reg = |tid: u32, host: u32, rack: u16, free_gib: u64| RegisterTargetReq {
        target_id: TargetId(tid),
        host_id: HostId(host),
        rack_id: RackId(rack),
        endpoint: format!("127.0.0.1:{}", 27000 + tid),
        boot_instance_id: 1,
        total_bytes: 1_000 * gib,
        free_bytes: free_gib * gib,
    };

    let fsm = PlacementFsm::new(PlacementConfig {
        replication_factor: 3,
        chains_per_target: 1,
        auto_expand_chains: false,
        fault: FaultConfig {
            perseus_slow_duration_ms: 100,
            ..FaultConfig::default()
        },
        ..PlacementConfig::default()
    });
    for i in 1..=3u32 {
        fsm.apply_cmd_for_test(
            PlacementCmd::RegisterTarget(make_reg(i, i, i as u16, 550)),
            1_000,
        )
        .unwrap();
    }
    // Distinct-rack spare T4 is preferred initially; fallback healthy spare T5 is on rack 1.
    fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(make_reg(4, 4, 4, 800)), 1_050)
        .unwrap();
    fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(make_reg(5, 5, 1, 800)), 1_051)
        .unwrap();

    fsm.apply_cmd_for_test(
        PlacementCmd::StartTargetDrain(StartTargetDrainReq {
            target_id: TargetId(3),
            force: false,
        }),
        1_100,
    )
    .unwrap();
    let st_init = fsm.snapshot_state();
    let plan_cid = st_init
        .ext
        .healing_plans
        .values()
        .find(|p| p.learner_target == TargetId(4))
        .expect("rack-preferred T4 must initially receive the 4a healing plan")
        .chain_id;
    assert_eq!(
        st_init.chain_table.chains[&plan_cid].tail_learner, None,
        "learner must still be unattached in 4a"
    );
    assert_eq!(
        st_init.chain_table.targets[&TargetId(4)].state,
        TargetState::HealthyActive
    );

    // Healthy peer latency baseline from T1, T2, T5.
    for (tid, rack) in [(1u32, 1u16), (2, 2), (5, 1)] {
        fsm.apply_cmd_for_test(
            PlacementCmd::ReportHealthAndWitness(ReportHealthAndWitnessReq {
                reporter_target_id: TargetId(tid),
                reporter_rack_id: RackId(rack),
                boot_instance_id: 1,
                p99_local_us: 100,
                queue_depth: 1,
                worker_progress_tickets: Vec::new(),
                peer_witnesses: Vec::new(),
            }),
            1_200,
        )
        .unwrap();
    }
    // Sustained 6x latency on T4 transitions it from HealthyActive -> DegradedSlow.
    for ts in [1_250u64, 1_450u64] {
        fsm.apply_cmd_for_test(
            PlacementCmd::ReportHealthAndWitness(ReportHealthAndWitnessReq {
                reporter_target_id: TargetId(4),
                reporter_rack_id: RackId(4),
                boot_instance_id: 1,
                p99_local_us: 600,
                queue_depth: 1,
                worker_progress_tickets: Vec::new(),
                peer_witnesses: Vec::new(),
            }),
            ts,
        )
        .unwrap();
    }
    assert_eq!(
        fsm.snapshot_state().chain_table.targets[&TargetId(4)].state,
        TargetState::DegradedSlow
    );

    // CompleteProbation rejects DegradedSlow learners.
    assert!(matches!(
        fsm.apply_cmd_for_test(
            PlacementCmd::CompleteProbation(CompleteProbationReq {
                chain_id: plan_cid,
                target_id: TargetId(4),
                residual_delta_bytes: 0,
            }),
            1_500,
        ),
        Err(ZulufsError::InvalidArgument(_))
    ));

    // Reconcile must revoke T4's unattached healing plan, queue purge, clear CatchUp4a stage,
    // preserve T4's DegradedSlow state, and reassign the chain to healthy spare T5.
    fsm.apply_cmd_for_test(PlacementCmd::ReconcileHealingAndDrains, 1_550)
        .unwrap();
    let st_after = fsm.snapshot_state();
    assert_eq!(
        st_after.chain_table.targets[&TargetId(4)].state,
        TargetState::DegradedSlow
    );
    assert!(
        !st_after
            .fault
            .chain_stages
            .get(&plan_cid.0)
            .is_some_and(|m| m.contains_key(&4)),
        "T4 CatchUp4a stage must be cleared after revocation"
    );
    assert!(
        st_after.ext.has_pending_purge(TargetId(4), plan_cid),
        "T4 must be queued to purge partial 4a data for the reassigned chain"
    );
    assert_eq!(
        st_after.ext.healing_plans[&plan_cid.0].learner_target,
        TargetId(5),
        "chain must be reassigned to healthy spare T5"
    );
}

#[tokio::test]
async fn cluster_wide_auth_nonce_replay_rejected_across_persistence_and_failed_mutations() {
    use bytes::Bytes;
    use zulufs_common::{
        ChainEpoch, ChunkVersion, ControlAuthRole, RpcOpCode, WIRE_FLAG_HAS_AUTH_ENVELOPE,
        WIRE_FLAG_MUTATING, WireFrameHeader, current_wall_ms, default_admin_auth_secret,
        random_auth_nonce, seal_authenticated_payload_with_nonce,
    };
    use zulufs_transport::{DualModeConfig, DualModeTransport, TcpTransport};

    let td = tempfile::tempdir().unwrap();
    let admin_secret = default_admin_auth_secret();

    let enroll_inner = zulufs_common::encode_compact(&zulufs_common::EnrollTargetReq {
        target_id: TargetId(10),
        host_id: HostId(10),
        rack_id: RackId(1),
        endpoint: "127.0.0.1:28010".into(),
    })
    .unwrap();
    let mut_auth_ctx = zulufs_common::RpcAuthHeaderContext {
        bound_flags: (WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE)
            & !zulufs_common::AUTH_UNBOUND_WIRE_FLAGS_MASK,
        ..Default::default()
    };
    let ok_nonce = random_auth_nonce();
    let ok_sealed = Bytes::from(seal_authenticated_payload_with_nonce(
        ControlAuthRole::OperatorAdmin,
        &admin_secret,
        RpcOpCode::PlacementEnrollTarget as u16,
        mut_auth_ctx,
        current_wall_ms(),
        ok_nonce,
        &enroll_inner,
    ));

    let drain_inner = zulufs_common::encode_compact(&StartTargetDrainReq {
        target_id: TargetId(3),
        force: false,
    })
    .unwrap();
    let fail_nonce = random_auth_nonce();
    let fail_sealed = Bytes::from(seal_authenticated_payload_with_nonce(
        ControlAuthRole::OperatorAdmin,
        &admin_secret,
        RpcOpCode::PlacementStartTargetDrain as u16,
        mut_auth_ctx,
        current_wall_ms(),
        fail_nonce,
        &drain_inner,
    ));

    let addr_str;
    let weak_kv;
    {
        let raw_client =
            DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
        let kv = Arc::new(RocksDbEngine::open(td.path(), RocksDbConfig::default()).unwrap());
        weak_kv = Arc::downgrade(&kv);
        let srv = MetaServer::start(
            MetaServerConfig {
                node_id: 1,
                bind_addr: "127.0.0.1:0".into(),
                ..MetaServerConfig::default()
            },
            kv,
        )
        .await
        .unwrap();
        let ep = srv.endpoint().clone();
        addr_str = ep.as_str().to_owned();
        let mut members = BTreeMap::new();
        members.insert(1, ep.clone());
        srv.initialize_cluster(members).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !srv.placement().is_leader() {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        for i in 1..=3u32 {
            srv.placement()
                .register_target(reg_req(i, i, i as u16, 1))
                .await
                .unwrap();
        }

        // a) Successful Raft mutation with auth nonce succeeds once; immediate replay is rejected.
        let hdr_ok = WireFrameHeader::new(
            RpcOpCode::PlacementEnrollTarget as u16,
            WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
            101,
            ChainEpoch(0),
            ChunkVersion::ZERO,
            ok_sealed.len() as u32,
            0,
        );
        raw_client
            .call_rpc(&ep, hdr_ok, ok_sealed.clone())
            .await
            .expect("first authenticated enroll must succeed");
        let hdr_ok_replay = WireFrameHeader::new(
            RpcOpCode::PlacementEnrollTarget as u16,
            WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
            102,
            ChainEpoch(0),
            ChunkVersion::ZERO,
            ok_sealed.len() as u32,
            0,
        );
        assert!(matches!(
            raw_client
                .call_rpc(&ep, hdr_ok_replay, ok_sealed.clone())
                .await,
            Err(ZulufsError::PermissionDenied(_))
        ));

        // b) Failed Raft mutation (non-force drain with 3 targets and RF=3 has zero spares)
        //    returns preflight error, yet MUST commit `fail_nonce` into Raft-persisted state!
        let hdr_fail = WireFrameHeader::new(
            RpcOpCode::PlacementStartTargetDrain as u16,
            WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
            103,
            ChainEpoch(0),
            ChunkVersion::ZERO,
            fail_sealed.len() as u32,
            0,
        );
        let first_fail = raw_client
            .call_rpc(&ep, hdr_fail, fail_sealed.clone())
            .await;
        assert!(
            first_fail.is_err() && !matches!(first_fail, Err(ZulufsError::PermissionDenied(_))),
            "preflight drain with no spare must fail with domain error, got {first_fail:?}"
        );
        assert!(
            srv.placement().fsm().has_consumed_auth_nonce(
                zulufs_meta::placement::AuthNonceScope::Admin,
                &fail_nonce
            ),
            "failed WithAuthNonce mutation must persist consumed nonce under PREFIX_AUTH_NONCE"
        );
        assert!(
            srv.placement()
                .fsm()
                .has_consumed_auth_nonce(zulufs_meta::placement::AuthNonceScope::Admin, &ok_nonce)
        );
        raw_client.tcp().drop_peer(&ep).await;
        raw_client.tcp().shutdown();
        srv.shutdown().await;
    }

    let drop_deadline = Instant::now() + Duration::from_secs(3);
    while weak_kv.upgrade().is_some() {
        assert!(
            Instant::now() < drop_deadline,
            "RocksDbEngine Arc still held"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // c) Reopen MetaServer from RocksDB, add a 4th spare so drain WOULD now pass preflight, and
    //    verify BOTH consumed nonces are still rejected cluster-wide after restart!
    let kv2 = Arc::new(RocksDbEngine::open(td.path(), RocksDbConfig::default()).unwrap());
    let srv2 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: addr_str,
            ..MetaServerConfig::default()
        },
        kv2,
    )
    .await
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !srv2.placement().is_leader() {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        srv2.placement()
            .fsm()
            .has_consumed_auth_nonce(zulufs_meta::placement::AuthNonceScope::Admin, &fail_nonce)
    );
    assert!(
        srv2.placement()
            .fsm()
            .has_consumed_auth_nonce(zulufs_meta::placement::AuthNonceScope::Admin, &ok_nonce)
    );
    let ep2 = srv2.endpoint().clone();
    srv2.placement()
        .register_target(reg_req(4, 4, 4, 1))
        .await
        .unwrap();

    let raw_client_after =
        DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
    let hdr_ok_after = WireFrameHeader::new(
        RpcOpCode::PlacementEnrollTarget as u16,
        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
        201,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        ok_sealed.len() as u32,
        0,
    );
    assert!(matches!(
        raw_client_after
            .call_rpc(&ep2, hdr_ok_after, ok_sealed)
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));

    let hdr_fail_after = WireFrameHeader::new(
        RpcOpCode::PlacementStartTargetDrain as u16,
        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
        202,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        fail_sealed.len() as u32,
        0,
    );
    assert!(matches!(
        raw_client_after
            .call_rpc(&ep2, hdr_fail_after, fail_sealed)
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));
    let drain_st = srv2
        .placement()
        .get_drain_status(zulufs_common::GetDrainStatusReq {
            target_id: TargetId(3),
        })
        .await
        .unwrap();
    assert_eq!(drain_st.phase, TargetDrainPhase::NotDraining);

    raw_client_after.tcp().drop_peer(&ep2).await;
    raw_client_after.tcp().shutdown();
    srv2.shutdown().await;
}

#[test]
fn auth_nonce_scopes_isolate_admin_from_target_flood_and_bound_per_target_capacity() {
    use zulufs_meta::placement::AuthNonceScope;
    use zulufs_meta::placement::autonomy::MAX_RAFT_NONCES_PER_TARGET;

    let fsm = PlacementFsm::new(PlacementConfig::default());
    let make_nonce = |tag: u8, idx: u64| -> [u8; 16] {
        let mut n = [0u8; 16];
        n[0] = tag;
        n[8..16].copy_from_slice(&idx.to_le_bytes());
        n
    };

    // Saturate Target(1) up to MAX_RAFT_NONCES_PER_TARGET at t = 10_000 (exp = 340_000).
    for i in 1..=(MAX_RAFT_NONCES_PER_TARGET as u64) {
        fsm.apply_cmd_for_test(
            PlacementCmd::ConsumeAuthNonce {
                scope: AuthNonceScope::Target(TargetId(1)),
                nonce: make_nonce(1, i),
                expires_at_wall_ms: 340_000,
            },
            10_000,
        )
        .unwrap();
    }
    // 4,097th nonce for Target(1) must fail with Busy.
    let overflow = fsm.apply_cmd_for_test(
        PlacementCmd::ConsumeAuthNonce {
            scope: AuthNonceScope::Target(TargetId(1)),
            nonce: make_nonce(1, (MAX_RAFT_NONCES_PER_TARGET as u64) + 1),
            expires_at_wall_ms: 340_000,
        },
        10_000,
    );
    assert!(
        matches!(overflow, Err(ZulufsError::Busy(_))),
        "expected Busy when Target(1) bucket is full, got {overflow:?}"
    );

    // Target(2) and Admin MUST remain completely unaffected while Target(1) is saturated!
    let t2_nonce = make_nonce(2, 1);
    fsm.apply_cmd_for_test(
        PlacementCmd::ConsumeAuthNonce {
            scope: AuthNonceScope::Target(TargetId(2)),
            nonce: t2_nonce,
            expires_at_wall_ms: 340_000,
        },
        10_000,
    )
    .unwrap();
    let admin_nonce = make_nonce(9, 1);
    fsm.apply_cmd_for_test(
        PlacementCmd::ConsumeAuthNonce {
            scope: AuthNonceScope::Admin,
            nonce: admin_nonce,
            expires_at_wall_ms: 400_000,
        },
        10_000,
    )
    .unwrap();
    assert!(fsm.has_consumed_auth_nonce(AuthNonceScope::Target(TargetId(2)), &t2_nonce));
    assert!(fsm.has_consumed_auth_nonce(AuthNonceScope::Admin, &admin_nonce));

    // At t = 350_000 (past Target(1)'s 340_000 expiry, before Admin's 400_000 expiry):
    // Target(1) prunes expired entries and accepts a fresh nonce, while replaying Admin fails closed.
    let t1_fresh = make_nonce(1, 999_999);
    fsm.apply_cmd_for_test(
        PlacementCmd::ConsumeAuthNonce {
            scope: AuthNonceScope::Target(TargetId(1)),
            nonce: t1_fresh,
            expires_at_wall_ms: 680_000,
        },
        350_000,
    )
    .unwrap();
    assert!(fsm.has_consumed_auth_nonce(AuthNonceScope::Target(TargetId(1)), &t1_fresh));
    assert!(matches!(
        fsm.apply_cmd_for_test(
            PlacementCmd::ConsumeAuthNonce {
                scope: AuthNonceScope::Admin,
                nonce: admin_nonce,
                expires_at_wall_ms: 680_000,
            },
            350_000,
        ),
        Err(ZulufsError::PermissionDenied(_))
    ));
}

#[test]
fn restored_evicted_original_is_removed_from_evicted_missing_before_second_vacancy_rebuild() {
    let mut cfg = PlacementConfig {
        replication_factor: 3,
        chains_per_target: 1,
        auto_expand_chains: false,
        ..PlacementConfig::default()
    };
    cfg.fault.min_in_ratio_x1000 = 0;
    cfg.fault.min_up_ratio_x1000 = 0;
    cfg.fault.evict_after_offline_ms = 5_000;
    let fsm = PlacementFsm::new(cfg);

    // Register 4 targets on distinct hosts/racks: T1, T2, T3 form ChainId(1); T4 is a spare.
    for tid in 1..=4u32 {
        fsm.apply_cmd_for_test(
            PlacementCmd::RegisterTarget(reg_req(tid, tid, tid as u16, 1)),
            1_000,
        )
        .unwrap();
    }
    let st0 = fsm.snapshot_state();
    assert_eq!(st0.chain_table.chains[&ChainId(1)].members.len(), 3);
    let m0 = st0.chain_table.chains[&ChainId(1)].members[0];
    let m1 = st0.chain_table.chains[&ChainId(1)].members[1];
    let m2 = st0.chain_table.chains[&ChainId(1)].members[2];

    // Lose TWO members (`m0` and `m1`) to fatal IO -> both evicted and recorded in `evicted_missing`,
    // leaving only `m2` in `ChainId(1)`.
    for (idx, dead) in [m0, m1].into_iter().enumerate() {
        fsm.apply_cmd_for_test(
            PlacementCmd::ReportFatalIo(ReportFatalIoReq {
                target_id: dead,
                boot_instance_id: 1,
                errno_code: 5,
                reason: "disk failed".into(),
            }),
            2_000 + (idx as u64) * 10,
        )
        .unwrap();
    }
    let st_two_down = fsm.snapshot_state();
    assert_eq!(
        st_two_down.chain_table.chains[&ChainId(1)].members,
        vec![m2]
    );
    assert_eq!(
        st_two_down.ext.evicted_missing.get(&1),
        Some(&vec![m0, m1]),
        "both evicted members must be tracked in evicted_missing"
    );

    // Reconcile assigns spare T4 to replace `m0`.
    fsm.apply_cmd_for_test(PlacementCmd::ReconcileHealingAndDrains, 2_500)
        .unwrap();
    let plan1 = fsm.snapshot_state().ext.healing_plans[&1].clone();
    assert_eq!(plan1.replace_member, m0);

    // `m0` returns healthy, soaks >= 30 s, and pivots back onto ChainId(1) via CompleteProbation ->
    // PromoteTailLearner, leaving ChainId(1) at 2/3 replicas (`[m2, m0]`).
    let gib = 1024 * 1024 * 1024u64;
    fsm.apply_cmd_for_test(
        PlacementCmd::RegisterTarget(reg_req(m0.0, m0.0, m0.0 as u16, 2)),
        3_000,
    )
    .unwrap();
    fsm.apply_cmd_for_test(
        PlacementCmd::PollHealingTasks(PollHealingTasksReq {
            target_id: plan1.learner_target,
            boot_instance_id: 1,
            progress_reports: vec![CatchUpProgressReport {
                chain_id: ChainId(1),
                progress_pct: 10,
                remaining_bytes: 512 * gib,
            }],
            purged_chains: Vec::new(),
            delta_reports: Vec::new(),
            capacity_failed_chains: Vec::new(),
        }),
        3_100,
    )
    .unwrap();
    fsm.apply_cmd_for_test(
        PlacementCmd::PollHealingTasks(PollHealingTasksReq {
            target_id: m0,
            boot_instance_id: 2,
            progress_reports: Vec::new(),
            purged_chains: Vec::new(),
            delta_reports: vec![CatchUpDeltaReport {
                chain_id: ChainId(1),
                delta_bytes: 1_000,
            }],
            capacity_failed_chains: Vec::new(),
        }),
        40_000,
    )
    .unwrap();
    fsm.apply_cmd_for_test(PlacementCmd::ReconcileHealingAndDrains, 40_100)
        .unwrap();
    assert_eq!(
        fsm.snapshot_state().ext.healing_plans[&1].learner_target,
        m0,
        "4-gate pivot must switch learner to returning original m0"
    );

    let cp_raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::CompleteProbation(CompleteProbationReq {
                chain_id: ChainId(1),
                target_id: m0,
                residual_delta_bytes: 0,
            }),
            40_200,
        )
        .unwrap();
    let cp: CompleteProbationResp = zulufs_common::decode_compact(&cp_raw).unwrap();
    assert!(cp.attached);
    let ep_4b = fsm.snapshot_state().chain_table.chains[&ChainId(1)].chain_epoch;
    fsm.apply_cmd_for_test(
        PlacementCmd::PromoteTailLearner(PromoteTailLearnerReq {
            chain_id: ChainId(1),
            replace_member: m0,
            expected_chain_epoch: Some(ep_4b),
        }),
        40_300,
    )
    .unwrap();

    // After restoring `m0`, `m0` MUST be pruned from `evicted_missing` so only `m1` remains.
    let st_restored = fsm.snapshot_state();
    assert_eq!(
        st_restored.chain_table.chains[&ChainId(1)].members,
        vec![m2, m0]
    );
    assert_eq!(
        st_restored.ext.evicted_missing.get(&1),
        Some(&vec![m1]),
        "restored member m0 must be pruned from evicted_missing"
    );

    // Next reconcile must schedule the spare to fill `m1`'s vacancy — NOT replace freshly restored `m0`!
    fsm.apply_cmd_for_test(PlacementCmd::ReconcileHealingAndDrains, 40_400)
        .unwrap();
    let plan2 = fsm.snapshot_state().ext.healing_plans[&1].clone();
    assert_eq!(
        plan2.replace_member, m1,
        "subsequent rebuild must target still-missing m1, never restored active member m0"
    );

    // Promoting the spare completes full RF=3 without retiring `m0`.
    let cp2_raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::CompleteProbation(CompleteProbationReq {
                chain_id: ChainId(1),
                target_id: plan2.learner_target,
                residual_delta_bytes: 0,
            }),
            3_700,
        )
        .unwrap();
    let cp2: CompleteProbationResp = zulufs_common::decode_compact(&cp2_raw).unwrap();
    assert!(cp2.attached);
    let ep2 = fsm.snapshot_state().chain_table.chains[&ChainId(1)].chain_epoch;
    fsm.apply_cmd_for_test(
        PlacementCmd::PromoteTailLearner(PromoteTailLearnerReq {
            chain_id: ChainId(1),
            replace_member: m1,
            expected_chain_epoch: Some(ep2),
        }),
        3_800,
    )
    .unwrap();
    let st_final = fsm.snapshot_state();
    assert_eq!(
        st_final.chain_table.chains[&ChainId(1)].members.len(),
        3,
        "chain must reach full RF=3"
    );
    assert!(
        st_final.chain_table.chains[&ChainId(1)]
            .members
            .contains(&m0)
    );
    assert!(
        st_final.chain_table.chains[&ChainId(1)]
            .members
            .contains(&m2)
    );
    assert!(
        !st_final.ext.evicted_missing.contains_key(&1),
        "ChainId(1) evicted_missing entry must be cleared once RF=3 is restored"
    );
}
