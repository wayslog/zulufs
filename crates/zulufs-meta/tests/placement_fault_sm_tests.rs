//! Comprehensive tests for Milestone M3 `PlacementGroup` 5-state fault isolation,
//! `RFC 7196` fixed-point flap dampening, `Perseus`, `Panorama`, `FatalIo`, `10 min` escalation,
//! `DetachTailLearner`, `4-Gate` single-shot pivot, `worker_progress_tickets` stall detection,
//! and `NamespaceGroup` CAS `RecordChunkStripeOverride`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use zulufs_common::{
    ChainEpoch, ChainId, ChunkId, CompleteProbationReq, CompleteProbationResp, CreateReq,
    DetachTailLearnerReq, DetachTailLearnerResp, HostId, InodeId, PeerWitnessReport,
    PromoteTailLearnerReq, RackId, RecordChunkStripeOverrideReq, RegisterTargetReq,
    ReportFatalIoReq, ReportFatalIoResp, ReportHealthAndWitnessReq, TargetHeartbeatReq, TargetId,
    TargetState, TryPivotRebuildReq, TryPivotRebuildResp, ZulufsError,
};
use zulufs_kv::MemoryEngine;
use zulufs_meta::placement::{
    ChainMemberStage, FaultConfig, PlacementCmd, PlacementConfig, PlacementFsm, decay_penalty,
    deterministic_stagger_ms, ms_until_reuse,
};
use zulufs_meta::{MetaServer, MetaServerConfig};

fn reg_req(id: u32, rack: u16, boot: u64) -> RegisterTargetReq {
    RegisterTargetReq {
        target_id: TargetId(id),
        host_id: HostId(id),
        rack_id: RackId(rack),
        endpoint: format!("127.0.0.1:{}", 21000 + id),
        boot_instance_id: boot,
        total_bytes: 10_000_000_000,
        free_bytes: 8_000_000_000,
    }
}

#[test]
fn rfc7196_fixed_point_decay_stagger_and_correlated_bounce() {
    // 1. Exact integer fixed-point half-life math (`180 s` half-life).
    assert_eq!(decay_penalty(2_000, 180_000, 180_000), 1_000);
    assert_eq!(decay_penalty(2_000, 360_000, 180_000), 500);
    assert_eq!(decay_penalty(2_000, 90_000, 180_000), 1_414); // 2000 * 2^-0.5 ≈ 1414
    let wait = ms_until_reuse(2_000, 750, 180_000);
    assert!(wait > 250_000 && wait < 260_000);
    assert!(decay_penalty(2_000, wait, 180_000) <= 750);
    assert!(decay_penalty(2_000, wait.saturating_sub(1), 180_000) > 750);

    // 2. Deterministic hash stagger bounded in `0..=5_000 ms`.
    let s1 = deterministic_stagger_ms(TargetId(1), ChainEpoch(3));
    let s2 = deterministic_stagger_ms(TargetId(2), ChainEpoch(3));
    assert!(s1 <= 5_000 && s2 <= 5_000);
    assert_ne!(s1, s2);

    // 3. Single-target flap triggers suppression (`>= 2000`) and blocks `CompleteProbation` until reuse.
    let fsm = PlacementFsm::new(PlacementConfig::default());
    for i in 1..=3u32 {
        fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(i, i as u16, 1)), 1_000)
            .unwrap();
    }
    // Flap T1 twice within 1s: Fence (+1000) -> Re-register with boot=2 (+1000 => 2000 suppressed).
    fsm.apply_cmd_for_test(
        PlacementCmd::FenceExpiredTargets {
            target_ids: vec![TargetId(1)],
        },
        2_000,
    )
    .unwrap();
    fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(1, 1, 2)), 2_500)
        .unwrap();
    assert_eq!(
        fsm.snapshot_state().chain_table.targets[&TargetId(1)].state,
        TargetState::ProbationCatchUp
    );
    // ChainId(1) still has 2 active replicas (`[T2, T3]`), so no `<2`-replica preemption applies!
    let raw = fsm
        .apply_cmd_for_test(
            PlacementCmd::CompleteProbation(CompleteProbationReq {
                chain_id: ChainId(1),
                target_id: TargetId(1),
                residual_delta_bytes: 1024,
            }),
            3_000,
        )
        .unwrap();
    let resp: CompleteProbationResp = zulufs_common::decode_compact(&raw).unwrap();
    assert!(!resp.attached);
    assert!(resp.retry_after_ms > 0);

    // After cooldown (`+300 s`), T1 cleanly attaches to `4b. TailSyncing`!
    let raw2 = fsm
        .apply_cmd_for_test(
            PlacementCmd::CompleteProbation(CompleteProbationReq {
                chain_id: ChainId(1),
                target_id: TargetId(1),
                residual_delta_bytes: 1024,
            }),
            303_000,
        )
        .unwrap();
    let resp2: CompleteProbationResp = zulufs_common::decode_compact(&raw2).unwrap();
    assert!(resp2.attached);
    assert_eq!(
        resp2.chain_table.chains[&ChainId(1)].tail_learner,
        Some(TargetId(1))
    );
    assert_eq!(
        resp2.chain_table.targets[&TargetId(1)].state,
        TargetState::TailSyncing
    );

    // 4. Correlated rack bounce (`>= 3` targets in same RackId(10) within `5 s`) -> `+0` penalty!
    let fsm_rack = PlacementFsm::new(PlacementConfig::default());
    for i in 1..=6u32 {
        let rack = if i <= 3 { 10 } else { 20 };
        fsm_rack
            .apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(i, rack, 1)), 1_000)
            .unwrap();
    }
    // 3 targets in Rack 10 bounce simultaneously at t=5_000.
    fsm_rack
        .apply_cmd_for_test(
            PlacementCmd::FenceExpiredTargets {
                target_ids: vec![TargetId(1), TargetId(2), TargetId(3)],
            },
            5_000,
        )
        .unwrap();
    // TargetId(3) saw 3 distinct targets in rack 10 within 5s -> `+0` penalty!
    let st_rack = fsm_rack.snapshot_state();
    assert_eq!(st_rack.fault.flap[&3].penalty, 0);
    assert!(!st_rack.fault.flap[&3].suppressed);
}

#[test]
fn lastsrv_preemption_and_zero_active_head_reformation() {
    let fsm = PlacementFsm::new(PlacementConfig::default());
    for i in 1..=3u32 {
        fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(i, i as u16, 1)), 1_000)
            .unwrap();
    }
    // Fence T2 then T3 -> ChainId(1) drops to 1 active replica `[T1]` (`read_only_degraded = true`).
    fsm.apply_cmd_for_test(
        PlacementCmd::FenceExpiredTargets {
            target_ids: vec![TargetId(2)],
        },
        2_000,
    )
    .unwrap();
    fsm.apply_cmd_for_test(
        PlacementCmd::FenceExpiredTargets {
            target_ids: vec![TargetId(3)],
        },
        10_000,
    )
    .unwrap();
    let st_deg = fsm.snapshot_state();
    assert!(st_deg.chain_table.chains[&ChainId(1)].read_only_degraded);
    assert_eq!(
        st_deg.chain_table.chains[&ChainId(1)].members,
        vec![TargetId(1)]
    );

    // T3 (in `LASTSRV = [T1, T3]`) returns with new boot_instance_id (suppressed penalty=2000).
    fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(3, 3, 2)), 11_000)
        .unwrap();
    assert!(fsm.snapshot_state().fault.flap[&3].suppressed);

    // Preemption NEVER skips `4a` catch-up: residual >= 64 MiB must still be rejected!
    let raw_big = fsm
        .apply_cmd_for_test(
            PlacementCmd::CompleteProbation(CompleteProbationReq {
                chain_id: ChainId(1),
                target_id: TargetId(3),
                residual_delta_bytes: 128 * 1024 * 1024,
            }),
            11_500,
        )
        .unwrap();
    let resp_big: CompleteProbationResp = zulufs_common::decode_compact(&raw_big).unwrap();
    assert!(!resp_big.attached);

    // Once residual < 64 MiB, `< 2`-replica `LASTSRV` preemption skips cooldown and attaches `4b`!
    let raw_ok = fsm
        .apply_cmd_for_test(
            PlacementCmd::CompleteProbation(CompleteProbationReq {
                chain_id: ChainId(1),
                target_id: TargetId(3),
                residual_delta_bytes: 4096,
            }),
            11_600,
        )
        .unwrap();
    let resp_ok: CompleteProbationResp = zulufs_common::decode_compact(&raw_ok).unwrap();
    assert!(resp_ok.attached);
    assert_eq!(
        resp_ok.chain_table.chains[&ChainId(1)].tail_learner,
        Some(TargetId(3))
    );

    // Now fence T1 as well (`0`-active-member total outage).
    fsm.apply_cmd_for_test(
        PlacementCmd::FenceExpiredTargets {
            target_ids: vec![TargetId(1)],
        },
        20_000,
    )
    .unwrap();
    assert!(
        fsm.snapshot_state().chain_table.chains[&ChainId(1)]
            .members
            .is_empty()
    );

    // Returning `LASTSRV` member T1 reforms sole `read_only_degraded` `HealthyActive` Head!
    fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(1, 1, 2)), 25_000)
        .unwrap();
    let st_ref = fsm.snapshot_state();
    assert_eq!(
        st_ref.chain_table.chains[&ChainId(1)].members,
        vec![TargetId(1)]
    );
    assert!(st_ref.chain_table.chains[&ChainId(1)].read_only_degraded);
    assert_eq!(
        st_ref.chain_table.targets[&TargetId(1)].state,
        TargetState::HealthyActive
    );
}

#[test]
fn perseus_slow_hysteresis_severe_and_circuit_breakers() {
    let fsm = PlacementFsm::new(PlacementConfig::default());
    for i in 1..=10u32 {
        fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(i, i as u16, 1)), 1_000)
            .unwrap();
    }
    let initial_epoch = fsm.snapshot_state().chain_table.chains[&ChainId(1)].chain_epoch;

    // Seed healthy baseline `p99 = 100 us, QD = 1` across T2..=T10.
    for i in 2..=10u32 {
        fsm.apply_cmd_for_test(
            PlacementCmd::ReportHealthAndWitness(ReportHealthAndWitnessReq {
                reporter_target_id: TargetId(i),
                reporter_rack_id: RackId(i as u16),
                boot_instance_id: 1,
                p99_local_us: 100,
                queue_depth: 1,
                worker_progress_tickets: vec![1],
                peer_witnesses: Vec::new(),
            }),
            2_000,
        )
        .unwrap();
    }

    // T1 sustains 4.5x (`450 us`) for 3s -> `DegradedSlow` with ZERO ChainEpoch bumps!
    for ts in [2_000u64, 5_000u64] {
        fsm.apply_cmd_for_test(
            PlacementCmd::ReportHealthAndWitness(ReportHealthAndWitnessReq {
                reporter_target_id: TargetId(1),
                reporter_rack_id: RackId(1),
                boot_instance_id: 1,
                p99_local_us: 450,
                queue_depth: 1,
                worker_progress_tickets: vec![1],
                peer_witnesses: Vec::new(),
            }),
            ts,
        )
        .unwrap();
    }
    let st_slow = fsm.snapshot_state();
    assert_eq!(
        st_slow.chain_table.targets[&TargetId(1)].state,
        TargetState::DegradedSlow
    );
    assert_eq!(
        st_slow.chain_table.chains[&ChainId(1)].chain_epoch,
        initial_epoch
    );
    assert!(!st_slow.chain_table.chains[&ChainId(1)].read_only_degraded);

    // T1 recovers `< 2.0x` (`150 us`) for `10 s` -> `HealthyActive` with ZERO ChainEpoch bumps!
    for ts in [6_000u64, 16_000u64] {
        fsm.apply_cmd_for_test(
            PlacementCmd::ReportHealthAndWitness(ReportHealthAndWitnessReq {
                reporter_target_id: TargetId(1),
                reporter_rack_id: RackId(1),
                boot_instance_id: 1,
                p99_local_us: 150,
                queue_depth: 1,
                worker_progress_tickets: vec![2],
                peer_witnesses: Vec::new(),
            }),
            ts,
        )
        .unwrap();
    }
    assert_eq!(
        fsm.snapshot_state().chain_table.targets[&TargetId(1)].state,
        TargetState::HealthyActive
    );
    assert_eq!(
        fsm.snapshot_state().chain_table.chains[&ChainId(1)].chain_epoch,
        initial_epoch
    );

    // Refresh peer samples at t=20_000, then T2 sustains >= 8x (`900 us`) for > 3s -> TransientSuspect!
    for i in 3..=10u32 {
        fsm.apply_cmd_for_test(
            PlacementCmd::ReportHealthAndWitness(ReportHealthAndWitnessReq {
                reporter_target_id: TargetId(i),
                reporter_rack_id: RackId(i as u16),
                boot_instance_id: 1,
                p99_local_us: 100,
                queue_depth: 1,
                worker_progress_tickets: vec![3],
                peer_witnesses: Vec::new(),
            }),
            20_000,
        )
        .unwrap();
    }
    for ts in [20_000u64, 23_100u64] {
        fsm.apply_cmd_for_test(
            PlacementCmd::ReportHealthAndWitness(ReportHealthAndWitnessReq {
                reporter_target_id: TargetId(2),
                reporter_rack_id: RackId(2),
                boot_instance_id: 1,
                p99_local_us: 3_500_000,
                queue_depth: 1,
                worker_progress_tickets: vec![3],
                peer_witnesses: Vec::new(),
            }),
            ts,
        )
        .unwrap();
    }
    assert_eq!(
        fsm.snapshot_state().chain_table.targets[&TargetId(2)].state,
        TargetState::TransientSuspect
    );

    // Immediate 2nd Perseus severe eviction (T3) within 60s MUST be blocked by `<= 1%/min` rate limit!
    for ts in [24_000u64, 27_500u64] {
        fsm.apply_cmd_for_test(
            PlacementCmd::ReportHealthAndWitness(ReportHealthAndWitnessReq {
                reporter_target_id: TargetId(3),
                reporter_rack_id: RackId(3),
                boot_instance_id: 1,
                p99_local_us: 3_500_000,
                queue_depth: 1,
                worker_progress_tickets: vec![3],
                peer_witnesses: Vec::new(),
            }),
            ts,
        )
        .unwrap();
    }
    assert_ne!(
        fsm.snapshot_state().chain_table.targets[&TargetId(3)].state,
        TargetState::TransientSuspect
    );
}

#[test]
fn panorama_two_rack_witness_and_blame_inversion() {
    let fsm = PlacementFsm::new(PlacementConfig::default());
    for i in 1..=10u32 {
        fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(i, i as u16, 1)), 1_000)
            .unwrap();
    }

    // Single rack accusing T5 -> NOT fenced yet.
    fsm.apply_cmd_for_test(
        PlacementCmd::ReportHealthAndWitness(ReportHealthAndWitnessReq {
            reporter_target_id: TargetId(1),
            reporter_rack_id: RackId(1),
            boot_instance_id: 1,
            p99_local_us: 100,
            queue_depth: 1,
            worker_progress_tickets: Vec::new(),
            peer_witnesses: vec![PeerWitnessReport {
                target_id: TargetId(5),
                reachable: false,
                rtt_us: 0,
            }],
        }),
        2_000,
    )
    .unwrap();
    assert_eq!(
        fsm.snapshot_state().chain_table.targets[&TargetId(5)].state,
        TargetState::HealthyActive
    );

    // 2nd distinct rack accusing T5 -> T5 fenced to `TransientSuspect`!
    fsm.apply_cmd_for_test(
        PlacementCmd::ReportHealthAndWitness(ReportHealthAndWitnessReq {
            reporter_target_id: TargetId(2),
            reporter_rack_id: RackId(2),
            boot_instance_id: 1,
            p99_local_us: 100,
            queue_depth: 1,
            worker_progress_tickets: Vec::new(),
            peer_witnesses: vec![PeerWitnessReport {
                target_id: TargetId(5),
                reachable: false,
                rtt_us: 0,
            }],
        }),
        2_500,
    )
    .unwrap();
    assert_eq!(
        fsm.snapshot_state().chain_table.targets[&TargetId(5)].state,
        TargetState::TransientSuspect
    );

    // Advance past 60s rate limit; test Panorama blame inversion!
    // Healthy observer T3 witnesses T6, T7, T8 as reachable.
    fsm.apply_cmd_for_test(
        PlacementCmd::ReportHealthAndWitness(ReportHealthAndWitnessReq {
            reporter_target_id: TargetId(3),
            reporter_rack_id: RackId(3),
            boot_instance_id: 1,
            p99_local_us: 100,
            queue_depth: 1,
            worker_progress_tickets: Vec::new(),
            peer_witnesses: vec![
                PeerWitnessReport {
                    target_id: TargetId(6),
                    reachable: true,
                    rtt_us: 120,
                },
                PeerWitnessReport {
                    target_id: TargetId(7),
                    reachable: true,
                    rtt_us: 120,
                },
                PeerWitnessReport {
                    target_id: TargetId(8),
                    reachable: true,
                    rtt_us: 120,
                },
            ],
        }),
        70_000,
    )
    .unwrap();

    // Rogue observer T9 claims T6, T7, T8 (3 targets across 3 distinct racks) unreachable!
    fsm.apply_cmd_for_test(
        PlacementCmd::ReportHealthAndWitness(ReportHealthAndWitnessReq {
            reporter_target_id: TargetId(9),
            reporter_rack_id: RackId(9),
            boot_instance_id: 1,
            p99_local_us: 100,
            queue_depth: 1,
            worker_progress_tickets: Vec::new(),
            peer_witnesses: vec![
                PeerWitnessReport {
                    target_id: TargetId(6),
                    reachable: false,
                    rtt_us: 0,
                },
                PeerWitnessReport {
                    target_id: TargetId(7),
                    reachable: false,
                    rtt_us: 0,
                },
                PeerWitnessReport {
                    target_id: TargetId(8),
                    reachable: false,
                    rtt_us: 0,
                },
            ],
        }),
        70_500,
    )
    .unwrap();
    let st = fsm.snapshot_state();
    assert_eq!(
        st.chain_table.targets[&TargetId(9)].state,
        TargetState::TransientSuspect
    );
    assert_eq!(
        st.chain_table.targets[&TargetId(6)].state,
        TargetState::HealthyActive
    );
    assert_eq!(
        st.chain_table.targets[&TargetId(7)].state,
        TargetState::HealthyActive
    );
    assert_eq!(
        st.chain_table.targets[&TargetId(8)].state,
        TargetState::HealthyActive
    );
}

#[test]
fn fatal_io_escalation_detach_and_four_gate_pivot() {
    let cfg = PlacementConfig {
        fault: FaultConfig {
            evict_after_offline_ms: 600_000,
            pivot_original_soak_ms: 30_000,
            pivot_min_savings_bytes: 256 * 1024 * 1024 * 1024,
            ..FaultConfig::default()
        },
        ..PlacementConfig::default()
    };
    let fsm = PlacementFsm::new(cfg);
    for i in 1..=5u32 {
        fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(i, i as u16, 1)), 1_000)
            .unwrap();
    }

    // 1. Non-media errnos (`ENOSPC = 28`, `EAGAIN = 11`) must NOT self-fence!
    let raw_enospc = fsm
        .apply_cmd_for_test(
            PlacementCmd::ReportFatalIo(ReportFatalIoReq {
                target_id: TargetId(1),
                boot_instance_id: 1,
                errno_code: 28,
                reason: "ENOSPC".into(),
            }),
            2_000,
        )
        .unwrap();
    let resp_enospc: ReportFatalIoResp = zulufs_common::decode_compact(&raw_enospc).unwrap();
    assert!(!resp_enospc.fenced);
    assert_eq!(
        resp_enospc.chain_table.targets[&TargetId(1)].state,
        TargetState::HealthyActive
    );

    // 2. Hard media `EIO = 5` self-fences immediately into `EvictedRebuilding`!
    let raw_eio = fsm
        .apply_cmd_for_test(
            PlacementCmd::ReportFatalIo(ReportFatalIoReq {
                target_id: TargetId(5),
                boot_instance_id: 1,
                errno_code: 5,
                reason: "NVMe EIO".into(),
            }),
            2_500,
        )
        .unwrap();
    let resp_eio: ReportFatalIoResp = zulufs_common::decode_compact(&raw_eio).unwrap();
    assert!(resp_eio.fenced);
    assert_eq!(
        resp_eio.chain_table.targets[&TargetId(5)].state,
        TargetState::EvictedRebuilding
    );

    // 3. `TransientSuspect` escalates to `EvictedRebuilding` strictly after `10 min` (`600_000 ms`).
    let fsm2 = PlacementFsm::new(cfg);
    for i in 1..=5u32 {
        fsm2.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(i, i as u16, 1)), 1_000)
            .unwrap();
    }
    fsm2.apply_cmd_for_test(
        PlacementCmd::FenceExpiredTargets {
            target_ids: vec![TargetId(1)],
        },
        10_000,
    )
    .unwrap();
    assert_eq!(
        fsm2.snapshot_state().chain_table.targets[&TargetId(1)].state,
        TargetState::TransientSuspect
    );
    fsm2.apply_cmd_for_test(PlacementCmd::EscalateOfflineTargets, 609_999)
        .unwrap();
    assert_eq!(
        fsm2.snapshot_state().chain_table.targets[&TargetId(1)].state,
        TargetState::TransientSuspect
    );
    fsm2.apply_cmd_for_test(PlacementCmd::EscalateOfflineTargets, 610_000)
        .unwrap();
    assert_eq!(
        fsm2.snapshot_state().chain_table.targets[&TargetId(1)].state,
        TargetState::EvictedRebuilding
    );

    // 4. `4-Gate` single-shot mid-rebuild pivot (`< 70%`, soak >= 30s, savings >= 256 GiB).
    // Evicted TargetId(1) starts soaking healthy heartbeats at t=620_000 (while remaining EvictedRebuilding).
    fsm2.apply_cmd_for_test(
        PlacementCmd::UpdateTargetCapacity {
            target_id: TargetId(1),
            boot_instance_id: 1,
            free_bytes: 8_000_000_000,
            total_bytes: 10_000_000_000,
        },
        620_000,
    )
    .unwrap();
    assert_eq!(
        fsm2.snapshot_state().chain_table.targets[&TargetId(1)].state,
        TargetState::EvictedRebuilding
    );

    // Gate 3 fail: soaked only 10s (< 30s).
    let g3_raw = fsm2
        .apply_cmd_for_test(
            PlacementCmd::TryPivotRebuild(TryPivotRebuildReq {
                chain_id: ChainId(1),
                original_target: TargetId(1),
                replacement_target: TargetId(4),
                replacement_progress_pct: 40,
                replacement_remaining_bytes: 400 * 1024 * 1024 * 1024,
                original_delta_bytes: 10 * 1024 * 1024 * 1024,
            }),
            630_000,
        )
        .unwrap();
    assert!(
        !zulufs_common::decode_compact::<TryPivotRebuildResp>(&g3_raw)
            .unwrap()
            .pivoted
    );

    // Gate 2 fail: progress >= 70%.
    let g2_raw = fsm2
        .apply_cmd_for_test(
            PlacementCmd::TryPivotRebuild(TryPivotRebuildReq {
                chain_id: ChainId(1),
                original_target: TargetId(1),
                replacement_target: TargetId(4),
                replacement_progress_pct: 70,
                replacement_remaining_bytes: 400 * 1024 * 1024 * 1024,
                original_delta_bytes: 10 * 1024 * 1024 * 1024,
            }),
            660_000,
        )
        .unwrap();
    assert!(
        !zulufs_common::decode_compact::<TryPivotRebuildResp>(&g2_raw)
            .unwrap()
            .pivoted
    );

    // Gate 4 fail: savings < 256 GiB.
    let g4_raw = fsm2
        .apply_cmd_for_test(
            PlacementCmd::TryPivotRebuild(TryPivotRebuildReq {
                chain_id: ChainId(1),
                original_target: TargetId(1),
                replacement_target: TargetId(4),
                replacement_progress_pct: 40,
                replacement_remaining_bytes: 200 * 1024 * 1024 * 1024,
                original_delta_bytes: 10 * 1024 * 1024 * 1024,
            }),
            660_000,
        )
        .unwrap();
    assert!(
        !zulufs_common::decode_compact::<TryPivotRebuildResp>(&g4_raw)
            .unwrap()
            .pivoted
    );

    // All 4 gates pass -> pivots once, freezes TargetId(4) as standby, moves TargetId(1) to ProbationCatchUp!
    let ok_raw = fsm2
        .apply_cmd_for_test(
            PlacementCmd::TryPivotRebuild(TryPivotRebuildReq {
                chain_id: ChainId(1),
                original_target: TargetId(1),
                replacement_target: TargetId(4),
                replacement_progress_pct: 40,
                replacement_remaining_bytes: 400 * 1024 * 1024 * 1024,
                original_delta_bytes: 10 * 1024 * 1024 * 1024,
            }),
            660_000,
        )
        .unwrap();
    assert!(
        zulufs_common::decode_compact::<TryPivotRebuildResp>(&ok_raw)
            .unwrap()
            .pivoted
    );
    let st_piv = fsm2.snapshot_state();
    assert_eq!(st_piv.fault.chain_pivots[&1].pivot_count, 1);
    assert_eq!(
        st_piv.fault.chain_pivots[&1].standby_replacement,
        Some(TargetId(4))
    );
    assert_eq!(
        st_piv.chain_table.targets[&TargetId(1)].state,
        TargetState::ProbationCatchUp
    );

    // Gate 1 single-shot: second pivot attempt MUST fail!
    let g1_raw = fsm2
        .apply_cmd_for_test(
            PlacementCmd::TryPivotRebuild(TryPivotRebuildReq {
                chain_id: ChainId(1),
                original_target: TargetId(1),
                replacement_target: TargetId(4),
                replacement_progress_pct: 40,
                replacement_remaining_bytes: 400 * 1024 * 1024 * 1024,
                original_delta_bytes: 10 * 1024 * 1024 * 1024,
            }),
            670_000,
        )
        .unwrap();
    assert!(
        !zulufs_common::decode_compact::<TryPivotRebuildResp>(&g1_raw)
            .unwrap()
            .pivoted
    );

    // CompleteProbation -> DetachTailLearner (`250 ms` CB) -> CompleteProbation -> PromoteTailLearner!
    let cp1 = fsm2
        .apply_cmd_for_test(
            PlacementCmd::CompleteProbation(CompleteProbationReq {
                chain_id: ChainId(1),
                target_id: TargetId(1),
                residual_delta_bytes: 1024,
            }),
            671_000,
        )
        .unwrap();
    assert!(
        zulufs_common::decode_compact::<CompleteProbationResp>(&cp1)
            .unwrap()
            .attached
    );

    let ep_before_detach = fsm2.snapshot_state().chain_table.chains[&ChainId(1)].chain_epoch;
    let det_raw = fsm2
        .apply_cmd_for_test(
            PlacementCmd::DetachTailLearner(DetachTailLearnerReq {
                chain_id: ChainId(1),
                learner_target: TargetId(1),
                reason: "250ms CB timeout".into(),
            }),
            672_000,
        )
        .unwrap();
    let det: DetachTailLearnerResp = zulufs_common::decode_compact(&det_raw).unwrap();
    assert!(det.detached);
    assert!(det.chain_table.chains[&ChainId(1)].chain_epoch > ep_before_detach);
    assert_eq!(
        fsm2.snapshot_state()
            .fault
            .chain_stage(ChainId(1), TargetId(1)),
        Some(ChainMemberStage::CatchUp4a)
    );
    assert_eq!(
        det.chain_table.targets[&TargetId(1)].state,
        TargetState::ProbationCatchUp
    );

    // Re-attach after cooldown & promote -> standby_replacement cleared!
    let cp2 = fsm2
        .apply_cmd_for_test(
            PlacementCmd::CompleteProbation(CompleteProbationReq {
                chain_id: ChainId(1),
                target_id: TargetId(1),
                residual_delta_bytes: 0,
            }),
            1_200_000,
        )
        .unwrap();
    assert!(
        zulufs_common::decode_compact::<CompleteProbationResp>(&cp2)
            .unwrap()
            .attached
    );
    fsm2.apply_cmd_for_test(
        PlacementCmd::PromoteTailLearner(PromoteTailLearnerReq {
            chain_id: ChainId(1),
            replace_member: TargetId(1),
            expected_chain_epoch: None,
        }),
        1_201_000,
    )
    .unwrap();
    let st_final = fsm2.snapshot_state();
    assert!(
        !st_final.fault.chain_pivots.contains_key(&1),
        "PromoteTailLearner restoring RF=3 must clear chain_pivots for future rebuild rounds"
    );
    assert_eq!(
        st_final.chain_table.targets[&TargetId(1)].state,
        TargetState::HealthyActive
    );
}

#[test]
fn lastsrv_narrowing_blocks_stale_replica_transient_heartbeat_recovers_and_rack_refund() {
    // 1. P0-1: `LASTSRV` narrowing across sequential `3 -> 2 -> 1 -> 0` failures!
    //    `[T1, T2, T3]` -> fence `T3` -> `[T1, T2]` (WRITABLE -> `last_serving` narrows to `[T1, T2]`,
    //    dropping stale `T3`!) -> fence `T2` (`[T1]` `read_only_degraded`) -> fence `T1` (`[]`).
    //    If stale `T3` returns first, `T3` MUST NOT reform Head; only `T1` (or `T2`) may reform Head!
    let fsm = PlacementFsm::new(PlacementConfig::default());
    for i in 1..=3u32 {
        fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(i, i as u16, 1)), 1_000)
            .unwrap();
    }
    fsm.apply_cmd_for_test(
        PlacementCmd::FenceExpiredTargets {
            target_ids: vec![TargetId(3)],
        },
        2_000,
    )
    .unwrap();
    assert_eq!(
        fsm.snapshot_state().chain_table.chains[&ChainId(1)].last_serving,
        vec![TargetId(1), TargetId(2)]
    );
    fsm.apply_cmd_for_test(
        PlacementCmd::FenceExpiredTargets {
            target_ids: vec![TargetId(2)],
        },
        3_000,
    )
    .unwrap();
    fsm.apply_cmd_for_test(
        PlacementCmd::FenceExpiredTargets {
            target_ids: vec![TargetId(1)],
        },
        4_000,
    )
    .unwrap();
    assert!(
        fsm.snapshot_state().chain_table.chains[&ChainId(1)]
            .members
            .is_empty()
    );
    // Stale T3 returns first -> MUST remain in `ProbationCatchUp` and NEVER reform `ChainId(1)` Head!
    fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(3, 3, 2)), 5_000)
        .unwrap();
    assert!(
        fsm.snapshot_state().chain_table.chains[&ChainId(1)]
            .members
            .is_empty(),
        "stale T3 from superseded writable epoch must NEVER reform Head on 0-active outage"
    );
    // Authoritative T1 returns -> cleanly reforms sole `read_only_degraded` Head while preserving
    // `last_serving = [T1, T2]` so T2 can still preempt cooldown or reform Head if T1 crashes (`A-P1-1`)!
    fsm.apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(1, 1, 2)), 6_000)
        .unwrap();
    assert_eq!(
        fsm.snapshot_state().chain_table.chains[&ChainId(1)].members,
        vec![TargetId(1)]
    );
    assert_eq!(
        fsm.snapshot_state().chain_table.chains[&ChainId(1)].last_serving,
        vec![TargetId(1), TargetId(2)],
        "0->1 read_only_degraded recovery must preserve last_serving for co-survivor T2"
    );

    // A-P0-1: Fast restart (`boot_instance_id` changed BEFORE fencing) on a writable 3-replica
    // chain MUST narrow `last_serving` to the remaining writable `[T1, T2]`!
    let fsm_fast = PlacementFsm::new(PlacementConfig::default());
    for i in 1..=3u32 {
        fsm_fast
            .apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(i, i as u16, 1)), 1_000)
            .unwrap();
    }
    fsm_fast
        .apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(3, 3, 2)), 2_000)
        .unwrap();
    assert_eq!(
        fsm_fast.snapshot_state().chain_table.chains[&ChainId(1)].members,
        vec![TargetId(1), TargetId(2)]
    );
    assert_eq!(
        fsm_fast.snapshot_state().chain_table.chains[&ChainId(1)].last_serving,
        vec![TargetId(1), TargetId(2)],
        "fast restart leaving writable chain must narrow last_serving to drop stale T3"
    );

    // 2. P0-2: Non-restarted `TransientSuspect` target recovers to `ProbationCatchUp` via heartbeat
    //    (`UpdateTargetCapacity` with same `boot_instance_id`), without requiring process restart!
    let fsm_hb = PlacementFsm::new(PlacementConfig::default());
    for i in 1..=3u32 {
        fsm_hb
            .apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(i, i as u16, 1)), 1_000)
            .unwrap();
    }
    fsm_hb
        .apply_cmd_for_test(
            PlacementCmd::FenceExpiredTargets {
                target_ids: vec![TargetId(2)],
            },
            2_000,
        )
        .unwrap();
    assert_eq!(
        fsm_hb.snapshot_state().chain_table.targets[&TargetId(2)].state,
        TargetState::TransientSuspect
    );
    fsm_hb
        .apply_cmd_for_test(
            PlacementCmd::UpdateTargetCapacity {
                target_id: TargetId(2),
                boot_instance_id: 1, // same boot_instance_id (network partition healed!)
                free_bytes: 900_000,
                total_bytes: 1_000_000,
            },
            3_000,
        )
        .unwrap();
    assert_eq!(
        fsm_hb.snapshot_state().chain_table.targets[&TargetId(2)].state,
        TargetState::ProbationCatchUp
    );

    // 3. P1-3: Correlated rack bounce retroactively refunds penalties on ALL targets in that rack!
    let fsm_rack = PlacementFsm::new(PlacementConfig::default());
    for i in 1..=3u32 {
        // All 3 targets share RackId(10)!
        fsm_rack
            .apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(i, 10, 1)), 1_000)
            .unwrap();
    }
    for bounce in 2..=3u64 {
        let base = bounce * 10_000;
        for i in 1..=3u32 {
            fsm_rack
                .apply_cmd_for_test(
                    PlacementCmd::RegisterTarget(reg_req(i, 10, bounce)),
                    base + u64::from(i) * 100,
                )
                .unwrap();
        }
    }
    let st_rack = fsm_rack.snapshot_state();
    for i in 1..=3u32 {
        let rec = &st_rack.fault.flap[&i];
        assert_eq!(
            rec.penalty, 0,
            "target T{i} in correlated rack bounce must have penalty retroactively refunded to 0"
        );
        assert!(!rec.suppressed);
    }
}

#[tokio::test]
async fn worker_stall_withholds_lease_and_cas_override_rejects_conflict() {
    let kv = Arc::new(MemoryEngine::new());
    let cfg = MetaServerConfig {
        node_id: 1,
        bind_addr: "127.0.0.1:0".into(),
        placement: PlacementConfig {
            replication_factor: 1,
            ..PlacementConfig::default()
        },
        election_timeout_min_ms: 80,
        election_timeout_max_ms: 160,
        heartbeat_interval_ms: 30,
        ..MetaServerConfig::default()
    };
    let srv = MetaServer::start(cfg, kv).await.unwrap();
    let mut members = BTreeMap::new();
    members.insert(1, srv.endpoint().clone());
    srv.initialize_cluster(members).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while srv.placement().raft().metrics().borrow().current_leader != Some(1)
        || srv.namespace().raft().metrics().borrow().current_leader != Some(1)
    {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    srv.namespace().bootstrap_root().await.unwrap();
    srv.placement()
        .register_target(reg_req(1, 1, 1))
        .await
        .unwrap();

    // 1. Pinned worker progress ticket stall detection (`worker_stall_max_heartbeats = 3`).
    // First heartbeat records `[10, 20]`, next 2 repeat (stalled_count = 1, 2), 4th hits 3 -> TargetLeaseExpired!
    for seq in 1..=3u64 {
        srv.placement()
            .target_heartbeat(TargetHeartbeatReq {
                target_id: TargetId(1),
                boot_instance_id: 1,
                heartbeat_seq: seq,
                free_bytes: 8_000_000_000,
                total_bytes: 10_000_000_000,
                worker_progress_tickets: vec![10, 20],
            })
            .await
            .unwrap();
    }
    let stall_err = srv
        .placement()
        .target_heartbeat(TargetHeartbeatReq {
            target_id: TargetId(1),
            boot_instance_id: 1,
            heartbeat_seq: 4,
            free_bytes: 8_000_000_000,
            total_bytes: 10_000_000_000,
            worker_progress_tickets: vec![10, 20],
        })
        .await
        .expect_err("stalled worker tickets must withhold lease renewal");
    assert!(matches!(stall_err, ZulufsError::TargetLeaseExpired { .. }));

    // A-P1-2: Even after sweeping/fencing, another heartbeat with the SAME deadlocked
    // `(boot_instance_id, tickets)` must STILL be rejected (zero infinite oscillation)!
    let _ = srv.placement().sweep_expired_targets_once().await;
    let still_stalled = srv
        .placement()
        .target_heartbeat(TargetHeartbeatReq {
            target_id: TargetId(1),
            boot_instance_id: 1,
            heartbeat_seq: 99,
            free_bytes: 900_000,
            total_bytes: 1_000_000,
            worker_progress_tickets: vec![10, 20],
        })
        .await
        .expect_err("deadlocked worker must stay fenced after sweep without oscillating");
    assert!(matches!(
        still_stalled,
        ZulufsError::TargetLeaseExpired { .. }
    ));

    // 2. CAS `NsRecordChunkStripeOverride` rejects concurrent loser with `ChunkRedirectedRefreshMeta`.
    srv.placement()
        .register_target(reg_req(10, 10, 1))
        .await
        .unwrap();
    let f = srv
        .namespace()
        .create(CreateReq {
            parent: InodeId::ROOT,
            name: "cas.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap();
    let cid = ChunkId::new(f.attr.inode_id, 0);
    srv.namespace()
        .reserve_chunks_v2(zulufs_common::ReserveChunksV2Req {
            inode_id: f.attr.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4096),
        })
        .await
        .unwrap();
    srv.namespace()
        .authorize_chunk_redirect(zulufs_common::AuthorizeChunkRedirectReq {
            chunk_id: cid,
            old_chain_id: ChainId(1),
            new_chain_id: ChainId(2),
            observed_truncate_seq: 0,
            min_write_end: Some(4096),
        })
        .await
        .unwrap();
    // Writer 1 wins: C1 -> C2.
    srv.namespace()
        .record_chunk_stripe_override(RecordChunkStripeOverrideReq {
            chunk_id: cid,
            old_chain_id: Some(ChainId(1)),
            new_chain_id: ChainId(2),
            observed_truncate_seq: Some(0),
        })
        .await
        .unwrap();
    // Writer 2 (stale old_chain_id = C1 trying to move to C3) MUST get ChunkRedirectedRefreshMeta(Some(C2))!
    let cas_err = srv
        .namespace()
        .record_chunk_stripe_override(RecordChunkStripeOverrideReq {
            chunk_id: cid,
            old_chain_id: Some(ChainId(1)),
            new_chain_id: ChainId(3),
            observed_truncate_seq: Some(0),
        })
        .await
        .expect_err("conflicting CAS override must be rejected");
    assert!(matches!(
        cas_err,
        ZulufsError::ChunkRedirectedRefreshMeta {
            new_chain_id: Some(ChainId(2)),
            ..
        }
    ));

    // A-P1-4: Single deadlocked worker thread `[10, 21] -> [10, 22] -> [10, 23]` MUST still
    // be fenced even while sibling worker 1 keeps advancing!
    srv.placement()
        .register_target(reg_req(2, 2, 1))
        .await
        .unwrap();
    for (seq, sibling_ticket) in [(1u64, 20u64), (2, 21), (3, 22)] {
        srv.placement()
            .target_heartbeat(TargetHeartbeatReq {
                target_id: TargetId(2),
                boot_instance_id: 1,
                heartbeat_seq: seq,
                free_bytes: 8_000_000_000,
                total_bytes: 10_000_000_000,
                worker_progress_tickets: vec![10, sibling_ticket],
            })
            .await
            .unwrap();
    }
    let single_worker_stall = srv
        .placement()
        .target_heartbeat(TargetHeartbeatReq {
            target_id: TargetId(2),
            boot_instance_id: 1,
            heartbeat_seq: 4,
            free_bytes: 8_000_000_000,
            total_bytes: 10_000_000_000,
            worker_progress_tickets: vec![10, 23],
        })
        .await
        .expect_err("single deadlocked worker thread must not be masked by advancing sibling");
    assert!(matches!(
        single_worker_stall,
        ZulufsError::TargetLeaseExpired { .. }
    ));

    // A-P0-1: `1 -> 0` outage clears attached `tail_learner`, and `0`-active chain rejects both
    // `CompleteProbation` and `PromoteTailLearner` so a stale learner never becomes Head!
    let fsm_zero = PlacementFsm::new(PlacementConfig::default());
    for i in 1..=3u32 {
        fsm_zero
            .apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(i, i as u16, 1)), 1_000)
            .unwrap();
    }
    fsm_zero
        .apply_cmd_for_test(
            PlacementCmd::FenceExpiredTargets {
                target_ids: vec![TargetId(3), TargetId(2)],
            },
            2_000,
        )
        .unwrap();
    fsm_zero
        .apply_cmd_for_test(PlacementCmd::RegisterTarget(reg_req(2, 2, 2)), 3_000)
        .unwrap();
    let cp_raw = fsm_zero
        .apply_cmd_for_test(
            PlacementCmd::CompleteProbation(CompleteProbationReq {
                target_id: TargetId(2),
                chain_id: ChainId(1),
                residual_delta_bytes: 0,
            }),
            4_000,
        )
        .unwrap();
    let cp_resp: CompleteProbationResp = zulufs_common::decode_compact(&cp_raw).unwrap();
    assert!(cp_resp.attached);
    assert_eq!(
        fsm_zero.snapshot_state().chain_table.chains[&ChainId(1)].tail_learner,
        Some(TargetId(2))
    );
    // Now fence T1 (`1 -> 0` outage): `tail_learner` MUST be cleared and promotion rejected!
    fsm_zero
        .apply_cmd_for_test(
            PlacementCmd::FenceExpiredTargets {
                target_ids: vec![TargetId(1)],
            },
            5_000,
        )
        .unwrap();
    let c1_zero = &fsm_zero.snapshot_state().chain_table.chains[&ChainId(1)];
    assert!(c1_zero.members.is_empty());
    assert_eq!(c1_zero.tail_learner, None);
    let cp_zero = fsm_zero.apply_cmd_for_test(
        PlacementCmd::CompleteProbation(CompleteProbationReq {
            target_id: TargetId(2),
            chain_id: ChainId(1),
            residual_delta_bytes: 0,
        }),
        6_000,
    );
    assert!(
        cp_zero.is_err(),
        "CompleteProbation on 0-active chain must be rejected"
    );
    let prom_zero = fsm_zero.apply_cmd_for_test(
        PlacementCmd::PromoteTailLearner(PromoteTailLearnerReq {
            chain_id: ChainId(1),
            replace_member: TargetId(2),
            expected_chain_epoch: None,
        }),
        7_000,
    );
    assert!(
        prom_zero.is_err(),
        "PromoteTailLearner on 0-active chain must be rejected"
    );

    srv.shutdown().await;
}
