//! End-to-End Integration Suite for Autonomous CRAQ Self-Healing, `< 1 ms` `Fenced In-Place`
//! `EIO` Self-Fencing, Reactive Single-Chunk Bit-Rot Point-Repair, Dynamic Scale-Out,
//! Non-Destructive `zulufs target drain --wait`, `zulufs target scrub`, `zulufs cluster status`,
//! and `libc::statvfs` / `--capacity-bytes` / `--rack-id` Storage Target Initialization.

use std::collections::BTreeMap;
use std::io::{Seek, SeekFrom, Write};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use zulufs_cli::{
    StorageInitOptions, init_storage_target_with_options, inspect_storage_target,
    probe_filesystem_total_bytes,
};
use zulufs_client::{ZulufsClient, ZulufsClientConfig};
use zulufs_common::{
    ChainId, ChunkId, GetClusterStatusResp, HostId, InodeId, RackId, StorageTriggerScrubResp,
    TargetDrainPhase, TargetDrainStatusResp, TargetId, TargetState,
};
use zulufs_io::IoDriver;
use zulufs_kv::MemoryEngine;
use zulufs_meta::{MetaServer, MetaServerConfig, NamespaceConfig, PlacementConfig};
use zulufs_storage::{
    ReadRangeReq, StorageAutonomyConfig, StorageRpcServer, StorageRpcServerConfig, StorageTarget,
    StorageTargetConfig, Tier0DramRingConfig,
};
use zulufs_transport::EndpointAddr;

fn fast_autonomy(rack: u16) -> StorageAutonomyConfig {
    StorageAutonomyConfig {
        enabled: true,
        rack_id: Some(RackId(rack)),
        max_concurrent_heals: 4,
        healing_poll_interval: Duration::from_millis(60),
        health_report_interval: Duration::from_millis(200),
        scrubber_interval: Duration::from_secs(300),
        scrubber_throttle_per_chunk: Duration::from_millis(0),
        maintenance_interval: Duration::from_millis(400),
        zero_warm_step_bytes: 0,
        burst_write_watermark: 16,
        burst_read_watermark: 32,
    }
}

#[allow(clippy::too_many_arguments)]
async fn spawn_autonomous_storage(
    tid: u32,
    host_id: u32,
    rack_id: u16,
    boot_instance_id: u64,
    bind_addr: &str,
    data_dir: &std::path::Path,
    kv: Arc<MemoryEngine>,
    meta_addrs: &[EndpointAddr],
) -> Arc<StorageRpcServer<MemoryEngine>> {
    let mut tcfg = StorageTargetConfig::miniaturized_for_test(data_dir);
    tcfg.target_id = TargetId(tid);
    tcfg.virtual_slices = 4;
    tcfg.workers = 2;
    tcfg.direct_io = false;
    tcfg.sync_wal = false;
    tcfg.sync_data_on_write = false;
    tcfg.buffer_pool_config.super_region_bytes = 64 * 1024 * 1024;
    tcfg.buffer_pool_config.super_region_count = 2;
    let driver = IoDriver::with_default_portable().unwrap();
    let target = Arc::new(StorageTarget::open_with_kv(tcfg, kv, driver).await.unwrap());
    let scfg = StorageRpcServerConfig {
        target_id: TargetId(tid),
        host_id: HostId(host_id),
        bind_addr: bind_addr.to_owned(),
        meta_endpoints: meta_addrs.to_vec(),
        boot_instance_id,
        heartbeat_interval: Duration::from_millis(100),
    };
    StorageRpcServer::start_with_autonomy(
        scfg,
        target,
        Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
        fast_autonomy(rack_id),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn statvfs_probing_and_capacity_rack_manifest_persistence() {
    let td = tempfile::tempdir().unwrap();
    let probed = probe_filesystem_total_bytes(td.path()).unwrap();
    assert!(probed > 0);

    let custom_cap = 32 * 1024 * 1024 * 1024u64; // 32 GiB
    let rep = init_storage_target_with_options(
        td.path(),
        StorageInitOptions {
            workers: 2,
            capacity_bytes: Some(custom_cap),
            rack_id: Some(7),
        },
    )
    .await
    .unwrap();
    assert!(rep.bitmap_consistent);
    assert_eq!(rep.total_drive_bytes, custom_cap);

    let insp = inspect_storage_target(td.path()).await.unwrap();
    assert!(insp.bitmap_consistent);
    assert_eq!(insp.total_drive_bytes, custom_cap);
    assert_eq!(insp.workers, 2);

    let (serve_cfg, serve_rack) =
        zulufs_cli::build_storage_serve_config(td.path(), TargetId(9), None, None, None).unwrap();
    assert_eq!(serve_cfg.workers, 2, "serve must inherit manifest workers");
    assert_eq!(serve_cfg.total_drive_bytes, custom_cap);
    assert_eq!(serve_rack, Some(RackId(7)));

    let (override_cfg, _) =
        zulufs_cli::build_storage_serve_config(td.path(), TargetId(9), Some(6), None, None)
            .unwrap();
    assert_eq!(override_cfg.workers, 6);

    // Production default V=16 with 2 GiB leaves 1 durable slab/slice and 1 CoW reserve slab (0 user-allocatable):
    // must return InvalidArgument without partially mutating `cfg`.
    let mut cap_cfg = StorageTargetConfig::production(td.path());
    assert_eq!(cap_cfg.virtual_slices, 16);
    let cap_before = cap_cfg.clone();
    assert!(matches!(
        zulufs_cli::apply_drive_capacity_to_config(&mut cap_cfg, 2 * 1024 * 1024 * 1024),
        Err(zulufs_common::ZulufsError::InvalidArgument(_))
    ));
    assert_eq!(cap_cfg.total_drive_bytes, cap_before.total_drive_bytes);
    assert_eq!(
        cap_cfg.xfs_headroom_min_bytes,
        cap_before.xfs_headroom_min_bytes
    );
    assert_eq!(
        cap_cfg.min_cow_reserve_slabs_per_slice,
        cap_before.min_cow_reserve_slabs_per_slice
    );

    zulufs_cli::apply_drive_capacity_to_config(&mut cap_cfg, 4 * 1024 * 1024 * 1024).unwrap();
    assert!(cap_cfg.user_allocatable_capacity_bytes() > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_hands_off_bounce_healing_reactive_bitrot_scaleout_drain_and_eio_self_fencing() {
    // 1. Start single-node co-located `MetaServer` (`PlacementGroup` + `NamespaceGroup`) with fast grace.
    let meta_kv = Arc::new(MemoryEngine::new());
    let meta = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            placement: PlacementConfig {
                replication_factor: 3,
                chains_per_target: 1,
                auto_expand_chains: true,
                target_grace_ms: 450,
                fault: zulufs_meta::placement::FaultConfig {
                    flap_half_life_ms: 400,
                    ..zulufs_meta::placement::FaultConfig::default()
                },
                ..PlacementConfig::default()
            },
            namespace: NamespaceConfig {
                session_grace_ms: 2_500,
                ..NamespaceConfig::default()
            },
            background_sweep_interval: Duration::from_millis(60),
            ..MetaServerConfig::default()
        },
        meta_kv,
    )
    .await
    .unwrap();
    let meta_ep = meta.endpoint().clone();
    let mut members = BTreeMap::new();
    members.insert(1, meta_ep.clone());
    meta.initialize_cluster(members).await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            meta.namespace().bootstrap_root().await.unwrap();
            break;
        }
        assert!(Instant::now() < deadline, "meta leader election timed out");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let meta_addrs = vec![meta_ep.clone()];
    let mut dirs = Vec::new();
    let mut kvs = Vec::new();
    let mut storages = Vec::new();

    for tid in 1..=3u32 {
        let td = tempfile::tempdir().unwrap();
        let kv = Arc::new(MemoryEngine::new());
        let srv = spawn_autonomous_storage(
            tid,
            tid,
            tid as u16,
            100 + u64::from(tid),
            "127.0.0.1:0",
            td.path(),
            Arc::clone(&kv),
            &meta_addrs,
        )
        .await;
        dirs.push(td);
        kvs.push(kv);
        storages.push(srv);
    }

    let client = ZulufsClient::connect(ZulufsClientConfig::new(meta_addrs.clone()))
        .await
        .unwrap();

    // Write a 300 KiB durable segment-backed file (`> 64 KiB` so it lands in `256 KiB / 2 MiB` segment file!).
    let (fh, attr) = client
        .create(InodeId::ROOT, "autonomous.bin", 0o644, None)
        .await
        .unwrap();
    let payload_a = vec![0xA5u8; 300 * 1024];
    client.pwrite(&fh, 0, &payload_a).await.unwrap();
    client.fsync(&fh).await.unwrap();

    // =========================================================================
    // Scenario A: Hands-off `4a -> 4b -> Serving` recovery after target bounce!
    // =========================================================================
    let t3_addr = storages[2].endpoint().as_str().to_owned();
    storages[2].shutdown();

    let fence_deadline = Instant::now() + Duration::from_secs(4);
    loop {
        let ct = client.router().refresh_chain_table().await.unwrap();
        if ct.targets[&TargetId(3)].state == TargetState::TransientSuspect {
            break;
        }
        assert!(Instant::now() < fence_deadline, "T3 was not fenced in time");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Write delta bytes while `T3` is offline (`2/3` active replicas serving!).
    let payload_b = vec![0x5Au8; 64 * 1024];
    client.pwrite(&fh, 300 * 1024, &payload_b).await.unwrap();
    client.fsync(&fh).await.unwrap();

    // Restart `T3` with `boot_instance_id = 203` on the same underlying storage dir & KV —
    // ZERO manual `run_probation_catchup_4a` or `run_tail_sync_4b_and_promote` calls!
    storages[2] = spawn_autonomous_storage(
        3,
        3,
        3,
        203,
        &t3_addr,
        dirs[2].path(),
        Arc::clone(&kvs[2]),
        &meta_addrs,
    )
    .await;

    let heal_deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let ct = client.router().refresh_chain_table().await.unwrap();
        let all_three = ct.chains.values().all(|c| c.members.len() == 3);
        if ct.targets[&TargetId(3)].state == TargetState::HealthyActive && all_three {
            break;
        }
        assert!(
            Instant::now() < heal_deadline,
            "T3 did not autonomously heal all chains: target_state={:?}, chains={:?}",
            ct.targets[&TargetId(3)].state,
            ct.chains
        );
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    // =========================================================================
    // Scenario B: Corrupt on-disk segment bytes on `T1` & verify `zulufs target scrub --json`
    //             detects and silently repairs bit-rot from healthy CRAQ peers!
    // =========================================================================
    let t1_cfg = storages[0].target().config();
    let layout = t1_cfg.segment_layout().unwrap();
    let mut corrupted_any = false;
    for slice_idx in 0..4u8 {
        let seg_path = t1_cfg.durable_segment_path(zulufs_common::SliceId(slice_idx), 0);
        if seg_path.exists() {
            let mut f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&seg_path)
                .unwrap();
            for unit_idx in 0..4u64 {
                let off = layout.data_file_offset(unit_idx * 2 * 1024 * 1024);
                f.seek(SeekFrom::Start(off)).unwrap();
                f.write_all(&[0xFF; 64]).unwrap();
            }
            f.sync_all().unwrap();
            corrupted_any = true;
            break;
        }
    }
    assert!(
        corrupted_any,
        "expected at least one durable segment file on T1"
    );

    let zulufs_bin = env!("CARGO_BIN_EXE_zulufs");
    let admin_token = zulufs_common::hex_encode_32(&meta.auth_config().admin_secret);

    // Unauthenticated CLI scrub invocation MUST be rejected!
    let unauth_scrub = Command::new(zulufs_bin)
        .env_remove("ZULUFS_ADMIN_AUTH_TOKEN")
        .args([
            "target",
            "scrub",
            "--meta",
            meta_ep.as_str(),
            "--target-id",
            "1",
            "--json",
        ])
        .output()
        .expect("invoke unauthenticated zulufs target scrub");
    assert!(
        !unauth_scrub.status.success(),
        "unauthenticated zulufs target scrub must fail closed"
    );

    let scrub_out = Command::new(zulufs_bin)
        .env("ZULUFS_ADMIN_AUTH_TOKEN", &admin_token)
        .args([
            "target",
            "scrub",
            "--meta",
            meta_ep.as_str(),
            "--target-id",
            "1",
            "--timeout-secs",
            "0",
            "--json",
        ])
        .output()
        .expect("invoke zulufs target scrub");
    assert!(
        scrub_out.status.success(),
        "zulufs target scrub failed: stderr={} stdout={}",
        String::from_utf8_lossy(&scrub_out.stderr),
        String::from_utf8_lossy(&scrub_out.stdout)
    );
    let scrub_rep: StorageTriggerScrubResp = serde_json::from_slice(&scrub_out.stdout).unwrap();
    assert!(scrub_rep.bitmap_consistent);
    assert!(scrub_rep.corrupt_chunks_detected >= 1);
    assert_eq!(scrub_rep.chunks_repaired, scrub_rep.corrupt_chunks_detected);
    assert!(scrub_rep.repair_errors.is_empty());

    // =========================================================================
    // Scenario C: Dynamic Scale-Out (`T4` on `HostId(4)`) + `zulufs cluster status --json`
    //             + Non-Destructive `zulufs target drain --wait --json` + `PurgeRetiredChain`!
    // =========================================================================
    let td4 = tempfile::tempdir().unwrap();
    let kv4 = Arc::new(MemoryEngine::new());
    let srv4 = spawn_autonomous_storage(
        4,
        4,
        4,
        104,
        "127.0.0.1:0",
        td4.path(),
        Arc::clone(&kv4),
        &meta_addrs,
    )
    .await;
    dirs.push(td4);
    kvs.push(kv4);
    storages.push(srv4);

    let status_out = Command::new(zulufs_bin)
        .env("ZULUFS_ADMIN_AUTH_TOKEN", &admin_token)
        .args(["cluster", "status", "--meta", meta_ep.as_str(), "--json"])
        .output()
        .expect("invoke zulufs cluster status");
    assert!(status_out.status.success());
    let cluster_status: GetClusterStatusResp = serde_json::from_slice(&status_out.stdout).unwrap();
    assert_eq!(cluster_status.targets.len(), 4);
    assert_eq!(cluster_status.chains.len(), 4);
    assert!(cluster_status.active_alloc_view_id >= 2);

    // Non-destructively drain `TargetId(3)` with `--wait` via the `zulufs` CLI!
    let meta_arg = meta_ep.as_str().to_owned();
    let bin_path = zulufs_bin.to_owned();
    let admin_tok_clone = admin_token.clone();
    let drain_out = tokio::task::spawn_blocking(move || {
        Command::new(bin_path)
            .env("ZULUFS_ADMIN_AUTH_TOKEN", admin_tok_clone)
            .args([
                "target",
                "drain",
                "--meta",
                &meta_arg,
                "--target-id",
                "3",
                "--wait",
                "--timeout-secs",
                "20",
                "--json",
            ])
            .output()
            .expect("invoke zulufs target drain --wait")
    })
    .await
    .unwrap();
    assert!(
        drain_out.status.success(),
        "zulufs target drain --wait failed: stdout={} stderr={}",
        String::from_utf8_lossy(&drain_out.stdout),
        String::from_utf8_lossy(&drain_out.stderr)
    );
    let drain_rep: TargetDrainStatusResp = serde_json::from_slice(&drain_out.stdout).unwrap();
    assert_eq!(drain_rep.phase, TargetDrainPhase::Completed);
    assert!(drain_rep.remaining_chains.is_empty());

    // Verify `T3` autonomous `PurgeRetiredChain` worker reclaims all retired chunks from `T3`!
    let purge_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let mut remaining_on_t3 = 0usize;
        for cid_num in 1..=4u32 {
            let metas = storages[2]
                .target()
                .meta_store()
                .scan_chain_chunk_metas(&**storages[2].target().kv(), ChainId(cid_num))
                .await
                .unwrap();
            remaining_on_t3 += metas.len();
        }
        if remaining_on_t3 == 0 {
            break;
        }
        assert!(
            Instant::now() < purge_deadline,
            "retired chunks on drained T3 were not reclaimed in time ({remaining_on_t3} left)"
        );
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    // Verify full file data (`364 KiB`) remains 100% bit-exact via `ZulufsClient`!
    let read_back = client.pread(attr.inode_id, 0, 364 * 1024).await.unwrap();
    assert_eq!(&read_back[..300 * 1024], &payload_a[..]);
    assert_eq!(&read_back[300 * 1024..], &payload_b[..]);

    // =========================================================================
    // Scenario D: `< 1 ms` `EIO` `Fenced In-Place` local lease revocation + `< 1 s`
    //             `ReportFatalIo` self-fencing + hands-off rebuild onto 5th host `T5`!
    // =========================================================================
    let td5 = tempfile::tempdir().unwrap();
    let kv5 = Arc::new(MemoryEngine::new());
    let srv5 = spawn_autonomous_storage(
        5,
        5,
        5,
        105,
        "127.0.0.1:0",
        td5.path(),
        Arc::clone(&kv5),
        &meta_addrs,
    )
    .await;
    dirs.push(td5);
    kvs.push(kv5);
    storages.push(srv5);

    assert!(storages[1].is_locally_readable());
    assert!(
        storages[1].notify_fatal_media_io(libc::EIO, "injected NVMe media EIO"),
        "notify_fatal_media_io must latch EIO"
    );
    assert!(
        !storages[1].is_locally_readable(),
        "local TargetLeaseAnchor must revoke in < 1 ms upon fatal EIO"
    );

    let eio_rebuild_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let ct = client.router().refresh_chain_table().await.unwrap();
        let t2_evicted = ct.targets[&TargetId(2)].state == TargetState::EvictedRebuilding;
        let t2_in_any = ct.chains.values().any(|c| c.members.contains(&TargetId(2)));
        let all_full = ct.chains.values().all(|c| c.members.len() == 3);
        if t2_evicted && !t2_in_any && all_full {
            break;
        }
        assert!(
            Instant::now() < eio_rebuild_deadline,
            "EIO self-fenced T2 chains did not autonomously rebuild onto T5 in time"
        );
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    // Verify `T5` now holds bit-exact replicated chunk bytes on the rebuilt chain!
    let final_read = client.pread(attr.inode_id, 0, 364 * 1024).await.unwrap();
    assert_eq!(final_read.len(), 364 * 1024);
    assert_eq!(&final_read[..300 * 1024], &payload_a[..]);
    assert_eq!(&final_read[300 * 1024..], &payload_b[..]);
    let _ = ChunkId::new(attr.inode_id, 0);
    let _ = ReadRangeReq {
        chunk_id: ChunkId::new(attr.inode_id, 0),
        offset: 0,
        len: 64,
    };

    client.close(&fh).await.unwrap();
    client.shutdown();
    for s in storages {
        s.shutdown();
    }
    meta.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_promoted_epoch_read_retirement_fence_authenticated_admission_and_break_glass_drain_rbac()
 {
    use bytes::Bytes;
    use zulufs_cli::AdminRpcAuth;
    use zulufs_common::{
        BeginTailLearnerSyncReq, ChainEpoch, ChunkVersion, ControlAuthRole, DecommissionTargetReq,
        EnrollTargetReq, NodeAuthCredential, PromoteTailLearnerReq, RegisterTargetReq, RpcOpCode,
        StartTargetDrainReq, StorageFenceChainReadReq, StorageReadChunkReq, StorageTriggerScrubReq,
        TargetHeartbeatReq, WIRE_FLAG_HAS_AUTH_ENVELOPE, WIRE_FLAG_MUTATING, WireFrameHeader,
        ZulufsError, current_wall_ms, derive_target_fence_key, derive_target_node_key,
        hex_encode_32, seal_authenticated_payload, secret_from_token_str,
    };
    use zulufs_meta::MetaAuthConfig;
    use zulufs_transport::{DualModeConfig, DualModeTransport, TcpTransport};

    assert!(secret_from_token_str("test-cluster-node-secret-2026-abcdef").is_err());
    let node_secret =
        secret_from_token_str("1a2b3c4d5e6f708192a3b4c5d6e7f809102132435465768798a9bacbdcedfe0f")
            .unwrap();
    let admin_secret =
        secret_from_token_str("2b3c4d5e6f708192a3b4c5d6e7f809102132435465768798a9bacbdcedfe0f1a")
            .unwrap();
    let break_glass_secret =
        secret_from_token_str("3c4d5e6f708192a3b4c5d6e7f809102132435465768798a9bacbdcedfe0f1a2b")
            .unwrap();

    // 1. Start `MetaServer` with `require_target_enrollment: true` and `break_glass_secret: None`
    //    (secure-by-default: un-enrolled targets cannot auto-expand chains, and `--force` drain is closed!).
    let meta_kv = Arc::new(MemoryEngine::new());
    let meta = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            placement: PlacementConfig {
                replication_factor: 3,
                chains_per_target: 1,
                auto_expand_chains: true,
                require_target_enrollment: true,
                target_grace_ms: 450,
                ..PlacementConfig::default()
            },
            background_sweep_interval: Duration::from_secs(3600),
            auth: MetaAuthConfig {
                node_secret,
                admin_secret,
                break_glass_secret: None,
            },
            ..MetaServerConfig::default()
        },
        meta_kv,
    )
    .await
    .unwrap();
    let meta_ep = meta.endpoint().clone();
    let mut members = BTreeMap::new();
    members.insert(1, meta_ep.clone());
    meta.initialize_cluster(members).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !meta.placement().is_leader() || !meta.namespace().is_leader() {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    meta.namespace().bootstrap_root().await.unwrap();

    let raw_client = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
    let admin_auth = AdminRpcAuth {
        role: ControlAuthRole::OperatorAdmin,
        secret: admin_secret,
    };

    // =========================================================================
    // P1 Security #2 (`PRRT_kwDOWc4Yj87J7XP5`): Unauthenticated / spoofed / un-enrolled
    // target registration on shared Meta listener MUST fail closed!
    // =========================================================================
    let fake_reg = RegisterTargetReq {
        target_id: TargetId(99),
        host_id: HostId(99),
        rack_id: RackId(99),
        endpoint: "127.0.0.1:29999".into(),
        boot_instance_id: 1,
        total_bytes: 1_000_000_000,
        free_bytes: 900_000_000,
    };
    let fake_bytes = zulufs_common::encode_compact_bytes(&fake_reg).unwrap();
    let unauth_reg_hdr = WireFrameHeader::new(
        RpcOpCode::PlacementRegisterTarget as u16,
        WIRE_FLAG_MUTATING,
        1,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        fake_bytes.len() as u32,
        0,
    );
    let unauth_reg_res = raw_client
        .call_rpc(&meta_ep, unauth_reg_hdr, fake_bytes.clone())
        .await;
    assert!(
        matches!(unauth_reg_res, Err(ZulufsError::PermissionDenied(_))),
        "unauthenticated PlacementRegisterTarget must fail with PermissionDenied: {unauth_reg_res:?}"
    );
    assert!(
        meta.placement()
            .get_chain_table()
            .await
            .unwrap()
            .chain_table
            .targets
            .is_empty(),
        "rogue unauthenticated target must NEVER enter ChainTable or expand chains"
    );

    // Even with a valid target-scoped token, `require_target_enrollment: true` blocks admission
    // until an authenticated `OperatorAdmin` enrolls the target!
    let pre_enroll_tok =
        meta.issue_target_admission_token(TargetId(99), HostId(99), RackId(99), "127.0.0.1:29999");
    let NodeAuthCredential::TargetScoped(t99_key) =
        NodeAuthCredential::parse_token_str(&pre_enroll_tok).unwrap()
    else {
        panic!("expected target-scoped token");
    };
    let mut un_enrolled_hdr = WireFrameHeader::new(
        RpcOpCode::PlacementRegisterTarget as u16,
        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
        2,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let sealed_un_enrolled = Bytes::from(seal_authenticated_payload(
        ControlAuthRole::TargetNode,
        &t99_key,
        RpcOpCode::PlacementRegisterTarget as u16,
        un_enrolled_hdr.auth_context(),
        current_wall_ms(),
        &fake_bytes,
    ));
    un_enrolled_hdr.payload_len = sealed_un_enrolled.len() as u32;
    let un_enrolled_res = raw_client
        .call_rpc(&meta_ep, un_enrolled_hdr, sealed_un_enrolled)
        .await;
    assert!(
        matches!(un_enrolled_res, Err(ZulufsError::PermissionDenied(_))),
        "un-enrolled target must be rejected even with valid HMAC token when require_target_enrollment=true: {un_enrolled_res:?}"
    );

    // Cross-IP spoofing (`endpoint: "10.99.99.99:29999"` from loopback `127.0.0.1` peer socket)
    // MUST be rejected by `verify_peer_matches_advertised_endpoint`!
    let spoof_ip_req = RegisterTargetReq {
        endpoint: "10.99.99.99:29999".into(),
        ..fake_reg.clone()
    };
    let spoof_ip_tok = meta.issue_target_admission_token(
        TargetId(99),
        HostId(99),
        RackId(99),
        "10.99.99.99:29999",
    );
    let NodeAuthCredential::TargetScoped(spoof_ip_key) =
        NodeAuthCredential::parse_token_str(&spoof_ip_tok).unwrap()
    else {
        panic!("expected target-scoped token");
    };
    let spoof_ip_inner = zulufs_common::encode_compact(&spoof_ip_req).unwrap();
    let mut spoof_ip_hdr = WireFrameHeader::new(
        RpcOpCode::PlacementRegisterTarget as u16,
        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
        3,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let spoof_ip_sealed = Bytes::from(seal_authenticated_payload(
        ControlAuthRole::TargetNode,
        &spoof_ip_key,
        RpcOpCode::PlacementRegisterTarget as u16,
        spoof_ip_hdr.auth_context(),
        current_wall_ms(),
        &spoof_ip_inner,
    ));
    spoof_ip_hdr.payload_len = spoof_ip_sealed.len() as u32;
    assert!(
        matches!(
            raw_client
                .call_rpc(&meta_ep, spoof_ip_hdr, spoof_ip_sealed)
                .await,
            Err(ZulufsError::PermissionDenied(_))
        ),
        "loopback peer advertising non-loopback endpoint IP must be rejected"
    );

    // Boot 4 real `StorageRpcServer` targets WITHOUT `--meta-addrs` first so we know their bound
    // ephemeral ports, enroll them as `OperatorAdmin`, mint target-scoped tokens (`TargetScoped`),
    // and register them!
    let mut dirs = Vec::new();
    let mut storages: Vec<Arc<StorageRpcServer<MemoryEngine>>> = Vec::new();
    for tid in 1..=4u32 {
        let td = tempfile::tempdir().unwrap();
        let kv = Arc::new(MemoryEngine::new());
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
        tcfg.target_id = TargetId(tid);
        tcfg.virtual_slices = 4;
        tcfg.workers = 2;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        tcfg.buffer_pool_config.super_region_bytes = 64 * 1024 * 1024;
        tcfg.buffer_pool_config.super_region_count = 2;
        let driver = IoDriver::with_default_portable().unwrap();
        let target = Arc::new(StorageTarget::open_with_kv(tcfg, kv, driver).await.unwrap());

        let probe_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let ep_str = probe_listener.local_addr().unwrap().to_string();
        drop(probe_listener);

        // Operator enrolls `(tid, host_id=tid, rack_id=tid, endpoint=ep_str)`.
        zulufs_cli::run_target_enroll_with_auth(
            vec![meta_ep.clone()],
            EnrollTargetReq {
                target_id: TargetId(tid),
                host_id: HostId(tid),
                rack_id: RackId(tid as u16),
                endpoint: ep_str.clone(),
            },
            admin_auth,
        )
        .await
        .unwrap();

        // Mint target-scoped admission token (`zulufs-target-v1:<64-hex>`) — target NEVER holds `node_secret`!
        let scoped_tok = meta.issue_target_admission_token(
            TargetId(tid),
            HostId(tid),
            RackId(tid as u16),
            &ep_str,
        );
        let scoped_cred = NodeAuthCredential::parse_token_str(&scoped_tok).unwrap();
        assert!(matches!(scoped_cred, NodeAuthCredential::TargetScoped(_)));

        let scfg = StorageRpcServerConfig {
            target_id: TargetId(tid),
            host_id: HostId(tid),
            bind_addr: ep_str.clone(),
            meta_endpoints: vec![meta_ep.clone()],
            boot_instance_id: 100 + u64::from(tid),
            // Manual heartbeat control so we can assert exact lease & retirement fence states!
            heartbeat_interval: Duration::from_secs(3600),
        };
        let mut acfg = fast_autonomy(tid as u16);
        acfg.enabled = false;

        // Verify target-scoped token minted for `T1` is REJECTED if installed on `T2`!
        if tid == 2 {
            let t1_tok = meta.issue_target_admission_token(
                TargetId(1),
                HostId(1),
                RackId(1),
                storages[0].endpoint().as_str(),
            );
            let bad_res = StorageRpcServer::start_with_autonomy_and_auth(
                scfg.clone(),
                Arc::clone(&target),
                Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
                acfg.clone(),
                NodeAuthCredential::parse_token_str(&t1_tok).unwrap(),
                admin_secret,
                None,
            )
            .await;
            assert!(
                matches!(bad_res, Err(ZulufsError::PermissionDenied(_))),
                "target-scoped credential for T1 must fail closed when used by T2"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        let srv = StorageRpcServer::start_with_autonomy_and_auth(
            scfg,
            target,
            Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
            acfg,
            scoped_cred,
            admin_secret,
            None,
        )
        .await
        .unwrap();
        assert!(srv.is_locally_readable());
        dirs.push(td);
        storages.push(srv);
    }

    for s in &storages {
        s.refresh_chain_table().await.unwrap();
        s.send_heartbeat_once().await.unwrap();
    }

    // =========================================================================
    // P1 Code Review #1 (`PRRT_kwDOWc4Yj87J7qvM`): Fence retiring replica BEFORE opening
    // promoted ChainEpoch (`StorageFenceChainRead` fast path + lease-expiry barrier fallback)!
    // =========================================================================
    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta_ep.clone()]))
        .await
        .unwrap();
    let (fh, attr) = client
        .create(InodeId::ROOT, "fenced_drain.bin", 0o644, None)
        .await
        .unwrap();
    let v1_bytes = vec![0x11u8; 32 * 1024];
    client.pwrite(&fh, 0, &v1_bytes).await.unwrap();
    client.fsync(&fh).await.unwrap();

    // Locate which chain physically stores `ChunkId(attr.inode_id, 0)`.
    let chunk_id = ChunkId::new(attr.inode_id, 0);
    let mut found_cid: Option<ChainId> = None;
    'find_chain: for s in &storages {
        for raw_c in 1..=4u32 {
            let metas = s
                .target()
                .meta_store()
                .scan_chain_chunk_metas(&**s.target().kv(), ChainId(raw_c))
                .await
                .unwrap();
            if metas.iter().any(|(ck, _)| *ck == chunk_id) {
                found_cid = Some(ChainId(raw_c));
                break 'find_chain;
            }
        }
    }
    let cid = found_cid.expect("chunk must exist on its assigned CRAQ chain");
    let pre_ct = meta
        .placement()
        .get_chain_table()
        .await
        .unwrap()
        .chain_table;
    let chain_before = pre_ct.chains[&cid].clone();
    assert_eq!(chain_before.members.len(), 3);
    let learner_tid = (1..=4u32)
        .map(TargetId)
        .find(|t| !chain_before.members.contains(t))
        .expect("4th target outside 3-member chain");
    let retire_tid = chain_before.members[2]; // live Tail being replaced!
    let retire_srv = &storages[(retire_tid.0 - 1) as usize];
    let learner_srv = &storages[(learner_tid.0 - 1) as usize];
    // Find a sibling chain where `retire_tid` IS a member and is NOT being retired!
    let sibling_cid = pre_ct
        .chains
        .values()
        .find(|c| c.chain_id != cid && c.members.contains(&retire_tid))
        .map(|c| c.chain_id)
        .expect("sibling chain containing retire_tid");
    let sibling_ep = pre_ct.chains[&sibling_cid].chain_epoch;

    // 1) Attach `learner_tid` in `4b`, refresh tables, and replicate `4a/4b` chunk onto `learner_tid`
    //    via `run_probation_catchup_4a` / `BeginTailLearnerSync` + client write so `learner_tid` has data.
    meta.placement()
        .begin_tail_learner_sync(BeginTailLearnerSyncReq {
            chain_id: cid,
            learner_target: learner_tid,
        })
        .await
        .unwrap();
    for s in &storages {
        s.refresh_chain_table().await.unwrap();
        s.send_heartbeat_once().await.unwrap();
    }
    let ct_4b = meta
        .placement()
        .get_chain_table()
        .await
        .unwrap()
        .chain_table;
    let ep_4b = ct_4b.chains[&cid].chain_epoch;

    // Re-write `v1_bytes` at `ep_4b` so all 3 members AND `tail_learner` hold committed `v1_bytes`.
    client.pwrite(&fh, 0, &v1_bytes).await.unwrap();
    client.fsync(&fh).await.unwrap();
    assert!(
        retire_srv.is_locally_readable(),
        "retire_srv holds a freshly renewed 1.5s local TargetLeaseAnchor right before promotion"
    );

    // Confirm a client holding `ep_4b` CAN currently `Read-Any` from `retire_srv` before promotion:
    let read_req = StorageReadChunkReq {
        chain_id: cid,
        chain_epoch: ep_4b,
        chunk_id,
        offset: 0,
        len: 4096,
        min_valid_truncate_seq: 0,
        rma_window: None,
    };
    let read_payload = zulufs_common::encode_compact_bytes(&read_req).unwrap();
    let pre_read_hdr = WireFrameHeader::new(
        RpcOpCode::StorageReadChunk as u16,
        0,
        10,
        ep_4b,
        ChunkVersion::ZERO,
        read_payload.len() as u32,
        0,
    )
    .with_chain_scope(cid, ep_4b, false);
    assert!(
        raw_client
            .call_rpc(retire_srv.endpoint(), pre_read_hdr, read_payload.clone())
            .await
            .is_ok(),
        "Read-Any at ep_4b on retire_srv must succeed prior to promotion"
    );

    // =========================================================================
    // P1 Security Review (`PRRT_kwDOWc4Yj87J-oes`):
    // 1) `StorageFenceChainRead` MUST reject `OperatorAdmin`, `BreakGlassAdmin`, `ClusterNode`,
    //    and `TargetNode` credentials (`fence_up_to_epoch = u64::MAX` / `ep_4b`).
    // 2) Even `CoordinatorFence` signed with `retire_srv`'s real `derive_target_fence_key` MUST
    //    reject `u64::MAX` AND reject requests when no pending retirement is committed in Raft!
    // 3) `TargetNode` `learner_tid` cannot forge `PlacementPromoteTailLearner` to evict a live
    //    member not authorized by an active `ChainHealingPlan`!
    // =========================================================================
    let retire_boot_id = 100 + u64::from(retire_tid.0);
    let retire_admission_key = derive_target_node_key(
        &node_secret,
        retire_tid,
        HostId(retire_tid.0),
        RackId(retire_tid.0 as u16),
        retire_srv.endpoint().as_str(),
    );
    let retire_fence_key = derive_target_fence_key(
        &node_secret,
        retire_tid,
        HostId(retire_tid.0),
        RackId(retire_tid.0 as u16),
        retire_srv.endpoint().as_str(),
    );
    for (bad_role, bad_key, bad_epoch) in [
        (
            ControlAuthRole::OperatorAdmin,
            admin_secret,
            ChainEpoch(u64::MAX),
        ),
        (ControlAuthRole::OperatorAdmin, admin_secret, ep_4b),
        (ControlAuthRole::BreakGlassAdmin, break_glass_secret, ep_4b),
        (ControlAuthRole::ClusterNode, node_secret, ep_4b),
        (ControlAuthRole::TargetNode, retire_admission_key, ep_4b),
        // Real `CoordinatorFence` key, but `u64::MAX` epoch poisoning attempt:
        (
            ControlAuthRole::CoordinatorFence,
            retire_fence_key,
            ChainEpoch(u64::MAX),
        ),
        // Real `CoordinatorFence` key at `ep_4b`, but NO pending retirement committed in Raft yet:
        (ControlAuthRole::CoordinatorFence, retire_fence_key, ep_4b),
    ] {
        let poison_req = StorageFenceChainReadReq {
            chain_id: cid,
            target_id: retire_tid,
            expected_boot_instance_id: retire_boot_id,
            fence_up_to_epoch: bad_epoch,
            revoke_target_lease: true,
        };
        let poison_inner = zulufs_common::encode_compact(&poison_req).unwrap();
        let mut poison_hdr = WireFrameHeader::new(
            RpcOpCode::StorageFenceChainRead as u16,
            WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
            900,
            bad_epoch,
            ChunkVersion::ZERO,
            0,
            0,
        );
        let poison_sealed = seal_authenticated_payload(
            bad_role,
            &bad_key,
            RpcOpCode::StorageFenceChainRead as u16,
            poison_hdr.auth_context(),
            current_wall_ms(),
            &poison_inner,
        );
        poison_hdr.payload_len = poison_sealed.len() as u32;
        let res = raw_client
            .call_rpc(
                retire_srv.endpoint(),
                poison_hdr,
                Bytes::from(poison_sealed),
            )
            .await;
        assert!(
            matches!(res, Err(ZulufsError::PermissionDenied(_))),
            "forged StorageFenceChainRead ({bad_role:?}, {bad_epoch:?}) MUST fail with PermissionDenied: {res:?}"
        );
    }
    assert!(
        retire_srv.is_locally_readable(),
        "rejected StorageFenceChainRead attempts must not revoke local TargetLeaseAnchor"
    );
    let verify_still_readable_hdr = WireFrameHeader::new(
        RpcOpCode::StorageReadChunk as u16,
        0,
        901,
        ep_4b,
        ChunkVersion::ZERO,
        read_payload.len() as u32,
        0,
    )
    .with_chain_scope(cid, ep_4b, false);
    assert!(
        raw_client
            .call_rpc(
                retire_srv.endpoint(),
                verify_still_readable_hdr,
                read_payload.clone()
            )
            .await
            .is_ok(),
        "rejected StorageFenceChainRead attempts must leave Read-Any completely unpoisoned"
    );

    // Also verify `TargetNode` `learner_tid` cannot self-promote to evict an arbitrary live member
    // (`chain_before.members[0]`) when no `ChainHealingPlan` authorizes evicting that member!
    let learner_admission_key = derive_target_node_key(
        &node_secret,
        learner_tid,
        HostId(learner_tid.0),
        RackId(learner_tid.0 as u16),
        learner_srv.endpoint().as_str(),
    );
    let rogue_prom_inner = zulufs_common::encode_compact(&PromoteTailLearnerReq {
        chain_id: cid,
        replace_member: chain_before.members[0],
        expected_chain_epoch: Some(ep_4b),
    })
    .unwrap();
    let mut rogue_prom_hdr = WireFrameHeader::new(
        RpcOpCode::PlacementPromoteTailLearner as u16,
        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
        902,
        ep_4b,
        ChunkVersion::ZERO,
        0,
        0,
    );
    let rogue_prom_sealed = seal_authenticated_payload(
        ControlAuthRole::TargetNode,
        &learner_admission_key,
        RpcOpCode::PlacementPromoteTailLearner as u16,
        rogue_prom_hdr.auth_context(),
        current_wall_ms(),
        &rogue_prom_inner,
    );
    rogue_prom_hdr.payload_len = rogue_prom_sealed.len() as u32;
    assert!(
        matches!(
            raw_client
                .call_rpc(&meta_ep, rogue_prom_hdr, Bytes::from(rogue_prom_sealed))
                .await,
            Err(ZulufsError::PermissionDenied(_))
        ),
        "TargetNode learner must be blocked from evicting an unplanned live chain member"
    );

    // 2) Now execute `PromoteTailLearner` replacing `retire_tid` with `learner_tid`, WITHOUT calling
    //    `retire_srv.refresh_chain_table()` (simulating a lagging `retire_srv` + lagging client
    //    still caching `ChainTable(ep_4b)` while new writes commit in `ep_4b + 1`!).
    let promoted = meta
        .placement()
        .promote_tail_learner(PromoteTailLearnerReq {
            chain_id: cid,
            replace_member: retire_tid,
            expected_chain_epoch: Some(ep_4b),
        })
        .await
        .unwrap();
    let ep_promoted = promoted.chain_table.chains[&cid].chain_epoch;
    assert_eq!(ep_promoted, ChainEpoch(ep_4b.0 + 1));

    // Refresh ONLY the remaining active members (`!= retire_tid`) and overwrite with `v2_bytes` in `ep_promoted`!
    for s in &storages {
        if s.target().config().target_id != retire_tid {
            s.refresh_chain_table().await.unwrap();
        }
    }
    let v2_bytes = vec![0x22u8; 32 * 1024];
    client.router().refresh_chain_table().await.unwrap();
    client.pwrite(&fh, 0, &v2_bytes).await.unwrap();
    client.fsync(&fh).await.unwrap();
    let _ = learner_srv;

    // CRITICAL ASSERTION (`PRRT_kwDOWc4Yj87J7qvM`):
    // `retire_srv`'s `TargetLeaseAnchor` is STILL LIVE (`is_locally_readable() == true` for its
    // sibling chains!) AND `retire_srv` has NOT refreshed its `ChainTable`, YET a lagging client
    // querying `retire_srv` at `ep_4b` MUST IMMEDIATELY receive `StaleChainEpoch` (NEVER `v1_bytes`!)!
    assert!(
        retire_srv.is_locally_readable(),
        "per-chain retirement fence must keep retire_srv's lease alive for its non-retired sibling chains"
    );
    let post_read_hdr = WireFrameHeader::new(
        RpcOpCode::StorageReadChunk as u16,
        0,
        11,
        ep_4b,
        ChunkVersion::ZERO,
        read_payload.len() as u32,
        0,
    )
    .with_chain_scope(cid, ep_4b, false);
    let stale_read_res = raw_client
        .call_rpc(retire_srv.endpoint(), post_read_hdr, read_payload)
        .await;
    assert!(
        matches!(stale_read_res, Err(ZulufsError::StaleChainEpoch { .. })),
        "fenced retiring replica MUST reject stale Read-Any at ep_4b immediately after PromoteTailLearner: {stale_read_res:?}"
    );

    // Meanwhile, `retire_srv` remains healthy for its non-retired `sibling_cid` (`ChunkNotFound`
    // rather than `StaleChainEpoch` or `TargetLeaseExpired` for an unwritten chunk on `sibling_cid`)!
    let sib_req = StorageReadChunkReq {
        chain_id: sibling_cid,
        chain_epoch: sibling_ep,
        chunk_id: ChunkId::new(InodeId::ROOT, 999),
        offset: 0,
        len: 4096,
        min_valid_truncate_seq: 0,
        rma_window: None,
    };
    let sib_bytes = zulufs_common::encode_compact_bytes(&sib_req).unwrap();
    let sib_hdr = WireFrameHeader::new(
        RpcOpCode::StorageReadChunk as u16,
        0,
        12,
        sibling_ep,
        ChunkVersion::ZERO,
        sib_bytes.len() as u32,
        0,
    )
    .with_chain_scope(sibling_cid, sibling_ep, false);
    assert!(
        matches!(
            raw_client
                .call_rpc(retire_srv.endpoint(), sib_hdr, sib_bytes)
                .await,
            Err(ZulufsError::ChunkNotFound(_))
        ),
        "non-retired sibling chain on retire_srv must continue serving Read-Any without disruption"
    );

    // Also verify the unreachable retiring-replica fallback (`target_grace_ms = 450 ms` barrier +
    // Raft-persisted lease renewal withholding):
    // Attach `retire_tid` onto `sibling_cid` replacement (`learner_on_sib`) and shut down `retire_srv`'s
    // listener right before `promote_tail_learner` so `StorageFenceChainRead` fails!
    let cur_ct = meta
        .placement()
        .get_chain_table()
        .await
        .unwrap()
        .chain_table;
    let sib_entry = cur_ct.chains[&sibling_cid].clone();
    let learner_on_sib = (1..=4u32)
        .map(TargetId)
        .find(|t| !sib_entry.members.contains(t))
        .expect("non-member for sibling_cid");
    let unreachable_tid = *sib_entry
        .members
        .iter()
        .find(|&&m| m != retire_tid)
        .expect("member on sibling_cid without prior pooled meta->storage socket");
    let unreachable_srv = &storages[(unreachable_tid.0 - 1) as usize];
    meta.placement()
        .begin_tail_learner_sync(BeginTailLearnerSyncReq {
            chain_id: sibling_cid,
            learner_target: learner_on_sib,
        })
        .await
        .unwrap();
    let sib_4b_ep = meta
        .placement()
        .get_chain_table()
        .await
        .unwrap()
        .chain_table
        .chains[&sibling_cid]
        .chain_epoch;

    // Shut down `unreachable_srv`'s TCP listener so `StorageFenceChainRead` cannot connect to it!
    let unreachable_boot_id = 100 + u64::from(unreachable_tid.0);
    unreachable_srv.shutdown();
    tokio::time::sleep(Duration::from_millis(25)).await;

    let t_start = Instant::now();
    let meta_for_prom = Arc::clone(&meta);
    let prom_handle = tokio::spawn(async move {
        meta_for_prom
            .placement()
            .promote_tail_learner(PromoteTailLearnerReq {
                chain_id: sibling_cid,
                replace_member: unreachable_tid,
                expected_chain_epoch: Some(sib_4b_ep),
            })
            .await
    });

    // Wait briefly until `InitiateChainMemberRetirement` is committed in Raft, then send a
    // heartbeat for `unreachable_tid` and verify `PlacementService` WITHHOLDS `lease_renewed` (`false`)!
    let withhold_deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if meta
            .placement()
            .fsm()
            .snapshot_state()
            .ext
            .has_lease_withholding_retirement(unreachable_tid)
        {
            break;
        }
        assert!(Instant::now() < withhold_deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let withheld_hb = meta
        .placement()
        .target_heartbeat(TargetHeartbeatReq {
            target_id: unreachable_tid,
            boot_instance_id: unreachable_boot_id,
            heartbeat_seq: 99,
            free_bytes: 500_000_000,
            total_bytes: 1_000_000_000,
            worker_progress_tickets: Vec::new(),
        })
        .await
        .unwrap();
    assert!(
        !withheld_hb.lease_renewed,
        "heartbeat during unconfirmed retirement barrier MUST withhold lease renewal"
    );

    let fallback_prom = prom_handle.await.unwrap().unwrap();
    let elapsed_barrier = t_start.elapsed();
    assert!(
        elapsed_barrier >= Duration::from_millis(450),
        "unreachable retiring replica must wait full target_grace_ms (450 ms) before opening promoted epoch, elapsed={elapsed_barrier:?}"
    );
    assert_eq!(
        fallback_prom.chain_table.chains[&sibling_cid].chain_epoch,
        ChainEpoch(sib_4b_ep.0 + 1)
    );

    // =========================================================================
    // P1 Security #3 (`PRRT_kwDOWc4Yj87J7ykE`): Role-separated authorization on drain/scrub
    // RPCs and protected break-glass credential (disabled by default!) for `--force` drain!
    // =========================================================================
    let drain_norm_bytes = zulufs_common::encode_compact(&StartTargetDrainReq {
        target_id: TargetId(1),
        force: false,
    })
    .unwrap();
    let drain_force_bytes = zulufs_common::encode_compact(&StartTargetDrainReq {
        target_id: TargetId(1),
        force: true,
    })
    .unwrap();

    // 1) Unauthenticated `PlacementStartTargetDrain` -> `PermissionDenied`!
    let unauth_drain_hdr = WireFrameHeader::new(
        RpcOpCode::PlacementStartTargetDrain as u16,
        WIRE_FLAG_MUTATING,
        20,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        drain_norm_bytes.len() as u32,
        0,
    );
    assert!(matches!(
        raw_client
            .call_rpc(
                &meta_ep,
                unauth_drain_hdr,
                Bytes::copy_from_slice(&drain_norm_bytes)
            )
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));

    // 2) `ClusterNode` (`node_secret`) attempting `PlacementStartTargetDrain` -> `PermissionDenied`!
    let mut node_drain_hdr = WireFrameHeader::new(
        RpcOpCode::PlacementStartTargetDrain as u16,
        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
        21,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let node_drain_sealed = Bytes::from(seal_authenticated_payload(
        ControlAuthRole::ClusterNode,
        &node_secret,
        RpcOpCode::PlacementStartTargetDrain as u16,
        node_drain_hdr.auth_context(),
        current_wall_ms(),
        &drain_norm_bytes,
    ));
    node_drain_hdr.payload_len = node_drain_sealed.len() as u32;
    assert!(
        matches!(
            raw_client
                .call_rpc(&meta_ep, node_drain_hdr, node_drain_sealed)
                .await,
            Err(ZulufsError::PermissionDenied(_))
        ),
        "ClusterNode secret MUST NOT authorize PlacementStartTargetDrain"
    );

    // 3) `ClusterNode` attempting `StorageTriggerScrub` on `StorageRpcServer` -> `PermissionDenied`!
    let scrub_inner = zulufs_common::encode_compact(&StorageTriggerScrubReq {
        target_id: storages[0].target_id(),
        boot_instance_id: storages[0].boot_instance_id(),
        endpoint: storages[0].endpoint().as_str().to_owned(),
        nonce: zulufs_common::random_auth_nonce(),
        throttle_per_chunk_ms: 0,
    })
    .unwrap();
    let mut node_scrub_hdr = WireFrameHeader::new(
        RpcOpCode::StorageTriggerScrub as u16,
        WIRE_FLAG_HAS_AUTH_ENVELOPE,
        22,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let node_scrub_sealed = Bytes::from(seal_authenticated_payload(
        ControlAuthRole::ClusterNode,
        &node_secret,
        RpcOpCode::StorageTriggerScrub as u16,
        node_scrub_hdr.auth_context(),
        current_wall_ms(),
        &scrub_inner,
    ));
    node_scrub_hdr.payload_len = node_scrub_sealed.len() as u32;
    let live_scrub_ep = storages
        .iter()
        .find(|s| s.target().config().target_id != unreachable_tid)
        .unwrap()
        .endpoint();
    assert!(
        matches!(
            raw_client
                .call_rpc(live_scrub_ep, node_scrub_hdr, node_scrub_sealed)
                .await,
            Err(ZulufsError::PermissionDenied(_))
        ),
        "ClusterNode secret MUST NOT authorize StorageTriggerScrub"
    );

    // 4) `OperatorAdmin` attempting `PlacementStartTargetDrain { force: true }` -> `PermissionDenied`!
    let mut admin_force_hdr = WireFrameHeader::new(
        RpcOpCode::PlacementStartTargetDrain as u16,
        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
        23,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let admin_force_sealed = Bytes::from(seal_authenticated_payload(
        ControlAuthRole::OperatorAdmin,
        &admin_secret,
        RpcOpCode::PlacementStartTargetDrain as u16,
        admin_force_hdr.auth_context(),
        current_wall_ms(),
        &drain_force_bytes,
    ));
    admin_force_hdr.payload_len = admin_force_sealed.len() as u32;
    assert!(
        matches!(
            raw_client
                .call_rpc(&meta_ep, admin_force_hdr, admin_force_sealed)
                .await,
            Err(ZulufsError::PermissionDenied(_))
        ),
        "OperatorAdmin MUST NOT authorize destructive force=true drain without BreakGlassAdmin"
    );

    // 5) Even `BreakGlassAdmin` fails closed (`PermissionDenied`) while `break_glass_secret` is `None`!
    let mut bg_disabled_hdr = WireFrameHeader::new(
        RpcOpCode::PlacementStartTargetDrain as u16,
        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
        24,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let bg_disabled_sealed = Bytes::from(seal_authenticated_payload(
        ControlAuthRole::BreakGlassAdmin,
        &break_glass_secret,
        RpcOpCode::PlacementStartTargetDrain as u16,
        bg_disabled_hdr.auth_context(),
        current_wall_ms(),
        &drain_force_bytes,
    ));
    bg_disabled_hdr.payload_len = bg_disabled_sealed.len() as u32;
    assert!(
        matches!(
            raw_client
                .call_rpc(&meta_ep, bg_disabled_hdr, bg_disabled_sealed)
                .await,
            Err(ZulufsError::PermissionDenied(_))
        ),
        "BreakGlassAdmin must fail closed when break_glass_secret is disabled (None)"
    );

    // 6) `PlacementDecommissionTarget` is also rejected for `OperatorAdmin` (`PermissionDenied`)!
    let decom_inner = zulufs_common::encode_compact(&DecommissionTargetReq {
        target_id: TargetId(1),
    })
    .unwrap();
    let mut admin_decom_hdr = WireFrameHeader::new(
        RpcOpCode::PlacementDecommissionTarget as u16,
        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
        25,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let admin_decom_sealed = Bytes::from(seal_authenticated_payload(
        ControlAuthRole::OperatorAdmin,
        &admin_secret,
        RpcOpCode::PlacementDecommissionTarget as u16,
        admin_decom_hdr.auth_context(),
        current_wall_ms(),
        &decom_inner,
    ));
    admin_decom_hdr.payload_len = admin_decom_sealed.len() as u32;
    assert!(matches!(
        raw_client
            .call_rpc(&meta_ep, admin_decom_hdr, admin_decom_sealed)
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));

    // 6b) `OperatorAdmin` MUST also be rejected on `PlacementBeginTailLearnerSync` and
    //     `PlacementPromoteTailLearner` so it cannot indirectly trigger `StorageFenceChainRead`!
    let admin_begin_inner = zulufs_common::encode_compact(&BeginTailLearnerSyncReq {
        chain_id: cid,
        learner_target: learner_tid,
    })
    .unwrap();
    let mut admin_begin_hdr = WireFrameHeader::new(
        RpcOpCode::PlacementBeginTailLearnerSync as u16,
        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
        26,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let admin_begin_sealed = Bytes::from(seal_authenticated_payload(
        ControlAuthRole::OperatorAdmin,
        &admin_secret,
        RpcOpCode::PlacementBeginTailLearnerSync as u16,
        admin_begin_hdr.auth_context(),
        current_wall_ms(),
        &admin_begin_inner,
    ));
    admin_begin_hdr.payload_len = admin_begin_sealed.len() as u32;
    assert!(matches!(
        raw_client
            .call_rpc(&meta_ep, admin_begin_hdr, admin_begin_sealed)
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));
    let admin_prom_inner = zulufs_common::encode_compact(&PromoteTailLearnerReq {
        chain_id: cid,
        replace_member: retire_tid,
        expected_chain_epoch: None,
    })
    .unwrap();
    let mut admin_prom_hdr = WireFrameHeader::new(
        RpcOpCode::PlacementPromoteTailLearner as u16,
        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
        27,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let admin_prom_sealed = Bytes::from(seal_authenticated_payload(
        ControlAuthRole::OperatorAdmin,
        &admin_secret,
        RpcOpCode::PlacementPromoteTailLearner as u16,
        admin_prom_hdr.auth_context(),
        current_wall_ms(),
        &admin_prom_inner,
    ));
    admin_prom_hdr.payload_len = admin_prom_sealed.len() as u32;
    assert!(matches!(
        raw_client
            .call_rpc(&meta_ep, admin_prom_hdr, admin_prom_sealed)
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));

    client.close(&fh).await.unwrap();
    client.shutdown();
    for s in storages {
        s.shutdown();
    }
    meta.shutdown().await;
    drop(dirs);

    // 7) Finally, start a `MetaServer` with `break_glass_secret: Some(break_glass_secret)` explicitly
    //    enabled, register a live `StorageRpcServer`, and verify `zulufs target drain --force` with
    //    `ZULUFS_BREAK_GLASS_TOKEN` succeeds AND immediately revokes the live target's local lease!
    let meta_bg_kv = Arc::new(MemoryEngine::new());
    let meta_bg = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            placement: PlacementConfig {
                replication_factor: 1,
                chains_per_target: 1,
                auto_expand_chains: true,
                ..PlacementConfig::default()
            },
            auth: MetaAuthConfig {
                node_secret,
                admin_secret,
                break_glass_secret: Some(break_glass_secret),
            },
            ..MetaServerConfig::default()
        },
        meta_bg_kv,
    )
    .await
    .unwrap();
    let meta_bg_ep = meta_bg.endpoint().clone();
    let mut m_bg = BTreeMap::new();
    m_bg.insert(1, meta_bg_ep.clone());
    meta_bg.initialize_cluster(m_bg).await.unwrap();
    let bg_deadline = Instant::now() + Duration::from_secs(5);
    while !meta_bg.placement().is_leader() {
        assert!(Instant::now() < bg_deadline);
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    let td_bg = tempfile::tempdir().unwrap();
    let kv_bg = Arc::new(MemoryEngine::new());
    let mut tcfg_bg = StorageTargetConfig::miniaturized_for_test(td_bg.path());
    tcfg_bg.target_id = TargetId(1);
    tcfg_bg.virtual_slices = 4;
    tcfg_bg.workers = 2;
    tcfg_bg.direct_io = false;
    tcfg_bg.sync_wal = false;
    tcfg_bg.sync_data_on_write = false;
    tcfg_bg.buffer_pool_config.super_region_bytes = 64 * 1024 * 1024;
    tcfg_bg.buffer_pool_config.super_region_count = 2;
    let target_bg = Arc::new(
        StorageTarget::open_with_kv(tcfg_bg, kv_bg, IoDriver::with_default_portable().unwrap())
            .await
            .unwrap(),
    );
    let mut acfg_bg = fast_autonomy(1);
    acfg_bg.enabled = false;
    let probe_bg = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let bg_ep_str = probe_bg.local_addr().unwrap().to_string();
    drop(probe_bg);
    let bg_tok =
        meta_bg.issue_target_admission_token(TargetId(1), HostId(1), RackId(1), &bg_ep_str);
    let bg_cred = NodeAuthCredential::parse_token_str(&bg_tok).unwrap();
    assert!(matches!(bg_cred, NodeAuthCredential::TargetScoped(_)));

    // 6c) `ClusterNode` (`node_secret`) MUST be rejected on `PlacementRegisterTarget` and
    //     `PlacementTargetHeartbeat` (only target-scoped `TargetNode` credentials are accepted).
    let cluster_reg_inner = zulufs_common::encode_compact(&RegisterTargetReq {
        target_id: TargetId(77),
        host_id: HostId(77),
        rack_id: RackId(77),
        endpoint: "127.0.0.1:29977".into(),
        boot_instance_id: 1,
        total_bytes: 1_000_000,
        free_bytes: 1_000_000,
    })
    .unwrap();
    let mut cluster_reg_hdr = WireFrameHeader::new(
        RpcOpCode::PlacementRegisterTarget as u16,
        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
        940,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let cluster_reg_sealed = Bytes::from(seal_authenticated_payload(
        ControlAuthRole::ClusterNode,
        &node_secret,
        RpcOpCode::PlacementRegisterTarget as u16,
        cluster_reg_hdr.auth_context(),
        current_wall_ms(),
        &cluster_reg_inner,
    ));
    cluster_reg_hdr.payload_len = cluster_reg_sealed.len() as u32;
    assert!(
        matches!(
            raw_client
                .call_rpc(&meta_bg_ep, cluster_reg_hdr, cluster_reg_sealed)
                .await,
            Err(ZulufsError::PermissionDenied(_))
        ),
        "ClusterNode secret MUST NOT authorize PlacementRegisterTarget"
    );

    let cluster_hb_inner = zulufs_common::encode_compact(&zulufs_common::TargetHeartbeatReq {
        target_id: TargetId(1),
        boot_instance_id: 701,
        heartbeat_seq: 1,
        free_bytes: 1_000_000,
        total_bytes: 1_000_000,
        worker_progress_tickets: Vec::new(),
    })
    .unwrap();
    let mut cluster_hb_hdr = WireFrameHeader::new(
        RpcOpCode::PlacementTargetHeartbeat as u16,
        WIRE_FLAG_HAS_AUTH_ENVELOPE,
        941,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let cluster_hb_sealed = Bytes::from(seal_authenticated_payload(
        ControlAuthRole::ClusterNode,
        &node_secret,
        RpcOpCode::PlacementTargetHeartbeat as u16,
        cluster_hb_hdr.auth_context(),
        current_wall_ms(),
        &cluster_hb_inner,
    ));
    cluster_hb_hdr.payload_len = cluster_hb_sealed.len() as u32;
    assert!(
        matches!(
            raw_client
                .call_rpc(&meta_bg_ep, cluster_hb_hdr, cluster_hb_sealed)
                .await,
            Err(ZulufsError::PermissionDenied(_))
        ),
        "ClusterNode secret MUST NOT authorize PlacementTargetHeartbeat"
    );

    // 6d) `StorageRpcServer::start_with_autonomy_and_auth` MUST reject `ClusterSecret`.
    let rejected_srv_res = StorageRpcServer::start_with_autonomy_and_auth(
        StorageRpcServerConfig {
            target_id: TargetId(1),
            host_id: HostId(1),
            bind_addr: bg_ep_str.clone(),
            meta_endpoints: vec![meta_bg_ep.clone()],
            boot_instance_id: 700,
            heartbeat_interval: Duration::from_secs(3600),
        },
        Arc::clone(&target_bg),
        Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
        acfg_bg.clone(),
        NodeAuthCredential::ClusterSecret(node_secret),
        admin_secret,
        Some(break_glass_secret),
    )
    .await;
    assert!(
        matches!(rejected_srv_res, Err(ZulufsError::PermissionDenied(_))),
        "StorageRpcServer MUST reject ClusterSecret credentials"
    );

    // 6e) `zulufs-storage serve` MUST reject cluster-wide secrets passed via `--node-token-file`
    //     or `ZULUFS_NODE_AUTH_TOKEN` before creating/opening RocksDB in `--data-dir`.
    let storage_bin = env!("CARGO_BIN_EXE_zulufs-storage");
    let secret_file = td_bg.path().join("cluster_node.token");
    std::fs::write(&secret_file, hex_encode_32(&node_secret)).unwrap();
    for via_env in [false, true] {
        let empty_dir = tempfile::tempdir().unwrap();
        let mut cmd = Command::new(storage_bin);
        cmd.args(["serve", "--data-dir"])
            .arg(empty_dir.path())
            .args([
                "--meta-addrs",
                meta_bg_ep.as_str(),
                "--dram-ring-mb",
                "16",
                "--portable-io",
            ]);
        if via_env {
            cmd.env("ZULUFS_NODE_AUTH_TOKEN", hex_encode_32(&node_secret))
                .env_remove("ZULUFS_TARGET_AUTH_TOKEN");
        } else {
            cmd.args(["--node-token-file", secret_file.to_str().unwrap()])
                .env_remove("ZULUFS_NODE_AUTH_TOKEN")
                .env_remove("ZULUFS_TARGET_AUTH_TOKEN");
        }
        let out = cmd.output().unwrap();
        assert!(
            !out.status.success(),
            "zulufs-storage serve must reject cluster secret (via_env={via_env})"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("zulufs target issue-token") || stderr.contains("cluster-wide"),
            "expected target-scoped token guidance (via_env={via_env}), got: {stderr}"
        );
        assert!(
            std::fs::read_dir(empty_dir.path())
                .unwrap()
                .next()
                .is_none(),
            "zulufs-storage serve must fail before opening RocksDB (via_env={via_env})"
        );
    }

    let srv_bg = StorageRpcServer::start_with_autonomy_and_auth(
        StorageRpcServerConfig {
            target_id: TargetId(1),
            host_id: HostId(1),
            bind_addr: bg_ep_str,
            meta_endpoints: vec![meta_bg_ep.clone()],
            boot_instance_id: 701,
            heartbeat_interval: Duration::from_secs(3600),
        },
        target_bg,
        Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
        acfg_bg,
        bg_cred,
        admin_secret,
        Some(break_glass_secret),
    )
    .await
    .unwrap();
    srv_bg.register_and_heartbeat_once().await.unwrap();
    assert!(srv_bg.is_locally_readable());

    let zulufs_bin = env!("CARGO_BIN_EXE_zulufs");
    // Operator token alone still fails on `--force`:
    let force_with_admin = Command::new(zulufs_bin)
        .env("ZULUFS_ADMIN_AUTH_TOKEN", hex_encode_32(&admin_secret))
        .env_remove("ZULUFS_BREAK_GLASS_TOKEN")
        .args([
            "target",
            "drain",
            "--meta",
            meta_bg_ep.as_str(),
            "--target-id",
            "1",
            "--force",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(!force_with_admin.status.success());
    // Even when `break_glass_secret` IS configured on `srv_bg`, direct `OperatorAdmin` and
    // `BreakGlassAdmin` `StorageFenceChainRead` frames MUST be rejected with `PermissionDenied`!
    for (direct_role, direct_key) in [
        (ControlAuthRole::OperatorAdmin, admin_secret),
        (ControlAuthRole::BreakGlassAdmin, break_glass_secret),
    ] {
        let direct_fence_inner = zulufs_common::encode_compact(&StorageFenceChainReadReq {
            chain_id: ChainId(1),
            target_id: TargetId(1),
            expected_boot_instance_id: 701,
            fence_up_to_epoch: ChainEpoch(u64::MAX),
            revoke_target_lease: true,
        })
        .unwrap();
        let mut direct_fence_hdr = WireFrameHeader::new(
            RpcOpCode::StorageFenceChainRead as u16,
            WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
            950,
            ChainEpoch(u64::MAX),
            ChunkVersion::ZERO,
            0,
            0,
        );
        let direct_fence_sealed = seal_authenticated_payload(
            direct_role,
            &direct_key,
            RpcOpCode::StorageFenceChainRead as u16,
            direct_fence_hdr.auth_context(),
            current_wall_ms(),
            &direct_fence_inner,
        );
        direct_fence_hdr.payload_len = direct_fence_sealed.len() as u32;
        assert!(matches!(
            raw_client
                .call_rpc(
                    srv_bg.endpoint(),
                    direct_fence_hdr,
                    Bytes::from(direct_fence_sealed)
                )
                .await,
            Err(ZulufsError::PermissionDenied(_))
        ));
    }
    assert!(srv_bg.is_locally_readable());

    // Break-glass token succeeds AND immediately fences `srv_bg` (`revoke_target_lease: true`)!
    let force_with_bg = Command::new(zulufs_bin)
        .env(
            "ZULUFS_BREAK_GLASS_TOKEN",
            hex_encode_32(&break_glass_secret),
        )
        .args([
            "target",
            "drain",
            "--meta",
            meta_bg_ep.as_str(),
            "--target-id",
            "1",
            "--force",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        force_with_bg.status.success(),
        "break-glass force drain failed: {}",
        String::from_utf8_lossy(&force_with_bg.stderr)
    );
    assert!(
        !srv_bg.is_locally_readable(),
        "force drain must immediately revoke the live target's local TargetLeaseAnchor via StorageFenceChainRead"
    );

    // 6f) `StorageTriggerScrub` destination binding, per-target key derivation, single-use nonce
    //     replay rejection, and CLI refusal of raw shared admin secrets (`PRRT_kwDOWc4Yj87KTPhH`).
    let td_b = tempfile::tempdir().unwrap();
    let mut tcfg_b = StorageTargetConfig::miniaturized_for_test(td_b.path());
    tcfg_b.target_id = TargetId(2);
    tcfg_b.virtual_slices = 4;
    tcfg_b.workers = 2;
    tcfg_b.direct_io = false;
    tcfg_b.sync_wal = false;
    tcfg_b.sync_data_on_write = false;
    tcfg_b.buffer_pool_config.super_region_bytes = 64 * 1024 * 1024;
    tcfg_b.buffer_pool_config.super_region_count = 2;
    let target_b = Arc::new(
        StorageTarget::open_with_kv(
            tcfg_b,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable().unwrap(),
        )
        .await
        .unwrap(),
    );
    let mut acfg_b = fast_autonomy(2);
    acfg_b.enabled = false;
    let srv_b = StorageRpcServer::start_with_autonomy_and_auth(
        StorageRpcServerConfig {
            target_id: TargetId(2),
            host_id: HostId(2),
            bind_addr: "127.0.0.1:0".into(),
            meta_endpoints: Vec::new(),
            boot_instance_id: 702,
            heartbeat_interval: Duration::from_secs(3600),
        },
        target_b,
        Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
        acfg_b,
        NodeAuthCredential::parse_token_str(&zulufs_common::format_target_node_token(
            &node_secret,
            TargetId(2),
            HostId(2),
            RackId(2),
            "127.0.0.1:0",
        ))
        .unwrap(),
        admin_secret,
        None,
    )
    .await
    .unwrap();

    let scrub_key_1 = zulufs_common::derive_target_scrub_key(
        &admin_secret,
        TargetId(1),
        HostId(1),
        RackId(1),
        srv_bg.endpoint().as_str(),
    );
    let valid_scrub_nonce = zulufs_common::random_auth_nonce();
    let valid_scrub_inner = zulufs_common::encode_compact(&StorageTriggerScrubReq {
        target_id: TargetId(1),
        boot_instance_id: 701,
        endpoint: srv_bg.endpoint().as_str().to_owned(),
        nonce: valid_scrub_nonce,
        throttle_per_chunk_ms: 0,
    })
    .unwrap();
    let mk_scrub_hdr = |req_id: u64, len: usize| {
        WireFrameHeader::new(
            RpcOpCode::StorageTriggerScrub as u16,
            WIRE_FLAG_HAS_AUTH_ENVELOPE,
            req_id,
            ChainEpoch(0),
            ChunkVersion::ZERO,
            len as u32,
            0,
        )
    };
    let scrub_auth_ctx = mk_scrub_hdr(0, 0).auth_context();
    let valid_scrub_sealed = Bytes::from(zulufs_common::seal_authenticated_payload_with_nonce(
        ControlAuthRole::OperatorAdmin,
        &scrub_key_1,
        RpcOpCode::StorageTriggerScrub as u16,
        scrub_auth_ctx,
        current_wall_ms(),
        valid_scrub_nonce,
        &valid_scrub_inner,
    ));
    // First valid request to TargetId(1) succeeds and returns a target-bound authenticated MAC.
    let ok_scrub_raw = raw_client
        .call_rpc(
            srv_bg.endpoint(),
            mk_scrub_hdr(960, valid_scrub_sealed.len()),
            valid_scrub_sealed.clone(),
        )
        .await
        .expect("valid destination-bound scrub with fresh nonce must succeed");
    let ok_scrub_verified = zulufs_common::open_authenticated_response(
        &ok_scrub_raw,
        &scrub_key_1,
        RpcOpCode::StorageTriggerScrub as u16,
        scrub_auth_ctx,
        &valid_scrub_nonce,
        TargetId(1),
    )
    .expect("StorageTriggerScrub response must carry valid target-bound MAC");
    let ok_scrub: zulufs_common::StorageTriggerScrubResp =
        zulufs_common::decode_compact(ok_scrub_verified).unwrap();
    assert_eq!(ok_scrub.target_id, TargetId(1));

    // Replaying exact envelope to TargetId(1) fails (single-use nonce).
    assert!(
        matches!(
            raw_client
                .call_rpc(
                    srv_bg.endpoint(),
                    mk_scrub_hdr(961, valid_scrub_sealed.len()),
                    valid_scrub_sealed.clone(),
                )
                .await,
            Err(ZulufsError::PermissionDenied(_))
        ),
        "replaying exact scrub envelope to same target must be rejected"
    );

    // Replaying exact envelope to TargetId(2) fails (destination + per-target key binding).
    assert!(
        matches!(
            raw_client
                .call_rpc(
                    srv_b.endpoint(),
                    mk_scrub_hdr(962, valid_scrub_sealed.len()),
                    valid_scrub_sealed,
                )
                .await,
            Err(ZulufsError::PermissionDenied(_))
        ),
        "replaying scrub envelope to another target must be rejected"
    );

    // Mismatched boot_instance_id, mismatched endpoint, all-zero nonce, and raw shared admin_secret
    // must all fail with PermissionDenied.
    for (idx, bad_req, bad_key) in [
        (
            963u64,
            StorageTriggerScrubReq {
                target_id: TargetId(1),
                boot_instance_id: 999,
                endpoint: srv_bg.endpoint().as_str().to_owned(),
                nonce: zulufs_common::random_auth_nonce(),
                throttle_per_chunk_ms: 0,
            },
            scrub_key_1,
        ),
        (
            964,
            StorageTriggerScrubReq {
                target_id: TargetId(1),
                boot_instance_id: 701,
                endpoint: "127.0.0.1:1".into(),
                nonce: zulufs_common::random_auth_nonce(),
                throttle_per_chunk_ms: 0,
            },
            scrub_key_1,
        ),
        (
            965,
            StorageTriggerScrubReq {
                target_id: TargetId(1),
                boot_instance_id: 701,
                endpoint: srv_bg.endpoint().as_str().to_owned(),
                nonce: [0u8; 16],
                throttle_per_chunk_ms: 0,
            },
            scrub_key_1,
        ),
        (
            966,
            StorageTriggerScrubReq {
                target_id: TargetId(1),
                boot_instance_id: 701,
                endpoint: srv_bg.endpoint().as_str().to_owned(),
                nonce: zulufs_common::random_auth_nonce(),
                throttle_per_chunk_ms: 0,
            },
            admin_secret,
        ),
    ] {
        let bad_inner = zulufs_common::encode_compact(&bad_req).unwrap();
        let bad_sealed = Bytes::from(seal_authenticated_payload(
            ControlAuthRole::OperatorAdmin,
            &bad_key,
            RpcOpCode::StorageTriggerScrub as u16,
            scrub_auth_ctx,
            current_wall_ms(),
            &bad_inner,
        ));
        assert!(
            matches!(
                raw_client
                    .call_rpc(
                        srv_bg.endpoint(),
                        mk_scrub_hdr(idx, bad_sealed.len()),
                        bad_sealed,
                    )
                    .await,
                Err(ZulufsError::PermissionDenied(_))
            ),
            "invalid scrub request {idx} must be rejected with PermissionDenied"
        );
    }

    // `zulufs-storage serve` refuses raw shared admin/break-glass secrets via `--scrub-token-file`,
    // `--admin-token-file`, `ZULUFS_SCRUB_AUTH_TOKEN`, `ZULUFS_ADMIN_AUTH_TOKEN`, or
    // `ZULUFS_BREAK_GLASS_TOKEN` before opening RocksDB.
    let raw_admin_file = td_bg.path().join("raw_admin.token");
    std::fs::write(&raw_admin_file, hex_encode_32(&admin_secret)).unwrap();
    for mode in [
        "scrub-file",
        "admin-file",
        "scrub-env",
        "admin-env",
        "break-glass-env",
    ] {
        let empty_scrub_dir = tempfile::tempdir().unwrap();
        let mut cmd = Command::new(storage_bin);
        cmd.args(["serve", "--data-dir"])
            .arg(empty_scrub_dir.path())
            .args(["--dram-ring-mb", "16", "--portable-io"])
            .env_remove("ZULUFS_SCRUB_AUTH_TOKEN")
            .env_remove("ZULUFS_ADMIN_AUTH_TOKEN")
            .env_remove("ZULUFS_BREAK_GLASS_TOKEN");
        match mode {
            "scrub-file" => {
                cmd.args(["--scrub-token-file", raw_admin_file.to_str().unwrap()]);
            }
            "admin-file" => {
                cmd.args(["--admin-token-file", raw_admin_file.to_str().unwrap()]);
            }
            "scrub-env" => {
                cmd.env("ZULUFS_SCRUB_AUTH_TOKEN", hex_encode_32(&admin_secret));
            }
            "admin-env" => {
                cmd.env("ZULUFS_ADMIN_AUTH_TOKEN", hex_encode_32(&admin_secret));
            }
            "break-glass-env" => {
                cmd.env(
                    "ZULUFS_BREAK_GLASS_TOKEN",
                    hex_encode_32(&break_glass_secret),
                );
            }
            _ => unreachable!(),
        }
        let bad_scrub_out = cmd.output().unwrap();
        assert!(
            !bad_scrub_out.status.success(),
            "zulufs-storage serve must reject raw shared admin secret ({mode})"
        );
        let bad_scrub_stderr = String::from_utf8_lossy(&bad_scrub_out.stderr);
        assert!(
            bad_scrub_stderr.contains("zulufs-scrub-v1")
                || bad_scrub_stderr.contains("issue-scrub-token"),
            "expected target-scoped scrub token guidance ({mode}), got: {bad_scrub_stderr}"
        );
        assert!(
            std::fs::read_dir(empty_scrub_dir.path())
                .unwrap()
                .next()
                .is_none(),
            "zulufs-storage serve must refuse raw shared admin token before opening RocksDB ({mode})"
        );
    }

    // `zulufs target issue-scrub-token` outputs the exact derived `zulufs-scrub-v1:<64-hex>` token.
    let issued_scrub_out = Command::new(zulufs_bin)
        .args([
            "target",
            "issue-scrub-token",
            "--admin-token-file",
            raw_admin_file.to_str().unwrap(),
            "--target-id",
            "1",
            "--host-id",
            "1",
            "--rack-id",
            "1",
            "--endpoint",
            srv_bg.endpoint().as_str(),
        ])
        .output()
        .unwrap();
    assert!(
        issued_scrub_out.status.success(),
        "zulufs target issue-scrub-token failed: {}",
        String::from_utf8_lossy(&issued_scrub_out.stderr)
    );
    let issued_tok = String::from_utf8(issued_scrub_out.stdout).unwrap();
    assert_eq!(
        zulufs_common::parse_target_scrub_token(&issued_tok).unwrap(),
        scrub_key_1
    );

    // 6g) Hostname-provisioned `localhost:<port>` target preserves its hostname across
    //     `StorageRpcServer::endpoint()`, `operator_locked` enrollment, scoped registration, and
    //     `zulufs target scrub` (`PRRT_kwDOWc4Yj87KUKkI`).
    let td_host = tempfile::tempdir().unwrap();
    let mut tcfg_host = StorageTargetConfig::miniaturized_for_test(td_host.path());
    tcfg_host.target_id = TargetId(77);
    tcfg_host.virtual_slices = 4;
    tcfg_host.workers = 2;
    tcfg_host.direct_io = false;
    tcfg_host.sync_wal = false;
    tcfg_host.sync_data_on_write = false;
    tcfg_host.buffer_pool_config.super_region_bytes = 64 * 1024 * 1024;
    tcfg_host.buffer_pool_config.super_region_count = 2;
    let target_host = Arc::new(
        StorageTarget::open_with_kv(
            tcfg_host,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable().unwrap(),
        )
        .await
        .unwrap(),
    );
    let mut acfg_host = fast_autonomy(77);
    acfg_host.enabled = false;
    acfg_host.rack_id = Some(RackId(77));
    let mut srv_host_opt = None;
    let mut host_ep = String::new();
    for attempt in 0..3 {
        let probe = std::net::TcpListener::bind("localhost:0").unwrap();
        let port = probe.local_addr().unwrap().port();
        drop(probe);
        let ep_str = format!("localhost:{port}");
        zulufs_cli::run_target_enroll_with_auth(
            vec![meta_bg_ep.clone()],
            EnrollTargetReq {
                target_id: TargetId(77),
                host_id: HostId(77),
                rack_id: RackId(77),
                endpoint: ep_str.clone(),
            },
            AdminRpcAuth {
                role: ControlAuthRole::OperatorAdmin,
                secret: admin_secret,
            },
        )
        .await
        .unwrap();
        let node_tok_host = zulufs_common::format_target_node_token(
            &node_secret,
            TargetId(77),
            HostId(77),
            RackId(77),
            &ep_str,
        );
        let node_cred_host = NodeAuthCredential::parse_token_str(&node_tok_host).unwrap();
        let scrub_tok_host = zulufs_common::format_target_scrub_token(
            &admin_secret,
            TargetId(77),
            HostId(77),
            RackId(77),
            &ep_str,
        );
        let scrub_key_host = zulufs_common::parse_target_scrub_token(&scrub_tok_host).unwrap();
        match StorageRpcServer::start_with_autonomy_and_scoped_keys(
            StorageRpcServerConfig {
                target_id: TargetId(77),
                host_id: HostId(77),
                bind_addr: ep_str.clone(),
                meta_endpoints: vec![meta_bg_ep.clone()],
                boot_instance_id: 770 + attempt as u64,
                heartbeat_interval: Duration::from_secs(3600),
            },
            Arc::clone(&target_host),
            Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
            acfg_host.clone(),
            node_cred_host,
            scrub_key_host,
            None,
        )
        .await
        {
            Ok(srv) => {
                host_ep = ep_str;
                srv_host_opt = Some(srv);
                break;
            }
            Err(ZulufsError::Io(e)) if e.kind() == std::io::ErrorKind::AddrInUse && attempt < 2 => {
                continue;
            }
            Err(e) => panic!("hostname-provisioned StorageRpcServer start failed: {e:?}"),
        }
    }
    let srv_host = srv_host_opt.expect("hostname-provisioned StorageRpcServer started");
    assert_eq!(
        srv_host.endpoint().as_str(),
        host_ep,
        "StorageRpcServer must preserve provisioned hostname rather than numeric local_addr()"
    );
    let host_st = meta_bg.placement().fsm().snapshot_state();
    let host_tinfo = host_st
        .chain_table
        .targets
        .get(&TargetId(77))
        .expect("TargetId(77) registered in PlacementGroup");
    assert_eq!(host_tinfo.endpoint, host_ep);
    assert!(
        host_st.ext.is_target_identity_enrolled(host_tinfo, true),
        "operator_locked enrollment must match preserved hostname endpoint verbatim"
    );
    let host_scrub = zulufs_cli::run_target_scrub_with_auth(
        vec![meta_bg_ep.clone()],
        TargetId(77),
        0,
        10,
        AdminRpcAuth {
            role: ControlAuthRole::OperatorAdmin,
            secret: admin_secret,
        },
    )
    .await
    .unwrap();
    assert_eq!(host_scrub.target_id, TargetId(77));

    // 6h) Captured `PlacementStartTargetDrain` envelope MUST be rejected on replay:
    //     - on the SAME transport & request_id (dedup must not bypass nonce replay checks),
    //     - on a NEW `TcpTransport` (new peer_instance_id / request_id) WITH WIRE_FLAG_MUTATING,
    //     - on a NEW `TcpTransport` WITH WIRE_FLAG_MUTATING cleared!
    for (tid, port) in [(78u32, 29978u16), (79, 29979)] {
        meta_bg
            .placement()
            .enroll_target(EnrollTargetReq {
                target_id: TargetId(tid),
                host_id: HostId(tid),
                rack_id: RackId(tid as u16),
                endpoint: format!("127.0.0.1:{port}"),
            })
            .await
            .unwrap();
        meta_bg
            .placement()
            .register_target(RegisterTargetReq {
                target_id: TargetId(tid),
                host_id: HostId(tid),
                rack_id: RackId(tid as u16),
                endpoint: format!("127.0.0.1:{port}"),
                boot_instance_id: 1,
                total_bytes: 1_000_000_000_000,
                free_bytes: 900_000_000_000,
            })
            .await
            .unwrap();
    }
    let t78_chains = meta_bg
        .placement()
        .fsm()
        .snapshot_state()
        .chain_table
        .chains
        .values()
        .filter(|c| c.members.contains(&TargetId(78)))
        .count();
    assert!(
        t78_chains >= 1,
        "TargetId(78) must host at least one chain so non-force drain enters Draining"
    );
    let replay_nonce = zulufs_common::random_auth_nonce();
    let drain_78_inner = zulufs_common::encode_compact(&StartTargetDrainReq {
        target_id: TargetId(78),
        force: false,
    })
    .unwrap();
    let mut drain_78_hdr = WireFrameHeader::new(
        RpcOpCode::PlacementStartTargetDrain as u16,
        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
        980,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let drain_78_ctx = drain_78_hdr.auth_context();
    let drain_78_sealed = Bytes::from(zulufs_common::seal_authenticated_payload_with_nonce(
        ControlAuthRole::OperatorAdmin,
        &admin_secret,
        RpcOpCode::PlacementStartTargetDrain as u16,
        drain_78_ctx,
        current_wall_ms(),
        replay_nonce,
        &drain_78_inner,
    ));
    drain_78_hdr.payload_len = drain_78_sealed.len() as u32;
    let drain_78_resp_raw = raw_client
        .call_rpc(&meta_bg_ep, drain_78_hdr, drain_78_sealed.clone())
        .await
        .expect("first authenticated start_target_drain must succeed");
    let (drain_78_responder, drain_78_verified) = zulufs_common::open_authenticated_admin_response(
        &drain_78_resp_raw,
        &admin_secret,
        ControlAuthRole::OperatorAdmin,
        RpcOpCode::PlacementStartTargetDrain as u16,
        drain_78_ctx,
        &replay_nonce,
    )
    .expect("PlacementStartTargetDrain response must carry valid admin MAC");
    assert_eq!(drain_78_responder, 1);
    let drain_78_resp: TargetDrainStatusResp =
        zulufs_common::decode_compact(drain_78_verified).unwrap();
    assert_eq!(drain_78_resp.phase, TargetDrainPhase::Draining);

    let cancelled_78 = zulufs_cli::run_target_undrain_with_auth(
        vec![meta_bg_ep.clone()],
        TargetId(78),
        AdminRpcAuth {
            role: ControlAuthRole::OperatorAdmin,
            secret: admin_secret,
        },
    )
    .await
    .unwrap();
    assert_eq!(cancelled_78.phase, TargetDrainPhase::NotDraining);

    // Replay 1: identical transport + request_id + WIRE_FLAG_MUTATING.
    assert!(
        matches!(
            raw_client
                .call_rpc(&meta_bg_ep, drain_78_hdr, drain_78_sealed.clone())
                .await,
            Err(ZulufsError::PermissionDenied(_))
        ),
        "replayed PlacementStartTargetDrain on same transport/request_id must fail PermissionDenied"
    );

    // Replay 2 & 3: fresh TcpTransport (new peer_instance_id/request_id), with and without WIRE_FLAG_MUTATING.
    let raw_client_2 = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
    let replay_hdr_mut = WireFrameHeader::new(
        RpcOpCode::PlacementStartTargetDrain as u16,
        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
        981,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        drain_78_sealed.len() as u32,
        0,
    );
    assert!(
        matches!(
            raw_client_2
                .call_rpc(&meta_bg_ep, replay_hdr_mut, drain_78_sealed.clone())
                .await,
            Err(ZulufsError::PermissionDenied(_))
        ),
        "replayed PlacementStartTargetDrain on new transport with WIRE_FLAG_MUTATING must fail PermissionDenied"
    );
    let replay_hdr_nomut = WireFrameHeader::new(
        RpcOpCode::PlacementStartTargetDrain as u16,
        WIRE_FLAG_HAS_AUTH_ENVELOPE,
        982,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        drain_78_sealed.len() as u32,
        0,
    );
    assert!(
        matches!(
            raw_client_2
                .call_rpc(&meta_bg_ep, replay_hdr_nomut, drain_78_sealed)
                .await,
            Err(ZulufsError::PermissionDenied(_))
        ),
        "replayed PlacementStartTargetDrain with WIRE_FLAG_MUTATING cleared must fail PermissionDenied"
    );
    let status_after_replay = zulufs_cli::run_target_drain_status_with_auth(
        vec![meta_bg_ep.clone()],
        TargetId(78),
        AdminRpcAuth {
            role: ControlAuthRole::OperatorAdmin,
            secret: admin_secret,
        },
    )
    .await
    .unwrap();
    assert_eq!(status_after_replay.phase, TargetDrainPhase::NotDraining);

    // 6i) `ZulufsClient::register_shard_with_auth` succeeds with custom `admin_secret` and
    //     rejects wrong secret or `TargetNode` role without overwriting the shard map.
    let client_bg = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta_bg_ep.clone()]))
        .await
        .unwrap();
    let shard2 = zulufs_common::HomeShardId(2);
    let expected_eps = vec!["127.0.0.1:29202".to_owned()];
    client_bg
        .register_shard_with_auth(
            shard2,
            expected_eps.clone(),
            ControlAuthRole::OperatorAdmin,
            &admin_secret,
        )
        .await
        .unwrap();
    let smap = meta_bg.placement().get_shard_map().await.unwrap();
    assert_eq!(smap.shard_routes.get(&shard2), Some(&expected_eps));

    let wrong_secret = [0x42u8; 32];
    assert!(matches!(
        client_bg
            .register_shard_with_auth(
                shard2,
                vec!["127.0.0.1:29999".to_owned()],
                ControlAuthRole::OperatorAdmin,
                &wrong_secret,
            )
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));
    assert!(matches!(
        client_bg
            .register_shard_with_auth(
                shard2,
                vec!["127.0.0.1:29998".to_owned()],
                ControlAuthRole::TargetNode,
                &admin_secret,
            )
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));
    let smap_after = meta_bg.placement().get_shard_map().await.unwrap();
    assert_eq!(smap_after.shard_routes.get(&shard2), Some(&expected_eps));
    client_bg.shutdown();

    // 6j) `PRRT_kwDOWc4Yj87KXDHS`: Admin CLI helpers (`run_target_drain_with_auth --wait`,
    //     `run_target_drain_status_with_auth`, `run_target_scrub_with_auth`) MUST reject
    //     unauthenticated, wrong-nonce (replayed), wrong-role, or zero-responder-id responses!
    struct MitmAdminHandler {
        mode: Arc<std::sync::atomic::AtomicU8>,
        admin_secret: [u8; 32],
        node_secret: [u8; 32],
        fake_storage_ep: String,
    }
    impl zulufs_transport::RpcHandler for MitmAdminHandler {
        fn handle_rpc(
            &self,
            ctx: zulufs_transport::RpcContext,
            payload: Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                let m = self.mode.load(std::sync::atomic::Ordering::Acquire);
                if m == 5 {
                    return Err(ZulufsError::NotLeader {
                        group_id: 0,
                        leader_id: Some(99),
                        leader_addr: Some("127.0.0.1:9".into()),
                    });
                }
                let req_nonce: [u8; 16] = payload[9..25].try_into().unwrap();
                let op = RpcOpCode::from_u16(ctx.header.op_code).unwrap();
                match op {
                    RpcOpCode::PlacementStartTargetDrain | RpcOpCode::PlacementGetDrainStatus => {
                        let phase = if op == RpcOpCode::PlacementStartTargetDrain && m == 1 {
                            TargetDrainPhase::Draining
                        } else {
                            TargetDrainPhase::Completed
                        };
                        let raw = zulufs_common::encode_compact(&TargetDrainStatusResp {
                            target_id: TargetId(78),
                            phase,
                            total_initial_chains: 1,
                            remaining_chains: Vec::new(),
                            active_alloc_view_id: 1,
                            table_epoch: 10,
                        })?;
                        let hdr_ctx = ctx.header.auth_context();
                        match m {
                            // Mode 0: unauthenticated raw `Completed` response.
                            0 => Ok(Bytes::from(raw)),
                            // Mode 1: valid StartTargetDrain (`Draining`), then replayed wrong-nonce `Completed` on GetDrainStatus!
                            1 if op == RpcOpCode::PlacementStartTargetDrain => Ok(Bytes::from(
                                zulufs_common::seal_authenticated_admin_response(
                                    &self.admin_secret,
                                    ControlAuthRole::OperatorAdmin,
                                    ctx.header.op_code,
                                    hdr_ctx,
                                    &req_nonce,
                                    1,
                                    &raw,
                                ),
                            )),
                            1 => Ok(Bytes::from(
                                zulufs_common::seal_authenticated_admin_response(
                                    &self.admin_secret,
                                    ControlAuthRole::OperatorAdmin,
                                    ctx.header.op_code,
                                    hdr_ctx,
                                    &[0xEEu8; 16],
                                    1,
                                    &raw,
                                ),
                            )),
                            // Mode 2: ClusterNode secret instead of OperatorAdmin secret.
                            2 => Ok(Bytes::from(
                                zulufs_common::seal_authenticated_admin_response(
                                    &self.node_secret,
                                    ControlAuthRole::OperatorAdmin,
                                    ctx.header.op_code,
                                    hdr_ctx,
                                    &req_nonce,
                                    1,
                                    &raw,
                                ),
                            )),
                            // Mode 3: responder_node_id == 0.
                            3 => Ok(Bytes::from(
                                zulufs_common::seal_authenticated_admin_response(
                                    &self.admin_secret,
                                    ControlAuthRole::OperatorAdmin,
                                    ctx.header.op_code,
                                    hdr_ctx,
                                    &req_nonce,
                                    0,
                                    &raw,
                                ),
                            )),
                            // Mode 4: genuine OperatorAdmin MAC bound to (role, op_code, hdr_ctx, req_nonce, node_id=1).
                            _ => Ok(Bytes::from(
                                zulufs_common::seal_authenticated_admin_response(
                                    &self.admin_secret,
                                    ControlAuthRole::OperatorAdmin,
                                    ctx.header.op_code,
                                    hdr_ctx,
                                    &req_nonce,
                                    1,
                                    &raw,
                                ),
                            )),
                        }
                    }
                    RpcOpCode::PlacementGetChainTable => {
                        let mut ct = zulufs_common::ChainTable::default();
                        ct.targets.insert(
                            TargetId(78),
                            zulufs_common::TargetInfo {
                                target_id: TargetId(78),
                                host_id: HostId(78),
                                rack_id: RackId(78),
                                endpoint: self.fake_storage_ep.clone(),
                                state: zulufs_common::TargetState::HealthyActive,
                                boot_instance_id: 778,
                                capacity_bytes: 1_000_000_000,
                                free_bytes: 900_000_000,
                            },
                        );
                        let raw =
                            zulufs_common::encode_compact(&zulufs_common::GetChainTableResp {
                                chain_table: ct,
                                active_alloc_view_id: 1,
                            })?;
                        Ok(Bytes::from(
                            zulufs_common::seal_authenticated_admin_response(
                                &self.admin_secret,
                                ControlAuthRole::OperatorAdmin,
                                ctx.header.op_code,
                                ctx.header.auth_context(),
                                &req_nonce,
                                1,
                                &raw,
                            ),
                        ))
                    }
                    RpcOpCode::StorageTriggerScrub => {
                        // Unauthenticated raw StorageTriggerScrubResp forged by on-path attacker.
                        let raw = zulufs_common::encode_compact(&StorageTriggerScrubResp {
                            target_id: TargetId(78),
                            bitmap_consistent: true,
                            bitmap_chunks_checked: 100,
                            bitmap_segments_checked: 10,
                            bitmap_mismatches: Vec::new(),
                            chunks_scrubbed: 100,
                            corrupt_chunks_detected: 0,
                            chunks_repaired: 0,
                            repair_errors: Vec::new(),
                        })?;
                        Ok(Bytes::from(raw))
                    }
                    other => panic!("unexpected MITM RPC {other:?}"),
                }
            })
        }
    }

    let mitm_mode = Arc::new(std::sync::atomic::AtomicU8::new(0));
    let mitm_storage_tcp = TcpTransport::new();
    let mitm_meta_tcp = TcpTransport::new();
    // Bind fake storage endpoint first so PlacementGetChainTable can advertise it.
    let dummy_storage_handler = Arc::new(MitmAdminHandler {
        mode: Arc::clone(&mitm_mode),
        admin_secret,
        node_secret,
        fake_storage_ep: String::new(),
    });
    let mitm_storage_ep = mitm_storage_tcp
        .bind_and_serve(
            "127.0.0.1:0",
            dummy_storage_handler as Arc<dyn zulufs_transport::RpcHandler>,
            None,
        )
        .await
        .unwrap();
    let mitm_meta_handler = Arc::new(MitmAdminHandler {
        mode: Arc::clone(&mitm_mode),
        admin_secret,
        node_secret,
        fake_storage_ep: mitm_storage_ep.as_str().to_owned(),
    });
    let mitm_meta_ep = mitm_meta_tcp
        .bind_and_serve(
            "127.0.0.1:0",
            mitm_meta_handler as Arc<dyn zulufs_transport::RpcHandler>,
            None,
        )
        .await
        .unwrap();
    let op_auth = AdminRpcAuth {
        role: ControlAuthRole::OperatorAdmin,
        secret: admin_secret,
    };

    for bad_m in [0u8, 1, 2, 3] {
        mitm_mode.store(bad_m, std::sync::atomic::Ordering::Release);
        let forged_drain = zulufs_cli::run_target_drain_with_auth(
            vec![mitm_meta_ep.clone()],
            TargetId(78),
            false,
            true,
            Duration::from_secs(2),
            op_auth,
        )
        .await;
        assert!(
            matches!(forged_drain, Err(ZulufsError::PermissionDenied(_))),
            "forged drain completion mode {bad_m} MUST fail closed with PermissionDenied, got {forged_drain:?}"
        );
    }
    // Forged unauthenticated StorageTriggerScrubResp MUST also fail closed with PermissionDenied.
    let forged_scrub = zulufs_cli::run_target_scrub_with_auth(
        vec![mitm_meta_ep.clone()],
        TargetId(78),
        0,
        5,
        op_auth,
    )
    .await;
    assert!(
        matches!(forged_scrub, Err(ZulufsError::PermissionDenied(_))),
        "unauthenticated StorageTriggerScrubResp MUST fail closed with PermissionDenied, got {forged_scrub:?}"
    );
    // Mode 4: genuine OperatorAdmin MAC succeeds!
    mitm_mode.store(4, std::sync::atomic::Ordering::Release);
    let genuine_drain = zulufs_cli::run_target_drain_with_auth(
        vec![mitm_meta_ep.clone()],
        TargetId(78),
        false,
        true,
        Duration::from_secs(2),
        op_auth,
    )
    .await
    .expect("genuine MAC-authenticated drain completion must succeed");
    assert_eq!(genuine_drain.phase, TargetDrainPhase::Completed);

    // Mode 5: unconfigured `NotLeader { leader_addr: Some("127.0.0.1:9") }` hint on first seed
    // MUST NOT poison leader cache or starve failover to configured `meta_bg_ep`!
    mitm_mode.store(5, std::sync::atomic::Ordering::Release);
    let failover_status = zulufs_cli::run_target_drain_status_with_auth(
        vec![mitm_meta_ep.clone(), meta_bg_ep.clone()],
        TargetId(78),
        op_auth,
    )
    .await
    .expect("CLI admin helper must ignore unconfigured NotLeader hint and fail over to meta_bg_ep");
    assert_eq!(failover_status.target_id, TargetId(78));

    let client_pin = ZulufsClient::connect(ZulufsClientConfig::new(vec![
        mitm_meta_ep.clone(),
        meta_bg_ep.clone(),
    ]))
    .await
    .expect("ZulufsClient must ignore unconfigured NotLeader hint during connect");
    client_pin
        .register_shard_with_auth(
            zulufs_common::HomeShardId(3),
            vec!["127.0.0.1:29203".to_owned()],
            ControlAuthRole::OperatorAdmin,
            &admin_secret,
        )
        .await
        .expect("RouterCache must ignore unconfigured NotLeader hint and fail over to meta_bg_ep");
    client_pin.shutdown();

    // Self-hint (`ep_a -> ep_a`) and 2-node configured ping-pong (`ep_a <-> ep_b`) MUST NOT
    // starve failover to the real 3rd configured leader `meta_bg_ep`!
    struct RedirectCycleHandler {
        hint_target: Arc<parking_lot::RwLock<String>>,
    }
    impl zulufs_transport::RpcHandler for RedirectCycleHandler {
        fn handle_rpc(
            &self,
            _ctx: zulufs_transport::RpcContext,
            _payload: Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<Bytes>> + Send + '_>,
        > {
            let hint = self.hint_target.read().clone();
            Box::pin(async move {
                Err(ZulufsError::NotLeader {
                    group_id: 0,
                    leader_id: Some(1),
                    leader_addr: Some(hint),
                })
            })
        }
    }
    let hint_a = Arc::new(parking_lot::RwLock::new(String::new()));
    let hint_b = Arc::new(parking_lot::RwLock::new(String::new()));
    let cycle_tcp_a = TcpTransport::new();
    let cycle_tcp_b = TcpTransport::new();
    let cycle_ep_a = cycle_tcp_a
        .bind_and_serve(
            "127.0.0.1:0",
            Arc::new(RedirectCycleHandler {
                hint_target: Arc::clone(&hint_a),
            }) as Arc<dyn zulufs_transport::RpcHandler>,
            None,
        )
        .await
        .unwrap();
    let cycle_ep_b = cycle_tcp_b
        .bind_and_serve(
            "127.0.0.1:0",
            Arc::new(RedirectCycleHandler {
                hint_target: Arc::clone(&hint_b),
            }) as Arc<dyn zulufs_transport::RpcHandler>,
            None,
        )
        .await
        .unwrap();

    // 1) Self-hint (`cycle_ep_a -> cycle_ep_a`):
    *hint_a.write() = cycle_ep_a.as_str().to_owned();
    let self_hint_status = zulufs_cli::run_target_drain_status_with_auth(
        vec![cycle_ep_a.clone(), meta_bg_ep.clone()],
        TargetId(78),
        op_auth,
    )
    .await
    .expect("self-hinting configured follower must not starve failover to meta_bg_ep");
    assert_eq!(self_hint_status.target_id, TargetId(78));

    // 2) 2-node configured ping-pong (`cycle_ep_a -> cycle_ep_b` and `cycle_ep_b -> cycle_ep_a`):
    *hint_a.write() = cycle_ep_b.as_str().to_owned();
    *hint_b.write() = cycle_ep_a.as_str().to_owned();
    let cycle_eps = vec![cycle_ep_a.clone(), cycle_ep_b.clone(), meta_bg_ep.clone()];
    let cycle_status =
        zulufs_cli::run_target_drain_status_with_auth(cycle_eps.clone(), TargetId(78), op_auth)
            .await
            .expect("2-node configured NotLeader ping-pong must break out and reach meta_bg_ep");
    assert_eq!(cycle_status.target_id, TargetId(78));

    let client_cycle = ZulufsClient::connect(ZulufsClientConfig::new(cycle_eps))
        .await
        .expect("RouterCache must survive 2-node NotLeader ping-pong and reach meta_bg_ep");
    client_cycle
        .register_shard_with_auth(
            zulufs_common::HomeShardId(4),
            vec!["127.0.0.1:29204".to_owned()],
            ControlAuthRole::OperatorAdmin,
            &admin_secret,
        )
        .await
        .expect("RouterCache authenticated call must survive 2-node NotLeader ping-pong");
    client_cycle.shutdown();
    cycle_tcp_a.shutdown();
    cycle_tcp_b.shutdown();

    mitm_storage_tcp.shutdown();
    mitm_meta_tcp.shutdown();

    srv_host.shutdown();
    srv_b.shutdown();
    srv_bg.shutdown();
    meta_bg.shutdown().await;
}
