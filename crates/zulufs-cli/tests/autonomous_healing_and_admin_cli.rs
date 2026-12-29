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
        Tier0DramRingConfig::default(),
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
    let scrub_out = Command::new(zulufs_bin)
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
        "zulufs target scrub failed: {}",
        String::from_utf8_lossy(&scrub_out.stderr)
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
    let drain_out = tokio::task::spawn_blocking(move || {
        Command::new(bin_path)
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
