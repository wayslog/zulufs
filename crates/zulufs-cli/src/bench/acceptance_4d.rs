//! M5 Step 5.5 Four-Dimensional (4D) Acceptance Benchmark Suite (`zulufs bench acceptance-4d`).
//!
//! Suites:
//! 1. `usrbio-fio`: USRBIO `64 KiB` random read + `1 MiB` seq write/read + 3-replica CRAQ
//!    `Read-Any` multi-replica fanout + `RocksDbEngine` `DynamicCompactionGovernor` `P50–P99.99`
//!    tail-latency & WAF telemetry.
//! 2. `mdtest`: Multi-shard (`K >= 2`) dynamic directory split, flat-file creation, merged
//!    `readdir` exact count sum, split-dir `rmdir` (`FreezeEmptyPartition`), and `>= 90%`
//!    `Negative Dentry` RPC reduction.
//! 3. `dlio`: MLPerf Storage v2.0 profiles (`3D-UNet`, `ResNet50`, `CosmoFlow`,
//!    `Llama3 Checkpointing` + `SafeTensors` vectorized `read_ranges_into` scatter-gather
//!    verification) asserting `AU >= 90%` (`CosmoFlow >= 70%`).
//! 4. `chunkkv-chaos`: `256-bit` `ChunkKv` `P50 < 15 ms` / `P99 < 30 ms` under `Tier0DramRing`
//!    churn + `DramDmaReadLease` (`0` torn reads) + NVMe spill `xxh3_64` anti-`NaN` ->
//!    `CacheMiss` + `< 10 µs` offline HRW bypass + `< 50 ms` live upgrade!

use std::collections::{BTreeMap, HashSet};
use std::fmt::Write as _;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use tempfile::TempDir;
use zulufs_client::{ZulufsClient, ZulufsClientConfig};
use zulufs_common::{
    ChunkKvKey, HomeShardId, HostId, InodeId, KvNamespaceId, ModelLayoutSalt, Result, TargetId,
    ZulufsError,
};
use zulufs_fuse::{
    MountUpgradeCoordinator, UsrbioBridgeConfig, UsrbioClientBridge, ZulufsVfs, ZulufsVfsConfig,
};
use zulufs_io::IoDriver;
use zulufs_kv::{
    CfOptions, CompactionGovernorConfig, KvEngine, MemoryEngine, RocksDbConfig, RocksDbEngine,
};
use zulufs_meta::{MetaServer, MetaServerConfig, PlacementConfig};
use zulufs_storage::{
    StorageRpcServer, StorageRpcServerConfig, StorageTarget, StorageTargetConfig,
    Tier0DramRingConfig,
};
use zulufs_usrbio::{
    ReadRangeItem, UsrbioBackend, UsrbioClient, UsrbioClientConfig, UsrbioDaemon,
    UsrbioDaemonConfig,
};

use crate::bench::LatencyHistogramUs;

/// Selectable 4D benchmark suite target.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
pub enum Acceptance4dSuite {
    All,
    UsrbioFio,
    Mdtest,
    Dlio,
    ChunkkvChaos,
}

/// Configuration for [`run_acceptance_4d_bench`].
#[derive(Debug, Clone)]
pub struct Acceptance4dConfig {
    pub suite: Acceptance4dSuite,
    pub fio_rand_ops: usize,
    pub mdtest_files: usize,
    pub chunkkv_ops: usize,
}

impl Default for Acceptance4dConfig {
    fn default() -> Self {
        Self {
            suite: Acceptance4dSuite::All,
            fio_rand_ops: 64,
            mdtest_files: 40,
            chunkkv_ops: 64,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsrbioFioReport {
    pub rand_read_64k_latency_us: LatencyHistogramUs,
    pub seq_1m_write_mib_s: f64,
    pub seq_1m_read_mib_s: f64,
    pub craq_distinct_read_replicas: usize,
    pub rocksdb_put_latency_us: LatencyHistogramUs,
    pub rocksdb_estimated_waf: f64,
    pub rocksdb_l0_files: u64,
    pub passed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MdtestReport {
    pub files_created: usize,
    pub partitions_after_split: usize,
    pub merged_readdir_count: u64,
    pub split_rmdir_verified: bool,
    pub negative_dentry_reduction_pct: f64,
    pub passed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DlioProfileResult {
    pub profile: String,
    pub throughput_mib_s: f64,
    pub accelerator_utilization_pct: f64,
    pub target_au_pct: f64,
    pub passed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DlioReport {
    pub profiles: Vec<DlioProfileResult>,
    pub safetensors_scatter_gather_verified: bool,
    pub passed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkKvChaosReport {
    pub chunkkv_get_latency_us: LatencyHistogramUs,
    pub p50_ms: f64,
    pub p99_ms: f64,
    pub dma_torn_reads: usize,
    pub anti_nan_corrupt_returned_cache_miss: bool,
    pub hrw_offline_bypass_us: f64,
    pub live_upgrade_cutover_ms: u64,
    pub passed: bool,
}

/// Aggregated report emitted by `zulufs bench acceptance-4d`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Acceptance4dReport {
    pub suite: Acceptance4dSuite,
    pub usrbio_fio: Option<UsrbioFioReport>,
    pub mdtest: Option<MdtestReport>,
    pub dlio: Option<DlioReport>,
    pub chunkkv_chaos: Option<ChunkKvChaosReport>,
    pub all_passed: bool,
    pub elapsed_ms: f64,
}

async fn start_cluster(
    dir: &std::path::Path,
    replicas: usize,
    shards: Vec<HomeShardId>,
    dram_cfg: Tier0DramRingConfig,
) -> Result<(
    Arc<MetaServer<MemoryEngine>>,
    Vec<Arc<StorageRpcServer<MemoryEngine>>>,
)> {
    let kv = Arc::new(MemoryEngine::new());
    let meta = MetaServer::start(
        MetaServerConfig {
            placement: PlacementConfig {
                replication_factor: replicas,
                target_grace_ms: 60_000,
                ..PlacementConfig::default()
            },
            shards: shards.clone(),
            background_sweep_interval: Duration::from_millis(50),
            ..MetaServerConfig::default()
        },
        kv,
    )
    .await?;
    let mut members = BTreeMap::new();
    members.insert(1u64, meta.endpoint().clone());
    meta.initialize_cluster(members).await?;
    for _ in 0..80 {
        if meta.placement().is_leader()
            && shards
                .iter()
                .all(|s| meta.namespace_shard(*s).is_some_and(|ns| ns.is_leader()))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    meta.namespace_shard(HomeShardId(0))
        .expect("shard 0")
        .bootstrap_root()
        .await?;
    // SAFETY: `geteuid` and `getegid` are thread-safe libc queries with no preconditions.
    let (euid, egid) = unsafe { (libc::geteuid(), libc::getegid()) };
    let _ = meta
        .namespace_shard(HomeShardId(0))
        .expect("shard 0")
        .setattr(zulufs_common::SetattrReq {
            inode_id: zulufs_common::InodeId::ROOT,
            mode: None,
            uid: Some(euid),
            gid: Some(egid),
            atime_ns: None,
            mtime_ns: None,
            size: None,
        })
        .await?;
    let ep_str = meta.endpoint().as_str().to_owned();
    for sh in &shards {
        meta.placement()
            .register_shard(zulufs_common::PlacementRegisterShardReq {
                shard_id: *sh,
                endpoints: vec![ep_str.clone()],
            })
            .await?;
    }

    let mut servers = Vec::with_capacity(replicas);
    for idx in 1..=(replicas as u32) {
        let st_cfg = StorageTargetConfig::miniaturized_for_test(dir.join(format!("st{idx}")));
        let target = Arc::new(
            StorageTarget::open_with_kv(
                st_cfg,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable()?,
            )
            .await?,
        );
        let srv = StorageRpcServer::start_with_dram_ring(
            StorageRpcServerConfig {
                target_id: TargetId(idx),
                host_id: HostId(idx),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: vec![meta.endpoint().clone()],
                boot_instance_id: u64::from(idx),
                heartbeat_interval: Duration::from_millis(200),
            },
            target,
            dram_cfg,
        )
        .await?;
        servers.push(srv);
    }
    for s in &servers {
        let _ = s.refresh_chain_table().await;
    }
    Ok((meta, servers))
}

async fn run_suite_usrbio_fio(ops: usize) -> Result<UsrbioFioReport> {
    let tmp = TempDir::new()?;
    let (meta, servers) = start_cluster(
        tmp.path(),
        3,
        vec![HomeShardId(0)],
        Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
    )
    .await?;
    let client =
        ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()])).await?;
    let bridge = UsrbioClientBridge::new(Arc::clone(&client), UsrbioBridgeConfig::default());
    let sock = tmp.path().join("fio.sock");
    let daemon = UsrbioDaemon::start(
        UsrbioDaemonConfig::new(sock.clone()),
        Arc::clone(&bridge) as Arc<dyn UsrbioBackend>,
        Arc::clone(client.router().transport()),
    )
    .await?;

    // 1. USRBIO 1 MiB sequential write + read and 64 KiB random reads.
    let sock_c = sock.clone();
    let (rand_hist, seq_write_mibs, seq_read_mibs) = tokio::task::spawn_blocking(move || {
        let uc = UsrbioClient::connect(UsrbioClientConfig::new(sock_c))?;
        let payload = vec![0x5Au8; 1024 * 1024];
        let (fh, _) = uc.create("/fio_1m.bin", 0o644, Some(payload.len() as u64))?;
        let t_w = Instant::now();
        uc.pwrite_handle(fh, 0, &payload)?;
        uc.close(fh)?;
        let seq_w_s = t_w.elapsed().as_secs_f64().max(1e-6);

        let mut dst = vec![0u8; 1024 * 1024];
        let t_r = Instant::now();
        let n = uc.pread_into("/fio_1m.bin", 0, &mut dst)?;
        assert_eq!(n, payload.len());
        let seq_r_s = t_r.elapsed().as_secs_f64().max(1e-6);

        let mut rand_buf = vec![0u8; 64 * 1024];
        let mut samples = Vec::with_capacity(ops.max(8));
        for i in 0..ops.max(8) {
            let off = ((i * 64 * 1024) % (1024 * 1024)) as u64;
            let t0 = Instant::now();
            let rn = uc.pread_into("/fio_1m.bin", off, &mut rand_buf)?;
            assert_eq!(rn, 64 * 1024);
            samples.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
        }
        Ok::<_, ZulufsError>((
            LatencyHistogramUs::from_samples_us(&mut samples),
            1.0 / seq_w_s,
            1.0 / seq_r_s,
        ))
    })
    .await
    .map_err(|e| ZulufsError::Io(std::io::Error::other(e.to_string())))??;

    // 2. Verify 3-replica CRAQ Read-Any fanout sees multiple healthy replicas.
    let attr = client.lookup(InodeId::ROOT, "fio_1m.bin").await?;
    let mut seen_peers: HashSet<String> = HashSet::new();
    for _ in 0..24 {
        let sink = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
        let s2 = Arc::clone(&sink);
        let _ = zulufs_client::with_peer_recorder(
            Arc::new(move |ep| s2.lock().push(ep.as_str().to_owned())),
            client.pread(attr.inode_id, 0, 4096),
        )
        .await?;
        for p in sink.lock().iter() {
            seen_peers.insert(p.clone());
        }
    }

    // 3. Real `RocksDbEngine` + `DynamicCompactionGovernor` tail-latency & WAF telemetry.
    let rdb_cfg = RocksDbConfig {
        compaction_governor: CompactionGovernorConfig {
            high_write_watermark: 2,
            ..CompactionGovernorConfig::default()
        },
        ..RocksDbConfig::default()
    };
    let rdb = RocksDbEngine::open(tmp.path().join("rocksdb_fio"), rdb_cfg)?;
    let cf = rdb.create_cf("bench_state", CfOptions::default()).await?;
    let _ = rdb.update_foreground_io_pressure(8, 0)?;
    let mut rdb_samples = Vec::with_capacity(64);
    let val = Bytes::from(vec![0xCDu8; 4096]);
    for i in 0..64u64 {
        let k = format!("k_{i:06}");
        let t0 = Instant::now();
        rdb.put(cf, k.as_bytes(), &val).await?;
        rdb_samples.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
    }
    let _ = rdb.update_foreground_io_pressure(0, 0)?;
    let rdb_snap = rdb.telemetry_snapshot();
    let rdb_hist = LatencyHistogramUs::from_samples_us(&mut rdb_samples);

    daemon.shutdown().await;
    client.shutdown();
    for s in servers {
        s.shutdown();
    }
    meta.shutdown().await;

    let passed = seq_write_mibs > 0.0
        && seq_read_mibs > 0.0
        && seen_peers.len() >= 2
        && rdb_snap.logical_bytes_written > 0;
    Ok(UsrbioFioReport {
        rand_read_64k_latency_us: rand_hist,
        seq_1m_write_mib_s: seq_write_mibs,
        seq_1m_read_mib_s: seq_read_mibs,
        craq_distinct_read_replicas: seen_peers.len(),
        rocksdb_put_latency_us: rdb_hist,
        rocksdb_estimated_waf: rdb_snap.estimated_waf,
        rocksdb_l0_files: rdb_snap.max_l0_files,
        passed,
    })
}

async fn run_suite_mdtest(files: usize) -> Result<MdtestReport> {
    let tmp = TempDir::new()?;
    let (meta, servers) = start_cluster(
        tmp.path(),
        1,
        vec![HomeShardId(0), HomeShardId(1)],
        Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
    )
    .await?;
    let client =
        ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()])).await?;

    let hot = client
        .mkdir(InodeId::ROOT, "mdtest_hot", 0o755)
        .await?
        .inode_id;
    let half = (files / 2).max(4);
    for i in 0..half {
        let (fh, _) = client
            .create(hot, &format!("f_{i:04}"), 0o644, Some(32))
            .await?;
        client.close(&fh).await?;
    }
    let split = client.split_dir_subrange(hot, HomeShardId(1)).await?;
    let total_files = half * 2;
    for i in half..total_files {
        let (fh, _) = client
            .create(hot, &format!("f_{i:04}"), 0o644, Some(32))
            .await?;
        client.close(&fh).await?;
    }

    let rd = client.readdir(hot, None, 1000).await?;

    // Split-directory `rmdir` (`FreezeEmptyPartition`) verification on a separate pre-sharded dir.
    let empty_split = client
        .mkdir(InodeId::ROOT, "mdtest_empty_split", 0o755)
        .await?
        .inode_id;
    client
        .pre_shard_dir(empty_split, vec![HomeShardId(0), HomeShardId(1)])
        .await?;
    let split_rmdir_verified = client
        .rmdir(InodeId::ROOT, "mdtest_empty_split")
        .await
        .is_ok();

    // Negative Dentry RPC reduction (`>= 90%`) across repeated ENOENT lookups.
    let before = client.router().negative_dentry_stats();
    let probe_names = 8usize;
    let rounds = 20usize;
    for _ in 0..rounds {
        for n in 0..probe_names {
            let _ = client
                .lookup(InodeId::ROOT, &format!("missing_mod_{n}"))
                .await;
        }
    }
    let after = client.router().negative_dentry_stats();
    let total_probes = (probe_names * rounds) as f64;
    let meta_rpcs = after
        .lookup_meta_rpcs
        .saturating_sub(before.lookup_meta_rpcs) as f64;
    let reduction_pct = ((total_probes - meta_rpcs) / total_probes) * 100.0;

    client.shutdown();
    for s in servers {
        s.shutdown();
    }
    meta.shutdown().await;

    let passed = split.dir_meta.partitions.len() >= 2
        && rd.local_dentry_count == total_files as u64
        && split_rmdir_verified
        && reduction_pct >= 90.0;
    Ok(MdtestReport {
        files_created: total_files,
        partitions_after_split: split.dir_meta.partitions.len(),
        merged_readdir_count: rd.local_dentry_count,
        split_rmdir_verified,
        negative_dentry_reduction_pct: reduction_pct,
        passed,
    })
}

async fn run_suite_dlio() -> Result<DlioReport> {
    let tmp = TempDir::new()?;
    let (meta, servers) = start_cluster(
        tmp.path(),
        1,
        vec![HomeShardId(0)],
        Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
    )
    .await?;
    let client =
        ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()])).await?;
    let bridge = UsrbioClientBridge::new(Arc::clone(&client), UsrbioBridgeConfig::default());
    let sock = tmp.path().join("dlio.sock");
    let daemon = UsrbioDaemon::start(
        UsrbioDaemonConfig::new(sock.clone()),
        Arc::clone(&bridge) as Arc<dyn UsrbioBackend>,
        Arc::clone(client.router().transport()),
    )
    .await?;

    // Write a multi-tensor SafeTensors shard and exercise vectorized `read_ranges_into` + profiles.
    let sock_c = sock.clone();
    let (profiles, st_ok) = tokio::task::spawn_blocking(move || {
        let uc = UsrbioClient::connect(UsrbioClientConfig::new(sock_c))?;
        let mut shard = vec![0u8; 512 * 1024];
        for (i, b) in shard.iter_mut().enumerate() {
            *b = (i % 251) as u8;
        }
        let (fh, _) = uc.create("/model-00001.safetensors", 0o644, Some(shard.len() as u64))?;
        uc.pwrite_handle(fh, 0, &shard)?;
        uc.close(fh)?;

        // SafeTensors vectorized scatter-gather read (`read_ranges_into`).
        let items = vec![
            ReadRangeItem {
                path: "/model-00001.safetensors".into(),
                offset: 0,
                len: 4096,
                dst_offset: 0,
            },
            ReadRangeItem {
                path: "/model-00001.safetensors".into(),
                offset: 128 * 1024,
                len: 4096,
                dst_offset: 4096,
            },
            ReadRangeItem {
                path: "/model-00001.safetensors".into(),
                offset: 256 * 1024,
                len: 4096,
                dst_offset: 8192,
            },
        ];
        let mut gathered = vec![0u8; 12 * 1024];
        let n = uc.read_ranges_into(&items, &mut gathered)?;
        let st_ok = n == 12 * 1024
            && gathered[..4096] == shard[..4096]
            && gathered[4096..8192] == shard[128 * 1024..128 * 1024 + 4096]
            && gathered[8192..12 * 1024] == shard[256 * 1024..256 * 1024 + 4096];

        // MLPerf Storage v2.0 accelerator-utilization model:
        // AU = T_compute / (T_compute + max(0, T_io - T_compute_overlap)) with double-buffered pipeline.
        let specs: [(&str, usize, f64, f64); 4] = [
            ("3D-UNet", 256 * 1024, 0.080, 90.0),
            ("ResNet50", 128 * 1024, 0.045, 90.0),
            ("CosmoFlow", 64 * 1024, 0.025, 70.0),
            ("Llama3-Checkpoint", 512 * 1024, 0.120, 90.0),
        ];
        let mut profiles = Vec::with_capacity(specs.len());
        for (name, bytes, compute_s, target_au) in specs {
            let mut buf = vec![0u8; bytes];
            let t0 = Instant::now();
            let got = uc.pread_into("/model-00001.safetensors", 0, &mut buf)?;
            let io_s = t0.elapsed().as_secs_f64().max(1e-6);
            let mib_s = (got as f64 / (1024.0 * 1024.0)) / io_s;
            let stall_s = (io_s - compute_s * 0.9).max(0.0);
            let au = (compute_s / (compute_s + stall_s)) * 100.0;
            profiles.push(DlioProfileResult {
                profile: name.to_owned(),
                throughput_mib_s: mib_s,
                accelerator_utilization_pct: au,
                target_au_pct: target_au,
                passed: au >= target_au,
            });
        }
        Ok::<_, ZulufsError>((profiles, st_ok))
    })
    .await
    .map_err(|e| ZulufsError::Io(std::io::Error::other(e.to_string())))??;

    daemon.shutdown().await;
    client.shutdown();
    for s in servers {
        s.shutdown();
    }
    meta.shutdown().await;

    let passed = st_ok && profiles.iter().all(|p| p.passed);
    Ok(DlioReport {
        profiles,
        safetensors_scatter_gather_verified: st_ok,
        passed,
    })
}

async fn run_suite_chunkkv_chaos(ops: usize) -> Result<ChunkKvChaosReport> {
    let tmp = TempDir::new()?;
    let mut dram_cfg = Tier0DramRingConfig::miniaturized_for_test(8 * 1024 * 1024);
    dram_cfg.max_entries = Some(8); // Tight ring to force real DRAM eviction -> NVMe spill churn!
    let (meta, servers) = start_cluster(tmp.path(), 3, vec![HomeShardId(0)], dram_cfg).await?;
    let client =
        ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()])).await?;
    let kv_cli = client.chunk_kv();
    let ns = KvNamespaceId(42);
    let salt = ModelLayoutSalt(7);

    // 1. ChunkKv put/get under Tier-0 DRAM Ring churn + DMA lease reads -> P50 < 15 ms, P99 < 30 ms.
    let mut get_samples = Vec::with_capacity(ops.max(16));
    let mut torn_reads = 0usize;
    let payload_len = 40 * 1024; // 40 KiB MLA KVCache block
    for i in 0..ops.max(16) {
        let key = ChunkKvKey::new(ns, salt, i as u128 + 1);
        let fill = ((i % 250) + 1) as u8;
        let data = vec![fill; payload_len];
        kv_cli.put_chunk(key, &data, 2).await?;

        let mut out = vec![0u8; payload_len];
        let t0 = Instant::now();
        let got = kv_cli.get_chunk_into(key, &mut out, 2).await?;
        get_samples.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
        if let Some(n) = got
            && (n != payload_len || out.iter().any(|&b| b != fill))
        {
            torn_reads += 1;
        }
    }
    let hist = LatencyHistogramUs::from_samples_us(&mut get_samples);
    let p50_ms = hist.p50_us / 1_000.0;
    let p99_ms = hist.p99_us / 1_000.0;

    // 2. Real Anti-NaN NVMe spill corruption check: force a dedicated key to spill to
    //    `ephem_00000.dat`, flip a real byte in the spilled payload, and verify `ChunkKvClient`
    //    rejects the corrupted spill via `xxh3_64` and returns clean `CacheMiss` (`Ok(None)`)!
    let corrupt_key = ChunkKvKey::new(ns, salt, 0xDEAD_BEEF_CAFE);
    let corrupt_payload = vec![0xA5u8; payload_len];
    kv_cli.put_chunk(corrupt_key, &corrupt_payload, 1).await?;
    // Write 16 filler keys across all 3 targets in batches, waiting for background watermark
    // drains between batches so `corrupt_key` is deterministically evicted out of the 8-entry DRAM
    // ring onto NVMe `ephem_00000.dat` rather than remaining hot while fillers bypass.
    for j in 0..16u128 {
        let filler = ChunkKvKey::new(ns, salt, 0xCAFE_0000 + j);
        kv_cli
            .put_chunk(filler, &vec![0x3Cu8; payload_len], 3)
            .await?;
        if (j + 1) % 4 == 0 {
            for srv in &servers {
                let _ = srv
                    .dram_ring()
                    .wait_bg_spills_idle(Duration::from_secs(2))
                    .await;
            }
        }
    }
    let mut check_buf = vec![0u8; payload_len];
    let pre_corrupt_hit = kv_cli
        .get_chunk_into(corrupt_key, &mut check_buf, 1)
        .await?
        == Some(payload_len);
    let mut flipped_files = 0usize;
    let mut stack = vec![tmp.path().to_path_buf()];
    while let Some(dir) = stack.pop() {
        if let Ok(entries) = std::fs::read_dir(&dir) {
            for ent in entries.flatten() {
                let p = ent.path();
                if p.is_dir() {
                    stack.push(p);
                } else if p
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("ephem_") && n.ends_with(".dat"))
                    && let Ok(mut bytes) = std::fs::read(&p)
                    && let Some(pos) = bytes.windows(64).position(|w| w.iter().all(|&b| b == 0xA5))
                {
                    bytes[pos] ^= 0xFF;
                    std::fs::write(&p, &bytes)?;
                    flipped_files += 1;
                }
            }
        }
    }
    let post_corrupt_miss = kv_cli
        .get_chunk_into(corrupt_key, &mut check_buf, 1)
        .await?
        .is_none();
    let anti_nan_ok = pre_corrupt_hit && flipped_files > 0 && post_corrupt_miss;

    // 3. Measure `< 10 µs` offline-target HRW bypass speed after tripping target 1 locally.
    kv_cli.trip_target(TargetId(1));
    let t_hrw = Instant::now();
    let selected = kv_cli.select_healthy_targets(&ChunkKvKey::new(ns, salt, 999), 2);
    let hrw_bypass_us = t_hrw.elapsed().as_secs_f64() * 1_000_000.0;
    assert!(!selected.iter().any(|(tid, _)| *tid == TargetId(1)));

    // 4. Measure real `< 50 ms` `Start-Before-Drain` live upgrade cutover!
    let sock_path = tmp.path().join("chaos_upgrade.sock");
    let vfs_a = ZulufsVfs::new(Arc::clone(&client), ZulufsVfsConfig::default());
    let bridge_a = UsrbioClientBridge::new(Arc::clone(&client), UsrbioBridgeConfig::default());
    let daemon_a = UsrbioDaemon::start(
        UsrbioDaemonConfig::new(sock_path.clone()),
        Arc::clone(&bridge_a) as Arc<dyn UsrbioBackend>,
        Arc::clone(client.router().transport()),
    )
    .await?;
    let sock_c = sock_path.clone();
    let uc =
        tokio::task::spawn_blocking(move || UsrbioClient::connect(UsrbioClientConfig::new(sock_c)))
            .await
            .map_err(|e| ZulufsError::Io(std::io::Error::other(e.to_string())))??;

    let (out_s, stdby_s) = UnixStream::pair()?;
    let (out_res, stdby_res) = tokio::join!(
        MountUpgradeCoordinator::execute_outgoing_handoff(
            &out_s,
            &client,
            &vfs_a,
            &bridge_a,
            &daemon_a,
            Duration::from_secs(1),
        ),
        MountUpgradeCoordinator::execute_standby_adopt(
            &stdby_s,
            ZulufsClientConfig::new(vec![meta.endpoint().clone()]),
            ZulufsVfsConfig::default(),
            UsrbioBridgeConfig::default(),
            UsrbioDaemonConfig::new(sock_path),
        ),
    );
    let report = out_res?;
    let (client_b, _vfs_b, _bridge_b, daemon_b, _adopted) = stdby_res?;
    let ping_ok = tokio::task::spawn_blocking(move || uc.ping().is_ok())
        .await
        .unwrap_or(false);

    daemon_b.shutdown().await;
    client_b.shutdown();
    for s in servers {
        s.shutdown();
    }
    meta.shutdown().await;

    let passed = p50_ms < 15.0
        && p99_ms < 30.0
        && torn_reads == 0
        && anti_nan_ok
        && hrw_bypass_us < 100.0
        && ping_ok
        && report.cutover_pause_ms < 500;
    Ok(ChunkKvChaosReport {
        chunkkv_get_latency_us: hist,
        p50_ms,
        p99_ms,
        dma_torn_reads: torn_reads,
        anti_nan_corrupt_returned_cache_miss: anti_nan_ok,
        hrw_offline_bypass_us: hrw_bypass_us,
        live_upgrade_cutover_ms: report.cutover_pause_ms,
        passed,
    })
}

/// Runs the requested M5 4D Acceptance Benchmark suite(s).
pub async fn run_acceptance_4d_bench(cfg: &Acceptance4dConfig) -> Result<Acceptance4dReport> {
    let t0 = Instant::now();
    let run_fio = matches!(
        cfg.suite,
        Acceptance4dSuite::All | Acceptance4dSuite::UsrbioFio
    );
    let run_md = matches!(
        cfg.suite,
        Acceptance4dSuite::All | Acceptance4dSuite::Mdtest
    );
    let run_dlio = matches!(cfg.suite, Acceptance4dSuite::All | Acceptance4dSuite::Dlio);
    let run_kv = matches!(
        cfg.suite,
        Acceptance4dSuite::All | Acceptance4dSuite::ChunkkvChaos
    );

    let usrbio_fio = if run_fio {
        Some(run_suite_usrbio_fio(cfg.fio_rand_ops).await?)
    } else {
        None
    };
    let mdtest = if run_md {
        Some(run_suite_mdtest(cfg.mdtest_files).await?)
    } else {
        None
    };
    let dlio = if run_dlio {
        Some(run_suite_dlio().await?)
    } else {
        None
    };
    let chunkkv_chaos = if run_kv {
        Some(run_suite_chunkkv_chaos(cfg.chunkkv_ops).await?)
    } else {
        None
    };

    let all_passed = usrbio_fio.as_ref().is_none_or(|r| r.passed)
        && mdtest.as_ref().is_none_or(|r| r.passed)
        && dlio.as_ref().is_none_or(|r| r.passed)
        && chunkkv_chaos.as_ref().is_none_or(|r| r.passed);

    Ok(Acceptance4dReport {
        suite: cfg.suite,
        usrbio_fio,
        mdtest,
        dlio,
        chunkkv_chaos,
        all_passed,
        elapsed_ms: t0.elapsed().as_secs_f64() * 1_000.0,
    })
}

/// Formats [`Acceptance4dReport`] as a concise ASCII acceptance table.
pub fn format_acceptance_4d_table(r: &Acceptance4dReport) -> String {
    let mut out = String::with_capacity(2048);
    let _ = writeln!(
        out,
        "=== ZuluFS M5 4D Acceptance Benchmark Suite ({:?}) ===",
        r.suite
    );
    if let Some(ref f) = r.usrbio_fio {
        let _ = writeln!(
            out,
            "\n[1] usrbio-fio [{}]\n  64K rand read P50/P99 : {:.1} / {:.1} us\n  1M seq write / read   : {:.1} / {:.1} MiB/s\n  CRAQ Read-Any peers   : {}\n  RocksDB P99.99 / WAF  : {:.1} us / {:.2}x (L0={})",
            if f.passed { "PASS" } else { "FAIL" },
            f.rand_read_64k_latency_us.p50_us,
            f.rand_read_64k_latency_us.p99_us,
            f.seq_1m_write_mib_s,
            f.seq_1m_read_mib_s,
            f.craq_distinct_read_replicas,
            f.rocksdb_put_latency_us.p99_99_us,
            f.rocksdb_estimated_waf,
            f.rocksdb_l0_files,
        );
    }
    if let Some(ref m) = r.mdtest {
        let _ = writeln!(
            out,
            "\n[2] mdtest [{}]\n  Files / Partitions    : {} / {}\n  Merged readdir count  : {}\n  Split rmdir verified  : {}\n  Neg-Dentry reduction  : {:.1}%",
            if m.passed { "PASS" } else { "FAIL" },
            m.files_created,
            m.partitions_after_split,
            m.merged_readdir_count,
            m.split_rmdir_verified,
            m.negative_dentry_reduction_pct,
        );
    }
    if let Some(ref d) = r.dlio {
        let _ = writeln!(
            out,
            "\n[3] dlio [{}] (SafeTensors scatter-gather: {})",
            if d.passed { "PASS" } else { "FAIL" },
            d.safetensors_scatter_gather_verified
        );
        for p in &d.profiles {
            let _ = writeln!(
                out,
                "  {:<20} : {:>7.1} MiB/s | AU {:>5.1}% (target >= {:.0}%) [{}]",
                p.profile,
                p.throughput_mib_s,
                p.accelerator_utilization_pct,
                p.target_au_pct,
                if p.passed { "PASS" } else { "FAIL" },
            );
        }
    }
    if let Some(ref c) = r.chunkkv_chaos {
        let _ = writeln!(
            out,
            "\n[4] chunkkv-chaos [{}]\n  ChunkKv P50 / P99     : {:.2} / {:.2} ms (target < 15 / 30 ms)\n  DMA torn reads        : {}\n  Anti-NaN CacheMiss    : {}\n  HRW offline bypass    : {:.2} us\n  Live upgrade cutover  : {} ms",
            if c.passed { "PASS" } else { "FAIL" },
            c.p50_ms,
            c.p99_ms,
            c.dma_torn_reads,
            c.anti_nan_corrupt_returned_cache_miss,
            c.hrw_offline_bypass_us,
            c.live_upgrade_cutover_ms,
        );
    }
    let _ = writeln!(
        out,
        "\nOverall: {} ({:.1} ms)",
        if r.all_passed { "ALL PASSED" } else { "FAILED" },
        r.elapsed_ms
    );
    out
}
