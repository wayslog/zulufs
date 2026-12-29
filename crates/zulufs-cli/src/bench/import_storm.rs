//! M4 `import torch` Negative-Dentry storm & `64 KiB` random-read `USRBIO` vs FUSE benchmark
//! (`zulufs bench import-storm`, `ADR-0006`, `ADR-0004`).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tempfile::TempDir;
use zulufs_client::{L1CacheConfig, ZulufsClient, ZulufsClientConfig};
use zulufs_common::{HostId, InodeId, Result, TargetId, ZulufsError};
use zulufs_fuse::{UsrbioBridgeConfig, UsrbioClientBridge, ZulufsVfs, ZulufsVfsConfig};
use zulufs_io::IoDriver;
use zulufs_kv::MemoryEngine;
use zulufs_meta::{MetaServer, MetaServerConfig, PlacementConfig};
use zulufs_storage::{
    StorageRpcServer, StorageRpcServerConfig, StorageTarget, StorageTargetConfig,
};
use zulufs_usrbio::{
    UsrbioBackend, UsrbioClient, UsrbioClientConfig, UsrbioDaemon, UsrbioDaemonConfig,
};

use crate::bench::LatencyHistogramUs;

/// Configuration for `zulufs bench import-storm`.
#[derive(Debug, Clone)]
pub struct ImportStormBenchConfig {
    /// Number of concurrent Python worker tasks simulating `import torch` `sys.path` probing.
    pub workers: usize,
    /// Number of distinct missing module filenames probed per round.
    pub missing_names: usize,
    /// Number of sequential probe rounds per worker.
    pub rounds: usize,
    /// Number of `64 KiB` random-read iterations for USRBIO vs FUSE comparison.
    pub rand_read_ops: usize,
}

impl Default for ImportStormBenchConfig {
    fn default() -> Self {
        Self {
            workers: 16,
            missing_names: 16,
            rounds: 4,
            rand_read_ops: 256,
        }
    }
}

/// Structured output for `zulufs bench import-storm`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImportStormBenchReport {
    pub workers: usize,
    pub total_enoent_lookups: u64,
    pub meta_lookup_rpcs_sent: u64,
    pub negative_dentry_rpc_reduction_pct: f64,
    pub negative_dentry_target_pct: f64,
    pub negative_dentry_pass: bool,
    pub rand_read_block_bytes: usize,
    pub rand_read_ops: usize,
    pub usrbio_latency_us: LatencyHistogramUs,
    pub usrbio_mib_s: f64,
    pub fuse_vfs_latency_us: LatencyHistogramUs,
    pub fuse_vfs_mib_s: f64,
    pub usrbio_vs_fuse_speedup: f64,
    pub all_passed: bool,
    pub elapsed_ms: f64,
}

/// Runs the self-contained M4 `import torch` ENOENT storm and `64 KiB` random-read benchmark.
pub async fn run_import_storm_bench(
    cfg: &ImportStormBenchConfig,
) -> Result<ImportStormBenchReport> {
    let t_total = Instant::now();
    let workers = cfg.workers.max(2);
    let missing_names = cfg.missing_names.max(1);
    let rounds = cfg.rounds.max(1);
    let rand_read_ops = cfg.rand_read_ops.max(16);

    let tmp = TempDir::new()?;
    let kv = Arc::new(MemoryEngine::new());
    let mcfg = MetaServerConfig {
        placement: PlacementConfig {
            replication_factor: 1,
            target_grace_ms: 60_000,
            ..PlacementConfig::default()
        },
        ..Default::default()
    };
    let meta = MetaServer::start(mcfg, kv).await?;
    let mut members = BTreeMap::new();
    members.insert(1, meta.endpoint().clone());
    meta.initialize_cluster(members).await?;
    for _ in 0..100 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    meta.namespace().bootstrap_root().await?;

    let mut tcfg = StorageTargetConfig::miniaturized_for_test(tmp.path().join("t1"));
    tcfg.target_id = TargetId(1);
    tcfg.virtual_slices = 2;
    tcfg.workers = 2;
    tcfg.direct_io = false;
    tcfg.sync_wal = false;
    tcfg.sync_data_on_write = false;
    let target = Arc::new(
        StorageTarget::open_with_kv(
            tcfg,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable()?,
        )
        .await?,
    );
    let scfg = StorageRpcServerConfig {
        target_id: TargetId(1),
        host_id: HostId(1),
        bind_addr: "127.0.0.1:0".into(),
        meta_endpoints: vec![meta.endpoint().clone()],
        boot_instance_id: 1,
        heartbeat_interval: Duration::from_millis(250),
    };
    let storage_srv = StorageRpcServer::start_with_dram_ring(
        scfg,
        target,
        zulufs_storage::Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
    )
    .await?;
    storage_srv.refresh_chain_table().await?;

    let mut ccfg = ZulufsClientConfig::new(vec![meta.endpoint().clone()]);
    ccfg.l1_cache = Some(L1CacheConfig::new(tmp.path().join("l1"), 64 * 1024 * 1024));
    ccfg.negative_dentry_ttl = Duration::from_secs(5);
    let client = ZulufsClient::connect(ccfg).await?;
    let vfs = ZulufsVfs::new(Arc::clone(&client), ZulufsVfsConfig::default());
    let bridge = UsrbioClientBridge::new(Arc::clone(&client), UsrbioBridgeConfig::default());
    let sock_path = tmp.path().join("storm.sock");
    let daemon = UsrbioDaemon::start(
        UsrbioDaemonConfig::new(sock_path.clone()),
        Arc::clone(&bridge) as Arc<dyn UsrbioBackend>,
        Arc::clone(client.router().transport()),
    )
    .await?;

    // =========================================================================
    // Phase A: 16-Worker `import torch` ENOENT Storm
    // =========================================================================
    let site_dir = client.mkdir(InodeId::ROOT, "site_packages", 0o755).await?;
    let names: Arc<Vec<String>> = Arc::new(
        (0..missing_names)
            .map(|i| format!("torch_missing_probe_{i}.so"))
            .collect(),
    );

    let rpcs_before = client.router().negative_dentry_stats().lookup_meta_rpcs;
    let mut join_set = tokio::task::JoinSet::new();
    for _ in 0..workers {
        let cl = Arc::clone(&client);
        let dir_ino = site_dir.inode_id;
        let names = Arc::clone(&names);
        join_set.spawn(async move {
            for _ in 0..rounds {
                for name in names.iter() {
                    let res = cl.lookup(dir_ino, name).await;
                    if !matches!(res, Err(ZulufsError::EntryNotFound(_))) {
                        return Err(ZulufsError::InvalidArgument(format!(
                            "expected EntryNotFound for {name}, got {res:?}"
                        )));
                    }
                }
            }
            Ok::<(), ZulufsError>(())
        });
    }
    while let Some(res) = join_set.join_next().await {
        res.map_err(|e| ZulufsError::Io(std::io::Error::other(e.to_string())))??;
    }
    let rpcs_after = client.router().negative_dentry_stats().lookup_meta_rpcs;
    let meta_lookup_rpcs_sent = rpcs_after.saturating_sub(rpcs_before);
    let total_enoent_lookups = (workers * missing_names * rounds) as u64;
    let reduction_pct = if total_enoent_lookups > 0 {
        (1.0 - (meta_lookup_rpcs_sent as f64 / total_enoent_lookups as f64)) * 100.0
    } else {
        0.0
    };
    let negative_dentry_target_pct = 90.0;
    let negative_dentry_pass = reduction_pct >= negative_dentry_target_pct;

    // =========================================================================
    // Phase B: `64 KiB` Random-Read USRBIO vs FUSE (`ZulufsVfs`) Comparison
    // =========================================================================
    let block_bytes = 64 * 1024usize;
    let file_blocks = 32usize; // 2 MiB sealed dataset shard
    let file_size = block_bytes * file_blocks;
    let mut payload = vec![0u8; file_size];
    for (i, b) in payload.iter_mut().enumerate() {
        *b = (i.wrapping_mul(31).wrapping_add(7) & 0xFF) as u8;
    }
    let (fh, _attr) = client
        .create(InodeId::ROOT, "dataset.bin", 0o644, Some(file_size as u64))
        .await?;
    let ino = fh.inode_id;
    client.pwrite(&fh, 0, &payload).await?;
    client.fsync(&fh).await?;
    client.close(&fh).await?;

    // Warm L1 read cache across the shard once.
    let (warm_fh, _) = client.open(ino, false, false, None).await?;
    let _ = client.pread_handle(&warm_fh, 0, file_size).await?;
    client.close(&warm_fh).await?;

    let offsets: Vec<u64> = (0..rand_read_ops)
        .map(|i| (((i * 13 + 5) % file_blocks) * block_bytes) as u64)
        .collect();

    // 1. Measure `ZulufsVfs` (FUSE VFS layer) `64 KiB` random reads.
    let (vfs_fh, _) = vfs.open(ino, false, false, 0).await?;
    let mut fuse_samples = Vec::with_capacity(rand_read_ops);
    let t_fuse = Instant::now();
    for &off in &offsets {
        let t0 = Instant::now();
        let data = vfs.read(vfs_fh, off, block_bytes).await?;
        if data.len() != block_bytes {
            return Err(ZulufsError::Io(std::io::Error::other(
                "short FUSE VFS read in import-storm bench",
            )));
        }
        fuse_samples.push(t0.elapsed().as_secs_f64() * 1e6);
    }
    let fuse_elapsed_s = t_fuse.elapsed().as_secs_f64().max(1e-9);
    vfs.release(vfs_fh).await?;

    // 2. Measure `UsrbioClient` `/dev/shm` ring `64 KiB` random reads on a blocking OS thread.
    let sock_for_thread = sock_path.clone();
    let offsets_for_thread = offsets.clone();
    let (usrbio_samples, usrbio_elapsed_s) = tokio::task::spawn_blocking(move || -> Result<_> {
        let uclient = UsrbioClient::connect(UsrbioClientConfig::new(sock_for_thread))?;
        let (uh, _attr) = uclient.open("/dataset.bin", false, false)?;
        let mut buf = vec![0u8; block_bytes];
        let mut samples = Vec::with_capacity(offsets_for_thread.len());
        let t_u = Instant::now();
        for &off in &offsets_for_thread {
            let t0 = Instant::now();
            let n = uclient.pread_handle_into(uh, off, &mut buf)?;
            if n != block_bytes {
                return Err(ZulufsError::Io(std::io::Error::other(
                    "short USRBIO read in import-storm bench",
                )));
            }
            samples.push(t0.elapsed().as_secs_f64() * 1e6);
        }
        let elapsed_s = t_u.elapsed().as_secs_f64().max(1e-9);
        uclient.close(uh)?;
        uclient.close_session();
        Ok((samples, elapsed_s))
    })
    .await
    .map_err(|e| ZulufsError::Io(std::io::Error::other(e.to_string())))??;

    let total_mib = (rand_read_ops * block_bytes) as f64 / (1024.0 * 1024.0);
    let fuse_vfs_mib_s = total_mib / fuse_elapsed_s;
    let usrbio_mib_s = total_mib / usrbio_elapsed_s;
    let usrbio_vs_fuse_speedup = usrbio_mib_s / fuse_vfs_mib_s.max(1e-9);

    let mut usrbio_samples = usrbio_samples;
    let fuse_vfs_latency_us = LatencyHistogramUs::from_samples_us(&mut fuse_samples);
    let usrbio_latency_us = LatencyHistogramUs::from_samples_us(&mut usrbio_samples);

    daemon.shutdown().await;
    client.shutdown();
    storage_srv.shutdown();
    meta.shutdown().await;

    Ok(ImportStormBenchReport {
        workers,
        total_enoent_lookups,
        meta_lookup_rpcs_sent,
        negative_dentry_rpc_reduction_pct: reduction_pct,
        negative_dentry_target_pct,
        negative_dentry_pass,
        rand_read_block_bytes: block_bytes,
        rand_read_ops,
        usrbio_latency_us,
        usrbio_mib_s,
        fuse_vfs_latency_us,
        fuse_vfs_mib_s,
        usrbio_vs_fuse_speedup,
        all_passed: negative_dentry_pass,
        elapsed_ms: t_total.elapsed().as_secs_f64() * 1000.0,
    })
}

/// Renders [`ImportStormBenchReport`] as a concise ASCII table.
pub fn format_import_storm_table(r: &ImportStormBenchReport) -> String {
    let mut out = String::with_capacity(1024);
    let _ = writeln!(out, "=== ZuluFS M4 Import-Storm & USRBIO Benchmark ===");
    let neg_status = if r.negative_dentry_pass {
        "PASS"
    } else {
        "FAIL"
    };
    let _ = writeln!(
        out,
        "\n[1] Negative Dentry Cache ({} concurrent workers)",
        r.workers
    );
    let _ = writeln!(out, "Total ENOENT Lookups     : {}", r.total_enoent_lookups);
    let _ = writeln!(
        out,
        "Meta Lookup RPCs Sent    : {}",
        r.meta_lookup_rpcs_sent
    );
    let _ = writeln!(
        out,
        "RPC Reduction            : {:.2}% (target >= {:.1}%) [{}]",
        r.negative_dentry_rpc_reduction_pct, r.negative_dentry_target_pct, neg_status
    );

    let _ = writeln!(
        out,
        "\n[2] {} KiB Random Read ({} ops)",
        r.rand_read_block_bytes / 1024,
        r.rand_read_ops
    );
    let _ = writeln!(
        out,
        "{:<24} {:>10} {:>10} {:>10} {:>12}",
        "Data Path", "P50 (us)", "P99 (us)", "Mean (us)", "Throughput"
    );
    let _ = writeln!(out, "{}", "-".repeat(72));
    let _ = writeln!(
        out,
        "{:<24} {:>10.2} {:>10.2} {:>10.2} {:>8.1} MiB/s",
        "USRBIO (/dev/shm ring)",
        r.usrbio_latency_us.p50_us,
        r.usrbio_latency_us.p99_us,
        r.usrbio_latency_us.mean_us,
        r.usrbio_mib_s
    );
    let _ = writeln!(
        out,
        "{:<24} {:>10.2} {:>10.2} {:>10.2} {:>8.1} MiB/s",
        "FUSE VFS (in-process)",
        r.fuse_vfs_latency_us.p50_us,
        r.fuse_vfs_latency_us.p99_us,
        r.fuse_vfs_latency_us.mean_us,
        r.fuse_vfs_mib_s
    );
    let _ = writeln!(
        out,
        "USRBIO / FUSE VFS Ratio  : {:.2}x (elapsed: {:.1} ms)",
        r.usrbio_vs_fuse_speedup, r.elapsed_ms
    );
    out
}
