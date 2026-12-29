//! `zulufs-storage` per-drive Storage Target initialization, inspection, and network daemon CLI.

#[cfg(all(target_os = "linux", feature = "jemalloc"))]
#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::{Args, Parser, Subcommand};
use zulufs_cli::{
    emit_cli_report, format_storage_inspect_table, init_cli_tracing, init_storage_target,
    inspect_storage_target,
};
use zulufs_common::{DEFAULT_CHUNK_KV_MAX_TTL_MS, HostId, TargetId};
use zulufs_storage::{
    DEFAULT_TIER0_HIGH_WATERMARK_PCT, StorageRpcServer, StorageRpcServerConfig, StorageTarget,
    StorageTargetConfig, Tier0DramRingConfig,
};
use zulufs_transport::EndpointAddr;

#[derive(Debug, Parser)]
#[command(
    name = "zulufs-storage",
    about = "ZuluFS per-drive StorageTarget initialization, inspection, and RPC daemon CLI"
)]
struct Cli {
    #[command(subcommand)]
    command: StorageCommand,
}

#[derive(Debug, Subcommand)]
enum StorageCommand {
    /// Initialize a new per-drive StorageTarget directory and verify online bitmaps.
    Init(InitArgs),
    /// Inspect an existing per-drive StorageTarget, verifying bitmaps and reporting telemetry.
    Inspect(InspectArgs),
    /// Run the networked StorageTarget RPC server + PlacementGroup heartbeat daemon.
    Serve(ServeArgs),
}

#[derive(Debug, Args)]
struct InitArgs {
    /// Root directory for this drive's StorageTarget segments and local RocksDB.
    #[arg(long)]
    data_dir: PathBuf,
    /// Number of runtime worker contexts owning virtual slices M:1.
    #[arg(long, default_value_t = 4)]
    workers: usize,
}

#[derive(Debug, Args)]
struct InspectArgs {
    /// Root directory of an initialized StorageTarget.
    #[arg(long)]
    data_dir: PathBuf,
    /// Emit structured JSON instead of a human-readable table.
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct ServeArgs {
    /// Root directory for this drive's StorageTarget segments and local RocksDB.
    #[arg(long)]
    data_dir: PathBuf,
    /// Listen address (`host:port`) for Control + BulkData lanes.
    #[arg(long, default_value = "127.0.0.1:9101")]
    listen: String,
    /// Comma-separated `zulufs-meta` endpoints (`host:port,...`).
    #[arg(long, value_delimiter = ',')]
    meta_addrs: Vec<String>,
    /// Cluster-unique per-drive TargetId.
    #[arg(long, default_value_t = 1)]
    target_id: u32,
    /// Physical HostId owning this NVMe drive.
    #[arg(long, default_value_t = 1)]
    host_id: u32,
    /// Number of runtime worker contexts owning virtual slices M:1.
    #[arg(long, default_value_t = 4)]
    workers: usize,
    /// Pre-registered Tier-0 DRAM Ring capacity in MiB (multiple of 2 MiB; default 1024 MiB = 1 GiB).
    #[arg(long, default_value_t = 1024)]
    dram_ring_mb: usize,
    /// High watermark percentage (`1..=99`, default `80`) triggering async background NVMe spilling.
    #[arg(long, default_value_t = DEFAULT_TIER0_HIGH_WATERMARK_PCT)]
    dram_high_watermark_pct: u8,
    /// Daemon-configured maximum `ttl_ms` ceiling for ephemeral `Chunk KV` entries (default 24h).
    #[arg(long, default_value_t = DEFAULT_CHUNK_KV_MAX_TTL_MS)]
    chunk_kv_max_ttl_ms: u64,
}

#[tokio::main]
async fn main() -> ExitCode {
    init_cli_tracing();

    let cli = Cli::parse();
    let (res, as_json) = match cli.command {
        StorageCommand::Init(args) => (
            init_storage_target(&args.data_dir, args.workers).await,
            false,
        ),
        StorageCommand::Inspect(args) => (inspect_storage_target(&args.data_dir).await, args.json),
        StorageCommand::Serve(args) => {
            if args.dram_ring_mb < 2 {
                eprintln!("zulufs-storage serve failed: --dram-ring-mb must be >= 2");
                return ExitCode::FAILURE;
            }
            if args.chunk_kv_max_ttl_ms == 0 {
                eprintln!("zulufs-storage serve failed: --chunk-kv-max-ttl-ms must be > 0");
                return ExitCode::FAILURE;
            }
            let Some(cap_bytes) = args
                .dram_ring_mb
                .checked_mul(1024 * 1024)
                .and_then(|b| b.checked_next_multiple_of(2 * 1024 * 1024))
            else {
                eprintln!(
                    "zulufs-storage serve failed: --dram-ring-mb {} overflows addressable bytes",
                    args.dram_ring_mb
                );
                return ExitCode::FAILURE;
            };
            let mut dram_cfg = Tier0DramRingConfig {
                capacity_bytes: cap_bytes,
                high_watermark_pct: args.dram_high_watermark_pct,
                max_ttl_ms: args.chunk_kv_max_ttl_ms,
                ..Tier0DramRingConfig::default()
            };
            if dram_cfg.low_watermark_pct >= dram_cfg.high_watermark_pct {
                dram_cfg.low_watermark_pct = dram_cfg.high_watermark_pct.saturating_sub(20);
            }
            if let Err(e) = dram_cfg.validate() {
                eprintln!("zulufs-storage serve invalid DRAM ring config: {e}");
                return ExitCode::FAILURE;
            }
            let mut cfg = StorageTargetConfig::production(&args.data_dir);
            cfg.target_id = TargetId(args.target_id);
            cfg.workers = args.workers.max(1);
            let target = match StorageTarget::open_rocksdb(cfg).await {
                Ok(t) => Arc::new(t),
                Err(e) => {
                    eprintln!("zulufs-storage serve failed to open StorageTarget: {e}");
                    return ExitCode::FAILURE;
                }
            };
            if args.meta_addrs.is_empty() {
                eprintln!(
                    "WARNING: zulufs-storage serve started without --meta-addrs; TargetLease will remain expired and reject Read-Any RPCs until registered"
                );
            }
            let boot_id = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(1, |d| (d.as_nanos() as u64).max(1));
            let srv_cfg = StorageRpcServerConfig {
                target_id: TargetId(args.target_id),
                host_id: HostId(args.host_id),
                bind_addr: args.listen,
                meta_endpoints: args.meta_addrs.into_iter().map(EndpointAddr).collect(),
                boot_instance_id: boot_id,
                heartbeat_interval: Duration::from_millis(500),
            };
            match StorageRpcServer::start_with_dram_ring(srv_cfg, target, dram_cfg).await {
                Ok(srv) => {
                    tracing::info!(
                        target_id = args.target_id,
                        endpoint = %srv.endpoint(),
                        "zulufs-storage daemon listening"
                    );
                    let _ = tokio::signal::ctrl_c().await;
                    srv.shutdown();
                    return ExitCode::SUCCESS;
                }
                Err(e) => {
                    eprintln!("zulufs-storage serve failed: {e}");
                    return ExitCode::FAILURE;
                }
            }
        }
    };

    emit_cli_report(
        res,
        as_json,
        format_storage_inspect_table,
        |r| r.bitmap_consistent,
        "zulufs-storage failed",
        "online bitmap verification reported mismatches",
    )
}
