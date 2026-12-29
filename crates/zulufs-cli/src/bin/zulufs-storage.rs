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
    StorageInitOptions, build_storage_serve_config, emit_cli_report, format_storage_inspect_table,
    init_cli_tracing, init_storage_target_with_options_and_io_mode,
    inspect_storage_target_with_io_mode, wait_for_shutdown_signal,
};
use zulufs_common::{HostId, TargetId};
use zulufs_storage::{
    IoDriverMode, StorageAutonomyConfig, StorageRpcServer, StorageRpcServerConfig, StorageTarget,
    Tier0DramRingConfig,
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
    /// Optional explicit physical drive capacity override in bytes (defaults to `statvfs` probing).
    #[arg(long)]
    capacity_bytes: Option<u64>,
    /// Optional failure-domain RackId persisted in `zulufs_target_manifest.json`.
    #[arg(long)]
    rack_id: Option<u16>,
    /// Explicitly fall back to portable bounded-thread-pool pread/pwrite I/O instead of Linux
    /// io_uring FixedBuffers.
    #[arg(long, default_value_t = false)]
    portable_io: bool,
}

#[derive(Debug, Args)]
struct InspectArgs {
    /// Root directory of an initialized StorageTarget.
    #[arg(long)]
    data_dir: PathBuf,
    /// Emit structured JSON instead of a human-readable table.
    #[arg(long)]
    json: bool,
    /// Explicitly fall back to portable bounded-thread-pool pread/pwrite I/O instead of Linux
    /// io_uring FixedBuffers.
    #[arg(long, default_value_t = false)]
    portable_io: bool,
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
    /// Optional failure-domain RackId (`None` uses manifest or `host_id`).
    #[arg(long)]
    rack_id: Option<u16>,
    /// Optional explicit physical drive capacity override in bytes (defaults to manifest or `statvfs`).
    #[arg(long)]
    capacity_bytes: Option<u64>,
    /// Optional override for number of runtime worker contexts (`None` uses manifest or `4`).
    #[arg(long)]
    workers: Option<usize>,
    /// Explicitly opt into portable bounded-thread-pool pread/pwrite fallback instead of Linux
    /// per-worker io_uring FixedBuffers reactors.
    #[arg(long, default_value_t = false)]
    portable_io: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
    init_cli_tracing();

    let cli = Cli::parse();
    let (res, as_json) = match cli.command {
        StorageCommand::Init(args) => {
            let io_mode = if args.portable_io {
                IoDriverMode::Portable
            } else {
                IoDriverMode::Auto
            };
            (
                init_storage_target_with_options_and_io_mode(
                    &args.data_dir,
                    StorageInitOptions {
                        workers: args.workers,
                        capacity_bytes: args.capacity_bytes,
                        rack_id: args.rack_id,
                    },
                    io_mode,
                )
                .await,
                false,
            )
        }
        StorageCommand::Inspect(args) => {
            let io_mode = if args.portable_io {
                IoDriverMode::Portable
            } else {
                IoDriverMode::Auto
            };
            (
                inspect_storage_target_with_io_mode(&args.data_dir, io_mode).await,
                args.json,
            )
        }
        StorageCommand::Serve(args) => {
            let (mut cfg, rack_id) = match build_storage_serve_config(
                &args.data_dir,
                TargetId(args.target_id),
                args.workers,
                args.capacity_bytes,
                args.rack_id,
            ) {
                Ok(pair) => pair,
                Err(e) => {
                    eprintln!("zulufs-storage serve invalid target configuration: {e}");
                    return ExitCode::FAILURE;
                }
            };
            cfg.io_driver_mode = if args.portable_io {
                tracing::warn!(
                    "zulufs-storage serve starting with explicit --portable-io fallback"
                );
                IoDriverMode::Portable
            } else if cfg!(target_os = "linux") {
                // On Linux production runs, strictly require per-worker io_uring FixedBuffers
                // (failing fast with RLIMIT_MEMLOCK / CAP_IPC_LOCK diagnostics rather than
                // silently degrading to PortableIoDriver).
                IoDriverMode::LinuxUring
            } else {
                IoDriverMode::Auto
            };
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
            let autonomy_cfg = StorageAutonomyConfig {
                rack_id,
                ..StorageAutonomyConfig::default()
            };
            match StorageRpcServer::start_with_autonomy(
                srv_cfg,
                Arc::clone(&target),
                Tier0DramRingConfig::default(),
                autonomy_cfg,
            )
            .await
            {
                Ok(srv) => {
                    tracing::info!(
                        target_id = args.target_id,
                        rack_id = srv.rack_id().0,
                        endpoint = %srv.endpoint(),
                        workers = target.config().workers,
                        io_backend = target.io_backend().as_str(),
                        registered_memlock_bytes = target.total_registered_memlock_bytes(),
                        "zulufs-storage daemon listening"
                    );
                    wait_for_shutdown_signal().await;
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
