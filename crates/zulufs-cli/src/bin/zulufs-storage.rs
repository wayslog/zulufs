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
use zulufs_common::{HostId, TargetId};
use zulufs_storage::{
    StorageRpcServer, StorageRpcServerConfig, StorageTarget, StorageTargetConfig,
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
            match StorageRpcServer::start(srv_cfg, target).await {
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
