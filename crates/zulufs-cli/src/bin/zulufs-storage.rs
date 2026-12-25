//! `zulufs-storage` per-drive Storage Target initialization and inspection CLI.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Args, Parser, Subcommand};
use zulufs_cli::{
    emit_cli_report, format_storage_inspect_table, init_cli_tracing, init_storage_target,
    inspect_storage_target,
};

#[derive(Debug, Parser)]
#[command(
    name = "zulufs-storage",
    about = "ZuluFS M1 per-drive StorageTarget initialization and inspection CLI"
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

#[tokio::main]
async fn main() -> ExitCode {
    init_cli_tracing();

    let cli = Cli::parse();
    let (res, as_json) = match cli.command {
        StorageCommand::Init(args) => (
            init_storage_target(&args.data_dir, args.workers).await,
            false,
        ),
        StorageCommand::Inspect(args) => {
            (inspect_storage_target(&args.data_dir).await, args.json)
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
