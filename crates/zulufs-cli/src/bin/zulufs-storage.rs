//! `zulufs-storage` per-drive Storage Target initialization and inspection CLI.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Args, Parser, Subcommand};
use zulufs_cli::{format_storage_inspect_table, init_storage_target, inspect_storage_target};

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
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();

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

    match res {
        Ok(report) => {
            if as_json {
                match serde_json::to_string_pretty(&report) {
                    Ok(s) => println!("{s}"),
                    Err(e) => {
                        eprintln!("error: failed to serialize storage inspect JSON: {e}");
                        return ExitCode::FAILURE;
                    }
                }
            } else {
                print!("{}", format_storage_inspect_table(&report));
            }

            if report.bitmap_consistent {
                ExitCode::SUCCESS
            } else {
                eprintln!("error: online bitmap verification reported mismatches");
                ExitCode::FAILURE
            }
        }
        Err(err) => {
            eprintln!("error: zulufs-storage failed: {err}");
            ExitCode::FAILURE
        }
    }
}
