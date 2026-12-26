//! `zulufs` administrative and M1 engine micro-benchmark CLI.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Args, Parser, Subcommand};
use zulufs_cli::{
    EngineBenchConfig, ImportStormBenchConfig, emit_cli_report, format_engine_bench_table,
    format_import_storm_table, init_cli_tracing, run_engine_micro_bench, run_import_storm_bench,
};

#[derive(Debug, Parser)]
#[command(
    name = "zulufs",
    about = "ZuluFS CLI and M1 engine micro-benchmark suite"
)]
struct Cli {
    #[command(subcommand)]
    command: TopCommand,
}

#[derive(Debug, Subcommand)]
enum TopCommand {
    /// Run ZuluFS micro-benchmarks.
    Bench {
        #[command(subcommand)]
        target: BenchCommand,
    },
}

#[derive(Debug, Subcommand)]
enum BenchCommand {
    /// Run M1 KvEngine + ChunkEngine micro-benchmarks and architectural invariant self-checks.
    Engine(EngineBenchArgs),
    /// Run M4 16-worker `import torch` ENOENT storm and 64 KiB random-read USRBIO vs FUSE bench.
    ImportStorm(ImportStormArgs),
}

#[derive(Debug, Args)]
struct ImportStormArgs {
    /// Number of concurrent workers probing missing `sys.path` modules.
    #[arg(long, default_value_t = 16)]
    workers: usize,
    /// Number of distinct missing module filenames probed per round.
    #[arg(long, default_value_t = 16)]
    missing_names: usize,
    /// Number of probe rounds per worker.
    #[arg(long, default_value_t = 4)]
    rounds: usize,
    /// Number of 64 KiB random reads for USRBIO vs FUSE comparison.
    #[arg(long, default_value_t = 256)]
    rand_read_ops: usize,
    /// Emit structured JSON instead of a human-readable table.
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct EngineBenchArgs {
    /// Working directory for benchmark data (uses an auto-cleaned TempDir when omitted).
    #[arg(long)]
    dir: Option<PathBuf>,
    /// Number of 64 MiB slabs per virtual slice / segment (1..=256).
    #[arg(long, default_value_t = 8)]
    slabs_per_slice: u32,
    /// Number of operations per latency/IOPS benchmark.
    #[arg(long, default_value_t = 2_000)]
    ops: usize,
    /// Number of runtime worker contexts mapped M:1 over virtual slices.
    #[arg(long, default_value_t = 4)]
    workers: usize,
    /// Emit structured JSON instead of a human-readable table.
    #[arg(long)]
    json: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
    init_cli_tracing();

    let cli = Cli::parse();
    match cli.command {
        TopCommand::Bench {
            target: BenchCommand::Engine(args),
        } => {
            let cfg = EngineBenchConfig {
                dir: args.dir,
                slabs_per_slice: args.slabs_per_slice,
                ops: args.ops,
                workers: args.workers,
                ..EngineBenchConfig::default()
            };
            emit_cli_report(
                run_engine_micro_bench(&cfg).await,
                args.json,
                format_engine_bench_table,
                |r| r.all_invariants_passed,
                "engine benchmark failed",
                "one or more M1 invariant self-checks FAILED",
            )
        }
        TopCommand::Bench {
            target: BenchCommand::ImportStorm(args),
        } => {
            let cfg = ImportStormBenchConfig {
                workers: args.workers,
                missing_names: args.missing_names,
                rounds: args.rounds,
                rand_read_ops: args.rand_read_ops,
            };
            emit_cli_report(
                run_import_storm_bench(&cfg).await,
                args.json,
                format_import_storm_table,
                |r| r.all_passed,
                "import-storm benchmark failed",
                "negative dentry RPC reduction below 90% target",
            )
        }
    }
}
