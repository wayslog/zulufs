//! `zulufs` administrative and M1 engine micro-benchmark CLI.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Args, Parser, Subcommand};
use zulufs_cli::{EngineBenchConfig, format_engine_bench_table, run_engine_micro_bench};

#[derive(Debug, Parser)]
#[command(name = "zulufs", about = "ZuluFS CLI and M1 engine micro-benchmark suite")]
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
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();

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
            match run_engine_micro_bench(&cfg).await {
                Ok(report) => {
                    if args.json {
                        match serde_json::to_string_pretty(&report) {
                            Ok(s) => println!("{s}"),
                            Err(e) => {
                                eprintln!("error: failed to serialize benchmark JSON: {e}");
                                return ExitCode::FAILURE;
                            }
                        }
                    } else {
                        print!("{}", format_engine_bench_table(&report));
                    }

                    if report.all_invariants_passed {
                        ExitCode::SUCCESS
                    } else {
                        eprintln!("error: one or more M1 invariant self-checks FAILED");
                        ExitCode::FAILURE
                    }
                }
                Err(err) => {
                    eprintln!("error: engine benchmark failed: {err}");
                    ExitCode::FAILURE
                }
            }
        }
    }
}
