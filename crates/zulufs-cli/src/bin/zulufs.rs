//! `zulufs` administrative and M1 engine micro-benchmark CLI.

#[cfg(all(target_os = "linux", feature = "jemalloc"))]
#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Args, Parser, Subcommand};
use zulufs_cli::{
    Acceptance4dConfig, Acceptance4dSuite, CodecBenchConfig, EngineBenchConfig,
    ImportStormBenchConfig, connect_admin_client, emit_cli_report, format_acceptance_4d_table,
    format_codec_bench_table, format_engine_bench_table, format_fsck_table,
    format_import_storm_table, init_cli_tracing, run_acceptance_4d_bench, run_codec_micro_bench,
    run_engine_micro_bench, run_import_storm_bench, run_online_fsck,
};
use zulufs_common::{HomeShardId, InodeId};
use zulufs_transport::EndpointAddr;

#[derive(Debug, Parser)]
#[command(
    name = "zulufs",
    about = "ZuluFS administrative, fsck, quota, trash, and benchmark CLI"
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
    /// Run online consistency checker & double-verified orphan chunk reclaimer.
    Fsck(FsckArgs),
    /// Manage per-directory byte and inode quotas (`EDQUOT`).
    Quota {
        #[command(subcommand)]
        action: QuotaCommand,
    },
    /// Inspect, restore, or purge delayed-trash (`--trash-hours`) entries.
    Trash {
        #[command(subcommand)]
        action: TrashCommand,
    },
}

#[derive(Debug, Args)]
struct FsckArgs {
    /// Comma-separated MetaServer endpoints (e.g. `127.0.0.1:7001`).
    #[arg(long, value_delimiter = ',', required = true)]
    meta: Vec<String>,
    /// Double-verify and reclaim orphan storage chunks.
    #[arg(long)]
    repair: bool,
    /// Emit structured JSON instead of a human-readable table.
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Subcommand)]
enum QuotaCommand {
    /// Set or update byte/inode limits on a directory inode.
    Set {
        #[arg(long, value_delimiter = ',', required = true)]
        meta: Vec<String>,
        #[arg(long)]
        dir_ino: u64,
        #[arg(long, default_value_t = 0)]
        max_bytes: u64,
        #[arg(long, default_value_t = 0)]
        max_inodes: u64,
    },
    /// Query current quota usage and limits on a directory inode.
    Get {
        #[arg(long, value_delimiter = ',', required = true)]
        meta: Vec<String>,
        #[arg(long)]
        dir_ino: u64,
    },
}

#[derive(Debug, Subcommand)]
enum TrashCommand {
    /// List active delayed-trash items on a shard.
    List {
        #[arg(long, value_delimiter = ',', required = true)]
        meta: Vec<String>,
        #[arg(long, default_value_t = 0)]
        shard: u16,
    },
    /// Restore a trashed item back to its original parent directory.
    Restore {
        #[arg(long, value_delimiter = ',', required = true)]
        meta: Vec<String>,
        #[arg(long, default_value_t = 0)]
        shard: u16,
        #[arg(long)]
        op_id: u64,
    },
    /// Purge a specific trash item (`--op-id`) or all expired trash items on a shard.
    Purge {
        #[arg(long, value_delimiter = ',', required = true)]
        meta: Vec<String>,
        #[arg(long, default_value_t = 0)]
        shard: u16,
        #[arg(long)]
        op_id: Option<u64>,
    },
}

#[derive(Debug, Subcommand)]
enum BenchCommand {
    /// Run M1 KvEngine + ChunkEngine micro-benchmarks and architectural invariant self-checks.
    Engine(EngineBenchArgs),
    /// Run M4 16-worker `import torch` ENOENT storm and 64 KiB random-read USRBIO vs FUSE bench.
    ImportStorm(ImportStormArgs),
    /// Run M5 4D Acceptance Benchmark Suite (`usrbio-fio`, `mdtest`, `dlio`, `chunkkv-chaos`).
    #[command(name = "acceptance-4d")]
    Acceptance4d(Acceptance4dArgs),
    /// Run compact binary codec vs `serde_json` CPU and `RocksDB` SST/`BlockCache` micro-benchmark.
    Codec(CodecBenchArgs),
}

#[derive(Debug, Args)]
struct CodecBenchArgs {
    /// Iterations per hot-path RPC/metadata encode+decode loop.
    #[arg(long, default_value_t = 2_000)]
    iterations: usize,
    /// Number of metadata records inserted into `RocksDbEngine` for SST/`BlockCache` comparison.
    #[arg(long, default_value_t = 2_000)]
    rocksdb_records: usize,
    /// Emit structured JSON instead of a human-readable table.
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct Acceptance4dArgs {
    /// Target acceptance suite (`all`, `usrbio-fio`, `mdtest`, `dlio`, `chunkkv-chaos`).
    #[arg(long, value_enum, default_value_t = Acceptance4dSuite::All)]
    suite: Acceptance4dSuite,
    /// Emit structured JSON instead of a human-readable table.
    #[arg(long)]
    json: bool,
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
        TopCommand::Bench {
            target: BenchCommand::Acceptance4d(args),
        } => {
            let cfg = Acceptance4dConfig {
                suite: args.suite,
                ..Acceptance4dConfig::default()
            };
            emit_cli_report(
                run_acceptance_4d_bench(&cfg).await,
                args.json,
                format_acceptance_4d_table,
                |r| r.all_passed,
                "4D acceptance benchmark failed",
                "one or more 4D acceptance suites FAILED",
            )
        }
        TopCommand::Bench {
            target: BenchCommand::Codec(args),
        } => {
            let cfg = CodecBenchConfig {
                iterations: args.iterations,
                rocksdb_records: args.rocksdb_records,
            };
            emit_cli_report(
                run_codec_micro_bench(&cfg).await,
                args.json,
                format_codec_bench_table,
                |r| r.all_passed,
                "codec benchmark failed",
                "compact binary codec did not beat JSON on CPU or RocksDB footprint",
            )
        }
        TopCommand::Fsck(args) => {
            let eps = args
                .meta
                .iter()
                .map(|s| EndpointAddr::from(s.as_str()))
                .collect();
            emit_cli_report(
                run_online_fsck(eps, args.repair).await,
                args.json,
                format_fsck_table,
                |r| r.healthy,
                "online fsck failed",
                "orphan storage chunks detected (re-run with --repair)",
            )
        }
        TopCommand::Quota { action } => match action {
            QuotaCommand::Set {
                meta,
                dir_ino,
                max_bytes,
                max_inodes,
            } => {
                let eps = meta
                    .iter()
                    .map(|s| EndpointAddr::from(s.as_str()))
                    .collect();
                let Ok(client) = connect_admin_client(eps).await else {
                    eprintln!("error: failed to connect to MetaServer");
                    return ExitCode::FAILURE;
                };
                let res = client
                    .set_dir_quota(InodeId::from_raw(dir_ino), max_bytes, max_inodes)
                    .await;
                client.shutdown();
                match res {
                    Ok(q) => {
                        println!("{}", serde_json::to_string_pretty(&q).unwrap_or_default());
                        ExitCode::SUCCESS
                    }
                    Err(e) => {
                        eprintln!("error: set quota failed: {e}");
                        ExitCode::FAILURE
                    }
                }
            }
            QuotaCommand::Get { meta, dir_ino } => {
                let eps = meta
                    .iter()
                    .map(|s| EndpointAddr::from(s.as_str()))
                    .collect();
                let Ok(client) = connect_admin_client(eps).await else {
                    eprintln!("error: failed to connect to MetaServer");
                    return ExitCode::FAILURE;
                };
                let res = client.get_dir_quota(InodeId::from_raw(dir_ino)).await;
                client.shutdown();
                match res {
                    Ok(q) => {
                        println!("{}", serde_json::to_string_pretty(&q).unwrap_or_default());
                        ExitCode::SUCCESS
                    }
                    Err(e) => {
                        eprintln!("error: get quota failed: {e}");
                        ExitCode::FAILURE
                    }
                }
            }
        },
        TopCommand::Trash { action } => match action {
            TrashCommand::List { meta, shard } => {
                let eps = meta
                    .iter()
                    .map(|s| EndpointAddr::from(s.as_str()))
                    .collect();
                let Ok(client) = connect_admin_client(eps).await else {
                    eprintln!("error: failed to connect to MetaServer");
                    return ExitCode::FAILURE;
                };
                let res = client.list_trash(HomeShardId(shard)).await;
                client.shutdown();
                match res {
                    Ok(r) => {
                        println!("{}", serde_json::to_string_pretty(&r).unwrap_or_default());
                        ExitCode::SUCCESS
                    }
                    Err(e) => {
                        eprintln!("error: list trash failed: {e}");
                        ExitCode::FAILURE
                    }
                }
            }
            TrashCommand::Restore { meta, shard, op_id } => {
                let eps = meta
                    .iter()
                    .map(|s| EndpointAddr::from(s.as_str()))
                    .collect();
                let Ok(client) = connect_admin_client(eps).await else {
                    eprintln!("error: failed to connect to MetaServer");
                    return ExitCode::FAILURE;
                };
                let res = client.restore_trash(HomeShardId(shard), op_id).await;
                client.shutdown();
                match res {
                    Ok(ino) => {
                        println!("restored inode {:?}", ino);
                        ExitCode::SUCCESS
                    }
                    Err(e) => {
                        eprintln!("error: restore trash failed: {e}");
                        ExitCode::FAILURE
                    }
                }
            }
            TrashCommand::Purge { meta, shard, op_id } => {
                let eps = meta
                    .iter()
                    .map(|s| EndpointAddr::from(s.as_str()))
                    .collect();
                let Ok(client) = connect_admin_client(eps).await else {
                    eprintln!("error: failed to connect to MetaServer");
                    return ExitCode::FAILURE;
                };
                let res = client.purge_trash(HomeShardId(shard), op_id).await;
                client.shutdown();
                match res {
                    Ok(n) => {
                        println!("purged {n} trash entries");
                        ExitCode::SUCCESS
                    }
                    Err(e) => {
                        eprintln!("error: purge trash failed: {e}");
                        ExitCode::FAILURE
                    }
                }
            }
        },
    }
}
