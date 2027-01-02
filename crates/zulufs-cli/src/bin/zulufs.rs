//! `zulufs` administrative and M1 engine micro-benchmark CLI.

#[cfg(all(target_os = "linux", feature = "jemalloc"))]
#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use zulufs_cli::{
    Acceptance4dConfig, Acceptance4dSuite, AdminRpcAuth, CodecBenchConfig, EngineBenchConfig,
    ImportStormBenchConfig, connect_admin_client, emit_cli_report, format_acceptance_4d_table,
    format_cluster_status_table, format_codec_bench_table, format_drain_status_table,
    format_engine_bench_table, format_enroll_target_table, format_fsck_table,
    format_import_storm_table, format_pivot_rebuild_table, format_scrub_report_table,
    init_cli_tracing, load_secret_token_from_file_or_env, run_acceptance_4d_bench,
    run_cluster_status_with_auth, run_codec_micro_bench, run_engine_micro_bench,
    run_import_storm_bench, run_online_fsck_with_auth, run_target_drain_status_with_auth,
    run_target_drain_with_auth, run_target_enroll_with_auth, run_target_pivot_rebuild_with_auth,
    run_target_scrub_with_auth, run_target_undrain_with_auth,
};
use zulufs_common::{
    ChainId, EnrollTargetReq, HomeShardId, HostId, InodeId, RackId, TargetId, TryPivotRebuildReq,
    format_target_node_token, format_target_scrub_token,
};
use zulufs_transport::EndpointAddr;

#[derive(Debug, Parser)]
#[command(
    name = "zulufs",
    about = "ZuluFS administrative, cluster, target, fsck, quota, trash, and benchmark CLI"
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
    /// Inspect cluster-wide topology, target 5-state health, CRAQ chains, and AllocView weights.
    Cluster {
        #[command(subcommand)]
        action: ClusterCommand,
    },
    /// Enroll, issue tokens for, drain, undrain, scrub, or pivot-rebuild individual Storage Targets.
    Target {
        #[command(subcommand)]
        action: TargetCommand,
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

#[derive(Debug, Subcommand)]
enum ClusterCommand {
    /// Query cluster-wide Storage Target health, CRAQ chain healing status, and AllocView weights.
    Status {
        /// Comma-separated MetaServer endpoints (e.g. `127.0.0.1:9001`).
        #[arg(long, value_delimiter = ',', required = true)]
        meta: Vec<String>,
        /// Path to operator admin token file (or set `ZULUFS_ADMIN_AUTH_TOKEN`).
        #[arg(long)]
        admin_token_file: Option<PathBuf>,
        /// Emit structured JSON instead of a human-readable table.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum TargetCommand {
    /// Enroll or update a StorageTarget's pinned `(TargetId -> HostId, RackId, endpoint)` identity.
    Enroll {
        #[arg(long, value_delimiter = ',', required = true)]
        meta: Vec<String>,
        #[arg(long)]
        target_id: u32,
        #[arg(long)]
        host_id: u32,
        #[arg(long)]
        rack_id: u16,
        #[arg(long)]
        endpoint: String,
        /// Path to operator admin token file (or set `ZULUFS_ADMIN_AUTH_TOKEN`).
        #[arg(long)]
        admin_token_file: Option<PathBuf>,
        #[arg(long)]
        json: bool,
    },
    /// Issue a target-scoped admission token (`zulufs-target-v1:<64-hex>`) bound to `(TargetId, HostId, RackId, endpoint)`.
    IssueToken {
        /// Path to cluster node secret file (or set `ZULUFS_NODE_AUTH_TOKEN`).
        #[arg(long)]
        node_token_file: Option<PathBuf>,
        #[arg(long)]
        target_id: u32,
        #[arg(long)]
        host_id: u32,
        #[arg(long)]
        rack_id: u16,
        #[arg(long)]
        endpoint: String,
    },
    /// Issue a target-scoped scrub token (`zulufs-scrub-v1:<64-hex>`) bound to `(TargetId, HostId, RackId, endpoint)`.
    IssueScrubToken {
        /// Path to operator admin secret file (or set `ZULUFS_ADMIN_AUTH_TOKEN`).
        #[arg(long)]
        admin_token_file: Option<PathBuf>,
        #[arg(long)]
        target_id: u32,
        #[arg(long)]
        host_id: u32,
        #[arg(long)]
        rack_id: u16,
        #[arg(long)]
        endpoint: String,
    },
    /// Start a preflight-validated non-destructive Target Drain (or `--force` immediate eviction).
    Drain {
        #[arg(long, value_delimiter = ',', required = true)]
        meta: Vec<String>,
        #[arg(long)]
        target_id: u32,
        /// Immediately evict into `EvictedRebuilding` without waiting for preflight 3-replica swap
        /// (requires `--break-glass-token-file` or `ZULUFS_BREAK_GLASS_TOKEN`).
        #[arg(long)]
        force: bool,
        /// Block and poll until all chains have finished migrating off `--target-id`.
        #[arg(long)]
        wait: bool,
        /// Maximum wait timeout in seconds when `--wait` is passed.
        #[arg(long, default_value_t = 600)]
        timeout_secs: u64,
        /// Path to operator admin token file (or set `ZULUFS_ADMIN_AUTH_TOKEN`).
        #[arg(long)]
        admin_token_file: Option<PathBuf>,
        /// Path to break-glass token file required when `--force` is specified (or set `ZULUFS_BREAK_GLASS_TOKEN`).
        #[arg(long)]
        break_glass_token_file: Option<PathBuf>,
        #[arg(long)]
        json: bool,
    },
    /// Cancel an active Target Drain and restore its AllocView allocation weight.
    Undrain {
        #[arg(long, value_delimiter = ',', required = true)]
        meta: Vec<String>,
        #[arg(long)]
        target_id: u32,
        /// Path to operator admin token file (or set `ZULUFS_ADMIN_AUTH_TOKEN`).
        #[arg(long)]
        admin_token_file: Option<PathBuf>,
        #[arg(long)]
        json: bool,
    },
    /// Query live Target Drain migration progress for `--target-id`.
    DrainStatus {
        #[arg(long, value_delimiter = ',', required = true)]
        meta: Vec<String>,
        #[arg(long)]
        target_id: u32,
        /// Path to operator admin token file (or set `ZULUFS_ADMIN_AUTH_TOKEN`).
        #[arg(long)]
        admin_token_file: Option<PathBuf>,
        #[arg(long)]
        json: bool,
    },
    /// Trigger an on-demand online bitmap + CRC32C BackgroundScrubber pass on `--target-id`.
    Scrub {
        #[arg(long, value_delimiter = ',', required = true)]
        meta: Vec<String>,
        #[arg(long)]
        target_id: u32,
        /// Per-chunk throttle sleep in milliseconds (`0` = unthrottled on-demand scan).
        #[arg(long, default_value_t = 0)]
        throttle_ms: u64,
        /// Maximum RPC timeout in seconds (`0` = no timeout limit, default `3600` = `1 h`).
        #[arg(long, default_value_t = 3600)]
        timeout_secs: u64,
        /// Path to operator admin token file (or set `ZULUFS_ADMIN_AUTH_TOKEN`).
        #[arg(long)]
        admin_token_file: Option<PathBuf>,
        #[arg(long)]
        json: bool,
    },
    /// Evaluate an explicit `4-Gate` single-shot mid-rebuild pivot back to a recovered original target.
    PivotRebuild {
        #[arg(long, value_delimiter = ',', required = true)]
        meta: Vec<String>,
        #[arg(long)]
        chain_id: u32,
        #[arg(long)]
        original_target: u32,
        #[arg(long)]
        replacement_target: u32,
        #[arg(long, default_value_t = 0)]
        progress_pct: u8,
        #[arg(long)]
        remaining_bytes: u64,
        #[arg(long, default_value_t = 0)]
        original_delta_bytes: u64,
        /// Path to operator admin token file (or set `ZULUFS_ADMIN_AUTH_TOKEN`).
        #[arg(long)]
        admin_token_file: Option<PathBuf>,
        #[arg(long)]
        json: bool,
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
    /// Path to operator admin token file (or set `ZULUFS_ADMIN_AUTH_TOKEN`).
    #[arg(long)]
    admin_token_file: Option<PathBuf>,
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
        /// Path to operator admin token file (or set `ZULUFS_ADMIN_AUTH_TOKEN`).
        #[arg(long)]
        admin_token_file: Option<PathBuf>,
    },
    /// Query current quota usage and limits on a directory inode.
    Get {
        #[arg(long, value_delimiter = ',', required = true)]
        meta: Vec<String>,
        #[arg(long)]
        dir_ino: u64,
        /// Path to operator admin token file (or set `ZULUFS_ADMIN_AUTH_TOKEN`).
        #[arg(long)]
        admin_token_file: Option<PathBuf>,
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
        /// Path to operator admin token file (or set `ZULUFS_ADMIN_AUTH_TOKEN`).
        #[arg(long)]
        admin_token_file: Option<PathBuf>,
    },
    /// Restore a trashed item back to its original parent directory.
    Restore {
        #[arg(long, value_delimiter = ',', required = true)]
        meta: Vec<String>,
        #[arg(long, default_value_t = 0)]
        shard: u16,
        #[arg(long)]
        op_id: u64,
        /// Path to operator admin token file (or set `ZULUFS_ADMIN_AUTH_TOKEN`).
        #[arg(long)]
        admin_token_file: Option<PathBuf>,
    },
    /// Purge a specific trash item (`--op-id`) or all expired trash items on a shard.
    Purge {
        #[arg(long, value_delimiter = ',', required = true)]
        meta: Vec<String>,
        #[arg(long, default_value_t = 0)]
        shard: u16,
        #[arg(long)]
        op_id: Option<u64>,
        /// Path to operator admin token file (or set `ZULUFS_ADMIN_AUTH_TOKEN`).
        #[arg(long)]
        admin_token_file: Option<PathBuf>,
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
        TopCommand::Cluster { action } => match action {
            ClusterCommand::Status {
                meta,
                admin_token_file,
                json,
            } => {
                let eps = meta
                    .iter()
                    .map(|s| EndpointAddr::from(s.as_str()))
                    .collect();
                let res =
                    match AdminRpcAuth::resolve_for_cli(admin_token_file.as_deref(), None, false) {
                        Ok(auth) => run_cluster_status_with_auth(eps, auth).await,
                        Err(e) => Err(e),
                    };
                emit_cli_report(
                    res,
                    json,
                    format_cluster_status_table,
                    |_| true,
                    "cluster status query failed",
                    "cluster status reported failure",
                )
            }
        },
        TopCommand::Target { action } => match action {
            TargetCommand::Enroll {
                meta,
                target_id,
                host_id,
                rack_id,
                endpoint,
                admin_token_file,
                json,
            } => {
                let eps = meta
                    .iter()
                    .map(|s| EndpointAddr::from(s.as_str()))
                    .collect();
                let req = EnrollTargetReq {
                    target_id: TargetId(target_id),
                    host_id: HostId(host_id),
                    rack_id: RackId(rack_id),
                    endpoint: endpoint.trim().to_owned(),
                };
                let res =
                    match AdminRpcAuth::resolve_for_cli(admin_token_file.as_deref(), None, false) {
                        Ok(auth) => run_target_enroll_with_auth(eps, req, auth).await,
                        Err(e) => Err(e),
                    };
                emit_cli_report(
                    res,
                    json,
                    format_enroll_target_table,
                    |_| true,
                    "target enroll failed",
                    "target enroll reported failure",
                )
            }
            TargetCommand::IssueToken {
                node_token_file,
                target_id,
                host_id,
                rack_id,
                endpoint,
            } => {
                match load_secret_token_from_file_or_env(
                    node_token_file.as_deref(),
                    "ZULUFS_NODE_AUTH_TOKEN",
                    "cluster node (--node-token-file)",
                ) {
                    Ok(node_secret) => {
                        let tok = format_target_node_token(
                            &node_secret,
                            TargetId(target_id),
                            HostId(host_id),
                            RackId(rack_id),
                            endpoint.trim(),
                        );
                        println!("{tok}");
                        ExitCode::SUCCESS
                    }
                    Err(e) => {
                        eprintln!("error: target issue-token failed: {e}");
                        ExitCode::FAILURE
                    }
                }
            }
            TargetCommand::IssueScrubToken {
                admin_token_file,
                target_id,
                host_id,
                rack_id,
                endpoint,
            } => {
                match load_secret_token_from_file_or_env(
                    admin_token_file.as_deref(),
                    "ZULUFS_ADMIN_AUTH_TOKEN",
                    "operator admin (--admin-token-file)",
                ) {
                    Ok(admin_secret) => {
                        let tok = format_target_scrub_token(
                            &admin_secret,
                            TargetId(target_id),
                            HostId(host_id),
                            RackId(rack_id),
                            endpoint.trim(),
                        );
                        println!("{tok}");
                        ExitCode::SUCCESS
                    }
                    Err(e) => {
                        eprintln!("error: target issue-scrub-token failed: {e}");
                        ExitCode::FAILURE
                    }
                }
            }
            TargetCommand::Drain {
                meta,
                target_id,
                force,
                wait,
                timeout_secs,
                admin_token_file,
                break_glass_token_file,
                json,
            } => {
                let eps = meta
                    .iter()
                    .map(|s| EndpointAddr::from(s.as_str()))
                    .collect();
                let res = match AdminRpcAuth::resolve_for_cli(
                    admin_token_file.as_deref(),
                    break_glass_token_file.as_deref(),
                    force,
                ) {
                    Ok(auth) => {
                        run_target_drain_with_auth(
                            eps,
                            TargetId(target_id),
                            force,
                            wait,
                            Duration::from_secs(timeout_secs.max(1)),
                            auth,
                        )
                        .await
                    }
                    Err(e) => Err(e),
                };
                emit_cli_report(
                    res,
                    json,
                    format_drain_status_table,
                    |_| true,
                    "target drain failed",
                    "target drain reported failure",
                )
            }
            TargetCommand::Undrain {
                meta,
                target_id,
                admin_token_file,
                json,
            } => {
                let eps = meta
                    .iter()
                    .map(|s| EndpointAddr::from(s.as_str()))
                    .collect();
                let res =
                    match AdminRpcAuth::resolve_for_cli(admin_token_file.as_deref(), None, false) {
                        Ok(auth) => {
                            run_target_undrain_with_auth(eps, TargetId(target_id), auth).await
                        }
                        Err(e) => Err(e),
                    };
                emit_cli_report(
                    res,
                    json,
                    format_drain_status_table,
                    |_| true,
                    "target undrain failed",
                    "target undrain reported failure",
                )
            }
            TargetCommand::DrainStatus {
                meta,
                target_id,
                admin_token_file,
                json,
            } => {
                let eps = meta
                    .iter()
                    .map(|s| EndpointAddr::from(s.as_str()))
                    .collect();
                let res =
                    match AdminRpcAuth::resolve_for_cli(admin_token_file.as_deref(), None, false) {
                        Ok(auth) => {
                            run_target_drain_status_with_auth(eps, TargetId(target_id), auth).await
                        }
                        Err(e) => Err(e),
                    };
                emit_cli_report(
                    res,
                    json,
                    format_drain_status_table,
                    |_| true,
                    "target drain-status failed",
                    "target drain-status reported failure",
                )
            }
            TargetCommand::Scrub {
                meta,
                target_id,
                throttle_ms,
                timeout_secs,
                admin_token_file,
                json,
            } => {
                let eps = meta
                    .iter()
                    .map(|s| EndpointAddr::from(s.as_str()))
                    .collect();
                let res =
                    match AdminRpcAuth::resolve_for_cli(admin_token_file.as_deref(), None, false) {
                        Ok(auth) => {
                            run_target_scrub_with_auth(
                                eps,
                                TargetId(target_id),
                                throttle_ms,
                                timeout_secs,
                                auth,
                            )
                            .await
                        }
                        Err(e) => Err(e),
                    };
                emit_cli_report(
                    res,
                    json,
                    format_scrub_report_table,
                    |r| r.bitmap_consistent && r.repair_errors.is_empty(),
                    "target scrub failed",
                    "target scrub reported bitmap mismatches or unrecoverable chunk errors",
                )
            }
            TargetCommand::PivotRebuild {
                meta,
                chain_id,
                original_target,
                replacement_target,
                progress_pct,
                remaining_bytes,
                original_delta_bytes,
                admin_token_file,
                json,
            } => {
                let eps = meta
                    .iter()
                    .map(|s| EndpointAddr::from(s.as_str()))
                    .collect();
                let req = TryPivotRebuildReq {
                    chain_id: ChainId(chain_id),
                    original_target: TargetId(original_target),
                    replacement_target: TargetId(replacement_target),
                    replacement_progress_pct: progress_pct,
                    replacement_remaining_bytes: remaining_bytes,
                    original_delta_bytes,
                };
                let res =
                    match AdminRpcAuth::resolve_for_cli(admin_token_file.as_deref(), None, false) {
                        Ok(auth) => run_target_pivot_rebuild_with_auth(eps, req, auth).await,
                        Err(e) => Err(e),
                    };
                emit_cli_report(
                    res,
                    json,
                    format_pivot_rebuild_table,
                    |r| r.pivoted,
                    "target pivot-rebuild failed",
                    "4-Gate pivot preconditions not satisfied",
                )
            }
        },
        TopCommand::Fsck(args) => {
            let eps = args
                .meta
                .iter()
                .map(|s| EndpointAddr::from(s.as_str()))
                .collect();
            let res = match AdminRpcAuth::resolve_for_cli(
                args.admin_token_file.as_deref(),
                None,
                false,
            ) {
                Ok(auth) => run_online_fsck_with_auth(eps, args.repair, auth).await,
                Err(e) => Err(e),
            };
            emit_cli_report(
                res,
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
                admin_token_file,
            } => {
                let auth =
                    match AdminRpcAuth::resolve_for_cli(admin_token_file.as_deref(), None, false) {
                        Ok(a) => a,
                        Err(e) => {
                            eprintln!("error: set quota auth failed: {e}");
                            return ExitCode::FAILURE;
                        }
                    };
                let eps = meta
                    .iter()
                    .map(|s| EndpointAddr::from(s.as_str()))
                    .collect();
                let Ok(client) = connect_admin_client(eps).await else {
                    eprintln!("error: failed to connect to MetaServer");
                    return ExitCode::FAILURE;
                };
                let res = client
                    .set_dir_quota_with_auth(
                        InodeId::from_raw(dir_ino),
                        max_bytes,
                        max_inodes,
                        auth.role,
                        &auth.secret,
                    )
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
            QuotaCommand::Get {
                meta,
                dir_ino,
                admin_token_file,
            } => {
                let auth =
                    match AdminRpcAuth::resolve_for_cli(admin_token_file.as_deref(), None, false) {
                        Ok(a) => a,
                        Err(e) => {
                            eprintln!("error: {e}");
                            return ExitCode::FAILURE;
                        }
                    };
                let eps = meta
                    .iter()
                    .map(|s| EndpointAddr::from(s.as_str()))
                    .collect();
                let Ok(client) = connect_admin_client(eps).await else {
                    eprintln!("error: failed to connect to MetaServer");
                    return ExitCode::FAILURE;
                };
                let res = client
                    .get_dir_quota_with_auth(InodeId::from_raw(dir_ino), auth.role, &auth.secret)
                    .await;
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
            TrashCommand::List {
                meta,
                shard,
                admin_token_file,
            } => {
                let auth =
                    match AdminRpcAuth::resolve_for_cli(admin_token_file.as_deref(), None, false) {
                        Ok(a) => a,
                        Err(e) => {
                            eprintln!("error: list trash auth failed: {e}");
                            return ExitCode::FAILURE;
                        }
                    };
                let eps = meta
                    .iter()
                    .map(|s| EndpointAddr::from(s.as_str()))
                    .collect();
                let Ok(client) = connect_admin_client(eps).await else {
                    eprintln!("error: failed to connect to MetaServer");
                    return ExitCode::FAILURE;
                };
                let res = client
                    .list_trash_with_auth(HomeShardId(shard), auth.role, &auth.secret)
                    .await;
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
            TrashCommand::Restore {
                meta,
                shard,
                op_id,
                admin_token_file,
            } => {
                let auth =
                    match AdminRpcAuth::resolve_for_cli(admin_token_file.as_deref(), None, false) {
                        Ok(a) => a,
                        Err(e) => {
                            eprintln!("error: restore trash auth failed: {e}");
                            return ExitCode::FAILURE;
                        }
                    };
                let eps = meta
                    .iter()
                    .map(|s| EndpointAddr::from(s.as_str()))
                    .collect();
                let Ok(client) = connect_admin_client(eps).await else {
                    eprintln!("error: failed to connect to MetaServer");
                    return ExitCode::FAILURE;
                };
                let res = client
                    .restore_trash_with_auth(HomeShardId(shard), op_id, auth.role, &auth.secret)
                    .await;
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
            TrashCommand::Purge {
                meta,
                shard,
                op_id,
                admin_token_file,
            } => {
                let auth =
                    match AdminRpcAuth::resolve_for_cli(admin_token_file.as_deref(), None, false) {
                        Ok(a) => a,
                        Err(e) => {
                            eprintln!("error: purge trash auth failed: {e}");
                            return ExitCode::FAILURE;
                        }
                    };
                let eps = meta
                    .iter()
                    .map(|s| EndpointAddr::from(s.as_str()))
                    .collect();
                let Ok(client) = connect_admin_client(eps).await else {
                    eprintln!("error: failed to connect to MetaServer");
                    return ExitCode::FAILURE;
                };
                let res = client
                    .purge_trash_with_auth(HomeShardId(shard), op_id, auth.role, &auth.secret)
                    .await;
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
