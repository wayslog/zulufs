//! Layer 4 `zulufs` daemon, M1 engine micro-benchmark, and storage target CLI library.

/// Returns the active global allocator name configured for the 5 compiled `zulufs-cli`
/// binaries in this build. External callers and integration test binaries linking `zulufs-cli`
/// as a library use their own `#[global_allocator]`.
pub const fn daemon_global_allocator_name() -> &'static str {
    #[cfg(all(target_os = "linux", feature = "jemalloc"))]
    {
        "tikv-jemallocator"
    }
    #[cfg(not(all(target_os = "linux", feature = "jemalloc")))]
    {
        "system"
    }
}

use std::process::ExitCode;

use serde::Serialize;
use zulufs_common::Result;

pub mod bench;
pub mod cluster_admin;
pub mod csi;
pub mod fsck;
pub mod storage_admin;

pub use bench::{
    Acceptance4dConfig, Acceptance4dReport, Acceptance4dSuite, ChunkBenchReport,
    ChunkKvChaosReport, CodecBenchConfig, CodecBenchReport, CodecWorkloadResult, DlioProfileResult,
    DlioReport, EngineBenchConfig, EngineBenchReport, ImportStormBenchConfig,
    ImportStormBenchReport, InvariantCheckResult, KvBenchReport, LatencyHistogramUs, MdtestReport,
    RocksDbMetadataFootprintResult, UsrbioFioReport, format_acceptance_4d_table,
    format_codec_bench_table, format_engine_bench_table, format_import_storm_table,
    run_acceptance_4d_bench, run_codec_micro_bench, run_engine_micro_bench, run_import_storm_bench,
};
pub use cluster_admin::{
    AdminRpcAuth, apply_drive_capacity_to_config, format_cluster_status_table,
    format_drain_status_table, format_enroll_target_table, format_pivot_rebuild_table,
    format_scrub_report_table, load_node_credential_from_file_or_env,
    load_optional_secret_token_from_file_or_env, load_optional_target_scrub_key_from_file_or_env,
    load_secret_token_from_file_or_env, parse_enrolled_target_spec, probe_filesystem_total_bytes,
    run_cluster_status, run_cluster_status_with_auth, run_target_drain, run_target_drain_status,
    run_target_drain_status_with_auth, run_target_drain_with_auth, run_target_enroll,
    run_target_enroll_with_auth, run_target_pivot_rebuild, run_target_pivot_rebuild_with_auth,
    run_target_scrub, run_target_scrub_with_auth, run_target_undrain, run_target_undrain_with_auth,
    wait_for_shutdown_signal,
};
pub use fsck::{
    FsckReport, OrphanChunkCandidate, connect_admin_client, format_fsck_table, run_online_fsck,
    run_online_fsck_with_auth,
};
pub use storage_admin::{
    StorageInitOptions, StorageInspectReport, build_storage_serve_config,
    format_storage_inspect_table, init_storage_target, init_storage_target_with_io_mode,
    init_storage_target_with_options, init_storage_target_with_options_and_io_mode,
    inspect_storage_target, inspect_storage_target_with_io_mode,
};

/// Initializes `tracing_subscriber` writing filtered warnings/errors to stderr.
pub fn init_cli_tracing() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();
}

/// Emits a CLI report as pretty JSON or formatted table and maps failures to `ExitCode`.
pub fn emit_cli_report<T: Serialize>(
    res: Result<T>,
    as_json: bool,
    format_table: fn(&T) -> String,
    ok_check: fn(&T) -> bool,
    err_prefix: &str,
    fail_msg: &str,
) -> ExitCode {
    let report = match res {
        Ok(r) => r,
        Err(err) => {
            eprintln!("error: {err_prefix}: {err}");
            return ExitCode::FAILURE;
        }
    };
    if as_json {
        match serde_json::to_string_pretty(&report) {
            Ok(s) => println!("{s}"),
            Err(e) => {
                eprintln!("error: failed to serialize JSON report: {e}");
                return ExitCode::FAILURE;
            }
        }
    } else {
        print!("{}", format_table(&report));
    }
    if ok_check(&report) {
        ExitCode::SUCCESS
    } else {
        eprintln!("error: {fail_msg}");
        ExitCode::FAILURE
    }
}
