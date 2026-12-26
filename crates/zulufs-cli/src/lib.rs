//! Layer 4 `zulufs` daemon, M1 engine micro-benchmark, and storage target CLI library.

use std::process::ExitCode;

use serde::Serialize;
use zulufs_common::Result;

pub mod bench;
pub mod storage_admin;

pub use bench::{
    ChunkBenchReport, EngineBenchConfig, EngineBenchReport, ImportStormBenchConfig,
    ImportStormBenchReport, InvariantCheckResult, KvBenchReport, LatencyHistogramUs,
    format_engine_bench_table, format_import_storm_table, run_engine_micro_bench,
    run_import_storm_bench,
};
pub use storage_admin::{
    StorageInspectReport, format_storage_inspect_table, init_storage_target, inspect_storage_target,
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
