//! Layer 4 `zulufs` daemon, M1 engine micro-benchmark, and storage target CLI library.

pub mod bench;
pub mod storage_admin;

pub use bench::{
    ChunkBenchReport, EngineBenchConfig, EngineBenchReport, InvariantCheckResult, KvBenchReport,
    LatencyHistogramUs, format_engine_bench_table, run_engine_micro_bench,
};
pub use storage_admin::{
    SliceTelemetry, StorageInspectReport, format_storage_inspect_table, init_storage_target,
    inspect_storage_target,
};
