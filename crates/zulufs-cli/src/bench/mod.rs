//! M1 engine micro-benchmark suite and structured reporting (`zulufs bench engine`).

pub mod acceptance_4d;
pub mod codec_micro;
pub mod engine_micro;
pub mod import_storm;
pub mod invariants;

use std::fmt::Write as _;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use zulufs_common::SUBBLOCK_SIZE_BYTES;

pub use acceptance_4d::{
    Acceptance4dConfig, Acceptance4dReport, Acceptance4dSuite, ChunkKvChaosReport,
    DlioProfileResult, DlioReport, MdtestReport, UsrbioFioReport, format_acceptance_4d_table,
    run_acceptance_4d_bench,
};
pub use codec_micro::{
    CodecBenchConfig, CodecBenchReport, CodecWorkloadResult, RocksDbMetadataFootprintResult,
    format_codec_bench_table, run_codec_micro_bench,
};
pub use engine_micro::run_engine_micro_bench;
pub use import_storm::{
    ImportStormBenchConfig, ImportStormBenchReport, format_import_storm_table,
    run_import_storm_bench,
};

/// Configuration for the M1 engine micro-benchmark suite.
#[derive(Debug, Clone)]
pub struct EngineBenchConfig {
    /// Optional explicit working directory. When `None`, a temporary directory is created and
    /// removed automatically on return (zero leftover files).
    pub dir: Option<PathBuf>,
    /// Number of `64 MiB` slabs per virtual slice / segment (`1..=256`, default `8`).
    pub slabs_per_slice: u32,
    /// Number of benchmark iterations for point `get`, `WriteBatch`, and `4 KiB` random reads.
    pub ops: usize,
    /// Number of worker contexts mapped `M:1` over `V=16` virtual slices.
    pub workers: usize,
    /// Total MiB written during the sequential write bandwidth benchmark (`>= 2 MiB`).
    pub seq_write_mib: usize,
    /// Block size for sequential write benchmark (defaults to `2 MiB` = `SUBBLOCK_SIZE_BYTES`).
    pub seq_block_bytes: usize,
    /// Number of `64 MiB` slabs used in the `90%`-deletion fragmentation self-check (`>= 4`).
    pub frag_check_slabs: u32,
}

impl Default for EngineBenchConfig {
    fn default() -> Self {
        Self {
            dir: None,
            slabs_per_slice: 8,
            ops: 2_000,
            workers: 4,
            seq_write_mib: 64,
            seq_block_bytes: SUBBLOCK_SIZE_BYTES,
            frag_check_slabs: 8,
        }
    }
}

/// Latency distribution summary in microseconds (`P50 <= P99 <= P99.9 <= P99.99`).
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq)]
pub struct LatencyHistogramUs {
    pub samples: usize,
    pub min_us: f64,
    pub mean_us: f64,
    pub p50_us: f64,
    pub p99_us: f64,
    pub p99_9_us: f64,
    pub p99_99_us: f64,
    pub max_us: f64,
}

impl LatencyHistogramUs {
    /// Computes exact nearest-rank percentiles from a mutable slice of latency samples in `µs`.
    pub fn from_samples_us(samples: &mut [f64]) -> Self {
        if samples.is_empty() {
            return Self::default();
        }
        samples.sort_by(|a, b| a.total_cmp(b));
        let n = samples.len();
        let sum: f64 = samples.iter().copied().sum();
        Self {
            samples: n,
            min_us: samples[0],
            mean_us: sum / n as f64,
            p50_us: percentile_sorted(samples, 0.50),
            p99_us: percentile_sorted(samples, 0.99),
            p99_9_us: percentile_sorted(samples, 0.999),
            p99_99_us: percentile_sorted(samples, 0.9999),
            max_us: samples[n - 1],
        }
    }
}

fn percentile_sorted(sorted: &[f64], p: f64) -> f64 {
    debug_assert!(!sorted.is_empty());
    let rank = ((sorted.len() as f64) * p).ceil().max(1.0) as usize;
    sorted[rank.saturating_sub(1).min(sorted.len() - 1)]
}

/// Part 1: `RocksDbEngine` micro-benchmark metrics and `< 15 ms` `SliceSegMeta` recovery latency.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KvBenchReport {
    pub point_get_latency_us: LatencyHistogramUs,
    pub write_batch_latency_us: LatencyHistogramUs,
    pub seg_meta_recovery_ms: f64,
    pub seg_meta_recovery_target_ms: f64,
    pub seg_meta_recovery_pass: bool,
    pub recovered_segments: usize,
}

/// Part 2: `ChunkEngine` verified `4 KiB` random-read and sequential-write metrics vs raw `DirectFile`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkBenchReport {
    pub rand_read_4k_engine_iops: f64,
    pub rand_read_4k_engine_latency_us: LatencyHistogramUs,
    pub rand_read_4k_baseline_iops: f64,
    pub rand_read_4k_baseline_latency_us: LatencyHistogramUs,
    pub rand_read_4k_iops_ratio_pct: f64,
    pub crc_header_disk_reads: u64,
    pub seq_write_block_bytes: usize,
    pub seq_write_total_mib: f64,
    pub seq_write_engine_mib_s: f64,
    pub seq_write_baseline_mib_s: f64,
    pub seq_write_bw_ratio_pct: f64,
}

/// Outcome of one M1 architectural invariant self-check.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InvariantCheckResult {
    pub name: String,
    pub passed: bool,
    pub detail: String,
}

/// Complete structured report produced by `zulufs bench engine`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineBenchReport {
    pub kv: KvBenchReport,
    pub chunk: ChunkBenchReport,
    pub invariants: Vec<InvariantCheckResult>,
    pub all_invariants_passed: bool,
    pub elapsed_ms: f64,
}

/// Renders [`EngineBenchReport`] as a concise, human-readable ASCII table.
pub fn format_engine_bench_table(r: &EngineBenchReport) -> String {
    let mut out = String::with_capacity(2048);
    let _ = writeln!(out, "=== ZuluFS M1 Engine Micro-Benchmark ===");
    let _ = writeln!(out, "\n[1] KvEngine (RocksDbEngine)");
    let _ = writeln!(
        out,
        "{:<34} {:>10} {:>10} {:>10} {:>10} {:>8}",
        "Metric", "P50 (us)", "P99 (us)", "P99.9 (us)", "P99.99(us)", "Samples"
    );
    let _ = writeln!(out, "{}", "-".repeat(88));
    fmt_lat_row(&mut out, "BlockCache Point Get", &r.kv.point_get_latency_us);
    fmt_lat_row(
        &mut out,
        "Cross-CF WriteBatch Commit",
        &r.kv.write_batch_latency_us,
    );
    let rec_status = if r.kv.seg_meta_recovery_pass {
        "PASS"
    } else {
        "FAIL"
    };
    let _ = writeln!(
        out,
        "SliceSegMeta Startup Recovery     : {:.3} ms (target < {:.1} ms, {} segments) [{}]",
        r.kv.seg_meta_recovery_ms,
        r.kv.seg_meta_recovery_target_ms,
        r.kv.recovered_segments,
        rec_status
    );

    let _ = writeln!(out, "\n[2] ChunkEngine vs Raw DirectFile Baseline");
    let _ = writeln!(
        out,
        "{:<34} {:>12} {:>12} {:>10}",
        "Workload", "Engine", "DirectFile", "Ratio"
    );
    let _ = writeln!(out, "{}", "-".repeat(72));
    let _ = writeln!(
        out,
        "{:<34} {:>9.0} /s {:>9.0} /s {:>8.1}%",
        "4 KiB Verified Random Read IOPS",
        r.chunk.rand_read_4k_engine_iops,
        r.chunk.rand_read_4k_baseline_iops,
        r.chunk.rand_read_4k_iops_ratio_pct
    );
    let _ = writeln!(
        out,
        "{:<34} {:>7.1} MiB/s {:>7.1} MiB/s {:>8.1}%",
        format!(
            "{} MiB Seq Write ({:.0} MiB total)",
            r.chunk.seq_write_block_bytes / (1024 * 1024),
            r.chunk.seq_write_total_mib
        ),
        r.chunk.seq_write_engine_mib_s,
        r.chunk.seq_write_baseline_mib_s,
        r.chunk.seq_write_bw_ratio_pct
    );
    let _ = writeln!(
        out,
        "Verified 4 KiB Read CRC Disk Reads: {} (1.0x single-I/O read path)",
        r.chunk.crc_header_disk_reads
    );
    let _ = writeln!(
        out,
        "\n{:<34} {:>10} {:>10} {:>10} {:>10} {:>8}",
        "4 KiB Random Read Latency", "P50 (us)", "P99 (us)", "P99.9 (us)", "P99.99(us)", "Samples"
    );
    let _ = writeln!(out, "{}", "-".repeat(88));
    fmt_lat_row(
        &mut out,
        "ChunkEngine 4 KiB Verified Read",
        &r.chunk.rand_read_4k_engine_latency_us,
    );
    fmt_lat_row(
        &mut out,
        "Raw DirectFile 4 KiB Read",
        &r.chunk.rand_read_4k_baseline_latency_us,
    );

    let _ = writeln!(out, "\n[3] M1 Invariant Self-Checks");
    let _ = writeln!(out, "{:<42} {:<6} Detail", "Check", "Status");
    let _ = writeln!(out, "{}", "-".repeat(88));
    for chk in &r.invariants {
        let status = if chk.passed { "PASS" } else { "FAIL" };
        let _ = writeln!(out, "{:<42} {:<6} {}", chk.name, status, chk.detail);
    }
    let overall = if r.all_invariants_passed {
        "PASS"
    } else {
        "FAIL"
    };
    let _ = writeln!(
        out,
        "\nOverall M1 Self-Checks: [{}] (total elapsed: {:.1} ms)",
        overall, r.elapsed_ms
    );
    out
}

fn fmt_lat_row(out: &mut String, label: &str, h: &LatencyHistogramUs) {
    let _ = writeln!(
        out,
        "{:<34} {:>10.2} {:>10.2} {:>10.2} {:>10.2} {:>8}",
        label, h.p50_us, h.p99_us, h.p99_9_us, h.p99_99_us, h.samples
    );
}
