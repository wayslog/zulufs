//! Integration tests for `zulufs-cli` M1 engine micro-benchmarks and `zulufs-storage` CLI.

use std::process::Command;

use tempfile::tempdir;
use zulufs_cli::{
    EngineBenchConfig, LatencyHistogramUs, StorageInspectReport, format_engine_bench_table,
    format_storage_inspect_table, inspect_storage_target, run_engine_micro_bench,
};

fn assert_valid_histogram(h: &LatencyHistogramUs, expected_samples: usize) {
    assert_eq!(h.samples, expected_samples);
    assert!(h.min_us >= 0.0);
    assert!(h.min_us <= h.p50_us, "min={} > p50={}", h.min_us, h.p50_us);
    assert!(h.p50_us <= h.p99_us, "p50={} > p99={}", h.p50_us, h.p99_us);
    assert!(
        h.p99_us <= h.p99_9_us,
        "p99={} > p99.9={}",
        h.p99_us,
        h.p99_9_us
    );
    assert!(
        h.p99_9_us <= h.p99_99_us,
        "p99.9={} > p99.99={}",
        h.p99_9_us,
        h.p99_99_us
    );
    assert!(
        h.p99_99_us <= h.max_us,
        "p99.99={} > max={}",
        h.p99_99_us,
        h.max_us
    );
}

#[tokio::test]
async fn engine_micro_bench_passes_all_invariants_and_produces_valid_histograms() {
    let cfg = EngineBenchConfig {
        dir: None, // Uses auto-cleaned TempDir
        slabs_per_slice: 4,
        ops: 64,
        workers: 2,
        seq_write_mib: 4,
        seq_block_bytes: 2 * 1024 * 1024,
        frag_check_slabs: 4,
    };

    let report = run_engine_micro_bench(&cfg)
        .await
        .expect("run_engine_micro_bench");

    assert!(
        report.all_invariants_passed,
        "invariants failed: {:?}",
        report.invariants
    );
    assert_eq!(report.invariants.len(), 4);
    for chk in &report.invariants {
        assert!(chk.passed, "invariant {} failed: {}", chk.name, chk.detail);
    }

    // Part 1: KvEngine histograms and < 15 ms SliceSegMeta recovery.
    assert_valid_histogram(&report.kv.point_get_latency_us, 64);
    assert_valid_histogram(&report.kv.write_batch_latency_us, 64);
    assert!(report.kv.recovered_segments >= 16);
    assert!(
        report.kv.seg_meta_recovery_pass,
        "seg_meta recovery took {:.3} ms (target < {:.1} ms)",
        report.kv.seg_meta_recovery_ms, report.kv.seg_meta_recovery_target_ms
    );

    // Part 2: ChunkEngine vs DirectFile baseline histograms & ratios.
    assert_valid_histogram(&report.chunk.rand_read_4k_engine_latency_us, 64);
    assert_valid_histogram(&report.chunk.rand_read_4k_baseline_latency_us, 64);
    assert!(report.chunk.rand_read_4k_engine_iops > 0.0);
    assert!(report.chunk.rand_read_4k_baseline_iops > 0.0);
    assert!(report.chunk.rand_read_4k_iops_ratio_pct > 0.0);
    assert_eq!(
        report.chunk.crc_header_disk_reads, 0,
        "4 KiB verified read path must use in-RAM CRC mirror (0 CRC header disk reads)"
    );
    assert!(report.chunk.seq_write_engine_mib_s > 0.0);
    assert!(report.chunk.seq_write_baseline_mib_s > 0.0);
    assert!(report.chunk.seq_write_bw_ratio_pct > 0.0);

    // Formatting and JSON serialization smoke checks.
    let table = format_engine_bench_table(&report);
    assert!(table.contains("PASS"));
    assert!(table.contains("tiny_kv_v1_write_once_v2_promotion"));
    assert!(table.contains("recycled_slot_zero_data_bleed"));
    assert!(table.contains("ephemeral_xxh3_anti_nan_cache_miss"));
    assert!(table.contains("fragmentation_90pct_2m_del_64m_alloc"));

    let json = serde_json::to_string(&report).expect("serialize report");
    let decoded: zulufs_cli::EngineBenchReport =
        serde_json::from_str(&json).expect("deserialize report");
    assert_eq!(decoded.all_invariants_passed, report.all_invariants_passed);
    assert_eq!(decoded.invariants.len(), 4);
}

#[tokio::test]
async fn zulufs_storage_init_and_inspect_library_and_cli_flow() {
    let cli_dir = tempdir().expect("cli tempdir");
    let bin = env!("CARGO_BIN_EXE_zulufs-storage");

    // 1. End-to-end binary invocation: `zulufs-storage init` + `zulufs-storage inspect --json`.
    let out_init = Command::new(bin)
        .args(["init", "--data-dir"])
        .arg(cli_dir.path())
        .args(["--workers", "3"])
        .output()
        .expect("run zulufs-storage init");
    assert!(
        out_init.status.success(),
        "zulufs-storage init failed: {}",
        String::from_utf8_lossy(&out_init.stderr)
    );
    let init_stdout = String::from_utf8_lossy(&out_init.stdout);
    assert!(init_stdout.contains("V=16 virtual slices -> W=3 workers"));
    assert!(init_stdout.contains("Online Bitmap Verify : [PASS]"));

    let out_inspect = Command::new(bin)
        .args(["inspect", "--data-dir"])
        .arg(cli_dir.path())
        .arg("--json")
        .output()
        .expect("run zulufs-storage inspect --json");
    assert!(
        out_inspect.status.success(),
        "zulufs-storage inspect failed: {}",
        String::from_utf8_lossy(&out_inspect.stderr)
    );
    let parsed: StorageInspectReport =
        serde_json::from_slice(&out_inspect.stdout).expect("parse inspect json");
    assert!(parsed.bitmap_consistent);
    assert_eq!(parsed.workers, 3);
    assert_eq!(parsed.virtual_slices, 16);
    assert_eq!(parsed.slices.len(), 16);

    // 2. Verify library inspect helper + table formatting against the same initialized target.
    let insp_rep = inspect_storage_target(cli_dir.path())
        .await
        .expect("inspect_storage_target");
    assert!(insp_rep.bitmap_consistent);
    assert_eq!(insp_rep.workers, 3);
    assert_eq!(insp_rep.slices.len(), 16);
    assert_eq!(insp_rep.slices[3].worker_id, 0);
    assert_eq!(insp_rep.slices[4].worker_id, 1);
    let table = format_storage_inspect_table(&insp_rep);
    assert!(table.contains("Online Bitmap Verify : [PASS]"));
}

#[test]
fn cli_validation_fails_fast_before_opening_rocksdb_or_embedded_cluster() {
    let storage_bin = env!("CARGO_BIN_EXE_zulufs-storage");
    let mount_bin = env!("CARGO_BIN_EXE_zulufs-mount");

    // 1. `zulufs-storage serve` rejects invalid `--dram-ring-mb`, `--dram-high-watermark-pct`, and
    //    `--chunk-kv-max-ttl-ms` BEFORE creating/opening RocksDB in `--data-dir`.
    for (label, extra_args, expected_err) in [
        (
            "dram_ring_mb < 2",
            vec!["--dram-ring-mb", "1"],
            "--dram-ring-mb must be >= 2",
        ),
        (
            "chunk_kv_max_ttl_ms == 0",
            vec!["--chunk-kv-max-ttl-ms", "0"],
            "--chunk-kv-max-ttl-ms must be > 0",
        ),
        (
            "dram_high_watermark_pct == 0",
            vec!["--dram-high-watermark-pct", "0"],
            "high_watermark_pct",
        ),
        (
            "dram_high_watermark_pct == 100",
            vec!["--dram-high-watermark-pct", "100"],
            "high_watermark_pct",
        ),
    ] {
        let dir = tempdir().expect("tempdir");
        let mut cmd = Command::new(storage_bin);
        cmd.args(["serve", "--data-dir"])
            .arg(dir.path())
            .args(&extra_args);
        let out = cmd.output().expect("spawn zulufs-storage serve");
        assert!(
            !out.status.success(),
            "expected failure for {label}, got success"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(expected_err),
            "expected stderr for {label} to contain `{expected_err}`, got: {stderr}"
        );
        assert!(
            std::fs::read_dir(dir.path())
                .expect("read_dir")
                .next()
                .is_none(),
            "zulufs-storage serve ({label}) must fail before opening/creating RocksDB files"
        );
    }

    // 2. `zulufs-mount --embedded-test-cluster --chunk-kv-max-ttl-ms 0` fails fast before booting
    //    the embedded cluster or creating the USRBIO socket.
    let mount_dir = tempdir().expect("mount tempdir");
    let sock = mount_dir.path().join("should_not_exist.sock");
    let out = Command::new(mount_bin)
        .args(["--embedded-test-cluster", "--chunk-kv-max-ttl-ms", "0"])
        .args(["--usrbio-sock"])
        .arg(&sock)
        .output()
        .expect("spawn zulufs-mount");
    assert!(
        !out.status.success(),
        "expected zulufs-mount to reject --chunk-kv-max-ttl-ms 0"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("--chunk-kv-max-ttl-ms must be > 0"),
        "unexpected stderr: {stderr}"
    );
    assert!(
        !sock.exists(),
        "zulufs-mount must fail before starting embedded cluster or creating USRBIO socket"
    );
}
