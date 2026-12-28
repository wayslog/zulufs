use std::process::Command;

use zulufs_cli::{
    CodecBenchConfig, CodecBenchReport, daemon_global_allocator_name, format_codec_bench_table,
    run_codec_micro_bench,
};

#[tokio::test]
async fn codec_micro_benchmark_confirms_cpu_and_rocksdb_footprint_reductions() {
    let report = run_codec_micro_bench(&CodecBenchConfig {
        iterations: 500,
        rocksdb_records: 500,
    })
    .await
    .expect("codec micro-benchmark");

    let table = format_codec_bench_table(&report);
    assert!(table.contains(&format!("(daemon allocator: {})", report.daemon_allocator)));
    assert!(table.contains("StorageWriteChunkReq (512xCRC32C)"));
    assert!(table.contains("RocksDbEngine Metadata Footprint"));

    // Every hot-path RPC / metadata workload must be both smaller and faster than JSON.
    for w in &report.workloads {
        assert!(
            w.compact_bytes < w.json_bytes,
            "workload {} compact_bytes={} not < json_bytes={}",
            w.name,
            w.compact_bytes,
            w.json_bytes
        );
        assert!(
            w.size_reduction_ratio >= 2.0,
            "workload {} size reduction ratio {:.2}x < 2.0x (compact={} B, json={} B)",
            w.name,
            w.size_reduction_ratio,
            w.compact_bytes,
            w.json_bytes
        );
        assert!(
            w.compact_encode_ns < w.json_encode_ns,
            "workload {} encode not faster than JSON ({:.1} ns vs {:.1} ns)",
            w.name,
            w.compact_encode_ns,
            w.json_encode_ns
        );
        assert!(
            w.compact_decode_ns < w.json_decode_ns,
            "workload {} decode not faster than JSON ({:.1} ns vs {:.1} ns)",
            w.name,
            w.compact_decode_ns,
            w.json_decode_ns
        );
    }

    // Real RocksDbEngine metadata SST & BlockCache footprint must be measurably smaller than JSON.
    let rf = &report.rocksdb_footprint;
    assert_eq!(rf.record_count, 500);
    assert!(
        rf.compact_raw_bytes < rf.json_raw_bytes,
        "raw bytes compact={} not < json={}",
        rf.compact_raw_bytes,
        rf.json_raw_bytes
    );
    assert!(
        rf.compact_sst_bytes < rf.json_sst_bytes,
        "SST bytes compact={} not < json={}",
        rf.compact_sst_bytes,
        rf.json_sst_bytes
    );
    assert!(
        rf.compact_block_cache_bytes < rf.json_block_cache_bytes,
        "BlockCache bytes compact={} not < json={}",
        rf.compact_block_cache_bytes,
        rf.json_block_cache_bytes
    );
    assert!(report.all_passed, "report failed:\n{table}");
}

#[test]
fn linux_daemon_binaries_wire_tikv_jemallocator_by_default() {
    #[cfg(all(target_os = "linux", feature = "jemalloc"))]
    assert_eq!(daemon_global_allocator_name(), "tikv-jemallocator");
    #[cfg(not(all(target_os = "linux", feature = "jemalloc")))]
    assert_eq!(daemon_global_allocator_name(), "system");

    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    for bin in [
        "src/bin/zulufs.rs",
        "src/bin/zulufs-meta.rs",
        "src/bin/zulufs-storage.rs",
        "src/bin/zulufs-mount.rs",
        "src/bin/zulufs-csi.rs",
    ] {
        let src = std::fs::read_to_string(manifest_dir.join(bin))
            .unwrap_or_else(|e| panic!("failed to read {bin}: {e}"));
        assert!(
            src.contains("#[global_allocator]") && src.contains("tikv_jemallocator::Jemalloc"),
            "{bin} must wire tikv_jemallocator::Jemalloc as #[global_allocator] on Linux"
        );
    }

    // Runtime verification: spawn every compiled binary with MALLOC_CONF=stats_print:true
    // (unprefixed_malloc_on_supported_platforms strips `_rjem_` on `*-linux-gnu` and retains
    // it on `*-linux-musl`).
    for (name, bin_path) in [
        ("zulufs", env!("CARGO_BIN_EXE_zulufs")),
        ("zulufs-meta", env!("CARGO_BIN_EXE_zulufs-meta")),
        ("zulufs-storage", env!("CARGO_BIN_EXE_zulufs-storage")),
        ("zulufs-mount", env!("CARGO_BIN_EXE_zulufs-mount")),
        ("zulufs-csi", env!("CARGO_BIN_EXE_zulufs-csi")),
    ] {
        let mut cmd = Command::new(bin_path);
        cmd.arg("--help").env("MALLOC_CONF", "stats_print:true");
        #[cfg(target_env = "gnu")]
        cmd.env_remove("_RJEM_MALLOC_CONF");
        #[cfg(not(target_env = "gnu"))]
        cmd.env("_RJEM_MALLOC_CONF", "stats_print:true");

        let out = cmd
            .output()
            .unwrap_or_else(|e| panic!("failed to run {name} --help: {e}"));
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success(),
            "{name} --help failed (status={}): stderr={stderr}",
            out.status
        );
        #[cfg(all(target_os = "linux", feature = "jemalloc"))]
        assert!(
            stderr.contains("Begin jemalloc statistics"),
            "{name} must emit jemalloc statistics on Linux when jemalloc feature is enabled (stderr={stderr})"
        );
        #[cfg(all(target_os = "linux", not(feature = "jemalloc")))]
        assert!(
            !stderr.contains("Begin jemalloc statistics"),
            "{name} must not link jemalloc on Linux when jemalloc feature is disabled (stderr={stderr})"
        );
    }
}

#[test]
fn zulufs_bench_codec_cli_json_end_to_end() {
    let out = Command::new(env!("CARGO_BIN_EXE_zulufs"))
        .args([
            "bench",
            "codec",
            "--iterations",
            "500",
            "--rocksdb-records",
            "100",
            "--json",
        ])
        .output()
        .expect("run zulufs bench codec");
    assert!(
        out.status.success(),
        "zulufs bench codec failed (status={}): stderr={}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    let report: CodecBenchReport =
        serde_json::from_slice(&out.stdout).expect("parse zulufs bench codec JSON report");
    assert!(report.all_passed);
    assert_eq!(report.workloads.len(), 4);
    assert_eq!(report.rocksdb_footprint.record_count, 100);
    assert_eq!(report.daemon_allocator, daemon_global_allocator_name());
}
