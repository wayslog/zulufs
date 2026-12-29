//! Integration tests for `zulufs-cli` M1 engine micro-benchmarks and `zulufs-storage` CLI.

use std::io::{BufRead as _, BufReader};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use tempfile::tempdir;
use zulufs_cli::{
    EngineBenchConfig, LatencyHistogramUs, StorageInspectReport, format_engine_bench_table,
    format_storage_inspect_table, init_storage_target_with_io_mode, inspect_storage_target,
    inspect_storage_target_with_io_mode, run_engine_micro_bench,
};
use zulufs_storage::IoDriverMode;

fn reserve_ephemeral_addr() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("ephemeral local_addr")
}

/// Waits until `zulufs-storage serve` logs `"zulufs-storage daemon listening"` on stderr AND
/// accepts a TCP connection on `addr`, or returns `Err((status, stderr))` if it exits early.
///
/// Waiting for the listening log line before connecting/killing prevents racing `SIGKILL`
/// against `tracing::info!` right after `TcpListener::bind`.
fn wait_for_serve_ready_or_exit(
    mut child: Child,
    addr: SocketAddr,
    timeout: Duration,
) -> std::result::Result<(Child, String), (ExitStatus, String)> {
    let stderr_pipe = child.stderr.take().expect("stderr piped");
    let (tx, rx) = mpsc::channel::<String>();
    let reader_handle = std::thread::spawn(move || {
        let mut reader = BufReader::new(stderr_pipe);
        let mut line = String::new();
        while reader.read_line(&mut line).unwrap_or(0) > 0 {
            if tx.send(std::mem::take(&mut line)).is_err() {
                break;
            }
        }
    });

    let deadline = Instant::now() + timeout;
    let mut collected = String::new();
    let mut saw_listening = false;

    loop {
        while let Ok(line) = rx.try_recv() {
            if line.contains("zulufs-storage daemon listening") {
                saw_listening = true;
            }
            collected.push_str(&line);
        }

        if let Some(status) = child.try_wait().expect("try_wait child") {
            let _ = reader_handle.join();
            while let Ok(line) = rx.try_recv() {
                collected.push_str(&line);
            }
            return Err((status, collected));
        }

        if saw_listening && TcpStream::connect_timeout(&addr, Duration::from_millis(200)).is_ok() {
            return Ok((child, collected));
        }

        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            let _ = reader_handle.join();
            while let Ok(line) = rx.try_recv() {
                collected.push_str(&line);
            }
            panic!("timed out waiting for zulufs-storage serve on {addr}; stderr:\n{collected}");
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(remaining.min(Duration::from_millis(25))) {
            Ok(line) => {
                if line.contains("zulufs-storage daemon listening") {
                    saw_listening = true;
                }
                collected.push_str(&line);
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                // Child closed stderr; wait briefly for exit status on next loop iteration.
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }
}

#[cfg(all(target_os = "linux", feature = "linux-uring"))]
fn has_cap_ipc_lock_or_root() -> bool {
    // SAFETY: `libc::geteuid()` is always safe to call and has no preconditions.
    if unsafe { libc::geteuid() } == 0 {
        return true;
    }
    // Linux capability bit 14 is `CAP_IPC_LOCK`.
    const CAP_IPC_LOCK_BIT: u64 = 1u64 << 14;
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        for line in status.lines() {
            if let Some(hex) = line.strip_prefix("CapEff:")
                && let Ok(mask) = u64::from_str_radix(hex.trim(), 16)
            {
                return (mask & CAP_IPC_LOCK_BIT) != 0;
            }
        }
    }
    false
}

#[cfg(all(target_os = "linux", feature = "linux-uring"))]
fn spawn_with_low_memlock(cmd: &mut Command, limit_bytes: libc::rlim_t) -> Child {
    use std::os::unix::process::CommandExt as _;
    let hook = move || -> std::io::Result<()> {
        let mut cur = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: `cur` is a valid stack `libc::rlimit` passed to `RLIMIT_MEMLOCK`.
        if unsafe { libc::getrlimit(libc::RLIMIT_MEMLOCK, &mut cur) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        let target = limit_bytes.min(cur.rlim_max);
        let lim = libc::rlimit {
            rlim_cur: target,
            rlim_max: target,
        };
        // SAFETY: `lim` is a valid stack `libc::rlimit` with `target <= cur.rlim_max`.
        if unsafe { libc::setrlimit(libc::RLIMIT_MEMLOCK, &lim) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    };
    // SAFETY: `pre_exec` runs between `fork` and `exec` and `hook` invokes only the
    // async-signal-safe `libc::getrlimit` / `libc::setrlimit` syscalls on stack structs.
    unsafe {
        cmd.pre_exec(hook);
    }
    cmd.spawn().expect("spawn child under low RLIMIT_MEMLOCK")
}

#[cfg(all(target_os = "linux", feature = "linux-uring"))]
fn assert_actionable_uring_stderr(stderr: &str) {
    assert!(
        (stderr.contains("RLIMIT_MEMLOCK")
            || stderr.contains("CAP_IPC_LOCK")
            || stderr.contains("seccomp"))
            && stderr.contains("--portable-io"),
        "expected actionable RLIMIT_MEMLOCK / CAP_IPC_LOCK / seccomp + --portable-io diagnostic, got:\n{stderr}"
    );
}

#[cfg(target_os = "linux")]
fn temp_dir_supports_odirect() -> bool {
    let dir = tempdir().expect("probe tempdir");
    let probe = dir.path().join(".odirect_probe");
    let ok = zulufs_io::DirectFile::open_segment(&probe, 4096, true).is_ok();
    let _ = std::fs::remove_file(&probe);
    ok
}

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

    let report = match run_engine_micro_bench(&cfg).await {
        Ok(report) => report,
        #[cfg(all(target_os = "linux", feature = "linux-uring"))]
        Err(zulufs_common::ZulufsError::UringUnavailable(msg)) => {
            assert_actionable_uring_stderr(&msg);
            return;
        }
        #[cfg(target_os = "linux")]
        Err(zulufs_common::ZulufsError::Io(ref io_err))
            if io_err.raw_os_error() == Some(libc::EINVAL) && !temp_dir_supports_odirect() =>
        {
            // Skip gracefully on unprivileged Linux environments where `/tmp` is `tmpfs`
            // (rejecting `O_DIRECT` with `EINVAL`).
            return;
        }
        Err(err) => panic!("run_engine_micro_bench failed: {err:?}"),
    };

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

    #[cfg(all(target_os = "linux", feature = "linux-uring"))]
    let auto_init_ok = if out_init.status.success() {
        true
    } else {
        // On unprivileged Linux hosts with low default `RLIMIT_MEMLOCK` or restricted `seccomp`,
        // `init` must fail fast with actionable diagnostics rather than silently downgrading.
        let stderr = String::from_utf8_lossy(&out_init.stderr);
        assert_actionable_uring_stderr(&stderr);
        false
    };
    #[cfg(not(all(target_os = "linux", feature = "linux-uring")))]
    let auto_init_ok = {
        assert!(
            out_init.status.success(),
            "zulufs-storage init failed: {}",
            String::from_utf8_lossy(&out_init.stderr)
        );
        true
    };

    if auto_init_ok {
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
        #[cfg(all(target_os = "linux", feature = "linux-uring"))]
        {
            assert_eq!(parsed.io_backend, "linux-io-uring-fixed-buffers");
            assert!(parsed.total_registered_memlock_bytes > 0);
        }

        // 2. Verify library inspect helper + table formatting against the same initialized target.
        let insp_rep = inspect_storage_target(cli_dir.path())
            .await
            .expect("inspect_storage_target");
        assert!(insp_rep.bitmap_consistent);
        assert_eq!(insp_rep.workers, 3);
        assert_eq!(insp_rep.slices.len(), 16);
        assert_eq!(insp_rep.slices[3].worker_id, 0);
        assert_eq!(insp_rep.slices[4].worker_id, 1);
        assert!(!insp_rep.io_backend.is_empty());
        let table = format_storage_inspect_table(&insp_rep);
        assert!(table.contains("Online Bitmap Verify : [PASS]"));
        assert!(table.contains("I/O Backend"));
    } else {
        // Still exercise the library init/inspect helpers explicitly in Portable mode.
        let init_rep = init_storage_target_with_io_mode(cli_dir.path(), 3, IoDriverMode::Portable)
            .await
            .expect("portable init_storage_target_with_io_mode");
        assert!(init_rep.bitmap_consistent);
        let insp_rep = inspect_storage_target_with_io_mode(cli_dir.path(), IoDriverMode::Portable)
            .await
            .expect("portable inspect_storage_target_with_io_mode");
        assert!(insp_rep.bitmap_consistent);
        assert_eq!(insp_rep.workers, 3);
        assert_eq!(insp_rep.slices.len(), 16);
        assert_eq!(insp_rep.slices[3].worker_id, 0);
        assert_eq!(insp_rep.slices[4].worker_id, 1);
        assert_eq!(insp_rep.io_backend, "portable");
        let table = format_storage_inspect_table(&insp_rep);
        assert!(table.contains("Online Bitmap Verify : [PASS]"));
        assert!(table.contains("I/O Backend"));
    }

    // 3. Verify explicit `--portable-io` flag works on init/inspect and is exposed by `serve --help`.
    let portable_dir = tempdir().expect("portable tempdir");
    let out_p_init = Command::new(bin)
        .args(["init", "--data-dir"])
        .arg(portable_dir.path())
        .args(["--workers", "2", "--portable-io"])
        .output()
        .expect("run zulufs-storage init --portable-io");
    assert!(
        out_p_init.status.success(),
        "zulufs-storage init --portable-io failed: {}",
        String::from_utf8_lossy(&out_p_init.stderr)
    );
    let out_p_insp = Command::new(bin)
        .args(["inspect", "--data-dir"])
        .arg(portable_dir.path())
        .args(["--portable-io", "--json"])
        .output()
        .expect("run zulufs-storage inspect --portable-io --json");
    assert!(out_p_insp.status.success());
    let parsed_p: StorageInspectReport =
        serde_json::from_slice(&out_p_insp.stdout).expect("parse portable inspect json");
    assert_eq!(parsed_p.io_backend, "portable");
    assert_eq!(parsed_p.total_registered_memlock_bytes, 0);

    let out_help = Command::new(bin)
        .args(["serve", "--help"])
        .output()
        .expect("run zulufs-storage serve --help");
    assert!(out_help.status.success());
    let help_str = String::from_utf8_lossy(&out_help.stdout);
    assert!(
        help_str.contains("--portable-io"),
        "zulufs-storage serve --help must expose --portable-io: {help_str}"
    );

    // 4. `serve --workers 0` must fail fast cleanly instead of silently coercing to 1.
    let out_zero_w = Command::new(bin)
        .args(["serve", "--data-dir"])
        .arg(portable_dir.path())
        .args(["--workers", "0", "--portable-io"])
        .output()
        .expect("run zulufs-storage serve --workers 0");
    assert!(
        !out_zero_w.status.success(),
        "zulufs-storage serve --workers 0 must fail fast"
    );
    let zero_w_err = String::from_utf8_lossy(&out_zero_w.stderr);
    assert!(
        zero_w_err.contains("workers must be >= 1"),
        "expected workers validation error, got: {zero_w_err}"
    );

    // 5. On Linux builds compiled without `--features linux-uring`, `zulufs-storage serve`
    //    without `--portable-io` MUST fail fast with actionable diagnostics (no silent downgrade).
    #[cfg(all(target_os = "linux", not(feature = "linux-uring")))]
    {
        let out_serve = Command::new(bin)
            .args(["serve", "--data-dir"])
            .arg(portable_dir.path())
            .output()
            .expect("run zulufs-storage serve without linux-uring feature");
        assert!(
            !out_serve.status.success(),
            "zulufs-storage serve on Linux without linux-uring must fail fast"
        );
        let stderr = String::from_utf8_lossy(&out_serve.stderr);
        assert!(
            stderr.contains("--features linux-uring") && stderr.contains("--portable-io"),
            "expected actionable diagnostic on stderr, got: {stderr}"
        );
    }
}

#[test]
fn zulufs_storage_serve_e2e_and_rlimit_memlock_diagnostics() {
    let bin = env!("CARGO_BIN_EXE_zulufs-storage");

    // 1. On Linux with `linux-uring` and an unprivileged process (no root, no `CAP_IPC_LOCK`),
    //    verify `zulufs-storage serve` under a `64 KiB` `RLIMIT_MEMLOCK` fails fast with
    //    actionable `RLIMIT_MEMLOCK` / `CAP_IPC_LOCK` / `seccomp` + `--portable-io` diagnostics,
    //    and succeeds under the EXACT same `64 KiB` limit when `--portable-io` is passed.
    #[cfg(all(target_os = "linux", feature = "linux-uring"))]
    if !has_cap_ipc_lock_or_root() {
        let low_memlock_dir = tempdir().expect("low memlock tempdir");
        let low_addr = reserve_ephemeral_addr();

        let mut fail_cmd = Command::new(bin);
        fail_cmd
            .args(["serve", "--data-dir"])
            .arg(low_memlock_dir.path())
            .args(["--listen", &low_addr.to_string(), "--workers", "2"])
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        let fail_child = spawn_with_low_memlock(&mut fail_cmd, 64 * 1024);
        let fail_out = fail_child
            .wait_with_output()
            .expect("wait low-memlock serve failure");
        assert!(
            !fail_out.status.success(),
            "zulufs-storage serve under 64 KiB RLIMIT_MEMLOCK must fail fast without --portable-io"
        );
        let fail_stderr = String::from_utf8_lossy(&fail_out.stderr);
        assert_actionable_uring_stderr(&fail_stderr);

        let portable_addr = reserve_ephemeral_addr();
        let mut ok_cmd = Command::new(bin);
        ok_cmd
            .args(["serve", "--data-dir"])
            .arg(low_memlock_dir.path())
            .args([
                "--listen",
                &portable_addr.to_string(),
                "--workers",
                "2",
                "--portable-io",
            ])
            .env("RUST_LOG", "info")
            .env("NO_COLOR", "1")
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        let ok_child = spawn_with_low_memlock(&mut ok_cmd, 64 * 1024);
        let (mut ok_child, ok_stderr) = match wait_for_serve_ready_or_exit(
            ok_child,
            portable_addr,
            Duration::from_secs(10),
        ) {
            Ok(res) => res,
            Err((status, stderr)) => {
                panic!(
                    "zulufs-storage serve --portable-io under 64 KiB RLIMIT_MEMLOCK exited early ({status}):\n{stderr}"
                );
            }
        };
        let _ = ok_child.kill();
        let _ = ok_child.wait();
        assert!(
            ok_stderr.contains("zulufs-storage daemon listening"),
            "expected listening log from --portable-io serve, got:\n{ok_stderr}"
        );
    }

    // 2. Boot `zulufs-storage serve` on an ephemeral local address, verify the TCP listener
    //    accepts connections, and cleanly terminate the child process.
    let serve_dir = tempdir().expect("serve tempdir");
    let addr = reserve_ephemeral_addr();
    let mut cmd = Command::new(bin);
    cmd.args(["serve", "--data-dir"])
        .arg(serve_dir.path())
        .args(["--listen", &addr.to_string(), "--workers", "2"])
        .env("RUST_LOG", "info")
        .env("NO_COLOR", "1")
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    #[cfg(all(target_os = "linux", not(feature = "linux-uring")))]
    cmd.arg("--portable-io");

    let child = cmd.spawn().expect("spawn zulufs-storage serve");
    match wait_for_serve_ready_or_exit(child, addr, Duration::from_secs(10)) {
        Ok((mut child, stderr)) => {
            let _ = child.kill();
            let _ = child.wait();
            assert!(
                stderr.contains("zulufs-storage daemon listening"),
                "expected listening log on stderr, got:\n{stderr}"
            );
            #[cfg(all(target_os = "linux", feature = "linux-uring"))]
            assert!(
                stderr.contains("linux-io-uring-fixed-buffers"),
                "expected linux-io-uring-fixed-buffers backend on Linux linux-uring serve, got:\n{stderr}"
            );
        }
        Err((status, stderr)) => {
            #[cfg(all(target_os = "linux", feature = "linux-uring"))]
            {
                let _ = status;
                // Unprivileged Linux dev box with default low `RLIMIT_MEMLOCK` or `seccomp`:
                // verify actionable fail-fast diagnostic and verify `--portable-io` boots cleanly.
                assert_actionable_uring_stderr(&stderr);

                let fallback_addr = reserve_ephemeral_addr();
                let mut fb_cmd = Command::new(bin);
                fb_cmd
                    .args(["serve", "--data-dir"])
                    .arg(serve_dir.path())
                    .args([
                        "--listen",
                        &fallback_addr.to_string(),
                        "--workers",
                        "2",
                        "--portable-io",
                    ])
                    .env("RUST_LOG", "info")
                    .stdout(Stdio::null())
                    .stderr(Stdio::piped());
                let fb_child = fb_cmd.spawn().expect("spawn portable fallback serve");
                let (mut fb_child, _fb_stderr) = match wait_for_serve_ready_or_exit(
                    fb_child,
                    fallback_addr,
                    Duration::from_secs(10),
                ) {
                    Ok(res) => res,
                    Err((fb_status, fb_stderr)) => {
                        panic!("portable fallback serve exited early ({fb_status}):\n{fb_stderr}");
                    }
                };
                let _ = fb_child.kill();
                let _ = fb_child.wait();
            }
            #[cfg(not(all(target_os = "linux", feature = "linux-uring")))]
            panic!("zulufs-storage serve exited early ({status}):\n{stderr}");
        }
    }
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
