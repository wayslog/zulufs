//! Subprocess CLI integration tests for `zulufs-mount --fuse-uring` startup guards, fail-fast
//! rejection on kernels without `FUSE_OVER_IO_URING` (zero silent fallback to `/dev/fuse`), and
//! live end-to-end mount verification when running on Linux `>= 6.14` with `FUSE_OVER_IO_URING`
//! enabled.

use std::process::{Command, Stdio};
use std::time::Duration;

use tempfile::TempDir;
use zulufs_fuse::probe_linux_fuse_uring_support;

#[test]
fn zulufs_mount_cli_rejects_invalid_fuse_uring_flag_combinations() {
    let bin = env!("CARGO_BIN_EXE_zulufs-mount");
    let tmp = TempDir::new().expect("tempdir");
    let usrbio_sock = tmp.path().join("usrbio.sock");
    let mp = tmp.path().join("mnt");
    std::fs::create_dir_all(&mp).expect("mkdir mountpoint");

    // 1. `--fuse-uring` + `--fd-holder-sock` MUST fail fast at startup (ADR-0007).
    let out_fd_holder = Command::new(bin)
        .arg("--embedded-test-cluster")
        .arg("--usrbio-sock")
        .arg(&usrbio_sock)
        .arg("--mountpoint")
        .arg(&mp)
        .arg("--fuse-uring")
        .arg("--fd-holder-sock")
        .arg(tmp.path().join("fd-holder.sock"))
        .output()
        .expect("run zulufs-mount with --fuse-uring and --fd-holder-sock");
    assert!(!out_fd_holder.status.success());
    let stderr = String::from_utf8_lossy(&out_fd_holder.stderr);
    assert!(
        stderr.contains("mutually exclusive"),
        "expected mutual-exclusion error, got: {stderr}"
    );

    // 2. `--fuse-uring` + `--standby-upgrade-sock` MUST fail fast (ADR-0007).
    let out_standby = Command::new(bin)
        .arg("--embedded-test-cluster")
        .arg("--usrbio-sock")
        .arg(&usrbio_sock)
        .arg("--mountpoint")
        .arg(&mp)
        .arg("--fuse-uring")
        .arg("--standby-upgrade-sock")
        .arg(tmp.path().join("standby.sock"))
        .output()
        .expect("run zulufs-mount with --fuse-uring and --standby-upgrade-sock");
    assert!(!out_standby.status.success());
    let stderr = String::from_utf8_lossy(&out_standby.stderr);
    assert!(
        stderr.contains("mutually exclusive"),
        "expected standby mutual-exclusion error, got: {stderr}"
    );

    // 3. `--fuse-uring` + `--outgoing-upgrade-sock` MUST fail fast (ADR-0007).
    let out_outgoing = Command::new(bin)
        .arg("--embedded-test-cluster")
        .arg("--usrbio-sock")
        .arg(&usrbio_sock)
        .arg("--mountpoint")
        .arg(&mp)
        .arg("--fuse-uring")
        .arg("--outgoing-upgrade-sock")
        .arg(tmp.path().join("outgoing.sock"))
        .output()
        .expect("run zulufs-mount with --fuse-uring and --outgoing-upgrade-sock");
    assert!(!out_outgoing.status.success());
    let stderr = String::from_utf8_lossy(&out_outgoing.stderr);
    assert!(
        stderr.contains("mutually exclusive"),
        "expected outgoing mutual-exclusion error, got: {stderr}"
    );

    // 4. `--fuse-uring` without `--mountpoint` MUST fail fast instead of silently serving USRBIO-only.
    let out_no_mp = Command::new(bin)
        .arg("--embedded-test-cluster")
        .arg("--usrbio-sock")
        .arg(&usrbio_sock)
        .arg("--fuse-uring")
        .output()
        .expect("run zulufs-mount --fuse-uring without --mountpoint");
    assert!(!out_no_mp.status.success());
    let stderr = String::from_utf8_lossy(&out_no_mp.stderr);
    assert!(
        stderr.contains("--fuse-uring requires --mountpoint"),
        "expected missing mountpoint error, got: {stderr}"
    );

    // 5. `--fuse-uring` + `--handoff-marker` MUST fail fast (ADR-0007).
    let out_marker = Command::new(bin)
        .arg("--embedded-test-cluster")
        .arg("--usrbio-sock")
        .arg(&usrbio_sock)
        .arg("--mountpoint")
        .arg(&mp)
        .arg("--fuse-uring")
        .arg("--handoff-marker")
        .arg(tmp.path().join("handoff.marker"))
        .output()
        .expect("run zulufs-mount with --fuse-uring and --handoff-marker");
    assert!(!out_marker.status.success());
    let stderr = String::from_utf8_lossy(&out_marker.stderr);
    assert!(
        stderr.contains("mutually exclusive"),
        "expected handoff-marker mutual-exclusion error, got: {stderr}"
    );

    // 6. `--fuse-uring-queue-depth 0` MUST fail fast.
    let out_bad_depth = Command::new(bin)
        .arg("--embedded-test-cluster")
        .arg("--usrbio-sock")
        .arg(&usrbio_sock)
        .arg("--mountpoint")
        .arg(&mp)
        .arg("--fuse-uring")
        .arg("--fuse-uring-queue-depth")
        .arg("0")
        .output()
        .expect("run zulufs-mount with --fuse-uring-queue-depth 0");
    assert!(!out_bad_depth.status.success());
    let stderr = String::from_utf8_lossy(&out_bad_depth.stderr);
    assert!(
        stderr.contains("queue_depth"),
        "expected queue_depth validation error, got: {stderr}"
    );
    // 7. `--fuse-uring --allow-other` + `--fd-holder-sock` MUST STILL fail fast (ADR-0007).
    let out_allow_other_fd_holder = Command::new(bin)
        .arg("--embedded-test-cluster")
        .arg("--usrbio-sock")
        .arg(&usrbio_sock)
        .arg("--mountpoint")
        .arg(&mp)
        .arg("--fuse-uring")
        .arg("--allow-other")
        .arg("--fd-holder-sock")
        .arg(tmp.path().join("fd-holder.sock"))
        .output()
        .expect("run zulufs-mount with --fuse-uring --allow-other --fd-holder-sock");
    assert!(!out_allow_other_fd_holder.status.success());
    let stderr = String::from_utf8_lossy(&out_allow_other_fd_holder.stderr);
    assert!(
        stderr.contains("mutually exclusive"),
        "expected mutual-exclusion error with --allow-other, got: {stderr}"
    );
}

#[test]
fn zulufs_mount_cli_fuse_uring_never_silently_falls_back_to_dev_fuse() {
    let bin = env!("CARGO_BIN_EXE_zulufs-mount");
    let tmp = TempDir::new().expect("tempdir");
    let usrbio_sock = tmp.path().join("usrbio.sock");
    let ready_file = tmp.path().join("mount.ready");
    let mp = tmp.path().join("mnt");
    std::fs::create_dir_all(&mp).expect("mkdir mountpoint");

    let kernel_ge_6_14 = matches!(
        probe_linux_fuse_uring_support().ok().flatten(),
        Some(v) if v.supports_fuse_uring()
    );
    let fuse_enable_uring = std::fs::read_to_string("/sys/module/fuse/parameters/enable_uring")
        .map(|s| matches!(s.trim(), "Y" | "y" | "1"))
        .unwrap_or(false);

    if !kernel_ge_6_14 || !fuse_enable_uring {
        // Host either runs < 6.14 (including macOS) or has FUSE_OVER_IO_URING disabled in kernel:
        // `zulufs-mount --fuse-uring` MUST exit with failure and MUST NOT write `ready_file`.
        let out = Command::new(bin)
            .arg("--embedded-test-cluster")
            .arg("--usrbio-sock")
            .arg(&usrbio_sock)
            .arg("--mountpoint")
            .arg(&mp)
            .arg("--ready-file")
            .arg(&ready_file)
            .arg("--fuse-uring")
            .arg("--fuse-uring-queue-depth")
            .arg("2")
            .output()
            .expect("run zulufs-mount --fuse-uring on unsupported host");
        assert!(
            !out.status.success(),
            "zulufs-mount --fuse-uring unexpectedly succeeded on host without FUSE_OVER_IO_URING"
        );
        assert!(
            !ready_file.exists(),
            "ready_file must never be created when FUSE_OVER_IO_URING is unsupported"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("fuse-uring") || stderr.contains("FUSE_OVER_IO_URING"),
            "expected explicit --fuse-uring error message, got: {stderr}"
        );
        // Also verify `--fuse-uring --allow-other --csi-ctl-sock` is accepted by CLI option
        // parsing/validation (not rejected as mutually exclusive) and still fails fast on hosts
        // without FUSE_OVER_IO_URING without writing `ready_file`.
        let out_allow_other = Command::new(bin)
            .arg("--embedded-test-cluster")
            .arg("--usrbio-sock")
            .arg(&usrbio_sock)
            .arg("--csi-ctl-sock")
            .arg(tmp.path().join("mount-ctl.sock"))
            .arg("--mountpoint")
            .arg(&mp)
            .arg("--allow-other")
            .arg("--ready-file")
            .arg(&ready_file)
            .arg("--fuse-uring")
            .arg("--fuse-uring-queue-depth")
            .arg("2")
            .output()
            .expect("run zulufs-mount --fuse-uring --allow-other on unsupported host");
        assert!(
            !out_allow_other.status.success(),
            "zulufs-mount --fuse-uring --allow-other unexpectedly succeeded without FUSE_OVER_IO_URING"
        );
        assert!(
            !ready_file.exists(),
            "ready_file must never be created when --fuse-uring --allow-other is unsupported"
        );
        let stderr_ao = String::from_utf8_lossy(&out_allow_other.stderr);
        assert!(
            !stderr_ao.contains("mutually exclusive")
                && (stderr_ao.contains("fuse-uring") || stderr_ao.contains("FUSE_OVER_IO_URING")),
            "expected explicit kernel/mount --fuse-uring error (not mutual exclusion), got: {stderr_ao}"
        );
        return;
    }

    // Host is Linux >= 6.14 with `/sys/module/fuse/parameters/enable_uring == Y`:
    // attempt a live end-to-end mount (skipping ONLY if an unprivileged container lacks mount caps;
    // any FUSE_OVER_IO_URING negotiation/register error, startup hang, or unclean teardown MUST fail).
    let mut child = Command::new(bin)
        .arg("--embedded-test-cluster")
        .arg("--usrbio-sock")
        .arg(&usrbio_sock)
        .arg("--mountpoint")
        .arg(&mp)
        .arg("--ready-file")
        .arg(&ready_file)
        .arg("--fuse-uring")
        .arg("--fuse-uring-queue-depth")
        .arg("2")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn zulufs-mount --fuse-uring");

    let mut became_ready = false;
    for _ in 0..750 {
        if ready_file.exists() {
            became_ready = true;
            break;
        }
        if let Ok(Some(_status)) = child.try_wait() {
            let out = child
                .wait_with_output()
                .expect("collect early-exited zulufs-mount output");
            assert!(
                !out.status.success(),
                "daemon exited 0 without writing ready_file"
            );
            let stderr = String::from_utf8_lossy(&out.stderr);
            let is_unprivileged_mount_denial = stderr.contains("FuseSession::mount failed")
                && (stderr.contains("Operation not permitted")
                    || stderr.contains("Permission denied")
                    || stderr.contains("EPERM")
                    || stderr.contains("EACCES")
                    || stderr.contains("fusermount")
                    || stderr.contains("/dev/fuse"));
            assert!(
                is_unprivileged_mount_denial,
                "zulufs-mount --fuse-uring failed unexpectedly on Linux >= 6.14 (enable_uring=Y): {stderr}"
            );
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    if !became_ready {
        let _ = child.kill();
        let out = child
            .wait_with_output()
            .expect("collect timed-out zulufs-mount output");
        let stderr = String::from_utf8_lossy(&out.stderr);
        panic!(
            "zulufs-mount --fuse-uring timed out (15s) before writing ready_file on Linux >= 6.14 (enable_uring=Y); stderr: {stderr}"
        );
    }

    let test_file = mp.join("uring_live.txt");
    std::fs::write(&test_file, b"hello-fuse-over-io-uring").expect("write via FUSE_URING");
    let got = std::fs::read(&test_file).expect("read via FUSE_URING");
    assert_eq!(got, b"hello-fuse-over-io-uring");
    std::fs::remove_file(&test_file).expect("unlink via FUSE_URING");

    #[cfg(unix)]
    {
        let _ = Command::new("kill")
            .args(["-TERM", &child.id().to_string()])
            .status();
    }
    #[cfg(not(unix))]
    {
        let _ = child.kill();
    }
    let out = child
        .wait_with_output()
        .expect("wait for zulufs-mount graceful SIGTERM exit");
    #[cfg(unix)]
    assert!(
        out.status.success(),
        "zulufs-mount --fuse-uring exited non-zero on SIGTERM ({:?}): {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
}
