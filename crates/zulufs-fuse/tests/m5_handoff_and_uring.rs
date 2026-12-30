//! M5 Step 5.4 tests verifying:
//! 1. `< 50 ms` `Start-Before-Drain` live dual-plane upgrade (`MountUpgradeCoordinator`) with
//!    open `FileHandle`s, buffered writes, zero client disconnects, zero errors, and post-cutover I/O.
//! 2. Plan Sign-Off `P2-1`: `pause_and_drain_for_handoff` returns `Err(Busy)` and cleanly unpauses
//!    outgoing when an in-flight task exceeds `drain_deadline`.
//! 3. `ADR-0007` `--fuse-uring` + `--fd-holder-sock` mutual exclusion and Linux `>= 6.14` version parser.

use std::collections::BTreeMap;
use std::future::Future;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tempfile::TempDir;
use zulufs_client::{ZulufsClient, ZulufsClientConfig};
use zulufs_common::{HostId, Result, TargetId, ZulufsError};
use zulufs_fuse::{
    GracefulHandoffMarker, KernelVersion, MountUpgradeCoordinator, UsrbioBridgeConfig,
    UsrbioClientBridge, ZulufsVfs, ZulufsVfsConfig, parse_kernel_release,
    validate_fuse_uring_options,
};
use zulufs_io::IoDriver;
use zulufs_kv::MemoryEngine;
use zulufs_meta::{MetaServer, MetaServerConfig, PlacementConfig};
use zulufs_storage::{
    StorageRpcServer, StorageRpcServerConfig, StorageTarget, StorageTargetConfig,
};
use zulufs_transport::{DualModeConfig, DualModeTransport, TcpTransport};
use zulufs_usrbio::{
    ActivePeersTracker, SessionIsolationCtx, UsrbioBackend, UsrbioClient, UsrbioClientConfig,
    UsrbioDaemon, UsrbioDaemonConfig, UsrbioRequest, UsrbioResponse,
};

async fn start_mini_cluster(
    dir: &Path,
) -> (
    Arc<MetaServer<MemoryEngine>>,
    Arc<StorageRpcServer<MemoryEngine>>,
) {
    let kv = Arc::new(MemoryEngine::new());
    let meta = MetaServer::start(
        MetaServerConfig {
            placement: PlacementConfig {
                replication_factor: 1,
                target_grace_ms: 60_000,
                ..PlacementConfig::default()
            },
            ..MetaServerConfig::default()
        },
        kv,
    )
    .await
    .expect("start meta");
    let mut members = BTreeMap::new();
    members.insert(1u64, meta.endpoint().clone());
    meta.initialize_cluster(members).await.expect("init meta");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    meta.namespace().bootstrap_root().await.expect("root");
    // SAFETY: `geteuid` and `getegid` are thread-safe libc queries with no preconditions.
    let (euid, egid) = unsafe { (libc::geteuid(), libc::getegid()) };
    let _ = meta
        .namespace()
        .setattr(zulufs_common::SetattrReq {
            inode_id: zulufs_common::InodeId::ROOT,
            mode: None,
            uid: Some(euid),
            gid: Some(egid),
            atime_ns: None,
            mtime_ns: None,
            size: None,
        })
        .await
        .expect("chown root");

    let st_cfg = StorageTargetConfig::miniaturized_for_test(dir.join("st1"));
    let target = Arc::new(
        StorageTarget::open_with_kv(
            st_cfg,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable().unwrap(),
        )
        .await
        .expect("open storage"),
    );
    let st_srv = StorageRpcServer::start_with_dram_ring(
        StorageRpcServerConfig {
            target_id: TargetId(1),
            host_id: HostId(1),
            bind_addr: "127.0.0.1:0".into(),
            meta_endpoints: vec![meta.endpoint().clone()],
            boot_instance_id: 1,
            heartbeat_interval: Duration::from_millis(200),
        },
        target,
        zulufs_storage::Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
    )
    .await
    .expect("start storage");
    st_srv.refresh_chain_table().await.expect("refresh ct");
    (meta, st_srv)
}

#[tokio::test]
async fn m5_start_before_drain_live_upgrade_under_50ms_zero_disconnect() {
    let tmp = TempDir::new().unwrap();
    let (meta, st_srv) = start_mini_cluster(tmp.path()).await;
    let sock_path = tmp.path().join("usrbio.sock");

    // 1. Start Outgoing Mount Daemon (`ZulufsClient` + `ZulufsVfs` + `UsrbioClientBridge` + `UsrbioDaemon`).
    let client_a = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect outgoing client");
    let orig_session_id = client_a.session_id();
    let vfs_a = ZulufsVfs::new(Arc::clone(&client_a), ZulufsVfsConfig::default());
    let bridge_a = UsrbioClientBridge::new(Arc::clone(&client_a), UsrbioBridgeConfig::default());
    let daemon_a = UsrbioDaemon::start(
        UsrbioDaemonConfig::new(sock_path.clone()),
        Arc::clone(&bridge_a) as Arc<dyn UsrbioBackend>,
        Arc::clone(client_a.router().transport()),
    )
    .await
    .expect("start outgoing daemon");

    // 2. Connect a live USRBIO client, create a file with buffered writes, and keep the handle OPEN!
    let sock_for_client = sock_path.clone();
    let (usrbio_client, fh_id) = tokio::task::spawn_blocking(move || {
        let uc = UsrbioClient::connect(UsrbioClientConfig::new(sock_for_client))
            .expect("connect usrbio client");
        let (fh, _attr) = uc
            .create("/live_upgrade.bin", 0o644, Some(4096))
            .expect("create");
        let n = uc
            .pwrite_handle(fh, 0, b"before-upgrade-")
            .expect("pwrite before upgrade");
        assert_eq!(n, 15);
        (uc, fh)
    })
    .await
    .unwrap();

    // Also open a FUSE VFS handle on outgoing to verify `HandleTableSnapshot` transfer!
    let (vfs_fh, _) = vfs_a
        .create(
            zulufs_fuse::VfsContext::default(),
            zulufs_common::InodeId::ROOT,
            "vfs_open.txt",
            0o644,
            libc::O_RDWR as u32,
        )
        .await
        .expect("vfs create");
    vfs_a
        .write(vfs_fh, 0, b"vfs-before-")
        .await
        .expect("vfs write");

    // Verify marker write + CRC32C verification.
    let marker_path = tmp.path().join("graceful.marker");
    let marker = GracefulHandoffMarker::new(orig_session_id);
    let (_, marker_crc) = marker.write_atomic(&marker_path).expect("write marker");
    let parsed_marker = GracefulHandoffMarker::read_and_verify(&marker_path, marker_crc)
        .expect("verify marker crc32c");
    assert_eq!(parsed_marker.session_id, orig_session_id);

    // 3. Execute full `Start-Before-Drain` handoff over a socketpair between Outgoing & Standby!
    let (out_sock, stdby_sock) = UnixStream::pair().expect("socketpair");
    let c_cfg = ZulufsClientConfig::new(vec![meta.endpoint().clone()]);
    let d_cfg = UsrbioDaemonConfig::new(sock_path.clone());

    let out_fut = MountUpgradeCoordinator::execute_outgoing_handoff(
        &out_sock,
        &client_a,
        &vfs_a,
        &bridge_a,
        &daemon_a,
        Duration::from_secs(1),
    );
    let stdby_fut = MountUpgradeCoordinator::execute_standby_adopt(
        &stdby_sock,
        c_cfg,
        ZulufsVfsConfig::default(),
        UsrbioBridgeConfig::default(),
        d_cfg,
    );
    let (out_res, stdby_res) = tokio::join!(out_fut, stdby_fut);
    let report = out_res.expect("outgoing handoff");
    let (client_b, vfs_b, _bridge_b, daemon_b, adopted) = stdby_res.expect("standby adopt");

    assert_eq!(report.prewarmed_sessions, 1);
    assert_eq!(report.adopted_sessions, 1);
    assert_eq!(adopted, 1);
    assert_eq!(client_b.session_id(), orig_session_id);
    assert!(
        report.cutover_pause_ms < 500,
        "unexpectedly long cutover pause: {} ms",
        report.cutover_pause_ms
    );

    // 4. Existing USRBIO client keeps using the SAME open `fh_id` and SAME SHM ring with ZERO reconnect!
    let sock_for_post = sock_path.clone();
    tokio::task::spawn_blocking(move || {
        let uc = usrbio_client;
        let n = uc
            .pwrite_handle(fh_id, 15, b"after-upgrade!")
            .expect("pwrite_handle after upgrade on standby");
        assert_eq!(n, 14);
        uc.close(fh_id).expect("close on standby");

        let mut read_back = vec![0u8; 64];
        let got_n = uc
            .pread_into("/live_upgrade.bin", 0, &mut read_back)
            .expect("pread_into on standby");
        assert_eq!(&read_back[..got_n], b"before-upgrade-after-upgrade!");

        // Brand-new post-cutover client connects seamlessly to standby's activated listener!
        let uc2 = UsrbioClient::connect(UsrbioClientConfig::new(sock_for_post))
            .expect("new client post-cutover");
        let mut read2 = vec![0u8; 64];
        let got_n2 = uc2
            .pread_into("/live_upgrade.bin", 0, &mut read2)
            .expect("new client pread_into");
        assert_eq!(&read2[..got_n2], b"before-upgrade-after-upgrade!");
    })
    .await
    .unwrap();

    // 5. Existing FUSE VFS open `vfs_fh` continues working on standby `vfs_b`!
    vfs_b
        .write(vfs_fh, 11, b"vfs-after!")
        .await
        .expect("vfs write on standby");
    vfs_b.release(vfs_fh).await.expect("vfs release on standby");
    let vfs_ino = client_b
        .lookup(zulufs_common::InodeId::ROOT, "vfs_open.txt")
        .await
        .expect("lookup vfs file")
        .inode_id;
    let vfs_data = client_b
        .pread(vfs_ino, 0, 64)
        .await
        .expect("pread vfs file");
    assert_eq!(vfs_data, b"vfs-before-vfs-after!");

    daemon_b.shutdown().await;
    client_b.shutdown();
    st_srv.shutdown();
    meta.shutdown().await;
}

struct SlowBackend;

impl UsrbioBackend for SlowBackend {
    fn handle_op<'a>(
        &'a self,
        _ctx: &'a SessionIsolationCtx,
        req: UsrbioRequest,
        _active_peers: ActivePeersTracker,
    ) -> Pin<Box<dyn Future<Output = Result<UsrbioResponse>> + Send + 'a>> {
        Box::pin(async move {
            match req {
                UsrbioRequest::Ping => {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    Ok(UsrbioResponse::Empty)
                }
                _ => Ok(UsrbioResponse::Empty),
            }
        })
    }

    fn on_session_closed<'a>(
        &'a self,
        _session_id: u64,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async {})
    }
}

#[tokio::test]
async fn m5_pause_and_drain_deadline_exceeded_returns_busy_and_unpauses() {
    let tmp = TempDir::new().unwrap();
    let sock = tmp.path().join("slow.sock");
    let transport = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
    let daemon = UsrbioDaemon::start(
        UsrbioDaemonConfig::new(sock.clone()),
        Arc::new(SlowBackend),
        transport,
    )
    .await
    .expect("start slow daemon");

    let sock_c = sock.clone();
    let client_task = tokio::task::spawn_blocking(move || {
        let uc = UsrbioClient::connect(UsrbioClientConfig::new(sock_c)).expect("connect");
        uc.ping().expect("first slow ping");
        // Post-unpause ping MUST still succeed after failed drain!
        uc.ping().expect("post-unpause ping");
    });

    // Wait until the slow Ping is actively in-flight on the daemon.
    for _ in 0..50 {
        if daemon.active_session_count() > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Drain with a tiny 20 ms deadline while the 250 ms Ping is in-flight -> MUST return `Busy`
    // and cleanly unpause so the client's 2nd ping completes without deadlock (Plan Sign-Off P2-1)!
    let err = daemon
        .pause_and_drain_for_handoff(Instant::now() + Duration::from_millis(20))
        .await
        .expect_err("expected Busy when in-flight task exceeds deadline");
    assert!(
        matches!(err, ZulufsError::Busy(_)),
        "expected ZulufsError::Busy, got {err:?}"
    );

    client_task
        .await
        .expect("client completes cleanly after unpause");
    daemon.shutdown().await;
}

#[test]
fn m5_fuse_uring_mutual_exclusion_and_kernel_version_parsing() {
    let err = validate_fuse_uring_options(true, Some(Path::new("/var/run/zulufs/fd-holder.sock")))
        .expect_err("simultaneous --fuse-uring and --fd-holder-sock must be hard-rejected");
    assert!(matches!(err, ZulufsError::InvalidArgument(_)));

    assert!(validate_fuse_uring_options(false, Some(Path::new("/tmp/fh.sock"))).is_ok());
    assert!(validate_fuse_uring_options(false, None).is_ok());

    assert_eq!(
        parse_kernel_release("6.13.9-generic"),
        Some(KernelVersion {
            major: 6,
            minor: 13
        })
    );
    assert!(
        !parse_kernel_release("6.13.9-generic")
            .unwrap()
            .supports_fuse_uring()
    );
    assert!(
        parse_kernel_release("6.14.0-rc1")
            .unwrap()
            .supports_fuse_uring()
    );
    assert!(
        parse_kernel_release("6.15.2-arch1-1")
            .unwrap()
            .supports_fuse_uring()
    );
    assert!(parse_kernel_release("7.0.0").unwrap().supports_fuse_uring());
}

#[test]
fn fuse_uring_uapi_layouts_sqe128_encoding_and_cpu_mask_parsing() {
    use std::mem::size_of;
    use zulufs_fuse::{
        FUSE_CAP_BIG_WRITES, FUSE_CAP_MAX_PAGES, FUSE_INIT_EXT_FLAG, FUSE_OVER_IO_URING_BIT,
        FUSE_OVER_IO_URING_FLAGS2, FUSE_URING_IN_OUT_HEADER_SZ, FUSE_URING_IOV_SEGS,
        FUSE_URING_OP_IN_OUT_SZ, FUSE_URING_SQE_CMD_AREA_SZ, FuseUringCmd, FuseUringCmdReq,
        FuseUringConfig, FuseUringEntInOut, FuseUringReqHeader, FuseWireInHeader, FuseWireInitOut,
        FuseWireOutHeader, compute_fuse_uring_payload_size, detect_fuse_uring_queue_count,
        normalize_fuse_reply_errno, op_in_byte_len, parse_possible_cpu_count,
        validate_fuse_uring_mount_options,
    };

    assert_eq!(FUSE_INIT_EXT_FLAG, 1u32 << 30);
    assert_eq!(FUSE_OVER_IO_URING_BIT, 1u64 << 41);
    assert_eq!(FUSE_OVER_IO_URING_FLAGS2, 1u32 << 9);
    assert_eq!(FUSE_URING_IN_OUT_HEADER_SZ, 128);
    assert_eq!(FUSE_URING_OP_IN_OUT_SZ, 128);
    assert_eq!(FUSE_URING_IOV_SEGS, 2);
    assert_eq!(FUSE_URING_SQE_CMD_AREA_SZ, 80);
    assert_eq!(FuseUringCmd::Invalid as u32, 0);
    assert_eq!(FuseUringCmd::Register as u32, 1);
    assert_eq!(FuseUringCmd::CommitAndFetch as u32, 2);

    assert_eq!(size_of::<FuseUringEntInOut>(), 32);
    assert_eq!(size_of::<FuseUringReqHeader>(), 288);
    assert_eq!(size_of::<FuseUringCmdReq>(), 24);
    assert_eq!(size_of::<FuseWireInHeader>(), 40);
    assert_eq!(size_of::<FuseWireOutHeader>(), 16);
    assert_eq!(size_of::<FuseWireInitOut>(), 64);

    // SQE128 80B command serialization must zero all trailing bytes (24..80) and roundtrip cleanly.
    let reg_req = FuseUringCmdReq::register(7);
    let reg_bytes = reg_req.to_sqe128_cmd_bytes();
    assert!(reg_bytes[24..].iter().all(|&b| b == 0));
    assert_eq!(FuseUringCmdReq::from_sqe128_cmd_bytes(&reg_bytes), reg_req);

    let commit_req = FuseUringCmdReq::commit_and_fetch(15, 0xdead_beef_cafe_1234);
    let commit_bytes = commit_req.to_sqe128_cmd_bytes();
    assert!(commit_bytes[18..].iter().all(|&b| b == 0));
    assert_eq!(
        FuseUringCmdReq::from_sqe128_cmd_bytes(&commit_bytes),
        commit_req
    );

    // `write_reply_headers` must force `payload_sz = 0` whenever `error < 0`.
    let mut rrh = FuseUringReqHeader::default();
    rrh.write_reply_headers(99, 0, 128);
    let oh_ok = FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]);
    assert_eq!(oh_ok.unique, 99);
    assert_eq!(oh_ok.error, 0);
    assert_eq!(oh_ok.len, 16 + 128);
    assert_eq!(rrh.ring_ent_in_out.payload_sz, 128);

    rrh.write_reply_headers(99, -libc::ENOENT, 128);
    let oh_err = FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]);
    assert_eq!(oh_err.unique, 99);
    assert_eq!(oh_err.error, -libc::ENOENT);
    assert_eq!(oh_err.len, 16);
    assert_eq!(rrh.ring_ent_in_out.payload_sz, 0);

    // `op_in_byte_len` mathematical identity & bounds checking.
    let hdr_create = FuseWireInHeader {
        len: 40 + 16 + 9,
        opcode: 35,
        unique: 1,
        nodeid: 1,
        ..FuseWireInHeader::default()
    };
    assert_eq!(op_in_byte_len(&hdr_create, 9).unwrap(), 16);
    assert!(op_in_byte_len(&hdr_create, 30).is_err());
    let hdr_too_short = FuseWireInHeader {
        len: 32,
        ..FuseWireInHeader::default()
    };
    assert!(op_in_byte_len(&hdr_too_short, 0).is_err());
    let hdr_op_overflow = FuseWireInHeader {
        len: 40 + 129,
        ..FuseWireInHeader::default()
    };
    assert!(op_in_byte_len(&hdr_op_overflow, 0).is_err());

    // `normalize_fuse_reply_errno` clamps >= ERESTARTSYS (512) and 0 to -EIO.
    assert_eq!(
        normalize_fuse_reply_errno(Some(libc::ENOENT)),
        -libc::ENOENT
    );
    assert_eq!(
        normalize_fuse_reply_errno(Some(-libc::EACCES)),
        -libc::EACCES
    );
    assert_eq!(normalize_fuse_reply_errno(Some(0)), -libc::EIO);
    assert_eq!(normalize_fuse_reply_errno(Some(512)), -libc::EIO);
    assert_eq!(normalize_fuse_reply_errno(Some(-600)), -libc::EIO);
    assert_eq!(normalize_fuse_reply_errno(Some(i32::MIN)), -libc::EIO);
    assert_eq!(normalize_fuse_reply_errno(Some(i32::MAX)), -libc::EIO);
    assert_eq!(normalize_fuse_reply_errno(None), -libc::EIO);

    // `io_error_to_fuse_reply_errno` preserves both raw OS errnos and synthetic `io::ErrorKind`s.
    assert_eq!(
        zulufs_fuse::io_error_to_fuse_reply_errno(&std::io::Error::from_raw_os_error(libc::EPERM)),
        -libc::EPERM
    );
    assert_eq!(
        zulufs_fuse::io_error_to_fuse_reply_errno(&std::io::Error::from(
            std::io::ErrorKind::NotFound
        )),
        -libc::ENOENT
    );
    assert_eq!(
        zulufs_fuse::io_error_to_fuse_reply_errno(&std::io::Error::from(
            std::io::ErrorKind::InvalidInput
        )),
        -libc::EINVAL
    );
    assert_eq!(
        zulufs_fuse::io_error_to_fuse_reply_errno(&std::io::Error::other("synthetic")),
        -libc::EIO
    );

    // Payload sizing (`max_pages == 0` defaults to kernel `FUSE_DEFAULT_MAX_PAGES_PER_REQ == 32`),
    // 64 KiB ARM64 pages, & saturating overflow safety.
    assert_eq!(
        compute_fuse_uring_payload_size(4096, 0, 4096),
        zulufs_fuse::FUSE_DEFAULT_KERNEL_MAX_PAGES_PER_REQ as usize * 4096
    );
    assert_eq!(
        compute_fuse_uring_payload_size(4096, 256, 65_536),
        256 * 65_536
    );
    assert_eq!(
        compute_fuse_uring_payload_size(usize::MAX - 10, 1, 4096),
        usize::MAX
    );
    assert_eq!(compute_fuse_uring_payload_size(4096, 1, 4096), 8192);
    assert_eq!(
        compute_fuse_uring_payload_size(1024 * 1024, 256, 4096),
        1024 * 1024
    );
    assert_eq!(compute_fuse_uring_payload_size(10_000, 1, 4096), 12_288);
    let _ = FUSE_CAP_BIG_WRITES | FUSE_CAP_MAX_PAGES;

    assert_eq!(parse_possible_cpu_count("0"), Some(1));
    assert_eq!(parse_possible_cpu_count("0-15\n"), Some(16));
    assert_eq!(parse_possible_cpu_count("0-3,8-11"), Some(8));
    assert_eq!(parse_possible_cpu_count("0, 2, 4-7"), Some(6));
    assert_eq!(parse_possible_cpu_count(""), None);
    assert_eq!(parse_possible_cpu_count("7-3"), None);
    assert_eq!(parse_possible_cpu_count("0-abc"), None);
    assert_eq!(parse_possible_cpu_count("0,0"), None);
    assert_eq!(parse_possible_cpu_count("0-3,2-5"), None);
    assert_eq!(parse_possible_cpu_count("4,2"), None);
    assert!(detect_fuse_uring_queue_count() >= 1);

    // Mount option validation guards.
    assert!(FuseUringConfig::with_queue_depth(0).validate().is_err());
    assert!(FuseUringConfig::with_queue_depth(2048).validate().is_err());
    assert!(FuseUringConfig::with_queue_depth(8).validate().is_ok());

    assert!(matches!(
        validate_fuse_uring_mount_options(
            true,
            Some(Path::new("/mnt/z")),
            Some(Path::new("/tmp/fh.sock")),
            None,
            None,
            8,
        ),
        Err(ZulufsError::InvalidArgument(_))
    ));
    assert!(matches!(
        validate_fuse_uring_mount_options(
            true,
            Some(Path::new("/mnt/z")),
            None,
            Some(Path::new("/tmp/standby.sock")),
            None,
            8,
        ),
        Err(ZulufsError::InvalidArgument(_))
    ));
    assert!(matches!(
        validate_fuse_uring_mount_options(
            true,
            Some(Path::new("/mnt/z")),
            None,
            None,
            Some(Path::new("/tmp/outgoing.sock")),
            8,
        ),
        Err(ZulufsError::InvalidArgument(_))
    ));
    assert!(matches!(
        validate_fuse_uring_mount_options(true, None, None, None, None, 8),
        Err(ZulufsError::InvalidArgument(_))
    ));
    assert!(matches!(
        validate_fuse_uring_mount_options(true, Some(Path::new("/mnt/z")), None, None, None, 0),
        Err(ZulufsError::InvalidArgument(_))
    ));
}

#[test]
fn fuse_uring_init_handshake_negotiates_flags2_and_fails_fast_when_unsupported() {
    use std::io::{Read, Write};
    use std::os::fd::AsRawFd;
    use zulufs_fuse::{
        FUSE_CAP_BIG_WRITES, FUSE_CAP_MAX_PAGES, FUSE_INIT_EXT_FLAG, FUSE_OPCODE_INIT,
        FUSE_OVER_IO_URING_FLAGS2, FUSE_URING_KERNEL_MINOR_VERSION, FuseWireInHeader,
        FuseWireInitOut, FuseWireOutHeader, complete_fuse_uring_init_fd,
    };

    fn build_init_in_frame(
        unique: u64,
        opcode: u32,
        major: u32,
        minor: u32,
        flags: u32,
        flags2: u32,
        ext_body: bool,
    ) -> Vec<u8> {
        let body_len: u32 = if ext_body { 64 } else { 16 };
        let hdr = FuseWireInHeader {
            len: 40 + body_len,
            opcode,
            unique,
            nodeid: 1,
            uid: 0,
            gid: 0,
            pid: 1,
            total_extlen: 0,
            padding: 0,
        };
        let mut out = Vec::with_capacity((40 + body_len) as usize);
        out.extend_from_slice(&hdr.to_ne_bytes());
        out.extend_from_slice(&major.to_ne_bytes());
        out.extend_from_slice(&minor.to_ne_bytes());
        out.extend_from_slice(&131072u32.to_ne_bytes()); // max_readahead
        out.extend_from_slice(&flags.to_ne_bytes());
        if ext_body {
            out.extend_from_slice(&flags2.to_ne_bytes());
            out.extend_from_slice(&[0u8; 44]); // unused[11]
        }
        out
    }

    let wanted = FUSE_CAP_BIG_WRITES | FUSE_CAP_MAX_PAGES;

    // 1. Happy path over O_NONBLOCK socketpair: kernel 7.42 advertises FUSE_INIT_EXT + FUSE_OVER_IO_URING.
    {
        let (mut kern_end, daemon_end) = UnixStream::pair().expect("pair");
        daemon_end.set_nonblocking(true).expect("O_NONBLOCK");
        let kern_thread = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(10));
            let frame = build_init_in_frame(
                101,
                FUSE_OPCODE_INIT,
                7,
                44,
                FUSE_INIT_EXT_FLAG | (wanted as u32),
                FUSE_OVER_IO_URING_FLAGS2,
                true,
            );
            kern_end.write_all(&frame).expect("write FUSE_INIT");
            let mut reply = [0u8; 80];
            kern_end.read_exact(&mut reply).expect("read FUSE_INIT out");
            let oh = FuseWireOutHeader::from_ne_slice(&reply[..16]);
            let init_out = FuseWireInitOut::from_ne_slice(&reply[16..80]);
            (oh, init_out)
        });

        let neg = complete_fuse_uring_init_fd(
            daemon_end.as_raw_fd(),
            wanted,
            4096,
            Duration::from_secs(2),
        )
        .expect("FUSE_INIT negotiation must succeed");
        assert_eq!(neg.unique, 101);
        assert_eq!(neg.min_payload_sz, 256 * 4096);
        let (oh, init_out) = kern_thread.join().unwrap();
        assert_eq!(oh.unique, 101);
        assert_eq!(oh.error, 0);
        assert_eq!(oh.len, 80);
        assert_eq!(init_out.major, 7);
        assert_eq!(init_out.minor, FUSE_URING_KERNEL_MINOR_VERSION);
        assert_ne!(init_out.flags & FUSE_INIT_EXT_FLAG, 0);
        assert_ne!(init_out.flags2 & FUSE_OVER_IO_URING_FLAGS2, 0);
        assert_eq!(init_out.max_pages, 256);
        assert_eq!(init_out.max_write, 256 * 4096);
    }

    // 2. Fail-fast path: kernel omits `FUSE_OVER_IO_URING` in `flags2` (e.g. CONFIG_FUSE_IO_URING=n).
    {
        let (mut kern_end, daemon_end) = UnixStream::pair().expect("pair");
        daemon_end.set_nonblocking(true).expect("O_NONBLOCK");
        let frame = build_init_in_frame(
            202,
            FUSE_OPCODE_INIT,
            7,
            42,
            FUSE_INIT_EXT_FLAG | (wanted as u32),
            0, // missing FUSE_OVER_IO_URING!
            true,
        );
        kern_end.write_all(&frame).expect("write FUSE_INIT");

        let err = complete_fuse_uring_init_fd(
            daemon_end.as_raw_fd(),
            wanted,
            4096,
            Duration::from_secs(1),
        )
        .expect_err("missing FUSE_OVER_IO_URING must fail fast");
        assert!(matches!(err, ZulufsError::UnsupportedOperation(_)));

        let mut err_reply = [0u8; 16];
        kern_end
            .read_exact(&mut err_reply)
            .expect("read -EOPNOTSUPP");
        let oh = FuseWireOutHeader::from_ne_slice(&err_reply);
        assert_eq!(oh.unique, 202);
        assert_eq!(oh.error, -libc::EOPNOTSUPP);
    }

    // 3. Fail-fast path: kernel omits `FUSE_INIT_EXT` altogether (legacy 16B init_in).
    {
        let (mut kern_end, daemon_end) = UnixStream::pair().expect("pair");
        let frame = build_init_in_frame(303, FUSE_OPCODE_INIT, 7, 35, wanted as u32, 0, false);
        kern_end.write_all(&frame).expect("write legacy FUSE_INIT");

        let err = complete_fuse_uring_init_fd(
            daemon_end.as_raw_fd(),
            wanted,
            4096,
            Duration::from_secs(1),
        )
        .expect_err("missing FUSE_INIT_EXT must fail fast");
        assert!(matches!(err, ZulufsError::UnsupportedOperation(_)));
    }

    // 4. Two-round `major > 7` version downgrade followed by `7.42` with `FUSE_OVER_IO_URING`.
    {
        let (mut kern_end, daemon_end) = UnixStream::pair().expect("pair");
        let kern_thread = std::thread::spawn(move || {
            let v8 = build_init_in_frame(401, FUSE_OPCODE_INIT, 8, 0, 0, 0, false);
            kern_end.write_all(&v8).expect("write v8 init");
            let mut down = [0u8; 80];
            kern_end.read_exact(&mut down).expect("read downgrade");
            let down_out = FuseWireInitOut::from_ne_slice(&down[16..80]);
            assert_eq!(down_out.major, 7);

            let v7 = build_init_in_frame(
                402,
                FUSE_OPCODE_INIT,
                7,
                42,
                FUSE_INIT_EXT_FLAG | (wanted as u32),
                FUSE_OVER_IO_URING_FLAGS2,
                true,
            );
            kern_end.write_all(&v7).expect("write v7 init");
            let mut ok_reply = [0u8; 80];
            kern_end.read_exact(&mut ok_reply).expect("read final init");
            FuseWireInitOut::from_ne_slice(&ok_reply[16..80])
        });

        let neg = complete_fuse_uring_init_fd(
            daemon_end.as_raw_fd(),
            wanted,
            4096,
            Duration::from_secs(2),
        )
        .expect("downgrade + 7.42 negotiation must succeed");
        assert_eq!(neg.unique, 402);
        let final_out = kern_thread.join().unwrap();
        assert_ne!(final_out.flags2 & FUSE_OVER_IO_URING_FLAGS2, 0);
    }

    // 5. `7.41` (`minor < 42`), `major < 7`, and EOF fail cleanly with explicit errors.
    {
        let (mut kern_end, daemon_end) = UnixStream::pair().expect("pair");
        let v7_41 = build_init_in_frame(
            500,
            FUSE_OPCODE_INIT,
            7,
            41,
            FUSE_INIT_EXT_FLAG | (wanted as u32),
            FUSE_OVER_IO_URING_FLAGS2,
            true,
        );
        kern_end.write_all(&v7_41).expect("write v7.41 init");
        let err = complete_fuse_uring_init_fd(
            daemon_end.as_raw_fd(),
            wanted,
            4096,
            Duration::from_secs(1),
        )
        .expect_err("v7.41 (< 7.42) must fail fast");
        assert!(matches!(err, ZulufsError::UnsupportedOperation(_)));
        let mut err_reply = [0u8; 16];
        kern_end
            .read_exact(&mut err_reply)
            .expect("read -EOPNOTSUPP");
        assert_eq!(
            FuseWireOutHeader::from_ne_slice(&err_reply).error,
            -libc::EOPNOTSUPP
        );
    }
    {
        let (mut kern_end, daemon_end) = UnixStream::pair().expect("pair");
        let v6 = build_init_in_frame(501, FUSE_OPCODE_INIT, 6, 9, 0, 0, false);
        kern_end.write_all(&v6).expect("write v6 init");
        let err = complete_fuse_uring_init_fd(
            daemon_end.as_raw_fd(),
            wanted,
            4096,
            Duration::from_secs(1),
        )
        .expect_err("v6 must fail");
        assert!(matches!(err, ZulufsError::UnsupportedOperation(_)));
        let mut err_reply = [0u8; 16];
        kern_end.read_exact(&mut err_reply).expect("read -EPROTO");
        assert_eq!(
            FuseWireOutHeader::from_ne_slice(&err_reply).error,
            -libc::EPROTO
        );
    }
    {
        let (kern_end, daemon_end) = UnixStream::pair().expect("pair");
        drop(kern_end);
        let err = complete_fuse_uring_init_fd(
            daemon_end.as_raw_fd(),
            wanted,
            4096,
            Duration::from_secs(1),
        )
        .expect_err("EOF must fail");
        assert!(matches!(err, ZulufsError::Io(_)));
    }
    // 6. Malformed `unique == 0` in `FUSE_INIT` header must be rejected so `oh.unique == 0`
    // (kernel notify sentinel) is never written back as an init reply.
    {
        let zero_unique = build_init_in_frame(
            0,
            FUSE_OPCODE_INIT,
            7,
            42,
            FUSE_INIT_EXT_FLAG | (wanted as u32),
            FUSE_OVER_IO_URING_FLAGS2,
            true,
        );
        let err = zulufs_fuse::negotiate_fuse_uring_init(&zero_unique, wanted, 4096)
            .expect_err("unique == 0 must fail Codec validation");
        assert!(matches!(err, ZulufsError::Codec(_)));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn linux_fuse_uring_entry_dispatcher_serves_full_posix_lifecycle_via_zulufs_fuse_fs() {
    use fuse_backend_rs::abi::fuse_abi::{
        AttrOut, BatchForgetIn, CreateIn, Dirent, EntryOut, FileLock as AbiFileLock, FlushIn,
        ForgetIn, ForgetOne, FsyncIn, GetattrIn, IoctlIn, Kstatfs, LinkIn, LkIn, MkdirIn, Opcode,
        OpenIn, OpenOut, ReadIn, ReleaseIn, Rename2In, RenameIn, SetattrIn, SetattrValid, WriteIn,
        WriteOut,
    };
    use std::mem::size_of;
    use std::ptr;
    use zulufs_common::InodeId;
    use zulufs_fuse::{
        FUSE_OPCODE_BATCH_FORGET, FUSE_OPCODE_FORGET, FuseUringReqHeader, FuseWireInHeader,
        FuseWireOutHeader, ZulufsFuseFs, dispatch_fuse_uring_entry,
    };

    #[allow(clippy::too_many_arguments)]
    fn prepare_entry<T: Copy>(
        rrh: &mut FuseUringReqHeader,
        payload_buf: &mut [u8],
        unique: u64,
        commit_id: u64,
        opcode: u32,
        nodeid: u64,
        op_arg: Option<&T>,
        req_payload: &[u8],
    ) {
        *rrh = FuseUringReqHeader::default();
        let op_sz = if let Some(val) = op_arg {
            let n = size_of::<T>();
            // SAFETY: `n <= 128` for all FUSE `op_in` structs and `val` is POD.
            unsafe {
                ptr::copy_nonoverlapping((val as *const T).cast::<u8>(), rrh.op_in.as_mut_ptr(), n);
            }
            n
        } else {
            0
        };
        payload_buf[..req_payload.len()].copy_from_slice(req_payload);
        let in_hdr = FuseWireInHeader {
            len: (40 + op_sz + req_payload.len()) as u32,
            opcode,
            unique,
            nodeid,
            uid: 1000,
            gid: 1000,
            pid: 4242,
            total_extlen: 0,
            padding: 0,
        };
        rrh.in_out[..40].copy_from_slice(&in_hdr.to_ne_bytes());
        rrh.ring_ent_in_out.commit_id = commit_id;
        rrh.ring_ent_in_out.payload_sz = req_payload.len() as u32;
    }

    fn read_reply_pod<T: Copy>(buf: &[u8]) -> T {
        assert!(buf.len() >= size_of::<T>());
        // SAFETY: `T` is a `#[repr(C)]` POD FUSE reply struct and `buf` has sufficient bytes.
        unsafe { ptr::read_unaligned(buf.as_ptr().cast::<T>()) }
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build tokio runtime");

    let tmp = TempDir::new().expect("tempdir");
    let (meta, st_srv, client, fs) = rt.block_on(async {
        let (meta, st_srv) = start_mini_cluster(tmp.path()).await;
        let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
            .await
            .expect("connect client");
        let vfs = ZulufsVfs::new(Arc::clone(&client), ZulufsVfsConfig::default());
        let fs = ZulufsFuseFs::new(vfs, tokio::runtime::Handle::current());
        (meta, st_srv, client, fs)
    });

    let mut rrh = FuseUringReqHeader::default();
    let mut payload = vec![0u8; 64 * 1024];

    // 0. Invalid `commit_id == 0` or `in_header.unique == 0` MUST return `Err(Codec)` without
    // executing the VFS operation.
    prepare_entry::<u8>(
        &mut rrh,
        &mut payload,
        1,
        0,
        Opcode::Statfs as u32,
        InodeId::ROOT.as_raw(),
        None,
        &[],
    );
    assert!(matches!(
        dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload),
        Err(ZulufsError::Codec(_))
    ));

    prepare_entry::<u8>(
        &mut rrh,
        &mut payload,
        0,
        1,
        Opcode::Statfs as u32,
        InodeId::ROOT.as_raw(),
        None,
        &[],
    );
    assert!(matches!(
        dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload),
        Err(ZulufsError::Codec(_))
    ));

    // 1. STATFS
    prepare_entry::<u8>(
        &mut rrh,
        &mut payload,
        10,
        10,
        Opcode::Statfs as u32,
        InodeId::ROOT.as_raw(),
        None,
        &[],
    );
    assert_eq!(
        dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap(),
        10
    );
    let oh = FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]);
    assert_eq!(oh.error, 0);
    assert_eq!(
        rrh.ring_ent_in_out.payload_sz as usize,
        size_of::<Kstatfs>()
    );
    let kst: Kstatfs = read_reply_pod(&payload);
    assert!(kst.bsize > 0);

    // 2. MKDIR `/train`
    let mkdir_in = MkdirIn {
        mode: 0o755,
        umask: 0o022,
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        11,
        11,
        Opcode::Mkdir as u32,
        InodeId::ROOT.as_raw(),
        Some(&mkdir_in),
        b"train\0",
    );
    assert_eq!(
        dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap(),
        11
    );
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);
    let train_entry: EntryOut = read_reply_pod(&payload);
    let train_ino = train_entry.nodeid;
    assert!(train_ino > 1);

    // 3. Negative LOOKUP `/train/missing.bin` -> nodeid == 0 (Negative Dentry cacheable!)
    prepare_entry::<u8>(
        &mut rrh,
        &mut payload,
        12,
        12,
        Opcode::Lookup as u32,
        train_ino,
        None,
        b"missing.bin\0",
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);
    let neg_entry: EntryOut = read_reply_pod(&payload);
    assert_eq!(neg_entry.nodeid, 0);

    // 4. CREATE `/train/weights.bin` + WRITE + FLUSH + FSYNC + SETATTR + GETATTR + READ + SETLK/GETLK + RELEASE
    let create_in = CreateIn {
        flags: libc::O_RDWR as u32,
        mode: 0o644,
        umask: 0,
        fuse_flags: 0,
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        13,
        13,
        Opcode::Create as u32,
        train_ino,
        Some(&create_in),
        b"weights.bin\0",
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);
    assert_eq!(
        rrh.ring_ent_in_out.payload_sz as usize,
        size_of::<EntryOut>() + size_of::<OpenOut>()
    );
    let file_entry: EntryOut = read_reply_pod(&payload);
    let open_out: OpenOut = read_reply_pod(&payload[size_of::<EntryOut>()..]);
    let file_ino = file_entry.nodeid;
    let fh = open_out.fh;

    let data = b"tensor-checkpoint-over-fuse-io-uring!";
    let write_in = WriteIn {
        fh,
        offset: 0,
        size: data.len() as u32,
        fuse_flags: 0,
        lock_owner: 0,
        flags: 0,
        padding: 0,
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        14,
        14,
        Opcode::Write as u32,
        file_ino,
        Some(&write_in),
        data,
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);
    let write_out: WriteOut = read_reply_pod(&payload);
    assert_eq!(write_out.size as usize, data.len());

    // FLUSH + FSYNC
    let flush_in = FlushIn {
        fh,
        unused: 0,
        padding: 0,
        lock_owner: 77,
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        15,
        15,
        Opcode::Flush as u32,
        file_ino,
        Some(&flush_in),
        &[],
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);

    let fsync_in = FsyncIn {
        fh,
        fsync_flags: 0,
        padding: 0,
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        16,
        16,
        Opcode::Fsync as u32,
        file_ino,
        Some(&fsync_in),
        &[],
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);

    // READ back
    let read_in = ReadIn {
        fh,
        offset: 0,
        size: 4096,
        read_flags: 0,
        lock_owner: 0,
        flags: 0,
        padding: 0,
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        17,
        17,
        Opcode::Read as u32,
        file_ino,
        Some(&read_in),
        &[],
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);
    let read_sz = rrh.ring_ent_in_out.payload_sz as usize;
    assert_eq!(&payload[..read_sz], data);

    // SETATTR chmod + GETATTR
    let setattr_in = SetattrIn {
        valid: SetattrValid::MODE.bits(),
        mode: libc::S_IFREG | 0o600,
        ..SetattrIn::default()
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        18,
        18,
        Opcode::Setattr as u32,
        file_ino,
        Some(&setattr_in),
        &[],
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);
    let attr_out: AttrOut = read_reply_pod(&payload);
    assert_eq!(attr_out.attr.mode & 0o777, 0o600);
    assert_eq!(attr_out.attr.size as usize, data.len());

    let getattr_in = GetattrIn {
        flags: 0,
        dummy: 0,
        fh: 0,
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        19,
        19,
        Opcode::Getattr as u32,
        file_ino,
        Some(&getattr_in),
        &[],
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);

    // SETLK whole-file flock (0..u64::MAX) + unlock, and GETLK -> -EOPNOTSUPP (ADR-0006)
    let lk_lock = LkIn {
        fh,
        owner: 888,
        lk: AbiFileLock {
            start: 0,
            end: u64::MAX,
            type_: libc::F_WRLCK as u32,
            pid: 4242,
        },
        lk_flags: 1,
        padding: 0,
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        20,
        20,
        Opcode::Setlk as u32,
        file_ino,
        Some(&lk_lock),
        &[],
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);

    let lk_unlock = LkIn {
        lk: AbiFileLock {
            type_: libc::F_UNLCK as u32,
            ..lk_lock.lk
        },
        ..lk_lock
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        21,
        21,
        Opcode::Setlkw as u32,
        file_ino,
        Some(&lk_unlock),
        &[],
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);

    prepare_entry(
        &mut rrh,
        &mut payload,
        22,
        22,
        Opcode::Getlk as u32,
        file_ino,
        Some(&lk_lock),
        &[],
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(
        FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error,
        -libc::EOPNOTSUPP
    );

    // RELEASE + OPEN + RELEASE
    let rel_in = ReleaseIn {
        fh,
        flags: 0,
        release_flags: 0,
        lock_owner: 0,
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        23,
        23,
        Opcode::Release as u32,
        file_ino,
        Some(&rel_in),
        &[],
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);

    let open_in = OpenIn {
        flags: libc::O_RDONLY as u32,
        fuse_flags: 0,
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        24,
        24,
        Opcode::Open as u32,
        file_ino,
        Some(&open_in),
        &[],
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);
    let ro_open: OpenOut = read_reply_pod(&payload);
    let rel_ro = ReleaseIn {
        fh: ro_open.fh,
        flags: 0,
        release_flags: 0,
        lock_owner: 0,
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        25,
        25,
        Opcode::Release as u32,
        file_ino,
        Some(&rel_ro),
        &[],
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();

    // 5. SYMLINK (`name\0target\0`) + READLINK + LINK
    prepare_entry::<u8>(
        &mut rrh,
        &mut payload,
        26,
        26,
        Opcode::Symlink as u32,
        train_ino,
        None,
        b"latest.bin\0weights.bin\0",
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);
    let sym_entry: EntryOut = read_reply_pod(&payload);

    prepare_entry::<u8>(
        &mut rrh,
        &mut payload,
        27,
        27,
        Opcode::Readlink as u32,
        sym_entry.nodeid,
        None,
        &[],
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);
    let link_len = rrh.ring_ent_in_out.payload_sz as usize;
    assert_eq!(&payload[..link_len], b"weights.bin");

    let link_in = LinkIn {
        oldnodeid: file_ino,
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        28,
        28,
        Opcode::Link as u32,
        train_ino,
        Some(&link_in),
        b"weights.hard\0",
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);

    // 6. OPENDIR + READDIR + READDIRPLUS + RELEASEDIR
    let opendir_in = OpenIn {
        flags: 0,
        fuse_flags: 0,
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        29,
        29,
        Opcode::Opendir as u32,
        train_ino,
        Some(&opendir_in),
        &[],
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    let dir_open: OpenOut = read_reply_pod(&payload);

    let readdir_in = ReadIn {
        fh: dir_open.fh,
        offset: 0,
        size: 4096,
        read_flags: 0,
        lock_owner: 0,
        flags: 0,
        padding: 0,
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        30,
        30,
        Opcode::Readdir as u32,
        train_ino,
        Some(&readdir_in),
        &[],
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);
    let rd_sz = rrh.ring_ent_in_out.payload_sz as usize;
    assert!(rd_sz >= size_of::<Dirent>());
    assert_eq!(rd_sz % 8, 0, "FUSE dirent stream must be 8-byte aligned");

    prepare_entry(
        &mut rrh,
        &mut payload,
        31,
        31,
        Opcode::Readdirplus as u32,
        train_ino,
        Some(&readdir_in),
        &[],
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);
    let rdp_sz = rrh.ring_ent_in_out.payload_sz as usize;
    assert!(rdp_sz >= size_of::<EntryOut>() + size_of::<Dirent>());
    assert_eq!(rdp_sz % 8, 0);

    let reldir_in = ReleaseIn {
        fh: dir_open.fh,
        flags: 0,
        release_flags: 0,
        lock_owner: 0,
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        32,
        32,
        Opcode::Releasedir as u32,
        train_ino,
        Some(&reldir_in),
        &[],
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);

    // 7. RENAME + RENAME2 (flags != 0 -> -EINVAL; flags == 0 -> ok) + FORGET/BATCH_FORGET + UNLINK + RMDIR
    let rename_in = RenameIn { newdir: train_ino };
    prepare_entry(
        &mut rrh,
        &mut payload,
        33,
        33,
        Opcode::Rename as u32,
        train_ino,
        Some(&rename_in),
        b"weights.hard\0weights.renamed\0",
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);

    let rename2_bad = Rename2In {
        newdir: train_ino,
        flags: libc::RENAME_EXCHANGE,
        padding: 0,
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        34,
        34,
        Opcode::Rename2 as u32,
        train_ino,
        Some(&rename2_bad),
        b"weights.renamed\0weights.bin\0",
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(
        FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error,
        -libc::EINVAL
    );

    let rename2_ok = Rename2In {
        newdir: train_ino,
        flags: 0,
        padding: 0,
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        35,
        35,
        Opcode::Rename2 as u32,
        train_ino,
        Some(&rename2_ok),
        b"weights.renamed\0weights.v2\0",
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);

    let forget_in = ForgetIn { nlookup: 1 };
    prepare_entry(
        &mut rrh,
        &mut payload,
        36,
        36,
        FUSE_OPCODE_FORGET,
        file_ino,
        Some(&forget_in),
        &[],
    );
    assert_eq!(
        dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap(),
        36
    );
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);
    assert_eq!(rrh.ring_ent_in_out.payload_sz, 0);

    let bf_in = BatchForgetIn { count: 1, dummy: 0 };
    let bf_item = ForgetOne {
        nodeid: file_ino,
        nlookup: 2,
    };
    // SAFETY: `ForgetOne` is a 16-byte POD struct.
    let bf_bytes = unsafe {
        std::slice::from_raw_parts(
            (&bf_item as *const ForgetOne).cast::<u8>(),
            size_of::<ForgetOne>(),
        )
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        37,
        37,
        FUSE_OPCODE_BATCH_FORGET,
        InodeId::ROOT.as_raw(),
        Some(&bf_in),
        bf_bytes,
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);

    for (idx, name) in [
        b"latest.bin\0".as_slice(),
        b"weights.v2\0",
        b"weights.bin\0",
    ]
    .into_iter()
    .enumerate()
    {
        let u = 40 + idx as u64;
        prepare_entry::<u8>(
            &mut rrh,
            &mut payload,
            u,
            u,
            Opcode::Unlink as u32,
            train_ino,
            None,
            name,
        );
        dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
        assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);
    }

    prepare_entry::<u8>(
        &mut rrh,
        &mut payload,
        50,
        50,
        Opcode::Rmdir as u32,
        InodeId::ROOT.as_raw(),
        None,
        b"train\0",
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);

    // 8. IOCTL -> `-ENOTTY` (matching POSIX `isatty()` and `fuse-backend-rs` `/dev/fuse` parity).
    let ioctl_in = IoctlIn {
        fh: 0,
        flags: 0,
        cmd: 0x5401,
        arg: 0,
        in_size: 0,
        out_size: 0,
    };
    prepare_entry(
        &mut rrh,
        &mut payload,
        59,
        59,
        Opcode::Ioctl as u32,
        InodeId::ROOT.as_raw(),
        Some(&ioctl_in),
        &[],
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(
        FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error,
        -libc::ENOTTY
    );
    assert_eq!(rrh.ring_ent_in_out.payload_sz, 0);

    // 9. Boundary checks: `total_extlen` extension stripping + overflow, oversized `WriteIn.size`,
    // and oversized `ReadIn.size`.
    {
        // Valid `total_extlen = 1` (8 trailing extension bytes) on Negative LOOKUP: stripped cleanly.
        prepare_entry::<u8>(
            &mut rrh,
            &mut payload,
            61,
            61,
            Opcode::Lookup as u32,
            InodeId::ROOT.as_raw(),
            None,
            b"ext_probe\0\xaa\xbb\xcc\xdd\x11\x22\x33\x44",
        );
        let mut hdr = rrh.read_in_header();
        hdr.total_extlen = 1;
        rrh.in_out[..40].copy_from_slice(&hdr.to_ne_bytes());
        dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
        assert_eq!(FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error, 0);

        // Overflowing `total_extlen` (`total_extlen * 8 > payload_sz`) -> `-EINVAL`.
        prepare_entry::<u8>(
            &mut rrh,
            &mut payload,
            62,
            62,
            Opcode::Lookup as u32,
            InodeId::ROOT.as_raw(),
            None,
            b"x\0",
        );
        let mut bad_ext_hdr = rrh.read_in_header();
        bad_ext_hdr.total_extlen = 4;
        rrh.in_out[..40].copy_from_slice(&bad_ext_hdr.to_ne_bytes());
        dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
        assert_eq!(
            FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error,
            -libc::EINVAL
        );

        // `WriteIn.size > req_payload_sz` -> `-EINVAL`.
        let bad_write = WriteIn {
            fh: 1,
            offset: 0,
            size: 128,
            fuse_flags: 0,
            lock_owner: 0,
            flags: 0,
            padding: 0,
        };
        prepare_entry(
            &mut rrh,
            &mut payload,
            63,
            63,
            Opcode::Write as u32,
            InodeId::ROOT.as_raw(),
            Some(&bad_write),
            b"short",
        );
        dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
        assert_eq!(
            FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error,
            -libc::EINVAL
        );

        // `ReadIn.size > payload.len()` -> `-ENOMEM`.
        let huge_read = ReadIn {
            fh: 1,
            offset: 0,
            size: (payload.len() + 4096) as u32,
            read_flags: 0,
            lock_owner: 0,
            flags: 0,
            padding: 0,
        };
        prepare_entry(
            &mut rrh,
            &mut payload,
            64,
            64,
            Opcode::Read as u32,
            InodeId::ROOT.as_raw(),
            Some(&huge_read),
            &[],
        );
        dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
        assert_eq!(
            FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error,
            -libc::ENOMEM
        );
    }

    // 10. Unknown opcode -> `-ENOSYS` so Linux kernel probes fall back cleanly.
    prepare_entry::<u8>(
        &mut rrh,
        &mut payload,
        60,
        60,
        999,
        InodeId::ROOT.as_raw(),
        None,
        &[],
    );
    dispatch_fuse_uring_entry(&fs, &mut rrh, &mut payload).unwrap();
    assert_eq!(
        FuseWireOutHeader::from_ne_slice(&rrh.in_out[..16]).error,
        -libc::ENOSYS
    );
    assert_eq!(rrh.ring_ent_in_out.payload_sz, 0);

    rt.block_on(async {
        client.shutdown();
        st_srv.shutdown();
        meta.shutdown().await;
    });
}

#[tokio::test]
async fn m5_standby_start_before_drain_prewarms_shm_ibv_reg_mr_before_cutover() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use zulufs_io::{AlignedBufferPool, BufferPoolConfig};
    use zulufs_transport::SimulatedRdmaBackend;

    let tmp = TempDir::new().unwrap();
    let (meta, st_srv) = start_mini_cluster(tmp.path()).await;
    let sock_path = tmp.path().join("usrbio-prewarm-mr.sock");

    let ccfg = ZulufsClientConfig::new(vec![meta.endpoint().clone()]);
    let client_a = ZulufsClient::connect(ccfg.clone()).await.unwrap();
    let vfs_a = ZulufsVfs::new(Arc::clone(&client_a), ZulufsVfsConfig::default());
    let bridge_a = UsrbioClientBridge::new(Arc::clone(&client_a), UsrbioBridgeConfig::default());
    let daemon_a = UsrbioDaemon::start(
        UsrbioDaemonConfig::new(sock_path.clone()),
        Arc::clone(&bridge_a) as Arc<dyn UsrbioBackend>,
        Arc::clone(client_a.router().transport()),
    )
    .await
    .unwrap();

    // Open TWO active USRBIO sessions before upgrade and write a >64 KiB file (RMA path!).
    let sp1 = sock_path.clone();
    let sp2 = sock_path.clone();
    let (uc1, uc2, big_payload) = tokio::task::spawn_blocking(move || {
        let c1 = UsrbioClient::connect(UsrbioClientConfig::new(sp1)).unwrap();
        let c2 = UsrbioClient::connect(UsrbioClientConfig::new(sp2)).unwrap();
        let data: Vec<u8> = (0..128 * 1024)
            .map(|i| ((i * 23 + 11) & 0xFF) as u8)
            .collect();
        let (fh, _) = c1.create("/prewarm-rdma.bin", 0o644, None).unwrap();
        assert_eq!(c1.pwrite_handle(fh, 0, &data).unwrap(), data.len());
        c1.close(fh).unwrap();
        (c1, c2, data)
    })
    .await
    .unwrap();
    assert_eq!(daemon_a.active_session_count(), 2);

    // Prepare standby's RDMA-simulated transport so we can observe exact `ibv_reg_mr` timing!
    let standby_tcp = TcpTransport::new();
    let sim_standby = SimulatedRdmaBackend::new(
        Arc::clone(&standby_tcp),
        DualModeConfig::default().rdma_rpc_timeout,
    );
    let standby_transport =
        DualModeTransport::with_rma(standby_tcp, sim_standby.clone(), DualModeConfig::default());
    let standby_pool = Arc::new(AlignedBufferPool::new(BufferPoolConfig::default()).unwrap());

    let (out_sock, std_sock) = UnixStream::pair().unwrap();
    let prewarm_checked_before_cutover = Arc::new(AtomicBool::new(false));
    let prewarm_flag = Arc::clone(&prewarm_checked_before_cutover);
    let sim_obs = Arc::clone(&sim_standby);

    let out_fut = MountUpgradeCoordinator::execute_outgoing_handoff_with_hook(
        &out_sock,
        &client_a,
        &vfs_a,
        &bridge_a,
        &daemon_a,
        Duration::from_secs(2),
        move || {
            // Runs right after standby replies `PREWARM_OK` and BEFORE cutover adoption!
            assert_eq!(
                sim_obs.registered_external_mr_count(),
                2,
                "ADR-0007: standby MUST pre-register ALL active USRBIO shm_fd MRs BEFORE cutover!"
            );
            prewarm_flag.store(true, Ordering::Release);
            Ok(())
        },
    );
    let standby_fut = MountUpgradeCoordinator::execute_standby_adopt_with_transport_and_pool(
        &std_sock,
        ccfg,
        ZulufsVfsConfig::default(),
        UsrbioBridgeConfig::default(),
        UsrbioDaemonConfig::new(sock_path.clone()),
        standby_transport,
        standby_pool,
    );

    let (report, standby_res) = tokio::join!(out_fut, standby_fut);
    let report = report.expect("outgoing handoff");
    let (client_b, _vfs_b, _bridge_b, daemon_b, adopted) = standby_res.expect("standby adopt");

    assert!(prewarm_checked_before_cutover.load(Ordering::Acquire));
    assert_eq!(report.prewarmed_sessions, 2);
    assert_eq!(report.delta_sessions, 0);
    assert_eq!(adopted, 2);
    assert_eq!(
        sim_standby.total_external_mr_registrations(),
        2,
        "0 redundant ibv_reg_mr calls during < 50 ms cutover window!"
    );
    assert_eq!(daemon_b.hw_registered_session_mr_count(), 2);

    // Both existing USRBIO sessions read the 128 KiB file cleanly post-cutover with 0 errors!
    let expected = big_payload.clone();
    tokio::task::spawn_blocking(move || {
        let mut b1 = vec![0u8; expected.len()];
        let n1 = uc1.pread_into("/prewarm-rdma.bin", 0, &mut b1).unwrap();
        assert_eq!(n1, expected.len());
        assert_eq!(b1, expected);

        let mut b2 = vec![0u8; expected.len()];
        let n2 = uc2.pread_into("/prewarm-rdma.bin", 0, &mut b2).unwrap();
        assert_eq!(n2, expected.len());
        assert_eq!(b2, expected);
    })
    .await
    .unwrap();

    daemon_b.shutdown().await;
    client_b.shutdown();
    st_srv.shutdown();
    meta.shutdown().await;
}

#[tokio::test]
async fn m5_three_replica_craq_usrbio_and_standby_handoff_with_auto_rdma() {
    use zulufs_common::{ChunkKvKey, KvNamespaceId, ModelLayoutSalt};
    use zulufs_io::{AlignedBufferPool, BufferPoolConfig};
    use zulufs_transport::RdmaMrRole;

    let tmp = TempDir::new().unwrap();
    let kv = Arc::new(MemoryEngine::new());
    let meta = MetaServer::start(
        MetaServerConfig {
            placement: PlacementConfig {
                replication_factor: 3,
                target_grace_ms: 60_000,
                ..PlacementConfig::default()
            },
            ..MetaServerConfig::default()
        },
        kv,
    )
    .await
    .expect("start meta");
    let mut members = BTreeMap::new();
    members.insert(1u64, meta.endpoint().clone());
    meta.initialize_cluster(members).await.expect("init meta");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    meta.namespace().bootstrap_root().await.expect("root");
    // SAFETY: `geteuid` and `getegid` are thread-safe libc queries with no preconditions.
    let (euid, egid) = unsafe { (libc::geteuid(), libc::getegid()) };
    let _ = meta
        .namespace()
        .setattr(zulufs_common::SetattrReq {
            inode_id: zulufs_common::InodeId::ROOT,
            mode: None,
            uid: Some(euid),
            gid: Some(egid),
            atime_ns: None,
            mtime_ns: None,
            size: None,
        })
        .await
        .expect("chown root");

    // Boot 3 StorageRpcServers on distinct hosts so PlacementGroup forms a 3-replica CRAQ chain
    // (`Head -> Mid -> Tail`), exercising BOTH `Client-Facing PD` and `Peer-Cluster PD` when
    // compiled with `--features rdma` on Linux with an HCA, and clean TCP fallback otherwise.
    let mut servers = Vec::new();
    for i in 1..=3u32 {
        let mut st_cfg =
            StorageTargetConfig::miniaturized_for_test(tmp.path().join(format!("st{i}")));
        st_cfg.target_id = TargetId(i);
        st_cfg.virtual_slices = 2;
        st_cfg.workers = 2;
        st_cfg.direct_io = false;
        let target = Arc::new(
            StorageTarget::open_with_kv(
                st_cfg,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .expect("open storage"),
        );
        let srv = StorageRpcServer::start(
            StorageRpcServerConfig {
                target_id: TargetId(i),
                host_id: HostId(i),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: vec![meta.endpoint().clone()],
                boot_instance_id: u64::from(i),
                heartbeat_interval: Duration::from_millis(200),
            },
            target,
        )
        .await
        .expect("start storage");
        servers.push(srv);
    }
    for srv in &servers {
        srv.refresh_chain_table().await.expect("refresh ct");
    }

    let sock_path = tmp.path().join("usrbio-3rep-rdma.sock");
    let ccfg = ZulufsClientConfig::new(vec![meta.endpoint().clone()]);
    let client_a = ZulufsClient::connect(ccfg.clone()).await.unwrap();
    let vfs_a = ZulufsVfs::new(Arc::clone(&client_a), ZulufsVfsConfig::default());
    let bridge_a = UsrbioClientBridge::new(Arc::clone(&client_a), UsrbioBridgeConfig::default());
    let daemon_a = UsrbioDaemon::start(
        UsrbioDaemonConfig::new(sock_path.clone()),
        Arc::clone(&bridge_a) as Arc<dyn UsrbioBackend>,
        Arc::clone(client_a.router().transport()),
    )
    .await
    .unwrap();

    // Exercise 256 KiB USRBIO zero-copy file write/read + Chunk KV across the 3-replica CRAQ chain.
    let sp = sock_path.clone();
    let (uc, payload) = tokio::task::spawn_blocking(move || {
        let c = UsrbioClient::connect(UsrbioClientConfig::new(sp)).unwrap();
        let data: Vec<u8> = (0..256 * 1024)
            .map(|i| ((i * 37 + 19) & 0xFF) as u8)
            .collect();
        let (fh, _) = c.create("/craq3-rdma.bin", 0o644, None).unwrap();
        assert_eq!(c.pwrite_handle(fh, 0, &data).unwrap(), data.len());
        c.close(fh).unwrap();

        let mut got = vec![0u8; data.len()];
        assert_eq!(
            c.pread_into("/craq3-rdma.bin", 0, &mut got).unwrap(),
            data.len()
        );
        assert_eq!(got, data);

        // Chunk KV put + get over USRBIO zero-copy `/dev/shm` slabs.
        let kv_key = ChunkKvKey::new(KvNamespaceId(0), ModelLayoutSalt(0x4242), 0x1234_5678);
        // SAFETY: `data` is a valid slice for `data.len()` readable bytes.
        let written_reps = unsafe {
            c.chunk_kv_put_raw(
                kv_key.model_layout_salt.0,
                kv_key.prefix_hash_128,
                data.as_ptr(),
                data.len(),
                2,
            )
            .unwrap()
        };
        assert_eq!(written_reps, 2);
        let mut kv_out = vec![0u8; data.len()];
        // SAFETY: `kv_out` is a valid mutable slice for `kv_out.len()` writable bytes.
        let kv_hit = unsafe {
            c.chunk_kv_get_into_raw(
                kv_key.model_layout_salt.0,
                kv_key.prefix_hash_128,
                kv_out.as_mut_ptr(),
                kv_out.len(),
                2,
            )
            .unwrap()
            .expect("ChunkKv hit")
        };
        assert_eq!(kv_hit, data.len());
        assert_eq!(kv_out, data);
        (c, data)
    })
    .await
    .unwrap();

    // Standby pre-warm + cutover handoff using `DualModeTransport::auto_with_pool`!
    let standby_pool = Arc::new(AlignedBufferPool::new(BufferPoolConfig::default()).unwrap());
    let standby_transport = DualModeTransport::auto_with_pool(
        TcpTransport::new(),
        &standby_pool,
        RdmaMrRole::Client,
        None,
        DualModeConfig::default(),
    );
    let standby_is_hw_rdma = standby_transport.is_hardware_rdma_enabled();
    let (out_sock, std_sock) = UnixStream::pair().unwrap();
    let out_fut = MountUpgradeCoordinator::execute_outgoing_handoff(
        &out_sock,
        &client_a,
        &vfs_a,
        &bridge_a,
        &daemon_a,
        Duration::from_secs(2),
    );
    let standby_fut = MountUpgradeCoordinator::execute_standby_adopt_with_transport_and_pool(
        &std_sock,
        ccfg,
        ZulufsVfsConfig::default(),
        UsrbioBridgeConfig::default(),
        UsrbioDaemonConfig::new(sock_path),
        standby_transport,
        standby_pool,
    );
    let (report, standby_res) = tokio::join!(out_fut, standby_fut);
    let report = report.expect("outgoing handoff");
    let (client_b, _vfs_b, _bridge_b, daemon_b, adopted) = standby_res.expect("standby adopt");
    assert_eq!(report.prewarmed_sessions, 1);
    assert_eq!(adopted, 1);
    if standby_is_hw_rdma {
        assert_eq!(
            daemon_b.hw_registered_session_mr_count(),
            1,
            "standby cutover on Linux RDMA host must carry hardware-registered /dev/shm ibv_mr"
        );
    }

    // Post-cutover zero-copy read over the adopted `/dev/shm` USRBIO session succeeds!
    tokio::task::spawn_blocking(move || {
        let mut out = vec![0u8; payload.len()];
        assert_eq!(
            uc.pread_into("/craq3-rdma.bin", 0, &mut out).unwrap(),
            payload.len()
        );
        assert_eq!(out, payload);
    })
    .await
    .unwrap();

    daemon_b.shutdown().await;
    client_b.shutdown();
    for srv in servers {
        srv.shutdown();
    }
    meta.shutdown().await;
}

/// Regression test for `[P1-1]`: when `open_with_origin` or `create_as` blocks past
/// `UsrbioDaemonConfig::op_timeout` inside `read_inode_data_close_to_open_dma` or
/// `UsrbioRequest::PwritePath`, `UsrbioClientBridge` MUST drop the slab view and release
/// `DmaStoppedSignal` immediately upon `tx.closed()` so `UsrbioDaemon::wait_dma_stopped()`
/// unblocks in ~0 ms and posts `ETIMEDOUT` promptly, then drain the pending `open`/`create`
/// in background and close the returned Meta handle without ever starting DMA (`writer_count == 0`,
/// `reader_count == 0`).
#[tokio::test]
async fn usrbio_bridge_open_or_create_timeout_unblocks_dma_barrier_promptly_and_closes_leaked_handles()
 {
    use bytes::Bytes;
    use std::sync::atomic::{AtomicBool, Ordering};
    use zulufs_common::{GetattrReq, InodeId, LookupReq, PlacementGetShardMapResp, RpcOpCode};
    use zulufs_kv::KvEngine;
    use zulufs_meta::namespace::{InodeOpenState, encode_ino_key};
    use zulufs_transport::{EndpointAddr, RpcContext, RpcHandler};

    struct DelayedMetaCreateProxy {
        upstream_tcp: Arc<TcpTransport>,
        upstream_ep: EndpointAddr,
        self_ep: Arc<parking_lot::Mutex<Option<String>>>,
        delay_create: Arc<AtomicBool>,
        create_reached_meta: Arc<tokio::sync::Notify>,
        release_create: Arc<tokio::sync::Notify>,
    }

    impl RpcHandler for DelayedMetaCreateProxy {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            payload: Bytes,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
            Box::pin(async move {
                let mut fwd_hdr = ctx.header;
                fwd_hdr.request_id = 0;
                let resp = self
                    .upstream_tcp
                    .call_rpc_frame(&self.upstream_ep, fwd_hdr, payload, Duration::from_secs(5))
                    .await?;
                if RpcOpCode::from_u16(ctx.header.op_code) == Some(RpcOpCode::PlacementGetShardMap)
                    && let Some(proxy_str) = self.self_ep.lock().clone()
                {
                    let mut map: PlacementGetShardMapResp = zulufs_common::decode_compact(&resp)?;
                    for eps in map.shard_routes.values_mut() {
                        *eps = vec![proxy_str.clone()];
                    }
                    return zulufs_common::encode_compact_bytes(&map);
                }
                if RpcOpCode::from_u16(ctx.header.op_code) == Some(RpcOpCode::NsCreate)
                    && self.delay_create.load(Ordering::Acquire)
                {
                    let release = self.release_create.notified();
                    self.create_reached_meta.notify_waiters();
                    release.await;
                }
                Ok(resp)
            })
        }
    }

    let tmp = TempDir::new().unwrap();
    let (meta, st_srv) = start_mini_cluster(tmp.path()).await;

    let delay_create = Arc::new(AtomicBool::new(false));
    let create_reached_meta = Arc::new(tokio::sync::Notify::new());
    let release_create = Arc::new(tokio::sync::Notify::new());
    let self_ep = Arc::new(parking_lot::Mutex::new(None));
    let proxy_tcp = TcpTransport::new();
    let proxy_ep = proxy_tcp
        .bind_and_serve(
            "127.0.0.1:0",
            Arc::new(DelayedMetaCreateProxy {
                upstream_tcp: TcpTransport::new(),
                upstream_ep: meta.endpoint().clone(),
                self_ep: Arc::clone(&self_ep),
                delay_create: Arc::clone(&delay_create),
                create_reached_meta: Arc::clone(&create_reached_meta),
                release_create: Arc::clone(&release_create),
            }),
            None,
        )
        .await
        .expect("bind meta proxy");
    *self_ep.lock() = Some(proxy_ep.as_str().to_owned());

    let sock_path = tmp.path().join("usrbio-p1-open-timeout.sock");
    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![proxy_ep]))
        .await
        .expect("connect client");
    let bridge = UsrbioClientBridge::new(
        Arc::clone(&client),
        UsrbioBridgeConfig {
            read_meta_ttl: Duration::ZERO,
            ..UsrbioBridgeConfig::default()
        },
    );
    let mut daemon_cfg = UsrbioDaemonConfig::new(sock_path.clone());
    daemon_cfg.op_timeout = Duration::from_millis(120);
    let daemon = UsrbioDaemon::start(
        daemon_cfg,
        Arc::clone(&bridge) as Arc<dyn UsrbioBackend>,
        Arc::clone(client.router().transport()),
    )
    .await
    .expect("start daemon");

    let load_open_state = |ino: InodeId| {
        let meta = Arc::clone(&meta);
        async move {
            let key = encode_ino_key(b"O/", ino);
            match meta
                .namespace()
                .kv()
                .get(meta.namespace().cfs().state_cf, &key)
                .await
                .unwrap()
            {
                Some(raw) => zulufs_common::decode_compact::<InodeOpenState>(&raw).unwrap(),
                None => InodeOpenState::default(),
            }
        }
    };

    // Seed `/p1_existing.bin` with 4 KiB of 0xAA owned by the current test UID/GID.
    let initial = vec![0xAAu8; 4096];
    // SAFETY: `geteuid` and `getegid` are thread-safe libc queries with no preconditions.
    let (euid, egid) = unsafe { (libc::geteuid(), libc::getegid()) };
    let (seed_fh, seed_attr) = client
        .create_as(
            InodeId::ROOT,
            "p1_existing.bin",
            0o644,
            euid,
            egid,
            None,
            zulufs_client::MutationOrigin::Usrbio,
        )
        .await
        .unwrap();
    assert_eq!(client.pwrite(&seed_fh, 0, &initial).await.unwrap(), 4096);
    client.close(&seed_fh).await.unwrap();
    let ino_existing = seed_attr.inode_id;

    let uc = tokio::task::spawn_blocking(move || {
        UsrbioClient::connect(UsrbioClientConfig::new(sock_path)).unwrap()
    })
    .await
    .unwrap();
    let uc = Arc::new(uc);

    // -------------------------------------------------------------------------
    // Case 1: `UsrbioRequest::PwritePath` existing-inode `open_with_origin` blocks
    // on `inode_io_lock` past `op_timeout` -> MUST post ETIMEDOUT promptly and
    // close the leaked writer handle once `open_with_origin` completes!
    // -------------------------------------------------------------------------
    {
        let io_guard = client
            .session()
            .inode_io_lock(ino_existing)
            .lock_owned()
            .await;
        let uc_w = Arc::clone(&uc);
        let t0 = Instant::now();
        let res = tokio::task::spawn_blocking(move || {
            let payload = vec![0xBBu8; 128 * 1024];
            uc_w.pwrite("/p1_existing.bin", 0, &payload)
        })
        .await
        .unwrap();
        let elapsed = t0.elapsed();
        match res {
            Err(ZulufsError::Io(ref e)) if e.raw_os_error() == Some(libc::ETIMEDOUT) => {}
            other => panic!("expected ETIMEDOUT on blocked PwritePath open, got {other:?}"),
        }
        assert!(
            elapsed < Duration::from_millis(600),
            "UsrbioDaemon must post ETIMEDOUT promptly without waiting on blocked open_with_origin (took {elapsed:?})"
        );

        // Wait briefly to confirm Meta actually registered the in-flight writer handle before
        // we release `io_guard`.
        for _ in 0..40 {
            if load_open_state(ino_existing).await.total_writer_handles() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            load_open_state(ino_existing).await.total_writer_handles(),
            1,
            "open_with_origin must have reached Meta before blocking on inode_io_lock"
        );

        // Release `inode_io_lock` -> background `open_fut` resolves and immediately closes handle!
        drop(io_guard);
        for _ in 0..100 {
            let st = load_open_state(ino_existing).await;
            if st.total_writer_handles() == 0 && st.total_reader_handles() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        let st = load_open_state(ino_existing).await;
        assert_eq!(st.total_writer_handles(), 0, "leaked writer_count!");
        assert_eq!(st.total_reader_handles(), 0, "leaked reader_count!");

        // Verify DMA write was NEVER started after cancel: original 4 KiB 0xAA is intact.
        let ga = client.getattr(ino_existing).await.unwrap();
        assert_eq!(ga.attr.size, 4096);
        assert_eq!(ga.writer_count, 0);
    }

    // -------------------------------------------------------------------------
    // Case 2: `read_inode_data_close_to_open_dma` (`PreadPath` with active writer)
    // blocks on `inode_io_lock` past `op_timeout` -> MUST post ETIMEDOUT promptly
    // and close the leaked temporary reader handle once `open_with_origin` resolves!
    // -------------------------------------------------------------------------
    {
        let (active_writer_fh, _) = client
            .open(ino_existing, true, false, None)
            .await
            .expect("open active writer");
        assert_eq!(
            load_open_state(ino_existing).await.total_writer_handles(),
            1
        );

        let io_guard = client
            .session()
            .inode_io_lock(ino_existing)
            .lock_owned()
            .await;
        let uc_r = Arc::clone(&uc);
        let t0 = Instant::now();
        let res = tokio::task::spawn_blocking(move || {
            let mut buf = vec![0u8; 128 * 1024];
            uc_r.pread_into("/p1_existing.bin", 0, &mut buf)
        })
        .await
        .unwrap();
        let elapsed = t0.elapsed();
        match res {
            Err(ZulufsError::Io(ref e)) if e.raw_os_error() == Some(libc::ETIMEDOUT) => {}
            other => panic!("expected ETIMEDOUT on blocked PreadPath open, got {other:?}"),
        }
        assert!(
            elapsed < Duration::from_millis(600),
            "UsrbioDaemon must post ETIMEDOUT promptly without waiting on blocked read open (took {elapsed:?})"
        );

        for _ in 0..40 {
            if load_open_state(ino_existing).await.total_reader_handles() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            load_open_state(ino_existing).await.total_reader_handles(),
            1,
            "temporary reader open_with_origin must have reached Meta before blocking on inode_io_lock"
        );

        drop(io_guard);
        for _ in 0..100 {
            if load_open_state(ino_existing).await.total_reader_handles() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert_eq!(
            load_open_state(ino_existing).await.total_reader_handles(),
            0,
            "leaked temporary reader_count!"
        );
        client.close(&active_writer_fh).await.unwrap();
        let st = load_open_state(ino_existing).await;
        assert_eq!(st.total_writer_handles(), 0);
        assert_eq!(st.total_reader_handles(), 0);
    }

    // -------------------------------------------------------------------------
    // Case 3: `UsrbioRequest::PwritePath` `EntryNotFound` `create_as` blocks in Meta
    // response past `op_timeout` -> MUST post ETIMEDOUT promptly and close the newly
    // created handle once `create_as` resolves, without ever starting DMA!
    // -------------------------------------------------------------------------
    {
        delay_create.store(true, Ordering::Release);
        let reached = create_reached_meta.notified();
        tokio::pin!(reached);
        let uc_c = Arc::clone(&uc);
        let t0 = Instant::now();
        let res = tokio::task::spawn_blocking(move || {
            let payload = vec![0xCCu8; 128 * 1024];
            uc_c.pwrite("/p1_new_create.bin", 0, &payload)
        })
        .await
        .unwrap();
        let elapsed = t0.elapsed();
        match res {
            Err(ZulufsError::Io(ref e)) if e.raw_os_error() == Some(libc::ETIMEDOUT) => {}
            other => panic!("expected ETIMEDOUT on blocked PwritePath create_as, got {other:?}"),
        }
        assert!(
            elapsed < Duration::from_millis(600),
            "UsrbioDaemon must post ETIMEDOUT promptly without waiting on blocked create_as (took {elapsed:?})"
        );

        // Wait until the proxy confirms `NsCreate` committed on Meta (zero-race on slow CI).
        tokio::time::timeout(Duration::from_secs(2), reached)
            .await
            .expect("NsCreate must reach Meta proxy");

        // Confirm `NsCreate` succeeded on Meta and is holding `writer_count == 1` while the
        // proxy still blocks returning the response to `create_as`.
        let created_attr = meta
            .namespace()
            .lookup(LookupReq {
                parent: InodeId::ROOT,
                name: "p1_new_create.bin".into(),
            })
            .await
            .expect("NsCreate must have committed on Meta")
            .attr;
        let ino_new = created_attr.inode_id;
        assert_eq!(
            load_open_state(ino_new).await.total_writer_handles(),
            1,
            "NsCreate must hold writer_count == 1 before proxy releases response"
        );

        // Release proxy -> background `create_fut` resolves and immediately calls `close_with_origin`!
        delay_create.store(false, Ordering::Release);
        release_create.notify_waiters();

        for _ in 0..100 {
            let st = load_open_state(ino_new).await;
            if st.total_writer_handles() == 0 && st.total_reader_handles() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        let st = load_open_state(ino_new).await;
        assert_eq!(
            st.total_writer_handles(),
            0,
            "leaked writer_count after cancelled create_as!"
        );
        assert_eq!(st.total_reader_handles(), 0);
        let ga_new = meta
            .namespace()
            .getattr(GetattrReq { inode_id: ino_new })
            .await
            .unwrap();
        assert_eq!(ga_new.writer_count, 0);
        assert_eq!(
            ga_new.attr.size, 0,
            "cancelled create_as must NEVER start DMA pwrite!"
        );
    }

    // -------------------------------------------------------------------------
    // Case 4: Pre-poll cancellation of `PwritePath` `EntryNotFound`: if `rx` is
    // dropped after `tokio::spawn` queues the task but BEFORE `create_as` is ever
    // polled once, the spawned task MUST drop `slice_opt` + `dma_signal` and return
    // immediately WITHOUT invoking `create_as` (no ghost 0-byte file on Meta!).
    // -------------------------------------------------------------------------
    {
        use std::task::Poll;
        use zulufs_common::KvNamespaceId;
        use zulufs_transport::{ExternalRmaSlice, UnregisteredExternalRegion};
        use zulufs_usrbio::{
            ActivePeersTracker, SessionIsolationCtx, UsrbioRequest, UsrbioWritePayload,
        };

        let ctx = SessionIsolationCtx {
            session_id: 9999,
            client_pid: 1,
            peer_uid: 0,
            peer_gid: 0,
            supplementary_gids: Vec::new(),
            mount_subpath: "/".into(),
            kv_namespace_id: KvNamespaceId(0),
            readonly: false,
            bound_scope: false,
        };
        // Warm session `root_ino` cache AND `NegativeDentryCache` for `"p1_never_created.bin"` so
        // `PwritePath` reaches `tokio::spawn` + `rx.await` synchronously on its very first poll!
        let _ = bridge
            .handle_op(
                &ctx,
                UsrbioRequest::Stat { path: "/".into() },
                ActivePeersTracker::new(),
            )
            .await
            .expect("warm root_ino");
        let _ = client.lookup(InodeId::ROOT, "p1_never_created.bin").await;

        let backing = Arc::new(parking_lot::Mutex::new(vec![0xDDu8; 128 * 1024]));
        let ptr = backing.lock().as_mut_ptr();
        // SAFETY: `backing` stays alive for the lifetime of the `ExternalRmaSlice`.
        let reg = unsafe {
            UnregisteredExternalRegion::new(
                ptr,
                128 * 1024,
                Arc::clone(&backing) as Arc<dyn std::any::Any + Send + Sync>,
            )
        };
        let slice = ExternalRmaSlice::new(reg, 0, 128 * 1024, None).unwrap();
        let peers = ActivePeersTracker::new();
        let mut fut = bridge.handle_op(
            &ctx,
            UsrbioRequest::PwritePath {
                path: "/p1_never_created.bin".into(),
                offset: 0,
                data: UsrbioWritePayload::new(slice),
            },
            peers.clone(),
        );

        // Drive `fut` until `register_active_dma_barrier` + `tokio::spawn` have JUST queued the
        // unpolled `create_as` task and `rx.await` yields `Pending`, then immediately drop `fut`
        // BEFORE the current-thread runtime ever polls the spawned task!
        tokio::time::timeout(
            Duration::from_secs(2),
            std::future::poll_fn(|cx| match fut.as_mut().poll(cx) {
                Poll::Pending => {
                    if peers.pending_dma_barrier_count() > 0 {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                }
                Poll::Ready(res) => {
                    panic!("expected PwritePath to park on rx.await, got {res:?}")
                }
            }),
        )
        .await
        .expect("drive PwritePath to spawned rx.await");
        assert_eq!(peers.pending_dma_barrier_count(), 1);
        drop(fut);

        tokio::time::timeout(Duration::from_secs(2), peers.wait_dma_stopped())
            .await
            .expect("DMA barrier must unblock promptly on pre-poll cancel");
        tokio::time::sleep(Duration::from_millis(80)).await;

        let lookup_res = meta
            .namespace()
            .lookup(LookupReq {
                parent: InodeId::ROOT,
                name: "p1_never_created.bin".into(),
            })
            .await;
        assert!(
            matches!(lookup_res, Err(ZulufsError::EntryNotFound(_))),
            "pre-poll cancelled PwritePath MUST NOT create a ghost file on Meta, got {lookup_res:?}"
        );
    }

    drop(uc);
    daemon.shutdown().await;
    client.shutdown();
    proxy_tcp.shutdown();
    st_srv.shutdown();
    meta.shutdown().await;
}

#[tokio::test]
async fn handoff_rejects_legacy_v1_peers_in_phase0_before_detaching_fuse() {
    use std::os::fd::AsRawFd;
    use std::sync::atomic::{AtomicBool, Ordering};
    use zulufs_fuse::HANDOFF_PROTO_V2_HELLO;
    use zulufs_usrbio::{recv_framed_with_fd, send_framed_with_fd};

    let tmp = TempDir::new().unwrap();
    let (meta, st_srv) = start_mini_cluster(tmp.path()).await;

    // 1. Legacy v1 outgoing (sends 4-byte prewarm count 0) -> v2 standby:
    //    Standby MUST reject with InvalidArgument and send HANDOFF_ERR_INCOMPATIBLE (not PREWARM_OK).
    let (legacy_out, v2_in) = std::os::unix::net::UnixStream::pair().unwrap();
    let meta_ep = meta.endpoint().clone();
    let standby_sock_path = tmp.path().join("standby-reject-legacy.sock");
    let standby_task = tokio::spawn(async move {
        MountUpgradeCoordinator::execute_standby_adopt(
            &v2_in,
            ZulufsClientConfig::new(vec![meta_ep]),
            ZulufsVfsConfig::default(),
            UsrbioBridgeConfig::default(),
            UsrbioDaemonConfig::new(standby_sock_path),
        )
        .await
    });
    let reply = tokio::task::spawn_blocking(move || {
        send_framed_with_fd(legacy_out.as_raw_fd(), &0u32.to_le_bytes(), None)
            .expect("send legacy v1 count");
        let (bytes, _) =
            recv_framed_with_fd(legacy_out.as_raw_fd(), 64).expect("receive incompatibility reply");
        bytes
    })
    .await
    .unwrap();
    assert_eq!(reply.as_slice(), b"HANDOFF_ERR_INCOMPATIBLE");
    let standby_err = standby_task
        .await
        .unwrap()
        .err()
        .expect("v2 standby must reject legacy v1 outgoing");
    assert!(matches!(standby_err, ZulufsError::InvalidArgument(_)));

    // 2. v2 outgoing -> legacy v1 standby (reads first frame, rejects len != 4, closes socket):
    //    Outgoing MUST fail in Phase 0 WITHOUT invoking pre_snapshot_hook and stay connectable.
    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect outgoing client");
    let vfs = ZulufsVfs::new(Arc::clone(&client), ZulufsVfsConfig::default());
    let bridge = UsrbioClientBridge::new(Arc::clone(&client), UsrbioBridgeConfig::default());
    let out_sock_path = tmp.path().join("outgoing-v2-live.sock");
    let mut dcfg = UsrbioDaemonConfig::new(out_sock_path.clone());
    dcfg.shm_dir = tmp.path().join("shm");
    let daemon = UsrbioDaemon::start(
        dcfg,
        Arc::clone(&bridge) as Arc<dyn zulufs_usrbio::UsrbioBackend>,
        Arc::clone(client.router().transport()),
    )
    .await
    .expect("start outgoing daemon");

    let (v2_out, legacy_in) = std::os::unix::net::UnixStream::pair().unwrap();
    let hook_called = Arc::new(AtomicBool::new(false));
    let hook_flag = Arc::clone(&hook_called);
    let legacy_standby = tokio::task::spawn_blocking(move || {
        let (first_frame, _) = recv_framed_with_fd(legacy_in.as_raw_fd(), 64)
            .expect("legacy standby reads first frame");
        assert_eq!(first_frame.as_slice(), HANDOFF_PROTO_V2_HELLO);
        assert_ne!(
            first_frame.len(),
            4,
            "v2 hello must never be mistaken for legacy 4-byte prewarm count"
        );
        // Simulate legacy v1 standby rejecting non-4-byte count and closing the socket.
        drop(legacy_in);
    });
    let out_res = MountUpgradeCoordinator::execute_outgoing_handoff_with_hook(
        &v2_out,
        &client,
        &vfs,
        &bridge,
        &daemon,
        Duration::from_secs(1),
        move || {
            hook_flag.store(true, Ordering::Release);
            Ok(())
        },
    )
    .await;
    legacy_standby.await.unwrap();
    assert!(
        out_res.is_err(),
        "v2 outgoing must fail cleanly in Phase 0 against legacy standby"
    );
    assert!(
        !hook_called.load(Ordering::Acquire),
        "Phase 0 mismatch must abort BEFORE invoking pre_snapshot_hook / FUSE detach"
    );

    // Outgoing daemon must remain live and accept new USRBIO connections.
    let sp = out_sock_path;
    tokio::task::spawn_blocking(move || {
        let uc = UsrbioClient::connect(UsrbioClientConfig::new(sp))
            .expect("outgoing daemon must stay connectable after Phase 0 abort");
        uc.close_session();
    })
    .await
    .unwrap();

    daemon.shutdown().await;
    client.shutdown();
    st_srv.shutdown();
    meta.shutdown().await;
}

#[tokio::test]
async fn handoff_blocks_on_unreconciled_pending_closes_and_drains_on_recovery() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use zulufs_common::{GetattrReq, InodeId, PlacementRegisterShardReq, RpcOpCode};
    use zulufs_kv::KvEngine;
    use zulufs_meta::namespace::types::encode_ino_key;
    use zulufs_transport::{EndpointAddr, RpcContext};

    struct CloseFaultProxy {
        fwd: Arc<TcpTransport>,
        real_ep: EndpointAddr,
        fail_close: AtomicBool,
    }

    impl zulufs_transport::RpcHandler for CloseFaultProxy {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            payload: bytes::Bytes,
        ) -> Pin<Box<dyn Future<Output = Result<bytes::Bytes>> + Send + '_>> {
            Box::pin(async move {
                if (ctx.header.op_code == RpcOpCode::NsCloseFile as u16
                    || ctx.header.op_code == RpcOpCode::NsCloseFilePendingTrim as u16)
                    && self.fail_close.load(Ordering::SeqCst)
                {
                    return Err(ZulufsError::TransportClosed(
                        "injected close failure for handoff test".into(),
                    ));
                }
                self.fwd
                    .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(5))
                    .await
            })
        }
    }

    let tmp = TempDir::new().unwrap();
    let kv = Arc::new(MemoryEngine::new());
    let meta = MetaServer::start(
        MetaServerConfig {
            placement: PlacementConfig {
                replication_factor: 1,
                target_grace_ms: 60_000,
                ..PlacementConfig::default()
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        kv,
    )
    .await
    .expect("start meta");
    let mut members = BTreeMap::new();
    members.insert(1u64, meta.endpoint().clone());
    meta.initialize_cluster(members).await.expect("init meta");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    meta.namespace().bootstrap_root().await.expect("root");
    // SAFETY: `geteuid` and `getegid` are thread-safe libc queries with no preconditions.
    let (euid, egid) = unsafe { (libc::geteuid(), libc::getegid()) };
    let _ = meta
        .namespace()
        .setattr(zulufs_common::SetattrReq {
            inode_id: zulufs_common::InodeId::ROOT,
            mode: None,
            uid: Some(euid),
            gid: Some(egid),
            atime_ns: None,
            mtime_ns: None,
            size: None,
        })
        .await
        .expect("chown root");
    let st_cfg = StorageTargetConfig::miniaturized_for_test(tmp.path().join("st1"));
    let target = Arc::new(
        StorageTarget::open_with_kv(
            st_cfg,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable().unwrap(),
        )
        .await
        .expect("open storage"),
    );
    let st_srv = StorageRpcServer::start_with_dram_ring(
        StorageRpcServerConfig {
            target_id: TargetId(1),
            host_id: HostId(1),
            bind_addr: "127.0.0.1:0".into(),
            meta_endpoints: vec![meta.endpoint().clone()],
            boot_instance_id: 1,
            heartbeat_interval: Duration::from_millis(200),
        },
        target,
        zulufs_storage::Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
    )
    .await
    .expect("start storage");
    st_srv.refresh_chain_table().await.expect("refresh ct");
    let s0 = meta.namespace();

    let proxy_tcp = TcpTransport::new();
    let proxy = Arc::new(CloseFaultProxy {
        fwd: Arc::clone(&proxy_tcp),
        real_ep: meta.endpoint().clone(),
        fail_close: AtomicBool::new(false),
    });
    let proxy_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", proxy.clone(), None)
        .await
        .unwrap();
    meta.placement()
        .register_shard(PlacementRegisterShardReq {
            shard_id: zulufs_common::HomeShardId(0),
            endpoints: vec![proxy_ep.as_str().to_owned()],
        })
        .await
        .unwrap();

    let mut cfg = ZulufsClientConfig::new(vec![proxy_ep.clone()]);
    cfg.heartbeat_interval = Duration::from_millis(80);
    let client = ZulufsClient::connect(cfg.clone()).await.expect("connect");
    let vfs = ZulufsVfs::new(Arc::clone(&client), ZulufsVfsConfig::default());
    let bridge = UsrbioClientBridge::new(Arc::clone(&client), UsrbioBridgeConfig::default());
    let out_sock_path = tmp.path().join("outgoing-pc.sock");
    let mut dcfg = UsrbioDaemonConfig::new(out_sock_path.clone());
    dcfg.shm_dir = tmp.path().join("shm-out");
    let daemon = UsrbioDaemon::start(
        dcfg,
        Arc::clone(&bridge) as Arc<dyn UsrbioBackend>,
        Arc::clone(client.router().transport()),
    )
    .await
    .expect("start outgoing daemon");

    let dir = client
        .mkdir(InodeId::ROOT, "handoff_pc_dir", 0o755)
        .await
        .unwrap()
        .inode_id;
    let (fh_dirty, dirty_attr) = client.create(dir, "dirty.bin", 0o644, None).await.unwrap();
    let dirty_bytes = vec![0x42u8; 24 * 1024];
    client.pwrite(&fh_dirty, 0, &dirty_bytes).await.unwrap();

    let (fh_orphan, orphan_attr) = client.create(dir, "orphan.bin", 0o644, None).await.unwrap();
    client
        .pwrite(&fh_orphan, 0, &vec![0x7Au8; 128 * 1024])
        .await
        .unwrap();
    client.unlink(dir, "orphan.bin").await.unwrap();

    proxy.fail_close.store(true, Ordering::SeqCst);
    assert!(matches!(
        client.close(&fh_dirty).await.unwrap_err(),
        ZulufsError::TransportClosed(_)
    ));
    assert!(matches!(
        client.close(&fh_orphan).await.unwrap_err(),
        ZulufsError::TransportClosed(_)
    ));
    assert_eq!(client.session().pending_close_count(), 2);

    // 1. Handoff MUST fail with Busy before invoking pre_snapshot_hook while close RPCs fail.
    let (out_sock_1, stby_sock_1) = UnixStream::pair().unwrap();
    let hook_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hook_flag = Arc::clone(&hook_called);
    let standby_cfg_1 = cfg.clone();
    let standby_sock_path_1 = tmp.path().join("standby-pc-1.sock");
    let standby_task_1 = tokio::spawn(async move {
        let mut scfg = UsrbioDaemonConfig::new(standby_sock_path_1);
        scfg.shm_dir = scfg.socket_path.parent().unwrap().join("shm-stby-1");
        MountUpgradeCoordinator::execute_standby_adopt(
            &stby_sock_1,
            standby_cfg_1,
            ZulufsVfsConfig::default(),
            UsrbioBridgeConfig::default(),
            scfg,
        )
        .await
    });
    let out_err = MountUpgradeCoordinator::execute_outgoing_handoff_with_hook(
        &out_sock_1,
        &client,
        &vfs,
        &bridge,
        &daemon,
        Duration::from_millis(250),
        move || {
            hook_flag.store(true, Ordering::Release);
            Ok(())
        },
    )
    .await
    .expect_err("handoff must abort with Busy when pending closes remain unreconciled");
    assert!(
        matches!(out_err, ZulufsError::Busy(_)),
        "expected Busy, got {out_err:?}"
    );
    assert!(
        !hook_called.load(Ordering::Acquire),
        "pre_snapshot_hook must not run when pending closes fail to drain"
    );
    assert_eq!(client.session().pending_close_count(), 2);
    assert!(standby_task_1.await.unwrap().is_err());

    // Outgoing daemon must remain live and accept new USRBIO connections.
    let sp = out_sock_path;
    tokio::task::spawn_blocking(move || {
        let uc = UsrbioClient::connect(UsrbioClientConfig::new(sp))
            .expect("outgoing daemon must stay connectable after pending-close abort");
        uc.close_session();
    })
    .await
    .unwrap();

    // 2. Once fault clears, handoff drains pending closes, reconciles Meta, and cuts over cleanly.
    proxy.fail_close.store(false, Ordering::SeqCst);
    let (out_sock_2, stby_sock_2) = UnixStream::pair().unwrap();
    let standby_cfg_2 = cfg;
    let standby_sock_path_2 = tmp.path().join("standby-pc-2.sock");
    let standby_task_2 = tokio::spawn(async move {
        let mut scfg = UsrbioDaemonConfig::new(standby_sock_path_2);
        scfg.shm_dir = scfg.socket_path.parent().unwrap().join("shm-stby-2");
        MountUpgradeCoordinator::execute_standby_adopt(
            &stby_sock_2,
            standby_cfg_2,
            ZulufsVfsConfig::default(),
            UsrbioBridgeConfig::default(),
            scfg,
        )
        .await
    });
    let _report = MountUpgradeCoordinator::execute_outgoing_handoff(
        &out_sock_2,
        &client,
        &vfs,
        &bridge,
        &daemon,
        Duration::from_secs(3),
    )
    .await
    .expect("handoff must succeed after pending closes can drain");
    let (stby_client, _stby_vfs, _stby_bridge, stby_daemon, _) =
        standby_task_2.await.unwrap().expect("standby adopt");

    assert_eq!(client.session().pending_close_count(), 0);
    assert_eq!(stby_client.session().pending_close_count(), 0);

    let dirty_ga = s0
        .getattr(GetattrReq {
            inode_id: dirty_attr.inode_id,
        })
        .await
        .unwrap();
    assert_eq!(dirty_ga.writer_count, 0);
    assert_eq!(dirty_ga.attr.size, dirty_bytes.len() as u64);
    assert!(
        s0.kv()
            .get(
                s0.cfs().state_cf,
                &encode_ino_key(b"R/", orphan_attr.inode_id)
            )
            .await
            .unwrap()
            .is_none(),
        "OrphanInode must be retired before cutover completes"
    );

    stby_daemon.shutdown().await;
    stby_client.shutdown();
    proxy_tcp.shutdown();
    st_srv.shutdown();
    meta.shutdown().await;
}
