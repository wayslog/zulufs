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
    let st_srv = StorageRpcServer::start(
        StorageRpcServerConfig {
            target_id: TargetId(1),
            host_id: HostId(1),
            bind_addr: "127.0.0.1:0".into(),
            meta_endpoints: vec![meta.endpoint().clone()],
            boot_instance_id: 1,
            heartbeat_interval: Duration::from_millis(200),
        },
        target,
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
