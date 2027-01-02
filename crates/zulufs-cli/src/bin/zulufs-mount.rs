//! `zulufs-mount` co-hosted Mount Daemon serving both POSIX FUSE (`/dev/fuse` on Linux) and
//! session-isolated `/dev/shm` USRBIO IPC (`ADR-0004`, `ADR-0006`, `ADR-0007`).
//!
//! Supports two modes:
//! - Production mode: connects to remote `zulufs-meta` / `zulufs-storage` endpoints via
//!   `--meta-endpoints`, serves `--usrbio-sock`, and optionally mounts `--mountpoint` on Linux.
//! - Embedded test cluster mode (`--embedded-test-cluster`): boots a self-contained in-process
//!   `MetaServer` + `StorageRpcServer` + `ZulufsClient` + `UsrbioClientBridge` + `UsrbioDaemon`
//!   for real out-of-process Python SDK (`bindings/zulufs-py`) integration and `SIGKILL` chaos tests.

#[cfg(all(target_os = "linux", feature = "jemalloc"))]
#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use tempfile::TempDir;
use zulufs_cli::csi::MountControlServer;
use zulufs_cli::init_cli_tracing;
use zulufs_client::{L1CacheConfig, ZulufsClient, ZulufsClientConfig};
use zulufs_common::{DEFAULT_CHUNK_KV_MAX_TTL_MS, HostId, TargetId};
use zulufs_fuse::{
    DEFAULT_FUSE_URING_QUEUE_DEPTH, FdHolderClient, GracefulHandoffMarker, MountUpgradeCoordinator,
    UsrbioBridgeConfig, UsrbioClientBridge, ZulufsVfs, ZulufsVfsConfig,
    validate_fuse_uring_mount_options,
};
use zulufs_io::IoDriver;
use zulufs_kv::MemoryEngine;
use zulufs_meta::{MetaServer, MetaServerConfig, PlacementConfig};
use zulufs_storage::{
    StorageRpcServer, StorageRpcServerConfig, StorageTarget, StorageTargetConfig,
};
use zulufs_transport::EndpointAddr;
use zulufs_usrbio::{UsrbioBackend, UsrbioDaemon, UsrbioDaemonConfig};

#[derive(Debug, Parser)]
#[command(
    name = "zulufs-mount",
    about = "ZuluFS co-hosted Mount Daemon (POSIX FUSE + session-isolated USRBIO IPC)"
)]
struct MountCli {
    /// Comma-separated metadata server endpoints (`host:port`). Required unless `--embedded-test-cluster`.
    #[arg(long, value_delimiter = ',')]
    meta_endpoints: Vec<String>,
    /// UNIX domain socket path for USRBIO client handshakes and doorbells.
    #[arg(long)]
    usrbio_sock: PathBuf,
    /// Optional local UNIX control socket allowing `zulufs-csi node --mount-ctl-sock` to register
    /// per-Pod bound USRBIO listeners directly on this `Mount Daemon`'s single `UsrbioDaemon`.
    #[arg(long)]
    csi_ctl_sock: Option<PathBuf>,
    /// Optional Linux FUSE mountpoint directory.
    #[arg(long)]
    mountpoint: Option<PathBuf>,
    /// Enable FUSE `allow_other` mount option so non-root users/Pods can access bind-mounted subpaths.
    #[arg(long, default_value_t = false)]
    allow_other: bool,
    /// Optional directory for local NVMe L1 read disk cache (`256 KiB` aligned sub-chunks).
    #[arg(long)]
    l1_cache_dir: Option<PathBuf>,
    /// Maximum L1 disk cache capacity in MiB.
    #[arg(long, default_value_t = 1024)]
    l1_cache_mb: u64,
    /// Negative Dentry TTL in milliseconds (`ADR-0006` `import torch` storm protection).
    #[arg(long, default_value_t = 3_000)]
    negative_dentry_ttl_ms: u64,
    /// Daemon-configured maximum `ttl_ms` ceiling for USRBIO `Chunk KV` puts (default 24h).
    #[arg(long, default_value_t = DEFAULT_CHUNK_KV_MAX_TTL_MS)]
    chunk_kv_max_ttl_ms: u64,
    /// Number of dedicated OS FUSE worker threads on Linux.
    #[arg(long, default_value_t = 4)]
    fuse_threads: usize,
    /// Optional file path written atomically with `READY\n` once USRBIO/FUSE are accepting requests.
    #[arg(long)]
    ready_file: Option<PathBuf>,
    /// Optional `zulufs-fd-holder` UNIX socket for live `/dev/fuse` FD handoff across `SIGHUP` upgrades.
    #[arg(long)]
    fd_holder_sock: Option<PathBuf>,
    /// Optional standby upgrade UNIX socket: launch in standby mode adopting live state from outgoing.
    #[arg(long)]
    standby_upgrade_sock: Option<PathBuf>,
    /// Optional outgoing upgrade UNIX socket used on `SIGHUP` to hand off live state to a standby daemon.
    #[arg(long)]
    outgoing_upgrade_sock: Option<PathBuf>,
    /// Optional path to CRC32C-verified `GracefulHandoffMarker` file for `SIGHUP` upgrade handoff.
    #[arg(long)]
    handoff_marker: Option<PathBuf>,
    /// Enable optional Linux 6.14+ `FUSE_OVER_IO_URING` transport (mutually exclusive with `--fd-holder-sock`, `ADR-0007`).
    #[arg(long, default_value_t = false)]
    fuse_uring: bool,
    /// Per-CPU `io_uring` submission queue depth when `--fuse-uring` is enabled (`1..=1024`).
    #[arg(long, default_value_t = DEFAULT_FUSE_URING_QUEUE_DEPTH)]
    fuse_uring_queue_depth: u32,
    /// Boot a self-contained in-process Meta + Storage test cluster (for out-of-process SDK tests).
    #[arg(long, default_value_t = false)]
    embedded_test_cluster: bool,
}

struct EmbeddedCluster {
    _tmp: TempDir,
    meta: Arc<MetaServer<MemoryEngine>>,
    storage_srv: Arc<StorageRpcServer<MemoryEngine>>,
}

impl EmbeddedCluster {
    async fn start(chunk_kv_max_ttl_ms: u64) -> zulufs_common::Result<Self> {
        let tmp = TempDir::new()?;
        let kv = Arc::new(MemoryEngine::new());
        let mcfg = MetaServerConfig {
            placement: PlacementConfig {
                replication_factor: 1,
                target_grace_ms: 60_000,
                ..PlacementConfig::default()
            },
            ..Default::default()
        };
        let meta = MetaServer::start(mcfg, kv).await?;
        let mut members = BTreeMap::new();
        members.insert(1, meta.endpoint().clone());
        meta.initialize_cluster(members).await?;
        for _ in 0..100 {
            if meta.placement().is_leader() && meta.namespace().is_leader() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        meta.namespace().bootstrap_root().await?;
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
            .await?;

        let mut tcfg = StorageTargetConfig::miniaturized_for_test(tmp.path().join("t1"));
        tcfg.target_id = TargetId(1);
        tcfg.virtual_slices = 2;
        tcfg.workers = 2;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        let target = Arc::new(
            StorageTarget::open_with_kv(
                tcfg,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable()?,
            )
            .await?,
        );
        let scfg = StorageRpcServerConfig {
            target_id: TargetId(1),
            host_id: HostId(1),
            bind_addr: "127.0.0.1:0".into(),
            meta_endpoints: vec![meta.endpoint().clone()],
            boot_instance_id: 1,
            heartbeat_interval: Duration::from_millis(250),
        };
        let mut dram_cfg =
            zulufs_storage::Tier0DramRingConfig::miniaturized_for_test(32 * 1024 * 1024);
        dram_cfg.max_ttl_ms = chunk_kv_max_ttl_ms;
        let storage_srv = StorageRpcServer::start_with_dram_ring(scfg, target, dram_cfg).await?;
        storage_srv.refresh_chain_table().await?;
        Ok(Self {
            _tmp: tmp,
            meta,
            storage_srv,
        })
    }

    async fn shutdown(self) {
        self.storage_srv.shutdown();
        self.meta.shutdown().await;
    }
}

fn write_ready_file_atomic(path: &Path) -> std::io::Result<()> {
    use std::io::Write;

    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => {
            std::fs::create_dir_all(p)?;
            p
        }
        _ => Path::new("."),
    };
    let mut tmp = tempfile::Builder::new()
        .prefix(".zulufs-ready.")
        .suffix(".tmp")
        .tempfile_in(parent)?;
    tmp.write_all(b"READY\n")?;
    tmp.flush()?;
    tmp.as_file().sync_all()?;
    tmp.persist(path).map_err(|e| e.error)?;
    if let Ok(dir) = std::fs::File::open(parent) {
        let _ = dir.sync_all();
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DaemonSignal {
    Shutdown,
    UpgradeHup,
}

async fn wait_for_daemon_signal() -> DaemonSignal {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        let mut sighup = signal(SignalKind::hangup()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => DaemonSignal::Shutdown,
            _ = async {
                if let Some(ref mut s) = sigterm {
                    let _ = s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => DaemonSignal::Shutdown,
            _ = async {
                if let Some(ref mut s) = sighup {
                    let _ = s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => DaemonSignal::UpgradeHup,
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        DaemonSignal::Shutdown
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    init_cli_tracing();
    let args = MountCli::parse();

    if args.fuse_uring && args.handoff_marker.is_some() {
        eprintln!(
            "zulufs-mount option error: invalid argument: --fuse-uring is mutually exclusive with --handoff-marker (ADR-0007): FUSE_OVER_IO_URING rings cannot be transferred across SIGHUP upgrades"
        );
        return ExitCode::FAILURE;
    }

    if let Err(err) = validate_fuse_uring_mount_options(
        args.fuse_uring,
        args.mountpoint.as_deref(),
        args.fd_holder_sock.as_deref(),
        args.standby_upgrade_sock.as_deref(),
        args.outgoing_upgrade_sock.as_deref(),
        args.fuse_uring_queue_depth,
    ) {
        eprintln!("zulufs-mount option error: {err}");
        return ExitCode::FAILURE;
    }
    if args.chunk_kv_max_ttl_ms == 0 {
        eprintln!("zulufs-mount failed: --chunk-kv-max-ttl-ms must be > 0");
        return ExitCode::FAILURE;
    }

    let (embedded, meta_endpoints): (Option<EmbeddedCluster>, Vec<EndpointAddr>) = if args
        .embedded_test_cluster
    {
        match EmbeddedCluster::start(args.chunk_kv_max_ttl_ms).await {
            Ok(cluster) => {
                let ep = cluster.meta.endpoint().clone();
                (Some(cluster), vec![ep])
            }
            Err(e) => {
                eprintln!("zulufs-mount failed to start embedded test cluster: {e}");
                return ExitCode::FAILURE;
            }
        }
    } else {
        if args.meta_endpoints.is_empty() {
            eprintln!("error: --meta-endpoints is required unless --embedded-test-cluster is set");
            return ExitCode::FAILURE;
        }
        (
            None,
            args.meta_endpoints
                .iter()
                .map(|s| EndpointAddr::from(s.as_str()))
                .collect(),
        )
    };

    let l1_cache = args.l1_cache_dir.map(|cache_dir| {
        L1CacheConfig::new(cache_dir, args.l1_cache_mb.saturating_mul(1024 * 1024))
    });

    let mut ccfg = ZulufsClientConfig::new(meta_endpoints);
    ccfg.l1_cache = l1_cache;
    ccfg.negative_dentry_ttl = Duration::from_millis(args.negative_dentry_ttl_ms);

    // On non-standby Linux startup, detach any stale aborted FUSE mount (`ENOTCONN`, e.g. after an
    // unexpected `Mount Daemon` crash where `zulufs-fd-holder` closed `/dev/fuse`) BEFORE calling
    // `canonicalize()` or mounting fresh. Probe `read_dir` when `symlink_metadata` succeeds on a
    // directory so a cached `attr_timeout` stat cannot mask an aborted FUSE superblock.
    #[cfg(target_os = "linux")]
    if args.standby_upgrade_sock.is_none()
        && let Some(ref mp) = args.mountpoint
        && match std::fs::symlink_metadata(mp) {
            Err(err) => err.raw_os_error() == Some(libc::ENOTCONN),
            Ok(meta) if meta.is_dir() => matches!(
                std::fs::read_dir(mp),
                Err(err) if err.raw_os_error() == Some(libc::ENOTCONN)
            ),
            Ok(_) => false,
        }
    {
        use std::os::unix::ffi::OsStrExt;
        if let Ok(c_mp) = std::ffi::CString::new(mp.as_os_str().as_bytes()) {
            tracing::warn!(
                mountpoint = %mp.display(),
                "detected stale aborted FUSE mount (ENOTCONN) on startup; detaching before remount"
            );
            // SAFETY: `c_mp` is a valid NUL-terminated C string.
            let rc =
                unsafe { libc::umount2(c_mp.as_ptr(), libc::MNT_DETACH | libc::UMOUNT_NOFOLLOW) };
            if rc != 0 {
                tracing::warn!(
                    mountpoint = %mp.display(),
                    error = %std::io::Error::last_os_error(),
                    "stale FUSE detach umount2 returned error"
                );
            }
        }
    }

    // Ensure `--mountpoint` exists (e.g. child `/var/lib/zulufs/mnt` beneath the DaemonSet's
    // `/var/lib/zulufs` `Bidirectional` hostPath mount) before `canonicalize()` / `FuseSession::new()`.
    if args.standby_upgrade_sock.is_none()
        && let Some(ref mp) = args.mountpoint
        && let Err(e) = std::fs::create_dir_all(mp)
    {
        eprintln!(
            "zulufs-mount failed to create mountpoint directory {}: {e}",
            mp.display()
        );
        if let Some(emb) = embedded {
            emb.shutdown().await;
        }
        return ExitCode::FAILURE;
    }

    let canonical_mp = args
        .mountpoint
        .as_ref()
        .map(|mp| mp.canonicalize().unwrap_or_else(|_| mp.clone()));

    let vfs_cfg = ZulufsVfsConfig {
        mountpoint_prefix: canonical_mp.clone(),
        ..ZulufsVfsConfig::default()
    };
    let bridge_cfg = UsrbioBridgeConfig {
        mountpoint: canonical_mp.clone(),
        chunk_kv_max_ttl_ms: args.chunk_kv_max_ttl_ms,
        ..UsrbioBridgeConfig::default()
    };
    let dcfg = UsrbioDaemonConfig::new(args.usrbio_sock.clone());

    #[cfg(target_os = "linux")]
    let mut fd_holder_client: Option<FdHolderClient> = None;
    #[cfg(not(target_os = "linux"))]
    let fd_holder_client: Option<FdHolderClient> = None;

    #[cfg(target_os = "linux")]
    let mut prewarmed_fuse_session: Option<zulufs_fuse::StandbyFuseSession> = None;

    let (client, vfs, bridge, daemon, adopted_standby) =
        if let Some(ref upg_sock) = args.standby_upgrade_sock {
            #[cfg(target_os = "linux")]
            if let Some(ref mp) = args.mountpoint {
                match zulufs_fuse::StandbyFuseSession::prepare_during_prewarm_with_options(
                    mp,
                    args.allow_other,
                ) {
                    Ok(prep) => prewarmed_fuse_session = Some(prep),
                    Err(e) => {
                        eprintln!("zulufs-mount standby FuseSession prewarm failed: {e}");
                        return ExitCode::FAILURE;
                    }
                }
            }

            let stream = match std::os::unix::net::UnixStream::connect(upg_sock) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!(
                        "zulufs-mount standby failed to connect upgrade socket {}: {e}",
                        upg_sock.display()
                    );
                    return ExitCode::FAILURE;
                }
            };
            match MountUpgradeCoordinator::execute_standby_adopt(
                &stream, ccfg, vfs_cfg, bridge_cfg, dcfg,
            )
            .await
            {
                Ok((c, v, b, d, _adopted)) => (c, v, b, d, true),
                Err(e) => {
                    eprintln!("zulufs-mount standby adoption failed: {e}");
                    return ExitCode::FAILURE;
                }
            }
        } else {
            let client = match ZulufsClient::connect(ccfg).await {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("zulufs-mount failed to connect ZulufsClient: {e}");
                    if let Some(emb) = embedded {
                        emb.shutdown().await;
                    }
                    return ExitCode::FAILURE;
                }
            };
            let vfs = ZulufsVfs::new(Arc::clone(&client), vfs_cfg);
            let bridge = UsrbioClientBridge::new(Arc::clone(&client), bridge_cfg);
            let daemon = match UsrbioDaemon::start(
                dcfg,
                Arc::clone(&bridge) as Arc<dyn UsrbioBackend>,
                Arc::clone(client.router().transport()),
            )
            .await
            {
                Ok(d) => d,
                Err(e) => {
                    eprintln!("zulufs-mount failed to start UsrbioDaemon: {e}");
                    client.shutdown();
                    if let Some(emb) = embedded {
                        emb.shutdown().await;
                    }
                    return ExitCode::FAILURE;
                }
            };
            (client, vfs, bridge, daemon, false)
        };

    #[cfg(target_os = "linux")]
    let mut fuse_handle = if let Some(ref mp) = args.mountpoint {
        let resolved_marker = args.handoff_marker.clone().or_else(|| {
            args.standby_upgrade_sock
                .as_ref()
                .map(|p| p.with_extension("handoff.marker"))
        });
        if adopted_standby
            && let (Some(prep), Some(holder_sock), Some(marker)) = (
                prewarmed_fuse_session.take(),
                args.fd_holder_sock.as_deref(),
                resolved_marker.as_deref(),
            )
        {
            match FdHolderClient::claim_fuse_fd(holder_sock, marker).and_then(|(hc, fuse_fd)| {
                fd_holder_client = Some(hc);
                zulufs_fuse::adopt_and_serve_fuse(
                    Arc::clone(&vfs),
                    prep,
                    fuse_fd,
                    args.fuse_threads,
                    tokio::runtime::Handle::current(),
                )
            }) {
                Ok(h) => Some(h),
                Err(e) => {
                    eprintln!("zulufs-mount standby FUSE adoption failed: {e}");
                    daemon.shutdown().await;
                    client.shutdown();
                    return ExitCode::FAILURE;
                }
            }
        } else if args.fuse_uring {
            match zulufs_fuse::mount_and_serve_fuse_uring_with_options(
                Arc::clone(&vfs),
                mp,
                zulufs_fuse::FuseUringConfig::with_queue_depth(args.fuse_uring_queue_depth),
                args.allow_other,
                tokio::runtime::Handle::current(),
            ) {
                Ok(h) => Some(h),
                Err(e) => {
                    eprintln!(
                        "zulufs-mount failed to mount FUSE_OVER_IO_URING at {}: {e}",
                        mp.display()
                    );
                    daemon.shutdown().await;
                    client.shutdown();
                    if let Some(emb) = embedded {
                        emb.shutdown().await;
                    }
                    return ExitCode::FAILURE;
                }
            }
        } else {
            match zulufs_fuse::mount_and_serve_fuse_with_options(
                Arc::clone(&vfs),
                mp,
                args.fuse_threads,
                args.allow_other,
                tokio::runtime::Handle::current(),
            ) {
                Ok(h) => {
                    if let Some(holder_sock) = args.fd_holder_sock.as_deref() {
                        use std::os::fd::AsRawFd;
                        let reg_res = h.try_clone_fuse_fd().and_then(|dup_fd| {
                            let mut last_err = None;
                            for _ in 0..10 {
                                match FdHolderClient::register_fuse_fd(
                                    holder_sock,
                                    dup_fd.as_raw_fd(),
                                ) {
                                    Ok(hc) => return Ok(hc),
                                    Err(err) => {
                                        last_err = Some(err);
                                        std::thread::sleep(Duration::from_millis(50));
                                    }
                                }
                            }
                            Err(last_err.expect("at least one attempt"))
                        });
                        match reg_res {
                            Ok(hc) => fd_holder_client = Some(hc),
                            Err(err) => {
                                eprintln!(
                                    "zulufs-mount failed to register /dev/fuse with --fd-holder-sock {}: {err}",
                                    holder_sock.display()
                                );
                                let _ = h.unmount();
                                daemon.shutdown().await;
                                client.shutdown();
                                if let Some(emb) = embedded {
                                    emb.shutdown().await;
                                }
                                return ExitCode::FAILURE;
                            }
                        }
                    }
                    Some(h)
                }
                Err(e) => {
                    eprintln!("zulufs-mount failed to mount FUSE at {}: {e}", mp.display());
                    daemon.shutdown().await;
                    client.shutdown();
                    if let Some(emb) = embedded {
                        emb.shutdown().await;
                    }
                    return ExitCode::FAILURE;
                }
            }
        }
    } else {
        None
    };

    #[cfg(not(target_os = "linux"))]
    let _ = adopted_standby;
    #[cfg(not(target_os = "linux"))]
    if let Some(ref mp) = args.mountpoint {
        eprintln!(
            "zulufs-mount warning: kernel /dev/fuse mounting ({}) is Linux-only; serving USRBIO only",
            mp.display()
        );
    }

    #[cfg(target_os = "linux")]
    if let Some(err) = fuse_handle.as_ref().and_then(|h| h.fatal_error()) {
        eprintln!("zulufs-mount fatal FUSE transport error before ready, aborting mount: {err}");
        if let Some(h) = fuse_handle {
            let _ = h.unmount();
        }
        daemon.shutdown().await;
        client.shutdown();
        if let Some(emb) = embedded {
            emb.shutdown().await;
        }
        return ExitCode::FAILURE;
    }

    let mut ctl_server = if let Some(ref ctl_sock) = args.csi_ctl_sock {
        match MountControlServer::start(ctl_sock.clone(), Arc::clone(&daemon)) {
            Ok(srv) => Some(srv),
            Err(e) => {
                eprintln!(
                    "zulufs-mount failed to start CSI control socket {}: {e}",
                    ctl_sock.display()
                );
                #[cfg(target_os = "linux")]
                if let Some(h) = fuse_handle {
                    let _ = h.unmount();
                }
                daemon.shutdown().await;
                client.shutdown();
                if let Some(emb) = embedded {
                    emb.shutdown().await;
                }
                return ExitCode::FAILURE;
            }
        }
    } else {
        None
    };

    #[cfg(target_os = "linux")]
    if let Some(err) = fuse_handle.as_ref().and_then(|h| h.fatal_error()) {
        eprintln!("zulufs-mount fatal FUSE transport error before ready, aborting mount: {err}");
        if let Some(ctl) = ctl_server.take() {
            ctl.shutdown().await;
        }
        if let Some(h) = fuse_handle {
            let _ = h.unmount();
        }
        daemon.shutdown().await;
        client.shutdown();
        if let Some(emb) = embedded {
            emb.shutdown().await;
        }
        return ExitCode::FAILURE;
    }

    if let Some(ref rf) = args.ready_file
        && let Err(e) = write_ready_file_atomic(rf)
    {
        eprintln!(
            "zulufs-mount failed to write ready file {}: {e}",
            rf.display()
        );
        if let Some(ctl) = ctl_server.take() {
            ctl.shutdown().await;
        }
        #[cfg(target_os = "linux")]
        if let Some(h) = fuse_handle {
            let _ = h.unmount();
        }
        daemon.shutdown().await;
        client.shutdown();
        if let Some(emb) = embedded {
            emb.shutdown().await;
        }
        return ExitCode::FAILURE;
    }

    #[cfg(target_os = "linux")]
    let mut exit_code = ExitCode::SUCCESS;
    #[cfg(not(target_os = "linux"))]
    let exit_code = ExitCode::SUCCESS;

    loop {
        #[cfg(target_os = "linux")]
        let sig = tokio::select! {
            sig = wait_for_daemon_signal() => sig,
            err = async {
                if let Some(ref h) = fuse_handle {
                    h.wait_fatal_error().await
                } else {
                    std::future::pending().await
                }
            } => {
                eprintln!("zulufs-mount fatal FUSE transport error, aborting mount: {err}");
                exit_code = ExitCode::FAILURE;
                break;
            }
        };
        #[cfg(not(target_os = "linux"))]
        let sig = wait_for_daemon_signal().await;

        if sig == DaemonSignal::Shutdown {
            break;
        }
        let Some(ref upg_sock) = args.outgoing_upgrade_sock else {
            continue;
        };
        let marker_path = args
            .handoff_marker
            .clone()
            .unwrap_or_else(|| upg_sock.with_extension("handoff.marker"));
        if let Some(parent) = upg_sock.parent()
            && !parent.as_os_str().is_empty()
            && let Err(err) = std::fs::create_dir_all(parent)
        {
            eprintln!(
                "zulufs-mount failed to create parent directory for upgrade socket {}: {err}",
                upg_sock.display()
            );
            continue;
        }
        let _ = std::fs::remove_file(upg_sock);
        let listener = match tokio::net::UnixListener::bind(upg_sock) {
            Ok(l) => l,
            Err(err) => {
                eprintln!(
                    "zulufs-mount failed to bind outgoing upgrade socket {}: {err}",
                    upg_sock.display()
                );
                continue;
            }
        };
        if let Err(err) = {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(upg_sock, std::fs::Permissions::from_mode(0o600))
        } {
            let _ = std::fs::remove_file(upg_sock);
            eprintln!(
                "zulufs-mount failed to chmod 0o600 on outgoing upgrade socket {}: {err}",
                upg_sock.display()
            );
            continue;
        }
        // SAFETY: `geteuid` is a thread-safe libc query with no preconditions.
        let daemon_euid = unsafe { libc::geteuid() };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let mut shutdown_requested = false;
        let accept_stream = loop {
            let candidate = tokio::select! {
                res = listener.accept() => match res {
                    Ok((s, _)) => s,
                    Err(err) => {
                        eprintln!("zulufs-mount upgrade accept failed: {err}");
                        break None;
                    }
                },
                _ = tokio::time::sleep_until(deadline) => {
                    eprintln!("zulufs-mount timed out waiting for standby upgrade connection");
                    break None;
                }
                _ = tokio::signal::ctrl_c() => {
                    shutdown_requested = true;
                    break None;
                }
            };
            match candidate.peer_cred() {
                Ok(cred) if cred.uid() == daemon_euid || cred.uid() == 0 => {
                    break Some(candidate);
                }
                Ok(cred) => {
                    eprintln!(
                        "zulufs-mount rejected unauthorized upgrade connection from UID {} (expected {} or 0)",
                        cred.uid(),
                        daemon_euid
                    );
                }
                Err(err) => {
                    eprintln!("zulufs-mount failed to verify upgrade peer credentials: {err}");
                }
            }
        };
        drop(listener);
        if shutdown_requested {
            let _ = std::fs::remove_file(upg_sock);
            break;
        }
        let Some(tokio_stream) = accept_stream else {
            let _ = std::fs::remove_file(upg_sock);
            continue;
        };
        let std_stream = match tokio_stream.into_std() {
            Ok(s) => {
                let _ = s.set_nonblocking(false);
                s
            }
            Err(err) => {
                eprintln!("zulufs-mount upgrade socket conversion failed: {err}");
                let _ = std::fs::remove_file(upg_sock);
                continue;
            }
        };

        #[cfg(target_os = "linux")]
        let mut fuse_detached = false;
        #[cfg(not(target_os = "linux"))]
        let fuse_detached = false;
        let handoff_res = MountUpgradeCoordinator::execute_outgoing_handoff_with_async_hook(
            &std_stream,
            &client,
            &vfs,
            &bridge,
            &daemon,
            Duration::from_secs(1),
            || async {
                // Keep the CSI control server live during Phase 1 `PREWARM_OK` (which may take
                // > 2s for RDMA `ibv_reg_mr`), then stop accepting new mutations and drain
                // in-flight requests strictly before Phase 2 snapshot export (`--csi-ctl-sock` is
                // preserved so standby can immediately re-bind it after cutover).
                if let Some(ctl) = ctl_server.take() {
                    ctl.stop_without_unlink().await;
                }
                #[cfg(target_os = "linux")]
                if let Some(h) = fuse_handle.take() {
                    // Once `fuse_handle` is taken, even a failed `detach_for_handoff()` drops and
                    // unmounts the FUSE session; never continue running without a live FUSE mount.
                    fuse_detached = true;
                    h.detach_for_handoff()?;
                }
                let marker = GracefulHandoffMarker::new(client.session_id());
                let (_, crc) = marker.write_atomic(&marker_path)?;
                if let Some(ref hc) = fd_holder_client {
                    hc.mark_graceful(crc, &marker_path)?;
                }
                Ok(())
            },
        )
        .await;
        let _ = std::fs::remove_file(upg_sock);
        match handoff_res {
            Ok(_) => return ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("zulufs-mount outgoing handoff failed: {err}");
                if fuse_detached {
                    #[cfg(target_os = "linux")]
                    {
                        exit_code = ExitCode::FAILURE;
                    }
                    break;
                }
                if ctl_server.is_none()
                    && let Some(ref ctl_sock) = args.csi_ctl_sock
                {
                    match MountControlServer::start(ctl_sock.clone(), Arc::clone(&daemon)) {
                        Ok(srv) => ctl_server = Some(srv),
                        Err(e) => {
                            eprintln!(
                                "zulufs-mount failed to restore CSI control socket {} after aborted handoff: {e}",
                                ctl_sock.display()
                            );
                        }
                    }
                }
                continue;
            }
        }
    }

    if let Some(ctl) = ctl_server.take() {
        ctl.shutdown().await;
    }
    #[cfg(target_os = "linux")]
    if let Some(h) = fuse_handle {
        let _ = h.unmount();
    }
    daemon.shutdown().await;
    client.shutdown();
    if let Some(emb) = embedded {
        emb.shutdown().await;
    }
    exit_code
}
