//! Milestone M5 Step 5.2 integration test: daemon-enforced per-Pod bound UNIX listener
//! (`UsrbioDaemon::add_bound_listener`) `mount_subpath` + `KvNamespaceId` tenant isolation!

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use tempfile::TempDir;
use zulufs_client::{ZulufsClient, ZulufsClientConfig};
use zulufs_common::{HostId, KvNamespaceId, TargetId};
use zulufs_fuse::UsrbioClientBridge;
use zulufs_io::IoDriver;
use zulufs_kv::MemoryEngine;
use zulufs_meta::{MetaServer, MetaServerConfig, PlacementConfig};
use zulufs_storage::{
    StorageRpcServer, StorageRpcServerConfig, StorageTarget, StorageTargetConfig,
};
use zulufs_usrbio::{UsrbioClient, UsrbioClientConfig, UsrbioDaemon, UsrbioDaemonConfig};

#[tokio::test]
async fn bound_listener_unconditionally_enforces_kv_namespace_and_mount_subpath_isolation() {
    let tmp = TempDir::new().expect("tmp");
    let meta_kv = Arc::new(MemoryEngine::new());
    let mcfg = MetaServerConfig {
        placement: PlacementConfig {
            replication_factor: 1,
            target_grace_ms: 60_000,
            ..PlacementConfig::default()
        },
        ..Default::default()
    };
    let meta = MetaServer::start(mcfg, meta_kv).await.expect("meta start");
    let mut members = BTreeMap::new();
    members.insert(1, meta.endpoint().clone());
    meta.initialize_cluster(members).await.expect("init meta");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    meta.namespace().bootstrap_root().await.expect("root");

    let mut tcfg = StorageTargetConfig::miniaturized_for_test(tmp.path().join("t1"));
    tcfg.target_id = TargetId(1);
    tcfg.direct_io = false;
    let driver = IoDriver::with_default_portable().expect("driver");
    let target = Arc::new(
        StorageTarget::open_with_kv(tcfg, Arc::new(MemoryEngine::new()), driver)
            .await
            .expect("open target"),
    );
    let srv = StorageRpcServer::start_with_dram_ring(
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
    .expect("storage start");

    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect");
    let _ = client
        .router()
        .refresh_chain_table()
        .await
        .expect("refresh");
    client
        .mkdir(zulufs_common::InodeId::ROOT, "tenant_a", 0o1777)
        .await
        .expect("mkdir a");
    client
        .mkdir(zulufs_common::InodeId::ROOT, "tenant_b", 0o1777)
        .await
        .expect("mkdir b");

    let bridge = UsrbioClientBridge::new(
        Arc::clone(&client),
        zulufs_fuse::UsrbioBridgeConfig::default(),
    );
    let mut dcfg = UsrbioDaemonConfig::new(tmp.path().join("default.sock"));
    dcfg.shm_dir = tmp.path().join("shm");
    let daemon = UsrbioDaemon::start(dcfg, bridge, Arc::clone(client.router().transport()))
        .await
        .expect("start usrbio daemon");

    let pod_a_sock = tmp.path().join("pod_a.sock");
    let pod_b_sock = tmp.path().join("pod_b.sock");
    daemon
        .add_bound_listener(pod_a_sock.clone(), "/tenant_a".into(), KvNamespaceId(100))
        .expect("bind pod_a");
    daemon
        .add_bound_listener(pod_b_sock.clone(), "/tenant_b".into(), KvNamespaceId(200))
        .expect("bind pod_b");

    // Blocking USRBIO client calls run on a blocking thread so the Tokio daemon stays responsive.
    tokio::task::spawn_blocking(move || {
        // Rogue Tenant A tries to spoof Tenant B's `kv_namespace_id = 200` and `mount_subpath = "/tenant_b"`!
        let mut cfg_a = UsrbioClientConfig::new(pod_a_sock);
        cfg_a.kv_namespace_id = 200;
        cfg_a.mount_subpath = "/tenant_b".into();
        let client_a = UsrbioClient::connect(cfg_a).expect("connect pod_a");

        let mut cfg_b = UsrbioClientConfig::new(pod_b_sock);
        cfg_b.kv_namespace_id = 200;
        cfg_b.mount_subpath = "/tenant_b".into();
        let client_b = UsrbioClient::connect(cfg_b).expect("connect pod_b");

        // Tenant B writes a secret KVCache block under the same (salt, prefix_hash).
        let secret_b = vec![0xBBu8; 8192];
        // SAFETY: `secret_b` is readable for `secret_b.len()` bytes.
        let wb = unsafe {
            client_b
                .chunk_kv_put_raw(0x1234, 0xABCD, secret_b.as_ptr(), secret_b.len(), 1)
                .expect("put b")
        };
        assert_eq!(wb, 1);

        // Rogue Tenant A MUST get CacheMiss (`None`) because daemon unconditionally stamped KvNamespaceId(100)!
        let mut buf = vec![0u8; 8192];
        // SAFETY: `buf` is writable for `buf.len()` bytes.
        let got_a = unsafe {
            client_a
                .chunk_kv_get_into_raw(0x1234, 0xABCD, buf.as_mut_ptr(), buf.len(), 1)
                .expect("get a")
        };
        assert_eq!(
            got_a, None,
            "Tenant A must NOT see Tenant B's KVCache block!"
        );

        // Tenant A writes its own file `/secret.txt` -> lands strictly under `/tenant_a/secret.txt`,
        // completely invisible to Tenant B (`/tenant_b/secret.txt` -> ENOENT)!
        let (ha, _) = client_a
            .create("/secret.txt", 0o644, Some(4))
            .expect("create a");
        client_a.pwrite_handle(ha, 0, b"aaaa").expect("pwrite a");
        client_a.close(ha).expect("close a");
        assert!(
            client_b.stat("/secret.txt").is_err(),
            "Tenant B must NOT see Tenant A's file!"
        );

        client_a.close_session();
        client_b.close_session();
    })
    .await
    .expect("blocking join");

    daemon.shutdown().await;
    client.shutdown();
    srv.shutdown();
    meta.shutdown().await;
}

#[tokio::test]
async fn usrbio_enforces_posix_credentials_across_uids_groups_modes_and_sticky_root() {
    use zulufs_common::{InodeId, SetattrReq, ZulufsError};
    use zulufs_usrbio::{
        ActivePeersTracker, ReadRangeItem, ReadRangeSpec, SessionIsolationCtx, UsrbioBackend,
        UsrbioRequest, UsrbioResponse, UsrbioWritePayload,
    };

    fn make_dma_payload(bytes: &[u8]) -> UsrbioWritePayload {
        use zulufs_transport::{ExternalRmaSlice, UnregisteredExternalRegion};
        let backing = Arc::new(parking_lot::Mutex::new(bytes.to_vec()));
        let ptr = backing.lock().as_mut_ptr();
        // SAFETY: `backing` is retained inside `UnregisteredExternalRegion` for the slice lifetime.
        let reg = unsafe {
            UnregisteredExternalRegion::new(
                ptr,
                bytes.len(),
                Arc::clone(&backing) as Arc<dyn std::any::Any + Send + Sync>,
            )
        };
        UsrbioWritePayload::new(ExternalRmaSlice::new(reg, 0, bytes.len(), None).expect("slice"))
    }

    let tmp = TempDir::new().expect("tmp");
    let meta_kv = Arc::new(MemoryEngine::new());
    let mcfg = MetaServerConfig {
        placement: PlacementConfig {
            replication_factor: 1,
            target_grace_ms: 60_000,
            ..PlacementConfig::default()
        },
        ..Default::default()
    };
    let meta = MetaServer::start(mcfg, meta_kv).await.expect("meta start");
    let mut members = BTreeMap::new();
    members.insert(1, meta.endpoint().clone());
    meta.initialize_cluster(members).await.expect("init meta");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    meta.namespace().bootstrap_root().await.expect("root");

    let mut tcfg = StorageTargetConfig::miniaturized_for_test(tmp.path().join("t1"));
    tcfg.target_id = TargetId(1);
    tcfg.direct_io = false;
    let driver = IoDriver::with_default_portable().expect("driver");
    let target = Arc::new(
        StorageTarget::open_with_kv(tcfg, Arc::new(MemoryEngine::new()), driver)
            .await
            .expect("open target"),
    );
    let srv = StorageRpcServer::start_with_dram_ring(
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
    .expect("storage start");

    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect");
    let _ = client
        .router()
        .refresh_chain_table()
        .await
        .expect("refresh");

    // Simulate a CSI-provisioned RWX PVC root owned by 0:0 with mode 0o1777 (sticky bit).
    let _vol_root = client
        .mkdir(InodeId::ROOT, "pvc_shared", 0o1777)
        .await
        .expect("mkdir pvc_shared");

    let bridge: Arc<dyn UsrbioBackend> = UsrbioClientBridge::new(
        Arc::clone(&client),
        zulufs_fuse::UsrbioBridgeConfig::default(),
    );

    let uid1000 = SessionIsolationCtx {
        session_id: 1001,
        client_pid: 1001,
        peer_uid: 1000,
        peer_gid: 1000,
        supplementary_gids: Vec::new(),
        mount_subpath: "/pvc_shared".into(),
        kv_namespace_id: KvNamespaceId(1),
        readonly: false,
        bound_scope: true,
    };
    let uid2000 = SessionIsolationCtx {
        session_id: 2001,
        client_pid: 2001,
        peer_uid: 2000,
        peer_gid: 2000,
        supplementary_gids: Vec::new(),
        mount_subpath: "/pvc_shared".into(),
        kv_namespace_id: KvNamespaceId(1),
        readonly: false,
        bound_scope: true,
    };
    let uid2000_fsgroup = SessionIsolationCtx {
        session_id: 2002,
        client_pid: 2002,
        peer_uid: 2000,
        peer_gid: 2000,
        supplementary_gids: vec![3000],
        mount_subpath: "/pvc_shared".into(),
        kv_namespace_id: KvNamespaceId(1),
        readonly: false,
        bound_scope: true,
    };
    let uid0 = SessionIsolationCtx {
        session_id: 1,
        client_pid: 1,
        peer_uid: 0,
        peer_gid: 0,
        supplementary_gids: Vec::new(),
        mount_subpath: "/pvc_shared".into(),
        kv_namespace_id: KvNamespaceId(1),
        readonly: false,
        bound_scope: true,
    };

    // 1. Create / Mkdir / PwritePath(new) / Symlink stamp peer_uid/peer_gid and strip S_ISUID.
    let (h_secret, secret_attr) = match bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Create {
                path: "/secret.bin".into(),
                mode: 0o4600,
                expected_size: None,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("uid1000 create secret")
    {
        UsrbioResponse::HandleAttr { handle_id, attr } => (handle_id, attr),
        other => panic!("unexpected response: {other:?}"),
    };
    assert_eq!(secret_attr.uid, 1000);
    assert_eq!(secret_attr.gid, 1000);
    assert_eq!(
        secret_attr.mode & 0o7777,
        0o600,
        "S_ISUID must be stripped for non-root create"
    );
    bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::PwriteHandle {
                handle_id: h_secret,
                offset: 0,
                data: make_dma_payload(b"top-secret"),
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("write secret");
    bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Close {
                handle_id: h_secret,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("close secret");

    // PwritePath creating a new file stamps peer uid/gid.
    bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::PwritePath {
                path: "/via_pwrite.txt".into(),
                offset: 0,
                data: make_dma_payload(b"hello"),
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("pwrite new");
    let pw_attr = match bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Stat {
                path: "/via_pwrite.txt".into(),
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("stat via_pwrite")
    {
        UsrbioResponse::Attr(a) => a,
        other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(pw_attr.uid, 1000);
    assert_eq!(pw_attr.gid, 1000);

    // Symlink stamps peer uid/gid.
    let sym_attr = match bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Symlink {
                target: "via_pwrite.txt".into(),
                link_path: "/sym.txt".into(),
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("symlink")
    {
        UsrbioResponse::Attr(a) => a,
        other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(sym_attr.uid, 1000);
    assert_eq!(sym_attr.gid, 1000);

    // 2. Setgid 0o2777 directory inherits parent gid and preserves S_ISGID on child dir.
    let sgid_dir = match bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Mkdir {
                path: "/sgid_dir".into(),
                mode: 0o2777,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("mkdir sgid_dir")
    {
        UsrbioResponse::Attr(a) => a,
        other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(sgid_dir.uid, 1000);
    assert_eq!(sgid_dir.gid, 1000);
    assert_eq!(sgid_dir.mode & 0o7777, 0o2777);
    let sgid_child = match bridge
        .handle_op(
            &uid2000,
            UsrbioRequest::Mkdir {
                path: "/sgid_dir/sub".into(),
                mode: 0o755,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("uid2000 mkdir in sgid_dir")
    {
        UsrbioResponse::Attr(a) => a,
        other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(sgid_child.uid, 2000);
    assert_eq!(sgid_child.gid, 1000);
    assert_eq!(sgid_child.mode & 0o2000, 0o2000);

    // 3. UID 2000 is denied every unauthorized operation on UID 1000's 0o600 /secret.bin.
    for (label, req) in [
        (
            "open ro",
            UsrbioRequest::Open {
                path: "/secret.bin".into(),
                write: false,
                trunc: false,
            },
        ),
        (
            "open rw",
            UsrbioRequest::Open {
                path: "/secret.bin".into(),
                write: true,
                trunc: false,
            },
        ),
        (
            "open trunc",
            UsrbioRequest::Open {
                path: "/secret.bin".into(),
                write: false,
                trunc: true,
            },
        ),
        (
            "pread path",
            UsrbioRequest::PreadPath {
                path: "/secret.bin".into(),
                offset: 0,
                len: 10,
                dst: None,
            },
        ),
        (
            "pwrite path",
            UsrbioRequest::PwritePath {
                path: "/secret.bin".into(),
                offset: 0,
                data: make_dma_payload(b"pwn"),
            },
        ),
        (
            "read ranges path",
            UsrbioRequest::ReadRangesPath {
                items: vec![ReadRangeItem {
                    path: "/secret.bin".into(),
                    offset: 0,
                    len: 10,
                    dst_offset: 0,
                }],
                total_slab_bytes: 10,
                dst: None,
            },
        ),
        (
            "truncate",
            UsrbioRequest::Truncate {
                path: "/secret.bin".into(),
                new_size: 0,
            },
        ),
        (
            "unlink (sticky)",
            UsrbioRequest::Unlink {
                path: "/secret.bin".into(),
            },
        ),
        (
            "rename src (sticky)",
            UsrbioRequest::Rename {
                src: "/secret.bin".into(),
                dst: "/stolen.bin".into(),
            },
        ),
        (
            "link (protected hardlinks)",
            UsrbioRequest::Link {
                src: "/secret.bin".into(),
                dst: "/hardlink.bin".into(),
            },
        ),
    ] {
        let res = bridge
            .handle_op(&uid2000, req, ActivePeersTracker::new())
            .await;
        assert!(
            matches!(res, Err(ZulufsError::PermissionDenied(_))),
            "{label} must fail with PermissionDenied, got {res:?}"
        );
    }

    // Stat succeeds (parent is searchable), but ReadRangesInode (including 0-byte read!) MUST fail!
    let _ = bridge
        .handle_op(
            &uid2000,
            UsrbioRequest::Stat {
                path: "/secret.bin".into(),
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("stat on 0600 file inside searchable dir succeeds");
    for len in [10u32, 0u32] {
        let res = bridge
            .handle_op(
                &uid2000,
                UsrbioRequest::ReadRangesInode {
                    specs: vec![ReadRangeSpec {
                        inode_id: secret_attr.inode_id.as_raw(),
                        offset: 0,
                        len,
                        dst_offset: 0,
                    }],
                    total_slab_bytes: len as usize,
                    dst: None,
                },
                ActivePeersTracker::new(),
            )
            .await;
        assert!(
            matches!(res, Err(ZulufsError::PermissionDenied(_))),
            "Stat + ReadRangesInode (len={len}) must deny 0600 file, got {res:?}"
        );
    }

    // UID 2000 cannot overwrite UID 1000's /secret.bin via Rename or SealAndAtomicRename.
    let (h_tmp, _) = match bridge
        .handle_op(
            &uid2000,
            UsrbioRequest::Create {
                path: "/u2000.tmp".into(),
                mode: 0o644,
                expected_size: None,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("uid2000 create tmp")
    {
        UsrbioResponse::HandleAttr { handle_id, attr } => (handle_id, attr),
        other => panic!("unexpected: {other:?}"),
    };
    assert!(matches!(
        bridge
            .handle_op(
                &uid2000,
                UsrbioRequest::Rename {
                    src: "/u2000.tmp".into(),
                    dst: "/secret.bin".into(),
                },
                ActivePeersTracker::new(),
            )
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));
    assert!(matches!(
        bridge
            .handle_op(
                &uid2000,
                UsrbioRequest::SealAndAtomicRename {
                    handle_id: h_tmp,
                    tmp_path: "/u2000.tmp".into(),
                    dst_path: "/secret.bin".into(),
                },
                ActivePeersTracker::new(),
            )
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));
    // Handle must remain usable (not lost) after rejected SealAndAtomicRename!
    bridge
        .handle_op(
            &uid2000,
            UsrbioRequest::SealAndAtomicRename {
                handle_id: h_tmp,
                tmp_path: "/u2000.tmp".into(),
                dst_path: "/u2000.final".into(),
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("seal to own path succeeds after rejected overwrite");

    // 4. Directory traversal (+x) and sticky rmdir checks on 0o700 /private_dir.
    let _priv_dir = bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Mkdir {
                path: "/private_dir".into(),
                mode: 0o700,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("mkdir private_dir");
    let (hp, _) = match bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Create {
                path: "/private_dir/file.txt".into(),
                mode: 0o644,
                expected_size: None,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("create private file")
    {
        UsrbioResponse::HandleAttr { handle_id, attr } => (handle_id, attr),
        other => panic!("unexpected: {other:?}"),
    };
    bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Close { handle_id: hp },
            ActivePeersTracker::new(),
        )
        .await
        .expect("close");
    bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Symlink {
                target: "file.txt".into(),
                link_path: "/private_dir/slink".into(),
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("symlink in private_dir");
    for req in [
        UsrbioRequest::Stat {
            path: "/private_dir/file.txt".into(),
        },
        UsrbioRequest::PreadPath {
            path: "/private_dir/file.txt".into(),
            offset: 0,
            len: 4,
            dst: None,
        },
        UsrbioRequest::Open {
            path: "/private_dir/file.txt".into(),
            write: false,
            trunc: false,
        },
        UsrbioRequest::Readlink {
            path: "/private_dir/slink".into(),
        },
        UsrbioRequest::Create {
            path: "/private_dir/x".into(),
            mode: 0o644,
            expected_size: None,
        },
        UsrbioRequest::Unlink {
            path: "/private_dir/file.txt".into(),
        },
        UsrbioRequest::Rmdir {
            path: "/private_dir".into(),
        },
    ] {
        assert!(
            matches!(
                bridge
                    .handle_op(&uid2000, req, ActivePeersTracker::new())
                    .await,
                Err(ZulufsError::PermissionDenied(_))
            ),
            "UID 2000 must be denied traversing or deleting /private_dir"
        );
    }
    // Unbound primary-socket session cannot bypass 0o700 via HandshakeReq.mount_subpath.
    let unbound_bypass = SessionIsolationCtx {
        session_id: 2099,
        client_pid: 2099,
        peer_uid: 2000,
        peer_gid: 2000,
        supplementary_gids: Vec::new(),
        mount_subpath: "/pvc_shared/private_dir".into(),
        kv_namespace_id: KvNamespaceId(1),
        readonly: false,
        bound_scope: false,
    };
    assert!(matches!(
        bridge
            .handle_op(
                &unbound_bypass,
                UsrbioRequest::Stat {
                    path: "/file.txt".into()
                },
                ActivePeersTracker::new(),
            )
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));

    // 5. Read-only parent directory (0o755 owned by UID 1000).
    let _ro_dir = bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Mkdir {
                path: "/shared_ro".into(),
                mode: 0o755,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("mkdir shared_ro");
    let (hro, _) = match bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Create {
                path: "/shared_ro/data.txt".into(),
                mode: 0o644,
                expected_size: None,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("create shared_ro/data.txt")
    {
        UsrbioResponse::HandleAttr { handle_id, attr } => (handle_id, attr),
        other => panic!("unexpected: {other:?}"),
    };
    bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::PwriteHandle {
                handle_id: hro,
                offset: 0,
                data: make_dma_payload(b"readable"),
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("write data.txt");
    bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Close { handle_id: hro },
            ActivePeersTracker::new(),
        )
        .await
        .expect("close");
    match bridge
        .handle_op(
            &uid2000,
            UsrbioRequest::PreadPath {
                path: "/shared_ro/data.txt".into(),
                offset: 0,
                len: 8,
                dst: None,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("uid2000 read shared_ro/data.txt")
    {
        UsrbioResponse::Bytes(b) => assert_eq!(&b, b"readable"),
        other => panic!("unexpected: {other:?}"),
    }
    for req in [
        UsrbioRequest::Create {
            path: "/shared_ro/new".into(),
            mode: 0o644,
            expected_size: None,
        },
        UsrbioRequest::Mkdir {
            path: "/shared_ro/dir".into(),
            mode: 0o755,
        },
        UsrbioRequest::Symlink {
            target: "data.txt".into(),
            link_path: "/shared_ro/sym".into(),
        },
        UsrbioRequest::PwritePath {
            path: "/shared_ro/new_pw".into(),
            offset: 0,
            data: make_dma_payload(b"x"),
        },
    ] {
        assert!(matches!(
            bridge
                .handle_op(&uid2000, req, ActivePeersTracker::new())
                .await,
            Err(ZulufsError::PermissionDenied(_))
        ));
    }

    // 6. Supplementary group (fsGroup=3000) allows reading 0o640 file owned by 1000:3000, denies write.
    let (hgrp, grp_attr) = match bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Create {
                path: "/group_only.bin".into(),
                mode: 0o640,
                expected_size: None,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("create group_only")
    {
        UsrbioResponse::HandleAttr { handle_id, attr } => (handle_id, attr),
        other => panic!("unexpected: {other:?}"),
    };
    bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::PwriteHandle {
                handle_id: hgrp,
                offset: 0,
                data: make_dma_payload(b"fsgrp"),
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("write group_only");
    bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Close { handle_id: hgrp },
            ActivePeersTracker::new(),
        )
        .await
        .expect("close");
    let _ = client
        .setattr(SetattrReq {
            inode_id: grp_attr.inode_id,
            mode: None,
            uid: None,
            gid: Some(3000),
            atime_ns: None,
            mtime_ns: None,
            size: None,
        })
        .await
        .expect("chgrp 3000");
    assert!(matches!(
        bridge
            .handle_op(
                &uid2000,
                UsrbioRequest::PreadPath {
                    path: "/group_only.bin".into(),
                    offset: 0,
                    len: 5,
                    dst: None,
                },
                ActivePeersTracker::new(),
            )
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));
    match bridge
        .handle_op(
            &uid2000_fsgroup,
            UsrbioRequest::PreadPath {
                path: "/group_only.bin".into(),
                offset: 0,
                len: 5,
                dst: None,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("fsGroup read")
    {
        UsrbioResponse::Bytes(b) => assert_eq!(&b, b"fsgrp"),
        other => panic!("unexpected: {other:?}"),
    }
    assert!(matches!(
        bridge
            .handle_op(
                &uid2000_fsgroup,
                UsrbioRequest::PwritePath {
                    path: "/group_only.bin".into(),
                    offset: 0,
                    data: make_dma_payload(b"no"),
                },
                ActivePeersTracker::new(),
            )
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));

    // 7. POSIX non-fallthrough class precedence: owner UID 1000 denied reading 0o044 owned by 1000:2000.
    let (hprec, prec_attr) = match bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Create {
                path: "/no_owner_read.bin".into(),
                mode: 0o044,
                expected_size: None,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("create 0o044")
    {
        UsrbioResponse::HandleAttr { handle_id, attr } => (handle_id, attr),
        other => panic!("unexpected: {other:?}"),
    };
    bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Close { handle_id: hprec },
            ActivePeersTracker::new(),
        )
        .await
        .expect("close");
    let _ = client
        .setattr(SetattrReq {
            inode_id: prec_attr.inode_id,
            mode: None,
            uid: None,
            gid: Some(2000),
            atime_ns: None,
            mtime_ns: None,
            size: None,
        })
        .await
        .expect("chgrp 2000");
    assert!(matches!(
        bridge
            .handle_op(
                &uid1000,
                UsrbioRequest::PreadPath {
                    path: "/no_owner_read.bin".into(),
                    offset: 0,
                    len: 1,
                    dst: None,
                },
                ActivePeersTracker::new(),
            )
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));

    // 8. Write-only 0o222 file allows Open(write=true)+PwriteHandle, denies PreadHandle.
    let (hwo_seed, _) = match bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Create {
                path: "/write_only.bin".into(),
                mode: 0o222,
                expected_size: None,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("create 0o222")
    {
        UsrbioResponse::HandleAttr { handle_id, attr } => (handle_id, attr),
        other => panic!("unexpected: {other:?}"),
    };
    bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Close {
                handle_id: hwo_seed,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("close");
    let (hwo, _) = match bridge
        .handle_op(
            &uid2000,
            UsrbioRequest::Open {
                path: "/write_only.bin".into(),
                write: true,
                trunc: false,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("open 0o222 for write")
    {
        UsrbioResponse::HandleAttr { handle_id, attr } => (handle_id, attr),
        other => panic!("unexpected: {other:?}"),
    };
    bridge
        .handle_op(
            &uid2000,
            UsrbioRequest::PwriteHandle {
                handle_id: hwo,
                offset: 0,
                data: make_dma_payload(b"blind"),
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("pwrite write-only handle");
    assert!(matches!(
        bridge
            .handle_op(
                &uid2000,
                UsrbioRequest::PreadHandle {
                    handle_id: hwo,
                    offset: 0,
                    len: 5,
                    dst: None,
                },
                ActivePeersTracker::new(),
            )
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));
    bridge
        .handle_op(
            &uid2000,
            UsrbioRequest::Close { handle_id: hwo },
            ActivePeersTracker::new(),
        )
        .await
        .expect("close hwo");

    // 9. Post-chmod revocation immediately denies ReadRangesInode and PreadPath for UID 2000.
    let (hrev, rev_attr) = match bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Create {
                path: "/revoke.bin".into(),
                mode: 0o644,
                expected_size: None,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("create revoke.bin")
    {
        UsrbioResponse::HandleAttr { handle_id, attr } => (handle_id, attr),
        other => panic!("unexpected: {other:?}"),
    };
    bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::PwriteHandle {
                handle_id: hrev,
                offset: 0,
                data: make_dma_payload(b"temp"),
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("write revoke");
    bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Close { handle_id: hrev },
            ActivePeersTracker::new(),
        )
        .await
        .expect("close revoke");
    let _ = bridge
        .handle_op(
            &uid2000,
            UsrbioRequest::PreadPath {
                path: "/revoke.bin".into(),
                offset: 0,
                len: 4,
                dst: None,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("uid2000 reads revoke.bin before chmod");
    let _ = client
        .setattr(SetattrReq {
            inode_id: rev_attr.inode_id,
            mode: Some(0o600),
            uid: None,
            gid: None,
            atime_ns: None,
            mtime_ns: None,
            size: None,
        })
        .await
        .expect("chmod 0o600");
    assert!(matches!(
        bridge
            .handle_op(
                &uid2000,
                UsrbioRequest::PreadPath {
                    path: "/revoke.bin".into(),
                    offset: 0,
                    len: 4,
                    dst: None,
                },
                ActivePeersTracker::new(),
            )
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));
    assert!(matches!(
        bridge
            .handle_op(
                &uid2000,
                UsrbioRequest::ReadRangesInode {
                    specs: vec![ReadRangeSpec {
                        inode_id: rev_attr.inode_id.as_raw(),
                        offset: 0,
                        len: 4,
                        dst_offset: 0,
                    }],
                    total_slab_bytes: 4,
                    dst: None,
                },
                ActivePeersTracker::new(),
            )
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));

    // 10. Owner (UID 1000) and root (UID 0) succeed reading /secret.bin.
    for (label, ctx) in [("owner", &uid1000), ("root", &uid0)] {
        match bridge
            .handle_op(
                ctx,
                UsrbioRequest::PreadPath {
                    path: "/secret.bin".into(),
                    offset: 0,
                    len: 10,
                    dst: None,
                },
                ActivePeersTracker::new(),
            )
            .await
            .expect(label)
        {
            UsrbioResponse::Bytes(b) => assert_eq!(&b, b"top-secret"),
            other => panic!("unexpected: {other:?}"),
        }
    }

    // 11. B1: SealAndAtomicRename enforces handle->tmp_path inode binding, writable handle,
    //     regular-file target, and Meta-side writer-handle membership (even in non-sticky 0o777 dir).
    let non_sticky_dir = match bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Mkdir {
                path: "/non_sticky".into(),
                mode: 0o777,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("mkdir non_sticky")
    {
        UsrbioResponse::Attr(a) => a,
        other => panic!("unexpected: {other:?}"),
    };
    let (h_vic, vic_attr) = match bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Create {
                path: "/non_sticky/victim.bin".into(),
                mode: 0o600,
                expected_size: None,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("create victim")
    {
        UsrbioResponse::HandleAttr { handle_id, attr } => (handle_id, attr),
        other => panic!("unexpected: {other:?}"),
    };
    bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::PwriteHandle {
                handle_id: h_vic,
                offset: 0,
                data: make_dma_payload(b"alive"),
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("write victim");
    bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Close { handle_id: h_vic },
            ActivePeersTracker::new(),
        )
        .await
        .expect("close victim");

    let (h_att, _) = match bridge
        .handle_op(
            &uid2000,
            UsrbioRequest::Create {
                path: "/non_sticky/attacker.tmp".into(),
                mode: 0o644,
                expected_size: None,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("create attacker")
    {
        UsrbioResponse::HandleAttr { handle_id, attr } => (handle_id, attr),
        other => panic!("unexpected: {other:?}"),
    };
    bridge
        .handle_op(
            &uid2000,
            UsrbioRequest::PwriteHandle {
                handle_id: h_att,
                offset: 0,
                data: make_dma_payload(b"01234567890123456789"),
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("write attacker");

    // Cross-inode SealAndAtomicRename MUST fail with InvalidArgument and leave victim untouched.
    assert!(matches!(
        bridge
            .handle_op(
                &uid2000,
                UsrbioRequest::SealAndAtomicRename {
                    handle_id: h_att,
                    tmp_path: "/non_sticky/victim.bin".into(),
                    dst_path: "/non_sticky/stolen.bin".into(),
                },
                ActivePeersTracker::new(),
            )
            .await,
        Err(ZulufsError::InvalidArgument(_))
    ));
    let vic_after = client
        .getattr(vic_attr.inode_id)
        .await
        .expect("vic getattr");
    assert_eq!(vic_after.attr.size, 5, "victim size must remain unchanged");
    assert!(
        client
            .lookup(non_sticky_dir.inode_id, "victim.bin")
            .await
            .is_ok(),
        "victim dentry must remain untouched"
    );
    // Attacker's handle must remain open and usable for its own file after rejection.
    bridge
        .handle_op(
            &uid2000,
            UsrbioRequest::SealAndAtomicRename {
                handle_id: h_att,
                tmp_path: "/non_sticky/attacker.tmp".into(),
                dst_path: "/non_sticky/attacker.final".into(),
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("own seal succeeds");

    // Read-only handle passed to SealAndAtomicRename MUST fail with PermissionDenied.
    let (h_vic_ro, _) = match bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Open {
                path: "/non_sticky/victim.bin".into(),
                write: false,
                trunc: false,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("open victim ro")
    {
        UsrbioResponse::HandleAttr { handle_id, attr } => (handle_id, attr),
        other => panic!("unexpected: {other:?}"),
    };
    assert!(matches!(
        bridge
            .handle_op(
                &uid1000,
                UsrbioRequest::SealAndAtomicRename {
                    handle_id: h_vic_ro,
                    tmp_path: "/non_sticky/victim.bin".into(),
                    dst_path: "/non_sticky/victim_moved.bin".into(),
                },
                ActivePeersTracker::new(),
            )
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));
    bridge
        .handle_op(
            &uid1000,
            UsrbioRequest::Close {
                handle_id: h_vic_ro,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("ro handle remains open after rejected seal");

    // Non-regular targets (symlink, directory) rejected by SealAndAtomicRename.
    assert!(matches!(
        bridge
            .handle_op(
                &uid2000,
                UsrbioRequest::SealAndAtomicRename {
                    handle_id: 999,
                    tmp_path: "/sym.txt".into(),
                    dst_path: "/sym_dst.txt".into(),
                },
                ActivePeersTracker::new(),
            )
            .await,
        Err(ZulufsError::InvalidArgument(_))
    ));
    assert!(matches!(
        bridge
            .handle_op(
                &uid2000,
                UsrbioRequest::SealAndAtomicRename {
                    handle_id: 999,
                    tmp_path: "/shared_ro".into(),
                    dst_path: "/shared_moved".into(),
                },
                ActivePeersTracker::new(),
            )
            .await,
        Err(ZulufsError::IsADirectory(_))
    ));

    // Direct Meta SealAndAtomicRename with unopened/forged handle_id MUST fail with StaleHandle.
    let meta_seal_res = meta
        .namespace()
        .seal_and_atomic_rename(zulufs_common::SealAndAtomicRenameReq {
            session_id: client.session_id(),
            handle_id: 999_999,
            tmp_parent: non_sticky_dir.inode_id,
            tmp_name: "victim.bin".into(),
            dst_parent: non_sticky_dir.inode_id,
            dst_name: "forged.bin".into(),
            final_size: 4096,
            observed_truncate_seq: vic_after.attr.truncate_seq,
        })
        .await;
    assert!(
        matches!(meta_seal_res, Err(ZulufsError::StaleHandle(_))),
        "forged handle_id on Meta SealAndAtomicRename must fail with StaleHandle, got {meta_seal_res:?}"
    );
    assert_eq!(
        client
            .getattr(vic_attr.inode_id)
            .await
            .expect("vic getattr 2")
            .attr
            .size,
        5
    );

    // N11: ReadRangesInode on a symlink inode returns InvalidArgument.
    assert!(matches!(
        bridge
            .handle_op(
                &uid1000,
                UsrbioRequest::ReadRangesInode {
                    specs: vec![ReadRangeSpec {
                        inode_id: sym_attr.inode_id.as_raw(),
                        offset: 0,
                        len: 4,
                        dst_offset: 0,
                    }],
                    total_slab_bytes: 4,
                    dst: None,
                },
                ActivePeersTracker::new(),
            )
            .await,
        Err(ZulufsError::InvalidArgument(_))
    ));

    client.shutdown();
    srv.shutdown();
    meta.shutdown().await;
}

#[tokio::test]
async fn usrbio_chunk_kv_put_with_ttl_enforces_mount_daemon_ceiling_and_lazy_expiry() {
    let tmp = TempDir::new().expect("tmp");
    let meta_kv = Arc::new(MemoryEngine::new());
    let mcfg = MetaServerConfig {
        placement: PlacementConfig {
            replication_factor: 1,
            target_grace_ms: 60_000,
            ..PlacementConfig::default()
        },
        ..Default::default()
    };
    let meta = MetaServer::start(mcfg, meta_kv).await.expect("meta start");
    let mut members = BTreeMap::new();
    members.insert(1, meta.endpoint().clone());
    meta.initialize_cluster(members).await.expect("init meta");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    meta.namespace().bootstrap_root().await.expect("root");

    let mut tcfg = StorageTargetConfig::miniaturized_for_test(tmp.path().join("t1"));
    tcfg.target_id = TargetId(1);
    tcfg.direct_io = false;
    let driver = IoDriver::with_default_portable().expect("driver");
    let target = Arc::new(
        StorageTarget::open_with_kv(tcfg, Arc::new(MemoryEngine::new()), driver)
            .await
            .expect("open target"),
    );
    let srv = StorageRpcServer::start_with_dram_ring(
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
    .expect("storage start");

    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect");
    let _ = client
        .router()
        .refresh_chain_table()
        .await
        .expect("refresh");

    // Mount Daemon enforces a strict 600 ms max TTL ceiling on USRBIO ChunkKvPut!
    let bridge = UsrbioClientBridge::new(
        Arc::clone(&client),
        zulufs_fuse::UsrbioBridgeConfig {
            chunk_kv_max_ttl_ms: 600,
            ..zulufs_fuse::UsrbioBridgeConfig::default()
        },
    );
    let sock = tmp.path().join("usrbio_ttl.sock");
    let mut dcfg = UsrbioDaemonConfig::new(sock.clone());
    dcfg.shm_dir = tmp.path().join("shm");
    let daemon = UsrbioDaemon::start(dcfg, bridge, Arc::clone(client.router().transport()))
        .await
        .expect("start usrbio daemon");

    tokio::task::spawn_blocking(move || {
        let mut ccfg = UsrbioClientConfig::new(sock);
        ccfg.kv_namespace_id = 77;
        let ucli = UsrbioClient::connect(ccfg).expect("connect usrbio");

        let payload = vec![0x42u8; 40_960];
        let mut dst = vec![0u8; 40_960];

        // 1. ttl_ms == Some(0) is rejected cleanly.
        // SAFETY: `payload` is readable for `payload.len()` bytes.
        let bad = unsafe {
            ucli.chunk_kv_put_raw_with_ttl(
                0x5555,
                0x9999,
                payload.as_ptr(),
                payload.len(),
                1,
                Some(0),
            )
        };
        assert!(bad.is_err());

        // 2. Requesting 60_000 ms is clamped to Mount Daemon's 600 ms ceiling!
        // SAFETY: `payload` is readable for `payload.len()` bytes.
        let written = unsafe {
            ucli.chunk_kv_put_raw_with_ttl(
                0x5555,
                0x1111,
                payload.as_ptr(),
                payload.len(),
                1,
                Some(60_000),
            )
            .expect("put with ttl")
        };
        assert_eq!(written, 1);

        // Immediate read hits!
        // SAFETY: `dst` is writable for `dst.len()` bytes.
        let hit = unsafe {
            ucli.chunk_kv_get_into_raw(0x5555, 0x1111, dst.as_mut_ptr(), dst.len(), 1)
                .expect("get before ttl")
        };
        assert_eq!(hit, Some(payload.len()));
        assert_eq!(dst, payload);

        // After 700 ms (> 600 ms ceiling) -> clean CacheMiss (`None`)!
        std::thread::sleep(Duration::from_millis(700));
        // SAFETY: `dst` is writable for `dst.len()` bytes.
        let miss = unsafe {
            ucli.chunk_kv_get_into_raw(0x5555, 0x1111, dst.as_mut_ptr(), dst.len(), 1)
                .expect("get after ttl")
        };
        assert_eq!(miss, None);

        ucli.close_session();
    })
    .await
    .expect("blocking join");

    daemon.shutdown().await;
    client.shutdown();
    srv.shutdown();
    meta.shutdown().await;
}

/// Regression test for `[P2-R2-1]`: `UsrbioClient::chunk_kv_batch_get_into_raw` must skip
/// oversized items cleanly (`None`) without aborting the batch on both heterogeneous `dsts`
/// and `dst_len == slab_size` (direct single-item fallback) paths.
#[tokio::test]
async fn usrbio_chunk_kv_batch_get_skips_oversized_items_for_slab_sized_and_heterogeneous_dsts() {
    let tmp = TempDir::new().expect("tmp");
    let meta_kv = Arc::new(MemoryEngine::new());
    let mcfg = MetaServerConfig {
        placement: PlacementConfig {
            replication_factor: 1,
            target_grace_ms: 60_000,
            ..PlacementConfig::default()
        },
        ..Default::default()
    };
    let meta = MetaServer::start(mcfg, meta_kv).await.expect("meta start");
    let mut members = BTreeMap::new();
    members.insert(1, meta.endpoint().clone());
    meta.initialize_cluster(members).await.expect("init meta");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    meta.namespace().bootstrap_root().await.expect("root");

    let mut tcfg = StorageTargetConfig::miniaturized_for_test(tmp.path().join("t_batch"));
    tcfg.target_id = TargetId(1);
    tcfg.direct_io = false;
    let driver = IoDriver::with_default_portable().expect("driver");
    let target = Arc::new(
        StorageTarget::open_with_kv(tcfg, Arc::new(MemoryEngine::new()), driver)
            .await
            .expect("open target"),
    );
    let srv = StorageRpcServer::start_with_dram_ring(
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
    .expect("storage start");

    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect");
    let _ = client
        .router()
        .refresh_chain_table()
        .await
        .expect("refresh");

    let bridge = UsrbioClientBridge::new(
        Arc::clone(&client),
        zulufs_fuse::UsrbioBridgeConfig::default(),
    );
    let sock = tmp.path().join("usrbio_batch_skip.sock");
    let mut dcfg = UsrbioDaemonConfig::new(sock.clone());
    dcfg.shm_dir = tmp.path().join("shm_batch");
    dcfg.max_slab_size = 64 * 1024;
    let daemon = UsrbioDaemon::start(dcfg, bridge, Arc::clone(client.router().transport()))
        .await
        .expect("start usrbio daemon");

    // Pre-populate a 128 KiB (> 64 KiB slab_size) item via ChunkKvClient under namespace 78.
    let salt = 0x7777u64;
    let ph_small = 0x1001u128;
    let ph_med = 0x1002u128;
    let ph_huge = 0x1003u128;
    let v_small = vec![0xAAu8; 8 * 1024];
    let v_med = vec![0xBBu8; 24 * 1024];
    let v_huge = vec![0xCCu8; 128 * 1024];
    client
        .chunk_kv()
        .put_chunk(
            zulufs_common::ChunkKvKey::new(
                zulufs_common::KvNamespaceId(78),
                zulufs_common::ModelLayoutSalt(salt),
                ph_huge,
            ),
            &v_huge,
            1,
        )
        .await
        .expect("put 128KiB");

    let v_small_exp = v_small.clone();
    let v_med_exp = v_med.clone();
    tokio::task::spawn_blocking(move || {
        let mut ccfg = UsrbioClientConfig::new(sock);
        ccfg.kv_namespace_id = 78;
        ccfg.ring_config.slab_size = 64 * 1024;
        let ucli = UsrbioClient::connect(ccfg).expect("connect usrbio");
        let slab_size = ucli.slab_size() as usize;
        assert_eq!(slab_size, 64 * 1024);

        // SAFETY: `v_small` and `v_med` are readable for their lengths.
        unsafe {
            assert_eq!(
                ucli.chunk_kv_put_raw(salt, ph_small, v_small.as_ptr(), v_small.len(), 1)
                    .unwrap(),
                1
            );
            assert_eq!(
                ucli.chunk_kv_put_raw(salt, ph_med, v_med.as_ptr(), v_med.len(), 1)
                    .unwrap(),
                1
            );
        }

        // Case 1: Heterogeneous `dsts` inside one packed batch (`4 KiB`, `32 KiB`, `16 KiB`).
        // `ph_med` (24 KiB) exceeds `dst_0` (4 KiB) -> skipped as `None`, while items 1 & 2 succeed!
        let mut dst0 = vec![0u8; 4 * 1024];
        let mut dst1 = vec![0u8; 32 * 1024];
        let mut dst2 = vec![0u8; 16 * 1024];
        // SAFETY: all dst buffers are writable for their stated lengths.
        let hetero = unsafe {
            ucli.chunk_kv_batch_get_into_raw(
                salt,
                &[ph_med, ph_med, ph_small],
                &[
                    (dst0.as_mut_ptr(), dst0.len()),
                    (dst1.as_mut_ptr(), dst1.len()),
                    (dst2.as_mut_ptr(), dst2.len()),
                ],
                1,
            )
            .expect("heterogeneous batch must skip oversized item cleanly")
        };
        assert_eq!(
            hetero,
            vec![None, Some(v_med_exp.len()), Some(v_small_exp.len())]
        );
        assert_eq!(&dst1[..v_med_exp.len()], v_med_exp.as_slice());
        assert_eq!(&dst2[..v_small_exp.len()], v_small_exp.as_slice());

        // Case 2: `dst_len == slab_size` triggers direct `chunk_kv_get_into_raw` fallback for
        // `ph_huge` (128 KiB > 64 KiB slab_size); must skip as `None` without aborting `ph_small`!
        let mut dst_slab = vec![0u8; slab_size];
        let mut dst_ok = vec![0u8; 16 * 1024];
        // SAFETY: all dst buffers are writable for their stated lengths.
        let slab_res = unsafe {
            ucli.chunk_kv_batch_get_into_raw(
                salt,
                &[ph_huge, ph_small],
                &[
                    (dst_slab.as_mut_ptr(), dst_slab.len()),
                    (dst_ok.as_mut_ptr(), dst_ok.len()),
                ],
                1,
            )
            .expect("slab-sized direct fallback must skip oversized item cleanly")
        };
        assert_eq!(slab_res, vec![None, Some(v_small_exp.len())]);
        assert_eq!(&dst_ok[..v_small_exp.len()], v_small_exp.as_slice());

        // Case 3: 1025 small (32 B) items fit inside a single 64 KiB slab by byte size
        // (`4 + 1025 * 37 = 37,929 <= 65,536`), so `chunk_kv_batch_get_into_raw` must split at
        // `MAX_USRBIO_CHUNK_KV_BATCH_ITEMS` (1024) rather than failing the whole batch.
        let ph_tiny = 0x1004u128;
        let v_tiny = vec![0xDDu8; 32];
        // SAFETY: `v_tiny` is readable for 32 bytes.
        unsafe {
            assert_eq!(
                ucli.chunk_kv_put_raw(salt, ph_tiny, v_tiny.as_ptr(), v_tiny.len(), 1)
                    .unwrap(),
                1
            );
        }
        let many_count = 1025usize;
        let many_keys = vec![ph_tiny; many_count];
        let mut many_bufs: Vec<Vec<u8>> = (0..many_count).map(|_| vec![0u8; 32]).collect();
        let many_dsts: Vec<(*mut u8, usize)> = many_bufs
            .iter_mut()
            .map(|b| (b.as_mut_ptr(), b.len()))
            .collect();
        // SAFETY: all 1025 buffers are distinct and writable for 32 bytes.
        let many_res = unsafe {
            ucli.chunk_kv_batch_get_into_raw(salt, &many_keys, &many_dsts, 1)
                .expect("1025-item batch must split at MAX_USRBIO_CHUNK_KV_BATCH_ITEMS")
        };
        assert_eq!(many_res.len(), many_count);
        for (i, res) in many_res.into_iter().enumerate() {
            assert_eq!(res, Some(32), "item {i} must hit");
            assert_eq!(many_bufs[i], v_tiny, "item {i} bytes mismatch");
        }

        ucli.close_session();
    })
    .await
    .expect("blocking join");

    daemon.shutdown().await;
    client.shutdown();
    srv.shutdown();
    meta.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn atomic_sticky_bit_guards_reject_toctou_races_for_rename_unlink_rmdir_and_seal() {
    use zulufs_client::{MutationOrigin, ZulufsClient, ZulufsClientConfig};
    use zulufs_common::{ExpectedDentry, InodeId, KvNamespaceId, ZulufsError};
    use zulufs_fuse::{UsrbioBridgeConfig, UsrbioClientBridge};
    use zulufs_meta::{MetaServer, MetaServerConfig, PlacementConfig};
    use zulufs_usrbio::{
        ActivePeersTracker, SessionIsolationCtx, UsrbioBackend, UsrbioRequest, UsrbioResponse,
    };

    let tmp = TempDir::new().expect("tmp");
    let meta_kv = Arc::new(MemoryEngine::new());
    let mcfg = MetaServerConfig {
        placement: PlacementConfig {
            replication_factor: 1,
            target_grace_ms: 60_000,
            ..PlacementConfig::default()
        },
        ..Default::default()
    };
    let meta = MetaServer::start(mcfg, meta_kv).await.expect("meta start");
    let mut members = BTreeMap::new();
    members.insert(1, meta.endpoint().clone());
    meta.initialize_cluster(members).await.expect("init meta");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    meta.namespace().bootstrap_root().await.expect("root");

    let mut tcfg = StorageTargetConfig::miniaturized_for_test(tmp.path().join("t1"));
    tcfg.target_id = TargetId(1);
    tcfg.direct_io = false;
    let driver = IoDriver::with_default_portable().expect("driver");
    let target = Arc::new(
        StorageTarget::open_with_kv(tcfg, Arc::new(MemoryEngine::new()), driver)
            .await
            .expect("open target"),
    );
    let srv = StorageRpcServer::start_with_dram_ring(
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
    .expect("storage start");

    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect");
    let _ = client
        .router()
        .refresh_chain_table()
        .await
        .expect("refresh");

    // Root-owned sticky directory `0o1777`.
    let sticky = client
        .mkdir(InodeId::ROOT, "pvc_sticky", 0o1777)
        .await
        .expect("mkdir pvc_sticky")
        .inode_id;

    // 1. Rename TOCTOU: UID 2000 observed `target` as Absent, then UID 1000 created `target`.
    let (src_fh, attacker_src_attr) = client
        .create_as(
            sticky,
            "src_2000",
            0o644,
            2000,
            2000,
            None,
            MutationOrigin::Usrbio,
        )
        .await
        .expect("create src_2000");
    let attacker_src = attacker_src_attr.inode_id;
    client
        .close_with_origin(&src_fh, MutationOrigin::Usrbio)
        .await
        .expect("close src_2000");
    let (victim_fh, victim_dst_attr) = client
        .create_as(
            sticky,
            "target",
            0o644,
            1000,
            1000,
            None,
            MutationOrigin::Usrbio,
        )
        .await
        .expect("create victim target");
    let victim_dst = victim_dst_attr.inode_id;
    client
        .close_with_origin(&victim_fh, MutationOrigin::Usrbio)
        .await
        .expect("close victim target");
    let rename_err = client
        .rename_checked_with_origin(
            sticky,
            "src_2000",
            sticky,
            "target",
            2000,
            attacker_src,
            ExpectedDentry::Absent,
            MutationOrigin::Usrbio,
        )
        .await
        .expect_err("sticky rename TOCTOU must be denied");
    assert!(
        matches!(rename_err, ZulufsError::PermissionDenied(_)),
        "expected PermissionDenied for sticky rename TOCTOU, got {rename_err:?}"
    );
    assert_eq!(
        client.lookup(sticky, "target").await.unwrap().inode_id,
        victim_dst
    );
    assert_eq!(
        client.lookup(sticky, "src_2000").await.unwrap().inode_id,
        attacker_src
    );

    // 2. SealAndAtomicRename TOCTOU: UID 2000 keeps writer handle open on failed seal!
    let (tmp_fh, tmp_attr) = client
        .create_as(
            sticky,
            "tmp_2000",
            0o644,
            2000,
            2000,
            None,
            MutationOrigin::Usrbio,
        )
        .await
        .expect("create tmp_2000");
    let seal_err = client
        .seal_and_atomic_rename_checked_with_origin(
            &tmp_fh,
            sticky,
            "tmp_2000",
            sticky,
            "target",
            2000,
            tmp_attr.inode_id,
            ExpectedDentry::Absent,
            MutationOrigin::Usrbio,
        )
        .await
        .expect_err("sticky seal TOCTOU must be denied");
    assert!(
        matches!(seal_err, ZulufsError::PermissionDenied(_)),
        "expected PermissionDenied for sticky seal TOCTOU, got {seal_err:?}"
    );
    assert_eq!(
        client.lookup(sticky, "target").await.unwrap().inode_id,
        victim_dst
    );
    // Writer handle remains open and usable after atomic FSM rejection.
    assert_eq!(
        client
            .getattr(tmp_attr.inode_id)
            .await
            .unwrap()
            .writer_count,
        1
    );
    let sealed_ok = client
        .seal_and_atomic_rename_checked_with_origin(
            &tmp_fh,
            sticky,
            "tmp_2000",
            sticky,
            "sealed_2000",
            2000,
            tmp_attr.inode_id,
            ExpectedDentry::Absent,
            MutationOrigin::Usrbio,
        )
        .await
        .expect("seal to uncontested dst succeeds with still-open handle");
    assert_eq!(sealed_ok.inode_id, tmp_attr.inode_id);

    // 3. Unlink TOCTOU: UID 2000 passes stale inode after UID 1000 replaces name.
    let stale_file_ino = InodeId::new(zulufs_common::HomeShardId(0), 999_999).expect("stale inode");
    let unlink_err = client
        .unlink_checked_with_origin(
            sticky,
            "target",
            2000,
            stale_file_ino,
            MutationOrigin::Usrbio,
        )
        .await
        .expect_err("sticky unlink TOCTOU must be denied");
    assert!(
        matches!(unlink_err, ZulufsError::PermissionDenied(_)),
        "expected PermissionDenied for sticky unlink TOCTOU, got {unlink_err:?}"
    );
    assert_eq!(
        client.lookup(sticky, "target").await.unwrap().inode_id,
        victim_dst
    );
    let rename_stale_ino_err = client
        .rename_checked_with_origin(
            sticky,
            "src_2000",
            sticky,
            "target",
            2000,
            attacker_src,
            ExpectedDentry::Inode(stale_file_ino),
            MutationOrigin::Usrbio,
        )
        .await
        .expect_err("sticky rename with stale ExpectedDentry::Inode must be denied");
    assert!(
        matches!(rename_stale_ino_err, ZulufsError::PermissionDenied(_)),
        "expected PermissionDenied for sticky rename with stale ExpectedDentry::Inode, got {rename_stale_ino_err:?}"
    );
    assert_eq!(
        client.lookup(sticky, "target").await.unwrap().inode_id,
        victim_dst
    );

    // 4. Rmdir TOCTOU: UID 2000 passes stale inode after UID 1000 owns directory.
    let victim_dir = client
        .mkdir_as(
            sticky,
            "dir_victim",
            0o755,
            1000,
            1000,
            MutationOrigin::Usrbio,
        )
        .await
        .expect("mkdir dir_victim")
        .inode_id;
    let rmdir_err = client
        .rmdir_checked_with_origin(
            sticky,
            "dir_victim",
            2000,
            stale_file_ino,
            MutationOrigin::Usrbio,
        )
        .await
        .expect_err("sticky rmdir TOCTOU must be denied");
    assert!(
        matches!(rmdir_err, ZulufsError::PermissionDenied(_)),
        "expected PermissionDenied for sticky rmdir TOCTOU, got {rmdir_err:?}"
    );
    assert_eq!(
        client.lookup(sticky, "dir_victim").await.unwrap().inode_id,
        victim_dir
    );

    // 5. Benign same-UID stale ExpectedDentry::Absent returns DENTRY_GUARD_MISMATCH.
    let (own_fh, own_existing_attr) = client
        .create_as(
            sticky,
            "own_dst",
            0o644,
            2000,
            2000,
            None,
            MutationOrigin::Usrbio,
        )
        .await
        .expect("create own_dst");
    let own_existing = own_existing_attr.inode_id;
    client
        .close_with_origin(&own_fh, MutationOrigin::Usrbio)
        .await
        .expect("close own_dst");
    let mismatch_err = client
        .rename_checked_with_origin(
            sticky,
            "src_2000",
            sticky,
            "own_dst",
            2000,
            attacker_src,
            ExpectedDentry::Absent,
            MutationOrigin::Usrbio,
        )
        .await
        .expect_err("stale ExpectedDentry::Absent for same UID must return mismatch");
    assert!(
        matches!(&mismatch_err, ZulufsError::LockConflict(m) if m.starts_with("DENTRY_GUARD_MISMATCH:")),
        "expected DENTRY_GUARD_MISMATCH, got {mismatch_err:?}"
    );
    assert_eq!(
        client.lookup(sticky, "own_dst").await.unwrap().inode_id,
        own_existing
    );

    // 6. End-to-end happy paths via UsrbioClientBridge (Rename, SealAndAtomicRename, Unlink, Rmdir).
    let bridge: Arc<dyn UsrbioBackend> =
        UsrbioClientBridge::new(Arc::clone(&client), UsrbioBridgeConfig::default());
    let uid2000 = SessionIsolationCtx {
        session_id: 2020,
        client_pid: 2020,
        peer_uid: 2000,
        peer_gid: 2000,
        supplementary_gids: Vec::new(),
        mount_subpath: "/pvc_sticky".into(),
        kv_namespace_id: KvNamespaceId(1),
        readonly: false,
        bound_scope: true,
    };
    bridge
        .handle_op(
            &uid2000,
            UsrbioRequest::Rename {
                src: "/src_2000".into(),
                dst: "/own_dst".into(),
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("bridge rename succeeds");
    let (h_tmp, _) = match bridge
        .handle_op(
            &uid2000,
            UsrbioRequest::Create {
                path: "/bridge_tmp".into(),
                mode: 0o644,
                expected_size: None,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("bridge create tmp")
    {
        UsrbioResponse::HandleAttr { handle_id, attr } => (handle_id, attr),
        other => panic!("unexpected response: {other:?}"),
    };
    bridge
        .handle_op(
            &uid2000,
            UsrbioRequest::SealAndAtomicRename {
                handle_id: h_tmp,
                tmp_path: "/bridge_tmp".into(),
                dst_path: "/own_dst".into(),
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("bridge seal succeeds");
    bridge
        .handle_op(
            &uid2000,
            UsrbioRequest::Unlink {
                path: "/own_dst".into(),
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("bridge unlink succeeds");
    bridge
        .handle_op(
            &uid2000,
            UsrbioRequest::Mkdir {
                path: "/own_dir".into(),
                mode: 0o755,
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("bridge mkdir succeeds");
    bridge
        .handle_op(
            &uid2000,
            UsrbioRequest::Rmdir {
                path: "/own_dir".into(),
            },
            ActivePeersTracker::new(),
        )
        .await
        .expect("bridge rmdir succeeds");

    client.shutdown();
    srv.shutdown();
    meta.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bound_listener_rejects_oversized_and_deep_paths_without_starving_sibling() {
    let tmp = TempDir::new().expect("tmp");
    let meta_kv = Arc::new(MemoryEngine::new());
    let mcfg = MetaServerConfig {
        placement: PlacementConfig {
            replication_factor: 1,
            target_grace_ms: 60_000,
            ..PlacementConfig::default()
        },
        ..Default::default()
    };
    let meta = MetaServer::start(mcfg, meta_kv).await.expect("meta start");
    let mut members = BTreeMap::new();
    members.insert(1, meta.endpoint().clone());
    meta.initialize_cluster(members).await.expect("init meta");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    meta.namespace().bootstrap_root().await.expect("root");

    let mut tcfg = StorageTargetConfig::miniaturized_for_test(tmp.path().join("t_pathcap"));
    tcfg.target_id = TargetId(1);
    tcfg.direct_io = false;
    let driver = IoDriver::with_default_portable().expect("driver");
    let target = Arc::new(
        StorageTarget::open_with_kv(tcfg, Arc::new(MemoryEngine::new()), driver)
            .await
            .expect("open target"),
    );
    let srv = StorageRpcServer::start_with_dram_ring(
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
    .expect("storage start");

    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect");
    let _ = client
        .router()
        .refresh_chain_table()
        .await
        .expect("refresh");
    client
        .mkdir(zulufs_common::InodeId::ROOT, "tenant_a", 0o1777)
        .await
        .expect("mkdir a");
    let tb = client
        .mkdir(zulufs_common::InodeId::ROOT, "tenant_b", 0o1777)
        .await
        .expect("mkdir b");
    let (bfh, _) = client
        .create(tb.inode_id, "ok.txt", 0o644, None)
        .await
        .expect("create ok.txt");
    client.pwrite(&bfh, 0, b"sibling-ok").await.expect("pwrite");
    client.close(&bfh).await.expect("close");

    let bridge = UsrbioClientBridge::new(
        Arc::clone(&client),
        zulufs_fuse::UsrbioBridgeConfig::default(),
    );
    let mut dcfg = UsrbioDaemonConfig::new(tmp.path().join("default_pathcap.sock"));
    dcfg.shm_dir = tmp.path().join("shm");
    let daemon = UsrbioDaemon::start(dcfg, bridge, Arc::clone(client.router().transport()))
        .await
        .expect("start usrbio daemon");

    let pod_a_sock = tmp.path().join("pod_a_0666.sock");
    let pod_b_sock = tmp.path().join("pod_b_0666.sock");
    daemon
        .add_bound_listener_with_readonly(
            pod_a_sock.clone(),
            "/tenant_a".into(),
            KvNamespaceId(110),
            false,
        )
        .expect("bind pod_a");
    daemon
        .add_bound_listener_with_readonly(
            pod_b_sock.clone(),
            "/tenant_b".into(),
            KvNamespaceId(120),
            true,
        )
        .expect("bind pod_b");

    tokio::task::spawn_blocking(move || {
        let ca = UsrbioClient::connect(UsrbioClientConfig::new(pod_a_sock)).expect("connect a");
        let cb = UsrbioClient::connect(UsrbioClientConfig::new(pod_b_sock)).expect("connect b");

        let over_4096 = "x".repeat(zulufs_usrbio::MAX_USRBIO_PATH_BYTES + 1);
        let over_comps = format!(
            "{}a",
            "a/".repeat(zulufs_usrbio::MAX_USRBIO_PATH_COMPONENTS)
        );
        let over_seg = "c".repeat(zulufs_usrbio::MAX_USRBIO_COMPONENT_BYTES + 1);

        for bad in [
            over_4096.as_str(),
            over_comps.as_str(),
            over_seg.as_str(),
            "/a\0b",
        ] {
            assert!(matches!(
                ca.stat(bad),
                Err(zulufs_common::ZulufsError::InvalidArgument(_))
            ));
            assert!(matches!(
                ca.mkdir(bad, 0o755),
                Err(zulufs_common::ZulufsError::InvalidArgument(_))
            ));
            let mut out = [0u8; 10];
            let n = cb
                .pread_into("/ok.txt", 0, &mut out)
                .expect("sibling listener remains healthy");
            assert_eq!(&out[..n], b"sibling-ok");
        }
    })
    .await
    .expect("blocking task");

    daemon.shutdown().await;
    client.shutdown();
    srv.shutdown();
    meta.shutdown().await;
}
