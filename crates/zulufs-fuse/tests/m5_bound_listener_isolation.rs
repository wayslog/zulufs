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
    let srv = StorageRpcServer::start(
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
        .mkdir(zulufs_common::InodeId::ROOT, "tenant_a", 0o755)
        .await
        .expect("mkdir a");
    client
        .mkdir(zulufs_common::InodeId::ROOT, "tenant_b", 0o755)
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
