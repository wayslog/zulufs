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
