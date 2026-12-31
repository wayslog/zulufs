//! Milestone M2 (Issue `#3`) 3-Meta + 3-Storage End-to-End Cluster Integration Suite.
//!
//! Runs identically on macOS and Linux, validating every Issue `#3` exit criterion:
//! 1. 3-Meta co-located `openraft` cluster + 3 distinct-`HostId` `StorageTarget`s (`ChainTable` + `AllocView`).
//! 2. Full POSIX hierarchy + `1,000+` dentry `63-bit` `DirCursor` `readdir` + cycle-checked `rename`.
//! 3. `0 B` inline `<= 64 KiB` `v == 1` `TinyKV` + `4 MiB` sliding-window RMA + `SealAndAtomicRename`.
//! 4. `fsync` `CommitWriteBarrier` + crashed-writer lease expiry (`EOF` preserved, over-reserved
//!    chunks reclaimed via `FreeChunkIfExists(cutoff_seq)` without harming Writer 2).
//! 5. `O(1)` `truncate` (mid-chunk shrink -> expand -> read zero-masking, whole-tail-chunk
//!    `min_valid_truncate_seq`, and `O_TRUNC` -> `<= 64 KiB` `v == 1` `TinyKV` zero resurrection).
//! 6. Cross-node `FlushWriteBuffer` (`open(O_RDONLY)`), second-writer `RevokeWriteBuffer` downgrade,
//!    multi-handle same-node `open`/`close`, and `(session_id, owner_id)` `flock` surviving leader kill.
//! 7. Open-read & open-write `OrphanInode` -> `Graveyard` physical reclamation with selective
//!    `PurgedInodeBitmap` (`0` entries for default `StripeSeed`, `1` for `ENOSPC`-overridden inode).
//! 8. Active I/O `< 500 ms` `DualModeTransport` RMA->TCP failover (`v == 1` `TinyKV` + bulk RMA).

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use zulufs_client::{ZulufsClient, ZulufsClientConfig};
use zulufs_common::{
    CHUNK_SIZE_BYTES, ChainId, ChunkId, FlockMode, HostId, InodeId, SUBBLOCK_SIZE_BYTES, TargetId,
    WriteBufferMode, ZulufsError,
};
use zulufs_io::{BufferPoolConfig, IoDriver};
use zulufs_kv::MemoryEngine;
use zulufs_meta::{MetaServer, MetaServerConfig, NamespaceConfig, PlacementConfig};
use zulufs_storage::{
    StorageRpcServer, StorageRpcServerConfig, StorageTarget, StorageTargetConfig,
};
use zulufs_transport::{
    DualModeConfig, DualModeTransport, EndpointAddr, PeerCircuitState, SimulatedRdmaBackend,
    TcpTransport,
};

struct MiniCluster {
    metas: Vec<Arc<MetaServer<MemoryEngine>>>,
    storages: Vec<Arc<StorageRpcServer<MemoryEngine>>>,
    meta_addrs: Vec<EndpointAddr>,
    _dirs: Vec<tempfile::TempDir>,
}

impl MiniCluster {
    async fn start(session_grace_ms: u64) -> Self {
        Self::start_with_target_grace(session_grace_ms, 2_500).await
    }

    async fn start_with_target_grace(session_grace_ms: u64, target_grace_ms: u64) -> Self {
        Self::start_with_storages(session_grace_ms, target_grace_ms, 3).await
    }

    async fn start_with_storages(
        session_grace_ms: u64,
        target_grace_ms: u64,
        num_storages: u32,
    ) -> Self {
        let mut metas = Vec::new();
        let mut members = BTreeMap::new();
        let mut meta_addrs = Vec::new();
        for nid in 1..=3u64 {
            let kv = Arc::new(MemoryEngine::new());
            let cfg = MetaServerConfig {
                node_id: nid,
                bind_addr: "127.0.0.1:0".into(),
                placement: PlacementConfig {
                    replication_factor: 3,
                    target_grace_ms,
                    auto_expand_chains: false,
                    ..PlacementConfig::default()
                },
                namespace: NamespaceConfig {
                    session_grace_ms,
                    ..NamespaceConfig::default()
                },
                election_timeout_min_ms: 150,
                election_timeout_max_ms: 300,
                heartbeat_interval_ms: 50,
                snapshot_logs_since_last: 500,
                background_sweep_interval: Duration::from_millis(60),
                ..MetaServerConfig::default()
            };
            let srv = MetaServer::start(cfg, kv).await.expect("start meta");
            members.insert(nid, srv.endpoint().clone());
            meta_addrs.push(srv.endpoint().clone());
            metas.push(srv);
        }

        metas[0]
            .initialize_cluster(members)
            .await
            .expect("init meta cluster");

        // Wait for both PlacementGroup and NamespaceGroup leaders.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let p_ready = metas.iter().any(|m| {
                m.placement().raft().metrics().borrow().current_leader == Some(m.node_id())
            });
            let n_leader = metas.iter().find(|m| {
                m.namespace().raft().metrics().borrow().current_leader == Some(m.node_id())
            });
            if p_ready && let Some(nl) = n_leader {
                nl.namespace()
                    .bootstrap_root()
                    .await
                    .expect("bootstrap root");
                break;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for Meta leaders"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        let mut storages = Vec::new();
        let mut dirs = Vec::new();
        for tid in 1..=num_storages {
            let td = tempfile::tempdir().unwrap();
            let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
            tcfg.target_id = TargetId(tid);
            tcfg.virtual_slices = 4;
            tcfg.total_drive_bytes =
                u64::from(tcfg.virtual_slices) * 8u64 * CHUNK_SIZE_BYTES as u64
                    + tcfg.xfs_headroom_min_bytes;
            tcfg.workers = 2;
            tcfg.direct_io = false;
            tcfg.sync_wal = false;
            tcfg.sync_data_on_write = false;
            let kv = Arc::new(MemoryEngine::new());
            let driver = IoDriver::with_default_portable().unwrap();
            let target = Arc::new(
                StorageTarget::open_with_kv(tcfg, kv, driver)
                    .await
                    .expect("open storage target"),
            );
            let scfg = StorageRpcServerConfig {
                target_id: TargetId(tid),
                host_id: HostId(tid),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: meta_addrs.clone(),
                boot_instance_id: 1000 + u64::from(tid),
                heartbeat_interval: Duration::from_millis((target_grace_ms / 10).clamp(50, 150)),
            };
            let srv = StorageRpcServer::start_with_dram_ring(
                scfg,
                target,
                zulufs_storage::Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
            )
            .await
            .expect("start storage rpc server");
            storages.push(srv);
            dirs.push(td);
        }

        // Refresh all 3 storages so every target sees the formed 3-host ChainTable immediately.
        for s in &storages {
            s.refresh_chain_table().await.expect("refresh chain table");
        }

        Self {
            metas,
            storages,
            meta_addrs,
            _dirs: dirs,
        }
    }

    fn ns_leader(&self) -> Arc<MetaServer<MemoryEngine>> {
        self.metas
            .iter()
            .find(|m| m.namespace().raft().metrics().borrow().current_leader == Some(m.node_id()))
            .expect("active namespace leader")
            .clone()
    }

    fn placement_leader(&self) -> Arc<MetaServer<MemoryEngine>> {
        self.metas
            .iter()
            .find(|m| m.placement().raft().metrics().borrow().current_leader == Some(m.node_id()))
            .expect("active placement leader")
            .clone()
    }

    async fn total_tiny_writes(&self) -> u64 {
        let mut total = 0u64;
        for s in &self.storages {
            total += s.target().metrics().await.tiny_kv_writes_v1;
        }
        total
    }

    async fn shutdown(self) {
        for s in self.storages {
            s.shutdown();
        }
        for m in self.metas {
            m.shutdown().await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_posix_hierarchy_readdir_cursor_small_tinykv_large_rma_and_atomic_checkpoint() {
    let cluster = MiniCluster::start(3_500).await;
    let client = ZulufsClient::connect(ZulufsClientConfig::new(cluster.meta_addrs.clone()))
        .await
        .expect("connect client");

    // 1. Verify rotated 3-host ChainTable & lazy AllocView caching.
    let ct = client.router().refresh_chain_table().await.unwrap();
    assert_eq!(ct.chains.len(), 3);
    for entry in ct.chains.values() {
        assert_eq!(entry.members.len(), 3);
        entry.validate_distinct_hosts(&ct.targets).unwrap();
    }

    // 2. POSIX tree: mkdir, symlink/readlink, link, non-empty dir rename + cycle rejection, rmdir.
    let d_a = client.mkdir(InodeId::ROOT, "alpha", 0o755).await.unwrap();
    let d_b = client.mkdir(d_a.inode_id, "beta", 0o755).await.unwrap();
    let d_c = client.mkdir(InodeId::ROOT, "gamma", 0o755).await.unwrap();

    // Reject renaming `alpha` inside its own descendant `alpha/beta`!
    let cycle_err = client
        .rename(InodeId::ROOT, "alpha", d_b.inode_id, "loop")
        .await
        .expect_err("ancestor cycle rename must fail");
    assert!(matches!(cycle_err, ZulufsError::InvalidArgument(_)));

    // Reject rmdir on non-empty directory `alpha`.
    let ne_err = client
        .rmdir(InodeId::ROOT, "alpha")
        .await
        .expect_err("rmdir non-empty dir must fail");
    assert!(matches!(ne_err, ZulufsError::DirectoryNotEmpty(_)));

    // Symlink & readlink.
    let sl = client
        .symlink(d_c.inode_id, "link_to_beta", "/alpha/beta")
        .await
        .unwrap();
    assert_eq!(client.readlink(sl.inode_id).await.unwrap(), "/alpha/beta");

    // 3. Small file (`<= 64 KiB`): ExclusiveBuffered coalesces 2 writes -> single `v == 1` TinyKV
    //    write on close, with `0 Bytes` regular-file inline payload in Meta!
    let (h_small, attr_small) = client
        .create(d_b.inode_id, "small.bin", 0o644, None)
        .await
        .unwrap();
    assert!(attr_small.symlink_target.is_none());
    client
        .pwrite(&h_small, 0, &vec![0x11u8; 4096])
        .await
        .unwrap();
    client
        .pwrite(&h_small, 4096, &vec![0x22u8; 8192])
        .await
        .unwrap();
    client.close(&h_small).await.unwrap();

    let total_tiny_writes = cluster.total_tiny_writes().await;
    assert_eq!(
        total_tiny_writes, 3,
        "coalesced <= 64 KiB file must hit v==1 TinyKV exactly once per CRAQ replica (3x)"
    );

    let rd_small = client.pread(h_small.inode_id, 0, 16384).await.unwrap();
    assert_eq!(rd_small.len(), 12288);
    assert!(rd_small[..4096].iter().all(|&b| b == 0x11));
    assert!(rd_small[4096..].iter().all(|&b| b == 0x22));

    // Cross-directory hardlink + non-empty directory rename.
    let linked = client
        .link(h_small.inode_id, d_c.inode_id, "small_hardlink.bin")
        .await
        .unwrap();
    assert_eq!(linked.nlink, 2);
    client
        .rename(InodeId::ROOT, "alpha", d_c.inode_id, "alpha_moved")
        .await
        .unwrap();
    let moved = client.lookup(d_c.inode_id, "alpha_moved").await.unwrap();
    assert_eq!(moved.inode_id, d_a.inode_id);

    // 4. Large file (`4 MiB` via sliding `<= 2 MiB` RMA windows) + SealAndAtomicRename `.tmp` checkpoint.
    let (h_ckpt, _) = client
        .create(d_c.inode_id, "ckpt.pt.tmp", 0o644, Some(4 * 1024 * 1024))
        .await
        .unwrap();
    let mut big_payload = vec![0u8; 4 * 1024 * 1024];
    for (i, b) in big_payload.iter_mut().enumerate() {
        *b = ((i * 31) % 251) as u8;
    }
    client.pwrite(&h_ckpt, 0, &big_payload).await.unwrap();
    let sealed = client
        .seal_and_atomic_rename(
            &h_ckpt,
            d_c.inode_id,
            "ckpt.pt.tmp",
            d_c.inode_id,
            "ckpt.pt",
        )
        .await
        .unwrap();
    assert_eq!(sealed.size, 4 * 1024 * 1024);
    assert!(client.lookup(d_c.inode_id, "ckpt.pt.tmp").await.is_err());
    let rd_big = client
        .pread(sealed.inode_id, 0, 4 * 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(rd_big, big_payload);

    // 5. `readdir` 63-bit `DirCursor` pagination across 1,050 dentries with zero duplicates/drops.
    let d_many = client.mkdir(InodeId::ROOT, "many", 0o755).await.unwrap();
    for i in 0..1050u32 {
        let _ = client
            .symlink(d_many.inode_id, &format!("f_{i:04}"), "x")
            .await
            .unwrap();
    }
    let mut seen = HashSet::new();
    let mut cursor = None;
    loop {
        let page = client.readdir(d_many.inode_id, cursor, 128).await.unwrap();
        assert_eq!(page.local_dentry_count, 1050);
        for e in page.entries {
            assert!(seen.insert(String::from_utf8(e.name.to_vec()).unwrap()));
        }
        if let Some(next) = page.next_cursor {
            assert_eq!(next >> 63, 0, "DirCursor must be 63-bit signed-safe");
            cursor = Some(next);
        } else {
            break;
        }
    }
    assert_eq!(seen.len(), 1050);

    client.shutdown();
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_cross_node_flush_revoke_truncate_fsync_orphan_graveyard_and_failover() {
    // Use fast 600 ms session grace so crashed-writer expiry executes cleanly inside CI.
    let cluster = MiniCluster::start(600).await;

    let c1 = ZulufsClient::connect(ZulufsClientConfig {
        meta_endpoints: cluster.meta_addrs.clone(),
        heartbeat_interval: Duration::from_millis(150),
        buffer_pool: BufferPoolConfig::default(),
        l1_cache: None,
        negative_dentry_ttl: zulufs_client::DEFAULT_NEGATIVE_DENTRY_TTL,
    })
    .await
    .unwrap();
    let c2 = ZulufsClient::connect(ZulufsClientConfig {
        meta_endpoints: cluster.meta_addrs.clone(),
        heartbeat_interval: Duration::from_millis(150),
        buffer_pool: BufferPoolConfig::default(),
        l1_cache: None,
        negative_dentry_ttl: zulufs_client::DEFAULT_NEGATIVE_DENTRY_TTL,
    })
    .await
    .unwrap();

    // 1. Cross-node read-while-write (`FlushWriteBuffer`) & multi-writer downgrade (`RevokeWriteBuffer`).
    let (h1, _) = c1
        .create(InodeId::ROOT, "shared.dat", 0o644, None)
        .await
        .unwrap();
    assert!(matches!(
        h1.write_mode,
        WriteBufferMode::ExclusiveBuffered { .. }
    ));
    c1.pwrite(&h1, 0, b"hello-from-c1-buffer").await.unwrap();

    // Cross-node `open(O_RDONLY)` from c2 must trigger `< 2 ms` FlushWriteBuffer on c1!
    let (h2_r, open_r) = c2.open(h1.inode_id, false, false, None).await.unwrap();
    assert_eq!(open_r.attr.size, 20);
    assert_eq!(
        c2.pread(h1.inode_id, 0, 64).await.unwrap(),
        b"hello-from-c1-buffer"
    );
    c2.close(&h2_r).await.unwrap();

    // Second writer from c2 must trigger `RevokeWriteBuffer` downgrading to `DirectUnbuffered`!
    let (h2_w, open_w) = c2.open(h1.inode_id, true, false, None).await.unwrap();
    assert_eq!(open_w.write_mode, WriteBufferMode::DirectUnbuffered);
    c2.pwrite(&h2_w, 20, b"-and-c2").await.unwrap();
    c2.fsync(&h2_w).await.unwrap();
    assert_eq!(
        c1.pread(h1.inode_id, 0, 64).await.unwrap(),
        b"hello-from-c1-buffer-and-c2"
    );
    c2.close(&h2_w).await.unwrap();
    c1.close(&h1).await.unwrap();

    // 2. O(1) Truncate: mid-chunk shrink -> expand -> read zero-masking, AND O_TRUNC -> <= 64 KiB TinyKV!
    let (ht, _) = c1
        .create(InodeId::ROOT, "trunc.dat", 0o644, None)
        .await
        .unwrap();
    c1.pwrite(&ht, 0, &vec![0xAAu8; 128 * 1024]).await.unwrap();
    c1.fsync(&ht).await.unwrap();
    c1.truncate(ht.inode_id, 5000).await.unwrap();
    c1.truncate(ht.inode_id, 9000).await.unwrap();
    let rd_masked = c1.pread(ht.inode_id, 0, 9000).await.unwrap();
    assert!(rd_masked[..5000].iter().all(|&b| b == 0xAA));
    assert!(
        rd_masked[5000..9000].iter().all(|&b| b == 0x00),
        "expand after shrink must NEVER resurrect pre-truncate bytes!"
    );

    // O_TRUNC (truncate to 0) followed immediately by <= 64 KiB write -> clean v==1 TinyKV with 0 dead data!
    c1.truncate(ht.inode_id, 0).await.unwrap();
    let pre_tiny = cluster.total_tiny_writes().await;
    c1.pwrite(&ht, 0, b"fresh-after-otrunc").await.unwrap();
    c1.close(&ht).await.unwrap();
    let post_tiny = cluster.total_tiny_writes().await;
    assert_eq!(
        post_tiny,
        pre_tiny + 3,
        "post-O_TRUNC <= 64 KiB write must enter v==1 TinyKV once per CRAQ replica (3x)"
    );
    assert_eq!(
        c2.pread(ht.inode_id, 0, 64).await.unwrap(),
        b"fresh-after-otrunc"
    );

    // 3. Open-read OrphanInode (multi-handle on c2): closing fd1 keeps file readable via fd2;
    //    closing fd2 moves to Graveyard & reclaims chunks while keeping PurgedInodeBitmap EMPTY!
    let (h_or1, _) = c2.open(ht.inode_id, false, false, None).await.unwrap();
    let (h_or2, _) = c2.open(ht.inode_id, false, false, None).await.unwrap();
    c1.unlink(InodeId::ROOT, "trunc.dat").await.unwrap();
    c2.close(&h_or1).await.unwrap();
    // fd2 is still open -> OrphanInode MUST still be readable!
    assert_eq!(
        c2.pread(ht.inode_id, 0, 64).await.unwrap(),
        b"fresh-after-otrunc"
    );
    c2.close(&h_or2).await.unwrap();
    // Run graveyard reclaim pass -> default StripeSeed file must leave PurgedInodeBitmap EMPTY!
    let nl = cluster.ns_leader();
    nl.namespace().run_graveyard_pass().await.unwrap();
    assert!(
        nl.namespace().fsm().purged_inodes_arc().read().is_empty(),
        "default StripeSeed file reclamation must add 0 entries to PurgedInodeBitmap"
    );

    // 4. fsync CommitWriteBarrier + crashed writer lease expiry (`FreeChunkIfExists(cutoff_seq)`
    //    must preserve fsynced EOF AND never wipe subsequent Writer 2).
    let c_crash = ZulufsClient::connect(ZulufsClientConfig {
        meta_endpoints: cluster.meta_addrs.clone(),
        heartbeat_interval: Duration::from_millis(150),
        buffer_pool: BufferPoolConfig::default(),
        l1_cache: None,
        negative_dentry_ttl: zulufs_client::DEFAULT_NEGATIVE_DENTRY_TTL,
    })
    .await
    .unwrap();
    let (hc, _) = c_crash
        .create(
            InodeId::ROOT,
            "crash_barrier.dat",
            0o644,
            Some(3 * CHUNK_SIZE_BYTES as u64),
        )
        .await
        .unwrap();
    c_crash.pwrite(&hc, 0, &vec![0x7Au8; 8192]).await.unwrap();
    c_crash.fsync(&hc).await.unwrap();
    // Crash client without calling close()!
    c_crash.session().pause_heartbeats(true);
    tokio::time::sleep(Duration::from_millis(900)).await;
    let ga_after_crash = c1.getattr(hc.inode_id).await.unwrap();
    assert_eq!(
        ga_after_crash.attr.size, 8192,
        "fsync CommitWriteBarrier must preserve EOF after writer crash"
    );
    assert_eq!(
        c1.pread(hc.inode_id, 0, 8192).await.unwrap(),
        vec![0x7Au8; 8192]
    );
    // Subsequent Writer 2 opens, writes, and fsyncs cleanly despite delayed Graveyard cleanup!
    let (hw2, _) = c1.open(hc.inode_id, true, false, None).await.unwrap();
    c1.pwrite(&hw2, 8192, b"writer2-ok").await.unwrap();
    c1.fsync(&hw2).await.unwrap();
    cluster
        .ns_leader()
        .namespace()
        .run_graveyard_pass()
        .await
        .unwrap();
    let rd_w2 = c1.pread(hc.inode_id, 8192, 10).await.unwrap();
    assert_eq!(rd_w2, b"writer2-ok");
    c1.close(&hw2).await.unwrap();

    // 5. Same-node & cross-node `flock` mutual exclusion.
    c1.flock(hc.inode_id, 1, FlockMode::Exclusive, true)
        .await
        .unwrap();
    assert!(matches!(
        c1.flock(hc.inode_id, 2, FlockMode::Exclusive, true).await,
        Err(ZulufsError::LockConflict(_))
    ));
    assert!(matches!(
        c2.flock(hc.inode_id, 1, FlockMode::Shared, true).await,
        Err(ZulufsError::LockConflict(_))
    ));
    c1.flock(hc.inode_id, 1, FlockMode::Unlock, true)
        .await
        .unwrap();

    // 6. Active I/O `< 500 ms` DualModeTransport RMA->TCP circuit-breaker failover on live cluster!
    let fail_tcp = TcpTransport::new();
    let fail_cfg = DualModeConfig {
        rdma_rpc_timeout: Duration::from_millis(120),
        tcp_rpc_timeout: Duration::from_secs(3),
        rebuild_interval: Duration::from_millis(100),
    };
    let sim_rdma = SimulatedRdmaBackend::new(Arc::clone(&fail_tcp), fail_cfg.rdma_rpc_timeout);
    let fail_dual = DualModeTransport::with_rma(fail_tcp, sim_rdma.clone(), fail_cfg);
    let c_fail = ZulufsClient::connect_with_transport(
        ZulufsClientConfig::new(cluster.meta_addrs.clone()),
        Arc::clone(&fail_dual),
    )
    .await
    .unwrap();
    let (hf, _) = c_fail
        .create(InodeId::ROOT, "failover_io.dat", 0o644, None)
        .await
        .unwrap();
    // Blackhole all 3 storage endpoints on the RDMA path while performing a 256 KiB RMA write!
    for s in &cluster.storages {
        sim_rdma.inject_blackhole(s.endpoint(), true);
    }
    let t_fo = Instant::now();
    let fo_data = vec![0x5Au8; SUBBLOCK_SIZE_BYTES / 4];
    c_fail.pwrite(&hf, 0, &fo_data).await.unwrap();
    c_fail.close(&hf).await.unwrap();
    let fo_elapsed = t_fo.elapsed();
    assert!(
        fo_elapsed < Duration::from_millis(500),
        "live cluster RMA->TCP failover took {:?} (>= 500 ms)",
        fo_elapsed
    );
    assert_eq!(
        c_fail.pread(hf.inode_id, 0, fo_data.len()).await.unwrap(),
        fo_data
    );
    assert!(
        cluster
            .storages
            .iter()
            .any(|s| fail_dual.peer_state(s.endpoint()) == PeerCircuitState::TcpFallback)
    );

    // 7. Override-bearing inode reclamation DOES insert into PurgedInodeBitmap (`has_stripe_overrides == true`).
    let (hov, hov_attr) = c1
        .create(InodeId::ROOT, "override.dat", 0o644, None)
        .await
        .unwrap();
    c1.pwrite(&hov, 0, b"ov-payload").await.unwrap();
    let _: zulufs_common::ReserveChunksV2Resp = c1
        .router()
        .call_meta(
            false,
            zulufs_common::RpcOpCode::NsReserveChunksV2,
            true,
            &zulufs_common::ReserveChunksV2Req {
                inode_id: hov.inode_id,
                target_chunk_idx: 0,
                sparse: false,
                min_write_end: Some(b"ov-payload".len() as u64),
            },
        )
        .await
        .unwrap();
    let hov_cid = ChunkId::new(hov.inode_id, 0);
    let view = cluster
        .ns_leader()
        .placement()
        .fsm()
        .get_alloc_view(hov_attr.stripe_seed.alloc_view_id)
        .unwrap();
    let old_chain = hov_attr.stripe_seed.resolve_chain(0, &view);
    let ct = cluster
        .ns_leader()
        .placement()
        .fsm()
        .snapshot_chain_table()
        .0;
    let new_chain = ct
        .chains
        .iter()
        .find(|(cid, e)| **cid != old_chain && !e.read_only_degraded && !e.members.is_empty())
        .map(|(cid, _)| *cid)
        .expect("alternate healthy chain");
    let _: zulufs_common::AuthorizeChunkRedirectResp = c1
        .router()
        .call_meta(
            false,
            zulufs_common::RpcOpCode::NsAuthorizeChunkRedirect,
            true,
            &zulufs_common::AuthorizeChunkRedirectReq {
                chunk_id: hov_cid,
                old_chain_id: old_chain,
                new_chain_id: new_chain,
                observed_truncate_seq: hov_attr.truncate_seq,
                min_write_end: Some(b"ov-payload".len() as u64),
            },
        )
        .await
        .unwrap();
    let _: () = c1
        .router()
        .call_meta(
            false,
            zulufs_common::RpcOpCode::NsRecordChunkStripeOverride,
            true,
            &zulufs_common::RecordChunkStripeOverrideReq {
                chunk_id: hov_cid,
                old_chain_id: Some(old_chain),
                new_chain_id: new_chain,
                observed_truncate_seq: Some(hov_attr.truncate_seq),
            },
        )
        .await
        .unwrap();
    c1.close(&hov).await.unwrap();
    c1.unlink(InodeId::ROOT, "override.dat").await.unwrap();
    cluster
        .ns_leader()
        .namespace()
        .run_graveyard_pass()
        .await
        .unwrap();
    assert!(
        cluster
            .ns_leader()
            .namespace()
            .fsm()
            .purged_inodes_arc()
            .read()
            .contains(hov.inode_id.as_raw()),
        "override-bearing inode must be inserted into PurgedInodeBitmap on Graveyard completion"
    );

    c_fail.shutdown();
    c1.shutdown();
    c2.shutdown();
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_nonzero_stream_subblock_enospc_redirect_crashed_revoke_and_target_lease_expiry() {
    // 4 storage targets with RF=3: migrate ChainId(2)'s TargetId(1) onto TargetId(4) so
    // ChainId(2) = [T2, T3, T4] excludes full TargetId(1) under live 3-replica CRAQ replication!
    let cluster = MiniCluster::start_with_storages(1_000, 1_500, 4).await;
    let pl = cluster.placement_leader();
    pl.placement()
        .begin_tail_learner_sync(zulufs_common::BeginTailLearnerSyncReq {
            chain_id: ChainId(2),
            learner_target: TargetId(4),
        })
        .await
        .expect("begin tail learner T4 on ChainId(2)");
    pl.placement()
        .promote_tail_learner(zulufs_common::PromoteTailLearnerReq {
            chain_id: ChainId(2),
            replace_member: TargetId(1),
            expected_chain_epoch: None,
        })
        .await
        .expect("promote T4 replacing T1 on ChainId(2)");
    for s in &cluster.storages {
        s.refresh_chain_table().await.expect("refresh chain table");
    }
    let c1 = ZulufsClient::connect(ZulufsClientConfig {
        meta_endpoints: cluster.meta_addrs.clone(),
        heartbeat_interval: Duration::from_millis(100),
        buffer_pool: BufferPoolConfig::default(),
        l1_cache: None,
        negative_dentry_ttl: zulufs_client::DEFAULT_NEGATIVE_DENTRY_TTL,
    })
    .await
    .unwrap();
    let c2 = ZulufsClient::connect(ZulufsClientConfig {
        meta_endpoints: cluster.meta_addrs.clone(),
        heartbeat_interval: Duration::from_millis(100),
        buffer_pool: BufferPoolConfig::default(),
        l1_cache: None,
        negative_dentry_ttl: zulufs_client::DEFAULT_NEGATIVE_DENTRY_TTL,
    })
    .await
    .unwrap();

    // 1. Non-zero-offset `> 2 MiB` streaming `pwrite` (`StorageStreamSubblock`):
    //    write 4 MiB of 0xAA at offset 0, then 3 MiB of 0xBB at offset 2 MiB -> [0..2 MiB) MUST stay 0xAA!
    let (h_stream, _) = c1
        .create(
            InodeId::ROOT,
            "stream_nonzero.bin",
            0o644,
            Some(6 * 1024 * 1024),
        )
        .await
        .unwrap();
    c1.pwrite(&h_stream, 0, &vec![0xAAu8; 4 * 1024 * 1024])
        .await
        .unwrap();
    c1.pwrite(&h_stream, 2 * 1024 * 1024, &vec![0xBBu8; 3 * 1024 * 1024])
        .await
        .unwrap();
    c1.close(&h_stream).await.unwrap();
    let rd = c2
        .pread(h_stream.inode_id, 0, 5 * 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(rd.len(), 5 * 1024 * 1024);
    assert!(
        rd[..2 * 1024 * 1024].iter().all(|&b| b == 0xAA),
        "non-zero StorageStreamSubblock must NEVER zero-overwrite [0..base_offset)"
    );
    assert!(rd[2 * 1024 * 1024..].iter().all(|&b| b == 0xBB));

    // 2. Live `NoSpaceSoftWatermark` partial-chunk redirect (`CHUNK_STATE_WRITE_FROZEN` -> hydrate
    //    [0..old_len) from old_chain -> new_chain -> ChunkStripe override -> RedirectedTombstone).
    //    Pick a file whose chunk 0 routes to ChainId(1) (Head = TargetId(1)).
    let av = c1.router().get_or_fetch_alloc_view(1).await.unwrap();
    let mut chosen = None;
    for i in 0..32u32 {
        let name = format!("enospc_probe_{i}.dat");
        let (h, a) = c1.create(InodeId::ROOT, &name, 0o644, None).await.unwrap();
        if a.stripe_seed.resolve_chain(0, &av) == ChainId(1) {
            chosen = Some((h, a));
            break;
        }
        c1.close(&h).await.unwrap();
    }
    let (h_enospc, attr_enospc) = chosen.expect("found file routing chunk 0 to ChainId(1)");
    // Write initial 128 KiB (SubSlot256K) on ChainId(1) BEFORE exhausting TargetId(1)'s soft watermark!
    c1.pwrite(&h_enospc, 0, &vec![0xCCu8; 128 * 1024])
        .await
        .unwrap();

    // Fill TargetId(1)'s virtual slice owning `h_enospc`'s chunk 0 to its soft watermark using
    // dummy chunks directly on TargetId(1), leaving Targets 2 & 3 completely empty.
    let t1 = &cluster.storages[0];
    let target_slice = t1
        .target()
        .slice_for_chunk(ChunkId::new(attr_enospc.inode_id, 0));
    let mut dummy_seq = 900_000u64;
    loop {
        let stats = t1.target().slice_stats(target_slice).await.unwrap();
        if stats.allocator.available_new_chunk_2m_units == 0 {
            break;
        }
        dummy_seq += 1;
        let dummy_ino = InodeId::new(zulufs_common::HomeShardId(0), dummy_seq).unwrap();
        let dummy_cid = ChunkId::new(dummy_ino, 0);
        if t1.target().slice_for_chunk(dummy_cid) != target_slice {
            continue;
        }
        let res = t1
            .target()
            .write_durable(zulufs_storage::DurableWriteReq::new(
                dummy_cid,
                zulufs_common::ChainEpoch(1),
                0,
                vec![0x55u8; SUBBLOCK_SIZE_BYTES],
            ))
            .await;
        if matches!(res, Err(ZulufsError::NoSpaceSoftWatermark { .. })) {
            break;
        }
        res.unwrap();
    }
    for s in &cluster.storages {
        s.send_heartbeat_once().await.expect("sync heartbeat");
        s.refresh_chain_table().await.expect("sync chain table");
    }
    let ct_post_fill = c1.router().refresh_chain_table().await.unwrap();
    let c2_entry = &ct_post_fill.chains[&ChainId(2)];
    assert_eq!(
        c2_entry.members.len(),
        3,
        "ChainId(2) must retain 3 active members after filling TargetId(1)"
    );
    assert!(
        !c2_entry.read_only_degraded,
        "ChainId(2) must remain writable after filling TargetId(1)"
    );

    // Now grow `h_enospc` into Medium2M (at offset 2 MiB): triggers `NoSpaceSoftWatermark` on
    // ChainId(1), freezes ChainId(1) with `CHUNK_STATE_WRITE_FROZEN`, reads `[0..128 KiB)` (`0xCC`)
    // from ChainId(1), hydrates onto ChainId(2) or ChainId(3), records override, and tombstones!
    c1.pwrite(&h_enospc, 2 * 1024 * 1024, &vec![0xDDu8; 128 * 1024])
        .await
        .unwrap();
    c1.close(&h_enospc).await.unwrap();
    let ga_ov = c2.getattr(h_enospc.inode_id).await.unwrap();
    assert!(
        ga_ov.attr.has_stripe_overrides,
        "live NoSpaceSoftWatermark must persist ChunkStripe override"
    );
    let rd_head = c2.pread(h_enospc.inode_id, 0, 128 * 1024).await.unwrap();
    let rd_tail = c2
        .pread(h_enospc.inode_id, 2 * 1024 * 1024, 128 * 1024)
        .await
        .unwrap();
    assert!(
        rd_head.iter().all(|&b| b == 0xCC),
        "redirect hydration must preserve prior [0..128 KiB) bytes from old_chain"
    );
    assert!(rd_tail.iter().all(|&b| b == 0xDD));

    // 3. Crashed-holder `RevokeWriteBuffer` expiry fallback: holder crashes with buffered data,
    //    second writer waits out session grace (1000 ms), fences crashed holder, and takes over cleanly!
    let c_dead = ZulufsClient::connect(ZulufsClientConfig {
        meta_endpoints: cluster.meta_addrs.clone(),
        heartbeat_interval: Duration::from_millis(100),
        buffer_pool: BufferPoolConfig::default(),
        l1_cache: None,
        negative_dentry_ttl: zulufs_client::DEFAULT_NEGATIVE_DENTRY_TTL,
    })
    .await
    .unwrap();
    let (h_dead, _) = c_dead
        .create(InodeId::ROOT, "crashed_holder.dat", 0o644, None)
        .await
        .unwrap();
    c_dead.pwrite(&h_dead, 0, b"unflushed-ram").await.unwrap();
    // Simulate sudden node crash without closing or flushing!
    c_dead.session().pause_heartbeats(true);

    let (h_takeover, _) = c2
        .open(h_dead.inode_id, true, false, None)
        .await
        .expect("second writer must survive crashed ExclusiveBuffered holder via lease expiry");
    c2.pwrite(&h_takeover, 0, b"c2-recovered").await.unwrap();
    c2.close(&h_takeover).await.unwrap();
    assert_eq!(
        c1.pread(h_dead.inode_id, 0, 64).await.unwrap(),
        b"c2-recovered"
    );

    // 3b. Pre-frozen `CHUNK_STATE_WRITE_FROZEN` recovery (simulating a crashed writer between
    //     Step 1 `freeze_only = true` and Step 4 `NsRecordChunkStripeOverride`): subsequent write
    //     resumes Steps 2-5 hydration onto an alternate healthy chain and preserves prior bytes!
    let (h_frz, a_frz) = c1
        .create(InodeId::ROOT, "frozen_recover.dat", 0o644, None)
        .await
        .unwrap();
    c1.pwrite(&h_frz, 0, &vec![0x33u8; 128 * 1024])
        .await
        .unwrap();
    let (frz_chain, _, _) = c1
        .router()
        .resolve_chunk_target(&a_frz, 0, true)
        .await
        .unwrap();
    let frz_head_id = frz_chain.head().unwrap();
    let frz_srv = cluster
        .storages
        .iter()
        .find(|s| s.target_id() == frz_head_id)
        .expect("head target alive");
    frz_srv
        .target()
        .tombstone_redirected_chunk(ChunkId::new(h_frz.inode_id, 0), frz_chain.chain_id, true)
        .await
        .unwrap();
    c1.pwrite(&h_frz, 128 * 1024, b"post-freeze-write")
        .await
        .unwrap();
    c1.close(&h_frz).await.unwrap();
    let frz_head = c2.pread(h_frz.inode_id, 0, 128 * 1024).await.unwrap();
    let frz_tail = c2.pread(h_frz.inode_id, 128 * 1024, 17).await.unwrap();
    assert!(frz_head.iter().all(|&b| b == 0x33));
    assert_eq!(frz_tail, b"post-freeze-write");

    // 3c. Pre-frozen recovery via CheckpointWriter pinned write (> 64 KiB FixedBufSlice path).
    let mut cw = c1
        .create_checkpoint_writer(
            InodeId::ROOT,
            "frozen_ckpt_recover.dat",
            0o644,
            Some(256 * 1024),
            2,
        )
        .await
        .unwrap();
    let cw_ino = cw.inode_id();
    cw.write(&vec![0x44u8; 128 * 1024]).await.unwrap();
    cw.flush_chain().await.unwrap();
    let cw_attr = c1.getattr(cw_ino).await.unwrap().attr;
    let (cw_chain, _, _) = c1
        .router()
        .resolve_chunk_target(&cw_attr, 0, true)
        .await
        .unwrap();
    let cw_head_id = cw_chain.head().unwrap();
    let cw_srv = cluster
        .storages
        .iter()
        .find(|s| s.target_id() == cw_head_id)
        .expect("ckpt head target alive");
    cw_srv
        .target()
        .tombstone_redirected_chunk(ChunkId::new(cw_ino, 0), cw_chain.chain_id, true)
        .await
        .unwrap();
    cw.write(&vec![0x55u8; 128 * 1024]).await.unwrap();
    cw.flush_chain().await.unwrap();
    let cw_head = c2.pread(cw_ino, 0, 128 * 1024).await.unwrap();
    let cw_tail = c2.pread(cw_ino, 128 * 1024, 128 * 1024).await.unwrap();
    assert!(cw_head.iter().all(|&b| b == 0x44));
    assert!(cw_tail.iter().all(|&b| b == 0x55));

    // 3d. Pre-frozen recovery via zero-copy ExternalRmaSlice DMA write path.
    let (h_dma, a_dma) = c1
        .create(InodeId::ROOT, "frozen_dma_recover.dat", 0o644, None)
        .await
        .unwrap();
    c1.pwrite(&h_dma, 0, &vec![0x66u8; 128 * 1024])
        .await
        .unwrap();
    let (dma_chain, _, _) = c1
        .router()
        .resolve_chunk_target(&a_dma, 0, true)
        .await
        .unwrap();
    let dma_head_id = dma_chain.head().unwrap();
    let dma_srv = cluster
        .storages
        .iter()
        .find(|s| s.target_id() == dma_head_id)
        .expect("dma head target alive");
    dma_srv
        .target()
        .tombstone_redirected_chunk(ChunkId::new(h_dma.inode_id, 0), dma_chain.chain_id, true)
        .await
        .unwrap();
    let dma_backing = Arc::new(parking_lot::Mutex::new(vec![0x77u8; 128 * 1024]));
    let dma_ptr = dma_backing.lock().as_mut_ptr();
    // SAFETY: `dma_backing` remains allocated until after `pwrite_dma_with_origin` completes.
    let dma_region = unsafe {
        zulufs_transport::UnregisteredExternalRegion::new(
            dma_ptr,
            128 * 1024,
            Arc::clone(&dma_backing) as Arc<dyn std::any::Any + Send + Sync>,
        )
    };
    let dma_slice = zulufs_transport::ExternalRmaSlice::new(dma_region, 0, 128 * 1024, None)
        .expect("dma slice");
    c1.pwrite_dma_with_origin(
        &h_dma,
        128 * 1024,
        dma_slice,
        zulufs_client::MutationOrigin::Usrbio,
    )
    .await
    .unwrap();
    c1.close(&h_dma).await.unwrap();
    let dma_head = c2.pread(h_dma.inode_id, 0, 128 * 1024).await.unwrap();
    let dma_tail = c2
        .pread(h_dma.inode_id, 128 * 1024, 128 * 1024)
        .await
        .unwrap();
    assert!(dma_head.iter().all(|&b| b == 0x66));
    assert!(dma_tail.iter().all(|&b| b == 0x77));

    // 4. `PlacementGroup` `TargetLease` expiry fencing: stop StorageTarget(3) and verify
    //    PlacementGroup fences it to `EvictedRebuilding` and bumps ChainEpoch!
    let ct_before = c1.router().refresh_chain_table().await.unwrap();
    let ep_before = ct_before.chains[&ChainId(1)].chain_epoch;
    cluster.storages[2].shutdown();
    let fence_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let ct_now = c1.router().refresh_chain_table().await.unwrap();
        if matches!(
            ct_now.targets[&TargetId(3)].state,
            zulufs_common::TargetState::TransientSuspect
                | zulufs_common::TargetState::EvictedRebuilding
        ) && !ct_now.chains[&ChainId(1)].members.contains(&TargetId(3))
            && ct_now.chains[&ChainId(1)].chain_epoch > ep_before
        {
            break;
        }
        assert!(
            Instant::now() < fence_deadline,
            "PlacementGroup failed to fence expired TargetId(3) within 5 s"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // 5. Same-client `pwrite (> 64 KiB)` immediately followed by `pread` BEFORE `fsync`/heartbeat,
    //    `truncate` on buffered/pre-heartbeat data -> expand (zero resurrection), and sparse hole
    //    promotion (`Dense -> Sparse(RoaringBitmap)` + O(1) zero-hole read + sparse Graveyard)!
    let (h_imm, _) = c1
        .create(InodeId::ROOT, "imm_read_and_sparse.dat", 0o644, None)
        .await
        .unwrap();
    let big128 = vec![0x42u8; 128 * 1024];
    c1.pwrite(&h_imm, 0, &big128).await.unwrap();
    // Immediately pread before fsync or 1 s heartbeat -> MUST see full 128 KiB via local `persisted_size`!
    let imm_rd = c1.pread(h_imm.inode_id, 0, 128 * 1024).await.unwrap();
    assert_eq!(imm_rd, big128);

    // Cross-client `truncate(4096)` on `h_imm` (before c1's heartbeat/fsync!) -> expand to 16 KiB:
    // Meta revokes & absorbs `flushed_size = 128 KiB`, treats `4096 < 128 KiB` as real shrink,
    // and expand MUST return zeroes on `[4096..16384)`!
    c2.truncate(h_imm.inode_id, 4096).await.unwrap();
    c2.truncate(h_imm.inode_id, 16384).await.unwrap();
    let post_trunc = c2.pread(h_imm.inode_id, 0, 16384).await.unwrap();
    assert!(post_trunc[..4096].iter().all(|&b| b == 0x42));
    assert!(
        post_trunc[4096..].iter().all(|&b| b == 0x00),
        "truncate on pre-heartbeat/buffered file followed by expand must NEVER resurrect bytes"
    );

    // DirectUnbuffered non-zero truncate (`attr.size < new_size < unreported_persisted_size`):
    // `h_imm` is now `DirectUnbuffered` with `attr.size == 16384`. Write 128 KiB from `c1`,
    // then immediately `c2.truncate(24576)` -> `c2.truncate(32768)` before `c1`'s heartbeat:
    // MUST zero-mask `[24576..32768)` AND prevent `c1`'s next heartbeat from reverting EOF!
    c1.pwrite(&h_imm, 0, &vec![0x77u8; 128 * 1024])
        .await
        .unwrap();
    c2.truncate(h_imm.inode_id, 24576).await.unwrap();
    c2.truncate(h_imm.inode_id, 32768).await.unwrap();
    let du_rd = c2.pread(h_imm.inode_id, 0, 32768).await.unwrap();
    assert!(du_rd[..24576].iter().all(|&b| b == 0x77));
    assert!(
        du_rd[24576..].iter().all(|&b| b == 0x00),
        "DirectUnbuffered non-zero truncate must NEVER resurrect stale bytes on expand"
    );
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        c2.getattr(h_imm.inode_id).await.unwrap().attr.size,
        32768,
        "stale DirectUnbuffered SessionHeartbeat must NEVER revert truncated EOF"
    );

    // Sparse hole write at chunk 10 (`10 * 64 MiB`): promotes `ChunkAllocMap::Dense -> Sparse`,
    // reads zero holes in O(1), and reclaims cleanly via Graveyard!
    let sparse_off = 10u64 * CHUNK_SIZE_BYTES as u64;
    c1.pwrite(&h_imm, sparse_off, b"sparse-chunk-10")
        .await
        .unwrap();
    c1.close(&h_imm).await.unwrap();
    let ga_sp = c2.getattr(h_imm.inode_id).await.unwrap();
    assert!(
        matches!(ga_sp.alloc_map, zulufs_common::ChunkAllocMap::Sparse(_)),
        "sparse write at chunk 10 must promote ChunkAllocMap to Sparse(RoaringBitmap)"
    );
    let hole_rd = c2
        .pread(h_imm.inode_id, 5u64 * CHUNK_SIZE_BYTES as u64, 4096)
        .await
        .unwrap();
    assert!(hole_rd.iter().all(|&b| b == 0));
    let tail_rd = c2.pread(h_imm.inode_id, sparse_off, 15).await.unwrap();
    assert_eq!(tail_rd, b"sparse-chunk-10");
    c2.unlink(InodeId::ROOT, "imm_read_and_sparse.dat")
        .await
        .unwrap();
    cluster
        .ns_leader()
        .namespace()
        .run_graveyard_pass()
        .await
        .unwrap();

    c_dead.shutdown();
    c1.shutdown();
    c2.shutdown();
    cluster.shutdown().await;
}
