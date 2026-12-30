//! Milestone M3 (Issue `#4`) End-to-End `CheckpointWriter`, `HedgedReader` (`Read-Any` 3-replica
//! scaling + `< 5%` hedge ratio + zero RDMA QP teardown), `4a -> 4b -> Serving` Chain Healing,
//! and `ReadOnlyDegraded` Server-Driven `CraqHydrateRedirect` Integration Suite.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use zulufs_client::{
    DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS, HedgedReader, HedgedReaderConfig, ZulufsClient,
    ZulufsClientConfig,
};
use zulufs_common::{
    ChainId, ChunkId, HostId, InodeId, SUBBLOCK_SIZE_BYTES, TargetId, TargetState, ZulufsError,
};
use zulufs_io::{BufferPoolConfig, IoDriver};
use zulufs_kv::MemoryEngine;
use zulufs_meta::{MetaServer, MetaServerConfig, NamespaceConfig, PlacementConfig};
use zulufs_storage::{
    ReadRangeReq, StorageRpcServer, StorageRpcServerConfig, StorageTarget, StorageTargetConfig,
};
use zulufs_transport::{
    DualModeConfig, DualModeTransport, EndpointAddr, PeerCircuitState, SimulatedRdmaBackend,
    TcpTransport,
};

struct M3Cluster {
    metas: Vec<Arc<MetaServer<MemoryEngine>>>,
    storages: Vec<Arc<StorageRpcServer<MemoryEngine>>>,
    meta_addrs: Vec<EndpointAddr>,
    _dirs: Vec<tempfile::TempDir>,
}

impl M3Cluster {
    async fn start(num_storages: u32, target_grace_ms: u64) -> Self {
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
                    session_grace_ms: 2_500,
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
            let (srv, td) = Self::spawn_storage(tid, 3000 + u64::from(tid), &meta_addrs).await;
            storages.push(srv);
            dirs.push(td);
        }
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

    async fn spawn_storage(
        tid: u32,
        boot_instance_id: u64,
        meta_addrs: &[EndpointAddr],
    ) -> (Arc<StorageRpcServer<MemoryEngine>>, tempfile::TempDir) {
        let td = tempfile::tempdir().unwrap();
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
        tcfg.target_id = TargetId(tid);
        tcfg.virtual_slices = 4;
        tcfg.workers = 2;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        tcfg.buffer_pool_config.super_region_bytes = 64 * 1024 * 1024;
        let kv = Arc::new(MemoryEngine::new());
        let driver = IoDriver::with_default_portable().unwrap();
        let target = Arc::new(StorageTarget::open_with_kv(tcfg, kv, driver).await.unwrap());
        let scfg = StorageRpcServerConfig {
            target_id: TargetId(tid),
            host_id: HostId(tid),
            bind_addr: "127.0.0.1:0".into(),
            meta_endpoints: meta_addrs.to_vec(),
            boot_instance_id,
            heartbeat_interval: Duration::from_millis(200),
        };
        let srv = StorageRpcServer::start_with_autonomy(
            scfg,
            target,
            zulufs_storage::Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
            zulufs_storage::StorageAutonomyConfig {
                enabled: false,
                ..zulufs_storage::StorageAutonomyConfig::default()
            },
        )
        .await
        .unwrap();
        (srv, td)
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

#[tokio::test]
async fn e2e_checkpoint_writer_2m_burst_pipeline_atomic_publish_and_all_replicas_verified() {
    let cluster = M3Cluster::start(3, 2_500).await;
    let writer_client = ZulufsClient::connect(ZulufsClientConfig::new(cluster.meta_addrs.clone()))
        .await
        .unwrap();
    let reader_client = ZulufsClient::connect(ZulufsClientConfig::new(cluster.meta_addrs.clone()))
        .await
        .unwrap();

    let ckpt_dir = writer_client
        .mkdir(InodeId::ROOT, "checkpoints", 0o755)
        .await
        .unwrap();

    // 1. Burst 9 MiB (`4 x 2 MiB` aligned sub-blocks + `1 MiB` trailing sub-block) through
    //    double-buffered `CheckpointWriter` (`max_in_flight_subblocks = 4`).
    let total_bytes = 4 * SUBBLOCK_SIZE_BYTES + 1024 * 1024;
    let mut expected = vec![0u8; total_bytes];
    for (idx, chunk) in expected.chunks_mut(4096).enumerate() {
        let pat = ((idx * 31 + 7) & 0xFF) as u8;
        chunk.fill(pat);
    }

    let mut cw = writer_client
        .create_checkpoint_writer(
            ckpt_dir.inode_id,
            "step_1000.safetensors.tmp",
            0o644,
            Some(total_bytes as u64),
            DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS,
        )
        .await
        .unwrap();
    // Feed in irregular 384 KiB chunks to exercise double-buffered `2 MiB` boundary coalescing!
    for piece in expected.chunks(384 * 1024) {
        cw.write(piece).await.unwrap();
    }
    assert_eq!(cw.total_written(), total_bytes as u64);

    let published = cw
        .seal_and_atomic_rename(ckpt_dir.inode_id, "step_1000.safetensors")
        .await
        .unwrap();
    assert_eq!(published.size, total_bytes as u64);

    // `.tmp` entry MUST be gone and final checkpoint MUST be atomically visible!
    let tmp_err = reader_client
        .lookup(ckpt_dir.inode_id, "step_1000.safetensors.tmp")
        .await
        .expect_err(".tmp file must be atomically renamed away");
    assert!(matches!(tmp_err, ZulufsError::EntryNotFound(_)));
    let dst_attr = reader_client
        .lookup(ckpt_dir.inode_id, "step_1000.safetensors")
        .await
        .unwrap();
    assert_eq!(dst_attr.inode_id, published.inode_id);
    assert_eq!(dst_attr.size, total_bytes as u64);

    // Verify full 9 MiB read via `HedgedReader` (`Read-Any` + end-to-end 4 KiB CRC verification).
    let read_back = reader_client
        .pread(dst_attr.inode_id, 0, total_bytes)
        .await
        .unwrap();
    assert_eq!(read_back, expected);

    // Verify EVERY SINGLE ONE of the 3 CRAQ replicas (`Head`, `Mid`, `Tail`) holds identical
    // clean committed bytes for chunk 0!
    let (chain_entry, _, _) = reader_client
        .router()
        .resolve_chunk_target(&dst_attr, 0, true)
        .await
        .unwrap();
    assert_eq!(chain_entry.members.len(), 3);
    let cid0 = ChunkId::new(dst_attr.inode_id, 0);
    for tid in &chain_entry.members {
        let srv = cluster
            .storages
            .iter()
            .find(|s| s.target_id() == *tid)
            .unwrap();
        let rd = srv
            .target()
            .read_range_scoped(
                chain_entry.chain_id,
                ReadRangeReq {
                    chunk_id: cid0,
                    offset: 0,
                    len: total_bytes as u32,
                },
                0,
            )
            .await
            .unwrap();
        assert_eq!(
            rd.data.as_ref(),
            expected.as_slice(),
            "replica {:?} must hold bit-exact 9 MiB checkpoint",
            tid
        );
    }

    // 2. Small `<= 64 KiB` metadata/config checkpoint file via `CheckpointWriter`:
    let small_payload = b"{\"step\": 1000, \"loss\": 0.0123}\n".repeat(64);
    let mut cw_small = writer_client
        .create_checkpoint_writer(
            ckpt_dir.inode_id,
            "trainer_state.json.tmp",
            0o644,
            Some(small_payload.len() as u64),
            2,
        )
        .await
        .unwrap();
    cw_small.write(&small_payload).await.unwrap();
    let small_pub = cw_small
        .seal_and_atomic_rename(ckpt_dir.inode_id, "trainer_state.json")
        .await
        .unwrap();
    assert_eq!(
        reader_client
            .pread(small_pub.inode_id, 0, small_payload.len())
            .await
            .unwrap(),
        small_payload
    );

    writer_client.shutdown();
    reader_client.shutdown();
    cluster.shutdown().await;
}

#[tokio::test]
async fn e2e_hedged_reader_budget_and_zero_rdma_qp_teardown() {
    let cluster = M3Cluster::start(3, 2_500).await;
    let client = ZulufsClient::connect(ZulufsClientConfig::new(cluster.meta_addrs.clone()))
        .await
        .unwrap();

    // Write a 256 KiB test file replicated across all 3 CRAQ replicas.
    let (fh, attr) = client
        .create(InodeId::ROOT, "hedged_test.bin", 0o644, Some(256 * 1024))
        .await
        .unwrap();
    let payload = vec![0x6Du8; 256 * 1024];
    client.pwrite(&fh, 0, &payload).await.unwrap();
    client.close(&fh).await.unwrap();

    let (chain_entry, _, _) = client
        .router()
        .resolve_chunk_target(&attr, 0, true)
        .await
        .unwrap();
    let ct = client.router().chain_table();
    let cid0 = ChunkId::new(attr.inode_id, 0);

    // Construct a `DualModeTransport` backed by `SimulatedRdmaBackend` to prove non-destructive
    // spawned hedging NEVER tears down healthy RDMA QPs (`PeerCircuitState::RdmaHealthy`)!
    let tcp = TcpTransport::new();
    let cfg = DualModeConfig::default();
    let sim_rdma = SimulatedRdmaBackend::new(Arc::clone(&tcp), cfg.rdma_rpc_timeout);
    let dual_transport = DualModeTransport::with_rma(tcp, sim_rdma.clone(), cfg);
    let pool = Arc::new(zulufs_io::AlignedBufferPool::new(BufferPoolConfig::default()).unwrap());
    let reader = HedgedReader::new(HedgedReaderConfig {
        min_hedge_delay: Duration::from_millis(5),
        max_hedge_delay: Duration::from_millis(25),
        token_refill_reads: 21,
        token_max_burst: 2,
    });

    // Execute 60 `Read-Any` reads across all 3 replicas (spreading load via round-robin EWMA).
    for _ in 0..60 {
        let got = reader
            .read_chunk_hedged(
                &dual_transport,
                &pool,
                &ct,
                &chain_entry,
                cid0,
                0,
                payload.len() as u32,
                0,
            )
            .await
            .unwrap();
        assert_eq!(got, payload);
    }

    let stats = reader.stats();
    assert_eq!(stats.total_reads, 60);
    // Strict `< 5%` hedge ratio budget (`total_hedges * 20 <= total_reads`).
    assert!(
        stats.total_hedges * 20 <= stats.total_reads,
        "hedge ratio exceeded 5% cap: {:?}",
        stats
    );

    // Verify Read-Any actually spread reads across ALL 3 replicas (every replica served reads,
    // and at least 2 replicas carried bulk load even if 1 replica hit transient OS scheduling jitter).
    let mut per_replica_reads = Vec::new();
    for s in &cluster.storages {
        per_replica_reads.push(s.target().metrics().await.durable_reads);
    }
    assert!(
        per_replica_reads.iter().all(|&r| r >= 1)
            && per_replica_reads.iter().filter(|&&r| r >= 10).count() >= 2
            && per_replica_reads.iter().sum::<u64>() >= 60,
        "Read-Any must load-spread across all 3 healthy replicas: {:?}",
        per_replica_reads
    );

    // Verify `SimulatedRdmaBackend` kept every peer `RdmaHealthy` (0 QP teardowns!).
    for tid in &chain_entry.members {
        let ep = EndpointAddr::from(ct.targets[tid].endpoint.as_str());
        assert_eq!(
            dual_transport.peer_state(&ep),
            PeerCircuitState::RdmaHealthy,
            "non-destructive spawned hedging must never degrade RDMA QP state"
        );
    }

    client.shutdown();
    cluster.shutdown().await;
}

#[tokio::test]
async fn e2e_4a_4b_serving_healing_and_readonly_degraded_hydrate_redirect() {
    let mut cluster = M3Cluster::start(4, 600).await;
    let client = ZulufsClient::connect(ZulufsClientConfig {
        meta_endpoints: cluster.meta_addrs.clone(),
        heartbeat_interval: Duration::from_millis(120),
        buffer_pool: BufferPoolConfig::default(),
        l1_cache: None,
        negative_dentry_ttl: zulufs_client::DEFAULT_NEGATIVE_DENTRY_TTL,
    })
    .await
    .unwrap();

    // 1. Pick a file routing chunk 0 to `ChainId(1) = [T1, T2, T3]`.
    let av = client.router().get_or_fetch_alloc_view(1).await.unwrap();
    let mut chosen = None;
    for i in 0..32u32 {
        let (fh, a) = client
            .create(InodeId::ROOT, &format!("heal_{i}.dat"), 0o644, None)
            .await
            .unwrap();
        if a.stripe_seed.resolve_chain(0, &av) == ChainId(1) {
            chosen = Some((fh, a));
            break;
        }
        client.close(&fh).await.unwrap();
    }
    let (h_keep, a_keep) = chosen.expect("found file on ChainId(1)");
    let initial_data = vec![0x51u8; 128 * 1024];
    client.pwrite(&h_keep, 0, &initial_data).await.unwrap();
    client.fsync(&h_keep).await.unwrap();

    // 2. Kill `TargetId(3)` (`storages[2]`): wait for `PlacementGroup` to fence `T3` to `TransientSuspect`
    //    (`ChainId(1)` shrinks to `[T1, T2]`, `ChainEpoch` bumps!).
    let ct_before = client.router().refresh_chain_table().await.unwrap();
    let ep_before = ct_before.chains[&ChainId(1)].chain_epoch;
    cluster.storages[2].shutdown();
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let ct_now = client.router().refresh_chain_table().await.unwrap();
        if ct_now.targets[&TargetId(3)].state == TargetState::TransientSuspect
            && !ct_now.chains[&ChainId(1)].members.contains(&TargetId(3))
            && ct_now.chains[&ChainId(1)].chain_epoch > ep_before
        {
            break;
        }
        assert!(Instant::now() < deadline, "T3 was not fenced in time");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Write additional bytes to `h_keep` while `ChainId(1) = [T1, T2]` (2/3 active).
    let post_fail_patch = vec![0x52u8; 64 * 1024];
    client
        .pwrite(&h_keep, 128 * 1024, &post_fail_patch)
        .await
        .unwrap();
    client.fsync(&h_keep).await.unwrap();

    // 3. Heal `ChainId(1)` onto spare `TargetId(4)` (`storages[3]`) via full `4a -> 4b -> Serving`:
    //    - `4a. ProbationCatchUp` (digest diff + `PlacementCompleteProbation` attaches `4b` learner)
    //    - Live write during `4b. TailSyncing` (synchronously forwarded under `250 ms` CB!)
    //    - `4b` final pre-promotion drain (`e4b_cut_seq`) + `PlacementPromoteTailLearner` replacing `T3`!
    let t4 = Arc::clone(&cluster.storages[3]);
    let prob_resp = t4.run_probation_catchup_4a(ChainId(1)).await.unwrap();
    assert!(
        prob_resp.attached,
        "4a completion must attach T4 as 4b TailSyncing learner"
    );
    for s in &cluster.storages {
        if s.target_id() != TargetId(3) {
            let _ = s.refresh_chain_table().await;
        }
    }

    // Live write during `4b. TailSyncing`!
    let live_4b_patch = vec![0x53u8; 32 * 1024];
    client
        .pwrite(&h_keep, 192 * 1024, &live_4b_patch)
        .await
        .unwrap();
    client.fsync(&h_keep).await.unwrap();

    let promoted = t4
        .run_tail_sync_4b_and_promote(ChainId(1), TargetId(3))
        .await
        .unwrap();
    assert!(
        promoted,
        "4b pre-promotion drain must promote T4 into Serving"
    );
    for s in &cluster.storages {
        if s.target_id() != TargetId(3) {
            let _ = s.refresh_chain_table().await;
        }
    }

    // Verify `ChainId(1)` now has `[T1, T2, T4]` and `T4` holds 100% bit-exact committed bytes!
    let ct_healed = client.router().refresh_chain_table().await.unwrap();
    assert_eq!(
        ct_healed.chains[&ChainId(1)].members,
        vec![TargetId(1), TargetId(2), TargetId(4)]
    );
    let t4_rd = t4
        .target()
        .read_range_scoped(
            ChainId(1),
            ReadRangeReq {
                chunk_id: ChunkId::new(a_keep.inode_id, 0),
                offset: 0,
                len: 224 * 1024,
            },
            0,
        )
        .await
        .unwrap();
    assert_eq!(t4_rd.data.len(), 224 * 1024);
    assert!(t4_rd.data[..128 * 1024].iter().all(|&b| b == 0x51));
    assert!(
        t4_rd.data[128 * 1024..192 * 1024]
            .iter()
            .all(|&b| b == 0x52)
    );
    assert!(t4_rd.data[192 * 1024..].iter().all(|&b| b == 0x53));

    // 4. `ReadOnlyDegraded` (`1/3`) server-driven destination-`Head` `CraqHydrateRedirect`:
    //    First ensure `ChainId(2)` has 3 healthy members (`[T2, T1, T4]`? No — let's spawn a 5th
    //    storage or check which chain is still `>= 2` healthy when we kill `T1` + `T2`?
    //    Wait: `ChainId(1)` = `[T1, T2, T4]`, `ChainId(2)` = `[T2, T1]`, `ChainId(3)` = `[T1, T2]`.
    //    Let's spawn `T5` and `T6` so `ChainId(2)` stays writable `[T2, T5, T6]` while `ChainId(1)`
    //    drops to `1/3` (`[T4]` `ReadOnlyDegraded`) when `T1` and `T2`? Wait: simpler!
    //    Spawn `T5` and `T6`, attach+promote `T5` & `T6` onto `ChainId(2)` replacing `T3` & `T1`,
    //    then shut down `T1` & `T2` so `ChainId(1) = [T4]` is `ReadOnlyDegraded (1/3)` while
    //    `ChainId(2) = [T5, T6]` (or `[T4, T5, T6]`) is fully writable!
    let (t5, d5) = M3Cluster::spawn_storage(5, 3005, &cluster.meta_addrs).await;
    let (t6, d6) = M3Cluster::spawn_storage(6, 3006, &cluster.meta_addrs).await;
    cluster.storages.push(Arc::clone(&t5));
    cluster.storages.push(Arc::clone(&t6));
    cluster._dirs.push(d5);
    cluster._dirs.push(d6);

    // Promote `T5` onto `ChainId(2)` replacing dead `T3` while concurrent foreground writes
    // race against `4b -> Serving` promotion (`B-P0-2`: ZERO acknowledged write may be lost on T5)!
    assert!(
        t5.run_probation_catchup_4a(ChainId(2))
            .await
            .unwrap()
            .attached
    );
    for s in &cluster.storages {
        if s.target_id() != TargetId(3) {
            let _ = s.refresh_chain_table().await;
        }
    }
    let (race_handle, _) = client
        .create(InodeId::ROOT, "race_4b_promo.bin", 0o644, None)
        .await
        .unwrap();
    let client_race = Arc::clone(&client);
    let rh_clone = race_handle.clone();
    let writer_task = tokio::spawn(async move {
        for i in 0..8u32 {
            let block = vec![0xA0u8.wrapping_add(i as u8); 8 * 1024];
            client_race
                .pwrite(&rh_clone, u64::from(i) * 8 * 1024, &block)
                .await
                .unwrap();
        }
    });
    let prom_ok = t5
        .run_tail_sync_4b_and_promote(ChainId(2), TargetId(3))
        .await
        .unwrap();
    assert!(prom_ok);
    writer_task.await.unwrap();
    client.close(&race_handle).await.unwrap();
    let race_got = client
        .pread(race_handle.inode_id, 0, 8 * 8 * 1024)
        .await
        .unwrap();
    assert_eq!(race_got.len(), 8 * 8 * 1024);
    for i in 0..8usize {
        let expect_byte = 0xA0u8.wrapping_add(i as u8);
        assert!(
            race_got[i * 8 * 1024..(i + 1) * 8 * 1024]
                .iter()
                .all(|&b| b == expect_byte),
            "every acknowledged foreground write racing 4b->Serving promotion must survive on new Tail"
        );
    }

    // Kill `T1` (`storages[0]`): wait for `ChainId(2)` to shrink to 2/3 (`[T2, T5]`, `< RF=3`),
    // then heal `T6` onto `ChainId(2)` replacing `T1` -> `ChainId(2)` = `[T2, T5, T6]`!
    cluster.storages[0].shutdown();
    let t1_deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let ct_now = client.router().refresh_chain_table().await.unwrap();
        if !ct_now.chains[&ChainId(2)].members.contains(&TargetId(1))
            && ct_now.chains[&ChainId(2)].members.len() < 3
        {
            break;
        }
        assert!(Instant::now() < t1_deadline, "T1 was not fenced in time");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for s in &cluster.storages {
        if s.target_id() != TargetId(3) && s.target_id() != TargetId(1) {
            let _ = s.refresh_chain_table().await;
        }
    }
    assert!(
        t6.run_probation_catchup_4a(ChainId(2))
            .await
            .unwrap()
            .attached
    );
    for s in &cluster.storages {
        if s.target_id() != TargetId(3) && s.target_id() != TargetId(1) {
            let _ = s.refresh_chain_table().await;
        }
    }
    assert!(
        t6.run_tail_sync_4b_and_promote(ChainId(2), TargetId(1))
            .await
            .unwrap()
    );

    // Now kill `T2` (`storages[1]`) -> `ChainId(1)` drops to `[T4]` (`read_only_degraded == true`!),
    // while `ChainId(2)` stays `[T5, T6]` (`read_only_degraded == false`)!
    cluster.storages[1].shutdown();
    let deg_deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let ct_now = client.router().refresh_chain_table().await.unwrap();
        if ct_now.chains[&ChainId(1)].read_only_degraded
            && ct_now.chains[&ChainId(1)].members == vec![TargetId(4)]
            && !ct_now.chains[&ChainId(2)].read_only_degraded
        {
            break;
        }
        assert!(
            Instant::now() < deg_deadline,
            "ChainId(1) did not enter ReadOnlyDegraded(1/3) in time"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for s in [&t4, &t5, &t6] {
        let _ = s.refresh_chain_table().await;
    }

    // Writing to `h_keep` (currently on `ReadOnlyDegraded` `ChainId(1)`) MUST seamlessly trigger
    // server-driven destination-`Head` `CraqHydrateRedirect` onto healthy `ChainId(2)` preserving
    // all prior 224 KiB AND appending the new 16 KiB patch!
    let deg_patch = vec![0x54u8; 16 * 1024];
    client
        .pwrite(&h_keep, 224 * 1024, &deg_patch)
        .await
        .unwrap();
    client.close(&h_keep).await.unwrap();

    let ga_final = client.getattr(h_keep.inode_id).await.unwrap();
    assert!(
        ga_final.attr.has_stripe_overrides,
        "ReadOnlyDegraded write must persist ChunkStripe override onto healthy alternate chain"
    );
    let rd_final = client.pread(h_keep.inode_id, 0, 240 * 1024).await.unwrap();
    assert_eq!(rd_final.len(), 240 * 1024);
    assert!(rd_final[..128 * 1024].iter().all(|&b| b == 0x51));
    assert!(rd_final[128 * 1024..192 * 1024].iter().all(|&b| b == 0x52));
    assert!(rd_final[192 * 1024..224 * 1024].iter().all(|&b| b == 0x53));
    assert!(rd_final[224 * 1024..].iter().all(|&b| b == 0x54));

    // Verify `CheckpointWriter::abort()` cleans up `.tmp` cleanly!
    let mut cw_abort = client
        .create_checkpoint_writer(InodeId::ROOT, "aborted_ckpt.tmp", 0o644, Some(4096), 2)
        .await
        .unwrap();
    cw_abort.write(b"partial-uncommitted").await.unwrap();
    cw_abort.abort().await.unwrap();
    assert!(matches!(
        client.lookup(InodeId::ROOT, "aborted_ckpt.tmp").await,
        Err(ZulufsError::EntryNotFound(_))
    ));

    client.shutdown();
    cluster.shutdown().await;
}

#[tokio::test]
async fn e2e_hedged_reader_slow_replica_hedging_degraded_avoidance_and_crc_failover() {
    use bytes::Bytes;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use zulufs_common::{
        ChainEntry, ChainEpoch, ChainTable, ChunkVersion, RackId, SlotTier, StorageReadChunkReq,
        StorageReadChunkResp, TargetInfo,
    };
    use zulufs_transport::{RpcContext, RpcHandler};

    struct MockReadReplica {
        delay: Duration,
        corrupt_crc: bool,
        payload: Vec<u8>,
        hits: Arc<AtomicUsize>,
    }

    impl RpcHandler for MockReadReplica {
        fn handle_rpc(
            &self,
            _ctx: RpcContext,
            raw: Bytes,
        ) -> Pin<Box<dyn Future<Output = zulufs_common::Result<Bytes>> + Send + '_>> {
            let delay = self.delay;
            let corrupt = self.corrupt_crc;
            let payload = self.payload.clone();
            let hits = Arc::clone(&self.hits);
            Box::pin(async move {
                hits.fetch_add(1, Ordering::Relaxed);
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                let req: StorageReadChunkReq = zulufs_common::decode_compact(&raw).unwrap();
                let mut cs = zulufs_common::WireWriteChecksums {
                    head_edge_crc32c: None,
                    interior_block_crc32c: zulufs_common::compute_subblock_crc_vec(&payload),
                    tail_edge_crc32c: None,
                };
                if corrupt && let Some(first) = cs.interior_block_crc32c.first_mut() {
                    *first ^= 0xDEAD_BEEF;
                }
                let resp = StorageReadChunkResp {
                    chunk_id: req.chunk_id,
                    committed_version: ChunkVersion::new(ChainEpoch(1), zulufs_common::SliceSeq(1)),
                    tier: SlotTier::TinyKv,
                    logical_byte_len: payload.len() as u32,
                    bytes_read: payload.len() as u32,
                    inline_data: Some(payload),
                    checksums: Some(cs),
                };
                Ok(zulufs_common::encode_compact_bytes(&resp).unwrap())
            })
        }
    }

    let payload = vec![0x7Au8; 16 * 1024];
    let fast_hits = Arc::new(AtomicUsize::new(0));
    let slow_hits = Arc::new(AtomicUsize::new(0));
    let degraded_hits = Arc::new(AtomicUsize::new(0));
    let corrupt_hits = Arc::new(AtomicUsize::new(0));

    let t_fast = TcpTransport::new();
    let ep_fast = t_fast
        .bind_and_serve(
            "127.0.0.1:0",
            Arc::new(MockReadReplica {
                delay: Duration::ZERO,
                corrupt_crc: false,
                payload: payload.clone(),
                hits: Arc::clone(&fast_hits),
            }),
            None,
        )
        .await
        .unwrap();

    let t_slow = TcpTransport::new();
    let ep_slow = t_slow
        .bind_and_serve(
            "127.0.0.1:0",
            Arc::new(MockReadReplica {
                delay: Duration::from_millis(65),
                corrupt_crc: false,
                payload: payload.clone(),
                hits: Arc::clone(&slow_hits),
            }),
            None,
        )
        .await
        .unwrap();

    let t_deg = TcpTransport::new();
    let ep_deg = t_deg
        .bind_and_serve(
            "127.0.0.1:0",
            Arc::new(MockReadReplica {
                delay: Duration::ZERO,
                corrupt_crc: false,
                payload: payload.clone(),
                hits: Arc::clone(&degraded_hits),
            }),
            None,
        )
        .await
        .unwrap();

    let t_corrupt = TcpTransport::new();
    let ep_corrupt = t_corrupt
        .bind_and_serve(
            "127.0.0.1:0",
            Arc::new(MockReadReplica {
                delay: Duration::ZERO,
                corrupt_crc: true,
                payload: payload.clone(),
                hits: Arc::clone(&corrupt_hits),
            }),
            None,
        )
        .await
        .unwrap();

    let tcp = TcpTransport::new();
    let cfg = DualModeConfig::default();
    let sim_rdma = SimulatedRdmaBackend::new(Arc::clone(&tcp), cfg.rdma_rpc_timeout);
    let transport = DualModeTransport::with_rma(tcp, sim_rdma, cfg);
    let pool = Arc::new(zulufs_io::AlignedBufferPool::new(BufferPoolConfig::default()).unwrap());
    let reader = HedgedReader::new(HedgedReaderConfig {
        min_hedge_delay: Duration::from_millis(10),
        max_hedge_delay: Duration::from_millis(25),
        token_refill_reads: 21,
        token_max_burst: 2,
    });

    // 1. Chain with [Slow HealthyActive (T1), Fast HealthyActive (T2), DegradedSlow (T3)]:
    let mut ct = ChainTable {
        table_epoch: 1,
        ..ChainTable::default()
    };
    ct.targets.insert(
        TargetId(1),
        TargetInfo {
            target_id: TargetId(1),
            host_id: HostId(1),
            rack_id: RackId(1),
            endpoint: ep_slow.as_str().to_owned(),
            state: TargetState::HealthyActive,
            capacity_bytes: 1_000_000,
            free_bytes: 900_000,
            boot_instance_id: 1,
        },
    );
    ct.targets.insert(
        TargetId(2),
        TargetInfo {
            target_id: TargetId(2),
            host_id: HostId(2),
            rack_id: RackId(2),
            endpoint: ep_fast.as_str().to_owned(),
            state: TargetState::HealthyActive,
            capacity_bytes: 1_000_000,
            free_bytes: 900_000,
            boot_instance_id: 2,
        },
    );
    ct.targets.insert(
        TargetId(3),
        TargetInfo {
            target_id: TargetId(3),
            host_id: HostId(3),
            rack_id: RackId(3),
            endpoint: ep_deg.as_str().to_owned(),
            state: TargetState::DegradedSlow,
            capacity_bytes: 1_000_000,
            free_bytes: 900_000,
            boot_instance_id: 3,
        },
    );
    let entry = ChainEntry {
        chain_id: ChainId(1),
        chain_epoch: ChainEpoch(1),
        members: vec![TargetId(1), TargetId(2), TargetId(3)],
        tail_learner: None,
        read_only_degraded: false,
        last_serving: vec![TargetId(1), TargetId(2), TargetId(3)],
    };
    let cid = ChunkId::new(InodeId::new(zulufs_common::HomeShardId(0), 501).unwrap(), 0);

    for _ in 0..45 {
        let got = reader
            .read_chunk_hedged(
                &transport,
                &pool,
                &ct,
                &entry,
                cid,
                0,
                payload.len() as u32,
                0,
            )
            .await
            .unwrap();
        assert_eq!(got, payload);
    }

    let st = reader.stats();
    assert!(
        st.hedge_wins >= 1,
        "65ms slow primary must trigger at least 1 winning hedge: {st:?}"
    );
    assert!(
        st.total_hedges * 20 <= st.total_reads,
        "global <5% hedge budget must hold: {st:?}"
    );
    assert_eq!(
        degraded_hits.load(Ordering::Relaxed),
        0,
        "DegradedSlow replica must be avoided whenever HealthyActive peers exist"
    );
    assert_eq!(
        transport.peer_state(&ep_slow),
        PeerCircuitState::RdmaHealthy,
        "non-destructive spawned hedge must keep losing slow peer RdmaHealthy"
    );
    assert_eq!(
        transport.peer_state(&ep_fast),
        PeerCircuitState::RdmaHealthy
    );

    // 2. Chain with [Corrupt HealthyActive (T4), Fast HealthyActive (T2)] -> CRC mismatch failover!
    ct.targets.insert(
        TargetId(4),
        TargetInfo {
            target_id: TargetId(4),
            host_id: HostId(4),
            rack_id: RackId(4),
            endpoint: ep_corrupt.as_str().to_owned(),
            state: TargetState::HealthyActive,
            capacity_bytes: 1_000_000,
            free_bytes: 900_000,
            boot_instance_id: 4,
        },
    );
    let crc_entry = ChainEntry {
        chain_id: ChainId(2),
        chain_epoch: ChainEpoch(1),
        members: vec![TargetId(4), TargetId(2)],
        tail_learner: None,
        read_only_degraded: false,
        last_serving: vec![TargetId(4), TargetId(2)],
    };
    let reader_crc = HedgedReader::with_defaults();
    for _ in 0..4 {
        let got = reader_crc
            .read_chunk_hedged(
                &transport,
                &pool,
                &ct,
                &crc_entry,
                cid,
                0,
                payload.len() as u32,
                0,
            )
            .await
            .unwrap();
        assert_eq!(got, payload);
    }
    assert!(
        reader_crc.stats().crc_failovers >= 1,
        "corrupted CRC replica must trigger automatic failover to healthy peer"
    );

    // 3. A-P1-5: Chain with [Corrupt HealthyActive (T4), Good DegradedSlow (T3)] -> must fail
    //    over to `DegradedSlow` as a last-resort error tier instead of failing the read!
    let deg_fallback_entry = ChainEntry {
        chain_id: ChainId(3),
        chain_epoch: ChainEpoch(1),
        members: vec![TargetId(4), TargetId(3)],
        tail_learner: None,
        read_only_degraded: false,
        last_serving: vec![TargetId(4), TargetId(3)],
    };
    let reader_deg_fb = HedgedReader::with_defaults();
    let got_deg = reader_deg_fb
        .read_chunk_hedged(
            &transport,
            &pool,
            &ct,
            &deg_fallback_entry,
            cid,
            0,
            payload.len() as u32,
            0,
        )
        .await
        .unwrap();
    assert_eq!(got_deg, payload);
    assert!(
        degraded_hits.load(Ordering::Relaxed) >= 1,
        "sole HealthyActive CRC failure must fail over to live DegradedSlow replica"
    );

    t_fast.shutdown();
    t_slow.shutdown();
    t_deg.shutdown();
    t_corrupt.shutdown();
}
