//! End-to-end M5 Step 5.3 test verifying `ZulufsClient` Multi-Raft sharding (per-shard
//! `SessionAgent` lease anchoring, merged multi-partition `readdir`, remote-partition read/write)
//! and online `zulufs fsck --repair` orphan chunk reclamation!

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use tempfile::TempDir;
use zulufs_cli::run_online_fsck;
use zulufs_client::{ZulufsClient, ZulufsClientConfig};
use zulufs_common::{
    ChainEpoch, ChainId, ChunkId, HomeShardId, HostId, InodeId, StorageWriteChunkReq, TargetId,
    WireWriteChecksums, dir_name_hash16,
};
use zulufs_io::IoDriver;
use zulufs_kv::MemoryEngine;
use zulufs_meta::{MetaServer, MetaServerConfig, PlacementConfig};
use zulufs_storage::{
    StorageRpcServer, StorageRpcServerConfig, StorageTarget, StorageTargetConfig,
};
use zulufs_transport::{DualModeConfig, DualModeTransport, EndpointAddr, TcpTransport};

#[tokio::test]
async fn m5_client_multiraft_merged_readdir_and_online_fsck_repair() {
    let dir = TempDir::new().unwrap();

    // 1. Start 2-shard MetaServer (`HomeShardId(0)` + `HomeShardId(1)`).
    let kv = Arc::new(MemoryEngine::new());
    let meta = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            placement: PlacementConfig {
                replication_factor: 1,
                ..PlacementConfig::default()
            },
            shards: vec![HomeShardId(0), HomeShardId(1)],
            background_sweep_interval: Duration::from_millis(50),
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
        if meta.placement().is_leader()
            && meta.namespace_shard(HomeShardId(0)).unwrap().is_leader()
            && meta.namespace_shard(HomeShardId(1)).unwrap().is_leader()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    meta.namespace_shard(HomeShardId(0))
        .unwrap()
        .bootstrap_root()
        .await
        .expect("bootstrap root");
    let ep_str = meta.endpoint().as_str().to_owned();
    for sh in [HomeShardId(0), HomeShardId(1)] {
        meta.placement()
            .register_shard(zulufs_common::PlacementRegisterShardReq {
                shard_id: sh,
                endpoints: vec![ep_str.clone()],
            })
            .await
            .expect("register shard");
    }

    // 2. Start 1 StorageTarget (automatically registers with PlacementGroup).
    let st_cfg = StorageTargetConfig::miniaturized_for_test(dir.path().join("st1"));
    let st_kv = Arc::new(MemoryEngine::new());
    let target = Arc::new(
        StorageTarget::open_with_kv(st_cfg, st_kv, IoDriver::with_default_portable().unwrap())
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
        Arc::clone(&target),
        zulufs_storage::Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
    )
    .await
    .expect("start storage rpc");
    let ct_resp = meta
        .placement()
        .get_chain_table()
        .await
        .expect("get chain table");
    let chain_id = ct_resp
        .chain_table
        .chains
        .keys()
        .next()
        .copied()
        .unwrap_or(ChainId(1));

    // 3. Connect ZulufsClient, create & pre-shard directory across Shard 0 + Shard 1!
    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect client");
    let sharded_dir = client
        .mkdir(InodeId::ROOT, "sharded_e2e", 0o755)
        .await
        .expect("mkdir")
        .inode_id;
    client
        .pre_shard_dir(sharded_dir, vec![HomeShardId(0), HomeShardId(1)])
        .await
        .expect("pre_shard_dir");

    // Create 12 files spanning BOTH Shard 0 and Shard 1 partitions, write data, and verify read-back!
    let mut saw_s0 = false;
    let mut saw_s1 = false;
    for i in 0..12u32 {
        let name = format!("file_{i:02}.bin");
        let payload = format!("hello-multiraft-payload-{i:02}").into_bytes();
        let (fh, attr) = client
            .create(sharded_dir, &name, 0o644, Some(payload.len() as u64))
            .await
            .expect("create in sharded dir");
        if attr.inode_id.home_shard() == HomeShardId(0) {
            saw_s0 = true;
        } else if attr.inode_id.home_shard() == HomeShardId(1) {
            saw_s1 = true;
        }
        // Per-shard SessionAgent lease must be anchored for the file's home shard!
        assert!(
            client
                .session()
                .is_locally_writable_for(attr.inode_id.home_shard())
        );
        client
            .pwrite(&fh, 0, &payload)
            .await
            .expect("pwrite across shards");
        client.close(&fh).await.expect("close");

        let looked = client
            .lookup(sharded_dir, &name)
            .await
            .expect("lookup across shards");
        assert_eq!(looked.inode_id, attr.inode_id);
        let read_back = client
            .pread(attr.inode_id, 0, payload.len())
            .await
            .expect("pread across shards");
        assert_eq!(read_back, payload);
    }
    assert!(
        saw_s0 && saw_s1,
        "expected files on both Shard 0 and Shard 1"
    );

    // Merged multi-partition `readdir` with small pagination (`limit = 5`) must visit ALL 12 entries
    // with ZERO duplicates and exact `local_dentry_count == 12`!
    let mut seen_names = Vec::new();
    let mut cursor = None;
    loop {
        let page = client
            .readdir(sharded_dir, cursor, 5)
            .await
            .expect("merged readdir");
        assert_eq!(page.local_dentry_count, 12);
        for e in page.entries {
            seen_names.push(String::from_utf8_lossy(&e.name).into_owned());
        }
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(seen_names.len(), 12);
    // Ensure hash16 monotonic ordering across partitions.
    for w in seen_names.windows(2) {
        assert!(
            dir_name_hash16(w[0].as_bytes()) <= dir_name_hash16(w[1].as_bytes()),
            "entries out of hash16 order: {} > {}",
            w[0],
            w[1]
        );
    }

    // 4. Plant an orphan chunk directly on StorageTarget (for a nonexistent InodeId on Shard 1)
    //    and verify online `run_online_fsck` detects it (dry-run) and reclaims ONLY the orphan (`--repair`)!
    let orphan_ino = InodeId::new(HomeShardId(1), 999_999).expect("valid inode id");
    let orphan_chunk = ChunkId::new(orphan_ino, 0);
    let data = vec![0xABu8; 4096];
    let csum = zulufs_common::crc32c_exact(&data);
    let transport = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
    let req = StorageWriteChunkReq {
        chain_id,
        chain_epoch: ChainEpoch(1),
        chunk_id: orphan_chunk,
        offset: 0,
        len: data.len() as u32,
        truncate_seq: 0,
        min_valid_truncate_seq: 0,
        commit_immediately: true,
        stream_id: 0,
        stream_base_offset: None,
        checksums: WireWriteChecksums {
            head_edge_crc32c: None,
            interior_block_crc32c: vec![csum],
            tail_edge_crc32c: None,
        },
        inline_data: Some(data),
        rma_window: None,
    };
    let cap_key =
        zulufs_common::derive_write_cap_signing_seed(&zulufs_common::default_node_auth_secret());
    let cap = zulufs_common::WriteCapToken::sign(
        &cap_key,
        orphan_ino,
        0,
        req.chain_id,
        0,
        0,
        0,
        None,
        zulufs_common::current_wall_ms().saturating_add(60_000),
    );
    let inner_payload = zulufs_common::encode_compact(&req).unwrap();
    let payload = bytes::Bytes::from(zulufs_common::prepend_write_cap(&cap, &inner_payload));
    let hdr = zulufs_common::WireFrameHeader::new(
        zulufs_common::RpcOpCode::StorageWriteChunk as u16,
        zulufs_common::WIRE_FLAG_MUTATING | zulufs_common::WIRE_FLAG_HAS_WRITE_CAP,
        transport.tcp().next_request_id(),
        ChainEpoch(1),
        zulufs_common::ChunkVersion::ZERO,
        0,
        0,
    );
    let _: bytes::Bytes = transport
        .call_rpc(
            &EndpointAddr::from(st_srv.endpoint().as_str()),
            hdr,
            payload,
        )
        .await
        .expect("plant orphan chunk");

    let dry = run_online_fsck(vec![meta.endpoint().clone()], false)
        .await
        .expect("fsck dry run");
    assert!(!dry.healthy);
    assert_eq!(dry.orphan_candidates.len(), 1);
    assert_eq!(dry.orphan_candidates[0].chunk_id, orphan_chunk);
    assert_eq!(dry.orphans_reclaimed, 0);

    let repaired = run_online_fsck(vec![meta.endpoint().clone()], true)
        .await
        .expect("fsck repair");
    assert!(repaired.healthy);
    assert_eq!(repaired.orphans_reclaimed, 1);

    // Re-running fsck confirms 0 orphans left and live files remain 100% intact!
    let clean = run_online_fsck(vec![meta.endpoint().clone()], false)
        .await
        .expect("fsck post-repair");
    assert!(clean.healthy);
    assert!(clean.orphan_candidates.is_empty());
    assert!(clean.storage_chunks_scanned >= 12);

    let sample_attr = client.lookup(sharded_dir, "file_00.bin").await.unwrap();
    let sample_data = client.pread(sample_attr.inode_id, 0, 64).await.unwrap();
    assert_eq!(sample_data, b"hello-multiraft-payload-00");

    client.shutdown();
    st_srv.shutdown();
    meta.shutdown().await;
}

#[tokio::test]
async fn m5_client_post_split_rmdir_and_ckpt_writer_abort_cleanup() {
    let dir = TempDir::new().unwrap();

    let kv = Arc::new(MemoryEngine::new());
    let meta = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            placement: PlacementConfig {
                replication_factor: 1,
                ..PlacementConfig::default()
            },
            shards: vec![HomeShardId(0), HomeShardId(1)],
            background_sweep_interval: Duration::from_millis(50),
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
        if meta.placement().is_leader()
            && meta.namespace_shard(HomeShardId(0)).unwrap().is_leader()
            && meta.namespace_shard(HomeShardId(1)).unwrap().is_leader()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let s0 = meta.namespace_shard(HomeShardId(0)).unwrap();
    s0.bootstrap_root().await.expect("bootstrap root");
    let ep_str = meta.endpoint().as_str().to_owned();
    for sh in [HomeShardId(0), HomeShardId(1)] {
        meta.placement()
            .register_shard(zulufs_common::PlacementRegisterShardReq {
                shard_id: sh,
                endpoints: vec![ep_str.clone()],
            })
            .await
            .expect("register shard");
    }

    let st_cfg = StorageTargetConfig::miniaturized_for_test(dir.path().join("st1"));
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
    for _ in 0..50 {
        let ct = meta.placement().get_chain_table().await.unwrap();
        if !ct.chain_table.chains.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect client");

    // 1. Create parent `/work` on Shard 0, prime `client`'s `RouterCache` (`epoch = 1 -> Shard 0`),
    //    and create an empty subdir whose hash falls in `[0x8000..=0xFFFF]`.
    let work_dir = client
        .mkdir(InodeId::ROOT, "work", 0o755)
        .await
        .expect("mkdir work")
        .inode_id;
    let upper_sub = (0u32..)
        .map(|i| format!("sub_upper_{i}"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 0x8000)
        .unwrap();
    client
        .mkdir(work_dir, &upper_sub, 0o755)
        .await
        .expect("mkdir upper_sub");

    // Also open a `CheckpointWriter` inside `work_dir` BEFORE splitting `work_dir`, choosing
    // `tmp_name` so `dir_name_hash16(tmp_name) >= 0x8000` (migrating to Shard 1 upon split!).
    let upper_tmp_name = (0u32..)
        .map(|i| format!("model_step_{i}.safetensors.tmp"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 0x8000)
        .unwrap();
    let mut cw = client
        .create_checkpoint_writer(work_dir, &upper_tmp_name, 0o644, Some(4096), 2)
        .await
        .expect("create_checkpoint_writer");
    cw.write(&vec![0xAB; 4096]).await.expect("write ckpt bytes");

    // 2. Split `work_dir` `[0x8000..=0xFFFF]` from Shard 0 -> Shard 1 behind `client`'s cached `DirMeta`!
    s0.split_dir_subrange(zulufs_common::SplitDirSubrangeReq {
        dir_ino: work_dir,
        dest_shard: HomeShardId(1),
    })
    .await
    .expect("split work_dir to Shard 1");

    // 3. `client.rmdir(work_dir, &upper_sub)` holds stale `epoch = 1 -> Shard 0`: Shard 0 MUST
    //    return `StaleDirPartitionEpoch` (NOT `EntryNotFound`!), causing `client` to refresh
    //    `DirMeta` and delete `upper_sub` on Shard 1 cleanly!
    client
        .rmdir(work_dir, &upper_sub)
        .await
        .expect("post-split client rmdir with stale RouterCache must succeed");

    // 4. Abort the open `CheckpointWriter`: `.tmp` migrated to Shard 1 MUST be unlinked
    //    cleanly via `StaleDirPartitionEpoch` retry inside `CheckpointWriter::abort`!
    cw.abort()
        .await
        .expect("abort checkpoint writer after split");

    let post_abort_rd = client
        .readdir(work_dir, None, 100)
        .await
        .expect("readdir after rmdir and ckpt abort");
    assert!(
        post_abort_rd.entries.is_empty(),
        "expected 0 leftover entries after post-split rmdir + CheckpointWriter::abort, found {:?}",
        post_abort_rd.entries
    );
    assert_eq!(post_abort_rd.local_dentry_count, 0);

    client.shutdown();
    st_srv.shutdown();
    meta.shutdown().await;
}

#[tokio::test]
async fn m5_dedicated_shard_follower_discovery_dead_first_seed_and_router_leader_failover() {
    use std::time::Instant;

    // Pick a guaranteed-dead port for `remote_seeds[0]`.
    let dead_ep = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap().to_string();
        drop(l);
        EndpointAddr::from(addr.as_str())
    };

    // 1. Start 3-node HA Node Set A (`host_placement = true`, `HomeShardId(0)`).
    let mk_node_a = |nid: u64| async move {
        MetaServer::start(
            MetaServerConfig {
                node_id: nid,
                bind_addr: "127.0.0.1:0".into(),
                shards: vec![HomeShardId(0)],
                host_placement: true,
                election_timeout_min_ms: 150,
                election_timeout_max_ms: 300,
                heartbeat_interval_ms: 50,
                background_sweep_interval: Duration::from_millis(80),
                ..MetaServerConfig::default()
            },
            Arc::new(MemoryEngine::new()),
        )
        .await
        .expect("start node set A member")
    };
    let a1 = mk_node_a(1).await;
    let a2 = mk_node_a(2).await;
    let a3 = mk_node_a(3).await;
    let mut mem_a = BTreeMap::new();
    mem_a.insert(1, a1.endpoint().clone());
    mem_a.insert(2, a2.endpoint().clone());
    mem_a.insert(3, a3.endpoint().clone());
    a1.initialize_cluster(mem_a).await.expect("init node set A");
    let nodes_a = [Arc::clone(&a1), Arc::clone(&a2), Arc::clone(&a3)];

    let find_placement_leader = |list: &[Arc<MetaServer<MemoryEngine>>]| {
        let owned = list.to_vec();
        async move {
            let dl = Instant::now() + Duration::from_secs(8);
            loop {
                if let Some(l) = owned.iter().find(|n| n.placement().is_leader()).cloned()
                    && owned
                        .iter()
                        .any(|n| n.namespace_shard(HomeShardId(0)).unwrap().is_leader())
                {
                    return l;
                }
                assert!(
                    Instant::now() < dl,
                    "timed out waiting for PlacementGroup leader"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    };
    let p_leader1 = find_placement_leader(&nodes_a).await;
    for n in &nodes_a {
        if n.namespace_shard(HomeShardId(0)).unwrap().is_leader() {
            n.namespace_shard(HomeShardId(0))
                .unwrap()
                .bootstrap_root()
                .await
                .expect("bootstrap root on Node Set A");
            break;
        }
    }
    let a_eps: Vec<String> = nodes_a
        .iter()
        .map(|n| n.endpoint().as_str().to_owned())
        .collect();
    p_leader1
        .placement()
        .register_shard(zulufs_common::PlacementRegisterShardReq {
            shard_id: HomeShardId(0),
            endpoints: a_eps,
        })
        .await
        .expect("register shard 0");

    // 2. Start 3-node HA Dedicated Node Set B (`host_placement = false`, `HomeShardId(1)`)
    //    with `dead_ep` placed FIRST in `placement_endpoints` (`remote_seeds[0]`)!
    let placement_seeds = vec![
        dead_ep.clone(),
        a1.endpoint().clone(),
        a2.endpoint().clone(),
        a3.endpoint().clone(),
    ];
    let mk_node_b = |nid: u64| {
        let pseeds = placement_seeds.clone();
        async move {
            MetaServer::start(
                MetaServerConfig {
                    node_id: nid,
                    bind_addr: "127.0.0.1:0".into(),
                    shards: vec![HomeShardId(1)],
                    host_placement: false,
                    placement_endpoints: pseeds,
                    election_timeout_min_ms: 150,
                    election_timeout_max_ms: 300,
                    heartbeat_interval_ms: 50,
                    background_sweep_interval: Duration::from_millis(80),
                    ..MetaServerConfig::default()
                },
                Arc::new(MemoryEngine::new()),
            )
            .await
            .expect("start node set B member")
        }
    };
    let b1 = mk_node_b(1).await;
    let b2 = mk_node_b(2).await;
    let b3 = mk_node_b(3).await;
    let mut mem_b = BTreeMap::new();
    mem_b.insert(1, b1.endpoint().clone());
    mem_b.insert(2, b2.endpoint().clone());
    mem_b.insert(3, b3.endpoint().clone());
    b1.initialize_cluster(mem_b).await.expect("init node set B");
    let nodes_b = [Arc::clone(&b1), Arc::clone(&b2), Arc::clone(&b3)];

    let dl_b = Instant::now() + Duration::from_secs(8);
    let b_leader1 = loop {
        if let Some(l) = nodes_b
            .iter()
            .find(|n| n.namespace_shard(HomeShardId(1)).unwrap().is_leader())
            .cloned()
        {
            break l;
        }
        assert!(
            Instant::now() < dl_b,
            "timed out waiting for Shard 1 leader"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let b_follower = nodes_b
        .iter()
        .find(|n| n.node_id() != b_leader1.node_id())
        .cloned()
        .unwrap();

    // 3. Connect `ZulufsClient` seeded EXCLUSIVELY with `b_follower` (`host_placement == false`
    //    follower whose `remote_seeds[0]` is `dead_ep`!).
    let client =
        ZulufsClient::connect(ZulufsClientConfig::new(vec![b_follower.endpoint().clone()]))
            .await
            .expect(
                "client seeded only with dedicated shard follower must discover PlacementGroup",
            );
    let dl_map = Instant::now() + Duration::from_secs(5);
    let mut smap = client.get_shard_map().await.expect("get_shard_map");
    while Instant::now() < dl_map && smap.len() < 2 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        smap = client.get_shard_map().await.expect("refresh shard_map");
    }
    assert_eq!(smap.len(), 2);

    // Prime `st.namespace_leaders` for BOTH Shard 0 and Shard 1 via pre-sharded directory creates!
    let dir_ino = client
        .mkdir(InodeId::ROOT, "ha_discovery_dir", 0o755)
        .await
        .expect("mkdir on Shard 0")
        .inode_id;
    for n in &nodes_a {
        if n.namespace_shard(HomeShardId(0)).unwrap().is_leader() {
            n.namespace_shard(HomeShardId(0))
                .unwrap()
                .split_dir_subrange(zulufs_common::SplitDirSubrangeReq {
                    dir_ino,
                    dest_shard: HomeShardId(1),
                })
                .await
                .expect("split to Shard 1");
            break;
        }
    }
    let s1_dir_name = (0u32..)
        .map(|i| format!("s1_sub_{i}"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 0x8000)
        .unwrap();
    client
        .mkdir(dir_ino, &s1_dir_name, 0o755)
        .await
        .expect("mkdir on Shard 1 primes st.namespace_leaders[1]");

    // 4. Kill `p_leader1` on Node Set A! Both `client`'s `RouterCache.placement_leader` AND
    //    Node Set B's `remote_leader_hint` now point to a dead `TransportClosed` endpoint!
    let killed_a = p_leader1.node_id();
    p_leader1.shutdown().await;
    let survivors_a: Vec<_> = nodes_a
        .iter()
        .filter(|n| n.node_id() != killed_a)
        .cloned()
        .collect();
    let _p_leader2 = find_placement_leader(&survivors_a).await;

    // Client (`RouterCache::call_meta_inner`) MUST clear `st.placement_leader` on `TransportClosed`,
    // and `b_leader1`/`b_follower` MUST invalidate their stale `remote_leader_hint` and redirect to `_p_leader2`!
    let smap_after_p_failover = client
        .get_shard_map()
        .await
        .expect("get_shard_map must recover after PlacementGroup leader crash");
    assert_eq!(smap_after_p_failover.len(), 2);

    // 5. Kill `b_leader1` on Node Set B! `client`'s `st.namespace_leaders[&HomeShardId(1)]` now hits
    //    `TransportClosed` and MUST be cleared so subsequent Shard 1 operations fail over to the new Shard 1 leader!
    let killed_b = b_leader1.node_id();
    b_leader1.shutdown().await;
    let survivors_b: Vec<_> = nodes_b
        .iter()
        .filter(|n| n.node_id() != killed_b)
        .cloned()
        .collect();
    let dl_b2 = Instant::now() + Duration::from_secs(8);
    loop {
        if survivors_b
            .iter()
            .any(|n| n.namespace_shard(HomeShardId(1)).unwrap().is_leader())
        {
            break;
        }
        assert!(
            Instant::now() < dl_b2,
            "timed out waiting for new Shard 1 leader"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let s1_dir_name_2 = (0u32..)
        .map(|i| format!("s1_post_failover_{i}"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 0x8000)
        .unwrap();
    client
        .mkdir(dir_ino, &s1_dir_name_2, 0o755)
        .await
        .expect("Shard 1 mkdir must clear dead namespace_leader on TransportClosed and fail over");

    // 6. Connect a brand-new `cold_client` seeded with `[survivor_a, dead_ep]` (trailing dead seed!)
    //    WITHOUT calling `get_shard_map()` first, and immediately issue a Shard 1 `mkdir`:
    //    `RouterCache::call_meta_shard` MUST refresh `shard_routes` for uncached `HomeShardId(1)`
    //    without letting the trailing `dead_ep` `TransportClosed` mask `"is not hosted on this"`!
    let cold_client = ZulufsClient::connect(ZulufsClientConfig::new(vec![
        survivors_a[0].endpoint().clone(),
        dead_ep,
    ]))
    .await
    .expect("connect cold client with trailing dead seed");
    let t_cold = Instant::now();
    let s1_dir_name_3 = (0u32..)
        .map(|i| format!("s1_cold_route_{i}"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 0x8000)
        .unwrap();
    cold_client
        .mkdir(dir_ino, &s1_dir_name_3, 0o755)
        .await
        .expect("cold client with trailing dead seed must auto-discover dedicated Shard 1 route");
    assert!(
        t_cold.elapsed() < Duration::from_secs(2),
        "cold client Shard 1 discovery took {:?} (must not spin 35 retries on trailing dead seed)",
        t_cold.elapsed()
    );
    cold_client.shutdown();

    client.shutdown();
    for n in survivors_b {
        n.shutdown().await;
    }
    for n in survivors_a {
        n.shutdown().await;
    }
}
