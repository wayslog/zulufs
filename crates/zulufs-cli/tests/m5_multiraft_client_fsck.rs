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
    let hdr = zulufs_common::WireFrameHeader::new(
        zulufs_common::RpcOpCode::StorageWriteChunk as u16,
        zulufs_common::WIRE_FLAG_MUTATING,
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
            zulufs_common::encode_compact_bytes(&req).unwrap(),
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
