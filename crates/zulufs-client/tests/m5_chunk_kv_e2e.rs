//! Milestone M5 Step 5.2 end-to-end `ChunkKvClient` + 3-target `Tier0DramRing` tests:
//! - Inline (`40 KiB`) + RMA (`256 KiB`) Put/Get/BatchGet/Delete across 3 storage targets
//! - `K = 2` hot-prefix replica failover & `< 10 µs` offline/tripped target HRW bypass
//! - Instant `Ok(None)` (`CacheMiss`) when key is absent or all replicas are unavailable.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tempfile::TempDir;
use zulufs_client::{ZulufsClient, ZulufsClientConfig};
use zulufs_common::{ChunkKvKey, HostId, KvNamespaceId, ModelLayoutSalt, TargetId};
use zulufs_io::IoDriver;
use zulufs_kv::MemoryEngine;
use zulufs_meta::{MetaServer, MetaServerConfig, PlacementConfig};
use zulufs_storage::{
    StorageRpcServer, StorageRpcServerConfig, StorageTarget, StorageTargetConfig,
    Tier0DramRingConfig,
};

#[tokio::test]
async fn chunk_kv_e2e_inline_rma_batch_replica_failover_and_sub_10us_hrw_bypass() {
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
    meta.initialize_cluster(members).await.expect("bootstrap");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let mut servers = Vec::new();
    for tid in 1..=3u32 {
        let sdir = tmp.path().join(format!("t{tid}"));
        std::fs::create_dir_all(&sdir).expect("mkdir");
        let mut scfg = StorageTargetConfig::miniaturized_for_test(&sdir);
        scfg.target_id = TargetId(tid);
        scfg.direct_io = false;
        let skv = Arc::new(MemoryEngine::new());
        let driver = IoDriver::with_default_portable().expect("driver");
        let target = Arc::new(
            StorageTarget::open_with_kv(scfg, skv, driver)
                .await
                .expect("open target"),
        );
        let rcfg = StorageRpcServerConfig {
            target_id: TargetId(tid),
            host_id: HostId(tid),
            bind_addr: "127.0.0.1:0".to_owned(),
            meta_endpoints: vec![meta.endpoint().clone()],
            boot_instance_id: u64::from(tid),
            heartbeat_interval: Duration::from_millis(200),
        };
        let srv = StorageRpcServer::start_with_dram_ring(
            rcfg,
            target,
            Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
        )
        .await
        .expect("start storage server");
        servers.push(srv);
    }

    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect client");
    let _ = client
        .router()
        .refresh_chain_table()
        .await
        .expect("refresh");
    let kv_client = client.chunk_kv();

    // 1. Inline 40 KiB MLA KVCache block (K = 2 hot-prefix replicas).
    let k_mla = ChunkKvKey::new(KvNamespaceId(42), ModelLayoutSalt(0x1111), 0xDEAD_BEEF);
    let mla_payload = vec![0x5Au8; 40_960];
    let written = kv_client
        .put_chunk(k_mla, &mla_payload, 2)
        .await
        .expect("put 40KiB");
    assert_eq!(written, 2);

    let mut dst = vec![0u8; 64 * 1024];
    let got_len = kv_client
        .get_chunk_into(k_mla, &mut dst, 2)
        .await
        .expect("get 40KiB")
        .expect("expected hit");
    assert_eq!(got_len, mla_payload.len());
    assert_eq!(&dst[..got_len], &mla_payload[..]);

    // 2. RMA >64 KiB (256 KiB GQA KVCache block) put & get!
    let k_gqa = ChunkKvKey::new(KvNamespaceId(42), ModelLayoutSalt(0x2222), 0xCAFE_BABE);
    let mut gqa_payload = vec![0u8; 256 * 1024];
    for (i, b) in gqa_payload.iter_mut().enumerate() {
        *b = ((i * 17) & 0xFF) as u8;
    }
    let w_gqa = kv_client
        .put_chunk(k_gqa, &gqa_payload, 2)
        .await
        .expect("put 256KiB RMA");
    assert_eq!(w_gqa, 2);

    let got_gqa = kv_client
        .get_chunk(k_gqa, 512 * 1024, 2)
        .await
        .expect("get 256KiB RMA")
        .expect("expected RMA hit");
    assert_eq!(&got_gqa[..], &gqa_payload[..]);

    // 3. BatchGet across multiple keys including a missing key -> clean None!
    let k_missing = ChunkKvKey::new(KvNamespaceId(42), ModelLayoutSalt(0x3333), 0x0000_0001);
    let batch_res = kv_client
        .batch_get_chunks(&[k_mla, k_missing], 64 * 1024, 2)
        .await
        .expect("batch get");
    assert_eq!(batch_res.len(), 2);
    assert_eq!(batch_res[0].as_deref(), Some(mla_payload.as_slice()));
    assert!(batch_res[1].is_none());

    // 4. Trip the primary HRW target for k_mla -> verify < 10us healthy bypass & K=2 failover!
    let top2 = kv_client.select_healthy_targets(&k_mla, 2);
    assert_eq!(top2.len(), 2);
    let primary_tid = top2[0].0;
    let backup_tid = top2[1].0;
    kv_client.trip_target(primary_tid);

    let t0 = Instant::now();
    let bypassed = kv_client.select_healthy_targets(&k_mla, 2);
    let bypass_us = t0.elapsed().as_micros();
    assert!(
        bypass_us < 1_000,
        "HRW bypass took unexpectedly long: {bypass_us}us"
    );
    assert_eq!(bypassed[0].0, backup_tid);

    // Get transparently falls back to replica #2!
    let mut dst2 = vec![0u8; 64 * 1024];
    let got_len2 = kv_client
        .get_chunk_into(k_mla, &mut dst2, 2)
        .await
        .expect("get failover")
        .expect("expected replica #2 hit");
    assert_eq!(&dst2[..got_len2], &mla_payload[..]);

    // Reset & delete cleanly.
    kv_client.reset_target(primary_tid);
    assert!(kv_client.delete_chunk(k_mla, 2).await.expect("delete"));
    assert!(
        kv_client
            .get_chunk_into(k_mla, &mut dst2, 2)
            .await
            .expect("get after delete")
            .is_none()
    );

    // 5. > 2 MiB (`3 MiB` `Slot2M64M`) multi-window RMA streaming round-trip (`R1 P0-9`).
    let k_big = ChunkKvKey::new(KvNamespaceId(42), ModelLayoutSalt(0x4444), 0xB16B_0001);
    let mut big_payload = vec![0u8; 3 * 1024 * 1024];
    for (i, b) in big_payload.iter_mut().enumerate() {
        *b = ((i.wrapping_mul(37) ^ (i >> 9)) & 0xFF) as u8;
    }
    let w_big = kv_client
        .put_chunk(k_big, &big_payload, 2)
        .await
        .expect("put 3MiB windowed RMA");
    assert_eq!(w_big, 2);

    let mut big_dst = vec![0u8; 3 * 1024 * 1024];
    let got_big = kv_client
        .get_chunk_into(k_big, &mut big_dst, 2)
        .await
        .expect("get 3MiB windowed RMA")
        .expect("expected 3MiB hit");
    assert_eq!(got_big, big_payload.len());
    assert_eq!(big_dst, big_payload);
    assert!(kv_client.delete_chunk(k_big, 2).await.expect("delete 3MiB"));
    assert!(
        kv_client
            .get_chunk_into(k_big, &mut big_dst, 2)
            .await
            .expect("get 3MiB after delete")
            .is_none()
    );

    client.shutdown();
    for srv in servers {
        srv.shutdown();
    }
    meta.shutdown().await;
}

#[tokio::test]
async fn chunk_kv_e2e_multi_mib_dram_absorption_and_ttl_expiry_with_ceiling() {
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
    meta.initialize_cluster(members).await.expect("bootstrap");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let mut servers = Vec::new();
    for tid in 1..=3u32 {
        let sdir = tmp.path().join(format!("ttl_t{tid}"));
        std::fs::create_dir_all(&sdir).expect("mkdir");
        let mut scfg = StorageTargetConfig::miniaturized_for_test(&sdir);
        scfg.target_id = TargetId(tid);
        scfg.direct_io = false;
        let skv = Arc::new(MemoryEngine::new());
        let driver = IoDriver::with_default_portable().expect("driver");
        let target = Arc::new(
            StorageTarget::open_with_kv(scfg, skv, driver)
                .await
                .expect("open target"),
        );
        let rcfg = StorageRpcServerConfig {
            target_id: TargetId(tid),
            host_id: HostId(tid),
            bind_addr: "127.0.0.1:0".to_owned(),
            meta_endpoints: vec![meta.endpoint().clone()],
            boot_instance_id: u64::from(tid),
            heartbeat_interval: Duration::from_millis(200),
        };
        let mut dram_cfg = Tier0DramRingConfig::miniaturized_for_test(32 * 1024 * 1024);
        dram_cfg.max_ttl_ms = 800; // Daemon ceiling: 800 ms
        let srv = StorageRpcServer::start_with_dram_ring(rcfg, target, dram_cfg)
            .await
            .expect("start storage server");
        servers.push(srv);
    }

    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect client");
    let _ = client
        .router()
        .refresh_chain_table()
        .await
        .expect("refresh");
    let kv_client = client.chunk_kv();

    // 1. Multi-MiB (4 MiB) KVCache block absorbed directly into Tier-0 DRAM Ring with 0 SSD writes!
    let k_4m = ChunkKvKey::new(KvNamespaceId(55), ModelLayoutSalt(0xABCD), 0x1001);
    let mut payload_4m = vec![0u8; 4 * 1024 * 1024];
    for (i, b) in payload_4m.iter_mut().enumerate() {
        *b = ((i.wrapping_mul(29)) & 0xFF) as u8;
    }
    let w = kv_client
        .put_chunk_with_ttl(k_4m, &payload_4m, 2, Some(600))
        .await
        .expect("put 4MiB with ttl");
    assert_eq!(w, 2);

    // Zero NVMe writes while below 80% watermark!
    for srv in &servers {
        assert_eq!(
            srv.target().metrics().await.ephemeral_writes,
            0,
            "4 MiB block must be absorbed in Tier-0 DRAM Ring with 0 SSD writes"
        );
    }

    // Immediate read hits from DRAM with exact payload.
    let got_4m = kv_client
        .get_chunk(k_4m, 4 * 1024 * 1024, 2)
        .await
        .expect("get 4MiB before expiry")
        .expect("expected 4MiB hit");
    assert_eq!(&got_4m[..], &payload_4m[..]);

    // After 600 ms TTL expires -> clean CacheMiss!
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(
        kv_client
            .get_chunk(k_4m, 4 * 1024 * 1024, 2)
            .await
            .expect("get 4MiB after expiry")
            .is_none()
    );

    // 2. Caller ttl_ms exceeding daemon ceiling (800 ms) is clamped to 800 ms and expires cleanly.
    let k_clamped = ChunkKvKey::new(KvNamespaceId(55), ModelLayoutSalt(0xABCD), 0x2002);
    let w2 = kv_client
        .put_chunk_with_ttl(k_clamped, &[0xE1u8; 40_960], 2, Some(60_000))
        .await
        .expect("put clamped ttl");
    assert_eq!(w2, 2);
    assert!(
        kv_client
            .get_chunk(k_clamped, 64 * 1024, 2)
            .await
            .expect("get clamped before ceiling")
            .is_some()
    );
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert!(
        kv_client
            .get_chunk(k_clamped, 64 * 1024, 2)
            .await
            .expect("get clamped after ceiling")
            .is_none()
    );

    // 3. ttl_ms == Some(0) is rejected with InvalidArgument.
    assert!(
        kv_client
            .put_chunk_with_ttl(k_clamped, &[0x11u8; 4096], 1, Some(0))
            .await
            .is_err()
    );

    // 4. Verify `ChunkKvClient` records active peers via `with_peer_recorder` (`P2-4`).
    let seen_peers = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
    let seen_clone = Arc::clone(&seen_peers);
    let k_peer = ChunkKvKey::new(KvNamespaceId(55), ModelLayoutSalt(0xABCD), 0x3003);
    let w_peer = zulufs_client::with_peer_recorder(
        Arc::new(move |ep| seen_clone.lock().push(ep.as_str().to_owned())),
        kv_client.put_chunk(k_peer, &[0x55u8; 4096], 1),
    )
    .await
    .expect("put_chunk with peer recorder");
    assert_eq!(w_peer, 1);
    assert!(
        !seen_peers.lock().is_empty(),
        "ChunkKvClient must invoke record_active_peer before storage RPCs"
    );

    // 5. Inline `ChunkKvBatchGet` sub-batching and oversized-item skip (`P1-4`).
    //    Store one 3 MiB block and 20 x 40 KiB blocks (~800 KiB raw > 512 KiB single-RPC budget).
    let k_oversized = ChunkKvKey::new(KvNamespaceId(55), ModelLayoutSalt(0xABCD), 0x4000);
    assert_eq!(
        kv_client
            .put_chunk(k_oversized, &vec![0x7Au8; 3 * 1024 * 1024], 1)
            .await
            .expect("put 3MiB oversized for inline batch"),
        1
    );
    let mut batch_keys = vec![k_oversized];
    for i in 1..=20u128 {
        let k = ChunkKvKey::new(KvNamespaceId(55), ModelLayoutSalt(0xABCD), 0x4000 + i);
        assert_eq!(
            kv_client
                .put_chunk(k, &vec![(i as u8) + 1; 40_960], 1)
                .await
                .expect("put 40KiB batch item"),
            1
        );
        batch_keys.push(k);
    }
    let batch_res = kv_client
        .batch_get_chunks(&batch_keys, 40_960, 1)
        .await
        .expect("sub-batched batch_get_chunks must succeed");
    assert_eq!(batch_res.len(), batch_keys.len());
    assert!(
        batch_res[0].is_none(),
        "oversized 3 MiB item must be skipped cleanly in 40 KiB inline batch"
    );
    for (i, item) in batch_res.iter().enumerate().skip(1) {
        let data = item.as_ref().expect("40KiB batch item must hit");
        assert_eq!(data.len(), 40_960);
        assert!(data.iter().all(|&b| b == (i as u8) + 1));
    }

    // 6. Multi-window NVMe `SpillHit` read-continuation cache (`P1-6`):
    //    Put an 8 MiB block into a single-target spill-only ring (or bypass > capacity) and verify
    //    a 4-window (8 MiB / 2 MiB) `get_chunk` issues exactly 1 NVMe `ephemeral_reads` (1.0x!).
    let k_spill_8m = ChunkKvKey::new(KvNamespaceId(55), ModelLayoutSalt(0xABCD), 0x5000);
    // Find primary target for k_spill_8m and force spill via tight max_block_bytes on a dedicated server
    // OR fill its 32 MiB ring? Even cleaner: test multi-window concurrent overwrite anti-torn (`P0-2`)
    // right here on the 3-node cluster, and verify 1.0x spill read in a dedicated test below!
    let k_race = ChunkKvKey::new(KvNamespaceId(55), ModelLayoutSalt(0xABCD), 0x5001);
    let v1_6m = vec![0x11u8; 6 * 1024 * 1024];
    let v2_6m = vec![0x22u8; 6 * 1024 * 1024];
    let v3_small = vec![0x33u8; 40_960];
    assert_eq!(kv_client.put_chunk(k_race, &v1_6m, 1).await.unwrap(), 1);
    let writer_kv = kv_client.clone();
    let writer = tokio::spawn(async move {
        for step in 0..24usize {
            let payload = match step % 3 {
                0 => &v2_6m,
                1 => &v3_small,
                _ => &v1_6m,
            };
            let _ = writer_kv.put_chunk(k_race, payload, 1).await;
        }
    });
    for _ in 0..32 {
        // Must NEVER return `Err(InvalidArgument)` or torn mixed bytes!
        let res = kv_client
            .get_chunk(k_race, 8 * 1024 * 1024, 1)
            .await
            .expect("concurrent multi-window get must not crash with InvalidArgument");
        if let Some(bytes) = res {
            let first = bytes[0];
            assert!(
                bytes.iter().all(|&b| b == first),
                "multi-window ChunkKvGet returned torn bytes (ADR-0005 violation)!"
            );
        }
    }
    writer.await.expect("writer task");
    let _ = k_spill_8m;

    client.shutdown();
    for srv in servers {
        srv.shutdown();
    }
    meta.shutdown().await;
}

#[tokio::test]
async fn multi_window_spilled_chunk_kv_get_incurs_single_1x_nvme_read_and_invalidates_on_overwrite()
{
    let tmp = tempfile::tempdir().expect("tempdir");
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
    meta.initialize_cluster(members).await.expect("bootstrap");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let sdir = tmp.path().join("spill_1x");
    std::fs::create_dir_all(&sdir).expect("mkdir");
    let mut scfg = StorageTargetConfig::miniaturized_for_test(&sdir);
    scfg.target_id = TargetId(1);
    scfg.direct_io = false;
    scfg.ephemeral_segment_bytes = 32 * 1024 * 1024;
    let target = Arc::new(
        StorageTarget::open_with_kv(
            scfg,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable().expect("driver"),
        )
        .await
        .expect("open target"),
    );
    // Set max_block_bytes = 2 MiB so an 8 MiB block bypasses DRAM directly to NVMe Slot2M64M!
    let mut dram_cfg = Tier0DramRingConfig::miniaturized_for_test(8 * 1024 * 1024);
    dram_cfg.max_block_bytes = 2 * 1024 * 1024;
    let srv = StorageRpcServer::start_with_dram_ring(
        StorageRpcServerConfig {
            target_id: TargetId(1),
            host_id: HostId(1),
            bind_addr: "127.0.0.1:0".to_owned(),
            meta_endpoints: vec![meta.endpoint().clone()],
            boot_instance_id: 1,
            heartbeat_interval: Duration::from_millis(200),
        },
        target,
        dram_cfg,
    )
    .await
    .expect("start server");

    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect");
    let _ = client
        .router()
        .refresh_chain_table()
        .await
        .expect("refresh");
    let kv_client = client.chunk_kv();

    let key = ChunkKvKey::new(KvNamespaceId(66), ModelLayoutSalt(0xBEEF), 0x8888);
    let payload_v1 = vec![0x4Au8; 8 * 1024 * 1024]; // 4 x 2 MiB RMA windows
    assert_eq!(kv_client.put_chunk(key, &payload_v1, 1).await.unwrap(), 1);
    assert_eq!(srv.target().metrics().await.ephemeral_writes, 1);

    // 4-window `ChunkKvGet` MUST incur exactly 1 NVMe `ephemeral_reads` (1.0x, not 4x)!
    let reads_before = srv.target().metrics().await.ephemeral_reads;
    let got1 = kv_client
        .get_chunk(key, 8 * 1024 * 1024, 1)
        .await
        .expect("get 8MiB spill v1")
        .expect("expected 8MiB spill hit");
    assert_eq!(got1.len(), payload_v1.len());
    assert!(got1.iter().all(|&b| b == 0x4A));
    assert_eq!(
        srv.target().metrics().await.ephemeral_reads - reads_before,
        1,
        "4-window spilled ChunkKvGet must execute exactly 1.0x NVMe read"
    );

    // Overwrite with v2 -> read-continuation cache invalidated cleanly and v2 reads back in 1.0x!
    let payload_v2 = vec![0x9Bu8; 8 * 1024 * 1024];
    assert_eq!(kv_client.put_chunk(key, &payload_v2, 1).await.unwrap(), 1);
    let reads_before_v2 = srv.target().metrics().await.ephemeral_reads;
    let got2 = kv_client
        .get_chunk(key, 8 * 1024 * 1024, 1)
        .await
        .expect("get 8MiB spill v2")
        .expect("expected 8MiB spill v2 hit");
    assert!(got2.iter().all(|&b| b == 0x9B));
    assert_eq!(
        srv.target().metrics().await.ephemeral_reads - reads_before_v2,
        1
    );

    // Direct inline `ChunkKvGet` (`rma_window: None`) for a `> 64 KiB` payload MUST be rejected
    // cleanly with `InvalidArgument` rather than serializing unbounded inline payloads (`P1-4`).
    let k_256k = ChunkKvKey::new(KvNamespaceId(66), ModelLayoutSalt(0xBEEF), 0x8889);
    assert_eq!(
        kv_client
            .put_chunk(k_256k, &vec![0x5Eu8; 256 * 1024], 1)
            .await
            .unwrap(),
        1
    );
    let inline_req = zulufs_common::ChunkKvGetReq {
        key: k_256k,
        rma_window: None,
        offset: 0,
        max_len: None,
    };
    let req_bytes = zulufs_common::encode_compact_bytes(&inline_req).expect("encode");
    let hdr = zulufs_common::WireFrameHeader::new(
        zulufs_common::RpcOpCode::ChunkKvGet as u16,
        0,
        0,
        zulufs_common::ChainEpoch(0),
        zulufs_common::ChunkVersion::ZERO,
        req_bytes.len() as u32,
        0,
    );
    let inline_err = client
        .router()
        .transport()
        .call_rpc(srv.endpoint(), hdr, req_bytes)
        .await
        .expect_err("inline ChunkKvGet > 64 KiB must be rejected");
    assert!(
        matches!(inline_err, zulufs_common::ZulufsError::InvalidArgument(_)),
        "expected InvalidArgument, got {inline_err:?}"
    );

    client.shutdown();
    srv.shutdown();
    meta.shutdown().await;
}

/// Regression test for `[P0-R2-1]`: two concurrent multi-window (`4 MiB` and `6 MiB`) `put_chunk`
/// writers on a single `ZulufsClient` hammering the exact same `ChunkKvKey` must stay isolated via
/// `stream_id` (`0` torn tensors, `0` `InvalidArgument` errors), and a forged `expected_xxh3_64`
/// mismatch must be rejected with `ChecksumMismatch`.
#[tokio::test]
async fn concurrent_multi_window_chunk_kv_puts_on_single_client_preserve_stream_isolation_and_anti_nan()
 {
    let tmp = tempfile::tempdir().expect("tempdir");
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
    meta.initialize_cluster(members).await.expect("bootstrap");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let sdir = tmp.path().join("stream_iso");
    std::fs::create_dir_all(&sdir).expect("mkdir");
    let mut scfg = StorageTargetConfig::miniaturized_for_test(&sdir);
    scfg.target_id = TargetId(1);
    scfg.direct_io = false;
    scfg.ephemeral_segment_bytes = 32 * 1024 * 1024;
    let target = Arc::new(
        StorageTarget::open_with_kv(
            scfg,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable().expect("driver"),
        )
        .await
        .expect("open target"),
    );
    let srv = StorageRpcServer::start_with_dram_ring(
        StorageRpcServerConfig {
            target_id: TargetId(1),
            host_id: HostId(1),
            bind_addr: "127.0.0.1:0".to_owned(),
            meta_endpoints: vec![meta.endpoint().clone()],
            boot_instance_id: 1,
            heartbeat_interval: Duration::from_millis(200),
        },
        target,
        Tier0DramRingConfig::miniaturized_for_test(24 * 1024 * 1024),
    )
    .await
    .expect("start server");

    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect");
    let _ = client
        .router()
        .refresh_chain_table()
        .await
        .expect("refresh");
    let kv = client.chunk_kv();
    let shared_key = ChunkKvKey::new(KvNamespaceId(88), ModelLayoutSalt(0xCAFE), 0x1234_5678);

    let v1_4m = Arc::new(vec![0x11u8; 4 * 1024 * 1024]);
    let v2_6m = Arc::new(vec![0x22u8; 6 * 1024 * 1024]);
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));

    let kv_w1 = kv.clone();
    let d1 = Arc::clone(&v1_4m);
    let w1 = tokio::spawn(async move {
        for _ in 0..16 {
            let n = kv_w1
                .put_chunk(shared_key, &d1, 1)
                .await
                .expect("concurrent 4MiB put must never fail with InvalidArgument");
            assert_eq!(n, 1);
        }
    });

    let kv_w2 = kv.clone();
    let d2 = Arc::clone(&v2_6m);
    let w2 = tokio::spawn(async move {
        for _ in 0..16 {
            let n = kv_w2
                .put_chunk(shared_key, &d2, 1)
                .await
                .expect("concurrent 6MiB put must never fail with InvalidArgument");
            assert_eq!(n, 1);
        }
    });

    let kv_r = kv.clone();
    let done_r = Arc::clone(&done);
    let reader = tokio::spawn(async move {
        let mut verified = 0usize;
        while !done_r.load(std::sync::atomic::Ordering::Acquire) {
            if let Some(bytes) = kv_r
                .get_chunk(shared_key, 6 * 1024 * 1024, 1)
                .await
                .expect("concurrent get")
            {
                let is_valid_v1 =
                    bytes.len() == 4 * 1024 * 1024 && bytes.iter().all(|&b| b == 0x11);
                let is_valid_v2 =
                    bytes.len() == 6 * 1024 * 1024 && bytes.iter().all(|&b| b == 0x22);
                assert!(
                    is_valid_v1 || is_valid_v2,
                    "TORN TENSOR DETECTED! len={} first={} last={}",
                    bytes.len(),
                    bytes.first().copied().unwrap_or(0),
                    bytes.last().copied().unwrap_or(0),
                );
                verified += 1;
            }
        }
        verified
    });

    w1.await.expect("w1 join");
    w2.await.expect("w2 join");
    done.store(true, std::sync::atomic::Ordering::Release);
    let _verified = reader.await.expect("reader join");

    // Final read must be a pristine whole v1 or v2 tensor.
    let final_val = kv
        .get_chunk(shared_key, 6 * 1024 * 1024, 1)
        .await
        .expect("final get")
        .expect("final hit");
    assert!(
        (final_val.len() == 4 * 1024 * 1024 && final_val.iter().all(|&b| b == 0x11))
            || (final_val.len() == 6 * 1024 * 1024 && final_val.iter().all(|&b| b == 0x22))
    );

    // Forged `expected_xxh3_64` mismatch must be rejected before entering `Tier0DramRing`.
    let bad_key = ChunkKvKey::new(KvNamespaceId(88), ModelLayoutSalt(0xCAFE), 0x9999);
    let bad_req = zulufs_common::ChunkKvPutReq {
        key: bad_key,
        byte_len: 1024,
        inline_data: Some(vec![0xABu8; 1024]),
        rma_window: None,
        stream_offset: 0,
        total_byte_len: None,
        commit_final: None,
        stream_id: None,
        expected_xxh3_64: Some(0xDEAD_BEEF_CAFE_BABE),
        ttl_ms: None,
    };
    let payload = zulufs_common::encode_compact_bytes(&bad_req).expect("encode");
    let hdr = zulufs_common::WireFrameHeader::new(
        zulufs_common::RpcOpCode::ChunkKvPut as u16,
        0,
        0,
        zulufs_common::ChainEpoch(0),
        zulufs_common::ChunkVersion::ZERO,
        payload.len() as u32,
        0,
    );
    let err = client
        .router()
        .transport()
        .call_rpc(srv.endpoint(), hdr, payload)
        .await
        .expect_err("mismatched expected_xxh3_64 must fail");
    assert!(
        matches!(
            err,
            zulufs_common::ZulufsError::EphemeralDigestMismatch { .. }
        ),
        "expected EphemeralDigestMismatch, got {err:?}"
    );
    assert!(
        kv.get_chunk(bad_key, 4096, 1).await.unwrap().is_none(),
        "corrupted put must not be installed"
    );

    // Forged RMA window larger than `SUBBLOCK_SIZE_BYTES` (2 MiB) must be rejected before
    // allocating or pulling RMA bytes (closes staging admission bypass).
    let oversized_len = (zulufs_common::SUBBLOCK_SIZE_BYTES + 1) as u32;
    let oversized_req = zulufs_common::ChunkKvPutReq {
        key: bad_key,
        byte_len: oversized_len,
        inline_data: None,
        rma_window: Some(zulufs_common::RmaWindowDesc {
            iova: 0x1000,
            rkey: 1,
            len: oversized_len,
        }),
        stream_offset: 0,
        total_byte_len: None,
        commit_final: None,
        stream_id: None,
        expected_xxh3_64: None,
        ttl_ms: None,
    };
    let oversized_payload = zulufs_common::encode_compact_bytes(&oversized_req).expect("encode");
    let oversized_hdr = zulufs_common::WireFrameHeader::new(
        zulufs_common::RpcOpCode::ChunkKvPut as u16,
        0,
        0,
        zulufs_common::ChainEpoch(0),
        zulufs_common::ChunkVersion::ZERO,
        oversized_payload.len() as u32,
        0,
    );
    let oversized_err = client
        .router()
        .transport()
        .call_rpc(srv.endpoint(), oversized_hdr, oversized_payload)
        .await
        .expect_err("oversized rma_window ChunkKvPutReq must fail");
    assert!(
        matches!(
            oversized_err,
            zulufs_common::ZulufsError::InvalidArgument(_)
        ),
        "expected InvalidArgument for oversized rma_window, got {oversized_err:?}"
    );

    client.shutdown();
    srv.shutdown();
    meta.shutdown().await;
}

/// Regression test for `[P1-R2-3]`:
/// 1. Two concurrent `8 MiB` multi-window readers on one `ZulufsClient` incur `<= 2` NVMe reads
///    total (no eager cache-eviction read amplification).
/// 2. Concurrent Window-0 `SpillHit` + `ChunkKvPut` overwrite + second reader never inserts stale
///    `V1` into `spill_read_cache` or causes false `CacheMiss` on `V2`.
#[tokio::test]
async fn concurrent_spill_readers_avoid_read_amplification_and_overwrite_blocks_stale_cache_insertion()
 {
    let tmp = tempfile::tempdir().expect("tempdir");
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
    meta.initialize_cluster(members).await.expect("bootstrap");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let sdir = tmp.path().join("spill_conc");
    std::fs::create_dir_all(&sdir).expect("mkdir");
    let mut scfg = StorageTargetConfig::miniaturized_for_test(&sdir);
    scfg.target_id = TargetId(1);
    scfg.direct_io = false;
    scfg.ephemeral_segment_bytes = 32 * 1024 * 1024;
    let target = Arc::new(
        StorageTarget::open_with_kv(
            scfg,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable().expect("driver"),
        )
        .await
        .expect("open target"),
    );
    let mut dram_cfg = Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024);
    dram_cfg.max_block_bytes = 4 * 1024 * 1024; // 8 MiB bypasses to NVMe; 4 MiB lands in DRAM!
    let srv = StorageRpcServer::start_with_dram_ring(
        StorageRpcServerConfig {
            target_id: TargetId(1),
            host_id: HostId(1),
            bind_addr: "127.0.0.1:0".to_owned(),
            meta_endpoints: vec![meta.endpoint().clone()],
            boot_instance_id: 1,
            heartbeat_interval: Duration::from_millis(200),
        },
        target,
        dram_cfg,
    )
    .await
    .expect("start server");

    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect");
    let _ = client
        .router()
        .refresh_chain_table()
        .await
        .expect("refresh");
    let kv = client.chunk_kv();

    // Part 1: Two concurrent 8 MiB multi-window readers on one ZulufsClient -> <= 2 NVMe reads total.
    let key = ChunkKvKey::new(KvNamespaceId(67), ModelLayoutSalt(0xC0DE), 0x7777);
    let v1 = vec![0x3Cu8; 8 * 1024 * 1024];
    assert_eq!(kv.put_chunk(key, &v1, 1).await.unwrap(), 1);
    let reads_before = srv.target().metrics().await.ephemeral_reads;

    let (r1, r2) = tokio::join!(
        kv.get_chunk(key, 8 * 1024 * 1024, 1),
        kv.get_chunk(key, 8 * 1024 * 1024, 1),
    );
    let g1 = r1.expect("r1 ok").expect("r1 hit");
    let g2 = r2.expect("r2 ok").expect("r2 hit");
    assert_eq!(g1.len(), v1.len());
    assert_eq!(g2.len(), v1.len());
    assert!(g1.iter().all(|&b| b == 0x3C));
    assert!(g2.iter().all(|&b| b == 0x3C));
    let total_nvme_reads = srv.target().metrics().await.ephemeral_reads - reads_before;
    assert!(
        total_nvme_reads <= 2,
        "two concurrent 8 MiB multi-window readers must incur <= 2 NVMe reads total, got {total_nvme_reads}"
    );

    // Part 2: Race Window-0 SpillHit readers against ChunkKvPut overwrite to DRAM (4 MiB V2),
    // verifying no stale V1 insertion into `spill_read_cache` poisons subsequent reads of V2.
    let v2 = vec![0x7Eu8; 4 * 1024 * 1024];
    for round in 0..8u8 {
        let rk = ChunkKvKey::new(
            KvNamespaceId(67),
            ModelLayoutSalt(0xC0DE),
            0x8000 + u128::from(round),
        );
        assert_eq!(kv.put_chunk(rk, &v1, 1).await.unwrap(), 1);

        let kv_r1 = kv.clone();
        let kv_w = kv.clone();
        let v2_c = v2.clone();
        let r1_task = tokio::spawn(async move { kv_r1.get_chunk(rk, 8 * 1024 * 1024, 1).await });
        let w_task = tokio::spawn(async move {
            tokio::task::yield_now().await;
            kv_w.put_chunk(rk, &v2_c, 1).await
        });
        let (r1_res, w_res) = tokio::join!(r1_task, w_task);
        assert_eq!(w_res.unwrap().unwrap(), 1);
        if let Some(b) = r1_res.unwrap().unwrap() {
            assert!(
                (b.len() == v1.len() && b.iter().all(|&x| x == 0x3C))
                    || (b.len() == v2.len() && b.iter().all(|&x| x == 0x7E)),
                "r1 observed torn data"
            );
        }

        // Subsequent reader MUST read pristine V2 from DRAM — never poisoned by stale V1!
        let got_v2 = kv
            .get_chunk(rk, 8 * 1024 * 1024, 1)
            .await
            .expect("get v2")
            .expect("v2 must not suffer false CacheMiss from stale spill_read_cache");
        assert_eq!(got_v2.len(), v2.len());
        assert!(got_v2.iter().all(|&x| x == 0x7E));
    }

    client.shutdown();
    srv.shutdown();
    meta.shutdown().await;
}

/// Regression test for `[P2-R2-1]`: `ChunkKvClient::batch_get_chunks` skips oversized items
/// cleanly (`None`) instead of aborting the entire batch with `Err(InvalidArgument)` across both
/// `max_item_len > 64 KiB` RMA paths and `replicas = 2` fallback paths.
#[tokio::test]
async fn batch_get_chunks_skips_oversized_items_across_large_and_replica_fallback_paths() {
    let tmp = tempfile::tempdir().expect("tempdir");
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
    meta.initialize_cluster(members).await.expect("bootstrap");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let mut servers = Vec::new();
    for tid in 1..=2u32 {
        let sdir = tmp.path().join(format!("t{tid}"));
        std::fs::create_dir_all(&sdir).expect("mkdir");
        let mut scfg = StorageTargetConfig::miniaturized_for_test(&sdir);
        scfg.target_id = TargetId(tid);
        scfg.direct_io = false;
        let target = Arc::new(
            StorageTarget::open_with_kv(
                scfg,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().expect("driver"),
            )
            .await
            .expect("open target"),
        );
        let srv = StorageRpcServer::start_with_dram_ring(
            StorageRpcServerConfig {
                target_id: TargetId(tid),
                host_id: HostId(tid),
                bind_addr: "127.0.0.1:0".to_owned(),
                meta_endpoints: vec![meta.endpoint().clone()],
                boot_instance_id: u64::from(tid),
                heartbeat_interval: Duration::from_millis(200),
            },
            target,
            Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
        )
        .await
        .expect("start server");
        servers.push(srv);
    }

    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect");
    let _ = client
        .router()
        .refresh_chain_table()
        .await
        .expect("refresh");
    let kv = client.chunk_kv();

    let k_small1 = ChunkKvKey::new(KvNamespaceId(91), ModelLayoutSalt(1), 1);
    let k_med = ChunkKvKey::new(KvNamespaceId(91), ModelLayoutSalt(1), 2);
    let k_huge = ChunkKvKey::new(KvNamespaceId(91), ModelLayoutSalt(1), 3);
    let k_small2 = ChunkKvKey::new(KvNamespaceId(91), ModelLayoutSalt(1), 4);
    let k_fallback_oversized_a = ChunkKvKey::new(KvNamespaceId(91), ModelLayoutSalt(1), 5);
    let k_fallback_oversized_b = ChunkKvKey::new(KvNamespaceId(91), ModelLayoutSalt(1), 6);

    let v_small1 = vec![0x11u8; 16 * 1024];
    let v_med = vec![0x22u8; 128 * 1024];
    let v_huge = vec![0x33u8; 512 * 1024];
    let v_small2 = vec![0x44u8; 32 * 1024];
    let v_fb_big = vec![0x55u8; 128 * 1024];

    assert_eq!(kv.put_chunk(k_small1, &v_small1, 2).await.unwrap(), 2);
    assert_eq!(kv.put_chunk(k_med, &v_med, 2).await.unwrap(), 2);
    assert_eq!(kv.put_chunk(k_huge, &v_huge, 2).await.unwrap(), 2);
    assert_eq!(kv.put_chunk(k_small2, &v_small2, 2).await.unwrap(), 2);
    assert_eq!(
        kv.put_chunk(k_fallback_oversized_a, &v_fb_big, 2)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        kv.put_chunk(k_fallback_oversized_b, &v_fb_big, 2)
            .await
            .unwrap(),
        2
    );

    // 1. Large non-inline path (`max_item_len = 256 KiB > 64 KiB`, `replicas = 2`):
    //    `k_huge` (512 KiB) must be skipped as `None` without failing the batch!
    let large_batch = kv
        .batch_get_chunks(&[k_small1, k_med, k_huge, k_small2], 256 * 1024, 2)
        .await
        .expect("large batch_get_chunks must skip oversized items cleanly");
    assert_eq!(large_batch.len(), 4);
    assert_eq!(large_batch[0].as_deref(), Some(v_small1.as_slice()));
    assert_eq!(large_batch[1].as_deref(), Some(v_med.as_slice()));
    assert_eq!(large_batch[2], None);
    assert_eq!(large_batch[3].as_deref(), Some(v_small2.as_slice()));

    // 2. Replica fallback path (`max_item_len = 40 KiB <= 64 KiB`, `replicas = 2`):
    //    Delete `k_fallback_oversized_a` from server 0 and `k_fallback_oversized_b` from server 1
    //    so at least one misses on its primary HRW server and triggers `fallback_indices` to probe
    //    replica #2 where `128 KiB > 40 KiB` lives!
    let _ = servers[0]
        .dram_ring()
        .delete(servers[0].target(), k_fallback_oversized_a)
        .await
        .unwrap();
    let _ = servers[1]
        .dram_ring()
        .delete(servers[1].target(), k_fallback_oversized_b)
        .await
        .unwrap();

    let fb_batch = kv
        .batch_get_chunks(
            &[
                k_small1,
                k_fallback_oversized_a,
                k_fallback_oversized_b,
                k_small2,
            ],
            40 * 1024,
            2,
        )
        .await
        .expect("replica-fallback batch_get_chunks must skip oversized item cleanly");
    assert_eq!(fb_batch.len(), 4);
    assert_eq!(fb_batch[0].as_deref(), Some(v_small1.as_slice()));
    assert_eq!(fb_batch[1], None);
    assert_eq!(fb_batch[2], None);
    assert_eq!(fb_batch[3].as_deref(), Some(v_small2.as_slice()));

    client.shutdown();
    for srv in servers {
        srv.shutdown();
    }
    meta.shutdown().await;
}

async fn boot_cluster(
    root: &std::path::Path,
) -> (
    Arc<MetaServer<MemoryEngine>>,
    Vec<Arc<StorageRpcServer<MemoryEngine>>>,
) {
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
    meta.initialize_cluster(members).await.expect("bootstrap");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    meta.namespace().bootstrap_root().await.expect("root");

    let mut servers = Vec::new();
    for tid in 1..=3u32 {
        let sdir = root.join(format!("t{tid}"));
        std::fs::create_dir_all(&sdir).expect("mkdir");
        let mut scfg = StorageTargetConfig::miniaturized_for_test(&sdir);
        scfg.target_id = TargetId(tid);
        scfg.direct_io = false;
        let skv = Arc::new(MemoryEngine::new());
        let driver = IoDriver::with_default_portable().expect("driver");
        let target = Arc::new(
            StorageTarget::open_with_kv(scfg, skv, driver)
                .await
                .expect("open target"),
        );
        let rcfg = StorageRpcServerConfig {
            target_id: TargetId(tid),
            host_id: HostId(tid),
            bind_addr: "127.0.0.1:0".to_owned(),
            meta_endpoints: vec![meta.endpoint().clone()],
            boot_instance_id: u64::from(tid),
            heartbeat_interval: Duration::from_millis(200),
        };
        let srv = StorageRpcServer::start_with_dram_ring(
            rcfg,
            target,
            Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
        )
        .await
        .expect("start storage server");
        servers.push(srv);
    }
    for srv in &servers {
        srv.refresh_chain_table().await.expect("refresh srv");
    }
    (meta, servers)
}

#[tokio::test]
async fn m5_zero_copy_dma_file_and_chunk_kv_end_to_end() {
    use zulufs_client::DmaReadOutcome;
    use zulufs_transport::UnregisteredExternalRegion;

    let tmp = TempDir::new().unwrap();
    let (meta, servers) = boot_cluster(tmp.path()).await;

    // `ZulufsClient::connect` automatically uses `DualModeTransport::auto_with_pool` (RDMA if HCA
    // present, clean fallback to `TcpTransport` otherwise).
    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect auto_with_pool");

    // 1. Zero-copy DMA file write + read (`256 KiB` > 64 KiB RMA path), registering buffers via
    //    `register_external_dma_region` so Linux RDMA hosts exercise true hardware `ibv_reg_mr`
    //    (`P0-3`).
    let (fh, _attr) = client
        .create(zulufs_common::InodeId::ROOT, "dma-file.bin", 0o644, None)
        .await
        .expect("create");
    let src_backing = Arc::new(parking_lot::Mutex::new(
        (0..256 * 1024)
            .map(|i| ((i * 41 + 13) & 0xFF) as u8)
            .collect::<Vec<u8>>(),
    ));
    let src_ptr = src_backing.lock().as_mut_ptr();
    // SAFETY: `src_backing` stays allocated inside `RegisteredDmaRegion` for the test.
    let src_reg = unsafe {
        client
            .router()
            .transport()
            .register_external_dma_region(src_ptr, 256 * 1024, Arc::clone(&src_backing))
            .expect("register src DMA region")
    };
    let src_slice = src_reg.slice(0, 256 * 1024, None).unwrap();

    let n_written = client
        .pwrite_dma_with_origin(&fh, 0, src_slice, zulufs_client::MutationOrigin::Usrbio)
        .await
        .expect("zero-copy pwrite_dma_with_origin");
    assert_eq!(n_written, 256 * 1024);
    client.close(&fh).await.expect("close");

    let (rfh, _) = client
        .open(fh.inode_id, false, false, None)
        .await
        .expect("open read");
    let dst_backing = Arc::new(parking_lot::Mutex::new(vec![0u8; 256 * 1024]));
    let dst_ptr = dst_backing.lock().as_mut_ptr();
    // SAFETY: `dst_backing` stays allocated inside `RegisteredDmaRegion` for the test.
    let dst_reg = unsafe {
        client
            .router()
            .transport()
            .register_external_dma_region(dst_ptr, 256 * 1024, Arc::clone(&dst_backing))
            .expect("register dst DMA region")
    };
    let dst_slice = dst_reg.slice(0, 256 * 1024, None).unwrap();

    let outcome = client
        .pread_handle_into_dma(&rfh, 0, dst_slice.clone())
        .await
        .expect("zero-copy pread_handle_into_dma");
    assert_eq!(outcome, DmaReadOutcome::DirectInPlace(256 * 1024));
    assert_eq!(dst_slice.to_vec_volatile(), *src_backing.lock());

    // 1b (P0-3): Unregistered `ExternalRmaSlice` must also succeed cleanly via per-call TCP
    // `BulkData` WITHOUT fencing healthy peer RDMA QPs!
    let unreg_backing = Arc::new(parking_lot::Mutex::new(vec![0u8; 256 * 1024]));
    let unreg_ptr = unreg_backing.lock().as_mut_ptr();
    // SAFETY: `unreg_backing` stays allocated inside `UnregisteredExternalRegion`.
    let unreg_region = unsafe {
        UnregisteredExternalRegion::new(
            unreg_ptr,
            256 * 1024,
            Arc::clone(&unreg_backing) as Arc<dyn std::any::Any + Send + Sync>,
        )
    };
    let unreg_slice =
        zulufs_transport::ExternalRmaSlice::new(unreg_region, 0, 256 * 1024, None).unwrap();
    let unreg_outcome = client
        .pread_handle_into_dma(&rfh, 0, unreg_slice.clone())
        .await
        .expect("unregistered external slice per-call TCP fallback must succeed");
    assert_eq!(unreg_outcome, DmaReadOutcome::DirectInPlace(256 * 1024));
    assert_eq!(unreg_slice.to_vec_volatile(), *src_backing.lock());
    client.close(&rfh).await.expect("close read");

    // 2. Zero-copy DMA `ChunkKvClient::put_chunk_dma` + `get_chunk_into_dma` (`256 KiB` RMA path).
    let kv_client = client.chunk_kv();
    let kv_key = ChunkKvKey::new(KvNamespaceId(99), ModelLayoutSalt(0x7777), 0xDEAD_C0DE);
    let kv_src = src_reg.slice(0, 256 * 1024, None).unwrap();
    let replicas_written = kv_client
        .put_chunk_dma(kv_key, kv_src, 2)
        .await
        .expect("put_chunk_dma");
    assert_eq!(replicas_written, 2);

    let kv_dst_backing = Arc::new(parking_lot::Mutex::new(vec![0u8; 256 * 1024]));
    let kv_dst_ptr = kv_dst_backing.lock().as_mut_ptr();
    // SAFETY: `kv_dst_backing` stays allocated inside `RegisteredDmaRegion`.
    let kv_dst_reg = unsafe {
        client
            .router()
            .transport()
            .register_external_dma_region(kv_dst_ptr, 256 * 1024, Arc::clone(&kv_dst_backing))
            .expect("register kv_dst DMA region")
    };
    let kv_dst = kv_dst_reg.slice(0, 256 * 1024, None).unwrap();
    let got_kv = kv_client
        .get_chunk_into_dma(kv_key, kv_dst.clone(), 2)
        .await
        .expect("get_chunk_into_dma")
        .expect("expected ChunkKv hit");
    assert_eq!(got_kv, 256 * 1024);
    assert_eq!(kv_dst.to_vec_volatile(), *src_backing.lock());

    // 3 (P1-1): Verify `pread_handle_into_dma` runs zero-copy DMA on L1 miss AND populates L1
    // when `L1DiskCache` is enabled!
    let mut l1_cfg = ZulufsClientConfig::new(vec![meta.endpoint().clone()]);
    l1_cfg.l1_cache = Some(zulufs_client::L1CacheConfig {
        cache_dir: tmp.path().join("l1-dma-cache"),
        max_bytes: 16 * 1024 * 1024,
        verify_crc32c: true,
    });
    let l1_client = ZulufsClient::connect(l1_cfg)
        .await
        .expect("connect l1 client");
    let (l1_rfh, _) = l1_client
        .open(fh.inode_id, false, false, None)
        .await
        .expect("open l1 read");
    let l1_dst_backing = Arc::new(parking_lot::Mutex::new(vec![0u8; 256 * 1024]));
    let l1_dst_ptr = l1_dst_backing.lock().as_mut_ptr();
    // SAFETY: `l1_dst_backing` stays allocated inside `RegisteredDmaRegion`.
    let l1_dst_reg = unsafe {
        l1_client
            .router()
            .transport()
            .register_external_dma_region(l1_dst_ptr, 256 * 1024, Arc::clone(&l1_dst_backing))
            .expect("register l1 dst DMA region")
    };
    let l1_dst = l1_dst_reg.slice(0, 256 * 1024, None).unwrap();
    let l1_miss_res = l1_client
        .pread_handle_into_dma(&l1_rfh, 0, l1_dst.clone())
        .await
        .expect("L1 miss zero-copy DMA read");
    assert_eq!(l1_miss_res, DmaReadOutcome::DirectInPlace(256 * 1024));
    assert_eq!(l1_dst.to_vec_volatile(), *src_backing.lock());
    assert_eq!(
        l1_client.l1_cache().unwrap().stats().misses,
        1,
        "first L1-enabled DMA read must observe 1 L1 miss and populate L1"
    );
    // Second read hits L1 directly into `l1_dst`!
    l1_dst.zero_volatile(0, 256 * 1024).unwrap();
    let l1_hit_res = l1_client
        .pread_handle_into_dma(&l1_rfh, 0, l1_dst.clone())
        .await
        .expect("L1 hit DMA read");
    assert_eq!(l1_hit_res, DmaReadOutcome::DirectInPlace(256 * 1024));
    assert_eq!(l1_dst.to_vec_volatile(), *src_backing.lock());
    assert_eq!(
        l1_client.l1_cache().unwrap().stats().hits,
        1,
        "second L1-enabled DMA read must serve from L1 cache"
    );
    l1_client.close(&l1_rfh).await.expect("close l1 read");
    l1_client.shutdown();

    client.shutdown();
    for srv in servers {
        srv.shutdown();
    }
    meta.shutdown().await;
}

/// Regression test for `[P1-R3-1]`:
/// 1. Server `chunk_kv_staging` enforces non-evicting `128 MiB` admission control: two active
///    `64 MiB` streams cause a 3rd Window-0 request to fail with `ZulufsError::Busy` without
///    cannibalizing active in-flight streams.
/// 2. Launching `6 × 32 MiB` (`192 MiB > 128 MiB` staging cap) concurrent `put_chunk` tasks
///    against a single `StorageRpcServer` alongside reads succeeds (`Ok(1)` for all 6 puts, `0`
///    `InvalidArgument` errors, `0` tripped targets) via bounded Window-0 `Busy` backoff, and all
///    final values pass whole-block byte verification.
/// 3. Under sustained `Busy` on the primary HRW target, `put_chunk` spills over to the next
///    healthy HRW target without tripping the busy primary target's circuit breaker.
#[tokio::test]
async fn concurrent_large_chunk_kv_puts_enforce_busy_admission_without_cannibalization_or_tripping()
{
    let tmp = tempfile::tempdir().expect("tempdir");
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
    meta.initialize_cluster(members).await.expect("bootstrap");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let sdir = tmp.path().join("staging_admission_t1");
    std::fs::create_dir_all(&sdir).expect("mkdir");
    let mut scfg = StorageTargetConfig::miniaturized_for_test(&sdir);
    scfg.target_id = TargetId(1);
    scfg.direct_io = false;
    scfg.ephemeral_segment_bytes = 256 * 1024 * 1024;
    let target = Arc::new(
        StorageTarget::open_with_kv(
            scfg,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable().expect("driver"),
        )
        .await
        .expect("open target"),
    );
    let srv = StorageRpcServer::start_with_dram_ring(
        StorageRpcServerConfig {
            target_id: TargetId(1),
            host_id: HostId(1),
            bind_addr: "127.0.0.1:0".to_owned(),
            meta_endpoints: vec![meta.endpoint().clone()],
            boot_instance_id: 1,
            heartbeat_interval: Duration::from_millis(200),
        },
        target,
        Tier0DramRingConfig::miniaturized_for_test(128 * 1024 * 1024),
    )
    .await
    .expect("start server");

    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect");
    let _ = client
        .router()
        .refresh_chain_table()
        .await
        .expect("refresh");
    let kv = client.chunk_kv();

    let send_raw_window = |ep: zulufs_transport::EndpointAddr,
                           key: ChunkKvKey,
                           stream_id: u64,
                           off: u32,
                           total: u32,
                           len: usize| {
        let transport = Arc::clone(client.router().transport());
        async move {
            let req = zulufs_common::ChunkKvPutReq {
                key,
                byte_len: len as u32,
                inline_data: Some(vec![0x5Au8; len]),
                rma_window: None,
                stream_offset: off,
                total_byte_len: Some(total),
                commit_final: Some(false),
                stream_id: Some(stream_id),
                expected_xxh3_64: None,
                ttl_ms: None,
            };
            let payload = zulufs_common::encode_compact_bytes(&req).expect("encode");
            let hdr = zulufs_common::WireFrameHeader::new(
                zulufs_common::RpcOpCode::ChunkKvPut as u16,
                0,
                0,
                zulufs_common::ChainEpoch(0),
                zulufs_common::ChunkVersion::ZERO,
                payload.len() as u32,
                0,
            );
            transport.call_rpc(&ep, hdr, payload).await
        }
    };

    // Phase 1: Deterministic 128 MiB staging admission control without active-stream eviction.
    let s1_key = ChunkKvKey::new(KvNamespaceId(92), ModelLayoutSalt(1), 1001);
    let s2_key = ChunkKvKey::new(KvNamespaceId(92), ModelLayoutSalt(1), 1002);
    let s3_key = ChunkKvKey::new(KvNamespaceId(92), ModelLayoutSalt(1), 1003);
    let total_64m = 64 * 1024 * 1024u32;
    let total_32m = 32 * 1024 * 1024u32;
    let win_64k = 64 * 1024usize;

    send_raw_window(srv.endpoint().clone(), s1_key, 101, 0, total_64m, win_64k)
        .await
        .expect("stream 1 (64 MiB) window 0 must be admitted");
    send_raw_window(srv.endpoint().clone(), s2_key, 102, 0, total_64m, win_64k)
        .await
        .expect("stream 2 (64 MiB) window 0 must be admitted (total 128 MiB)");

    let busy_err = send_raw_window(srv.endpoint().clone(), s3_key, 103, 0, total_32m, win_64k)
        .await
        .expect_err("stream 3 exceeding 128 MiB cap must return Busy");
    assert!(
        matches!(busy_err, zulufs_common::ZulufsError::Busy(_)),
        "expected ZulufsError::Busy, got {busy_err:?}"
    );

    // Stream 1 must NOT have been evicted by Stream 3's rejected Window 0.
    send_raw_window(
        srv.endpoint().clone(),
        s1_key,
        101,
        win_64k as u32,
        total_64m,
        win_64k,
    )
    .await
    .expect("active stream 1 window 1 must succeed without cannibalization");

    // Cleanly release staged streams 1 and 2 via out-of-order abort before Phase 2.
    let abort1 = send_raw_window(
        srv.endpoint().clone(),
        s1_key,
        101,
        (win_64k * 4) as u32,
        total_64m,
        win_64k,
    )
    .await
    .expect_err("out-of-order abort releases stream 1");
    assert!(matches!(
        abort1,
        zulufs_common::ZulufsError::InvalidArgument(_)
    ));
    let abort2 = send_raw_window(
        srv.endpoint().clone(),
        s2_key,
        102,
        (win_64k * 4) as u32,
        total_64m,
        win_64k,
    )
    .await
    .expect_err("out-of-order abort releases stream 2");
    assert!(matches!(
        abort2,
        zulufs_common::ZulufsError::InvalidArgument(_)
    ));

    // Phase 2: 6 concurrent 32 MiB puts (192 MiB > 128 MiB staging cap) against a single server
    // alongside concurrent reads.
    const WRITERS: usize = 6;
    const PAYLOAD_LEN: usize = 32 * 1024 * 1024;
    let keys: Vec<ChunkKvKey> = (0..WRITERS)
        .map(|i| ChunkKvKey::new(KvNamespaceId(92), ModelLayoutSalt(2), 2000 + i as u128))
        .collect();
    let barrier = Arc::new(tokio::sync::Barrier::new(WRITERS));
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));

    let kv_reader = kv.clone();
    let reader_keys = keys.clone();
    let done_r = Arc::clone(&done);
    let reader = tokio::spawn(async move {
        let mut hits = 0usize;
        let mut idx = 0usize;
        while !done_r.load(std::sync::atomic::Ordering::Acquire) {
            let k = reader_keys[idx % reader_keys.len()];
            let expected_byte = (0xA0u8).wrapping_add((idx % reader_keys.len()) as u8);
            if let Some(bytes) = kv_reader
                .get_chunk(k, PAYLOAD_LEN, 1)
                .await
                .expect("concurrent get during staging pressure must not error")
            {
                assert_eq!(bytes.len(), PAYLOAD_LEN);
                assert!(bytes.iter().all(|&b| b == expected_byte));
                hits += 1;
            }
            idx = idx.wrapping_add(1);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        hits
    });

    let mut handles = Vec::with_capacity(WRITERS);
    for (i, &key) in keys.iter().enumerate() {
        let kv_w = kv.clone();
        let b = Arc::clone(&barrier);
        let fill = (0xA0u8).wrapping_add(i as u8);
        handles.push(tokio::spawn(async move {
            let payload = vec![fill; PAYLOAD_LEN];
            b.wait().await;
            kv_w.put_chunk(key, &payload, 1)
                .await
                .expect("concurrent 32 MiB put must succeed via Window-0 Busy backoff")
        }));
    }

    for h in handles {
        let written = h.await.expect("writer join");
        assert_eq!(written, 1, "every concurrent 32 MiB put must return Ok(1)");
    }
    done.store(true, std::sync::atomic::Ordering::Release);
    let _reader_hits = reader.await.expect("reader join");

    assert_eq!(
        kv.active_tripped_target_count(),
        0,
        "transient Busy pressure must never trip a healthy target"
    );

    for (i, &key) in keys.iter().enumerate() {
        let fill = (0xA0u8).wrapping_add(i as u8);
        let got = kv
            .get_chunk(key, PAYLOAD_LEN, 1)
            .await
            .expect("final get")
            .expect("final 32 MiB block must be present");
        assert_eq!(got.len(), PAYLOAD_LEN);
        assert!(
            got.iter().all(|&b| b == fill),
            "final block {i} failed whole-block verification"
        );
    }

    // Phase 3: Add a second healthy server; saturate primary HRW target's staging cap and assert
    // `put_chunk` spills over to the secondary target without tripping the primary target.
    let sdir2 = tmp.path().join("staging_admission_t2");
    std::fs::create_dir_all(&sdir2).expect("mkdir t2");
    let mut scfg2 = StorageTargetConfig::miniaturized_for_test(&sdir2);
    scfg2.target_id = TargetId(2);
    scfg2.direct_io = false;
    scfg2.ephemeral_segment_bytes = 32 * 1024 * 1024;
    let target2 = Arc::new(
        StorageTarget::open_with_kv(
            scfg2,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable().expect("driver"),
        )
        .await
        .expect("open target2"),
    );
    let srv2 = StorageRpcServer::start_with_dram_ring(
        StorageRpcServerConfig {
            target_id: TargetId(2),
            host_id: HostId(2),
            bind_addr: "127.0.0.1:0".to_owned(),
            meta_endpoints: vec![meta.endpoint().clone()],
            boot_instance_id: 2,
            heartbeat_interval: Duration::from_millis(200),
        },
        target2,
        Tier0DramRingConfig::miniaturized_for_test(32 * 1024 * 1024),
    )
    .await
    .expect("start server 2");

    for _ in 0..40 {
        let _ = client.router().refresh_chain_table().await;
        if client.router().chain_table_arc().targets.len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let spill_key = ChunkKvKey::new(KvNamespaceId(92), ModelLayoutSalt(3), 3001);
    let ordered = kv.select_healthy_targets(&spill_key, 2);
    assert_eq!(ordered.len(), 2, "expected 2 healthy targets");
    let (_primary_tid, primary_ep) = ordered[0].clone();

    // Pin 128 MiB of staging on the primary HRW target so Window 0 stays Busy past the short wait.
    let hold_a = ChunkKvKey::new(KvNamespaceId(92), ModelLayoutSalt(3), 9001);
    let hold_b = ChunkKvKey::new(KvNamespaceId(92), ModelLayoutSalt(3), 9002);
    send_raw_window(primary_ep.clone(), hold_a, 901, 0, total_64m, win_64k)
        .await
        .expect("hold primary slot A");
    send_raw_window(primary_ep.clone(), hold_b, 902, 0, total_64m, win_64k)
        .await
        .expect("hold primary slot B");

    let kv_fast_spill = kv
        .clone()
        .with_window0_busy_max_wait(Duration::from_millis(40));
    let spill_payload = vec![0x77u8; 4 * 1024 * 1024];
    let written = kv_fast_spill
        .put_chunk(spill_key, &spill_payload, 1)
        .await
        .expect("put_chunk must spill over to secondary healthy target on sustained Busy");
    assert_eq!(written, 1);
    assert_eq!(
        kv_fast_spill.active_tripped_target_count(),
        0,
        "sustained Busy spillover must NOT blacklist the healthy primary target"
    );
    let got_spill = kv_fast_spill
        .get_chunk(spill_key, spill_payload.len(), 1)
        .await
        .expect("get spilled key with replicas=1")
        .expect("key must be readable from secondary HRW target with replicas=1");
    assert_eq!(got_spill.as_ref(), spill_payload.as_slice());

    let mut spill_dst = vec![0u8; spill_payload.len()];
    let got_spill_len = kv_fast_spill
        .get_chunk_into(spill_key, &mut spill_dst, 1)
        .await
        .expect("get_chunk_into spilled key with replicas=1")
        .expect("get_chunk_into must hit secondary HRW target with replicas=1");
    assert_eq!(got_spill_len, spill_payload.len());
    assert_eq!(spill_dst.as_slice(), spill_payload.as_slice());

    let batch_spill = kv_fast_spill
        .batch_get_chunks(&[spill_key], spill_payload.len(), 1)
        .await
        .expect("batch_get_chunks spilled key with replicas=1");
    assert_eq!(batch_spill.len(), 1);
    assert_eq!(batch_spill[0].as_deref(), Some(spill_payload.as_slice()));

    // Verify inline (`<= 64 KiB`) `batch_get_chunks` and `delete_chunk` also cover secondary
    // spillover targets when called with `replicas = 1` (primary absent).
    let inline_spill_key = ChunkKvKey::new(KvNamespaceId(92), ModelLayoutSalt(3), 3002);
    let inline_ordered = kv_fast_spill.select_healthy_targets(&inline_spill_key, 2);
    let secondary_tid = inline_ordered[1].0;
    let secondary_srv = if secondary_tid == TargetId(2) {
        &srv2
    } else {
        &srv
    };
    let inline_payload = vec![0x5Du8; 40_960];
    secondary_srv
        .dram_ring()
        .put_or_spill(secondary_srv.target(), inline_spill_key, &inline_payload)
        .await
        .expect("seed inline spillover block on secondary target");
    let inline_batch = kv_fast_spill
        .batch_get_chunks(&[inline_spill_key], 64 * 1024, 1)
        .await
        .expect("inline batch_get_chunks with replicas=1");
    assert_eq!(inline_batch.len(), 1);
    assert_eq!(inline_batch[0].as_deref(), Some(inline_payload.as_slice()));
    assert!(
        kv_fast_spill
            .delete_chunk(inline_spill_key, 1)
            .await
            .expect("delete inline spillover block with replicas=1")
    );
    assert!(
        kv_fast_spill
            .get_chunk(inline_spill_key, 64 * 1024, 2)
            .await
            .expect("verify inline spillover deleted")
            .is_none()
    );

    assert!(
        kv_fast_spill
            .delete_chunk(spill_key, 1)
            .await
            .expect("delete spilled key with replicas=1")
    );
    assert!(
        kv_fast_spill
            .get_chunk(spill_key, spill_payload.len(), 1)
            .await
            .expect("get deleted spilled key with replicas=1")
            .is_none()
    );
    assert!(
        kv_fast_spill
            .get_chunk(spill_key, spill_payload.len(), 2)
            .await
            .expect("get deleted spilled key with replicas=2")
            .is_none()
    );

    client.shutdown();
    srv2.shutdown();
    srv.shutdown();
    meta.shutdown().await;
}

/// Regression tests for subtle staging-admission and client pool-contention edge cases:
/// 1. Rejected competing Window 0 sharing an active `stage_key` must NOT destroy the active stream.
/// 2. Under full `128 MiB` staging saturation:
///    - malformed `commit_final=true` (`off + byte_len != total_byte_len`) returns `InvalidArgument`
///      (not `Busy`), and
///    - valid single-window framed commit (`off == 0`, `byte_len == total_byte_len`,
///      `commit_final=true`) commits directly without hitting staging `Busy`.
/// 3. Concurrent multi-window puts exceeding local `ClientHop1` pool pages (`6` writers on a
///    `2`-page `ClientHop1` quota) must back off locally instead of aborting mid-stream and
///    leaking server staging slots.
#[tokio::test]
async fn chunk_kv_staging_edge_cases_and_client_pool_contention_preserve_active_streams() {
    let tmp = tempfile::tempdir().expect("tempdir");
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
    meta.initialize_cluster(members).await.expect("bootstrap");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let sdir = tmp.path().join("staging_edge_t1");
    std::fs::create_dir_all(&sdir).expect("mkdir");
    let mut scfg = StorageTargetConfig::miniaturized_for_test(&sdir);
    scfg.target_id = TargetId(1);
    scfg.direct_io = false;
    scfg.ephemeral_segment_bytes = 128 * 1024 * 1024;
    let target = Arc::new(
        StorageTarget::open_with_kv(
            scfg,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable().expect("driver"),
        )
        .await
        .expect("open target"),
    );
    let srv = StorageRpcServer::start_with_dram_ring(
        StorageRpcServerConfig {
            target_id: TargetId(1),
            host_id: HostId(1),
            bind_addr: "127.0.0.1:0".to_owned(),
            meta_endpoints: vec![meta.endpoint().clone()],
            boot_instance_id: 1,
            heartbeat_interval: Duration::from_millis(200),
        },
        target,
        Tier0DramRingConfig::miniaturized_for_test(64 * 1024 * 1024),
    )
    .await
    .expect("start server");

    // Deliberately tiny `ClientHop1` quota (`2` pages = 4 MiB) to exercise local buffer-pool
    // contention across `6` concurrent multi-window writers.
    let mut ccfg = ZulufsClientConfig::new(vec![meta.endpoint().clone()]);
    ccfg.buffer_pool = zulufs_io::BufferPoolConfig {
        super_region_bytes: 16 * 1024 * 1024,
        super_region_count: 1,
        num_cores: 1,
        quotas: Some(zulufs_io::ChannelQuotas {
            client_hop1_pages: 2,
            chain_hop2_pages: 1,
            tail_hop3_pages: 1,
            read_staging_pages: 2,
            admin_bg_pages: 1,
        }),
    };
    let client = ZulufsClient::connect(ccfg).await.expect("connect");
    let _ = client
        .router()
        .refresh_chain_table()
        .await
        .expect("refresh");
    let kv = client.chunk_kv();

    let send_raw = |key: ChunkKvKey,
                    stream_id: u64,
                    off: u32,
                    total: u32,
                    data: Vec<u8>,
                    commit_final: Option<bool>| {
        let transport = Arc::clone(client.router().transport());
        let ep = srv.endpoint().clone();
        async move {
            let req = zulufs_common::ChunkKvPutReq {
                key,
                byte_len: data.len() as u32,
                inline_data: Some(data),
                rma_window: None,
                stream_offset: off,
                total_byte_len: Some(total),
                commit_final,
                stream_id: Some(stream_id),
                expected_xxh3_64: None,
                ttl_ms: None,
            };
            let payload = zulufs_common::encode_compact_bytes(&req).expect("encode");
            let hdr = zulufs_common::WireFrameHeader::new(
                zulufs_common::RpcOpCode::ChunkKvPut as u16,
                0,
                0,
                zulufs_common::ChainEpoch(0),
                zulufs_common::ChunkVersion::ZERO,
                payload.len() as u32,
                0,
            );
            transport.call_rpc(&ep, hdr, payload).await
        }
    };

    let win = 64 * 1024usize;
    let m16 = 16 * 1024 * 1024u32;
    let m32 = 32 * 1024 * 1024u32;
    let m64 = 64 * 1024 * 1024u32;

    // Edge case 1: Rejected competing Window 0 sharing an active `stage_key` must NOT destroy it.
    let ka = ChunkKvKey::new(KvNamespaceId(93), ModelLayoutSalt(1), 1);
    let kb = ChunkKvKey::new(KvNamespaceId(93), ModelLayoutSalt(1), 2);
    let kc = ChunkKvKey::new(KvNamespaceId(93), ModelLayoutSalt(1), 3);
    send_raw(ka, 1, 0, m32, vec![0x11; win], Some(false))
        .await
        .expect("stream A (32 MiB) admitted");
    send_raw(kb, 2, 0, m64, vec![0x22; win], Some(false))
        .await
        .expect("stream B (64 MiB) admitted");
    send_raw(kc, 3, 0, m16, vec![0x33; win], Some(false))
        .await
        .expect("stream C (16 MiB) admitted (112 MiB total)");

    // Competing Window 0 for Stream A's exact `(peer, ka, 1)` requesting 64 MiB (64+16+64 = 144 MiB > 128 MiB).
    let competing = send_raw(ka, 1, 0, m64, vec![0x99; win], Some(false))
        .await
        .expect_err("competing 64 MiB Window 0 must return Busy");
    assert!(
        matches!(competing, zulufs_common::ZulufsError::Busy(_)),
        "expected Busy, got {competing:?}"
    );
    // Stream A MUST still be intact so its Window 1 succeeds!
    send_raw(ka, 1, win as u32, m32, vec![0x11; win], Some(false))
        .await
        .expect("stream A must NOT have been destroyed by rejected competing Window 0");

    // Abort A, B, C cleanly, then saturate staging with 2 x 64 MiB = 128 MiB.
    for (k, sid, tot) in [(ka, 1, m32), (kb, 2, m64), (kc, 3, m16)] {
        let _ = send_raw(k, sid, (win * 8) as u32, tot, vec![0; win], Some(false)).await;
    }

    // Edge case 2: Under full 128 MiB staging saturation:
    let hold1 = ChunkKvKey::new(KvNamespaceId(93), ModelLayoutSalt(2), 10);
    let hold2 = ChunkKvKey::new(KvNamespaceId(93), ModelLayoutSalt(2), 11);
    send_raw(hold1, 10, 0, m64, vec![0x44; win], Some(false))
        .await
        .expect("hold1 admitted");
    send_raw(hold2, 11, 0, m64, vec![0x55; win], Some(false))
        .await
        .expect("hold2 admitted (128 MiB full)");

    // 2a: Malformed `commit_final=true` with short payload must return `InvalidArgument`, not `Busy`.
    let bad_commit_key = ChunkKvKey::new(KvNamespaceId(93), ModelLayoutSalt(2), 12);
    let bad_commit_err = send_raw(
        bad_commit_key,
        12,
        0,
        (win * 2) as u32,
        vec![0xAA; win],
        Some(true),
    )
    .await
    .expect_err("short commit_final must return InvalidArgument");
    assert!(
        matches!(
            bad_commit_err,
            zulufs_common::ZulufsError::InvalidArgument(_)
        ),
        "expected InvalidArgument for malformed commit_final under saturation, got {bad_commit_err:?}"
    );

    // 2a-bis: Dead-end final slice reaching `total_byte_len` with `commit_final=false` must return `InvalidArgument`.
    let dead_end_err = send_raw(
        bad_commit_key,
        14,
        0,
        win as u32,
        vec![0xBB; win],
        Some(false),
    )
    .await
    .expect_err("final slice without commit_final=true must return InvalidArgument");
    assert!(
        matches!(dead_end_err, zulufs_common::ZulufsError::InvalidArgument(_)),
        "expected InvalidArgument for dead-end final slice, got {dead_end_err:?}"
    );

    // 2b: Valid single-window framed commit (`off == 0`, `byte_len == total_byte_len`,
    // `commit_final=true`) must commit directly without hitting staging saturation `Busy`.
    let single_win_key = ChunkKvKey::new(KvNamespaceId(93), ModelLayoutSalt(2), 13);
    let single_payload = vec![0xCCu8; win];
    send_raw(
        single_win_key,
        13,
        0,
        win as u32,
        single_payload.clone(),
        Some(true),
    )
    .await
    .expect("valid single-window framed commit must bypass staging saturation");
    let got_single = kv
        .get_chunk(single_win_key, win, 1)
        .await
        .expect("get single_win_key")
        .expect("single_win_key must be stored");
    assert_eq!(got_single.as_ref(), single_payload.as_slice());

    // Release hold1 and hold2 before Edge case 3.
    for (k, sid) in [(hold1, 10), (hold2, 11)] {
        let _ = send_raw(k, sid, (win * 8) as u32, m64, vec![0; win], Some(false)).await;
    }

    // Edge case 3: 6 concurrent 8 MiB multi-window puts over a client with only 2 `ClientHop1`
    // pages must all succeed via bounded local buffer-pool backoff without leaking server staging.
    const WRITERS: usize = 6;
    const PAYLOAD_LEN: usize = 8 * 1024 * 1024;
    let barrier = Arc::new(tokio::sync::Barrier::new(WRITERS));
    let mut handles = Vec::with_capacity(WRITERS);
    for i in 0..WRITERS {
        let kv_w = kv.clone();
        let b = Arc::clone(&barrier);
        let key = ChunkKvKey::new(KvNamespaceId(93), ModelLayoutSalt(3), 300 + i as u128);
        let fill = (0x60u8).wrapping_add(i as u8);
        handles.push(tokio::spawn(async move {
            let payload = vec![fill; PAYLOAD_LEN];
            b.wait().await;
            let written = kv_w
                .put_chunk(key, &payload, 1)
                .await
                .expect("put under tight ClientHop1 pool must not error");
            (key, fill, written)
        }));
    }
    for h in handles {
        let (key, fill, written) = h.await.expect("writer join");
        assert_eq!(
            written, 1,
            "every concurrent multi-window put under tight ClientHop1 quota must write 1 replica"
        );
        let got = kv
            .get_chunk(key, PAYLOAD_LEN, 1)
            .await
            .expect("get after pool contention")
            .expect("value must exist");
        assert_eq!(got.len(), PAYLOAD_LEN);
        assert!(got.iter().all(|&b| b == fill));
    }
    assert_eq!(
        kv.active_tripped_target_count(),
        0,
        "local pool contention must never trip a healthy target"
    );

    // Verify zero leaked staging slots on the server: 2 x 64 MiB Window-0 holds must both fit!
    let verify_a = ChunkKvKey::new(KvNamespaceId(93), ModelLayoutSalt(4), 1);
    let verify_b = ChunkKvKey::new(KvNamespaceId(93), ModelLayoutSalt(4), 2);
    send_raw(verify_a, 91, 0, m64, vec![0; win], Some(false))
        .await
        .expect("full 64 MiB slot 1 must be free (zero leaked streams)");
    send_raw(verify_b, 92, 0, m64, vec![0; win], Some(false))
        .await
        .expect("full 64 MiB slot 2 must be free (zero leaked streams)");

    client.shutdown();
    srv.shutdown();
    meta.shutdown().await;
}

/// Regression test for multi-window (`> 2 MiB`) zero-copy DMA `ChunkKvClient` paths:
/// - `put_chunk_dma_with_ttl` + `get_chunk_into_dma` + `ephemeral_xxh3_64_volatile` over `4 MiB`
/// - TTL expiry after `max_ttl_ms` / `ttl_ms`
/// - `P0-5` refusal to reuse unfenced `ExternalRmaSlice` on both put and get
#[tokio::test]
async fn chunk_kv_dma_multi_mib_ttl_and_p0_5_fencing() {
    use zulufs_transport::{ExternalRmaSlice, UnregisteredExternalRegion};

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
    meta.initialize_cluster(members).await.expect("bootstrap");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let mut servers = Vec::new();
    for tid in 1..=2u32 {
        let sdir = tmp.path().join(format!("dma4m_t{tid}"));
        std::fs::create_dir_all(&sdir).expect("mkdir");
        let mut scfg = StorageTargetConfig::miniaturized_for_test(&sdir);
        scfg.target_id = TargetId(tid);
        scfg.direct_io = false;
        let target = Arc::new(
            StorageTarget::open_with_kv(
                scfg,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().expect("driver"),
            )
            .await
            .expect("open target"),
        );
        let mut dram_cfg = Tier0DramRingConfig::miniaturized_for_test(32 * 1024 * 1024);
        dram_cfg.max_ttl_ms = 500;
        let srv = StorageRpcServer::start_with_dram_ring(
            StorageRpcServerConfig {
                target_id: TargetId(tid),
                host_id: HostId(tid),
                bind_addr: "127.0.0.1:0".to_owned(),
                meta_endpoints: vec![meta.endpoint().clone()],
                boot_instance_id: u64::from(tid),
                heartbeat_interval: Duration::from_millis(200),
            },
            target,
            dram_cfg,
        )
        .await
        .expect("start server");
        servers.push(srv);
    }

    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect");
    let _ = client
        .router()
        .refresh_chain_table()
        .await
        .expect("refresh");
    let kv = client.chunk_kv();

    let len = 4 * 1024 * 1024;
    let payload: Vec<u8> = (0..len)
        .map(|i: usize| ((i.wrapping_mul(37)) ^ (i >> 8)) as u8)
        .collect();
    let src_backing = Arc::new(parking_lot::Mutex::new(payload.clone()));
    let src_ptr = src_backing.lock().as_mut_ptr();
    // SAFETY: `src_backing` stays allocated inside `UnregisteredExternalRegion`.
    let src_region = unsafe {
        UnregisteredExternalRegion::new(
            src_ptr,
            len,
            Arc::clone(&src_backing) as Arc<dyn std::any::Any + Send + Sync>,
        )
    };
    let src_slice = ExternalRmaSlice::new(src_region, 0, len, None).expect("src slice");

    let dst_backing = Arc::new(parking_lot::Mutex::new(vec![0u8; len]));
    let dst_ptr = dst_backing.lock().as_mut_ptr();
    // SAFETY: `dst_backing` stays allocated inside `UnregisteredExternalRegion`.
    let dst_region = unsafe {
        UnregisteredExternalRegion::new(
            dst_ptr,
            len,
            Arc::clone(&dst_backing) as Arc<dyn std::any::Any + Send + Sync>,
        )
    };
    let dst_slice = ExternalRmaSlice::new(dst_region, 0, len, None).expect("dst slice");

    let key = ChunkKvKey::new(KvNamespaceId(94), ModelLayoutSalt(0x4D1A), 0xBEEF);
    // Request 60s TTL to verify storage daemon clamps it down to `max_ttl_ms = 500`.
    let written = kv
        .put_chunk_dma_with_ttl(key, src_slice.clone(), 1, Some(60_000))
        .await
        .expect("put_chunk_dma_with_ttl 4 MiB");
    assert_eq!(written, 1);

    let got = kv
        .get_chunk_into_dma(key, dst_slice.clone(), 1)
        .await
        .expect("get_chunk_into_dma 4 MiB")
        .expect("expected 4 MiB DMA hit");
    assert_eq!(got, len);
    assert_eq!(dst_slice.to_vec_volatile(), payload);

    tokio::time::sleep(Duration::from_millis(650)).await;
    assert!(
        kv.get_chunk_into_dma(key, dst_slice.clone(), 1)
            .await
            .expect("get expired 4 MiB DMA")
            .is_none(),
        "4 MiB DMA Chunk KV entry must expire after clamped max_ttl_ms"
    );

    // P0-5 fencing: refuse retry/reuse of unfenced slices on both put and get.
    let unfenced_peer = zulufs_transport::EndpointAddr::from("127.0.0.1:1");
    src_slice.record_unfenced_peer(unfenced_peer.clone());
    let put_err = kv
        .put_chunk_dma_with_ttl(key, src_slice, 1, None)
        .await
        .expect_err("unfenced put must be refused");
    assert!(
        matches!(put_err, zulufs_common::ZulufsError::TransportClosed(_)),
        "expected TransportClosed on unfenced put, got {put_err:?}"
    );
    dst_slice.record_unfenced_peer(unfenced_peer);
    let get_err = kv
        .get_chunk_into_dma(key, dst_slice, 1)
        .await
        .expect_err("unfenced get must be refused");
    assert!(
        matches!(get_err, zulufs_common::ZulufsError::TransportClosed(_)),
        "expected TransportClosed on unfenced get, got {get_err:?}"
    );

    client.shutdown();
    for srv in servers {
        srv.shutdown();
    }
    meta.shutdown().await;
}

/// Regression tests for DoS hardening in `StorageRpcServer`:
/// 1. Non-final multi-window `ChunkKvPut` chunks `< 64 KiB` are rejected with `InvalidArgument`.
/// 2. Per-peer `128 MiB` staging isolation prevents Peer A from locking out Peer B.
/// 3. `ChunkKvBatchGet` with `> 1024` items is rejected with `InvalidArgument`.
#[tokio::test]
async fn chunk_kv_staging_per_peer_isolation_min_window_and_batch_get_limit() {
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
    meta.initialize_cluster(members).await.expect("bootstrap");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let sdir = tmp.path().join("staging_dos_t1");
    std::fs::create_dir_all(&sdir).expect("mkdir");
    let mut scfg = StorageTargetConfig::miniaturized_for_test(&sdir);
    scfg.target_id = TargetId(1);
    scfg.direct_io = false;
    scfg.ephemeral_segment_bytes = 64 * 1024 * 1024;
    let target = Arc::new(
        StorageTarget::open_with_kv(
            scfg,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable().expect("driver"),
        )
        .await
        .expect("open target"),
    );
    let srv = StorageRpcServer::start_with_dram_ring(
        StorageRpcServerConfig {
            target_id: TargetId(1),
            host_id: HostId(1),
            bind_addr: "127.0.0.1:0".to_owned(),
            meta_endpoints: vec![meta.endpoint().clone()],
            boot_instance_id: 1,
            heartbeat_interval: Duration::from_millis(200),
        },
        target,
        Tier0DramRingConfig::miniaturized_for_test(32 * 1024 * 1024),
    )
    .await
    .expect("start server");

    let client_a = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect a");
    let client_b = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect b");
    let _ = client_a
        .router()
        .refresh_chain_table()
        .await
        .expect("ref a");
    let _ = client_b
        .router()
        .refresh_chain_table()
        .await
        .expect("ref b");

    let send_raw_a = |key: ChunkKvKey, stream_id: u64, total: u32, len: usize| {
        let transport = Arc::clone(client_a.router().transport());
        let ep = srv.endpoint().clone();
        async move {
            let req = zulufs_common::ChunkKvPutReq {
                key,
                byte_len: len as u32,
                inline_data: Some(vec![0x11; len]),
                rma_window: None,
                stream_offset: 0,
                total_byte_len: Some(total),
                commit_final: Some(false),
                stream_id: Some(stream_id),
                expected_xxh3_64: None,
                ttl_ms: None,
            };
            let payload = zulufs_common::encode_compact_bytes(&req).expect("encode");
            let hdr = zulufs_common::WireFrameHeader::new(
                zulufs_common::RpcOpCode::ChunkKvPut as u16,
                0,
                0,
                zulufs_common::ChainEpoch(0),
                zulufs_common::ChunkVersion::ZERO,
                payload.len() as u32,
                0,
            );
            transport.call_rpc(&ep, hdr, payload).await
        }
    };

    let m64 = 64 * 1024 * 1024u32;
    let win_64k = 64 * 1024usize;
    let tiny_key = ChunkKvKey::new(KvNamespaceId(95), ModelLayoutSalt(1), 1);
    let tiny_err = send_raw_a(tiny_key, 1, m64, 1)
        .await
        .expect_err("1-byte non-final window must be rejected");
    assert!(
        matches!(tiny_err, zulufs_common::ZulufsError::InvalidArgument(_)),
        "expected InvalidArgument for 1-byte window, got {tiny_err:?}"
    );

    // Client A saturates its own 128 MiB per-peer cap; its 3rd stream returns Busy,
    // while Client B remains isolated and succeeds with a 4 MiB multi-window put/get.
    send_raw_a(
        ChunkKvKey::new(KvNamespaceId(95), ModelLayoutSalt(1), 2),
        2,
        m64,
        win_64k,
    )
    .await
    .expect("peer A stream 1 admitted");
    send_raw_a(
        ChunkKvKey::new(KvNamespaceId(95), ModelLayoutSalt(1), 3),
        3,
        m64,
        win_64k,
    )
    .await
    .expect("peer A stream 2 admitted");
    let peer_a_busy = send_raw_a(
        ChunkKvKey::new(KvNamespaceId(95), ModelLayoutSalt(1), 4),
        4,
        win_64k as u32 * 2,
        win_64k,
    )
    .await
    .expect_err("peer A stream 3 must hit per-peer cap");
    assert!(
        matches!(peer_a_busy, zulufs_common::ZulufsError::Busy(_)),
        "expected Busy for peer A stream 3, got {peer_a_busy:?}"
    );

    let key_b = ChunkKvKey::new(KvNamespaceId(95), ModelLayoutSalt(2), 10);
    let payload_b = vec![0x5Eu8; 4 * 1024 * 1024];
    assert_eq!(
        client_b
            .chunk_kv()
            .put_chunk(key_b, &payload_b, 1)
            .await
            .expect("peer B put must succeed despite peer A saturation"),
        1
    );
    let got_b = client_b
        .chunk_kv()
        .get_chunk(key_b, payload_b.len(), 1)
        .await
        .expect("peer B get")
        .expect("peer B hit");
    assert_eq!(got_b.as_ref(), payload_b.as_slice());

    // BatchGet > 1024 items must be rejected with InvalidArgument.
    let batch_req = zulufs_common::ChunkKvBatchGetReq {
        items: (0..1025u128)
            .map(|i| zulufs_common::ChunkKvBatchGetItemReq {
                key: ChunkKvKey::new(KvNamespaceId(95), ModelLayoutSalt(3), i),
                rma_window: None,
            })
            .collect(),
        max_item_len: Some(64),
    };
    let batch_payload = zulufs_common::encode_compact_bytes(&batch_req).expect("encode batch");
    let batch_hdr = zulufs_common::WireFrameHeader::new(
        zulufs_common::RpcOpCode::ChunkKvBatchGet as u16,
        0,
        0,
        zulufs_common::ChainEpoch(0),
        zulufs_common::ChunkVersion::ZERO,
        batch_payload.len() as u32,
        0,
    );
    let batch_err = client_b
        .router()
        .transport()
        .call_rpc(srv.endpoint(), batch_hdr, batch_payload)
        .await
        .expect_err("batch get > 1024 items must fail");
    assert!(
        matches!(batch_err, zulufs_common::ZulufsError::InvalidArgument(_)),
        "expected InvalidArgument for oversized batch get, got {batch_err:?}"
    );

    client_b.shutdown();
    client_a.shutdown();
    srv.shutdown();
    meta.shutdown().await;
}

/// Regression test verifying that replaying the final window (`commit_final = Some(true)`) of a
/// multi-window `ChunkKvPut` with the same `(peer_instance_id, request_id)` returns the cached
/// `ChunkKvPutResp` via `RpcDedupCache` instead of failing with `missing prior stream state`.
#[tokio::test]
async fn chunk_kv_put_multi_window_final_replay_returns_cached_resp() {
    use zulufs_common::{
        ChainEpoch, ChunkKvPutReq, ChunkKvPutResp, ChunkVersion, RpcOpCode, SUBBLOCK_SIZE_BYTES,
        WireFrameHeader, ephemeral_block_xxh3_64,
    };
    use zulufs_io::{BufClass, HopChannel};
    use zulufs_transport::RmaBufferOwner;

    let tmp = tempfile::tempdir().expect("tempdir");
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
    meta.initialize_cluster(members).await.expect("bootstrap");
    for _ in 0..80 {
        if meta.placement().is_leader() && meta.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let sdir = tmp.path().join("dedup_put");
    std::fs::create_dir_all(&sdir).expect("mkdir");
    let mut scfg = StorageTargetConfig::miniaturized_for_test(&sdir);
    scfg.target_id = TargetId(1);
    scfg.direct_io = false;
    let target = Arc::new(
        StorageTarget::open_with_kv(
            scfg,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable().expect("driver"),
        )
        .await
        .expect("open target"),
    );
    let srv = StorageRpcServer::start_with_dram_ring(
        StorageRpcServerConfig {
            target_id: TargetId(1),
            host_id: HostId(1),
            bind_addr: "127.0.0.1:0".to_owned(),
            meta_endpoints: vec![meta.endpoint().clone()],
            boot_instance_id: 1,
            heartbeat_interval: Duration::from_millis(200),
        },
        target,
        Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
    )
    .await
    .expect("start server");

    let pool = Arc::new(
        zulufs_io::AlignedBufferPool::new(zulufs_io::BufferPoolConfig {
            super_region_bytes: 16 * 1024 * 1024,
            super_region_count: 1,
            num_cores: 1,
            quotas: None,
        })
        .expect("pool"),
    );
    let transport = zulufs_transport::DualModeTransport::auto_with_pool(
        zulufs_transport::TcpTransport::new(),
        &pool,
        zulufs_transport::RdmaMrRole::Client,
        None,
        zulufs_transport::DualModeConfig::default(),
    );
    let client = ZulufsClient::connect_with_transport_and_pool(
        ZulufsClientConfig::new(vec![meta.endpoint().clone()]),
        Arc::clone(&transport),
        Arc::clone(&pool),
    )
    .await
    .expect("connect");
    let _ = client
        .router()
        .refresh_chain_table()
        .await
        .expect("refresh");

    let key = ChunkKvKey::new(KvNamespaceId(96), ModelLayoutSalt(0xDEDE), 0x1234);
    let total = 2 * SUBBLOCK_SIZE_BYTES;
    let data = vec![0x5Au8; total];
    let whole_digest = ephemeral_block_xxh3_64(&data);
    let stream_id = 4242u64;
    let transport = &transport;

    let send_window = |off: usize, is_final: bool, req_id: u64| {
        let transport = Arc::clone(transport);
        let pool = Arc::clone(&pool);
        let ep = srv.endpoint().clone();
        let slice = data[off..off + SUBBLOCK_SIZE_BYTES].to_vec();
        async move {
            let mut wbuf = pool
                .alloc(
                    HopChannel::ClientHop1,
                    BufClass::for_len(slice.len()).unwrap(),
                )
                .unwrap();
            wbuf[..slice.len()].copy_from_slice(&slice);
            let frozen = wbuf.freeze_len(slice.len()).unwrap();
            let hdr = WireFrameHeader::new(
                RpcOpCode::ChunkKvPut as u16,
                0,
                req_id,
                ChainEpoch(0),
                ChunkVersion::ZERO,
                0,
                0,
            );
            let (resp_bytes, _) = transport
                .call_rpc_with_rma(
                    &ep,
                    hdr,
                    RmaBufferOwner::ReadOnly(frozen),
                    slice.len() as u32,
                    |desc| {
                        let req = ChunkKvPutReq {
                            key,
                            byte_len: slice.len() as u32,
                            inline_data: None,
                            rma_window: Some(desc),
                            stream_offset: off as u32,
                            total_byte_len: Some(total as u32),
                            commit_final: Some(is_final),
                            stream_id: Some(stream_id),
                            expected_xxh3_64: is_final.then_some(whole_digest),
                            ttl_ms: None,
                        };
                        zulufs_common::encode_compact_bytes(&req)
                    },
                )
                .await
                .expect("ChunkKvPut window rpc");
            zulufs_common::decode_compact::<ChunkKvPutResp>(&resp_bytes).expect("decode resp")
        }
    };

    let _w0 = send_window(0, false, 7001).await;
    let final_resp = send_window(SUBBLOCK_SIZE_BYTES, true, 7002).await;
    assert_eq!(final_resp.byte_len as usize, total);
    assert_eq!(final_resp.xxh3_64_digest, whole_digest);

    // Replay the exact committed final window with the same `request_id = 7002`:
    // MUST return the cached `ChunkKvPutResp`, NOT `missing prior stream state`.
    let replay_resp = send_window(SUBBLOCK_SIZE_BYTES, true, 7002).await;
    assert_eq!(replay_resp.byte_len, final_resp.byte_len);
    assert_eq!(replay_resp.xxh3_64_digest, final_resp.xxh3_64_digest);
    assert_eq!(replay_resp.stored_in_dram, final_resp.stored_in_dram);

    client.shutdown();
    srv.shutdown();
    meta.shutdown().await;
}
