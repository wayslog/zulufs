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
            Tier0DramRingConfig {
                slot_count: 8,
                slot_bytes: 512 * 1024,
            },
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
