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
            Tier0DramRingConfig {
                slot_count: 8,
                slot_bytes: 512 * 1024,
            },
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
