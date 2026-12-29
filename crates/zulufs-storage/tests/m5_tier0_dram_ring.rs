//! Milestone M5 Step 5.2 unit/integration tests for `Tier0DramRing`, `DramDmaReadLease`,
//! segregated `Slot2M64M` (`>= 2 MiB`) NVMe ephemeral spill, and `xxh3_64` anti-`NaN` protection.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use zulufs_common::{
    CHUNK_SIZE_BYTES, ChunkKvKey, ExtentRun, KvNamespaceId, ModelLayoutSalt, ZulufsError,
};
use zulufs_io::{
    AlignedBufferPool, BufferPoolConfig, ChannelQuotas, DEFAULT_SUPER_REGION_BYTES, HopChannel,
    IoDriver, SUPER_REGION_ALIGN_BYTES,
};
use zulufs_kv::{MemoryEngine, RocksDbEngine};
use zulufs_storage::{
    EphemeralCaller, EphemeralEntryMeta, EphemeralKey, EphemeralReadOutcome, EphemeralReadReq,
    StorageTarget, StorageTargetConfig, Tier0DramRing, Tier0DramRingConfig, Tier0GetOutcome,
};

fn make_key(ns: u64, prefix: u128) -> ChunkKvKey {
    ChunkKvKey::new(KvNamespaceId(ns), ModelLayoutSalt(0xCAFE), prefix)
}

#[tokio::test]
async fn dram_dma_read_lease_prevents_in_place_overwrite_and_all_pinned_bypasses_to_nvme() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
    cfg.direct_io = false;
    let kv =
        Arc::new(RocksDbEngine::open(dir.path().join("kv"), cfg.rocksdb_config.clone()).unwrap());
    let driver = IoDriver::with_default_portable().expect("driver");
    let target = StorageTarget::open_with_kv(cfg, kv, driver)
        .await
        .expect("open target");

    // Tight 2-entry DRAM ring backed by RDMA-registered AlignedBufferPool Super-Region.
    let mut ring_cfg = Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024);
    ring_cfg.max_entries = Some(2);
    let ring = Tier0DramRing::new(ring_cfg);

    let k1 = make_key(1, 101);
    let k2 = make_key(1, 102);
    let k3 = make_key(1, 103);

    let v1_old = vec![0x11u8; 40_960];
    let v1_new = vec![0x99u8; 40_960];
    let v2 = vec![0x22u8; 40_960];
    let v3 = vec![0x33u8; 40_960];

    let p1 = ring
        .put_or_spill(&target, k1, &v1_old)
        .await
        .expect("put k1");
    assert!(p1.stored_in_dram);
    let p2 = ring.put_or_spill(&target, k2, &v2).await.expect("put k2");
    assert!(p2.stored_in_dram);

    // Pin BOTH DRAM slots with active DMA read leases!
    let pin1 = match ring.get_pinned_or_spill(&target, k1).await.expect("get k1") {
        Tier0GetOutcome::DramHit(p) => p,
        other => panic!("expected DramHit for k1, got {other:?}"),
    };
    let pin2 = match ring.get_pinned_or_spill(&target, k2).await.expect("get k2") {
        Tier0GetOutcome::DramHit(p) => p,
        other => panic!("expected DramHit for k2, got {other:?}"),
    };
    assert_eq!(ring.stats().active_pinned_slots, 2);

    // Overwriting pinned k1 MUST NOT mutate pin1's DMA buffer; since all slots are pinned,
    // it detaches pin1 anonymously and bypasses seamlessly to NVMe spill!
    let p1_over = ring
        .put_or_spill(&target, k1, &v1_new)
        .await
        .expect("overwrite pinned k1");
    assert!(!p1_over.stored_in_dram);
    assert_eq!(pin1.as_contiguous_slice(), Some(&v1_old[..]));

    // Inserting k3 while all slots are pinned also bypasses seamlessly to NVMe spill!
    let p3 = ring
        .put_or_spill(&target, k3, &v3)
        .await
        .expect("put k3 while all pinned");
    assert!(!p3.stored_in_dram);
    assert!(ring.stats().dram_bypasses >= 2);
    assert_eq!(pin1.as_contiguous_slice(), Some(&v1_old[..]));
    assert_eq!(pin2.as_contiguous_slice(), Some(&v2[..]));

    // Readers immediately see k1's NEW value and k3 from NVMe spill!
    match ring
        .get_pinned_or_spill(&target, k1)
        .await
        .expect("get k1 new")
    {
        Tier0GetOutcome::SpillHit { data: b, .. } => assert_eq!(&b[..], &v1_new[..]),
        other => panic!("expected SpillHit for k1_new, got {other:?}"),
    }
    match ring.get_pinned_or_spill(&target, k3).await.expect("get k3") {
        Tier0GetOutcome::SpillHit { data: b, .. } => assert_eq!(&b[..], &v3[..]),
        other => panic!("expected SpillHit for k3, got {other:?}"),
    }

    // Release DMA pins -> anonymous slots become immediately reusable!
    drop(pin1);
    drop(pin2);
    assert_eq!(ring.stats().active_pinned_slots, 0);

    let k4 = make_key(1, 104);
    let p4 = ring
        .put_or_spill(&target, k4, &[0x44u8; 8192])
        .await
        .expect("put k4");
    assert!(p4.stored_in_dram);
}

#[tokio::test]
async fn dram_eviction_spills_to_nvme_and_large_2m_uses_segregated_slot2m_path() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
    cfg.direct_io = false;
    let kv =
        Arc::new(RocksDbEngine::open(dir.path().join("kv"), cfg.rocksdb_config.clone()).unwrap());
    let driver = IoDriver::with_default_portable().expect("driver");
    let target = StorageTarget::open_with_kv(cfg, kv, driver)
        .await
        .expect("open target");

    let mut ring_cfg = Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024);
    ring_cfg.max_entries = Some(2);
    ring_cfg.max_block_bytes = 2 * 1024 * 1024;
    let ring = Tier0DramRing::new(ring_cfg);

    // Write 4 x 40 KiB blocks -> first 2 evict and spill to NVMe Fifo4K seg 0.
    for i in 0..4u128 {
        let payload = vec![(i as u8) + 1; 40_960];
        let _ = ring
            .put_or_spill(&target, make_key(7, i), &payload)
            .await
            .expect("put");
    }
    assert!(ring.stats().spill_evictions >= 2);

    for i in 0..4u128 {
        let expected = vec![(i as u8) + 1; 40_960];
        match ring
            .get_pinned_or_spill(&target, make_key(7, i))
            .await
            .expect("get")
        {
            Tier0GetOutcome::DramHit(p) => assert_eq!(p.as_contiguous_slice(), Some(&expected[..])),
            Tier0GetOutcome::SpillHit { data: b, .. } => assert_eq!(&b[..], &expected[..]),
            Tier0GetOutcome::Miss => panic!("unexpected miss for key {i}"),
        }
    }

    // Write a 3 MiB (`>= 2 MiB`) KVCache block exceeding max_block_bytes -> bypasses DRAM into segregated `Slot2M64M` seg 1+!
    let big_key = make_key(7, 999);
    let mut big_data = vec![0u8; 3 * 1024 * 1024];
    for (idx, b) in big_data.iter_mut().enumerate() {
        *b = (idx.wrapping_mul(31) & 0xFF) as u8;
    }
    let big_put = ring
        .put_or_spill(&target, big_key, &big_data)
        .await
        .expect("put 3MiB");
    assert!(!big_put.stored_in_dram);

    match ring
        .get_pinned_or_spill(&target, big_key)
        .await
        .expect("get 3MiB")
    {
        Tier0GetOutcome::SpillHit { data: b, .. } => assert_eq!(&b[..], &big_data[..]),
        other => panic!("expected SpillHit for 3MiB block, got {other:?}"),
    }

    // Verify Fifo4K seg 0 entries were NOT overwritten by Slot2M64M seg 1+!
    match ring
        .get_pinned_or_spill(&target, make_key(7, 0))
        .await
        .expect("get spilled k0")
    {
        Tier0GetOutcome::SpillHit { data: b, .. } => assert_eq!(&b[..], &vec![1u8; 40_960][..]),
        other => panic!("expected SpillHit for k0 after 3MiB write, got {other:?}"),
    }

    // Delete large block -> clean miss.
    assert!(ring.delete(&target, big_key).await.expect("delete 3MiB"));
    assert!(matches!(
        ring.get_pinned_or_spill(&target, big_key)
            .await
            .expect("get after delete"),
        Tier0GetOutcome::Miss
    ));
}

#[tokio::test]
async fn preregistered_super_region_absorbs_40k_to_64m_blocks_with_zero_ssd_writes_below_high_watermark()
 {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
    cfg.direct_io = false;
    let kv = Arc::new(MemoryEngine::new());
    let driver = IoDriver::with_default_portable().expect("driver");
    let target = Arc::new(
        StorageTarget::open_with_kv(cfg, kv, driver)
            .await
            .expect("open target"),
    );

    // 128 MiB across 2 x 64 MiB RDMA-registerable Super-Regions, 80% high watermark (~102.4 MiB).
    let mut ring_cfg = Tier0DramRingConfig::miniaturized_for_test(128 * 1024 * 1024);
    ring_cfg.super_region_bytes = DEFAULT_SUPER_REGION_BYTES;
    ring_cfg.max_block_bytes = CHUNK_SIZE_BYTES;
    ring_cfg.high_watermark_pct = 80;
    ring_cfg.low_watermark_pct = 60;
    let ring = Arc::new(Tier0DramRing::try_new(ring_cfg).expect("create 128MiB ring"));

    // Verify Super-Region iovecs are 2 MiB-aligned and sized at 64 MiB for `ibv_reg_mr`.
    let iovecs = ring.super_region_iovecs();
    assert_eq!(iovecs.len(), 2);
    for (idx, iov) in iovecs.iter().enumerate() {
        assert_eq!(iov.iov_len, DEFAULT_SUPER_REGION_BYTES);
        assert_eq!(
            (iov.iov_base as usize) % SUPER_REGION_ALIGN_BYTES,
            0,
            "SuperRegion {idx} must be 2 MiB aligned"
        );
    }

    let bg = ring.spawn_bg_spill_worker(Arc::clone(&target));

    // Absorb variable 40 KiB, 256 KiB, 2 MiB, 8 MiB, and 64 MiB blocks (~74.3 MiB < 80% of 128 MiB).
    let sizes = [
        40 * 1024usize,
        256 * 1024,
        2 * 1024 * 1024,
        8 * 1024 * 1024,
        64 * 1024 * 1024,
    ];
    for (idx, &len) in sizes.iter().enumerate() {
        let key = make_key(11, idx as u128 + 1);
        let fill = ((idx as u8) + 0x21) ^ 0x5A;
        let mut payload = vec![fill; len];
        payload[0] = idx as u8;
        payload[len - 1] = !idx as u8;

        let out = ring
            .put_or_spill(&target, key, &payload)
            .await
            .expect("put variable block");
        assert!(
            out.stored_in_dram,
            "block of {len} bytes must be absorbed in DRAM below 80% watermark"
        );
        assert_eq!(out.byte_len as usize, len);
    }

    // Zero SSD writes while below 80% high watermark!
    assert_eq!(
        target.metrics().await.ephemeral_writes,
        0,
        "below 80% watermark must incur 0 NVMe writes"
    );
    let stats = ring.stats();
    assert_eq!(stats.live_dram_entries, sizes.len());
    assert_eq!(stats.spill_evictions, 0);
    assert_eq!(stats.dram_bypasses, 0);

    // Read every block back as a zero-copy DMA-pinned Super-Region hit and verify pool coordinates.
    let pool_id = ring.buffer_pool().pool_id();
    for (idx, &len) in sizes.iter().enumerate() {
        let key = make_key(11, idx as u128 + 1);
        let fill = ((idx as u8) + 0x21) ^ 0x5A;
        match ring
            .get_pinned_or_spill(&target, key)
            .await
            .expect("get variable block")
        {
            Tier0GetOutcome::DramHit(pinned) => {
                assert_eq!(pinned.len(), len);
                assert!(pinned.lease().active_pins() >= 1);
                for seg in pinned.segments() {
                    assert_eq!(seg.pool_id(), pool_id);
                    assert!(usize::from(seg.super_region_id()) < iovecs.len());
                    assert!(
                        (seg.region_offset() as usize) + seg.capacity()
                            <= DEFAULT_SUPER_REGION_BYTES
                    );
                }
                if len <= 2 * 1024 * 1024 {
                    let s = pinned
                        .as_contiguous_slice()
                        .expect("single segment <= 2MiB");
                    assert_eq!(s[0], idx as u8);
                    assert_eq!(s[len - 1], !idx as u8);
                    assert_eq!(s[len / 2], fill);
                } else {
                    assert!(pinned.as_contiguous_slice().is_none());
                    let head = pinned.copy_range_to_bytes(0, 64);
                    let tail = pinned.copy_range_to_bytes(len - 64, len);
                    assert_eq!(head[0], idx as u8);
                    assert_eq!(head[32], fill);
                    assert_eq!(tail[63], !idx as u8);
                }
            }
            other => panic!("expected DramHit for {len} B block, got {other:?}"),
        }
    }

    // Also verify `Tier0DramRing::with_pool` over an externally constructed RDMA buffer pool.
    let ext_pool = AlignedBufferPool::new(BufferPoolConfig {
        super_region_bytes: 8 * 1024 * 1024,
        super_region_count: 1,
        num_cores: 2,
        quotas: Some(ChannelQuotas {
            client_hop1_pages: 4,
            chain_hop2_pages: 0,
            tail_hop3_pages: 0,
            read_staging_pages: 0,
            admin_bg_pages: 0,
        }),
    })
    .expect("external pool");
    let ext_ring = Tier0DramRing::with_pool(
        Tier0DramRingConfig::miniaturized_for_test(8 * 1024 * 1024),
        ext_pool.clone(),
        HopChannel::ClientHop1,
    )
    .expect("ring with external pool");
    assert_eq!(ext_ring.buffer_pool().pool_id(), ext_pool.pool_id());

    bg.shutdown().await;
}

#[tokio::test]
async fn high_watermark_80pct_triggers_async_background_nvme_spill_without_stalling_foreground() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
    cfg.direct_io = false;
    cfg.ephemeral_segment_bytes = 32 * 1024 * 1024;
    let kv = Arc::new(MemoryEngine::new());
    let driver = IoDriver::with_default_portable().expect("driver");
    let target = Arc::new(
        StorageTarget::open_with_kv(cfg, kv, driver)
            .await
            .expect("open target"),
    );

    // 16 MiB ring (8 x 2 MiB base pages): 80% high watermark = 12.8 MiB, 60% low = 9.6 MiB.
    let mut ring_cfg = Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024);
    ring_cfg.high_watermark_pct = 80;
    ring_cfg.low_watermark_pct = 60;
    let ring = Arc::new(Tier0DramRing::try_new(ring_cfg).expect("create 16MiB ring"));
    let bg = ring.spawn_bg_spill_worker(Arc::clone(&target));

    // Write 6 x 2 MiB blocks = 12 MiB (75% < 80%): zero NVMe writes!
    for i in 0..6u128 {
        let payload = vec![(i as u8) + 10; 2 * 1024 * 1024];
        let out = ring
            .put_or_spill(&target, make_key(20, i), &payload)
            .await
            .expect("put below watermark");
        assert!(out.stored_in_dram);
    }
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(target.metrics().await.ephemeral_writes, 0);
    assert_eq!(ring.stats().bg_spill_evictions, 0);

    // Write 7th 2 MiB block -> 14 MiB (87.5% >= 80%): foreground returns immediately in DRAM
    // and wakes background worker asynchronously!
    let k6_payload = vec![66u8; 2 * 1024 * 1024];
    let t0 = Instant::now();
    let out6 = ring
        .put_or_spill(&target, make_key(20, 6), &k6_payload)
        .await
        .expect("put crossing 80% watermark");
    let fg_elapsed = t0.elapsed();
    assert!(out6.stored_in_dram);
    assert_eq!(ring.stats().dram_bypasses, 0);
    assert!(
        fg_elapsed < Duration::from_secs(2),
        "foreground put took too long: {fg_elapsed:?}"
    );

    // Wait for background async worker to drain down to <= 60% (<= 9.6 MiB -> <= 4 x 2 MiB blocks).
    assert!(
        ring.wait_bg_spills_idle(Duration::from_secs(5)).await,
        "background spill worker did not settle below low watermark"
    );
    let st = ring.stats();
    assert!(
        st.bg_spill_evictions >= 3,
        "expected >= 3 background spills to reach <= 60% low watermark, got {st:?}"
    );
    assert!(
        st.used_dram_bytes * 100 <= st.capacity_bytes * 60,
        "used_dram_bytes ({}) did not drain to <= 60% of capacity ({})",
        st.used_dram_bytes,
        st.capacity_bytes
    );
    assert!(target.metrics().await.ephemeral_writes >= 3);

    // Every single one of the 7 blocks (both DRAM-resident and NVMe-spilled) reads back intact!
    let mut saw_dram_hit = 0usize;
    let mut saw_spill_hit = 0usize;
    for i in 0..7u128 {
        let expected_byte = if i == 6 { 66u8 } else { (i as u8) + 10 };
        match ring
            .get_pinned_or_spill(&target, make_key(20, i))
            .await
            .expect("get after bg spill")
        {
            Tier0GetOutcome::DramHit(p) => {
                saw_dram_hit += 1;
                let s = p.as_contiguous_slice().expect("2MiB single segment");
                assert_eq!(s.len(), 2 * 1024 * 1024);
                assert!(s.iter().all(|&b| b == expected_byte));
            }
            Tier0GetOutcome::SpillHit { data: b, .. } => {
                saw_spill_hit += 1;
                assert_eq!(b.len(), 2 * 1024 * 1024);
                assert!(b.iter().all(|&x| x == expected_byte));
            }
            Tier0GetOutcome::Miss => panic!("unexpected miss for key {i} after bg spill"),
        }
    }
    assert!(saw_dram_hit >= 1);
    assert!(saw_spill_hit >= 3);

    bg.shutdown().await;
}

#[tokio::test]
async fn ttl_expiry_lazy_cache_miss_and_in_place_ram_drop_without_nvme_spill() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
    cfg.direct_io = false;
    cfg.ephemeral_segment_bytes = 16 * 1024 * 1024;
    let kv = Arc::new(MemoryEngine::new());
    let driver = IoDriver::with_default_portable().expect("driver");
    let target = Arc::new(
        StorageTarget::open_with_kv(cfg, kv, driver)
            .await
            .expect("open target"),
    );

    // 1. Validate EphemeralEntryMeta encode/decode round-trip preserves `expires_at_ms`.
    let fifo_meta = EphemeralEntryMeta::Fifo4K {
        segment_id: 0,
        ring_generation_block: 42,
        physical_offset: 8192,
        byte_len: 40_960,
        block_count_4k: 10,
        xxh3_64_digest: 0x1234_5678_9ABC_DEF0,
        expires_at_ms: 99_999,
    };
    assert_eq!(
        EphemeralEntryMeta::decode(&fifo_meta.encode()).expect("decode fifo"),
        fifo_meta
    );
    let large_meta = EphemeralEntryMeta::Slot2M64M {
        segment_id: 1,
        extents: vec![ExtentRun {
            segment_id: 1,
            start_2m_unit: 0,
            start_subblock: 0,
            subblock_count: 2,
        }],
        byte_len: 3 * 1024 * 1024,
        xxh3_64_digest: 0xDEAD_BEEF_CAFE_BABE,
        expires_at_ms: 123_456,
    };
    assert_eq!(
        EphemeralEntryMeta::decode(&large_meta.encode()).expect("decode slot2m"),
        large_meta
    );

    // 2. Configure 8 MiB ring with daemon max_ttl_ms ceiling = 800 ms.
    let mut ring_cfg = Tier0DramRingConfig::miniaturized_for_test(8 * 1024 * 1024);
    ring_cfg.max_ttl_ms = 800;
    ring_cfg.high_watermark_pct = 80;
    ring_cfg.low_watermark_pct = 60;
    let ring = Arc::new(Tier0DramRing::try_new(ring_cfg).expect("create ring"));

    // ttl_ms == Some(0) is rejected cleanly.
    let err = ring
        .put_or_spill_with_ttl(&target, make_key(30, 0), &[0xAAu8; 4096], Some(0))
        .await
        .expect_err("ttl_ms=0 must be rejected");
    assert!(matches!(err, ZulufsError::InvalidArgument(_)));

    // Requested ttl_ms above daemon ceiling is clamped to max_ttl_ms (800 ms).
    let clamped_key = make_key(30, 1);
    let clamped_out = ring
        .put_or_spill_with_ttl(&target, clamped_key, &[0xBBu8; 40_960], Some(60_000))
        .await
        .expect("put clamped ttl");
    assert_eq!(clamped_out.effective_ttl_ms, Some(800));
    assert!(clamped_out.stored_in_dram);

    // 3. Lazy read-time expiration in DRAM returns clean CacheMiss once `now > expires_at`.
    let short_key = make_key(30, 2);
    let _ = ring
        .put_or_spill_with_ttl(&target, short_key, &[0xCCu8; 40_960], Some(500))
        .await
        .expect("put short ttl");
    assert!(matches!(
        ring.get_pinned_or_spill(&target, short_key).await.unwrap(),
        Tier0GetOutcome::DramHit(_)
    ));
    tokio::time::sleep(Duration::from_millis(620)).await;
    assert!(matches!(
        ring.get_pinned_or_spill(&target, short_key).await.unwrap(),
        Tier0GetOutcome::Miss
    ));
    assert!(ring.stats().ttl_dram_drops >= 1);

    // Clear clamped_key before watermark drop test.
    let _ = ring.delete(&target, clamped_key).await;

    // 4. Fill DRAM above 80% with short-TTL blocks (4 x 2 MiB = 100% of 8 MiB), wait for expiry,
    //    and run watermark eviction -> MUST discard all 4 in RAM with ZERO NVMe spill writes!
    let writes_before = target.metrics().await.ephemeral_writes;
    for i in 10..14u128 {
        let _ = ring
            .put_or_spill_with_ttl(
                &target,
                make_key(30, i),
                &vec![0x55u8; 2 * 1024 * 1024],
                Some(80),
            )
            .await
            .expect("put expiring 2MiB block");
    }
    tokio::time::sleep(Duration::from_millis(140)).await;
    let spilled = ring
        .drain_watermark_once(&target, true)
        .await
        .expect("drain watermark");
    assert_eq!(spilled, 0, "expired entries must NOT spill to NVMe");
    assert_eq!(
        target.metrics().await.ephemeral_writes,
        writes_before,
        "expired RAM entries must incur ZERO NVMe spill writes"
    );
    assert_eq!(ring.stats().live_dram_entries, 0);
    assert!(ring.stats().ttl_dram_drops >= 5);

    // 5. NVMe spill TTL expiry (both Fifo4K < 2 MiB and Slot2M64M >= 2 MiB):
    //    Use a 10 MiB (5-page) ring with generous ceiling so all 5 blocks fit in DRAM before
    //    `drain_watermark_once` spills the oldest 2 live TTL entries to NVMe.
    let mut spill_ring_cfg = Tier0DramRingConfig::miniaturized_for_test(10 * 1024 * 1024);
    spill_ring_cfg.max_ttl_ms = 5_000;
    spill_ring_cfg.high_watermark_pct = 80;
    spill_ring_cfg.low_watermark_pct = 60;
    let spill_ring = Arc::new(Tier0DramRing::try_new(spill_ring_cfg).expect("create 10MiB ring"));

    let spill_fifo_key = make_key(30, 100);
    let spill_large_key = make_key(30, 101);
    assert!(
        spill_ring
            .put_or_spill_with_ttl(&target, spill_fifo_key, &[0x77u8; 40_960], Some(800))
            .await
            .expect("put fifo ttl")
            .stored_in_dram
    );
    assert!(
        spill_ring
            .put_or_spill_with_ttl(
                &target,
                spill_large_key,
                &vec![0x88u8; 2 * 1024 * 1024],
                Some(800),
            )
            .await
            .expect("put large ttl")
            .stored_in_dram
    );
    // Fill remaining 3 x 2 MiB pages (5/5 physical pages -> 100% >= 80%) and drain to <= 60%!
    for i in 200..203u128 {
        assert!(
            spill_ring
                .put_or_spill(&target, make_key(30, i), &vec![0x11u8; 2 * 1024 * 1024])
                .await
                .expect("put filler")
                .stored_in_dram
        );
    }
    let spilled_live = spill_ring
        .drain_watermark_once(&target, true)
        .await
        .expect("spill live ttl entries");
    assert!(spilled_live >= 2);

    // Before expiry: both spilled entries hit from NVMe!
    assert!(matches!(
        spill_ring
            .get_pinned_or_spill(&target, spill_fifo_key)
            .await
            .unwrap(),
        Tier0GetOutcome::SpillHit { .. }
    ));
    assert!(matches!(
        spill_ring
            .get_pinned_or_spill(&target, spill_large_key)
            .await
            .unwrap(),
        Tier0GetOutcome::SpillHit { .. }
    ));

    // After expiry: lazy read-time expiration returns CacheMiss with ZERO additional NVMe disk reads!
    tokio::time::sleep(Duration::from_millis(950)).await;
    let reads_before = target.metrics().await.ephemeral_reads;
    assert!(matches!(
        spill_ring
            .get_pinned_or_spill(&target, spill_fifo_key)
            .await
            .unwrap(),
        Tier0GetOutcome::Miss
    ));
    assert!(matches!(
        spill_ring
            .get_pinned_or_spill(&target, spill_large_key)
            .await
            .unwrap(),
        Tier0GetOutcome::Miss
    ));
    // Direct NVMe read_ephemeral also enforces lazy expiration without disk read!
    assert_eq!(
        target
            .read_ephemeral(EphemeralReadReq {
                key: EphemeralKey::ChunkKv(spill_fifo_key),
                caller: EphemeralCaller::ChunkKv,
            })
            .await
            .unwrap(),
        EphemeralReadOutcome::CacheMiss
    );
    assert_eq!(
        target.metrics().await.ephemeral_reads,
        reads_before,
        "expired NVMe spill read must NOT touch disk"
    );
}

#[tokio::test]
async fn dma_read_lease_and_anti_aba_stress_under_concurrent_bg_watermark_spills() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
    cfg.direct_io = false;
    cfg.ephemeral_segment_bytes = 32 * 1024 * 1024;
    let kv = Arc::new(MemoryEngine::new());
    let driver = IoDriver::with_default_portable().expect("driver");
    let target = Arc::new(
        StorageTarget::open_with_kv(cfg, kv, driver)
            .await
            .expect("open target"),
    );

    // Tight 12 MiB ring (6 x 2 MiB pages) with background 80%->60% spill worker to maximize churn.
    let mut ring_cfg = Tier0DramRingConfig::miniaturized_for_test(12 * 1024 * 1024);
    ring_cfg.high_watermark_pct = 80;
    ring_cfg.low_watermark_pct = 60;
    ring_cfg.bg_sweep_interval = Duration::from_millis(5);
    let ring = Arc::new(Tier0DramRing::try_new(ring_cfg).expect("create stress ring"));
    let bg = ring.spawn_bg_spill_worker(Arc::clone(&target));

    let torn_reads = Arc::new(AtomicUsize::new(0));
    let mut tasks = Vec::new();
    let num_keys = 12u128;

    for worker in 0..8usize {
        let r = Arc::clone(&ring);
        let t = Arc::clone(&target);
        let torn = Arc::clone(&torn_reads);
        tasks.push(tokio::spawn(async move {
            let sizes = [40 * 1024usize, 256 * 1024, 2 * 1024 * 1024];
            for step in 0..32usize {
                let key_idx = ((worker * 7 + step) as u128) % num_keys;
                let key = make_key(99, key_idx);
                let fill = (((worker * 31 + step * 13) % 250) + 1) as u8;
                let sz = sizes[(worker + step) % sizes.len()];
                let payload = vec![fill; sz];
                let ttl = if step % 5 == 0 { Some(40) } else { None };

                let _ = r.put_or_spill_with_ttl(&t, key, &payload, ttl).await;

                // Read and hold DramDmaReadLease across async yield while verifying zero torn bytes!
                if let Ok(outcome) = r.get_pinned_or_spill(&t, key).await {
                    match outcome {
                        Tier0GetOutcome::DramHit(pinned) => {
                            let expected_first = pinned.segments()[0][0];
                            assert!(pinned.lease().active_pins() >= 1);
                            tokio::task::yield_now().await;
                            // Every byte in every segment must match `expected_first` (no torn overwrite!).
                            let all_match = pinned
                                .segments()
                                .iter()
                                .all(|seg| seg.iter().all(|&b| b == expected_first));
                            if !all_match {
                                torn.fetch_add(1, Ordering::Relaxed);
                            }
                            drop(pinned);
                        }
                        Tier0GetOutcome::SpillHit { data: bytes, .. } => {
                            if let Some(&first) = bytes.first()
                                && !bytes.iter().all(|&b| b == first)
                            {
                                torn.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        Tier0GetOutcome::Miss => {}
                    }
                }

                if step % 7 == 0 {
                    let _ = r.delete(&t, make_key(99, (key_idx + 1) % num_keys)).await;
                }
            }
        }));
    }

    for jh in tasks {
        jh.await.expect("stress worker panicked");
    }

    bg.shutdown().await;

    assert_eq!(
        torn_reads.load(Ordering::Relaxed),
        0,
        "detected torn bytes under concurrent DramDmaReadLease + bg spill stress"
    );
    assert_eq!(
        ring.stats().active_pinned_slots,
        0,
        "leaked active_dma_pins after all leases dropped"
    );

    // Delete all keys and verify zero leaked Super-Region buffers in AlignedBufferPool!
    for k in 0..num_keys {
        let _ = ring.delete(&target, make_key(99, k)).await;
    }
    assert_eq!(ring.stats().live_dram_entries, 0);
    assert_eq!(ring.stats().used_dram_bytes, 0);
    assert_eq!(
        ring.buffer_pool().stats().active_buffers,
        0,
        "leaked FixedBufSlice buffers in AlignedBufferPool"
    );
}

#[tokio::test]
async fn config_validation_default_ttl_large_overwrite_and_pinned_bg_watermark_edge_cases() {
    // 1. Validate invalid Tier0DramRingConfig combinations are cleanly rejected.
    let mut bad = Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024);
    bad.capacity_bytes = 3 * 1024 * 1024; // not a multiple of 2 MiB
    assert!(matches!(
        Tier0DramRing::try_new(bad),
        Err(ZulufsError::InvalidArgument(_))
    ));

    let mut bad = Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024);
    bad.high_watermark_pct = 0;
    assert!(matches!(
        Tier0DramRing::try_new(bad),
        Err(ZulufsError::InvalidArgument(_))
    ));

    let mut bad = Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024);
    bad.high_watermark_pct = 100;
    assert!(matches!(
        Tier0DramRing::try_new(bad),
        Err(ZulufsError::InvalidArgument(_))
    ));

    let mut bad = Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024);
    bad.high_watermark_pct = 60;
    bad.low_watermark_pct = 60;
    assert!(matches!(
        Tier0DramRing::try_new(bad),
        Err(ZulufsError::InvalidArgument(_))
    ));

    let mut bad = Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024);
    bad.max_ttl_ms = 0;
    assert!(matches!(
        Tier0DramRing::try_new(bad),
        Err(ZulufsError::InvalidArgument(_))
    ));

    let mut bad = Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024);
    bad.default_ttl_ms = Some(0);
    assert!(matches!(
        Tier0DramRing::try_new(bad),
        Err(ZulufsError::InvalidArgument(_))
    ));

    let mut bad = Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024);
    bad.max_entries = Some(0);
    assert!(matches!(
        Tier0DramRing::try_new(bad),
        Err(ZulufsError::InvalidArgument(_))
    ));

    // 2. Overwriting an existing large block filling 100% of a tight ring stays in DRAM!
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
    cfg.direct_io = false;
    let kv = Arc::new(MemoryEngine::new());
    let driver = IoDriver::with_default_portable().expect("driver");
    let target = Arc::new(
        StorageTarget::open_with_kv(cfg, kv, driver)
            .await
            .expect("open target"),
    );

    // Test 8 MiB full-ring overwrite with default_ttl_ms = None so overwrite semantics are
    // isolated from timer jitter, and test default_ttl_ms separately on a 40 KiB block.
    let tight_cfg = Tier0DramRingConfig::miniaturized_for_test(8 * 1024 * 1024);
    let tight_ring = Arc::new(Tier0DramRing::try_new(tight_cfg).expect("tight 8MiB ring"));

    let k_big = make_key(77, 1);
    let v1 = vec![0x11u8; 8 * 1024 * 1024];
    let v2 = vec![0x22u8; 8 * 1024 * 1024];
    let p1 = tight_ring
        .put_or_spill(&target, k_big, &v1)
        .await
        .expect("put 8MiB v1");
    assert!(p1.stored_in_dram);
    assert_eq!(p1.effective_ttl_ms, None);

    // Overwriting k_big in-place atomically swaps v1's Super-Region pages and installs v2 in DRAM!
    let p2 = tight_ring
        .put_or_spill(&target, k_big, &v2)
        .await
        .expect("overwrite 8MiB v2");
    assert!(p2.stored_in_dram);
    assert_eq!(target.metrics().await.ephemeral_writes, 0);
    match tight_ring
        .get_pinned_or_spill(&target, k_big)
        .await
        .expect("get v2")
    {
        Tier0GetOutcome::DramHit(p) => {
            assert_eq!(p.len(), 8 * 1024 * 1024);
            assert_eq!(p.copy_range_to_bytes(0, 16).as_ref(), &[0x22u8; 16]);
            assert_eq!(
                p.copy_range_to_bytes(8 * 1024 * 1024 - 16, 8 * 1024 * 1024)
                    .as_ref(),
                &[0x22u8; 16]
            );
        }
        other => panic!("expected DramHit for overwritten 8MiB block, got {other:?}"),
    }

    // default_ttl_ms applies and expires cleanly when caller omits ttl_ms.
    let mut ttl_cfg = Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024);
    ttl_cfg.default_ttl_ms = Some(500);
    let ttl_ring = Arc::new(Tier0DramRing::try_new(ttl_cfg).expect("default ttl ring"));
    let k_def = make_key(77, 2);
    let p_def = ttl_ring
        .put_or_spill(&target, k_def, &[0x33u8; 40_960])
        .await
        .expect("put default ttl");
    assert!(p_def.stored_in_dram);
    assert_eq!(p_def.effective_ttl_ms, Some(500));
    assert!(matches!(
        ttl_ring
            .get_pinned_or_spill(&target, k_def)
            .await
            .expect("get live default_ttl"),
        Tier0GetOutcome::DramHit(_)
    ));
    tokio::time::sleep(Duration::from_millis(620)).await;
    assert!(matches!(
        ttl_ring
            .get_pinned_or_spill(&target, k_def)
            .await
            .expect("get expired default_ttl"),
        Tier0GetOutcome::Miss
    ));

    // 3. Background watermark worker skips DMA-pinned entries without livelocking.
    let bg_cfg = Tier0DramRingConfig::miniaturized_for_test(8 * 1024 * 1024);
    let bg_ring = Arc::new(Tier0DramRing::try_new(bg_cfg).expect("bg 8MiB ring"));
    let bg = bg_ring.spawn_bg_spill_worker(Arc::clone(&target));

    let mut pins = Vec::new();
    for i in 0..4u128 {
        let k = make_key(78, i);
        let out = bg_ring
            .put_or_spill(&target, k, &vec![(i as u8) + 1; 2 * 1024 * 1024])
            .await
            .expect("put pinned block");
        assert!(out.stored_in_dram);
        if let Tier0GetOutcome::DramHit(p) = bg_ring.get_pinned_or_spill(&target, k).await.unwrap()
        {
            pins.push(p);
        } else {
            panic!("expected DramHit for pinned block {i}");
        }
    }
    // All 4 entries are DMA-pinned at 100% occupancy: wait_bg_spills_idle settles immediately
    // with 0 spills and 0 livelock.
    assert!(bg_ring.wait_bg_spills_idle(Duration::from_secs(2)).await);
    assert_eq!(bg_ring.stats().bg_spill_evictions, 0);
    assert_eq!(bg_ring.stats().active_pinned_slots, 4);

    // Drop pins -> next watermark sweep drains down to <= 60% (<= 4.8 MiB -> <= 2 entries).
    drop(pins);
    assert!(bg_ring.wait_bg_spills_idle(Duration::from_secs(3)).await);
    assert!(bg_ring.stats().bg_spill_evictions >= 2);
    assert!(bg_ring.stats().used_dram_bytes * 100 <= bg_ring.stats().capacity_bytes * 60);

    bg.shutdown().await;
}

#[tokio::test]
async fn forced_bg_spill_reclaims_fragmented_2m_base_pages_and_cancel_safety() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
    cfg.direct_io = false;
    cfg.ephemeral_segment_bytes = 32 * 1024 * 1024;
    let kv = Arc::new(MemoryEngine::new());
    let driver = IoDriver::with_default_portable().expect("driver");
    let target = Arc::new(
        StorageTarget::open_with_kv(cfg, kv, driver)
            .await
            .expect("open target"),
    );

    // 1. Physical 2 MiB base-page fragmentation recovery (`P1-2`):
    //    4 MiB ring (2 x 2 MiB base pages) with 1 core shard, occupied by one 40 KiB block
    //    (64 KiB class -> 1 base page) and one 200 KiB block (256 KiB class -> 2nd base page).
    //    Logical usage is only 320 KiB (~7.8% << 60% low watermark), yet 2/2 physical 2 MiB
    //    base pages are consumed!
    let mut frag_cfg = Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024);
    frag_cfg.pool_num_cores = 1;
    frag_cfg.bg_sweep_interval = Duration::from_millis(10);
    let frag_ring = Arc::new(Tier0DramRing::try_new(frag_cfg).expect("frag ring"));

    let k_small_64k = make_key(88, 1);
    let k_small_256k = make_key(88, 2);
    assert!(
        frag_ring
            .put_or_spill(&target, k_small_64k, &[0x11u8; 40 * 1024])
            .await
            .expect("put 40KiB")
            .stored_in_dram
    );
    assert!(
        frag_ring
            .put_or_spill(&target, k_small_256k, &[0x22u8; 200 * 1024])
            .await
            .expect("put 200KiB")
            .stored_in_dram
    );
    assert_eq!(
        frag_ring
            .buffer_pool()
            .channel_pages_in_use(HopChannel::ClientHop1),
        2,
        "expected both 2 MiB base pages to be held by distinct sub-classes"
    );

    // Spawn bg worker now; physical 2/2 base pages >= 80% immediately triggers proactive drain
    // down to <= low_watermark_pages (1 page) without stalling foreground puts!
    let bg = frag_ring.spawn_bg_spill_worker(Arc::clone(&target));
    assert!(
        frag_ring.wait_bg_spills_idle(Duration::from_secs(3)).await,
        "physical-page watermark spill did not settle"
    );
    assert!(
        frag_ring.stats().bg_spill_evictions >= 1,
        "expected physical-page watermark to evict >= 1 warm entry, got {:?}",
        frag_ring.stats()
    );
    assert!(
        frag_ring
            .buffer_pool()
            .channel_pages_in_use(HopChannel::ClientHop1)
            <= 1,
        "expected physical-page watermark drain to free down to <= 1 base page"
    );

    // Now a fresh 2 MiB block is absorbed directly into DRAM!
    let k_2m_dram = make_key(88, 4);
    let out_dram = frag_ring
        .put_or_spill(&target, k_2m_dram, &vec![0x44u8; 2 * 1024 * 1024])
        .await
        .expect("put 2MiB in DRAM after base-page reclaim");
    assert!(out_dram.stored_in_dram);

    // All 3 blocks remain intact across DRAM + NVMe spill!
    for (k, expected_byte, expected_len) in [
        (k_small_64k, 0x11u8, 40 * 1024usize),
        (k_small_256k, 0x22u8, 200 * 1024),
        (k_2m_dram, 0x44u8, 2 * 1024 * 1024),
    ] {
        match frag_ring
            .get_pinned_or_spill(&target, k)
            .await
            .expect("get")
        {
            Tier0GetOutcome::DramHit(p) => {
                assert_eq!(p.len(), expected_len);
                assert_eq!(p.as_contiguous_slice().unwrap()[0], expected_byte);
            }
            Tier0GetOutcome::SpillHit { data: b, .. } => {
                assert_eq!(b.len(), expected_len);
                assert_eq!(b[0], expected_byte);
            }
            Tier0GetOutcome::Miss => panic!("unexpected miss for key {k:?}"),
        }
    }
    bg.shutdown().await;

    // 2. Cancellation safety: dropping `drain_watermark_once` future mid-flight must NOT leak
    //    `bg_drain_active` / `bg_spills_in_flight` or leave `wait_bg_spills_idle` wedged!
    let cancel_cfg = Tier0DramRingConfig::miniaturized_for_test(8 * 1024 * 1024);
    let cancel_ring = Arc::new(Tier0DramRing::try_new(cancel_cfg).expect("cancel ring"));
    for i in 0..4u128 {
        assert!(
            cancel_ring
                .put_or_spill(&target, make_key(89, i), &vec![0x5Au8; 2 * 1024 * 1024])
                .await
                .expect("put")
                .stored_in_dram
        );
    }
    // Cancel after 0 ns (immediately drops future on first pending poll).
    let _ = tokio::time::timeout(
        Duration::from_nanos(1),
        cancel_ring.drain_watermark_once(&target, true),
    )
    .await;
    // Complete drain cleanly and verify `wait_bg_spills_idle` settles immediately.
    let _ = cancel_ring
        .drain_watermark_once(&target, true)
        .await
        .expect("subsequent drain");
    assert!(
        cancel_ring
            .wait_bg_spills_idle(Duration::from_secs(1))
            .await,
        "wait_bg_spills_idle wedged after cancelled drain_watermark_once"
    );

    // 3. Reinstalling a previously spilled key in DRAM (`had_spill = true`) and immediately
    //    spilling it back to NVMe must preserve the new value cleanly (no stale delete clobber).
    let k_reinstall = make_key(89, 0);
    let v_new = vec![0x99u8; 2 * 1024 * 1024];
    let p_new = cancel_ring
        .put_or_spill(&target, k_reinstall, &v_new)
        .await
        .expect("reinstall spilled key");
    assert!(p_new.stored_in_dram);
    // Push above 80% again and spill `k_reinstall` back out.
    for i in 10..13u128 {
        let _ = cancel_ring
            .put_or_spill(&target, make_key(89, i), &vec![0x77u8; 2 * 1024 * 1024])
            .await
            .expect("fill");
    }
    let _ = cancel_ring
        .drain_watermark_once(&target, true)
        .await
        .expect("drain reinstalled");
    match cancel_ring
        .get_pinned_or_spill(&target, k_reinstall)
        .await
        .expect("get reinstalled")
    {
        Tier0GetOutcome::DramHit(p) => assert_eq!(p.as_contiguous_slice().unwrap()[0], 0x99),
        Tier0GetOutcome::SpillHit { data: b, .. } => assert_eq!(b[0], 0x99),
        Tier0GetOutcome::Miss => panic!("reinstalled spilled key was lost"),
    }
}

#[tokio::test]
async fn super_region_div_ceil_1_page_ring_shared_pool_and_spill_index_bounded_memory() {
    // 1. `[P1-1]` Non-divisor capacity (100 MiB with 64 MiB Super-Regions) preserves full 64 MiB
    //    Super-Regions (`2 x 64 MiB`) while capping `ClientHop1` quota strictly to 50 base pages.
    let mut cfg_100m = Tier0DramRingConfig::miniaturized_for_test(100 * 1024 * 1024);
    cfg_100m.super_region_bytes = DEFAULT_SUPER_REGION_BYTES;
    cfg_100m.pool_num_cores = 0; // verify auto-detected core cap `(total_pages / 32).clamp(1, 16)`
    let ring_100m = Tier0DramRing::try_new(cfg_100m).expect("100MiB ring with 64MiB Super-Regions");
    let iovecs = ring_100m.super_region_iovecs();
    assert_eq!(iovecs.len(), 2);
    assert_eq!(iovecs[0].iov_len, DEFAULT_SUPER_REGION_BYTES);
    assert_eq!(iovecs[1].iov_len, DEFAULT_SUPER_REGION_BYTES);
    assert_eq!(
        ring_100m
            .buffer_pool()
            .quotas()
            .quota_for(HopChannel::ClientHop1),
        50
    );
    drop(ring_100m);

    let dir = tempfile::tempdir().expect("tempdir");
    let mut tcfg = StorageTargetConfig::miniaturized_for_test(dir.path());
    tcfg.direct_io = false;
    tcfg.virtual_slices = 1; // deterministic single slice to exercise FIFO wrap-around
    tcfg.ephemeral_segment_bytes = 256 * 1024; // 256 KiB Fifo4K ring -> wraps quickly
    let kv = Arc::new(MemoryEngine::new());
    let driver = IoDriver::with_default_portable().expect("driver");
    let target = Arc::new(
        StorageTarget::open_with_kv(tcfg, kv, driver)
            .await
            .expect("open target"),
    );

    // 2. `[P1-2]` A 2 MiB (1-page) ring must NEVER drain a single small entry down to 0 pages.
    let one_page_cfg = Tier0DramRingConfig::miniaturized_for_test(2 * 1024 * 1024);
    let one_page_ring = Arc::new(Tier0DramRing::try_new(one_page_cfg).expect("2MiB 1-page ring"));
    let bg_1p = one_page_ring.spawn_bg_spill_worker(Arc::clone(&target));
    let k_1p = make_key(120, 1);
    assert!(
        one_page_ring
            .put_or_spill(&target, k_1p, &[0xABu8; 40_960])
            .await
            .expect("put 40KiB in 1-page ring")
            .stored_in_dram
    );
    assert!(
        one_page_ring
            .wait_bg_spills_idle(Duration::from_secs(2))
            .await
    );
    assert_eq!(
        one_page_ring.stats().live_dram_entries,
        1,
        "1-page ring must not drain below low_watermark_pages=1"
    );
    assert_eq!(one_page_ring.stats().bg_spill_evictions, 0);
    bg_1p.shutdown().await;

    // 3. `[P1-7]` Sharing `StorageTarget`'s `AlignedBufferPool` requires >= 1 page headroom and
    //    spills via `HopChannel::AdminBg` without `ClientHop1` self-deadlock!
    let shared_pool = target.pool().clone();
    let hop1_pages = shared_pool.quotas().quota_for(HopChannel::ClientHop1);
    assert!(
        hop1_pages >= 2,
        "test target pool must have >= 2 ClientHop1 pages"
    );
    // Using 100% of shared ClientHop1 pages (0 headroom) is rejected cleanly.
    let no_headroom_cfg = Tier0DramRingConfig::miniaturized_for_test(hop1_pages * 2 * 1024 * 1024);
    assert!(matches!(
        Tier0DramRing::with_pool(no_headroom_cfg, shared_pool.clone(), HopChannel::ClientHop1),
        Err(ZulufsError::InvalidArgument(_))
    ));
    // Leaving >= 1 page headroom succeeds and spills cleanly without deadlocking!
    let mut shared_cfg =
        Tier0DramRingConfig::miniaturized_for_test((hop1_pages - 1) * 2 * 1024 * 1024);
    shared_cfg.max_entries = Some(1);
    let shared_ring = Tier0DramRing::with_pool(shared_cfg, shared_pool, HopChannel::ClientHop1)
        .expect("shared pool ring with headroom");
    assert!(
        shared_ring
            .put_or_spill(&target, make_key(121, 1), &[0x11u8; 40_960])
            .await
            .expect("shared put 1")
            .stored_in_dram
    );
    assert!(
        shared_ring
            .put_or_spill(&target, make_key(121, 2), &[0x22u8; 40_960])
            .await
            .expect("shared put 2 spills via AdminBg without ClientHop1 deadlock")
            .stored_in_dram
    );
    assert!(shared_ring.stats().spill_evictions >= 1);

    // 4. `[P0-3]` + `[P2-1]` Bounded `spill_index` under continuous NVMe wrap-around + bg TTL sweep
    //    and non-blocking deferred NVMe delete when overwriting a live spilled key back into DRAM.
    let mut leak_cfg = Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024);
    leak_cfg.max_entries = Some(1);
    leak_cfg.bg_sweep_interval = Duration::from_millis(10);
    let leak_ring = Arc::new(Tier0DramRing::try_new(leak_cfg).expect("leak check ring"));
    let bg_leak = leak_ring.spawn_bg_spill_worker(Arc::clone(&target));

    // Write 32 x 40 KiB blocks (~1.28 MiB >> 256 KiB Fifo4K ring): wrap-around evictions must prune
    // `spill_index` so `live_spill_entries` stays strictly bounded (`<= 8`), never growing to 32!
    for i in 0..32u128 {
        let _ = leak_ring
            .put_or_spill(&target, make_key(122, i), &[0x44u8; 40_960])
            .await
            .expect("spill churn");
        let _ = leak_ring.wait_bg_spills_idle(Duration::from_secs(2)).await;
    }
    assert!(
        leak_ring.stats().live_spill_entries <= 8,
        "spill_index leaked wrap-around evicted entries: {}",
        leak_ring.stats().live_spill_entries
    );

    // `[P0-3]` Background `sweep_expired_spills` MUST remove expired entries directly from
    // `spill_index`, increment `ttl_spill_drops`, and queue NVMe deletion without any read!
    // Pin `k_anchor` in the single DRAM slot so `k_exp` deterministically bypasses into `spill_index`.
    let k_anchor = make_key(122, 998);
    assert!(
        leak_ring
            .put_or_spill(&target, k_anchor, &[0x51u8; 40_960])
            .await
            .expect("fill single DRAM slot")
            .stored_in_dram
    );
    let pin_anchor = match leak_ring
        .get_pinned_or_spill(&target, k_anchor)
        .await
        .expect("pin k_anchor")
    {
        Tier0GetOutcome::DramHit(p) => p,
        other => panic!("expected DramHit for k_anchor, got {other:?}"),
    };
    let k_exp = make_key(122, 999);
    let exp_out = leak_ring
        .put_or_spill_with_ttl(&target, k_exp, &[0x55u8; 40_960], Some(120))
        .await
        .expect("bypass expiring key into spill_index");
    assert!(
        !exp_out.stored_in_dram,
        "k_exp must bypass into NVMe spill_index while DRAM slot is pinned"
    );
    let spill_drops_before = leak_ring.stats().ttl_spill_drops;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let _ = leak_ring.drain_watermark_once(&target, true).await;
    assert!(
        leak_ring.stats().ttl_spill_drops > spill_drops_before,
        "background sweep_expired_spills must strictly increment ttl_spill_drops"
    );
    // Verify the expired entry was also deleted from NVMe by deferred delete drain.
    assert!(matches!(
        target
            .read_ephemeral(zulufs_storage::EphemeralReadReq {
                key: EphemeralKey::ChunkKv(k_exp),
                caller: zulufs_storage::EphemeralCaller::ChunkKv,
            })
            .await
            .expect("read expired nvme"),
        zulufs_storage::EphemeralReadOutcome::CacheMiss
    ));
    drop(pin_anchor);
    let _ = leak_ring.delete(&target, k_anchor).await;
    assert!(leak_ring.wait_bg_spills_idle(Duration::from_secs(2)).await);

    // `[P2-1]` Overwrite a LIVE spilled key back into DRAM with bg worker active: foreground put
    // returns immediately without blocking on NVMe delete, and `wait_bg_spills_idle` drains the
    // deferred delete so the stale NVMe copy is cleaned up while DRAM serves the fresh value!
    bg_leak.shutdown().await;
    let mut def_cfg = Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024);
    def_cfg.max_entries = Some(4);
    def_cfg.bg_sweep_interval = Duration::from_millis(10);
    let def_ring = Arc::new(Tier0DramRing::try_new(def_cfg).expect("deferred delete ring"));
    let bg_def = def_ring.spawn_bg_spill_worker(Arc::clone(&target));
    let k_live_spill = make_key(122, 1001);
    assert!(
        def_ring
            .put_or_spill(&target, k_live_spill, &[0x61u8; 40_960])
            .await
            .expect("put k0")
            .stored_in_dram
    );
    for i in 1002..=1004u128 {
        assert!(
            def_ring
                .put_or_spill(&target, make_key(122, i), &[0x63u8; 40_960])
                .await
                .expect("fill to 4/4 >= 80%")
                .stored_in_dram
        );
    }
    assert!(
        def_ring.wait_bg_spills_idle(Duration::from_secs(2)).await,
        "bg worker did not spill k_live_spill to NVMe"
    );
    assert!(matches!(
        target
            .read_ephemeral(zulufs_storage::EphemeralReadReq {
                key: EphemeralKey::ChunkKv(k_live_spill),
                caller: zulufs_storage::EphemeralCaller::ChunkKv,
            })
            .await
            .expect("verify k_live_spill is live on NVMe"),
        zulufs_storage::EphemeralReadOutcome::Hit { .. }
    ));
    // Reinstall `k_live_spill` back into DRAM (3/4 = 75% < 80% high watermark, `had_spill == true`):
    // bg worker drains `pending_nvme_deletes` asynchronously without re-spilling `0x62`!
    let reinstall = def_ring
        .put_or_spill(&target, k_live_spill, &[0x62u8; 40_960])
        .await
        .expect("reinstall live spilled key into DRAM");
    assert!(reinstall.stored_in_dram);
    assert!(
        def_ring.wait_bg_spills_idle(Duration::from_secs(2)).await,
        "deferred NVMe delete did not settle"
    );
    assert!(matches!(
        target
            .read_ephemeral(zulufs_storage::EphemeralReadReq {
                key: EphemeralKey::ChunkKv(k_live_spill),
                caller: zulufs_storage::EphemeralCaller::ChunkKv,
            })
            .await
            .expect("check stale nvme deleted"),
        zulufs_storage::EphemeralReadOutcome::CacheMiss
    ));
    match def_ring
        .get_pinned_or_spill(&target, k_live_spill)
        .await
        .expect("get reinstalled DRAM value")
    {
        Tier0GetOutcome::DramHit(p) => assert_eq!(p.as_contiguous_slice().unwrap()[0], 0x62),
        other => panic!("expected DramHit(0x62), got {other:?}"),
    }
    bg_def.shutdown().await;

    // 5. `[P0-3]` `EphemeralLargeSlotAllocator::fifo_order` compacts under continuous expiry churn.
    let mut large_alloc = zulufs_storage::EphemeralLargeSlotAllocator::new(
        zulufs_common::SliceId(0),
        16 * 1024 * 1024, // 8 x 2 MiB units
    );
    let past_deadline = zulufs_common::monotonic_now_ms().saturating_sub(1);
    for i in 0..400u128 {
        let k = EphemeralKey::ChunkKv(make_key(123, i));
        let (seg_id, extents, _evicted) = large_alloc
            .reserve_units(2 * 1024 * 1024)
            .expect("reserve 2MiB unit");
        let _ =
            large_alloc.commit_entry(k, seg_id, extents, 2 * 1024 * 1024, i as u64, past_deadline);
    }
    assert!(
        large_alloc.fifo_order_len() <= 100,
        "EphemeralLargeSlotAllocator::fifo_order leaked: len={}",
        large_alloc.fifo_order_len()
    );
}

#[tokio::test]
async fn shared_pool_watermark_isolation_atomic_replace_rollback_and_mid_spill_ttl_safety() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut tcfg = StorageTargetConfig::miniaturized_for_test(dir.path());
    tcfg.direct_io = false;
    tcfg.virtual_slices = 1;
    tcfg.ephemeral_segment_bytes = 8 * 1024 * 1024; // 4 x 2 MiB Slot2M64M units
    let target = Arc::new(
        StorageTarget::open_with_kv(
            tcfg,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable().expect("driver"),
        )
        .await
        .expect("open target"),
    );

    // 1. Shared-pool watermark isolation: when `Tier0DramRing::with_pool` shares a large
    //    `ClientHop1` quota (e.g., 16 pages) with a smaller ring (`4 MiB` = 2 pages), holding
    //    a few external `ClientHop1` pages (< 80% of channel quota) must NOT spuriously drain
    //    the ring's hot DRAM entries!
    let shared_pool = target.pool().clone();
    let hop1_quota = shared_pool.quotas().quota_for(HopChannel::ClientHop1);
    assert!(hop1_quota >= 6, "expected >= 6 ClientHop1 pages");
    let small_ring_cfg = Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024);
    let shared_ring = Arc::new(
        Tier0DramRing::with_pool(small_ring_cfg, shared_pool.clone(), HopChannel::ClientHop1)
            .expect("shared ring"),
    );
    let k_hot = make_key(140, 1);
    assert!(
        shared_ring
            .put_or_spill(&target, k_hot, &[0xAAu8; 40_960])
            .await
            .expect("put hot")
            .stored_in_dram
    );
    // Simulate concurrent StorageTarget durable buffers consuming 2 x 2 MiB pages on ClientHop1
    // (total 3 pages < 80% of hop1_quota, even though 3 >= 80% of ring's 2-page budget!).
    let ext1 = shared_pool
        .alloc_for_len(HopChannel::ClientHop1, 2 * 1024 * 1024)
        .expect("ext page 1");
    let ext2 = shared_pool
        .alloc_for_len(HopChannel::ClientHop1, 2 * 1024 * 1024)
        .expect("ext page 2");
    let drained = shared_ring
        .drain_watermark_once(&target, true)
        .await
        .expect("drain check");
    assert_eq!(
        drained, 0,
        "external ClientHop1 usage below channel high watermark must not spuriously drain DRAM"
    );
    assert_eq!(shared_ring.stats().live_dram_entries, 1);
    drop(ext1);
    drop(ext2);

    // 2. `try_atomic_replace_existing` rollback safety on shared 2 MiB base page:
    //    4 MiB ring (2 x 2 MiB pages, 1 core): k1 (40 KiB) + k2 (40 KiB) share page 0, k3
    //    (200 KiB) occupies page 1 -> 2/2 base pages full. Overwriting k1 with 2 MiB cannot
    //    free page 0 (k2 still pins it), so `try_atomic_replace_existing` must roll back k1
    //    cleanly and sync-spill / bypass without losing k1, k2, or k3!
    let mut rb_cfg = Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024);
    rb_cfg.pool_num_cores = 1;
    let rb_ring = Arc::new(Tier0DramRing::try_new(rb_cfg).expect("rollback ring"));
    let k1 = make_key(141, 1);
    let k2 = make_key(141, 2);
    let k3 = make_key(141, 3);
    assert!(
        rb_ring
            .put_or_spill(&target, k1, &[0x11u8; 40 * 1024])
            .await
            .unwrap()
            .stored_in_dram
    );
    assert!(
        rb_ring
            .put_or_spill(&target, k2, &[0x22u8; 40 * 1024])
            .await
            .unwrap()
            .stored_in_dram
    );
    assert!(
        rb_ring
            .put_or_spill(&target, k3, &[0x33u8; 200 * 1024])
            .await
            .unwrap()
            .stored_in_dram
    );
    let new_k1 = vec![0x99u8; 2 * 1024 * 1024];
    let _ = rb_ring
        .put_or_spill(&target, k1, &new_k1)
        .await
        .expect("overwrite k1 with 2MiB on exhausted shared-page ring");
    for (k, exp_byte, exp_len) in [
        (k1, 0x99u8, 2 * 1024 * 1024usize),
        (k2, 0x22u8, 40 * 1024),
        (k3, 0x33u8, 200 * 1024),
    ] {
        match rb_ring.get_pinned_or_spill(&target, k).await.unwrap() {
            Tier0GetOutcome::DramHit(p) => {
                assert_eq!(p.len(), exp_len);
                assert_eq!(p.as_contiguous_slice().unwrap()[0], exp_byte);
            }
            Tier0GetOutcome::SpillHit { data, .. } => {
                assert_eq!(data.len(), exp_len);
                assert_eq!(data[0], exp_byte);
            }
            Tier0GetOutcome::Miss => panic!("key {k:?} lost during atomic-replace rollback"),
        }
    }

    // 3. `[P1-3]` Mid-spill TTL expiration stress on `Slot2M64M` (`2 MiB` blocks):
    //    Concurrently insert short-TTL (`15–35 ms`) 2 MiB blocks into a 6 MiB ring while a
    //    background spill worker and concurrent readers race TTL expiry against NVMe spills.
    //    After expiry + settle, zero phantom expired entries may remain in `spill_index`, and
    //    all 4 x 2 MiB `Slot2M64M` units on NVMe must remain cleanly allocatable (no leaks!).
    let mut mid_cfg = Tier0DramRingConfig::miniaturized_for_test(6 * 1024 * 1024);
    mid_cfg.bg_sweep_interval = Duration::from_millis(5);
    let mid_ring = Arc::new(Tier0DramRing::try_new(mid_cfg).expect("mid-spill ttl ring"));
    let bg_mid = mid_ring.spawn_bg_spill_worker(Arc::clone(&target));
    let payload_2m = vec![0x7Du8; 2 * 1024 * 1024];

    for round in 0..8u128 {
        let ttl = 15 + ((round as u64 % 3) * 10);
        let k = make_key(142, round);
        let _ = mid_ring
            .put_or_spill_with_ttl(&target, k, &payload_2m, Some(ttl))
            .await
            .expect("put expiring 2MiB");
        // Race a reader right around expiry while bg worker spills.
        let _ = mid_ring.get_pinned_or_spill(&target, k).await;
        tokio::time::sleep(Duration::from_millis(8)).await;
    }
    tokio::time::sleep(Duration::from_millis(120)).await;
    let _ = mid_ring.drain_watermark_once(&target, true).await;
    assert!(mid_ring.wait_bg_spills_idle(Duration::from_secs(2)).await);
    assert_eq!(
        mid_ring.stats().live_spill_entries,
        0,
        "phantom expired Slot2M64M entries leaked into spill_index: {:?}",
        mid_ring.stats()
    );
    // Verify full 8 MiB `Slot2M64M` capacity on NVMe is cleanly usable (0 orphaned units!).
    let full_8m = vec![0x5Cu8; 8 * 1024 * 1024];
    let w_full = target
        .write_ephemeral(zulufs_storage::EphemeralWriteReq {
            key: EphemeralKey::ChunkKv(make_key(142, 999)),
            data: bytes::Bytes::from(full_8m),
            expires_at_ms: 0,
            ttl_ms: None,
        })
        .await
        .expect("full 8MiB Slot2M64M write must succeed with 0 leaked units");
    assert!(w_full.nvme_token.is_some());
    bg_mid.shutdown().await;
}

/// Regression test for `[P1-R2-1]`: cancelling `StorageTarget::write_ephemeral` and
/// `Tier0DramRing::drain_watermark_once` mid-I/O (1 ns timeout) must NEVER permanently leak
/// `Slot2M64M` (`2 MiB`) physical units (`NoSpaceHard`).
#[tokio::test]
async fn slot2m64m_write_ephemeral_and_drain_cancel_never_leak_2mib_units() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut tcfg = StorageTargetConfig::miniaturized_for_test(tmp.path());
    tcfg.direct_io = false;
    tcfg.ephemeral_segment_bytes = 8 * 1024 * 1024; // Exactly 4 x 2 MiB Slot2M64M units
    let target = Arc::new(
        StorageTarget::open_with_kv(
            tcfg,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable().expect("driver"),
        )
        .await
        .expect("open target"),
    );

    let payload_4m = bytes::Bytes::from(vec![0xA5u8; 4 * 1024 * 1024]); // 2 x 2 MiB units
    for iter in 0..32u128 {
        let key = EphemeralKey::ChunkKv(make_key(201, iter));
        let _ = tokio::time::timeout(
            Duration::from_nanos(1),
            target.write_ephemeral(zulufs_storage::EphemeralWriteReq {
                key,
                data: payload_4m.clone(),
                expires_at_ms: 0,
                ttl_ms: None,
            }),
        )
        .await;
    }

    // Also cancel `drain_watermark_once` while spilling a 4 MiB DRAM block to `Slot2M64M`.
    let mut cfg = Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024);
    cfg.high_watermark_pct = 80;
    cfg.low_watermark_pct = 50;
    let ring = Arc::new(Tier0DramRing::try_new(cfg).expect("ring"));
    for iter in 0..16u128 {
        let k = make_key(202, iter);
        let _ = ring.put_or_spill(&target, k, &payload_4m).await.unwrap();
        let _ = tokio::time::timeout(
            Duration::from_nanos(1),
            ring.drain_watermark_once(&target, true),
        )
        .await;
    }

    // Allow any fallback `Handle::spawn` rollback tasks to complete.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Immediately verify ALL 4 x 2 MiB = 8 MiB `Slot2M64M` units are allocatable (0 leaks!).
    let full_8m = bytes::Bytes::from(vec![0x5Au8; 8 * 1024 * 1024]);
    let full_key = EphemeralKey::ChunkKv(make_key(203, 1));
    let w = target
        .write_ephemeral(zulufs_storage::EphemeralWriteReq {
            key: full_key,
            data: full_8m.clone(),
            expires_at_ms: 0,
            ttl_ms: None,
        })
        .await
        .expect("full-capacity 8 MiB Slot2M64M allocation must succeed with 0 leaked units");
    assert!(w.nvme_token.is_some());
    match target
        .read_ephemeral(zulufs_storage::EphemeralReadReq {
            key: full_key,
            caller: zulufs_storage::EphemeralCaller::ChunkKv,
        })
        .await
        .unwrap()
    {
        zulufs_storage::EphemeralReadOutcome::Hit { data, .. } => assert_eq!(data, full_8m),
        zulufs_storage::EphemeralReadOutcome::CacheMiss => panic!("expected 8 MiB hit"),
    }
}

/// Regression test for `[P1-R2-2]` and `[P2-R2-2]`:
/// 1. Multi-core (`4` threads), multi-class (`16K / 64K / 256K`) `Tier0DramRing::with_pool` packs
///    sub-slots across cores while capping its owned physical `2 MiB` base pages strictly
///    `<= ring_pages`, preserving external `ClientHop1` headroom.
/// 2. External `ClientHop1` load `>= 80%` does NOT drain `Tier0DramRing` to `0` live DRAM entries.
/// 3. Tight `4 MiB -> 4 MiB` overwrite reclaims `Size2M` segments zero-copy via `try_into_mut`.
#[tokio::test]
async fn shared_pool_multicore_multiclass_packing_caps_ring_pages_and_resists_external_pressure() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut tcfg = StorageTargetConfig::miniaturized_for_test(tmp.path());
    tcfg.direct_io = false;
    tcfg.ephemeral_segment_bytes = 32 * 1024 * 1024;
    tcfg.buffer_pool_config = BufferPoolConfig {
        super_region_bytes: 32 * 1024 * 1024,
        super_region_count: 1,
        num_cores: 4,
        quotas: Some(ChannelQuotas {
            client_hop1_pages: 8,
            chain_hop2_pages: 2,
            tail_hop3_pages: 2,
            read_staging_pages: 0,
            admin_bg_pages: 4,
        }),
    };
    let target = Arc::new(
        StorageTarget::open_with_kv(
            tcfg,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable().expect("driver"),
        )
        .await
        .expect("open target"),
    );

    // Part 1: 4-core shared pool (ClientHop1 = 12 pages), ring_pages = 3 (6 MiB).
    let pool = AlignedBufferPool::new(BufferPoolConfig {
        super_region_bytes: 36 * 1024 * 1024, // 18 pages
        super_region_count: 1,
        num_cores: 4,
        quotas: Some(ChannelQuotas {
            client_hop1_pages: 12,
            chain_hop2_pages: 2,
            tail_hop3_pages: 2,
            read_staging_pages: 0,
            admin_bg_pages: 2,
        }),
    })
    .expect("shared 4-core pool");

    let mut cfg = Tier0DramRingConfig::miniaturized_for_test(6 * 1024 * 1024); // ring_pages = 3
    cfg.high_watermark_pct = 80;
    cfg.low_watermark_pct = 60;
    let ring = Arc::new(
        Tier0DramRing::with_pool(cfg, pool.clone(), HopChannel::ClientHop1)
            .expect("with_pool 3-page ring"),
    );

    // Spawn 4 OS threads (hitting distinct core shards) inserting 16K, 64K, and 256K blocks.
    let barrier = Arc::new(std::sync::Barrier::new(4));
    let rt_handle = tokio::runtime::Handle::current();
    let mut threads = Vec::new();
    for tid in 0..4usize {
        let b = Arc::clone(&barrier);
        let r = Arc::clone(&ring);
        let t = Arc::clone(&target);
        let h = rt_handle.clone();
        threads.push(std::thread::spawn(move || {
            b.wait();
            let sizes = [12 * 1024usize, 48 * 1024usize, 200 * 1024usize]; // 16K, 64K, 256K classes
            let mut dram_stored = 0usize;
            for i in 0..9usize {
                let sz = sizes[(i + tid) % sizes.len()];
                let data = vec![(tid as u8).wrapping_add(i as u8); sz];
                let key = make_key(210 + tid as u64, i as u128);
                let out = h.block_on(r.put_or_spill(&t, key, &data)).expect("put");
                if out.stored_in_dram {
                    dram_stored += 1;
                }
                assert!(
                    r.owned_base_pages() <= 3,
                    "Tier0DramRing exceeded ring_page_budget (3): {}",
                    r.owned_base_pages()
                );
            }
            dram_stored
        }));
    }
    let mut total_dram_stored = 0usize;
    for th in threads {
        total_dram_stored += th.join().expect("thread join");
    }
    assert!(
        total_dram_stored >= 24,
        "4 threads across 16K/64K/256K must pack into shared 3-page slabs without false bypasses (stored={total_dram_stored})"
    );
    assert!(
        ring.owned_base_pages() <= 3,
        "owned_base_pages {} > 3",
        ring.owned_base_pages()
    );
    assert!(
        pool.channel_pages_in_use(HopChannel::ClientHop1) <= 3,
        "pool ClientHop1 pages {} > 3",
        pool.channel_pages_in_use(HopChannel::ClientHop1)
    );
    // Verify remaining 9 x 2 MiB pages of ClientHop1 headroom remain fully available to external CRAQ writes!
    let mut ext_pages = Vec::new();
    for _ in 0..9 {
        ext_pages.push(
            pool.alloc(HopChannel::ClientHop1, zulufs_io::BufClass::Size2M)
                .expect("external ClientHop1 headroom must not be starved by Tier0DramRing"),
        );
    }
    drop(ext_pages);

    // Part 2: External ClientHop1 load >= 80% must NOT drain Tier0DramRing to 0 live DRAM entries.
    let pool2 = AlignedBufferPool::new(BufferPoolConfig {
        super_region_bytes: 32 * 1024 * 1024, // 16 pages
        super_region_count: 1,
        num_cores: 4,
        quotas: Some(ChannelQuotas {
            client_hop1_pages: 12,
            chain_hop2_pages: 2,
            tail_hop3_pages: 0,
            read_staging_pages: 0,
            admin_bg_pages: 2,
        }),
    })
    .expect("pool2");
    let mut cfg2 = Tier0DramRingConfig::miniaturized_for_test(8 * 1024 * 1024); // ring_pages = 4
    cfg2.high_watermark_pct = 80;
    cfg2.low_watermark_pct = 60;
    let ring2 = Arc::new(
        Tier0DramRing::with_pool(cfg2, pool2.clone(), HopChannel::ClientHop1).expect("ring2"),
    );

    for i in 0..4u128 {
        let out = ring2
            .put_or_spill(&target, make_key(220, i), &[0x33u8; 48 * 1024])
            .await
            .unwrap();
        assert!(out.stored_in_dram);
    }
    assert_eq!(ring2.owned_base_pages(), 1);
    assert_eq!(ring2.stats().live_dram_entries, 4);

    // External ClientHop1 takes 10 / 12 pages -> channel_pages_in_use = 11 / 12 (91.7% >= 80%).
    let mut pressure_bufs = Vec::new();
    for _ in 0..10 {
        pressure_bufs.push(
            pool2
                .alloc(HopChannel::ClientHop1, zulufs_io::BufClass::Size2M)
                .expect("external pressure alloc"),
        );
    }
    assert!(pool2.channel_pages_in_use(HopChannel::ClientHop1) >= 11);

    let spilled = ring2
        .drain_watermark_once(&target, true)
        .await
        .expect("drain under external pressure");
    assert_eq!(
        spilled, 0,
        "external >= 80% ClientHop1 pressure must not evict Tier0DramRing below its own watermark"
    );
    assert_eq!(ring2.stats().live_dram_entries, 4);

    // Tier0DramRing can still pack another 64K entry into its own existing slab while ClientHop1 is >90% full.
    let extra = ring2
        .put_or_spill(&target, make_key(220, 99), &[0x44u8; 48 * 1024])
        .await
        .unwrap();
    assert!(extra.stored_in_dram);
    assert_eq!(ring2.owned_base_pages(), 1);
    drop(pressure_bufs);

    // Part 3 (`[P2-R2-2]`): Zero-backup in-place `Size2M` overwrite on a 100%-full shared-pool ring.
    let mut cfg3 = Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024); // ring_pages = 2
    cfg3.high_watermark_pct = 95;
    cfg3.low_watermark_pct = 50;
    let ring3 = Arc::new(
        Tier0DramRing::with_pool(cfg3, pool2.clone(), HopChannel::ClientHop1).expect("ring3"),
    );
    let k_big = make_key(221, 1);
    let v1 = vec![0x11u8; 4 * 1024 * 1024];
    let v2 = vec![0x22u8; 4 * 1024 * 1024];
    assert!(
        ring3
            .put_or_spill(&target, k_big, &v1)
            .await
            .unwrap()
            .stored_in_dram
    );
    assert_eq!(ring3.owned_base_pages(), 2);
    // Overwrite 4 MiB -> 4 MiB at 100% ring_pages using direct `try_into_mut` reuse (0 NVMe spills!).
    let ev_before = ring3.stats().spill_evictions;
    let out2 = ring3.put_or_spill(&target, k_big, &v2).await.unwrap();
    assert!(out2.stored_in_dram);
    assert_eq!(ring3.stats().spill_evictions, ev_before);
    assert_eq!(ring3.owned_base_pages(), 2);
    match ring3.get_pinned_or_spill(&target, k_big).await.unwrap() {
        Tier0GetOutcome::DramHit(p) => {
            assert_eq!(p.len(), v2.len());
            assert_eq!(p.copy_range_to_bytes(0, 64).as_ref(), &[0x22u8; 64]);
        }
        other => panic!("expected DramHit after zero-copy atomic replace, got {other:?}"),
    }

    // Part 4: Concurrent overwrite/delete while a background spill is active on a tight shared-pool
    // ring must keep physical pages strictly <= ring_pages (no page_refcounts drop before segment drop),
    // and dedicated-pool sub-page -> 2 MiB atomic replace must succeed iff `base_page_live_slots == 1`.
    let k_race = make_key(222, 1);
    let _ = ring3.delete(&target, k_big).await.unwrap();
    assert_eq!(ring3.owned_base_pages(), 0);
    assert!(
        ring3
            .put_or_spill(&target, k_race, &v1)
            .await
            .unwrap()
            .stored_in_dram
    );
    let pin = match ring3.get_pinned_or_spill(&target, k_race).await.unwrap() {
        Tier0GetOutcome::DramHit(p) => p,
        other => panic!("expected DramHit, got {other:?}"),
    };
    // Deleting while pinned detaches the entry but retains its 2 physical pages until `pin` drops.
    assert!(ring3.delete(&target, k_race).await.unwrap());
    assert_eq!(ring3.owned_base_pages(), 2);
    // Attempting a 2 MiB put while all 2 ring pages are still physically pinned bypasses to NVMe
    // instead of over-allocating > ring_pages on the shared pool.
    let bypass_out = ring3
        .put_or_spill(&target, make_key(222, 2), &[0x77u8; 2 * 1024 * 1024])
        .await
        .unwrap();
    assert!(!bypass_out.stored_in_dram);
    assert_eq!(ring3.owned_base_pages(), 2);
    drop(pin);
    assert_eq!(ring3.owned_base_pages(), 0);

    // Dedicated 2 MiB (1-page) ring: overwrite sole 256 KiB entry with 2 MiB succeeds atomically
    // via `base_page_live_slots() == 1` verification without losing data.
    let mut cfg4 = Tier0DramRingConfig::miniaturized_for_test(2 * 1024 * 1024);
    cfg4.high_watermark_pct = 95;
    cfg4.low_watermark_pct = 50;
    let ring4 = Tier0DramRing::try_new(cfg4).expect("dedicated 1-page ring");
    let k_grow = make_key(223, 1);
    assert!(
        ring4
            .put_or_spill(&target, k_grow, &[0x33u8; 200 * 1024])
            .await
            .unwrap()
            .stored_in_dram
    );
    assert_eq!(ring4.owned_base_pages(), 1);
    let v_2m = vec![0x99u8; 2 * 1024 * 1024];
    let grow_out = ring4.put_or_spill(&target, k_grow, &v_2m).await.unwrap();
    assert!(grow_out.stored_in_dram);
    assert_eq!(ring4.owned_base_pages(), 1);
    match ring4.get_pinned_or_spill(&target, k_grow).await.unwrap() {
        Tier0GetOutcome::DramHit(p) => {
            assert_eq!(p.len(), v_2m.len());
            assert_eq!(p.copy_range_to_bytes(0, 64).as_ref(), &[0x99u8; 64]);
        }
        other => panic!("expected DramHit after 256K->2M atomic replace, got {other:?}"),
    }
}

/// Regression test: when `StorageTarget` has only `1` `AdminBg` `2 MiB` base page AND `ClientHop1`
/// is 100% saturated by a shared `Tier0DramRing::with_pool`, cancelling `drain_watermark_once`
/// mid-`write_fixed` followed immediately by another drain or concurrent spill must NEVER fail
/// with `BufferPoolExhausted { channel: "admin_bg" }` or corrupt `Slot2M64M` disk units.
#[tokio::test]
async fn shared_pool_single_admin_bg_page_cancel_and_concurrent_spill_safety() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
    cfg.direct_io = false;
    cfg.workers = 1;
    // Pool with 9 base pages (18 MiB): ClientHop1 = 4 pages (3 for ring + 1 external), AdminBg = 1 page (2 MiB).
    cfg.buffer_pool_config = BufferPoolConfig {
        super_region_bytes: 18 * 1024 * 1024,
        super_region_count: 1,
        num_cores: 2,
        quotas: Some(ChannelQuotas {
            client_hop1_pages: 4,
            chain_hop2_pages: 1,
            tail_hop3_pages: 1,
            read_staging_pages: 2,
            admin_bg_pages: 1,
        }),
    };
    let kv = Arc::new(MemoryEngine::new());
    let driver = IoDriver::with_default_portable().expect("driver");
    let target = Arc::new(
        StorageTarget::open_with_kv(cfg, kv, driver)
            .await
            .expect("open target"),
    );

    // Share `target`'s pool with `Tier0DramRing` capped to 3 `ClientHop1` pages (6 MiB).
    let mut ring_cfg = Tier0DramRingConfig::miniaturized_for_test(6 * 1024 * 1024);
    ring_cfg.high_watermark_pct = 80;
    ring_cfg.low_watermark_pct = 40;
    let ring = Arc::new(
        Tier0DramRing::with_pool(ring_cfg, target.pool().clone(), HopChannel::ClientHop1)
            .expect("shared ring"),
    );

    // Saturate the 1 spare `ClientHop1` page externally + all 3 ring pages (`4/4` = 100% `ClientHop1`),
    // leaving ONLY the single `AdminBg` page (`1/1`) for all concurrent/cancelled NVMe spills!
    let _external_hop1_hold = target
        .pool()
        .alloc(HopChannel::ClientHop1, zulufs_io::BufClass::Size2M)
        .expect("hold 1 external ClientHop1 page");
    let keys: Vec<ChunkKvKey> = (0..3u128).map(|i| make_key(230, i)).collect();
    for (idx, &k) in keys.iter().enumerate() {
        let out = ring
            .put_or_spill(&target, k, &vec![(idx as u8) + 0x41; 2 * 1024 * 1024])
            .await
            .expect("fill ClientHop1 100%");
        assert!(out.stored_in_dram);
    }
    assert_eq!(
        target.pool().channel_pages_in_use(HopChannel::ClientHop1),
        4
    );

    // Rapidly cancel `drain_watermark_once` mid-`write_fixed` several times, then immediately run
    // concurrent `drain_watermark_once` + bypass `put_or_spill` on the 1-page `AdminBg` channel.
    for _ in 0..4 {
        let _ = tokio::time::timeout(
            Duration::from_nanos(1),
            ring.drain_watermark_once(&target, true),
        )
        .await;
    }

    let bypass_key = make_key(230, 99);
    let bypass_val = vec![0xE7u8; 2 * 1024 * 1024];
    let (drain_res, put_res) = tokio::join!(
        ring.drain_watermark_once(&target, true),
        ring.put_or_spill(&target, bypass_key, &bypass_val),
    );
    drain_res.expect("subsequent drain must not fail with BufferPoolExhausted(admin_bg)");
    put_res.expect("concurrent put_or_spill must not fail with BufferPoolExhausted(admin_bg)");
    // Clear any `force_spill_needed` signal set by the concurrent `put_or_spill` after the first drain exited.
    ring.drain_watermark_once(&target, true)
        .await
        .expect("final settle drain");

    assert!(ring.wait_bg_spills_idle(Duration::from_secs(2)).await);

    // Every single key must read back intact with zero torn/corrupt `Slot2M64M` writes!
    for (idx, &k) in keys.iter().enumerate() {
        let expected_byte = (idx as u8) + 0x41;
        match ring.get_pinned_or_spill(&target, k).await.expect("get key") {
            Tier0GetOutcome::DramHit(p) => {
                assert_eq!(p.len(), 2 * 1024 * 1024);
                assert!(
                    p.as_contiguous_slice()
                        .unwrap()
                        .iter()
                        .all(|&b| b == expected_byte)
                );
            }
            Tier0GetOutcome::SpillHit { data, .. } => {
                assert_eq!(data.len(), 2 * 1024 * 1024);
                assert!(data.iter().all(|&b| b == expected_byte));
            }
            Tier0GetOutcome::Miss => panic!("unexpected miss for key {idx}"),
        }
    }
    match ring
        .get_pinned_or_spill(&target, bypass_key)
        .await
        .expect("get bypass_key")
    {
        Tier0GetOutcome::DramHit(p) => {
            assert_eq!(p.len(), bypass_val.len());
            assert!(p.as_contiguous_slice().unwrap().iter().all(|&b| b == 0xE7));
        }
        Tier0GetOutcome::SpillHit { data, .. } => {
            assert_eq!(data.len(), bypass_val.len());
            assert!(data.iter().all(|&b| b == 0xE7));
        }
        Tier0GetOutcome::Miss => panic!("unexpected miss for bypass_key"),
    }

    // Also verify 8 concurrent 2 MiB bypass spills contending on the single AdminBg page
    // (with ClientHop1 saturated) all complete cleanly without spurious BufferPoolExhausted.
    let mut spill_futs = Vec::new();
    for i in 0..8u128 {
        let r = Arc::clone(&ring);
        let t = Arc::clone(&target);
        let k = make_key(231, i);
        let v = vec![0x80u8.wrapping_add(i as u8); 2 * 1024 * 1024];
        spill_futs.push(tokio::spawn(async move {
            r.put_or_spill(&t, k, &v)
                .await
                .expect("concurrent 2MiB spill")
        }));
    }
    for jh in spill_futs {
        let _ = jh.await.expect("spill task join");
    }

    // Verify zero-quota ephemeral pool (admin_bg=0, client_hop1=0) fails fast (< 100ms) with
    // `BufferPoolExhausted { channel: "admin_bg" }` instead of spinning until timeout.
    let dir_zero = tempfile::tempdir().expect("tempdir zero");
    let mut cfg_zero = StorageTargetConfig::miniaturized_for_test(dir_zero.path());
    cfg_zero.direct_io = false;
    cfg_zero.workers = 1;
    cfg_zero.buffer_pool_config = BufferPoolConfig {
        super_region_bytes: 8 * 1024 * 1024,
        super_region_count: 1,
        num_cores: 1,
        quotas: Some(ChannelQuotas {
            client_hop1_pages: 0,
            chain_hop2_pages: 1,
            tail_hop3_pages: 1,
            read_staging_pages: 2,
            admin_bg_pages: 0,
        }),
    };
    let target_zero = StorageTarget::open_with_kv(
        cfg_zero,
        Arc::new(MemoryEngine::new()),
        IoDriver::with_default_portable().expect("driver"),
    )
    .await
    .expect("open zero-quota target");
    let t0 = std::time::Instant::now();
    let zero_err = target_zero
        .write_ephemeral(zulufs_storage::EphemeralWriteReq::new(
            zulufs_storage::EphemeralKey::ChunkKv(make_key(232, 1)),
            vec![0x55u8; 4096],
        ))
        .await
        .expect_err("zero-quota pool must fail with BufferPoolExhausted");
    assert!(
        t0.elapsed() < Duration::from_millis(100),
        "zero-quota pool must fail fast without backoff spin, took {:?}",
        t0.elapsed()
    );
    assert!(
        matches!(
            zero_err,
            ZulufsError::BufferPoolExhausted {
                channel: "admin_bg"
            }
        ),
        "expected BufferPoolExhausted(admin_bg), got {zero_err:?}"
    );
}

/// Regression test: foreground bypass writes with `ttl_ms` shorter than the NVMe staging-buffer
/// wait must anchor expiration at post-I/O publication (never born expired), while background
/// watermark spills preserve the original DRAM publication deadline.
#[tokio::test]
async fn foreground_bypass_ttl_anchors_at_publication_while_bg_spill_preserves_deadline() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
    cfg.direct_io = false;
    cfg.workers = 1;
    cfg.ephemeral_segment_bytes = 16 * 1024 * 1024;
    cfg.buffer_pool_config = BufferPoolConfig {
        super_region_bytes: 16 * 1024 * 1024,
        super_region_count: 1,
        num_cores: 1,
        quotas: Some(ChannelQuotas {
            client_hop1_pages: 3, // 2 for ring + 1 external hold
            chain_hop2_pages: 1,
            tail_hop3_pages: 1,
            read_staging_pages: 2,
            admin_bg_pages: 1,
        }),
    };
    let target = Arc::new(
        StorageTarget::open_with_kv(
            cfg,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable().expect("driver"),
        )
        .await
        .expect("open target"),
    );
    let mut ring_cfg = Tier0DramRingConfig::miniaturized_for_test(4 * 1024 * 1024);
    ring_cfg.pool_num_cores = 1;
    ring_cfg.max_block_bytes = 2 * 1024 * 1024;
    ring_cfg.high_watermark_pct = 80;
    ring_cfg.low_watermark_pct = 50;
    let ring = Arc::new(
        Tier0DramRing::with_pool(ring_cfg, target.pool().clone(), HopChannel::ClientHop1)
            .expect("shared ring"),
    );

    let _ext_hop1 = target
        .pool()
        .alloc(HopChannel::ClientHop1, zulufs_io::BufClass::Size2M)
        .expect("hold external ClientHop1 page");

    // Pin both 2 MiB DRAM slots so foreground puts deterministically bypass to NVMe.
    let anchor1 = make_key(240, 1);
    let anchor2 = make_key(240, 2);
    assert!(
        ring.put_or_spill(&target, anchor1, &vec![0x11u8; 2 * 1024 * 1024])
            .await
            .expect("fill slot 1")
            .stored_in_dram
    );
    assert!(
        ring.put_or_spill(&target, anchor2, &vec![0x22u8; 2 * 1024 * 1024])
            .await
            .expect("fill slot 2")
            .stored_in_dram
    );
    let pin1 = match ring.get_pinned_or_spill(&target, anchor1).await.unwrap() {
        Tier0GetOutcome::DramHit(p) => p,
        other => panic!("expected DramHit for anchor1, got {other:?}"),
    };
    let pin2 = match ring.get_pinned_or_spill(&target, anchor2).await.unwrap() {
        Tier0GetOutcome::DramHit(p) => p,
        other => panic!("expected DramHit for anchor2, got {other:?}"),
    };

    // 1. `< 2 MiB` (40 KiB Fifo4K) foreground bypass with 400 ms TTL delayed 550 ms on AdminBg.
    let k_fifo = make_key(240, 10);
    let v_fifo = vec![0x33u8; 40_960];
    let held_fifo = target
        .pool()
        .alloc(HopChannel::AdminBg, zulufs_io::BufClass::Size2M)
        .expect("hold AdminBg for fifo bypass");
    let releaser = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(550)).await;
        drop(held_fifo);
    });
    let t0 = std::time::Instant::now();
    let out_fifo = ring
        .put_or_spill_with_ttl(&target, k_fifo, &v_fifo, Some(400))
        .await
        .expect("fifo bypass put");
    assert!(
        t0.elapsed() >= Duration::from_millis(450),
        "expected fifo bypass to wait on AdminBg staging past TTL, waited {:?}",
        t0.elapsed()
    );
    releaser.await.expect("fifo releaser");
    assert!(!out_fifo.stored_in_dram);
    assert_eq!(out_fifo.effective_ttl_ms, Some(400));
    match ring.get_pinned_or_spill(&target, k_fifo).await.unwrap() {
        Tier0GetOutcome::SpillHit { data, .. } => assert_eq!(data.as_ref(), v_fifo.as_slice()),
        other => panic!("freshly published fifo bypass must not be born expired: {other:?}"),
    }
    tokio::time::sleep(Duration::from_millis(480)).await;
    assert!(matches!(
        ring.get_pinned_or_spill(&target, k_fifo).await.unwrap(),
        Tier0GetOutcome::Miss
    ));

    // 2. `2 MiB` (Slot2M64M) foreground bypass with 400 ms TTL delayed 550 ms on AdminBg.
    let k_large = make_key(240, 11);
    let v_large = vec![0x44u8; 2 * 1024 * 1024];
    let held_large = target
        .pool()
        .alloc(HopChannel::AdminBg, zulufs_io::BufClass::Size2M)
        .expect("hold AdminBg for large bypass");
    let releaser2 = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(550)).await;
        drop(held_large);
    });
    let t1 = std::time::Instant::now();
    let out_large = ring
        .put_or_spill_with_ttl(&target, k_large, &v_large, Some(400))
        .await
        .expect("large bypass put");
    assert!(
        t1.elapsed() >= Duration::from_millis(450),
        "expected large bypass to wait on AdminBg staging past TTL, waited {:?}",
        t1.elapsed()
    );
    releaser2.await.expect("large releaser");
    assert!(!out_large.stored_in_dram);
    assert_eq!(out_large.effective_ttl_ms, Some(400));
    match ring.get_pinned_or_spill(&target, k_large).await.unwrap() {
        Tier0GetOutcome::SpillHit { data, .. } => assert_eq!(data.as_ref(), v_large.as_slice()),
        other => panic!("freshly published large bypass must not be born expired: {other:?}"),
    }
    tokio::time::sleep(Duration::from_millis(480)).await;
    assert!(matches!(
        ring.get_pinned_or_spill(&target, k_large).await.unwrap(),
        Tier0GetOutcome::Miss
    ));

    // 3. Background spill control: an already-published DRAM entry with 200 ms TTL delayed
    //    350 ms on AdminBg during `drain_watermark_once` must NOT have its deadline extended.
    drop(pin1);
    drop(pin2);
    let _ = ring.delete(&target, anchor1).await.unwrap();
    let _ = ring.delete(&target, anchor2).await.unwrap();
    let _ = ring.delete(&target, k_fifo).await.unwrap();
    let _ = ring.delete(&target, k_large).await.unwrap();

    let k_bg_ttl = make_key(240, 20);
    let k_bg_live = make_key(240, 21);
    assert!(
        ring.put_or_spill_with_ttl(&target, k_bg_ttl, &vec![0x55u8; 2 * 1024 * 1024], Some(200))
            .await
            .expect("put bg ttl")
            .stored_in_dram
    );
    assert!(
        ring.put_or_spill(&target, k_bg_live, &vec![0x66u8; 2 * 1024 * 1024])
            .await
            .expect("put bg live")
            .stored_in_dram
    );
    let held_bg = target
        .pool()
        .alloc(HopChannel::AdminBg, zulufs_io::BufClass::Size2M)
        .expect("hold AdminBg for bg spill");
    let releaser3 = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(350)).await;
        drop(held_bg);
    });
    let t2 = std::time::Instant::now();
    let spilled = ring
        .drain_watermark_once(&target, true)
        .await
        .expect("drain watermark");
    assert!(
        t2.elapsed() >= Duration::from_millis(250),
        "expected bg spill to block on AdminBg staging past TTL, waited {:?}",
        t2.elapsed()
    );
    releaser3.await.expect("bg releaser");
    assert_eq!(spilled, 0);
    assert_eq!(
        ring.stats().live_spill_entries,
        0,
        "expired bg spill must not be published into spill_index with extended TTL"
    );
    assert!(matches!(
        ring.get_pinned_or_spill(&target, k_bg_ttl).await.unwrap(),
        Tier0GetOutcome::Miss
    ));
    assert!(matches!(
        ring.get_pinned_or_spill(&target, k_bg_live).await.unwrap(),
        Tier0GetOutcome::DramHit(_)
    ));
}

/// Regression test: `drain_watermark_once` drains expired entries incrementally via `dram_ttl_heap`
/// without full-ring scans, bounds pinned expired skips per iteration (`> 8` pinned expired keys),
/// spills live victims cleanly to `<= 60%`, and drops the formerly-pinned expired keys with zero
/// extra NVMe writes once unpinned.
#[tokio::test]
async fn watermark_drain_incremental_ttl_heap_avoids_full_ring_scans_and_handles_pinned_expired() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut tcfg = StorageTargetConfig::miniaturized_for_test(dir.path());
    tcfg.direct_io = false;
    tcfg.ephemeral_segment_bytes = 32 * 1024 * 1024;
    let target = Arc::new(
        StorageTarget::open_with_kv(
            tcfg,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable().expect("driver"),
        )
        .await
        .expect("open target"),
    );

    let mut cfg = Tier0DramRingConfig::miniaturized_for_test(20 * 1024 * 1024);
    cfg.high_watermark_pct = 80;
    cfg.low_watermark_pct = 60;
    let ring = Arc::new(Tier0DramRing::try_new(cfg).expect("ring"));

    // 256 non-TTL 48 KiB blocks (Size64K reserved = 16 MiB).
    let non_ttl_payload = vec![0xAAu8; 48 * 1024];
    for i in 0..256u128 {
        let out = ring
            .put_or_spill(&target, make_key(250, i), &non_ttl_payload)
            .await
            .expect("put non-ttl");
        assert!(out.stored_in_dram);
    }

    // 10 unpinned short-TTL blocks + 10 pinned short-TTL blocks (> MAX_LOOP_PINNED_EXPIRED_SKIPS=8).
    let short_payload = vec![0xBBu8; 48 * 1024];
    let mut unpinned_expired_keys = Vec::new();
    for i in 0..10u128 {
        let k = make_key(251, i);
        assert!(
            ring.put_or_spill_with_ttl(&target, k, &short_payload, Some(150))
                .await
                .expect("put unpinned short ttl")
                .stored_in_dram
        );
        unpinned_expired_keys.push(k);
    }
    let mut pinned_expired_keys = Vec::new();
    let mut pins = Vec::new();
    for i in 0..10u128 {
        let k = make_key(252, i);
        assert!(
            ring.put_or_spill_with_ttl(&target, k, &short_payload, Some(150))
                .await
                .expect("put pinned short ttl")
                .stored_in_dram
        );
        match ring.get_pinned_or_spill(&target, k).await.unwrap() {
            Tier0GetOutcome::DramHit(p) => pins.push(p),
            other => panic!("expected DramHit to pin key {i}, got {other:?}"),
        }
        pinned_expired_keys.push(k);
    }

    // 16 long-TTL blocks.
    let long_payload = vec![0xCCu8; 48 * 1024];
    for i in 0..16u128 {
        assert!(
            ring.put_or_spill_with_ttl(&target, make_key(253, i), &long_payload, Some(30_000))
                .await
                .expect("put long ttl")
                .stored_in_dram
        );
    }

    // Wait for all 20 short-TTL entries to expire.
    tokio::time::sleep(Duration::from_millis(230)).await;
    let drops_before = ring.stats().ttl_dram_drops;
    let writes_before = target.metrics().await.ephemeral_writes;

    let spilled = ring
        .drain_watermark_once(&target, true)
        .await
        .expect("drain watermark");
    let stats_after = ring.stats();
    assert_eq!(
        stats_after.ttl_dram_drops - drops_before,
        10,
        "only the 10 unpinned expired entries should drop while 10 remain DMA-pinned"
    );
    assert!(spilled > 0, "expected live warm victims to spill to <= 60%");
    assert_eq!(
        target.metrics().await.ephemeral_writes - writes_before,
        spilled as u64,
        "expired entries must never incur NVMe spill writes"
    );
    assert!(
        stats_after.used_dram_bytes * 100 <= 20 * 1024 * 1024 * 60,
        "expected DRAM usage <= 60%, got {} / {}",
        stats_after.used_dram_bytes,
        stats_after.capacity_bytes
    );
    assert_eq!(stats_after.active_pinned_slots, 10);

    // Unpinned expired keys are Miss; sample live non-TTL and long-TTL keys remain readable.
    for k in unpinned_expired_keys {
        assert!(matches!(
            ring.get_pinned_or_spill(&target, k).await.unwrap(),
            Tier0GetOutcome::Miss
        ));
    }
    match ring
        .get_pinned_or_spill(&target, make_key(250, 0))
        .await
        .unwrap()
    {
        Tier0GetOutcome::DramHit(p) => {
            assert_eq!(p.as_contiguous_slice().unwrap(), non_ttl_payload.as_slice());
        }
        Tier0GetOutcome::SpillHit { data, .. } => {
            assert_eq!(data.as_ref(), non_ttl_payload.as_slice());
        }
        Tier0GetOutcome::Miss => panic!("live non-TTL block lost during drain"),
    }
    match ring
        .get_pinned_or_spill(&target, make_key(253, 0))
        .await
        .unwrap()
    {
        Tier0GetOutcome::DramHit(p) => {
            assert_eq!(p.as_contiguous_slice().unwrap(), long_payload.as_slice());
        }
        Tier0GetOutcome::SpillHit { data, .. } => {
            assert_eq!(data.as_ref(), long_payload.as_slice());
        }
        Tier0GetOutcome::Miss => panic!("live long-TTL block lost during drain"),
    }

    // Release DMA pins and drain again: all 10 formerly-pinned expired keys drop with 0 NVMe writes.
    let writes_mid = target.metrics().await.ephemeral_writes;
    drop(pins);
    let spilled2 = ring
        .drain_watermark_once(&target, true)
        .await
        .expect("second drain after unpin");
    assert_eq!(spilled2, 0);
    assert_eq!(
        target.metrics().await.ephemeral_writes,
        writes_mid,
        "unpinned expired entries must drop in RAM with 0 extra NVMe writes"
    );
    assert_eq!(ring.stats().ttl_dram_drops - drops_before, 20);
    for k in pinned_expired_keys {
        assert!(matches!(
            ring.get_pinned_or_spill(&target, k).await.unwrap(),
            Tier0GetOutcome::Miss
        ));
    }
}
