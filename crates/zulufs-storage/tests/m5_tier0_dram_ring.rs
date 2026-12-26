//! Milestone M5 Step 5.2 unit/integration tests for `Tier0DramRing`, `DramDmaReadLease`,
//! segregated `Slot2M64M` (`>= 2 MiB`) NVMe ephemeral spill, and `xxh3_64` anti-`NaN` protection.

use std::sync::Arc;

use zulufs_common::{ChunkKvKey, KvNamespaceId, ModelLayoutSalt};
use zulufs_io::IoDriver;
use zulufs_kv::RocksDbEngine;
use zulufs_storage::{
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

    // 2 DRAM slots of 64 KiB each.
    let ring = Tier0DramRing::new(Tier0DramRingConfig {
        slot_count: 2,
        slot_bytes: 64 * 1024,
    });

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
    assert_eq!(pin1.as_slice(), &v1_old[..]);

    // Inserting k3 while all slots are pinned also bypasses seamlessly to NVMe spill!
    let p3 = ring
        .put_or_spill(&target, k3, &v3)
        .await
        .expect("put k3 while all pinned");
    assert!(!p3.stored_in_dram);
    assert!(ring.stats().dram_bypasses >= 2);
    assert_eq!(pin1.as_slice(), &v1_old[..]);
    assert_eq!(pin2.as_slice(), &v2[..]);

    // Readers immediately see k1's NEW value and k3 from NVMe spill!
    match ring
        .get_pinned_or_spill(&target, k1)
        .await
        .expect("get k1 new")
    {
        Tier0GetOutcome::SpillHit(b) => assert_eq!(&b[..], &v1_new[..]),
        other => panic!("expected SpillHit for k1_new, got {other:?}"),
    }
    match ring.get_pinned_or_spill(&target, k3).await.expect("get k3") {
        Tier0GetOutcome::SpillHit(b) => assert_eq!(&b[..], &v3[..]),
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

    let ring = Tier0DramRing::new(Tier0DramRingConfig {
        slot_count: 2,
        slot_bytes: 64 * 1024,
    });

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
            Tier0GetOutcome::DramHit(p) => assert_eq!(p.as_slice(), &expected[..]),
            Tier0GetOutcome::SpillHit(b) => assert_eq!(&b[..], &expected[..]),
            Tier0GetOutcome::Miss => panic!("unexpected miss for key {i}"),
        }
    }

    // Write a 3 MiB (`>= 2 MiB`) KVCache block -> bypasses DRAM into segregated `Slot2M64M` seg 1+!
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
        Tier0GetOutcome::SpillHit(b) => assert_eq!(&b[..], &big_data[..]),
        other => panic!("expected SpillHit for 3MiB block, got {other:?}"),
    }

    // Verify Fifo4K seg 0 entries were NOT overwritten by Slot2M64M seg 1+!
    match ring
        .get_pinned_or_spill(&target, make_key(7, 0))
        .await
        .expect("get spilled k0")
    {
        Tier0GetOutcome::SpillHit(b) => assert_eq!(&b[..], &vec![1u8; 40_960][..]),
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
