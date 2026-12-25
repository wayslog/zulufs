//! Integration tests for M1 3-tier `ChunkEngine` promotions, write-once `tiny_kv`,
//! `DMA Read Lease` pinning, recycled-slot zero bleed & `truncate_chunk`, `O(1)` `64M -> 32x2M`
//! demotion + unaligned `edge_crc32c` `Shadow Slot` CoW, and dual-level `ENOSPC` reserves.

use std::sync::Arc;

use bytes::Bytes;
use tempfile::tempdir;
use zulufs_common::{
    CHUNK_SIZE_BYTES, ChainEpoch, ChunkId, InodeId, SUBBLOCK_SIZE_BYTES, SlotTier, ZulufsError,
};
use zulufs_io::IoDriver;
use zulufs_kv::MemoryEngine;
use zulufs_storage::{
    DurableWriteReq, ReadRangeReq, StorageTarget, StorageTargetConfig, TruncateChunkReq,
    WriteChecksums,
};

async fn open_mem_target(config: StorageTargetConfig) -> StorageTarget<MemoryEngine> {
    let kv = Arc::new(MemoryEngine::new());
    let driver = IoDriver::with_default_portable().expect("portable driver");
    StorageTarget::open_with_kv(config, kv, driver)
        .await
        .expect("open_with_kv")
}

#[tokio::test]
async fn tiny_kv_v1_write_once_v2_auto_promotion_and_tier_growth() {
    let dir = tempdir().expect("tempdir");
    let cfg = StorageTargetConfig {
        virtual_slices: 1,
        ..StorageTargetConfig::miniaturized_for_test(dir.path())
    };
    let target = open_mem_target(cfg).await;
    let cid = ChunkId::new(InodeId::from_raw(101), 0);

    // 1. v=1 (<= 64 KiB): lands in isolated `tiny_kv`.
    let v1_payload = vec![0x3Cu8; 12 * 1024 + 333];
    let r1 = target
        .write_durable(DurableWriteReq::new(
            cid,
            ChainEpoch(1),
            0,
            v1_payload.clone(),
        ))
        .await
        .expect("v=1 tiny_kv write");
    assert_eq!(r1.tier, SlotTier::TinyKv);
    assert_eq!(target.metrics().await.tiny_kv_writes_v1, 1);

    // 2. v=2 (STILL <= 64 KiB!): MUST promote locally in-place into SubSlot256K with 0 v>=2 tiny_kv writes!
    let patch = vec![0x7Au8; 512];
    let r2 = target
        .write_durable(DurableWriteReq::new(
            cid,
            ChainEpoch(1),
            4000,
            patch.clone(),
        ))
        .await
        .expect("v=2 auto promotion");
    assert_eq!(r2.tier, SlotTier::SubSlot256K);
    let m = target.metrics().await;
    assert_eq!(m.tiny_kv_writes_v1, 1);

    let mut expected_v2 = v1_payload.clone();
    expected_v2[4000..4512].copy_from_slice(&patch);
    let rd2 = target
        .read_range(ReadRangeReq {
            chunk_id: cid,
            offset: 0,
            len: expected_v2.len() as u32,
        })
        .await
        .expect("read promoted 256K");
    assert_eq!(rd2.tier, SlotTier::SubSlot256K);
    assert_eq!(&rd2.data[..], &expected_v2[..]);
    assert_eq!(target.metrics().await.crc_header_disk_reads, 0);

    // 3. Growth 256 KiB -> Medium2M (append at 512 KiB).
    let ext_2m = vec![0x91u8; 64 * 1024];
    let r3 = target
        .write_durable(DurableWriteReq::new(
            cid,
            ChainEpoch(1),
            512 * 1024,
            ext_2m.clone(),
        ))
        .await
        .expect("promote 256K -> 2M");
    assert_eq!(r3.tier, SlotTier::Medium2M);
    let rd3_head = target
        .read_range(ReadRangeReq {
            chunk_id: cid,
            offset: 0,
            len: expected_v2.len() as u32,
        })
        .await
        .expect("read preserved head after 2M promotion");
    assert_eq!(&rd3_head.data[..], &expected_v2[..]);
    let rd3_tail = target
        .read_range(ReadRangeReq {
            chunk_id: cid,
            offset: 512 * 1024,
            len: ext_2m.len() as u32,
        })
        .await
        .expect("read appended 2M tail");
    assert_eq!(&rd3_tail.data[..], &ext_2m[..]);

    // 4. Growth Medium2M -> Large64M (full 64 MiB write).
    let full_64m = vec![0x55u8; CHUNK_SIZE_BYTES];
    let r4 = target
        .write_durable(DurableWriteReq::new(cid, ChainEpoch(1), 0, full_64m))
        .await
        .expect("promote 2M -> 64M");
    assert_eq!(r4.tier, SlotTier::Large64M);
    assert_eq!(target.metrics().await.tiny_kv_writes_v1, 1);
    assert!(
        target
            .verify_bitmaps_online()
            .await
            .unwrap()
            .is_consistent()
    );
}

#[tokio::test]
async fn dma_read_lease_pins_old_tiny_kv_and_physical_slot_across_cow_until_unpin() {
    let dir = tempdir().expect("tempdir");
    let cfg = StorageTargetConfig {
        virtual_slices: 1,
        ..StorageTargetConfig::miniaturized_for_test(dir.path())
    };
    let target = open_mem_target(cfg).await;
    let cid = ChunkId::new(InodeId::from_raw(202), 0);

    // Stage v=1 in TinyKV.
    let v1_data = vec![0x11u8; 8192];
    let r1 = target
        .write_durable(DurableWriteReq::new(cid, ChainEpoch(1), 0, v1_data.clone()))
        .await
        .expect("v1");
    assert_eq!(r1.tier, SlotTier::TinyKv);

    // Acquire active DMA Read Lease on v=1 BEFORE promoting v=1 -> v=2.
    let (pinned_meta, lease1) = target
        .acquire_dma_read_lease(cid)
        .await
        .expect("acquire lease on TinyKV");
    assert_eq!(lease1.active_pins(), 1);
    assert_eq!(pinned_meta.committed_version, r1.version);

    // Promote v=1 -> v=2 (SubSlot256K) while lease1 is held!
    let r2 = target
        .write_durable(DurableWriteReq::new(
            cid,
            ChainEpoch(1),
            0,
            vec![0x22u8; 8192],
        ))
        .await
        .expect("v2 promotion while pinned");
    assert_eq!(r2.tier, SlotTier::SubSlot256K);
    assert_eq!(target.metrics().await.pending_reclaims_total, 1);

    // Old v=1 TinyKV record MUST STILL be readable while lease1 is alive!
    let still_present = target
        .tiny_kv_store()
        .get_verified(&**target.kv(), zulufs_common::ChainId(0), cid, r1.version)
        .await
        .expect("tiny_kv read");
    assert!(still_present.is_some());
    assert_eq!(&still_present.unwrap().1[..], &v1_data[..]);

    // Drop lease1 and reap: v=1 TinyKV record is now cleanly deleted.
    drop(lease1);
    let reaped = target.reap_all_unpinned_reclaims().await.expect("reap");
    assert_eq!(reaped, 1);
    let gone = target
        .tiny_kv_store()
        .get_verified(&**target.kv(), zulufs_common::ChainId(0), cid, r1.version)
        .await
        .expect("tiny_kv read after unpin");
    assert!(gone.is_none());

    // Now test Physical Slot (SubSlot256K) pinning across Shadow Slot CoW.
    let (_m2, lease2) = target.acquire_dma_read_lease(cid).await.expect("lease2");
    let _r3 = target
        .write_durable(DurableWriteReq::new(
            cid,
            ChainEpoch(1),
            100,
            vec![0x33u8; 100],
        ))
        .await
        .expect("v3 shadow slot CoW while pinned");
    assert_eq!(target.metrics().await.pending_reclaims_total, 1);
    assert!(
        target
            .verify_bitmaps_online()
            .await
            .unwrap()
            .is_consistent()
    );

    drop(lease2);
    let reaped2 = target.reap_all_unpinned_reclaims().await.expect("reap2");
    assert_eq!(reaped2, 1);
    assert_eq!(target.metrics().await.pending_reclaims_total, 0);
    assert!(
        target
            .verify_bitmaps_online()
            .await
            .unwrap()
            .is_consistent()
    );
}

#[tokio::test]
async fn recycled_slot_zero_cross_tenant_data_bleed_and_truncate_single_4k_sector() {
    let dir = tempdir().expect("tempdir");
    let cfg = StorageTargetConfig {
        virtual_slices: 1,
        ..StorageTargetConfig::miniaturized_for_test(dir.path())
    };
    let target = open_mem_target(cfg).await;

    // Tenant A fills a 256 KiB slot and a 3 x 2 MiB chunk with 0xAA, then deletes both.
    let tenant_a_small = ChunkId::new(InodeId::from_raw(301), 0);
    target
        .write_durable(DurableWriteReq::new(
            tenant_a_small,
            ChainEpoch(1),
            0,
            vec![0xAAu8; 256 * 1024],
        ))
        .await
        .expect("tenant A 256K");
    target
        .delete_chunk(tenant_a_small)
        .await
        .expect("del A small");

    let tenant_a_med = ChunkId::new(InodeId::from_raw(302), 0);
    target
        .write_durable(DurableWriteReq::new(
            tenant_a_med,
            ChainEpoch(1),
            0,
            vec![0xAAu8; 3 * SUBBLOCK_SIZE_BYTES],
        ))
        .await
        .expect("tenant A 6M");
    target.delete_chunk(tenant_a_med).await.expect("del A med");

    // Tenant B writes a partial unaligned payload into the recycled 256 KiB slot (after v1->v2 or >64K).
    let tenant_b_small = ChunkId::new(InodeId::from_raw(303), 0);
    let b_payload = vec![0x42u8; 70_000]; // 70,000 B (not 4 KiB-aligned, > 64 KiB -> SubSlot256K)
    target
        .write_durable(DurableWriteReq::new(
            tenant_b_small,
            ChainEpoch(1),
            0,
            b_payload.clone(),
        ))
        .await
        .expect("tenant B 70KB");
    // Reading past logical_byte_len must strictly clamp to 70,000 B (zero 0xAA bleed).
    let rd_b = target
        .read_range(ReadRangeReq {
            chunk_id: tenant_b_small,
            offset: 0,
            len: 256 * 1024,
        })
        .await
        .expect("read B small");
    assert_eq!(rd_b.data.len(), 70_000);
    assert!(!rd_b.data.contains(&0xAA));

    // Tenant B writes a sparse chunk at sub-block 2 (offset = 4 MiB + 123), leaving sub-blocks 0 & 1 sparse!
    let tenant_b_sparse = ChunkId::new(InodeId::from_raw(304), 0);
    target
        .write_durable(DurableWriteReq::new(
            tenant_b_sparse,
            ChainEpoch(1),
            (2 * SUBBLOCK_SIZE_BYTES + 123) as u32,
            vec![0x5Bu8; 5000],
        ))
        .await
        .expect("tenant B sparse");
    let rd_sparse = target
        .read_range(ReadRangeReq {
            chunk_id: tenant_b_sparse,
            offset: 0,
            len: (2 * SUBBLOCK_SIZE_BYTES + 5123) as u32,
        })
        .await
        .expect("read sparse");
    // Unwritten sub-blocks 0..2 and prefix 0..123 in sub-block 2 MUST be 0x00 (zero 0xAA bleed!).
    assert!(
        rd_sparse.data[..2 * SUBBLOCK_SIZE_BYTES + 123]
            .iter()
            .all(|&b| b == 0)
    );
    assert!(
        rd_sparse.data[2 * SUBBLOCK_SIZE_BYTES + 123..]
            .iter()
            .all(|&b| b == 0x5B)
    );

    // Test truncate_chunk: write 3 x 2 MiB chunk, then truncate to 5,000 B (straddles 4 KiB sector!).
    let trunc_cid = ChunkId::new(InodeId::from_raw(305), 0);
    target
        .write_durable(DurableWriteReq::new(
            trunc_cid,
            ChainEpoch(1),
            0,
            vec![0xCCu8; 3 * SUBBLOCK_SIZE_BYTES],
        ))
        .await
        .expect("write 6M for truncate");
    let tr = target
        .truncate_chunk(TruncateChunkReq {
            chunk_id: trunc_cid,
            new_len: 5000,
            truncate_seq: 7,
        })
        .await
        .expect("truncate_chunk");
    assert_eq!(tr.zeroed_4k_sectors, 1);
    assert_eq!(tr.freed_2m_subblocks, 2);
    assert!(target.metrics().await.truncate_sector_overwrites >= 1);

    let rd_tr = target
        .read_range(ReadRangeReq {
            chunk_id: trunc_cid,
            offset: 0,
            len: 3 * SUBBLOCK_SIZE_BYTES as u32,
        })
        .await
        .expect("read after truncate");
    assert_eq!(rd_tr.data.len(), 5000);
    assert!(rd_tr.data.iter().all(|&b| b == 0xCC));
    assert!(
        target
            .verify_bitmaps_online()
            .await
            .unwrap()
            .is_consistent()
    );
}

#[tokio::test]
async fn large_64m_o1_demotion_and_unaligned_edge_crc32c_shadow_slot_cow() {
    let dir = tempdir().expect("tempdir");
    let cfg = StorageTargetConfig {
        virtual_slices: 1,
        ..StorageTargetConfig::miniaturized_for_test(dir.path())
    };
    let target = open_mem_target(cfg).await;
    let cid = ChunkId::new(InodeId::from_raw(401), 0);

    // Fill a 64 MiB chunk with distinct per-subblock byte values (sb + 1).
    let mut initial = vec![0u8; CHUNK_SIZE_BYTES];
    for sb in 0..32 {
        initial[sb * SUBBLOCK_SIZE_BYTES..(sb + 1) * SUBBLOCK_SIZE_BYTES].fill((sb + 1) as u8);
    }
    let w1 = target
        .write_durable(DurableWriteReq::new(cid, ChainEpoch(2), 0, initial))
        .await
        .expect("write 64M");
    assert_eq!(w1.tier, SlotTier::Large64M);

    // Verify corrupt edge_crc32c is rejected before touching disk.
    let unaligned_off = SUBBLOCK_SIZE_BYTES as u32 + 777;
    let delta = Bytes::from(vec![0xEEu8; 1234]);
    let mut bad_cs = WriteChecksums::compute(unaligned_off, &delta);
    assert!(bad_cs.head_edge_crc32c.is_some());
    bad_cs.head_edge_crc32c = Some(bad_cs.head_edge_crc32c.unwrap() ^ 0xDEAD_BEEF);
    let err = target
        .write_durable(DurableWriteReq {
            chain_id: zulufs_common::ChainId(0),
            chunk_id: cid,
            chain_epoch: ChainEpoch(2),
            offset: unaligned_off,
            data: delta.clone(),
            truncate_seq: 0,
            min_valid_truncate_seq: 0,
            checksums: bad_cs,
            commit_immediately: false,
            hop_channel: zulufs_io::HopChannel::ClientHop1,
            assigned_version: None,
        })
        .await
        .expect_err("corrupt edge_crc32c must fail");
    assert!(matches!(err, ZulufsError::ChecksumMismatch { .. }));

    // Stage uncommitted Dirty(v+1) unaligned overwrite in sub-block 1 via Shadow Slot CoW.
    let w2 = target
        .write_durable(
            DurableWriteReq::new(cid, ChainEpoch(2), unaligned_off, delta.clone())
                .with_commit_immediately(false),
        )
        .await
        .expect("stage dirty shadow slot");
    assert!(!w2.committed);

    // While Dirty(v+1) is uncommitted, Clean(v) MUST STILL be readable untouched!
    let rd_clean_before = target
        .read_range(ReadRangeReq {
            chunk_id: cid,
            offset: unaligned_off,
            len: 1234,
        })
        .await
        .expect("read clean v before commit");
    assert_eq!(rd_clean_before.committed_version, w1.version);
    assert!(rd_clean_before.data.iter().all(|&b| b == 2)); // sub-block 1 had byte 2

    // CommitClean(v+1): O(1) 64 MiB -> 32 x 2 MiB demotion keeping 31 sibling sub-blocks zero-copy!
    let committed = target
        .commit_clean_chunk(cid, w2.version)
        .await
        .expect("commit clean");
    assert_eq!(committed.tier, SlotTier::Medium2M);
    assert_eq!(committed.extent_runs.len(), 3); // sb 0, sb 1 (shadow), sb 2..32

    // Verify spliced bytes + untouched boundaries in sub-block 1 + untouched sibling sub-blocks 0 & 31.
    let rd_sb1 = target
        .read_range(ReadRangeReq {
            chunk_id: cid,
            offset: SUBBLOCK_SIZE_BYTES as u32,
            len: 4096,
        })
        .await
        .expect("read sb1 after commit");
    assert!(rd_sb1.data[..777].iter().all(|&b| b == 2));
    assert!(rd_sb1.data[777..777 + 1234].iter().all(|&b| b == 0xEE));
    assert!(rd_sb1.data[777 + 1234..4096].iter().all(|&b| b == 2));

    let rd_sb0 = target
        .read_range(ReadRangeReq {
            chunk_id: cid,
            offset: 0,
            len: 4096,
        })
        .await
        .expect("read untouched sb0");
    assert!(rd_sb0.data.iter().all(|&b| b == 1));
    let rd_sb31 = target
        .read_range(ReadRangeReq {
            chunk_id: cid,
            offset: (31 * SUBBLOCK_SIZE_BYTES) as u32,
            len: 4096,
        })
        .await
        .expect("read untouched sb31");
    assert!(rd_sb31.data.iter().all(|&b| b == 32));
    assert!(
        target
            .verify_bitmaps_online()
            .await
            .unwrap()
            .is_consistent()
    );
}

#[tokio::test]
async fn dual_level_enospc_soft_watermark_protects_cow_turnover_reserve() {
    let dir = tempdir().expect("tempdir");
    // 1 slice, 8 durable slabs total (512 MiB) + 64 MiB XFS headroom, 4 slabs CoW reserve -> 4 slabs for NewChunk.
    let cfg = StorageTargetConfig {
        virtual_slices: 1,
        slabs_per_segment: 4,
        xfs_headroom_min_bytes: 64 * 1024 * 1024,
        total_drive_bytes: 9 * 64 * 1024 * 1024,
        min_cow_reserve_slabs_per_slice: 4,
        ..StorageTargetConfig::miniaturized_for_test(dir.path())
    };
    assert_eq!(cfg.max_durable_slabs_per_slice(), 8);
    assert_eq!(cfg.cow_reserve_slabs_per_slice(), 4);

    let target = open_mem_target(cfg).await;

    // Seed a v=1 TinyKV chunk first.
    let tiny_cid = ChunkId::new(InodeId::from_raw(500), 0);
    target
        .write_durable(DurableWriteReq::new(
            tiny_cid,
            ChainEpoch(1),
            0,
            vec![0x1Au8; 4096],
        ))
        .await
        .expect("tiny v1");

    // Fill all 4 NewChunk slabs with 64 MiB chunks.
    for i in 0..4u32 {
        let cid = ChunkId::new(InodeId::from_raw(501), i);
        target
            .write_durable(DurableWriteReq::new(
                cid,
                ChainEpoch(1),
                0,
                vec![(i + 1) as u8; CHUNK_SIZE_BYTES],
            ))
            .await
            .expect("fill NewChunk slab");
    }

    // 5th NewChunk MUST hit NoSpaceSoftWatermark!
    let overflow_cid = ChunkId::new(InodeId::from_raw(501), 4);
    let err = target
        .write_durable(DurableWriteReq::new(
            overflow_cid,
            ChainEpoch(1),
            0,
            vec![0x99u8; SUBBLOCK_SIZE_BYTES],
        ))
        .await
        .expect_err("NewChunk past soft watermark must fail");
    assert!(matches!(err, ZulufsError::NoSpaceSoftWatermark { .. }));

    // Shadow Slot overwrite on an existing chunk MUST succeed from the CoW turnover reserve!
    let existing_cid = ChunkId::new(InodeId::from_raw(501), 0);
    let cow_resp = target
        .write_durable(DurableWriteReq::new(
            existing_cid,
            ChainEpoch(1),
            123,
            vec![0x77u8; 4096],
        ))
        .await
        .expect("Shadow Slot CoW must succeed from reserve");
    assert_eq!(cow_resp.tier, SlotTier::Medium2M);

    // TinyKV -> 256 KiB promotion MUST ALSO succeed from the CoW turnover reserve!
    let promo_resp = target
        .write_durable(DurableWriteReq::new(
            tiny_cid,
            ChainEpoch(1),
            0,
            vec![0x2Bu8; 4096],
        ))
        .await
        .expect("TinyKV -> 256 KiB promotion must succeed from reserve");
    assert_eq!(promo_resp.tier, SlotTier::SubSlot256K);
    assert!(
        target
            .verify_bitmaps_online()
            .await
            .unwrap()
            .is_consistent()
    );
}

#[tokio::test]
async fn medium2m_cross_subblock_extension_after_truncate_has_zero_bleed_or_resurrection() {
    let dir = tempdir().expect("tempdir");
    let cfg = StorageTargetConfig {
        virtual_slices: 1,
        ..StorageTargetConfig::miniaturized_for_test(dir.path())
    };
    let target = open_mem_target(cfg).await;

    // Pollute recycled 2 MiB slots with 0xAA, then delete.
    let old_tenant = ChunkId::new(InodeId::from_raw(601), 0);
    target
        .write_durable(DurableWriteReq::new(
            old_tenant,
            ChainEpoch(1),
            0,
            vec![0xAAu8; 4 * SUBBLOCK_SIZE_BYTES],
        ))
        .await
        .expect("seed old tenant");
    target
        .delete_chunk(old_tenant)
        .await
        .expect("delete old tenant");

    // Write 3 x 2 MiB of 0xCC, truncate to 5,000 B (straddled 4 KiB sector in sb 0),
    // then extend by writing at sub-block 2 (offset = 4 MiB + 100).
    let cid = ChunkId::new(InodeId::from_raw(602), 0);
    target
        .write_durable(DurableWriteReq::new(
            cid,
            ChainEpoch(1),
            0,
            vec![0xCCu8; 3 * SUBBLOCK_SIZE_BYTES],
        ))
        .await
        .expect("write 6M");
    target
        .truncate_chunk(TruncateChunkReq {
            chunk_id: cid,
            new_len: 5000,
            truncate_seq: 3,
        })
        .await
        .expect("truncate to 5000");

    let ext_off = (2 * SUBBLOCK_SIZE_BYTES + 100) as u32;
    target
        .write_durable(
            DurableWriteReq::new(cid, ChainEpoch(1), ext_off, vec![0x5Du8; 4096])
                .with_truncate_seq(3),
        )
        .await
        .expect("cross-subblock extend");

    // Read across the entire chunk [0 .. 4 MiB + 4196):
    // [0..5000) == 0xCC, [5000 .. 4 MiB + 100) == 0x00 (zero resurrection/bleed/CRC mismatch!),
    // [4 MiB + 100 .. 4 MiB + 4196) == 0x5D.
    let rd = target
        .read_range(ReadRangeReq {
            chunk_id: cid,
            offset: 0,
            len: ext_off + 4096,
        })
        .await
        .expect("read extended chunk");
    assert_eq!(rd.data.len(), (ext_off + 4096) as usize);
    assert!(rd.data[..5000].iter().all(|&b| b == 0xCC));
    assert!(rd.data[5000..ext_off as usize].iter().all(|&b| b == 0x00));
    assert!(rd.data[ext_off as usize..].iter().all(|&b| b == 0x5D));
    assert!(
        target
            .verify_bitmaps_online()
            .await
            .unwrap()
            .is_consistent()
    );

    // Regression (M1 R3 P0): Medium2M AND Large64M truncated to <= 256 KiB followed by a small
    // write whose `new_logical_len <= 256 KiB` (demoting into SubSlot256K) MUST preserve [0..old_len).
    for (idx, (init_len, fill_byte)) in [
        (3 * SUBBLOCK_SIZE_BYTES, 0xD1u8),
        (CHUNK_SIZE_BYTES, 0xE2u8),
    ]
    .into_iter()
    .enumerate()
    {
        let c = ChunkId::new(InodeId::from_raw(605 + idx as u64), 0);
        target
            .write_durable(DurableWriteReq::new(
                c,
                ChainEpoch(1),
                0,
                vec![fill_byte; init_len],
            ))
            .await
            .expect("seed large/medium");
        target
            .truncate_chunk(TruncateChunkReq {
                chunk_id: c,
                new_len: 5000,
                truncate_seq: 4,
            })
            .await
            .expect("truncate to 5000");

        let append_resp = target
            .write_durable(
                DurableWriteReq::new(c, ChainEpoch(1), 5000, vec![0x99u8; 4096])
                    .with_truncate_seq(4),
            )
            .await
            .expect("small append <= 256K after truncate");
        assert_eq!(append_resp.tier, SlotTier::SubSlot256K);
        assert_eq!(append_resp.logical_byte_len, 9096);

        let rd_back = target
            .read_range(ReadRangeReq {
                chunk_id: c,
                offset: 0,
                len: 9096,
            })
            .await
            .expect("read back preserved prefix + append");
        assert_eq!(rd_back.data.len(), 9096);
        assert!(rd_back.data[..5000].iter().all(|&b| b == fill_byte));
        assert!(rd_back.data[5000..].iter().all(|&b| b == 0x99));
    }
    assert!(
        target
            .verify_bitmaps_online()
            .await
            .unwrap()
            .is_consistent()
    );
}

#[tokio::test]
async fn truncate_chunk_cow_preserves_pinned_dma_read_lease_and_delete_dirty_tiny_kv() {
    let dir = tempdir().expect("tempdir");
    let cfg = StorageTargetConfig {
        virtual_slices: 1,
        ..StorageTargetConfig::miniaturized_for_test(dir.path())
    };
    let target = open_mem_target(cfg).await;

    // 1. Truncate while DMA Read Lease is held: old straddled slot MUST NOT be mutated in place
    //    and must stay in pending_reclaims until unpinned.
    let cid = ChunkId::new(InodeId::from_raw(610), 0);
    target
        .write_durable(DurableWriteReq::new(
            cid,
            ChainEpoch(1),
            0,
            vec![0x7Eu8; 3 * SUBBLOCK_SIZE_BYTES],
        ))
        .await
        .expect("write 6M");
    let (_old_meta, lease) = target.acquire_dma_read_lease(cid).await.expect("lease");
    let tr = target
        .truncate_chunk(TruncateChunkReq {
            chunk_id: cid,
            new_len: 5000,
            truncate_seq: 2,
        })
        .await
        .expect("truncate while pinned");
    assert_eq!(tr.zeroed_4k_sectors, 1);
    assert_eq!(tr.freed_2m_subblocks, 2);
    // Old sb0 (CoW-replaced) + sb1 + sb2 = 3 pinned reclaims.
    assert_eq!(target.metrics().await.pending_reclaims_total, 3);
    assert!(
        target
            .verify_bitmaps_online()
            .await
            .unwrap()
            .is_consistent()
    );

    drop(lease);
    assert_eq!(target.reap_all_unpinned_reclaims().await.unwrap(), 3);
    assert_eq!(target.metrics().await.pending_reclaims_total, 0);
    assert!(
        target
            .verify_bitmaps_online()
            .await
            .unwrap()
            .is_consistent()
    );

    // 2. Deleting an uncommitted Dirty v==1 TinyKV chunk MUST reclaim its tiny_kv payload!
    let dirty_tiny = ChunkId::new(InodeId::from_raw(611), 0);
    let r = target
        .write_durable(
            DurableWriteReq::new(dirty_tiny, ChainEpoch(1), 0, vec![0x33u8; 4096])
                .with_commit_immediately(false),
        )
        .await
        .expect("stage dirty tiny_kv");
    assert!(!r.committed);
    assert!(
        target
            .tiny_kv_store()
            .get_verified(
                &**target.kv(),
                zulufs_common::ChainId(0),
                dirty_tiny,
                r.version
            )
            .await
            .unwrap()
            .is_some()
    );
    assert!(target.delete_chunk(dirty_tiny).await.unwrap());
    assert!(
        target
            .tiny_kv_store()
            .get_verified(
                &**target.kv(),
                zulufs_common::ChainId(0),
                dirty_tiny,
                r.version
            )
            .await
            .unwrap()
            .is_none(),
        "uncommitted Dirty v==1 TinyKV payload must be deleted on delete_chunk"
    );
}
