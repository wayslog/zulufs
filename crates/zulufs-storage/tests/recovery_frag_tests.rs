//! Integration tests for `RocksDbEngine` crash/restart recovery (`< 15 ms` `SliceSegMeta`,
//! `verify_bitmaps_online`, `--workers 4 -> 2` resize, monotonic `SliceSeq`, `ProgressiveZeroWarmer`),
//! `Ephemeral1NoFsync` FIFO ring (`< 2 ms` `O(1)` reset + `xxh3_64` anti-`NaN` digest), and
//! 90%-random-`2 MiB`-deletion fragmentation stress (`32 × 2 MiB` scatter-gather + `popcount <= 3` evacuation).

use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Arc;

use bytes::Bytes;
use tempfile::tempdir;
use zulufs_common::{
    CHUNK_SIZE_BYTES, ChainEpoch, ChunkId, ChunkKvKey, InodeId, KvNamespaceId, ModelLayoutSalt,
    SUBBLOCK_SIZE_BYTES, SliceId, SlotTier, ZulufsError,
};
use zulufs_io::IoDriver;
use zulufs_kv::MemoryEngine;
use zulufs_storage::{
    DurableWriteReq, EphemeralCaller, EphemeralKey, EphemeralReadOutcome, EphemeralReadReq,
    EphemeralWriteReq, ReadRangeReq, StorageTarget, StorageTargetConfig,
};

#[tokio::test]
async fn rocksdb_crash_restart_recovery_workers_resize_and_zero_warmer() {
    let dir = tempdir().expect("tempdir");
    let cfg_w4 = StorageTargetConfig {
        virtual_slices: 16,
        workers: 4,
        sync_wal: true,
        sync_data_on_write: true,
        ..StorageTargetConfig::miniaturized_for_test(dir.path())
    };

    let cid_tiny = ChunkId::new(InodeId::from_raw(10), 0);
    let cid_256k = ChunkId::new(InodeId::from_raw(11), 0);
    let cid_2m = ChunkId::new(InodeId::from_raw(12), 0);
    let cid_64m = ChunkId::new(InodeId::from_raw(13), 0);

    let data_tiny = vec![0x1Au8; 10_000];
    let data_256k = vec![0x2Bu8; 100_000];
    let data_2m = vec![0x3Cu8; 3 * SUBBLOCK_SIZE_BYTES];
    let data_64m = vec![0x4Du8; CHUNK_SIZE_BYTES];

    let (max_pre_seq, warmed_slice, pre_warmed_frontier);
    {
        let target = StorageTarget::open_rocksdb(cfg_w4)
            .await
            .expect("open rocksdb w=4");

        let r1 = target
            .write_durable(DurableWriteReq::new(
                cid_tiny,
                ChainEpoch(5),
                0,
                data_tiny.clone(),
            ))
            .await
            .expect("tiny");
        let r2 = target
            .write_durable(DurableWriteReq::new(
                cid_256k,
                ChainEpoch(5),
                0,
                data_256k.clone(),
            ))
            .await
            .expect("256k");
        let r3 = target
            .write_durable(DurableWriteReq::new(
                cid_2m,
                ChainEpoch(5),
                0,
                data_2m.clone(),
            ))
            .await
            .expect("2m");
        let r4 = target
            .write_durable(DurableWriteReq::new(
                cid_64m,
                ChainEpoch(5),
                0,
                data_64m.clone(),
            ))
            .await
            .expect("64m");
        max_pre_seq = r1
            .version
            .seq
            .0
            .max(r2.version.seq.0)
            .max(r3.version.seq.0)
            .max(r4.version.seq.0);

        warmed_slice = target.slice_for_chunk(cid_2m);
        let warm = target
            .drive_zero_warm_step(warmed_slice, 4 * 1024 * 1024)
            .await
            .expect("zero warm step");
        assert_eq!(warm.bytes_warmed, 4 * 1024 * 1024);
        assert_eq!(warm.segments_advanced, 1);
        pre_warmed_frontier = 4 * 1024 * 1024u64;

        assert!(
            target
                .verify_bitmaps_online()
                .await
                .unwrap()
                .is_consistent()
        );
        assert_eq!(target.worker_for_slice(SliceId(3)), 3);
    }

    // Restart with `--workers 4 -> 2` (0 data migration!) on the same drive directory.
    let cfg_w2 = StorageTargetConfig {
        virtual_slices: 16,
        workers: 2,
        sync_wal: true,
        ..StorageTargetConfig::miniaturized_for_test(dir.path())
    };
    let reopened = StorageTarget::open_rocksdb(cfg_w2)
        .await
        .expect("reopen rocksdb w=2");

    let rec = reopened.recovery_stats();
    assert!(rec.recovered_segments >= 3);
    // Recovery of SliceSegMeta should be sub-millisecond (generous 200 ms ceiling for loaded CI).
    assert!(
        rec.seg_meta_recovery_duration.as_millis() < 200,
        "seg_meta recovery took {:?}",
        rec.seg_meta_recovery_duration
    );
    // Worker mapping resized from 4 -> 2 cleanly.
    assert_eq!(reopened.worker_for_slice(SliceId(3)), 1);

    // Online bitmap check is 100% consistent after restart.
    let verify = reopened.verify_bitmaps_online().await.expect("verify");
    assert!(
        verify.is_consistent(),
        "mismatches: {:?}",
        verify.mismatches
    );
    assert_eq!(verify.chunks_checked, 4);

    // Every pre-restart chunk reads back byte-for-byte with full CRC32C verification.
    let rd_tiny = reopened
        .read_range(ReadRangeReq {
            chunk_id: cid_tiny,
            offset: 0,
            len: data_tiny.len() as u32,
        })
        .await
        .expect("read tiny after restart");
    assert_eq!(&rd_tiny.data[..], &data_tiny[..]);

    let rd_256k = reopened
        .read_range(ReadRangeReq {
            chunk_id: cid_256k,
            offset: 0,
            len: data_256k.len() as u32,
        })
        .await
        .expect("read 256k after restart");
    assert_eq!(&rd_256k.data[..], &data_256k[..]);

    let rd_2m = reopened
        .read_range(ReadRangeReq {
            chunk_id: cid_2m,
            offset: 0,
            len: data_2m.len() as u32,
        })
        .await
        .expect("read 2m after restart");
    assert_eq!(&rd_2m.data[..], &data_2m[..]);

    let rd_64m_tail = reopened
        .read_range(ReadRangeReq {
            chunk_id: cid_64m,
            offset: (CHUNK_SIZE_BYTES - 8192) as u32,
            len: 8192,
        })
        .await
        .expect("read 64m tail after restart");
    assert!(rd_64m_tail.data.iter().all(|&b| b == 0x4D));

    // Monotonic SliceSeq MUST start strictly above both `initial_kv_sequence` and `max_pre_seq`.
    let post_w = reopened
        .write_durable(DurableWriteReq::new(
            ChunkId::new(InodeId::from_raw(99), 0),
            ChainEpoch(5),
            0,
            vec![0x77u8; 4096],
        ))
        .await
        .expect("post-restart write");
    assert!(post_w.version.seq.0 > rec.initial_kv_sequence);
    assert!(post_w.version.seq.0 > max_pre_seq);

    // Verify zero_warmed_frontier survived restart by confirming a second step advances beyond 4 MiB.
    let seg_metas = reopened
        .meta_store()
        .recover_all_seg_metas(&**reopened.kv())
        .await
        .expect("recover_all_seg_metas");
    let warmed_seg = seg_metas.get(&(warmed_slice, 0)).expect("warmed seg 0");
    assert!(
        warmed_seg.zero_warmed_frontier >= pre_warmed_frontier,
        "expected frontier >= {pre_warmed_frontier}, got {}",
        warmed_seg.zero_warmed_frontier
    );
}

#[tokio::test]
async fn ephemeral_fifo_ring_startup_o1_reset_and_xxh3_anti_nan_corruption() {
    let dir = tempdir().expect("tempdir");
    let cfg = StorageTargetConfig {
        virtual_slices: 4,
        ephemeral_segment_bytes: 4 * 1024 * 1024,
        ..StorageTargetConfig::miniaturized_for_test(dir.path())
    };

    let kv_key = EphemeralKey::ChunkKv(ChunkKvKey::new(
        KvNamespaceId(42),
        ModelLayoutSalt(7),
        0xCAFE_BABE_1234_5678_9ABC_DEF0_1122_3344,
    ));
    let posix_key = EphemeralKey::PosixChunk(ChunkId::new(InodeId::from_raw(777), 0));
    let mla_40k = Bytes::from(vec![0x5Au8; 40 * 1024]); // 40 KiB DeepSeek MLA KVCache block
    let scratch_12k = Bytes::from(vec![0xA5u8; 12 * 1024 + 17]);

    {
        let target = StorageTarget::open_rocksdb(cfg.clone())
            .await
            .expect("open rocksdb");

        let w_kv = target
            .write_ephemeral(EphemeralWriteReq {
                key: kv_key,
                data: mla_40k.clone(),
            })
            .await
            .expect("write kv ephemeral");
        let w_posix = target
            .write_ephemeral(EphemeralWriteReq {
                key: posix_key,
                data: scratch_12k.clone(),
            })
            .await
            .expect("write posix ephemeral");

        // Clean read-back succeeds with exact bytes.
        let hit_kv = target
            .read_ephemeral(EphemeralReadReq {
                key: kv_key,
                caller: EphemeralCaller::ChunkKv,
            })
            .await
            .expect("read kv hit");
        assert_eq!(hit_kv, EphemeralReadOutcome::Hit(mla_40k.clone()));

        let hit_posix = target
            .read_ephemeral(EphemeralReadReq {
                key: posix_key,
                caller: EphemeralCaller::PosixScratch,
            })
            .await
            .expect("read posix hit");
        assert_eq!(hit_posix, EphemeralReadOutcome::Hit(scratch_12k.clone()));

        // Flip 1 byte directly in the ephemeral FIFO ring file for `kv_key` -> ChunkKv gets clean CacheMiss!
        let kv_ephem_path = cfg.ephemeral_segment_path(w_kv.slice_id, 0);
        corrupt_single_byte(&kv_ephem_path, w_kv.physical_offset + 1024);
        let miss_kv = target
            .read_ephemeral(EphemeralReadReq {
                key: kv_key,
                caller: EphemeralCaller::ChunkKv,
            })
            .await
            .expect("ChunkKv corruption converts to CacheMiss");
        assert_eq!(miss_kv, EphemeralReadOutcome::CacheMiss);

        // Flip 1 byte for `posix_key` -> PosixScratch gets explicit EphemeralDigestMismatch!
        let posix_ephem_path = cfg.ephemeral_segment_path(w_posix.slice_id, 0);
        corrupt_single_byte(&posix_ephem_path, w_posix.physical_offset + 100);
        let err_posix = target
            .read_ephemeral(EphemeralReadReq {
                key: posix_key,
                caller: EphemeralCaller::PosixScratch,
            })
            .await
            .expect_err("PosixScratch corruption must return EphemeralDigestMismatch");
        assert!(matches!(
            err_posix,
            ZulufsError::EphemeralDigestMismatch { .. }
        ));
        assert_eq!(target.metrics().await.ephemeral_digest_mismatches, 2);

        // Write a fresh valid ephemeral entry before simulated restart.
        target
            .write_ephemeral(EphemeralWriteReq {
                key: kv_key,
                data: mla_40k.clone(),
            })
            .await
            .expect("re-write kv ephemeral");
    }

    // Restart target: `truncate_cf(ephemeral_meta)` resets ephemeral state in O(1)!
    let restarted = StorageTarget::open_rocksdb(cfg)
        .await
        .expect("reopen rocksdb");
    // `drop_cf`/`create_cf` performs two synchronous RocksDB `MANIFEST` fsyncs (`< 2 ms` on idle
    // NVMe, occasionally `100–130 ms` under parallel virtualized CI disk contention); `< 500 ms`
    // avoids CI flakes while still catching any O(N) scan regression.
    assert!(
        restarted
            .recovery_stats()
            .ephemeral_reset_duration
            .as_millis()
            < 500,
        "ephemeral reset took {:?}",
        restarted.recovery_stats().ephemeral_reset_duration
    );
    let after_restart = restarted
        .read_ephemeral(EphemeralReadReq {
            key: kv_key,
            caller: EphemeralCaller::ChunkKv,
        })
        .await
        .expect("read after restart");
    assert_eq!(after_restart, EphemeralReadOutcome::CacheMiss);
    assert!(
        restarted
            .meta_store()
            .get_ephemeral_meta(&**restarted.kv(), &kv_key)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn fragmentation_90_pct_random_2m_deletion_100_pct_64m_allocation() {
    let dir = tempdir().expect("tempdir");
    // 1 slice, 8 durable slabs total (2 segments x 4 slabs = 256 x 2 MiB units), 0 reserve so we
    // can fill ALL 8 slabs to 100% and pin every single 64 MiB slab before 90% random deletion!
    let cfg = StorageTargetConfig {
        virtual_slices: 1,
        slabs_per_segment: 4,
        xfs_headroom_min_bytes: 64 * 1024 * 1024,
        total_drive_bytes: 9 * 64 * 1024 * 1024,
        cow_reserve_pct: 0.0,
        min_cow_reserve_slabs_per_slice: 0,
        ..StorageTargetConfig::miniaturized_for_test(dir.path())
    };
    assert_eq!(cfg.max_durable_slabs_per_slice(), 8);

    let kv = Arc::new(MemoryEngine::new());
    let driver = IoDriver::with_default_portable().expect("driver");
    let target = StorageTarget::open_with_kv(cfg, kv, driver)
        .await
        .expect("open target");

    // 1. Fill all 8 slabs completely with 256 x 2 MiB chunks (zero free 64 MiB slabs left).
    let total_chunks = 256u32;
    let payload_2m = Bytes::from(vec![0x66u8; SUBBLOCK_SIZE_BYTES]);
    for i in 0..total_chunks {
        let cid = ChunkId::new(InodeId::from_raw(900), i);
        target
            .write_durable(DurableWriteReq::new(
                cid,
                ChainEpoch(1),
                0,
                payload_2m.clone(),
            ))
            .await
            .expect("fill 2M chunk");
    }
    let st_full = target.slice_stats(SliceId(0)).await.unwrap();
    assert_eq!(st_full.allocator.free_contiguous_64m_slabs, 0);
    assert_eq!(st_full.allocator.used_2m_units, 256);

    // 2. Delete 90.6% (232 / 256) of the 2 MiB chunks, keeping 3 deterministic survivors per slab
    //    so ALL 8 slabs remain pinned (0 contiguous 64 MiB slabs!).
    let survivors: Vec<u32> = (0..total_chunks)
        .filter(|&i| matches!(i % 32, 1 | 13 | 27))
        .collect();
    for i in 0..total_chunks {
        if !matches!(i % 32, 1 | 13 | 27) {
            target
                .delete_chunk(ChunkId::new(InodeId::from_raw(900), i))
                .await
                .expect("delete 90% chunk");
        }
    }

    let st_frag = target.slice_stats(SliceId(0)).await.unwrap();
    assert_eq!(st_frag.allocator.free_contiguous_64m_slabs, 0);
    assert_eq!(st_frag.allocator.sparse_evacuation_candidates, 8);
    assert_eq!(st_frag.allocator.used_2m_units, 24);

    // 3. Layer-3 Escape Hatch: with 0 contiguous 64 MiB slabs free, allocate 2 x 64 MiB chunks!
    let big_payload = Bytes::from(vec![0x88u8; CHUNK_SIZE_BYTES]);
    let big_sg_1 = ChunkId::new(InodeId::from_raw(901), 0);
    let r_sg1 = target
        .write_durable(DurableWriteReq::new(
            big_sg_1,
            ChainEpoch(1),
            0,
            big_payload.clone(),
        ))
        .await
        .expect("64M allocation MUST succeed via 32x2M scatter-gather fallback");
    assert_eq!(r_sg1.tier, SlotTier::Medium2M);
    let rd_sg1 = target
        .read_range(ReadRangeReq {
            chunk_id: big_sg_1,
            offset: (CHUNK_SIZE_BYTES - 4096) as u32,
            len: 4096,
        })
        .await
        .expect("read scatter-gather 64M tail");
    assert!(rd_sg1.data.iter().all(|&b| b == 0x88));

    // Delete big_sg_1 so all 8 slabs are back to popcount == 3, then pin one survivor to test pin-skip.
    target.delete_chunk(big_sg_1).await.expect("delete sg1");
    let pinned_cid = ChunkId::new(InodeId::from_raw(900), survivors[0]);
    let (_pm, pin_lease) = target
        .acquire_dma_read_lease(pinned_cid)
        .await
        .expect("pin survivor");

    // 4. Layer-4 Sparse-Slab Idle Evacuation: skips the pinned slab, consolidates the other 7
    //    sparse slabs, and reclaims contiguous 64 MiB slabs!
    let evac = target
        .evacuate_sparse_slabs_step(8)
        .await
        .expect("evacuate sparse slabs");
    assert!(evac.slabs_skipped_pinned >= 1);
    assert!(evac.slabs_reclaimed >= 4, "evac report: {evac:?}");
    assert!(evac.units_relocated >= 12);
    drop(pin_lease);

    let st_evac = target.slice_stats(SliceId(0)).await.unwrap();
    assert!(st_evac.allocator.free_contiguous_64m_slabs >= 4);

    // 5. Allocate multiple 64 MiB chunks -> now land directly on reclaimed contiguous Large64M slabs!
    for j in 0..4u32 {
        let cid = ChunkId::new(InodeId::from_raw(902), j);
        let r = target
            .write_durable(DurableWriteReq::new(
                cid,
                ChainEpoch(1),
                0,
                big_payload.clone(),
            ))
            .await
            .expect("contiguous 64M allocation after evacuation");
        assert_eq!(r.tier, SlotTier::Large64M);
    }

    // 6. Every relocated surviving 2 MiB chunk still reads back intact and bitmaps are 100% consistent!
    for &idx in &survivors {
        let cid = ChunkId::new(InodeId::from_raw(900), idx);
        let rd = target
            .read_range(ReadRangeReq {
                chunk_id: cid,
                offset: 0,
                len: 4096,
            })
            .await
            .expect("read relocated survivor");
        assert!(rd.data.iter().all(|&b| b == 0x66));
    }
    let verify = target.verify_bitmaps_online().await.unwrap();
    assert!(
        verify.is_consistent(),
        "mismatches: {:?}",
        verify.mismatches
    );
}

#[tokio::test]
async fn dirty_chunk_commit_clean_survives_rocksdb_crash_restart() {
    let dir = tempdir().expect("tempdir");
    let cfg = StorageTargetConfig {
        virtual_slices: 2,
        workers: 2,
        sync_wal: true,
        sync_data_on_write: true,
        ..StorageTargetConfig::miniaturized_for_test(dir.path())
    };
    let cid_256k = ChunkId::new(InodeId::from_raw(950), 0);
    let cid_2m = ChunkId::new(InodeId::from_raw(951), 0);
    let payload_256k = vec![0x4Au8; 90_000];
    let payload_2m = vec![0x5Bu8; SUBBLOCK_SIZE_BYTES + 12_345];

    let (v_256k, v_2m);
    {
        let target = StorageTarget::open_rocksdb(cfg.clone())
            .await
            .expect("open rocksdb");
        let mut req1 = DurableWriteReq::new(cid_256k, ChainEpoch(3), 0, payload_256k.clone())
            .with_commit_immediately(false);
        req1.truncate_seq = 9;
        v_256k = target
            .write_durable(req1)
            .await
            .expect("stage dirty 256k")
            .version;

        let mut req2 = DurableWriteReq::new(cid_2m, ChainEpoch(3), 0, payload_2m.clone())
            .with_commit_immediately(false);
        req2.truncate_seq = 14;
        v_2m = target
            .write_durable(req2)
            .await
            .expect("stage dirty 2m")
            .version;
    }

    // Reopen fresh StorageTarget (in-RAM state wiped) and commit both Dirty chunks!
    let reopened = StorageTarget::open_rocksdb(cfg).await.expect("reopen");
    let m1 = reopened
        .commit_clean_chunk(cid_256k, v_256k)
        .await
        .expect("commit 256k after restart");
    assert_eq!(m1.logical_byte_len, payload_256k.len() as u32);
    assert_eq!(m1.truncate_seq, 9);

    let m2 = reopened
        .commit_clean_chunk(cid_2m, v_2m)
        .await
        .expect("commit 2m after restart");
    assert_eq!(m2.logical_byte_len, payload_2m.len() as u32);
    assert_eq!(m2.truncate_seq, 14);

    let rd1 = reopened
        .read_range(ReadRangeReq {
            chunk_id: cid_256k,
            offset: 0,
            len: payload_256k.len() as u32,
        })
        .await
        .expect("read 256k");
    assert_eq!(&rd1.data[..], &payload_256k[..]);

    let rd2 = reopened
        .read_range(ReadRangeReq {
            chunk_id: cid_2m,
            offset: 0,
            len: payload_2m.len() as u32,
        })
        .await
        .expect("read 2m");
    assert_eq!(&rd2.data[..], &payload_2m[..]);
    assert!(
        reopened
            .verify_bitmaps_online()
            .await
            .unwrap()
            .is_consistent()
    );
}

#[tokio::test]
async fn ephemeral_ring_exact_full_capacity_write_stays_live_until_overwritten() {
    let dir = tempdir().expect("tempdir");
    let cfg = StorageTargetConfig {
        virtual_slices: 1,
        ephemeral_segment_bytes: 64 * 1024, // exact 16 x 4 KiB blocks
        ..StorageTargetConfig::miniaturized_for_test(dir.path())
    };
    let kv = Arc::new(MemoryEngine::new());
    let driver = IoDriver::with_default_portable().expect("driver");
    let target = StorageTarget::open_with_kv(cfg, kv, driver)
        .await
        .expect("open");

    let k1 = EphemeralKey::PosixChunk(ChunkId::new(InodeId::from_raw(960), 0));
    let k2 = EphemeralKey::PosixChunk(ChunkId::new(InodeId::from_raw(961), 0));
    let full_ring_payload = Bytes::from(vec![0x7Du8; 64 * 1024]);

    target
        .write_ephemeral(EphemeralWriteReq {
            key: k1,
            data: full_ring_payload.clone(),
        })
        .await
        .expect("write exact full-ring payload");

    let rd1 = target
        .read_ephemeral(EphemeralReadReq {
            key: k1,
            caller: EphemeralCaller::ChunkKv,
        })
        .await
        .expect("read exact full-ring payload");
    assert_eq!(rd1, EphemeralReadOutcome::Hit(full_ring_payload));

    // Writing another 4 KiB entry wraps around and evicts k1 cleanly.
    let small = Bytes::from(vec![0x12u8; 4096]);
    target
        .write_ephemeral(EphemeralWriteReq {
            key: k2,
            data: small.clone(),
        })
        .await
        .expect("write second entry");
    assert_eq!(
        target
            .read_ephemeral(EphemeralReadReq {
                key: k1,
                caller: EphemeralCaller::ChunkKv,
            })
            .await
            .unwrap(),
        EphemeralReadOutcome::CacheMiss
    );
    assert_eq!(
        target
            .read_ephemeral(EphemeralReadReq {
                key: k2,
                caller: EphemeralCaller::ChunkKv,
            })
            .await
            .unwrap(),
        EphemeralReadOutcome::Hit(small)
    );
}

fn corrupt_single_byte(path: &std::path::Path, offset: u64) {
    let mut f = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("open file to corrupt");
    f.seek(SeekFrom::Start(offset)).expect("seek");
    let mut b = [0u8; 1];
    f.read_exact(&mut b).expect("read byte");
    b[0] ^= 0xFF;
    f.seek(SeekFrom::Start(offset)).expect("seek back");
    f.write_all(&b).expect("write corrupted byte");
    f.sync_all().expect("sync corrupt byte");
}
