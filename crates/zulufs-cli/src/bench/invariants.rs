//! M1 architectural invariant self-checks executed as part of `zulufs bench engine`.

use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use zulufs_common::{
    CHUNK_SIZE_BYTES, ChainEpoch, ChunkId, ChunkKvKey, InodeId, KvNamespaceId, ModelLayoutSalt,
    Result, SUBBLOCK_SIZE_BYTES, SliceId, SlotTier,
};
use zulufs_storage::{
    DurableWriteReq, EphemeralCaller, EphemeralKey, EphemeralReadOutcome, EphemeralReadReq,
    EphemeralWriteReq, ReadRangeReq, StorageTarget, StorageTargetConfig,
};

use crate::bench::InvariantCheckResult;

/// Runs all four M1 architectural invariant self-checks against live `StorageTarget<RocksDbEngine>`.
pub async fn run_all_invariant_checks(
    root: &Path,
    frag_slabs: u32,
) -> Result<Vec<InvariantCheckResult>> {
    let c1 = check_tiny_kv_v1_and_v2_promotion(&root.join("inv_tiny_kv")).await;
    let c2 = check_recycled_slot_zero_data_bleed(&root.join("inv_zero_bleed")).await;
    let c3 = check_ephemeral_xxh3_corruption_cache_miss(&root.join("inv_ephem")).await;
    let c4 = check_fragmentation_90pct_64m_alloc(&root.join("inv_frag"), frag_slabs.max(4)).await;
    Ok(vec![c1, c2, c3, c4])
}

async fn check_tiny_kv_v1_and_v2_promotion(dir: &Path) -> InvariantCheckResult {
    let name = "tiny_kv_v1_write_once_v2_promotion".to_owned();
    let res: Result<String> = async {
        let cfg = StorageTargetConfig::miniaturized_for_test(dir)
            .with_virtual_slices(1)
            .with_workers(1);
        let target = StorageTarget::open_rocksdb(cfg).await?;
        let cid = ChunkId::new(InodeId::from_raw(10_001), 0);

        let v1_data = vec![0x3Cu8; 16 * 1024 + 333];
        let r1 = target
            .write_durable(DurableWriteReq::new(cid, ChainEpoch(1), 0, v1_data.clone()))
            .await?;
        let m1 = target.metrics().await;

        let patch = vec![0x7Au8; 512];
        let r2 = target
            .write_durable(DurableWriteReq::new(cid, ChainEpoch(1), 4000, patch.clone()))
            .await?;
        let m2 = target.metrics().await;

        let mut expected = v1_data;
        expected[4000..4512].copy_from_slice(&patch);
        let rd = target
            .read_range(ReadRangeReq {
                chunk_id: cid,
                offset: 0,
                len: expected.len() as u32,
            })
            .await?;

        let ok = r1.tier == SlotTier::TinyKv
            && m1.tiny_kv_writes_v1 == 1
            && r2.tier == SlotTier::SubSlot256K
            && m2.tiny_kv_writes_v2_plus == 0
            && rd.data[..] == expected[..];
        if !ok {
            return Err(zulufs_common::ZulufsError::InvalidArgument(format!(
                "v1_tier={:?} v2_tier={:?} v1_writes={} v2_plus_writes={}",
                r1.tier, r2.tier, m2.tiny_kv_writes_v1, m2.tiny_kv_writes_v2_plus
            )));
        }
        Ok(format!(
            "v1=TinyKv, v2=SubSlot256K, tiny_kv_writes_v2_plus={}",
            m2.tiny_kv_writes_v2_plus
        ))
    }
    .await;

    to_check_result(name, res)
}

async fn check_recycled_slot_zero_data_bleed(dir: &Path) -> InvariantCheckResult {
    let name = "recycled_slot_zero_data_bleed".to_owned();
    let res: Result<String> = async {
        let cfg = StorageTargetConfig::miniaturized_for_test(dir)
            .with_virtual_slices(1)
            .with_workers(1);
        let target = StorageTarget::open_rocksdb(cfg).await?;

        // Tenant A poisons both a 256 KiB sub-slot and a 3 x 2 MiB chunk with 0xAA, then deletes.
        let a_small = ChunkId::new(InodeId::from_raw(20_001), 0);
        target
            .write_durable(DurableWriteReq::new(
                a_small,
                ChainEpoch(1),
                0,
                vec![0xAAu8; 256 * 1024],
            ))
            .await?;
        target.delete_chunk(a_small).await?;

        let a_med = ChunkId::new(InodeId::from_raw(20_002), 0);
        target
            .write_durable(DurableWriteReq::new(
                a_med,
                ChainEpoch(1),
                0,
                vec![0xAAu8; 3 * SUBBLOCK_SIZE_BYTES],
            ))
            .await?;
        target.delete_chunk(a_med).await?;

        // Tenant B writes an unaligned 70,000 B chunk into the recycled 256 KiB slot.
        let b_small = ChunkId::new(InodeId::from_raw(20_003), 0);
        target
            .write_durable(DurableWriteReq::new(
                b_small,
                ChainEpoch(1),
                0,
                vec![0x42u8; 70_000],
            ))
            .await?;
        let rd_b = target
            .read_range(ReadRangeReq {
                chunk_id: b_small,
                offset: 0,
                len: 256 * 1024,
            })
            .await?;
        let leaked_small = rd_b.data.iter().filter(|&&b| b == 0xAA).count();

        // Tenant B writes a sparse chunk at sub-block 2 (offset = 4 MiB + 123).
        let b_sparse = ChunkId::new(InodeId::from_raw(20_004), 0);
        let sparse_off = 2 * SUBBLOCK_SIZE_BYTES + 123;
        target
            .write_durable(DurableWriteReq::new(
                b_sparse,
                ChainEpoch(1),
                sparse_off as u32,
                vec![0x5Bu8; 5_000],
            ))
            .await?;
        let rd_sparse = target
            .read_range(ReadRangeReq {
                chunk_id: b_sparse,
                offset: 0,
                len: (sparse_off + 5_000) as u32,
            })
            .await?;
        let leaked_sparse = rd_sparse.data[..sparse_off]
            .iter()
            .filter(|&&b| b != 0)
            .count();

        let total_leaked = leaked_small + leaked_sparse;
        if rd_b.data.len() != 70_000 || total_leaked != 0 {
            return Err(zulufs_common::ZulufsError::InvalidArgument(format!(
                "clamped_len={} leaked_bytes={total_leaked}",
                rd_b.data.len()
            )));
        }
        Ok("0 leaked bytes across recycled 256K & sparse 2M slots".to_owned())
    }
    .await;

    to_check_result(name, res)
}

async fn check_ephemeral_xxh3_corruption_cache_miss(dir: &Path) -> InvariantCheckResult {
    let name = "ephemeral_xxh3_anti_nan_cache_miss".to_owned();
    let res: Result<String> = async {
        let cfg = StorageTargetConfig::miniaturized_for_test(dir)
            .with_virtual_slices(2)
            .with_workers(1)
            .with_ephemeral_segment_bytes(4 * 1024 * 1024);
        let target = StorageTarget::open_rocksdb(cfg.clone()).await?;

        let kv_key = EphemeralKey::ChunkKv(ChunkKvKey::new(
            KvNamespaceId(42),
            ModelLayoutSalt(7),
            0xCAFE_BABE_1234_5678_9ABC_DEF0_1122_3344,
        ));
        let payload = vec![0x5Au8; 40 * 1024];
        let w = target
            .write_ephemeral(EphemeralWriteReq {
                key: kv_key,
                data: payload.clone().into(),
            })
            .await?;

        let hit = target
            .read_ephemeral(EphemeralReadReq {
                key: kv_key,
                caller: EphemeralCaller::ChunkKv,
            })
            .await?;
        if !matches!(hit, EphemeralReadOutcome::Hit(ref b) if b[..] == payload[..]) {
            return Err(zulufs_common::ZulufsError::InvalidArgument(
                "clean ephemeral read did not return exact Hit".to_owned(),
            ));
        }

        // Flip 1 byte directly in the ephemeral FIFO ring file.
        let ephem_path = cfg.ephemeral_segment_path(w.slice_id, 0);
        corrupt_single_byte(&ephem_path, w.physical_offset + 1024)?;

        let after_corrupt = target
            .read_ephemeral(EphemeralReadReq {
                key: kv_key,
                caller: EphemeralCaller::ChunkKv,
            })
            .await?;
        let mismatches = target.metrics().await.ephemeral_digest_mismatches;
        if after_corrupt != EphemeralReadOutcome::CacheMiss || mismatches == 0 {
            return Err(zulufs_common::ZulufsError::InvalidArgument(format!(
                "expected CacheMiss with mismatch>=1, got {:?} mismatches={mismatches}",
                after_corrupt
            )));
        }
        Ok(format!(
            "1-byte bitflip -> CacheMiss (digest_mismatches={mismatches})"
        ))
    }
    .await;

    to_check_result(name, res)
}

async fn check_fragmentation_90pct_64m_alloc(
    dir: &Path,
    total_slabs: u32,
) -> InvariantCheckResult {
    let name = "fragmentation_90pct_2m_del_64m_alloc".to_owned();
    let res: Result<String> = async {
        let slabs_per_seg = total_slabs.min(4);
        let headroom = 64 * 1024 * 1024u64;
        let drive_bytes = u64::from(total_slabs) * CHUNK_SIZE_BYTES as u64 + headroom;
        let cfg = StorageTargetConfig::miniaturized_for_test(dir)
            .with_virtual_slices(1)
            .with_workers(1)
            .with_slabs_per_segment(slabs_per_seg)
            .with_xfs_headroom_min_bytes(headroom)
            .with_total_drive_bytes(drive_bytes)
            .with_cow_reserve_pct(0.0)
            .with_min_cow_reserve_slabs_per_slice(0);
        let target = StorageTarget::open_rocksdb(cfg).await?;

        let total_units = total_slabs * 32;
        let payload_2m = vec![0x66u8; SUBBLOCK_SIZE_BYTES];
        for i in 0..total_units {
            let cid = ChunkId::new(InodeId::from_raw(90_000), i);
            target
                .write_durable(DurableWriteReq::new(
                    cid,
                    ChainEpoch(1),
                    0,
                    payload_2m.clone(),
                ))
                .await?;
        }

        // Keep 3 pseudo-random survivors per slab -> 90.6% deleted, 0 free contiguous 64 MiB slabs!
        let mut survivors = Vec::with_capacity((total_slabs * 3) as usize);
        let mut rng: u64 = 0x9E37_79B9_7F4A_7C15;
        for slab in 0..total_slabs {
            let base = slab * 32;
            let mut count = 0;
            while count < 3 {
                rng = rng
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let idx = base + ((rng >> 32) as u32 % 32);
                if !survivors.contains(&idx) {
                    survivors.push(idx);
                    count += 1;
                }
            }
        }
        for i in 0..total_units {
            if !survivors.contains(&i) {
                target
                    .delete_chunk(ChunkId::new(InodeId::from_raw(90_000), i))
                    .await?;
            }
        }

        let st_frag = target.slice_stats(SliceId(0)).await?;
        if st_frag.allocator.free_contiguous_64m_slabs != 0 {
            return Err(zulufs_common::ZulufsError::InvalidArgument(format!(
                "expected 0 free 64M slabs after 90% del, got {}",
                st_frag.allocator.free_contiguous_64m_slabs
            )));
        }

        // Layer-3 scatter-gather fallback: allocate 64 MiB with 0 contiguous slabs free.
        let big_payload = vec![0x88u8; CHUNK_SIZE_BYTES];
        let sg_cid = ChunkId::new(InodeId::from_raw(90_001), 0);
        let sg_resp = target
            .write_durable(DurableWriteReq::new(
                sg_cid,
                ChainEpoch(1),
                0,
                big_payload.clone(),
            ))
            .await?;
        if sg_resp.tier != SlotTier::Medium2M {
            return Err(zulufs_common::ZulufsError::InvalidArgument(format!(
                "expected scatter-gather Medium2M fallback, got {:?}",
                sg_resp.tier
            )));
        }
        target.delete_chunk(sg_cid).await?;

        // Layer-4 sparse-slab evacuation (popcount <= 3) reclaims contiguous 64 MiB slabs.
        let evac = target.evacuate_sparse_slabs_step(total_slabs as usize).await?;
        if evac.slabs_reclaimed == 0 {
            return Err(zulufs_common::ZulufsError::InvalidArgument(
                "sparse-slab evacuation reclaimed 0 slabs".to_owned(),
            ));
        }

        // Allocate a contiguous 64 MiB chunk on reclaimed slabs.
        let contig_cid = ChunkId::new(InodeId::from_raw(90_002), 0);
        let contig_resp = target
            .write_durable(DurableWriteReq::new(
                contig_cid,
                ChainEpoch(1),
                0,
                big_payload,
            ))
            .await?;
        if contig_resp.tier != SlotTier::Large64M {
            return Err(zulufs_common::ZulufsError::InvalidArgument(format!(
                "expected Large64M after evacuation, got {:?}",
                contig_resp.tier
            )));
        }
        let verify = target.verify_bitmaps_online().await?;
        if !verify.is_consistent() {
            return Err(zulufs_common::ZulufsError::InvalidArgument(format!(
                "bitmap mismatch after evacuation: {:?}",
                verify.mismatches
            )));
        }

        let deleted_pct = 100.0 * (total_units as usize - survivors.len()) as f64 / total_units as f64;
        Ok(format!(
            "{deleted_pct:.1}% deleted -> 32x2M fallback OK, evac reclaimed {} slabs ({} units), Large64M OK",
            evac.slabs_reclaimed, evac.units_relocated
        ))
    }
    .await;

    to_check_result(name, res)
}

fn corrupt_single_byte(path: &Path, offset: u64) -> Result<()> {
    let mut f = OpenOptions::new().read(true).write(true).open(path)?;
    f.seek(SeekFrom::Start(offset))?;
    let mut b = [0u8; 1];
    f.read_exact(&mut b)?;
    b[0] ^= 0xFF;
    f.seek(SeekFrom::Start(offset))?;
    f.write_all(&b)?;
    f.sync_all()?;
    Ok(())
}

fn to_check_result(name: String, res: Result<String>) -> InvariantCheckResult {
    match res {
        Ok(detail) => InvariantCheckResult {
            name,
            passed: true,
            detail,
        },
        Err(err) => InvariantCheckResult {
            name,
            passed: false,
            detail: err.to_string(),
        },
    }
}
