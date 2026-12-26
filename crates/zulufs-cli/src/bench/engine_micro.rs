//! Live M1 engine micro-benchmarks (`RocksDbEngine`, `ChunkEngine` vs raw `DirectFile`,
//! and M1 architectural invariant self-checks).

use std::path::Path;
use std::time::Instant;

use tempfile::TempDir;
use zulufs_common::{
    CHUNK_SIZE_BYTES, CRC_BLOCK_SIZE_BYTES, ChainEpoch, ChunkId, DEFAULT_VIRTUAL_SLICES, InodeId,
    Result, SUBBLOCK_SIZE_BYTES, ZulufsError,
};
use zulufs_io::{AlignedBufferPool, BufClass, BufferPoolConfig, DirectFile, HopChannel};
use zulufs_kv::{CfOptions, KvEngine, KvWriteBatch, RocksDbConfig, RocksDbEngine};
use zulufs_storage::{
    CF_CHUNK_META, CF_TINY_KV, DurableWriteReq, ReadRangeReq, StorageTarget, StorageTargetConfig,
};

use crate::bench::invariants::run_all_invariant_checks;
use crate::bench::{
    ChunkBenchReport, EngineBenchConfig, EngineBenchReport, KvBenchReport, LatencyHistogramUs,
};

const RECOVERY_TARGET_MS: f64 = 15.0;
const RAND_READ_REGION_BYTES: usize = 4 * SUBBLOCK_SIZE_BYTES; // 8 MiB (2,048 x 4 KiB blocks)

/// Executes the full M1 engine micro-benchmark suite and invariant self-checks.
pub async fn run_engine_micro_bench(cfg: &EngineBenchConfig) -> Result<EngineBenchReport> {
    if cfg.slabs_per_slice == 0 || cfg.slabs_per_slice > 256 {
        return Err(ZulufsError::InvalidArgument(format!(
            "slabs_per_slice must be in 1..=256, got {}",
            cfg.slabs_per_slice
        )));
    }
    if cfg.workers == 0 {
        return Err(ZulufsError::InvalidArgument(
            "workers must be >= 1".to_owned(),
        ));
    }

    let t_total = Instant::now();
    let _temp_guard: Option<TempDir>;
    let root_path = match &cfg.dir {
        Some(path) => {
            std::fs::create_dir_all(path)?;
            _temp_guard = None;
            path.clone()
        }
        None => {
            let td = tempfile::tempdir()?;
            let p = td.path().to_path_buf();
            _temp_guard = Some(td);
            p
        }
    };

    let kv = bench_kv_engine(&root_path.join("kv_bench"), cfg).await?;
    let chunk = bench_chunk_engine(&root_path.join("chunk_bench"), cfg).await?;
    let invariants =
        run_all_invariant_checks(&root_path.join("invariants"), cfg.frag_check_slabs).await?;
    let all_invariants_passed = invariants.iter().all(|c| c.passed);

    Ok(EngineBenchReport {
        kv,
        chunk,
        invariants,
        all_invariants_passed,
        elapsed_ms: t_total.elapsed().as_secs_f64() * 1000.0,
    })
}

async fn bench_kv_engine(dir: &Path, cfg: &EngineBenchConfig) -> Result<KvBenchReport> {
    let ops = cfg.ops.max(16);
    let raw_kv_dir = dir.join("raw_rocksdb");
    std::fs::create_dir_all(&raw_kv_dir)?;

    let (point_get_latency_us, write_batch_latency_us) = {
        let rdb_cfg = RocksDbConfig {
            meta_block_cache_bytes: 16 * 1024 * 1024,
            payload_block_cache_bytes: 16 * 1024 * 1024,
            write_buffer_manager_bytes: 32 * 1024 * 1024,
            max_total_wal_size: 64 * 1024 * 1024,
            sst_reader_threads: 2,
            sst_reader_queue_capacity: 256,
            compaction_rate_limit_bytes_per_sec: 0,
            merge_checkpoint_interval: zulufs_kv::DEFAULT_MERGE_CHECKPOINT_INTERVAL,
            ..RocksDbConfig::default()
        };
        let kv = RocksDbEngine::open(&raw_kv_dir, rdb_cfg)?;
        let cf_meta = kv.create_cf(CF_CHUNK_META, CfOptions::point_meta()).await?;
        let cf_tiny = kv
            .create_cf(CF_TINY_KV, CfOptions::isolated_payload())
            .await?;

        // Seed hot point keys so synchronous BlockCache/MemTable fast path is warmed.
        let num_keys = ops.clamp(64, 1024);
        let keys: Vec<[u8; 16]> = (0..num_keys)
            .map(|i| {
                let mut k = [0u8; 16];
                k[0..8].copy_from_slice(&(i as u64).to_be_bytes());
                k[8..16].copy_from_slice(&0x5A55_4C55_0000_0001u64.to_be_bytes());
                k
            })
            .collect();
        let meta_val = vec![0x3Au8; 128];
        for key in &keys {
            kv.put(cf_meta, key, &meta_val).await?;
        }
        // Warmup read pass.
        for key in &keys {
            let v = kv.get(cf_meta, key).await?;
            if v.is_none() {
                return Err(ZulufsError::InvalidArgument(
                    "warmup KV get returned None".to_owned(),
                ));
            }
        }

        // Measure synchronous BlockCache point get latency.
        let mut get_samples = Vec::with_capacity(ops);
        for i in 0..ops {
            let key = &keys[i % num_keys];
            let t0 = Instant::now();
            let got = kv.get(cf_meta, key).await?;
            let us = t0.elapsed().as_secs_f64() * 1_000_000.0;
            if got.is_none() {
                return Err(ZulufsError::InvalidArgument(
                    "benchmark KV get returned None".to_owned(),
                ));
            }
            get_samples.push(us);
        }

        // Measure cross-CF atomic WriteBatch commit latency (`chunk_meta` + `tiny_kv`).
        let tiny_val = vec![0x7Cu8; 1024];
        let mut batch_samples = Vec::with_capacity(ops);
        for i in 0..ops {
            let key = &keys[i % num_keys];
            let t0 = Instant::now();
            let mut batch = kv.write_batch();
            batch.put(cf_meta, key, &meta_val);
            batch.put(cf_tiny, key, &tiny_val);
            kv.commit_batch(batch, false).await?;
            batch_samples.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
        }

        (
            LatencyHistogramUs::from_samples_us(&mut get_samples),
            LatencyHistogramUs::from_samples_us(&mut batch_samples),
        )
    };

    // Measure `< 15 ms` SliceSegMeta startup recovery across V=16 virtual slices.
    let rec_dir = dir.join("recovery_target");
    let rec_cfg = bench_target_config(&rec_dir, cfg.slabs_per_slice, cfg.workers);
    {
        let target = StorageTarget::open_rocksdb(rec_cfg.clone()).await?;
        let slice_cids = pick_one_chunk_per_slice(DEFAULT_VIRTUAL_SLICES);
        let seed_256k = vec![0x51u8; 70_000]; // > 64 KiB -> SubSlot256K segment allocation
        for cid in slice_cids {
            target
                .write_durable(DurableWriteReq::new(
                    cid,
                    ChainEpoch(1),
                    0,
                    seed_256k.clone(),
                ))
                .await?;
        }
    }
    let reopened = StorageTarget::open_rocksdb(rec_cfg).await?;
    let rec = reopened.recovery_stats();
    let verify = reopened.verify_bitmaps_online().await?;
    if !verify.is_consistent() {
        return Err(ZulufsError::InvalidArgument(format!(
            "recovery bitmap verification failed: {:?}",
            verify.mismatches
        )));
    }
    let seg_meta_recovery_ms = rec.seg_meta_recovery_duration.as_secs_f64() * 1000.0;

    Ok(KvBenchReport {
        point_get_latency_us,
        write_batch_latency_us,
        seg_meta_recovery_ms,
        seg_meta_recovery_target_ms: RECOVERY_TARGET_MS,
        seg_meta_recovery_pass: seg_meta_recovery_ms < RECOVERY_TARGET_MS
            && rec.recovered_segments > 0,
        recovered_segments: rec.recovered_segments,
    })
}

async fn bench_chunk_engine(dir: &Path, cfg: &EngineBenchConfig) -> Result<ChunkBenchReport> {
    std::fs::create_dir_all(dir)?;
    let ops = cfg.ops.max(16);
    let block_bytes = cfg
        .seq_block_bytes
        .clamp(CRC_BLOCK_SIZE_BYTES, SUBBLOCK_SIZE_BYTES)
        .next_multiple_of(CRC_BLOCK_SIZE_BYTES);
    let total_seq_bytes = (cfg.seq_write_mib.max(2) * 1024 * 1024).max(block_bytes);
    let num_seq_blocks = (total_seq_bytes / block_bytes).max(1);
    let actual_seq_bytes = num_seq_blocks * block_bytes;

    let target_cfg = bench_target_config(&dir.join("target"), cfg.slabs_per_slice, cfg.workers);
    let target = StorageTarget::open_rocksdb(target_cfg).await?;

    // Seed an 8 MiB durable chunk for 4 KiB random-read benchmarking.
    let read_cid = ChunkId::new(InodeId::from_raw(50_000), 0);
    let seed_region = vec![0x4Eu8; RAND_READ_REGION_BYTES];
    target
        .write_durable(DurableWriteReq::new(
            read_cid,
            ChainEpoch(1),
            0,
            seed_region,
        ))
        .await?;

    // Open and seed matching 8 MiB raw DirectFile baseline.
    let pool = AlignedBufferPool::new(BufferPoolConfig {
        super_region_bytes: 16 * 1024 * 1024,
        super_region_count: 1,
        num_cores: cfg.workers.clamp(1, 8),
        quotas: None,
    })?;
    let raw_read_path = dir.join("raw_rand_read.dat");
    let raw_read_file =
        DirectFile::open_segment(&raw_read_path, RAND_READ_REGION_BYTES as u64, true)?;
    {
        let mut wbuf = pool.alloc(HopChannel::ClientHop1, BufClass::Size2M)?;
        wbuf.fill(0x4Eu8);
        let wslice = wbuf.freeze();
        for blk in 0..(RAND_READ_REGION_BYTES / SUBBLOCK_SIZE_BYTES) {
            raw_read_file
                .write_fixed(
                    (blk * SUBBLOCK_SIZE_BYTES) as u64,
                    &wslice,
                    SUBBLOCK_SIZE_BYTES,
                )
                .await?;
        }
    }

    // Generate deterministic pseudo-random 4 KiB-aligned offsets in [0, 8 MiB).
    let num_4k_blocks = (RAND_READ_REGION_BYTES / CRC_BLOCK_SIZE_BYTES) as u32;
    let mut offsets = Vec::with_capacity(ops);
    let mut rng: u64 = 0xD1B5_4A32_D192_ED03;
    for _ in 0..ops {
        rng = rng
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let blk = ((rng >> 32) as u32) % num_4k_blocks;
        offsets.push(blk * CRC_BLOCK_SIZE_BYTES as u32);
    }

    // 1. ChunkEngine verified 4 KiB random-read benchmark.
    let mut engine_read_samples = Vec::with_capacity(ops);
    let t_eng_read = Instant::now();
    for &off in &offsets {
        let t0 = Instant::now();
        let resp = target
            .read_range(ReadRangeReq {
                chunk_id: read_cid,
                offset: off,
                len: CRC_BLOCK_SIZE_BYTES as u32,
            })
            .await?;
        engine_read_samples.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
        if resp.data.len() != CRC_BLOCK_SIZE_BYTES {
            return Err(ZulufsError::InvalidArgument(
                "short read in 4 KiB random-read bench".to_owned(),
            ));
        }
    }
    let eng_read_secs = t_eng_read.elapsed().as_secs_f64().max(1e-9);
    let rand_read_4k_engine_iops = ops as f64 / eng_read_secs;
    let crc_header_disk_reads = target.metrics().await.crc_header_disk_reads;

    // 2. Raw DirectFile 4 KiB random-read baseline.
    let mut rbuf = pool.alloc(HopChannel::ReadStaging, BufClass::Size16K)?;
    let mut base_read_samples = Vec::with_capacity(ops);
    let t_base_read = Instant::now();
    for &off in &offsets {
        let t0 = Instant::now();
        let (returned, read_res) = raw_read_file
            .read_fixed(u64::from(off), rbuf, CRC_BLOCK_SIZE_BYTES)
            .await;
        rbuf = returned;
        let n = read_res?;
        base_read_samples.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
        if n != CRC_BLOCK_SIZE_BYTES {
            return Err(ZulufsError::InvalidArgument(
                "short read in raw DirectFile baseline".to_owned(),
            ));
        }
    }
    let base_read_secs = t_base_read.elapsed().as_secs_f64().max(1e-9);
    let rand_read_4k_baseline_iops = ops as f64 / base_read_secs;
    let rand_read_4k_iops_ratio_pct =
        (rand_read_4k_engine_iops / rand_read_4k_baseline_iops.max(1e-9)) * 100.0;

    // 3. ChunkEngine sequential write bandwidth (preallocated payloads -> zero alloc noise).
    let seq_payloads: Vec<Vec<u8>> = (0..num_seq_blocks)
        .map(|i| vec![((i & 0xFF) as u8).wrapping_add(1); block_bytes])
        .collect();
    let t_eng_write = Instant::now();
    for (i, payload) in seq_payloads.into_iter().enumerate() {
        let cid = ChunkId::new(InodeId::from_raw(60_000 + i as u64), 0);
        target
            .write_durable(DurableWriteReq::new(cid, ChainEpoch(1), 0, payload))
            .await?;
    }
    let eng_write_secs = t_eng_write.elapsed().as_secs_f64().max(1e-9);
    let seq_write_total_mib = actual_seq_bytes as f64 / (1024.0 * 1024.0);
    let seq_write_engine_mib_s = seq_write_total_mib / eng_write_secs;

    // 4. Raw DirectFile sequential write baseline.
    let raw_write_path = dir.join("raw_seq_write.dat");
    let raw_write_file = DirectFile::open_segment(&raw_write_path, actual_seq_bytes as u64, true)?;
    let mut wbuf_seq = pool.alloc(HopChannel::ClientHop1, BufClass::Size2M)?;
    wbuf_seq[..block_bytes].fill(0x5Cu8);
    let wslice_seq = wbuf_seq.freeze_len(block_bytes)?;
    let t_base_write = Instant::now();
    for i in 0..num_seq_blocks {
        raw_write_file
            .write_fixed((i * block_bytes) as u64, &wslice_seq, block_bytes)
            .await?;
    }
    let base_write_secs = t_base_write.elapsed().as_secs_f64().max(1e-9);
    let seq_write_baseline_mib_s = seq_write_total_mib / base_write_secs;
    let seq_write_bw_ratio_pct =
        (seq_write_engine_mib_s / seq_write_baseline_mib_s.max(1e-9)) * 100.0;

    Ok(ChunkBenchReport {
        rand_read_4k_engine_iops,
        rand_read_4k_engine_latency_us: LatencyHistogramUs::from_samples_us(
            &mut engine_read_samples,
        ),
        rand_read_4k_baseline_iops,
        rand_read_4k_baseline_latency_us: LatencyHistogramUs::from_samples_us(
            &mut base_read_samples,
        ),
        rand_read_4k_iops_ratio_pct,
        crc_header_disk_reads,
        seq_write_block_bytes: block_bytes,
        seq_write_total_mib,
        seq_write_engine_mib_s,
        seq_write_baseline_mib_s,
        seq_write_bw_ratio_pct,
    })
}

fn bench_target_config(dir: &Path, slabs_per_slice: u32, workers: usize) -> StorageTargetConfig {
    let virtual_slices = DEFAULT_VIRTUAL_SLICES;
    let max_slabs_per_slice = slabs_per_slice.max(4);
    let chunk_pool_bytes =
        u64::from(virtual_slices) * u64::from(max_slabs_per_slice) * CHUNK_SIZE_BYTES as u64;
    let headroom = ((chunk_pool_bytes as f64 * 0.08).ceil() as u64).max(512 * 1024 * 1024);
    let cow_reserve = (max_slabs_per_slice / 4).min(4);

    StorageTargetConfig {
        virtual_slices,
        workers,
        slabs_per_segment: slabs_per_slice,
        xfs_headroom_min_bytes: headroom,
        total_drive_bytes: chunk_pool_bytes + headroom,
        min_cow_reserve_slabs_per_slice: cow_reserve,
        ..StorageTargetConfig::miniaturized_for_test(dir)
    }
}

fn pick_one_chunk_per_slice(virtual_slices: u8) -> Vec<ChunkId> {
    let mut found: Vec<Option<ChunkId>> = vec![None; usize::from(virtual_slices)];
    let mut remaining = usize::from(virtual_slices);
    let mut ino = 1u64;
    while remaining > 0 {
        let cid = ChunkId::new(InodeId::from_raw(ino), 0);
        let idx = usize::from(cid.virtual_slice(virtual_slices).0);
        if found[idx].is_none() {
            found[idx] = Some(cid);
            remaining -= 1;
        }
        ino += 1;
    }
    found.into_iter().flatten().collect()
}
