//! Micro-benchmark comparing the `1-Byte`-versioned compact binary codec against `serde_json`
//! on hot-path data-plane RPC payloads (`512 × u32` `CRC32C` vectors) and `RocksDbEngine`
//! metadata SST / `BlockCache` byte footprint (`zulufs bench codec`).

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::hint::black_box;
use std::time::Instant;

use serde::{Deserialize, Serialize};
use tempfile::TempDir;
use zulufs_common::{
    ChainEpoch, ChainId, ChunkAllocMap, ChunkId, ChunkVersion, DirMeta, DirectoryPartitionRange,
    DurabilityPolicy, FileType, HomeShardId, InodeAttr, InodeAttrResp, InodeId, Result,
    RmaWindowDesc, SliceSeq, SlotTier, StorageReadChunkResp, StorageWriteChunkReq, StripeSeed,
    WireWriteChecksums, decode_compact, encode_compact,
};
use zulufs_kv::{CfOptions, KvEngine, KvWriteBatch, RocksDbConfig, RocksDbEngine};
use zulufs_meta::namespace::ClientSessionRecord;

use crate::daemon_global_allocator_name;

/// Configuration for [`run_codec_micro_bench`].
#[derive(Debug, Clone)]
pub struct CodecBenchConfig {
    /// Iterations per hot-path RPC / metadata encode+decode microbenchmark.
    pub iterations: usize,
    /// Number of metadata records inserted into `RocksDbEngine` for SST / `BlockCache` footprint.
    pub rocksdb_records: usize,
}

impl Default for CodecBenchConfig {
    fn default() -> Self {
        Self {
            iterations: 2_000,
            rocksdb_records: 2_000,
        }
    }
}

/// CPU and encoded-size comparison for one serialization workload.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CodecWorkloadResult {
    pub name: String,
    pub iterations: usize,
    pub compact_bytes: usize,
    pub json_bytes: usize,
    pub size_reduction_ratio: f64,
    pub compact_encode_ns: f64,
    pub json_encode_ns: f64,
    pub encode_speedup: f64,
    pub compact_decode_ns: f64,
    pub json_decode_ns: f64,
    pub decode_speedup: f64,
}

/// `RocksDbEngine` metadata SST and `BlockCache` footprint comparison (`compact` vs `json`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RocksDbMetadataFootprintResult {
    pub record_count: usize,
    pub compact_raw_bytes: usize,
    pub json_raw_bytes: usize,
    pub compact_sst_bytes: u64,
    pub json_sst_bytes: u64,
    pub compact_block_cache_bytes: usize,
    pub json_block_cache_bytes: usize,
    pub raw_size_reduction_ratio: f64,
    pub sst_size_reduction_ratio: f64,
    pub block_cache_reduction_ratio: f64,
}

/// Complete structured report produced by `zulufs bench codec`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CodecBenchReport {
    pub daemon_allocator: String,
    pub workloads: Vec<CodecWorkloadResult>,
    pub rocksdb_footprint: RocksDbMetadataFootprintResult,
    pub all_passed: bool,
    pub elapsed_ms: f64,
}

fn min_f64(samples: &[f64]) -> f64 {
    samples
        .iter()
        .copied()
        .min_by(f64::total_cmp)
        .unwrap_or(0.0)
}

fn bench_payload<T>(name: &str, value: &T, iterations: usize) -> Result<CodecWorkloadResult>
where
    T: Serialize + for<'de> Deserialize<'de>,
{
    const ROUNDS: usize = 9;
    let per_round = (iterations.max(1) / ROUNDS).max(128);
    let total_iters = per_round * ROUNDS;
    let compact_sample = encode_compact(value)?;
    let json_sample =
        serde_json::to_vec(value).map_err(|e| zulufs_common::ZulufsError::Codec(e.to_string()))?;

    // Warmup
    for _ in 0..total_iters.min(32) {
        let enc = encode_compact(black_box(value))?;
        let dec: T = decode_compact(black_box(&enc))?;
        black_box(dec);
        let jenc = serde_json::to_vec(black_box(value))
            .map_err(|e| zulufs_common::ZulufsError::Codec(e.to_string()))?;
        let jdec: T = serde_json::from_slice(black_box(&jenc))
            .map_err(|e| zulufs_common::ZulufsError::Codec(e.to_string()))?;
        black_box(jdec);
    }

    // Interleaved 9-round minimum eliminates additive OS scheduler / VM preemption spikes on CI runners.
    let mut compact_enc_samples = [0.0f64; ROUNDS];
    let mut json_enc_samples = [0.0f64; ROUNDS];
    let mut compact_dec_samples = [0.0f64; ROUNDS];
    let mut json_dec_samples = [0.0f64; ROUNDS];

    for round in 0..ROUNDS {
        let t0 = Instant::now();
        for _ in 0..per_round {
            let enc = encode_compact(black_box(value))?;
            black_box(enc);
        }
        compact_enc_samples[round] = t0.elapsed().as_nanos() as f64 / per_round as f64;

        let t1 = Instant::now();
        for _ in 0..per_round {
            let jenc = serde_json::to_vec(black_box(value))
                .map_err(|e| zulufs_common::ZulufsError::Codec(e.to_string()))?;
            black_box(jenc);
        }
        json_enc_samples[round] = t1.elapsed().as_nanos() as f64 / per_round as f64;

        let t2 = Instant::now();
        for _ in 0..per_round {
            let dec: T = decode_compact(black_box(&compact_sample))?;
            black_box(dec);
        }
        compact_dec_samples[round] = t2.elapsed().as_nanos() as f64 / per_round as f64;

        let t3 = Instant::now();
        for _ in 0..per_round {
            let jdec: T = serde_json::from_slice(black_box(&json_sample))
                .map_err(|e| zulufs_common::ZulufsError::Codec(e.to_string()))?;
            black_box(jdec);
        }
        json_dec_samples[round] = t3.elapsed().as_nanos() as f64 / per_round as f64;
    }

    let compact_encode_ns = min_f64(&compact_enc_samples);
    let json_encode_ns = min_f64(&json_enc_samples);
    let compact_decode_ns = min_f64(&compact_dec_samples);
    let json_decode_ns = min_f64(&json_dec_samples);

    Ok(CodecWorkloadResult {
        name: name.to_owned(),
        iterations: total_iters,
        compact_bytes: compact_sample.len(),
        json_bytes: json_sample.len(),
        size_reduction_ratio: json_sample.len() as f64 / compact_sample.len().max(1) as f64,
        compact_encode_ns,
        json_encode_ns,
        encode_speedup: json_encode_ns / compact_encode_ns.max(1.0),
        compact_decode_ns,
        json_decode_ns,
        decode_speedup: json_decode_ns / compact_decode_ns.max(1.0),
    })
}

fn sample_write_req_512() -> StorageWriteChunkReq {
    let crcs: Vec<u32> = (0..512u32)
        .map(|i| i.wrapping_mul(0x9E37_79B9) ^ 0xA5A5_5A5A)
        .collect();
    StorageWriteChunkReq {
        chain_id: ChainId(17),
        chain_epoch: ChainEpoch(5),
        chunk_id: ChunkId::new(InodeId::new(HomeShardId(0), 1024).unwrap(), 11),
        offset: 2 * 1024 * 1024,
        len: 2 * 1024 * 1024,
        truncate_seq: 2,
        min_valid_truncate_seq: 1,
        commit_immediately: true,
        stream_id: 7,
        stream_base_offset: Some(0),
        checksums: WireWriteChecksums {
            head_edge_crc32c: None,
            interior_block_crc32c: crcs,
            tail_edge_crc32c: None,
        },
        inline_data: None,
        rma_window: Some(RmaWindowDesc {
            iova: 0x7F00_1234_0000,
            rkey: 0xABCD_EF01,
            len: 2 * 1024 * 1024,
        }),
    }
}

fn sample_read_resp_512() -> StorageReadChunkResp {
    let crcs: Vec<u32> = (0..512u32)
        .map(|i| i.wrapping_mul(0x85EB_CA6B) ^ 0xC2B2_AE35)
        .collect();
    StorageReadChunkResp {
        chunk_id: ChunkId::new(InodeId::new(HomeShardId(0), 1024).unwrap(), 11),
        committed_version: ChunkVersion::new(ChainEpoch(5), SliceSeq(88)),
        tier: SlotTier::Large64M,
        logical_byte_len: 2 * 1024 * 1024,
        bytes_read: 2 * 1024 * 1024,
        inline_data: None,
        checksums: Some(WireWriteChecksums {
            head_edge_crc32c: None,
            interior_block_crc32c: crcs,
            tail_edge_crc32c: None,
        }),
    }
}

fn sample_dir_meta(seq: u64) -> DirMeta {
    let epoch = seq % 16 + 1;
    DirMeta {
        parent_ino: InodeId::new(HomeShardId(0), 1).unwrap(),
        local_dentry_count: 512 + (seq % 1024),
        partitions: vec![
            DirectoryPartitionRange::new(0x0000, 0x7FFF, HomeShardId(0), epoch)
                .expect("valid range"),
            DirectoryPartitionRange::new(0x8000, 0xFFFF, HomeShardId(1), epoch)
                .expect("valid range"),
        ],
        quota_root_ino: Some(InodeId::new(HomeShardId(0), 1).unwrap()),
        frozen_subrange: None,
        deleting: false,
        freeze_lease_expires_ms: 0,
        installing_subrange: None,
        installing_expires_ms: 0,
        staging_partition: None,
    }
}

fn sample_inode_resp(seq: u64) -> InodeAttrResp {
    let attr = InodeAttr {
        inode_id: InodeId::new(HomeShardId((seq % 4) as u16), seq + 1000).unwrap(),
        file_type: FileType::Regular,
        mode: 0o644,
        uid: 1000,
        gid: 1000,
        nlink: 1,
        size: 64 * 1024 * 1024 + seq * 4096,
        atime_ns: (1_700_000_000_000 + seq) as i64,
        mtime_ns: (1_700_000_000_000 + seq) as i64,
        ctime_ns: (1_700_000_000_000 + seq) as i64,
        durability: DurabilityPolicy::DurableCraq3,
        data_generation: seq % 32,
        truncate_seq: 1,
        pending_zero_offset: None,
        stripe_seed: StripeSeed {
            alloc_view_id: 1,
            stripe_width: 4,
            flags: 0,
            seed: seq.wrapping_mul(0x9E37_79B9_7F4A_7C15),
        },
        has_stripe_overrides: false,
        symlink_target: None,
        quota_root_ino: Some(InodeId::new(HomeShardId(0), 1).unwrap()),
        alloc_map: ChunkAllocMap::Dense { chunk_count: 8 },
    };
    InodeAttrResp {
        attr,
        file_type: FileType::Regular,
        parent_dir_partition_epoch: 3,
    }
}

fn sample_client_session_record(seq: u64) -> ClientSessionRecord {
    let mut open_inodes = BTreeSet::new();
    for j in 0..4u64 {
        open_inodes
            .insert(InodeId::new(HomeShardId((seq % 4) as u16), 1000 + seq * 4 + j).unwrap());
    }
    let mut locked_inodes = BTreeSet::new();
    for j in 0..2u64 {
        locked_inodes
            .insert(InodeId::new(HomeShardId((seq % 4) as u16), 1000 + seq * 4 + j).unwrap());
    }
    ClientSessionRecord {
        session_id: seq + 1,
        callback_endpoint: Some(format!("10.0.{}.{}:9200", (seq / 256) % 256, seq % 256)),
        open_inodes,
        locked_inodes,
    }
}

async fn measure_rocksdb_footprint(record_count: usize) -> Result<RocksDbMetadataFootprintResult> {
    let total_records = record_count.max(64);
    let dir_count = total_records / 2;
    let session_count = total_records - dir_count;
    let dir_compact = TempDir::new()?;
    let dir_json = TempDir::new()?;

    let db_compact = RocksDbEngine::open(dir_compact.path(), RocksDbConfig::default())?;
    let db_json = RocksDbEngine::open(dir_json.path(), RocksDbConfig::default())?;

    let cf_compact = db_compact
        .create_cf("g1_state", CfOptions::point_meta())
        .await?;
    let cf_json = db_json
        .create_cf("g1_state", CfOptions::point_meta())
        .await?;

    let mut compact_raw_bytes = 0usize;
    let mut json_raw_bytes = 0usize;
    let mut keys: Vec<Vec<u8>> = Vec::with_capacity(total_records);

    let mut bc = db_compact.write_batch();
    let mut bj = db_json.write_batch();

    for i in 0..dir_count as u64 {
        let dm = sample_dir_meta(i);
        let dm_key = format!("D/{i:016x}").into_bytes();
        let dm_c = encode_compact(&dm)?;
        let dm_j = serde_json::to_vec(&dm)
            .map_err(|e| zulufs_common::ZulufsError::Codec(e.to_string()))?;
        compact_raw_bytes += dm_c.len();
        json_raw_bytes += dm_j.len();
        bc.put(cf_compact, &dm_key, &dm_c);
        bj.put(cf_json, &dm_key, &dm_j);
        keys.push(dm_key);
    }

    for i in 0..session_count as u64 {
        let sess = sample_client_session_record(i);
        let sess_key = format!("E/{i:016x}").into_bytes();
        let sess_c = encode_compact(&sess)?;
        let sess_j = serde_json::to_vec(&sess)
            .map_err(|e| zulufs_common::ZulufsError::Codec(e.to_string()))?;
        compact_raw_bytes += sess_c.len();
        json_raw_bytes += sess_j.len();
        bc.put(cf_compact, &sess_key, &sess_c);
        bj.put(cf_json, &sess_key, &sess_j);
        keys.push(sess_key);
    }

    db_compact.commit_batch(bc, false).await?;
    db_json.commit_batch(bj, false).await?;

    db_compact.flush_cf(cf_compact).await?;
    db_json.flush_cf(cf_json).await?;

    let compact_sst_bytes = db_compact.telemetry_snapshot().total_sst_files_bytes;
    let json_sst_bytes = db_json.telemetry_snapshot().total_sst_files_bytes;

    // Clear caches and read all flushed SST keys to populate `HighPinMeta` LRU `BlockCache`.
    db_compact.clear_block_cache();
    db_json.clear_block_cache();
    for k in &keys {
        let _ = db_compact.get(cf_compact, k).await?;
        let _ = db_json.get(cf_json, k).await?;
    }

    let compact_block_cache_bytes = db_compact.meta_block_cache_usage_bytes();
    let json_block_cache_bytes = db_json.meta_block_cache_usage_bytes();

    Ok(RocksDbMetadataFootprintResult {
        record_count: total_records,
        compact_raw_bytes,
        json_raw_bytes,
        compact_sst_bytes,
        json_sst_bytes,
        compact_block_cache_bytes,
        json_block_cache_bytes,
        raw_size_reduction_ratio: json_raw_bytes as f64 / compact_raw_bytes.max(1) as f64,
        sst_size_reduction_ratio: json_sst_bytes as f64 / compact_sst_bytes.max(1) as f64,
        block_cache_reduction_ratio: json_block_cache_bytes as f64
            / compact_block_cache_bytes.max(1) as f64,
    })
}

/// Runs the hot-path RPC & `RocksDB` metadata compact-binary vs `serde_json` micro-benchmark.
pub async fn run_codec_micro_bench(cfg: &CodecBenchConfig) -> Result<CodecBenchReport> {
    let start = Instant::now();
    let write_req = sample_write_req_512();
    let read_resp = sample_read_resp_512();
    let dir_meta = sample_dir_meta(1);
    let inode_resp = sample_inode_resp(1);

    let workloads = vec![
        bench_payload(
            "StorageWriteChunkReq (512xCRC32C)",
            &write_req,
            cfg.iterations,
        )?,
        bench_payload(
            "StorageReadChunkResp (512xCRC32C)",
            &read_resp,
            cfg.iterations,
        )?,
        bench_payload("DirMeta (2-part + quota)", &dir_meta, cfg.iterations)?,
        bench_payload("InodeAttrResp (StripeSeed)", &inode_resp, cfg.iterations)?,
    ];

    let rocksdb_footprint = measure_rocksdb_footprint(cfg.rocksdb_records).await?;

    let workloads_ok = workloads.iter().all(|w| {
        w.compact_bytes < w.json_bytes
            && w.compact_encode_ns < w.json_encode_ns
            && w.compact_decode_ns < w.json_decode_ns
    });
    let rocksdb_ok = rocksdb_footprint.compact_raw_bytes < rocksdb_footprint.json_raw_bytes
        && rocksdb_footprint.compact_sst_bytes < rocksdb_footprint.json_sst_bytes
        && rocksdb_footprint.compact_block_cache_bytes < rocksdb_footprint.json_block_cache_bytes;

    Ok(CodecBenchReport {
        daemon_allocator: daemon_global_allocator_name().to_owned(),
        workloads,
        rocksdb_footprint,
        all_passed: workloads_ok && rocksdb_ok,
        elapsed_ms: start.elapsed().as_secs_f64() * 1_000.0,
    })
}

/// Renders [`CodecBenchReport`] as a concise ASCII table.
pub fn format_codec_bench_table(r: &CodecBenchReport) -> String {
    let mut out = String::with_capacity(2048);
    let _ = writeln!(
        out,
        "=== ZuluFS Compact Binary Codec vs JSON Micro-Benchmark (daemon allocator: {}) ===",
        r.daemon_allocator
    );
    let _ = writeln!(
        out,
        "\n{:<36} {:>9} {:>9} {:>7} {:>10} {:>10} {:>7} {:>10} {:>10} {:>7}",
        "Workload",
        "Bin (B)",
        "JSON (B)",
        "Ratio",
        "BinEnc(ns)",
        "JsnEnc(ns)",
        "EncX",
        "BinDec(ns)",
        "JsnDec(ns)",
        "DecX"
    );
    let _ = writeln!(out, "{}", "-".repeat(124));
    for w in &r.workloads {
        let _ = writeln!(
            out,
            "{:<36} {:>9} {:>9} {:>6.2}x {:>10.1} {:>10.1} {:>6.1}x {:>10.1} {:>10.1} {:>6.1}x",
            w.name,
            w.compact_bytes,
            w.json_bytes,
            w.size_reduction_ratio,
            w.compact_encode_ns,
            w.json_encode_ns,
            w.encode_speedup,
            w.compact_decode_ns,
            w.json_decode_ns,
            w.decode_speedup
        );
    }
    let rf = &r.rocksdb_footprint;
    let _ = writeln!(
        out,
        "\n[RocksDbEngine Metadata Footprint ({} records)]",
        rf.record_count
    );
    let _ = writeln!(
        out,
        "  Raw Encoded Values : compact={} B vs json={} B ({:.2}x smaller)",
        rf.compact_raw_bytes, rf.json_raw_bytes, rf.raw_size_reduction_ratio
    );
    let _ = writeln!(
        out,
        "  Flushed SST Bytes  : compact={} B vs json={} B ({:.2}x smaller)",
        rf.compact_sst_bytes, rf.json_sst_bytes, rf.sst_size_reduction_ratio
    );
    let _ = writeln!(
        out,
        "  BlockCache Usage   : compact={} B vs json={} B ({:.2}x smaller)",
        rf.compact_block_cache_bytes, rf.json_block_cache_bytes, rf.block_cache_reduction_ratio
    );
    let _ = writeln!(
        out,
        "\nOverall Codec Micro-Benchmark: [{}] (elapsed: {:.1} ms)",
        if r.all_passed { "PASS" } else { "FAIL" },
        r.elapsed_ms
    );
    out
}
