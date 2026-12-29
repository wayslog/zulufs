//! Administrative `init` and `inspect` routines backing `zulufs-storage`.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use zulufs_common::{CHUNK_SIZE_BYTES, RackId, Result, SliceId, TargetId, ZulufsError};
use zulufs_storage::{IoDriverMode, SliceStats, StorageTarget, StorageTargetConfig};

use crate::cluster_admin::{apply_drive_capacity_to_config, probe_filesystem_total_bytes};

const TARGET_MANIFEST_FILE: &str = "zulufs_target_manifest.json";

/// Lightweight persisted manifest written by `zulufs-storage init` so `inspect` and `serve` reopen
/// with matching slice/worker geometry, capacity override, and failure-domain rack assignment.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct TargetManifest {
    virtual_slices: u8,
    workers: usize,
    slabs_per_segment: u32,
    #[serde(default)]
    total_drive_bytes: Option<u64>,
    #[serde(default)]
    rack_id: Option<u16>,
}

/// Optional capacity and failure-domain overrides for [`init_storage_target_with_options`].
#[derive(Debug, Clone, Copy)]
pub struct StorageInitOptions {
    pub workers: usize,
    pub capacity_bytes: Option<u64>,
    pub rack_id: Option<u16>,
}

/// Serializable report returned by [`init_storage_target`] and [`inspect_storage_target`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageInspectReport {
    pub data_dir: PathBuf,
    pub virtual_slices: u8,
    pub workers: usize,
    pub slabs_per_segment: u32,
    pub total_drive_bytes: u64,
    pub xfs_headroom_bytes: u64,
    pub chunk_engine_capacity_bytes: u64,
    pub max_durable_slabs_per_slice: u32,
    pub cow_reserve_slabs_per_slice: u32,
    pub ephemeral_reset_ms: f64,
    pub seg_meta_recovery_ms: f64,
    pub recovered_segments: usize,
    pub initial_kv_sequence: u64,
    pub bitmap_consistent: bool,
    pub bitmap_chunks_checked: usize,
    pub bitmap_segments_checked: usize,
    pub bitmap_mismatches: Vec<String>,
    #[serde(default)]
    pub io_backend: String,
    #[serde(default)]
    pub total_registered_memlock_bytes: usize,
    pub slices: Vec<SliceStats>,
}

/// Initializes a per-drive `StorageTarget<RocksDbEngine>` at `data_dir` using `libc::statvfs`
/// physical filesystem capacity probing and platform default [`IoDriverMode::Auto`].
pub async fn init_storage_target(data_dir: &Path, workers: usize) -> Result<StorageInspectReport> {
    init_storage_target_with_io_mode(data_dir, workers, IoDriverMode::Auto).await
}

/// Initializes a per-drive `StorageTarget<RocksDbEngine>` at `data_dir` with an explicit
/// [`IoDriverMode`] (`Auto`, `LinuxUring`, or `Portable`).
pub async fn init_storage_target_with_io_mode(
    data_dir: &Path,
    workers: usize,
    io_driver_mode: IoDriverMode,
) -> Result<StorageInspectReport> {
    init_storage_target_with_options_and_io_mode(
        data_dir,
        StorageInitOptions {
            workers,
            capacity_bytes: None,
            rack_id: None,
        },
        io_driver_mode,
    )
    .await
}

/// Initializes a per-drive `StorageTarget<RocksDbEngine>` at `data_dir` with explicit
/// [`StorageInitOptions`] (`--capacity-bytes` override or `statvfs` auto-detection + `--rack-id`)
/// using [`IoDriverMode::Auto`].
pub async fn init_storage_target_with_options(
    data_dir: &Path,
    opts: StorageInitOptions,
) -> Result<StorageInspectReport> {
    init_storage_target_with_options_and_io_mode(data_dir, opts, IoDriverMode::Auto).await
}

/// Initializes a per-drive `StorageTarget<RocksDbEngine>` at `data_dir` combining explicit
/// [`StorageInitOptions`] and [`IoDriverMode`].
pub async fn init_storage_target_with_options_and_io_mode(
    data_dir: &Path,
    opts: StorageInitOptions,
    io_driver_mode: IoDriverMode,
) -> Result<StorageInspectReport> {
    std::fs::create_dir_all(data_dir)?;
    let mut cfg = StorageTargetConfig {
        workers: opts.workers,
        io_driver_mode,
        ..StorageTargetConfig::production(data_dir)
    };
    let drive_bytes = match opts.capacity_bytes {
        Some(b) => b,
        None => probe_filesystem_total_bytes(data_dir)?,
    };
    apply_drive_capacity_to_config(&mut cfg, drive_bytes)?;
    cfg.validate()?;

    let manifest = TargetManifest {
        virtual_slices: cfg.virtual_slices,
        workers: cfg.workers,
        slabs_per_segment: cfg.slabs_per_segment,
        total_drive_bytes: Some(cfg.total_drive_bytes),
        rack_id: opts.rack_id,
    };
    let manifest_bytes = serde_json::to_vec_pretty(&manifest)
        .map_err(|e| ZulufsError::Codec(format!("encode target manifest: {e}")))?;
    std::fs::write(data_dir.join(TARGET_MANIFEST_FILE), manifest_bytes)?;

    let target = StorageTarget::open_rocksdb(cfg).await?;
    collect_inspect_report(&target).await
}

/// Builds a [`StorageTargetConfig`] and resolved optional [`RackId`] for `zulufs-storage serve`,
/// honoring CLI `--capacity-bytes` / `--rack-id` / `--workers` overrides, persisted `TargetManifest`
/// values, or live `libc::statvfs` filesystem probing.
pub fn build_storage_serve_config(
    data_dir: &Path,
    target_id: TargetId,
    workers_override: Option<usize>,
    capacity_override: Option<u64>,
    rack_override: Option<u16>,
) -> Result<(StorageTargetConfig, Option<RackId>)> {
    std::fs::create_dir_all(data_dir)?;
    let mut cfg = StorageTargetConfig::production(data_dir);
    cfg.target_id = target_id;

    let mut manifest_workers = None;
    let mut manifest_bytes = None;
    let mut manifest_rack = None;
    let manifest_path = data_dir.join(TARGET_MANIFEST_FILE);
    if manifest_path.exists() {
        let raw = std::fs::read(&manifest_path)?;
        let manifest: TargetManifest = serde_json::from_slice(&raw)
            .map_err(|e| ZulufsError::Codec(format!("decode target manifest: {e}")))?;
        cfg.virtual_slices = manifest.virtual_slices;
        cfg.slabs_per_segment = manifest.slabs_per_segment;
        manifest_workers = Some(manifest.workers);
        manifest_bytes = manifest.total_drive_bytes;
        manifest_rack = manifest.rack_id;
    }
    cfg.workers = workers_override.or(manifest_workers).unwrap_or(4);

    let drive_bytes = match capacity_override.or(manifest_bytes) {
        Some(b) => b,
        None => probe_filesystem_total_bytes(data_dir)?,
    };
    apply_drive_capacity_to_config(&mut cfg, drive_bytes)?;
    cfg.validate()?;

    let rack = rack_override.or(manifest_rack).map(RackId);
    Ok((cfg, rack))
}

/// Opens an existing per-drive `StorageTarget<RocksDbEngine>` at `data_dir`, runs online bitmap
/// verification, and returns full slice/recovery/capacity telemetry using [`IoDriverMode::Auto`].
pub async fn inspect_storage_target(data_dir: &Path) -> Result<StorageInspectReport> {
    inspect_storage_target_with_io_mode(data_dir, IoDriverMode::Auto).await
}

/// Opens an existing per-drive `StorageTarget<RocksDbEngine>` at `data_dir` with an explicit
/// [`IoDriverMode`], runs online bitmap verification, and returns full telemetry.
pub async fn inspect_storage_target_with_io_mode(
    data_dir: &Path,
    io_driver_mode: IoDriverMode,
) -> Result<StorageInspectReport> {
    if !data_dir.exists() {
        return Err(ZulufsError::InvalidArgument(format!(
            "storage data_dir does not exist: {}",
            data_dir.display()
        )));
    }
    let mut cfg = StorageTargetConfig::production(data_dir);
    cfg.io_driver_mode = io_driver_mode;
    let mut manifest_bytes = None;
    let manifest_path = data_dir.join(TARGET_MANIFEST_FILE);
    if manifest_path.exists() {
        let raw = std::fs::read(&manifest_path)?;
        let manifest: TargetManifest = serde_json::from_slice(&raw)
            .map_err(|e| ZulufsError::Codec(format!("decode target manifest: {e}")))?;
        cfg.virtual_slices = manifest.virtual_slices;
        cfg.workers = manifest.workers;
        cfg.slabs_per_segment = manifest.slabs_per_segment;
        manifest_bytes = manifest.total_drive_bytes;
    }
    let drive_bytes = match manifest_bytes {
        Some(b) => b,
        None => probe_filesystem_total_bytes(data_dir)?,
    };
    apply_drive_capacity_to_config(&mut cfg, drive_bytes)?;

    let target = StorageTarget::open_rocksdb(cfg).await?;
    collect_inspect_report(&target).await
}

async fn collect_inspect_report(target: &StorageTarget) -> Result<StorageInspectReport> {
    let cfg = target.config();
    let rec = target.recovery_stats();
    let verify = target.verify_bitmaps_online().await?;

    let mut slices = Vec::with_capacity(usize::from(cfg.virtual_slices));
    for idx in 0..cfg.virtual_slices {
        slices.push(target.slice_stats(SliceId(idx)).await?);
    }

    Ok(StorageInspectReport {
        data_dir: cfg.root_dir.clone(),
        virtual_slices: cfg.virtual_slices,
        workers: cfg.workers,
        slabs_per_segment: cfg.slabs_per_segment,
        total_drive_bytes: cfg.total_drive_bytes,
        xfs_headroom_bytes: cfg.xfs_headroom_bytes(),
        chunk_engine_capacity_bytes: cfg.chunk_engine_capacity_bytes(),
        max_durable_slabs_per_slice: cfg.max_durable_slabs_per_slice(),
        cow_reserve_slabs_per_slice: cfg.cow_reserve_slabs_per_slice(),
        ephemeral_reset_ms: rec.ephemeral_reset_duration.as_secs_f64() * 1000.0,
        seg_meta_recovery_ms: rec.seg_meta_recovery_duration.as_secs_f64() * 1000.0,
        recovered_segments: rec.recovered_segments,
        initial_kv_sequence: rec.initial_kv_sequence,
        bitmap_consistent: verify.is_consistent(),
        bitmap_chunks_checked: verify.chunks_checked,
        bitmap_segments_checked: verify.segments_checked,
        bitmap_mismatches: verify.mismatches,
        io_backend: target.io_backend().as_str().to_owned(),
        total_registered_memlock_bytes: target.total_registered_memlock_bytes(),
        slices,
    })
}

/// Formats [`StorageInspectReport`] as a concise human-readable telemetry table.
pub fn format_storage_inspect_table(r: &StorageInspectReport) -> String {
    let mut out = String::with_capacity(1536);
    let gib = 1024.0 * 1024.0 * 1024.0;
    let _ = writeln!(out, "=== ZuluFS Storage Target Telemetry ===");
    let _ = writeln!(out, "Data Dir             : {}", r.data_dir.display());
    let _ = writeln!(
        out,
        "Topology             : V={} virtual slices -> W={} workers (slabs/seg={})",
        r.virtual_slices, r.workers, r.slabs_per_segment
    );
    let _ = writeln!(
        out,
        "I/O Backend          : {} (registered_memlock={:.1} MiB)",
        r.io_backend,
        r.total_registered_memlock_bytes as f64 / (1024.0 * 1024.0)
    );
    let _ = writeln!(
        out,
        "Capacity             : total={:.1} GiB, xfs_headroom={:.1} GiB, chunk_pool={:.1} GiB",
        r.total_drive_bytes as f64 / gib,
        r.xfs_headroom_bytes as f64 / gib,
        r.chunk_engine_capacity_bytes as f64 / gib
    );
    let _ = writeln!(
        out,
        "Per-Slice Limits     : max_slabs={} ({:.1} GiB), cow_reserve={} slabs",
        r.max_durable_slabs_per_slice,
        (u64::from(r.max_durable_slabs_per_slice) * CHUNK_SIZE_BYTES as u64) as f64 / gib,
        r.cow_reserve_slabs_per_slice
    );
    let _ = writeln!(
        out,
        "Startup Recovery     : ephemeral_reset={:.3} ms, seg_meta_recovery={:.3} ms ({} segs, kv_seq={})",
        r.ephemeral_reset_ms, r.seg_meta_recovery_ms, r.recovered_segments, r.initial_kv_sequence
    );
    let b_status = if r.bitmap_consistent { "PASS" } else { "FAIL" };
    let _ = writeln!(
        out,
        "Online Bitmap Verify : [{}] (chunks={}, segments={}, mismatches={})",
        b_status,
        r.bitmap_chunks_checked,
        r.bitmap_segments_checked,
        r.bitmap_mismatches.len()
    );
    let _ = writeln!(
        out,
        "\n{:<6} {:<7} {:<8} {:<5} {:<8} {:<8} {:<8} {:<6}",
        "Slice", "Worker", "NextSeq", "Segs", "Used2M", "Free64M", "Sparse", "Recl"
    );
    let _ = writeln!(out, "{}", "-".repeat(64));
    for s in &r.slices {
        let _ = writeln!(
            out,
            "{:<6} {:<7} {:<8} {:<5} {:<8} {:<8} {:<8} {:<6}",
            s.slice_id.0,
            s.worker_id,
            s.next_seq,
            s.allocator.created_segments,
            s.allocator.used_2m_units,
            s.allocator.free_contiguous_64m_slabs,
            s.allocator.sparse_evacuation_candidates,
            s.pending_reclaims
        );
    }
    out
}
