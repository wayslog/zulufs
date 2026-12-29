//! Lazy per-slice `16 GiB` segment containers with fixed `16 MiB` out-of-band `4 KiB` `CRC32C`
//! headers, in-RAM CRC mirrors (`1.0x` read I/O), and strict zero-hole-punch invariants.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::RwLock;
use tokio::sync::Mutex as AsyncMutex;
use zulufs_common::{
    CHUNK_SIZE_BYTES, CRC_BLOCK_SIZE_BYTES, DEFAULT_VIRTUAL_SLICES, Result, SUBBLOCK_SIZE_BYTES,
    SliceId, TargetId, ZulufsError, crc32c_block_4k,
};
use zulufs_io::{
    AlignedBufferPool, BufClass, BufferPoolConfig, DirectFile, FixedBufMut, FixedBufSlice,
    HopChannel, IoDriver,
};
use zulufs_kv::RocksDbConfig;

/// Default number of `64 MiB` slabs per `16 GiB` production segment (`256 * 64 MiB = 16 GiB`).
pub const DEFAULT_SLABS_PER_SEGMENT: u32 = 256;
/// Default production segment data payload size (`16 GiB`).
pub const DEFAULT_SEGMENT_DATA_BYTES: u64 =
    DEFAULT_SLABS_PER_SEGMENT as u64 * CHUNK_SIZE_BYTES as u64;
/// Default production segment out-of-band `4 KiB` `CRC32C` header size (`16 MiB`).
pub const DEFAULT_SEGMENT_CRC_HEADER_BYTES: u64 = 16 * 1024 * 1024;
/// Default minimum drive XFS headroom reserved for `RocksDB` WAL/compaction (`8 GiB`).
pub const DEFAULT_XFS_HEADROOM_MIN_BYTES: u64 = 8 * 1024 * 1024 * 1024;
/// Default drive XFS headroom percentage (`5%`).
pub const DEFAULT_XFS_HEADROOM_PCT: f64 = 0.05;
/// Default per-slice internal CoW turnover reserve percentage (`1%`).
pub const DEFAULT_COW_RESERVE_PCT: f64 = 0.01;
/// Default minimum per-slice internal CoW turnover reserve slabs (`16 * 64 MiB = 1 GiB/slice`).
pub const DEFAULT_MIN_COW_RESERVE_SLABS_PER_SLICE: u32 = 16;
/// Default simulated/configured production drive size (`4 TiB`).
pub const DEFAULT_DRIVE_BYTES: u64 = 4 * 1024 * 1024 * 1024 * 1024;
/// Number of `4 KiB` CRC blocks inside one `64 MiB` slab (`64 MiB / 4 KiB = 16,384`).
pub const BLOCKS_4K_PER_SLAB: u32 = (CHUNK_SIZE_BYTES / CRC_BLOCK_SIZE_BYTES) as u32;
/// Number of `4 KiB` CRC entries packed into a single `4 KiB` CRC header sector (`1,024`).
pub const CRCS_PER_HEADER_SECTOR: usize = CRC_BLOCK_SIZE_BYTES / std::mem::size_of::<u32>();

/// Immutable segment file geometry derived from `slabs_per_segment`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentLayout {
    pub slabs_per_segment: u32,
    pub units_2m_per_segment: u32,
    pub subslots_256k_per_segment: u32,
    pub blocks_4k_per_segment: u32,
    pub crc_raw_bytes: u64,
    pub crc_header_bytes: u64,
    pub data_bytes: u64,
    pub total_file_bytes: u64,
}

impl SegmentLayout {
    /// Computes segment geometry for `slabs_per_segment` (`1..=256`).
    ///
    /// For the production default (`256` slabs), `data_bytes == 16 GiB` and
    /// `crc_header_bytes == 16 MiB` (`4 B` per `4 KiB` block, `2 MiB`-aligned).
    pub fn new(slabs_per_segment: u32) -> Result<Self> {
        if slabs_per_segment == 0 || slabs_per_segment > DEFAULT_SLABS_PER_SEGMENT {
            return Err(ZulufsError::InvalidArgument(format!(
                "slabs_per_segment must be in 1..={DEFAULT_SLABS_PER_SEGMENT}, got {slabs_per_segment}"
            )));
        }
        let units_2m_per_segment = slabs_per_segment * 32;
        let subslots_256k_per_segment = units_2m_per_segment * 8;
        let blocks_4k_per_segment = slabs_per_segment * BLOCKS_4K_PER_SLAB;
        let crc_raw_bytes = u64::from(blocks_4k_per_segment) * 4;
        // Align data payload start to 2 MiB (for 256 slabs this is exact 16 MiB).
        let crc_header_bytes = crc_raw_bytes.next_multiple_of(SUBBLOCK_SIZE_BYTES as u64);
        let data_bytes = u64::from(slabs_per_segment) * CHUNK_SIZE_BYTES as u64;
        let total_file_bytes = crc_header_bytes + data_bytes;

        Ok(Self {
            slabs_per_segment,
            units_2m_per_segment,
            subslots_256k_per_segment,
            blocks_4k_per_segment,
            crc_raw_bytes,
            crc_header_bytes,
            data_bytes,
            total_file_bytes,
        })
    }

    /// Production `16 GiB` segment layout (`256 × 64 MiB` slabs + `16 MiB` CRC header).
    pub fn production() -> Self {
        Self::new(DEFAULT_SLABS_PER_SEGMENT).expect("production layout is valid")
    }

    /// Translates a `data_offset` within the segment payload (`0..data_bytes`) to its file offset.
    #[inline]
    pub const fn data_file_offset(&self, data_offset: u64) -> u64 {
        self.crc_header_bytes + data_offset
    }
}

/// Storage I/O driver selection policy for [`crate::StorageTarget::open_rocksdb`] and
/// [`crate::StorageTarget::open_with_kv_configured`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IoDriverMode {
    /// Platform default: Linux per-worker `io_uring` `FixedBuffers` reactors (`1x` `RLIMIT_MEMLOCK`,
    /// fail-fast diagnostics with zero silent degradation) when compiled on Linux with
    /// `--features linux-uring`; portable bounded-thread-pool `pread`/`pwrite` otherwise.
    #[default]
    Auto,
    /// Strictly require Linux per-worker `io_uring` `FixedBuffers` reactors; fail fast with an
    /// actionable `RLIMIT_MEMLOCK` / `CAP_IPC_LOCK` / seccomp / feature diagnostic if unavailable.
    LinuxUring,
    /// Explicitly opt into the portable bounded-thread-pool `pread`/`pwrite` backend.
    Portable,
}

/// Configuration for a per-drive `Storage Target` (`ADR-0002`, `ADR-0010`, `ADR-0011`).
#[derive(Debug, Clone)]
pub struct StorageTargetConfig {
    /// Root directory for this drive's segment folders (`slice_00..15/`) and local KV store.
    pub root_dir: PathBuf,
    /// Stable target identifier.
    pub target_id: TargetId,
    /// Format-time fixed count of virtual allocator slices (`V`, default `16`).
    pub virtual_slices: u8,
    /// Number of runtime worker contexts owning virtual slices `M:1` (resizable across restarts).
    pub workers: usize,
    /// Number of `64 MiB` slabs per durable segment (`256` = `16 GiB` production default).
    pub slabs_per_segment: u32,
    /// Total physical drive capacity in bytes (used for dual-level ENOSPC headroom caps).
    pub total_drive_bytes: u64,
    /// Minimum drive-level XFS headroom reserved for `RocksDB` WAL/compaction (`8 GiB` default).
    pub xfs_headroom_min_bytes: u64,
    /// Percentage drive-level XFS headroom (`0.05` = `5%` default).
    pub xfs_headroom_pct: f64,
    /// Per-slice CoW turnover reserve percentage (`0.01` = `1%` default).
    pub cow_reserve_pct: f64,
    /// Minimum per-slice CoW turnover reserve slabs (`16` = `1 GiB/slice` default; `>= 4` in tests).
    pub min_cow_reserve_slabs_per_slice: u32,
    /// Byte size of each per-slice `4 KiB`-aligned Ephemeral FIFO spill ring segment.
    pub ephemeral_segment_bytes: u64,
    /// Enable `O_DIRECT` (Linux) / `F_NOCACHE` (macOS) on segment files.
    pub direct_io: bool,
    /// Sync `RocksDB` WAL on durable metadata commits.
    pub sync_wal: bool,
    /// Call `DirectFile::sync_data()` after durable data writes before committing metadata.
    pub sync_data_on_write: bool,
    /// I/O driver selection policy (defaults to Linux `io_uring` `FixedBuffers` when enabled).
    pub io_driver_mode: IoDriverMode,
    /// Per-worker Linux `io_uring` submission queue depth (power of two `>= 8`, default `256`).
    pub uring_ring_entries: u32,
    /// Aligned DMA buffer pool configuration.
    pub buffer_pool_config: BufferPoolConfig,
    /// Drive-local `RocksDB` engine configuration.
    pub rocksdb_config: RocksDbConfig,
}

impl StorageTargetConfig {
    /// Production defaults (`V=16`, `256` slabs/`16 GiB` segments, `16 MiB` CRC header,
    /// `max(8 GiB, 5%)` XFS headroom, `max(16 slabs, 1%)` CoW reserve).
    pub fn production(root_dir: impl Into<PathBuf>) -> Self {
        Self {
            root_dir: root_dir.into(),
            target_id: TargetId(1),
            virtual_slices: DEFAULT_VIRTUAL_SLICES,
            workers: 4,
            slabs_per_segment: DEFAULT_SLABS_PER_SEGMENT,
            total_drive_bytes: DEFAULT_DRIVE_BYTES,
            xfs_headroom_min_bytes: DEFAULT_XFS_HEADROOM_MIN_BYTES,
            xfs_headroom_pct: DEFAULT_XFS_HEADROOM_PCT,
            cow_reserve_pct: DEFAULT_COW_RESERVE_PCT,
            min_cow_reserve_slabs_per_slice: DEFAULT_MIN_COW_RESERVE_SLABS_PER_SLICE,
            ephemeral_segment_bytes: 256 * 1024 * 1024,
            direct_io: true,
            sync_wal: true,
            sync_data_on_write: true,
            io_driver_mode: IoDriverMode::Auto,
            uring_ring_entries: 256,
            // P1-3: Production pool allocates `8 x 64 MiB = 512 MiB` (`256` base pages) with a
            // `128 MiB` (`64` pages) `ReadStaging` budget so full `64 MiB` `read_range_pinned`
            // scans stay 100% pinned without detaching to heap `Bytes`.
            buffer_pool_config: BufferPoolConfig {
                super_region_bytes: zulufs_io::DEFAULT_SUPER_REGION_BYTES,
                super_region_count: 8,
                num_cores: BufferPoolConfig::default().num_cores,
                quotas: Some(zulufs_io::ChannelQuotas {
                    client_hop1_pages: 80,
                    chain_hop2_pages: 48,
                    tail_hop3_pages: 48,
                    read_staging_pages: 64,
                    admin_bg_pages: 16,
                }),
            },
            rocksdb_config: RocksDbConfig::default(),
        }
    }

    /// Miniaturized configuration for fast unit tests and local microbenchmarks.
    ///
    /// Preserves exact `256 KiB / 2 MiB / 64 MiB` slot tiers and `4 KiB` `CRC32C` header geometry,
    /// while reducing `slabs_per_segment` and `total_drive_bytes` (with `min_cow_reserve_slabs_per_slice >= 4`)
    /// so tests execute in milliseconds without multi-GiB writes.
    pub fn miniaturized_for_test(root_dir: impl Into<PathBuf>) -> Self {
        let virtual_slices: u8 = DEFAULT_VIRTUAL_SLICES;
        let slabs_per_segment: u32 = 4;
        // 8 slabs (512 MiB) per slice * 16 slices = 8 GiB ChunkEngine pool + 512 MiB XFS headroom.
        let xfs_headroom_min_bytes = 512 * 1024 * 1024u64;
        let chunk_pool_bytes = u64::from(virtual_slices) * 8u64 * CHUNK_SIZE_BYTES as u64;
        let total_drive_bytes = chunk_pool_bytes + xfs_headroom_min_bytes;

        Self {
            root_dir: root_dir.into(),
            target_id: TargetId(1),
            virtual_slices,
            workers: 4,
            slabs_per_segment,
            total_drive_bytes,
            xfs_headroom_min_bytes,
            xfs_headroom_pct: DEFAULT_XFS_HEADROOM_PCT,
            cow_reserve_pct: DEFAULT_COW_RESERVE_PCT,
            min_cow_reserve_slabs_per_slice: 4,
            ephemeral_segment_bytes: 4 * 1024 * 1024,
            direct_io: true,
            sync_wal: false,
            sync_data_on_write: false,
            io_driver_mode: IoDriverMode::Auto,
            uring_ring_entries: 256,
            buffer_pool_config: BufferPoolConfig {
                super_region_bytes: 64 * 1024 * 1024,
                super_region_count: 1,
                num_cores: 4,
                quotas: None,
            },
            rocksdb_config: RocksDbConfig {
                meta_block_cache_bytes: 8 * 1024 * 1024,
                payload_block_cache_bytes: 8 * 1024 * 1024,
                write_buffer_manager_bytes: 16 * 1024 * 1024,
                max_total_wal_size: 32 * 1024 * 1024,
                sst_reader_threads: 2,
                sst_reader_queue_capacity: 128,
                compaction_rate_limit_bytes_per_sec: 0,
                merge_checkpoint_interval: zulufs_kv::DEFAULT_MERGE_CHECKPOINT_INTERVAL,
                ..RocksDbConfig::default()
            },
        }
    }

    /// Validates all configuration invariants.
    pub fn validate(&self) -> Result<()> {
        if self.virtual_slices == 0 {
            return Err(ZulufsError::InvalidArgument(
                "virtual_slices must be >= 1".to_owned(),
            ));
        }
        if self.workers == 0 {
            return Err(ZulufsError::InvalidArgument(
                "workers must be >= 1".to_owned(),
            ));
        }
        if self.uring_ring_entries < 8 || !self.uring_ring_entries.is_power_of_two() {
            return Err(ZulufsError::InvalidArgument(format!(
                "uring_ring_entries ({}) must be a power of two >= 8",
                self.uring_ring_entries
            )));
        }
        let _ = SegmentLayout::new(self.slabs_per_segment)?;
        if self.ephemeral_segment_bytes < CRC_BLOCK_SIZE_BYTES as u64
            || !self
                .ephemeral_segment_bytes
                .is_multiple_of(CRC_BLOCK_SIZE_BYTES as u64)
        {
            return Err(ZulufsError::InvalidArgument(format!(
                "ephemeral_segment_bytes ({}) must be a non-zero multiple of 4 KiB",
                self.ephemeral_segment_bytes
            )));
        }
        if self.xfs_headroom_pct < 0.0 || self.xfs_headroom_pct >= 1.0 {
            return Err(ZulufsError::InvalidArgument(format!(
                "xfs_headroom_pct ({}) must be in [0.0, 1.0)",
                self.xfs_headroom_pct
            )));
        }
        if self.cow_reserve_pct < 0.0 || self.cow_reserve_pct >= 1.0 {
            return Err(ZulufsError::InvalidArgument(format!(
                "cow_reserve_pct ({}) must be in [0.0, 1.0)",
                self.cow_reserve_pct
            )));
        }
        if self.max_durable_slabs_per_slice() == 0 {
            return Err(ZulufsError::InvalidArgument(
                "effective durable slabs per slice is 0 after XFS headroom; increase total_drive_bytes"
                    .to_owned(),
            ));
        }
        Ok(())
    }

    /// Returns the derived [`SegmentLayout`].
    pub fn segment_layout(&self) -> Result<SegmentLayout> {
        SegmentLayout::new(self.slabs_per_segment)
    }

    /// Drive-level XFS headroom reserved exclusively for `RocksDB` WAL / compaction / `tiny_kv`.
    ///
    /// Enforces `max(xfs_headroom_min_bytes, ceil(total_drive_bytes * xfs_headroom_pct))`.
    pub fn xfs_headroom_bytes(&self) -> u64 {
        let pct_bytes = (self.total_drive_bytes as f64 * self.xfs_headroom_pct).ceil() as u64;
        self.xfs_headroom_min_bytes.max(pct_bytes)
    }

    /// Maximum aggregate capacity available to `ChunkEngine` durable segments (`<= 95%` of drive).
    pub fn chunk_engine_capacity_bytes(&self) -> u64 {
        self.total_drive_bytes
            .saturating_sub(self.xfs_headroom_bytes())
    }

    /// Maximum number of durable `64 MiB` slabs each virtual slice is permitted to allocate.
    pub fn max_durable_slabs_per_slice(&self) -> u32 {
        let slice_bytes =
            self.chunk_engine_capacity_bytes() / u64::from(self.virtual_slices.max(1));
        (slice_bytes / CHUNK_SIZE_BYTES as u64).min(u64::from(u32::MAX)) as u32
    }

    /// Number of `64 MiB` slabs held per virtual slice exclusively for `AllocIntent::CowTurnover`.
    ///
    /// Enforces `max(min_cow_reserve_slabs_per_slice, ceil(max_durable_slabs_per_slice * cow_reserve_pct))`.
    pub fn cow_reserve_slabs_per_slice(&self) -> u32 {
        let max_slabs = self.max_durable_slabs_per_slice();
        let pct_slabs = (f64::from(max_slabs) * self.cow_reserve_pct).ceil() as u32;
        self.min_cow_reserve_slabs_per_slice
            .max(pct_slabs)
            .min(max_slabs)
    }

    /// Maximum user-allocatable new-chunk bytes across all virtual slices (excluding XFS headroom
    /// and CoW turnover reserve slabs, in the exact accounting domain of `lock_free_available_bytes`).
    pub fn user_allocatable_capacity_bytes(&self) -> u64 {
        let alloc_slabs = self
            .max_durable_slabs_per_slice()
            .saturating_sub(self.cow_reserve_slabs_per_slice());
        u64::from(self.virtual_slices.max(1))
            .saturating_mul(u64::from(alloc_slabs))
            .saturating_mul(CHUNK_SIZE_BYTES as u64)
    }

    /// Path of durable segment file `slice_{slice_id:02}/seg_{segment_id:05}.dat`.
    pub fn durable_segment_path(&self, slice_id: SliceId, segment_id: u16) -> PathBuf {
        self.root_dir
            .join(format!("slice_{:02}", slice_id.0))
            .join(format!("seg_{segment_id:05}.dat"))
    }

    /// Path of ephemeral FIFO spill ring file `slice_{slice_id:02}/ephem_{segment_id:05}.dat`.
    pub fn ephemeral_segment_path(&self, slice_id: SliceId, segment_id: u16) -> PathBuf {
        self.root_dir
            .join(format!("slice_{:02}", slice_id.0))
            .join(format!("ephem_{segment_id:05}.dat"))
    }

    /// Path of the drive-local `RocksDB` directory (`root_dir/kv`).
    pub fn kv_dir(&self) -> PathBuf {
        self.root_dir.join("kv")
    }
}

/// Runtime I/O counters for a [`SegmentFile`] (verifying `1.0x` read I/O with `0` CRC disk reads).
#[derive(Debug, Default)]
pub struct SegmentIoCounters {
    pub data_reads: AtomicU64,
    pub data_writes: AtomicU64,
    pub crc_header_reads: AtomicU64,
    pub crc_header_writes: AtomicU64,
}

/// Number of striped async locks serializing overlapping `4 KiB` CRC header sector flushes
/// across parallel disjoint `2 MiB` sub-block writes (`CRCS_PER_HEADER_SECTOR = 1024`).
const CRC_HEADER_LOCK_STRIPES: usize = 64;

/// Open durable segment container holding its `DirectFile` handle and in-RAM `4 KiB` `CRC32C` mirror.
///
/// Steady-state `4 KiB`..`2 MiB` reads issue a single `1.0x` `DirectFile::read_fixed` I/O (`0` extra
/// disk reads for CRC) and verify every `4 KiB` block against `crc_mirror`. Active segments NEVER
/// invoke hole-punching.
pub struct SegmentFile {
    slice_id: SliceId,
    segment_id: u16,
    layout: SegmentLayout,
    file: DirectFile,
    crc_mirror: RwLock<Vec<u32>>,
    header_sector_locks: Vec<Arc<AsyncMutex<()>>>,
    counters: Arc<SegmentIoCounters>,
}

impl SegmentFile {
    /// Lazily creates or reopens `slice_{slice_id:02}/seg_{segment_id:05}.dat`.
    ///
    /// If the segment already exists on disk, hydrates the in-RAM `CRC32C` mirror from file
    /// offset `0..layout.crc_raw_bytes` once at open time.
    pub async fn open_or_create(
        driver: &IoDriver,
        pool: &AlignedBufferPool,
        path: &Path,
        slice_id: SliceId,
        segment_id: u16,
        layout: SegmentLayout,
        direct_io: bool,
    ) -> Result<Self> {
        Self::open_or_create_with_hop(
            driver,
            pool,
            HopChannel::AdminBg,
            path,
            slice_id,
            segment_id,
            layout,
            direct_io,
        )
        .await
    }

    /// Lazily creates or reopens `slice_{slice_id:02}/seg_{segment_id:05}.dat`, attributing any
    /// CRC header hydration fallback allocation to `hop` if `HopChannel::AdminBg` is saturated.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_or_create_with_hop(
        driver: &IoDriver,
        pool: &AlignedBufferPool,
        hop: HopChannel,
        path: &Path,
        slice_id: SliceId,
        segment_id: u16,
        layout: SegmentLayout,
        direct_io: bool,
    ) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let existed = path.exists() && path.metadata().map(|m| m.len() > 0).unwrap_or(false);
        let file = driver.open_segment(path, layout.total_file_bytes, direct_io)?;
        let mut crc_mirror = vec![0u32; layout.blocks_4k_per_segment as usize];

        if existed {
            Self::load_crc_header_into(&file, pool, hop, &mut crc_mirror, layout.crc_raw_bytes)
                .await?;
        }

        let header_sector_locks = (0..CRC_HEADER_LOCK_STRIPES)
            .map(|_| Arc::new(AsyncMutex::new(())))
            .collect();

        Ok(Self {
            slice_id,
            segment_id,
            layout,
            file,
            crc_mirror: RwLock::new(crc_mirror),
            header_sector_locks,
            counters: Arc::new(SegmentIoCounters::default()),
        })
    }

    async fn load_crc_header_into(
        file: &DirectFile,
        pool: &AlignedBufferPool,
        hop: HopChannel,
        crc_mirror: &mut [u32],
        crc_raw_bytes: u64,
    ) -> Result<()> {
        let mut offset = 0u64;
        let step_cap = (crc_raw_bytes as usize)
            .next_multiple_of(CRC_BLOCK_SIZE_BYTES)
            .clamp(CRC_BLOCK_SIZE_BYTES, BufClass::Size2M.bytes());
        // Prefer `AdminBg` so lazy segment opens do not consume foreground quota when idle, but
        // fall back to the caller's `hop` on `BufferPoolExhausted` so background `AdminBg`
        // pressure (or `admin_bg_pages == 0` configs) can never starve foreground opens.
        let mut buf = match pool.alloc_for_len(HopChannel::AdminBg, step_cap) {
            Ok(b) => b,
            Err(ZulufsError::BufferPoolExhausted { .. }) if hop != HopChannel::AdminBg => {
                pool.alloc_for_len(hop, step_cap)?
            }
            Err(err) => return Err(err),
        };
        while offset < crc_raw_bytes {
            let chunk_len = ((crc_raw_bytes - offset) as usize).min(buf.capacity());
            let aligned_len = chunk_len.next_multiple_of(CRC_BLOCK_SIZE_BYTES);
            let (returned, read_res) = file.read_fixed(offset, buf, aligned_len).await;
            buf = returned;
            let n = read_res?;
            let valid_bytes = n.min(chunk_len);
            let start_idx = (offset / 4) as usize;
            for (i, word) in buf[..valid_bytes].as_chunks::<4>().0.iter().enumerate() {
                crc_mirror[start_idx + i] = u32::from_le_bytes(*word);
            }
            offset += chunk_len as u64;
        }
        Ok(())
    }

    /// Returns this segment's [`SliceId`].
    #[inline]
    pub const fn slice_id(&self) -> SliceId {
        self.slice_id
    }

    /// Returns this segment's numeric ID.
    #[inline]
    pub const fn segment_id(&self) -> u16 {
        self.segment_id
    }

    /// Returns the immutable [`SegmentLayout`].
    #[inline]
    pub const fn layout(&self) -> SegmentLayout {
        self.layout
    }

    /// Returns shared I/O counters for this segment.
    #[inline]
    pub fn counters(&self) -> &Arc<SegmentIoCounters> {
        &self.counters
    }

    /// Reads a `4 KiB`-aligned data region directly into owned `buf` in a **single `1.0x` disk
    /// read** (`0` extra CRC disk reads), verifies every `4 KiB` block against the in-RAM CRC
    /// mirror, and returns the populated `FixedBufMut`.
    pub async fn read_blocks_verified(
        &self,
        data_offset: u64,
        buf: FixedBufMut,
        len: usize,
    ) -> Result<FixedBufMut> {
        if len == 0 {
            return Ok(buf);
        }
        self.validate_aligned_data_range(data_offset, len)?;

        let file_off = self.layout.data_file_offset(data_offset);
        let (buf, read_res) = self.file.read_fixed(file_off, buf, len).await;
        let n = read_res?;
        self.counters.data_reads.fetch_add(1, Ordering::Relaxed);
        if n < len {
            return Err(ZulufsError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!("short segment read at offset {file_off}: expected {len} B, got {n} B"),
            )));
        }

        let first_block = (data_offset / CRC_BLOCK_SIZE_BYTES as u64) as usize;
        let block_count = len / CRC_BLOCK_SIZE_BYTES;
        let mirror = self.crc_mirror.read();
        for idx in 0..block_count {
            let block = &buf[idx * CRC_BLOCK_SIZE_BYTES..(idx + 1) * CRC_BLOCK_SIZE_BYTES];
            let actual = crc32c_block_4k(block);
            let expected = mirror[first_block + idx];
            if actual != expected {
                return Err(ZulufsError::ChecksumMismatch {
                    expected,
                    actual,
                    block_index: (first_block + idx) as u32,
                });
            }
        }
        Ok(buf)
    }

    /// Writes a `4 KiB`-aligned data slice to disk, updates the in-RAM `CRC32C` mirror, and
    /// flushes the enclosing `4 KiB`-aligned CRC header sector(s) to disk.
    ///
    /// Callers MUST zero-pad any sub-`4 KiB` write tail in RAM before computing `block_crcs`
    /// and freezing `data_slice`.
    pub async fn write_blocks_with_crcs(
        &self,
        pool: &AlignedBufferPool,
        channel: HopChannel,
        data_offset: u64,
        data_slice: FixedBufSlice,
        block_crcs: &[u32],
        sync_data: bool,
    ) -> Result<()> {
        let len = data_slice.len();
        if len == 0 {
            return Ok(());
        }
        self.validate_aligned_data_range(data_offset, len)?;
        let expected_blocks = len / CRC_BLOCK_SIZE_BYTES;
        if block_crcs.len() != expected_blocks {
            return Err(ZulufsError::InvalidArgument(format!(
                "block_crcs len {} does not match {} 4 KiB blocks",
                block_crcs.len(),
                expected_blocks
            )));
        }

        // 1. Write payload data blocks, then immediately release `data_slice` back to the pool
        //    before allocating the 4 KiB CRC header buffer (halves peak per-channel page usage).
        let file_off = self.layout.data_file_offset(data_offset);
        self.file.write_fixed(file_off, &data_slice, len).await?;
        drop(data_slice);
        self.counters.data_writes.fetch_add(1, Ordering::Relaxed);

        // 2. Serialize overlapping `4 KiB` CRC header sector flushes across adjacent `2 MiB`
        //    sub-blocks (`CRCS_PER_HEADER_SECTOR = 1024`) using striped async mutexes acquired in
        //    strictly ascending stripe order so parallel data writes NEVER clobber each other's CRCs.
        let first_block = (data_offset / CRC_BLOCK_SIZE_BYTES as u64) as usize;
        let last_block_excl = first_block + expected_blocks;
        let first_sector = first_block / CRCS_PER_HEADER_SECTOR;
        let last_sector_excl = last_block_excl.div_ceil(CRCS_PER_HEADER_SECTOR);
        let sector_count = last_sector_excl - first_sector;
        let header_write_len = sector_count * CRC_BLOCK_SIZE_BYTES;
        let header_file_off = (first_sector * CRC_BLOCK_SIZE_BYTES) as u64;

        let mut stripe_indices: Vec<usize> = (first_sector..last_sector_excl)
            .map(|s| s % self.header_sector_locks.len())
            .collect();
        stripe_indices.sort_unstable();
        stripe_indices.dedup();
        let mut sector_guards = Vec::with_capacity(stripe_indices.len());
        for idx in stripe_indices {
            sector_guards.push(self.header_sector_locks[idx].lock().await);
        }

        let mut crc_buf = alloc_crc_header_buf(pool, channel, header_write_len).await?;
        {
            let mut mirror = self.crc_mirror.write();
            mirror[first_block..last_block_excl].copy_from_slice(block_crcs);

            let start_crc_idx = first_sector * CRCS_PER_HEADER_SECTOR;
            let end_crc_idx = (last_sector_excl * CRCS_PER_HEADER_SECTOR).min(mirror.len());
            crc_buf[..header_write_len].fill(0);
            for (i, &crc) in mirror[start_crc_idx..end_crc_idx].iter().enumerate() {
                let off = i * 4;
                crc_buf[off..off + 4].copy_from_slice(&crc.to_le_bytes());
            }
        }

        let crc_slice = crc_buf.freeze_len(header_write_len)?;
        self.file
            .write_fixed(header_file_off, &crc_slice, header_write_len)
            .await?;
        drop(sector_guards);
        self.counters
            .crc_header_writes
            .fetch_add(1, Ordering::Relaxed);

        if sync_data {
            self.file.sync_data().await?;
        }
        Ok(())
    }

    fn validate_aligned_data_range(&self, data_offset: u64, len: usize) -> Result<()> {
        if !data_offset.is_multiple_of(CRC_BLOCK_SIZE_BYTES as u64) {
            return Err(ZulufsError::InvalidArgument(format!(
                "segment data_offset {data_offset} is not 4 KiB-aligned"
            )));
        }
        if !len.is_multiple_of(CRC_BLOCK_SIZE_BYTES) {
            return Err(ZulufsError::InvalidArgument(format!(
                "segment I/O len {len} is not 4 KiB-aligned"
            )));
        }
        let end = data_offset.checked_add(len as u64).ok_or_else(|| {
            ZulufsError::InvalidArgument("segment data range overflow".to_owned())
        })?;
        if end > self.layout.data_bytes {
            return Err(ZulufsError::InvalidArgument(format!(
                "segment range {data_offset}..{end} exceeds segment data_bytes {}",
                self.layout.data_bytes
            )));
        }
        Ok(())
    }
}

impl std::fmt::Debug for SegmentFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SegmentFile")
            .field("slice_id", &self.slice_id)
            .field("segment_id", &self.segment_id)
            .field("layout", &self.layout)
            .field("path", &self.file.path())
            .finish()
    }
}

/// Allocates a tiny `4 KiB`/`8 KiB` CRC header buffer for `write_blocks_with_crcs`.
///
/// Prefers `channel` directly; if `channel` is 100% saturated by caller-held zero-copy `2 MiB`
/// `FixedBufSlice`s (e.g., `AdminBg` with `quota == 1` or `N == quota` concurrent `2 MiB` writes
/// on `ClientHop1`/`ChainHop2`), falls back non-blockingly to `AdminBg`/`ReadStaging` (NEVER
/// encroaching on `ChainHop2`/`TailHop3` reserves per `ADR-0003`) before waiting with backpressure.
async fn alloc_crc_header_buf(
    pool: &AlignedBufferPool,
    channel: HopChannel,
    len: usize,
) -> Result<FixedBufMut> {
    let class = BufClass::for_len(len)?;
    match pool.alloc(channel, class) {
        Ok(buf) => return Ok(buf),
        Err(ZulufsError::BufferPoolExhausted { .. }) => {}
        Err(other) => return Err(other),
    }
    // Brief yield on the primary channel before borrowing a tiny CRC header slot.
    tokio::task::yield_now().await;
    if let Ok(buf) = pool.alloc(channel, class) {
        return Ok(buf);
    }
    if channel != HopChannel::AdminBg
        && let Ok(buf) = pool.alloc(HopChannel::AdminBg, class)
    {
        return Ok(buf);
    }
    if channel != HopChannel::ReadStaging
        && let Ok(buf) = pool.alloc(HopChannel::ReadStaging, class)
    {
        return Ok(buf);
    }
    alloc_with_backpressure(pool, channel, class).await
}

/// Allocates a `class` buffer from `channel`, retrying briefly on transient `BufferPoolExhausted`
/// bursts up to `500 ms` so concurrent `2 MiB` pipelines drain smoothly without false failures.
pub(crate) async fn alloc_with_backpressure(
    pool: &AlignedBufferPool,
    channel: HopChannel,
    class: BufClass,
) -> Result<FixedBufMut> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(500);
    let mut yields = 0u32;
    loop {
        match pool.alloc(channel, class) {
            Ok(buf) => return Ok(buf),
            Err(err @ ZulufsError::BufferPoolExhausted { .. }) => {
                if std::time::Instant::now() >= deadline {
                    return Err(err);
                }
                if yields < 4 {
                    yields += 1;
                    tokio::task::yield_now().await;
                } else {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
            }
            Err(other) => return Err(other),
        }
    }
}
