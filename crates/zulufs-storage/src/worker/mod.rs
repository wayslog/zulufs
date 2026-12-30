//! Per-drive `StorageTarget` mapping `V=16` virtual allocator slices `M:1` onto `W` core-pinned
//! single-threaded worker threads (each owning its `LocalSet`, `!Send` `SliceState`, partitioned
//! `AlignedBufferPool` Super-Regions, and per-worker Linux `io_uring` `FixedBuffers` ring) with
//! `< 2 ms` `O(1)` ephemeral reset, `< 15 ms` `SliceSegMeta` recovery, online bitmap verification,
//! progressive zero-warming, and Layer-4 sparse-slab evacuation.

mod local_mutex;
pub mod slice_ops;
pub mod slice_read;
pub mod slice_state;
pub mod slice_write;
pub mod types;
mod worker_pool;

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use parking_lot::Mutex as SyncMutex;
use tokio::sync::Mutex as AsyncMutex;
use zulufs_common::{
    ChainId, ChunkId, ChunkVersion, LocalChunkMeta, Result, SliceId, SlotTier, ZulufsError,
};
use zulufs_io::{
    AlignedBufferPool, BASE_PAGE_BYTES, HopChannel, IoDriver, current_worker_id, pinned_core_id,
};
use zulufs_kv::{KvEngine, RocksDbEngine, SliceSegMeta, SliceSegMetaDelta};

use crate::engine::meta_store::{ChainLogSeqTracker, ChunkMetaStore, EphemeralKey};
use crate::engine::segment::{IoDriverMode, StorageTargetConfig};
use crate::engine::slot_allocator::{
    EphemeralFifoRing, EphemeralLargeSlotAllocator, SUBSLOTS_256K_PER_UNIT, SliceAllocator,
};
use crate::engine::tiny_kv_store::TinyKvStore;
use crate::engine::zero_warmer::{ProgressiveZeroWarmer, ZeroWarmStepReport};
use crate::worker::slice_state::{
    LocalSlice, PendingReclaim, SliceEpochTable, SliceHandle, SliceState, TargetCounters,
    TargetShared, carrier_unit_2m_of_256k,
};
use crate::worker::worker_pool::{SliceWorkerPool, WorkerDriverPlan, WorkerLocalContext};

pub use types::*;

/// Per-drive `Storage Target` owning one drive-local `KvEngine` (`chunk_meta`, `tiny_kv`,
/// `ephemeral_meta` CFs) and `V` (`default 16`) virtual allocator slices claimed exclusively (`M:1`)
/// by `W` core-pinned single-threaded slice workers (`ADR-0002`, `ADR-0005`, `ADR-0010`, `ADR-0011`).
pub struct StorageTarget<K: KvEngine = RocksDbEngine> {
    /// Dropped FIRST so all `W` pinned worker threads drain in-flight tasks & CQEs, unregister
    /// `io_uring` `FixedBuffers`, and exit BEFORE `shared` drops `AlignedBufferPool` & `KvEngine`.
    workers: SliceWorkerPool<K>,
    slice_handles: Vec<Arc<SliceHandle>>,
    shared: Arc<TargetShared<K>>,
    recovery_stats: RecoveryStats,
}

impl StorageTarget<RocksDbEngine> {
    /// Opens a production per-drive `StorageTarget` backed by `RocksDbEngine` at `config.kv_dir()`.
    ///
    /// On Linux builds with `--features linux-uring`, defaults (`IoDriverMode::Auto` /
    /// `IoDriverMode::LinuxUring`) to `W` per-worker `io_uring` `FixedBuffers` reactors with
    /// `1x` partitioned `RLIMIT_MEMLOCK`, failing fast with an actionable `RLIMIT_MEMLOCK` /
    /// `CAP_IPC_LOCK` / seccomp diagnostic unless `IoDriverMode::Portable` is explicitly requested.
    pub async fn open_rocksdb(mut config: StorageTargetConfig) -> Result<Self> {
        config.validate()?;
        ensure_default_pool_pages_for_workers(&mut config);
        // Fail fast on explicit `IoDriverMode::LinuxUring` before touching RocksDB on unsupported
        // platforms or non-`linux-uring` builds.
        validate_io_driver_mode_support(&config)?;
        std::fs::create_dir_all(&config.root_dir)?;
        let kv = Arc::new(RocksDbEngine::open(
            config.kv_dir(),
            config.rocksdb_config.clone(),
        )?);
        Self::open_with_kv_configured(config, kv).await
    }
}

/// Minimum `2 MiB` base pages per worker partition when using auto-derived `ChannelQuotas`
/// (`buffer_pool_config.quotas.is_none()`).
///
/// Ensures every worker partition has `part_pages >= 6` (`>= 5` required for per-partition
/// [`zulufs_io::ChannelQuotas::default_for_pages`] with `client_hop1_pages >= 2`) so CRAQ
/// `HopChannel` isolation remains active across arbitrary `--workers` (`W = 8 / 16 / 32+`).
const MIN_DEFAULT_POOL_PAGES_PER_WORKER: usize = 6;

fn ensure_default_pool_pages_for_workers(config: &mut StorageTargetConfig) {
    // Respect explicit custom-quota configurations (e.g. tight `RLIMIT_MEMLOCK` test setups),
    // and leave structurally invalid pool configs untouched so `BufferPoolConfig::validate`
    // reports the proper `InvalidArgument` error.
    let bp = &config.buffer_pool_config;
    if bp.quotas.is_some()
        || bp.super_region_count == 0
        || bp.super_region_bytes < BASE_PAGE_BYTES
        || !bp.super_region_bytes.is_multiple_of(BASE_PAGE_BYTES)
    {
        return;
    }
    let pages_per_region = bp.super_region_bytes / BASE_PAGE_BYTES;
    let workers = config.workers.max(1);
    let current_regions = bp.super_region_count;
    let min_pages_per_worker = if workers == 1 {
        current_regions.saturating_mul(pages_per_region)
    } else if current_regions >= workers {
        (current_regions / workers).saturating_mul(pages_per_region)
    } else {
        current_regions.saturating_mul(pages_per_region) / workers
    };
    if min_pages_per_worker >= MIN_DEFAULT_POOL_PAGES_PER_WORKER {
        return;
    }
    let regions_for_total = workers
        .saturating_mul(MIN_DEFAULT_POOL_PAGES_PER_WORKER)
        .div_ceil(pages_per_region)
        .max(1);
    let target_regions = if workers > 1 && regions_for_total >= workers {
        // When `super_region_count >= workers`, `new_partitioned` assigns whole regions per
        // worker, so each worker requires `ceil(MIN / pages_per_region)` whole regions.
        workers.saturating_mul(MIN_DEFAULT_POOL_PAGES_PER_WORKER.div_ceil(pages_per_region))
    } else {
        regions_for_total
    };
    if config.buffer_pool_config.super_region_count < target_regions {
        config.buffer_pool_config.super_region_count = target_regions;
    }
}

#[cfg(not(all(target_os = "linux", feature = "linux-uring")))]
fn config_total_pool_bytes(config: &StorageTargetConfig) -> usize {
    config
        .buffer_pool_config
        .super_region_bytes
        .saturating_mul(config.buffer_pool_config.super_region_count)
}

fn config_total_pool_pages(config: &StorageTargetConfig) -> usize {
    (config.buffer_pool_config.super_region_bytes / BASE_PAGE_BYTES)
        .saturating_mul(config.buffer_pool_config.super_region_count)
}

fn validate_io_driver_mode_support(config: &StorageTargetConfig) -> Result<()> {
    if config.io_driver_mode != IoDriverMode::LinuxUring {
        return Ok(());
    }
    #[cfg(all(target_os = "linux", feature = "linux-uring"))]
    {
        let _ = config;
        Ok(())
    }
    #[cfg(all(target_os = "linux", not(feature = "linux-uring")))]
    {
        Err(zulufs_io::diagnose_uring_error(
            zulufs_io::UringSetupStage::FeatureDisabled,
            None,
            "zulufs-storage compiled without `linux-uring` Cargo feature",
            config_total_pool_bytes(config),
            config.workers,
        ))
    }
    #[cfg(not(target_os = "linux"))]
    {
        Err(zulufs_io::diagnose_uring_error(
            zulufs_io::UringSetupStage::UnsupportedPlatform,
            None,
            std::env::consts::OS,
            config_total_pool_bytes(config),
            config.workers,
        ))
    }
}

fn should_use_linux_uring(mode: IoDriverMode) -> bool {
    match mode {
        IoDriverMode::Portable => false,
        IoDriverMode::LinuxUring => true,
        IoDriverMode::Auto => cfg!(all(target_os = "linux", feature = "linux-uring")),
    }
}

impl<K: KvEngine> StorageTarget<K> {
    /// Opens a `StorageTarget` over an arbitrary [`KvEngine`] (`RocksDbEngine` or `MemoryEngine`),
    /// provisioning `W` per-worker `io_uring` `FixedBuffers` reactors or portable I/O according to
    /// `config.io_driver_mode`.
    pub async fn open_with_kv_configured(
        mut config: StorageTargetConfig,
        kv: Arc<K>,
    ) -> Result<Self> {
        config.validate()?;
        ensure_default_pool_pages_for_workers(&mut config);
        validate_io_driver_mode_support(&config)?;

        if should_use_linux_uring(config.io_driver_mode) {
            #[cfg(all(target_os = "linux", feature = "linux-uring"))]
            {
                let pool =
                    AlignedBufferPool::new_partitioned(config.buffer_pool_config, config.workers)?;
                let plan = WorkerDriverPlan::LinuxUring {
                    ring_entries: config.uring_ring_entries,
                    total_memlock_bytes: pool.total_bytes(),
                    workers: config.workers,
                };
                return Self::open_internal(config, kv, pool, plan).await;
            }
            #[cfg(not(all(target_os = "linux", feature = "linux-uring")))]
            {
                // Unreachable because `validate_io_driver_mode_support` already returned Err.
                return Err(zulufs_io::diagnose_uring_error(
                    zulufs_io::UringSetupStage::FeatureDisabled,
                    None,
                    "linux-uring backend unavailable",
                    config_total_pool_bytes(&config),
                    config.workers,
                ));
            }
        }

        let pool = if config_total_pool_pages(&config) >= config.workers {
            AlignedBufferPool::new_partitioned(config.buffer_pool_config, config.workers)?
        } else {
            AlignedBufferPool::new(config.buffer_pool_config)?
        };
        let driver = IoDriver::with_default_portable()?;
        Self::open_internal(config, kv, pool, WorkerDriverPlan::Shared(driver)).await
    }

    /// Opens a `StorageTarget` over an arbitrary [`KvEngine`] (`RocksDbEngine` or `MemoryEngine`)
    /// and an explicit [`IoDriver`], booting `W` core-pinned single-threaded slice workers owning
    /// their `M:1` virtual slices exclusively.
    pub async fn open_with_kv(
        mut config: StorageTargetConfig,
        kv: Arc<K>,
        driver: IoDriver,
    ) -> Result<Self> {
        config.validate()?;
        let pool = match driver.registered_pool() {
            Some(registered) => registered.clone(),
            None => {
                ensure_default_pool_pages_for_workers(&mut config);
                if config_total_pool_pages(&config) >= config.workers {
                    AlignedBufferPool::new_partitioned(config.buffer_pool_config, config.workers)?
                } else {
                    AlignedBufferPool::new(config.buffer_pool_config)?
                }
            }
        };
        Self::open_internal(config, kv, pool, WorkerDriverPlan::Shared(driver)).await
    }

    async fn open_internal(
        config: StorageTargetConfig,
        kv: Arc<K>,
        pool: AlignedBufferPool,
        driver_plan: WorkerDriverPlan,
    ) -> Result<Self> {
        std::fs::create_dir_all(&config.root_dir)?;
        let layout = config.segment_layout()?;
        let (meta_store, cfs) = ChunkMetaStore::initialize(&*kv).await?;
        let tiny_kv = TinyKvStore::new(cfs.tiny_kv);

        // 1. `< 2 ms` O(1) ephemeral_meta CF reset on startup (ADR-0005).
        let t_ephem = Instant::now();
        meta_store.reset_ephemeral_cf(&*kv).await?;
        let ephemeral_reset_duration = t_ephem.elapsed();

        // 2. `< 15 ms` SliceSegMeta recovery via bounded `scan_prefix(chunk_meta, b"seg_meta/")`.
        let t_recover = Instant::now();
        let all_seg_metas = meta_store.recover_all_seg_metas(&*kv).await?;
        let seg_meta_recovery_duration = t_recover.elapsed();
        let recovered_segments = all_seg_metas.len();

        let mut segs_by_slice: Vec<BTreeMap<u16, SliceSegMeta>> =
            vec![BTreeMap::new(); usize::from(config.virtual_slices)];
        for ((slice_id, seg_id), meta) in all_seg_metas {
            if let Some(bucket) = segs_by_slice.get_mut(usize::from(slice_id.0)) {
                bucket.insert(seg_id, meta);
            }
        }

        let initial_kv_sequence = kv.latest_sequence_number();
        let max_slabs = config.max_durable_slabs_per_slice();
        let cow_reserve = config.cow_reserve_slabs_per_slice();

        let mut slice_handles = Vec::with_capacity(usize::from(config.virtual_slices));
        let mut slices_by_worker: Vec<Vec<(Arc<SliceHandle>, SliceState)>> =
            (0..config.workers).map(|_| Vec::new()).collect();

        for (idx, recovered) in segs_by_slice.into_iter().enumerate() {
            let slice_id = SliceId(idx as u8);
            let worker_id = idx % config.workers;
            let persisted_seq = meta_store.load_slice_seq_watermark(&*kv, slice_id).await?;
            // Seed monotonic SliceSeq strictly above both `kv.latest_sequence_number()` and persisted watermark.
            let next_seq = persisted_seq.max(initial_kv_sequence).saturating_add(1);

            let allocator = SliceAllocator::recover_from_seg_metas(
                slice_id,
                layout,
                max_slabs,
                cow_reserve,
                recovered,
            )?;
            let ephemeral_ring = EphemeralFifoRing::new(slice_id, config.ephemeral_segment_bytes);
            let ephemeral_large_alloc = EphemeralLargeSlotAllocator::new(
                slice_id,
                config.ephemeral_segment_bytes.max(16 * 1024 * 1024),
            );

            let initial_free_2m = allocator.stats().available_new_chunk_2m_units;
            let slice_state = SliceState {
                slice_id,
                next_seq,
                allocator,
                segments: BTreeMap::new(),
                ephemeral_ring,
                ephemeral_file: None,
                ephemeral_large_alloc,
                ephemeral_large_files: BTreeMap::new(),
                pending_reclaims: HashMap::new(),
                unit_owner_2m: HashMap::new(),
                unit_owner_256k: HashMap::new(),
                owners_hydrated: recovered_segments == 0,
            };

            let handle = Arc::new(SliceHandle {
                slice_id,
                worker_id,
                sync_state: Arc::new(SyncMutex::new(SliceEpochTable::default())),
                cached_avail_new_2m: AtomicU32::new(initial_free_2m),
            });
            slice_handles.push(Arc::clone(&handle));
            slices_by_worker[worker_id].push((handle, slice_state));
        }

        let zero_warmer = ProgressiveZeroWarmer::new(
            zulufs_common::SUBBLOCK_SIZE_BYTES,
            config.sync_data_on_write,
        );

        let num_workers = config.workers;
        let worker_tickets = (0..num_workers).map(|_| AtomicU64::new(0)).collect();
        let shared = Arc::new(TargetShared {
            config,
            layout,
            kv,
            pool,
            meta_store,
            tiny_kv,
            clog_tracker: Arc::new(ChainLogSeqTracker::new()),
            worker_tickets,
            scrub_lock: AsyncMutex::new(()),
            scrub_reaped: SyncMutex::new(None),
            counters: TargetCounters::default(),
        });

        let workers = SliceWorkerPool::start(
            num_workers,
            Arc::clone(&shared),
            driver_plan,
            zero_warmer,
            slices_by_worker,
        )
        .await?;

        Ok(Self {
            workers,
            slice_handles,
            shared,
            recovery_stats: RecoveryStats {
                ephemeral_reset_duration,
                seg_meta_recovery_duration,
                recovered_segments,
                initial_kv_sequence,
            },
        })
    }

    /// Returns the deterministic virtual [`SliceId`] owning `chunk_id`.
    #[inline]
    pub fn slice_for_chunk(&self, chunk_id: ChunkId) -> SliceId {
        chunk_id.virtual_slice(self.shared.config.virtual_slices)
    }

    /// Returns the deterministic virtual [`SliceId`] owning ephemeral `key`.
    #[inline]
    pub fn slice_for_ephemeral(&self, key: &EphemeralKey) -> SliceId {
        key.virtual_slice(self.shared.config.virtual_slices)
    }

    /// Returns the runtime worker index (`0..workers`) exclusively owning `slice_id` (`M:1`).
    #[inline]
    pub fn worker_for_slice(&self, slice_id: SliceId) -> usize {
        self.slice_handles[usize::from(slice_id.0)].worker_id
    }

    /// Returns the active I/O backend (`LinuxUringFixedBuffers` or `Portable`).
    #[inline]
    pub fn io_backend(&self) -> ActiveIoBackend {
        self.workers.io_backend()
    }

    /// Returns per-worker runtime telemetry (`worker_id`, `pinned_core_id`, `owned_slices`,
    /// `registered_memlock_bytes`, `registered_iovec_count`).
    pub fn worker_infos(&self) -> Vec<WorkerRuntimeInfo> {
        self.workers.worker_infos()
    }

    /// Returns total `RLIMIT_MEMLOCK` bytes registered across all `W` worker `io_uring` rings
    /// (`1x` `pool.total_bytes()` when `LinuxUringFixedBuffers` is active; `0` under `Portable`).
    #[inline]
    pub fn total_registered_memlock_bytes(&self) -> usize {
        self.workers.total_registered_memlock_bytes()
    }

    /// Probes the dedicated OS worker thread executing `slice_id` (`M:1` thread ownership check).
    pub async fn probe_slice_worker_ownership(
        &self,
        slice_id: SliceId,
    ) -> Result<SliceWorkerOwnership> {
        self.dispatch_slice(slice_id, move |ctx, _slice| async move {
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            std::thread::current().id().hash(&mut hasher);
            Ok(SliceWorkerOwnership {
                slice_id,
                worker_id: ctx.worker_id,
                thread_worker_id: current_worker_id(),
                pinned_core_id: pinned_core_id().or(ctx.pinned_core_id),
                thread_id_hash: hasher.finish(),
                io_backend: ctx.io_backend,
            })
        })
        .await
    }

    #[inline]
    fn worker_id_for_slice_checked(&self, slice_id: SliceId) -> Result<usize> {
        self.slice_handles
            .get(usize::from(slice_id.0))
            .map(|h| h.worker_id)
            .ok_or_else(|| {
                ZulufsError::InvalidArgument(format!("slice_id {:?} out of range", slice_id))
            })
    }

    async fn dispatch_slice<R, F, Fut>(&self, slice_id: SliceId, f: F) -> Result<R>
    where
        R: Send + 'static,
        F: FnOnce(Rc<WorkerLocalContext<K>>, Rc<LocalSlice>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<R>> + 'static,
    {
        let worker_id = self.worker_id_for_slice_checked(slice_id)?;
        self.workers
            .dispatch(worker_id, move |ctx| async move {
                let slice = Rc::clone(ctx.slice(slice_id)?);
                f(ctx, slice).await
            })
            .await
    }

    pub(crate) fn attach_local_storage_hook(
        &self,
        hook: Arc<crate::engine::meta_store::LocalStorageHook>,
    ) {
        self.shared.meta_store.attach_local_hook(hook);
    }

    #[inline]
    pub(crate) fn inspect_local_io_error(&self, err: &ZulufsError) {
        self.shared.meta_store.inspect_local_error(err);
    }

    #[inline]
    pub(crate) fn record_local_fg_io_us(&self, elapsed_us: u64) {
        self.shared.meta_store.record_fg_elapsed_us(elapsed_us);
    }

    async fn observe_local_op<T, F>(&self, record_fg_latency: bool, fut: F) -> Result<T>
    where
        F: std::future::Future<Output = Result<T>>,
    {
        let started = record_fg_latency.then(Instant::now);
        let res = fut.await;
        if let Some(t0) = started {
            self.record_local_fg_io_us(t0.elapsed().as_micros() as u64);
        }
        if let Err(ref err) = res {
            self.inspect_local_io_error(err);
        }
        res
    }

    /// Performs a durable write (supporting write-once `v==1` `TinyKV`, `v>=2` promotion to
    /// `256 KiB` / `2 MiB` / `64 MiB`, `O(1)` `64M -> 32x2M` demotion, and `Shadow Slot` CoW).
    pub async fn write_durable(&self, req: DurableWriteReq) -> Result<DurableWriteResp> {
        self.write_durable_pinned(req, None).await
    }

    /// Zero-copy variant reusing an already-pinned [`zulufs_io::FixedBufSlice`] directly for
    /// `O_DIRECT` / `io_uring` NVMe writes when aligned, eliminating redundant `2 MiB` copies and
    /// halving per-`HopChannel` page pressure (`ADR-0015`).
    pub(crate) async fn write_durable_pinned(
        &self,
        req: DurableWriteReq,
        pinned_data: Option<zulufs_io::FixedBufSlice>,
    ) -> Result<DurableWriteResp> {
        let fg = req.hop_channel != HopChannel::AdminBg;
        let slice_id = self.slice_for_chunk(req.chunk_id);
        let (resp, _prev, _bytes, _pinned) = self
            .observe_local_op(
                fg,
                self.dispatch_slice(slice_id, move |ctx, slice| async move {
                    slice_write::write_durable_inner(
                        &ctx.env,
                        &slice,
                        req,
                        None,
                        pinned_data,
                        false,
                    )
                    .await
                }),
            )
            .await?;
        Ok(resp)
    }

    /// Variant of [`Self::write_durable_pinned`] returning `(resp, detached_or_view_bytes,
    /// optional_still_pinned_slice)` so forwarding hops (`Mid`) transfer ownership without
    /// retaining a duplicate `FixedBufSlice` reference during shadow allocation/hydration.
    pub(crate) async fn write_durable_pinned_returning(
        &self,
        req: DurableWriteReq,
        pinned_data: Option<zulufs_io::FixedBufSlice>,
    ) -> Result<(
        DurableWriteResp,
        bytes::Bytes,
        Option<zulufs_io::FixedBufSlice>,
    )> {
        let fg = req.hop_channel != HopChannel::AdminBg;
        let slice_id = self.slice_for_chunk(req.chunk_id);
        let (resp, _prev, ret_bytes, ret_pinned) = self
            .observe_local_op(
                fg,
                self.dispatch_slice(slice_id, move |ctx, slice| async move {
                    slice_write::write_durable_inner(&ctx.env, &slice, req, None, pinned_data, true)
                        .await
                }),
            )
            .await?;
        Ok((resp, ret_bytes, ret_pinned))
    }

    /// Performs a `Head` durable write where `(assigned_version, prev_version)` is stamped
    /// strictly AFTER slot allocation and NVMe I/O succeed (`0` version holes on local ENOSPC/EIO).
    pub(crate) async fn write_durable_with_head_stamper(
        &self,
        req: DurableWriteReq,
        stamper: Arc<slice_write::HeadVersionStamper>,
        pinned_data: Option<zulufs_io::FixedBufSlice>,
        retain_pinned_for_caller: bool,
    ) -> Result<(
        DurableWriteResp,
        ChunkVersion,
        bytes::Bytes,
        Option<zulufs_io::FixedBufSlice>,
    )> {
        let fg = req.hop_channel != HopChannel::AdminBg;
        let slice_id = self.slice_for_chunk(req.chunk_id);
        self.observe_local_op(
            fg,
            self.dispatch_slice(slice_id, move |ctx, slice| async move {
                slice_write::write_durable_inner(
                    &ctx.env,
                    &slice,
                    req,
                    Some(stamper.as_ref()),
                    pinned_data,
                    retain_pinned_for_caller,
                )
                .await
            }),
        )
        .await
    }

    /// Unconditionally replaces `(chain_id, chunk_id)` with an authoritative full-chunk snapshot
    /// from `Tail` (handling `0 B` empty chunks and shrinks `< old_len` cleanly without keeping
    /// stale tail bytes, `P0-8`).
    #[allow(clippy::too_many_arguments)]
    pub async fn install_full_chunk_snapshot_scoped(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        committed_version: ChunkVersion,
        truncate_seq: u32,
        bytes: &[u8],
        hop: HopChannel,
    ) -> Result<LocalChunkMeta> {
        let slice_id = self.slice_for_chunk(chunk_id);
        let owned = Bytes::copy_from_slice(bytes);
        self.observe_local_op(
            false,
            self.dispatch_slice(slice_id, move |ctx, slice| async move {
                slice_ops::install_full_chunk_snapshot(
                    &ctx.env,
                    &slice,
                    chain_id,
                    chunk_id,
                    committed_version,
                    truncate_seq,
                    &owned,
                    hop,
                )
                .await
            }),
        )
        .await
    }

    /// Commits a previously staged `Dirty(version)` write to `Clean(version)` on default `ChainId(0)`.
    pub async fn commit_clean_chunk(
        &self,
        chunk_id: ChunkId,
        version: ChunkVersion,
    ) -> Result<LocalChunkMeta> {
        self.commit_clean_up_to_scoped(ChainId(0), chunk_id, version, HopChannel::ClientHop1)
            .await
    }

    /// Commits all locally persisted `dsh/` shadows `<= target_version` strictly in ascending
    /// `prev_version == effective_committed_version` prefix order on `(chain_id, chunk_id)`.
    pub async fn commit_clean_up_to_scoped(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        target_version: ChunkVersion,
        hop: HopChannel,
    ) -> Result<LocalChunkMeta> {
        let fg = hop != HopChannel::AdminBg;
        let slice_id = self.slice_for_chunk(chunk_id);
        self.observe_local_op(
            fg,
            self.dispatch_slice(slice_id, move |ctx, slice| async move {
                slice_write::commit_clean_up_to(
                    &ctx.env,
                    &slice,
                    chain_id,
                    chunk_id,
                    target_version,
                    hop,
                )
                .await
            }),
        )
        .await
    }

    /// Stages a chain-replicated `DirtyOpKind::Truncate` shadow on `(chain_id, chunk_id)`.
    #[allow(clippy::too_many_arguments)]
    pub async fn stage_dirty_truncate_scoped(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        assigned_version: ChunkVersion,
        prev_version: ChunkVersion,
        new_len: u32,
        truncate_seq: u32,
        min_valid_truncate_seq: u32,
    ) -> Result<()> {
        let slice_id = self.slice_for_chunk(chunk_id);
        self.observe_local_op(
            true,
            self.dispatch_slice(slice_id, move |ctx, slice| async move {
                slice_write::stage_dirty_truncate(
                    &ctx.env,
                    &slice,
                    chain_id,
                    chunk_id,
                    assigned_version,
                    prev_version,
                    new_len,
                    truncate_seq,
                    min_valid_truncate_seq,
                )
                .await
            }),
        )
        .await
    }

    /// Stages a chain-replicated `DirtyOpKind::Delete` shadow on `(chain_id, chunk_id)`.
    pub async fn stage_dirty_delete_scoped(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        assigned_version: ChunkVersion,
        prev_version: ChunkVersion,
        cutoff_truncate_seq: Option<u32>,
    ) -> Result<()> {
        let slice_id = self.slice_for_chunk(chunk_id);
        self.observe_local_op(
            true,
            self.dispatch_slice(slice_id, move |ctx, slice| async move {
                slice_write::stage_dirty_delete(
                    &ctx.env,
                    &slice,
                    chain_id,
                    chunk_id,
                    assigned_version,
                    prev_version,
                    cutoff_truncate_seq,
                )
                .await
            }),
        )
        .await
    }

    /// Rolls back all `dsh/` shadows strictly `> committed_ceiling` on `(chain_id, chunk_id)`.
    pub async fn rollback_dirty_above_scoped(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        committed_ceiling: ChunkVersion,
    ) -> Result<usize> {
        let slice_id = self.slice_for_chunk(chunk_id);
        let (dropped, _) = self
            .observe_local_op(
                false,
                self.dispatch_slice(slice_id, move |ctx, slice| async move {
                    slice_write::rollback_dirty_above(
                        &ctx.env,
                        &slice,
                        chain_id,
                        chunk_id,
                        committed_ceiling,
                        false,
                    )
                    .await
                }),
            )
            .await?;
        Ok(dropped)
    }

    /// Atomically reads authoritative `local_committed` under `slice.state.lock()`, rolls back
    /// all `dsh/` shadows strictly `> local_committed.max(min_ceiling)`, and returns
    /// `(dropped_count, local_committed)` (`R6 P0-2`).
    pub async fn rollback_uncommitted_above_local_scoped(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        min_ceiling: ChunkVersion,
    ) -> Result<(usize, ChunkVersion)> {
        let slice_id = self.slice_for_chunk(chunk_id);
        self.observe_local_op(
            false,
            self.dispatch_slice(slice_id, move |ctx, slice| async move {
                slice_write::rollback_dirty_above(
                    &ctx.env,
                    &slice,
                    chain_id,
                    chunk_id,
                    min_ceiling,
                    true,
                )
                .await
            }),
        )
        .await
    }

    /// Rolls back a single specific uncommitted `dsh/` version on `(chain_id, chunk_id)` without
    /// touching concurrent sibling sub-block shadows (`B-P0-2`).
    pub async fn rollback_specific_dirty_version_scoped(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        target_version: ChunkVersion,
    ) -> Result<bool> {
        let slice_id = self.slice_for_chunk(chunk_id);
        self.observe_local_op(
            false,
            self.dispatch_slice(slice_id, move |ctx, slice| async move {
                slice_write::rollback_specific_dirty_version(
                    &ctx.env,
                    &slice,
                    chain_id,
                    chunk_id,
                    target_version,
                )
                .await
            }),
        )
        .await
    }

    /// Repairs silent bit-rot in place on `(chain_id, chunk_id)` preserving `committed_version` & `TinyKV v=1`.
    pub async fn repair_chunk_in_place_scoped(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        expected_version: ChunkVersion,
        verified_bytes: &[u8],
    ) -> Result<bool> {
        let slice_id = self.slice_for_chunk(chunk_id);
        let owned = Bytes::copy_from_slice(verified_bytes);
        self.observe_local_op(
            false,
            self.dispatch_slice(slice_id, move |ctx, slice| async move {
                slice_write::repair_chunk_in_place(
                    &ctx.env,
                    &slice,
                    chain_id,
                    chunk_id,
                    expected_version,
                    &owned,
                )
                .await
            }),
        )
        .await
    }

    /// Returns the shared pre-registered [`AlignedBufferPool`] owned by this `StorageTarget`.
    #[inline]
    pub fn pool(&self) -> &AlignedBufferPool {
        &self.shared.pool
    }

    /// Returns the partition-scoped [`AlignedBufferPool`] handle matching the pinned worker owning
    /// `slice_id` (ensuring buffers allocated for direct segment I/O such as
    /// [`Self::open_segment_for_scrub`] belong to that worker's registered `io_uring` partition).
    pub fn pool_for_slice(&self, slice_id: SliceId) -> Result<AlignedBufferPool> {
        let worker_id = self.worker_id_for_slice_checked(slice_id)?;
        if self.shared.pool.partition_count() == self.shared.config.workers
            && self.shared.pool.partition_count() > 1
            && self.shared.pool.bound_partition().is_none()
        {
            self.shared.pool.partition_handle(worker_id)
        } else {
            Ok(self.shared.pool.clone())
        }
    }

    /// Returns the shared [`ChainLogSeqTracker`] for range-scan-free `ChainMutationLog` queries.
    #[inline]
    pub fn clog_tracker(&self) -> &Arc<ChainLogSeqTracker> {
        &self.shared.clog_tracker
    }

    /// Snapshots per-worker monotonic progress counters for stall detection (`audit.md` Defect 6).
    pub fn worker_progress_tickets(&self) -> Vec<u64> {
        self.shared.snapshot_worker_tickets()
    }

    /// Lock-free `O(V)` approximation of available durable bytes across all virtual slices (`P1-1`).
    pub fn lock_free_available_bytes(&self) -> u64 {
        let mut avail_2m: u64 = 0;
        for slice in &self.slice_handles {
            avail_2m = avail_2m
                .saturating_add(u64::from(slice.cached_avail_new_2m.load(Ordering::Relaxed)));
        }
        avail_2m.saturating_mul(zulufs_common::SUBBLOCK_SIZE_BYTES as u64)
    }

    /// Probes worker liveness CONCURRENTLY across all `W` pinned workers and all `V` slices
    /// (`<= 100 ms` total wall time, `P1-1`). Advances `worker_tickets[w]` ONLY when worker `w`'s
    /// reactor loop AND **every** slice owned by worker `w` respond within `100 ms`.
    pub async fn probe_workers_liveness(&self) -> Vec<u64> {
        let num_workers = self.workers.len();
        let mut join_set = tokio::task::JoinSet::new();

        for wid in 0..num_workers {
            let (probe_tx, probe_rx) = tokio::sync::oneshot::channel::<bool>();
            let enqueued = self.workers.send_job(wid, move |ctx| async move {
                let mut local_probes = Vec::with_capacity(ctx.owned_slice_ids.len());
                for sid in &ctx.owned_slice_ids {
                    if let Some(slice) = ctx.slices.get(sid) {
                        let s = Rc::clone(slice);
                        local_probes.push(tokio::task::spawn_local(async move {
                            tokio::time::timeout(Duration::from_millis(100), s.state.lock())
                                .await
                                .is_ok()
                        }));
                    }
                }
                let mut all_ok = true;
                for handle in local_probes {
                    if !matches!(handle.await, Ok(true)) {
                        all_ok = false;
                    }
                }
                let _ = probe_tx.send(all_ok);
            });

            if enqueued.is_ok() {
                join_set.spawn(async move {
                    match tokio::time::timeout(Duration::from_millis(100), probe_rx).await {
                        Ok(Ok(all_ok)) => (wid, all_ok),
                        _ => (wid, false),
                    }
                });
            }
        }

        while let Some(res) = join_set.join_next().await {
            if let Ok((wid, true)) = res {
                self.shared.tick_worker(wid);
            }
        }
        self.shared.snapshot_worker_tickets()
    }

    /// Acquires the target-wide scrub serialization lock (`P1-5`).
    pub(crate) async fn acquire_scrub_lock(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.shared.scrub_lock.lock().await
    }

    /// Reads `[req.offset, req.offset + req.len)` from committed `Clean(v)` data of `req.chunk_id`
    /// on default `ChainId(0)`.
    pub async fn read_range(&self, req: ReadRangeReq) -> Result<ReadRangeResp> {
        self.read_range_scoped(ChainId(0), req, 0).await
    }

    /// Reads `[req.offset, req.offset + req.len)` on default `ChainId(0)` with truncate fence.
    pub async fn read_range_fenced(
        &self,
        req: ReadRangeReq,
        min_valid_truncate_seq: u32,
    ) -> Result<ReadRangeResp> {
        self.read_range_scoped(ChainId(0), req, min_valid_truncate_seq)
            .await
    }

    /// Chain-scoped verified read returning pinned [`zulufs_io::FixedBufSlice`] segments with
    /// zero intermediate heap copies (`ADR-0015`).
    pub async fn read_range_pinned_scoped(
        &self,
        chain_id: ChainId,
        req: ReadRangeReq,
        min_valid_truncate_seq: u32,
    ) -> Result<PinnedReadResp> {
        self.read_range_pinned_with_hop_scoped(
            chain_id,
            req,
            min_valid_truncate_seq,
            HopChannel::ReadStaging,
        )
        .await
    }

    /// Chain-scoped zero-copy read using an explicit [`HopChannel`] (`ReadStaging` or `AdminBg`).
    pub async fn read_range_pinned_with_hop_scoped(
        &self,
        chain_id: ChainId,
        req: ReadRangeReq,
        min_valid_truncate_seq: u32,
        hop: HopChannel,
    ) -> Result<PinnedReadResp> {
        let fg = hop != HopChannel::AdminBg;
        let slice_id = self.slice_for_chunk(req.chunk_id);
        self.observe_local_op(
            fg,
            self.dispatch_slice(slice_id, move |ctx, slice| async move {
                slice_read::read_range_pinned(
                    &ctx.env,
                    &slice,
                    chain_id,
                    req,
                    min_valid_truncate_seq,
                    hop,
                )
                .await
            }),
        )
        .await
    }

    /// Chain-scoped verified read of `[req.offset, req.offset + req.len)` on `(chain_id, req.chunk_id)`.
    pub async fn read_range_scoped(
        &self,
        chain_id: ChainId,
        req: ReadRangeReq,
        min_valid_truncate_seq: u32,
    ) -> Result<ReadRangeResp> {
        self.read_range_with_hop_scoped(
            chain_id,
            req,
            min_valid_truncate_seq,
            HopChannel::ReadStaging,
        )
        .await
    }

    /// Chain-scoped verified read using an explicit [`HopChannel`] (e.g. `AdminBg` for `BackgroundScrubber`).
    pub async fn read_range_with_hop_scoped(
        &self,
        chain_id: ChainId,
        req: ReadRangeReq,
        min_valid_truncate_seq: u32,
        hop: HopChannel,
    ) -> Result<ReadRangeResp> {
        let fg = hop != HopChannel::AdminBg;
        let slice_id = self.slice_for_chunk(req.chunk_id);
        self.observe_local_op(
            fg,
            self.dispatch_slice(slice_id, move |ctx, slice| async move {
                slice_read::read_range(&ctx.env, &slice, chain_id, req, min_valid_truncate_seq, hop)
                    .await
            }),
        )
        .await
    }

    /// Deletes a durable chunk on default `ChainId(0)`.
    pub async fn delete_chunk(&self, chunk_id: ChunkId) -> Result<bool> {
        self.delete_chunk_if_seq_lt_scoped(ChainId(0), chunk_id, None)
            .await
    }

    /// Atomically deletes `chunk_id` on default `ChainId(0)` if `meta.truncate_seq < cutoff`.
    pub async fn delete_chunk_if_seq_lt(
        &self,
        chunk_id: ChunkId,
        cutoff_truncate_seq: Option<u32>,
    ) -> Result<bool> {
        self.delete_chunk_if_seq_lt_scoped(ChainId(0), chunk_id, cutoff_truncate_seq)
            .await
    }

    /// Chain-scoped conditional/unconditional chunk deletion.
    pub async fn delete_chunk_if_seq_lt_scoped(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        cutoff_truncate_seq: Option<u32>,
    ) -> Result<bool> {
        self.delete_chunk_if_seq_lt_inner_scoped(chain_id, chunk_id, cutoff_truncate_seq, true)
            .await
    }

    /// Background (`AdminBg`) chain-scoped chunk deletion (excludes bulk `4a`/`PurgeRetiredChain`
    /// reclamation from foreground `Perseus` latency samples while still latching local fatal I/O).
    pub(crate) async fn delete_chunk_if_seq_lt_bg_scoped(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        cutoff_truncate_seq: Option<u32>,
    ) -> Result<bool> {
        self.delete_chunk_if_seq_lt_inner_scoped(chain_id, chunk_id, cutoff_truncate_seq, false)
            .await
    }

    async fn delete_chunk_if_seq_lt_inner_scoped(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        cutoff_truncate_seq: Option<u32>,
        record_fg_latency: bool,
    ) -> Result<bool> {
        let slice_id = self.slice_for_chunk(chunk_id);
        self.observe_local_op(
            record_fg_latency,
            self.dispatch_slice(slice_id, move |ctx, slice| async move {
                slice_ops::delete_chunk_if_seq_lt(
                    &ctx.env,
                    &slice,
                    chain_id,
                    chunk_id,
                    cutoff_truncate_seq,
                )
                .await
            }),
        )
        .await
    }

    /// Marks `chunk_id` on default `ChainId(0)` with `CHUNK_STATE_REDIRECTED_TOMBSTONE`.
    pub async fn tombstone_redirected_chunk(
        &self,
        chunk_id: ChunkId,
        new_chain_id: ChainId,
        freeze_only: bool,
    ) -> Result<()> {
        self.tombstone_redirected_chunk_scoped(ChainId(0), chunk_id, new_chain_id, freeze_only)
            .await
    }

    /// Chain-scoped `CHUNK_STATE_REDIRECTED_TOMBSTONE` / `CHUNK_STATE_WRITE_FROZEN`.
    pub async fn tombstone_redirected_chunk_scoped(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        new_chain_id: ChainId,
        freeze_only: bool,
    ) -> Result<()> {
        self.tombstone_redirected_chunk_inner_scoped(
            chain_id,
            chunk_id,
            new_chain_id,
            freeze_only,
            true,
        )
        .await
    }

    pub(crate) async fn tombstone_redirected_chunk_bg_scoped(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        new_chain_id: ChainId,
        freeze_only: bool,
    ) -> Result<()> {
        self.tombstone_redirected_chunk_inner_scoped(
            chain_id,
            chunk_id,
            new_chain_id,
            freeze_only,
            false,
        )
        .await
    }

    async fn tombstone_redirected_chunk_inner_scoped(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        new_chain_id: ChainId,
        freeze_only: bool,
        record_fg_latency: bool,
    ) -> Result<()> {
        let slice_id = self.slice_for_chunk(chunk_id);
        self.observe_local_op(
            record_fg_latency,
            self.dispatch_slice(slice_id, move |ctx, slice| async move {
                slice_ops::tombstone_redirected_chunk(
                    &ctx.env,
                    &slice,
                    chain_id,
                    chunk_id,
                    new_chain_id,
                    freeze_only,
                )
                .await
            }),
        )
        .await
    }

    /// Shrinks a durable chunk on default `ChainId(0)`.
    pub async fn truncate_chunk(&self, req: TruncateChunkReq) -> Result<TruncateChunkResp> {
        self.truncate_chunk_scoped(ChainId(0), req).await
    }

    /// Chain-scoped chunk shrink via single-`4 KiB`-sector CoW zeroing (no hole punching).
    pub async fn truncate_chunk_scoped(
        &self,
        chain_id: ChainId,
        req: TruncateChunkReq,
    ) -> Result<TruncateChunkResp> {
        let slice_id = self.slice_for_chunk(req.chunk_id);
        self.observe_local_op(
            true,
            self.dispatch_slice(slice_id, move |ctx, slice| async move {
                slice_ops::truncate_chunk(&ctx.env, &slice, chain_id, req).await
            }),
        )
        .await
    }

    /// Writes an `Ephemeral1NoFsync` block into the `4 KiB`-aligned FIFO spill ring (`xxh3_64`).
    pub async fn write_ephemeral(&self, req: EphemeralWriteReq) -> Result<EphemeralWriteResp> {
        let slice_id = self.slice_for_ephemeral(&req.key);
        self.observe_local_op(
            true,
            self.dispatch_slice(slice_id, move |ctx, slice| async move {
                slice_read::write_ephemeral(&ctx.env, &slice, req).await
            }),
        )
        .await
    }

    /// Reads an `Ephemeral1NoFsync` block with whole-block `xxh3_64` anti-`NaN` verification.
    pub async fn read_ephemeral(&self, req: EphemeralReadReq) -> Result<EphemeralReadOutcome> {
        let slice_id = self.slice_for_ephemeral(&req.key);
        self.observe_local_op(
            true,
            self.dispatch_slice(slice_id, move |ctx, slice| async move {
                slice_read::read_ephemeral(&ctx.env, &slice, req).await
            }),
        )
        .await
    }

    /// Zero-copy pinned variant of [`Self::read_ephemeral`] keeping `< 2 MiB` `Fifo4K` hits
    /// directly in `AlignedBufferPool` (`FixedBufSlice`) for zero-copy RDMA (`P1-2`).
    pub async fn read_ephemeral_pinned(
        &self,
        req: EphemeralReadReq,
    ) -> Result<PinnedEphemeralReadOutcome> {
        let slice_id = self.slice_for_ephemeral(&req.key);
        self.dispatch_slice(slice_id, move |ctx, slice| async move {
            slice_read::read_ephemeral_pinned(&ctx.env, &slice, req).await
        })
        .await
    }

    /// Deletes an `Ephemeral1NoFsync` block (`Fifo4K` or `Slot2M64M`), freeing RAM bitmaps.
    pub async fn delete_ephemeral(&self, key: EphemeralKey) -> Result<bool> {
        let slice_id = self.slice_for_ephemeral(&key);
        self.observe_local_op(
            true,
            self.dispatch_slice(slice_id, move |ctx, slice| async move {
                slice_read::delete_ephemeral(&ctx.env, &slice, key).await
            }),
        )
        .await
    }

    /// Deletes an `Ephemeral1NoFsync` block only if it is already expired at monotonic `now_ms`.
    pub async fn delete_ephemeral_if_expired(
        &self,
        key: EphemeralKey,
        now_ms: u64,
    ) -> Result<bool> {
        let slice_id = self.slice_for_ephemeral(&key);
        self.dispatch_slice(slice_id, move |ctx, slice| async move {
            slice_read::delete_ephemeral_if_expired(&ctx.env, &slice, key, now_ms).await
        })
        .await
    }

    /// Acquires an epoch-verified [`ChunkDmaReadLease`] on default `ChainId(0)`.
    pub async fn acquire_dma_read_lease(
        &self,
        chunk_id: ChunkId,
    ) -> Result<(LocalChunkMeta, ChunkDmaReadLease)> {
        self.acquire_dma_read_lease_scoped(ChainId(0), chunk_id)
            .await
    }

    /// Chain-scoped epoch-verified [`ChunkDmaReadLease`].
    pub async fn acquire_dma_read_lease_scoped(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
    ) -> Result<(LocalChunkMeta, ChunkDmaReadLease)> {
        let slice_id = self.slice_for_chunk(chunk_id);
        self.observe_local_op(
            true,
            self.dispatch_slice(slice_id, move |ctx, slice| async move {
                slice_read::acquire_epoch_verified_meta_and_pin(
                    &ctx.env, &slice, chain_id, chunk_id,
                )
                .await
            }),
        )
        .await
    }

    /// Enables active-scrub reclaim tracking (`BackgroundScrubber` `R3 P2-1`).
    pub(crate) fn begin_scrub_reap_tracking(&self) {
        *self.shared.scrub_reaped.lock() = Some(Vec::new());
    }

    /// Stops active-scrub reclaim tracking and returns all slots reaped during the snapshot window.
    pub(crate) fn end_scrub_reap_tracking(&self) -> Vec<(SliceId, PendingReclaim)> {
        self.shared.scrub_reaped.lock().take().unwrap_or_default()
    }

    /// Snapshots all currently pending un-reaped slot reclaims across every slice.
    pub(crate) async fn snapshot_all_pending_reclaims(&self) -> Vec<(SliceId, PendingReclaim)> {
        let mut out = Vec::new();
        for wid in 0..self.workers.len() {
            if let Ok(items) = self
                .workers
                .dispatch(wid, |ctx| async move {
                    let mut local_out = Vec::new();
                    for sid in &ctx.owned_slice_ids {
                        if let Some(slice) = ctx.slices.get(sid) {
                            let st = slice.state.lock().await;
                            for list in st.pending_reclaims.values() {
                                for item in list {
                                    local_out.push((*sid, item.clone()));
                                }
                            }
                        }
                    }
                    Ok(local_out)
                })
                .await
            {
                out.extend(items);
            }
        }
        out
    }

    /// Allocates a monotonic `SliceSeq` on the slice owning `chunk_id` (used by `ChunkHeadCoordinator`).
    pub async fn allocate_slice_seq_for_chunk(&self, chunk_id: ChunkId) -> Result<u64> {
        let slice_id = self.slice_for_chunk(chunk_id);
        self.dispatch_slice(slice_id, |_ctx, slice| async move {
            let mut st = slice.state.lock().await;
            let seq = st.next_seq;
            st.next_seq = seq.saturating_add(1);
            Ok(seq)
        })
        .await
    }

    /// Returns a cloned handle to an open durable `SegmentFile` (used by `BackgroundScrubber`).
    pub async fn open_segment_for_scrub(
        &self,
        slice_id: SliceId,
        segment_id: u16,
    ) -> Result<Arc<crate::engine::segment::SegmentFile>> {
        self.observe_local_op(
            false,
            self.dispatch_slice(slice_id, move |ctx, slice| async move {
                let mut st = slice.state.lock().await;
                ctx.env
                    .get_or_open_segment(&mut st, segment_id, HopChannel::AdminBg)
                    .await
            }),
        )
        .await
    }

    /// Drains all deferred slot / `TinyKV` reclaims across all slices whose `active_dma_pins == 0`.
    pub async fn reap_all_unpinned_reclaims(&self) -> Result<usize> {
        self.observe_local_op(false, async {
            let mut total = 0usize;
            for wid in 0..self.workers.len() {
                total += self
                    .workers
                    .dispatch(wid, |ctx| async move {
                        let mut local_total = 0usize;
                        for sid in &ctx.owned_slice_ids {
                            if let Some(slice) = ctx.slices.get(sid) {
                                let mut st = slice.state.lock().await;
                                local_total +=
                                    ctx.env.reap_unpinned_in_slice(slice, &mut st).await?;
                            }
                        }
                        Ok(local_total)
                    })
                    .await?;
            }
            Ok(total)
        })
        .await
    }

    /// Drives one idle progressive physical zero-warming step on `slice_id` up to `budget_bytes`.
    pub async fn drive_zero_warm_step(
        &self,
        slice_id: SliceId,
        budget_bytes: u64,
    ) -> Result<ZeroWarmStepReport> {
        self.observe_local_op(
            false,
            self.dispatch_slice(slice_id, move |ctx, slice| async move {
                let mut st = slice.state.lock().await;
                let seg_ids: Vec<u16> = st.allocator.segments().keys().copied().collect();
                let mut remaining = budget_bytes;
                let mut report = ZeroWarmStepReport::default();

                for seg_id in seg_ids {
                    if remaining == 0 {
                        break;
                    }
                    let seg = ctx
                        .env
                        .get_or_open_segment(&mut st, seg_id, HopChannel::AdminBg)
                        .await?;
                    let warmed = ctx
                        .zero_warmer
                        .warm_segment_step(
                            &*ctx.env.kv,
                            &ctx.env.meta_store,
                            &ctx.env.pool,
                            &mut st.allocator,
                            &seg,
                            remaining,
                            ctx.env.config.sync_wal,
                        )
                        .await?;
                    if warmed > 0 {
                        report.bytes_warmed += warmed;
                        report.segments_advanced += 1;
                        remaining = remaining.saturating_sub(warmed);
                    }
                }
                Ok(report)
            }),
        )
        .await
    }

    /// Runs Layer-4 `popcount <= 3` sparse-slab idle evacuation across all slices up to `max_slabs`.
    pub async fn evacuate_sparse_slabs_step(&self, max_slabs: usize) -> Result<EvacuationReport> {
        self.observe_local_op(false, async {
            let mut total = EvacuationReport::default();
            let mut remaining = max_slabs;
            for handle in &self.slice_handles {
                if remaining == 0 {
                    break;
                }
                let slice_id = handle.slice_id;
                let r = self
                    .dispatch_slice(slice_id, move |ctx, slice| async move {
                        slice_ops::evacuate_sparse_slabs_in_slice(&ctx.env, &slice, remaining).await
                    })
                    .await?;
                total.slabs_reclaimed += r.slabs_reclaimed;
                total.units_relocated += r.units_relocated;
                total.slabs_skipped_pinned += r.slabs_skipped_pinned;
                remaining = remaining.saturating_sub(r.slabs_reclaimed);
            }
            Ok(total)
        })
        .await
    }

    /// Online bitmap verification cross-checking every slice's recovered `SliceSegMeta` bitmaps
    /// against all persisted `LocalChunkMeta` + `DirtyShadowRecord` records (and pending reclaims).
    pub async fn verify_bitmaps_online(&self) -> Result<BitmapVerifyReport> {
        self.observe_local_op(false, async {
            let all_chunks = self
                .shared
                .meta_store
                .scan_all_chunk_metas(&*self.shared.kv)
                .await?;
            let all_dsh = self
                .shared
                .meta_store
                .scan_all_dirty_shadows(&*self.shared.kv)
                .await?;

            let mut expected: BTreeMap<(SliceId, u16), SliceSegMeta> = BTreeMap::new();
            for (_scoped, meta) in &all_chunks {
                let sid = SliceId(meta.slice_id);
                apply_chunk_bits(&mut expected, sid, meta)?;
            }
            for dsh in &all_dsh {
                let sid = SliceId(dsh.slice_id);
                apply_slot_bits(
                    &mut expected,
                    sid,
                    dsh.tier,
                    dsh.single_slot_addr,
                    &dsh.extent_runs,
                )?;
            }

            // Snapshot pending reclaims and in-memory allocator bitmaps from each owning pinned worker.
            let mut actual_segments: Vec<(SliceId, u16, SliceSegMeta)> = Vec::new();
            for wid in 0..self.workers.len() {
                let (worker_reclaims, worker_segs) = self
                    .workers
                    .dispatch(wid, |ctx| async move {
                        let mut reclaims = Vec::new();
                        let mut segs = Vec::new();
                        for sid in &ctx.owned_slice_ids {
                            if let Some(slice) = ctx.slices.get(sid) {
                                let st = slice.state.lock().await;
                                for items in st.pending_reclaims.values() {
                                    for item in items {
                                        reclaims.push((*sid, item.clone()));
                                    }
                                }
                                for (&seg_id, seg_st) in st.allocator.segments() {
                                    segs.push((*sid, seg_id, seg_st.meta.clone()));
                                }
                            }
                        }
                        Ok((reclaims, segs))
                    })
                    .await?;

                for (sid, item) in worker_reclaims {
                    match item {
                        PendingReclaim::SubSlot256K {
                            segment_id,
                            subslot_256k,
                        } => {
                            mark_seg_delta(
                                &mut expected,
                                sid,
                                segment_id,
                                SliceSegMetaDelta::SetBit256K(subslot_256k),
                            )?;
                            mark_seg_delta(
                                &mut expected,
                                sid,
                                segment_id,
                                SliceSegMetaDelta::SetBit2M(u32::from(carrier_unit_2m_of_256k(
                                    subslot_256k,
                                ))),
                            )?;
                        }
                        PendingReclaim::Unit2M {
                            segment_id,
                            unit_2m,
                        } => {
                            mark_seg_delta(
                                &mut expected,
                                sid,
                                segment_id,
                                SliceSegMetaDelta::SetBit2M(u32::from(unit_2m)),
                            )?;
                        }
                        PendingReclaim::Large64M {
                            segment_id,
                            slab_idx,
                        } => {
                            mark_seg_delta(
                                &mut expected,
                                sid,
                                segment_id,
                                SliceSegMetaDelta::SetBit64M(u32::from(slab_idx)),
                            )?;
                        }
                        PendingReclaim::TinyKvVersion { .. } => {}
                    }
                }
                actual_segments.extend(worker_segs);
            }

            let mut report = BitmapVerifyReport {
                chunks_checked: all_chunks.len(),
                segments_checked: 0,
                mismatches: Vec::new(),
            };

            for (sid, seg_id, seg_meta) in actual_segments {
                report.segments_checked += 1;
                let exp = expected.get(&(sid, seg_id)).cloned().unwrap_or_else(|| {
                    SliceSegMeta::new(u32::from(seg_id), zulufs_common::SegmentRole::Durable)
                });
                if seg_meta.bitmap_64m != exp.bitmap_64m {
                    report
                        .mismatches
                        .push(format!("slice {:?} seg {seg_id}: bitmap_64m mismatch", sid));
                }
                if seg_meta.bitmap_2m != exp.bitmap_2m {
                    report
                        .mismatches
                        .push(format!("slice {:?} seg {seg_id}: bitmap_2m mismatch", sid));
                }
                if seg_meta.bitmap_256k != exp.bitmap_256k {
                    report.mismatches.push(format!(
                        "slice {:?} seg {seg_id}: bitmap_256k mismatch",
                        sid
                    ));
                }
            }

            Ok(report)
        })
        .await
    }

    /// Returns startup recovery stats.
    #[inline]
    pub const fn recovery_stats(&self) -> RecoveryStats {
        self.recovery_stats
    }

    /// Returns capacity/worker stats for a specific virtual slice.
    pub async fn slice_stats(&self, slice_id: SliceId) -> Result<SliceStats> {
        self.dispatch_slice(slice_id, move |_ctx, slice| async move {
            let st = slice.state.lock().await;
            let active_dirty = slice.sync_state.lock().active_dirty.len();
            let pending_reclaims = st.pending_reclaims.values().map(Vec::len).sum();
            Ok(SliceStats {
                slice_id,
                worker_id: slice.worker_id,
                next_seq: st.next_seq,
                active_dirty_chunks: active_dirty,
                pending_reclaims,
                allocator: st.allocator.stats(),
            })
        })
        .await
    }

    /// Returns aggregate operational metrics across all virtual slices and open segments.
    pub async fn metrics(&self) -> TargetMetrics {
        let mut data_disk_reads = 0u64;
        let mut crc_header_disk_reads = 0u64;
        let mut data_disk_writes = 0u64;
        let mut crc_header_disk_writes = 0u64;
        let mut pending_reclaims_total = 0usize;

        for wid in 0..self.workers.len() {
            if let Ok((dr, cr, dw, cw, pr)) = self
                .workers
                .dispatch(wid, |ctx| async move {
                    let mut dr = 0u64;
                    let mut cr = 0u64;
                    let mut dw = 0u64;
                    let mut cw = 0u64;
                    let mut pr = 0usize;
                    for sid in &ctx.owned_slice_ids {
                        if let Some(slice) = ctx.slices.get(sid) {
                            let st = slice.state.lock().await;
                            pr += st.pending_reclaims.values().map(Vec::len).sum::<usize>();
                            for seg in st.segments.values() {
                                let c = seg.counters();
                                dr += c.data_reads.load(Ordering::Relaxed);
                                cr += c.crc_header_reads.load(Ordering::Relaxed);
                                dw += c.data_writes.load(Ordering::Relaxed);
                                cw += c.crc_header_writes.load(Ordering::Relaxed);
                            }
                        }
                    }
                    Ok((dr, cr, dw, cw, pr))
                })
                .await
            {
                data_disk_reads += dr;
                crc_header_disk_reads += cr;
                data_disk_writes += dw;
                crc_header_disk_writes += cw;
                pending_reclaims_total += pr;
            }
        }

        TargetMetrics {
            tiny_kv_writes_v1: self.shared.tiny_kv.writes_v1(),
            tiny_kv_reads: self.shared.tiny_kv.reads(),
            tiny_kv_deletes: self.shared.tiny_kv.deletes(),
            durable_writes: self.shared.counters.durable_writes.load(Ordering::Relaxed),
            durable_reads: self.shared.counters.durable_reads.load(Ordering::Relaxed),
            ephemeral_writes: self
                .shared
                .counters
                .ephemeral_writes
                .load(Ordering::Relaxed),
            ephemeral_reads: self.shared.counters.ephemeral_reads.load(Ordering::Relaxed),
            ephemeral_digest_mismatches: self
                .shared
                .counters
                .ephemeral_digest_mismatches
                .load(Ordering::Relaxed),
            truncate_sector_overwrites: self
                .shared
                .counters
                .truncate_sector_overwrites
                .load(Ordering::Relaxed),
            cold_sst_epoch_conflicts: self
                .shared
                .counters
                .cold_sst_epoch_conflicts
                .load(Ordering::Relaxed),
            data_disk_reads,
            crc_header_disk_reads,
            data_disk_writes,
            crc_header_disk_writes,
            pending_reclaims_total,
        }
    }

    #[inline]
    pub fn config(&self) -> &StorageTargetConfig {
        &self.shared.config
    }

    #[inline]
    pub fn kv(&self) -> &Arc<K> {
        &self.shared.kv
    }

    #[inline]
    pub fn tiny_kv_store(&self) -> &TinyKvStore {
        &self.shared.tiny_kv
    }

    #[inline]
    pub fn meta_store(&self) -> &ChunkMetaStore {
        &self.shared.meta_store
    }
}

fn mark_seg_delta(
    expected: &mut BTreeMap<(SliceId, u16), SliceSegMeta>,
    sid: SliceId,
    seg_id: u16,
    delta: SliceSegMetaDelta,
) -> Result<()> {
    let seg = expected.entry((sid, seg_id)).or_insert_with(|| {
        SliceSegMeta::new(u32::from(seg_id), zulufs_common::SegmentRole::Durable)
    });
    seg.apply_delta(delta)
}

pub(crate) fn apply_slot_bits(
    expected: &mut BTreeMap<(SliceId, u16), SliceSegMeta>,
    sid: SliceId,
    tier: SlotTier,
    single: Option<zulufs_common::PhysicalSlotAddr>,
    runs: &[zulufs_common::ExtentRun],
) -> Result<()> {
    match tier {
        SlotTier::SubSlot256K => {
            if let Some(a) = single {
                mark_seg_delta(
                    expected,
                    sid,
                    a.segment_id,
                    SliceSegMetaDelta::SetBit256K(a.unit_index),
                )?;
                mark_seg_delta(
                    expected,
                    sid,
                    a.segment_id,
                    SliceSegMetaDelta::SetBit2M(a.unit_index / SUBSLOTS_256K_PER_UNIT),
                )?;
            }
        }
        SlotTier::Medium2M => {
            for run in runs {
                for i in 0..run.subblock_count {
                    mark_seg_delta(
                        expected,
                        sid,
                        run.segment_id,
                        SliceSegMetaDelta::SetBit2M(u32::from(run.start_2m_unit) + u32::from(i)),
                    )?;
                }
            }
        }
        SlotTier::Large64M => {
            if let Some(a) = single {
                mark_seg_delta(
                    expected,
                    sid,
                    a.segment_id,
                    SliceSegMetaDelta::SetBit64M(a.unit_index),
                )?;
            }
        }
        _ => {}
    }
    Ok(())
}

pub(crate) fn apply_chunk_bits(
    expected: &mut BTreeMap<(SliceId, u16), SliceSegMeta>,
    sid: SliceId,
    meta: &LocalChunkMeta,
) -> Result<()> {
    apply_slot_bits(
        expected,
        sid,
        meta.tier,
        meta.single_slot_addr,
        &meta.extent_runs,
    )?;
    if let Some(shadow) = &meta.shadow_desc {
        apply_slot_bits(
            expected,
            sid,
            shadow.shadow_tier,
            shadow.shadow_single_addr,
            &shadow.shadow_extent_runs,
        )?;
    }
    Ok(())
}

#[cfg(test)]
impl<K: KvEngine> StorageTarget<K> {
    /// Holds `slice_id`'s exclusive `LocalAsyncMutex` on its owning pinned worker until the
    /// returned `release` `Notify` is signalled. Returns `(entered, release)`.
    pub(crate) fn block_slice_for_test(
        &self,
        slice_id: SliceId,
    ) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
        let wid = self.worker_for_slice(slice_id);
        let entered = Arc::new(tokio::sync::Notify::new());
        let entered_c = Arc::clone(&entered);
        let release = Arc::new(tokio::sync::Notify::new());
        let release_c = Arc::clone(&release);
        self.workers
            .send_job(wid, move |ctx| async move {
                let slice = Rc::clone(ctx.slice(slice_id).expect("slice exists"));
                let _guard = slice.state.lock().await;
                entered_c.notify_one();
                release_c.notified().await;
            })
            .expect("enqueue block_slice_for_test job");
        (entered, release)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use zulufs_common::{ChainEpoch, InodeId};
    use zulufs_kv::MemoryEngine;

    use super::*;

    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    #[tokio::test]
    async fn dispatch_cancellation_drops_worker_future_and_skips_head_stamper() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
        cfg.virtual_slices = 4;
        cfg.workers = 2;
        cfg.io_driver_mode = IoDriverMode::Portable;

        let target = Arc::new(
            StorageTarget::open_with_kv_configured(cfg, Arc::new(MemoryEngine::new()))
                .await
                .expect("open target"),
        );

        // 1. Direct SliceWorkerPool::dispatch cancellation drops worker-side future promptly.
        let entered = Arc::new(tokio::sync::Notify::new());
        let entered_c = Arc::clone(&entered);
        let dropped = Arc::new(AtomicBool::new(false));
        let dropped_c = Arc::clone(&dropped);
        let never = Arc::new(tokio::sync::Notify::new());
        let never_c = Arc::clone(&never);

        let target_c = Arc::clone(&target);
        let caller = tokio::spawn(async move {
            target_c
                .workers
                .dispatch(0, move |_ctx| async move {
                    let _flag = DropFlag(dropped_c);
                    entered_c.notify_one();
                    never_c.notified().await;
                    Ok(())
                })
                .await
        });

        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("worker task entered");
        caller.abort();
        let _ = caller.await;

        tokio::time::timeout(Duration::from_secs(2), async {
            while !dropped.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("cancelled dispatch must drop worker-side future promptly");

        // 2. Cancelling `write_durable_with_head_stamper` while blocked behind the slice lock
        //    never invokes `stamper`, leaves zero `dsh/` shadows, and keeps bitmaps consistent.
        let chunk_id = (1u64..10_000)
            .map(|ino| ChunkId::new(InodeId::from_raw(ino), 0))
            .find(|c| c.virtual_slice(4) == SliceId(0))
            .expect("find chunk on slice 0");

        let hold_entered = Arc::new(tokio::sync::Notify::new());
        let hold_entered_c = Arc::clone(&hold_entered);
        let hold_release = Arc::new(tokio::sync::Notify::new());
        let hold_release_c = Arc::clone(&hold_release);
        target
            .workers
            .send_job(0, move |ctx| async move {
                let slice = Rc::clone(ctx.slice(SliceId(0)).expect("slice 0"));
                let _guard = slice.state.lock().await;
                hold_entered_c.notify_one();
                hold_release_c.notified().await;
            })
            .expect("enqueue lock holder");
        tokio::time::timeout(Duration::from_secs(2), hold_entered.notified())
            .await
            .expect("lock holder acquired slice 0");

        let stamper_called = Arc::new(AtomicBool::new(false));
        let stamper_called_c = Arc::clone(&stamper_called);
        let stamper: Arc<slice_write::HeadVersionStamper> = Arc::new(move |_eff, alloc_seq| {
            stamper_called_c.store(true, Ordering::Release);
            Ok((
                ChunkVersion::new(ChainEpoch(1), zulufs_common::SliceSeq(alloc_seq.max(1))),
                ChunkVersion::ZERO,
            ))
        });

        let payload = vec![0x42u8; 96_000];
        let wreq = DurableWriteReq::new(chunk_id, ChainEpoch(1), 0, payload.clone());
        let target_w = Arc::clone(&target);
        let write_handle = tokio::spawn(async move {
            target_w
                .write_durable_with_head_stamper(wreq, stamper, None, false)
                .await
        });
        // Give the write task time to enqueue and park on `slice.state.lock()`.
        tokio::time::sleep(Duration::from_millis(20)).await;
        write_handle.abort();
        let _ = write_handle.await;

        // Release the lock holder and flush worker queue so any leaked work would have run.
        hold_release.notify_one();
        let _ = target.probe_workers_liveness().await;

        assert!(
            !stamper_called.load(Ordering::Acquire),
            "cancelled pre-stamp Head write must not invoke stamper"
        );
        let dsh = target
            .meta_store()
            .scan_dirty_shadows_for_chunk(&**target.kv(), ChainId(0), chunk_id)
            .await
            .expect("scan dsh");
        assert!(dsh.is_empty(), "expected no Dirty shadow, found {dsh:?}");

        // 3. Returning Err from HeadVersionStamper after Phase 2b NVMe I/O rolls back tentative
        //    allocations cleanly and allows subsequent writes to succeed.
        let fail_stamper: Arc<slice_write::HeadVersionStamper> = Arc::new(|_eff, _seq| {
            Err(ZulufsError::TransportClosed(
                "simulated pre-stamp cancellation".into(),
            ))
        });
        let err = target
            .write_durable_with_head_stamper(
                DurableWriteReq::new(chunk_id, ChainEpoch(1), 0, payload.clone()),
                fail_stamper,
                None,
                false,
            )
            .await
            .expect_err("stamper error must propagate");
        assert!(matches!(err, ZulufsError::TransportClosed(_)));

        let dsh_after = target
            .meta_store()
            .scan_dirty_shadows_for_chunk(&**target.kv(), ChainId(0), chunk_id)
            .await
            .expect("scan dsh after stamper error");
        assert!(
            dsh_after.is_empty(),
            "expected no Dirty shadow after stamper error, found {dsh_after:?}"
        );
        let verify = target.verify_bitmaps_online().await.expect("verify");
        assert!(
            verify.is_consistent(),
            "bitmap mismatches after stamper error rollback: {:?}",
            verify.mismatches
        );

        target
            .write_durable(DurableWriteReq::new(
                chunk_id,
                ChainEpoch(1),
                0,
                payload.clone(),
            ))
            .await
            .expect("subsequent write succeeds");
        let rd = target
            .read_range(ReadRangeReq {
                chunk_id,
                offset: 0,
                len: payload.len() as u32,
            })
            .await
            .expect("read succeeds");
        assert_eq!(&rd.data[..], &payload[..]);
    }
}
