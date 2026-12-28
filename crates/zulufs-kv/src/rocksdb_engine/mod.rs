//! Production single-instance multi-column-family [`RocksDbEngine`] (ADR-0001).
//!
//! Features:
//! - Single `Arc<DBWithThreadMode<MultiThreaded>>` per NVMe drive with shared WAL,
//!   `WriteBufferManager`, `max_total_wal_size`, and partitioned `HighPinMeta` / `IsolatedPayload`
//!   LRU block caches.
//! - Synchronous `Poll::Ready` `BlockCache` (`ReadTier::BlockCache`) fast path on `get()`,
//!   offloading ONLY cold SST `Status::Incomplete` misses to a dedicated bounded per-engine
//!   `std::thread` SST reader pool (never `tokio::task::spawn_blocking`).
//! - Bitmap-only `MergeOperator` with associative `PartialMergeMulti` and automatic full-value
//!   `Put` base-checkpoint truncation every `4,096` deltas per key.
//! - `< 2 ms` `O(1)` `truncate_cf` (drop + recreate preserving `CfOptions` and compaction filters).
//! - CF-scoped `SstFileWriter` + `IngestExternalFile` snapshot import leaving sibling CFs intact.

pub mod compaction_governor;
pub mod merge_ops;
mod sst_ingest;

pub use compaction_governor::{
    CompactionGovernorAction, CompactionGovernorConfig, DynamicCompactionGovernor,
    RocksDbTelemetrySnapshot,
};

use std::collections::{BTreeMap, HashMap};
use std::future::{Future, ready};
use std::io::Write as _;
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::task::{Context, Poll};
use std::thread::{self, JoinHandle};

use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use rocksdb::{
    BlockBasedOptions, Cache, ColumnFamilyDescriptor, CompactionDecision, DBCompactionStyle,
    DBCompressionType, DBWithThreadMode, Direction, ErrorKind, FifoCompactOptions, IteratorMode,
    MultiThreaded, Options, ReadOptions, ReadTier, SliceTransform, WriteBatch, WriteBufferManager,
    WriteOptions,
};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;
use zulufs_common::{CfId, DirEntry, InodeId, Result, ZulufsError};

use crate::snapshot::SnapshotRecord;
use crate::traits::{
    CachePrio, CfKind, CfOptions, DEFAULT_MERGE_CHECKPOINT_INTERVAL, DirIndexStore, DirPage,
    DirPageCollector, KvCompactionFilter, KvEngine, RmwOp, StagedBatchOp, StagedWriteBatch,
    WalPolicy, encode_dentry_hash_prefix, encode_dentry_key, validate_rmw_operand,
};

type RocksDb = DBWithThreadMode<MultiThreaded>;
type FilterSlot = Arc<RwLock<Option<Arc<dyn KvCompactionFilter>>>>;

const CF_CATALOG_FILENAME: &str = "zulufs_cf_catalog.bin";
const DEFAULT_CF_NAME: &str = "default";

/// Configuration knobs for [`RocksDbEngine`].
#[derive(Debug, Clone)]
pub struct RocksDbConfig {
    /// Partitioned LRU cache capacity for `CachePrio::HighPinMeta` column families.
    pub meta_block_cache_bytes: usize,
    /// Isolated LRU cache capacity for `CachePrio::IsolatedPayload` column families (`tiny_kv`).
    pub payload_block_cache_bytes: usize,
    /// Shared MemTable memory ceiling enforced by `WriteBufferManager`.
    pub write_buffer_manager_bytes: usize,
    /// Shared WAL aggregate byte ceiling across all column families.
    pub max_total_wal_size: u64,
    /// Dedicated bounded `std::thread` SST reader worker count (default `4`).
    pub sst_reader_threads: usize,
    /// Bounded queue depth for cold SST read offloads (default `1024`).
    pub sst_reader_queue_capacity: usize,
    /// Initial background compaction rate limit in bytes/sec (`0` = unlimited).
    pub compaction_rate_limit_bytes_per_sec: i64,
    /// Automatic full-value `Put` base-checkpoint interval for bitmap `rmw` keys (default `4,096`).
    pub merge_checkpoint_interval: u32,
    /// FIFO compaction byte ceiling for `ttl_fast_drop` (`ephemeral_meta`) column families.
    pub ephemeral_fifo_max_bytes: u64,
    /// Per-CF RocksDB TTL in seconds applied to `ttl_fast_drop` (`ephemeral_meta`) column families.
    pub ephemeral_ttl_secs: u64,
    /// Foreground-I/O-queue-aware dynamic compaction governor thresholds.
    pub compaction_governor: CompactionGovernorConfig,
}

impl Default for RocksDbConfig {
    fn default() -> Self {
        Self {
            meta_block_cache_bytes: 64 * 1024 * 1024,
            payload_block_cache_bytes: 32 * 1024 * 1024,
            write_buffer_manager_bytes: 64 * 1024 * 1024,
            max_total_wal_size: 128 * 1024 * 1024,
            sst_reader_threads: 4,
            sst_reader_queue_capacity: 1024,
            compaction_rate_limit_bytes_per_sec: 0,
            merge_checkpoint_interval: DEFAULT_MERGE_CHECKPOINT_INTERVAL,
            ephemeral_fifo_max_bytes: 512 * 1024 * 1024,
            ephemeral_ttl_secs: 3600,
            compaction_governor: CompactionGovernorConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedCfEntry {
    id: u32,
    name: String,
    opts: CfOptions,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PersistedCfCatalog {
    next_cf_id: u32,
    cfs: Vec<PersistedCfEntry>,
}

impl PersistedCfCatalog {
    fn encode(&self) -> Result<Vec<u8>> {
        let mut out = zulufs_common::encode_compact(self)
            .map_err(|e| ZulufsError::Codec(format!("encode CF catalog: {e}")))?;
        let crc = crc32c::crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        Ok(out)
    }

    fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() < 4 {
            return Err(ZulufsError::Codec("truncated CF catalog".to_owned()));
        }
        let (body, crc_bytes) = raw.split_at(raw.len() - 4);
        let expected_crc = u32::from_le_bytes(crc_bytes.try_into().expect("len 4"));
        let actual_crc = crc32c::crc32c(body);
        if actual_crc != expected_crc {
            return Err(ZulufsError::ChecksumMismatch {
                expected: expected_crc,
                actual: actual_crc,
                block_index: 0,
            });
        }
        zulufs_common::decode_compact(body)
            .map_err(|e| ZulufsError::Codec(format!("decode CF catalog: {e}")))
    }
}

#[derive(Clone)]
pub(crate) struct CfMeta {
    pub(crate) id: CfId,
    pub(crate) name: String,
    pub(crate) opts: CfOptions,
    pub(crate) filter_slot: FilterSlot,
    /// Per-CF operation lock: normal reads/writes take `.read()`, while `truncate_cf`, `drop_cf`,
    /// SST ingestion, and 1-in-4096 RMW base-checkpointing take `.write()`.
    pub(crate) op_lock: Arc<RwLock<()>>,
    /// Set to `true` under `op_lock.write()` inside `drop_cf` so any stale `CfMeta` clone never
    /// resolves a recreated CF of the same name.
    pub(crate) dropped: Arc<AtomicBool>,
}

enum SstPoolJob {
    ColdGet {
        db: Arc<RocksDb>,
        op_lock: Arc<RwLock<()>>,
        dropped: Arc<AtomicBool>,
        cf_name: String,
        key: Vec<u8>,
        reply: oneshot::Sender<Result<Option<Bytes>>>,
    },
    ListDir {
        db: Arc<RocksDb>,
        op_lock: Arc<RwLock<()>>,
        dropped: Arc<AtomicBool>,
        cf_name: String,
        is_dir_index: bool,
        start_key: [u8; 10],
        collector: DirPageCollector,
        reply: oneshot::Sender<Result<DirPage>>,
    },
}

/// Dedicated per-engine bounded `std::thread` pool for cold SST disk reads and directory scans
/// (ADR-0001), preventing blocking I/O on async runtime worker threads.
struct SstReaderPool {
    sender: Option<mpsc::SyncSender<SstPoolJob>>,
    workers: Vec<JoinHandle<()>>,
}

impl SstReaderPool {
    fn new(thread_count: usize, queue_capacity: usize) -> Result<Self> {
        let count = thread_count.max(1);
        let (tx, rx) = mpsc::sync_channel::<SstPoolJob>(queue_capacity.max(1));
        let rx = Arc::new(Mutex::new(rx));
        let mut workers = Vec::with_capacity(count);
        for idx in 0..count {
            let rx = Arc::clone(&rx);
            let handle = thread::Builder::new()
                .name(format!("zulufs-sst-rdr-{idx}"))
                .spawn(move || {
                    loop {
                        // Release receiver mutex immediately after `recv()` before touching RocksDB.
                        let Ok(job) = rx.lock().recv() else {
                            break;
                        };
                        match job {
                            SstPoolJob::ColdGet {
                                db,
                                op_lock,
                                dropped,
                                cf_name,
                                key,
                                reply,
                            } => {
                                let _cf_guard = op_lock.read();
                                let res = if dropped.load(Ordering::Acquire) {
                                    Err(ZulufsError::ColumnFamilyNotFound(cf_name))
                                } else {
                                    match db.cf_handle(&cf_name) {
                                        Some(cf) => match db.get_pinned_cf(&cf, &key) {
                                            Ok(Some(pinned)) => {
                                                Ok(Some(Bytes::copy_from_slice(&pinned)))
                                            }
                                            Ok(None) => Ok(None),
                                            Err(e) => Err(ZulufsError::Kv(format!(
                                                "cold SST read failed on CF '{cf_name}': {e}"
                                            ))),
                                        },
                                        None => Err(ZulufsError::ColumnFamilyNotFound(cf_name)),
                                    }
                                };
                                let _ = reply.send(res);
                            }
                            SstPoolJob::ListDir {
                                db,
                                op_lock,
                                dropped,
                                cf_name,
                                is_dir_index,
                                start_key,
                                mut collector,
                                reply,
                            } => {
                                let _cf_guard = op_lock.read();
                                let res = if dropped.load(Ordering::Acquire) {
                                    Err(ZulufsError::ColumnFamilyNotFound(cf_name))
                                } else {
                                    match db.cf_handle(&cf_name) {
                                        Some(cf) => {
                                            let mut read_opts = ReadOptions::default();
                                            if is_dir_index {
                                                read_opts.set_prefix_same_as_start(true);
                                            }
                                            let mut scan_res = Ok(());
                                            let iter = db.iterator_cf_opt(
                                                &cf,
                                                read_opts,
                                                IteratorMode::From(&start_key, Direction::Forward),
                                            );
                                            for item in iter {
                                                match item {
                                                    Ok((k, v)) => match collector.push_raw(&k, &v) {
                                                        Ok(true) => {}
                                                        Ok(false) => break,
                                                        Err(e) => {
                                                            scan_res = Err(e);
                                                            break;
                                                        }
                                                    },
                                                    Err(e) => {
                                                        scan_res = Err(ZulufsError::Kv(format!(
                                                            "list_dir iter failed on '{cf_name}': {e}"
                                                        )));
                                                        break;
                                                    }
                                                }
                                            }
                                            scan_res.map(|()| collector.finish())
                                        }
                                        None => Err(ZulufsError::ColumnFamilyNotFound(cf_name)),
                                    }
                                };
                                let _ = reply.send(res);
                            }
                        }
                    }
                })?;
            workers.push(handle);
        }
        Ok(Self {
            sender: Some(tx),
            workers,
        })
    }

    fn submit(&self, job: SstPoolJob) -> Result<()> {
        let Some(tx) = self.sender.as_ref() else {
            return Err(ZulufsError::Kv(
                "SST reader pool is shutting down".to_owned(),
            ));
        };
        tx.send(job)
            .map_err(|_| ZulufsError::Kv("SST reader pool is shutting down".to_owned()))
    }
}

impl Drop for SstReaderPool {
    fn drop(&mut self) {
        // Close sender BEFORE joining workers so blocked `recv()` calls wake and exit cleanly.
        drop(self.sender.take());
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

/// Future returned by [`RocksDbEngine::get`].
///
/// Warm `MemTable`/`BlockCache` hits (and cached filter misses) construct [`Self::Ready`] so the
/// very first [`Future::poll`] returns [`Poll::Ready`] synchronously with `0` runtime yields.
/// Cold SST disk misses (`Status::Incomplete`) offload onto the engine's bounded SST reader pool.
pub enum RocksDbGetFuture {
    Ready(Option<Result<Option<Bytes>>>),
    ColdSst(oneshot::Receiver<Result<Option<Bytes>>>),
}

impl Future for RocksDbGetFuture {
    type Output = Result<Option<Bytes>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.get_mut() {
            Self::Ready(slot) => {
                let res = slot
                    .take()
                    .expect("RocksDbGetFuture polled after returning Poll::Ready");
                Poll::Ready(res)
            }
            Self::ColdSst(rx) => match Pin::new(rx).poll(cx) {
                Poll::Ready(Ok(res)) => Poll::Ready(res),
                Poll::Ready(Err(_)) => Poll::Ready(Err(ZulufsError::Kv(
                    "SST reader pool dropped response channel".to_owned(),
                ))),
                Poll::Pending => Poll::Pending,
            },
        }
    }
}

/// Future returned by [`RocksDbEngine::list_dir`] (offloads SST range scans onto `sst_pool`).
pub enum RocksDbListDirFuture {
    Ready(Option<Result<DirPage>>),
    Offloaded(oneshot::Receiver<Result<DirPage>>),
}

impl Future for RocksDbListDirFuture {
    type Output = Result<DirPage>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.get_mut() {
            Self::Ready(slot) => {
                let res = slot
                    .take()
                    .expect("RocksDbListDirFuture polled after returning Poll::Ready");
                Poll::Ready(res)
            }
            Self::Offloaded(rx) => match Pin::new(rx).poll(cx) {
                Poll::Ready(Ok(res)) => Poll::Ready(res),
                Poll::Ready(Err(_)) => Poll::Ready(Err(ZulufsError::Kv(
                    "SST reader pool dropped list_dir response channel".to_owned(),
                ))),
                Poll::Pending => Poll::Pending,
            },
        }
    }
}

/// Production single-instance multi-CF `RocksDB` engine implementing [`KvEngine`] + [`DirIndexStore`].
pub struct RocksDbEngine {
    pub(crate) path: PathBuf,
    // Declared BEFORE `db` so Drop shuts down and joins all SST reader threads before the
    // final `Arc<RocksDb>` reference drops and releases the RocksDB directory LOCK file.
    sst_pool: SstReaderPool,
    pub(crate) db: Arc<RocksDb>,
    config: RocksDbConfig,
    governor: DynamicCompactionGovernor,
    meta_block_cache: Mutex<Cache>,
    payload_block_cache: Mutex<Cache>,
    cfs_by_id: DashMap<CfId, CfMeta>,
    cf_ids_by_name: DashMap<String, CfId>,
    next_cf_id: AtomicU32,
    pub(crate) cf_lifecycle_lock: Mutex<()>,
    merge_states: DashMap<(CfId, Vec<u8>), Arc<AtomicU32>>,
    fast_path_hits: AtomicU64,
    cold_sst_offloads: AtomicU64,
    merge_checkpoints_executed: AtomicU64,
}

impl RocksDbEngine {
    /// Opens (or creates) a single multi-CF `RocksDB` instance at `path` with default settings.
    pub fn open_default(path: impl AsRef<Path>) -> Result<Self> {
        Self::open(path, RocksDbConfig::default())
    }

    /// Opens (or creates) a single multi-CF `RocksDB` instance at `path` with `config`.
    pub fn open(path: impl AsRef<Path>, config: RocksDbConfig) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        std::fs::create_dir_all(&path)?;

        let meta_block_cache = Cache::new_lru_cache(config.meta_block_cache_bytes.max(1024 * 1024));
        let payload_block_cache =
            Cache::new_lru_cache(config.payload_block_cache_bytes.max(1024 * 1024));
        let wbm = WriteBufferManager::new_write_buffer_manager(
            config.write_buffer_manager_bytes.max(4 * 1024 * 1024),
            false,
        );

        let mut db_opts = Options::default();
        db_opts.create_if_missing(true);
        db_opts.create_missing_column_families(true);
        db_opts.set_write_buffer_manager(&wbm);
        db_opts.set_max_total_wal_size(config.max_total_wal_size);
        db_opts.set_compression_type(DBCompressionType::Lz4);
        if config.compaction_rate_limit_bytes_per_sec > 0 {
            // `librocksdb-sys` C API does not expose runtime `rocksdb_ratelimiter_set_bytes_per_second`,
            // so we enable RocksDB's native auto-tuned RateLimiter at open time and drive dynamic
            // foreground burst throttling via `DynamicCompactionGovernor` (`disable_auto_compactions`).
            db_opts.set_auto_tuned_ratelimiter(
                config.compaction_rate_limit_bytes_per_sec,
                100_000,
                10,
            );
        }

        let persisted = Self::load_catalog(&path)?;
        let existing_names = match RocksDb::list_cf(&db_opts, &path) {
            Ok(names) if !names.is_empty() => names,
            _ => vec![DEFAULT_CF_NAME.to_owned()],
        };

        let mut persisted_by_name: HashMap<String, PersistedCfEntry> = persisted
            .cfs
            .into_iter()
            .map(|e| (e.name.clone(), e))
            .collect();

        let mut max_id = persisted.next_cf_id.saturating_sub(1);
        let mut descriptors = Vec::with_capacity(existing_names.len());
        let mut opened_metas = Vec::new();

        for name in existing_names {
            if name == DEFAULT_CF_NAME {
                let cf_opts = Self::build_cf_options_raw(
                    CfId(0),
                    CfOptions::point_meta(),
                    Arc::new(RwLock::new(None)),
                    &meta_block_cache,
                    &payload_block_cache,
                    config.ephemeral_fifo_max_bytes,
                    false,
                );
                descriptors.push(ColumnFamilyDescriptor::new(name, cf_opts));
                continue;
            }
            let (cf_id, opts) = if let Some(entry) = persisted_by_name.remove(&name) {
                max_id = max_id.max(entry.id);
                (CfId(entry.id), entry.opts)
            } else {
                max_id = max_id.saturating_add(1);
                (CfId(max_id), CfOptions::default())
            };
            let filter_slot: FilterSlot = Arc::new(RwLock::new(None));
            let cf_opts = Self::build_cf_options_raw(
                cf_id,
                opts,
                Arc::clone(&filter_slot),
                &meta_block_cache,
                &payload_block_cache,
                config.ephemeral_fifo_max_bytes,
                false,
            );
            descriptors.push(ColumnFamilyDescriptor::new(name.clone(), cf_opts));
            opened_metas.push(CfMeta {
                id: cf_id,
                name,
                opts,
                filter_slot,
                op_lock: Arc::new(RwLock::new(())),
                dropped: Arc::new(AtomicBool::new(false)),
            });
        }

        let db = RocksDb::open_cf_descriptors(&db_opts, &path, descriptors)
            .map_err(|e| ZulufsError::Kv(format!("RocksDB open failed: {e}")))?;
        let sst_pool =
            SstReaderPool::new(config.sst_reader_threads, config.sst_reader_queue_capacity)?;

        let cfs_by_id = DashMap::new();
        let cf_ids_by_name = DashMap::new();
        for meta in opened_metas {
            if meta.opts.ttl_fast_drop {
                Self::apply_ephemeral_ttl_cf(&db, &meta.name, config.ephemeral_ttl_secs)?;
            }
            cf_ids_by_name.insert(meta.name.clone(), meta.id);
            cfs_by_id.insert(meta.id, meta);
        }

        let next_cf_id = persisted.next_cf_id.max(max_id.saturating_add(1)).max(1);
        let governor = DynamicCompactionGovernor::new(
            config.compaction_governor.clone(),
            config.compaction_rate_limit_bytes_per_sec,
        );

        let engine = Self {
            path,
            db: Arc::new(db),
            config,
            governor,
            meta_block_cache: Mutex::new(meta_block_cache),
            payload_block_cache: Mutex::new(payload_block_cache),
            cfs_by_id,
            cf_ids_by_name,
            next_cf_id: AtomicU32::new(next_cf_id),
            cf_lifecycle_lock: Mutex::new(()),
            merge_states: DashMap::new(),
            sst_pool,
            fast_path_hits: AtomicU64::new(0),
            cold_sst_offloads: AtomicU64::new(0),
            merge_checkpoints_executed: AtomicU64::new(0),
        };
        engine.persist_catalog_locked()?;
        Ok(engine)
    }

    /// Number of synchronous `BlockCache`/`MemTable` `Poll::Ready` fast-path hits.
    pub fn fast_path_hits(&self) -> u64 {
        self.fast_path_hits.load(Ordering::Relaxed)
    }

    /// Number of cold SST `Status::Incomplete` reads offloaded to the bounded SST reader pool.
    pub fn cold_sst_offloads(&self) -> u64 {
        self.cold_sst_offloads.load(Ordering::Relaxed)
    }

    /// Number of automatic full-value `Put` base-checkpoints executed on `rmw` keys.
    pub fn merge_checkpoint_count(&self) -> u64 {
        self.merge_checkpoints_executed.load(Ordering::Relaxed)
    }

    /// Current live byte usage of the partitioned `HighPinMeta` `RocksDB` LRU `BlockCache`.
    pub fn meta_block_cache_usage_bytes(&self) -> usize {
        self.meta_block_cache.lock().get_usage()
    }

    /// Returns whether durable CF auto-compactions are currently paused by the governor.
    pub fn is_compactions_paused(&self) -> bool {
        self.governor.is_compactions_paused()
    }

    /// Evaluates foreground I/O queue pressure and dynamically pauses/resumes durable CF
    /// background auto-compactions (with an automatic L0 emergency resume safety valve).
    pub fn update_foreground_io_pressure(
        &self,
        in_flight_writes: u32,
        in_flight_reads: u32,
    ) -> Result<CompactionGovernorAction> {
        let max_l0 = self.max_durable_l0_files();
        self.governor
            .evaluate_and_apply(in_flight_writes, in_flight_reads, max_l0, |pause| {
                self.apply_durable_compaction_pause(pause)
            })
    }

    /// Collects live RocksDB SST, MemTable, pending-compaction, L0, and WAF telemetry.
    pub fn telemetry_snapshot(&self) -> RocksDbTelemetrySnapshot {
        let mut total_sst_bytes = 0u64;
        let mut cur_memtable_bytes = 0u64;
        let mut pending_compaction_bytes = 0u64;
        let mut max_l0_files = 0u64;

        // Snapshot `CfMeta` clones first so DashMap shard locks are released before acquiring
        // `meta.op_lock.read()` (eliminates AB-BA deadlock against `drop_cf`, `R1 P0-1`).
        let metas: Vec<CfMeta> = self.cfs_by_id.iter().map(|e| e.value().clone()).collect();
        for meta in &metas {
            let _cf_read = meta.op_lock.read();
            if meta.dropped.load(Ordering::Acquire) {
                continue;
            }
            let Some(cf) = self.db.cf_handle(&meta.name) else {
                continue;
            };
            if let Ok(Some(v)) = self
                .db
                .property_int_value_cf(&cf, "rocksdb.total-sst-files-size")
            {
                total_sst_bytes = total_sst_bytes.saturating_add(v);
            }
            if let Ok(Some(v)) = self
                .db
                .property_int_value_cf(&cf, "rocksdb.cur-size-all-mem-tables")
            {
                cur_memtable_bytes = cur_memtable_bytes.saturating_add(v);
            }
            if let Ok(Some(v)) = self
                .db
                .property_int_value_cf(&cf, "rocksdb.estimate-pending-compaction-bytes")
            {
                pending_compaction_bytes = pending_compaction_bytes.saturating_add(v);
            }
            if !meta.opts.ttl_fast_drop
                && let Ok(Some(l0)) = self
                    .db
                    .property_int_value_cf(&cf, "rocksdb.num-files-at-level0")
            {
                max_l0_files = max_l0_files.max(l0);
            }
        }

        self.governor.snapshot(
            total_sst_bytes,
            cur_memtable_bytes,
            pending_compaction_bytes,
            max_l0_files,
        )
    }

    fn max_durable_l0_files(&self) -> u64 {
        let mut max_l0 = 0u64;
        let metas: Vec<CfMeta> = self.cfs_by_id.iter().map(|e| e.value().clone()).collect();
        for meta in &metas {
            if meta.opts.ttl_fast_drop {
                continue;
            }
            let _cf_read = meta.op_lock.read();
            if meta.dropped.load(Ordering::Acquire) {
                continue;
            }
            if let Some(cf) = self.db.cf_handle(&meta.name)
                && let Ok(Some(l0)) = self
                    .db
                    .property_int_value_cf(&cf, "rocksdb.num-files-at-level0")
            {
                max_l0 = max_l0.max(l0);
            }
        }
        max_l0
    }

    fn apply_durable_compaction_pause(&self, pause: bool) -> Result<()> {
        let val = if pause { "true" } else { "false" };
        let metas: Vec<CfMeta> = self.cfs_by_id.iter().map(|e| e.value().clone()).collect();
        for meta in &metas {
            if meta.opts.ttl_fast_drop {
                continue;
            }
            let _cf_read = meta.op_lock.read();
            if meta.dropped.load(Ordering::Acquire) {
                continue;
            }
            if let Some(cf) = self.db.cf_handle(&meta.name) {
                self.db
                    .set_options_cf(&cf, &[("disable_auto_compactions", val)])
                    .map_err(|e| {
                        ZulufsError::Kv(format!(
                            "set disable_auto_compactions={val} on CF '{}' failed: {e}",
                            meta.name
                        ))
                    })?;
            }
        }
        Ok(())
    }

    fn apply_ephemeral_ttl_cf(db: &RocksDb, cf_name: &str, ttl_secs: u64) -> Result<()> {
        if ttl_secs == 0 {
            return Ok(());
        }
        let Some(cf) = db.cf_handle(cf_name) else {
            return Err(ZulufsError::ColumnFamilyNotFound(cf_name.to_owned()));
        };
        let ttl_str = ttl_secs.to_string();
        db.set_options_cf(&cf, &[("ttl", ttl_str.as_str())])
            .map_err(|e| {
                ZulufsError::Kv(format!(
                    "set FIFO TTL={ttl_secs}s on ephemeral CF '{cf_name}' failed: {e}"
                ))
            })
    }

    /// Evicts unreferenced entries from both LRU block caches (useful for deterministic cold-SST tests).
    pub fn clear_block_cache(&self) {
        {
            let mut cache = self.meta_block_cache.lock();
            cache.set_capacity(0);
            cache.set_capacity(self.config.meta_block_cache_bytes.max(1024 * 1024));
        }
        {
            let mut cache = self.payload_block_cache.lock();
            cache.set_capacity(0);
            cache.set_capacity(self.config.payload_block_cache_bytes.max(1024 * 1024));
        }
    }

    fn build_cf_options_raw(
        cf_id: CfId,
        opts: CfOptions,
        filter_slot: FilterSlot,
        meta_block_cache: &Cache,
        payload_block_cache: &Cache,
        ephemeral_fifo_max_bytes: u64,
        disable_auto_compactions: bool,
    ) -> Options {
        let mut cf_opts = Options::default();
        cf_opts.set_compression_type(DBCompressionType::Lz4);

        let mut bb_opts = BlockBasedOptions::default();
        match opts.cache_priority {
            CachePrio::HighPinMeta => {
                bb_opts.set_block_cache(meta_block_cache);
                bb_opts.set_cache_index_and_filter_blocks(true);
                bb_opts.set_pin_l0_filter_and_index_blocks_in_cache(true);
            }
            CachePrio::IsolatedPayload => {
                bb_opts.set_block_cache(payload_block_cache);
                bb_opts.set_cache_index_and_filter_blocks(true);
                bb_opts.set_pin_l0_filter_and_index_blocks_in_cache(false);
            }
        }

        match opts.kind {
            CfKind::PointKv => {
                bb_opts.set_bloom_filter(10.0, false);
            }
            CfKind::DirIndex => {
                // Fixed 8-byte `parent_ino_be8` prefix extractor + bloom filter (ADR-0001 / ADR-0008).
                cf_opts.set_prefix_extractor(SliceTransform::create_fixed_prefix(8));
                bb_opts.set_bloom_filter(10.0, false);
                bb_opts.set_whole_key_filtering(true);
            }
        }
        cf_opts.set_block_based_table_factory(&bb_opts);

        if opts.ttl_fast_drop {
            // Ephemeral FIFO/TTL compaction: whole-SST file drop with zero write-amplifying
            // L0->L1 merge compactions, and no MergeOperator/CompactionFilter overhead.
            cf_opts.set_compaction_style(DBCompactionStyle::Fifo);
            let mut fco = FifoCompactOptions::default();
            fco.set_max_table_files_size(ephemeral_fifo_max_bytes.max(1024 * 1024));
            cf_opts.set_fifo_compaction_options(&fco);
        } else {
            if disable_auto_compactions {
                cf_opts.set_disable_auto_compactions(true);
            }
            cf_opts.set_merge_operator(
                "zulufs_bitmap_merge",
                merge_ops::full_merge,
                merge_ops::partial_merge,
            );

            cf_opts.set_compaction_filter("zulufs_compaction_filter", move |_level, key, value| {
                let guard = filter_slot.read();
                if let Some(filter) = guard.as_ref()
                    && filter.should_remove(cf_id, key, value)
                {
                    return CompactionDecision::Remove;
                }
                CompactionDecision::Keep
            });
        }

        cf_opts
    }

    pub(crate) fn build_sst_writer_options(&self, cf_id: CfId) -> Result<Options> {
        let meta = self.cf_meta(cf_id)?;
        let meta_cache = self.meta_block_cache.lock();
        let payload_cache = self.payload_block_cache.lock();
        Ok(Self::build_cf_options_raw(
            cf_id,
            meta.opts,
            Arc::clone(&meta.filter_slot),
            &meta_cache,
            &payload_cache,
            self.config.ephemeral_fifo_max_bytes,
            self.governor.is_compactions_paused(),
        ))
    }

    pub(crate) fn cf_meta(&self, cf: CfId) -> Result<CfMeta> {
        self.cfs_by_id
            .get(&cf)
            .map(|e| e.value().clone())
            .ok_or_else(|| ZulufsError::ColumnFamilyNotFound(format!("CfId({})", cf.0)))
    }

    fn write_opts_for(wal_policy: WalPolicy, sync_wal: bool) -> WriteOptions {
        let mut wo = WriteOptions::default();
        match wal_policy {
            WalPolicy::BypassWal => {
                wo.disable_wal(true);
            }
            WalPolicy::Syncable => {
                wo.disable_wal(false);
                wo.set_sync(sync_wal);
            }
        }
        wo
    }

    fn catalog_path(dir: &Path) -> PathBuf {
        dir.join(CF_CATALOG_FILENAME)
    }

    fn load_catalog(dir: &Path) -> Result<PersistedCfCatalog> {
        let path = Self::catalog_path(dir);
        if !path.exists() {
            return Ok(PersistedCfCatalog {
                next_cf_id: 1,
                cfs: Vec::new(),
            });
        }
        let raw = std::fs::read(&path)?;
        PersistedCfCatalog::decode(&raw)
    }

    fn persist_catalog_locked(&self) -> Result<()> {
        let mut entries: Vec<PersistedCfEntry> = self
            .cfs_by_id
            .iter()
            .map(|e| PersistedCfEntry {
                id: e.value().id.0,
                name: e.value().name.clone(),
                opts: e.value().opts,
            })
            .collect();
        entries.sort_by_key(|e| e.id);
        let catalog = PersistedCfCatalog {
            next_cf_id: self.next_cf_id.load(Ordering::Acquire),
            cfs: entries,
        };
        let encoded = catalog.encode()?;

        let tmp_path = self.path.join(format!("{CF_CATALOG_FILENAME}.tmp"));
        let mut file = std::fs::File::create(&tmp_path)?;
        file.write_all(&encoded)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp_path, Self::catalog_path(&self.path))?;
        if let Ok(dir_fd) = std::fs::File::open(&self.path) {
            let _ = dir_fd.sync_all();
        }
        Ok(())
    }

    fn clear_merge_states_for_cf(&self, cf: CfId) {
        self.merge_states.retain(|(id, _), counter| {
            if *id == cf {
                counter.store(0, Ordering::Release);
                false
            } else {
                true
            }
        });
    }

    fn get_or_create_merge_counter(&self, cf: CfId, key: &[u8]) -> Arc<AtomicU32> {
        if let Some(existing) = self.merge_states.get(&(cf, key.to_vec())) {
            return Arc::clone(existing.value());
        }
        Arc::clone(
            self.merge_states
                .entry((cf, key.to_vec()))
                .or_insert_with(|| Arc::new(AtomicU32::new(0)))
                .value(),
        )
    }

    fn maybe_base_checkpoint_key(
        &self,
        meta: &CfMeta,
        sync_wal: bool,
        key: &[u8],
        pending_deltas: &AtomicU32,
    ) -> Result<()> {
        let interval = self.config.merge_checkpoint_interval.max(1);
        if pending_deltas.load(Ordering::Acquire) < interval {
            return Ok(());
        }
        // Exclusive CF write lock prevents concurrent Put/Delete/RMW/truncate_cf races while
        // collapsing the merge delta chain into a single base Put.
        let _cf_write = meta.op_lock.write();
        if meta.dropped.load(Ordering::Acquire) {
            return Ok(());
        }
        if pending_deltas.load(Ordering::Acquire) < interval {
            return Ok(());
        }
        let handle = self
            .db
            .cf_handle(&meta.name)
            .ok_or_else(|| ZulufsError::ColumnFamilyNotFound(meta.name.clone()))?;
        if let Some(full_val) = self
            .db
            .get_cf(&handle, key)
            .map_err(|e| ZulufsError::Kv(format!("base-checkpoint read failed: {e}")))?
        {
            let wo = Self::write_opts_for(meta.opts.wal_policy, sync_wal);
            self.db
                .put_cf_opt(&handle, key, &full_val, &wo)
                .map_err(|e| ZulufsError::Kv(format!("base-checkpoint put failed: {e}")))?;
        }
        pending_deltas.store(0, Ordering::Release);
        self.merge_checkpoints_executed
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Drops and recreates a CF while caller ALREADY holds locks in strict order:
    /// `cf_lifecycle_lock -> governor.transition_lock -> meta.op_lock.write()` (`R3 P0-1`).
    pub(crate) fn recreate_cf_under_write_lock(
        &self,
        meta: &CfMeta,
        compactions_paused: bool,
    ) -> Result<()> {
        if meta.dropped.load(Ordering::Acquire) {
            return Err(ZulufsError::ColumnFamilyNotFound(meta.name.clone()));
        }
        self.db.drop_cf(&meta.name).map_err(|e| {
            ZulufsError::Kv(format!("truncate_cf drop '{}' failed: {e}", meta.name))
        })?;
        let cf_opts = {
            let meta_cache = self.meta_block_cache.lock();
            let payload_cache = self.payload_block_cache.lock();
            Self::build_cf_options_raw(
                meta.id,
                meta.opts,
                Arc::clone(&meta.filter_slot),
                &meta_cache,
                &payload_cache,
                self.config.ephemeral_fifo_max_bytes,
                compactions_paused,
            )
        };
        self.db.create_cf(&meta.name, &cf_opts).map_err(|e| {
            ZulufsError::Kv(format!("truncate_cf create '{}' failed: {e}", meta.name))
        })?;
        if meta.opts.ttl_fast_drop {
            Self::apply_ephemeral_ttl_cf(&self.db, &meta.name, self.config.ephemeral_ttl_secs)?;
        }
        self.clear_merge_states_for_cf(meta.id);
        Ok(())
    }

    pub(crate) fn truncate_cf_sync(&self, cf: CfId) -> Result<()> {
        let _lifecycle = self.cf_lifecycle_lock.lock();
        let meta = self.cf_meta(cf)?;
        // Enforce strict lock order `cf_lifecycle_lock -> governor.transition_lock -> meta.op_lock` (`R3 P0-1`).
        self.governor.with_transition_lock(|paused| {
            let _cf_write = meta.op_lock.write();
            self.recreate_cf_under_write_lock(&meta, paused)
        })
    }

    /// Probes `BlockCache`/`MemTable` synchronously; offloads ONLY `ErrorKind::Incomplete` misses.
    fn get_with_fast_path(&self, cf: CfId, key: &[u8]) -> RocksDbGetFuture {
        let meta = match self.cf_meta(cf) {
            Ok(m) => m,
            Err(e) => return RocksDbGetFuture::Ready(Some(Err(e))),
        };
        let _cf_read = meta.op_lock.read();
        if meta.dropped.load(Ordering::Acquire) {
            return RocksDbGetFuture::Ready(Some(Err(ZulufsError::ColumnFamilyNotFound(
                meta.name,
            ))));
        }
        let Some(handle) = self.db.cf_handle(&meta.name) else {
            return RocksDbGetFuture::Ready(Some(Err(ZulufsError::ColumnFamilyNotFound(
                meta.name,
            ))));
        };

        let mut read_opts = ReadOptions::default();
        read_opts.set_read_tier(ReadTier::BlockCache);

        match self.db.get_pinned_cf_opt(&handle, key, &read_opts) {
            Ok(Some(pinned)) => {
                self.fast_path_hits.fetch_add(1, Ordering::Relaxed);
                RocksDbGetFuture::Ready(Some(Ok(Some(Bytes::copy_from_slice(&pinned)))))
            }
            Ok(None) => {
                self.fast_path_hits.fetch_add(1, Ordering::Relaxed);
                RocksDbGetFuture::Ready(Some(Ok(None)))
            }
            Err(e) if e.kind() == ErrorKind::Incomplete => {
                drop(_cf_read);
                self.cold_sst_offloads.fetch_add(1, Ordering::Relaxed);
                let (tx, rx) = oneshot::channel();
                let job = SstPoolJob::ColdGet {
                    db: Arc::clone(&self.db),
                    op_lock: Arc::clone(&meta.op_lock),
                    dropped: Arc::clone(&meta.dropped),
                    cf_name: meta.name,
                    key: key.to_vec(),
                    reply: tx,
                };
                match self.sst_pool.submit(job) {
                    Ok(()) => RocksDbGetFuture::ColdSst(rx),
                    Err(err) => RocksDbGetFuture::Ready(Some(Err(err))),
                }
            }
            Err(e) => RocksDbGetFuture::Ready(Some(Err(ZulufsError::Kv(format!(
                "RocksDB get failed on CF '{}': {e}",
                meta.name
            ))))),
        }
    }
}

impl KvEngine for RocksDbEngine {
    type Batch = StagedWriteBatch;

    fn create_cf(&self, name: &str, opts: CfOptions) -> impl Future<Output = Result<CfId>> + Send {
        let res = (|| {
            if name.is_empty() || name == DEFAULT_CF_NAME {
                return Err(ZulufsError::InvalidArgument(format!(
                    "invalid column family name '{name}'"
                )));
            }
            let _lifecycle = self.cf_lifecycle_lock.lock();
            if let Some(existing_id) = self.cf_ids_by_name.get(name) {
                let id = *existing_id.value();
                if let Some(existing) = self.cfs_by_id.get(&id)
                    && existing.opts != opts
                {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "column family '{name}' already exists with different CfOptions"
                    )));
                }
                return Ok(id);
            }
            let id = CfId(self.next_cf_id.fetch_add(1, Ordering::AcqRel));
            let filter_slot: FilterSlot = Arc::new(RwLock::new(None));
            let cf_opts = {
                let meta_cache = self.meta_block_cache.lock();
                let payload_cache = self.payload_block_cache.lock();
                Self::build_cf_options_raw(
                    id,
                    opts,
                    Arc::clone(&filter_slot),
                    &meta_cache,
                    &payload_cache,
                    self.config.ephemeral_fifo_max_bytes,
                    self.governor.is_compactions_paused(),
                )
            };
            self.db
                .create_cf(name, &cf_opts)
                .map_err(|e| ZulufsError::Kv(format!("create_cf '{name}' failed: {e}")))?;
            if opts.ttl_fast_drop
                && let Err(err) =
                    Self::apply_ephemeral_ttl_cf(&self.db, name, self.config.ephemeral_ttl_secs)
            {
                let _ = self.db.drop_cf(name);
                return Err(err);
            }

            let meta = CfMeta {
                id,
                name: name.to_owned(),
                opts,
                filter_slot,
                op_lock: Arc::new(RwLock::new(())),
                dropped: Arc::new(AtomicBool::new(false)),
            };
            self.cfs_by_id.insert(id, meta);
            self.cf_ids_by_name.insert(name.to_owned(), id);
            // Reconcile `disable_auto_compactions` under `governor.transition_lock` AFTER insertion
            // into `cfs_by_id`, rolling back both in-memory maps and RocksDB CF on any failure (`R2 P1-9`).
            let post_res = (|| -> Result<()> {
                if !opts.ttl_fast_drop {
                    self.governor.with_transition_lock(|paused| -> Result<()> {
                        let val = if paused { "true" } else { "false" };
                        if let Some(cf) = self.db.cf_handle(name) {
                            self.db
                                .set_options_cf(&cf, &[("disable_auto_compactions", val)])
                                .map_err(|e| {
                                    ZulufsError::Kv(format!(
                                        "reconcile disable_auto_compactions={val} on CF '{name}' failed: {e}"
                                    ))
                                })?;
                        }
                        Ok(())
                    })?;
                }
                self.persist_catalog_locked()?;
                Ok(())
            })();
            if let Err(err) = post_res {
                self.cf_ids_by_name.remove(name);
                if let Some((_, meta)) = self.cfs_by_id.remove(&id) {
                    let _cf_write = meta.op_lock.write();
                    meta.dropped.store(true, Ordering::Release);
                    let _ = self.db.drop_cf(name);
                } else {
                    let _ = self.db.drop_cf(name);
                }
                return Err(err);
            }
            Ok(id)
        })();
        ready(res)
    }

    fn open_cf(&self, name: &str) -> Option<CfId> {
        self.cf_ids_by_name.get(name).map(|e| *e.value())
    }

    fn drop_cf(&self, cf: CfId) -> impl Future<Output = Result<()>> + Send {
        let res = (|| {
            let _lifecycle = self.cf_lifecycle_lock.lock();
            let meta = self.cf_meta(cf)?;
            let _cf_write = meta.op_lock.write();
            self.db
                .drop_cf(&meta.name)
                .map_err(|e| ZulufsError::Kv(format!("drop_cf '{}' failed: {e}", meta.name)))?;
            meta.dropped.store(true, Ordering::Release);
            self.cfs_by_id.remove(&cf);
            self.cf_ids_by_name.remove(&meta.name);
            self.clear_merge_states_for_cf(cf);
            self.persist_catalog_locked()?;
            Ok(())
        })();
        ready(res)
    }

    fn truncate_cf(&self, cf: CfId) -> impl Future<Output = Result<()>> + Send {
        ready(self.truncate_cf_sync(cf))
    }

    fn get(&self, cf: CfId, key: &[u8]) -> impl Future<Output = Result<Option<Bytes>>> + Send {
        self.get_with_fast_path(cf, key)
    }

    fn put(&self, cf: CfId, key: &[u8], value: &[u8]) -> impl Future<Output = Result<()>> + Send {
        let res = self.write_point(cf, key, Some(value));
        ready(res)
    }

    fn delete(&self, cf: CfId, key: &[u8]) -> impl Future<Output = Result<()>> + Send {
        let res = self.write_point(cf, key, None);
        ready(res)
    }

    fn rmw(
        &self,
        cf: CfId,
        key: &[u8],
        op: RmwOp,
        operand: &[u8],
    ) -> impl Future<Output = Result<()>> + Send {
        let res = (|| {
            let delta_count = validate_rmw_operand(op, operand)?;
            let meta = self.cf_meta(cf)?;
            let wo = Self::write_opts_for(meta.opts.wal_policy, false);

            let pending_deltas = {
                let _cf_read = meta.op_lock.read();
                if meta.dropped.load(Ordering::Acquire) {
                    return Err(ZulufsError::ColumnFamilyNotFound(meta.name.clone()));
                }
                let handle = self
                    .db
                    .cf_handle(&meta.name)
                    .ok_or_else(|| ZulufsError::ColumnFamilyNotFound(meta.name.clone()))?;
                self.db
                    .merge_cf_opt(&handle, key, operand, &wo)
                    .map_err(|e| ZulufsError::Kv(format!("rmw failed on '{}': {e}", meta.name)))?;
                self.governor
                    .record_logical_bytes((key.len() + operand.len()) as u64);
                let counter = self.get_or_create_merge_counter(cf, key);
                counter.fetch_add(delta_count, Ordering::AcqRel);
                counter
            };

            self.maybe_base_checkpoint_key(&meta, false, key, &pending_deltas)
        })();
        ready(res)
    }

    fn write_batch(&self) -> Self::Batch {
        StagedWriteBatch::default()
    }

    fn commit_batch(
        &self,
        batch: Self::Batch,
        sync_wal: bool,
    ) -> impl Future<Output = Result<()>> + Send {
        let res = (|| {
            if batch.ops.is_empty() {
                return Ok(());
            }

            // Resolve distinct CFs in sorted `CfId` order and acquire per-CF `op_lock.read()`
            // BEFORE opening handles or writing, preventing races with `truncate_cf`/`drop_cf`
            // and 1-in-4096 RMW base-checkpointing without any lock-order inversion.
            let mut metas = BTreeMap::<CfId, CfMeta>::new();
            let mut all_bypass_wal = true;
            for op in &batch.ops {
                let cf_id = match op {
                    StagedBatchOp::Put { cf, .. }
                    | StagedBatchOp::Delete { cf, .. }
                    | StagedBatchOp::Rmw { cf, .. } => *cf,
                };
                if let std::collections::btree_map::Entry::Vacant(e) = metas.entry(cf_id) {
                    let meta = self.cf_meta(cf_id)?;
                    if meta.opts.wal_policy != WalPolicy::BypassWal {
                        all_bypass_wal = false;
                    }
                    e.insert(meta);
                }
            }

            let mut checkpoint_candidates: Vec<(CfId, Vec<u8>, Arc<AtomicU32>)> = Vec::new();
            {
                let _cf_guards: Vec<_> = metas.values().map(|m| m.op_lock.read()).collect();
                for meta in metas.values() {
                    if meta.dropped.load(Ordering::Acquire) {
                        return Err(ZulufsError::ColumnFamilyNotFound(meta.name.clone()));
                    }
                }
                let mut wb = WriteBatch::default();
                let mut tracked = BTreeMap::<(CfId, Vec<u8>), (bool, u32)>::new();
                let mut logical_bytes = 0u64;

                for op in &batch.ops {
                    let (cf_id, key) = match op {
                        StagedBatchOp::Put { cf, key, .. }
                        | StagedBatchOp::Delete { cf, key }
                        | StagedBatchOp::Rmw { cf, key, .. } => (*cf, key),
                    };
                    let meta = &metas[&cf_id];
                    let handle = self
                        .db
                        .cf_handle(&meta.name)
                        .ok_or_else(|| ZulufsError::ColumnFamilyNotFound(meta.name.clone()))?;
                    match op {
                        StagedBatchOp::Put { value, .. } => {
                            wb.put_cf(&handle, key, value);
                            logical_bytes =
                                logical_bytes.saturating_add((key.len() + value.len()) as u64);
                            if self.merge_states.contains_key(&(cf_id, key.clone())) {
                                tracked.entry((cf_id, key.clone())).or_default().0 = true;
                            }
                        }
                        StagedBatchOp::Delete { .. } => {
                            wb.delete_cf(&handle, key);
                            logical_bytes = logical_bytes.saturating_add(key.len() as u64);
                            if self.merge_states.contains_key(&(cf_id, key.clone())) {
                                tracked.entry((cf_id, key.clone())).or_default().0 = true;
                            }
                        }
                        StagedBatchOp::Rmw {
                            op: rmw_op,
                            operand,
                            ..
                        } => {
                            let count = validate_rmw_operand(*rmw_op, operand)?;
                            wb.merge_cf(&handle, key, operand);
                            logical_bytes =
                                logical_bytes.saturating_add((key.len() + operand.len()) as u64);
                            let entry = tracked.entry((cf_id, key.clone())).or_default();
                            entry.1 = entry.1.saturating_add(count);
                        }
                    }
                }

                let wal_policy = if all_bypass_wal {
                    WalPolicy::BypassWal
                } else {
                    WalPolicy::Syncable
                };
                let wo = Self::write_opts_for(wal_policy, sync_wal);

                self.db
                    .write_opt(wb, &wo)
                    .map_err(|e| ZulufsError::Kv(format!("commit_batch failed: {e}")))?;
                self.governor.record_logical_bytes(logical_bytes);

                for ((cf, k), (reset, inc)) in tracked {
                    if reset && let Some(st) = self.merge_states.get(&(cf, k.clone())) {
                        st.store(0, Ordering::Release);
                    }
                    if inc > 0 {
                        let counter = self.get_or_create_merge_counter(cf, &k);
                        counter.fetch_add(inc, Ordering::AcqRel);
                        checkpoint_candidates.push((cf, k, counter));
                    }
                }
            }

            // Trigger automatic base-Put truncation for any RMW key crossing the threshold.
            for (cf, key, counter) in checkpoint_candidates {
                let meta = &metas[&cf];
                self.maybe_base_checkpoint_key(meta, sync_wal, &key, &counter)?;
            }

            Ok(())
        })();
        ready(res)
    }

    fn scan_prefix(
        &self,
        cf: CfId,
        prefix: &[u8],
    ) -> impl Future<Output = Result<Vec<(Bytes, Bytes)>>> + Send {
        let res = (|| {
            let meta = self.cf_meta(cf)?;
            let _cf_read = meta.op_lock.read();
            if meta.dropped.load(Ordering::Acquire) {
                return Err(ZulufsError::ColumnFamilyNotFound(meta.name.clone()));
            }
            let handle = self
                .db
                .cf_handle(&meta.name)
                .ok_or_else(|| ZulufsError::ColumnFamilyNotFound(meta.name.clone()))?;

            let mut results = Vec::new();
            let mode = if prefix.is_empty() {
                IteratorMode::Start
            } else {
                IteratorMode::From(prefix, Direction::Forward)
            };
            for item in self.db.iterator_cf(&handle, mode) {
                let (k, v) = item.map_err(|e| {
                    ZulufsError::Kv(format!("scan_prefix failed on '{}': {e}", meta.name))
                })?;
                if !k.starts_with(prefix) {
                    break;
                }
                results.push((Bytes::copy_from_slice(&k), Bytes::copy_from_slice(&v)));
            }
            Ok(results)
        })();
        ready(res)
    }

    fn register_compaction_filter(&self, cf: CfId, filter: Arc<dyn KvCompactionFilter>) {
        if let Ok(meta) = self.cf_meta(cf) {
            *meta.filter_slot.write() = Some(filter);
        }
    }

    /// Dynamically throttles background compaction rate via [`DynamicCompactionGovernor`].
    ///
    /// Positive limits at or below `compaction_governor.throttle_threshold_bps` pause durable CF
    /// auto-compactions (subject to the L0 emergency safety valve); `0` or higher limits resume.
    fn set_compaction_rate_limit_bytes_per_sec(&self, bytes_per_sec: i64) -> Result<()> {
        if bytes_per_sec < 0 {
            return Err(ZulufsError::InvalidArgument(format!(
                "compaction rate limit must be non-negative, got {bytes_per_sec}"
            )));
        }
        let max_l0 = self.max_durable_l0_files();
        let _ = self
            .governor
            .set_rate_limit_and_evaluate(bytes_per_sec, max_l0, |paused| {
                self.apply_durable_compaction_pause(paused)
            })?;
        Ok(())
    }

    fn notify_foreground_io_pressure(
        &self,
        in_flight_writes: u32,
        in_flight_reads: u32,
    ) -> Result<()> {
        let _ = self.update_foreground_io_pressure(in_flight_writes, in_flight_reads)?;
        Ok(())
    }

    fn latest_sequence_number(&self) -> u64 {
        self.db.latest_sequence_number()
    }

    fn flush_cf(&self, cf: CfId) -> impl Future<Output = Result<()>> + Send {
        let res = (|| {
            let meta = self.cf_meta(cf)?;
            let _cf_read = meta.op_lock.read();
            if meta.dropped.load(Ordering::Acquire) {
                return Err(ZulufsError::ColumnFamilyNotFound(meta.name.clone()));
            }
            let handle = self
                .db
                .cf_handle(&meta.name)
                .ok_or_else(|| ZulufsError::ColumnFamilyNotFound(meta.name.clone()))?;
            self.db
                .flush_cf(&handle)
                .map_err(|e| ZulufsError::Kv(format!("flush_cf '{}' failed: {e}", meta.name)))
        })();
        ready(res)
    }

    fn compact_cf(&self, cf: CfId) -> impl Future<Output = Result<()>> + Send {
        let res = (|| {
            let meta = self.cf_meta(cf)?;
            let _cf_read = meta.op_lock.read();
            if meta.dropped.load(Ordering::Acquire) {
                return Err(ZulufsError::ColumnFamilyNotFound(meta.name.clone()));
            }
            let handle = self
                .db
                .cf_handle(&meta.name)
                .ok_or_else(|| ZulufsError::ColumnFamilyNotFound(meta.name.clone()))?;
            self.db
                .flush_cf(&handle)
                .map_err(|e| ZulufsError::Kv(format!("flush before compact failed: {e}")))?;
            self.db
                .compact_range_cf(&handle, None::<&[u8]>, None::<&[u8]>);
            Ok(())
        })();
        ready(res)
    }

    fn export_cfs_snapshot(
        &self,
        cfs: &[CfId],
    ) -> Result<Box<dyn Iterator<Item = Result<SnapshotRecord>> + Send>> {
        sst_ingest::export_cfs_snapshot_impl(self, cfs)
    }

    fn import_cfs_snapshot(
        &self,
        cfs: &[CfId],
        stream: &mut dyn Iterator<Item = Result<SnapshotRecord>>,
    ) -> Result<()> {
        sst_ingest::import_cfs_snapshot_impl(self, cfs, stream)
    }
}

impl RocksDbEngine {
    fn write_point(&self, cf: CfId, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        let meta = self.cf_meta(cf)?;
        let _cf_read = meta.op_lock.read();
        if meta.dropped.load(Ordering::Acquire) {
            return Err(ZulufsError::ColumnFamilyNotFound(meta.name.clone()));
        }
        let handle = self
            .db
            .cf_handle(&meta.name)
            .ok_or_else(|| ZulufsError::ColumnFamilyNotFound(meta.name.clone()))?;
        let wo = Self::write_opts_for(meta.opts.wal_policy, false);
        match value {
            Some(val) => {
                self.db
                    .put_cf_opt(&handle, key, val, &wo)
                    .map_err(|e| ZulufsError::Kv(format!("put failed on '{}': {e}", meta.name)))?;
                self.governor
                    .record_logical_bytes((key.len() + val.len()) as u64);
            }
            None => {
                self.db.delete_cf_opt(&handle, key, &wo).map_err(|e| {
                    ZulufsError::Kv(format!("delete failed on '{}': {e}", meta.name))
                })?;
                self.governor.record_logical_bytes(key.len() as u64);
            }
        }
        if let Some(counter) = self.merge_states.get(&(cf, key.to_vec())) {
            counter.store(0, Ordering::Release);
        }
        Ok(())
    }
}

impl DirIndexStore for RocksDbEngine {
    fn get_dentry(
        &self,
        dir_cf: CfId,
        parent: InodeId,
        hash16: u16,
        name: &[u8],
    ) -> impl Future<Output = Result<Option<DirEntry>>> + Send {
        let key = encode_dentry_key(parent, hash16, name);
        let fut = self.get_with_fast_path(dir_cf, &key);
        async move {
            match fut.await? {
                Some(bytes) => Ok(Some(DirEntry::decode(&bytes)?)),
                None => Ok(None),
            }
        }
    }

    fn list_dir(
        &self,
        dir_cf: CfId,
        parent: InodeId,
        hash_range: RangeInclusive<u16>,
        cursor: u64,
        limit: usize,
    ) -> impl Future<Output = Result<DirPage>> + Send {
        let meta = match self.cf_meta(dir_cf) {
            Ok(m) => m,
            Err(e) => return RocksDbListDirFuture::Ready(Some(Err(e))),
        };
        let (seek_hash, collector) = match DirPageCollector::new(parent, &hash_range, cursor, limit)
        {
            Ok(Some(pair)) => pair,
            Ok(None) => {
                return RocksDbListDirFuture::Ready(Some(Ok(DirPageCollector::empty_page())));
            }
            Err(e) => return RocksDbListDirFuture::Ready(Some(Err(e))),
        };

        let start_key = encode_dentry_hash_prefix(parent, seek_hash);
        let (tx, rx) = oneshot::channel();
        let job = SstPoolJob::ListDir {
            db: Arc::clone(&self.db),
            op_lock: Arc::clone(&meta.op_lock),
            dropped: Arc::clone(&meta.dropped),
            cf_name: meta.name,
            is_dir_index: meta.opts.kind == CfKind::DirIndex,
            start_key,
            collector,
            reply: tx,
        };
        match self.sst_pool.submit(job) {
            Ok(()) => RocksDbListDirFuture::Offloaded(rx),
            Err(err) => RocksDbListDirFuture::Ready(Some(Err(err))),
        }
    }
}
