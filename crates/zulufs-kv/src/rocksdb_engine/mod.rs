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

pub mod merge_ops;
mod sst_ingest;

use std::collections::{HashMap, VecDeque};
use std::future::{Future, ready};
use std::io::Write as _;
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::thread::{self, JoinHandle};

use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::{Condvar, Mutex, RwLock};
use rocksdb::{
    BlockBasedOptions, Cache, ColumnFamilyDescriptor, CompactionDecision, DBCompressionType,
    DBWithThreadMode, Direction, ErrorKind, IteratorMode, MultiThreaded, Options, ReadOptions,
    ReadTier, SliceTransform, WriteBatch, WriteBufferManager, WriteOptions,
};
use tokio::sync::oneshot;
use zulufs_common::{CfId, DirEntry, InodeId, Result, ZulufsError};

use crate::snapshot::SnapshotRecord;
use crate::traits::{
    CachePrio, CfKind, CfOptions, DEFAULT_MERGE_CHECKPOINT_INTERVAL, DirIndexStore, DirPage,
    DirPageCollector, KvCompactionFilter, KvEngine, KvWriteBatch, RmwOp, WalPolicy,
    decode_dentry_key, encode_dentry_hash_prefix, encode_dentry_key, validate_rmw_operand,
};

type RocksDb = DBWithThreadMode<MultiThreaded>;
type FilterSlot = Arc<RwLock<Option<Arc<dyn KvCompactionFilter>>>>;
type TrackedMergeKey = ((CfId, Vec<u8>), Arc<KeyMergeState>);

const CF_CATALOG_FILENAME: &str = "zulufs_cf_catalog.bin";
const CF_CATALOG_MAGIC: [u8; 4] = *b"ZCFC";
const CF_CATALOG_VERSION: u16 = 1;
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
        }
    }
}

#[derive(Debug, Clone)]
struct PersistedCfEntry {
    id: u32,
    name: String,
    opts: CfOptions,
}

#[derive(Debug, Clone, Default)]
struct PersistedCfCatalog {
    next_cf_id: u32,
    cfs: Vec<PersistedCfEntry>,
}

impl PersistedCfCatalog {
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&CF_CATALOG_MAGIC);
        out.extend_from_slice(&CF_CATALOG_VERSION.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&self.next_cf_id.to_le_bytes());
        out.extend_from_slice(&(self.cfs.len() as u32).to_le_bytes());
        for entry in &self.cfs {
            out.extend_from_slice(&entry.id.to_le_bytes());
            out.push(match entry.opts.kind {
                CfKind::PointKv => 0,
                CfKind::DirIndex => 1,
            });
            out.push(match entry.opts.wal_policy {
                WalPolicy::Syncable => 0,
                WalPolicy::BypassWal => 1,
            });
            out.push(match entry.opts.cache_priority {
                CachePrio::HighPinMeta => 0,
                CachePrio::IsolatedPayload => 1,
            });
            out.push(u8::from(entry.opts.ttl_fast_drop));
            let name_bytes = entry.name.as_bytes();
            out.extend_from_slice(&(name_bytes.len() as u32).to_le_bytes());
            out.extend_from_slice(name_bytes);
        }
        let crc = crc32c::crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() < 20 {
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
        if body[0..4] != CF_CATALOG_MAGIC {
            return Err(ZulufsError::Codec("invalid CF catalog magic".to_owned()));
        }
        let version = u16::from_le_bytes(body[4..6].try_into().expect("len 2"));
        if version != CF_CATALOG_VERSION {
            return Err(ZulufsError::Codec(format!(
                "unsupported CF catalog version {version}"
            )));
        }
        let next_cf_id = u32::from_le_bytes(body[8..12].try_into().expect("len 4"));
        let count = u32::from_le_bytes(body[12..16].try_into().expect("len 4")) as usize;
        let mut pos = 16usize;
        let mut cfs = Vec::with_capacity(count);
        for _ in 0..count {
            let hdr = body.get(pos..pos + 12).ok_or_else(|| {
                ZulufsError::Codec("truncated CF catalog entry header".to_owned())
            })?;
            let id = u32::from_le_bytes(hdr[0..4].try_into().expect("len 4"));
            let kind = match hdr[4] {
                0 => CfKind::PointKv,
                1 => CfKind::DirIndex,
                other => {
                    return Err(ZulufsError::Codec(format!(
                        "unknown CfKind tag {other} in catalog"
                    )));
                }
            };
            let wal_policy = match hdr[5] {
                0 => WalPolicy::Syncable,
                1 => WalPolicy::BypassWal,
                other => {
                    return Err(ZulufsError::Codec(format!(
                        "unknown WalPolicy tag {other} in catalog"
                    )));
                }
            };
            let cache_priority = match hdr[6] {
                0 => CachePrio::HighPinMeta,
                1 => CachePrio::IsolatedPayload,
                other => {
                    return Err(ZulufsError::Codec(format!(
                        "unknown CachePrio tag {other} in catalog"
                    )));
                }
            };
            let ttl_fast_drop = hdr[7] != 0;
            let name_len = u32::from_le_bytes(hdr[8..12].try_into().expect("len 4")) as usize;
            pos += 12;
            let name_raw = body.get(pos..pos + name_len).ok_or_else(|| {
                ZulufsError::Codec("truncated CF catalog entry name".to_owned())
            })?;
            let name = std::str::from_utf8(name_raw)
                .map_err(|e| ZulufsError::Codec(format!("invalid UTF-8 CF name: {e}")))?
                .to_owned();
            pos += name_len;
            cfs.push(PersistedCfEntry {
                id,
                name,
                opts: CfOptions {
                    kind,
                    wal_policy,
                    cache_priority,
                    ttl_fast_drop,
                },
            });
        }
        Ok(Self { next_cf_id, cfs })
    }
}

#[derive(Clone)]
pub(crate) struct CfMeta {
    pub(crate) id: CfId,
    pub(crate) name: String,
    pub(crate) opts: CfOptions,
    pub(crate) filter_slot: FilterSlot,
}

struct KeyMergeState {
    lock: RwLock<()>,
    pending_deltas: AtomicU32,
}

impl KeyMergeState {
    fn new() -> Self {
        Self {
            lock: RwLock::new(()),
            pending_deltas: AtomicU32::new(0),
        }
    }
}

struct SstReadJob {
    db: Arc<RocksDb>,
    cf_name: String,
    key: Vec<u8>,
    reply: oneshot::Sender<Result<Option<Bytes>>>,
}

struct BoundedQueueState {
    queue: VecDeque<SstReadJob>,
    shutdown: bool,
}

struct BoundedSstQueue {
    state: Mutex<BoundedQueueState>,
    not_empty: Condvar,
    not_full: Condvar,
    capacity: usize,
}

impl BoundedSstQueue {
    fn new(capacity: usize) -> Self {
        Self {
            state: Mutex::new(BoundedQueueState {
                queue: VecDeque::with_capacity(capacity.min(1024)),
                shutdown: false,
            }),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
            capacity: capacity.max(1),
        }
    }

    fn submit(&self, job: SstReadJob) -> Result<()> {
        let mut state = self.state.lock();
        while state.queue.len() >= self.capacity && !state.shutdown {
            self.not_full.wait(&mut state);
        }
        if state.shutdown {
            return Err(ZulufsError::Kv(
                "SST reader pool is shutting down".to_owned(),
            ));
        }
        state.queue.push_back(job);
        self.not_empty.notify_one();
        Ok(())
    }

    fn pop(&self) -> Option<SstReadJob> {
        let mut state = self.state.lock();
        loop {
            if let Some(job) = state.queue.pop_front() {
                self.not_full.notify_one();
                return Some(job);
            }
            if state.shutdown {
                return None;
            }
            self.not_empty.wait(&mut state);
        }
    }

    fn shutdown(&self) {
        let mut state = self.state.lock();
        state.shutdown = true;
        self.not_empty.notify_all();
        self.not_full.notify_all();
    }
}

/// Dedicated per-engine bounded `std::thread` pool for cold SST disk reads (ADR-0001).
struct SstReaderPool {
    queue: Arc<BoundedSstQueue>,
    workers: Vec<JoinHandle<()>>,
}

impl SstReaderPool {
    fn new(thread_count: usize, queue_capacity: usize) -> Result<Self> {
        let count = thread_count.max(1);
        let queue = Arc::new(BoundedSstQueue::new(queue_capacity));
        let mut workers = Vec::with_capacity(count);
        for idx in 0..count {
            let q = Arc::clone(&queue);
            let handle = thread::Builder::new()
                .name(format!("zulufs-sst-rdr-{idx}"))
                .spawn(move || {
                    while let Some(job) = q.pop() {
                        let res = match job.db.cf_handle(&job.cf_name) {
                            Some(cf) => match job.db.get_pinned_cf(&cf, &job.key) {
                                Ok(Some(pinned)) => Ok(Some(Bytes::copy_from_slice(&pinned))),
                                Ok(None) => Ok(None),
                                Err(e) => Err(ZulufsError::Kv(format!(
                                    "cold SST read failed on CF '{}': {e}",
                                    job.cf_name
                                ))),
                            },
                            None => Err(ZulufsError::ColumnFamilyNotFound(job.cf_name)),
                        };
                        let _ = job.reply.send(res);
                    }
                })?;
            workers.push(handle);
        }
        Ok(Self { queue, workers })
    }

    fn submit(&self, job: SstReadJob) -> Result<()> {
        self.queue.submit(job)
    }
}

impl Drop for SstReaderPool {
    fn drop(&mut self) {
        self.queue.shutdown();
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

enum StagedOp {
    Put {
        cf: CfId,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        cf: CfId,
        key: Vec<u8>,
    },
    Rmw {
        cf: CfId,
        key: Vec<u8>,
        op: RmwOp,
        operand: Vec<u8>,
    },
}

/// Unified cross-CF atomic write batch for [`RocksDbEngine`].
#[derive(Default)]
pub struct RocksDbWriteBatch {
    ops: Vec<StagedOp>,
}

impl KvWriteBatch for RocksDbWriteBatch {
    fn put(&mut self, cf: CfId, key: &[u8], value: &[u8]) {
        self.ops.push(StagedOp::Put {
            cf,
            key: key.to_vec(),
            value: value.to_vec(),
        });
    }

    fn delete(&mut self, cf: CfId, key: &[u8]) {
        self.ops.push(StagedOp::Delete {
            cf,
            key: key.to_vec(),
        });
    }

    fn rmw(&mut self, cf: CfId, key: &[u8], op: RmwOp, operand: &[u8]) {
        self.ops.push(StagedOp::Rmw {
            cf,
            key: key.to_vec(),
            op,
            operand: operand.to_vec(),
        });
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
    meta_block_cache: Mutex<Cache>,
    payload_block_cache: Mutex<Cache>,
    cfs_by_id: DashMap<CfId, CfMeta>,
    cf_ids_by_name: DashMap<String, CfId>,
    next_cf_id: AtomicU32,
    cf_lifecycle_lock: Mutex<()>,
    merge_states: DashMap<(CfId, Vec<u8>), Arc<KeyMergeState>>,
    compaction_rate_limit: AtomicI64,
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
            db_opts.set_ratelimiter(config.compaction_rate_limit_bytes_per_sec, 100_000, 10);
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
            );
            descriptors.push(ColumnFamilyDescriptor::new(name.clone(), cf_opts));
            opened_metas.push(CfMeta {
                id: cf_id,
                name,
                opts,
                filter_slot,
            });
        }

        let db = RocksDb::open_cf_descriptors(&db_opts, &path, descriptors)
            .map_err(|e| ZulufsError::Kv(format!("RocksDB open failed: {e}")))?;
        let sst_pool =
            SstReaderPool::new(config.sst_reader_threads, config.sst_reader_queue_capacity)?;

        let cfs_by_id = DashMap::new();
        let cf_ids_by_name = DashMap::new();
        for meta in opened_metas {
            cf_ids_by_name.insert(meta.name.clone(), meta.id);
            cfs_by_id.insert(meta.id, meta);
        }

        let next_cf_id = persisted.next_cf_id.max(max_id.saturating_add(1)).max(1);
        let rate_limit = config.compaction_rate_limit_bytes_per_sec;

        let engine = Self {
            path,
            db: Arc::new(db),
            config,
            meta_block_cache: Mutex::new(meta_block_cache),
            payload_block_cache: Mutex::new(payload_block_cache),
            cfs_by_id,
            cf_ids_by_name,
            next_cf_id: AtomicU32::new(next_cf_id),
            cf_lifecycle_lock: Mutex::new(()),
            merge_states: DashMap::new(),
            sst_pool,
            compaction_rate_limit: AtomicI64::new(rate_limit),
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

    /// Returns the currently configured compaction rate limit in bytes/sec.
    pub fn compaction_rate_limit_bytes_per_sec(&self) -> i64 {
        self.compaction_rate_limit.load(Ordering::Relaxed)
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

    /// Directly returns the concrete [`RocksDbGetFuture`] for callers inspecting sync fast-path polling.
    pub fn get_future(&self, cf: CfId, key: &[u8]) -> RocksDbGetFuture {
        self.get_with_fast_path(cf, key)
    }

    fn build_cf_options_raw(
        cf_id: CfId,
        opts: CfOptions,
        filter_slot: FilterSlot,
        meta_block_cache: &Cache,
        payload_block_cache: &Cache,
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
        let encoded = catalog.encode();

        let tmp_path = self.path.join(format!("{CF_CATALOG_FILENAME}.tmp"));
        let mut file = std::fs::File::create(&tmp_path)?;
        file.write_all(&encoded)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp_path, Self::catalog_path(&self.path))?;
        Ok(())
    }

    fn clear_merge_states_for_cf(&self, cf: CfId) {
        self.merge_states.retain(|(id, _), _| *id != cf);
    }

    fn get_or_create_merge_state(&self, cf: CfId, key: &[u8]) -> Arc<KeyMergeState> {
        if let Some(existing) = self.merge_states.get(&(cf, key.to_vec())) {
            return Arc::clone(existing.value());
        }
        Arc::clone(
            self.merge_states
                .entry((cf, key.to_vec()))
                .or_insert_with(|| Arc::new(KeyMergeState::new()))
                .value(),
        )
    }

    fn maybe_base_checkpoint_key(
        &self,
        cf: CfId,
        cf_name: &str,
        wal_policy: WalPolicy,
        sync_wal: bool,
        key: &[u8],
        state: &KeyMergeState,
    ) -> Result<()> {
        let interval = self.config.merge_checkpoint_interval.max(1);
        if state.pending_deltas.load(Ordering::Acquire) < interval {
            return Ok(());
        }
        let _write_guard = state.lock.write();
        if state.pending_deltas.load(Ordering::Acquire) < interval {
            return Ok(());
        }
        let handle = self
            .db
            .cf_handle(cf_name)
            .ok_or_else(|| ZulufsError::ColumnFamilyNotFound(cf_name.to_owned()))?;
        if let Some(full_val) = self
            .db
            .get_cf(&handle, key)
            .map_err(|e| ZulufsError::Kv(format!("base-checkpoint read failed: {e}")))?
        {
            let wo = Self::write_opts_for(wal_policy, sync_wal);
            self.db
                .put_cf_opt(&handle, key, &full_val, &wo)
                .map_err(|e| ZulufsError::Kv(format!("base-checkpoint put failed: {e}")))?;
        }
        state.pending_deltas.store(0, Ordering::Release);
        self.merge_checkpoints_executed
            .fetch_add(1, Ordering::Relaxed);
        let _ = cf;
        Ok(())
    }

    pub(crate) fn truncate_cf_sync(&self, cf: CfId) -> Result<()> {
        let _lifecycle = self.cf_lifecycle_lock.lock();
        let meta = self.cf_meta(cf)?;
        self.db
            .drop_cf(&meta.name)
            .map_err(|e| ZulufsError::Kv(format!("truncate_cf drop '{}' failed: {e}", meta.name)))?;
        let cf_opts = {
            let meta_cache = self.meta_block_cache.lock();
            let payload_cache = self.payload_block_cache.lock();
            Self::build_cf_options_raw(
                meta.id,
                meta.opts,
                Arc::clone(&meta.filter_slot),
                &meta_cache,
                &payload_cache,
            )
        };
        self.db
            .create_cf(&meta.name, &cf_opts)
            .map_err(|e| {
                ZulufsError::Kv(format!("truncate_cf create '{}' failed: {e}", meta.name))
            })?;
        self.clear_merge_states_for_cf(cf);
        Ok(())
    }

    /// Probes `BlockCache`/`MemTable` synchronously; offloads ONLY `ErrorKind::Incomplete` misses.
    fn get_with_fast_path(&self, cf: CfId, key: &[u8]) -> RocksDbGetFuture {
        let meta = match self.cf_meta(cf) {
            Ok(m) => m,
            Err(e) => return RocksDbGetFuture::Ready(Some(Err(e))),
        };
        let handle = match self.db.cf_handle(&meta.name) {
            Some(h) => h,
            None => {
                return RocksDbGetFuture::Ready(Some(Err(ZulufsError::ColumnFamilyNotFound(
                    meta.name,
                ))));
            }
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
                self.cold_sst_offloads.fetch_add(1, Ordering::Relaxed);
                let (tx, rx) = oneshot::channel();
                let job = SstReadJob {
                    db: Arc::clone(&self.db),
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
    type Batch = RocksDbWriteBatch;

    fn create_cf(
        &self,
        name: &str,
        opts: CfOptions,
    ) -> impl Future<Output = Result<CfId>> + Send {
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
                )
            };
            self.db
                .create_cf(name, &cf_opts)
                .map_err(|e| ZulufsError::Kv(format!("create_cf '{name}' failed: {e}")))?;

            let meta = CfMeta {
                id,
                name: name.to_owned(),
                opts,
                filter_slot,
            };
            self.cfs_by_id.insert(id, meta);
            self.cf_ids_by_name.insert(name.to_owned(), id);
            self.persist_catalog_locked()?;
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
            self.db
                .drop_cf(&meta.name)
                .map_err(|e| ZulufsError::Kv(format!("drop_cf '{}' failed: {e}", meta.name)))?;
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
        let res = (|| {
            let meta = self.cf_meta(cf)?;
            let handle = self
                .db
                .cf_handle(&meta.name)
                .ok_or_else(|| ZulufsError::ColumnFamilyNotFound(meta.name.clone()))?;
            let wo = Self::write_opts_for(meta.opts.wal_policy, false);

            // Hot point records never populate `merge_states`; only serialize against a key that
            // has active bitmap `rmw` merge-checkpoint tracking.
            if let Some(merge_state) = self
                .merge_states
                .get(&(cf, key.to_vec()))
                .map(|e| Arc::clone(e.value()))
            {
                let _guard = merge_state.lock.write();
                self.db
                    .put_cf_opt(&handle, key, value, &wo)
                    .map_err(|e| ZulufsError::Kv(format!("put failed on '{}': {e}", meta.name)))?;
                merge_state.pending_deltas.store(0, Ordering::Release);
            } else {
                self.db
                    .put_cf_opt(&handle, key, value, &wo)
                    .map_err(|e| ZulufsError::Kv(format!("put failed on '{}': {e}", meta.name)))?;
            }
            Ok(())
        })();
        ready(res)
    }

    fn delete(&self, cf: CfId, key: &[u8]) -> impl Future<Output = Result<()>> + Send {
        let res = (|| {
            let meta = self.cf_meta(cf)?;
            let handle = self
                .db
                .cf_handle(&meta.name)
                .ok_or_else(|| ZulufsError::ColumnFamilyNotFound(meta.name.clone()))?;
            let wo = Self::write_opts_for(meta.opts.wal_policy, false);

            if let Some(merge_state) = self
                .merge_states
                .get(&(cf, key.to_vec()))
                .map(|e| Arc::clone(e.value()))
            {
                let _guard = merge_state.lock.write();
                self.db
                    .delete_cf_opt(&handle, key, &wo)
                    .map_err(|e| {
                        ZulufsError::Kv(format!("delete failed on '{}': {e}", meta.name))
                    })?;
                merge_state.pending_deltas.store(0, Ordering::Release);
            } else {
                self.db
                    .delete_cf_opt(&handle, key, &wo)
                    .map_err(|e| {
                        ZulufsError::Kv(format!("delete failed on '{}': {e}", meta.name))
                    })?;
            }
            Ok(())
        })();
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
            let handle = self
                .db
                .cf_handle(&meta.name)
                .ok_or_else(|| ZulufsError::ColumnFamilyNotFound(meta.name.clone()))?;
            let wo = Self::write_opts_for(meta.opts.wal_policy, false);
            let merge_state = self.get_or_create_merge_state(cf, key);

            {
                let _read_guard = merge_state.lock.read();
                self.db
                    .merge_cf_opt(&handle, key, operand, &wo)
                    .map_err(|e| ZulufsError::Kv(format!("rmw failed on '{}': {e}", meta.name)))?;
                merge_state
                    .pending_deltas
                    .fetch_add(delta_count, Ordering::AcqRel);
            }

            self.maybe_base_checkpoint_key(
                cf,
                &meta.name,
                meta.opts.wal_policy,
                false,
                key,
                &merge_state,
            )?;
            Ok(())
        })();
        ready(res)
    }

    fn write_batch(&self) -> Self::Batch {
        RocksDbWriteBatch::default()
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

            // Pre-validate all target CFs and RMW operands, and collect any tracked merge keys
            // so we acquire their read locks in deterministic sorted order (deadlock-free).
            let mut metas = HashMap::<CfId, CfMeta>::new();
            let mut all_bypass_wal = true;
            let mut delta_counts = Vec::with_capacity(batch.ops.len());
            let mut locked_keys = Vec::<(CfId, Vec<u8>)>::new();
            let mut rmw_increments = Vec::<(CfId, Vec<u8>, u32)>::new();
            let mut reset_keys = Vec::<(CfId, Vec<u8>)>::new();

            for op in &batch.ops {
                let (cf_id, key) = match op {
                    StagedOp::Put { cf, key, .. }
                    | StagedOp::Delete { cf, key }
                    | StagedOp::Rmw { cf, key, .. } => (*cf, key),
                };
                let meta = if let Some(m) = metas.get(&cf_id) {
                    m
                } else {
                    let m = self.cf_meta(cf_id)?;
                    metas.entry(cf_id).or_insert(m)
                };
                if meta.opts.wal_policy != WalPolicy::BypassWal {
                    all_bypass_wal = false;
                }
                match op {
                    StagedOp::Rmw {
                        op: rmw_op,
                        operand,
                        ..
                    } => {
                        let count = validate_rmw_operand(*rmw_op, operand)?;
                        delta_counts.push(count);
                        locked_keys.push((cf_id, key.clone()));
                        rmw_increments.push((cf_id, key.clone(), count));
                    }
                    StagedOp::Put { .. } | StagedOp::Delete { .. } => {
                        delta_counts.push(0);
                        if self.merge_states.contains_key(&(cf_id, key.clone())) {
                            locked_keys.push((cf_id, key.clone()));
                            reset_keys.push((cf_id, key.clone()));
                        }
                    }
                }
            }

            locked_keys.sort();
            locked_keys.dedup();
            let merge_state_refs: Vec<TrackedMergeKey> = locked_keys
                .into_iter()
                .map(|(cf, k)| {
                    let st = self.get_or_create_merge_state(cf, &k);
                    ((cf, k), st)
                })
                .collect();

            // Build native RocksDB WriteBatch spanning all referenced CFs.
            let mut wb = WriteBatch::default();
            for op in &batch.ops {
                match op {
                    StagedOp::Put { cf, key, value } => {
                        let cf_name = &metas[cf].name;
                        let handle = self
                            .db
                            .cf_handle(cf_name)
                            .ok_or_else(|| ZulufsError::ColumnFamilyNotFound(cf_name.clone()))?;
                        wb.put_cf(&handle, key, value);
                    }
                    StagedOp::Delete { cf, key } => {
                        let cf_name = &metas[cf].name;
                        let handle = self
                            .db
                            .cf_handle(cf_name)
                            .ok_or_else(|| ZulufsError::ColumnFamilyNotFound(cf_name.clone()))?;
                        wb.delete_cf(&handle, key);
                    }
                    StagedOp::Rmw {
                        cf, key, operand, ..
                    } => {
                        let cf_name = &metas[cf].name;
                        let handle = self
                            .db
                            .cf_handle(cf_name)
                            .ok_or_else(|| ZulufsError::ColumnFamilyNotFound(cf_name.clone()))?;
                        wb.merge_cf(&handle, key, operand);
                    }
                }
            }

            let wal_policy = if all_bypass_wal {
                WalPolicy::BypassWal
            } else {
                WalPolicy::Syncable
            };
            let wo = Self::write_opts_for(wal_policy, sync_wal);

            {
                let _guards: Vec<_> = merge_state_refs
                    .iter()
                    .map(|(_, st)| st.lock.read())
                    .collect();
                self.db
                    .write_opt(wb, &wo)
                    .map_err(|e| ZulufsError::Kv(format!("commit_batch failed: {e}")))?;
                for (cf, k) in &reset_keys {
                    if let Some(st) = self.merge_states.get(&(*cf, k.clone())) {
                        st.pending_deltas.store(0, Ordering::Release);
                    }
                }
                for (cf, k, count) in &rmw_increments {
                    if let Some(st) = self.merge_states.get(&(*cf, k.clone())) {
                        st.pending_deltas.fetch_add(*count, Ordering::AcqRel);
                    }
                }
            }

            // Trigger automatic base-Put truncation for any RMW key crossing the threshold.
            for ((cf, key), state) in merge_state_refs {
                let meta = &metas[&cf];
                self.maybe_base_checkpoint_key(
                    cf,
                    &meta.name,
                    meta.opts.wal_policy,
                    sync_wal,
                    &key,
                    &state,
                )?;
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

    fn set_compaction_rate_limit_bytes_per_sec(&self, bytes_per_sec: i64) -> Result<()> {
        if bytes_per_sec < 0 {
            return Err(ZulufsError::InvalidArgument(format!(
                "compaction rate limit must be non-negative, got {bytes_per_sec}"
            )));
        }
        self.compaction_rate_limit
            .store(bytes_per_sec, Ordering::Relaxed);
        Ok(())
    }

    fn latest_sequence_number(&self) -> u64 {
        self.db.latest_sequence_number()
    }

    fn flush_cf(&self, cf: CfId) -> impl Future<Output = Result<()>> + Send {
        let res = (|| {
            let meta = self.cf_meta(cf)?;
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
        let res = (|| {
            let meta = self.cf_meta(dir_cf)?;
            let handle = self
                .db
                .cf_handle(&meta.name)
                .ok_or_else(|| ZulufsError::ColumnFamilyNotFound(meta.name.clone()))?;
            if hash_range.is_empty() || limit == 0 {
                return Ok(DirPage {
                    entries: Vec::new(),
                    next_cursor: None,
                });
            }
            let (seek_hash, mut collector) = DirPageCollector::new(&hash_range, cursor, limit)?;
            if seek_hash > *hash_range.end() {
                return Ok(DirPage {
                    entries: Vec::new(),
                    next_cursor: None,
                });
            }

            let start_key = encode_dentry_hash_prefix(parent, seek_hash);
            let mut read_opts = ReadOptions::default();
            if meta.opts.kind == CfKind::DirIndex {
                read_opts.set_prefix_same_as_start(true);
            }

            let iter = self.db.iterator_cf_opt(
                &handle,
                read_opts,
                IteratorMode::From(&start_key, Direction::Forward),
            );
            for item in iter {
                let (k, v) = item.map_err(|e| {
                    ZulufsError::Kv(format!("list_dir iter failed on '{}': {e}", meta.name))
                })?;
                let Some((key_parent, key_hash, key_name)) = decode_dentry_key(&k) else {
                    break;
                };
                if key_parent != parent || key_hash > *hash_range.end() {
                    break;
                }
                if !collector.push(key_hash, key_name, &v)? {
                    break;
                }
            }
            Ok(collector.finish())
        })();
        ready(res)
    }
}
