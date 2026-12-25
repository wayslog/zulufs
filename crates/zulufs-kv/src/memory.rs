//! Deterministic in-memory `MemoryEngine` implementing [`KvEngine`] and [`DirIndexStore`].
//!
//! Backed by `DashMap` dynamic column families with `BTreeMap` ordered keys, an atomic cross-CF
//! write-batch commit lock, identical `SliceSegMeta`/`PurgedInodeBitmap` `rmw` merge semantics,
//! `compact_cf` compaction-filter invocation, and CF-scoped snapshot export/import.

use std::collections::{BTreeMap, HashMap};
use std::future::{Future, ready};
use std::ops::{Bound, RangeInclusive};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU32, AtomicU64, Ordering};

use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use zulufs_common::{CfId, DirEntry, InodeId, Result, ZulufsError};

use crate::snapshot::SnapshotRecord;
use crate::traits::{
    CfOptions, DEFAULT_MERGE_CHECKPOINT_INTERVAL, DirIndexStore, DirPage, DirPageCollector,
    KvCompactionFilter, KvEngine, KvWriteBatch, RmwOp, apply_rmw_to_value, decode_dentry_key,
    encode_dentry_hash_prefix, encode_dentry_key, validate_rmw_operand,
};

struct MemoryCf {
    id: CfId,
    name: String,
    opts: CfOptions,
    data: RwLock<BTreeMap<Vec<u8>, Bytes>>,
    filter: RwLock<Option<Arc<dyn KvCompactionFilter>>>,
    rmw_deltas: DashMap<Vec<u8>, u32>,
}

enum BatchOp {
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

/// Atomic cross-CF write batch for [`MemoryEngine`].
#[derive(Default)]
pub struct MemoryWriteBatch {
    ops: Vec<BatchOp>,
}

impl KvWriteBatch for MemoryWriteBatch {
    fn put(&mut self, cf: CfId, key: &[u8], value: &[u8]) {
        self.ops.push(BatchOp::Put {
            cf,
            key: key.to_vec(),
            value: value.to_vec(),
        });
    }

    fn delete(&mut self, cf: CfId, key: &[u8]) {
        self.ops.push(BatchOp::Delete {
            cf,
            key: key.to_vec(),
        });
    }

    fn rmw(&mut self, cf: CfId, key: &[u8], op: RmwOp, operand: &[u8]) {
        self.ops.push(BatchOp::Rmw {
            cf,
            key: key.to_vec(),
            op,
            operand: operand.to_vec(),
        });
    }
}

/// Deterministic in-memory `KvEngine + DirIndexStore` for unit, contract, and chaos testing.
pub struct MemoryEngine {
    cfs_by_id: DashMap<CfId, Arc<MemoryCf>>,
    cf_ids_by_name: DashMap<String, CfId>,
    next_cf_id: AtomicU32,
    seq: AtomicU64,
    commit_lock: Mutex<()>,
    compaction_rate_limit: AtomicI64,
    merge_checkpoint_interval: u32,
    merge_checkpoints_executed: AtomicU64,
}

impl Default for MemoryEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryEngine {
    /// Creates an empty [`MemoryEngine`] with `DEFAULT_MERGE_CHECKPOINT_INTERVAL` (`4,096`).
    pub fn new() -> Self {
        Self::with_merge_checkpoint_interval(DEFAULT_MERGE_CHECKPOINT_INTERVAL)
    }

    /// Creates an empty [`MemoryEngine`] with a custom `rmw` base-checkpoint interval.
    pub fn with_merge_checkpoint_interval(interval: u32) -> Self {
        Self {
            cfs_by_id: DashMap::new(),
            cf_ids_by_name: DashMap::new(),
            next_cf_id: AtomicU32::new(1),
            seq: AtomicU64::new(0),
            commit_lock: Mutex::new(()),
            compaction_rate_limit: AtomicI64::new(0),
            merge_checkpoint_interval: interval.max(1),
            merge_checkpoints_executed: AtomicU64::new(0),
        }
    }

    /// Returns how many automatic `rmw` base-checkpoint cycles have triggered.
    pub fn merge_checkpoint_count(&self) -> u64 {
        self.merge_checkpoints_executed.load(Ordering::Relaxed)
    }

    /// Returns the configured compaction rate limit in bytes/sec.
    pub fn compaction_rate_limit_bytes_per_sec(&self) -> i64 {
        self.compaction_rate_limit.load(Ordering::Relaxed)
    }

    fn get_cf(&self, cf: CfId) -> Result<Arc<MemoryCf>> {
        self.cfs_by_id
            .get(&cf)
            .map(|entry| Arc::clone(entry.value()))
            .ok_or_else(|| ZulufsError::ColumnFamilyNotFound(format!("CfId({})", cf.0)))
    }

    fn record_rmw_checkpoint(&self, cf: &MemoryCf, key: &[u8], delta_count: u32) {
        let mut entry = cf.rmw_deltas.entry(key.to_vec()).or_insert(0);
        *entry = entry.saturating_add(delta_count);
        if *entry >= self.merge_checkpoint_interval {
            *entry = 0;
            self.merge_checkpoints_executed
                .fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl KvEngine for MemoryEngine {
    type Batch = MemoryWriteBatch;

    fn create_cf(
        &self,
        name: &str,
        opts: CfOptions,
    ) -> impl Future<Output = Result<CfId>> + Send {
        let res = (|| {
            if name.is_empty() {
                return Err(ZulufsError::InvalidArgument(
                    "column family name must not be empty".to_owned(),
                ));
            }
            let _guard = self.commit_lock.lock();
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
            let cf = Arc::new(MemoryCf {
                id,
                name: name.to_owned(),
                opts,
                data: RwLock::new(BTreeMap::new()),
                filter: RwLock::new(None),
                rmw_deltas: DashMap::new(),
            });
            self.cfs_by_id.insert(id, cf);
            self.cf_ids_by_name.insert(name.to_owned(), id);
            Ok(id)
        })();
        ready(res)
    }

    fn open_cf(&self, name: &str) -> Option<CfId> {
        self.cf_ids_by_name.get(name).map(|e| *e.value())
    }

    fn drop_cf(&self, cf: CfId) -> impl Future<Output = Result<()>> + Send {
        let res = (|| {
            let _guard = self.commit_lock.lock();
            let (_, removed) = self.cfs_by_id.remove(&cf).ok_or_else(|| {
                ZulufsError::ColumnFamilyNotFound(format!("CfId({})", cf.0))
            })?;
            self.cf_ids_by_name.remove(&removed.name);
            Ok(())
        })();
        ready(res)
    }

    fn truncate_cf(&self, cf: CfId) -> impl Future<Output = Result<()>> + Send {
        let res = (|| {
            let _guard = self.commit_lock.lock();
            let cf_ref = self.get_cf(cf)?;
            cf_ref.data.write().clear();
            cf_ref.rmw_deltas.clear();
            Ok(())
        })();
        ready(res)
    }

    fn get(&self, cf: CfId, key: &[u8]) -> impl Future<Output = Result<Option<Bytes>>> + Send {
        let res = (|| {
            let cf_ref = self.get_cf(cf)?;
            let val = cf_ref.data.read().get(key).cloned();
            Ok(val)
        })();
        ready(res)
    }

    fn put(&self, cf: CfId, key: &[u8], value: &[u8]) -> impl Future<Output = Result<()>> + Send {
        let res = (|| {
            let _guard = self.commit_lock.lock();
            let cf_ref = self.get_cf(cf)?;
            cf_ref
                .data
                .write()
                .insert(key.to_vec(), Bytes::copy_from_slice(value));
            cf_ref.rmw_deltas.remove(key);
            self.seq.fetch_add(1, Ordering::AcqRel);
            Ok(())
        })();
        ready(res)
    }

    fn delete(&self, cf: CfId, key: &[u8]) -> impl Future<Output = Result<()>> + Send {
        let res = (|| {
            let _guard = self.commit_lock.lock();
            let cf_ref = self.get_cf(cf)?;
            cf_ref.data.write().remove(key);
            cf_ref.rmw_deltas.remove(key);
            self.seq.fetch_add(1, Ordering::AcqRel);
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
            let _guard = self.commit_lock.lock();
            let cf_ref = self.get_cf(cf)?;
            let mut map = cf_ref.data.write();
            let merged = apply_rmw_to_value(map.get(key).map(|b| b.as_ref()), op, operand)?;
            map.insert(key.to_vec(), Bytes::from(merged));
            drop(map);
            self.record_rmw_checkpoint(&cf_ref, key, delta_count);
            self.seq.fetch_add(1, Ordering::AcqRel);
            Ok(())
        })();
        ready(res)
    }

    fn write_batch(&self) -> Self::Batch {
        MemoryWriteBatch::default()
    }

    fn commit_batch(
        &self,
        batch: Self::Batch,
        _sync_wal: bool,
    ) -> impl Future<Output = Result<()>> + Send {
        let res = (|| {
            if batch.ops.is_empty() {
                return Ok(());
            }
            let _guard = self.commit_lock.lock();

            // Pre-validate all target CFs and RMW operands so a failing batch commits nothing.
            let mut cf_handles = HashMap::<CfId, Arc<MemoryCf>>::new();
            let mut validated_counts = Vec::with_capacity(batch.ops.len());
            for op in &batch.ops {
                let cf_id = match op {
                    BatchOp::Put { cf, .. }
                    | BatchOp::Delete { cf, .. }
                    | BatchOp::Rmw { cf, .. } => *cf,
                };
                if let std::collections::hash_map::Entry::Vacant(e) = cf_handles.entry(cf_id) {
                    e.insert(self.get_cf(cf_id)?);
                }
                if let BatchOp::Rmw {
                    op: rmw_op,
                    operand,
                    ..
                } = op
                {
                    validated_counts.push(validate_rmw_operand(*rmw_op, operand)?);
                } else {
                    validated_counts.push(0);
                }
            }

            // Apply all mutations atomically under `commit_lock`.
            for (op, delta_count) in batch.ops.into_iter().zip(validated_counts) {
                match op {
                    BatchOp::Put { cf, key, value } => {
                        let cf_ref = &cf_handles[&cf];
                        cf_ref.rmw_deltas.remove(&key);
                        cf_ref.data.write().insert(key, Bytes::from(value));
                    }
                    BatchOp::Delete { cf, key } => {
                        let cf_ref = &cf_handles[&cf];
                        cf_ref.rmw_deltas.remove(&key);
                        cf_ref.data.write().remove(&key);
                    }
                    BatchOp::Rmw {
                        cf,
                        key,
                        op: rmw_op,
                        operand,
                    } => {
                        let cf_ref = &cf_handles[&cf];
                        let mut map = cf_ref.data.write();
                        let merged = apply_rmw_to_value(
                            map.get(&key).map(|b| b.as_ref()),
                            rmw_op,
                            &operand,
                        )?;
                        map.insert(key.clone(), Bytes::from(merged));
                        drop(map);
                        self.record_rmw_checkpoint(cf_ref, &key, delta_count);
                    }
                }
            }

            self.seq.fetch_add(1, Ordering::AcqRel);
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
            let cf_ref = self.get_cf(cf)?;
            let map = cf_ref.data.read();
            let mut results = Vec::new();
            let range = if prefix.is_empty() {
                map.range::<[u8], _>(..)
            } else {
                map.range::<[u8], _>((Bound::Included(prefix), Bound::Unbounded))
            };
            for (k, v) in range {
                if !k.starts_with(prefix) {
                    break;
                }
                results.push((Bytes::copy_from_slice(k), v.clone()));
            }
            Ok(results)
        })();
        ready(res)
    }

    fn register_compaction_filter(&self, cf: CfId, filter: Arc<dyn KvCompactionFilter>) {
        if let Ok(cf_ref) = self.get_cf(cf) {
            *cf_ref.filter.write() = Some(filter);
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
        self.seq.load(Ordering::Acquire)
    }

    fn flush_cf(&self, cf: CfId) -> impl Future<Output = Result<()>> + Send {
        let res = self.get_cf(cf).map(|_| ());
        ready(res)
    }

    fn compact_cf(&self, cf: CfId) -> impl Future<Output = Result<()>> + Send {
        let res = (|| {
            let _guard = self.commit_lock.lock();
            let cf_ref = self.get_cf(cf)?;
            let filter = cf_ref.filter.read().clone();
            if let Some(filter) = filter {
                let mut map = cf_ref.data.write();
                map.retain(|k, v| !filter.should_remove(cf, k, v));
            }
            Ok(())
        })();
        ready(res)
    }

    fn export_cfs_snapshot(
        &self,
        cfs: &[CfId],
    ) -> Result<Box<dyn Iterator<Item = Result<SnapshotRecord>> + Send>> {
        let _guard = self.commit_lock.lock();
        let mut cf_refs = Vec::with_capacity(cfs.len());
        for &cf_id in cfs {
            cf_refs.push(self.get_cf(cf_id)?);
        }
        let mut records = Vec::new();
        for cf_ref in cf_refs {
            let map = cf_ref.data.read();
            for (k, v) in map.iter() {
                records.push(SnapshotRecord {
                    cf_name: cf_ref.name.clone(),
                    cf_id: cf_ref.id,
                    key: Bytes::copy_from_slice(k),
                    value: v.clone(),
                });
            }
        }
        Ok(Box::new(records.into_iter().map(Ok)))
    }

    fn import_cfs_snapshot(
        &self,
        cfs: &[CfId],
        stream: &mut dyn Iterator<Item = Result<SnapshotRecord>>,
    ) -> Result<()> {
        // Resolve and validate target CFs first.
        let mut targets_by_id = HashMap::<CfId, Arc<MemoryCf>>::with_capacity(cfs.len());
        let mut targets_by_name = HashMap::<String, CfId>::with_capacity(cfs.len());
        for &cf_id in cfs {
            let cf_ref = self.get_cf(cf_id)?;
            targets_by_name.insert(cf_ref.name.clone(), cf_id);
            targets_by_id.insert(cf_id, cf_ref);
        }

        // Consume and validate entire snapshot stream before mutating any target CF.
        let mut staged: HashMap<CfId, BTreeMap<Vec<u8>, Bytes>> = cfs
            .iter()
            .copied()
            .map(|id| (id, BTreeMap::new()))
            .collect();

        for item in stream {
            let rec = item?;
            let target_id = if !rec.cf_name.is_empty() {
                *targets_by_name.get(&rec.cf_name).ok_or_else(|| {
                    ZulufsError::InvalidArgument(format!(
                        "snapshot record targets CF '{}' ({:?}) which is not in import target set",
                        rec.cf_name, rec.cf_id
                    ))
                })?
            } else if targets_by_id.contains_key(&rec.cf_id) {
                rec.cf_id
            } else {
                return Err(ZulufsError::InvalidArgument(format!(
                    "snapshot record targets unknown CF {:?}",
                    rec.cf_id
                )));
            };
            staged
                .get_mut(&target_id)
                .expect("target CF pre-populated")
                .insert(rec.key.to_vec(), rec.value);
        }

        // Atomically replace ONLY target CFs under `commit_lock`.
        let _guard = self.commit_lock.lock();
        for (cf_id, new_data) in staged {
            let cf_ref = self.get_cf(cf_id)?;
            *cf_ref.data.write() = new_data;
            cf_ref.rmw_deltas.clear();
        }
        self.seq.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }
}

impl DirIndexStore for MemoryEngine {
    fn get_dentry(
        &self,
        dir_cf: CfId,
        parent: InodeId,
        hash16: u16,
        name: &[u8],
    ) -> impl Future<Output = Result<Option<DirEntry>>> + Send {
        let res = (|| {
            let cf_ref = self.get_cf(dir_cf)?;
            let key = encode_dentry_key(parent, hash16, name);
            let val = cf_ref.data.read().get(&key).cloned();
            match val {
                Some(bytes) => Ok(Some(DirEntry::decode(&bytes)?)),
                None => Ok(None),
            }
        })();
        ready(res)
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
            let cf_ref = self.get_cf(dir_cf)?;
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
            let map = cf_ref.data.read();
            for (k, v) in map.range::<[u8], _>((Bound::Included(&start_key[..]), Bound::Unbounded)) {
                let Some((key_parent, key_hash, key_name)) = decode_dentry_key(k) else {
                    break;
                };
                if key_parent != parent || key_hash > *hash_range.end() {
                    break;
                }
                if !collector.push(key_hash, key_name, v)? {
                    break;
                }
            }
            Ok(collector.finish())
        })();
        ready(res)
    }
}
