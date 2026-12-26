//! CF-scoped consistent snapshot export and `SstFileWriter` + `IngestExternalFile` import.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use rocksdb::{IngestExternalFileOptions, IteratorMode, SstFileWriter};
use zulufs_common::{CfId, Result, ZulufsError};

use crate::rocksdb_engine::RocksDbEngine;
use crate::snapshot::{SnapshotRecord, stage_import_snapshot_stream};

static STAGING_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

/// RAII temporary staging directory placed inside the DB directory so `set_move_files(true)`
/// moves generated SSTs on the same filesystem without cross-mount copies.
struct TempStagingDir {
    path: PathBuf,
}

impl TempStagingDir {
    fn create_in(parent: &Path) -> Result<Self> {
        let seq = STAGING_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = parent.join(format!(".sst_ingest_{pid}_{seq}"));
        std::fs::create_dir_all(&path)?;
        Ok(Self { path })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempStagingDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// Exports a point-in-time consistent snapshot covering strictly `cfs` without disturbing siblings.
pub(crate) fn export_cfs_snapshot_impl(
    engine: &RocksDbEngine,
    cfs: &[CfId],
) -> Result<Box<dyn Iterator<Item = Result<SnapshotRecord>> + Send>> {
    let mut metas = BTreeMap::new();
    for &cf_id in cfs {
        if let std::collections::btree_map::Entry::Vacant(e) = metas.entry(cf_id) {
            e.insert(engine.cf_meta(cf_id)?);
        }
    }

    // Hold per-CF read locks in sorted `CfId` order across snapshot acquisition & iteration so
    // concurrent `truncate_cf`/`drop_cf` cannot drop handles underneath the snapshot.
    let _guards: Vec<_> = metas.values().map(|m| m.op_lock.read()).collect();
    for meta in metas.values() {
        if meta.dropped.load(Ordering::Acquire) {
            return Err(ZulufsError::ColumnFamilyNotFound(meta.name.clone()));
        }
    }
    let snapshot = engine.db.snapshot();
    let mut records = Vec::new();
    for (&cf_id, meta) in &metas {
        let handle = engine
            .db
            .cf_handle(&meta.name)
            .ok_or_else(|| ZulufsError::ColumnFamilyNotFound(meta.name.clone()))?;
        for item in snapshot.iterator_cf(&handle, IteratorMode::Start) {
            let (k, v) = item.map_err(|e| ZulufsError::Kv(format!("snapshot iter failed: {e}")))?;
            records.push(SnapshotRecord {
                cf_name: meta.name.clone(),
                cf_id,
                key: Bytes::copy_from_slice(&k),
                value: Bytes::copy_from_slice(&v),
            });
        }
    }

    Ok(Box::new(records.into_iter().map(Ok)))
}

/// Imports a CF-scoped snapshot into ONLY `cfs` via `truncate_cf` + `SstFileWriter` +
/// `ingest_external_file_cf_opts`, leaving all sibling CFs (such as `g0_raft`) untouched.
///
/// Consumes and validates the entire stream before truncating any live CF so corrupt or
/// truncated streams cannot wipe live state. Skips `SstFileWriter::finish()` for empty target
/// CFs (RocksDB errors when finishing an empty SST file).
pub(crate) fn import_cfs_snapshot_impl(
    engine: &RocksDbEngine,
    cfs: &[CfId],
    stream: &mut dyn Iterator<Item = Result<SnapshotRecord>>,
) -> Result<()> {
    // Deduplicate & sort target CFs so passing duplicate CfIds can never truncate twice.
    let unique_cfs: Vec<CfId> = cfs
        .iter()
        .copied()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    let mut targets_by_name = HashMap::<String, CfId>::with_capacity(unique_cfs.len());
    for &cf_id in &unique_cfs {
        targets_by_name.insert(engine.cf_meta(cf_id)?.name, cf_id);
    }
    let mut staged = stage_import_snapshot_stream(&unique_cfs, &targets_by_name, stream)?;

    // Stage ALL SST files inside the DB directory BEFORE truncating any live CF so an
    // `SstFileWriter` failure (e.g. ENOSPC) leaves live state completely intact.
    let tmp_dir = TempStagingDir::create_in(&engine.path)?;
    let mut sst_paths: HashMap<CfId, Option<PathBuf>> = HashMap::with_capacity(unique_cfs.len());

    for &cf_id in &unique_cfs {
        let entries = staged.remove(&cf_id).unwrap_or_default();
        if entries.is_empty() {
            // PITFALL GUARD: RocksDB returns an error if `SstFileWriter::finish()` is called
            // with 0 entries. After recreate, the CF is already cleanly empty.
            sst_paths.insert(cf_id, None);
            continue;
        }

        let sst_opts = engine.build_sst_writer_options(cf_id)?;
        let sst_path = tmp_dir.path().join(format!("cf_{}.sst", cf_id.0));
        let mut writer = SstFileWriter::create(&sst_opts);
        writer
            .open(&sst_path)
            .map_err(|e| ZulufsError::Kv(format!("SstFileWriter::open failed: {e}")))?;

        for (key, value) in &entries {
            writer
                .put(key, value)
                .map_err(|e| ZulufsError::Kv(format!("SstFileWriter::put failed: {e}")))?;
        }
        writer
            .finish()
            .map_err(|e| ZulufsError::Kv(format!("SstFileWriter::finish failed: {e}")))?;
        sst_paths.insert(cf_id, Some(sst_path));
    }

    // Atomically truncate + ingest ALL target CFs under strict lock order:
    // `cf_lifecycle_lock -> governor.transition_lock -> ascending-CfId op_lock.write()` (`R3 P0-1`)
    // so concurrent readers/writers never observe torn cross-CF state and cannot AB-BA deadlock.
    let _lifecycle = engine.cf_lifecycle_lock.lock();
    let mut metas = Vec::with_capacity(unique_cfs.len());
    for &cf_id in &unique_cfs {
        metas.push(engine.cf_meta(cf_id)?);
    }
    engine
        .governor
        .with_transition_lock(|paused| -> Result<()> {
            let _cf_guards: Vec<_> = metas.iter().map(|m| m.op_lock.write()).collect();
            for meta in &metas {
                if meta.dropped.load(Ordering::Acquire) {
                    return Err(ZulufsError::ColumnFamilyNotFound(meta.name.clone()));
                }
            }

            for meta in &metas {
                engine.recreate_cf_under_write_lock(meta, paused)?;

                if let Some(Some(sst_path)) = sst_paths.remove(&meta.id) {
                    let handle = engine
                        .db
                        .cf_handle(&meta.name)
                        .ok_or_else(|| ZulufsError::ColumnFamilyNotFound(meta.name.clone()))?;
                    let mut ingest_opts = IngestExternalFileOptions::default();
                    ingest_opts.set_move_files(true);
                    engine
                        .db
                        .ingest_external_file_cf_opts(&handle, &ingest_opts, vec![&sst_path])
                        .map_err(|e| {
                            ZulufsError::Kv(format!("ingest_external_file_cf_opts failed: {e}"))
                        })?;
                }
            }

            Ok(())
        })
}
