//! CF-scoped consistent snapshot export and `SstFileWriter` + `IngestExternalFile` import.

use std::collections::HashMap;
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
    let mut targets = Vec::with_capacity(cfs.len());
    for &cf_id in cfs {
        let meta = engine.cf_meta(cf_id)?;
        targets.push((cf_id, meta.name));
    }

    // Acquire a single RocksDB Snapshot across all target CFs so every exported CF sees
    // the exact same committed sequence number.
    let snapshot = engine.db.snapshot();
    let mut records = Vec::new();
    for (cf_id, cf_name) in targets {
        let (_, handle) = engine.cf_meta_and_handle(cf_id)?;
        for item in snapshot.iterator_cf(&handle, IteratorMode::Start) {
            let (k, v) = item.map_err(|e| ZulufsError::Kv(format!("snapshot iter failed: {e}")))?;
            records.push(SnapshotRecord {
                cf_name: cf_name.clone(),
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
    let mut targets_by_name = HashMap::<String, CfId>::with_capacity(cfs.len());
    for &cf_id in cfs {
        targets_by_name.insert(engine.cf_meta(cf_id)?.name, cf_id);
    }
    let mut staged = stage_import_snapshot_stream(cfs, &targets_by_name, stream)?;

    // Stage SST files inside the DB directory so `set_move_files(true)` can hardlink/rename
    // on the same filesystem without cross-mount copies.
    let tmp_dir = TempStagingDir::create_in(&engine.path)?;

    for &cf_id in cfs {
        // Truncate ONLY this target CF in O(1), leaving sibling CFs (e.g. g0_raft) untouched.
        engine.truncate_cf_sync(cf_id)?;

        let entries = staged.remove(&cf_id).unwrap_or_default();
        if entries.is_empty() {
            // PITFALL GUARD: RocksDB returns an error if `SstFileWriter::finish()` is called
            // with 0 entries. After `truncate_cf`, the CF is already cleanly empty.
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

        let (_, handle) = engine.cf_meta_and_handle(cf_id)?;
        let mut ingest_opts = IngestExternalFileOptions::default();
        ingest_opts.set_move_files(true);
        engine
            .db
            .ingest_external_file_cf_opts(&handle, &ingest_opts, vec![&sst_path])
            .map_err(|e| ZulufsError::Kv(format!("ingest_external_file_cf_opts failed: {e}")))?;
    }

    Ok(())
}
