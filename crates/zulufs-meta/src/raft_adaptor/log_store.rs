//! `openraft 0.9.26` `storage-v2` `RaftLogStorage` + `RaftLogReader` backed by `g{gid}_raft` CF.
//!
//! Enforces:
//! - Strict `sync_wal = true` on `save_vote`, `append` (prior to `LogFlushed`), `truncate`, `purge`.
//! - Zero `scan_prefix`: persists `meta/last_purged` and `meta/last_log` atomically in every
//!   mutation, clamping `last_log = max(last_log, Some(purged))` in `purge()` and falling back to
//!   `last_purged` when `truncate()` hits `last_purged.index + 1` (`P1-3`).

use std::fmt::Debug;
use std::ops::{Bound, RangeBounds};
use std::sync::Arc;

use openraft::storage::{LogFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::{Entry, ErrorSubject, ErrorVerb, LogId, StorageError, StorageIOError, Vote};
use tokio::sync::Mutex;
use zulufs_common::CfId;
use zulufs_kv::{KvEngine, KvWriteBatch};

use crate::raft_adaptor::types::MetaTypeConfig;

const KEY_VOTE: &[u8] = b"meta/vote";
const KEY_COMMITTED: &[u8] = b"meta/committed";
const KEY_LAST_PURGED: &[u8] = b"meta/last_purged";
const KEY_LAST_LOG: &[u8] = b"meta/last_log";

fn encode_log_key(index: u64) -> [u8; 12] {
    let mut out = [0u8; 12];
    out[0..4].copy_from_slice(b"log/");
    out[4..12].copy_from_slice(&index.to_be_bytes());
    out
}

fn io_err<E: std::fmt::Display>(
    subject: ErrorSubject<u64>,
    verb: ErrorVerb,
    err: E,
) -> StorageError<u64> {
    StorageError::IO {
        source: StorageIOError::new(subject, verb, openraft::AnyError::error(err.to_string())),
    }
}

#[derive(Debug, Clone, Default)]
struct LogBounds {
    last_purged: Option<LogId<u64>>,
    last_log: Option<LogId<u64>>,
}

/// Co-located per-group `RaftLogStorage` over `g{gid}_raft` CF.
pub struct KvRaftLogStore<K: KvEngine> {
    kv: Arc<K>,
    raft_cf: CfId,
    write_lock: Arc<Mutex<LogBounds>>,
}

impl<K: KvEngine> Clone for KvRaftLogStore<K> {
    fn clone(&self) -> Self {
        Self {
            kv: Arc::clone(&self.kv),
            raft_cf: self.raft_cf,
            write_lock: Arc::clone(&self.write_lock),
        }
    }
}

impl<K: KvEngine> KvRaftLogStore<K> {
    /// Opens or recovers log bounds (`meta/last_purged`, `meta/last_log`) with zero `scan_prefix`.
    pub async fn open(kv: Arc<K>, raft_cf: CfId) -> zulufs_common::Result<Self> {
        let last_purged = match kv.get(raft_cf, KEY_LAST_PURGED).await? {
            Some(bytes) => Some(
                zulufs_common::decode_compact::<LogId<u64>>(&bytes)
                    .map_err(|e| zulufs_common::ZulufsError::Codec(e.to_string()))?,
            ),
            None => None,
        };
        let mut last_log = match kv.get(raft_cf, KEY_LAST_LOG).await? {
            Some(bytes) => Some(
                zulufs_common::decode_compact::<LogId<u64>>(&bytes)
                    .map_err(|e| zulufs_common::ZulufsError::Codec(e.to_string()))?,
            ),
            None => None,
        };
        if last_log < last_purged {
            last_log = last_purged;
        }
        Ok(Self {
            kv,
            raft_cf,
            write_lock: Arc::new(Mutex::new(LogBounds {
                last_purged,
                last_log,
            })),
        })
    }

    #[allow(clippy::result_large_err)]
    async fn read_entry_at(
        &self,
        index: u64,
    ) -> Result<Option<Entry<MetaTypeConfig>>, StorageError<u64>> {
        let key = encode_log_key(index);
        let raw = self
            .kv
            .get(self.raft_cf, &key)
            .await
            .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
        match raw {
            Some(bytes) => {
                let entry: Entry<MetaTypeConfig> = zulufs_common::decode_compact(&bytes)
                    .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
                Ok(Some(entry))
            }
            None => Ok(None),
        }
    }
}

impl<K: KvEngine> RaftLogReader<MetaTypeConfig> for KvRaftLogStore<K> {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + Send>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<MetaTypeConfig>>, StorageError<u64>> {
        let bounds = self.write_lock.lock().await;
        let min_existing = bounds
            .last_purged
            .map_or(0, |id| id.index.saturating_add(1));
        let start = match range.start_bound() {
            Bound::Included(&s) => s.max(min_existing),
            Bound::Excluded(&s) => s.saturating_add(1).max(min_existing),
            Bound::Unbounded => min_existing,
        };
        let end_exclusive = match range.end_bound() {
            Bound::Included(&e) => e.saturating_add(1),
            Bound::Excluded(&e) => e,
            Bound::Unbounded => bounds.last_log.map_or(0, |id| id.index.saturating_add(1)),
        };
        let upper = bounds
            .last_log
            .map_or(0, |id| id.index.saturating_add(1))
            .min(end_exclusive);
        if start >= upper {
            return Ok(Vec::new());
        }

        let mut out = Vec::with_capacity((upper - start).min(1024) as usize);
        for idx in start..upper {
            if let Some(entry) = self.read_entry_at(idx).await? {
                out.push(entry);
            }
        }
        Ok(out)
    }
}

impl<K: KvEngine> RaftLogStorage<MetaTypeConfig> for KvRaftLogStore<K> {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<MetaTypeConfig>, StorageError<u64>> {
        let bounds = self.write_lock.lock().await;
        Ok(LogState {
            last_purged_log_id: bounds.last_purged,
            last_log_id: bounds.last_log.or(bounds.last_purged),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<u64>) -> Result<(), StorageError<u64>> {
        let _guard = self.write_lock.lock().await;
        let encoded = zulufs_common::encode_compact(vote)
            .map_err(|e| io_err(ErrorSubject::Vote, ErrorVerb::Write, e))?;
        let mut batch = self.kv.write_batch();
        batch.put(self.raft_cf, KEY_VOTE, &encoded);
        self.kv
            .commit_batch(batch, true)
            .await
            .map_err(|e| io_err(ErrorSubject::Vote, ErrorVerb::Write, e))
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<u64>>, StorageError<u64>> {
        let _guard = self.write_lock.lock().await;
        let raw = self
            .kv
            .get(self.raft_cf, KEY_VOTE)
            .await
            .map_err(|e| io_err(ErrorSubject::Vote, ErrorVerb::Read, e))?;
        match raw {
            Some(bytes) => {
                let vote = zulufs_common::decode_compact(&bytes)
                    .map_err(|e| io_err(ErrorSubject::Vote, ErrorVerb::Read, e))?;
                Ok(Some(vote))
            }
            None => Ok(None),
        }
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<u64>>,
    ) -> Result<(), StorageError<u64>> {
        let _guard = self.write_lock.lock().await;
        let mut batch = self.kv.write_batch();
        match committed {
            Some(id) => {
                let encoded = zulufs_common::encode_compact(&id)
                    .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
                batch.put(self.raft_cf, KEY_COMMITTED, &encoded);
            }
            None => batch.delete(self.raft_cf, KEY_COMMITTED),
        }
        self.kv
            .commit_batch(batch, true)
            .await
            .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<u64>>, StorageError<u64>> {
        let _guard = self.write_lock.lock().await;
        let raw = self
            .kv
            .get(self.raft_cf, KEY_COMMITTED)
            .await
            .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
        match raw {
            Some(bytes) => {
                let id = zulufs_common::decode_compact(&bytes)
                    .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Read, e))?;
                Ok(Some(id))
            }
            None => Ok(None),
        }
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<MetaTypeConfig>,
    ) -> Result<(), StorageError<u64>>
    where
        I: IntoIterator<Item = Entry<MetaTypeConfig>> + Send,
        I::IntoIter: Send,
    {
        let mut bounds = self.write_lock.lock().await;
        let mut batch = self.kv.write_batch();
        let mut new_last = bounds.last_log;
        for entry in entries {
            let log_id = entry.log_id;
            let key = encode_log_key(log_id.index);
            let encoded = zulufs_common::encode_compact(&entry)
                .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
            batch.put(self.raft_cf, &key, &encoded);
            new_last = Some(log_id);
        }
        if let Some(last) = new_last {
            let encoded = zulufs_common::encode_compact(&last)
                .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
            batch.put(self.raft_cf, KEY_LAST_LOG, &encoded);
        }

        // Strict WAL durability BEFORE notifying `openraft` `LogFlushed` callback (`P0-7`).
        if let Err(err) = self.kv.commit_batch(batch, true).await {
            let io_error = std::io::Error::other(err.to_string());
            callback.log_io_completed(Err(io_error));
            return Err(io_err(ErrorSubject::Logs, ErrorVerb::Write, err));
        }
        bounds.last_log = new_last;
        callback.log_io_completed(Ok(()));
        Ok(())
    }

    async fn truncate(&mut self, log_id: LogId<u64>) -> Result<(), StorageError<u64>> {
        let mut bounds = self.write_lock.lock().await;
        let Some(old_last) = bounds.last_log else {
            return Ok(());
        };
        if log_id.index > old_last.index {
            return Ok(());
        }
        let mut batch = self.kv.write_batch();
        for idx in log_id.index..=old_last.index {
            let key = encode_log_key(idx);
            batch.delete(self.raft_cf, &key);
        }
        // Recover previous `LogId` without `scan_prefix`, clamped to `>= last_purged`.
        let computed = if log_id.index == 0 {
            None
        } else {
            let prev_idx = log_id.index - 1;
            self.read_entry_at(prev_idx).await?.map(|e| e.log_id)
        };
        let new_last = std::cmp::max(computed, bounds.last_purged);
        match new_last {
            Some(id) => {
                let encoded = zulufs_common::encode_compact(&id)
                    .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
                batch.put(self.raft_cf, KEY_LAST_LOG, &encoded);
            }
            None => batch.delete(self.raft_cf, KEY_LAST_LOG),
        }
        self.kv
            .commit_batch(batch, true)
            .await
            .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
        bounds.last_log = new_last;
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId<u64>) -> Result<(), StorageError<u64>> {
        let mut bounds = self.write_lock.lock().await;
        if bounds
            .last_purged
            .is_some_and(|prev| prev.index >= log_id.index)
        {
            return Ok(());
        }
        let mut batch = self.kv.write_batch();
        let start_idx = bounds.last_purged.map_or(0, |p| p.index.saturating_add(1));
        let max_existing = bounds.last_log.map_or(0, |l| l.index);
        let end_idx = log_id.index.min(max_existing);
        if start_idx <= end_idx {
            for idx in start_idx..=end_idx {
                let key = encode_log_key(idx);
                batch.delete(self.raft_cf, &key);
            }
        }
        let new_purged = Some(log_id);
        let new_last = std::cmp::max(bounds.last_log, new_purged);
        let enc_purged = zulufs_common::encode_compact(&log_id)
            .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
        batch.put(self.raft_cf, KEY_LAST_PURGED, &enc_purged);
        if let Some(last) = new_last {
            let enc_last = zulufs_common::encode_compact(&last)
                .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
            batch.put(self.raft_cf, KEY_LAST_LOG, &enc_last);
        }
        self.kv
            .commit_batch(batch, true)
            .await
            .map_err(|e| io_err(ErrorSubject::Logs, ErrorVerb::Write, e))?;
        bounds.last_purged = new_purged;
        bounds.last_log = new_last;
        Ok(())
    }
}
