//! Shared co-located Multi-Raft adaptor (`openraft 0.9.26` `storage-v2`) with atomic cross-CF
//! `apply()` batches and non-blocking point-in-time CF-scoped `&[state_cf, dir_cf]` snapshots.

pub mod log_store;
pub mod network;
pub mod types;

use std::io::Cursor;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
use openraft::{
    BasicNode, Entry, EntryPayload, ErrorSubject, ErrorVerb, LogId, Snapshot, SnapshotMeta,
    StorageError, StorageIOError, StoredMembership,
};
use parking_lot::Mutex;
use zulufs_common::{CfId, Result as ZResult};
use zulufs_kv::{
    CfOptions, DirIndexStore, KvCompactionFilter, KvEngine, KvWriteBatch, SnapshotStreamDecoder,
    SnapshotStreamEncoder,
};

pub use log_store::KvRaftLogStore;
pub use network::{TransportRaftNetwork, TransportRaftNetworkFactory};
pub use types::{
    AppliedSysState, MetaRaftRequest, MetaRaftResponse, MetaTypeConfig, PLACEMENT_GROUP_ID,
    RaftGroupWireReq, namespace_group_id,
};

/// Key inside `g{gid}_state` holding [`AppliedSysState`] (`last_applied_log_id`, `last_membership`).
pub const KEY_APPLIED_SYS_STATE: &[u8] = b"X/sys";

/// Column family handles belonging to one co-located Raft group (`g{gid}_{raft,state,dir}`).
#[derive(Debug, Clone, Copy)]
pub struct GroupCfHandles {
    pub group_id: u32,
    pub raft_cf: CfId,
    pub state_cf: CfId,
    pub dir_cf: CfId,
}

/// Opens (or creates) `g{gid}_raft`, `g{gid}_state`, and `g{gid}_dir` on a shared `KvEngine`,
/// registering `state_compaction_filter` on `g{gid}_state` when supplied.
pub async fn open_group_cfs<K: KvEngine>(
    kv: &K,
    group_id: u32,
    state_compaction_filter: Option<Arc<dyn KvCompactionFilter>>,
) -> ZResult<GroupCfHandles> {
    let raft_cf = kv
        .create_cf(&format!("g{group_id}_raft"), CfOptions::point_meta())
        .await?;
    let state_cf = kv
        .create_cf(&format!("g{group_id}_state"), CfOptions::point_meta())
        .await?;
    let dir_cf = kv
        .create_cf(&format!("g{group_id}_dir"), CfOptions::dir_index())
        .await?;
    if let Some(filter) = state_compaction_filter {
        kv.register_compaction_filter(state_cf, filter);
    }
    Ok(GroupCfHandles {
        group_id,
        raft_cf,
        state_cf,
        dir_cf,
    })
}

/// Deterministic state-machine hook implemented by `PlacementFsm` and `NamespaceFsm`.
///
/// All KV & DirIndex mutations are staged into the shared `KvWriteBatch` so `apply()` commits
/// state changes + dentries + `X/sys` atomically in ONE cross-CF WAL frame!
pub trait GroupFsm<K: KvEngine + DirIndexStore>: Send + Sync + 'static {
    /// Applies one deterministic command into `batch` (`0` wall-clock calls, `0` outbound RPCs).
    fn apply_command(
        &self,
        kv: &K,
        cfs: GroupCfHandles,
        batch: &mut K::Batch,
        req: &MetaRaftRequest,
    ) -> impl std::future::Future<Output = MetaRaftResponse> + Send;

    /// Called after `commit_batch` succeeds so in-RAM caches (e.g., `PurgedInodeCompactionFilter`
    /// `RoaringTreemap`) stay synchronized with durable state.
    fn post_commit(&self) {}

    /// Reloads all in-RAM state (including `PurgedInodeCompactionFilter`) from `g{gid}_state` +
    /// `g{gid}_dir` on node startup and immediately after `InstallSnapshot`.
    fn reload_from_kv(
        &self,
        kv: &K,
        cfs: GroupCfHandles,
    ) -> impl std::future::Future<Output = ZResult<()>> + Send;

    /// Returns `true` when the most recent `apply_command` returned `MetaRaftResponse::Err(_)`
    /// yet intentionally staged durable side-effects (e.g., consuming a control-plane auth nonce)
    /// that must be committed into `batch` and finalized via `post_commit()`.
    fn has_staged_commit_on_err(&self) -> bool {
        false
    }
}

fn sm_io_err<E: std::fmt::Display>(verb: ErrorVerb, err: E) -> StorageError<u64> {
    StorageError::IO {
        source: StorageIOError::new(
            ErrorSubject::StateMachine,
            verb,
            openraft::AnyError::error(err.to_string()),
        ),
    }
}

#[derive(Clone)]
struct StoredSnapshot {
    meta: SnapshotMeta<u64, BasicNode>,
    bytes: Vec<u8>,
}

/// Generic `openraft 0.9.26` `RaftStateMachine` driving any [`GroupFsm`] over `g{gid}_{state,dir}`.
pub struct KvRaftStateMachine<K: KvEngine + DirIndexStore, F: GroupFsm<K>> {
    kv: Arc<K>,
    cfs: GroupCfHandles,
    fsm: Arc<F>,
    applied: Arc<Mutex<AppliedSysState>>,
    current_snapshot: Arc<Mutex<Option<StoredSnapshot>>>,
    snapshot_seq: Arc<AtomicU64>,
}

impl<K: KvEngine + DirIndexStore, F: GroupFsm<K>> KvRaftStateMachine<K, F> {
    /// Opens the state machine, loading `X/sys` and invoking `fsm.reload_from_kv`.
    pub async fn open(kv: Arc<K>, cfs: GroupCfHandles, fsm: Arc<F>) -> ZResult<Self> {
        let applied = match kv.get(cfs.state_cf, KEY_APPLIED_SYS_STATE).await? {
            Some(raw) => zulufs_common::decode_compact::<AppliedSysState>(&raw)?,
            None => AppliedSysState::default(),
        };
        fsm.reload_from_kv(&kv, cfs).await?;
        Ok(Self {
            kv,
            cfs,
            fsm,
            applied: Arc::new(Mutex::new(applied)),
            current_snapshot: Arc::new(Mutex::new(None)),
            snapshot_seq: Arc::new(AtomicU64::new(1)),
        })
    }

    pub fn fsm(&self) -> &Arc<F> {
        &self.fsm
    }
}

/// Point-in-time `RaftSnapshotBuilder` that runs `export_cfs_snapshot(&[state_cf, dir_cf])`
/// inside `spawn_blocking` and extracts `SnapshotMeta` directly from the exported `X/sys` record
/// so concurrent `apply()` commits can NEVER skew `last_log_id` (`P0-3`).
pub struct KvSnapshotBuilder<K: KvEngine> {
    kv: Arc<K>,
    cfs: GroupCfHandles,
    current_snapshot: Arc<Mutex<Option<StoredSnapshot>>>,
    snapshot_seq: Arc<AtomicU64>,
}

impl<K: KvEngine> RaftSnapshotBuilder<MetaTypeConfig> for KvSnapshotBuilder<K> {
    async fn build_snapshot(&mut self) -> Result<Snapshot<MetaTypeConfig>, StorageError<u64>> {
        let kv = Arc::clone(&self.kv);
        let cfs = self.cfs;
        let seq = self.snapshot_seq.fetch_add(1, Ordering::Relaxed);

        let (sys_state, raw_bytes) =
            tokio::task::spawn_blocking(move || -> ZResult<(AppliedSysState, Vec<u8>)> {
                let iter = kv.export_cfs_snapshot(&[cfs.state_cf, cfs.dir_cf])?;
                let mut out = Vec::new();
                let mut encoder = SnapshotStreamEncoder::new(&mut out)?;
                let mut sys_state = AppliedSysState::default();

                for rec_res in iter {
                    let rec = rec_res?;
                    if rec.cf_id == cfs.state_cf && rec.key.as_ref() == KEY_APPLIED_SYS_STATE {
                        sys_state = zulufs_common::decode_compact(&rec.value)?;
                    }
                    encoder.write_record(&rec)?;
                }
                let _ = encoder.finish()?;
                Ok((sys_state, out))
            })
            .await
            .map_err(|e| sm_io_err(ErrorVerb::Read, e))?
            .map_err(|e| sm_io_err(ErrorVerb::Read, e))?;

        let last_log_idx = sys_state.last_applied_log_id.map_or(0, |id| id.index);
        let meta = SnapshotMeta {
            last_log_id: sys_state.last_applied_log_id,
            last_membership: sys_state.last_membership,
            snapshot_id: format!("g{}-{last_log_idx}-{seq}", cfs.group_id),
        };
        *self.current_snapshot.lock() = Some(StoredSnapshot {
            meta: meta.clone(),
            bytes: raw_bytes.clone(),
        });
        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(raw_bytes)),
        })
    }
}

impl<K: KvEngine + DirIndexStore, F: GroupFsm<K>> RaftStateMachine<MetaTypeConfig>
    for KvRaftStateMachine<K, F>
{
    type SnapshotBuilder = KvSnapshotBuilder<K>;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<u64>>, StoredMembership<u64, BasicNode>), StorageError<u64>> {
        let st = self.applied.lock().clone();
        Ok((st.last_applied_log_id, st.last_membership))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<MetaRaftResponse>, StorageError<u64>>
    where
        I: IntoIterator<Item = Entry<MetaTypeConfig>> + Send,
        I::IntoIter: Send,
    {
        let mut responses = Vec::new();
        for entry in entries {
            let mut batch = self.kv.write_batch();
            let mut next_applied = self.applied.lock().clone();
            next_applied.last_applied_log_id = Some(entry.log_id);

            let resp = match entry.payload {
                EntryPayload::Blank => MetaRaftResponse::Ok(Vec::new()),
                EntryPayload::Membership(ref mem) => {
                    next_applied.last_membership =
                        StoredMembership::new(Some(entry.log_id), mem.clone());
                    MetaRaftResponse::Ok(Vec::new())
                }
                EntryPayload::Normal(ref req) => {
                    self.fsm
                        .apply_command(&self.kv, self.cfs, &mut batch, req)
                        .await
                }
            };

            let encoded_sys = zulufs_common::encode_compact(&next_applied)
                .map_err(|e| sm_io_err(ErrorVerb::Write, e))?;
            // On application-level Err(_), discard any partially staged mutations from `batch`
            // and commit ONLY `X/sys` UNLESS the FSM explicitly staged durable side-effects
            // (e.g., recording a consumed control-plane auth nonce).
            let persist_fsm_state = matches!(resp, MetaRaftResponse::Ok(_))
                || (matches!(entry.payload, EntryPayload::Normal(_))
                    && self.fsm.has_staged_commit_on_err());
            let commit_batch = if !persist_fsm_state {
                drop(batch);
                let mut clean_batch = self.kv.write_batch();
                clean_batch.put(self.cfs.state_cf, KEY_APPLIED_SYS_STATE, &encoded_sys);
                clean_batch
            } else {
                batch.put(self.cfs.state_cf, KEY_APPLIED_SYS_STATE, &encoded_sys);
                batch
            };

            // Commit state mutations + dentries + X/sys atomically in a single cross-CF WAL frame!
            self.kv
                .commit_batch(commit_batch, true)
                .await
                .map_err(|e| sm_io_err(ErrorVerb::Write, e))?;
            *self.applied.lock() = next_applied;
            if matches!(entry.payload, EntryPayload::Normal(_)) && persist_fsm_state {
                self.fsm.post_commit();
            }
            responses.push(resp);
        }
        Ok(responses)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        KvSnapshotBuilder {
            kv: Arc::clone(&self.kv),
            cfs: self.cfs,
            current_snapshot: Arc::clone(&self.current_snapshot),
            snapshot_seq: Arc::clone(&self.snapshot_seq),
        }
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<u64>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<u64, BasicNode>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<u64>> {
        let bytes = snapshot.into_inner();
        let bytes_for_import = bytes.clone();
        let kv = Arc::clone(&self.kv);
        let cfs = self.cfs;

        // Import strictly `&[state_cf, dir_cf]` inside `spawn_blocking`, leaving `g{gid}_raft`
        // `Vote` and all sibling group CFs completely untouched!
        tokio::task::spawn_blocking(move || -> ZResult<()> {
            let mut decoder = SnapshotStreamDecoder::new(Cursor::new(bytes_for_import))?;
            kv.import_cfs_snapshot(&[cfs.state_cf, cfs.dir_cf], &mut decoder)?;
            Ok(())
        })
        .await
        .map_err(|e| sm_io_err(ErrorVerb::Write, e))?
        .map_err(|e| sm_io_err(ErrorVerb::Write, e))?;

        let new_applied = AppliedSysState {
            last_applied_log_id: meta.last_log_id,
            last_membership: meta.last_membership.clone(),
        };
        let encoded_sys = zulufs_common::encode_compact(&new_applied)
            .map_err(|e| sm_io_err(ErrorVerb::Write, e))?;
        let mut batch = self.kv.write_batch();
        batch.put(self.cfs.state_cf, KEY_APPLIED_SYS_STATE, &encoded_sys);
        self.kv
            .commit_batch(batch, true)
            .await
            .map_err(|e| sm_io_err(ErrorVerb::Write, e))?;

        *self.applied.lock() = new_applied;
        *self.current_snapshot.lock() = Some(StoredSnapshot {
            meta: meta.clone(),
            bytes,
        });
        // Reload PurgedInodeCompactionFilter RoaringTreemap and all in-RAM state caches!
        self.fsm
            .reload_from_kv(&self.kv, self.cfs)
            .await
            .map_err(|e| sm_io_err(ErrorVerb::Read, e))?;
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<MetaTypeConfig>>, StorageError<u64>> {
        let guard = self.current_snapshot.lock();
        Ok(guard.as_ref().map(|s| Snapshot {
            meta: s.meta.clone(),
            snapshot: Box::new(Cursor::new(s.bytes.clone())),
        }))
    }
}
