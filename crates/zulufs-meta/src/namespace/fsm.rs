//! Deterministic `NamespaceGroup` (`gid = HomeShardId + 1`) FSM — POSIX hierarchy,
//! `0 B` regular-file inline enforcement, `DirMeta` cycle detection, and `PurgedInodeCompactionFilter`
//! synchronization across `apply()`, startup, and `InstallSnapshot`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use roaring::RoaringTreemap;
use zulufs_common::{
    CHUNK_SIZE_BYTES, ChunkAllocMap, DirEntry, DirMeta, DirectoryPartitionRange, DurabilityPolicy,
    FileType, InodeAttr, InodeAttrResp, InodeId, InodeTruncateFence, OpenFileResp, Result,
    StripeSeed, WireRpcError, WriteBufferMode, ZulufsError, dir_name_hash16,
};
use zulufs_kv::{
    DirIndexStore, KvEngine, KvWriteBatch, decode_purged_inode_bitmap, encode_dentry_key,
};

use crate::namespace::dir_partition::{
    apply_commit_partition_split, apply_cross_shard_rename_commit, apply_dir_rename_lock,
    apply_expire_split_freeze, apply_freeze_empty_partition, apply_freeze_subrange,
    apply_install_partition_entries, apply_pre_shard_dir, apply_rmdir_split_dir,
    apply_unfreeze_partition, validate_partition_writable,
};
use crate::namespace::fsm_leases;
use crate::namespace::m5_enterprise;
use crate::namespace::m5_enterprise::{
    apply_allocate_quota_grant, apply_complete_cross_shard_trash_restore,
    apply_confirm_partition_split, apply_install_quota_grant, apply_outbox_op,
    apply_prune_outbox_dedup, apply_purge_trash, apply_recall_quota_grant,
    apply_release_recalled_quota, apply_restore_trash, apply_set_dir_quota, check_and_charge_quota,
    stage_outbox_item, validate_expected_size_chunks,
};
use crate::namespace::types::*;
use crate::raft_adaptor::{GroupCfHandles, GroupFsm, MetaRaftRequest, MetaRaftResponse};

#[derive(Debug, Clone, Copy)]
pub(crate) enum PendingTrashIndexOp {
    Insert {
        expires_at_ms: u64,
        op_id: u64,
        quota_root_ino: Option<InodeId>,
        unresolved: bool,
    },
    Remove {
        expires_at_ms: u64,
        op_id: u64,
        quota_root_ino: Option<InodeId>,
    },
    Reconcile {
        expires_at_ms: u64,
        op_id: u64,
        old_quota_root_ino: Option<InodeId>,
        new_quota_root_ino: Option<InodeId>,
    },
    ClearUnresolved {
        op_id: u64,
    },
}

#[derive(Debug, Default)]
pub(crate) struct TrashIndexState {
    pub(crate) by_expiry: BTreeMap<(u64, u64), Option<InodeId>>,
    pub(crate) by_quota_root: BTreeSet<(InodeId, u64, u64)>,
    pub(crate) unresolved: BTreeSet<(u64, u64)>,
}

/// Thread-safe deterministic FSM for a `NamespaceGroup` shard (`HomeShardId`).
pub struct NamespaceFsm {
    pub(crate) config: NamespaceConfig,
    pub(crate) purged_inodes: Arc<RwLock<RoaringTreemap>>,
    pub(crate) pending_purged: Mutex<Vec<u64>>,
    pub(crate) trash_index: RwLock<TrashIndexState>,
    pub(crate) pending_trash_ops: Mutex<Vec<PendingTrashIndexOp>>,
    pub(crate) dir_dentry_counts: RwLock<HashMap<InodeId, u64>>,
    pub(crate) dir_mutation_seqs: RwLock<HashMap<InodeId, u64>>,
    pub(crate) reload_gen: AtomicU64,
    pub(crate) total_dentries: AtomicU64,
    pub(crate) pending_dir_counts: Mutex<Vec<(InodeId, Option<u64>)>>,
    pub(crate) split_candidates: Mutex<BTreeSet<InodeId>>,
    pub(crate) auto_split_notify: Arc<tokio::sync::Notify>,
    pub(crate) trash_purge_point_gets: AtomicU64,
    pub(crate) trash_purge_unexpired_reads: AtomicU64,
    pub(crate) pre_shard_outbox_per_tenant_limit: AtomicUsize,
    pub(crate) pre_shard_outbox_global_limit: AtomicUsize,
}

impl NamespaceFsm {
    pub fn new(config: NamespaceConfig, purged_inodes: Arc<RwLock<RoaringTreemap>>) -> Self {
        Self {
            config,
            purged_inodes,
            pending_purged: Mutex::new(Vec::new()),
            trash_index: RwLock::new(TrashIndexState::default()),
            pending_trash_ops: Mutex::new(Vec::new()),
            dir_dentry_counts: RwLock::new(HashMap::new()),
            dir_mutation_seqs: RwLock::new(HashMap::new()),
            reload_gen: AtomicU64::new(0),
            total_dentries: AtomicU64::new(0),
            pending_dir_counts: Mutex::new(Vec::new()),
            split_candidates: Mutex::new(BTreeSet::new()),
            auto_split_notify: Arc::new(tokio::sync::Notify::new()),
            trash_purge_point_gets: AtomicU64::new(0),
            trash_purge_unexpired_reads: AtomicU64::new(0),
            pre_shard_outbox_per_tenant_limit: AtomicUsize::new(
                crate::namespace::dir_partition::MAX_PENDING_PRE_SHARD_OUTBOX_PER_TENANT,
            ),
            pre_shard_outbox_global_limit: AtomicUsize::new(
                crate::namespace::dir_partition::MAX_PENDING_PRE_SHARD_OUTBOX_GLOBAL,
            ),
        }
    }

    pub(crate) fn pre_shard_outbox_limits(&self) -> (usize, usize) {
        (
            self.pre_shard_outbox_per_tenant_limit
                .load(Ordering::Relaxed)
                .max(1),
            self.pre_shard_outbox_global_limit
                .load(Ordering::Relaxed)
                .max(1),
        )
    }

    #[doc(hidden)]
    pub fn set_pre_shard_outbox_limits_for_test(&self, per_tenant: usize, global: usize) {
        self.pre_shard_outbox_per_tenant_limit
            .store(per_tenant.max(1), Ordering::Relaxed);
        self.pre_shard_outbox_global_limit
            .store(global.max(1), Ordering::Relaxed);
    }

    pub fn config(&self) -> NamespaceConfig {
        self.config
    }

    pub fn purged_inodes_arc(&self) -> &Arc<RwLock<RoaringTreemap>> {
        &self.purged_inodes
    }

    pub fn auto_split_notify(&self) -> &Arc<tokio::sync::Notify> {
        &self.auto_split_notify
    }

    pub fn total_local_dentries(&self) -> u64 {
        self.total_dentries.load(Ordering::Acquire)
    }

    /// Telemetry counter of point `kv.get("H/{op_id}")` reads performed during `apply_purge_trash`.
    pub fn trash_purge_point_gets(&self) -> u64 {
        self.trash_purge_point_gets.load(Ordering::Acquire)
    }

    /// Telemetry counter of unexpired trash items read during `apply_purge_trash` (invariant: `0`).
    pub fn trash_purge_unexpired_reads(&self) -> u64 {
        self.trash_purge_unexpired_reads.load(Ordering::Acquire)
    }

    pub(crate) fn earliest_trash_expiry_ms(&self) -> Option<u64> {
        self.trash_index
            .read()
            .by_expiry
            .first_key_value()
            .map(|(&(exp_ms, _), _)| exp_ms)
    }

    pub(crate) fn expired_trash_op_ids(&self, cutoff_ts_ms: u64) -> Vec<(u64, u64)> {
        self.trash_index
            .read()
            .by_expiry
            .range(..=(cutoff_ts_ms, u64::MAX))
            .map(|(&k, _)| k)
            .collect()
    }

    pub(crate) fn trash_entries_for_quota_root_page(
        &self,
        qroot: InodeId,
        after: Option<(u64, u64)>,
        max_scan: usize,
    ) -> Vec<(u64, u64)> {
        use std::ops::Bound::{Excluded, Included};
        let start = match after {
            Some((exp_ms, op_id)) => Excluded((qroot, exp_ms, op_id)),
            None => Included((qroot, 0, 0)),
        };
        let end = Included((qroot, u64::MAX, u64::MAX));
        self.trash_index
            .read()
            .by_quota_root
            .range((start, end))
            .take(max_scan)
            .map(|&(_qr, exp_ms, op_id)| (exp_ms, op_id))
            .collect()
    }

    pub(crate) fn unresolved_trash_entries_after(
        &self,
        after: Option<(u64, u64)>,
        max_items: usize,
    ) -> Vec<(u64, u64)> {
        let idx = self.trash_index.read();
        let iter = match after {
            Some(c) => idx
                .unresolved
                .range((std::ops::Bound::Excluded(c), std::ops::Bound::Unbounded)),
            None => idx.unresolved.range(..),
        };
        iter.copied().take(max_items).collect()
    }

    pub(crate) fn stage_trash_index_op(&self, op: PendingTrashIndexOp) {
        self.pending_trash_ops.lock().push(op);
    }

    pub(crate) fn take_split_candidates(&self) -> Vec<InodeId> {
        let mut guard = self.split_candidates.lock();
        let out: Vec<InodeId> = guard.iter().copied().collect();
        guard.clear();
        out
    }

    pub(crate) fn requeue_split_candidate(&self, dir_ino: InodeId) {
        self.split_candidates.lock().insert(dir_ino);
    }

    pub(crate) fn dir_mutation_seq(&self, dir_ino: InodeId) -> u64 {
        self.dir_mutation_seqs
            .read()
            .get(&dir_ino)
            .copied()
            .unwrap_or(0)
    }

    pub(crate) fn reload_generation(&self) -> u64 {
        self.reload_gen.load(Ordering::Acquire)
    }

    pub(crate) async fn load_counters<K: KvEngine>(
        &self,
        kv: &K,
        cfs: GroupCfHandles,
    ) -> Result<NamespaceCounters> {
        match kv.get(cfs.state_cf, KEY_NS_COUNTERS).await? {
            Some(raw) => super::schema::decode_persisted_counters(&raw),
            None => Ok(NamespaceCounters::default()),
        }
    }

    pub(crate) fn stage_counters<B: KvWriteBatch>(
        &self,
        cfs: GroupCfHandles,
        batch: &mut B,
        c: &NamespaceCounters,
    ) -> Result<()> {
        let raw = zulufs_common::encode_compact(c)?;
        batch.put(cfs.state_cf, KEY_NS_COUNTERS, &raw);
        Ok(())
    }

    pub(crate) async fn load_inode<K: KvEngine>(
        &self,
        kv: &K,
        cfs: GroupCfHandles,
        ino: InodeId,
    ) -> Result<Option<InodeAttr>> {
        let key = encode_ino_key(b"I/", ino);
        match kv.get(cfs.state_cf, &key).await? {
            Some(raw) => Ok(Some(InodeAttr::decode(&raw)?)),
            None => Ok(None),
        }
    }

    pub(crate) fn stage_inode<B: KvWriteBatch>(
        &self,
        cfs: GroupCfHandles,
        batch: &mut B,
        attr: &InodeAttr,
    ) -> Result<()> {
        attr.validate()?;
        let key = encode_ino_key(b"I/", attr.inode_id);
        let raw = attr.encode()?;
        batch.put(cfs.state_cf, &key, &raw);
        Ok(())
    }

    pub(crate) async fn load_dir_meta<K: KvEngine>(
        &self,
        kv: &K,
        cfs: GroupCfHandles,
        ino: InodeId,
    ) -> Result<Option<DirMeta>> {
        let key = encode_ino_key(b"D/", ino);
        match kv.get(cfs.state_cf, &key).await? {
            Some(raw) => Ok(Some(super::schema::decode_persisted_dir_meta(&raw)?)),
            None => Ok(None),
        }
    }

    /// Loads an existing parent directory's `DirMeta` on `self_shard`, returning
    /// `StaleDirPartitionEpoch` when `parent` belongs to another home shard and no partition of
    /// `parent` is currently installed locally (`ADR-0008`).
    pub(crate) async fn load_existing_parent_dir_meta<K: KvEngine>(
        &self,
        kv: &K,
        cfs: GroupCfHandles,
        parent: InodeId,
    ) -> Result<DirMeta> {
        match self.load_dir_meta(kv, cfs, parent).await? {
            Some(dm) => Ok(dm),
            None if parent.home_shard() != self.config.home_shard => {
                Err(ZulufsError::StaleDirPartitionEpoch {
                    expected: 2,
                    actual: 1,
                })
            }
            None => {
                let pa = self.load_inode(kv, cfs, parent).await?.ok_or_else(|| {
                    ZulufsError::EntryNotFound(format!("parent {:?} not found", parent))
                })?;
                if pa.file_type != FileType::Directory {
                    return Err(ZulufsError::NotADirectory(format!("{:?}", parent)));
                }
                Ok(DirMeta::single_partition(parent, self.default_partition()))
            }
        }
    }

    pub(crate) fn stage_dir_meta<B: KvWriteBatch>(
        &self,
        cfs: GroupCfHandles,
        batch: &mut B,
        ino: InodeId,
        dm: &DirMeta,
    ) -> Result<()> {
        let key = encode_ino_key(b"D/", ino);
        let raw = zulufs_common::encode_compact(dm)?;
        batch.put(cfs.state_cf, &key, &raw);
        self.pending_dir_counts
            .lock()
            .push((ino, Some(dm.local_dentry_count)));
        Ok(())
    }

    pub(crate) fn stage_delete_dir_meta<B: KvWriteBatch>(
        &self,
        cfs: GroupCfHandles,
        batch: &mut B,
        ino: InodeId,
    ) {
        batch.delete(cfs.state_cf, &encode_ino_key(b"D/", ino));
        self.pending_dir_counts.lock().push((ino, None));
    }

    pub(crate) async fn load_truncate_fence<K: KvEngine>(
        &self,
        kv: &K,
        cfs: GroupCfHandles,
        ino: InodeId,
    ) -> Result<InodeTruncateFence> {
        let key = encode_ino_key(b"T/", ino);
        match kv.get(cfs.state_cf, &key).await? {
            Some(raw) => zulufs_common::decode_compact(&raw),
            None => Ok(InodeTruncateFence::default()),
        }
    }

    pub(crate) fn stage_truncate_fence<B: KvWriteBatch>(
        &self,
        cfs: GroupCfHandles,
        batch: &mut B,
        ino: InodeId,
        fence: &InodeTruncateFence,
    ) -> Result<()> {
        let key = encode_ino_key(b"T/", ino);
        let raw = zulufs_common::encode_compact(fence)?;
        batch.put(cfs.state_cf, &key, &raw);
        Ok(())
    }

    pub(crate) async fn load_open_state<K: KvEngine>(
        &self,
        kv: &K,
        cfs: GroupCfHandles,
        ino: InodeId,
    ) -> Result<InodeOpenState> {
        let key = encode_ino_key(b"O/", ino);
        match kv.get(cfs.state_cf, &key).await? {
            Some(raw) => zulufs_common::decode_compact(&raw),
            None => Ok(InodeOpenState::default()),
        }
    }

    pub(crate) fn stage_open_state<B: KvWriteBatch>(
        &self,
        cfs: GroupCfHandles,
        batch: &mut B,
        ino: InodeId,
        st: &InodeOpenState,
    ) -> Result<()> {
        let key = encode_ino_key(b"O/", ino);
        let raw = zulufs_common::encode_compact(st)?;
        batch.put(cfs.state_cf, &key, &raw);
        Ok(())
    }

    pub(crate) async fn load_session<K: KvEngine>(
        &self,
        kv: &K,
        cfs: GroupCfHandles,
        session_id: u64,
    ) -> Result<ClientSessionRecord> {
        let key = encode_u64_key(b"E/", session_id);
        match kv.get(cfs.state_cf, &key).await? {
            Some(raw) => zulufs_common::decode_compact(&raw),
            None => Ok(ClientSessionRecord {
                session_id,
                ..ClientSessionRecord::default()
            }),
        }
    }

    pub(crate) fn stage_session<B: KvWriteBatch>(
        &self,
        cfs: GroupCfHandles,
        batch: &mut B,
        rec: &ClientSessionRecord,
    ) -> Result<()> {
        let key = encode_u64_key(b"E/", rec.session_id);
        let raw = zulufs_common::encode_compact(rec)?;
        batch.put(cfs.state_cf, &key, &raw);
        Ok(())
    }

    pub(crate) fn stage_dentry<B: KvWriteBatch>(
        &self,
        cfs: GroupCfHandles,
        batch: &mut B,
        parent: InodeId,
        name: &str,
        entry: &DirEntry,
    ) {
        let h16 = dir_name_hash16(name.as_bytes());
        let key = encode_dentry_key(parent, h16, name.as_bytes());
        batch.put(cfs.dir_cf, &key, &entry.encode());
    }

    pub(crate) fn stage_delete_dentry<B: KvWriteBatch>(
        &self,
        cfs: GroupCfHandles,
        batch: &mut B,
        parent: InodeId,
        name: &str,
    ) {
        let h16 = dir_name_hash16(name.as_bytes());
        let key = encode_dentry_key(parent, h16, name.as_bytes());
        batch.delete(cfs.dir_cf, &key);
    }

    fn default_partition(&self) -> DirectoryPartitionRange {
        DirectoryPartitionRange {
            start_hash: 0,
            end_hash: u16::MAX,
            owner_shard: self.config.home_shard,
            partition_epoch: 1,
        }
    }

    fn make_stripe_seed(&self, ino: InodeId, alloc_view_id: u32, ts_ms: u64) -> StripeSeed {
        let mut seed_input = [0u8; 16];
        seed_input[0..8].copy_from_slice(&ino.as_raw().to_le_bytes());
        seed_input[8..16].copy_from_slice(&ts_ms.to_le_bytes());
        let h = xxhash_rust::xxh3::xxh3_128(&seed_input);
        StripeSeed {
            alloc_view_id,
            stripe_width: 1,
            flags: 0,
            seed: (h & 0xFFFF_FFFF_FFFF_FFFF) as u64,
        }
    }

    pub(crate) async fn apply_namespace_cmd<K: KvEngine + DirIndexStore>(
        &self,
        kv: &K,
        cfs: GroupCfHandles,
        batch: &mut K::Batch,
        cmd: NamespaceCmd,
        ts_ms: u64,
    ) -> Result<Vec<u8>> {
        let now_ns = (ts_ms as i64).saturating_mul(1_000_000);
        match cmd {
            NamespaceCmd::BootstrapRoot => {
                if self.load_inode(kv, cfs, InodeId::ROOT).await?.is_none() {
                    let root_attr = InodeAttr {
                        inode_id: InodeId::ROOT,
                        file_type: FileType::Directory,
                        mode: 0o755,
                        uid: 0,
                        gid: 0,
                        nlink: 2,
                        size: 0,
                        atime_ns: now_ns,
                        mtime_ns: now_ns,
                        ctime_ns: now_ns,
                        durability: DurabilityPolicy::DurableCraq3,
                        data_generation: 1,
                        truncate_seq: 0,
                        pending_zero_offset: None,
                        stripe_seed: StripeSeed::default(),
                        has_stripe_overrides: false,
                        symlink_target: None,
                        quota_root_ino: None,
                        alloc_map: ChunkAllocMap::default(),
                    };
                    let root_dir =
                        DirMeta::single_partition(InodeId::ROOT, self.default_partition());
                    self.stage_inode(cfs, batch, &root_attr)?;
                    self.stage_dir_meta(cfs, batch, InodeId::ROOT, &root_dir)?;
                    self.stage_dir_owner_mode(
                        cfs,
                        batch,
                        InodeId::ROOT,
                        &DirOwnerMode {
                            uid: root_attr.uid,
                            mode: root_attr.mode,
                            version: 0,
                        },
                    )?;
                }
                Ok(Vec::new())
            }
            NamespaceCmd::Mkdir(req) => {
                validate_name(&req.name)?;
                let h16 = dir_name_hash16(req.name.as_bytes());
                let is_remote_parent = req.parent.home_shard() != self.config.home_shard;
                let mut parent_attr = if is_remote_parent {
                    None
                } else {
                    let pa = self.load_inode(kv, cfs, req.parent).await?.ok_or_else(|| {
                        ZulufsError::EntryNotFound(format!("parent {:?} not found", req.parent))
                    })?;
                    if pa.file_type != FileType::Directory {
                        return Err(ZulufsError::NotADirectory(format!("{:?}", req.parent)));
                    }
                    Some(pa)
                };
                let mut parent_dm = match self.load_dir_meta(kv, cfs, req.parent).await? {
                    Some(dm) => dm,
                    None if is_remote_parent => {
                        return Err(ZulufsError::StaleDirPartitionEpoch {
                            expected: 2,
                            actual: 1,
                        });
                    }
                    None => DirMeta::single_partition(req.parent, self.default_partition()),
                };
                validate_partition_writable(self.config.home_shard, &parent_dm, h16, ts_ms)?;
                if kv
                    .get_dentry(cfs.dir_cf, req.parent, h16, req.name.as_bytes())
                    .await?
                    .is_some()
                {
                    return Err(ZulufsError::AlreadyExists(req.name));
                }

                let mut counters = self.load_counters(kv, cfs).await?;
                check_and_charge_quota(
                    self,
                    kv,
                    cfs,
                    batch,
                    &mut counters,
                    parent_dm.quota_root_ino,
                    0,
                    1,
                )
                .await?;
                let ino = InodeId::new(self.config.home_shard, counters.next_local_seq)?;
                counters.next_local_seq = counters.next_local_seq.saturating_add(1);

                let attr = InodeAttr {
                    inode_id: ino,
                    file_type: FileType::Directory,
                    mode: req.mode,
                    uid: req.uid,
                    gid: req.gid,
                    nlink: 2,
                    size: 0,
                    atime_ns: now_ns,
                    mtime_ns: now_ns,
                    ctime_ns: now_ns,
                    durability: DurabilityPolicy::DurableCraq3,
                    data_generation: 1,
                    truncate_seq: 0,
                    pending_zero_offset: None,
                    stripe_seed: StripeSeed::default(),
                    has_stripe_overrides: false,
                    symlink_target: None,
                    quota_root_ino: parent_dm.quota_root_ino,
                    alloc_map: ChunkAllocMap::default(),
                };
                let mut dm = DirMeta::single_partition(req.parent, self.default_partition());
                dm.quota_root_ino = parent_dm.quota_root_ino;
                if let Some(ref mut pa) = parent_attr {
                    pa.nlink = pa.nlink.saturating_add(1);
                    pa.mtime_ns = now_ns;
                    pa.ctime_ns = now_ns;
                    self.stage_inode(cfs, batch, pa)?;
                }
                parent_dm.local_dentry_count = parent_dm.local_dentry_count.saturating_add(1);

                let dentry = DirEntry {
                    inode_id: ino,
                    file_type: FileType::Directory,
                    name: Bytes::from(req.name.clone()),
                };
                self.stage_counters(cfs, batch, &counters)?;
                self.stage_inode(cfs, batch, &attr)?;
                self.stage_dir_meta(cfs, batch, ino, &dm)?;
                self.stage_dir_owner_mode(
                    cfs,
                    batch,
                    ino,
                    &DirOwnerMode {
                        uid: attr.uid,
                        mode: attr.mode,
                        version: 0,
                    },
                )?;
                self.stage_dir_meta(cfs, batch, req.parent, &parent_dm)?;
                self.stage_dentry(cfs, batch, req.parent, &req.name, &dentry);

                let resp = InodeAttrResp {
                    file_type: attr.file_type,
                    attr,
                    parent_dir_partition_epoch: parent_dm
                        .shard_max_partition_epoch(self.config.home_shard),
                };
                zulufs_common::encode_compact(&resp)
            }
            NamespaceCmd::Create(req) => {
                if kv
                    .get(cfs.state_cf, &encode_u64_key(b"Z/", req.session_id))
                    .await?
                    .is_some()
                {
                    return Err(ZulufsError::ClientLeaseExpired {
                        session_id: req.session_id,
                    });
                }
                validate_name(&req.name)?;
                let h16 = dir_name_hash16(req.name.as_bytes());
                let is_remote_parent = req.parent.home_shard() != self.config.home_shard;
                let mut parent_attr = if is_remote_parent {
                    None
                } else {
                    let pa = self.load_inode(kv, cfs, req.parent).await?.ok_or_else(|| {
                        ZulufsError::EntryNotFound(format!("parent {:?} not found", req.parent))
                    })?;
                    if pa.file_type != FileType::Directory {
                        return Err(ZulufsError::NotADirectory(format!("{:?}", req.parent)));
                    }
                    Some(pa)
                };
                let mut parent_dm = match self.load_dir_meta(kv, cfs, req.parent).await? {
                    Some(dm) => dm,
                    None if is_remote_parent => {
                        return Err(ZulufsError::StaleDirPartitionEpoch {
                            expected: 2,
                            actual: 1,
                        });
                    }
                    None => DirMeta::single_partition(req.parent, self.default_partition()),
                };
                validate_partition_writable(self.config.home_shard, &parent_dm, h16, ts_ms)?;
                if kv
                    .get_dentry(cfs.dir_cf, req.parent, h16, req.name.as_bytes())
                    .await?
                    .is_some()
                {
                    return Err(ZulufsError::AlreadyExists(req.name));
                }

                // Validate upfront reservation before charging quota or allocating an inode.
                let init_chunks = match req.expected_size {
                    Some(sz) if sz > 0 => validate_expected_size_chunks(sz)?,
                    _ => 0,
                };

                let mut counters = self.load_counters(kv, cfs).await?;
                let mut quota_cache = super::m5_enterprise::QuotaBatchCache::default();
                super::m5_enterprise::check_and_charge_quota_cached(
                    self,
                    kv,
                    cfs,
                    batch,
                    &mut counters,
                    &mut quota_cache,
                    parent_dm.quota_root_ino,
                    0,
                    1,
                )
                .await?;
                // ADR-0011: Upfront reservation when `expected_size` is provided, else 0 chunks.
                let mut alloc_map = ChunkAllocMap::Dense {
                    chunk_count: init_chunks,
                };
                let init_plan = if init_chunks > 0 {
                    let chunk_bytes = zulufs_common::CHUNK_SIZE_BYTES as u64;
                    let min_write_end = req.expected_size.unwrap_or(0);
                    let pref_extra = u64::from(init_chunks).saturating_mul(chunk_bytes);
                    super::m5_enterprise::plan_chunk_reservation_quota_headroom(
                        self,
                        kv,
                        cfs,
                        &mut quota_cache,
                        parent_dm.quota_root_ino,
                        0,
                        0,
                        min_write_end,
                        init_chunks,
                        pref_extra,
                        true,
                    )
                    .await?
                } else {
                    None
                };
                let ino = InodeId::new(self.config.home_shard, counters.next_local_seq)?;
                counters.next_local_seq = counters.next_local_seq.saturating_add(1);
                if let Some((rem, _)) = init_plan {
                    let paid_full_chunks = (rem / zulufs_common::CHUNK_SIZE_BYTES as u64)
                        .min(u64::from(init_chunks))
                        as u32;
                    alloc_map = ChunkAllocMap::Dense {
                        chunk_count: paid_full_chunks,
                    };
                    let _ = super::m5_enterprise::commit_chunk_reservation_charge_cached(
                        self,
                        kv,
                        cfs,
                        batch,
                        &mut counters,
                        &mut quota_cache,
                        parent_dm.quota_root_ino,
                        ino,
                        &alloc_map,
                        0,
                        0,
                        rem,
                        false,
                    )
                    .await?;
                }
                let seed = self.make_stripe_seed(ino, req.alloc_view_id.max(1), ts_ms);

                // ADR-0002: Strictly 0 Bytes inline regular-file data (`symlink_target: None`)!
                let attr = InodeAttr {
                    inode_id: ino,
                    file_type: FileType::Regular,
                    mode: req.mode,
                    uid: req.uid,
                    gid: req.gid,
                    nlink: 1,
                    size: 0,
                    atime_ns: now_ns,
                    mtime_ns: now_ns,
                    ctime_ns: now_ns,
                    durability: DurabilityPolicy::DurableCraq3,
                    data_generation: 2, // Open write bump (1 -> 2)
                    truncate_seq: 0,
                    pending_zero_offset: None,
                    stripe_seed: seed,
                    has_stripe_overrides: false,
                    symlink_target: None,
                    quota_root_ino: parent_dm.quota_root_ino,
                    alloc_map: alloc_map.clone(),
                };
                if let Some(ref mut pa) = parent_attr {
                    pa.mtime_ns = now_ns;
                    pa.ctime_ns = now_ns;
                    self.stage_inode(cfs, batch, pa)?;
                }
                parent_dm.local_dentry_count = parent_dm.local_dentry_count.saturating_add(1);

                let mut open_st = InodeOpenState::default();
                open_st
                    .writer_handles
                    .entry(req.session_id)
                    .or_default()
                    .insert(req.handle_id);
                open_st.write_mode = WriteBufferMode::ExclusiveBuffered {
                    holder_session: req.session_id,
                };

                let mut sess = self.load_session(kv, cfs, req.session_id).await?;
                if req.callback_endpoint.is_some() {
                    sess.callback_endpoint = req.callback_endpoint;
                }
                sess.open_inodes.insert(ino);

                let dentry = DirEntry {
                    inode_id: ino,
                    file_type: FileType::Regular,
                    name: Bytes::from(req.name.clone()),
                };

                self.stage_counters(cfs, batch, &counters)?;
                self.stage_inode(cfs, batch, &attr)?;
                self.stage_open_state(cfs, batch, ino, &open_st)?;
                self.stage_session(cfs, batch, &sess)?;
                self.stage_dir_meta(cfs, batch, req.parent, &parent_dm)?;
                self.stage_dentry(cfs, batch, req.parent, &req.name, &dentry);

                let resp = OpenFileResp {
                    attr,
                    alloc_map,
                    truncate_fence: InodeTruncateFence::default(),
                    write_mode: open_st.write_mode,
                    writer_count: open_st.total_writer_handles().min(u32::MAX as usize) as u32,
                    dir_partition_epoch: parent_dm
                        .shard_max_partition_epoch(self.config.home_shard),
                };
                zulufs_common::encode_compact(&resp)
            }
            NamespaceCmd::Symlink(req) => {
                validate_name(&req.name)?;
                let h16 = dir_name_hash16(req.name.as_bytes());
                let is_remote_parent = req.parent.home_shard() != self.config.home_shard;
                let mut parent_attr = if is_remote_parent {
                    None
                } else {
                    let pa = self.load_inode(kv, cfs, req.parent).await?.ok_or_else(|| {
                        ZulufsError::EntryNotFound(format!("parent {:?} not found", req.parent))
                    })?;
                    if pa.file_type != FileType::Directory {
                        return Err(ZulufsError::NotADirectory(format!("{:?}", req.parent)));
                    }
                    Some(pa)
                };
                let mut parent_dm = match self.load_dir_meta(kv, cfs, req.parent).await? {
                    Some(dm) => dm,
                    None if is_remote_parent => {
                        return Err(ZulufsError::StaleDirPartitionEpoch {
                            expected: 2,
                            actual: 1,
                        });
                    }
                    None => DirMeta::single_partition(req.parent, self.default_partition()),
                };
                validate_partition_writable(self.config.home_shard, &parent_dm, h16, ts_ms)?;
                if kv
                    .get_dentry(cfs.dir_cf, req.parent, h16, req.name.as_bytes())
                    .await?
                    .is_some()
                {
                    return Err(ZulufsError::AlreadyExists(req.name));
                }

                let mut counters = self.load_counters(kv, cfs).await?;
                check_and_charge_quota(
                    self,
                    kv,
                    cfs,
                    batch,
                    &mut counters,
                    parent_dm.quota_root_ino,
                    0,
                    1,
                )
                .await?;
                let ino = InodeId::new(self.config.home_shard, counters.next_local_seq)?;
                counters.next_local_seq = counters.next_local_seq.saturating_add(1);

                let target_bytes = Bytes::from(req.target_path.into_bytes());
                let attr = InodeAttr {
                    inode_id: ino,
                    file_type: FileType::Symlink,
                    mode: 0o777,
                    uid: req.uid,
                    gid: req.gid,
                    nlink: 1,
                    size: target_bytes.len() as u64,
                    atime_ns: now_ns,
                    mtime_ns: now_ns,
                    ctime_ns: now_ns,
                    durability: DurabilityPolicy::DurableCraq3,
                    data_generation: 1,
                    truncate_seq: 0,
                    pending_zero_offset: None,
                    stripe_seed: StripeSeed::default(),
                    has_stripe_overrides: false,
                    symlink_target: Some(target_bytes),
                    quota_root_ino: parent_dm.quota_root_ino,
                    alloc_map: ChunkAllocMap::default(),
                };
                if let Some(ref mut pa) = parent_attr {
                    pa.mtime_ns = now_ns;
                    pa.ctime_ns = now_ns;
                    self.stage_inode(cfs, batch, pa)?;
                }
                parent_dm.local_dentry_count = parent_dm.local_dentry_count.saturating_add(1);

                let dentry = DirEntry {
                    inode_id: ino,
                    file_type: FileType::Symlink,
                    name: Bytes::from(req.name.clone()),
                };
                self.stage_counters(cfs, batch, &counters)?;
                self.stage_inode(cfs, batch, &attr)?;
                self.stage_dir_meta(cfs, batch, req.parent, &parent_dm)?;
                self.stage_dentry(cfs, batch, req.parent, &req.name, &dentry);

                let resp = InodeAttrResp {
                    file_type: attr.file_type,
                    attr,
                    parent_dir_partition_epoch: parent_dm
                        .shard_max_partition_epoch(self.config.home_shard),
                };
                zulufs_common::encode_compact(&resp)
            }
            NamespaceCmd::Link(req) => {
                validate_name(&req.new_name)?;
                let h16 = dir_name_hash16(req.new_name.as_bytes());
                let mut parent_dm = self
                    .load_existing_parent_dir_meta(kv, cfs, req.new_parent)
                    .await?;
                validate_partition_writable(self.config().home_shard, &parent_dm, h16, ts_ms)?;
                let mut target_attr = self
                    .load_inode(kv, cfs, req.inode_id)
                    .await?
                    .ok_or_else(|| ZulufsError::EntryNotFound(format!("{:?}", req.inode_id)))?;
                if target_attr.nlink == 0 {
                    return Err(ZulufsError::EntryNotFound(format!(
                        "cannot hardlink unlinked inode {:?}",
                        req.inode_id
                    )));
                }
                if target_attr.file_type == FileType::Directory {
                    return Err(ZulufsError::IsADirectory(
                        "cannot hardlink directory".into(),
                    ));
                }
                let mut parent_attr = if req.new_parent.home_shard() == self.config.home_shard {
                    let pa = self
                        .load_inode(kv, cfs, req.new_parent)
                        .await?
                        .ok_or_else(|| {
                            ZulufsError::EntryNotFound(format!("{:?}", req.new_parent))
                        })?;
                    if pa.file_type != FileType::Directory {
                        return Err(ZulufsError::NotADirectory(format!("{:?}", req.new_parent)));
                    }
                    Some(pa)
                } else {
                    None
                };
                if kv
                    .get_dentry(cfs.dir_cf, req.new_parent, h16, req.new_name.as_bytes())
                    .await?
                    .is_some()
                {
                    return Err(ZulufsError::AlreadyExists(req.new_name));
                }
                if target_attr.quota_root_ino != parent_dm.quota_root_ino {
                    return Err(ZulufsError::UnsupportedOperation(
                        "cannot hard-link inode across distinct directory quota domains".into(),
                    ));
                }
                target_attr.nlink = target_attr.nlink.saturating_add(1);
                target_attr.ctime_ns = now_ns;
                if let Some(ref mut pa) = parent_attr {
                    pa.mtime_ns = now_ns;
                    pa.ctime_ns = now_ns;
                    self.stage_inode(cfs, batch, pa)?;
                }
                parent_dm.local_dentry_count = parent_dm.local_dentry_count.saturating_add(1);

                let dentry = DirEntry {
                    inode_id: req.inode_id,
                    file_type: target_attr.file_type,
                    name: Bytes::from(req.new_name.clone()),
                };
                self.stage_inode(cfs, batch, &target_attr)?;
                self.stage_dir_meta(cfs, batch, req.new_parent, &parent_dm)?;
                self.stage_dentry(cfs, batch, req.new_parent, &req.new_name, &dentry);

                zulufs_common::encode_compact(&target_attr)
            }
            NamespaceCmd::Rmdir(req) => {
                self.apply_rmdir_inner(kv, cfs, batch, req, None, ts_ms, now_ns)
                    .await
            }
            NamespaceCmd::Unlink {
                req,
                trash_retention_ms,
                resolved_for_inode,
                resolved_quota_root_ino,
                resolved_quota_bytes,
            } => {
                fsm_leases::apply_unlink(
                    self,
                    kv,
                    cfs,
                    batch,
                    req,
                    trash_retention_ms,
                    resolved_for_inode,
                    resolved_quota_root_ino,
                    resolved_quota_bytes,
                    None,
                    ts_ms,
                    now_ns,
                )
                .await
            }
            NamespaceCmd::Rename(req) => {
                fsm_leases::apply_rename(self, kv, cfs, batch, req, None, ts_ms, now_ns).await
            }
            NamespaceCmd::PreShardDir(req) => {
                apply_pre_shard_dir(self, kv, cfs, batch, req, ts_ms).await
            }
            NamespaceCmd::FreezeSubrange(req) => {
                apply_freeze_subrange(self, kv, cfs, batch, req, ts_ms).await
            }
            NamespaceCmd::InstallPartitionEntries(req) => {
                apply_install_partition_entries(self, kv, cfs, batch, req, ts_ms).await
            }
            NamespaceCmd::CommitPartitionSplit(req) => {
                apply_commit_partition_split(self, kv, cfs, batch, req, ts_ms).await
            }
            NamespaceCmd::ExpireSplitFreeze { dir_ino } => {
                apply_expire_split_freeze(self, kv, cfs, batch, dir_ino, ts_ms).await
            }
            NamespaceCmd::ApplyOutboxOp(req) => {
                apply_outbox_op(self, kv, cfs, batch, req, ts_ms, now_ns).await
            }
            NamespaceCmd::CompleteOutboxItem { op_id } => {
                batch.delete(cfs.state_cf, &encode_u64_key(b"U/", op_id));
                Ok(Vec::new())
            }
            NamespaceCmd::FreezeEmptyPartition(req) => {
                apply_freeze_empty_partition(self, kv, cfs, batch, req, ts_ms).await
            }
            NamespaceCmd::UnfreezePartition(req) => {
                apply_unfreeze_partition(self, kv, cfs, batch, req).await
            }
            NamespaceCmd::SetDirQuota(req) => apply_set_dir_quota(self, kv, cfs, batch, req).await,
            NamespaceCmd::RestoreTrash(req) => {
                apply_restore_trash(self, kv, cfs, batch, req, ts_ms, now_ns).await
            }
            NamespaceCmd::PurgeTrash(req) => {
                apply_purge_trash(self, kv, cfs, batch, req, ts_ms, now_ns).await
            }
            NamespaceCmd::CrossShardRenameCommit(req) => {
                apply_cross_shard_rename_commit(self, kv, cfs, batch, req, None, ts_ms, now_ns)
                    .await
            }
            NamespaceCmd::CrossShardRenameCommitChecked {
                req,
                remote_target_uid,
            } => {
                apply_cross_shard_rename_commit(
                    self,
                    kv,
                    cfs,
                    batch,
                    req,
                    remote_target_uid,
                    ts_ms,
                    now_ns,
                )
                .await
            }
            NamespaceCmd::SyncDirOwnerMode(req) => {
                if req.dir_ino.home_shard() != self.config().home_shard {
                    if let Some(cur) = self.load_dir_owner_mode(kv, cfs, req.dir_ino).await?
                        && req.version <= cur.version
                    {
                        return Ok(Vec::new());
                    }
                    let rec = DirOwnerMode {
                        uid: req.uid,
                        mode: req.mode,
                        version: req.version,
                    };
                    self.stage_dir_owner_mode(cfs, batch, req.dir_ino, &rec)?;
                }
                Ok(Vec::new())
            }
            NamespaceCmd::RecordRenameIntent(rec) => {
                let raw = zulufs_common::encode_compact(&rec)?;
                batch.put(cfs.state_cf, &encode_u64_key(b"M/", rec.intent_id), &raw);
                Ok(Vec::new())
            }
            NamespaceCmd::RenewRenameIntent {
                intent_id,
                new_expires_at_ms,
                locked_dirs,
            } => {
                let key = encode_u64_key(b"M/", intent_id);
                if let Some(raw) = kv.get(cfs.state_cf, &key).await?
                    && let Ok(mut rec) = super::schema::decode_persisted_rename_intent(&raw)
                {
                    rec.expires_at_ms = rec.expires_at_ms.max(new_expires_at_ms);
                    if let Some(dirs) = locked_dirs {
                        rec.locked_dirs.extend(dirs);
                        rec.locked_dirs.sort_by_key(|ino| ino.as_raw());
                        rec.locked_dirs.dedup();
                    }
                    let updated = zulufs_common::encode_compact(&rec)?;
                    batch.put(cfs.state_cf, &key, &updated);
                }
                Ok(Vec::new())
            }
            NamespaceCmd::ReconcileTrashQuotaRoot {
                op_id,
                quota_root_ino,
                quota_bytes,
            } => {
                super::m5_enterprise::apply_reconcile_trash_quota_root(
                    self,
                    kv,
                    cfs,
                    batch,
                    op_id,
                    quota_root_ino,
                    quota_bytes,
                )
                .await
            }
            NamespaceCmd::ClearRenameIntent {
                intent_id,
                stage_parent_update_outbox,
            } => {
                let key = encode_u64_key(b"M/", intent_id);
                if stage_parent_update_outbox
                    && let Some(raw) = kv.get(cfs.state_cf, &key).await?
                    && let Ok(rec) = super::schema::decode_persisted_rename_intent(&raw)
                    && rec.moved_file_type == FileType::Directory
                {
                    let mut counters = self.load_counters(kv, cfs).await?;
                    stage_outbox_item(
                        self.config.home_shard,
                        cfs,
                        batch,
                        &mut counters,
                        rec.moved_inode.home_shard(),
                        zulufs_common::CrossShardOutboxOp::UpdateDirParent {
                            dir_ino: rec.moved_inode,
                            new_parent: rec.dst_parent,
                            expected_old_parent: rec.observed_parent.or(Some(rec.src_parent)),
                            src_parent: Some(rec.src_parent),
                            observed_parent_gen: rec.observed_parent_gen,
                            lock_intent_id: (rec.src_parent != rec.dst_parent
                                || !rec.locked_dirs.is_empty())
                            .then_some(rec.intent_id),
                            dir_lock_expires_at_ms: None,
                        },
                    )?;
                    self.stage_counters(cfs, batch, &counters)?;
                }
                batch.delete(cfs.state_cf, &key);
                batch.delete(
                    cfs.state_cf,
                    &super::m5_enterprise::rename_src_auth_key(intent_id),
                );
                Ok(Vec::new())
            }
            NamespaceCmd::ClearRenameSrcAuth { intent_id } => {
                batch.delete(
                    cfs.state_cf,
                    &super::m5_enterprise::rename_src_auth_key(intent_id),
                );
                Ok(Vec::new())
            }
            NamespaceCmd::RmdirSplitDir {
                parent,
                name,
                target_dir_ino,
                partition_shards,
                expected_partitions,
                freeze_expires_at_ms,
            } => {
                apply_rmdir_split_dir(
                    self,
                    kv,
                    cfs,
                    batch,
                    parent,
                    &name,
                    target_dir_ino,
                    partition_shards,
                    expected_partitions,
                    freeze_expires_at_ms,
                    None,
                    ts_ms,
                    now_ns,
                )
                .await
            }
            NamespaceCmd::UnlinkChecked {
                req: c,
                remote_target_uid,
                trash_retention_ms,
                resolved_for_inode,
                resolved_quota_root_ino,
                resolved_quota_bytes,
            } => {
                fsm_leases::apply_unlink(
                    self,
                    kv,
                    cfs,
                    batch,
                    c.req,
                    trash_retention_ms,
                    resolved_for_inode,
                    resolved_quota_root_ino,
                    resolved_quota_bytes,
                    Some((c.caller_uid, c.expected_inode, remote_target_uid)),
                    ts_ms,
                    now_ns,
                )
                .await
            }
            NamespaceCmd::RmdirChecked {
                req: c,
                remote_target_uid,
            } => {
                self.apply_rmdir_inner(
                    kv,
                    cfs,
                    batch,
                    c.req,
                    Some((c.caller_uid, c.expected_inode, remote_target_uid)),
                    ts_ms,
                    now_ns,
                )
                .await
            }
            NamespaceCmd::RmdirSplitDirChecked {
                parent,
                name,
                target_dir_ino,
                partition_shards,
                expected_partitions,
                freeze_expires_at_ms,
                caller_uid,
                remote_target_uid,
            } => {
                apply_rmdir_split_dir(
                    self,
                    kv,
                    cfs,
                    batch,
                    parent,
                    &name,
                    target_dir_ino,
                    partition_shards,
                    expected_partitions,
                    freeze_expires_at_ms,
                    Some((caller_uid, remote_target_uid)),
                    ts_ms,
                    now_ns,
                )
                .await
            }
            NamespaceCmd::RenameChecked {
                req: c,
                remote_src_uid,
                remote_dst_uid,
            } => {
                fsm_leases::apply_rename(
                    self,
                    kv,
                    cfs,
                    batch,
                    c.req,
                    Some(fsm_leases::RenameGuard {
                        caller_uid: c.caller_uid,
                        expected_src_inode: c.expected_src_inode,
                        expected_dst: c.expected_dst,
                        remote_src_uid,
                        remote_dst_uid,
                    }),
                    ts_ms,
                    now_ns,
                )
                .await
            }
            NamespaceCmd::FreezeInodeWriteCap {
                inode_id,
                freeze_until_ms,
            } => {
                let new_gen = m5_enterprise::bump_inode_write_cap_gen(
                    kv,
                    cfs,
                    batch,
                    inode_id,
                    ts_ms.max(freeze_until_ms),
                )
                .await?;
                m5_enterprise::stage_inode_write_cap_freeze(cfs, batch, inode_id, freeze_until_ms);
                zulufs_common::encode_compact(&new_gen)
            }
            NamespaceCmd::UnfreezeInodeWriteCap { inode_id } => {
                m5_enterprise::clear_inode_write_cap_freeze(cfs, batch, inode_id);
                Ok(Vec::new())
            }
            NamespaceCmd::StageDeferredReclaimTask(mut task) => {
                let mut counters = self.load_counters(kv, cfs).await?;
                let tid = counters.next_reclaim_task_id;
                counters.next_reclaim_task_id = tid.saturating_add(1);
                task.set_task_id(tid);
                fsm_leases::stage_deferred_task(cfs, batch, &task)?;
                self.stage_counters(cfs, batch, &counters)?;
                Ok(Vec::new())
            }
            NamespaceCmd::PruneOutboxDedup(req) => {
                apply_prune_outbox_dedup(kv, cfs, batch, req).await
            }
            NamespaceCmd::AllocateQuotaGrant {
                req,
                active_shard_count,
            } => apply_allocate_quota_grant(kv, cfs, batch, req, active_shard_count).await,
            NamespaceCmd::InstallQuotaGrant(resp) => {
                apply_install_quota_grant(self, kv, cfs, batch, resp, &[], &[], &[]).await
            }
            NamespaceCmd::InstallQuotaGrantConfirmed {
                resp,
                confirmed_grant_ids,
            } => {
                apply_install_quota_grant(
                    self,
                    kv,
                    cfs,
                    batch,
                    resp,
                    &confirmed_grant_ids,
                    &[],
                    &[],
                )
                .await
            }
            NamespaceCmd::DetachDeletedQuotaRoot {
                resp,
                confirmed_grant_ids,
                detach_inodes,
                detach_dirs,
            } => {
                apply_install_quota_grant(
                    self,
                    kv,
                    cfs,
                    batch,
                    resp,
                    &confirmed_grant_ids,
                    &detach_inodes,
                    &detach_dirs,
                )
                .await
            }
            NamespaceCmd::RecallQuotaGrant(req) => {
                apply_recall_quota_grant(self, kv, cfs, batch, req).await
            }
            NamespaceCmd::ReleaseRecalledQuota {
                recall_id,
                shard_id,
                quota_root_ino,
                quota_epoch,
                recalled_bytes,
                recalled_inodes,
                flushed_unlimited_bytes,
                flushed_unlimited_inodes,
                uninstalled_grant_ids,
                pending_recalls,
                response_seq,
            } => {
                apply_release_recalled_quota(
                    kv,
                    cfs,
                    batch,
                    recall_id,
                    shard_id,
                    quota_root_ino,
                    quota_epoch,
                    recalled_bytes,
                    recalled_inodes,
                    flushed_unlimited_bytes,
                    flushed_unlimited_inodes,
                    &uninstalled_grant_ids,
                    &pending_recalls,
                    response_seq,
                )
                .await
            }
            NamespaceCmd::RecordTrashRestoreIntent(rec) => {
                if kv
                    .get(cfs.state_cf, &encode_u64_key(b"H/", rec.op_id))
                    .await?
                    .is_none()
                {
                    return Err(ZulufsError::EntryNotFound(format!(
                        "trash item {} already purged or restored",
                        rec.op_id
                    )));
                }
                let intent_key = encode_u64_key3(b"HI/", rec.op_id);
                if let Some(existing_raw) = kv.get(cfs.state_cf, &intent_key).await?
                    && let Ok(existing) =
                        zulufs_common::decode_compact::<TrashRestoreIntentRecord>(&existing_raw)
                    && (ts_ms < existing.expires_at_ms || existing.intent_id != rec.intent_id)
                {
                    return Err(ZulufsError::Busy(format!(
                        "trash item {} restore already in progress",
                        rec.op_id
                    )));
                }
                let raw = zulufs_common::encode_compact(&rec)?;
                batch.put(cfs.state_cf, &intent_key, &raw);
                Ok(Vec::new())
            }
            NamespaceCmd::CompleteCrossShardTrashRestore { op_id } => {
                apply_complete_cross_shard_trash_restore(self, kv, cfs, batch, op_id).await
            }
            NamespaceCmd::ClearTrashRestoreIntent {
                op_id,
                expected_intent_id,
            } => {
                let key = encode_u64_key3(b"HI/", op_id);
                let should_delete = match expected_intent_id {
                    None => true,
                    Some(exp_id) => match kv.get(cfs.state_cf, &key).await? {
                        Some(raw) => {
                            zulufs_common::decode_compact::<TrashRestoreIntentRecord>(&raw)
                                .is_ok_and(|rec| rec.intent_id == exp_id)
                        }
                        None => false,
                    },
                };
                if should_delete {
                    batch.delete(cfs.state_cf, &key);
                }
                Ok(Vec::new())
            }
            NamespaceCmd::ReserveSagaSeqBatch { count } => {
                let mut counters = self.load_counters(kv, cfs).await?;
                let start = counters.next_saga_seq.max(1);
                let span = count.max(1);
                counters.next_saga_seq = start.saturating_add(span);
                self.stage_counters(cfs, batch, &counters)?;
                zulufs_common::encode_compact(&(start, counters.next_saga_seq))
            }
            NamespaceCmd::RecordLinkIntent(rec) => {
                let key = encode_u64_key3(b"ML/", rec.intent_id);
                if let Some(existing) = kv.get(cfs.state_cf, &key).await? {
                    if zulufs_common::decode_compact::<LinkIntentRecord>(&existing)
                        .ok()
                        .as_ref()
                        == Some(&rec)
                    {
                        return Ok(Vec::new());
                    }
                    return Err(ZulufsError::Busy("link intent already exists".into()));
                }
                let raw = zulufs_common::encode_compact(&rec)?;
                batch.put(cfs.state_cf, &key, &raw);
                Ok(Vec::new())
            }
            NamespaceCmd::UpdateLinkIntentDst {
                intent_id,
                dst_partition_shard,
            } => {
                let key = encode_u64_key3(b"ML/", intent_id);
                let Some(raw) = kv.get(cfs.state_cf, &key).await? else {
                    return Err(ZulufsError::Busy(
                        "link intent already cleared or expired".into(),
                    ));
                };
                let mut rec: LinkIntentRecord = zulufs_common::decode_compact(&raw)?;
                if ts_ms >= rec.expires_at_ms {
                    return Err(ZulufsError::Busy(
                        "link intent lease expired before destination reroute".into(),
                    ));
                }
                rec.dst_partition_shard = dst_partition_shard;
                if !rec.tried_dst_shards.contains(&dst_partition_shard) {
                    rec.tried_dst_shards.push(dst_partition_shard);
                }
                let updated = zulufs_common::encode_compact(&rec)?;
                batch.put(cfs.state_cf, &key, &updated);
                Ok(Vec::new())
            }
            NamespaceCmd::ClearLinkIntent {
                intent_id,
                stage_rollback_outbox,
                required_fenced_shards,
            } => {
                let key = encode_u64_key3(b"ML/", intent_id);
                let existing = kv.get(cfs.state_cf, &key).await?;
                if let Some(ref fenced) = required_fenced_shards {
                    let Some(ref raw) = existing else {
                        return Ok(Vec::new());
                    };
                    let rec: LinkIntentRecord = zulufs_common::decode_compact(raw)?;
                    if ts_ms < rec.expires_at_ms {
                        return Err(ZulufsError::Busy("link intent not yet expired".into()));
                    }
                    if !fenced.contains(&rec.dst_partition_shard)
                        || !rec.tried_dst_shards.iter().all(|sh| fenced.contains(sh))
                    {
                        return Err(ZulufsError::Busy(
                            "link intent destination set grew during sweep".into(),
                        ));
                    }
                }
                if stage_rollback_outbox
                    && let Some(raw) = existing
                    && let Ok(rec) = zulufs_common::decode_compact::<LinkIntentRecord>(&raw)
                {
                    let mut counters = self.load_counters(kv, cfs).await?;
                    stage_outbox_item(
                        self.config.home_shard,
                        cfs,
                        batch,
                        &mut counters,
                        rec.inode_id.home_shard(),
                        zulufs_common::CrossShardOutboxOp::RollbackIncrementNlink {
                            inode_id: rec.inode_id,
                            inc_op_id: rec.inc_op_id,
                            quota_root_ino: rec.quota_root_ino,
                        },
                    )?;
                    self.stage_counters(cfs, batch, &counters)?;
                }
                batch.delete(cfs.state_cf, &key);
                Ok(Vec::new())
            }
            NamespaceCmd::DirRenameLock(req) => {
                apply_dir_rename_lock(self, kv, cfs, batch, req, ts_ms).await
            }
            NamespaceCmd::ConfirmPartitionSplit(req) => {
                apply_confirm_partition_split(self, kv, cfs, batch, req.dir_ino, req.partition)
                    .await?;
                Ok(Vec::new())
            }
            other => {
                fsm_leases::apply_lease_or_data_cmd(self, kv, cfs, batch, other, ts_ms, now_ns)
                    .await
            }
        }
    }

    pub(crate) async fn load_dir_owner_mode<K: KvEngine>(
        &self,
        kv: &K,
        cfs: GroupCfHandles,
        dir_ino: InodeId,
    ) -> Result<Option<DirOwnerMode>> {
        let key = encode_ino_key(PREFIX_DIR_OWNER_MODE, dir_ino);
        match kv.get(cfs.state_cf, &key).await? {
            Some(raw) => Ok(Some(zulufs_common::decode_compact::<DirOwnerMode>(&raw)?)),
            None => Ok(None),
        }
    }

    pub(crate) fn stage_dir_owner_mode<B: KvWriteBatch>(
        &self,
        cfs: GroupCfHandles,
        batch: &mut B,
        dir_ino: InodeId,
        rec: &DirOwnerMode,
    ) -> Result<()> {
        let raw = zulufs_common::encode_compact(rec)?;
        batch.put(
            cfs.state_cf,
            &encode_ino_key(PREFIX_DIR_OWNER_MODE, dir_ino),
            &raw,
        );
        Ok(())
    }

    pub(crate) async fn load_parent_owner_mode_checked<K: KvEngine>(
        &self,
        kv: &K,
        cfs: GroupCfHandles,
        parent_ino: InodeId,
    ) -> Result<DirOwnerMode> {
        if parent_ino.home_shard() == self.config().home_shard {
            let attr = self
                .load_inode(kv, cfs, parent_ino)
                .await?
                .ok_or_else(|| {
                    ZulufsError::PermissionDenied(format!(
                        "sticky-bit guard failed closed: parent inode {parent_ino:?} missing on home shard"
                    ))
                })?;
            return Ok(DirOwnerMode {
                uid: attr.uid,
                mode: attr.mode,
                version: 0,
            });
        }
        match self.load_dir_owner_mode(kv, cfs, parent_ino).await? {
            Some(rec) => Ok(rec),
            None => Err(ZulufsError::PermissionDenied(format!(
                "sticky-bit guard failed closed: replicated owner/mode for remote parent {parent_ino:?} missing on shard {:?}",
                self.config().home_shard
            ))),
        }
    }

    pub(crate) async fn check_fsm_sticky_checked<K: KvEngine>(
        &self,
        kv: &K,
        cfs: GroupCfHandles,
        caller_uid: u32,
        parent_ino: InodeId,
        target_ino: InodeId,
        remote_target_uid: Option<(InodeId, u32)>,
    ) -> Result<()> {
        let parent = self
            .load_parent_owner_mode_checked(kv, cfs, parent_ino)
            .await?;
        if (parent.mode & 0o1000) == 0 || caller_uid == 0 || caller_uid == parent.uid {
            return Ok(());
        }
        let target_uid = if target_ino.home_shard() == self.config().home_shard {
            self.load_inode(kv, cfs, target_ino)
                .await?
                .ok_or_else(|| {
                    ZulufsError::PermissionDenied(format!(
                        "sticky-bit guard failed closed: target inode {target_ino:?} missing on home shard"
                    ))
                })?
                .uid
        } else {
            match remote_target_uid {
                Some((ino, uid)) if ino == target_ino => uid,
                _ => {
                    return Err(ZulufsError::PermissionDenied(format!(
                        "sticky-bit guard failed closed: unverified uid for remote target inode {target_ino:?}"
                    )));
                }
            }
        };
        if caller_uid != target_uid {
            return Err(ZulufsError::PermissionDenied(format!(
                "sticky bit on directory {parent_ino:?} denies UID {caller_uid} removing inode {target_ino:?} owned by UID {target_uid}"
            )));
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_rmdir_inner<K: KvEngine + DirIndexStore>(
        &self,
        kv: &K,
        cfs: GroupCfHandles,
        batch: &mut K::Batch,
        req: zulufs_common::RmdirReq,
        checked_guard: Option<CheckedEntryGuard>,
        ts_ms: u64,
        now_ns: i64,
    ) -> Result<Vec<u8>> {
        validate_name(&req.name)?;
        let h16 = dir_name_hash16(req.name.as_bytes());
        let mut parent_dm = self
            .load_existing_parent_dir_meta(kv, cfs, req.parent)
            .await?;
        validate_partition_writable(self.config().home_shard, &parent_dm, h16, ts_ms)?;
        let entry = kv
            .get_dentry(cfs.dir_cf, req.parent, h16, req.name.as_bytes())
            .await?
            .ok_or_else(|| ZulufsError::EntryNotFound(req.name.clone()))?;
        if let Some((caller_uid, expected_inode, remote_target_uid)) = checked_guard {
            self.check_fsm_sticky_checked(
                kv,
                cfs,
                caller_uid,
                req.parent,
                entry.inode_id,
                remote_target_uid,
            )
            .await?;
            if entry.inode_id != expected_inode {
                return Err(ZulufsError::LockConflict(format!(
                    "{DENTRY_GUARD_MISMATCH_PREFIX} rmdir '{}' inode changed ({:?} != {:?})",
                    req.name, entry.inode_id, expected_inode
                )));
            }
        }
        if entry.file_type != FileType::Directory {
            return Err(ZulufsError::NotADirectory(req.name));
        }
        if entry.inode_id.home_shard() != self.config.home_shard {
            return Err(ZulufsError::StaleDirPartitionEpoch {
                expected: parent_dm.max_partition_epoch().saturating_add(1),
                actual: parent_dm.max_partition_epoch(),
            });
        }
        let target_attr = self
            .load_inode(kv, cfs, entry.inode_id)
            .await?
            .ok_or_else(|| ZulufsError::EntryNotFound(req.name.clone()))?;
        if target_attr.file_type != FileType::Directory {
            return Err(ZulufsError::NotADirectory(req.name));
        }
        let target_dm = self.load_dir_meta(kv, cfs, entry.inode_id).await?;
        if kv
            .get(cfs.state_cf, &encode_ino_key(b"W/", entry.inode_id))
            .await?
            .is_some()
        {
            return Err(ZulufsError::Busy(
                "directory has an unretired split intent".into(),
            ));
        }
        if let Some(raw_lk) = kv
            .get(cfs.state_cf, &encode_ino_key3(b"DL/", entry.inode_id))
            .await?
            && let Ok(lk) = zulufs_common::decode_compact::<DirRenameLockRecord>(&raw_lk)
            && ts_ms < lk.expires_at_ms
        {
            return Err(ZulufsError::Busy(
                "directory is locked by an active cross-shard rename".into(),
            ));
        }
        if let Some(ref d) = target_dm {
            if d.deleting && ts_ms < d.freeze_lease_expires_ms {
                return Err(ZulufsError::Busy(
                    "directory is frozen for empty-partition deletion".into(),
                ));
            }
            if d.frozen_subrange.is_some() && ts_ms < d.freeze_lease_expires_ms {
                return Err(ZulufsError::Busy(
                    "directory is undergoing dynamic split".into(),
                ));
            }
            if d.installing_subrange.is_some() || d.staging_partition.is_some() {
                return Err(ZulufsError::Busy(
                    "directory has an active partition installation in progress".into(),
                ));
            }
            if d.local_dentry_count > 0 {
                return Err(ZulufsError::DirectoryNotEmpty(req.name));
            }
            if d.partitions.len() > 1
                || d.partitions
                    .iter()
                    .any(|p| p.owner_shard != self.config().home_shard)
            {
                return Err(ZulufsError::StaleDirPartitionEpoch {
                    expected: parent_dm.max_partition_epoch().saturating_add(1),
                    actual: parent_dm.max_partition_epoch(),
                });
            }
        }
        parent_dm.local_dentry_count = parent_dm.local_dentry_count.saturating_sub(1);

        self.stage_delete_dentry(cfs, batch, req.parent, &req.name);
        if req.parent.home_shard() == self.config.home_shard
            && let Some(mut parent_attr) = self.load_inode(kv, cfs, req.parent).await?
        {
            parent_attr.nlink = parent_attr.nlink.saturating_sub(1).max(2);
            parent_attr.mtime_ns = now_ns;
            parent_attr.ctime_ns = now_ns;
            self.stage_inode(cfs, batch, &parent_attr)?;
        }
        self.stage_dir_meta(cfs, batch, req.parent, &parent_dm)?;
        let mut counters = self.load_counters(kv, cfs).await?;
        let mut quota_cache = super::m5_enterprise::QuotaBatchCache::default();
        super::m5_enterprise::retire_deleted_directory(
            self,
            kv,
            cfs,
            batch,
            &mut counters,
            &mut quota_cache,
            entry.inode_id,
        )
        .await?;
        self.stage_counters(cfs, batch, &counters)?;
        Ok(Vec::new())
    }
}

pub(crate) const DENTRY_GUARD_MISMATCH_PREFIX: &str = "DENTRY_GUARD_MISMATCH:";
pub(crate) type CheckedEntryGuard = (u32, InodeId, Option<(InodeId, u32)>);

/// Enforces POSIX sticky-bit (`S_ISVTX = 0o1000`) deletion/replacement checks atomically inside
/// the Namespace Raft FSM.
pub(crate) fn check_fsm_sticky_delete(
    caller_uid: u32,
    parent_attr: &InodeAttr,
    target_attr: &InodeAttr,
) -> Result<()> {
    if (parent_attr.mode & 0o1000) != 0
        && caller_uid != 0
        && caller_uid != parent_attr.uid
        && caller_uid != target_attr.uid
    {
        return Err(ZulufsError::PermissionDenied(format!(
            "sticky bit on directory {:?} denies UID {} removing inode {:?} owned by UID {}",
            parent_attr.inode_id, caller_uid, target_attr.inode_id, target_attr.uid
        )));
    }
    Ok(())
}

pub(crate) fn validate_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > zulufs_common::MAX_POSIX_COMPONENT_BYTES
        || name == "."
        || name == ".."
        || name.contains('/')
        || name.contains('\0')
    {
        return Err(ZulufsError::InvalidArgument(format!(
            "invalid POSIX dentry name: '{name}'"
        )));
    }
    Ok(())
}

impl<K: KvEngine + DirIndexStore> GroupFsm<K> for NamespaceFsm {
    async fn apply_command(
        &self,
        kv: &K,
        cfs: GroupCfHandles,
        batch: &mut K::Batch,
        req: &MetaRaftRequest,
    ) -> MetaRaftResponse {
        self.pending_purged.lock().clear();
        self.pending_trash_ops.lock().clear();
        self.pending_dir_counts.lock().clear();
        let cmd: NamespaceCmd = match super::schema::decode_persisted_namespace_cmd(
            &req.payload,
            self.config.trash_retention_ms,
        ) {
            Ok(c) => c,
            Err(e) => return MetaRaftResponse::Err(WireRpcError::Codec(e.to_string())),
        };
        match self
            .apply_namespace_cmd(kv, cfs, batch, cmd, req.proposed_ts_ms)
            .await
        {
            Ok(bytes) => MetaRaftResponse::Ok(bytes),
            Err(err) => {
                self.pending_purged.lock().clear();
                self.pending_trash_ops.lock().clear();
                self.pending_dir_counts.lock().clear();
                MetaRaftResponse::Err(WireRpcError::from(&err))
            }
        }
    }

    fn post_commit(&self) {
        {
            let mut pending = self.pending_purged.lock();
            if !pending.is_empty() {
                let mut bm = self.purged_inodes.write();
                for ino_raw in pending.drain(..) {
                    bm.insert(ino_raw);
                }
            }
        }
        {
            let mut t_ops = self.pending_trash_ops.lock();
            if !t_ops.is_empty() {
                let mut idx = self.trash_index.write();
                for op in t_ops.drain(..) {
                    match op {
                        PendingTrashIndexOp::Insert {
                            expires_at_ms,
                            op_id,
                            quota_root_ino,
                            unresolved,
                        } => {
                            idx.by_expiry.insert((expires_at_ms, op_id), quota_root_ino);
                            if let Some(qr) = quota_root_ino {
                                idx.by_quota_root.insert((qr, expires_at_ms, op_id));
                            }
                            if unresolved {
                                idx.unresolved.insert((expires_at_ms, op_id));
                            }
                        }
                        PendingTrashIndexOp::Remove {
                            expires_at_ms,
                            op_id,
                            quota_root_ino,
                        } => {
                            let prev_qr = idx.by_expiry.remove(&(expires_at_ms, op_id)).flatten();
                            if let Some(qr) = quota_root_ino.or(prev_qr) {
                                idx.by_quota_root.remove(&(qr, expires_at_ms, op_id));
                            }
                            idx.unresolved.remove(&(expires_at_ms, op_id));
                        }
                        PendingTrashIndexOp::Reconcile {
                            expires_at_ms,
                            op_id,
                            old_quota_root_ino,
                            new_quota_root_ino,
                        } => {
                            if let Some(old_qr) = old_quota_root_ino {
                                idx.by_quota_root.remove(&(old_qr, expires_at_ms, op_id));
                            }
                            if let Some(prev_qr) = idx
                                .by_expiry
                                .insert((expires_at_ms, op_id), new_quota_root_ino)
                                .flatten()
                            {
                                idx.by_quota_root.remove(&(prev_qr, expires_at_ms, op_id));
                            }
                            if let Some(new_qr) = new_quota_root_ino {
                                idx.by_quota_root.insert((new_qr, expires_at_ms, op_id));
                            }
                            idx.unresolved.remove(&(expires_at_ms, op_id));
                        }
                        PendingTrashIndexOp::ClearUnresolved { op_id } => {
                            idx.unresolved.retain(|&(_, id)| id != op_id);
                        }
                    }
                }
            }
        }
        {
            let mut d_ops = self.pending_dir_counts.lock();
            if !d_ops.is_empty() {
                let mut counts = self.dir_dentry_counts.write();
                let mut mut_seqs = self.dir_mutation_seqs.write();
                let mut total = self.total_dentries.load(Ordering::Acquire);
                let mut notify_split = false;
                let mut cands = self.split_candidates.lock();
                for (ino, next_opt) in d_ops.drain(..) {
                    match next_opt {
                        Some(new_cnt) => {
                            let prev = counts.insert(ino, new_cnt).unwrap_or(0);
                            total = total.saturating_sub(prev).saturating_add(new_cnt);
                            // Advance the monotonic per-directory positive mutation sequence on
                            // growth (`new_cnt > prev`, e.g. `create` or batch install) and on
                            // net-neutral directory mutations (`new_cnt == prev`, e.g. non-overwriting
                            // intra-directory `rename` across partitions), while never decrementing
                            // on `unlink` (`new_cnt < prev`) so sibling-partition unlinks cannot
                            // suppress multi-partition auto-splits.
                            if new_cnt >= prev {
                                let delta_seq = (new_cnt - prev).max(1);
                                let entry = mut_seqs.entry(ino).or_insert(0);
                                *entry = entry.saturating_add(delta_seq);
                            }
                            if self.config.split_threshold > 0
                                && new_cnt >= self.config.split_threshold
                            {
                                cands.insert(ino);
                                notify_split = true;
                            }
                        }
                        None => {
                            if let Some(prev) = counts.remove(&ino) {
                                total = total.saturating_sub(prev);
                            }
                            mut_seqs.remove(&ino);
                            cands.remove(&ino);
                        }
                    }
                }
                self.total_dentries.store(total, Ordering::Release);
                drop(cands);
                drop(mut_seqs);
                drop(counts);
                if notify_split {
                    self.auto_split_notify.notify_one();
                }
            }
        }
    }

    async fn reload_from_kv(&self, kv: &K, cfs: GroupCfHandles) -> Result<()> {
        // 1. Reload persisted PurgedInodeBitmap into PurgedInodeCompactionFilter's Arc<RwLock<RoaringTreemap>>!
        let treemap = match kv.get(cfs.state_cf, KEY_PURGED_BITMAP).await? {
            Some(bytes) => decode_purged_inode_bitmap(&bytes)?,
            None => RoaringTreemap::new(),
        };
        *self.purged_inodes.write() = treemap;
        self.pending_purged.lock().clear();

        // 2. Rebuild per-directory dentry counts + hot auto-split candidate set from `D/`.
        let mut dir_counts = HashMap::new();
        let mut dir_qroots = HashMap::new();
        let mut total = 0u64;
        let mut split_cands = BTreeSet::new();
        for (k, v) in kv.scan_prefix(cfs.state_cf, PREFIX_DIR_META).await? {
            if k.len() == 10
                && let Ok(dm) = super::schema::decode_persisted_dir_meta(&v)
            {
                let ino = InodeId::from_raw(u64::from_be_bytes(k[2..10].try_into().expect("8")));
                dir_counts.insert(ino, dm.local_dentry_count);
                if let Some(qr) = dm.quota_root_ino {
                    dir_qroots.insert(ino, qr);
                }
                total = total.saturating_add(dm.local_dentry_count);
                if self.config.split_threshold > 0
                    && dm.local_dentry_count >= self.config.split_threshold
                {
                    split_cands.insert(ino);
                }
            }
        }
        let has_cands = !split_cands.is_empty();
        {
            let mut seqs = self.dir_mutation_seqs.write();
            let mut next_seqs = HashMap::with_capacity(dir_counts.len());
            for (&ino, &cnt) in &dir_counts {
                let bumped = seqs
                    .get(&ino)
                    .copied()
                    .unwrap_or(0)
                    .saturating_add(cnt.max(1));
                next_seqs.insert(ino, bumped);
            }
            *seqs = next_seqs;
        }
        self.reload_gen.fetch_add(1, Ordering::Release);
        *self.dir_dentry_counts.write() = dir_counts;
        self.total_dentries.store(total, Ordering::Release);
        *self.split_candidates.lock() = split_cands;
        self.pending_dir_counts.lock().clear();

        // 3. Rebuild timestamp-ordered `TrashIndexState` from `b"HE/"` and merge any pre-upgrade
        //    legacy `b"H/"` records (decoded via V1-compatible schema fallback) so rolling upgrades
        //    never drop old trash entries.
        let mut trash_idx = TrashIndexState::default();
        for (k, v) in kv.scan_prefix(cfs.state_cf, PREFIX_TRASH_EXPIRY).await? {
            if let Some((exp_ms, op_id)) = decode_trash_expiry_key(&k) {
                let qroot = zulufs_common::decode_compact::<TrashExpiryIndexVal>(&v)
                    .ok()
                    .and_then(|iv| iv.quota_root_ino);
                trash_idx.by_expiry.insert((exp_ms, op_id), qroot);
                if let Some(qr) = qroot {
                    trash_idx.by_quota_root.insert((qr, exp_ms, op_id));
                }
            }
        }
        for (_k, v) in kv.scan_prefix(cfs.state_cf, PREFIX_TRASH).await? {
            if let Ok(rec) = super::schema::decode_persisted_trash_record(&v)
                && let std::collections::btree_map::Entry::Vacant(e) =
                    trash_idx.by_expiry.entry((rec.expires_at_ms, rec.op_id))
            {
                let mut qroot = rec.quota_root_ino;
                let mut unresolved = false;
                if qroot.is_none() {
                    if rec.inode_id.home_shard() == self.config.home_shard {
                        if let Ok(Some(attr)) = self.load_inode(kv, cfs, rec.inode_id).await {
                            qroot = attr.quota_root_ino;
                        }
                        if qroot.is_none() {
                            qroot = dir_qroots.get(&rec.original_parent).copied();
                        }
                    } else {
                        unresolved = true;
                    }
                }
                e.insert(qroot);
                if let Some(qr) = qroot {
                    trash_idx
                        .by_quota_root
                        .insert((qr, rec.expires_at_ms, rec.op_id));
                }
                if unresolved {
                    trash_idx.unresolved.insert((rec.expires_at_ms, rec.op_id));
                }
            }
        }
        for (k, v) in kv
            .scan_prefix(cfs.state_cf, PREFIX_TRASH_UNRESOLVED)
            .await?
        {
            if k.len() == 11 && v.len() == 8 {
                let op_id = u64::from_be_bytes(k[3..11].try_into().expect("8"));
                let exp_ms = u64::from_be_bytes(v[0..8].try_into().expect("8"));
                trash_idx.unresolved.insert((exp_ms, op_id));
            }
        }
        *self.trash_index.write() = trash_idx;
        self.pending_trash_ops.lock().clear();
        if has_cands {
            self.auto_split_notify.notify_one();
        }
        Ok(())
    }
}

pub(crate) fn aligned_chunks_ceil(size: u64) -> u32 {
    size.div_ceil(CHUNK_SIZE_BYTES as u64)
        .min(u64::from(u32::MAX)) as u32
}
