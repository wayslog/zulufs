//! Deterministic `NamespaceGroup` (`gid = HomeShardId + 1`) FSM — POSIX hierarchy,
//! `0 B` regular-file inline enforcement, `DirMeta` cycle detection, and `PurgedInodeCompactionFilter`
//! synchronization across `apply()`, startup, and `InstallSnapshot`.

use std::sync::Arc;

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
    apply_commit_partition_split, apply_cross_shard_rename_commit, apply_expire_split_freeze,
    apply_freeze_empty_partition, apply_freeze_subrange, apply_install_partition_entries,
    apply_pre_shard_dir, apply_rmdir_split_dir, apply_unfreeze_partition,
    validate_partition_writable,
};
use crate::namespace::fsm_leases;
use crate::namespace::m5_enterprise::{
    apply_outbox_op, apply_purge_trash, apply_restore_trash, apply_set_dir_quota,
    check_and_charge_quota,
};
use crate::namespace::types::*;
use crate::raft_adaptor::{GroupCfHandles, GroupFsm, MetaRaftRequest, MetaRaftResponse};

/// Thread-safe deterministic FSM for a `NamespaceGroup` shard (`HomeShardId`).
pub struct NamespaceFsm {
    pub(crate) config: NamespaceConfig,
    pub(crate) purged_inodes: Arc<RwLock<RoaringTreemap>>,
    pub(crate) pending_purged: Mutex<Vec<u64>>,
}

impl NamespaceFsm {
    pub fn new(config: NamespaceConfig, purged_inodes: Arc<RwLock<RoaringTreemap>>) -> Self {
        Self {
            config,
            purged_inodes,
            pending_purged: Mutex::new(Vec::new()),
        }
    }

    pub fn config(&self) -> NamespaceConfig {
        self.config
    }

    pub fn purged_inodes_arc(&self) -> &Arc<RwLock<RoaringTreemap>> {
        &self.purged_inodes
    }

    pub(crate) async fn load_counters<K: KvEngine>(
        &self,
        kv: &K,
        cfs: GroupCfHandles,
    ) -> Result<NamespaceCounters> {
        match kv.get(cfs.state_cf, KEY_NS_COUNTERS).await? {
            Some(raw) => zulufs_common::decode_compact(&raw),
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
            Some(raw) => Ok(Some(zulufs_common::decode_compact(&raw)?)),
            None => Ok(None),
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
        Ok(())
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
                if kv
                    .get_dentry(cfs.dir_cf, req.parent, h16, req.name.as_bytes())
                    .await?
                    .is_some()
                {
                    return Err(ZulufsError::AlreadyExists(req.name));
                }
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
                    parent_dir_partition_epoch: parent_dm.max_partition_epoch(),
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
                if kv
                    .get_dentry(cfs.dir_cf, req.parent, h16, req.name.as_bytes())
                    .await?
                    .is_some()
                {
                    return Err(ZulufsError::AlreadyExists(req.name));
                }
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

                // ADR-0011: Upfront reservation when `expected_size` is provided, else initial 1 chunk watermark.
                let init_chunks = match req.expected_size {
                    Some(sz) if sz > 0 => chunks_for_size(sz),
                    _ => 0,
                };
                let alloc_map = ChunkAllocMap::Dense {
                    chunk_count: init_chunks,
                };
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
                    dir_partition_epoch: parent_dm.max_partition_epoch(),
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
                if kv
                    .get_dentry(cfs.dir_cf, req.parent, h16, req.name.as_bytes())
                    .await?
                    .is_some()
                {
                    return Err(ZulufsError::AlreadyExists(req.name));
                }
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
                    parent_dir_partition_epoch: parent_dm.max_partition_epoch(),
                };
                zulufs_common::encode_compact(&resp)
            }
            NamespaceCmd::Link(req) => {
                validate_name(&req.new_name)?;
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
                let mut parent_attr = self
                    .load_inode(kv, cfs, req.new_parent)
                    .await?
                    .ok_or_else(|| ZulufsError::EntryNotFound(format!("{:?}", req.new_parent)))?;
                if parent_attr.file_type != FileType::Directory {
                    return Err(ZulufsError::NotADirectory(format!("{:?}", req.new_parent)));
                }
                let h16 = dir_name_hash16(req.new_name.as_bytes());
                if kv
                    .get_dentry(cfs.dir_cf, req.new_parent, h16, req.new_name.as_bytes())
                    .await?
                    .is_some()
                {
                    return Err(ZulufsError::AlreadyExists(req.new_name));
                }
                let mut parent_dm = self
                    .load_dir_meta(kv, cfs, req.new_parent)
                    .await?
                    .unwrap_or_else(|| {
                        DirMeta::single_partition(req.new_parent, self.default_partition())
                    });
                validate_partition_writable(self.config().home_shard, &parent_dm, h16, ts_ms)?;
                target_attr.nlink = target_attr.nlink.saturating_add(1);
                target_attr.ctime_ns = now_ns;
                parent_attr.mtime_ns = now_ns;
                parent_attr.ctime_ns = now_ns;
                parent_dm.local_dentry_count = parent_dm.local_dentry_count.saturating_add(1);

                let dentry = DirEntry {
                    inode_id: req.inode_id,
                    file_type: target_attr.file_type,
                    name: Bytes::from(req.new_name.clone()),
                };
                self.stage_inode(cfs, batch, &target_attr)?;
                self.stage_inode(cfs, batch, &parent_attr)?;
                self.stage_dir_meta(cfs, batch, req.new_parent, &parent_dm)?;
                self.stage_dentry(cfs, batch, req.new_parent, &req.new_name, &dentry);

                zulufs_common::encode_compact(&target_attr)
            }
            NamespaceCmd::Rmdir(req) => {
                self.apply_rmdir_inner(kv, cfs, batch, req, None, ts_ms, now_ns)
                    .await
            }
            NamespaceCmd::Unlink(req) => {
                fsm_leases::apply_unlink(self, kv, cfs, batch, req, None, ts_ms, now_ns).await
            }
            NamespaceCmd::Rename(req) => {
                fsm_leases::apply_rename(self, kv, cfs, batch, req, None, ts_ms, now_ns).await
            }
            NamespaceCmd::PreShardDir(req) => apply_pre_shard_dir(self, kv, cfs, batch, req).await,
            NamespaceCmd::FreezeSubrange(req) => {
                apply_freeze_subrange(self, kv, cfs, batch, req, ts_ms).await
            }
            NamespaceCmd::InstallPartitionEntries(req) => {
                apply_install_partition_entries(self, kv, cfs, batch, req).await
            }
            NamespaceCmd::CommitPartitionSplit(req) => {
                apply_commit_partition_split(self, kv, cfs, batch, req, ts_ms).await
            }
            NamespaceCmd::ExpireSplitFreeze { dir_ino } => {
                apply_expire_split_freeze(self, kv, cfs, batch, dir_ino, ts_ms).await
            }
            NamespaceCmd::ApplyOutboxOp(req) => {
                apply_outbox_op(self, kv, cfs, batch, req, now_ns).await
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
                apply_restore_trash(self, kv, cfs, batch, req, ts_ms).await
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
            NamespaceCmd::ClearRenameIntent { intent_id } => {
                batch.delete(cfs.state_cf, &encode_u64_key(b"M/", intent_id));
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
                expected_partition_epoch,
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
                    expected_partition_epoch,
                    None,
                    ts_ms,
                    now_ns,
                )
                .await
            }
            NamespaceCmd::UnlinkChecked {
                req: c,
                remote_target_uid,
            } => {
                fsm_leases::apply_unlink(
                    self,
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
                expected_partition_epoch,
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
                    expected_partition_epoch,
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
        let entry = kv
            .get_dentry(cfs.dir_cf, req.parent, h16, req.name.as_bytes())
            .await?
            .ok_or_else(|| ZulufsError::EntryNotFound(req.name.clone()))?;
        let target_attr = self
            .load_inode(kv, cfs, entry.inode_id)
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
        if target_attr.file_type != FileType::Directory {
            return Err(ZulufsError::NotADirectory(req.name));
        }
        let target_dm = self.load_dir_meta(kv, cfs, entry.inode_id).await?;
        if let Some(ref d) = target_dm {
            if d.frozen_subrange.is_some() && ts_ms < d.freeze_lease_expires_ms {
                return Err(ZulufsError::Busy(
                    "directory is undergoing dynamic split".into(),
                ));
            }
            if d.local_dentry_count > 0
                || d.partitions.len() > 1
                || d.partitions
                    .iter()
                    .any(|p| p.owner_shard != self.config().home_shard)
            {
                return Err(ZulufsError::DirectoryNotEmpty(req.name));
            }
        }
        let mut parent_dm = self
            .load_dir_meta(kv, cfs, req.parent)
            .await?
            .ok_or_else(|| ZulufsError::EntryNotFound(format!("{:?}", req.parent)))?;
        validate_partition_writable(self.config().home_shard, &parent_dm, h16, ts_ms)?;
        parent_dm.local_dentry_count = parent_dm.local_dentry_count.saturating_sub(1);

        self.stage_delete_dentry(cfs, batch, req.parent, &req.name);
        batch.delete(cfs.state_cf, &encode_ino_key(b"I/", entry.inode_id));
        batch.delete(cfs.state_cf, &encode_ino_key(b"D/", entry.inode_id));
        batch.delete(cfs.state_cf, &encode_ino_key(b"O/", entry.inode_id));
        batch.delete(cfs.state_cf, &encode_ino_key(b"L/", entry.inode_id));
        batch.delete(
            cfs.state_cf,
            &encode_ino_key(PREFIX_DIR_OWNER_MODE, entry.inode_id),
        );
        if let Some(mut parent_attr) = self.load_inode(kv, cfs, req.parent).await? {
            parent_attr.nlink = parent_attr.nlink.saturating_sub(1);
            parent_attr.mtime_ns = now_ns;
            parent_attr.ctime_ns = now_ns;
            self.stage_inode(cfs, batch, &parent_attr)?;
        }
        self.stage_dir_meta(cfs, batch, req.parent, &parent_dm)?;
        let mut counters = self.load_counters(kv, cfs).await?;
        super::m5_enterprise::check_and_charge_quota(
            self,
            kv,
            cfs,
            batch,
            &mut counters,
            target_attr.quota_root_ino.or(parent_dm.quota_root_ino),
            0,
            -1,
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
    if name.is_empty() || name == "." || name == ".." || name.contains('/') {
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
        let cmd: NamespaceCmd = match zulufs_common::decode_compact(&req.payload) {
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
                MetaRaftResponse::Err(WireRpcError::from(&err))
            }
        }
    }

    fn post_commit(&self) {
        let mut pending = self.pending_purged.lock();
        if !pending.is_empty() {
            let mut bm = self.purged_inodes.write();
            for ino_raw in pending.drain(..) {
                bm.insert(ino_raw);
            }
        }
    }

    async fn reload_from_kv(&self, kv: &K, cfs: GroupCfHandles) -> Result<()> {
        // Reload persisted PurgedInodeBitmap into PurgedInodeCompactionFilter's Arc<RwLock<RoaringTreemap>>!
        let treemap = match kv.get(cfs.state_cf, KEY_PURGED_BITMAP).await? {
            Some(bytes) => decode_purged_inode_bitmap(&bytes)?,
            None => RoaringTreemap::new(),
        };
        *self.purged_inodes.write() = treemap;
        self.pending_purged.lock().clear();
        Ok(())
    }
}

pub(crate) fn aligned_chunks_ceil(size: u64) -> u32 {
    size.div_ceil(CHUNK_SIZE_BYTES as u64)
        .min(u64::from(u32::MAX)) as u32
}
