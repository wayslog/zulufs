//! Layer-4 [`UsrbioClientBridge`] implementing [`zulufs_usrbio::UsrbioBackend`] over
//! [`zulufs_client::ZulufsClient`] (`ADR-0004`, `ADR-0006`, `#D064`).
//!
//! Key guarantees:
//! - Every USRBIO mutation uses `MutationOrigin::Usrbio` so `CoherenceBus` synchronously
//!   invalidates `NegativeDentryCache`, `L1DiskCache`, this bridge's Read-Metadata Cache, AND
//!   dispatches `FUSE_NOTIFY_INVAL_ENTRY`/`FUSE_NOTIFY_INVAL_INODE`.
//! - Strict relative `ctx.mount_subpath` normalization (`normalize_subpath`) prevents
//!   `Path::join("/") -> "/"` sandbox bypass (`P1-3`).
//! - Bounded per-session `session_authorized_inodes` (always authorizing open `session_handles`)
//!   rejects unauthorized raw `InodeId`s with `PermissionDenied` (`EACCES`, `P1-2`, `P2-4`).
//! - Cancellation-safe un-aborted `tokio::spawn` + `oneshot` + self-pruning `closed_sessions`
//!   for `Open`, `Create`, `Close`, `SealAndAtomicRename`, and handleless `writer_count > 0`
//!   temporary `open(write=false)` so `EPOLLHUP` worker `SIGKILL` leaks **0** Meta handles (`R5 P1-1`, `R6 P2-1`).
//! - Bounded LRU Read-Metadata Cache (never caching `writer_count > 0`, falling back to
//!   `open(write=false)` to trigger `< 2 ms` `FlushWriteBuffer` per `ADR-0006`, `P1-5`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::{oneshot, watch};
use zulufs_client::{
    DmaBarrierRegistrar, DmaReadOutcome, FileHandle, LocalCacheInvalidator, MutationOrigin,
    PeerRecorder, ZulufsClient, current_detached_dma_recorder, current_dma_barrier_registrar,
    current_peer_recorder, normalize_subpath, register_active_dma_barrier, validate_symlink_target,
    with_detached_dma_recorder, with_dma_barrier_registrar, with_peer_recorder,
};
use zulufs_common::{
    DEFAULT_CHUNK_KV_MAX_TTL_MS, ExpectedDentry, FileType, InodeAttr, InodeId, InodeTruncateFence,
    Result, ZulufsError, validate_posix_path,
};
use zulufs_transport::ExternalRmaSlice;
use zulufs_usrbio::{
    ActivePeersTracker, MAX_USRBIO_READ_RANGES_ITEMS, MAX_USRBIO_READ_RANGES_UNIQUE_COMPONENTS,
    SessionIsolationCtx, UsrbioBackend, UsrbioRequest, UsrbioResponse,
};

struct DmaStoppedSignal(watch::Sender<bool>);

impl Drop for DmaStoppedSignal {
    fn drop(&mut self) {
        let _ = self.0.send(true);
    }
}

async fn run_with_usrbio_recorders<T, F: Future<Output = T>>(
    peer_rec: Option<PeerRecorder>,
    detached_rec: Option<PeerRecorder>,
    barrier_reg: Option<DmaBarrierRegistrar>,
    fut: F,
) -> T {
    let fut = async move {
        match detached_rec {
            Some(dr) => with_detached_dma_recorder(dr, fut).await,
            None => fut.await,
        }
    };
    let fut = async move {
        match peer_rec {
            Some(pr) => with_peer_recorder(pr, fut).await,
            None => fut.await,
        }
    };
    match barrier_reg {
        Some(br) => with_dma_barrier_registrar(br, fut).await,
        None => fut.await,
    }
}

const MAX_AUTHORIZED_INODES_PER_SESSION: usize = 8192;
const MAX_READ_META_CACHE_ENTRIES: usize = 16_384;

const POSIX_R: u32 = 0o4;
const POSIX_W: u32 = 0o2;
const POSIX_X: u32 = 0o1;
const S_ISVTX: u32 = 0o1000;
const S_ISGID: u32 = 0o2000;
const S_ISUID: u32 = 0o4000;

/// Enforces standard POSIX DAC non-fallthrough class selection against kernel-authenticated
/// peer credentials (`uid == 0` bypasses DAC checks).
fn check_inode_access(ctx: &SessionIsolationCtx, attr: &InodeAttr, want_mask: u32) -> Result<()> {
    if ctx.peer_uid == 0 {
        return Ok(());
    }
    let class_bits = if ctx.peer_uid == attr.uid {
        (attr.mode >> 6) & 0o7
    } else if ctx.in_group(attr.gid) {
        (attr.mode >> 3) & 0o7
    } else {
        attr.mode & 0o7
    };
    if (class_bits & want_mask) != want_mask {
        return Err(ZulufsError::PermissionDenied(format!(
            "UID {} (GID {}) lacks mode mask {want_mask:#o} on inode {:?} (owner {}:{}, mode {:#o})",
            ctx.peer_uid,
            ctx.peer_gid,
            attr.inode_id,
            attr.uid,
            attr.gid,
            attr.mode & 0o7777
        )));
    }
    Ok(())
}

/// Enforces sticky-bit (`S_ISVTX`) ownership checks for deletion/rename/overwrite inside `parent_attr`.
fn check_sticky_delete(
    ctx: &SessionIsolationCtx,
    parent_attr: &InodeAttr,
    target_attr: &InodeAttr,
) -> Result<()> {
    if (parent_attr.mode & S_ISVTX) != 0
        && ctx.peer_uid != 0
        && ctx.peer_uid != parent_attr.uid
        && ctx.peer_uid != target_attr.uid
    {
        return Err(ZulufsError::PermissionDenied(format!(
            "sticky bit on directory {:?} denies UID {} removing inode {:?} owned by UID {}",
            parent_attr.inode_id, ctx.peer_uid, target_attr.inode_id, target_attr.uid
        )));
    }
    Ok(())
}

fn is_dentry_guard_mismatch(err: &ZulufsError) -> bool {
    matches!(err, ZulufsError::LockConflict(msg) if msg.starts_with("DENTRY_GUARD_MISMATCH:"))
}

/// Derives `(uid, gid, mode)` for a newly created directory, regular file, or symlink using
/// kernel-authenticated peer credentials and parent directory `S_ISGID` inheritance.
fn derive_create_owner_and_mode(
    ctx: &SessionIsolationCtx,
    parent_attr: &InodeAttr,
    req_mode: u32,
    is_dir: bool,
) -> (u32, u32, u32) {
    let uid = ctx.peer_uid;
    let parent_sgid = (parent_attr.mode & S_ISGID) != 0;
    let gid = if parent_sgid {
        parent_attr.gid
    } else {
        ctx.peer_gid
    };
    let mut mode = req_mode & 0o7777;
    if is_dir && parent_sgid {
        mode |= S_ISGID;
    }
    if ctx.peer_uid != 0 {
        mode &= !S_ISUID;
        if !(is_dir && parent_sgid) && !ctx.in_group(gid) {
            mode &= !S_ISGID;
        }
    }
    (uid, gid, mode)
}

/// Matches Linux `fs.protected_hardlinks = 1` semantics for hardlink creation.
fn check_protected_hardlink(ctx: &SessionIsolationCtx, src_attr: &InodeAttr) -> Result<()> {
    if ctx.peer_uid == 0 || ctx.peer_uid == src_attr.uid {
        return Ok(());
    }
    if src_attr.file_type == FileType::Regular
        && (src_attr.mode & (S_ISUID | S_ISGID)) == 0
        && check_inode_access(ctx, src_attr, POSIX_R | POSIX_W).is_ok()
    {
        return Ok(());
    }
    Err(ZulufsError::PermissionDenied(format!(
        "UID {} denied hardlink to inode {:?} owned by UID {}",
        ctx.peer_uid, src_attr.inode_id, src_attr.uid
    )))
}

/// Configuration for [`UsrbioClientBridge`].
#[derive(Debug, Clone)]
pub struct UsrbioBridgeConfig {
    /// Optional canonical host mountpoint (for validating in-mount absolute symlinks).
    pub mountpoint: Option<PathBuf>,
    /// Bounded TTL for handleless path-based `Pread`/`ReadRanges` read-metadata cache (`P1-5`).
    pub read_meta_ttl: Duration,
    /// Daemon-configured maximum `ttl_ms` ceiling enforced on `UsrbioRequest::ChunkKvPut`.
    pub chunk_kv_max_ttl_ms: u64,
}

impl Default for UsrbioBridgeConfig {
    fn default() -> Self {
        Self {
            mountpoint: None,
            read_meta_ttl: Duration::from_millis(250),
            chunk_kv_max_ttl_ms: DEFAULT_CHUNK_KV_MAX_TTL_MS,
        }
    }
}

struct LruInodeSet {
    set: HashSet<InodeId>,
    order: VecDeque<InodeId>,
    cap: usize,
}

impl LruInodeSet {
    fn new(cap: usize) -> Self {
        Self {
            set: HashSet::new(),
            order: VecDeque::new(),
            cap,
        }
    }

    fn insert(&mut self, ino: InodeId) {
        if self.set.insert(ino) {
            self.order.push_back(ino);
            while self.set.len() > self.cap {
                if let Some(old) = self.order.pop_front() {
                    self.set.remove(&old);
                } else {
                    break;
                }
            }
        }
    }

    fn contains(&self, ino: InodeId) -> bool {
        self.set.contains(&ino)
    }
}

#[derive(Clone)]
struct CachedReadMeta {
    attr: InodeAttr,
    fence: InodeTruncateFence,
    coherence_epoch: u64,
    cached_at: Instant,
    seq: u64,
}

struct ReadMetaCache {
    ttl: Duration,
    entries: HashMap<InodeId, CachedReadMeta>,
    fifo: VecDeque<(InodeId, u64)>,
    next_seq: u64,
}

impl ReadMetaCache {
    fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            entries: HashMap::new(),
            fifo: VecDeque::new(),
            next_seq: 1,
        }
    }

    fn get(&mut self, ino: InodeId) -> Option<CachedReadMeta> {
        let ent = self.entries.get(&ino)?.clone();
        if ent.cached_at.elapsed() >= self.ttl {
            self.entries.remove(&ino);
            return None;
        }
        Some(ent)
    }

    fn put(&mut self, attr: InodeAttr, fence: InodeTruncateFence, coherence_epoch: u64) {
        if self.entries.len() >= MAX_READ_META_CACHE_ENTRIES {
            let now = Instant::now();
            self.entries
                .retain(|_, v| now.saturating_duration_since(v.cached_at) < self.ttl);
            while self.entries.len() >= MAX_READ_META_CACHE_ENTRIES {
                let Some((k, seq)) = self.fifo.pop_front() else {
                    break;
                };
                if self.entries.get(&k).is_some_and(|e| e.seq == seq) {
                    self.entries.remove(&k);
                }
            }
        }
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1).max(1);
        let ino = attr.inode_id;
        self.entries.insert(
            ino,
            CachedReadMeta {
                attr,
                fence,
                coherence_epoch,
                cached_at: Instant::now(),
                seq,
            },
        );
        self.fifo.push_back((ino, seq));
        if self.fifo.len() > MAX_READ_META_CACHE_ENTRIES * 2 {
            let entries = &self.entries;
            self.fifo
                .retain(|(k, s)| entries.get(k).is_some_and(|e| e.seq == *s));
        }
    }

    fn invalidate(&mut self, ino: InodeId) {
        self.entries.remove(&ino);
    }
}

struct PerSessionTables {
    root_ino: HashMap<u64, InodeId>,
    handles: HashMap<u64, HashMap<u64, FileHandle>>,
    unreadable_handles: HashMap<u64, HashSet<u64>>,
    authorized_inodes: HashMap<u64, LruInodeSet>,
    in_flight_ops: HashMap<u64, usize>,
    closed_sessions: HashSet<u64>,
}

impl PerSessionTables {
    fn new() -> Self {
        Self {
            root_ino: HashMap::new(),
            handles: HashMap::new(),
            unreadable_handles: HashMap::new(),
            authorized_inodes: HashMap::new(),
            in_flight_ops: HashMap::new(),
            closed_sessions: HashSet::new(),
        }
    }

    fn authorize(&mut self, session_id: u64, ino: InodeId) {
        if self.closed_sessions.contains(&session_id) {
            return;
        }
        self.authorized_inodes
            .entry(session_id)
            .or_insert_with(|| LruInodeSet::new(MAX_AUTHORIZED_INODES_PER_SESSION))
            .insert(ino);
    }

    fn is_authorized(&self, session_id: u64, ino: InodeId) -> bool {
        if self
            .handles
            .get(&session_id)
            .is_some_and(|hmap| hmap.values().any(|fh| fh.inode_id == ino))
        {
            return true;
        }
        self.authorized_inodes
            .get(&session_id)
            .is_some_and(|set| set.contains(ino))
    }

    fn is_handle_unreadable(&self, session_id: u64, handle_id: u64) -> bool {
        self.unreadable_handles
            .get(&session_id)
            .is_some_and(|set| set.contains(&handle_id))
    }

    fn clear_handle_unreadable(&mut self, session_id: u64, handle_id: u64) -> bool {
        let mut removed = false;
        let remove_entry = if let Some(set) = self.unreadable_handles.get_mut(&session_id) {
            removed = set.remove(&handle_id);
            set.is_empty()
        } else {
            false
        };
        if remove_entry {
            self.unreadable_handles.remove(&session_id);
        }
        removed
    }

    fn begin_in_flight(&mut self, session_id: u64) -> bool {
        if self.closed_sessions.contains(&session_id) {
            return false;
        }
        *self.in_flight_ops.entry(session_id).or_insert(0) += 1;
        true
    }

    fn finish_in_flight(&mut self, session_id: u64) {
        if let Some(cnt) = self.in_flight_ops.get_mut(&session_id) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                self.in_flight_ops.remove(&session_id);
                self.closed_sessions.remove(&session_id);
            }
        }
    }
}

struct ReadMetaCacheInvalidator(Arc<Mutex<ReadMetaCache>>);

impl LocalCacheInvalidator for ReadMetaCacheInvalidator {
    fn on_inode_invalidated(&self, inode: InodeId) {
        self.0.lock().invalidate(inode);
    }

    fn on_entry_invalidated(&self, _parent: InodeId, _name: &str) {}
}

/// Complete serializable snapshot of [`UsrbioClientBridge`] open handles & authorized inode
/// sets transferred across `< 50 ms` `SIGHUP` graceful upgrade (`ADR-0007`, `R2 P0-1`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UsrbioClientBridgeSnapshot {
    pub next_usrbio_fh: u64,
    pub sessions: Vec<UsrbioSessionBridgeSnapshot>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsrbioSessionBridgeSnapshot {
    pub session_id: u64,
    pub root_ino: Option<InodeId>,
    pub handles: Vec<(u64, FileHandle)>,
    #[serde(default)]
    pub unreadable_handles: Vec<u64>,
    pub authorized_inodes: Vec<InodeId>,
}

/// Layer-4 adapter bridging `UsrbioDaemon` sessions onto the shared `ZulufsClient`.
pub struct UsrbioClientBridge {
    client: Arc<ZulufsClient>,
    config: UsrbioBridgeConfig,
    tables: Arc<Mutex<PerSessionTables>>,
    read_meta_cache: Arc<Mutex<ReadMetaCache>>,
    next_usrbio_fh: AtomicU64,
}

impl UsrbioClientBridge {
    pub fn new(client: Arc<ZulufsClient>, config: UsrbioBridgeConfig) -> Arc<Self> {
        let read_meta_cache = Arc::new(Mutex::new(ReadMetaCache::new(config.read_meta_ttl)));
        client
            .coherence()
            .register_local_invalidator(Arc::new(ReadMetaCacheInvalidator(Arc::clone(
                &read_meta_cache,
            ))));
        Arc::new(Self {
            client,
            config,
            tables: Arc::new(Mutex::new(PerSessionTables::new())),
            read_meta_cache,
            next_usrbio_fh: AtomicU64::new(1),
        })
    }

    /// Exports all open per-session `FileHandle`s, `root_ino`s, and `authorized_inodes` (`R2 P0-1`).
    pub fn export_snapshot(&self) -> UsrbioClientBridgeSnapshot {
        let tbl = self.tables.lock();
        let mut sids: HashSet<u64> = tbl.root_ino.keys().copied().collect();
        sids.extend(tbl.handles.keys().copied());
        sids.extend(tbl.unreadable_handles.keys().copied());
        sids.extend(tbl.authorized_inodes.keys().copied());
        let mut sessions = Vec::with_capacity(sids.len());
        for sid in sids {
            let root_ino = tbl.root_ino.get(&sid).copied();
            let handles = tbl
                .handles
                .get(&sid)
                .map(|m| m.iter().map(|(&fh, h)| (fh, h.clone())).collect())
                .unwrap_or_default();
            let unreadable_handles = tbl
                .unreadable_handles
                .get(&sid)
                .map(|set| set.iter().copied().collect())
                .unwrap_or_default();
            let authorized_inodes = tbl
                .authorized_inodes
                .get(&sid)
                .map(|lru| lru.order.iter().copied().collect())
                .unwrap_or_default();
            sessions.push(UsrbioSessionBridgeSnapshot {
                session_id: sid,
                root_ino,
                handles,
                unreadable_handles,
                authorized_inodes,
            });
        }
        UsrbioClientBridgeSnapshot {
            next_usrbio_fh: self.next_usrbio_fh.load(Ordering::Acquire),
            sessions,
        }
    }

    /// Restores a [`UsrbioClientBridgeSnapshot`] on a standby Mount Daemon (`ADR-0007`, `R2 P0-1`).
    pub fn import_snapshot(&self, snap: UsrbioClientBridgeSnapshot) {
        self.next_usrbio_fh
            .store(snap.next_usrbio_fh.max(1), Ordering::Release);
        let mut tbl = self.tables.lock();
        tbl.root_ino.clear();
        tbl.handles.clear();
        tbl.unreadable_handles.clear();
        tbl.authorized_inodes.clear();
        tbl.closed_sessions.clear();
        for s in snap.sessions {
            if let Some(root) = s.root_ino {
                tbl.root_ino.insert(s.session_id, root);
            }
            if !s.handles.is_empty() {
                tbl.handles
                    .insert(s.session_id, s.handles.into_iter().collect());
            }
            if !s.unreadable_handles.is_empty() {
                tbl.unreadable_handles
                    .insert(s.session_id, s.unreadable_handles.into_iter().collect());
            }
            if !s.authorized_inodes.is_empty() {
                let mut lru = LruInodeSet::new(MAX_AUTHORIZED_INODES_PER_SESSION);
                for ino in s.authorized_inodes {
                    lru.insert(ino);
                }
                tbl.authorized_inodes.insert(s.session_id, lru);
            }
        }
    }

    /// Computes `(session_root_ino, session_mount_prefix)` safely using strict relative subpath
    /// normalization (`P1-3` — NEVER `Path::join("/") -> "/"`!).
    async fn resolve_session_scope(
        &self,
        ctx: &SessionIsolationCtx,
    ) -> Result<(InodeId, Option<PathBuf>)> {
        let sub_segs = normalize_subpath(&ctx.mount_subpath)?;
        let session_prefix = self.config.mountpoint.as_ref().map(|base| {
            let mut pb = base.clone();
            for s in &sub_segs {
                pb.push(s);
            }
            pb
        });

        if let Some(root_ino) = self.tables.lock().root_ino.get(&ctx.session_id).copied() {
            return Ok((root_ino, session_prefix));
        }

        let mut cur = InodeId::ROOT;
        let mut cur_attr = if !ctx.bound_scope && !sub_segs.is_empty() {
            Some(self.client.getattr(InodeId::ROOT).await?.attr)
        } else {
            None
        };
        for seg in &sub_segs {
            if let Some(ref attr) = cur_attr {
                check_inode_access(ctx, attr, POSIX_X)?;
            }
            let attr = self.client.lookup(cur, seg).await?;
            if attr.file_type != FileType::Directory {
                return Err(ZulufsError::NotADirectory(seg.clone()));
            }
            cur = attr.inode_id;
            if !ctx.bound_scope {
                cur_attr = Some(attr);
            }
        }
        {
            let mut t = self.tables.lock();
            if !t.closed_sessions.contains(&ctx.session_id) {
                t.root_ino.insert(ctx.session_id, cur);
                t.authorize(ctx.session_id, cur);
            }
        }
        Ok((cur, session_prefix))
    }

    /// Reads `len` bytes from `ino` honoring `ADR-0004` & `ADR-0006`:
    /// - Sealed (`writer_count == 0`): reads via `L1DiskCache` (0 Raft writes!).
    /// - Active writer (`writer_count > 0`): runs a cancellation-safe temporary `open(write=false)`
    ///   (triggering `< 2 ms` `FlushWriteBuffer`!) -> `pread` -> `close` (`R6 P2-1`).
    async fn read_inode_data_close_to_open(
        &self,
        ctx: &SessionIsolationCtx,
        ino: InodeId,
        offset: u64,
        len: usize,
        force_refresh: bool,
    ) -> Result<Vec<u8>> {
        let cached = if force_refresh {
            None
        } else {
            self.read_meta_cache.lock().get(ino)
        };
        if let Some(meta) = cached
            && self.client.session().local_writer_count(ino) == 0
            && self.client.coherence().last_mutation_epoch(ino) <= meta.coherence_epoch
        {
            if meta.attr.file_type == FileType::Directory {
                return Err(ZulufsError::IsADirectory(format!("inode {ino:?}")));
            }
            if meta.attr.file_type != FileType::Regular {
                return Err(ZulufsError::InvalidArgument(format!(
                    "inode {ino:?} is not a regular file"
                )));
            }
            check_inode_access(ctx, &meta.attr, POSIX_R)?;
            if len == 0 {
                return Ok(Vec::new());
            }
            return self
                .client
                .pread_sealed_with_l1(
                    &meta.attr,
                    &meta.fence,
                    0,
                    meta.coherence_epoch,
                    offset,
                    len,
                )
                .await;
        }

        let coh_epoch = self.client.coherence().current_epoch();
        let ga = self.client.getattr(ino).await?;
        if ga.attr.file_type == FileType::Directory {
            return Err(ZulufsError::IsADirectory(format!("inode {ino:?}")));
        }
        if ga.attr.file_type != FileType::Regular {
            return Err(ZulufsError::InvalidArgument(format!(
                "inode {ino:?} is not a regular file"
            )));
        }
        check_inode_access(ctx, &ga.attr, POSIX_R)?;
        if len == 0 {
            return Ok(Vec::new());
        }
        if ga.writer_count == 0 && self.client.session().local_writer_count(ino) == 0 {
            self.read_meta_cache
                .lock()
                .put(ga.attr.clone(), ga.truncate_fence.clone(), coh_epoch);
            return self
                .client
                .pread_sealed_with_l1(&ga.attr, &ga.truncate_fence, 0, coh_epoch, offset, len)
                .await;
        }

        // `writer_count > 0`: MUST trigger `< 2 ms` `FlushWriteBuffer` via temporary read open,
        // wrapped in an un-aborted spawn so `EPOLLHUP` abort can NEVER leak a Meta reader handle (`R6 P2-1`)!
        let client = Arc::clone(&self.client);
        let (tx, rx) = oneshot::channel();
        tokio::spawn(async move {
            let open_res = client
                .open_with_origin(ino, false, false, None, MutationOrigin::Usrbio)
                .await;
            let res = match open_res {
                Ok((tmp_fh, _resp)) => {
                    let read_res = client.pread_handle(&tmp_fh, offset, len).await;
                    let _ = client
                        .close_with_origin(&tmp_fh, MutationOrigin::Usrbio)
                        .await;
                    read_res
                }
                Err(e) => Err(e),
            };
            let _ = tx.send(res);
        });
        rx.await
            .map_err(|_| ZulufsError::TransportClosed("temp open read task dropped".into()))?
    }

    /// Zero-copy DMA close-to-open read landing bytes directly into `dst` (`/dev/shm` Read slab)
    /// with `0` intermediate `Vec<u8>` copies on the primary replica path (`ADR-0004`, `ADR-0015`).
    async fn read_inode_data_close_to_open_dma(
        &self,
        ctx: &SessionIsolationCtx,
        ino: InodeId,
        offset: u64,
        dst: ExternalRmaSlice,
        force_refresh: bool,
    ) -> Result<DmaReadOutcome> {
        let cached = if force_refresh {
            None
        } else {
            self.read_meta_cache.lock().get(ino)
        };
        if let Some(meta) = cached
            && self.client.session().local_writer_count(ino) == 0
            && self.client.coherence().last_mutation_epoch(ino) <= meta.coherence_epoch
        {
            if meta.attr.file_type == FileType::Directory {
                return Err(ZulufsError::IsADirectory(format!("inode {ino:?}")));
            }
            if meta.attr.file_type != FileType::Regular {
                return Err(ZulufsError::InvalidArgument(format!(
                    "inode {ino:?} is not a regular file"
                )));
            }
            check_inode_access(ctx, &meta.attr, POSIX_R)?;
            if dst.is_empty() {
                return Ok(DmaReadOutcome::DirectInPlace(0));
            }
            return self
                .client
                .pread_sealed_with_l1_into_dma(
                    &meta.attr,
                    &meta.fence,
                    0,
                    meta.coherence_epoch,
                    offset,
                    dst,
                )
                .await;
        }

        let coh_epoch = self.client.coherence().current_epoch();
        let ga = self.client.getattr(ino).await?;
        if ga.attr.file_type == FileType::Directory {
            return Err(ZulufsError::IsADirectory(format!("inode {ino:?}")));
        }
        if ga.attr.file_type != FileType::Regular {
            return Err(ZulufsError::InvalidArgument(format!(
                "inode {ino:?} is not a regular file"
            )));
        }
        check_inode_access(ctx, &ga.attr, POSIX_R)?;
        if dst.is_empty() {
            return Ok(DmaReadOutcome::DirectInPlace(0));
        }
        if ga.writer_count == 0 && self.client.session().local_writer_count(ino) == 0 {
            self.read_meta_cache
                .lock()
                .put(ga.attr.clone(), ga.truncate_fence.clone(), coh_epoch);
            return self
                .client
                .pread_sealed_with_l1_into_dma(
                    &ga.attr,
                    &ga.truncate_fence,
                    0,
                    coh_epoch,
                    offset,
                    dst,
                )
                .await;
        }

        let client = Arc::clone(&self.client);
        let peer_rec = current_peer_recorder();
        let detached_rec = current_detached_dma_recorder();
        let barrier_reg = current_dma_barrier_registrar();
        let (mut tx, rx) = oneshot::channel();
        let (dma_done_tx, dma_done_rx) = watch::channel(false);
        register_active_dma_barrier(dma_done_rx);
        let mut dma_signal = Some(DmaStoppedSignal(dma_done_tx));
        let mut dst_opt = Some(dst);
        tokio::spawn(async move {
            let mut open_started = false;
            let mut open_fut = std::pin::pin!(client.open_with_origin(
                ino,
                false,
                false,
                None,
                MutationOrigin::Usrbio,
            ));
            let open_res = tokio::select! {
                biased;
                _ = tx.closed() => {
                    // P1-1: Caller timed out/disconnected before `open_with_origin` completed.
                    // Zero DMA ever started -> drop `dst` and unblock `wait_dma_stopped()` in 0 ms,
                    // then drain `open_fut` ONLY if it was actually polled (never start a spurious
                    // `NsOpen` + `FlushWriteBuffer` after pre-poll cancel!) and close any returned
                    // handle so Meta `reader_count` never leaks.
                    drop(dst_opt.take());
                    drop(dma_signal.take());
                    if open_started
                        && let Ok((tmp_fh, _resp)) = open_fut.await
                    {
                        let _ = client
                            .close_with_origin(&tmp_fh, MutationOrigin::Usrbio)
                            .await;
                    }
                    return;
                }
                res = std::future::poll_fn(|cx| {
                    open_started = true;
                    open_fut.as_mut().poll(cx)
                }) => res,
            };
            let res = match open_res {
                Ok((tmp_fh, _resp)) => {
                    let dst = dst_opt.take().expect("dst present before DMA");
                    // P0-5 + P1-1: Scope recorders strictly around DMA, immediately cancel
                    // `pread_handle_into_dma` when `rx` drops, then signal `dma_stopped` BEFORE
                    // `close_with_origin` runs in background!
                    let read_res =
                        run_with_usrbio_recorders(peer_rec, detached_rec, barrier_reg, async {
                            tokio::select! {
                                biased;
                                _ = tx.closed() => Err(ZulufsError::TransportClosed(
                                    "USRBIO read cancelled during DMA".into(),
                                )),
                                res = client.pread_handle_into_dma(&tmp_fh, offset, dst) => res,
                            }
                        })
                        .await;
                    drop(dma_signal.take());
                    let _ = client
                        .close_with_origin(&tmp_fh, MutationOrigin::Usrbio)
                        .await;
                    read_res
                }
                Err(e) => {
                    drop(dst_opt.take());
                    drop(dma_signal.take());
                    Err(e)
                }
            };
            let _ = tx.send(res);
        });
        rx.await
            .map_err(|_| ZulufsError::TransportClosed("temp open DMA read task dropped".into()))?
    }

    async fn handle_open_or_create(
        &self,
        session_id: u64,
        readable: bool,
        fut_factory: impl Future<Output = Result<(FileHandle, InodeAttr)>> + Send + 'static,
    ) -> Result<(u64, InodeAttr)> {
        if !self.tables.lock().begin_in_flight(session_id) {
            return Err(ZulufsError::StaleHandle(format!(
                "USRBIO session {session_id} closed"
            )));
        }
        let tables = Arc::clone(&self.tables);
        let client = Arc::clone(&self.client);
        let next_fh = self.next_usrbio_fh.fetch_add(1, Ordering::AcqRel);
        let (tx, rx) = oneshot::channel();

        // Un-aborted spawn guarantees `EPOLLHUP` abort of outer `handle_op` can NEVER leak a
        // Meta `FileHandle` / `writer_count` / `OrphanInode` (`R5 P1-1`).
        tokio::spawn(async move {
            struct InFlightGuard {
                tables: Arc<Mutex<PerSessionTables>>,
                session_id: u64,
            }
            impl Drop for InFlightGuard {
                fn drop(&mut self) {
                    self.tables.lock().finish_in_flight(self.session_id);
                }
            }
            let _guard = InFlightGuard {
                tables: Arc::clone(&tables),
                session_id,
            };

            let res = fut_factory.await;
            match res {
                Ok((fh, attr)) => {
                    let should_close = {
                        let mut t = tables.lock();
                        if t.closed_sessions.contains(&session_id) || tx.is_closed() {
                            true
                        } else {
                            t.authorize(session_id, attr.inode_id);
                            t.handles
                                .entry(session_id)
                                .or_default()
                                .insert(next_fh, fh.clone());
                            if !readable {
                                t.unreadable_handles
                                    .entry(session_id)
                                    .or_default()
                                    .insert(next_fh);
                            }
                            false
                        }
                    };
                    if should_close {
                        let _ = client.close_with_origin(&fh, MutationOrigin::Usrbio).await;
                        return;
                    }
                    if tx.send(Ok((next_fh, attr))).is_err() {
                        // Outer receiver dropped right after insertion -> remove & close cleanly!
                        let popped = {
                            let mut t = tables.lock();
                            let _ = t.clear_handle_unreadable(session_id, next_fh);
                            t.handles
                                .get_mut(&session_id)
                                .and_then(|m| m.remove(&next_fh))
                        };
                        if let Some(leaked_fh) = popped {
                            let _ = client
                                .close_with_origin(&leaked_fh, MutationOrigin::Usrbio)
                                .await;
                        }
                    }
                }
                Err(e) => {
                    let _ = tx.send(Err(e));
                }
            }
        });

        rx.await
            .map_err(|_| ZulufsError::TransportClosed("USRBIO open task dropped".into()))?
    }

    async fn handle_op_inner(
        &self,
        ctx: &SessionIsolationCtx,
        req: UsrbioRequest,
    ) -> Result<UsrbioResponse> {
        match req {
            UsrbioRequest::Ping => Ok(UsrbioResponse::U64(ctx.session_id)),
            UsrbioRequest::Stat { path } => {
                let (root_ino, prefix) = self.resolve_session_scope(ctx).await?;
                let (ino, _attr, _) = self
                    .client
                    .resolve_path_sandboxed_with_check(
                        root_ino,
                        &path,
                        prefix.as_deref(),
                        true,
                        |d| check_inode_access(ctx, d, POSIX_X),
                    )
                    .await?;
                self.tables.lock().authorize(ctx.session_id, ino);
                let coh_epoch = self.client.coherence().current_epoch();
                let ga = self.client.getattr(ino).await?;
                if ga.writer_count == 0 {
                    self.read_meta_cache.lock().put(
                        ga.attr.clone(),
                        ga.truncate_fence.clone(),
                        coh_epoch,
                    );
                } else {
                    self.read_meta_cache.lock().invalidate(ino);
                }
                Ok(UsrbioResponse::Attr(ga.attr))
            }
            UsrbioRequest::Mkdir { path, mode } => {
                let (root_ino, prefix) = self.resolve_session_scope(ctx).await?;
                let (parent_ino, parent_attr, leaf, _) = self
                    .client
                    .resolve_parent_sandboxed_with_check(root_ino, &path, prefix.as_deref(), |d| {
                        check_inode_access(ctx, d, POSIX_X)
                    })
                    .await?;
                check_inode_access(ctx, &parent_attr, POSIX_W | POSIX_X)?;
                let (uid, gid, new_mode) =
                    derive_create_owner_and_mode(ctx, &parent_attr, mode, true);
                let attr = self
                    .client
                    .mkdir_as(
                        parent_ino,
                        &leaf,
                        new_mode,
                        uid,
                        gid,
                        MutationOrigin::Usrbio,
                    )
                    .await?;
                self.tables.lock().authorize(ctx.session_id, attr.inode_id);
                Ok(UsrbioResponse::Attr(attr))
            }
            UsrbioRequest::Create {
                path,
                mode,
                expected_size,
            } => {
                let (root_ino, prefix) = self.resolve_session_scope(ctx).await?;
                let (parent_ino, parent_attr, leaf, _) = self
                    .client
                    .resolve_parent_sandboxed_with_check(root_ino, &path, prefix.as_deref(), |d| {
                        check_inode_access(ctx, d, POSIX_X)
                    })
                    .await?;
                check_inode_access(ctx, &parent_attr, POSIX_W | POSIX_X)?;
                let (uid, gid, new_mode) =
                    derive_create_owner_and_mode(ctx, &parent_attr, mode, false);
                let c = Arc::clone(&self.client);
                let (handle_id, attr) = self
                    .handle_open_or_create(ctx.session_id, true, async move {
                        c.create_as(
                            parent_ino,
                            &leaf,
                            new_mode,
                            uid,
                            gid,
                            expected_size,
                            MutationOrigin::Usrbio,
                        )
                        .await
                    })
                    .await?;
                Ok(UsrbioResponse::HandleAttr { handle_id, attr })
            }
            UsrbioRequest::Open { path, write, trunc } => {
                let (root_ino, prefix) = self.resolve_session_scope(ctx).await?;
                let (ino, attr, _) = self
                    .client
                    .resolve_path_sandboxed_with_check(
                        root_ino,
                        &path,
                        prefix.as_deref(),
                        true,
                        |d| check_inode_access(ctx, d, POSIX_X),
                    )
                    .await?;
                if attr.file_type == FileType::Directory && (write || trunc) {
                    return Err(ZulufsError::IsADirectory(path));
                }
                if write || trunc {
                    check_inode_access(ctx, &attr, POSIX_W)?;
                }
                if !write {
                    check_inode_access(ctx, &attr, POSIX_R)?;
                }
                let readable = !write || check_inode_access(ctx, &attr, POSIX_R).is_ok();
                let c = Arc::clone(&self.client);
                let rmc = Arc::clone(&self.read_meta_cache);
                let (handle_id, attr) = self
                    .handle_open_or_create(ctx.session_id, readable, async move {
                        let coh = c.coherence().current_epoch();
                        let (fh, resp) = c
                            .open_with_origin(ino, write, trunc, None, MutationOrigin::Usrbio)
                            .await?;
                        if !write && resp.writer_count == 0 {
                            rmc.lock()
                                .put(resp.attr.clone(), resp.truncate_fence.clone(), coh);
                        } else {
                            rmc.lock().invalidate(ino);
                        }
                        Ok((fh, resp.attr))
                    })
                    .await?;
                Ok(UsrbioResponse::HandleAttr { handle_id, attr })
            }
            UsrbioRequest::Close { handle_id } => {
                // Pop handle atomically + close inside un-aborted spawn (`R6 P2-1`).
                let fh_opt = {
                    let mut t = self.tables.lock();
                    let _ = t.clear_handle_unreadable(ctx.session_id, handle_id);
                    t.handles
                        .get_mut(&ctx.session_id)
                        .and_then(|m| m.remove(&handle_id))
                };
                let Some(fh) = fh_opt else {
                    return Err(ZulufsError::StaleHandle(format!(
                        "unknown USRBIO handle {handle_id}"
                    )));
                };
                let client = Arc::clone(&self.client);
                let (tx, rx) = oneshot::channel();
                tokio::spawn(async move {
                    let res = client.close_with_origin(&fh, MutationOrigin::Usrbio).await;
                    let _ = tx.send(res);
                });
                rx.await
                    .map_err(|_| ZulufsError::TransportClosed("close task dropped".into()))??;
                Ok(UsrbioResponse::Empty)
            }
            UsrbioRequest::Fsync { handle_id } => {
                let fh = self
                    .tables
                    .lock()
                    .handles
                    .get(&ctx.session_id)
                    .and_then(|m| m.get(&handle_id).cloned())
                    .ok_or_else(|| {
                        ZulufsError::StaleHandle(format!("unknown USRBIO handle {handle_id}"))
                    })?;
                let attr = self
                    .client
                    .fsync_with_origin(&fh, MutationOrigin::Usrbio)
                    .await?;
                Ok(UsrbioResponse::U64(attr.size))
            }
            UsrbioRequest::PreadPath {
                path,
                offset,
                len,
                dst,
            } => {
                let (root_ino, prefix) = self.resolve_session_scope(ctx).await?;
                let (ino, attr, _) = self
                    .client
                    .resolve_path_sandboxed_with_check(
                        root_ino,
                        &path,
                        prefix.as_deref(),
                        true,
                        |d| check_inode_access(ctx, d, POSIX_X),
                    )
                    .await?;
                if attr.file_type == FileType::Directory {
                    return Err(ZulufsError::IsADirectory(path));
                }
                check_inode_access(ctx, &attr, POSIX_R)?;
                self.tables.lock().authorize(ctx.session_id, ino);
                if let Some(target) = dst {
                    match self
                        .read_inode_data_close_to_open_dma(
                            ctx,
                            ino,
                            offset,
                            target.into_dma_slice(),
                            false,
                        )
                        .await?
                    {
                        DmaReadOutcome::DirectInPlace(n) => Ok(UsrbioResponse::DmaReadCompleted {
                            bytes_transferred: n,
                            aux_flags: 0,
                        }),
                        DmaReadOutcome::FallbackBytes(data) => Ok(UsrbioResponse::Bytes(data)),
                    }
                } else {
                    let data = self
                        .read_inode_data_close_to_open(ctx, ino, offset, len, false)
                        .await?;
                    Ok(UsrbioResponse::Bytes(data))
                }
            }
            UsrbioRequest::PreadHandle {
                handle_id,
                offset,
                len,
                dst,
            } => {
                let fh = {
                    let t = self.tables.lock();
                    if t.is_handle_unreadable(ctx.session_id, handle_id) {
                        return Err(ZulufsError::PermissionDenied(format!(
                            "USRBIO handle {handle_id} was opened write-only"
                        )));
                    }
                    t.handles
                        .get(&ctx.session_id)
                        .and_then(|m| m.get(&handle_id).cloned())
                        .ok_or_else(|| {
                            ZulufsError::StaleHandle(format!("unknown USRBIO handle {handle_id}"))
                        })?
                };
                if let Some(target) = dst {
                    match self
                        .client
                        .pread_handle_into_dma(&fh, offset, target.into_dma_slice())
                        .await?
                    {
                        DmaReadOutcome::DirectInPlace(n) => Ok(UsrbioResponse::DmaReadCompleted {
                            bytes_transferred: n,
                            aux_flags: 0,
                        }),
                        DmaReadOutcome::FallbackBytes(data) => Ok(UsrbioResponse::Bytes(data)),
                    }
                } else {
                    let data = self.client.pread_handle(&fh, offset, len).await?;
                    Ok(UsrbioResponse::Bytes(data))
                }
            }
            UsrbioRequest::PwriteHandle {
                handle_id,
                offset,
                data,
            } => {
                let fh = self
                    .tables
                    .lock()
                    .handles
                    .get(&ctx.session_id)
                    .and_then(|m| m.get(&handle_id).cloned())
                    .ok_or_else(|| {
                        ZulufsError::StaleHandle(format!("unknown USRBIO handle {handle_id}"))
                    })?;
                let n = self
                    .client
                    .pwrite_dma_with_origin(
                        &fh,
                        offset,
                        data.into_dma_slice(),
                        MutationOrigin::Usrbio,
                    )
                    .await?;
                Ok(UsrbioResponse::Written(n))
            }
            UsrbioRequest::PwritePath { path, offset, data } => {
                let (root_ino, prefix) = self.resolve_session_scope(ctx).await?;
                let existing = self
                    .client
                    .resolve_path_sandboxed_with_check(
                        root_ino,
                        &path,
                        prefix.as_deref(),
                        true,
                        |d| check_inode_access(ctx, d, POSIX_X),
                    )
                    .await;
                let client = Arc::clone(&self.client);
                let peer_rec = current_peer_recorder();
                let detached_rec = current_detached_dma_recorder();
                let barrier_reg = current_dma_barrier_registrar();
                let mut slice_opt = Some(data.into_dma_slice());
                let (mut tx, rx) = oneshot::channel();
                match existing {
                    Ok((ino, attr, _)) => {
                        if attr.file_type == FileType::Directory {
                            return Err(ZulufsError::IsADirectory(path));
                        }
                        check_inode_access(ctx, &attr, POSIX_W)?;
                        self.tables.lock().authorize(ctx.session_id, ino);
                        let (dma_done_tx, dma_done_rx) = watch::channel(false);
                        register_active_dma_barrier(dma_done_rx);
                        let mut dma_signal = Some(DmaStoppedSignal(dma_done_tx));
                        tokio::spawn(async move {
                            let mut open_started = false;
                            let mut open_fut = std::pin::pin!(client.open_with_origin(
                                ino,
                                true,
                                false,
                                None,
                                MutationOrigin::Usrbio,
                            ));
                            let open_res = tokio::select! {
                                biased;
                                _ = tx.closed() => {
                                    // P1-1: Zero DMA ever started -> drop slice & unblock
                                    // `wait_dma_stopped()` immediately, then drain `open_fut` ONLY
                                    // if it was actually polled and close any returned handle so
                                    // `writer_count` never leaks.
                                    drop(slice_opt.take());
                                    drop(dma_signal.take());
                                    if open_started
                                        && let Ok((fh, _)) = open_fut.await
                                    {
                                        let _ = client
                                            .close_with_origin(&fh, MutationOrigin::Usrbio)
                                            .await;
                                    }
                                    return;
                                }
                                res = std::future::poll_fn(|cx| {
                                    open_started = true;
                                    open_fut.as_mut().poll(cx)
                                }) => res,
                            };
                            let res = match open_res {
                                Ok((fh, _)) => {
                                    let dma_slice =
                                        slice_opt.take().expect("dma_slice present before DMA");
                                    let wres = run_with_usrbio_recorders(
                                        peer_rec,
                                        detached_rec,
                                        barrier_reg,
                                        async {
                                            tokio::select! {
                                                biased;
                                                _ = tx.closed() => Err(ZulufsError::TransportClosed(
                                                    "USRBIO pwrite cancelled during DMA".into(),
                                                )),
                                                res = client.pwrite_dma_with_origin(
                                                    &fh,
                                                    offset,
                                                    dma_slice,
                                                    MutationOrigin::Usrbio,
                                                ) => res,
                                            }
                                        },
                                    )
                                    .await;
                                    drop(dma_signal.take());
                                    let _ =
                                        client.close_with_origin(&fh, MutationOrigin::Usrbio).await;
                                    wres
                                }
                                Err(e) => {
                                    drop(slice_opt.take());
                                    drop(dma_signal.take());
                                    Err(e)
                                }
                            };
                            let _ = tx.send(res);
                        });
                    }
                    Err(ZulufsError::EntryNotFound(_)) => {
                        let (parent_ino, parent_attr, leaf, _) = self
                            .client
                            .resolve_parent_sandboxed_with_check(
                                root_ino,
                                &path,
                                prefix.as_deref(),
                                |d| check_inode_access(ctx, d, POSIX_X),
                            )
                            .await?;
                        check_inode_access(ctx, &parent_attr, POSIX_W | POSIX_X)?;
                        let (uid, gid, new_mode) =
                            derive_create_owner_and_mode(ctx, &parent_attr, 0o644, false);
                        let (dma_done_tx, dma_done_rx) = watch::channel(false);
                        register_active_dma_barrier(dma_done_rx);
                        let mut dma_signal = Some(DmaStoppedSignal(dma_done_tx));
                        tokio::spawn(async move {
                            let mut create_started = false;
                            let mut create_fut = std::pin::pin!(client.create_as(
                                parent_ino,
                                &leaf,
                                new_mode,
                                uid,
                                gid,
                                None,
                                MutationOrigin::Usrbio,
                            ));
                            let create_res = tokio::select! {
                                biased;
                                _ = tx.closed() => {
                                    // P1-1: Zero DMA ever started -> drop slice & unblock
                                    // `wait_dma_stopped()` immediately, then drain `create_fut`
                                    // ONLY if it was actually polled (preventing ghost 0-byte file
                                    // creation on pre-poll cancel!) and close any returned handle
                                    // so `writer_count` never leaks.
                                    drop(slice_opt.take());
                                    drop(dma_signal.take());
                                    if create_started
                                        && let Ok((fh, _)) = create_fut.await
                                    {
                                        let _ = client
                                            .close_with_origin(&fh, MutationOrigin::Usrbio)
                                            .await;
                                    }
                                    return;
                                }
                                res = std::future::poll_fn(|cx| {
                                    create_started = true;
                                    create_fut.as_mut().poll(cx)
                                }) => res,
                            };
                            let res = match create_res {
                                Ok((fh, _)) => {
                                    let dma_slice =
                                        slice_opt.take().expect("dma_slice present before DMA");
                                    let wres = run_with_usrbio_recorders(
                                        peer_rec,
                                        detached_rec,
                                        barrier_reg,
                                        async {
                                            tokio::select! {
                                                biased;
                                                _ = tx.closed() => Err(ZulufsError::TransportClosed(
                                                    "USRBIO pwrite cancelled during DMA".into(),
                                                )),
                                                res = client.pwrite_dma_with_origin(
                                                    &fh,
                                                    offset,
                                                    dma_slice,
                                                    MutationOrigin::Usrbio,
                                                ) => res,
                                            }
                                        },
                                    )
                                    .await;
                                    drop(dma_signal.take());
                                    let _ =
                                        client.close_with_origin(&fh, MutationOrigin::Usrbio).await;
                                    wres
                                }
                                Err(e) => {
                                    drop(slice_opt.take());
                                    drop(dma_signal.take());
                                    Err(e)
                                }
                            };
                            let _ = tx.send(res);
                        });
                    }
                    Err(e) => return Err(e),
                }
                let n = rx
                    .await
                    .map_err(|_| ZulufsError::TransportClosed("pwrite task dropped".into()))??;
                Ok(UsrbioResponse::Written(n))
            }
            UsrbioRequest::ReadRangesPath {
                items,
                total_slab_bytes,
                dst,
            } => {
                if items.len() > MAX_USRBIO_READ_RANGES_ITEMS {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "ReadRangesPath count {} exceeds maximum {MAX_USRBIO_READ_RANGES_ITEMS}",
                        items.len()
                    )));
                }
                let mut seen_paths: HashSet<&str> = HashSet::new();
                let mut unique_components = 0usize;
                for it in &items {
                    if seen_paths.insert(it.path.as_str()) {
                        let comps = validate_posix_path(&it.path)?;
                        unique_components = unique_components.saturating_add(comps);
                        if unique_components > MAX_USRBIO_READ_RANGES_UNIQUE_COMPONENTS {
                            return Err(ZulufsError::InvalidArgument(format!(
                                "ReadRangesPath unique components {unique_components} exceeds maximum {MAX_USRBIO_READ_RANGES_UNIQUE_COMPONENTS}"
                            )));
                        }
                    }
                }
                let (root_ino, prefix) = self.resolve_session_scope(ctx).await?;
                let mut resolved_cache: HashMap<String, InodeId> = HashMap::new();
                if let Some(target) = dst {
                    target.zero_volatile(0, total_slab_bytes)?;
                    let mut fallback: Option<Vec<u8>> = None;
                    for it in items {
                        let ino = if let Some(&cached_ino) = resolved_cache.get(&it.path) {
                            cached_ino
                        } else {
                            let (ino, attr, _) = self
                                .client
                                .resolve_path_sandboxed_with_check(
                                    root_ino,
                                    &it.path,
                                    prefix.as_deref(),
                                    true,
                                    |d| check_inode_access(ctx, d, POSIX_X),
                                )
                                .await?;
                            if attr.file_type == FileType::Directory {
                                return Err(ZulufsError::IsADirectory(it.path.clone()));
                            }
                            check_inode_access(ctx, &attr, POSIX_R)?;
                            self.tables.lock().authorize(ctx.session_id, ino);
                            resolved_cache.insert(it.path.clone(), ino);
                            ino
                        };
                        let dst_off = it.dst_offset as usize;
                        let req_len = it.len as usize;
                        if let Some(ref mut out) = fallback {
                            let got = self
                                .read_inode_data_close_to_open(ctx, ino, it.offset, req_len, false)
                                .await?;
                            let copy_len = got.len().min(req_len);
                            if dst_off + copy_len <= out.len() {
                                out[dst_off..dst_off + copy_len].copy_from_slice(&got[..copy_len]);
                            }
                            continue;
                        }
                        let sub = target.subslice(dst_off, req_len)?;
                        match self
                            .read_inode_data_close_to_open_dma(
                                ctx,
                                ino,
                                it.offset,
                                sub.into_dma_slice(),
                                false,
                            )
                            .await?
                        {
                            DmaReadOutcome::DirectInPlace(_) => {}
                            DmaReadOutcome::FallbackBytes(got) => {
                                let mut out = target.as_dma_slice().to_vec_volatile();
                                let clear_end = dst_off.saturating_add(req_len).min(out.len());
                                if dst_off < clear_end {
                                    out[dst_off..clear_end].fill(0);
                                }
                                let copy_len = got.len().min(req_len);
                                if dst_off + copy_len <= out.len() {
                                    out[dst_off..dst_off + copy_len]
                                        .copy_from_slice(&got[..copy_len]);
                                }
                                fallback = Some(out);
                            }
                        }
                    }
                    match fallback {
                        Some(out) => Ok(UsrbioResponse::Bytes(out)),
                        None => Ok(UsrbioResponse::DmaReadCompleted {
                            bytes_transferred: total_slab_bytes,
                            aux_flags: 0,
                        }),
                    }
                } else {
                    let mut out = vec![0u8; total_slab_bytes];
                    for it in items {
                        let ino = if let Some(&cached_ino) = resolved_cache.get(&it.path) {
                            cached_ino
                        } else {
                            let (ino, attr, _) = self
                                .client
                                .resolve_path_sandboxed_with_check(
                                    root_ino,
                                    &it.path,
                                    prefix.as_deref(),
                                    true,
                                    |d| check_inode_access(ctx, d, POSIX_X),
                                )
                                .await?;
                            if attr.file_type == FileType::Directory {
                                return Err(ZulufsError::IsADirectory(it.path.clone()));
                            }
                            check_inode_access(ctx, &attr, POSIX_R)?;
                            self.tables.lock().authorize(ctx.session_id, ino);
                            resolved_cache.insert(it.path.clone(), ino);
                            ino
                        };
                        let got = self
                            .read_inode_data_close_to_open(
                                ctx,
                                ino,
                                it.offset,
                                it.len as usize,
                                false,
                            )
                            .await?;
                        let dst_off = it.dst_offset as usize;
                        let copy_len = got.len().min(it.len as usize);
                        if dst_off + copy_len <= out.len() {
                            out[dst_off..dst_off + copy_len].copy_from_slice(&got[..copy_len]);
                        }
                    }
                    Ok(UsrbioResponse::Bytes(out))
                }
            }
            UsrbioRequest::ReadRangesInode {
                specs,
                total_slab_bytes,
                dst,
            } => {
                if specs.len() > MAX_USRBIO_READ_RANGES_ITEMS {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "ReadRangesInode count {} exceeds maximum {MAX_USRBIO_READ_RANGES_ITEMS}",
                        specs.len()
                    )));
                }
                // Enforce strict per-session raw `InodeId` authorization (`P1-2`), deduplicating
                // repeated inode specs so `self.tables` stays locked only once per unique inode.
                {
                    let mut checked_inodes = HashSet::with_capacity(specs.len().min(64));
                    let t = self.tables.lock();
                    for sp in &specs {
                        let ino = InodeId::from_raw(sp.inode_id);
                        if !checked_inodes.insert(ino) {
                            continue;
                        }
                        if !t.is_authorized(ctx.session_id, ino) {
                            return Err(ZulufsError::PermissionDenied(format!(
                                "inode {ino:?} not authorized for USRBIO session {}",
                                ctx.session_id
                            )));
                        }
                    }
                }
                if let Some(target) = dst {
                    target.zero_volatile(0, total_slab_bytes)?;
                    let mut fallback: Option<Vec<u8>> = None;
                    for sp in specs {
                        let ino = InodeId::from_raw(sp.inode_id);
                        let dst_off = sp.dst_offset as usize;
                        let req_len = sp.len as usize;
                        if let Some(ref mut out) = fallback {
                            let got = self
                                .read_inode_data_close_to_open(ctx, ino, sp.offset, req_len, false)
                                .await?;
                            let copy_len = got.len().min(req_len);
                            if dst_off + copy_len <= out.len() {
                                out[dst_off..dst_off + copy_len].copy_from_slice(&got[..copy_len]);
                            }
                            continue;
                        }
                        let sub = target.subslice(dst_off, req_len)?;
                        match self
                            .read_inode_data_close_to_open_dma(
                                ctx,
                                ino,
                                sp.offset,
                                sub.into_dma_slice(),
                                false,
                            )
                            .await?
                        {
                            DmaReadOutcome::DirectInPlace(_) => {}
                            DmaReadOutcome::FallbackBytes(got) => {
                                let mut out = target.as_dma_slice().to_vec_volatile();
                                let clear_end = dst_off.saturating_add(req_len).min(out.len());
                                if dst_off < clear_end {
                                    out[dst_off..clear_end].fill(0);
                                }
                                let copy_len = got.len().min(req_len);
                                if dst_off + copy_len <= out.len() {
                                    out[dst_off..dst_off + copy_len]
                                        .copy_from_slice(&got[..copy_len]);
                                }
                                fallback = Some(out);
                            }
                        }
                    }
                    match fallback {
                        Some(out) => Ok(UsrbioResponse::Bytes(out)),
                        None => Ok(UsrbioResponse::DmaReadCompleted {
                            bytes_transferred: total_slab_bytes,
                            aux_flags: 0,
                        }),
                    }
                } else {
                    let mut out = vec![0u8; total_slab_bytes];
                    for sp in specs {
                        let ino = InodeId::from_raw(sp.inode_id);
                        let got = self
                            .read_inode_data_close_to_open(
                                ctx,
                                ino,
                                sp.offset,
                                sp.len as usize,
                                false,
                            )
                            .await?;
                        let dst_off = sp.dst_offset as usize;
                        let copy_len = got.len().min(sp.len as usize);
                        if dst_off + copy_len <= out.len() {
                            out[dst_off..dst_off + copy_len].copy_from_slice(&got[..copy_len]);
                        }
                    }
                    Ok(UsrbioResponse::Bytes(out))
                }
            }
            UsrbioRequest::SealAndAtomicRename {
                handle_id,
                tmp_path,
                dst_path,
            } => {
                for attempt in 0..4u8 {
                    let (root_ino, prefix) = self.resolve_session_scope(ctx).await?;
                    let (tmp_parent, tmp_parent_attr, tmp_name, _) = self
                        .client
                        .resolve_parent_sandboxed_with_check(
                            root_ino,
                            &tmp_path,
                            prefix.as_deref(),
                            |d| check_inode_access(ctx, d, POSIX_X),
                        )
                        .await?;
                    let (dst_parent, dst_parent_attr, dst_name, _) = self
                        .client
                        .resolve_parent_sandboxed_with_check(
                            root_ino,
                            &dst_path,
                            prefix.as_deref(),
                            |d| check_inode_access(ctx, d, POSIX_X),
                        )
                        .await?;
                    check_inode_access(ctx, &tmp_parent_attr, POSIX_W | POSIX_X)?;
                    check_inode_access(ctx, &dst_parent_attr, POSIX_W | POSIX_X)?;
                    let tmp_attr = self.client.lookup(tmp_parent, &tmp_name).await?;
                    if tmp_attr.file_type == FileType::Directory {
                        return Err(ZulufsError::IsADirectory(tmp_path));
                    }
                    if tmp_attr.file_type != FileType::Regular {
                        return Err(ZulufsError::InvalidArgument(format!(
                            "'{tmp_path}' is not a regular file"
                        )));
                    }
                    check_sticky_delete(ctx, &tmp_parent_attr, &tmp_attr)?;
                    let expected_dst = match self.client.lookup(dst_parent, &dst_name).await {
                        Ok(dst_attr) => {
                            check_sticky_delete(ctx, &dst_parent_attr, &dst_attr)?;
                            ExpectedDentry::Inode(dst_attr.inode_id)
                        }
                        Err(ZulufsError::EntryNotFound(_)) => ExpectedDentry::Absent,
                        Err(e) => return Err(e),
                    };
                    let sid = ctx.session_id;
                    let (fh, was_unreadable) = {
                        let mut t = self.tables.lock();
                        match t.handles.get(&sid).and_then(|m| m.get(&handle_id)) {
                            None => {
                                return Err(ZulufsError::StaleHandle(format!(
                                    "unknown USRBIO handle {handle_id}"
                                )));
                            }
                            Some(fh) if !fh.writable => {
                                return Err(ZulufsError::PermissionDenied(format!(
                                    "USRBIO handle {handle_id} is not open for writing"
                                )));
                            }
                            Some(fh) if fh.inode_id != tmp_attr.inode_id => {
                                return Err(ZulufsError::InvalidArgument(format!(
                                    "USRBIO handle {handle_id} inode {:?} does not match tmp_path '{tmp_path}' inode {:?}",
                                    fh.inode_id, tmp_attr.inode_id
                                )));
                            }
                            Some(_) => {}
                        }
                        if !t.begin_in_flight(sid) {
                            return Err(ZulufsError::TransportClosed(format!(
                                "USRBIO session {sid} already closed"
                            )));
                        }
                        let fh = t
                            .handles
                            .get_mut(&sid)
                            .and_then(|m| m.remove(&handle_id))
                            .expect("handle validated under tables lock");
                        let unreadable = t.clear_handle_unreadable(sid, handle_id);
                        (fh, unreadable)
                    };

                    // Un-aborted spawn with `InFlightGuard` so `EPOLLHUP` mid-seal never races with
                    // `on_session_closed` or leaks `writer_count` (`R6 P2-1`, R1 Part B P1 #2).
                    let client = Arc::clone(&self.client);
                    let tables = Arc::clone(&self.tables);
                    let caller_uid = ctx.peer_uid;
                    let expected_tmp_inode = tmp_attr.inode_id;
                    let (tx, rx) = oneshot::channel();
                    tokio::spawn(async move {
                        struct SealInFlightGuard {
                            tables: Arc<Mutex<PerSessionTables>>,
                            sid: u64,
                        }
                        impl Drop for SealInFlightGuard {
                            fn drop(&mut self) {
                                self.tables.lock().finish_in_flight(self.sid);
                            }
                        }
                        let _guard = SealInFlightGuard {
                            tables: Arc::clone(&tables),
                            sid,
                        };

                        let res = client
                            .seal_and_atomic_rename_checked_with_origin(
                                &fh,
                                tmp_parent,
                                &tmp_name,
                                dst_parent,
                                &dst_name,
                                caller_uid,
                                expected_tmp_inode,
                                expected_dst,
                                MutationOrigin::Usrbio,
                            )
                            .await;
                        if res.is_err() {
                            // On failure, re-insert handle ONLY if session is alive & caller still waiting!
                            let closed = {
                                let mut t = tables.lock();
                                if t.closed_sessions.contains(&sid) || tx.is_closed() {
                                    true
                                } else {
                                    t.handles
                                        .entry(sid)
                                        .or_default()
                                        .insert(handle_id, fh.clone());
                                    if was_unreadable {
                                        t.unreadable_handles
                                            .entry(sid)
                                            .or_default()
                                            .insert(handle_id);
                                    }
                                    false
                                }
                            };
                            if closed {
                                let _ = client.close_with_origin(&fh, MutationOrigin::Usrbio).await;
                            }
                        }
                        let _ = tx.send(res);
                    });
                    match rx
                        .await
                        .map_err(|_| ZulufsError::TransportClosed("seal task dropped".into()))?
                    {
                        Ok(attr) => {
                            return Ok(UsrbioResponse::Sealed {
                                inode_id: attr.inode_id,
                                size: attr.size,
                            });
                        }
                        Err(e) if is_dentry_guard_mismatch(&e) && attempt + 1 < 4 => continue,
                        Err(e) => return Err(e),
                    }
                }
                Err(ZulufsError::LockConflict(
                    "seal retry budget exhausted".into(),
                ))
            }
            UsrbioRequest::Unlink { path } => {
                for attempt in 0..4u8 {
                    let (root_ino, prefix) = self.resolve_session_scope(ctx).await?;
                    let (parent_ino, parent_attr, leaf, _) = self
                        .client
                        .resolve_parent_sandboxed_with_check(
                            root_ino,
                            &path,
                            prefix.as_deref(),
                            |d| check_inode_access(ctx, d, POSIX_X),
                        )
                        .await?;
                    check_inode_access(ctx, &parent_attr, POSIX_W | POSIX_X)?;
                    let target_attr = self.client.lookup(parent_ino, &leaf).await?;
                    check_sticky_delete(ctx, &parent_attr, &target_attr)?;
                    match self
                        .client
                        .unlink_checked_with_origin(
                            parent_ino,
                            &leaf,
                            ctx.peer_uid,
                            target_attr.inode_id,
                            MutationOrigin::Usrbio,
                        )
                        .await
                    {
                        Ok(()) => return Ok(UsrbioResponse::Empty),
                        Err(e) if is_dentry_guard_mismatch(&e) && attempt + 1 < 4 => continue,
                        Err(e) => return Err(e),
                    }
                }
                Err(ZulufsError::LockConflict(
                    "unlink retry budget exhausted".into(),
                ))
            }
            UsrbioRequest::Rmdir { path } => {
                for attempt in 0..4u8 {
                    let (root_ino, prefix) = self.resolve_session_scope(ctx).await?;
                    let (parent_ino, parent_attr, leaf, _) = self
                        .client
                        .resolve_parent_sandboxed_with_check(
                            root_ino,
                            &path,
                            prefix.as_deref(),
                            |d| check_inode_access(ctx, d, POSIX_X),
                        )
                        .await?;
                    check_inode_access(ctx, &parent_attr, POSIX_W | POSIX_X)?;
                    let target_attr = self.client.lookup(parent_ino, &leaf).await?;
                    check_sticky_delete(ctx, &parent_attr, &target_attr)?;
                    match self
                        .client
                        .rmdir_checked_with_origin(
                            parent_ino,
                            &leaf,
                            ctx.peer_uid,
                            target_attr.inode_id,
                            MutationOrigin::Usrbio,
                        )
                        .await
                    {
                        Ok(()) => return Ok(UsrbioResponse::Empty),
                        Err(e) if is_dentry_guard_mismatch(&e) && attempt + 1 < 4 => continue,
                        Err(e) => return Err(e),
                    }
                }
                Err(ZulufsError::LockConflict(
                    "rmdir retry budget exhausted".into(),
                ))
            }
            UsrbioRequest::Rename { src, dst } => {
                for attempt in 0..4u8 {
                    let (root_ino, prefix) = self.resolve_session_scope(ctx).await?;
                    let (src_parent, src_parent_attr, src_name, _) = self
                        .client
                        .resolve_parent_sandboxed_with_check(
                            root_ino,
                            &src,
                            prefix.as_deref(),
                            |d| check_inode_access(ctx, d, POSIX_X),
                        )
                        .await?;
                    let (dst_parent, dst_parent_attr, dst_name, dst_depth) = self
                        .client
                        .resolve_parent_sandboxed_with_check(
                            root_ino,
                            &dst,
                            prefix.as_deref(),
                            |d| check_inode_access(ctx, d, POSIX_X),
                        )
                        .await?;
                    check_inode_access(ctx, &src_parent_attr, POSIX_W | POSIX_X)?;
                    check_inode_access(ctx, &dst_parent_attr, POSIX_W | POSIX_X)?;
                    let src_attr = self.client.lookup(src_parent, &src_name).await?;
                    check_sticky_delete(ctx, &src_parent_attr, &src_attr)?;
                    if src_attr.file_type == FileType::Directory && src_parent != dst_parent {
                        check_inode_access(ctx, &src_attr, POSIX_W)?;
                    }
                    let expected_dst = match self.client.lookup(dst_parent, &dst_name).await {
                        Ok(dst_attr) => {
                            check_sticky_delete(ctx, &dst_parent_attr, &dst_attr)?;
                            ExpectedDentry::Inode(dst_attr.inode_id)
                        }
                        Err(ZulufsError::EntryNotFound(_)) => ExpectedDentry::Absent,
                        Err(e) => return Err(e),
                    };
                    if src_attr.file_type == FileType::Symlink {
                        let target = self.client.readlink(src_attr.inode_id).await?;
                        validate_symlink_target(dst_depth, &target, prefix.as_deref())?;
                    }
                    match self
                        .client
                        .rename_checked_with_origin(
                            src_parent,
                            &src_name,
                            dst_parent,
                            &dst_name,
                            ctx.peer_uid,
                            src_attr.inode_id,
                            expected_dst,
                            MutationOrigin::Usrbio,
                        )
                        .await
                    {
                        Ok(()) => return Ok(UsrbioResponse::Empty),
                        Err(e) if is_dentry_guard_mismatch(&e) && attempt + 1 < 4 => continue,
                        Err(e) => return Err(e),
                    }
                }
                Err(ZulufsError::LockConflict(
                    "rename retry budget exhausted".into(),
                ))
            }
            UsrbioRequest::Symlink { target, link_path } => {
                let (root_ino, prefix) = self.resolve_session_scope(ctx).await?;
                let (parent_ino, parent_attr, leaf, parent_depth) = self
                    .client
                    .resolve_parent_sandboxed_with_check(
                        root_ino,
                        &link_path,
                        prefix.as_deref(),
                        |d| check_inode_access(ctx, d, POSIX_X),
                    )
                    .await?;
                check_inode_access(ctx, &parent_attr, POSIX_W | POSIX_X)?;
                validate_symlink_target(parent_depth, &target, prefix.as_deref())?;
                let (uid, gid, _) = derive_create_owner_and_mode(ctx, &parent_attr, 0o777, false);
                let attr = self
                    .client
                    .symlink_as(parent_ino, &leaf, &target, uid, gid, MutationOrigin::Usrbio)
                    .await?;
                self.tables.lock().authorize(ctx.session_id, attr.inode_id);
                Ok(UsrbioResponse::Attr(attr))
            }
            UsrbioRequest::Readlink { path } => {
                let (root_ino, prefix) = self.resolve_session_scope(ctx).await?;
                let (ino, attr, parts) = self
                    .client
                    .resolve_path_sandboxed_with_check(
                        root_ino,
                        &path,
                        prefix.as_deref(),
                        false,
                        |d| check_inode_access(ctx, d, POSIX_X),
                    )
                    .await?;
                if attr.file_type != FileType::Symlink {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "'{path}' is not a symlink"
                    )));
                }
                let target = self.client.readlink(ino).await?;
                let parent_depth = parts.len().saturating_sub(1);
                validate_symlink_target(parent_depth, &target, prefix.as_deref())?;
                Ok(UsrbioResponse::Text(target))
            }
            UsrbioRequest::Link { src, dst } => {
                let (root_ino, prefix) = self.resolve_session_scope(ctx).await?;
                let (src_ino, src_attr, _) = self
                    .client
                    .resolve_path_sandboxed_with_check(
                        root_ino,
                        &src,
                        prefix.as_deref(),
                        false,
                        |d| check_inode_access(ctx, d, POSIX_X),
                    )
                    .await?;
                let (dst_parent, dst_parent_attr, dst_leaf, dst_depth) = self
                    .client
                    .resolve_parent_sandboxed_with_check(root_ino, &dst, prefix.as_deref(), |d| {
                        check_inode_access(ctx, d, POSIX_X)
                    })
                    .await?;
                check_inode_access(ctx, &dst_parent_attr, POSIX_W | POSIX_X)?;
                check_protected_hardlink(ctx, &src_attr)?;
                if src_attr.file_type == FileType::Symlink {
                    let target = self.client.readlink(src_ino).await?;
                    validate_symlink_target(dst_depth, &target, prefix.as_deref())?;
                }
                let attr = self
                    .client
                    .link_with_origin(src_ino, dst_parent, &dst_leaf, MutationOrigin::Usrbio)
                    .await?;
                self.tables.lock().authorize(ctx.session_id, attr.inode_id);
                Ok(UsrbioResponse::Attr(attr))
            }
            UsrbioRequest::Truncate { path, new_size } => {
                let (root_ino, prefix) = self.resolve_session_scope(ctx).await?;
                let (ino, attr, _) = self
                    .client
                    .resolve_path_sandboxed_with_check(
                        root_ino,
                        &path,
                        prefix.as_deref(),
                        true,
                        |d| check_inode_access(ctx, d, POSIX_X),
                    )
                    .await?;
                if attr.file_type == FileType::Directory {
                    return Err(ZulufsError::IsADirectory(path));
                }
                check_inode_access(ctx, &attr, POSIX_W)?;
                self.tables.lock().authorize(ctx.session_id, ino);
                let _ = self
                    .client
                    .truncate_with_origin(ino, new_size, MutationOrigin::Usrbio)
                    .await?;
                Ok(UsrbioResponse::Empty)
            }
            UsrbioRequest::ChunkKvPut {
                model_layout_salt,
                prefix_hash_128,
                replicas,
                ttl_ms,
                data,
            } => {
                // ALWAYS stamp `ctx.kv_namespace_id` from daemon-private `SessionIsolationCtx`!
                let key = zulufs_common::ChunkKvKey::new(
                    ctx.kv_namespace_id,
                    zulufs_common::ModelLayoutSalt(model_layout_salt),
                    prefix_hash_128,
                );
                let max_ttl = self.config.chunk_kv_max_ttl_ms.max(1);
                let bounded_ttl = match ttl_ms {
                    Some(0) => {
                        return Err(ZulufsError::InvalidArgument(
                            "ChunkKvPut ttl_ms must be > 0".into(),
                        ));
                    }
                    Some(ms) => Some(ms.min(max_ttl)),
                    None => None,
                };
                let written = self
                    .client
                    .chunk_kv()
                    .put_chunk_dma_with_ttl(key, data.into_dma_slice(), replicas, bounded_ttl)
                    .await?;
                Ok(UsrbioResponse::U64(written as u64))
            }
            UsrbioRequest::ChunkKvGet {
                model_layout_salt,
                prefix_hash_128,
                max_len,
                replicas,
                dst,
            } => {
                let key = zulufs_common::ChunkKvKey::new(
                    ctx.kv_namespace_id,
                    zulufs_common::ModelLayoutSalt(model_layout_salt),
                    prefix_hash_128,
                );
                if let Some(target) = dst {
                    match self
                        .client
                        .chunk_kv()
                        .get_chunk_into_dma(key, target.into_dma_slice(), replicas)
                        .await?
                    {
                        Some(n) => Ok(UsrbioResponse::DmaReadCompleted {
                            bytes_transferred: n,
                            aux_flags: 1,
                        }),
                        None => Ok(UsrbioResponse::OptionalBytes(None)),
                    }
                } else {
                    let got = self
                        .client
                        .chunk_kv()
                        .get_chunk(key, max_len, replicas)
                        .await?;
                    Ok(UsrbioResponse::OptionalBytes(got.map(|b| b.to_vec())))
                }
            }
            UsrbioRequest::ChunkKvBatchGet {
                model_layout_salt,
                prefix_hashes,
                max_item_len,
                replicas,
            } => {
                let salt = zulufs_common::ModelLayoutSalt(model_layout_salt);
                let keys: Vec<zulufs_common::ChunkKvKey> = prefix_hashes
                    .into_iter()
                    .map(|ph| zulufs_common::ChunkKvKey::new(ctx.kv_namespace_id, salt, ph))
                    .collect();
                let items = self
                    .client
                    .chunk_kv()
                    .batch_get_chunks(&keys, max_item_len, replicas)
                    .await?;
                let mut packed = Vec::with_capacity(4 + keys.len().saturating_mul(5));
                packed.extend_from_slice(&(items.len() as u32).to_le_bytes());
                for opt in items {
                    match opt {
                        Some(b) if b.len() <= max_item_len => {
                            packed.push(1);
                            packed.extend_from_slice(&(b.len() as u32).to_le_bytes());
                            packed.extend_from_slice(&b);
                        }
                        _ => {
                            packed.push(0);
                            packed.extend_from_slice(&0u32.to_le_bytes());
                        }
                    }
                }
                Ok(UsrbioResponse::Bytes(packed))
            }
            UsrbioRequest::ChunkKvDelete {
                model_layout_salt,
                prefix_hash_128,
                replicas,
            } => {
                let key = zulufs_common::ChunkKvKey::new(
                    ctx.kv_namespace_id,
                    zulufs_common::ModelLayoutSalt(model_layout_salt),
                    prefix_hash_128,
                );
                let existed = self.client.chunk_kv().delete_chunk(key, replicas).await?;
                Ok(UsrbioResponse::Bool(existed))
            }
        }
    }
}

impl UsrbioBackend for UsrbioClientBridge {
    fn handle_op<'a>(
        &'a self,
        ctx: &'a SessionIsolationCtx,
        req: UsrbioRequest,
        active_peers: ActivePeersTracker,
    ) -> Pin<Box<dyn Future<Output = Result<UsrbioResponse>> + Send + 'a>> {
        Box::pin(async move {
            let peers_for_active = active_peers.clone();
            let peers_for_detached = active_peers.clone();
            let peers_for_barrier = active_peers;
            let recorder = Arc::new(move |ep: &zulufs_transport::EndpointAddr| {
                peers_for_active.record_peer(ep.clone());
            });
            let detached_recorder = Arc::new(move |ep: &zulufs_transport::EndpointAddr| {
                peers_for_detached.record_detached_dma_peer(ep.clone());
            });
            let barrier_reg: DmaBarrierRegistrar = Arc::new(move |rx: watch::Receiver<bool>| {
                peers_for_barrier.register_dma_stopped_barrier(rx);
            });
            with_dma_barrier_registrar(
                barrier_reg,
                with_peer_recorder(
                    recorder,
                    with_detached_dma_recorder(detached_recorder, self.handle_op_inner(ctx, req)),
                ),
            )
            .await
        })
    }

    fn on_session_closed<'a>(
        &'a self,
        session_id: u64,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let leaked_handles: Vec<FileHandle> = {
                let mut t = self.tables.lock();
                t.closed_sessions.insert(session_id);
                t.root_ino.remove(&session_id);
                t.authorized_inodes.remove(&session_id);
                t.unreadable_handles.remove(&session_id);
                let handles = t
                    .handles
                    .remove(&session_id)
                    .map(|m| m.into_values().collect())
                    .unwrap_or_default();
                if t.in_flight_ops.get(&session_id).copied().unwrap_or(0) == 0 {
                    t.closed_sessions.remove(&session_id);
                }
                handles
            };
            for fh in leaked_handles {
                let _ = self
                    .client
                    .close_with_origin(&fh, MutationOrigin::Usrbio)
                    .await;
            }
        })
    }
}
