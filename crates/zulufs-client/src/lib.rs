//! Layer 3 distributed client SDK (`ZulufsClient`):
//! - Leader-following Meta RPC routing (`RouterCache`) + lazy permanent `AllocView` cache +
//!   partition-generation-validated `Negative Dentry` cache
//! - Node-aggregated `ClientSessionLease` (`1 s` heartbeat, `2.5 s` self-lock, `< 2 ms`
//!   `FlushWriteBuffer` & `< 5 ms` `RevokeWriteBuffer` callbacks)
//! - Optional node-local NVMe `L1` read cache keyed by `(InodeId, data_generation, chunk_idx, block_idx)`
//! - Origin-tagged async cross-plane `USRBIO <-> FUSE` invalidation bus (`CoherenceBus`)
//! - 3-boundary `#D064` mount-root symlink traversal sandbox (`validate_symlink_target` + `resolve_path_sandboxed`)
//! - Full POSIX metadata operations, `ExclusiveBuffered` `<= 64 KiB` `v == 1` `TinyKV` coalescing,
//!   bounded `<= 2 MiB` sliding-window RMA, `fsync` `CommitWriteBarrier`, `SealAndAtomicRename`,
//!   `pending_zero_offset` drain & read zero-masking, and `ENOSPC` fallback.

pub mod chunk_kv_client;
pub mod ckpt_writer;
pub mod coherence;
pub mod file_io;
pub mod hedged_reader;
pub mod l1_disk_cache;
pub mod router_cache;
pub mod session_agent;

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::path::{Component, Path};
use std::sync::Arc;
use std::time::{Duration, Instant};

use zulufs_common::{
    CHUNK_SIZE_BYTES, CheckUnsupportedOpReq, CheckedRenameReq, CheckedRmdirReq,
    CheckedSealAndAtomicRenameReq, CheckedUnlinkReq, CloseFileReq, CommitWriteBarrierReq,
    CreateReq, DirCursor, DirMeta, DirQuota, DrainPendingZeroReq, ExpectedDentry, FileType,
    FlockMode, FlockReq, GetDirQuotaReq, GetDirQuotaResp, GetattrReq, GetattrResp, HomeShardId,
    InodeAttr, InodeAttrResp, InodeId, InodeTruncateFence, LinkReq, ListInodesReq, ListInodesResp,
    ListTrashReq, ListTrashResp, LookupDentryResp, LookupReq, MAX_POSIX_PATH_COMPONENTS, MkdirReq,
    OpenFileReq, OpenFileResp, PlacementGetShardMapResp, PlacementRegisterShardReq, PreShardDirReq,
    PurgeTrashReq, PurgeTrashResp, ReaddirReq, ReaddirResp, ReadlinkReq, ReadlinkResp, RenameReq,
    RestoreTrashReq, Result, RmdirReq, RpcOpCode, SealAndAtomicRenameReq, SetDirQuotaReq,
    SetattrReq, SplitDirSubrangeReq, SplitDirSubrangeResp, SymlinkReq, TINY_KV_MAX_BYTES,
    TruncateReq, UnlinkReq, UnsupportedOpKind, WriteBufferMode, ZulufsError, validate_posix_path,
};
use zulufs_io::{AlignedBufferPool, BufferPoolConfig};
use zulufs_transport::{
    DualModeConfig, DualModeTransport, EndpointAddr, ExternalRmaSlice, RdmaMrRole, TcpTransport,
};

pub use chunk_kv_client::{ChunkKvClient, ChunkKvClientConfig};
pub use ckpt_writer::{CheckpointWriter, DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS};
pub use coherence::{CoherenceBus, FuseInvalidator, LocalCacheInvalidator, MutationOrigin};
pub use file_io::{
    DmaBarrierRegistrar, PeerRecorder, current_detached_dma_recorder,
    current_dma_barrier_registrar, current_peer_recorder, register_active_dma_barrier,
    with_detached_dma_recorder, with_dma_barrier_registrar, with_peer_recorder,
};
pub use hedged_reader::{DmaReadOutcome, HedgedReader, HedgedReaderConfig, HedgedReaderStats};
pub use l1_disk_cache::{
    L1_BLOCK_SIZE_BYTES, L1_BLOCKS_PER_CHUNK, L1BlockKey, L1CacheConfig, L1CacheStats, L1DiskCache,
};
pub use router_cache::{DEFAULT_NEGATIVE_DENTRY_TTL, NegativeDentryStats, RouterCache};
pub use session_agent::{LocalInodeState, SessionAgent, SessionAgentSnapshot};

/// Maximum symlink expansion depth (`POSIX SYMLOOP_MAX = 40`).
pub const MAX_SYMLINK_DEPTH: usize = 40;
/// Maximum total component walk steps permitted in a single path resolution.
const MAX_PATH_RESOLUTION_STEPS: usize = 1024;
/// Maximum pending components queued in `resolve_path_sandboxed_with_check` across symlink expansion.
const MAX_PENDING_PATH_COMPONENTS: usize = MAX_POSIX_PATH_COMPONENTS * 2;

/// Configuration for [`ZulufsClient`].
#[derive(Debug, Clone)]
pub struct ZulufsClientConfig {
    pub meta_endpoints: Vec<EndpointAddr>,
    pub heartbeat_interval: Duration,
    pub buffer_pool: BufferPoolConfig,
    /// Optional node-local NVMe `L1` read cache (`ADR-0004`).
    pub l1_cache: Option<L1CacheConfig>,
    /// Partition-generation-validated `Negative Dentry` TTL (`Duration::ZERO` disables).
    pub negative_dentry_ttl: Duration,
}

impl ZulufsClientConfig {
    pub fn new(meta_endpoints: Vec<EndpointAddr>) -> Self {
        Self {
            meta_endpoints,
            heartbeat_interval: Duration::from_secs(1),
            buffer_pool: BufferPoolConfig::default(),
            l1_cache: None,
            negative_dentry_ttl: DEFAULT_NEGATIVE_DENTRY_TTL,
        }
    }
}

/// Handle returned by [`ZulufsClient::create`] and [`ZulufsClient::open`], carrying Close-to-Open
/// `L1` validation metadata snapshotted once on `open()` (`ADR-0004`).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct FileHandle {
    pub inode_id: InodeId,
    pub handle_id: u64,
    pub writable: bool,
    pub write_mode: WriteBufferMode,
    pub open_data_generation: u64,
    pub open_writer_count: u32,
    pub open_coherence_epoch: u64,
    pub open_attr: InodeAttr,
    pub open_fence: InodeTruncateFence,
}

/// Normalizes a relative mount subpath (`""` / `"/"` -> empty vec, `"/a/b"` -> `["a", "b"]`),
/// strictly rejecting `..` or OS path prefixes (`#D064`, `P1-3`).
pub fn normalize_subpath(raw: &str) -> Result<Vec<String>> {
    validate_posix_path(raw)?;
    let trimmed = raw.trim_start_matches('/');
    let mut parts = Vec::new();
    for comp in Path::new(trimmed).components() {
        match comp {
            Component::Normal(seg) => {
                let s = seg
                    .to_str()
                    .ok_or_else(|| ZulufsError::InvalidArgument("non-UTF-8 path segment".into()))?;
                if !s.is_empty() {
                    parts.push(s.to_owned());
                }
            }
            Component::CurDir => {}
            Component::ParentDir | Component::Prefix(_) | Component::RootDir => {
                return Err(ZulufsError::PermissionDenied(format!(
                    "subpath '{raw}' escapes mount root"
                )));
            }
        }
    }
    Ok(parts)
}

/// Validates a symlink `target` placed inside a directory at `parent_depth` hops below the
/// mount root (`#D064`):
/// - Rejects any relative target whose depth drops `< 0` at **any intermediate `..` step**.
/// - Rejects **all** absolute symlink targets when `mountpoint_prefix` is `None`.
/// - When `mountpoint_prefix` is `Some(prefix)`, accepts an absolute target ONLY if every
///   intermediate component stays strictly within `prefix`'s normalized component vector (never
///   using raw `str::starts_with`, so `/mnt/zulufs_evil` is rejected for `/mnt/zulufs`).
pub fn validate_symlink_target(
    parent_depth: usize,
    target: &str,
    mountpoint_prefix: Option<&Path>,
) -> Result<()> {
    if target.is_empty() {
        return Err(ZulufsError::InvalidArgument(
            "symlink target cannot be empty".into(),
        ));
    }
    validate_posix_path(target)?;
    if target.starts_with('/') {
        let Some(prefix) = mountpoint_prefix else {
            return Err(ZulufsError::PermissionDenied(format!(
                "absolute symlink target '{target}' rejected outside mount root"
            )));
        };
        let prefix_segs = normalize_abs_components(prefix)?;
        if prefix_segs.is_empty() {
            return Err(ZulufsError::PermissionDenied(format!(
                "absolute symlink '{target}' rejected when mountpoint prefix is root '/'"
            )));
        }
        let mut cur: Vec<&str> = Vec::new();
        let mut saw_prefix = false;
        for seg in target.split('/') {
            match seg {
                "" | "." => continue,
                ".." => {
                    if !saw_prefix || cur.len() <= prefix_segs.len() {
                        return Err(ZulufsError::PermissionDenied(format!(
                            "absolute symlink '{target}' traverses above mount root {}",
                            prefix.display()
                        )));
                    }
                    cur.pop();
                }
                normal => {
                    cur.push(normal);
                    if !saw_prefix && cur.len() == prefix_segs.len() {
                        if cur
                            .iter()
                            .zip(prefix_segs.iter())
                            .all(|(a, b)| *a == b.as_str())
                        {
                            saw_prefix = true;
                        } else {
                            return Err(ZulufsError::PermissionDenied(format!(
                                "absolute symlink '{target}' escapes mount root {}",
                                prefix.display()
                            )));
                        }
                    }
                }
            }
        }
        if cur.len() < prefix_segs.len()
            || !cur[..prefix_segs.len()]
                .iter()
                .zip(prefix_segs.iter())
                .all(|(a, b)| *a == b.as_str())
        {
            return Err(ZulufsError::PermissionDenied(format!(
                "absolute symlink '{target}' escapes mount root {}",
                prefix.display()
            )));
        }
        return Ok(());
    }

    let mut depth = parent_depth as isize;
    for seg in target.split('/') {
        match seg {
            "" | "." => continue,
            ".." => {
                depth -= 1;
                if depth < 0 {
                    return Err(ZulufsError::PermissionDenied(format!(
                        "relative symlink '{target}' traverses above mount root (parent_depth={parent_depth})"
                    )));
                }
            }
            _ => {
                depth += 1;
            }
        }
    }
    Ok(())
}

fn normalize_abs_components(path: &Path) -> Result<Vec<String>> {
    let mut segs = Vec::new();
    for comp in path.components() {
        match comp {
            Component::RootDir | Component::CurDir => {}
            Component::Normal(s) => {
                segs.push(
                    s.to_str()
                        .ok_or_else(|| {
                            ZulufsError::InvalidArgument("non-UTF-8 mountpoint path".into())
                        })?
                        .to_owned(),
                );
            }
            Component::ParentDir => {
                segs.pop();
            }
            Component::Prefix(_) => {
                return Err(ZulufsError::InvalidArgument(
                    "unsupported path prefix".into(),
                ));
            }
        }
    }
    Ok(segs)
}

/// End-to-end `zulufs` distributed client (node-shared Mount Daemon engine).
pub struct ZulufsClient {
    router: Arc<RouterCache>,
    session: Arc<SessionAgent>,
    pool: Arc<AlignedBufferPool>,
    l1_cache: Option<Arc<L1DiskCache>>,
    coherence: Arc<CoherenceBus>,
}

impl ZulufsClient {
    /// Connects a new [`ZulufsClient`], automatically initializing hardware `RdmaTransport` over
    /// the client's `AlignedBufferPool` when an RDMA HCA is present and cleanly falling back to
    /// `TcpTransport` otherwise (`ADR-0004`, `ADR-0015`).
    pub async fn connect(config: ZulufsClientConfig) -> Result<Arc<Self>> {
        let pool = Arc::new(AlignedBufferPool::new(config.buffer_pool)?);
        let transport = DualModeTransport::auto_with_pool(
            TcpTransport::new(),
            &pool,
            RdmaMrRole::Client,
            None,
            DualModeConfig::default(),
        );
        Self::connect_with_transport_and_pool(config, transport, pool).await
    }

    /// Connects a [`ZulufsClient`] with an explicit [`DualModeTransport`].
    pub async fn connect_with_transport(
        config: ZulufsClientConfig,
        transport: Arc<DualModeTransport>,
    ) -> Result<Arc<Self>> {
        let pool = Arc::new(AlignedBufferPool::new(config.buffer_pool)?);
        Self::connect_with_transport_and_pool(config, transport, pool).await
    }

    /// Connects a [`ZulufsClient`] with an explicit [`DualModeTransport`] and pre-pinned
    /// [`AlignedBufferPool`].
    pub async fn connect_with_transport_and_pool(
        config: ZulufsClientConfig,
        transport: Arc<DualModeTransport>,
        pool: Arc<AlignedBufferPool>,
    ) -> Result<Arc<Self>> {
        let router = RouterCache::with_negative_dentry_ttl(
            transport,
            config.meta_endpoints,
            config.negative_dentry_ttl,
        );
        let _ = router.refresh_chain_table().await;
        let _ = router.refresh_shard_map().await;
        let session = SessionAgent::start(Arc::clone(&router), config.heartbeat_interval).await?;
        let l1_cache = match config.l1_cache {
            Some(l1_cfg) => Some(Arc::new(L1DiskCache::open(l1_cfg)?)),
            None => None,
        };
        let coherence = CoherenceBus::new(Arc::clone(&router), l1_cache.clone());

        let r_cb = Arc::clone(&router);
        let s_cb = Arc::clone(&session);
        let p_cb = Arc::clone(&pool);
        let c_cb = Arc::clone(&coherence);
        session.set_flush_callback(Arc::new(move |ino, revoke| {
            let r = Arc::clone(&r_cb);
            let s = Arc::clone(&s_cb);
            let p = Arc::clone(&p_cb);
            let c = Arc::clone(&c_cb);
            Box::pin(async move {
                let res = file_io::flush_local_small_buffer(&r, &s, &p, ino, revoke).await?;
                c.on_data_mutated(MutationOrigin::RemoteCallback, ino).await;
                Ok(res)
            })
        }));

        Ok(Arc::new(Self {
            router,
            session,
            pool,
            l1_cache,
            coherence,
        }))
    }

    /// Connects a standby [`ZulufsClient`] adopting an outgoing daemon's [`SessionAgentSnapshot`]
    /// (`S_old`, `next_handle_id`, `inodes`, `active_shards`) and immediately heartbeating all
    /// active shards with standby's fresh callback listener (`ADR-0007`, `R2 P0-1`).
    pub async fn connect_adopting_session(
        config: ZulufsClientConfig,
        snapshot: SessionAgentSnapshot,
    ) -> Result<Arc<Self>> {
        let pool = Arc::new(AlignedBufferPool::new(config.buffer_pool)?);
        let transport = DualModeTransport::auto_with_pool(
            TcpTransport::new(),
            &pool,
            RdmaMrRole::Client,
            None,
            DualModeConfig::default(),
        );
        Self::connect_adopting_session_with_transport_and_pool(config, transport, pool, snapshot)
            .await
    }

    pub async fn connect_adopting_session_with_transport(
        config: ZulufsClientConfig,
        transport: Arc<DualModeTransport>,
        snapshot: SessionAgentSnapshot,
    ) -> Result<Arc<Self>> {
        let pool = Arc::new(AlignedBufferPool::new(config.buffer_pool)?);
        Self::connect_adopting_session_with_transport_and_pool(config, transport, pool, snapshot)
            .await
    }

    /// Connects a standby [`ZulufsClient`] reusing an already-pre-warmed `(transport, pool)` pair
    /// (with RDMA `ibv_reg_mr` pinning finished during Phase 1 at `0 ms` pause, `ADR-0007`).
    pub async fn connect_adopting_session_with_transport_and_pool(
        config: ZulufsClientConfig,
        transport: Arc<DualModeTransport>,
        pool: Arc<AlignedBufferPool>,
        snapshot: SessionAgentSnapshot,
    ) -> Result<Arc<Self>> {
        let router = RouterCache::with_negative_dentry_ttl(
            transport,
            config.meta_endpoints,
            config.negative_dentry_ttl,
        );
        let _ = router.refresh_chain_table().await;
        let _ = router.refresh_shard_map().await;
        let session =
            SessionAgent::start_adopting(Arc::clone(&router), config.heartbeat_interval, snapshot)
                .await?;
        let l1_cache = match config.l1_cache {
            Some(l1_cfg) => Some(Arc::new(L1DiskCache::open(l1_cfg)?)),
            None => None,
        };
        let coherence = CoherenceBus::new(Arc::clone(&router), l1_cache.clone());

        let r_cb = Arc::clone(&router);
        let s_cb = Arc::clone(&session);
        let p_cb = Arc::clone(&pool);
        let c_cb = Arc::clone(&coherence);
        session.set_flush_callback(Arc::new(move |ino, revoke| {
            let r = Arc::clone(&r_cb);
            let s = Arc::clone(&s_cb);
            let p = Arc::clone(&p_cb);
            let c = Arc::clone(&c_cb);
            Box::pin(async move {
                let res = file_io::flush_local_small_buffer(&r, &s, &p, ino, revoke).await?;
                c.on_data_mutated(MutationOrigin::RemoteCallback, ino).await;
                Ok(res)
            })
        }));

        Ok(Arc::new(Self {
            router,
            session,
            pool,
            l1_cache,
            coherence,
        }))
    }

    /// Flushes all local `ExclusiveBuffered` small writes to storage and pushes dirty sizes via
    /// heartbeat prior to `< 50 ms` graceful upgrade cutover (`ADR-0007`).
    pub async fn flush_all_buffered_writes(&self) -> Result<()> {
        for ino in self.session.tracked_inode_ids() {
            let _ = file_io::flush_local_small_buffer(
                &self.router,
                &self.session,
                &self.pool,
                ino,
                false,
            )
            .await?;
        }
        let _ = self.session.send_heartbeat_once().await;
        Ok(())
    }

    /// Shuts down local heartbeat/callback tasks on outgoing exit after standby adoption (`ADR-0007`).
    pub fn shutdown_for_handoff(&self) {
        self.session.shutdown_for_handoff();
    }

    #[inline]
    pub fn router(&self) -> &Arc<RouterCache> {
        &self.router
    }

    #[inline]
    pub fn session(&self) -> &Arc<SessionAgent> {
        &self.session
    }

    #[inline]
    pub fn l1_cache(&self) -> Option<&Arc<L1DiskCache>> {
        self.l1_cache.as_ref()
    }

    #[inline]
    pub fn coherence(&self) -> &Arc<CoherenceBus> {
        &self.coherence
    }

    #[inline]
    pub fn session_id(&self) -> u64 {
        self.session.session_id()
    }

    /// Returns a zero-clone weighted HRW [`ChunkKvClient`] handle sharing this client's
    /// `RouterCache`, `DualModeTransport`, and `AlignedBufferPool` (`ADR-0005`).
    pub fn chunk_kv(&self) -> ChunkKvClient {
        ChunkKvClient::new(
            Arc::clone(&self.router),
            Arc::clone(self.router.transport()),
            Arc::clone(&self.pool),
            ChunkKvClientConfig::default(),
        )
    }

    /// Creates a double-buffered `2 MiB` pipelined [`CheckpointWriter`] writing into
    /// `(tmp_parent, tmp_name)` for high-throughput burst checkpoints (`ADR-0003`, `ADR-0006`).
    pub async fn create_checkpoint_writer(
        &self,
        tmp_parent: InodeId,
        tmp_name: &str,
        mode: u32,
        expected_size: Option<u64>,
        max_in_flight_subblocks: usize,
    ) -> Result<CheckpointWriter> {
        self.create_checkpoint_writer_with_origin(
            tmp_parent,
            tmp_name,
            mode,
            expected_size,
            max_in_flight_subblocks,
            MutationOrigin::Usrbio,
        )
        .await
    }

    pub async fn create_checkpoint_writer_with_origin(
        &self,
        tmp_parent: InodeId,
        tmp_name: &str,
        mode: u32,
        expected_size: Option<u64>,
        max_in_flight_subblocks: usize,
        origin: MutationOrigin,
    ) -> Result<CheckpointWriter> {
        let (fh, attr) = self
            .create_as(tmp_parent, tmp_name, mode, 0, 0, expected_size, origin)
            .await?;
        self.session.with_inode_state_mut(fh.inode_id, |st| {
            st.write_mode = WriteBufferMode::DirectUnbuffered;
        });
        let fence = self
            .session
            .get_inode_state(fh.inode_id)
            .map(|s| s.truncate_fence)
            .unwrap_or_default();
        Ok(CheckpointWriter::new(
            Arc::clone(&self.router),
            Arc::clone(&self.session),
            Arc::clone(&self.pool),
            Arc::clone(&self.coherence),
            origin,
            tmp_parent,
            tmp_name.to_owned(),
            fh.handle_id,
            attr,
            fence,
            max_in_flight_subblocks,
        ))
    }

    /// Shuts down background heartbeat and callback listeners cleanly.
    pub fn shutdown(&self) {
        self.session.shutdown();
    }

    // =========================================================================
    // POSIX Metadata Operations (Origin-Tagged Coherence + Negative Dentry)
    // =========================================================================

    pub async fn mkdir(&self, parent: InodeId, name: &str, mode: u32) -> Result<InodeAttr> {
        self.mkdir_as(parent, name, mode, 0, 0, MutationOrigin::Usrbio)
            .await
    }

    pub async fn mkdir_as(
        &self,
        parent: InodeId,
        name: &str,
        mode: u32,
        uid: u32,
        gid: u32,
        origin: MutationOrigin,
    ) -> Result<InodeAttr> {
        let req = MkdirReq {
            parent,
            name: name.to_owned(),
            mode,
            uid,
            gid,
        };
        let mut resp_opt: Option<(HomeShardId, InodeAttrResp)> = None;
        let split_deadline = Instant::now() + Duration::from_secs(20);
        for attempt in 0..512u16 {
            if attempt > 0 {
                let backoff_ms = u64::from(attempt).saturating_mul(5).min(40);
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
            let shard = self
                .router
                .resolve_dir_partition_shard(parent, name, attempt > 0)
                .await
                .unwrap_or_else(|_| parent.home_shard());
            match self
                .router
                .call_meta_shard(shard, RpcOpCode::NsMkdir, true, &req)
                .await
            {
                Ok(r) => {
                    resp_opt = Some((shard, r));
                    break;
                }
                Err(ZulufsError::StaleDirPartitionEpoch { .. })
                    if attempt < 63 || Instant::now() < split_deadline =>
                {
                    self.router.invalidate_dir_meta(parent);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        let (used_shard, resp) = resp_opt.ok_or_else(|| {
            ZulufsError::Busy("mkdir exceeded dir partition epoch retries".into())
        })?;
        self.router.observe_shard_dir_partition_epoch(
            parent,
            used_shard,
            resp.parent_dir_partition_epoch,
        );
        self.coherence
            .on_entry_created(origin, parent, name, resp.attr.inode_id, true)
            .await;
        Ok(resp.attr)
    }

    pub async fn create(
        &self,
        parent: InodeId,
        name: &str,
        mode: u32,
        expected_size: Option<u64>,
    ) -> Result<(FileHandle, InodeAttr)> {
        self.create_as(
            parent,
            name,
            mode,
            0,
            0,
            expected_size,
            MutationOrigin::Usrbio,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn create_as(
        &self,
        parent: InodeId,
        name: &str,
        mode: u32,
        uid: u32,
        gid: u32,
        expected_size: Option<u64>,
        origin: MutationOrigin,
    ) -> Result<(FileHandle, InodeAttr)> {
        let open_coherence_epoch = self.coherence.current_epoch();
        let handle_id = self.session.alloc_handle_id();
        let alloc_view_id = self.router.active_alloc_view_id();
        let req = CreateReq {
            parent,
            name: name.to_owned(),
            mode,
            uid,
            gid,
            session_id: self.session.session_id(),
            handle_id,
            callback_endpoint: Some(self.session.callback_endpoint()),
            expected_size,
            alloc_view_id,
        };
        let mut resp_opt: Option<(HomeShardId, OpenFileResp)> = None;
        let split_deadline = Instant::now() + Duration::from_secs(20);
        for attempt in 0..512u16 {
            if attempt > 0 {
                let backoff_ms = u64::from(attempt).saturating_mul(5).min(40);
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
            let shard = self
                .router
                .resolve_dir_partition_shard(parent, name, attempt > 0)
                .await
                .unwrap_or_else(|_| parent.home_shard());
            self.session.ensure_shard_lease(shard).await?;
            self.session.check_pending_close_backpressure(shard).await?;
            match self
                .router
                .call_meta_shard(shard, RpcOpCode::NsCreate, true, &req)
                .await
            {
                Ok(r) => {
                    resp_opt = Some((shard, r));
                    break;
                }
                Err(ZulufsError::StaleDirPartitionEpoch { .. })
                    if attempt < 63 || Instant::now() < split_deadline =>
                {
                    self.router.invalidate_dir_meta(parent);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        let (used_shard, resp) = resp_opt.ok_or_else(|| {
            ZulufsError::Busy("create exceeded dir partition epoch retries".into())
        })?;
        self.router
            .observe_shard_dir_partition_epoch(parent, used_shard, resp.dir_partition_epoch);
        let ino = resp.attr.inode_id;
        let io_lock = self.session.inode_io_lock(ino);
        let _io_guard = io_lock.lock().await;
        let effective_mode = if self.session.take_pending_revocation(ino) {
            WriteBufferMode::DirectUnbuffered
        } else {
            resp.write_mode
        };
        self.session.upsert_inode_state(LocalInodeState {
            persisted_size: resp.attr.size,
            attr: resp.attr.clone(),
            truncate_fence: resp.truncate_fence.clone(),
            write_mode: effective_mode,
            buffered_small: None,
            dirty_size_reported: true,
            open_handles: 1,
            writer_handles: 1,
        });
        let init_limit = resp.attr.quota_root_ino.map(|_| {
            u64::from(resp.attr.alloc_map.reserved_upper_bound())
                .saturating_mul(CHUNK_SIZE_BYTES as u64)
                .max(resp.attr.size)
        });
        self.session.set_paid_byte_limit(ino, init_limit);
        drop(_io_guard);
        self.coherence
            .on_entry_created(origin, parent, name, ino, false)
            .await;
        Ok((
            FileHandle {
                inode_id: ino,
                handle_id,
                writable: true,
                write_mode: effective_mode,
                open_data_generation: resp.attr.data_generation,
                open_writer_count: resp.writer_count.max(1),
                open_coherence_epoch,
                open_attr: resp.attr.clone(),
                open_fence: resp.truncate_fence,
            },
            resp.attr,
        ))
    }

    pub async fn open(
        &self,
        inode_id: InodeId,
        write: bool,
        trunc: bool,
        expected_size: Option<u64>,
    ) -> Result<(FileHandle, OpenFileResp)> {
        self.open_with_origin(
            inode_id,
            write,
            trunc,
            expected_size,
            MutationOrigin::Usrbio,
        )
        .await
    }

    pub async fn open_with_origin(
        &self,
        inode_id: InodeId,
        write: bool,
        trunc: bool,
        expected_size: Option<u64>,
        origin: MutationOrigin,
    ) -> Result<(FileHandle, OpenFileResp)> {
        // Capture daemon-local `open_coherence_epoch` STRICTLY BEFORE Meta `open()` (`P1-4`).
        let open_coherence_epoch = self.coherence.current_epoch();
        let handle_id = self.session.alloc_handle_id();
        let shard = inode_id.home_shard();
        self.session.ensure_shard_lease(shard).await?;
        self.session.check_pending_close_backpressure(shard).await?;
        let resp: OpenFileResp = self
            .router
            .call_meta_shard(
                shard,
                RpcOpCode::NsOpenFile,
                true,
                &OpenFileReq {
                    inode_id,
                    session_id: self.session.session_id(),
                    handle_id,
                    write,
                    trunc,
                    callback_endpoint: Some(self.session.callback_endpoint()),
                    expected_size,
                },
            )
            .await?;
        let io_lock = self.session.inode_io_lock(inode_id);
        let _io_guard = io_lock.lock().await;
        let pre_revoked = if write {
            self.session.take_pending_revocation(inode_id)
        } else {
            self.session.has_pending_revocation(inode_id)
        };
        let resp_mode = if pre_revoked {
            WriteBufferMode::DirectUnbuffered
        } else {
            resp.write_mode
        };
        let mut prev_writers = 0u32;
        let mut seq_changed_for_limit = false;
        let mut prev_had_no_qroot = false;
        let updated = self.session.with_inode_state_mut(inode_id, |st| {
            let had_handles = st.open_handles > 0;
            prev_writers = st.writer_handles;
            prev_had_no_qroot = st.attr.quota_root_ino.is_none();
            st.open_handles = st.open_handles.saturating_add(1);
            if write {
                st.writer_handles = st.writer_handles.saturating_add(1);
            }
            st.truncate_fence = resp.truncate_fence.clone();
            if !(had_handles
                && st.write_mode == WriteBufferMode::DirectUnbuffered
                && matches!(resp_mode, WriteBufferMode::ExclusiveBuffered { .. }))
            {
                st.write_mode = resp_mode;
            }
            let seq_changed = resp.attr.truncate_seq != st.attr.truncate_seq;
            seq_changed_for_limit = seq_changed;
            if trunc || seq_changed {
                st.buffered_small = None;
                st.attr = resp.attr.clone();
                st.persisted_size = resp.attr.size;
                st.dirty_size_reported = true;
            } else {
                let buf_len = st.buffered_small.as_ref().map_or(0, Vec::len) as u64;
                st.attr = resp.attr.clone();
                st.persisted_size = st.persisted_size.max(resp.attr.size);
                st.attr.size = st.attr.size.max(st.persisted_size).max(buf_len);
            }
        });
        if updated.is_none() {
            self.session.upsert_inode_state(LocalInodeState {
                persisted_size: resp.attr.size,
                attr: resp.attr.clone(),
                truncate_fence: resp.truncate_fence.clone(),
                write_mode: resp_mode,
                buffered_small: None,
                dirty_size_reported: true,
                open_handles: 1,
                writer_handles: u32::from(write),
            });
        }
        if write {
            if resp.attr.quota_root_ino.is_some() {
                if trunc {
                    let lim = u64::from(resp.attr.alloc_map.reserved_upper_bound())
                        .saturating_mul(CHUNK_SIZE_BYTES as u64)
                        .max(resp.attr.size);
                    self.session.set_paid_byte_limit(inode_id, Some(lim));
                } else if prev_writers == 0
                    || seq_changed_for_limit
                    || updated.is_none()
                    || prev_had_no_qroot
                {
                    self.session
                        .set_paid_byte_limit(inode_id, Some(resp.attr.size));
                }
            } else {
                self.session.set_paid_byte_limit(inode_id, None);
            }
            if trunc {
                self.session.clear_reopened_growth_unverified(inode_id);
            } else if prev_writers == 0
                && expected_size.is_none_or(|sz| sz <= resp.attr.size)
                && resp.attr.alloc_map.reserved_upper_bound() > 0
            {
                self.session.mark_reopened_growth_unverified(inode_id);
            }
        }
        drop(_io_guard);
        if trunc {
            self.coherence.on_data_mutated(origin, inode_id).await;
        }
        Ok((
            FileHandle {
                inode_id,
                handle_id,
                writable: write,
                write_mode: resp_mode,
                open_data_generation: resp.attr.data_generation,
                open_writer_count: resp.writer_count,
                open_coherence_epoch,
                open_attr: resp.attr.clone(),
                open_fence: resp.truncate_fence.clone(),
            },
            resp,
        ))
    }

    pub async fn close(&self, handle: &FileHandle) -> Result<()> {
        self.close_with_origin(handle, MutationOrigin::Usrbio).await
    }

    pub async fn close_with_origin(
        &self,
        handle: &FileHandle,
        origin: MutationOrigin,
    ) -> Result<()> {
        let clamp_remaining_reader_state = || async {
            if handle.writable && self.session.get_inode_state(handle.inode_id).is_some() {
                let io_lock = self.session.inode_io_lock(handle.inode_id);
                let _io_guard = io_lock.lock().await;
                if self.session.local_writer_count(handle.inode_id) != 0 {
                    return;
                }
                if !self.session.is_paused()
                    && let Ok(ga) = self
                        .router
                        .call_meta_shard::<_, GetattrResp>(
                            handle.inode_id.home_shard(),
                            RpcOpCode::NsGetattr,
                            false,
                            &GetattrReq {
                                inode_id: handle.inode_id,
                            },
                        )
                        .await
                {
                    self.session.with_inode_state_mut(handle.inode_id, |st| {
                        if st.writer_handles != 0 {
                            return;
                        }
                        st.attr = ga.attr.clone();
                        st.truncate_fence = ga.truncate_fence;
                        st.persisted_size = ga.attr.size;
                        st.dirty_size_reported = true;
                        st.buffered_small = None;
                    });
                } else {
                    self.session.with_inode_state_mut(handle.inode_id, |st| {
                        if st.writer_handles != 0 {
                            return;
                        }
                        st.persisted_size = 0;
                        st.attr.size = 0;
                        st.dirty_size_reported = true;
                        st.buffered_small = None;
                    });
                }
            }
        };

        let (final_size, obs_seq) = if handle.writable {
            match file_io::flush_local_small_buffer(
                &self.router,
                &self.session,
                &self.pool,
                handle.inode_id,
                false,
            )
            .await
            {
                Ok((sz, seq)) => (Some(sz), seq),
                Err(flush_err) => {
                    let seq = self
                        .session
                        .get_inode_state(handle.inode_id)
                        .map_or(0, |s| s.attr.truncate_seq);
                    if !self.session.is_paused() {
                        let close_req = CloseFileReq {
                            inode_id: handle.inode_id,
                            session_id: self.session.session_id(),
                            handle_id: handle.handle_id,
                            write: true,
                            final_size: None,
                            observed_truncate_seq: seq,
                        };
                        let (close_res, used_pending_trim) = {
                            let res = self
                                .router
                                .call_meta_shard::<_, ()>(
                                    handle.inode_id.home_shard(),
                                    RpcOpCode::NsCloseFilePendingTrim,
                                    true,
                                    &close_req,
                                )
                                .await;
                            if res
                                .as_ref()
                                .is_err_and(SessionAgent::is_unsupported_meta_opcode_error)
                            {
                                let fb = self
                                    .router
                                    .call_meta_shard::<_, ()>(
                                        handle.inode_id.home_shard(),
                                        RpcOpCode::NsCloseFile,
                                        true,
                                        &close_req,
                                    )
                                    .await;
                                (fb, false)
                            } else {
                                (res, true)
                            }
                        };
                        if let Err(ref close_err) = close_res
                            && !SessionAgent::is_terminal_close_error(close_err)
                        {
                            self.session
                                .enqueue_pending_close_async(close_req, used_pending_trim)
                                .await;
                        }
                    }
                    self.coherence
                        .on_data_mutated(origin, handle.inode_id)
                        .await;
                    self.session
                        .release_inode_handle(handle.inode_id, handle.writable);
                    clamp_remaining_reader_state().await;
                    return Err(flush_err);
                }
            }
        } else {
            let seq = self
                .session
                .get_inode_state(handle.inode_id)
                .map_or(0, |s| s.attr.truncate_seq);
            (None, seq)
        };
        let close_req = CloseFileReq {
            inode_id: handle.inode_id,
            session_id: self.session.session_id(),
            handle_id: handle.handle_id,
            write: handle.writable,
            final_size,
            observed_truncate_seq: obs_seq,
        };
        let close_res: Result<()> = self
            .router
            .call_meta_shard(
                handle.inode_id.home_shard(),
                RpcOpCode::NsCloseFile,
                true,
                &close_req,
            )
            .await;
        if !self.session.is_paused() {
            match close_res {
                Err(ZulufsError::QuotaExceeded(_))
                    if handle.writable && close_req.final_size.is_some() =>
                {
                    let pending_trim_req = CloseFileReq {
                        final_size: None,
                        ..close_req.clone()
                    };
                    let (fb_res, used_pending_trim) = {
                        let r = self
                            .router
                            .call_meta_shard::<_, ()>(
                                handle.inode_id.home_shard(),
                                RpcOpCode::NsCloseFilePendingTrim,
                                true,
                                &pending_trim_req,
                            )
                            .await;
                        if r.as_ref()
                            .is_err_and(SessionAgent::is_unsupported_meta_opcode_error)
                        {
                            let r2 = self
                                .router
                                .call_meta_shard::<_, ()>(
                                    handle.inode_id.home_shard(),
                                    RpcOpCode::NsCloseFile,
                                    true,
                                    &pending_trim_req,
                                )
                                .await;
                            (r2, false)
                        } else {
                            (r, true)
                        }
                    };
                    if let Err(ref fb_err) = fb_res
                        && !SessionAgent::is_terminal_close_error(fb_err)
                    {
                        self.session
                            .enqueue_pending_close_async(pending_trim_req, used_pending_trim)
                            .await;
                    }
                }
                Err(ref err) if !SessionAgent::is_terminal_close_error(err) => {
                    self.session
                        .enqueue_pending_close_async(close_req, false)
                        .await;
                }
                _ => {}
            }
        }
        // Bump `CoherenceBus` BEFORE dropping `writer_handles` to `0` (`R5 P2-1`).
        if handle.writable {
            self.coherence
                .on_data_mutated(origin, handle.inode_id)
                .await;
        }
        self.session
            .release_inode_handle(handle.inode_id, handle.writable);
        match close_res {
            Ok(()) => Ok(()),
            Err(err) => {
                // Single-shot POSIX `close(2)`: release local handle refcount and clamp any
                // remaining open sibling reader handle's cached EOF to committed `Getattr`.
                clamp_remaining_reader_state().await;
                Err(err)
            }
        }
    }

    /// Partition-generation-validated `lookup` utilizing `NegativeDentryCache` + per-`(parent, name)`
    /// singleflight coalescing (`>= 90%` ENOENT Meta RPC reduction even on cold thundering herds)
    /// with `mutation_seq` anti-TOCTOU protection (`P1-5`).
    pub async fn lookup(&self, parent: InodeId, name: &str) -> Result<InodeAttr> {
        loop {
            if self
                .router
                .needs_dir_meta_for_negative_candidate(parent, name)
            {
                let _ = self.router.get_or_fetch_dir_meta(parent, false).await;
            }
            if self.router.check_negative_dentry(parent, name) {
                return Err(ZulufsError::EntryNotFound(name.to_owned()));
            }
            match self.router.begin_lookup_singleflight(parent, name) {
                router_cache::LookupFlightDecision::Follower(mut rx) => {
                    let _ = rx.wait_for(|opt| opt.is_some()).await;
                    let outcome = rx.borrow().clone();
                    match outcome {
                        Some(Ok(attr)) => return Ok(attr),
                        Some(Err(werr)) => {
                            let err = ZulufsError::from(werr);
                            if matches!(err, ZulufsError::EntryNotFound(_)) {
                                self.router.record_negative_dentry_hit();
                            }
                            return Err(err);
                        }
                        None => continue, // Leader cancelled; retry cleanly.
                    }
                }
                router_cache::LookupFlightDecision::Leader(flight_guard) => {
                    let pre_seq = self.router.mutation_seq();
                    self.router.record_lookup_meta_rpc();
                    let lreq = LookupReq {
                        parent,
                        name: name.to_owned(),
                    };
                    let mut rpc_res: Result<(HomeShardId, LookupDentryResp)> = Err(
                        ZulufsError::Busy("lookup exceeded dir partition epoch retries".into()),
                    );
                    let split_deadline = Instant::now() + Duration::from_secs(20);
                    for attempt in 0..512u16 {
                        if attempt > 0 {
                            let backoff_ms = u64::from(attempt).saturating_mul(5).min(40);
                            tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                        }
                        let shard = self
                            .router
                            .resolve_dir_partition_shard(parent, name, attempt > 0)
                            .await
                            .unwrap_or_else(|_| parent.home_shard());
                        match self
                            .router
                            .call_meta_shard(shard, RpcOpCode::NsLookupDentry, false, &lreq)
                            .await
                        {
                            Ok(r) => {
                                rpc_res = Ok((shard, r));
                                break;
                            }
                            Err(ZulufsError::StaleDirPartitionEpoch { .. })
                                if attempt < 63 || Instant::now() < split_deadline =>
                            {
                                self.router.invalidate_dir_meta(parent);
                                continue;
                            }
                            Err(e) => {
                                rpc_res = Err(e);
                                break;
                            }
                        }
                    }
                    match rpc_res {
                        Ok((used_shard, resp)) => {
                            if let Some(attr) = resp.attr {
                                self.router.observe_shard_dir_partition_epoch(
                                    parent,
                                    used_shard,
                                    resp.parent_dir_partition_epoch,
                                );
                                if attr.file_type == FileType::Directory {
                                    self.router.record_known_dir(parent, name, attr.inode_id);
                                }
                                flight_guard.finish(Ok(attr.clone()));
                                return Ok(attr);
                            }
                            self.router.record_negative_dentry_if_unchanged(
                                parent,
                                used_shard,
                                name,
                                resp.parent_dir_partition_epoch,
                                pre_seq,
                            );
                            let err = ZulufsError::EntryNotFound(name.to_owned());
                            flight_guard.finish(Err(zulufs_common::WireRpcError::from(&err)));
                            return Err(err);
                        }
                        Err(err) => {
                            flight_guard.finish(Err(zulufs_common::WireRpcError::from(&err)));
                            return Err(err);
                        }
                    }
                }
            }
        }
    }

    pub async fn getattr(&self, inode_id: InodeId) -> Result<GetattrResp> {
        let resp: GetattrResp = self
            .router
            .call_meta_shard(
                inode_id.home_shard(),
                RpcOpCode::NsGetattr,
                false,
                &GetattrReq { inode_id },
            )
            .await?;
        if resp.attr.file_type == FileType::Directory
            && self
                .router
                .needs_dir_meta_refresh(inode_id, resp.dir_partition_epoch)
        {
            let _ = self.router.get_or_fetch_dir_meta(inode_id, true).await;
        }
        Ok(resp)
    }

    pub async fn setattr(&self, req: SetattrReq) -> Result<InodeAttr> {
        self.setattr_with_origin(req, MutationOrigin::Usrbio).await
    }

    pub async fn setattr_with_origin(
        &self,
        req: SetattrReq,
        origin: MutationOrigin,
    ) -> Result<InodeAttr> {
        let ino = req.inode_id;
        let has_size = req.size.is_some();
        if let Some(sz) = req.size {
            let flush_res = file_io::flush_local_small_buffer(
                &self.router,
                &self.session,
                &self.pool,
                ino,
                false,
            )
            .await;
            if sz > 0 {
                flush_res?;
            }
        }
        let attr: InodeAttr = self
            .router
            .call_meta_shard(ino.home_shard(), RpcOpCode::NsSetattr, true, &req)
            .await?;
        if has_size {
            self.session.clear_quota_fenced(ino);
        }
        let mut ga_opt = None;
        if has_size && let Ok(ga) = self.getattr(ino).await {
            let io_lock = self.session.inode_io_lock(ino);
            let _io_guard = io_lock.lock().await;
            self.session.with_inode_state_mut(ino, |st| {
                st.persisted_size = ga.attr.size;
                st.attr = ga.attr.clone();
                st.truncate_fence = ga.truncate_fence.clone();
                st.buffered_small = None;
                st.dirty_size_reported = true;
            });
            ga_opt = Some(ga);
        }
        if has_size {
            let tail_attr = ga_opt.as_ref().map_or(&attr, |ga| &ga.attr);
            self.session
                .set_paid_byte_limit(ino, tail_attr.quota_root_ino.map(|_| tail_attr.size));
            if u64::from(tail_attr.alloc_map.reserved_upper_bound())
                .saturating_mul(CHUNK_SIZE_BYTES as u64)
                > tail_attr.size
            {
                self.session.mark_reopened_growth_unverified(ino);
            } else {
                self.session.clear_reopened_growth_unverified(ino);
            }
        }
        self.coherence.on_data_mutated(origin, ino).await;
        Ok(attr)
    }

    pub async fn unlink(&self, parent: InodeId, name: &str) -> Result<()> {
        self.unlink_with_origin(parent, name, None, MutationOrigin::Usrbio)
            .await
    }

    pub async fn unlink_with_origin(
        &self,
        parent: InodeId,
        name: &str,
        removed_inode: Option<InodeId>,
        origin: MutationOrigin,
    ) -> Result<()> {
        self.unlink_with_retry_budget(
            parent,
            name,
            removed_inode,
            origin,
            512,
            Duration::from_secs(20),
        )
        .await
    }

    async fn unlink_with_retry_budget(
        &self,
        parent: InodeId,
        name: &str,
        removed_inode: Option<InodeId>,
        origin: MutationOrigin,
        max_attempts: u16,
        split_timeout: Duration,
    ) -> Result<()> {
        let req = UnlinkReq {
            parent,
            name: name.to_owned(),
        };
        let split_deadline = Instant::now() + split_timeout;
        let mut completed = false;
        for attempt in 0..max_attempts {
            if attempt > 0 {
                let backoff_ms = u64::from(attempt).saturating_mul(5).min(40);
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
            let shard = self
                .router
                .resolve_dir_partition_shard(parent, name, attempt > 0)
                .await
                .unwrap_or_else(|_| parent.home_shard());
            match self
                .router
                .call_meta_shard::<_, ()>(shard, RpcOpCode::NsUnlink, true, &req)
                .await
            {
                Ok(()) => {
                    completed = true;
                    break;
                }
                Err(ZulufsError::StaleDirPartitionEpoch { .. })
                    if attempt < 63 || Instant::now() < split_deadline =>
                {
                    self.router.invalidate_dir_meta(parent);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        if !completed {
            return Err(ZulufsError::Busy(
                "unlink exceeded dir partition epoch retries".into(),
            ));
        }
        self.coherence
            .on_entry_removed(origin, parent, name, removed_inode, false)
            .await;
        Ok(())
    }

    /// Checked variant of [`Self::unlink_with_origin`] enforcing caller UID and expected inode
    /// atomically inside the Namespace FSM.
    pub async fn unlink_checked_with_origin(
        &self,
        parent: InodeId,
        name: &str,
        caller_uid: u32,
        expected_inode: InodeId,
        origin: MutationOrigin,
    ) -> Result<()> {
        let req = CheckedUnlinkReq {
            req: UnlinkReq {
                parent,
                name: name.to_owned(),
            },
            caller_uid,
            expected_inode,
        };
        for attempt in 0..3u8 {
            let shard = self
                .router
                .resolve_dir_partition_shard(parent, name, attempt > 0)
                .await
                .unwrap_or_else(|_| parent.home_shard());
            match self
                .router
                .call_meta_shard::<_, ()>(shard, RpcOpCode::NsUnlinkChecked, true, &req)
                .await
            {
                Ok(()) => break,
                Err(ZulufsError::StaleDirPartitionEpoch { .. }) if attempt < 2 => {
                    self.router.invalidate_dir_meta(parent);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        self.coherence
            .on_entry_removed(origin, parent, name, Some(expected_inode), false)
            .await;
        Ok(())
    }

    pub async fn rmdir(&self, parent: InodeId, name: &str) -> Result<()> {
        self.rmdir_with_origin(parent, name, None, MutationOrigin::Usrbio)
            .await
    }

    pub async fn rmdir_with_origin(
        &self,
        parent: InodeId,
        name: &str,
        removed_inode: Option<InodeId>,
        origin: MutationOrigin,
    ) -> Result<()> {
        self.rmdir_with_retry_budget(
            parent,
            name,
            removed_inode,
            origin,
            512,
            Duration::from_secs(20),
        )
        .await
    }

    async fn rmdir_with_retry_budget(
        &self,
        parent: InodeId,
        name: &str,
        removed_inode: Option<InodeId>,
        origin: MutationOrigin,
        max_attempts: u16,
        split_timeout: Duration,
    ) -> Result<()> {
        let req = RmdirReq {
            parent,
            name: name.to_owned(),
        };
        let split_deadline = Instant::now() + split_timeout;
        let mut completed = false;
        for attempt in 0..max_attempts {
            if attempt > 0 {
                let backoff_ms = u64::from(attempt).saturating_mul(5).min(40);
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
            let shard = self
                .router
                .resolve_dir_partition_shard(parent, name, attempt > 0)
                .await
                .unwrap_or_else(|_| parent.home_shard());
            match self
                .router
                .call_meta_shard::<_, ()>(shard, RpcOpCode::NsRmdir, true, &req)
                .await
            {
                Ok(()) => {
                    completed = true;
                    break;
                }
                Err(ZulufsError::StaleDirPartitionEpoch { .. })
                    if attempt < 63 || Instant::now() < split_deadline =>
                {
                    self.router.invalidate_dir_meta(parent);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        if !completed {
            return Err(ZulufsError::Busy(
                "rmdir exceeded dir partition epoch retries".into(),
            ));
        }
        if let Some(ino) = removed_inode {
            self.router.invalidate_dir_meta(ino);
        }
        self.coherence
            .on_entry_removed(origin, parent, name, removed_inode, true)
            .await;
        Ok(())
    }

    /// Checked variant of [`Self::rmdir_with_origin`] enforcing caller UID and expected inode
    /// atomically inside the Namespace FSM.
    pub async fn rmdir_checked_with_origin(
        &self,
        parent: InodeId,
        name: &str,
        caller_uid: u32,
        expected_inode: InodeId,
        origin: MutationOrigin,
    ) -> Result<()> {
        let req = CheckedRmdirReq {
            req: RmdirReq {
                parent,
                name: name.to_owned(),
            },
            caller_uid,
            expected_inode,
        };
        for attempt in 0..3u8 {
            let shard = self
                .router
                .resolve_dir_partition_shard(parent, name, attempt > 0)
                .await
                .unwrap_or_else(|_| parent.home_shard());
            match self
                .router
                .call_meta_shard::<_, ()>(shard, RpcOpCode::NsRmdirChecked, true, &req)
                .await
            {
                Ok(()) => break,
                Err(ZulufsError::StaleDirPartitionEpoch { .. }) if attempt < 2 => {
                    self.router.invalidate_dir_meta(parent);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        self.router.invalidate_dir_meta(expected_inode);
        self.coherence
            .on_entry_removed(origin, parent, name, Some(expected_inode), true)
            .await;
        Ok(())
    }

    pub async fn truncate(&self, inode_id: InodeId, new_size: u64) -> Result<InodeAttr> {
        self.truncate_with_origin(inode_id, new_size, MutationOrigin::Usrbio)
            .await
    }

    pub async fn truncate_with_origin(
        &self,
        inode_id: InodeId,
        new_size: u64,
        origin: MutationOrigin,
    ) -> Result<InodeAttr> {
        let flush_res = file_io::flush_local_small_buffer(
            &self.router,
            &self.session,
            &self.pool,
            inode_id,
            false,
        )
        .await;
        if new_size > 0 {
            flush_res?;
        }
        let attr: InodeAttr = self
            .router
            .call_meta_shard(
                inode_id.home_shard(),
                RpcOpCode::NsTruncate,
                true,
                &TruncateReq { inode_id, new_size },
            )
            .await?;
        self.session.clear_quota_fenced(inode_id);
        let mut ga_opt = None;
        if let Ok(ga) = self.getattr(inode_id).await {
            let io_lock = self.session.inode_io_lock(inode_id);
            let _io_guard = io_lock.lock().await;
            self.session.with_inode_state_mut(inode_id, |st| {
                st.persisted_size = ga.attr.size;
                st.attr = ga.attr.clone();
                st.truncate_fence = ga.truncate_fence.clone();
                st.buffered_small = None;
                st.dirty_size_reported = true;
            });
            ga_opt = Some(ga);
        }
        let tail_attr = ga_opt.as_ref().map_or(&attr, |ga| &ga.attr);
        self.session
            .set_paid_byte_limit(inode_id, tail_attr.quota_root_ino.map(|_| tail_attr.size));
        if u64::from(tail_attr.alloc_map.reserved_upper_bound())
            .saturating_mul(CHUNK_SIZE_BYTES as u64)
            > tail_attr.size
        {
            self.session.mark_reopened_growth_unverified(inode_id);
        } else {
            self.session.clear_reopened_growth_unverified(inode_id);
        }
        self.coherence.on_data_mutated(origin, inode_id).await;
        Ok(attr)
    }

    pub async fn readdir(
        &self,
        parent: InodeId,
        cursor: Option<u64>,
        limit: usize,
    ) -> Result<ReaddirResp> {
        self.readdir_with_epoch(parent, None, cursor, limit).await
    }

    pub async fn readdir_with_epoch(
        &self,
        parent: InodeId,
        partition_epoch: Option<u64>,
        cursor: Option<u64>,
        limit: usize,
    ) -> Result<ReaddirResp> {
        let max_attempts: u16 = if partition_epoch.is_some() { 2 } else { 512 };
        let split_deadline = Instant::now() + Duration::from_secs(20);
        for attempt in 0..max_attempts {
            let can_retry_split = partition_epoch.is_none()
                && (attempt < 63
                    || (attempt + 1 < max_attempts && Instant::now() < split_deadline));
            if attempt > 0 && partition_epoch.is_none() {
                let backoff_ms = u64::from(attempt).saturating_mul(5).min(40);
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
            let dm = self
                .router
                .get_or_fetch_dir_meta(parent, attempt > 0)
                .await?;
            if dm.partitions.len() <= 1 {
                let part = dm.partitions.first();
                let shard = part.map_or(parent.home_shard(), |p| p.owner_shard);
                let req_epoch = partition_epoch.or_else(|| part.map(|p| p.partition_epoch));
                let hash_range = part.map(|p| (p.start_hash, p.end_hash));
                match self
                    .router
                    .call_meta_shard::<_, ReaddirResp>(
                        shard,
                        RpcOpCode::NsReaddir,
                        false,
                        &ReaddirReq {
                            parent,
                            partition_epoch: req_epoch,
                            cursor,
                            limit,
                            hash_range,
                        },
                    )
                    .await
                {
                    Ok(resp) => {
                        let cached_ep = part.map_or(0, |p| p.partition_epoch);
                        if can_retry_split && resp.partition_epoch > cached_ep {
                            self.router.invalidate_dir_meta(parent);
                            continue;
                        }
                        self.router.observe_shard_dir_partition_epoch(
                            parent,
                            shard,
                            resp.partition_epoch,
                        );
                        return Ok(resp);
                    }
                    Err(ZulufsError::StaleDirPartitionEpoch { .. }) if can_retry_split => {
                        self.router.invalidate_dir_meta(parent);
                        continue;
                    }
                    Err(err) => return Err(err),
                }
            }

            // When caller supplies an explicit directory `partition_epoch` on a multi-split
            // directory, validate it against `dm.max_partition_epoch()` (refreshing once if stale)
            // and pass each partition's own `part.partition_epoch` to its owning shard (`R2 P1-7`).
            if let Some(caller_ep) = partition_epoch {
                let dm_max = dm.max_partition_epoch();
                if dm_max != caller_ep {
                    if attempt == 0 {
                        self.router.invalidate_dir_meta(parent);
                        continue;
                    }
                    return Err(ZulufsError::StaleDirPartitionEpoch {
                        expected: dm_max,
                        actual: caller_ep,
                    });
                }
            }

            let mut parts = dm.partitions.clone();
            parts.sort_by_key(|p| p.start_hash);
            let eff_limit = limit.max(1);
            let mut merged_entries = Vec::new();
            let mut total_count = 0u64;
            let mut counted_shards = HashSet::new();
            let mut max_epoch = dm.max_partition_epoch();
            let mut next_cursor: Option<u64> = None;
            let mut needs_retry = false;

            for part in &parts {
                let remaining = eff_limit.saturating_sub(merged_entries.len());
                let req_limit = if remaining > 0 { remaining } else { 1 };
                let req_epoch = Some(part.partition_epoch);
                let resp: ReaddirResp = match self
                    .router
                    .call_meta_shard(
                        part.owner_shard,
                        RpcOpCode::NsReaddir,
                        false,
                        &ReaddirReq {
                            parent,
                            partition_epoch: req_epoch,
                            cursor,
                            limit: req_limit,
                            hash_range: Some((part.start_hash, part.end_hash)),
                        },
                    )
                    .await
                {
                    Ok(r) => r,
                    Err(ZulufsError::StaleDirPartitionEpoch { .. }) if can_retry_split => {
                        self.router.invalidate_dir_meta(parent);
                        needs_retry = true;
                        break;
                    }
                    Err(err) => return Err(err),
                };
                if can_retry_split && resp.partition_epoch > part.partition_epoch {
                    self.router.invalidate_dir_meta(parent);
                    needs_retry = true;
                    break;
                }
                self.router.observe_shard_dir_partition_epoch(
                    parent,
                    part.owner_shard,
                    resp.partition_epoch,
                );
                max_epoch = max_epoch.max(resp.partition_epoch);
                if counted_shards.insert(part.owner_shard) {
                    total_count = total_count.saturating_add(resp.local_dentry_count);
                }

                if remaining > 0 {
                    let take = resp.entries.len().min(remaining);
                    merged_entries.extend(resp.entries.into_iter().take(take));
                    if merged_entries.len() >= eff_limit && next_cursor.is_none() {
                        next_cursor = resp.next_cursor;
                    }
                } else if next_cursor.is_none() && !resp.entries.is_empty() {
                    next_cursor = Some(DirCursor::encode(part.start_hash, 0, 0)?.as_raw());
                }
            }
            if needs_retry {
                continue;
            }
            return Ok(ReaddirResp {
                partition_epoch: max_epoch,
                entries: merged_entries,
                next_cursor,
                local_dentry_count: total_count,
            });
        }
        Err(ZulufsError::StaleDirPartitionEpoch {
            expected: 0,
            actual: 0,
        })
    }

    pub async fn rename(
        &self,
        src_parent: InodeId,
        src_name: &str,
        dst_parent: InodeId,
        dst_name: &str,
    ) -> Result<()> {
        self.rename_with_origin(
            src_parent,
            src_name,
            dst_parent,
            dst_name,
            None,
            MutationOrigin::Usrbio,
        )
        .await
    }

    pub async fn rename_with_origin(
        &self,
        src_parent: InodeId,
        src_name: &str,
        dst_parent: InodeId,
        dst_name: &str,
        moved_inode: Option<InodeId>,
        origin: MutationOrigin,
    ) -> Result<()> {
        self.rename_with_retry_budget(
            src_parent,
            src_name,
            dst_parent,
            dst_name,
            moved_inode,
            origin,
            512,
            Duration::from_secs(20),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn rename_with_retry_budget(
        &self,
        src_parent: InodeId,
        src_name: &str,
        dst_parent: InodeId,
        dst_name: &str,
        moved_inode: Option<InodeId>,
        origin: MutationOrigin,
        max_attempts: u16,
        split_timeout: Duration,
    ) -> Result<()> {
        let req = RenameReq {
            src_parent,
            src_name: src_name.to_owned(),
            dst_parent,
            dst_name: dst_name.to_owned(),
        };
        let split_deadline = Instant::now() + split_timeout;
        let mut completed = false;
        for attempt in 0..max_attempts {
            if attempt > 0 {
                let backoff_ms = u64::from(attempt).saturating_mul(5).min(40);
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
            let dst_shard = self
                .router
                .resolve_dir_partition_shard(dst_parent, dst_name, attempt > 0)
                .await
                .unwrap_or_else(|_| dst_parent.home_shard());
            match self
                .router
                .call_meta_shard::<_, ()>(dst_shard, RpcOpCode::NsRename, true, &req)
                .await
            {
                Ok(()) => {
                    completed = true;
                    break;
                }
                Err(ZulufsError::StaleDirPartitionEpoch { .. })
                    if attempt < 63 || Instant::now() < split_deadline =>
                {
                    self.router.invalidate_dir_meta(src_parent);
                    self.router.invalidate_dir_meta(dst_parent);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        if !completed {
            return Err(ZulufsError::Busy(
                "rename exceeded dir partition epoch retries".into(),
            ));
        }
        self.coherence
            .on_entry_renamed(
                origin,
                src_parent,
                src_name,
                dst_parent,
                dst_name,
                moved_inode,
            )
            .await;
        Ok(())
    }

    /// Checked variant of [`Self::rename_with_origin`] verifying caller UID, expected source
    /// inode, and expected destination state atomically inside the Namespace FSM.
    #[allow(clippy::too_many_arguments)]
    pub async fn rename_checked_with_origin(
        &self,
        src_parent: InodeId,
        src_name: &str,
        dst_parent: InodeId,
        dst_name: &str,
        caller_uid: u32,
        expected_src_inode: InodeId,
        expected_dst: ExpectedDentry,
        origin: MutationOrigin,
    ) -> Result<()> {
        let req = CheckedRenameReq {
            req: RenameReq {
                src_parent,
                src_name: src_name.to_owned(),
                dst_parent,
                dst_name: dst_name.to_owned(),
            },
            caller_uid,
            expected_src_inode,
            expected_dst,
        };
        for attempt in 0..3u8 {
            let dst_shard = self
                .router
                .resolve_dir_partition_shard(dst_parent, dst_name, attempt > 0)
                .await
                .unwrap_or_else(|_| dst_parent.home_shard());
            match self
                .router
                .call_meta_shard::<_, ()>(dst_shard, RpcOpCode::NsRenameChecked, true, &req)
                .await
            {
                Ok(()) => break,
                Err(ZulufsError::StaleDirPartitionEpoch { .. }) if attempt < 2 => {
                    self.router.invalidate_dir_meta(src_parent);
                    self.router.invalidate_dir_meta(dst_parent);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        self.coherence
            .on_entry_renamed(
                origin,
                src_parent,
                src_name,
                dst_parent,
                dst_name,
                Some(expected_src_inode),
            )
            .await;
        Ok(())
    }

    pub async fn symlink(
        &self,
        parent: InodeId,
        name: &str,
        target_path: &str,
    ) -> Result<InodeAttr> {
        self.symlink_as(parent, name, target_path, 0, 0, MutationOrigin::Usrbio)
            .await
    }

    pub async fn symlink_as(
        &self,
        parent: InodeId,
        name: &str,
        target_path: &str,
        uid: u32,
        gid: u32,
        origin: MutationOrigin,
    ) -> Result<InodeAttr> {
        let req = SymlinkReq {
            parent,
            name: name.to_owned(),
            target_path: target_path.to_owned(),
            uid,
            gid,
        };
        let mut resp_opt: Option<(HomeShardId, InodeAttrResp)> = None;
        let split_deadline = Instant::now() + Duration::from_secs(20);
        for attempt in 0..512u16 {
            if attempt > 0 {
                let backoff_ms = u64::from(attempt).saturating_mul(5).min(40);
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
            let shard = self
                .router
                .resolve_dir_partition_shard(parent, name, attempt > 0)
                .await
                .unwrap_or_else(|_| parent.home_shard());
            match self
                .router
                .call_meta_shard(shard, RpcOpCode::NsSymlink, true, &req)
                .await
            {
                Ok(r) => {
                    resp_opt = Some((shard, r));
                    break;
                }
                Err(ZulufsError::StaleDirPartitionEpoch { .. })
                    if attempt < 63 || Instant::now() < split_deadline =>
                {
                    self.router.invalidate_dir_meta(parent);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        let (used_shard, resp) = resp_opt.ok_or_else(|| {
            ZulufsError::Busy("symlink exceeded dir partition epoch retries".into())
        })?;
        self.router.observe_shard_dir_partition_epoch(
            parent,
            used_shard,
            resp.parent_dir_partition_epoch,
        );
        self.coherence
            .on_entry_created(origin, parent, name, resp.attr.inode_id, false)
            .await;
        Ok(resp.attr)
    }

    pub async fn readlink(&self, inode_id: InodeId) -> Result<String> {
        let resp: ReadlinkResp = self
            .router
            .call_meta_shard(
                inode_id.home_shard(),
                RpcOpCode::NsReadlink,
                false,
                &ReadlinkReq { inode_id },
            )
            .await?;
        Ok(resp.target_path)
    }

    pub async fn link(
        &self,
        inode_id: InodeId,
        new_parent: InodeId,
        new_name: &str,
    ) -> Result<InodeAttr> {
        self.link_with_origin(inode_id, new_parent, new_name, MutationOrigin::Usrbio)
            .await
    }

    pub async fn link_with_origin(
        &self,
        inode_id: InodeId,
        new_parent: InodeId,
        new_name: &str,
        origin: MutationOrigin,
    ) -> Result<InodeAttr> {
        let req = LinkReq {
            inode_id,
            new_parent,
            new_name: new_name.to_owned(),
        };
        let mut attr_opt: Option<InodeAttr> = None;
        let split_deadline = Instant::now() + Duration::from_secs(20);
        for attempt in 0..512u16 {
            if attempt > 0 {
                let backoff_ms = u64::from(attempt).saturating_mul(5).min(40);
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
            let shard = self
                .router
                .resolve_dir_partition_shard(new_parent, new_name, attempt > 0)
                .await
                .unwrap_or_else(|_| new_parent.home_shard());
            match self
                .router
                .call_meta_shard(shard, RpcOpCode::NsLink, true, &req)
                .await
            {
                Ok(a) => {
                    attr_opt = Some(a);
                    break;
                }
                Err(ZulufsError::StaleDirPartitionEpoch { .. })
                    if attempt < 63 || Instant::now() < split_deadline =>
                {
                    self.router.invalidate_dir_meta(new_parent);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        let attr = attr_opt
            .ok_or_else(|| ZulufsError::Busy("link exceeded dir partition epoch retries".into()))?;
        self.coherence
            .on_entry_created(origin, new_parent, new_name, inode_id, false)
            .await;
        Ok(attr)
    }

    pub async fn flock(
        &self,
        inode_id: InodeId,
        owner_id: u64,
        mode: FlockMode,
        nonblocking: bool,
    ) -> Result<()> {
        let shard = inode_id.home_shard();
        if !matches!(mode, FlockMode::Unlock) {
            self.session.ensure_shard_lease(shard).await?;
            if !self.session.is_locally_writable_for(shard) {
                return Err(ZulufsError::ClientLeaseExpired {
                    session_id: self.session.session_id(),
                });
            }
        }
        self.router
            .call_meta_shard(
                shard,
                RpcOpCode::NsFlock,
                true,
                &FlockReq {
                    inode_id,
                    session_id: self.session.session_id(),
                    owner_id,
                    mode,
                    nonblocking,
                },
            )
            .await
    }

    pub async fn check_unsupported_op(&self, kind: UnsupportedOpKind) -> Result<()> {
        self.router
            .call_meta(
                false,
                RpcOpCode::NsCheckUnsupportedOp,
                false,
                &CheckUnsupportedOpReq { kind },
            )
            .await
    }

    pub async fn fsync(&self, handle: &FileHandle) -> Result<InodeAttr> {
        self.fsync_with_origin(handle, MutationOrigin::Usrbio).await
    }

    /// Flushes local buffered writes and commits an explicit `fsync` `CommitWriteBarrier` on Meta.
    pub async fn fsync_with_origin(
        &self,
        handle: &FileHandle,
        origin: MutationOrigin,
    ) -> Result<InodeAttr> {
        let (flushed_size, obs_seq) = file_io::flush_local_small_buffer(
            &self.router,
            &self.session,
            &self.pool,
            handle.inode_id,
            false,
        )
        .await?;
        let attr: InodeAttr = match self
            .router
            .call_meta_shard::<_, InodeAttr>(
                handle.inode_id.home_shard(),
                RpcOpCode::NsCommitWriteBarrier,
                true,
                &CommitWriteBarrierReq {
                    inode_id: handle.inode_id,
                    session_id: self.session.session_id(),
                    min_size: flushed_size,
                    observed_truncate_seq: obs_seq,
                },
            )
            .await
        {
            Ok(a) => {
                if a.truncate_seq == obs_seq
                    && u64::from(a.alloc_map.reserved_upper_bound())
                        .saturating_mul(CHUNK_SIZE_BYTES as u64)
                        <= a.size
                    && self
                        .session
                        .get_inode_state(handle.inode_id)
                        .is_none_or(|st| {
                            st.attr.truncate_seq == obs_seq && a.size >= st.persisted_size
                        })
                {
                    self.session.clear_quota_fenced(handle.inode_id);
                }
                a
            }
            Err(e @ ZulufsError::QuotaExceeded(_)) => {
                self.session.mark_quota_fenced(handle.inode_id);
                return Err(e);
            }
            Err(e) => return Err(e),
        };
        self.session
            .ack_committed_write_barrier(handle.inode_id, &attr, obs_seq);
        self.coherence
            .on_data_mutated(origin, handle.inode_id)
            .await;
        Ok(attr)
    }

    pub async fn seal_and_atomic_rename(
        &self,
        handle: &FileHandle,
        tmp_parent: InodeId,
        tmp_name: &str,
        dst_parent: InodeId,
        dst_name: &str,
    ) -> Result<InodeAttr> {
        self.seal_and_atomic_rename_with_origin(
            handle,
            tmp_parent,
            tmp_name,
            dst_parent,
            dst_name,
            MutationOrigin::Usrbio,
        )
        .await
    }

    /// Flushes `.tmp` checkpoint writes and atomically seals + renames to destination in 1 Raft commit.
    pub async fn seal_and_atomic_rename_with_origin(
        &self,
        handle: &FileHandle,
        tmp_parent: InodeId,
        tmp_name: &str,
        dst_parent: InodeId,
        dst_name: &str,
        origin: MutationOrigin,
    ) -> Result<InodeAttr> {
        if !handle.writable {
            return Err(ZulufsError::PermissionDenied(
                "file handle not opened for writing".into(),
            ));
        }
        let (final_size, obs_seq) = file_io::flush_local_small_buffer(
            &self.router,
            &self.session,
            &self.pool,
            handle.inode_id,
            false,
        )
        .await?;
        let req = SealAndAtomicRenameReq {
            session_id: self.session.session_id(),
            handle_id: handle.handle_id,
            tmp_parent,
            tmp_name: tmp_name.to_owned(),
            dst_parent,
            dst_name: dst_name.to_owned(),
            final_size,
            observed_truncate_seq: obs_seq,
        };
        let mut res_opt: Option<InodeAttr> = None;
        let split_deadline = Instant::now() + Duration::from_secs(20);
        for attempt in 0..512u16 {
            if attempt > 0 {
                let backoff_ms = u64::from(attempt).saturating_mul(5).min(40);
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
            let dst_shard = self
                .router
                .resolve_dir_partition_shard(dst_parent, dst_name, attempt > 0)
                .await
                .unwrap_or_else(|_| dst_parent.home_shard());
            match self
                .router
                .call_meta_shard(dst_shard, RpcOpCode::NsSealAndAtomicRename, true, &req)
                .await
            {
                Ok(a) => {
                    res_opt = Some(a);
                    break;
                }
                Err(ZulufsError::StaleDirPartitionEpoch { .. })
                    if attempt < 63 || Instant::now() < split_deadline =>
                {
                    self.router.invalidate_dir_meta(tmp_parent);
                    self.router.invalidate_dir_meta(dst_parent);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        let res = res_opt.ok_or_else(|| {
            ZulufsError::Busy("seal_and_atomic_rename exceeded partition retries".into())
        })?;
        // Bump `CoherenceBus` BEFORE dropping `writer_handles` to `0` (`R5 P2-1`)!
        self.coherence
            .on_entry_renamed(
                origin,
                tmp_parent,
                tmp_name,
                dst_parent,
                dst_name,
                Some(handle.inode_id),
            )
            .await;
        self.session
            .release_inode_handle(handle.inode_id, handle.writable);
        Ok(res)
    }

    /// Checked variant of [`Self::seal_and_atomic_rename_with_origin`] that verifies caller UID,
    /// expected temp inode, and expected destination state atomically inside the Namespace FSM.
    #[allow(clippy::too_many_arguments)]
    pub async fn seal_and_atomic_rename_checked_with_origin(
        &self,
        handle: &FileHandle,
        tmp_parent: InodeId,
        tmp_name: &str,
        dst_parent: InodeId,
        dst_name: &str,
        caller_uid: u32,
        expected_tmp_inode: InodeId,
        expected_dst: ExpectedDentry,
        origin: MutationOrigin,
    ) -> Result<InodeAttr> {
        if !handle.writable {
            return Err(ZulufsError::PermissionDenied(
                "file handle not opened for writing".into(),
            ));
        }
        let (final_size, obs_seq) = file_io::flush_local_small_buffer(
            &self.router,
            &self.session,
            &self.pool,
            handle.inode_id,
            false,
        )
        .await?;
        let req = CheckedSealAndAtomicRenameReq {
            req: SealAndAtomicRenameReq {
                session_id: self.session.session_id(),
                handle_id: handle.handle_id,
                tmp_parent,
                tmp_name: tmp_name.to_owned(),
                dst_parent,
                dst_name: dst_name.to_owned(),
                final_size,
                observed_truncate_seq: obs_seq,
            },
            caller_uid,
            expected_tmp_inode,
            expected_dst,
        };
        let mut res_opt: Option<InodeAttr> = None;
        for attempt in 0..3u8 {
            let dst_shard = self
                .router
                .resolve_dir_partition_shard(dst_parent, dst_name, attempt > 0)
                .await
                .unwrap_or_else(|_| dst_parent.home_shard());
            match self
                .router
                .call_meta_shard(
                    dst_shard,
                    RpcOpCode::NsSealAndAtomicRenameChecked,
                    true,
                    &req,
                )
                .await
            {
                Ok(a) => {
                    res_opt = Some(a);
                    break;
                }
                Err(ZulufsError::StaleDirPartitionEpoch { .. }) if attempt < 2 => {
                    self.router.invalidate_dir_meta(tmp_parent);
                    self.router.invalidate_dir_meta(dst_parent);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        let res = res_opt.ok_or_else(|| {
            ZulufsError::Busy("seal_and_atomic_rename_checked exceeded partition retries".into())
        })?;
        // Bump `CoherenceBus` BEFORE dropping `writer_handles` to `0` (`R5 P2-1`)!
        self.coherence
            .on_entry_renamed(
                origin,
                tmp_parent,
                tmp_name,
                dst_parent,
                dst_name,
                Some(handle.inode_id),
            )
            .await;
        self.session
            .release_inode_handle(handle.inode_id, handle.writable);
        Ok(res)
    }

    // =========================================================================
    // Mount-Root-Sandboxed Path Resolution (`#D064`)
    // =========================================================================

    /// Resolves `rel_path` strictly within `root_ino` (and optional `mountpoint_prefix` for
    /// in-mount absolute symlinks), expanding symlinks up to `MAX_SYMLINK_DEPTH` (`ELOOP`) and
    /// rejecting any traversal above `root_ino` with `PermissionDenied` (`EACCES`).
    pub async fn resolve_path_sandboxed(
        &self,
        root_ino: InodeId,
        rel_path: &str,
        mountpoint_prefix: Option<&Path>,
        follow_last: bool,
    ) -> Result<(InodeId, InodeAttr, Vec<String>)> {
        self.resolve_path_sandboxed_with_check(
            root_ino,
            rel_path,
            mountpoint_prefix,
            follow_last,
            |_| Ok(()),
        )
        .await
    }

    /// Resolves `rel_path` strictly within `root_ino`, invoking `check_dir_traverse` on every
    /// directory traversed (including `..` transitions) before performing the next step.
    pub async fn resolve_path_sandboxed_with_check<F>(
        &self,
        root_ino: InodeId,
        rel_path: &str,
        mountpoint_prefix: Option<&Path>,
        follow_last: bool,
        mut check_dir_traverse: F,
    ) -> Result<(InodeId, InodeAttr, Vec<String>)>
    where
        F: FnMut(&InodeAttr) -> Result<()>,
    {
        validate_posix_path(rel_path)?;
        let prefix_segs = match mountpoint_prefix {
            Some(p) => Some(normalize_abs_components(p)?),
            None => None,
        };
        let mut queue: VecDeque<String> = VecDeque::new();
        for seg in rel_path.split('/') {
            if !seg.is_empty() && seg != "." {
                queue.push_back(seg.to_owned());
            }
        }

        let root_attr = self.getattr(root_ino).await?.attr;
        let mut dir_stack: Vec<(InodeId, InodeAttr, String)> = Vec::new();
        let mut cur_ino = root_ino;
        let mut cur_attr = root_attr;
        let mut symlink_hops = 0usize;
        let mut steps = 0usize;

        while let Some(seg) = queue.pop_front() {
            steps += 1;
            if steps > MAX_PATH_RESOLUTION_STEPS {
                return if symlink_hops > 0 {
                    Err(ZulufsError::SymlinkLoop(format!(
                        "path resolution exceeded {MAX_PATH_RESOLUTION_STEPS} steps"
                    )))
                } else {
                    Err(ZulufsError::InvalidArgument(format!(
                        "path resolution exceeded {MAX_PATH_RESOLUTION_STEPS} steps"
                    )))
                };
            }
            if seg == ".." {
                if cur_attr.file_type != FileType::Directory {
                    return Err(ZulufsError::NotADirectory(seg));
                }
                check_dir_traverse(&cur_attr)?;
                if let Some((parent_ino, parent_attr, _)) = dir_stack.pop() {
                    cur_ino = parent_ino;
                    cur_attr = parent_attr;
                    continue;
                }
                return Err(ZulufsError::PermissionDenied(format!(
                    "path '{rel_path}' escapes mount root"
                )));
            }
            if cur_attr.file_type != FileType::Directory {
                return Err(ZulufsError::NotADirectory(seg));
            }
            check_dir_traverse(&cur_attr)?;
            let child_attr = self.lookup(cur_ino, &seg).await?;
            let is_last = queue.is_empty();
            if child_attr.file_type == FileType::Symlink && (follow_last || !is_last) {
                symlink_hops += 1;
                if symlink_hops > MAX_SYMLINK_DEPTH {
                    return Err(ZulufsError::SymlinkLoop(format!(
                        "symlink expansion exceeded {MAX_SYMLINK_DEPTH} hops for '{rel_path}'"
                    )));
                }
                let target = self.readlink(child_attr.inode_id).await?;
                validate_symlink_target(dir_stack.len(), &target, mountpoint_prefix)?;
                if target.starts_with('/') {
                    let Some(ref p_segs) = prefix_segs else {
                        return Err(ZulufsError::PermissionDenied(format!(
                            "absolute symlink '{target}' disallowed"
                        )));
                    };
                    let mut norm_target: Vec<&str> = Vec::new();
                    for tseg in target.split('/') {
                        match tseg {
                            "" | "." => continue,
                            ".." => {
                                if norm_target.len() <= p_segs.len() {
                                    return Err(ZulufsError::PermissionDenied(format!(
                                        "absolute symlink '{target}' escapes mount root"
                                    )));
                                }
                                norm_target.pop();
                            }
                            n => norm_target.push(n),
                        }
                    }
                    let rel_suffix = &norm_target[p_segs.len()..];
                    if queue.len().saturating_add(rel_suffix.len()) > MAX_PENDING_PATH_COMPONENTS {
                        return Err(ZulufsError::SymlinkLoop(format!(
                            "symlink expansion exceeded {MAX_PENDING_PATH_COMPONENTS} pending components"
                        )));
                    }
                    // Reset walk to `root_ino` with the stripped in-mount suffix prepended.
                    dir_stack.clear();
                    cur_ino = root_ino;
                    cur_attr = self.getattr(root_ino).await?.attr;
                    for s in rel_suffix.iter().rev() {
                        queue.push_front((*s).to_owned());
                    }
                } else {
                    // Relative symlink evaluated in `cur_ino`: prepend segments onto front of `queue`.
                    let added = target
                        .split('/')
                        .filter(|s| !s.is_empty() && *s != ".")
                        .count();
                    if queue.len().saturating_add(added) > MAX_PENDING_PATH_COMPONENTS {
                        return Err(ZulufsError::SymlinkLoop(format!(
                            "symlink expansion exceeded {MAX_PENDING_PATH_COMPONENTS} pending components"
                        )));
                    }
                    for s in target
                        .split('/')
                        .rev()
                        .filter(|s| !s.is_empty() && *s != ".")
                    {
                        queue.push_front(s.to_owned());
                    }
                }
            } else {
                if dir_stack.len() >= MAX_POSIX_PATH_COMPONENTS {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "path depth exceeds maximum {MAX_POSIX_PATH_COMPONENTS} components"
                    )));
                }
                dir_stack.push((cur_ino, cur_attr, seg));
                cur_ino = child_attr.inode_id;
                cur_attr = child_attr;
            }
        }

        let resolved_parts: Vec<String> = dir_stack.into_iter().map(|(_, _, name)| name).collect();
        Ok((cur_ino, cur_attr, resolved_parts))
    }

    /// Resolves `(parent_ino, leaf_name, parent_depth)` for creating/unlinking/renaming `rel_path`
    /// strictly inside `root_ino`.
    pub async fn resolve_parent_sandboxed(
        &self,
        root_ino: InodeId,
        rel_path: &str,
        mountpoint_prefix: Option<&Path>,
    ) -> Result<(InodeId, String, usize)> {
        let (parent_ino, _parent_attr, leaf, depth) = self
            .resolve_parent_sandboxed_with_check(root_ino, rel_path, mountpoint_prefix, |_| Ok(()))
            .await?;
        Ok((parent_ino, leaf, depth))
    }

    /// Resolves `(parent_ino, parent_attr, leaf_name, parent_depth)` strictly inside `root_ino`,
    /// invoking `check_dir_traverse` on every directory traversed while locating the parent.
    pub async fn resolve_parent_sandboxed_with_check<F>(
        &self,
        root_ino: InodeId,
        rel_path: &str,
        mountpoint_prefix: Option<&Path>,
        check_dir_traverse: F,
    ) -> Result<(InodeId, InodeAttr, String, usize)>
    where
        F: FnMut(&InodeAttr) -> Result<()>,
    {
        validate_posix_path(rel_path)?;
        let trimmed = rel_path.trim_end_matches('/');
        if trimmed.is_empty() || trimmed == "/" {
            return Err(ZulufsError::InvalidArgument(
                "path must name a child entry, not root".into(),
            ));
        }
        let (parent_rel, leaf) = match trimmed.rfind('/') {
            Some(pos) => (&trimmed[..pos], &trimmed[pos + 1..]),
            None => ("", trimmed),
        };
        if leaf.is_empty() || leaf == "." || leaf == ".." {
            return Err(ZulufsError::PermissionDenied(format!(
                "invalid leaf segment '{leaf}' in '{rel_path}'"
            )));
        }
        let (parent_ino, parent_attr, parts) = self
            .resolve_path_sandboxed_with_check(
                root_ino,
                parent_rel,
                mountpoint_prefix,
                true,
                check_dir_traverse,
            )
            .await?;
        if parent_attr.file_type != FileType::Directory {
            return Err(ZulufsError::NotADirectory(parent_rel.to_owned()));
        }
        Ok((parent_ino, parent_attr, leaf.to_owned(), parts.len()))
    }

    // =========================================================================
    // Data-Plane Read / Write (`0 B` inline on Meta + Close-to-Open `L1` Cache)
    // =========================================================================

    pub async fn pwrite(&self, handle: &FileHandle, offset: u64, data: &[u8]) -> Result<usize> {
        self.pwrite_with_origin(handle, offset, data, MutationOrigin::Usrbio)
            .await
    }

    /// Writes `data` at file byte `offset` using `ExclusiveBuffered` small-file coalescing
    /// (`<= 64 KiB` -> `v == 1` `TinyKV`) or bounded `<= 2 MiB` RMA windows, serialized per-inode
    /// against concurrent `FlushWriteBuffer` / `RevokeWriteBuffer` callbacks.
    pub async fn pwrite_with_origin(
        &self,
        handle: &FileHandle,
        offset: u64,
        data: &[u8],
        origin: MutationOrigin,
    ) -> Result<usize> {
        if !handle.writable {
            return Err(ZulufsError::InvalidArgument(
                "file handle not opened for writing".into(),
            ));
        }
        if !self
            .session
            .is_locally_writable_for(handle.inode_id.home_shard())
        {
            return Err(ZulufsError::ClientLeaseExpired {
                session_id: self.session.session_id(),
            });
        }
        if self.session.is_quota_fenced(handle.inode_id) {
            return Err(ZulufsError::QuotaExceeded(format!(
                "inode {:?} is fenced after exceeding directory quota; close or truncate before further writes",
                handle.inode_id
            )));
        }
        if data.is_empty() {
            return Ok(0);
        }

        let ino = handle.inode_id;
        let io_lock = self.session.inode_io_lock(ino);
        let _io_guard = io_lock.lock().await;
        if self.session.is_quota_fenced(ino) {
            return Err(ZulufsError::QuotaExceeded(format!(
                "inode {:?} is fenced after exceeding directory quota; close or truncate before further writes",
                ino
            )));
        }

        let state = match self.session.get_inode_state(ino) {
            Some(s) if !matches!(s.write_mode, WriteBufferMode::DirectUnbuffered) => s,
            _ => {
                let ga = self.getattr(ino).await?;
                let mut prev_had_no_qroot = false;
                if let Some(updated) = self.session.with_inode_state_mut(ino, |prev| {
                    prev_had_no_qroot = prev.attr.quota_root_ino.is_none();
                    let seq_changed = prev.attr.truncate_seq != ga.attr.truncate_seq;
                    if seq_changed {
                        prev.buffered_small = None;
                        prev.persisted_size = ga.attr.size;
                        prev.dirty_size_reported = true;
                    } else {
                        prev.persisted_size = prev.persisted_size.max(ga.attr.size);
                    }
                    prev.attr = ga.attr.clone();
                    prev.truncate_fence = ga.truncate_fence.clone();
                    prev.clone()
                }) {
                    if prev_had_no_qroot && ga.attr.quota_root_ino.is_some() {
                        self.session.set_paid_byte_limit(ino, Some(ga.attr.size));
                    }
                    updated
                } else {
                    let init_limit = ga.attr.quota_root_ino.map(|_| ga.attr.size);
                    let st = LocalInodeState {
                        persisted_size: ga.attr.size,
                        attr: ga.attr,
                        truncate_fence: ga.truncate_fence,
                        write_mode: handle.write_mode,
                        buffered_small: None,
                        dirty_size_reported: true,
                        open_handles: 1,
                        writer_handles: 1,
                    };
                    self.session.upsert_inode_state(st.clone());
                    self.session.set_paid_byte_limit(ino, init_limit);
                    st
                }
            }
        };

        if state.truncate_fence.pending_zero_offset.is_some() {
            let _: () = self
                .router
                .call_meta_shard(
                    ino.home_shard(),
                    RpcOpCode::NsDrainPendingZero,
                    true,
                    &DrainPendingZeroReq { inode_id: ino },
                )
                .await?;
            self.session.with_inode_state_mut(ino, |st| {
                st.truncate_fence.pending_zero_offset = None;
                st.attr.pending_zero_offset = None;
            });
        }

        let end = offset
            .checked_add(data.len() as u64)
            .ok_or_else(|| ZulufsError::InvalidArgument("pwrite offset overflow".into()))?;

        let coalesced = self
            .session
            .with_inode_state_mut(ino, |st| {
                let can_coalesce_small = matches!(
                    st.write_mode,
                    WriteBufferMode::ExclusiveBuffered { holder_session }
                        if holder_session == self.session.session_id()
                ) && end <= TINY_KV_MAX_BYTES as u64
                    && !self.session.is_reopened_growth_unverified(ino)
                    && st.persisted_size == 0
                    && st.attr.size <= TINY_KV_MAX_BYTES as u64
                    && (st.buffered_small.is_some() || st.attr.size == 0);
                if can_coalesce_small {
                    let buf = st.buffered_small.get_or_insert_with(Vec::new);
                    if buf.len() < end as usize {
                        buf.resize(end as usize, 0);
                    }
                    buf[offset as usize..end as usize].copy_from_slice(data);
                    if end > st.attr.size {
                        st.attr.size = end;
                    }
                    true
                } else {
                    false
                }
            })
            .unwrap_or(false);

        if coalesced {
            drop(_io_guard);
            self.coherence.on_data_mutated(origin, ino).await;
            return Ok(data.len());
        }

        let _ = file_io::flush_local_small_buffer_locked(
            &self.router,
            &self.session,
            &self.pool,
            ino,
            false,
        )
        .await?;

        let mut cur_state = self
            .session
            .get_inode_state(ino)
            .ok_or_else(|| ZulufsError::EntryNotFound(format!("{ino:?}")))?;

        let mut written = 0usize;
        let mut trunc_retries = 0u8;
        let mut last_reserved: Option<(u32, Option<u64>)> = None;
        let record_partial_written =
            |written_so_far: usize,
             cur_state: &LocalInodeState,
             last_reserved: Option<(u32, Option<u64>)>| {
                if written_so_far > 0 {
                    let partial_end = offset + written_so_far as u64;
                    self.session.with_inode_state_mut(ino, |st| {
                        let seq_changed = cur_state.attr.truncate_seq != st.attr.truncate_seq;
                        if seq_changed {
                            st.buffered_small = None;
                            st.persisted_size = cur_state.attr.size;
                            st.attr.size = cur_state.attr.size;
                            st.dirty_size_reported = true;
                        }
                        st.attr.alloc_map = cur_state.attr.alloc_map.clone();
                        st.attr.has_stripe_overrides = cur_state.attr.has_stripe_overrides;
                        st.attr.truncate_seq = cur_state.attr.truncate_seq;
                        st.attr.pending_zero_offset = cur_state.attr.pending_zero_offset;
                        st.truncate_fence = cur_state.truncate_fence.clone();
                        if partial_end > st.persisted_size {
                            st.persisted_size = partial_end;
                            st.dirty_size_reported = false;
                        }
                        if partial_end > st.attr.size {
                            st.attr.size = partial_end;
                        }
                    });
                    if let Some((tseq, lim)) = last_reserved
                        && cur_state.attr.truncate_seq == tseq
                    {
                        self.session.set_paid_byte_limit(ino, lim);
                    }
                }
            };
        while written < data.len() {
            if self.session.is_quota_fenced(ino) {
                record_partial_written(written, &cur_state, last_reserved);
                return Err(ZulufsError::QuotaExceeded(format!(
                    "inode {:?} is fenced after exceeding directory quota; close or truncate before further writes",
                    ino
                )));
            }
            let file_off = offset + written as u64;
            let chunk_idx = (file_off / CHUNK_SIZE_BYTES as u64) as u32;
            let chunk_off = (file_off % CHUNK_SIZE_BYTES as u64) as u32;
            let step = (data.len() - written).min(CHUNK_SIZE_BYTES - chunk_off as usize);
            let slice = &data[written..written + step];

            let step_end = file_off.saturating_add(step as u64);
            let is_alloc = cur_state.attr.alloc_map.is_allocated(chunk_idx);
            let needs_cap = !self.session.is_legacy_no_write_cap_shard(ino.home_shard())
                && self
                    .session
                    .valid_write_cap_for(
                        zulufs_common::ChunkId::new(ino, chunk_idx),
                        None,
                        cur_state.attr.truncate_seq,
                        step_end,
                    )
                    .is_none();
            let needs_reserve = !is_alloc
                || self.session.exceeds_paid_byte_limit(ino, step_end)
                || (step_end > cur_state.attr.size
                    && self.session.is_reopened_growth_unverified(ino))
                || needs_cap;
            if needs_reserve {
                let sparse =
                    !is_alloc && chunk_idx > cur_state.attr.alloc_map.reserved_upper_bound();
                let res = match file_io::reserve_chunks_v2_or_v1(
                    &self.router,
                    &self.session,
                    ino,
                    chunk_idx,
                    sparse,
                    step_end,
                )
                .await
                {
                    Ok(r) => r,
                    Err(e) => {
                        record_partial_written(written, &cur_state, last_reserved);
                        return Err(e);
                    }
                };
                if !res.alloc_map.is_allocated(chunk_idx) {
                    record_partial_written(written, &cur_state, last_reserved);
                    return Err(ZulufsError::Codec(format!(
                        "NsReserveChunksV2 response omitted requested chunk {chunk_idx} for {:?}",
                        ino
                    )));
                }
                if res.paid_byte_limit.is_some_and(|lim| step_end > lim) {
                    record_partial_written(written, &cur_state, last_reserved);
                    return Err(ZulufsError::QuotaExceeded(format!(
                        "directory quota paid_byte_limit {:?} is below write end {step_end} for {ino:?}",
                        res.paid_byte_limit
                    )));
                }
                cur_state.attr.alloc_map = res.alloc_map;
                self.session.set_paid_byte_limit(ino, res.paid_byte_limit);
                self.session.clear_reopened_growth_unverified(ino);
                last_reserved = Some((res.truncate_seq, res.paid_byte_limit));
                if res.truncate_seq != cur_state.attr.truncate_seq {
                    let ga = match self.getattr(ino).await {
                        Ok(g) => g,
                        Err(e) => {
                            record_partial_written(written, &cur_state, last_reserved);
                            return Err(e);
                        }
                    };
                    cur_state.attr = ga.attr;
                    cur_state.truncate_fence = ga.truncate_fence;
                    if cur_state.truncate_fence.pending_zero_offset.is_some() {
                        if let Err(e) = self
                            .router
                            .call_meta_shard::<_, ()>(
                                ino.home_shard(),
                                RpcOpCode::NsDrainPendingZero,
                                true,
                                &DrainPendingZeroReq { inode_id: ino },
                            )
                            .await
                        {
                            record_partial_written(written, &cur_state, last_reserved);
                            return Err(e);
                        }
                        cur_state.truncate_fence.pending_zero_offset = None;
                        cur_state.attr.pending_zero_offset = None;
                    }
                    if cur_state.attr.truncate_seq != res.truncate_seq {
                        self.session.set_paid_byte_limit(
                            ino,
                            cur_state.attr.quota_root_ino.map(|_| cur_state.attr.size),
                        );
                        last_reserved = None;
                        trunc_retries += 1;
                        if trunc_retries >= 4 {
                            record_partial_written(written, &cur_state, last_reserved);
                            return Err(ZulufsError::StaleTruncateSeq {
                                expected_min: cur_state.attr.truncate_seq,
                                actual: res.truncate_seq,
                            });
                        }
                        continue;
                    }
                }
            }

            if let Err(e) = file_io::write_chunk_with_enospc_fallback(
                &self.router,
                &self.session,
                &self.pool,
                &mut cur_state.attr,
                &mut cur_state.truncate_fence,
                chunk_idx,
                chunk_off,
                slice,
            )
            .await
            {
                record_partial_written(written, &cur_state, last_reserved);
                return Err(e);
            }

            written += step;
        }

        self.session.with_inode_state_mut(ino, |st| {
            let seq_changed = cur_state.attr.truncate_seq != st.attr.truncate_seq;
            if seq_changed {
                st.buffered_small = None;
                st.persisted_size = cur_state.attr.size;
                st.attr.size = cur_state.attr.size;
                st.dirty_size_reported = true;
            }
            st.attr.alloc_map = cur_state.attr.alloc_map;
            st.attr.has_stripe_overrides = cur_state.attr.has_stripe_overrides;
            st.attr.truncate_seq = cur_state.attr.truncate_seq;
            st.attr.pending_zero_offset = cur_state.attr.pending_zero_offset;
            st.truncate_fence = cur_state.truncate_fence;
            if end > st.persisted_size {
                st.persisted_size = end;
                st.dirty_size_reported = false;
            }
            if end > st.attr.size {
                st.attr.size = end;
            }
        });
        if let Some((tseq, lim)) = last_reserved
            && cur_state.attr.truncate_seq == tseq
        {
            self.session.set_paid_byte_limit(ino, lim);
        }
        drop(_io_guard);
        self.coherence.on_data_mutated(origin, ino).await;

        Ok(data.len())
    }

    /// Zero-copy DMA `pwrite` exporting an externally-pinned [`ExternalRmaSlice`] (e.g., per-session
    /// `/dev/shm` USRBIO Write slab) directly via `RmaBufferOwner::ExternalReadOnly` (`ADR-0004`).
    pub async fn pwrite_dma_with_origin(
        &self,
        handle: &FileHandle,
        offset: u64,
        data: ExternalRmaSlice,
        origin: MutationOrigin,
    ) -> Result<usize> {
        if !handle.writable {
            return Err(ZulufsError::InvalidArgument(
                "file handle not opened for writing".into(),
            ));
        }
        if !self
            .session
            .is_locally_writable_for(handle.inode_id.home_shard())
        {
            return Err(ZulufsError::ClientLeaseExpired {
                session_id: self.session.session_id(),
            });
        }
        if self.session.is_quota_fenced(handle.inode_id) {
            return Err(ZulufsError::QuotaExceeded(format!(
                "inode {:?} is fenced after exceeding directory quota; close or truncate before further writes",
                handle.inode_id
            )));
        }
        if data.is_empty() {
            return Ok(0);
        }

        let total_len = data.len();
        let end = offset
            .checked_add(total_len as u64)
            .ok_or_else(|| ZulufsError::InvalidArgument("pwrite offset overflow".into()))?;
        // Small writes (`<= 64 KiB`) may coalesce into `ExclusiveBuffered` `TinyKV v == 1`.
        if end <= TINY_KV_MAX_BYTES as u64 {
            let inline = data.to_vec_volatile();
            return self
                .pwrite_with_origin(handle, offset, &inline, origin)
                .await;
        }

        let ino = handle.inode_id;
        let io_lock = self.session.inode_io_lock(ino);
        let _io_guard = io_lock.lock().await;
        if self.session.is_quota_fenced(ino) {
            return Err(ZulufsError::QuotaExceeded(format!(
                "inode {:?} is fenced after exceeding directory quota; close or truncate before further writes",
                ino
            )));
        }

        let state = match self.session.get_inode_state(ino) {
            Some(s) if !matches!(s.write_mode, WriteBufferMode::DirectUnbuffered) => s,
            _ => {
                let ga = self.getattr(ino).await?;
                let mut prev_had_no_qroot = false;
                if let Some(updated) = self.session.with_inode_state_mut(ino, |prev| {
                    prev_had_no_qroot = prev.attr.quota_root_ino.is_none();
                    let seq_changed = prev.attr.truncate_seq != ga.attr.truncate_seq;
                    if seq_changed {
                        prev.buffered_small = None;
                        prev.persisted_size = ga.attr.size;
                        prev.dirty_size_reported = true;
                    } else {
                        prev.persisted_size = prev.persisted_size.max(ga.attr.size);
                    }
                    prev.attr = ga.attr.clone();
                    prev.truncate_fence = ga.truncate_fence.clone();
                    prev.clone()
                }) {
                    if prev_had_no_qroot && ga.attr.quota_root_ino.is_some() {
                        self.session.set_paid_byte_limit(ino, Some(ga.attr.size));
                    }
                    updated
                } else {
                    let init_limit = ga.attr.quota_root_ino.map(|_| ga.attr.size);
                    let st = LocalInodeState {
                        persisted_size: ga.attr.size,
                        attr: ga.attr,
                        truncate_fence: ga.truncate_fence,
                        write_mode: handle.write_mode,
                        buffered_small: None,
                        dirty_size_reported: true,
                        open_handles: 1,
                        writer_handles: 1,
                    };
                    self.session.upsert_inode_state(st.clone());
                    self.session.set_paid_byte_limit(ino, init_limit);
                    st
                }
            }
        };

        if state.truncate_fence.pending_zero_offset.is_some() {
            let _: () = self
                .router
                .call_meta_shard(
                    ino.home_shard(),
                    RpcOpCode::NsDrainPendingZero,
                    true,
                    &DrainPendingZeroReq { inode_id: ino },
                )
                .await?;
            self.session.with_inode_state_mut(ino, |st| {
                st.truncate_fence.pending_zero_offset = None;
                st.attr.pending_zero_offset = None;
            });
        }

        let _ = file_io::flush_local_small_buffer_locked(
            &self.router,
            &self.session,
            &self.pool,
            ino,
            false,
        )
        .await?;

        let mut cur_state = self
            .session
            .get_inode_state(ino)
            .ok_or_else(|| ZulufsError::EntryNotFound(format!("{ino:?}")))?;

        let mut written = 0usize;
        let mut trunc_retries = 0u8;
        let mut last_reserved: Option<(u32, Option<u64>)> = None;
        let record_partial_written =
            |written_so_far: usize,
             cur_state: &LocalInodeState,
             last_reserved: Option<(u32, Option<u64>)>| {
                if written_so_far > 0 {
                    let partial_end = offset + written_so_far as u64;
                    self.session.with_inode_state_mut(ino, |st| {
                        let seq_changed = cur_state.attr.truncate_seq != st.attr.truncate_seq;
                        if seq_changed {
                            st.buffered_small = None;
                            st.persisted_size = cur_state.attr.size;
                            st.attr.size = cur_state.attr.size;
                            st.dirty_size_reported = true;
                        }
                        st.attr.alloc_map = cur_state.attr.alloc_map.clone();
                        st.attr.has_stripe_overrides = cur_state.attr.has_stripe_overrides;
                        st.attr.truncate_seq = cur_state.attr.truncate_seq;
                        st.attr.pending_zero_offset = cur_state.attr.pending_zero_offset;
                        st.truncate_fence = cur_state.truncate_fence.clone();
                        if partial_end > st.persisted_size {
                            st.persisted_size = partial_end;
                            st.dirty_size_reported = false;
                        }
                        if partial_end > st.attr.size {
                            st.attr.size = partial_end;
                        }
                    });
                    if let Some((tseq, lim)) = last_reserved
                        && cur_state.attr.truncate_seq == tseq
                    {
                        self.session.set_paid_byte_limit(ino, lim);
                    }
                }
            };
        while written < total_len {
            if self.session.is_quota_fenced(ino) {
                record_partial_written(written, &cur_state, last_reserved);
                return Err(ZulufsError::QuotaExceeded(format!(
                    "inode {:?} is fenced after exceeding directory quota; close or truncate before further writes",
                    ino
                )));
            }
            let file_off = offset + written as u64;
            let chunk_idx = (file_off / CHUNK_SIZE_BYTES as u64) as u32;
            let chunk_off = (file_off % CHUNK_SIZE_BYTES as u64) as u32;
            let step = (total_len - written).min(CHUNK_SIZE_BYTES - chunk_off as usize);
            let sub = match data.subslice(written, step) {
                Ok(s) => s,
                Err(e) => {
                    record_partial_written(written, &cur_state, last_reserved);
                    return Err(e);
                }
            };

            let step_end = file_off.saturating_add(step as u64);
            let is_alloc = cur_state.attr.alloc_map.is_allocated(chunk_idx);
            let needs_cap = !self.session.is_legacy_no_write_cap_shard(ino.home_shard())
                && self
                    .session
                    .valid_write_cap_for(
                        zulufs_common::ChunkId::new(ino, chunk_idx),
                        None,
                        cur_state.attr.truncate_seq,
                        step_end,
                    )
                    .is_none();
            let needs_reserve = !is_alloc
                || self.session.exceeds_paid_byte_limit(ino, step_end)
                || (step_end > cur_state.attr.size
                    && self.session.is_reopened_growth_unverified(ino))
                || needs_cap;
            if needs_reserve {
                let sparse =
                    !is_alloc && chunk_idx > cur_state.attr.alloc_map.reserved_upper_bound();
                let res = match file_io::reserve_chunks_v2_or_v1(
                    &self.router,
                    &self.session,
                    ino,
                    chunk_idx,
                    sparse,
                    step_end,
                )
                .await
                {
                    Ok(r) => r,
                    Err(e) => {
                        record_partial_written(written, &cur_state, last_reserved);
                        return Err(e);
                    }
                };
                if !res.alloc_map.is_allocated(chunk_idx) {
                    record_partial_written(written, &cur_state, last_reserved);
                    return Err(ZulufsError::Codec(format!(
                        "NsReserveChunksV2 response omitted requested chunk {chunk_idx} for {:?}",
                        ino
                    )));
                }
                if res.paid_byte_limit.is_some_and(|lim| step_end > lim) {
                    record_partial_written(written, &cur_state, last_reserved);
                    return Err(ZulufsError::QuotaExceeded(format!(
                        "directory quota paid_byte_limit {:?} is below write end {step_end} for {ino:?}",
                        res.paid_byte_limit
                    )));
                }
                cur_state.attr.alloc_map = res.alloc_map;
                self.session.set_paid_byte_limit(ino, res.paid_byte_limit);
                self.session.clear_reopened_growth_unverified(ino);
                last_reserved = Some((res.truncate_seq, res.paid_byte_limit));
                if res.truncate_seq != cur_state.attr.truncate_seq {
                    let ga = match self.getattr(ino).await {
                        Ok(g) => g,
                        Err(e) => {
                            record_partial_written(written, &cur_state, last_reserved);
                            return Err(e);
                        }
                    };
                    cur_state.attr = ga.attr;
                    cur_state.truncate_fence = ga.truncate_fence;
                    if cur_state.truncate_fence.pending_zero_offset.is_some() {
                        if let Err(e) = self
                            .router
                            .call_meta_shard::<_, ()>(
                                ino.home_shard(),
                                RpcOpCode::NsDrainPendingZero,
                                true,
                                &DrainPendingZeroReq { inode_id: ino },
                            )
                            .await
                        {
                            record_partial_written(written, &cur_state, last_reserved);
                            return Err(e);
                        }
                        cur_state.truncate_fence.pending_zero_offset = None;
                        cur_state.attr.pending_zero_offset = None;
                    }
                    if cur_state.attr.truncate_seq != res.truncate_seq {
                        self.session.set_paid_byte_limit(
                            ino,
                            cur_state.attr.quota_root_ino.map(|_| cur_state.attr.size),
                        );
                        last_reserved = None;
                        trunc_retries += 1;
                        if trunc_retries >= 4 {
                            record_partial_written(written, &cur_state, last_reserved);
                            return Err(ZulufsError::StaleTruncateSeq {
                                expected_min: cur_state.attr.truncate_seq,
                                actual: res.truncate_seq,
                            });
                        }
                        continue;
                    }
                }
            }

            if let Err(e) = file_io::write_chunk_dma_with_enospc_fallback(
                &self.router,
                &self.session,
                &self.pool,
                &mut cur_state.attr,
                &mut cur_state.truncate_fence,
                chunk_idx,
                chunk_off,
                sub,
            )
            .await
            {
                record_partial_written(written, &cur_state, last_reserved);
                return Err(e);
            }

            written += step;
        }

        self.session.with_inode_state_mut(ino, |st| {
            let seq_changed = cur_state.attr.truncate_seq != st.attr.truncate_seq;
            if seq_changed {
                st.buffered_small = None;
                st.persisted_size = cur_state.attr.size;
                st.attr.size = cur_state.attr.size;
                st.dirty_size_reported = true;
            }
            st.attr.alloc_map = cur_state.attr.alloc_map;
            st.attr.has_stripe_overrides = cur_state.attr.has_stripe_overrides;
            st.attr.truncate_seq = cur_state.attr.truncate_seq;
            st.attr.pending_zero_offset = cur_state.attr.pending_zero_offset;
            st.truncate_fence = cur_state.truncate_fence;
            if end > st.persisted_size {
                st.persisted_size = end;
                st.dirty_size_reported = false;
            }
            if end > st.attr.size {
                st.attr.size = end;
            }
        });
        if let Some((tseq, lim)) = last_reserved
            && cur_state.attr.truncate_seq == tseq
        {
            self.session.set_paid_byte_limit(ino, lim);
        }
        drop(_io_guard);
        self.coherence.on_data_mutated(origin, ino).await;

        Ok(total_len)
    }

    /// Close-to-Open handle read (`ADR-0004`):
    /// - Serves sealed files (`writer_count == 0`, no concurrent local writer, no post-open local
    ///   mutation, no active `pending_zero_offset` straddling the chunk) from the aligned `256 KiB`
    ///   node-local `L1DiskCache` keyed by `(InodeId, open_data_generation, chunk_idx, block_idx)`
    ///   with **0 Meta revalidation RPCs**!
    /// - Automatically bypasses `L1` and refreshes fresh data from Meta + storage whenever any
    ///   remote or local writer is active or the inode was mutated locally after `open()`.
    pub async fn pread_handle(
        &self,
        handle: &FileHandle,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let ino = handle.inode_id;
        let has_active_writer = handle.open_writer_count > 0
            || handle.writable
            || self.session.local_writer_count(ino) > 0;
        let mutated_since_open =
            self.coherence.last_mutation_epoch(ino) > handle.open_coherence_epoch;

        let Some(ref l1) = self.l1_cache else {
            return self.pread(ino, offset, len).await;
        };

        if has_active_writer || mutated_since_open {
            if has_active_writer {
                l1.record_bypass_active_writer();
            }
            return self.pread(ino, offset, len).await;
        }

        // Sealed file fast path (0 Meta revalidation RPCs per read!).
        let file_size = handle.open_attr.size;
        if offset >= file_size {
            return Ok(Vec::new());
        }
        let read_end = offset.saturating_add(len as u64).min(file_size);
        let total = (read_end - offset) as usize;
        let mut out = vec![0u8; total];

        let mut done = 0usize;
        while done < total {
            let file_off = offset + done as u64;
            let chunk_idx = (file_off / CHUNK_SIZE_BYTES as u64) as u32;
            let chunk_off = (file_off % CHUNK_SIZE_BYTES as u64) as u32;
            let block_idx = (chunk_off as usize / L1_BLOCK_SIZE_BYTES) as u16;
            let block_in_chunk_off = (block_idx as usize) * L1_BLOCK_SIZE_BYTES;
            let in_block_off = (chunk_off as usize) - block_in_chunk_off;
            let step = (total - done).min(L1_BLOCK_SIZE_BYTES - in_block_off);

            if !handle.open_attr.alloc_map.is_allocated(chunk_idx) {
                // Sparse unallocated hole -> zeros, never cached into L1 (`P2-3`).
                done += step;
                continue;
            }

            // Never insert into L1 on any chunk straddling active `pending_zero_offset` (`P0-4`).
            let pz_on_chunk = handle
                .open_fence
                .pending_zero_offset
                .is_some_and(|pz| (pz / CHUNK_SIZE_BYTES as u64) as u32 == chunk_idx);
            if pz_on_chunk {
                l1.record_bypass_pending_zero();
                let got = file_io::read_chunk_with_refresh(
                    &self.router,
                    &self.pool,
                    &handle.open_attr,
                    &handle.open_fence,
                    chunk_idx,
                    chunk_off,
                    step as u32,
                )
                .await?;
                let copy_len = got.len().min(step);
                out[done..done + copy_len].copy_from_slice(&got[..copy_len]);
                if let Some(pz) = handle.open_fence.pending_zero_offset {
                    let pz_chunk_end = ((pz / CHUNK_SIZE_BYTES as u64) + 1)
                        .saturating_mul(CHUNK_SIZE_BYTES as u64);
                    let mask_start = pz.max(file_off);
                    let mask_end = (file_off + step as u64).min(pz_chunk_end);
                    if mask_end > mask_start {
                        let from = done + (mask_start - file_off) as usize;
                        let to = done + (mask_end - file_off) as usize;
                        out[from..to].fill(0);
                    }
                }
                done += step;
                continue;
            }

            let key = L1BlockKey {
                inode_id: ino,
                data_generation: handle.open_data_generation,
                chunk_idx,
                block_idx,
            };
            let block_bytes = if let Some(hit) = l1.get_block(key) {
                hit
            } else {
                let block_file_start =
                    u64::from(chunk_idx) * CHUNK_SIZE_BYTES as u64 + block_in_chunk_off as u64;
                let block_valid_len = file_size
                    .saturating_sub(block_file_start)
                    .min(L1_BLOCK_SIZE_BYTES as u64) as u32;
                let mut fetched = file_io::read_chunk_with_refresh(
                    &self.router,
                    &self.pool,
                    &handle.open_attr,
                    &handle.open_fence,
                    chunk_idx,
                    block_in_chunk_off as u32,
                    block_valid_len,
                )
                .await?;
                if fetched.len() < block_valid_len as usize {
                    fetched.resize(block_valid_len as usize, 0);
                }
                // Post-fetch re-check before inserting into L1 (`R6 P2-4`)!
                if !fetched.is_empty()
                    && self.session.local_writer_count(ino) == 0
                    && self.coherence.last_mutation_epoch(ino) <= handle.open_coherence_epoch
                {
                    let _ = l1.put_block(key, &fetched);
                }
                fetched
            };

            let avail = block_bytes.len().saturating_sub(in_block_off).min(step);
            if avail > 0 {
                out[done..done + avail]
                    .copy_from_slice(&block_bytes[in_block_off..in_block_off + avail]);
            }
            done += step;
        }

        Ok(out)
    }

    /// Reads `[offset, offset + len)` from `inode_id` (clamped to `attr.size` merged with own
    /// unreported storage-persisted `persisted_size`), applying `min_valid_truncate_seq` and
    /// chunk-scoped `pending_zero_offset` read-time zero-masking.
    pub async fn pread(&self, inode_id: InodeId, offset: u64, len: usize) -> Result<Vec<u8>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        if let Some(st) = self.session.get_inode_state(inode_id)
            && let Some(ref buf) = st.buffered_small
        {
            let start = (offset as usize).min(buf.len());
            let end = (offset as usize).saturating_add(len).min(buf.len());
            return Ok(buf[start..end].to_vec());
        }

        let ga = self.getattr(inode_id).await?;
        let attr = ga.attr;
        let fence = ga.truncate_fence;

        let effective_size = match self.session.get_inode_state(inode_id) {
            Some(local) if local.attr.truncate_seq == attr.truncate_seq => {
                attr.size.max(local.persisted_size)
            }
            _ => attr.size,
        };

        if offset >= effective_size {
            return Ok(Vec::new());
        }
        let read_end = offset.saturating_add(len as u64).min(effective_size);
        let total = (read_end - offset) as usize;
        let mut out = vec![0u8; total];

        let mut done = 0usize;
        while done < total {
            let file_off = offset + done as u64;
            let chunk_idx = (file_off / CHUNK_SIZE_BYTES as u64) as u32;
            let chunk_off = (file_off % CHUNK_SIZE_BYTES as u64) as u32;
            let step = (total - done).min(CHUNK_SIZE_BYTES - chunk_off as usize);

            if attr.alloc_map.is_allocated(chunk_idx) {
                let got = file_io::read_chunk_with_refresh(
                    &self.router,
                    &self.pool,
                    &attr,
                    &fence,
                    chunk_idx,
                    chunk_off,
                    step as u32,
                )
                .await?;
                let copy_len = got.len().min(step);
                out[done..done + copy_len].copy_from_slice(&got[..copy_len]);
            }
            done += step;
        }

        if let Some(pz) = fence.pending_zero_offset {
            let pz_chunk_end =
                ((pz / CHUNK_SIZE_BYTES as u64) + 1).saturating_mul(CHUNK_SIZE_BYTES as u64);
            let mask_start = pz.max(offset);
            let mask_end = read_end.min(pz_chunk_end);
            if mask_end > mask_start {
                let from = (mask_start - offset) as usize;
                let to = (mask_end - offset) as usize;
                out[from..to].fill(0);
            }
        }

        Ok(out)
    }

    /// Reads a sealed snapshot `(attr, fence, writer_count)` directly through `L1DiskCache`
    /// without opening a Meta Raft read handle (used by `UsrbioClientBridge` for handleless
    /// sealed-file reads; falls back to `pread` if `writer_count > 0` or local writer active).
    pub async fn pread_sealed_with_l1(
        &self,
        attr: &InodeAttr,
        fence: &InodeTruncateFence,
        writer_count: u32,
        snapshot_coherence_epoch: u64,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>> {
        let synthetic_fh = FileHandle {
            inode_id: attr.inode_id,
            handle_id: 0,
            writable: false,
            write_mode: WriteBufferMode::None,
            open_data_generation: attr.data_generation,
            open_writer_count: writer_count,
            open_coherence_epoch: snapshot_coherence_epoch,
            open_attr: attr.clone(),
            open_fence: fence.clone(),
        };
        self.pread_handle(&synthetic_fh, offset, len).await
    }

    /// Zero-copy DMA handle read landing bytes directly into `dst` (e.g., `/dev/shm` USRBIO Read
    /// slab) when bypassing `L1DiskCache`, or serving sealed L1 hits straight into `dst` (`ADR-0004`).
    pub async fn pread_handle_into_dma(
        &self,
        handle: &FileHandle,
        offset: u64,
        dst: ExternalRmaSlice,
    ) -> Result<DmaReadOutcome> {
        if dst.is_empty() {
            return Ok(DmaReadOutcome::DirectInPlace(0));
        }
        let ino = handle.inode_id;
        let has_active_writer = handle.open_writer_count > 0
            || handle.writable
            || self.session.local_writer_count(ino) > 0;
        let mutated_since_open =
            self.coherence.last_mutation_epoch(ino) > handle.open_coherence_epoch;

        let Some(ref l1) = self.l1_cache else {
            return self.pread_into_dma(ino, offset, dst).await;
        };

        if has_active_writer || mutated_since_open {
            if has_active_writer {
                l1.record_bypass_active_writer();
            }
            return self.pread_into_dma(ino, offset, dst).await;
        }

        // L1DiskCache-enabled sealed file path (`P1-1`): check `l1.get_block(key)` per `256 KiB`
        // window — hits copy straight into `dst`, misses DMA directly into `dst.subslice(...)`
        // via `read_chunk_into_dma_with_refresh` and populate `l1` from the verified `dst` slice!
        let file_size = handle.open_attr.size;
        if offset >= file_size {
            return Ok(DmaReadOutcome::DirectInPlace(0));
        }
        let read_end = offset.saturating_add(dst.len() as u64).min(file_size);
        let total = (read_end - offset) as usize;
        let mut fallback_out: Option<Vec<u8>> = None;
        let mut done = 0usize;

        let loop_res: Result<()> = async {
            while done < total {
                let file_off = offset + done as u64;
                let chunk_idx = (file_off / CHUNK_SIZE_BYTES as u64) as u32;
                let chunk_off = (file_off % CHUNK_SIZE_BYTES as u64) as u32;
                let block_idx = (chunk_off as usize / L1_BLOCK_SIZE_BYTES) as u16;
                let block_in_chunk_off = (block_idx as usize) * L1_BLOCK_SIZE_BYTES;
                let in_block_off = (chunk_off as usize) - block_in_chunk_off;
                let step = (total - done).min(L1_BLOCK_SIZE_BYTES - in_block_off);

                if !handle.open_attr.alloc_map.is_allocated(chunk_idx) {
                    if let Some(ref mut out) = fallback_out {
                        out[done..done + step].fill(0);
                    } else {
                        dst.zero_volatile(done, step)?;
                    }
                    done += step;
                    continue;
                }

                let pz_on_chunk = handle
                    .open_fence
                    .pending_zero_offset
                    .is_some_and(|pz| (pz / CHUNK_SIZE_BYTES as u64) as u32 == chunk_idx);
                if pz_on_chunk {
                    l1.record_bypass_pending_zero();
                    if let Some(ref mut out) = fallback_out {
                        let got = file_io::read_chunk_with_refresh(
                            &self.router,
                            &self.pool,
                            &handle.open_attr,
                            &handle.open_fence,
                            chunk_idx,
                            chunk_off,
                            step as u32,
                        )
                        .await?;
                        let copy_len = got.len().min(step);
                        out[done..done + copy_len].copy_from_slice(&got[..copy_len]);
                    } else {
                        let sub_dst = dst.subslice(done, step)?;
                        match file_io::read_chunk_into_dma_with_refresh(
                            &self.router,
                            &self.pool,
                            &handle.open_attr,
                            &handle.open_fence,
                            chunk_idx,
                            chunk_off,
                            sub_dst,
                        )
                        .await?
                        {
                            DmaReadOutcome::DirectInPlace(got) => {
                                if got < step {
                                    dst.zero_volatile(done + got, step - got)?;
                                }
                            }
                            DmaReadOutcome::FallbackBytes(got) => {
                                let mut out = vec![0u8; total];
                                if done > 0 {
                                    dst.read_volatile_into(0, &mut out[..done])?;
                                }
                                let copy_len = got.len().min(step);
                                out[done..done + copy_len].copy_from_slice(&got[..copy_len]);
                                fallback_out = Some(out);
                            }
                        }
                    }
                    if let Some(pz) = handle.open_fence.pending_zero_offset {
                        let pz_chunk_end = ((pz / CHUNK_SIZE_BYTES as u64) + 1)
                            .saturating_mul(CHUNK_SIZE_BYTES as u64);
                        let mask_start = pz.max(file_off);
                        let mask_end = (file_off + step as u64).min(pz_chunk_end);
                        if mask_end > mask_start {
                            let from = done + (mask_start - file_off) as usize;
                            let to = done + (mask_end - file_off) as usize;
                            if let Some(ref mut out) = fallback_out {
                                out[from..to].fill(0);
                            } else {
                                dst.zero_volatile(from, to - from)?;
                            }
                        }
                    }
                    done += step;
                    continue;
                }

                let key = L1BlockKey {
                    inode_id: ino,
                    data_generation: handle.open_data_generation,
                    chunk_idx,
                    block_idx,
                };
                if let Some(hit) = l1.get_block(key) {
                    let avail = hit.len().saturating_sub(in_block_off).min(step);
                    if let Some(ref mut out) = fallback_out {
                        if avail > 0 {
                            out[done..done + avail]
                                .copy_from_slice(&hit[in_block_off..in_block_off + avail]);
                        }
                        if avail < step {
                            out[done + avail..done + step].fill(0);
                        }
                    } else {
                        if avail > 0 {
                            dst.write_volatile_from(
                                done,
                                &hit[in_block_off..in_block_off + avail],
                            )?;
                        }
                        if avail < step {
                            dst.zero_volatile(done + avail, step - avail)?;
                        }
                    }
                    done += step;
                    continue;
                }

                // L1 miss: compute full valid block length for cache-consistent population.
                let block_file_start =
                    u64::from(chunk_idx) * CHUNK_SIZE_BYTES as u64 + block_in_chunk_off as u64;
                let block_valid_len = file_size
                    .saturating_sub(block_file_start)
                    .min(L1_BLOCK_SIZE_BYTES as u64) as usize;
                let is_full_block_window = in_block_off == 0 && step == block_valid_len;

                if let Some(ref mut out) = fallback_out {
                    let mut fetched = file_io::read_chunk_with_refresh(
                        &self.router,
                        &self.pool,
                        &handle.open_attr,
                        &handle.open_fence,
                        chunk_idx,
                        block_in_chunk_off as u32,
                        block_valid_len as u32,
                    )
                    .await?;
                    if fetched.len() < block_valid_len {
                        fetched.resize(block_valid_len, 0);
                    }
                    if !fetched.is_empty()
                        && self.session.local_writer_count(ino) == 0
                        && self.coherence.last_mutation_epoch(ino) <= handle.open_coherence_epoch
                    {
                        let _ = l1.put_block(key, &fetched);
                    }
                    let avail = fetched.len().saturating_sub(in_block_off).min(step);
                    if avail > 0 {
                        out[done..done + avail]
                            .copy_from_slice(&fetched[in_block_off..in_block_off + avail]);
                    }
                    done += step;
                    continue;
                }

                let sub_dst = dst.subslice(done, step)?;
                match file_io::read_chunk_into_dma_with_refresh(
                    &self.router,
                    &self.pool,
                    &handle.open_attr,
                    &handle.open_fence,
                    chunk_idx,
                    chunk_off,
                    sub_dst.clone(),
                )
                .await?
                {
                    DmaReadOutcome::DirectInPlace(got) => {
                        if got < step {
                            dst.zero_volatile(done + got, step - got)?;
                        }
                        if is_full_block_window
                            && step > 0
                            && !sub_dst.has_unfenced_peers()
                            && self.session.local_writer_count(ino) == 0
                            && self.coherence.last_mutation_epoch(ino)
                                <= handle.open_coherence_epoch
                        {
                            let block_bytes = sub_dst.to_vec_volatile();
                            let _ = l1.put_block(key, &block_bytes);
                        }
                    }
                    DmaReadOutcome::FallbackBytes(mut got) => {
                        let mut out = vec![0u8; total];
                        if done > 0 {
                            dst.read_volatile_into(0, &mut out[..done])?;
                        }
                        let copy_len = got.len().min(step);
                        out[done..done + copy_len].copy_from_slice(&got[..copy_len]);
                        if is_full_block_window
                            && step > 0
                            && self.session.local_writer_count(ino) == 0
                            && self.coherence.last_mutation_epoch(ino)
                                <= handle.open_coherence_epoch
                        {
                            if got.len() < step {
                                got.resize(step, 0);
                            }
                            let _ = l1.put_block(key, &got[..step]);
                        }
                        fallback_out = Some(out);
                    }
                }
                done += step;
            }
            Ok(())
        }
        .await;

        let drain_res = file_io::drain_unfenced_if_direct_sdk(self.router.transport(), &dst).await;
        loop_res?;
        drain_res?;
        match fallback_out {
            Some(bytes) => Ok(DmaReadOutcome::FallbackBytes(bytes)),
            None => Ok(DmaReadOutcome::DirectInPlace(total)),
        }
    }

    /// Zero-copy DMA read landing bytes directly into `dst` (`/dev/shm` Read slab) on the primary
    /// replica path with `0` intermediate `Vec<u8>` copies (`ADR-0004`, `ADR-0015`).
    pub async fn pread_into_dma(
        &self,
        inode_id: InodeId,
        offset: u64,
        dst: ExternalRmaSlice,
    ) -> Result<DmaReadOutcome> {
        if dst.is_empty() {
            return Ok(DmaReadOutcome::DirectInPlace(0));
        }
        if let Some(st) = self.session.get_inode_state(inode_id)
            && let Some(ref buf) = st.buffered_small
        {
            let start = (offset as usize).min(buf.len());
            let end = (offset as usize).saturating_add(dst.len()).min(buf.len());
            if end > start {
                dst.write_volatile_from(0, &buf[start..end])?;
            }
            return Ok(DmaReadOutcome::DirectInPlace(end - start));
        }

        let ga = self.getattr(inode_id).await?;
        let attr = ga.attr;
        let fence = ga.truncate_fence;

        let effective_size = match self.session.get_inode_state(inode_id) {
            Some(local) if local.attr.truncate_seq == attr.truncate_seq => {
                attr.size.max(local.persisted_size)
            }
            _ => attr.size,
        };

        if offset >= effective_size {
            return Ok(DmaReadOutcome::DirectInPlace(0));
        }
        let read_end = offset.saturating_add(dst.len() as u64).min(effective_size);
        let total = (read_end - offset) as usize;

        let mut fallback_out: Option<Vec<u8>> = None;
        let mut done = 0usize;
        let loop_res: Result<()> = async {
            while done < total {
                let file_off = offset + done as u64;
                let chunk_idx = (file_off / CHUNK_SIZE_BYTES as u64) as u32;
                let chunk_off = (file_off % CHUNK_SIZE_BYTES as u64) as u32;
                let step = (total - done).min(CHUNK_SIZE_BYTES - chunk_off as usize);

                if !attr.alloc_map.is_allocated(chunk_idx) {
                    if let Some(ref mut out) = fallback_out {
                        out[done..done + step].fill(0);
                    } else {
                        dst.zero_volatile(done, step)?;
                    }
                    done += step;
                    continue;
                }

                if let Some(ref mut out) = fallback_out {
                    let got = file_io::read_chunk_with_refresh(
                        &self.router,
                        &self.pool,
                        &attr,
                        &fence,
                        chunk_idx,
                        chunk_off,
                        step as u32,
                    )
                    .await?;
                    let copy_len = got.len().min(step);
                    out[done..done + copy_len].copy_from_slice(&got[..copy_len]);
                    done += step;
                    continue;
                }

                let sub_dst = dst.subslice(done, step)?;
                match file_io::read_chunk_into_dma_with_refresh(
                    &self.router,
                    &self.pool,
                    &attr,
                    &fence,
                    chunk_idx,
                    chunk_off,
                    sub_dst,
                )
                .await?
                {
                    DmaReadOutcome::DirectInPlace(got) => {
                        if got < step {
                            dst.zero_volatile(done + got, step - got)?;
                        }
                    }
                    DmaReadOutcome::FallbackBytes(got) => {
                        let mut out = vec![0u8; total];
                        if done > 0 {
                            dst.read_volatile_into(0, &mut out[..done])?;
                        }
                        let copy_len = got.len().min(step);
                        out[done..done + copy_len].copy_from_slice(&got[..copy_len]);
                        fallback_out = Some(out);
                    }
                }
                done += step;
            }

            if let Some(pz) = fence.pending_zero_offset {
                let pz_chunk_end =
                    ((pz / CHUNK_SIZE_BYTES as u64) + 1).saturating_mul(CHUNK_SIZE_BYTES as u64);
                let mask_start = pz.max(offset);
                let mask_end = read_end.min(pz_chunk_end);
                if mask_end > mask_start {
                    let from = (mask_start - offset) as usize;
                    let to = (mask_end - offset) as usize;
                    if let Some(ref mut out) = fallback_out {
                        out[from..to].fill(0);
                    } else {
                        dst.zero_volatile(from, to - from)?;
                    }
                }
            }
            Ok(())
        }
        .await;

        let drain_res = file_io::drain_unfenced_if_direct_sdk(self.router.transport(), &dst).await;
        loop_res?;
        drain_res?;
        match fallback_out {
            Some(bytes) => Ok(DmaReadOutcome::FallbackBytes(bytes)),
            None => Ok(DmaReadOutcome::DirectInPlace(total)),
        }
    }

    /// Zero-copy DMA sealed snapshot read (used by `UsrbioClientBridge` for handleless reads).
    #[allow(clippy::too_many_arguments)]
    pub async fn pread_sealed_with_l1_into_dma(
        &self,
        attr: &InodeAttr,
        fence: &InodeTruncateFence,
        writer_count: u32,
        snapshot_coherence_epoch: u64,
        offset: u64,
        dst: ExternalRmaSlice,
    ) -> Result<DmaReadOutcome> {
        let synthetic_fh = FileHandle {
            inode_id: attr.inode_id,
            handle_id: 0,
            writable: false,
            write_mode: WriteBufferMode::None,
            open_data_generation: attr.data_generation,
            open_writer_count: writer_count,
            open_coherence_epoch: snapshot_coherence_epoch,
            open_attr: attr.clone(),
            open_fence: fence.clone(),
        };
        self.pread_handle_into_dma(&synthetic_fh, offset, dst).await
    }

    // =========================================================================
    // M5 Multi-Raft Sharding, Directory Split, Quota, Trash & Fsck Admin APIs
    // =========================================================================

    pub async fn get_shard_map(&self) -> Result<BTreeMap<HomeShardId, Vec<EndpointAddr>>> {
        self.router.refresh_shard_map().await
    }

    /// Registers a `NamespaceGroup` shard using explicit control-plane credentials
    /// (`ClusterNode`, `OperatorAdmin`, or `BreakGlassAdmin`).
    pub async fn register_shard_with_auth(
        &self,
        shard_id: HomeShardId,
        endpoints: Vec<String>,
        role: zulufs_common::ControlAuthRole,
        secret: &[u8; 32],
    ) -> Result<()> {
        let resp: PlacementGetShardMapResp = self
            .router
            .call_meta_authenticated(
                true,
                RpcOpCode::PlacementRegisterShard,
                true,
                role,
                secret,
                &PlacementRegisterShardReq {
                    shard_id,
                    endpoints,
                },
            )
            .await?;
        let _ = self.router.apply_shard_map(resp);
        Ok(())
    }

    /// Registers a `NamespaceGroup` shard using the in-process default `OperatorAdmin` secret;
    /// clusters configured with custom secrets should use [`Self::register_shard_with_auth`].
    pub async fn register_shard(
        &self,
        shard_id: HomeShardId,
        endpoints: Vec<String>,
    ) -> Result<()> {
        let secret = zulufs_common::default_admin_auth_secret();
        self.register_shard_with_auth(
            shard_id,
            endpoints,
            zulufs_common::ControlAuthRole::OperatorAdmin,
            &secret,
        )
        .await
    }

    pub async fn get_dir_meta(&self, dir_ino: InodeId) -> Result<DirMeta> {
        self.router.get_or_fetch_dir_meta(dir_ino, true).await
    }

    pub async fn pre_shard_dir_with_auth(
        &self,
        dir_ino: InodeId,
        shard_ids: Vec<HomeShardId>,
        role: zulufs_common::ControlAuthRole,
        secret: &[u8; 32],
    ) -> Result<DirMeta> {
        let req = PreShardDirReq { dir_ino, shard_ids };
        let dir_meta = match self
            .router
            .call_meta_shard_authenticated::<_, zulufs_common::GetDirMetaResp>(
                dir_ino.home_shard(),
                RpcOpCode::NsPreShardDirV2,
                true,
                role,
                secret,
                &req,
            )
            .await
        {
            Ok(resp) => resp.dir_meta,
            Err(ZulufsError::UnsupportedOperation(_)) => {
                let v1: zulufs_common::GetDirMetaV1Resp = self
                    .router
                    .call_meta_shard_authenticated(
                        dir_ino.home_shard(),
                        RpcOpCode::NsPreShardDir,
                        true,
                        role,
                        secret,
                        &req,
                    )
                    .await?;
                v1.dir_meta.into()
            }
            Err(ZulufsError::InvalidArgument(ref msg))
                if msg.contains("unknown op_code")
                    || msg.contains("unsupported MetaServer RPC op_code") =>
            {
                let v1: zulufs_common::GetDirMetaV1Resp = self
                    .router
                    .call_meta_shard_authenticated(
                        dir_ino.home_shard(),
                        RpcOpCode::NsPreShardDir,
                        true,
                        role,
                        secret,
                        &req,
                    )
                    .await?;
                v1.dir_meta.into()
            }
            Err(other) => return Err(other),
        };
        self.router.invalidate_dir_meta(dir_ino);
        Ok(dir_meta)
    }

    pub async fn pre_shard_dir(
        &self,
        dir_ino: InodeId,
        shard_ids: Vec<HomeShardId>,
    ) -> Result<DirMeta> {
        let secret = zulufs_common::default_admin_auth_secret();
        self.pre_shard_dir_with_auth(
            dir_ino,
            shard_ids,
            zulufs_common::ControlAuthRole::OperatorAdmin,
            &secret,
        )
        .await
    }

    pub async fn split_dir_subrange_with_auth(
        &self,
        dir_ino: InodeId,
        dest_shard: HomeShardId,
        role: zulufs_common::ControlAuthRole,
        secret: &[u8; 32],
    ) -> Result<SplitDirSubrangeResp> {
        let req = SplitDirSubrangeReq {
            dir_ino,
            dest_shard,
        };
        let resp: SplitDirSubrangeResp = match self
            .router
            .call_meta_shard_authenticated::<_, SplitDirSubrangeResp>(
                dir_ino.home_shard(),
                RpcOpCode::NsSplitDirSubrangeV2,
                true,
                role,
                secret,
                &req,
            )
            .await
        {
            Ok(r) => r,
            Err(ZulufsError::UnsupportedOperation(_)) => {
                let v1: zulufs_common::SplitDirSubrangeV1Resp = self
                    .router
                    .call_meta_shard_authenticated(
                        dir_ino.home_shard(),
                        RpcOpCode::NsSplitDirSubrange,
                        true,
                        role,
                        secret,
                        &req,
                    )
                    .await?;
                SplitDirSubrangeResp {
                    dir_meta: v1.dir_meta.into(),
                    migrated_entries: v1.migrated_entries,
                }
            }
            Err(ZulufsError::InvalidArgument(ref msg))
                if msg.contains("unknown op_code")
                    || msg.contains("unsupported MetaServer RPC op_code") =>
            {
                let v1: zulufs_common::SplitDirSubrangeV1Resp = self
                    .router
                    .call_meta_shard_authenticated(
                        dir_ino.home_shard(),
                        RpcOpCode::NsSplitDirSubrange,
                        true,
                        role,
                        secret,
                        &req,
                    )
                    .await?;
                SplitDirSubrangeResp {
                    dir_meta: v1.dir_meta.into(),
                    migrated_entries: v1.migrated_entries,
                }
            }
            Err(other) => return Err(other),
        };
        self.router.invalidate_dir_meta(dir_ino);
        Ok(resp)
    }

    pub async fn split_dir_subrange(
        &self,
        dir_ino: InodeId,
        dest_shard: HomeShardId,
    ) -> Result<SplitDirSubrangeResp> {
        let secret = zulufs_common::default_admin_auth_secret();
        self.split_dir_subrange_with_auth(
            dir_ino,
            dest_shard,
            zulufs_common::ControlAuthRole::OperatorAdmin,
            &secret,
        )
        .await
    }

    pub async fn set_dir_quota_with_auth(
        &self,
        dir_ino: InodeId,
        max_bytes: u64,
        max_inodes: u64,
        role: zulufs_common::ControlAuthRole,
        secret: &[u8; 32],
    ) -> Result<DirQuota> {
        self.router
            .call_meta_shard_authenticated(
                dir_ino.home_shard(),
                RpcOpCode::NsSetDirQuota,
                true,
                role,
                secret,
                &SetDirQuotaReq {
                    dir_ino,
                    max_bytes,
                    max_inodes,
                },
            )
            .await
    }

    pub async fn set_dir_quota(
        &self,
        dir_ino: InodeId,
        max_bytes: u64,
        max_inodes: u64,
    ) -> Result<DirQuota> {
        let secret = zulufs_common::default_admin_auth_secret();
        self.set_dir_quota_with_auth(
            dir_ino,
            max_bytes,
            max_inodes,
            zulufs_common::ControlAuthRole::OperatorAdmin,
            &secret,
        )
        .await
    }

    pub async fn get_dir_quota_with_auth(
        &self,
        dir_ino: InodeId,
        role: zulufs_common::ControlAuthRole,
        secret: &[u8; 32],
    ) -> Result<Option<DirQuota>> {
        let resp: GetDirQuotaResp = self
            .router
            .call_meta_shard_authenticated(
                dir_ino.home_shard(),
                RpcOpCode::NsGetDirQuota,
                false,
                role,
                secret,
                &GetDirQuotaReq { dir_ino },
            )
            .await?;
        Ok(resp.quota)
    }

    pub async fn get_dir_quota(&self, dir_ino: InodeId) -> Result<Option<DirQuota>> {
        let secret = zulufs_common::default_admin_auth_secret();
        self.get_dir_quota_with_auth(
            dir_ino,
            zulufs_common::ControlAuthRole::OperatorAdmin,
            &secret,
        )
        .await
    }

    pub async fn list_trash_with_auth(
        &self,
        shard: HomeShardId,
        role: zulufs_common::ControlAuthRole,
        secret: &[u8; 32],
    ) -> Result<ListTrashResp> {
        match self
            .router
            .call_meta_shard_authenticated(
                shard,
                RpcOpCode::NsListTrashV2,
                false,
                role,
                secret,
                &ListTrashReq {},
            )
            .await
        {
            Ok(resp) => Ok(resp),
            Err(ZulufsError::UnsupportedOperation(_)) => {
                let v1: zulufs_common::ListTrashV1Resp = self
                    .router
                    .call_meta_shard_authenticated(
                        shard,
                        RpcOpCode::NsListTrash,
                        false,
                        role,
                        secret,
                        &ListTrashReq {},
                    )
                    .await?;
                Ok(v1.into())
            }
            Err(ZulufsError::InvalidArgument(msg)) if msg.contains("unknown op_code") => {
                let v1: zulufs_common::ListTrashV1Resp = self
                    .router
                    .call_meta_shard_authenticated(
                        shard,
                        RpcOpCode::NsListTrash,
                        false,
                        role,
                        secret,
                        &ListTrashReq {},
                    )
                    .await?;
                Ok(v1.into())
            }
            Err(e) => Err(e),
        }
    }

    pub async fn list_trash(&self, shard: HomeShardId) -> Result<ListTrashResp> {
        let secret = zulufs_common::default_admin_auth_secret();
        self.list_trash_with_auth(
            shard,
            zulufs_common::ControlAuthRole::OperatorAdmin,
            &secret,
        )
        .await
    }

    pub async fn restore_trash_with_auth(
        &self,
        shard: HomeShardId,
        op_id: u64,
        role: zulufs_common::ControlAuthRole,
        secret: &[u8; 32],
    ) -> Result<InodeId> {
        let rec: zulufs_common::TrashRecord = match self
            .router
            .call_meta_shard_authenticated(
                shard,
                RpcOpCode::NsRestoreTrashV2,
                true,
                role,
                secret,
                &RestoreTrashReq { op_id },
            )
            .await
        {
            Ok(resp) => resp,
            Err(ZulufsError::UnsupportedOperation(_)) => {
                let v1: zulufs_common::TrashRecordV1 = self
                    .router
                    .call_meta_shard_authenticated(
                        shard,
                        RpcOpCode::NsRestoreTrash,
                        true,
                        role,
                        secret,
                        &RestoreTrashReq { op_id },
                    )
                    .await?;
                v1.into()
            }
            Err(ZulufsError::InvalidArgument(msg)) if msg.contains("unknown op_code") => {
                let v1: zulufs_common::TrashRecordV1 = self
                    .router
                    .call_meta_shard_authenticated(
                        shard,
                        RpcOpCode::NsRestoreTrash,
                        true,
                        role,
                        secret,
                        &RestoreTrashReq { op_id },
                    )
                    .await?;
                v1.into()
            }
            Err(e) => return Err(e),
        };
        self.router.invalidate_dir_meta(rec.original_parent);
        self.coherence
            .on_entry_created(
                MutationOrigin::Usrbio,
                rec.original_parent,
                &rec.original_name,
                rec.inode_id,
                false,
            )
            .await;
        Ok(rec.inode_id)
    }

    pub async fn restore_trash(&self, shard: HomeShardId, op_id: u64) -> Result<InodeId> {
        let secret = zulufs_common::default_admin_auth_secret();
        self.restore_trash_with_auth(
            shard,
            op_id,
            zulufs_common::ControlAuthRole::OperatorAdmin,
            &secret,
        )
        .await
    }

    pub async fn purge_trash_with_auth(
        &self,
        shard: HomeShardId,
        op_id: Option<u64>,
        role: zulufs_common::ControlAuthRole,
        secret: &[u8; 32],
    ) -> Result<u64> {
        let resp: PurgeTrashResp = self
            .router
            .call_meta_shard_authenticated(
                shard,
                RpcOpCode::NsPurgeTrash,
                true,
                role,
                secret,
                &PurgeTrashReq { op_id },
            )
            .await?;
        Ok(resp.purged)
    }

    pub async fn purge_trash(&self, shard: HomeShardId, op_id: Option<u64>) -> Result<u64> {
        let secret = zulufs_common::default_admin_auth_secret();
        self.purge_trash_with_auth(
            shard,
            op_id,
            zulufs_common::ControlAuthRole::OperatorAdmin,
            &secret,
        )
        .await
    }

    pub async fn list_inodes_with_auth(
        &self,
        shard: HomeShardId,
        role: zulufs_common::ControlAuthRole,
        secret: &[u8; 32],
    ) -> Result<ListInodesResp> {
        self.router
            .call_meta_shard_authenticated(
                shard,
                RpcOpCode::NsListInodes,
                false,
                role,
                secret,
                &ListInodesReq {},
            )
            .await
    }

    pub async fn list_inodes(&self, shard: HomeShardId) -> Result<ListInodesResp> {
        let secret = zulufs_common::default_admin_auth_secret();
        self.list_inodes_with_auth(
            shard,
            zulufs_common::ControlAuthRole::OperatorAdmin,
            &secret,
        )
        .await
    }
}

#[cfg(test)]
mod split_retry_tests {
    use super::*;
    use bytes::Bytes;
    use std::future::Future;
    use std::pin::Pin;
    use zulufs_common::{
        ChainTable, DirMeta, DirectoryPartitionRange, GetChainTableResp, GetDirMetaResp,
        PlacementGetShardMapResp, SessionHeartbeatResp, SessionHeartbeatV2Resp,
    };
    use zulufs_transport::{RpcContext, RpcHandler, TcpTransport};

    struct AlwaysStaleSplitMockMeta {
        ep_str: parking_lot::RwLock<String>,
    }

    impl RpcHandler for AlwaysStaleSplitMockMeta {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            _payload: Bytes,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
            let ep = self.ep_str.read().clone();
            Box::pin(async move {
                match RpcOpCode::from_u16(ctx.header.op_code) {
                    Some(RpcOpCode::PlacementGetChainTable) => {
                        zulufs_common::encode_compact_bytes(&GetChainTableResp {
                            chain_table: ChainTable::default(),
                            active_alloc_view_id: 0,
                        })
                    }
                    Some(RpcOpCode::PlacementGetShardMap) => {
                        let mut shard_routes = BTreeMap::new();
                        shard_routes.insert(HomeShardId(0), vec![ep]);
                        zulufs_common::encode_compact_bytes(&PlacementGetShardMapResp {
                            shard_routes,
                        })
                    }
                    Some(RpcOpCode::NsSessionHeartbeat) => {
                        zulufs_common::encode_compact_bytes(&SessionHeartbeatResp {
                            heartbeat_seq: 1,
                        })
                    }
                    Some(RpcOpCode::NsSessionHeartbeatV2) => {
                        zulufs_common::encode_compact_bytes(&SessionHeartbeatV2Resp {
                            heartbeat_seq: 1,
                            fenced_inodes: Vec::new(),
                        })
                    }
                    Some(RpcOpCode::NsGetDirMeta) => {
                        let dm = DirMeta::single_partition(
                            InodeId::ROOT,
                            DirectoryPartitionRange::new(0, u16::MAX, HomeShardId(0), 1).unwrap(),
                        );
                        zulufs_common::encode_compact_bytes(&zulufs_common::GetDirMetaV1Resp {
                            dir_meta: zulufs_common::DirMetaV1::from(&dm),
                        })
                    }
                    Some(RpcOpCode::NsGetDirMetaV2) => {
                        let dm = DirMeta::single_partition(
                            InodeId::ROOT,
                            DirectoryPartitionRange::new(0, u16::MAX, HomeShardId(0), 1).unwrap(),
                        );
                        zulufs_common::encode_compact_bytes(&GetDirMetaResp {
                            dir_meta: dm,
                            parent_gen: 0,
                        })
                    }
                    Some(RpcOpCode::NsCreate) => {
                        let attr = InodeAttr {
                            inode_id: InodeId::new(HomeShardId(0), 42).unwrap(),
                            file_type: FileType::Regular,
                            mode: 0o644,
                            uid: 0,
                            gid: 0,
                            nlink: 1,
                            size: 0,
                            atime_ns: 0,
                            mtime_ns: 0,
                            ctime_ns: 0,
                            durability: zulufs_common::DurabilityPolicy::DurableCraq3,
                            data_generation: 2,
                            truncate_seq: 0,
                            pending_zero_offset: None,
                            stripe_seed: zulufs_common::StripeSeed::default(),
                            has_stripe_overrides: false,
                            symlink_target: None,
                            quota_root_ino: None,
                            alloc_map: zulufs_common::ChunkAllocMap::default(),
                        };
                        zulufs_common::encode_compact_bytes(&OpenFileResp {
                            attr,
                            alloc_map: zulufs_common::ChunkAllocMap::default(),
                            truncate_fence: InodeTruncateFence::default(),
                            write_mode: WriteBufferMode::DirectUnbuffered,
                            writer_count: 1,
                            dir_partition_epoch: 1,
                        })
                    }
                    Some(RpcOpCode::NsCloseFile) | Some(RpcOpCode::NsCloseFilePendingTrim) => {
                        Ok(Bytes::new())
                    }
                    Some(RpcOpCode::NsUnlink) => {
                        let req: UnlinkReq = zulufs_common::decode_compact(&_payload)?;
                        if req.name == "fail_perm.tmp" {
                            Err(ZulufsError::PermissionDenied("unlink denied".into()))
                        } else {
                            Err(ZulufsError::StaleDirPartitionEpoch {
                                expected: 2,
                                actual: 1,
                            })
                        }
                    }
                    Some(RpcOpCode::NsUnlinkChecked) => {
                        let req: CheckedUnlinkReq = zulufs_common::decode_compact(&_payload)?;
                        if req.req.name == "fail_perm.tmp" {
                            Err(ZulufsError::PermissionDenied("unlink denied".into()))
                        } else {
                            Err(ZulufsError::StaleDirPartitionEpoch {
                                expected: 2,
                                actual: 1,
                            })
                        }
                    }
                    Some(RpcOpCode::NsRmdir | RpcOpCode::NsRename) => {
                        Err(ZulufsError::StaleDirPartitionEpoch {
                            expected: 2,
                            actual: 1,
                        })
                    }
                    other => Err(ZulufsError::InvalidArgument(format!(
                        "unexpected mock op: {other:?}"
                    ))),
                }
            })
        }
    }

    #[tokio::test]
    async fn unlink_rmdir_and_rename_return_busy_instead_of_false_ok_on_exhausted_split_retries() {
        let tcp = TcpTransport::new();
        let handler = Arc::new(AlwaysStaleSplitMockMeta {
            ep_str: parking_lot::RwLock::new(String::new()),
        });
        let ep = tcp
            .bind_and_serve("127.0.0.1:0", Arc::clone(&handler) as _, None)
            .await
            .expect("bind mock meta");
        *handler.ep_str.write() = ep.as_str().to_owned();

        let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![ep]))
            .await
            .expect("connect client");

        // Exhaust `max_attempts = 4` well before `split_timeout = 20s`:
        // MUST return `Err(ZulufsError::Busy(_))` instead of silently succeeding with `Ok(())`!
        let unlink_err = client
            .unlink_with_retry_budget(
                InodeId::ROOT,
                "ghost.bin",
                None,
                MutationOrigin::Usrbio,
                4,
                Duration::from_secs(20),
            )
            .await
            .expect_err("exhausted unlink split retries must not return Ok(())");
        assert!(
            matches!(unlink_err, ZulufsError::Busy(_)),
            "expected Busy, got {unlink_err:?}"
        );

        let rmdir_err = client
            .rmdir_with_retry_budget(
                InodeId::ROOT,
                "ghost_dir",
                None,
                MutationOrigin::Usrbio,
                4,
                Duration::from_secs(20),
            )
            .await
            .expect_err("exhausted rmdir split retries must not return Ok(())");
        assert!(
            matches!(rmdir_err, ZulufsError::Busy(_)),
            "expected Busy, got {rmdir_err:?}"
        );

        let rename_err = client
            .rename_with_retry_budget(
                InodeId::ROOT,
                "src.bin",
                InodeId::ROOT,
                "dst.bin",
                None,
                MutationOrigin::Usrbio,
                4,
                Duration::from_secs(20),
            )
            .await
            .expect_err("exhausted rename split retries must not return Ok(())");
        assert!(
            matches!(rename_err, ZulufsError::Busy(_)),
            "expected Busy, got {rename_err:?}"
        );

        // `CheckpointWriter::abort` MUST release its local writer handle AND surface `.tmp`
        // `NsUnlink` errors without emitting a false `CoherenceBus` removal!
        let cw = client
            .create_checkpoint_writer(InodeId::ROOT, "fail_perm.tmp", 0o644, Some(4096), 2)
            .await
            .expect("create mock ckpt writer");
        let tmp_ino = cw.inode_id();
        let pre_epoch = client.coherence().current_epoch();
        let abort_err = cw
            .abort()
            .await
            .expect_err("failed .tmp unlink on abort must surface error");
        assert!(matches!(abort_err, ZulufsError::PermissionDenied(_)));
        assert_eq!(client.session().local_writer_count(tmp_ino), 0);
        assert_eq!(
            client.coherence().current_epoch(),
            pre_epoch,
            "failed .tmp unlink must not emit false CoherenceBus entry-removed invalidation"
        );

        client.shutdown();
        tcp.shutdown();
    }
}
