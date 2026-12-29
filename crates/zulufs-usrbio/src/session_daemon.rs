//! Layer-2 Mount Daemon USRBIO server: per-session `0600` `/dev/shm` isolation, `EPOLLHUP`/EOF
//! instant crash cleanup, multi-peer watermarked `QuarantineQueue` + `DualModeTransport` drain,
//! `SCM_RIGHTS` standby pre-warm & cutover handoff foundation (`ADR-0004`, `ADR-0007`).

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::os::fd::AsRawFd;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering, fence};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::io::Interest;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use zulufs_common::{
    InodeAttr, InodeId, KvNamespaceId, Result, ZulufsError, ephemeral_block_xxh3_64,
};
use zulufs_transport::{DualModeTransport, EndpointAddr};

use crate::quarantine::UsrbioQuarantineQueue;
use crate::ring_abi::{
    CqEntry, NO_SLAB_INDEX, RING_FLAG_DAEMON_UPGRADING, RING_FLAG_SESSION_CLOSED, ReadRangeSpec,
    ShmLayout, ShmRegion, SlabToken, SqEntry, UsrbioOp, default_shm_dir, error_to_errno,
};
use crate::scm_rights::{
    HandoffBoundListenerMeta, HandoffSessionCursor, HandshakeReq, HandshakeResp,
    PrewarmSessionMeta, SessionRingConfig, configure_socket_nosigpipe, recv_framed_with_fd,
    recv_with_fd, ring_doorbell_nonblocking, send_framed_with_fd, send_with_fd, set_cloexec,
};
use crate::session_client::{
    ReadRangeItem, UsrbioCreatePayload, UsrbioMkdirPayload, UsrbioOpenPayload,
    UsrbioSealRenamePayload, UsrbioTruncatePayload, UsrbioTwoPathPayload,
};
use crate::slab_lease::{SlabAllocator, SlabLease, SlabPoolKind};

static NEXT_USRBIO_SESSION_ID: AtomicU64 = AtomicU64::new(1);
static NEXT_USRBIO_TASK_ID: AtomicU64 = AtomicU64::new(1);

async fn send_with_fd_async(
    stream: &UnixStream,
    payload: &[u8],
    fd: Option<std::os::fd::RawFd>,
) -> Result<()> {
    loop {
        stream.writable().await?;
        let raw = stream.as_raw_fd();
        match stream.try_io(Interest::WRITABLE, || {
            send_with_fd(raw, payload, fd).map_err(|e| match e {
                ZulufsError::Io(ioe) => ioe,
                other => std::io::Error::other(other.to_string()),
            })
        }) {
            Ok(()) => return Ok(()),
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(e) => return Err(ZulufsError::Io(e)),
        }
    }
}

/// Per-session tenant isolation context cached strictly in daemon-private RAM (never re-read from SHM).
#[derive(Debug, Clone)]
pub struct SessionIsolationCtx {
    pub session_id: u64,
    pub client_pid: u32,
    pub mount_subpath: String,
    pub kv_namespace_id: KvNamespaceId,
    pub readonly: bool,
}

/// Request-scoped tracker recording every storage [`EndpointAddr`] touched BEFORE dispatching any
/// storage RPC (including hedged secondary replicas) so timeout/crash quarantine drains every peer.
#[derive(Clone, Default)]
pub struct ActivePeersTracker {
    peers: Arc<Mutex<Vec<EndpointAddr>>>,
}

impl ActivePeersTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_peer(&self, peer: EndpointAddr) {
        let mut g = self.peers.lock();
        if !g.contains(&peer) {
            g.push(peer);
        }
    }

    pub fn snapshot(&self) -> Vec<EndpointAddr> {
        self.peers.lock().clone()
    }
}

/// Decoded USRBIO request dispatched by [`UsrbioDaemon`] to a Layer-3/4 [`UsrbioBackend`].
#[derive(Debug, Clone)]
pub enum UsrbioRequest {
    Ping,
    Stat {
        path: String,
    },
    Mkdir {
        path: String,
        mode: u32,
    },
    Create {
        path: String,
        mode: u32,
        expected_size: Option<u64>,
    },
    Open {
        path: String,
        write: bool,
        trunc: bool,
    },
    Close {
        handle_id: u64,
    },
    Fsync {
        handle_id: u64,
    },
    PreadPath {
        path: String,
        offset: u64,
        len: usize,
    },
    PreadHandle {
        handle_id: u64,
        offset: u64,
        len: usize,
    },
    PwritePath {
        path: String,
        offset: u64,
        data: Vec<u8>,
    },
    PwriteHandle {
        handle_id: u64,
        offset: u64,
        data: Vec<u8>,
    },
    ReadRangesPath {
        items: Vec<ReadRangeItem>,
        total_slab_bytes: usize,
    },
    ReadRangesInode {
        specs: Vec<ReadRangeSpec>,
        total_slab_bytes: usize,
    },
    SealAndAtomicRename {
        handle_id: u64,
        tmp_path: String,
        dst_path: String,
    },
    Unlink {
        path: String,
    },
    Rmdir {
        path: String,
    },
    Rename {
        src: String,
        dst: String,
    },
    Symlink {
        target: String,
        link_path: String,
    },
    Readlink {
        path: String,
    },
    Link {
        src: String,
        dst: String,
    },
    Truncate {
        path: String,
        new_size: u64,
    },
    /// `256-bit` `Chunk KV` put (`kv_namespace_id` ALWAYS injected from daemon `SessionIsolationCtx`).
    ChunkKvPut {
        model_layout_salt: u64,
        prefix_hash_128: u128,
        replicas: u8,
        data: Vec<u8>,
    },
    /// `256-bit` `Chunk KV` get (`0` Write slab consumed — 24 B inline in `SqEntry`).
    ChunkKvGet {
        model_layout_salt: u64,
        prefix_hash_128: u128,
        max_len: usize,
        replicas: u8,
    },
    /// Batched `Chunk KV` get across multiple `128-bit` prefix hashes under one `model_layout_salt`.
    ChunkKvBatchGet {
        model_layout_salt: u64,
        prefix_hashes: Vec<u128>,
        max_item_len: usize,
        replicas: u8,
    },
    /// `256-bit` `Chunk KV` delete (`0` Write slab consumed — 24 B inline in `SqEntry`).
    ChunkKvDelete {
        model_layout_salt: u64,
        prefix_hash_128: u128,
        replicas: u8,
    },
}

impl UsrbioRequest {
    /// Returns `true` if executing this request mutates POSIX filesystem state or `Chunk KV`.
    pub fn is_mutating(&self) -> bool {
        match self {
            Self::Ping
            | Self::Stat { .. }
            | Self::Close { .. }
            | Self::PreadPath { .. }
            | Self::PreadHandle { .. }
            | Self::ReadRangesPath { .. }
            | Self::ReadRangesInode { .. }
            | Self::Readlink { .. }
            | Self::ChunkKvGet { .. }
            | Self::ChunkKvBatchGet { .. } => false,
            Self::Open { write, trunc, .. } => *write || *trunc,
            Self::Fsync { .. }
            | Self::Mkdir { .. }
            | Self::Create { .. }
            | Self::PwritePath { .. }
            | Self::PwriteHandle { .. }
            | Self::SealAndAtomicRename { .. }
            | Self::Unlink { .. }
            | Self::Rmdir { .. }
            | Self::Rename { .. }
            | Self::Symlink { .. }
            | Self::Link { .. }
            | Self::Truncate { .. }
            | Self::ChunkKvPut { .. }
            | Self::ChunkKvDelete { .. } => true,
        }
    }
}

/// Response returned by [`UsrbioBackend::handle_op`].
#[derive(Debug, Clone)]
pub enum UsrbioResponse {
    Empty,
    U64(u64),
    Bool(bool),
    Attr(InodeAttr),
    HandleAttr {
        handle_id: u64,
        attr: InodeAttr,
    },
    Sealed {
        inode_id: InodeId,
        size: u64,
    },
    Bytes(Vec<u8>),
    /// `Some(bytes)` on `ChunkKv` hit (`aux_flags = 1`) or `None` on `CacheMiss` (`aux_flags = 0`).
    OptionalBytes(Option<Vec<u8>>),
    Written(usize),
    Text(String),
}

/// Layer-2 backend trait implemented in Layer 3/4 (`zulufs-fuse` / `zulufs-cli`) over `ZulufsClient`.
pub trait UsrbioBackend: Send + Sync + 'static {
    fn handle_op<'a>(
        &'a self,
        ctx: &'a SessionIsolationCtx,
        req: UsrbioRequest,
        active_peers: ActivePeersTracker,
    ) -> Pin<Box<dyn Future<Output = Result<UsrbioResponse>> + Send + 'a>>;

    /// Async cleanup invoked after all in-flight tasks for `session_id` have stopped on close or
    /// `EPOLLHUP` worker death — closes leaked Meta `FileHandle`s and cleans per-session state (`P1-2`).
    fn on_session_closed<'a>(
        &'a self,
        session_id: u64,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
}

/// Configuration for [`UsrbioDaemon`].
#[derive(Debug, Clone)]
pub struct UsrbioDaemonConfig {
    pub socket_path: PathBuf,
    pub shm_dir: PathBuf,
    pub max_slab_size: u32,
    pub max_ring_capacity: u32,
    pub max_slabs_per_pool: u32,
    pub op_timeout: Duration,
}

impl UsrbioDaemonConfig {
    pub fn new(socket_path: PathBuf) -> Self {
        Self {
            socket_path,
            shm_dir: default_shm_dir(),
            max_slab_size: 2 * 1024 * 1024,
            max_ring_capacity: 1024,
            max_slabs_per_pool: 64,
            op_timeout: Duration::from_secs(10),
        }
    }
}

struct DaemonCursors {
    sq_head: u64,
    cq_tail: u64,
    free_write_tail: u64,
    return_read_head: u64,
}

type InFlightTaskEntry = (JoinHandle<()>, Option<SlabLease>, ActivePeersTracker);
type InFlightTasksMap = Arc<Mutex<HashMap<u64, InFlightTaskEntry>>>;

struct ActiveSession {
    ctx: SessionIsolationCtx,
    ring_config: SessionRingConfig,
    shm: Arc<ShmRegion>,
    allocator: Arc<SlabAllocator>,
    cursors: Mutex<DaemonCursors>,
    in_flight_tasks: InFlightTasksMap,
    alive: AtomicBool,
    handoff_paused: AtomicBool,
    loop_paused: AtomicBool,
    handoff_frozen: AtomicBool,
    handoff_exit: AtomicBool,
    sock_fd: Mutex<Option<std::os::fd::RawFd>>,
    ring_notify: Notify,
}

impl ActiveSession {
    fn ring_client_doorbell(&self) {
        if let Some(fd) = *self.sock_fd.lock() {
            ring_doorbell_nonblocking(fd);
        }
    }

    fn push_free_write_token(&self, tok: SlabToken) {
        let mut c = self.cursors.lock();
        self.shm
            .write_free_write_token_volatile(c.free_write_tail, tok);
        c.free_write_tail = c.free_write_tail.wrapping_add(1);
        self.shm
            .free_write_tail()
            .store(c.free_write_tail, Ordering::Release);
        drop(c);
        fence(Ordering::SeqCst);
        if self.shm.client_sleeping().load(Ordering::Acquire) != 0 {
            self.ring_client_doorbell();
        }
    }

    fn post_cq_entry(&self, entry: CqEntry) {
        let mut c = self.cursors.lock();
        self.shm.write_cq_entry_volatile(c.cq_tail, entry);
        c.cq_tail = c.cq_tail.wrapping_add(1);
        self.shm.cq_tail().store(c.cq_tail, Ordering::Release);
        drop(c);
        fence(Ordering::SeqCst);
        if self.shm.client_sleeping().load(Ordering::Acquire) != 0 {
            self.ring_client_doorbell();
        }
    }

    fn drain_return_read_ring(&self) -> usize {
        let rr_tail = self.shm.return_read_tail().load(Ordering::Acquire);
        let mut c = self.cursors.lock();
        let avail = rr_tail.wrapping_sub(c.return_read_head);
        let max_rr = u64::from(self.shm.layout().return_read_ring_cap);
        let to_pop = avail.min(max_rr);
        let mut returned = 0usize;
        for _ in 0..to_pop {
            let tok = self.shm.read_return_read_token_volatile(c.return_read_head);
            c.return_read_head = c.return_read_head.wrapping_add(1);
            if self.allocator.complete_client_read_release(tok) {
                returned += 1;
            }
        }
        if to_pop > 0 {
            self.shm
                .return_read_head()
                .store(c.return_read_head, Ordering::Release);
        }
        returned
    }
}

#[derive(Debug, Clone)]
struct BoundListenerScope {
    enforced_mount_subpath: String,
    enforced_kv_namespace_id: KvNamespaceId,
    enforced_readonly: bool,
}

struct BoundListenerEntry {
    scope: BoundListenerScope,
    /// Cloned standard `UnixListener` (`FD_CLOEXEC`) keeping the original kernel listening socket
    /// inode (`S_IFSOCK`) open across `SIGHUP` cutover so standby adopts the exact same listening
    /// FD via `SCM_RIGHTS` (preserving single-file bind-mounted `<target_path>/usrbio.sock` inside
    /// running Pods without `ECONNREFUSED`), and enabling outgoing rollback if cutover aborts.
    std_listener: std::os::unix::net::UnixListener,
    accept_task: Option<JoinHandle<()>>,
}

/// Node-shared Mount Daemon USRBIO server managing per-session isolated `/dev/shm` rings.
pub struct UsrbioDaemon {
    config: UsrbioDaemonConfig,
    backend: Arc<dyn UsrbioBackend>,
    transport: Arc<DualModeTransport>,
    quarantine: Arc<UsrbioQuarantineQueue>,
    sessions: Arc<Mutex<HashMap<u64, Arc<ActiveSession>>>>,
    /// Standby-side pre-warmed `shm_fd` mappings keyed by `session_id` awaiting cutover (`ADR-0007`).
    prewarmed_shms: Mutex<HashMap<u64, (PrewarmSessionMeta, Arc<ShmRegion>)>>,
    /// Outgoing-side `session_id`s already exported during `export_sessions_for_prewarm`.
    exported_prewarm_ids: Mutex<HashSet<u64>>,
    upgrading: Arc<AtomicBool>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    accept_task: Mutex<Option<JoinHandle<()>>>,
    /// Per-Pod tenant-bound listeners whose sockets enforce daemon-side `mount_subpath` +
    /// `kv_namespace_id` regardless of untrusted client `HandshakeReq` values (`ADR-0005`).
    bound_listeners: Mutex<HashMap<PathBuf, BoundListenerEntry>>,
}

impl UsrbioDaemon {
    /// Starts a standby [`UsrbioDaemon`] that binds ZERO production listener sockets during
    /// the `Start-Before-Drain` pre-warm window so the outgoing daemon stays 100% live (`ADR-0007`).
    pub fn start_standby(
        config: UsrbioDaemonConfig,
        backend: Arc<dyn UsrbioBackend>,
        transport: Arc<DualModeTransport>,
    ) -> Arc<Self> {
        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        Arc::new(Self {
            config,
            backend,
            transport,
            quarantine: Arc::new(UsrbioQuarantineQueue::new()),
            sessions: Arc::new(Mutex::new(HashMap::new())),
            prewarmed_shms: Mutex::new(HashMap::new()),
            exported_prewarm_ids: Mutex::new(HashSet::new()),
            upgrading: Arc::new(AtomicBool::new(false)),
            shutdown_tx,
            accept_task: Mutex::new(None),
            bound_listeners: Mutex::new(HashMap::new()),
        })
    }

    /// Activates the primary UNIX domain socket listener on a standby daemon AFTER outgoing
    /// has stopped accepting new handshakes (`ADR-0007`).
    pub fn activate_listeners_after_cutover(self: &Arc<Self>) -> Result<()> {
        if self.accept_task.lock().is_some() {
            return Ok(());
        }
        if let Some(parent) = self.config.socket_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let _ = std::fs::remove_file(&self.config.socket_path);
        let listener = UnixListener::bind(&self.config.socket_path)?;
        set_cloexec(listener.as_raw_fd())?;

        let d = Arc::clone(self);
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = async { let _ = shutdown_rx.wait_for(|&sd| sd).await; } => break,
                    res = listener.accept() => {
                        match res {
                            Ok((stream, _addr)) => {
                                let d2 = Arc::clone(&d);
                                let sd_rx = shutdown_rx.clone();
                                tokio::spawn(async move {
                                    if let Err(err) = d2.handle_new_connection_with_scope(stream, sd_rx, None).await {
                                        tracing::debug!(error = %err, "USRBIO connection ended");
                                    }
                                });
                            }
                            Err(err) => {
                                tracing::warn!(error = %err, "USRBIO accept failed");
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                        }
                    }
                }
            }
        });
        *self.accept_task.lock() = Some(handle);
        Ok(())
    }

    /// Starts the UNIX domain socket USRBIO listener and background session loops.
    pub async fn start(
        config: UsrbioDaemonConfig,
        backend: Arc<dyn UsrbioBackend>,
        transport: Arc<DualModeTransport>,
    ) -> Result<Arc<Self>> {
        let daemon = Self::start_standby(config, backend, transport);
        daemon.activate_listeners_after_cutover()?;
        Ok(daemon)
    }

    /// Registers an additional CSI / per-Pod UNIX listener at `sock_path` whose handshakes
    /// unconditionally stamp `enforced_mount_subpath` and `enforced_kv_namespace_id` into
    /// daemon-private `SessionIsolationCtx` (ignoring untrusted client `HandshakeReq` values, `ADR-0005`).
    pub fn add_bound_listener(
        self: &Arc<Self>,
        sock_path: PathBuf,
        enforced_mount_subpath: String,
        enforced_kv_namespace_id: KvNamespaceId,
    ) -> Result<()> {
        self.add_bound_listener_with_readonly(
            sock_path,
            enforced_mount_subpath,
            enforced_kv_namespace_id,
            false,
        )
    }

    fn spawn_bound_listener_accept_task(
        self: &Arc<Self>,
        listener: UnixListener,
        scope: BoundListenerScope,
    ) -> JoinHandle<()> {
        let d = Arc::clone(self);
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = async { let _ = shutdown_rx.wait_for(|&sd| sd).await; } => break,
                    res = listener.accept() => {
                        match res {
                            Ok((stream, _addr)) => {
                                let d2 = Arc::clone(&d);
                                let sd_rx = shutdown_rx.clone();
                                let sc = scope.clone();
                                tokio::spawn(async move {
                                    if let Err(err) = d2
                                        .handle_new_connection_with_scope(stream, sd_rx, Some(sc))
                                        .await
                                    {
                                        tracing::debug!(error = %err, "USRBIO bound connection ended");
                                    }
                                });
                            }
                            Err(err) => {
                                tracing::warn!(error = %err, "USRBIO bound listener accept failed");
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                        }
                    }
                }
            }
        })
    }

    fn adopt_bound_listener_std(
        self: &Arc<Self>,
        sock_path: PathBuf,
        scope: BoundListenerScope,
        std_listener: std::os::unix::net::UnixListener,
    ) -> Result<()> {
        set_cloexec(std_listener.as_raw_fd())?;
        std_listener.set_nonblocking(true)?;
        let retained_listener = std_listener.try_clone()?;
        set_cloexec(retained_listener.as_raw_fd())?;
        retained_listener.set_nonblocking(true)?;
        let tokio_listener = UnixListener::from_std(std_listener)?;
        let handle = self.spawn_bound_listener_accept_task(tokio_listener, scope.clone());
        let entry = BoundListenerEntry {
            scope,
            std_listener: retained_listener,
            accept_task: Some(handle),
        };
        if let Some(old) = self.bound_listeners.lock().insert(sock_path, entry)
            && let Some(h) = old.accept_task
        {
            h.abort();
        }
        Ok(())
    }

    /// Registers an additional CSI / per-Pod UNIX listener at `sock_path` with daemon-enforced
    /// `enforced_mount_subpath`, `enforced_kv_namespace_id`, and `enforced_readonly` (`ADR-0005`).
    /// When `enforced_readonly` is `true`, all mutating POSIX and `Chunk KV` USRBIO operations
    /// fail immediately with `PermissionDenied` (`EACCES`).
    pub fn add_bound_listener_with_readonly(
        self: &Arc<Self>,
        sock_path: PathBuf,
        enforced_mount_subpath: String,
        enforced_kv_namespace_id: KvNamespaceId,
        enforced_readonly: bool,
    ) -> Result<()> {
        if let Some(parent) = sock_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let _ = std::fs::remove_file(&sock_path);
        let std_listener = std::os::unix::net::UnixListener::bind(&sock_path)?;
        if let Err(err) = set_cloexec(std_listener.as_raw_fd()) {
            let _ = std::fs::remove_file(&sock_path);
            return Err(err);
        }
        // Allow non-root Pod workloads to `connect(2)` via their bind-mounted `<target>/usrbio.sock`
        // while the parent host `pod_socket_dir` stays `0o700` to isolate host-side socket discovery.
        if let Err(err) = std::fs::set_permissions(
            &sock_path,
            std::os::unix::fs::PermissionsExt::from_mode(0o666),
        ) {
            let _ = std::fs::remove_file(&sock_path);
            return Err(ZulufsError::Io(err));
        }

        let scope = BoundListenerScope {
            enforced_mount_subpath,
            enforced_kv_namespace_id,
            enforced_readonly,
        };
        if let Err(err) = self.adopt_bound_listener_std(sock_path.clone(), scope, std_listener) {
            let _ = std::fs::remove_file(&sock_path);
            return Err(err);
        }
        Ok(())
    }

    /// Stops and unlinks a per-Pod bound USRBIO listener registered via [`Self::add_bound_listener`].
    pub fn remove_bound_listener(&self, sock_path: &std::path::Path) -> bool {
        let removed = self.bound_listeners.lock().remove(sock_path);
        let _ = std::fs::remove_file(sock_path);
        if let Some(entry) = removed {
            if let Some(handle) = entry.accept_task {
                handle.abort();
            }
            true
        } else {
            false
        }
    }

    /// Stops all per-Pod bound-listener accept tasks WITHOUT closing the retained listening FDs
    /// or unlinking socket paths so the kernel listen queue stays active while `SCM_RIGHTS`
    /// transfers each listening FD to standby (`ADR-0005`, `ADR-0007`).
    pub async fn pause_bound_listeners_for_handoff(&self) {
        let tasks: Vec<JoinHandle<()>> = {
            let mut map = self.bound_listeners.lock();
            map.values_mut()
                .filter_map(|entry| entry.accept_task.take())
                .collect()
        };
        for h in tasks {
            h.abort();
            let _ = h.await;
        }
    }

    /// Transfers every registered per-Pod bound listener's metadata and live listening `UnixListener`
    /// FD via `SCM_RIGHTS` over `standby_sock` without unlinking `sock_path` (`ADR-0005`, `ADR-0007`).
    pub fn handoff_bound_listeners(
        &self,
        standby_sock: &std::os::unix::net::UnixStream,
    ) -> Result<usize> {
        let snapshot: Vec<(HandoffBoundListenerMeta, std::os::unix::net::UnixListener)> = {
            let map = self.bound_listeners.lock();
            let mut out = Vec::with_capacity(map.len());
            for (path, entry) in map.iter() {
                let dup = entry.std_listener.try_clone()?;
                set_cloexec(dup.as_raw_fd())?;
                out.push((
                    HandoffBoundListenerMeta {
                        sock_path: path.clone(),
                        mount_subpath: entry.scope.enforced_mount_subpath.clone(),
                        kv_namespace_id: entry.scope.enforced_kv_namespace_id.0,
                        readonly: entry.scope.enforced_readonly,
                    },
                    dup,
                ));
            }
            out
        };
        let count = snapshot.len();
        send_framed_with_fd(
            standby_sock.as_raw_fd(),
            &(count as u32).to_le_bytes(),
            None,
        )?;
        for (meta, listener) in snapshot {
            let payload = zulufs_common::encode_compact(&meta)?;
            send_framed_with_fd(
                standby_sock.as_raw_fd(),
                &payload,
                Some(listener.as_raw_fd()),
            )?;
        }
        Ok(count)
    }

    /// Standby-side adopter for per-Pod bound UNIX listeners transferred via `SCM_RIGHTS`.
    /// Validates and stores each live listening `OwnedFd` in paused state (`accept_task: None`)
    /// WITHOUT calling `remove_file`, `UnixListener::bind`, or spawning accept loops yet, so
    /// standby never steals connections from the kernel listen queue if primary listener
    /// activation fails before `CUTOVER_OK` (`ADR-0005`, `ADR-0007`).
    ///
    /// Call [`Self::activate_bound_listeners_after_cutover`] once standby is ready to serve.
    pub fn adopt_bound_listeners_paused(
        &self,
        outgoing_sock: &std::os::unix::net::UnixStream,
    ) -> Result<usize> {
        let (cnt_bytes, _) = recv_framed_with_fd(outgoing_sock.as_raw_fd(), 64)?;
        if cnt_bytes.len() != 4 {
            return Err(ZulufsError::Codec("bad bound listener count frame".into()));
        }
        let count = u32::from_le_bytes(cnt_bytes.try_into().expect("4")) as usize;
        let mut staged: Vec<(PathBuf, BoundListenerEntry)> = Vec::with_capacity(count);
        for _ in 0..count {
            let (meta_bytes, fd_opt) = recv_framed_with_fd(outgoing_sock.as_raw_fd(), 64 * 1024)?;
            let meta: HandoffBoundListenerMeta = zulufs_common::decode_compact(&meta_bytes)?;
            let fd = fd_opt.ok_or_else(|| {
                ZulufsError::Codec(format!(
                    "missing SCM_RIGHTS listening fd for bound listener {}",
                    meta.sock_path.display()
                ))
            })?;
            let std_listener = std::os::unix::net::UnixListener::from(fd);
            set_cloexec(std_listener.as_raw_fd())?;
            std_listener.set_nonblocking(true)?;
            let scope = BoundListenerScope {
                enforced_mount_subpath: meta.mount_subpath,
                enforced_kv_namespace_id: KvNamespaceId(meta.kv_namespace_id),
                enforced_readonly: meta.readonly,
            };
            staged.push((
                meta.sock_path,
                BoundListenerEntry {
                    scope,
                    std_listener,
                    accept_task: None,
                },
            ));
        }
        let mut map = self.bound_listeners.lock();
        for (sock_path, entry) in staged {
            if let Some(old) = map.insert(sock_path, entry)
                && let Some(h) = old.accept_task
            {
                h.abort();
            }
        }
        Ok(count)
    }

    /// Spawns accept loops for all paused bound UNIX listeners previously staged via
    /// [`Self::adopt_bound_listeners_paused`], preserving each original `S_IFSOCK` inode.
    pub fn activate_bound_listeners_after_cutover(self: &Arc<Self>) -> Result<usize> {
        let mut map = self.bound_listeners.lock();
        let mut prepared: Vec<(PathBuf, UnixListener, BoundListenerScope)> = Vec::new();
        for (sock_path, entry) in map.iter() {
            if entry.accept_task.is_some() {
                continue;
            }
            let cloned = entry.std_listener.try_clone()?;
            set_cloexec(cloned.as_raw_fd())?;
            cloned.set_nonblocking(true)?;
            let tokio_listener = UnixListener::from_std(cloned)?;
            prepared.push((sock_path.clone(), tokio_listener, entry.scope.clone()));
        }
        let started = prepared.len();
        for (sock_path, tokio_listener, scope) in prepared {
            if let Some(entry) = map.get_mut(&sock_path) {
                entry.accept_task =
                    Some(self.spawn_bound_listener_accept_task(tokio_listener, scope));
            }
        }
        Ok(started)
    }

    /// Standby-side adopter for per-Pod bound UNIX listeners transferred via `SCM_RIGHTS`.
    /// Adopts each live listening `OwnedFd` directly into `tokio::net::UnixListener` WITHOUT
    /// calling `remove_file` or `UnixListener::bind`, preserving the original `S_IFSOCK` inode
    /// pinned by single-file bind-mounts (`<target_path>/usrbio.sock`) inside running Pods.
    pub fn adopt_bound_listeners(
        self: &Arc<Self>,
        outgoing_sock: &std::os::unix::net::UnixStream,
    ) -> Result<usize> {
        let count = self.adopt_bound_listeners_paused(outgoing_sock)?;
        let _ = self.activate_bound_listeners_after_cutover()?;
        Ok(count)
    }

    /// Exports all registered per-Pod bound listener specs so standby re-binds them after cutover (`R1 P1-3`).
    pub fn export_bound_listener_specs(&self) -> Vec<(PathBuf, String, KvNamespaceId)> {
        self.bound_listeners
            .lock()
            .iter()
            .map(|(path, entry)| {
                (
                    path.clone(),
                    entry.scope.enforced_mount_subpath.clone(),
                    entry.scope.enforced_kv_namespace_id,
                )
            })
            .collect()
    }

    /// Exports all registered per-Pod bound listener specs including read-only enforcement flags.
    pub fn export_bound_listener_specs_with_readonly(
        &self,
    ) -> Vec<(PathBuf, String, KvNamespaceId, bool)> {
        self.bound_listeners
            .lock()
            .iter()
            .map(|(path, entry)| {
                (
                    path.clone(),
                    entry.scope.enforced_mount_subpath.clone(),
                    entry.scope.enforced_kv_namespace_id,
                    entry.scope.enforced_readonly,
                )
            })
            .collect()
    }

    /// Registers a pre-warmed `ShmRegion` directly on standby (avoiding single-threaded socketpair replay).
    pub fn insert_prewarmed_shm(&self, meta: PrewarmSessionMeta, shm: Arc<ShmRegion>) {
        self.prewarmed_shms
            .lock()
            .insert(meta.session_id, (meta, shm));
    }

    pub fn socket_path(&self) -> &PathBuf {
        &self.config.socket_path
    }

    pub fn quarantine(&self) -> &Arc<UsrbioQuarantineQueue> {
        &self.quarantine
    }

    pub fn active_session_count(&self) -> usize {
        self.sessions.lock().len()
    }

    /// Returns `(total_free, total_leased_or_awaiting, total_in_flight, total_quarantined)` across
    /// all currently active sessions.
    pub fn aggregate_slab_stats(&self) -> (usize, usize, usize, usize) {
        let map = self.sessions.lock();
        let mut acc = (0, 0, 0, 0);
        for sess in map.values() {
            let (f, l, inf, q) = sess.allocator.stats();
            acc.0 += f;
            acc.1 += l;
            acc.2 += inf;
            acc.3 += q;
        }
        acc
    }

    /// Sets `RING_FLAG_DAEMON_UPGRADING` on all active rings and rejects new handshakes with
    /// `upgrading = true` so clients retry transparently during cutover (`ADR-0004`, `ADR-0007`).
    pub fn set_upgrading_flag(&self, upgrading: bool) {
        self.upgrading.store(upgrading, Ordering::Release);
        let sessions: Vec<Arc<ActiveSession>> = self.sessions.lock().values().cloned().collect();
        for sess in sessions {
            if upgrading {
                sess.shm
                    .flags()
                    .fetch_or(RING_FLAG_DAEMON_UPGRADING, Ordering::AcqRel);
                sess.ring_client_doorbell();
            } else {
                sess.shm
                    .flags()
                    .fetch_and(!RING_FLAG_DAEMON_UPGRADING, Ordering::AcqRel);
            }
        }
    }

    /// Rejects ONLY *new* client handshakes (`HandshakeResp { upgrading: true }`) across default +
    /// bound listeners without setting `RING_FLAG_DAEMON_UPGRADING` on already-live sessions (`ADR-0007`).
    pub fn set_reject_new_handshakes(&self, reject: bool) {
        let _guard = self.sessions.lock();
        self.upgrading.store(reject, Ordering::SeqCst);
    }

    fn resume_sessions_after_aborted_handoff(&self) {
        let live: Vec<Arc<ActiveSession>> = {
            let map = self.sessions.lock();
            self.upgrading.store(false, Ordering::SeqCst);
            map.values().cloned().collect()
        };
        for sess in live {
            sess.handoff_frozen.store(false, Ordering::Release);
            sess.handoff_paused.store(false, Ordering::Release);
            sess.ring_notify.notify_waiters();
        }
    }

    /// Cleanly resumes all sessions, re-enables handshakes, and re-spawns any paused bound
    /// listener accept tasks from their retained `std::os::unix::net::UnixListener`s if a handoff
    /// aborts before `CUTOVER_OK`.
    pub fn resume_after_aborted_handoff(self: &Arc<Self>) {
        self.resume_sessions_after_aborted_handoff();
        let mut map = self.bound_listeners.lock();
        for (sock_path, entry) in map.iter_mut() {
            if entry.accept_task.is_some() {
                continue;
            }
            match entry
                .std_listener
                .try_clone()
                .map_err(ZulufsError::Io)
                .and_then(|cloned| {
                    set_cloexec(cloned.as_raw_fd())?;
                    cloned.set_nonblocking(true)?;
                    UnixListener::from_std(cloned).map_err(ZulufsError::Io)
                }) {
                Ok(tokio_listener) => {
                    entry.accept_task = Some(
                        self.spawn_bound_listener_accept_task(tokio_listener, entry.scope.clone()),
                    );
                }
                Err(err) => {
                    tracing::warn!(
                        sock = %sock_path.display(),
                        error = %err,
                        "failed to restore paused bound listener accept task after aborted handoff"
                    );
                }
            }
        }
    }

    /// Pauses SQE popping & socket reads across all active sessions while CONTINUING to drain
    /// `return_read_ring()` so in-flight read tasks never starve on `acquire_read_slab().await`,
    /// waiting for every session loop to park (`loop_paused == true`) AND both `in_flight_tasks`
    /// and `quarantine` to empty before freezing cursors (`handoff_frozen = true`).
    pub async fn pause_and_drain_for_handoff(&self, drain_deadline: Instant) -> Result<()> {
        let sessions: Vec<Arc<ActiveSession>> = self.sessions.lock().values().cloned().collect();
        for sess in &sessions {
            sess.handoff_paused.store(true, Ordering::Release);
            sess.ring_notify.notify_waiters();
        }
        loop {
            let mut in_flight = 0usize;
            let mut all_paused = true;
            {
                let map = self.sessions.lock();
                for sess in map.values() {
                    if !sess.handoff_paused.load(Ordering::Acquire) {
                        sess.handoff_paused.store(true, Ordering::Release);
                    }
                    sess.drain_return_read_ring();
                    if !sess.loop_paused.load(Ordering::Acquire) {
                        all_paused = false;
                        // Re-notify on every tick until the idle session loop observes `handoff_paused`
                        // so a lost-wakeup before `select!` can never stall until deadline (`R2 P1-2`).
                        sess.ring_notify.notify_waiters();
                    }
                    in_flight += sess.in_flight_tasks.lock().len();
                }
            }
            if all_paused && in_flight == 0 && self.quarantine.is_empty() {
                let map = self.sessions.lock();
                for sess in map.values() {
                    sess.handoff_frozen.store(true, Ordering::Release);
                    sess.drain_return_read_ring();
                }
                return Ok(());
            }
            if Instant::now() >= drain_deadline {
                self.resume_sessions_after_aborted_handoff();
                return Err(ZulufsError::Busy(format!(
                    "USRBIO handoff drain deadline exceeded (all_paused={all_paused}, in_flight={in_flight}, quarantined={})",
                    self.quarantine.len()
                )));
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Pre-warm export (`ADR-0004`/`ADR-0007`): transfers every active session's `shm_fd` +
    /// metadata via `SCM_RIGHTS` over `standby_sock` so the standby Mount Daemon can complete
    /// background `ibv_reg_mr` pinning at `0 ms` pause.
    pub fn export_sessions_for_prewarm(
        &self,
        standby_sock: &std::os::unix::net::UnixStream,
    ) -> Result<usize> {
        let sessions: Vec<Arc<ActiveSession>> = self.sessions.lock().values().cloned().collect();
        let count = sessions.len();
        let count_bytes = (count as u32).to_le_bytes();
        send_framed_with_fd(standby_sock.as_raw_fd(), &count_bytes, None)?;
        let mut exported = self.exported_prewarm_ids.lock();
        exported.clear();
        for sess in sessions {
            let meta = PrewarmSessionMeta {
                session_id: sess.ctx.session_id,
                mount_subpath: sess.ctx.mount_subpath.clone(),
                kv_namespace_id: sess.ctx.kv_namespace_id.0,
                readonly: sess.ctx.readonly,
                ring_config: sess.ring_config,
            };
            let payload = zulufs_common::encode_compact(&meta)?;
            send_framed_with_fd(standby_sock.as_raw_fd(), &payload, Some(sess.shm.raw_fd()))?;
            exported.insert(sess.ctx.session_id);
        }
        Ok(count)
    }

    /// Exports ONLY delta `shm_fd`s for sessions accepted DURING the pre-warm window (`ADR-0007`).
    pub fn export_delta_sessions_for_cutover(
        &self,
        standby_sock: &std::os::unix::net::UnixStream,
    ) -> Result<usize> {
        let exported = self.exported_prewarm_ids.lock().clone();
        let delta: Vec<Arc<ActiveSession>> = self
            .sessions
            .lock()
            .values()
            .filter(|s| !exported.contains(&s.ctx.session_id))
            .cloned()
            .collect();
        let count = delta.len();
        send_framed_with_fd(
            standby_sock.as_raw_fd(),
            &(count as u32).to_le_bytes(),
            None,
        )?;
        for sess in delta {
            let meta = PrewarmSessionMeta {
                session_id: sess.ctx.session_id,
                mount_subpath: sess.ctx.mount_subpath.clone(),
                kv_namespace_id: sess.ctx.kv_namespace_id.0,
                readonly: sess.ctx.readonly,
                ring_config: sess.ring_config,
            };
            let payload = zulufs_common::encode_compact(&meta)?;
            send_framed_with_fd(standby_sock.as_raw_fd(), &payload, Some(sess.shm.raw_fd()))?;
        }
        Ok(count)
    }

    /// Cutover export (`ADR-0007`): transfers live `session_sock_fd` + ring cursors +
    /// `SlabAllocatorSnapshot` over `standby_sock` via `SCM_RIGHTS`.
    pub fn handoff_sessions_cursors(
        &self,
        standby_sock: &std::os::unix::net::UnixStream,
    ) -> Result<usize> {
        let sessions: Vec<Arc<ActiveSession>> = self.sessions.lock().values().cloned().collect();
        let count = sessions.len();
        let next_session_id = NEXT_USRBIO_SESSION_ID.load(Ordering::Acquire);
        send_framed_with_fd(
            standby_sock.as_raw_fd(),
            &(count as u32).to_le_bytes(),
            None,
        )?;
        for sess in sessions {
            let c = sess.cursors.lock();
            let cursor = HandoffSessionCursor {
                session_id: sess.ctx.session_id,
                client_pid: sess.ctx.client_pid,
                next_session_id,
                mount_subpath: sess.ctx.mount_subpath.clone(),
                kv_namespace_id: sess.ctx.kv_namespace_id.0,
                readonly: sess.ctx.readonly,
                ring_config: sess.ring_config,
                sq_head: c.sq_head,
                cq_tail: c.cq_tail,
                free_write_tail: c.free_write_tail,
                return_read_head: c.return_read_head,
                allocator_snapshot: sess.allocator.export_snapshot(),
            };
            drop(c);
            let payload = zulufs_common::encode_compact(&cursor)?;
            // Hold `sock_fd` guard across `send_framed_with_fd` so disconnect cleanup cannot close
            // and recycle `fd` concurrently with `SCM_RIGHTS` sendmsg!
            let fd_guard = sess.sock_fd.lock();
            send_framed_with_fd(standby_sock.as_raw_fd(), &payload, *fd_guard)?;
            drop(fd_guard);
        }
        Ok(count)
    }

    /// Standby-side pre-warm receiver: maps all incoming `shm_fd`s without pausing outgoing I/O.
    pub fn import_prewarm_sessions(
        &self,
        outgoing_sock: &std::os::unix::net::UnixStream,
    ) -> Result<usize> {
        let (cnt_bytes, _) = recv_framed_with_fd(outgoing_sock.as_raw_fd(), 64)?;
        if cnt_bytes.len() != 4 {
            return Err(ZulufsError::Codec("bad prewarm count frame".into()));
        }
        let count = u32::from_le_bytes(cnt_bytes.try_into().expect("4")) as usize;
        for _ in 0..count {
            let (meta_bytes, fd_opt) = recv_framed_with_fd(outgoing_sock.as_raw_fd(), 64 * 1024)?;
            let meta: PrewarmSessionMeta = zulufs_common::decode_compact(&meta_bytes)?;
            let shm_fd = fd_opt
                .ok_or_else(|| ZulufsError::Codec("missing shm_fd in prewarm frame".into()))?;
            let layout = ShmLayout::compute(
                meta.ring_config.sq_capacity,
                meta.ring_config.cq_capacity,
                meta.ring_config.read_slab_count,
                meta.ring_config.write_slab_count,
                meta.ring_config.slab_size,
            )?;
            let shm = Arc::new(ShmRegion::from_fd(shm_fd, layout)?);
            self.prewarmed_shms
                .lock()
                .insert(meta.session_id, (meta, shm));
        }
        Ok(count)
    }

    /// Standby-side cutover adopter: receives delta `shm_fd`s + `HandoffSessionCursor`s + live
    /// `session_sock_fd`s, prunes any pre-warmed `shm_fd` absent from the final cursor list,
    /// restores exact `SlabAllocator` + ring cursors, and spawns live polling loops with 0 errors!
    pub fn adopt_handoff_sessions(
        self: &Arc<Self>,
        outgoing_sock: &std::os::unix::net::UnixStream,
    ) -> Result<usize> {
        let _delta = self.import_prewarm_sessions(outgoing_sock)?;
        let (cnt_bytes, _) = recv_framed_with_fd(outgoing_sock.as_raw_fd(), 64)?;
        if cnt_bytes.len() != 4 {
            return Err(ZulufsError::Codec("bad cursor count frame".into()));
        }
        let count = u32::from_le_bytes(cnt_bytes.try_into().expect("4")) as usize;
        let mut prewarmed = self.prewarmed_shms.lock();
        let mut adopted = 0usize;

        for _ in 0..count {
            let (cur_bytes, sock_fd_opt) =
                recv_framed_with_fd(outgoing_sock.as_raw_fd(), 256 * 1024)?;
            let cursor: HandoffSessionCursor = zulufs_common::decode_compact(&cur_bytes)?;
            let Some((_, shm)) = prewarmed.remove(&cursor.session_id) else {
                return Err(ZulufsError::EntryNotFound(format!(
                    "missing prewarmed shm_fd for session {}",
                    cursor.session_id
                )));
            };
            let Some(sock_owned) = sock_fd_opt else {
                continue;
            };
            let std_stream = std::os::unix::net::UnixStream::from(sock_owned);
            set_cloexec(std_stream.as_raw_fd())?;
            configure_socket_nosigpipe(std_stream.as_raw_fd());
            std_stream.set_nonblocking(true)?;
            let tokio_stream = UnixStream::from_std(std_stream)?;

            if cursor.next_session_id > 0 {
                let mut prev = NEXT_USRBIO_SESSION_ID.load(Ordering::Acquire);
                while cursor.next_session_id > prev {
                    match NEXT_USRBIO_SESSION_ID.compare_exchange_weak(
                        prev,
                        cursor.next_session_id,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => break,
                        Err(actual) => prev = actual,
                    }
                }
            }

            let allocator = Arc::new(SlabAllocator::from_snapshot(
                cursor.session_id,
                Arc::clone(&shm),
                cursor.allocator_snapshot,
            )?);
            shm.daemon_epoch().fetch_add(1, Ordering::AcqRel);
            shm.flags()
                .fetch_and(!RING_FLAG_DAEMON_UPGRADING, Ordering::AcqRel);

            let session = Arc::new(ActiveSession {
                ctx: SessionIsolationCtx {
                    session_id: cursor.session_id,
                    client_pid: cursor.client_pid,
                    mount_subpath: cursor.mount_subpath,
                    kv_namespace_id: KvNamespaceId(cursor.kv_namespace_id),
                    readonly: cursor.readonly,
                },
                ring_config: cursor.ring_config,
                shm: Arc::clone(&shm),
                allocator,
                cursors: Mutex::new(DaemonCursors {
                    sq_head: cursor.sq_head,
                    cq_tail: cursor.cq_tail,
                    free_write_tail: cursor.free_write_tail,
                    return_read_head: cursor.return_read_head,
                }),
                in_flight_tasks: Arc::new(Mutex::new(HashMap::new())),
                alive: AtomicBool::new(true),
                handoff_paused: AtomicBool::new(false),
                loop_paused: AtomicBool::new(false),
                handoff_frozen: AtomicBool::new(false),
                handoff_exit: AtomicBool::new(false),
                sock_fd: Mutex::new(Some(tokio_stream.as_raw_fd())),
                ring_notify: Notify::new(),
            });
            self.sessions
                .lock()
                .insert(cursor.session_id, Arc::clone(&session));
            session.ring_client_doorbell();

            let d = Arc::clone(self);
            let sd_rx = self.shutdown_tx.subscribe();
            tokio::spawn(async move {
                let _ = d.run_session_loop(session, tokio_stream, sd_rx).await;
            });
            adopted += 1;
        }

        // Prune any pre-warmed `shm_fd` absent from the final cursor list so disconnected
        // pre-warm sessions never leak mappings on standby (`ADR-0007`)!
        prewarmed.clear();
        Ok(adopted)
    }

    /// Outgoing-side handoff teardown: stops outgoing loops & listeners WITHOUT setting
    /// `RING_FLAG_SESSION_CLOSED`, WITHOUT calling `on_session_closed`, and WITHOUT unlinking
    /// UNIX socket files handed over to standby (`ADR-0007`)!
    pub async fn shutdown_for_handoff(&self) {
        let sessions: Vec<Arc<ActiveSession>> = self.sessions.lock().values().cloned().collect();
        for sess in &sessions {
            sess.handoff_exit.store(true, Ordering::Release);
            sess.ring_notify.notify_waiters();
        }
        let _ = self.shutdown_tx.send(true);
        let mut tasks = Vec::new();
        if let Some(h) = self.accept_task.lock().take() {
            tasks.push(h);
        }
        let bound: Vec<(PathBuf, BoundListenerEntry)> =
            self.bound_listeners.lock().drain().collect();
        for (_sock_path, entry) in bound {
            if let Some(h) = entry.accept_task {
                tasks.push(h);
            }
            drop(entry.std_listener);
        }
        for h in tasks {
            h.abort();
            let _ = h.await;
        }
        self.sessions.lock().clear();
    }

    /// Quarantines a timed-out/cancelled `InFlight` slab and spawns a retry-hardened background
    /// task awaiting `DualModeTransport::request_qp_drain_fence` for every attributed storage peer!
    fn quarantine_and_drain_slab(
        self: &Arc<Self>,
        session: Arc<ActiveSession>,
        lease: SlabLease,
        peers: Vec<EndpointAddr>,
    ) {
        if peers.is_empty() {
            // No remote storage peer was ever contacted — safe to release immediately.
            match lease.kind {
                SlabPoolKind::Read => session.allocator.abort_read_slab_to_free(&lease),
                SlabPoolKind::Write => {
                    if let Some(tok) = session.allocator.release_write_slab_for_reuse(&lease)
                        && session.alive.load(Ordering::Acquire)
                    {
                        session.push_free_write_token(tok);
                    }
                }
            }
            return;
        }
        // Transition allocator `InFlight -> Quarantined` STRICTLY BEFORE inserting into
        // `UsrbioQuarantineQueue` so a concurrent peer drain ACK can NEVER observe `InFlight`
        // and silently drop the slab release (R3 Part A P1 #1)!
        let q_id = self.quarantine.reserve_id();
        let _ = session.allocator.mark_quarantined(&lease, q_id);
        self.quarantine
            .insert_quarantined(q_id, peers.clone(), lease);

        for peer in peers {
            let daemon = Arc::clone(self);
            tokio::spawn(async move {
                let mut delay = Duration::from_millis(50);
                let token = loop {
                    match daemon.transport.request_qp_drain_fence(&peer).await {
                        Ok(tok) => break tok,
                        Err(err) => {
                            tracing::warn!(
                                peer = %peer,
                                error = %err,
                                "request_qp_drain_fence transient error; retrying"
                            );
                            tokio::time::sleep(delay).await;
                            delay = (delay * 2).min(Duration::from_secs(1));
                        }
                    }
                };
                let released = daemon.quarantine.ack_peer_fence(&token, q_id);
                for rel in released {
                    let Some(target_sess) = daemon.sessions.lock().get(&rel.session_id).cloned()
                    else {
                        // Owning session already closed & removed; `SlabLease` drops `Arc<ShmRegion>`.
                        continue;
                    };
                    let alive = target_sess.alive.load(Ordering::Acquire);
                    if let Some(tok) = target_sess.allocator.release_from_quarantine(&rel, alive)
                        && alive
                    {
                        target_sess.push_free_write_token(tok);
                    }
                }
            });
        }
    }

    pub async fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        let sessions: Vec<Arc<ActiveSession>> = self.sessions.lock().values().cloned().collect();
        for sess in sessions {
            sess.alive.store(false, Ordering::Release);
            sess.shm
                .flags()
                .fetch_or(RING_FLAG_SESSION_CLOSED, Ordering::AcqRel);
            sess.ring_client_doorbell();
            sess.ring_notify.notify_waiters();
        }
        let mut tasks = Vec::new();
        if let Some(h) = self.accept_task.lock().take() {
            tasks.push(h);
        }
        let bound: Vec<(PathBuf, BoundListenerEntry)> =
            self.bound_listeners.lock().drain().collect();
        let mut bound_paths = Vec::with_capacity(bound.len());
        for (sock_path, entry) in bound {
            if let Some(h) = entry.accept_task {
                tasks.push(h);
            }
            drop(entry.std_listener);
            bound_paths.push(sock_path);
        }
        for h in tasks {
            h.abort();
            let _ = h.await;
        }
        for sock_path in bound_paths {
            let _ = std::fs::remove_file(sock_path);
        }
        let _ = std::fs::remove_file(&self.config.socket_path);
    }

    async fn handle_new_connection_with_scope(
        self: Arc<Self>,
        stream: UnixStream,
        shutdown_rx: tokio::sync::watch::Receiver<bool>,
        enforced_scope: Option<BoundListenerScope>,
    ) -> Result<()> {
        set_cloexec(stream.as_raw_fd())?;
        configure_socket_nosigpipe(stream.as_raw_fd());

        // Receive handshake payload via `stream.try_io(Interest::READABLE, ...)` so Tokio's
        // edge-triggered readiness stays synchronized with `kqueue`/`epoll`.
        let req_bytes = loop {
            stream.readable().await?;
            let fd = stream.as_raw_fd();
            match stream.try_io(Interest::READABLE, || {
                recv_with_fd(fd, 8192).map_err(|e| match e {
                    ZulufsError::Io(ioe) => ioe,
                    other => std::io::Error::other(other.to_string()),
                })
            }) {
                Ok((bytes, _)) => break bytes,
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(e) => return Err(ZulufsError::Io(e)),
            }
        };
        let req: HandshakeReq = zulufs_common::decode_compact(&req_bytes)?;

        if self.upgrading.load(Ordering::Acquire) {
            let resp = HandshakeResp {
                accepted: false,
                upgrading: true,
                error_message: Some("daemon upgrading".into()),
                session_id: 0,
                daemon_epoch: 0,
                ring_config: req.ring_config,
            };
            let bytes = zulufs_common::encode_compact(&resp)?;
            let _ = send_with_fd_async(&stream, &bytes, None).await;
            return Ok(());
        }

        // Clamp untrusted client ring parameters to daemon-safe bounds (ensure `cq_capacity >= sq_capacity`).
        let sq_cap = req
            .ring_config
            .sq_capacity
            .clamp(8, self.config.max_ring_capacity)
            .next_power_of_two();
        let cq_cap = req
            .ring_config
            .cq_capacity
            .max(sq_cap)
            .clamp(8, self.config.max_ring_capacity)
            .next_power_of_two();
        let clamped_cfg = SessionRingConfig {
            sq_capacity: sq_cap,
            cq_capacity: cq_cap,
            read_slab_count: req
                .ring_config
                .read_slab_count
                .clamp(2, self.config.max_slabs_per_pool),
            write_slab_count: req
                .ring_config
                .write_slab_count
                .clamp(2, self.config.max_slabs_per_pool),
            slab_size: req
                .ring_config
                .slab_size
                .clamp(4096, self.config.max_slab_size),
        };
        let layout = ShmLayout::compute(
            clamped_cfg.sq_capacity,
            clamped_cfg.cq_capacity,
            clamped_cfg.read_slab_count,
            clamped_cfg.write_slab_count,
            clamped_cfg.slab_size,
        )?;
        let session_id = NEXT_USRBIO_SESSION_ID.fetch_add(1, Ordering::AcqRel);
        let (eff_mount_subpath, eff_kv_namespace_id, eff_readonly) = match enforced_scope {
            Some(scope) => (
                scope.enforced_mount_subpath,
                scope.enforced_kv_namespace_id,
                scope.enforced_readonly,
            ),
            None => (req.mount_subpath, KvNamespaceId(req.kv_namespace_id), false),
        };
        let mount_root_hash = ephemeral_block_xxh3_64(eff_mount_subpath.as_bytes());
        let shm = Arc::new(ShmRegion::create_isolated(
            &self.config.shm_dir,
            session_id,
            eff_kv_namespace_id.0,
            mount_root_hash,
            layout,
        )?);
        let allocator = Arc::new(SlabAllocator::new(session_id, Arc::clone(&shm)));

        let session = Arc::new(ActiveSession {
            ctx: SessionIsolationCtx {
                session_id,
                client_pid: req.client_pid,
                mount_subpath: eff_mount_subpath,
                kv_namespace_id: eff_kv_namespace_id,
                readonly: eff_readonly,
            },
            ring_config: clamped_cfg,
            shm: Arc::clone(&shm),
            allocator: Arc::clone(&allocator),
            cursors: Mutex::new(DaemonCursors {
                sq_head: 0,
                cq_tail: 0,
                free_write_tail: 0,
                return_read_head: 0,
            }),
            in_flight_tasks: Arc::new(Mutex::new(HashMap::new())),
            alive: AtomicBool::new(true),
            handoff_paused: AtomicBool::new(false),
            loop_paused: AtomicBool::new(false),
            handoff_frozen: AtomicBool::new(false),
            handoff_exit: AtomicBool::new(false),
            sock_fd: Mutex::new(Some(stream.as_raw_fd())),
            ring_notify: Notify::new(),
        });

        // Pre-populate `free_write_ring` with daemon-authorized Write slabs BEFORE sending handshake ACK!
        for tok in allocator.lease_all_initial_write_slabs() {
            session.push_free_write_token(tok);
        }

        // Atomically check `upgrading` under `self.sessions.lock()` before registering so a
        // concurrent `set_reject_new_handshakes(true)` can never race with a new session (`R1 P1-2`).
        {
            let mut map = self.sessions.lock();
            if self.upgrading.load(Ordering::SeqCst) {
                drop(map);
                let resp = HandshakeResp {
                    accepted: false,
                    upgrading: true,
                    error_message: Some("daemon upgrading".into()),
                    session_id: 0,
                    daemon_epoch: 0,
                    ring_config: clamped_cfg,
                };
                let bytes = zulufs_common::encode_compact(&resp)?;
                let _ = send_with_fd_async(&stream, &bytes, None).await;
                return Ok(());
            }
            map.insert(session_id, Arc::clone(&session));
        }

        let resp = HandshakeResp {
            accepted: true,
            upgrading: false,
            error_message: None,
            session_id,
            daemon_epoch: 1,
            ring_config: clamped_cfg,
        };
        let resp_bytes = zulufs_common::encode_compact(&resp)?;
        if let Err(err) = send_with_fd_async(&stream, &resp_bytes, Some(shm.raw_fd())).await {
            self.sessions.lock().remove(&session_id);
            return Err(err);
        }

        self.run_session_loop(session, stream, shutdown_rx).await
    }

    async fn run_session_loop(
        self: Arc<Self>,
        session: Arc<ActiveSession>,
        stream: UnixStream,
        mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
    ) -> Result<()> {
        let session_id = session.ctx.session_id;
        let layout = session.shm.layout();
        let in_flight_tasks = Arc::clone(&session.in_flight_tasks);

        // Main per-session polling & `EPOLLHUP`/EOF crash-detection loop.
        loop {
            // Drain `return_read_ring` while active or draining so in-flight read tasks awaiting
            // `acquire_read_slab().await` never starve; stop touching rings once `handoff_frozen`
            // is set so standby cursor export is 100% deterministic (`R1 P0-3`).
            if !session.handoff_frozen.load(Ordering::Acquire) {
                session.drain_return_read_ring();
            }

            if session.handoff_paused.load(Ordering::Acquire) {
                session.loop_paused.store(true, Ordering::Release);
                tokio::select! {
                    biased;
                    _ = async { let _ = shutdown_rx.wait_for(|&sd| sd).await; } => break,
                    _ = session.ring_notify.notified() => {}
                    _ = tokio::time::sleep(Duration::from_millis(1)) => {}
                }
                continue;
            }
            session.loop_paused.store(false, Ordering::Release);

            let mut protocol_violation = false;
            let mut cq_backpressured = false;
            loop {
                if session.handoff_paused.load(Ordering::Acquire) {
                    break;
                }
                let sq_tail = session.shm.sq_tail().load(Ordering::Acquire);
                let (sq_head, cq_tail) = {
                    let c = session.cursors.lock();
                    (c.sq_head, c.cq_tail)
                };
                let avail = sq_tail.wrapping_sub(sq_head);
                if avail == 0 {
                    break;
                }
                if avail > u64::from(layout.sq_capacity) {
                    tracing::warn!(
                        session_id,
                        avail,
                        cap = layout.sq_capacity,
                        "untrusted client corrupted sq_tail; disconnecting session safely"
                    );
                    protocol_violation = true;
                    break;
                }
                // Bound `unconsumed_cq + in_flight < cq_capacity` so `cq_ring` can NEVER overflow!
                let cq_head = session.shm.cq_head().load(Ordering::Acquire);
                let cq_unconsumed = cq_tail.wrapping_sub(cq_head);
                if cq_unconsumed > u64::from(layout.cq_capacity) {
                    tracing::warn!(
                        session_id,
                        cq_unconsumed,
                        cap = layout.cq_capacity,
                        "untrusted client corrupted cq_head; disconnecting session safely"
                    );
                    protocol_violation = true;
                    break;
                }
                let in_flight = in_flight_tasks.lock().len() as u64;
                if cq_unconsumed.saturating_add(in_flight) >= u64::from(layout.cq_capacity) {
                    cq_backpressured = true;
                    break;
                }
                let sqe = session.shm.read_sq_entry_volatile(sq_head);
                {
                    let mut c = session.cursors.lock();
                    c.sq_head = c.sq_head.wrapping_add(1);
                    session.shm.sq_head().store(c.sq_head, Ordering::Release);
                }

                self.spawn_sqe_task(Arc::clone(&session), sqe, Arc::clone(&in_flight_tasks));
            }
            if protocol_violation {
                break;
            }
            if (session.shm.flags().load(Ordering::Acquire) & RING_FLAG_SESSION_CLOSED) != 0 {
                break;
            }
            if cq_backpressured {
                let sock_eof = tokio::select! {
                    biased;
                    _ = async { let _ = shutdown_rx.wait_for(|&sd| sd).await; } => true,
                    _ = session.ring_notify.notified() => false,
                    res = stream.readable() => {
                        match res {
                            Ok(()) => {
                                let mut buf = [0u8; 64];
                                loop {
                                    match stream.try_read(&mut buf) {
                                        Ok(0) => break true,
                                        Ok(_) => continue,
                                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                                            break false;
                                        }
                                        Err(_) => break true,
                                    }
                                }
                            }
                            Err(_) => true,
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_millis(1)) => false,
                };
                if sock_eof {
                    break;
                }
                continue;
            }

            // Dekker StoreLoad sleep check across BOTH consumer rings (`sq_tail` AND `return_read_tail`, `P0-1`, `P1-1`).
            session.shm.daemon_sleeping().store(1, Ordering::Release);
            fence(Ordering::SeqCst);
            let (sq_head, rr_head) = {
                let c = session.cursors.lock();
                (c.sq_head, c.return_read_head)
            };
            let has_work = session.shm.sq_tail().load(Ordering::Acquire) != sq_head
                || session.shm.return_read_tail().load(Ordering::Acquire) != rr_head;
            if has_work {
                session.shm.daemon_sleeping().store(0, Ordering::Relaxed);
                continue;
            }

            let sock_eof = tokio::select! {
                biased;
                _ = async { let _ = shutdown_rx.wait_for(|&sd| sd).await; } => true,
                _ = session.ring_notify.notified() => false,
                res = stream.readable() => {
                    match res {
                        Ok(()) => {
                            let mut buf = [0u8; 64];
                            loop {
                                match stream.try_read(&mut buf) {
                                    Ok(0) => break true,
                                    Ok(_) => continue,
                                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                                        break false;
                                    }
                                    Err(_) => break true,
                                }
                            }
                        }
                        Err(_) => true,
                    }
                }
            };
            session.shm.daemon_sleeping().store(0, Ordering::Relaxed);
            if sock_eof {
                break;
            }
        }

        // --- Graceful Handoff Exit: preserve client SHM & Meta handles for standby! ---
        if session.handoff_exit.load(Ordering::Acquire) {
            *session.sock_fd.lock() = None;
            return Ok(());
        }

        // --- Instant `EPOLLHUP`/EOF / Shutdown Cleanup ---
        session.alive.store(false, Ordering::Release);
        *session.sock_fd.lock() = None;

        // Abort all in-flight tasks and AWAIT every aborted handle so no task can still insert
        // Meta `FileHandle`s or record new storage peers AFTER `on_session_closed` runs (R3 P1 #2)!
        let remaining: Vec<(u64, InFlightTaskEntry)> = in_flight_tasks.lock().drain().collect();
        for (_rid, (handle, _, _)) in &remaining {
            handle.abort();
        }
        for (_rid, (handle, write_lease_opt, peers_tracker)) in remaining {
            let _ = handle.await;
            if let Some(w_lease) = write_lease_opt {
                self.quarantine_and_drain_slab(
                    Arc::clone(&session),
                    w_lease,
                    peers_tracker.snapshot(),
                );
            }
        }

        // Reclaim all `LeasedToClient` and `CompletedAwaitingClientRelease` slabs immediately.
        let (_reclaimed, _active) = session.allocator.reclaim_idle_on_disconnect();
        // Close all Meta `FileHandle`s & per-session state asynchronously (`P1-2`).
        self.backend.on_session_closed(session_id).await;
        self.sessions.lock().remove(&session_id);
        Ok(())
    }

    fn spawn_sqe_task(
        self: &Arc<Self>,
        session: Arc<ActiveSession>,
        sqe: SqEntry,
        in_flight_tasks: InFlightTasksMap,
    ) {
        let Some(op) = UsrbioOp::from_u16(sqe.op) else {
            session.post_cq_entry(CqEntry {
                req_id: sqe.req_id,
                status_errno: libc::EINVAL,
                slab_index: NO_SLAB_INDEX,
                ..CqEntry::default()
            });
            return;
        };

        // Validate write slab ownership strictly against daemon RAM state (`P0-1`, `P0-2`)!
        let write_lease = if sqe.slab_index != NO_SLAB_INDEX {
            match session
                .allocator
                .accept_client_write_slab(sqe.slab_index, sqe.slab_generation)
            {
                Ok(lease) => Some(lease),
                Err(err) => {
                    session.post_cq_entry(CqEntry {
                        req_id: sqe.req_id,
                        status_errno: error_to_errno(&err),
                        slab_index: NO_SLAB_INDEX,
                        ..CqEntry::default()
                    });
                    return;
                }
            }
        } else {
            None
        };

        // Snapshot write payload bytes out of SHM via volatile loads BEFORE decoding/dispatching!
        let payload_bytes = if let Some(ref w_lease) = write_lease {
            let plen = sqe.payload_len as usize;
            if plen > session.shm.layout().slab_size as usize {
                if let Some(tok) = session.allocator.release_write_slab_for_reuse(w_lease) {
                    session.push_free_write_token(tok);
                }
                session.post_cq_entry(CqEntry {
                    req_id: sqe.req_id,
                    status_errno: libc::EINVAL,
                    slab_index: NO_SLAB_INDEX,
                    ..CqEntry::default()
                });
                return;
            }
            let mut buf = vec![0u8; plen];
            if plen > 0
                && let Err(err) =
                    session
                        .shm
                        .read_slab_bytes_volatile(w_lease.slab_index, 0, &mut buf)
            {
                if let Some(tok) = session.allocator.release_write_slab_for_reuse(w_lease) {
                    session.push_free_write_token(tok);
                }
                session.post_cq_entry(CqEntry {
                    req_id: sqe.req_id,
                    status_errno: error_to_errno(&err),
                    slab_index: NO_SLAB_INDEX,
                    ..CqEntry::default()
                });
                return;
            }
            Some(buf)
        } else {
            None
        };

        let slab_size = session.shm.layout().slab_size as usize;
        let decoded = match decode_sqe_request(op, &sqe, payload_bytes.as_deref(), slab_size) {
            Ok(req) => req,
            Err(err) => {
                if let Some(ref w_lease) = write_lease
                    && let Some(tok) = session.allocator.release_write_slab_for_reuse(w_lease)
                {
                    session.push_free_write_token(tok);
                }
                session.post_cq_entry(CqEntry {
                    req_id: sqe.req_id,
                    status_errno: error_to_errno(&err),
                    slab_index: NO_SLAB_INDEX,
                    ..CqEntry::default()
                });
                return;
            }
        };

        let daemon = Arc::clone(self);
        let sess = Arc::clone(&session);
        let map_ref = Arc::clone(&in_flight_tasks);
        let peers_tracker = ActivePeersTracker::new();
        let peers_for_task = peers_tracker.clone();
        let w_lease_for_map = write_lease.clone();
        let req_id = sqe.req_id;
        // Daemon-internal monotonic `task_id` prevents duplicate untrusted `req_id` clobber,
        // and locking `in_flight_tasks` across `spawn` + `insert` prevents remove-before-insert!
        let task_id = NEXT_USRBIO_TASK_ID.fetch_add(1, Ordering::Relaxed);

        let mut tasks_guard = in_flight_tasks.lock();
        let handle = tokio::spawn(async move {
            // Keep `task_id` registered in `in_flight_tasks` until AFTER `post_cq_entry` finishes
            // so `cq_unconsumed + in_flight < cq_capacity` can NEVER overflow `cq_ring` and
            // disconnect cleanup can abort tasks parked in `acquire_read_slab().await` (R2 P0-1).
            struct TaskCleanupGuard {
                map_ref: InFlightTasksMap,
                sess: Arc<ActiveSession>,
                task_id: u64,
            }
            impl Drop for TaskCleanupGuard {
                fn drop(&mut self) {
                    let _ = self.map_ref.lock().remove(&self.task_id);
                    self.sess.ring_notify.notify_one();
                }
            }
            let _task_guard = TaskCleanupGuard {
                map_ref: Arc::clone(&map_ref),
                sess: Arc::clone(&sess),
                task_id,
            };

            let timeout = daemon.config.op_timeout;
            let op_res = if sess.ctx.readonly && decoded.is_mutating() {
                Ok(Err(ZulufsError::PermissionDenied(
                    "USRBIO session is bound to a read-only volume".into(),
                )))
            } else {
                tokio::time::timeout(
                    timeout,
                    daemon
                        .backend
                        .handle_op(&sess.ctx, decoded, peers_for_task.clone()),
                )
                .await
            };

            // Atomically claim `write_lease` from `in_flight_tasks`; if `task_id` was already
            // drained by disconnect cleanup, return immediately to prevent double-quarantine!
            let claimed_write_lease = {
                let mut m = map_ref.lock();
                let Some(entry) = m.get_mut(&task_id) else {
                    return;
                };
                entry.1.take()
            };

            match op_res {
                Err(_elapsed) => {
                    // RPC timed out! Quarantine write slab (if any) until every attributed peer
                    // delivers a real post-quarantine `QpDrainFenceToken` (`ADR-0004`).
                    if let Some(w_lease) = claimed_write_lease {
                        daemon.quarantine_and_drain_slab(
                            Arc::clone(&sess),
                            w_lease,
                            peers_for_task.snapshot(),
                        );
                    }
                    if sess.alive.load(Ordering::Acquire) {
                        sess.post_cq_entry(CqEntry {
                            req_id,
                            status_errno: libc::ETIMEDOUT,
                            slab_index: NO_SLAB_INDEX,
                            ..CqEntry::default()
                        });
                    }
                }
                Ok(res) => {
                    // Normal completion: release Write slab back onto `free_write_ring` with new gen.
                    if let Some(ref w_lease) = claimed_write_lease
                        && let Some(tok) = sess.allocator.release_write_slab_for_reuse(w_lease)
                        && sess.alive.load(Ordering::Acquire)
                    {
                        sess.push_free_write_token(tok);
                    }
                    if !sess.alive.load(Ordering::Acquire) {
                        return;
                    }
                    match res {
                        Ok(resp) => daemon.send_success_cqe(&sess, req_id, resp).await,
                        Err(err) => sess.post_cq_entry(CqEntry {
                            req_id,
                            status_errno: error_to_errno(&err),
                            slab_index: NO_SLAB_INDEX,
                            ..CqEntry::default()
                        }),
                    }
                }
            }
        });

        tasks_guard.insert(task_id, (handle, w_lease_for_map, peers_tracker));
    }

    async fn send_success_cqe(&self, sess: &Arc<ActiveSession>, req_id: u64, resp: UsrbioResponse) {
        match resp {
            UsrbioResponse::Empty => sess.post_cq_entry(CqEntry {
                req_id,
                status_errno: 0,
                slab_index: NO_SLAB_INDEX,
                ..CqEntry::default()
            }),
            UsrbioResponse::U64(v) => sess.post_cq_entry(CqEntry {
                req_id,
                status_errno: 0,
                slab_index: NO_SLAB_INDEX,
                result_u64: v,
                ..CqEntry::default()
            }),
            UsrbioResponse::Bool(b) => sess.post_cq_entry(CqEntry {
                req_id,
                status_errno: 0,
                slab_index: NO_SLAB_INDEX,
                result_u64: u64::from(b),
                ..CqEntry::default()
            }),
            UsrbioResponse::OptionalBytes(None) => sess.post_cq_entry(CqEntry {
                req_id,
                status_errno: 0,
                slab_index: NO_SLAB_INDEX,
                aux_flags: 0,
                ..CqEntry::default()
            }),
            UsrbioResponse::OptionalBytes(Some(bytes)) => {
                self.send_read_slab_cqe_with_flags(sess, req_id, &bytes, 0, 0, 1)
                    .await;
            }
            UsrbioResponse::Written(n) => sess.post_cq_entry(CqEntry {
                req_id,
                status_errno: 0,
                slab_index: NO_SLAB_INDEX,
                bytes_transferred: n as u32,
                ..CqEntry::default()
            }),
            UsrbioResponse::Sealed { inode_id, size } => sess.post_cq_entry(CqEntry {
                req_id,
                status_errno: 0,
                slab_index: NO_SLAB_INDEX,
                result_u64: inode_id.as_raw(),
                result2_u64: size,
                ..CqEntry::default()
            }),
            UsrbioResponse::Attr(attr) => match zulufs_common::encode_compact(&attr) {
                Ok(bytes) => {
                    self.send_bytes_cqe(sess, req_id, &bytes, attr.inode_id.as_raw(), attr.size)
                        .await;
                }
                Err(e) => sess.post_cq_entry(CqEntry {
                    req_id,
                    status_errno: error_to_errno(&e),
                    slab_index: NO_SLAB_INDEX,
                    ..CqEntry::default()
                }),
            },
            UsrbioResponse::HandleAttr { handle_id, attr } => {
                match zulufs_common::encode_compact(&attr) {
                    Ok(bytes) => {
                        self.send_bytes_cqe(
                            sess,
                            req_id,
                            &bytes,
                            handle_id,
                            attr.inode_id.as_raw(),
                        )
                        .await;
                    }
                    Err(e) => sess.post_cq_entry(CqEntry {
                        req_id,
                        status_errno: error_to_errno(&e),
                        slab_index: NO_SLAB_INDEX,
                        ..CqEntry::default()
                    }),
                }
            }
            UsrbioResponse::Bytes(bytes) => {
                self.send_bytes_cqe(sess, req_id, &bytes, 0, 0).await;
            }
            UsrbioResponse::Text(text) => {
                self.send_bytes_cqe(sess, req_id, text.as_bytes(), 0, 0)
                    .await;
            }
        }
    }

    async fn send_bytes_cqe(
        &self,
        sess: &Arc<ActiveSession>,
        req_id: u64,
        bytes: &[u8],
        result_u64: u64,
        result2_u64: u64,
    ) {
        if bytes.is_empty() {
            sess.post_cq_entry(CqEntry {
                req_id,
                status_errno: 0,
                slab_index: NO_SLAB_INDEX,
                bytes_transferred: 0,
                result_u64,
                result2_u64,
                ..CqEntry::default()
            });
            return;
        }
        if bytes.len() > sess.shm.layout().slab_size as usize {
            sess.post_cq_entry(CqEntry {
                req_id,
                status_errno: libc::EMSGSIZE,
                slab_index: NO_SLAB_INDEX,
                ..CqEntry::default()
            });
            return;
        }
        let read_lease = sess.allocator.acquire_read_slab().await;
        if !sess.alive.load(Ordering::Acquire) {
            sess.allocator.abort_read_slab_to_free(&read_lease);
            return;
        }
        if let Err(err) = sess
            .shm
            .write_slab_bytes_volatile(read_lease.slab_index, 0, bytes)
        {
            sess.allocator.abort_read_slab_to_free(&read_lease);
            sess.post_cq_entry(CqEntry {
                req_id,
                status_errno: error_to_errno(&err),
                slab_index: NO_SLAB_INDEX,
                ..CqEntry::default()
            });
            return;
        }
        if let Err(err) = sess
            .allocator
            .mark_read_completed_awaiting_client(&read_lease)
        {
            sess.allocator.abort_read_slab_to_free(&read_lease);
            sess.post_cq_entry(CqEntry {
                req_id,
                status_errno: error_to_errno(&err),
                slab_index: NO_SLAB_INDEX,
                ..CqEntry::default()
            });
            return;
        }
        sess.post_cq_entry(CqEntry {
            req_id,
            status_errno: 0,
            slab_index: read_lease.slab_index,
            slab_generation: read_lease.generation,
            bytes_transferred: bytes.len() as u32,
            result_u64,
            result2_u64,
            ..CqEntry::default()
        });
    }

    async fn send_read_slab_cqe_with_flags(
        &self,
        sess: &Arc<ActiveSession>,
        req_id: u64,
        bytes: &[u8],
        result_u64: u64,
        result2_u64: u64,
        aux_flags: u32,
    ) {
        if bytes.len() > sess.shm.layout().slab_size as usize {
            sess.post_cq_entry(CqEntry {
                req_id,
                status_errno: libc::EMSGSIZE,
                slab_index: NO_SLAB_INDEX,
                ..CqEntry::default()
            });
            return;
        }
        let read_lease = sess.allocator.acquire_read_slab().await;
        if !sess.alive.load(Ordering::Acquire) {
            sess.allocator.abort_read_slab_to_free(&read_lease);
            return;
        }
        if let Err(err) = sess
            .shm
            .write_slab_bytes_volatile(read_lease.slab_index, 0, bytes)
        {
            sess.allocator.abort_read_slab_to_free(&read_lease);
            sess.post_cq_entry(CqEntry {
                req_id,
                status_errno: error_to_errno(&err),
                slab_index: NO_SLAB_INDEX,
                ..CqEntry::default()
            });
            return;
        }
        if let Err(err) = sess
            .allocator
            .mark_read_completed_awaiting_client(&read_lease)
        {
            sess.allocator.abort_read_slab_to_free(&read_lease);
            sess.post_cq_entry(CqEntry {
                req_id,
                status_errno: error_to_errno(&err),
                slab_index: NO_SLAB_INDEX,
                ..CqEntry::default()
            });
            return;
        }
        sess.post_cq_entry(CqEntry {
            req_id,
            status_errno: 0,
            slab_index: read_lease.slab_index,
            slab_generation: read_lease.generation,
            bytes_transferred: bytes.len() as u32,
            result_u64,
            result2_u64,
            aux_flags,
            ..CqEntry::default()
        });
    }
}

fn decode_sqe_request(
    op: UsrbioOp,
    sqe: &SqEntry,
    payload: Option<&[u8]>,
    slab_size: usize,
) -> Result<UsrbioRequest> {
    let require_payload = || {
        payload.ok_or_else(|| ZulufsError::InvalidArgument(format!("{op:?} requires payload slab")))
    };
    let require_str = || -> Result<String> {
        let p = require_payload()?;
        std::str::from_utf8(p)
            .map(ToOwned::to_owned)
            .map_err(|e| ZulufsError::InvalidArgument(format!("invalid UTF-8 path: {e}")))
    };

    match op {
        UsrbioOp::Ping => Ok(UsrbioRequest::Ping),
        UsrbioOp::Stat | UsrbioOp::Lookup => Ok(UsrbioRequest::Stat {
            path: require_str()?,
        }),
        UsrbioOp::Mkdir => {
            let p: UsrbioMkdirPayload = zulufs_common::decode_compact(require_payload()?)?;
            Ok(UsrbioRequest::Mkdir {
                path: p.path,
                mode: p.mode,
            })
        }
        UsrbioOp::Create => {
            let p: UsrbioCreatePayload = zulufs_common::decode_compact(require_payload()?)?;
            Ok(UsrbioRequest::Create {
                path: p.path,
                mode: p.mode,
                expected_size: p.expected_size,
            })
        }
        UsrbioOp::Open => {
            let p: UsrbioOpenPayload = zulufs_common::decode_compact(require_payload()?)?;
            Ok(UsrbioRequest::Open {
                path: p.path,
                write: p.write,
                trunc: p.trunc,
            })
        }
        UsrbioOp::Close => Ok(UsrbioRequest::Close {
            handle_id: sqe.inode_id,
        }),
        UsrbioOp::Fsync => Ok(UsrbioRequest::Fsync {
            handle_id: sqe.inode_id,
        }),
        UsrbioOp::Pread => {
            let len = usize::try_from(sqe.length)
                .map_err(|_| ZulufsError::InvalidArgument("Pread length overflow".into()))?;
            if len > slab_size {
                return Err(ZulufsError::InvalidArgument(format!(
                    "Pread length {len} exceeds session slab_size {slab_size}"
                )));
            }
            if sqe.flags == 1 {
                Ok(UsrbioRequest::PreadHandle {
                    handle_id: sqe.inode_id,
                    offset: sqe.offset,
                    len,
                })
            } else {
                Ok(UsrbioRequest::PreadPath {
                    path: require_str()?,
                    offset: sqe.offset,
                    len,
                })
            }
        }
        UsrbioOp::Pwrite => {
            let p = require_payload()?;
            if sqe.flags == 1 {
                Ok(UsrbioRequest::PwriteHandle {
                    handle_id: sqe.inode_id,
                    offset: sqe.offset,
                    data: p.to_vec(),
                })
            } else {
                if p.len() < 4 {
                    return Err(ZulufsError::InvalidArgument("short PwritePath slab".into()));
                }
                let path_len = u32::from_le_bytes(p[0..4].try_into().expect("4")) as usize;
                let path_end = 4usize
                    .checked_add(path_len)
                    .filter(|&e| e <= p.len())
                    .ok_or_else(|| ZulufsError::InvalidArgument("bad PwritePath len".into()))?;
                let path = std::str::from_utf8(&p[4..path_end])
                    .map_err(|e| ZulufsError::InvalidArgument(format!("bad UTF-8 path: {e}")))?
                    .to_owned();
                Ok(UsrbioRequest::PwritePath {
                    path,
                    offset: sqe.offset,
                    data: p[path_end..].to_vec(),
                })
            }
        }
        UsrbioOp::ReadRanges => {
            let p = require_payload()?;
            let total_slab_bytes = usize::try_from(sqe.length)
                .map_err(|_| ZulufsError::InvalidArgument("ReadRanges length overflow".into()))?;
            if total_slab_bytes > slab_size {
                return Err(ZulufsError::InvalidArgument(format!(
                    "ReadRanges total_slab_bytes {total_slab_bytes} exceeds slab_size {slab_size}"
                )));
            }
            if sqe.flags == 1 {
                if p.len() < 4 {
                    return Err(ZulufsError::InvalidArgument(
                        "short ReadRangesInode header".into(),
                    ));
                }
                let count = u32::from_le_bytes(p[0..4].try_into().expect("4")) as usize;
                let expected = 4usize
                    .checked_add(count.saturating_mul(24))
                    .ok_or_else(|| {
                        ZulufsError::InvalidArgument("ReadRanges count overflow".into())
                    })?;
                if p.len() != expected {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "ReadRangesInode size mismatch: got {}, expected {expected}",
                        p.len()
                    )));
                }
                let mut specs = Vec::with_capacity(count);
                for i in 0..count {
                    let b = &p[4 + i * 24..4 + (i + 1) * 24];
                    let sp = ReadRangeSpec {
                        inode_id: u64::from_le_bytes(b[0..8].try_into().expect("8")),
                        offset: u64::from_le_bytes(b[8..16].try_into().expect("8")),
                        len: u32::from_le_bytes(b[16..20].try_into().expect("4")),
                        dst_offset: u32::from_le_bytes(b[20..24].try_into().expect("4")),
                    };
                    let end = (sp.dst_offset as usize)
                        .checked_add(sp.len as usize)
                        .ok_or_else(|| {
                            ZulufsError::InvalidArgument("ReadRangeSpec dst overflow".into())
                        })?;
                    if end > total_slab_bytes {
                        return Err(ZulufsError::InvalidArgument(format!(
                            "ReadRangeSpec end {end} exceeds total_slab_bytes {total_slab_bytes}"
                        )));
                    }
                    specs.push(sp);
                }
                Ok(UsrbioRequest::ReadRangesInode {
                    specs,
                    total_slab_bytes,
                })
            } else {
                let items: Vec<ReadRangeItem> = zulufs_common::decode_compact(p)?;
                for it in &items {
                    let end = (it.dst_offset as usize)
                        .checked_add(it.len as usize)
                        .ok_or_else(|| {
                            ZulufsError::InvalidArgument("ReadRangeItem dst overflow".into())
                        })?;
                    if end > total_slab_bytes {
                        return Err(ZulufsError::InvalidArgument(format!(
                            "ReadRangeItem end {end} exceeds total_slab_bytes {total_slab_bytes}"
                        )));
                    }
                }
                Ok(UsrbioRequest::ReadRangesPath {
                    items,
                    total_slab_bytes,
                })
            }
        }
        UsrbioOp::SealAndAtomicRename => {
            let p: UsrbioSealRenamePayload = zulufs_common::decode_compact(require_payload()?)?;
            Ok(UsrbioRequest::SealAndAtomicRename {
                handle_id: p.handle_id,
                tmp_path: p.tmp_path,
                dst_path: p.dst_path,
            })
        }
        UsrbioOp::Unlink => Ok(UsrbioRequest::Unlink {
            path: require_str()?,
        }),
        UsrbioOp::Rmdir => Ok(UsrbioRequest::Rmdir {
            path: require_str()?,
        }),
        UsrbioOp::Rename => {
            let p: UsrbioTwoPathPayload = zulufs_common::decode_compact(require_payload()?)?;
            Ok(UsrbioRequest::Rename {
                src: p.src,
                dst: p.dst,
            })
        }
        UsrbioOp::Symlink => {
            let p: UsrbioTwoPathPayload = zulufs_common::decode_compact(require_payload()?)?;
            Ok(UsrbioRequest::Symlink {
                target: p.src,
                link_path: p.dst,
            })
        }
        UsrbioOp::Readlink => Ok(UsrbioRequest::Readlink {
            path: require_str()?,
        }),
        UsrbioOp::Link => {
            let p: UsrbioTwoPathPayload = zulufs_common::decode_compact(require_payload()?)?;
            Ok(UsrbioRequest::Link {
                src: p.src,
                dst: p.dst,
            })
        }
        UsrbioOp::Truncate => {
            let p: UsrbioTruncatePayload = zulufs_common::decode_compact(require_payload()?)?;
            Ok(UsrbioRequest::Truncate {
                path: p.path,
                new_size: p.new_size,
            })
        }
        UsrbioOp::ChunkKvPut => {
            let p = require_payload()?;
            let prefix_hash_128 = (u128::from(sqe.aux_u64) << 64) | u128::from(sqe.aux2_u64);
            let replicas = (sqe.flags as u8).clamp(1, 3);
            Ok(UsrbioRequest::ChunkKvPut {
                model_layout_salt: sqe.inode_id,
                prefix_hash_128,
                replicas,
                data: p.to_vec(),
            })
        }
        UsrbioOp::ChunkKvGet => {
            let max_len = usize::try_from(sqe.length)
                .map_err(|_| ZulufsError::InvalidArgument("ChunkKvGet length overflow".into()))?;
            if max_len > slab_size {
                return Err(ZulufsError::InvalidArgument(format!(
                    "ChunkKvGet max_len {max_len} exceeds session slab_size {slab_size}"
                )));
            }
            let prefix_hash_128 = (u128::from(sqe.aux_u64) << 64) | u128::from(sqe.aux2_u64);
            let replicas = (sqe.flags as u8).clamp(1, 3);
            Ok(UsrbioRequest::ChunkKvGet {
                model_layout_salt: sqe.inode_id,
                prefix_hash_128,
                max_len,
                replicas,
            })
        }
        UsrbioOp::ChunkKvBatchGet => {
            let p = require_payload()?;
            if p.len() < 4 {
                return Err(ZulufsError::InvalidArgument(
                    "short ChunkKvBatchGet payload".into(),
                ));
            }
            let count = u32::from_le_bytes(p[0..4].try_into().expect("4")) as usize;
            let expected = 4usize
                .checked_add(count.saturating_mul(16))
                .ok_or_else(|| ZulufsError::InvalidArgument("ChunkKvBatchGet overflow".into()))?;
            if p.len() != expected {
                return Err(ZulufsError::InvalidArgument(format!(
                    "ChunkKvBatchGet payload len {} != expected {expected}",
                    p.len()
                )));
            }
            let mut prefix_hashes = Vec::with_capacity(count);
            for i in 0..count {
                let off = 4 + i * 16;
                let hi = u64::from_le_bytes(p[off..off + 8].try_into().expect("8"));
                let lo = u64::from_le_bytes(p[off + 8..off + 16].try_into().expect("8"));
                prefix_hashes.push((u128::from(hi) << 64) | u128::from(lo));
            }
            let max_item_len = usize::try_from(sqe.length).map_err(|_| {
                ZulufsError::InvalidArgument("ChunkKvBatchGet max_item_len overflow".into())
            })?;
            if max_item_len > slab_size {
                return Err(ZulufsError::InvalidArgument(format!(
                    "ChunkKvBatchGet max_item_len {max_item_len} exceeds slab_size {slab_size}"
                )));
            }
            let replicas = (sqe.flags as u8).clamp(1, 3);
            Ok(UsrbioRequest::ChunkKvBatchGet {
                model_layout_salt: sqe.inode_id,
                prefix_hashes,
                max_item_len,
                replicas,
            })
        }
        UsrbioOp::ChunkKvDelete => {
            let prefix_hash_128 = (u128::from(sqe.aux_u64) << 64) | u128::from(sqe.aux2_u64);
            let replicas = (sqe.flags as u8).clamp(1, 3);
            Ok(UsrbioRequest::ChunkKvDelete {
                model_layout_salt: sqe.inode_id,
                prefix_hash_128,
                replicas,
            })
        }
    }
}
