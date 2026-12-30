//! Layer-2 Mount Daemon USRBIO server: per-session `0600` `/dev/shm` isolation, `EPOLLHUP`/EOF
//! instant crash cleanup, multi-peer watermarked `QuarantineQueue` + `DualModeTransport` drain,
//! `SCM_RIGHTS` standby pre-warm & cutover handoff foundation (`ADR-0004`, `ADR-0007`).

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering, fence};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::io::Interest;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use zulufs_common::{
    InodeAttr, InodeId, KvNamespaceId, Result, ZulufsError, ephemeral_block_xxh3_64,
    validate_posix_path,
};
use zulufs_transport::{
    DualModeTransport, EndpointAddr, ExternalRmaSlice, RegisteredDmaRegion, UnfencedPeersHandle,
    UnregisteredExternalRegion,
};

use crate::quarantine::UsrbioQuarantineQueue;
use crate::ring_abi::{
    CqEntry, MAX_USRBIO_CHUNK_KV_BATCH_ITEMS, MAX_USRBIO_PATH_BYTES, MAX_USRBIO_READ_RANGES_ITEMS,
    MAX_USRBIO_READ_RANGES_PATH_PAYLOAD_BYTES, MAX_USRBIO_READ_RANGES_UNIQUE_COMPONENTS,
    NO_SLAB_INDEX, RING_FLAG_DAEMON_UPGRADING, RING_FLAG_SESSION_CLOSED, ReadRangeSpec,
    SQE_FLAG_CHUNK_KV_HAS_TTL, SQE_FLAG_CHUNK_KV_REPLICAS_MASK, ShmLayout, ShmRegion, SlabToken,
    SqEntry, UsrbioOp, default_shm_dir, error_to_errno,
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

async fn send_handshake_resp_timeout(
    stream: &UnixStream,
    payload: &[u8],
    fd: Option<std::os::fd::RawFd>,
    timeout: Duration,
    shutdown_rx: &mut tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    tokio::select! {
        _ = async { let _ = shutdown_rx.wait_for(|&sd| sd).await; } => Err(
            ZulufsError::TransportClosed("USRBIO daemon shutting down during handshake".into()),
        ),
        res = tokio::time::timeout(timeout, send_with_fd_async(stream, payload, fd)) => match res {
            Ok(inner) => inner,
            Err(_) => Err(ZulufsError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "USRBIO handshake response timed out",
            ))),
        },
    }
}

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
    pub peer_uid: u32,
    pub peer_gid: u32,
    pub supplementary_gids: Vec<u32>,
    pub mount_subpath: String,
    pub kv_namespace_id: KvNamespaceId,
    pub readonly: bool,
    pub bound_scope: bool,
}

impl SessionIsolationCtx {
    /// Returns `true` if `gid` matches the peer's kernel-authenticated primary GID or any
    /// captured supplementary GID (e.g. Kubernetes `fsGroup`).
    #[inline]
    pub fn in_group(&self, gid: u32) -> bool {
        self.peer_gid == gid || self.supplementary_gids.contains(&gid)
    }
}

/// Captures kernel-authenticated supplementary GIDs via Linux `SO_PEERGROUPS`, failing closed
/// to an empty list when unavailable so privileges are never escalated.
#[cfg(target_os = "linux")]
fn peer_supplementary_groups(fd: std::os::fd::RawFd) -> Vec<u32> {
    const INITIAL_CAP: usize = 64;
    const MAX_GROUPS: usize = 65_536;

    let mut cap = INITIAL_CAP;
    loop {
        let mut buf: Vec<libc::gid_t> = vec![0; cap];
        let mut optlen = match libc::socklen_t::try_from(
            buf.len().saturating_mul(std::mem::size_of::<libc::gid_t>()),
        ) {
            Ok(len) => len,
            Err(_) => return Vec::new(),
        };
        // SAFETY: `fd` is an open connected UNIX stream socket, `buf` provides `optlen` writable
        // bytes properly aligned for `libc::gid_t`, and `optlen` is a valid in/out `socklen_t`.
        let rc = unsafe {
            libc::getsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_PEERGROUPS,
                buf.as_mut_ptr().cast::<libc::c_void>(),
                &mut optlen,
            )
        };
        if rc == 0 {
            let count = (optlen as usize) / std::mem::size_of::<libc::gid_t>();
            buf.truncate(count.min(buf.len()));
            buf.sort_unstable();
            buf.dedup();
            return buf;
        }
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ERANGE) {
            let needed = (optlen as usize).div_ceil(std::mem::size_of::<libc::gid_t>());
            let next_cap = needed.max(cap.saturating_mul(2));
            if next_cap > MAX_GROUPS || next_cap <= cap {
                tracing::warn!(
                    needed,
                    max = MAX_GROUPS,
                    "SO_PEERGROUPS exceeded cap; failing closed to empty supplementary GIDs"
                );
                return Vec::new();
            }
            cap = next_cap;
            continue;
        }
        tracing::debug!(error = %err, "SO_PEERGROUPS unavailable; failing closed to empty supplementary GIDs");
        return Vec::new();
    }
}

#[cfg(not(target_os = "linux"))]
fn peer_supplementary_groups(_fd: std::os::fd::RawFd) -> Vec<u32> {
    Vec::new()
}

/// Request-scoped tracker recording every storage [`EndpointAddr`] touched BEFORE dispatching any
/// storage RPC (including hedged secondary replicas), unfenced DMA slice handles, and spawned
/// background DMA-stopped barriers so timeout/crash/cancel quarantine drains every peer (`ADR-0004`).
#[derive(Clone, Default)]
pub struct ActivePeersTracker {
    peers: Arc<Mutex<Vec<EndpointAddr>>>,
    detached_dma_peers: Arc<Mutex<Vec<EndpointAddr>>>,
    write_unfenced: Arc<Mutex<Option<UnfencedPeersHandle>>>,
    read_unfenced: Arc<Mutex<Option<UnfencedPeersHandle>>>,
    dma_stopped_waiters: Arc<Mutex<Vec<tokio::sync::watch::Receiver<bool>>>>,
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

    pub fn record_detached_dma_peer(&self, peer: EndpointAddr) {
        self.record_peer(peer.clone());
        let mut g = self.detached_dma_peers.lock();
        if !g.contains(&peer) {
            g.push(peer);
        }
    }

    /// Registers a `watch::Receiver<bool>` that resolves to `true` as soon as a spawned
    /// background bridge task has stopped/cancelled its DMA future (strictly before `close`).
    pub fn register_dma_stopped_barrier(&self, rx: tokio::sync::watch::Receiver<bool>) {
        self.dma_stopped_waiters.lock().push(rx);
    }

    /// Returns the number of registered DMA-stopped barriers awaiting drain.
    pub fn pending_dma_barrier_count(&self) -> usize {
        self.dma_stopped_waiters.lock().len()
    }

    /// Awaits all registered DMA-stopped barriers so no background bridge task can still touch
    /// `/dev/shm` slabs or record new peers before quarantine/release runs (`P0-5`).
    pub async fn wait_dma_stopped(&self) {
        loop {
            let waiters: Vec<tokio::sync::watch::Receiver<bool>> = {
                let mut g = self.dma_stopped_waiters.lock();
                std::mem::take(&mut *g)
            };
            if waiters.is_empty() {
                break;
            }
            for mut rx in waiters {
                let _ = rx.wait_for(|&stopped| stopped).await;
            }
        }
    }

    pub(crate) fn attach_write_unfenced(&self, handle: UnfencedPeersHandle) {
        *self.write_unfenced.lock() = Some(handle);
    }

    pub(crate) fn attach_read_unfenced(&self, handle: UnfencedPeersHandle) {
        *self.read_unfenced.lock() = Some(handle);
    }

    pub fn snapshot(&self) -> Vec<EndpointAddr> {
        self.peers.lock().clone()
    }

    pub fn snapshot_detached_dma_peers(&self) -> Vec<EndpointAddr> {
        self.detached_dma_peers.lock().clone()
    }

    /// Deduplicated union of write-slice unfenced peers and detached DMA peers (`P0-5`).
    pub fn snapshot_write_unfenced_peers(&self) -> Vec<EndpointAddr> {
        let mut out = self.detached_dma_peers.lock().clone();
        if let Some(handle) = self.write_unfenced.lock().clone() {
            for ep in handle.snapshot_unfenced_peers() {
                if !out.contains(&ep) {
                    out.push(ep);
                }
            }
        }
        out
    }

    /// Deduplicated union of read-slice unfenced peers and detached DMA peers (`P0-5`).
    pub fn snapshot_read_unfenced_peers(&self) -> Vec<EndpointAddr> {
        let mut out = self.detached_dma_peers.lock().clone();
        if let Some(handle) = self.read_unfenced.lock().clone() {
            for ep in handle.snapshot_unfenced_peers() {
                if !out.contains(&ep) {
                    out.push(ep);
                }
            }
        }
        out
    }
}

fn register_shm_with_fallback(
    transport: &DualModeTransport,
    shm: &Arc<ShmRegion>,
) -> Result<RegisteredDmaRegion> {
    // SAFETY: `shm` (`Arc<ShmRegion>`) is retained as `backing_owner` until after `ibv_dereg_mr`.
    match unsafe {
        transport.register_external_dma_region(shm.base_ptr(), shm.len(), Arc::clone(shm))
    } {
        Ok(reg) => Ok(reg),
        Err(ZulufsError::RdmaUnavailable(reason)) => {
            tracing::warn!(
                shm_bytes = shm.len(),
                %reason,
                "RDMA ibv_reg_mr unavailable for USRBIO /dev/shm region; falling back to UnregisteredExternalRegion"
            );
            // SAFETY: `shm` remains validly mapped for the entire lifetime of `backing_owner`.
            let fallback = unsafe {
                UnregisteredExternalRegion::new(
                    shm.base_ptr(),
                    shm.len(),
                    Arc::clone(shm) as Arc<dyn std::any::Any + Send + Sync>,
                )
            };
            Ok(RegisteredDmaRegion::new(fallback, false))
        }
        Err(err) => Err(err),
    }
}

/// Zero-copy DMA-pinned write payload view directly into a client `/dev/shm` Write slab
/// (backed by the session's `ibv_reg_mr` registration when RDMA is active, `ADR-0004`).
#[derive(Debug, Clone)]
pub struct UsrbioWritePayload {
    slice: ExternalRmaSlice,
}

impl UsrbioWritePayload {
    pub fn new(slice: ExternalRmaSlice) -> Self {
        Self { slice }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.slice.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.slice.is_empty()
    }

    #[inline]
    pub fn as_dma_slice(&self) -> &ExternalRmaSlice {
        &self.slice
    }

    #[inline]
    pub fn into_dma_slice(self) -> ExternalRmaSlice {
        self.slice
    }

    pub fn subslice(&self, offset: usize, len: usize) -> Result<Self> {
        Ok(Self {
            slice: self.slice.subslice(offset, len)?,
        })
    }

    /// Volatile copy out to a `Vec<u8>` (used by small inline/test paths).
    pub fn to_vec_volatile(&self) -> Vec<u8> {
        self.slice.to_vec_volatile()
    }
}

/// Zero-copy DMA-pinned destination view directly into a pre-acquired `/dev/shm` Read slab
/// (backed by the session's `ibv_reg_mr` registration when RDMA is active, `ADR-0004`).
#[derive(Debug, Clone)]
pub struct UsrbioReadTarget {
    slice: ExternalRmaSlice,
}

impl UsrbioReadTarget {
    pub fn new(slice: ExternalRmaSlice) -> Self {
        Self { slice }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.slice.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.slice.is_empty()
    }

    #[inline]
    pub fn as_dma_slice(&self) -> &ExternalRmaSlice {
        &self.slice
    }

    #[inline]
    pub fn into_dma_slice(self) -> ExternalRmaSlice {
        self.slice
    }

    pub fn subslice(&self, offset: usize, len: usize) -> Result<Self> {
        Ok(Self {
            slice: self.slice.subslice(offset, len)?,
        })
    }

    pub fn write_volatile(&self, offset: usize, src: &[u8]) -> Result<()> {
        self.slice.write_volatile_from(offset, src)
    }

    pub fn zero_volatile(&self, offset: usize, len: usize) -> Result<()> {
        self.slice.zero_volatile(offset, len)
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
        dst: Option<UsrbioReadTarget>,
    },
    PreadHandle {
        handle_id: u64,
        offset: u64,
        len: usize,
        dst: Option<UsrbioReadTarget>,
    },
    PwritePath {
        path: String,
        offset: u64,
        data: UsrbioWritePayload,
    },
    PwriteHandle {
        handle_id: u64,
        offset: u64,
        data: UsrbioWritePayload,
    },
    ReadRangesPath {
        items: Vec<ReadRangeItem>,
        total_slab_bytes: usize,
        dst: Option<UsrbioReadTarget>,
    },
    ReadRangesInode {
        specs: Vec<ReadRangeSpec>,
        total_slab_bytes: usize,
        dst: Option<UsrbioReadTarget>,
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
        ttl_ms: Option<u64>,
        data: UsrbioWritePayload,
    },
    /// `256-bit` `Chunk KV` get (`0` Write slab consumed — 24 B inline in `SqEntry`).
    ChunkKvGet {
        model_layout_salt: u64,
        prefix_hash_128: u128,
        max_len: usize,
        replicas: u8,
        dst: Option<UsrbioReadTarget>,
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
    /// Zero-copy DMA read completed directly into the pre-acquired `/dev/shm` Read slab (`0` copies!).
    DmaReadCompleted {
        bytes_transferred: usize,
        aux_flags: u32,
    },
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
    /// Deadline for receiving the initial `HandshakeReq` and sending `HandshakeResp`.
    pub handshake_timeout: Duration,
    /// Global limit on concurrent pre-handshake UNIX connections across all listeners.
    pub max_pending_handshakes_global: usize,
    /// Per-listener limit on concurrent pre-handshake UNIX connections.
    pub max_pending_handshakes_per_listener: usize,
    /// Per-UID limit on concurrent pre-handshake UNIX connections.
    pub max_pending_handshakes_per_uid: usize,
    /// Global limit on concurrent active USRBIO sessions.
    pub max_active_sessions_global: usize,
    /// Per-listener limit on concurrent active USRBIO sessions.
    pub max_active_sessions_per_listener: usize,
    /// Per-UID limit on concurrent active USRBIO sessions.
    pub max_active_sessions_per_uid: usize,
    /// Global limit on total allocated SHM bytes across active/quarantined sessions.
    pub max_total_shm_bytes_global: usize,
    /// Per-listener limit on total allocated SHM bytes across active/quarantined sessions.
    pub max_total_shm_bytes_per_listener: usize,
    /// Per-UID limit on total allocated SHM bytes across active/quarantined sessions.
    pub max_total_shm_bytes_per_uid: usize,
    /// Per-session weighted in-flight USRBIO work budget (caps concurrent heavy ops per client).
    pub max_inflight_work_per_session: usize,
    /// Per-listener weighted in-flight USRBIO work budget (isolates tenants on separate sockets).
    pub max_inflight_work_per_listener: usize,
    /// Global weighted in-flight USRBIO work budget across the Mount Daemon.
    pub max_inflight_work_global: usize,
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
            handshake_timeout: Duration::from_secs(5),
            max_pending_handshakes_global: 256,
            max_pending_handshakes_per_listener: 16,
            max_pending_handshakes_per_uid: 128,
            max_active_sessions_global: 1024,
            max_active_sessions_per_listener: 64,
            max_active_sessions_per_uid: 256,
            max_total_shm_bytes_global: 4 * 1024 * 1024 * 1024,
            max_total_shm_bytes_per_listener: 512 * 1024 * 1024,
            max_total_shm_bytes_per_uid: 2 * 1024 * 1024 * 1024,
            max_inflight_work_per_session: 64,
            max_inflight_work_per_listener: 128,
            max_inflight_work_global: 512,
        }
    }
}

#[derive(Default)]
struct QuotaCounters {
    pending_global: usize,
    pending_by_listener: HashMap<PathBuf, usize>,
    pending_by_uid: HashMap<u32, usize>,
    active_global: usize,
    active_by_listener: HashMap<PathBuf, usize>,
    active_by_uid: HashMap<u32, usize>,
    shm_bytes_global: usize,
    shm_bytes_by_listener: HashMap<PathBuf, usize>,
    shm_bytes_by_uid: HashMap<u32, usize>,
}

fn dec_or_remove<K: Eq + std::hash::Hash>(map: &mut HashMap<K, usize>, key: &K, amount: usize) {
    if let Some(val) = map.get_mut(key) {
        *val = val.saturating_sub(amount);
        if *val == 0 {
            map.remove(key);
        }
    }
}

#[derive(Clone, Copy)]
struct QuotaLimits {
    pending_global: usize,
    pending_per_listener: usize,
    pending_per_uid: usize,
    active_global: usize,
    active_per_listener: usize,
    active_per_uid: usize,
    shm_global: usize,
    shm_per_listener: usize,
    shm_per_uid: usize,
    work_per_session: usize,
    work_per_listener: usize,
    work_global: usize,
}

impl From<&UsrbioDaemonConfig> for QuotaLimits {
    fn from(cfg: &UsrbioDaemonConfig) -> Self {
        Self {
            pending_global: cfg.max_pending_handshakes_global,
            pending_per_listener: cfg.max_pending_handshakes_per_listener,
            pending_per_uid: cfg.max_pending_handshakes_per_uid,
            active_global: cfg.max_active_sessions_global,
            active_per_listener: cfg.max_active_sessions_per_listener,
            active_per_uid: cfg.max_active_sessions_per_uid,
            shm_global: cfg.max_total_shm_bytes_global,
            shm_per_listener: cfg.max_total_shm_bytes_per_listener,
            shm_per_uid: cfg.max_total_shm_bytes_per_uid,
            work_per_session: cfg.max_inflight_work_per_session,
            work_per_listener: cfg.max_inflight_work_per_listener,
            work_global: cfg.max_inflight_work_global,
        }
    }
}

struct SessionQuotaTracker {
    limits: QuotaLimits,
    counters: Mutex<QuotaCounters>,
    global_work_semaphore: Arc<Semaphore>,
    listener_work_semaphores: Mutex<HashMap<PathBuf, Weak<Semaphore>>>,
}

impl SessionQuotaTracker {
    fn new(cfg: &UsrbioDaemonConfig) -> Arc<Self> {
        let limits = QuotaLimits::from(cfg);
        Arc::new(Self {
            limits,
            counters: Mutex::new(QuotaCounters::default()),
            global_work_semaphore: Arc::new(Semaphore::new(limits.work_global.max(1))),
            listener_work_semaphores: Mutex::new(HashMap::new()),
        })
    }

    fn listener_work_semaphore(&self, listener_key: &Path) -> Arc<Semaphore> {
        let mut map = self.listener_work_semaphores.lock();
        if let Some(existing) = map.get(listener_key).and_then(Weak::upgrade) {
            return existing;
        }
        map.retain(|_, weak| weak.strong_count() > 0);
        let sem = Arc::new(Semaphore::new(self.limits.work_per_listener.max(1)));
        map.insert(listener_key.to_path_buf(), Arc::downgrade(&sem));
        sem
    }

    fn global_work_semaphore(&self) -> &Arc<Semaphore> {
        &self.global_work_semaphore
    }

    fn new_session_work_semaphore(&self) -> Arc<Semaphore> {
        Arc::new(Semaphore::new(self.limits.work_per_session.max(1)))
    }

    fn max_acquirable_work_weight(&self) -> u32 {
        let cap = self
            .limits
            .work_per_session
            .min(self.limits.work_per_listener)
            .min(self.limits.work_global)
            .max(1);
        u32::try_from(cap).unwrap_or(u32::MAX)
    }

    fn try_acquire_pending(
        self: &Arc<Self>,
        listener_key: &Path,
        uid: u32,
    ) -> Result<PendingHandshakeGuard> {
        let mut c = self.counters.lock();
        if c.pending_global >= self.limits.pending_global {
            return Err(ZulufsError::Busy(format!(
                "USRBIO global pending handshake limit reached ({})",
                self.limits.pending_global
            )));
        }
        let l_cur = c
            .pending_by_listener
            .get(listener_key)
            .copied()
            .unwrap_or(0);
        if l_cur >= self.limits.pending_per_listener {
            return Err(ZulufsError::Busy(format!(
                "USRBIO listener pending handshake limit reached ({}) on {}",
                self.limits.pending_per_listener,
                listener_key.display()
            )));
        }
        let u_cur = c.pending_by_uid.get(&uid).copied().unwrap_or(0);
        if u_cur >= self.limits.pending_per_uid {
            return Err(ZulufsError::Busy(format!(
                "USRBIO UID {uid} pending handshake limit reached ({})",
                self.limits.pending_per_uid
            )));
        }
        c.pending_global = c.pending_global.saturating_add(1);
        *c.pending_by_listener
            .entry(listener_key.to_path_buf())
            .or_insert(0) += 1;
        *c.pending_by_uid.entry(uid).or_insert(0) += 1;
        Ok(PendingHandshakeGuard {
            tracker: Arc::clone(self),
            listener_key: listener_key.to_path_buf(),
            uid,
        })
    }

    fn try_acquire_active(
        self: &Arc<Self>,
        listener_key: &Path,
        uid: u32,
        shm_bytes: usize,
    ) -> Result<ActiveSessionGuard> {
        let mut c = self.counters.lock();
        if c.active_global >= self.limits.active_global {
            return Err(ZulufsError::Busy(format!(
                "USRBIO global active session limit reached ({})",
                self.limits.active_global
            )));
        }
        let l_active = c.active_by_listener.get(listener_key).copied().unwrap_or(0);
        if l_active >= self.limits.active_per_listener {
            return Err(ZulufsError::Busy(format!(
                "USRBIO listener active session limit reached ({}) on {}",
                self.limits.active_per_listener,
                listener_key.display()
            )));
        }
        let u_active = c.active_by_uid.get(&uid).copied().unwrap_or(0);
        if u_active >= self.limits.active_per_uid {
            return Err(ZulufsError::Busy(format!(
                "USRBIO UID {uid} active session limit reached ({})",
                self.limits.active_per_uid
            )));
        }
        if c.shm_bytes_global
            .checked_add(shm_bytes)
            .is_none_or(|n| n > self.limits.shm_global)
        {
            return Err(ZulufsError::Busy(format!(
                "USRBIO global SHM byte quota exceeded ({} bytes)",
                self.limits.shm_global
            )));
        }
        let l_shm = c
            .shm_bytes_by_listener
            .get(listener_key)
            .copied()
            .unwrap_or(0);
        if l_shm
            .checked_add(shm_bytes)
            .is_none_or(|n| n > self.limits.shm_per_listener)
        {
            return Err(ZulufsError::Busy(format!(
                "USRBIO listener SHM byte quota exceeded ({} bytes) on {}",
                self.limits.shm_per_listener,
                listener_key.display()
            )));
        }
        let u_shm = c.shm_bytes_by_uid.get(&uid).copied().unwrap_or(0);
        if u_shm
            .checked_add(shm_bytes)
            .is_none_or(|n| n > self.limits.shm_per_uid)
        {
            return Err(ZulufsError::Busy(format!(
                "USRBIO UID {uid} SHM byte quota exceeded ({} bytes)",
                self.limits.shm_per_uid
            )));
        }
        c.active_global = c.active_global.saturating_add(1);
        *c.active_by_listener
            .entry(listener_key.to_path_buf())
            .or_insert(0) += 1;
        *c.active_by_uid.entry(uid).or_insert(0) += 1;
        c.shm_bytes_global = c.shm_bytes_global.saturating_add(shm_bytes);
        *c.shm_bytes_by_listener
            .entry(listener_key.to_path_buf())
            .or_insert(0) += shm_bytes;
        *c.shm_bytes_by_uid.entry(uid).or_insert(0) += shm_bytes;
        let shm_hold = Arc::new(ShmQuotaHold {
            tracker: Arc::clone(self),
            listener_key: Some(listener_key.to_path_buf()),
            uid,
            shm_bytes,
        });
        Ok(ActiveSessionGuard {
            shm_hold,
            session_slot_released: AtomicBool::new(false),
        })
    }

    fn record_adopted(
        self: &Arc<Self>,
        listener_key: Option<PathBuf>,
        uid: u32,
        shm_bytes: usize,
    ) -> ActiveSessionGuard {
        let mut c = self.counters.lock();
        c.active_global = c.active_global.saturating_add(1);
        if let Some(ref key) = listener_key {
            *c.active_by_listener.entry(key.clone()).or_insert(0) += 1;
            *c.shm_bytes_by_listener.entry(key.clone()).or_insert(0) += shm_bytes;
        }
        *c.active_by_uid.entry(uid).or_insert(0) += 1;
        c.shm_bytes_global = c.shm_bytes_global.saturating_add(shm_bytes);
        *c.shm_bytes_by_uid.entry(uid).or_insert(0) += shm_bytes;
        let shm_hold = Arc::new(ShmQuotaHold {
            tracker: Arc::clone(self),
            listener_key,
            uid,
            shm_bytes,
        });
        ActiveSessionGuard {
            shm_hold,
            session_slot_released: AtomicBool::new(false),
        }
    }
}

struct PendingHandshakeGuard {
    tracker: Arc<SessionQuotaTracker>,
    listener_key: PathBuf,
    uid: u32,
}

impl Drop for PendingHandshakeGuard {
    fn drop(&mut self) {
        let mut c = self.tracker.counters.lock();
        c.pending_global = c.pending_global.saturating_sub(1);
        dec_or_remove(&mut c.pending_by_listener, &self.listener_key, 1);
        dec_or_remove(&mut c.pending_by_uid, &self.uid, 1);
    }
}

/// Ref-counted reservation for a session's `/dev/shm` byte quota shared between
/// [`ActiveSessionGuard`] and any quarantined [`SlabLease`] entries keeping `Arc<ShmRegion>`
/// mapped past client disconnect until hardware/TCP drain fencing finishes.
struct ShmQuotaHold {
    tracker: Arc<SessionQuotaTracker>,
    listener_key: Option<PathBuf>,
    uid: u32,
    shm_bytes: usize,
}

impl Drop for ShmQuotaHold {
    fn drop(&mut self) {
        let mut c = self.tracker.counters.lock();
        c.shm_bytes_global = c.shm_bytes_global.saturating_sub(self.shm_bytes);
        if let Some(ref key) = self.listener_key {
            dec_or_remove(&mut c.shm_bytes_by_listener, key, self.shm_bytes);
        }
        dec_or_remove(&mut c.shm_bytes_by_uid, &self.uid, self.shm_bytes);
    }
}

struct ActiveSessionGuard {
    shm_hold: Arc<ShmQuotaHold>,
    session_slot_released: AtomicBool,
}

impl ActiveSessionGuard {
    fn shm_hold(&self) -> Arc<ShmQuotaHold> {
        Arc::clone(&self.shm_hold)
    }

    fn listener_key(&self) -> Option<&PathBuf> {
        self.shm_hold.listener_key.as_ref()
    }

    fn release_session_slot(&self) {
        if self
            .session_slot_released
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            let mut c = self.shm_hold.tracker.counters.lock();
            c.active_global = c.active_global.saturating_sub(1);
            if let Some(ref key) = self.shm_hold.listener_key {
                dec_or_remove(&mut c.active_by_listener, key, 1);
            }
            dec_or_remove(&mut c.active_by_uid, &self.shm_hold.uid, 1);
        }
    }
}

impl Drop for ActiveSessionGuard {
    fn drop(&mut self) {
        self.release_session_slot();
    }
}

struct DaemonCursors {
    sq_head: u64,
    cq_tail: u64,
    free_write_tail: u64,
    return_read_head: u64,
}

type InFlightTaskEntry = (
    JoinHandle<()>,
    Option<SlabLease>,
    Option<SlabLease>,
    ActivePeersTracker,
);
type InFlightTasksMap = Arc<Mutex<HashMap<u64, InFlightTaskEntry>>>;

struct WorkPermitsGuard {
    _global: OwnedSemaphorePermit,
    _listener: Option<OwnedSemaphorePermit>,
    _session: OwnedSemaphorePermit,
}

async fn acquire_work_permits(
    session: &ActiveSession,
    global_sem: &Arc<Semaphore>,
    weight: u32,
) -> Result<WorkPermitsGuard> {
    // Acquire strictly in monotonic hierarchy order: session -> listener -> global.
    let session_permit = Arc::clone(&session.work_semaphore)
        .acquire_many_owned(weight)
        .await
        .map_err(|_| ZulufsError::TransportClosed("USRBIO session work semaphore closed".into()))?;
    let listener_permit =
        match session.listener_work_semaphore {
            Some(ref sem) => Some(Arc::clone(sem).acquire_many_owned(weight).await.map_err(
                |_| ZulufsError::TransportClosed("USRBIO listener work semaphore closed".into()),
            )?),
            None => None,
        };
    let global_permit = Arc::clone(global_sem)
        .acquire_many_owned(weight)
        .await
        .map_err(|_| ZulufsError::TransportClosed("USRBIO global work semaphore closed".into()))?;
    Ok(WorkPermitsGuard {
        _global: global_permit,
        _listener: listener_permit,
        _session: session_permit,
    })
}

fn request_work_weight(req: &UsrbioRequest) -> u32 {
    match req {
        UsrbioRequest::ReadRangesPath { items, .. } => items.len().max(1).div_ceil(4) as u32,
        UsrbioRequest::ReadRangesInode { specs, .. } => specs.len().max(1).div_ceil(4) as u32,
        UsrbioRequest::ChunkKvBatchGet { prefix_hashes, .. } => {
            prefix_hashes.len().max(1).div_ceil(16) as u32
        }
        _ => 1,
    }
}

struct ActiveSession {
    ctx: SessionIsolationCtx,
    ring_config: SessionRingConfig,
    shm: Arc<ShmRegion>,
    /// Per-session `/dev/shm` RDMA `ibv_mr` registration (or zero-copy fallback view on TCP-only).
    registered_shm: RegisteredDmaRegion,
    allocator: Arc<SlabAllocator>,
    quota_guard: ActiveSessionGuard,
    work_semaphore: Arc<Semaphore>,
    listener_work_semaphore: Option<Arc<Semaphore>>,
    cursors: Mutex<DaemonCursors>,
    in_flight_tasks: InFlightTasksMap,
    alive: AtomicBool,
    protocol_violated: AtomicBool,
    handoff_paused: AtomicBool,
    loop_paused: AtomicBool,
    handoff_frozen: AtomicBool,
    handoff_exit: AtomicBool,
    sock_fd: Mutex<Option<std::os::fd::RawFd>>,
    ring_notify: Notify,
}

impl ActiveSession {
    /// Builds a bounds-checked zero-copy [`ExternalRmaSlice`] pointing directly into `lease`'s
    /// `/dev/shm` slab (pinning both `RegisteredDmaRegion` and `SlabLease` until dropped).
    fn slab_dma_slice(
        &self,
        lease: &SlabLease,
        rel_offset: usize,
        len: usize,
    ) -> Result<ExternalRmaSlice> {
        let slab_size = self.shm.layout().slab_size as usize;
        let end = rel_offset
            .checked_add(len)
            .ok_or_else(|| ZulufsError::InvalidArgument("slab DMA slice offset overflow".into()))?;
        if end > slab_size {
            return Err(ZulufsError::InvalidArgument(format!(
                "slab DMA slice [{rel_offset}..{end}) exceeds slab_size {slab_size}"
            )));
        }
        let slab_base = self.shm.slab_byte_offset(lease.slab_index)?;
        self.registered_shm
            .slice(slab_base + rel_offset, len, Some(Arc::new(lease.clone())))
    }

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

    fn drain_return_read_ring(&self) -> std::result::Result<usize, u64> {
        let mut c = self.cursors.lock();
        let rr_tail = self.shm.return_read_tail().load(Ordering::Acquire);
        let avail = rr_tail.wrapping_sub(c.return_read_head);
        let max_rr = u64::from(self.shm.layout().return_read_ring_cap);
        if avail > max_rr {
            return Err(avail);
        }
        let mut returned = 0usize;
        for _ in 0..avail {
            let tok = self.shm.read_return_read_token_volatile(c.return_read_head);
            c.return_read_head = c.return_read_head.wrapping_add(1);
            if self.allocator.complete_client_read_release(tok) {
                returned += 1;
            }
        }
        if avail > 0 {
            self.shm
                .return_read_head()
                .store(c.return_read_head, Ordering::Release);
        }
        Ok(returned)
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

type PrewarmedShmEntry = (PrewarmSessionMeta, Arc<ShmRegion>, RegisteredDmaRegion);

/// Node-shared Mount Daemon USRBIO server managing per-session isolated `/dev/shm` rings.
pub struct UsrbioDaemon {
    config: UsrbioDaemonConfig,
    backend: Arc<dyn UsrbioBackend>,
    transport: Arc<DualModeTransport>,
    quarantine: Arc<UsrbioQuarantineQueue>,
    quotas: Arc<SessionQuotaTracker>,
    sessions: Arc<Mutex<HashMap<u64, Arc<ActiveSession>>>>,
    /// Standby-side pre-warmed `shm_fd` mappings + `ibv_reg_mr` registrations keyed by
    /// `session_id` awaiting `< 50 ms` cutover (`ADR-0007`).
    prewarmed_shms: Mutex<HashMap<u64, PrewarmedShmEntry>>,
    /// Outgoing-side `session_id`s already exported during `export_sessions_for_prewarm`.
    exported_prewarm_ids: Mutex<HashSet<u64>>,
    upgrading: Arc<AtomicBool>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    accept_task: Mutex<Option<JoinHandle<()>>>,
    /// `(st_dev, st_ino)` of the bound primary socket so rollback can detect external unlink/replace.
    primary_sock_inode: Mutex<Option<(u64, u64)>>,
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
        let quotas = SessionQuotaTracker::new(&config);
        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        Arc::new(Self {
            config,
            backend,
            transport,
            quarantine: Arc::new(UsrbioQuarantineQueue::new()),
            quotas,
            sessions: Arc::new(Mutex::new(HashMap::new())),
            prewarmed_shms: Mutex::new(HashMap::new()),
            exported_prewarm_ids: Mutex::new(HashSet::new()),
            upgrading: Arc::new(AtomicBool::new(false)),
            shutdown_tx,
            accept_task: Mutex::new(None),
            primary_sock_inode: Mutex::new(None),
            bound_listeners: Mutex::new(HashMap::new()),
        })
    }

    fn accept_and_gate_connection(
        self: &Arc<Self>,
        stream: UnixStream,
        listener_key: PathBuf,
        enforced_scope: Option<BoundListenerScope>,
        shutdown_rx: &tokio::sync::watch::Receiver<bool>,
    ) {
        if let Err(err) = set_cloexec(stream.as_raw_fd()) {
            tracing::debug!(error = %err, "failed to set cloexec on accepted USRBIO socket");
            return;
        }
        configure_socket_nosigpipe(stream.as_raw_fd());
        let peer_cred = match stream.peer_cred() {
            Ok(cred) => cred,
            Err(err) => {
                tracing::debug!(error = %err, "failed reading peer_cred on accepted USRBIO socket");
                return;
            }
        };
        let peer_uid = peer_cred.uid();
        if enforced_scope.is_none() {
            // SAFETY: `geteuid` is a thread-safe libc query with no preconditions.
            let daemon_euid = unsafe { libc::geteuid() };
            if peer_uid != daemon_euid && peer_uid != 0 {
                tracing::debug!(
                    uid = peer_uid,
                    daemon_euid,
                    "denied unbound primary USRBIO socket before spawn"
                );
                return;
            }
        }
        let pending_guard = match self.quotas.try_acquire_pending(&listener_key, peer_uid) {
            Ok(guard) => guard,
            Err(err) => {
                tracing::debug!(
                    sock = %listener_key.display(),
                    uid = peer_uid,
                    error = %err,
                    "USRBIO connection rejected before spawn by pending handshake quota"
                );
                return;
            }
        };
        let d = Arc::clone(self);
        let sd_rx = shutdown_rx.clone();
        tokio::spawn(async move {
            if let Err(err) = d
                .handle_new_connection_with_scope(
                    stream,
                    sd_rx,
                    listener_key,
                    enforced_scope,
                    peer_cred,
                    pending_guard,
                )
                .await
            {
                tracing::debug!(error = %err, "USRBIO connection ended");
            }
        });
    }

    /// Activates the primary UNIX domain socket listener on a standby daemon AFTER outgoing
    /// has stopped accepting new handshakes (`ADR-0007`).
    pub fn activate_listeners_after_cutover(self: &Arc<Self>) -> Result<()> {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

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
        if let Err(err) = set_cloexec(listener.as_raw_fd()).and_then(|()| {
            std::fs::set_permissions(
                &self.config.socket_path,
                std::fs::Permissions::from_mode(0o600),
            )
            .map_err(ZulufsError::Io)
        }) {
            let _ = std::fs::remove_file(&self.config.socket_path);
            return Err(err);
        }
        let sock_id = std::fs::symlink_metadata(&self.config.socket_path)
            .ok()
            .map(|m| (m.dev(), m.ino()));

        let d = Arc::clone(self);
        let sock_path = self.config.socket_path.clone();
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = async { let _ = shutdown_rx.wait_for(|&sd| sd).await; } => break,
                    res = listener.accept() => {
                        match res {
                            Ok((stream, _addr)) => {
                                d.accept_and_gate_connection(
                                    stream,
                                    sock_path.clone(),
                                    None,
                                    &shutdown_rx,
                                );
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
        *self.primary_sock_inode.lock() = sock_id;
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
        sock_path: PathBuf,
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
                                d.accept_and_gate_connection(
                                    stream,
                                    sock_path.clone(),
                                    Some(scope.clone()),
                                    &shutdown_rx,
                                );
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
        let handle =
            self.spawn_bound_listener_accept_task(sock_path.clone(), tokio_listener, scope.clone());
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
        validate_posix_path(&enforced_mount_subpath)?;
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

    fn prepare_bound_listeners(&self) -> Result<Vec<(PathBuf, UnixListener, BoundListenerScope)>> {
        let map = self.bound_listeners.lock();
        let mut prepared = Vec::new();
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
        Ok(prepared)
    }

    fn attach_prepared_bound_listeners(
        self: &Arc<Self>,
        prepared: Vec<(PathBuf, UnixListener, BoundListenerScope)>,
    ) -> usize {
        let mut map = self.bound_listeners.lock();
        let started = prepared.len();
        for (sock_path, tokio_listener, scope) in prepared {
            if let Some(entry) = map.get_mut(&sock_path) {
                entry.accept_task = Some(self.spawn_bound_listener_accept_task(
                    sock_path.clone(),
                    tokio_listener,
                    scope,
                ));
            }
        }
        started
    }

    /// Spawns accept loops for all paused bound UNIX listeners previously staged via
    /// [`Self::adopt_bound_listeners_paused`], preserving each original `S_IFSOCK` inode.
    pub fn activate_bound_listeners_after_cutover(self: &Arc<Self>) -> Result<usize> {
        let prepared = self.prepare_bound_listeners()?;
        Ok(self.attach_prepared_bound_listeners(prepared))
    }

    /// Prepares all paused bound UNIX listeners BEFORE unlinking/binding the primary socket,
    /// then activates the primary listener and attaches all bound-listener accept tasks so a
    /// bound-listener clone error never replaces the outgoing daemon's live primary inode.
    pub fn activate_all_listeners_after_cutover(self: &Arc<Self>) -> Result<usize> {
        let prepared = self.prepare_bound_listeners()?;
        self.activate_listeners_after_cutover()?;
        Ok(self.attach_prepared_bound_listeners(prepared))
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

    /// Registers a pre-warmed `ShmRegion` directly on standby, immediately running `ibv_reg_mr`
    /// pinning via `self.transport.register_external_dma_region` at `0 ms` pause (`ADR-0007`),
    /// falling back to `UnregisteredExternalRegion` on `RdmaUnavailable` and returning any fatal
    /// error (`P2-1`).
    pub fn insert_prewarmed_shm(
        &self,
        meta: PrewarmSessionMeta,
        shm: Arc<ShmRegion>,
    ) -> Result<()> {
        let registered = register_shm_with_fallback(&self.transport, &shm)?;
        self.prewarmed_shms
            .lock()
            .insert(meta.session_id, (meta, shm, registered));
        Ok(())
    }

    /// Inserts a pre-warmed `ShmRegion` alongside its already-pinned [`RegisteredDmaRegion`]
    /// (pre-registered during standby Phase 1 prior to `PREWARM_OK`, `ADR-0007`).
    pub fn insert_prewarmed_shm_with_mr(
        &self,
        meta: PrewarmSessionMeta,
        shm: Arc<ShmRegion>,
        registered: RegisteredDmaRegion,
    ) {
        self.prewarmed_shms
            .lock()
            .insert(meta.session_id, (meta, shm, registered));
    }

    /// Number of pre-warmed standby `/dev/shm` sessions currently pinned and awaiting cutover.
    pub fn prewarmed_mr_count(&self) -> usize {
        self.prewarmed_shms.lock().len()
    }

    /// Number of active sessions with a registered `/dev/shm` DMA region.
    pub fn registered_session_mr_count(&self) -> usize {
        self.sessions.lock().len()
    }

    /// Number of active sessions whose `/dev/shm` arena is pinned by a hardware/simulated `ibv_mr`.
    pub fn hw_registered_session_mr_count(&self) -> usize {
        self.sessions
            .lock()
            .values()
            .filter(|s| s.registered_shm.is_hw_registered())
            .count()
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
        use std::os::unix::fs::MetadataExt;

        self.resume_sessions_after_aborted_handoff();
        let expected_primary = *self.primary_sock_inode.lock();
        if let Some(expected_id) = expected_primary {
            let current_id = std::fs::symlink_metadata(&self.config.socket_path)
                .ok()
                .map(|m| (m.dev(), m.ino()));
            if current_id != Some(expected_id) {
                if let Some(stale) = self.accept_task.lock().take() {
                    stale.abort();
                }
                if let Err(err) = self.activate_listeners_after_cutover() {
                    tracing::warn!(
                        sock = %self.config.socket_path.display(),
                        error = %err,
                        "failed to restore primary USRBIO listener after aborted handoff"
                    );
                }
            }
        }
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
                    entry.accept_task = Some(self.spawn_bound_listener_accept_task(
                        sock_path.clone(),
                        tokio_listener,
                        entry.scope.clone(),
                    ));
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
                    if sess.protocol_violated.load(Ordering::Acquire) {
                        sess.ring_notify.notify_waiters();
                        all_paused = false;
                        continue;
                    }
                    if let Err(avail) = sess.drain_return_read_ring() {
                        tracing::warn!(
                            session_id = sess.ctx.session_id,
                            avail,
                            cap = sess.shm.layout().return_read_ring_cap,
                            "untrusted client corrupted return_read_tail during handoff drain; disconnecting"
                        );
                        sess.protocol_violated.store(true, Ordering::Release);
                        sess.ring_notify.notify_waiters();
                        all_paused = false;
                        continue;
                    }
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
                let mut violated = false;
                {
                    let map = self.sessions.lock();
                    for sess in map.values() {
                        sess.handoff_frozen.store(true, Ordering::Release);
                        if let Err(avail) = sess.drain_return_read_ring() {
                            tracing::warn!(
                                session_id = sess.ctx.session_id,
                                avail,
                                cap = sess.shm.layout().return_read_ring_cap,
                                "untrusted client corrupted return_read_tail while freezing handoff; disconnecting"
                            );
                            sess.protocol_violated.store(true, Ordering::Release);
                            sess.ring_notify.notify_waiters();
                            violated = true;
                        }
                    }
                    if violated {
                        for sess in map.values() {
                            sess.handoff_frozen.store(false, Ordering::Release);
                        }
                    }
                }
                if !violated {
                    return Ok(());
                }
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
                peer_uid: sess.ctx.peer_uid,
                peer_gid: sess.ctx.peer_gid,
                supplementary_gids: sess.ctx.supplementary_gids.clone(),
                mount_subpath: sess.ctx.mount_subpath.clone(),
                kv_namespace_id: sess.ctx.kv_namespace_id.0,
                readonly: sess.ctx.readonly,
                bound_scope: sess.ctx.bound_scope,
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
                peer_uid: sess.ctx.peer_uid,
                peer_gid: sess.ctx.peer_gid,
                supplementary_gids: sess.ctx.supplementary_gids.clone(),
                mount_subpath: sess.ctx.mount_subpath.clone(),
                kv_namespace_id: sess.ctx.kv_namespace_id.0,
                readonly: sess.ctx.readonly,
                bound_scope: sess.ctx.bound_scope,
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
                peer_uid: sess.ctx.peer_uid,
                peer_gid: sess.ctx.peer_gid,
                supplementary_gids: sess.ctx.supplementary_gids.clone(),
                next_session_id,
                mount_subpath: sess.ctx.mount_subpath.clone(),
                kv_namespace_id: sess.ctx.kv_namespace_id.0,
                readonly: sess.ctx.readonly,
                bound_scope: sess.ctx.bound_scope,
                listener_key: sess.quota_guard.listener_key().cloned(),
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
            // Pre-register duplicated `/dev/shm` arena via `ibv_reg_mr` during Phase 1 (`ADR-0007`),
            // falling back cleanly to `UnregisteredExternalRegion` on `RdmaUnavailable` (`P2-1`).
            let registered = register_shm_with_fallback(&self.transport, &shm)?;
            self.prewarmed_shms
                .lock()
                .insert(meta.session_id, (meta, shm, registered));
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
            let Some((_, shm, registered_shm)) = prewarmed.remove(&cursor.session_id) else {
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

            let listener_work_semaphore = cursor
                .listener_key
                .as_deref()
                .map(|k| self.quotas.listener_work_semaphore(k));
            let quota_guard = self.quotas.record_adopted(
                cursor.listener_key,
                cursor.peer_uid,
                shm.layout().total_bytes,
            );
            let session = Arc::new(ActiveSession {
                ctx: SessionIsolationCtx {
                    session_id: cursor.session_id,
                    client_pid: cursor.client_pid,
                    peer_uid: cursor.peer_uid,
                    peer_gid: cursor.peer_gid,
                    supplementary_gids: cursor.supplementary_gids,
                    mount_subpath: cursor.mount_subpath,
                    kv_namespace_id: KvNamespaceId(cursor.kv_namespace_id),
                    readonly: cursor.readonly,
                    bound_scope: cursor.bound_scope,
                },
                ring_config: cursor.ring_config,
                shm: Arc::clone(&shm),
                registered_shm,
                allocator,
                quota_guard,
                work_semaphore: self.quotas.new_session_work_semaphore(),
                listener_work_semaphore,
                cursors: Mutex::new(DaemonCursors {
                    sq_head: cursor.sq_head,
                    cq_tail: cursor.cq_tail,
                    free_write_tail: cursor.free_write_tail,
                    return_read_head: cursor.return_read_head,
                }),
                in_flight_tasks: Arc::new(Mutex::new(HashMap::new())),
                alive: AtomicBool::new(true),
                protocol_violated: AtomicBool::new(false),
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
        let shm_hold: Arc<dyn std::any::Any + Send + Sync> = session.quota_guard.shm_hold();
        self.quarantine
            .insert_quarantined_with_hold(q_id, peers.clone(), lease, Some(shm_hold));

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
        mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
        listener_key: PathBuf,
        enforced_scope: Option<BoundListenerScope>,
        peer_cred: tokio::net::unix::UCred,
        pending_guard: PendingHandshakeGuard,
    ) -> Result<()> {
        let peer_uid = peer_cred.uid();
        let peer_gid = peer_cred.gid();
        let peer_pid_from_kernel = peer_cred
            .pid()
            .and_then(|p| u32::try_from(p).ok())
            .filter(|&p| p > 0);
        let supplementary_gids = peer_supplementary_groups(stream.as_raw_fd());

        // Receive handshake payload via `stream.try_io(Interest::READABLE, ...)` so Tokio's
        // edge-triggered readiness stays synchronized with `kqueue`/`epoll`, bounded by
        // `handshake_timeout` and daemon shutdown so idle peers cannot pin tasks or slots.
        let req_bytes = tokio::select! {
            _ = async { let _ = shutdown_rx.wait_for(|&sd| sd).await; } => {
                return Ok(());
            }
            res = tokio::time::timeout(self.config.handshake_timeout, async {
                loop {
                    stream.readable().await?;
                    let fd = stream.as_raw_fd();
                    match stream.try_io(Interest::READABLE, || {
                        recv_with_fd(fd, 8192).map_err(|e| match e {
                            ZulufsError::Io(ioe) => ioe,
                            other => std::io::Error::other(other.to_string()),
                        })
                    }) {
                        Ok((bytes, _)) => return Ok::<Vec<u8>, ZulufsError>(bytes),
                        Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                        Err(e) => return Err(ZulufsError::Io(e)),
                    }
                }
            }) => {
                match res {
                    Ok(Ok(bytes)) => bytes,
                    Ok(Err(err)) => return Err(err),
                    Err(_elapsed) => {
                        return Err(ZulufsError::Io(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            format!(
                                "USRBIO handshake timed out after {:?}",
                                self.config.handshake_timeout
                            ),
                        )));
                    }
                }
            }
        };
        let req: HandshakeReq = zulufs_common::decode_compact(&req_bytes)?;
        let peer_pid = peer_pid_from_kernel.unwrap_or(req.client_pid);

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
            let _ = send_handshake_resp_timeout(
                &stream,
                &bytes,
                None,
                self.config.handshake_timeout,
                &mut shutdown_rx,
            )
            .await;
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
        let bound_scope = enforced_scope.is_some();
        let (eff_mount_subpath, eff_kv_namespace_id, eff_readonly) = match enforced_scope {
            Some(scope) => (
                scope.enforced_mount_subpath,
                scope.enforced_kv_namespace_id,
                scope.enforced_readonly,
            ),
            None => (req.mount_subpath, KvNamespaceId(req.kv_namespace_id), false),
        };
        if let Err(err) = validate_posix_path(&eff_mount_subpath) {
            let resp = HandshakeResp {
                accepted: false,
                upgrading: false,
                error_message: Some(err.to_string()),
                session_id: 0,
                daemon_epoch: 0,
                ring_config: clamped_cfg,
            };
            if let Ok(bytes) = zulufs_common::encode_compact(&resp) {
                let _ = send_handshake_resp_timeout(
                    &stream,
                    &bytes,
                    None,
                    self.config.handshake_timeout,
                    &mut shutdown_rx,
                )
                .await;
            }
            return Err(err);
        }
        // Enforce active session and SHM byte quotas STRICTLY before allocating `/dev/shm` or
        // registering an RDMA memory region (`ibv_reg_mr`).
        let quota_guard =
            match self
                .quotas
                .try_acquire_active(&listener_key, peer_uid, layout.total_bytes)
            {
                Ok(guard) => guard,
                Err(err) => {
                    let resp = HandshakeResp {
                        accepted: false,
                        upgrading: false,
                        error_message: Some(err.to_string()),
                        session_id: 0,
                        daemon_epoch: 0,
                        ring_config: clamped_cfg,
                    };
                    if let Ok(bytes) = zulufs_common::encode_compact(&resp) {
                        let _ = send_handshake_resp_timeout(
                            &stream,
                            &bytes,
                            None,
                            self.config.handshake_timeout,
                            &mut shutdown_rx,
                        )
                        .await;
                    }
                    return Err(err);
                }
            };
        let session_id = NEXT_USRBIO_SESSION_ID.fetch_add(1, Ordering::AcqRel);
        let mount_root_hash = ephemeral_block_xxh3_64(eff_mount_subpath.as_bytes());
        let shm = match ShmRegion::create_isolated(
            &self.config.shm_dir,
            session_id,
            eff_kv_namespace_id.0,
            mount_root_hash,
            layout,
        ) {
            Ok(region) => Arc::new(region),
            Err(err) => {
                let resp = HandshakeResp {
                    accepted: false,
                    upgrading: false,
                    error_message: Some(format!("failed creating USRBIO shm region: {err}")),
                    session_id: 0,
                    daemon_epoch: 0,
                    ring_config: clamped_cfg,
                };
                if let Ok(bytes) = zulufs_common::encode_compact(&resp) {
                    let _ = send_handshake_resp_timeout(
                        &stream,
                        &bytes,
                        None,
                        self.config.handshake_timeout,
                        &mut shutdown_rx,
                    )
                    .await;
                }
                return Err(err);
            }
        };
        // Register per-session `/dev/shm` arena with the Mount Daemon's RDMA Protection Domain
        // (`ibv_reg_mr`), falling back to `UnregisteredExternalRegion` on `RdmaUnavailable` and
        // returning a structured `HandshakeResp` rejection on fatal registration errors (`P2-1`).
        let registered_shm = match register_shm_with_fallback(&self.transport, &shm) {
            Ok(reg) => reg,
            Err(err) => {
                let resp = HandshakeResp {
                    accepted: false,
                    upgrading: false,
                    error_message: Some(format!("failed registering USRBIO DMA region: {err}")),
                    session_id: 0,
                    daemon_epoch: 0,
                    ring_config: clamped_cfg,
                };
                if let Ok(bytes) = zulufs_common::encode_compact(&resp) {
                    let _ = send_handshake_resp_timeout(
                        &stream,
                        &bytes,
                        None,
                        self.config.handshake_timeout,
                        &mut shutdown_rx,
                    )
                    .await;
                }
                return Err(err);
            }
        };
        let allocator = Arc::new(SlabAllocator::new(session_id, Arc::clone(&shm)));

        let listener_work_semaphore = Some(self.quotas.listener_work_semaphore(&listener_key));
        let session = Arc::new(ActiveSession {
            ctx: SessionIsolationCtx {
                session_id,
                client_pid: peer_pid,
                peer_uid,
                peer_gid,
                supplementary_gids,
                mount_subpath: eff_mount_subpath,
                kv_namespace_id: eff_kv_namespace_id,
                readonly: eff_readonly,
                bound_scope,
            },
            ring_config: clamped_cfg,
            shm: Arc::clone(&shm),
            registered_shm,
            allocator: Arc::clone(&allocator),
            quota_guard,
            work_semaphore: self.quotas.new_session_work_semaphore(),
            listener_work_semaphore,
            cursors: Mutex::new(DaemonCursors {
                sq_head: 0,
                cq_tail: 0,
                free_write_tail: 0,
                return_read_head: 0,
            }),
            in_flight_tasks: Arc::new(Mutex::new(HashMap::new())),
            alive: AtomicBool::new(true),
            protocol_violated: AtomicBool::new(false),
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
                let _ = send_handshake_resp_timeout(
                    &stream,
                    &bytes,
                    None,
                    self.config.handshake_timeout,
                    &mut shutdown_rx,
                )
                .await;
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
        if let Err(err) = send_handshake_resp_timeout(
            &stream,
            &resp_bytes,
            Some(shm.raw_fd()),
            self.config.handshake_timeout,
            &mut shutdown_rx,
        )
        .await
        {
            self.sessions.lock().remove(&session_id);
            return Err(err);
        }
        drop(pending_guard);

        self.run_session_loop(session, stream, shutdown_rx).await
    }

    async fn run_session_loop(
        self: Arc<Self>,
        session: Arc<ActiveSession>,
        stream: UnixStream,
        mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
    ) -> Result<()> {
        const MAX_SQ_DRAIN_BATCH: usize = 64;
        const MAX_MALFORMED_SQE_STRIKES: u32 = 32;

        let session_id = session.ctx.session_id;
        let layout = session.shm.layout();
        let in_flight_tasks = Arc::clone(&session.in_flight_tasks);
        let mut malformed_sqe_strikes: u32 = 0;

        // Main per-session polling & `EPOLLHUP`/EOF crash-detection loop.
        loop {
            if session.protocol_violated.load(Ordering::Acquire) || *shutdown_rx.borrow() {
                break;
            }
            // Drain `return_read_ring` while active or draining so in-flight read tasks awaiting
            // `acquire_read_slab().await` never starve; stop touching rings once `handoff_frozen`
            // is set so standby cursor export is 100% deterministic (`R1 P0-3`).
            if !session.handoff_frozen.load(Ordering::Acquire)
                && let Err(avail) = session.drain_return_read_ring()
            {
                tracing::warn!(
                    session_id,
                    avail,
                    cap = layout.return_read_ring_cap,
                    "untrusted client corrupted return_read_tail; disconnecting session safely"
                );
                session.protocol_violated.store(true, Ordering::Release);
                break;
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
            let mut drained_sqes = 0usize;
            let mut batch_limit_reached = false;
            loop {
                if session.handoff_paused.load(Ordering::Acquire) {
                    break;
                }
                if drained_sqes >= MAX_SQ_DRAIN_BATCH {
                    batch_limit_reached = true;
                    break;
                }
                let sq_tail = session.shm.sq_tail().load(Ordering::Acquire);
                let (sq_head, cq_tail, cq_head) = {
                    let c = session.cursors.lock();
                    (
                        c.sq_head,
                        c.cq_tail,
                        session.shm.cq_head().load(Ordering::Acquire),
                    )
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

                drained_sqes += 1;
                let valid_sqe =
                    self.spawn_sqe_task(Arc::clone(&session), sqe, Arc::clone(&in_flight_tasks));
                if valid_sqe {
                    malformed_sqe_strikes = malformed_sqe_strikes.saturating_sub(1);
                } else {
                    malformed_sqe_strikes = malformed_sqe_strikes.saturating_add(2);
                    if malformed_sqe_strikes >= MAX_MALFORMED_SQE_STRIKES {
                        tracing::warn!(
                            session_id,
                            malformed_sqe_strikes,
                            max_strikes = MAX_MALFORMED_SQE_STRIKES,
                            "untrusted client exceeded malformed SQE budget; disconnecting session safely"
                        );
                        protocol_violation = true;
                        break;
                    }
                }
            }
            if protocol_violation {
                session.protocol_violated.store(true, Ordering::Release);
                break;
            }
            if (session.shm.flags().load(Ordering::Acquire) & RING_FLAG_SESSION_CLOSED) != 0 {
                break;
            }
            if batch_limit_reached {
                tokio::task::yield_now().await;
                continue;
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
                                let mut drained_reads = 0usize;
                                loop {
                                    match stream.try_read(&mut buf) {
                                        Ok(0) => break true,
                                        Ok(_) => {
                                            drained_reads += 1;
                                            if drained_reads >= 64 {
                                                break false;
                                            }
                                        }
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
                tokio::task::yield_now().await;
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
                            let mut drained_reads = 0usize;
                            loop {
                                match stream.try_read(&mut buf) {
                                    Ok(0) => break true,
                                    Ok(_) => {
                                        drained_reads += 1;
                                        if drained_reads >= 64 {
                                            break false;
                                        }
                                    }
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
        for (_rid, (handle, _, _, _)) in &remaining {
            handle.abort();
        }
        for (_rid, (handle, write_lease_opt, read_lease_opt, peers_tracker)) in remaining {
            let _ = handle.await;
            // P0-5: Wait for any spawned bridge DMA task to observe cancellation and stop before
            // snapshotting attributed & unfenced peers!
            peers_tracker.wait_dma_stopped().await;
            let mut w_peers = peers_tracker.snapshot();
            for ep in peers_tracker.snapshot_write_unfenced_peers() {
                if !w_peers.contains(&ep) {
                    w_peers.push(ep);
                }
            }
            let mut r_peers = peers_tracker.snapshot();
            for ep in peers_tracker.snapshot_read_unfenced_peers() {
                if !r_peers.contains(&ep) {
                    r_peers.push(ep);
                }
            }
            if let Some(w_lease) = write_lease_opt {
                self.quarantine_and_drain_slab(Arc::clone(&session), w_lease, w_peers);
            }
            if let Some(r_lease) = read_lease_opt {
                self.quarantine_and_drain_slab(Arc::clone(&session), r_lease, r_peers);
            }
        }

        // Reclaim all `LeasedToClient` and `CompletedAwaitingClientRelease` slabs immediately.
        let (_reclaimed, _active) = session.allocator.reclaim_idle_on_disconnect();
        // Close all Meta `FileHandle`s & per-session state asynchronously (`P1-2`).
        self.backend.on_session_closed(session_id).await;
        self.sessions.lock().remove(&session_id);
        session.quota_guard.release_session_slot();
        Ok(())
    }

    fn spawn_sqe_task(
        self: &Arc<Self>,
        session: Arc<ActiveSession>,
        sqe: SqEntry,
        in_flight_tasks: InFlightTasksMap,
    ) -> bool {
        let Some(op) = UsrbioOp::from_u16(sqe.op) else {
            session.post_cq_entry(CqEntry {
                req_id: sqe.req_id,
                status_errno: libc::EINVAL,
                slab_index: NO_SLAB_INDEX,
                ..CqEntry::default()
            });
            return false;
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
                    return false;
                }
            }
        } else {
            None
        };

        let slab_size = session.shm.layout().slab_size as usize;
        // Zero-copy write-payload decoding (`ADR-0004`): bulk write ops (`PwriteHandle`,
        // `PwritePath`, `ChunkKvPut`) pass an `ExternalRmaSlice` pointing directly at the pinned
        // `/dev/shm` Write slab (0 intermediate `Vec<u8>` copies!). Small metadata/control ops
        // snapshot their tiny compact-binary/path bytes via volatile loads.
        let decoded = if let Some(ref w_lease) = write_lease {
            let plen = sqe.payload_len as usize;
            if plen > slab_size {
                if let Some(tok) = session.allocator.release_write_slab_for_reuse(w_lease) {
                    session.push_free_write_token(tok);
                }
                session.post_cq_entry(CqEntry {
                    req_id: sqe.req_id,
                    status_errno: libc::EINVAL,
                    slab_index: NO_SLAB_INDEX,
                    ..CqEntry::default()
                });
                return false;
            }
            decode_sqe_request_zero_copy(&session, op, &sqe, Some((w_lease, plen)), slab_size)
        } else {
            decode_sqe_request_zero_copy(&session, op, &sqe, None, slab_size)
        };
        let decoded = match decoded {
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
                return false;
            }
        };

        let daemon = Arc::clone(self);
        let sess = Arc::clone(&session);
        let map_ref = Arc::clone(&in_flight_tasks);
        let peers_tracker = ActivePeersTracker::new();
        if let Some(write_unfenced) = extract_write_unfenced_handle(&decoded) {
            peers_tracker.attach_write_unfenced(write_unfenced);
        }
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

            // Enforce session-level read-only boundary BEFORE acquiring a Read slab or dispatching
            // into the bridge; explicitly drop `decoded` so any `UsrbioWritePayload` slab view is
            // released prior to returning the Write slab to `free_write_ring`.
            let mut decoded = decoded;
            let op_res = if sess.ctx.readonly && decoded.is_mutating() {
                drop(decoded);
                Ok(Err(ZulufsError::PermissionDenied(
                    "USRBIO session is bound to a read-only volume".into(),
                )))
            } else {
                struct PendingReadLeaseGuard {
                    allocator: Arc<SlabAllocator>,
                    lease: Option<SlabLease>,
                }
                impl Drop for PendingReadLeaseGuard {
                    fn drop(&mut self) {
                        if let Some(l) = self.lease.take() {
                            self.allocator.abort_read_slab_to_free(&l);
                        }
                    }
                }

                let deadline = tokio::time::Instant::now() + daemon.config.op_timeout;
                let weight = request_work_weight(&decoded)
                    .clamp(1, daemon.quotas.max_acquirable_work_weight());

                // 1. Acquire any required `/dev/shm` Read slab FIRST (bounded by `deadline`) while
                // holding ZERO shared listener/global work permits so a client hoarding its own
                // Read slabs can never stall other tenants or exhaust daemon work capacity.
                let mut pending_read_lease = if let Some(read_len) =
                    requested_dma_read_len(&decoded)
                    && read_len > 0
                    && read_len <= sess.shm.layout().slab_size as usize
                {
                    let r_lease =
                        match tokio::time::timeout_at(deadline, sess.allocator.acquire_read_slab())
                            .await
                        {
                            Ok(lease) => lease,
                            Err(_elapsed) => {
                                drop(decoded);
                                let claimed_w =
                                    map_ref.lock().get_mut(&task_id).and_then(|e| e.1.take());
                                if let Some(ref wl) = claimed_w
                                    && let Some(tok) =
                                        sess.allocator.release_write_slab_for_reuse(wl)
                                    && sess.alive.load(Ordering::Acquire)
                                {
                                    sess.push_free_write_token(tok);
                                }
                                if sess.alive.load(Ordering::Acquire) {
                                    sess.post_cq_entry(CqEntry {
                                        req_id,
                                        status_errno: libc::ETIMEDOUT,
                                        slab_index: NO_SLAB_INDEX,
                                        ..CqEntry::default()
                                    });
                                }
                                return;
                            }
                        };
                    let guard = PendingReadLeaseGuard {
                        allocator: Arc::clone(&sess.allocator),
                        lease: Some(r_lease),
                    };
                    if !sess.alive.load(Ordering::Acquire) {
                        return;
                    }
                    Some((guard, read_len))
                } else {
                    None
                };

                // 2. Acquire weighted `session -> listener -> global` work permits bounded by the
                // same `deadline`. Dropping `pending_read_lease` auto-aborts `r_lease` to Free.
                let _work_permits = match tokio::time::timeout_at(
                    deadline,
                    acquire_work_permits(&sess, daemon.quotas.global_work_semaphore(), weight),
                )
                .await
                {
                    Ok(Ok(guard)) => guard,
                    Ok(Err(err)) => {
                        drop(decoded);
                        drop(pending_read_lease);
                        let claimed_w = map_ref.lock().get_mut(&task_id).and_then(|e| e.1.take());
                        if let Some(ref wl) = claimed_w
                            && let Some(tok) = sess.allocator.release_write_slab_for_reuse(wl)
                            && sess.alive.load(Ordering::Acquire)
                        {
                            sess.push_free_write_token(tok);
                        }
                        if sess.alive.load(Ordering::Acquire) {
                            sess.post_cq_entry(CqEntry {
                                req_id,
                                status_errno: error_to_errno(&err),
                                slab_index: NO_SLAB_INDEX,
                                ..CqEntry::default()
                            });
                        }
                        return;
                    }
                    Err(_elapsed) => {
                        drop(decoded);
                        drop(pending_read_lease);
                        let claimed_w = map_ref.lock().get_mut(&task_id).and_then(|e| e.1.take());
                        if let Some(ref wl) = claimed_w
                            && let Some(tok) = sess.allocator.release_write_slab_for_reuse(wl)
                            && sess.alive.load(Ordering::Acquire)
                        {
                            sess.push_free_write_token(tok);
                        }
                        if sess.alive.load(Ordering::Acquire) {
                            sess.post_cq_entry(CqEntry {
                                req_id,
                                status_errno: libc::ETIMEDOUT,
                                slab_index: NO_SLAB_INDEX,
                                ..CqEntry::default()
                            });
                        }
                        return;
                    }
                };

                // 3. Register the pre-acquired Read slab in `in_flight_tasks` strictly BEFORE
                // invoking `backend.handle_op` so timeout/crash cleanup quarantines it until
                // `QpDrainFenceToken`!
                if let Some((ref mut guard, read_len)) = pending_read_lease {
                    if !sess.alive.load(Ordering::Acquire) {
                        return;
                    }
                    let slice_res = {
                        let r_lease = guard.lease.as_ref().expect("lease present");
                        sess.slab_dma_slice(r_lease, 0, read_len)
                    };
                    match slice_res {
                        Ok(dma_slice) => {
                            peers_for_task.attach_read_unfenced(dma_slice.unfenced_handle());
                            let inserted = {
                                let mut m = map_ref.lock();
                                if let Some(entry) = m.get_mut(&task_id) {
                                    entry.2 = guard.lease.take();
                                    true
                                } else {
                                    false
                                }
                            };
                            if !inserted {
                                // `map_ref` lock is dropped; dropping `pending_read_lease` aborts
                                // `r_lease` back to `Free` without lock nesting.
                                return;
                            }
                            attach_dma_read_target(&mut decoded, UsrbioReadTarget::new(dma_slice));
                        }
                        Err(err) => {
                            drop(decoded);
                            drop(pending_read_lease);
                            let claimed_w =
                                map_ref.lock().get_mut(&task_id).and_then(|e| e.1.take());
                            if let Some(ref wl) = claimed_w
                                && let Some(tok) = sess.allocator.release_write_slab_for_reuse(wl)
                                && sess.alive.load(Ordering::Acquire)
                            {
                                sess.push_free_write_token(tok);
                            }
                            if sess.alive.load(Ordering::Acquire) {
                                sess.post_cq_entry(CqEntry {
                                    req_id,
                                    status_errno: error_to_errno(&err),
                                    slab_index: NO_SLAB_INDEX,
                                    ..CqEntry::default()
                                });
                            }
                            return;
                        }
                    }
                }

                let res = tokio::time::timeout_at(
                    deadline,
                    daemon
                        .backend
                        .handle_op(&sess.ctx, decoded, peers_for_task.clone()),
                )
                .await;
                // Keep weighted permits held until any detached bridge DMA task has stopped.
                peers_for_task.wait_dma_stopped().await;
                drop(_work_permits);
                res
            };

            // P0-5: Ensure any spawned bridge task has stopped its DMA future before we inspect
            // attributed/unfenced peers or release/quarantine `/dev/shm` slabs!
            peers_for_task.wait_dma_stopped().await;

            // Atomically claim `(write_lease, read_lease)` from `in_flight_tasks`; if `task_id`
            // was already drained by disconnect cleanup, return immediately to prevent double-quarantine!
            let (claimed_write_lease, claimed_read_lease) = {
                let mut m = map_ref.lock();
                let Some(entry) = m.get_mut(&task_id) else {
                    return;
                };
                (entry.1.take(), entry.2.take())
            };

            match op_res {
                Err(_elapsed) => {
                    // RPC timed out! Quarantine BOTH write and read slabs until every attributed
                    // & unfenced peer delivers a real post-quarantine `QpDrainFenceToken` (`ADR-0004`).
                    let mut w_peers = peers_for_task.snapshot();
                    for ep in peers_for_task.snapshot_write_unfenced_peers() {
                        if !w_peers.contains(&ep) {
                            w_peers.push(ep);
                        }
                    }
                    let mut r_peers = peers_for_task.snapshot();
                    for ep in peers_for_task.snapshot_read_unfenced_peers() {
                        if !r_peers.contains(&ep) {
                            r_peers.push(ep);
                        }
                    }
                    if let Some(w_lease) = claimed_write_lease {
                        daemon.quarantine_and_drain_slab(Arc::clone(&sess), w_lease, w_peers);
                    }
                    if let Some(r_lease) = claimed_read_lease {
                        daemon.quarantine_and_drain_slab(Arc::clone(&sess), r_lease, r_peers);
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
                    // P0-5: Quarantine Write slab whenever ANY unfenced or detached DMA peer
                    // remains; only return to `free_write_ring` when 100% fenced!
                    let write_unfenced = peers_for_task.snapshot_write_unfenced_peers();
                    let read_unfenced = peers_for_task.snapshot_read_unfenced_peers();
                    if let Some(w_lease) = claimed_write_lease {
                        if !write_unfenced.is_empty() {
                            daemon.quarantine_and_drain_slab(
                                Arc::clone(&sess),
                                w_lease,
                                write_unfenced,
                            );
                        } else if let Some(tok) =
                            sess.allocator.release_write_slab_for_reuse(&w_lease)
                            && sess.alive.load(Ordering::Acquire)
                        {
                            sess.push_free_write_token(tok);
                        }
                    }
                    if !sess.alive.load(Ordering::Acquire) {
                        if let Some(r_lease) = claimed_read_lease {
                            if !read_unfenced.is_empty() {
                                daemon.quarantine_and_drain_slab(
                                    Arc::clone(&sess),
                                    r_lease,
                                    read_unfenced,
                                );
                            } else {
                                sess.allocator.abort_read_slab_to_free(&r_lease);
                            }
                        }
                        return;
                    }
                    match res {
                        Ok(UsrbioResponse::DmaReadCompleted {
                            bytes_transferred,
                            aux_flags,
                        }) => {
                            if let Some(r_lease) = claimed_read_lease {
                                if !read_unfenced.is_empty() {
                                    // Defense-in-depth (`ADR-0004`): if any unfenced or detached
                                    // primary DMA task still touches `r_lease`, quarantine `r_lease`
                                    // and NEVER expose or recycle it until fenced!
                                    daemon.quarantine_and_drain_slab(
                                        Arc::clone(&sess),
                                        r_lease,
                                        read_unfenced,
                                    );
                                    sess.post_cq_entry(CqEntry {
                                        req_id,
                                        status_errno: libc::EBUSY,
                                        slab_index: NO_SLAB_INDEX,
                                        ..CqEntry::default()
                                    });
                                } else if bytes_transferred == 0 && aux_flags == 0 {
                                    sess.allocator.abort_read_slab_to_free(&r_lease);
                                    sess.post_cq_entry(CqEntry {
                                        req_id,
                                        status_errno: 0,
                                        slab_index: NO_SLAB_INDEX,
                                        bytes_transferred: 0,
                                        ..CqEntry::default()
                                    });
                                } else if let Err(err) =
                                    sess.allocator.mark_read_completed_awaiting_client(&r_lease)
                                {
                                    sess.allocator.abort_read_slab_to_free(&r_lease);
                                    sess.post_cq_entry(CqEntry {
                                        req_id,
                                        status_errno: error_to_errno(&err),
                                        slab_index: NO_SLAB_INDEX,
                                        ..CqEntry::default()
                                    });
                                } else {
                                    sess.post_cq_entry(CqEntry {
                                        req_id,
                                        status_errno: 0,
                                        slab_index: r_lease.slab_index,
                                        slab_generation: r_lease.generation,
                                        bytes_transferred: bytes_transferred as u32,
                                        aux_flags,
                                        ..CqEntry::default()
                                    });
                                }
                            } else {
                                sess.post_cq_entry(CqEntry {
                                    req_id,
                                    status_errno: 0,
                                    slab_index: NO_SLAB_INDEX,
                                    bytes_transferred: bytes_transferred as u32,
                                    aux_flags,
                                    ..CqEntry::default()
                                });
                            }
                        }
                        Ok(resp) => {
                            if let Some(r_lease) = claimed_read_lease {
                                if !read_unfenced.is_empty() {
                                    // Hedged secondary won into a staging buffer while primary
                                    // still holds in-flight DMA on `r_lease` -> quarantine `r_lease`!
                                    daemon.quarantine_and_drain_slab(
                                        Arc::clone(&sess),
                                        r_lease,
                                        read_unfenced,
                                    );
                                } else {
                                    sess.allocator.abort_read_slab_to_free(&r_lease);
                                }
                            }
                            daemon.send_success_cqe(&sess, req_id, resp).await;
                        }
                        Err(err) => {
                            if let Some(r_lease) = claimed_read_lease {
                                if !read_unfenced.is_empty() {
                                    daemon.quarantine_and_drain_slab(
                                        Arc::clone(&sess),
                                        r_lease,
                                        read_unfenced,
                                    );
                                } else {
                                    sess.allocator.abort_read_slab_to_free(&r_lease);
                                }
                            }
                            sess.post_cq_entry(CqEntry {
                                req_id,
                                status_errno: error_to_errno(&err),
                                slab_index: NO_SLAB_INDEX,
                                ..CqEntry::default()
                            });
                        }
                    }
                }
            }
        });

        tasks_guard.insert(task_id, (handle, w_lease_for_map, None, peers_tracker));
        true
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
            UsrbioResponse::DmaReadCompleted {
                bytes_transferred,
                aux_flags,
            } => sess.post_cq_entry(CqEntry {
                req_id,
                status_errno: 0,
                slab_index: NO_SLAB_INDEX,
                bytes_transferred: bytes_transferred as u32,
                aux_flags,
                ..CqEntry::default()
            }),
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

fn requested_dma_read_len(req: &UsrbioRequest) -> Option<usize> {
    match req {
        UsrbioRequest::PreadPath { len, .. } | UsrbioRequest::PreadHandle { len, .. } => Some(*len),
        UsrbioRequest::ReadRangesPath {
            total_slab_bytes, ..
        }
        | UsrbioRequest::ReadRangesInode {
            total_slab_bytes, ..
        } => Some(*total_slab_bytes),
        UsrbioRequest::ChunkKvGet { max_len, .. } => Some(*max_len),
        _ => None,
    }
}

fn attach_dma_read_target(req: &mut UsrbioRequest, target: UsrbioReadTarget) {
    match req {
        UsrbioRequest::PreadPath { dst, .. }
        | UsrbioRequest::PreadHandle { dst, .. }
        | UsrbioRequest::ReadRangesPath { dst, .. }
        | UsrbioRequest::ReadRangesInode { dst, .. }
        | UsrbioRequest::ChunkKvGet { dst, .. } => {
            *dst = Some(target);
        }
        _ => {}
    }
}

fn extract_write_unfenced_handle(req: &UsrbioRequest) -> Option<UnfencedPeersHandle> {
    match req {
        UsrbioRequest::PwriteHandle { data, .. }
        | UsrbioRequest::PwritePath { data, .. }
        | UsrbioRequest::ChunkKvPut { data, .. } => Some(data.as_dma_slice().unfenced_handle()),
        _ => None,
    }
}

const MAX_USRBIO_SINGLE_PATH_PAYLOAD_BYTES: usize = MAX_USRBIO_PATH_BYTES + 64;
const MAX_USRBIO_TWO_PATH_PAYLOAD_BYTES: usize = MAX_USRBIO_PATH_BYTES * 2 + 64;
const MAX_USRBIO_READ_RANGES_INODE_PAYLOAD_BYTES: usize = 4 + MAX_USRBIO_READ_RANGES_ITEMS * 24;
const MAX_USRBIO_CHUNK_KV_BATCH_PAYLOAD_BYTES: usize = 4 + MAX_USRBIO_CHUNK_KV_BATCH_ITEMS * 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ControlPayloadPolicy {
    Forbidden,
    Required { max_bytes: usize },
}

const fn control_payload_policy(op: UsrbioOp, flags: u16) -> ControlPayloadPolicy {
    match op {
        UsrbioOp::Ping
        | UsrbioOp::Close
        | UsrbioOp::Fsync
        | UsrbioOp::ChunkKvGet
        | UsrbioOp::ChunkKvDelete => ControlPayloadPolicy::Forbidden,
        UsrbioOp::Pread if flags == 1 => ControlPayloadPolicy::Forbidden,
        UsrbioOp::Stat
        | UsrbioOp::Lookup
        | UsrbioOp::Pread
        | UsrbioOp::Unlink
        | UsrbioOp::Rmdir
        | UsrbioOp::Readlink => ControlPayloadPolicy::Required {
            max_bytes: MAX_USRBIO_PATH_BYTES,
        },
        UsrbioOp::Mkdir | UsrbioOp::Create | UsrbioOp::Open | UsrbioOp::Truncate => {
            ControlPayloadPolicy::Required {
                max_bytes: MAX_USRBIO_SINGLE_PATH_PAYLOAD_BYTES,
            }
        }
        UsrbioOp::SealAndAtomicRename | UsrbioOp::Rename | UsrbioOp::Symlink | UsrbioOp::Link => {
            ControlPayloadPolicy::Required {
                max_bytes: MAX_USRBIO_TWO_PATH_PAYLOAD_BYTES,
            }
        }
        UsrbioOp::ReadRanges if flags == 1 => ControlPayloadPolicy::Required {
            max_bytes: MAX_USRBIO_READ_RANGES_INODE_PAYLOAD_BYTES,
        },
        UsrbioOp::ReadRanges => ControlPayloadPolicy::Required {
            max_bytes: MAX_USRBIO_READ_RANGES_PATH_PAYLOAD_BYTES,
        },
        UsrbioOp::ChunkKvBatchGet => ControlPayloadPolicy::Required {
            max_bytes: MAX_USRBIO_CHUNK_KV_BATCH_PAYLOAD_BYTES,
        },
        UsrbioOp::Pwrite | UsrbioOp::ChunkKvPut => ControlPayloadPolicy::Forbidden,
    }
}

fn decode_sqe_request_zero_copy(
    session: &ActiveSession,
    op: UsrbioOp,
    sqe: &SqEntry,
    write_slab: Option<(&SlabLease, usize)>,
    slab_size: usize,
) -> Result<UsrbioRequest> {
    // Bulk write hot paths (`PwriteHandle`, `PwritePath`, `ChunkKvPut`): NEVER copy the write
    // payload into a `Vec<u8>`; construct a zero-copy `UsrbioWritePayload` (`ExternalRmaSlice`)
    // pointing directly into the session's pinned `/dev/shm` Write slab (`ADR-0004`)!
    match op {
        UsrbioOp::Pwrite => {
            let (w_lease, plen) = write_slab.ok_or_else(|| {
                ZulufsError::InvalidArgument("Pwrite requires payload slab".into())
            })?;
            if sqe.flags == 1 {
                let slice = session.slab_dma_slice(w_lease, 0, plen)?;
                return Ok(UsrbioRequest::PwriteHandle {
                    handle_id: sqe.inode_id,
                    offset: sqe.offset,
                    data: UsrbioWritePayload::new(slice),
                });
            }
            if plen < 4 {
                return Err(ZulufsError::InvalidArgument("short PwritePath slab".into()));
            }
            let mut hdr_len = [0u8; 4];
            session
                .shm
                .read_slab_bytes_volatile(w_lease.slab_index, 0, &mut hdr_len)?;
            let path_len = u32::from_le_bytes(hdr_len) as usize;
            if path_len > MAX_USRBIO_PATH_BYTES {
                return Err(ZulufsError::InvalidArgument(format!(
                    "PwritePath length {path_len} exceeds maximum {MAX_USRBIO_PATH_BYTES} bytes"
                )));
            }
            let path_end = 4usize
                .checked_add(path_len)
                .filter(|&e| e <= plen)
                .ok_or_else(|| ZulufsError::InvalidArgument("bad PwritePath len".into()))?;
            let mut path_bytes = vec![0u8; path_len];
            if path_len > 0 {
                session
                    .shm
                    .read_slab_bytes_volatile(w_lease.slab_index, 4, &mut path_bytes)?;
            }
            let path = String::from_utf8(path_bytes)
                .map_err(|e| ZulufsError::InvalidArgument(format!("bad UTF-8 path: {e}")))?;
            validate_posix_path(&path)?;
            let slice = session.slab_dma_slice(w_lease, path_end, plen - path_end)?;
            return Ok(UsrbioRequest::PwritePath {
                path,
                offset: sqe.offset,
                data: UsrbioWritePayload::new(slice),
            });
        }
        UsrbioOp::ChunkKvPut => {
            let (w_lease, plen) = write_slab.ok_or_else(|| {
                ZulufsError::InvalidArgument("ChunkKvPut requires payload slab".into())
            })?;
            let prefix_hash_128 = (u128::from(sqe.aux_u64) << 64) | u128::from(sqe.aux2_u64);
            let (replicas, ttl_ms) = decode_chunk_kv_flags(op, sqe.flags, sqe.offset)?;
            let slice = session.slab_dma_slice(w_lease, 0, plen)?;
            return Ok(UsrbioRequest::ChunkKvPut {
                model_layout_salt: sqe.inode_id,
                prefix_hash_128,
                replicas,
                ttl_ms,
                data: UsrbioWritePayload::new(slice),
            });
        }
        _ => {}
    }

    // Control/metadata ops carry bounded path/compact-binary payloads -> enforce per-op payload
    // limits STRICTLY BEFORE allocating or volatile-copying from untrusted `/dev/shm`.
    let payload_buf = match (control_payload_policy(op, sqe.flags), write_slab) {
        (ControlPayloadPolicy::Forbidden, Some(_)) => {
            return Err(ZulufsError::InvalidArgument(format!(
                "{op:?} does not accept payload slab"
            )));
        }
        (ControlPayloadPolicy::Forbidden, None) => None,
        (ControlPayloadPolicy::Required { .. }, None) => {
            return Err(ZulufsError::InvalidArgument(format!(
                "{op:?} requires payload slab"
            )));
        }
        (ControlPayloadPolicy::Required { max_bytes }, Some((w_lease, plen))) => {
            if plen > max_bytes {
                return Err(ZulufsError::InvalidArgument(format!(
                    "{op:?} payload length {plen} exceeds maximum {max_bytes} bytes"
                )));
            }
            let mut buf = vec![0u8; plen];
            if plen > 0 {
                session
                    .shm
                    .read_slab_bytes_volatile(w_lease.slab_index, 0, &mut buf)?;
            }
            Some(buf)
        }
    };
    let payload = payload_buf.as_deref();
    let require_payload = || {
        payload.ok_or_else(|| ZulufsError::InvalidArgument(format!("{op:?} requires payload slab")))
    };
    let require_path = || -> Result<String> {
        let p = require_payload()?;
        let s = std::str::from_utf8(p)
            .map_err(|e| ZulufsError::InvalidArgument(format!("invalid UTF-8 path: {e}")))?;
        validate_posix_path(s)?;
        Ok(s.to_owned())
    };

    match op {
        UsrbioOp::Ping => Ok(UsrbioRequest::Ping),
        UsrbioOp::Stat | UsrbioOp::Lookup => Ok(UsrbioRequest::Stat {
            path: require_path()?,
        }),
        UsrbioOp::Mkdir => {
            let p: UsrbioMkdirPayload = zulufs_common::decode_compact(require_payload()?)?;
            validate_posix_path(&p.path)?;
            Ok(UsrbioRequest::Mkdir {
                path: p.path,
                mode: p.mode,
            })
        }
        UsrbioOp::Create => {
            let p: UsrbioCreatePayload = zulufs_common::decode_compact(require_payload()?)?;
            validate_posix_path(&p.path)?;
            Ok(UsrbioRequest::Create {
                path: p.path,
                mode: p.mode,
                expected_size: p.expected_size,
            })
        }
        UsrbioOp::Open => {
            let p: UsrbioOpenPayload = zulufs_common::decode_compact(require_payload()?)?;
            validate_posix_path(&p.path)?;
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
                    dst: None,
                })
            } else {
                Ok(UsrbioRequest::PreadPath {
                    path: require_path()?,
                    offset: sqe.offset,
                    len,
                    dst: None,
                })
            }
        }
        UsrbioOp::Pwrite | UsrbioOp::ChunkKvPut => unreachable!("handled zero-copy above"),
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
                if count > MAX_USRBIO_READ_RANGES_ITEMS {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "ReadRangesInode count {count} exceeds maximum {MAX_USRBIO_READ_RANGES_ITEMS}"
                    )));
                }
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
                let mut total_requested_bytes = 0usize;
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
                    total_requested_bytes = total_requested_bytes
                        .checked_add(sp.len as usize)
                        .ok_or_else(|| {
                            ZulufsError::InvalidArgument("ReadRangesInode byte sum overflow".into())
                        })?;
                    if total_requested_bytes > slab_size {
                        return Err(ZulufsError::InvalidArgument(format!(
                            "ReadRangesInode aggregate bytes {total_requested_bytes} exceeds slab_size {slab_size}"
                        )));
                    }
                    specs.push(sp);
                }
                Ok(UsrbioRequest::ReadRangesInode {
                    specs,
                    total_slab_bytes,
                    dst: None,
                })
            } else {
                struct BoundedReadRangeItems(Vec<ReadRangeItem>);
                impl<'de> serde::Deserialize<'de> for BoundedReadRangeItems {
                    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
                    where
                        D: serde::Deserializer<'de>,
                    {
                        struct BoundedVisitor;
                        impl<'de> serde::de::Visitor<'de> for BoundedVisitor {
                            type Value = BoundedReadRangeItems;
                            fn expecting(
                                &self,
                                f: &mut std::fmt::Formatter<'_>,
                            ) -> std::fmt::Result {
                                write!(f, "at most {MAX_USRBIO_READ_RANGES_ITEMS} ReadRangeItems")
                            }
                            fn visit_seq<A>(
                                self,
                                mut seq: A,
                            ) -> std::result::Result<Self::Value, A::Error>
                            where
                                A: serde::de::SeqAccess<'de>,
                            {
                                let hint = seq.size_hint().unwrap_or(0);
                                if hint > MAX_USRBIO_READ_RANGES_ITEMS {
                                    return Err(serde::de::Error::custom(format!(
                                        "ReadRangesPath count {hint} exceeds maximum {MAX_USRBIO_READ_RANGES_ITEMS}"
                                    )));
                                }
                                let mut items =
                                    Vec::with_capacity(hint.min(MAX_USRBIO_READ_RANGES_ITEMS));
                                while let Some(it) = seq.next_element::<ReadRangeItem>()? {
                                    if items.len() >= MAX_USRBIO_READ_RANGES_ITEMS {
                                        return Err(serde::de::Error::custom(format!(
                                            "ReadRangesPath count exceeds maximum {MAX_USRBIO_READ_RANGES_ITEMS}"
                                        )));
                                    }
                                    if let Err(err) = validate_posix_path(&it.path) {
                                        return Err(serde::de::Error::custom(format!(
                                            "ReadRangesPath invalid path: {err}"
                                        )));
                                    }
                                    items.push(it);
                                }
                                Ok(BoundedReadRangeItems(items))
                            }
                        }
                        deserializer.deserialize_seq(BoundedVisitor)
                    }
                }
                let items = zulufs_common::decode_compact::<BoundedReadRangeItems>(p)
                    .map_err(|err| match err {
                        ZulufsError::Codec(ref msg)
                            if msg.contains("exceeds maximum")
                                || msg.contains("ReadRangesPath invalid path:") =>
                        {
                            ZulufsError::InvalidArgument(msg.clone())
                        }
                        other => other,
                    })?
                    .0;
                let mut seen_paths: HashSet<&str> = HashSet::new();
                let mut unique_components = 0usize;
                let mut total_requested_bytes = 0usize;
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
                    total_requested_bytes = total_requested_bytes
                        .checked_add(it.len as usize)
                        .ok_or_else(|| {
                            ZulufsError::InvalidArgument("ReadRangesPath byte sum overflow".into())
                        })?;
                    if total_requested_bytes > slab_size {
                        return Err(ZulufsError::InvalidArgument(format!(
                            "ReadRangesPath aggregate bytes {total_requested_bytes} exceeds slab_size {slab_size}"
                        )));
                    }
                }
                Ok(UsrbioRequest::ReadRangesPath {
                    items,
                    total_slab_bytes,
                    dst: None,
                })
            }
        }
        UsrbioOp::SealAndAtomicRename => {
            let p: UsrbioSealRenamePayload = zulufs_common::decode_compact(require_payload()?)?;
            validate_posix_path(&p.tmp_path)?;
            validate_posix_path(&p.dst_path)?;
            Ok(UsrbioRequest::SealAndAtomicRename {
                handle_id: p.handle_id,
                tmp_path: p.tmp_path,
                dst_path: p.dst_path,
            })
        }
        UsrbioOp::Unlink => Ok(UsrbioRequest::Unlink {
            path: require_path()?,
        }),
        UsrbioOp::Rmdir => Ok(UsrbioRequest::Rmdir {
            path: require_path()?,
        }),
        UsrbioOp::Rename => {
            let p: UsrbioTwoPathPayload = zulufs_common::decode_compact(require_payload()?)?;
            validate_posix_path(&p.src)?;
            validate_posix_path(&p.dst)?;
            Ok(UsrbioRequest::Rename {
                src: p.src,
                dst: p.dst,
            })
        }
        UsrbioOp::Symlink => {
            let p: UsrbioTwoPathPayload = zulufs_common::decode_compact(require_payload()?)?;
            validate_posix_path(&p.src)?;
            validate_posix_path(&p.dst)?;
            Ok(UsrbioRequest::Symlink {
                target: p.src,
                link_path: p.dst,
            })
        }
        UsrbioOp::Readlink => Ok(UsrbioRequest::Readlink {
            path: require_path()?,
        }),
        UsrbioOp::Link => {
            let p: UsrbioTwoPathPayload = zulufs_common::decode_compact(require_payload()?)?;
            validate_posix_path(&p.src)?;
            validate_posix_path(&p.dst)?;
            Ok(UsrbioRequest::Link {
                src: p.src,
                dst: p.dst,
            })
        }
        UsrbioOp::Truncate => {
            let p: UsrbioTruncatePayload = zulufs_common::decode_compact(require_payload()?)?;
            validate_posix_path(&p.path)?;
            Ok(UsrbioRequest::Truncate {
                path: p.path,
                new_size: p.new_size,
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
            let (replicas, _) = decode_chunk_kv_flags(op, sqe.flags, sqe.offset)?;
            Ok(UsrbioRequest::ChunkKvGet {
                model_layout_salt: sqe.inode_id,
                prefix_hash_128,
                max_len,
                replicas,
                dst: None,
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
            let expected = count
                .checked_mul(16)
                .and_then(|n| 4usize.checked_add(n))
                .ok_or_else(|| ZulufsError::InvalidArgument("ChunkKvBatchGet overflow".into()))?;
            if p.len() != expected {
                return Err(ZulufsError::InvalidArgument(format!(
                    "ChunkKvBatchGet payload len {} != expected {expected}",
                    p.len()
                )));
            }
            let max_item_len = usize::try_from(sqe.length).map_err(|_| {
                ZulufsError::InvalidArgument("ChunkKvBatchGet max_item_len overflow".into())
            })?;
            validate_chunk_kv_batch_get_bounds(count, max_item_len, slab_size)?;
            let (replicas, _) = decode_chunk_kv_flags(op, sqe.flags, sqe.offset)?;
            let mut prefix_hashes = Vec::with_capacity(count);
            for i in 0..count {
                let off = 4 + i * 16;
                let hi = u64::from_le_bytes(p[off..off + 8].try_into().expect("8"));
                let lo = u64::from_le_bytes(p[off + 8..off + 16].try_into().expect("8"));
                prefix_hashes.push((u128::from(hi) << 64) | u128::from(lo));
            }
            Ok(UsrbioRequest::ChunkKvBatchGet {
                model_layout_salt: sqe.inode_id,
                prefix_hashes,
                max_item_len,
                replicas,
            })
        }
        UsrbioOp::ChunkKvDelete => {
            let prefix_hash_128 = (u128::from(sqe.aux_u64) << 64) | u128::from(sqe.aux2_u64);
            let (replicas, _) = decode_chunk_kv_flags(op, sqe.flags, sqe.offset)?;
            Ok(UsrbioRequest::ChunkKvDelete {
                model_layout_salt: sqe.inode_id,
                prefix_hash_128,
                replicas,
            })
        }
    }
}

fn validate_chunk_kv_batch_get_bounds(
    count: usize,
    max_item_len: usize,
    slab_size: usize,
) -> Result<()> {
    if count > MAX_USRBIO_CHUNK_KV_BATCH_ITEMS {
        return Err(ZulufsError::InvalidArgument(format!(
            "ChunkKvBatchGet count {count} exceeds maximum {MAX_USRBIO_CHUNK_KV_BATCH_ITEMS}"
        )));
    }
    if max_item_len > slab_size {
        return Err(ZulufsError::InvalidArgument(format!(
            "ChunkKvBatchGet max_item_len {max_item_len} exceeds slab_size {slab_size}"
        )));
    }
    let worst_resp = 5usize
        .checked_add(max_item_len)
        .and_then(|per_item| count.checked_mul(per_item))
        .and_then(|body| 4usize.checked_add(body))
        .ok_or_else(|| {
            ZulufsError::InvalidArgument("ChunkKvBatchGet worst-case response overflow".into())
        })?;
    if worst_resp > slab_size {
        return Err(ZulufsError::InvalidArgument(format!(
            "ChunkKvBatchGet worst-case response {worst_resp} B exceeds slab_size {slab_size} B"
        )));
    }
    Ok(())
}

fn decode_chunk_kv_flags(op: UsrbioOp, flags: u16, offset: u64) -> Result<(u8, Option<u64>)> {
    let allowed = match op {
        UsrbioOp::ChunkKvPut => SQE_FLAG_CHUNK_KV_REPLICAS_MASK | SQE_FLAG_CHUNK_KV_HAS_TTL,
        UsrbioOp::ChunkKvGet | UsrbioOp::ChunkKvBatchGet | UsrbioOp::ChunkKvDelete => {
            SQE_FLAG_CHUNK_KV_REPLICAS_MASK
        }
        _ => return Err(ZulufsError::InvalidArgument("unexpected ChunkKv op".into())),
    };
    if (flags & !allowed) != 0 {
        return Err(ZulufsError::InvalidArgument(format!(
            "{op:?} contains reserved flags bits: {flags:#x}"
        )));
    }
    let replicas = ((flags & SQE_FLAG_CHUNK_KV_REPLICAS_MASK) as u8).clamp(1, 3);
    let ttl_ms = if op == UsrbioOp::ChunkKvPut && (flags & SQE_FLAG_CHUNK_KV_HAS_TTL) != 0 {
        if offset == 0 {
            return Err(ZulufsError::InvalidArgument(
                "ChunkKvPut ttl_ms must be > 0".into(),
            ));
        }
        Some(offset)
    } else {
        None
    };
    Ok((replicas, ttl_ms))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_payload_policy_bounds_every_op() {
        for op in [
            UsrbioOp::Ping,
            UsrbioOp::Close,
            UsrbioOp::Fsync,
            UsrbioOp::ChunkKvGet,
            UsrbioOp::ChunkKvDelete,
        ] {
            assert_eq!(
                control_payload_policy(op, 0),
                ControlPayloadPolicy::Forbidden
            );
        }
        assert_eq!(
            control_payload_policy(UsrbioOp::Pread, 1),
            ControlPayloadPolicy::Forbidden
        );
        for op in [
            UsrbioOp::Stat,
            UsrbioOp::Lookup,
            UsrbioOp::Pread,
            UsrbioOp::Unlink,
            UsrbioOp::Rmdir,
            UsrbioOp::Readlink,
        ] {
            assert_eq!(
                control_payload_policy(op, 0),
                ControlPayloadPolicy::Required {
                    max_bytes: MAX_USRBIO_PATH_BYTES,
                }
            );
        }
        for op in [
            UsrbioOp::Mkdir,
            UsrbioOp::Create,
            UsrbioOp::Open,
            UsrbioOp::Truncate,
        ] {
            assert_eq!(
                control_payload_policy(op, 0),
                ControlPayloadPolicy::Required {
                    max_bytes: MAX_USRBIO_SINGLE_PATH_PAYLOAD_BYTES,
                }
            );
        }
        for op in [
            UsrbioOp::SealAndAtomicRename,
            UsrbioOp::Rename,
            UsrbioOp::Symlink,
            UsrbioOp::Link,
        ] {
            assert_eq!(
                control_payload_policy(op, 0),
                ControlPayloadPolicy::Required {
                    max_bytes: MAX_USRBIO_TWO_PATH_PAYLOAD_BYTES,
                }
            );
        }
        assert_eq!(
            control_payload_policy(UsrbioOp::ReadRanges, 1),
            ControlPayloadPolicy::Required {
                max_bytes: MAX_USRBIO_READ_RANGES_INODE_PAYLOAD_BYTES,
            }
        );
        assert_eq!(
            control_payload_policy(UsrbioOp::ReadRanges, 0),
            ControlPayloadPolicy::Required {
                max_bytes: MAX_USRBIO_READ_RANGES_PATH_PAYLOAD_BYTES,
            }
        );
        assert_eq!(
            control_payload_policy(UsrbioOp::ChunkKvBatchGet, 0),
            ControlPayloadPolicy::Required {
                max_bytes: MAX_USRBIO_CHUNK_KV_BATCH_PAYLOAD_BYTES,
            }
        );
    }

    #[test]
    fn chunk_kv_batch_get_bounds_reject_oom_amplification_and_overflow() {
        let m2 = 2 * 1024 * 1024;
        assert!(validate_chunk_kv_batch_get_bounds(131_071, m2, m2).is_err());
        let k256 = 256 * 1024;
        assert!(validate_chunk_kv_batch_get_bounds(16_383, k256, k256).is_err());
        assert!(validate_chunk_kv_batch_get_bounds(1025, 1, m2).is_err());
        assert!(validate_chunk_kv_batch_get_bounds(1024, 1, m2).is_ok());
        assert!(validate_chunk_kv_batch_get_bounds(usize::MAX, 1024, m2).is_err());
        assert!(validate_chunk_kv_batch_get_bounds(1, m2, m2).is_err());
        assert!(validate_chunk_kv_batch_get_bounds(1, m2 - 9, m2).is_ok());
        assert!(validate_chunk_kv_batch_get_bounds(4, 40 * 1024, k256).is_ok());
        assert!(validate_chunk_kv_batch_get_bounds(0, 0, k256).is_ok());
    }

    #[test]
    fn chunk_kv_flags_reject_reserved_bits_and_zero_ttl() {
        assert_eq!(
            decode_chunk_kv_flags(UsrbioOp::ChunkKvPut, 2, 0).unwrap(),
            (2, None)
        );
        assert_eq!(
            decode_chunk_kv_flags(UsrbioOp::ChunkKvPut, 3 | SQE_FLAG_CHUNK_KV_HAS_TTL, 5_000,)
                .unwrap(),
            (3, Some(5_000))
        );
        assert!(decode_chunk_kv_flags(UsrbioOp::ChunkKvPut, SQE_FLAG_CHUNK_KV_HAS_TTL, 0).is_err());
        assert!(decode_chunk_kv_flags(UsrbioOp::ChunkKvPut, 0x0200, 0).is_err());
        for op in [
            UsrbioOp::ChunkKvGet,
            UsrbioOp::ChunkKvBatchGet,
            UsrbioOp::ChunkKvDelete,
        ] {
            assert_eq!(decode_chunk_kv_flags(op, 1, 0).unwrap(), (1, None));
            assert!(decode_chunk_kv_flags(op, SQE_FLAG_CHUNK_KV_HAS_TTL, 10).is_err());
            assert!(decode_chunk_kv_flags(op, 0x0100, 0).is_err());
        }
    }
}
