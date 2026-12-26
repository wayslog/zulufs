//! Node-aggregated `ClientSessionLease` heartbeat agent (`2.5 s < 3.5 s` self-lock),
//! `ExclusiveBuffered` `<= 64 KiB` write coalescing buffer, and `< 2 ms` `FlushWriteBuffer` /
//! `< 5 ms` `RevokeWriteBuffer` callback listener (`ADR-0006`).

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use parking_lot::Mutex;
use zulufs_common::{
    ClientSessionLeaseAnchor, FlushWriteBufferReq, FlushWriteBufferResp, InodeAttr, InodeId,
    InodeTruncateFence, ReportedInodeSize, Result, RevokeWriteBufferReq, RevokeWriteBufferResp,
    RpcOpCode, SessionHeartbeatReq, SessionHeartbeatResp, WriteBufferMode, ZulufsError,
    ephemeral_block_xxh3_64,
};
use zulufs_transport::{EndpointAddr, RpcContext, RpcHandler, TcpTransport};

use crate::router_cache::RouterCache;

static NEXT_SESSION_ID: AtomicU64 = AtomicU64::new(1);

/// Per-inode local client write-buffer and cached lease state.
#[derive(Debug, Clone)]
pub struct LocalInodeState {
    pub attr: InodeAttr,
    pub truncate_fence: InodeTruncateFence,
    pub write_mode: WriteBufferMode,
    /// Coalesced small-file write buffer (`<= 64 KiB` under `ExclusiveBuffered` so sealed small
    /// files persist once at `v == 1` in `TinyKV`, `ADR-0002`).
    pub buffered_small: Option<Vec<u8>>,
    /// Highest byte length durably persisted on `zulufs-storage` (distinct from unflushed
    /// `buffered_small` RAM length so `SessionHeartbeat` NEVER inflates `EOF` for unpersisted RAM!).
    pub persisted_size: u64,
    pub dirty_size_reported: bool,
    /// Reference count of currently open local handles to this inode.
    pub open_handles: u32,
    /// Reference count of currently open local WRITER handles to this inode (`ADR-0004` `L1` gate).
    pub writer_handles: u32,
}

/// Callback invoked by `SessionAgent` when `NamespaceGroup` sends `FlushWriteBuffer` or `RevokeWriteBuffer`.
pub type FlushCallback = Arc<
    dyn Fn(InodeId, bool) -> Pin<Box<dyn Future<Output = Result<(u64, u32)>> + Send>> + Send + Sync,
>;

struct LeaseClock {
    origin: Instant,
    anchor: ClientSessionLeaseAnchor,
}

/// Manages one compute-node `ClientSessionLease` (`1 s` heartbeats, `2.5 s` local write self-lock,
/// and inbound Meta callback RPC listener).
pub struct SessionAgent {
    session_id: u64,
    callback_tcp: Arc<TcpTransport>,
    callback_endpoint: Mutex<EndpointAddr>,
    router: Arc<RouterCache>,
    lease: Mutex<LeaseClock>,
    inodes: Mutex<HashMap<InodeId, LocalInodeState>>,
    /// Records `ClientRevokeWriteBuffer` callbacks that arrived before a concurrent first
    /// `create()`/`open()` finished inserting `LocalInodeState`, so buffering is never re-armed.
    pending_revocations: Mutex<HashSet<InodeId>>,
    /// Per-inode async mutex serializing `pwrite` against concurrent `FlushWriteBuffer` /
    /// `RevokeWriteBuffer` callbacks so write-buffer mode transitions are race-free.
    inode_io_locks: Mutex<HashMap<InodeId, Arc<tokio::sync::Mutex<()>>>>,
    flush_cb: Mutex<Option<FlushCallback>>,
    heartbeat_seq: AtomicU64,
    next_handle_id: AtomicU64,
    callback_registered: AtomicBool,
    paused: AtomicBool,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
}

impl SessionAgent {
    /// Starts the callback listener on `127.0.0.1:0` and launches the `heartbeat_interval` renewal loop.
    pub async fn start(
        router: Arc<RouterCache>,
        heartbeat_interval: Duration,
    ) -> Result<Arc<Self>> {
        let callback_tcp = TcpTransport::new();
        let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);

        // Bind callback listener first so its unique OS-assigned address + PID + monotonic counter
        // + high-res clock mint a globally unique non-zero `u64` `session_id` across compute nodes!
        let seq_salt = NEXT_SESSION_ID.fetch_add(1, Ordering::Relaxed);
        let now_nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0u128, |d| d.as_nanos());
        let mut seed_buf = Vec::with_capacity(48);
        seed_buf.extend_from_slice(&std::process::id().to_le_bytes());
        seed_buf.extend_from_slice(&now_nanos.to_le_bytes());
        seed_buf.extend_from_slice(&seq_salt.to_le_bytes());
        seed_buf.extend_from_slice(&callback_tcp.instance_id().to_le_bytes());
        let session_id = ephemeral_block_xxh3_64(&seed_buf).max(1);

        let origin = Instant::now();
        let anchor = ClientSessionLeaseAnchor::with_defaults(session_id, 0);

        let agent = Arc::new(Self {
            session_id,
            callback_tcp: Arc::clone(&callback_tcp),
            callback_endpoint: Mutex::new(EndpointAddr::from("127.0.0.1:0")),
            router,
            lease: Mutex::new(LeaseClock { origin, anchor }),
            inodes: Mutex::new(HashMap::new()),
            pending_revocations: Mutex::new(HashSet::new()),
            inode_io_locks: Mutex::new(HashMap::new()),
            flush_cb: Mutex::new(None),
            heartbeat_seq: AtomicU64::new(1),
            next_handle_id: AtomicU64::new(1),
            callback_registered: AtomicBool::new(false),
            paused: AtomicBool::new(false),
            shutdown_tx,
        });

        let handler: Arc<dyn RpcHandler> = Arc::new(CallbackHandler(Arc::clone(&agent)));
        let bound_ep = callback_tcp
            .bind_and_serve("127.0.0.1:0", handler, None)
            .await?;
        *agent.callback_endpoint.lock() = bound_ep;

        // Initial quorum-verified heartbeat anchors local `2.5 s` write lease cleanly.
        agent.send_heartbeat_once().await?;

        let bg = Arc::clone(&agent);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = tokio::time::sleep(heartbeat_interval) => {
                        if !bg.paused.load(Ordering::Acquire) {
                            let _ = bg.send_heartbeat_once().await;
                        }
                    }
                }
            }
        });

        Ok(agent)
    }

    #[inline]
    pub fn session_id(&self) -> u64 {
        self.session_id
    }

    #[inline]
    pub fn alloc_handle_id(&self) -> u64 {
        self.next_handle_id.fetch_add(1, Ordering::Relaxed)
    }

    pub fn callback_endpoint(&self) -> String {
        self.callback_endpoint.lock().as_str().to_owned()
    }

    pub fn set_flush_callback(&self, cb: FlushCallback) {
        *self.flush_cb.lock() = Some(cb);
    }

    /// Pauses background heartbeats (and shuts down callback listener when `simulate_crash = true`)
    /// to test crashed-writer `3.5 s` lease expiry deterministically.
    pub fn pause_heartbeats(&self, simulate_crash: bool) {
        self.paused.store(true, Ordering::Release);
        if simulate_crash {
            self.callback_tcp.shutdown();
        }
    }

    pub fn is_locally_writable(&self) -> bool {
        let g = self.lease.lock();
        let now_ms = g.origin.elapsed().as_millis() as u64;
        g.anchor.is_locally_writable_at(now_ms)
    }

    /// Sends one `SessionHeartbeat` piggybacking only storage-persisted dirty file sizes
    /// (`persisted_size`, never unflushed RAM `buffered_small` lengths). Sends `callback_endpoint`
    /// only until registered once so steady-state heartbeats stay on Meta's read-only fast path.
    pub async fn send_heartbeat_once(&self) -> Result<()> {
        let reported_sizes: Vec<ReportedInodeSize> = {
            let map = self.inodes.lock();
            map.iter()
                .filter_map(|(&ino, st)| {
                    if !st.dirty_size_reported {
                        Some(ReportedInodeSize {
                            inode_id: ino,
                            size: st.persisted_size,
                            observed_truncate_seq: st.attr.truncate_seq,
                        })
                    } else {
                        None
                    }
                })
                .collect()
        };
        let seq = self.heartbeat_seq.fetch_add(1, Ordering::Relaxed);
        let t_send = {
            let g = self.lease.lock();
            g.origin.elapsed().as_millis() as u64
        };
        let cb_ep =
            (!self.callback_registered.load(Ordering::Acquire)).then(|| self.callback_endpoint());
        let req = SessionHeartbeatReq {
            session_id: self.session_id,
            heartbeat_seq: seq,
            callback_endpoint: cb_ep,
            reported_sizes: reported_sizes.clone(),
        };
        let resp: SessionHeartbeatResp = self
            .router
            .call_meta(false, RpcOpCode::NsSessionHeartbeat, false, &req)
            .await?;
        if resp.heartbeat_seq == seq {
            self.callback_registered.store(true, Ordering::Release);
            {
                let mut g = self.lease.lock();
                g.anchor = ClientSessionLeaseAnchor::with_defaults(self.session_id, t_send);
            }
            if !reported_sizes.is_empty() {
                let mut map = self.inodes.lock();
                for r in reported_sizes {
                    if let Some(st) = map.get_mut(&r.inode_id)
                        && st.persisted_size == r.size
                        && st.attr.truncate_seq == r.observed_truncate_seq
                    {
                        st.dirty_size_reported = true;
                    }
                }
            }
        }
        Ok(())
    }

    /// Returns the per-inode async mutex serializing `pwrite` against flush/revoke callbacks.
    pub fn inode_io_lock(&self, ino: InodeId) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(
            self.inode_io_locks
                .lock()
                .entry(ino)
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    pub fn mark_pending_revocation(&self, ino: InodeId) {
        self.pending_revocations.lock().insert(ino);
    }

    pub fn has_pending_revocation(&self, ino: InodeId) -> bool {
        self.pending_revocations.lock().contains(&ino)
    }

    pub fn take_pending_revocation(&self, ino: InodeId) -> bool {
        self.pending_revocations.lock().remove(&ino)
    }

    pub fn upsert_inode_state(&self, st: LocalInodeState) {
        self.inodes.lock().insert(st.attr.inode_id, st);
    }

    pub fn get_inode_state(&self, ino: InodeId) -> Option<LocalInodeState> {
        self.inodes.lock().get(&ino).cloned()
    }

    pub fn with_inode_state_mut<R>(
        &self,
        ino: InodeId,
        f: impl FnOnce(&mut LocalInodeState) -> R,
    ) -> Option<R> {
        let mut map = self.inodes.lock();
        map.get_mut(&ino).map(f)
    }

    /// Returns the number of currently open local writer handles on this Mount Daemon for `ino`.
    pub fn local_writer_count(&self, ino: InodeId) -> u32 {
        self.inodes
            .lock()
            .get(&ino)
            .map_or(0, |st| st.writer_handles)
    }

    /// Atomically decrements `open_handles` (and `writer_handles` when `is_writer == true`) for
    /// `ino` and removes cached state + io lock when `open_handles` reaches `0`.
    pub fn release_inode_handle(&self, ino: InodeId, is_writer: bool) {
        let mut map = self.inodes.lock();
        let should_remove = if let Some(st) = map.get_mut(&ino) {
            st.open_handles = st.open_handles.saturating_sub(1);
            if is_writer {
                st.writer_handles = st.writer_handles.saturating_sub(1);
            }
            st.open_handles == 0
        } else {
            false
        };
        if should_remove {
            map.remove(&ino);
            let mut locks = self.inode_io_locks.lock();
            if locks.get(&ino).is_some_and(|l| Arc::strong_count(l) == 1) {
                locks.remove(&ino);
            }
        }
    }

    pub fn remove_inode_state(&self, ino: InodeId) {
        self.inodes.lock().remove(&ino);
        let mut locks = self.inode_io_locks.lock();
        if locks.get(&ino).is_some_and(|l| Arc::strong_count(l) == 1) {
            locks.remove(&ino);
        }
    }

    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        self.callback_tcp.shutdown();
    }
}

struct CallbackHandler(Arc<SessionAgent>);

impl RpcHandler for CallbackHandler {
    fn handle_rpc(
        &self,
        ctx: RpcContext,
        payload: Bytes,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
        Box::pin(async move {
            let op = RpcOpCode::from_u16(ctx.header.op_code).ok_or_else(|| {
                ZulufsError::InvalidArgument(format!("unknown callback op {}", ctx.header.op_code))
            })?;
            let cb = self.0.flush_cb.lock().clone().ok_or_else(|| {
                ZulufsError::InvalidArgument("flush callback not registered".into())
            })?;
            match op {
                RpcOpCode::ClientFlushWriteBuffer => {
                    let req: FlushWriteBufferReq = serde_json::from_slice(&payload)
                        .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                    let (flushed_size, observed_truncate_seq) = cb(req.inode_id, false).await?;
                    let resp = FlushWriteBufferResp {
                        inode_id: req.inode_id,
                        flushed_size,
                        observed_truncate_seq,
                    };
                    Ok(Bytes::from(
                        serde_json::to_vec(&resp).map_err(|e| ZulufsError::Codec(e.to_string()))?,
                    ))
                }
                RpcOpCode::ClientRevokeWriteBuffer => {
                    let req: RevokeWriteBufferReq = serde_json::from_slice(&payload)
                        .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                    let (flushed_size, observed_truncate_seq) = cb(req.inode_id, true).await?;
                    let resp = RevokeWriteBufferResp {
                        inode_id: req.inode_id,
                        flushed_size,
                        observed_truncate_seq,
                    };
                    Ok(Bytes::from(
                        serde_json::to_vec(&resp).map_err(|e| ZulufsError::Codec(e.to_string()))?,
                    ))
                }
                other => Err(ZulufsError::InvalidArgument(format!(
                    "unexpected callback op {other:?}"
                ))),
            }
        })
    }
}
