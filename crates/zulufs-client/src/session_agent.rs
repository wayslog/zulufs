//! Node-aggregated `ClientSessionLease` heartbeat agent (`2.5 s < 3.5 s` self-lock),
//! `ExclusiveBuffered` `<= 64 KiB` write coalescing buffer, and `< 2 ms` `FlushWriteBuffer` /
//! `< 5 ms` `RevokeWriteBuffer` callback listener (`ADR-0006`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use zulufs_common::{
    ChainId, ChunkId, ClientSessionLeaseAnchor, CloseFileReq, FlushWriteBufferReq,
    FlushWriteBufferResp, HomeShardId, InodeAttr, InodeId, InodeTruncateFence, ReportedInodeSize,
    Result, RevokeWriteBufferReq, RevokeWriteBufferResp, RpcOpCode, SessionHeartbeatReq,
    SessionHeartbeatResp, SessionHeartbeatV2Resp, WriteBufferMode, WriteCapToken, ZulufsError,
    current_wall_ms, ephemeral_block_xxh3_64,
};
use zulufs_transport::{EndpointAddr, RpcContext, RpcHandler, TcpTransport};

use crate::router_cache::RouterCache;

static NEXT_SESSION_ID: AtomicU64 = AtomicU64::new(1);

const MAX_PENDING_CLOSES_PER_HEARTBEAT: usize = 32;
const MAX_PENDING_CLOSES_SATURATED_BATCH: usize = 256;
const PENDING_CLOSE_RECONCILE_BUDGET: Duration = Duration::from_millis(250);
const DEFAULT_PENDING_CLOSE_HIGH_WATER: usize = 65_536;
const PENDING_CLOSE_RPC_TIMEOUT: Duration = Duration::from_secs(2);
const FINITE_WRITE_CAP_REFRESH_MARGIN_MS: u64 = 3_000;
const UNLIMITED_WRITE_CAP_REFRESH_MARGIN_MS: u64 = 5_000;

type PendingCloseKey = (HomeShardId, InodeId, u64);

#[derive(Debug, Clone)]
struct PendingClose {
    req: CloseFileReq,
    pending_trim: bool,
}

#[derive(Default)]
struct QuotaFenceState {
    fenced: HashSet<InodeId>,
    reopened_growth_unverified: HashSet<InodeId>,
    paid_byte_limits: HashMap<InodeId, u64>,
    write_caps: HashMap<ChunkId, WriteCapToken>,
    legacy_no_write_cap_shards: HashSet<HomeShardId>,
    open_gen: HashMap<InodeId, u64>,
    next_gen: u64,
}

/// Per-inode local client write-buffer and cached lease state.
#[derive(Debug, Clone, Serialize, Deserialize)]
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

/// Serializable `SessionAgent` snapshot transferred across `< 50 ms` `SIGHUP` graceful upgrade (`ADR-0007`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionAgentSnapshot {
    pub session_id: u64,
    pub next_handle_id: u64,
    pub heartbeat_seq: u64,
    pub active_shards: Vec<HomeShardId>,
    pub inodes: Vec<LocalInodeState>,
}

/// Callback invoked by `SessionAgent` when `NamespaceGroup` sends `FlushWriteBuffer` or `RevokeWriteBuffer`.
pub type FlushCallback = Arc<
    dyn Fn(InodeId, bool) -> Pin<Box<dyn Future<Output = Result<(u64, u32)>> + Send>> + Send + Sync,
>;

struct LeaseClock {
    origin: Instant,
    /// Per-shard `ClientSessionLeaseAnchor` updated strictly on each shard's own heartbeat ACK
    /// so a partial partition on `Shard s` still fences writes to `Shard s` at `2.5 s < 3.5 s`.
    shard_anchors: HashMap<HomeShardId, ClientSessionLeaseAnchor>,
}

/// Manages one compute-node `ClientSessionLease` (`1 s` heartbeats, `2.5 s` per-shard local write
/// self-lock, and inbound Meta callback RPC listener across Multi-Raft `NamespaceGroup` shards).
pub struct SessionAgent {
    session_id: u64,
    callback_tcp: Arc<TcpTransport>,
    callback_endpoint: Mutex<EndpointAddr>,
    router: Arc<RouterCache>,
    lease: Mutex<LeaseClock>,
    inodes: Mutex<HashMap<InodeId, LocalInodeState>>,
    /// Failed close RPCs retained unconditionally for background reconciliation so server handles
    /// and unlinked `OrphanInode`s never stay pinned after transient outages (`PR #29 Codex P2`).
    pending_closes: Mutex<BTreeMap<PendingCloseKey, PendingClose>>,
    /// Per-shard rotating reconciliation cursor so a persistently blocked lowest-key handle
    /// cannot starve independent queued closes on the same shard.
    pending_close_cursors: Mutex<HashMap<HomeShardId, (InodeId, u64)>>,
    /// High-water mark at which new opens apply backpressure and reconciliation accelerates.
    pending_close_high_water: usize,
    /// Shards with an active background pending-close reconciler task (at most 1 per shard).
    reconciling_shards: Mutex<HashSet<HomeShardId>>,
    /// Per-shard async mutex serializing background pending-close reconciliation against
    /// foreground `drain_pending_closes` so overlapping close RPCs are never sent concurrently.
    shard_reconcile_locks: Mutex<HashMap<HomeShardId, Arc<tokio::sync::Mutex<()>>>>,
    /// Records `ClientRevokeWriteBuffer` callbacks that arrived before a concurrent first
    /// `create()`/`open()` finished inserting `LocalInodeState`, so buffering is never re-armed.
    pending_revocations: Mutex<HashSet<InodeId>>,
    quota_fences: Mutex<QuotaFenceState>,
    /// Per-inode async mutex serializing `pwrite` against concurrent `FlushWriteBuffer` /
    /// `RevokeWriteBuffer` callbacks so write-buffer mode transitions are race-free.
    inode_io_locks: Mutex<HashMap<InodeId, Arc<tokio::sync::Mutex<()>>>>,
    flush_cb: Mutex<Option<FlushCallback>>,
    heartbeat_seq: AtomicU64,
    next_handle_id: AtomicU64,
    callback_registered_shards: Mutex<HashSet<HomeShardId>>,
    active_shards: Mutex<HashSet<HomeShardId>>,
    paused: AtomicBool,
    bg_heartbeat_lock: tokio::sync::Mutex<()>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
}

impl SessionAgent {
    /// Starts the callback listener on `127.0.0.1:0` and launches the `heartbeat_interval` renewal loop.
    pub async fn start(
        router: Arc<RouterCache>,
        heartbeat_interval: Duration,
    ) -> Result<Arc<Self>> {
        let callback_tcp = TcpTransport::new();
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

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
        let mut shard_anchors = HashMap::new();
        shard_anchors.insert(
            HomeShardId(0),
            ClientSessionLeaseAnchor::with_defaults(session_id, 0),
        );
        let mut active_shards = HashSet::new();
        active_shards.insert(HomeShardId(0));

        let agent = Arc::new(Self {
            session_id,
            callback_tcp: Arc::clone(&callback_tcp),
            callback_endpoint: Mutex::new(EndpointAddr::from("127.0.0.1:0")),
            router,
            lease: Mutex::new(LeaseClock {
                origin,
                shard_anchors,
            }),
            inodes: Mutex::new(HashMap::new()),
            pending_closes: Mutex::new(BTreeMap::new()),
            pending_close_cursors: Mutex::new(HashMap::new()),
            pending_close_high_water: DEFAULT_PENDING_CLOSE_HIGH_WATER,
            reconciling_shards: Mutex::new(HashSet::new()),
            shard_reconcile_locks: Mutex::new(HashMap::new()),
            pending_revocations: Mutex::new(HashSet::new()),
            quota_fences: Mutex::new(QuotaFenceState::default()),
            inode_io_locks: Mutex::new(HashMap::new()),
            flush_cb: Mutex::new(None),
            heartbeat_seq: AtomicU64::new(1),
            next_handle_id: AtomicU64::new(1),
            callback_registered_shards: Mutex::new(HashSet::new()),
            active_shards: Mutex::new(active_shards),
            paused: AtomicBool::new(false),
            bg_heartbeat_lock: tokio::sync::Mutex::new(()),
            shutdown_tx,
        });

        let handler: Arc<dyn RpcHandler> = Arc::new(CallbackHandler(Arc::clone(&agent)));
        let bound_ep = callback_tcp
            .bind_and_serve("127.0.0.1:0", handler, None)
            .await?;
        *agent.callback_endpoint.lock() = bound_ep;

        // Initial quorum-verified heartbeat anchors local `2.5 s` write lease cleanly.
        agent.send_heartbeat_once().await?;

        Self::spawn_heartbeat_loop(&agent, heartbeat_interval, shutdown_rx);
        Ok(agent)
    }

    /// Starts a standby [`SessionAgent`] adopting `snapshot` (`session_id`, `next_handle_id`,
    /// `inodes`, `active_shards`) and immediately heartbeating EVERY shard in `active_shards`
    /// with the standby daemon's fresh `callback_endpoint` (`ADR-0007`, `R2 P0-1`).
    pub async fn start_adopting(
        router: Arc<RouterCache>,
        heartbeat_interval: Duration,
        snapshot: SessionAgentSnapshot,
    ) -> Result<Arc<Self>> {
        let callback_tcp = TcpTransport::new();
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

        let origin = Instant::now();
        let mut active_shards: HashSet<HomeShardId> = snapshot.active_shards.into_iter().collect();
        active_shards.insert(HomeShardId(0));
        let mut shard_anchors = HashMap::new();
        for &sh in &active_shards {
            shard_anchors.insert(
                sh,
                ClientSessionLeaseAnchor::with_defaults(snapshot.session_id, 0),
            );
        }
        let mut inodes = HashMap::with_capacity(snapshot.inodes.len());
        let mut reopened_growth_unverified = HashSet::new();
        let mut paid_byte_limits = HashMap::new();
        for st in snapshot.inodes {
            active_shards.insert(st.attr.inode_id.home_shard());
            if st.writer_handles > 0 && st.attr.alloc_map.reserved_upper_bound() > 0 {
                reopened_growth_unverified.insert(st.attr.inode_id);
            }
            if st.writer_handles > 0 && st.attr.quota_root_ino.is_some() {
                paid_byte_limits.insert(st.attr.inode_id, st.attr.size);
            }
            inodes.insert(st.attr.inode_id, st);
        }

        let agent = Arc::new(Self {
            session_id: snapshot.session_id,
            callback_tcp: Arc::clone(&callback_tcp),
            callback_endpoint: Mutex::new(EndpointAddr::from("127.0.0.1:0")),
            router,
            lease: Mutex::new(LeaseClock {
                origin,
                shard_anchors,
            }),
            inodes: Mutex::new(inodes),
            pending_closes: Mutex::new(BTreeMap::new()),
            pending_close_cursors: Mutex::new(HashMap::new()),
            pending_close_high_water: DEFAULT_PENDING_CLOSE_HIGH_WATER,
            reconciling_shards: Mutex::new(HashSet::new()),
            shard_reconcile_locks: Mutex::new(HashMap::new()),
            pending_revocations: Mutex::new(HashSet::new()),
            quota_fences: Mutex::new(QuotaFenceState {
                reopened_growth_unverified,
                paid_byte_limits,
                ..Default::default()
            }),
            inode_io_locks: Mutex::new(HashMap::new()),
            flush_cb: Mutex::new(None),
            heartbeat_seq: AtomicU64::new(snapshot.heartbeat_seq.max(1)),
            next_handle_id: AtomicU64::new(snapshot.next_handle_id.max(1)),
            // Empty so every shard immediately receives standby's new `callback_endpoint`!
            callback_registered_shards: Mutex::new(HashSet::new()),
            active_shards: Mutex::new(active_shards),
            paused: AtomicBool::new(false),
            bg_heartbeat_lock: tokio::sync::Mutex::new(()),
            shutdown_tx,
        });

        let handler: Arc<dyn RpcHandler> = Arc::new(CallbackHandler(Arc::clone(&agent)));
        let bound_ep = callback_tcp
            .bind_and_serve("127.0.0.1:0", handler, None)
            .await?;
        *agent.callback_endpoint.lock() = bound_ep;

        // Immediately renew & update `callback_endpoint` on EVERY active shard!
        agent.send_heartbeat_once().await?;

        Self::spawn_heartbeat_loop(&agent, heartbeat_interval, shutdown_rx);
        Ok(agent)
    }

    fn spawn_heartbeat_loop(
        agent: &Arc<Self>,
        heartbeat_interval: Duration,
        mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
    ) {
        let bg = Arc::clone(agent);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = tokio::time::sleep(heartbeat_interval) => {
                        let _bg_guard = tokio::select! {
                            _ = shutdown_rx.changed() => {
                                if *shutdown_rx.borrow() {
                                    break;
                                }
                                continue;
                            }
                            guard = bg.bg_heartbeat_lock.lock() => guard,
                        };
                        if *shutdown_rx.borrow() {
                            break;
                        }
                        if !bg.paused.load(Ordering::Acquire) {
                            let _ = bg.send_heartbeat_once().await;
                        }
                    }
                }
            }
        });
    }

    /// Exports a serializable snapshot of this compute node's session state for live upgrade (`ADR-0007`).
    /// `SessionAgentSnapshot` remains wire-compatible with `HANDOFF_PROTO_V2` (`ADR-0014`);
    /// `MountUpgradeCoordinator` enforces `drain_pending_closes` before snapshot export so no
    /// pending close is silently dropped across graceful handoff.
    pub fn export_snapshot(&self) -> SessionAgentSnapshot {
        let active_shards: Vec<HomeShardId> = self.active_shards.lock().iter().copied().collect();
        let inodes: Vec<LocalInodeState> = self.inodes.lock().values().cloned().collect();
        SessionAgentSnapshot {
            session_id: self.session_id,
            next_handle_id: self.next_handle_id.load(Ordering::Acquire),
            heartbeat_seq: self.heartbeat_seq.load(Ordering::Acquire),
            active_shards,
            inodes,
        }
    }

    /// Returns all currently tracked open inode IDs (for `flush_all_buffered_writes`).
    pub fn tracked_inode_ids(&self) -> Vec<InodeId> {
        self.inodes.lock().keys().copied().collect()
    }

    /// Stops local heartbeat and callback listener cleanly during graceful handoff without
    /// mutating any Meta open handles (standby has already adopted `session_id`).
    pub fn shutdown_for_handoff(&self) {
        self.paused.store(true, Ordering::Release);
        let _ = self.shutdown_tx.send(true);
        self.callback_tcp.shutdown();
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

    #[inline]
    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Acquire)
    }

    /// Suspends background heartbeat ticks while the returned guard is held (waiting for any
    /// in-flight background tick to complete before returning). Foreground lease operations
    /// (`send_heartbeat_once`, `ensure_shard_lease`) remain unaffected.
    pub async fn suspend_background_heartbeats(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.bg_heartbeat_lock.lock().await
    }

    pub fn is_locally_writable(&self) -> bool {
        self.is_locally_writable_for(HomeShardId(0))
    }

    /// Checks whether this node holds an unexpired `2.5 s` local write lease specifically anchored
    /// by `shard`'s own `SessionHeartbeat` ACK (`ADR-0006` Multi-Raft isolation).
    pub fn is_locally_writable_for(&self, shard: HomeShardId) -> bool {
        let g = self.lease.lock();
        let now_ms = g.origin.elapsed().as_millis() as u64;
        g.shard_anchors
            .get(&shard)
            .is_some_and(|a| a.is_locally_writable_at(now_ms))
    }

    /// Ensures `shard` is registered in `active_shards`, has an active `callback_endpoint`, and
    /// holds a freshly anchored local write lease before a cold first mutation/open/flock on `shard`.
    pub async fn ensure_shard_lease(&self, shard: HomeShardId) -> Result<()> {
        self.active_shards.lock().insert(shard);
        let registered = self.callback_registered_shards.lock().contains(&shard);
        if registered && self.is_locally_writable_for(shard) {
            return Ok(());
        }
        if self.paused.load(Ordering::Acquire) {
            return Err(ZulufsError::ClientLeaseExpired {
                session_id: self.session_id,
            });
        }
        self.send_heartbeat_to_shard(shard).await
    }

    /// Enqueues a failed non-terminal close RPC unconditionally for background reconciliation.
    /// When the queue exceeds `pending_close_high_water`, new opens apply backpressure while
    /// existing close obligations are always retained so handles never leak permanently.
    pub fn enqueue_pending_close(&self, req: CloseFileReq, pending_trim: bool) {
        self.active_shards.lock().insert(req.inode_id.home_shard());
        let key: PendingCloseKey = (req.inode_id.home_shard(), req.inode_id, req.handle_id);
        let mut q = self.pending_closes.lock();
        if let Some(existing) = q.get_mut(&key) {
            existing.pending_trim |= pending_trim;
            if existing.pending_trim {
                existing.req.final_size = None;
            } else if req.final_size.is_some() {
                existing.req.final_size = req.final_size;
            }
            existing.req.observed_truncate_seq = existing
                .req
                .observed_truncate_seq
                .max(req.observed_truncate_seq);
            return;
        }
        q.insert(key, PendingClose { req, pending_trim });
        let len = q.len();
        if len >= self.pending_close_high_water
            && (len == self.pending_close_high_water || len.is_multiple_of(1024))
        {
            tracing::warn!(
                session_id = self.session_id,
                pending_closes = len,
                high_water = self.pending_close_high_water,
                "pending close reconciliation queue saturated; retaining obligation and applying open backpressure"
            );
        }
    }

    /// Async close-enqueue variant that attempts one bounded reconciliation pass when the queue
    /// reaches `pending_close_high_water`, then unconditionally retains `req`.
    pub async fn enqueue_pending_close_async(&self, req: CloseFileReq, pending_trim: bool) {
        let shard = req.inode_id.home_shard();
        let saturated = self.pending_closes.lock().len() >= self.pending_close_high_water;
        if saturated && !self.paused.load(Ordering::Acquire) && !*self.shutdown_tx.borrow() {
            let shard_lock = self.shard_reconcile_lock(shard);
            if let Ok(guard) = shard_lock.try_lock() {
                let _ = self
                    .reconcile_pending_closes_for_shard_locked(shard, guard)
                    .await;
            }
        }
        self.enqueue_pending_close(req, pending_trim);
    }

    /// Applies backpressure to new `open()`/`create()` calls once `pending_closes` reaches
    /// `pending_close_high_water`, attempting one bounded reconciliation pass before returning `Busy`.
    pub async fn check_pending_close_backpressure(&self, shard: HomeShardId) -> Result<()> {
        if self.pending_closes.lock().len() < self.pending_close_high_water {
            return Ok(());
        }
        if !self.paused.load(Ordering::Acquire) && !*self.shutdown_tx.borrow() {
            let _ = self.reconcile_pending_closes_for_shard(shard).await;
        }
        let len = self.pending_closes.lock().len();
        if len >= self.pending_close_high_water {
            return Err(ZulufsError::Busy(format!(
                "pending close reconciliation queue saturated ({len} >= {}); retrying closes before opening new handles",
                self.pending_close_high_water
            )));
        }
        Ok(())
    }

    /// Returns the number of close RPCs currently queued for background reconciliation.
    pub fn pending_close_count(&self) -> usize {
        self.pending_closes.lock().len()
    }

    fn shard_reconcile_lock(&self, shard: HomeShardId) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.shard_reconcile_locks.lock();
        Arc::clone(
            locks
                .entry(shard)
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    /// Returns `true` when `err` indicates a legacy MetaServer does not implement a newer RPC
    /// op-code (`UnsupportedOperation` or `MetaRpcHandler::handle_rpc`'s legacy `InvalidArgument`
    /// unknown/unsupported op-code errors).
    pub(crate) fn is_unsupported_meta_opcode_error(err: &ZulufsError) -> bool {
        match err {
            ZulufsError::UnsupportedOperation(_) => true,
            ZulufsError::InvalidArgument(msg) => {
                msg.contains("unknown op_code")
                    || msg.contains("unsupported MetaServer RPC op_code")
            }
            _ => false,
        }
    }

    /// Returns `true` when a `CloseFile` error is terminal (retrying cannot make further progress).
    pub fn is_terminal_close_error(err: &ZulufsError) -> bool {
        match err {
            ZulufsError::QuotaExceeded(_)
            | ZulufsError::ClientLeaseExpired { .. }
            | ZulufsError::InvalidArgument(_)
            | ZulufsError::StaleHandle(_) => true,
            ZulufsError::EntryNotFound(msg) => {
                !msg.contains("NamespaceGroup shard") && !msg.contains("no registered endpoints")
            }
            _ => false,
        }
    }

    async fn reconcile_pending_closes_for_shard(&self, shard: HomeShardId) -> usize {
        let shard_lock = self.shard_reconcile_lock(shard);
        let guard = shard_lock.lock().await;
        self.reconcile_pending_closes_for_shard_locked(shard, guard)
            .await
    }

    async fn reconcile_pending_closes_for_shard_locked(
        &self,
        shard: HomeShardId,
        _reconcile_guard: tokio::sync::MutexGuard<'_, ()>,
    ) -> usize {
        if self.paused.load(Ordering::Acquire) || *self.shutdown_tx.borrow() {
            return 0;
        }
        let batch: Vec<(PendingCloseKey, PendingClose)> = {
            let cursor = self.pending_close_cursors.lock().get(&shard).copied();
            let q = self.pending_closes.lock();
            let batch_limit = if q.len() >= self.pending_close_high_water {
                MAX_PENDING_CLOSES_SATURATED_BATCH
            } else {
                MAX_PENDING_CLOSES_PER_HEARTBEAT
            };
            let min_key = (shard, InodeId::from_raw(0), 0);
            let max_key = (shard, InodeId::from_raw(u64::MAX), u64::MAX);
            let mut out = Vec::with_capacity(batch_limit.min(q.len()));
            if let Some((c_ino, c_handle)) = cursor {
                let pivot = (shard, c_ino, c_handle);
                for (&k, v) in q
                    .range((
                        std::ops::Bound::Excluded(pivot),
                        std::ops::Bound::Included(max_key),
                    ))
                    .take(batch_limit)
                {
                    out.push((k, v.clone()));
                }
                if out.len() < batch_limit {
                    let rem = batch_limit - out.len();
                    for (&k, v) in q
                        .range((
                            std::ops::Bound::Included(min_key),
                            std::ops::Bound::Included(pivot),
                        ))
                        .take(rem)
                    {
                        out.push((k, v.clone()));
                    }
                }
            } else {
                for (&k, v) in q.range(min_key..=max_key).take(batch_limit) {
                    out.push((k, v.clone()));
                }
            }
            out
        };
        let started = Instant::now();
        let mut reconciled = 0usize;
        let mut last_attempted: Option<(InodeId, u64)> = None;
        for (attempted, (key, pc)) in batch.into_iter().enumerate() {
            if self.paused.load(Ordering::Acquire)
                || *self.shutdown_tx.borrow()
                || (attempted > 0 && started.elapsed() >= PENDING_CLOSE_RECONCILE_BUDGET)
            {
                break;
            }
            last_attempted = Some((key.1, key.2));
            let rpc_fut = async {
                if pc.pending_trim {
                    let r = self
                        .router
                        .call_meta_shard::<_, ()>(
                            shard,
                            RpcOpCode::NsCloseFilePendingTrim,
                            true,
                            &pc.req,
                        )
                        .await;
                    if r.as_ref()
                        .is_err_and(Self::is_unsupported_meta_opcode_error)
                    {
                        let fb = self
                            .router
                            .call_meta_shard::<_, ()>(shard, RpcOpCode::NsCloseFile, true, &pc.req)
                            .await;
                        (fb, false)
                    } else {
                        (r, true)
                    }
                } else {
                    let r = self
                        .router
                        .call_meta_shard::<_, ()>(shard, RpcOpCode::NsCloseFile, true, &pc.req)
                        .await;
                    (r, false)
                }
            };
            let (res, used_pending_trim): (Result<()>, bool) =
                match tokio::time::timeout(PENDING_CLOSE_RPC_TIMEOUT, rpc_fut).await {
                    Ok(pair) => pair,
                    Err(_) => continue,
                };
            let matches_entry = |item: &PendingClose| {
                item.req.inode_id == pc.req.inode_id
                    && item.req.handle_id == pc.req.handle_id
                    && item.pending_trim == pc.pending_trim
                    && item.req.final_size == pc.req.final_size
                    && item.req.observed_truncate_seq == pc.req.observed_truncate_seq
            };
            let should_remove = match res {
                Ok(()) => true,
                Err(ZulufsError::QuotaExceeded(_))
                    if !pc.pending_trim && pc.req.write && pc.req.final_size.is_some() =>
                {
                    let pending_trim_req = CloseFileReq {
                        final_size: None,
                        ..pc.req.clone()
                    };
                    let fb_fut = async {
                        let r = self
                            .router
                            .call_meta_shard::<_, ()>(
                                shard,
                                RpcOpCode::NsCloseFilePendingTrim,
                                true,
                                &pending_trim_req,
                            )
                            .await;
                        if r.as_ref()
                            .is_err_and(Self::is_unsupported_meta_opcode_error)
                        {
                            let r2 = self
                                .router
                                .call_meta_shard::<_, ()>(
                                    shard,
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
                    match tokio::time::timeout(PENDING_CLOSE_RPC_TIMEOUT, fb_fut).await {
                        Ok((Ok(()), _)) => true,
                        Ok((Err(ref fb_err), _)) if Self::is_terminal_close_error(fb_err) => true,
                        Ok((Err(_), fb_used_pending_trim)) => {
                            let mut q = self.pending_closes.lock();
                            if let Some(item) = q.get_mut(&key)
                                && matches_entry(item)
                            {
                                item.pending_trim = fb_used_pending_trim;
                                item.req.final_size = None;
                            }
                            continue;
                        }
                        Err(_) => {
                            let mut q = self.pending_closes.lock();
                            if let Some(item) = q.get_mut(&key)
                                && matches_entry(item)
                            {
                                item.pending_trim = true;
                                item.req.final_size = None;
                            }
                            continue;
                        }
                    }
                }
                Err(ref err) if Self::is_terminal_close_error(err) => true,
                Err(_) => {
                    if pc.pending_trim && !used_pending_trim {
                        let mut q = self.pending_closes.lock();
                        if let Some(item) = q.get_mut(&key)
                            && matches_entry(item)
                        {
                            item.pending_trim = false;
                        }
                    }
                    continue;
                }
            };
            if should_remove {
                let mut q = self.pending_closes.lock();
                if q.get(&key).is_some_and(matches_entry) {
                    q.remove(&key);
                    reconciled += 1;
                }
            }
        }
        let shard_empty = self
            .pending_closes
            .lock()
            .range(
                (shard, InodeId::from_raw(0), 0)..=(shard, InodeId::from_raw(u64::MAX), u64::MAX),
            )
            .next()
            .is_none();
        let mut cursors = self.pending_close_cursors.lock();
        if shard_empty {
            cursors.remove(&shard);
        } else if let Some(pos) = last_attempted {
            cursors.insert(shard, pos);
        }
        reconciled
    }

    fn spawn_pending_close_reconciler(self: &Arc<Self>, shard: HomeShardId) {
        if self.paused.load(Ordering::Acquire) || *self.shutdown_tx.borrow() {
            return;
        }
        let has_pending = self
            .pending_closes
            .lock()
            .range(
                (shard, InodeId::from_raw(0), 0)..=(shard, InodeId::from_raw(u64::MAX), u64::MAX),
            )
            .next()
            .is_some();
        if !has_pending {
            return;
        }
        if !self.reconciling_shards.lock().insert(shard) {
            return;
        }
        let me = Arc::clone(self);
        tokio::spawn(async move {
            struct ShardReconcileGuard<'a>(&'a SessionAgent, HomeShardId);
            impl Drop for ShardReconcileGuard<'_> {
                fn drop(&mut self) {
                    self.0.reconciling_shards.lock().remove(&self.1);
                }
            }
            let _guard = ShardReconcileGuard(&me, shard);
            let _ = me.reconcile_pending_closes_for_shard(shard).await;
        });
    }

    /// Attempts to reconcile all queued `pending_closes` before `timeout` elapses.
    /// Used by `MountUpgradeCoordinator` before Phase 2 cutover and snapshot export so no
    /// pending close is silently dropped across graceful handoff (`PR #29 Codex P2`).
    pub async fn drain_pending_closes(&self, timeout: Duration) -> Result<()> {
        if self.pending_closes.lock().is_empty() {
            return Ok(());
        }
        let deadline = Instant::now() + timeout;
        loop {
            let shards: Vec<HomeShardId> = {
                let q = self.pending_closes.lock();
                if q.is_empty() {
                    return Ok(());
                }
                let set: HashSet<HomeShardId> = q.keys().map(|&(sh, _, _)| sh).collect();
                set.into_iter().collect()
            };
            let mut drained = 0usize;
            for shard in shards {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                if let Ok(n) =
                    tokio::time::timeout(remaining, self.reconcile_pending_closes_for_shard(shard))
                        .await
                {
                    drained += n;
                }
            }
            let left = self.pending_closes.lock().len();
            if left == 0 {
                return Ok(());
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(ZulufsError::Busy(format!(
                    "cannot complete graceful handoff with {left} unreconciled pending close(s)"
                )));
            }
            if drained == 0 {
                tokio::time::sleep(Duration::from_millis(25).min(remaining)).await;
            }
        }
    }

    /// Sends one `SessionHeartbeat` to `shard`, piggybacking ONLY storage-persisted dirty file
    /// sizes belonging to `shard` and clearing `dirty_size_reported` strictly upon `shard`'s ACK.
    pub async fn send_heartbeat_to_shard(&self, shard: HomeShardId) -> Result<()> {
        self.active_shards.lock().insert(shard);
        let reported_snapshots: Vec<(ReportedInodeSize, u64)> = {
            let map = self.inodes.lock();
            let fences = self.quota_fences.lock();
            map.iter()
                .filter_map(|(&ino, st)| {
                    if !st.dirty_size_reported && ino.home_shard() == shard {
                        let open_gen = fences.open_gen.get(&ino).copied().unwrap_or(0);
                        Some((
                            ReportedInodeSize {
                                inode_id: ino,
                                size: st.persisted_size,
                                observed_truncate_seq: st.attr.truncate_seq,
                            },
                            open_gen,
                        ))
                    } else {
                        None
                    }
                })
                .collect()
        };
        let reported_sizes: Vec<ReportedInodeSize> =
            reported_snapshots.iter().map(|(r, _)| r.clone()).collect();
        let seq = self.heartbeat_seq.fetch_add(1, Ordering::Relaxed);
        let t_send = {
            let g = self.lease.lock();
            g.origin.elapsed().as_millis() as u64
        };
        let needs_cb = !self.callback_registered_shards.lock().contains(&shard);
        let cb_ep = needs_cb.then(|| self.callback_endpoint());
        let req = SessionHeartbeatReq {
            session_id: self.session_id,
            heartbeat_seq: seq,
            callback_endpoint: cb_ep,
            reported_sizes,
        };
        let (resp, used_v2): (SessionHeartbeatV2Resp, bool) = match self
            .router
            .call_meta_shard::<_, SessionHeartbeatV2Resp>(
                shard,
                RpcOpCode::NsSessionHeartbeatV2,
                false,
                &req,
            )
            .await
        {
            Ok(v2) => (v2, true),
            Err(ref e) if Self::is_unsupported_meta_opcode_error(e) => {
                let legacy: SessionHeartbeatResp = self
                    .router
                    .call_meta_shard(shard, RpcOpCode::NsSessionHeartbeat, false, &req)
                    .await?;
                (
                    SessionHeartbeatV2Resp {
                        heartbeat_seq: legacy.heartbeat_seq,
                        fenced_inodes: Vec::new(),
                    },
                    false,
                )
            }
            Err(e) => return Err(e),
        };
        if resp.heartbeat_seq == seq {
            self.callback_registered_shards.lock().insert(shard);
            {
                let mut g = self.lease.lock();
                g.shard_anchors.insert(
                    shard,
                    ClientSessionLeaseAnchor::with_defaults(self.session_id, t_send),
                );
            }
            let fenced_map: HashMap<InodeId, u32> = if used_v2 {
                resp.fenced_inodes
                    .into_iter()
                    .map(|n| (n.inode_id, n.truncate_seq))
                    .collect()
            } else {
                HashMap::new()
            };
            let snap_gen_by_ino: HashMap<InodeId, u64> = reported_snapshots
                .iter()
                .map(|(r, g)| (r.inode_id, *g))
                .collect();
            let mut map = self.inodes.lock();
            let mut fences = self.quota_fences.lock();
            if used_v2 {
                for (&ino, &fenced_seq) in &fenced_map {
                    let gen_matches = snap_gen_by_ino
                        .get(&ino)
                        .is_some_and(|&sg| fences.open_gen.get(&ino).copied().unwrap_or(0) == sg);
                    if gen_matches
                        && map.get(&ino).is_some_and(|st| {
                            st.writer_handles > 0 && st.attr.truncate_seq == fenced_seq
                        })
                    {
                        fences.fenced.insert(ino);
                    }
                }
            }
            for (r, snap_gen) in reported_snapshots {
                if used_v2 && fenced_map.contains_key(&r.inode_id) {
                    continue;
                }
                if let Some(st) = map.get_mut(&r.inode_id)
                    && fences.open_gen.get(&r.inode_id).copied().unwrap_or(0) == snap_gen
                    && st.persisted_size == r.size
                    && st.attr.truncate_seq == r.observed_truncate_seq
                {
                    if used_v2 {
                        fences.fenced.remove(&r.inode_id);
                        st.dirty_size_reported = true;
                    } else if !fences.fenced.contains(&r.inode_id) {
                        st.dirty_size_reported = true;
                    }
                }
            }
        }
        Ok(())
    }

    pub fn is_quota_fenced(&self, ino: InodeId) -> bool {
        self.quota_fences.lock().fenced.contains(&ino)
    }

    pub fn mark_quota_fenced(&self, ino: InodeId) {
        self.quota_fences.lock().fenced.insert(ino);
    }

    pub fn clear_quota_fenced(&self, ino: InodeId) {
        self.quota_fences.lock().fenced.remove(&ino);
    }

    /// Applies an acknowledged `NsCommitWriteBarrier` response for `ino` without clobbering
    /// concurrent sibling handle extensions (`st.persisted_size > committed_attr.size`),
    /// truncate generation changes, or active quota fences (`PRRT_kwDOWc4Yj87KjypR`).
    pub fn ack_committed_write_barrier(
        &self,
        ino: InodeId,
        committed_attr: &InodeAttr,
        observed_truncate_seq: u32,
    ) {
        let mut map = self.inodes.lock();
        let fences = self.quota_fences.lock();
        if let Some(st) = map.get_mut(&ino)
            && st.attr.truncate_seq == committed_attr.truncate_seq
        {
            st.attr.size = st.attr.size.max(committed_attr.size);
            if committed_attr.size >= st.persisted_size
                && committed_attr.truncate_seq == observed_truncate_seq
                && !fences.fenced.contains(&ino)
            {
                st.dirty_size_reported = true;
            }
        }
    }

    pub fn mark_reopened_growth_unverified(&self, ino: InodeId) {
        self.quota_fences
            .lock()
            .reopened_growth_unverified
            .insert(ino);
    }

    pub fn is_reopened_growth_unverified(&self, ino: InodeId) -> bool {
        self.quota_fences
            .lock()
            .reopened_growth_unverified
            .contains(&ino)
    }

    pub fn clear_reopened_growth_unverified(&self, ino: InodeId) {
        self.quota_fences
            .lock()
            .reopened_growth_unverified
            .remove(&ino);
    }

    pub fn set_paid_byte_limit(&self, ino: InodeId, limit: Option<u64>) {
        let mut fences = self.quota_fences.lock();
        if let Some(lim) = limit {
            fences.paid_byte_limits.insert(ino, lim);
            fences.write_caps.retain(|cid, cap| {
                cid.inode_id != ino || (!cap.is_unlimited() && cap.paid_byte_limit <= lim)
            });
        } else {
            fences.paid_byte_limits.remove(&ino);
        }
    }

    pub fn set_write_cap(&self, cap: WriteCapToken) {
        if !cap.is_redirect_hydrate() && cap.chain_id != ChainId(0) {
            self.quota_fences
                .lock()
                .write_caps
                .insert(ChunkId::new(cap.inode_id, cap.chunk_index), cap);
        }
    }

    pub fn invalidate_write_cap(&self, ino: InodeId) {
        self.quota_fences
            .lock()
            .write_caps
            .retain(|cid, _| cid.inode_id != ino);
    }

    pub fn invalidate_chunk_write_cap(&self, chunk_id: ChunkId) {
        self.quota_fences.lock().write_caps.remove(&chunk_id);
    }

    pub fn valid_write_cap_for(
        &self,
        chunk_id: ChunkId,
        expected_chain: Option<ChainId>,
        truncate_seq: u32,
        write_end: u64,
    ) -> Option<WriteCapToken> {
        let now_ms = current_wall_ms();
        let fences = self.quota_fences.lock();
        let cap = *fences.write_caps.get(&chunk_id)?;
        let margin = if cap.is_unlimited() {
            UNLIMITED_WRITE_CAP_REFRESH_MARGIN_MS
        } else {
            FINITE_WRITE_CAP_REFRESH_MARGIN_MS
        };
        cap.covers(
            chunk_id,
            expected_chain,
            truncate_seq,
            write_end,
            now_ms,
            margin,
        )
        .then_some(cap)
    }

    pub fn mark_legacy_no_write_cap_shard(&self, shard: HomeShardId) {
        self.quota_fences
            .lock()
            .legacy_no_write_cap_shards
            .insert(shard);
    }

    pub fn clear_legacy_no_write_cap_shard(&self, shard: HomeShardId) {
        self.quota_fences
            .lock()
            .legacy_no_write_cap_shards
            .remove(&shard);
    }

    pub fn is_legacy_no_write_cap_shard(&self, shard: HomeShardId) -> bool {
        self.quota_fences
            .lock()
            .legacy_no_write_cap_shards
            .contains(&shard)
    }

    pub fn paid_byte_limit(&self, ino: InodeId) -> Option<u64> {
        self.quota_fences.lock().paid_byte_limits.get(&ino).copied()
    }

    pub fn exceeds_paid_byte_limit(&self, ino: InodeId, write_end: u64) -> bool {
        self.quota_fences
            .lock()
            .paid_byte_limits
            .get(&ino)
            .is_some_and(|&lim| write_end > lim)
    }

    /// Sends one `SessionHeartbeat` round concurrently across every active shard (plus any shard
    /// with dirty sizes or pending closes), keeping each shard's anchor and dirty-size ACK state
    /// isolated so a partitioned shard never stalls lease renewal for healthy shards (`R1 P0-10`).
    pub async fn send_heartbeat_once(self: &Arc<Self>) -> Result<()> {
        let mut target_shards: HashSet<HomeShardId> = self.active_shards.lock().clone();
        {
            let map = self.inodes.lock();
            for (&ino, st) in map.iter() {
                if !st.dirty_size_reported {
                    target_shards.insert(ino.home_shard());
                }
            }
        }
        {
            let q = self.pending_closes.lock();
            for &(sh, _, _) in q.keys() {
                target_shards.insert(sh);
            }
        }
        if target_shards.is_empty() {
            target_shards.insert(HomeShardId(0));
        }
        if target_shards.len() == 1 {
            let shard = target_shards.into_iter().next().unwrap();
            self.send_heartbeat_to_shard(shard).await?;
            self.spawn_pending_close_reconciler(shard);
            return Ok(());
        }
        let mut join_set = tokio::task::JoinSet::new();
        for shard in target_shards {
            let me = Arc::clone(self);
            join_set.spawn(async move {
                match tokio::time::timeout(
                    Duration::from_millis(800),
                    me.send_heartbeat_to_shard(shard),
                )
                .await
                {
                    Ok(Ok(())) => {
                        me.spawn_pending_close_reconciler(shard);
                        Ok(())
                    }
                    Ok(Err(err)) => Err(err),
                    Err(_) => Err(ZulufsError::TransportClosed(format!(
                        "SessionHeartbeat to shard {} timed out",
                        shard.0
                    ))),
                }
            });
        }
        let mut first_err: Option<ZulufsError> = None;
        while let Some(joined) = join_set.join_next().await {
            match joined {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
                Err(join_err) => {
                    if first_err.is_none() {
                        first_err = Some(ZulufsError::Io(std::io::Error::other(format!(
                            "SessionHeartbeat task join error: {join_err}"
                        ))));
                    }
                }
            }
        }
        if let Some(err) = first_err {
            return Err(err);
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
        let ino = st.attr.inode_id;
        let new_writers = st.writer_handles;
        let new_seq = st.attr.truncate_seq;
        let new_qroot = st.attr.quota_root_ino;
        let new_size = st.attr.size;
        let mut map = self.inodes.lock();
        let prev = map.insert(ino, st);
        let prev_writers = prev.as_ref().map_or(0, |p| p.writer_handles);
        let prev_seq = prev.as_ref().map(|p| p.attr.truncate_seq);
        if (prev_writers == 0 && new_writers > 0) || prev_seq != Some(new_seq) {
            let mut fences = self.quota_fences.lock();
            if prev_writers == 0 && new_writers > 0 {
                fences.next_gen = fences.next_gen.wrapping_add(1).max(1);
                let g = fences.next_gen;
                fences.open_gen.insert(ino, g);
            }
            fences.fenced.remove(&ino);
            if prev_seq != Some(new_seq) {
                fences.reopened_growth_unverified.remove(&ino);
                fences.write_caps.retain(|cid, _| cid.inode_id != ino);
                if new_qroot.is_some() {
                    fences.paid_byte_limits.insert(ino, new_size);
                } else {
                    fences.paid_byte_limits.remove(&ino);
                }
            }
        }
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
        let st = map.get_mut(&ino)?;
        let prev_writers = st.writer_handles;
        let prev_seq = st.attr.truncate_seq;
        let out = f(st);
        let new_writers = st.writer_handles;
        let new_seq = st.attr.truncate_seq;
        let new_qroot = st.attr.quota_root_ino;
        let new_size = st.attr.size;
        if (prev_writers == 0 && new_writers > 0) || new_seq != prev_seq {
            let mut fences = self.quota_fences.lock();
            if prev_writers == 0 && new_writers > 0 {
                fences.next_gen = fences.next_gen.wrapping_add(1).max(1);
                let g = fences.next_gen;
                fences.open_gen.insert(ino, g);
            }
            fences.fenced.remove(&ino);
            if new_seq != prev_seq {
                fences.reopened_growth_unverified.remove(&ino);
                fences.write_caps.retain(|cid, _| cid.inode_id != ino);
                if new_qroot.is_some() {
                    fences.paid_byte_limits.insert(ino, new_size);
                } else {
                    fences.paid_byte_limits.remove(&ino);
                }
            }
        }
        Some(out)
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
        let (should_remove, clear_fence) = if let Some(st) = map.get_mut(&ino) {
            st.open_handles = st.open_handles.saturating_sub(1);
            if is_writer {
                st.writer_handles = st.writer_handles.saturating_sub(1);
            }
            (st.open_handles == 0, st.writer_handles == 0)
        } else {
            (false, true)
        };
        if clear_fence {
            let mut fences = self.quota_fences.lock();
            fences.fenced.remove(&ino);
            fences.reopened_growth_unverified.remove(&ino);
            fences.paid_byte_limits.remove(&ino);
            fences.write_caps.retain(|cid, _| cid.inode_id != ino);
            fences.next_gen = fences.next_gen.wrapping_add(1).max(1);
            if should_remove {
                fences.open_gen.remove(&ino);
            } else {
                let g = fences.next_gen;
                fences.open_gen.insert(ino, g);
            }
        }
        if should_remove {
            map.remove(&ino);
            let mut locks = self.inode_io_locks.lock();
            if locks.get(&ino).is_some_and(|l| Arc::strong_count(l) == 1) {
                locks.remove(&ino);
            }
        }
    }

    pub fn remove_inode_state(&self, ino: InodeId) {
        let mut map = self.inodes.lock();
        let mut fences = self.quota_fences.lock();
        map.remove(&ino);
        fences.fenced.remove(&ino);
        fences.reopened_growth_unverified.remove(&ino);
        fences.paid_byte_limits.remove(&ino);
        fences.write_caps.retain(|cid, _| cid.inode_id != ino);
        fences.open_gen.remove(&ino);
        drop(fences);
        drop(map);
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
                    let req: FlushWriteBufferReq = zulufs_common::decode_compact(&payload)?;
                    let (flushed_size, observed_truncate_seq) = cb(req.inode_id, false).await?;
                    let resp = FlushWriteBufferResp {
                        inode_id: req.inode_id,
                        flushed_size,
                        observed_truncate_seq,
                    };
                    zulufs_common::encode_compact_bytes(&resp)
                }
                RpcOpCode::ClientRevokeWriteBuffer => {
                    let req: RevokeWriteBufferReq = zulufs_common::decode_compact(&payload)?;
                    let (flushed_size, observed_truncate_seq) = cb(req.inode_id, true).await?;
                    let resp = RevokeWriteBufferResp {
                        inode_id: req.inode_id,
                        flushed_size,
                        observed_truncate_seq,
                    };
                    zulufs_common::encode_compact_bytes(&resp)
                }
                other => Err(ZulufsError::InvalidArgument(format!(
                    "unexpected callback op {other:?}"
                ))),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zulufs_transport::{DualModeTransport, EndpointAddr};

    struct SlowCloseServer {
        started: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    impl RpcHandler for SlowCloseServer {
        fn handle_rpc(
            &self,
            _ctx: RpcContext,
            _payload: Bytes,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
            Box::pin(async move {
                self.started.notify_one();
                self.release.notified().await;
                zulufs_common::encode_compact_bytes(&())
            })
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pending_close_snapshot_retain_and_overflow_gate_handoff() {
        let srv_tcp = TcpTransport::new();
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let srv = Arc::new(SlowCloseServer {
            started: Arc::clone(&started),
            release: Arc::clone(&release),
        });
        let ep: EndpointAddr = srv_tcp
            .bind_and_serve("127.0.0.1:0", srv, None)
            .await
            .unwrap();

        let client_transport = DualModeTransport::tcp_only(
            TcpTransport::new(),
            zulufs_transport::DualModeConfig::default(),
        );
        let router = RouterCache::new(client_transport, vec![ep]);
        let (shutdown_tx, _rx) = tokio::sync::watch::channel(false);
        let agent = Arc::new(SessionAgent {
            session_id: 42,
            callback_tcp: TcpTransport::new(),
            callback_endpoint: Mutex::new(EndpointAddr::from("127.0.0.1:0")),
            router,
            lease: Mutex::new(LeaseClock {
                origin: Instant::now(),
                shard_anchors: HashMap::new(),
            }),
            inodes: Mutex::new(HashMap::new()),
            pending_closes: Mutex::new(BTreeMap::new()),
            pending_close_cursors: Mutex::new(HashMap::new()),
            pending_close_high_water: 64,
            reconciling_shards: Mutex::new(HashSet::new()),
            shard_reconcile_locks: Mutex::new(HashMap::new()),
            pending_revocations: Mutex::new(HashSet::new()),
            quota_fences: Mutex::new(QuotaFenceState::default()),
            inode_io_locks: Mutex::new(HashMap::new()),
            flush_cb: Mutex::new(None),
            heartbeat_seq: AtomicU64::new(1),
            next_handle_id: AtomicU64::new(1),
            callback_registered_shards: Mutex::new(HashSet::new()),
            active_shards: Mutex::new(HashSet::new()),
            paused: AtomicBool::new(false),
            bg_heartbeat_lock: tokio::sync::Mutex::new(()),
            shutdown_tx,
        });

        let ino = InodeId::new(HomeShardId(0), 100).unwrap();
        let key7 = (HomeShardId(0), ino, 7);
        agent.enqueue_pending_close(
            CloseFileReq {
                inode_id: ino,
                session_id: 42,
                handle_id: 7,
                write: true,
                final_size: Some(128),
                observed_truncate_seq: 1,
            },
            false,
        );

        let bg = Arc::clone(&agent);
        let task =
            tokio::spawn(
                async move { bg.reconcile_pending_closes_for_shard(HomeShardId(0)).await },
            );
        started.notified().await;

        // Mutate the queued entry while the older close RPC is in flight (`pending_trim: false -> true`).
        agent.enqueue_pending_close(
            CloseFileReq {
                inode_id: ino,
                session_id: 42,
                handle_id: 7,
                write: true,
                final_size: None,
                observed_truncate_seq: 2,
            },
            true,
        );
        release.notify_one();
        let removed = task.await.unwrap();
        assert_eq!(
            removed, 0,
            "snapshot-matched retain must not drop updated close entry"
        );
        assert_eq!(agent.pending_close_count(), 1);
        {
            let q = agent.pending_closes.lock();
            let entry = q.get(&key7).expect("updated entry must remain queued");
            assert!(entry.pending_trim);
            assert_eq!(entry.req.observed_truncate_seq, 2);
            assert_eq!(entry.req.final_size, None);
        }

        // Verify queue overflow retains ALL obligations (never drops), applies open backpressure
        // and blocks handoff while unreachable, then drains completely once the server responds.
        let gate_open = Arc::new(AtomicBool::new(false));
        struct GatedCloseServer {
            gate_open: Arc<AtomicBool>,
        }
        impl RpcHandler for GatedCloseServer {
            fn handle_rpc(
                &self,
                _ctx: RpcContext,
                _payload: Bytes,
            ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
                Box::pin(async move {
                    if !self.gate_open.load(Ordering::Acquire) {
                        return Err(ZulufsError::TransportClosed("temporarily down".into()));
                    }
                    zulufs_common::encode_compact_bytes(&())
                })
            }
        }
        let gated_tcp = TcpTransport::new();
        let gated_ep = gated_tcp
            .bind_and_serve(
                "127.0.0.1:0",
                Arc::new(GatedCloseServer {
                    gate_open: Arc::clone(&gate_open),
                }),
                None,
            )
            .await
            .unwrap();
        let gated_router = RouterCache::new(
            DualModeTransport::tcp_only(
                TcpTransport::new(),
                zulufs_transport::DualModeConfig::default(),
            ),
            vec![gated_ep],
        );
        let (sd2, _rx2) = tokio::sync::watch::channel(false);
        let gated_agent = Arc::new(SessionAgent {
            session_id: 43,
            callback_tcp: TcpTransport::new(),
            callback_endpoint: Mutex::new(EndpointAddr::from("127.0.0.1:0")),
            router: gated_router,
            lease: Mutex::new(LeaseClock {
                origin: Instant::now(),
                shard_anchors: HashMap::new(),
            }),
            inodes: Mutex::new(HashMap::new()),
            pending_closes: Mutex::new(BTreeMap::new()),
            pending_close_cursors: Mutex::new(HashMap::new()),
            pending_close_high_water: 64,
            reconciling_shards: Mutex::new(HashSet::new()),
            shard_reconcile_locks: Mutex::new(HashMap::new()),
            pending_revocations: Mutex::new(HashSet::new()),
            quota_fences: Mutex::new(QuotaFenceState::default()),
            inode_io_locks: Mutex::new(HashMap::new()),
            flush_cb: Mutex::new(None),
            heartbeat_seq: AtomicU64::new(1),
            next_handle_id: AtomicU64::new(1),
            callback_registered_shards: Mutex::new(HashSet::new()),
            active_shards: Mutex::new(HashSet::new()),
            paused: AtomicBool::new(false),
            bg_heartbeat_lock: tokio::sync::Mutex::new(()),
            shutdown_tx: sd2,
        });

        for i in 0..64u64 {
            gated_agent.enqueue_pending_close(
                CloseFileReq {
                    inode_id: ino,
                    session_id: 43,
                    handle_id: 1_000 + i,
                    write: false,
                    final_size: None,
                    observed_truncate_seq: 0,
                },
                false,
            );
        }
        // Entry #65 exceeds `pending_close_high_water` (64): must be retained, never dropped!
        gated_agent
            .enqueue_pending_close_async(
                CloseFileReq {
                    inode_id: ino,
                    session_id: 43,
                    handle_id: 999_999,
                    write: false,
                    final_size: None,
                    observed_truncate_seq: 0,
                },
                false,
            )
            .await;
        assert_eq!(gated_agent.pending_close_count(), 65);
        assert!(
            matches!(
                gated_agent
                    .check_pending_close_backpressure(HomeShardId(0))
                    .await,
                Err(ZulufsError::Busy(_))
            ),
            "saturated unreachable pending close queue must apply Busy backpressure to new opens"
        );
        let err = gated_agent
            .drain_pending_closes(Duration::from_millis(50))
            .await
            .expect_err("saturated unreconciled queue must block graceful handoff");
        assert!(matches!(err, ZulufsError::Busy(_)));

        // Once the server recovers, all 65 entries (including #65!) drain cleanly and
        // both backpressure and graceful handoff unblock.
        gate_open.store(true, Ordering::Release);
        gated_agent
            .drain_pending_closes(Duration::from_secs(5))
            .await
            .expect("all 65 retained pending closes must reconcile cleanly once server recovers");
        assert_eq!(gated_agent.pending_close_count(), 0);
        gated_agent
            .check_pending_close_backpressure(HomeShardId(0))
            .await
            .expect("backpressure must clear after draining");

        gated_tcp.shutdown();
        srv_tcp.shutdown();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cycle12_saturated_concurrent_enqueue_does_not_serialize_and_edquot_upgrades_pending_trim()
     {
        let stall = Arc::new(AtomicBool::new(true));
        let quota_err = Arc::new(AtomicBool::new(false));
        let accept_pending_trim = Arc::new(AtomicBool::new(false));

        struct CloseModeServer {
            stall: Arc<AtomicBool>,
            quota_err: Arc<AtomicBool>,
            accept_pending_trim: Arc<AtomicBool>,
        }
        impl RpcHandler for CloseModeServer {
            fn handle_rpc(
                &self,
                ctx: RpcContext,
                payload: Bytes,
            ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
                let stall = self.stall.load(Ordering::Acquire);
                let quota_err = self.quota_err.load(Ordering::Acquire);
                let accept_pt = self.accept_pending_trim.load(Ordering::Acquire);
                Box::pin(async move {
                    if stall {
                        tokio::time::sleep(Duration::from_millis(2_300)).await;
                        return Err(ZulufsError::TransportClosed("stalled".into()));
                    }
                    if ctx.header.op_code == RpcOpCode::NsCloseFile as u16 && quota_err {
                        let req: CloseFileReq = zulufs_common::decode_compact(&payload)?;
                        if req.final_size.is_some() {
                            return Err(ZulufsError::QuotaExceeded("quota full".into()));
                        }
                    }
                    if ctx.header.op_code == RpcOpCode::NsCloseFilePendingTrim as u16 {
                        let req: CloseFileReq = zulufs_common::decode_compact(&payload)?;
                        assert_eq!(
                            req.final_size, None,
                            "NsCloseFilePendingTrim fallback must clear final_size"
                        );
                        if !accept_pt {
                            return Err(ZulufsError::TransportClosed("retry later".into()));
                        }
                        return zulufs_common::encode_compact_bytes(&());
                    }
                    zulufs_common::encode_compact_bytes(&())
                })
            }
        }

        let srv_tcp = TcpTransport::new();
        let srv_ep = srv_tcp
            .bind_and_serve(
                "127.0.0.1:0",
                Arc::new(CloseModeServer {
                    stall: Arc::clone(&stall),
                    quota_err: Arc::clone(&quota_err),
                    accept_pending_trim: Arc::clone(&accept_pending_trim),
                }),
                None,
            )
            .await
            .unwrap();
        let router = RouterCache::new(
            DualModeTransport::tcp_only(
                TcpTransport::new(),
                zulufs_transport::DualModeConfig::default(),
            ),
            vec![srv_ep],
        );
        let (sd, _rx) = tokio::sync::watch::channel(false);
        let agent = Arc::new(SessionAgent {
            session_id: 99,
            callback_tcp: TcpTransport::new(),
            callback_endpoint: Mutex::new(EndpointAddr::from("127.0.0.1:0")),
            router,
            lease: Mutex::new(LeaseClock {
                origin: Instant::now(),
                shard_anchors: HashMap::new(),
            }),
            inodes: Mutex::new(HashMap::new()),
            pending_closes: Mutex::new(BTreeMap::new()),
            pending_close_cursors: Mutex::new(HashMap::new()),
            pending_close_high_water: 4,
            reconciling_shards: Mutex::new(HashSet::new()),
            shard_reconcile_locks: Mutex::new(HashMap::new()),
            pending_revocations: Mutex::new(HashSet::new()),
            quota_fences: Mutex::new(QuotaFenceState::default()),
            inode_io_locks: Mutex::new(HashMap::new()),
            flush_cb: Mutex::new(None),
            heartbeat_seq: AtomicU64::new(1),
            next_handle_id: AtomicU64::new(1),
            callback_registered_shards: Mutex::new(HashSet::new()),
            active_shards: Mutex::new(HashSet::new()),
            paused: AtomicBool::new(false),
            bg_heartbeat_lock: tokio::sync::Mutex::new(()),
            shutdown_tx: sd,
        });
        let ino = InodeId::new(HomeShardId(0), 77).unwrap();
        for i in 0..4u64 {
            agent.enqueue_pending_close(
                CloseFileReq {
                    inode_id: ino,
                    session_id: 99,
                    handle_id: i,
                    write: false,
                    final_size: None,
                    observed_truncate_seq: 0,
                },
                false,
            );
        }

        // Part A: 8 concurrent enqueues while saturated against a stalled shard must NOT serialize
        // behind 8 * 2s timeouts, and must retain all 12 close obligations.
        let started = Instant::now();
        let mut joins = Vec::new();
        for i in 10..18u64 {
            let a = Arc::clone(&agent);
            joins.push(tokio::spawn(async move {
                a.enqueue_pending_close_async(
                    CloseFileReq {
                        inode_id: ino,
                        session_id: 99,
                        handle_id: i,
                        write: false,
                        final_size: None,
                        observed_truncate_seq: 0,
                    },
                    false,
                )
                .await;
            }));
        }
        for j in joins {
            j.await.unwrap();
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_millis(5_000),
            "concurrent saturated enqueues must not serialize behind N * 2s RPC timeouts (elapsed={elapsed:?})"
        );
        assert_eq!(agent.pending_close_count(), 12);

        // Part B: NsCloseFile QuotaExceeded triggers NsCloseFilePendingTrim fallback; transient
        // failure upgrades the entry in-place instead of dropping it, and recovery drains it.
        stall.store(false, Ordering::Release);
        quota_err.store(true, Ordering::Release);
        agent.pending_closes.lock().clear();
        let key = (HomeShardId(0), ino, 42);
        agent.enqueue_pending_close(
            CloseFileReq {
                inode_id: ino,
                session_id: 99,
                handle_id: 42,
                write: true,
                final_size: Some(4096),
                observed_truncate_seq: 3,
            },
            false,
        );
        let removed = agent
            .reconcile_pending_closes_for_shard(HomeShardId(0))
            .await;
        assert_eq!(removed, 0);
        {
            let q = agent.pending_closes.lock();
            let entry = q
                .get(&key)
                .expect("EDQUOT close with failed pending-trim fallback must remain queued");
            assert!(entry.pending_trim);
            assert_eq!(entry.req.final_size, None);
        }

        accept_pending_trim.store(true, Ordering::Release);
        let removed2 = agent
            .reconcile_pending_closes_for_shard(HomeShardId(0))
            .await;
        assert_eq!(removed2, 1);
        assert_eq!(agent.pending_close_count(), 0);

        srv_tcp.shutdown();
    }

    #[tokio::test]
    async fn cycle38_pending_close_reconciliation_advances_past_blocked_handle() {
        use std::sync::atomic::AtomicBool;
        use zulufs_common::ZulufsError;
        use zulufs_transport::{DualModeConfig, DualModeTransport};

        struct SelectiveFailCloseHandler {
            blocked_handle: u64,
            stall_blocked: Arc<AtomicBool>,
        }
        impl RpcHandler for SelectiveFailCloseHandler {
            fn handle_rpc(
                &self,
                ctx: RpcContext,
                payload: Bytes,
            ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
                let blocked_handle = self.blocked_handle;
                let stall_blocked = Arc::clone(&self.stall_blocked);
                Box::pin(async move {
                    if ctx.header.op_code != RpcOpCode::NsCloseFile as u16 {
                        return Err(ZulufsError::UnsupportedOperation("unexpected op".into()));
                    }
                    let req: CloseFileReq = zulufs_common::decode_compact(&payload)?;
                    if req.handle_id == blocked_handle {
                        if stall_blocked.load(Ordering::Acquire) {
                            tokio::time::sleep(Duration::from_secs(10)).await;
                        }
                        return Err(ZulufsError::Busy("target unavailable".into()));
                    }
                    zulufs_common::encode_compact_bytes(&())
                })
            }
        }

        let stall_blocked = Arc::new(AtomicBool::new(false));
        let srv_tcp = TcpTransport::new();
        let ep = srv_tcp
            .bind_and_serve(
                "127.0.0.1:0",
                Arc::new(SelectiveFailCloseHandler {
                    blocked_handle: 1,
                    stall_blocked: Arc::clone(&stall_blocked),
                }),
                None,
            )
            .await
            .unwrap();

        let transport = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
        let router = RouterCache::new(transport, vec![ep.clone()]);

        let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
        let agent = Arc::new(SessionAgent {
            session_id: 3801,
            callback_tcp: TcpTransport::new(),
            callback_endpoint: Mutex::new(EndpointAddr::from("127.0.0.1:0")),
            router,
            lease: Mutex::new(LeaseClock {
                origin: Instant::now(),
                shard_anchors: HashMap::new(),
            }),
            inodes: Mutex::new(HashMap::new()),
            pending_closes: Mutex::new(BTreeMap::new()),
            pending_close_cursors: Mutex::new(HashMap::new()),
            pending_close_high_water: 64,
            reconciling_shards: Mutex::new(HashSet::new()),
            shard_reconcile_locks: Mutex::new(HashMap::new()),
            pending_revocations: Mutex::new(HashSet::new()),
            quota_fences: Mutex::new(QuotaFenceState::default()),
            inode_io_locks: Mutex::new(HashMap::new()),
            flush_cb: Mutex::new(None),
            heartbeat_seq: AtomicU64::new(1),
            next_handle_id: AtomicU64::new(1),
            callback_registered_shards: Mutex::new(HashSet::new()),
            active_shards: Mutex::new(HashSet::from([HomeShardId(0)])),
            paused: AtomicBool::new(false),
            shutdown_tx,
            bg_heartbeat_lock: tokio::sync::Mutex::new(()),
        });

        let ino1 = InodeId::new(HomeShardId(0), 10).unwrap();
        let ino2 = InodeId::new(HomeShardId(0), 11).unwrap();
        let ino3 = InodeId::new(HomeShardId(0), 12).unwrap();

        // Case 1: Lowest-key handle fails transiently -> later handles still reconcile in the same pass.
        for (ino, hid, write) in [(ino1, 1, true), (ino2, 2, false), (ino3, 3, false)] {
            agent.enqueue_pending_close(
                CloseFileReq {
                    inode_id: ino,
                    session_id: 3801,
                    handle_id: hid,
                    write,
                    final_size: None,
                    observed_truncate_seq: 0,
                },
                false,
            );
        }
        let reconciled = agent
            .reconcile_pending_closes_for_shard(HomeShardId(0))
            .await;
        assert_eq!(reconciled, 2);
        assert_eq!(agent.pending_close_count(), 1);
        assert!(
            agent
                .pending_closes
                .lock()
                .contains_key(&(HomeShardId(0), ino1, 1))
        );

        // Case 2: Lowest-key handle stalls past PENDING_CLOSE_RPC_TIMEOUT -> cursor advances past it
        // so the next bounded pass reconciles handle 4 instead of repeatedly timing out on handle 1.
        agent.pending_close_cursors.lock().clear();
        stall_blocked.store(true, Ordering::Release);
        agent.enqueue_pending_close(
            CloseFileReq {
                inode_id: ino2,
                session_id: 3801,
                handle_id: 4,
                write: false,
                final_size: None,
                observed_truncate_seq: 0,
            },
            false,
        );
        let pass1 = agent
            .reconcile_pending_closes_for_shard(HomeShardId(0))
            .await;
        assert_eq!(pass1, 0);
        let pass2 = agent
            .reconcile_pending_closes_for_shard(HomeShardId(0))
            .await;
        assert_eq!(pass2, 1);
        assert_eq!(agent.pending_close_count(), 1);
        assert!(
            agent
                .pending_closes
                .lock()
                .contains_key(&(HomeShardId(0), ino1, 1))
        );

        srv_tcp.shutdown();
    }
}
