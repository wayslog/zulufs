//! Production [`RdmaTransport`] (`RmaBackend`) with out-of-band `RdmaExchangeQp` handshake and
//! Dual Protection Domain [`RdmaDualPdServer`] (`ServerRmaResponder`) separating
//! `Client-Facing PD` (`IBV_ACCESS_LOCAL_WRITE` only) from `Peer-Cluster PD`
//! (`IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_WRITE`, `ADR-0015`).

#[cfg(all(target_os = "linux", feature = "rdma"))]
mod linux_impl {
    use std::any::Any;
    use std::collections::HashMap;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{Arc, Weak};
    use std::thread::JoinHandle;
    use std::time::Duration;

    use bytes::Bytes;
    use parking_lot::Mutex;
    use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
    use zulufs_common::{
        ChainEpoch, ChunkVersion, RdmaExchangeQpReq, RdmaExchangeQpResp, RdmaProtectionDomain,
        Result, RmaWindowDesc, RpcOpCode, SUBBLOCK_SIZE_BYTES, TargetId, WireFrameHeader,
        ZulufsError,
    };
    use zulufs_io::{
        AdaptiveHybridPoller, AlignedBufferPool, BufClass, FixedBufMut, HopChannel, PollerConfig,
    };

    use crate::rdma::RdmaMrRole;
    use crate::rdma::context::{RdmaContext, RegisteredExternalMr};
    use crate::rdma::one_sided::{
        poll_cq_with_hybrid_poller, post_rdma_read_with_lkey, post_rdma_write_with_lkey,
    };
    use crate::rdma::qp_pool::{RcQueuePair, RdmaQpPool};
    use crate::tcp::TcpTransport;
    use crate::traits::{
        EndpointAddr, ExternalDmaRegion, ExternalRmaSlice, QpDrainFenceToken, RmaBackend,
        RmaBufferOwner, RmaWriteSource, ServerRmaResponder,
    };

    /// Fast bounded timeout for out-of-band `RdmaExchangeQp` handshakes (`P1-6`).
    const DEFAULT_RDMA_HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(150);

    enum PendingWrTx {
        Write(oneshot::Sender<Result<()>>),
        ReadPinned(oneshot::Sender<Result<FixedBufMut>>),
        ReadBytes {
            len: usize,
            tx: oneshot::Sender<Result<Bytes>>,
        },
    }

    enum PendingWrBuf {
        Write(RmaWriteSource),
        Read(FixedBufMut),
    }

    struct PendingWr {
        qpn: u32,
        qp: Weak<RcQueuePair>,
        tx: Option<PendingWrTx>,
        buf: PendingWrBuf,
        _sq_permit: OwnedSemaphorePermit,
        _cq_permit: OwnedSemaphorePermit,
    }

    impl PendingWr {
        fn complete(self, res: Result<()>) {
            let Some(tx) = self.tx else {
                // Waiter was already failed early after a timed-out QP drain (`P0-6`); now that
                // the late hardware CQE arrived, dropping `self.buf` and permits is safe.
                return;
            };
            match (tx, self.buf) {
                (PendingWrTx::Write(tx), PendingWrBuf::Write(keep_alive)) => {
                    drop(keep_alive);
                    let _ = tx.send(res);
                }
                (PendingWrTx::ReadPinned(tx), PendingWrBuf::Read(dst)) => {
                    let _ = tx.send(res.map(|()| dst));
                }
                (PendingWrTx::ReadBytes { len, tx }, PendingWrBuf::Read(dst)) => {
                    let _ = tx.send(res.map(|()| Bytes::copy_from_slice(&dst[..len])));
                }
                _ => unreachable!("PendingWrTx variant always matches PendingWrBuf variant"),
            }
        }

        fn fail_waiter_only(&mut self, reason: &str) {
            let Some(tx) = self.tx.take() else {
                return;
            };
            let err = ZulufsError::TransportClosed(reason.to_owned());
            match tx {
                PendingWrTx::Write(tx) => {
                    let _ = tx.send(Err(err));
                }
                PendingWrTx::ReadPinned(tx) => {
                    let _ = tx.send(Err(err));
                }
                PendingWrTx::ReadBytes { tx, .. } => {
                    let _ = tx.send(Err(err));
                }
            }
        }
    }

    /// Background CQ poller thread dispatching one-sided RDMA completions to async Tokio waiters
    /// while pinning every in-flight local DMA buffer until its hardware CQE or QP flush arrives.
    struct RdmaCqDispatcher {
        ctx: Arc<RdmaContext>,
        pending: Arc<Mutex<HashMap<u64, PendingWr>>>,
        /// Retains `Arc<RcQueuePair>` instances whose `transition_err_drain_and_reset()` failed
        /// or timed out (`P0-6`), keeping both the QP and its pinned `PendingWr` buffers alive
        /// until late CQEs arrive or `RdmaCqDispatcher::drop` destroys the QP before freeing buffers.
        unfenced_qps: Arc<Mutex<Vec<Arc<RcQueuePair>>>>,
        cq_sem: Arc<Semaphore>,
        shutdown: Arc<AtomicBool>,
        next_wr_id: AtomicU64,
        poller_thread: Mutex<Option<JoinHandle<()>>>,
    }

    impl RdmaCqDispatcher {
        fn start(ctx: Arc<RdmaContext>, name: &'static str) -> Result<Arc<Self>> {
            let pending: Arc<Mutex<HashMap<u64, PendingWr>>> = Arc::new(Mutex::new(HashMap::new()));
            let unfenced_qps: Arc<Mutex<Vec<Arc<RcQueuePair>>>> = Arc::new(Mutex::new(Vec::new()));
            let cq_sem = Arc::new(Semaphore::new(ctx.cq_depth().max(1)));
            let shutdown = Arc::new(AtomicBool::new(false));

            let ctx_t = Arc::clone(&ctx);
            let pending_t = Arc::clone(&pending);
            let unfenced_t = Arc::clone(&unfenced_qps);
            let shutdown_t = Arc::clone(&shutdown);
            let thread = std::thread::Builder::new()
                .name(name.to_owned())
                .spawn(move || {
                    let mut poller = AdaptiveHybridPoller::new(PollerConfig::default());
                    while !shutdown_t.load(Ordering::Acquire) {
                        match poll_cq_with_hybrid_poller(
                            &ctx_t,
                            &mut poller,
                            Some(Duration::from_millis(50)),
                        ) {
                            Ok(completions) => {
                                let mut any_completed = false;
                                for (wr_id, _qpn, res) in completions {
                                    let entry = pending_t.lock().remove(&wr_id);
                                    if let Some(wr) = entry {
                                        any_completed = true;
                                        if let Some(qp) = wr.qp.upgrade() {
                                            qp.record_completion();
                                            if res.is_err() {
                                                // Any non-SUCCESS CQE transitions an RC QP into
                                                // hardware `IBV_QPS_ERR`; evict it from RTS immediately.
                                                qp.mark_not_rts();
                                            }
                                        }
                                        wr.complete(res);
                                    }
                                }
                                if any_completed {
                                    let mut uq = unfenced_t.lock();
                                    if !uq.is_empty() {
                                        let p = pending_t.lock();
                                        uq.retain(|qp| {
                                            let qpn = qp.qpn();
                                            qp.in_flight_wrs() > 0
                                                || p.values().any(|wr| wr.qpn == qpn)
                                        });
                                    }
                                }
                            }
                            Err(err) => {
                                tracing::warn!(error = %err, "RDMA CQ poller error");
                                std::thread::sleep(Duration::from_millis(5));
                            }
                        }
                    }
                })
                .map_err(|e| {
                    ZulufsError::RdmaUnavailable(format!(
                        "failed to spawn RDMA CQ poller thread '{name}': {e}"
                    ))
                })?;

            Ok(Arc::new(Self {
                ctx,
                pending,
                unfenced_qps,
                cq_sem,
                shutdown,
                next_wr_id: AtomicU64::new(1),
                poller_thread: Mutex::new(Some(thread)),
            }))
        }

        async fn acquire_permits(
            &self,
            qp: &RcQueuePair,
        ) -> Result<(OwnedSemaphorePermit, OwnedSemaphorePermit)> {
            // Acquire per-QP Send Queue permit BEFORE shared CQ permit so a single stalled QP
            // never starves healthy sibling QPs sharing the CQ (`P1-8`).
            let sq_permit = Arc::clone(qp.send_sq_sem())
                .acquire_owned()
                .await
                .map_err(|_| ZulufsError::TransportClosed("RDMA QP send queue closed".into()))?;
            let cq_permit = Arc::clone(&self.cq_sem)
                .acquire_owned()
                .await
                .map_err(|_| ZulufsError::TransportClosed("RDMA CQ closed".into()))?;
            Ok((sq_permit, cq_permit))
        }

        fn alloc_wr_id(&self) -> u64 {
            loop {
                let id = self.next_wr_id.fetch_add(1, Ordering::Relaxed);
                if id != 0 {
                    return id;
                }
            }
        }

        fn insert_pending(&self, wr_id: u64, wr: PendingWr) {
            self.pending.lock().insert(wr_id, wr);
        }

        fn remove_pending(&self, wr_id: u64) -> Option<PendingWr> {
            self.pending.lock().remove(&wr_id)
        }

        /// Removes and completes all remaining `PendingWr` entries for `qpn`.
        ///
        /// MUST only be called AFTER `transition_err_drain_and_reset()` returned `Ok(_)` proving
        /// zero in-flight HCA DMA remains on `qpn`!
        fn fail_remaining_for_qp(&self, qpn: u32, reason: &str) {
            let drained: Vec<PendingWr> = {
                let mut map = self.pending.lock();
                let keys: Vec<u64> = map
                    .iter()
                    .filter_map(|(&id, wr)| (wr.qpn == qpn).then_some(id))
                    .collect();
                keys.into_iter().filter_map(|id| map.remove(&id)).collect()
            };
            for wr in drained {
                wr.complete(Err(ZulufsError::TransportClosed(reason.to_owned())));
            }
        }

        /// Completes and releases ONLY the `PendingWr` entries whose hardware CQEs were already
        /// drained by `transition_err_drain_and_reset_collecting()` so partial-drain timeouts never
        /// leak already-completed buffers or `cq_sem` permits (`P0-6`, `P1-8`).
        fn complete_drained_wr_ids(&self, wr_ids: &[u64], reason: &str) {
            if wr_ids.is_empty() {
                return;
            }
            let drained: Vec<PendingWr> = {
                let mut map = self.pending.lock();
                wr_ids.iter().filter_map(|id| map.remove(id)).collect()
            };
            for wr in drained {
                wr.complete(Err(ZulufsError::TransportClosed(reason.to_owned())));
            }
        }

        /// Unblocks all async `oneshot` waiters for `qpn` immediately while retaining `qp` AND
        /// every pinned `PendingWr` buffer (`DMA Read Lease` / `FixedBufMut`) until late CQEs
        /// arrive or `RdmaCqDispatcher::drop` destroys the unfenced QP (`P0-6`).
        fn fail_waiters_keep_buffers_for_qp(&self, qpn: u32, qp: Arc<RcQueuePair>, reason: &str) {
            // Acquire `unfenced_qps` BEFORE `pending` (matching the CQ poller thread's lock order)
            // so checking `has_remaining || qp.in_flight_wrs() > 0` and pushing `qp` is atomic!
            let mut uq = self.unfenced_qps.lock();
            let mut map = self.pending.lock();
            let mut has_remaining = false;
            for wr in map.values_mut() {
                if wr.qpn == qpn {
                    wr.fail_waiter_only(reason);
                    has_remaining = true;
                }
            }
            if has_remaining || qp.in_flight_wrs() > 0 {
                uq.push(qp);
            }
        }
    }

    impl Drop for RdmaCqDispatcher {
        fn drop(&mut self) {
            self.shutdown.store(true, Ordering::Release);
            self.ctx.wake_poller();
            if let Some(handle) = self.poller_thread.lock().take() {
                let _ = handle.join();
            }
            // P0-6: Destroy any remaining unfenced QPs (`ibv_destroy_qp`) STRICTLY BEFORE
            // dropping pinned `PendingWr` buffers so HCA DMA can never touch freed slabs!
            self.unfenced_qps.lock().clear();
            let remaining: Vec<PendingWr> = self.pending.lock().drain().map(|(_, v)| v).collect();
            for wr in remaining {
                wr.complete(Err(ZulufsError::TransportClosed(
                    "RDMA CQ dispatcher shutting down".into(),
                )));
            }
        }
    }

    /// Production Linux [`RmaBackend`] managing per-peer RC Queue Pairs negotiated over TCP
    /// `Control` (`RpcOpCode::RdmaExchangeQp`), hardware `ibv_mr` key resolution, per-session
    /// `/dev/shm` `ibv_reg_mr` registration, and hardware QP drain fencing (`ADR-0004`, `ADR-0015`).
    pub struct RdmaTransport {
        ctx: Arc<RdmaContext>,
        qp_pool: Arc<RdmaQpPool>,
        tcp: Arc<TcpTransport>,
        domain: RdmaProtectionDomain,
        sender_target_id: Option<TargetId>,
        rpc_timeout: Duration,
        connect_locks: Mutex<HashMap<EndpointAddr, Arc<tokio::sync::Mutex<()>>>>,
        /// Maps each peer's cached RTS QP to the `TcpTransport::ClientControlConn` epoch over
        /// which `RdmaExchangeQp` succeeded, forcing a fresh QP exchange on any TCP reconnect or
        /// target restart (`P0-2`).
        qp_conn_epochs: Mutex<HashMap<EndpointAddr, u64>>,
        next_qp_gen: AtomicU64,
        cluster_token: Mutex<Option<String>>,
    }

    impl RdmaTransport {
        /// Opens a fresh [`RdmaContext`] over `pool` for `role` (`Client` or `StoragePeer`).
        ///
        /// Returns `Err(ZulufsError::RdmaUnavailable(_))` cleanly if no RDMA HCA is present.
        pub fn open(
            pool: &AlignedBufferPool,
            role: RdmaMrRole,
            sender_target_id: Option<TargetId>,
            tcp: Arc<TcpTransport>,
            rpc_timeout: Duration,
        ) -> Result<Arc<Self>> {
            let domain = match role {
                RdmaMrRole::Client => RdmaProtectionDomain::ClientFacing,
                RdmaMrRole::StoragePeer => RdmaProtectionDomain::PeerCluster,
                RdmaMrRole::StorageServer => {
                    return Err(ZulufsError::InvalidArgument(
                        "StorageServer Client-Facing PD cannot act as an outbound RdmaTransport initiator"
                            .into(),
                    ));
                }
            };
            let ctx = RdmaContext::open(pool, role, 256)?;
            Ok(Self::from_context(
                ctx,
                domain,
                sender_target_id,
                tcp,
                rpc_timeout,
            ))
        }

        /// Wraps an already-opened [`RdmaContext`] (e.g., `RdmaDualPdServer::peer_cluster_ctx()`).
        pub fn from_context(
            ctx: Arc<RdmaContext>,
            domain: RdmaProtectionDomain,
            sender_target_id: Option<TargetId>,
            tcp: Arc<TcpTransport>,
            rpc_timeout: Duration,
        ) -> Arc<Self> {
            let qp_pool = Arc::new(RdmaQpPool::new(Arc::clone(&ctx)));
            let default_token = std::env::var("ZULUFS_RDMA_CLUSTER_TOKEN")
                .ok()
                .filter(|s| !s.is_empty());
            Arc::new(Self {
                ctx,
                qp_pool,
                tcp,
                domain,
                sender_target_id,
                rpc_timeout,
                connect_locks: Mutex::new(HashMap::new()),
                qp_conn_epochs: Mutex::new(HashMap::new()),
                next_qp_gen: AtomicU64::new(1),
                cluster_token: Mutex::new(default_token),
            })
        }

        #[inline]
        pub fn context(&self) -> &Arc<RdmaContext> {
            &self.ctx
        }

        #[inline]
        pub fn domain(&self) -> RdmaProtectionDomain {
            self.domain
        }

        fn handshake_timeout(&self) -> Duration {
            self.rpc_timeout.min(DEFAULT_RDMA_HANDSHAKE_TIMEOUT)
        }

        fn is_cached_qp_valid_for_control_conn(
            &self,
            peer: &EndpointAddr,
        ) -> Option<Arc<RcQueuePair>> {
            let qp = self.qp_pool.get(peer)?;
            if !qp.is_rts() {
                return None;
            }
            let live_epoch = self.tcp.control_conn_epoch(peer)?;
            let bound_epoch = self.qp_conn_epochs.lock().get(peer).copied()?;
            (live_epoch == bound_epoch).then_some(qp)
        }

        fn peer_connect_lock(&self, peer: &EndpointAddr) -> Arc<tokio::sync::Mutex<()>> {
            let mut locks = self.connect_locks.lock();
            Arc::clone(
                locks
                    .entry(peer.clone())
                    .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
            )
        }

        /// Ensures an RC Queue Pair to `peer` is established in `RTS` via out-of-band
        /// `RpcOpCode::RdmaExchangeQp` over the TCP `Control` lane, bound to the current TCP
        /// `Control` connection epoch (`P0-1`, `P0-2`, `P1-6`).
        pub async fn ensure_qp_connected(&self, peer: &EndpointAddr) -> Result<Arc<RcQueuePair>> {
            if let Some(qp) = self.is_cached_qp_valid_for_control_conn(peer) {
                return Ok(qp);
            }
            let lock = self.peer_connect_lock(peer);
            let _guard = lock.lock().await;
            if let Some(qp) = self.is_cached_qp_valid_for_control_conn(peer) {
                return Ok(qp);
            }

            // If a stale QP exists (e.g., TCP `Control` reconnected after target restart or QP
            // dropped out of RTS), drain & evict it before negotiating a fresh QP (`P0-2`).
            if self.qp_pool.get(peer).is_some() {
                self.qp_conn_epochs.lock().remove(peer);
                let pool_c = Arc::clone(&self.qp_pool);
                let peer_c = peer.clone();
                let _ = tokio::task::spawn_blocking(move || pool_c.drain_and_remove(&peer_c)).await;
            }

            // Allocate QP unpooled until `RdmaExchangeQp` + `connect_to_rts` succeed so a
            // timeout/cancellation during handshake never leaves an unconnected `RESET` QP
            // inside `self.qp_pool` (avoiding illegal `RESET -> ERR` on subsequent drain).
            let qp = self.qp_pool.create_unpooled_checked(peer)?;
            let qp_generation = self.next_qp_gen.fetch_add(1, Ordering::Relaxed);
            let req = RdmaExchangeQpReq {
                peer_instance_id: self.tcp.instance_id(),
                domain: self.domain,
                connect_info: qp.local_connect_info(),
                sender_target_id: self.sender_target_id,
                qp_generation,
                cluster_token: self.cluster_token.lock().clone(),
            };
            let payload = zulufs_common::encode_compact_bytes(&req)?;
            let hdr = WireFrameHeader::new(
                RpcOpCode::RdmaExchangeQp as u16,
                0,
                0,
                ChainEpoch(0),
                ChunkVersion::ZERO,
                0,
                0,
            );
            let (resp_bytes, conn_epoch) = match self
                .tcp
                .call_rpc_frame_with_epoch(peer, hdr, payload, self.handshake_timeout())
                .await
            {
                Ok(pair) => pair,
                // P0-1: NEVER mask `ADR-0015` Dual-PD `PermissionDenied` rejections!
                Err(e @ ZulufsError::PermissionDenied(_)) => return Err(e),
                // Map all other pre-RPC handshake failures (`InvalidArgument` from TCP-only peers,
                // `Codec`, `RdmaUnavailable`, `TransportClosed`, `Io`) to `RdmaUnavailable` so
                // `DualModeTransport` cleanly falls back to TCP.
                Err(other) => {
                    return Err(ZulufsError::RdmaUnavailable(format!(
                        "RdmaExchangeQp handshake failed for {peer}: {other}"
                    )));
                }
            };
            let resp: RdmaExchangeQpResp =
                zulufs_common::decode_compact(&resp_bytes).map_err(|e| {
                    ZulufsError::RdmaUnavailable(format!(
                        "RdmaExchangeQp response decode failed for {peer}: {e}"
                    ))
                })?;
            if resp.domain != self.domain {
                return Err(ZulufsError::PermissionDenied(format!(
                    "RdmaExchangeQp domain mismatch: requested {:?}, server bound {:?}",
                    self.domain, resp.domain
                )));
            }
            qp.connect_to_rts(&resp.connect_info)?;
            if let Err(err) = self.qp_pool.insert_connected(peer, Arc::clone(&qp)) {
                let _ = qp.transition_err_drain_and_reset();
                return Err(err);
            }
            self.qp_conn_epochs.lock().insert(peer.clone(), conn_epoch);
            Ok(qp)
        }
    }

    impl RmaBackend for RdmaTransport {
        fn call_rpc(
            &self,
            peer: &EndpointAddr,
            header: WireFrameHeader,
            payload: Bytes,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
            let peer = peer.clone();
            Box::pin(async move {
                let _qp = self.ensure_qp_connected(&peer).await?;
                self.tcp
                    .call_rpc_frame(&peer, header, payload, self.rpc_timeout)
                    .await
            })
        }

        fn drain_and_fence_qp(
            &self,
            peer: &EndpointAddr,
        ) -> Pin<Box<dyn Future<Output = Result<QpDrainFenceToken>> + Send + '_>> {
            self.qp_conn_epochs.lock().remove(peer);
            let pool = Arc::clone(&self.qp_pool);
            let peer = peer.clone();
            Box::pin(async move {
                tokio::task::spawn_blocking(move || pool.drain_and_remove(&peer))
                    .await
                    .map_err(|e| {
                        ZulufsError::TransportClosed(format!("QP drain task join failed: {e}"))
                    })?
            })
        }

        fn rebuild_qp(
            &self,
            peer: &EndpointAddr,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
            let peer = peer.clone();
            Box::pin(async move {
                let _ = self.ensure_qp_connected(&peer).await?;
                Ok(())
            })
        }

        fn is_peer_healthy(&self, peer: &EndpointAddr) -> bool {
            self.is_cached_qp_valid_for_control_conn(peer).is_some()
        }

        fn uses_hardware_rdma(&self) -> bool {
            true
        }

        fn resolve_hw_rkey(&self, owner: &RmaBufferOwner) -> Result<Option<u32>> {
            match owner {
                RmaBufferOwner::WriteOnly(b) => self
                    .ctx
                    .rkey_for_client_super_region(usize::from(b.super_region_id()))
                    .map(Some),
                RmaBufferOwner::ReadOnly(b) => self
                    .ctx
                    .rkey_for_client_super_region(usize::from(b.super_region_id()))
                    .map(Some),
                RmaBufferOwner::ExternalWriteOnly(s) | RmaBufferOwner::ExternalReadOnly(s) => {
                    let rkey = s.rdma_rkey().ok_or_else(|| {
                        ZulufsError::RdmaUnavailable(
                            "external DMA slice is not registered with an RDMA ibv_mr".into(),
                        )
                    })?;
                    Ok(Some(rkey))
                }
            }
        }

        unsafe fn register_external_region(
            &self,
            base_ptr: *mut u8,
            len: usize,
            backing_owner: Arc<dyn Any + Send + Sync>,
        ) -> Result<Option<Arc<dyn ExternalDmaRegion>>> {
            // SAFETY: Forwarding caller's mapped lifetime invariant for `[base_ptr .. +len)`.
            let mr = unsafe {
                self.ctx
                    .register_external_region(base_ptr, len, backing_owner)?
            };
            Ok(Some(mr as Arc<dyn ExternalDmaRegion>))
        }

        fn set_cluster_token(&self, token: Option<String>) {
            *self.cluster_token.lock() = token;
        }
    }

    struct ServerRdmaPeer {
        domain: RdmaProtectionDomain,
        qp: Arc<RcQueuePair>,
        control_stream_id: u64,
        exchange_frame_seq: u64,
        server_qp_gen: u64,
        fenced: Arc<AtomicBool>,
        _qp_generation: u64,
    }

    impl ServerRdmaPeer {
        fn mark_fenced(&self) {
            self.fenced.store(true, Ordering::Release);
            self.qp.mark_not_rts();
        }
    }

    fn drain_server_peer_blocking(
        peer: ServerRdmaPeer,
        disp: Arc<RdmaCqDispatcher>,
        reason: &'static str,
    ) {
        peer.mark_fenced();
        let qpn = peer.qp.qpn();
        let (drain_res, drained_wr_ids) = peer.qp.transition_err_drain_and_reset_collecting();
        match drain_res {
            Ok(_) => {
                disp.fail_remaining_for_qp(qpn, reason);
            }
            Err(err) => {
                // First release every `PendingWr` whose hardware CQE was already polled before the
                // timeout (100% hardware-safe!), then retain ONLY genuinely still-in-flight WRs +
                // `peer.qp` until late CQEs arrive or `RdmaCqDispatcher::drop` destroys the QP.
                disp.complete_drained_wr_ids(&drained_wr_ids, reason);
                tracing::warn!(
                    qpn,
                    error = %err,
                    reason,
                    "server RDMA QP drain timed out/failed; retaining QP and remaining pinned buffers until late CQEs or teardown"
                );
                disp.fail_waiters_keep_buffers_for_qp(qpn, peer.qp, reason);
            }
        }
    }

    fn spawn_drain_server_peer(
        peer: ServerRdmaPeer,
        disp: Arc<RdmaCqDispatcher>,
        reason: &'static str,
        thread_name: &'static str,
    ) {
        let drain_fn = move || drain_server_peer_blocking(peer, disp, reason);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(drain_fn);
        } else {
            let _ = std::thread::Builder::new()
                .name(thread_name.into())
                .spawn(drain_fn);
        }
    }

    struct RdmaDualPdServerCore {
        pool: AlignedBufferPool,
        peers: Mutex<HashMap<u128, ServerRdmaPeer>>,
        /// Highest `(control_stream_id, frame_seq)` TCP-fallback fence observed per peer so a
        /// delayed async `RdmaExchangeQp` can never install a zombie QP after a newer fence (`P0-2`).
        last_fence_order: Mutex<HashMap<u128, (u64, u64)>>,
        client_dispatcher: Arc<RdmaCqDispatcher>,
        peer_dispatcher: Arc<RdmaCqDispatcher>,
        client_zero_mr: Arc<RegisteredExternalMr>,
        peer_zero_mr: Arc<RegisteredExternalMr>,
        client_ctx: Arc<RdmaContext>,
        peer_ctx: Arc<RdmaContext>,
        server_instance_id: u128,
        next_psn: AtomicU64,
        next_server_qp_gen: AtomicU64,
    }

    impl RdmaDualPdServerCore {
        fn ensure_qp_not_fenced(qp: &RcQueuePair, fenced: Option<&AtomicBool>) -> Result<()> {
            if fenced.is_some_and(|f| f.load(Ordering::Acquire)) || !qp.is_rts() {
                return Err(ZulufsError::TransportClosed(
                    "RDMA QP generation fenced before DMA post".into(),
                ));
            }
            Ok(())
        }

        fn lookup_peer(
            &self,
            peer_instance_id: u128,
        ) -> Result<(RdmaProtectionDomain, Arc<RcQueuePair>, Arc<AtomicBool>)> {
            let peers = self.peers.lock();
            let entry = peers.get(&peer_instance_id).ok_or_else(|| {
                ZulufsError::TransportClosed(format!(
                    "no active RDMA QP registered for peer {peer_instance_id}"
                ))
            })?;
            if entry.fenced.load(Ordering::Acquire) || !entry.qp.is_rts() {
                return Err(ZulufsError::TransportClosed(format!(
                    "RDMA QP for peer {peer_instance_id} is not in RTS"
                )));
            }
            Ok((
                entry.domain,
                Arc::clone(&entry.qp),
                Arc::clone(&entry.fenced),
            ))
        }

        fn has_peer_rdma(&self, peer_instance_id: u128) -> bool {
            // Return `true` for ANY peer registered via `RdmaExchangeQp` until `fence_peer_rdma`
            // clears it on `WIRE_FLAG_TCP_FALLBACK`, so a dead (`!is_rts()`) RDMA QP surfaces
            // `TransportClosed` to trigger clean `< 500 ms` client failover rather than leaking
            // hardware `ibv_mr->rkey`s into a stale TCP `BulkData` lane!
            self.peers.lock().contains_key(&peer_instance_id)
        }

        fn fence_peer_rdma_ordered(
            &self,
            peer_instance_id: u128,
            control_stream_id: u64,
            frame_seq: u64,
        ) {
            let order = (control_stream_id, frame_seq);
            let removed = {
                let mut peers = self.peers.lock();
                if order != (0, 0) {
                    let mut fence_map = self.last_fence_order.lock();
                    let entry = fence_map.entry(peer_instance_id).or_insert((0, 0));
                    if order > *entry {
                        *entry = order;
                    }
                }
                let should_fence = peers.get(&peer_instance_id).is_some_and(|p| {
                    order == (0, 0) || (p.control_stream_id, p.exchange_frame_seq) < order
                });
                if should_fence {
                    let peer = peers.remove(&peer_instance_id);
                    if let Some(ref p) = peer {
                        p.mark_fenced();
                    }
                    peer
                } else {
                    None
                }
            };
            if let Some(peer) = removed {
                let disp = match peer.domain {
                    RdmaProtectionDomain::ClientFacing => Arc::clone(&self.client_dispatcher),
                    RdmaProtectionDomain::PeerCluster => Arc::clone(&self.peer_dispatcher),
                };
                spawn_drain_server_peer(
                    peer,
                    disp,
                    "fenced by TCP fallback",
                    "zulufs-rdma-qp-fence",
                );
            }
        }

        fn on_peer_disconnected_stream(&self, peer_instance_id: u128, max_stream_id: u64) {
            let removed = {
                let mut peers = self.peers.lock();
                let mut fence_map = self.last_fence_order.lock();
                if max_stream_id == 0
                    || fence_map
                        .get(&peer_instance_id)
                        .is_some_and(|(sid, _)| *sid <= max_stream_id)
                {
                    fence_map.remove(&peer_instance_id);
                }
                let should_remove = peers
                    .get(&peer_instance_id)
                    .is_some_and(|p| max_stream_id == 0 || p.control_stream_id <= max_stream_id);
                if should_remove {
                    let peer = peers.remove(&peer_instance_id);
                    if let Some(ref p) = peer {
                        p.mark_fenced();
                    }
                    peer
                } else {
                    None
                }
            };
            if let Some(peer) = removed {
                let disp = match peer.domain {
                    RdmaProtectionDomain::ClientFacing => Arc::clone(&self.client_dispatcher),
                    RdmaProtectionDomain::PeerCluster => Arc::clone(&self.peer_dispatcher),
                };
                spawn_drain_server_peer(
                    peer,
                    disp,
                    "peer disconnected from Control lane",
                    "zulufs-rdma-qp-disc",
                );
            }
        }

        async fn exec_rma_write(
            &self,
            domain: RdmaProtectionDomain,
            qp: Arc<RcQueuePair>,
            fenced: Option<&AtomicBool>,
            window: RmaWindowDesc,
            offset: u32,
            data: RmaWriteSource,
        ) -> Result<()> {
            if data.is_empty() {
                return Ok(());
            }
            Self::ensure_qp_not_fenced(&qp, fenced)?;
            let (ctx, dispatcher) = match domain {
                RdmaProtectionDomain::ClientFacing => (&self.client_ctx, &self.client_dispatcher),
                RdmaProtectionDomain::PeerCluster => (&self.peer_ctx, &self.peer_dispatcher),
            };

            // Zero-copy fast paths: `PinnedPool` (registered on BOTH PDs!) and `External`
            // with a hardware `lkey` registered on `ClientFacing`.
            match data {
                RmaWriteSource::PinnedPool {
                    buf,
                    offset: src_off,
                    len,
                } => {
                    let len_u32 = u32::try_from(len).map_err(|_| {
                        ZulufsError::InvalidArgument("RDMA write len exceeds u32".into())
                    })?;
                    let local_addr = (buf.as_ptr() as u64)
                        .checked_add(src_off as u64)
                        .ok_or_else(|| {
                            ZulufsError::InvalidArgument("RDMA local_addr overflow".into())
                        })?;
                    let lkey = ctx.validated_lkey_for_range(
                        usize::from(buf.super_region_id()),
                        local_addr,
                        len_u32,
                    )?;
                    let (sq_permit, cq_permit) = dispatcher.acquire_permits(&qp).await?;
                    Self::ensure_qp_not_fenced(&qp, fenced)?;
                    let wr_id = dispatcher.alloc_wr_id();
                    let (tx, rx) = oneshot::channel();
                    dispatcher.insert_pending(
                        wr_id,
                        PendingWr {
                            qpn: qp.qpn(),
                            qp: Arc::downgrade(&qp),
                            tx: Some(PendingWrTx::Write(tx)),
                            buf: PendingWrBuf::Write(RmaWriteSource::PinnedPool {
                                buf,
                                offset: src_off,
                                len,
                            }),
                            _sq_permit: sq_permit,
                            _cq_permit: cq_permit,
                        },
                    );
                    // SAFETY: `buf` is owned inside `PendingWr` until its CQE or QP flush
                    // completes, and `lkey` was bounds-validated against `ctx`'s MR table.
                    let post_res = unsafe {
                        post_rdma_write_with_lkey(
                            &qp, wr_id, local_addr, lkey, len_u32, window, offset,
                        )
                    };
                    if let Err(err) = post_res {
                        let _ = dispatcher.remove_pending(wr_id);
                        return Err(err);
                    }
                    rx.await.map_err(|_| {
                        ZulufsError::TransportClosed("RDMA write completion channel dropped".into())
                    })?
                }
                RmaWriteSource::External(slice)
                    if domain == RdmaProtectionDomain::ClientFacing
                        && slice.rdma_lkey().is_some() =>
                {
                    let len_u32 = u32::try_from(slice.len()).map_err(|_| {
                        ZulufsError::InvalidArgument("RDMA external write exceeds u32".into())
                    })?;
                    let local_addr = slice.iova();
                    let lkey = slice.rdma_lkey().expect("checked is_some");
                    let (sq_permit, cq_permit) = dispatcher.acquire_permits(&qp).await?;
                    Self::ensure_qp_not_fenced(&qp, fenced)?;
                    let wr_id = dispatcher.alloc_wr_id();
                    let (tx, rx) = oneshot::channel();
                    dispatcher.insert_pending(
                        wr_id,
                        PendingWr {
                            qpn: qp.qpn(),
                            qp: Arc::downgrade(&qp),
                            tx: Some(PendingWrTx::Write(tx)),
                            buf: PendingWrBuf::Write(RmaWriteSource::External(slice)),
                            _sq_permit: sq_permit,
                            _cq_permit: cq_permit,
                        },
                    );
                    // SAFETY: `slice` pins its `RegisteredExternalMr` + backing memory inside
                    // `PendingWr` until CQE completion or QP flush.
                    let post_res = unsafe {
                        post_rdma_write_with_lkey(
                            &qp, wr_id, local_addr, lkey, len_u32, window, offset,
                        )
                    };
                    if let Err(err) = post_res {
                        let _ = dispatcher.remove_pending(wr_id);
                        return Err(err);
                    }
                    rx.await.map_err(|_| {
                        ZulufsError::TransportClosed("RDMA write completion channel dropped".into())
                    })?
                }
                other => {
                    // Validate total window bounds BEFORE allocating staging buffers.
                    let total = other.len();
                    let total_u32 = u32::try_from(total).map_err(|_| {
                        ZulufsError::InvalidArgument("RDMA write len exceeds u32".into())
                    })?;
                    let write_end = offset.checked_add(total_u32).ok_or_else(|| {
                        ZulufsError::InvalidArgument("RDMA remote offset overflow".into())
                    })?;
                    if write_end > window.len {
                        return Err(ZulufsError::InvalidArgument(format!(
                            "RDMA staged write out of bounds: {write_end} > {}",
                            window.len
                        )));
                    }
                    // Stage small `Inline(Bytes)` or unregistered external data into
                    // `AlignedBufferPool` in `<= 2 MiB` steps and post zero-copy from the pool MR.
                    let mut sent = 0usize;
                    while sent < total {
                        Self::ensure_qp_not_fenced(&qp, fenced)?;
                        let step = (total - sent).min(SUBBLOCK_SIZE_BYTES);
                        let mut staged = self
                            .pool
                            .alloc(HopChannel::ReadStaging, BufClass::for_len(step)?)?;
                        match &other {
                            RmaWriteSource::Inline(b) => {
                                staged[..step].copy_from_slice(&b[sent..sent + step]);
                            }
                            RmaWriteSource::External(s) => {
                                s.read_volatile_into(sent, &mut staged[..step])?;
                            }
                            RmaWriteSource::PinnedPool { .. } => unreachable!(),
                        }
                        let frozen = staged.freeze_len(step)?;
                        let local_addr = frozen.as_ptr() as u64;
                        let step_u32 = step as u32;
                        let sent_u32 = u32::try_from(sent).map_err(|_| {
                            ZulufsError::InvalidArgument("RDMA write sent exceeds u32".into())
                        })?;
                        let remote_off = offset.checked_add(sent_u32).ok_or_else(|| {
                            ZulufsError::InvalidArgument("RDMA remote offset overflow".into())
                        })?;
                        let lkey = ctx.validated_lkey_for_range(
                            usize::from(frozen.super_region_id()),
                            local_addr,
                            step_u32,
                        )?;
                        let (sq_permit, cq_permit) = dispatcher.acquire_permits(&qp).await?;
                        Self::ensure_qp_not_fenced(&qp, fenced)?;
                        let wr_id = dispatcher.alloc_wr_id();
                        let (tx, rx) = oneshot::channel();
                        dispatcher.insert_pending(
                            wr_id,
                            PendingWr {
                                qpn: qp.qpn(),
                                qp: Arc::downgrade(&qp),
                                tx: Some(PendingWrTx::Write(tx)),
                                buf: PendingWrBuf::Write(RmaWriteSource::PinnedPool {
                                    buf: frozen,
                                    offset: 0,
                                    len: step,
                                }),
                                _sq_permit: sq_permit,
                                _cq_permit: cq_permit,
                            },
                        );
                        // SAFETY: `frozen` stays pinned inside `PendingWr` until CQE / QP flush.
                        let post_res = unsafe {
                            post_rdma_write_with_lkey(
                                &qp, wr_id, local_addr, lkey, step_u32, window, remote_off,
                            )
                        };
                        if let Err(err) = post_res {
                            let _ = dispatcher.remove_pending(wr_id);
                            return Err(err);
                        }
                        rx.await.map_err(|_| {
                            ZulufsError::TransportClosed(
                                "RDMA staged write completion channel dropped".into(),
                            )
                        })??;
                        sent += step;
                    }
                    Ok(())
                }
            }
        }

        async fn exec_rma_write_zeros(
            &self,
            domain: RdmaProtectionDomain,
            qp: Arc<RcQueuePair>,
            fenced: Option<&AtomicBool>,
            window: RmaWindowDesc,
            offset: u32,
            len: u32,
        ) -> Result<()> {
            if len == 0 {
                return Ok(());
            }
            let write_end = offset.checked_add(len).ok_or_else(|| {
                ZulufsError::InvalidArgument("RDMA zero-fill offset overflow".into())
            })?;
            if write_end > window.len {
                return Err(ZulufsError::InvalidArgument(format!(
                    "RDMA zero-fill out of bounds: {write_end} > {}",
                    window.len
                )));
            }
            Self::ensure_qp_not_fenced(&qp, fenced)?;
            let (zero_mr, dispatcher) = match domain {
                RdmaProtectionDomain::ClientFacing => {
                    (&self.client_zero_mr, &self.client_dispatcher)
                }
                RdmaProtectionDomain::PeerCluster => (&self.peer_zero_mr, &self.peer_dispatcher),
            };
            let lkey = zero_mr.lkey();
            let local_addr = zero_mr.base_ptr() as u64;
            let mut rem = len as usize;
            let mut cur_off = offset;
            while rem > 0 {
                Self::ensure_qp_not_fenced(&qp, fenced)?;
                let step = rem.min(SUBBLOCK_SIZE_BYTES);
                let zero_slice = ExternalRmaSlice::new(
                    Arc::clone(zero_mr) as Arc<dyn ExternalDmaRegion>,
                    0,
                    step,
                    None,
                )?;
                let (sq_permit, cq_permit) = dispatcher.acquire_permits(&qp).await?;
                Self::ensure_qp_not_fenced(&qp, fenced)?;
                let wr_id = dispatcher.alloc_wr_id();
                let (tx, rx) = oneshot::channel();
                dispatcher.insert_pending(
                    wr_id,
                    PendingWr {
                        qpn: qp.qpn(),
                        qp: Arc::downgrade(&qp),
                        tx: Some(PendingWrTx::Write(tx)),
                        buf: PendingWrBuf::Write(RmaWriteSource::External(zero_slice)),
                        _sq_permit: sq_permit,
                        _cq_permit: cq_permit,
                    },
                );
                // SAFETY: `zero_mr` is pinned inside `PendingWr` until CQE / QP flush.
                let post_res = unsafe {
                    post_rdma_write_with_lkey(
                        &qp,
                        wr_id,
                        local_addr,
                        lkey,
                        step as u32,
                        window,
                        cur_off,
                    )
                };
                if let Err(err) = post_res {
                    let _ = dispatcher.remove_pending(wr_id);
                    return Err(err);
                }
                rx.await.map_err(|_| {
                    ZulufsError::TransportClosed("RDMA zero-fill completion channel dropped".into())
                })??;
                cur_off = cur_off.saturating_add(step as u32);
                rem -= step;
            }
            Ok(())
        }

        #[allow(clippy::too_many_arguments)]
        async fn exec_rma_read_into_pinned(
            &self,
            domain: RdmaProtectionDomain,
            qp: Arc<RcQueuePair>,
            fenced: Option<&AtomicBool>,
            window: RmaWindowDesc,
            offset: u32,
            mut dst: FixedBufMut,
            len: u32,
        ) -> Result<FixedBufMut> {
            if len == 0 {
                return Ok(dst);
            }
            if (len as usize) > dst.len() {
                return Err(ZulufsError::InvalidArgument(format!(
                    "rma_read_into_pinned len {len} exceeds FixedBufMut len {}",
                    dst.len()
                )));
            }
            Self::ensure_qp_not_fenced(&qp, fenced)?;
            let (ctx, dispatcher) = match domain {
                RdmaProtectionDomain::ClientFacing => (&self.client_ctx, &self.client_dispatcher),
                RdmaProtectionDomain::PeerCluster => (&self.peer_ctx, &self.peer_dispatcher),
            };
            let local_addr = dst.as_mut_ptr() as u64;
            let lkey =
                ctx.validated_lkey_for_range(usize::from(dst.super_region_id()), local_addr, len)?;
            let (sq_permit, cq_permit) = dispatcher.acquire_permits(&qp).await?;
            Self::ensure_qp_not_fenced(&qp, fenced)?;
            let wr_id = dispatcher.alloc_wr_id();
            let (tx, rx) = oneshot::channel();
            dispatcher.insert_pending(
                wr_id,
                PendingWr {
                    qpn: qp.qpn(),
                    qp: Arc::downgrade(&qp),
                    tx: Some(PendingWrTx::ReadPinned(tx)),
                    buf: PendingWrBuf::Read(dst),
                    _sq_permit: sq_permit,
                    _cq_permit: cq_permit,
                },
            );
            // SAFETY: `dst` is moved into `PendingWr` and remains exclusively pinned until
            // CQE completion or QP flush.
            let post_res = unsafe {
                post_rdma_read_with_lkey(&qp, wr_id, local_addr, lkey, len, window, offset)
            };
            if let Err(err) = post_res {
                let _ = dispatcher.remove_pending(wr_id);
                return Err(err);
            }
            rx.await.map_err(|_| {
                ZulufsError::TransportClosed("RDMA read completion channel dropped".into())
            })?
        }

        async fn exec_rma_read_from_remote(
            &self,
            domain: RdmaProtectionDomain,
            qp: Arc<RcQueuePair>,
            fenced: Option<&AtomicBool>,
            window: RmaWindowDesc,
            offset: u32,
            len: u32,
        ) -> Result<Bytes> {
            if len == 0 {
                return Ok(Bytes::new());
            }
            let read_end = offset.checked_add(len).ok_or_else(|| {
                ZulufsError::InvalidArgument("RDMA read remote offset overflow".into())
            })?;
            if read_end > window.len {
                return Err(ZulufsError::InvalidArgument(format!(
                    "RDMA read out of bounds: {read_end} > {}",
                    window.len
                )));
            }
            Self::ensure_qp_not_fenced(&qp, fenced)?;
            let (ctx, dispatcher) = match domain {
                RdmaProtectionDomain::ClientFacing => (&self.client_ctx, &self.client_dispatcher),
                RdmaProtectionDomain::PeerCluster => (&self.peer_ctx, &self.peer_dispatcher),
            };
            if (len as usize) <= SUBBLOCK_SIZE_BYTES {
                let mut dst = self
                    .pool
                    .alloc(HopChannel::ClientHop1, BufClass::for_len(len as usize)?)?;
                let local_addr = dst.as_mut_ptr() as u64;
                let lkey = ctx.validated_lkey_for_range(
                    usize::from(dst.super_region_id()),
                    local_addr,
                    len,
                )?;
                let (sq_permit, cq_permit) = dispatcher.acquire_permits(&qp).await?;
                Self::ensure_qp_not_fenced(&qp, fenced)?;
                let wr_id = dispatcher.alloc_wr_id();
                let (tx, rx) = oneshot::channel();
                dispatcher.insert_pending(
                    wr_id,
                    PendingWr {
                        qpn: qp.qpn(),
                        qp: Arc::downgrade(&qp),
                        tx: Some(PendingWrTx::ReadBytes {
                            len: len as usize,
                            tx,
                        }),
                        buf: PendingWrBuf::Read(dst),
                        _sq_permit: sq_permit,
                        _cq_permit: cq_permit,
                    },
                );
                // SAFETY: `dst` is owned inside `PendingWr` until CQE completion or QP flush.
                let post_res = unsafe {
                    post_rdma_read_with_lkey(&qp, wr_id, local_addr, lkey, len, window, offset)
                };
                if let Err(err) = post_res {
                    let _ = dispatcher.remove_pending(wr_id);
                    return Err(err);
                }
                return rx.await.map_err(|_| {
                    ZulufsError::TransportClosed("RDMA read completion channel dropped".into())
                })?;
            }

            // Multi-step pull for `len > 2 MiB` bounded to `<= SUBBLOCK_SIZE_BYTES` pool pages.
            let mut out = Vec::with_capacity(len as usize);
            let mut done = 0u32;
            while done < len {
                Self::ensure_qp_not_fenced(&qp, fenced)?;
                let step = (len - done).min(SUBBLOCK_SIZE_BYTES as u32);
                let remote_off = offset.checked_add(done).ok_or_else(|| {
                    ZulufsError::InvalidArgument("RDMA read remote offset overflow".into())
                })?;
                let mut dst = self
                    .pool
                    .alloc(HopChannel::ClientHop1, BufClass::for_len(step as usize)?)?;
                let local_addr = dst.as_mut_ptr() as u64;
                let lkey = ctx.validated_lkey_for_range(
                    usize::from(dst.super_region_id()),
                    local_addr,
                    step,
                )?;
                let (sq_permit, cq_permit) = dispatcher.acquire_permits(&qp).await?;
                Self::ensure_qp_not_fenced(&qp, fenced)?;
                let wr_id = dispatcher.alloc_wr_id();
                let (tx, rx) = oneshot::channel();
                dispatcher.insert_pending(
                    wr_id,
                    PendingWr {
                        qpn: qp.qpn(),
                        qp: Arc::downgrade(&qp),
                        tx: Some(PendingWrTx::ReadPinned(tx)),
                        buf: PendingWrBuf::Read(dst),
                        _sq_permit: sq_permit,
                        _cq_permit: cq_permit,
                    },
                );
                // SAFETY: `dst` is owned inside `PendingWr` until CQE completion or QP flush.
                let post_res = unsafe {
                    post_rdma_read_with_lkey(&qp, wr_id, local_addr, lkey, step, window, remote_off)
                };
                if let Err(err) = post_res {
                    let _ = dispatcher.remove_pending(wr_id);
                    return Err(err);
                }
                let filled = rx.await.map_err(|_| {
                    ZulufsError::TransportClosed("RDMA read completion channel dropped".into())
                })??;
                out.extend_from_slice(&filled[..step as usize]);
                done = done.saturating_add(step);
            }
            Ok(Bytes::from(out))
        }
    }

    /// Request-scoped [`ServerRmaResponder`] pinned to the exact QP generation observed at RPC
    /// dispatch time so late handlers can never issue DMA over a rebuilt QP (`ADR-0004`).
    struct BoundRdmaRequestResponder {
        core: Arc<RdmaDualPdServerCore>,
        expected_peer_instance_id: u128,
        domain: RdmaProtectionDomain,
        qp: Arc<RcQueuePair>,
        server_qp_gen: u64,
        fenced: Arc<AtomicBool>,
    }

    impl BoundRdmaRequestResponder {
        fn validate_bound_qp(&self, peer_instance_id: u128) -> Result<()> {
            if peer_instance_id != self.expected_peer_instance_id {
                return Err(ZulufsError::TransportClosed(format!(
                    "bound RDMA responder peer mismatch: expected {}, got {peer_instance_id}",
                    self.expected_peer_instance_id
                )));
            }
            if self.fenced.load(Ordering::Acquire) || !self.qp.is_rts() {
                return Err(ZulufsError::TransportClosed(format!(
                    "RDMA QP generation {} for peer {peer_instance_id} is fenced or superseded",
                    self.server_qp_gen
                )));
            }
            let peers = self.core.peers.lock();
            let still_current = peers.get(&peer_instance_id).is_some_and(|entry| {
                entry.server_qp_gen == self.server_qp_gen
                    && !entry.fenced.load(Ordering::Acquire)
                    && entry.qp.is_rts()
            });
            if !still_current {
                return Err(ZulufsError::TransportClosed(format!(
                    "RDMA QP generation {} for peer {peer_instance_id} is fenced or superseded",
                    self.server_qp_gen
                )));
            }
            Ok(())
        }
    }

    impl ServerRmaResponder for BoundRdmaRequestResponder {
        fn rma_write_to_remote(
            &self,
            peer_instance_id: u128,
            window: RmaWindowDesc,
            offset: u32,
            data: RmaWriteSource,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
            Box::pin(async move {
                self.validate_bound_qp(peer_instance_id)?;
                self.core
                    .exec_rma_write(
                        self.domain,
                        Arc::clone(&self.qp),
                        Some(&self.fenced),
                        window,
                        offset,
                        data,
                    )
                    .await
            })
        }

        fn rma_write_zeros_to_remote(
            &self,
            peer_instance_id: u128,
            window: RmaWindowDesc,
            offset: u32,
            len: u32,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
            Box::pin(async move {
                self.validate_bound_qp(peer_instance_id)?;
                self.core
                    .exec_rma_write_zeros(
                        self.domain,
                        Arc::clone(&self.qp),
                        Some(&self.fenced),
                        window,
                        offset,
                        len,
                    )
                    .await
            })
        }

        fn rma_read_into_pinned(
            &self,
            peer_instance_id: u128,
            window: RmaWindowDesc,
            offset: u32,
            dst: FixedBufMut,
            len: u32,
        ) -> Pin<Box<dyn Future<Output = Result<FixedBufMut>> + Send + '_>> {
            Box::pin(async move {
                self.validate_bound_qp(peer_instance_id)?;
                self.core
                    .exec_rma_read_into_pinned(
                        self.domain,
                        Arc::clone(&self.qp),
                        Some(&self.fenced),
                        window,
                        offset,
                        dst,
                        len,
                    )
                    .await
            })
        }

        fn rma_read_from_remote(
            &self,
            peer_instance_id: u128,
            window: RmaWindowDesc,
            offset: u32,
            len: u32,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
            Box::pin(async move {
                self.validate_bound_qp(peer_instance_id)?;
                self.core
                    .exec_rma_read_from_remote(
                        self.domain,
                        Arc::clone(&self.qp),
                        Some(&self.fenced),
                        window,
                        offset,
                        len,
                    )
                    .await
            })
        }

        fn has_peer_rdma(&self, peer_instance_id: u128) -> bool {
            self.core.has_peer_rdma(peer_instance_id)
        }

        fn fence_peer_rdma(&self, peer_instance_id: u128) {
            self.core.fence_peer_rdma_ordered(peer_instance_id, 0, 0);
        }

        fn fence_peer_rdma_ordered(
            &self,
            peer_instance_id: u128,
            control_stream_id: u64,
            frame_seq: u64,
        ) {
            self.core
                .fence_peer_rdma_ordered(peer_instance_id, control_stream_id, frame_seq);
        }

        fn bind_request_responder(
            &self,
            peer_instance_id: u128,
            _control_stream_id: u64,
            _frame_seq: u64,
        ) -> Result<Option<Arc<dyn ServerRmaResponder>>> {
            self.validate_bound_qp(peer_instance_id)?;
            Ok(Some(Arc::new(Self {
                core: Arc::clone(&self.core),
                expected_peer_instance_id: self.expected_peer_instance_id,
                domain: self.domain,
                qp: Arc::clone(&self.qp),
                server_qp_gen: self.server_qp_gen,
                fenced: Arc::clone(&self.fenced),
            })))
        }

        fn on_peer_disconnected(&self, peer_instance_id: u128) {
            self.core.on_peer_disconnected_stream(peer_instance_id, 0);
        }

        fn on_peer_disconnected_stream(&self, peer_instance_id: u128, max_stream_id: u64) {
            self.core
                .on_peer_disconnected_stream(peer_instance_id, max_stream_id);
        }
    }

    /// Dual Protection Domain RDMA server bound on `zulufs-storage` (`ADR-0015`):
    /// - **`Client-Facing PD`** (`RdmaMrRole::StorageServer`): `IBV_ACCESS_LOCAL_WRITE` only;
    ///   never exports remote `rkey`s and rejects any client attempt to access `Peer-Cluster PD`
    ///   keys at NIC hardware level (`IBV_WC_REM_ACCESS_ERR`).
    /// - **`Peer-Cluster PD`** (`RdmaMrRole::StoragePeer`): `IBV_ACCESS_LOCAL_WRITE |
    ///   IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_WRITE` bound exclusively to storage-to-storage
    ///   Queue Pairs for zero-copy `CRAQ Chain` forwarding and peer hydration.
    pub struct RdmaDualPdServer {
        core: Arc<RdmaDualPdServerCore>,
    }

    impl Drop for RdmaDualPdServer {
        fn drop(&mut self) {
            // Fence & drain ALL server QPs to `IBV_QPS_ERR -> drain -> IBV_QPS_RESET` BEFORE
            // dropping `client_dispatcher` / `peer_dispatcher`, retaining any unfenced QPs on the
            // dispatcher so `ibv_destroy_qp` executes strictly before freeing pinned buffers (`P0-6`)!
            let active_peers: Vec<ServerRdmaPeer> = {
                let mut peers = self.core.peers.lock();
                for p in peers.values() {
                    p.mark_fenced();
                }
                peers.drain().map(|(_, p)| p).collect()
            };
            for peer in active_peers {
                let disp = match peer.domain {
                    RdmaProtectionDomain::ClientFacing => Arc::clone(&self.core.client_dispatcher),
                    RdmaProtectionDomain::PeerCluster => Arc::clone(&self.core.peer_dispatcher),
                };
                drain_server_peer_blocking(peer, disp, "RdmaDualPdServer shutting down");
            }
        }
    }

    impl RdmaDualPdServer {
        /// Attempts to open both hardware-isolated Protection Domains (`Client-Facing PD` and
        /// `Peer-Cluster PD`) over `pool`. Returns `Err(ZulufsError::RdmaUnavailable(_))` cleanly
        /// when no RDMA HCA is present.
        pub fn try_open(
            pool: &AlignedBufferPool,
            server_instance_id: u128,
            cq_depth: i32,
        ) -> Result<Arc<Self>> {
            let client_ctx = RdmaContext::open(pool, RdmaMrRole::StorageServer, cq_depth)?;
            let peer_ctx = RdmaContext::open(pool, RdmaMrRole::StoragePeer, cq_depth)?;

            // P2-2: Pre-register one shared zeroed `2 MiB` buffer under both PDs so sparse
            // `ZeroFill` holes execute zero-copy `IBV_WR_RDMA_WRITE` without staging through
            // `AlignedBufferPool::ReadStaging`.
            let zero_vec = Arc::new(vec![0u8; SUBBLOCK_SIZE_BYTES]);
            let zero_ptr = zero_vec.as_ptr().cast_mut();
            let zero_owner: Arc<dyn Any + Send + Sync> = zero_vec;
            // SAFETY: `zero_owner` keeps the `2 MiB` zero buffer alive until after `ibv_dereg_mr`.
            let client_zero_mr = unsafe {
                client_ctx.register_external_region(
                    zero_ptr,
                    SUBBLOCK_SIZE_BYTES,
                    Arc::clone(&zero_owner),
                )?
            };
            // SAFETY: `zero_owner` keeps the `2 MiB` zero buffer alive until after `ibv_dereg_mr`.
            let peer_zero_mr = unsafe {
                peer_ctx.register_external_region(zero_ptr, SUBBLOCK_SIZE_BYTES, zero_owner)?
            };

            let client_dispatcher =
                RdmaCqDispatcher::start(Arc::clone(&client_ctx), "zulufs-rdma-client-cq")?;
            let peer_dispatcher =
                RdmaCqDispatcher::start(Arc::clone(&peer_ctx), "zulufs-rdma-peer-cq")?;
            Ok(Arc::new(Self {
                core: Arc::new(RdmaDualPdServerCore {
                    pool: pool.clone(),
                    peers: Mutex::new(HashMap::new()),
                    last_fence_order: Mutex::new(HashMap::new()),
                    client_dispatcher,
                    peer_dispatcher,
                    client_zero_mr,
                    peer_zero_mr,
                    client_ctx,
                    peer_ctx,
                    server_instance_id,
                    next_psn: AtomicU64::new(1),
                    next_server_qp_gen: AtomicU64::new(1),
                }),
            }))
        }

        #[inline]
        pub fn client_facing_ctx(&self) -> &Arc<RdmaContext> {
            &self.core.client_ctx
        }

        #[inline]
        pub fn peer_cluster_ctx(&self) -> &Arc<RdmaContext> {
            &self.core.peer_ctx
        }

        /// Builds an outbound `Peer-Cluster PD` [`RdmaTransport`] sharing `self.core.peer_ctx` for
        /// `Head -> Mid -> Tail` CRAQ forwarding and peer chunk hydration (`ADR-0015`).
        pub fn peer_cluster_transport(
            &self,
            peer_tcp: Arc<TcpTransport>,
            target_id: TargetId,
            rpc_timeout: Duration,
        ) -> Arc<RdmaTransport> {
            RdmaTransport::from_context(
                Arc::clone(&self.core.peer_ctx),
                RdmaProtectionDomain::PeerCluster,
                Some(target_id),
                peer_tcp,
                rpc_timeout,
            )
        }

        /// Registers an external memory region (e.g., `Tier0DramRing` buffer) under the
        /// `Client-Facing PD` (`IBV_ACCESS_LOCAL_WRITE` only — never exposes an `rkey`).
        ///
        /// # Safety
        /// Caller must guarantee `[base_ptr .. base_ptr + len)` remains valid for the entire
        /// lifetime of `backing_owner`.
        pub unsafe fn register_client_facing_local_region(
            &self,
            base_ptr: *mut u8,
            len: usize,
            backing_owner: Arc<dyn Any + Send + Sync>,
        ) -> Result<Arc<dyn ExternalDmaRegion>> {
            // SAFETY: Forwarding caller's mapped lifetime invariant for `[base_ptr .. +len)`.
            let mr = unsafe {
                self.core
                    .client_ctx
                    .register_external_region(base_ptr, len, backing_owner)?
            };
            Ok(mr as Arc<dyn ExternalDmaRegion>)
        }

        /// Accepts an incoming `RdmaExchangeQp` handshake, creating and connecting an RC QP
        /// strictly under `req.domain`'s hardware Protection Domain (`Client-Facing PD` vs
        /// `Peer-Cluster PD`), ordered by `(control_stream_id, frame_seq)` (`P0-2`).
        pub fn accept_qp_exchange(
            &self,
            req: &RdmaExchangeQpReq,
            control_stream_id: u64,
            frame_seq: u64,
        ) -> Result<RdmaExchangeQpResp> {
            let ctx = match req.domain {
                RdmaProtectionDomain::ClientFacing => &self.core.client_ctx,
                RdmaProtectionDomain::PeerCluster => &self.core.peer_ctx,
            };
            let psn = (self.core.next_psn.fetch_add(1, Ordering::Relaxed) & 0x00FF_FFFF) as u32;
            let label = EndpointAddr::from(format!("peer-{:032x}", req.peer_instance_id));
            let qp = Arc::new(RcQueuePair::create(Arc::clone(ctx), label, psn)?);
            qp.connect_to_rts(&req.connect_info)?;
            let local_info = qp.local_connect_info();

            let order = (control_stream_id, frame_seq);
            let mut peers = self.core.peers.lock();
            let fence_map = self.core.last_fence_order.lock();
            let superseded_by_fence = order != (0, 0)
                && fence_map
                    .get(&req.peer_instance_id)
                    .is_some_and(|&fenced| order < fenced);
            let superseded_by_newer_qp = order != (0, 0)
                && peers
                    .get(&req.peer_instance_id)
                    .is_some_and(|p| (p.control_stream_id, p.exchange_frame_seq) > order);
            if superseded_by_fence || superseded_by_newer_qp {
                drop(fence_map);
                drop(peers);
                let disp = match req.domain {
                    RdmaProtectionDomain::ClientFacing => Arc::clone(&self.core.client_dispatcher),
                    RdmaProtectionDomain::PeerCluster => Arc::clone(&self.core.peer_dispatcher),
                };
                let stale = ServerRdmaPeer {
                    domain: req.domain,
                    qp,
                    control_stream_id,
                    exchange_frame_seq: frame_seq,
                    server_qp_gen: 0,
                    fenced: Arc::new(AtomicBool::new(true)),
                    _qp_generation: req.qp_generation,
                };
                stale.mark_fenced();
                spawn_drain_server_peer(
                    stale,
                    disp,
                    "discarded stale RdmaExchangeQp superseded by newer fence or handshake",
                    "zulufs-rdma-qp-stale",
                );
                return Err(ZulufsError::TransportClosed(
                    "stale RdmaExchangeQp superseded by newer TCP fallback fence or handshake"
                        .into(),
                ));
            }
            let server_qp_gen = self.core.next_server_qp_gen.fetch_add(1, Ordering::AcqRel);
            let prev = peers.insert(
                req.peer_instance_id,
                ServerRdmaPeer {
                    domain: req.domain,
                    qp,
                    control_stream_id,
                    exchange_frame_seq: frame_seq,
                    server_qp_gen,
                    fenced: Arc::new(AtomicBool::new(false)),
                    _qp_generation: req.qp_generation,
                },
            );
            if let Some(ref old) = prev {
                old.mark_fenced();
            }
            drop(fence_map);
            drop(peers);
            if let Some(old) = prev {
                let disp = match old.domain {
                    RdmaProtectionDomain::ClientFacing => Arc::clone(&self.core.client_dispatcher),
                    RdmaProtectionDomain::PeerCluster => Arc::clone(&self.core.peer_dispatcher),
                };
                spawn_drain_server_peer(
                    old,
                    disp,
                    "replaced by new RdmaExchangeQp handshake",
                    "zulufs-rdma-qp-drain",
                );
            }

            Ok(RdmaExchangeQpResp {
                server_instance_id: self.core.server_instance_id,
                domain: req.domain,
                connect_info: local_info,
            })
        }
    }

    impl ServerRmaResponder for RdmaDualPdServer {
        fn rma_write_to_remote(
            &self,
            peer_instance_id: u128,
            window: RmaWindowDesc,
            offset: u32,
            data: RmaWriteSource,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
            Box::pin(async move {
                if data.is_empty() {
                    return Ok(());
                }
                let (domain, qp, fenced) = self.core.lookup_peer(peer_instance_id)?;
                self.core
                    .exec_rma_write(domain, qp, Some(&fenced), window, offset, data)
                    .await
            })
        }

        fn rma_write_zeros_to_remote(
            &self,
            peer_instance_id: u128,
            window: RmaWindowDesc,
            offset: u32,
            len: u32,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
            Box::pin(async move {
                if len == 0 {
                    return Ok(());
                }
                let (domain, qp, fenced) = self.core.lookup_peer(peer_instance_id)?;
                self.core
                    .exec_rma_write_zeros(domain, qp, Some(&fenced), window, offset, len)
                    .await
            })
        }

        fn rma_read_into_pinned(
            &self,
            peer_instance_id: u128,
            window: RmaWindowDesc,
            offset: u32,
            dst: FixedBufMut,
            len: u32,
        ) -> Pin<Box<dyn Future<Output = Result<FixedBufMut>> + Send + '_>> {
            Box::pin(async move {
                if len == 0 {
                    return Ok(dst);
                }
                let (domain, qp, fenced) = self.core.lookup_peer(peer_instance_id)?;
                self.core
                    .exec_rma_read_into_pinned(domain, qp, Some(&fenced), window, offset, dst, len)
                    .await
            })
        }

        fn rma_read_from_remote(
            &self,
            peer_instance_id: u128,
            window: RmaWindowDesc,
            offset: u32,
            len: u32,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
            Box::pin(async move {
                if len == 0 {
                    return Ok(Bytes::new());
                }
                let (domain, qp, fenced) = self.core.lookup_peer(peer_instance_id)?;
                self.core
                    .exec_rma_read_from_remote(domain, qp, Some(&fenced), window, offset, len)
                    .await
            })
        }

        fn has_peer_rdma(&self, peer_instance_id: u128) -> bool {
            self.core.has_peer_rdma(peer_instance_id)
        }

        fn fence_peer_rdma(&self, peer_instance_id: u128) {
            self.core.fence_peer_rdma_ordered(peer_instance_id, 0, 0);
        }

        fn fence_peer_rdma_ordered(
            &self,
            peer_instance_id: u128,
            control_stream_id: u64,
            frame_seq: u64,
        ) {
            self.core
                .fence_peer_rdma_ordered(peer_instance_id, control_stream_id, frame_seq);
        }

        fn bind_request_responder(
            &self,
            peer_instance_id: u128,
            control_stream_id: u64,
            frame_seq: u64,
        ) -> Result<Option<Arc<dyn ServerRmaResponder>>> {
            let order = (control_stream_id, frame_seq);
            let peers = self.core.peers.lock();
            let fence_map = self.core.last_fence_order.lock();
            if order != (0, 0)
                && fence_map
                    .get(&peer_instance_id)
                    .is_some_and(|&fenced| order < fenced)
            {
                return Err(ZulufsError::TransportClosed(format!(
                    "RDMA RPC for peer {peer_instance_id} superseded by newer TCP fallback fence"
                )));
            }
            let entry = peers.get(&peer_instance_id).ok_or_else(|| {
                ZulufsError::TransportClosed(format!(
                    "no active RDMA QP registered for peer {peer_instance_id}"
                ))
            })?;
            if entry.fenced.load(Ordering::Acquire) || !entry.qp.is_rts() {
                return Err(ZulufsError::TransportClosed(format!(
                    "RDMA QP for peer {peer_instance_id} is not in RTS"
                )));
            }
            if control_stream_id != 0
                && entry.control_stream_id != 0
                && (entry.control_stream_id != control_stream_id
                    || (frame_seq != 0 && frame_seq < entry.exchange_frame_seq))
            {
                return Err(ZulufsError::TransportClosed(format!(
                    "RDMA RPC stream/seq ({control_stream_id}, {frame_seq}) does not match active QP ({}, {}) for peer {peer_instance_id}",
                    entry.control_stream_id, entry.exchange_frame_seq
                )));
            }
            Ok(Some(Arc::new(BoundRdmaRequestResponder {
                core: Arc::clone(&self.core),
                expected_peer_instance_id: peer_instance_id,
                domain: entry.domain,
                qp: Arc::clone(&entry.qp),
                server_qp_gen: entry.server_qp_gen,
                fenced: Arc::clone(&entry.fenced),
            })))
        }

        fn on_peer_disconnected(&self, peer_instance_id: u128) {
            self.core.on_peer_disconnected_stream(peer_instance_id, 0);
        }

        fn on_peer_disconnected_stream(&self, peer_instance_id: u128, max_stream_id: u64) {
            self.core
                .on_peer_disconnected_stream(peer_instance_id, max_stream_id);
        }
    }
}

#[cfg(all(target_os = "linux", feature = "rdma"))]
pub use linux_impl::{RdmaDualPdServer, RdmaTransport};

#[cfg(not(all(target_os = "linux", feature = "rdma")))]
mod stub_impl {
    use std::any::Any;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use zulufs_common::{
        RdmaExchangeQpReq, RdmaExchangeQpResp, Result, RmaWindowDesc, TargetId, WireFrameHeader,
        ZulufsError,
    };
    use zulufs_io::{AlignedBufferPool, FixedBufMut};

    use crate::rdma::RdmaMrRole;
    use crate::tcp::TcpTransport;
    use crate::traits::{
        EndpointAddr, ExternalDmaRegion, QpDrainFenceToken, RmaBackend, RmaWriteSource,
        ServerRmaResponder,
    };

    /// Non-Linux / non-RDMA stub of [`RdmaTransport`] that cleanly returns
    /// `ZulufsError::RdmaUnavailable` so callers automatically fall back to `TcpTransport`.
    pub struct RdmaTransport;

    impl RdmaTransport {
        pub fn open(
            _pool: &AlignedBufferPool,
            _role: RdmaMrRole,
            _sender_target_id: Option<TargetId>,
            _tcp: Arc<TcpTransport>,
            _rpc_timeout: Duration,
        ) -> Result<Arc<Self>> {
            Err(ZulufsError::RdmaUnavailable(
                "RDMA transport is only compiled on Linux with `--features rdma`".into(),
            ))
        }
    }

    impl RmaBackend for RdmaTransport {
        fn call_rpc(
            &self,
            _peer: &EndpointAddr,
            _header: WireFrameHeader,
            _payload: Bytes,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
            Box::pin(async {
                Err(ZulufsError::RdmaUnavailable(
                    "RDMA transport unavailable on this build".into(),
                ))
            })
        }

        fn drain_and_fence_qp(
            &self,
            _peer: &EndpointAddr,
        ) -> Pin<Box<dyn Future<Output = Result<QpDrainFenceToken>> + Send + '_>> {
            Box::pin(async {
                Err(ZulufsError::RdmaUnavailable(
                    "RDMA transport unavailable on this build".into(),
                ))
            })
        }

        fn rebuild_qp(
            &self,
            _peer: &EndpointAddr,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
            Box::pin(async {
                Err(ZulufsError::RdmaUnavailable(
                    "RDMA transport unavailable on this build".into(),
                ))
            })
        }

        fn is_peer_healthy(&self, _peer: &EndpointAddr) -> bool {
            false
        }
    }

    /// Non-Linux / non-RDMA stub of [`RdmaDualPdServer`] cleanly signaling `RdmaUnavailable`.
    pub struct RdmaDualPdServer;

    impl RdmaDualPdServer {
        pub fn try_open(
            _pool: &AlignedBufferPool,
            _server_instance_id: u128,
            _cq_depth: i32,
        ) -> Result<Arc<Self>> {
            Err(ZulufsError::RdmaUnavailable(
                "RDMA Dual-PD server is only compiled on Linux with `--features rdma`".into(),
            ))
        }

        pub fn peer_cluster_transport(
            &self,
            _peer_tcp: Arc<TcpTransport>,
            _target_id: TargetId,
            _rpc_timeout: Duration,
        ) -> Arc<RdmaTransport> {
            Arc::new(RdmaTransport)
        }

        /// Stub external local MR registration (always returns `RdmaUnavailable` without RDMA).
        ///
        /// # Safety
        /// Matches the Linux `RdmaDualPdServer::register_client_facing_local_region` contract.
        pub unsafe fn register_client_facing_local_region(
            &self,
            _base_ptr: *mut u8,
            _len: usize,
            _backing_owner: Arc<dyn Any + Send + Sync>,
        ) -> Result<Arc<dyn ExternalDmaRegion>> {
            Err(ZulufsError::RdmaUnavailable(
                "RDMA Dual-PD server unavailable on this build".into(),
            ))
        }

        pub fn accept_qp_exchange(
            &self,
            _req: &RdmaExchangeQpReq,
            _control_stream_id: u64,
            _frame_seq: u64,
        ) -> Result<RdmaExchangeQpResp> {
            Err(ZulufsError::RdmaUnavailable(
                "RDMA Dual-PD server unavailable on this build".into(),
            ))
        }
    }

    impl ServerRmaResponder for RdmaDualPdServer {
        fn rma_write_to_remote(
            &self,
            _peer_instance_id: u128,
            _window: RmaWindowDesc,
            _offset: u32,
            _data: RmaWriteSource,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
            Box::pin(async {
                Err(ZulufsError::RdmaUnavailable(
                    "RDMA Dual-PD server unavailable on this build".into(),
                ))
            })
        }

        fn rma_read_into_pinned(
            &self,
            _peer_instance_id: u128,
            _window: RmaWindowDesc,
            _offset: u32,
            _dst: FixedBufMut,
            _len: u32,
        ) -> Pin<Box<dyn Future<Output = Result<FixedBufMut>> + Send + '_>> {
            Box::pin(async {
                Err(ZulufsError::RdmaUnavailable(
                    "RDMA Dual-PD server unavailable on this build".into(),
                ))
            })
        }

        fn rma_read_from_remote(
            &self,
            _peer_instance_id: u128,
            _window: RmaWindowDesc,
            _offset: u32,
            _len: u32,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
            Box::pin(async {
                Err(ZulufsError::RdmaUnavailable(
                    "RDMA Dual-PD server unavailable on this build".into(),
                ))
            })
        }
    }
}

#[cfg(not(all(target_os = "linux", feature = "rdma")))]
pub use stub_impl::{RdmaDualPdServer, RdmaTransport};
