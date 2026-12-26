//! Dual-mode RDMA + TCP transport with `< 500 ms` circuit-breaker failover,
//! cancellation-safe [`RmaQuarantineQueue`] buffer guards, coalesced `QpDrainFenceToken` release,
//! identical `(client_instance_id, request_id)` `WIRE_FLAG_TCP_FALLBACK` TCP replay,
//! and unbounded exponential-backoff background QP rebuild (`ADR-0004`).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::watch;
use zulufs_common::{Result, RmaWindowDesc, WIRE_FLAG_TCP_FALLBACK, WireFrameHeader, ZulufsError};

use crate::tcp::TcpTransport;
use crate::traits::{
    EndpointAddr, ExportedRmaRegistry, QpDrainFenceToken, RmaBackend, RmaBufferOwner,
    RmaQuarantineQueue,
};

/// Default RDMA RPC timeout before tripping the `< 500 ms` circuit breaker (`200 ms`).
pub const DEFAULT_RDMA_RPC_TIMEOUT: Duration = Duration::from_millis(200);
/// Default TCP fallback RPC timeout (`5 s`).
pub const DEFAULT_TCP_RPC_TIMEOUT: Duration = Duration::from_secs(5);
/// Default initial background QP rebuild probe interval (`250 ms`).
pub const DEFAULT_REBUILD_INTERVAL: Duration = Duration::from_millis(250);

/// Per-peer transport circuit-breaker state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerCircuitState {
    RdmaHealthy,
    FailingOver,
    TcpFallback,
}

/// Configuration for [`DualModeTransport`].
#[derive(Debug, Clone, Copy)]
pub struct DualModeConfig {
    pub rdma_rpc_timeout: Duration,
    pub tcp_rpc_timeout: Duration,
    pub rebuild_interval: Duration,
}

impl Default for DualModeConfig {
    fn default() -> Self {
        Self {
            rdma_rpc_timeout: DEFAULT_RDMA_RPC_TIMEOUT,
            tcp_rpc_timeout: DEFAULT_TCP_RPC_TIMEOUT,
            rebuild_interval: DEFAULT_REBUILD_INTERVAL,
        }
    }
}

struct CancelQuarantineTarget {
    dual: Arc<DualModeTransport>,
    rma: Arc<dyn RmaBackend>,
    peer: EndpointAddr,
}

struct ExportCancelGuard {
    registry: Arc<ExportedRmaRegistry>,
    /// Armed ONLY after `build_payload(desc)?` succeeds and the descriptor is about to be sent
    /// over RDMA so pre-send serialization errors revoke cleanly without quarantining, while
    /// post-send cancellations quarantine AND trigger an async QP drain + fence release!
    quarantine: Option<CancelQuarantineTarget>,
    rkey: Option<u32>,
}

impl ExportCancelGuard {
    fn new(registry: Arc<ExportedRmaRegistry>, rkey: u32) -> Self {
        Self {
            registry,
            quarantine: None,
            rkey: Some(rkey),
        }
    }

    fn arm_quarantine(
        &mut self,
        dual: Arc<DualModeTransport>,
        rma: Arc<dyn RmaBackend>,
        peer: EndpointAddr,
    ) {
        self.quarantine = Some(CancelQuarantineTarget { dual, rma, peer });
    }

    fn take_revoked(&mut self) -> Option<RmaBufferOwner> {
        let rkey = self.rkey.take()?;
        self.registry.revoke(rkey)
    }
}

impl Drop for ExportCancelGuard {
    fn drop(&mut self) {
        if let Some(rkey) = self.rkey.take()
            && let Some(owner) = self.registry.revoke(rkey)
            && let Some(target) = self.quarantine.take()
        {
            let q_id = target
                .dual
                .quarantine
                .quarantine(target.peer.clone(), owner);
            // Trigger coalesced QP drain & fence so cancelled buffers are released back to
            // `AlignedBufferPool` once hardware DMA finishes (never leaking slabs!).
            tokio::spawn(async move {
                if let Ok(token) = target
                    .dual
                    .trip_and_drain_peer(&target.peer, &target.rma)
                    .await
                {
                    let _ = target.dual.quarantine.take_with_fence(q_id, &token);
                }
            });
        }
    }
}

struct PeerCircuitEntry {
    state: PeerCircuitState,
    generation: u64,
    /// Generation currently being rebuilt by a live background QP rebuild task (prevents
    /// concurrent rebuild storms while never stranding newer generations after a second drain).
    rebuild_gen: Option<u64>,
}

type DrainOutcome = std::result::Result<QpDrainFenceToken, String>;

/// Dual-mode transport seamlessly switching between an [`RmaBackend`] and [`TcpTransport`]
/// within `< 500 ms` with zero corrupted buffers, leaked windows, or dropped RPCs.
pub struct DualModeTransport {
    tcp: Arc<TcpTransport>,
    rma: Option<Arc<dyn RmaBackend>>,
    quarantine: Arc<RmaQuarantineQueue>,
    config: DualModeConfig,
    peer_states: Mutex<HashMap<EndpointAddr, PeerCircuitEntry>>,
    /// Coalesces concurrent per-peer QP drains so concurrent failover callers ALWAYS wait for
    /// the real hardware `QpDrainFenceToken` before releasing quarantined slabs (`ADR-0004`).
    in_flight_drains: Mutex<HashMap<EndpointAddr, watch::Receiver<Option<DrainOutcome>>>>,
    tcp_fence_epoch: AtomicU64,
    failover_count: AtomicU64,
    rebuild_success_count: AtomicU64,
}

impl DualModeTransport {
    /// Creates a TCP-only [`DualModeTransport`] (no RDMA backend).
    pub fn tcp_only(tcp: Arc<TcpTransport>, config: DualModeConfig) -> Arc<Self> {
        Arc::new(Self {
            tcp,
            rma: None,
            quarantine: Arc::new(RmaQuarantineQueue::new()),
            config,
            peer_states: Mutex::new(HashMap::new()),
            in_flight_drains: Mutex::new(HashMap::new()),
            tcp_fence_epoch: AtomicU64::new(1),
            failover_count: AtomicU64::new(0),
            rebuild_success_count: AtomicU64::new(0),
        })
    }

    /// Creates a dual-mode [`DualModeTransport`] combining `rma` primary with `tcp` fallback.
    pub fn with_rma(
        tcp: Arc<TcpTransport>,
        rma: Arc<dyn RmaBackend>,
        config: DualModeConfig,
    ) -> Arc<Self> {
        Arc::new(Self {
            tcp,
            rma: Some(rma),
            quarantine: Arc::new(RmaQuarantineQueue::new()),
            config,
            peer_states: Mutex::new(HashMap::new()),
            in_flight_drains: Mutex::new(HashMap::new()),
            tcp_fence_epoch: AtomicU64::new(1),
            failover_count: AtomicU64::new(0),
            rebuild_success_count: AtomicU64::new(0),
        })
    }

    #[inline]
    pub fn tcp(&self) -> &Arc<TcpTransport> {
        &self.tcp
    }

    #[inline]
    pub fn quarantine(&self) -> &Arc<RmaQuarantineQueue> {
        &self.quarantine
    }

    pub fn peer_state(&self, peer: &EndpointAddr) -> PeerCircuitState {
        if self.rma.is_none() {
            return PeerCircuitState::TcpFallback;
        }
        self.peer_states
            .lock()
            .get(peer)
            .map_or(PeerCircuitState::RdmaHealthy, |e| e.state)
    }

    pub fn failover_count(&self) -> u64 {
        self.failover_count.load(Ordering::Relaxed)
    }

    pub fn rebuild_success_count(&self) -> u64 {
        self.rebuild_success_count.load(Ordering::Relaxed)
    }

    /// Drains BOTH the peer's RDMA QP (if an `RmaBackend` is attached) AND its TCP `BulkData`
    /// reader task before returning an unforgeable [`QpDrainFenceToken`] proving zero in-flight
    /// remote DMA or TCP bulk writes remain for `peer` (`ADR-0004`).
    ///
    /// Callers MUST place timed-out slabs into their quarantine queue and capture the pre-drain
    /// watermark **before** invoking this method.
    pub async fn request_qp_drain_fence(
        self: &Arc<Self>,
        peer: &EndpointAddr,
    ) -> Result<QpDrainFenceToken> {
        if let Some(ref rma) = self.rma {
            let token = self.trip_and_drain_peer(peer, rma).await?;
            self.tcp.drop_and_drain_peer(peer).await;
            Ok(token)
        } else {
            self.tcp.drop_and_drain_peer(peer).await;
            let epoch = self.tcp_fence_epoch.fetch_add(1, Ordering::AcqRel);
            Ok(QpDrainFenceToken::mint_after_drain(peer.clone(), epoch, 0))
        }
    }

    /// Sends a control RPC (no client RMA buffer attached) with automatic `< 500 ms` failover.
    pub async fn call_rpc(
        self: &Arc<Self>,
        peer: &EndpointAddr,
        mut header: WireFrameHeader,
        payload: Bytes,
    ) -> Result<Bytes> {
        if header.request_id == 0 {
            header.request_id = self.tcp.next_request_id();
        }
        let Some(ref rma) = self.rma else {
            return self
                .tcp
                .call_rpc_frame(peer, header, payload, self.config.tcp_rpc_timeout)
                .await;
        };

        if self.peer_state(peer) == PeerCircuitState::RdmaHealthy {
            match tokio::time::timeout(
                self.config.rdma_rpc_timeout,
                rma.call_rpc(peer, header, payload.clone()),
            )
            .await
            {
                Ok(Ok(resp)) => return Ok(resp),
                Ok(Err(err)) if !is_transport_failover_error(&err) => return Err(err),
                Ok(Err(_)) | Err(_) => {
                    self.trip_and_drain_peer(peer, rma).await?;
                }
            }
        }

        header.flags |= WIRE_FLAG_TCP_FALLBACK;
        self.tcp
            .call_rpc_frame(peer, header, payload, self.config.tcp_rpc_timeout)
            .await
    }

    /// Executes an RPC accompanied by a client-exported RMA buffer (`WriteOnly` or `ReadOnly`)
    /// with cancellation-safe buffer revocation and `< 500 ms` `QpDrainFenceToken` failover.
    pub async fn call_rpc_with_rma<F>(
        self: &Arc<Self>,
        peer: &EndpointAddr,
        mut header: WireFrameHeader,
        owner: RmaBufferOwner,
        logical_len: u32,
        build_payload: F,
    ) -> Result<(Bytes, RmaBufferOwner)>
    where
        F: Fn(RmaWindowDesc) -> Result<Bytes>,
    {
        if header.request_id == 0 {
            header.request_id = self.tcp.next_request_id();
        }
        self.tcp.ensure_bulk_lane(peer).await?;

        let Some(ref rma) = self.rma else {
            return self
                .call_via_tcp_with_rma(peer, header, owner, logical_len, &build_payload)
                .await;
        };

        if self.peer_state(peer) == PeerCircuitState::RdmaHealthy {
            let desc = self.tcp.rma_registry().export_owner(owner, logical_len)?;
            let mut guard = ExportCancelGuard::new(Arc::clone(self.tcp.rma_registry()), desc.rkey);
            // Build payload BEFORE arming quarantine so serialization errors revoke cleanly without
            // leaving buffers in `RmaQuarantineQueue`.
            let payload = build_payload(desc)?;
            guard.arm_quarantine(Arc::clone(self), Arc::clone(rma), peer.clone());

            match tokio::time::timeout(
                self.config.rdma_rpc_timeout,
                rma.call_rpc(peer, header, payload),
            )
            .await
            {
                Ok(Ok(resp)) => {
                    let returned = guard.take_revoked().ok_or_else(|| {
                        ZulufsError::Codec("RMA buffer unexpectedly missing from registry".into())
                    })?;
                    return Ok((resp, returned));
                }
                Ok(Err(err)) if !is_transport_failover_error(&err) => {
                    let _ = guard.take_revoked();
                    return Err(err);
                }
                Ok(Err(_)) | Err(_) => {
                    let revoked = guard.take_revoked().ok_or_else(|| {
                        ZulufsError::Codec("RMA buffer missing during failover quarantine".into())
                    })?;
                    let q_id = self.quarantine.quarantine(peer.clone(), revoked);
                    // Guard `q_id` across `.await` so caller cancellation during `trip_and_drain_peer`
                    // still releases the pinned slab once the detached hardware QP drain finishes!
                    struct QuarantineCancelGuard {
                        transport: Arc<DualModeTransport>,
                        rma: Arc<dyn RmaBackend>,
                        peer: EndpointAddr,
                        q_id: u64,
                        armed: bool,
                    }
                    impl Drop for QuarantineCancelGuard {
                        fn drop(&mut self) {
                            if !self.armed {
                                return;
                            }
                            let transport = Arc::clone(&self.transport);
                            let rma = Arc::clone(&self.rma);
                            let peer = self.peer.clone();
                            let q_id = self.q_id;
                            tokio::spawn(async move {
                                if let Ok(token) = transport.trip_and_drain_peer(&peer, &rma).await
                                {
                                    let _ = transport.quarantine.take_with_fence(q_id, &token);
                                }
                            });
                        }
                    }
                    let mut q_guard = QuarantineCancelGuard {
                        transport: Arc::clone(self),
                        rma: Arc::clone(rma),
                        peer: peer.clone(),
                        q_id,
                        armed: true,
                    };
                    let drain_res = self.trip_and_drain_peer(peer, rma).await;
                    q_guard.armed = false;
                    let token = drain_res?;
                    let recovered_owner = self
                        .quarantine
                        .take_with_fence(q_id, &token)?
                        .ok_or_else(|| {
                            ZulufsError::Codec("quarantined RMA buffer lost after fence".into())
                        })?;
                    header.flags |= WIRE_FLAG_TCP_FALLBACK;
                    return self
                        .call_via_tcp_with_rma(
                            peer,
                            header,
                            recovered_owner,
                            logical_len,
                            &build_payload,
                        )
                        .await;
                }
            }
        }

        header.flags |= WIRE_FLAG_TCP_FALLBACK;
        self.call_via_tcp_with_rma(peer, header, owner, logical_len, &build_payload)
            .await
    }

    async fn call_via_tcp_with_rma<F>(
        self: &Arc<Self>,
        peer: &EndpointAddr,
        header: WireFrameHeader,
        owner: RmaBufferOwner,
        logical_len: u32,
        build_payload: &F,
    ) -> Result<(Bytes, RmaBufferOwner)>
    where
        F: Fn(RmaWindowDesc) -> Result<Bytes>,
    {
        let desc = self.tcp.rma_registry().export_owner(owner, logical_len)?;
        let mut guard = ExportCancelGuard::new(Arc::clone(self.tcp.rma_registry()), desc.rkey);
        let payload = build_payload(desc)?;
        let res = self
            .tcp
            .call_rpc_frame(peer, header, payload, self.config.tcp_rpc_timeout)
            .await;
        let returned = guard.take_revoked();
        match (res, returned) {
            (Ok(resp), Some(buf)) => Ok((resp, buf)),
            (Ok(_), None) => Err(ZulufsError::Codec(
                "TCP RMA buffer missing from registry on completion".into(),
            )),
            (Err(e), _) => Err(e),
        }
    }

    async fn trip_and_drain_peer(
        self: &Arc<Self>,
        peer: &EndpointAddr,
        rma: &Arc<dyn RmaBackend>,
    ) -> Result<QpDrainFenceToken> {
        // Coalesce concurrent drains for `peer` and execute the hardware QP drain inside a
        // detached task so caller cancellation can NEVER abort an in-flight drain or leave
        // `PeerCircuitState::FailingOver` permanently wedged (`R3 P1-1`).
        let mut rx = {
            let mut map = self.in_flight_drains.lock();
            if let Some(rx) = map.get(peer) {
                rx.clone()
            } else {
                let (tx, rx) = watch::channel(None);
                map.insert(peer.clone(), rx.clone());
                let this = Arc::clone(self);
                let peer_owned = peer.clone();
                let rma_owned = Arc::clone(rma);
                tokio::spawn(async move {
                    this.execute_primary_drain(&peer_owned, &rma_owned, tx)
                        .await;
                });
                rx
            }
        };
        let _ = rx.wait_for(|opt| opt.is_some()).await;
        match rx.borrow().as_ref() {
            Some(Ok(tok)) => Ok(tok.clone()),
            Some(Err(msg)) => Err(ZulufsError::TransportClosed(msg.clone())),
            None => Err(ZulufsError::TransportClosed(
                "in-flight QP drain cancelled before completion".into(),
            )),
        }
    }

    async fn execute_primary_drain(
        self: &Arc<Self>,
        peer: &EndpointAddr,
        rma: &Arc<dyn RmaBackend>,
        tx: watch::Sender<Option<DrainOutcome>>,
    ) {
        let trip_gen = {
            let mut states = self.peer_states.lock();
            let entry = states.entry(peer.clone()).or_insert(PeerCircuitEntry {
                state: PeerCircuitState::RdmaHealthy,
                generation: 0,
                rebuild_gen: None,
            });
            if entry.state == PeerCircuitState::RdmaHealthy {
                self.failover_count.fetch_add(1, Ordering::Relaxed);
            }
            entry.generation = entry.generation.saturating_add(1);
            entry.state = PeerCircuitState::FailingOver;
            entry.generation
        };

        let drain_res = rma.drain_and_fence_qp(peer).await;
        self.in_flight_drains.lock().remove(peer);

        // Always exit `FailingOver` into `TcpFallback` and schedule background QP rebuild on
        // BOTH success and error so the peer is never permanently wedged!
        let should_spawn = {
            let mut states = self.peer_states.lock();
            let entry = states.entry(peer.clone()).or_insert(PeerCircuitEntry {
                state: PeerCircuitState::TcpFallback,
                generation: trip_gen,
                rebuild_gen: None,
            });
            if entry.generation == trip_gen {
                entry.state = PeerCircuitState::TcpFallback;
            }
            if entry.generation == trip_gen
                && entry.state == PeerCircuitState::TcpFallback
                && entry.rebuild_gen != Some(trip_gen)
            {
                entry.rebuild_gen = Some(trip_gen);
                true
            } else {
                false
            }
        };
        if should_spawn {
            self.spawn_background_qp_rebuild(peer.clone(), Arc::clone(rma), trip_gen);
        }

        match drain_res {
            Ok(token) => {
                let _ = tx.send(Some(Ok(token)));
            }
            Err(err) => {
                let _ = tx.send(Some(Err(err.to_string())));
            }
        }
    }

    fn spawn_background_qp_rebuild(
        self: &Arc<Self>,
        peer: EndpointAddr,
        rma: Arc<dyn RmaBackend>,
        expected_gen: u64,
    ) {
        let this = Arc::clone(self);
        let base_interval = this.config.rebuild_interval.max(Duration::from_millis(20));
        let max_interval = Duration::from_secs(5);
        tokio::spawn(async move {
            let mut delay = base_interval;
            loop {
                tokio::time::sleep(delay).await;
                let still_fallback = {
                    let states = this.peer_states.lock();
                    states.get(&peer).is_some_and(|e| {
                        e.generation == expected_gen && e.state == PeerCircuitState::TcpFallback
                    })
                };
                if !still_fallback {
                    let mut states = this.peer_states.lock();
                    if let Some(e) = states.get_mut(&peer)
                        && e.rebuild_gen == Some(expected_gen)
                    {
                        e.rebuild_gen = None;
                    }
                    return;
                }
                if rma.rebuild_qp(&peer).await.is_ok() {
                    let mut states = this.peer_states.lock();
                    if let Some(e) = states.get_mut(&peer) {
                        if e.generation == expected_gen && e.state == PeerCircuitState::TcpFallback
                        {
                            e.state = PeerCircuitState::RdmaHealthy;
                            e.rebuild_gen = None;
                            this.rebuild_success_count.fetch_add(1, Ordering::Relaxed);
                            return;
                        }
                        if e.rebuild_gen == Some(expected_gen) {
                            e.rebuild_gen = None;
                        }
                        if e.generation != expected_gen {
                            return;
                        }
                    } else {
                        return;
                    }
                }
                delay = delay.saturating_mul(2).min(max_interval);
            }
        });
    }
}

fn is_transport_failover_error(err: &ZulufsError) -> bool {
    matches!(
        err,
        ZulufsError::TransportClosed(_) | ZulufsError::RdmaUnavailable(_) | ZulufsError::Io(_)
    )
}
