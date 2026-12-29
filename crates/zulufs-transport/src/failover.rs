//! Dual-mode RDMA + TCP transport with `< 500 ms` circuit-breaker failover,
//! cancellation-safe [`RmaQuarantineQueue`] buffer guards, coalesced `QpDrainFenceToken` release,
//! identical `(client_instance_id, request_id)` `WIRE_FLAG_TCP_FALLBACK` TCP replay,
//! and unbounded exponential-backoff background QP rebuild (`ADR-0004`).

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::{Notify, watch};
use zulufs_common::{
    Result, RmaWindowDesc, TargetId, WIRE_FLAG_RDMA_RKEY, WIRE_FLAG_TCP_FALLBACK, WireFrameHeader,
    ZulufsError,
};
use zulufs_io::AlignedBufferPool;

use crate::rdma::{RdmaMrRole, RdmaTransport};
use crate::tcp::TcpTransport;
use crate::traits::{
    EndpointAddr, ExportedRmaRegistry, QpDrainFenceToken, RegisteredDmaRegion, RmaBackend,
    RmaBufferOwner, RmaQuarantineQueue, UnregisteredExternalRegion,
};

/// Default client-side RDMA RPC timeout before tripping the `< 500 ms` circuit breaker (`350 ms`,
/// leaving headroom above nested `Head -> Mid -> Tail` `200 ms` peer hop timeouts).
pub const DEFAULT_RDMA_RPC_TIMEOUT: Duration = Duration::from_millis(350);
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
            let unfenced_id = owner
                .external_slice()
                .map(|s| s.record_unfenced_peer(target.peer.clone()));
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
                    && let Ok(Some(recovered)) =
                        target.dual.quarantine.take_with_fence(q_id, &token)
                    && let (Some(uid), Some(slice)) = (unfenced_id, recovered.external_slice())
                {
                    slice.clear_unfenced_peer(uid);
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
    /// Count of in-flight `WIRE_FLAG_TCP_FALLBACK` RPCs currently dispatched to this peer.
    /// Background QP rebuild drains this to `0` while setting `rebuilding = true` so delayed
    /// `WIRE_FLAG_TCP_FALLBACK` frames can never race with `RdmaExchangeQp` (`P0-2`).
    in_flight_fallback: usize,
    rebuilding: bool,
    fallback_notify: Arc<Notify>,
}

impl PeerCircuitEntry {
    fn new(state: PeerCircuitState, generation: u64) -> Self {
        Self {
            state,
            generation,
            rebuild_gen: None,
            in_flight_fallback: 0,
            rebuilding: false,
            fallback_notify: Arc::new(Notify::new()),
        }
    }
}

struct FallbackInFlightGuard {
    dual: Arc<DualModeTransport>,
    peer: EndpointAddr,
}

impl Drop for FallbackInFlightGuard {
    fn drop(&mut self) {
        let notify = {
            let mut states = self.dual.peer_states.lock();
            if let Some(entry) = states.get_mut(&self.peer) {
                entry.in_flight_fallback = entry.in_flight_fallback.saturating_sub(1);
                if entry.in_flight_fallback == 0 {
                    Some(Arc::clone(&entry.fallback_notify))
                } else {
                    None
                }
            } else {
                None
            }
        };
        if let Some(n) = notify {
            n.notify_waiters();
        }
    }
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

    /// Probes for a local RDMA HCA and builds an RDMA-backed [`DualModeTransport`] over `pool`
    /// (`RdmaTransport` + `TcpTransport` fallback), cleanly falling back to `TcpTransport` when
    /// no RDMA HCA is present or `--features rdma` is not enabled (`ADR-0004`, `ADR-0015`).
    pub fn auto_with_pool(
        tcp: Arc<TcpTransport>,
        pool: &AlignedBufferPool,
        role: RdmaMrRole,
        sender_target_id: Option<TargetId>,
        config: DualModeConfig,
    ) -> Arc<Self> {
        match RdmaTransport::open(
            pool,
            role,
            sender_target_id,
            Arc::clone(&tcp),
            config.rdma_rpc_timeout,
        ) {
            Ok(rdma) => {
                tracing::info!(
                    ?role,
                    "initialized hardware RdmaTransport over AlignedBufferPool"
                );
                Self::with_rma(tcp, rdma, config)
            }
            Err(ZulufsError::RdmaUnavailable(reason)) => {
                tracing::debug!(?role, %reason, "no RDMA HCA available; falling back to TcpTransport");
                Self::tcp_only(tcp, config)
            }
            Err(err) => {
                tracing::warn!(?role, error = %err, "RDMA initialization error; falling back to TcpTransport");
                Self::tcp_only(tcp, config)
            }
        }
    }

    /// Returns `true` if an [`RmaBackend`] (`RdmaTransport` or `SimulatedRdmaBackend`) is attached.
    #[inline]
    pub fn has_rma_backend(&self) -> bool {
        self.rma.is_some()
    }

    /// Returns `true` if a real hardware RDMA backend (`RdmaTransport`) is active.
    #[inline]
    pub fn is_hardware_rdma_enabled(&self) -> bool {
        self.rma.as_ref().is_some_and(|r| r.uses_hardware_rdma())
    }

    /// Configures an optional pre-shared cluster authentication token on the attached
    /// `Peer-Cluster PD` [`RmaBackend`] (`ADR-0015`).
    pub fn set_rdma_cluster_token(&self, token: Option<String>) {
        if let Some(ref rma) = self.rma {
            rma.set_cluster_token(token);
        }
    }

    /// Registers an externally-owned contiguous memory region (such as a per-`USRBIO Session`
    /// `/dev/shm` `ShmRegion` arena) under the attached [`RmaBackend`]'s Protection Domain
    /// (`ibv_reg_mr`), or wraps it in a zero-copy [`UnregisteredExternalRegion`] when running in
    /// TCP-only mode (`ADR-0004`, `ADR-0007`).
    ///
    /// # Safety
    /// Caller must guarantee `[base_ptr .. base_ptr + len)` remains validly mapped for the entire
    /// lifetime of `backing_owner`.
    pub unsafe fn register_external_dma_region<T: Any + Send + Sync + 'static>(
        &self,
        base_ptr: *mut u8,
        len: usize,
        backing_owner: Arc<T>,
    ) -> Result<RegisteredDmaRegion> {
        let backing_owner: Arc<dyn Any + Send + Sync> = backing_owner;
        if let Some(ref rma) = self.rma {
            // SAFETY: Forwarding caller's mapped lifetime invariant for `[base_ptr .. +len)`.
            let reg_opt =
                unsafe { rma.register_external_region(base_ptr, len, Arc::clone(&backing_owner))? };
            if let Some(region) = reg_opt {
                return Ok(RegisteredDmaRegion::new(region, true));
            }
        }
        // SAFETY: Forwarding caller's mapped lifetime invariant for `[base_ptr .. +len)`.
        let fallback = unsafe { UnregisteredExternalRegion::new(base_ptr, len, backing_owner) };
        Ok(RegisteredDmaRegion::new(fallback, false))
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

    /// Acquires an in-flight `WIRE_FLAG_TCP_FALLBACK` permit for `peer`, waiting briefly if a
    /// background QP rebuild is currently in progress. Returns `None` if the peer transitioned
    /// back to [`PeerCircuitState::RdmaHealthy`] while waiting.
    async fn enter_tcp_fallback_rpc(
        self: &Arc<Self>,
        peer: &EndpointAddr,
    ) -> Option<FallbackInFlightGuard> {
        let try_enter = || -> std::result::Result<Option<FallbackInFlightGuard>, Arc<Notify>> {
            let mut states = self.peer_states.lock();
            let entry = states
                .entry(peer.clone())
                .or_insert_with(|| PeerCircuitEntry::new(PeerCircuitState::RdmaHealthy, 0));
            if entry.rebuilding {
                Err(Arc::clone(&entry.fallback_notify))
            } else if entry.state == PeerCircuitState::RdmaHealthy {
                Ok(None)
            } else {
                entry.in_flight_fallback = entry.in_flight_fallback.saturating_add(1);
                Ok(Some(FallbackInFlightGuard {
                    dual: Arc::clone(self),
                    peer: peer.clone(),
                }))
            }
        };
        loop {
            let n = match try_enter() {
                Ok(res) => return res,
                Err(n) => n,
            };
            let mut notified = std::pin::pin!(n.notified());
            notified.as_mut().enable();
            if let Ok(res) = try_enter() {
                return res;
            }
            notified.await;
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

        // Hardware RDMA uses the low-latency `TCP_NODELAY` `Control` lane directly for
        // control-only RPCs (no RMA window attached), avoiding unnecessary QP handshakes
        // against control-only `MetaServer` nodes while keeping bulk RMA QPs strictly for
        // `call_rpc_with_rma` (`ADR-0004`).
        if rma.uses_hardware_rdma() {
            header.flags &= !WIRE_FLAG_RDMA_RKEY;
            return self
                .tcp
                .call_rpc_frame(peer, header, payload, self.config.tcp_rpc_timeout)
                .await;
        }

        loop {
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

            let Some(_fb_guard) = self.enter_tcp_fallback_rpc(peer).await else {
                continue;
            };
            header.flags &= !WIRE_FLAG_RDMA_RKEY;
            header.flags |= WIRE_FLAG_TCP_FALLBACK;
            return self
                .tcp
                .call_rpc_frame(peer, header, payload, self.config.tcp_rpc_timeout)
                .await;
        }
    }

    /// Executes an RPC accompanied by a client-exported RMA buffer (`WriteOnly` or `ReadOnly`)
    /// with cancellation-safe buffer revocation and `< 500 ms` `QpDrainFenceToken` failover.
    pub async fn call_rpc_with_rma<F>(
        self: &Arc<Self>,
        peer: &EndpointAddr,
        mut header: WireFrameHeader,
        mut owner: RmaBufferOwner,
        logical_len: u32,
        build_payload: F,
    ) -> Result<(Bytes, RmaBufferOwner)>
    where
        F: Fn(RmaWindowDesc) -> Result<Bytes>,
    {
        if header.request_id == 0 {
            header.request_id = self.tcp.next_request_id();
        }

        let Some(ref rma) = self.rma else {
            return self
                .call_via_tcp_with_rma(peer, header, owner, logical_len, &build_payload)
                .await;
        };

        loop {
            if self.peer_state(peer) == PeerCircuitState::RdmaHealthy {
                let uses_hw_rdma = rma.uses_hardware_rdma();
                // P0-3: When an external DMA slice has no hardware `ibv_mr->rkey`, route THIS
                // single call over TCP `BulkData` (`WIRE_FLAG_RDMA_RKEY == 0`) WITHOUT setting
                // `WIRE_FLAG_TCP_FALLBACK` so healthy peer RDMA QPs are not fenced!
                if uses_hw_rdma
                    && owner.external_slice().is_some()
                    && owner.external_rdma_rkey().is_none()
                {
                    header.flags &= !WIRE_FLAG_RDMA_RKEY;
                    header.flags &= !WIRE_FLAG_TCP_FALLBACK;
                    return self
                        .call_via_tcp_with_rma(peer, header, owner, logical_len, &build_payload)
                        .await;
                }
                if !uses_hw_rdma {
                    self.tcp.ensure_bulk_lane(peer).await?;
                }
                let hw_rkey_opt = if uses_hw_rdma {
                    rma.resolve_hw_rkey(&owner)?
                } else {
                    None
                };
                if hw_rkey_opt.is_some() {
                    header.flags |= WIRE_FLAG_RDMA_RKEY;
                    header.flags &= !WIRE_FLAG_TCP_FALLBACK;
                } else {
                    header.flags &= !WIRE_FLAG_RDMA_RKEY;
                }
                let reg_desc = self.tcp.rma_registry().export_owner(owner, logical_len)?;
                let wire_desc = RmaWindowDesc {
                    iova: reg_desc.iova,
                    rkey: hw_rkey_opt.unwrap_or(reg_desc.rkey),
                    len: reg_desc.len,
                };
                let mut guard =
                    ExportCancelGuard::new(Arc::clone(self.tcp.rma_registry()), reg_desc.rkey);
                // Build payload BEFORE arming quarantine so serialization errors revoke cleanly
                // without leaving buffers in `RmaQuarantineQueue`.
                let payload = build_payload(wire_desc)?;
                guard.arm_quarantine(Arc::clone(self), Arc::clone(rma), peer.clone());

                match tokio::time::timeout(
                    self.config.rdma_rpc_timeout,
                    rma.call_rpc(peer, header, payload),
                )
                .await
                {
                    Ok(Ok(resp)) => {
                        let returned = guard.take_revoked().ok_or_else(|| {
                            ZulufsError::Codec(
                                "RMA buffer unexpectedly missing from registry".into(),
                            )
                        })?;
                        return Ok((resp, returned));
                    }
                    Ok(Err(err)) if !is_transport_failover_error(&err) => {
                        let _ = guard.take_revoked();
                        return Err(err);
                    }
                    Ok(Err(_)) | Err(_) => {
                        let revoked = guard.take_revoked().ok_or_else(|| {
                            ZulufsError::Codec(
                                "RMA buffer missing during failover quarantine".into(),
                            )
                        })?;
                        let unfenced_id = revoked
                            .external_slice()
                            .map(|s| s.record_unfenced_peer(peer.clone()));
                        let q_id = self.quarantine.quarantine(peer.clone(), revoked);
                        // Guard `q_id` across `.await` so caller cancellation during
                        // `trip_and_drain_peer` still releases the pinned slab once the detached
                        // hardware QP drain finishes!
                        struct QuarantineCancelGuard {
                            transport: Arc<DualModeTransport>,
                            rma: Arc<dyn RmaBackend>,
                            peer: EndpointAddr,
                            q_id: u64,
                            unfenced_id: Option<u64>,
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
                                let unfenced_id = self.unfenced_id;
                                tokio::spawn(async move {
                                    if let Ok(token) =
                                        transport.trip_and_drain_peer(&peer, &rma).await
                                        && let Ok(Some(recovered)) =
                                            transport.quarantine.take_with_fence(q_id, &token)
                                        && let (Some(uid), Some(slice)) =
                                            (unfenced_id, recovered.external_slice())
                                    {
                                        slice.clear_unfenced_peer(uid);
                                    }
                                });
                            }
                        }
                        let mut q_guard = QuarantineCancelGuard {
                            transport: Arc::clone(self),
                            rma: Arc::clone(rma),
                            peer: peer.clone(),
                            q_id,
                            unfenced_id,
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
                        if let (Some(uid), Some(slice)) =
                            (unfenced_id, recovered_owner.external_slice())
                        {
                            slice.clear_unfenced_peer(uid);
                        }
                        owner = recovered_owner;
                    }
                }
            }

            let Some(_fb_guard) = self.enter_tcp_fallback_rpc(peer).await else {
                continue;
            };
            header.flags &= !WIRE_FLAG_RDMA_RKEY;
            header.flags |= WIRE_FLAG_TCP_FALLBACK;
            return self
                .call_via_tcp_with_rma(peer, header, owner, logical_len, &build_payload)
                .await;
        }
    }

    async fn call_via_tcp_with_rma<F>(
        self: &Arc<Self>,
        peer: &EndpointAddr,
        mut header: WireFrameHeader,
        owner: RmaBufferOwner,
        logical_len: u32,
        build_payload: &F,
    ) -> Result<(Bytes, RmaBufferOwner)>
    where
        F: Fn(RmaWindowDesc) -> Result<Bytes>,
    {
        header.flags &= !WIRE_FLAG_RDMA_RKEY;
        self.tcp.ensure_bulk_lane(peer).await?;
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
            let entry = states
                .entry(peer.clone())
                .or_insert_with(|| PeerCircuitEntry::new(PeerCircuitState::RdmaHealthy, 0));
            if entry.state == PeerCircuitState::RdmaHealthy {
                self.failover_count.fetch_add(1, Ordering::Relaxed);
            }
            entry.generation = entry.generation.saturating_add(1);
            entry.state = PeerCircuitState::FailingOver;
            entry.rebuilding = false;
            entry.fallback_notify.notify_waiters();
            entry.generation
        };

        let drain_res = rma.drain_and_fence_qp(peer).await;
        self.in_flight_drains.lock().remove(peer);

        // Always exit `FailingOver` into `TcpFallback` and schedule background QP rebuild on
        // BOTH success and error so the peer is never permanently wedged!
        let should_spawn = {
            let mut states = self.peer_states.lock();
            let entry = states
                .entry(peer.clone())
                .or_insert_with(|| PeerCircuitEntry::new(PeerCircuitState::TcpFallback, trip_gen));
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
                // Wait until all in-flight `WIRE_FLAG_TCP_FALLBACK` RPCs drain to `0`, then gate
                // new fallback dispatches (`rebuilding = true`) across `rma.rebuild_qp` so a
                // delayed `WIRE_FLAG_TCP_FALLBACK` frame can NEVER fence the freshly rebuilt QP!
                let try_acquire_rebuild = || -> std::result::Result<bool, Arc<Notify>> {
                    let mut states = this.peer_states.lock();
                    match states.get_mut(&peer) {
                        Some(e)
                            if e.generation == expected_gen
                                && e.state == PeerCircuitState::TcpFallback =>
                        {
                            if e.in_flight_fallback == 0 {
                                e.rebuilding = true;
                                Ok(true)
                            } else {
                                Err(Arc::clone(&e.fallback_notify))
                            }
                        }
                        Some(e) => {
                            if e.rebuild_gen == Some(expected_gen) {
                                e.rebuild_gen = None;
                            }
                            Ok(false)
                        }
                        None => Ok(false),
                    }
                };
                let acquired_rebuild = loop {
                    let n = match try_acquire_rebuild() {
                        Ok(acquired) => break acquired,
                        Err(n) => n,
                    };
                    let mut notified = std::pin::pin!(n.notified());
                    notified.as_mut().enable();
                    if let Ok(acquired) = try_acquire_rebuild() {
                        break acquired;
                    }
                    notified.await;
                };
                if !acquired_rebuild {
                    return;
                }

                struct RebuildGateGuard {
                    dual: Arc<DualModeTransport>,
                    peer: EndpointAddr,
                    armed: bool,
                }
                impl Drop for RebuildGateGuard {
                    fn drop(&mut self) {
                        if !self.armed {
                            return;
                        }
                        let notify = {
                            let mut states = self.dual.peer_states.lock();
                            if let Some(e) = states.get_mut(&self.peer) {
                                e.rebuilding = false;
                                Some(Arc::clone(&e.fallback_notify))
                            } else {
                                None
                            }
                        };
                        if let Some(n) = notify {
                            n.notify_waiters();
                        }
                    }
                }
                let mut gate_guard = RebuildGateGuard {
                    dual: Arc::clone(&this),
                    peer: peer.clone(),
                    armed: true,
                };

                let rebuild_ok = rma.rebuild_qp(&peer).await.is_ok();
                if rebuild_ok {
                    let notify = {
                        let mut states = this.peer_states.lock();
                        if let Some(e) = states.get_mut(&peer) {
                            e.rebuilding = false;
                            gate_guard.armed = false;
                            let n = Arc::clone(&e.fallback_notify);
                            if e.generation == expected_gen
                                && e.state == PeerCircuitState::TcpFallback
                            {
                                e.state = PeerCircuitState::RdmaHealthy;
                                e.rebuild_gen = None;
                                this.rebuild_success_count.fetch_add(1, Ordering::Relaxed);
                                Some((n, true))
                            } else {
                                if e.rebuild_gen == Some(expected_gen) {
                                    e.rebuild_gen = None;
                                }
                                Some((n, e.generation != expected_gen))
                            }
                        } else {
                            gate_guard.armed = false;
                            None
                        }
                    };
                    drop(gate_guard);
                    if let Some((n, should_return)) = notify {
                        n.notify_waiters();
                        if should_return {
                            return;
                        }
                    } else {
                        return;
                    }
                } else {
                    drop(gate_guard);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn fallback_waiters_and_rebuild_gate_never_miss_notifications() {
        let dual = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
        let peer = EndpointAddr::from("127.0.0.1:9999");

        tokio::time::timeout(Duration::from_secs(5), async {
            for round in 0..200u64 {
                // Phase 1: enter_tcp_fallback_rpc racing against rebuilding = true -> false.
                let notify = {
                    let mut states = dual.peer_states.lock();
                    let entry = states
                        .entry(peer.clone())
                        .or_insert_with(|| PeerCircuitEntry::new(PeerCircuitState::TcpFallback, 1));
                    entry.state = PeerCircuitState::TcpFallback;
                    entry.generation = 1;
                    entry.in_flight_fallback = 0;
                    entry.rebuilding = true;
                    Arc::clone(&entry.fallback_notify)
                };
                let dual_w = Arc::clone(&dual);
                let peer_w = peer.clone();
                let waiter =
                    tokio::spawn(async move { dual_w.enter_tcp_fallback_rpc(&peer_w).await });

                let dual_r = Arc::clone(&dual);
                let peer_r = peer.clone();
                let stay_fallback = round.is_multiple_of(2);
                let clearer = tokio::spawn(async move {
                    tokio::task::yield_now().await;
                    {
                        let mut states = dual_r.peer_states.lock();
                        if let Some(e) = states.get_mut(&peer_r) {
                            e.rebuilding = false;
                            if !stay_fallback {
                                e.state = PeerCircuitState::RdmaHealthy;
                            }
                        }
                    }
                    notify.notify_waiters();
                });

                let (wait_res, clear_res) = tokio::join!(waiter, clearer);
                clear_res.unwrap();
                let guard = wait_res.unwrap();
                if stay_fallback {
                    assert!(guard.is_some(), "expected fallback guard on round {round}");
                    drop(guard);
                } else {
                    assert!(
                        guard.is_none(),
                        "expected RdmaHealthy None on round {round}"
                    );
                }

                // Phase 2: rebuild waiter racing against concurrent FallbackInFlightGuard drops.
                {
                    let mut states = dual.peer_states.lock();
                    let entry = states.get_mut(&peer).expect("peer entry exists");
                    entry.state = PeerCircuitState::TcpFallback;
                    entry.generation = round + 2;
                    entry.rebuilding = false;
                    entry.in_flight_fallback = 2;
                }
                let g1 = FallbackInFlightGuard {
                    dual: Arc::clone(&dual),
                    peer: peer.clone(),
                };
                let g2 = FallbackInFlightGuard {
                    dual: Arc::clone(&dual),
                    peer: peer.clone(),
                };
                let dual_b = Arc::clone(&dual);
                let peer_b = peer.clone();
                let expected_gen = round + 2;
                let rebuilder = tokio::spawn(async move {
                    let try_acq = || -> std::result::Result<bool, Arc<Notify>> {
                        let mut states = dual_b.peer_states.lock();
                        match states.get_mut(&peer_b) {
                            Some(e)
                                if e.generation == expected_gen
                                    && e.state == PeerCircuitState::TcpFallback =>
                            {
                                if e.in_flight_fallback == 0 {
                                    e.rebuilding = true;
                                    Ok(true)
                                } else {
                                    Err(Arc::clone(&e.fallback_notify))
                                }
                            }
                            _ => Ok(false),
                        }
                    };
                    loop {
                        let n = match try_acq() {
                            Ok(v) => return v,
                            Err(n) => n,
                        };
                        let mut notified = std::pin::pin!(n.notified());
                        notified.as_mut().enable();
                        if let Ok(v) = try_acq() {
                            return v;
                        }
                        notified.await;
                    }
                });
                let d1 = tokio::spawn(async move {
                    tokio::task::yield_now().await;
                    drop(g1);
                });
                let d2 = tokio::spawn(async move {
                    tokio::task::yield_now().await;
                    drop(g2);
                });
                let (rb_res, d1_res, d2_res) = tokio::join!(rebuilder, d1, d2);
                d1_res.unwrap();
                d2_res.unwrap();
                assert!(rb_res.unwrap(), "rebuild waiter must wake on round {round}");
                let mut states = dual.peer_states.lock();
                if let Some(e) = states.get_mut(&peer) {
                    e.rebuilding = false;
                }
            }
        })
        .await
        .expect("fallback_waiters_and_rebuild_gate_never_miss_notifications timed out");
    }
}
