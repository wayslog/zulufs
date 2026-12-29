//! RDMA one-sided verbs layer (`rdma-mummy-sys` on Linux `feature = "rdma"`) plus
//! deterministic cross-platform [`SimulatedRdmaBackend`] for `< 500 ms` circuit-breaker
//! and `QpDrainFenceToken` failover testing on both macOS and Linux.

#[cfg(all(target_os = "linux", feature = "rdma"))]
pub mod context;
#[cfg(all(target_os = "linux", feature = "rdma"))]
pub mod one_sided;
#[cfg(all(target_os = "linux", feature = "rdma"))]
pub mod qp_pool;
pub mod transport;

use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use zulufs_common::{Result, WireFrameHeader, ZulufsError};

pub use transport::{RdmaDualPdServer, RdmaTransport};

use crate::tcp::TcpTransport;
use crate::traits::{EndpointAddr, ExternalDmaRegion, QpDrainFenceToken, RmaBackend};

/// Access policy role when registering `AlignedBufferPool` Super-Regions as `ibv_mr`s
/// (`ADR-0004`, `ADR-0015`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RdmaMrRole {
    /// Storage Server `Client-Facing PD`: `IBV_ACCESS_LOCAL_WRITE` ONLY — never exposes internal
    /// `rkey` over the wire to clients (`ADR-0004`, `ADR-0015`)!
    StorageServer,
    /// Storage Server `Peer-Cluster PD`: `IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ |
    /// IBV_ACCESS_REMOTE_WRITE` bound exclusively to storage-to-storage QPs for inter-replica
    /// CRAQ forwarding and peer hydration (`ADR-0015`).
    StoragePeer,
    /// Client / Mount Daemon: `IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_WRITE`.
    Client,
}

impl RdmaMrRole {
    /// Returns `true` if this role permits exporting remote `rkey`s (`Client` or `StoragePeer`).
    #[inline]
    pub const fn allows_remote_rkey(self) -> bool {
        matches!(self, Self::Client | Self::StoragePeer)
    }
}

#[cfg(not(all(target_os = "linux", feature = "rdma")))]
pub fn probe_rdma_available() -> Result<()> {
    Err(ZulufsError::RdmaUnavailable(
        "RDMA feature is only compiled on Linux with `--features rdma`".into(),
    ))
}

#[cfg(all(target_os = "linux", feature = "rdma"))]
pub fn probe_rdma_available() -> Result<()> {
    context::probe_rdma_devices().map(|_| ())
}

#[derive(Debug, Clone)]
struct SimPeerFault {
    blackhole: bool,
    injected_latency: Duration,
    fail_immediate: bool,
    in_flight_wcs: usize,
    fence_epoch: u64,
    qp_drained_count: u64,
}

impl Default for SimPeerFault {
    fn default() -> Self {
        Self {
            blackhole: false,
            injected_latency: Duration::ZERO,
            fail_immediate: false,
            in_flight_wcs: 0,
            fence_epoch: 0,
            qp_drained_count: 0,
        }
    }
}

struct SimExternalMr {
    base_ptr: *mut u8,
    len: usize,
    rkey: u32,
    lkey: u32,
    live_counter: Arc<AtomicUsize>,
    _backing_owner: Arc<dyn Any + Send + Sync>,
}

// SAFETY: `_backing_owner` pins the underlying memory for the entire lifetime of `SimExternalMr`.
unsafe impl Send for SimExternalMr {}
// SAFETY: Shared inspection of pointer/keys is thread-safe; data access uses volatile ops.
unsafe impl Sync for SimExternalMr {}

impl ExternalDmaRegion for SimExternalMr {
    #[inline]
    fn base_ptr(&self) -> *mut u8 {
        self.base_ptr
    }

    #[inline]
    fn len(&self) -> usize {
        self.len
    }

    #[inline]
    fn rdma_rkey(&self) -> Option<u32> {
        Some(self.rkey)
    }

    #[inline]
    fn rdma_lkey(&self) -> Option<u32> {
        Some(self.lkey)
    }
}

impl Drop for SimExternalMr {
    fn drop(&mut self) {
        self.live_counter.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Deterministic fault-injectable [`RmaBackend`] backed by a live [`TcpTransport`] for data
/// delivery when healthy, enabling exact `< 500 ms` `ERR -> drain WCs -> RESET -> QpDrainFenceToken`
/// failover and per-session `/dev/shm` `ibv_reg_mr` lifecycle verification on both macOS and Linux CI.
pub struct SimulatedRdmaBackend {
    inner_tcp: Arc<TcpTransport>,
    rpc_timeout: Duration,
    drain_delay: Duration,
    peers: Mutex<HashMap<EndpointAddr, SimPeerFault>>,
    total_fences: AtomicU64,
    total_rebuilds: AtomicU64,
    rebuild_allowed: AtomicBool,
    next_sim_rkey: AtomicU32,
    live_external_mrs: Arc<AtomicUsize>,
    total_external_mr_registrations: AtomicU64,
}

impl SimulatedRdmaBackend {
    pub fn new(inner_tcp: Arc<TcpTransport>, rpc_timeout: Duration) -> Arc<Self> {
        Arc::new(Self {
            inner_tcp,
            rpc_timeout,
            drain_delay: Duration::from_millis(5),
            peers: Mutex::new(HashMap::new()),
            total_fences: AtomicU64::new(0),
            total_rebuilds: AtomicU64::new(0),
            rebuild_allowed: AtomicBool::new(true),
            next_sim_rkey: AtomicU32::new(0x1000_0001),
            live_external_mrs: Arc::new(AtomicUsize::new(0)),
            total_external_mr_registrations: AtomicU64::new(0),
        })
    }

    /// Number of currently pinned external `ibv_mr`s (e.g., active + pre-warmed `/dev/shm` arenas).
    pub fn registered_external_mr_count(&self) -> usize {
        self.live_external_mrs.load(Ordering::Acquire)
    }

    /// Monotonic count of all external `ibv_reg_mr` calls executed on this backend.
    pub fn total_external_mr_registrations(&self) -> u64 {
        self.total_external_mr_registrations.load(Ordering::Acquire)
    }

    /// Injects a link blackhole (dropped replies / stalled CQEs) for `peer`.
    pub fn inject_blackhole(&self, peer: &EndpointAddr, blackhole: bool) {
        let mut peers = self.peers.lock();
        let st = peers.entry(peer.clone()).or_default();
        st.blackhole = blackhole;
        if blackhole {
            st.in_flight_wcs = st.in_flight_wcs.saturating_add(1);
        }
    }

    /// Injects an immediate QP transport error (`IBV_WC_RETRY_EXC_ERR`) for `peer`.
    pub fn inject_immediate_error(&self, peer: &EndpointAddr, fail: bool) {
        let mut peers = self.peers.lock();
        peers.entry(peer.clone()).or_default().fail_immediate = fail;
    }

    /// Injects artificial RDMA latency for `peer`.
    pub fn inject_latency(&self, peer: &EndpointAddr, latency: Duration) {
        let mut peers = self.peers.lock();
        peers.entry(peer.clone()).or_default().injected_latency = latency;
    }

    /// Controls whether background QP rebuild succeeds (simulating persistent NIC down vs recovered).
    pub fn set_rebuild_allowed(&self, allowed: bool) {
        self.rebuild_allowed.store(allowed, Ordering::Relaxed);
    }

    pub fn total_fences(&self) -> u64 {
        self.total_fences.load(Ordering::Relaxed)
    }

    pub fn total_rebuilds(&self) -> u64 {
        self.total_rebuilds.load(Ordering::Relaxed)
    }
}

impl RmaBackend for SimulatedRdmaBackend {
    fn call_rpc(
        &self,
        peer: &EndpointAddr,
        header: WireFrameHeader,
        payload: Bytes,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
        let peer = peer.clone();
        Box::pin(async move {
            let (blackhole, fail_immediate, latency) = {
                let mut guard = self.peers.lock();
                let st = guard.entry(peer.clone()).or_default();
                st.in_flight_wcs = st.in_flight_wcs.saturating_add(1);
                (st.blackhole, st.fail_immediate, st.injected_latency)
            };

            if fail_immediate {
                return Err(ZulufsError::TransportClosed(format!(
                    "simulated RDMA IBV_WC_RETRY_EXC_ERR to {peer}"
                )));
            }
            if !latency.is_zero() {
                tokio::time::sleep(latency).await;
            }
            if blackhole {
                // Stall until caller's circuit-breaker timeout trips.
                tokio::time::sleep(self.rpc_timeout.saturating_mul(4)).await;
                return Err(ZulufsError::TransportClosed(format!(
                    "simulated RDMA blackhole timeout to {peer}"
                )));
            }

            let res = self
                .inner_tcp
                .call_rpc_frame(&peer, header, payload, self.rpc_timeout)
                .await;
            let mut guard = self.peers.lock();
            if let Some(st) = guard.get_mut(&peer) {
                st.in_flight_wcs = st.in_flight_wcs.saturating_sub(1);
            }
            res
        })
    }

    fn drain_and_fence_qp(
        &self,
        peer: &EndpointAddr,
    ) -> Pin<Box<dyn Future<Output = Result<QpDrainFenceToken>> + Send + '_>> {
        let peer = peer.clone();
        Box::pin(async move {
            // Simulate IBV_QPS_ERR transition + draining all flush-with-error WCs + IBV_QPS_RESET.
            if !self.drain_delay.is_zero() {
                tokio::time::sleep(self.drain_delay).await;
            }
            let (epoch, drained) = {
                let mut guard = self.peers.lock();
                let st = guard.entry(peer.clone()).or_default();
                let drained = st.in_flight_wcs;
                st.in_flight_wcs = 0;
                st.fence_epoch = st.fence_epoch.saturating_add(1);
                st.qp_drained_count = st.qp_drained_count.saturating_add(1);
                (st.fence_epoch, drained)
            };
            self.total_fences.fetch_add(1, Ordering::Relaxed);
            Ok(QpDrainFenceToken::mint_after_drain(peer, epoch, drained))
        })
    }

    fn rebuild_qp(
        &self,
        peer: &EndpointAddr,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let peer = peer.clone();
        Box::pin(async move {
            if !self.rebuild_allowed.load(Ordering::Relaxed) {
                return Err(ZulufsError::RdmaUnavailable(format!(
                    "simulated RDMA link still down for {peer}"
                )));
            }
            let (blackhole, fail_immediate) = {
                let guard = self.peers.lock();
                guard
                    .get(&peer)
                    .map_or((false, false), |s| (s.blackhole, s.fail_immediate))
            };
            if blackhole || fail_immediate {
                return Err(ZulufsError::RdmaUnavailable(format!(
                    "simulated RDMA peer {peer} still faulted"
                )));
            }
            self.total_rebuilds.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
    }

    fn is_peer_healthy(&self, peer: &EndpointAddr) -> bool {
        let guard = self.peers.lock();
        guard
            .get(peer)
            .is_none_or(|s| !s.blackhole && !s.fail_immediate)
    }

    unsafe fn register_external_region(
        &self,
        base_ptr: *mut u8,
        len: usize,
        backing_owner: Arc<dyn Any + Send + Sync>,
    ) -> Result<Option<Arc<dyn ExternalDmaRegion>>> {
        if base_ptr.is_null() || len == 0 {
            return Err(ZulufsError::InvalidArgument(
                "cannot register null or zero-length simulated RDMA MR".into(),
            ));
        }
        let rkey = self.next_sim_rkey.fetch_add(1, Ordering::Relaxed);
        let lkey = rkey ^ 0x4000_0000;
        self.live_external_mrs.fetch_add(1, Ordering::AcqRel);
        self.total_external_mr_registrations
            .fetch_add(1, Ordering::AcqRel);
        let mr: Arc<dyn ExternalDmaRegion> = Arc::new(SimExternalMr {
            base_ptr,
            len,
            rkey,
            lkey,
            live_counter: Arc::clone(&self.live_external_mrs),
            _backing_owner: backing_owner,
        });
        Ok(Some(mr))
    }
}
