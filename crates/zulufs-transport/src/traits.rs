//! Core transport traits, revocable RMA window registry, quarantine queue, and QP drain fence token.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use bytes::Bytes;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use zulufs_common::{ChainEpoch, ChainId, Result, RmaWindowDesc, WireFrameHeader, ZulufsError};
use zulufs_io::{FixedBufMut, FixedBufSlice};

/// Network endpoint address (`"host:port"`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EndpointAddr(pub String);

impl EndpointAddr {
    #[inline]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<String> for EndpointAddr {
    fn from(s: String) -> Self {
        Self(s)
    }
}

impl From<&str> for EndpointAddr {
    fn from(s: &str) -> Self {
        Self(s.to_owned())
    }
}

impl From<SocketAddr> for EndpointAddr {
    fn from(addr: SocketAddr) -> Self {
        Self(addr.to_string())
    }
}

impl fmt::Display for EndpointAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Physical transport lane separating low-latency control RPCs from bulk RMA streams (`ADR-0004`).
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TransportLane {
    /// `< 16 KiB` hot control/meta/consensus RPCs (zero HoL behind bulk transfers; max frame `4 MiB`).
    Control = 1,
    /// `>= 64 KiB` server-initiated one-sided RMA bulk data stream.
    BulkData = 2,
}

impl TransportLane {
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Control),
            2 => Some(Self::BulkData),
            _ => None,
        }
    }
}

/// Unforgeable fence token minted ONLY after a broken RDMA QP transitions
/// `IBV_QPS_ERR -> drain all flush WCs -> IBV_QPS_RESET` (or simulated backend drain).
///
/// Presenting this token to [`RmaQuarantineQueue`] proves zero in-flight HCA DMA can still
/// touch quarantined client buffers (`ADR-0004`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QpDrainFenceToken {
    peer: EndpointAddr,
    fence_epoch: u64,
    drained_wcs: usize,
}

impl QpDrainFenceToken {
    /// Mints a new drain fence token strictly from within `zulufs-transport` after QP drain.
    pub(crate) fn mint_after_drain(
        peer: EndpointAddr,
        fence_epoch: u64,
        drained_wcs: usize,
    ) -> Self {
        Self {
            peer,
            fence_epoch,
            drained_wcs,
        }
    }

    #[inline]
    pub fn peer(&self) -> &EndpointAddr {
        &self.peer
    }

    #[inline]
    pub const fn fence_epoch(&self) -> u64 {
        self.fence_epoch
    }

    #[inline]
    pub const fn drained_wcs(&self) -> usize {
        self.drained_wcs
    }
}

/// Access direction permitted on a client-exported RMA window (`ADR-0004`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RmaAccess {
    /// Client exports read-only source buffer for server-initiated `rma_read_from_remote`.
    ReadOnly,
    /// Client exports write-only destination buffer for server-initiated `rma_write_to_remote`.
    WriteOnly,
}

/// Owned client pinned buffer held by either [`ExportedRmaRegistry`] or [`RmaQuarantineQueue`].
pub enum RmaBufferOwner {
    /// Client-side destination buffer for server `rma_write_to_remote`.
    WriteOnly(FixedBufMut),
    /// Client-side source buffer for server `rma_read_from_remote`.
    ReadOnly(FixedBufSlice),
}

impl RmaBufferOwner {
    #[inline]
    pub fn access(&self) -> RmaAccess {
        match self {
            Self::WriteOnly(_) => RmaAccess::WriteOnly,
            Self::ReadOnly(_) => RmaAccess::ReadOnly,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        match self {
            Self::WriteOnly(b) => b.len(),
            Self::ReadOnly(b) => b.len(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn iova(&self) -> u64 {
        match self {
            Self::WriteOnly(b) => b.as_ptr() as u64,
            Self::ReadOnly(b) => b.as_ptr() as u64,
        }
    }

    #[inline]
    pub fn super_region_id(&self) -> usize {
        match self {
            Self::WriteOnly(b) => usize::from(b.super_region_id()),
            Self::ReadOnly(b) => usize::from(b.super_region_id()),
        }
    }
}

struct RegisteredWindow {
    desc: RmaWindowDesc,
    owner: RmaBufferOwner,
}

/// Bounds-checked, revocable registry of client-exported RMA windows.
///
/// On `TcpTransport`, remote bulk commands validate `(rkey, iova, offset, len, access)` against
/// this registry — **never** dereferencing raw `iova as *mut u8` pointers.
pub struct ExportedRmaRegistry {
    next_rkey: AtomicU32,
    windows: Mutex<HashMap<u32, RegisteredWindow>>,
}

impl Default for ExportedRmaRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ExportedRmaRegistry {
    pub fn new() -> Self {
        Self {
            next_rkey: AtomicU32::new(1),
            windows: Mutex::new(HashMap::new()),
        }
    }

    fn alloc_rkey(&self) -> u32 {
        loop {
            let k = self.next_rkey.fetch_add(1, Ordering::Relaxed);
            if k != 0 {
                return k;
            }
        }
    }

    /// Exports a client write-only buffer (`FixedBufMut`) for server `rma_write_to_remote`.
    pub fn export_write_only(&self, buf: FixedBufMut, logical_len: u32) -> Result<RmaWindowDesc> {
        let len = usize::try_from(logical_len).unwrap_or(usize::MAX);
        if len > buf.len() {
            return Err(ZulufsError::InvalidArgument(format!(
                "RMA write window len {len} exceeds FixedBufMut capacity {}",
                buf.len()
            )));
        }
        let rkey = self.alloc_rkey();
        let desc = RmaWindowDesc {
            iova: buf.as_ptr() as u64,
            rkey,
            len: logical_len,
        };
        self.windows.lock().insert(
            rkey,
            RegisteredWindow {
                desc,
                owner: RmaBufferOwner::WriteOnly(buf),
            },
        );
        Ok(desc)
    }

    /// Exports a client read-only buffer (`FixedBufSlice`) for server `rma_read_from_remote`.
    pub fn export_read_only(&self, buf: FixedBufSlice) -> Result<RmaWindowDesc> {
        let len = u32::try_from(buf.len()).map_err(|_| {
            ZulufsError::InvalidArgument("RMA read window exceeds u32 length".into())
        })?;
        let rkey = self.alloc_rkey();
        let desc = RmaWindowDesc {
            iova: buf.as_ptr() as u64,
            rkey,
            len,
        };
        self.windows.lock().insert(
            rkey,
            RegisteredWindow {
                desc,
                owner: RmaBufferOwner::ReadOnly(buf),
            },
        );
        Ok(desc)
    }

    /// Re-exports an [`RmaBufferOwner`] with a fresh `rkey` (e.g., after quarantine release for TCP replay).
    pub fn export_owner(&self, owner: RmaBufferOwner, logical_len: u32) -> Result<RmaWindowDesc> {
        match owner {
            RmaBufferOwner::WriteOnly(b) => self.export_write_only(b, logical_len),
            RmaBufferOwner::ReadOnly(b) => self.export_read_only(b),
        }
    }

    /// Services a validated server-initiated `rma_write_to_remote` into a client `WriteOnly` window.
    pub fn apply_remote_write(&self, rkey: u32, iova: u64, offset: u32, data: &[u8]) -> Result<()> {
        let mut guard = self.windows.lock();
        let entry = guard.get_mut(&rkey).ok_or_else(|| {
            ZulufsError::InvalidArgument(format!("revoked or unknown RMA window rkey={rkey}"))
        })?;
        if entry.desc.iova != iova {
            return Err(ZulufsError::InvalidArgument(format!(
                "RMA write iova mismatch for rkey={rkey}"
            )));
        }
        let end = (offset as usize)
            .checked_add(data.len())
            .ok_or_else(|| ZulufsError::InvalidArgument("RMA write offset overflow".into()))?;
        if end > entry.desc.len as usize {
            return Err(ZulufsError::InvalidArgument(format!(
                "RMA write out of bounds: end {end} > window len {}",
                entry.desc.len
            )));
        }
        match &mut entry.owner {
            RmaBufferOwner::WriteOnly(buf) => {
                buf[offset as usize..end].copy_from_slice(data);
                Ok(())
            }
            RmaBufferOwner::ReadOnly(_) => Err(ZulufsError::InvalidArgument(format!(
                "RMA write rejected on ReadOnly window rkey={rkey}"
            ))),
        }
    }

    /// Services a validated server-initiated `rma_read_from_remote` from a client `ReadOnly` window.
    pub fn apply_remote_read(&self, rkey: u32, iova: u64, offset: u32, len: u32) -> Result<Bytes> {
        let guard = self.windows.lock();
        let entry = guard.get(&rkey).ok_or_else(|| {
            ZulufsError::InvalidArgument(format!("revoked or unknown RMA window rkey={rkey}"))
        })?;
        if entry.desc.iova != iova {
            return Err(ZulufsError::InvalidArgument(format!(
                "RMA read iova mismatch for rkey={rkey}"
            )));
        }
        let end = (offset as usize)
            .checked_add(len as usize)
            .ok_or_else(|| ZulufsError::InvalidArgument("RMA read offset overflow".into()))?;
        if end > entry.desc.len as usize {
            return Err(ZulufsError::InvalidArgument(format!(
                "RMA read out of bounds: end {end} > window len {}",
                entry.desc.len
            )));
        }
        match &entry.owner {
            RmaBufferOwner::ReadOnly(buf) => Ok(Bytes::copy_from_slice(&buf[offset as usize..end])),
            RmaBufferOwner::WriteOnly(_) => Err(ZulufsError::InvalidArgument(format!(
                "RMA read rejected on WriteOnly window rkey={rkey}"
            ))),
        }
    }

    /// Revokes `rkey` and returns the owned buffer (`WriteOnly` or `ReadOnly`).
    pub fn revoke(&self, rkey: u32) -> Option<RmaBufferOwner> {
        self.windows.lock().remove(&rkey).map(|w| w.owner)
    }

    /// Returns the number of currently exported live RMA windows.
    pub fn active_count(&self) -> usize {
        self.windows.lock().len()
    }
}

struct QuarantinedEntry {
    id: u64,
    peer: EndpointAddr,
    owner: RmaBufferOwner,
}

/// Quarantine queue holding BOTH timed-out `WriteOnly` (`FixedBufMut`) and `ReadOnly`
/// (`FixedBufSlice`) client RMA buffers until a [`QpDrainFenceToken`] proves all HCA DMA
/// completions on the failed QP have drained (`ADR-0004`).
pub struct RmaQuarantineQueue {
    next_id: AtomicU64,
    entries: Mutex<Vec<QuarantinedEntry>>,
}

impl Default for RmaQuarantineQueue {
    fn default() -> Self {
        Self::new()
    }
}

impl RmaQuarantineQueue {
    pub fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            entries: Mutex::new(Vec::new()),
        }
    }

    /// Places a timed-out `WriteOnly` or `ReadOnly` RMA buffer into quarantine.
    pub fn quarantine(&self, peer: EndpointAddr, owner: RmaBufferOwner) -> u64 {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.entries
            .lock()
            .push(QuarantinedEntry { id, peer, owner });
        id
    }

    /// Releases a specific quarantined buffer ONLY when presented with a matching [`QpDrainFenceToken`].
    pub fn take_with_fence(
        &self,
        id: u64,
        token: &QpDrainFenceToken,
    ) -> Result<Option<RmaBufferOwner>> {
        let mut entries = self.entries.lock();
        if let Some(pos) = entries.iter().position(|e| e.id == id) {
            if &entries[pos].peer != token.peer() {
                return Err(ZulufsError::InvalidArgument(format!(
                    "QpDrainFenceToken peer mismatch: token for {}, buffer for {}",
                    token.peer(),
                    entries[pos].peer
                )));
            }
            return Ok(Some(entries.swap_remove(pos).owner));
        }
        Ok(None)
    }

    /// Returns a monotonic watermark `gen` covering all entries currently in quarantine.
    pub fn current_watermark(&self) -> u64 {
        self.next_id.load(Ordering::Acquire).saturating_sub(1)
    }

    /// Releases all quarantined entries for `token.peer()` with `id <= max_id` (used to free
    /// cancelled/abandoned buffers fenced by a QP drain without touching newer entries).
    pub fn release_all_for_peer_up_to(
        &self,
        token: &QpDrainFenceToken,
        max_id: u64,
    ) -> Vec<RmaBufferOwner> {
        let mut entries = self.entries.lock();
        let mut released = Vec::new();
        let mut i = 0;
        while i < entries.len() {
            if &entries[i].peer == token.peer() && entries[i].id <= max_id {
                released.push(entries.swap_remove(i).owner);
            } else {
                i += 1;
            }
        }
        released
    }

    /// Releases ALL quarantined buffers belonging to `token.peer()` after QP drain completes.
    pub fn release_all_for_peer(&self, token: &QpDrainFenceToken) -> Vec<RmaBufferOwner> {
        let mut entries = self.entries.lock();
        let mut released = Vec::new();
        let mut i = 0;
        while i < entries.len() {
            if &entries[i].peer == token.peer() {
                released.push(entries.swap_remove(i).owner);
            } else {
                i += 1;
            }
        }
        released
    }

    /// Returns total quarantined buffers currently awaiting a [`QpDrainFenceToken`].
    pub fn len(&self) -> usize {
        self.entries.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Outcome of the pre-payload `64 B` `WireFrameHeader` `ChainEpoch` fast-interceptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrePayloadEpochResult {
    Valid,
    RejectStale {
        expected: ChainEpoch,
        actual: ChainEpoch,
    },
    /// Server local epoch lags behind `req_epoch` or `chain_id` is not yet cached; trigger refresh.
    RefreshNeeded(ChainId),
}

/// Async pre-payload `ChainEpoch` validation hook installed on `StorageRpcServer`.
pub trait PrePayloadEpochChecker: Send + Sync + 'static {
    fn check_header(
        &self,
        header: &WireFrameHeader,
    ) -> Pin<Box<dyn Future<Output = PrePayloadEpochResult> + Send + '_>>;

    fn trigger_refresh(
        &self,
        chain_id: ChainId,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>>;
}

/// Server-side handle for executing server-initiated one-sided RMA against the calling client.
pub trait ServerRmaResponder: Send + Sync + 'static {
    /// Server pushes read payload bytes directly into the client's `WriteOnly` RMA window.
    fn rma_write_to_remote(
        &self,
        peer_instance_id: u128,
        window: RmaWindowDesc,
        offset: u32,
        data: Bytes,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>>;

    /// Server pulls write payload bytes directly from the client's `ReadOnly` RMA window.
    fn rma_read_from_remote(
        &self,
        peer_instance_id: u128,
        window: RmaWindowDesc,
        offset: u32,
        len: u32,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>>;

    /// Marks the server-side RDMA QP for `peer_instance_id` as fenced when a TCP fallback arrives.
    fn fence_peer_rdma(&self, _peer_instance_id: u128) {}
}

/// Metadata attached to every inbound RPC delivered to an [`RpcHandler`].
#[derive(Clone)]
pub struct RpcContext {
    pub peer_instance_id: u128,
    pub header: WireFrameHeader,
    pub via_tcp_fallback: bool,
    pub rma: Arc<dyn ServerRmaResponder>,
}

/// Async server-side RPC handler registered on `TcpTransport` / `DualModeTransport`.
pub trait RpcHandler: Send + Sync + 'static {
    fn handle_rpc(
        &self,
        ctx: RpcContext,
        payload: Bytes,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>>;
}

/// Pluggable one-sided RMA backend (`RdmaTransport` on Linux or `SimulatedRdmaBackend` in tests).
pub trait RmaBackend: Send + Sync + 'static {
    /// Executes an RPC over the primary RMA path (using the peer's RDMA QP / simulated link).
    fn call_rpc(
        &self,
        peer: &EndpointAddr,
        header: WireFrameHeader,
        payload: Bytes,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>>;

    /// Transitions the peer's QP through `IBV_QPS_ERR -> drain flush WCs -> IBV_QPS_RESET`
    /// and mints a [`QpDrainFenceToken`] proving zero in-flight HCA DMA remains.
    fn drain_and_fence_qp(
        &self,
        peer: &EndpointAddr,
    ) -> Pin<Box<dyn Future<Output = Result<QpDrainFenceToken>> + Send + '_>>;

    /// Attempts to rebuild a healthy RDMA QP to `peer` in the background.
    fn rebuild_qp(
        &self,
        peer: &EndpointAddr,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>>;

    /// Returns `true` if the backend currently considers `peer` healthy for RDMA traffic.
    fn is_peer_healthy(&self, peer: &EndpointAddr) -> bool;
}
