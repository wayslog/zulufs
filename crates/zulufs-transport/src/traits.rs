//! Core transport traits, revocable RMA window registry, quarantine queue, and QP drain fence token.

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::ptr;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use zulufs_common::{
    ChainEpoch, ChainId, Result, RmaWindowDesc, SUBBLOCK_SIZE_BYTES, WireFrameHeader, ZulufsError,
};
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

/// Externally-owned, DMA-pinned contiguous memory region (such as a per-session `/dev/shm`
/// `ShmRegion` arena registered via `ibv_reg_mr` on the `Mount Daemon`, or a `Tier0DramRing`
/// slot pinned by a `DramDmaReadLease`).
///
/// Implementors MUST guarantee that `[base_ptr() .. base_ptr() + len())` remains validly mapped
/// for the entire lifetime of the `Arc<dyn ExternalDmaRegion>`.
pub trait ExternalDmaRegion: Send + Sync + 'static {
    /// Base virtual address of the mapped region.
    fn base_ptr(&self) -> *mut u8;
    /// Total byte length of the mapped region.
    fn len(&self) -> usize;
    /// Returns `true` if the region has zero length.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Hardware RDMA `rkey` when registered via `ibv_reg_mr` on a remote-accessible PD, or `None`.
    fn rdma_rkey(&self) -> Option<u32> {
        None
    }
    /// Hardware RDMA `lkey` when registered via `ibv_reg_mr`, or `None`.
    fn rdma_lkey(&self) -> Option<u32> {
        None
    }
}

/// Lightweight fallback [`ExternalDmaRegion`] wrapping an externally owned memory mapping without
/// a hardware RDMA `ibv_mr` (used on TCP-only hosts or non-RDMA platforms).
pub struct UnregisteredExternalRegion {
    base_ptr: *mut u8,
    len: usize,
    _backing_owner: Arc<dyn Any + Send + Sync>,
}

// SAFETY: Ownership of `_backing_owner` pins the underlying mapped memory for the entire lifetime
// of `UnregisteredExternalRegion`, and accesses are synchronized by upper-layer slab leases.
unsafe impl Send for UnregisteredExternalRegion {}
// SAFETY: Disjoint slab sub-ranges are synchronized by upper-layer slab leases / volatile ops.
unsafe impl Sync for UnregisteredExternalRegion {}

impl UnregisteredExternalRegion {
    /// Wraps `[base_ptr .. base_ptr + len)` pinned by `backing_owner`.
    ///
    /// # Safety
    /// Caller must guarantee `[base_ptr .. base_ptr + len)` remains validly mapped and
    /// readable/writable for the entire lifetime of `backing_owner`.
    pub unsafe fn new(
        base_ptr: *mut u8,
        len: usize,
        backing_owner: Arc<dyn Any + Send + Sync>,
    ) -> Arc<Self> {
        Arc::new(Self {
            base_ptr,
            len,
            _backing_owner: backing_owner,
        })
    }
}

impl ExternalDmaRegion for UnregisteredExternalRegion {
    #[inline]
    fn base_ptr(&self) -> *mut u8 {
        self.base_ptr
    }

    #[inline]
    fn len(&self) -> usize {
        self.len
    }
}

/// Handle returned by [`crate::DualModeTransport::register_external_dma_region`] pinning an
/// external arena (such as a USRBIO `/dev/shm` `ShmRegion`) with optional hardware `ibv_reg_mr`.
#[derive(Clone)]
pub struct RegisteredDmaRegion {
    region: Arc<dyn ExternalDmaRegion>,
    hw_registered: bool,
}

impl RegisteredDmaRegion {
    pub fn new(region: Arc<dyn ExternalDmaRegion>, hw_registered: bool) -> Self {
        Self {
            region,
            hw_registered,
        }
    }

    #[inline]
    pub fn region(&self) -> &Arc<dyn ExternalDmaRegion> {
        &self.region
    }

    #[inline]
    pub fn is_hw_registered(&self) -> bool {
        self.hw_registered
    }

    #[inline]
    pub fn rdma_rkey(&self) -> Option<u32> {
        self.region.rdma_rkey()
    }

    #[inline]
    pub fn rdma_lkey(&self) -> Option<u32> {
        self.region.rdma_lkey()
    }

    /// Creates a bounds-checked [`ExternalRmaSlice`] referencing `[offset .. offset + len)`.
    pub fn slice(
        &self,
        offset: usize,
        len: usize,
        pin: Option<Arc<dyn Any + Send + Sync>>,
    ) -> Result<ExternalRmaSlice> {
        ExternalRmaSlice::new(Arc::clone(&self.region), offset, len, pin)
    }
}

impl fmt::Debug for RegisteredDmaRegion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegisteredDmaRegion")
            .field("base_ptr", &self.region.base_ptr())
            .field("len", &self.region.len())
            .field("hw_registered", &self.hw_registered)
            .field("rdma_rkey", &self.region.rdma_rkey())
            .field("rdma_lkey", &self.region.rdma_lkey())
            .finish()
    }
}

static NEXT_UNFENCED_TOKEN_ID: AtomicU64 = AtomicU64::new(1);

/// Lightweight shared handle tracking storage peers that may still hold unfenced in-flight remote
/// DMA references to an [`ExternalRmaSlice`] (shared across clones and subslices, `ADR-0004`).
#[derive(Clone, Default)]
pub struct UnfencedPeersHandle {
    entries: Arc<Mutex<Vec<(u64, EndpointAddr)>>>,
}

impl UnfencedPeersHandle {
    #[inline]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records `peer` as holding an unfenced remote DMA reference, returning a unique token that
    /// MUST only be cleared once a hardware/TCP drain fence completes (`ADR-0004`).
    pub fn record_unfenced_peer(&self, peer: EndpointAddr) -> u64 {
        let id = NEXT_UNFENCED_TOKEN_ID.fetch_add(1, Ordering::Relaxed);
        self.entries.lock().push((id, peer));
        id
    }

    /// Clears a previously recorded unfenced-peer token AFTER `take_with_fence` succeeds.
    pub fn clear_unfenced_peer(&self, token_id: u64) {
        let mut guard = self.entries.lock();
        if let Some(pos) = guard.iter().position(|(id, _)| *id == token_id) {
            guard.swap_remove(pos);
        }
    }

    /// Returns `true` if any remote peer still holds an unfenced DMA reference to this slice.
    #[inline]
    pub fn has_unfenced_peers(&self) -> bool {
        !self.entries.lock().is_empty()
    }

    /// Returns a deduplicated snapshot of all currently unfenced peers for this slice.
    pub fn snapshot_unfenced_peers(&self) -> Vec<EndpointAddr> {
        let guard = self.entries.lock();
        let mut out = Vec::with_capacity(guard.len());
        for (_, ep) in guard.iter() {
            if !out.contains(ep) {
                out.push(ep.clone());
            }
        }
        out
    }

    /// Returns a snapshot of `(token_id, peer)` entries so callers draining inline can clear
    /// ONLY the exact tokens whose peers completed `request_qp_drain_fence` (`P0-5`).
    pub fn snapshot_unfenced_peer_entries(&self) -> Vec<(u64, EndpointAddr)> {
        self.entries.lock().clone()
    }
}

/// Bounds-checked zero-copy view into an [`ExternalDmaRegion`] (e.g., one `/dev/shm` USRBIO slab
/// or a pinned `Tier0DramRing` slot).
///
/// Retains `Arc<dyn ExternalDmaRegion>` (and optional extra `pin` such as a `SlabLease`) so
/// `ibv_dereg_mr` / `munmap` can NEVER execute while the slice is exported, in-flight, or in
/// quarantine (`ADR-0004`).
#[derive(Clone)]
pub struct ExternalRmaSlice {
    region: Arc<dyn ExternalDmaRegion>,
    offset: usize,
    len: usize,
    pin: Option<Arc<dyn Any + Send + Sync>>,
    unfenced_peers: UnfencedPeersHandle,
}

impl ExternalRmaSlice {
    /// Constructs a validated sub-range `[offset .. offset + len)` inside `region`.
    pub fn new(
        region: Arc<dyn ExternalDmaRegion>,
        offset: usize,
        len: usize,
        pin: Option<Arc<dyn Any + Send + Sync>>,
    ) -> Result<Self> {
        let end = offset.checked_add(len).ok_or_else(|| {
            ZulufsError::InvalidArgument("ExternalRmaSlice offset overflow".into())
        })?;
        if end > region.len() {
            return Err(ZulufsError::InvalidArgument(format!(
                "ExternalRmaSlice [{offset}..{end}) exceeds region len {}",
                region.len()
            )));
        }
        Ok(Self {
            region,
            offset,
            len,
            pin,
            unfenced_peers: UnfencedPeersHandle::new(),
        })
    }

    #[inline]
    pub fn unfenced_handle(&self) -> UnfencedPeersHandle {
        self.unfenced_peers.clone()
    }

    #[inline]
    pub fn record_unfenced_peer(&self, peer: EndpointAddr) -> u64 {
        self.unfenced_peers.record_unfenced_peer(peer)
    }

    #[inline]
    pub fn clear_unfenced_peer(&self, token_id: u64) {
        self.unfenced_peers.clear_unfenced_peer(token_id);
    }

    #[inline]
    pub fn has_unfenced_peers(&self) -> bool {
        self.unfenced_peers.has_unfenced_peers()
    }

    #[inline]
    pub fn snapshot_unfenced_peers(&self) -> Vec<EndpointAddr> {
        self.unfenced_peers.snapshot_unfenced_peers()
    }

    #[inline]
    pub fn snapshot_unfenced_peer_entries(&self) -> Vec<(u64, EndpointAddr)> {
        self.unfenced_peers.snapshot_unfenced_peer_entries()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn as_ptr(&self) -> *const u8 {
        // SAFETY: `self.offset <= self.region.len()` validated at construction.
        unsafe { self.region.base_ptr().add(self.offset) }
    }

    #[inline]
    pub fn as_mut_ptr(&self) -> *mut u8 {
        // SAFETY: `self.offset <= self.region.len()` validated at construction.
        unsafe { self.region.base_ptr().add(self.offset) }
    }

    #[inline]
    pub fn iova(&self) -> u64 {
        self.as_ptr() as u64
    }

    #[inline]
    pub fn rdma_rkey(&self) -> Option<u32> {
        self.region.rdma_rkey()
    }

    #[inline]
    pub fn rdma_lkey(&self) -> Option<u32> {
        self.region.rdma_lkey()
    }

    /// Returns a zero-copy sub-slice covering `[sub_offset .. sub_offset + sub_len)` of `self`.
    pub fn subslice(&self, sub_offset: usize, sub_len: usize) -> Result<Self> {
        let end = sub_offset.checked_add(sub_len).ok_or_else(|| {
            ZulufsError::InvalidArgument("ExternalRmaSlice subslice overflow".into())
        })?;
        if end > self.len {
            return Err(ZulufsError::InvalidArgument(format!(
                "ExternalRmaSlice subslice [{sub_offset}..{end}) exceeds len {}",
                self.len
            )));
        }
        Ok(Self {
            region: Arc::clone(&self.region),
            offset: self.offset + sub_offset,
            len: sub_len,
            pin: self.pin.clone(),
            unfenced_peers: self.unfenced_peers.clone(),
        })
    }

    /// Reads bytes from `[rel_offset .. rel_offset + dst.len())` using volatile loads (safe over
    /// untrusted shared `/dev/shm` without forming a Rust `&[u8]`).
    pub fn read_volatile_into(&self, rel_offset: usize, dst: &mut [u8]) -> Result<()> {
        let end = rel_offset
            .checked_add(dst.len())
            .ok_or_else(|| ZulufsError::InvalidArgument("ExternalRmaSlice read overflow".into()))?;
        if end > self.len {
            return Err(ZulufsError::InvalidArgument(format!(
                "ExternalRmaSlice read [{rel_offset}..{end}) exceeds len {}",
                self.len
            )));
        }
        // SAFETY: `[self.as_ptr() + rel_offset .. + dst.len())` is within the pinned region.
        unsafe { copy_from_raw_volatile(self.as_ptr().add(rel_offset), dst) };
        Ok(())
    }

    /// Writes `src` into `[rel_offset .. rel_offset + src.len())` using volatile stores (safe over
    /// shared `/dev/shm` without forming a Rust `&mut [u8]`).
    pub fn write_volatile_from(&self, rel_offset: usize, src: &[u8]) -> Result<()> {
        let end = rel_offset.checked_add(src.len()).ok_or_else(|| {
            ZulufsError::InvalidArgument("ExternalRmaSlice write overflow".into())
        })?;
        if end > self.len {
            return Err(ZulufsError::InvalidArgument(format!(
                "ExternalRmaSlice write [{rel_offset}..{end}) exceeds len {}",
                self.len
            )));
        }
        // SAFETY: `[self.as_mut_ptr() + rel_offset .. + src.len())` is within the pinned region.
        unsafe { copy_to_raw_volatile(src, self.as_mut_ptr().add(rel_offset)) };
        Ok(())
    }

    /// Zero-fills `[rel_offset .. rel_offset + len)` using volatile stores.
    pub fn zero_volatile(&self, rel_offset: usize, len: usize) -> Result<()> {
        let end = rel_offset
            .checked_add(len)
            .ok_or_else(|| ZulufsError::InvalidArgument("ExternalRmaSlice zero overflow".into()))?;
        if end > self.len {
            return Err(ZulufsError::InvalidArgument(format!(
                "ExternalRmaSlice zero [{rel_offset}..{end}) exceeds len {}",
                self.len
            )));
        }
        // SAFETY: `[self.as_mut_ptr() + rel_offset .. + len)` is within the pinned region.
        unsafe { zero_raw_volatile(self.as_mut_ptr().add(rel_offset), len) };
        Ok(())
    }

    /// Copies the entire slice into a `Vec<u8>` via volatile loads (used for small inline paths).
    pub fn to_vec_volatile(&self) -> Vec<u8> {
        let mut out = vec![0u8; self.len];
        if !out.is_empty() {
            // SAFETY: `[self.as_ptr() .. + self.len)` is within the pinned region.
            unsafe { copy_from_raw_volatile(self.as_ptr(), &mut out) };
        }
        out
    }

    /// Computes a Castagnoli `CRC32C` over `[rel_offset .. rel_offset + len)` in streaming `4 KiB`
    /// stack chunks via volatile loads — **0 heap allocations**!
    pub fn crc32c_volatile(&self, rel_offset: usize, len: usize) -> Result<u32> {
        let end = rel_offset
            .checked_add(len)
            .ok_or_else(|| ZulufsError::InvalidArgument("ExternalRmaSlice crc overflow".into()))?;
        if end > self.len {
            return Err(ZulufsError::InvalidArgument(format!(
                "ExternalRmaSlice crc [{rel_offset}..{end}) exceeds len {}",
                self.len
            )));
        }
        let mut crc = 0u32;
        let mut scratch = [0u8; 4096];
        let mut off = 0usize;
        while off < len {
            let step = (len - off).min(scratch.len());
            // SAFETY: `[self.as_ptr() + rel_offset + off .. + step)` is strictly in bounds.
            unsafe {
                copy_from_raw_volatile(self.as_ptr().add(rel_offset + off), &mut scratch[..step]);
            }
            crc = crc32c::crc32c_append(crc, &scratch[..step]);
            off += step;
        }
        Ok(crc)
    }
}

impl fmt::Debug for ExternalRmaSlice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExternalRmaSlice")
            .field("iova", &self.iova())
            .field("offset", &self.offset)
            .field("len", &self.len)
            .field("rdma_rkey", &self.rdma_rkey())
            .field("rdma_lkey", &self.rdma_lkey())
            .finish()
    }
}

/// Zero-copy source buffer for server-initiated [`ServerRmaResponder::rma_write_to_remote`].
#[derive(Clone)]
pub enum RmaWriteSource {
    /// Pinned [`zulufs_io::AlignedBufferPool`] slice (`[offset .. offset + len)`) — zero heap copies;
    /// RDMA posts `IBV_WR_RDMA_WRITE` directly from `buf.as_ptr() + offset` with its `SuperRegion` `lkey`.
    PinnedPool {
        buf: FixedBufSlice,
        offset: usize,
        len: usize,
    },
    /// Externally-pinned DMA buffer (e.g., `Tier0DramRing` `PinnedDramRead` or `/dev/shm` slice).
    External(ExternalRmaSlice),
    /// Small/inline heap bytes (e.g., `TinyKV <= 64 KiB` or sparse zero-fill buffer).
    Inline(Bytes),
}

impl RmaWriteSource {
    /// Constructs a bounds-checked [`Self::PinnedPool`] view over `buf[offset..offset + len]`.
    pub fn pinned_pool(buf: FixedBufSlice, offset: usize, len: usize) -> Result<Self> {
        let end = offset
            .checked_add(len)
            .ok_or_else(|| ZulufsError::InvalidArgument("RmaWriteSource offset overflow".into()))?;
        if end > buf.len() {
            return Err(ZulufsError::InvalidArgument(format!(
                "RmaWriteSource [{offset}..{end}) exceeds FixedBufSlice len {}",
                buf.len()
            )));
        }
        Ok(Self::PinnedPool { buf, offset, len })
    }

    #[inline]
    pub fn len(&self) -> usize {
        match self {
            Self::PinnedPool { len, .. } => *len,
            Self::External(s) => s.len(),
            Self::Inline(b) => b.len(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns a borrowed slice when backed by Rust-owned memory (`PinnedPool` or `Inline`), or
    /// `None` when backed by an `External` shared mapping that must be read via volatile loads.
    #[inline]
    pub fn as_borrowed_slice(&self) -> Option<&[u8]> {
        match self {
            Self::PinnedPool { buf, offset, len } => Some(&buf[*offset..*offset + *len]),
            Self::Inline(b) => Some(&b[..]),
            Self::External(_) => None,
        }
    }
}

impl From<Bytes> for RmaWriteSource {
    fn from(b: Bytes) -> Self {
        Self::Inline(b)
    }
}

impl From<FixedBufSlice> for RmaWriteSource {
    fn from(buf: FixedBufSlice) -> Self {
        let len = buf.len();
        Self::PinnedPool {
            buf,
            offset: 0,
            len,
        }
    }
}

/// SAFETY: Caller guarantees `src` is valid for reads of `dst.len()` bytes.
unsafe fn copy_from_raw_volatile(src: *const u8, dst: &mut [u8]) {
    let len = dst.len();
    let mut i = 0usize;
    while i + 8 <= len {
        // SAFETY: `i + 8 <= len`; volatile word/byte loads avoid forming `&[u8]` over SHM.
        let word = unsafe {
            let p = src.add(i);
            if (p as usize).is_multiple_of(8) {
                ptr::read_volatile(p.cast::<u64>()).to_ne_bytes()
            } else {
                [
                    ptr::read_volatile(p),
                    ptr::read_volatile(p.add(1)),
                    ptr::read_volatile(p.add(2)),
                    ptr::read_volatile(p.add(3)),
                    ptr::read_volatile(p.add(4)),
                    ptr::read_volatile(p.add(5)),
                    ptr::read_volatile(p.add(6)),
                    ptr::read_volatile(p.add(7)),
                ]
            }
        };
        dst[i..i + 8].copy_from_slice(&word);
        i += 8;
    }
    while i < len {
        // SAFETY: `i < len` is strictly in bounds.
        dst[i] = unsafe { ptr::read_volatile(src.add(i)) };
        i += 1;
    }
}

/// SAFETY: Caller guarantees `dst` is valid for writes of `src.len()` bytes.
unsafe fn copy_to_raw_volatile(src: &[u8], dst: *mut u8) {
    let len = src.len();
    let mut i = 0usize;
    while i + 8 <= len {
        let word = u64::from_ne_bytes(src[i..i + 8].try_into().expect("8 bytes"));
        // SAFETY: `i + 8 <= len`; volatile word/byte stores avoid forming `&mut [u8]` over SHM.
        unsafe {
            let p = dst.add(i);
            if (p as usize).is_multiple_of(8) {
                ptr::write_volatile(p.cast::<u64>(), word);
            } else {
                for (k, &b) in src[i..i + 8].iter().enumerate() {
                    ptr::write_volatile(p.add(k), b);
                }
            }
        }
        i += 8;
    }
    while i < len {
        // SAFETY: `i < len` is strictly in bounds.
        unsafe { ptr::write_volatile(dst.add(i), src[i]) };
        i += 1;
    }
}

/// SAFETY: Caller guarantees `dst` is valid for writes of `len` bytes.
unsafe fn zero_raw_volatile(dst: *mut u8, len: usize) {
    let mut i = 0usize;
    while i + 8 <= len {
        // SAFETY: `i + 8 <= len`.
        unsafe {
            let p = dst.add(i);
            if (p as usize).is_multiple_of(8) {
                ptr::write_volatile(p.cast::<u64>(), 0u64);
            } else {
                for k in 0..8 {
                    ptr::write_volatile(p.add(k), 0u8);
                }
            }
        }
        i += 8;
    }
    while i < len {
        // SAFETY: `i < len`.
        unsafe { ptr::write_volatile(dst.add(i), 0u8) };
        i += 1;
    }
}

/// Owned client pinned buffer held by either [`ExportedRmaRegistry`] or [`RmaQuarantineQueue`].
pub enum RmaBufferOwner {
    /// Client-side `AlignedBufferPool` destination buffer for server `rma_write_to_remote`.
    WriteOnly(FixedBufMut),
    /// Client-side `AlignedBufferPool` source buffer for server `rma_read_from_remote`.
    ReadOnly(FixedBufSlice),
    /// Externally-pinned DMA destination buffer (e.g., USRBIO `/dev/shm` Read slab) for direct
    /// zero-copy server `IBV_WR_RDMA_WRITE` or TCP `BulkData` write.
    ExternalWriteOnly(ExternalRmaSlice),
    /// Externally-pinned DMA source buffer (e.g., USRBIO `/dev/shm` Write slab) for direct
    /// zero-copy server `IBV_WR_RDMA_READ` or TCP `BulkData` read.
    ExternalReadOnly(ExternalRmaSlice),
}

impl RmaBufferOwner {
    #[inline]
    pub fn access(&self) -> RmaAccess {
        match self {
            Self::WriteOnly(_) | Self::ExternalWriteOnly(_) => RmaAccess::WriteOnly,
            Self::ReadOnly(_) | Self::ExternalReadOnly(_) => RmaAccess::ReadOnly,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        match self {
            Self::WriteOnly(b) => b.len(),
            Self::ReadOnly(b) => b.len(),
            Self::ExternalWriteOnly(s) | Self::ExternalReadOnly(s) => s.len(),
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
            Self::ExternalWriteOnly(s) | Self::ExternalReadOnly(s) => s.iova(),
        }
    }

    #[inline]
    pub fn super_region_id(&self) -> Option<usize> {
        match self {
            Self::WriteOnly(b) => Some(usize::from(b.super_region_id())),
            Self::ReadOnly(b) => Some(usize::from(b.super_region_id())),
            Self::ExternalWriteOnly(_) | Self::ExternalReadOnly(_) => None,
        }
    }

    #[inline]
    pub fn external_rdma_rkey(&self) -> Option<u32> {
        match self {
            Self::ExternalWriteOnly(s) | Self::ExternalReadOnly(s) => s.rdma_rkey(),
            Self::WriteOnly(_) | Self::ReadOnly(_) => None,
        }
    }

    #[inline]
    pub fn external_slice(&self) -> Option<&ExternalRmaSlice> {
        match self {
            Self::ExternalWriteOnly(s) | Self::ExternalReadOnly(s) => Some(s),
            Self::WriteOnly(_) | Self::ReadOnly(_) => None,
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

    /// Exports an externally-pinned write-only buffer (`ExternalRmaSlice`) for direct DMA writes.
    pub fn export_external_write_only(
        &self,
        slice: ExternalRmaSlice,
        logical_len: u32,
    ) -> Result<RmaWindowDesc> {
        let len = usize::try_from(logical_len).unwrap_or(usize::MAX);
        if len > slice.len() {
            return Err(ZulufsError::InvalidArgument(format!(
                "RMA external write window len {len} exceeds ExternalRmaSlice capacity {}",
                slice.len()
            )));
        }
        let rkey = self.alloc_rkey();
        let desc = RmaWindowDesc {
            iova: slice.iova(),
            rkey,
            len: logical_len,
        };
        self.windows.lock().insert(
            rkey,
            RegisteredWindow {
                desc,
                owner: RmaBufferOwner::ExternalWriteOnly(slice),
            },
        );
        Ok(desc)
    }

    /// Exports an externally-pinned read-only buffer (`ExternalRmaSlice`) for direct DMA reads.
    pub fn export_external_read_only(&self, slice: ExternalRmaSlice) -> Result<RmaWindowDesc> {
        let len = u32::try_from(slice.len()).map_err(|_| {
            ZulufsError::InvalidArgument("RMA external read window exceeds u32 length".into())
        })?;
        let rkey = self.alloc_rkey();
        let desc = RmaWindowDesc {
            iova: slice.iova(),
            rkey,
            len,
        };
        self.windows.lock().insert(
            rkey,
            RegisteredWindow {
                desc,
                owner: RmaBufferOwner::ExternalReadOnly(slice),
            },
        );
        Ok(desc)
    }

    /// Re-exports an [`RmaBufferOwner`] with a fresh `rkey` (e.g., after quarantine release for TCP replay).
    pub fn export_owner(&self, owner: RmaBufferOwner, logical_len: u32) -> Result<RmaWindowDesc> {
        match owner {
            RmaBufferOwner::WriteOnly(b) => self.export_write_only(b, logical_len),
            RmaBufferOwner::ReadOnly(b) => self.export_read_only(b),
            RmaBufferOwner::ExternalWriteOnly(s) => self.export_external_write_only(s, logical_len),
            RmaBufferOwner::ExternalReadOnly(s) => self.export_external_read_only(s),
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
            RmaBufferOwner::ExternalWriteOnly(slice) => {
                slice.write_volatile_from(offset as usize, data)
            }
            RmaBufferOwner::ReadOnly(_) | RmaBufferOwner::ExternalReadOnly(_) => {
                Err(ZulufsError::InvalidArgument(format!(
                    "RMA write rejected on ReadOnly window rkey={rkey}"
                )))
            }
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
            RmaBufferOwner::ExternalReadOnly(slice) => {
                let mut out = vec![0u8; len as usize];
                if !out.is_empty() {
                    slice.read_volatile_into(offset as usize, &mut out)?;
                }
                Ok(Bytes::from(out))
            }
            RmaBufferOwner::WriteOnly(_) | RmaBufferOwner::ExternalWriteOnly(_) => {
                Err(ZulufsError::InvalidArgument(format!(
                    "RMA read rejected on WriteOnly window rkey={rkey}"
                )))
            }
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

/// Server-side handle for executing server-initiated one-sided RMA against the calling client
/// or upstream storage peer (`ADR-0004`, `ADR-0015`).
pub trait ServerRmaResponder: Send + Sync + 'static {
    /// Server pushes read payload bytes directly into the remote `WriteOnly` RMA window from a
    /// pinned [`RmaWriteSource`] (`FixedBufSlice`, `ExternalRmaSlice`, or small `Inline(Bytes)`).
    fn rma_write_to_remote(
        &self,
        peer_instance_id: u128,
        window: RmaWindowDesc,
        offset: u32,
        data: RmaWriteSource,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>>;

    /// Server pulls write payload bytes directly from the remote `ReadOnly` RMA window into a
    /// caller-owned pinned [`FixedBufMut`] (`dst[..len]`) with zero intermediate heap bounce.
    fn rma_read_into_pinned(
        &self,
        peer_instance_id: u128,
        window: RmaWindowDesc,
        offset: u32,
        dst: FixedBufMut,
        len: u32,
    ) -> Pin<Box<dyn Future<Output = Result<FixedBufMut>> + Send + '_>>;

    /// Server pulls write payload bytes from the remote `ReadOnly` RMA window as [`Bytes`].
    fn rma_read_from_remote(
        &self,
        peer_instance_id: u128,
        window: RmaWindowDesc,
        offset: u32,
        len: u32,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>>;

    /// Server pushes `len` zero bytes directly into the remote `WriteOnly` RMA window at `offset`.
    ///
    /// Hardware RDMA servers override this to post directly from a pre-registered `2 MiB` zero MR
    /// without staging through `AlignedBufferPool` (`ReadStaging`).
    fn rma_write_zeros_to_remote(
        &self,
        peer_instance_id: u128,
        window: RmaWindowDesc,
        offset: u32,
        len: u32,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async move {
            static ZERO_SUBBLOCK: OnceLock<Bytes> = OnceLock::new();
            let zero_buf =
                ZERO_SUBBLOCK.get_or_init(|| Bytes::from(vec![0u8; SUBBLOCK_SIZE_BYTES]));
            let mut rem = len as usize;
            let mut cur_off = offset;
            while rem > 0 {
                let step = rem.min(SUBBLOCK_SIZE_BYTES);
                self.rma_write_to_remote(
                    peer_instance_id,
                    window,
                    cur_off,
                    RmaWriteSource::Inline(zero_buf.slice(..step)),
                )
                .await?;
                cur_off = cur_off.saturating_add(step as u32);
                rem -= step;
            }
            Ok(())
        })
    }

    /// Returns `true` if this responder holds an active RTS hardware RDMA QP for `peer_instance_id`.
    fn has_peer_rdma(&self, _peer_instance_id: u128) -> bool {
        false
    }

    /// Marks the server-side RDMA QP for `peer_instance_id` as fenced when a TCP fallback arrives.
    fn fence_peer_rdma(&self, _peer_instance_id: u128) {}

    /// Stream-and-frame-ordered variant of [`Self::fence_peer_rdma`]: fences a server QP if
    /// `(control_stream_id, frame_seq) == (0, 0)` (unconditional) or if the QP was established
    /// strictly before `(control_stream_id, frame_seq)`. Using server-assigned `(stream_id, seq)`
    /// guarantees that:
    /// - Replaying the first RPC on a fresh stream (whose client `request_id` was allocated before
    ///   `RdmaExchangeQp`) STILL fences the dead QP, AND
    /// - A delayed `WIRE_FLAG_TCP_FALLBACK` frame on a dying older TCP stream NEVER fences a
    ///   newer QP negotiated on a fresh TCP stream (`P0-2`).
    fn fence_peer_rdma_ordered(
        &self,
        peer_instance_id: u128,
        _control_stream_id: u64,
        _frame_seq: u64,
    ) {
        self.fence_peer_rdma(peer_instance_id);
    }

    /// Binds this responder to the exact active RDMA QP generation currently installed for
    /// `(peer_instance_id, control_stream_id, frame_seq)` at RPC dispatch time, returning a
    /// request-scoped [`ServerRmaResponder`] that executes DMA strictly on that bound QP generation
    /// and fails closed (`TransportClosed`) once fenced or replaced (`ADR-0004`).
    ///
    /// Returns `Ok(None)` when the responder does not maintain per-generation QPs (e.g. `TcpTransport`).
    fn bind_request_responder(
        &self,
        _peer_instance_id: u128,
        _control_stream_id: u64,
        _frame_seq: u64,
    ) -> Result<Option<Arc<dyn ServerRmaResponder>>> {
        Ok(None)
    }

    /// Invoked when the last active `Control` stream and all spawned in-flight RPC tasks for
    /// `peer_instance_id` have closed, allowing hardware RDMA servers to drain and free QPs.
    fn on_peer_disconnected(&self, _peer_instance_id: u128) {}

    /// Stream-ordered variant of [`Self::on_peer_disconnected`]: only frees a peer QP whose
    /// `control_stream_id <= max_stream_id` (`max_stream_id == 0` forces unconditional cleanup),
    /// preventing a delayed disconnect callback from an old stream from evicting a newly
    /// reconnected stream's QP (`P1-4`).
    fn on_peer_disconnected_stream(&self, peer_instance_id: u128, _max_stream_id: u64) {
        self.on_peer_disconnected(peer_instance_id);
    }
}

/// Metadata attached to every inbound RPC delivered to an [`RpcHandler`].
#[derive(Clone)]
pub struct RpcContext {
    pub peer_instance_id: u128,
    pub peer_addr: Option<SocketAddr>,
    /// Server-assigned monotonic identifier of the accepted TCP `Control` stream.
    pub control_stream_id: u64,
    /// Server-assigned monotonic 1-based frame sequence number within `control_stream_id`.
    pub frame_seq: u64,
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

    /// Returns `true` if this backend executes hardware RDMA verbs (`RdmaTransport`), so
    /// [`crate::DualModeTransport`] should embed hardware `ibv_mr->rkey`s on the wire and skip
    /// opening TCP `BulkData` lanes on the healthy path.
    fn uses_hardware_rdma(&self) -> bool {
        false
    }

    /// Resolves the hardware `ibv_mr->rkey` for `owner` when [`Self::uses_hardware_rdma`] is `true`.
    fn resolve_hw_rkey(&self, _owner: &RmaBufferOwner) -> Result<Option<u32>> {
        Ok(None)
    }

    /// Registers an externally-owned contiguous memory region (such as a USRBIO `/dev/shm`
    /// `ShmRegion` arena) under the backend's RDMA Protection Domain (`ibv_reg_mr`).
    ///
    /// # Safety
    /// Caller must guarantee `[base_ptr .. base_ptr + len)` remains validly mapped for the entire
    /// lifetime of `backing_owner`.
    unsafe fn register_external_region(
        &self,
        _base_ptr: *mut u8,
        _len: usize,
        _backing_owner: Arc<dyn Any + Send + Sync>,
    ) -> Result<Option<Arc<dyn ExternalDmaRegion>>> {
        Ok(None)
    }

    /// Configures an optional pre-shared cluster authentication token attached to outbound
    /// `Peer-Cluster PD` `RdmaExchangeQp` handshakes (`ADR-0015`).
    fn set_cluster_token(&self, _token: Option<String>) {}
}
