//! CQE-completion-bounded RAII DMA read leases protecting [`crate::ephemeral::Tier0DramRing`]
//! slots from in-place overwrite or eviction until RMA / TCP transmission completes (`ADR-0005`).

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

/// RAII pin holding `active_dma_pins > 0` on a [`crate::ephemeral::Tier0DramRing`] slot until
/// dropped AFTER the RDMA `rma_write_to_remote` CQE or TCP send finishes.
#[derive(Debug)]
pub struct DramDmaReadLease {
    slot_idx: usize,
    slot_epoch: u64,
    active_dma_pins: Arc<AtomicU32>,
}

impl DramDmaReadLease {
    pub(crate) fn acquire(
        slot_idx: usize,
        slot_epoch: u64,
        active_dma_pins: Arc<AtomicU32>,
    ) -> Self {
        active_dma_pins.fetch_add(1, Ordering::AcqRel);
        Self {
            slot_idx,
            slot_epoch,
            active_dma_pins,
        }
    }

    #[inline]
    pub const fn slot_idx(&self) -> usize {
        self.slot_idx
    }

    #[inline]
    pub const fn slot_epoch(&self) -> u64 {
        self.slot_epoch
    }

    #[inline]
    pub fn active_pins(&self) -> u32 {
        self.active_dma_pins.load(Ordering::Acquire)
    }
}

impl Drop for DramDmaReadLease {
    fn drop(&mut self) {
        let prev = self.active_dma_pins.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(
            prev > 0,
            "DramDmaReadLease underflow on slot {}",
            self.slot_idx
        );
    }
}

/// Zero-copy pinned view into a pre-allocated contiguous [`crate::ephemeral::Tier0DramRing`]
/// arena slot (optionally hardware-registered under `RdmaDualPdServer`'s `Client-Facing PD`).
///
/// The backing slot cannot be overwritten or evicted until this struct (and its inner
/// [`DramDmaReadLease`]) is dropped. `region` is declared before `lease` so any region reference
/// drops strictly BEFORE `active_dma_pins` decrements (`R2 P2-15`).
pub struct PinnedDramRead {
    region: Arc<dyn zulufs_transport::ExternalDmaRegion>,
    offset: usize,
    lease: DramDmaReadLease,
    len: usize,
    xxh3_64_digest: u64,
}

impl std::fmt::Debug for PinnedDramRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PinnedDramRead")
            .field("offset", &self.offset)
            .field("len", &self.len)
            .field("rdma_lkey", &self.region.rdma_lkey())
            .field("lease", &self.lease)
            .field("xxh3_64_digest", &self.xxh3_64_digest)
            .finish()
    }
}

impl PinnedDramRead {
    pub(crate) fn new(
        lease: DramDmaReadLease,
        region: Arc<dyn zulufs_transport::ExternalDmaRegion>,
        offset: usize,
        len: usize,
        xxh3_64_digest: u64,
    ) -> Self {
        debug_assert!(offset.saturating_add(len) <= region.len());
        Self {
            region,
            offset,
            lease,
            len,
            xxh3_64_digest,
        }
    }

    /// Zero-copy slice of the pinned DRAM payload.
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        if self.len == 0 {
            return &[];
        }
        // SAFETY: `self.lease` holds `active_dma_pins > 0` on this slot so no writer can mutate
        // `[self.offset .. self.offset + self.len)` while `self` is alive, and `self.region` keeps
        // the backing arena validly allocated.
        unsafe { std::slice::from_raw_parts(self.region.base_ptr().add(self.offset), self.len) }
    }

    #[inline]
    pub const fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub const fn xxh3_64_digest(&self) -> u64 {
        self.xxh3_64_digest
    }

    #[inline]
    pub const fn lease(&self) -> &DramDmaReadLease {
        &self.lease
    }

    /// Hardware `ibv_mr->lkey` if the parent [`crate::ephemeral::Tier0DramRing`] arena was
    /// registered under `RdmaDualPdServer`'s `Client-Facing PD` (`P1-2`).
    #[inline]
    pub fn rdma_lkey(&self) -> Option<u32> {
        self.region.rdma_lkey()
    }

    /// Converts this pinned DRAM read view into a zero-copy [`zulufs_transport::ExternalRmaSlice`]
    /// covering `[start .. start + len)`, carrying `Some(lkey)` when registered under
    /// `Client-Facing PD` AND retaining `Arc::new(self.lease)` strictly until outbound RDMA CQE /
    /// TCP transmission completes (`ADR-0005`, `P1-2`).
    pub fn into_external_rma_slice(
        self,
        start: usize,
        len: usize,
    ) -> zulufs_common::Result<zulufs_transport::ExternalRmaSlice> {
        let end = start.checked_add(len).ok_or_else(|| {
            zulufs_common::ZulufsError::InvalidArgument("PinnedDramRead slice overflow".into())
        })?;
        if end > self.len {
            return Err(zulufs_common::ZulufsError::InvalidArgument(format!(
                "PinnedDramRead slice [{start}..{end}) exceeds len {}",
                self.len
            )));
        }
        let pin: Arc<dyn std::any::Any + Send + Sync> = Arc::new(self.lease);
        zulufs_transport::ExternalRmaSlice::new(self.region, self.offset + start, len, Some(pin))
    }
}
