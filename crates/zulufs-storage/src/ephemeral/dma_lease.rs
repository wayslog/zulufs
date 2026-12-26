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

/// Zero-copy pinned view into a pre-allocated [`crate::ephemeral::Tier0DramRing`] slot.
///
/// The backing slot cannot be overwritten or evicted until this struct (and its inner
/// [`DramDmaReadLease`]) is dropped. `buf` is declared before `_lease` so `buf`'s `Arc` refcount
/// drops strictly BEFORE `active_dma_pins` decrements (`R2 P2-15`).
#[derive(Debug)]
pub struct PinnedDramRead {
    buf: Arc<Vec<u8>>,
    lease: DramDmaReadLease,
    len: usize,
    xxh3_64_digest: u64,
}

impl PinnedDramRead {
    pub(crate) fn new(
        lease: DramDmaReadLease,
        buf: Arc<Vec<u8>>,
        len: usize,
        xxh3_64_digest: u64,
    ) -> Self {
        Self {
            buf,
            lease,
            len,
            xxh3_64_digest,
        }
    }

    /// Zero-copy slice of the pinned DRAM payload.
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        &self.buf[..self.len]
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
}
