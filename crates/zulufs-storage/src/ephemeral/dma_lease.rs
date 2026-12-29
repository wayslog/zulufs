//! CQE-completion-bounded RAII DMA read leases protecting [`crate::ephemeral::Tier0DramRing`]
//! entries backed by RDMA-registered `AlignedBufferPool` Super-Region memory until RMA / TCP
//! transmission completes (`ADR-0005`).

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use bytes::Bytes;
use zulufs_io::FixedBufSlice;

/// RAII pin holding `active_dma_pins > 0` on a [`crate::ephemeral::Tier0DramRing`] entry until
/// dropped AFTER the RDMA `rma_write_to_remote` CQE or TCP send finishes.
#[derive(Debug)]
pub struct DramDmaReadLease {
    entry_id: u64,
    slot_epoch: u64,
    active_dma_pins: Arc<AtomicU32>,
}

impl DramDmaReadLease {
    pub(crate) fn acquire(entry_id: u64, slot_epoch: u64, active_dma_pins: Arc<AtomicU32>) -> Self {
        let prev = active_dma_pins.fetch_add(1, Ordering::AcqRel);
        assert!(
            prev != u32::MAX,
            "DramDmaReadLease active_dma_pins overflow"
        );
        Self {
            entry_id,
            slot_epoch,
            active_dma_pins,
        }
    }

    /// Monotonic entry ID of the pinned Tier-0 DRAM Ring entry.
    #[inline]
    pub const fn entry_id(&self) -> u64 {
        self.entry_id
    }

    /// Backwards-compatible accessor returning `entry_id as usize`.
    #[inline]
    pub const fn slot_idx(&self) -> usize {
        self.entry_id as usize
    }

    /// Monotonic epoch of the pinned entry.
    #[inline]
    pub const fn slot_epoch(&self) -> u64 {
        self.slot_epoch
    }

    /// Current active in-flight DMA pin count on this entry.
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
            "DramDmaReadLease underflow on entry {}",
            self.entry_id
        );
    }
}

/// Zero-copy pinned view into a variable-size (`40 KiB–64 MiB`) [`crate::ephemeral::Tier0DramRing`]
/// entry stored across `1..=32` RDMA-registered `AlignedBufferPool` [`FixedBufSlice`] segments.
///
/// The backing Super-Region buffers cannot be mutated or recycled until this struct (and its inner
/// [`DramDmaReadLease`]) is dropped. `segments` is declared before `lease` so its `Arc` refcount
/// drops strictly BEFORE `active_dma_pins` decrements (`R2 P2-15`).
#[derive(Debug)]
pub struct PinnedDramRead {
    segments: Arc<Vec<FixedBufSlice>>,
    lease: DramDmaReadLease,
    len: usize,
    xxh3_64_digest: u64,
}

impl PinnedDramRead {
    pub(crate) fn new(
        lease: DramDmaReadLease,
        segments: Arc<Vec<FixedBufSlice>>,
        len: usize,
        xxh3_64_digest: u64,
    ) -> Self {
        Self {
            segments,
            lease,
            len,
            xxh3_64_digest,
        }
    }

    /// Zero-copy RDMA-registered `AlignedBufferPool` Super-Region segments holding this block.
    ///
    /// Payloads `<= 2 MiB` occupy a single segment; payloads `> 2 MiB ..= 64 MiB` occupy up to
    /// `32` `2 MiB`-aligned segments ready for scatter-gather RDMA `ibv_sge` or windowed RMA.
    #[inline]
    pub fn segments(&self) -> &[FixedBufSlice] {
        &self.segments
    }

    /// Zero-copy contiguous slice when this block fits in a single `<= 2 MiB` Super-Region segment
    /// (`None` for multi-segment `> 2 MiB` blocks).
    #[inline]
    pub fn as_contiguous_slice(&self) -> Option<&[u8]> {
        if self.segments.len() == 1 {
            Some(&self.segments[0][..self.len])
        } else {
            None
        }
    }

    /// Copies the byte range `[start..end)` out of the pinned Super-Region segments into `Bytes`.
    pub fn copy_range_to_bytes(&self, start: usize, end: usize) -> Bytes {
        let clamped_start = start.min(self.len);
        let clamped_end = end.min(self.len);
        if clamped_start >= clamped_end {
            return Bytes::new();
        }
        let mut out = Vec::with_capacity(clamped_end - clamped_start);
        let mut seg_start = 0usize;
        for seg in self.segments.iter() {
            let seg_len = seg.len();
            let seg_end = seg_start + seg_len;
            if seg_end > clamped_start && seg_start < clamped_end {
                let lo = clamped_start.saturating_sub(seg_start);
                let hi = (clamped_end - seg_start).min(seg_len);
                out.extend_from_slice(&seg[lo..hi]);
            }
            seg_start = seg_end;
            if seg_start >= clamped_end {
                break;
            }
        }
        Bytes::from(out)
    }

    /// Copies the entire pinned payload into a contiguous `Vec<u8>`.
    pub fn to_vec(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.len);
        for seg in self.segments.iter() {
            out.extend_from_slice(seg);
        }
        debug_assert_eq!(out.len(), self.len);
        out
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
