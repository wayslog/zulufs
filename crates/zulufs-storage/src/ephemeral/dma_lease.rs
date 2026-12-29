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
/// entry stored across `1..=32` RDMA-registered `AlignedBufferPool` [`FixedBufSlice`] segments
/// (optionally hardware-registered under `RdmaDualPdServer`'s `Client-Facing PD`).
///
/// The backing Super-Region buffers cannot be mutated or recycled until this struct (and its inner
/// [`DramDmaReadLease`]) is dropped. `segments` and `super_region_regions` are declared before
/// `lease` so their `Arc` refcounts drop strictly BEFORE `active_dma_pins` decrements (`R2 P2-15`).
pub struct PinnedDramRead {
    segments: Arc<Vec<FixedBufSlice>>,
    super_region_regions: Arc<Vec<Arc<dyn zulufs_transport::ExternalDmaRegion>>>,
    lease: DramDmaReadLease,
    len: usize,
    xxh3_64_digest: u64,
}

impl std::fmt::Debug for PinnedDramRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PinnedDramRead")
            .field("segment_count", &self.segments.len())
            .field("len", &self.len)
            .field("rdma_lkey", &self.rdma_lkey())
            .field("lease", &self.lease)
            .field("xxh3_64_digest", &self.xxh3_64_digest)
            .finish()
    }
}

impl PinnedDramRead {
    pub(crate) fn new(
        lease: DramDmaReadLease,
        segments: Arc<Vec<FixedBufSlice>>,
        super_region_regions: Arc<Vec<Arc<dyn zulufs_transport::ExternalDmaRegion>>>,
        len: usize,
        xxh3_64_digest: u64,
    ) -> Self {
        Self {
            segments,
            super_region_regions,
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

    /// Hardware `ibv_mr->lkey` for segment 0 if the parent [`crate::ephemeral::Tier0DramRing`]
    /// Super-Regions were registered under `RdmaDualPdServer`'s `Client-Facing PD` (`P1-2`).
    #[inline]
    pub fn rdma_lkey(&self) -> Option<u32> {
        let seg0 = self.segments.first()?;
        self.super_region_regions
            .get(usize::from(seg0.super_region_id()))?
            .rdma_lkey()
    }

    /// Converts `[start .. start + len)` of this pinned DRAM read view into zero-copy
    /// [`zulufs_transport::ExternalRmaSlice`]s (one per overlapping Super-Region segment),
    /// carrying `Some(lkey)` when registered under `Client-Facing PD` AND retaining
    /// `(segments, lease)` strictly until outbound RDMA CQE / TCP transmission completes
    /// (`segments` drops strictly before `lease`, `ADR-0005`, `P1-2`, `R2 P2-15`).
    pub fn into_external_rma_slices(
        self,
        start: usize,
        len: usize,
    ) -> zulufs_common::Result<Vec<zulufs_transport::ExternalRmaSlice>> {
        let end = start.checked_add(len).ok_or_else(|| {
            zulufs_common::ZulufsError::InvalidArgument("PinnedDramRead slice overflow".into())
        })?;
        if end > self.len {
            return Err(zulufs_common::ZulufsError::InvalidArgument(format!(
                "PinnedDramRead slice [{start}..{end}) exceeds len {}",
                self.len
            )));
        }
        if len == 0 {
            return Ok(Vec::new());
        }
        // Tuple field order guarantees `segments` drops strictly before `self.lease` (`R2 P2-15`).
        let pin: Arc<dyn std::any::Any + Send + Sync> =
            Arc::new((Arc::clone(&self.segments), self.lease));
        let mut out = Vec::with_capacity(self.segments.len());
        let mut seg_start = 0usize;
        for seg in self.segments.iter() {
            let seg_len = seg.len();
            let seg_end = seg_start + seg_len;
            if seg_end > start && seg_start < end {
                let lo = start.saturating_sub(seg_start);
                let hi = (end - seg_start).min(seg_len);
                let sr_idx = usize::from(seg.super_region_id());
                let region = self.super_region_regions.get(sr_idx).ok_or_else(|| {
                    zulufs_common::ZulufsError::InvalidArgument(format!(
                        "PinnedDramRead missing ExternalDmaRegion for super_region_id {sr_idx}"
                    ))
                })?;
                let slice_off =
                    (seg.region_offset() as usize)
                        .checked_add(lo)
                        .ok_or_else(|| {
                            zulufs_common::ZulufsError::InvalidArgument(
                                "PinnedDramRead region offset overflow".into(),
                            )
                        })?;
                out.push(zulufs_transport::ExternalRmaSlice::new(
                    Arc::clone(region),
                    slice_off,
                    hi - lo,
                    Some(Arc::clone(&pin)),
                )?);
            }
            seg_start = seg_end;
            if seg_start >= end {
                break;
            }
        }
        Ok(out)
    }
}
