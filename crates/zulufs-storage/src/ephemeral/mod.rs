//! Pre-registered RDMA Super-Region Tier-0 DRAM Ring, high-watermark async NVMe spilling,
//! TTL expiry, and CQE-completion-bounded `DramDmaReadLease` (`ADR-0005` / Issue `#15`).

pub mod dma_lease;
pub mod tier0_dram_ring;

pub use dma_lease::{DramDmaReadLease, PinnedDramRead};
pub use tier0_dram_ring::{
    BackgroundSpillHandle, DEFAULT_TIER0_BG_SWEEP_INTERVAL, DEFAULT_TIER0_CAPACITY_BYTES,
    DEFAULT_TIER0_HIGH_WATERMARK_PCT, DEFAULT_TIER0_LOW_WATERMARK_PCT, Tier0DramRing,
    Tier0DramRingConfig, Tier0DramRingStats, Tier0GetOutcome, Tier0PutOutcome, Tier0RmaGetOutcome,
};
