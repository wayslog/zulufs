//! Tier-0 DRAM Ring & CQE-completion-bounded `DmaReadLease` (`ADR-0005` / M5 `#6`).

pub mod dma_lease;
pub mod tier0_dram_ring;

pub use dma_lease::{DramDmaReadLease, PinnedDramRead};
pub use tier0_dram_ring::{
    Tier0DramRing, Tier0DramRingConfig, Tier0DramRingStats, Tier0GetOutcome, Tier0PutOutcome,
    Tier0RmaGetOutcome,
};
