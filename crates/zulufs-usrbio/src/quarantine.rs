//! Multi-peer watermarked DMA timeout Quarantine Queue holding timed-out/cancelled Read and
//! Write slabs out of circulation until EVERY attributed storage peer delivers a post-quarantine
//! [`QpDrainFenceToken`] (`ADR-0004`).

use std::any::Any;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;
use zulufs_transport::{EndpointAddr, QpDrainFenceToken};

use crate::slab_lease::SlabLease;

struct QuarantinedSlab {
    id: u64,
    remaining_peers: HashSet<EndpointAddr>,
    lease: SlabLease,
    hold: Option<Arc<dyn Any + Send + Sync>>,
}

/// Holds timed-out/cancelled `SlabLease`s (each pinning its `Arc<ShmRegion>`) until all attributed
/// remote storage peers have completed QP + TCP bulk drain (`QpDrainFenceToken`).
pub struct UsrbioQuarantineQueue {
    next_id: AtomicU64,
    entries: Mutex<Vec<QuarantinedSlab>>,
}

impl Default for UsrbioQuarantineQueue {
    fn default() -> Self {
        Self::new()
    }
}

impl UsrbioQuarantineQueue {
    pub fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            entries: Mutex::new(Vec::new()),
        }
    }

    /// Reserves a monotonic `quarantine_id` BEFORE transitioning allocator state to `Quarantined`
    /// so `mark_quarantined` can complete before the entry becomes visible to `ack_peer_fence`
    /// (R3 Part A P1 #1).
    pub fn reserve_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::AcqRel)
    }

    /// Inserts a pre-reserved quarantined slab entry AFTER `SlabAllocator::mark_quarantined`.
    pub fn insert_quarantined(&self, id: u64, peers: Vec<EndpointAddr>, lease: SlabLease) {
        self.insert_quarantined_with_hold(id, peers, lease, None);
    }

    /// Inserts a pre-reserved quarantined slab entry alongside an optional opaque hold (e.g.
    /// SHM byte quota reservation) dropped only once all attributed peers complete drain fencing.
    pub fn insert_quarantined_with_hold(
        &self,
        id: u64,
        peers: Vec<EndpointAddr>,
        lease: SlabLease,
        hold: Option<Arc<dyn Any + Send + Sync>>,
    ) {
        let remaining_peers: HashSet<EndpointAddr> = peers.into_iter().collect();
        self.entries.lock().push(QuarantinedSlab {
            id,
            remaining_peers,
            lease,
            hold,
        });
    }

    /// Quarantines `lease` attributed to `peers`, returning its monotonic `quarantine_id`.
    ///
    /// Callers MUST invoke this **BEFORE** calling `DualModeTransport::request_qp_drain_fence`
    /// and pass the returned `quarantine_id` to [`Self::ack_peer_fence`].
    pub fn quarantine_slab(&self, peers: Vec<EndpointAddr>, lease: SlabLease) -> u64 {
        let id = self.reserve_id();
        self.insert_quarantined(id, peers, lease);
        id
    }

    /// Acknowledges a [`QpDrainFenceToken`] for all quarantined slabs with `id <= max_quarantine_id`.
    ///
    /// A slab is returned for reuse ONLY once its `remaining_peers` set becomes completely empty
    /// (supporting hedged dual-replica reads safely).
    pub fn ack_peer_fence(
        &self,
        token: &QpDrainFenceToken,
        max_quarantine_id: u64,
    ) -> Vec<SlabLease> {
        let mut entries = self.entries.lock();
        let mut released = Vec::new();
        let mut i = 0;
        while i < entries.len() {
            if entries[i].id <= max_quarantine_id {
                entries[i].remaining_peers.remove(token.peer());
                if entries[i].remaining_peers.is_empty() {
                    let entry = entries.swap_remove(i);
                    released.push(entry.lease);
                    // Drop the quota hold before releasing `entries` lock so any observer seeing
                    // `quarantine.is_empty()` is guaranteed SHM quota counters have already released
                    // (quota holds only acquire the leaf `SessionQuotaTracker::counters` lock).
                    drop(entry.hold);
                    continue;
                }
            }
            i += 1;
        }
        released
    }

    /// Number of slabs currently locked in quarantine awaiting [`QpDrainFenceToken`].
    pub fn len(&self) -> usize {
        self.entries.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
