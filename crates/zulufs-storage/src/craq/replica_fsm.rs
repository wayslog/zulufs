//! Per-chunk CRAQ coordination primitives:
//! - [`ChunkHeadCoordinator`]: safe sub-block lock masks (`u32::MAX` for `TinyKv`/`SubSlot256K`/
//!   `Large64M`/pre-existing or incoming partial tails/`Truncate`/`Delete`/`HydrateRedirect`, and
//!   disjoint `2 MiB` bitmasks for aligned `Medium2M` parallel writes) + post-CRC version stamping.
//! - [`TailCommitQueue`]: tracks ready-to-retire versions per chunk.
//! - [`SpliceGate`]: gates `Epoch E+1` writes AND `CraqQueryCommittedVersion` / overlapping-dirty
//!   reads until the `< 1 ms` `PendingDirty` splice handshake completes for `(chain_id, chain_epoch)`.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use parking_lot::{Mutex as SyncMutex, RwLock};
use tokio::sync::{Mutex as AsyncMutex, Notify};
use zulufs_common::{
    CHUNK_SIZE_BYTES, ChainEpoch, ChainId, ChunkId, ChunkVersion, LocalChunkMeta,
    SUBBLOCK_SIZE_BYTES, SUBSLOT_256K_BYTES, SlotTier,
};

use crate::worker::slice_state::touched_subblock_mask;

/// Computes the safe concurrency lock bitmask on `Head` (`P0-2`, `R3 P0-1`).
///
/// Locks `u32::MAX` (whole chunk) whenever concurrent disjoint `2 MiB` sub-block writes could race
/// on tier promotion, partial-tail zero-extension, or whole-chunk metadata mutations; returns ONLY
/// the touched `2 MiB` bitmask for aligned `Medium2M` writes so disjoint sub-blocks pipeline in parallel!
pub fn compute_safe_lock_mask(
    prior_meta: Option<&LocalChunkMeta>,
    offset: u32,
    len: usize,
    is_full_chunk_op: bool,
) -> u32 {
    if is_full_chunk_op || (offset == 0 && len == CHUNK_SIZE_BYTES) {
        return u32::MAX;
    }
    let write_end = offset as usize + len;
    // Empty or small-tier writes that might use TinyKv / SubSlot256K or promote out of them.
    if write_end <= SUBSLOT_256K_BYTES {
        return u32::MAX;
    }
    match prior_meta {
        None => {
            // New chunk > 256 KiB: allow parallel disjoint 2 MiB sub-blocks ONLY when 2 MiB-aligned!
            if !(offset as usize).is_multiple_of(SUBBLOCK_SIZE_BYTES)
                || !write_end.is_multiple_of(SUBBLOCK_SIZE_BYTES)
            {
                return u32::MAX;
            }
            touched_subblock_mask(offset, len).max(1)
        }
        Some(meta) => {
            if matches!(
                meta.tier,
                SlotTier::TinyKv | SlotTier::SubSlot256K | SlotTier::Large64M
            ) {
                return u32::MAX;
            }
            // Pre-existing non-2 MiB-aligned partial tail: an extending write must CoW-hydrate
            // `old_last_sb`, so serialize on `u32::MAX` (`R3 P0-1`)!
            if meta.logical_byte_len > 0
                && !(meta.logical_byte_len as usize).is_multiple_of(SUBBLOCK_SIZE_BYTES)
            {
                return u32::MAX;
            }
            // Incoming extending write leaving a non-2 MiB-aligned tail also serializes!
            if write_end > meta.logical_byte_len as usize
                && !write_end.is_multiple_of(SUBBLOCK_SIZE_BYTES)
            {
                return u32::MAX;
            }
            touched_subblock_mask(offset, len).max(1)
        }
    }
}

struct ChunkLockSlot {
    /// `(active_mask, barrier_waiters)` — when `barrier_waiters > 0`, new `lock_subblocks`
    /// callers park so `upgrade_to_full` can drain active siblings without starvation (`B-P1-2`).
    state: SyncMutex<(u32, u32)>,
    notify: Notify,
}

impl ChunkLockSlot {
    fn new() -> Self {
        Self {
            state: SyncMutex::new((0, 0)),
            notify: Notify::new(),
        }
    }
}

type ChunkLockMap = Arc<SyncMutex<HashMap<(ChainId, ChunkId), Arc<ChunkLockSlot>>>>;

/// RAII guard releasing a chunk's sub-block lock bitmask on drop and pruning idle lock entries
/// (`B-P2-1`) so `ChunkHeadCoordinator::locks` never grows unboundedly across chunk lifetimes.
pub struct SubblockLockGuard {
    locks: ChunkLockMap,
    key: (ChainId, ChunkId),
    slot: Arc<ChunkLockSlot>,
    mask: u32,
}

impl Drop for SubblockLockGuard {
    fn drop(&mut self) {
        if self.mask == 0 {
            return;
        }
        let now_idle = {
            let mut st = self.slot.state.lock();
            st.0 &= !self.mask;
            st.0 == 0 && st.1 == 0
        };
        self.slot.notify.notify_waiters();
        if now_idle {
            let mut map = self.locks.lock();
            if map.get(&self.key).is_some_and(|s| {
                Arc::ptr_eq(s, &self.slot) && Arc::strong_count(s) == 2 && {
                    let st = s.state.lock();
                    st.0 == 0 && st.1 == 0
                }
            }) {
                map.remove(&self.key);
            }
        }
    }
}

struct BarrierWaiterGuard<'a> {
    locks: &'a ChunkLockMap,
    key: (ChainId, ChunkId),
    slot: &'a Arc<ChunkLockSlot>,
}

impl Drop for BarrierWaiterGuard<'_> {
    fn drop(&mut self) {
        let now_idle = {
            let mut st = self.slot.state.lock();
            st.1 = st.1.saturating_sub(1);
            st.0 == 0 && st.1 == 0
        };
        self.slot.notify.notify_waiters();
        if now_idle {
            let mut map = self.locks.lock();
            if map.get(&self.key).is_some_and(|s| {
                Arc::ptr_eq(s, self.slot) && Arc::strong_count(s) == 2 && {
                    let st = s.state.lock();
                    st.0 == 0 && st.1 == 0
                }
            }) {
                map.remove(&self.key);
            }
        }
    }
}

/// Coordinates per-`(ChainId, ChunkId)` sub-block concurrency locks and contiguous post-CRC
/// `(assigned_version, prev_version)` chaining on `Head` (`ADR-0003`).
#[derive(Default)]
pub struct ChunkHeadCoordinator {
    locks: ChunkLockMap,
    /// Last assigned (or spliced-committed) `(ChunkVersion, truncate_seq)` per `(ChainId, ChunkId)` on `Head`.
    last_version: SyncMutex<HashMap<(ChainId, ChunkId), (ChunkVersion, u32)>>,
}

impl ChunkHeadCoordinator {
    pub fn new() -> Self {
        Self::default()
    }

    /// Acquires non-overlapping `mask` bits on `(chain_id, chunk_id)`.
    pub async fn lock_subblocks(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        mask: u32,
    ) -> SubblockLockGuard {
        let eff_mask = mask.max(1);
        let key = (chain_id, chunk_id);
        let slot = {
            let mut map = self.locks.lock();
            Arc::clone(
                map.entry(key)
                    .or_insert_with(|| Arc::new(ChunkLockSlot::new())),
            )
        };
        loop {
            let mut notified = std::pin::pin!(slot.notify.notified());
            // Register waiter BEFORE inspecting `active_mask` so a concurrent Drop::notify_waiters()
            // can never be missed (`P0-1`).
            notified.as_mut().enable();
            {
                let mut st = slot.state.lock();
                if st.1 == 0 && (st.0 & eff_mask) == 0 {
                    st.0 |= eff_mask;
                    return SubblockLockGuard {
                        locks: Arc::clone(&self.locks),
                        key,
                        slot: Arc::clone(&slot),
                        mask: eff_mask,
                    };
                }
            }
            notified.await;
        }
    }

    /// Atomically upgrades an active partial sub-block lock to an exclusive `u32::MAX` barrier
    /// without allowing new writers to slip in while existing siblings drain (`B-P1-2`).
    pub async fn upgrade_to_full(&self, mut guard: SubblockLockGuard) -> SubblockLockGuard {
        if guard.mask == u32::MAX {
            return guard;
        }
        let key = guard.key;
        let slot = Arc::clone(&guard.slot);
        let acquired_immediately = {
            let mut st = slot.state.lock();
            st.0 &= !guard.mask;
            guard.mask = 0;
            if st.0 == 0 {
                st.0 = u32::MAX;
                true
            } else {
                st.1 = st.1.saturating_add(1);
                false
            }
        };
        drop(guard);
        if acquired_immediately {
            return SubblockLockGuard {
                locks: Arc::clone(&self.locks),
                key,
                slot,
                mask: u32::MAX,
            };
        }
        slot.notify.notify_waiters();
        let bw = BarrierWaiterGuard {
            locks: &self.locks,
            key,
            slot: &slot,
        };
        loop {
            let mut notified = std::pin::pin!(slot.notify.notified());
            notified.as_mut().enable();
            let acquired = {
                let mut st = slot.state.lock();
                if st.0 == 0 {
                    st.0 = u32::MAX;
                    true
                } else {
                    false
                }
            };
            if acquired {
                drop(bw);
                return SubblockLockGuard {
                    locks: Arc::clone(&self.locks),
                    key,
                    slot: Arc::clone(&slot),
                    mask: u32::MAX,
                };
            }
            notified.await;
        }
    }

    /// Atomically stamps `(assigned_version, prev_version)` strictly AFTER payload fetch and
    /// `WriteChecksums::verify` succeed in RAM (`0` version holes on client crash).
    ///
    /// When `O_TRUNC` bumps `min_valid_truncate_seq` above the cached `last_version`'s
    /// `truncate_seq`, `prev` resets cleanly to `effective_committed` (`ChunkVersion::ZERO`) while
    /// keeping `assigned_version` strictly monotonic above any pre-truncate version.
    #[allow(clippy::too_many_arguments)]
    pub fn stamp_next_version(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        chain_epoch: ChainEpoch,
        effective_committed: ChunkVersion,
        allocated_seq: u64,
        truncate_seq: u32,
        min_valid_truncate_seq: u32,
    ) -> (ChunkVersion, ChunkVersion) {
        let mut map = self.last_version.lock();
        let last_seen = map.get(&(chain_id, chunk_id)).copied();
        let prev = last_seen
            .filter(|(v, tseq)| *tseq >= min_valid_truncate_seq && *v >= effective_committed)
            .map(|(v, _)| v)
            .unwrap_or(effective_committed);
        // Ensure monotonic `(epoch, seq)` strictly greater than both `prev` and any pre-truncate
        // `last_seen` so post-`O_TRUNC` writes never collide with older `dsh/` versions.
        let floor_ver = match last_seen {
            Some((lv, _)) if lv > prev => lv,
            _ => prev,
        };
        let seq = if chain_epoch == floor_ver.epoch {
            allocated_seq.max(floor_ver.seq.0.saturating_add(1))
        } else {
            allocated_seq.max(1)
        };
        let assigned = ChunkVersion::new(chain_epoch, zulufs_common::SliceSeq(seq));
        map.insert((chain_id, chunk_id), (assigned, truncate_seq));
        (assigned, prev)
    }

    /// Re-seeds a chunk's Head version pointer after `Epoch E+1` `Splice Handshake` or rollback.
    pub fn reseed_version(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        committed: ChunkVersion,
        truncate_seq: u32,
    ) {
        let mut map = self.last_version.lock();
        if committed == ChunkVersion::ZERO {
            map.remove(&(chain_id, chunk_id));
        } else {
            map.insert((chain_id, chunk_id), (committed, truncate_seq));
        }
    }

    /// Clears all cached Head version pointers and idle lock slots for `chain_id`.
    pub fn clear_chain(&self, chain_id: ChainId) {
        self.last_version
            .lock()
            .retain(|(cid, _), _| *cid != chain_id);
        self.locks.lock().retain(|(cid, _), s| {
            *cid != chain_id || Arc::strong_count(s) > 1 || {
                let st = s.state.lock();
                st.0 != 0 || st.1 != 0
            }
        });
    }
}

struct TailChunkQueueState {
    ready: BTreeMap<ChunkVersion, (ChunkVersion, u32, u32)>,
    last_committed: ChunkVersion,
    last_truncate_seq: u32,
    notify: Arc<Notify>,
}

impl TailChunkQueueState {
    fn new() -> Self {
        Self {
            ready: BTreeMap::new(),
            last_committed: ChunkVersion::ZERO,
            last_truncate_seq: 0,
            notify: Arc::new(Notify::new()),
        }
    }
}

/// Per-chunk ordered retirement tracker on `Tail` (`prev_chunk_v == effective_committed_version`),
/// with per-chunk `Notify` wakeups so concurrent out-of-order `2 MiB` sub-block writes await their
/// predecessor's contiguous `CommitClean` before returning `committed = true` (`ADR-0003`).
#[derive(Default)]
pub struct TailCommitQueue {
    chunks: SyncMutex<HashMap<(ChainId, ChunkId), TailChunkQueueState>>,
}

impl TailCommitQueue {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a completed `Tail` local write and returns either:
    /// - `Ok((highest_ready_ver, merged_mask))` when contiguous prefix starting from `effective_committed`
    ///   can be retired immediately, OR
    /// - `Err(notify)` when a predecessor version has not yet arrived at `Tail` (caller awaits `notify`).
    #[allow(clippy::too_many_arguments)]
    pub fn enqueue_and_drain_contiguous(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        effective_committed: ChunkVersion,
        assigned_version: ChunkVersion,
        prev_version: ChunkVersion,
        subblock_mask: u32,
        truncate_seq: u32,
        min_valid_truncate_seq: u32,
    ) -> std::result::Result<(ChunkVersion, u32), Arc<Notify>> {
        let mut g = self.chunks.lock();
        let st = g
            .entry((chain_id, chunk_id))
            .or_insert_with(TailChunkQueueState::new);
        // B-P1-2: Reset stale `last_committed` on `O_TRUNC` (`min_valid_truncate_seq` bump),
        // retaining only post-truncate queued sub-blocks (`tseq >= min_valid_truncate_seq`)!
        if st.last_truncate_seq < min_valid_truncate_seq {
            st.last_committed = ChunkVersion::ZERO;
            st.last_truncate_seq = min_valid_truncate_seq;
            st.ready
                .retain(|_, &mut (_, _, tseq)| tseq >= min_valid_truncate_seq);
        }
        st.last_truncate_seq = st.last_truncate_seq.max(truncate_seq);
        if effective_committed > st.last_committed {
            st.last_committed = effective_committed;
        }
        st.ready.insert(
            assigned_version,
            (prev_version, subblock_mask, truncate_seq),
        );

        let mut cursor = effective_committed.max(st.last_committed);
        let mut highest_ready: Option<ChunkVersion> = None;
        let mut merged_mask = 0u32;
        let mut drained_keys = Vec::new();

        for (&ver, &(pv, mask, _)) in st.ready.iter() {
            if ver <= cursor {
                drained_keys.push(ver);
                continue;
            }
            if pv == cursor {
                cursor = ver;
                highest_ready = Some(ver);
                merged_mask |= mask;
                drained_keys.push(ver);
            } else {
                break;
            }
        }
        for k in drained_keys {
            st.ready.remove(&k);
        }
        match highest_ready {
            Some(v) => Ok((v, merged_mask)),
            None => Err(Arc::clone(&st.notify)),
        }
    }

    /// Re-drains any newly contiguous entries in `ready` after `effective_committed` advances
    /// (prevents out-of-order `Tail` waiters from stalling when a predecessor commits while they
    /// were already parked, `P0-2`, `B-P1-2`).
    pub fn try_drain_contiguous(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        effective_committed: ChunkVersion,
        min_valid_truncate_seq: u32,
    ) -> Option<(ChunkVersion, u32)> {
        let mut g = self.chunks.lock();
        let st = g.get_mut(&(chain_id, chunk_id))?;
        if st.last_truncate_seq < min_valid_truncate_seq {
            st.last_committed = ChunkVersion::ZERO;
            st.last_truncate_seq = min_valid_truncate_seq;
            st.ready
                .retain(|_, &mut (_, _, tseq)| tseq >= min_valid_truncate_seq);
        }
        if effective_committed > st.last_committed {
            st.last_committed = effective_committed;
        }
        let mut cursor = effective_committed.max(st.last_committed);
        let mut highest_ready: Option<ChunkVersion> = None;
        let mut merged_mask = 0u32;
        let mut drained_keys = Vec::new();
        for (&ver, &(pv, mask, _)) in st.ready.iter() {
            if ver <= cursor {
                drained_keys.push(ver);
                continue;
            }
            if pv == cursor {
                cursor = ver;
                highest_ready = Some(ver);
                merged_mask |= mask;
                drained_keys.push(ver);
            } else {
                break;
            }
        }
        for k in drained_keys {
            st.ready.remove(&k);
        }
        highest_ready.map(|v| (v, merged_mask))
    }

    /// Resets per-chunk queue state and wakes any parked waiters (used on `Delete`, `Tombstone`,
    /// and final whole-chain rollback `CraqCommitClean(rollback_uncommitted_above = true)`).
    pub fn reset_chunk(&self, chain_id: ChainId, chunk_id: ChunkId) {
        let notify = {
            let mut g = self.chunks.lock();
            g.remove(&(chain_id, chunk_id)).map(|st| st.notify)
        };
        if let Some(n) = notify {
            n.notify_waiters();
        }
    }

    /// Prunes queued versions strictly `> ceiling` while preserving valid earlier siblings
    /// `<= ceiling` and waking parked waiters (used on pre-upgrade wakeup probes, `R7 P2-1`).
    pub fn prune_above(&self, chain_id: ChainId, chunk_id: ChunkId, ceiling: ChunkVersion) {
        if ceiling == ChunkVersion::ZERO {
            self.reset_chunk(chain_id, chunk_id);
            return;
        }
        let notify = {
            let mut g = self.chunks.lock();
            if let Some(st) = g.get_mut(&(chain_id, chunk_id)) {
                st.ready.retain(|&ver, _| ver <= ceiling);
                let can_evict = st.ready.is_empty() && Arc::strong_count(&st.notify) == 1;
                let n = Arc::clone(&st.notify);
                if can_evict {
                    g.remove(&(chain_id, chunk_id));
                }
                Some(n)
            } else {
                None
            }
        };
        if let Some(n) = notify {
            n.notify_waiters();
        }
    }

    /// Records that `Tail` durably committed `committed_ver` and wakes any waiting out-of-order
    /// sub-block handlers on `(chain_id, chunk_id)`.
    pub fn mark_committed_and_notify(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        committed_ver: ChunkVersion,
    ) {
        let notify = {
            let mut g = self.chunks.lock();
            if let Some(st) = g.get_mut(&(chain_id, chunk_id)) {
                if committed_ver > st.last_committed {
                    st.last_committed = committed_ver;
                }
                let can_evict = st.ready.is_empty() && Arc::strong_count(&st.notify) == 1;
                let n = Arc::clone(&st.notify);
                if can_evict {
                    g.remove(&(chain_id, chunk_id));
                }
                Some(n)
            } else {
                None
            }
        };
        if let Some(n) = notify {
            n.notify_waiters();
        }
    }

    /// Returns a `Notify` handle if `last_committed < target_ver` for `(chain_id, chunk_id)`.
    pub fn waiter_for_version(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        target_ver: ChunkVersion,
    ) -> Option<Arc<Notify>> {
        let g = self.chunks.lock();
        match g.get(&(chain_id, chunk_id)) {
            Some(st) if st.last_committed < target_ver => Some(Arc::clone(&st.notify)),
            _ => None,
        }
    }

    pub fn clear_chain(&self, chain_id: ChainId) {
        let mut notifies = Vec::new();
        {
            let mut g = self.chunks.lock();
            g.retain(|(cid, _), st| {
                if *cid == chain_id {
                    notifies.push(Arc::clone(&st.notify));
                    false
                } else {
                    true
                }
            });
        }
        for n in notifies {
            n.notify_waiters();
        }
    }
}

/// Per-chain `Epoch E+1` splice barrier gating writes AND `CraqQueryCommittedVersion`/dirty reads.
#[derive(Default)]
pub struct SpliceGate {
    spliced_epoch: RwLock<HashMap<ChainId, ChainEpoch>>,
    locks: SyncMutex<HashMap<ChainId, Arc<AsyncMutex<()>>>>,
}

impl SpliceGate {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn is_spliced(&self, chain_id: ChainId, epoch: ChainEpoch) -> bool {
        self.spliced_epoch
            .read()
            .get(&chain_id)
            .is_some_and(|&ep| ep >= epoch)
    }

    #[inline]
    pub fn mark_spliced(&self, chain_id: ChainId, epoch: ChainEpoch) {
        let mut g = self.spliced_epoch.write();
        let cur = g.entry(chain_id).or_insert(ChainEpoch(0));
        if epoch > *cur {
            *cur = epoch;
        }
    }

    pub fn chain_lock(&self, chain_id: ChainId) -> Arc<AsyncMutex<()>> {
        let mut g = self.locks.lock();
        Arc::clone(
            g.entry(chain_id)
                .or_insert_with(|| Arc::new(AsyncMutex::new(()))),
        )
    }
}
