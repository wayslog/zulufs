//! Daemon-owned partitioned Read/Write slab lease allocator with generation monotonicity,
//! `Arc<ShmRegion>` pinning across quarantine, and backpressure (`ADR-0004`).

use std::collections::VecDeque;
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::Notify;
use zulufs_common::{Result, ZulufsError};

use crate::ring_abi::{ShmRegion, SlabToken};
pub use crate::scm_rights::{SlabAllocatorSnapshot, SlabPoolKind, SlabState};

/// Owned slab lease pinned to its `Arc<ShmRegion>` so `munmap` can NEVER execute while a
/// quarantined slab awaits hardware `QpDrainFenceToken` completion (`P1-2`).
#[derive(Clone)]
pub struct SlabLease {
    pub session_id: u64,
    pub slab_index: u32,
    pub generation: u32,
    pub kind: SlabPoolKind,
    pub shm: Arc<ShmRegion>,
}

impl std::fmt::Debug for SlabLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlabLease")
            .field("session_id", &self.session_id)
            .field("slab_index", &self.slab_index)
            .field("generation", &self.generation)
            .field("kind", &self.kind)
            .finish()
    }
}

struct AllocatorInner {
    states: Vec<SlabState>,
    free_read_indices: VecDeque<u32>,
}

/// Per-session daemon-owned slab state machine enforcing read/write isolation and generation fencing.
pub struct SlabAllocator {
    session_id: u64,
    read_slab_count: u32,
    write_slab_count: u32,
    shm: Arc<ShmRegion>,
    inner: Mutex<AllocatorInner>,
    read_avail_notify: Notify,
}

impl SlabAllocator {
    pub fn new(session_id: u64, shm: Arc<ShmRegion>) -> Self {
        let layout = shm.layout();
        let total = layout.total_slabs() as usize;
        let mut states = Vec::with_capacity(total);
        let mut free_read_indices = VecDeque::with_capacity(layout.read_slab_count as usize);
        for i in 0..layout.read_slab_count {
            states.push(SlabState::Free { last_generation: 0 });
            free_read_indices.push_back(i);
        }
        for _ in 0..layout.write_slab_count {
            states.push(SlabState::Free { last_generation: 0 });
        }
        Self {
            session_id,
            read_slab_count: layout.read_slab_count,
            write_slab_count: layout.write_slab_count,
            shm,
            inner: Mutex::new(AllocatorInner {
                states,
                free_read_indices,
            }),
            read_avail_notify: Notify::new(),
        }
    }

    #[inline]
    pub fn pool_kind(&self, slab_index: u32) -> Option<SlabPoolKind> {
        if slab_index < self.read_slab_count {
            Some(SlabPoolKind::Read)
        } else if slab_index < self.read_slab_count + self.write_slab_count {
            Some(SlabPoolKind::Write)
        } else {
            None
        }
    }

    #[inline]
    fn next_generation(prev: u32) -> u32 {
        let next = prev.wrapping_add(1);
        if next == 0 { 1 } else { next }
    }

    /// Leases all initial `Write` slabs (`Free -> LeasedToClient`) to pre-populate `free_write_ring`.
    pub fn lease_all_initial_write_slabs(&self) -> Vec<SlabToken> {
        let mut g = self.inner.lock();
        let mut tokens = Vec::with_capacity(self.write_slab_count as usize);
        for idx in self.read_slab_count..(self.read_slab_count + self.write_slab_count) {
            if let SlabState::Free { last_generation } = g.states[idx as usize] {
                let generation = Self::next_generation(last_generation);
                g.states[idx as usize] = SlabState::LeasedToClient { generation };
                tokens.push(SlabToken {
                    slab_index: idx,
                    generation,
                });
            }
        }
        tokens
    }

    /// Acquires a `Free` `Read` slab (`Free -> InFlight`) with async backpressure if exhausted.
    pub async fn acquire_read_slab(&self) -> SlabLease {
        loop {
            let notified = self.read_avail_notify.notified();
            {
                let mut g = self.inner.lock();
                if let Some(idx) = g.free_read_indices.pop_front()
                    && let SlabState::Free { last_generation } = g.states[idx as usize]
                {
                    let generation = Self::next_generation(last_generation);
                    g.states[idx as usize] = SlabState::InFlight { generation };
                    return SlabLease {
                        session_id: self.session_id,
                        slab_index: idx,
                        generation,
                        kind: SlabPoolKind::Read,
                        shm: Arc::clone(&self.shm),
                    };
                }
            }
            notified.await;
        }
    }

    /// Non-blocking `try_acquire_read_slab` for testing & bounded wait callers.
    pub fn try_acquire_read_slab(&self) -> Option<SlabLease> {
        let mut g = self.inner.lock();
        let idx = g.free_read_indices.pop_front()?;
        if let SlabState::Free { last_generation } = g.states[idx as usize] {
            let generation = Self::next_generation(last_generation);
            g.states[idx as usize] = SlabState::InFlight { generation };
            return Some(SlabLease {
                session_id: self.session_id,
                slab_index: idx,
                generation,
                kind: SlabPoolKind::Read,
                shm: Arc::clone(&self.shm),
            });
        }
        None
    }

    /// Transitions an `InFlight` Read slab to `CompletedAwaitingClientRelease` after populating SHM.
    pub fn mark_read_completed_awaiting_client(&self, lease: &SlabLease) -> Result<()> {
        if lease.session_id != self.session_id || lease.kind != SlabPoolKind::Read {
            return Err(ZulufsError::InvalidArgument(
                "expected Read slab for this session".into(),
            ));
        }
        let mut g = self.inner.lock();
        let st = g
            .states
            .get_mut(lease.slab_index as usize)
            .ok_or_else(|| ZulufsError::InvalidArgument("slab_index out of bounds".into()))?;
        if *st
            != (SlabState::InFlight {
                generation: lease.generation,
            })
        {
            return Err(ZulufsError::InvalidArgument(format!(
                "invalid state transition to CompletedAwaitingClientRelease for slab {}: {st:?}",
                lease.slab_index
            )));
        }
        *st = SlabState::CompletedAwaitingClientRelease {
            generation: lease.generation,
        };
        Ok(())
    }

    /// Processes a client `return_read_ring` token (`CompletedAwaitingClientRelease -> Free`).
    pub fn complete_client_read_release(&self, tok: SlabToken) -> bool {
        if self.pool_kind(tok.slab_index) != Some(SlabPoolKind::Read) {
            return false;
        }
        let mut g = self.inner.lock();
        let Some(st) = g.states.get_mut(tok.slab_index as usize) else {
            return false;
        };
        if *st
            == (SlabState::CompletedAwaitingClientRelease {
                generation: tok.generation,
            })
        {
            *st = SlabState::Free {
                last_generation: tok.generation,
            };
            g.free_read_indices.push_back(tok.slab_index);
            drop(g);
            self.read_avail_notify.notify_one();
            return true;
        }
        false
    }

    /// Releases an unused/failed `InFlight` Read slab directly back to `Free` (when no DMA was
    /// issued or remote peer was never touched).
    pub fn abort_read_slab_to_free(&self, lease: &SlabLease) {
        if lease.session_id != self.session_id || lease.kind != SlabPoolKind::Read {
            return;
        }
        let mut g = self.inner.lock();
        if let Some(st) = g.states.get_mut(lease.slab_index as usize)
            && *st
                == (SlabState::InFlight {
                    generation: lease.generation,
                })
        {
            *st = SlabState::Free {
                last_generation: lease.generation,
            };
            g.free_read_indices.push_back(lease.slab_index);
            drop(g);
            self.read_avail_notify.notify_one();
        }
    }

    /// Validates an untrusted client `SqEntry` write-slab claim (`LeasedToClient -> InFlight`).
    pub fn accept_client_write_slab(&self, slab_index: u32, generation: u32) -> Result<SlabLease> {
        if self.pool_kind(slab_index) != Some(SlabPoolKind::Write) {
            return Err(ZulufsError::InvalidArgument(format!(
                "slab {slab_index} is not a Write slab"
            )));
        }
        let mut g = self.inner.lock();
        let st = g
            .states
            .get_mut(slab_index as usize)
            .ok_or_else(|| ZulufsError::InvalidArgument("slab_index out of bounds".into()))?;
        if *st != (SlabState::LeasedToClient { generation }) {
            return Err(ZulufsError::InvalidArgument(format!(
                "write slab {slab_index} generation {generation} rejected (state={st:?})"
            )));
        }
        *st = SlabState::InFlight { generation };
        Ok(SlabLease {
            session_id: self.session_id,
            slab_index,
            generation,
            kind: SlabPoolKind::Write,
            shm: Arc::clone(&self.shm),
        })
    }

    /// Completes an `InFlight` Write slab normally and immediately re-leases it with a fresh
    /// monotonic generation (`InFlight -> LeasedToClient { next_gen }`) for `free_write_ring`.
    pub fn release_write_slab_for_reuse(&self, lease: &SlabLease) -> Option<SlabToken> {
        if lease.session_id != self.session_id || lease.kind != SlabPoolKind::Write {
            return None;
        }
        let mut g = self.inner.lock();
        let st = g.states.get_mut(lease.slab_index as usize)?;
        if *st
            != (SlabState::InFlight {
                generation: lease.generation,
            })
        {
            return None;
        }
        let next_gen = Self::next_generation(lease.generation);
        *st = SlabState::LeasedToClient {
            generation: next_gen,
        };
        Some(SlabToken {
            slab_index: lease.slab_index,
            generation: next_gen,
        })
    }

    /// Transitions an `InFlight` slab (Read or Write) to `Quarantined`.
    pub fn mark_quarantined(&self, lease: &SlabLease, quarantine_id: u64) -> bool {
        if lease.session_id != self.session_id {
            return false;
        }
        let mut g = self.inner.lock();
        let Some(st) = g.states.get_mut(lease.slab_index as usize) else {
            return false;
        };
        if *st
            == (SlabState::InFlight {
                generation: lease.generation,
            })
        {
            *st = SlabState::Quarantined {
                generation: lease.generation,
                quarantine_id,
            };
            return true;
        }
        false
    }

    /// Releases a `Quarantined` slab ONLY after `QpDrainFenceToken` completes.
    ///
    /// - For a `Read` slab: returns `Free` and wakes waiting readers (`returns None`).
    /// - For a `Write` slab on a **live** session (`session_alive = true`): transitions directly
    ///   to `LeasedToClient { next_gen }` and returns `Some(SlabToken)` to push onto `free_write_ring` (`P1-2`).
    /// - For a `Write` slab on a **closed** session (`session_alive = false`): transitions to `Free` (`returns None`).
    pub fn release_from_quarantine(
        &self,
        lease: &SlabLease,
        session_alive: bool,
    ) -> Option<SlabToken> {
        if lease.session_id != self.session_id {
            return None;
        }
        let mut g = self.inner.lock();
        let st = g.states.get_mut(lease.slab_index as usize)?;
        let SlabState::Quarantined { generation, .. } = *st else {
            return None;
        };
        if generation != lease.generation {
            return None;
        }
        match lease.kind {
            SlabPoolKind::Read => {
                *st = SlabState::Free {
                    last_generation: generation,
                };
                g.free_read_indices.push_back(lease.slab_index);
                drop(g);
                self.read_avail_notify.notify_one();
                None
            }
            SlabPoolKind::Write => {
                if session_alive {
                    let next_gen = Self::next_generation(generation);
                    *st = SlabState::LeasedToClient {
                        generation: next_gen,
                    };
                    Some(SlabToken {
                        slab_index: lease.slab_index,
                        generation: next_gen,
                    })
                } else {
                    *st = SlabState::Free {
                        last_generation: generation,
                    };
                    None
                }
            }
        }
    }

    /// Reclaims all non-`InFlight` (`LeasedToClient` / `CompletedAwaitingClientRelease`) slabs
    /// immediately on `EPOLLHUP`/EOF worker death, returning counts of `(reclaimed, still_in_flight_or_quarantined)`.
    pub fn reclaim_idle_on_disconnect(&self) -> (usize, usize) {
        let mut g = self.inner.lock();
        let mut reclaimed = 0usize;
        let mut active = 0usize;
        for idx in 0..g.states.len() {
            match g.states[idx] {
                SlabState::LeasedToClient { generation } => {
                    g.states[idx] = SlabState::Free {
                        last_generation: generation,
                    };
                    reclaimed += 1;
                }
                SlabState::CompletedAwaitingClientRelease { generation } => {
                    g.states[idx] = SlabState::Free {
                        last_generation: generation,
                    };
                    if (idx as u32) < self.read_slab_count {
                        g.free_read_indices.push_back(idx as u32);
                    }
                    reclaimed += 1;
                }
                SlabState::InFlight { .. } | SlabState::Quarantined { .. } => {
                    active += 1;
                }
                SlabState::Free { .. } => {}
            }
        }
        drop(g);
        if reclaimed > 0 {
            self.read_avail_notify.notify_waiters();
        }
        (reclaimed, active)
    }

    /// Inspects current state of `slab_index` (for diagnostics & chaos verification).
    pub fn slab_state(&self, slab_index: u32) -> Option<SlabState> {
        self.inner.lock().states.get(slab_index as usize).copied()
    }

    /// Counts `(free, leased_or_awaiting, in_flight, quarantined)` across all slabs.
    pub fn stats(&self) -> (usize, usize, usize, usize) {
        let g = self.inner.lock();
        let (mut free, mut leased, mut in_flight, mut quarantined) = (0, 0, 0, 0);
        for st in &g.states {
            match st {
                SlabState::Free { .. } => free += 1,
                SlabState::LeasedToClient { .. }
                | SlabState::CompletedAwaitingClientRelease { .. } => leased += 1,
                SlabState::InFlight { .. } => in_flight += 1,
                SlabState::Quarantined { .. } => quarantined += 1,
            }
        }
        (free, leased, in_flight, quarantined)
    }

    /// Exports an exact snapshot of all slab states & generations for `< 50 ms` cutover (`ADR-0007`).
    pub fn export_snapshot(&self) -> SlabAllocatorSnapshot {
        let g = self.inner.lock();
        SlabAllocatorSnapshot {
            read_slab_count: self.read_slab_count,
            write_slab_count: self.write_slab_count,
            states: g.states.clone(),
        }
    }

    /// Reconstructs a [`SlabAllocator`] on a standby Mount Daemon from a drained cutover snapshot.
    /// Rejects any snapshot containing `InFlight` or `Quarantined` slabs (`Plan P2-1`).
    pub fn from_snapshot(
        session_id: u64,
        shm: Arc<ShmRegion>,
        snap: SlabAllocatorSnapshot,
    ) -> Result<Self> {
        let layout = shm.layout();
        if snap.read_slab_count != layout.read_slab_count
            || snap.write_slab_count != layout.write_slab_count
            || snap.states.len() != layout.total_slabs() as usize
        {
            return Err(ZulufsError::InvalidArgument(
                "SlabAllocatorSnapshot geometry does not match ShmLayout".into(),
            ));
        }
        let mut free_read_indices = VecDeque::with_capacity(layout.read_slab_count as usize);
        for (idx, st) in snap.states.iter().enumerate() {
            match *st {
                SlabState::InFlight { .. } | SlabState::Quarantined { .. } => {
                    return Err(ZulufsError::Busy(format!(
                        "refusing to adopt non-drained slab {idx} in state {st:?}"
                    )));
                }
                SlabState::Free { .. } if (idx as u32) < layout.read_slab_count => {
                    free_read_indices.push_back(idx as u32);
                }
                _ => {}
            }
        }
        Ok(Self {
            session_id,
            read_slab_count: layout.read_slab_count,
            write_slab_count: layout.write_slab_count,
            shm,
            inner: Mutex::new(AllocatorInner {
                states: snap.states,
                free_read_indices,
            }),
            read_avail_notify: Notify::new(),
        })
    }
}
