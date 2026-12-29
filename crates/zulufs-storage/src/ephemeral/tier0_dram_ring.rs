//! Fixed-slot pre-allocated Tier-0 DRAM Ring with CQE-completion-bounded `DramDmaReadLease`,
//! exact O(active-spills) anti-ABA spill guards, and seamless NVMe `Ephemeral` spill
//! (`ADR-0005` / Milestone M5 `#6`).

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use bytes::Bytes;
use parking_lot::Mutex;
use zulufs_common::{ChunkKvKey, Result, ZulufsError, ephemeral_block_xxh3_64};
use zulufs_io::FixedBufSlice;
use zulufs_kv::KvEngine;
use zulufs_transport::{ExternalDmaRegion, RdmaDualPdServer, UnregisteredExternalRegion};

use crate::engine::meta_store::EphemeralKey;
use crate::ephemeral::dma_lease::{DramDmaReadLease, PinnedDramRead};
use crate::worker::{
    EphemeralCaller, EphemeralReadOutcome, EphemeralReadReq, EphemeralWriteReq,
    PinnedEphemeralReadOutcome, StorageTarget,
};

/// Configuration for [`Tier0DramRing`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tier0DramRingConfig {
    /// Number of pre-allocated fixed DRAM slots (default `64`).
    pub slot_count: usize,
    /// Fixed byte capacity per DRAM slot (default `256 KiB`; larger payloads bypass to NVMe).
    pub slot_bytes: usize,
}

impl Default for Tier0DramRingConfig {
    fn default() -> Self {
        Self {
            slot_count: 64,
            slot_bytes: 256 * 1024,
        }
    }
}

/// Outcome of a [`Tier0DramRing::put_or_spill`] write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tier0PutOutcome {
    pub stored_in_dram: bool,
    pub byte_len: u32,
    pub xxh3_64_digest: u64,
}

/// Outcome of a [`Tier0DramRing::get_pinned_or_spill`] read.
#[derive(Debug)]
pub enum Tier0GetOutcome {
    /// Zero-copy DMA-pinned hit directly in Tier-0 DRAM Ring.
    DramHit(PinnedDramRead),
    /// Verified `xxh3_64` hit spilled on NVMe `Ephemeral` tier.
    SpillHit(Bytes),
    /// Clean `CacheMiss` (absent or NVMe anti-`NaN` digest mismatch).
    Miss,
}

/// Zero-copy RMA-oriented outcome of [`Tier0DramRing::get_pinned_or_spill_rma`] avoiding heap
/// bounce copies for `< 2 MiB` `Fifo4K` NVMe spill hits (`P1-2`).
pub enum Tier0RmaGetOutcome {
    /// Zero-copy DMA-pinned hit directly in Tier-0 DRAM Ring (carrying hardware `lkey` when RDMA active).
    DramHit(PinnedDramRead),
    /// Zero-copy `AlignedBufferPool` `FixedBufSlice` hit spilled in NVMe `Fifo4K` (`0` copies!).
    SpillHitPinned(FixedBufSlice),
    /// Multi-subblock `Slot2M64M` hit spilled on NVMe.
    SpillHitBytes(Bytes),
    /// Clean `CacheMiss`.
    Miss,
}

/// Contiguous page-aligned pre-allocated DRAM arena backing all slots of a [`Tier0DramRing`] so
/// the entire ring can be registered with a single `ibv_reg_mr` under `Client-Facing PD` (`P1-2`).
///
/// Uses `std::alloc::alloc_zeroed` with `4 KiB` alignment (O(1) OS zero-pages) and raw-pointer
/// disjoint slot access synchronized strictly by `RingInner` mutex + `slot.active_dma_pins` +
/// `slot.busy`: writers NEVER touch `[slot_offset..slot_offset+slot_bytes)` while
/// `active_dma_pins > 0` or `busy == true`.
struct DramArena {
    ptr: NonNull<u8>,
    layout: std::alloc::Layout,
}

// SAFETY: Disjoint slot ranges are synchronized by `Tier0DramRing::inner` mutex and per-slot
// `active_dma_pins` / `busy` invariants; concurrent readers only read immutable pinned slots.
unsafe impl Send for DramArena {}
// SAFETY: Shared read/write access to disjoint slots is synchronized by `RingInner` + DMA leases.
unsafe impl Sync for DramArena {}

impl DramArena {
    fn new(total_bytes: usize) -> Arc<Self> {
        let len = total_bytes.max(4096);
        let layout = std::alloc::Layout::from_size_align(len, 4096)
            .expect("valid Tier0DramRing DramArena layout");
        // SAFETY: `layout.size() > 0`; `alloc_zeroed` allocates zeroed page-aligned memory.
        let raw = unsafe { std::alloc::alloc_zeroed(layout) };
        let ptr = NonNull::new(raw).unwrap_or_else(|| std::alloc::handle_alloc_error(layout));
        Arc::new(Self { ptr, layout })
    }

    #[inline]
    fn base_ptr(&self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    #[inline]
    fn len(&self) -> usize {
        self.layout.size()
    }

    /// SAFETY: Caller must hold `RingInner` lock and guarantee `active_dma_pins == 0 && !busy`
    /// on the slot covering `[offset .. offset + src.len())`.
    unsafe fn write_slot(&self, offset: usize, src: &[u8]) {
        debug_assert!(offset.saturating_add(src.len()) <= self.len());
        // SAFETY: Exclusive write to disjoint unpinned slot range inside the arena allocation.
        unsafe {
            std::ptr::copy_nonoverlapping(src.as_ptr(), self.base_ptr().add(offset), src.len());
        }
    }

    /// SAFETY: Caller must guarantee `busy == true` (or `active_dma_pins > 0`) on the slot
    /// covering `[offset .. offset + len)` so no concurrent writer mutates it.
    unsafe fn copy_slot_bytes(&self, offset: usize, len: usize) -> Bytes {
        debug_assert!(offset.saturating_add(len) <= self.len());
        // SAFETY: Immutable slice over pinned/busy slot range inside the arena allocation.
        let slice = unsafe { std::slice::from_raw_parts(self.base_ptr().add(offset), len) };
        Bytes::copy_from_slice(slice)
    }
}

impl Drop for DramArena {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` was allocated by `std::alloc::alloc_zeroed(self.layout)`.
        unsafe { std::alloc::dealloc(self.ptr.as_ptr(), self.layout) };
    }
}

/// Live telemetry counters for [`Tier0DramRing`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Tier0DramRingStats {
    pub dram_hits: u64,
    pub dram_misses: u64,
    pub spill_hits: u64,
    pub spill_evictions: u64,
    pub dram_bypasses: u64,
    pub anti_aba_aborts: u64,
    pub active_pinned_slots: usize,
    pub live_dram_entries: usize,
    pub live_spill_entries: usize,
}

struct DramSlot {
    /// Byte offset inside the contiguous [`DramArena`] backing this slot.
    slot_offset: usize,
    len: usize,
    xxh3_64_digest: u64,
    key: Option<ChunkKvKey>,
    active_dma_pins: Arc<AtomicU32>,
    slot_epoch: u64,
    /// `true` while an out-of-lock victim eviction spill is reading this slot.
    busy: bool,
}

struct RingInner {
    slots: Vec<DramSlot>,
    key_to_slot: HashMap<ChunkKvKey, usize>,
    spill_index: HashSet<ChunkKvKey>,
    /// Active out-of-lock NVMe spills (`key -> spill_seq`), O(concurrent spills) RAM.
    in_flight_spills: HashMap<ChunkKvKey, u64>,
    /// Active out-of-lock victim-evicting puts (`key -> put_seq`), O(concurrent puts) RAM.
    in_flight_puts: HashMap<ChunkKvKey, u64>,
    next_seq: u64,
    clock_hand: usize,
}

impl RingInner {
    fn next_token(&mut self) -> u64 {
        let tok = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1).max(1);
        tok
    }
}

enum ClaimResult {
    InstalledInPlace {
        had_spill: bool,
    },
    SpillVictim {
        slot_idx: usize,
        put_seq: u64,
        victim_key: ChunkKvKey,
        victim_spill_seq: u64,
        victim_offset: usize,
        victim_len: usize,
    },
    AllSlotsPinned {
        spill_seq: u64,
    },
}

/// RAII cleanup guard ensuring cancelled futures never leak `in_flight_spills`, `in_flight_puts`,
/// or `slot.busy = true`.
struct SpillCancelGuard<'a> {
    inner: &'a Mutex<RingInner>,
    spill_entry: Option<(ChunkKvKey, u64)>,
    put_entry: Option<(ChunkKvKey, u64)>,
    busy_slot: Option<usize>,
}

impl<'a> SpillCancelGuard<'a> {
    fn disarm(&mut self) {
        self.spill_entry = None;
        self.put_entry = None;
        self.busy_slot = None;
    }
}

impl Drop for SpillCancelGuard<'_> {
    fn drop(&mut self) {
        if self.spill_entry.is_none() && self.put_entry.is_none() && self.busy_slot.is_none() {
            return;
        }
        let mut inner = self.inner.lock();
        if let Some((k, seq)) = self.spill_entry
            && inner.in_flight_spills.get(&k) == Some(&seq)
        {
            inner.in_flight_spills.remove(&k);
        }
        if let Some((k, seq)) = self.put_entry
            && inner.in_flight_puts.get(&k) == Some(&seq)
        {
            inner.in_flight_puts.remove(&k);
        }
        if let Some(idx) = self.busy_slot {
            inner.slots[idx].busy = false;
        }
    }
}

/// Pre-allocated Tier-0 DRAM Ring with CQE-bounded `DramDmaReadLease`, contiguous single-MR
/// `Client-Facing PD` RDMA registration (`P1-2`), and NVMe spill fallback.
pub struct Tier0DramRing {
    config: Tier0DramRingConfig,
    arena: Arc<DramArena>,
    region: Arc<dyn ExternalDmaRegion>,
    inner: Mutex<RingInner>,
    dram_hits: AtomicU64,
    dram_misses: AtomicU64,
    spill_hits: AtomicU64,
    spill_evictions: AtomicU64,
    dram_bypasses: AtomicU64,
    anti_aba_aborts: AtomicU64,
}

impl Tier0DramRing {
    /// Allocates a new [`Tier0DramRing`] with `config.slot_count` pre-allocated contiguous slots.
    pub fn new(config: Tier0DramRingConfig) -> Self {
        Self::new_with_rdma(config, None)
    }

    /// Allocates a new [`Tier0DramRing`] over one contiguous arena and registers it with
    /// `RdmaDualPdServer::register_client_facing_local_region` when `rdma` is present (`P1-2`).
    pub fn new_with_rdma(config: Tier0DramRingConfig, rdma: Option<&RdmaDualPdServer>) -> Self {
        let slot_count = config.slot_count.max(1);
        let slot_bytes = config.slot_bytes.max(4096);
        let total_bytes = slot_count
            .checked_mul(slot_bytes)
            .expect("Tier0DramRing total arena size overflow");
        let arena = DramArena::new(total_bytes);
        let backing_owner: Arc<dyn Any + Send + Sync> =
            Arc::clone(&arena) as Arc<dyn Any + Send + Sync>;
        let region: Arc<dyn ExternalDmaRegion> = if let Some(server) = rdma {
            // SAFETY: `arena` stays validly allocated inside `backing_owner` until after
            // `ibv_dereg_mr` runs on `RegisteredExternalMr::drop`.
            match unsafe {
                server.register_client_facing_local_region(
                    arena.base_ptr(),
                    arena.len(),
                    Arc::clone(&backing_owner),
                )
            } {
                Ok(reg) => {
                    tracing::info!(
                        arena_bytes = total_bytes,
                        lkey = ?reg.rdma_lkey(),
                        "registered Tier0DramRing contiguous arena under Client-Facing PD"
                    );
                    reg
                }
                Err(err) => {
                    tracing::warn!(
                        arena_bytes = total_bytes,
                        error = %err,
                        "Tier0DramRing Client-Facing PD registration failed; falling back to unregistered arena"
                    );
                    // SAFETY: `arena` stays alive for the lifetime of `backing_owner`.
                    unsafe {
                        UnregisteredExternalRegion::new(
                            arena.base_ptr(),
                            arena.len(),
                            backing_owner,
                        )
                    }
                }
            }
        } else {
            // SAFETY: `arena` stays alive for the lifetime of `backing_owner`.
            unsafe { UnregisteredExternalRegion::new(arena.base_ptr(), arena.len(), backing_owner) }
        };

        let mut slots = Vec::with_capacity(slot_count);
        for idx in 0..slot_count {
            slots.push(DramSlot {
                slot_offset: idx * slot_bytes,
                len: 0,
                xxh3_64_digest: 0,
                key: None,
                active_dma_pins: Arc::new(AtomicU32::new(0)),
                slot_epoch: 1,
                busy: false,
            });
        }
        Self {
            config: Tier0DramRingConfig {
                slot_count,
                slot_bytes,
            },
            arena,
            region,
            inner: Mutex::new(RingInner {
                slots,
                key_to_slot: HashMap::with_capacity(slot_count),
                spill_index: HashSet::new(),
                in_flight_spills: HashMap::new(),
                in_flight_puts: HashMap::new(),
                next_seq: 1,
                clock_hand: 0,
            }),
            dram_hits: AtomicU64::new(0),
            dram_misses: AtomicU64::new(0),
            spill_hits: AtomicU64::new(0),
            spill_evictions: AtomicU64::new(0),
            dram_bypasses: AtomicU64::new(0),
            anti_aba_aborts: AtomicU64::new(0),
        }
    }

    /// Returns the hardware `lkey` of the contiguous DRAM arena if registered under RDMA (`P1-2`).
    #[inline]
    pub fn arena_rdma_lkey(&self) -> Option<u32> {
        self.region.rdma_lkey()
    }

    #[inline]
    pub const fn config(&self) -> Tier0DramRingConfig {
        self.config
    }

    /// Inserts `data` for `key` into Tier-0 DRAM Ring (evicting & spilling an unpinned victim if
    /// full), or seamlessly bypasses DRAM straight to `StorageTarget::write_ephemeral` when
    /// `data.len() > slot_bytes` OR when every DRAM slot currently holds an active DMA pin.
    pub async fn put_or_spill<K: KvEngine>(
        &self,
        target: &StorageTarget<K>,
        key: ChunkKvKey,
        data: &[u8],
    ) -> Result<Tier0PutOutcome> {
        if data.is_empty() {
            return Err(ZulufsError::InvalidArgument(
                "ChunkKvPut payload cannot be empty".to_owned(),
            ));
        }
        let digest = ephemeral_block_xxh3_64(data);

        if data.len() > self.config.slot_bytes {
            let spill_seq = {
                let mut inner = self.inner.lock();
                Self::invalidate_key_locked(&mut inner, &key);
                let seq = inner.next_token();
                inner.in_flight_spills.insert(key, seq);
                seq
            };
            return self
                .bypass_to_nvme_spill(target, key, data, digest, spill_seq)
                .await;
        }

        let claim = {
            let mut inner = self.inner.lock();
            // Cancel any older in-flight spill or superseded victim-evicting put for `key`.
            inner.in_flight_spills.remove(&key);
            inner.in_flight_puts.remove(&key);

            if let Some(&existing_idx) = inner.key_to_slot.get(&key) {
                let is_pinned_or_busy = {
                    let s = &inner.slots[existing_idx];
                    s.busy || s.active_dma_pins.load(Ordering::Acquire) > 0
                };
                if !is_pinned_or_busy {
                    let had_spill = inner.spill_index.remove(&key);
                    let slot = &mut inner.slots[existing_idx];
                    Self::write_slot_in_place(&self.arena, slot, key, data, digest);
                    ClaimResult::InstalledInPlace { had_spill }
                } else {
                    // Detach pinned slot into anonymous pinned state without mutating in-flight DMA buffer!
                    inner.key_to_slot.remove(&key);
                    inner.slots[existing_idx].key = None;
                    Self::claim_free_or_victim_locked(
                        &self.arena,
                        &mut inner,
                        key,
                        data,
                        digest,
                        &self.spill_evictions,
                    )
                }
            } else {
                Self::claim_free_or_victim_locked(
                    &self.arena,
                    &mut inner,
                    key,
                    data,
                    digest,
                    &self.spill_evictions,
                )
            }
        };

        match claim {
            ClaimResult::InstalledInPlace { had_spill } => {
                if had_spill {
                    let _ = target.delete_ephemeral(EphemeralKey::ChunkKv(key)).await;
                }
                Ok(Tier0PutOutcome {
                    stored_in_dram: true,
                    byte_len: data.len() as u32,
                    xxh3_64_digest: digest,
                })
            }
            ClaimResult::AllSlotsPinned { spill_seq } => {
                self.bypass_to_nvme_spill(target, key, data, digest, spill_seq)
                    .await
            }
            ClaimResult::SpillVictim {
                slot_idx,
                put_seq,
                victim_key,
                victim_spill_seq,
                victim_offset,
                victim_len,
            } => {
                let mut cancel_guard = SpillCancelGuard {
                    inner: &self.inner,
                    spill_entry: Some((victim_key, victim_spill_seq)),
                    put_entry: Some((key, put_seq)),
                    busy_slot: Some(slot_idx),
                };

                // SAFETY: `slot.busy == true` blocks all concurrent readers & writers on `slot_idx`.
                let victim_bytes = unsafe { self.arena.copy_slot_bytes(victim_offset, victim_len) };
                // Spill detached victim OUTSIDE the ring mutex.
                let spill_res = target
                    .write_ephemeral(EphemeralWriteReq {
                        key: EphemeralKey::ChunkKv(victim_key),
                        data: victim_bytes,
                    })
                    .await;

                let mut delete_stale_victim = false;
                let mut delete_stale_key_spill = false;
                let installed_in_dram = {
                    let mut inner = self.inner.lock();
                    cancel_guard.disarm();

                    let victim_token_valid =
                        inner.in_flight_spills.get(&victim_key) == Some(&victim_spill_seq);
                    if victim_token_valid {
                        inner.in_flight_spills.remove(&victim_key);
                    }
                    if spill_res.is_ok() {
                        if victim_token_valid {
                            inner.spill_index.insert(victim_key);
                        } else {
                            // Anti-ABA guard (`R1 P0-3`): superseded spill may have overwritten a
                            // newer NVMe spill on disk! Invalidate `spill_index` so readers get a
                            // safe `CacheMiss` instead of stale bytes, and delete from NVMe only
                            // when no newer spill is currently in flight.
                            self.anti_aba_aborts.fetch_add(1, Ordering::Relaxed);
                            inner.spill_index.remove(&victim_key);
                            if !inner.in_flight_spills.contains_key(&victim_key) {
                                delete_stale_victim = true;
                            }
                        }
                    }

                    let put_token_valid = inner.in_flight_puts.get(&key) == Some(&put_seq);
                    if put_token_valid {
                        inner.in_flight_puts.remove(&key);
                    }

                    let can_install = {
                        let slot = &mut inner.slots[slot_idx];
                        slot.busy = false;
                        if put_token_valid && slot.active_dma_pins.load(Ordering::Acquire) == 0 {
                            Self::write_slot_in_place(&self.arena, slot, key, data, digest);
                            true
                        } else {
                            slot.key = None;
                            slot.len = 0;
                            false
                        }
                    };
                    if can_install {
                        delete_stale_key_spill = inner.spill_index.remove(&key);
                        inner.key_to_slot.insert(key, slot_idx);
                        true
                    } else {
                        false
                    }
                };

                if delete_stale_victim {
                    let _ = target
                        .delete_ephemeral(EphemeralKey::ChunkKv(victim_key))
                        .await;
                }
                if delete_stale_key_spill {
                    let _ = target.delete_ephemeral(EphemeralKey::ChunkKv(key)).await;
                }

                Ok(Tier0PutOutcome {
                    stored_in_dram: installed_in_dram,
                    byte_len: data.len() as u32,
                    xxh3_64_digest: digest,
                })
            }
        }
    }

    fn write_slot_in_place(
        arena: &DramArena,
        slot: &mut DramSlot,
        key: ChunkKvKey,
        data: &[u8],
        digest: u64,
    ) {
        // SAFETY: Caller holds `RingInner` lock with `!slot.busy && slot.active_dma_pins == 0`.
        unsafe { arena.write_slot(slot.slot_offset, data) };
        slot.len = data.len();
        slot.xxh3_64_digest = digest;
        slot.key = Some(key);
        slot.slot_epoch = slot.slot_epoch.saturating_add(1);
    }

    fn invalidate_key_locked(inner: &mut RingInner, key: &ChunkKvKey) {
        inner.in_flight_spills.remove(key);
        inner.in_flight_puts.remove(key);
        inner.spill_index.remove(key);
        if let Some(idx) = inner.key_to_slot.remove(key) {
            let slot = &mut inner.slots[idx];
            slot.key = None;
            if slot.active_dma_pins.load(Ordering::Acquire) == 0 && !slot.busy {
                slot.len = 0;
            }
        }
    }

    async fn bypass_to_nvme_spill<K: KvEngine>(
        &self,
        target: &StorageTarget<K>,
        key: ChunkKvKey,
        data: &[u8],
        digest: u64,
        spill_seq: u64,
    ) -> Result<Tier0PutOutcome> {
        self.dram_bypasses.fetch_add(1, Ordering::Relaxed);
        let mut cancel_guard = SpillCancelGuard {
            inner: &self.inner,
            spill_entry: Some((key, spill_seq)),
            put_entry: None,
            busy_slot: None,
        };
        target
            .write_ephemeral(EphemeralWriteReq {
                key: EphemeralKey::ChunkKv(key),
                data: Bytes::copy_from_slice(data),
            })
            .await?;

        let delete_stale = {
            let mut inner = self.inner.lock();
            cancel_guard.disarm();
            if inner.in_flight_spills.get(&key) == Some(&spill_seq) {
                inner.in_flight_spills.remove(&key);
                inner.spill_index.insert(key);
                false
            } else {
                // Superseded bypass write may have clobbered a newer NVMe spill on disk (`R1 P0-3`):
                // evict `spill_index` (safe `CacheMiss`) and delete from NVMe only if no newer spill is active.
                self.anti_aba_aborts.fetch_add(1, Ordering::Relaxed);
                inner.spill_index.remove(&key);
                !inner.in_flight_spills.contains_key(&key)
            }
        };
        if delete_stale {
            let _ = target.delete_ephemeral(EphemeralKey::ChunkKv(key)).await;
        }
        Ok(Tier0PutOutcome {
            stored_in_dram: false,
            byte_len: data.len() as u32,
            xxh3_64_digest: digest,
        })
    }

    /// Reads `key`:
    /// 1. Fast path: pins the DRAM slot with an RAII [`DramDmaReadLease`] (`0` copies).
    /// 2. Spill path: reads from `StorageTarget::read_ephemeral` with `xxh3_64` anti-`NaN` check.
    pub async fn get_pinned_or_spill<K: KvEngine>(
        &self,
        target: &StorageTarget<K>,
        key: ChunkKvKey,
    ) -> Result<Tier0GetOutcome> {
        let check_spill = {
            let inner = self.inner.lock();
            if let Some(&idx) = inner.key_to_slot.get(&key) {
                let slot = &inner.slots[idx];
                if !slot.busy && slot.key == Some(key) {
                    let lease = DramDmaReadLease::acquire(
                        idx,
                        slot.slot_epoch,
                        Arc::clone(&slot.active_dma_pins),
                    );
                    let pinned = PinnedDramRead::new(
                        lease,
                        Arc::clone(&self.region),
                        slot.slot_offset,
                        slot.len,
                        slot.xxh3_64_digest,
                    );
                    self.dram_hits.fetch_add(1, Ordering::Relaxed);
                    return Ok(Tier0GetOutcome::DramHit(pinned));
                }
            }
            self.dram_misses.fetch_add(1, Ordering::Relaxed);
            inner.spill_index.contains(&key)
        };

        if !check_spill {
            return Ok(Tier0GetOutcome::Miss);
        }

        match target
            .read_ephemeral(EphemeralReadReq {
                key: EphemeralKey::ChunkKv(key),
                caller: EphemeralCaller::ChunkKv,
            })
            .await?
        {
            EphemeralReadOutcome::Hit(bytes) => {
                self.spill_hits.fetch_add(1, Ordering::Relaxed);
                Ok(Tier0GetOutcome::SpillHit(bytes))
            }
            EphemeralReadOutcome::CacheMiss => {
                self.inner.lock().spill_index.remove(&key);
                Ok(Tier0GetOutcome::Miss)
            }
        }
    }

    /// Zero-copy RMA variant of [`Self::get_pinned_or_spill`] returning `PinnedPool`
    /// (`FixedBufSlice`) directly for `< 2 MiB` `Fifo4K` NVMe spill hits without copying (`P1-2`).
    pub async fn get_pinned_or_spill_rma<K: KvEngine>(
        &self,
        target: &StorageTarget<K>,
        key: ChunkKvKey,
    ) -> Result<Tier0RmaGetOutcome> {
        let check_spill = {
            let inner = self.inner.lock();
            if let Some(&idx) = inner.key_to_slot.get(&key) {
                let slot = &inner.slots[idx];
                if !slot.busy && slot.key == Some(key) {
                    let lease = DramDmaReadLease::acquire(
                        idx,
                        slot.slot_epoch,
                        Arc::clone(&slot.active_dma_pins),
                    );
                    let pinned = PinnedDramRead::new(
                        lease,
                        Arc::clone(&self.region),
                        slot.slot_offset,
                        slot.len,
                        slot.xxh3_64_digest,
                    );
                    self.dram_hits.fetch_add(1, Ordering::Relaxed);
                    return Ok(Tier0RmaGetOutcome::DramHit(pinned));
                }
            }
            self.dram_misses.fetch_add(1, Ordering::Relaxed);
            inner.spill_index.contains(&key)
        };

        if !check_spill {
            return Ok(Tier0RmaGetOutcome::Miss);
        }

        match target
            .read_ephemeral_pinned(EphemeralReadReq {
                key: EphemeralKey::ChunkKv(key),
                caller: EphemeralCaller::ChunkKv,
            })
            .await?
        {
            PinnedEphemeralReadOutcome::HitPinned(slice) => {
                self.spill_hits.fetch_add(1, Ordering::Relaxed);
                Ok(Tier0RmaGetOutcome::SpillHitPinned(slice))
            }
            PinnedEphemeralReadOutcome::HitBytes(bytes) => {
                self.spill_hits.fetch_add(1, Ordering::Relaxed);
                Ok(Tier0RmaGetOutcome::SpillHitBytes(bytes))
            }
            PinnedEphemeralReadOutcome::CacheMiss => {
                self.inner.lock().spill_index.remove(&key);
                Ok(Tier0RmaGetOutcome::Miss)
            }
        }
    }

    /// Deletes `key` from DRAM (detaching anonymously if DMA-pinned) and NVMe ephemeral spill.
    pub async fn delete<K: KvEngine>(
        &self,
        target: &StorageTarget<K>,
        key: ChunkKvKey,
    ) -> Result<bool> {
        let existed_local = {
            let mut inner = self.inner.lock();
            inner.in_flight_spills.remove(&key);
            inner.in_flight_puts.remove(&key);
            let in_dram = if let Some(idx) = inner.key_to_slot.remove(&key) {
                let slot = &mut inner.slots[idx];
                slot.key = None;
                if slot.active_dma_pins.load(Ordering::Acquire) == 0 && !slot.busy {
                    slot.len = 0;
                }
                true
            } else {
                false
            };
            let in_spill = inner.spill_index.remove(&key);
            in_dram || in_spill
        };
        let existed_nvme = target.delete_ephemeral(EphemeralKey::ChunkKv(key)).await?;
        Ok(existed_local || existed_nvme)
    }

    /// Returns a live telemetry snapshot of DRAM ring hits, spills, bypasses, and pinned slots.
    pub fn stats(&self) -> Tier0DramRingStats {
        let inner = self.inner.lock();
        let active_pinned_slots = inner
            .slots
            .iter()
            .filter(|s| s.active_dma_pins.load(Ordering::Acquire) > 0)
            .count();
        Tier0DramRingStats {
            dram_hits: self.dram_hits.load(Ordering::Relaxed),
            dram_misses: self.dram_misses.load(Ordering::Relaxed),
            spill_hits: self.spill_hits.load(Ordering::Relaxed),
            spill_evictions: self.spill_evictions.load(Ordering::Relaxed),
            dram_bypasses: self.dram_bypasses.load(Ordering::Relaxed),
            anti_aba_aborts: self.anti_aba_aborts.load(Ordering::Relaxed),
            active_pinned_slots,
            live_dram_entries: inner.key_to_slot.len(),
            live_spill_entries: inner.spill_index.len(),
        }
    }

    fn claim_free_or_victim_locked(
        arena: &DramArena,
        inner: &mut RingInner,
        key: ChunkKvKey,
        data: &[u8],
        digest: u64,
        spill_evictions: &AtomicU64,
    ) -> ClaimResult {
        let n = inner.slots.len();
        // Pass 1: find any free unpinned non-busy slot.
        for offset in 0..n {
            let idx = (inner.clock_hand + offset) % n;
            let slot = &inner.slots[idx];
            if slot.key.is_none() && !slot.busy && slot.active_dma_pins.load(Ordering::Acquire) == 0
            {
                inner.clock_hand = (idx + 1) % n;
                let had_spill = inner.spill_index.remove(&key);
                Self::write_slot_in_place(arena, &mut inner.slots[idx], key, data, digest);
                inner.key_to_slot.insert(key, idx);
                return ClaimResult::InstalledInPlace { had_spill };
            }
        }

        // Pass 2: clock-hand eviction of an unpinned non-busy live victim slot.
        for offset in 0..n {
            let idx = (inner.clock_hand + offset) % n;
            let slot = &inner.slots[idx];
            if !slot.busy
                && slot.active_dma_pins.load(Ordering::Acquire) == 0
                && let Some(victim_key) = slot.key
            {
                inner.clock_hand = (idx + 1) % n;
                inner.key_to_slot.remove(&victim_key);
                let victim_spill_seq = inner.next_token();
                let put_seq = inner.next_token();
                inner.in_flight_spills.insert(victim_key, victim_spill_seq);
                inner.in_flight_puts.insert(key, put_seq);
                let slot = &mut inner.slots[idx];
                slot.busy = true;
                slot.key = None;
                let victim_offset = slot.slot_offset;
                let victim_len = slot.len;
                spill_evictions.fetch_add(1, Ordering::Relaxed);
                return ClaimResult::SpillVictim {
                    slot_idx: idx,
                    put_seq,
                    victim_key,
                    victim_spill_seq,
                    victim_offset,
                    victim_len,
                };
            }
        }

        // Atomically register bypass spill token BEFORE dropping `inner` lock (`R1 P0-3`).
        inner.spill_index.remove(&key);
        let spill_seq = inner.next_token();
        inner.in_flight_spills.insert(key, spill_seq);
        ClaimResult::AllSlotsPinned { spill_seq }
    }
}
