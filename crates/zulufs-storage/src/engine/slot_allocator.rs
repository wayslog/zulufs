//! Composable 3-tier durable slot allocator (`SubSlot256K` / `Medium2M` / `Large64M`),
//! 4-layer anti-fragmentation defense, dual-level `ENOSPC` capacity reserves, and
//! `4 KiB`-aligned append-only Ephemeral FIFO spill ring (`SegmentRole::Ephemeral`).

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde::{Deserialize, Serialize};

use zulufs_common::{
    CHUNK_SIZE_BYTES, CRC_BLOCK_SIZE_BYTES, ExtentRun, PhysicalSlotAddr, Result,
    SUBBLOCK_SIZE_BYTES, SUBBLOCKS_PER_CHUNK, SUBSLOT_256K_BYTES, SegmentRole, SliceId,
    ZulufsError, monotonic_now_ms,
};
use zulufs_kv::{SliceSegMeta, SliceSegMetaDelta};

use crate::engine::meta_store::{EphemeralEntryMeta, EphemeralKey};
use crate::engine::segment::SegmentLayout;

/// Number of `2 MiB` units inside a single `64 MiB` slab.
pub const UNITS_2M_PER_SLAB: u32 = SUBBLOCKS_PER_CHUNK as u32;
/// Number of `256 KiB` sub-slots inside a single `2 MiB` carrier unit.
pub const SUBSLOTS_256K_PER_UNIT: u32 = (SUBBLOCK_SIZE_BYTES / SUBSLOT_256K_BYTES) as u32;

/// Allocation intent controlling access to the per-slice CoW turnover reserve (`ADR-0002`, `ADR-0011`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AllocIntent {
    /// New chunk allocation or net capacity growth; blocked at the soft watermark so internal
    /// CoW turnover reserve slabs remain protected.
    NewChunk,
    /// Zero-net-growth internal turnover: `Shadow Slot` overwrites, `TinyKV -> 256 KiB` promotion,
    /// `popcount <= 3` sparse-slab evacuation, or corrupt-block relocation.
    CowTurnover,
}

/// Newly created durable segment metadata that must be persisted as a base `Put` in `chunk_meta`.
#[derive(Debug, Clone)]
pub struct NewlyCreatedSegment {
    pub segment_id: u16,
    pub initial_meta: SliceSegMeta,
}

/// Type alias for a `(segment_id, SliceSegMetaDelta)` mutation pair.
pub type SegDelta = (u16, SliceSegMetaDelta);
/// Type alias for a relocated `2 MiB` unit destination and its corresponding bitmap delta.
pub type EvacDest2M = ((u16, u16), SegDelta);
/// Type alias for a relocated `256 KiB` sub-slot destination and its corresponding bitmap deltas.
pub type EvacDest256K = (PhysicalSlotAddr, Vec<SegDelta>);

/// Result of allocating a single `SubSlot256K` (`256 KiB`) slot.
#[derive(Debug, Clone)]
pub struct SubSlot256KAlloc {
    pub addr: PhysicalSlotAddr,
    pub deltas: Vec<(u16, SliceSegMetaDelta)>,
    pub new_segments: Vec<NewlyCreatedSegment>,
}

/// Result of allocating one or more `Medium2M` (`2 MiB`) slots.
#[derive(Debug, Clone)]
pub struct Medium2MAlloc {
    pub units: Vec<(u16, u16)>,
    pub deltas: Vec<(u16, SliceSegMetaDelta)>,
    pub new_segments: Vec<NewlyCreatedSegment>,
}

/// Result of allocating a `64 MiB` chunk: either a contiguous `Large64M` slab or a Layer-3
/// scatter-gather `32 × 2 MiB` fallback when `0` contiguous slabs remain.
#[derive(Debug, Clone)]
pub enum Large64MAlloc {
    Contiguous {
        addr: PhysicalSlotAddr,
        deltas: Vec<(u16, SliceSegMetaDelta)>,
        new_segments: Vec<NewlyCreatedSegment>,
    },
    ScatterGather {
        runs: Vec<ExtentRun>,
        deltas: Vec<(u16, SliceSegMetaDelta)>,
        new_segments: Vec<NewlyCreatedSegment>,
    },
}

/// Per-segment in-RAM durable bitmap and occupancy index.
#[derive(Debug, Clone)]
pub struct DurableSegmentState {
    pub segment_id: u16,
    pub usable_slabs: u32,
    pub meta: SliceSegMeta,
    pub slab_2m_popcount: Vec<u8>,
    pub unit_256k_popcount: Vec<u8>,
}

impl DurableSegmentState {
    fn new_empty(segment_id: u16, usable_slabs: u32) -> Self {
        let units = (usable_slabs * UNITS_2M_PER_SLAB) as usize;
        Self {
            segment_id,
            usable_slabs,
            meta: SliceSegMeta::new(u32::from(segment_id), SegmentRole::Durable),
            slab_2m_popcount: vec![0u8; usable_slabs as usize],
            unit_256k_popcount: vec![0u8; units],
        }
    }

    fn from_recovered(segment_id: u16, usable_slabs: u32, meta: SliceSegMeta) -> Result<Self> {
        let mut slab_2m_popcount = vec![0u8; usable_slabs as usize];
        let units = (usable_slabs * UNITS_2M_PER_SLAB) as usize;
        let mut unit_256k_popcount = vec![0u8; units];

        for slab in 0..usable_slabs {
            let mut pop_2m = 0u8;
            for sub in 0..UNITS_2M_PER_SLAB {
                let unit = slab * UNITS_2M_PER_SLAB + sub;
                if meta.is_bit_2m_set(unit) {
                    pop_2m += 1;
                }
                let mut pop_256k = 0u8;
                for k in 0..SUBSLOTS_256K_PER_UNIT {
                    let bit_256k = unit * SUBSLOTS_256K_PER_UNIT + k;
                    if meta.is_bit_256k_set(bit_256k) {
                        pop_256k += 1;
                    }
                }
                unit_256k_popcount[unit as usize] = pop_256k;
                if pop_256k > 0 && !meta.is_bit_2m_set(unit) {
                    return Err(ZulufsError::Codec(format!(
                        "corrupt SliceSegMeta seg={segment_id}: unit {unit} has {pop_256k} 256K bits set without 2M carrier bit"
                    )));
                }
            }
            if meta.is_bit_64m_set(slab) && pop_2m > 0 {
                return Err(ZulufsError::Codec(format!(
                    "corrupt SliceSegMeta seg={segment_id}: slab {slab} has both 64M bit and {pop_2m} 2M bits set"
                )));
            }
            slab_2m_popcount[slab as usize] = pop_2m;
        }

        Ok(Self {
            segment_id,
            usable_slabs,
            meta,
            slab_2m_popcount,
            unit_256k_popcount,
        })
    }

    fn first_free_2m_in_slab(&self, slab: u16) -> Option<u16> {
        let base = u32::from(slab) * UNITS_2M_PER_SLAB;
        for sub in 0..UNITS_2M_PER_SLAB {
            let unit = base + sub;
            if !self.meta.is_bit_2m_set(unit) {
                return Some(unit as u16);
            }
        }
        None
    }

    fn first_free_256k_in_unit(&self, unit_2m: u32) -> Option<u32> {
        let base = unit_2m * SUBSLOTS_256K_PER_UNIT;
        for k in 0..SUBSLOTS_256K_PER_UNIT {
            let bit = base + k;
            if !self.meta.is_bit_256k_set(bit) {
                return Some(bit);
            }
        }
        None
    }
}

/// Snapshot of capacity and fragmentation metrics for one virtual allocator slice.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SliceAllocatorStats {
    pub slice_id: SliceId,
    pub max_durable_slabs: u32,
    pub cow_reserve_slabs: u32,
    pub created_segments: usize,
    pub created_slabs: u32,
    pub free_contiguous_64m_slabs: u32,
    pub partial_slabs_count: u32,
    pub sparse_evacuation_candidates: u32,
    pub used_2m_units: u32,
    pub free_2m_units: u32,
    pub available_new_chunk_2m_units: u32,
}

/// Per-slice durable 3-tier slot allocator implementing the 4-layer anti-fragmentation defense
/// and dual-level `ENOSPC` capacity reserves (`ADR-0002`, `ADR-0010`, `ADR-0011`).
#[derive(Debug)]
pub struct SliceAllocator {
    slice_id: SliceId,
    layout: SegmentLayout,
    max_durable_slabs: u32,
    cow_reserve_slabs: u32,
    segments: BTreeMap<u16, DurableSegmentState>,
    free_slabs: BTreeSet<(u16, u16)>,
    /// Buckets `1..=31` indexed by slab `2 MiB` popcount for Layer-1 most-full-first packing.
    partial_slabs: [BTreeSet<(u16, u16)>; 32],
    /// Buckets `1..=7` indexed by `256 KiB` carrier occupancy for most-full-first `256 KiB` packing.
    partial_256k_carriers: [BTreeSet<(u16, u32)>; 8],
    used_2m_units: u32,
    created_slabs: u32,
    next_segment_id: u16,
}

impl SliceAllocator {
    /// Creates an empty allocator for `slice_id` with configured slab limits.
    pub fn new(
        slice_id: SliceId,
        layout: SegmentLayout,
        max_durable_slabs: u32,
        cow_reserve_slabs: u32,
    ) -> Self {
        Self {
            slice_id,
            layout,
            max_durable_slabs,
            cow_reserve_slabs: cow_reserve_slabs.min(max_durable_slabs),
            segments: BTreeMap::new(),
            free_slabs: BTreeSet::new(),
            partial_slabs: std::array::from_fn(|_| BTreeSet::new()),
            partial_256k_carriers: std::array::from_fn(|_| BTreeSet::new()),
            used_2m_units: 0,
            created_slabs: 0,
            next_segment_id: 0,
        }
    }

    /// Rebuilds the in-RAM allocator indexes from persisted `SliceSegMeta` records on startup.
    pub fn recover_from_seg_metas(
        slice_id: SliceId,
        layout: SegmentLayout,
        max_durable_slabs: u32,
        cow_reserve_slabs: u32,
        recovered: BTreeMap<u16, SliceSegMeta>,
    ) -> Result<Self> {
        let mut alloc = Self::new(slice_id, layout, max_durable_slabs, cow_reserve_slabs);
        let mut remaining_slabs = max_durable_slabs;
        let mut max_seg_id = 0u16;
        let mut had_any = false;

        for (seg_id, meta) in recovered {
            if meta.role != SegmentRole::Durable {
                continue;
            }
            had_any = true;
            max_seg_id = max_seg_id.max(seg_id);
            let usable_slabs = if remaining_slabs > 0 {
                layout.slabs_per_segment.min(remaining_slabs)
            } else {
                layout.slabs_per_segment
            };
            remaining_slabs = remaining_slabs.saturating_sub(usable_slabs);

            let state = DurableSegmentState::from_recovered(seg_id, usable_slabs, meta)?;
            for slab in 0..usable_slabs {
                let slab_u16 = slab as u16;
                if state.meta.is_bit_64m_set(slab) {
                    alloc.used_2m_units += UNITS_2M_PER_SLAB;
                } else {
                    let pop = state.slab_2m_popcount[slab as usize];
                    if pop == 0 {
                        alloc.free_slabs.insert((seg_id, slab_u16));
                    } else if pop < UNITS_2M_PER_SLAB as u8 {
                        alloc.partial_slabs[pop as usize].insert((seg_id, slab_u16));
                        alloc.used_2m_units += u32::from(pop);
                    } else {
                        alloc.used_2m_units += UNITS_2M_PER_SLAB;
                    }
                }
            }
            for (unit_idx, &pop_256k) in state.unit_256k_popcount.iter().enumerate() {
                if pop_256k > 0 && pop_256k < SUBSLOTS_256K_PER_UNIT as u8 {
                    alloc.partial_256k_carriers[pop_256k as usize]
                        .insert((seg_id, unit_idx as u32));
                }
            }

            alloc.created_slabs += usable_slabs;
            alloc.segments.insert(seg_id, state);
        }

        if had_any {
            alloc.next_segment_id = max_seg_id.saturating_add(1);
        }
        Ok(alloc)
    }

    /// Returns this slice's [`SliceId`].
    #[inline]
    pub const fn slice_id(&self) -> SliceId {
        self.slice_id
    }

    /// Total `2 MiB` capacity units in this slice.
    #[inline]
    pub const fn total_capacity_2m_units(&self) -> u32 {
        self.max_durable_slabs * UNITS_2M_PER_SLAB
    }

    /// Total `2 MiB` units reserved exclusively for `AllocIntent::CowTurnover`.
    #[inline]
    pub const fn cow_reserve_2m_units(&self) -> u32 {
        self.cow_reserve_slabs * UNITS_2M_PER_SLAB
    }

    /// Total remaining free `2 MiB` units (including CoW reserve and not-yet-created segments).
    #[inline]
    pub const fn free_2m_units(&self) -> u32 {
        self.total_capacity_2m_units()
            .saturating_sub(self.used_2m_units)
    }

    /// Remaining `2 MiB` units available to `AllocIntent::NewChunk` before hitting the soft watermark.
    #[inline]
    pub const fn available_new_chunk_2m_units(&self) -> u32 {
        self.free_2m_units()
            .saturating_sub(self.cow_reserve_2m_units())
    }

    /// Number of currently free contiguous `64 MiB` slabs (both in open segments and uncreated capacity).
    #[inline]
    pub fn free_contiguous_64m_slabs(&self) -> u32 {
        let uncreated_slabs = self.max_durable_slabs.saturating_sub(self.created_slabs);
        self.free_slabs.len() as u32 + uncreated_slabs
    }

    /// Returns a reference to all durable segment states in this slice.
    #[inline]
    pub fn segments(&self) -> &BTreeMap<u16, DurableSegmentState> {
        &self.segments
    }

    /// Returns a mutable reference to a durable segment state.
    #[inline]
    pub fn segment_mut(&mut self, segment_id: u16) -> Option<&mut DurableSegmentState> {
        self.segments.get_mut(&segment_id)
    }

    /// Returns capacity and fragmentation statistics for this slice.
    pub fn stats(&self) -> SliceAllocatorStats {
        let partial_slabs_count: u32 = self.partial_slabs[1..32]
            .iter()
            .map(|s| s.len() as u32)
            .sum();
        let sparse_evacuation_candidates: u32 = self.partial_slabs[1..=3]
            .iter()
            .map(|s| s.len() as u32)
            .sum();
        SliceAllocatorStats {
            slice_id: self.slice_id,
            max_durable_slabs: self.max_durable_slabs,
            cow_reserve_slabs: self.cow_reserve_slabs,
            created_segments: self.segments.len(),
            created_slabs: self.created_slabs,
            free_contiguous_64m_slabs: self.free_contiguous_64m_slabs(),
            partial_slabs_count,
            sparse_evacuation_candidates,
            used_2m_units: self.used_2m_units,
            free_2m_units: self.free_2m_units(),
            available_new_chunk_2m_units: self.available_new_chunk_2m_units(),
        }
    }

    /// Checks dual-level `ENOSPC` watermarks before allocating `needed_2m_units`.
    pub fn check_capacity(
        &self,
        intent: AllocIntent,
        needed_2m_units: u32,
        required_bytes: u64,
    ) -> Result<()> {
        match intent {
            AllocIntent::NewChunk => {
                let avail = self.available_new_chunk_2m_units();
                if needed_2m_units > avail || (needed_2m_units == 0 && avail == 0) {
                    return Err(ZulufsError::NoSpaceSoftWatermark {
                        slice_id: self.slice_id,
                        available_bytes: u64::from(avail) * SUBBLOCK_SIZE_BYTES as u64,
                        required_bytes,
                    });
                }
            }
            AllocIntent::CowTurnover => {
                let avail = self.free_2m_units();
                if needed_2m_units > avail {
                    return Err(ZulufsError::NoSpaceHard {
                        reason: format!(
                            "slice {:?} exhausted CoW reserve: need {needed_2m_units} 2M units, only {avail} free",
                            self.slice_id
                        ),
                    });
                }
            }
        }
        Ok(())
    }

    /// Lazily creates a new durable segment when `free_slabs` is empty and slice slab budget remains.
    fn create_segment_if_allowed(&mut self, new_segments: &mut Vec<NewlyCreatedSegment>) -> bool {
        let remaining = self.max_durable_slabs.saturating_sub(self.created_slabs);
        if remaining == 0 {
            return false;
        }
        let usable_slabs = self.layout.slabs_per_segment.min(remaining);
        let seg_id = self.next_segment_id;
        self.next_segment_id = self.next_segment_id.saturating_add(1);

        let state = DurableSegmentState::new_empty(seg_id, usable_slabs);
        let initial_meta = state.meta.clone();
        for slab in 0..usable_slabs {
            self.free_slabs.insert((seg_id, slab as u16));
        }
        self.created_slabs += usable_slabs;
        self.segments.insert(seg_id, state);
        new_segments.push(NewlyCreatedSegment {
            segment_id: seg_id,
            initial_meta,
        });
        true
    }

    fn claim_256k_from_carrier(
        &mut self,
        seg_id: u16,
        unit_2m: u32,
    ) -> Result<(PhysicalSlotAddr, SegDelta)> {
        let seg = self
            .segments
            .get_mut(&seg_id)
            .expect("carrier segment exists");
        let old_pop = seg.unit_256k_popcount[unit_2m as usize];
        let bit_256k = seg
            .first_free_256k_in_unit(unit_2m)
            .expect("partial 256K carrier must have a free sub-slot");
        let delta = SliceSegMetaDelta::SetBit256K(bit_256k);
        seg.meta.apply_delta(delta)?;
        let new_pop = old_pop + 1;
        seg.unit_256k_popcount[unit_2m as usize] = new_pop;
        self.partial_256k_carriers[old_pop as usize].remove(&(seg_id, unit_2m));
        if new_pop < SUBSLOTS_256K_PER_UNIT as u8 {
            self.partial_256k_carriers[new_pop as usize].insert((seg_id, unit_2m));
        }
        Ok((
            PhysicalSlotAddr {
                slice_id: self.slice_id,
                segment_id: seg_id,
                unit_index: bit_256k,
                byte_offset_in_unit: 0,
            },
            (seg_id, delta),
        ))
    }

    fn init_new_256k_carrier(
        &mut self,
        seg_id: u16,
        unit_2m_u16: u16,
    ) -> Result<(PhysicalSlotAddr, SegDelta)> {
        let unit_2m = u32::from(unit_2m_u16);
        let bit_256k = unit_2m * SUBSLOTS_256K_PER_UNIT;
        let delta_256k = SliceSegMetaDelta::SetBit256K(bit_256k);
        let seg = self.segments.get_mut(&seg_id).expect("segment exists");
        seg.meta.apply_delta(delta_256k)?;
        seg.unit_256k_popcount[unit_2m as usize] = 1;
        self.partial_256k_carriers[1].insert((seg_id, unit_2m));
        Ok((
            PhysicalSlotAddr {
                slice_id: self.slice_id,
                segment_id: seg_id,
                unit_index: bit_256k,
                byte_offset_in_unit: 0,
            },
            (seg_id, delta_256k),
        ))
    }

    /// Allocates a single `256 KiB` sub-slot (packing into existing `256 KiB` carrier units
    /// most-full-first `popcount 7 -> 1`, or carving a new `2 MiB` carrier unit via Layer 1).
    pub fn alloc_subslot_256k(&mut self, intent: AllocIntent) -> Result<SubSlot256KAlloc> {
        let existing_carrier = (1..=7)
            .rev()
            .find_map(|pop| self.partial_256k_carriers[pop].first().copied());

        if let Some((seg_id, unit_2m)) = existing_carrier {
            // Even though reusing a carrier consumes 0 new 2 MiB units, NewChunk is still
            // fenced if the slice has already crossed the soft watermark.
            self.check_capacity(intent, 0, SUBSLOT_256K_BYTES as u64)?;
            let (addr, delta) = self.claim_256k_from_carrier(seg_id, unit_2m)?;
            // Emit idempotent `SetBit2M(unit_2m)` alongside `SetBit256K` so if a concurrent
            // Phase-2b sibling that originally carved this carrier rolls back, RocksDB still
            // durably sets `bitmap_2m[unit_2m]` for our committed sub-slot!
            return Ok(SubSlot256KAlloc {
                addr,
                deltas: vec![(seg_id, SliceSegMetaDelta::SetBit2M(unit_2m)), delta],
                new_segments: Vec::new(),
            });
        }

        let mut medium = self.alloc_medium_2m_units(1, intent, None)?;
        let (seg_id, unit_2m_u16) = medium.units[0];
        let (addr, delta_256k) = self.init_new_256k_carrier(seg_id, unit_2m_u16)?;
        medium.deltas.push(delta_256k);
        Ok(SubSlot256KAlloc {
            addr,
            deltas: medium.deltas,
            new_segments: medium.new_segments,
        })
    }

    /// Allocates `count` (`1..=32`) `2 MiB` Medium Slots using Layer-1 most-full-first packing
    /// (`partial_slabs[31..=1]` before ever splitting an empty `64 MiB` slab).
    pub fn alloc_medium_2m_units(
        &mut self,
        count: usize,
        intent: AllocIntent,
        exclude_slab: Option<(u16, u16)>,
    ) -> Result<Medium2MAlloc> {
        if count == 0 || count > SUBBLOCKS_PER_CHUNK {
            return Err(ZulufsError::InvalidArgument(format!(
                "alloc_medium_2m_units count {count} out of range 1..={SUBBLOCKS_PER_CHUNK}"
            )));
        }
        self.check_capacity(intent, count as u32, (count * SUBBLOCK_SIZE_BYTES) as u64)?;

        let mut units = Vec::with_capacity(count);
        let mut deltas = Vec::with_capacity(count);
        let mut new_segments = Vec::new();

        for _ in 0..count {
            let chosen = self.pick_slab_for_2m(exclude_slab, &mut new_segments)?;
            let (seg_id, slab_idx) = chosen;
            let (unit_2m, delta) = self.alloc_one_2m_from_slab(seg_id, slab_idx)?;
            units.push((seg_id, unit_2m));
            deltas.push((seg_id, delta));
        }

        Ok(Medium2MAlloc {
            units,
            deltas,
            new_segments,
        })
    }

    /// Allocates a single `2 MiB` relocation destination for Layer-4 sparse-slab evacuation:
    /// prefers `partial_slabs[31..=4]` (excluding `exclude_slab`), falling back to the fullest
    /// slab in `partial_slabs[3..=1]` excluding `exclude_slab` so sparse slabs always consolidate
    /// without ever splitting a brand-new empty `64 MiB` slab.
    pub fn alloc_evacuation_dest_2m(
        &mut self,
        exclude_slab: (u16, u16),
    ) -> Result<Option<EvacDest2M>> {
        self.check_capacity(AllocIntent::CowTurnover, 1, SUBBLOCK_SIZE_BYTES as u64)?;
        let candidate = (4..=31).rev().chain((1..=3).rev()).find_map(|pop| {
            self.partial_slabs[pop]
                .iter()
                .copied()
                .find(|&slab| slab != exclude_slab)
        });

        let Some((seg_id, slab_idx)) = candidate else {
            return Ok(None);
        };
        let (unit_2m, delta) = self.alloc_one_2m_from_slab(seg_id, slab_idx)?;
        Ok(Some(((seg_id, unit_2m), (seg_id, delta))))
    }

    /// Allocates a `256 KiB` relocation destination excluding `exclude_slab` for sparse-slab evacuation.
    pub fn alloc_evacuation_dest_256k(
        &mut self,
        exclude_slab: (u16, u16),
    ) -> Result<Option<EvacDest256K>> {
        let carrier = (1..=7).rev().find_map(|pop| {
            self.partial_256k_carriers[pop]
                .iter()
                .copied()
                .find(|&(s, u)| {
                    let slab = (u / UNITS_2M_PER_SLAB) as u16;
                    (s, slab) != exclude_slab
                })
        });

        if let Some((seg_id, unit_2m)) = carrier {
            let (addr, delta) = self.claim_256k_from_carrier(seg_id, unit_2m)?;
            // R5 P0-3: Emit idempotent `SetBit2M(unit_2m)` alongside `SetBit256K` so evacuating
            // into a carrier tentatively carved by a Phase-2b sibling never persists a `256K` bit
            // without its `2M` carrier bit if the sibling rolls back!
            return Ok(Some((
                addr,
                vec![(seg_id, SliceSegMetaDelta::SetBit2M(unit_2m)), delta],
            )));
        }

        let Some(((seg_id, unit_2m_u16), delta_2m)) =
            self.alloc_evacuation_dest_2m(exclude_slab)?
        else {
            return Ok(None);
        };
        let (addr, delta_256k) = self.init_new_256k_carrier(seg_id, unit_2m_u16)?;
        Ok(Some((addr, vec![delta_2m, delta_256k])))
    }

    fn pick_slab_for_2m(
        &mut self,
        exclude_slab: Option<(u16, u16)>,
        new_segments: &mut Vec<NewlyCreatedSegment>,
    ) -> Result<(u16, u16)> {
        // Layer 1: most-full-first packing (`partial_slabs[31..=1]`).
        for bucket in self.partial_slabs[1..32].iter().rev() {
            if let Some(&slab) = bucket.iter().find(|&&s| Some(s) != exclude_slab) {
                return Ok(slab);
            }
        }
        // Only split an empty 64 MiB slab when no partial slab exists.
        if let Some(&slab) = self.free_slabs.iter().find(|&&s| Some(s) != exclude_slab) {
            return Ok(slab);
        }
        if self.create_segment_if_allowed(new_segments)
            && let Some(&slab) = self.free_slabs.iter().find(|&&s| Some(s) != exclude_slab)
        {
            return Ok(slab);
        }
        Err(ZulufsError::NoSpaceHard {
            reason: format!("slice {:?} has no free 2 MiB slot available", self.slice_id),
        })
    }

    fn alloc_one_2m_from_slab(
        &mut self,
        seg_id: u16,
        slab_idx: u16,
    ) -> Result<(u16, SliceSegMetaDelta)> {
        let seg = self.segments.get_mut(&seg_id).expect("segment exists");
        let old_pop = seg.slab_2m_popcount[slab_idx as usize];
        let unit_2m = seg
            .first_free_2m_in_slab(slab_idx)
            .expect("selected slab must have a free 2 MiB unit");
        let delta = SliceSegMetaDelta::SetBit2M(u32::from(unit_2m));
        seg.meta.apply_delta(delta)?;
        let new_pop = old_pop + 1;
        seg.slab_2m_popcount[slab_idx as usize] = new_pop;

        if old_pop == 0 {
            self.free_slabs.remove(&(seg_id, slab_idx));
        } else {
            self.partial_slabs[old_pop as usize].remove(&(seg_id, slab_idx));
        }
        if new_pop < UNITS_2M_PER_SLAB as u8 {
            self.partial_slabs[new_pop as usize].insert((seg_id, slab_idx));
        }
        self.used_2m_units += 1;
        Ok((unit_2m, delta))
    }

    /// Allocates a `64 MiB` chunk: prefers a contiguous `Large64M` slab, and seamlessly falls
    /// back to Layer-3 `32 × 2 MiB` scatter-gather `ExtentRun`s when `0` contiguous slabs remain.
    pub fn alloc_large_64m(&mut self, intent: AllocIntent) -> Result<Large64MAlloc> {
        self.check_capacity(intent, UNITS_2M_PER_SLAB, CHUNK_SIZE_BYTES as u64)?;

        let mut new_segments = Vec::new();
        if self.free_slabs.is_empty() {
            let _ = self.create_segment_if_allowed(&mut new_segments);
        }

        if let Some((seg_id, slab_idx)) = self.free_slabs.pop_first() {
            let delta = SliceSegMetaDelta::SetBit64M(u32::from(slab_idx));
            let seg = self.segments.get_mut(&seg_id).expect("segment exists");
            seg.meta.apply_delta(delta)?;
            self.used_2m_units += UNITS_2M_PER_SLAB;

            return Ok(Large64MAlloc::Contiguous {
                addr: PhysicalSlotAddr {
                    slice_id: self.slice_id,
                    segment_id: seg_id,
                    unit_index: u32::from(slab_idx),
                    byte_offset_in_unit: 0,
                },
                deltas: vec![(seg_id, delta)],
                new_segments,
            });
        }

        // Layer 3 Escape Hatch: 0 contiguous 64 MiB slabs left, allocate 32 scattered 2 MiB units!
        let medium = self.alloc_medium_2m_units(SUBBLOCKS_PER_CHUNK, intent, None)?;
        let mut map = [None; SUBBLOCKS_PER_CHUNK];
        for (sb, &unit) in medium.units.iter().enumerate() {
            map[sb] = Some(unit);
        }
        let runs = coalesce_extent_runs(&map);
        let mut combined_new_segs = new_segments;
        combined_new_segs.extend(medium.new_segments);

        Ok(Large64MAlloc::ScatterGather {
            runs,
            deltas: medium.deltas,
            new_segments: combined_new_segs,
        })
    }

    /// Frees a `SubSlot256K` slot, automatically returning its `2 MiB` carrier unit to the slab
    /// when the carrier's last `256 KiB` sub-slot is released.
    pub fn free_subslot_256k(
        &mut self,
        segment_id: u16,
        subslot_256k: u32,
    ) -> Result<Vec<(u16, SliceSegMetaDelta)>> {
        let unit_2m = subslot_256k / SUBSLOTS_256K_PER_UNIT;
        let seg = self.segments.get_mut(&segment_id).ok_or_else(|| {
            ZulufsError::InvalidArgument(format!(
                "unknown segment {segment_id} in free_subslot_256k"
            ))
        })?;
        if !seg.meta.is_bit_256k_set(subslot_256k) {
            return Ok(Vec::new());
        }
        let delta_256k = SliceSegMetaDelta::ClearBit256K(subslot_256k);
        seg.meta.apply_delta(delta_256k)?;

        let old_pop = seg.unit_256k_popcount[unit_2m as usize];
        let new_pop = old_pop.saturating_sub(1);
        seg.unit_256k_popcount[unit_2m as usize] = new_pop;

        if old_pop < SUBSLOTS_256K_PER_UNIT as u8 {
            self.partial_256k_carriers[old_pop as usize].remove(&(segment_id, unit_2m));
        }

        let mut deltas = vec![(segment_id, delta_256k)];
        if new_pop == 0 {
            // Carrier is now empty: release the 2 MiB carrier unit back to its slab!
            deltas.extend(self.free_medium_2m_unit(segment_id, unit_2m as u16)?);
        } else {
            self.partial_256k_carriers[new_pop as usize].insert((segment_id, unit_2m));
        }
        Ok(deltas)
    }

    /// Frees a single `2 MiB` Medium Slot, returning its parent `64 MiB` slab to `free_slabs`
    /// if `slab_2m_popcount` drops to `0`.
    pub fn free_medium_2m_unit(
        &mut self,
        segment_id: u16,
        unit_2m: u16,
    ) -> Result<Vec<(u16, SliceSegMetaDelta)>> {
        let slab_idx = unit_2m / UNITS_2M_PER_SLAB as u16;
        let seg = self.segments.get_mut(&segment_id).ok_or_else(|| {
            ZulufsError::InvalidArgument(format!("unknown segment {segment_id} in free_medium_2m"))
        })?;
        if !seg.meta.is_bit_2m_set(u32::from(unit_2m)) {
            return Ok(Vec::new());
        }
        let delta = SliceSegMetaDelta::ClearBit2M(u32::from(unit_2m));
        seg.meta.apply_delta(delta)?;

        let old_pop = seg.slab_2m_popcount[slab_idx as usize];
        let new_pop = old_pop.saturating_sub(1);
        seg.slab_2m_popcount[slab_idx as usize] = new_pop;

        if old_pop < UNITS_2M_PER_SLAB as u8 {
            self.partial_slabs[old_pop as usize].remove(&(segment_id, slab_idx));
        }
        if new_pop == 0 {
            self.free_slabs.insert((segment_id, slab_idx));
        } else {
            self.partial_slabs[new_pop as usize].insert((segment_id, slab_idx));
        }
        self.used_2m_units = self.used_2m_units.saturating_sub(1);
        Ok(vec![(segment_id, delta)])
    }

    /// Frees a contiguous `Large64M` slab back to `free_slabs`.
    pub fn free_large_64m(
        &mut self,
        segment_id: u16,
        slab_idx: u16,
    ) -> Result<Vec<(u16, SliceSegMetaDelta)>> {
        let seg = self.segments.get_mut(&segment_id).ok_or_else(|| {
            ZulufsError::InvalidArgument(format!("unknown segment {segment_id} in free_large_64m"))
        })?;
        if !seg.meta.is_bit_64m_set(u32::from(slab_idx)) {
            return Ok(Vec::new());
        }
        let delta = SliceSegMetaDelta::ClearBit64M(u32::from(slab_idx));
        seg.meta.apply_delta(delta)?;
        self.free_slabs.insert((segment_id, slab_idx));
        self.used_2m_units = self.used_2m_units.saturating_sub(UNITS_2M_PER_SLAB);
        Ok(vec![(segment_id, delta)])
    }

    /// Reverses tentative in-RAM slot allocations and unpersisted newly created segments when an
    /// I/O or KV `commit_batch` step fails before durability, preventing slot leaks and RAM/KV
    /// divergence.
    pub fn rollback_tentative_alloc(
        &mut self,
        deltas: &[(u16, SliceSegMetaDelta)],
        new_segments: &[NewlyCreatedSegment],
    ) {
        // Track `2 MiB` carrier units paired with `SetBit256K` in `deltas`: `free_subslot_256k`
        // owns freeing those carriers if and only if their 8-slot popcount drops to `0`, so we
        // must NOT unconditionally call `free_medium_2m_unit` while a concurrent sibling holds
        // another sub-slot in the same carrier!
        let mut carrier_2m_from_256k: Vec<(u16, u32)> = Vec::new();
        for &(seg_id, delta) in deltas {
            if let SliceSegMetaDelta::SetBit256K(subslot_256k) = delta {
                carrier_2m_from_256k.push((seg_id, subslot_256k / SUBSLOTS_256K_PER_UNIT));
            }
        }
        for &(seg_id, delta) in deltas.iter().rev() {
            match delta {
                SliceSegMetaDelta::SetBit256K(subslot_256k) => {
                    let _ = self.free_subslot_256k(seg_id, subslot_256k);
                }
                SliceSegMetaDelta::SetBit2M(unit_2m) => {
                    if !carrier_2m_from_256k.contains(&(seg_id, unit_2m)) {
                        let _ = self.free_medium_2m_unit(seg_id, unit_2m as u16);
                    }
                }
                SliceSegMetaDelta::SetBit64M(slab_idx) => {
                    let _ = self.free_large_64m(seg_id, slab_idx as u16);
                }
                _ => {}
            }
        }
        for ns in new_segments.iter().rev() {
            if let Some(seg) = self.segments.remove(&ns.segment_id) {
                for slab in 0..seg.usable_slabs {
                    self.free_slabs.remove(&(ns.segment_id, slab as u16));
                    for bucket in &mut self.partial_slabs[1..32] {
                        bucket.remove(&(ns.segment_id, slab as u16));
                    }
                }
                self.created_slabs = self.created_slabs.saturating_sub(seg.usable_slabs);
                if ns.segment_id.saturating_add(1) == self.next_segment_id {
                    self.next_segment_id = ns.segment_id;
                }
            }
        }
    }

    /// Validates and computes the `SliceSegMetaDelta`s for demoting a `Large64M` slab to
    /// `Medium2M` units WITHOUT mutating in-RAM allocator state (paired with
    /// [`Self::demote_large_64m_to_2m`] after `kv.commit_batch` succeeds).
    pub fn plan_demote_large_64m_to_2m(
        &self,
        segment_id: u16,
        slab_idx: u16,
        keep_subblock_mask: u32,
    ) -> Result<Vec<(u16, SliceSegMetaDelta)>> {
        let seg = self.segments.get(&segment_id).ok_or_else(|| {
            ZulufsError::InvalidArgument(format!(
                "unknown segment {segment_id} in plan_demote_large_64m_to_2m"
            ))
        })?;
        if !seg.meta.is_bit_64m_set(u32::from(slab_idx)) {
            return Err(ZulufsError::InvalidArgument(format!(
                "slab ({segment_id}, {slab_idx}) is not allocated as Large64M"
            )));
        }
        let mut deltas = Vec::with_capacity(1 + keep_subblock_mask.count_ones() as usize);
        deltas.push((
            segment_id,
            SliceSegMetaDelta::ClearBit64M(u32::from(slab_idx)),
        ));
        let base_unit = u32::from(slab_idx) * UNITS_2M_PER_SLAB;
        for sb in 0..UNITS_2M_PER_SLAB {
            if (keep_subblock_mask & (1u32 << sb)) != 0 {
                deltas.push((segment_id, SliceSegMetaDelta::SetBit2M(base_unit + sb)));
            }
        }
        Ok(deltas)
    }

    /// `O(1)` zero-copy demotion of a `Large64M` slab `(segment_id, slab_idx)` into `Medium2M`
    /// units for every bit set in `keep_subblock_mask` (releasing all cleared sub-blocks immediately).
    pub fn demote_large_64m_to_2m(
        &mut self,
        segment_id: u16,
        slab_idx: u16,
        keep_subblock_mask: u32,
    ) -> Result<Vec<(u16, SliceSegMetaDelta)>> {
        let seg = self.segments.get_mut(&segment_id).ok_or_else(|| {
            ZulufsError::InvalidArgument(format!(
                "unknown segment {segment_id} in demote_large_64m_to_2m"
            ))
        })?;
        if !seg.meta.is_bit_64m_set(u32::from(slab_idx)) {
            return Err(ZulufsError::InvalidArgument(format!(
                "slab ({segment_id}, {slab_idx}) is not allocated as Large64M"
            )));
        }

        let mut deltas = Vec::with_capacity(1 + keep_subblock_mask.count_ones() as usize);
        let clear_64m = SliceSegMetaDelta::ClearBit64M(u32::from(slab_idx));
        seg.meta.apply_delta(clear_64m)?;
        deltas.push((segment_id, clear_64m));

        let base_unit = u32::from(slab_idx) * UNITS_2M_PER_SLAB;
        let mut kept = 0u8;
        for sb in 0..UNITS_2M_PER_SLAB {
            if (keep_subblock_mask & (1u32 << sb)) != 0 {
                let d = SliceSegMetaDelta::SetBit2M(base_unit + sb);
                seg.meta.apply_delta(d)?;
                deltas.push((segment_id, d));
                kept += 1;
            }
        }

        seg.slab_2m_popcount[slab_idx as usize] = kept;
        self.used_2m_units = self
            .used_2m_units
            .saturating_sub(UNITS_2M_PER_SLAB)
            .saturating_add(u32::from(kept));

        if kept == 0 {
            self.free_slabs.insert((segment_id, slab_idx));
        } else if kept < UNITS_2M_PER_SLAB as u8 {
            self.partial_slabs[kept as usize].insert((segment_id, slab_idx));
        }

        Ok(deltas)
    }

    /// Returns candidate sparse slabs (`1 <= popcount <= 3`) for Layer-4 idle evacuation,
    /// ordered lowest-occupancy first (`popcount = 1, 2, 3`) to maximize slabs reclaimed per byte copied.
    pub fn sparse_evacuation_candidates(&self) -> Vec<(u16, u16)> {
        let mut out = Vec::new();
        for bucket in &self.partial_slabs[1..=3] {
            out.extend(bucket.iter().copied());
        }
        out
    }

    /// Lists all allocated `2 MiB` units inside `(segment_id, slab_idx)` along with their `256 KiB`
    /// sub-slot usage if the unit is a `256 KiB` carrier.
    pub fn allocated_units_in_slab(&self, segment_id: u16, slab_idx: u16) -> Vec<(u16, Vec<u32>)> {
        let Some(seg) = self.segments.get(&segment_id) else {
            return Vec::new();
        };
        let base_unit = u32::from(slab_idx) * UNITS_2M_PER_SLAB;
        let mut out = Vec::new();
        for sub in 0..UNITS_2M_PER_SLAB {
            let unit = base_unit + sub;
            if seg.meta.is_bit_2m_set(unit) {
                let mut subslots = Vec::new();
                if seg.unit_256k_popcount[unit as usize] > 0 {
                    let base_256k = unit * SUBSLOTS_256K_PER_UNIT;
                    for k in 0..SUBSLOTS_256K_PER_UNIT {
                        if seg.meta.is_bit_256k_set(base_256k + k) {
                            subslots.push(base_256k + k);
                        }
                    }
                }
                out.push((unit as u16, subslots));
            }
        }
        out
    }
}

/// Expands compact [`ExtentRun`]s into a direct 32-entry sub-block lookup array `sb -> (seg_id, unit_2m)`.
pub fn expand_extent_runs(runs: &[ExtentRun]) -> [Option<(u16, u16)>; SUBBLOCKS_PER_CHUNK] {
    let mut map = [None; SUBBLOCKS_PER_CHUNK];
    for run in runs {
        for i in 0..run.subblock_count {
            let sb = usize::from(run.start_subblock) + usize::from(i);
            if sb < SUBBLOCKS_PER_CHUNK {
                map[sb] = Some((run.segment_id, run.start_2m_unit + u16::from(i)));
            }
        }
    }
    map
}

/// Coalesces a 32-entry sub-block lookup array into minimal sorted [`ExtentRun`]s.
pub fn coalesce_extent_runs(map: &[Option<(u16, u16)>; SUBBLOCKS_PER_CHUNK]) -> Vec<ExtentRun> {
    let mut runs: Vec<ExtentRun> = Vec::new();
    for (sb, slot) in map.iter().enumerate() {
        let Some((seg_id, unit_2m)) = *slot else {
            continue;
        };
        let sb_u8 = sb as u8;
        if let Some(last) = runs.last_mut()
            && last.segment_id == seg_id
            && last.start_subblock + last.subblock_count == sb_u8
            && last.start_2m_unit + u16::from(last.subblock_count) == unit_2m
        {
            last.subblock_count += 1;
            continue;
        }
        runs.push(ExtentRun {
            segment_id: seg_id,
            start_2m_unit: unit_2m,
            start_subblock: sb_u8,
            subblock_count: 1,
        });
    }
    runs
}

/// Allocation coordinate returned by [`EphemeralFifoRing`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EphemeralRingSlot {
    pub segment_id: u16,
    pub ring_generation_block: u64,
    pub physical_offset: u64,
    pub block_count_4k: u32,
}

/// Evicted ephemeral key paired with its tier-tagged allocator token.
pub type EvictedEphemeralEntry = (EphemeralKey, u64);
/// Reserved `Slot2M64M` units `(segment_id, extents, evicted_entries)` from two-phase reservation.
pub type ReservedLargeUnits = (u16, Vec<ExtentRun>, Vec<EvictedEphemeralEntry>);

/// Pure-RAM `4 KiB`-aligned append-only Ephemeral FIFO spill ring (`SegmentRole::Ephemeral`,
/// `0` `RocksDB` WAL writes for ring cursors/bitmaps, `O(1)` reset on startup).
#[derive(Debug)]
pub struct EphemeralFifoRing {
    slice_id: SliceId,
    segment_id: u16,
    total_4k_blocks: u64,
    write_cursor_block: u64,
    entries: HashMap<EphemeralKey, EphemeralEntryMeta>,
    /// Exact generation-ordered index (`ring_generation_block -> key`) enabling `O(k log N)`
    /// wrap-around eviction tracking even when async writes record out of order.
    gen_index: BTreeMap<u64, EphemeralKey>,
}

impl EphemeralFifoRing {
    /// Creates an empty in-RAM FIFO ring covering `segment_bytes` (`4 KiB`-aligned).
    pub fn new(slice_id: SliceId, segment_bytes: u64) -> Self {
        let total_4k_blocks = (segment_bytes / CRC_BLOCK_SIZE_BYTES as u64).max(1);
        Self {
            slice_id,
            segment_id: 0,
            total_4k_blocks,
            write_cursor_block: 0,
            entries: HashMap::new(),
            gen_index: BTreeMap::new(),
        }
    }

    /// Total byte capacity of this slice's ephemeral ring segment.
    #[inline]
    pub const fn segment_bytes(&self) -> u64 {
        self.total_4k_blocks * CRC_BLOCK_SIZE_BYTES as u64
    }

    /// Encodes a `Fifo4K` ring generation into a tier-tagged `nvme_token` (bit 0 = `0`).
    #[inline]
    pub const fn token_for_gen(ring_generation_block: u64) -> u64 {
        ring_generation_block << 1
    }

    /// Allocates contiguous `4 KiB`-aligned blocks in FIFO order (wrapping to offset `0` if a
    /// block would straddle the ring end so reads/writes stay `1.0x` single-I/O).
    ///
    /// Returns the allocated slot and exact `(key, nvme_token)` pairs evicted by wrap-around.
    pub fn allocate_contiguous(
        &mut self,
        byte_len: usize,
    ) -> Result<(EphemeralRingSlot, Vec<(EphemeralKey, u64)>)> {
        let block_count = byte_len.max(1).div_ceil(CRC_BLOCK_SIZE_BYTES) as u64;
        if block_count > self.total_4k_blocks {
            return Err(ZulufsError::InvalidArgument(format!(
                "ephemeral payload {byte_len} B exceeds ring segment capacity {} B on slice {:?}",
                self.segment_bytes(),
                self.slice_id
            )));
        }

        let pos = self.write_cursor_block % self.total_4k_blocks;
        if pos + block_count > self.total_4k_blocks {
            self.write_cursor_block += self.total_4k_blocks - pos;
        }
        let start_gen = self.write_cursor_block;
        let physical_offset = (start_gen % self.total_4k_blocks) * CRC_BLOCK_SIZE_BYTES as u64;
        self.write_cursor_block += block_count;

        // Prune exact wrap-around evicted entries in generation order so upstream spill indexes
        // never leak RAM under continuous NVMe spilling.
        let min_live = self.write_cursor_block.saturating_sub(self.total_4k_blocks);
        let mut evicted = Vec::new();
        if min_live > 0 {
            while let Some((&gen_blk, _)) = self.gen_index.first_key_value() {
                if gen_blk >= min_live {
                    break;
                }
                if let Some((_, k)) = self.gen_index.pop_first()
                    && self.entries.get(&k).and_then(|m| m.fifo_ring_gen()) == Some(gen_blk)
                {
                    self.entries.remove(&k);
                    evicted.push((k, Self::token_for_gen(gen_blk)));
                }
            }
        }

        Ok((
            EphemeralRingSlot {
                segment_id: self.segment_id,
                ring_generation_block: start_gen,
                physical_offset,
                block_count_4k: block_count as u32,
            },
            evicted,
        ))
    }

    /// Records a newly written ephemeral entry in RAM if its ring generation is still live and at
    /// least as new as any existing entry for `key`. Returns `true` if `meta` was installed.
    pub fn record_entry(&mut self, key: EphemeralKey, meta: EphemeralEntryMeta) -> bool {
        let Some(new_gen) = meta.fifo_ring_gen() else {
            return false;
        };
        let min_live = self.write_cursor_block.saturating_sub(self.total_4k_blocks);
        if new_gen < min_live {
            return false;
        }
        if let Some(existing) = self.entries.get(&key) {
            if existing.fifo_ring_gen().is_some_and(|g| g > new_gen) {
                return false;
            }
            if let Some(old_gen) = existing.fifo_ring_gen() {
                self.gen_index.remove(&old_gen);
            }
        }
        self.entries.insert(key, meta);
        self.gen_index.insert(new_gen, key);
        true
    }

    /// Looks up a live (non-overwritten) ephemeral entry in RAM.
    pub fn get_live(&self, key: &EphemeralKey) -> Option<EphemeralEntryMeta> {
        let meta = self.entries.get(key)?;
        if self.is_entry_live(meta) {
            Some(meta.clone())
        } else {
            None
        }
    }

    /// Removes an entry (e.g. after detecting a corrupt digest on Chunk KV read-back).
    pub fn remove_entry(&mut self, key: &EphemeralKey) -> Option<EphemeralEntryMeta> {
        let removed = self.entries.remove(key)?;
        if let Some(old_gen) = removed.fifo_ring_gen() {
            self.gen_index.remove(&old_gen);
        }
        Some(removed)
    }

    /// Checks whether `meta`'s ring blocks have not yet been overwritten by FIFO wrap-around.
    #[inline]
    pub const fn is_entry_live(&self, meta: &EphemeralEntryMeta) -> bool {
        match meta.fifo_ring_gen() {
            Some(gen_blk) => {
                self.write_cursor_block.saturating_sub(gen_blk) <= self.total_4k_blocks
            }
            None => false,
        }
    }
}

/// Pure-RAM `2 MiB` slot allocator for large (`>= 2 MiB`) ephemeral blocks on segregated
/// `SegmentRole::Ephemeral` files (`ephemeral_segment_path(slice_id, 1+)`, `0` RocksDB WAL writes).
#[derive(Debug)]
pub struct EphemeralLargeSlotAllocator {
    slice_id: SliceId,
    segment_id: u16,
    total_units_2m: u16,
    used_units: Vec<bool>,
    fifo_order: std::collections::VecDeque<(EphemeralKey, u64)>,
    next_seq: u64,
    entries: HashMap<EphemeralKey, (u64, EphemeralEntryMeta)>,
}

impl EphemeralLargeSlotAllocator {
    /// Creates an empty RAM-only `2 MiB` ephemeral slot allocator backed by `segment_id >= 1`.
    pub fn new(slice_id: SliceId, segment_bytes: u64) -> Self {
        let units =
            (segment_bytes / zulufs_common::SUBBLOCK_SIZE_BYTES as u64).clamp(4, 1024) as u16;
        Self {
            slice_id,
            segment_id: 1,
            total_units_2m: units,
            used_units: vec![false; units as usize],
            fifo_order: std::collections::VecDeque::new(),
            next_seq: 1,
            entries: HashMap::new(),
        }
    }

    /// Total byte capacity of the segregated large-ephemeral segment file (`segment_id = 1`).
    #[inline]
    pub const fn segment_bytes(&self) -> u64 {
        self.total_units_2m as u64 * zulufs_common::SUBBLOCK_SIZE_BYTES as u64
    }

    /// Segregated ephemeral segment ID (`>= 1`, distinct from `Fifo4K` segment `0`).
    #[inline]
    pub const fn segment_id(&self) -> u16 {
        self.segment_id
    }

    /// Encodes a `Slot2M64M` sequence number into a tier-tagged `nvme_token` (bit 0 = `1`).
    #[inline]
    pub const fn token_for_seq(seq: u64) -> u64 {
        (seq << 1) | 1
    }

    /// Current length of the internal FIFO eviction queue (exposed for memory-bound regression tests).
    #[inline]
    pub fn fifo_order_len(&self) -> usize {
        self.fifo_order.len()
    }

    /// Amortized `O(1)` compaction preventing unbounded `fifo_order` growth when TTL expiry or
    /// overwrites/deletes reclaim units without draining the FIFO queue.
    fn maybe_compact_fifo_order(&mut self) {
        let limit = self.entries.len().saturating_mul(4).saturating_add(64);
        if self.fifo_order.len() > limit {
            self.fifo_order.retain(|(k, seq)| {
                self.entries
                    .get(k)
                    .is_some_and(|(cur_seq, _)| cur_seq == seq)
            });
        }
    }

    /// Phase 1 of two-phase `Slot2M64M` write (`R1 P0-2`): reserves `ceil(byte_len / 2 MiB)` units
    /// in pure RAM (FIFO-evicting oldest published entries if full) WITHOUT publishing `key` into
    /// `self.entries`, so concurrent readers can NEVER read unwritten disk units!
    ///
    /// Returns `(segment_id, extents, evicted_keys_with_tokens)`.
    pub fn reserve_units(&mut self, byte_len: usize) -> Result<ReservedLargeUnits> {
        let need = byte_len.max(1).div_ceil(zulufs_common::SUBBLOCK_SIZE_BYTES);
        if need > self.total_units_2m as usize {
            return Err(ZulufsError::InvalidArgument(format!(
                "ephemeral Slot2M64M payload {byte_len} B exceeds large ephemeral segment capacity {} B on slice {:?}",
                self.segment_bytes(),
                self.slice_id
            )));
        }

        let mut evicted = Vec::new();
        // Reclaim expired Slot2M64M entries first before FIFO-evicting live warm blocks.
        if self.free_units() < need {
            let now_ms = monotonic_now_ms();
            let expired_keys: Vec<(EphemeralKey, u64)> = self
                .entries
                .iter()
                .filter_map(|(k, (seq, m))| {
                    m.is_expired_at(now_ms)
                        .then_some((*k, Self::token_for_seq(*seq)))
                })
                .collect();
            for (ek, tok) in expired_keys {
                if self.remove(&ek).is_some() {
                    evicted.push((ek, tok));
                }
            }
        }
        while self.free_units() < need {
            let Some((victim_key, victim_seq)) = self.fifo_order.pop_front() else {
                break;
            };
            let is_current = self
                .entries
                .get(&victim_key)
                .is_some_and(|(seq, _)| *seq == victim_seq);
            if is_current {
                let _ = self.remove(&victim_key);
                evicted.push((victim_key, Self::token_for_seq(victim_seq)));
            }
        }
        self.maybe_compact_fifo_order();

        let mut chosen = Vec::with_capacity(need);
        for (idx, used) in self.used_units.iter_mut().enumerate() {
            if !*used {
                *used = true;
                chosen.push(idx as u16);
                if chosen.len() == need {
                    break;
                }
            }
        }
        if chosen.len() < need {
            for idx in chosen {
                self.used_units[idx as usize] = false;
            }
            return Err(ZulufsError::NoSpaceHard {
                reason: format!(
                    "ephemeral Slot2M64M pool exhausted on slice {:?}",
                    self.slice_id
                ),
            });
        }

        let mut map = [None; SUBBLOCKS_PER_CHUNK];
        for (sb_idx, &unit_2m) in chosen.iter().enumerate() {
            if sb_idx < SUBBLOCKS_PER_CHUNK {
                map[sb_idx] = Some((self.segment_id, unit_2m));
            }
        }
        let extents = coalesce_extent_runs(&map);
        Ok((self.segment_id, extents, evicted))
    }

    /// Phase 2 of two-phase `Slot2M64M` write (`R1 P0-2`): publishes `key` into `self.entries`
    /// ONLY AFTER `file.write_fixed` has completed, reclaiming any prior units for `key`.
    ///
    /// Returns `(meta, nvme_token)`.
    pub fn commit_entry(
        &mut self,
        key: EphemeralKey,
        segment_id: u16,
        extents: Vec<ExtentRun>,
        byte_len: usize,
        xxh3_64_digest: u64,
        expires_at_ms: u64,
    ) -> (EphemeralEntryMeta, u64) {
        let _ = self.remove(&key);
        let meta = EphemeralEntryMeta::Slot2M64M {
            segment_id,
            extents,
            byte_len: byte_len as u32,
            xxh3_64_digest,
            expires_at_ms,
        };
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1).max(1);
        self.entries.insert(key, (seq, meta.clone()));
        self.fifo_order.push_back((key, seq));
        self.maybe_compact_fifo_order();
        (meta, Self::token_for_seq(seq))
    }

    /// Releases previously reserved units if async `file.write_fixed` fails before commit (`R1 P0-2`).
    pub fn abort_reserved_units(&mut self, extents: &[ExtentRun]) {
        for (_, unit_idx) in expand_extent_runs(extents).into_iter().flatten() {
            if let Some(slot) = self.used_units.get_mut(unit_idx as usize) {
                *slot = false;
            }
        }
    }

    /// Allocates and immediately commits `ceil(byte_len / 2 MiB)` units (convenience helper for unit tests).
    pub fn allocate(
        &mut self,
        key: EphemeralKey,
        byte_len: usize,
        xxh3_64_digest: u64,
    ) -> Result<(EphemeralEntryMeta, Vec<EphemeralKey>)> {
        let _ = self.remove(&key);
        let (seg_id, extents, evicted) = self.reserve_units(byte_len)?;
        let (meta, _) = self.commit_entry(key, seg_id, extents, byte_len, xxh3_64_digest, 0);
        Ok((meta, evicted.into_iter().map(|(k, _)| k).collect()))
    }

    /// Looks up a live `Slot2M64M` entry.
    pub fn get(&self, key: &EphemeralKey) -> Option<EphemeralEntryMeta> {
        self.entries.get(key).map(|(_, m)| m.clone())
    }

    /// Removes `key` and frees its `2 MiB` units back to the RAM bitmap.
    pub fn remove(&mut self, key: &EphemeralKey) -> Option<EphemeralEntryMeta> {
        let (_, meta) = self.entries.remove(key)?;
        if let EphemeralEntryMeta::Slot2M64M { ref extents, .. } = meta {
            for (_, unit_idx) in expand_extent_runs(extents).into_iter().flatten() {
                if let Some(slot) = self.used_units.get_mut(unit_idx as usize) {
                    *slot = false;
                }
            }
        }
        self.maybe_compact_fifo_order();
        Some(meta)
    }

    fn free_units(&self) -> usize {
        self.used_units.iter().filter(|&&u| !u).count()
    }
}
