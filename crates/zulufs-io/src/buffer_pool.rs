//! Page/HugePage-aligned `64 MiB` Super-Region DMA buffer pool with per-core lock-free free
//! lists, 4-class lock-free bitmask sub-slicing (`16K / 64K / 256K / 2M`), hard-isolated
//! virtual-channel quotas (`HopChannel`), and zero-copy RAII DMA-pinned buffer handles.

use std::ops::{Deref, DerefMut};
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU16, AtomicU32, AtomicU64, AtomicUsize, Ordering};

use zulufs_common::{Result, ZulufsError};

use crate::core_affinity::{available_cores, current_worker_id};

/// Default Super-Region size (`64 MiB`), matching `ADR-0003` so `16 GiB` requires only `256`
/// `io_uring` `FixedBuffers` `iovec` entries (`1` per `64 MiB` Super-Region).
pub const DEFAULT_SUPER_REGION_BYTES: usize = 64 * 1024 * 1024;

/// Size of a base slab page (`2 MiB`, HugePage granularity).
pub const BASE_PAGE_BYTES: usize = 2 * 1024 * 1024;

/// Minimum required alignment for `O_DIRECT` / DMA I/O buffers (`4 KiB`).
pub const MIN_IO_ALIGN_BYTES: usize = 4096;

/// Alignment of each `SuperRegion` base pointer (`2 MiB`).
pub const SUPER_REGION_ALIGN_BYTES: usize = BASE_PAGE_BYTES;

const NONE_PAGE_IDX: u32 = u32::MAX;
const NONE_SLAB_ENTRY: u64 = u64::MAX;
const PAGE_RETIRED_BIT: u32 = 1 << 31;
const SLAB_CACHE_SLOTS: usize = 8;

static NEXT_POOL_ID: AtomicU64 = AtomicU64::new(1);

/// Hard-isolated virtual channels preventing Head/Client incast or small-read spikes from
/// deadlocking downstream CRAQ replication (`ADR-0003`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum HopChannel {
    /// Client-to-Head (`Hop-1`) write ingestion buffers.
    ClientHop1 = 0,
    /// Head-to-Mid (`Hop-2`) dedicated CRAQ forwarding reserve.
    ChainHop2 = 1,
    /// Mid-to-Tail (`Hop-3`) dedicated CRAQ commit/drain reserve.
    TailHop3 = 2,
    /// Small-read staging buffers strictly capped outside `Hop-1/2/3` write-drain quotas.
    ReadStaging = 3,
    /// Background admin/scrubber/evacuation buffers.
    AdminBg = 4,
}

impl HopChannel {
    /// Total number of virtual channels.
    pub const COUNT: usize = 5;

    /// All virtual channels in discriminant order.
    pub const ALL: [HopChannel; Self::COUNT] = [
        Self::ClientHop1,
        Self::ChainHop2,
        Self::TailHop3,
        Self::ReadStaging,
        Self::AdminBg,
    ];

    /// Stable static name used in metrics and [`ZulufsError::BufferPoolExhausted`].
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ClientHop1 => "client_hop1",
            Self::ChainHop2 => "chain_hop2",
            Self::TailHop3 => "tail_hop3",
            Self::ReadStaging => "read_staging",
            Self::AdminBg => "admin_bg",
        }
    }

    #[inline]
    const fn index(self) -> usize {
        self as usize
    }

    #[inline]
    fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::ClientHop1,
            1 => Self::ChainHop2,
            2 => Self::TailHop3,
            3 => Self::ReadStaging,
            _ => Self::AdminBg,
        }
    }
}

/// Four aligned buffer size classes sub-sliced on demand from `2 MiB` base pages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum BufClass {
    /// `16 KiB` sub-slot (128 slots per `2 MiB` page; 128-bit lock-free bitmask).
    Size16K = 0,
    /// `64 KiB` sub-slot (32 slots per `2 MiB` page; 32-bit lock-free bitmask).
    Size64K = 1,
    /// `256 KiB` sub-slot (8 slots per `2 MiB` page; 8-bit lock-free bitmask).
    Size256K = 2,
    /// `2 MiB` whole base page (1 slot per `2 MiB` page).
    Size2M = 3,
}

impl BufClass {
    /// All four size classes in ascending size order.
    pub const ALL: [BufClass; 4] = [Self::Size16K, Self::Size64K, Self::Size256K, Self::Size2M];

    /// Exact byte capacity of a buffer in this size class.
    #[inline]
    pub const fn bytes(self) -> usize {
        match self {
            Self::Size16K => 16 * 1024,
            Self::Size64K => 64 * 1024,
            Self::Size256K => 256 * 1024,
            Self::Size2M => BASE_PAGE_BYTES,
        }
    }

    /// Number of disjoint slots of this class that fit in one `2 MiB` base page.
    #[inline]
    pub const fn slots_per_page(self) -> usize {
        BASE_PAGE_BYTES / self.bytes()
    }

    /// Picks the smallest [`BufClass`] capable of holding `min_bytes`.
    pub fn for_len(min_bytes: usize) -> Result<Self> {
        if min_bytes == 0 || min_bytes > BASE_PAGE_BYTES {
            return Err(ZulufsError::InvalidArgument(format!(
                "requested buffer length {min_bytes} out of range (1..={BASE_PAGE_BYTES})"
            )));
        }
        Ok(if min_bytes <= Self::Size16K.bytes() {
            Self::Size16K
        } else if min_bytes <= Self::Size64K.bytes() {
            Self::Size64K
        } else if min_bytes <= Self::Size256K.bytes() {
            Self::Size256K
        } else {
            Self::Size2M
        })
    }

    #[inline]
    const fn sub_class_index(self) -> Option<usize> {
        match self {
            Self::Size16K => Some(0),
            Self::Size64K => Some(1),
            Self::Size256K => Some(2),
            Self::Size2M => None,
        }
    }

    #[inline]
    fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Size16K,
            1 => Self::Size64K,
            2 => Self::Size256K,
            _ => Self::Size2M,
        }
    }
}

/// Hard-partitioned `2 MiB` base-page quotas per [`HopChannel`].
///
/// The sum of all channel quotas MUST be `<= total_base_pages`. Because every channel is
/// strictly capped at its own page budget, `ClientHop1`, `ReadStaging`, and `AdminBg` can
/// NEVER encroach on `ChainHop2` or `TailHop3` reserves, and `ReadStaging` can NEVER
/// starve any write-drain channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChannelQuotas {
    pub client_hop1_pages: usize,
    pub chain_hop2_pages: usize,
    pub tail_hop3_pages: usize,
    pub read_staging_pages: usize,
    pub admin_bg_pages: usize,
}

impl ChannelQuotas {
    /// Computes a balanced, strictly partitioned default quota layout for `total_pages`.
    pub fn default_for_pages(total_pages: usize) -> Result<Self> {
        if total_pages < 5 {
            return Err(ZulufsError::InvalidArgument(format!(
                "default channel quotas require at least 5 base pages (10 MiB), got {total_pages}"
            )));
        }
        let read_staging_pages = (total_pages / 8).max(1);
        let admin_bg_pages = (total_pages / 16).max(1);
        let write_pages = total_pages - read_staging_pages - admin_bg_pages;
        let chain_hop2_pages = (write_pages / 4).max(1);
        let tail_hop3_pages = (write_pages / 4).max(1);
        let client_hop1_pages = write_pages - chain_hop2_pages - tail_hop3_pages;
        Ok(Self {
            client_hop1_pages,
            chain_hop2_pages,
            tail_hop3_pages,
            read_staging_pages,
            admin_bg_pages,
        })
    }

    /// Returns the hard base-page quota for `channel`.
    #[inline]
    pub const fn quota_for(self, channel: HopChannel) -> usize {
        match channel {
            HopChannel::ClientHop1 => self.client_hop1_pages,
            HopChannel::ChainHop2 => self.chain_hop2_pages,
            HopChannel::TailHop3 => self.tail_hop3_pages,
            HopChannel::ReadStaging => self.read_staging_pages,
            HopChannel::AdminBg => self.admin_bg_pages,
        }
    }

    /// Sum of all hard channel quotas in `2 MiB` base pages (saturates on overflow).
    #[inline]
    pub const fn total_pages(self) -> usize {
        self.client_hop1_pages
            .saturating_add(self.chain_hop2_pages)
            .saturating_add(self.tail_hop3_pages)
            .saturating_add(self.read_staging_pages)
            .saturating_add(self.admin_bg_pages)
    }

    /// Checked sum of all hard channel quotas in `2 MiB` base pages (`None` on overflow).
    #[inline]
    pub const fn checked_total_pages(self) -> Option<usize> {
        let Some(a) = self.client_hop1_pages.checked_add(self.chain_hop2_pages) else {
            return None;
        };
        let Some(b) = a.checked_add(self.tail_hop3_pages) else {
            return None;
        };
        let Some(c) = b.checked_add(self.read_staging_pages) else {
            return None;
        };
        c.checked_add(self.admin_bg_pages)
    }
}

/// Configuration for [`AlignedBufferPool`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BufferPoolConfig {
    /// Byte size of each Super-Region (defaults to `64 MiB`; must be a non-zero multiple of `2 MiB`).
    pub super_region_bytes: usize,
    /// Number of Super-Regions to allocate (each registered as `1` `io_uring` `iovec`).
    pub super_region_count: usize,
    /// Number of per-core lock-free shards (`>= 1`).
    pub num_cores: usize,
    /// Optional explicit per-channel `2 MiB` page quotas. When `None`, derived automatically
    /// via [`ChannelQuotas::default_for_pages`].
    pub quotas: Option<ChannelQuotas>,
}

impl Default for BufferPoolConfig {
    fn default() -> Self {
        Self {
            super_region_bytes: DEFAULT_SUPER_REGION_BYTES,
            super_region_count: 1,
            num_cores: available_cores().max(1),
            quotas: None,
        }
    }
}

/// Snapshot of runtime [`AlignedBufferPool`] metrics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BufferPoolStats {
    pub pages_in_use_by_channel: [usize; HopChannel::COUNT],
    pub active_buffers: usize,
    pub cross_core_returns: u64,
}

/// One `2 MiB`-aligned anonymous `mmap` Super-Region cleanly unmapped on `Drop`.
struct SuperRegion {
    raw_ptr: NonNull<u8>,
    raw_len: usize,
    base_ptr: NonNull<u8>,
    len: usize,
}

// SAFETY: `SuperRegion` owns an exclusive anonymous `mmap` region whose disjoint sub-ranges are
// handed out with strict ownership/atomic pin tracking; the raw pointers remain valid until
// `SuperRegion::drop` runs after all buffer handles have dropped.
unsafe impl Send for SuperRegion {}
// SAFETY: Concurrent threads only access mutually disjoint sub-slices or shared read-only slices
// guarded by `FixedBufMut` / `FixedBufSlice`.
unsafe impl Sync for SuperRegion {}

impl SuperRegion {
    fn allocate(len: usize) -> Result<Self> {
        debug_assert!(len >= BASE_PAGE_BYTES && len.is_multiple_of(BASE_PAGE_BYTES));
        let align = SUPER_REGION_ALIGN_BYTES;
        let raw_len = len
            .checked_add(align)
            .ok_or_else(|| ZulufsError::InvalidArgument("super_region_bytes overflow".into()))?;

        // SAFETY: Anonymous private read-write `mmap` with `fd = -1, offset = 0` allocates
        // OS-zeroed virtual memory safely on both Linux and macOS. We validate `MAP_FAILED`
        // before constructing `NonNull`.
        let raw = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                raw_len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANON,
                -1,
                0,
            )
        };
        if raw == libc::MAP_FAILED || raw.is_null() {
            return Err(ZulufsError::Io(std::io::Error::last_os_error()));
        }

        let raw_addr = raw as usize;
        let aligned_addr = (raw_addr + (align - 1)) & !(align - 1);
        let offset = aligned_addr - raw_addr;
        debug_assert!(offset + len <= raw_len);

        // SAFETY: `raw` is non-null (checked above), and `aligned_addr` lies within
        // `[raw_addr, raw_addr + raw_len - len]`.
        let raw_ptr = unsafe { NonNull::new_unchecked(raw.cast::<u8>()) };
        // SAFETY: `aligned_addr` is non-null and within the mapped allocation.
        let base_ptr = unsafe { NonNull::new_unchecked(aligned_addr as *mut u8) };

        #[cfg(target_os = "linux")]
        {
            // Best-effort Transparent HugePage hint on Linux for the 2 MiB-aligned super-region.
            // SAFETY: `[base_ptr, base_ptr + len)` is a valid `2 MiB`-aligned mapped region.
            let _ = unsafe {
                libc::madvise(
                    base_ptr.as_ptr().cast::<libc::c_void>(),
                    len,
                    libc::MADV_HUGEPAGE,
                )
            };
        }

        Ok(Self {
            raw_ptr,
            raw_len,
            base_ptr,
            len,
        })
    }

    #[inline]
    fn as_iovec(&self) -> libc::iovec {
        libc::iovec {
            iov_base: self.base_ptr.as_ptr().cast::<libc::c_void>(),
            iov_len: self.len,
        }
    }
}

impl Drop for SuperRegion {
    fn drop(&mut self) {
        // SAFETY: `self.raw_ptr` and `self.raw_len` came directly from `libc::mmap` in
        // `SuperRegion::allocate`, and `BufferPoolInner` is only dropped after all buffer
        // handles holding `Arc<BufferPoolInner>` have been dropped.
        unsafe {
            let _ = libc::munmap(self.raw_ptr.as_ptr().cast::<libc::c_void>(), self.raw_len);
        }
    }
}

/// ABA-safe tagged-index lock-free Treiber stack over the pool's fixed `pages` array.
struct TreiberPageStack {
    /// Upper 32 bits: monotonic ABA tag; lower 32 bits: head `page_idx` (`NONE_PAGE_IDX` if empty).
    head: AtomicU64,
}

impl TreiberPageStack {
    const fn new() -> Self {
        Self {
            head: AtomicU64::new(NONE_PAGE_IDX as u64),
        }
    }

    #[inline]
    fn pack(tag: u32, idx: u32) -> u64 {
        ((tag as u64) << 32) | (idx as u64)
    }

    fn push(&self, pages: &[PageMeta], page_idx: u32) {
        let mut head = self.head.load(Ordering::Acquire);
        loop {
            let old_idx = head as u32;
            let old_tag = (head >> 32) as u32;
            pages[page_idx as usize]
                .next_free
                .store(old_idx, Ordering::Relaxed);
            let new_head = Self::pack(old_tag.wrapping_add(1), page_idx);
            match self.head.compare_exchange_weak(
                head,
                new_head,
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => return,
                Err(actual) => head = actual,
            }
        }
    }

    fn pop(&self, pages: &[PageMeta]) -> Option<u32> {
        let mut head = self.head.load(Ordering::Acquire);
        loop {
            let old_idx = head as u32;
            if old_idx == NONE_PAGE_IDX {
                return None;
            }
            let old_tag = (head >> 32) as u32;
            let next_idx = pages[old_idx as usize].next_free.load(Ordering::Relaxed);
            let new_head = Self::pack(old_tag.wrapping_add(1), next_idx);
            match self.head.compare_exchange_weak(
                head,
                new_head,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(old_idx),
                Err(actual) => head = actual,
            }
        }
    }
}

/// Metadata and lock-free sub-slicing bitmasks for one `2 MiB` base page.
struct PageMeta {
    super_region_id: u16,
    partition_id: u16,
    partition_buf_index: u16,
    region_offset: u32,
    base_ptr: NonNull<u8>,
    home_core: u16,

    /// Intrusive next index while sitting in a `TreiberPageStack`.
    next_free: AtomicU32,

    /// Monotonic generation incremented on every page allocation/retirement to reject stale
    /// `active_slabs` lookups.
    generation: AtomicU32,

    /// Active live-slot refcount; `PAGE_RETIRED_BIT` indicates the page is free or initializing.
    live_slots: AtomicU32,

    owner_channel: AtomicU8,
    owner_core: AtomicU16,
    buf_class: AtomicU8,

    /// Unified lock-free 128-bit slot bitmask across all size classes; bits above
    /// `class.slots_per_page()` are pre-set to `1` during `init_for_allocation`.
    slot_mask: [AtomicU64; 2],
}

// SAFETY: `PageMeta::base_ptr` points into an owned `SuperRegion` that lives as long as
// `BufferPoolInner`; all mutable fields are atomics.
unsafe impl Send for PageMeta {}
// SAFETY: All mutable fields are atomics and disjoint sub-slot ownership is enforced by atomic
// bitmask claims.
unsafe impl Sync for PageMeta {}

impl PageMeta {
    fn new(
        super_region_id: u16,
        partition_id: u16,
        partition_buf_index: u16,
        region_offset: u32,
        base_ptr: NonNull<u8>,
        home_core: u16,
    ) -> Self {
        Self {
            super_region_id,
            partition_id,
            partition_buf_index,
            region_offset,
            base_ptr,
            home_core,
            next_free: AtomicU32::new(NONE_PAGE_IDX),
            generation: AtomicU32::new(1),
            live_slots: AtomicU32::new(PAGE_RETIRED_BIT),
            owner_channel: AtomicU8::new(0),
            owner_core: AtomicU16::new(home_core),
            buf_class: AtomicU8::new(BufClass::Size2M as u8),
            slot_mask: [AtomicU64::new(0), AtomicU64::new(0)],
        }
    }

    fn init_for_allocation(&self, channel: HopChannel, owner_core: u16, class: BufClass) -> u32 {
        // Claim slot 0 and pre-set out-of-range bits to `1` before publishing `live_slots = 1`.
        let [w0, w1] = match class {
            BufClass::Size16K => [1, 0],
            BufClass::Size64K => [(!0u64 << 32) | 1, u64::MAX],
            BufClass::Size256K => [(!0u64 << 8) | 1, u64::MAX],
            BufClass::Size2M => [u64::MAX, u64::MAX],
        };
        self.slot_mask[0].store(w0, Ordering::Relaxed);
        self.slot_mask[1].store(w1, Ordering::Relaxed);
        self.owner_channel.store(channel as u8, Ordering::Relaxed);
        self.owner_core.store(owner_core, Ordering::Relaxed);
        self.buf_class.store(class as u8, Ordering::Relaxed);
        let new_gen = self
            .generation
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1);
        // Release publishes owner metadata, class, generation, and initial bitmask to any thread that
        // subsequently acquires `live_slots`.
        self.live_slots.store(1, Ordering::Release);
        new_gen
    }

    fn try_alloc_bit(&self, _class: BufClass) -> Option<u8> {
        for (word_idx, word) in self.slot_mask.iter().enumerate() {
            let mut cur = word.load(Ordering::Acquire);
            while cur != u64::MAX {
                let bit = (!cur).trailing_zeros();
                let next = cur | (1u64 << bit);
                match word.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
                    Ok(_) => return Some((word_idx * 64 + bit as usize) as u8),
                    Err(actual) => cur = actual,
                }
            }
        }
        None
    }

    fn clear_bit(&self, class: BufClass, sub_idx: u8) {
        if class == BufClass::Size2M {
            return;
        }
        let idx = sub_idx as usize;
        debug_assert!(idx < 128);
        let bit_mask = 1u64 << (idx % 64);
        let prev = self.slot_mask[idx / 64].fetch_and(!bit_mask, Ordering::Release);
        debug_assert_ne!(prev & bit_mask, 0, "double free of sub-slot");
    }
}

/// Per-core lock-free free lists and active sub-sliced slab caches.
#[repr(align(64))]
struct CoreShard {
    local_free: TreiberPageStack,
    remote_return: TreiberPageStack,
    /// Lock-free cache of partial pages: `[channel][sub_class][slot]` packing `(generation << 32) | page_idx`.
    active_slabs: [[[AtomicU64; SLAB_CACHE_SLOTS]; 3]; HopChannel::COUNT],
}

impl CoreShard {
    fn new() -> Self {
        let active_slabs = std::array::from_fn(|_| {
            std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(NONE_SLAB_ENTRY)))
        });
        Self {
            local_free: TreiberPageStack::new(),
            remote_return: TreiberPageStack::new(),
            active_slabs,
        }
    }

    #[inline]
    fn pack_slab(generation: u32, page_idx: u32) -> u64 {
        ((generation as u64) << 32) | (page_idx as u64)
    }

    #[inline]
    fn unpack_slab(entry: u64) -> (u32, u32) {
        ((entry >> 32) as u32, entry as u32)
    }

    fn publish_slab(
        &self,
        channel: HopChannel,
        sub_class_idx: usize,
        generation: u32,
        page_idx: u32,
    ) {
        let entry = Self::pack_slab(generation, page_idx);
        let slots = &self.active_slabs[channel.index()][sub_class_idx];
        for slot in slots {
            if slot.load(Ordering::SeqCst) == entry {
                return;
            }
        }
        for slot in slots {
            if slot
                .compare_exchange(NONE_SLAB_ENTRY, entry, Ordering::Release, Ordering::Relaxed)
                .is_ok()
            {
                return;
            }
        }
    }

    fn unpublish_slab(
        &self,
        channel: HopChannel,
        sub_class_idx: usize,
        generation: u32,
        page_idx: u32,
    ) {
        let entry = Self::pack_slab(generation, page_idx);
        let slots = &self.active_slabs[channel.index()][sub_class_idx];
        for slot in slots {
            if slot.load(Ordering::Relaxed) == entry {
                let _ = slot.compare_exchange(
                    entry,
                    NONE_SLAB_ENTRY,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                );
            }
        }
    }
}

/// Per-partition priority-preserving quota limits (`TailHop3 > ChainHop2 > {ClientHop1,
/// ReadStaging, AdminBg}`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PartitionQuotaLimits {
    client_hop1_cap: usize,
    read_staging_cap: usize,
    admin_bg_cap: usize,
    low_priority_limit: usize,
    non_tail_limit: usize,
}

impl PartitionQuotaLimits {
    #[inline]
    fn low_channel_cap(self, channel: HopChannel) -> usize {
        match channel {
            HopChannel::ClientHop1 => self.client_hop1_cap,
            HopChannel::ReadStaging => self.read_staging_cap,
            HopChannel::AdminBg => self.admin_bg_cap,
            HopChannel::ChainHop2 | HopChannel::TailHop3 => 0,
        }
    }

    fn from_partition_quotas(pq: ChannelQuotas, part_pages: usize) -> Self {
        Self {
            client_hop1_cap: pq.client_hop1_pages,
            read_staging_cap: pq.read_staging_pages,
            admin_bg_cap: pq.admin_bg_pages,
            low_priority_limit: part_pages
                .saturating_sub(pq.chain_hop2_pages.saturating_add(pq.tail_hop3_pages)),
            non_tail_limit: part_pages.saturating_sub(pq.tail_hop3_pages),
        }
    }

    fn distribute_weighted<const N: usize>(
        budget: usize,
        mins: [usize; N],
        caps: [usize; N],
    ) -> [usize; N] {
        let mut alloc = mins;
        let min_sum: usize = mins.iter().sum();
        let rem = budget.saturating_sub(min_sum);
        if rem == 0 {
            return alloc;
        }
        let surplus: [usize; N] = std::array::from_fn(|i| caps[i].saturating_sub(mins[i]));
        let total_surplus: usize = surplus.iter().sum();
        if rem >= total_surplus {
            return caps;
        }

        let mut fracs: [(u128, usize); N] = [(0, 0); N];
        let mut leftover = rem;
        let total_u = total_surplus as u128;
        let rem_u = rem as u128;
        for i in 0..N {
            let num = rem_u * (surplus[i] as u128);
            let add = (num / total_u) as usize;
            alloc[i] += add;
            leftover -= add;
            fracs[i] = (num % total_u, i);
        }

        if leftover > 0 {
            let mut order: Vec<(u128, usize)> = fracs
                .into_iter()
                .filter(|&(_, i)| alloc[i] < caps[i])
                .collect();
            order.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
            for (_, i) in order.into_iter().take(leftover) {
                alloc[i] += 1;
            }
        }
        alloc
    }

    fn derive_for_partition(global: ChannelQuotas, part_pages: usize) -> Result<Self> {
        let q_tail = global.tail_hop3_pages;
        let q_chain = global.chain_hop2_pages;
        let q_c1 = global.client_hop1_pages;
        let q_rs = global.read_staging_pages;
        let q_bg = global.admin_bg_pages;
        let q_low = q_c1.saturating_add(q_rs).saturating_add(q_bg);

        let need_tail = usize::from(q_tail > 0);
        let need_chain = usize::from(q_chain > 0);
        let has_low = usize::from(q_low > 0);
        let min_drain_pages = need_tail + need_chain + has_low;
        if part_pages < min_drain_pages {
            return Err(ZulufsError::InvalidArgument(format!(
                "partition has {part_pages} base pages, fewer than minimum {min_drain_pages} required to preserve per-partition drain channel isolation for quotas {global:?}"
            )));
        }

        let active_channels = need_tail
            + need_chain
            + usize::from(q_c1 > 0)
            + usize::from(q_rs > 0)
            + usize::from(q_bg > 0);
        let sum_q = global.total_pages();
        let budget = part_pages.min(sum_q);

        if part_pages >= active_channels {
            let mins = [
                need_tail,
                need_chain,
                usize::from(q_c1 > 0),
                usize::from(q_rs > 0),
                usize::from(q_bg > 0),
            ];
            let caps = [q_tail, q_chain, q_c1, q_rs, q_bg];
            let [p_tail, p_chain, p_c1, p_rs, p_bg] = Self::distribute_weighted(budget, mins, caps);
            Ok(Self {
                client_hop1_cap: p_c1,
                read_staging_cap: p_rs,
                admin_bg_cap: p_bg,
                low_priority_limit: part_pages.saturating_sub(p_tail.saturating_add(p_chain)),
                non_tail_limit: part_pages.saturating_sub(p_tail),
            })
        } else {
            let mins = [need_tail, need_chain, has_low];
            let caps = [q_tail, q_chain, q_low];
            let [p_tail, _p_chain, p_low] = Self::distribute_weighted(budget, mins, caps);
            Ok(Self {
                client_hop1_cap: q_c1.min(p_low),
                read_staging_cap: q_rs.min(p_low),
                admin_bg_cap: q_bg.min(p_low),
                low_priority_limit: p_low,
                non_tail_limit: part_pages.saturating_sub(p_tail),
            })
        }
    }
}

/// Disjoint Super-Region partition owned by one worker `io_uring` instance (`1x` `RLIMIT_MEMLOCK`).
struct PartitionMeta {
    region_range: std::ops::Range<usize>,
    total_pages: usize,
    pages_in_use: AtomicUsize,
    /// Pages held by all non-`TailHop3` channels (`ClientHop1 + ReadStaging + AdminBg + ChainHop2`),
    /// strictly capped at `limits.non_tail_limit` so `TailHop3` drain hops can NEVER be starved
    /// inside any worker partition.
    non_tail_pages_in_use: AtomicUsize,
    /// Aggregate pages held by low-priority channels (`ClientHop1 + ReadStaging + AdminBg`),
    /// strictly capped at `limits.low_priority_limit` so neither `ChainHop2` nor `TailHop3` can
    /// be starved even on tight partitions with fewer pages than active channels.
    low_priority_pages_in_use: AtomicUsize,
    limits: Option<PartitionQuotaLimits>,
    channel_pages_in_use: [AtomicUsize; HopChannel::COUNT],
}

impl PartitionMeta {
    fn new(
        region_range: std::ops::Range<usize>,
        total_pages: usize,
        limits: Option<PartitionQuotaLimits>,
    ) -> Self {
        Self {
            region_range,
            total_pages,
            pages_in_use: AtomicUsize::new(0),
            non_tail_pages_in_use: AtomicUsize::new(0),
            low_priority_pages_in_use: AtomicUsize::new(0),
            limits,
            channel_pages_in_use: std::array::from_fn(|_| AtomicUsize::new(0)),
        }
    }
}

struct BufferPoolInner {
    pool_id: u64,
    super_region_bytes: usize,
    regions: Box<[SuperRegion]>,
    partitions: Box<[PartitionMeta]>,
    pages: Box<[PageMeta]>,
    cores: Box<[CoreShard]>,
    quotas: ChannelQuotas,
    channel_pages_in_use: [AtomicUsize; HopChannel::COUNT],
    active_buffers: AtomicUsize,
    cross_core_returns: AtomicU64,
}

impl BufferPoolInner {
    #[inline]
    fn current_core_idx(&self) -> usize {
        current_worker_id() % self.cores.len()
    }

    fn try_reserve_counter(counter: &AtomicUsize, limit: usize, channel: HopChannel) -> Result<()> {
        let mut cur = counter.load(Ordering::Acquire);
        loop {
            if cur >= limit {
                return Err(ZulufsError::BufferPoolExhausted {
                    channel: channel.as_str(),
                });
            }
            match counter.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return Ok(()),
                Err(actual) => cur = actual,
            }
        }
    }

    fn try_reserve_channel_page(&self, channel: HopChannel) -> Result<()> {
        let limit = self.quotas.quota_for(channel);
        Self::try_reserve_counter(&self.channel_pages_in_use[channel.index()], limit, channel)
    }

    fn release_channel_page(&self, channel: HopChannel) {
        let prev = self.channel_pages_in_use[channel.index()].fetch_sub(1, Ordering::Release);
        debug_assert!(prev > 0, "channel page quota underflow");
    }

    /// Reserves a `2 MiB` base page strictly inside `partition_id`, enforcing:
    /// 1. Global hard [`ChannelQuotas`] (`self.quotas`).
    /// 2. Priority-preserving per-partition hop isolation (`TailHop3 > ChainHop2 > {ClientHop1,
    ///    ReadStaging, AdminBg}`): ingress/read/bg channels are capped individually and in
    ///    aggregate so they can NEVER starve `ChainHop2` or `TailHop3` on this partition, while
    ///    `ChainHop2` and `TailHop3` may burst up to the global channel quota on a hot `Mid`/`Tail`
    ///    worker partition without ever encroaching on `TailHop3`'s reserved headroom.
    /// 3. Strict per-partition physical page capacity (`part.total_pages`).
    fn try_reserve_page_in_partition(
        &self,
        partition_id: usize,
        channel: HopChannel,
    ) -> Result<()> {
        self.try_reserve_channel_page(channel)?;
        let part = &self.partitions[partition_id];
        let mut reserved_part_channel = false;
        let mut reserved_low_priority = false;
        let mut reserved_non_tail = false;

        if let Some(lim) = part.limits {
            if matches!(
                channel,
                HopChannel::ClientHop1 | HopChannel::ReadStaging | HopChannel::AdminBg
            ) {
                if let Err(err) = Self::try_reserve_counter(
                    &part.channel_pages_in_use[channel.index()],
                    lim.low_channel_cap(channel),
                    channel,
                ) {
                    self.release_channel_page(channel);
                    return Err(err);
                }
                reserved_part_channel = true;
                if let Err(err) = Self::try_reserve_counter(
                    &part.low_priority_pages_in_use,
                    lim.low_priority_limit,
                    channel,
                ) {
                    part.channel_pages_in_use[channel.index()].fetch_sub(1, Ordering::Release);
                    self.release_channel_page(channel);
                    return Err(err);
                }
                reserved_low_priority = true;
            }
            if channel != HopChannel::TailHop3 {
                if let Err(err) = Self::try_reserve_counter(
                    &part.non_tail_pages_in_use,
                    lim.non_tail_limit,
                    channel,
                ) {
                    if reserved_low_priority {
                        part.low_priority_pages_in_use
                            .fetch_sub(1, Ordering::Release);
                    }
                    if reserved_part_channel {
                        part.channel_pages_in_use[channel.index()].fetch_sub(1, Ordering::Release);
                    }
                    self.release_channel_page(channel);
                    return Err(err);
                }
                reserved_non_tail = true;
            }
        }

        if let Err(err) = Self::try_reserve_counter(&part.pages_in_use, part.total_pages, channel) {
            if reserved_non_tail {
                part.non_tail_pages_in_use.fetch_sub(1, Ordering::Release);
            }
            if reserved_low_priority {
                part.low_priority_pages_in_use
                    .fetch_sub(1, Ordering::Release);
            }
            if reserved_part_channel {
                part.channel_pages_in_use[channel.index()].fetch_sub(1, Ordering::Release);
            }
            self.release_channel_page(channel);
            return Err(err);
        }
        Ok(())
    }

    /// Pops a free `2 MiB` base page strictly belonging to `partition_id` after capacity was reserved.
    fn pop_base_page_in_partition(&self, partition_id: usize) -> u32 {
        loop {
            if let Some(idx) = self.cores[partition_id].local_free.pop(&self.pages) {
                return idx;
            }
            if let Some(idx) = self.cores[partition_id].remote_return.pop(&self.pages) {
                return idx;
            }
            std::hint::spin_loop();
        }
    }

    /// Pops a free `2 MiB` base page after a channel quota slot has already been reserved.
    fn pop_base_page(&self, preferred_core: usize) -> u32 {
        let num_cores = self.cores.len();
        loop {
            // Fast path: current core local free list, then cross-core return queue.
            if let Some(idx) = self.cores[preferred_core].local_free.pop(&self.pages) {
                return idx;
            }
            if let Some(idx) = self.cores[preferred_core].remote_return.pop(&self.pages) {
                return idx;
            }
            // Work-steal from peer cores so no channel is falsely starved by core imbalance.
            for offset in 1..num_cores {
                let peer = (preferred_core + offset) % num_cores;
                if let Some(idx) = self.cores[peer].remote_return.pop(&self.pages) {
                    return idx;
                }
                if let Some(idx) = self.cores[peer].local_free.pop(&self.pages) {
                    return idx;
                }
            }
            std::hint::spin_loop();
        }
    }

    /// Attempts to claim a free sub-slot from an existing partial page cached in `core_idx`.
    fn try_alloc_from_core_slabs(
        &self,
        core_idx: usize,
        channel: HopChannel,
        class: BufClass,
        sub_class_idx: usize,
    ) -> Option<(u32, u8, u32)> {
        self.try_alloc_from_core_slabs_filtered(core_idx, channel, class, sub_class_idx, &|_, _| {
            true
        })
    }

    /// Attempts to claim a free sub-slot from an existing partial page cached in `core_idx` whose
    /// `(super_region_id, base_page_idx)` satisfies `page_filter`.
    fn try_alloc_from_core_slabs_filtered(
        &self,
        core_idx: usize,
        channel: HopChannel,
        class: BufClass,
        sub_class_idx: usize,
        page_filter: &impl Fn(u16, u32) -> bool,
    ) -> Option<(u32, u8, u32)> {
        let slots = &self.cores[core_idx].active_slabs[channel.index()][sub_class_idx];
        for slot in slots {
            let entry = slot.load(Ordering::Acquire);
            if entry == NONE_SLAB_ENTRY {
                continue;
            }
            let (entry_gen, page_idx) = CoreShard::unpack_slab(entry);
            let page = &self.pages[page_idx as usize];
            if !page_filter(
                page.super_region_id,
                page.region_offset / BASE_PAGE_BYTES as u32,
            ) {
                continue;
            }

            // Pin `live_slots` before inspecting page ownership or bitmask so the page cannot
            // retire underneath us.
            let mut cur = page.live_slots.load(Ordering::Acquire);
            let mut pinned = false;
            loop {
                if cur == 0 || (cur & PAGE_RETIRED_BIT) != 0 {
                    break;
                }
                match page.live_slots.compare_exchange_weak(
                    cur,
                    cur + 1,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        pinned = true;
                        break;
                    }
                    Err(actual) => cur = actual,
                }
            }

            if !pinned {
                let _ = slot.compare_exchange(
                    entry,
                    NONE_SLAB_ENTRY,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                );
                continue;
            }

            // Now holding a `live_slots` pin: verify generation, channel, and class match.
            let page_gen = page.generation.load(Ordering::Acquire);
            let page_ch = HopChannel::from_u8(page.owner_channel.load(Ordering::Relaxed));
            let page_cls = BufClass::from_u8(page.buf_class.load(Ordering::Relaxed));
            if page_gen != entry_gen || page_ch != channel || page_cls != class {
                self.release_live_pin(page_idx);
                let _ = slot.compare_exchange(
                    entry,
                    NONE_SLAB_ENTRY,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                );
                continue;
            }

            if let Some(sub_idx) = page.try_alloc_bit(class) {
                return Some((page_idx, sub_idx, entry_gen));
            }

            // Page looked full: clear the cache slot with SeqCst ordering BEFORE re-checking
            // `try_alloc_bit` (paired with `SeqCst` fence in `free_slot`) so a concurrently
            // freed sub-slot can never be orphaned unpublished.
            let cleared = slot
                .compare_exchange(entry, NONE_SLAB_ENTRY, Ordering::SeqCst, Ordering::Relaxed)
                .is_ok();
            if cleared {
                // Complete the C++20/Rust Dekker SeqCst fence pairing with `free_slot`'s
                // `clear_bit(Release) -> fence(SeqCst) -> publish_slab(SeqCst)` so a concurrently
                // freed sub-slot can never be missed and orphaned unpublished.
                std::sync::atomic::fence(Ordering::SeqCst);
                if let Some(sub_idx) = page.try_alloc_bit(class) {
                    let owner_core = page.owner_core.load(Ordering::Relaxed) as usize;
                    self.cores[owner_core].publish_slab(
                        channel,
                        sub_class_idx,
                        entry_gen,
                        page_idx,
                    );
                    return Some((page_idx, sub_idx, entry_gen));
                }
            }

            // Page is genuinely full: release speculative pin.
            self.release_live_pin(page_idx);
        }
        None
    }

    fn alloc_slot(
        self: &Arc<Self>,
        bound_partition: Option<u16>,
        channel: HopChannel,
        class: BufClass,
    ) -> Result<SlotLease> {
        let (page_idx, sub_idx, generation) = if self.partitions.len() > 1 {
            if let Some(p_u16) = bound_partition {
                let p = p_u16 as usize;
                if let Some(sub_class_idx) = class.sub_class_index() {
                    if let Some(found) =
                        self.try_alloc_from_core_slabs(p, channel, class, sub_class_idx)
                    {
                        found
                    } else {
                        self.try_reserve_page_in_partition(p, channel)?;
                        let page_idx = self.pop_base_page_in_partition(p);
                        let generation = self.pages[page_idx as usize]
                            .init_for_allocation(channel, p as u16, class);
                        self.cores[p].publish_slab(channel, sub_class_idx, generation, page_idx);
                        (page_idx, 0u8, generation)
                    }
                } else {
                    self.try_reserve_page_in_partition(p, channel)?;
                    let page_idx = self.pop_base_page_in_partition(p);
                    let generation = self.pages[page_idx as usize].init_for_allocation(
                        channel,
                        p as u16,
                        BufClass::Size2M,
                    );
                    (page_idx, 0u8, generation)
                }
            } else {
                // Unbound allocation on a partitioned pool (e.g. RDMA/network staging):
                // prefer the calling worker's partition, spilling to peer partitions if full.
                let num_p = self.partitions.len();
                let start_p = self.current_core_idx();
                if let Some(sub_class_idx) = class.sub_class_index() {
                    if let Some(found) =
                        self.try_alloc_from_core_slabs(start_p, channel, class, sub_class_idx)
                    {
                        found
                    } else {
                        let mut reserved_p = None;
                        let mut last_err = ZulufsError::BufferPoolExhausted {
                            channel: channel.as_str(),
                        };
                        for offset in 0..num_p {
                            let p = (start_p + offset) % num_p;
                            match self.try_reserve_page_in_partition(p, channel) {
                                Ok(()) => {
                                    reserved_p = Some(p);
                                    break;
                                }
                                Err(err) => last_err = err,
                            }
                        }
                        if let Some(p) = reserved_p {
                            let page_idx = self.pop_base_page_in_partition(p);
                            let generation = self.pages[page_idx as usize]
                                .init_for_allocation(channel, p as u16, class);
                            self.cores[p].publish_slab(
                                channel,
                                sub_class_idx,
                                generation,
                                page_idx,
                            );
                            (page_idx, 0u8, generation)
                        } else {
                            let mut found_peer = None;
                            for offset in 1..num_p {
                                let peer = (start_p + offset) % num_p;
                                if let Some(found) = self.try_alloc_from_core_slabs(
                                    peer,
                                    channel,
                                    class,
                                    sub_class_idx,
                                ) {
                                    found_peer = Some(found);
                                    break;
                                }
                            }
                            match found_peer {
                                Some(found) => found,
                                None => return Err(last_err),
                            }
                        }
                    }
                } else {
                    let mut reserved_p = None;
                    let mut last_err = ZulufsError::BufferPoolExhausted {
                        channel: channel.as_str(),
                    };
                    for offset in 0..num_p {
                        let p = (start_p + offset) % num_p;
                        match self.try_reserve_page_in_partition(p, channel) {
                            Ok(()) => {
                                reserved_p = Some(p);
                                break;
                            }
                            Err(err) => last_err = err,
                        }
                    }
                    let Some(p) = reserved_p else {
                        return Err(last_err);
                    };
                    let page_idx = self.pop_base_page_in_partition(p);
                    let generation = self.pages[page_idx as usize].init_for_allocation(
                        channel,
                        p as u16,
                        BufClass::Size2M,
                    );
                    (page_idx, 0u8, generation)
                }
            }
        } else {
            let core_idx = self.current_core_idx();

            if let Some(sub_class_idx) = class.sub_class_index() {
                // 1. Core-local lock-free partial slab fast path.
                if let Some(found) =
                    self.try_alloc_from_core_slabs(core_idx, channel, class, sub_class_idx)
                {
                    found
                } else {
                    // 2. Reserve a fresh 2 MiB base page for this channel.
                    match self.try_reserve_channel_page(channel) {
                        Ok(()) => {
                            let page_idx = self.pop_base_page(core_idx);
                            let generation = self.pages[page_idx as usize].init_for_allocation(
                                channel,
                                core_idx as u16,
                                class,
                            );
                            self.cores[core_idx].publish_slab(
                                channel,
                                sub_class_idx,
                                generation,
                                page_idx,
                            );
                            (page_idx, 0u8, generation)
                        }
                        Err(err) => {
                            // 3. Quota full: scan peer cores' partial slabs for this same channel
                            // before failing so spare sub-slots on other cores are never wasted.
                            let mut found_peer = None;
                            for offset in 1..self.cores.len() {
                                let peer = (core_idx + offset) % self.cores.len();
                                if let Some(found) = self.try_alloc_from_core_slabs(
                                    peer,
                                    channel,
                                    class,
                                    sub_class_idx,
                                ) {
                                    found_peer = Some(found);
                                    break;
                                }
                            }
                            match found_peer {
                                Some(found) => found,
                                None => return Err(err),
                            }
                        }
                    }
                }
            } else {
                // Whole 2 MiB base page.
                self.try_reserve_channel_page(channel)?;
                let page_idx = self.pop_base_page(core_idx);
                let generation = self.pages[page_idx as usize].init_for_allocation(
                    channel,
                    core_idx as u16,
                    BufClass::Size2M,
                );
                (page_idx, 0u8, generation)
            }
        };

        let page = &self.pages[page_idx as usize];
        let sub_offset = (sub_idx as usize) * class.bytes();
        let region_offset = page.region_offset + sub_offset as u32;
        // SAFETY: `sub_offset + class.bytes() <= BASE_PAGE_BYTES`, and `page.base_ptr` points to
        // a valid `2 MiB` slice inside its `SuperRegion`.
        let ptr = unsafe { NonNull::new_unchecked(page.base_ptr.as_ptr().add(sub_offset)) };

        self.active_buffers.fetch_add(1, Ordering::Relaxed);

        Ok(SlotLease {
            pool: Arc::clone(self),
            page_idx,
            sub_idx,
            generation,
            buf_class: class,
            channel,
            super_region_id: page.super_region_id,
            partition_id: page.partition_id,
            partition_buf_index: page.partition_buf_index,
            region_offset,
            ptr,
        })
    }

    /// Attempts to claim a sub-page slot strictly from existing partial slabs across local and
    /// peer cores whose `(super_region_id, base_page_idx)` satisfies `page_filter`, without
    /// reserving or popping any new `2 MiB` base page.
    fn try_alloc_existing_slab_slot(
        self: &Arc<Self>,
        bound_partition: Option<u16>,
        channel: HopChannel,
        class: BufClass,
        page_filter: &impl Fn(u16, u32) -> bool,
    ) -> Option<SlotLease> {
        let sub_class_idx = class.sub_class_index()?;
        let found = if self.partitions.len() > 1
            && let Some(p) = bound_partition
        {
            self.try_alloc_from_core_slabs_filtered(
                p as usize,
                channel,
                class,
                sub_class_idx,
                page_filter,
            )
        } else {
            let core_idx = self.current_core_idx();
            let mut hit_opt = None;
            for offset in 0..self.cores.len() {
                let core = (core_idx + offset) % self.cores.len();
                if let Some(hit) = self.try_alloc_from_core_slabs_filtered(
                    core,
                    channel,
                    class,
                    sub_class_idx,
                    page_filter,
                ) {
                    hit_opt = Some(hit);
                    break;
                }
            }
            hit_opt
        };
        let (page_idx, sub_idx, generation) = found?;
        let page = &self.pages[page_idx as usize];
        let sub_offset = (sub_idx as usize) * class.bytes();
        let region_offset = page.region_offset + sub_offset as u32;
        // SAFETY: `sub_offset + class.bytes() <= BASE_PAGE_BYTES`, and `page.base_ptr` points to
        // a valid `2 MiB` slice inside its `SuperRegion`.
        let ptr = unsafe { NonNull::new_unchecked(page.base_ptr.as_ptr().add(sub_offset)) };

        self.active_buffers.fetch_add(1, Ordering::Relaxed);

        Some(SlotLease {
            pool: Arc::clone(self),
            page_idx,
            sub_idx,
            generation,
            buf_class: class,
            channel,
            super_region_id: page.super_region_id,
            partition_id: page.partition_id,
            partition_buf_index: page.partition_buf_index,
            region_offset,
            ptr,
        })
    }

    /// Releases a `live_slots` pin; retires the `2 MiB` base page back to its home core and
    /// frees its channel quota when the last pin drops.
    fn release_live_pin(&self, page_idx: u32) {
        let page = &self.pages[page_idx as usize];
        let prev = page.live_slots.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(prev >= 1 && (prev & PAGE_RETIRED_BIT) == 0);
        if prev != 1 {
            return;
        }

        // We observed `1 -> 0`. No concurrent allocator can increment `live_slots` from `0`,
        // so transitioning `0 -> PAGE_RETIRED_BIT` exclusively claims retirement ownership.
        let retired = page.live_slots.compare_exchange(
            0,
            PAGE_RETIRED_BIT,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        debug_assert!(retired.is_ok(), "unique last holder must retire page");

        let channel = HopChannel::from_u8(page.owner_channel.load(Ordering::Acquire));
        let owner_core = page.owner_core.load(Ordering::Acquire) as usize;
        let class = BufClass::from_u8(page.buf_class.load(Ordering::Acquire));
        let old_gen = page.generation.fetch_add(1, Ordering::Release);

        if let Some(sub_class_idx) = class.sub_class_index() {
            self.cores[owner_core].unpublish_slab(channel, sub_class_idx, old_gen, page_idx);
        }

        // Push physical page back BEFORE decrementing partition/channel quotas so any subsequent
        // thread that acquires a quota slot is guaranteed to find a free physical page.
        let home_core = page.home_core as usize;
        let cur_core = self.current_core_idx();
        if cur_core == home_core {
            self.cores[home_core].local_free.push(&self.pages, page_idx);
        } else {
            self.cores[home_core]
                .remote_return
                .push(&self.pages, page_idx);
            self.cross_core_returns.fetch_add(1, Ordering::Relaxed);
        }

        if self.partitions.len() > 1 {
            let part = &self.partitions[page.partition_id as usize];
            let prev_part = part.pages_in_use.fetch_sub(1, Ordering::Release);
            debug_assert!(prev_part > 0, "partition page count underflow");
            if part.limits.is_some() {
                if channel != HopChannel::TailHop3 {
                    let prev_nt = part.non_tail_pages_in_use.fetch_sub(1, Ordering::Release);
                    debug_assert!(prev_nt > 0, "partition non-tail page count underflow");
                }
                if matches!(
                    channel,
                    HopChannel::ClientHop1 | HopChannel::ReadStaging | HopChannel::AdminBg
                ) {
                    let prev_lp = part
                        .low_priority_pages_in_use
                        .fetch_sub(1, Ordering::Release);
                    debug_assert!(prev_lp > 0, "partition low-priority page count underflow");
                    let prev_pch =
                        part.channel_pages_in_use[channel.index()].fetch_sub(1, Ordering::Release);
                    debug_assert!(prev_pch > 0, "partition channel quota underflow");
                }
            }
        }

        self.release_channel_page(channel);
    }

    fn free_slot(&self, lease: &SlotLease) {
        self.active_buffers.fetch_sub(1, Ordering::Relaxed);
        let page = &self.pages[lease.page_idx as usize];

        if let Some(sub_class_idx) = lease.buf_class.sub_class_index() {
            page.clear_bit(lease.buf_class, lease.sub_idx);
            // Pairs with SeqCst clear + re-check in `try_alloc_from_core_slabs` so a concurrent
            // eviction of a full slab entry cannot miss this newly freed bit.
            std::sync::atomic::fence(Ordering::SeqCst);
            // While we STILL hold our `live_slots` pin, re-publish this page into its owner
            // core's active slab cache if other slots remain live so freed slots are immediately
            // reusable without allocating another 2 MiB base page.
            if page.live_slots.load(Ordering::Relaxed) > 1 {
                let owner_core = page.owner_core.load(Ordering::Relaxed) as usize;
                self.cores[owner_core].publish_slab(
                    lease.channel,
                    sub_class_idx,
                    lease.generation,
                    lease.page_idx,
                );
            }
        }

        self.release_live_pin(lease.page_idx);
    }
}

/// Owned slot lease returned to `AlignedBufferPool` automatically on `Drop`.
struct SlotLease {
    pool: Arc<BufferPoolInner>,
    page_idx: u32,
    sub_idx: u8,
    generation: u32,
    buf_class: BufClass,
    channel: HopChannel,
    super_region_id: u16,
    partition_id: u16,
    partition_buf_index: u16,
    region_offset: u32,
    ptr: NonNull<u8>,
}

// SAFETY: `SlotLease` uniquely owns a disjoint sub-slice of a `SuperRegion` kept alive by `pool`.
unsafe impl Send for SlotLease {}
// SAFETY: Shared references only inspect immutable geometry or delegate to thread-safe `pool`.
unsafe impl Sync for SlotLease {}

impl Drop for SlotLease {
    fn drop(&mut self) {
        self.pool.free_slot(self);
    }
}

/// Page/HugePage-aligned `64 MiB` Super-Region DMA buffer pool with hard-isolated virtual
/// channel quotas (`HopChannel`) and per-core lock-free allocation.
#[derive(Clone)]
pub struct AlignedBufferPool {
    inner: Arc<BufferPoolInner>,
    bound_partition: Option<u16>,
}

impl AlignedBufferPool {
    /// Creates a new [`AlignedBufferPool`] allocating `config.super_region_count` Super-Regions
    /// as a single unpartitioned pool shared across `config.num_cores` lock-free shards.
    pub fn new(config: BufferPoolConfig) -> Result<Self> {
        Self::new_partitioned(config, 1)
    }

    /// Creates a new [`AlignedBufferPool`] whose Super-Regions are partitioned into
    /// `num_partitions` mutually disjoint subsets so `W` per-worker `io_uring` instances each
    /// register only `1/W` of the pool, keeping total kernel `RLIMIT_MEMLOCK` at **`1x`** total
    /// pool size (never `W × pool_size`).
    pub fn new_partitioned(config: BufferPoolConfig, num_partitions: usize) -> Result<Self> {
        if config.super_region_bytes == 0
            || !config.super_region_bytes.is_multiple_of(BASE_PAGE_BYTES)
            || config.super_region_bytes > u32::MAX as usize
        {
            return Err(ZulufsError::InvalidArgument(format!(
                "super_region_bytes ({}) must be a non-zero multiple of {} and <= u32::MAX",
                config.super_region_bytes, BASE_PAGE_BYTES
            )));
        }
        if config.super_region_count == 0 || config.super_region_count > u16::MAX as usize {
            return Err(ZulufsError::InvalidArgument(format!(
                "super_region_count ({}) must be in 1..={}",
                config.super_region_count,
                u16::MAX
            )));
        }
        if config.num_cores == 0 || config.num_cores > u16::MAX as usize {
            return Err(ZulufsError::InvalidArgument(format!(
                "num_cores ({}) must be in 1..={}",
                config.num_cores,
                u16::MAX
            )));
        }
        if num_partitions == 0 || num_partitions > u16::MAX as usize {
            return Err(ZulufsError::InvalidArgument(format!(
                "num_partitions ({num_partitions}) must be in 1..={}",
                u16::MAX
            )));
        }

        // Safe without overflow checks: `pages_per_region <= 2047` and `super_region_count <= 65535`,
        // so `total_pages <= 134,150,145 << NONE_PAGE_IDX (u32::MAX)`.
        let pages_per_region = config.super_region_bytes / BASE_PAGE_BYTES;
        let total_pages = pages_per_region * config.super_region_count;
        if total_pages < num_partitions {
            return Err(ZulufsError::InvalidArgument(format!(
                "total base pages ({total_pages}, {} MiB) must be >= num_partitions ({num_partitions}) so each worker owns a disjoint io_uring FixedBuffers partition",
                (total_pages * BASE_PAGE_BYTES) / (1024 * 1024)
            )));
        }

        // Allocate Super-Regions keeping exact `1x` total mapped bytes across all partitions.
        let mut regions = Vec::new();
        let mut partition_ranges: Vec<(std::ops::Range<usize>, usize)> =
            Vec::with_capacity(num_partitions);

        if num_partitions == 1 {
            regions.reserve_exact(config.super_region_count);
            for _ in 0..config.super_region_count {
                regions.push(SuperRegion::allocate(config.super_region_bytes)?);
            }
            partition_ranges.push((0..config.super_region_count, total_pages));
        } else if config.super_region_count >= num_partitions {
            regions.reserve_exact(config.super_region_count);
            for _ in 0..config.super_region_count {
                regions.push(SuperRegion::allocate(config.super_region_bytes)?);
            }
            let base_r = config.super_region_count / num_partitions;
            let extra_r = config.super_region_count % num_partitions;
            let mut cursor = 0usize;
            for p in 0..num_partitions {
                let count_r = base_r + usize::from(p < extra_r);
                let end = cursor + count_r;
                partition_ranges.push((cursor..end, count_r * pages_per_region));
                cursor = end;
            }
        } else {
            // Fewer configured Super-Regions than workers (e.g. 1 × 64 MiB across 4 workers):
            // sub-partition total `2 MiB` base pages into `num_partitions` disjoint Super-Regions
            // so total mapped and `RLIMIT_MEMLOCK`-pinned memory stays exact `1x`.
            regions.reserve_exact(num_partitions);
            let base_p = total_pages / num_partitions;
            let extra_p = total_pages % num_partitions;
            for p in 0..num_partitions {
                let pages_p = base_p + usize::from(p < extra_p);
                regions.push(SuperRegion::allocate(pages_p * BASE_PAGE_BYTES)?);
                partition_ranges.push((p..(p + 1), pages_p));
            }
        }

        let mut partitions = Vec::with_capacity(num_partitions);
        let quotas = match config.quotas {
            Some(q) => {
                let sum = q.checked_total_pages().ok_or_else(|| {
                    ZulufsError::InvalidArgument("sum of channel quotas overflows usize".into())
                })?;
                if sum > total_pages {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "sum of channel quotas ({sum}) exceeds total base pages ({total_pages})"
                    )));
                }
                for (range, part_pages) in &partition_ranges {
                    let lim = if num_partitions > 1 {
                        Some(PartitionQuotaLimits::derive_for_partition(q, *part_pages)?)
                    } else {
                        None
                    };
                    partitions.push(PartitionMeta::new(range.clone(), *part_pages, lim));
                }
                q
            }
            None => {
                let global_quotas = ChannelQuotas::default_for_pages(total_pages)?;
                for (range, part_pages) in &partition_ranges {
                    let lim = if num_partitions > 1 {
                        if *part_pages >= 5 {
                            Some(PartitionQuotaLimits::from_partition_quotas(
                                ChannelQuotas::default_for_pages(*part_pages)?,
                                *part_pages,
                            ))
                        } else {
                            Some(PartitionQuotaLimits::derive_for_partition(
                                global_quotas,
                                *part_pages,
                            )?)
                        }
                    } else {
                        None
                    };
                    partitions.push(PartitionMeta::new(range.clone(), *part_pages, lim));
                }
                global_quotas
            }
        };

        let shard_count = if num_partitions > 1 {
            num_partitions
        } else {
            config.num_cores
        };
        let mut pages = Vec::with_capacity(total_pages);
        let mut cores = Vec::with_capacity(shard_count);
        for _ in 0..shard_count {
            cores.push(CoreShard::new());
        }

        let mut page_idx = 0usize;
        for (part_idx, (range, _)) in partition_ranges.iter().enumerate() {
            for (local_region_idx, region_idx) in range.clone().enumerate() {
                let region = &regions[region_idx];
                let region_pages = region.len / BASE_PAGE_BYTES;
                for local_page in 0..region_pages {
                    let region_offset = (local_page * BASE_PAGE_BYTES) as u32;
                    // SAFETY: `local_page * BASE_PAGE_BYTES < region.len`, so `base_ptr.add(...)`
                    // stays strictly within the mapped `SuperRegion`.
                    let base_ptr = unsafe {
                        NonNull::new_unchecked(region.base_ptr.as_ptr().add(region_offset as usize))
                    };
                    let home_core = if num_partitions > 1 {
                        part_idx as u16
                    } else {
                        (page_idx % config.num_cores) as u16
                    };
                    pages.push(PageMeta::new(
                        region_idx as u16,
                        part_idx as u16,
                        local_region_idx as u16,
                        region_offset,
                        base_ptr,
                        home_core,
                    ));
                    page_idx += 1;
                }
            }
        }

        let pages = pages.into_boxed_slice();
        let cores = cores.into_boxed_slice();
        for (idx, page) in pages.iter().enumerate() {
            cores[page.home_core as usize]
                .local_free
                .push(&pages, idx as u32);
        }

        let channel_pages_in_use = std::array::from_fn(|_| AtomicUsize::new(0));
        let inner = BufferPoolInner {
            pool_id: NEXT_POOL_ID.fetch_add(1, Ordering::Relaxed),
            super_region_bytes: config.super_region_bytes,
            regions: regions.into_boxed_slice(),
            partitions: partitions.into_boxed_slice(),
            pages,
            cores,
            quotas,
            channel_pages_in_use,
            active_buffers: AtomicUsize::new(0),
            cross_core_returns: AtomicU64::new(0),
        };

        Ok(Self {
            inner: Arc::new(inner),
            bound_partition: None,
        })
    }

    /// Unique identifier for this pool instance (used to validate `io_uring` fixed-buffer matches).
    #[inline]
    pub fn pool_id(&self) -> u64 {
        self.inner.pool_id
    }

    /// Number of disjoint Super-Region partitions (`1` for unpartitioned pools, `W` for
    /// worker-partitioned pools).
    #[inline]
    pub fn partition_count(&self) -> usize {
        self.inner.partitions.len()
    }

    /// Partition index this handle is strictly bound to, if obtained via [`Self::partition_handle`].
    #[inline]
    pub fn bound_partition(&self) -> Option<usize> {
        self.bound_partition.map(usize::from)
    }

    /// Returns a partition-scoped handle whose allocations come exclusively from `partition_id`'s
    /// disjoint Super-Region subset so every buffer is guaranteed registered on worker
    /// `partition_id`'s `io_uring` `FixedBuffers` ring.
    pub fn partition_handle(&self, partition_id: usize) -> Result<Self> {
        if partition_id >= self.inner.partitions.len() {
            return Err(ZulufsError::InvalidArgument(format!(
                "partition_id ({partition_id}) out of range (partition_count = {})",
                self.inner.partitions.len()
            )));
        }
        Ok(Self {
            inner: Arc::clone(&self.inner),
            bound_partition: Some(partition_id as u16),
        })
    }

    /// Returns the disjoint `libc::iovec`s belonging exclusively to `partition_id`
    /// (`buf_index == FixedBufMut::partition_buf_index()`).
    pub fn partition_iovecs(&self, partition_id: usize) -> Result<Vec<libc::iovec>> {
        let part = self.inner.partitions.get(partition_id).ok_or_else(|| {
            ZulufsError::InvalidArgument(format!(
                "partition_id ({partition_id}) out of range (partition_count = {})",
                self.inner.partitions.len()
            ))
        })?;
        Ok(self.inner.regions[part.region_range.clone()]
            .iter()
            .map(SuperRegion::as_iovec)
            .collect())
    }

    /// Total mapped bytes owned by `partition_id` (equals the exact `RLIMIT_MEMLOCK` footprint
    /// registered on worker `partition_id`'s `io_uring` ring).
    pub fn partition_bytes(&self, partition_id: usize) -> Result<usize> {
        let part = self.inner.partitions.get(partition_id).ok_or_else(|| {
            ZulufsError::InvalidArgument(format!(
                "partition_id ({partition_id}) out of range (partition_count = {})",
                self.inner.partitions.len()
            ))
        })?;
        Ok(self.inner.regions[part.region_range.clone()]
            .iter()
            .map(|r| r.len)
            .sum())
    }

    /// Returns the `libc::iovec`s to register with `io_uring_register_buffers` for this handle:
    /// only the bound partition's Super-Regions if partition-scoped, otherwise all Super-Regions.
    pub fn registered_iovecs(&self) -> Vec<libc::iovec> {
        match self.bound_partition {
            Some(p) => self
                .partition_iovecs(usize::from(p))
                .expect("bound_partition validated at construction"),
            None => self.super_region_iovecs(),
        }
    }

    /// Total bytes covered by [`Self::registered_iovecs`].
    #[inline]
    pub fn registered_bytes(&self) -> usize {
        match self.bound_partition {
            Some(p) => self
                .partition_bytes(usize::from(p))
                .expect("bound_partition validated at construction"),
            None => self.total_bytes(),
        }
    }

    /// Total mapped bytes across all Super-Regions in the pool (`1x` aggregate memory).
    #[inline]
    pub fn total_bytes(&self) -> usize {
        self.inner.pages.len() * BASE_PAGE_BYTES
    }

    /// Allocates an aligned mutable buffer of `class` charged to `channel`'s isolated quota.
    pub fn alloc(&self, channel: HopChannel, class: BufClass) -> Result<FixedBufMut> {
        let lease = self
            .inner
            .alloc_slot(self.bound_partition, channel, class)?;
        let cap = class.bytes() as u32;
        Ok(FixedBufMut {
            lease,
            capacity: cap,
            len: cap,
        })
    }

    /// Allocates the smallest aligned [`BufClass`] buffer capable of holding `min_bytes`.
    pub fn alloc_for_len(&self, channel: HopChannel, min_bytes: usize) -> Result<FixedBufMut> {
        let class = BufClass::for_len(min_bytes)?;
        self.alloc(channel, class)
    }

    /// Attempts to allocate a sub-page [`BufClass`] buffer (`class != BufClass::Size2M`) strictly
    /// from already-active partial slabs on `channel` across the current and peer cores whose
    /// `(super_region_id, base_page_index)` satisfies `page_filter`, WITHOUT reserving any new
    /// `2 MiB` base page from `channel`'s quota (`R2 P1-2`).
    pub fn try_alloc_from_existing_slabs<F>(
        &self,
        channel: HopChannel,
        class: BufClass,
        page_filter: F,
    ) -> Option<FixedBufMut>
    where
        F: Fn(u16, u32) -> bool,
    {
        let lease = self.inner.try_alloc_existing_slab_slot(
            self.bound_partition,
            channel,
            class,
            &page_filter,
        )?;
        let cap = class.bytes() as u32;
        Some(FixedBufMut {
            lease,
            capacity: cap,
            len: cap,
        })
    }

    /// Returns one `libc::iovec` per `SuperRegion` (`buf_index == super_region_id`) suitable
    /// for Linux `io_uring_register_buffers` and RDMA `ibv_reg_mr` registration.
    pub fn super_region_iovecs(&self) -> Vec<libc::iovec> {
        self.inner
            .regions
            .iter()
            .map(SuperRegion::as_iovec)
            .collect()
    }

    /// Number of allocated Super-Regions (`== super_region_iovecs().len()`).
    #[inline]
    pub fn super_region_count(&self) -> usize {
        self.inner.regions.len()
    }

    /// Configured byte size of each Super-Region (for sub-partitioned pools where
    /// `super_region_count < num_partitions`, inspect [`Self::super_region_iovecs`] or
    /// [`Self::partition_bytes`] for exact per-region lengths).
    #[inline]
    pub fn super_region_bytes(&self) -> usize {
        self.inner.super_region_bytes
    }

    /// Total number of `2 MiB` base pages across all Super-Regions.
    #[inline]
    pub fn total_base_pages(&self) -> usize {
        self.inner.pages.len()
    }

    /// Configured hard per-channel `2 MiB` base-page quotas.
    #[inline]
    pub fn quotas(&self) -> ChannelQuotas {
        self.inner.quotas
    }

    /// Current number of `2 MiB` base pages held by `channel`.
    #[inline]
    pub fn channel_pages_in_use(&self, channel: HopChannel) -> usize {
        self.inner.channel_pages_in_use[channel.index()].load(Ordering::Acquire)
    }

    /// Returns a snapshot of current pool usage and recycling statistics.
    pub fn stats(&self) -> BufferPoolStats {
        let pages_in_use_by_channel =
            std::array::from_fn(|i| self.inner.channel_pages_in_use[i].load(Ordering::Acquire));
        BufferPoolStats {
            pages_in_use_by_channel,
            active_buffers: self.inner.active_buffers.load(Ordering::Relaxed),
            cross_core_returns: self.inner.cross_core_returns.load(Ordering::Relaxed),
        }
    }
}

impl std::fmt::Debug for AlignedBufferPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AlignedBufferPool")
            .field("pool_id", &self.pool_id())
            .field("super_region_count", &self.super_region_count())
            .field("super_region_bytes", &self.super_region_bytes())
            .field("total_base_pages", &self.total_base_pages())
            .field("quotas", &self.quotas())
            .finish()
    }
}

/// Exclusive mutable zero-copy RAII handle into a registered [`AlignedBufferPool`] Super-Region.
///
/// Automatically returns its slot (and underlying `2 MiB` base page once empty) to its
/// originating core and [`HopChannel`] quota on `Drop`.
pub struct FixedBufMut {
    lease: SlotLease,
    capacity: u32,
    len: u32,
}

impl FixedBufMut {
    /// Owning pool ID (matches [`AlignedBufferPool::pool_id`]).
    #[inline]
    pub fn pool_id(&self) -> u64 {
        self.lease.pool.pool_id
    }

    /// Super-Region index (`buf_index` for full-pool Linux `io_uring` `FixedBuffers`).
    #[inline]
    pub fn super_region_id(&self) -> u16 {
        self.lease.super_region_id
    }

    /// Worker partition index owning this buffer's Super-Region (`0..partition_count()`).
    #[inline]
    pub fn partition_id(&self) -> u16 {
        self.lease.partition_id
    }

    /// Local `io_uring` `FixedBuffers` `buf_index` within this buffer's worker partition.
    #[inline]
    pub fn partition_buf_index(&self) -> u16 {
        self.lease.partition_buf_index
    }

    /// Byte offset of this buffer inside its `SuperRegion`.
    #[inline]
    pub fn region_offset(&self) -> u32 {
        self.lease.region_offset
    }

    /// Total aligned slot capacity in bytes.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity as usize
    }

    /// Size class of this buffer slot.
    #[inline]
    pub fn buf_class(&self) -> BufClass {
        self.lease.buf_class
    }

    /// Virtual channel quota owning this buffer slot.
    #[inline]
    pub fn channel(&self) -> HopChannel {
        self.lease.channel
    }

    /// Mutable raw pointer to the full-capacity start of this buffer.
    #[inline]
    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.lease.ptr.as_ptr()
    }

    /// Sets the logical valid length (`<= capacity`).
    pub fn set_len(&mut self, len: usize) -> Result<()> {
        if len > self.capacity as usize {
            return Err(ZulufsError::InvalidArgument(format!(
                "buffer len {len} exceeds capacity {}",
                self.capacity
            )));
        }
        self.len = len as u32;
        Ok(())
    }

    /// Freezes this mutable buffer into an immutable, DMA-pinnable [`FixedBufSlice`] with
    /// initial `dma_pins == 1` and zero data copies.
    pub fn freeze(self) -> FixedBufSlice {
        let len = self.len;
        let capacity = self.capacity;
        let shared = Arc::new(FixedBufShared {
            lease: self.lease,
            capacity,
            len,
        });
        FixedBufSlice { shared }
    }

    /// Freezes the first `len` bytes into a [`FixedBufSlice`] with zero data copies.
    pub fn freeze_len(mut self, len: usize) -> Result<FixedBufSlice> {
        self.set_len(len)?;
        Ok(self.freeze())
    }
}

impl Deref for FixedBufMut {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &Self::Target {
        // SAFETY: `self.lease.ptr` points to `capacity` initialized bytes inside an anonymous
        // `mmap` Super-Region exclusively owned by `self`, and `self.len <= self.capacity`.
        unsafe { std::slice::from_raw_parts(self.lease.ptr.as_ptr(), self.len as usize) }
    }
}

impl DerefMut for FixedBufMut {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        // SAFETY: `self` has exclusive mutable ownership of `[ptr, ptr + capacity)` inside the
        // mapped Super-Region, and `self.len <= self.capacity`.
        unsafe { std::slice::from_raw_parts_mut(self.lease.ptr.as_ptr(), self.len as usize) }
    }
}

impl std::fmt::Debug for FixedBufMut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FixedBufMut")
            .field("super_region_id", &self.super_region_id())
            .field("region_offset", &self.region_offset())
            .field("capacity", &self.capacity())
            .field("len", &self.len())
            .field("class", &self.buf_class())
            .field("channel", &self.channel())
            .finish()
    }
}

struct FixedBufShared {
    lease: SlotLease,
    capacity: u32,
    len: u32,
}

/// Explicit DMA pin lease guard keeping a [`FixedBufSlice`]'s underlying physical slot pinned
/// in its registered `SuperRegion` until outbound DMA / disk I/O completes.
pub type FixedBufDmaGuard = FixedBufSlice;

/// Immutable, cheaply cloneable, DMA-pinned zero-copy slice into an [`AlignedBufferPool`]
/// `SuperRegion`.
///
/// Cloning increments the underlying `Arc` strong count (`dma_pins`); the buffer slot is returned
/// to its originating core and [`HopChannel`] quota only when the final clone drops.
#[derive(Clone)]
pub struct FixedBufSlice {
    shared: Arc<FixedBufShared>,
}

impl FixedBufSlice {
    /// Owning pool ID (matches [`AlignedBufferPool::pool_id`]).
    #[inline]
    pub fn pool_id(&self) -> u64 {
        self.shared.lease.pool.pool_id
    }

    /// Super-Region index (`buf_index` for full-pool Linux `io_uring` `FixedBuffers`).
    #[inline]
    pub fn super_region_id(&self) -> u16 {
        self.shared.lease.super_region_id
    }

    /// Worker partition index owning this buffer's Super-Region (`0..partition_count()`).
    #[inline]
    pub fn partition_id(&self) -> u16 {
        self.shared.lease.partition_id
    }

    /// Local `io_uring` `FixedBuffers` `buf_index` within this buffer's worker partition.
    #[inline]
    pub fn partition_buf_index(&self) -> u16 {
        self.shared.lease.partition_buf_index
    }

    /// Byte offset of this buffer inside its `SuperRegion`.
    #[inline]
    pub fn region_offset(&self) -> u32 {
        self.shared.lease.region_offset
    }

    /// Total aligned slot capacity in bytes.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.shared.capacity as usize
    }

    /// Size class of this buffer slot.
    #[inline]
    pub fn buf_class(&self) -> BufClass {
        self.shared.lease.buf_class
    }

    /// Virtual channel quota owning this buffer slot.
    #[inline]
    pub fn channel(&self) -> HopChannel {
        self.shared.lease.channel
    }

    /// Current `dma_pins` reference count (`>= 1`).
    #[inline]
    pub fn dma_pins(&self) -> u32 {
        Arc::strong_count(&self.shared) as u32
    }

    /// Current number of live sub-slot allocations on this buffer's underlying `2 MiB` base page.
    ///
    /// When `dma_pins() == 1` and `base_page_live_slots() == 1` under exclusive pool allocation
    /// control, dropping this [`FixedBufSlice`] is guaranteed to immediately retire its `2 MiB`
    /// base page back to the pool.
    #[inline]
    pub fn base_page_live_slots(&self) -> u32 {
        self.shared.lease.pool.pages[self.shared.lease.page_idx as usize]
            .live_slots
            .load(Ordering::Acquire)
            & !PAGE_RETIRED_BIT
    }

    /// Acquires an explicit [`FixedBufDmaGuard`] lease pinning the buffer until dropped.
    #[inline]
    pub fn pin_dma(&self) -> FixedBufDmaGuard {
        self.clone()
    }

    /// Attempts to reclaim exclusive mutable ownership of this buffer slot with zero copies and
    /// without returning the underlying slot/page to the pool, succeeding iff `dma_pins() == 1`
    /// (`R2 P2-2`).
    ///
    /// On success, the returned [`FixedBufMut`] exposes full `capacity()` bytes so callers can
    /// overwrite in place and re-freeze via [`FixedBufMut::freeze_len`].
    pub fn try_into_mut(self) -> std::result::Result<FixedBufMut, Self> {
        match Arc::try_unwrap(self.shared) {
            Ok(shared) => Ok(FixedBufMut {
                lease: shared.lease,
                capacity: shared.capacity,
                len: shared.capacity,
            }),
            Err(shared) => Err(Self { shared }),
        }
    }
}

impl AsRef<[u8]> for FixedBufMut {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl Deref for FixedBufSlice {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &Self::Target {
        // SAFETY: `self.shared.lease.ptr` points to `capacity` immutable initialized bytes
        // pinned by `self.shared`, and `self.shared.len <= self.shared.capacity`.
        unsafe {
            std::slice::from_raw_parts(self.shared.lease.ptr.as_ptr(), self.shared.len as usize)
        }
    }
}

impl AsRef<[u8]> for FixedBufSlice {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl std::fmt::Debug for FixedBufSlice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FixedBufSlice")
            .field("super_region_id", &self.super_region_id())
            .field("region_offset", &self.region_offset())
            .field("capacity", &self.capacity())
            .field("len", &self.len())
            .field("dma_pins", &self.dma_pins())
            .field("class", &self.buf_class())
            .field("channel", &self.channel())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;

    use super::*;

    #[test]
    fn default_super_region_iovecs_match_64mib_layout() {
        let pool = AlignedBufferPool::new(BufferPoolConfig {
            super_region_bytes: DEFAULT_SUPER_REGION_BYTES,
            super_region_count: 2,
            num_cores: 4,
            quotas: None,
        })
        .expect("allocate 2x64MiB pool");

        let iovecs = pool.super_region_iovecs();
        assert_eq!(iovecs.len(), 2);
        for (idx, iov) in iovecs.iter().enumerate() {
            assert_eq!(iov.iov_len, DEFAULT_SUPER_REGION_BYTES);
            let addr = iov.iov_base as usize;
            assert_eq!(
                addr % SUPER_REGION_ALIGN_BYTES,
                0,
                "super-region {idx} must be 2 MiB aligned"
            );
            assert_eq!(addr % MIN_IO_ALIGN_BYTES, 0);
        }
        assert_eq!(pool.total_base_pages(), 64);
    }

    #[test]
    fn all_four_size_classes_are_aligned_and_disjoint() {
        let pool = AlignedBufferPool::new(BufferPoolConfig {
            super_region_bytes: 16 * 1024 * 1024, // 8 base pages
            super_region_count: 1,
            num_cores: 2,
            quotas: Some(ChannelQuotas {
                client_hop1_pages: 4,
                chain_hop2_pages: 1,
                tail_hop3_pages: 1,
                read_staging_pages: 1,
                admin_bg_pages: 1,
            }),
        })
        .expect("create test pool");

        let mut bufs = Vec::new();
        // Exhaust one full 2 MiB page of each sub-class + 1 whole 2 MiB page (4 pages total).
        for _ in 0..128 {
            bufs.push(
                pool.alloc(HopChannel::ClientHop1, BufClass::Size16K)
                    .unwrap(),
            );
        }
        for _ in 0..32 {
            bufs.push(
                pool.alloc(HopChannel::ClientHop1, BufClass::Size64K)
                    .unwrap(),
            );
        }
        for _ in 0..8 {
            bufs.push(
                pool.alloc(HopChannel::ClientHop1, BufClass::Size256K)
                    .unwrap(),
            );
        }
        bufs.push(
            pool.alloc(HopChannel::ClientHop1, BufClass::Size2M)
                .unwrap(),
        );

        assert_eq!(pool.channel_pages_in_use(HopChannel::ClientHop1), 4);
        assert!(matches!(
            pool.alloc(HopChannel::ClientHop1, BufClass::Size16K),
            Err(ZulufsError::BufferPoolExhausted {
                channel: "client_hop1"
            })
        ));

        // Verify alignment (>= 4096 and >= class size), region bounds, and strict non-overlap.
        let mut ranges: Vec<(usize, usize)> = Vec::with_capacity(bufs.len());
        for (i, buf) in bufs.iter_mut().enumerate() {
            let addr = buf.as_ptr() as usize;
            assert_eq!(addr % MIN_IO_ALIGN_BYTES, 0);
            assert_eq!(addr % buf.buf_class().bytes(), 0);
            assert_eq!(buf.super_region_id(), 0);
            assert!((buf.region_offset() as usize) + buf.capacity() <= pool.super_region_bytes());
            // Write distinct tag to verify non-aliasing across all buffers.
            let last = buf.len() - 1;
            buf[0] = (i & 0xFF) as u8;
            buf[last] = ((i >> 4) & 0xFF) as u8;
            ranges.push((addr, addr + buf.capacity()));
        }

        // Confirm tags were not overwritten by any other allocation.
        for (i, buf) in bufs.iter().enumerate() {
            assert_eq!(buf[0], (i & 0xFF) as u8);
            assert_eq!(buf[buf.len() - 1], ((i >> 4) & 0xFF) as u8);
        }

        ranges.sort_unstable_by_key(|r| r.0);
        for pair in ranges.windows(2) {
            assert!(
                pair[0].1 <= pair[1].0,
                "overlapping buffer ranges detected: {:?} vs {:?}",
                pair[0],
                pair[1]
            );
        }

        drop(bufs);
        assert_eq!(pool.channel_pages_in_use(HopChannel::ClientHop1), 0);
        assert_eq!(pool.stats().active_buffers, 0);
    }

    #[test]
    fn four_x_client_hop1_and_read_staging_overload_never_starves_chain_hop2_or_tail_hop3() {
        let quotas = ChannelQuotas {
            client_hop1_pages: 4,
            chain_hop2_pages: 3,
            tail_hop3_pages: 3,
            read_staging_pages: 2,
            admin_bg_pages: 1,
        };
        let pool = AlignedBufferPool::new(BufferPoolConfig {
            super_region_bytes: 26 * 1024 * 1024, // 13 base pages
            super_region_count: 1,
            num_cores: 4,
            quotas: Some(quotas),
        })
        .expect("create isolated pool");

        let barrier = Arc::new(Barrier::new(6));
        let mut handles = Vec::new();

        // Drive 4x overload on ClientHop1 and ReadStaging (incl. 16K attempts for ReadStaging).
        for (channel, limit, try_small) in [
            (HopChannel::ClientHop1, quotas.client_hop1_pages, false),
            (HopChannel::ReadStaging, quotas.read_staging_pages, true),
        ] {
            for _ in 0..2 {
                let p = pool.clone();
                let b = Arc::clone(&barrier);
                handles.push(std::thread::spawn(move || {
                    b.wait();
                    let mut held = Vec::new();
                    let mut exhausted = 0usize;
                    let extra = if try_small { 16 } else { 0 };
                    for i in 0..(limit * 2 + extra) {
                        let cls = if i < limit * 2 {
                            BufClass::Size2M
                        } else {
                            BufClass::Size16K
                        };
                        match p.alloc(channel, cls) {
                            Ok(buf) => held.push(buf),
                            Err(ZulufsError::BufferPoolExhausted { channel: c })
                                if c == channel.as_str() =>
                            {
                                exhausted += 1
                            }
                            Err(other) => panic!("unexpected {channel:?} error: {other:?}"),
                        }
                    }
                    std::thread::sleep(std::time::Duration::from_millis(20));
                    (held.len(), exhausted)
                }));
            }
        }

        // ChainHop2 and TailHop3 MUST succeed 100% up to their dedicated reserves.
        let reserved_handles: Vec<_> = [
            (HopChannel::ChainHop2, quotas.chain_hop2_pages),
            (HopChannel::TailHop3, quotas.tail_hop3_pages),
        ]
        .into_iter()
        .map(|(channel, limit)| {
            let p = pool.clone();
            let b = Arc::clone(&barrier);
            std::thread::spawn(move || {
                b.wait();
                for _round in 0..20 {
                    let round_bufs: Vec<_> = (0..limit)
                        .map(|_| {
                            p.alloc(channel, BufClass::Size2M)
                                .unwrap_or_else(|e| panic!("{channel:?} starved: {e:?}"))
                        })
                        .collect();
                    drop(round_bufs);
                }
            })
        })
        .collect();

        for h in reserved_handles {
            h.join().expect("reserved channel join");
        }

        let results: Vec<_> = handles
            .into_iter()
            .map(|h| h.join().expect("overload worker join"))
            .collect();
        assert_eq!(results[0].0 + results[1].0, quotas.client_hop1_pages);
        assert!(results[0].1 + results[1].1 > 0);
        assert_eq!(results[2].0 + results[3].0, quotas.read_staging_pages);
        assert!(results[2].1 + results[3].1 > 0);

        for ch in HopChannel::ALL {
            assert_eq!(pool.channel_pages_in_use(ch), 0);
        }
        assert_eq!(pool.stats().active_buffers, 0);
    }

    #[test]
    fn cross_thread_drop_and_dma_pin_lifetime_recycling() {
        let pool = AlignedBufferPool::new(BufferPoolConfig {
            super_region_bytes: 12 * 1024 * 1024, // 6 base pages
            super_region_count: 1,
            num_cores: 4,
            quotas: Some(ChannelQuotas {
                client_hop1_pages: 1,
                chain_hop2_pages: 2,
                tail_hop3_pages: 1,
                read_staging_pages: 1,
                admin_bg_pages: 1,
            }),
        })
        .expect("create pool");

        let mut buf = pool
            .alloc(HopChannel::ClientHop1, BufClass::Size2M)
            .unwrap();
        buf[..8].copy_from_slice(b"ZULU_DMA");
        let slice = buf.freeze();
        assert_eq!(slice.dma_pins(), 1);
        assert_eq!(&slice[..8], b"ZULU_DMA");

        // Channel quota (1 page) is now full.
        assert!(
            pool.alloc(HopChannel::ClientHop1, BufClass::Size2M)
                .is_err()
        );

        // Clone and take an explicit DMA pin guard on another thread.
        let cloned = slice.clone();
        let guard = slice.pin_dma();
        assert_eq!(slice.dma_pins(), 3);
        assert_eq!(guard.dma_pins(), 3);

        // Drop original handle; slot MUST stay pinned while `cloned` and `guard` live.
        drop(slice);
        assert_eq!(cloned.dma_pins(), 2);
        assert_eq!(pool.channel_pages_in_use(HopChannel::ClientHop1), 1);
        assert!(
            pool.alloc(HopChannel::ClientHop1, BufClass::Size2M)
                .is_err()
        );

        // Drop `cloned` and `guard` on separate worker threads to trigger cross-core returns.
        let t1 = std::thread::spawn(move || {
            assert_eq!(&cloned[..8], b"ZULU_DMA");
            drop(cloned);
        });
        t1.join().unwrap();
        assert_eq!(guard.dma_pins(), 1);
        assert_eq!(pool.channel_pages_in_use(HopChannel::ClientHop1), 1);

        let t2 = std::thread::spawn(move || {
            drop(guard);
        });
        t2.join().unwrap();

        // Final pin dropped -> base page and channel quota cleanly recycled!
        assert_eq!(pool.channel_pages_in_use(HopChannel::ClientHop1), 0);
        assert_eq!(pool.stats().active_buffers, 0);

        // Re-allocate across multiple threads and drop remotely to guarantee cross-core return path.
        for _ in 0..8 {
            let b = pool.alloc(HopChannel::ChainHop2, BufClass::Size2M).unwrap();
            std::thread::spawn(move || drop(b)).join().unwrap();
        }
        assert_eq!(pool.channel_pages_in_use(HopChannel::ChainHop2), 0);
    }

    #[test]
    fn read_staging_sub_slicing_packs_128_slots_per_page_and_never_touches_write_channels() {
        let quotas = ChannelQuotas {
            client_hop1_pages: 2,
            chain_hop2_pages: 2,
            tail_hop3_pages: 2,
            read_staging_pages: 1,
            admin_bg_pages: 1,
        };
        let pool = AlignedBufferPool::new(BufferPoolConfig {
            super_region_bytes: 16 * 1024 * 1024, // 8 base pages
            super_region_count: 1,
            num_cores: 2,
            quotas: Some(quotas),
        })
        .expect("create pool");

        // Allocate 128 x 16 KiB ReadStaging slots: MUST fit in exactly 1 base page!
        let mut small_reads = Vec::with_capacity(128);
        for _ in 0..128 {
            small_reads.push(pool.alloc_for_len(HopChannel::ReadStaging, 4096).unwrap());
        }
        assert_eq!(pool.channel_pages_in_use(HopChannel::ReadStaging), 1);
        assert_eq!(pool.stats().active_buffers, 128);

        // 129th ReadStaging allocation MUST fail (hard cap = 1 page) instead of stealing write pages.
        assert!(matches!(
            pool.alloc(HopChannel::ReadStaging, BufClass::Size16K),
            Err(ZulufsError::BufferPoolExhausted {
                channel: "read_staging"
            })
        ));

        // All write channels (ClientHop1, ChainHop2, TailHop3) still get 100% of their quotas!
        let mut writes = Vec::new();
        for _ in 0..2 {
            writes.push(
                pool.alloc(HopChannel::ClientHop1, BufClass::Size2M)
                    .unwrap(),
            );
            writes.push(pool.alloc(HopChannel::ChainHop2, BufClass::Size2M).unwrap());
            writes.push(pool.alloc(HopChannel::TailHop3, BufClass::Size2M).unwrap());
        }
        assert_eq!(pool.channel_pages_in_use(HopChannel::ClientHop1), 2);
        assert_eq!(pool.channel_pages_in_use(HopChannel::ChainHop2), 2);
        assert_eq!(pool.channel_pages_in_use(HopChannel::TailHop3), 2);

        // Drop half of small_reads and re-allocate: reuses the SAME 1 base page!
        small_reads.truncate(64);
        assert_eq!(pool.channel_pages_in_use(HopChannel::ReadStaging), 1);
        for _ in 0..64 {
            small_reads.push(
                pool.alloc(HopChannel::ReadStaging, BufClass::Size16K)
                    .unwrap(),
            );
        }
        assert_eq!(pool.channel_pages_in_use(HopChannel::ReadStaging), 1);

        drop(small_reads);
        drop(writes);
        for ch in HopChannel::ALL {
            assert_eq!(pool.channel_pages_in_use(ch), 0);
        }
        assert_eq!(pool.stats().active_buffers, 0);
    }

    #[test]
    fn multithreaded_sub_slicing_and_cross_core_return_stress() {
        let pool = AlignedBufferPool::new(BufferPoolConfig {
            super_region_bytes: 32 * 1024 * 1024, // 16 base pages
            super_region_count: 1,
            num_cores: 4,
            quotas: Some(ChannelQuotas {
                client_hop1_pages: 4,
                chain_hop2_pages: 4,
                tail_hop3_pages: 4,
                read_staging_pages: 2,
                admin_bg_pages: 2,
            }),
        })
        .expect("create stress pool");

        let (tx, rx) = std::sync::mpsc::channel::<FixedBufSlice>();
        let consumer = std::thread::spawn(move || {
            let mut count = 0usize;
            for slice in rx {
                assert!(!slice.is_empty());
                assert_eq!(slice.as_ptr() as usize % MIN_IO_ALIGN_BYTES, 0);
                count += 1;
            }
            count
        });

        let mut producers = Vec::new();
        for tid in 0..4usize {
            let p = pool.clone();
            let tx_c = tx.clone();
            producers.push(std::thread::spawn(move || {
                let classes = BufClass::ALL;
                let channels = [
                    HopChannel::ClientHop1,
                    HopChannel::ChainHop2,
                    HopChannel::TailHop3,
                    HopChannel::ReadStaging,
                ];
                let mut sent = 0usize;
                for iter in 0..60usize {
                    let cls = classes[(tid + iter) % classes.len()];
                    let ch = channels[(tid + iter / 2) % channels.len()];
                    if let Ok(mut b) = p.alloc(ch, cls) {
                        b[0] = (iter & 0xFF) as u8;
                        let s = b.freeze();
                        let _dup = s.clone();
                        tx_c.send(s).unwrap();
                        sent += 1;
                    } else {
                        std::thread::yield_now();
                    }
                }
                sent
            }));
        }
        drop(tx);

        let mut total_sent = 0usize;
        for h in producers {
            total_sent += h.join().unwrap();
        }
        let total_received = consumer.join().unwrap();
        assert_eq!(total_sent, total_received);
        assert!(total_sent > 0);

        for ch in HopChannel::ALL {
            assert_eq!(pool.channel_pages_in_use(ch), 0);
        }
        assert_eq!(pool.stats().active_buffers, 0);
    }

    #[test]
    fn config_validation_rejects_invalid_layouts() {
        assert!(matches!(
            AlignedBufferPool::new(BufferPoolConfig {
                super_region_bytes: 4096, // not multiple of 2 MiB
                ..BufferPoolConfig::default()
            }),
            Err(ZulufsError::InvalidArgument(_))
        ));
        assert!(matches!(
            AlignedBufferPool::new(BufferPoolConfig {
                super_region_bytes: 10 * 1024 * 1024, // 5 pages
                super_region_count: 1,
                num_cores: 1,
                quotas: Some(ChannelQuotas {
                    client_hop1_pages: 4,
                    chain_hop2_pages: 2,
                    tail_hop3_pages: 1,
                    read_staging_pages: 1,
                    admin_bg_pages: 0, // sum 8 > 5
                }),
            }),
            Err(ZulufsError::InvalidArgument(_))
        ));
    }

    #[test]
    fn try_into_mut_and_filtered_existing_slab_alloc_work_zero_copy() {
        let pool = AlignedBufferPool::new(BufferPoolConfig {
            super_region_bytes: 8 * 1024 * 1024, // 4 pages
            super_region_count: 1,
            num_cores: 4,
            quotas: Some(ChannelQuotas {
                client_hop1_pages: 4,
                chain_hop2_pages: 0,
                tail_hop3_pages: 0,
                read_staging_pages: 0,
                admin_bg_pages: 0,
            }),
        })
        .expect("pool");

        let mut b1 = pool
            .alloc(HopChannel::ClientHop1, BufClass::Size64K)
            .unwrap();
        let p1 = (
            b1.super_region_id(),
            b1.region_offset() / BASE_PAGE_BYTES as u32,
        );
        b1[..128].fill(0xAA);
        let s1 = b1.freeze_len(128).unwrap();
        assert_eq!(s1.len(), 128);

        // Pinned clone blocks `try_into_mut`.
        let pin = s1.pin_dma();
        let s1 = s1
            .try_into_mut()
            .expect_err("pinned slice cannot become mut");
        drop(pin);

        // Unpinned (`dma_pins == 1`) reclaims full capacity without touching pool quota.
        let mut reclaimed = s1.try_into_mut().expect("unpinned slice becomes mut");
        assert_eq!(reclaimed.len(), BufClass::Size64K.bytes());
        assert_eq!(
            (
                reclaimed.super_region_id(),
                reclaimed.region_offset() / BASE_PAGE_BYTES as u32,
            ),
            p1
        );
        reclaimed[..256].fill(0xBB);
        let s1_re = reclaimed.freeze_len(256).unwrap();

        // Filtered existing-slab allocation ignores non-matching pages and packs into `p1`.
        let none = pool.try_alloc_from_existing_slabs(
            HopChannel::ClientHop1,
            BufClass::Size64K,
            |sr, pg| (sr, pg) != p1,
        );
        assert!(none.is_none());

        let b2 = pool
            .try_alloc_from_existing_slabs(HopChannel::ClientHop1, BufClass::Size64K, |sr, pg| {
                (sr, pg) == p1
            })
            .expect("must pack into existing matching slab");
        assert_eq!(
            (
                b2.super_region_id(),
                b2.region_offset() / BASE_PAGE_BYTES as u32
            ),
            p1
        );
        assert_eq!(s1_re.base_page_live_slots(), 2);
        assert_eq!(pool.channel_pages_in_use(HopChannel::ClientHop1), 1);

        // `Size2M` returns `None` from `try_alloc_from_existing_slabs`.
        assert!(
            pool.try_alloc_from_existing_slabs(HopChannel::ClientHop1, BufClass::Size2M, |_, _| {
                true
            })
            .is_none()
        );

        drop(b2);
        assert_eq!(s1_re.base_page_live_slots(), 1);
        drop(s1_re);
        assert_eq!(pool.channel_pages_in_use(HopChannel::ClientHop1), 0);
        assert_eq!(pool.stats().active_buffers, 0);
    }

    #[test]
    fn partitioned_pool_keeps_1x_memlock_disjoint_iovecs_and_strict_isolation() {
        // Case 1: Fewer configured Super-Regions (1 × 32 MiB) than workers (4).
        let pool = AlignedBufferPool::new_partitioned(
            BufferPoolConfig {
                super_region_bytes: 32 * 1024 * 1024,
                super_region_count: 1,
                num_cores: 4,
                quotas: None,
            },
            4,
        )
        .expect("create 4-way partitioned 32 MiB pool");

        assert_eq!(pool.partition_count(), 4);
        assert_eq!(pool.total_bytes(), 32 * 1024 * 1024);

        let mut ranges: Vec<(usize, usize)> = Vec::new();
        let mut total_registered_bytes = 0usize;
        for w in 0..4 {
            let p_handle = pool.partition_handle(w).expect("partition handle");
            assert_eq!(p_handle.bound_partition(), Some(w));
            let iovecs = p_handle.registered_iovecs();
            assert_eq!(iovecs.len(), 1);
            assert_eq!(p_handle.registered_bytes(), 8 * 1024 * 1024);
            total_registered_bytes += p_handle.registered_bytes();
            let start = iovecs[0].iov_base as usize;
            let end = start + iovecs[0].iov_len;
            assert_eq!(start % SUPER_REGION_ALIGN_BYTES, 0);
            ranges.push((start, end));

            // Every allocation from worker w's handle MUST land strictly inside worker w's iovec.
            let buf = p_handle
                .alloc(HopChannel::ClientHop1, BufClass::Size2M)
                .expect("alloc 2M in partition");
            assert_eq!(buf.partition_id(), w as u16);
            assert_eq!(buf.partition_buf_index(), 0);
            let ptr = buf.as_ptr() as usize;
            assert!(ptr >= start && ptr + buf.capacity() <= end);
            let slice = buf.freeze();
            assert_eq!(slice.partition_id(), w as u16);
            assert_eq!(slice.partition_buf_index(), 0);
        }
        assert_eq!(
            total_registered_bytes,
            pool.total_bytes(),
            "sum of worker io_uring iovecs must stay exact 1x total pool size"
        );
        ranges.sort_unstable();
        for pair in ranges.windows(2) {
            assert!(
                pair[0].1 <= pair[1].0,
                "partition iovecs must be pairwise disjoint: {pair:?}"
            );
        }

        // Exhausting partition 0 must return BufferPoolExhausted cleanly without stealing or spinning!
        let p0 = pool.partition_handle(0).unwrap();
        let p1 = pool.partition_handle(1).unwrap();
        let mut held = Vec::new();
        for _ in 0..16 {
            match p0.alloc(HopChannel::ClientHop1, BufClass::Size2M) {
                Ok(b) => {
                    assert_eq!(b.partition_id(), 0);
                    held.push(b);
                }
                Err(ZulufsError::BufferPoolExhausted { .. }) => break,
                Err(other) => panic!("unexpected error: {other:?}"),
            }
        }
        assert!(!held.is_empty());
        assert!(matches!(
            p0.alloc(HopChannel::ClientHop1, BufClass::Size2M),
            Err(ZulufsError::BufferPoolExhausted { .. })
        ));
        // Partition 1 remains unaffected and allocatable while partition 0 is full.
        let b1 = p1
            .alloc(HopChannel::ChainHop2, BufClass::Size2M)
            .expect("partition 1 unaffected");
        assert_eq!(b1.partition_id(), 1);
        drop(b1);
        drop(held);
        assert_eq!(pool.stats().active_buffers, 0);

        // Case 2: Multiple Super-Regions (6 × 10 MiB = 60 MiB) across 4 workers -> exact 1x total.
        let multi = AlignedBufferPool::new_partitioned(
            BufferPoolConfig {
                super_region_bytes: 10 * 1024 * 1024,
                super_region_count: 6,
                num_cores: 4,
                quotas: None,
            },
            4,
        )
        .expect("create 6-region 4-worker pool");
        assert_eq!(multi.total_bytes(), 60 * 1024 * 1024);
        let mut multi_sum = 0usize;
        let mut multi_iovec_count = 0usize;
        for w in 0..4 {
            let ph = multi.partition_handle(w).unwrap();
            let iovs = ph.registered_iovecs();
            multi_iovec_count += iovs.len();
            multi_sum += ph.registered_bytes();
            let b = ph.alloc(HopChannel::TailHop3, BufClass::Size64K).unwrap();
            assert_eq!(b.partition_id(), w as u16);
            assert!((b.partition_buf_index() as usize) < iovs.len());
        }
        assert_eq!(multi_iovec_count, 6);
        assert_eq!(multi_sum, 60 * 1024 * 1024);

        // Rejects too few pages for worker count.
        assert!(matches!(
            AlignedBufferPool::new_partitioned(
                BufferPoolConfig {
                    super_region_bytes: 4 * 1024 * 1024, // 2 base pages
                    super_region_count: 1,
                    num_cores: 4,
                    quotas: Some(ChannelQuotas {
                        client_hop1_pages: 1,
                        chain_hop2_pages: 0,
                        tail_hop3_pages: 0,
                        read_staging_pages: 1,
                        admin_bg_pages: 0,
                    }),
                },
                4, // 4 partitions > 2 pages
            ),
            Err(ZulufsError::InvalidArgument(_))
        ));

        // Priority-preserving per-partition hop isolation (64 MiB / 2 workers = 16 pages/worker):
        // 1. Saturating ClientHop1 + ReadStaging + AdminBg on partition 0 NEVER starves ChainHop2 or TailHop3.
        // 2. Bursting ChainHop2 up to global quota on an idle partition (hot Mid replica) succeeds and
        //    NEVER starves TailHop3.
        let craq_pool = AlignedBufferPool::new_partitioned(
            BufferPoolConfig {
                super_region_bytes: 64 * 1024 * 1024,
                super_region_count: 1,
                num_cores: 2,
                quotas: None,
            },
            2,
        )
        .expect("create 64 MiB 2-way partitioned pool");
        let cp0 = craq_pool.partition_handle(0).unwrap();

        // Burst 5 concurrent 2 MiB ChainHop2 pages on a single hot Mid partition (global quota = 6).
        let mut hop2_burst = Vec::new();
        for _ in 0..5 {
            hop2_burst.push(
                cp0.alloc(HopChannel::ChainHop2, BufClass::Size2M)
                    .expect("Mid partition must burst ChainHop2 up to global quota"),
            );
        }
        // TailHop3 still has its full reserved headroom on the same partition.
        let mut tail_held = Vec::new();
        for _ in 0..3 {
            tail_held.push(
                cp0.alloc(HopChannel::TailHop3, BufClass::Size2M)
                    .expect("TailHop3 must never be starved by ChainHop2 burst"),
            );
        }
        drop(hop2_burst);
        drop(tail_held);

        // Now saturate ClientHop1, ReadStaging, and AdminBg on partition 0 to their caps.
        let mut ingress_held = Vec::new();
        for ch in [
            HopChannel::ClientHop1,
            HopChannel::ReadStaging,
            HopChannel::AdminBg,
        ] {
            while let Ok(b) = cp0.alloc(ch, BufClass::Size2M) {
                ingress_held.push(b);
            }
        }
        // Both ChainHop2 and TailHop3 STILL have their full per-partition reserves (3 pages each)!
        let mut drain_held = Vec::new();
        for _ in 0..3 {
            drain_held.push(
                cp0.alloc(HopChannel::ChainHop2, BufClass::Size2M)
                    .expect("ChainHop2 reserve protected under ingress saturation"),
            );
            drain_held.push(
                cp0.alloc(HopChannel::TailHop3, BufClass::Size2M)
                    .expect("TailHop3 reserve protected under ingress saturation"),
            );
        }
        drop(drain_held);
        drop(ingress_held);
        for ch in HopChannel::ALL {
            assert_eq!(craq_pool.channel_pages_in_use(ch), 0);
        }
        assert_eq!(craq_pool.stats().active_buffers, 0);
    }

    #[test]
    fn explicit_quotas_preserve_partition_drain_reserves_and_reject_undersized_layouts() {
        // 1. Exact repro: 16 MiB (8 base pages) split across 2 workers (4 pages/worker) with all
        //    5 channels active and ClientHop1 = 4. ClientHop1 MUST be capped so ChainHop2 and
        //    TailHop3 each retain their partition-local reserve page on every worker.
        let tight_pool = AlignedBufferPool::new_partitioned(
            BufferPoolConfig {
                super_region_bytes: 16 * 1024 * 1024,
                super_region_count: 1,
                num_cores: 2,
                quotas: Some(ChannelQuotas {
                    client_hop1_pages: 4,
                    chain_hop2_pages: 1,
                    tail_hop3_pages: 1,
                    read_staging_pages: 1,
                    admin_bg_pages: 1,
                }),
            },
            2,
        )
        .expect("create 16 MiB 2-way partitioned explicit-quota pool");
        let p0 = tight_pool.partition_handle(0).unwrap();
        let p1 = tight_pool.partition_handle(1).unwrap();

        let mut p0_hop1 = Vec::new();
        for _ in 0..2 {
            p0_hop1.push(
                p0.alloc(HopChannel::ClientHop1, BufClass::Size2M)
                    .expect("ClientHop1 fits within partition 0 low-priority budget"),
            );
        }
        assert!(
            matches!(
                p0.alloc(HopChannel::ClientHop1, BufClass::Size2M),
                Err(ZulufsError::BufferPoolExhausted {
                    channel: "client_hop1",
                })
            ),
            "3rd ClientHop1 page on partition 0 must not encroach on drain reserves"
        );
        // Drain reserves remain available on partition 0 even while low-priority cap is saturated.
        let p0_h2 = p0
            .alloc(HopChannel::ChainHop2, BufClass::Size2M)
            .expect("ChainHop2 reserve preserved on partition 0");
        let p0_h3 = p0
            .alloc(HopChannel::TailHop3, BufClass::Size2M)
            .expect("TailHop3 reserve preserved on partition 0");
        drop((p0_h2, p0_h3, p0_hop1));

        // Partition 1 has the same protection independently.
        let p1_h1_a = p1.alloc(HopChannel::ClientHop1, BufClass::Size2M).unwrap();
        let p1_h1_b = p1.alloc(HopChannel::ClientHop1, BufClass::Size2M).unwrap();
        assert!(matches!(
            p1.alloc(HopChannel::ClientHop1, BufClass::Size2M),
            Err(ZulufsError::BufferPoolExhausted {
                channel: "client_hop1",
            })
        ));
        let p1_h2 = p1.alloc(HopChannel::ChainHop2, BufClass::Size2M).unwrap();
        let p1_h3 = p1.alloc(HopChannel::TailHop3, BufClass::Size2M).unwrap();
        drop((p1_h1_a, p1_h1_b, p1_h2, p1_h3));

        // 2. Explicit quotas with part_pages >= active_channels preserve full per-channel isolation
        //    AND allow ChainHop2 bursting without starving TailHop3.
        let roomy = AlignedBufferPool::new_partitioned(
            BufferPoolConfig {
                super_region_bytes: 20 * 1024 * 1024, // 10 pages = 5 pages/worker
                super_region_count: 1,
                num_cores: 2,
                quotas: Some(ChannelQuotas {
                    client_hop1_pages: 4,
                    chain_hop2_pages: 2,
                    tail_hop3_pages: 2,
                    read_staging_pages: 1,
                    admin_bg_pages: 1,
                }),
            },
            2,
        )
        .expect("create 20 MiB 2-way partitioned explicit-quota pool");
        let rp0 = roomy.partition_handle(0).unwrap();
        let mut r_ingress = Vec::new();
        for ch in [
            HopChannel::ClientHop1,
            HopChannel::ReadStaging,
            HopChannel::AdminBg,
        ] {
            while let Ok(b) = rp0.alloc(ch, BufClass::Size2M) {
                r_ingress.push(b);
            }
        }
        let rh2 = rp0
            .alloc(HopChannel::ChainHop2, BufClass::Size2M)
            .expect("ChainHop2 preserved under explicit-quota ingress saturation");
        let rh3 = rp0
            .alloc(HopChannel::TailHop3, BufClass::Size2M)
            .expect("TailHop3 preserved under explicit-quota ingress saturation");
        drop((rh2, rh3, r_ingress));

        let roomy64 = AlignedBufferPool::new_partitioned(
            BufferPoolConfig {
                super_region_bytes: 64 * 1024 * 1024, // 32 pages = 16 pages/worker
                super_region_count: 1,
                num_cores: 2,
                quotas: Some(ChannelQuotas {
                    client_hop1_pages: 12,
                    chain_hop2_pages: 6,
                    tail_hop3_pages: 6,
                    read_staging_pages: 4,
                    admin_bg_pages: 4,
                }),
            },
            2,
        )
        .expect("create 64 MiB 2-way partitioned explicit-quota pool");
        let sp0 = roomy64.partition_handle(0).unwrap();
        let mut burst_h2 = Vec::new();
        for _ in 0..5 {
            burst_h2.push(
                sp0.alloc(HopChannel::ChainHop2, BufClass::Size2M)
                    .expect("ChainHop2 bursts without starving TailHop3"),
            );
        }
        let mut held_h3 = Vec::new();
        for _ in 0..3 {
            held_h3.push(
                sp0.alloc(HopChannel::TailHop3, BufClass::Size2M)
                    .expect("TailHop3 keeps reserved pages during ChainHop2 burst"),
            );
        }
        drop((burst_h2, held_h3));

        // 3. Reject layouts with fewer pages per partition than required to isolate active drain
        //    channels (ClientHop1 + ChainHop2 + TailHop3 needs >= 3 pages/partition).
        assert!(matches!(
            AlignedBufferPool::new_partitioned(
                BufferPoolConfig {
                    super_region_bytes: 8 * 1024 * 1024, // 4 pages = 2 pages/worker
                    super_region_count: 1,
                    num_cores: 2,
                    quotas: Some(ChannelQuotas {
                        client_hop1_pages: 2,
                        chain_hop2_pages: 1,
                        tail_hop3_pages: 1,
                        read_staging_pages: 0,
                        admin_bg_pages: 0,
                    }),
                },
                2,
            ),
            Err(ZulufsError::InvalidArgument(_))
        ));

        // 4. Minimal non-CRAQ layout (4 MiB / 2 workers, ChainHop2=0, TailHop3=0) stays valid.
        let minimal = AlignedBufferPool::new_partitioned(
            BufferPoolConfig {
                super_region_bytes: 4 * 1024 * 1024, // 2 pages = 1 page/worker
                super_region_count: 1,
                num_cores: 2,
                quotas: Some(ChannelQuotas {
                    client_hop1_pages: 1,
                    chain_hop2_pages: 0,
                    tail_hop3_pages: 0,
                    read_staging_pages: 1,
                    admin_bg_pages: 0,
                }),
            },
            2,
        )
        .expect("minimal non-CRAQ layout remains valid");
        let mp0 = minimal.partition_handle(0).unwrap();
        let mb = mp0.alloc(HopChannel::ClientHop1, BufClass::Size2M).unwrap();
        drop(mb);

        for pool in [tight_pool, roomy, roomy64, minimal] {
            for ch in HopChannel::ALL {
                assert_eq!(pool.channel_pages_in_use(ch), 0);
            }
            assert_eq!(pool.stats().active_buffers, 0);
        }
    }
}
