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
    pub const ALL: [BufClass; 4] = [
        Self::Size16K,
        Self::Size64K,
        Self::Size256K,
        Self::Size2M,
    ];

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

    /// Sum of all hard channel quotas in `2 MiB` base pages.
    #[inline]
    pub const fn total_pages(self) -> usize {
        self.client_hop1_pages
            + self.chain_hop2_pages
            + self.tail_hop3_pages
            + self.read_staging_pages
            + self.admin_bg_pages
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
        debug_assert!(len >= BASE_PAGE_BYTES && len % BASE_PAGE_BYTES == 0);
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

    /// Lock-free 128-bit bitmask for `BufClass::Size16K` (128 slots).
    mask_16k: [AtomicU64; 2],
    /// Lock-free 32-bit bitmask for `BufClass::Size64K` (32 slots).
    mask_64k: AtomicU32,
    /// Lock-free 8-bit bitmask for `BufClass::Size256K` (8 slots).
    mask_256k: AtomicU8,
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
        region_offset: u32,
        base_ptr: NonNull<u8>,
        home_core: u16,
    ) -> Self {
        Self {
            super_region_id,
            region_offset,
            base_ptr,
            home_core,
            next_free: AtomicU32::new(NONE_PAGE_IDX),
            generation: AtomicU32::new(1),
            live_slots: AtomicU32::new(PAGE_RETIRED_BIT),
            owner_channel: AtomicU8::new(0),
            owner_core: AtomicU16::new(home_core),
            buf_class: AtomicU8::new(BufClass::Size2M as u8),
            mask_16k: [AtomicU64::new(0), AtomicU64::new(0)],
            mask_64k: AtomicU32::new(0),
            mask_256k: AtomicU8::new(0),
        }
    }

    fn init_for_allocation(
        &self,
        channel: HopChannel,
        owner_core: u16,
        class: BufClass,
    ) -> u32 {
        // Reset all masks and claim slot 0 for sub-sliced classes before publishing `live_slots = 1`.
        match class {
            BufClass::Size16K => {
                self.mask_16k[0].store(1, Ordering::Relaxed);
                self.mask_16k[1].store(0, Ordering::Relaxed);
            }
            BufClass::Size64K => {
                self.mask_64k.store(1, Ordering::Relaxed);
            }
            BufClass::Size256K => {
                self.mask_256k.store(1, Ordering::Relaxed);
            }
            BufClass::Size2M => {}
        }
        self.owner_channel.store(channel as u8, Ordering::Relaxed);
        self.owner_core.store(owner_core, Ordering::Relaxed);
        self.buf_class.store(class as u8, Ordering::Relaxed);
        let new_gen = self.generation.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
        // Release publishes owner metadata, class, generation, and initial bitmask to any thread that
        // subsequently acquires `live_slots`.
        self.live_slots.store(1, Ordering::Release);
        new_gen
    }

    fn try_alloc_bit(&self, class: BufClass) -> Option<u8> {
        match class {
            BufClass::Size16K => {
                for (word_idx, word) in self.mask_16k.iter().enumerate() {
                    let mut cur = word.load(Ordering::Acquire);
                    while cur != u64::MAX {
                        let bit = (!cur).trailing_zeros();
                        let next = cur | (1u64 << bit);
                        match word.compare_exchange_weak(
                            cur,
                            next,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        ) {
                            Ok(_) => return Some((word_idx * 64 + bit as usize) as u8),
                            Err(actual) => cur = actual,
                        }
                    }
                }
                None
            }
            BufClass::Size64K => {
                let mut cur = self.mask_64k.load(Ordering::Acquire);
                while cur != u32::MAX {
                    let bit = (!cur).trailing_zeros();
                    let next = cur | (1u32 << bit);
                    match self.mask_64k.compare_exchange_weak(
                        cur,
                        next,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => return Some(bit as u8),
                        Err(actual) => cur = actual,
                    }
                }
                None
            }
            BufClass::Size256K => {
                let mut cur = self.mask_256k.load(Ordering::Acquire);
                while cur != u8::MAX {
                    let bit = (!cur).trailing_zeros();
                    let next = cur | (1u8 << bit);
                    match self.mask_256k.compare_exchange_weak(
                        cur,
                        next,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => return Some(bit as u8),
                        Err(actual) => cur = actual,
                    }
                }
                None
            }
            BufClass::Size2M => None,
        }
    }

    fn clear_bit(&self, class: BufClass, sub_idx: u8) {
        match class {
            BufClass::Size16K => {
                let idx = sub_idx as usize;
                debug_assert!(idx < 128);
                let word_idx = idx / 64;
                let bit = idx % 64;
                let prev = self.mask_16k[word_idx].fetch_and(!(1u64 << bit), Ordering::Release);
                debug_assert_ne!(prev & (1u64 << bit), 0, "double free of 16K sub-slot");
            }
            BufClass::Size64K => {
                debug_assert!(sub_idx < 32);
                let prev = self
                    .mask_64k
                    .fetch_and(!(1u32 << sub_idx), Ordering::Release);
                debug_assert_ne!(prev & (1u32 << sub_idx), 0, "double free of 64K sub-slot");
            }
            BufClass::Size256K => {
                debug_assert!(sub_idx < 8);
                let prev = self
                    .mask_256k
                    .fetch_and(!(1u8 << sub_idx), Ordering::Release);
                debug_assert_ne!(prev & (1u8 << sub_idx), 0, "double free of 256K sub-slot");
            }
            BufClass::Size2M => {}
        }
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
            if slot.load(Ordering::Relaxed) == entry {
                return;
            }
        }
        for slot in slots {
            if slot
                .compare_exchange(
                    NONE_SLAB_ENTRY,
                    entry,
                    Ordering::Release,
                    Ordering::Relaxed,
                )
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

struct BufferPoolInner {
    pool_id: u64,
    super_region_bytes: usize,
    regions: Box<[SuperRegion]>,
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

    fn try_reserve_channel_page(&self, channel: HopChannel) -> Result<()> {
        let limit = self.quotas.quota_for(channel);
        if limit == 0 {
            return Err(ZulufsError::BufferPoolExhausted {
                channel: channel.as_str(),
            });
        }
        let counter = &self.channel_pages_in_use[channel.index()];
        counter
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                if cur < limit { Some(cur + 1) } else { None }
            })
            .map(|_| ())
            .map_err(|_| ZulufsError::BufferPoolExhausted {
                channel: channel.as_str(),
            })
    }

    fn release_channel_page(&self, channel: HopChannel) {
        let prev = self.channel_pages_in_use[channel.index()].fetch_sub(1, Ordering::Release);
        debug_assert!(prev > 0, "channel page quota underflow");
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
        let slots = &self.cores[core_idx].active_slabs[channel.index()][sub_class_idx];
        for slot in slots {
            let entry = slot.load(Ordering::Acquire);
            if entry == NONE_SLAB_ENTRY {
                continue;
            }
            let (entry_gen, page_idx) = CoreShard::unpack_slab(entry);
            let page = &self.pages[page_idx as usize];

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

            // Page is currently full: release speculative pin and clear full entry from cache.
            self.release_live_pin(page_idx);
            let _ = slot.compare_exchange(
                entry,
                NONE_SLAB_ENTRY,
                Ordering::AcqRel,
                Ordering::Relaxed,
            );
        }
        None
    }

    fn alloc_slot(self: &Arc<Self>, channel: HopChannel, class: BufClass) -> Result<SlotLease> {
        let core_idx = self.current_core_idx();

        let (page_idx, sub_idx, generation) = if let Some(sub_class_idx) = class.sub_class_index() {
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
                            if let Some(found) =
                                self.try_alloc_from_core_slabs(peer, channel, class, sub_class_idx)
                            {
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

        // Push physical page back BEFORE decrementing channel quota so any subsequent thread
        // that acquires a quota slot is guaranteed to find a free physical page.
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

        self.release_channel_page(channel);
    }

    fn free_slot(&self, lease: &SlotLease) {
        self.active_buffers.fetch_sub(1, Ordering::Relaxed);
        let page = &self.pages[lease.page_idx as usize];

        if let Some(sub_class_idx) = lease.buf_class.sub_class_index() {
            page.clear_bit(lease.buf_class, lease.sub_idx);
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
}

impl AlignedBufferPool {
    /// Creates a new [`AlignedBufferPool`] allocating `config.super_region_count` Super-Regions.
    pub fn new(config: BufferPoolConfig) -> Result<Self> {
        if config.super_region_bytes == 0
            || config.super_region_bytes % BASE_PAGE_BYTES != 0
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

        let pages_per_region = config.super_region_bytes / BASE_PAGE_BYTES;
        let total_pages = pages_per_region
            .checked_mul(config.super_region_count)
            .ok_or_else(|| ZulufsError::InvalidArgument("total base pages overflow".into()))?;
        if total_pages >= NONE_PAGE_IDX as usize {
            return Err(ZulufsError::InvalidArgument(
                "total base pages exceed u32::MAX - 1".into(),
            ));
        }

        let quotas = match config.quotas {
            Some(q) => {
                if q.total_pages() > total_pages {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "sum of channel quotas ({}) exceeds total base pages ({total_pages})",
                        q.total_pages()
                    )));
                }
                q
            }
            None => ChannelQuotas::default_for_pages(total_pages)?,
        };

        let mut regions = Vec::with_capacity(config.super_region_count);
        for _ in 0..config.super_region_count {
            regions.push(SuperRegion::allocate(config.super_region_bytes)?);
        }

        let mut pages = Vec::with_capacity(total_pages);
        let mut cores = Vec::with_capacity(config.num_cores);
        for _ in 0..config.num_cores {
            cores.push(CoreShard::new());
        }

        let mut page_idx = 0usize;
        for (region_idx, region) in regions.iter().enumerate() {
            for local_page in 0..pages_per_region {
                let region_offset = (local_page * BASE_PAGE_BYTES) as u32;
                // SAFETY: `local_page * BASE_PAGE_BYTES < region.len`, so `base_ptr.add(...)`
                // stays strictly within the mapped `SuperRegion`.
                let base_ptr = unsafe {
                    NonNull::new_unchecked(region.base_ptr.as_ptr().add(region_offset as usize))
                };
                let home_core = (page_idx % config.num_cores) as u16;
                pages.push(PageMeta::new(
                    region_idx as u16,
                    region_offset,
                    base_ptr,
                    home_core,
                ));
                page_idx += 1;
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
            pages,
            cores,
            quotas,
            channel_pages_in_use,
            active_buffers: AtomicUsize::new(0),
            cross_core_returns: AtomicU64::new(0),
        };

        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// Unique identifier for this pool instance (used to validate `io_uring` fixed-buffer matches).
    #[inline]
    pub fn pool_id(&self) -> u64 {
        self.inner.pool_id
    }

    /// Allocates an aligned mutable buffer of `class` charged to `channel`'s isolated quota.
    pub fn alloc(&self, channel: HopChannel, class: BufClass) -> Result<FixedBufMut> {
        let lease = self.inner.alloc_slot(channel, class)?;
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

    /// Returns one `libc::iovec` per `SuperRegion` (`buf_index == super_region_id`) suitable
    /// for Linux `io_uring_register_buffers` and RDMA `ibv_reg_mr` registration.
    pub fn super_region_iovecs(&self) -> Vec<libc::iovec> {
        self.inner.regions.iter().map(SuperRegion::as_iovec).collect()
    }

    /// Returns the `(base_ptr, byte_len)` of a registered Super-Region by ID.
    pub fn super_region_range(&self, super_region_id: u16) -> Option<(NonNull<u8>, usize)> {
        self.inner
            .regions
            .get(super_region_id as usize)
            .map(|r| (r.base_ptr, r.len))
    }

    /// Number of allocated Super-Regions (`== super_region_iovecs().len()`).
    #[inline]
    pub fn super_region_count(&self) -> usize {
        self.inner.regions.len()
    }

    /// Byte size of each Super-Region.
    #[inline]
    pub fn super_region_bytes(&self) -> usize {
        self.inner.super_region_bytes
    }

    /// Total number of `2 MiB` base pages across all Super-Regions.
    #[inline]
    pub fn total_base_pages(&self) -> usize {
        self.inner.pages.len()
    }

    /// Number of per-core lock-free shards configured for this pool.
    #[inline]
    pub fn num_cores(&self) -> usize {
        self.inner.cores.len()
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

    /// Hard `2 MiB` base-page quota for `channel`.
    #[inline]
    pub fn channel_quota_pages(&self, channel: HopChannel) -> usize {
        self.inner.quotas.quota_for(channel)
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

// SAFETY: `FixedBufMut` has exclusive mutable ownership of a disjoint aligned buffer slot backed
// by `Arc<BufferPoolInner>`.
unsafe impl Send for FixedBufMut {}
// SAFETY: `&FixedBufMut` only permits shared read access (`Deref<Target = [u8]>`).
unsafe impl Sync for FixedBufMut {}

impl FixedBufMut {
    /// Owning pool ID (matches [`AlignedBufferPool::pool_id`]).
    #[inline]
    pub fn pool_id(&self) -> u64 {
        self.lease.pool.pool_id
    }

    /// Super-Region index (`buf_index` for Linux `io_uring` `FixedBuffers`).
    #[inline]
    pub fn super_region_id(&self) -> u16 {
        self.lease.super_region_id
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

    /// Active logical byte length (`<= capacity`).
    #[inline]
    pub fn len(&self) -> usize {
        self.len as usize
    }

    /// Returns `true` if `len() == 0`.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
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

    /// Non-null aligned pointer to the start of this buffer.
    #[inline]
    pub fn ptr(&self) -> NonNull<u8> {
        self.lease.ptr
    }

    /// Immutable raw pointer to the start of this buffer.
    #[inline]
    pub fn as_ptr(&self) -> *const u8 {
        self.lease.ptr.as_ptr()
    }

    /// Mutable raw pointer to the start of this buffer.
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
            dma_pins: AtomicU32::new(1),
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
    dma_pins: AtomicU32,
}

// SAFETY: `FixedBufShared` only allows immutable shared access to its disjoint aligned memory
// slot; `dma_pins` is atomic and `SlotLease` drops only after the final `Arc` reference drops.
unsafe impl Send for FixedBufShared {}
// SAFETY: Shared immutable memory + atomic `dma_pins` counter.
unsafe impl Sync for FixedBufShared {}

/// Explicit DMA pin lease guard keeping a [`FixedBufSlice`]'s underlying physical slot pinned
/// in its registered `SuperRegion` until outbound DMA / disk I/O completes.
pub struct FixedBufDmaGuard {
    shared: Arc<FixedBufShared>,
}

impl FixedBufDmaGuard {
    /// Current total active DMA pin count on the underlying buffer.
    #[inline]
    pub fn dma_pins(&self) -> u32 {
        self.shared.dma_pins.load(Ordering::Acquire)
    }

    /// Super-Region index (`buf_index` for `io_uring` `FixedBuffers`).
    #[inline]
    pub fn super_region_id(&self) -> u16 {
        self.shared.lease.super_region_id
    }

    /// Byte offset inside the Super-Region.
    #[inline]
    pub fn region_offset(&self) -> u32 {
        self.shared.lease.region_offset
    }

    /// Immutable raw pointer to the pinned memory.
    #[inline]
    pub fn as_ptr(&self) -> *const u8 {
        self.shared.lease.ptr.as_ptr()
    }
}

impl Drop for FixedBufDmaGuard {
    fn drop(&mut self) {
        let prev = self.shared.dma_pins.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(prev > 0, "FixedBufDmaGuard dma_pins underflow");
    }
}

/// Immutable, cheaply cloneable, DMA-pinned zero-copy slice into an [`AlignedBufferPool`]
/// `SuperRegion`.
///
/// Cloning increments the atomic `dma_pins` refcount lease guard; the underlying buffer slot is
/// returned to its originating core and [`HopChannel`] quota only when the final `FixedBufSlice`
/// and all [`FixedBufDmaGuard`]s drop.
pub struct FixedBufSlice {
    shared: Arc<FixedBufShared>,
}

impl FixedBufSlice {
    /// Owning pool ID (matches [`AlignedBufferPool::pool_id`]).
    #[inline]
    pub fn pool_id(&self) -> u64 {
        self.shared.lease.pool.pool_id
    }

    /// Super-Region index (`buf_index` for Linux `io_uring` `FixedBuffers`).
    #[inline]
    pub fn super_region_id(&self) -> u16 {
        self.shared.lease.super_region_id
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

    /// Active logical byte length (`<= capacity`).
    #[inline]
    pub fn len(&self) -> usize {
        self.shared.len as usize
    }

    /// Returns `true` if `len() == 0`.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.shared.len == 0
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

    /// Non-null aligned pointer to the start of this buffer.
    #[inline]
    pub fn ptr(&self) -> NonNull<u8> {
        self.shared.lease.ptr
    }

    /// Immutable raw pointer to the start of this buffer.
    #[inline]
    pub fn as_ptr(&self) -> *const u8 {
        self.shared.lease.ptr.as_ptr()
    }

    /// Current atomic `dma_pins` refcount (`>= 1`).
    #[inline]
    pub fn dma_pins(&self) -> u32 {
        self.shared.dma_pins.load(Ordering::Acquire)
    }

    /// Acquires an explicit [`FixedBufDmaGuard`] lease incrementing `dma_pins` until dropped.
    pub fn pin_dma(&self) -> FixedBufDmaGuard {
        let prev = self.shared.dma_pins.fetch_add(1, Ordering::Relaxed);
        assert!(prev < u32::MAX, "FixedBufSlice dma_pins overflow");
        FixedBufDmaGuard {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl Clone for FixedBufSlice {
    fn clone(&self) -> Self {
        let prev = self.shared.dma_pins.fetch_add(1, Ordering::Relaxed);
        assert!(prev < u32::MAX, "FixedBufSlice dma_pins overflow");
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl Drop for FixedBufSlice {
    fn drop(&mut self) {
        let prev = self.shared.dma_pins.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(prev > 0, "FixedBufSlice dma_pins underflow");
    }
}

impl Deref for FixedBufSlice {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &Self::Target {
        // SAFETY: `self.shared.lease.ptr` points to `capacity` immutable initialized bytes
        // pinned by `self.shared`, and `self.shared.len <= self.shared.capacity`.
        unsafe {
            std::slice::from_raw_parts(
                self.shared.lease.ptr.as_ptr(),
                self.shared.len as usize,
            )
        }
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
            bufs.push(pool.alloc(HopChannel::ClientHop1, BufClass::Size16K).unwrap());
        }
        for _ in 0..32 {
            bufs.push(pool.alloc(HopChannel::ClientHop1, BufClass::Size64K).unwrap());
        }
        for _ in 0..8 {
            bufs.push(pool.alloc(HopChannel::ClientHop1, BufClass::Size256K).unwrap());
        }
        bufs.push(pool.alloc(HopChannel::ClientHop1, BufClass::Size2M).unwrap());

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

        // 2 threads driving 4x ClientHop1 overload (16 pages attempted vs 4-page cap).
        let mut handles = Vec::new();
        for _ in 0..2 {
            let p = pool.clone();
            let b = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                b.wait();
                let mut held = Vec::new();
                let mut exhausted = 0usize;
                for _ in 0..(quotas.client_hop1_pages * 2) {
                    match p.alloc(HopChannel::ClientHop1, BufClass::Size2M) {
                        Ok(buf) => held.push(buf),
                        Err(ZulufsError::BufferPoolExhausted {
                            channel: "client_hop1",
                        }) => exhausted += 1,
                        Err(other) => panic!("unexpected ClientHop1 error: {other:?}"),
                    }
                }
                // Hold buffers briefly while Hop-2 / Hop-3 allocate concurrently.
                std::thread::sleep(std::time::Duration::from_millis(20));
                (held.len(), exhausted)
            }));
        }

        // 2 threads driving 4x ReadStaging small-read overload (16K & 2M attempts vs 2-page cap).
        for _ in 0..2 {
            let p = pool.clone();
            let b = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                b.wait();
                let mut held = Vec::new();
                let mut exhausted = 0usize;
                for _ in 0..(quotas.read_staging_pages * 2) {
                    match p.alloc(HopChannel::ReadStaging, BufClass::Size2M) {
                        Ok(buf) => held.push(buf),
                        Err(ZulufsError::BufferPoolExhausted {
                            channel: "read_staging",
                        }) => exhausted += 1,
                        Err(other) => panic!("unexpected ReadStaging error: {other:?}"),
                    }
                }
                // Also try small 16K read-staging allocations while full: must stay strictly capped.
                for _ in 0..16 {
                    if let Err(ZulufsError::BufferPoolExhausted {
                        channel: "read_staging",
                    }) = p.alloc(HopChannel::ReadStaging, BufClass::Size16K)
                    {
                        exhausted += 1;
                    }
                }
                std::thread::sleep(std::time::Duration::from_millis(20));
                (held.len(), exhausted)
            }));
        }

        // ChainHop2 thread: MUST succeed 100% up to its dedicated reserve across repeated rounds!
        let p_hop2 = pool.clone();
        let b_hop2 = Arc::clone(&barrier);
        let hop2_handle = std::thread::spawn(move || {
            b_hop2.wait();
            for _round in 0..20 {
                let mut round_bufs = Vec::with_capacity(quotas.chain_hop2_pages);
                for _ in 0..quotas.chain_hop2_pages {
                    let b = p_hop2
                        .alloc(HopChannel::ChainHop2, BufClass::Size2M)
                        .expect("ChainHop2 must NEVER starve under ClientHop1+ReadStaging overload");
                    round_bufs.push(b);
                }
                drop(round_bufs);
            }
        });

        // TailHop3 thread: MUST succeed 100% up to its dedicated reserve across repeated rounds!
        let p_hop3 = pool.clone();
        let b_hop3 = Arc::clone(&barrier);
        let hop3_handle = std::thread::spawn(move || {
            b_hop3.wait();
            for _round in 0..20 {
                let mut round_bufs = Vec::with_capacity(quotas.tail_hop3_pages);
                for _ in 0..quotas.tail_hop3_pages {
                    let b = p_hop3
                        .alloc(HopChannel::TailHop3, BufClass::Size2M)
                        .expect("TailHop3 must NEVER starve under ClientHop1+ReadStaging overload");
                    round_bufs.push(b);
                }
                drop(round_bufs);
            }
        });

        hop2_handle.join().expect("hop2 join");
        hop3_handle.join().expect("hop3 join");

        let mut total_hop1_ok = 0usize;
        let mut total_hop1_err = 0usize;
        let mut total_read_ok = 0usize;
        let mut total_read_err = 0usize;
        for (idx, h) in handles.into_iter().enumerate() {
            let (ok, err) = h.join().expect("overload worker join");
            if idx < 2 {
                total_hop1_ok += ok;
                total_hop1_err += err;
            } else {
                total_read_ok += ok;
                total_read_err += err;
            }
        }

        assert_eq!(total_hop1_ok, quotas.client_hop1_pages);
        assert!(total_hop1_err > 0);
        assert_eq!(total_read_ok, quotas.read_staging_pages);
        assert!(total_read_err > 0);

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

        let mut buf = pool.alloc(HopChannel::ClientHop1, BufClass::Size2M).unwrap();
        buf[..8].copy_from_slice(b"ZULU_DMA");
        let slice = buf.freeze();
        assert_eq!(slice.dma_pins(), 1);
        assert_eq!(&slice[..8], b"ZULU_DMA");

        // Channel quota (1 page) is now full.
        assert!(pool.alloc(HopChannel::ClientHop1, BufClass::Size2M).is_err());

        // Clone and take an explicit DMA pin guard on another thread.
        let cloned = slice.clone();
        let guard = slice.pin_dma();
        assert_eq!(slice.dma_pins(), 3);
        assert_eq!(guard.dma_pins(), 3);

        // Drop original handle; slot MUST stay pinned while `cloned` and `guard` live.
        drop(slice);
        assert_eq!(cloned.dma_pins(), 2);
        assert_eq!(pool.channel_pages_in_use(HopChannel::ClientHop1), 1);
        assert!(pool.alloc(HopChannel::ClientHop1, BufClass::Size2M).is_err());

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
        let mut cross_handles = Vec::new();
        for _ in 0..8 {
            let b = pool.alloc(HopChannel::ChainHop2, BufClass::Size2M).unwrap();
            cross_handles.push(std::thread::spawn(move || {
                drop(b);
            }));
            cross_handles.pop().unwrap().join().unwrap();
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
            writes.push(pool.alloc(HopChannel::ClientHop1, BufClass::Size2M).unwrap());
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
            small_reads.push(pool.alloc(HopChannel::ReadStaging, BufClass::Size16K).unwrap());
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
}
