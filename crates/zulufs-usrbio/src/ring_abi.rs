//! Cacheline-separated `256 B` shared-memory ring ABI, volatile raw-pointer SHM helpers
//! (zero Rust `&T`/`&[u8]` aliasing UB over untrusted `MAP_SHARED` memory), immediate-unlinked
//! `0600` `/dev/shm` backing, and POSIX errno mapping (`ADR-0004`).

use std::ffi::CString;
use std::mem::{offset_of, size_of};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::Path;
use std::ptr;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use zulufs_common::{
    MAX_POSIX_COMPONENT_BYTES, MAX_POSIX_PATH_BYTES, MAX_POSIX_PATH_COMPONENTS, PosixErrorKind,
    Result, ZulufsError,
};

/// Magic bytes `"ZULURING"` identifying a valid USRBIO shared-memory header.
pub const RING_MAGIC: u64 = 0x5A55_4C55_5249_4E47;
/// Current USRBIO ring ABI version.
pub const RING_ABI_VERSION: u32 = 1;

/// Flag set by the Mount Daemon during planned `Start-Before-Drain` upgrade so mid-handshake
/// clients retry transparently (`ADR-0004`, `ADR-0007`).
pub const RING_FLAG_DAEMON_UPGRADING: u32 = 1 << 0;
/// Flag set when either side cleanly closes the session.
pub const RING_FLAG_SESSION_CLOSED: u32 = 1 << 1;

pub const DEFAULT_SQ_CAPACITY: u32 = 128;
pub const DEFAULT_CQ_CAPACITY: u32 = 128;
pub const DEFAULT_READ_SLABS: u32 = 16;
pub const DEFAULT_WRITE_SLABS: u32 = 16;
/// Default per-slab payload size (`256 KiB` — fits compact control payloads + `64 KiB`/`256 KiB` data bursts
/// while keeping per-session `/dev/shm` footprint lean under 16-worker chaos tests).
pub const DEFAULT_SLAB_SIZE: u32 = 256 * 1024;
/// Maximum number of items allowed in a single `UsrbioOp::ChunkKvBatchGet` SQE.
pub const MAX_USRBIO_CHUNK_KV_BATCH_ITEMS: usize = 1024;
/// Maximum number of range items/specs allowed in a single `UsrbioOp::ReadRanges` SQE.
pub const MAX_USRBIO_READ_RANGES_ITEMS: usize = 256;
/// Maximum allowed USRBIO path byte length (`PATH_MAX = 4096`).
pub const MAX_USRBIO_PATH_BYTES: usize = MAX_POSIX_PATH_BYTES;
/// Maximum allowed byte length of a single USRBIO path component (`NAME_MAX = 255`).
pub const MAX_USRBIO_COMPONENT_BYTES: usize = MAX_POSIX_COMPONENT_BYTES;
/// Maximum allowed non-empty slash-separated components in a single USRBIO path.
pub const MAX_USRBIO_PATH_COMPONENTS: usize = MAX_POSIX_PATH_COMPONENTS;
/// Maximum serialized request payload bytes for path-based `UsrbioOp::ReadRanges`.
pub const MAX_USRBIO_READ_RANGES_PATH_PAYLOAD_BYTES: usize = 64 * 1024;
/// Maximum unique non-empty path components across all distinct paths in one `ReadRangesPath` SQE.
pub const MAX_USRBIO_READ_RANGES_UNIQUE_COMPONENTS: usize = 2048;

/// USRBIO submission opcode (`u16`).
#[repr(u16)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UsrbioOp {
    Ping = 1,
    Stat = 2,
    Lookup = 3,
    Open = 4,
    Create = 5,
    Close = 6,
    Pread = 7,
    Pwrite = 8,
    ReadRanges = 9,
    Fsync = 10,
    SealAndAtomicRename = 11,
    Unlink = 12,
    Mkdir = 13,
    Rmdir = 14,
    Rename = 15,
    Symlink = 16,
    Readlink = 17,
    Link = 18,
    Truncate = 19,
    ChunkKvPut = 20,
    ChunkKvGet = 21,
    ChunkKvBatchGet = 22,
    ChunkKvDelete = 23,
}

impl UsrbioOp {
    pub const fn from_u16(raw: u16) -> Option<Self> {
        match raw {
            1 => Some(Self::Ping),
            2 => Some(Self::Stat),
            3 => Some(Self::Lookup),
            4 => Some(Self::Open),
            5 => Some(Self::Create),
            6 => Some(Self::Close),
            7 => Some(Self::Pread),
            8 => Some(Self::Pwrite),
            9 => Some(Self::ReadRanges),
            10 => Some(Self::Fsync),
            11 => Some(Self::SealAndAtomicRename),
            12 => Some(Self::Unlink),
            13 => Some(Self::Mkdir),
            14 => Some(Self::Rmdir),
            15 => Some(Self::Rename),
            16 => Some(Self::Symlink),
            17 => Some(Self::Readlink),
            18 => Some(Self::Link),
            19 => Some(Self::Truncate),
            20 => Some(Self::ChunkKvPut),
            21 => Some(Self::ChunkKvGet),
            22 => Some(Self::ChunkKvBatchGet),
            23 => Some(Self::ChunkKvDelete),
            _ => None,
        }
    }
}

/// Exact `256 B` 4-cacheline USRBIO shared-memory ring header.
///
/// Mutable header counters are declared as plain `u32`/`u64` and accessed strictly through
/// `AtomicU32::from_ptr(addr_of_mut!((*hdr).field))` / `AtomicU64::from_ptr(...)` so Rust NEVER
/// constructs `&RingHeader` over untrusted client-writable `MAP_SHARED` memory.
#[repr(C, align(64))]
pub struct RingHeader {
    // --- Cacheline 0 (0..64): immutable geometry & session identity (exact 64 B) ---
    pub magic: u64,
    pub abi_version: u32,
    pub sq_capacity: u32,
    pub cq_capacity: u32,
    pub slab_size: u32,
    pub read_slab_count: u32,
    pub write_slab_count: u32,
    pub session_id: u64,
    pub kv_namespace_id: u64,
    pub mount_root_hash: u64,
    pub free_write_ring_cap: u32,
    pub return_read_ring_cap: u32,

    // --- Cacheline 1 (64..128): daemon-written flags & cursors (exact 64 B) ---
    pub flags: u32,
    pub daemon_epoch: u32,
    pub sq_head: u64,
    pub cq_tail: u64,
    pub free_write_tail: u64,
    pub return_read_head: u64,
    pub daemon_sleeping: u32,
    pub _pad1: [u8; 20],

    // --- Cacheline 2 (128..192): client-written cursors (exact 64 B) ---
    pub sq_tail: u64,
    pub cq_head: u64,
    pub free_write_head: u64,
    pub return_read_tail: u64,
    pub client_sleeping: u32,
    pub _pad2: [u8; 28],

    // --- Cacheline 3 (192..256): reserved for future telemetry/extensions (exact 64 B) ---
    pub _reserved: [u8; 64],
}

/// Exact `64 B` cacheline-aligned submission queue descriptor.
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SqEntry {
    pub req_id: u64,
    pub op: u16,
    pub flags: u16,
    pub slab_index: u32,
    pub slab_generation: u32,
    pub payload_len: u32,
    pub inode_id: u64,
    pub offset: u64,
    pub length: u64,
    pub aux_u64: u64,
    pub aux2_u64: u64,
}

/// Exact `64 B` cacheline-aligned completion queue descriptor.
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CqEntry {
    pub req_id: u64,
    pub status_errno: i32,
    pub slab_index: u32,
    pub slab_generation: u32,
    pub bytes_transferred: u32,
    pub result_u64: u64,
    pub result2_u64: u64,
    pub aux_flags: u32,
    pub _pad: [u8; 20],
}

/// Sentinel `slab_index` indicating no slab is attached to an `SqEntry` or `CqEntry`.
pub const NO_SLAB_INDEX: u32 = u32::MAX;

/// Mask extracting `replicas` (`1..=3`) from `SqEntry::flags` for `ChunkKv*` ops.
pub const SQE_FLAG_CHUNK_KV_REPLICAS_MASK: u16 = 0x00FF;
/// Flag bit in `SqEntry::flags` indicating `SqEntry::offset` carries a `ttl_ms: u64` for `ChunkKvPut`.
pub const SQE_FLAG_CHUNK_KV_HAS_TTL: u16 = 1 << 8;

/// `8 B` generation-tagged slab token transferred across `free_write_ring` and `return_read_ring`.
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SlabToken {
    pub slab_index: u32,
    pub generation: u32,
}

/// `24 B` packed range specification for vectorized `ReadRanges` scatter-gather (`Lance`/`Parquet`/`SafeTensors`).
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReadRangeSpec {
    pub inode_id: u64,
    pub offset: u64,
    pub len: u32,
    pub dst_offset: u32,
}

const _: () = assert!(size_of::<RingHeader>() == 256);
const _: () = assert!(offset_of!(RingHeader, magic) == 0);
const _: () = assert!(offset_of!(RingHeader, flags) == 64);
const _: () = assert!(offset_of!(RingHeader, sq_tail) == 128);
const _: () = assert!(offset_of!(RingHeader, _reserved) == 192);
const _: () = assert!(size_of::<SqEntry>() == 64);
const _: () = assert!(size_of::<CqEntry>() == 64);
const _: () = assert!(size_of::<SlabToken>() == 8);
const _: () = assert!(size_of::<ReadRangeSpec>() == 24);

/// Immutable byte-offset layout of an USRBIO shared-memory region (cached in daemon/client RAM).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShmLayout {
    pub sq_capacity: u32,
    pub cq_capacity: u32,
    pub read_slab_count: u32,
    pub write_slab_count: u32,
    pub slab_size: u32,
    pub free_write_ring_cap: u32,
    pub return_read_ring_cap: u32,
    pub sq_offset: usize,
    pub cq_offset: usize,
    pub free_write_offset: usize,
    pub return_read_offset: usize,
    pub arena_offset: usize,
    pub total_bytes: usize,
}

impl ShmLayout {
    pub fn compute(
        sq_capacity: u32,
        cq_capacity: u32,
        read_slab_count: u32,
        write_slab_count: u32,
        slab_size: u32,
    ) -> Result<Self> {
        if sq_capacity == 0
            || !sq_capacity.is_power_of_two()
            || cq_capacity == 0
            || !cq_capacity.is_power_of_two()
        {
            return Err(ZulufsError::InvalidArgument(
                "sq_capacity and cq_capacity must be non-zero powers of two".into(),
            ));
        }
        if read_slab_count == 0 || write_slab_count == 0 || slab_size < 4096 {
            return Err(ZulufsError::InvalidArgument(
                "read/write slab counts must be > 0 and slab_size >= 4096".into(),
            ));
        }
        let free_write_ring_cap = write_slab_count
            .checked_next_power_of_two()
            .ok_or_else(|| ZulufsError::InvalidArgument("write_slab_count overflow".into()))?;
        let return_read_ring_cap = read_slab_count
            .checked_next_power_of_two()
            .ok_or_else(|| ZulufsError::InvalidArgument("read_slab_count overflow".into()))?;

        let align64 = |v: usize| -> Result<usize> {
            v.checked_add(63)
                .map(|x| x & !63)
                .ok_or_else(|| ZulufsError::InvalidArgument("shm layout overflow".into()))
        };

        let sq_offset = size_of::<RingHeader>();
        let sq_bytes = (sq_capacity as usize)
            .checked_mul(size_of::<SqEntry>())
            .ok_or_else(|| ZulufsError::InvalidArgument("sq_ring overflow".into()))?;
        let cq_offset = align64(
            sq_offset
                .checked_add(sq_bytes)
                .ok_or_else(|| ZulufsError::InvalidArgument("cq_offset overflow".into()))?,
        )?;
        let cq_bytes = (cq_capacity as usize)
            .checked_mul(size_of::<CqEntry>())
            .ok_or_else(|| ZulufsError::InvalidArgument("cq_ring overflow".into()))?;
        let free_write_offset =
            align64(cq_offset.checked_add(cq_bytes).ok_or_else(|| {
                ZulufsError::InvalidArgument("free_write_offset overflow".into())
            })?)?;
        let fw_bytes = (free_write_ring_cap as usize)
            .checked_mul(size_of::<SlabToken>())
            .ok_or_else(|| ZulufsError::InvalidArgument("free_write_ring overflow".into()))?;
        let return_read_offset =
            align64(free_write_offset.checked_add(fw_bytes).ok_or_else(|| {
                ZulufsError::InvalidArgument("return_read_offset overflow".into())
            })?)?;
        let rr_bytes = (return_read_ring_cap as usize)
            .checked_mul(size_of::<SlabToken>())
            .ok_or_else(|| ZulufsError::InvalidArgument("return_read_ring overflow".into()))?;
        let arena_offset = align64(
            return_read_offset
                .checked_add(rr_bytes)
                .ok_or_else(|| ZulufsError::InvalidArgument("arena_offset overflow".into()))?,
        )?;
        let total_slabs_u32 = read_slab_count
            .checked_add(write_slab_count)
            .ok_or_else(|| ZulufsError::InvalidArgument("total slab count u32 overflow".into()))?;
        let total_slabs = total_slabs_u32 as usize;
        let arena_bytes = total_slabs
            .checked_mul(slab_size as usize)
            .ok_or_else(|| ZulufsError::InvalidArgument("arena_bytes overflow".into()))?;
        let total_bytes = arena_offset
            .checked_add(arena_bytes)
            .ok_or_else(|| ZulufsError::InvalidArgument("total_bytes overflow".into()))?;

        Ok(Self {
            sq_capacity,
            cq_capacity,
            read_slab_count,
            write_slab_count,
            slab_size,
            free_write_ring_cap,
            return_read_ring_cap,
            sq_offset,
            cq_offset,
            free_write_offset,
            return_read_offset,
            arena_offset,
            total_bytes,
        })
    }

    #[inline]
    pub const fn total_slabs(&self) -> u32 {
        self.read_slab_count + self.write_slab_count
    }

    #[inline]
    pub fn slab_byte_offset(&self, slab_index: u32) -> Result<usize> {
        if slab_index >= self.total_slabs() {
            return Err(ZulufsError::InvalidArgument(format!(
                "slab_index {slab_index} out of bounds (total {})",
                self.total_slabs()
            )));
        }
        Ok(self.arena_offset + (slab_index as usize) * (self.slab_size as usize))
    }
}

/// Owned `MAP_SHARED` memory region backing one isolated `USRBIO Session`.
///
/// Never exposes `&RingHeader`, `&SqEntry`, `&CqEntry`, `&[u8]`, or `&mut [u8]` over shared memory.
pub struct ShmRegion {
    ptr: *mut u8,
    len: usize,
    fd: OwnedFd,
    layout: ShmLayout,
}

// SAFETY: `ShmRegion` owns a kernel `MAP_SHARED` mapping whose lifetime is strictly tied to
// `ShmRegion` (`munmap` only in `Drop`). Concurrent access uses atomic header operations and
// raw-pointer volatile slab copies coordinated by daemon-owned slab leases.
unsafe impl Send for ShmRegion {}
// SAFETY: Same as `Send` above — all cross-thread/cross-process accesses are synchronized via
// atomic ring cursors, `SeqCst` fences, and volatile loads/stores with zero Rust `&mut` aliasing.
unsafe impl Sync for ShmRegion {}

impl ShmRegion {
    /// Creates an immediate-unlinked `0600` `MAP_SHARED` backing file (`FD_CLOEXEC`) and initializes
    /// its `RingHeader`.
    pub fn create_isolated(
        shm_dir: &Path,
        session_id: u64,
        kv_namespace_id: u64,
        mount_root_hash: u64,
        layout: ShmLayout,
    ) -> Result<Self> {
        std::fs::create_dir_all(shm_dir)?;
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0u128, |d| d.as_nanos());
        let file_name = format!(
            "zulufs_sess_{}_{}_{}.shm",
            std::process::id(),
            session_id,
            nonce
        );
        let full_path = shm_dir.join(file_name);
        let c_path = CString::new(full_path.to_string_lossy().as_bytes())
            .map_err(|_| ZulufsError::InvalidArgument("invalid shm path with NUL".into()))?;

        // SAFETY: `c_path` is a valid NUL-terminated path; `O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC`
        // with mode `0o600` atomically creates a tenant-isolated file with `FD_CLOEXEC`.
        let raw_fd = unsafe {
            libc::open(
                c_path.as_ptr(),
                libc::O_CREAT | libc::O_EXCL | libc::O_RDWR | libc::O_CLOEXEC,
                0o600 as libc::c_uint,
            )
        };
        if raw_fd < 0 {
            return Err(ZulufsError::Io(std::io::Error::last_os_error()));
        }
        // SAFETY: `raw_fd` was just returned as a fresh valid fd by `libc::open`.
        let fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };

        // Immediately unlink the pathname while retaining `fd` so even a `SIGKILL` of the Mount
        // Daemon leaks zero `/dev/shm` files (`P2-3`).
        // SAFETY: `c_path` is a valid NUL-terminated path pointing to the file we just created.
        unsafe {
            let _ = libc::unlink(c_path.as_ptr());
        }

        // SAFETY: `fd` is an open writable file descriptor; `layout.total_bytes` fits in `off_t`.
        let trunc_rc =
            unsafe { libc::ftruncate(fd.as_raw_fd(), layout.total_bytes as libc::off_t) };
        if trunc_rc < 0 {
            return Err(ZulufsError::Io(std::io::Error::last_os_error()));
        }

        let region = Self::mmap_fd(fd, layout)?;
        region.init_header(session_id, kv_namespace_id, mount_root_hash);
        Ok(region)
    }

    /// Maps an already-sized `shm_fd` received via `SCM_RIGHTS` using the negotiated `layout`.
    pub fn from_fd(fd: OwnedFd, layout: ShmLayout) -> Result<Self> {
        let mut st: libc::stat =
            // SAFETY: `libc::stat` is a plain C struct safe to zero-initialize before `fstat`.
            unsafe { std::mem::zeroed() };
        // SAFETY: `fd` is a valid open file descriptor and `&mut st` is valid writable storage.
        if unsafe { libc::fstat(fd.as_raw_fd(), &mut st) } < 0 {
            return Err(ZulufsError::Io(std::io::Error::last_os_error()));
        }
        let actual_len = usize::try_from(st.st_size).unwrap_or(0);
        if actual_len < layout.total_bytes {
            return Err(ZulufsError::InvalidArgument(format!(
                "received shm_fd size {actual_len} < expected layout {}",
                layout.total_bytes
            )));
        }
        Self::mmap_fd(fd, layout)
    }

    fn mmap_fd(fd: OwnedFd, layout: ShmLayout) -> Result<Self> {
        // SAFETY: `fd` is a valid open `O_RDWR` descriptor sized `>= layout.total_bytes`; mapping
        // with `MAP_SHARED | PROT_READ | PROT_WRITE` at offset 0 yields a page-aligned pointer.
        let ptr = unsafe {
            libc::mmap(
                ptr::null_mut(),
                layout.total_bytes,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                fd.as_raw_fd(),
                0,
            )
        };
        if ptr == libc::MAP_FAILED || ptr.is_null() {
            return Err(ZulufsError::Io(std::io::Error::last_os_error()));
        }
        Ok(Self {
            ptr: ptr.cast::<u8>(),
            len: layout.total_bytes,
            fd,
            layout,
        })
    }

    fn init_header(&self, session_id: u64, kv_namespace_id: u64, mount_root_hash: u64) {
        let hdr = self.ptr.cast::<RingHeader>();
        // SAFETY: `self.ptr` is page-aligned (hence 64-byte aligned) and `self.len >= 256`;
        // `init_header` runs once on a freshly created file before handing `fd` to any client.
        unsafe {
            ptr::write_volatile(ptr::addr_of_mut!((*hdr).magic), RING_MAGIC);
            ptr::write_volatile(ptr::addr_of_mut!((*hdr).abi_version), RING_ABI_VERSION);
            ptr::write_volatile(
                ptr::addr_of_mut!((*hdr).sq_capacity),
                self.layout.sq_capacity,
            );
            ptr::write_volatile(
                ptr::addr_of_mut!((*hdr).cq_capacity),
                self.layout.cq_capacity,
            );
            ptr::write_volatile(ptr::addr_of_mut!((*hdr).slab_size), self.layout.slab_size);
            ptr::write_volatile(
                ptr::addr_of_mut!((*hdr).read_slab_count),
                self.layout.read_slab_count,
            );
            ptr::write_volatile(
                ptr::addr_of_mut!((*hdr).write_slab_count),
                self.layout.write_slab_count,
            );
            ptr::write_volatile(ptr::addr_of_mut!((*hdr).session_id), session_id);
            ptr::write_volatile(ptr::addr_of_mut!((*hdr).kv_namespace_id), kv_namespace_id);
            ptr::write_volatile(ptr::addr_of_mut!((*hdr).mount_root_hash), mount_root_hash);
            ptr::write_volatile(
                ptr::addr_of_mut!((*hdr).free_write_ring_cap),
                self.layout.free_write_ring_cap,
            );
            ptr::write_volatile(
                ptr::addr_of_mut!((*hdr).return_read_ring_cap),
                self.layout.return_read_ring_cap,
            );
        }
        self.flags().store(0, Ordering::Release);
        self.daemon_epoch().store(1, Ordering::Release);
        self.sq_head().store(0, Ordering::Release);
        self.cq_tail().store(0, Ordering::Release);
        self.free_write_tail().store(0, Ordering::Release);
        self.return_read_head().store(0, Ordering::Release);
        self.daemon_sleeping().store(0, Ordering::Release);
        self.sq_tail().store(0, Ordering::Release);
        self.cq_head().store(0, Ordering::Release);
        self.free_write_head().store(0, Ordering::Release);
        self.return_read_tail().store(0, Ordering::Release);
        self.client_sleeping().store(0, Ordering::Release);
    }

    /// Validates immutable header magic & ABI version once immediately after client `mmap`.
    pub fn validate_header_once(&self, expected_session_id: u64) -> Result<()> {
        let hdr = self.ptr.cast::<RingHeader>();
        // SAFETY: `self.ptr` is page-aligned and `self.len >= size_of::<RingHeader>()`.
        let (magic, abi, sid) = unsafe {
            (
                ptr::read_volatile(ptr::addr_of!((*hdr).magic)),
                ptr::read_volatile(ptr::addr_of!((*hdr).abi_version)),
                ptr::read_volatile(ptr::addr_of!((*hdr).session_id)),
            )
        };
        if magic != RING_MAGIC {
            return Err(ZulufsError::Codec(format!(
                "invalid USRBIO SHM magic: 0x{magic:016x}"
            )));
        }
        if abi != RING_ABI_VERSION {
            return Err(ZulufsError::Codec(format!(
                "unsupported USRBIO ABI version {abi}"
            )));
        }
        if sid != expected_session_id {
            return Err(ZulufsError::InvalidArgument(format!(
                "USRBIO SHM session_id mismatch: expected {expected_session_id}, got {sid}"
            )));
        }
        Ok(())
    }

    #[inline]
    pub fn raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }

    /// Base virtual address of the mapped `/dev/shm` arena (used by daemon-side `ibv_reg_mr`).
    #[inline]
    pub fn base_ptr(&self) -> *mut u8 {
        self.ptr
    }

    /// Byte offset of `slab_index` from [`Self::base_ptr`].
    #[inline]
    pub fn slab_byte_offset(&self, slab_index: u32) -> Result<usize> {
        self.layout.slab_byte_offset(slab_index)
    }

    #[inline]
    pub const fn layout(&self) -> ShmLayout {
        self.layout
    }

    #[inline]
    pub const fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    // --- Atomic header accessors via `AtomicU{32,64}::from_ptr` (never `&RingHeader`) ---

    #[inline]
    pub fn flags(&self) -> &AtomicU32 {
        let hdr = self.ptr.cast::<RingHeader>();
        // SAFETY: `flags` is 4-byte aligned at offset 64 inside the valid `self.len`-byte mapping.
        unsafe { AtomicU32::from_ptr(ptr::addr_of_mut!((*hdr).flags)) }
    }

    #[inline]
    pub fn daemon_epoch(&self) -> &AtomicU32 {
        let hdr = self.ptr.cast::<RingHeader>();
        // SAFETY: `daemon_epoch` is 4-byte aligned at offset 68 inside the valid mapping.
        unsafe { AtomicU32::from_ptr(ptr::addr_of_mut!((*hdr).daemon_epoch)) }
    }

    #[inline]
    pub fn sq_head(&self) -> &AtomicU64 {
        let hdr = self.ptr.cast::<RingHeader>();
        // SAFETY: `sq_head` is 8-byte aligned at offset 72 inside the valid mapping.
        unsafe { AtomicU64::from_ptr(ptr::addr_of_mut!((*hdr).sq_head)) }
    }

    #[inline]
    pub fn cq_tail(&self) -> &AtomicU64 {
        let hdr = self.ptr.cast::<RingHeader>();
        // SAFETY: `cq_tail` is 8-byte aligned at offset 80 inside the valid mapping.
        unsafe { AtomicU64::from_ptr(ptr::addr_of_mut!((*hdr).cq_tail)) }
    }

    #[inline]
    pub fn free_write_tail(&self) -> &AtomicU64 {
        let hdr = self.ptr.cast::<RingHeader>();
        // SAFETY: `free_write_tail` is 8-byte aligned at offset 88 inside the valid mapping.
        unsafe { AtomicU64::from_ptr(ptr::addr_of_mut!((*hdr).free_write_tail)) }
    }

    #[inline]
    pub fn return_read_head(&self) -> &AtomicU64 {
        let hdr = self.ptr.cast::<RingHeader>();
        // SAFETY: `return_read_head` is 8-byte aligned at offset 96 inside the valid mapping.
        unsafe { AtomicU64::from_ptr(ptr::addr_of_mut!((*hdr).return_read_head)) }
    }

    #[inline]
    pub fn daemon_sleeping(&self) -> &AtomicU32 {
        let hdr = self.ptr.cast::<RingHeader>();
        // SAFETY: `daemon_sleeping` is 4-byte aligned at offset 104 inside the valid mapping.
        unsafe { AtomicU32::from_ptr(ptr::addr_of_mut!((*hdr).daemon_sleeping)) }
    }

    #[inline]
    pub fn sq_tail(&self) -> &AtomicU64 {
        let hdr = self.ptr.cast::<RingHeader>();
        // SAFETY: `sq_tail` is 8-byte aligned at offset 128 inside the valid mapping.
        unsafe { AtomicU64::from_ptr(ptr::addr_of_mut!((*hdr).sq_tail)) }
    }

    #[inline]
    pub fn cq_head(&self) -> &AtomicU64 {
        let hdr = self.ptr.cast::<RingHeader>();
        // SAFETY: `cq_head` is 8-byte aligned at offset 136 inside the valid mapping.
        unsafe { AtomicU64::from_ptr(ptr::addr_of_mut!((*hdr).cq_head)) }
    }

    #[inline]
    pub fn free_write_head(&self) -> &AtomicU64 {
        let hdr = self.ptr.cast::<RingHeader>();
        // SAFETY: `free_write_head` is 8-byte aligned at offset 144 inside the valid mapping.
        unsafe { AtomicU64::from_ptr(ptr::addr_of_mut!((*hdr).free_write_head)) }
    }

    #[inline]
    pub fn return_read_tail(&self) -> &AtomicU64 {
        let hdr = self.ptr.cast::<RingHeader>();
        // SAFETY: `return_read_tail` is 8-byte aligned at offset 152 inside the valid mapping.
        unsafe { AtomicU64::from_ptr(ptr::addr_of_mut!((*hdr).return_read_tail)) }
    }

    #[inline]
    pub fn client_sleeping(&self) -> &AtomicU32 {
        let hdr = self.ptr.cast::<RingHeader>();
        // SAFETY: `client_sleeping` is 4-byte aligned at offset 160 inside the valid mapping.
        unsafe { AtomicU32::from_ptr(ptr::addr_of_mut!((*hdr).client_sleeping)) }
    }

    // --- Volatile raw-pointer ring entry helpers ---

    pub fn read_sq_entry_volatile(&self, seq: u64) -> SqEntry {
        let idx = (seq as usize) & ((self.layout.sq_capacity as usize) - 1);
        let off = self.layout.sq_offset + idx * size_of::<SqEntry>();
        debug_assert!(off + size_of::<SqEntry>() <= self.len);
        // SAFETY: `off` is 64-byte aligned and strictly within `self.len`. Volatile read avoids
        // creating `&SqEntry` over concurrently client-writable shared memory.
        unsafe { ptr::read_volatile(self.ptr.add(off).cast::<SqEntry>()) }
    }

    pub fn write_sq_entry_volatile(&self, seq: u64, entry: SqEntry) {
        let idx = (seq as usize) & ((self.layout.sq_capacity as usize) - 1);
        let off = self.layout.sq_offset + idx * size_of::<SqEntry>();
        debug_assert!(off + size_of::<SqEntry>() <= self.len);
        // SAFETY: `off` is 64-byte aligned and strictly within `self.len`.
        unsafe { ptr::write_volatile(self.ptr.add(off).cast::<SqEntry>(), entry) }
    }

    pub fn read_cq_entry_volatile(&self, seq: u64) -> CqEntry {
        let idx = (seq as usize) & ((self.layout.cq_capacity as usize) - 1);
        let off = self.layout.cq_offset + idx * size_of::<CqEntry>();
        debug_assert!(off + size_of::<CqEntry>() <= self.len);
        // SAFETY: `off` is 64-byte aligned and strictly within `self.len`.
        unsafe { ptr::read_volatile(self.ptr.add(off).cast::<CqEntry>()) }
    }

    pub fn write_cq_entry_volatile(&self, seq: u64, entry: CqEntry) {
        let idx = (seq as usize) & ((self.layout.cq_capacity as usize) - 1);
        let off = self.layout.cq_offset + idx * size_of::<CqEntry>();
        debug_assert!(off + size_of::<CqEntry>() <= self.len);
        // SAFETY: `off` is 64-byte aligned and strictly within `self.len`.
        unsafe { ptr::write_volatile(self.ptr.add(off).cast::<CqEntry>(), entry) }
    }

    pub fn read_free_write_token_volatile(&self, seq: u64) -> SlabToken {
        let idx = (seq as usize) & ((self.layout.free_write_ring_cap as usize) - 1);
        let off = self.layout.free_write_offset + idx * size_of::<SlabToken>();
        debug_assert!(off + size_of::<SlabToken>() <= self.len);
        // SAFETY: `off` is 8-byte aligned and strictly within `self.len`.
        unsafe { ptr::read_volatile(self.ptr.add(off).cast::<SlabToken>()) }
    }

    pub fn write_free_write_token_volatile(&self, seq: u64, tok: SlabToken) {
        let idx = (seq as usize) & ((self.layout.free_write_ring_cap as usize) - 1);
        let off = self.layout.free_write_offset + idx * size_of::<SlabToken>();
        debug_assert!(off + size_of::<SlabToken>() <= self.len);
        // SAFETY: `off` is 8-byte aligned and strictly within `self.len`.
        unsafe { ptr::write_volatile(self.ptr.add(off).cast::<SlabToken>(), tok) }
    }

    pub fn read_return_read_token_volatile(&self, seq: u64) -> SlabToken {
        let idx = (seq as usize) & ((self.layout.return_read_ring_cap as usize) - 1);
        let off = self.layout.return_read_offset + idx * size_of::<SlabToken>();
        debug_assert!(off + size_of::<SlabToken>() <= self.len);
        // SAFETY: `off` is 8-byte aligned and strictly within `self.len`.
        unsafe { ptr::read_volatile(self.ptr.add(off).cast::<SlabToken>()) }
    }

    pub fn write_return_read_token_volatile(&self, seq: u64, tok: SlabToken) {
        let idx = (seq as usize) & ((self.layout.return_read_ring_cap as usize) - 1);
        let off = self.layout.return_read_offset + idx * size_of::<SlabToken>();
        debug_assert!(off + size_of::<SlabToken>() <= self.len);
        // SAFETY: `off` is 8-byte aligned and strictly within `self.len`.
        unsafe { ptr::write_volatile(self.ptr.add(off).cast::<SlabToken>(), tok) }
    }

    // --- Bounds-checked volatile slab byte transfer helpers (word-chunked for speed) ---

    pub fn read_slab_bytes_volatile(
        &self,
        slab_index: u32,
        slab_offset: usize,
        dst: &mut [u8],
    ) -> Result<()> {
        let base = self.layout.slab_byte_offset(slab_index)?;
        let end = slab_offset
            .checked_add(dst.len())
            .ok_or_else(|| ZulufsError::InvalidArgument("slab read offset overflow".into()))?;
        if end > self.layout.slab_size as usize {
            return Err(ZulufsError::InvalidArgument(format!(
                "slab read out of bounds: {end} > {}",
                self.layout.slab_size
            )));
        }
        // SAFETY: `base + slab_offset + dst.len() <= self.len` verified above; volatile word/byte
        // loads copy out of shared memory without forming a Rust `&[u8]` over untrusted SHM.
        unsafe {
            copy_from_shm_volatile(self.ptr.add(base + slab_offset), dst);
        }
        Ok(())
    }

    pub fn write_slab_bytes_volatile(
        &self,
        slab_index: u32,
        slab_offset: usize,
        src: &[u8],
    ) -> Result<()> {
        let base = self.layout.slab_byte_offset(slab_index)?;
        let end = slab_offset
            .checked_add(src.len())
            .ok_or_else(|| ZulufsError::InvalidArgument("slab write offset overflow".into()))?;
        if end > self.layout.slab_size as usize {
            return Err(ZulufsError::InvalidArgument(format!(
                "slab write out of bounds: {end} > {}",
                self.layout.slab_size
            )));
        }
        // SAFETY: `base + slab_offset + src.len() <= self.len` verified above; volatile word/byte
        // stores copy into shared memory without forming `&mut [u8]` over shared `mmap`.
        unsafe {
            copy_to_shm_volatile(src, self.ptr.add(base + slab_offset));
        }
        Ok(())
    }

    /// Copies `len` bytes from `slab_index` at `slab_offset` directly to raw pointer `dst` using
    /// volatile byte reads/writes — never creating a Rust `&mut [u8]` over `dst` (used by PyO3
    /// `Py_buffer` transfers while the Python GIL is released).
    ///
    /// # Safety
    /// Caller must guarantee `dst` is valid for `len` contiguous writable bytes for the duration
    /// of this call.
    pub unsafe fn read_slab_to_raw_ptr_volatile(
        &self,
        slab_index: u32,
        slab_offset: usize,
        dst: *mut u8,
        len: usize,
    ) -> Result<()> {
        if len == 0 {
            return Ok(());
        }
        let base = self.layout.slab_byte_offset(slab_index)?;
        let end = slab_offset
            .checked_add(len)
            .ok_or_else(|| ZulufsError::InvalidArgument("slab read offset overflow".into()))?;
        if end > self.layout.slab_size as usize {
            return Err(ZulufsError::InvalidArgument(format!(
                "slab read out of bounds: {end} > {}",
                self.layout.slab_size
            )));
        }
        // SAFETY: `base + slab_offset + len <= self.len` verified above; caller guarantees `dst`
        // is valid for `len` writable bytes. Volatile ops avoid forming `&[u8]`/`&mut [u8]`.
        unsafe {
            let src = self.ptr.add(base + slab_offset);
            for i in 0..len {
                ptr::write_volatile(dst.add(i), ptr::read_volatile(src.add(i)));
            }
        }
        Ok(())
    }

    /// Copies `len` bytes from raw pointer `src` into `slab_index` at `slab_offset` using volatile
    /// byte reads/writes — never creating a Rust `&[u8]` over `src` (used by PyO3 `Py_buffer`
    /// transfers while the Python GIL is released).
    ///
    /// # Safety
    /// Caller must guarantee `src` is valid for `len` contiguous readable bytes for the duration
    /// of this call.
    pub unsafe fn write_slab_from_raw_ptr_volatile(
        &self,
        slab_index: u32,
        slab_offset: usize,
        src: *const u8,
        len: usize,
    ) -> Result<()> {
        if len == 0 {
            return Ok(());
        }
        let base = self.layout.slab_byte_offset(slab_index)?;
        let end = slab_offset
            .checked_add(len)
            .ok_or_else(|| ZulufsError::InvalidArgument("slab write offset overflow".into()))?;
        if end > self.layout.slab_size as usize {
            return Err(ZulufsError::InvalidArgument(format!(
                "slab write out of bounds: {end} > {}",
                self.layout.slab_size
            )));
        }
        // SAFETY: `base + slab_offset + len <= self.len` verified above; caller guarantees `src`
        // is valid for `len` readable bytes. Volatile ops avoid forming `&[u8]`/`&mut [u8]`.
        unsafe {
            let dst = self.ptr.add(base + slab_offset);
            for i in 0..len {
                ptr::write_volatile(dst.add(i), ptr::read_volatile(src.add(i)));
            }
        }
        Ok(())
    }
}

impl Drop for ShmRegion {
    fn drop(&mut self) {
        if !self.ptr.is_null() && self.len > 0 {
            // SAFETY: `self.ptr` and `self.len` came directly from `libc::mmap` in `mmap_fd`.
            unsafe {
                let _ = libc::munmap(self.ptr.cast::<libc::c_void>(), self.len);
            }
            self.ptr = ptr::null_mut();
        }
    }
}

/// SAFETY: Caller guarantees `src` is valid for reads of `dst.len()` bytes.
unsafe fn copy_from_shm_volatile(src: *const u8, dst: &mut [u8]) {
    let len = dst.len();
    let mut i = 0usize;
    while i + 8 <= len {
        // SAFETY: `i + 8 <= len` and `read_unaligned` after volatile word copy handles any alignment.
        let word = unsafe {
            let p = src.add(i);
            if (p as usize).is_multiple_of(8) {
                ptr::read_volatile(p.cast::<u64>()).to_ne_bytes()
            } else {
                [
                    ptr::read_volatile(p),
                    ptr::read_volatile(p.add(1)),
                    ptr::read_volatile(p.add(2)),
                    ptr::read_volatile(p.add(3)),
                    ptr::read_volatile(p.add(4)),
                    ptr::read_volatile(p.add(5)),
                    ptr::read_volatile(p.add(6)),
                    ptr::read_volatile(p.add(7)),
                ]
            }
        };
        dst[i..i + 8].copy_from_slice(&word);
        i += 8;
    }
    while i < len {
        // SAFETY: `i < len`.
        dst[i] = unsafe { ptr::read_volatile(src.add(i)) };
        i += 1;
    }
}

/// SAFETY: Caller guarantees `dst` is valid for writes of `src.len()` bytes.
unsafe fn copy_to_shm_volatile(src: &[u8], dst: *mut u8) {
    let len = src.len();
    let mut i = 0usize;
    while i + 8 <= len {
        let word = u64::from_ne_bytes(src[i..i + 8].try_into().expect("8 bytes"));
        // SAFETY: `i + 8 <= len`.
        unsafe {
            let p = dst.add(i);
            if (p as usize).is_multiple_of(8) {
                ptr::write_volatile(p.cast::<u64>(), word);
            } else {
                for (j, &b) in src[i..i + 8].iter().enumerate() {
                    ptr::write_volatile(p.add(j), b);
                }
            }
        }
        i += 8;
    }
    while i < len {
        // SAFETY: `i < len`.
        unsafe { ptr::write_volatile(dst.add(i), src[i]) };
        i += 1;
    }
}

/// Maps a [`ZulufsError`] to an OS-native positive POSIX errno integer.
pub fn error_to_errno(err: &ZulufsError) -> i32 {
    if let ZulufsError::Io(ioe) = err
        && let Some(raw) = ioe.raw_os_error()
    {
        return raw;
    }
    match err.posix_error_kind() {
        PosixErrorKind::Enoent => libc::ENOENT,
        PosixErrorKind::Eexist => libc::EEXIST,
        PosixErrorKind::Enotdir => libc::ENOTDIR,
        PosixErrorKind::Eisdir => libc::EISDIR,
        PosixErrorKind::Enotempty => libc::ENOTEMPTY,
        PosixErrorKind::Eagain => libc::EAGAIN,
        PosixErrorKind::Eopnotsupp => libc::EOPNOTSUPP,
        PosixErrorKind::Einval => libc::EINVAL,
        PosixErrorKind::Enospc => libc::ENOSPC,
        PosixErrorKind::Eacces => libc::EACCES,
        PosixErrorKind::Eloop => libc::ELOOP,
        PosixErrorKind::Ebusy => libc::EBUSY,
        PosixErrorKind::Estale => libc::ESTALE,
        PosixErrorKind::Eio => libc::EIO,
        PosixErrorKind::Edquot => libc::EDQUOT,
    }
}

/// Converts a positive POSIX errno integer back into a domain [`ZulufsError`].
pub fn errno_to_error(errno: i32, ctx: &str) -> ZulufsError {
    match errno {
        libc::ENOENT => ZulufsError::EntryNotFound(ctx.to_owned()),
        libc::EEXIST => ZulufsError::AlreadyExists(ctx.to_owned()),
        libc::ENOTDIR => ZulufsError::NotADirectory(ctx.to_owned()),
        libc::EISDIR => ZulufsError::IsADirectory(ctx.to_owned()),
        libc::ENOTEMPTY => ZulufsError::DirectoryNotEmpty(ctx.to_owned()),
        libc::EAGAIN => ZulufsError::LockConflict(ctx.to_owned()),
        libc::EOPNOTSUPP => ZulufsError::UnsupportedOperation(ctx.to_owned()),
        libc::EINVAL => ZulufsError::InvalidArgument(ctx.to_owned()),
        libc::ENOSPC => ZulufsError::NoSpaceHard {
            reason: ctx.to_owned(),
        },
        libc::EDQUOT => ZulufsError::QuotaExceeded(ctx.to_owned()),
        libc::EACCES => ZulufsError::PermissionDenied(ctx.to_owned()),
        libc::ELOOP => ZulufsError::SymlinkLoop(ctx.to_owned()),
        libc::EBUSY => ZulufsError::Busy(ctx.to_owned()),
        libc::ESTALE => ZulufsError::StaleHandle(ctx.to_owned()),
        other => ZulufsError::Io(std::io::Error::from_raw_os_error(other)),
    }
}

/// Picks the default isolated `/dev/shm` directory (`Linux: /dev/shm`, fallback to temp dir).
pub fn default_shm_dir() -> std::path::PathBuf {
    #[cfg(target_os = "linux")]
    {
        let p = std::path::PathBuf::from("/dev/shm");
        if p.is_dir() {
            return p;
        }
    }
    std::env::temp_dir().join("zulufs-shm")
}
