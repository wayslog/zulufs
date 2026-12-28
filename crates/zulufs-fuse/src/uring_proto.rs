//! Linux `6.14+` (`FUSE 7.42`) `FUSE_OVER_IO_URING` wire protocol, UAPI layout, `FUSE_INIT`
//! `flags2` handshake negotiation, and per-CPU queue count discovery (`include/uapi/linux/fuse.h`
//! and `fs/fuse/dev_uring.c`).
//!
//! Kept platform-independent so exact kernel UAPI byte layouts, SQE128 command encoding,
//! `/sys/devices/system/cpu/possible` parsing, and FD-backed `FUSE_INIT` negotiation (including
//! fail-fast rejection when `FUSE_OVER_IO_URING` is not echoed) are compiled and tested on both
//! Linux and macOS.

use std::io;
use std::mem::{offset_of, size_of};
use std::time::{Duration, Instant};

use zulufs_common::{Result, ZulufsError};

/// Linux FUSE protocol major version (`FUSE_KERNEL_VERSION`).
pub const FUSE_KERNEL_VERSION_MAJOR: u32 = 7;

/// Linux FUSE protocol minor version introducing `FUSE_OVER_IO_URING` (`Linux 6.14`, `7.42`).
pub const FUSE_URING_KERNEL_MINOR_VERSION: u32 = 42;

/// Minimum FUSE read buffer size enforced by `fs/fuse/dev_uring.c` (`FUSE_MIN_READ_BUFFER`).
pub const FUSE_MIN_READ_BUFFER_SZ: usize = 8192;

/// Fixed FUSE header allowance (`FUSE_BUFFER_HEADER_SIZE`).
pub const FUSE_BUFFER_HEADER_SZ: usize = 4096;

/// Default kernel `fc->max_pages` when `FUSE_MAX_PAGES` is not negotiated
/// (`fs/fuse/fuse_i.h:FUSE_DEFAULT_MAX_PAGES_PER_REQ`).
pub const FUSE_DEFAULT_KERNEL_MAX_PAGES_PER_REQ: u16 = 32;

/// Default maximum pages per FUSE request when `FUSE_MAX_PAGES` is negotiated (`MAX_REQ_PAGES`).
pub const FUSE_URING_DEFAULT_MAX_PAGES: u16 = 256;

/// Default per-CPU `io_uring` queue depth (`FUSE_IO_URING_CMD_REGISTER` slots per CPU queue).
pub const DEFAULT_FUSE_URING_QUEUE_DEPTH: u32 = 8;

/// Upper bound on per-CPU `io_uring` queue depth to prevent unbounded locked/anonymous mappings.
pub const MAX_FUSE_URING_QUEUE_DEPTH: u32 = 1024;

/// `FUSE_INIT` opcode (`enum fuse_opcode::FUSE_INIT`).
pub const FUSE_OPCODE_INIT: u32 = 26;
/// `FUSE_FORGET` opcode (`enum fuse_opcode::FUSE_FORGET`).
pub const FUSE_OPCODE_FORGET: u32 = 2;
/// `FUSE_INTERRUPT` opcode (`enum fuse_opcode::FUSE_INTERRUPT`).
pub const FUSE_OPCODE_INTERRUPT: u32 = 36;
/// `FUSE_DESTROY` opcode (`enum fuse_opcode::FUSE_DESTROY`).
pub const FUSE_OPCODE_DESTROY: u32 = 38;
/// `FUSE_BATCH_FORGET` opcode (`enum fuse_opcode::FUSE_BATCH_FORGET`).
pub const FUSE_OPCODE_BATCH_FORGET: u32 = 42;

/// `FUSE_INIT_EXT` bit in low 32-bit `fuse_init_in.flags` / `fuse_init_out.flags` (`1 << 30`).
pub const FUSE_INIT_EXT_FLAG: u32 = 1u32 << 30;

/// Full 64-bit capability bit for `FUSE_OVER_IO_URING` (`1ULL << 41`).
pub const FUSE_OVER_IO_URING_BIT: u64 = 1u64 << 41;

/// `FUSE_OVER_IO_URING` bit inside `fuse_init_in.flags2` / `fuse_init_out.flags2` (`1 << 9`).
pub const FUSE_OVER_IO_URING_FLAGS2: u32 = (FUSE_OVER_IO_URING_BIT >> 32) as u32;

/// Low-32 capability flag `FUSE_BIG_WRITES` (`1 << 5`).
pub const FUSE_CAP_BIG_WRITES: u64 = 1u64 << 5;

/// Low-32 capability flag `FUSE_MAX_PAGES` (`1 << 22`).
pub const FUSE_CAP_MAX_PAGES: u64 = 1u64 << 22;

/// Byte capacity of `fuse_uring_req_header::in_out` (`FUSE_URING_IN_OUT_HEADER_SZ`).
pub const FUSE_URING_IN_OUT_HEADER_SZ: usize = 128;

/// Byte capacity of `fuse_uring_req_header::op_in` (`FUSE_URING_OP_IN_OUT_SZ`).
pub const FUSE_URING_OP_IN_OUT_SZ: usize = 128;

/// Required `iovec` count (`[header, payload]`) for `FUSE_IO_URING_CMD_REGISTER`.
pub const FUSE_URING_IOV_SEGS: u32 = 2;

/// `IORING_SETUP_SQE128` 80-byte command payload capacity (`sqe->cmd`).
pub const FUSE_URING_SQE_CMD_AREA_SZ: usize = 80;

/// Linux internal `ERESTARTSYS` boundary enforced by `fuse_uring_out_header_has_err()`.
const LINUX_ERESTARTSYS: i32 = 512;

/// Configuration for the Linux `6.14+` `FUSE_OVER_IO_URING` per-CPU transport driver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FuseUringConfig {
    /// Number of pre-registered `FUSE_IO_URING_CMD_REGISTER` entries per CPU queue (`1..=1024`).
    pub queue_depth: u32,
    /// Timeout while completing the initial `FUSE_INIT` handshake on `/dev/fuse`.
    pub init_timeout: Duration,
}

impl Default for FuseUringConfig {
    fn default() -> Self {
        Self {
            queue_depth: DEFAULT_FUSE_URING_QUEUE_DEPTH,
            init_timeout: Duration::from_secs(5),
        }
    }
}

impl FuseUringConfig {
    /// Creates a [`FuseUringConfig`] with the specified per-CPU `queue_depth`.
    pub const fn with_queue_depth(queue_depth: u32) -> Self {
        Self {
            queue_depth,
            init_timeout: Duration::from_secs(5),
        }
    }

    /// Validates configuration bounds before mounting.
    pub fn validate(&self) -> Result<()> {
        if self.queue_depth == 0 || self.queue_depth > MAX_FUSE_URING_QUEUE_DEPTH {
            return Err(ZulufsError::InvalidArgument(format!(
                "FUSE_URING queue_depth ({}) must be within 1..={MAX_FUSE_URING_QUEUE_DEPTH}",
                self.queue_depth
            )));
        }
        if self.init_timeout.is_zero() {
            return Err(ZulufsError::InvalidArgument(
                "FUSE_URING init_timeout must be non-zero".into(),
            ));
        }
        Ok(())
    }
}

/// Linux `enum fuse_uring_cmd` sub-command passed in `sqe->cmd_op` for `IORING_OP_URING_CMD`.
#[repr(u32)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FuseUringCmd {
    /// `FUSE_IO_URING_CMD_INVALID = 0`
    Invalid = 0,
    /// `FUSE_IO_URING_CMD_REGISTER = 1` — registers `[header_iov, payload_iov]` and fetches a request.
    Register = 1,
    /// `FUSE_IO_URING_CMD_COMMIT_AND_FETCH = 2` — commits reply for `commit_id` and fetches next request.
    CommitAndFetch = 2,
}

/// Linux `struct fuse_uring_ent_in_out` (`include/uapi/linux/fuse.h`, exact `32` bytes).
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FuseUringEntInOut {
    pub flags: u64,
    pub commit_id: u64,
    pub payload_sz: u32,
    pub padding: u32,
    pub reserved: u64,
}

const _: () = assert!(size_of::<FuseUringEntInOut>() == 32);
const _: () = assert!(offset_of!(FuseUringEntInOut, flags) == 0);
const _: () = assert!(offset_of!(FuseUringEntInOut, commit_id) == 8);
const _: () = assert!(offset_of!(FuseUringEntInOut, payload_sz) == 16);
const _: () = assert!(offset_of!(FuseUringEntInOut, padding) == 20);
const _: () = assert!(offset_of!(FuseUringEntInOut, reserved) == 24);

/// Linux `struct fuse_uring_req_header` (`include/uapi/linux/fuse.h`, exact `288` bytes).
#[repr(C)]
#[derive(Clone, Copy)]
pub struct FuseUringReqHeader {
    /// Holds `struct fuse_in_header` (`40 B`) on fetch and `struct fuse_out_header` (`16 B`) on commit.
    pub in_out: [u8; FUSE_URING_IN_OUT_HEADER_SZ],
    /// Holds per-opcode input struct (`in_args[0]`, up to `128 B`) on fetch.
    pub op_in: [u8; FUSE_URING_OP_IN_OUT_SZ],
    /// Ring entry metadata (`commit_id` and `payload_sz`).
    pub ring_ent_in_out: FuseUringEntInOut,
}

impl Default for FuseUringReqHeader {
    fn default() -> Self {
        Self {
            in_out: [0u8; FUSE_URING_IN_OUT_HEADER_SZ],
            op_in: [0u8; FUSE_URING_OP_IN_OUT_SZ],
            ring_ent_in_out: FuseUringEntInOut::default(),
        }
    }
}

const _: () = assert!(size_of::<FuseUringReqHeader>() == 288);
const _: () = assert!(offset_of!(FuseUringReqHeader, in_out) == 0);
const _: () = assert!(offset_of!(FuseUringReqHeader, op_in) == 128);
const _: () = assert!(offset_of!(FuseUringReqHeader, ring_ent_in_out) == 256);

impl FuseUringReqHeader {
    /// Decodes the `40`-byte [`FuseWireInHeader`] placed in `self.in_out` by the kernel.
    pub fn read_in_header(&self) -> FuseWireInHeader {
        FuseWireInHeader::from_ne_slice(&self.in_out[..size_of::<FuseWireInHeader>()])
    }

    /// Writes `struct fuse_out_header` into `self.in_out` and updates `ring_ent_in_out.payload_sz`
    /// prior to submitting `FUSE_IO_URING_CMD_COMMIT_AND_FETCH`.
    pub fn write_reply_headers(&mut self, unique: u64, error: i32, payload_sz: u32) {
        let actual_payload_sz = if error != 0 { 0 } else { payload_sz };
        let out_hdr = FuseWireOutHeader {
            len: (size_of::<FuseWireOutHeader>() as u32).saturating_add(actual_payload_sz),
            error,
            unique,
        };
        let hdr_bytes = out_hdr.to_ne_bytes();
        self.in_out[..hdr_bytes.len()].copy_from_slice(&hdr_bytes);
        self.ring_ent_in_out.payload_sz = actual_payload_sz;
    }
}

/// Linux `struct fuse_uring_cmd_req` placed in the `80`-byte SQE128 command area (`24` bytes).
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FuseUringCmdReq {
    pub flags: u64,
    pub commit_id: u64,
    pub qid: u16,
    pub padding: [u8; 6],
}

const _: () = assert!(size_of::<FuseUringCmdReq>() == 24);
const _: () = assert!(size_of::<FuseUringCmdReq>() <= FUSE_URING_SQE_CMD_AREA_SZ);
const _: () = assert!(offset_of!(FuseUringCmdReq, flags) == 0);
const _: () = assert!(offset_of!(FuseUringCmdReq, commit_id) == 8);
const _: () = assert!(offset_of!(FuseUringCmdReq, qid) == 16);
const _: () = assert!(offset_of!(FuseUringCmdReq, padding) == 18);

impl FuseUringCmdReq {
    /// Builds a `FUSE_IO_URING_CMD_REGISTER` descriptor for queue `qid`.
    pub const fn register(qid: u16) -> Self {
        Self {
            flags: 0,
            commit_id: 0,
            qid,
            padding: [0u8; 6],
        }
    }

    /// Builds a `FUSE_IO_URING_CMD_COMMIT_AND_FETCH` descriptor for `(qid, commit_id)`.
    pub const fn commit_and_fetch(qid: u16, commit_id: u64) -> Self {
        Self {
            flags: 0,
            commit_id,
            qid,
            padding: [0u8; 6],
        }
    }

    /// Serializes this request into a fully zeroed `80`-byte `IORING_SETUP_SQE128` command buffer
    /// so recycled SQEs never leak non-zero bytes into kernel-checked reserved fields.
    pub fn to_sqe128_cmd_bytes(self) -> [u8; FUSE_URING_SQE_CMD_AREA_SZ] {
        let mut out = [0u8; FUSE_URING_SQE_CMD_AREA_SZ];
        out[0..8].copy_from_slice(&self.flags.to_ne_bytes());
        out[8..16].copy_from_slice(&self.commit_id.to_ne_bytes());
        out[16..18].copy_from_slice(&self.qid.to_ne_bytes());
        out[18..24].copy_from_slice(&self.padding);
        out
    }

    /// Deserializes a [`FuseUringCmdReq`] from an `80`-byte `SQE128` command buffer.
    pub fn from_sqe128_cmd_bytes(buf: &[u8; FUSE_URING_SQE_CMD_AREA_SZ]) -> Self {
        let mut padding = [0u8; 6];
        padding.copy_from_slice(&buf[18..24]);
        Self {
            flags: u64::from_ne_bytes(buf[0..8].try_into().expect("8B flags")),
            commit_id: u64::from_ne_bytes(buf[8..16].try_into().expect("8B commit_id")),
            qid: u16::from_ne_bytes(buf[16..18].try_into().expect("2B qid")),
            padding,
        }
    }
}

/// Linux `struct fuse_in_header` (`40` bytes).
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FuseWireInHeader {
    pub len: u32,
    pub opcode: u32,
    pub unique: u64,
    pub nodeid: u64,
    pub uid: u32,
    pub gid: u32,
    pub pid: u32,
    pub total_extlen: u16,
    pub padding: u16,
}

const _: () = assert!(size_of::<FuseWireInHeader>() == 40);

impl FuseWireInHeader {
    pub fn from_ne_slice(bytes: &[u8]) -> Self {
        assert!(bytes.len() >= size_of::<Self>());
        Self {
            len: u32::from_ne_bytes(bytes[0..4].try_into().unwrap()),
            opcode: u32::from_ne_bytes(bytes[4..8].try_into().unwrap()),
            unique: u64::from_ne_bytes(bytes[8..16].try_into().unwrap()),
            nodeid: u64::from_ne_bytes(bytes[16..24].try_into().unwrap()),
            uid: u32::from_ne_bytes(bytes[24..28].try_into().unwrap()),
            gid: u32::from_ne_bytes(bytes[28..32].try_into().unwrap()),
            pid: u32::from_ne_bytes(bytes[32..36].try_into().unwrap()),
            total_extlen: u16::from_ne_bytes(bytes[36..38].try_into().unwrap()),
            padding: u16::from_ne_bytes(bytes[38..40].try_into().unwrap()),
        }
    }

    pub fn to_ne_bytes(self) -> [u8; 40] {
        let mut out = [0u8; 40];
        out[0..4].copy_from_slice(&self.len.to_ne_bytes());
        out[4..8].copy_from_slice(&self.opcode.to_ne_bytes());
        out[8..16].copy_from_slice(&self.unique.to_ne_bytes());
        out[16..24].copy_from_slice(&self.nodeid.to_ne_bytes());
        out[24..28].copy_from_slice(&self.uid.to_ne_bytes());
        out[28..32].copy_from_slice(&self.gid.to_ne_bytes());
        out[32..36].copy_from_slice(&self.pid.to_ne_bytes());
        out[36..38].copy_from_slice(&self.total_extlen.to_ne_bytes());
        out[38..40].copy_from_slice(&self.padding.to_ne_bytes());
        out
    }
}

/// Linux `struct fuse_out_header` (`16` bytes).
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FuseWireOutHeader {
    pub len: u32,
    pub error: i32,
    pub unique: u64,
}

const _: () = assert!(size_of::<FuseWireOutHeader>() == 16);

impl FuseWireOutHeader {
    pub fn from_ne_slice(bytes: &[u8]) -> Self {
        assert!(bytes.len() >= size_of::<Self>());
        Self {
            len: u32::from_ne_bytes(bytes[0..4].try_into().unwrap()),
            error: i32::from_ne_bytes(bytes[4..8].try_into().unwrap()),
            unique: u64::from_ne_bytes(bytes[8..16].try_into().unwrap()),
        }
    }

    pub fn to_ne_bytes(self) -> [u8; 16] {
        let mut out = [0u8; 16];
        out[0..4].copy_from_slice(&self.len.to_ne_bytes());
        out[4..8].copy_from_slice(&self.error.to_ne_bytes());
        out[8..16].copy_from_slice(&self.unique.to_ne_bytes());
        out
    }
}

/// Linux `struct fuse_init_in` (`64` bytes when `FUSE_INIT_EXT` is set, `16` bytes legacy min).
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FuseWireInitIn {
    pub major: u32,
    pub minor: u32,
    pub max_readahead: u32,
    pub flags: u32,
    pub flags2: u32,
    pub unused: [u32; 11],
}

const _: () = assert!(size_of::<FuseWireInitIn>() == 64);

/// Linux `struct fuse_init_out` (`64` bytes).
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FuseWireInitOut {
    pub major: u32,
    pub minor: u32,
    pub max_readahead: u32,
    pub flags: u32,
    pub max_background: u16,
    pub congestion_threshold: u16,
    pub max_write: u32,
    pub time_gran: u32,
    pub max_pages: u16,
    pub map_alignment: u16,
    pub flags2: u32,
    pub max_stack_depth: u32,
    pub unused: [u32; 6],
}

const _: () = assert!(size_of::<FuseWireInitOut>() == 64);

impl FuseWireInitOut {
    pub fn to_ne_bytes(self) -> [u8; 64] {
        let mut out = [0u8; 64];
        out[0..4].copy_from_slice(&self.major.to_ne_bytes());
        out[4..8].copy_from_slice(&self.minor.to_ne_bytes());
        out[8..12].copy_from_slice(&self.max_readahead.to_ne_bytes());
        out[12..16].copy_from_slice(&self.flags.to_ne_bytes());
        out[16..18].copy_from_slice(&self.max_background.to_ne_bytes());
        out[18..20].copy_from_slice(&self.congestion_threshold.to_ne_bytes());
        out[20..24].copy_from_slice(&self.max_write.to_ne_bytes());
        out[24..28].copy_from_slice(&self.time_gran.to_ne_bytes());
        out[28..30].copy_from_slice(&self.max_pages.to_ne_bytes());
        out[30..32].copy_from_slice(&self.map_alignment.to_ne_bytes());
        out[32..36].copy_from_slice(&self.flags2.to_ne_bytes());
        out[36..40].copy_from_slice(&self.max_stack_depth.to_ne_bytes());
        for (idx, word) in self.unused.iter().enumerate() {
            let off = 40 + idx * 4;
            out[off..off + 4].copy_from_slice(&word.to_ne_bytes());
        }
        out
    }

    pub fn from_ne_slice(bytes: &[u8]) -> Self {
        assert!(bytes.len() >= size_of::<Self>());
        let mut unused = [0u32; 6];
        for (idx, slot) in unused.iter_mut().enumerate() {
            let off = 40 + idx * 4;
            *slot = u32::from_ne_bytes(bytes[off..off + 4].try_into().unwrap());
        }
        Self {
            major: u32::from_ne_bytes(bytes[0..4].try_into().unwrap()),
            minor: u32::from_ne_bytes(bytes[4..8].try_into().unwrap()),
            max_readahead: u32::from_ne_bytes(bytes[8..12].try_into().unwrap()),
            flags: u32::from_ne_bytes(bytes[12..16].try_into().unwrap()),
            max_background: u16::from_ne_bytes(bytes[16..18].try_into().unwrap()),
            congestion_threshold: u16::from_ne_bytes(bytes[18..20].try_into().unwrap()),
            max_write: u32::from_ne_bytes(bytes[20..24].try_into().unwrap()),
            time_gran: u32::from_ne_bytes(bytes[24..28].try_into().unwrap()),
            max_pages: u16::from_ne_bytes(bytes[28..30].try_into().unwrap()),
            map_alignment: u16::from_ne_bytes(bytes[30..32].try_into().unwrap()),
            flags2: u32::from_ne_bytes(bytes[32..36].try_into().unwrap()),
            max_stack_depth: u32::from_ne_bytes(bytes[36..40].try_into().unwrap()),
            unused,
        }
    }
}

/// Negotiated result of a successful `FUSE_OVER_IO_URING` `FUSE_INIT` handshake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuseUringNegotiatedInit {
    pub unique: u64,
    pub kernel_major: u32,
    pub kernel_minor: u32,
    /// Full 64-bit capability flags advertised by the kernel (`flags | (flags2 << 32)`).
    pub kernel_capable_flags: u64,
    /// Full 64-bit capability flags enabled in the `FUSE_INIT` reply (including `FUSE_INIT_EXT`
    /// and `FUSE_OVER_IO_URING`).
    pub negotiated_flags: u64,
    pub init_out: FuseWireInitOut,
    /// Minimum per-entry payload buffer length required by `fs/fuse/dev_uring.c:fuse_uring_create`
    /// (`max(FUSE_MIN_READ_BUFFER, max_write, max_pages * page_size)`, page-aligned).
    pub min_payload_sz: usize,
    /// Complete `[fuse_out_header (16B)][fuse_init_out (64B)]` reply frame to write to `/dev/fuse`.
    pub reply_frame: [u8; 80],
}

/// Outcome of evaluating a single `FUSE_INIT` request frame read from `/dev/fuse`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FuseUringInitStep {
    /// Kernel sent `major > 7`; write `reply_frame` and wait for the follow-up `7.x` `FUSE_INIT`.
    VersionDowngrade { unique: u64, reply_frame: [u8; 80] },
    /// Handshake succeeded with `FUSE_OVER_IO_URING` confirmed and echoed in `init_out.flags2`.
    Negotiated(FuseUringNegotiatedInit),
}

/// Computes the minimum payload buffer size required by `fs/fuse/dev_uring.c:fuse_uring_create`,
/// rounded up to `page_size`.
///
/// In `fs/fuse/inode.c:process_init_reply`, when `FUSE_MAX_PAGES` is not negotiated (`max_pages == 0`),
/// the kernel assigns `fc->max_pages = FUSE_DEFAULT_MAX_PAGES_PER_REQ` (`32`), so `ring->max_payload_sz`
/// is always at least `32 * PAGE_SIZE` unless `FUSE_MAX_PAGES` explicitly negotiated a smaller non-zero cap.
pub fn compute_fuse_uring_payload_size(
    max_write: usize,
    max_pages: usize,
    page_size: usize,
) -> usize {
    let ps = page_size.max(4096);
    let effective_pages = if max_pages == 0 {
        FUSE_DEFAULT_KERNEL_MAX_PAGES_PER_REQ as usize
    } else {
        max_pages
    };
    let pages_bytes = effective_pages.saturating_mul(ps);
    let raw = FUSE_MIN_READ_BUFFER_SZ.max(max_write).max(pages_bytes);
    let rem = raw % ps;
    if rem == 0 {
        raw
    } else {
        raw.saturating_add(ps - rem)
    }
}

/// Computes the exact byte length of `in_args[0]` (`op_in`) inside [`FuseUringReqHeader`] from
/// `in_hdr.len` and `ring_ent_in_out.payload_sz` (`fs/fuse/dev.c:fuse_send_one` + `dev_uring.c`).
pub fn op_in_byte_len(in_hdr: &FuseWireInHeader, payload_sz: u32) -> Result<usize> {
    let total_len = in_hdr.len as usize;
    let after_hdr = total_len
        .checked_sub(size_of::<FuseWireInHeader>())
        .ok_or_else(|| {
            ZulufsError::Codec(format!(
                "FUSE_URING in_header.len ({total_len}) < sizeof(fuse_in_header)"
            ))
        })?;
    let op_len = after_hdr.checked_sub(payload_sz as usize).ok_or_else(|| {
        ZulufsError::Codec(format!(
            "FUSE_URING payload_sz ({payload_sz}) exceeds in_header body ({after_hdr})"
        ))
    })?;
    if op_len > FUSE_URING_OP_IN_OUT_SZ {
        return Err(ZulufsError::Codec(format!(
            "FUSE_URING op_in length ({op_len}) exceeds FUSE_URING_OP_IN_OUT_SZ ({FUSE_URING_OP_IN_OUT_SZ})"
        )));
    }
    Ok(op_len)
}

/// Normalizes an OS error number into a negative FUSE reply `oh.error` guaranteed to pass
/// `fs/fuse/dev_uring.c:fuse_uring_out_header_has_err()` (`-511..=-1`), safely handling extreme
/// values such as `i32::MIN` without signed negation overflow.
pub fn normalize_fuse_reply_errno(raw_errno: Option<i32>) -> i32 {
    match raw_errno {
        Some(code) if (1..LINUX_ERESTARTSYS).contains(&code) => -code,
        Some(code) if (-LINUX_ERESTARTSYS + 1..=-1).contains(&code) => code,
        _ => -libc::EIO,
    }
}

/// Converts any [`io::Error`] (whether OS-errno-backed or synthetic [`io::ErrorKind`]-only) into a
/// negative FUSE reply `oh.error` guaranteed to pass `fuse_uring_out_header_has_err()`.
pub fn io_error_to_fuse_reply_errno(err: &io::Error) -> i32 {
    let raw = err.raw_os_error().or_else(|| match err.kind() {
        io::ErrorKind::NotFound => Some(libc::ENOENT),
        io::ErrorKind::PermissionDenied => Some(libc::EACCES),
        io::ErrorKind::AlreadyExists => Some(libc::EEXIST),
        io::ErrorKind::InvalidInput | io::ErrorKind::InvalidData => Some(libc::EINVAL),
        io::ErrorKind::WouldBlock => Some(libc::EAGAIN),
        io::ErrorKind::TimedOut => Some(libc::ETIMEDOUT),
        io::ErrorKind::Interrupted => Some(libc::EINTR),
        io::ErrorKind::Unsupported => Some(libc::ENOSYS),
        io::ErrorKind::DirectoryNotEmpty => Some(libc::ENOTEMPTY),
        io::ErrorKind::IsADirectory => Some(libc::EISDIR),
        io::ErrorKind::NotADirectory => Some(libc::ENOTDIR),
        io::ErrorKind::ReadOnlyFilesystem => Some(libc::EROFS),
        io::ErrorKind::StorageFull => Some(libc::ENOSPC),
        io::ErrorKind::FileTooLarge => Some(libc::EFBIG),
        io::ErrorKind::CrossesDevices => Some(libc::EXDEV),
        _ => None,
    });
    normalize_fuse_reply_errno(raw)
}

fn encode_init_reply_frame(unique: u64, init_out: FuseWireInitOut) -> [u8; 80] {
    let mut frame = [0u8; 80];
    let hdr = FuseWireOutHeader {
        len: 80,
        error: 0,
        unique,
    };
    frame[0..16].copy_from_slice(&hdr.to_ne_bytes());
    frame[16..80].copy_from_slice(&init_out.to_ne_bytes());
    frame
}

fn encode_error_reply_frame(unique: u64, neg_errno: i32) -> [u8; 16] {
    let hdr = FuseWireOutHeader {
        len: 16,
        error: neg_errno,
        unique,
    };
    hdr.to_ne_bytes()
}

/// Evaluates a raw `/dev/fuse` `FUSE_INIT` request frame and negotiates `FUSE_OVER_IO_URING`.
///
/// Fails fast with [`ZulufsError::UnsupportedOperation`] if the host kernel does not advertise
/// `FUSE_INIT_EXT` + `FUSE_OVER_IO_URING` in `init_in.flags2` (e.g. `CONFIG_FUSE_IO_URING=n` or
/// `/sys/module/fuse/parameters/enable_uring=N`), preventing any silent fallback to `/dev/fuse`.
pub fn negotiate_fuse_uring_init(
    frame: &[u8],
    wanted_fs_flags64: u64,
    page_size: usize,
) -> Result<FuseUringInitStep> {
    if frame.len() < size_of::<FuseWireInHeader>() + 16 {
        return Err(ZulufsError::Codec(format!(
            "FUSE_INIT frame too short: {} B (need >= 56 B)",
            frame.len()
        )));
    }
    let in_hdr = FuseWireInHeader::from_ne_slice(&frame[..40]);
    if (in_hdr.len as usize) > frame.len() || (in_hdr.len as usize) < 56 {
        return Err(ZulufsError::Codec(format!(
            "FUSE_INIT header length mismatch: hdr.len={} frame.len={}",
            in_hdr.len,
            frame.len()
        )));
    }
    if in_hdr.opcode != FUSE_OPCODE_INIT {
        return Err(ZulufsError::Codec(format!(
            "expected FUSE_INIT (opcode {FUSE_OPCODE_INIT}), received opcode {}",
            in_hdr.opcode
        )));
    }
    if in_hdr.unique == 0 {
        return Err(ZulufsError::Codec(
            "FUSE_INIT header has invalid unique=0 (reserved for kernel notifications)".into(),
        ));
    }

    let body = &frame[40..in_hdr.len as usize];
    let major = u32::from_ne_bytes(body[0..4].try_into().unwrap());
    let minor = u32::from_ne_bytes(body[4..8].try_into().unwrap());
    let max_readahead = u32::from_ne_bytes(body[8..12].try_into().unwrap());
    let flags_lo = u32::from_ne_bytes(body[12..16].try_into().unwrap());

    if major < FUSE_KERNEL_VERSION_MAJOR {
        return Err(ZulufsError::UnsupportedOperation(format!(
            "unsupported FUSE kernel protocol major version {major}.{minor} (require >= 7.42)"
        )));
    }
    if major > FUSE_KERNEL_VERSION_MAJOR {
        let downgrade = FuseWireInitOut {
            major: FUSE_KERNEL_VERSION_MAJOR,
            minor: FUSE_URING_KERNEL_MINOR_VERSION,
            ..FuseWireInitOut::default()
        };
        return Ok(FuseUringInitStep::VersionDowngrade {
            unique: in_hdr.unique,
            reply_frame: encode_init_reply_frame(in_hdr.unique, downgrade),
        });
    }
    if minor < FUSE_URING_KERNEL_MINOR_VERSION {
        return Err(ZulufsError::UnsupportedOperation(format!(
            "--fuse-uring rejected: kernel FUSE_INIT protocol {major}.{minor} is older than 7.{FUSE_URING_KERNEL_MINOR_VERSION} required for FUSE_OVER_IO_URING"
        )));
    }

    if (flags_lo & FUSE_INIT_EXT_FLAG) == 0 || body.len() < 20 {
        return Err(ZulufsError::UnsupportedOperation(format!(
            "--fuse-uring rejected: kernel FUSE_INIT ({major}.{minor}) did not set FUSE_INIT_EXT"
        )));
    }

    let flags2 = u32::from_ne_bytes(body[16..20].try_into().unwrap());
    if (flags2 & FUSE_OVER_IO_URING_FLAGS2) == 0 {
        return Err(ZulufsError::UnsupportedOperation(format!(
            "--fuse-uring rejected: host kernel FUSE_INIT ({major}.{minor}, flags2=0x{flags2:08x}) did not advertise FUSE_OVER_IO_URING (ensure CONFIG_FUSE_IO_URING=y and /sys/module/fuse/parameters/enable_uring=Y)"
        )));
    }

    let kernel_capable = (flags_lo as u64) | ((flags2 as u64) << 32);
    let enabled_fs = kernel_capable & wanted_fs_flags64;
    let negotiated_flags = enabled_fs | (FUSE_INIT_EXT_FLAG as u64) | FUSE_OVER_IO_URING_BIT;

    let ps = page_size.max(4096);
    let max_req_bytes_u32 = (FUSE_URING_DEFAULT_MAX_PAGES as usize)
        .saturating_mul(ps)
        .min(u32::MAX as usize) as u32;
    let mut max_write = (FUSE_MIN_READ_BUFFER_SZ - FUSE_BUFFER_HEADER_SZ) as u32;
    let mut max_pages = 0u16;
    if (enabled_fs & FUSE_CAP_BIG_WRITES) != 0 {
        max_write = max_req_bytes_u32;
    }
    if (enabled_fs & FUSE_CAP_MAX_PAGES) != 0 {
        max_pages = FUSE_URING_DEFAULT_MAX_PAGES;
        max_write = max_req_bytes_u32;
    }

    let init_out = FuseWireInitOut {
        major: FUSE_KERNEL_VERSION_MAJOR,
        minor: minor.min(FUSE_URING_KERNEL_MINOR_VERSION),
        max_readahead,
        flags: negotiated_flags as u32,
        max_background: u16::MAX,
        congestion_threshold: (u16::MAX / 4) * 3,
        max_write,
        time_gran: 1,
        max_pages,
        map_alignment: 0,
        flags2: (negotiated_flags >> 32) as u32,
        max_stack_depth: 0,
        unused: [0u32; 6],
    };
    debug_assert_ne!(init_out.flags & FUSE_INIT_EXT_FLAG, 0);
    debug_assert_ne!(init_out.flags2 & FUSE_OVER_IO_URING_FLAGS2, 0);

    let min_payload_sz =
        compute_fuse_uring_payload_size(max_write as usize, max_pages as usize, ps);
    let reply_frame = encode_init_reply_frame(in_hdr.unique, init_out);

    Ok(FuseUringInitStep::Negotiated(FuseUringNegotiatedInit {
        unique: in_hdr.unique,
        kernel_major: major,
        kernel_minor: minor,
        kernel_capable_flags: kernel_capable,
        negotiated_flags,
        init_out,
        min_payload_sz,
        reply_frame,
    }))
}

#[cfg(unix)]
fn poll_fd_ready(raw_fd: libc::c_int, events: libc::c_short, deadline: Instant) -> Result<()> {
    loop {
        let now = Instant::now();
        if now >= deadline {
            return Err(ZulufsError::Io(io::Error::new(
                io::ErrorKind::TimedOut,
                "timed out waiting for FUSE_INIT on /dev/fuse",
            )));
        }
        let rem_ms = (deadline - now).as_millis().clamp(1, i32::MAX as u128) as libc::c_int;
        let mut pfd = libc::pollfd {
            fd: raw_fd,
            events,
            revents: 0,
        };
        // SAFETY: `pfd` is a valid single-element stack `pollfd` slice.
        let rc = unsafe { libc::poll(&mut pfd, 1, rem_ms) };
        if rc > 0 {
            if (pfd.revents & libc::POLLNVAL) != 0 {
                return Err(ZulufsError::Io(io::Error::from_raw_os_error(libc::EBADF)));
            }
            if (events & libc::POLLOUT) != 0
                && (pfd.revents & (libc::POLLERR | libc::POLLHUP)) != 0
                && (pfd.revents & libc::POLLOUT) == 0
            {
                return Err(ZulufsError::Io(io::Error::from_raw_os_error(libc::EPIPE)));
            }
            return Ok(());
        }
        if rc == 0 {
            return Err(ZulufsError::Io(io::Error::new(
                io::ErrorKind::TimedOut,
                "timed out waiting for FUSE_INIT on /dev/fuse",
            )));
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(ZulufsError::Io(err));
    }
}

#[cfg(unix)]
fn read_fuse_packet(raw_fd: libc::c_int, buf: &mut [u8], deadline: Instant) -> Result<usize> {
    loop {
        // SAFETY: `buf` is a valid mutable slice owned by caller and `raw_fd` is open.
        let rc = unsafe { libc::read(raw_fd, buf.as_mut_ptr().cast::<libc::c_void>(), buf.len()) };
        if rc > 0 {
            return Ok(rc as usize);
        }
        if rc == 0 {
            return Err(ZulufsError::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "unexpected EOF on /dev/fuse while awaiting FUSE_INIT",
            )));
        }
        let err = io::Error::last_os_error();
        // `fs/fuse/dev.c:fuse_dev_do_read` returns `ENOENT` when a queued operation was interrupted
        // during dequeue; callers must retry `read()`.
        if err.raw_os_error() == Some(libc::ENOENT) {
            continue;
        }
        match err.kind() {
            io::ErrorKind::Interrupted => continue,
            io::ErrorKind::WouldBlock => {
                poll_fd_ready(raw_fd, libc::POLLIN, deadline)?;
            }
            _ => return Err(ZulufsError::Io(err)),
        }
    }
}

#[cfg(unix)]
fn write_fuse_packet(raw_fd: libc::c_int, frame: &[u8], deadline: Instant) -> Result<()> {
    loop {
        // SAFETY: `frame` is a valid byte slice and FUSE device replies must be single atomic writes.
        let rc = unsafe { libc::write(raw_fd, frame.as_ptr().cast::<libc::c_void>(), frame.len()) };
        if rc >= 0 {
            if (rc as usize) != frame.len() {
                return Err(ZulufsError::Io(io::Error::new(
                    io::ErrorKind::WriteZero,
                    format!(
                        "short FUSE_INIT write on /dev/fuse: wrote {rc} of {} B",
                        frame.len()
                    ),
                )));
            }
            return Ok(());
        }
        let err = io::Error::last_os_error();
        match err.kind() {
            io::ErrorKind::Interrupted => continue,
            io::ErrorKind::WouldBlock => {
                poll_fd_ready(raw_fd, libc::POLLOUT, deadline)?;
            }
            _ => return Err(ZulufsError::Io(err)),
        }
    }
}

/// Executes the initial `FUSE_INIT` handshake over an open `/dev/fuse` file descriptor (blocking
/// or `O_NONBLOCK`), negotiating `FUSE_OVER_IO_URING` (`init_out.flags2`).
///
/// If the kernel omits `FUSE_OVER_IO_URING` (e.g. `CONFIG_FUSE_IO_URING=n` or `enable_uring=N`)
/// or presents an incompatible protocol major version, writes an explicit negative error reply
/// (`-EOPNOTSUPP` / `-EPROTO`) to unblock the kernel mount waiter cleanly and fails fast.
#[cfg(unix)]
pub fn complete_fuse_uring_init_fd(
    raw_fd: libc::c_int,
    wanted_fs_flags64: u64,
    page_size: usize,
    timeout: Duration,
) -> Result<FuseUringNegotiatedInit> {
    let deadline = Instant::now() + timeout;
    let ps = page_size.max(4096);
    let read_buf_len = (FUSE_URING_DEFAULT_MAX_PAGES as usize)
        .saturating_mul(ps)
        .saturating_add(FUSE_BUFFER_HEADER_SZ)
        .max(FUSE_MIN_READ_BUFFER_SZ + FUSE_BUFFER_HEADER_SZ);
    let mut buf = vec![0u8; read_buf_len];

    // Allow at most 2 rounds: optional `major > 7` version downgrade followed by `7.x` FUSE_INIT.
    for round in 0..2 {
        let n = read_fuse_packet(raw_fd, &mut buf, deadline)?;
        let maybe_unique = (n >= size_of::<FuseWireInHeader>())
            .then(|| FuseWireInHeader::from_ne_slice(&buf[..40]).unique)
            .filter(|&u| u != 0);

        match negotiate_fuse_uring_init(&buf[..n], wanted_fs_flags64, ps) {
            Ok(FuseUringInitStep::VersionDowngrade { reply_frame, .. }) if round == 0 => {
                write_fuse_packet(raw_fd, &reply_frame, deadline)?;
            }
            Ok(FuseUringInitStep::VersionDowngrade { unique, .. }) => {
                let err_reply = encode_error_reply_frame(unique, -libc::EPROTO);
                let _ = write_fuse_packet(raw_fd, &err_reply, deadline);
                return Err(ZulufsError::UnsupportedOperation(
                    "kernel repeated major > 7 FUSE_INIT after version downgrade".into(),
                ));
            }
            Ok(FuseUringInitStep::Negotiated(neg)) => {
                write_fuse_packet(raw_fd, &neg.reply_frame, deadline)?;
                return Ok(neg);
            }
            Err(err) => {
                if let Some(unique) = maybe_unique {
                    let errno = match &err {
                        ZulufsError::UnsupportedOperation(msg) if msg.contains("major version") => {
                            -libc::EPROTO
                        }
                        ZulufsError::UnsupportedOperation(_) => -libc::EOPNOTSUPP,
                        _ => -libc::EINVAL,
                    };
                    let err_reply = encode_error_reply_frame(unique, errno);
                    let _ = write_fuse_packet(raw_fd, &err_reply, deadline);
                }
                return Err(err);
            }
        }
    }

    Err(ZulufsError::Codec(
        "FUSE_INIT handshake exceeded maximum negotiation rounds".into(),
    ))
}

/// Parses a Linux cpumask range string (such as `/sys/devices/system/cpu/possible`, e.g.
/// `"0-15\n"`, `"0"`, or `"0-3,8-11"`) into the exact total CPU count (`num_possible_cpus()`).
///
/// Requires strictly ascending, disjoint CPU intervals matching the Linux kernel `%*pbl` bitmap
/// formatter so duplicate or overlapping ranges cannot inflate `nr_queues`.
pub fn parse_possible_cpu_count(spec: &str) -> Option<usize> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut total: usize = 0;
    let mut prev_end: Option<usize> = None;
    for segment in trimmed.split(',') {
        let seg = segment.trim();
        if seg.is_empty() {
            return None;
        }
        let (start, end) = if let Some((start_s, end_s)) = seg.split_once('-') {
            let start = start_s.trim().parse::<usize>().ok()?;
            let end = end_s.trim().parse::<usize>().ok()?;
            if end < start {
                return None;
            }
            (start, end)
        } else {
            let single = seg.parse::<usize>().ok()?;
            (single, single)
        };
        if let Some(prev) = prev_end
            && start <= prev
        {
            return None;
        }
        let count = end.checked_sub(start)?.checked_add(1)?;
        total = total.checked_add(count)?;
        prev_end = Some(end);
    }
    (total > 0).then_some(total)
}

/// Detects the exact per-CPU queue count required by `fs/fuse/dev_uring.c` (`num_possible_cpus()`).
pub fn detect_fuse_uring_queue_count() -> usize {
    #[cfg(target_os = "linux")]
    {
        if let Ok(raw) = std::fs::read_to_string("/sys/devices/system/cpu/possible")
            && let Some(n) = parse_possible_cpu_count(&raw)
        {
            return n;
        }
        // SAFETY: `sysconf(_SC_NPROCESSORS_CONF)` is a thread-safe POSIX query.
        let n = unsafe { libc::sysconf(libc::_SC_NPROCESSORS_CONF) };
        if n > 0 {
            return n as usize;
        }
    }
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
}
