//! Native Linux `6.14+` (`FUSE 7.42`) `FUSE_OVER_IO_URING` per-CPU transport driver
//! (`fs/fuse/dev_uring.c`, `ADR-0004`, `ADR-0007`).
//!
//! Bypasses `fuse-backend-rs`'s `/dev/fuse` `read`/`write` worker loop while dispatching all VFS
//! requests directly into [`ZulufsFuseFs`]:
//! 1. Mounts `/dev/fuse` via `FuseSession` and completes the initial `FUSE_INIT` handshake,
//!    verifying that the host kernel advertises `FUSE_INIT_EXT` + `FUSE_OVER_IO_URING` and
//!    echoing `FUSE_OVER_IO_URING` in `init_out.flags2` (failing fast and unmounting immediately
//!    if `CONFIG_FUSE_IO_URING=n` or `/sys/module/fuse/parameters/enable_uring=N`).
//! 2. Spawns `num_possible_cpus()` per-CPU `io_uring` (`IORING_SETUP_SQE128`) threads so kernel
//!    `is_ring_ready()` transitions `fc->ring->ready = true` without starving `fc->blocked_waitq`.
//! 3. Registers `/dev/fuse` as fixed file slot `0` and page-aligned `[header, payload]` arenas
//!    with each ring (`register_buffers` when `RLIMIT_MEMLOCK` permits), issuing
//!    `IORING_OP_URING_CMD` (`FUSE_IO_URING_CMD_REGISTER` and `FUSE_IO_URING_CMD_COMMIT_AND_FETCH`).
//! 4. Drains legacy `/dev/fuse` `FUSE_FORGET` / `FUSE_BATCH_FORGET` / `FUSE_INTERRUPT` frames on a
//!    poll-woken auxiliary thread (`fs/fuse/dev_uring.c:fuse_io_uring_ops.send_forget`) and drives
//!    positive `FUSE_NOTIFY_INVAL_*` invalidations through [`KernelFuseNotifier`].

use std::ffi::CStr;
use std::io::{self, Write};
use std::mem::{ManuallyDrop, size_of};
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::path::Path;
use std::ptr::{self, NonNull};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread::JoinHandle;

use fuse_backend_rs::abi::fuse_abi::{
    AccessIn, Attr, AttrOut, BatchForgetIn, BmapIn, BmapOut, CreateIn, Dirent, EntryOut, FATTR_FH,
    FSYNC_FDATASYNC, FallocateIn, FlushIn, ForgetIn, ForgetOne, FsOptions, FsyncIn, GETATTR_FH,
    GetattrIn, GetxattrIn, GetxattrOut, IoctlIn, IoctlOut, Kstatfs, LinkIn, LkIn, LkOut, LseekIn,
    LseekOut, MkdirIn, MknodIn, Opcode, OpenIn, OpenOut, PollIn, PollOut, READ_LOCKOWNER,
    RELEASE_FLOCK_UNLOCK, RELEASE_FLUSH, ReadIn, ReleaseIn, Rename2In, RenameIn, SetattrIn,
    SetattrValid, SetxattrIn, WriteIn, WriteOut, stat64,
};
use fuse_backend_rs::api::filesystem::{
    Context, DirEntry as FuseDirEntry, Entry, FileSystem, GetxattrReply, IoctlData, ListxattrReply,
    ZeroCopyWriter,
};
use fuse_backend_rs::api::server::Server;
use fuse_backend_rs::file_buf::FileVolatileSlice;
use fuse_backend_rs::file_traits::FileReadWriteVolatile;
use fuse_backend_rs::transport::{FuseBuf, FuseDevWriter, FuseSession, Reader};
use io_uring::{IoUring, cqueue, opcode, squeue, types};
use tokio::runtime::Handle;
use zulufs_client::FuseInvalidator;
use zulufs_common::{Result, ZulufsError};

use crate::fuse_backend::{FuseMountHandle, KernelFuseNotifier, ZulufsFuseFs};
use crate::uring_proto::{
    FUSE_BUFFER_HEADER_SZ, FUSE_OPCODE_BATCH_FORGET, FUSE_OPCODE_DESTROY, FUSE_OPCODE_FORGET,
    FUSE_OPCODE_INIT, FUSE_OPCODE_INTERRUPT, FUSE_URING_IOV_SEGS, FUSE_URING_OP_IN_OUT_SZ,
    FuseUringCmd, FuseUringCmdReq, FuseUringConfig, FuseUringReqHeader, FuseWireInHeader,
    complete_fuse_uring_init_fd, detect_fuse_uring_queue_count, io_error_to_fuse_reply_errno,
    op_in_byte_len,
};
use crate::vfs_ops::ZulufsVfs;

/// Reserved `io_uring` `user_data` sentinel for the per-queue shutdown `eventfd` `PollAdd` SQE.
const USER_DATA_WAKE_EVENTFD: u64 = u64::MAX;

/// Maximum `io_uring_enter` retry attempts when the kernel returns transient `-EAGAIN`.
const URING_SUBMIT_MAX_EAGAIN_RETRIES: u32 = 100;

/// Desired FUSE capability flags advertised by [`ZulufsFuseFs`].
pub(crate) fn zulufs_wanted_fs_options() -> FsOptions {
    FsOptions::ASYNC_READ
        | FsOptions::BIG_WRITES
        | FsOptions::MAX_PAGES
        | FsOptions::PARALLEL_DIROPS
        | FsOptions::DO_READDIRPLUS
        | FsOptions::READDIRPLUS_AUTO
        | FsOptions::FLOCK_LOCKS
        | FsOptions::POSIX_LOCKS
}

fn host_page_size() -> usize {
    // SAFETY: `sysconf(_SC_PAGESIZE)` is a thread-safe POSIX query.
    let ps = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if ps > 0 { ps as usize } else { 4096 }
}

fn round_up_page(val: usize, page_size: usize) -> usize {
    let ps = page_size.max(4096);
    let rem = val % ps;
    if rem == 0 {
        val
    } else {
        val.saturating_add(ps - rem)
    }
}

/// Non-blocking Linux `eventfd` used to wake per-CPU `io_uring` threads and the `FORGET` drainer.
pub(crate) struct EventFd {
    fd: RawFd,
}

impl EventFd {
    fn new() -> Result<Self> {
        // SAFETY: `eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)` creates a fresh owned kernel descriptor.
        let fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if fd < 0 {
            return Err(ZulufsError::Io(io::Error::last_os_error()));
        }
        Ok(Self { fd })
    }

    #[inline]
    fn as_raw_fd(&self) -> RawFd {
        self.fd
    }

    fn signal(&self) {
        let val: u64 = 1;
        // SAFETY: `self.fd` is a valid non-blocking eventfd; `EAGAIN` means counter is already > 0.
        let _ = unsafe {
            libc::write(
                self.fd,
                (&val as *const u64).cast::<libc::c_void>(),
                size_of::<u64>(),
            )
        };
    }

    fn drain(&self) {
        let mut val: u64 = 0;
        // SAFETY: Reading 8 bytes from a live non-blocking eventfd resets its counter.
        let _ = unsafe {
            libc::read(
                self.fd,
                (&mut val as *mut u64).cast::<libc::c_void>(),
                size_of::<u64>(),
            )
        };
    }
}

impl Drop for EventFd {
    fn drop(&mut self) {
        // SAFETY: `self.fd` is uniquely owned by `EventFd`.
        unsafe {
            let _ = libc::close(self.fd);
        }
    }
}

/// Contiguous anonymous `mmap` region backing all `[FuseUringReqHeader, payload]` slots of one
/// per-CPU `io_uring` queue so the entire queue arena can be registered as fixed buffer slot `0`.
struct PageAlignedArena {
    ptr: NonNull<u8>,
    len: usize,
}

impl PageAlignedArena {
    fn allocate(len: usize, page_size: usize) -> Result<Self> {
        let ps = page_size.max(4096);
        let aligned_len = round_up_page(len.max(ps), ps);
        // SAFETY: Anonymous `MAP_PRIVATE | MAP_ANONYMOUS` mapping with page-aligned non-zero length.
        let raw = unsafe {
            libc::mmap(
                ptr::null_mut(),
                aligned_len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if raw == libc::MAP_FAILED {
            return Err(ZulufsError::Io(io::Error::last_os_error()));
        }
        let ptr = NonNull::new(raw.cast::<u8>()).ok_or_else(|| {
            ZulufsError::Io(io::Error::other("mmap returned unexpected null pointer"))
        })?;
        // Pre-fault every page on the pinned per-CPU queue thread (first-touch NUMA-local
        // allocation, matching `libfuse:alloc_local` `MADV_POPULATE_WRITE`) so `copy_to_user`
        // inside `fuse_uring_send_in_task` never faults on unpopulated PTEs even when
        // `RLIMIT_MEMLOCK` skips `register_buffers`.
        let mut off = 0usize;
        while off < aligned_len {
            // SAFETY: `off < aligned_len` lies strictly within the writable anonymous `mmap`.
            unsafe {
                ptr::write_volatile(ptr.as_ptr().add(off), 0u8);
            }
            off += ps;
        }
        Ok(Self {
            ptr,
            len: aligned_len,
        })
    }

    fn as_iovec(&self) -> libc::iovec {
        libc::iovec {
            iov_base: self.ptr.as_ptr().cast::<libc::c_void>(),
            iov_len: self.len,
        }
    }
}

impl Drop for PageAlignedArena {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` and `self.len` come from `libc::mmap` in `allocate` and are unmapped
        // only after the queue's `IoUring` has been dropped.
        unsafe {
            let _ = libc::munmap(self.ptr.as_ptr().cast::<libc::c_void>(), self.len);
        }
    }
}

struct QueueEntrySlot {
    iov: [libc::iovec; 2],
    header_ptr: *mut FuseUringReqHeader,
    payload_ptr: *mut u8,
    payload_cap: usize,
    last_cmd: FuseUringCmd,
    last_commit_id: u64,
}

/// Best-effort pins the current per-CPU `FUSE_URING` worker thread to `qid` (`sched_setaffinity`).
/// Non-fatal when running inside a restricted Kubernetes `cpuset` cgroup (`libfuse_uring.c`).
fn try_pin_uring_thread_to_cpu(qid: usize) {
    if qid >= (size_of::<libc::cpu_set_t>() * 8) {
        return;
    }
    // SAFETY: `cpu_set_t` is zeroed and manipulated via `CPU_ZERO`/`CPU_SET` before `sched_setaffinity`.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut set);
        libc::CPU_SET(qid, &mut set);
        if libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set) != 0 {
            tracing::debug!(
                qid,
                error = %io::Error::last_os_error(),
                "best-effort sched_setaffinity skipped for FUSE_URING queue thread"
            );
        }
    }
}

struct SliceZcWriter<'a> {
    buf: &'a mut [u8],
    pos: usize,
}

impl<'a> SliceZcWriter<'a> {
    fn new(buf: &'a mut [u8]) -> Self {
        Self { buf, pos: 0 }
    }
}

impl Write for SliceZcWriter<'_> {
    fn write(&mut self, src: &[u8]) -> io::Result<usize> {
        let avail = self.buf.len() - self.pos;
        if src.len() > avail {
            return Err(io::Error::from_raw_os_error(libc::ENOMEM));
        }
        self.buf[self.pos..self.pos + src.len()].copy_from_slice(src);
        self.pos += src.len();
        Ok(src.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl ZeroCopyWriter for SliceZcWriter<'_> {
    fn write_from(
        &mut self,
        f: &mut dyn FileReadWriteVolatile,
        count: usize,
        off: u64,
    ) -> io::Result<usize> {
        let avail = self.buf.len() - self.pos;
        let to_read = count.min(avail);
        if to_read == 0 {
            return Ok(0);
        }
        let dst = &mut self.buf[self.pos..self.pos + to_read];
        // SAFETY: `dst` is uniquely borrowed for the duration of `read_at_volatile`.
        let slice = unsafe { FileVolatileSlice::from_mut_slice(dst) };
        let read_n = f.read_at_volatile(slice, off)?;
        if read_n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "unexpected EOF in SliceZcWriter::write_from",
            ));
        }
        self.pos += read_n;
        Ok(read_n)
    }

    fn available_bytes(&self) -> usize {
        self.buf.len() - self.pos
    }
}

fn read_op_in<T: Copy>(op_in: &[u8; FUSE_URING_OP_IN_OUT_SZ], op_in_len: usize) -> io::Result<T> {
    if op_in_len < size_of::<T>() {
        return Err(io::Error::from_raw_os_error(libc::EINVAL));
    }
    // SAFETY: `op_in_len >= size_of::<T>()` within the 128-byte `op_in` buffer and `T` is a plain
    // `#[repr(C)]` FUSE ABI POD struct; `read_unaligned` avoids alignment assumptions.
    Ok(unsafe { ptr::read_unaligned(op_in.as_ptr().cast::<T>()) })
}

fn write_pod<T: Copy>(dst: &mut [u8], val: &T) -> io::Result<usize> {
    let n = size_of::<T>();
    if dst.len() < n {
        return Err(io::Error::from_raw_os_error(libc::ENOMEM));
    }
    // SAFETY: `val` is a `#[repr(C)]` FUSE ABI POD value of `n` bytes and `dst` has `>= n` bytes.
    unsafe {
        ptr::copy_nonoverlapping((val as *const T).cast::<u8>(), dst.as_mut_ptr(), n);
    }
    Ok(n)
}

fn extract_cstr(buf: &[u8]) -> io::Result<&CStr> {
    CStr::from_bytes_until_nul(buf).map_err(|_| io::Error::from_raw_os_error(libc::EINVAL))
}

fn extract_two_cstrs(buf: &[u8]) -> io::Result<(&CStr, &CStr)> {
    let first = extract_cstr(buf)?;
    let rest = &buf[first.to_bytes_with_nul().len()..];
    let second = extract_cstr(rest)?;
    Ok((first, second))
}

fn append_aligned_dirent(
    dst: &mut [u8],
    cursor: &mut usize,
    max_bytes: usize,
    d: FuseDirEntry<'_>,
    plus_entry: Option<Entry>,
) -> io::Result<usize> {
    if d.name.len() > u32::MAX as usize {
        return Err(io::Error::from_raw_os_error(libc::EOVERFLOW));
    }
    let dirent_len = size_of::<Dirent>()
        .checked_add(d.name.len())
        .ok_or_else(|| io::Error::from_raw_os_error(libc::EOVERFLOW))?;
    let padded_dirent_len = dirent_len
        .checked_add(7)
        .map(|l| l & !7)
        .ok_or_else(|| io::Error::from_raw_os_error(libc::EOVERFLOW))?;
    let total_len = if plus_entry.is_some() {
        size_of::<EntryOut>()
            .checked_add(padded_dirent_len)
            .ok_or_else(|| io::Error::from_raw_os_error(libc::EOVERFLOW))?
    } else {
        padded_dirent_len
    };

    let limit = max_bytes.min(dst.len());
    if limit.saturating_sub(*cursor) < total_len {
        return Ok(0);
    }

    let mut off = *cursor;
    if let Some(entry) = plus_entry {
        let entry_out = EntryOut::from(entry);
        off += write_pod(&mut dst[off..], &entry_out)?;
    }
    let dirent = Dirent {
        ino: d.ino,
        off: d.offset,
        namelen: d.name.len() as u32,
        type_: d.type_,
    };
    off += write_pod(&mut dst[off..], &dirent)?;
    dst[off..off + d.name.len()].copy_from_slice(d.name);
    off += d.name.len();
    let pad = padded_dirent_len - dirent_len;
    if pad > 0 {
        dst[off..off + pad].fill(0);
        off += pad;
    }
    *cursor = off;
    Ok(total_len)
}

fn dispatch_fs_opcode(
    fs: &ZulufsFuseFs,
    in_hdr: &FuseWireInHeader,
    op_in: &[u8; FUSE_URING_OP_IN_OUT_SZ],
    op_in_len: usize,
    req_payload_len: usize,
    payload: &mut [u8],
) -> io::Result<usize> {
    let mut ctx = Context {
        uid: in_hdr.uid,
        gid: in_hdr.gid,
        pid: in_hdr.pid as libc::pid_t,
    };
    fs.id_remap(&mut ctx)?;
    let nodeid = in_hdr.nodeid;

    match in_hdr.opcode {
        x if x == Opcode::Lookup as u32 => {
            let entry = {
                let name = extract_cstr(&payload[..req_payload_len])?;
                fs.lookup(&ctx, nodeid, name)?
            };
            write_pod(payload, &EntryOut::from(entry))
        }
        FUSE_OPCODE_FORGET => {
            let arg: ForgetIn = read_op_in(op_in, op_in_len)?;
            fs.forget(&ctx, nodeid, arg.nlookup);
            Ok(0)
        }
        FUSE_OPCODE_BATCH_FORGET => {
            let arg: BatchForgetIn = read_op_in(op_in, op_in_len)?;
            let count = arg.count as usize;
            let item_sz = size_of::<ForgetOne>();
            let needed = count
                .checked_mul(item_sz)
                .ok_or_else(|| io::Error::from_raw_os_error(libc::EINVAL))?;
            if req_payload_len < needed {
                return Err(io::Error::from_raw_os_error(libc::EINVAL));
            }
            let mut items = Vec::with_capacity(count);
            for idx in 0..count {
                let base = idx * item_sz;
                // SAFETY: `base + size_of::<ForgetOne>() <= needed <= req_payload_len`.
                let one =
                    unsafe { ptr::read_unaligned(payload[base..].as_ptr().cast::<ForgetOne>()) };
                items.push((one.nodeid, one.nlookup));
            }
            fs.batch_forget(&ctx, items);
            Ok(0)
        }
        x if x == Opcode::Getattr as u32 => {
            let arg: GetattrIn = read_op_in(op_in, op_in_len)?;
            let handle = ((arg.flags & GETATTR_FH) != 0).then_some(arg.fh);
            let (st, timeout) = fs.getattr(&ctx, nodeid, handle)?;
            let out = AttrOut {
                attr_valid: timeout.as_secs(),
                attr_valid_nsec: timeout.subsec_nanos(),
                dummy: 0,
                attr: Attr::from(st),
            };
            write_pod(payload, &out)
        }
        x if x == Opcode::Setattr as u32 => {
            let arg: SetattrIn = read_op_in(op_in, op_in_len)?;
            let handle = ((arg.valid & FATTR_FH) != 0).then_some(arg.fh);
            let valid = SetattrValid::from_bits_truncate(arg.valid);
            let st: stat64 = arg.into();
            let (out_st, timeout) = fs.setattr(&ctx, nodeid, st, handle, valid)?;
            let out = AttrOut {
                attr_valid: timeout.as_secs(),
                attr_valid_nsec: timeout.subsec_nanos(),
                dummy: 0,
                attr: Attr::from(out_st),
            };
            write_pod(payload, &out)
        }
        x if x == Opcode::Readlink as u32 => {
            let target = fs.readlink(&ctx, nodeid)?;
            if target.len() > payload.len() {
                return Err(io::Error::from_raw_os_error(libc::ERANGE));
            }
            payload[..target.len()].copy_from_slice(&target);
            Ok(target.len())
        }
        x if x == Opcode::Symlink as u32 => {
            let entry = {
                let (name, linkname) = extract_two_cstrs(&payload[..req_payload_len])?;
                fs.symlink(&ctx, linkname, nodeid, name)?
            };
            write_pod(payload, &EntryOut::from(entry))
        }
        x if x == Opcode::Mknod as u32 => {
            let arg: MknodIn = read_op_in(op_in, op_in_len)?;
            let entry = {
                let name = extract_cstr(&payload[..req_payload_len])?;
                fs.mknod(&ctx, nodeid, name, arg.mode, arg.rdev, arg.umask)?
            };
            write_pod(payload, &EntryOut::from(entry))
        }
        x if x == Opcode::Mkdir as u32 => {
            let arg: MkdirIn = read_op_in(op_in, op_in_len)?;
            let entry = {
                let name = extract_cstr(&payload[..req_payload_len])?;
                fs.mkdir(&ctx, nodeid, name, arg.mode, arg.umask)?
            };
            write_pod(payload, &EntryOut::from(entry))
        }
        x if x == Opcode::Unlink as u32 => {
            let name = extract_cstr(&payload[..req_payload_len])?;
            fs.unlink(&ctx, nodeid, name)?;
            Ok(0)
        }
        x if x == Opcode::Rmdir as u32 => {
            let name = extract_cstr(&payload[..req_payload_len])?;
            fs.rmdir(&ctx, nodeid, name)?;
            Ok(0)
        }
        x if x == Opcode::Rename as u32 => {
            let arg: RenameIn = read_op_in(op_in, op_in_len)?;
            let (oldname, newname) = extract_two_cstrs(&payload[..req_payload_len])?;
            fs.rename(&ctx, nodeid, oldname, arg.newdir, newname, 0)?;
            Ok(0)
        }
        x if x == Opcode::Rename2 as u32 => {
            let arg: Rename2In = read_op_in(op_in, op_in_len)?;
            let (oldname, newname) = extract_two_cstrs(&payload[..req_payload_len])?;
            fs.rename(&ctx, nodeid, oldname, arg.newdir, newname, arg.flags)?;
            Ok(0)
        }
        x if x == Opcode::Link as u32 => {
            let arg: LinkIn = read_op_in(op_in, op_in_len)?;
            let entry = {
                let newname = extract_cstr(&payload[..req_payload_len])?;
                fs.link(&ctx, arg.oldnodeid, nodeid, newname)?
            };
            write_pod(payload, &EntryOut::from(entry))
        }
        x if x == Opcode::Open as u32 => {
            let arg: OpenIn = read_op_in(op_in, op_in_len)?;
            let (handle, opts, passthrough) = fs.open(&ctx, nodeid, arg.flags, arg.fuse_flags)?;
            let out = OpenOut {
                fh: handle.unwrap_or(0),
                open_flags: opts.bits(),
                passthrough: passthrough.unwrap_or(0),
            };
            write_pod(payload, &out)
        }
        x if x == Opcode::Create as u32 => {
            let arg: CreateIn = read_op_in(op_in, op_in_len)?;
            let (entry, handle, opts, passthrough) = {
                let name = extract_cstr(&payload[..req_payload_len])?;
                fs.create(&ctx, nodeid, name, arg)?
            };
            let entry_out = EntryOut::from(entry);
            let open_out = OpenOut {
                fh: handle.unwrap_or(0),
                open_flags: opts.bits(),
                passthrough: passthrough.unwrap_or(0),
            };
            let n1 = write_pod(payload, &entry_out)?;
            let n2 = write_pod(&mut payload[n1..], &open_out)?;
            Ok(n1 + n2)
        }
        x if x == Opcode::Read as u32 => {
            let arg: ReadIn = read_op_in(op_in, op_in_len)?;
            let req_sz = arg.size as usize;
            if req_sz > payload.len() {
                return Err(io::Error::from_raw_os_error(libc::ENOMEM));
            }
            let owner = ((arg.read_flags & READ_LOCKOWNER) != 0).then_some(arg.lock_owner);
            let mut writer = SliceZcWriter::new(&mut payload[..req_sz]);
            let count = fs.read(
                &ctx,
                nodeid,
                arg.fh,
                &mut writer,
                arg.size,
                arg.offset,
                owner,
                arg.flags,
            )?;
            Ok(count.min(writer.pos))
        }
        x if x == Opcode::Write as u32 => {
            let arg: WriteIn = read_op_in(op_in, op_in_len)?;
            let write_sz = arg.size as usize;
            if write_sz > req_payload_len {
                return Err(io::Error::from_raw_os_error(libc::EINVAL));
            }
            let written = fs.write_bytes(&ctx, nodeid, arg.fh, arg.offset, &payload[..write_sz])?;
            let out = WriteOut {
                size: written as u32,
                padding: 0,
            };
            write_pod(payload, &out)
        }
        x if x == Opcode::Statfs as u32 => {
            let st = fs.statfs(&ctx, nodeid)?;
            write_pod(payload, &Kstatfs::from(st))
        }
        x if x == Opcode::Release as u32 => {
            let arg: ReleaseIn = read_op_in(op_in, op_in_len)?;
            let flush = (arg.release_flags & RELEASE_FLUSH) != 0;
            let flock_release = (arg.release_flags & RELEASE_FLOCK_UNLOCK) != 0;
            let lock_owner = (flush || flock_release).then_some(arg.lock_owner);
            fs.release(
                &ctx,
                nodeid,
                arg.flags,
                arg.fh,
                flush,
                flock_release,
                lock_owner,
            )?;
            Ok(0)
        }
        x if x == Opcode::Fsync as u32 => {
            let arg: FsyncIn = read_op_in(op_in, op_in_len)?;
            let datasync = (arg.fsync_flags & FSYNC_FDATASYNC) != 0;
            fs.fsync(&ctx, nodeid, datasync, arg.fh)?;
            Ok(0)
        }
        x if x == Opcode::Flush as u32 => {
            let arg: FlushIn = read_op_in(op_in, op_in_len)?;
            fs.flush(&ctx, nodeid, arg.fh, arg.lock_owner)?;
            Ok(0)
        }
        x if x == Opcode::Opendir as u32 => {
            let arg: OpenIn = read_op_in(op_in, op_in_len)?;
            let (handle, opts) = fs.opendir(&ctx, nodeid, arg.flags)?;
            let out = OpenOut {
                fh: handle.unwrap_or(0),
                open_flags: opts.bits(),
                passthrough: 0,
            };
            write_pod(payload, &out)
        }
        x if x == Opcode::Readdir as u32 => {
            let arg: ReadIn = read_op_in(op_in, op_in_len)?;
            let max_bytes = arg.size as usize;
            if max_bytes > payload.len() {
                return Err(io::Error::from_raw_os_error(libc::ENOMEM));
            }
            let mut cursor = 0usize;
            fs.readdir(&ctx, nodeid, arg.fh, arg.size, arg.offset, &mut |d| {
                append_aligned_dirent(payload, &mut cursor, max_bytes, d, None)
            })?;
            Ok(cursor)
        }
        x if x == Opcode::Readdirplus as u32 => {
            let arg: ReadIn = read_op_in(op_in, op_in_len)?;
            let max_bytes = arg.size as usize;
            if max_bytes > payload.len() {
                return Err(io::Error::from_raw_os_error(libc::ENOMEM));
            }
            let mut cursor = 0usize;
            fs.readdirplus(
                &ctx,
                nodeid,
                arg.fh,
                arg.size,
                arg.offset,
                &mut |d, entry| {
                    append_aligned_dirent(payload, &mut cursor, max_bytes, d, Some(entry))
                },
            )?;
            Ok(cursor)
        }
        x if x == Opcode::Releasedir as u32 => {
            let arg: ReleaseIn = read_op_in(op_in, op_in_len)?;
            fs.releasedir(&ctx, nodeid, arg.flags, arg.fh)?;
            Ok(0)
        }
        x if x == Opcode::Fsyncdir as u32 => {
            let arg: FsyncIn = read_op_in(op_in, op_in_len)?;
            let datasync = (arg.fsync_flags & FSYNC_FDATASYNC) != 0;
            fs.fsyncdir(&ctx, nodeid, datasync, arg.fh)?;
            Ok(0)
        }
        x if x == Opcode::Getlk as u32 => {
            let arg: LkIn = read_op_in(op_in, op_in_len)?;
            let lk = fs.getlk(&ctx, nodeid, arg.fh, arg.owner, arg.lk.into(), arg.lk_flags)?;
            write_pod(payload, &LkOut { lk: lk.into() })
        }
        x if x == Opcode::Setlk as u32 => {
            let arg: LkIn = read_op_in(op_in, op_in_len)?;
            fs.setlk(&ctx, nodeid, arg.fh, arg.owner, arg.lk.into(), arg.lk_flags)?;
            Ok(0)
        }
        x if x == Opcode::Setlkw as u32 => {
            let arg: LkIn = read_op_in(op_in, op_in_len)?;
            fs.setlkw(&ctx, nodeid, arg.fh, arg.owner, arg.lk.into(), arg.lk_flags)?;
            Ok(0)
        }
        x if x == Opcode::Access as u32 => {
            let arg: AccessIn = read_op_in(op_in, op_in_len)?;
            fs.access(&ctx, nodeid, arg.mask)?;
            Ok(0)
        }
        x if x == Opcode::Setxattr as u32 => {
            let arg: SetxattrIn = read_op_in(op_in, op_in_len)?;
            let req_bytes = &payload[..req_payload_len];
            let name = extract_cstr(req_bytes)?;
            let value = &req_bytes[name.to_bytes_with_nul().len()..];
            if arg.size as usize != value.len() {
                return Err(io::Error::from_raw_os_error(libc::EINVAL));
            }
            fs.setxattr(&ctx, nodeid, name, value, arg.flags)?;
            Ok(0)
        }
        x if x == Opcode::Getxattr as u32 => {
            let arg: GetxattrIn = read_op_in(op_in, op_in_len)?;
            let reply = {
                let name = extract_cstr(&payload[..req_payload_len])?;
                fs.getxattr(&ctx, nodeid, name, arg.size)?
            };
            match reply {
                GetxattrReply::Value(val) => {
                    if val.len() > arg.size as usize || val.len() > payload.len() {
                        return Err(io::Error::from_raw_os_error(libc::ERANGE));
                    }
                    payload[..val.len()].copy_from_slice(&val);
                    Ok(val.len())
                }
                GetxattrReply::Count(count) => write_pod(
                    payload,
                    &GetxattrOut {
                        size: count,
                        padding: 0,
                    },
                ),
            }
        }
        x if x == Opcode::Listxattr as u32 => {
            let arg: GetxattrIn = read_op_in(op_in, op_in_len)?;
            match fs.listxattr(&ctx, nodeid, arg.size)? {
                ListxattrReply::Names(val) => {
                    if val.len() > arg.size as usize || val.len() > payload.len() {
                        return Err(io::Error::from_raw_os_error(libc::ERANGE));
                    }
                    payload[..val.len()].copy_from_slice(&val);
                    Ok(val.len())
                }
                ListxattrReply::Count(count) => write_pod(
                    payload,
                    &GetxattrOut {
                        size: count,
                        padding: 0,
                    },
                ),
            }
        }
        x if x == Opcode::Removexattr as u32 => {
            let name = extract_cstr(&payload[..req_payload_len])?;
            fs.removexattr(&ctx, nodeid, name)?;
            Ok(0)
        }
        x if x == Opcode::Bmap as u32 => {
            let arg: BmapIn = read_op_in(op_in, op_in_len)?;
            let block = fs.bmap(&ctx, nodeid, arg.block, arg.blocksize)?;
            write_pod(payload, &BmapOut { block })
        }
        x if x == Opcode::Ioctl as u32 => {
            let arg: IoctlIn = read_op_in(op_in, op_in_len)?;
            let in_size = arg.in_size as usize;
            if in_size > req_payload_len {
                return Err(io::Error::from_raw_os_error(libc::ENOTTY));
            }
            let in_copy = (in_size > 0).then(|| payload[..in_size].to_vec());
            let ioctl_in = IoctlData {
                result: 0,
                data: in_copy.as_deref(),
            };
            let res = fs.ioctl(
                &ctx,
                nodeid,
                arg.fh,
                arg.flags,
                arg.cmd,
                ioctl_in,
                arg.out_size,
            )?;
            let out_hdr = IoctlOut {
                result: res.result,
                flags: 0,
                in_iovs: 0,
                out_iovs: 0,
            };
            let hdr_n = write_pod(payload, &out_hdr)?;
            if let Some(out_bytes) = res.data {
                if out_bytes.len() > arg.out_size as usize
                    || hdr_n.saturating_add(out_bytes.len()) > payload.len()
                {
                    return Err(io::Error::from_raw_os_error(libc::ENOMEM));
                }
                payload[hdr_n..hdr_n + out_bytes.len()].copy_from_slice(out_bytes);
                Ok(hdr_n + out_bytes.len())
            } else {
                Ok(hdr_n)
            }
        }
        x if x == Opcode::Poll as u32 => {
            let arg: PollIn = read_op_in(op_in, op_in_len)?;
            let revents = fs.poll(&ctx, nodeid, arg.fh, arg.kh, arg.flags, arg.events)?;
            write_pod(
                payload,
                &PollOut {
                    revents,
                    padding: 0,
                },
            )
        }
        x if x == Opcode::NotifyReply as u32 => {
            fs.notify_reply()?;
            Ok(0)
        }
        x if x == Opcode::Fallocate as u32 => {
            let arg: FallocateIn = read_op_in(op_in, op_in_len)?;
            fs.fallocate(&ctx, nodeid, arg.fh, arg.mode, arg.offset, arg.length)?;
            Ok(0)
        }
        x if x == Opcode::Lseek as u32 => {
            let arg: LseekIn = read_op_in(op_in, op_in_len)?;
            let offset = fs.lseek(&ctx, nodeid, arg.fh, arg.offset, arg.whence)?;
            write_pod(payload, &LseekOut { offset })
        }
        FUSE_OPCODE_INTERRUPT => Ok(0),
        FUSE_OPCODE_DESTROY => {
            fs.destroy();
            Ok(0)
        }
        _ => Err(io::Error::from_raw_os_error(libc::ENOSYS)),
    }
}

/// Dispatches a single completed `FUSE_OVER_IO_URING` ring entry (`req_hdr` + `payload`) through
/// [`ZulufsFuseFs`], populating `req_hdr.in_out` (`fuse_out_header`), `req_hdr.ring_ent_in_out`,
/// and `payload` in-place ready for `FUSE_IO_URING_CMD_COMMIT_AND_FETCH`.
///
/// Returns the kernel `commit_id` to echo in `FuseUringCmdReq::commit_and_fetch`.
pub fn dispatch_fuse_uring_entry(
    fs: &ZulufsFuseFs,
    req_hdr: &mut FuseUringReqHeader,
    payload: &mut [u8],
) -> Result<u64> {
    let commit_id = req_hdr.ring_ent_in_out.commit_id;
    if commit_id == 0 {
        return Err(ZulufsError::Codec(
            "FUSE_URING kernel entry delivered invalid commit_id=0".into(),
        ));
    }

    let in_hdr = req_hdr.read_in_header();
    if in_hdr.unique == 0 {
        return Err(ZulufsError::Codec(
            "FUSE_URING kernel entry delivered invalid in_header.unique=0".into(),
        ));
    }
    let req_payload_sz = req_hdr.ring_ent_in_out.payload_sz;
    if (req_payload_sz as usize) > payload.len() {
        req_hdr.write_reply_headers(in_hdr.unique, -libc::EIO, 0);
        return Ok(commit_id);
    }

    let op_in_len = match op_in_byte_len(&in_hdr, req_payload_sz) {
        Ok(len) => len,
        Err(_) => {
            req_hdr.write_reply_headers(in_hdr.unique, -libc::EINVAL, 0);
            return Ok(commit_id);
        }
    };

    // Strip any trailing 8-byte-unit request extensions (`in_hdr.total_extlen * 8`) from the
    // logical request payload slice (`libfuse_lowlevel.c:fuse_session_process_uring_cqe`).
    let ext_bytes = (in_hdr.total_extlen as usize).saturating_mul(8);
    let Some(effective_req_payload_len) = (req_payload_sz as usize).checked_sub(ext_bytes) else {
        req_hdr.write_reply_headers(in_hdr.unique, -libc::EINVAL, 0);
        return Ok(commit_id);
    };

    let op_in_copy = req_hdr.op_in;
    match dispatch_fs_opcode(
        fs,
        &in_hdr,
        &op_in_copy,
        op_in_len,
        effective_req_payload_len,
        payload,
    ) {
        Ok(reply_len) => {
            req_hdr.write_reply_headers(in_hdr.unique, 0, reply_len as u32);
        }
        Err(err) => {
            let neg_errno = io_error_to_fuse_reply_errno(&err);
            req_hdr.write_reply_headers(in_hdr.unique, neg_errno, 0);
        }
    }

    Ok(commit_id)
}

fn build_poll_wake_sqe(wake_fd: RawFd) -> squeue::Entry128 {
    squeue::Entry128::from(
        opcode::PollAdd::new(types::Fd(wake_fd), libc::POLLIN as u32)
            .build()
            .user_data(USER_DATA_WAKE_EVENTFD),
    )
}

fn build_register_sqe(qid: u16, slot_idx: usize, slot: &mut QueueEntrySlot) -> squeue::Entry128 {
    slot.last_cmd = FuseUringCmd::Register;
    slot.last_commit_id = 0;
    let cmd_bytes = FuseUringCmdReq::register(qid).to_sqe128_cmd_bytes();
    opcode::UringCmd80::new(types::Fixed(0), FuseUringCmd::Register as u32)
        .cmd(cmd_bytes)
        .addr(Some(slot.iov.as_ptr() as u64))
        .len(FUSE_URING_IOV_SEGS)
        .build()
        .user_data(slot_idx as u64)
}

fn build_commit_and_fetch_sqe(
    qid: u16,
    slot_idx: usize,
    slot: &mut QueueEntrySlot,
    commit_id: u64,
) -> squeue::Entry128 {
    slot.last_cmd = FuseUringCmd::CommitAndFetch;
    slot.last_commit_id = commit_id;
    let cmd_bytes = FuseUringCmdReq::commit_and_fetch(qid, commit_id).to_sqe128_cmd_bytes();
    opcode::UringCmd80::new(types::Fixed(0), FuseUringCmd::CommitAndFetch as u32)
        .cmd(cmd_bytes)
        .build()
        .user_data(slot_idx as u64)
}

fn build_resubmit_sqe(qid: u16, slot_idx: usize, slot: &mut QueueEntrySlot) -> squeue::Entry128 {
    match slot.last_cmd {
        FuseUringCmd::CommitAndFetch => {
            let cid = slot.last_commit_id;
            build_commit_and_fetch_sqe(qid, slot_idx, slot, cid)
        }
        FuseUringCmd::Register | FuseUringCmd::Invalid => build_register_sqe(qid, slot_idx, slot),
    }
}

fn submit_with_retry(
    ring: &IoUring<squeue::Entry128, cqueue::Entry>,
    want_completions: usize,
) -> io::Result<usize> {
    let mut eagain_retries = 0u32;
    loop {
        let res = if want_completions == 0 {
            ring.submit()
        } else {
            ring.submit_and_wait(want_completions)
        };
        match res {
            Ok(n) => return Ok(n),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err)
                if err.raw_os_error() == Some(libc::EAGAIN)
                    && eagain_retries < URING_SUBMIT_MAX_EAGAIN_RETRIES =>
            {
                eagain_retries += 1;
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            Err(err) => return Err(err),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_per_cpu_uring_queue(
    qid: u16,
    queue_depth: usize,
    page_size: usize,
    payload_stride: usize,
    queue_fuse_fd: OwnedFd,
    fs: Arc<ZulufsFuseFs>,
    stopping: Arc<AtomicBool>,
    wake_fd: Arc<EventFd>,
    all_wake_fds: Arc<Vec<Arc<EventFd>>>,
    forget_wake_fd: Arc<EventFd>,
    startup_tx: mpsc::Sender<Result<()>>,
) {
    try_pin_uring_thread_to_cpu(qid as usize);

    let ring_entries = ((queue_depth + 1) as u32)
        .max(4)
        .checked_next_power_of_two()
        .unwrap_or(1024);

    let mut ring = match IoUring::<squeue::Entry128, cqueue::Entry>::builder()
        .dontfork()
        .setup_submit_all()
        .setup_cqsize(ring_entries.saturating_mul(2))
        .build(ring_entries)
    {
        Ok(r) => r,
        Err(err) => {
            let _ = startup_tx.send(Err(ZulufsError::Io(io::Error::new(
                err.kind(),
                format!("FUSE_URING qid={qid} io_uring_setup(SQE128) failed: {err}"),
            ))));
            return;
        }
    };

    if let Err(err) = ring
        .submitter()
        .register_files(&[queue_fuse_fd.as_raw_fd()])
    {
        let _ = startup_tx.send(Err(ZulufsError::Io(io::Error::new(
            err.kind(),
            format!("FUSE_URING qid={qid} io_uring_register_files failed: {err}"),
        ))));
        return;
    }

    let headers_bytes = queue_depth.saturating_mul(page_size);
    let payloads_bytes = queue_depth.saturating_mul(payload_stride);
    let total_arena_bytes = match headers_bytes.checked_add(payloads_bytes) {
        Some(sz) if sz > 0 => sz,
        _ => {
            let _ = ring.submitter().unregister_files();
            let _ = startup_tx.send(Err(ZulufsError::InvalidArgument(
                "FUSE_URING arena size overflow".into(),
            )));
            return;
        }
    };

    let arena = match PageAlignedArena::allocate(total_arena_bytes, page_size) {
        Ok(a) => a,
        Err(err) => {
            let _ = ring.submitter().unregister_files();
            let _ = startup_tx.send(Err(err));
            return;
        }
    };

    // Best-effort fixed-buffer registration (`IORING_REGISTER_BUFFERS`) pins the per-CPU
    // `[headers, payloads]` arena pages in RAM so kernel `copy_to_user`/`copy_from_user` never
    // encounters swap faults. Per-entry `UringCmd80` SQEs intentionally omit
    // `IORING_URING_CMD_FIXED` (`uring_cmd_flags = 0`) to match `libfuse` per-entry mode (avoiding
    // per-SQE `io_rsrc_node` refcounting and `FUSE_PAYLOAD_BUFPOOL` flag semantics).
    let arena_iov = [arena.as_iovec()];
    // SAFETY: `arena` outlives `ring` (explicitly dropped after `ring` below).
    let has_registered_buffers = match unsafe { ring.submitter().register_buffers(&arena_iov) } {
        Ok(()) => true,
        Err(err) => {
            tracing::debug!(
                qid,
                error = %err,
                "FUSE_URING fixed-buffer registration skipped (RLIMIT_MEMLOCK); using pre-faulted user iovecs"
            );
            false
        }
    };

    let base_ptr = arena.ptr.as_ptr();
    let mut slot_vec = Vec::with_capacity(queue_depth);
    for idx in 0..queue_depth {
        // SAFETY: `idx * page_size < headers_bytes` and `headers_bytes + idx * payload_stride < arena.len`;
        // both offsets are multiples of `page_size >= 4096 >= align_of::<FuseUringReqHeader>()`.
        let (header_ptr, payload_ptr) = unsafe {
            let h = base_ptr.add(idx * page_size).cast::<FuseUringReqHeader>();
            let p = base_ptr.add(headers_bytes + idx * payload_stride);
            (h, p)
        };
        let iov = [
            libc::iovec {
                iov_base: header_ptr.cast::<libc::c_void>(),
                iov_len: page_size,
            },
            libc::iovec {
                iov_base: payload_ptr.cast::<libc::c_void>(),
                iov_len: payload_stride,
            },
        ];
        slot_vec.push(QueueEntrySlot {
            iov,
            header_ptr,
            payload_ptr,
            payload_cap: payload_stride,
            last_cmd: FuseUringCmd::Invalid,
            last_commit_id: 0,
        });
    }
    // Fixed-size `Box<[QueueEntrySlot]>` guarantees `&entries[idx].iov` never relocates in memory.
    let mut entries: Box<[QueueEntrySlot]> = slot_vec.into_boxed_slice();

    {
        let mut sq = ring.submission();
        for idx in 0..entries.len() {
            let sqe = build_register_sqe(qid, idx, &mut entries[idx]);
            // SAFETY: `entries[idx].iov` and its target `arena` memory stay valid until after `ring` drops.
            if unsafe { sq.push(&sqe) }.is_err() {
                drop(sq);
                if has_registered_buffers {
                    let _ = ring.submitter().unregister_buffers();
                }
                let _ = ring.submitter().unregister_files();
                let _ = startup_tx.send(Err(ZulufsError::Io(io::Error::other(format!(
                    "FUSE_URING qid={qid} submission queue full during initial REGISTER"
                )))));
                return;
            }
        }
        let wake_sqe = build_poll_wake_sqe(wake_fd.as_raw_fd());
        // SAFETY: `wake_fd` remains open until after `ring` drops.
        if unsafe { sq.push(&wake_sqe) }.is_err() {
            drop(sq);
            if has_registered_buffers {
                let _ = ring.submitter().unregister_buffers();
            }
            let _ = ring.submitter().unregister_files();
            let _ = startup_tx.send(Err(ZulufsError::Io(io::Error::other(format!(
                "FUSE_URING qid={qid} submission queue full arming shutdown eventfd"
            )))));
            return;
        }
    }

    if let Err(err) = submit_with_retry(&ring, 0) {
        if has_registered_buffers {
            let _ = ring.submitter().unregister_buffers();
        }
        let _ = ring.submitter().unregister_files();
        let _ = startup_tx.send(Err(ZulufsError::Io(io::Error::new(
            err.kind(),
            format!("FUSE_URING qid={qid} initial REGISTER submit failed: {err}"),
        ))));
        return;
    }

    // `fs/fuse/dev_uring.c:fuse_uring_cmd` validates `FUSE_IO_URING_CMD_REGISTER` synchronously
    // inside `io_uring_enter`: valid registrations return `-EIOCBQUEUED` (staying parked or
    // completing with `res == 0` if a VFS op was already queued), whereas rejected commands
    // (`-EOPNOTSUPP`, `-EINVAL`, `-ENOMEM`, `-EAGAIN`) immediately post a negative CQE.
    // Resubmit transient `-EINTR`/`-EAGAIN` slot CQEs before signaling `startup_tx` so
    // `fc->ring->queues[qid]` is guaranteed registered before the startup barrier unblocks.
    let mut initial_cqes: Vec<(u64, i32)> = Vec::new();
    let mut register_retry_round = 0u32;
    loop {
        let mut retry_slots: Vec<usize> = Vec::new();
        let mut fatal_errno: Option<i32> = None;
        {
            let cq = ring.completion();
            for cqe in cq {
                let ud = cqe.user_data();
                let res = cqe.result();
                if ud != USER_DATA_WAKE_EVENTFD && res < 0 {
                    if (res == -libc::EINTR || res == -libc::EAGAIN)
                        && register_retry_round < URING_SUBMIT_MAX_EAGAIN_RETRIES
                    {
                        retry_slots.push(ud as usize);
                        continue;
                    }
                    if fatal_errno.is_none() {
                        fatal_errno = Some(-res);
                    }
                    continue;
                }
                initial_cqes.push((ud, res));
            }
        }
        if let Some(errno) = fatal_errno {
            if has_registered_buffers {
                let _ = ring.submitter().unregister_buffers();
            }
            let _ = ring.submitter().unregister_files();
            let os_err = io::Error::from_raw_os_error(errno);
            let _ = startup_tx.send(Err(ZulufsError::UnsupportedOperation(format!(
                "FUSE_URING qid={qid} FUSE_IO_URING_CMD_REGISTER rejected by kernel: {os_err} (errno={errno})"
            ))));
            return;
        }
        if retry_slots.is_empty() {
            break;
        }
        register_retry_round += 1;
        {
            let mut sq = ring.submission();
            for slot_idx in retry_slots {
                if slot_idx < entries.len() {
                    let sqe = build_register_sqe(qid, slot_idx, &mut entries[slot_idx]);
                    // SAFETY: `entries[slot_idx]` and `arena` outlive `ring`.
                    let _ = unsafe { sq.push(&sqe) };
                }
            }
        }
        if let Err(err) = submit_with_retry(&ring, 0) {
            if has_registered_buffers {
                let _ = ring.submitter().unregister_buffers();
            }
            let _ = ring.submitter().unregister_files();
            let _ = startup_tx.send(Err(ZulufsError::Io(io::Error::new(
                err.kind(),
                format!("FUSE_URING qid={qid} REGISTER retry submit failed: {err}"),
            ))));
            return;
        }
    }

    // Signal startup barrier that this CPU queue is registered in `fc->ring->queues[qid]`.
    let _ = startup_tx.send(Ok(()));

    let mut pending_batch = initial_cqes;
    let mut cqe_buf: Vec<(u64, i32)> = Vec::with_capacity(queue_depth + 2);

    loop {
        if !pending_batch.is_empty() {
            cqe_buf.append(&mut pending_batch);
        } else {
            if stopping.load(Ordering::Acquire) {
                if !ring.submission().is_empty() {
                    let _ = submit_with_retry(&ring, 0);
                }
                break;
            }
            if let Err(err) = submit_with_retry(&ring, 1) {
                if !stopping.load(Ordering::Acquire) {
                    tracing::warn!(qid, error = %err, "FUSE_URING submit_and_wait exited");
                }
                stopping.store(true, Ordering::Release);
                forget_wake_fd.signal();
                for wf in all_wake_fds.iter() {
                    wf.signal();
                }
                break;
            }
            let cq = ring.completion();
            for cqe in cq {
                cqe_buf.push((cqe.user_data(), cqe.result()));
            }
        }

        let mut rearm_wake = false;
        let mut exit_after_batch = stopping.load(Ordering::Acquire);
        let mut queued_sqes = 0usize;

        for (ud, res) in cqe_buf.drain(..) {
            if ud == USER_DATA_WAKE_EVENTFD {
                wake_fd.drain();
                if stopping.load(Ordering::Acquire) {
                    exit_after_batch = true;
                } else {
                    rearm_wake = true;
                }
                continue;
            }

            let slot_idx = ud as usize;
            if slot_idx >= entries.len() {
                tracing::error!(
                    qid,
                    slot_idx,
                    "FUSE_URING received out-of-range CQE user_data"
                );
                exit_after_batch = true;
                continue;
            }

            if res >= 0 {
                let slot = &mut entries[slot_idx];
                // SAFETY: Kernel transferred exclusive ownership of slot `slot_idx` (`FRRS_USERSPACE`)
                // upon posting CQE `res == 0`; `header_ptr` and `payload_ptr` remain exclusively owned
                // by this thread until `FUSE_IO_URING_CMD_COMMIT_AND_FETCH` is submitted below.
                let (req_hdr, payload_slice) = unsafe {
                    (
                        &mut *slot.header_ptr,
                        std::slice::from_raw_parts_mut(slot.payload_ptr, slot.payload_cap),
                    )
                };
                match dispatch_fuse_uring_entry(&fs, req_hdr, payload_slice) {
                    Ok(commit_id) => {
                        let sqe = build_commit_and_fetch_sqe(qid, slot_idx, slot, commit_id);
                        let mut sq = ring.submission();
                        // SAFETY: `slot` buffers in `arena` outlive `ring`.
                        if unsafe { sq.push(&sqe) }.is_ok() {
                            queued_sqes += 1;
                        } else {
                            tracing::error!(
                                qid,
                                slot_idx,
                                "FUSE_URING SQ unexpectedly full on COMMIT_AND_FETCH"
                            );
                            exit_after_batch = true;
                        }
                    }
                    Err(err) => {
                        tracing::error!(qid, slot_idx, error = %err, "fatal FUSE_URING ring entry protocol violation");
                        stopping.store(true, Ordering::Release);
                        forget_wake_fd.signal();
                        for wf in all_wake_fds.iter() {
                            wf.signal();
                        }
                        exit_after_batch = true;
                        break;
                    }
                }
            } else if res == -libc::EINTR || res == -libc::EAGAIN {
                if !exit_after_batch {
                    let sqe = build_resubmit_sqe(qid, slot_idx, &mut entries[slot_idx]);
                    let mut sq = ring.submission();
                    // SAFETY: `entries[slot_idx]` and `arena` outlive `ring`.
                    if unsafe { sq.push(&sqe) }.is_ok() {
                        queued_sqes += 1;
                    }
                }
            } else {
                // `-ENOTCONN`, `-ECONNABORTED`, and `-ECANCELED` are normal on unmount/teardown.
                if res != -libc::ENOTCONN
                    && res != -libc::ECONNABORTED
                    && res != -libc::ECANCELED
                    && !stopping.load(Ordering::Acquire)
                {
                    tracing::warn!(
                        qid,
                        slot_idx,
                        errno = -res,
                        "FUSE_URING CQE terminated queue with kernel error"
                    );
                }
                stopping.store(true, Ordering::Release);
                forget_wake_fd.signal();
                for wf in all_wake_fds.iter() {
                    wf.signal();
                }
                exit_after_batch = true;
            }
        }

        if exit_after_batch {
            if queued_sqes > 0 {
                // Flush replies for any in-flight requests already completed in this CQ batch.
                let _ = submit_with_retry(&ring, 0);
            }
            break;
        }

        if rearm_wake {
            let wake_sqe = build_poll_wake_sqe(wake_fd.as_raw_fd());
            let mut sq = ring.submission();
            // SAFETY: `wake_fd` outlives `ring`.
            let _ = unsafe { sq.push(&wake_sqe) };
        }
    }

    // Strict teardown order: unregister resources and drop `ring` FIRST (canceling all parked
    // `FRRS_AVAILABLE` commands in the kernel) while `queue_fuse_fd`, `entries`, and `arena`
    // (`mmap`) are still live.
    if has_registered_buffers {
        let _ = ring.submitter().unregister_buffers();
    }
    let _ = ring.submitter().unregister_files();
    drop(ring);
    drop(queue_fuse_fd);
    drop(entries);
    drop(arena);
}

/// Auxiliary `/dev/fuse` poll-loop draining `FUSE_FORGET`, `FUSE_BATCH_FORGET`, and
/// `FUSE_INTERRUPT` packets queued onto `fiq` (`fs/fuse/dev_uring.c:fuse_io_uring_ops.send_forget`)
/// so kernel `struct fuse_forget_link` allocations never accumulate across dentry evictions, while
/// dispatching any fallback `/dev/fuse` packet (`FUSE_DESTROY` or pre-`fuse_uring_ready` background
/// requests) through [`Server`] so no `fpq->processing` waiter can ever stall in `D`-state.
fn run_forget_drain_loop(
    forget_fuse_fd: OwnedFd,
    fs: Arc<ZulufsFuseFs>,
    read_buf_size: usize,
    stopping: Arc<AtomicBool>,
    wake_fd: Arc<EventFd>,
) {
    let fuse_raw = forget_fuse_fd.as_raw_fd();
    // Enforce `O_NONBLOCK` defensively so the inner `read()` drain loop can never block past the
    // available packets and miss a shutdown signal on `wake_fd`.
    // SAFETY: `fuse_raw` is an open owned descriptor (`forget_fuse_fd`).
    unsafe {
        let flags = libc::fcntl(fuse_raw, libc::F_GETFL);
        if flags >= 0 && (flags & libc::O_NONBLOCK) == 0 {
            let _ = libc::fcntl(fuse_raw, libc::F_SETFL, flags | libc::O_NONBLOCK);
        }
    }
    let wake_raw = wake_fd.as_raw_fd();
    let mut buf = vec![0u8; read_buf_size];
    let mut fallback_server: Option<(Server<Arc<ZulufsFuseFs>>, Vec<u8>)> = None;

    while !stopping.load(Ordering::Acquire) {
        let mut pfds = [
            libc::pollfd {
                fd: fuse_raw,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: wake_raw,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: `pfds` is a valid 2-element stack array of open descriptors.
        let rc = unsafe { libc::poll(pfds.as_mut_ptr(), 2, -1) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        if (pfds[1].revents & libc::POLLIN) != 0 {
            wake_fd.drain();
            if stopping.load(Ordering::Acquire) {
                break;
            }
        }
        if (pfds[0].revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0 {
            break;
        }
        if (pfds[0].revents & libc::POLLIN) == 0 {
            continue;
        }

        loop {
            // SAFETY: `buf` is a mutable slice sized `>= sizeof(fuse_in_header) + sizeof(fuse_write_in) + fc->max_write`.
            let n =
                unsafe { libc::read(fuse_raw, buf.as_mut_ptr().cast::<libc::c_void>(), buf.len()) };
            if n < 0 {
                let err = io::Error::last_os_error();
                // `fs/fuse/dev.c:fuse_dev_do_read` returns `ENOENT` when an operation was
                // interrupted during dequeue; retry `read()` rather than exiting the drainer!
                if err.raw_os_error() == Some(libc::ENOENT)
                    || err.kind() == io::ErrorKind::Interrupted
                {
                    continue;
                }
                if err.kind() == io::ErrorKind::WouldBlock {
                    break;
                }
                return;
            }
            if n == 0 {
                // EOF on `/dev/fuse` — exit cleanly rather than busy-spinning on `poll(POLLIN)`.
                return;
            }
            let n = n as usize;
            let mut off = 0usize;
            while off + size_of::<FuseWireInHeader>() <= n {
                let in_hdr = FuseWireInHeader::from_ne_slice(&buf[off..off + 40]);
                let pkt_len = in_hdr.len as usize;
                if pkt_len < size_of::<FuseWireInHeader>() || off.saturating_add(pkt_len) > n {
                    break;
                }
                let frame = &mut buf[off..off + pkt_len];
                off += pkt_len;

                let mut ctx = Context {
                    uid: in_hdr.uid,
                    gid: in_hdr.gid,
                    pid: in_hdr.pid as libc::pid_t,
                };
                let body = &frame[40..];
                match in_hdr.opcode {
                    FUSE_OPCODE_FORGET if body.len() >= size_of::<ForgetIn>() => {
                        if fs.id_remap(&mut ctx).is_ok() {
                            // SAFETY: `body.len() >= size_of::<ForgetIn>()`.
                            let arg =
                                unsafe { ptr::read_unaligned(body.as_ptr().cast::<ForgetIn>()) };
                            fs.forget(&ctx, in_hdr.nodeid, arg.nlookup);
                        }
                    }
                    FUSE_OPCODE_BATCH_FORGET if body.len() >= size_of::<BatchForgetIn>() => {
                        if fs.id_remap(&mut ctx).is_ok() {
                            // SAFETY: `body.len() >= size_of::<BatchForgetIn>()`.
                            let arg = unsafe {
                                ptr::read_unaligned(body.as_ptr().cast::<BatchForgetIn>())
                            };
                            let rest = &body[size_of::<BatchForgetIn>()..];
                            let max_items = rest.len() / size_of::<ForgetOne>();
                            let count = (arg.count as usize).min(max_items);
                            let mut items = Vec::with_capacity(count);
                            for idx in 0..count {
                                let base = idx * size_of::<ForgetOne>();
                                // SAFETY: `base + size_of::<ForgetOne>() <= rest.len()`.
                                let one = unsafe {
                                    ptr::read_unaligned(rest[base..].as_ptr().cast::<ForgetOne>())
                                };
                                items.push((one.nodeid, one.nlookup));
                            }
                            fs.batch_forget(&ctx, items);
                        }
                    }
                    FUSE_OPCODE_INTERRUPT | FUSE_OPCODE_INIT => {}
                    _ => {
                        let (srv, write_buf) = fallback_server.get_or_insert_with(|| {
                            (Server::new(Arc::clone(&fs)), vec![0u8; read_buf_size])
                        });
                        if let (Ok(reader), Ok(writer)) = (
                            Reader::<()>::from_fuse_buffer(FuseBuf::new(frame)),
                            FuseDevWriter::<()>::new(fuse_raw, write_buf),
                        ) {
                            let _ = srv.handle_message(reader, writer.into(), None, None);
                        }
                    }
                }
            }
        }
    }
}

/// Active per-CPU `FUSE_OVER_IO_URING` worker threads and wake handles owned by [`FuseMountHandle`].
pub(crate) struct FuseUringRuntime {
    stopping: Arc<AtomicBool>,
    queue_wake_fds: Arc<Vec<Arc<EventFd>>>,
    forget_wake_fd: Arc<EventFd>,
    forget_thread: Option<JoinHandle<()>>,
    queue_threads: Vec<JoinHandle<()>>,
    queue_count: usize,
}

impl FuseUringRuntime {
    pub(crate) fn queue_count(&self) -> usize {
        self.queue_count
    }

    pub(crate) fn stop_and_join(&mut self) {
        self.stopping.store(true, Ordering::Release);
        self.forget_wake_fd.signal();
        for wf in self.queue_wake_fds.iter() {
            wf.signal();
        }
        for th in self.queue_threads.drain(..) {
            let _ = th.join();
        }
        if let Some(fth) = self.forget_thread.take() {
            let _ = fth.join();
        }
    }
}

/// Mounts `vfs` onto `mountpoint`, negotiates Linux `6.14+` `FUSE_OVER_IO_URING` (`init_out.flags2`),
/// and serves POSIX requests through [`ZulufsFuseFs`] over per-CPU `IORING_OP_URING_CMD` rings.
///
/// Fails fast and unmounts cleanly if the host kernel does not echo `FUSE_OVER_IO_URING` in
/// `FUSE_INIT` or rejects `FUSE_IO_URING_CMD_REGISTER` — never falling back to `/dev/fuse`.
pub fn mount_and_serve_fuse_uring(
    vfs: Arc<ZulufsVfs>,
    mountpoint: &Path,
    config: FuseUringConfig,
    rt: Handle,
) -> Result<FuseMountHandle> {
    config.validate()?;
    let page_size = host_page_size();

    let mut session = FuseSession::new(mountpoint, "zulufs", "zulufs", false)
        .map_err(|e| ZulufsError::Io(io::Error::other(format!("FuseSession::new failed: {e}"))))?;
    session.set_allow_other(false);
    session.mount().map_err(|e| {
        ZulufsError::Io(io::Error::other(format!("FuseSession::mount failed: {e}")))
    })?;

    let fuse_file = session.get_fuse_file().ok_or_else(|| {
        ZulufsError::Io(io::Error::other("mounted FuseSession missing /dev/fuse fd"))
    })?;

    let fs = ZulufsFuseFs::new(Arc::clone(&vfs), rt);
    let wanted_opts = zulufs_wanted_fs_options();

    // Step 1: Complete initial `FUSE_INIT` handshake and enforce `FUSE_OVER_IO_URING` negotiation.
    let negotiated = match complete_fuse_uring_init_fd(
        fuse_file.as_raw_fd(),
        wanted_opts.bits(),
        page_size,
        config.init_timeout,
    ) {
        Ok(neg) => neg,
        Err(err) => {
            let _ = session.umount();
            return Err(err);
        }
    };

    let capable = FsOptions::from_bits_truncate(negotiated.kernel_capable_flags);
    if let Err(err) = fs.init(capable) {
        let _ = session.umount();
        return Err(ZulufsError::Io(err));
    }

    // Size each entry payload to satisfy BOTH `dev_uring.c:ring->max_payload_sz` and `session.bufsize()`.
    let payload_stride = round_up_page(negotiated.min_payload_sz.max(session.bufsize()), page_size);
    let nr_queues = detect_fuse_uring_queue_count().max(1);
    if nr_queues > u16::MAX as usize {
        let _ = session.umount();
        return Err(ZulufsError::UnsupportedOperation(format!(
            "host CPU count ({nr_queues}) exceeds FUSE_URING u16 qid limit"
        )));
    }

    let stopping = Arc::new(AtomicBool::new(false));
    let mut wake_vec = Vec::with_capacity(nr_queues);
    for _ in 0..nr_queues {
        match EventFd::new() {
            Ok(efd) => wake_vec.push(Arc::new(efd)),
            Err(err) => {
                let _ = session.umount();
                return Err(err);
            }
        }
    }
    let queue_wake_fds = Arc::new(wake_vec);
    let forget_wake_fd = match EventFd::new() {
        Ok(efd) => Arc::new(efd),
        Err(err) => {
            let _ = session.umount();
            return Err(err);
        }
    };

    // Clone `/dev/fuse` FDs upfront before spawning threads.
    let notify_fd = match fuse_file.try_clone() {
        Ok(f) => OwnedFd::from(f),
        Err(err) => {
            let _ = session.umount();
            return Err(ZulufsError::Io(err));
        }
    };
    let forget_fd = match fuse_file.try_clone() {
        Ok(f) => OwnedFd::from(f),
        Err(err) => {
            drop(notify_fd);
            let _ = session.umount();
            return Err(ZulufsError::Io(err));
        }
    };
    let mut per_queue_fds = Vec::with_capacity(nr_queues);
    for _ in 0..nr_queues {
        match fuse_file.try_clone() {
            Ok(f) => per_queue_fds.push(OwnedFd::from(f)),
            Err(err) => {
                drop(per_queue_fds);
                drop(forget_fd);
                drop(notify_fd);
                let _ = session.umount();
                return Err(ZulufsError::Io(err));
            }
        }
    }

    // Step 2: Spawn `0..nr_queues` (`num_possible_cpus()`) per-CPU `io_uring` threads and wait
    // for every queue to pass `FUSE_IO_URING_CMD_REGISTER` submission (`fc->ring->ready == true`).
    let (startup_tx, startup_rx) = mpsc::channel::<Result<()>>();
    let mut queue_threads = Vec::with_capacity(nr_queues);
    let mut startup_err: Option<ZulufsError> = None;

    for (qid, q_fd) in per_queue_fds.into_iter().enumerate() {
        let fs_c = Arc::clone(&fs);
        let stop_c = Arc::clone(&stopping);
        let wake_c = Arc::clone(&queue_wake_fds[qid]);
        let all_wakes_c = Arc::clone(&queue_wake_fds);
        let forget_wake_c = Arc::clone(&forget_wake_fd);
        let tx_c = startup_tx.clone();
        let q_depth = config.queue_depth as usize;

        match std::thread::Builder::new()
            .name(format!("zulufs-furing-{qid}"))
            .spawn(move || {
                run_per_cpu_uring_queue(
                    qid as u16,
                    q_depth,
                    page_size,
                    payload_stride,
                    q_fd,
                    fs_c,
                    stop_c,
                    wake_c,
                    all_wakes_c,
                    forget_wake_c,
                    tx_c,
                );
            }) {
            Ok(th) => queue_threads.push(th),
            Err(err) => {
                startup_err = Some(ZulufsError::Io(err));
                break;
            }
        }
    }
    drop(startup_tx);

    let spawned_count = queue_threads.len();
    for _ in 0..spawned_count {
        match startup_rx.recv() {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                if startup_err.is_none() {
                    startup_err = Some(err);
                }
            }
            Err(_) => {
                if startup_err.is_none() {
                    startup_err = Some(ZulufsError::Io(io::Error::other(
                        "FUSE_URING worker exited unexpectedly before reporting REGISTER status",
                    )));
                }
            }
        }
    }

    if let Some(err) = startup_err {
        stopping.store(true, Ordering::Release);
        for wf in queue_wake_fds.iter() {
            wf.signal();
        }
        for th in queue_threads {
            let _ = th.join();
        }
        drop(forget_fd);
        drop(notify_fd);
        let _ = session.umount();
        return Err(err);
    }

    // Step 3: Spawn `/dev/fuse` `FORGET` / `INTERRUPT` auxiliary drainer.
    let forget_buf_sz = payload_stride.saturating_add(FUSE_BUFFER_HEADER_SZ);
    let fs_forget = Arc::clone(&fs);
    let stop_forget = Arc::clone(&stopping);
    let wake_forget = Arc::clone(&forget_wake_fd);
    let forget_thread = match std::thread::Builder::new()
        .name("zulufs-furing-forget".into())
        .spawn(move || {
            run_forget_drain_loop(
                forget_fd,
                fs_forget,
                forget_buf_sz,
                stop_forget,
                wake_forget,
            );
        }) {
        Ok(th) => th,
        Err(err) => {
            stopping.store(true, Ordering::Release);
            for wf in queue_wake_fds.iter() {
                wf.signal();
            }
            for th in queue_threads {
                let _ = th.join();
            }
            drop(notify_fd);
            let _ = session.umount();
            return Err(ZulufsError::Io(err));
        }
    };

    // Step 4: Start dedicated `KernelFuseNotifier` thread and register on `CoherenceBus`.
    let (notifier, notify_thread) = KernelFuseNotifier::start(notify_fd);
    vfs.client()
        .coherence()
        .register_fuse_invalidator(Arc::clone(&notifier) as Arc<dyn FuseInvalidator>);

    let runtime = FuseUringRuntime {
        stopping,
        queue_wake_fds,
        forget_wake_fd,
        forget_thread: Some(forget_thread),
        queue_threads,
        queue_count: nr_queues,
    };

    Ok(FuseMountHandle::from_uring_runtime(
        ManuallyDrop::new(session),
        notifier,
        notify_thread,
        runtime,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::os::fd::FromRawFd;
    use std::os::unix::net::UnixStream;
    use std::time::Duration;
    use zulufs_client::{ZulufsClient, ZulufsClientConfig};
    use zulufs_common::{HostId, TargetId};
    use zulufs_io::IoDriver;
    use zulufs_kv::MemoryEngine;
    use zulufs_meta::{MetaServer, MetaServerConfig, PlacementConfig};
    use zulufs_storage::{
        StorageRpcServer, StorageRpcServerConfig, StorageTarget, StorageTargetConfig,
    };

    use crate::uring_proto::FuseWireOutHeader;
    use crate::vfs_ops::ZulufsVfsConfig;

    fn make_seqpacket_pair() -> (std::fs::File, OwnedFd) {
        let mut fds = [-1i32; 2];
        // SAFETY: `fds` is a writable 2-element int array; intentionally omit `SOCK_NONBLOCK` so
        // `daemon_end` starts blocking and tests `run_forget_drain_loop`'s `O_NONBLOCK` enforcement.
        let rc = unsafe {
            libc::socketpair(
                libc::AF_UNIX,
                libc::SOCK_SEQPACKET | libc::SOCK_CLOEXEC,
                0,
                fds.as_mut_ptr(),
            )
        };
        assert_eq!(rc, 0, "AF_UNIX SOCK_SEQPACKET socketpair failed");
        let tv = libc::timeval {
            tv_sec: 5,
            tv_usec: 0,
        };
        // SAFETY: `fds[0]` is a valid newly created socket descriptor and `tv` is an initialized `timeval`.
        unsafe {
            let _ = libc::setsockopt(
                fds[0],
                libc::SOL_SOCKET,
                libc::SO_RCVTIMEO,
                (&tv as *const libc::timeval).cast::<libc::c_void>(),
                size_of::<libc::timeval>() as libc::socklen_t,
            );
        }
        // SAFETY: `fds[0]` and `fds[1]` are uniquely owned fresh file descriptors from `socketpair`.
        unsafe {
            (
                std::fs::File::from_raw_fd(fds[0]),
                OwnedFd::from_raw_fd(fds[1]),
            )
        }
    }

    #[test]
    fn page_aligned_arena_prefaults_and_forget_drainer_enforces_nonblock_and_wakes_cleanly() {
        let ps = host_page_size();
        let arena = PageAlignedArena::allocate(ps * 3 + 128, ps).expect("allocate arena");
        assert_eq!(arena.len, ps * 4);
        assert_eq!(arena.as_iovec().iov_len, ps * 4);

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("tokio runtime");
        let tmp = tempfile::TempDir::new().expect("tempdir");
        let (meta, st_srv, client, fs) = rt.block_on(async {
            let kv = Arc::new(MemoryEngine::new());
            let meta = MetaServer::start(
                MetaServerConfig {
                    placement: PlacementConfig {
                        replication_factor: 1,
                        target_grace_ms: 60_000,
                        ..PlacementConfig::default()
                    },
                    ..MetaServerConfig::default()
                },
                kv,
            )
            .await
            .expect("start meta");
            let mut members = std::collections::BTreeMap::new();
            members.insert(1, meta.endpoint().clone());
            meta.initialize_cluster(members).await.expect("init raft");
            for _ in 0..100 {
                if meta.placement().is_leader() && meta.namespace().is_leader() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            meta.namespace().bootstrap_root().await.expect("bootstrap");

            let mut tcfg = StorageTargetConfig::miniaturized_for_test(tmp.path().join("t1"));
            tcfg.target_id = TargetId(1);
            tcfg.virtual_slices = 2;
            tcfg.workers = 2;
            tcfg.direct_io = false;
            tcfg.sync_wal = false;
            tcfg.sync_data_on_write = false;
            let target = Arc::new(
                StorageTarget::open_with_kv(
                    tcfg,
                    Arc::new(MemoryEngine::new()),
                    IoDriver::with_default_portable().expect("portable io"),
                )
                .await
                .expect("open target"),
            );
            let st_srv = StorageRpcServer::start(
                StorageRpcServerConfig {
                    target_id: TargetId(1),
                    host_id: HostId(1),
                    bind_addr: "127.0.0.1:0".into(),
                    meta_endpoints: vec![meta.endpoint().clone()],
                    boot_instance_id: 1,
                    heartbeat_interval: Duration::from_millis(250),
                },
                target,
            )
            .await
            .expect("start storage");
            st_srv.refresh_chain_table().await.expect("refresh chain");

            let client =
                ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
                    .await
                    .expect("connect client");
            let vfs = ZulufsVfs::new(Arc::clone(&client), ZulufsVfsConfig::default());
            let fs = ZulufsFuseFs::new(vfs, tokio::runtime::Handle::current());
            (meta, st_srv, client, fs)
        });

        let forget_hdr = FuseWireInHeader {
            len: (size_of::<FuseWireInHeader>() + size_of::<ForgetIn>()) as u32,
            opcode: FUSE_OPCODE_FORGET,
            unique: 1,
            nodeid: 1,
            ..FuseWireInHeader::default()
        };
        let forget_in = ForgetIn { nlookup: 1 };
        let mut forget_pkt = Vec::from(forget_hdr.to_ne_bytes());
        // SAFETY: `ForgetIn` is an 8-byte POD struct.
        forget_pkt.extend_from_slice(unsafe {
            std::slice::from_raw_parts(
                (&forget_in as *const ForgetIn).cast::<u8>(),
                size_of::<ForgetIn>(),
            )
        });

        let statfs_hdr = FuseWireInHeader {
            len: size_of::<FuseWireInHeader>() as u32,
            opcode: Opcode::Statfs as u32,
            unique: 77,
            nodeid: 1,
            ..FuseWireInHeader::default()
        };

        // Case A: Packet-preserving `SOCK_SEQPACKET` (matching `/dev/fuse` 1-packet-per-read)
        // left in blocking mode to verify `run_forget_drain_loop` enforces `O_NONBLOCK` itself.
        {
            let (mut kern_end, daemon_fd) = make_seqpacket_pair();
            let stopping = Arc::new(AtomicBool::new(false));
            let wake_fd = Arc::new(EventFd::new().expect("eventfd"));

            let stop_c = Arc::clone(&stopping);
            let wake_c = Arc::clone(&wake_fd);
            let fs_c = Arc::clone(&fs);
            let drainer = std::thread::spawn(move || {
                run_forget_drain_loop(daemon_fd, fs_c, 16 * 1024, stop_c, wake_c);
            });

            kern_end.write_all(&forget_pkt).expect("write forget");
            kern_end
                .write_all(&statfs_hdr.to_ne_bytes())
                .expect("write fallback statfs");
            let mut statfs_reply = vec![0u8; size_of::<FuseWireOutHeader>() + size_of::<Kstatfs>()];
            kern_end
                .read_exact(&mut statfs_reply)
                .expect("read fallback statfs reply");
            let oh = FuseWireOutHeader::from_ne_slice(&statfs_reply[..16]);
            assert_eq!(oh.unique, 77);
            assert_eq!(oh.error, 0);

            stopping.store(true, Ordering::Release);
            wake_fd.signal();
            drainer
                .join()
                .expect("drainer must exit cleanly on wake_fd");
        }

        // Case B: Coalesced multi-frame `SOCK_STREAM` burst (`[FORGET || STATFS]` in a single
        // read buffer) — drainer must walk every frame in `buf[..n]` without dropping trailing ops!
        {
            let (mut kern_end, daemon_end) = UnixStream::pair().expect("socketpair");
            kern_end
                .set_read_timeout(Some(Duration::from_secs(5)))
                .expect("set read timeout");
            let stopping = Arc::new(AtomicBool::new(false));
            let wake_fd = Arc::new(EventFd::new().expect("eventfd"));

            let mut coalesced = forget_pkt.clone();
            coalesced.extend_from_slice(&statfs_hdr.to_ne_bytes());
            kern_end
                .write_all(&coalesced)
                .expect("write coalesced forget+statfs before spawning drainer");

            let stop_c = Arc::clone(&stopping);
            let wake_c = Arc::clone(&wake_fd);
            let fs_c = Arc::clone(&fs);
            let drainer = std::thread::spawn(move || {
                run_forget_drain_loop(OwnedFd::from(daemon_end), fs_c, 16 * 1024, stop_c, wake_c);
            });

            let mut statfs_reply = vec![0u8; size_of::<FuseWireOutHeader>() + size_of::<Kstatfs>()];
            kern_end
                .read_exact(&mut statfs_reply)
                .expect("read fallback statfs reply after coalesced FORGET");
            let oh = FuseWireOutHeader::from_ne_slice(&statfs_reply[..16]);
            assert_eq!(oh.unique, 77);
            assert_eq!(oh.error, 0);

            stopping.store(true, Ordering::Release);
            wake_fd.signal();
            drainer
                .join()
                .expect("stream drainer must exit cleanly on wake_fd");
        }

        rt.block_on(async {
            client.shutdown();
            st_srv.shutdown();
            meta.shutdown().await;
        });
    }
}
