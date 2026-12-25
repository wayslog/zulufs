//! Linux `rdma-mummy-sys` verbs context: device discovery, PD, non-blocking `ibv_comp_channel`,
//! `Weak`-guarded `eventfd` wakeup wiring, multi-`SuperRegion` `ibv_mr` registration retaining
//! ownership of [`AlignedBufferPool`] (`ADR-0004`), and safe RAII teardown flushing
//! `ibv_ack_cq_events` prior to `ibv_destroy_cq`.

use std::collections::VecDeque;
use std::os::fd::RawFd;
use std::ptr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use rdma_mummy_sys::{
    ibv_access_flags, ibv_ack_cq_events, ibv_close_device, ibv_comp_channel, ibv_context, ibv_cq,
    ibv_create_comp_channel, ibv_create_cq, ibv_dealloc_pd, ibv_dereg_mr, ibv_destroy_comp_channel,
    ibv_destroy_cq, ibv_free_device_list, ibv_get_cq_event, ibv_get_device_list, ibv_gid, ibv_mr,
    ibv_open_device, ibv_pd, ibv_port_attr, ibv_query_gid, ibv_query_port, ibv_reg_mr,
    ibv_req_notify_cq, ibv_wc,
};
use zulufs_common::{Result, ZulufsError};
use zulufs_io::{AlignedBufferPool, PollerWaker};

use crate::rdma::RdmaMrRole;

const CQ_ACK_BATCH_THRESHOLD: u32 = 32;

/// Probes whether at least one RDMA HCA / soft-RDMA (`rdma_rxe` / `siw`) device is present.
pub fn probe_rdma_devices() -> Result<usize> {
    let mut num_devices: libc::c_int = 0;
    // SAFETY: `ibv_get_device_list` writes the count to `num_devices` (zero-initialized because
    // `rdma-mummy-sys` leaves it untouched when `libibverbs.so.1` is absent).
    let list = unsafe { ibv_get_device_list(&mut num_devices) };
    if list.is_null() {
        return Err(ZulufsError::RdmaUnavailable(
            "ibv_get_device_list returned null (no libibverbs provider or HCA)".into(),
        ));
    }
    let count = if num_devices > 0 {
        num_devices as usize
    } else {
        0
    };
    // SAFETY: `list` is non-null and must always be freed even when `num_devices == 0`.
    unsafe { ibv_free_device_list(list) };
    if count == 0 {
        return Err(ZulufsError::RdmaUnavailable(
            "0 RDMA devices detected (falling back to TcpTransport)".into(),
        ));
    }
    Ok(count)
}

#[derive(Debug, Clone, Copy)]
struct MrEntry {
    mr: *mut ibv_mr,
    base_addr: u64,
    len: usize,
}

/// Safe RAII wrapper over a Linux `ibv_context`, `ibv_pd`, `ibv_comp_channel`, `ibv_cq`,
/// wakeup `eventfd`, and per-`SuperRegion` `ibv_mr` registrations.
///
/// Retains `_pool: AlignedBufferPool` so `mmap`ed Super-Region pages stay pinned and mapped until
/// AFTER `Drop::drop` deregisters every `ibv_mr` (`P0-3`).
pub struct RdmaContext {
    ctx: *mut ibv_context,
    pd: *mut ibv_pd,
    comp_channel: *mut ibv_comp_channel,
    cq: *mut ibv_cq,
    wake_eventfd: RawFd,
    mrs: Vec<MrEntry>,
    role: RdmaMrRole,
    port_num: u8,
    lid: u16,
    gid: [u8; 16],
    unacked_cq_events: AtomicU32,
    /// Requeued completions belonging to sibling QPs observed while draining a failed QP (`P0-4`).
    requeued_wcs: Mutex<VecDeque<ibv_wc>>,
    /// Kept as last field so it drops strictly AFTER `Drop::drop` calls `ibv_dereg_mr`!
    _pool: AlignedBufferPool,
}

// SAFETY: `RdmaContext` owns its verbs handles exclusively and synchronizes mutable state via
// atomics/mutexes; libibverbs PD/MR/CQ handles are safe to share across threads.
unsafe impl Send for RdmaContext {}
// SAFETY: Shared read-only access to PD/MR/CQ pointers and atomic/mutex state is thread-safe.
unsafe impl Sync for RdmaContext {}

impl RdmaContext {
    /// Opens the first available RDMA HCA and registers every `SuperRegion` in `pool` as an `ibv_mr`.
    ///
    /// On `0` devices, missing `libibverbs.so.1`, `fcntl` failure, or `RLIMIT_MEMLOCK` `ENOMEM`/`EPERM`,
    /// cleans up all partially allocated resources and returns `Err(ZulufsError::RdmaUnavailable(_))`.
    pub fn open(pool: &AlignedBufferPool, role: RdmaMrRole, cq_depth: i32) -> Result<Arc<Self>> {
        let mut num_devices: libc::c_int = 0;
        // SAFETY: `num_devices` is zero-initialized before invoking `ibv_get_device_list`.
        let list = unsafe { ibv_get_device_list(&mut num_devices) };
        if list.is_null() {
            return Err(ZulufsError::RdmaUnavailable(
                "ibv_get_device_list returned null".into(),
            ));
        }
        if num_devices <= 0 {
            // SAFETY: Non-null device list must be freed even when empty.
            unsafe { ibv_free_device_list(list) };
            return Err(ZulufsError::RdmaUnavailable("no RDMA devices found".into()));
        }

        // SAFETY: `num_devices > 0`, so `*list` is a valid device pointer.
        let dev = unsafe { *list };
        // SAFETY: `dev` is a valid `ibv_device` from `ibv_get_device_list`.
        let ctx = unsafe { ibv_open_device(dev) };
        // SAFETY: Free the device list immediately after opening the chosen device.
        unsafe { ibv_free_device_list(list) };
        if ctx.is_null() {
            return Err(ZulufsError::RdmaUnavailable(
                "ibv_open_device returned null".into(),
            ));
        }

        // SAFETY: `ctx` is a valid open `ibv_context`.
        let pd = match unsafe { ibv_alloc_pd_checked(ctx) } {
            Ok(pd) => pd,
            Err(err) => {
                // SAFETY: Cleaning up `ctx` after PD allocation failure.
                unsafe { ibv_close_device(ctx) };
                return Err(err);
            }
        };

        // SAFETY: `ctx` is valid.
        let comp_channel = unsafe { ibv_create_comp_channel(ctx) };
        if comp_channel.is_null() {
            // SAFETY: Clean up `pd` and `ctx` on failure.
            unsafe {
                ibv_dealloc_pd(pd);
                ibv_close_device(ctx);
            }
            return Err(ZulufsError::RdmaUnavailable(
                "ibv_create_comp_channel failed".into(),
            ));
        }

        // Mandatory `O_NONBLOCK` on `comp_channel->fd`; fail cleanly if `fcntl` fails (`P0-3`).
        // SAFETY: `comp_channel` is valid and non-null.
        let cc_fd = unsafe { (*comp_channel).fd };
        // SAFETY: Standard POSIX `fcntl(F_GETFL)` on valid fd.
        let flags = unsafe { libc::fcntl(cc_fd, libc::F_GETFL) };
        let set_rc = if flags >= 0 {
            // SAFETY: Standard POSIX `fcntl(F_SETFL)` setting `O_NONBLOCK` on valid fd.
            unsafe { libc::fcntl(cc_fd, libc::F_SETFL, flags | libc::O_NONBLOCK) }
        } else {
            -1
        };
        if flags < 0 || set_rc < 0 {
            let err = std::io::Error::last_os_error();
            // SAFETY: Teardown in reverse order on fcntl failure.
            unsafe {
                ibv_destroy_comp_channel(comp_channel);
                ibv_dealloc_pd(pd);
                ibv_close_device(ctx);
            }
            return Err(ZulufsError::Io(err));
        }

        // SAFETY: `ctx` and `comp_channel` are valid; creating CQ with depth `cq_depth.max(64)`.
        let cq = unsafe { ibv_create_cq(ctx, cq_depth.max(64), ptr::null_mut(), comp_channel, 0) };
        if cq.is_null() {
            // SAFETY: Teardown in reverse allocation order.
            unsafe {
                ibv_destroy_comp_channel(comp_channel);
                ibv_dealloc_pd(pd);
                ibv_close_device(ctx);
            }
            return Err(ZulufsError::RdmaUnavailable("ibv_create_cq failed".into()));
        }

        // SAFETY: Creating a non-blocking, close-on-exec Linux `eventfd` for `PollerWaker`.
        let wake_eventfd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if wake_eventfd < 0 {
            let err = std::io::Error::last_os_error();
            // SAFETY: Teardown in reverse allocation order.
            unsafe {
                ibv_destroy_cq(cq);
                ibv_destroy_comp_channel(comp_channel);
                ibv_dealloc_pd(pd);
                ibv_close_device(ctx);
            }
            return Err(ZulufsError::Io(err));
        }

        let access = match role {
            RdmaMrRole::StorageServer => ibv_access_flags::IBV_ACCESS_LOCAL_WRITE.0,
            RdmaMrRole::Client => {
                ibv_access_flags::IBV_ACCESS_LOCAL_WRITE.0
                    | ibv_access_flags::IBV_ACCESS_REMOTE_READ.0
                    | ibv_access_flags::IBV_ACCESS_REMOTE_WRITE.0
            }
        } as libc::c_int;

        let iovecs = pool.super_region_iovecs();
        let mut mrs: Vec<MrEntry> = Vec::with_capacity(iovecs.len());
        for (sr_id, iov) in iovecs.iter().enumerate() {
            // SAFETY: Each `libc::iovec` points to a live `mmap`ed aligned SuperRegion owned by `pool`.
            let mr = unsafe { ibv_reg_mr(pd, iov.iov_base, iov.iov_len, access) };
            if mr.is_null() {
                let err = std::io::Error::last_os_error();
                for prev in mrs {
                    // SAFETY: `prev.mr` was registered by `ibv_reg_mr` above.
                    unsafe { ibv_dereg_mr(prev.mr) };
                }
                // SAFETY: Clean up all remaining verbs handles + eventfd.
                unsafe {
                    libc::close(wake_eventfd);
                    ibv_destroy_cq(cq);
                    ibv_destroy_comp_channel(comp_channel);
                    ibv_dealloc_pd(pd);
                    ibv_close_device(ctx);
                }
                return Err(ZulufsError::RdmaUnavailable(format!(
                    "ibv_reg_mr failed for SuperRegion {sr_id} ({} bytes): {err}",
                    iov.iov_len
                )));
            }
            mrs.push(MrEntry {
                mr,
                base_addr: iov.iov_base as u64,
                len: iov.iov_len,
            });
        }

        let port_num = 1u8;
        let mut port_attr: ibv_port_attr =
            // SAFETY: Zero-initializing POD C struct `ibv_port_attr`.
            unsafe { std::mem::zeroed() };
        // SAFETY: `ctx` is valid; querying port 1 attributes directly.
        let qp_rc = unsafe { ibv_query_port(ctx, port_num, &mut port_attr) };
        let mut gid: ibv_gid =
            // SAFETY: Zero-initializing POD C union `ibv_gid`.
            unsafe { std::mem::zeroed() };
        // SAFETY: `ctx` is valid; querying GID index 0 on port 1.
        let qg_rc = unsafe { ibv_query_gid(ctx, port_num, 0, &mut gid) };
        if qp_rc != 0 || qg_rc != 0 {
            for prev in mrs {
                // SAFETY: `prev.mr` was registered above.
                unsafe { ibv_dereg_mr(prev.mr) };
            }
            // SAFETY: Teardown all verbs handles + eventfd on port/GID query failure.
            unsafe {
                libc::close(wake_eventfd);
                ibv_destroy_cq(cq);
                ibv_destroy_comp_channel(comp_channel);
                ibv_dealloc_pd(pd);
                ibv_close_device(ctx);
            }
            return Err(ZulufsError::RdmaUnavailable(format!(
                "ibv_query_port/gid failed: port_rc={qp_rc}, gid_rc={qg_rc}"
            )));
        }
        // SAFETY: `gid.raw` is a `[u8; 16]` view of the 128-bit GID union.
        let gid_bytes = unsafe { gid.raw };

        Ok(Arc::new(Self {
            ctx,
            pd,
            comp_channel,
            cq,
            wake_eventfd,
            mrs,
            role,
            port_num,
            lid: port_attr.lid,
            gid: gid_bytes,
            unacked_cq_events: AtomicU32::new(0),
            requeued_wcs: Mutex::new(VecDeque::new()),
            _pool: pool.clone(),
        }))
    }

    #[inline]
    pub fn pd(&self) -> *mut ibv_pd {
        self.pd
    }

    #[inline]
    pub fn cq(&self) -> *mut ibv_cq {
        self.cq
    }

    #[inline]
    pub fn comp_channel_fd(&self) -> RawFd {
        // SAFETY: `comp_channel` is valid for the lifetime of `self`.
        unsafe { (*self.comp_channel).fd }
    }

    #[inline]
    pub fn wake_eventfd(&self) -> RawFd {
        self.wake_eventfd
    }

    #[inline]
    pub fn role(&self) -> RdmaMrRole {
        self.role
    }

    #[inline]
    pub fn port_num(&self) -> u8 {
        self.port_num
    }

    #[inline]
    pub fn lid(&self) -> u16 {
        self.lid
    }

    #[inline]
    pub fn gid(&self) -> [u8; 16] {
        self.gid
    }

    /// Validates `[local_addr, local_addr + len)` lies strictly inside `mrs[super_region_id]`
    /// and returns its `lkey` (`P0-4`).
    pub fn validated_lkey_for_range(
        &self,
        super_region_id: usize,
        local_addr: u64,
        len: u32,
    ) -> Result<u32> {
        let entry = self.mrs.get(super_region_id).ok_or_else(|| {
            ZulufsError::InvalidArgument(format!(
                "super_region_id {super_region_id} out of MR table bounds ({})",
                self.mrs.len()
            ))
        })?;
        let end = local_addr
            .checked_add(u64::from(len))
            .ok_or_else(|| ZulufsError::InvalidArgument("local MR range overflow".into()))?;
        let mr_end = entry.base_addr.saturating_add(entry.len as u64);
        if local_addr < entry.base_addr || end > mr_end {
            return Err(ZulufsError::InvalidArgument(format!(
                "local range [{local_addr:#x}..{end:#x}) outside SuperRegion {super_region_id} MR"
            )));
        }
        // SAFETY: `entry.mr` is valid for the lifetime of `self`.
        Ok(unsafe { (*entry.mr).lkey })
    }

    /// Returns the local `lkey` for `super_region_id`.
    pub fn lkey_for_super_region(&self, super_region_id: usize) -> Result<u32> {
        let entry = self.mrs.get(super_region_id).ok_or_else(|| {
            ZulufsError::InvalidArgument(format!(
                "super_region_id {super_region_id} out of MR table bounds ({})",
                self.mrs.len()
            ))
        })?;
        // SAFETY: `entry.mr` is valid for the lifetime of `self`.
        Ok(unsafe { (*entry.mr).lkey })
    }

    /// Returns the remote `rkey` for `super_region_id` — STRICTLY forbidden on `StorageServer` (`ADR-0004`).
    pub fn rkey_for_client_super_region(&self, super_region_id: usize) -> Result<u32> {
        if self.role == RdmaMrRole::StorageServer {
            return Err(ZulufsError::InvalidArgument(
                "ADR-0004 violation: StorageServer must NEVER export internal SuperRegion rkey"
                    .into(),
            ));
        }
        let entry = self.mrs.get(super_region_id).ok_or_else(|| {
            ZulufsError::InvalidArgument(format!(
                "super_region_id {super_region_id} out of MR table bounds ({})",
                self.mrs.len()
            ))
        })?;
        // SAFETY: `entry.mr` is valid for the lifetime of `self`.
        Ok(unsafe { (*entry.mr).rkey })
    }

    /// Wires `waker` with a `Weak<RdmaContext>` so `PollerWaker::wake()` NEVER writes to a
    /// closed/reused `wake_eventfd` after `RdmaContext::drop` (`P0-3`).
    pub fn bind_poller_waker(self: &Arc<Self>, waker: &PollerWaker) {
        let weak: Weak<Self> = Arc::downgrade(self);
        waker.set_wake_hook(Arc::new(move || {
            if let Some(ctx) = weak.upgrade() {
                let val: u64 = 1;
                // SAFETY: `ctx` is live so `ctx.wake_eventfd` is guaranteed open.
                let _ = unsafe {
                    libc::write(
                        ctx.wake_eventfd,
                        (&val as *const u64).cast::<libc::c_void>(),
                        std::mem::size_of::<u64>(),
                    )
                };
            }
        }));
    }

    pub(crate) fn push_requeued_wc(&self, wc: ibv_wc) {
        self.requeued_wcs.lock().push_back(wc);
        let val: u64 = 1;
        // SAFETY: `self.wake_eventfd` is owned and open for the entire lifetime of `self`.
        let _ = unsafe {
            libc::write(
                self.wake_eventfd,
                (&val as *const u64).cast::<libc::c_void>(),
                std::mem::size_of::<u64>(),
            )
        };
    }

    /// Drains all requeued completions belonging strictly to `qpn`, preserving sibling QPs.
    pub(crate) fn drain_requeued_for_qp(&self, qpn: u32) -> usize {
        let mut q = self.requeued_wcs.lock();
        let before = q.len();
        q.retain(|wc| wc.qp_num != qpn);
        before.saturating_sub(q.len())
    }

    pub(crate) fn pop_requeued_wcs(&self, max: usize) -> Vec<ibv_wc> {
        let mut q = self.requeued_wcs.lock();
        let mut out = Vec::with_capacity(q.len().min(max));
        while out.len() < max {
            let Some(wc) = q.pop_front() else {
                break;
            };
            out.push(wc);
        }
        out
    }

    /// Arms kernel completion notification on the CQ (`ibv_req_notify_cq(cq, 0)`).
    pub fn arm_cq_notify(&self) {
        // SAFETY: `self.cq` is a valid `ibv_cq`.
        let _ = unsafe { ibv_req_notify_cq(self.cq, 0) };
    }

    /// Drains all ready non-blocking `ibv_comp_channel` events and batch-acknowledges them.
    pub fn drain_cq_events(&self) -> u32 {
        let mut drained = 0u32;
        loop {
            let mut ev_cq: *mut ibv_cq = ptr::null_mut();
            let mut ev_ctx: *mut libc::c_void = ptr::null_mut();
            // SAFETY: `comp_channel` is valid and configured with `O_NONBLOCK`.
            let rc = unsafe { ibv_get_cq_event(self.comp_channel, &mut ev_cq, &mut ev_ctx) };
            if rc != 0 {
                break;
            }
            drained = drained.saturating_add(1);
        }
        if drained > 0 {
            let total = self.unacked_cq_events.fetch_add(drained, Ordering::AcqRel) + drained;
            if total >= CQ_ACK_BATCH_THRESHOLD {
                self.flush_cq_event_acks();
            }
        }
        drained
    }

    /// Drains any pending wakeup counter from `wake_eventfd`.
    pub fn drain_wake_eventfd(&self) {
        let mut buf: u64 = 0;
        // SAFETY: Reading 8 bytes from a non-blocking `eventfd`.
        let _ = unsafe {
            libc::read(
                self.wake_eventfd,
                (&mut buf as *mut u64).cast::<libc::c_void>(),
                std::mem::size_of::<u64>(),
            )
        };
    }

    /// Flushes all accumulated `unacked_cq_events` via `ibv_ack_cq_events` (mandatory before `ibv_destroy_cq`).
    pub fn flush_cq_event_acks(&self) {
        let count = self.unacked_cq_events.swap(0, Ordering::AcqRel);
        if count > 0 {
            // SAFETY: `self.cq` is valid and `count` matches exact unacknowledged `ibv_get_cq_event` calls.
            unsafe { ibv_ack_cq_events(self.cq, count) };
        }
    }
}

impl Drop for RdmaContext {
    fn drop(&mut self) {
        let _ = self.drain_cq_events();
        self.flush_cq_event_acks();
        for entry in self.mrs.drain(..) {
            // SAFETY: Each `entry.mr` was registered by `ibv_reg_mr` in `open`, and `self._pool`
            // is still alive until after `Drop::drop` returns!
            unsafe { ibv_dereg_mr(entry.mr) };
        }
        // SAFETY: Teardown in strict reverse dependency order: CQ -> comp_channel -> PD -> ctx -> eventfd.
        unsafe {
            ibv_destroy_cq(self.cq);
            ibv_destroy_comp_channel(self.comp_channel);
            ibv_dealloc_pd(self.pd);
            ibv_close_device(self.ctx);
            libc::close(self.wake_eventfd);
        }
    }
}

unsafe fn ibv_alloc_pd_checked(ctx: *mut ibv_context) -> Result<*mut ibv_pd> {
    // SAFETY: Caller guarantees `ctx` is a valid open `ibv_context`.
    let pd = unsafe { rdma_mummy_sys::ibv_alloc_pd(ctx) };
    if pd.is_null() {
        return Err(ZulufsError::RdmaUnavailable("ibv_alloc_pd failed".into()));
    }
    Ok(pd)
}
