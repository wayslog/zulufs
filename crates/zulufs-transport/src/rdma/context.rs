//! Linux `rdma-mummy-sys` verbs context: device discovery, PD, non-blocking `ibv_comp_channel`,
//! `Weak`-guarded `eventfd` wakeup wiring, multi-`SuperRegion` `ibv_mr` registration retaining
//! ownership of [`AlignedBufferPool`] (`ADR-0004`), and safe RAII teardown flushing
//! `ibv_ack_cq_events` prior to `ibv_destroy_cq`.

use std::any::Any;
use std::collections::VecDeque;
use std::ffi::CStr;
use std::os::fd::RawFd;
use std::ptr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use rdma_mummy_sys::{
    IBV_GID_TYPE_ROCE_V2, ibv_access_flags, ibv_ack_cq_events, ibv_close_device, ibv_comp_channel,
    ibv_context, ibv_cq, ibv_create_comp_channel, ibv_create_cq, ibv_create_qp, ibv_dealloc_pd,
    ibv_dereg_mr, ibv_destroy_comp_channel, ibv_destroy_cq, ibv_destroy_qp, ibv_device_attr,
    ibv_free_device_list, ibv_get_cq_event, ibv_get_device_list, ibv_get_device_name, ibv_gid,
    ibv_gid_entry, ibv_modify_qp, ibv_mr, ibv_mtu, ibv_open_device, ibv_pd, ibv_port_attr,
    ibv_port_state, ibv_qp_attr, ibv_qp_attr_mask, ibv_qp_init_attr, ibv_qp_state, ibv_qp_type,
    ibv_query_device, ibv_query_gid, ibv_query_gid_ex, ibv_query_port, ibv_reg_mr,
    ibv_req_notify_cq, ibv_transport_type, ibv_wc,
};
use zulufs_common::{Result, ZulufsError};
use zulufs_io::{AlignedBufferPool, PollerWaker};

use crate::rdma::RdmaMrRole;
use crate::traits::ExternalDmaRegion;

const CQ_ACK_BATCH_THRESHOLD: u32 = 32;

/// Probes whether at least one InfiniBand/RoCE (`IBV_TRANSPORT_IB`) RDMA HCA / soft-RDMA
/// (`rdma_rxe`) device is present (skipping non-IB iWARP devices such as `siw0`).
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
    let mut ib_count = 0usize;
    if num_devices > 0 {
        for i in 0..num_devices as usize {
            // SAFETY: `i < num_devices`, so `list.add(i)` is within the returned device list.
            let dev = unsafe { *list.add(i) };
            if !dev.is_null()
                // SAFETY: `dev` is a valid non-null `ibv_device` pointer.
                && unsafe { (*dev).transport_type } == ibv_transport_type::IBV_TRANSPORT_IB
            {
                ib_count += 1;
            }
        }
    }
    // SAFETY: `list` is non-null and must always be freed even when `num_devices == 0`.
    unsafe { ibv_free_device_list(list) };
    if ib_count == 0 {
        return Err(ZulufsError::RdmaUnavailable(
            "0 IB/RoCE RDMA devices detected (falling back to TcpTransport)".into(),
        ));
    }
    Ok(ib_count)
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
    device_name: String,
    port_num: u8,
    sgid_index: u8,
    lid: u16,
    gid: [u8; 16],
    path_mtu: ibv_mtu::Type,
    cq_depth: usize,
    max_qp_wr: u32,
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

        struct SelectedHcaPort {
            ctx: *mut ibv_context,
            device_name: String,
            dev_attr: ibv_device_attr,
            port_num: u8,
            port_attr: ibv_port_attr,
            sgid_index: u8,
            gid_raw: [u8; 16],
            rank: u8,
        }

        // Scan all devices and ports for an `IBV_TRANSPORT_IB` device with an `IBV_PORT_ACTIVE`
        // port and a non-zero, RC-RTR-capable GID, clamping `path_mtu` to
        // `min(IBV_MTU_1024, active_mtu)` and preferring RoCE v2 IPv4-mapped GIDs (`P1-5`).
        // This skips non-RDMA Accelerated Networking VFs (e.g. Azure ConnectX VFs whose GID
        // tables are empty or reject `INIT2RTR_QP` with `EPROTO`).
        let mut selected: Option<SelectedHcaPort> = None;

        for dev_idx in 0..num_devices as usize {
            // SAFETY: `dev_idx < num_devices`, so `list.add(dev_idx)` is valid.
            let dev = unsafe { *list.add(dev_idx) };
            if dev.is_null() {
                continue;
            }
            // SAFETY: `dev` is a valid `ibv_device` from `ibv_get_device_list`.
            if unsafe { (*dev).transport_type } != ibv_transport_type::IBV_TRANSPORT_IB {
                continue;
            }
            // SAFETY: `dev` is a valid `ibv_device`; `ibv_get_device_name` returns a NUL-terminated string or null.
            let device_name = unsafe {
                let raw_name = ibv_get_device_name(dev);
                if raw_name.is_null() {
                    "<unknown>".to_owned()
                } else {
                    CStr::from_ptr(raw_name).to_string_lossy().into_owned()
                }
            };
            // SAFETY: `dev` is a valid `ibv_device`.
            let cand_ctx = unsafe { ibv_open_device(dev) };
            if cand_ctx.is_null() {
                continue;
            }
            let mut dev_attr: ibv_device_attr =
                // SAFETY: Zero-initializing POD C struct `ibv_device_attr`.
                unsafe { std::mem::zeroed() };
            // SAFETY: `cand_ctx` is a valid open `ibv_context`.
            if unsafe { ibv_query_device(cand_ctx, &mut dev_attr) } != 0 {
                // SAFETY: Closing device context after failed query.
                unsafe { ibv_close_device(cand_ctx) };
                continue;
            }
            let port_cnt = dev_attr.phys_port_cnt.max(1);
            let mut best_port: Option<(u8, ibv_port_attr, u8, u8, [u8; 16])> = None;
            for p in 1..=port_cnt {
                let mut port_attr: ibv_port_attr =
                    // SAFETY: Zero-initializing POD C struct `ibv_port_attr`.
                    unsafe { std::mem::zeroed() };
                // SAFETY: `cand_ctx` is valid; querying port `p`.
                if unsafe { ibv_query_port(cand_ctx, p, &mut port_attr) } != 0 {
                    continue;
                }
                if port_attr.state != ibv_port_state::IBV_PORT_ACTIVE {
                    continue;
                }
                let port_mtu = if port_attr.active_mtu >= ibv_mtu::IBV_MTU_256 {
                    ibv_mtu::IBV_MTU_1024.min(port_attr.active_mtu)
                } else {
                    ibv_mtu::IBV_MTU_1024
                };
                let candidates = collect_ranked_gids_for_port(cand_ctx, p, port_attr.gid_tbl_len);
                if let Some((rank, sgid_idx, gid_raw)) = probe_rc_qp_rtr_capable(
                    cand_ctx,
                    &dev_attr,
                    role,
                    p,
                    port_attr.lid,
                    port_mtu,
                    &candidates,
                ) && best_port.is_none_or(|(_, _, prev_rank, _, _)| rank > prev_rank)
                {
                    best_port = Some((p, port_attr, rank, sgid_idx, gid_raw));
                    if rank == 4 {
                        break;
                    }
                }
            }
            if let Some((p, port_attr, rank, sgid_idx, gid_raw)) = best_port
                && selected.as_ref().is_none_or(|prev| rank > prev.rank)
            {
                if let Some(prev) = selected.replace(SelectedHcaPort {
                    ctx: cand_ctx,
                    device_name,
                    dev_attr,
                    port_num: p,
                    port_attr,
                    sgid_index: sgid_idx,
                    gid_raw,
                    rank,
                }) {
                    // SAFETY: Closing superseded lower-ranked device context.
                    unsafe { ibv_close_device(prev.ctx) };
                }
                if rank == 4 {
                    break;
                }
                continue;
            }
            // SAFETY: No better active RC-RTR-capable port on this device; close before trying next.
            unsafe { ibv_close_device(cand_ctx) };
        }
        // SAFETY: Always free the device list once scanning finishes.
        unsafe { ibv_free_device_list(list) };

        let Some(SelectedHcaPort {
            ctx,
            device_name,
            dev_attr,
            port_num,
            port_attr,
            sgid_index: selected_sgid_index,
            gid_raw: selected_gid,
            rank: _,
        }) = selected
        else {
            return Err(ZulufsError::RdmaUnavailable(
                "no active IB/RoCE RDMA device port with valid RC-RTR-capable GID found".into(),
            ));
        };

        let path_mtu = if port_attr.active_mtu >= ibv_mtu::IBV_MTU_256 {
            ibv_mtu::IBV_MTU_1024.min(port_attr.active_mtu)
        } else {
            ibv_mtu::IBV_MTU_1024
        };
        let max_cqe = dev_attr.max_cqe.max(64);
        let clamped_cq_depth = cq_depth.clamp(64, max_cqe);
        let max_qp_wr = dev_attr.max_qp_wr.max(1) as u32;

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

        // SAFETY: `ctx` and `comp_channel` are valid; creating CQ clamped to HCA `max_cqe`.
        let cq = unsafe { ibv_create_cq(ctx, clamped_cq_depth, ptr::null_mut(), comp_channel, 0) };
        if cq.is_null() {
            // SAFETY: Teardown in reverse allocation order.
            unsafe {
                ibv_destroy_comp_channel(comp_channel);
                ibv_dealloc_pd(pd);
                ibv_close_device(ctx);
            }
            return Err(ZulufsError::RdmaUnavailable("ibv_create_cq failed".into()));
        }
        // SAFETY: `cq` is non-null; read actual kernel-allocated CQ depth.
        let actual_cq_depth = (unsafe { (*cq).cqe }).max(1) as usize;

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
            RdmaMrRole::StoragePeer | RdmaMrRole::Client => {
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

        Ok(Arc::new(Self {
            ctx,
            pd,
            comp_channel,
            cq,
            wake_eventfd,
            mrs,
            role,
            device_name,
            port_num,
            sgid_index: selected_sgid_index,
            lid: port_attr.lid,
            gid: selected_gid,
            path_mtu,
            cq_depth: actual_cq_depth,
            max_qp_wr,
            unacked_cq_events: AtomicU32::new(0),
            requeued_wcs: Mutex::new(VecDeque::new()),
            _pool: pool.clone(),
        }))
    }

    #[inline]
    pub fn device_name(&self) -> &str {
        &self.device_name
    }

    #[inline]
    pub fn path_mtu(&self) -> ibv_mtu::Type {
        self.path_mtu
    }

    #[inline]
    pub fn cq_depth(&self) -> usize {
        self.cq_depth
    }

    #[inline]
    pub fn max_qp_wr(&self) -> u32 {
        self.max_qp_wr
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
    pub fn sgid_index(&self) -> u8 {
        self.sgid_index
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

    /// Returns the remote `rkey` for `super_region_id` — STRICTLY forbidden on
    /// `RdmaMrRole::StorageServer` (`Client-Facing PD`, `ADR-0004`, `ADR-0015`).
    pub fn rkey_for_client_super_region(&self, super_region_id: usize) -> Result<u32> {
        if self.role == RdmaMrRole::StorageServer {
            return Err(ZulufsError::InvalidArgument(
                "ADR-0004/ADR-0015 violation: Client-Facing StorageServer PD must NEVER export internal SuperRegion rkey"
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

    /// Returns the remote `rkey` for `super_region_id` on `Peer-Cluster PD` (`RdmaMrRole::StoragePeer`)
    /// exclusively for storage-to-storage CRAQ forwarding and peer hydration (`ADR-0015`).
    pub fn rkey_for_peer_super_region(&self, super_region_id: usize) -> Result<u32> {
        if self.role != RdmaMrRole::StoragePeer {
            return Err(ZulufsError::InvalidArgument(format!(
                "ADR-0015 violation: peer SuperRegion rkey requires StoragePeer PD (got {:?})",
                self.role
            )));
        }
        self.rkey_for_client_super_region(super_region_id)
    }

    /// Registers an externally-owned contiguous memory arena (such as a per-`USRBIO Session`
    /// `/dev/shm` `ShmRegion`) via `ibv_reg_mr` under this context's Protection Domain (`ADR-0004`).
    ///
    /// # Safety
    /// Caller MUST guarantee `[base_ptr .. base_ptr + len)` remains validly mapped for the entire
    /// lifetime of `backing_owner`.
    pub unsafe fn register_external_region(
        self: &Arc<Self>,
        base_ptr: *mut u8,
        len: usize,
        backing_owner: Arc<dyn Any + Send + Sync>,
    ) -> Result<Arc<RegisteredExternalMr>> {
        if base_ptr.is_null() || len == 0 {
            return Err(ZulufsError::InvalidArgument(
                "cannot register null or zero-length external RDMA MR".into(),
            ));
        }
        let access = match self.role {
            RdmaMrRole::StorageServer => ibv_access_flags::IBV_ACCESS_LOCAL_WRITE.0,
            RdmaMrRole::StoragePeer | RdmaMrRole::Client => {
                ibv_access_flags::IBV_ACCESS_LOCAL_WRITE.0
                    | ibv_access_flags::IBV_ACCESS_REMOTE_READ.0
                    | ibv_access_flags::IBV_ACCESS_REMOTE_WRITE.0
            }
        } as libc::c_int;
        // SAFETY: `self.pd` is valid and caller guarantees `[base_ptr .. base_ptr + len)` stays
        // mapped for the lifetime of `backing_owner` (dropped AFTER `ibv_dereg_mr` in `Drop`).
        let mr = unsafe { ibv_reg_mr(self.pd, base_ptr.cast::<libc::c_void>(), len, access) };
        if mr.is_null() {
            let err = std::io::Error::last_os_error();
            return Err(ZulufsError::RdmaUnavailable(format!(
                "ibv_reg_mr failed for external region ({len} bytes): {err}"
            )));
        }
        // SAFETY: `mr` is non-null and freshly registered by `ibv_reg_mr`.
        let lkey = unsafe { (*mr).lkey };
        let rkey = match self.role {
            RdmaMrRole::StorageServer => None,
            RdmaMrRole::StoragePeer | RdmaMrRole::Client => {
                // SAFETY: `mr` is non-null and registered with remote access flags.
                Some(unsafe { (*mr).rkey })
            }
        };
        Ok(Arc::new(RegisteredExternalMr {
            ctx: Arc::clone(self),
            mr,
            base_ptr,
            len,
            lkey,
            rkey,
            _backing_owner: backing_owner,
        }))
    }

    /// Signals `wake_eventfd` to immediately wake a sleeping CQ poller thread.
    pub fn wake_poller(&self) {
        let val: u64 = 1;
        // SAFETY: `self.wake_eventfd` is valid and open for the entire lifetime of `self`.
        let _ = unsafe {
            libc::write(
                self.wake_eventfd,
                (&val as *const u64).cast::<libc::c_void>(),
                std::mem::size_of::<u64>(),
            )
        };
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

    /// Drains all requeued completions belonging strictly to `qpn`, preserving sibling QPs and
    /// returning their `wr_id`s so callers can release already-completed `PendingWr` entries even
    /// if a partial QP drain subsequently times out (`P0-6`).
    pub(crate) fn drain_requeued_for_qp(&self, qpn: u32) -> Vec<u64> {
        let mut q = self.requeued_wcs.lock();
        let mut drained_wr_ids = Vec::new();
        q.retain(|wc| {
            if wc.qp_num == qpn {
                drained_wr_ids.push(wc.wr_id);
                false
            } else {
                true
            }
        });
        drained_wr_ids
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

/// RAII handle for an externally mapped region (e.g., per-session `/dev/shm` `ShmRegion`)
/// pinned with `ibv_reg_mr`.
///
/// Field drop order guarantees `Drop::drop` runs `ibv_dereg_mr` strictly BEFORE `_backing_owner`
/// unmaps the memory AND strictly BEFORE `ctx` destroys the `ibv_pd`.
pub struct RegisteredExternalMr {
    mr: *mut ibv_mr,
    base_ptr: *mut u8,
    len: usize,
    lkey: u32,
    rkey: Option<u32>,
    _backing_owner: Arc<dyn Any + Send + Sync>,
    ctx: Arc<RdmaContext>,
}

// SAFETY: `ibv_mr` is thread-safe for concurrent DMA/RDMA access and exclusively deregistered on Drop.
unsafe impl Send for RegisteredExternalMr {}
// SAFETY: Shared read-only inspection of `base_ptr`/`len`/`lkey`/`rkey` is thread-safe.
unsafe impl Sync for RegisteredExternalMr {}

impl RegisteredExternalMr {
    #[inline]
    pub fn lkey(&self) -> u32 {
        self.lkey
    }

    #[inline]
    pub fn rkey(&self) -> Option<u32> {
        self.rkey
    }

    #[inline]
    pub fn context(&self) -> &Arc<RdmaContext> {
        &self.ctx
    }
}

impl ExternalDmaRegion for RegisteredExternalMr {
    #[inline]
    fn base_ptr(&self) -> *mut u8 {
        self.base_ptr
    }

    #[inline]
    fn len(&self) -> usize {
        self.len
    }

    #[inline]
    fn rdma_rkey(&self) -> Option<u32> {
        self.rkey
    }

    #[inline]
    fn rdma_lkey(&self) -> Option<u32> {
        Some(self.lkey)
    }
}

impl Drop for RegisteredExternalMr {
    fn drop(&mut self) {
        if !self.mr.is_null() {
            // SAFETY: `self.mr` was registered by `ibv_reg_mr` on `self.ctx.pd`, and both
            // `self._backing_owner` and `self.ctx` remain alive until AFTER `Drop::drop` returns!
            unsafe { ibv_dereg_mr(self.mr) };
            self.mr = ptr::null_mut();
        }
    }
}

fn rank_gid_entry(raw: [u8; 16], is_roce_v2: bool) -> Option<u8> {
    if !raw.iter().any(|&b| b != 0) {
        return None;
    }
    let is_ipv4_mapped = raw[..10].iter().all(|&b| b == 0) && raw[10] == 0xFF && raw[11] == 0xFF;
    let rank = if is_roce_v2 && is_ipv4_mapped {
        4
    } else if is_roce_v2 {
        3
    } else if is_ipv4_mapped {
        2
    } else {
        1
    };
    Some(rank)
}

fn collect_ranked_gids_for_port(
    ctx: *mut ibv_context,
    port_num: u8,
    gid_tbl_len: libc::c_int,
) -> Vec<(u8, u8, [u8; 16])> {
    if gid_tbl_len <= 0 {
        return Vec::new();
    }
    let max_idx = gid_tbl_len.min(256) as u32;
    let mut ranked = Vec::new();
    for idx in 0..max_idx {
        let mut entry: ibv_gid_entry =
            // SAFETY: Zero-initializing POD C struct `ibv_gid_entry`.
            unsafe { std::mem::zeroed() };
        // SAFETY: `ctx` is valid; probing extended GID entry `idx` on `port_num`.
        let ex_rc = unsafe { ibv_query_gid_ex(ctx, u32::from(port_num), idx, &mut entry, 0) };
        let (raw, is_roce_v2) = if ex_rc == 0 {
            // SAFETY: `entry.gid.raw` is a `[u8; 16]` view of the 128-bit GID union.
            let raw = unsafe { entry.gid.raw };
            #[allow(clippy::unnecessary_cast)]
            let roce_v2_type = IBV_GID_TYPE_ROCE_V2 as u32;
            (raw, entry.gid_type == roce_v2_type)
        } else {
            let mut cand: ibv_gid =
                // SAFETY: Zero-initializing POD C union `ibv_gid`.
                unsafe { std::mem::zeroed() };
            // SAFETY: `ctx` is valid; fallback legacy `ibv_query_gid` probe.
            if unsafe { ibv_query_gid(ctx, port_num, idx as libc::c_int, &mut cand) } != 0 {
                continue;
            }
            // SAFETY: `cand.raw` is a `[u8; 16]` view of the 128-bit GID union.
            (unsafe { cand.raw }, false)
        };
        if let Some(rank) = rank_gid_entry(raw, is_roce_v2) {
            ranked.push((rank, idx as u8, raw));
        }
    }
    ranked.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    ranked
}

fn probe_rc_qp_rtr_capable(
    ctx: *mut ibv_context,
    dev_attr: &ibv_device_attr,
    role: RdmaMrRole,
    port_num: u8,
    lid: u16,
    path_mtu: ibv_mtu::Type,
    candidates: &[(u8, u8, [u8; 16])],
) -> Option<(u8, u8, [u8; 16])> {
    if candidates.is_empty() {
        return None;
    }
    // SAFETY: `ctx` is a valid open `ibv_context`.
    let probe_pd = unsafe { rdma_mummy_sys::ibv_alloc_pd(ctx) };
    if probe_pd.is_null() {
        return None;
    }
    let cq_entries = 16.min(dev_attr.max_cqe.max(1));
    // SAFETY: `ctx` is valid; allocating a minimal temporary CQ for the RTR probe.
    let probe_cq = unsafe { ibv_create_cq(ctx, cq_entries, ptr::null_mut(), ptr::null_mut(), 0) };
    if probe_cq.is_null() {
        // SAFETY: Clean up `probe_pd` on CQ creation failure.
        unsafe { ibv_dealloc_pd(probe_pd) };
        return None;
    }
    let qp_access_flags = match role {
        RdmaMrRole::StorageServer => 0,
        RdmaMrRole::StoragePeer | RdmaMrRole::Client => {
            ibv_access_flags::IBV_ACCESS_REMOTE_READ.0 | ibv_access_flags::IBV_ACCESS_REMOTE_WRITE.0
        }
    };
    let mut matched = None;
    for &(rank, sgid_idx, gid_raw) in candidates {
        let mut init_attr: ibv_qp_init_attr =
            // SAFETY: Zero-initializing POD C struct `ibv_qp_init_attr`.
            unsafe { std::mem::zeroed() };
        init_attr.send_cq = probe_cq;
        init_attr.recv_cq = probe_cq;
        init_attr.qp_type = ibv_qp_type::IBV_QPT_RC;
        init_attr.cap.max_send_wr = 1;
        init_attr.cap.max_recv_wr = 1;
        init_attr.cap.max_send_sge = 1;
        init_attr.cap.max_recv_sge = 1;

        // SAFETY: `probe_pd` and `probe_cq` are valid temporary handles.
        let qp_a = unsafe { ibv_create_qp(probe_pd, &mut init_attr) };
        let mut init_attr_b = init_attr;
        // SAFETY: `probe_pd` and `probe_cq` are valid temporary handles.
        let qp_b = unsafe { ibv_create_qp(probe_pd, &mut init_attr_b) };
        if qp_a.is_null() || qp_b.is_null() {
            if !qp_a.is_null() {
                // SAFETY: Cleaning up created probe QP.
                unsafe { ibv_destroy_qp(qp_a) };
            }
            if !qp_b.is_null() {
                // SAFETY: Cleaning up created probe QP.
                unsafe { ibv_destroy_qp(qp_b) };
            }
            break;
        }

        let mut init: ibv_qp_attr =
            // SAFETY: Zero-initializing POD C struct `ibv_qp_attr`.
            unsafe { std::mem::zeroed() };
        init.qp_state = ibv_qp_state::IBV_QPS_INIT;
        init.pkey_index = 0;
        init.port_num = port_num;
        init.qp_access_flags = qp_access_flags;
        let init_mask = ibv_qp_attr_mask::IBV_QP_STATE.0
            | ibv_qp_attr_mask::IBV_QP_PKEY_INDEX.0
            | ibv_qp_attr_mask::IBV_QP_PORT.0
            | ibv_qp_attr_mask::IBV_QP_ACCESS_FLAGS.0;
        // SAFETY: `qp_a` is valid and `init` matches `init_mask`.
        let init_rc = unsafe { ibv_modify_qp(qp_a, &mut init, init_mask as libc::c_int) };
        let rtr_rc = if init_rc == 0 {
            let mut rtr: ibv_qp_attr =
                // SAFETY: Zero-initializing POD C struct `ibv_qp_attr`.
                unsafe { std::mem::zeroed() };
            rtr.qp_state = ibv_qp_state::IBV_QPS_RTR;
            rtr.path_mtu = path_mtu;
            // SAFETY: `qp_b` is valid and non-null.
            rtr.dest_qp_num = unsafe { (*qp_b).qp_num };
            rtr.rq_psn = 0;
            rtr.max_dest_rd_atomic = 1;
            rtr.min_rnr_timer = 12;
            rtr.ah_attr.dlid = lid;
            rtr.ah_attr.port_num = port_num;
            rtr.ah_attr.is_global = 1;
            rtr.ah_attr.grh.sgid_index = sgid_idx;
            rtr.ah_attr.grh.hop_limit = 64;
            rtr.ah_attr.grh.dgid.raw = gid_raw;
            let rtr_mask = ibv_qp_attr_mask::IBV_QP_STATE.0
                | ibv_qp_attr_mask::IBV_QP_AV.0
                | ibv_qp_attr_mask::IBV_QP_PATH_MTU.0
                | ibv_qp_attr_mask::IBV_QP_DEST_QPN.0
                | ibv_qp_attr_mask::IBV_QP_RQ_PSN.0
                | ibv_qp_attr_mask::IBV_QP_MAX_DEST_RD_ATOMIC.0
                | ibv_qp_attr_mask::IBV_QP_MIN_RNR_TIMER.0;
            // SAFETY: `qp_a` is in INIT and `rtr` matches `rtr_mask`.
            unsafe { ibv_modify_qp(qp_a, &mut rtr, rtr_mask as libc::c_int) }
        } else {
            init_rc
        };

        // SAFETY: Always destroy both temporary probe QPs before trying the next candidate or returning.
        unsafe {
            ibv_destroy_qp(qp_a);
            ibv_destroy_qp(qp_b);
        }
        if init_rc == 0 && rtr_rc == 0 {
            matched = Some((rank, sgid_idx, gid_raw));
            break;
        }
    }
    // SAFETY: Teardown temporary CQ then PD in reverse allocation order.
    unsafe {
        ibv_destroy_cq(probe_cq);
        ibv_dealloc_pd(probe_pd);
    }
    matched
}

unsafe fn ibv_alloc_pd_checked(ctx: *mut ibv_context) -> Result<*mut ibv_pd> {
    // SAFETY: Caller guarantees `ctx` is a valid open `ibv_context`.
    let pd = unsafe { rdma_mummy_sys::ibv_alloc_pd(ctx) };
    if pd.is_null() {
        return Err(ZulufsError::RdmaUnavailable("ibv_alloc_pd failed".into()));
    }
    Ok(pd)
}

#[cfg(test)]
mod tests {
    use super::rank_gid_entry;

    #[test]
    fn rank_gid_entry_rejects_all_zero_and_orders_valid_gids() {
        assert_eq!(rank_gid_entry([0u8; 16], false), None);
        assert_eq!(rank_gid_entry([0u8; 16], true), None);

        let ipv4_mapped = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xFF, 0xFF, 10, 0, 0, 1];
        let ipv6_ll = [0xFE, 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
        assert_eq!(rank_gid_entry(ipv4_mapped, true), Some(4));
        assert_eq!(rank_gid_entry(ipv6_ll, true), Some(3));
        assert_eq!(rank_gid_entry(ipv4_mapped, false), Some(2));
        assert_eq!(rank_gid_entry(ipv6_ll, false), Some(1));
    }
}
