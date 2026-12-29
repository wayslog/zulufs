//! Server-initiated one-sided `IBV_WR_RDMA_WRITE` / `IBV_WR_RDMA_READ` posting with MR range
//! validation and [`AdaptiveHybridPoller`] fused CQ polling over `[ibv_comp_channel.fd, wake_eventfd]`.

use std::ptr;
use std::time::Duration;

use rdma_mummy_sys::{
    ibv_poll_cq, ibv_post_send, ibv_send_flags, ibv_send_wr, ibv_sge, ibv_wc, ibv_wc_status,
    ibv_wr_opcode,
};
use zulufs_common::{Result, RmaWindowDesc, ZulufsError};
use zulufs_io::AdaptiveHybridPoller;

use crate::rdma::context::RdmaContext;
use crate::rdma::qp_pool::RcQueuePair;

/// Descriptor for a local-MR-validated one-sided RDMA transfer (`P0-2`, `P0-4`).
#[derive(Debug, Clone, Copy)]
pub struct RdmaTransferParams {
    pub wr_id: u64,
    pub local_addr: u64,
    pub super_region_id: usize,
    pub len: u32,
    pub remote: RmaWindowDesc,
    pub remote_offset: u32,
}

/// Posts a server-initiated one-sided `IBV_WR_RDMA_WRITE` from a validated local Super-Region
/// range directly into the client's `WriteOnly` [`RmaWindowDesc`].
///
/// # Safety
/// Caller MUST keep the pinned local `FixedBufSlice` backing `[params.local_addr .. +params.len)`
/// alive and immutable until the matching `wr_id` CQE completes or the QP drains via
/// `transition_err_drain_and_reset()`.
pub unsafe fn post_rdma_write(
    ctx: &RdmaContext,
    qp: &RcQueuePair,
    params: RdmaTransferParams,
) -> Result<()> {
    let lkey =
        ctx.validated_lkey_for_range(params.super_region_id, params.local_addr, params.len)?;
    // SAFETY: Forwarding caller's buffer-pin lifetime invariant to shared helper.
    unsafe {
        post_rdma_one_sided_with_lkey(
            qp,
            ibv_wr_opcode::IBV_WR_RDMA_WRITE,
            params.wr_id,
            params.local_addr,
            lkey,
            params.len,
            params.remote,
            params.remote_offset,
        )
    }
}

/// Posts a one-sided `IBV_WR_RDMA_WRITE` using a pre-validated hardware `lkey` (supporting both
/// `AlignedBufferPool` Super-Region MRs and externally registered `/dev/shm` or DRAM MRs).
///
/// # Safety
/// Caller MUST guarantee `[local_addr .. +len)` is covered by `lkey` on `qp`'s Protection Domain
/// and remains pinned and immutable until CQE completion or QP drain.
#[allow(clippy::too_many_arguments)]
pub unsafe fn post_rdma_write_with_lkey(
    qp: &RcQueuePair,
    wr_id: u64,
    local_addr: u64,
    lkey: u32,
    len: u32,
    remote: RmaWindowDesc,
    remote_offset: u32,
) -> Result<()> {
    // SAFETY: Forwarding caller's buffer-pin and MR-lkey invariants.
    unsafe {
        post_rdma_one_sided_with_lkey(
            qp,
            ibv_wr_opcode::IBV_WR_RDMA_WRITE,
            wr_id,
            local_addr,
            lkey,
            len,
            remote,
            remote_offset,
        )
    }
}

/// Posts a server-initiated one-sided `IBV_WR_RDMA_READ` pulling bytes from the client's
/// `ReadOnly` [`RmaWindowDesc`] into a validated local Super-Region range.
///
/// # Safety
/// Caller MUST keep the pinned local `FixedBufMut` backing `[params.local_addr .. +params.len)`
/// alive and exclusively owned until the matching `wr_id` CQE completes or the QP drains via
/// `transition_err_drain_and_reset()`.
pub unsafe fn post_rdma_read(
    ctx: &RdmaContext,
    qp: &RcQueuePair,
    params: RdmaTransferParams,
) -> Result<()> {
    let lkey =
        ctx.validated_lkey_for_range(params.super_region_id, params.local_addr, params.len)?;
    // SAFETY: Forwarding caller's buffer-pin lifetime invariant to shared helper.
    unsafe {
        post_rdma_one_sided_with_lkey(
            qp,
            ibv_wr_opcode::IBV_WR_RDMA_READ,
            params.wr_id,
            params.local_addr,
            lkey,
            params.len,
            params.remote,
            params.remote_offset,
        )
    }
}

/// Posts a one-sided `IBV_WR_RDMA_READ` using a pre-validated hardware `lkey`.
///
/// # Safety
/// Caller MUST guarantee `[local_addr .. +len)` is covered by `lkey` on `qp`'s Protection Domain
/// and remains pinned and exclusively writable until CQE completion or QP drain.
#[allow(clippy::too_many_arguments)]
pub unsafe fn post_rdma_read_with_lkey(
    qp: &RcQueuePair,
    wr_id: u64,
    local_addr: u64,
    lkey: u32,
    len: u32,
    remote: RmaWindowDesc,
    remote_offset: u32,
) -> Result<()> {
    // SAFETY: Forwarding caller's buffer-pin and MR-lkey invariants.
    unsafe {
        post_rdma_one_sided_with_lkey(
            qp,
            ibv_wr_opcode::IBV_WR_RDMA_READ,
            wr_id,
            local_addr,
            lkey,
            len,
            remote,
            remote_offset,
        )
    }
}

#[allow(clippy::too_many_arguments)]
unsafe fn post_rdma_one_sided_with_lkey(
    qp: &RcQueuePair,
    opcode: ibv_wr_opcode::Type,
    wr_id: u64,
    local_addr: u64,
    lkey: u32,
    len: u32,
    remote: RmaWindowDesc,
    remote_offset: u32,
) -> Result<()> {
    // Per IBTA Vol. 1 §10.6.1.3, SGE `length == 0` encodes 2 GiB (`1 << 31` B) on IB/RoCE HCAs!
    if len == 0 {
        return Err(ZulufsError::InvalidArgument(
            "RDMA transfer length must be > 0 (SGE length 0 encodes 2 GiB in IBTA)".into(),
        ));
    }
    let end = remote_offset
        .checked_add(len)
        .ok_or_else(|| ZulufsError::InvalidArgument("RDMA remote offset overflow".into()))?;
    if end > remote.len {
        return Err(ZulufsError::InvalidArgument(format!(
            "RDMA transfer out of bounds: {end} > {}",
            remote.len
        )));
    }
    let remote_addr = remote
        .iova
        .checked_add(u64::from(remote_offset))
        .ok_or_else(|| ZulufsError::InvalidArgument("RDMA remote iova overflow".into()))?;
    let mut sge = ibv_sge {
        addr: local_addr,
        length: len,
        lkey,
    };
    let mut wr: ibv_send_wr =
        // SAFETY: Zero-initializing POD C struct `ibv_send_wr`.
        unsafe { std::mem::zeroed() };
    wr.wr_id = wr_id;
    wr.sg_list = &mut sge;
    wr.num_sge = 1;
    wr.opcode = opcode;
    wr.send_flags = ibv_send_flags::IBV_SEND_SIGNALED.0;
    wr.wr = rdma_mummy_sys::wr_t {
        rdma: rdma_mummy_sys::rdma_t {
            remote_addr,
            rkey: remote.rkey,
        },
    };

    qp.with_qp_for_send(|raw_qp| {
        let mut bad_wr: *mut ibv_send_wr = ptr::null_mut();
        // SAFETY: `raw_qp` is locked by `qp`, and `wr`/`sge` live for the call duration.
        let rc = unsafe { ibv_post_send(raw_qp, &mut wr, &mut bad_wr) };
        if rc != 0 {
            return Err(ZulufsError::TransportClosed(format!(
                "ibv_post_send({opcode:?}) failed: rc={rc}"
            )));
        }
        Ok(())
    })
}

/// Polls `ctx.cq()` (plus any requeued sibling completions) fused with
/// [`AdaptiveHybridPoller::poll_until_work_armed`], returning `(wr_id, qp_num, Result<()>)` so
/// callers can invoke `qp.record_completion()` for the matching QP.
pub fn poll_cq_with_hybrid_poller(
    ctx: &RdmaContext,
    poller: &mut AdaptiveHybridPoller,
    max_wait: Option<Duration>,
) -> Result<Vec<(u64, u32, Result<()>)>> {
    let mut results = Vec::new();
    let mut poll_err: Option<ZulufsError> = None;
    let cc_fd = ctx.comp_channel_fd();
    let wake_fd = ctx.wake_eventfd();

    let _ = poller.poll_until_work_armed(
        || {
            let requeued = ctx.pop_requeued_wcs(16);
            if !requeued.is_empty() {
                let count = requeued.len();
                for wc in requeued {
                    results.push(wc_to_result(wc));
                }
                return count;
            }
            let mut wcs: [ibv_wc; 16] =
                // SAFETY: Zero-initializing POD `ibv_wc` array.
                unsafe { std::mem::zeroed() };
            // SAFETY: `ctx.cq()` is valid.
            let n = unsafe { ibv_poll_cq(ctx.cq(), wcs.len() as libc::c_int, wcs.as_mut_ptr()) };
            if n < 0 {
                poll_err = Some(ZulufsError::TransportClosed(format!(
                    "ibv_poll_cq returned error rc={n}"
                )));
                return 1;
            }
            if n == 0 {
                return 0;
            }
            for &wc in &wcs[..n as usize] {
                results.push(wc_to_result(wc));
            }
            n as usize
        },
        || ctx.arm_cq_notify(),
        |timeout| {
            let mut fds = [
                libc::pollfd {
                    fd: cc_fd,
                    events: libc::POLLIN,
                    revents: 0,
                },
                libc::pollfd {
                    fd: wake_fd,
                    events: libc::POLLIN,
                    revents: 0,
                },
            ];
            let timeout_ms: libc::c_int = match timeout {
                Some(d) if d.is_zero() => 0,
                // Clamp non-zero sub-millisecond durations to 1 ms to prevent 100% CPU busy-spin (`P1-7`).
                Some(d) => d.as_millis().clamp(1, i32::MAX as u128) as libc::c_int,
                None => -1,
            };
            // SAFETY: Valid stack array of 2 `pollfd` structs covering valid FDs.
            let _ = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, timeout_ms) };
            if (fds[0].revents & libc::POLLIN) != 0 {
                let _ = ctx.drain_cq_events();
            }
            if (fds[1].revents & libc::POLLIN) != 0 {
                ctx.drain_wake_eventfd();
            }
        },
        max_wait,
    );

    if let Some(err) = poll_err {
        return Err(err);
    }
    Ok(results)
}

fn wc_to_result(wc: ibv_wc) -> (u64, u32, Result<()>) {
    let res = if wc.status == ibv_wc_status::IBV_WC_SUCCESS {
        Ok(())
    } else if wc.status == ibv_wc_status::IBV_WC_REM_ACCESS_ERR {
        Err(ZulufsError::PermissionDenied(format!(
            "RDMA WC error IBV_WC_REM_ACCESS_ERR (status={:?}) wr_id={}",
            wc.status, wc.wr_id
        )))
    } else if wc.status == ibv_wc_status::IBV_WC_REM_INV_REQ_ERR {
        Err(ZulufsError::PermissionDenied(format!(
            "RDMA WC error IBV_WC_REM_INV_REQ_ERR (status={:?}) wr_id={}",
            wc.status, wc.wr_id
        )))
    } else {
        Err(ZulufsError::TransportClosed(format!(
            "RDMA WC error status={:?} wr_id={}",
            wc.status, wc.wr_id
        )))
    };
    (wc.wr_id, wc.qp_num, res)
}
