//! Mutex-synchronized RC Queue Pair pool (`RESET -> INIT -> RTR -> RTS`) and deterministic
//! `IBV_QPS_ERR -> drain all QP flush WCs (preserving sibling QPs) -> IBV_QPS_RESET` fencing
//! minting [`QpDrainFenceToken`] (`ADR-0004`).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};
use rdma_mummy_sys::{
    ibv_access_flags, ibv_create_qp, ibv_destroy_qp, ibv_modify_qp, ibv_poll_cq, ibv_qp,
    ibv_qp_attr, ibv_qp_attr_mask, ibv_qp_init_attr, ibv_qp_state, ibv_qp_type, ibv_wc,
};
use zulufs_common::{RdmaQpConnectInfo, Result, ZulufsError};

use crate::rdma::RdmaMrRole;
use crate::rdma::context::RdmaContext;
use crate::traits::{EndpointAddr, QpDrainFenceToken};

struct QpHandle(*mut ibv_qp);

/// Single RC Queue Pair bound to one remote peer, synchronized by an internal `Mutex` for
/// `ibv_modify_qp` / `ibv_post_send` and lock-free `AtomicUsize` for `in_flight_wrs` so
/// concurrent `record_completion()` calls can NEVER deadlock `transition_err_drain_and_reset()`.
pub struct RcQueuePair {
    ctx: Arc<RdmaContext>,
    qp: Mutex<QpHandle>,
    in_flight_wrs: AtomicUsize,
    send_sq_sem: Arc<tokio::sync::Semaphore>,
    ever_connected: AtomicBool,
    is_rts: AtomicBool,
    qpn: u32,
    peer: EndpointAddr,
    psn: u32,
    fence_epoch: AtomicU64,
}

// SAFETY: `ibv_qp` handle is exclusively accessed under `self.qp` `Mutex`.
unsafe impl Send for RcQueuePair {}
// SAFETY: All `ibv_qp` FFI calls acquire `self.qp` `Mutex`; `in_flight_wrs` is atomic.
unsafe impl Sync for RcQueuePair {}

impl RcQueuePair {
    /// Creates a new RC QP in `RESET` state attached to `ctx.cq()`.
    pub fn create(ctx: Arc<RdmaContext>, peer: EndpointAddr, psn: u32) -> Result<Self> {
        let mut init_attr: ibv_qp_init_attr =
            // SAFETY: Zero-initializing POD C struct `ibv_qp_init_attr`.
            unsafe { std::mem::zeroed() };
        init_attr.send_cq = ctx.cq();
        init_attr.recv_cq = ctx.cq();
        init_attr.qp_type = ibv_qp_type::IBV_QPT_RC;
        let max_qp_wr = ctx.max_qp_wr().max(1);
        let max_send_wr = 512u32.min(max_qp_wr);
        let max_recv_wr = 4u32.min(max_qp_wr);
        init_attr.cap.max_send_wr = max_send_wr;
        init_attr.cap.max_recv_wr = max_recv_wr;
        init_attr.cap.max_send_sge = 4;
        init_attr.cap.max_recv_sge = 4;
        init_attr.cap.max_inline_data = 64;

        // SAFETY: `ctx.pd()` and `init_attr` CQs are valid.
        let qp = unsafe { ibv_create_qp(ctx.pd(), &mut init_attr) };
        if qp.is_null() {
            return Err(ZulufsError::RdmaUnavailable(format!(
                "ibv_create_qp failed for {peer}: {}",
                std::io::Error::last_os_error()
            )));
        }
        // SAFETY: `qp` is non-null and freshly created.
        let qpn = unsafe { (*qp).qp_num };
        let actual_send_wr = init_attr.cap.max_send_wr.max(1) as usize;

        Ok(Self {
            ctx,
            qp: Mutex::new(QpHandle(qp)),
            in_flight_wrs: AtomicUsize::new(0),
            send_sq_sem: Arc::new(tokio::sync::Semaphore::new(actual_send_wr)),
            ever_connected: AtomicBool::new(false),
            is_rts: AtomicBool::new(false),
            qpn,
            peer,
            psn,
            fence_epoch: AtomicU64::new(0),
        })
    }

    #[inline]
    pub fn send_sq_sem(&self) -> &Arc<tokio::sync::Semaphore> {
        &self.send_sq_sem
    }

    #[inline]
    pub fn in_flight_wrs(&self) -> usize {
        self.in_flight_wrs.load(Ordering::Acquire)
    }

    #[inline]
    pub fn qpn(&self) -> u32 {
        self.qpn
    }

    #[inline]
    pub fn is_rts(&self) -> bool {
        self.is_rts.load(Ordering::Acquire)
    }

    /// Marks this QP as no longer in `RTS` (e.g., after receiving a hardware error CQE which
    /// automatically transitions an RC QP into `IBV_QPS_ERR` on the HCA).
    #[inline]
    pub fn mark_not_rts(&self) {
        self.is_rts.store(false, Ordering::Release);
    }

    /// Executes `f(raw_qp)` under the QP mutex, verifying `is_rts` under the lock and
    /// incrementing atomic `in_flight_wrs` BEFORE `ibv_post_send` (rolling back on `Err`) so
    /// neither a fast CQ completion nor a concurrent `transition_err_drain_and_reset_collecting`
    /// can race with post-send (`R3 P0-1`, `P1-1`).
    pub(crate) fn with_qp_for_send<F>(&self, f: F) -> Result<()>
    where
        F: FnOnce(*mut ibv_qp) -> Result<()>,
    {
        let inner = self.qp.lock();
        if !self.is_rts.load(Ordering::Acquire) {
            return Err(ZulufsError::TransportClosed(format!(
                "RDMA QP qpn={} is not in RTS state",
                self.qpn
            )));
        }
        self.in_flight_wrs.fetch_add(1, Ordering::AcqRel);
        if let Err(err) = f(inner.0) {
            self.in_flight_wrs.fetch_sub(1, Ordering::AcqRel);
            return Err(err);
        }
        Ok(())
    }

    /// Lock-free decrement of tracked in-flight WR count when a completion for this QP arrives.
    pub fn record_completion(&self) {
        self.decrement_in_flight(1);
    }

    fn decrement_in_flight(&self, count: usize) {
        if count == 0 {
            return;
        }
        let mut cur = self.in_flight_wrs.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(count);
            match self.in_flight_wrs.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Returns local connection info to exchange with the remote peer over `Control` TCP.
    pub fn local_connect_info(&self) -> RdmaQpConnectInfo {
        RdmaQpConnectInfo {
            qpn: self.qpn,
            psn: self.psn,
            lid: self.ctx.lid(),
            gid: self.ctx.gid(),
            port_num: self.ctx.port_num(),
        }
    }

    /// Transitions `RESET -> INIT -> RTR -> RTS` under the QP mutex using `remote`'s QP parameters.
    pub fn connect_to_rts(&self, remote: &RdmaQpConnectInfo) -> Result<()> {
        let inner = self.qp.lock();

        // 1. RESET -> INIT: `qp_access_flags` governs incoming remote RDMA access only (`0` on
        //    `StorageServer` per ADR-0004; `REMOTE_READ | REMOTE_WRITE` on `Client`).
        let mut attr: ibv_qp_attr =
            // SAFETY: Zero-initializing POD C struct `ibv_qp_attr`.
            unsafe { std::mem::zeroed() };
        attr.qp_state = ibv_qp_state::IBV_QPS_INIT;
        attr.pkey_index = 0;
        attr.port_num = self.ctx.port_num();
        attr.qp_access_flags = match self.ctx.role() {
            RdmaMrRole::StorageServer => 0,
            RdmaMrRole::StoragePeer | RdmaMrRole::Client => {
                ibv_access_flags::IBV_ACCESS_REMOTE_READ.0
                    | ibv_access_flags::IBV_ACCESS_REMOTE_WRITE.0
            }
        };
        let init_mask = ibv_qp_attr_mask::IBV_QP_STATE.0
            | ibv_qp_attr_mask::IBV_QP_PKEY_INDEX.0
            | ibv_qp_attr_mask::IBV_QP_PORT.0
            | ibv_qp_attr_mask::IBV_QP_ACCESS_FLAGS.0;
        // SAFETY: `inner.0` is synchronized by `self.qp` and `attr` matches `init_mask`.
        let rc = unsafe { ibv_modify_qp(inner.0, &mut attr, init_mask as libc::c_int) };
        if rc != 0 {
            return Err(ZulufsError::RdmaUnavailable(format!(
                "ibv_modify_qp(INIT) failed (dev={}, port={}, sgid_idx={}): rc={rc}",
                self.ctx.device_name(),
                self.ctx.port_num(),
                self.ctx.sgid_index()
            )));
        }
        self.ever_connected.store(true, Ordering::Release);

        // 2. INIT -> RTR
        let mut rtr: ibv_qp_attr =
            // SAFETY: Zero-initializing POD C struct `ibv_qp_attr`.
            unsafe { std::mem::zeroed() };
        rtr.qp_state = ibv_qp_state::IBV_QPS_RTR;
        rtr.path_mtu = self.ctx.path_mtu();
        rtr.dest_qp_num = remote.qpn;
        rtr.rq_psn = remote.psn;
        rtr.max_dest_rd_atomic = 4;
        rtr.min_rnr_timer = 12;
        rtr.ah_attr.dlid = remote.lid;
        rtr.ah_attr.port_num = self.ctx.port_num();
        rtr.ah_attr.is_global = 1;
        rtr.ah_attr.grh.sgid_index = self.ctx.sgid_index();
        rtr.ah_attr.grh.hop_limit = 64;
        rtr.ah_attr.grh.dgid.raw = remote.gid;
        let rtr_mask = ibv_qp_attr_mask::IBV_QP_STATE.0
            | ibv_qp_attr_mask::IBV_QP_AV.0
            | ibv_qp_attr_mask::IBV_QP_PATH_MTU.0
            | ibv_qp_attr_mask::IBV_QP_DEST_QPN.0
            | ibv_qp_attr_mask::IBV_QP_RQ_PSN.0
            | ibv_qp_attr_mask::IBV_QP_MAX_DEST_RD_ATOMIC.0
            | ibv_qp_attr_mask::IBV_QP_MIN_RNR_TIMER.0;
        // SAFETY: `inner.0` is in INIT and `rtr` matches `rtr_mask`.
        let rc = unsafe { ibv_modify_qp(inner.0, &mut rtr, rtr_mask as libc::c_int) };
        if rc != 0 {
            return Err(ZulufsError::RdmaUnavailable(format!(
                "ibv_modify_qp(RTR) failed (dev={}, port={}, sgid_idx={}): rc={rc}",
                self.ctx.device_name(),
                self.ctx.port_num(),
                self.ctx.sgid_index()
            )));
        }

        // 3. RTR -> RTS
        let mut rts: ibv_qp_attr =
            // SAFETY: Zero-initializing POD C struct `ibv_qp_attr`.
            unsafe { std::mem::zeroed() };
        rts.qp_state = ibv_qp_state::IBV_QPS_RTS;
        rts.timeout = 14;
        rts.retry_cnt = 7;
        rts.rnr_retry = 7;
        rts.sq_psn = self.psn;
        rts.max_rd_atomic = 4;
        let rts_mask = ibv_qp_attr_mask::IBV_QP_STATE.0
            | ibv_qp_attr_mask::IBV_QP_TIMEOUT.0
            | ibv_qp_attr_mask::IBV_QP_RETRY_CNT.0
            | ibv_qp_attr_mask::IBV_QP_RNR_RETRY.0
            | ibv_qp_attr_mask::IBV_QP_SQ_PSN.0
            | ibv_qp_attr_mask::IBV_QP_MAX_QP_RD_ATOMIC.0;
        // SAFETY: `inner.0` is in RTR and `rts` matches `rts_mask`.
        let rc = unsafe { ibv_modify_qp(inner.0, &mut rts, rts_mask as libc::c_int) };
        if rc != 0 {
            return Err(ZulufsError::RdmaUnavailable(format!(
                "ibv_modify_qp(RTS) failed (dev={}, port={}, sgid_idx={}): rc={rc}",
                self.ctx.device_name(),
                self.ctx.port_num(),
                self.ctx.sgid_index()
            )));
        }
        self.is_rts.store(true, Ordering::Release);
        Ok(())
    }

    /// Transitions `QP -> IBV_QPS_ERR`, drains all flushed work completions belonging to `self.qpn`
    /// (both from `ctx.requeued_wcs` and `ibv_poll_cq`, requeueing sibling QPs' completions into
    /// `RdmaContext` without ever deadlocking `record_completion()`), transitions `QP -> RESET`,
    /// and mints a [`QpDrainFenceToken`] (`ADR-0004`).
    pub fn transition_err_drain_and_reset(&self) -> Result<QpDrainFenceToken> {
        self.transition_err_drain_and_reset_collecting().0
    }

    /// Same as [`Self::transition_err_drain_and_reset`], additionally returning the `wr_id`s of
    /// every completion actually drained from `self.qpn` — even when the drain returns `Err` (e.g.
    /// partial drain timeout) so `RdmaCqDispatcher` can immediately release already-completed
    /// `PendingWr` buffers and `cq_sem` permits without leaking them (`P0-6`, `P1-8`).
    pub fn transition_err_drain_and_reset_collecting(
        &self,
    ) -> (Result<QpDrainFenceToken>, Vec<u64>) {
        let inner = self.qp.lock();
        self.is_rts.store(false, Ordering::Release);
        let mut drained_wr_ids = Vec::new();

        // IBTA Vol. 1 §10.3.1 / Linux `ib_modify_qp_is_ok`: `RESET -> ERR` is illegal (`EINVAL`).
        // A QP that never transitioned past `RESET` has zero hardware state or posted WRs.
        if !self.ever_connected.load(Ordering::Acquire)
            && self.in_flight_wrs.load(Ordering::Acquire) == 0
        {
            let epoch = self.fence_epoch.fetch_add(1, Ordering::AcqRel) + 1;
            return (
                Ok(QpDrainFenceToken::mint_after_drain(
                    self.peer.clone(),
                    epoch,
                    0,
                )),
                drained_wr_ids,
            );
        }

        let mut err_attr: ibv_qp_attr =
            // SAFETY: Zero-initializing POD C struct `ibv_qp_attr`.
            unsafe { std::mem::zeroed() };
        err_attr.qp_state = ibv_qp_state::IBV_QPS_ERR;
        // SAFETY: Transitioning synchronized QP to `IBV_QPS_ERR` forces HCA to flush posted WRs.
        let rc = unsafe {
            ibv_modify_qp(
                inner.0,
                &mut err_attr,
                ibv_qp_attr_mask::IBV_QP_STATE.0 as libc::c_int,
            )
        };
        if rc != 0 {
            return (
                Err(ZulufsError::TransportClosed(format!(
                    "ibv_modify_qp(ERR) failed for {}: rc={rc}",
                    self.peer
                ))),
                drained_wr_ids,
            );
        }

        let initial_requeued = self.ctx.drain_requeued_for_qp(self.qpn);
        let mut drained = initial_requeued.len();
        self.decrement_in_flight(drained);
        drained_wr_ids.extend(initial_requeued);

        let deadline = Instant::now() + Duration::from_millis(200);
        let mut wcs: [ibv_wc; 32] =
            // SAFETY: Zero-initializing array of POD `ibv_wc`.
            unsafe { std::mem::zeroed() };
        loop {
            let extra_requeued = self.ctx.drain_requeued_for_qp(self.qpn);
            if !extra_requeued.is_empty() {
                let n_extra = extra_requeued.len();
                drained = drained.saturating_add(n_extra);
                self.decrement_in_flight(n_extra);
                drained_wr_ids.extend(extra_requeued);
            }
            if self.in_flight_wrs.load(Ordering::Acquire) == 0 {
                break;
            }
            // SAFETY: Polling valid shared CQ into stack array of 32 `ibv_wc`.
            let n =
                unsafe { ibv_poll_cq(self.ctx.cq(), wcs.len() as libc::c_int, wcs.as_mut_ptr()) };
            if n < 0 {
                return (
                    Err(ZulufsError::TransportClosed(format!(
                        "ibv_poll_cq failed while draining QP {}: rc={n}",
                        self.peer
                    ))),
                    drained_wr_ids,
                );
            }
            let mut matched = 0usize;
            for &wc in &wcs[..n as usize] {
                if wc.qp_num == self.qpn {
                    matched = matched.saturating_add(1);
                    drained_wr_ids.push(wc.wr_id);
                } else {
                    // Preserve completions belonging to other healthy QPs sharing the CQ!
                    self.ctx.push_requeued_wc(wc);
                }
            }
            if matched > 0 {
                drained = drained.saturating_add(matched);
                self.decrement_in_flight(matched);
            }
            if self.in_flight_wrs.load(Ordering::Acquire) == 0 {
                break;
            }
            if Instant::now() >= deadline {
                return (
                    Err(ZulufsError::TransportClosed(format!(
                        "timed out waiting for {} flush WCs on QP {}",
                        self.in_flight_wrs.load(Ordering::Acquire),
                        self.peer
                    ))),
                    drained_wr_ids,
                );
            }
            std::hint::spin_loop();
        }

        let mut reset_attr: ibv_qp_attr =
            // SAFETY: Zero-initializing POD C struct `ibv_qp_attr`.
            unsafe { std::mem::zeroed() };
        reset_attr.qp_state = ibv_qp_state::IBV_QPS_RESET;
        // SAFETY: Transitioning synchronized QP to `IBV_QPS_RESET` guarantees zero active DMA.
        let rc = unsafe {
            ibv_modify_qp(
                inner.0,
                &mut reset_attr,
                ibv_qp_attr_mask::IBV_QP_STATE.0 as libc::c_int,
            )
        };
        if rc != 0 {
            return (
                Err(ZulufsError::TransportClosed(format!(
                    "ibv_modify_qp(RESET) failed for {}: rc={rc}",
                    self.peer
                ))),
                drained_wr_ids,
            );
        }
        self.ever_connected.store(false, Ordering::Release);

        let epoch = self.fence_epoch.fetch_add(1, Ordering::AcqRel) + 1;
        (
            Ok(QpDrainFenceToken::mint_after_drain(
                self.peer.clone(),
                epoch,
                drained,
            )),
            drained_wr_ids,
        )
    }
}

impl Drop for RcQueuePair {
    fn drop(&mut self) {
        let inner = self.qp.get_mut();
        // SAFETY: `inner.0` was created by `ibv_create_qp` and `self.ctx` outlives it via `Arc`.
        unsafe { ibv_destroy_qp(inner.0) };
    }
}

type SharedDrainSlot = Arc<(
    Mutex<Option<std::result::Result<QpDrainFenceToken, String>>>,
    Condvar,
)>;

/// Thread-safe pool of RC QPs indexed by remote [`EndpointAddr`].
pub struct RdmaQpPool {
    ctx: Arc<RdmaContext>,
    qps: Mutex<HashMap<EndpointAddr, Arc<RcQueuePair>>>,
    /// Tracks active in-progress drains per peer so concurrent `drain_and_remove()` callers
    /// wait for hardware completion instead of receiving a premature zero fence token!
    draining: Mutex<HashMap<EndpointAddr, SharedDrainSlot>>,
    /// Peers whose hardware QP drain failed while `in_flight_wrs > 0`; all unfenced QPs are
    /// retained indefinitely (never dropped/overwritten) and subsequent `get_or_create` /
    /// `drain_and_remove` refuse to reuse the peer or mint a synthetic zero fence token.
    failed_drains: Mutex<HashMap<EndpointAddr, Vec<Arc<RcQueuePair>>>>,
    next_psn: AtomicU64,
}

impl RdmaQpPool {
    pub fn new(ctx: Arc<RdmaContext>) -> Self {
        Self {
            ctx,
            qps: Mutex::new(HashMap::new()),
            draining: Mutex::new(HashMap::new()),
            failed_drains: Mutex::new(HashMap::new()),
            next_psn: AtomicU64::new(1),
        }
    }

    /// Returns an existing QP for `peer` if present (without creating a new one).
    pub fn get(&self, peer: &EndpointAddr) -> Option<Arc<RcQueuePair>> {
        self.qps.lock().get(peer).cloned()
    }

    /// Removes an unconnected QP (never transitioned to RTS) cleanly if OOB handshake failed.
    pub fn remove_if_unconnected(&self, peer: &EndpointAddr) {
        let mut guard = self.qps.lock();
        if guard.get(peer).is_some_and(|qp| !qp.is_rts()) {
            guard.remove(peer);
        }
    }

    /// Allocates a fresh unpooled QP in `RESET` state after verifying `peer` has no active or
    /// failed drain. Callers connect it to `RTS` via OOB handshake BEFORE calling
    /// [`Self::insert_connected`] so timed-out handshakes never leave `RESET` QPs in the pool.
    pub fn create_unpooled_checked(&self, peer: &EndpointAddr) -> Result<Arc<RcQueuePair>> {
        let draining = self.draining.lock();
        let failed = self.failed_drains.lock();
        if draining.contains_key(peer) {
            return Err(ZulufsError::TransportClosed(format!(
                "refusing new RDMA QP for peer {peer}: prior QP drain in progress"
            )));
        }
        if failed.contains_key(peer) {
            return Err(ZulufsError::TransportClosed(format!(
                "refusing new RDMA QP for peer {peer}: prior QP drain remains unfenced"
            )));
        }
        drop(failed);
        drop(draining);
        let psn = (self.next_psn.fetch_add(1, Ordering::Relaxed) & 0x00FF_FFFF) as u32;
        Ok(Arc::new(RcQueuePair::create(
            Arc::clone(&self.ctx),
            peer.clone(),
            psn,
        )?))
    }

    /// Inserts a newly-connected `RTS` QP into the pool (re-checking drain state atomically).
    pub fn insert_connected(&self, peer: &EndpointAddr, qp: Arc<RcQueuePair>) -> Result<()> {
        let mut guard = self.qps.lock();
        let draining = self.draining.lock();
        let failed = self.failed_drains.lock();
        if draining.contains_key(peer) {
            return Err(ZulufsError::TransportClosed(format!(
                "refusing connected RDMA QP for peer {peer}: prior QP drain in progress"
            )));
        }
        if failed.contains_key(peer) {
            return Err(ZulufsError::TransportClosed(format!(
                "refusing connected RDMA QP for peer {peer}: prior QP drain remains unfenced"
            )));
        }
        guard.insert(peer.clone(), qp);
        Ok(())
    }

    pub fn get_or_create(&self, peer: &EndpointAddr) -> Result<Arc<RcQueuePair>> {
        let mut guard = self.qps.lock();
        let draining = self.draining.lock();
        let failed = self.failed_drains.lock();
        if draining.contains_key(peer) {
            return Err(ZulufsError::TransportClosed(format!(
                "refusing new RDMA QP for peer {peer}: prior QP drain in progress"
            )));
        }
        if failed.contains_key(peer) {
            return Err(ZulufsError::TransportClosed(format!(
                "refusing new RDMA QP for peer {peer}: prior QP drain remains unfenced"
            )));
        }
        if let Some(qp) = guard.get(peer) {
            return Ok(Arc::clone(qp));
        }
        let psn = (self.next_psn.fetch_add(1, Ordering::Relaxed) & 0x00FF_FFFF) as u32;
        let qp = Arc::new(RcQueuePair::create(
            Arc::clone(&self.ctx),
            peer.clone(),
            psn,
        )?);
        guard.insert(peer.clone(), Arc::clone(&qp));
        Ok(qp)
    }

    pub fn drain_and_remove(&self, peer: &EndpointAddr) -> Result<QpDrainFenceToken> {
        let (qp_opt, wait_slot, prior_failed) = {
            let mut qps = self.qps.lock();
            let mut draining = self.draining.lock();
            let failed = self.failed_drains.lock();
            if let Some(slot) = draining.get(peer) {
                (None, Some(Arc::clone(slot)), false)
            } else if let Some(qp) = qps.remove(peer) {
                let slot: SharedDrainSlot = Arc::new((Mutex::new(None), Condvar::new()));
                draining.insert(peer.clone(), Arc::clone(&slot));
                (Some((qp, slot)), None, failed.contains_key(peer))
            } else if failed.contains_key(peer) {
                (None, None, true)
            } else {
                (None, None, false)
            }
        };

        if let Some(slot) = wait_slot {
            let mut guard = slot.0.lock();
            while guard.is_none() {
                slot.1.wait(&mut guard);
            }
            if self.failed_drains.lock().contains_key(peer) {
                return Err(ZulufsError::TransportClosed(format!(
                    "RDMA QP for peer {peer} remains unfenced after a previous failed drain"
                )));
            }
            return match guard.as_ref().expect("set before notify") {
                Ok(tok) => Ok(tok.clone()),
                Err(msg) => Err(ZulufsError::TransportClosed(msg.clone())),
            };
        }

        let Some((qp, slot)) = qp_opt else {
            if prior_failed {
                return Err(ZulufsError::TransportClosed(format!(
                    "RDMA QP for peer {peer} remains unfenced after a previous failed drain"
                )));
            }
            return Ok(QpDrainFenceToken::mint_after_drain(peer.clone(), 0, 0));
        };

        let mut res = qp.transition_err_drain_and_reset();
        {
            let mut guard = slot.0.lock();
            if res.is_err() {
                self.failed_drains
                    .lock()
                    .entry(peer.clone())
                    .or_default()
                    .push(qp);
            } else if prior_failed || self.failed_drains.lock().contains_key(peer) {
                res = Err(ZulufsError::TransportClosed(format!(
                    "RDMA QP for peer {peer} remains unfenced after a previous failed drain"
                )));
            }
            *guard = Some(match &res {
                Ok(tok) => Ok(tok.clone()),
                Err(e) => Err(e.to_string()),
            });
            self.draining.lock().remove(peer);
            slot.1.notify_all();
        }
        res
    }
}
