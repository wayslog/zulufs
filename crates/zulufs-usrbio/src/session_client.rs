//! 100% synchronous, threadless, `fork()`-safe `UsrbioClient` communicating with the local
//! Mount Daemon over per-session `0600` `/dev/shm` rings and UNIX domain socket doorbells
//! (`ADR-0004`, `ADR-0007`).
//!
//! Zero background threads, zero Tokio runtime, zero `ibverbs`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering, fence};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};
use serde::{Deserialize, Serialize};
use zulufs_common::{InodeAttr, InodeId, Result, ZulufsError};

use crate::ring_abi::{
    CqEntry, MAX_USRBIO_CHUNK_KV_BATCH_ITEMS, MAX_USRBIO_READ_RANGES_ITEMS,
    MAX_USRBIO_READ_RANGES_PATH_PAYLOAD_BYTES, MAX_USRBIO_READ_RANGES_UNIQUE_COMPONENTS,
    NO_SLAB_INDEX, RING_FLAG_DAEMON_UPGRADING, RING_FLAG_SESSION_CLOSED, ReadRangeSpec,
    SQE_FLAG_CHUNK_KV_HAS_TTL, ShmLayout, ShmRegion, SlabToken, SqEntry, UsrbioOp, errno_to_error,
};
use crate::scm_rights::{
    HandshakeReq, HandshakeResp, SessionRingConfig, configure_socket_nosigpipe,
    drain_doorbell_nonblocking, recv_with_fd, ring_doorbell_nonblocking, send_with_fd, set_cloexec,
};

/// Wire payload helpers shared between `UsrbioClient` and `UsrbioDaemon`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsrbioOpenPayload {
    pub path: String,
    pub write: bool,
    pub trunc: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsrbioCreatePayload {
    pub path: String,
    pub mode: u32,
    pub expected_size: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsrbioSealRenamePayload {
    pub handle_id: u64,
    pub tmp_path: String,
    pub dst_path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsrbioTwoPathPayload {
    pub src: String,
    pub dst: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsrbioMkdirPayload {
    pub path: String,
    pub mode: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsrbioTruncatePayload {
    pub path: String,
    pub new_size: u64,
}

/// One range element for vectorized `read_ranges_into` scatter-gather (`Lance`/`Parquet`/`SafeTensors`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadRangeItem {
    pub path: String,
    pub offset: u64,
    pub len: u32,
    pub dst_offset: u32,
}

/// Configuration for [`UsrbioClient`].
#[derive(Debug, Clone)]
pub struct UsrbioClientConfig {
    pub socket_path: PathBuf,
    pub mount_subpath: String,
    pub kv_namespace_id: u64,
    pub ring_config: SessionRingConfig,
    pub op_timeout: Duration,
    pub upgrade_reconnect_timeout: Duration,
}

impl UsrbioClientConfig {
    pub fn new(socket_path: PathBuf) -> Self {
        Self {
            socket_path,
            mount_subpath: "/".to_owned(),
            kv_namespace_id: 0,
            ring_config: SessionRingConfig::default(),
            op_timeout: Duration::from_secs(10),
            upgrade_reconnect_timeout: Duration::from_secs(15),
        }
    }
}

enum OpAttemptError {
    /// Internal session-level daemon upgrade or concurrent session reset: safe to reconnect.
    SessionUpgradingOrReset(String),
    /// Domain/backend or timeout error: return directly to caller without tearing down session.
    Domain(ZulufsError),
}

struct ClientSessionInner {
    owner_pid: u32,
    session_id: u64,
    sock: Arc<UnixStream>,
    shm: ShmRegion,
    layout: ShmLayout,
    sq_tail: u64,
    cq_head: u64,
    free_write_head: u64,
    return_read_tail: u64,
    next_req_id: u64,
    local_free_write_slabs: VecDeque<SlabToken>,
    pending: HashMap<u64, CqEntry>,
    cancelled_reqs: HashSet<u64>,
}

impl ClientSessionInner {
    fn drain_rings_nonblocking(&mut self) -> bool {
        let mut progressed = false;

        // 1. Drain `free_write_ring` into client-private `local_free_write_slabs`.
        let fw_tail = self.shm.free_write_tail().load(Ordering::Acquire);
        let fw_avail = fw_tail.wrapping_sub(self.free_write_head);
        let max_fw = u64::from(self.layout.free_write_ring_cap);
        let to_pop_fw = fw_avail.min(max_fw);
        for _ in 0..to_pop_fw {
            let tok = self
                .shm
                .read_free_write_token_volatile(self.free_write_head);
            self.free_write_head = self.free_write_head.wrapping_add(1);
            self.local_free_write_slabs.push_back(tok);
            progressed = true;
        }
        if to_pop_fw > 0 {
            self.shm
                .free_write_head()
                .store(self.free_write_head, Ordering::Release);
        }

        // 2. Drain `cq_ring` into `pending` (immediately returning any Read slab for a cancelled req!).
        let cq_tail = self.shm.cq_tail().load(Ordering::Acquire);
        let cq_avail = cq_tail.wrapping_sub(self.cq_head);
        let max_cq = u64::from(self.layout.cq_capacity);
        let to_pop_cq = cq_avail.min(max_cq);
        for _ in 0..to_pop_cq {
            let cqe = self.shm.read_cq_entry_volatile(self.cq_head);
            self.cq_head = self.cq_head.wrapping_add(1);
            if self.cancelled_reqs.remove(&cqe.req_id) {
                if cqe.slab_index != NO_SLAB_INDEX {
                    self.push_return_read_slab(SlabToken {
                        slab_index: cqe.slab_index,
                        generation: cqe.slab_generation,
                    });
                }
            } else {
                self.pending.insert(cqe.req_id, cqe);
            }
            progressed = true;
        }
        if to_pop_cq > 0 {
            self.shm.cq_head().store(self.cq_head, Ordering::Release);
        }

        progressed
    }

    fn push_return_read_slab(&mut self, tok: SlabToken) {
        self.shm
            .write_return_read_token_volatile(self.return_read_tail, tok);
        self.return_read_tail = self.return_read_tail.wrapping_add(1);
        self.shm
            .return_read_tail()
            .store(self.return_read_tail, Ordering::Release);
        // Dekker StoreLoad fence matching daemon consumer (`P0-1`, `P1-1`).
        fence(Ordering::SeqCst);
        if self.shm.daemon_sleeping().load(Ordering::Acquire) != 0 {
            ring_doorbell_nonblocking(self.sock.as_raw_fd());
        }
    }

    fn publish_sq_entry(&mut self, entry: SqEntry) -> Result<()> {
        let sq_head = self.shm.sq_head().load(Ordering::Acquire);
        let in_flight = self.sq_tail.wrapping_sub(sq_head);
        if in_flight >= u64::from(self.layout.sq_capacity) {
            return Err(ZulufsError::Busy("USRBIO submission queue full".into()));
        }
        self.shm.write_sq_entry_volatile(self.sq_tail, entry);
        self.sq_tail = self.sq_tail.wrapping_add(1);
        self.shm.sq_tail().store(self.sq_tail, Ordering::Release);
        // Dekker StoreLoad fence matching daemon consumer (`P0-1`, `P1-1`).
        fence(Ordering::SeqCst);
        if self.shm.daemon_sleeping().load(Ordering::Acquire) != 0 {
            ring_doorbell_nonblocking(self.sock.as_raw_fd());
        }
        Ok(())
    }

    fn close_gracefully_if_owner(&self) {
        if std::process::id() == self.owner_pid {
            self.shm
                .flags()
                .fetch_or(RING_FLAG_SESSION_CLOSED, Ordering::AcqRel);
            ring_doorbell_nonblocking(self.sock.as_raw_fd());
        }
    }
}

struct ClientState {
    session: Option<ClientSessionInner>,
    poller_active: bool,
    last_disconnect_was_upgrade: bool,
    last_negotiated_slab_size: u32,
}

/// Thread-safe, threadless, `fork()`-safe USRBIO client connected to the local Mount Daemon.
pub struct UsrbioClient {
    config: UsrbioClientConfig,
    /// Lock-free outer PID mirror for fork-safe `Drop` and non-blocking `after_in_child`.
    outer_owner_pid: AtomicU32,
    state: Mutex<ClientState>,
    cvar: Condvar,
}

impl UsrbioClient {
    /// Connects a fresh isolated `USRBIO Session` to the Mount Daemon UNIX domain socket.
    pub fn connect(config: UsrbioClientConfig) -> Result<Self> {
        let session = Self::handshake_with_upgrade_retry(&config)?;
        let pid = session.owner_pid;
        let slab_size = session.layout.slab_size;
        Ok(Self {
            config,
            outer_owner_pid: AtomicU32::new(pid),
            state: Mutex::new(ClientState {
                session: Some(session),
                poller_active: false,
                last_disconnect_was_upgrade: false,
                last_negotiated_slab_size: slab_size,
            }),
            cvar: Condvar::new(),
        })
    }

    /// Returns the PID owning the active session (or current PID if detached).
    pub fn owner_pid(&self) -> u32 {
        self.outer_owner_pid.load(Ordering::Acquire)
    }

    /// Returns the currently negotiated daemon `session_id` (reconnecting cleanly after `fork()`).
    pub fn session_id(&self) -> Result<u64> {
        let mut guard = self.state.lock();
        self.ensure_connected_locked(&mut guard)?;
        Ok(guard.session.as_ref().expect("connected").session_id)
    }

    /// Returns the negotiated per-slab payload capacity in bytes (cached across disconnects so
    /// chunked helpers never exceed the daemon's clamped `slab_size`, R3 P2 #3).
    pub fn slab_size(&self) -> u32 {
        let guard = self.state.lock();
        guard
            .session
            .as_ref()
            .map_or(guard.last_negotiated_slab_size, |s| s.layout.slab_size)
    }

    /// Explicitly closes the active session (safe to call from child after `fork()` without
    /// affecting the parent's session).
    pub fn close_session(&self) {
        let mut guard = self.state.lock();
        guard.last_disconnect_was_upgrade = false;
        if let Some(sess) = guard.session.take() {
            sess.close_gracefully_if_owner();
        }
        self.cvar.notify_all();
    }

    /// Non-blocking fork-hook cleanup called from `os.register_at_fork(after_in_child=...)`.
    /// Never blocks on a potentially parent-locked mutex (`P1-8`, `P2-3`).
    pub fn force_detach_after_fork_nonblocking(&self) {
        let cur_pid = std::process::id();
        if self.outer_owner_pid.load(Ordering::Acquire) == cur_pid {
            return;
        }
        if let Some(mut guard) = self.state.try_lock() {
            // Drop inherited `UnixStream` + `ShmRegion` (`close` + `munmap`) WITHOUT touching SHM
            // or calling `shutdown(SHUT_RDWR)`!
            let _ = guard.session.take();
            guard.poller_active = false;
        }
    }

    fn handshake_with_upgrade_retry(config: &UsrbioClientConfig) -> Result<ClientSessionInner> {
        let deadline = Instant::now() + config.upgrade_reconnect_timeout;
        let mut backoff_ms = 10u64;
        loop {
            match Self::handshake_once(config) {
                Ok(sess) => return Ok(sess),
                Err(ZulufsError::Busy(_)) | Err(ZulufsError::TransportClosed(_))
                    if Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(backoff_ms));
                    backoff_ms = (backoff_ms * 2).min(200);
                }
                Err(ZulufsError::Io(ref e))
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::ConnectionRefused
                            | std::io::ErrorKind::ConnectionReset
                            | std::io::ErrorKind::NotFound
                    ) && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(backoff_ms));
                    backoff_ms = (backoff_ms * 2).min(200);
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn handshake_once(config: &UsrbioClientConfig) -> Result<ClientSessionInner> {
        let sock = UnixStream::connect(&config.socket_path).map_err(|e| {
            ZulufsError::TransportClosed(format!(
                "connect USRBIO socket {} failed: {e}",
                config.socket_path.display()
            ))
        })?;
        set_cloexec(sock.as_raw_fd())?;
        configure_socket_nosigpipe(sock.as_raw_fd());
        sock.set_read_timeout(Some(config.op_timeout))?;
        sock.set_write_timeout(Some(config.op_timeout))?;

        let cur_pid = std::process::id();
        let req = HandshakeReq {
            client_pid: cur_pid,
            mount_subpath: config.mount_subpath.clone(),
            kv_namespace_id: config.kv_namespace_id,
            ring_config: config.ring_config,
        };
        let req_bytes = zulufs_common::encode_compact(&req)?;
        send_with_fd(sock.as_raw_fd(), &req_bytes, None)?;

        let (resp_bytes, fd_opt) = recv_with_fd(sock.as_raw_fd(), 8192)?;
        let resp: HandshakeResp = zulufs_common::decode_compact(&resp_bytes)?;
        if resp.upgrading {
            return Err(ZulufsError::Busy(
                "Mount Daemon upgrading (RING_FLAG_DAEMON_UPGRADING); retrying".into(),
            ));
        }
        if !resp.accepted {
            return Err(ZulufsError::PermissionDenied(
                resp.error_message
                    .unwrap_or_else(|| "USRBIO handshake rejected".into()),
            ));
        }
        let shm_fd = fd_opt.ok_or_else(|| {
            ZulufsError::Codec("USRBIO handshake accepted without SCM_RIGHTS shm_fd".into())
        })?;
        let layout = ShmLayout::compute(
            resp.ring_config.sq_capacity,
            resp.ring_config.cq_capacity,
            resp.ring_config.read_slab_count,
            resp.ring_config.write_slab_count,
            resp.ring_config.slab_size,
        )?;
        let shm = ShmRegion::from_fd(shm_fd, layout)?;
        shm.validate_header_once(resp.session_id)?;
        sock.set_nonblocking(true)?;

        let mut sess = ClientSessionInner {
            owner_pid: cur_pid,
            session_id: resp.session_id,
            sock: Arc::new(sock),
            shm,
            layout,
            sq_tail: 0,
            cq_head: 0,
            free_write_head: 0,
            return_read_tail: 0,
            next_req_id: 1,
            local_free_write_slabs: VecDeque::with_capacity(layout.write_slab_count as usize),
            pending: HashMap::new(),
            cancelled_reqs: HashSet::new(),
        };
        // Pre-drain initial write slab tokens populated by the daemon at session creation.
        sess.drain_rings_nonblocking();
        Ok(sess)
    }

    fn ensure_connected_locked(&self, guard: &mut ClientState) -> Result<()> {
        let cur_pid = std::process::id();
        let forked = guard
            .session
            .as_ref()
            .is_some_and(|s| s.owner_pid != cur_pid)
            || self.outer_owner_pid.load(Ordering::Acquire) != cur_pid;
        if forked {
            // Reset any parent poller flag inherited across multi-threaded `fork()` (R2 P1-1)!
            guard.poller_active = false;
        }
        let needs_reconnect = match guard.session.as_ref() {
            None => true,
            Some(sess) => {
                if sess.owner_pid != cur_pid {
                    // Forked child: drop inherited fd/mmap silently (NO SHM write, NO shutdown).
                    true
                } else {
                    let flags = sess.shm.flags().load(Ordering::Acquire);
                    (flags & (RING_FLAG_DAEMON_UPGRADING | RING_FLAG_SESSION_CLOSED)) != 0
                }
            }
        };
        if needs_reconnect {
            // If parent session hit upgrade/close, drop it cleanly; if forked child, just drop.
            let _ = guard.session.take();
            let fresh = Self::handshake_with_upgrade_retry(&self.config)?;
            guard.last_negotiated_slab_size = fresh.layout.slab_size;
            guard.last_disconnect_was_upgrade = false;
            self.outer_owner_pid.store(cur_pid, Ordering::Release);
            guard.session = Some(fresh);
        }
        Ok(())
    }

    /// Unified multi-threaded `poller_active` + `Condvar` wait step (`P1-1`, `P1-3`):
    /// drains BOTH `cq_ring` and `free_write_ring` and wakes all waiters via `Condvar`.
    ///
    /// Never re-locks `self.state` inside a `Drop` guard (preventing self-deadlock on `ECONNRESET`
    /// or panic unwind, R3 Part A P0 #1).
    fn wait_for_ring_progress(
        &self,
        guard: &mut parking_lot::MutexGuard<'_, ClientState>,
        expected_sid: u64,
        deadline: Instant,
    ) -> std::result::Result<(), OpAttemptError> {
        if Instant::now() >= deadline {
            return Err(OpAttemptError::Domain(ZulufsError::TransportClosed(
                "USRBIO request timed out waiting for Mount Daemon".into(),
            )));
        }

        if guard.poller_active {
            let _ = self.cvar.wait_until(guard, deadline);
            if guard.session.as_ref().map(|s| s.session_id) != Some(expected_sid) {
                if guard.last_disconnect_was_upgrade {
                    return Err(OpAttemptError::SessionUpgradingOrReset(
                        "USRBIO session upgrading while waiting".into(),
                    ));
                }
                return Err(OpAttemptError::Domain(ZulufsError::TransportClosed(
                    "USRBIO daemon closed session while waiting".into(),
                )));
            }
            return Ok(());
        }

        // Become the single designated poller; reset `poller_active = false` and wake all
        // sibling waiters unconditionally on EVERY exit path without re-locking `self.state`!
        guard.poller_active = true;
        let res = self.wait_for_ring_progress_as_poller(guard, expected_sid, deadline);
        guard.poller_active = false;
        self.cvar.notify_all();
        res
    }

    fn wait_for_ring_progress_as_poller(
        &self,
        guard: &mut parking_lot::MutexGuard<'_, ClientState>,
        expected_sid: u64,
        deadline: Instant,
    ) -> std::result::Result<(), OpAttemptError> {
        let Some(sess) = guard.session.as_mut() else {
            return Err(if guard.last_disconnect_was_upgrade {
                OpAttemptError::SessionUpgradingOrReset("USRBIO session upgrading".into())
            } else {
                OpAttemptError::Domain(ZulufsError::TransportClosed("USRBIO session closed".into()))
            });
        };
        if sess.session_id != expected_sid {
            return Err(OpAttemptError::SessionUpgradingOrReset(
                "USRBIO session rotated".into(),
            ));
        }

        if sess.drain_rings_nonblocking() {
            return Ok(());
        }

        // Short adaptive spin before entering Dekker sleep + `libc::poll`.
        for _ in 0..64 {
            std::hint::spin_loop();
            if sess.drain_rings_nonblocking() {
                return Ok(());
            }
        }

        // Dekker StoreLoad sleep protocol on BOTH `cq_tail` and `free_write_tail` (`P0-1`, `P1-1`):
        let sock_arc = Arc::clone(&sess.sock);
        let sock_fd = sock_arc.as_raw_fd();
        let doorbell_dead = drain_doorbell_nonblocking(sock_fd).unwrap_or(true);
        if sess.drain_rings_nonblocking() {
            return Ok(());
        }
        if doorbell_dead {
            let upgrading =
                (sess.shm.flags().load(Ordering::Acquire) & RING_FLAG_DAEMON_UPGRADING) != 0;
            guard.last_disconnect_was_upgrade = upgrading;
            if !upgrading {
                // Drop dead session so future calls after daemon restart can reconnect cleanly!
                let _ = guard.session.take();
            }
            return Err(if upgrading {
                OpAttemptError::SessionUpgradingOrReset("daemon upgrading".into())
            } else {
                OpAttemptError::Domain(ZulufsError::TransportClosed(
                    "USRBIO daemon closed session socket".into(),
                ))
            });
        }

        sess.shm.client_sleeping().store(1, Ordering::Release);
        fence(Ordering::SeqCst);
        let cq_ready = sess.shm.cq_tail().load(Ordering::Acquire) != sess.cq_head;
        let fw_ready = sess.shm.free_write_tail().load(Ordering::Acquire) != sess.free_write_head;
        if cq_ready || fw_ready {
            sess.shm.client_sleeping().store(0, Ordering::Relaxed);
            sess.drain_rings_nonblocking();
            return Ok(());
        }

        let rem = deadline.saturating_duration_since(Instant::now());
        let timeout_ms = (rem.as_millis().min(50)) as libc::c_int;

        // Release `self.state` while blocked in `libc::poll` so sibling threads can submit/wait;
        // `sock_arc` pins the underlying `UnixStream` FD alive across the entire `poll` syscall!
        let poll_res = parking_lot::MutexGuard::unlocked(guard, || {
            let mut pfd = libc::pollfd {
                fd: sock_arc.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: `sock_arc` keeps the FD open and non-reusable for the entire `poll` call.
            let rc = unsafe { libc::poll(&mut pfd, 1, timeout_ms.max(1)) };
            (rc, pfd.revents)
        });
        drop(sock_arc);

        if let Some(sess) = guard.session.as_mut() {
            if sess.session_id != expected_sid {
                return Err(OpAttemptError::SessionUpgradingOrReset(
                    "USRBIO session rotated during poll".into(),
                ));
            }
            sess.shm.client_sleeping().store(0, Ordering::Relaxed);
            let drain_dead = drain_doorbell_nonblocking(sess.sock.as_raw_fd()).unwrap_or(true);
            sess.drain_rings_nonblocking();
            if drain_dead || (poll_res.0 > 0 && (poll_res.1 & (libc::POLLHUP | libc::POLLERR)) != 0)
            {
                let upgrading =
                    (sess.shm.flags().load(Ordering::Acquire) & RING_FLAG_DAEMON_UPGRADING) != 0;
                guard.last_disconnect_was_upgrade = upgrading;
                if !upgrading {
                    let _ = guard.session.take();
                }
                return Err(if upgrading {
                    OpAttemptError::SessionUpgradingOrReset("daemon upgrading".into())
                } else {
                    OpAttemptError::Domain(ZulufsError::TransportClosed(
                        "USRBIO daemon socket HUP".into(),
                    ))
                });
            }
            Ok(())
        } else {
            Err(if guard.last_disconnect_was_upgrade {
                OpAttemptError::SessionUpgradingOrReset(
                    "USRBIO session upgrading during poll".into(),
                )
            } else {
                OpAttemptError::Domain(ZulufsError::TransportClosed(
                    "USRBIO session closed during poll".into(),
                ))
            })
        }
    }

    /// Executes one USRBIO RPC (transparently reconnecting ONLY on daemon upgrade/session reset,
    /// NEVER destroying the shared session on backend domain `EBUSY`).
    #[allow(clippy::too_many_arguments)]
    fn execute_op<R>(
        &self,
        op: UsrbioOp,
        flags: u16,
        inode_id: u64,
        offset: u64,
        length: u64,
        aux_u64: u64,
        aux2_u64: u64,
        write_payload: Option<&[u8]>,
        read_handler: impl Fn(&ShmRegion, &CqEntry) -> Result<R>,
    ) -> Result<R> {
        let write_fn = |shm: &ShmRegion, slab_index: u32| -> Result<u32> {
            match write_payload {
                Some(data) => {
                    shm.write_slab_bytes_volatile(slab_index, 0, data)?;
                    Ok(data.len() as u32)
                }
                None => Ok(0),
            }
        };
        self.execute_op_with_writer(
            op,
            flags,
            inode_id,
            offset,
            length,
            aux_u64,
            aux2_u64,
            write_payload.map(|d| d.len()),
            write_fn,
            read_handler,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_op_with_writer<R>(
        &self,
        op: UsrbioOp,
        flags: u16,
        inode_id: u64,
        offset: u64,
        length: u64,
        aux_u64: u64,
        aux2_u64: u64,
        write_len: Option<usize>,
        write_fn: impl Fn(&ShmRegion, u32) -> Result<u32>,
        read_handler: impl Fn(&ShmRegion, &CqEntry) -> Result<R>,
    ) -> Result<R> {
        let mut last_err = ZulufsError::TransportClosed("USRBIO retry exhausted".into());
        for attempt in 0..3 {
            match self.execute_op_once(
                op,
                flags,
                inode_id,
                offset,
                length,
                aux_u64,
                aux2_u64,
                write_len,
                &write_fn,
                &read_handler,
            ) {
                Ok(res) => return Ok(res),
                Err(OpAttemptError::SessionUpgradingOrReset(msg)) if attempt < 2 => {
                    last_err = ZulufsError::Busy(msg);
                    {
                        let mut guard = self.state.lock();
                        if let Some(ref s) = guard.session
                            && (s.shm.flags().load(Ordering::Acquire)
                                & (RING_FLAG_DAEMON_UPGRADING | RING_FLAG_SESSION_CLOSED))
                                != 0
                        {
                            let _ = guard.session.take();
                            self.cvar.notify_all();
                        }
                    }
                    // Sleep OUTSIDE `self.state.lock()`!
                    std::thread::sleep(Duration::from_millis(20 * (attempt + 1) as u64));
                }
                Err(OpAttemptError::SessionUpgradingOrReset(msg)) => {
                    return Err(ZulufsError::Busy(msg));
                }
                Err(OpAttemptError::Domain(e)) => return Err(e),
            }
        }
        Err(last_err)
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_op_once<R>(
        &self,
        op: UsrbioOp,
        flags: u16,
        inode_id: u64,
        offset: u64,
        length: u64,
        aux_u64: u64,
        aux2_u64: u64,
        write_len: Option<usize>,
        write_fn: &impl Fn(&ShmRegion, u32) -> Result<u32>,
        read_handler: &impl Fn(&ShmRegion, &CqEntry) -> Result<R>,
    ) -> std::result::Result<R, OpAttemptError> {
        let deadline = Instant::now() + self.config.op_timeout;
        let mut guard = self.state.lock();
        self.ensure_connected_locked(&mut guard)
            .map_err(OpAttemptError::Domain)?;

        let (expected_sid, slab_size) = {
            let s = guard.session.as_ref().expect("connected");
            (s.session_id, s.layout.slab_size as usize)
        };
        if let Some(wlen) = write_len
            && wlen > slab_size
        {
            return Err(OpAttemptError::Domain(ZulufsError::InvalidArgument(
                format!("USRBIO write payload {wlen} exceeds slab_size {slab_size}"),
            )));
        }

        // Acquire a daemon-authorized Write slab if `write_len` is present.
        let write_tok = if write_len.is_some() {
            loop {
                {
                    let sess = guard.session.as_mut().ok_or_else(|| {
                        OpAttemptError::SessionUpgradingOrReset(
                            "USRBIO session disconnected".into(),
                        )
                    })?;
                    if sess.session_id != expected_sid {
                        return Err(OpAttemptError::SessionUpgradingOrReset(
                            "USRBIO session rotated before write slab acquire".into(),
                        ));
                    }
                    sess.drain_rings_nonblocking();
                    if let Some(tok) = sess.local_free_write_slabs.pop_front() {
                        break Some(tok);
                    }
                }
                self.wait_for_ring_progress(&mut guard, expected_sid, deadline)?;
            }
        } else {
            None
        };

        // Submit `SqEntry` (rolling back `write_tok` into `local_free_write_slabs` on ANY error
        // while still on `expected_sid`).
        let mut payload_written = false;
        let mut cached_payload_len = 0u32;
        let req_id = loop {
            let (slab_index, slab_generation, payload_len, rid) = {
                let sess = guard.session.as_mut().ok_or_else(|| {
                    OpAttemptError::SessionUpgradingOrReset("USRBIO session disconnected".into())
                })?;
                if sess.session_id != expected_sid {
                    return Err(OpAttemptError::SessionUpgradingOrReset(
                        "USRBIO session rotated before SQ submit".into(),
                    ));
                }
                let (si, sg, plen) = match write_tok {
                    Some(tok) => {
                        if !payload_written {
                            match write_fn(&sess.shm, tok.slab_index) {
                                Ok(written) => {
                                    payload_written = true;
                                    cached_payload_len = written;
                                }
                                Err(e) => {
                                    sess.local_free_write_slabs.push_front(tok);
                                    return Err(OpAttemptError::Domain(e));
                                }
                            }
                        }
                        (tok.slab_index, tok.generation, cached_payload_len)
                    }
                    None => (NO_SLAB_INDEX, 0, 0),
                };
                let rid = sess.next_req_id;
                sess.next_req_id = sess.next_req_id.wrapping_add(1).max(1);
                (si, sg, plen, rid)
            };
            let sqe = SqEntry {
                req_id: rid,
                op: op as u16,
                flags,
                slab_index,
                slab_generation,
                payload_len,
                inode_id,
                offset,
                length,
                aux_u64,
                aux2_u64,
            };
            let pub_res = {
                let sess = guard.session.as_mut().expect("checked");
                sess.publish_sq_entry(sqe)
            };
            match pub_res {
                Ok(()) => break rid,
                Err(ZulufsError::Busy(_)) if Instant::now() < deadline => {
                    if let Err(e) = self.wait_for_ring_progress(&mut guard, expected_sid, deadline)
                    {
                        if let Some(tok) = write_tok
                            && let Some(s) = guard.session.as_mut()
                            && s.session_id == expected_sid
                        {
                            s.local_free_write_slabs.push_front(tok);
                        }
                        return Err(e);
                    }
                }
                Err(e) => {
                    if let Some(tok) = write_tok
                        && let Some(s) = guard.session.as_mut()
                        && s.session_id == expected_sid
                    {
                        s.local_free_write_slabs.push_front(tok);
                    }
                    return Err(OpAttemptError::Domain(e));
                }
            }
        };

        // Wait for matching `CqEntry`.
        let cqe = loop {
            {
                let sess = guard.session.as_mut().ok_or_else(|| {
                    OpAttemptError::SessionUpgradingOrReset("USRBIO session disconnected".into())
                })?;
                if sess.session_id != expected_sid {
                    return Err(OpAttemptError::SessionUpgradingOrReset(
                        "USRBIO session rotated while awaiting CQE".into(),
                    ));
                }
                sess.drain_rings_nonblocking();
                if let Some(cqe) = sess.pending.remove(&req_id) {
                    break cqe;
                }
            }
            if let Err(e) = self.wait_for_ring_progress(&mut guard, expected_sid, deadline) {
                if let Some(sess) = guard.session.as_mut()
                    && sess.session_id == expected_sid
                {
                    sess.cancelled_reqs.insert(req_id);
                }
                return Err(e);
            }
        };

        // Copy out any Read slab payload BEFORE returning the Read slab token to `return_read_ring`!
        let sess = guard.session.as_mut().ok_or_else(|| {
            OpAttemptError::SessionUpgradingOrReset("USRBIO session disconnected".into())
        })?;
        if sess.session_id != expected_sid {
            return Err(OpAttemptError::SessionUpgradingOrReset(
                "USRBIO session rotated before CQE read".into(),
            ));
        }
        let outcome = if cqe.status_errno != 0 {
            Err(errno_to_error(cqe.status_errno, &format!("{op:?}")))
        } else {
            read_handler(&sess.shm, &cqe)
        };
        if cqe.slab_index != NO_SLAB_INDEX {
            sess.push_return_read_slab(SlabToken {
                slab_index: cqe.slab_index,
                generation: cqe.slab_generation,
            });
        }
        outcome.map_err(OpAttemptError::Domain)
    }

    // =========================================================================
    // High-Level Synchronous Client API
    // =========================================================================

    pub fn ping(&self) -> Result<u64> {
        self.execute_op(UsrbioOp::Ping, 0, 0, 0, 0, 0, 0, None, |_shm, cqe| {
            Ok(cqe.result_u64)
        })
    }

    pub fn stat(&self, path: &str) -> Result<InodeAttr> {
        self.execute_op(
            UsrbioOp::Stat,
            0,
            0,
            0,
            0,
            0,
            0,
            Some(path.as_bytes()),
            |shm, cqe| {
                let mut raw = vec![0u8; cqe.bytes_transferred as usize];
                if !raw.is_empty() {
                    shm.read_slab_bytes_volatile(cqe.slab_index, 0, &mut raw)?;
                }
                zulufs_common::decode_compact(&raw)
            },
        )
    }

    pub fn mkdir(&self, path: &str, mode: u32) -> Result<InodeAttr> {
        let payload = zulufs_common::encode_compact(&UsrbioMkdirPayload {
            path: path.to_owned(),
            mode,
        })?;
        self.execute_op(
            UsrbioOp::Mkdir,
            0,
            0,
            0,
            0,
            0,
            0,
            Some(&payload),
            |shm, cqe| {
                let mut raw = vec![0u8; cqe.bytes_transferred as usize];
                if !raw.is_empty() {
                    shm.read_slab_bytes_volatile(cqe.slab_index, 0, &mut raw)?;
                }
                zulufs_common::decode_compact(&raw)
            },
        )
    }

    pub fn create(
        &self,
        path: &str,
        mode: u32,
        expected_size: Option<u64>,
    ) -> Result<(u64, InodeAttr)> {
        let payload = zulufs_common::encode_compact(&UsrbioCreatePayload {
            path: path.to_owned(),
            mode,
            expected_size,
        })?;
        self.execute_op(
            UsrbioOp::Create,
            0,
            0,
            0,
            0,
            0,
            0,
            Some(&payload),
            |shm, cqe| {
                let mut raw = vec![0u8; cqe.bytes_transferred as usize];
                if !raw.is_empty() {
                    shm.read_slab_bytes_volatile(cqe.slab_index, 0, &mut raw)?;
                }
                let attr: InodeAttr = zulufs_common::decode_compact(&raw)?;
                Ok((cqe.result_u64, attr))
            },
        )
    }

    pub fn open(&self, path: &str, write: bool, trunc: bool) -> Result<(u64, InodeAttr)> {
        let payload = zulufs_common::encode_compact(&UsrbioOpenPayload {
            path: path.to_owned(),
            write,
            trunc,
        })?;
        self.execute_op(
            UsrbioOp::Open,
            0,
            0,
            0,
            0,
            0,
            0,
            Some(&payload),
            |shm, cqe| {
                let mut raw = vec![0u8; cqe.bytes_transferred as usize];
                if !raw.is_empty() {
                    shm.read_slab_bytes_volatile(cqe.slab_index, 0, &mut raw)?;
                }
                let attr: InodeAttr = zulufs_common::decode_compact(&raw)?;
                Ok((cqe.result_u64, attr))
            },
        )
    }

    pub fn close(&self, handle_id: u64) -> Result<()> {
        self.execute_op(
            UsrbioOp::Close,
            0,
            handle_id,
            0,
            0,
            0,
            0,
            None,
            |_shm, _cqe| Ok(()),
        )
    }

    pub fn fsync(&self, handle_id: u64) -> Result<u64> {
        self.execute_op(
            UsrbioOp::Fsync,
            0,
            handle_id,
            0,
            0,
            0,
            0,
            None,
            |_shm, cqe| Ok(cqe.result_u64),
        )
    }

    pub fn seal_and_atomic_rename(
        &self,
        handle_id: u64,
        tmp_path: &str,
        dst_path: &str,
    ) -> Result<(InodeId, u64)> {
        let payload = zulufs_common::encode_compact(&UsrbioSealRenamePayload {
            handle_id,
            tmp_path: tmp_path.to_owned(),
            dst_path: dst_path.to_owned(),
        })?;
        self.execute_op(
            UsrbioOp::SealAndAtomicRename,
            0,
            handle_id,
            0,
            0,
            0,
            0,
            Some(&payload),
            |_shm, cqe| Ok((InodeId::from_raw(cqe.result_u64), cqe.result2_u64)),
        )
    }

    pub fn unlink(&self, path: &str) -> Result<()> {
        self.execute_op(
            UsrbioOp::Unlink,
            0,
            0,
            0,
            0,
            0,
            0,
            Some(path.as_bytes()),
            |_shm, _cqe| Ok(()),
        )
    }

    pub fn rmdir(&self, path: &str) -> Result<()> {
        self.execute_op(
            UsrbioOp::Rmdir,
            0,
            0,
            0,
            0,
            0,
            0,
            Some(path.as_bytes()),
            |_shm, _cqe| Ok(()),
        )
    }

    pub fn rename(&self, src: &str, dst: &str) -> Result<()> {
        let payload = zulufs_common::encode_compact(&UsrbioTwoPathPayload {
            src: src.to_owned(),
            dst: dst.to_owned(),
        })?;
        self.execute_op(
            UsrbioOp::Rename,
            0,
            0,
            0,
            0,
            0,
            0,
            Some(&payload),
            |_shm, _cqe| Ok(()),
        )
    }

    pub fn symlink(&self, target: &str, link_path: &str) -> Result<InodeAttr> {
        let payload = zulufs_common::encode_compact(&UsrbioTwoPathPayload {
            src: target.to_owned(),
            dst: link_path.to_owned(),
        })?;
        self.execute_op(
            UsrbioOp::Symlink,
            0,
            0,
            0,
            0,
            0,
            0,
            Some(&payload),
            |shm, cqe| {
                let mut raw = vec![0u8; cqe.bytes_transferred as usize];
                if !raw.is_empty() {
                    shm.read_slab_bytes_volatile(cqe.slab_index, 0, &mut raw)?;
                }
                zulufs_common::decode_compact(&raw)
            },
        )
    }

    pub fn readlink(&self, path: &str) -> Result<String> {
        self.execute_op(
            UsrbioOp::Readlink,
            0,
            0,
            0,
            0,
            0,
            0,
            Some(path.as_bytes()),
            |shm, cqe| {
                let mut raw = vec![0u8; cqe.bytes_transferred as usize];
                if !raw.is_empty() {
                    shm.read_slab_bytes_volatile(cqe.slab_index, 0, &mut raw)?;
                }
                String::from_utf8(raw).map_err(|e| ZulufsError::Codec(e.to_string()))
            },
        )
    }

    pub fn link(&self, src: &str, dst: &str) -> Result<InodeAttr> {
        let payload = zulufs_common::encode_compact(&UsrbioTwoPathPayload {
            src: src.to_owned(),
            dst: dst.to_owned(),
        })?;
        self.execute_op(
            UsrbioOp::Link,
            0,
            0,
            0,
            0,
            0,
            0,
            Some(&payload),
            |shm, cqe| {
                let mut raw = vec![0u8; cqe.bytes_transferred as usize];
                if !raw.is_empty() {
                    shm.read_slab_bytes_volatile(cqe.slab_index, 0, &mut raw)?;
                }
                zulufs_common::decode_compact(&raw)
            },
        )
    }

    pub fn truncate(&self, path: &str, new_size: u64) -> Result<()> {
        let payload = zulufs_common::encode_compact(&UsrbioTruncatePayload {
            path: path.to_owned(),
            new_size,
        })?;
        self.execute_op(
            UsrbioOp::Truncate,
            0,
            0,
            new_size,
            0,
            0,
            0,
            Some(&payload),
            |_shm, _cqe| Ok(()),
        )
    }

    /// Reads `[offset, offset + dst.len())` from `path` directly into `dst` in bounded slab chunks.
    pub fn pread_into(&self, path: &str, offset: u64, dst: &mut [u8]) -> Result<usize> {
        if dst.is_empty() {
            return Ok(0);
        }
        let max_step = self.slab_size() as usize;
        let mut total_read = 0usize;
        while total_read < dst.len() {
            let step = (dst.len() - total_read).min(max_step);
            let cur_off = offset
                .checked_add(total_read as u64)
                .ok_or_else(|| ZulufsError::InvalidArgument("pread_into offset overflow".into()))?;
            let chunk_buf = std::cell::RefCell::new(&mut dst[total_read..total_read + step]);
            let got = self.execute_op(
                UsrbioOp::Pread,
                0,
                0,
                cur_off,
                step as u64,
                0,
                0,
                Some(path.as_bytes()),
                |shm, cqe| {
                    let n = (cqe.bytes_transferred as usize).min(step);
                    if n > 0 {
                        let mut slice = chunk_buf.borrow_mut();
                        shm.read_slab_bytes_volatile(cqe.slab_index, 0, &mut slice[..n])?;
                    }
                    Ok(n)
                },
            )?;
            total_read += got;
            if got < step {
                break;
            }
        }
        Ok(total_read)
    }

    /// Reads `[offset, offset + dst.len())` from an open `handle_id` directly into `dst`.
    pub fn pread_handle_into(&self, handle_id: u64, offset: u64, dst: &mut [u8]) -> Result<usize> {
        if dst.is_empty() {
            return Ok(0);
        }
        let max_step = self.slab_size() as usize;
        let mut total_read = 0usize;
        while total_read < dst.len() {
            let step = (dst.len() - total_read).min(max_step);
            let cur_off = offset.checked_add(total_read as u64).ok_or_else(|| {
                ZulufsError::InvalidArgument("pread_handle_into offset overflow".into())
            })?;
            let chunk_buf = std::cell::RefCell::new(&mut dst[total_read..total_read + step]);
            let got = self.execute_op(
                UsrbioOp::Pread,
                1,
                handle_id,
                cur_off,
                step as u64,
                0,
                0,
                None,
                |shm, cqe| {
                    let n = (cqe.bytes_transferred as usize).min(step);
                    if n > 0 {
                        let mut slice = chunk_buf.borrow_mut();
                        shm.read_slab_bytes_volatile(cqe.slab_index, 0, &mut slice[..n])?;
                    }
                    Ok(n)
                },
            )?;
            total_read += got;
            if got < step {
                break;
            }
        }
        Ok(total_read)
    }

    /// Writes `data` at `offset` to an open writable `handle_id` in bounded slab chunks.
    pub fn pwrite_handle(&self, handle_id: u64, offset: u64, data: &[u8]) -> Result<usize> {
        if data.is_empty() {
            return Ok(0);
        }
        let max_step = self.slab_size() as usize;
        let mut written = 0usize;
        while written < data.len() {
            let step = (data.len() - written).min(max_step);
            let cur_off = offset.checked_add(written as u64).ok_or_else(|| {
                ZulufsError::InvalidArgument("pwrite_handle offset overflow".into())
            })?;
            let got = self.execute_op(
                UsrbioOp::Pwrite,
                1,
                handle_id,
                cur_off,
                step as u64,
                0,
                0,
                Some(&data[written..written + step]),
                |_shm, cqe| Ok(cqe.bytes_transferred as usize),
            )?;
            if got == 0 {
                return Err(ZulufsError::Io(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "USRBIO pwrite_handle returned 0 bytes",
                )));
            }
            written += got;
        }
        Ok(written)
    }

    /// Writes `data` at `offset` to `path` (opening/creating via daemon path-write fast path).
    pub fn pwrite(&self, path: &str, offset: u64, data: &[u8]) -> Result<usize> {
        if data.is_empty() {
            return Ok(0);
        }
        let path_bytes = path.as_bytes();
        let header_len = 4 + path_bytes.len();
        let slab_size = self.slab_size() as usize;
        if header_len >= slab_size {
            return Err(ZulufsError::InvalidArgument(
                "path exceeds slab_size".into(),
            ));
        }
        let max_data = slab_size - header_len;
        let mut written = 0usize;
        let mut buf = Vec::with_capacity(header_len + data.len().min(max_data));
        while written < data.len() {
            let step = (data.len() - written).min(max_data);
            buf.clear();
            buf.extend_from_slice(&(path_bytes.len() as u32).to_le_bytes());
            buf.extend_from_slice(path_bytes);
            buf.extend_from_slice(&data[written..written + step]);
            let cur_off = offset
                .checked_add(written as u64)
                .ok_or_else(|| ZulufsError::InvalidArgument("pwrite offset overflow".into()))?;
            let got = self.execute_op(
                UsrbioOp::Pwrite,
                0,
                0,
                cur_off,
                step as u64,
                0,
                0,
                Some(&buf),
                |_shm, cqe| Ok(cqe.bytes_transferred as usize),
            )?;
            if got == 0 {
                return Err(ZulufsError::Io(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "USRBIO pwrite returned 0 bytes",
                )));
            }
            written += got;
        }
        Ok(written)
    }

    /// Vectorized multi-file / multi-range scatter-gather read into `dst` (`Lance`/`Parquet`/`SafeTensors`).
    ///
    /// Automatically batches ranges to fit within `slab_size` so arbitrarily large scatter-gather
    /// lists execute in minimal ring round-trips!
    pub fn read_ranges_into(&self, items: &[ReadRangeItem], dst: &mut [u8]) -> Result<usize> {
        if items.is_empty() || dst.is_empty() {
            return Ok(0);
        }
        for item in items {
            let end = (item.dst_offset as usize)
                .checked_add(item.len as usize)
                .ok_or_else(|| ZulufsError::InvalidArgument("read_ranges dst overflow".into()))?;
            if end > dst.len() {
                return Err(ZulufsError::InvalidArgument(format!(
                    "read_ranges range [{}..{end}) exceeds dst len {}",
                    item.dst_offset,
                    dst.len()
                )));
            }
        }

        let slab_size = self.slab_size() as usize;
        let max_req_payload = slab_size.min(MAX_USRBIO_READ_RANGES_PATH_PAYLOAD_BYTES);
        let mut total_bytes = 0usize;
        let mut idx = 0usize;
        while idx < items.len() {
            // Pack as many ranges into one Read slab as fit cleanly inside `slab_size`,
            // the daemon's ReadRangesPath control-payload cap, and unique-component budget.
            let mut batch: Vec<ReadRangeItem> = Vec::new();
            let mut batch_dst_offsets: Vec<(usize, usize, usize)> = Vec::new(); // (slab_off, dst_off, len)
            let mut unique_paths: HashSet<&str> = HashSet::new();
            let mut unique_components = 0usize;
            let mut est_payload_bytes = 8usize;
            let mut slab_cursor = 0usize;

            while idx < items.len() {
                let it = &items[idx];
                let len = it.len as usize;
                if len > slab_size {
                    // Split a single range larger than `slab_size` via `pread_into`.
                    if batch.is_empty() {
                        let dst_off = it.dst_offset as usize;
                        let n =
                            self.pread_into(&it.path, it.offset, &mut dst[dst_off..dst_off + len])?;
                        total_bytes += n;
                        idx += 1;
                    }
                    break;
                }
                let added_comps = if unique_paths.contains(it.path.as_str()) {
                    0
                } else {
                    it.path.split('/').filter(|s| !s.is_empty()).count()
                };
                let item_est_bytes = it.path.len().saturating_add(32);
                if (batch.len() >= MAX_USRBIO_READ_RANGES_ITEMS
                    || slab_cursor.saturating_add(len) > slab_size
                    || est_payload_bytes.saturating_add(item_est_bytes) > max_req_payload
                    || unique_components.saturating_add(added_comps)
                        > MAX_USRBIO_READ_RANGES_UNIQUE_COMPONENTS)
                    && !batch.is_empty()
                {
                    break;
                }
                if unique_paths.insert(it.path.as_str()) {
                    unique_components = unique_components.saturating_add(added_comps);
                }
                est_payload_bytes = est_payload_bytes.saturating_add(item_est_bytes);
                batch.push(ReadRangeItem {
                    path: it.path.clone(),
                    offset: it.offset,
                    len: it.len,
                    dst_offset: slab_cursor as u32,
                });
                batch_dst_offsets.push((slab_cursor, it.dst_offset as usize, len));
                slab_cursor += len;
                idx += 1;
            }

            if batch.is_empty() {
                continue;
            }
            let req_bytes = zulufs_common::encode_compact(&batch)?;
            if req_bytes.len() > max_req_payload {
                // Fallback: issue each item individually if serialized metadata exceeds cap.
                for (it, (_, dst_off, len)) in batch.iter().zip(batch_dst_offsets.iter()) {
                    let n =
                        self.pread_into(&it.path, it.offset, &mut dst[*dst_off..*dst_off + *len])?;
                    total_bytes += n;
                }
                continue;
            }

            let dst_cell = std::cell::RefCell::new(&mut *dst);
            let copied = self.execute_op(
                UsrbioOp::ReadRanges,
                0,
                0,
                0,
                slab_cursor as u64,
                batch.len() as u64,
                0,
                Some(&req_bytes),
                |shm, cqe| {
                    let valid_bytes = cqe.bytes_transferred as usize;
                    let mut out = dst_cell.borrow_mut();
                    let mut sum = 0usize;
                    for &(slab_off, dst_off, len) in &batch_dst_offsets {
                        if len == 0 || slab_off >= valid_bytes {
                            continue;
                        }
                        let avail = (valid_bytes - slab_off).min(len);
                        if avail > 0 {
                            shm.read_slab_bytes_volatile(
                                cqe.slab_index,
                                slab_off,
                                &mut out[dst_off..dst_off + avail],
                            )?;
                            sum += avail;
                        }
                    }
                    Ok(sum)
                },
            )?;
            total_bytes += copied;
        }
        Ok(total_bytes)
    }

    /// Vectorized scatter-gather over daemon-authorized raw `InodeId`s using packed `#[repr(C)]`
    /// [`ReadRangeSpec`] descriptors (zero JSON overhead on the hot path).
    pub fn read_inode_ranges_into(&self, specs: &[ReadRangeSpec], dst: &mut [u8]) -> Result<usize> {
        if specs.is_empty() || dst.is_empty() {
            return Ok(0);
        }
        let slab_size = self.slab_size() as usize;
        // Each wire-encoded `ReadRangeSpec` takes 24 bytes after the 4-byte count header.
        let max_specs = MAX_USRBIO_READ_RANGES_ITEMS
            .min(slab_size.saturating_sub(4) / 24)
            .max(1);
        let mut max_end = 0usize;
        let mut aggregate_bytes = Some(0usize);
        for sp in specs {
            let len = sp.len as usize;
            let end = (sp.dst_offset as usize)
                .checked_add(len)
                .ok_or_else(|| ZulufsError::InvalidArgument("ReadRangeSpec overflow".into()))?;
            if end > dst.len() {
                return Err(ZulufsError::InvalidArgument(format!(
                    "ReadRangeSpec end {end} exceeds dst ({})",
                    dst.len()
                )));
            }
            if len > slab_size {
                return Err(ZulufsError::InvalidArgument(format!(
                    "ReadRangeSpec len {len} exceeds slab ({slab_size})"
                )));
            }
            max_end = max_end.max(end);
            aggregate_bytes = aggregate_bytes.and_then(|acc| acc.checked_add(len));
        }

        if specs.len() > max_specs
            || max_end > slab_size
            || aggregate_bytes.is_none_or(|total| total > slab_size)
        {
            let mut total_bytes = 0usize;
            let mut idx = 0usize;
            while idx < specs.len() {
                let mut batch: Vec<ReadRangeSpec> = Vec::new();
                let mut batch_dst_offsets: Vec<(usize, usize, usize)> = Vec::new();
                let mut slab_cursor = 0usize;
                while idx < specs.len() {
                    let sp = specs[idx];
                    let len = sp.len as usize;
                    if (batch.len() >= max_specs || slab_cursor.saturating_add(len) > slab_size)
                        && !batch.is_empty()
                    {
                        break;
                    }
                    batch.push(ReadRangeSpec {
                        inode_id: sp.inode_id,
                        offset: sp.offset,
                        len: sp.len,
                        dst_offset: slab_cursor as u32,
                    });
                    batch_dst_offsets.push((slab_cursor, sp.dst_offset as usize, len));
                    slab_cursor += len;
                    idx += 1;
                }
                let mut req_bytes = Vec::with_capacity(4 + batch.len() * 24);
                req_bytes.extend_from_slice(&(batch.len() as u32).to_le_bytes());
                for sp in &batch {
                    req_bytes.extend_from_slice(&sp.inode_id.to_le_bytes());
                    req_bytes.extend_from_slice(&sp.offset.to_le_bytes());
                    req_bytes.extend_from_slice(&sp.len.to_le_bytes());
                    req_bytes.extend_from_slice(&sp.dst_offset.to_le_bytes());
                }
                let dst_cell = std::cell::RefCell::new(&mut *dst);
                let copied = self.execute_op(
                    UsrbioOp::ReadRanges,
                    1,
                    0,
                    0,
                    slab_cursor as u64,
                    batch.len() as u64,
                    0,
                    Some(&req_bytes),
                    |shm, cqe| {
                        let valid_bytes = cqe.bytes_transferred as usize;
                        let mut out = dst_cell.borrow_mut();
                        let mut sum = 0usize;
                        for &(slab_off, dst_off, len) in &batch_dst_offsets {
                            if len == 0 || slab_off >= valid_bytes {
                                continue;
                            }
                            let avail = (valid_bytes - slab_off).min(len);
                            if avail > 0 {
                                shm.read_slab_bytes_volatile(
                                    cqe.slab_index,
                                    slab_off,
                                    &mut out[dst_off..dst_off + avail],
                                )?;
                                sum += avail;
                            }
                        }
                        Ok(sum)
                    },
                )?;
                total_bytes += copied;
            }
            return Ok(total_bytes);
        }

        let mut req_bytes = Vec::with_capacity(4 + std::mem::size_of_val(specs));
        req_bytes.extend_from_slice(&(specs.len() as u32).to_le_bytes());
        for sp in specs {
            req_bytes.extend_from_slice(&sp.inode_id.to_le_bytes());
            req_bytes.extend_from_slice(&sp.offset.to_le_bytes());
            req_bytes.extend_from_slice(&sp.len.to_le_bytes());
            req_bytes.extend_from_slice(&sp.dst_offset.to_le_bytes());
        }
        let dst_cell = std::cell::RefCell::new(dst);
        self.execute_op(
            UsrbioOp::ReadRanges,
            1,
            0,
            0,
            max_end as u64,
            specs.len() as u64,
            0,
            Some(&req_bytes),
            |shm, cqe| {
                let n = (cqe.bytes_transferred as usize).min(max_end);
                if n > 0 {
                    let mut out = dst_cell.borrow_mut();
                    shm.read_slab_bytes_volatile(cqe.slab_index, 0, &mut out[..n])?;
                }
                Ok(n)
            },
        )
    }

    // =========================================================================
    // Raw-Pointer Volatile API for Foreign Buffers (e.g. CPython `Py_buffer`
    // while GIL is released — avoids materializing `&mut [u8]`/`&[u8]` UB).
    // =========================================================================

    /// Reads `[offset, offset + dst_len)` from `path` directly into raw pointer `dst` via volatile
    /// copies without materializing `&mut [u8]`.
    ///
    /// # Safety
    /// Caller must ensure `dst` is valid for `dst_len` writable bytes for the duration of this call.
    pub unsafe fn pread_into_raw(
        &self,
        path: &str,
        offset: u64,
        dst: *mut u8,
        dst_len: usize,
    ) -> Result<usize> {
        if dst_len == 0 {
            return Ok(0);
        }
        let max_step = self.slab_size() as usize;
        let mut total_read = 0usize;
        while total_read < dst_len {
            let step = (dst_len - total_read).min(max_step);
            let cur_off = offset.checked_add(total_read as u64).ok_or_else(|| {
                ZulufsError::InvalidArgument("pread_into_raw offset overflow".into())
            })?;
            // SAFETY: `total_read + step <= dst_len` within caller's pinned buffer.
            let chunk_ptr = unsafe { dst.add(total_read) };
            let got = self.execute_op(
                UsrbioOp::Pread,
                0,
                0,
                cur_off,
                step as u64,
                0,
                0,
                Some(path.as_bytes()),
                |shm, cqe| {
                    let n = (cqe.bytes_transferred as usize).min(step);
                    if n > 0 {
                        // SAFETY: `chunk_ptr` is valid for `step >= n` writable bytes.
                        unsafe {
                            shm.read_slab_to_raw_ptr_volatile(cqe.slab_index, 0, chunk_ptr, n)?;
                        }
                    }
                    Ok(n)
                },
            )?;
            total_read += got;
            if got < step {
                break;
            }
        }
        Ok(total_read)
    }

    /// Reads `[offset, offset + dst_len)` from open `handle_id` into raw pointer `dst`.
    ///
    /// # Safety
    /// Caller must ensure `dst` is valid for `dst_len` writable bytes for the duration of this call.
    pub unsafe fn pread_handle_into_raw(
        &self,
        handle_id: u64,
        offset: u64,
        dst: *mut u8,
        dst_len: usize,
    ) -> Result<usize> {
        if dst_len == 0 {
            return Ok(0);
        }
        let max_step = self.slab_size() as usize;
        let mut total_read = 0usize;
        while total_read < dst_len {
            let step = (dst_len - total_read).min(max_step);
            let cur_off = offset.checked_add(total_read as u64).ok_or_else(|| {
                ZulufsError::InvalidArgument("pread_handle_into_raw offset overflow".into())
            })?;
            // SAFETY: `total_read + step <= dst_len`.
            let chunk_ptr = unsafe { dst.add(total_read) };
            let got = self.execute_op(
                UsrbioOp::Pread,
                1,
                handle_id,
                cur_off,
                step as u64,
                0,
                0,
                None,
                |shm, cqe| {
                    let n = (cqe.bytes_transferred as usize).min(step);
                    if n > 0 {
                        // SAFETY: `chunk_ptr` is valid for `step >= n` writable bytes.
                        unsafe {
                            shm.read_slab_to_raw_ptr_volatile(cqe.slab_index, 0, chunk_ptr, n)?;
                        }
                    }
                    Ok(n)
                },
            )?;
            total_read += got;
            if got < step {
                break;
            }
        }
        Ok(total_read)
    }

    /// Writes `src_len` bytes from raw pointer `src` to open `handle_id` at `offset` via volatile copies.
    ///
    /// # Safety
    /// Caller must ensure `src` is valid for `src_len` readable bytes for the duration of this call.
    pub unsafe fn pwrite_handle_raw(
        &self,
        handle_id: u64,
        offset: u64,
        src: *const u8,
        src_len: usize,
    ) -> Result<usize> {
        if src_len == 0 {
            return Ok(0);
        }
        let max_step = self.slab_size() as usize;
        let mut written = 0usize;
        while written < src_len {
            let step = (src_len - written).min(max_step);
            let cur_off = offset.checked_add(written as u64).ok_or_else(|| {
                ZulufsError::InvalidArgument("pwrite_handle_raw offset overflow".into())
            })?;
            // SAFETY: `written + step <= src_len`.
            let chunk_ptr = unsafe { src.add(written) };
            let got = self.execute_op_with_writer(
                UsrbioOp::Pwrite,
                1,
                handle_id,
                cur_off,
                step as u64,
                0,
                0,
                Some(step),
                |shm, slab_index| {
                    // SAFETY: `chunk_ptr` is valid for `step` readable bytes.
                    unsafe {
                        shm.write_slab_from_raw_ptr_volatile(slab_index, 0, chunk_ptr, step)?;
                    }
                    Ok(step as u32)
                },
                |_shm, cqe| Ok(cqe.bytes_transferred as usize),
            )?;
            if got == 0 {
                return Err(ZulufsError::Io(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "USRBIO pwrite_handle_raw returned 0 bytes",
                )));
            }
            written += got;
        }
        Ok(written)
    }

    /// Writes `src_len` bytes from raw pointer `src` to `path` at `offset` via volatile copies.
    ///
    /// # Safety
    /// Caller must ensure `src` is valid for `src_len` readable bytes for the duration of this call.
    pub unsafe fn pwrite_raw(
        &self,
        path: &str,
        offset: u64,
        src: *const u8,
        src_len: usize,
    ) -> Result<usize> {
        if src_len == 0 {
            return Ok(0);
        }
        let path_bytes = path.as_bytes();
        let header_len = 4 + path_bytes.len();
        let slab_size = self.slab_size() as usize;
        if header_len >= slab_size {
            return Err(ZulufsError::InvalidArgument(
                "path exceeds slab_size".into(),
            ));
        }
        let max_data = slab_size - header_len;
        let mut hdr = Vec::with_capacity(header_len);
        hdr.extend_from_slice(&(path_bytes.len() as u32).to_le_bytes());
        hdr.extend_from_slice(path_bytes);

        let mut written = 0usize;
        while written < src_len {
            let step = (src_len - written).min(max_data);
            let cur_off = offset
                .checked_add(written as u64)
                .ok_or_else(|| ZulufsError::InvalidArgument("pwrite_raw offset overflow".into()))?;
            // SAFETY: `written + step <= src_len`.
            let chunk_ptr = unsafe { src.add(written) };
            let got = self.execute_op_with_writer(
                UsrbioOp::Pwrite,
                0,
                0,
                cur_off,
                step as u64,
                0,
                0,
                Some(header_len + step),
                |shm, slab_index| {
                    shm.write_slab_bytes_volatile(slab_index, 0, &hdr)?;
                    // SAFETY: `chunk_ptr` is valid for `step` readable bytes.
                    unsafe {
                        shm.write_slab_from_raw_ptr_volatile(
                            slab_index, header_len, chunk_ptr, step,
                        )?;
                    }
                    Ok((header_len + step) as u32)
                },
                |_shm, cqe| Ok(cqe.bytes_transferred as usize),
            )?;
            if got == 0 {
                return Err(ZulufsError::Io(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "USRBIO pwrite_raw returned 0 bytes",
                )));
            }
            written += got;
        }
        Ok(written)
    }

    /// Vectorized scatter-gather read into raw pointer `dst` (`dst_len` bytes) without creating
    /// `&mut [u8]` over foreign memory.
    ///
    /// # Safety
    /// Caller must ensure `dst` is valid for `dst_len` writable bytes for the duration of this call.
    pub unsafe fn read_ranges_into_raw(
        &self,
        items: &[ReadRangeItem],
        dst: *mut u8,
        dst_len: usize,
    ) -> Result<usize> {
        if items.is_empty() || dst_len == 0 {
            return Ok(0);
        }
        for item in items {
            let end = (item.dst_offset as usize)
                .checked_add(item.len as usize)
                .ok_or_else(|| ZulufsError::InvalidArgument("read_ranges dst overflow".into()))?;
            if end > dst_len {
                return Err(ZulufsError::InvalidArgument(format!(
                    "read_ranges range [{}..{end}) exceeds dst len {dst_len}",
                    item.dst_offset
                )));
            }
        }

        let slab_size = self.slab_size() as usize;
        let max_req_payload = slab_size.min(MAX_USRBIO_READ_RANGES_PATH_PAYLOAD_BYTES);
        let mut total_bytes = 0usize;
        let mut idx = 0usize;
        while idx < items.len() {
            let mut batch: Vec<ReadRangeItem> = Vec::new();
            let mut batch_dst_offsets: Vec<(usize, usize, usize)> = Vec::new();
            let mut unique_paths: HashSet<&str> = HashSet::new();
            let mut unique_components = 0usize;
            let mut est_payload_bytes = 8usize;
            let mut slab_cursor = 0usize;

            while idx < items.len() {
                let it = &items[idx];
                let len = it.len as usize;
                if len > slab_size {
                    if batch.is_empty() {
                        let dst_off = it.dst_offset as usize;
                        // SAFETY: `dst_off + len <= dst_len` verified above.
                        let n = unsafe {
                            self.pread_into_raw(&it.path, it.offset, dst.add(dst_off), len)?
                        };
                        total_bytes += n;
                        idx += 1;
                    }
                    break;
                }
                let added_comps = if unique_paths.contains(it.path.as_str()) {
                    0
                } else {
                    it.path.split('/').filter(|s| !s.is_empty()).count()
                };
                let item_est_bytes = it.path.len().saturating_add(32);
                if (batch.len() >= MAX_USRBIO_READ_RANGES_ITEMS
                    || slab_cursor.saturating_add(len) > slab_size
                    || est_payload_bytes.saturating_add(item_est_bytes) > max_req_payload
                    || unique_components.saturating_add(added_comps)
                        > MAX_USRBIO_READ_RANGES_UNIQUE_COMPONENTS)
                    && !batch.is_empty()
                {
                    break;
                }
                if unique_paths.insert(it.path.as_str()) {
                    unique_components = unique_components.saturating_add(added_comps);
                }
                est_payload_bytes = est_payload_bytes.saturating_add(item_est_bytes);
                batch.push(ReadRangeItem {
                    path: it.path.clone(),
                    offset: it.offset,
                    len: it.len,
                    dst_offset: slab_cursor as u32,
                });
                batch_dst_offsets.push((slab_cursor, it.dst_offset as usize, len));
                slab_cursor += len;
                idx += 1;
            }

            if batch.is_empty() {
                continue;
            }
            let req_bytes = zulufs_common::encode_compact(&batch)?;
            if req_bytes.len() > max_req_payload {
                for (it, (_, dst_off, len)) in batch.iter().zip(batch_dst_offsets.iter()) {
                    // SAFETY: `*dst_off + *len <= dst_len` verified above.
                    let n = unsafe {
                        self.pread_into_raw(&it.path, it.offset, dst.add(*dst_off), *len)?
                    };
                    total_bytes += n;
                }
                continue;
            }

            let copied = self.execute_op(
                UsrbioOp::ReadRanges,
                0,
                0,
                0,
                slab_cursor as u64,
                batch.len() as u64,
                0,
                Some(&req_bytes),
                |shm, cqe| {
                    let valid_bytes = cqe.bytes_transferred as usize;
                    let mut sum = 0usize;
                    for &(slab_off, dst_off, len) in &batch_dst_offsets {
                        if len == 0 || slab_off >= valid_bytes {
                            continue;
                        }
                        let avail = (valid_bytes - slab_off).min(len);
                        if avail > 0 {
                            // SAFETY: `dst_off + avail <= dst_len` verified above.
                            unsafe {
                                shm.read_slab_to_raw_ptr_volatile(
                                    cqe.slab_index,
                                    slab_off,
                                    dst.add(dst_off),
                                    avail,
                                )?;
                            }
                            sum += avail;
                        }
                    }
                    Ok(sum)
                },
            )?;
            total_bytes += copied;
        }
        Ok(total_bytes)
    }

    /// Writes a `256-bit` `Chunk KV` block directly from raw pointer `src` (`src_len` bytes) into
    /// USRBIO shared memory via volatile writes (`kv_namespace_id` is enforced daemon-side).
    ///
    /// # Safety
    /// Caller must ensure `src` is valid for `src_len` readable bytes for the duration of this call.
    pub unsafe fn chunk_kv_put_raw(
        &self,
        model_layout_salt: u64,
        prefix_hash_128: u128,
        src: *const u8,
        src_len: usize,
        replicas: u8,
    ) -> Result<usize> {
        // SAFETY: caller upholds raw pointer readability contract for `src_len` bytes.
        unsafe {
            self.chunk_kv_put_raw_with_ttl(
                model_layout_salt,
                prefix_hash_128,
                src,
                src_len,
                replicas,
                None,
            )
        }
    }

    /// Writes a `256-bit` `Chunk KV` block with an optional per-entry `ttl_ms` (bounded by the
    /// Mount / Storage Daemon max TTL ceiling) directly from raw pointer `src` (`src_len` bytes).
    ///
    /// # Safety
    /// Caller must ensure `src` is valid for `src_len` readable bytes for the duration of this call.
    pub unsafe fn chunk_kv_put_raw_with_ttl(
        &self,
        model_layout_salt: u64,
        prefix_hash_128: u128,
        src: *const u8,
        src_len: usize,
        replicas: u8,
        ttl_ms: Option<u64>,
    ) -> Result<usize> {
        if src_len == 0 {
            return Err(ZulufsError::InvalidArgument(
                "chunk_kv_put_raw payload cannot be empty".into(),
            ));
        }
        if ttl_ms == Some(0) {
            return Err(ZulufsError::InvalidArgument(
                "chunk_kv_put_raw ttl_ms must be > 0".into(),
            ));
        }
        let slab_size = self.slab_size() as usize;
        if src_len > slab_size {
            return Err(ZulufsError::InvalidArgument(format!(
                "chunk_kv_put_raw len {src_len} exceeds USRBIO slab_size {slab_size}"
            )));
        }
        let hi = (prefix_hash_128 >> 64) as u64;
        let lo = prefix_hash_128 as u64;
        let mut flags = u16::from(replicas.clamp(1, 3));
        let offset = match ttl_ms {
            Some(ms) => {
                flags |= SQE_FLAG_CHUNK_KV_HAS_TTL;
                ms
            }
            None => 0,
        };
        self.execute_op_with_writer(
            UsrbioOp::ChunkKvPut,
            flags,
            model_layout_salt,
            offset,
            src_len as u64,
            hi,
            lo,
            Some(src_len),
            |shm, slab_index| {
                // SAFETY: caller guarantees `src` is readable for `src_len` bytes.
                unsafe {
                    shm.write_slab_from_raw_ptr_volatile(slab_index, 0, src, src_len)?;
                }
                Ok(src_len as u32)
            },
            |_shm, cqe| Ok(cqe.result_u64 as usize),
        )
    }

    /// Reads a `256-bit` `Chunk KV` block directly into raw pointer `dst` (`dst_len` bytes) via
    /// volatile reads (`0` Write slabs consumed!). Returns `Ok(Some(bytes_read))` or `Ok(None)` (`CacheMiss`).
    ///
    /// # Safety
    /// Caller must ensure `dst` is valid for `dst_len` writable bytes for the duration of this call.
    pub unsafe fn chunk_kv_get_into_raw(
        &self,
        model_layout_salt: u64,
        prefix_hash_128: u128,
        dst: *mut u8,
        dst_len: usize,
        replicas: u8,
    ) -> Result<Option<usize>> {
        let slab_size = self.slab_size() as usize;
        let max_len = dst_len.min(slab_size);
        let hi = (prefix_hash_128 >> 64) as u64;
        let lo = prefix_hash_128 as u64;
        let rep = u16::from(replicas.clamp(1, 3));
        self.execute_op(
            UsrbioOp::ChunkKvGet,
            rep,
            model_layout_salt,
            0,
            max_len as u64,
            hi,
            lo,
            None,
            |shm, cqe| {
                if cqe.aux_flags == 0 {
                    return Ok(None);
                }
                let got = cqe.bytes_transferred as usize;
                if got > dst_len {
                    return Err(ZulufsError::InvalidArgument(format!(
                        "chunk_kv_get_into_raw payload {got} B exceeds dst_len {dst_len} B"
                    )));
                }
                if got > 0 {
                    // SAFETY: caller guarantees `dst` is writable for `dst_len >= got` bytes.
                    unsafe {
                        shm.read_slab_to_raw_ptr_volatile(cqe.slab_index, 0, dst, got)?;
                    }
                }
                Ok(Some(got))
            },
        )
    }

    /// Batched `Chunk KV` lookup directly into per-item raw writable buffers (`dsts`).
    ///
    /// # Safety
    /// Caller must ensure every `(ptr, len)` in `dsts` is valid for `len` writable bytes.
    pub unsafe fn chunk_kv_batch_get_into_raw(
        &self,
        model_layout_salt: u64,
        prefix_hashes: &[u128],
        dsts: &[(*mut u8, usize)],
        replicas: u8,
    ) -> Result<Vec<Option<usize>>> {
        if prefix_hashes.len() != dsts.len() {
            return Err(ZulufsError::InvalidArgument(
                "chunk_kv_batch_get_into_raw prefix_hashes and dsts length mismatch".into(),
            ));
        }
        if prefix_hashes.is_empty() {
            return Ok(Vec::new());
        }
        let slab_size = self.slab_size() as usize;
        let mut results = vec![None; prefix_hashes.len()];
        let rep = u16::from(replicas.clamp(1, 3));

        // Chunk batches so packed response (`sum(5 + dst_len)`) always fits inside `slab_size`.
        let mut idx = 0usize;
        while idx < prefix_hashes.len() {
            let mut batch_end = idx;
            let mut max_item_len = 0usize;
            while batch_end < prefix_hashes.len() {
                let item_len = dsts[batch_end].1;
                let next_max = max_item_len.max(item_len);
                let next_count = batch_end - idx + 1;
                // Bridge fetches each item with `max_item_len`, so bound worst-case packed response
                // `4 + next_count * (5 + next_max) <= slab_size` (`R1 P2-2`).
                let worst_resp = 4usize
                    .saturating_add(next_count.saturating_mul(5usize.saturating_add(next_max)));
                let req_len = 4usize.saturating_add(next_count.saturating_mul(16));
                if (next_count > MAX_USRBIO_CHUNK_KV_BATCH_ITEMS
                    || worst_resp > slab_size
                    || req_len > slab_size)
                    && batch_end > idx
                {
                    break;
                }
                if worst_resp > slab_size || req_len > slab_size {
                    // Single item too large for batch framing -> dispatch direct `chunk_kv_get_into_raw`.
                    break;
                }
                max_item_len = next_max;
                batch_end += 1;
            }
            if batch_end == idx {
                let (ptr, len) = dsts[idx];
                // SAFETY: caller guarantees `(ptr, len)` is writable.
                results[idx] = match unsafe {
                    self.chunk_kv_get_into_raw(
                        model_layout_salt,
                        prefix_hashes[idx],
                        ptr,
                        len,
                        replicas,
                    )
                } {
                    Ok(val) => val,
                    // Oversized item exceeding `dst_len` / `slab_size`: skip cleanly instead of
                    // aborting the entire batch (`R2 P2-1`).
                    Err(ZulufsError::InvalidArgument(_)) => None,
                    Err(e) => return Err(e),
                };
                idx += 1;
                continue;
            }

            let count = batch_end - idx;
            let mut req_buf = Vec::with_capacity(4 + count * 16);
            req_buf.extend_from_slice(&(count as u32).to_le_bytes());
            for &ph in &prefix_hashes[idx..batch_end] {
                req_buf.extend_from_slice(&((ph >> 64) as u64).to_le_bytes());
                req_buf.extend_from_slice(&(ph as u64).to_le_bytes());
            }

            let batch_dsts = &dsts[idx..batch_end];
            let batch_res = self.execute_op(
                UsrbioOp::ChunkKvBatchGet,
                rep,
                model_layout_salt,
                0,
                max_item_len as u64,
                count as u64,
                0,
                Some(&req_buf),
                |shm, cqe| {
                    let total = cqe.bytes_transferred as usize;
                    let mut raw = vec![0u8; total];
                    if total > 0 {
                        shm.read_slab_bytes_volatile(cqe.slab_index, 0, &mut raw)?;
                    }
                    if raw.len() < 4 {
                        return Err(ZulufsError::Codec("short ChunkKvBatchGet resp".into()));
                    }
                    let resp_count = u32::from_le_bytes(raw[0..4].try_into().expect("4")) as usize;
                    if resp_count != count {
                        return Err(ZulufsError::Codec(format!(
                            "ChunkKvBatchGet count {resp_count} != {count}"
                        )));
                    }
                    let mut pos = 4usize;
                    let mut out = Vec::with_capacity(count);
                    for &(dst_ptr, dst_len) in batch_dsts {
                        if pos + 5 > raw.len() {
                            return Err(ZulufsError::Codec(
                                "truncated ChunkKvBatchGet item header".into(),
                            ));
                        }
                        let hit = raw[pos] != 0;
                        let item_len =
                            u32::from_le_bytes(raw[pos + 1..pos + 5].try_into().expect("4"))
                                as usize;
                        pos += 5;
                        if !hit {
                            out.push(None);
                            continue;
                        }
                        if pos + item_len > raw.len() {
                            return Err(ZulufsError::Codec(
                                "truncated ChunkKvBatchGet item payload".into(),
                            ));
                        }
                        if item_len > dst_len {
                            // Heterogeneous batch: item fit `max_item_len` but exceeds this slot's
                            // `dst_len`; skip cleanly without aborting remaining items (`R2 P2-1`).
                            pos += item_len;
                            out.push(None);
                            continue;
                        }
                        if item_len > 0 {
                            // SAFETY: caller guarantees `dst_ptr` is writable for `dst_len >= item_len`
                            // bytes; volatile byte copy avoids creating `&mut [u8]` over GIL-released buffers.
                            unsafe {
                                for (k, &byte) in raw[pos..pos + item_len].iter().enumerate() {
                                    std::ptr::write_volatile(dst_ptr.add(k), byte);
                                }
                            }
                        }
                        pos += item_len;
                        out.push(Some(item_len));
                    }
                    Ok(out)
                },
            )?;
            for (k, val) in batch_res.into_iter().enumerate() {
                results[idx + k] = val;
            }
            idx = batch_end;
        }
        Ok(results)
    }

    /// Deletes a `256-bit` `Chunk KV` block (`0` Write slabs consumed!).
    pub fn chunk_kv_delete(
        &self,
        model_layout_salt: u64,
        prefix_hash_128: u128,
        replicas: u8,
    ) -> Result<bool> {
        let hi = (prefix_hash_128 >> 64) as u64;
        let lo = prefix_hash_128 as u64;
        let rep = u16::from(replicas.clamp(1, 3));
        self.execute_op(
            UsrbioOp::ChunkKvDelete,
            rep,
            model_layout_salt,
            0,
            0,
            hi,
            lo,
            None,
            |_shm, cqe| Ok(cqe.result_u64 != 0),
        )
    }
}

impl Drop for UsrbioClient {
    fn drop(&mut self) {
        // Lock-free `Drop` via `get_mut()` + `outer_owner_pid`: a forked child NEVER writes SHM
        // or calls `shutdown(SHUT_RDWR)` on the parent's session (`P1-8`, `R5 P2-2`).
        let cur_pid = std::process::id();
        let owner = self.outer_owner_pid.load(Ordering::Acquire);
        if let Some(sess) = self.state.get_mut().session.take()
            && owner == cur_pid
        {
            sess.close_gracefully_if_owner();
        }
    }
}
