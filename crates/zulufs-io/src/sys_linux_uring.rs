//! Linux `io_uring` `FixedBuffers` asynchronous I/O backend.
//!
//! Registers each `64 MiB` `SuperRegion` of an [`AlignedBufferPool`] as a single `libc::iovec`
//! (`buf_index == super_region_id`) via `submitter().register_buffers(&iovecs)` and submits
//! `opcode::ReadFixed` / `opcode::WriteFixed` using the buffer's sub-offset pointer inside that
//! registered Super-Region.

use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::os::unix::io::{AsRawFd, RawFd};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::{JoinHandle, ThreadId};
use std::time::Duration;

use io_uring::{IoUring, opcode, types};
use parking_lot::{Condvar, Mutex};
use tokio::io::Interest;
use tokio::io::unix::AsyncFd;
use tokio::sync::{Notify, mpsc, oneshot};
use zulufs_common::{Result, ZulufsError};

use crate::buffer_pool::{AlignedBufferPool, FixedBufMut, FixedBufSlice};
use crate::core_affinity::pin_current_thread;
use crate::driver::{
    IoCompletion, ReadFixedFuture, SyncDataFuture, UringSetupStage, WriteFixedFuture,
    diagnose_uring_error,
};
use crate::poller::{AdaptiveHybridPoller, DEFAULT_SPIN_BUDGET, PollerConfig, PollerWaker};

/// Reserved `user_data` value for the reactor `eventfd` wakeup `PollAdd` SQE.
const USER_DATA_WAKE: u64 = 0;

/// RAII wrapper around a Linux non-blocking `eventfd` used to wake `ring.submit_and_wait(1)`
/// immediately whenever new ops are enqueued or shutdown is requested while I/O is in flight.
struct EventFd {
    fd: RawFd,
}

impl EventFd {
    fn new() -> Result<Self> {
        // SAFETY: `eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)` creates a fresh kernel eventfd.
        let fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if fd < 0 {
            return Err(ZulufsError::Io(std::io::Error::last_os_error()));
        }
        Ok(Self { fd })
    }

    #[inline]
    fn as_raw_fd(&self) -> RawFd {
        self.fd
    }

    fn signal(&self) {
        let val: u64 = 1;
        // SAFETY: Writing an 8-byte `u64` counter increment to a live non-blocking `eventfd`
        // is safe; `EAGAIN` simply means the counter is already non-zero.
        let _ = unsafe {
            libc::write(
                self.fd,
                (&val as *const u64).cast::<libc::c_void>(),
                std::mem::size_of::<u64>(),
            )
        };
    }

    fn drain(&self) {
        let mut val: u64 = 0;
        // SAFETY: Reading an 8-byte `u64` from a live non-blocking `eventfd` resets it.
        let _ = unsafe {
            libc::read(
                self.fd,
                (&mut val as *mut u64).cast::<libc::c_void>(),
                std::mem::size_of::<u64>(),
            )
        };
    }
}

impl Drop for EventFd {
    fn drop(&mut self) {
        // SAFETY: `self.fd` is uniquely owned by `EventFd` and closed once on `Drop`.
        unsafe {
            let _ = libc::close(self.fd);
        }
    }
}

/// Configuration for [`UringIoDriver`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UringDriverConfig {
    /// `io_uring` submission queue depth (power of two, `>= 8`).
    pub ring_entries: u32,
    /// Maximum number of queued host-side ops before backpressuring producers.
    pub queue_capacity: usize,
    /// Optional CPU core ID to pin the `io_uring` reactor thread to.
    pub core_id: Option<usize>,
    /// Spin budget for the reactor's [`AdaptiveHybridPoller`].
    pub spin_budget: Duration,
}

impl Default for UringDriverConfig {
    fn default() -> Self {
        Self {
            ring_entries: 256,
            queue_capacity: 1024,
            core_id: None,
            spin_budget: DEFAULT_SPIN_BUDGET,
        }
    }
}

enum InflightOp {
    Read {
        file: Arc<File>,
        file_offset: u64,
        buf: FixedBufMut,
        total_len: usize,
        done: usize,
        buf_index: u16,
        completion: Arc<IoCompletion<(FixedBufMut, Result<usize>)>>,
    },
    Write {
        file: Arc<File>,
        file_offset: u64,
        buf: FixedBufSlice,
        total_len: usize,
        done: usize,
        buf_index: u16,
        completion: Arc<IoCompletion<Result<()>>>,
    },
    SyncData {
        file: Arc<File>,
        completion: Arc<IoCompletion<Result<()>>>,
    },
}

struct SubmitQueue {
    ops: VecDeque<InflightOp>,
    shutdown: bool,
    fatal_error: Option<String>,
}

/// Queue and wake state shared with the reactor thread (never holds `JoinHandle` or
/// `AlignedBufferPool`, eliminating `Arc` reference cycles).
struct UringShared {
    queue: Mutex<SubmitQueue>,
    not_full: Condvar,
    capacity: usize,
    waker: PollerWaker,
    event_fd: EventFd,
}

impl UringShared {
    fn wake_reactor(&self) {
        self.event_fd.signal();
        self.waker.wake();
    }

    fn enqueue(&self, op: InflightOp) {
        let mut q = self.queue.lock();
        loop {
            if let Some(ref reason) = q.fatal_error {
                let err_msg = reason.clone();
                drop(q);
                complete_with_error(op, ZulufsError::Io(std::io::Error::other(err_msg)));
                return;
            }
            if q.ops.len() < self.capacity {
                break;
            }
            self.not_full.wait(&mut q);
        }
        q.ops.push_back(op);
        drop(q);
        self.wake_reactor();
    }
}

/// Outer lifecycle handle owned exclusively by [`UringIoDriver`] clones.
///
/// Field drop order + explicit `Drop` guarantees the reactor thread drains all in-flight CQEs,
/// calls `unregister_buffers()`, and drops `IoUring` BEFORE `pool` (`AlignedBufferPool`) drops.
struct UringDriverHandle {
    shared: Arc<UringShared>,
    reactor: Option<JoinHandle<()>>,
    pool: AlignedBufferPool,
    bound_partition: Option<u16>,
    registered_bytes: usize,
    registered_iovec_count: usize,
}

impl Drop for UringDriverHandle {
    fn drop(&mut self) {
        {
            let mut q = self.shared.queue.lock();
            q.shutdown = true;
            self.shared.not_full.notify_all();
        }
        self.shared.wake_reactor();
        // Join the reactor thread BEFORE `self.pool` is dropped so the `IoUring` instance
        // drains all in-flight CQEs, unregisters buffers, and closes while `SuperRegion`
        // mappings remain live.
        if let Some(handle) = self.reactor.take() {
            let _ = handle.join();
        }
    }
}

fn resolve_fixed_buf_index(
    pool: &AlignedBufferPool,
    bound_partition: Option<u16>,
    buf_pool_id: u64,
    buf_super_region_id: u16,
    buf_partition_id: u16,
    buf_partition_buf_index: u16,
    kind: &str,
) -> Result<u16> {
    if buf_pool_id != pool.pool_id() {
        return Err(ZulufsError::InvalidArgument(format!(
            "{kind} does not belong to the AlignedBufferPool registered on this io_uring driver"
        )));
    }
    if let Some(expected_p) = bound_partition {
        if buf_partition_id != expected_p {
            return Err(ZulufsError::InvalidArgument(format!(
                "{kind} belongs to buffer partition {buf_partition_id}, but this io_uring ring is \
                 registered exclusively for partition {expected_p}"
            )));
        }
        Ok(buf_partition_buf_index)
    } else {
        Ok(buf_super_region_id)
    }
}

/// Linux `io_uring` driver backed by pre-registered `64 MiB` Super-Region `FixedBuffers`.
#[derive(Clone)]
pub struct UringIoDriver {
    handle: Arc<UringDriverHandle>,
}

impl UringIoDriver {
    /// Creates a new `io_uring` driver and registers `pool.registered_iovecs()` via
    /// `submitter().register_buffers(&iovecs)` (`1 iovec` per owned Super-Region).
    ///
    /// When `pool` is obtained from [`AlignedBufferPool::partition_handle`], only that worker
    /// partition's disjoint Super-Regions are registered, keeping aggregate `RLIMIT_MEMLOCK` at
    /// `1x` across all workers.
    pub fn new(pool: &AlignedBufferPool, config: UringDriverConfig) -> Result<Self> {
        if config.ring_entries < 8 || !config.ring_entries.is_power_of_two() {
            return Err(ZulufsError::InvalidArgument(format!(
                "ring_entries ({}) must be a power of two >= 8",
                config.ring_entries
            )));
        }
        if config.queue_capacity == 0 {
            return Err(ZulufsError::InvalidArgument(
                "UringDriverConfig::queue_capacity must be >= 1".into(),
            ));
        }

        let ring = IoUring::new(config.ring_entries)?;
        let iovecs = pool.registered_iovecs();
        let registered_bytes = pool.registered_bytes();
        let registered_iovec_count = iovecs.len();
        let bound_partition = pool.bound_partition().map(|p| p as u16);
        // SAFETY: `iovecs` point to `SuperRegion` anonymous `mmap` allocations owned by `pool`.
        // `UringDriverHandle` retains a cloned `AlignedBufferPool` and joins the reactor thread
        // (which drains CQEs, calls `unregister_buffers()`, and drops `ring`) in `Drop` BEFORE
        // dropping `pool`, guaranteeing all registered addresses remain valid for the ring's life.
        unsafe {
            ring.submitter().register_buffers(&iovecs)?;
        }

        let poller = AdaptiveHybridPoller::new(PollerConfig {
            spin_budget: config.spin_budget,
            max_sleep_duration: Some(Duration::from_millis(50)),
            ..PollerConfig::default()
        });
        let waker = poller.waker();

        let event_fd = EventFd::new()?;
        let shared = Arc::new(UringShared {
            queue: Mutex::new(SubmitQueue {
                ops: VecDeque::with_capacity(config.queue_capacity.min(1024)),
                shutdown: false,
                fatal_error: None,
            }),
            not_full: Condvar::new(),
            capacity: config.queue_capacity,
            waker,
            event_fd,
        });

        let reactor_shared = Arc::clone(&shared);
        let core_id = config.core_id;
        let reactor_handle = std::thread::Builder::new()
            .name("zulufs-uring".into())
            .spawn(move || uring_reactor_loop(ring, poller, reactor_shared, core_id))
            .map_err(ZulufsError::Io)?;

        Ok(Self {
            handle: Arc::new(UringDriverHandle {
                shared,
                reactor: Some(reactor_handle),
                pool: pool.clone(),
                bound_partition,
                registered_bytes,
                registered_iovec_count,
            }),
        })
    }

    /// Returns the [`AlignedBufferPool`] registered with this `io_uring` instance.
    #[inline]
    pub fn pool(&self) -> &AlignedBufferPool {
        &self.handle.pool
    }

    /// Total bytes pinned via `IORING_REGISTER_BUFFERS` on this ring.
    #[inline]
    pub fn registered_bytes(&self) -> usize {
        self.handle.registered_bytes
    }

    /// Number of `SuperRegion` `iovec` entries registered on this ring.
    #[inline]
    pub fn registered_iovec_count(&self) -> usize {
        self.handle.registered_iovec_count
    }

    pub(crate) fn submit_read(
        &self,
        file: Arc<File>,
        file_offset: u64,
        buf: FixedBufMut,
        len: usize,
    ) -> ReadFixedFuture {
        let buf_index = match resolve_fixed_buf_index(
            &self.handle.pool,
            self.handle.bound_partition,
            buf.pool_id(),
            buf.super_region_id(),
            buf.partition_id(),
            buf.partition_buf_index(),
            "FixedBufMut",
        ) {
            Ok(idx) => idx,
            Err(err) => return ReadFixedFuture::ready(buf, Err(err)),
        };
        let completion = IoCompletion::new();
        self.handle.shared.enqueue(InflightOp::Read {
            file,
            file_offset,
            buf,
            total_len: len,
            done: 0,
            buf_index,
            completion: Arc::clone(&completion),
        });
        ReadFixedFuture::pending(completion)
    }

    pub(crate) fn submit_write(
        &self,
        file: Arc<File>,
        file_offset: u64,
        buf: FixedBufSlice,
        len: usize,
    ) -> WriteFixedFuture {
        let buf_index = match resolve_fixed_buf_index(
            &self.handle.pool,
            self.handle.bound_partition,
            buf.pool_id(),
            buf.super_region_id(),
            buf.partition_id(),
            buf.partition_buf_index(),
            "FixedBufSlice",
        ) {
            Ok(idx) => idx,
            Err(err) => return WriteFixedFuture::ready(Err(err)),
        };
        let completion = IoCompletion::new();
        self.handle.shared.enqueue(InflightOp::Write {
            file,
            file_offset,
            buf,
            total_len: len,
            done: 0,
            buf_index,
            completion: Arc::clone(&completion),
        });
        WriteFixedFuture::pending(completion)
    }

    pub(crate) fn submit_sync(&self, file: Arc<File>) -> SyncDataFuture {
        let completion = IoCompletion::new();
        self.handle.shared.enqueue(InflightOp::SyncData {
            file,
            completion: Arc::clone(&completion),
        });
        SyncDataFuture::pending(completion)
    }
}

fn build_sqe(op_id: u64, op: &mut InflightOp) -> io_uring::squeue::Entry {
    match op {
        InflightOp::Read {
            file,
            file_offset,
            buf,
            total_len,
            done,
            buf_index,
            ..
        } => {
            let remaining = (*total_len - *done).min(u32::MAX as usize) as u32;
            // SAFETY: `done < total_len <= buf.capacity()`, so `buf.as_mut_ptr().add(*done)` stays
            // strictly inside the owned `FixedBufMut` slice within registered `buf_index`.
            let sub_ptr = unsafe { buf.as_mut_ptr().add(*done) };
            opcode::ReadFixed::new(types::Fd(file.as_raw_fd()), sub_ptr, remaining, *buf_index)
                .offset(file_offset.saturating_add(*done as u64))
                .build()
                .user_data(op_id)
        }
        InflightOp::Write {
            file,
            file_offset,
            buf,
            total_len,
            done,
            buf_index,
            ..
        } => {
            let remaining = (*total_len - *done).min(u32::MAX as usize) as u32;
            // SAFETY: `done < total_len <= buf.len()`, so `buf.as_ptr().add(*done)` stays strictly
            // inside the DMA-pinned registered `SuperRegion` slice for `buf_index`.
            let sub_ptr = unsafe { buf.as_ptr().add(*done) };
            opcode::WriteFixed::new(types::Fd(file.as_raw_fd()), sub_ptr, remaining, *buf_index)
                .offset(file_offset.saturating_add(*done as u64))
                .build()
                .user_data(op_id)
        }
        InflightOp::SyncData { file, .. } => opcode::Fsync::new(types::Fd(file.as_raw_fd()))
            .flags(types::FsyncFlags::DATASYNC)
            .build()
            .user_data(op_id),
    }
}

fn push_sqe(ring: &mut IoUring, sqe: &io_uring::squeue::Entry) -> Result<()> {
    if ring.submission().is_full() {
        ring.submit()?;
    }
    // SAFETY: All file descriptors (`Arc<File>`), `FixedBufSlice` DMA pins, and `ReadFixedFuture`
    // buffer pointers referenced by `sqe` are retained in `inflight` until the matching CQE
    // completes; `buf_index` refers to a registered `SuperRegion` kept alive by
    // `UringDriverHandle` until after this reactor thread exits.
    unsafe {
        ring.submission().push(sqe).map_err(|_| {
            ZulufsError::Io(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "io_uring submission queue full",
            ))
        })?;
    }
    Ok(())
}

fn arm_wake_poll(ring: &mut IoUring, event_fd: &EventFd, wake_armed: &mut bool) {
    if *wake_armed {
        return;
    }
    let sqe = opcode::PollAdd::new(types::Fd(event_fd.as_raw_fd()), libc::POLLIN as u32)
        .build()
        .user_data(USER_DATA_WAKE);
    if push_sqe(ring, &sqe).is_ok() {
        *wake_armed = true;
    }
}

fn fail_all_inflight(inflight: &mut HashMap<u64, InflightOp>, reason: &str) {
    for (_, op) in inflight.drain() {
        complete_with_error(
            op,
            ZulufsError::Io(std::io::Error::other(reason.to_owned())),
        );
    }
}

fn uring_reactor_loop(
    mut ring: IoUring,
    mut poller: AdaptiveHybridPoller,
    shared: Arc<UringShared>,
    core_id: Option<usize>,
) {
    if let Some(core) = core_id {
        let _ = pin_current_thread(core);
    }

    let mut inflight: HashMap<u64, InflightOp> = HashMap::new();
    let mut next_op_id: u64 = 1;
    let mut wake_armed = false;
    let mut fatal_reason: Option<String> = None;

    loop {
        let (batch, shutdown) = {
            let mut q = shared.queue.lock();
            let mut drained = Vec::new();
            while let Some(op) = q.ops.pop_front() {
                drained.push(op);
            }
            if !drained.is_empty() {
                shared.not_full.notify_all();
            }
            (drained, q.shutdown)
        };

        let mut submitted_any = false;
        for inflight_op in batch {
            let op_id = next_op_id;
            next_op_id = next_op_id.wrapping_add(1).max(1);
            submitted_any |= submit_or_fail(&mut ring, &mut inflight, op_id, inflight_op);
        }

        if !inflight.is_empty() && !wake_armed {
            arm_wake_poll(&mut ring, &shared.event_fd, &mut wake_armed);
            submitted_any = true;
        }

        if submitted_any && let Err(err) = ring.submit() {
            tracing::error!(error = %err, "io_uring submit failed");
        }

        let reaped = reap_completions(&mut ring, &mut inflight, &shared.event_fd, &mut wake_armed);

        if shutdown && inflight.is_empty() {
            break;
        }

        if !inflight.is_empty() {
            if reaped == 0 {
                // Wait for either a real kernel I/O CQE OR the `eventfd` wakeup PollAdd CQE so
                // newly enqueued ops are submitted immediately without stalling pipelining.
                match ring.submit_and_wait(1) {
                    Ok(_) => {}
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(err) => {
                        let msg = format!("io_uring submit_and_wait failed: {err}");
                        tracing::error!(error = %err, "io_uring submit_and_wait failed");
                        fatal_reason = Some(msg);
                        break;
                    }
                }
            }
        } else {
            // No in-flight kernel I/O: use AdaptiveHybridPoller to spin briefly then sleep.
            let _ = poller.poll_once(|| {
                let q = shared.queue.lock();
                usize::from(!q.ops.is_empty() || q.shutdown)
            });
        }
    }

    // Drain any residual in-flight CQEs on normal shutdown.
    if fatal_reason.is_none() {
        while !inflight.is_empty() {
            match ring.submit_and_wait(1) {
                Ok(_) => {}
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(err) => {
                    let msg = format!("io_uring shutdown drain failed: {err}");
                    tracing::error!(error = %err, "io_uring shutdown drain failed");
                    fatal_reason = Some(msg);
                    break;
                }
            }
            let _ = reap_completions(&mut ring, &mut inflight, &shared.event_fd, &mut wake_armed);
        }
    }

    // CRITICAL SAFETY INVARIANT: Always unregister fixed buffers and drop `IoUring` BEFORE
    // returning/failing remaining `inflight` buffers to callers / `AlignedBufferPool`, so kernel
    // DMA can never write into a reused buffer slot.
    let _ = ring.submitter().unregister_buffers();
    drop(ring);

    if let Some(reason) = fatal_reason {
        let queued: Vec<InflightOp> = {
            let mut q = shared.queue.lock();
            q.fatal_error = Some(reason.clone());
            shared.not_full.notify_all();
            q.ops.drain(..).collect()
        };
        fail_all_inflight(&mut inflight, &reason);
        for op in queued {
            complete_with_error(op, ZulufsError::Io(std::io::Error::other(reason.clone())));
        }
    }
}

fn reap_completions(
    ring: &mut IoUring,
    inflight: &mut HashMap<u64, InflightOp>,
    event_fd: &EventFd,
    wake_armed: &mut bool,
) -> usize {
    let mut ready = Vec::new();
    {
        let mut cq = ring.completion();
        for cqe in &mut cq {
            ready.push((cqe.user_data(), cqe.result()));
        }
    }

    let count = ready.len();
    let mut need_submit = false;

    for (op_id, result) in ready {
        if op_id == USER_DATA_WAKE {
            *wake_armed = false;
            event_fd.drain();
            continue;
        }
        let Some(mut op) = inflight.remove(&op_id) else {
            continue;
        };

        if result < 0 {
            let os_err = std::io::Error::from_raw_os_error(-result);
            if os_err.kind() == std::io::ErrorKind::Interrupted {
                let sqe = build_sqe(op_id, &mut op);
                if push_sqe(ring, &sqe).is_ok() {
                    inflight.insert(op_id, op);
                    need_submit = true;
                    continue;
                }
            }
            complete_with_error(op, ZulufsError::Io(os_err));
            continue;
        }

        match op {
            InflightOp::Read {
                file,
                file_offset,
                buf,
                total_len,
                mut done,
                buf_index,
                completion,
            } => {
                let n = result as usize;
                done += n;
                if n == 0 || done >= total_len {
                    completion.complete((buf, Ok(done)));
                } else {
                    need_submit |= submit_or_fail(
                        ring,
                        inflight,
                        op_id,
                        InflightOp::Read {
                            file,
                            file_offset,
                            buf,
                            total_len,
                            done,
                            buf_index,
                            completion,
                        },
                    );
                }
            }
            InflightOp::Write {
                file,
                file_offset,
                buf,
                total_len,
                mut done,
                buf_index,
                completion,
            } => {
                let n = result as usize;
                if n == 0 {
                    // Drop `buf` (releasing DMA pin) BEFORE waking the caller.
                    drop(buf);
                    completion.complete(Err(ZulufsError::Io(std::io::Error::new(
                        std::io::ErrorKind::WriteZero,
                        "io_uring WriteFixed returned 0 bytes",
                    ))));
                } else {
                    done += n;
                    if done >= total_len {
                        // Drop `buf` (releasing DMA pin) BEFORE waking the caller.
                        drop(buf);
                        completion.complete(Ok(()));
                    } else {
                        need_submit |= submit_or_fail(
                            ring,
                            inflight,
                            op_id,
                            InflightOp::Write {
                                file,
                                file_offset,
                                buf,
                                total_len,
                                done,
                                buf_index,
                                completion,
                            },
                        );
                    }
                }
            }
            InflightOp::SyncData { completion, .. } => {
                completion.complete(Ok(()));
            }
        }
    }

    if need_submit {
        let _ = ring.submit();
    }
    count
}

fn submit_or_fail(
    ring: &mut IoUring,
    inflight: &mut HashMap<u64, InflightOp>,
    op_id: u64,
    mut op: InflightOp,
) -> bool {
    let sqe = build_sqe(op_id, &mut op);
    match push_sqe(ring, &sqe) {
        Ok(()) => {
            inflight.insert(op_id, op);
            true
        }
        Err(err) => {
            complete_with_error(op, err);
            false
        }
    }
}

fn complete_with_error(op: InflightOp, err: ZulufsError) {
    match op {
        InflightOp::Read {
            buf, completion, ..
        } => completion.complete((buf, Err(err))),
        InflightOp::Write {
            buf, completion, ..
        } => {
            drop(buf);
            completion.complete(Err(err));
        }
        InflightOp::SyncData { completion, .. } => completion.complete(Err(err)),
    }
}

// ============================================================================
// Per-worker thread-local `io_uring` `FixedBuffers` reactor (zero SubmitQueue mutex)
// ============================================================================

static NEXT_LOCAL_RING_ID: AtomicU64 = AtomicU64::new(1);

thread_local! {
    /// Active thread-local `io_uring` reactors owned by the calling pinned slice worker thread.
    static LOCAL_URINGS: RefCell<Vec<(u64, Rc<RefCell<LocalUringState>>)>> =
        const { RefCell::new(Vec::new()) };
}

fn register_local_uring(ring_id: u64, state: Rc<RefCell<LocalUringState>>) {
    LOCAL_URINGS.with(|cell| {
        cell.borrow_mut().push((ring_id, state));
    });
}

fn unregister_local_uring(ring_id: u64) {
    LOCAL_URINGS.with(|cell| {
        cell.borrow_mut().retain(|(id, _)| *id != ring_id);
    });
}

fn lookup_local_uring(ring_id: u64) -> Option<Rc<RefCell<LocalUringState>>> {
    LOCAL_URINGS.with(|cell| {
        cell.borrow()
            .iter()
            .find(|(id, _)| *id == ring_id)
            .map(|(_, st)| Rc::clone(st))
    })
}

/// Non-owning fd wrapper for `tokio::io::unix::AsyncFd` over an `IoUring` ring fd.
///
/// `LocalUringReactor` strictly drops `AsyncFd<RingFd>` BEFORE closing `IoUring`.
struct RingFd(RawFd);

impl AsRawFd for RingFd {
    #[inline]
    fn as_raw_fd(&self) -> RawFd {
        self.0
    }
}

/// Deferred completion delivered AFTER dropping the `RefCell<LocalUringState>` borrow so
/// waking a local future can never trigger re-entrant `BorrowMutError`.
enum ReadyCompletion {
    Read(
        Arc<IoCompletion<(FixedBufMut, Result<usize>)>>,
        FixedBufMut,
        Result<usize>,
    ),
    WriteOrSync(Arc<IoCompletion<Result<()>>>, Result<()>),
}

impl ReadyCompletion {
    fn from_error(op: InflightOp, err: ZulufsError) -> Self {
        match op {
            InflightOp::Read {
                buf, completion, ..
            } => Self::Read(completion, buf, Err(err)),
            InflightOp::Write {
                buf, completion, ..
            } => {
                // Release DMA pin BEFORE delivering error to caller.
                drop(buf);
                Self::WriteOrSync(completion, Err(err))
            }
            InflightOp::SyncData { completion, .. } => Self::WriteOrSync(completion, Err(err)),
        }
    }

    fn deliver(self) {
        match self {
            Self::Read(completion, buf, res) => completion.complete((buf, res)),
            Self::WriteOrSync(completion, res) => completion.complete(res),
        }
    }
}

struct LocalUringState {
    ring: Option<IoUring>,
    inflight: HashMap<u64, InflightOp>,
    pending_ops: VecDeque<InflightOp>,
    next_op_id: u64,
    fatal_error: Option<String>,
    fatal_notify: Rc<Notify>,
}

impl LocalUringState {
    fn new(ring: IoUring) -> Self {
        Self {
            ring: Some(ring),
            inflight: HashMap::new(),
            pending_ops: VecDeque::new(),
            next_op_id: 1,
            fatal_error: None,
            fatal_notify: Rc::new(Notify::new()),
        }
    }

    fn alloc_op_id(&mut self) -> u64 {
        let id = self.next_op_id;
        self.next_op_id = self.next_op_id.wrapping_add(1).max(1);
        id
    }

    #[inline]
    fn unsubmitted_sqe_len(&mut self) -> usize {
        self.ring.as_mut().map_or(0, |r| r.submission().len())
    }

    #[inline]
    fn has_unsubmitted_sqes(&mut self) -> bool {
        self.unsubmitted_sqe_len() > 0
    }

    fn record_fatal_error(&mut self, msg: String, ready_out: &mut Vec<ReadyCompletion>) {
        tracing::error!(error = %msg, "local io_uring fatal error");
        if self.fatal_error.is_none() {
            self.fatal_error = Some(msg.clone());
        }
        while let Some(op) = self.pending_ops.pop_front() {
            ready_out.push(ReadyCompletion::from_error(
                op,
                ZulufsError::Io(std::io::Error::other(msg.clone())),
            ));
        }
        self.fatal_notify.notify_one();
    }

    fn push_pending_to_sq(&mut self, ready_out: &mut Vec<ReadyCompletion>) -> (bool, usize) {
        let mut submitted_any = false;
        let mut reaped_total = 0usize;
        while let Some(mut op) = self.pending_ops.pop_front() {
            if let Some(ref reason) = self.fatal_error {
                ready_out.push(ReadyCompletion::from_error(
                    op,
                    ZulufsError::Io(std::io::Error::other(reason.clone())),
                ));
                continue;
            }
            if self.ring.is_none() {
                ready_out.push(ReadyCompletion::from_error(
                    op,
                    ZulufsError::Io(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        "local io_uring reactor closed",
                    )),
                ));
                continue;
            }
            let sq_full = self.ring.as_mut().is_some_and(|r| r.submission().is_full());
            if sq_full {
                reaped_total += self.submit_ring(ready_out);
                if let Some(ref reason) = self.fatal_error {
                    ready_out.push(ReadyCompletion::from_error(
                        op,
                        ZulufsError::Io(std::io::Error::other(reason.clone())),
                    ));
                    break;
                }
                if self.ring.as_mut().is_none_or(|r| r.submission().is_full()) {
                    self.pending_ops.push_front(op);
                    break;
                }
            }
            let op_id = self.alloc_op_id();
            let sqe = build_sqe(op_id, &mut op);
            // SAFETY: `op` (owning `Arc<File>`, `FixedBufMut`, or DMA-pinned `FixedBufSlice`)
            // stays inside `self.inflight` until its matching CQE completes, and `LocalUringReactor`
            // unregisters fixed buffers and closes `IoUring` BEFORE dropping `_pool`.
            let pushed = unsafe {
                self.ring
                    .as_mut()
                    .expect("ring checked live above")
                    .submission()
                    .push(&sqe)
            };
            match pushed {
                Ok(()) => {
                    self.inflight.insert(op_id, op);
                    submitted_any = true;
                }
                Err(_) => {
                    self.pending_ops.push_front(op);
                    break;
                }
            }
        }
        (submitted_any, reaped_total)
    }

    fn submit_ring(&mut self, ready_out: &mut Vec<ReadyCompletion>) -> usize {
        if self.fatal_error.is_some() {
            return 0;
        }
        let mut total_reaped = 0usize;
        let mut last_err: Option<std::io::Error> = None;
        for attempt in 0..8 {
            let submit_res = match self.ring.as_mut() {
                Some(ring) => ring.submit(),
                None => return total_reaped,
            };
            match submit_res {
                Ok(_) => {
                    if !self.has_unsubmitted_sqes() {
                        return total_reaped;
                    }
                    // Partial batch submit left remaining SQEs; drain CQEs to relieve kernel
                    // backpressure and retry submitting the remainder.
                    total_reaped += self.reap_cqes_only(ready_out);
                }
                Err(err) if err.raw_os_error() == Some(libc::EINTR) => {
                    if attempt == 7 {
                        self.record_fatal_error(
                            format!("local io_uring submit repeatedly interrupted: {err}"),
                            ready_out,
                        );
                        return total_reaped;
                    }
                    last_err = Some(err);
                }
                Err(err) if matches!(err.raw_os_error(), Some(libc::EBUSY | libc::EAGAIN)) => {
                    // Drain CQEs without recursing into `submit_ring` to relieve CQ pressure.
                    let reaped = self.reap_cqes_only(ready_out);
                    total_reaped += reaped;
                    last_err = Some(err);
                    if reaped == 0 && attempt >= 1 {
                        break;
                    }
                }
                Err(err) => {
                    self.record_fatal_error(
                        format!("local io_uring submit failed: {err}"),
                        ready_out,
                    );
                    return total_reaped;
                }
            }
        }
        // If unsubmitted SQEs remain after all retry attempts and no already-submitted kernel ops
        // exist to wake `AsyncFd`, fail fast so callers and worker shutdown cannot deadlock.
        if self.has_unsubmitted_sqes() && self.inflight.len() <= self.unsubmitted_sqe_len() {
            let detail = match last_err {
                Some(err) => format!("local io_uring submit stalled with {err}"),
                None => {
                    "local io_uring submit left unsubmitted SQEs with no in-flight ops".to_owned()
                }
            };
            self.record_fatal_error(detail, ready_out);
        }
        total_reaped
    }

    fn enqueue_and_submit(&mut self, op: InflightOp, ready_out: &mut Vec<ReadyCompletion>) {
        if let Some(ref reason) = self.fatal_error {
            ready_out.push(ReadyCompletion::from_error(
                op,
                ZulufsError::Io(std::io::Error::other(reason.clone())),
            ));
            return;
        }
        if self.ring.is_none() {
            ready_out.push(ReadyCompletion::from_error(
                op,
                ZulufsError::Io(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "local io_uring reactor closed",
                )),
            ));
            return;
        }
        self.pending_ops.push_back(op);
        let (pushed, _) = self.push_pending_to_sq(ready_out);
        if pushed || self.has_unsubmitted_sqes() {
            let _ = self.submit_ring(ready_out);
        }
        let _ = self.reap_completions(ready_out);
    }

    /// Reaps ready CQEs from the completion ring without triggering recursive `submit_ring` calls.
    fn reap_cqes_only(&mut self, ready_out: &mut Vec<ReadyCompletion>) -> usize {
        let mut cqes = Vec::new();
        if let Some(ring) = self.ring.as_mut() {
            let mut cq = ring.completion();
            for cqe in &mut cq {
                cqes.push((cqe.user_data(), cqe.result()));
            }
        }
        if cqes.is_empty() {
            return 0;
        }

        let count = cqes.len();
        for (op_id, result) in cqes {
            let Some(op) = self.inflight.remove(&op_id) else {
                continue;
            };

            if result < 0 {
                let os_err = std::io::Error::from_raw_os_error(-result);
                if os_err.kind() == std::io::ErrorKind::Interrupted {
                    self.pending_ops.push_front(op);
                    continue;
                }
                ready_out.push(ReadyCompletion::from_error(op, ZulufsError::Io(os_err)));
                continue;
            }

            match op {
                InflightOp::Read {
                    file,
                    file_offset,
                    buf,
                    total_len,
                    mut done,
                    buf_index,
                    completion,
                } => {
                    let n = result as usize;
                    done += n;
                    if n == 0 || done >= total_len {
                        ready_out.push(ReadyCompletion::Read(completion, buf, Ok(done)));
                    } else {
                        self.pending_ops.push_front(InflightOp::Read {
                            file,
                            file_offset,
                            buf,
                            total_len,
                            done,
                            buf_index,
                            completion,
                        });
                    }
                }
                InflightOp::Write {
                    file,
                    file_offset,
                    buf,
                    total_len,
                    mut done,
                    buf_index,
                    completion,
                } => {
                    let n = result as usize;
                    if n == 0 {
                        drop(buf);
                        ready_out.push(ReadyCompletion::WriteOrSync(
                            completion,
                            Err(ZulufsError::Io(std::io::Error::new(
                                std::io::ErrorKind::WriteZero,
                                "io_uring WriteFixed returned 0 bytes",
                            ))),
                        ));
                    } else {
                        done += n;
                        if done >= total_len {
                            drop(buf);
                            ready_out.push(ReadyCompletion::WriteOrSync(completion, Ok(())));
                        } else {
                            self.pending_ops.push_front(InflightOp::Write {
                                file,
                                file_offset,
                                buf,
                                total_len,
                                done,
                                buf_index,
                                completion,
                            });
                        }
                    }
                }
                InflightOp::SyncData { completion, .. } => {
                    ready_out.push(ReadyCompletion::WriteOrSync(completion, Ok(())));
                }
            }
        }
        count
    }

    fn reap_completions(&mut self, ready_out: &mut Vec<ReadyCompletion>) -> usize {
        let mut count = self.reap_cqes_only(ready_out);
        if self
            .ring
            .as_mut()
            .is_some_and(|r| r.submission().cq_overflow())
        {
            count += self.submit_ring(ready_out);
            count += self.reap_cqes_only(ready_out);
        }
        while self.fatal_error.is_none() {
            let (pushed, push_reaped) = self.push_pending_to_sq(ready_out);
            count += push_reaped;
            let prev_unsubmitted = self.unsubmitted_sqe_len();
            if !pushed && prev_unsubmitted == 0 {
                break;
            }
            let submit_reaped = self.submit_ring(ready_out);
            let post_reaped = self.reap_cqes_only(ready_out);
            count += submit_reaped + post_reaped;
            if self.fatal_error.is_some() {
                break;
            }
            // Stop looping if unsubmitted SQEs made no forward progress and no CQEs were
            // drained; remaining already-submitted in-flight ops will wake `AsyncFd`.
            if self.has_unsubmitted_sqes()
                && self.unsubmitted_sqe_len() >= prev_unsubmitted
                && push_reaped == 0
                && submit_reaped == 0
                && post_reaped == 0
            {
                break;
            }
        }
        count
    }

    fn drain_for_shutdown(&mut self, ready_out: &mut Vec<ReadyCompletion>) {
        // Flush any queued pending ops and drain all in-flight kernel CQEs before unregistering.
        while (!self.inflight.is_empty() || !self.pending_ops.is_empty())
            && self.fatal_error.is_none()
        {
            let _ = self.push_pending_to_sq(ready_out);
            let _ = self.reap_completions(ready_out);
            if self.inflight.is_empty() && self.pending_ops.is_empty() {
                break;
            }
            if self.fatal_error.is_some() {
                break;
            }
            let Some(ring) = self.ring.as_mut() else {
                break;
            };
            match ring.submit_and_wait(1) {
                Ok(_) => {}
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(err) => {
                    let msg = format!("local io_uring shutdown drain failed: {err}");
                    tracing::error!(error = %err, "local io_uring shutdown drain failed");
                    self.fatal_error = Some(msg);
                    break;
                }
            }
            let _ = self.reap_completions(ready_out);
        }

        if let Some(ring) = self.ring.as_ref() {
            let _ = ring.submitter().unregister_buffers();
        }
    }

    fn close_ring_and_fail_remaining(&mut self, ready_out: &mut Vec<ReadyCompletion>) {
        // CRITICAL SAFETY INVARIANT: Drop `IoUring` BEFORE returning/failing any leftover
        // `inflight` buffers so kernel DMA can never write into reused `AlignedBufferPool` slots.
        drop(self.ring.take());
        let reason = self
            .fatal_error
            .clone()
            .unwrap_or_else(|| "local io_uring reactor shut down".to_owned());
        for (_, op) in self.inflight.drain() {
            ready_out.push(ReadyCompletion::from_error(
                op,
                ZulufsError::Io(std::io::Error::other(reason.clone())),
            ));
        }
        while let Some(op) = self.pending_ops.pop_front() {
            ready_out.push(ReadyCompletion::from_error(
                op,
                ZulufsError::Io(std::io::Error::other(reason.clone())),
            ));
        }
    }
}

struct LocalUringDriverInner {
    ring_id: u64,
    owner_thread: ThreadId,
    pool: AlignedBufferPool,
    bound_partition: Option<u16>,
    registered_bytes: usize,
    registered_iovec_count: usize,
    cross_tx: mpsc::UnboundedSender<InflightOp>,
}

/// Cloneable handle to a per-worker thread-local Linux `io_uring` `FixedBuffers` reactor.
///
/// Submissions originating on the owning pinned worker thread bypass all mutexes, condvars,
/// and cross-thread channels by pushing SQEs directly into the thread-local `IoUring`.
/// Submissions from any other thread (e.g. cold scrubber segment opens) safely forward via
/// an unbounded channel onto the owning worker thread.
#[derive(Clone)]
pub struct LocalUringDriver {
    inner: Arc<LocalUringDriverInner>,
}

impl LocalUringDriver {
    /// Returns the partition-scoped [`AlignedBufferPool`] registered with this worker's ring.
    #[inline]
    pub fn pool(&self) -> &AlignedBufferPool {
        &self.inner.pool
    }

    /// Total bytes pinned via `IORING_REGISTER_BUFFERS` on this worker's ring.
    #[inline]
    pub fn registered_bytes(&self) -> usize {
        self.inner.registered_bytes
    }

    /// Number of `SuperRegion` `iovec` entries registered on this worker's ring.
    #[inline]
    pub fn registered_iovec_count(&self) -> usize {
        self.inner.registered_iovec_count
    }

    fn dispatch_op(&self, op: InflightOp) {
        if std::thread::current().id() == self.inner.owner_thread
            && let Some(local) = lookup_local_uring(self.inner.ring_id)
        {
            let mut ready = Vec::new();
            local.borrow_mut().enqueue_and_submit(op, &mut ready);
            for item in ready {
                item.deliver();
            }
            return;
        }
        if let Err(mpsc::error::SendError(op)) = self.inner.cross_tx.send(op) {
            complete_with_error(
                op,
                ZulufsError::Io(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "per-worker local io_uring reactor has shut down",
                )),
            );
        }
    }

    pub(crate) fn submit_read(
        &self,
        file: Arc<File>,
        file_offset: u64,
        buf: FixedBufMut,
        len: usize,
    ) -> ReadFixedFuture {
        let buf_index = match resolve_fixed_buf_index(
            &self.inner.pool,
            self.inner.bound_partition,
            buf.pool_id(),
            buf.super_region_id(),
            buf.partition_id(),
            buf.partition_buf_index(),
            "FixedBufMut",
        ) {
            Ok(idx) => idx,
            Err(err) => return ReadFixedFuture::ready(buf, Err(err)),
        };
        let completion = IoCompletion::new();
        self.dispatch_op(InflightOp::Read {
            file,
            file_offset,
            buf,
            total_len: len,
            done: 0,
            buf_index,
            completion: Arc::clone(&completion),
        });
        ReadFixedFuture::pending(completion)
    }

    pub(crate) fn submit_write(
        &self,
        file: Arc<File>,
        file_offset: u64,
        buf: FixedBufSlice,
        len: usize,
    ) -> WriteFixedFuture {
        let buf_index = match resolve_fixed_buf_index(
            &self.inner.pool,
            self.inner.bound_partition,
            buf.pool_id(),
            buf.super_region_id(),
            buf.partition_id(),
            buf.partition_buf_index(),
            "FixedBufSlice",
        ) {
            Ok(idx) => idx,
            Err(err) => return WriteFixedFuture::ready(Err(err)),
        };
        let completion = IoCompletion::new();
        self.dispatch_op(InflightOp::Write {
            file,
            file_offset,
            buf,
            total_len: len,
            done: 0,
            buf_index,
            completion: Arc::clone(&completion),
        });
        WriteFixedFuture::pending(completion)
    }

    pub(crate) fn submit_sync(&self, file: Arc<File>) -> SyncDataFuture {
        let completion = IoCompletion::new();
        self.dispatch_op(InflightOp::SyncData {
            file,
            completion: Arc::clone(&completion),
        });
        SyncDataFuture::pending(completion)
    }
}

/// Thread-local (`!Send`, `!Sync`) reactor driving one pinned slice worker's `io_uring` ring.
pub struct LocalUringReactor {
    ring_id: u64,
    shut_down: bool,
    /// Dropped FIRST so `AsyncFd` deregisters from epoll while `IoUring` fd is still open.
    async_fd: Option<AsyncFd<RingFd>>,
    /// Dropped SECOND after draining CQEs and calling `unregister_buffers()`.
    state: Rc<RefCell<LocalUringState>>,
    cross_rx: mpsc::UnboundedReceiver<InflightOp>,
    /// Dropped LAST so registered `SuperRegion` mappings remain live throughout `IoUring` life.
    _pool: AlignedBufferPool,
}

impl LocalUringReactor {
    /// Drives CQE reaping and cold cross-thread submissions on the owning worker's `LocalSet`
    /// until `shutdown_rx` resolves, then drains CQEs and unregisters fixed buffers cleanly.
    pub async fn run_until_shutdown(mut self, mut shutdown_rx: oneshot::Receiver<()>) {
        let fatal_notify = Rc::clone(&self.state.borrow().fatal_notify);
        loop {
            if self.state.borrow().fatal_error.is_some() {
                break;
            }
            let Some(ref async_fd) = self.async_fd else {
                break;
            };
            tokio::select! {
                biased;
                _ = &mut shutdown_rx => {
                    break;
                }
                _ = fatal_notify.notified() => {
                    break;
                }
                readable = async_fd.readable() => {
                    match readable {
                        Ok(mut guard) => {
                            guard.clear_ready();
                            loop {
                                let mut ready = Vec::new();
                                let reaped = self.state.borrow_mut().reap_completions(&mut ready);
                                for item in ready {
                                    item.deliver();
                                }
                                if reaped == 0 {
                                    break;
                                }
                            }
                        }
                        Err(err) => {
                            tracing::error!(error = %err, "local io_uring AsyncFd readable failed");
                            break;
                        }
                    }
                }
                maybe_op = self.cross_rx.recv() => {
                    match maybe_op {
                        Some(op) => {
                            let mut ready = Vec::new();
                            self.state.borrow_mut().enqueue_and_submit(op, &mut ready);
                            for item in ready {
                                item.deliver();
                            }
                        }
                        None => break,
                    }
                }
            }
        }
        self.finish_shutdown();
    }

    fn finish_shutdown(&mut self) {
        if self.shut_down {
            return;
        }
        self.shut_down = true;
        unregister_local_uring(self.ring_id);
        self.cross_rx.close();

        let mut ready = Vec::new();
        self.state.borrow_mut().drain_for_shutdown(&mut ready);

        // Deregister epoll BEFORE closing the `io_uring` fd!
        drop(self.async_fd.take());

        self.state
            .borrow_mut()
            .close_ring_and_fail_remaining(&mut ready);

        while let Ok(op) = self.cross_rx.try_recv() {
            ready.push(ReadyCompletion::from_error(
                op,
                ZulufsError::Io(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "local io_uring reactor shut down",
                )),
            ));
        }

        for item in ready {
            item.deliver();
        }
    }
}

impl Drop for LocalUringReactor {
    fn drop(&mut self) {
        self.finish_shutdown();
    }
}

fn finish_local_uring_setup(
    ring: IoUring,
    pool: &AlignedBufferPool,
    bound_partition: Option<u16>,
    registered_bytes: usize,
    registered_iovec_count: usize,
) -> Result<(LocalUringDriver, LocalUringReactor)> {
    // SAFETY: `ring.as_raw_fd()` is a live, open `io_uring` file descriptor owned by
    // `LocalUringState`, and `LocalUringReactor` strictly drops `async_fd` BEFORE closing `ring`.
    let async_fd =
        unsafe { AsyncFd::register_with_interest(RingFd(ring.as_raw_fd()), Interest::READABLE) }
            .map_err(|err| ZulufsError::Io(err.into_parts().1))?;
    let ring_id = NEXT_LOCAL_RING_ID.fetch_add(1, Ordering::Relaxed);
    let state = Rc::new(RefCell::new(LocalUringState::new(ring)));
    register_local_uring(ring_id, Rc::clone(&state));

    let (cross_tx, cross_rx) = mpsc::unbounded_channel();
    let driver = LocalUringDriver {
        inner: Arc::new(LocalUringDriverInner {
            ring_id,
            owner_thread: std::thread::current().id(),
            pool: pool.clone(),
            bound_partition,
            registered_bytes,
            registered_iovec_count,
            cross_tx,
        }),
    };
    let reactor = LocalUringReactor {
        ring_id,
        shut_down: false,
        async_fd: Some(async_fd),
        state,
        cross_rx,
        _pool: pool.clone(),
    };
    Ok((driver, reactor))
}

/// Creates a per-worker thread-local `io_uring` `FixedBuffers` ring on the calling worker thread.
///
/// MUST be invoked inside the worker thread's `current_thread` Tokio runtime so `AsyncFd`
/// registers directly with that worker's epoll reactor.
pub fn create_local_uring(
    pool: &AlignedBufferPool,
    config: UringDriverConfig,
) -> Result<(LocalUringDriver, LocalUringReactor)> {
    if config.ring_entries < 8 || !config.ring_entries.is_power_of_two() {
        return Err(ZulufsError::InvalidArgument(format!(
            "ring_entries ({}) must be a power of two >= 8",
            config.ring_entries
        )));
    }

    let ring = IoUring::new(config.ring_entries)?;
    let iovecs = pool.registered_iovecs();
    let registered_bytes = pool.registered_bytes();
    let registered_iovec_count = iovecs.len();
    let bound_partition = pool.bound_partition().map(|p| p as u16);
    // SAFETY: `iovecs` point to `SuperRegion` anonymous `mmap` allocations owned by `pool`.
    // `LocalUringReactor` retains `_pool` as its final field and drains CQEs, unregisters buffers,
    // and drops `IoUring` before `_pool` drops.
    unsafe {
        ring.submitter().register_buffers(&iovecs)?;
    }

    finish_local_uring_setup(
        ring,
        pool,
        bound_partition,
        registered_bytes,
        registered_iovec_count,
    )
}

/// Like [`create_local_uring`], but wraps `io_uring_setup` / `IORING_REGISTER_BUFFERS` failures
/// into an actionable [`ZulufsError::UringUnavailable`] diagnostic reporting `RLIMIT_MEMLOCK` /
/// `CAP_IPC_LOCK` / seccomp and the `--portable-io` fallback flag.
pub fn create_local_uring_diagnosed(
    pool: &AlignedBufferPool,
    config: UringDriverConfig,
    total_memlock_bytes: usize,
    workers: usize,
) -> Result<(LocalUringDriver, LocalUringReactor)> {
    if config.ring_entries < 8 || !config.ring_entries.is_power_of_two() {
        return Err(ZulufsError::InvalidArgument(format!(
            "ring_entries ({}) must be a power of two >= 8",
            config.ring_entries
        )));
    }

    let ring = IoUring::new(config.ring_entries).map_err(|err| {
        diagnose_uring_error(
            UringSetupStage::RingCreate,
            err.raw_os_error(),
            &err.to_string(),
            total_memlock_bytes,
            workers,
        )
    })?;
    let iovecs = pool.registered_iovecs();
    let registered_bytes = pool.registered_bytes();
    let registered_iovec_count = iovecs.len();
    let bound_partition = pool.bound_partition().map(|p| p as u16);
    // SAFETY: `iovecs` point to `SuperRegion` anonymous `mmap` allocations owned by `pool`.
    // `LocalUringReactor` retains `_pool` as its final field and drains CQEs, unregisters buffers,
    // and drops `IoUring` before `_pool` drops.
    if let Err(err) = unsafe { ring.submitter().register_buffers(&iovecs) } {
        return Err(diagnose_uring_error(
            UringSetupStage::RegisterBuffers,
            err.raw_os_error(),
            &err.to_string(),
            total_memlock_bytes,
            workers,
        ));
    }

    finish_local_uring_setup(
        ring,
        pool,
        bound_partition,
        registered_bytes,
        registered_iovec_count,
    )
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;
    use crate::buffer_pool::{BufClass, BufferPoolConfig, ChannelQuotas, HopChannel};
    use crate::driver::IoDriver;

    #[tokio::test]
    async fn uring_driver_fixed_buffers_read_write_sync_and_clean_drop() {
        let dir = tempdir().expect("tempdir");
        let path = dir.path().join("uring_seg.dat");

        // Keep registered fixed-buffer pool at 4 MiB (2 base pages) so `IORING_REGISTER_BUFFERS`
        // fits comfortably inside unprivileged Linux runners' default 8 MiB `RLIMIT_MEMLOCK`.
        let small_quotas = ChannelQuotas {
            client_hop1_pages: 1,
            chain_hop2_pages: 0,
            tail_hop3_pages: 0,
            read_staging_pages: 1,
            admin_bg_pages: 0,
        };
        let pool = AlignedBufferPool::new(BufferPoolConfig {
            super_region_bytes: 4 * 1024 * 1024,
            super_region_count: 1,
            num_cores: 1,
            quotas: Some(small_quotas),
        })
        .expect("create pool");

        let uring = match UringIoDriver::new(&pool, UringDriverConfig::default()) {
            Ok(drv) => drv,
            Err(ZulufsError::Io(err))
                if matches!(err.raw_os_error(), Some(libc::ENOSYS | libc::EPERM)) =>
            {
                // Container seccomp policy disabled io_uring syscalls; skip cleanly.
                return;
            }
            Err(err) => panic!("unexpected UringIoDriver::new error: {err:?}"),
        };

        let handle_weak = Arc::downgrade(&uring.handle);
        let shared_weak = Arc::downgrade(&uring.handle.shared);

        let driver = IoDriver::LinuxUring(uring);
        // Prefer O_DIRECT on Linux filesystems that support it; fall back if tmpfs rejects O_DIRECT.
        let file = driver
            .open_segment(&path, 128 * 1024, true)
            .or_else(|_| driver.open_segment(&path, 128 * 1024, false))
            .expect("open segment");

        // 4 KiB write + read roundtrip.
        let mut wbuf_4k = pool
            .alloc(HopChannel::ClientHop1, BufClass::Size16K)
            .unwrap();
        wbuf_4k[..4096].fill(0x5A);
        let wslice_4k = wbuf_4k.freeze_len(4096).unwrap();
        file.write_fixed(0, &wslice_4k, 4096).await.unwrap();

        let rbuf_4k = pool
            .alloc(HopChannel::ReadStaging, BufClass::Size16K)
            .unwrap();
        let (rbuf_4k, res_4k) = file.read_fixed(0, rbuf_4k, 4096).await;
        assert_eq!(res_4k.unwrap(), 4096);
        assert_eq!(&rbuf_4k[..4096], &wslice_4k[..4096]);
        drop(rbuf_4k);
        drop(wslice_4k);

        // 64 KiB write + sync_data + read roundtrip.
        let mut wbuf_64k = pool
            .alloc(HopChannel::ClientHop1, BufClass::Size64K)
            .unwrap();
        for (i, b) in wbuf_64k[..65536].iter_mut().enumerate() {
            *b = ((i * 13) & 0xFF) as u8;
        }
        let wslice_64k = wbuf_64k.freeze_len(65536).unwrap();
        file.write_fixed(4096, &wslice_64k, 65536).await.unwrap();
        file.sync_data().await.unwrap();

        let rbuf_64k = pool
            .alloc(HopChannel::ReadStaging, BufClass::Size64K)
            .unwrap();
        let (rbuf_64k, res_64k) = file.read_fixed(4096, rbuf_64k, 65536).await;
        assert_eq!(res_64k.unwrap(), 65536);
        assert_eq!(&rbuf_64k[..65536], &wslice_64k[..65536]);
        drop(rbuf_64k);
        drop(wslice_64k);

        // Forgetting an in-flight ReadFixedFuture must remain completely memory-safe.
        let forgotten_buf = pool
            .alloc(HopChannel::ReadStaging, BufClass::Size16K)
            .unwrap();
        std::mem::forget(file.read_fixed(0, forgotten_buf, 4096));

        // Unregistered pool buffer MUST fail fast with InvalidArgument.
        let other_pool = AlignedBufferPool::new(BufferPoolConfig {
            super_region_bytes: 4 * 1024 * 1024,
            super_region_count: 1,
            num_cores: 1,
            quotas: Some(small_quotas),
        })
        .unwrap();
        let foreign_buf = other_pool
            .alloc(HopChannel::ReadStaging, BufClass::Size16K)
            .unwrap();
        let (foreign_buf, foreign_read_res) = file.read_fixed(0, foreign_buf, 4096).await;
        assert!(matches!(
            foreign_read_res,
            Err(ZulufsError::InvalidArgument(_))
        ));
        let foreign_slice = foreign_buf.freeze_len(4096).unwrap();
        assert!(matches!(
            file.write_fixed(0, &foreign_slice, 4096).await,
            Err(ZulufsError::InvalidArgument(_))
        ));

        drop(file);
        drop(driver);
        assert!(
            handle_weak.upgrade().is_none(),
            "UringDriverHandle leaked via Arc cycle"
        );
        assert!(
            shared_weak.upgrade().is_none(),
            "UringShared leaked: reactor thread did not exit on Drop"
        );
    }

    #[test]
    fn local_uring_partitioned_workers_keep_1x_memlock_and_reject_cross_partition_buffers() {
        let dir = tempdir().expect("tempdir");
        // Total pool = 4 MiB (2 base pages) split across 2 workers -> 2 MiB per ring, 4 MiB 1x total,
        // fitting well inside unprivileged Linux runners' default 8 MiB RLIMIT_MEMLOCK.
        let small_quotas = ChannelQuotas {
            client_hop1_pages: 1,
            chain_hop2_pages: 0,
            tail_hop3_pages: 0,
            read_staging_pages: 1,
            admin_bg_pages: 0,
        };
        let pool = AlignedBufferPool::new_partitioned(
            BufferPoolConfig {
                super_region_bytes: 4 * 1024 * 1024,
                super_region_count: 1,
                num_cores: 2,
                quotas: Some(small_quotas),
            },
            2,
        )
        .expect("create 2-way partitioned pool");
        assert_eq!(pool.total_bytes(), 4 * 1024 * 1024);

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build current_thread runtime");
        let local = tokio::task::LocalSet::new();

        local.block_on(&rt, async move {
            let p0 = pool.partition_handle(0).unwrap();
            let p1 = pool.partition_handle(1).unwrap();
            let (drv0, reactor0) = match create_local_uring(&p0, UringDriverConfig::default()) {
                Ok(pair) => pair,
                Err(ZulufsError::Io(err))
                    if matches!(err.raw_os_error(), Some(libc::ENOSYS | libc::EPERM)) =>
                {
                    return;
                }
                Err(err) => panic!("unexpected create_local_uring(0) error: {err:?}"),
            };
            let (drv1, reactor1) = match create_local_uring(&p1, UringDriverConfig::default()) {
                Ok(pair) => pair,
                Err(ZulufsError::Io(err))
                    if matches!(err.raw_os_error(), Some(libc::ENOSYS | libc::EPERM)) =>
                {
                    return;
                }
                Err(err) => panic!("unexpected create_local_uring(1) error: {err:?}"),
            };

            // Verify 1x aggregate pinned memory across both worker rings.
            assert_eq!(drv0.registered_bytes(), 2 * 1024 * 1024);
            assert_eq!(drv1.registered_bytes(), 2 * 1024 * 1024);
            assert_eq!(
                drv0.registered_bytes() + drv1.registered_bytes(),
                pool.total_bytes()
            );

            let (stop0_tx, stop0_rx) = oneshot::channel();
            let (stop1_tx, stop1_rx) = oneshot::channel();
            let r0_task = tokio::task::spawn_local(reactor0.run_until_shutdown(stop0_rx));
            let r1_task = tokio::task::spawn_local(reactor1.run_until_shutdown(stop1_rx));

            let driver0 = IoDriver::LocalLinuxUring(drv0);
            let path0 = dir.path().join("local_uring_w0.dat");
            let file0 = driver0
                .open_segment(&path0, 64 * 1024, true)
                .or_else(|_| driver0.open_segment(&path0, 64 * 1024, false))
                .expect("open segment on worker 0");

            let mut wbuf = p0.alloc(HopChannel::ClientHop1, BufClass::Size16K).unwrap();
            wbuf[..4096].fill(0xA5);
            let wslice = wbuf.freeze_len(4096).unwrap();
            file0.write_fixed(0, &wslice, 4096).await.unwrap();
            file0.sync_data().await.unwrap();
            drop(wslice);

            // A buffer from partition 1 MUST be rejected by worker 0's ring!
            let wrong_buf = p1
                .alloc(HopChannel::ReadStaging, BufClass::Size16K)
                .unwrap();
            let (wrong_buf, wrong_res) = file0.read_fixed(0, wrong_buf, 4096).await;
            assert!(matches!(wrong_res, Err(ZulufsError::InvalidArgument(_))));
            drop(wrong_buf);

            // Reading with partition 0's buffer succeeds cleanly.
            let rbuf = p0
                .alloc(HopChannel::ReadStaging, BufClass::Size16K)
                .unwrap();
            let (rbuf, rres) = file0.read_fixed(0, rbuf, 4096).await;
            assert_eq!(rres.unwrap(), 4096);
            assert!(rbuf[..4096].iter().all(|&b| b == 0xA5));
            drop(rbuf);

            // Forgotten in-flight ReadFixedFuture must drain cleanly on reactor shutdown.
            let forgotten = p0
                .alloc(HopChannel::ReadStaging, BufClass::Size16K)
                .unwrap();
            std::mem::forget(file0.read_fixed(0, forgotten, 4096));

            drop(file0);
            drop(driver0);
            drop(drv1);
            let _ = stop0_tx.send(());
            let _ = stop1_tx.send(());
            r0_task.await.unwrap();
            r1_task.await.unwrap();
        });
    }
}
