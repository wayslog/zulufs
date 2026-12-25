//! Linux `io_uring` `FixedBuffers` asynchronous I/O backend.
//!
//! Registers each `64 MiB` `SuperRegion` of an [`AlignedBufferPool`] as a single `libc::iovec`
//! (`buf_index == super_region_id`) via `submitter().register_buffers(&iovecs)` and submits
//! `opcode::ReadFixed` / `opcode::WriteFixed` using the buffer's sub-offset pointer inside that
//! registered Super-Region.

use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::os::unix::io::{AsRawFd, RawFd};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use io_uring::{IoUring, opcode, types};
use parking_lot::{Condvar, Mutex};
use zulufs_common::{Result, ZulufsError};

use crate::buffer_pool::{AlignedBufferPool, FixedBufMut, FixedBufSlice};
use crate::core_affinity::pin_current_thread;
use crate::driver::{IoCompletion, ReadFixedFuture, SyncDataFuture, WriteFixedFuture};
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

/// Linux `io_uring` driver backed by pre-registered `64 MiB` Super-Region `FixedBuffers`.
#[derive(Clone)]
pub struct UringIoDriver {
    handle: Arc<UringDriverHandle>,
}

impl UringIoDriver {
    /// Creates a new `io_uring` driver and registers every `SuperRegion` of `pool` via
    /// `submitter().register_buffers(&iovecs)` (`1 iovec` per Super-Region).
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
        let iovecs = pool.super_region_iovecs();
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
            }),
        })
    }

    /// Returns the [`AlignedBufferPool`] registered with this `io_uring` instance.
    #[inline]
    pub fn pool(&self) -> &AlignedBufferPool {
        &self.handle.pool
    }

    pub(crate) fn submit_read(
        &self,
        file: Arc<File>,
        file_offset: u64,
        buf: FixedBufMut,
        len: usize,
    ) -> ReadFixedFuture {
        if buf.pool_id() != self.handle.pool.pool_id() {
            return ReadFixedFuture::ready(
                buf,
                Err(ZulufsError::InvalidArgument(
                    "FixedBufMut does not belong to the AlignedBufferPool registered on this UringIoDriver"
                        .into(),
                )),
            );
        }
        let buf_index = buf.super_region_id();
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
        if buf.pool_id() != self.handle.pool.pool_id() {
            return WriteFixedFuture::ready(Err(ZulufsError::InvalidArgument(
                "FixedBufSlice does not belong to the AlignedBufferPool registered on this UringIoDriver"
                    .into(),
            )));
        }
        let buf_index = buf.super_region_id();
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

        if submitted_any {
            if let Err(err) = ring.submit() {
                tracing::error!(error = %err, "io_uring submit failed");
            }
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
}
