//! Linux `io_uring` `FixedBuffers` asynchronous I/O backend.
//!
//! Registers each `64 MiB` `SuperRegion` of an [`AlignedBufferPool`] as a single `libc::iovec`
//! (`buf_index == super_region_id`) via `submitter().register_buffers(&iovecs)` and submits
//! `opcode::ReadFixed` / `opcode::WriteFixed` using the buffer's sub-offset pointer inside that
//! registered Super-Region.

use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::os::unix::io::AsRawFd;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use io_uring::{IoUring, opcode, types};
use parking_lot::{Condvar, Mutex};
use zulufs_common::{Result, ZulufsError};

use crate::buffer_pool::{AlignedBufferPool, FixedBufMut, FixedBufSlice};
use crate::core_affinity::pin_current_thread;
use crate::driver::{
    IoCompletion, ReadFixedFuture, SendMutPtr, SyncDataFuture, WriteFixedFuture,
};
use crate::poller::{AdaptiveHybridPoller, DEFAULT_SPIN_BUDGET, PollerConfig, PollerWaker};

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

enum UringSubmission {
    Read {
        file: Arc<File>,
        file_offset: u64,
        ptr: SendMutPtr,
        len: usize,
        buf_index: u16,
        completion: Arc<IoCompletion<usize>>,
    },
    Write {
        file: Arc<File>,
        file_offset: u64,
        buf: FixedBufSlice,
        len: usize,
        buf_index: u16,
        completion: Arc<IoCompletion<()>>,
    },
    SyncData {
        file: Arc<File>,
        completion: Arc<IoCompletion<()>>,
    },
}

enum InflightOp {
    Read {
        file: Arc<File>,
        file_offset: u64,
        ptr: SendMutPtr,
        total_len: usize,
        done: usize,
        buf_index: u16,
        completion: Arc<IoCompletion<usize>>,
    },
    Write {
        file: Arc<File>,
        file_offset: u64,
        buf: FixedBufSlice,
        total_len: usize,
        done: usize,
        buf_index: u16,
        completion: Arc<IoCompletion<()>>,
    },
    SyncData {
        file: Arc<File>,
        completion: Arc<IoCompletion<()>>,
    },
}

struct SubmitQueue {
    ops: VecDeque<UringSubmission>,
    shutdown: bool,
}

/// Queue and wake state shared with the reactor thread (never holds `JoinHandle` or
/// `AlignedBufferPool`, eliminating `Arc` reference cycles).
struct UringShared {
    queue: Mutex<SubmitQueue>,
    not_full: Condvar,
    capacity: usize,
    waker: PollerWaker,
}

impl UringShared {
    fn enqueue(&self, op: UringSubmission) -> std::result::Result<(), UringSubmission> {
        let mut q = self.queue.lock();
        while q.ops.len() >= self.capacity && !q.shutdown {
            self.not_full.wait(&mut q);
        }
        if q.shutdown {
            return Err(op);
        }
        q.ops.push_back(op);
        drop(q);
        self.waker.wake();
        Ok(())
    }
}

/// Outer lifecycle handle owned exclusively by [`UringIoDriver`] clones.
///
/// Field drop order + explicit `Drop` guarantees the reactor thread drains all in-flight CQEs,
/// calls `unregister_buffers()`, and drops `IoUring` BEFORE `pool` (`AlignedBufferPool`) drops.
struct UringDriverHandle {
    shared: Arc<UringShared>,
    reactor: Mutex<Option<JoinHandle<()>>>,
    pool: AlignedBufferPool,
}

impl Drop for UringDriverHandle {
    fn drop(&mut self) {
        {
            let mut q = self.shared.queue.lock();
            q.shutdown = true;
            self.shared.not_full.notify_all();
        }
        self.shared.waker.wake();
        // Join the reactor thread BEFORE `self.pool` is dropped so the `IoUring` instance
        // drains all in-flight CQEs, unregisters buffers, and closes while `SuperRegion`
        // mappings remain live.
        if let Some(handle) = self.reactor.lock().take() {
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

        let shared = Arc::new(UringShared {
            queue: Mutex::new(SubmitQueue {
                ops: VecDeque::with_capacity(config.queue_capacity.min(1024)),
                shutdown: false,
            }),
            not_full: Condvar::new(),
            capacity: config.queue_capacity,
            waker,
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
                reactor: Mutex::new(Some(reactor_handle)),
                pool: pool.clone(),
            }),
        })
    }

    /// Returns the [`AlignedBufferPool`] registered with this `io_uring` instance.
    #[inline]
    pub fn pool(&self) -> &AlignedBufferPool {
        &self.handle.pool
    }

    pub(crate) fn submit_read<'a>(
        &self,
        file: Arc<File>,
        file_offset: u64,
        buf: &'a mut FixedBufMut,
        len: usize,
    ) -> ReadFixedFuture<'a> {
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
        let ptr = SendMutPtr(buf.as_mut_ptr());
        let completion = IoCompletion::new();
        let op = UringSubmission::Read {
            file,
            file_offset,
            ptr,
            len,
            buf_index,
            completion: Arc::clone(&completion),
        };
        if self.handle.shared.enqueue(op).is_err() {
            return ReadFixedFuture::ready(
                buf,
                Err(ZulufsError::Io(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "io_uring driver shut down",
                ))),
            );
        }
        ReadFixedFuture::pending(buf, completion)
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
        let op = UringSubmission::Write {
            file,
            file_offset,
            buf,
            len,
            buf_index,
            completion: Arc::clone(&completion),
        };
        if self.handle.shared.enqueue(op).is_err() {
            return WriteFixedFuture::ready(Err(ZulufsError::Io(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "io_uring driver shut down",
            ))));
        }
        WriteFixedFuture::pending(completion)
    }

    pub(crate) fn submit_sync(&self, file: Arc<File>) -> SyncDataFuture {
        let completion = IoCompletion::new();
        let op = UringSubmission::SyncData {
            file,
            completion: Arc::clone(&completion),
        };
        if self.handle.shared.enqueue(op).is_err() {
            return SyncDataFuture::ready(Err(ZulufsError::Io(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "io_uring driver shut down",
            ))));
        }
        SyncDataFuture::pending(completion)
    }
}

fn build_sqe(op_id: u64, op: &InflightOp) -> io_uring::squeue::Entry {
    match op {
        InflightOp::Read {
            file,
            file_offset,
            ptr,
            total_len,
            done,
            buf_index,
            ..
        } => {
            let remaining = (total_len - done).min(u32::MAX as usize) as u32;
            // SAFETY: `done < total_len <= buf.capacity()`, so `ptr.0.add(*done)` stays strictly
            // inside the registered `SuperRegion` slice for `buf_index`.
            let sub_ptr = unsafe { ptr.0.add(*done) };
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
            let remaining = (total_len - done).min(u32::MAX as usize) as u32;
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
        for req in batch {
            let op_id = next_op_id;
            next_op_id = next_op_id.wrapping_add(1).max(1);
            let inflight_op = match req {
                UringSubmission::Read {
                    file,
                    file_offset,
                    ptr,
                    len,
                    buf_index,
                    completion,
                } => InflightOp::Read {
                    file,
                    file_offset,
                    ptr,
                    total_len: len,
                    done: 0,
                    buf_index,
                    completion,
                },
                UringSubmission::Write {
                    file,
                    file_offset,
                    buf,
                    len,
                    buf_index,
                    completion,
                } => InflightOp::Write {
                    file,
                    file_offset,
                    buf,
                    total_len: len,
                    done: 0,
                    buf_index,
                    completion,
                },
                UringSubmission::SyncData { file, completion } => {
                    InflightOp::SyncData { file, completion }
                }
            };

            let sqe = build_sqe(op_id, &inflight_op);
            match push_sqe(&mut ring, &sqe) {
                Ok(()) => {
                    inflight.insert(op_id, inflight_op);
                    submitted_any = true;
                }
                Err(err) => complete_with_error(inflight_op, err),
            }
        }

        if submitted_any {
            if let Err(err) = ring.submit() {
                tracing::error!(error = %err, "io_uring submit failed");
            }
        }

        let reaped = reap_completions(&mut ring, &mut inflight);

        if shutdown && inflight.is_empty() {
            break;
        }

        if !inflight.is_empty() {
            if reaped == 0 {
                // Wait for at least one kernel completion when I/O is in flight.
                let _ = ring.submit_and_wait(1);
            }
        } else {
            // No in-flight kernel I/O: use AdaptiveHybridPoller to spin briefly then sleep.
            let _ = poller.poll_once(|| {
                let q = shared.queue.lock();
                usize::from(!q.ops.is_empty() || q.shutdown)
            });
        }
    }

    // Drain any residual in-flight CQEs and unregister Super-Region buffers before dropping `ring`.
    while !inflight.is_empty() {
        let _ = ring.submit_and_wait(1);
        let _ = reap_completions(&mut ring, &mut inflight);
    }
    let _ = ring.submitter().unregister_buffers();
    drop(ring);
}

fn reap_completions(ring: &mut IoUring, inflight: &mut HashMap<u64, InflightOp>) -> usize {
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
        let Some(mut op) = inflight.remove(&op_id) else {
            continue;
        };

        if result < 0 {
            let os_err = std::io::Error::from_raw_os_error(-result);
            if os_err.kind() == std::io::ErrorKind::Interrupted {
                let sqe = build_sqe(op_id, &op);
                if push_sqe(ring, &sqe).is_ok() {
                    inflight.insert(op_id, op);
                    need_submit = true;
                    continue;
                }
            }
            complete_with_error(op, ZulufsError::Io(os_err));
            continue;
        }

        match &mut op {
            InflightOp::Read {
                total_len,
                done,
                completion,
                ..
            } => {
                let n = result as usize;
                *done += n;
                if n == 0 || *done >= *total_len {
                    completion.complete(Ok(*done));
                } else {
                    let sqe = build_sqe(op_id, &op);
                    match push_sqe(ring, &sqe) {
                        Ok(()) => {
                            inflight.insert(op_id, op);
                            need_submit = true;
                        }
                        Err(err) => complete_with_error(op, err),
                    }
                }
            }
            InflightOp::Write {
                total_len,
                done,
                completion,
                ..
            } => {
                let n = result as usize;
                if n == 0 {
                    completion.complete(Err(ZulufsError::Io(std::io::Error::new(
                        std::io::ErrorKind::WriteZero,
                        "io_uring WriteFixed returned 0 bytes",
                    ))));
                } else {
                    *done += n;
                    if *done >= *total_len {
                        completion.complete(Ok(()));
                    } else {
                        let sqe = build_sqe(op_id, &op);
                        match push_sqe(ring, &sqe) {
                            Ok(()) => {
                                inflight.insert(op_id, op);
                                need_submit = true;
                            }
                            Err(err) => complete_with_error(op, err),
                        }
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

fn complete_with_error(op: InflightOp, err: ZulufsError) {
    match op {
        InflightOp::Read { completion, .. } => completion.complete(Err(err)),
        InflightOp::Write { completion, .. } => completion.complete(Err(err)),
        InflightOp::SyncData { completion, .. } => completion.complete(Err(err)),
    }
}
