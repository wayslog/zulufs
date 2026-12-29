//! Core-pinned single-threaded slice worker pool (`W` dedicated OS threads owning `V` virtual
//! allocation slices `M:1`, each with its own `LocalSet`, `!Send` `LocalSlice`s, partitioned
//! `AlignedBufferPool` handle, and per-worker Linux `io_uring` `FixedBuffers` ring).

use std::cell::Cell;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::thread::JoinHandle;

use tokio::sync::{Notify, mpsc, oneshot};
use zulufs_common::{Result, SliceId, ZulufsError};
use zulufs_io::{IoDriver, pin_worker_thread_best_effort};
use zulufs_kv::KvEngine;

use crate::engine::zero_warmer::ProgressiveZeroWarmer;
use crate::worker::slice_state::{LocalSlice, SliceHandle, SliceState, TargetShared, WorkerIoEnv};
use crate::worker::types::{ActiveIoBackend, WorkerRuntimeInfo};

/// Boxed job dispatched onto a specific pinned slice worker's `LocalSet`.
type LocalWorkerTask<K> = Box<
    dyn FnOnce(Rc<WorkerLocalContext<K>>) -> Pin<Box<dyn Future<Output = ()> + 'static>> + Send,
>;

/// Per-worker I/O driver provisioning plan.
#[derive(Clone)]
pub(crate) enum WorkerDriverPlan {
    /// Each worker thread creates its own lock-free thread-local Linux `io_uring` `FixedBuffers`
    /// ring registering ONLY its disjoint `AlignedBufferPool` Super-Region partition (`1x` memlock).
    #[cfg(all(target_os = "linux", feature = "linux-uring"))]
    LinuxUring {
        ring_entries: u32,
        total_memlock_bytes: usize,
        workers: usize,
    },
    /// Shared pre-constructed `IoDriver` (portable bounded-thread-pool or caller-supplied driver).
    Shared(IoDriver),
}

/// Thread-local (`!Send`, `!Sync`) context owned exclusively by one pinned slice worker (`0..W`).
pub(crate) struct WorkerLocalContext<K: KvEngine> {
    pub(crate) worker_id: usize,
    pub(crate) pinned_core_id: Option<usize>,
    pub(crate) io_backend: ActiveIoBackend,
    pub(crate) env: WorkerIoEnv<K>,
    pub(crate) slices: HashMap<SliceId, Rc<LocalSlice>>,
    pub(crate) owned_slice_ids: Vec<SliceId>,
    pub(crate) zero_warmer: ProgressiveZeroWarmer,
}

impl<K: KvEngine> WorkerLocalContext<K> {
    #[inline]
    pub(crate) fn slice(&self, slice_id: SliceId) -> Result<&Rc<LocalSlice>> {
        self.slices.get(&slice_id).ok_or_else(|| {
            ZulufsError::InvalidArgument(format!(
                "slice {:?} is not owned by worker {}",
                slice_id, self.worker_id
            ))
        })
    }
}

struct SliceWorkerHandle<K: KvEngine> {
    info: WorkerRuntimeInfo,
    tx: Option<mpsc::UnboundedSender<LocalWorkerTask<K>>>,
    join_handle: Option<JoinHandle<()>>,
}

/// Pool of `W` core-pinned single-threaded slice workers owning all `V` virtual slices `M:1`.
///
/// Dropping [`SliceWorkerPool`] closes all `W` job channels in parallel and joins every OS
/// thread cleanly before `StorageTarget` drops `AlignedBufferPool` and `RocksDbEngine`.
pub(crate) struct SliceWorkerPool<K: KvEngine> {
    workers: Vec<SliceWorkerHandle<K>>,
    io_backend: ActiveIoBackend,
}

impl<K: KvEngine> SliceWorkerPool<K> {
    /// Spawns `W` pinned worker threads, transferring exclusive ownership of each slice's
    /// [`SliceState`] to worker `slice_id % W` and waiting until every worker's `io_uring` ring
    /// (or portable driver) is initialized. Fails fast with clean teardown if any worker fails.
    pub(crate) async fn start(
        num_workers: usize,
        shared: Arc<TargetShared<K>>,
        driver_plan: WorkerDriverPlan,
        zero_warmer: ProgressiveZeroWarmer,
        slices_by_worker: Vec<Vec<(Arc<SliceHandle>, SliceState)>>,
    ) -> Result<Self> {
        debug_assert_eq!(slices_by_worker.len(), num_workers);

        let mut workers = Vec::with_capacity(num_workers);
        let mut ready_rxs = Vec::with_capacity(num_workers);

        for (worker_id, assigned) in slices_by_worker.into_iter().enumerate() {
            let (tx, rx) = mpsc::unbounded_channel::<LocalWorkerTask<K>>();
            let (ready_tx, ready_rx) = oneshot::channel::<Result<WorkerRuntimeInfo>>();

            let shared_c = Arc::clone(&shared);
            let plan_c = driver_plan.clone();
            let spawn_res = std::thread::Builder::new()
                .name(format!("zulufs-slice-w{worker_id}"))
                .spawn(move || {
                    worker_thread_main(
                        worker_id,
                        shared_c,
                        plan_c,
                        zero_warmer,
                        assigned,
                        rx,
                        ready_tx,
                    );
                });

            match spawn_res {
                Ok(join_handle) => {
                    workers.push(SliceWorkerHandle {
                        info: WorkerRuntimeInfo {
                            worker_id,
                            pinned_core_id: None,
                            owned_slices: Vec::new(),
                            registered_memlock_bytes: 0,
                            registered_iovec_count: 0,
                            io_backend: ActiveIoBackend::Portable,
                        },
                        tx: Some(tx),
                        join_handle: Some(join_handle),
                    });
                    ready_rxs.push(ready_rx);
                }
                Err(err) => {
                    // Drop already-spawned workers cleanly before returning error.
                    let _cleanup = Self {
                        workers,
                        io_backend: ActiveIoBackend::Portable,
                    };
                    return Err(ZulufsError::Io(err));
                }
            }
        }

        let mut first_err: Option<ZulufsError> = None;
        for (worker_id, ready_rx) in ready_rxs.into_iter().enumerate() {
            match ready_rx.await {
                Ok(Ok(info)) => {
                    workers[worker_id].info = info;
                }
                Ok(Err(err)) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
                Err(_) => {
                    if first_err.is_none() {
                        first_err = Some(ZulufsError::Io(std::io::Error::new(
                            std::io::ErrorKind::BrokenPipe,
                            format!("slice worker {worker_id} exited during startup"),
                        )));
                    }
                }
            }
        }

        if let Some(err) = first_err {
            // Shut down and join all spawned workers cleanly before propagating startup failure.
            let _cleanup = Self {
                workers,
                io_backend: ActiveIoBackend::Portable,
            };
            return Err(err);
        }

        let io_backend = workers
            .first()
            .map_or(ActiveIoBackend::Portable, |w| w.info.io_backend);
        Ok(Self {
            workers,
            io_backend,
        })
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.workers.len()
    }

    #[inline]
    pub(crate) fn io_backend(&self) -> ActiveIoBackend {
        self.io_backend
    }

    pub(crate) fn worker_infos(&self) -> Vec<WorkerRuntimeInfo> {
        self.workers.iter().map(|w| w.info.clone()).collect()
    }

    pub(crate) fn total_registered_memlock_bytes(&self) -> usize {
        self.workers
            .iter()
            .map(|w| w.info.registered_memlock_bytes)
            .sum()
    }

    /// Enqueues an async job onto pinned worker `worker_id`'s `LocalSet` without waiting for
    /// completion (used for concurrent fan-out probes across all `W` workers).
    pub(crate) fn send_job<F, Fut>(&self, worker_id: usize, f: F) -> Result<()>
    where
        F: FnOnce(Rc<WorkerLocalContext<K>>) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        let worker = self.workers.get(worker_id).ok_or_else(|| {
            ZulufsError::InvalidArgument(format!("worker_id {worker_id} out of range"))
        })?;
        let tx = worker.tx.as_ref().ok_or_else(|| {
            ZulufsError::Io(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                format!("slice worker {worker_id} has shut down"),
            ))
        })?;
        let task: LocalWorkerTask<K> = Box::new(move |ctx| Box::pin(f(ctx)));
        tx.send(task).map_err(|_| {
            ZulufsError::Io(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                format!("slice worker {worker_id} channel closed"),
            ))
        })
    }

    /// Dispatches an async operation exclusively onto pinned worker `worker_id`'s `LocalSet`
    /// and awaits its result.
    ///
    /// Dropping the returned future closes the response oneshot channel, which cancels the
    /// worker-side future promptly at its next poll point.
    pub(crate) async fn dispatch<R, F, Fut>(&self, worker_id: usize, f: F) -> Result<R>
    where
        R: Send + 'static,
        F: FnOnce(Rc<WorkerLocalContext<K>>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<R>> + 'static,
    {
        let worker = self.workers.get(worker_id).ok_or_else(|| {
            ZulufsError::InvalidArgument(format!("worker_id {worker_id} out of range"))
        })?;
        let tx = worker.tx.as_ref().ok_or_else(|| {
            ZulufsError::Io(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                format!("slice worker {worker_id} has shut down"),
            ))
        })?;

        let (mut resp_tx, resp_rx) = oneshot::channel();
        let task: LocalWorkerTask<K> = Box::new(move |ctx| {
            Box::pin(async move {
                if resp_tx.is_closed() {
                    return;
                }
                tokio::select! {
                    biased;
                    _ = resp_tx.closed() => {}
                    res = f(ctx) => {
                        let _ = resp_tx.send(res);
                    }
                }
            })
        });
        tx.send(task).map_err(|_| {
            ZulufsError::Io(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                format!("slice worker {worker_id} channel closed"),
            ))
        })?;
        resp_rx.await.map_err(|_| {
            ZulufsError::Io(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                format!("slice worker {worker_id} dropped task before completion"),
            ))
        })?
    }
}

impl<K: KvEngine> Drop for SliceWorkerPool<K> {
    fn drop(&mut self) {
        // Close all channels FIRST so all `W` pinned worker threads drain and exit in parallel.
        for worker in &mut self.workers {
            drop(worker.tx.take());
        }
        for worker in &mut self.workers {
            if let Some(handle) = worker.join_handle.take() {
                let _ = handle.join();
            }
        }
    }
}

fn worker_thread_main<K: KvEngine>(
    worker_id: usize,
    shared: Arc<TargetShared<K>>,
    driver_plan: WorkerDriverPlan,
    zero_warmer: ProgressiveZeroWarmer,
    assigned_slices: Vec<(Arc<SliceHandle>, SliceState)>,
    mut rx: mpsc::UnboundedReceiver<LocalWorkerTask<K>>,
    ready_tx: oneshot::Sender<Result<WorkerRuntimeInfo>>,
) {
    let pinned_core_id = pin_worker_thread_best_effort(worker_id);

    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            let _ = ready_tx.send(Err(ZulufsError::Io(err)));
            return;
        }
    };

    let worker_pool = if shared.pool.partition_count() == shared.config.workers
        && shared.pool.partition_count() > 1
        && shared.pool.bound_partition().is_none()
    {
        match shared.pool.partition_handle(worker_id) {
            Ok(p) => p,
            Err(err) => {
                let _ = ready_tx.send(Err(err));
                return;
            }
        }
    } else {
        shared.pool.clone()
    };

    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async move {
        #[cfg(all(target_os = "linux", feature = "linux-uring"))]
        let mut uring_shutdown: Option<(oneshot::Sender<()>, tokio::task::JoinHandle<()>)> = None;

        let (driver, io_backend, registered_memlock_bytes, registered_iovec_count) =
            match driver_plan {
                #[cfg(all(target_os = "linux", feature = "linux-uring"))]
                WorkerDriverPlan::LinuxUring {
                    ring_entries,
                    total_memlock_bytes,
                    workers,
                } => {
                    let cfg = zulufs_io::UringDriverConfig {
                        ring_entries,
                        core_id: pinned_core_id,
                        ..zulufs_io::UringDriverConfig::default()
                    };
                    match zulufs_io::create_local_uring_diagnosed(
                        &worker_pool,
                        cfg,
                        total_memlock_bytes,
                        workers,
                    ) {
                        Ok((local_drv, reactor)) => {
                            let reg_bytes = local_drv.registered_bytes();
                            let reg_iovs = local_drv.registered_iovec_count();
                            let (stop_tx, stop_rx) = oneshot::channel();
                            let handle =
                                tokio::task::spawn_local(reactor.run_until_shutdown(stop_rx));
                            uring_shutdown = Some((stop_tx, handle));
                            (
                                IoDriver::LocalLinuxUring(local_drv),
                                ActiveIoBackend::LinuxUringFixedBuffers,
                                reg_bytes,
                                reg_iovs,
                            )
                        }
                        Err(err) => {
                            let _ = ready_tx.send(Err(err));
                            return;
                        }
                    }
                }
                WorkerDriverPlan::Shared(driver) => {
                    let backend = if driver.is_uring() {
                        ActiveIoBackend::LinuxUringFixedBuffers
                    } else {
                        ActiveIoBackend::Portable
                    };
                    let (reg_bytes, reg_iovs) = if worker_id == 0 {
                        driver
                            .registered_pool()
                            .map(|p| (p.registered_bytes(), p.registered_iovecs().len()))
                            .unwrap_or((0, 0))
                    } else {
                        (0, 0)
                    };
                    (driver, backend, reg_bytes, reg_iovs)
                }
            };

        let mut slices = HashMap::with_capacity(assigned_slices.len());
        let mut owned_slice_ids = Vec::with_capacity(assigned_slices.len());
        for (handle, state) in assigned_slices {
            let sid = handle.slice_id;
            owned_slice_ids.push(sid);
            slices.insert(sid, Rc::new(LocalSlice::new(handle, state)));
        }

        let info = WorkerRuntimeInfo {
            worker_id,
            pinned_core_id,
            owned_slices: owned_slice_ids.clone(),
            registered_memlock_bytes,
            registered_iovec_count,
            io_backend,
        };

        let ctx = Rc::new(WorkerLocalContext {
            worker_id,
            pinned_core_id,
            io_backend,
            env: WorkerIoEnv {
                target: shared,
                driver,
                pool: worker_pool,
            },
            slices,
            owned_slice_ids,
            zero_warmer,
        });

        let _ = ready_tx.send(Ok(info));

        let active_jobs = Rc::new(Cell::new(0usize));
        let drain_notify = Rc::new(Notify::new());

        while let Some(job) = rx.recv().await {
            active_jobs.set(active_jobs.get() + 1);
            let ctx_c = Rc::clone(&ctx);
            let active_c = Rc::clone(&active_jobs);
            let notify_c = Rc::clone(&drain_notify);
            tokio::task::spawn_local(async move {
                struct ActiveJobGuard {
                    active: Rc<Cell<usize>>,
                    notify: Rc<Notify>,
                }
                impl Drop for ActiveJobGuard {
                    fn drop(&mut self) {
                        let next = self.active.get().saturating_sub(1);
                        self.active.set(next);
                        if next == 0 {
                            self.notify.notify_waiters();
                        }
                    }
                }
                let _guard = ActiveJobGuard {
                    active: active_c,
                    notify: notify_c,
                };
                job(ctx_c).await;
            });
        }

        while active_jobs.get() > 0 {
            drain_notify.notified().await;
        }

        // Release all open `SegmentFile`s / `DirectFile`s owned by this worker BEFORE stopping
        // its local `io_uring` reactor so buffer unregistration happens cleanly.
        drop(ctx);

        #[cfg(all(target_os = "linux", feature = "linux-uring"))]
        if let Some((stop_tx, reactor_handle)) = uring_shutdown {
            let _ = stop_tx.send(());
            let _ = reactor_handle.await;
        }
    });
}
