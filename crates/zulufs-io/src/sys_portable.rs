//! Portable bounded-thread-pool `pread`/`pwrite` async I/O driver operating directly on
//! [`FixedBufMut`] and [`FixedBufSlice`] aligned memory with zero extra copies.

use std::collections::VecDeque;
use std::fs::File;
use std::os::unix::io::AsRawFd;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::JoinHandle;

use parking_lot::{Condvar, Mutex};
use zulufs_common::{Result, ZulufsError};

use crate::buffer_pool::{FixedBufMut, FixedBufSlice};
use crate::core_affinity::available_cores;
use crate::driver::{
    IoCompletion, ReadFixedFuture, SendMutPtr, SyncDataFuture, WriteFixedFuture,
};

/// Configuration for [`PortableIoDriver`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PortableDriverConfig {
    /// Fixed number of dedicated OS I/O worker threads (`>= 1`).
    pub num_threads: usize,
    /// Maximum number of queued operations before producers backpressure (`>= 1`).
    pub queue_capacity: usize,
}

impl Default for PortableDriverConfig {
    fn default() -> Self {
        Self {
            num_threads: available_cores().clamp(2, 8),
            queue_capacity: 1024,
        }
    }
}

enum IoTask {
    Read {
        file: Arc<File>,
        file_offset: u64,
        ptr: SendMutPtr,
        len: usize,
        completion: Arc<IoCompletion<usize>>,
    },
    Write {
        file: Arc<File>,
        file_offset: u64,
        buf: FixedBufSlice,
        len: usize,
        completion: Arc<IoCompletion<()>>,
    },
    SyncData {
        file: Arc<File>,
        completion: Arc<IoCompletion<()>>,
    },
}

struct QueueState {
    tasks: VecDeque<IoTask>,
    shutdown: bool,
}

/// Queue state shared between the outer driver handle and worker threads (never owns `JoinHandle`s,
/// preventing `Arc` reference cycles).
struct PortableQueueShared {
    queue: Mutex<QueueState>,
    not_empty: Condvar,
    not_full: Condvar,
    capacity: usize,
    live_workers: AtomicUsize,
}

impl PortableQueueShared {
    fn enqueue(&self, task: IoTask) -> std::result::Result<(), IoTask> {
        let mut q = self.queue.lock();
        while q.tasks.len() >= self.capacity && !q.shutdown {
            self.not_full.wait(&mut q);
        }
        if q.shutdown {
            return Err(task);
        }
        q.tasks.push_back(task);
        self.not_empty.notify_one();
        Ok(())
    }
}

/// Outer lifecycle handle owned exclusively by [`PortableIoDriver`] clones.
///
/// When the last [`PortableIoDriver`] drops, `Drop` signals `shutdown = true`, wakes all workers,
/// and synchronously joins every worker thread.
struct PortableDriverHandle {
    shared: Arc<PortableQueueShared>,
    workers: Mutex<Vec<JoinHandle<()>>>,
}

impl Drop for PortableDriverHandle {
    fn drop(&mut self) {
        {
            let mut q = self.shared.queue.lock();
            q.shutdown = true;
            self.shared.not_empty.notify_all();
            self.shared.not_full.notify_all();
        }
        let handles = std::mem::take(&mut *self.workers.lock());
        for handle in handles {
            let _ = handle.join();
        }
    }
}

/// Dedicated bounded-thread-pool `pread`/`pwrite` driver.
///
/// Uses a fixed pool of `std::thread` workers (never unbounded runtime blocking tasks) operating
/// zero-copy directly against `FixedBufMut` / `FixedBufSlice` pointers.
#[derive(Clone)]
pub struct PortableIoDriver {
    handle: Arc<PortableDriverHandle>,
}

impl PortableIoDriver {
    /// Spawns a bounded pool of I/O worker threads according to `config`.
    pub fn new(config: PortableDriverConfig) -> Result<Self> {
        if config.num_threads == 0 {
            return Err(ZulufsError::InvalidArgument(
                "PortableDriverConfig::num_threads must be >= 1".into(),
            ));
        }
        if config.queue_capacity == 0 {
            return Err(ZulufsError::InvalidArgument(
                "PortableDriverConfig::queue_capacity must be >= 1".into(),
            ));
        }

        let shared = Arc::new(PortableQueueShared {
            queue: Mutex::new(QueueState {
                tasks: VecDeque::with_capacity(config.queue_capacity.min(1024)),
                shutdown: false,
            }),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
            capacity: config.queue_capacity,
            live_workers: AtomicUsize::new(0),
        });

        let mut workers = Vec::with_capacity(config.num_threads);
        for worker_idx in 0..config.num_threads {
            let worker_shared = Arc::clone(&shared);
            worker_shared.live_workers.fetch_add(1, Ordering::AcqRel);
            let spawn_res = std::thread::Builder::new()
                .name(format!("zulufs-io-{worker_idx}"))
                .spawn(move || worker_loop(worker_shared));
            match spawn_res {
                Ok(handle) => workers.push(handle),
                Err(err) => {
                    shared.live_workers.fetch_sub(1, Ordering::AcqRel);
                    // Shut down and join any workers already spawned before returning error.
                    {
                        let mut q = shared.queue.lock();
                        q.shutdown = true;
                        shared.not_empty.notify_all();
                    }
                    for h in workers {
                        let _ = h.join();
                    }
                    return Err(ZulufsError::Io(err));
                }
            }
        }

        Ok(Self {
            handle: Arc::new(PortableDriverHandle {
                shared,
                workers: Mutex::new(workers),
            }),
        })
    }

    /// Returns the number of currently active worker threads in this driver pool.
    #[inline]
    pub fn live_workers(&self) -> usize {
        self.handle.shared.live_workers.load(Ordering::Acquire)
    }

    pub(crate) fn submit_read<'a>(
        &self,
        file: Arc<File>,
        file_offset: u64,
        buf: &'a mut FixedBufMut,
        len: usize,
    ) -> ReadFixedFuture<'a> {
        let completion = IoCompletion::new();
        let ptr = SendMutPtr(buf.as_mut_ptr());
        let task = IoTask::Read {
            file,
            file_offset,
            ptr,
            len,
            completion: Arc::clone(&completion),
        };
        if self.handle.shared.enqueue(task).is_err() {
            return ReadFixedFuture::ready(
                buf,
                Err(ZulufsError::Io(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "portable I/O driver shut down",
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
        let completion = IoCompletion::new();
        let task = IoTask::Write {
            file,
            file_offset,
            buf,
            len,
            completion: Arc::clone(&completion),
        };
        if self.handle.shared.enqueue(task).is_err() {
            return WriteFixedFuture::ready(Err(ZulufsError::Io(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "portable I/O driver shut down",
            ))));
        }
        WriteFixedFuture::pending(completion)
    }

    pub(crate) fn submit_sync(&self, file: Arc<File>) -> SyncDataFuture {
        let completion = IoCompletion::new();
        let task = IoTask::SyncData {
            file,
            completion: Arc::clone(&completion),
        };
        if self.handle.shared.enqueue(task).is_err() {
            return SyncDataFuture::ready(Err(ZulufsError::Io(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "portable I/O driver shut down",
            ))));
        }
        SyncDataFuture::pending(completion)
    }
}

struct WorkerExitGuard {
    shared: Arc<PortableQueueShared>,
}

impl Drop for WorkerExitGuard {
    fn drop(&mut self) {
        self.shared.live_workers.fetch_sub(1, Ordering::AcqRel);
    }
}

fn worker_loop(shared: Arc<PortableQueueShared>) {
    let _exit_guard = WorkerExitGuard {
        shared: Arc::clone(&shared),
    };
    loop {
        let task = {
            let mut q = shared.queue.lock();
            while q.tasks.is_empty() && !q.shutdown {
                shared.not_empty.wait(&mut q);
            }
            if let Some(t) = q.tasks.pop_front() {
                shared.not_full.notify_one();
                t
            } else {
                // `tasks` is empty and `shutdown == true`.
                return;
            }
        };

        match task {
            IoTask::Read {
                file,
                file_offset,
                ptr,
                len,
                completion,
            } => {
                let res = pread_exact_or_eof(&file, ptr, len, file_offset);
                completion.complete(res);
            }
            IoTask::Write {
                file,
                file_offset,
                buf,
                len,
                completion,
            } => {
                let res = pwrite_all(&file, buf.as_ptr(), len, file_offset);
                // `buf` stays alive (DMA-pinned) through `pwrite_all`, then drops here.
                drop(buf);
                completion.complete(res);
            }
            IoTask::SyncData { file, completion } => {
                let res = sync_data_fd(&file);
                completion.complete(res);
            }
        }
    }
}

fn pread_exact_or_eof(file: &File, ptr: SendMutPtr, len: usize, file_offset: u64) -> Result<usize> {
    let fd = file.as_raw_fd();
    let mut done = 0usize;
    while done < len {
        let off = i64::try_from(file_offset.saturating_add(done as u64)).map_err(|_| {
            ZulufsError::InvalidArgument("file offset exceeds libc::off_t range".into())
        })?;
        // SAFETY: `ptr.0` points to a valid exclusive `FixedBufMut` allocation of at least `len`
        // bytes whose borrow is held alive by `ReadFixedFuture` until `completion.complete(...)`
        // runs; `done < len` guarantees `ptr.0.add(done)` and `len - done` stay in bounds.
        let rc = unsafe {
            libc::pread(
                fd,
                ptr.0.add(done).cast::<libc::c_void>(),
                len - done,
                off as libc::off_t,
            )
        };
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(ZulufsError::Io(err));
        }
        if rc == 0 {
            break;
        }
        done += rc as usize;
    }
    Ok(done)
}

fn pwrite_all(file: &File, ptr: *const u8, len: usize, file_offset: u64) -> Result<()> {
    let fd = file.as_raw_fd();
    let mut done = 0usize;
    while done < len {
        let off = i64::try_from(file_offset.saturating_add(done as u64)).map_err(|_| {
            ZulufsError::InvalidArgument("file offset exceeds libc::off_t range".into())
        })?;
        // SAFETY: `ptr` points to a DMA-pinned `FixedBufSlice` of at least `len` bytes held alive
        // for the full duration of `pwrite_all`; `done < len` keeps pointer and length in bounds.
        let rc = unsafe {
            libc::pwrite(
                fd,
                ptr.add(done).cast::<libc::c_void>(),
                len - done,
                off as libc::off_t,
            )
        };
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(ZulufsError::Io(err));
        }
        if rc == 0 {
            return Err(ZulufsError::Io(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "pwrite returned 0 bytes",
            )));
        }
        done += rc as usize;
    }
    Ok(())
}

fn sync_data_fd(file: &File) -> Result<()> {
    let fd = file.as_raw_fd();
    loop {
        #[cfg(target_os = "linux")]
        // SAFETY: `fd` is a valid open file descriptor borrowed from `Arc<File>`.
        let rc = unsafe { libc::fdatasync(fd) };

        #[cfg(not(target_os = "linux"))]
        // SAFETY: `fd` is a valid open file descriptor borrowed from `Arc<File>`.
        let rc = unsafe { libc::fsync(fd) };

        if rc == 0 {
            return Ok(());
        }
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        return Err(ZulufsError::Io(err));
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;
    use crate::buffer_pool::{AlignedBufferPool, BufClass, BufferPoolConfig, HopChannel};
    use crate::driver::IoDriver;

    #[tokio::test]
    async fn portable_driver_shuts_down_and_joins_all_workers_cleanly_on_drop() {
        let dir = tempdir().expect("tempdir");
        let path = dir.path().join("teardown.dat");

        let pool = AlignedBufferPool::new(BufferPoolConfig {
            super_region_bytes: 10 * 1024 * 1024,
            super_region_count: 1,
            num_cores: 1,
            quotas: None,
        })
        .unwrap();

        let portable = PortableIoDriver::new(PortableDriverConfig {
            num_threads: 3,
            queue_capacity: 16,
        })
        .expect("spawn portable driver");
        assert_eq!(portable.live_workers(), 3);

        let shared_weak = Arc::downgrade(&portable.handle.shared);
        let handle_weak = Arc::downgrade(&portable.handle);

        let driver = IoDriver::Portable(portable);
        let file = driver.open_segment(&path, 8192, false).unwrap();

        let mut buf = pool.alloc(HopChannel::ClientHop1, BufClass::Size16K).unwrap();
        buf[..4096].fill(0xCD);
        let slice = buf.freeze_len(4096).unwrap();
        file.write_fixed(0, &slice, 4096).await.unwrap();
        file.sync_data().await.unwrap();

        // Drop file and driver -> `PortableDriverHandle::drop` must signal shutdown,
        // join all 3 worker threads, and release `PortableQueueShared` with zero Arc cycle!
        drop(file);
        drop(driver);

        assert!(
            handle_weak.upgrade().is_none(),
            "PortableDriverHandle leaked via Arc cycle"
        );
        assert!(
            shared_weak.upgrade().is_none(),
            "PortableQueueShared leaked: worker threads did not exit on Drop"
        );
    }
}
