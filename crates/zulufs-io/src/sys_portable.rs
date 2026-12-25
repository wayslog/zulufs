//! Portable bounded-thread-pool `pread`/`pwrite` async I/O driver operating directly on
//! [`FixedBufMut`] and [`FixedBufSlice`] aligned memory with zero extra copies.

use std::collections::VecDeque;
use std::fs::File;
use std::os::unix::io::AsRawFd;
use std::sync::Arc;
use std::thread::JoinHandle;

use parking_lot::{Condvar, Mutex};
use zulufs_common::{Result, ZulufsError};

use crate::buffer_pool::{FixedBufMut, FixedBufSlice};
use crate::core_affinity::available_cores;
use crate::driver::{IoCompletion, ReadFixedFuture, SyncDataFuture, WriteFixedFuture};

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
        buf: FixedBufMut,
        len: usize,
        completion: Arc<IoCompletion<(FixedBufMut, Result<usize>)>>,
    },
    Write {
        file: Arc<File>,
        file_offset: u64,
        buf: FixedBufSlice,
        len: usize,
        completion: Arc<IoCompletion<Result<()>>>,
    },
    SyncData {
        file: Arc<File>,
        completion: Arc<IoCompletion<Result<()>>>,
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
}

impl PortableQueueShared {
    fn enqueue(&self, task: IoTask) {
        let mut q = self.queue.lock();
        while q.tasks.len() >= self.capacity {
            self.not_full.wait(&mut q);
        }
        q.tasks.push_back(task);
        self.not_empty.notify_one();
    }
}

/// Outer lifecycle handle owned exclusively by [`PortableIoDriver`] clones.
///
/// When the last [`PortableIoDriver`] drops, `Drop` signals `shutdown = true`, wakes all workers,
/// and synchronously joins every worker thread.
struct PortableDriverHandle {
    shared: Arc<PortableQueueShared>,
    workers: Vec<JoinHandle<()>>,
}

impl Drop for PortableDriverHandle {
    fn drop(&mut self) {
        {
            let mut q = self.shared.queue.lock();
            q.shutdown = true;
            self.shared.not_empty.notify_all();
            self.shared.not_full.notify_all();
        }
        for handle in std::mem::take(&mut self.workers) {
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
        });

        let mut workers = Vec::with_capacity(config.num_threads);
        for worker_idx in 0..config.num_threads {
            let worker_shared = Arc::clone(&shared);
            let spawn_res = std::thread::Builder::new()
                .name(format!("zulufs-io-{worker_idx}"))
                .spawn(move || worker_loop(worker_shared));
            match spawn_res {
                Ok(handle) => workers.push(handle),
                Err(err) => {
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
            handle: Arc::new(PortableDriverHandle { shared, workers }),
        })
    }

    pub(crate) fn submit_read(
        &self,
        file: Arc<File>,
        file_offset: u64,
        buf: FixedBufMut,
        len: usize,
    ) -> ReadFixedFuture {
        let completion = IoCompletion::new();
        self.handle.shared.enqueue(IoTask::Read {
            file,
            file_offset,
            buf,
            len,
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
        let completion = IoCompletion::new();
        self.handle.shared.enqueue(IoTask::Write {
            file,
            file_offset,
            buf,
            len,
            completion: Arc::clone(&completion),
        });
        WriteFixedFuture::pending(completion)
    }

    pub(crate) fn submit_sync(&self, file: Arc<File>) -> SyncDataFuture {
        let completion = IoCompletion::new();
        self.handle.shared.enqueue(IoTask::SyncData {
            file,
            completion: Arc::clone(&completion),
        });
        SyncDataFuture::pending(completion)
    }
}

fn worker_loop(shared: Arc<PortableQueueShared>) {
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
                mut buf,
                len,
                completion,
            } => {
                let res = pread_exact_or_eof(&file, &mut buf, len, file_offset);
                completion.complete((buf, res));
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

fn pread_exact_or_eof(
    file: &File,
    buf: &mut FixedBufMut,
    len: usize,
    file_offset: u64,
) -> Result<usize> {
    let fd = file.as_raw_fd();
    let ptr = buf.as_mut_ptr();
    let mut done = 0usize;
    while done < len {
        let off = i64::try_from(file_offset.saturating_add(done as u64)).map_err(|_| {
            ZulufsError::InvalidArgument("file offset exceeds libc::off_t range".into())
        })?;
        // SAFETY: `buf` is exclusively owned by this worker for the full `pread` duration and
        // `len <= buf.capacity()`, so `ptr.add(done)` and `len - done` stay strictly in bounds.
        let rc = unsafe {
            libc::pread(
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

        let shared_weak = Arc::downgrade(&portable.handle.shared);
        let handle_weak = Arc::downgrade(&portable.handle);

        let driver = IoDriver::Portable(portable);
        let file = driver.open_segment(&path, 8192, false).unwrap();

        let mut buf = pool
            .alloc(HopChannel::ClientHop1, BufClass::Size16K)
            .unwrap();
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
