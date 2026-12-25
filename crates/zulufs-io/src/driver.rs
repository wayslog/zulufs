//! Unified async `DirectFile` and `IoDriver` abstraction over Linux `io_uring` (`FixedBuffers`)
//! and the portable bounded-pool `pread`/`pwrite` backend.

use std::fs::{File, OpenOptions};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, Waker};

use parking_lot::{Condvar, Mutex};
use zulufs_common::{Result, ZulufsError};

use crate::buffer_pool::{FixedBufMut, FixedBufSlice};
use crate::sys_portable::{PortableDriverConfig, PortableIoDriver};

#[cfg(all(target_os = "linux", feature = "linux-uring"))]
use crate::buffer_pool::AlignedBufferPool;
#[cfg(all(target_os = "linux", feature = "linux-uring"))]
use crate::sys_linux_uring::{UringDriverConfig, UringIoDriver};

/// Send-safe wrapper around a raw mutable buffer pointer used for zero-copy in-flight reads.
///
/// Lifetime and exclusivity are guaranteed by [`ReadFixedFuture`], which holds `&'a mut FixedBufMut`
/// and blocks in `Drop` if cancelled before the worker completes.
#[derive(Clone, Copy)]
pub(crate) struct SendMutPtr(pub(crate) *mut u8);

// SAFETY: Ownership/exclusivity of the target memory range is enforced by `ReadFixedFuture`'s
// mutable borrow of `FixedBufMut` plus completion synchronization on cancellation.
unsafe impl Send for SendMutPtr {}

struct CompletionState<T> {
    result: Option<Result<T>>,
    waker: Option<Waker>,
    done: bool,
}

/// Shared synchronization slot connecting an async I/O future with its background execution unit.
pub(crate) struct IoCompletion<T> {
    state: Mutex<CompletionState<T>>,
    done_cv: Condvar,
}

impl<T> IoCompletion<T> {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(CompletionState {
                result: None,
                waker: None,
                done: false,
            }),
            done_cv: Condvar::new(),
        })
    }

    pub(crate) fn complete(&self, res: Result<T>) {
        let waker = {
            let mut st = self.state.lock();
            st.result = Some(res);
            st.done = true;
            self.done_cv.notify_all();
            st.waker.take()
        };
        if let Some(w) = waker {
            w.wake();
        }
    }

    pub(crate) fn poll(&self, cx: &mut Context<'_>) -> Poll<Result<T>> {
        let mut st = self.state.lock();
        if let Some(res) = st.result.take() {
            Poll::Ready(res)
        } else {
            st.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }

    pub(crate) fn wait_until_done(&self) {
        let mut st = self.state.lock();
        while !st.done {
            self.done_cv.wait(&mut st);
        }
    }
}

/// Cancellation-safe zero-copy read future returned by [`DirectFile::read_fixed`].
///
/// If dropped before completion, waits synchronously for the in-flight kernel/worker write to
/// finish before releasing `&'a mut FixedBufMut`, preventing DMA/worker use-after-free.
pub struct ReadFixedFuture<'a> {
    _buf: &'a mut FixedBufMut,
    completion: Option<Arc<IoCompletion<usize>>>,
    immediate: Option<Result<usize>>,
}

impl<'a> ReadFixedFuture<'a> {
    pub(crate) fn ready(buf: &'a mut FixedBufMut, res: Result<usize>) -> Self {
        Self {
            _buf: buf,
            completion: None,
            immediate: Some(res),
        }
    }

    pub(crate) fn pending(buf: &'a mut FixedBufMut, completion: Arc<IoCompletion<usize>>) -> Self {
        Self {
            _buf: buf,
            completion: Some(completion),
            immediate: None,
        }
    }
}

impl Future for ReadFixedFuture<'_> {
    type Output = Result<usize>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if let Some(res) = this.immediate.take() {
            return Poll::Ready(res);
        }
        let comp = this
            .completion
            .as_ref()
            .expect("ReadFixedFuture polled after completion");
        match comp.poll(cx) {
            Poll::Ready(res) => {
                this.completion = None;
                Poll::Ready(res)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for ReadFixedFuture<'_> {
    fn drop(&mut self) {
        if let Some(comp) = self.completion.take() {
            comp.wait_until_done();
        }
    }
}

/// Zero-copy write future returned by [`DirectFile::write_fixed`].
///
/// The underlying [`FixedBufSlice`] is cloned (incrementing `dma_pins`) into the I/O backend so
/// the buffer remains pinned until the write finishes even if this future is dropped early.
pub struct WriteFixedFuture {
    completion: Option<Arc<IoCompletion<()>>>,
    immediate: Option<Result<()>>,
}

impl WriteFixedFuture {
    pub(crate) fn ready(res: Result<()>) -> Self {
        Self {
            completion: None,
            immediate: Some(res),
        }
    }

    pub(crate) fn pending(completion: Arc<IoCompletion<()>>) -> Self {
        Self {
            completion: Some(completion),
            immediate: None,
        }
    }
}

impl Future for WriteFixedFuture {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if let Some(res) = this.immediate.take() {
            return Poll::Ready(res);
        }
        let comp = this
            .completion
            .as_ref()
            .expect("WriteFixedFuture polled after completion");
        match comp.poll(cx) {
            Poll::Ready(res) => {
                this.completion = None;
                Poll::Ready(res)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Async data-sync future returned by [`DirectFile::sync_data`].
pub struct SyncDataFuture {
    completion: Option<Arc<IoCompletion<()>>>,
    immediate: Option<Result<()>>,
}

impl SyncDataFuture {
    pub(crate) fn ready(res: Result<()>) -> Self {
        Self {
            completion: None,
            immediate: Some(res),
        }
    }

    pub(crate) fn pending(completion: Arc<IoCompletion<()>>) -> Self {
        Self {
            completion: Some(completion),
            immediate: None,
        }
    }
}

impl Future for SyncDataFuture {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if let Some(res) = this.immediate.take() {
            return Poll::Ready(res);
        }
        let comp = this
            .completion
            .as_ref()
            .expect("SyncDataFuture polled after completion");
        match comp.poll(cx) {
            Poll::Ready(res) => {
                this.completion = None;
                Poll::Ready(res)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Unified async I/O driver dispatching to either the portable bounded-pool backend or Linux
/// `io_uring` `FixedBuffers` backend.
#[derive(Clone)]
pub enum IoDriver {
    Portable(PortableIoDriver),
    #[cfg(all(target_os = "linux", feature = "linux-uring"))]
    LinuxUring(UringIoDriver),
}

impl IoDriver {
    /// Creates a new portable bounded-thread-pool `pread`/`pwrite` driver.
    pub fn new_portable(config: PortableDriverConfig) -> Result<Self> {
        Ok(Self::Portable(PortableIoDriver::new(config)?))
    }

    /// Creates a new portable driver with default thread count and queue depth.
    pub fn with_default_portable() -> Result<Self> {
        Self::new_portable(PortableDriverConfig::default())
    }

    /// Creates a Linux `io_uring` driver registering all `SuperRegion` `iovec`s of `pool`.
    #[cfg(all(target_os = "linux", feature = "linux-uring"))]
    pub fn new_uring(pool: &AlignedBufferPool, config: UringDriverConfig) -> Result<Self> {
        Ok(Self::LinuxUring(UringIoDriver::new(pool, config)?))
    }

    /// Opens or lazily creates a segment file bound to this [`IoDriver`].
    pub fn open_segment(
        &self,
        path: &Path,
        size_bytes: u64,
        direct_io: bool,
    ) -> Result<DirectFile> {
        DirectFile::open_segment_with_driver(self.clone(), path, size_bytes, direct_io)
    }
}

impl std::fmt::Debug for IoDriver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Portable(_) => f.write_str("IoDriver::Portable"),
            #[cfg(all(target_os = "linux", feature = "linux-uring"))]
            Self::LinuxUring(_) => f.write_str("IoDriver::LinuxUring"),
        }
    }
}

static DEFAULT_PORTABLE_DRIVER: OnceLock<IoDriver> = OnceLock::new();

fn default_driver() -> Result<IoDriver> {
    if let Some(driver) = DEFAULT_PORTABLE_DRIVER.get() {
        return Ok(driver.clone());
    }
    let created = IoDriver::with_default_portable()?;
    let _ = DEFAULT_PORTABLE_DRIVER.set(created.clone());
    Ok(DEFAULT_PORTABLE_DRIVER
        .get()
        .cloned()
        .unwrap_or(created))
}

/// Opens or lazily creates a contiguous segment file with optional direct I/O flags.
///
/// - On Linux with `direct_io == true`, sets `O_DIRECT`.
/// - On macOS with `direct_io == true`, applies `fcntl(fd, F_NOCACHE, 1)`.
/// - Lazily extends the file with `set_len` if `size_bytes > current_len` and never punches holes.
pub(crate) fn open_segment_file(
    path: &Path,
    size_bytes: u64,
    direct_io: bool,
) -> Result<Arc<File>> {
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create(true);

    #[cfg(target_os = "linux")]
    if direct_io {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_DIRECT);
    }

    let file = opts.open(path)?;

    #[cfg(target_os = "macos")]
    if direct_io {
        use std::os::unix::io::AsRawFd;
        // SAFETY: `file.as_raw_fd()` is a live, open file descriptor; `F_NOCACHE` accepts an
        // integer flag (`1` enables bypassing the unified buffer cache on macOS).
        let rc = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_NOCACHE, 1) };
        if rc == -1 {
            return Err(ZulufsError::Io(std::io::Error::last_os_error()));
        }
    }

    let current_len = file.metadata()?.len();
    if size_bytes > current_len {
        file.set_len(size_bytes)?;
    }

    Ok(Arc::new(file))
}

/// Async direct-I/O segment file handle operating zero-copy on [`FixedBufMut`] / [`FixedBufSlice`].
#[derive(Clone)]
pub struct DirectFile {
    file: Arc<File>,
    driver: IoDriver,
    path: PathBuf,
    direct_io: bool,
}

impl DirectFile {
    /// Opens or lazily creates a segment file using the shared default bounded [`IoDriver`].
    ///
    /// Sets `O_DIRECT` on Linux (`F_NOCACHE` on macOS) when `direct_io` is `true`, and extends
    /// the file lazily to `size_bytes` without hole punching.
    pub fn open_segment(path: &Path, size_bytes: u64, direct_io: bool) -> Result<Self> {
        let driver = default_driver()?;
        Self::open_segment_with_driver(driver, path, size_bytes, direct_io)
    }

    /// Opens or lazily creates a segment file bound to an explicit [`IoDriver`] (for example,
    /// a Linux `UringIoDriver` registered against a specific [`crate::AlignedBufferPool`]).
    pub fn open_segment_with_driver(
        driver: IoDriver,
        path: &Path,
        size_bytes: u64,
        direct_io: bool,
    ) -> Result<Self> {
        let file = open_segment_file(path, size_bytes, direct_io)?;
        Ok(Self {
            file,
            driver,
            path: path.to_path_buf(),
            direct_io,
        })
    }

    /// Reads up to `len` bytes from `file_offset` directly into aligned `buf` with zero copies.
    pub fn read_fixed<'a>(
        &'a self,
        file_offset: u64,
        buf: &'a mut FixedBufMut,
        len: usize,
    ) -> ReadFixedFuture<'a> {
        if len > buf.capacity() {
            return ReadFixedFuture::ready(
                buf,
                Err(ZulufsError::InvalidArgument(format!(
                    "read_fixed len {len} exceeds buffer capacity {}",
                    buf.capacity()
                ))),
            );
        }
        if len == 0 {
            return ReadFixedFuture::ready(buf, Ok(0));
        }

        match &self.driver {
            IoDriver::Portable(drv) => {
                drv.submit_read(Arc::clone(&self.file), file_offset, buf, len)
            }
            #[cfg(all(target_os = "linux", feature = "linux-uring"))]
            IoDriver::LinuxUring(drv) => {
                drv.submit_read(Arc::clone(&self.file), file_offset, buf, len)
            }
        }
    }

    /// Writes exactly `len` bytes from DMA-pinned `buf` to `file_offset` with zero copies.
    pub fn write_fixed(
        &self,
        file_offset: u64,
        buf: &FixedBufSlice,
        len: usize,
    ) -> WriteFixedFuture {
        if len > buf.len() {
            return WriteFixedFuture::ready(Err(ZulufsError::InvalidArgument(format!(
                "write_fixed len {len} exceeds slice len {}",
                buf.len()
            ))));
        }
        if len == 0 {
            return WriteFixedFuture::ready(Ok(()));
        }

        match &self.driver {
            IoDriver::Portable(drv) => {
                drv.submit_write(Arc::clone(&self.file), file_offset, buf.clone(), len)
            }
            #[cfg(all(target_os = "linux", feature = "linux-uring"))]
            IoDriver::LinuxUring(drv) => {
                drv.submit_write(Arc::clone(&self.file), file_offset, buf.clone(), len)
            }
        }
    }

    /// Flushes dirty file data to durable media (`fdatasync` on Linux, `fsync` on macOS).
    pub fn sync_data(&self) -> SyncDataFuture {
        match &self.driver {
            IoDriver::Portable(drv) => drv.submit_sync(Arc::clone(&self.file)),
            #[cfg(all(target_os = "linux", feature = "linux-uring"))]
            IoDriver::LinuxUring(drv) => drv.submit_sync(Arc::clone(&self.file)),
        }
    }

    /// Returns the current logical length of the segment file in bytes.
    pub fn file_len(&self) -> Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    /// Returns whether this handle was opened with direct I/O (`O_DIRECT` / `F_NOCACHE`).
    #[inline]
    pub fn is_direct_io(&self) -> bool {
        self.direct_io
    }

    /// Returns the filesystem path of this segment file.
    #[inline]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl std::fmt::Debug for DirectFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DirectFile")
            .field("path", &self.path)
            .field("direct_io", &self.direct_io)
            .field("driver", &self.driver)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;
    use crate::buffer_pool::{AlignedBufferPool, BufClass, BufferPoolConfig, HopChannel};

    #[tokio::test]
    async fn direct_file_aligned_read_write_sync_round_trip() {
        let dir = tempdir().expect("tempdir");
        let seg_path = dir.path().join("seg_0001.dat");
        let seg_size = 8 * 1024 * 1024u64; // 8 MiB segment

        let pool = AlignedBufferPool::new(BufferPoolConfig {
            super_region_bytes: 16 * 1024 * 1024,
            super_region_count: 1,
            num_cores: 2,
            quotas: None,
        })
        .expect("create pool");

        let file = DirectFile::open_segment(&seg_path, seg_size, true).expect("open segment");
        assert!(file.is_direct_io());
        assert_eq!(file.file_len().expect("file_len"), seg_size);

        // 1. Write and read back at 4 KiB offset using a 16 KiB aligned buffer.
        let mut wbuf_4k = pool.alloc(HopChannel::ClientHop1, BufClass::Size16K).unwrap();
        for (i, byte) in wbuf_4k[..4096].iter_mut().enumerate() {
            *byte = ((i * 31 + 7) & 0xFF) as u8;
        }
        let wslice_4k = wbuf_4k.freeze_len(4096).unwrap();
        file.write_fixed(4096, &wslice_4k, 4096)
            .await
            .expect("write_fixed at 4 KiB offset");

        // 2. Write and read back a full 2 MiB sub-block at 2 MiB offset.
        let mut wbuf_2m = pool.alloc(HopChannel::ChainHop2, BufClass::Size2M).unwrap();
        for (i, byte) in wbuf_2m.iter_mut().enumerate() {
            *byte = ((i * 17 + 0x5A) & 0xFF) as u8;
        }
        let wslice_2m = wbuf_2m.freeze();
        file.write_fixed(2 * 1024 * 1024, &wslice_2m, 2 * 1024 * 1024)
            .await
            .expect("write_fixed at 2 MiB offset");

        file.sync_data().await.expect("sync_data");

        // Read back the 4 KiB block.
        let mut rbuf_4k = pool.alloc(HopChannel::ReadStaging, BufClass::Size16K).unwrap();
        let n4k = file
            .read_fixed(4096, &mut rbuf_4k, 4096)
            .await
            .expect("read_fixed 4 KiB");
        assert_eq!(n4k, 4096);
        assert_eq!(&rbuf_4k[..4096], &wslice_4k[..4096]);

        // Read back the 2 MiB block.
        let mut rbuf_2m = pool.alloc(HopChannel::TailHop3, BufClass::Size2M).unwrap();
        let n2m = file
            .read_fixed(2 * 1024 * 1024, &mut rbuf_2m, 2 * 1024 * 1024)
            .await
            .expect("read_fixed 2 MiB");
        assert_eq!(n2m, 2 * 1024 * 1024);
        assert_eq!(&rbuf_2m[..], &wslice_2m[..]);

        // Re-opening existing segment with smaller requested size preserves existing length.
        let reopened = DirectFile::open_segment(&seg_path, 0, true).expect("reopen segment");
        assert_eq!(reopened.file_len().unwrap(), seg_size);
    }

    #[tokio::test]
    async fn direct_file_validates_buffer_bounds_and_handles_zero_len() {
        let dir = tempdir().expect("tempdir");
        let seg_path = dir.path().join("seg_bounds.dat");

        let pool = AlignedBufferPool::new(BufferPoolConfig {
            super_region_bytes: 10 * 1024 * 1024,
            super_region_count: 1,
            num_cores: 1,
            quotas: None,
        })
        .unwrap();

        let file = DirectFile::open_segment(&seg_path, 65536, false).unwrap();
        let mut rbuf = pool.alloc(HopChannel::ReadStaging, BufClass::Size16K).unwrap();

        assert_eq!(file.read_fixed(0, &mut rbuf, 0).await.unwrap(), 0);
        let err = file
            .read_fixed(0, &mut rbuf, 32 * 1024)
            .await
            .expect_err("read beyond capacity must error");
        assert!(matches!(err, ZulufsError::InvalidArgument(_)));

        let wslice = rbuf.freeze_len(4096).unwrap();
        file.write_fixed(0, &wslice, 0).await.unwrap();
        let err = file
            .write_fixed(0, &wslice, 8192)
            .await
            .expect_err("write beyond slice len must error");
        assert!(matches!(err, ZulufsError::InvalidArgument(_)));
    }

    #[tokio::test]
    async fn direct_file_concurrent_writes_and_cancelled_read_future_safety() {
        let dir = tempdir().expect("tempdir");
        let seg_path = dir.path().join("seg_concurrent.dat");
        let driver = IoDriver::new_portable(PortableDriverConfig {
            num_threads: 4,
            queue_capacity: 64,
        })
        .expect("create custom portable driver");

        let pool = AlignedBufferPool::new(BufferPoolConfig {
            super_region_bytes: 16 * 1024 * 1024,
            super_region_count: 1,
            num_cores: 2,
            quotas: None,
        })
        .unwrap();

        let file = driver
            .open_segment(&seg_path, 4 * 1024 * 1024, true)
            .expect("open segment via driver");

        // Concurrent aligned writes across 8 disjoint 64 KiB offsets.
        let mut join_set = Vec::new();
        for idx in 0..8usize {
            let f = file.clone();
            let p = pool.clone();
            join_set.push(tokio::spawn(async move {
                let mut buf = p.alloc(HopChannel::ChainHop2, BufClass::Size64K).unwrap();
                buf.fill((idx as u8).wrapping_add(0x21));
                let slice = buf.freeze();
                let off = (idx as u64) * 64 * 1024;
                f.write_fixed(off, &slice, 64 * 1024).await.unwrap();
            }));
        }
        for task in join_set {
            task.await.unwrap();
        }
        file.sync_data().await.unwrap();

        // Read back and verify every block, plus exercise dropping a pending ReadFixedFuture.
        let mut rbuf = pool.alloc(HopChannel::ReadStaging, BufClass::Size64K).unwrap();
        {
            let fut = file.read_fixed(0, &mut rbuf, 64 * 1024);
            // Drop without awaiting: Drop must wait for worker completion before releasing `rbuf`.
            drop(fut);
        }
        // `rbuf` is safely usable immediately after cancelled future dropped.
        for idx in 0..8usize {
            let off = (idx as u64) * 64 * 1024;
            let n = file.read_fixed(off, &mut rbuf, 64 * 1024).await.unwrap();
            assert_eq!(n, 64 * 1024);
            let expected = (idx as u8).wrapping_add(0x21);
            assert!(rbuf.iter().all(|&b| b == expected));
        }
    }
}
