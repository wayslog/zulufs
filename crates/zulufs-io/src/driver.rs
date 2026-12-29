//! Unified async `DirectFile` and `IoDriver` abstraction over Linux `io_uring` (`FixedBuffers`)
//! and the portable bounded-pool `pread`/`pwrite` backend.

use std::fs::{File, OpenOptions};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, Waker};

use parking_lot::Mutex;
use zulufs_common::{Result, ZulufsError};

use crate::buffer_pool::{AlignedBufferPool, FixedBufMut, FixedBufSlice};
use crate::sys_portable::{PortableDriverConfig, PortableIoDriver};

#[cfg(all(target_os = "linux", feature = "linux-uring"))]
use crate::sys_linux_uring::{LocalUringDriver, UringDriverConfig, UringIoDriver};

/// Stage of Linux `io_uring` `FixedBuffers` initialization used for actionable diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UringSetupStage {
    /// `io_uring_setup(2)` ring creation.
    RingCreate,
    /// `io_uring_register(IORING_REGISTER_BUFFERS)` fixed-buffer memory pinning.
    RegisterBuffers,
    /// Crate was compiled without the `linux-uring` Cargo feature.
    FeatureDisabled,
    /// Current host OS is not Linux.
    UnsupportedPlatform,
}

/// Formats an actionable [`ZulufsError::UringUnavailable`] diagnostic for a failed `io_uring`
/// `FixedBuffers` setup without silently degrading to `PortableIoDriver`.
pub fn diagnose_uring_error(
    stage: UringSetupStage,
    raw_os_error: Option<i32>,
    detail: &str,
    total_memlock_bytes: usize,
    workers: usize,
) -> ZulufsError {
    let memlock_mib = total_memlock_bytes.div_ceil(1024 * 1024);
    let msg = match stage {
        UringSetupStage::FeatureDisabled => format!(
            "Linux io_uring FixedBuffers support is not compiled into this binary ({detail}); \
             rebuild with `--features linux-uring` or pass `--portable-io` to explicitly opt into \
             portable pread/pwrite fallback"
        ),
        UringSetupStage::UnsupportedPlatform => format!(
            "Linux io_uring FixedBuffers is unavailable on this platform ({detail}); \
             use default auto selection or pass `--portable-io` for portable pread/pwrite I/O"
        ),
        UringSetupStage::RingCreate | UringSetupStage::RegisterBuffers => {
            let stage_name = match stage {
                UringSetupStage::RingCreate => "io_uring_setup",
                UringSetupStage::RegisterBuffers => "IORING_REGISTER_BUFFERS",
                _ => unreachable!(),
            };
            match raw_os_error {
                Some(libc::ENOMEM) => format!(
                    "{stage_name} failed with ENOMEM ({detail}): insufficient RLIMIT_MEMLOCK to pin \
                     {memlock_mib} MiB (1x partitioned AlignedBufferPool across {workers} workers) \
                     for io_uring FixedBuffers. Raise RLIMIT_MEMLOCK (`ulimit -l unlimited`, \
                     systemd `LimitMEMLOCK=infinity`) or grant `CAP_IPC_LOCK`, or pass \
                     `--portable-io` to explicitly fall back to PortableIoDriver"
                ),
                Some(libc::EPERM) | Some(libc::ENOSYS) => format!(
                    "{stage_name} was blocked by the kernel/container ({detail}; errno={:?}): \
                     verify Linux >= 5.10, `kernel.io_uring_disabled=0`, container seccomp profile \
                     allows io_uring syscalls, and `CAP_IPC_LOCK` / `RLIMIT_MEMLOCK` >= {memlock_mib} MiB, \
                     or pass `--portable-io` to explicitly fall back to PortableIoDriver",
                    raw_os_error
                ),
                other => format!(
                    "{stage_name} failed ({detail}; errno={other:?}) while provisioning {workers} \
                     per-worker io_uring FixedBuffers rings ({memlock_mib} MiB 1x RLIMIT_MEMLOCK); \
                     check RLIMIT_MEMLOCK / CAP_IPC_LOCK / kernel io_uring policy, or pass \
                     `--portable-io` for explicit portable fallback"
                ),
            }
        }
    };
    ZulufsError::UringUnavailable(msg)
}

struct CompletionState<T> {
    value: Option<T>,
    waker: Option<Waker>,
}

/// Shared synchronization slot connecting an async I/O future with its background execution unit.
pub(crate) struct IoCompletion<T> {
    state: Mutex<CompletionState<T>>,
}

impl<T> IoCompletion<T> {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(CompletionState {
                value: None,
                waker: None,
            }),
        })
    }

    pub(crate) fn complete(&self, value: T) {
        let waker = {
            let mut st = self.state.lock();
            st.value = Some(value);
            st.waker.take()
        };
        if let Some(w) = waker {
            w.wake();
        }
    }

    pub(crate) fn poll(&self, cx: &mut Context<'_>) -> Poll<T> {
        let mut st = self.state.lock();
        if let Some(value) = st.value.take() {
            Poll::Ready(value)
        } else {
            st.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

struct IoOpState<T> {
    completion: Option<Arc<IoCompletion<T>>>,
    immediate: Option<T>,
}

impl<T> IoOpState<T> {
    fn ready(value: T) -> Self {
        Self {
            completion: None,
            immediate: Some(value),
        }
    }

    fn pending(completion: Arc<IoCompletion<T>>) -> Self {
        Self {
            completion: Some(completion),
            immediate: None,
        }
    }

    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<T> {
        if let Some(value) = self.immediate.take() {
            return Poll::Ready(value);
        }
        let comp = self
            .completion
            .as_ref()
            .expect("I/O future polled after completion");
        match comp.poll(cx) {
            Poll::Ready(value) => {
                self.completion = None;
                Poll::Ready(value)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Ownership-safe zero-copy read future returned by [`DirectFile::read_fixed`].
///
/// The backend takes ownership of [`FixedBufMut`] for the lifetime of the kernel/worker read and
/// returns `(FixedBufMut, Result<usize>)` on completion. Dropping or even `std::mem::forget`-ing
/// this future can NEVER cause a DMA/worker use-after-free.
pub struct ReadFixedFuture {
    state: IoOpState<(FixedBufMut, Result<usize>)>,
}

impl ReadFixedFuture {
    pub(crate) fn ready(buf: FixedBufMut, res: Result<usize>) -> Self {
        Self {
            state: IoOpState::ready((buf, res)),
        }
    }

    pub(crate) fn pending(completion: Arc<IoCompletion<(FixedBufMut, Result<usize>)>>) -> Self {
        Self {
            state: IoOpState::pending(completion),
        }
    }
}

impl Future for ReadFixedFuture {
    type Output = (FixedBufMut, Result<usize>);

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().state.poll(cx)
    }
}

/// Zero-copy write future returned by [`DirectFile::write_fixed`].
///
/// The underlying [`FixedBufSlice`] is cloned (incrementing `dma_pins`) into the I/O backend so
/// the buffer remains pinned until the write finishes even if this future is dropped early.
pub struct WriteFixedFuture {
    state: IoOpState<Result<()>>,
}

impl WriteFixedFuture {
    pub(crate) fn ready(res: Result<()>) -> Self {
        Self {
            state: IoOpState::ready(res),
        }
    }

    pub(crate) fn pending(completion: Arc<IoCompletion<Result<()>>>) -> Self {
        Self {
            state: IoOpState::pending(completion),
        }
    }
}

impl Future for WriteFixedFuture {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().state.poll(cx)
    }
}

/// Async data-sync future returned by [`DirectFile::sync_data`].
pub type SyncDataFuture = WriteFixedFuture;

/// Unified async I/O driver dispatching to either the portable bounded-pool backend or Linux
/// `io_uring` `FixedBuffers` backend.
#[derive(Clone)]
pub enum IoDriver {
    Portable(PortableIoDriver),
    #[cfg(all(target_os = "linux", feature = "linux-uring"))]
    LinuxUring(UringIoDriver),
    #[cfg(all(target_os = "linux", feature = "linux-uring"))]
    LocalLinuxUring(LocalUringDriver),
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

    /// Creates a Linux `io_uring` driver registering `pool.registered_iovecs()`.
    #[cfg(all(target_os = "linux", feature = "linux-uring"))]
    pub fn new_uring(pool: &AlignedBufferPool, config: UringDriverConfig) -> Result<Self> {
        Ok(Self::LinuxUring(UringIoDriver::new(pool, config)?))
    }

    /// Returns `true` if this driver submits I/O via Linux `io_uring` `FixedBuffers`.
    #[inline]
    pub fn is_uring(&self) -> bool {
        match self {
            Self::Portable(_) => false,
            #[cfg(all(target_os = "linux", feature = "linux-uring"))]
            Self::LinuxUring(_) | Self::LocalLinuxUring(_) => true,
        }
    }

    /// Returns the [`AlignedBufferPool`] pre-registered with this driver, if any (`LinuxUring`).
    #[inline]
    pub fn registered_pool(&self) -> Option<&AlignedBufferPool> {
        match self {
            Self::Portable(_) => None,
            #[cfg(all(target_os = "linux", feature = "linux-uring"))]
            Self::LinuxUring(drv) => Some(drv.pool()),
            #[cfg(all(target_os = "linux", feature = "linux-uring"))]
            Self::LocalLinuxUring(drv) => Some(drv.pool()),
        }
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
            #[cfg(all(target_os = "linux", feature = "linux-uring"))]
            Self::LocalLinuxUring(_) => f.write_str("IoDriver::LocalLinuxUring"),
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
    Ok(DEFAULT_PORTABLE_DRIVER.get().cloned().unwrap_or(created))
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

    /// Reads up to `len` bytes from `file_offset` directly into owned aligned `buf` with zero
    /// copies, returning `(buf, Result<usize>)` on completion.
    pub fn read_fixed(&self, file_offset: u64, buf: FixedBufMut, len: usize) -> ReadFixedFuture {
        if len > buf.capacity() {
            let cap = buf.capacity();
            return ReadFixedFuture::ready(
                buf,
                Err(ZulufsError::InvalidArgument(format!(
                    "read_fixed len {len} exceeds buffer capacity {cap}"
                ))),
            );
        }
        if len == 0 {
            return ReadFixedFuture::ready(buf, Ok(0));
        }
        if file_offset
            .checked_add(len as u64)
            .is_none_or(|end| i64::try_from(end).is_err())
        {
            return ReadFixedFuture::ready(
                buf,
                Err(ZulufsError::InvalidArgument(format!(
                    "read_fixed range {file_offset}+{len} exceeds libc::off_t range"
                ))),
            );
        }

        match &self.driver {
            IoDriver::Portable(drv) => {
                drv.submit_read(Arc::clone(&self.file), file_offset, buf, len)
            }
            #[cfg(all(target_os = "linux", feature = "linux-uring"))]
            IoDriver::LinuxUring(drv) => {
                drv.submit_read(Arc::clone(&self.file), file_offset, buf, len)
            }
            #[cfg(all(target_os = "linux", feature = "linux-uring"))]
            IoDriver::LocalLinuxUring(drv) => {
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
        if file_offset
            .checked_add(len as u64)
            .is_none_or(|end| i64::try_from(end).is_err())
        {
            return WriteFixedFuture::ready(Err(ZulufsError::InvalidArgument(format!(
                "write_fixed range {file_offset}+{len} exceeds libc::off_t range"
            ))));
        }

        match &self.driver {
            IoDriver::Portable(drv) => {
                drv.submit_write(Arc::clone(&self.file), file_offset, buf.clone(), len)
            }
            #[cfg(all(target_os = "linux", feature = "linux-uring"))]
            IoDriver::LinuxUring(drv) => {
                drv.submit_write(Arc::clone(&self.file), file_offset, buf.clone(), len)
            }
            #[cfg(all(target_os = "linux", feature = "linux-uring"))]
            IoDriver::LocalLinuxUring(drv) => {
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
            #[cfg(all(target_os = "linux", feature = "linux-uring"))]
            IoDriver::LocalLinuxUring(drv) => drv.submit_sync(Arc::clone(&self.file)),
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
        let mut wbuf_4k = pool
            .alloc(HopChannel::ClientHop1, BufClass::Size16K)
            .unwrap();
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
        let rbuf_4k = pool
            .alloc(HopChannel::ReadStaging, BufClass::Size16K)
            .unwrap();
        let (rbuf_4k, res_4k) = file.read_fixed(4096, rbuf_4k, 4096).await;
        assert_eq!(res_4k.expect("read_fixed 4 KiB"), 4096);
        assert_eq!(&rbuf_4k[..4096], &wslice_4k[..4096]);

        // Read back the 2 MiB block.
        let rbuf_2m = pool.alloc(HopChannel::TailHop3, BufClass::Size2M).unwrap();
        let (rbuf_2m, res_2m) = file
            .read_fixed(2 * 1024 * 1024, rbuf_2m, 2 * 1024 * 1024)
            .await;
        assert_eq!(res_2m.expect("read_fixed 2 MiB"), 2 * 1024 * 1024);
        assert_eq!(&rbuf_2m[..], &wslice_2m[..]);

        // Zero-length operations succeed immediately; out-of-bounds lengths fail fast.
        let (rbuf_4k, res_zero) = file.read_fixed(0, rbuf_4k, 0).await;
        assert_eq!(res_zero.unwrap(), 0);
        let (_rbuf_4k, res_oob) = file.read_fixed(0, rbuf_4k, 32 * 1024).await;
        assert!(matches!(res_oob, Err(ZulufsError::InvalidArgument(_))));
        file.write_fixed(0, &wslice_4k, 0).await.unwrap();
        assert!(matches!(
            file.write_fixed(0, &wslice_4k, 8192).await,
            Err(ZulufsError::InvalidArgument(_))
        ));

        // Re-opening existing segment with smaller requested size preserves existing length.
        let reopened = DirectFile::open_segment(&seg_path, 0, true).expect("reopen segment");
        assert_eq!(reopened.file_len().unwrap(), seg_size);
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

        // Exercise both dropping AND `std::mem::forget`-ing an in-flight ReadFixedFuture:
        // because ownership of `FixedBufMut` moved into the I/O task, neither can cause UAF.
        let dropped_buf = pool
            .alloc(HopChannel::ReadStaging, BufClass::Size64K)
            .unwrap();
        drop(file.read_fixed(0, dropped_buf, 64 * 1024));

        let forgotten_buf = pool
            .alloc(HopChannel::ReadStaging, BufClass::Size64K)
            .unwrap();
        std::mem::forget(file.read_fixed(0, forgotten_buf, 64 * 1024));

        let mut rbuf = pool
            .alloc(HopChannel::ReadStaging, BufClass::Size64K)
            .unwrap();
        for idx in 0..8usize {
            let off = (idx as u64) * 64 * 1024;
            let (returned, res) = file.read_fixed(off, rbuf, 64 * 1024).await;
            rbuf = returned;
            assert_eq!(res.unwrap(), 64 * 1024);
            let expected = (idx as u8).wrapping_add(0x21);
            assert!(rbuf.iter().all(|&b| b == expected));
        }
    }

    #[test]
    fn diagnose_uring_error_provides_actionable_memlock_and_policy_messages() {
        let err_enomem = diagnose_uring_error(
            UringSetupStage::RegisterBuffers,
            Some(libc::ENOMEM),
            "cannot allocate memory",
            64 * 1024 * 1024,
            4,
        );
        let msg = err_enomem.to_string();
        assert!(matches!(err_enomem, ZulufsError::UringUnavailable(_)));
        assert!(
            msg.contains("RLIMIT_MEMLOCK"),
            "missing RLIMIT_MEMLOCK: {msg}"
        );
        assert!(msg.contains("CAP_IPC_LOCK"), "missing CAP_IPC_LOCK: {msg}");
        assert!(msg.contains("64 MiB"), "missing 1x memlock size: {msg}");
        assert!(
            msg.contains("--portable-io"),
            "missing fallback flag: {msg}"
        );

        let err_eperm = diagnose_uring_error(
            UringSetupStage::RingCreate,
            Some(libc::EPERM),
            "operation not permitted",
            64 * 1024 * 1024,
            4,
        );
        let msg_eperm = err_eperm.to_string();
        assert!(msg_eperm.contains("io_uring_setup"));
        assert!(msg_eperm.contains("seccomp"));
        assert!(msg_eperm.contains("--portable-io"));

        let err_feat = diagnose_uring_error(
            UringSetupStage::FeatureDisabled,
            None,
            "linux-uring feature disabled",
            64 * 1024 * 1024,
            4,
        );
        assert!(err_feat.to_string().contains("--features linux-uring"));
        assert!(err_feat.to_string().contains("--portable-io"));
    }
}
