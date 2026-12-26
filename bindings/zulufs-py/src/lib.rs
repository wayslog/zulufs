//! Native PyO3 `0.30` zero-copy USRBIO Python extension (`zulufs._zulufs`).
//!
//! Strict Layer-4 lean dependency discipline (`ADR-0004`, `ADR-0007`):
//! - Links ONLY `zulufs-common`, `zulufs-usrbio (default-features = false)`, and `pyo3`.
//! - Zero `tokio`, zero `ibverbs`, zero `zulufs-client`, zero background threads — 100% `fork()`-safe
//!   for PyTorch `DataLoader(num_workers=N, persistent_workers=True)` AND safe for concurrent
//!   multi-threaded Python callers (`frozen` pyclass with GIL-only slot mutex, R1 Part B P1 #1).

mod buffer_bridge;
mod chunk_kv_py;
mod ckpt_stream;

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pyo3::exceptions::{
    PyBlockingIOError, PyFileExistsError, PyFileNotFoundError, PyIsADirectoryError,
    PyNotADirectoryError, PyOSError, PyPermissionError, PyValueError,
};
use pyo3::prelude::*;
use zulufs_common::{FileType, InodeAttr, PosixErrorKind, ZulufsError};
use zulufs_usrbio::{ReadRangeItem, UsrbioClient, UsrbioClientConfig, error_to_errno};

use crate::buffer_bridge::{ReadablePyBufGuard, WritablePyBufGuard};
use crate::ckpt_stream::PyZulufsCheckpointWriter;

static NEXT_TMP_SEQ: AtomicU64 = AtomicU64::new(1);

pub(crate) fn to_py_err(err: ZulufsError) -> PyErr {
    let msg = err.to_string();
    let errno = error_to_errno(&err);
    match err.posix_error_kind() {
        PosixErrorKind::Enoent => PyFileNotFoundError::new_err((errno, msg)),
        PosixErrorKind::Eexist => PyFileExistsError::new_err((errno, msg)),
        PosixErrorKind::Eacces => PyPermissionError::new_err((errno, msg)),
        PosixErrorKind::Enotdir => PyNotADirectoryError::new_err((errno, msg)),
        PosixErrorKind::Eisdir => PyIsADirectoryError::new_err((errno, msg)),
        PosixErrorKind::Eagain => PyBlockingIOError::new_err((errno, msg)),
        PosixErrorKind::Einval => PyValueError::new_err(msg),
        _ => PyOSError::new_err((errno, msg)),
    }
}

/// Snapshot of POSIX inode attributes returned by `stat`, `mkdir`, `create`, `open`, `symlink`, `link`.
#[pyclass(name = "InodeAttr", get_all)]
#[derive(Debug, Clone)]
pub struct PyInodeAttr {
    pub inode_id: u64,
    pub file_type: String,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub nlink: u32,
    pub size: u64,
    pub atime_ns: i64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
    pub data_generation: u64,
    pub truncate_seq: u32,
    pub symlink_target: Option<String>,
}

impl From<InodeAttr> for PyInodeAttr {
    fn from(a: InodeAttr) -> Self {
        let file_type = match a.file_type {
            FileType::Regular => "regular",
            FileType::Directory => "directory",
            FileType::Symlink => "symlink",
        }
        .to_owned();
        Self {
            inode_id: a.inode_id.as_raw(),
            file_type,
            mode: a.mode,
            uid: a.uid,
            gid: a.gid,
            nlink: a.nlink,
            size: a.size,
            atime_ns: a.atime_ns,
            mtime_ns: a.mtime_ns,
            ctime_ns: a.ctime_ns,
            data_generation: a.data_generation,
            truncate_seq: a.truncate_seq,
            symlink_target: a
                .symlink_target
                .map(|b| String::from_utf8_lossy(&b).into_owned()),
        }
    }
}

#[pymethods]
impl PyInodeAttr {
    fn __repr__(&self) -> String {
        format!(
            "InodeAttr(inode_id={}, file_type='{}', size={}, mode=0o{:o}, nlink={})",
            self.inode_id, self.file_type, self.size, self.mode, self.nlink
        )
    }
}

struct ClientSlot {
    owner_pid: u32,
    client: Option<Arc<UsrbioClient>>,
}

/// Thread-safe, threadless, `fork()`-safe zero-copy USRBIO Python client (`frozen` pyclass).
///
/// The internal `slot` mutex is ONLY acquired briefly while holding the Python GIL (NEVER across
/// `py.detach(...)`), so:
/// - Multiple Python threads can call `pread_into`/`pwrite`/`stat` concurrently with zero
///   `RuntimeError: Already borrowed` errors.
/// - `os.fork()` can NEVER observe `slot` held by another thread (because `fork()` runs under the
///   Python GIL, guaranteeing `slot` is unlocked!).
#[pyclass(name = "ZulufsClient", frozen, weakref)]
pub struct PyZulufsClient {
    config: UsrbioClientConfig,
    slot: Mutex<ClientSlot>,
}

impl PyZulufsClient {
    fn ensure_client(&self, py: Python<'_>) -> PyResult<Arc<UsrbioClient>> {
        let cur_pid = std::process::id();
        {
            let mut g = self
                .slot
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if g.owner_pid != cur_pid {
                g.client = None;
                g.owner_pid = cur_pid;
            }
            if let Some(ref c) = g.client {
                return Ok(Arc::clone(c));
            }
        }
        // Connect OUTSIDE `slot` lock and OUTSIDE the Python GIL!
        let cfg = self.config.clone();
        let connected = py
            .detach(move || UsrbioClient::connect(cfg))
            .map_err(to_py_err)?;
        let fresh = Arc::new(connected);

        let mut g = self
            .slot
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now_pid = std::process::id();
        if g.owner_pid != now_pid {
            g.client = None;
            g.owner_pid = now_pid;
        }
        if let Some(ref existing) = g.client {
            // Another thread connected concurrently while we were detached; reuse existing and
            // drop the extra connection cleanly.
            let res = Arc::clone(existing);
            drop(g);
            py.detach(move || fresh.close_session());
            return Ok(res);
        }
        g.client = Some(Arc::clone(&fresh));
        Ok(fresh)
    }
}

#[pymethods]
impl PyZulufsClient {
    #[new]
    #[pyo3(signature = (socket_path, mount_subpath="/", kv_namespace_id=0, op_timeout_ms=10_000, connect_immediately=true))]
    fn new(
        py: Python<'_>,
        socket_path: String,
        mount_subpath: &str,
        kv_namespace_id: u64,
        op_timeout_ms: u64,
        connect_immediately: bool,
    ) -> PyResult<Self> {
        let mut config = UsrbioClientConfig::new(PathBuf::from(socket_path));
        config.mount_subpath = mount_subpath.to_owned();
        config.kv_namespace_id = kv_namespace_id;
        config.op_timeout = Duration::from_millis(op_timeout_ms.max(100));

        let slf = Self {
            config,
            slot: Mutex::new(ClientSlot {
                owner_pid: std::process::id(),
                client: None,
            }),
        };
        if connect_immediately {
            let _ = slf.ensure_client(py)?;
        }
        Ok(slf)
    }

    /// Lock-free post-fork detachment called by `os.register_at_fork(after_in_child=...)`.
    fn detach_after_fork(&self) {
        let cur_pid = std::process::id();
        if let Ok(mut g) = self.slot.try_lock()
            && g.owner_pid != cur_pid
        {
            g.client = None;
            g.owner_pid = cur_pid;
        }
    }

    /// Gracefully closes the active USRBIO session (safe in forked child: never touches parent).
    fn close_session(&self, py: Python<'_>) {
        let cur_pid = std::process::id();
        let taken = {
            let mut g = self
                .slot
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if g.owner_pid == cur_pid {
                g.client.take()
            } else {
                g.client = None;
                g.owner_pid = cur_pid;
                None
            }
        };
        if let Some(c) = taken {
            py.detach(move || c.close_session());
        }
    }

    #[getter]
    fn owner_pid(&self) -> u32 {
        self.slot
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .owner_pid
    }

    fn session_id(&self, py: Python<'_>) -> PyResult<u64> {
        let client = self.ensure_client(py)?;
        py.detach(move || client.session_id()).map_err(to_py_err)
    }

    fn ping(&self, py: Python<'_>) -> PyResult<u64> {
        let client = self.ensure_client(py)?;
        py.detach(move || client.ping()).map_err(to_py_err)
    }

    fn stat(&self, py: Python<'_>, path: String) -> PyResult<PyInodeAttr> {
        let client = self.ensure_client(py)?;
        let attr = py.detach(move || client.stat(&path)).map_err(to_py_err)?;
        Ok(attr.into())
    }

    #[pyo3(signature = (path, mode=0o755))]
    fn mkdir(&self, py: Python<'_>, path: String, mode: u32) -> PyResult<PyInodeAttr> {
        let client = self.ensure_client(py)?;
        let attr = py
            .detach(move || client.mkdir(&path, mode))
            .map_err(to_py_err)?;
        Ok(attr.into())
    }

    #[pyo3(signature = (path, mode=0o644, expected_size=None))]
    fn create(
        &self,
        py: Python<'_>,
        path: String,
        mode: u32,
        expected_size: Option<u64>,
    ) -> PyResult<(u64, PyInodeAttr)> {
        let client = self.ensure_client(py)?;
        let (h, attr) = py
            .detach(move || client.create(&path, mode, expected_size))
            .map_err(to_py_err)?;
        Ok((h, attr.into()))
    }

    #[pyo3(signature = (path, write=false, trunc=false))]
    fn open(
        &self,
        py: Python<'_>,
        path: String,
        write: bool,
        trunc: bool,
    ) -> PyResult<(u64, PyInodeAttr)> {
        let client = self.ensure_client(py)?;
        let (h, attr) = py
            .detach(move || client.open(&path, write, trunc))
            .map_err(to_py_err)?;
        Ok((h, attr.into()))
    }

    fn close(&self, py: Python<'_>, handle_id: u64) -> PyResult<()> {
        let client = self.ensure_client(py)?;
        py.detach(move || client.close(handle_id))
            .map_err(to_py_err)
    }

    fn fsync(&self, py: Python<'_>, handle_id: u64) -> PyResult<u64> {
        let client = self.ensure_client(py)?;
        py.detach(move || client.fsync(handle_id))
            .map_err(to_py_err)
    }

    fn unlink(&self, py: Python<'_>, path: String) -> PyResult<()> {
        let client = self.ensure_client(py)?;
        py.detach(move || client.unlink(&path)).map_err(to_py_err)
    }

    fn rmdir(&self, py: Python<'_>, path: String) -> PyResult<()> {
        let client = self.ensure_client(py)?;
        py.detach(move || client.rmdir(&path)).map_err(to_py_err)
    }

    fn rename(&self, py: Python<'_>, src: String, dst: String) -> PyResult<()> {
        let client = self.ensure_client(py)?;
        py.detach(move || client.rename(&src, &dst))
            .map_err(to_py_err)
    }

    fn symlink(&self, py: Python<'_>, target: String, link_path: String) -> PyResult<PyInodeAttr> {
        let client = self.ensure_client(py)?;
        let attr = py
            .detach(move || client.symlink(&target, &link_path))
            .map_err(to_py_err)?;
        Ok(attr.into())
    }

    fn readlink(&self, py: Python<'_>, path: String) -> PyResult<String> {
        let client = self.ensure_client(py)?;
        py.detach(move || client.readlink(&path)).map_err(to_py_err)
    }

    fn link(&self, py: Python<'_>, src: String, dst: String) -> PyResult<PyInodeAttr> {
        let client = self.ensure_client(py)?;
        let attr = py
            .detach(move || client.link(&src, &dst))
            .map_err(to_py_err)?;
        Ok(attr.into())
    }

    fn truncate(&self, py: Python<'_>, path: String, new_size: u64) -> PyResult<()> {
        let client = self.ensure_client(py)?;
        py.detach(move || client.truncate(&path, new_size))
            .map_err(to_py_err)
    }

    fn seal_and_atomic_rename(
        &self,
        py: Python<'_>,
        handle_id: u64,
        tmp_path: String,
        dst_path: String,
    ) -> PyResult<(u64, u64)> {
        let client = self.ensure_client(py)?;
        let (ino, sz) = py
            .detach(move || client.seal_and_atomic_rename(handle_id, &tmp_path, &dst_path))
            .map_err(to_py_err)?;
        Ok((ino.as_raw(), sz))
    }

    /// Zero-copy read from `path` at `offset` directly into any writable C-contiguous Python buffer
    /// (`bytearray`, `memoryview`, `array('f')`, NumPy `ndarray`, etc.), releasing the GIL!
    fn pread_into(
        &self,
        py: Python<'_>,
        path: String,
        offset: u64,
        buf: &Bound<'_, PyAny>,
    ) -> PyResult<usize> {
        let client = self.ensure_client(py)?;
        let mut guard = WritablePyBufGuard::acquire(buf)?;
        let send_ptr = guard.send_ptr()?;
        let n = py
            .detach(move || {
                let (ptr, len) = send_ptr.parts();
                // SAFETY: `guard` stays alive on this stack frame outside `py.detach(...)`,
                // pinning the CPython allocation for `len` writable bytes.
                unsafe { client.pread_into_raw(&path, offset, ptr, len) }
            })
            .map_err(to_py_err)?;
        drop(guard);
        Ok(n)
    }

    /// Zero-copy read from an open `handle_id` at `offset` into a writable Python buffer.
    fn pread_handle_into(
        &self,
        py: Python<'_>,
        handle_id: u64,
        offset: u64,
        buf: &Bound<'_, PyAny>,
    ) -> PyResult<usize> {
        let client = self.ensure_client(py)?;
        let mut guard = WritablePyBufGuard::acquire(buf)?;
        let send_ptr = guard.send_ptr()?;
        let n = py
            .detach(move || {
                let (ptr, len) = send_ptr.parts();
                // SAFETY: `guard` stays alive on this stack frame outside `py.detach(...)`.
                unsafe { client.pread_handle_into_raw(handle_id, offset, ptr, len) }
            })
            .map_err(to_py_err)?;
        drop(guard);
        Ok(n)
    }

    /// Zero-copy write of any readable C-contiguous Python buffer to `path` at `offset`.
    fn pwrite(
        &self,
        py: Python<'_>,
        path: String,
        offset: u64,
        data: &Bound<'_, PyAny>,
    ) -> PyResult<usize> {
        let client = self.ensure_client(py)?;
        let guard = ReadablePyBufGuard::acquire(data)?;
        let send_ptr = guard.send_ptr()?;
        let n = py
            .detach(move || {
                let (ptr, len) = send_ptr.parts();
                // SAFETY: `guard` stays alive on this stack frame outside `py.detach(...)`.
                unsafe { client.pwrite_raw(&path, offset, ptr, len) }
            })
            .map_err(to_py_err)?;
        drop(guard);
        Ok(n)
    }

    /// Zero-copy write of any readable C-contiguous Python buffer to open `handle_id` at `offset`.
    fn pwrite_handle(
        &self,
        py: Python<'_>,
        handle_id: u64,
        offset: u64,
        data: &Bound<'_, PyAny>,
    ) -> PyResult<usize> {
        let client = self.ensure_client(py)?;
        let guard = ReadablePyBufGuard::acquire(data)?;
        let send_ptr = guard.send_ptr()?;
        let n = py
            .detach(move || {
                let (ptr, len) = send_ptr.parts();
                // SAFETY: `guard` stays alive on this stack frame outside `py.detach(...)`.
                unsafe { client.pwrite_handle_raw(handle_id, offset, ptr, len) }
            })
            .map_err(to_py_err)?;
        drop(guard);
        Ok(n)
    }

    /// Vectorized multi-file / multi-range scatter-gather read directly into `buf` (`Lance`/`Parquet`/`SafeTensors`).
    ///
    /// `ranges` is a list of `(path, offset, length, dst_offset)` tuples.
    fn read_ranges_into(
        &self,
        py: Python<'_>,
        ranges: Vec<(String, u64, u32, u32)>,
        buf: &Bound<'_, PyAny>,
    ) -> PyResult<usize> {
        let client = self.ensure_client(py)?;
        let items: Vec<ReadRangeItem> = ranges
            .into_iter()
            .map(|(path, offset, len, dst_offset)| ReadRangeItem {
                path,
                offset,
                len,
                dst_offset,
            })
            .collect();
        let mut guard = WritablePyBufGuard::acquire(buf)?;
        let send_ptr = guard.send_ptr()?;
        let n = py
            .detach(move || {
                let (ptr, len) = send_ptr.parts();
                // SAFETY: `guard` stays alive on this stack frame outside `py.detach(...)`.
                unsafe { client.read_ranges_into_raw(&items, ptr, len) }
            })
            .map_err(to_py_err)?;
        drop(guard);
        Ok(n)
    }

    /// Opens a streaming atomic checkpoint writer targeting `dst_path` via a unique `.tmp` path.
    #[pyo3(signature = (dst_path, expected_size=None, tmp_path=None, mode=0o644))]
    fn checkpoint_writer(
        &self,
        py: Python<'_>,
        dst_path: String,
        expected_size: Option<u64>,
        tmp_path: Option<String>,
        mode: u32,
    ) -> PyResult<PyZulufsCheckpointWriter> {
        let client = self.ensure_client(py)?;
        let cur_pid = std::process::id();
        let tmp = tmp_path.unwrap_or_else(|| {
            let seq = NEXT_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
            format!("{dst_path}.tmp.{cur_pid}.{seq}")
        });
        let c2 = Arc::clone(&client);
        let tmp_clone = tmp.clone();
        let (handle_id, _attr) = py
            .detach(move || c2.create(&tmp_clone, mode, expected_size))
            .map_err(to_py_err)?;
        Ok(PyZulufsCheckpointWriter::new(
            cur_pid, client, handle_id, tmp, dst_path,
        ))
    }
}

/// Native module `zulufs._zulufs`.
#[pymodule]
fn _zulufs(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyZulufsClient>()?;
    m.add_class::<PyInodeAttr>()?;
    m.add_class::<PyZulufsCheckpointWriter>()?;
    m.add_class::<chunk_kv_py::PyZulufsChunkKv>()?;
    Ok(())
}
