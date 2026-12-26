//! Zero-copy streaming checkpoint writer (`PyZulufsCheckpointWriter`) implementing atomic
//! `.tmp -> SealAndAtomicRename` commits over USRBIO while releasing the Python GIL (`ADR-0004`).

use std::sync::Arc;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use zulufs_usrbio::UsrbioClient;

use crate::buffer_bridge::ReadablePyBufGuard;
use crate::to_py_err;

/// Streaming checkpoint writer writing to `tmp_path` and atomically committing to `dst_path`
/// via `SealAndAtomicRename` on [`finish`].
#[pyclass(name = "ZulufsCheckpointWriter")]
pub struct PyZulufsCheckpointWriter {
    owner_pid: u32,
    client: Arc<UsrbioClient>,
    handle_id: Option<u64>,
    tmp_path: String,
    dst_path: String,
    offset: u64,
    finished: bool,
}

impl PyZulufsCheckpointWriter {
    pub(crate) fn new(
        owner_pid: u32,
        client: Arc<UsrbioClient>,
        handle_id: u64,
        tmp_path: String,
        dst_path: String,
    ) -> Self {
        Self {
            owner_pid,
            client,
            handle_id: Some(handle_id),
            tmp_path,
            dst_path,
            offset: 0,
            finished: false,
        }
    }

    fn ensure_owner_pid(&mut self) -> PyResult<()> {
        if std::process::id() != self.owner_pid {
            // Inherited across `fork()` — detach handle without touching parent's `.tmp` file!
            self.handle_id = None;
            return Err(PyValueError::new_err(
                "ZulufsCheckpointWriter cannot be used from a forked child process",
            ));
        }
        Ok(())
    }
}

impl Drop for PyZulufsCheckpointWriter {
    fn drop(&mut self) {
        if std::process::id() == self.owner_pid
            && let Some(h) = self.handle_id.take()
        {
            let _ = self.client.close(h);
        }
    }
}

#[pymethods]
impl PyZulufsCheckpointWriter {
    #[getter]
    fn tmp_path(&self) -> &str {
        &self.tmp_path
    }

    #[getter]
    fn dst_path(&self) -> &str {
        &self.dst_path
    }

    #[getter]
    fn bytes_written(&self) -> u64 {
        self.offset
    }

    /// Streams any C-contiguous Python buffer (`bytes`, `bytearray`, `memoryview`, `array`,
    /// NumPy `ndarray`, or PyTorch CPU tensor via `.numpy()`) at the current write cursor while
    /// releasing the GIL.
    fn write(&mut self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<usize> {
        self.ensure_owner_pid()?;
        let Some(handle_id) = self.handle_id else {
            return Err(PyValueError::new_err("checkpoint writer is already closed"));
        };
        let unwrapped;
        let target = if let Ok(numpy_fn) = data.getattr("numpy")
            && numpy_fn.is_callable()
        {
            unwrapped = numpy_fn.call0()?;
            &unwrapped
        } else {
            data
        };
        let guard = ReadablePyBufGuard::acquire(target)?;
        let send_ptr = guard.send_ptr()?;
        let client = Arc::clone(&self.client);
        let offset = self.offset;
        let written = py
            .detach(move || {
                let (ptr, len) = send_ptr.parts();
                // SAFETY: `guard` stays alive on this stack frame outside `py.detach(...)`,
                // pinning the CPython allocation for `len` readable bytes.
                unsafe { client.pwrite_handle_raw(handle_id, offset, ptr, len) }
            })
            .map_err(to_py_err)?;
        drop(guard);
        self.offset = self.offset.saturating_add(written as u64);
        Ok(written)
    }

    /// Alias of [`write`] for explicit buffer-protocol clarity.
    fn write_buffer(&mut self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<usize> {
        self.write(py, data)
    }

    /// Seals the file and atomically renames `tmp_path -> dst_path` via `SealAndAtomicRename`.
    /// Returns `(inode_id, total_bytes)`.
    fn finish(&mut self, py: Python<'_>) -> PyResult<(u64, u64)> {
        self.ensure_owner_pid()?;
        let Some(handle_id) = self.handle_id.take() else {
            return Err(PyValueError::new_err(
                "checkpoint writer already finished or aborted",
            ));
        };
        let client = Arc::clone(&self.client);
        let tmp_path = self.tmp_path.clone();
        let dst_path = self.dst_path.clone();
        let res = py.detach(move || client.seal_and_atomic_rename(handle_id, &tmp_path, &dst_path));
        match res {
            Ok((ino, size)) => {
                self.finished = true;
                Ok((ino.as_raw(), size))
            }
            Err(err) => {
                let cl2 = Arc::clone(&self.client);
                py.detach(move || {
                    let _ = cl2.close(handle_id);
                });
                Err(to_py_err(err))
            }
        }
    }

    /// Aborts the uncommitted checkpoint, closing its handle and removing `tmp_path`.
    /// Safe in a forked child: detaches without touching the parent's `.tmp` file!
    fn abort(&mut self, py: Python<'_>) -> PyResult<()> {
        if self.finished {
            return Ok(());
        }
        if std::process::id() != self.owner_pid {
            self.handle_id = None;
            return Ok(());
        }
        let handle_id = self.handle_id.take();
        let client = Arc::clone(&self.client);
        let tmp_path = self.tmp_path.clone();
        py.detach(move || {
            if let Some(h) = handle_id {
                let _ = client.close(h);
            }
            let _ = client.unlink(&tmp_path);
        });
        Ok(())
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __exit__(
        &mut self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        _exc_val: Option<&Bound<'_, PyAny>>,
        _exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        if !self.finished && (exc_type.is_some() || self.handle_id.is_some()) {
            self.abort(py)?;
        }
        Ok(false)
    }
}
