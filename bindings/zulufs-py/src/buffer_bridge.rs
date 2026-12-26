//! Typed-tensor-safe raw CPython `Py_buffer` RAII guards (`PyBUF_WRITABLE | PyBUF_C_CONTIGUOUS`
//! and `PyBUF_C_CONTIGUOUS`) supporting `bytearray`, `memoryview`, `array('f')`, NumPy `ndarray`,
//! and `0`-byte empty buffers with zero intermediate heap copies and ZERO Rust `&mut [u8]`/`&[u8]`
//! aliasing UB across `py.detach(...)` (`ADR-0004`, R1 Part B P1 #6).

use std::ptr::NonNull;

use pyo3::exceptions::PyBufferError;
use pyo3::ffi;
use pyo3::prelude::*;

/// Raw writable pointer carrier safely transferable across `py.detach(...)` while its parent
/// [`WritablePyBufGuard`] remains pinned on the caller stack outside `py.detach`.
///
/// Always consumed via raw-pointer volatile USRBIO transfers (`pread_into_raw`, etc.) without
/// constructing a Rust `&mut [u8]` over GIL-released Python memory.
pub(crate) struct SendMutPtr {
    ptr: *mut u8,
    len: usize,
}

impl SendMutPtr {
    #[inline]
    pub(crate) fn parts(self) -> (*mut u8, usize) {
        (self.ptr, self.len)
    }
}

// SAFETY: The caller keeps `WritablePyBufGuard` alive on its stack across the entire synchronous
// `py.detach(...)` closure; CPython's `PyObject_GetBuffer(..., PyBUF_WRITABLE | PyBUF_C_CONTIGUOUS)`
// pins the backing allocation against resize/free until `PyBuffer_Release` runs with the GIL
// re-acquired on `Drop`. Transfers use volatile raw-pointer byte writes (no `&mut [u8]` aliasing).
unsafe impl Send for SendMutPtr {}

/// Raw read-only pointer carrier safely transferable across `py.detach(...)` while its parent
/// [`ReadablePyBufGuard`] remains pinned on the caller stack.
pub(crate) struct SendConstPtr {
    ptr: *const u8,
    len: usize,
}

impl SendConstPtr {
    #[inline]
    pub(crate) fn parts(self) -> (*const u8, usize) {
        (self.ptr, self.len)
    }
}

// SAFETY: The owning `ReadablePyBufGuard` remains alive on the caller stack across `py.detach(...)`
// and pins the contiguous CPython allocation until `PyBuffer_Release` runs after GIL re-acquisition.
// Transfers use volatile raw-pointer byte reads (no `&[u8]` aliasing).
unsafe impl Send for SendConstPtr {}

/// RAII guard for a writable C-contiguous CPython `Py_buffer` (`bytearray`, writable `memoryview`,
/// `array('f')`, NumPy `ndarray`, etc.). Must be created and dropped while holding the Python GIL!
pub(crate) struct WritablePyBufGuard {
    view: ffi::Py_buffer,
    active: bool,
}

impl WritablePyBufGuard {
    pub(crate) fn acquire(obj: &Bound<'_, PyAny>) -> PyResult<Self> {
        // SAFETY: `ffi::Py_buffer` is a C POD struct that must be zero-initialized before
        // `PyObject_GetBuffer`.
        let mut view: ffi::Py_buffer = unsafe { std::mem::zeroed() };
        // SAFETY: `obj.as_ptr()` is a valid borrowed `PyObject*` under the GIL and `view` is
        // a valid mutable `Py_buffer` pointer.
        let rc = unsafe {
            ffi::PyObject_GetBuffer(
                obj.as_ptr(),
                &mut view,
                ffi::PyBUF_WRITABLE | ffi::PyBUF_C_CONTIGUOUS,
            )
        };
        if rc != 0 {
            return Err(PyErr::fetch(obj.py()));
        }
        Ok(Self { view, active: true })
    }

    pub(crate) fn send_ptr(&mut self) -> PyResult<SendMutPtr> {
        // Check `len <= 0` BEFORE `buf.is_null()` so empty `0`-byte buffers (whose `buf` pointer
        // may legitimately be NULL in CPython) return a valid 0-length pointer (`P2-3`).
        if self.view.len <= 0 {
            return Ok(SendMutPtr {
                ptr: NonNull::<u8>::dangling().as_ptr(),
                len: 0,
            });
        }
        if self.view.buf.is_null() {
            return Err(PyBufferError::new_err(
                "writable Python buffer has non-zero length with null data pointer",
            ));
        }
        Ok(SendMutPtr {
            ptr: self.view.buf.cast::<u8>(),
            len: self.view.len as usize,
        })
    }
}

impl Drop for WritablePyBufGuard {
    fn drop(&mut self) {
        if self.active {
            // SAFETY: `WritablePyBufGuard` lives on the caller stack outside `py.detach(...)`, so
            // the Python GIL is held when `Drop` executes and `self.view` was acquired via
            // `PyObject_GetBuffer`.
            unsafe { ffi::PyBuffer_Release(&mut self.view) };
            self.active = false;
        }
    }
}

/// RAII guard for a readable C-contiguous CPython `Py_buffer` (`bytes`, `bytearray`, `memoryview`,
/// `array`, NumPy `ndarray`, etc.). Must be created and dropped while holding the Python GIL!
pub(crate) struct ReadablePyBufGuard {
    view: ffi::Py_buffer,
    active: bool,
}

impl ReadablePyBufGuard {
    pub(crate) fn acquire(obj: &Bound<'_, PyAny>) -> PyResult<Self> {
        // SAFETY: `ffi::Py_buffer` is a C POD struct safe to zero-initialize.
        let mut view: ffi::Py_buffer = unsafe { std::mem::zeroed() };
        // SAFETY: `obj.as_ptr()` is a valid `PyObject*` under the GIL.
        let rc =
            unsafe { ffi::PyObject_GetBuffer(obj.as_ptr(), &mut view, ffi::PyBUF_C_CONTIGUOUS) };
        if rc != 0 {
            return Err(PyErr::fetch(obj.py()));
        }
        Ok(Self { view, active: true })
    }

    pub(crate) fn send_ptr(&self) -> PyResult<SendConstPtr> {
        if self.view.len <= 0 {
            return Ok(SendConstPtr {
                ptr: NonNull::<u8>::dangling().as_ptr(),
                len: 0,
            });
        }
        if self.view.buf.is_null() {
            return Err(PyBufferError::new_err(
                "readable Python buffer has non-zero length with null data pointer",
            ));
        }
        Ok(SendConstPtr {
            ptr: self.view.buf.cast::<u8>().cast_const(),
            len: self.view.len as usize,
        })
    }
}

impl Drop for ReadablePyBufGuard {
    fn drop(&mut self) {
        if self.active {
            // SAFETY: GIL is held when `Drop` runs on the caller stack outside `py.detach(...)`.
            unsafe { ffi::PyBuffer_Release(&mut self.view) };
            self.active = false;
        }
    }
}
