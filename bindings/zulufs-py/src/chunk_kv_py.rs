//! Zero-copy `256-bit` `Chunk KV` Python binding (`ZulufsChunkKv`, `ADR-0005`).
//!
//! Uses raw CPython `Py_buffer` pointers (`ReadablePyBufGuard` / `WritablePyBufGuard`) transferred
//! across `py.detach(...)` with volatile USRBIO SHM reads/writes and zero intermediate heap copies.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use zulufs_usrbio::{UsrbioClient, UsrbioClientConfig};

use crate::buffer_bridge::{ReadablePyBufGuard, SendMutPtr, WritablePyBufGuard};
use crate::to_py_err;

fn parse_prefix_hash_128(obj: &Bound<'_, PyAny>) -> PyResult<u128> {
    if let Ok(bytes) = obj.extract::<&[u8]>() {
        if bytes.len() != 16 {
            return Err(PyValueError::new_err(format!(
                "prefix_hash bytes must be exactly 16 bytes, got {}",
                bytes.len()
            )));
        }
        return Ok(u128::from_be_bytes(bytes.try_into().expect("len 16")));
    }
    obj.extract::<u128>().map_err(|_| {
        PyValueError::new_err("prefix_hash must be a 16-byte bytes object or 128-bit unsigned int")
    })
}

struct KvSlot {
    owner_pid: u32,
    client: Option<Arc<UsrbioClient>>,
}

/// Thread-safe, `fork()`-safe zero-copy USRBIO `Chunk KV` client (`ADR-0005`).
#[pyclass(name = "ZulufsChunkKv", frozen, weakref)]
pub struct PyZulufsChunkKv {
    config: UsrbioClientConfig,
    slot: Mutex<KvSlot>,
}

impl PyZulufsChunkKv {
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
impl PyZulufsChunkKv {
    #[new]
    #[pyo3(signature = (socket_path, kv_namespace_id=0, slab_size=262_144, op_timeout_ms=10_000, connect_immediately=true))]
    fn new(
        py: Python<'_>,
        socket_path: String,
        kv_namespace_id: u64,
        slab_size: u32,
        op_timeout_ms: u64,
        connect_immediately: bool,
    ) -> PyResult<Self> {
        let mut config = UsrbioClientConfig::new(PathBuf::from(socket_path));
        config.kv_namespace_id = kv_namespace_id;
        config.ring_config.slab_size = slab_size.clamp(4096, 2 * 1024 * 1024);
        config.op_timeout = Duration::from_millis(op_timeout_ms.max(100));
        let cur_pid = std::process::id();
        let client = if connect_immediately {
            let cfg = config.clone();
            Some(Arc::new(
                py.detach(move || UsrbioClient::connect(cfg))
                    .map_err(to_py_err)?,
            ))
        } else {
            None
        };
        Ok(Self {
            config,
            slot: Mutex::new(KvSlot {
                owner_pid: cur_pid,
                client,
            }),
        })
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

    fn detach_after_fork(&self) {
        let cur_pid = std::process::id();
        if let Ok(mut g) = self.slot.try_lock()
            && g.owner_pid != cur_pid
        {
            let _ = g.client.take();
            g.owner_pid = cur_pid;
        }
    }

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
                // Child inherited handle after `fork()`: detach without closing parent's socket.
                g.client = None;
                g.owner_pid = cur_pid;
                None
            }
        };
        if let Some(c) = taken {
            py.detach(move || c.close_session());
        }
    }

    /// Writes a KVCache block directly from a contiguous CPython buffer (`bytes`/`memoryview`/NumPy/PyTorch).
    #[pyo3(signature = (model_layout_salt, prefix_hash, buf, replicas=1, ttl_ms=None))]
    fn put(
        &self,
        py: Python<'_>,
        model_layout_salt: u64,
        prefix_hash: &Bound<'_, PyAny>,
        buf: &Bound<'_, PyAny>,
        replicas: u8,
        ttl_ms: Option<u64>,
    ) -> PyResult<usize> {
        let ph = parse_prefix_hash_128(prefix_hash)?;
        let client = self.ensure_client(py)?;
        let guard = ReadablePyBufGuard::acquire(buf)?;
        let send_ptr = guard.send_ptr()?;
        let written = py
            .detach(move || {
                let (ptr, len) = send_ptr.parts();
                // SAFETY: `guard` pins the CPython buffer alive outside `py.detach(...)`.
                unsafe {
                    client.chunk_kv_put_raw_with_ttl(
                        model_layout_salt,
                        ph,
                        ptr,
                        len,
                        replicas,
                        ttl_ms,
                    )
                }
            })
            .map_err(to_py_err)?;
        drop(guard);
        Ok(written)
    }

    /// Reads a KVCache block zero-copy directly into `dst_buf`. Returns bytes read or `None` on `CacheMiss`.
    #[pyo3(signature = (model_layout_salt, prefix_hash, dst_buf, replicas=1))]
    fn get_into(
        &self,
        py: Python<'_>,
        model_layout_salt: u64,
        prefix_hash: &Bound<'_, PyAny>,
        dst_buf: &Bound<'_, PyAny>,
        replicas: u8,
    ) -> PyResult<Option<usize>> {
        let ph = parse_prefix_hash_128(prefix_hash)?;
        let client = self.ensure_client(py)?;
        let mut guard = WritablePyBufGuard::acquire(dst_buf)?;
        let send_ptr = guard.send_ptr()?;
        let got = py
            .detach(move || {
                let (ptr, len) = send_ptr.parts();
                // SAFETY: `guard` pins the writable CPython buffer alive outside `py.detach(...)`.
                unsafe { client.chunk_kv_get_into_raw(model_layout_salt, ph, ptr, len, replicas) }
            })
            .map_err(to_py_err)?;
        drop(guard);
        Ok(got)
    }

    /// Batched KVCache read directly into a list of writable CPython buffers.
    #[pyo3(signature = (model_layout_salt, prefix_hashes, dst_bufs, replicas=1))]
    fn batch_get_into(
        &self,
        py: Python<'_>,
        model_layout_salt: u64,
        prefix_hashes: Vec<Bound<'_, PyAny>>,
        dst_bufs: Vec<Bound<'_, PyAny>>,
        replicas: u8,
    ) -> PyResult<Vec<Option<usize>>> {
        if prefix_hashes.len() != dst_bufs.len() {
            return Err(PyValueError::new_err(
                "prefix_hashes and dst_bufs must have the same length",
            ));
        }
        let hashes: Vec<u128> = prefix_hashes
            .iter()
            .map(parse_prefix_hash_128)
            .collect::<PyResult<_>>()?;
        let client = self.ensure_client(py)?;

        let mut guards: Vec<WritablePyBufGuard> = Vec::with_capacity(dst_bufs.len());
        let mut send_ptrs: Vec<SendMutPtr> = Vec::with_capacity(dst_bufs.len());
        for obj in &dst_bufs {
            let mut g = WritablePyBufGuard::acquire(obj)?;
            let sp = g.send_ptr()?;
            guards.push(g);
            send_ptrs.push(sp);
        }

        let res = py
            .detach(move || {
                let raw_dsts: Vec<(*mut u8, usize)> =
                    send_ptrs.into_iter().map(SendMutPtr::parts).collect();
                // SAFETY: `guards` pins every writable CPython buffer alive on this stack frame.
                unsafe {
                    client.chunk_kv_batch_get_into_raw(
                        model_layout_salt,
                        &hashes,
                        &raw_dsts,
                        replicas,
                    )
                }
            })
            .map_err(to_py_err)?;
        drop(guards);
        Ok(res)
    }

    /// Deletes a KVCache block. Returns `True` if it existed on any healthy replica.
    #[pyo3(signature = (model_layout_salt, prefix_hash, replicas=1))]
    fn delete(
        &self,
        py: Python<'_>,
        model_layout_salt: u64,
        prefix_hash: &Bound<'_, PyAny>,
        replicas: u8,
    ) -> PyResult<bool> {
        let ph = parse_prefix_hash_128(prefix_hash)?;
        let client = self.ensure_client(py)?;
        py.detach(move || client.chunk_kv_delete(model_layout_salt, ph, replicas))
            .map_err(to_py_err)
    }
}
