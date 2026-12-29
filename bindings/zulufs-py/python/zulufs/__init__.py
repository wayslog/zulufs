"""ZuluFS native zero-copy USRBIO Python SDK (`ADR-0004`, `ADR-0007`).

Guarantees:
- 100% `fork()`-safe: `os.register_at_fork(after_in_child=...)` detaches inherited
  `ZulufsClient` handles without locking any parent-held Rust mutex or touching
  parent `/dev/shm` rings.
- Zero-copy buffer protocol (`PyBUF_WRITABLE | PyBUF_C_CONTIGUOUS`) directly into
  `bytearray`, `memoryview`, `array('f')`, NumPy `ndarray`, and PyTorch `.numpy()` tensors.
"""

from __future__ import annotations

import os
import weakref
from typing import Any

from ._zulufs import (
    InodeAttr,
    ZulufsCheckpointWriter,
    ZulufsChunkKv as _NativeZulufsChunkKv,
    ZulufsClient as _NativeZulufsClient,
)

_LIVE_CLIENTS: "weakref.WeakSet[Any]" = weakref.WeakSet()


def _after_fork_in_child() -> None:
    """Detach every inherited client in the child process without locking Rust mutexes."""
    for client in list(_LIVE_CLIENTS):
        try:
            client.detach_after_fork()
        except Exception:
            pass


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork_in_child)


class ZulufsClient:
    """Ergonomic, fork-safe wrapper around the native USRBIO `_zulufs.ZulufsClient`."""

    def __init__(
        self,
        socket_path: str | os.PathLike[str],
        mount_subpath: str = "/",
        kv_namespace_id: int = 0,
        op_timeout_ms: int = 10_000,
        connect_immediately: bool = True,
    ) -> None:
        self._socket_path = os.fspath(socket_path)
        self._mount_subpath = mount_subpath
        self._kv_namespace_id = kv_namespace_id
        self._op_timeout_ms = op_timeout_ms
        self._native = _NativeZulufsClient(
            self._socket_path,
            mount_subpath=mount_subpath,
            kv_namespace_id=kv_namespace_id,
            op_timeout_ms=op_timeout_ms,
            connect_immediately=connect_immediately,
        )
        _LIVE_CLIENTS.add(self)

    @property
    def socket_path(self) -> str:
        return self._socket_path

    @property
    def owner_pid(self) -> int:
        return self._native.owner_pid

    def session_id(self) -> int:
        return self._native.session_id()

    def ping(self) -> int:
        return self._native.ping()

    def close_session(self) -> None:
        self._native.close_session()

    def detach_after_fork(self) -> None:
        self._native.detach_after_fork()

    def stat(self, path: str) -> InodeAttr:
        return self._native.stat(path)

    def mkdir(self, path: str, mode: int = 0o755) -> InodeAttr:
        return self._native.mkdir(path, mode)

    def create(
        self, path: str, mode: int = 0o644, expected_size: int | None = None
    ) -> tuple[int, InodeAttr]:
        return self._native.create(path, mode, expected_size)

    def open(
        self, path: str, write: bool = False, trunc: bool = False
    ) -> tuple[int, InodeAttr]:
        return self._native.open(path, write, trunc)

    def close(self, handle_id: int) -> None:
        self._native.close(handle_id)

    def fsync(self, handle_id: int) -> int:
        return self._native.fsync(handle_id)

    def unlink(self, path: str) -> None:
        self._native.unlink(path)

    def rmdir(self, path: str) -> None:
        self._native.rmdir(path)

    def rename(self, src: str, dst: str) -> None:
        self._native.rename(src, dst)

    def symlink(self, target: str, link_path: str) -> InodeAttr:
        return self._native.symlink(target, link_path)

    def readlink(self, path: str) -> str:
        return self._native.readlink(path)

    def link(self, src: str, dst: str) -> InodeAttr:
        return self._native.link(src, dst)

    def truncate(self, path: str, new_size: int) -> None:
        self._native.truncate(path, new_size)

    def seal_and_atomic_rename(
        self, handle_id: int, tmp_path: str, dst_path: str
    ) -> tuple[int, int]:
        return self._native.seal_and_atomic_rename(handle_id, tmp_path, dst_path)

    @staticmethod
    def _unwrap_buffer(buf: Any) -> Any:
        # Support PyTorch CPU tensors transparently via `.numpy()` buffer protocol view.
        if hasattr(buf, "numpy") and callable(buf.numpy):
            return buf.numpy()
        return buf

    def pread_into(self, path: str, offset: int, buf: Any) -> int:
        return self._native.pread_into(path, offset, self._unwrap_buffer(buf))

    def pread_handle_into(self, handle_id: int, offset: int, buf: Any) -> int:
        return self._native.pread_handle_into(handle_id, offset, self._unwrap_buffer(buf))

    def pwrite(self, path: str, offset: int, data: Any) -> int:
        return self._native.pwrite(path, offset, self._unwrap_buffer(data))

    def pwrite_handle(self, handle_id: int, offset: int, data: Any) -> int:
        return self._native.pwrite_handle(handle_id, offset, self._unwrap_buffer(data))

    def read_ranges_into(
        self, ranges: list[tuple[str, int, int, int]], buf: Any
    ) -> int:
        return self._native.read_ranges_into(ranges, self._unwrap_buffer(buf))

    def checkpoint_writer(
        self,
        dst_path: str,
        expected_size: int | None = None,
        tmp_path: str | None = None,
        mode: int = 0o644,
    ) -> ZulufsCheckpointWriter:
        return self._native.checkpoint_writer(
            dst_path,
            expected_size=expected_size,
            tmp_path=tmp_path,
            mode=mode,
        )

    def __enter__(self) -> ZulufsClient:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool:
        self.close_session()
        return False


class ZulufsChunkKv:
    """Ergonomic, fork-safe wrapper around native zero-copy `_zulufs.ZulufsChunkKv`."""

    def __init__(
        self,
        socket_path: str | os.PathLike[str],
        kv_namespace_id: int = 0,
        slab_size: int = 262_144,
        op_timeout_ms: int = 10_000,
        connect_immediately: bool = True,
    ) -> None:
        self._socket_path = os.fspath(socket_path)
        self._native = _NativeZulufsChunkKv(
            self._socket_path,
            kv_namespace_id=kv_namespace_id,
            slab_size=slab_size,
            op_timeout_ms=op_timeout_ms,
            connect_immediately=connect_immediately,
        )
        _LIVE_CLIENTS.add(self)

    @property
    def owner_pid(self) -> int:
        return self._native.owner_pid

    def session_id(self) -> int:
        return self._native.session_id()

    def close_session(self) -> None:
        self._native.close_session()

    def detach_after_fork(self) -> None:
        self._native.detach_after_fork()

    def put(
        self,
        model_layout_salt: int,
        prefix_hash: bytes | int,
        buf: Any,
        replicas: int = 1,
        ttl_ms: int | None = None,
    ) -> int:
        return self._native.put(
            model_layout_salt,
            prefix_hash,
            ZulufsClient._unwrap_buffer(buf),
            replicas=replicas,
            ttl_ms=ttl_ms,
        )

    def get_into(
        self,
        model_layout_salt: int,
        prefix_hash: bytes | int,
        dst_buf: Any,
        replicas: int = 1,
    ) -> int | None:
        return self._native.get_into(
            model_layout_salt,
            prefix_hash,
            ZulufsClient._unwrap_buffer(dst_buf),
            replicas=replicas,
        )

    def batch_get_into(
        self,
        model_layout_salt: int,
        prefix_hashes: list[bytes | int],
        dst_bufs: list[Any],
        replicas: int = 1,
    ) -> list[int | None]:
        unwrapped = [ZulufsClient._unwrap_buffer(b) for b in dst_bufs]
        return self._native.batch_get_into(
            model_layout_salt, prefix_hashes, unwrapped, replicas=replicas
        )

    def delete(
        self,
        model_layout_salt: int,
        prefix_hash: bytes | int,
        replicas: int = 1,
    ) -> bool:
        return self._native.delete(model_layout_salt, prefix_hash, replicas=replicas)

    def __enter__(self) -> ZulufsChunkKv:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool:
        self.close_session()
        return False


from .checkpoint import ZulufsStorageReader, ZulufsStorageWriter
from .dataset import ZulufsDataset
from .kv_connector import (
    ZulufsKvConnector,
    compute_model_layout_salt,
    compute_prefix_hash_128,
)

__all__ = [
    "InodeAttr",
    "ZulufsCheckpointWriter",
    "ZulufsChunkKv",
    "ZulufsClient",
    "ZulufsDataset",
    "ZulufsKvConnector",
    "ZulufsStorageReader",
    "ZulufsStorageWriter",
    "compute_model_layout_salt",
    "compute_prefix_hash_128",
]
