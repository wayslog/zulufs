"""Fork-safe zero-copy dataset for PyTorch `DataLoader(num_workers=N, persistent_workers=True)`
and Python `multiprocessing` (`ADR-0004`, `ADR-0007`).

Design invariant:
- `__init__` NEVER opens a `USRBIO Session` (zero FDs or `/dev/shm` mappings before `fork()`).
- Each worker process lazily opens **exactly one** isolated `ZulufsClient` session on first access
  (keyed by `os.getpid()`) and reuses that single session across all epochs!
"""

from __future__ import annotations

import os
from typing import Any, Sequence

from . import ZulufsClient


class ZulufsDataset:
    """Zero-copy fork-safe map-style dataset backed by ZuluFS USRBIO."""

    def __init__(
        self,
        socket_path: str | os.PathLike[str],
        samples: Sequence[tuple[str, int, int]],
        mount_subpath: str = "/",
        kv_namespace_id: int = 0,
        op_timeout_ms: int = 10_000,
    ) -> None:
        self._socket_path = os.fspath(socket_path)
        self._samples: list[tuple[str, int, int]] = list(samples)
        self._mount_subpath = mount_subpath
        self._kv_namespace_id = kv_namespace_id
        self._op_timeout_ms = op_timeout_ms
        # Strictly None until accessed inside a worker process!
        self._worker_pid: int | None = None
        self._client: ZulufsClient | None = None

    def __len__(self) -> int:
        return len(self._samples)

    def _get_worker_client(self) -> ZulufsClient:
        pid = os.getpid()
        if self._client is None or self._worker_pid != pid:
            self._client = ZulufsClient(
                self._socket_path,
                mount_subpath=self._mount_subpath,
                kv_namespace_id=self._kv_namespace_id,
                op_timeout_ms=self._op_timeout_ms,
                connect_immediately=True,
            )
            self._worker_pid = pid
        return self._client

    def worker_session_id(self) -> int:
        """Returns the worker's lazily opened, reused daemon `session_id`."""
        return self._get_worker_client().session_id()

    def read_into(self, index: int, dst: Any) -> int:
        """Reads sample `index` directly into preallocated writable buffer or tensor (`.numpy()`),
        strictly bounded to the sample's `length` so larger reusable scratch buffers never over-read."""
        path, offset, length = self._samples[index]
        raw = dst.numpy() if hasattr(dst, "numpy") and callable(dst.numpy) else dst
        with memoryview(raw) as mv:
            byte_view = mv.cast("B")
            target = byte_view
            try:
                if byte_view.nbytes > length:
                    target = byte_view[:length]
                return self._get_worker_client().pread_into(path, offset, target)
            finally:
                if target is not byte_view:
                    target.release()
                byte_view.release()

    def read_batch_into(self, indices: Sequence[int], dst: Any) -> int:
        """Reads a batch of samples in one vectorized `read_ranges_into` call."""
        ranges: list[tuple[str, int, int, int]] = []
        cursor = 0
        for idx in indices:
            path, offset, length = self._samples[idx]
            ranges.append((path, offset, length, cursor))
            cursor += length
        return self._get_worker_client().read_ranges_into(ranges, dst)

    def __getitem__(self, index: int) -> bytearray:
        path, offset, length = self._samples[index]
        buf = bytearray(length)
        n = self._get_worker_client().pread_into(path, offset, buf)
        if n < length:
            del buf[n:]
        return buf

    def close(self) -> None:
        if self._client is not None and self._worker_pid == os.getpid():
            self._client.close_session()
        self._client = None
        self._worker_pid = None

    def __getstate__(self) -> dict[str, Any]:
        # Never pickle live sessions across spawn/forkserver boundaries!
        return {
            "_socket_path": self._socket_path,
            "_samples": self._samples,
            "_mount_subpath": self._mount_subpath,
            "_kv_namespace_id": self._kv_namespace_id,
            "_op_timeout_ms": self._op_timeout_ms,
        }

    def __setstate__(self, state: dict[str, Any]) -> None:
        self.__dict__.update(state)
        self._worker_pid = None
        self._client = None
