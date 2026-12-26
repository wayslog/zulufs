"""Atomic distributed checkpoint storage writer/reader wrappers compatible with PyTorch DCP
style multi-rank streaming `.tmp -> SealAndAtomicRename` commits (`ADR-0004`)."""

from __future__ import annotations

import os
from typing import Any, Sequence

from . import ZulufsClient


class ZulufsStorageWriter:
    """Multi-rank streaming checkpoint writer committing atomically via `SealAndAtomicRename`."""

    def __init__(
        self,
        socket_path: str | os.PathLike[str],
        checkpoint_dir: str,
        rank: int = 0,
        mount_subpath: str = "/",
    ) -> None:
        self._socket_path = os.fspath(socket_path)
        self._checkpoint_dir = checkpoint_dir.rstrip("/") or "/"
        self._rank = rank
        self._mount_subpath = mount_subpath
        self._client = ZulufsClient(
            self._socket_path,
            mount_subpath=self._mount_subpath,
            connect_immediately=True,
        )

    def write_shard(
        self,
        filename: str,
        chunks: Sequence[Any],
        expected_size: int | None = None,
    ) -> tuple[int, int]:
        """Streams `chunks` into a rank-scoped `.tmp` file and commits via `SealAndAtomicRename`."""
        dst = (
            f"/{filename.lstrip('/')}"
            if self._checkpoint_dir == "/"
            else f"{self._checkpoint_dir}/{filename.lstrip('/')}"
        )
        tmp = f"{dst}.rank{self._rank}.pid{os.getpid()}.tmp"
        with self._client.checkpoint_writer(
            dst, expected_size=expected_size, tmp_path=tmp
        ) as writer:
            for chunk in chunks:
                buf = chunk.numpy() if hasattr(chunk, "numpy") and callable(chunk.numpy) else chunk
                writer.write(buf)
            return writer.finish()

    def close(self) -> None:
        self._client.close_session()

    def __enter__(self) -> ZulufsStorageWriter:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool:
        self.close()
        return False


class ZulufsStorageReader:
    """Vectorized zero-copy checkpoint reader using `pread_into` and `read_ranges_into`."""

    def __init__(
        self,
        socket_path: str | os.PathLike[str],
        mount_subpath: str = "/",
    ) -> None:
        self._client = ZulufsClient(
            socket_path,
            mount_subpath=mount_subpath,
            connect_immediately=True,
        )

    def read_into(self, path: str, offset: int, buf: Any) -> int:
        return self._client.pread_into(path, offset, buf)

    def read_ranges_into(
        self, ranges: list[tuple[str, int, int, int]], buf: Any
    ) -> int:
        return self._client.read_ranges_into(ranges, buf)

    def stat(self, path: str) -> Any:
        return self._client.stat(path)

    def close(self) -> None:
        self._client.close_session()

    def __enter__(self) -> ZulufsStorageReader:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool:
        self.close()
        return False
