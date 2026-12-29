"""vLLM / LMCache-compatible KVCache connector over ZuluFS `256-bit` `Chunk KV` (`ADR-0005`)."""

from __future__ import annotations

import hashlib
import os
from typing import Any

from . import ZulufsChunkKv


def compute_model_layout_salt(
    model_id: str,
    dtype: str = "bf16",
    tp_size: int = 1,
    layer_group: int = 0,
) -> int:
    """Deterministically hashes `(model_id, dtype, tp_size, layer_group)` into a 64-bit salt."""
    digest = hashlib.blake2b(
        f"{model_id}:{dtype}:tp{tp_size}:lg{layer_group}".encode("utf-8"),
        digest_size=8,
    ).digest()
    return int.from_bytes(digest, "big")


def compute_prefix_hash_128(
    token_ids: bytes | bytearray | memoryview | list[int] | tuple[int, ...],
) -> bytes:
    """Computes a 128-bit prefix hash from raw token bytes or a list/tuple of integer token IDs."""
    if isinstance(token_ids, (list, tuple)):
        raw = b"".join(int(t).to_bytes(4, "little", signed=False) for t in token_ids)
    else:
        raw = bytes(token_ids)
    return hashlib.blake2b(raw, digest_size=16).digest()


class ZulufsKvConnector:
    """High-level LLM KVCache connector compatible with vLLM / LMCache prefix caching."""

    def __init__(
        self,
        socket_path: str | os.PathLike[str],
        model_id: str,
        *,
        dtype: str = "bf16",
        tp_size: int = 1,
        layer_group: int = 0,
        kv_namespace_id: int = 0,
        default_replicas: int = 1,
        default_ttl_ms: int | None = None,
        slab_size: int = 262_144,
        op_timeout_ms: int = 10_000,
    ) -> None:
        self.model_layout_salt = compute_model_layout_salt(
            model_id, dtype=dtype, tp_size=tp_size, layer_group=layer_group
        )
        self.default_replicas = max(1, min(3, default_replicas))
        self.default_ttl_ms = default_ttl_ms
        self._kv = ZulufsChunkKv(
            socket_path,
            kv_namespace_id=kv_namespace_id,
            slab_size=slab_size,
            op_timeout_ms=op_timeout_ms,
        )

    @staticmethod
    def _unwrap(buf: Any) -> Any:
        if hasattr(buf, "numpy") and callable(buf.numpy):
            return buf.numpy()
        return buf

    def store_kv_block(
        self,
        prefix_hash: bytes | int,
        buf: Any,
        *,
        replicas: int | None = None,
        ttl_ms: int | None = None,
    ) -> int:
        rep = self.default_replicas if replicas is None else replicas
        eff_ttl = self.default_ttl_ms if ttl_ms is None else ttl_ms
        return self._kv.put(
            self.model_layout_salt,
            prefix_hash,
            self._unwrap(buf),
            replicas=rep,
            ttl_ms=eff_ttl,
        )

    def load_kv_block(
        self,
        prefix_hash: bytes | int,
        dst_buf: Any,
        *,
        replicas: int | None = None,
    ) -> int | None:
        rep = self.default_replicas if replicas is None else replicas
        return self._kv.get_into(
            self.model_layout_salt, prefix_hash, self._unwrap(dst_buf), replicas=rep
        )

    def batch_load_kv_blocks(
        self,
        prefix_hashes: list[bytes | int],
        dst_bufs: list[Any],
        *,
        replicas: int | None = None,
    ) -> list[int | None]:
        rep = self.default_replicas if replicas is None else replicas
        unwrapped = [self._unwrap(b) for b in dst_bufs]
        return self._kv.batch_get_into(
            self.model_layout_salt, prefix_hashes, unwrapped, replicas=rep
        )

    def evict_kv_block(
        self,
        prefix_hash: bytes | int,
        *,
        replicas: int | None = None,
    ) -> bool:
        rep = self.default_replicas if replicas is None else replicas
        return self._kv.delete(self.model_layout_salt, prefix_hash, replicas=rep)

    def close(self) -> None:
        self._kv.close_session()

    def __enter__(self) -> ZulufsKvConnector:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool:
        self.close()
        return False
