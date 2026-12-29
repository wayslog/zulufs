"""End-to-end M4 Python SDK (`zulufs`) integration & chaos test suite (`ADR-0004`, `ADR-0006`, `ADR-0007`).

Boots a real out-of-process `zulufs-mount --embedded-test-cluster` daemon and verifies:
1. Zero-copy `pread_into` & `read_ranges_into` across `bytearray`, `memoryview`, typed `array('f')`,
   and empty `0`-byte buffers (`P2-3`).
2. `fork()`-safe `ZulufsDataset` across multi-worker `multiprocessing.get_context("fork")` for 10
   shuffled epochs (verifying 1 reused daemon `session_id` per worker PID and untouched parent session).
3. Real `SIGKILL` worker chaos from Python verifying surviving workers continue with 0 deadlock /
   0 memory corruption.
4. Multi-rank `ZulufsStorageWriter` / `ZulufsCheckpointWriter` atomic `.tmp -> SealAndAtomicRename`
   AND `#D064` symlink mount-root escape rejection (`PermissionError`).
"""

from __future__ import annotations

import array
import multiprocessing
import os
import random
import signal
import struct
import subprocess
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Iterator

import pytest

from zulufs import (
    ZulufsClient,
    ZulufsDataset,
    ZulufsStorageReader,
    ZulufsStorageWriter,
)

REPO_ROOT = Path(__file__).resolve().parents[3]


def _find_mount_bin() -> Path:
    candidates = [
        REPO_ROOT / "target" / "debug" / "zulufs-mount",
        REPO_ROOT / "target" / "release" / "zulufs-mount",
    ]
    for c in candidates:
        if c.exists() and os.access(c, os.X_OK):
            return c
    raise RuntimeError(
        f"zulufs-mount binary not found in {candidates}; run `cargo build --bin zulufs-mount` first"
    )


@pytest.fixture(scope="module")
def mount_daemon_sock() -> Iterator[str]:
    mount_bin = _find_mount_bin()
    # Use `/tmp` so macOS 104-byte UNIX domain socket `SUN_LEN` never overflows.
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="zpy_") as tmpdir:
        sock = os.path.join(tmpdir, "u.sock")
        ready = os.path.join(tmpdir, "ready")
        l1_dir = os.path.join(tmpdir, "l1")
        proc = subprocess.Popen(
            [
                str(mount_bin),
                "--embedded-test-cluster",
                "--usrbio-sock",
                sock,
                "--ready-file",
                ready,
                "--l1-cache-dir",
                l1_dir,
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            deadline = time.monotonic() + 20.0
            while not os.path.exists(ready):
                if proc.poll() is not None:
                    out, err = proc.communicate(timeout=2)
                    raise RuntimeError(
                        f"zulufs-mount exited early ({proc.returncode}): "
                        f"stdout={out.decode(errors='replace')} stderr={err.decode(errors='replace')}"
                    )
                if time.monotonic() > deadline:
                    raise TimeoutError("timed out waiting for zulufs-mount READY file")
                time.sleep(0.05)
            yield sock
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)


def test_zero_copy_pread_and_read_ranges_typed_buffers(mount_daemon_sock: str) -> None:
    with ZulufsClient(mount_daemon_sock) as client:
        assert client.ping() > 0

        # Seed two files with deterministic float32 arrays.
        floats_a = array.array("f", [float(i) * 0.25 for i in range(1024)])
        floats_b = array.array("f", [float(i) * -1.5 for i in range(1024)])
        raw_a = floats_a.tobytes()
        raw_b = floats_b.tobytes()

        h_a, _ = client.create("/shard_a.f32", 0o644, len(raw_a))
        assert client.pwrite_handle(h_a, 0, raw_a) == len(raw_a)
        client.fsync(h_a)
        client.close(h_a)

        h_b, _ = client.create("/shard_b.f32", 0o644, len(raw_b))
        assert client.pwrite_handle(h_b, 0, raw_b) == len(raw_b)
        client.fsync(h_b)
        client.close(h_b)

        # 1. `bytearray` zero-copy read.
        ba = bytearray(len(raw_a))
        assert client.pread_into("/shard_a.f32", 0, ba) == len(raw_a)
        assert ba == raw_a

        # 2. Sliced `memoryview` zero-copy read into sub-region.
        outer = bytearray(b"\x55" * 2048)
        mv = memoryview(outer)[256 : 256 + 512]
        assert client.pread_into("/shard_a.f32", 128, mv) == 512
        assert outer[:256] == b"\x55" * 256
        assert outer[256 : 256 + 512] == raw_a[128 : 128 + 512]
        assert outer[256 + 512 :] == b"\x55" * (2048 - 768)

        # 3. Typed `array.array('f')` zero-copy read (itemsize == 4, non-byte format!).
        typed_out = array.array("f", [0.0] * 256)
        assert client.pread_into("/shard_b.f32", 0, typed_out) == 256 * 4
        assert list(typed_out) == list(floats_b[:256])

        # 4. Empty `0`-byte buffer (`P2-3` NULL pointer guard).
        empty = bytearray(0)
        assert client.pread_into("/shard_a.f32", 0, empty) == 0
        assert client.read_ranges_into([], empty) == 0

        # 5. Vectorized `read_ranges_into` spanning both files into a typed `array('f')`!
        scattered = array.array("f", [0.0] * 32)
        ranges = [
            ("/shard_a.f32", 10 * 4, 16 * 4, 0),
            ("/shard_b.f32", 20 * 4, 16 * 4, 16 * 4),
        ]
        assert client.read_ranges_into(ranges, scattered) == 32 * 4
        expected = list(floats_a[10:26]) + list(floats_b[20:36])
        assert list(scattered) == expected


def _dataset_worker_fn(
    dataset: ZulufsDataset,
    parent_session_id: int,
    worker_idx: int,
    num_epochs: int,
    out_queue: Any,
) -> None:
    rng = random.Random(1000 + worker_idx)
    pid = os.getpid()
    seen_sids: set[int] = set()
    indices = list(range(len(dataset)))
    for _epoch in range(num_epochs):
        rng.shuffle(indices)
        for idx in indices:
            data = dataset[idx]
            expected_val = struct.pack("<Q", idx) * 64
            assert data == expected_val, f"worker {pid} idx {idx} mismatch"
            seen_sids.add(dataset.worker_session_id())
    assert len(seen_sids) == 1, f"expected 1 reused session per worker, got {seen_sids}"
    sid = next(iter(seen_sids))
    assert sid != parent_session_id, "forked child MUST NOT reuse parent session_id"
    dataset.close()
    out_queue.put((pid, sid))


def test_fork_safe_dataset_multi_worker_10_epochs(mount_daemon_sock: str) -> None:
    # Seed 16 dataset samples in a single shard file using a live parent client BEFORE fork().
    parent = ZulufsClient(mount_daemon_sock)
    parent_sid = parent.session_id()
    sample_size = 512
    num_samples = 16
    blob = b"".join(struct.pack("<Q", i) * 64 for i in range(num_samples))
    h, _ = parent.create("/train_shard.bin", 0o644, len(blob))
    assert parent.pwrite_handle(h, 0, blob) == len(blob)
    parent.fsync(h)
    parent.close(h)

    samples = [("/train_shard.bin", i * sample_size, sample_size) for i in range(num_samples)]
    dataset = ZulufsDataset(mount_daemon_sock, samples)
    # Invariant: dataset opened ZERO sessions prior to `fork()`!
    assert dataset._client is None

    ctx = multiprocessing.get_context("fork")
    q = ctx.Queue()
    workers = [
        ctx.Process(target=_dataset_worker_fn, args=(dataset, parent_sid, w, 10, q))
        for w in range(4)
    ]
    for p in workers:
        p.start()
    for p in workers:
        p.join(timeout=30)
        assert p.exitcode == 0, f"fork worker exited with {p.exitcode}"

    results = [q.get(timeout=5) for _ in range(4)]
    pids = {pid for pid, _ in results}
    sids = {sid for _, sid in results}
    assert len(pids) == 4
    assert len(sids) == 4
    assert parent_sid not in sids

    # Parent session MUST remain 100% intact after children forked and closed!
    assert parent.session_id() == parent_sid
    check = bytearray(sample_size)
    assert parent.pread_into("/train_shard.bin", 5 * sample_size, check) == sample_size
    assert check == struct.pack("<Q", 5) * 64
    parent.close_session()


def _chaos_victim_worker(sock: str, ready_evt: Any) -> None:
    c = ZulufsClient(sock)
    buf = bytearray(4096)
    ready_evt.set()
    while True:
        c.pread_into("/chaos_seed.bin", 0, buf)


def _chaos_survivor_worker(sock: str, expected: bytes, out_q: Any) -> None:
    c = ZulufsClient(sock)
    buf = bytearray(len(expected))
    for _ in range(40):
        n = c.pread_into("/chaos_seed.bin", 0, buf)
        assert n == len(expected)
        assert buf == expected
    c.close_session()
    out_q.put("ok")


def test_sigkill_worker_chaos_zero_corruption(mount_daemon_sock: str) -> None:
    seed = bytes((i * 37 + 11) & 0xFF for i in range(8192))
    with ZulufsClient(mount_daemon_sock) as c:
        h, _ = c.create("/chaos_seed.bin", 0o644, len(seed))
        assert c.pwrite_handle(h, 0, seed) == len(seed)
        c.fsync(h)
        c.close(h)

    ctx = multiprocessing.get_context("fork")
    evts = [ctx.Event() for _ in range(2)]
    victims = [
        ctx.Process(target=_chaos_victim_worker, args=(mount_daemon_sock, evts[i]))
        for i in range(2)
    ]
    q = ctx.Queue()
    survivors = [
        ctx.Process(target=_chaos_survivor_worker, args=(mount_daemon_sock, seed, q))
        for _ in range(2)
    ]
    for p in victims:
        p.start()
    for e in evts:
        assert e.wait(timeout=10), "victim worker failed to connect"
    for p in survivors:
        p.start()

    # Abruptly SIGKILL both victim processes mid-flight!
    time.sleep(0.05)
    for p in victims:
        os.kill(p.pid, signal.SIGKILL)
    for p in victims:
        p.join(timeout=10)
        assert p.exitcode == -signal.SIGKILL

    # Surviving workers MUST finish with zero deadlock and zero corruption!
    for p in survivors:
        p.join(timeout=20)
        assert p.exitcode == 0
    assert [q.get(timeout=5) for _ in range(2)] == ["ok", "ok"]


def test_multi_rank_checkpoint_writer_and_symlink_escape_rejection(
    mount_daemon_sock: str,
) -> None:
    with ZulufsClient(mount_daemon_sock) as admin:
        admin.mkdir("/ckpts", 0o755)
        admin.mkdir("/ckpts/step_100", 0o755)

        # `#D064` symlink mount-root escape rejection -> PermissionError (EACCES)!
        with pytest.raises(PermissionError):
            admin.symlink("../../../etc/passwd", "/ckpts/step_100/escape_rel")
        with pytest.raises(PermissionError):
            admin.symlink("/etc/passwd", "/ckpts/step_100/escape_abs")
        # Valid in-mount relative symlink succeeds!
        admin.symlink("../step_100", "/ckpts/latest")
        assert admin.readlink("/ckpts/latest") == "../step_100"

    # 4 ranks atomically commit checkpoints via `ZulufsStorageWriter` (`.tmp -> rename`).
    expected_by_rank: dict[int, bytes] = {}
    for rank in range(4):
        p1 = bytes([(rank * 17 + i) & 0xFF for i in range(4096)])
        p2 = bytes([(rank * 53 + i) & 0xFF for i in range(4096)])
        expected_by_rank[rank] = p1 + p2
        with ZulufsStorageWriter(
            mount_daemon_sock, "/ckpts/step_100", rank=rank
        ) as writer:
            ino, size = writer.write_shard(
                f"rank_{rank}.safetensors", [p1, memoryview(p2)], expected_size=8192
            )
            assert ino > 1
            assert size == 8192

    # Read back all 4 ranks atomically via `ZulufsStorageReader`!
    with ZulufsStorageReader(mount_daemon_sock) as reader:
        for rank, expected in expected_by_rank.items():
            path = f"/ckpts/step_100/rank_{rank}.safetensors"
            st = reader.stat(path)
            assert st.size == 8192
            buf = bytearray(8192)
            assert reader.read_into(path, 0, buf) == 8192
            assert buf == expected


def test_multithreaded_shared_client_and_dataset_slice_bounds(
    mount_daemon_sock: str,
) -> None:
    seed = bytes((i * 19 + 3) & 0xFF for i in range(4096))
    with ZulufsClient(mount_daemon_sock) as shared:
        h, _ = shared.create("/mt_shared.bin", 0o644, len(seed))
        assert shared.pwrite_handle(h, 0, seed) == len(seed)
        shared.fsync(h)
        shared.close(h)

        # 4 concurrent Python threads sharing ONE `ZulufsClient` across `py.detach(...)`
        # MUST NOT raise `RuntimeError: Already borrowed`!
        errors: list[BaseException] = []

        def worker(tid: int) -> None:
            try:
                buf = bytearray(512)
                for step in range(20):
                    off = ((tid * 7 + step) % 8) * 512
                    n = shared.pread_into("/mt_shared.bin", off, buf)
                    assert n == 512
                    assert buf == seed[off : off + 512]
            except BaseException as exc:
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(t,)) for t in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=15)
        assert not errors, f"concurrent shared client errors: {errors}"

    # Verify `ZulufsDataset.read_into` bounds a larger reusable scratch buffer to sample `length`.
    ds = ZulufsDataset(mount_daemon_sock, [("/mt_shared.bin", 256, 128)])
    scratch = bytearray(b"\xAA" * 512)
    n = ds.read_into(0, scratch)
    assert n == 128
    assert scratch[:128] == seed[256:384]
    assert scratch[128:] == b"\xAA" * (512 - 128)
    ds.close()


def test_chunk_kv_and_vllm_kv_connector_zero_copy(mount_daemon_sock: str) -> None:
    from zulufs import ZulufsChunkKv, ZulufsKvConnector, compute_prefix_hash_128

    p1 = compute_prefix_hash_128([101, 202, 303, 404])
    p2 = compute_prefix_hash_128([101, 202, 303, 999])
    p_miss = compute_prefix_hash_128([7, 8, 9])

    block1 = bytes((i * 13 + 5) & 0xFF for i in range(40_960))
    block2 = bytes((i * 29 + 7) & 0xFF for i in range(40_960))

    with ZulufsKvConnector(
        mount_daemon_sock,
        model_id="deepseek-v3-mla",
        dtype="bf16",
        tp_size=8,
        kv_namespace_id=77,
    ) as conn:
        assert conn.store_kv_block(p1, memoryview(block1)) == 1
        assert conn.store_kv_block(p2, block2) == 1

        dst1 = bytearray(40_960)
        assert conn.load_kv_block(p1, dst1) == 40_960
        assert dst1 == block1

        # CacheMiss returns None cleanly without raising!
        dst_miss = bytearray(40_960)
        assert conn.load_kv_block(p_miss, dst_miss) is None

        # Batch load into pre-allocated writable bytearrays!
        b1, b2, bm = bytearray(40_960), bytearray(40_960), bytearray(40_960)
        res = conn.batch_load_kv_blocks([p1, p2, p_miss], [b1, b2, bm])
        assert res == [40_960, 40_960, None]
        assert b1 == block1
        assert b2 == block2

        assert conn.evict_kv_block(p1) is True
        assert conn.load_kv_block(p1, dst1) is None

        # Per-entry `ttl_ms` expiration returns clean `None` (`CacheMiss`) once expired.
        p_ttl = compute_prefix_hash_128([9001, 9002, 9003])
        assert conn.store_kv_block(p_ttl, block1, ttl_ms=600) == 1
        assert conn.load_kv_block(p_ttl, dst1) == 40_960
        assert dst1 == block1
        time.sleep(0.75)
        assert conn.load_kv_block(p_ttl, dst1) is None

        # `ttl_ms == 0` is rejected cleanly with `ValueError`.
        with pytest.raises(ValueError):
            conn.store_kv_block(p_ttl, block1, ttl_ms=0)

    # Direct `ZulufsChunkKv` check with 128-bit integer prefix hash and `ttl_ms`.
    with ZulufsChunkKv(mount_daemon_sock, kv_namespace_id=88) as kv:
        raw = bytes([0x3C] * 8192)
        assert kv.put(0x5A5A, 0x123456789ABCDEF0_FEDCBA9876543210, raw) == 1
        out = bytearray(8192)
        assert kv.get_into(0x5A5A, 0x123456789ABCDEF0_FEDCBA9876543210, out) == 8192
        assert out == raw
        assert kv.delete(0x5A5A, 0x123456789ABCDEF0_FEDCBA9876543210) is True

        assert kv.put(0x5A5A, 0xCAFEBABE, raw, ttl_ms=600) == 1
        assert kv.get_into(0x5A5A, 0xCAFEBABE, out) == 8192
        time.sleep(0.75)
        assert kv.get_into(0x5A5A, 0xCAFEBABE, out) is None

