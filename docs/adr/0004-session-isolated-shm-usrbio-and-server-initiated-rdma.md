---
status: accepted
---

# Session-isolated `/dev/shm` USRBIO with DMA Quarantine Queues and server-initiated RDMA

High-throughput clients (`zulufs-py` and `ChunkKvClient`) bypass kernel VFS copies via per-session `/dev/shm` rings (`USRBIO Session`) bound to a UNIX domain socket with the local Mount Daemon, paired with server-initiated one-sided `IBV_WR_RDMA_WRITE` (for reads) and `IBV_WR_RDMA_READ` (for writes) and a timeout Quarantine Queue. Unmodified applications share the same Mount Daemon through `/dev/fuse` (or Linux 6.14 `FUSE_URING`).

## Considered Options

- **Out-of-tree kernel module (`.ko`) or local DPDK polling daemon** (Lustre / WEKA pattern): breaks immutable Kubernetes GPU operating systems and burns dedicated host CPU cores and HugePages permanently.
- **`LD_PRELOAD` syscall interception** (DAOS `pil4dfs` pattern): fails silently on statically linked Rust/Go binaries and direct `io_uring` callers, and risks RDMA page-table corruption across `PyTorch DataLoader` `fork()`.
- **Single global unowned `/dev/shm` MPSC ring and immediate slab reuse on timeout**: deadlocks the ring poller or leaks bitmap slabs permanently when a worker receives `SIGKILL`/OOMKill, allows cross-tenant shared-memory snooping, and suffers silent remote RDMA DMA-after-free tensor corruption when a delayed storage node writes to a timed-out `rkey` offset.

## Consequences

- Worker processes carry zero `ibverbs` contexts (`100%` `fork()`-safe); when a worker dies abruptly, kernel `EPOLLHUP` on its session socket lets the Mount Daemon reclaim all slabs owned by that session.
- Timed-out slabs remain isolated in the Quarantine Queue until the old RDMA Queue Pair transitions through hardware error/reset flush, guaranteeing zero late-DMA corruption.
- Local USRBIO mutations explicitly invalidate co-located Mount Daemon caches and trigger kernel VFS entry/inode invalidations when FUSE caching is active.
- Compute nodes run a single shared Mount Daemon by default (sharing the RDMA QP pool, `Chain Table`, and local NVMe `L1` read cache across co-located pods via isolated `USRBIO Session`s), keying `L1` cached chunks by `(InodeId, data_generation, chunk_idx)` validated once on `open()` (`close-to-open` consistency with zero per-read revalidation RPCs).
