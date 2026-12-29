---
status: accepted
---

# Per-drive `Storage Target` fault domains with fixed virtual allocator slices mapped `M:1` to pinned workers

Each physical NVMe SSD on a `zulufs-storage` host is registered as an independent `Storage Target` owning one drive-local `KvEngine` instance (partitioned into isolated `chunk_meta`, `tiny_kv`, and `ephemeral_meta` Column Families sharing one group-commit WAL and dynamic buffer pool) alongside a format-time fixed count `V` (default `16`) of virtual allocator slices whose `16 GiB` segment files are created lazily. At startup, the node's `W` pinned worker threads claim virtual allocator slices exclusively (`M:1`), and `Placement Group` constructs `CRAQ Chain` triplets across `Storage Target`s on three distinct physical hosts.

## Considered Options

- **Literal per-thread (`--workers W`) on-disk segment directories**: couples on-disk `ChunkId` routing directly to the runtime thread flag, causing `ChunkNotFound` errors or stranded data whenever operators resize container CPU limits (`--workers`).
- **Whole-host `Storage Target` sharing a single multi-drive KV instance**: causes one degraded or dead SSD's WAL latency to stall all healthy SSDs on the host and amplifies single-drive failure recovery to the entire server's `32–64 TiB` capacity.
- **One KV instance per virtual allocator slice (`128+` KV instances per host)**: fragments DRAM across hundreds of independent MemTables, block caches, and background flush/compaction contexts.

## Consequences

- Single-drive failures isolate cleanly to `1/D` of host capacity without stalling sibling drives, while keeping KV engine instances bounded to `1 × D` per server (one `KvEngine` per physical NVMe drive with isolated per-CF segments and cache priorities).
- Because each virtual allocator slice is owned exclusively by one core-pinned single-threaded worker (`M:1`, dispatched by `slice_id % W` onto thread-local `!Send` `SliceState` without cross-core mutex contention) paired with its own Linux `io_uring` `FixedBuffers` ring—alongside synchronous `Poll::Ready` `BlockCache` `active_dma_pins` acquisition, pre-`.await` `in_flight_chunk_ops` registration + post-`.await` chunk-mutation-epoch re-verification across cold-SST async offloads (ADR-0001), and dual-level `ENOSPC` capacity reserves (`>= max(8 GiB, 5% drive)` XFS headroom for `RocksDB` + `max(1 GiB/slice, 1% slice)` internal CoW turnover reserve; see ADR-0002)—slot allocation remains `100%` lock-free and race-free across cores while allowing `--workers` to scale up or down freely across restarts with zero data migration.
- `AlignedBufferPool` Super-Regions are partitioned disjointly across the `W` worker `io_uring` instances (`AlignedBufferPool::new_partitioned`), keeping aggregate kernel `RLIMIT_MEMLOCK` at `1x` total pool size rather than `W × pool_size`. On Linux, `StorageTarget::open_rocksdb` and `zulufs-storage serve` default to per-worker `io_uring` `FixedBuffers` and fail fast with actionable `RLIMIT_MEMLOCK` / `CAP_IPC_LOCK` / seccomp diagnostics on misconfigured hosts instead of silently degrading to `PortableIoDriver`, unless explicit portable fallback (`--portable-io` / `IoDriverMode::Portable`) is requested.
