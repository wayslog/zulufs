# Tier-0 DRAM Ring: Pre-Registered Multi-MiB Super-Region Cache, Async Watermark Spill, and Chunk KV TTL Expiry

This document describes the architecture, invariants, wire contracts, and daemon configuration of `Tier0DramRing` and `Chunk KV` TTL expiration implemented for [Issue #15](https://github.com/wayslog/zulufs/issues/15) in accordance with `CONTEXT.md` and `ADR-0005`.

## 1. Architecture Overview

`Tier0DramRing` (`crates/zulufs-storage/src/ephemeral/tier0_dram_ring.rs`) is the pre-registered host memory ring buffer on each `Storage Target` absorbing hot `DurabilityPolicy::Ephemeral1NoFsync` `Chunk KV` reads and writes (`40 KiB–64 MiB`) in RAM with zero SSD flash wear while below the high watermark.

### 1.1 Pre-Registered `AlignedBufferPool` / Super-Region Backing

- Rather than allocating fixed heap `Vec<u8>` slots, `Tier0DramRing` is backed by an RDMA-registerable `AlignedBufferPool` (`crates/zulufs-io/src/buffer_pool.rs`) composed of `2 MiB`-aligned anonymous `mmap` `SuperRegion`s (`DEFAULT_SUPER_REGION_BYTES = 64 MiB`).
- Default capacity (`Tier0DramRingConfig::default()`) is `1 GiB` (`16 × 64 MiB` Super-Regions, configurable to multi-GiB capacities via `--dram-ring-mb` or `Tier0DramRing::with_pool`).
- `Tier0DramRing::buffer_pool()` and `Tier0DramRing::super_region_iovecs()` expose the exact `libc::iovec` array required by `RdmaContext::open` (`ibv_reg_mr`) and Linux `io_uring_register_buffers`.
- Variable-size `Chunk KV` payloads (`1 B..=64 MiB`, e.g., `40 KiB` DeepSeek MLA, `256 KiB` GQA, `2–64 MiB` vLLM/LMCache blocks) are partitioned into `1..=32` immutable `FixedBufSlice` segments (`16 KiB / 64 KiB / 256 KiB / 2 MiB` sub-classes):
  - Payloads `<= 2 MiB` occupy a single contiguous `FixedBufSlice` (`PinnedDramRead::as_contiguous_slice()`).
  - Payloads `> 2 MiB ..= 64 MiB` occupy up to `32` `2 MiB`-aligned `FixedBufSlice` segments (`PinnedDramRead::segments()`), eliminating external fragmentation across mixed block sizes and aligning 1-to-1 with `<= 2 MiB` RDMA RMA window streaming and `Slot2M64M` NVMe spills.

### 1.2 `DMA Read Lease` (`active_dma_pins`) & Anti-ABA Guards

- Every `Tier0DramRing::get_pinned_or_spill` DRAM hit acquires a CQE-completion-bounded `DramDmaReadLease` (`active_dma_pins.fetch_add(1, AcqRel)`) bundled with `Arc<[FixedBufSlice]>` in `PinnedDramRead`.
- `PinnedDramRead` declares `segments` before `lease` so `FixedBufSlice` references drop strictly before `active_dma_pins` decrements.
- Because `FixedBufSlice`s are immutable once frozen:
  - Overwriting or deleting a currently pinned key detaches the old entry into `detached_pins` without mutating in-flight DMA buffers; its `SuperRegion` slots return to `AlignedBufferPool` automatically once the last `PinnedDramRead` drops.
  - Background watermark eviction never evicts any entry with `active_dma_pins > 0`. If an entry becomes DMA-pinned while an async NVMe spill is in flight, the background worker retains the hot entry in DRAM and cleans up the redundant NVMe spill.
  - Exact `O(active-spills)` `in_flight_spills: HashMap<ChunkKvKey, u64>` sequence tokens abort superseded NVMe spills (`anti_aba_aborts`) and delete stale disk state so stale bytes can never resurrect as valid hits.

## 2. High-Watermark (`80%`) Asynchronous Background NVMe Spill

- `StorageRpcServer::start_with_dram_ring` spawns a per-target `BackgroundSpillHandle` via `Tier0DramRing::spawn_bg_spill_worker`.
- **Below `high_watermark_pct` (`80%` default)**: foreground `ChunkKvPut` completes purely in RDMA-registered Super-Region DRAM with **zero SSD writes** (`ephemeral_writes == 0`).
- **Crossing `high_watermark_pct` (`>= 80%`)**:
  1. Foreground `ChunkKvPut` allocates `FixedBufSlice`s outside the ring mutex, installs the entry in DRAM, notifies `spill_notify`, and returns immediately **without awaiting NVMe I/O**.
  2. The background spill worker wakes asynchronously, first drops any expired unpinned DRAM entries in place with **zero NVMe writes**, and then spills oldest unpinned warm entries (Second-Chance Clock order) to NVMe (`Fifo4K` for `< 2 MiB`, two-phase `Slot2M64M` for `>= 2 MiB`) until occupancy drops to `<= low_watermark_pct` (`60%` default).
  3. Only if burst writes exhaust the full `20%` headroom (`100%` physical pool exhaustion) or all entries hold active `DMA Read Lease`s does a foreground write seamlessly bypass to NVMe ephemeral spill.

## 3. End-to-End `Chunk KV` TTL Expiry (`ttl_ms`)

Optional per-entry `ttl_ms: Option<u64>` is propagated across every layer:

| Layer | Type / Field | Behavior |
| :--- | :--- | :--- |
| Python SDK (`bindings/zulufs-py`) | `ZulufsKvConnector.store_kv_block(..., ttl_ms=...)`, `ZulufsChunkKv.put(..., ttl_ms=...)` | Accepts optional `ttl_ms: Optional[int]` (`None` = no per-request TTL; `0` raises `ValueError`) and forwards via `USRBIO Session` SHM ABI. |
| USRBIO SHM ABI (`zulufs-usrbio`) | `SqEntry::flags` (`SQE_FLAG_CHUNK_KV_HAS_TTL`) + `SqEntry::offset` | Encodes `Option<u64>` with zero ABI breakage (`64 B` `SqEntry`); rejects `Some(0)` with `InvalidArgument`. Single-SQE `USRBIO` Chunk KV transfers are bounded by session `slab_size` (`<= 2 MiB` default per SQE), whereas direct `ChunkKvClient` transfers stream `> 2 MiB ..= 64 MiB` payloads over multi-window `<= 2 MiB` RMA windows with whole-block `xxh3_64` verification. |
| Mount Daemon (`zulufs-fuse`) | `UsrbioBridgeConfig::chunk_kv_max_ttl_ms` (`--chunk-kv-max-ttl-ms`) | Enforces daemon max TTL ceiling (`min(ttl_ms, max_ttl_ms)`) before forwarding to `ChunkKvClient`. |
| Wire RPC (`zulufs-common`, `zulufs-client`) | `ChunkKvPutReq::ttl_ms`, `ChunkKvPutResp::effective_ttl_ms`, `ChunkKvGetResp::xxh3_64_digest`, `ChunkKvBatchGetReq::max_item_len` | Encoded via `1-Byte`-versioned compact binary codec (`COMPACT_CODEC_VERSION_V1 = 0x01`, raw `opt_bytes` slices, zero `serde_json` on hot path) and propagated across inline (`<= 64 KiB`), single-window RMA (`<= 2 MiB`), and multi-window RMA (`> 2 MiB ..= 64 MiB`) puts/gets; inline `ChunkKvGet` is bounded to `<= 64 KiB` (`TINY_KV_MAX_BYTES`) and `ChunkKvBatchGet` is sub-batched to `<= 512 KiB` raw bytes/RPC (`<= 1024` items/RPC). Multi-window `ChunkKvPut` staging on `StorageRpcServer` enforces non-evicting `128 MiB` per-peer (`32` streams) / `256 MiB` global (`64` streams) admission control with `5 s` idle / `60 s` max lifetime (returning `ZulufsError::Busy` on Window 0 when saturated while preserving active streams), paired with bounded Window-0 exponential backoff (`1..=8 ms`, up to `5 s`) and non-tripping HRW spillover on `ChunkKvClient`. |
| Tier-0 DRAM Ring (`zulufs-storage`) | `Tier0DramRingConfig::max_ttl_ms` (`--chunk-kv-max-ttl-ms`), `default_ttl_ms` | Clamps to daemon ceiling; anchors monotonic `expires_at_ms = monotonic_now_ms().saturating_add(effective_ttl_ms)` strictly at publication time (immune to NTP wall-clock jumps and pre-install hashing/retry latency). |
| NVMe Ephemeral Spill (`zulufs-storage`) | `EphemeralWriteReq::expires_at_ms`, `EphemeralEntryMeta::{Fifo4K, Slot2M64M}` | Persisted in WAL-bypass `ephemeral_meta` CF (wiped in `O(1)` on startup); multi-window (`> 2 MiB`) `SpillHit` reads are staged in a bounded per-peer read-continuation cache (`<= 128 MiB`) on `StorageRpcServer` for `1.0x` NVMe I/O. |

### Expiration Semantics

- **Lazy read-time expiration**: when `monotonic_now_ms() > expires_at_ms` (`expires_at_ms != 0`):
  - `Tier0DramRing::get_pinned_or_spill` lazily drops expired DRAM entries (`ttl_dram_drops`) or expired `spill_index` entries (`ttl_spill_drops`) and returns `Tier0GetOutcome::Miss` (`CacheMiss`) immediately without touching NVMe.
  - `StorageTarget::read_ephemeral` checks `entry.is_expired_at(monotonic_now_ms())` before issuing disk I/O, freeing RAM allocator slots (`EphemeralFifoRing` / `EphemeralLargeSlotAllocator`) and returning `EphemeralReadOutcome::CacheMiss` with zero SSD reads.
- **Zero-wear RAM drop during watermark eviction**: background sweeps and watermark evictions purge expired unpinned DRAM entries in place (`ttl_dram_drops`) **before** selecting any live warm block for NVMe spilling, ensuring expired entries never consume SSD write bandwidth or flash endurance.

## 4. Daemon CLI Flags

- `zulufs-storage serve`:
  - `--dram-ring-mb <MiB>` (default `1024`, rounded to a multiple of `2 MiB`): pre-registered Tier-0 DRAM Ring capacity.
  - `--dram-high-watermark-pct <1..=99>` (default `80`): high watermark percentage triggering background async NVMe spilling.
  - `--chunk-kv-max-ttl-ms <ms>` (default `86400000`, 24 h): storage daemon max `ttl_ms` ceiling.
- `zulufs-mount`:
  - `--chunk-kv-max-ttl-ms <ms>` (default `86400000`, 24 h): Mount Daemon max `ttl_ms` ceiling enforced on `USRBIO Session` `ChunkKvPut` requests.

## 5. Rollout & Wire Compatibility

- **Storage / Client coordinated cutover (pre-1.0 `v0.1.0`)**: `COMPACT_CODEC_VERSION_V1` (`0x01`) encodes RPC payloads positionally without field tags. Because `ChunkKvPutReq` / `ChunkKvPutResp` / `ChunkKvGetResp` / `ChunkKvBatchGetReq` gained new fields (`stream_id`, `expected_xxh3_64`, `ttl_ms`, `effective_ttl_ms`, `xxh3_64_digest`, `max_item_len`), upgrade `zulufs-storage` and `ChunkKvClient` / `zulufs-mount` together rather than mixing pre- and post-PR #25 binaries.
- **USRBIO daemon-before-client order**: Upgrade `zulufs-mount` before any USRBIO client emitting `SQE_FLAG_CHUNK_KV_HAS_TTL`, because older daemons ignore `sqe.offset` and truncate upper `sqe.flags` bits.
- **Non-tripping `Busy` spillover semantics**: Under `replicas = 1`, when the primary HRW target returns transient `Busy` past `window0_busy_max_wait`, writes/reads/deletes spill over to the next healthy HRW candidate (`replicas.clamp(1, 3) + 2`). This is tailored for immutable content-addressed prefix hashes (`ADR-0005`); mutating or deleting an existing key while the primary is transiently `Busy` may expose a stale copy on the primary until TTL expiry or eviction.
