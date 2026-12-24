---
status: accepted
---

# Zero-inline `zulufs-meta`, isolated `TinyKV` (`<= 64 KiB`), and composable `ChunkEngine` slots

`zulufs-meta` stores zero regular-file payload bytes (`0 B` inline data, preventing metadata node capacity skew and cross-tier `uninline` transactions) and returns deterministic `Chunk 0` stripe seeding directly on `CreateFile` / `LookupOpen`. On `zulufs-storage`, sealed small files (`<= 64 KiB`) reside in a physically isolated `TinyKV` instance/CF (preventing payload churn from evicting `64-Byte` `LocalChunkMeta` records), while files `> 64 KiB` bypass `TinyKV` completely (`0` multi-block KV tail-packing per the OpenZFS rule) and allocate pre-zeroed `ChunkEngine` `Physical Slot`s (`256 KiB` sub-slots for `(64 KiB, 2 MiB]`, `1..32` chained `2 MiB` Medium Slots for `(2 MiB, 64 MiB)`, and `64 MiB` Large Slots with `O(1)` zero-copy demotion on random `pwrite`). Sub-`2 MiB` `Ephemeral1NoFsync` spills from `Tier-0 DRAM Ring` (such as `40 KiB` MLA KVCache blocks) pack into `4 KiB`-aligned append-only FIFO ring segments inside `ChunkEngine`.

## Considered Options

- **Metadata-server `<= 16 KiB` `Inline Payload` + 6-tier (`64K..64M`) single-slot copy-on-grow**: causes fatal `zulufs-meta` `ENOSPC` capacity skew and `64x` Raft WAL bloat on small-file datasets (mirroring CephFS's removed `inline_data` and Lustre `DoM` MDT exhaustion) while triggering up to 6 whole-slot copy promotions during sequential appends.
- **Storing `< 2 MiB` files and multi-block file tails inside the shared `LocalChunkMeta` KV store**: inflicts a `4.0x–5.0x` NVMe write-amplification cliff on streaming appends (Ceph BlueStore's `deferred write` trap), evicts millions of hot `64 B` `LocalChunkMeta` entries out of DRAM, and burns flash via LSM compaction on `40 KiB` KVCache spills.
- **Micro-extent `4 KiB` block engine without `TinyKV`**: avoids `RocksDB` read bounce-copies in M1–M4, but gives up sub-`4 KiB` byte-exact KV packing for tiny sealed configs/JSONs.

## Consequences

- Each per-core `16 GiB` `ChunkEngine` segment reserves a dedicated out-of-band `16 MiB` `CRC32C` checksum region (`4 B` per `4 KiB` block) and relies on `zulufs-kv` `LocalChunkMeta` as its sole persistent allocation authority; `TinyKV` records carry a `64 B`-aligned per-`4 KiB` `CRC32C` header and `(chunk_id, ver_be8)` MVCC keys (plus `PageDmaGuard` frame pinning for `rasterkv` RDMA reads).
- Shared `64 MiB / 2 MiB` segment pools enforce 4-layer anti-fragmentation: `partial_slabs[31..=1]` most-full-first packing, Durable vs Ephemeral slab segregation, seamless `64 MiB -> 32 x 2 MiB` scatter-gather fallback, and L3 idle evacuation of sparse (`popcount <= 3`) slabs.
