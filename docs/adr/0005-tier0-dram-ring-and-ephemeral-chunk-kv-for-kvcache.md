---
status: accepted
---

# Tier-0 DRAM Ring, hot-prefix multi-replica, and DMA Read Leases for `Ephemeral1NoFsync` Chunk KV

Inference KVCache offloading (`ChunkKvClient`) and scratch directories use `DurabilityPolicy::Ephemeral1NoFsync`, routing content-addressed blocks via weighted Rendezvous Hashing over the `Mount Daemon`'s cached `Placement Group` five-state `Storage Target` map first into a pre-registered **Tier-0 DRAM Ring** on storage nodes (spilling only warm evicted blocks asynchronously to power-of-two NVMe Physical Slots), writing `K = 2..3` deterministic hash-offset replicas for hot shared prefixes, and guarding all server-initiated `RDMA_WRITE` reads with CQE-completion-bounded **DMA Read Leases** (`active_dma_pins`).

## Considered Options

- **Direct `O_DIRECT` NVMe writes with `NoFsync` only**: `O_DIRECT` bypasses the OS page cache and writes `100%` of KVCache bytes straight to NAND flash even without `fsync`, burning `10+ DWPD/day` (destroying enterprise TLC SSDs in months) and bottlenecking on `6–14 GB/s` SSD media speeds.
- **Pure 1-replica consistent-hash scattering across 128+ causal chunks**: creates single-drive hotspots on shared System Prompts and suffers a `>70%` broken-prefix recomputation cliff under Transformer causal attention whenever any single node experiences a `P99` stall.
- **Separate dedicated KVCache cluster** (standalone Mooncake Store + separate training FS): strands NVMe/DRAM capacity across training and RL rollout phases and duplicates pinned RDMA memory registrations.

## Consequences

- `Chunk KV` addresses blocks with a fixed `256-bit` (`32-Byte`) composite key `(KvNamespaceId: u64, ModelLayoutSalt: u64, PrefixHash128: u128)`—where `KvNamespaceId` is injected by the local Mount Daemon per `USRBIO Session` and `ModelLayoutSalt` binds model weights/dtype/TP geometry—eliminating cross-model tensor corruption and cross-tenant prompt snooping/poisoning with zero `Tier-0 DRAM Ring` alignment padding overhead.
- `80%–90%+` of hot KVCache traffic is served from DDR5 memory at RAM bandwidth with zero NAND wear, while warm long-horizon prefixes spill smoothly to NVMe (`>= 2 MiB` blocks into `ChunkEngine` slots; `< 2 MiB` blocks such as `40 KiB` MLA caches coalesced into `4 KiB`-aligned append-only Ephemeral FIFO ring segments without touching `zulufs-kv` payloads). Ephemeral segment block bitmaps live purely in worker RAM (`0` `RocksDB` WAL writes; on storage daemon startup `truncate_cf(ephemeral_meta)` runs in `< 2 ms` `O(1)` and resets all `SegmentRole::Ephemeral` segments cleanly with zero orphan leaks or pre-crash torn reads), and every block carries a zero-extra-disk-I/O whole-block `xxh3_64` digest verified on NVMe spill read-back—converting any mismatch into a clean `CacheMiss` on `Chunk KV` (or explicit `EIO` on POSIX `Ephemeral1NoFsync` scratch files) to prevent silent `NaN` tensor poisoning.
- `DMA Read Leases` increment an in-flight pin count (`active_dma_pins`) before posting `IBV_WR_RDMA_WRITE` (or TCP send) and decrement it on the same core's CQE completion (or `< 500 ms` QP error-drain flush), eliminating guessed-timestamp races under PFC congestion while releasing pins immediately (`~15 µs`) on completion; meanwhile, hitting a `FencedOffline` or `DegradedSlow` target on `Chunk KV` bypasses instantaneously (`< 10 µs` replica switch or fast `CacheMiss` on reads so TTFT never stalls, and next-healthy-target spillover on writes).
