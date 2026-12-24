---
status: accepted
---

# Tier-0 DRAM Ring, hot-prefix multi-replica, and DMA Read Leases for `Ephemeral1NoFsync` Chunk KV

Inference KVCache offloading (`ChunkKvClient`) and scratch directories use `DurabilityPolicy::Ephemeral1NoFsync`, routing content-addressed blocks first into a pre-registered **Tier-0 DRAM Ring** on storage nodes (spilling only warm evicted blocks asynchronously to power-of-two NVMe Physical Slots), writing `K = 2..3` deterministic hash-offset replicas for hot shared prefixes, and guarding all one-sided RDMA reads with lock-free **DMA Read Leases** (`dma_lease_until_tsc`).

## Considered Options

- **Direct `O_DIRECT` NVMe writes with `NoFsync` only**: `O_DIRECT` bypasses the OS page cache and writes `100%` of KVCache bytes straight to NAND flash even without `fsync`, burning `10+ DWPD/day` (destroying enterprise TLC SSDs in months) and bottlenecking on `6–14 GB/s` SSD media speeds.
- **Pure 1-replica consistent-hash scattering across 128+ causal chunks**: creates single-drive hotspots on shared System Prompts and suffers a `>70%` broken-prefix recomputation cliff under Transformer causal attention whenever any single node experiences a `P99` stall.
- **Separate dedicated KVCache cluster** (standalone Mooncake Store + separate training FS): strands NVMe/DRAM capacity across training and RL rollout phases and duplicates pinned RDMA memory registrations.

## Consequences

- `Chunk KV` addresses blocks with a fixed `256-bit` (`32-Byte`) composite key `(KvNamespaceId: u64, ModelLayoutSalt: u64, PrefixHash128: u128)`—where `KvNamespaceId` is injected by the local Mount Daemon per `USRBIO Session` and `ModelLayoutSalt` binds model weights/dtype/TP geometry—eliminating cross-model tensor corruption and cross-tenant prompt snooping/poisoning with zero `Tier-0 DRAM Ring` alignment padding overhead.
- `80%–90%+` of hot KVCache traffic is served from DDR5 memory at RAM bandwidth with zero NAND wear, while warm long-horizon prefixes spill smoothly to NVMe (`>= 2 MiB` blocks into `ChunkEngine` slots; `< 2 MiB` blocks such as `40 KiB` MLA caches coalesced into `4 KiB`-aligned append-only Ephemeral FIFO ring segments without touching `zulufs-kv` payloads).
- `DMA Read Leases` cause the ring/slot recycler to skip entries with in-flight `RDMA_WRITE` operations, preventing mid-DMA torn KVCache tensors without mutex contention.
