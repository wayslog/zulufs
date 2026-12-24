---
status: accepted
---

# Two-stage `Graveyard Inode` slot reclamation and `Dense | Sparse` chunk maps without KV range scans

We keep `zulufs-kv`'s L1 `KvEngine` strictly free of ordered range scans, tracking allocated file chunks via an adaptive `ChunkAllocMap` (`Dense { chunk_count: u32 }` inline in `InodeAttr` by default, promoting to a single-key `RoaringBitmap` only when sparse holes are written) and reclaiming deleted files through a two-stage `Graveyard Inode` lifecycle. Foreground `unlink` commits `O(1)` in Raft by moving the closed unlinked inode record into a persisted graveyard queue; a background reclaimer then frees `Physical Slot`s across `CRAQ Chain` storage nodes first, and only after all storage slots confirm release moves the `InodeId` into a Raft-persisted `PurgedInodeBitmap` consumed by `KvCompactionFilter`.

## Considered Options

- **Adding global ordered range-scan indexing to `KvEngine` and `rasterkv` (`F2Kv`)**: requires maintaining an out-of-core sorted structure on NVMe (either LSM sorted runs with compaction spikes or disk B+Tree/Bw-Tree page splits with `4 KiB` random RMW), sacrificing `rasterkv`'s core `O(1)` hash and `~1.0x` write-amplification advantage for an operation unused by `95%+` of traffic.
- **Feeding `KvCompactionFilter` immediately on foreground `unlink` with an in-memory bitmap**: silently drops `ChunkStripe` routing records before `zulufs-storage` nodes are told to free their `Physical Slot`s (leaking terabytes of NVMe flash during periodic Checkpoint rotation) and loses uncompacted tombstones across Raft leader restarts.
- **Probing `0..ceil(size / 64 MiB)` blindly on sparse files**: triggers `1.6M+` wasted KV point lookups when reclaiming or reading `100 TiB` sparse `mmap` files with only a handful of allocated chunks.

## Consequences

- Deleting a million-chunk file writes only `2` small Raft log entries (`Graveyard` enqueue + `Purged` transition) instead of `1,000,000` delete tombstones, while reclaiming storage NVMe space within seconds.
- Sparse hole reads short-circuit in `O(1)` from the cached `RoaringBitmap` so clients zero-fill `/dev/shm` locally with zero storage RPCs.
