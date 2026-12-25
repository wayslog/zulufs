---
status: accepted
---

# Two-stage `Graveyard Inode` slot reclamation and `Dense | Sparse` chunk maps without KV range scans

We keep `zulufs-kv`'s L1 `KvEngine` strictly free of ordered range scans, tracking allocated file chunks via an adaptive `ChunkAllocMap` (`Dense { chunk_count: u32 }` inline in `InodeAttr` by default, promoting to a single-key `RoaringBitmap` only when sparse holes are written) and reclaiming deleted files through a two-stage `Graveyard Inode` lifecycle. Foreground `unlink` commits `O(1)` in Raft by moving the closed unlinked inode record into a persisted graveyard queue; a background reclaimer then frees `Physical Slot`s across `CRAQ Chain` storage nodes first, and only after all storage slots confirm release moves the `InodeId` into a Raft-persisted `PurgedInodeBitmap` consumed by `KvCompactionFilter`.

## Considered Options

- **Scanning and range-deleting per-chunk keys in `RocksDB` on foreground `unlink` / `truncate`**: writing millions of point tombstones or `DeleteRange` range tombstones across LSM levels causes severe `Seek` read amplification, compaction stalls, and Raft `apply()` head-of-line blocking during periodic multi-terabyte Checkpoint rotations.
- **Feeding `KvCompactionFilter` immediately on foreground `unlink` with an in-memory bitmap**: silently drops `ChunkStripe` routing records before `zulufs-storage` nodes are told to free their `Physical Slot`s (leaking terabytes of NVMe flash during periodic Checkpoint rotation) and loses uncompacted tombstones across Raft leader restarts.
- **Probing `0..ceil(size / 64 MiB)` blindly on sparse files**: triggers `1.6M+` wasted KV point lookups when reclaiming or reading `100 TiB` sparse `mmap` files with only a handful of allocated chunks.

## Consequences

- `ChunkAllocMap` persists pre-write chunk reservation watermarks (routing over-reserved tail ranges `[ceil(size / 64 MiB) .. reserved)` through `Graveyard` `FreeChunkIfExists` when a crashed writer's `ClientSessionLease` expires so partially written storage slots never leak), and deleting a million-chunk file writes at most `2` small Raft log entries (`Graveyard` enqueue + optional `PurgedInodeBitmap` insertion when `has_stripe_overrides` is set; see ADR-0011) instead of `1,000,000` delete tombstones.
- File shrinks (`open(O_TRUNC)` and non-zero `truncate(new_size)`) keep `ChunkId = (InodeId, ChunkIndex)` unchanged and commit in `O(1)` on `zulufs-meta` (`0` foreground storage RPCs) by incrementing `InodeAttr.truncate_seq` (carried on writes into `LocalChunkMeta`), recording `pending_zero_offset` when a boundary chunk is straddled, and enqueuing asynchronous `Graveyard` tail reclamation: after a write-lease drain window, `Graveyard` zero-fills only the single straddled `4 KiB` block via `DIO_OVERWRITE` (updating its `4 KiB` `CRC32C`), clears upper `subblock_valid_bitmap` bits to return whole `2 MiB` tail sub-blocks to `FreeSlot` without ever calling `FALLOC_FL_PUNCH_HOLE` (clearing `pending_zero_offset`; any rare concurrent expand waits `< 1 ms` for that single sector zero-fill), and reclaims whole tail chunks strictly carrying `local.truncate_seq < cutoff_seq` so newly rewritten chunks are never deleted.
- Sparse hole reads short-circuit in `O(1)` from the cached `RoaringBitmap` so clients zero-fill `/dev/shm` locally with zero storage RPCs.
