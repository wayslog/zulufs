---
status: accepted
---

# Algorithmic `Stripe Seed` routing with sparse `ENOSPC` overrides and exponential write-reservation watermarks

Each `InodeAttr` embeds a `16-Byte` deterministic `Stripe Seed` (`{ alloc_view_id: u32, stripe_width: u16, flags: u16, seed: u64 }`) referencing a content-immutable free-capacity-weighted `AllocView` (`2,048` virtual-chain slots = `4 KiB` per view, minted strictly on chain-addition topology events or `>= 20%` capacity skew with a `>= 1 h` cooldown and fetched lazily on demand by `alloc_view_id` for permanent client caching rather than broadcast in `ChainEpoch` deltas) associated with `Chain Table`, so clients and metadata nodes compute `(StripeSeed, chunk_idx) -> ChainId` in `O(1)` with zero rows in `ChunkStripe` for normal files while tilting new writes proportionally toward emptier chains after scale-out. Virtual `ChainId`s remain permanent for the lifetime of the cluster: incremental `1–2` host expansions and host/drive decommissions migrate replicas in the background via the `ProbationCatchUp -> TailSyncing` (`Tail Learner`) state machine without deleting virtual `ChainId`s or invalidating historical `Stripe Seed`s. `ChunkStripe` stores only sparse per-chunk override entries when a target chain returns soft `ENOSPC` (triggered at the virtual slice's soft new-allocation watermark while preserving `max(1 GiB/slice, 1%)` internal CoW turnover slots and `>= max(8 GiB, 5% drive)` `RocksDB` XFS headroom; see ADR-0002) or `ReadOnlyDegraded` (flagged by `has_stripe_overrides` in `InodeAttr`). Before writing beyond the currently persisted `ChunkAllocMap` boundary on `zulufs-storage`, clients advance the reservation watermark on `zulufs-meta` upfront (`expected_size` in one shot on `CreateFile`, or exponential `1 -> 8 -> 64 -> 256`-chunk windows for streaming writes), trim untouched tail reservations cleanly on normal `close()`, and on crashed-writer `ClientSessionLease` expiry (`writer_count == 0`) enqueue `[ceil(size / 64 MiB) .. reserved)` into `Graveyard` `FreeChunkIfExists` so pre-crash storage allocations never leak.

## Considered Options

- **Mandatory per-chunk KV rows in `ChunkStripe`**: requires `163,840` Raft KV entries for a single `10 TiB` file and per-chunk metadata allocation RPCs on streaming writes.
- **Unreserved blind writes to `zulufs-storage` relying solely on cluster-wide orphan fsck**: permanently leaks `Physical Slot`s until a full-cluster reverse scan runs whenever a writer crashes before `close()` and the partial file is unlinked.

## Consequences

- `99.99%` of files require `0` `ChunkStripe` reads or writes regardless of file size (and skip `PurgedInodeBitmap` compaction filtering on `unlink`), while `expected_size` Checkpoint writes incur `0` mid-stream metadata RPCs and unknown-size `16 GiB` streaming writes require only `3` watermark-extension RPCs with zero crash-induced orphan slot leaks.
- When an already-allocated chunk must redirect to a new chain (due to `ENOSPC` or a `ReadOnlyDegraded` chain; see ADR-0012), the destination `Head` hydrates unmodified sub-blocks directly from the source chain via RDMA while `zulufs-meta` writes a `RedirectedTombstone` on surviving source replicas and persists a `DeferredChunkReclaimQueue` record in `g{gid}_state` (`LockAndOrphan`).
