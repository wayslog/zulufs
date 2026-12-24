---
status: accepted
---

# Embedded Multi-Raft metadata over a dual-layer async KV socket (`RocksDB` + `rasterkv v0.2+`)

We manage cluster topology and filesystem metadata with embedded `openraft` consensus groups (`PlacementGroup` and sharded `NamespaceGroup`s) persisted through a dual-layer async `zulufs-kv` socket (`KvEngine` for point/batch/RMW/snapshot operations and `DirIndexStore` for directory indexing), backed by `RocksDbEngine` (P0 baseline) and `RasterKvEngine` (`rasterkv v0.2+`). This eliminates mandatory external databases while decoupling upper state machines from LSM-Tree range-scan assumptions so storage and metadata nodes can eliminate LSM compaction tail-latency spikes via `rasterkv`.

## Considered Options

- **Stateless metadata servers over external FoundationDB / TiKV** (DeepSeek 3FS / JuiceFS pattern): simplifies cross-shard SSI transactions, but imposes heavy operational deployment complexity and a `1.5–2+ ms` cross-network transaction commit floor.
- **Whole-namespace-in-DRAM Raft master** (Curvine / DAOS MD-on-SSD Phase 1 pattern): delivers ultra-fast lookups, but caps total file count rigidly at single-server physical DRAM limits.
- **Single flat synchronous `KvEngine` with prefix scan**: leaks sorted-tree assumptions that force `rasterkv` into quadratic Copy-to-Tail write amplification on directory adjacency lists and block pinned reactor threads on cold reads.

## Consequences

- `KvEngine` remains strictly range-scan-free (preserving `rasterkv` `F2Kv`'s `O(1)` hash index and `~1.0x` write amplification); file stripe mappings use deterministic `(InodeId, ChunkIndex)` point keys paired with two-stage `Graveyard Inode` active slot reclamation and lazy `KvCompactionFilter` key cleanup (see ADR-0009).
- `RasterKvEngine` targets `rasterkv v0.2+` (`F2Kv` hot/cold index + `FasterLog` group-commit WAL + multi-key `AtomicBatch` + `PagedBag` `4 KiB` linked directory pages + zero-mutex local `io_uring` injection).
- Both `KvEngine` and `DirIndexStore` are natively `async`, return `Send` futures, and share a unified atomic `KvWriteBatch` (committing `DirEntry`, `InodeTable`, and Raft state in one WAL frame); `RasterKvEngine` preserves `Send` compatibility with zero mutexes by scoping `!Send` thread-local `LightEpoch` and local `io_uring` SQ borrows strictly before `.await` suspension points.
