---
status: accepted
---

# Embedded Multi-Raft metadata over a dynamic-`ColumnFamily` async KV layer (`RocksDB`)

We manage cluster topology and filesystem metadata with embedded `openraft` consensus groups (`PlacementGroup` and sharded `NamespaceGroup`s) persisted through an asynchronous `zulufs-kv` storage layer (`KvEngine` for point/batch/RMW/snapshot operations and `DirIndexStore` for directory indexing), backed in production by `RocksDbEngine` (with an in-memory `MemoryEngine` for deterministic unit and chaos tests). This eliminates mandatory external databases while isolating per-group consensus state, hot block metadata, and small-file payloads across native `RocksDB` Column Families on each physical NVMe drive.

## Considered Options

- **Stateless metadata servers over external FoundationDB / TiKV** (DeepSeek 3FS / JuiceFS pattern): simplifies cross-shard SSI transactions, but imposes heavy operational deployment complexity and a `1.5–2+ ms` cross-network transaction commit floor.
- **Whole-namespace-in-DRAM Raft master** (Curvine / DAOS MD-on-SSD Phase 1 pattern): delivers ultra-fast lookups, but caps total file count rigidly at single-server physical DRAM limits.
- **Separate `RocksDB` instances per Raft group or synchronous blocking calls on reactor threads**: fragments DRAM across dozens of independent MemTables/caches, multiplies concurrent WAL `fsync`s per drive, and blocks pinned network/disk event loops on cold SST reads.

## Consequences

- `KvEngine` exposes first-class dynamic **Column Families** (`CfId`, with `CfKind::{PointKv, DirIndex}` and per-CF WAL/cache/TTL policies) backed by a single `MultiThreaded` `RocksDB` instance per physical NVMe drive (sharing one group-commit WAL, `WriteBufferManager`, `max_total_wal_size`, rate-limited compaction pool, and partitioned block cache). On `zulufs-meta`, co-located consensus groups dynamically allocate three isolated CFs per group (`g{gid}_raft`, `g{gid}_state`, `g{gid}_dir`), enabling `O(1)` physical `drop_cf`/`truncate_cf` and group-scoped `InstallSnapshot` (`state` + `dir` via `SstFileWriter` and `IngestExternalFile`) without disturbing `Vote` election safety or sibling groups.
- Both `KvEngine` and `DirIndexStore` are natively `async`, return `Send` futures (returning `Poll::Ready` synchronously on `MemTable`/`BlockCache` `ReadTier::kBlockCacheTier` hits with `pin_l0_filter_and_index_blocks_in_cache` enabled on metadata CFs, while offloading cold SST misses onto a dedicated bounded per-drive SST reader pool rather than global `spawn_blocking` and re-verifying per-slice chunk mutation epochs upon waking before pinning DMA), and share a unified cross-CF atomic `KvWriteBatch` (committing `g{gid}_dir`, `g{gid}_state`, and `g{gid}_raft` in one `RocksDB` `WriteBatch` WAL frame). Hot-read point records (`LocalChunkMeta`, `InodeAttr`, `DirectoryPartition` metadata) always write full-value `Put`s to preserve `MemTable` `O(1)` read short-circuiting and coupled multi-key state transitions, restricting `RocksDB` `MergeOperator` (`rmw`) strictly to RAM-mirrored bitmaps (`SliceSegMeta` and `PurgedInodeBitmap`) with idempotent bit operations, associative `PartialMergeMulti`, and automatic full-value `Put` base-checkpoints every `4,096` deltas per key.
