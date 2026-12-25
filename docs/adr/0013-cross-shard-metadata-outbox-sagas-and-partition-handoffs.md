---
status: accepted
---

# Cross-shard metadata atomicity via Raft-persisted outbox sagas and epoch-fenced partition handoffs

Because `InodeId`s stay pinned to their birth `Namespace Group` while `Directory Partition` splits place `DirEntry` rows onto other `Namespace Group`s (ADR-0008) without external FoundationDB/TiKV transactions (ADR-0001), we use four workload-matched protocols for cross-shard consistency:
1. **Cross-shard `unlink` (Persisted Outbox Saga)**: the directory partition's `Namespace Group` atomically deletes the `DirEntry` and writes a persisted `CrossShardOutbox` `DecrementNlink(op_id, home_shard, inode_id)` record in one local `KvWriteBatch` (acknowledging the client immediately in `1` Raft commit), then reliably delivers it to the home `Namespace Group`, which deduplicates by `op_id` before decrementing `nlink` into `OrphanInode` / `GraveyardInode`.
2. **`Directory Partition` half-split (Narrow-Range Freeze-Ship-Switch)**: the source shard freezes writes only on the migrating upper hash sub-range (`~1.34 MiB`), streams the entries into the destination shard's Raft state machine with an incremented `DirPartitionEpoch`, and atomically flips its partition range table before deleting migrated local rows.
3. **Cross-shard `rename` and `link` (Ordered Two-Phase Intent)**: the destination directory shard acts as coordinator, acquiring short lease-bounded intent locks in deterministic `(ShardId, InodeId)` order (plus ancestor-chain cycle checks on directory renames) backed by a persisted `RenameIntent` record.
4. **Split-directory (`K > 1`) `rmdir` (`FreezeEmptyPartition` Fencing)**: unsplit directories (`K == 1`, `99.9%` of cases) verify `local_dentry_count == 0` locally on their home shard in one step; formerly split directories (`K > 1`) first run short-lease `FreezeEmptyPartition` across all `K` partition shards (atomically checking `local_dentry_count == 0` and marking each partition `Deleting` to reject racing `create`s, or rolling back with `ENOTEMPTY`) before unlinking the directory entry from its parent and dropping the `K` empty partition rows via `CrossShardOutbox`.

## Considered Options

- **Synchronous blocking Two-Phase Commit (2PC) for all cross-shard operations including `unlink`**: doubles Raft commit latency and holds cross-shard locks across leader failovers during bulk `rm -rf` of split multi-million-file directories.
- **Migrating `InodeAttr` records alongside `DirEntry` rows on directory split**: breaks `O(1)` `InodeId >> 48` home-shard routing for open file handles and cross-directory hardlinks.

## Consequences

- Bulk deletion of split directories retains single-shard `1`-RTT foreground throughput with zero dangling dentries and zero leaked inodes across arbitrary dual-shard leader failovers.
