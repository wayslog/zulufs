---
status: accepted
---

# Home-shard-encoded `InodeId`s with `xxh3` hash-range `Directory Partition`s

We encode each 64-bit `InodeId` as `[16-bit HomeShardId | 48-bit LocalSeq]` so an inode's attributes, stripe mappings, locks, and orphan/graveyard state stay permanently pinned to its birth `Namespace Group`, while a directory's entries are organized into one or more mutually exclusive 16-bit `xxh3(filename)` hash-range `Directory Partition`s. Directories start as a single co-located partition (`[0x0000..0xFFFF]`) by default, support explicit pre-sharding policies (`zulufs.dir_shards = 2^k`), and automatically split any partition exceeding the dentry threshold (`65,536` entries) in half across `Namespace Group`s by migrating only the lightweight `DirEntry` records (`~1.34 MiB`) while leaving existing inodes in place.

## Considered Options

- **Whole-directory pinning to a single `Namespace Group`**: keeps intra-directory creates local, but turns flat multi-million-file datasets and `10,000`-rank single-directory Checkpoint bursts into a single-Raft-leader bottleneck.
- **Lexical filename range partitioning (`{a..b}`, `{c..d}`)**: provides disjoint ranges, but suffers severe single-shard write hotspots on common AI sequential prefixes (`rank_00000..`, `frame_00000..`, timestamps).
- **Zero-migration multi-epoch overlays with historical Bloom filters**: avoids moving `DirEntry` rows on split, but accumulates stacked per-epoch filter probes and cross-node delete checks across cascading splits (`G_0 -> G_1 -> G_3 -> G_4`).

## Consequences

- `Directory Partition` hash intervals remain strictly disjoint across `Namespace Group`s at all times (`0` cross-node duplicate checks on `create`, `O(1)` inode home routing via `InodeId >> 48`, and `63-bit` signed `readdir` cursors encoded as `[15-bit hash_pos | 32-bit page_seq | 16-bit slot_idx]`).
- Once a directory spans multiple `Directory Partition`s (`K > 1`), parent directory `mtime`/`ctime` updates relax to asynchronous lazy rollup, while each partition maintains an exact Raft-committed `local_dentry_count` so `ls` enumeration and summed directory entry counts remain `100%` accurate; cross-shard `unlink`, `rename`/`link`, split-directory `rmdir`, and partition half-splits coordinate crash-atomically without external transaction managers via Raft-persisted outbox sagas, `FreezeEmptyPartition` fencing, and epoch-fenced narrow-range handoffs (see ADR-0013).
