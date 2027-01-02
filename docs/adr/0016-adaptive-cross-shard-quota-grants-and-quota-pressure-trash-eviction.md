---
status: accepted
---

# Adaptive cross-shard `Quota Grant` batching and quota-pressure `Trash Entry` eviction

> Note: This ADR fulfills the adaptive cross-shard `Quota Grant` and `Trash Entry` eviction specification originally referenced as `ADR-0015` in Issue #17; it was renumbered to `ADR-0016` after PR #21 claimed `ADR-0014` (`docs/adr/0014-versioned-compact-binary-codec-and-linux-jemallocator.md`) and shifted Dual RDMA Protection Domains to `ADR-0015`.

When a quota-governed directory tree spans multiple `Namespace Group`s (via `Directory Partition` splits or cross-shard subdirectories), remote shards enforce hard `EDQUOT` limits locally by pre-allocating persisted **`Quota Grant`** batches (bytes and inodes) from the quota root's home `Namespace Group` rather than posting unchecked asynchronous `AdjustQuota` outbox deltas. Retained **`Trash Entry`** items continue to count against their directory's quota to prevent free-space abuse, but automatically purge oldest-first (`FIFO`) into `Graveyard Inode`s whenever new writes in that quota domain would otherwise fail with `EDQUOT`.

## Considered Options

- **Unchecked asynchronous `CrossShardOutbox` quota deltas on non-home shards**: keeps cross-shard `create` latency local, but disables `EDQUOT` enforcement on every remote partition—allowing runaway workloads or agents to write unbounded terabytes past a directory's hard quota.
- **Synchronous cross-shard quota RPC on every remote `create` or write growth**: enforces exact limits without grant state, but adds a cross-shard Raft commit to every file creation inside a split directory.
- **Holding `Trash Entry` usage unevictable until TTL expiry (or crediting quota immediately on `unlink`)**: either causes rotating Checkpoint training jobs (`unlink` old shard + write new shard) to crash spuriously with `EDQUOT` while `--trash-hours > 0`, or lets tenants bypass directory quotas by repeatedly creating and unlinking large files into trash.

## Consequences

- `99.9%` of file creates and writes inside split quota trees commit locally in `1` Raft round-trip against the shard's cached `Quota Grant`, while grants automatically step down and recall idle allowances once remaining root headroom drops below `10%` so hard quotas never overshoot or strand capacity prematurely.
- `SetDirQuota` and concurrent `Directory Partition` splits atomically persist `SetPartitionQuotaRoot` propagation items inside the same Raft `Cross-Shard Outbox` batch while `QuotaRootLedger` tracks per-shard synced `quota_epoch` watermarks for synchronous and background compensatory grant recalls across `bounded <-> unlimited` transitions.
- `Trash Entry` records are indexed by expiration timestamp order rather than full-prefix Raft scans, and `Cross-Shard Outbox` deduplication markers (`op_id` watermarks) prune monotonically once acknowledged by the sender shard so `g{gid}_state` never accumulates unbounded historical tombstones.
