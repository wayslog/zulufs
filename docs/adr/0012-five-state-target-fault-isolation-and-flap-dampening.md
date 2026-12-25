---
status: accepted
---

# Five-state `Storage Target` fault isolation, non-overlapping `Target Lease`s, and `RFC 7196` flap dampening

`Placement Group` governs `Storage Target`s and `CRAQ Chain`s through a five-state lifecycle (`Serving`, `DegradedSlow`, `FencedOffline`, `ProbationCatchUp -> TailSyncing`, and `EvictedRebuilding`) backed by causally anchored non-overlapping `Target Lease`s (`1.5 s` send-anchored local read self-lock strictly `< 2.5 s` coordinator grace window, re-checked before posting `RDMA_WRITE`, plus `boot_instance_id` crash detection) and a `< 1 ms` `PendingDirty` splice handshake before opening writes on a reconfigured `Chain Epoch`. Slow-disk gray failures use queue-depth-normalized local `io_uring` peer latency ratios (`Perseus`/`IASO`) and cross-rack directed peer witnessing (`Panorama`) gated by cluster `min_up_ratio` / `min_in_ratio` circuit breakers, while flapping targets undergo `RFC 7196` continuous half-life penalty decay (`H = 180 s`) with correlated rack-bounce exemptions and `< 2`-replica survival preemption.

## Considered Options

- **Symmetric `2.0 s` heartbeat timeout and immediate active re-admission on recovery**: allows partitioned replicas to serve stale `Read-Any` data under clock drift or ACK delay, and lets a single flapping optical link or dying SSD trigger unbounded `Chain Epoch` reconfiguration storms.
- **Absolute `3 s` end-to-end write stall fencing and discrete `3-strike -> 30 min` hard quarantine**: causes cascading cluster-wide fencing avalanches during `10,000`-GPU Checkpoint FTL GC waves and locks out entire racks for `30 min` after brief ToR switch bounces (`RFC 2439` pathology).
- **In-memory `Tail` delta bitmap and immediate foreground `Learner` attachment**: loses resync deltas if `Tail` restarts, misses `Graveyard` deletes and residual `Dirty` slots, and exposes foreground Checkpoint barriers to gray-failure stalls during probation.

## Consequences

- Active chains persist a range-scan-free `16,384`-entry `ChainMutationLog` ring inside each `ChunkMetaStore` atomic write batch (falling back to a `~6 MiB` key-only `(ChunkId, committed_version)` snapshot diff for `> 10 min` outages, including single-shot `< 70%` mid-rebuild pivots, guaranteed `100%` free of out-of-order sub-block version-inversion holes by `Tail`'s per-chunk `prev_chunk_v == committed_version` ordered `CommitClean` retirement and ascending-`v` `PendingDirty` splice replay; see ADR-0003); returning targets soak and pull deltas completely off-path (`ProbationCatchUp`, `0` `Chain Epoch` bumps) before attaching as a `Tail Learner` (`TailSyncing`, `250 ms` fast circuit breaker) for `< 1 s`.
- Hard media/WAL errors (`EIO` / `EROFS` / `ENODEV`) trigger `< 1 s` self-fencing straight into `EvictedRebuilding`, while chains reduced to a single healthy replica enter `ReadOnlyDegraded` (`min_write_replicas = 2`, retaining `LastServing` lineage) and seamlessly redirect writes to healthy 3-replica chains via server-driven RDMA sub-block hydration, `RedirectedTombstone`s, and `DeferredChunkReclaimQueue`.
