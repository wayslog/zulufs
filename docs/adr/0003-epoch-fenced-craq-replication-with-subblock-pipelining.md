---
status: accepted
---

# Epoch-fenced 3-replica CRAQ with `2 MiB` sub-block pipelining and virtual-channel credits

Durable Chunks (`DurableCraq3`) replicate across three storage nodes (`Head -> Mid -> Tail`) via CRAQ (`Write-All, Read-Any`) streamed in `2 MiB` Pipeline Sub-blocks, enforced by mandatory `Chain Epoch` fencing tokens, a `32-bit` sub-block validity bitmap in `LocalChunkMeta`, microsecond Hedged Reads across clean replicas, and per-hop (`Hop-1/2/3`) partitioned `AlignedBufferPool` credits.

## Considered Options

- **Primary-secondary star replication** (Ceph RADOS pattern): requires the primary node to transmit two egress copies, cutting effective Checkpoint write throughput per NIC in half.
- **Online Erasure Coding on the hot write path** (WEKA / DAOS EC pattern): reduces raw flash cost, but introduces sub-stripe read-modify-write penalties, complex distributed parity transaction recovery, and multi-node degraded-read tail latency spikes.
- **Unfenced CRAQ with parallel persistence-and-forward**: allows partitioned stale `Head` nodes to accept split-brain writes or serve stale `Clean(v-1)` data after power-cycling, and deadlocks under symmetric Checkpoint incast when `Hop-1` allocations exhaust buffer credits needed by `Hop-2/3`.

## Consequences

- All three replicas serve linearizable reads directly (`3x` aggregate read bandwidth), and Hedged Reads mask single gray-failure slow SSDs on reads.
- `Head` autonomously issues monotonic `ChunkVersion = (ChainEpoch, LocalSeq)` numbers and serializes in-flight `Dirty` pipelines per chunk locally (`0` `zulufs-meta` RPCs on data writes); `Head` and `Mid` must persist local `Dirty(v)` metadata and sub-block bytes before acknowledging upstream `WriteAck`, and `Dirty` reads fall back to pulling committed bytes from `Tail` whenever the queried replica lacks the full committed version.
- Cold sealed `64 MiB` Chunks remain eligible for asynchronous background transcoding to `ISA-L` Erasure Coding in a later phase (`v0.4+`) behind a grace-epoch layout transition.
