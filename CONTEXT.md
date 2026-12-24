# Zulufs

Cloud-native, user-space distributed all-flash file system and ephemeral KV store unifying high-throughput AI dataset reads, synchronous distributed checkpointing, disaggregated inference KVCache offloading, and POSIX sandbox workloads without out-of-tree kernel modules.

## Language

### Namespace & Metadata

**Namespace Group**:
A consensus-replicated partition of the metadata plane permanently owning the inode attributes, stripe mappings, advisory locks, and orphan records of inodes born on it, along with its assigned Directory Partitions.
_Avoid_: MDS, NameNode, Meta Shard, Metadata Bucket

**Directory Partition**:
A mutually exclusive filename-hash interval of a single directory's entries assigned to one Namespace Group, starting as a single partition per directory and splitting across Namespace Groups by policy or entry growth without relocating existing inodes.
_Avoid_: DirFrag, DNE Stripe, Lexical Range, Hash Bucket

**Placement Group**:
The cluster-wide consensus authority that tracks storage node liveness, capacity watermarks, and chain topology versions, publishing the Chain Table rather than allocating individual file blocks on the hot path.
_Avoid_: Master Node, Cluster Controller, Block Allocator, Mgmtd

**Chain Table**:
A versioned, cluster-cached directory mapping virtual replication chains to ordered storage node triplets so Namespace Groups and clients can resolve file stripes locally without per-file coordination.
_Avoid_: CRUSH Map, Ring Map, Partition Table

**Inode Lock**:
A lease-bounded, consensus-persisted whole-file advisory lock coordinating concurrent readers and writers across nodes and leader failovers.
_Avoid_: Byte-Range Lock, LDLM Lock, Token, Ephemeral RAM Lock

**Orphan Inode**:
An unlinked file whose link count has reached zero while at least one client open lease remains active, persisted for deferred space reclamation once the last lease closes or expires.
_Avoid_: Silly-Renamed File, Stray Inode, Zombie File, Sustained Inode

**Graveyard Inode**:
A deleted file with zero remaining links and zero open leases, persisted in a deferred reclamation queue until all of its Physical Slots on storage nodes are confirmed freed.
_Avoid_: Stray Inode, Tombstone File, Orphan Inode, Unlinked Blob

**Negative Dentry**:
A client-cached record proving that a specific filename did not exist under a parent directory at a given directory generation.
_Avoid_: Missing File Cache, Bloom Miss, Tombstone Entry

### Data Layout & Replication

**Chunk**:
The fixed `64 MiB` logical unit of file striping and versioned replication addressing within a file (`(InodeId, ChunkIndex)`).
_Avoid_: Block, Slice, Extent, Segment, Object

**Tiny KV Payload**:
Sealed small-file content (`<= 64 KiB`) stored directly inside a physically isolated key-value instance on storage nodes rather than occupying a pre-zeroed Physical Slot or metadata server record.
_Avoid_: Inline Payload, Data-on-MDT, Tail Slice, Deferred Blob

**Physical Slot**:
A pre-zeroed disk allocation unit inside a storage worker's local container (`256 KiB` sub-slots, composable `2 MiB` Medium Slots, or `64 MiB` Large Slots) that stores non-tiny file data on media without cross-engine multi-block tail packing.
_Avoid_: Physical Chunk, Disk Block, Slab Page, Needle

**Pipeline Sub-block**:
The `2 MiB` streaming transfer unit used to pipeline network DMA and local disk writes across a replication chain before a full Chunk finishes transferring.
_Avoid_: Packet, Frame, Slice, Page, Fragment

**CRAQ Chain**:
An ordered triplet of storage nodes (`Head`, `Mid`, `Tail`) replicating a Chunk under Write-All, Read-Any linearizable chain replication, where unfinished writes are `Dirty` and tail-committed writes are `Clean`.
_Avoid_: Raft Data Group, Raid Group, Buddy Mirror, Replica Set

**Chain Epoch**:
A monotonically increasing fencing token issued whenever a CRAQ Chain's membership changes, validated on every data-plane RPC to reject writes and reads from partitioned stale views.
_Avoid_: Term, Generation, View Number, OSDMap Epoch

**Shadow Slot**:
A secondary Physical Slot temporarily allocated when overwriting an already `Clean` Chunk so concurrent lock-free readers finish reading the prior committed version without torn bytes.
_Avoid_: Double Buffer, Undo Log, Snapshot Block, Slice Append

### Durability & Disaggregated KVCache

**Durability Policy**:
A per-directory inheritable and per-inode attribute selecting either three-replica crash-durable persistence (`DurableCraq3`) or single-replica soft-state storage (`Ephemeral1NoFsync`).
_Avoid_: Storage Class, QoS Tier, Cache Mode, Writeback Flag

**Chunk KV**:
A flat, content-addressed (`256-bit` composite key combining daemon-enforced tenant namespace, model layout salt, and `128-bit` prefix hash) read/write interface that bypasses the POSIX directory tree entirely to store and fetch soft-state inference KVCache blocks with TTL expiry.
_Avoid_: Object Store, S3 API, POSIX File Cache, Unscoped Global Hash

**Tier-0 DRAM Ring**:
The pre-registered host memory ring buffer on storage nodes that absorbs hot `Ephemeral1NoFsync` Chunk KV reads and writes in RAM with zero SSD flash wear, spilling only warm blocks asynchronously to Physical Slots.
_Avoid_: Page Cache, Writeback Buffer, MemTable, Block Cache

**DMA Read Lease**:
A microsecond-scale, lock-free timestamp reservation attached to a Tier-0 DRAM Ring entry or Physical Slot that forbids in-place recycling while a one-sided RDMA read is draining.
_Avoid_: Reader Mutex, Pin Lock, Reference File

### Client Access & Lifecycle

**Mount Daemon**:
The node-local user-space process hosting both the POSIX FUSE frontend and the shared-memory USRBIO engine over a unified client routing core and RDMA connection pool.
_Avoid_: Client Kernel Module, CSI Controller, Proxy Server, Frontend Container

**USRBIO Session**:
An isolated, per-client-group shared-memory submission/completion ring and slab lease bound to a UNIX domain socket so worker crashes trigger immediate kernel hangup detection and slab reclamation.
_Avoid_: Global SHM Ring, LD_PRELOAD Hook, Bypass Socket

**Quarantine Queue**:
A holding list in the Mount Daemon where timed-out shared-memory slabs wait until the associated remote RDMA queue pair is hardware-fenced, preventing late remote DMA writes from corrupting reused memory.
_Avoid_: Free List, Trash Pool, Dead Letter Queue

**FD Holder**:
A minimal, non-upgrading companion process that holds the `/dev/fuse` file descriptor across planned graceful Mount Daemon restarts and closes it immediately on unexpected daemon crashes to prevent uninterruptible kernel hangs.
_Avoid_: Watchdog, Supervisor, Hot-Swap Proxy
