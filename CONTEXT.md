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
The cluster-wide consensus authority that tracks Storage Target liveness, capacity watermarks, and chain topology versions, publishing the Chain Table rather than allocating individual file blocks on the hot path.
_Avoid_: Master Node, Cluster Controller, Block Allocator, Mgmtd

**Chain Table**:
A versioned, cluster-cached directory mapping permanent virtual replication chains to ordered triplets of Storage Targets on distinct physical hosts, paired with content-immutable free-capacity-weighted allocation views fetched on demand so Namespace Groups and clients resolve file stripes locally without per-file coordination.
_Avoid_: CRUSH Map, Ring Map, Partition Table

**Inode Lock**:
A lease-bounded, consensus-persisted whole-file advisory lock coordinating concurrent readers and writers across nodes and leader failovers.
_Avoid_: Byte-Range Lock, LDLM Lock, Token, Ephemeral RAM Lock

**Client Session Lease**:
A node-aggregated, non-overlapping liveness lease between a Mount Daemon and a Namespace Group governing all open write handles, client write-buffer capabilities, Inode Locks, and Orphan Inodes held by that compute node.
_Avoid_: Per-File Heartbeat, Unbounded Open Counter, Eternal Write Pin

**Orphan Inode**:
An unlinked file whose link count has reached zero while at least one client open lease remains active, persisted for deferred space reclamation once the last lease closes or expires.
_Avoid_: Silly-Renamed File, Stray Inode, Zombie File, Sustained Inode

**Graveyard Inode**:
A deleted file with zero remaining links and zero open leases, persisted in a deferred reclamation queue until all of its Physical Slots on storage nodes are confirmed freed.
_Avoid_: Stray Inode, Tombstone File, Orphan Inode, Unlinked Blob

**Trash Entry**:
A soft-deleted file or directory retained within a time-bounded recovery window while still counting against its directory quota, automatically purging oldest-first into a Graveyard Inode either when its retention window expires or when new writes would otherwise exceed that quota.
_Avoid_: Graveyard Inode, Orphan Inode, Recycle Bin File, Soft Tombstone

**Cross-Shard Outbox**:
A consensus-persisted delivery queue on a Namespace Group that reliably forwards asynchronous cross-shard metadata mutations with deduplicated at-least-once semantics so foreground directory operations commit without two-phase blocking.
_Avoid_: Distributed 2PC Log, Best-Effort Async Queue, Ephemeral Event Bus

**Quota Grant**:
A bounded allowance of byte and inode capacity pre-allocated from a quota root's home Namespace Group to another Namespace Group hosting split Directory Partitions or child directories, enabling local hard-quota enforcement and shrinking or recalling unused allowance near exhaustion.
_Avoid_: Async Soft Quota, Global Quota Lock, Unbounded Overdraft

**Negative Dentry**:
A client-cached record proving that a specific filename did not exist under a parent directory at a given directory generation.
_Avoid_: Missing File Cache, Bloom Miss, Tombstone Entry

### Data Layout & Replication

**Chunk**:
The fixed `64 MiB` logical unit of file striping and versioned replication addressing within a file (`(InodeId, ChunkIndex)`).
_Avoid_: Block, Slice, Extent, Segment, Object

**Stripe Seed**:
A compact per-inode deterministic routing seed (referencing the file's birth allocation view in the Chain Table) that resolves any Chunk index to a virtual CRAQ Chain locally without storing per-chunk mapping rows unless a redirect override occurs.
_Avoid_: Extent Tree, Per-Chunk Block List, Physical Disk Pointer

**Tiny KV Payload**:
Write-once sealed small-file content (`<= 64 KiB`) stored inside an isolated key-value column family on a Storage Target, promoting into a Physical Slot upon any subsequent persisted mutation rather than repeatedly rewriting payloads in the key-value store.
_Avoid_: Inline Payload, Data-on-MDT, Tail Slice, Deferred Blob

**Storage Target**:
A single physical NVMe drive fault domain on a storage host owning one drive-local key-value store (partitioned into isolated metadata and Tiny KV column families) alongside a fixed set of virtual allocation slices claimed exclusively by runtime worker threads.
_Avoid_: Whole-Node OSD, Shared-Disk Pool, Thread-Bound Directory

**Physical Slot**:
A pre-zeroed disk allocation unit inside a Storage Target's virtual allocation slice (`256 KiB` sub-slots, composable `2 MiB` Medium Slots, or `64 MiB` Large Slots) that stores non-tiny file data on media without cross-engine multi-block tail packing.
_Avoid_: Physical Chunk, Disk Block, Slab Page, Needle

**Pipeline Sub-block**:
The `2 MiB` streaming transfer unit used to pipeline network DMA and local disk writes across a replication chain before a full Chunk finishes transferring.
_Avoid_: Packet, Frame, Slice, Page, Fragment

**CRAQ Chain**:
An ordered triplet of Storage Targets (`Head`, `Mid`, `Tail`) on distinct physical hosts replicating a Chunk under Write-All, Read-Any linearizable chain replication, where unfinished writes are `Dirty` and tail-committed writes are `Clean`.
_Avoid_: Raft Data Group, Raid Group, Buddy Mirror, Replica Set

**Chain Epoch**:
A monotonically increasing fencing token issued whenever a CRAQ Chain's membership changes, validated on every data-plane RPC to reject writes and reads from partitioned stale views.
_Avoid_: Term, Generation, View Number, OSDMap Epoch

**Target Lease**:
A non-overlapping, causally anchored liveness lease between a Storage Target and the Placement Group whose local read-serving deadline strictly expires before the coordinator's chain-reconfiguration grace window, preventing partitioned replicas from serving stale Read-Any reads.
_Avoid_: Symmetric Heartbeat Timeout, Wall-Clock Lease, Unbounded Keepalive

**Tail Learner**:
A non-voting catching-up Storage Target that pulls historical mutations off-path during flap-dampening probation before attaching briefly behind the active Tail to drain residual writes without serving Read-Any reads until promoted.
_Avoid_: Mid-Chain Splice Replica, Immediate Active Replica, Read-Repair Proxy

**Shadow Slot**:
Secondary Physical Slot capacity temporarily allocated only for the modified sub-blocks (or sub-slot unit) when overwriting an already `Clean` Chunk, locally hydrating untouched byte ranges within that unit while sharing unmodified sibling sub-blocks zero-copy so concurrent lock-free readers finish reading the prior committed version without torn bytes or full-chunk copy amplification.
_Avoid_: Full-Chunk Clone, Double Buffer, Undo Log, Snapshot Block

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
A lock-free, hardware-completion-bounded in-flight reference pin on a Tier-0 DRAM Ring entry, Tiny KV page, or Physical Slot that forbids in-place recycling until the storage worker's outbound RMA send completion arrives.
_Avoid_: Guessed Timestamp Lock, Reader Mutex, Pin Lock, Reference File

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

**Client-Facing PD**:
The hardware-isolated RDMA Protection Domain (`ibv_pd`) on a Storage Target bound exclusively to compute-node Mount Daemon Queue Pairs with `IBV_ACCESS_LOCAL_WRITE` only, never exporting remote memory keys (`rkey`) so untrusted clients cannot initiate remote reads or writes against storage memory.
_Avoid_: Shared Server PD, Client Remote PD, Unisolated RDMA PD

**Peer-Cluster PD**:
The hardware-isolated RDMA Protection Domain (`ibv_pd`) on a Storage Target bound exclusively to authenticated storage-to-storage Queue Pairs with `IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_WRITE`, enabling zero-copy CRAQ Chain forwarding and peer chunk hydration without exposing storage memory to client Queue Pairs.
_Avoid_: Global Cluster PD, Unauthenticated Peer PD, Open Rkey Pool

**FD Holder**:
A minimal, non-upgrading companion process that holds the `/dev/fuse` file descriptor across planned graceful Mount Daemon restarts and closes it immediately on unexpected daemon crashes to prevent uninterruptible kernel hangs.
_Avoid_: Watchdog, Supervisor, Hot-Swap Proxy
