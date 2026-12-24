---
status: accepted
---

# Consensus-persisted `InodeLock` and `OrphanInode` state without distributed byte-range write locks

`NamespaceGroup` persists whole-file advisory `InodeLock` leases (`flock`), `OrphanInode` records (unlinked-while-open files), and cross-directory hardlink `nlink` counts inside its Raft state machine (`KeySpace::LockAndOrphan`), and assigns file stripes locally from the cached `ChainTable`. We explicitly do **not** implement distributed overlapping byte-range POSIX write locks (`fcntl` byte ranges), cross-node shared writable `mmap`, or concurrent multi-node `O_APPEND`.

## Considered Options

- **Volatile leader-RAM lock and open-handle tables**: wipes active locks on Raft leader failover—either granting split-brain `LOCK_EX` locks that corrupt shared HuggingFace caches or freezing all locks on the shard for a `15–60s` grace period—and permanently leaks Physical Slots of open-unlinked files on failover.
- **Full distributed byte-range lock manager** (Lustre `LDLM` / GPFS Token Manager pattern): supports MPI-IO shared-file writes and non-WAL SQLite, but introduces severe lock-revocation storms during `10,000`-node Python `import` startups and massive protocol complexity for patterns unused by AI training/checkpointing (`1-Rank-per-Shard` write-once + atomic `rename`).
- **Centralized per-file `PlacementGroup` chunk allocation**: serializes `640,000+` chunk allocations during a `10,000`-GPU Checkpoint burst onto a single Raft group's WAL.

## Consequences

- HuggingFace Hub concurrent model downloads (`flock` + `symlink` + atomic `rename`) and `uv`/`pnpm` hardlink sandboxes survive Raft leader failovers with zero lock split-brain and zero orphan space leaks.
- `NamespaceGroup` grants an exclusive client write-buffering capability when a file has a single open writer (`writer_count == 1`) and automatically flushes/downgrades all writers to unbuffered write-through when concurrent writers open the file (`writer_count >= 2`), enabling lock-free parallel multi-node writes to disjoint `64 MiB` Chunks.
- Documentation and mount diagnostics must explicitly state that multi-node shared SQLite WAL (`*-shm` requires coherent physical shared memory) and parallel MPI-IO strided single-file `.h5` writes are unsupported by design.
