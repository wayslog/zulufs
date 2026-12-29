---
status: accepted
---

# Dual RDMA Protection Domains (`Client-Facing PD` vs `Peer-Cluster PD`) for zero-copy CRAQ and client isolation

> Note: This ADR fulfills the Dual RDMA Protection Domains specification originally referenced as `ADR-0014` in Issue #13; it was renumbered to `ADR-0015` after PR #21 claimed `ADR-0014` (`docs/adr/0014-versioned-compact-binary-codec-and-linux-jemallocator.md`).

Each `zulufs-storage` node registers its `AlignedBufferPool` Super-Regions under two hardware-isolated RDMA Protection Domains (`ibv_pd`): a **Client-Facing PD** (`IBV_ACCESS_LOCAL_WRITE` only, never minting or exposing remote memory keys) bound to all client Queue Pairs, and a **Peer-Cluster PD** (`IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_WRITE`) bound exclusively to storage-to-storage Queue Pairs. Paired with per-session `/dev/shm` `ibv_mr` registration on the `Mount Daemon` and zero-copy slice plumbing across `UsrbioBackend` and `ServerRmaResponder`, this resolves the hardware access conflict between server-initiated client transfers and one-sided inter-replica CRAQ pulls without exposing storage memory to untrusted clients.

## Considered Options

- **Single `IBV_ACCESS_LOCAL_WRITE`-only Protection Domain on storage nodes**: protects storage memory from clients, but causes immediate hardware `IBV_WC_REM_ACCESS_ERR` Queue Pair faults when `Mid`/`Tail` or `ProbationCatchUp` peers issue one-sided `IBV_WR_RDMA_READ` / `IBV_WR_RDMA_WRITE` transfers during CRAQ replication and chunk hydration.
- **Single remote-enabled Protection Domain relying on software not to send `rkey`s to clients**: allows any leaked or guessed `rkey` on a co-located or compromised client Queue Pair to read or overwrite arbitrary in-flight storage buffers across the entire node, since RDMA NICs enforce `rkey` access at the `(ibv_pd, ibv_mr)` boundary.
- **Two-sided `IBV_WR_SEND`/`RECV` messaging for inter-replica CRAQ forwarding or per-I/O Type-2 Memory Windows (`IBV_WR_BIND_MW`)**: either forces `Mid`/`Tail` to pre-post `2 MiB` receive rings with extra copy/flow-control complexity, or adds `2` extra WQE round-trips (`BIND_MW` + `LOCAL_INV`) to every client I/O.

## Consequences

- Even if a storage node's internal `Peer-Cluster PD` `rkey` were leaked to an untrusted compute node, the NIC hardware rejects any remote DMA attempt over a `Client-Facing PD` Queue Pair with `IBV_WC_REM_ACCESS_ERR` (`QP.pd != MR.pd`) or `IBV_WC_REM_INV_REQ_ERR` (when `qp_access_flags = 0` is checked first), preserving strict multi-tenant memory isolation alongside zero-copy `Head -> Mid -> Tail` and `/dev/shm` data paths.
- `UsrbioBackend`, `ZulufsClient`, and `ServerRmaResponder` pass pinned DMA buffer views (`ShmRegion` slab leases and `FixedBufSlice` / `FixedBufMut`) end-to-end rather than intermediate `Vec<u8>` or `Bytes` heap copies, while cleanly falling back to `TcpTransport` on hosts without RDMA HCAs.
