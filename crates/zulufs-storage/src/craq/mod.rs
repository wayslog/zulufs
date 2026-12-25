//! Epoch-fenced 3-replica CRAQ replication engine (`ADR-0003`, `ADR-0012`):
//! - `replica_fsm`: `ChunkHeadCoordinator` (safe lock masks + post-CRC version stamping),
//!   `TailCommitQueue`, and `SpliceGate` (`spliced_epoch`)
//! - `pipeline`: `Head -> Mid -> Tail` write/truncate/delete forwarding (`ClientHop1 -> ChainHop2 ->
//!   TailHop3`), strict `<= 64 KiB` inline / `<= 2 MiB` RMA wire discipline, `4b` `250 ms` CB, and
//!   server-driven `CraqHydrateRedirect`
//! - `version_arbiter`: `Read-Any` clean fast path, `Tail` self-short-circuit, `50 µs` micro-batched
//!   `CraqQueryCommittedVersion`, and peer bit-rot failover
//! - `chain_healing`: `< 1 ms` `Epoch E+1` `Splice Handshake` (`Present | Absent`), off-path `4a`
//!   catch-up (`ChainMutationLog` + `CraqFetchChunkDigest(digest_base_seq)`), and on-path `4b`
//!   gap-fill + `e4b_cut_seq` pre-promotion drain

pub mod chain_healing;
pub mod pipeline;
pub mod replica_fsm;
pub mod version_arbiter;

pub use replica_fsm::{ChunkHeadCoordinator, SpliceGate, SubblockLockGuard, TailCommitQueue};
pub use version_arbiter::VersionArbiterBatcher;
