//! Layer 2 session-isolated `/dev/shm` USRBIO rings, `SCM_RIGHTS` FD passing, and multi-peer
//! watermarked DMA timeout Quarantine Queue (`ADR-0004`, `ADR-0007`).
//!
//! Strict Layer-2 DAG discipline:
//! - Client-only builds (`default-features = false`, used by `bindings/zulufs-py`) link ZERO
//!   `tokio`, ZERO `zulufs-transport`, ZERO `zulufs-io`, ZERO `zulufs-client`, and ZERO `ibverbs`.
//! - Daemon builds (`feature = "daemon"`, enabled by default in the workspace) add
//!   `slab_lease`, `quarantine`, and `session_daemon`.

pub mod ring_abi;
pub mod scm_rights;
pub mod session_client;

#[cfg(feature = "daemon")]
pub mod quarantine;
#[cfg(feature = "daemon")]
pub mod session_daemon;
#[cfg(feature = "daemon")]
pub mod slab_lease;

pub use ring_abi::{
    CqEntry, DEFAULT_CQ_CAPACITY, DEFAULT_READ_SLABS, DEFAULT_SLAB_SIZE, DEFAULT_SQ_CAPACITY,
    DEFAULT_WRITE_SLABS, MAX_USRBIO_COMPONENT_BYTES, MAX_USRBIO_PATH_BYTES,
    MAX_USRBIO_PATH_COMPONENTS, MAX_USRBIO_READ_RANGES_ITEMS,
    MAX_USRBIO_READ_RANGES_PATH_PAYLOAD_BYTES, MAX_USRBIO_READ_RANGES_UNIQUE_COMPONENTS,
    RING_ABI_VERSION, RING_FLAG_DAEMON_UPGRADING, RING_FLAG_SESSION_CLOSED, RING_MAGIC,
    ReadRangeSpec, RingHeader, ShmLayout, ShmRegion, SlabToken, SqEntry, UsrbioOp, errno_to_error,
    error_to_errno,
};
pub use scm_rights::{
    HandoffBoundListenerMeta, HandoffSessionCursor, HandshakeReq, HandshakeResp,
    PrewarmSessionMeta, SessionRingConfig, SlabAllocatorSnapshot, SlabPoolKind, SlabState,
    recv_framed_with_fd, send_framed_with_fd,
};
pub use session_client::{ReadRangeItem, UsrbioClient, UsrbioClientConfig};

#[cfg(feature = "daemon")]
pub use quarantine::UsrbioQuarantineQueue;
#[cfg(feature = "daemon")]
pub use session_daemon::{
    ActivePeersTracker, SessionIsolationCtx, UsrbioBackend, UsrbioDaemon, UsrbioDaemonConfig,
    UsrbioReadTarget, UsrbioRequest, UsrbioResponse, UsrbioWritePayload,
};
#[cfg(feature = "daemon")]
pub use slab_lease::{SlabAllocator, SlabLease};
