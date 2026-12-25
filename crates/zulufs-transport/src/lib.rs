//! Layer 2 dual-mode network transport (`TcpTransport` + optional Linux `rdma-mummy-sys`
//! one-sided RDMA + `< 500 ms` circuit-breaker failover with `QpDrainFenceToken`).

pub mod failover;
pub mod rdma;
pub mod rpc_mux;
pub mod tcp;
pub mod traits;

pub use failover::{
    DEFAULT_RDMA_RPC_TIMEOUT, DEFAULT_REBUILD_INTERVAL, DEFAULT_TCP_RPC_TIMEOUT, DualModeConfig,
    DualModeTransport, PeerCircuitState,
};
pub use rdma::{RdmaMrRole, SimulatedRdmaBackend, probe_rdma_available};
pub use rpc_mux::{
    DedupDecision, DedupGuard, MAX_BULK_FRAME_BYTES, MAX_CONTROL_FRAME_BYTES, RequestMux,
    RpcDedupCache, decode_wire_error, drain_wire_body, encode_wire_error, make_response_header,
    read_wire_body, read_wire_header, write_wire_frame,
};
pub use tcp::TcpTransport;
pub use traits::{
    EndpointAddr, ExportedRmaRegistry, PrePayloadEpochChecker, PrePayloadEpochResult,
    QpDrainFenceToken, RmaAccess, RmaBackend, RmaBufferOwner, RmaQuarantineQueue, RpcContext,
    RpcHandler, ServerRmaResponder, TransportLane,
};
