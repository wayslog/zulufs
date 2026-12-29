//! Core `openraft 0.9.26` type configuration, co-located group ID mapping (`gid = 0` for
//! `PlacementGroup`, `gid = u32::from(shard) + 1` for `NamespaceGroup`), and wire envelopes.

use std::io::Cursor;

use openraft::{BasicNode, LogId, StoredMembership};
use serde::{Deserialize, Serialize};
use zulufs_common::{HomeShardId, WireRpcError};

/// Raft group ID for the global cluster `PlacementGroup` (`g0_raft`, `g0_state`, `g0_dir`).
pub const PLACEMENT_GROUP_ID: u32 = 0;

/// Maps a [`HomeShardId`] to its co-located Raft group ID (`g{s+1}_{raft,state,dir}`),
/// avoiding CF name collisions with `PlacementGroup` (`g0_*`).
#[inline]
pub const fn namespace_group_id(shard: HomeShardId) -> u32 {
    (shard.0 as u32) + 1
}

/// Persisted Raft state machine applied-state anchor stored at `b"X/sys"` inside `g{gid}_state`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AppliedSysState {
    pub last_applied_log_id: Option<LogId<u64>>,
    pub last_membership: StoredMembership<u64, BasicNode>,
}

/// Application command serialized inside `openraft` log entries.
///
/// The Leader stamps `proposed_ts_ms` before calling `raft.client_write` so `apply()` is
/// 100% deterministic across every replica (`P0-7`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetaRaftRequest {
    pub proposed_ts_ms: u64,
    #[serde(with = "zulufs_common::codec::bytes_vec")]
    pub payload: Vec<u8>,
}

/// Application response returned from `RaftStateMachine::apply()`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MetaRaftResponse {
    Ok(#[serde(with = "zulufs_common::codec::bytes_vec")] Vec<u8>),
    Err(WireRpcError),
}

openraft::declare_raft_types!(
    /// Shared `openraft 0.9.26` type config for all co-located `zulufs-meta` Raft groups.
    pub MetaTypeConfig:
        D = MetaRaftRequest,
        R = MetaRaftResponse,
        NodeId = u64,
        Node = BasicNode,
        Entry = openraft::Entry<MetaTypeConfig>,
        SnapshotData = Cursor<Vec<u8>>,
        AsyncRuntime = openraft::TokioRuntime,
);

/// Wire envelope multiplexing Raft consensus RPCs across co-located groups over one transport.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftGroupWireReq<T> {
    pub group_id: u32,
    pub rpc: T,
}
