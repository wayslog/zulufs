//! Layer 3 zero-inline embedded `openraft 0.9.26` metadata cluster (`PlacementGroup` `gid = 0`
//! + `NamespaceGroup(HomeShardId(s))` `gid = s + 1`) co-located over a single `KvEngine + DirIndexStore`.

pub mod namespace;
pub mod placement;
pub mod raft_adaptor;
pub mod server;

pub use namespace::{NamespaceConfig, NamespaceFsm, NamespaceService};
pub use placement::{PlacementConfig, PlacementFsm, PlacementService};
pub use raft_adaptor::{
    GroupCfHandles, GroupFsm, KvRaftLogStore, KvRaftStateMachine, MetaRaftRequest,
    MetaRaftResponse, MetaTypeConfig, PLACEMENT_GROUP_ID, namespace_group_id, open_group_cfs,
};
pub use server::{MetaAuthConfig, MetaServer, MetaServerConfig};
