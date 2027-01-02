//! `openraft 0.9.26` `RaftNetworkFactory` + `RaftNetwork` multiplexed across co-located groups
//! over `zulufs-transport` `Control` lane (`RpcOpCode::{RaftAppendEntries, RaftVote, RaftInstallSnapshot}`).

use std::sync::Arc;

use bytes::Bytes;
use openraft::BasicNode;
use openraft::error::{
    InstallSnapshotError, NetworkError, RPCError, RaftError, RemoteError, Unreachable,
};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use zulufs_common::{
    ChainEpoch, ChunkVersion, ControlAuthRole, RpcOpCode, WIRE_FLAG_HAS_AUTH_ENVELOPE,
    WireFrameHeader, current_wall_ms, default_node_auth_secret,
};
use zulufs_transport::{DualModeTransport, EndpointAddr};

use crate::raft_adaptor::types::{MetaTypeConfig, RaftGroupWireReq};

/// Factory creating [`TransportRaftNetwork`] clients scoped to one co-located `group_id`.
#[derive(Clone)]
pub struct TransportRaftNetworkFactory {
    group_id: u32,
    transport: Arc<DualModeTransport>,
    node_secret: [u8; 32],
}

impl TransportRaftNetworkFactory {
    pub fn new(group_id: u32, transport: Arc<DualModeTransport>) -> Self {
        Self::new_with_auth(group_id, transport, default_node_auth_secret())
    }

    pub fn new_with_auth(
        group_id: u32,
        transport: Arc<DualModeTransport>,
        node_secret: [u8; 32],
    ) -> Self {
        Self {
            group_id,
            transport,
            node_secret,
        }
    }
}

impl RaftNetworkFactory<MetaTypeConfig> for TransportRaftNetworkFactory {
    type Network = TransportRaftNetwork;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Self::Network {
        TransportRaftNetwork {
            group_id: self.group_id,
            target_id: target,
            target_addr: EndpointAddr::from(node.addr.as_str()),
            transport: Arc::clone(&self.transport),
            node_secret: self.node_secret,
        }
    }
}

/// Per-peer Raft RPC client sending compact binary consensus RPCs on `TransportLane::Control`.
pub struct TransportRaftNetwork {
    group_id: u32,
    target_id: u64,
    target_addr: EndpointAddr,
    transport: Arc<DualModeTransport>,
    node_secret: [u8; 32],
}

impl TransportRaftNetwork {
    #[allow(clippy::result_large_err)]
    async fn send_rpc<Req, Resp, E>(
        &self,
        op_code: RpcOpCode,
        rpc: Req,
    ) -> Result<Resp, RPCError<u64, BasicNode, E>>
    where
        Req: Serialize,
        Resp: DeserializeOwned,
        E: std::error::Error + DeserializeOwned + 'static,
    {
        let wire = RaftGroupWireReq {
            group_id: self.group_id,
            rpc,
        };
        let inner = zulufs_common::encode_compact(&wire)
            .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
        let req_nonce = zulufs_common::random_auth_nonce();
        let mut hdr = WireFrameHeader::new(
            op_code as u16,
            WIRE_FLAG_HAS_AUTH_ENVELOPE,
            0,
            ChainEpoch(0),
            ChunkVersion::ZERO,
            0,
            0,
        );
        let hdr_ctx = hdr.auth_context();
        let sealed = zulufs_common::seal_authenticated_payload_with_nonce(
            ControlAuthRole::ClusterNode,
            &self.node_secret,
            op_code as u16,
            hdr_ctx,
            current_wall_ms(),
            req_nonce,
            &inner,
        );
        hdr.payload_len = sealed.len() as u32;
        let resp_bytes = self
            .transport
            .call_rpc(&self.target_addr, hdr, Bytes::from(sealed))
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;
        let verified_resp = zulufs_common::open_authenticated_peer_response(
            &resp_bytes,
            &self.node_secret,
            op_code as u16,
            hdr_ctx,
            &req_nonce,
            self.target_id,
        )
        .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
        let remote_res: Result<Resp, E> = zulufs_common::decode_compact(verified_resp)
            .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
        remote_res
            .map_err(|raft_err| RPCError::RemoteError(RemoteError::new(self.target_id, raft_err)))
    }
}

impl RaftNetwork<MetaTypeConfig> for TransportRaftNetwork {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<MetaTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        self.send_rpc(RpcOpCode::RaftAppendEntries, rpc).await
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<MetaTypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>>,
    > {
        self.send_rpc(RpcOpCode::RaftInstallSnapshot, rpc).await
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        _option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        self.send_rpc(RpcOpCode::RaftVote, rpc).await
    }
}
