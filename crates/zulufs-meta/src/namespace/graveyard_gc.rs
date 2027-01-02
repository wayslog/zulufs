//! Background `GraveyardReclaimer` running on the `NamespaceGroup` Leader:
//! - Iterates `GraveyardInode` using `ChunkAllocMap::Dense(k)` (`0..k`) or `Sparse` (`RoaringBitmap::iter()`)
//!   — NEVER `0..max_chunk_idx` linear sweeps (`ADR-0009`).
//! - Fetches authoritative `ChainTable` / `AllocView` from `PlacementGroup` Leader if local
//!   follower FSM lags — NEVER silently succeeds when topology/view is missing!
//! - Live-inode `TruncateBoundaryChunk` and `DeleteChunkIfSeqLt` target strictly the chunk's
//!   `current_chain` (never deleting live `RedirectedTombstone`s on `historical_chains`).
//! - Unlinked `GraveyardInode` reclamation deletes both `current_chain` data chunks AND `64 B`
//!   tombstones on `historical_chains`, treating `ChunkNotFound` as idempotent success.

use std::sync::Arc;

use bytes::Bytes;
use zulufs_common::{
    AllocView, ChainEpoch, ChainId, ChainTable, ChunkAllocMap, ChunkId, ChunkStripeRecord,
    ChunkVersion, ControlAuthRole, GetAllocViewReq, GetAllocViewResp, GetChainTableReq,
    GetChainTableResp, Result, RpcOpCode, StorageDeleteChunkReq, StorageTombstoneRedirectedReq,
    StorageTruncateChunkReq, StripeSeed, TargetId, TargetState, WIRE_FLAG_HAS_AUTH_ENVELOPE,
    WireFrameHeader, ZulufsError, current_wall_ms, open_authenticated_admin_response,
    random_auth_nonce, seal_authenticated_payload_with_nonce,
};
use zulufs_kv::{CHUNK_STRIPE_KEY_TAG, DirIndexStore, KvEngine, encode_chunk_stripe_key};
use zulufs_transport::{DualModeTransport, EndpointAddr};

use crate::namespace::NamespaceService;
use crate::namespace::types::{
    DeferredReclaimTask, GraveyardInodeRecord, NamespaceCmd, PREFIX_GRAVEYARD, PREFIX_RECLAIM_TASK,
    PendingChunkRedirect, encode_pending_chunk_redirect_key,
};
use crate::placement::PlacementService;

/// Fetches the latest `ChainTable`, falling back to the `PlacementGroup` Leader over RPC if the
/// local co-located follower FSM has not yet caught up.
pub(crate) async fn fetch_chain_table(
    placement: &PlacementService,
    transport: &Arc<DualModeTransport>,
    require_chain: Option<ChainId>,
    force_leader: bool,
) -> Result<ChainTable> {
    let (local_ct, _) = placement.fsm().snapshot_chain_table();
    let local_ok = !local_ct.chains.is_empty()
        && require_chain.is_none_or(|cid| local_ct.chains.contains_key(&cid));
    if local_ok && (!force_leader || placement.is_leader()) {
        return Ok(local_ct);
    }
    let inner = zulufs_common::encode_compact(&GetChainTableReq { min_epoch: None })?;
    let expected_leader = placement.leader_endpoint_with_id();
    for _round in 0..2u8 {
        let mut candidates = placement.placement_rpc_candidates();
        let mut tried: Vec<EndpointAddr> = Vec::with_capacity(candidates.len() + 2);
        let mut redirect_hops = 0usize;
        let mut saw_hint = false;
        let mut idx = 0usize;
        while idx < candidates.len() {
            let ep = candidates[idx].clone();
            idx += 1;
            if tried.contains(&ep) {
                continue;
            }
            tried.push(ep.clone());
            let req_nonce = random_auth_nonce();
            let mut hdr = WireFrameHeader::new(
                RpcOpCode::PlacementGetChainTable as u16,
                WIRE_FLAG_HAS_AUTH_ENVELOPE,
                transport.tcp().next_request_id(),
                ChainEpoch(0),
                ChunkVersion::ZERO,
                0,
                0,
            );
            let hdr_ctx = hdr.auth_context();
            let sealed = seal_authenticated_payload_with_nonce(
                ControlAuthRole::ClusterNode,
                placement.node_secret(),
                RpcOpCode::PlacementGetChainTable as u16,
                hdr_ctx,
                current_wall_ms(),
                req_nonce,
                &inner,
            );
            hdr.payload_len = sealed.len() as u32;
            match transport.call_rpc(&ep, hdr, Bytes::from(sealed)).await {
                Ok(bytes) => {
                    if let Ok((responder_id, verified)) = open_authenticated_admin_response(
                        &bytes,
                        placement.node_secret(),
                        ControlAuthRole::ClusterNode,
                        RpcOpCode::PlacementGetChainTable as u16,
                        hdr_ctx,
                        &req_nonce,
                    ) {
                        let leader_id_ok = match expected_leader.as_ref() {
                            Some((expected_lid, leader_ep)) if leader_ep == &ep => {
                                responder_id == *expected_lid
                            }
                            _ => true,
                        };
                        if leader_id_ok
                            && let Ok(resp) =
                                zulufs_common::decode_compact::<GetChainTableResp>(verified)
                        {
                            placement.observe_remote_leader(ep.as_str());
                            return Ok(resp.chain_table);
                        }
                    }
                    placement.invalidate_remote_leader(&ep);
                }
                Err(ZulufsError::NotLeader {
                    leader_addr: Some(addr),
                    ..
                }) => {
                    placement.invalidate_remote_leader(&ep);
                    let hinted = EndpointAddr::from(addr.as_str());
                    if hinted == ep {
                        placement.invalidate_remote_leader(&hinted);
                    } else if !tried.contains(&hinted)
                        && !candidates[idx..].contains(&hinted)
                        && redirect_hops < crate::placement::MAX_PLACEMENT_REDIRECT_HOPS
                    {
                        redirect_hops += 1;
                        candidates.insert(idx, hinted);
                        saw_hint = true;
                    }
                }
                Err(ZulufsError::TransportClosed(_))
                | Err(ZulufsError::NotLeader {
                    leader_addr: None, ..
                }) => {
                    placement.invalidate_remote_leader(&ep);
                }
                Err(_) => {}
            }
        }
        if !saw_hint {
            break;
        }
    }
    Err(ZulufsError::EntryNotFound(
        "PlacementGroup ChainTable unavailable for reclamation".into(),
    ))
}

/// Fetches an immutable `AllocView` by `view_id`, falling back to `PlacementGroup` Leader RPC
/// when the local co-located follower lags or `PlacementGroup` lives on a separate node set.
pub(crate) async fn fetch_alloc_view(
    placement: &PlacementService,
    transport: &Arc<DualModeTransport>,
    view_id: u32,
) -> Result<AllocView> {
    if let Some(view) = placement.fsm().get_alloc_view(view_id) {
        return Ok(view);
    }
    let inner = zulufs_common::encode_compact(&GetAllocViewReq {
        alloc_view_id: view_id,
    })?;
    let expected_leader = placement.leader_endpoint_with_id();
    for _round in 0..2u8 {
        let mut candidates = placement.placement_rpc_candidates();
        let mut tried: Vec<EndpointAddr> = Vec::with_capacity(candidates.len() + 2);
        let mut redirect_hops = 0usize;
        let mut saw_hint = false;
        let mut idx = 0usize;
        while idx < candidates.len() {
            let ep = candidates[idx].clone();
            idx += 1;
            if tried.contains(&ep) {
                continue;
            }
            tried.push(ep.clone());
            let req_nonce = random_auth_nonce();
            let mut hdr = WireFrameHeader::new(
                RpcOpCode::PlacementGetAllocView as u16,
                WIRE_FLAG_HAS_AUTH_ENVELOPE,
                transport.tcp().next_request_id(),
                ChainEpoch(0),
                ChunkVersion::ZERO,
                0,
                0,
            );
            let hdr_ctx = hdr.auth_context();
            let sealed = seal_authenticated_payload_with_nonce(
                ControlAuthRole::ClusterNode,
                placement.node_secret(),
                RpcOpCode::PlacementGetAllocView as u16,
                hdr_ctx,
                current_wall_ms(),
                req_nonce,
                &inner,
            );
            hdr.payload_len = sealed.len() as u32;
            match transport.call_rpc(&ep, hdr, Bytes::from(sealed)).await {
                Ok(bytes) => {
                    if let Ok((responder_id, verified)) = open_authenticated_admin_response(
                        &bytes,
                        placement.node_secret(),
                        ControlAuthRole::ClusterNode,
                        RpcOpCode::PlacementGetAllocView as u16,
                        hdr_ctx,
                        &req_nonce,
                    ) {
                        let leader_id_ok = match expected_leader.as_ref() {
                            Some((expected_lid, leader_ep)) if leader_ep == &ep => {
                                responder_id == *expected_lid
                            }
                            _ => true,
                        };
                        if leader_id_ok
                            && let Ok(resp) =
                                zulufs_common::decode_compact::<GetAllocViewResp>(verified)
                        {
                            placement.observe_remote_leader(ep.as_str());
                            return Ok(resp.alloc_view);
                        }
                    }
                    placement.invalidate_remote_leader(&ep);
                }
                Err(ZulufsError::NotLeader {
                    leader_addr: Some(addr),
                    ..
                }) => {
                    placement.invalidate_remote_leader(&ep);
                    let hinted = EndpointAddr::from(addr.as_str());
                    if hinted == ep {
                        placement.invalidate_remote_leader(&hinted);
                    } else if !tried.contains(&hinted)
                        && !candidates[idx..].contains(&hinted)
                        && redirect_hops < crate::placement::MAX_PLACEMENT_REDIRECT_HOPS
                    {
                        redirect_hops += 1;
                        candidates.insert(idx, hinted);
                        saw_hint = true;
                    }
                }
                Err(ZulufsError::TransportClosed(_))
                | Err(ZulufsError::NotLeader {
                    leader_addr: None, ..
                }) => {
                    placement.invalidate_remote_leader(&ep);
                }
                Err(_) => {}
            }
        }
        if !saw_hint {
            break;
        }
    }
    Err(ZulufsError::EntryNotFound(format!(
        "AllocView {view_id} unavailable on local follower and PlacementGroup leader"
    )))
}

/// Resolves strictly the chunk's CURRENT active `ChainId` (for live-inode `TruncateBoundaryChunk`,
/// `drain_pending_zero`, and `DeleteChunkIfSeqLt` so `RedirectedTombstone`s on historical chains
/// remain intact while the inode is alive).
pub(crate) async fn resolve_current_chain<K: KvEngine>(
    kv: &K,
    state_cf: zulufs_common::CfId,
    placement: &PlacementService,
    transport: &Arc<DualModeTransport>,
    stripe_seed: StripeSeed,
    chunk_id: ChunkId,
    check_override: bool,
) -> Result<ChainId> {
    if check_override {
        let key = encode_chunk_stripe_key(CHUNK_STRIPE_KEY_TAG, chunk_id);
        if let Some(raw) = kv.get(state_cf, &key).await? {
            let rec: ChunkStripeRecord = zulufs_common::decode_compact(&raw)?;
            return Ok(rec.current_chain);
        }
    }
    let view = fetch_alloc_view(placement, transport, stripe_seed.alloc_view_id).await?;
    Ok(stripe_seed.resolve_chain(chunk_id.chunk_index, &view))
}

/// Resolves ALL chains (current + historical tombstones + default seed) for an unlinked
/// `GraveyardInode` chunk whose storage slots and `64 B` tombstones must all be reclaimed.
async fn resolve_all_chunk_chains<K: KvEngine>(
    kv: &K,
    state_cf: zulufs_common::CfId,
    placement: &PlacementService,
    transport: &Arc<DualModeTransport>,
    stripe_seed: StripeSeed,
    chunk_id: ChunkId,
    has_overrides: bool,
) -> Result<Vec<ChainId>> {
    let mut chains = Vec::new();
    if has_overrides {
        let key = encode_chunk_stripe_key(CHUNK_STRIPE_KEY_TAG, chunk_id);
        if let Some(raw) = kv.get(state_cf, &key).await? {
            let rec: ChunkStripeRecord = zulufs_common::decode_compact(&raw)?;
            chains.push(rec.current_chain);
            for h in rec.historical_chains {
                if !chains.contains(&h) {
                    chains.push(h);
                }
            }
        }
    }
    let cr_key = encode_pending_chunk_redirect_key(chunk_id);
    if let Some(raw) = kv.get(state_cf, &cr_key).await? {
        let pending: PendingChunkRedirect = zulufs_common::decode_compact(&raw)?;
        if !chains.contains(&pending.candidate_chain) {
            chains.push(pending.candidate_chain);
        }
    }
    let view = fetch_alloc_view(placement, transport, stripe_seed.alloc_view_id).await?;
    let default_chain = stripe_seed.resolve_chain(chunk_id.chunk_index, &view);
    if !chains.contains(&default_chain) {
        chains.push(default_chain);
    }
    Ok(chains)
}

/// Resolves a chunk's immutable default HRW chain for `stripe_seed` (ignoring overrides).
pub(crate) async fn resolve_default_hrw_chain(
    placement: &PlacementService,
    transport: &Arc<DualModeTransport>,
    stripe_seed: StripeSeed,
    chunk_id: ChunkId,
) -> Result<ChainId> {
    let view = fetch_alloc_view(placement, transport, stripe_seed.alloc_view_id).await?;
    Ok(stripe_seed.resolve_chain(chunk_id.chunk_index, &view))
}

/// Drop-zeroizing 32-byte key/secret wrapper for storage peer RPC signing.
pub(crate) struct ZeroizingSecret(pub(crate) [u8; 32]);

impl Drop for ZeroizingSecret {
    fn drop(&mut self) {
        self.0.fill(0);
        std::sync::atomic::compiler_fence(std::sync::atomic::Ordering::SeqCst);
    }
}

fn seal_storage_peer_frame_payload(
    node_secret: &[u8; 32],
    dest_target_id: TargetId,
    op_code: RpcOpCode,
    header_ctx: zulufs_common::RpcAuthHeaderContext,
    inner: &[u8],
) -> Result<Bytes> {
    let meta_seed = ZeroizingSecret(zulufs_common::derive_meta_storage_signing_seed(node_secret));
    let sealed = zulufs_common::seal_storage_peer_payload(
        zulufs_common::StoragePeerSender::Meta,
        &meta_seed.0,
        dest_target_id,
        op_code as u16,
        header_ctx,
        zulufs_common::current_wall_ms(),
        inner,
    );
    Ok(Bytes::from(sealed))
}

pub(crate) async fn send_storage_delete(
    transport: &Arc<DualModeTransport>,
    chain_table: &ChainTable,
    chain_id: ChainId,
    chunk_id: ChunkId,
    cutoff_truncate_seq: Option<u32>,
    node_secret: &[u8; 32],
) -> Result<()> {
    let entry = chain_table.chains.get(&chain_id).ok_or_else(|| {
        ZulufsError::EntryNotFound(format!("chain {chain_id:?} missing from ChainTable"))
    })?;
    // Route chain-replicated delete strictly to the chain's active `Head` (which replicates
    // `Head -> Mid -> Tail` via `CraqForwardDelete`, and allows unconditional `Graveyard` delete
    // on `ReadOnlyDegraded` surviving `Head`).
    let Some(head_tid) = entry.head() else {
        return Err(ZulufsError::EntryNotFound(format!(
            "chain {chain_id:?} has no active head for delete"
        )));
    };
    let tinfo = chain_table.targets.get(&head_tid).ok_or_else(|| {
        ZulufsError::EntryNotFound(format!("target {head_tid:?} missing from ChainTable"))
    })?;
    if matches!(
        tinfo.state,
        TargetState::TransientSuspect | TargetState::EvictedRebuilding
    ) {
        return Err(ZulufsError::TargetLeaseExpired {
            target_id: head_tid,
        });
    }
    let req = StorageDeleteChunkReq {
        chain_id,
        chain_epoch: entry.chain_epoch,
        chunk_id,
        cutoff_truncate_seq,
    };
    let inner = zulufs_common::encode_compact(&req)?;
    let hdr = WireFrameHeader::new(
        RpcOpCode::StorageDeleteChunk as u16,
        WIRE_FLAG_HAS_AUTH_ENVELOPE,
        0,
        entry.chain_epoch,
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(chain_id, entry.chain_epoch, false);
    let payload = seal_storage_peer_frame_payload(
        node_secret,
        head_tid,
        RpcOpCode::StorageDeleteChunk,
        hdr.auth_context(),
        &inner,
    )?;
    let ep = EndpointAddr::from(tinfo.endpoint.as_str());
    match transport.call_rpc(&ep, hdr, payload).await {
        Ok(_) | Err(ZulufsError::ChunkNotFound(_)) => Ok(()),
        Err(e) => Err(e),
    }
}

pub(crate) async fn send_storage_truncate(
    transport: &Arc<DualModeTransport>,
    chain_table: &ChainTable,
    chain_id: ChainId,
    chunk_id: ChunkId,
    new_len: u32,
    truncate_seq: u32,
    node_secret: &[u8; 32],
) -> Result<()> {
    let entry = chain_table.chains.get(&chain_id).ok_or_else(|| {
        ZulufsError::EntryNotFound(format!("chain {chain_id:?} missing from ChainTable"))
    })?;
    // Route chain-replicated truncate strictly to `entry.head()` (`Head -> Mid -> Tail`).
    let Some(head_tid) = entry.head() else {
        return Err(ZulufsError::EntryNotFound(format!(
            "chain {chain_id:?} has no active head for truncate"
        )));
    };
    let tinfo = chain_table.targets.get(&head_tid).ok_or_else(|| {
        ZulufsError::EntryNotFound(format!("target {head_tid:?} missing from ChainTable"))
    })?;
    if matches!(
        tinfo.state,
        TargetState::TransientSuspect | TargetState::EvictedRebuilding
    ) {
        return Err(ZulufsError::TargetLeaseExpired {
            target_id: head_tid,
        });
    }
    let req = StorageTruncateChunkReq {
        chain_id,
        chain_epoch: entry.chain_epoch,
        chunk_id,
        new_len,
        truncate_seq,
    };
    let inner = zulufs_common::encode_compact(&req)?;
    let hdr = WireFrameHeader::new(
        RpcOpCode::StorageTruncateChunk as u16,
        WIRE_FLAG_HAS_AUTH_ENVELOPE,
        0,
        entry.chain_epoch,
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(chain_id, entry.chain_epoch, false);
    let payload = seal_storage_peer_frame_payload(
        node_secret,
        head_tid,
        RpcOpCode::StorageTruncateChunk,
        hdr.auth_context(),
        &inner,
    )?;
    let ep = EndpointAddr::from(tinfo.endpoint.as_str());
    match transport.call_rpc(&ep, hdr, payload).await {
        Ok(_) | Err(ZulufsError::ChunkNotFound(_)) => Ok(()),
        Err(e) => Err(e),
    }
}

pub(crate) async fn send_storage_tombstone(
    transport: &Arc<DualModeTransport>,
    chain_table: &ChainTable,
    old_chain: ChainId,
    chunk_id: ChunkId,
    new_chain: ChainId,
    node_secret: &[u8; 32],
) -> Result<()> {
    let entry = chain_table.chains.get(&old_chain).ok_or_else(|| {
        ZulufsError::EntryNotFound(format!("old chain {old_chain:?} missing from ChainTable"))
    })?;
    // P0-3: Never silently succeed when `old_chain` has `0` active members or fenced targets!
    if entry.members.is_empty() {
        return Err(ZulufsError::EntryNotFound(format!(
            "old chain {old_chain:?} currently has 0 active members; retry tombstone later"
        )));
    }
    // With `(ChainId, ChunkId)` storage scoping, tombstones are chain-scoped so EVERY surviving
    // member of `old_chain` can be tombstoned without touching `new_chain`!
    for tid in &entry.members {
        let tinfo = chain_table.targets.get(tid).ok_or_else(|| {
            ZulufsError::EntryNotFound(format!("target {tid:?} missing from ChainTable"))
        })?;
        if matches!(
            tinfo.state,
            TargetState::TransientSuspect | TargetState::EvictedRebuilding
        ) {
            return Err(ZulufsError::TargetLeaseExpired { target_id: *tid });
        }
        let req = StorageTombstoneRedirectedReq {
            chain_id: old_chain,
            chain_epoch: entry.chain_epoch,
            chunk_id,
            new_chain_id: new_chain,
            freeze_only: false,
        };
        let inner = zulufs_common::encode_compact(&req)?;
        let hdr = WireFrameHeader::new(
            RpcOpCode::StorageTombstoneRedirected as u16,
            WIRE_FLAG_HAS_AUTH_ENVELOPE,
            0,
            entry.chain_epoch,
            ChunkVersion::ZERO,
            0,
            0,
        )
        .with_chain_scope(old_chain, entry.chain_epoch, false);
        let payload = seal_storage_peer_frame_payload(
            node_secret,
            *tid,
            RpcOpCode::StorageTombstoneRedirected,
            hdr.auth_context(),
            &inner,
        )?;
        let ep = EndpointAddr::from(tinfo.endpoint.as_str());
        match transport.call_rpc(&ep, hdr, payload).await {
            Ok(_) | Err(ZulufsError::ChunkNotFound(_)) => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Runs one reclamation pass on the `NamespaceGroup` Leader, draining pending `GraveyardInode`
/// entries and `DeferredReclaimTask` entries.
pub async fn run_reclaim_pass<K: KvEngine + DirIndexStore>(
    ns: &NamespaceService<K>,
    placement: &PlacementService,
    transport: &Arc<DualModeTransport>,
) -> Result<usize> {
    let node_secret = ZeroizingSecret(ns.node_secret());
    if !ns.is_leader() {
        return Ok(0);
    }
    let _ = ns.sweep_expired_pending_redirects().await;
    let kv = ns.kv();
    let cfs = ns.cfs();
    let mut completed = 0usize;

    let grave_rows = kv.scan_prefix(cfs.state_cf, PREFIX_GRAVEYARD).await?;
    let task_rows = kv.scan_prefix(cfs.state_cf, PREFIX_RECLAIM_TASK).await?;
    if grave_rows.is_empty() && task_rows.is_empty() {
        return Ok(0);
    }

    // Only require a live ChainTable when there are actually chunks/tasks to reclaim!
    let mut chain_table_opt = fetch_chain_table(placement, transport, None, false)
        .await
        .ok();

    // 1. Drain `GraveyardInode` records (`b"G/"`).
    for (_k, v) in grave_rows {
        let rec: GraveyardInodeRecord = zulufs_common::decode_compact(&v)?;
        let has_chunks = match &rec.alloc_map {
            ChunkAllocMap::Dense { chunk_count } => *chunk_count > 0,
            ChunkAllocMap::Sparse(bm) => !bm.is_empty(),
        };
        let cr_prefix =
            crate::namespace::types::encode_pending_chunk_redirect_inode_prefix(rec.inode_id);
        let cr_rows = kv.scan_prefix(cfs.state_cf, &cr_prefix).await?;
        let needs_storage_delete = has_chunks || !cr_rows.is_empty();
        let mut all_ok = true;
        if needs_storage_delete {
            if chain_table_opt.is_none() {
                // Topology not ready yet — retry on the next pass, NEVER leak slots!
                continue;
            }
            // Bump and durably deliver a strictly newer per-inode write-cap generation BEFORE
            // deleting any physical chunks so an unexpired WriteCapToken (including cap_gen == 0)
            // can never recreate replicas after Graveyard reclamation (`PR #29 5105457811`).
            let freeze_until_ms = current_wall_ms().saturating_add(30_000);
            let raw_gen = ns
                .propose_internal(NamespaceCmd::FreezeInodeWriteCap {
                    inode_id: rec.inode_id,
                    freeze_until_ms,
                })
                .await?;
            let new_gen: u64 = zulufs_common::decode_compact(&raw_gen)?;
            if ns
                .push_storage_write_cap_revoke(Some((rec.inode_id, new_gen)), None, true)
                .await
                .is_err()
            {
                continue;
            }
        }
        if has_chunks {
            let Some(ref chain_table) = chain_table_opt else {
                continue;
            };
            let chunk_iter: Box<dyn Iterator<Item = u32> + Send> = match &rec.alloc_map {
                ChunkAllocMap::Dense { chunk_count } => Box::new(0..*chunk_count),
                ChunkAllocMap::Sparse(bm) => Box::new(bm.iter()),
            };
            for chunk_idx in chunk_iter {
                let chunk_id = ChunkId::new(rec.inode_id, chunk_idx);
                let Ok(chains) = resolve_all_chunk_chains(
                    kv.as_ref(),
                    cfs.state_cf,
                    placement,
                    transport,
                    rec.stripe_seed,
                    chunk_id,
                    rec.has_stripe_overrides,
                )
                .await
                else {
                    all_ok = false;
                    break;
                };
                for cid in chains {
                    if !chain_table.chains.contains_key(&cid) {
                        all_ok = false;
                        break;
                    }
                    if send_storage_delete(
                        transport,
                        chain_table,
                        cid,
                        chunk_id,
                        None,
                        &node_secret.0,
                    )
                    .await
                    .is_err()
                    {
                        all_ok = false;
                        break;
                    }
                }
                if !all_ok {
                    break;
                }
            }
        }
        if all_ok && !cr_rows.is_empty() {
            let Some(ref chain_table) = chain_table_opt else {
                continue;
            };
            for (cr_k, cr_v) in cr_rows {
                if cr_k.len() != 15 {
                    continue;
                }
                let pending: PendingChunkRedirect = zulufs_common::decode_compact(&cr_v)?;
                let chunk_idx = u32::from_be_bytes(cr_k[11..15].try_into().expect("4 bytes"));
                let chunk_id = ChunkId::new(rec.inode_id, chunk_idx);
                if !chain_table.chains.contains_key(&pending.candidate_chain)
                    || send_storage_delete(
                        transport,
                        chain_table,
                        pending.candidate_chain,
                        chunk_id,
                        None,
                        &node_secret.0,
                    )
                    .await
                    .is_err()
                {
                    all_ok = false;
                    break;
                }
            }
        }
        if all_ok {
            let _ = ns
                .propose_internal(NamespaceCmd::CompleteGraveyardReclaim {
                    inode_id: rec.inode_id,
                })
                .await?;
            completed += 1;
        }
    }

    // 2. Drain `DeferredReclaimTask` records (`b"Q/"`).
    let Some(mut chain_table) = chain_table_opt.take() else {
        return Ok(completed);
    };
    let mut parsed_tasks = Vec::with_capacity(task_rows.len());
    let mut remaining_by_cutoff: std::collections::HashMap<(zulufs_common::InodeId, u32), usize> =
        std::collections::HashMap::new();
    for (_k, v) in task_rows {
        let task: DeferredReclaimTask = zulufs_common::decode_compact(&v)?;
        match task {
            DeferredReclaimTask::DeleteChunkIfSeqLt {
                inode_id,
                cutoff_truncate_seq,
                ..
            }
            | DeferredReclaimTask::DeleteChunkRangeIfSeqLt {
                inode_id,
                cutoff_truncate_seq,
                ..
            } => {
                *remaining_by_cutoff
                    .entry((inode_id, cutoff_truncate_seq))
                    .or_insert(0) += 1;
            }
            _ => {}
        }
        parsed_tasks.push(task);
    }

    for task in parsed_tasks {
        match task {
            DeferredReclaimTask::TombstoneRedirected {
                task_id,
                old_chain,
                chunk_id,
                new_chain,
            } => {
                let res = match send_storage_tombstone(
                    transport,
                    &chain_table,
                    old_chain,
                    chunk_id,
                    new_chain,
                    &node_secret.0,
                )
                .await
                {
                    Err(ZulufsError::StaleChainEpoch { .. }) => {
                        if let Ok(fresh) =
                            fetch_chain_table(placement, transport, Some(old_chain), true).await
                        {
                            chain_table = fresh;
                            send_storage_tombstone(
                                transport,
                                &chain_table,
                                old_chain,
                                chunk_id,
                                new_chain,
                                &node_secret.0,
                            )
                            .await
                        } else {
                            Err(ZulufsError::StaleChainEpoch {
                                expected: ChainEpoch(0),
                                actual: ChainEpoch(0),
                            })
                        }
                    }
                    other => other,
                };
                if res.is_ok() {
                    let _ = ns
                        .propose_internal(NamespaceCmd::CompleteDeferredTask {
                            task_id,
                            prune_cutoff: None,
                        })
                        .await?;
                    completed += 1;
                }
            }
            DeferredReclaimTask::DeleteChunkIfSeqLt {
                task_id,
                inode_id,
                stripe_seed,
                chunk_idx,
                cutoff_truncate_seq,
            } => {
                let chunk_id = ChunkId::new(inode_id, chunk_idx);
                let Ok(current_chain) = resolve_current_chain(
                    kv.as_ref(),
                    cfs.state_cf,
                    placement,
                    transport,
                    stripe_seed,
                    chunk_id,
                    true,
                )
                .await
                else {
                    continue;
                };
                let mut del_res = match send_storage_delete(
                    transport,
                    &chain_table,
                    current_chain,
                    chunk_id,
                    Some(cutoff_truncate_seq),
                    &node_secret.0,
                )
                .await
                {
                    Err(ZulufsError::StaleChainEpoch { .. }) => {
                        if let Ok(fresh) =
                            fetch_chain_table(placement, transport, Some(current_chain), true).await
                        {
                            chain_table = fresh;
                            send_storage_delete(
                                transport,
                                &chain_table,
                                current_chain,
                                chunk_id,
                                Some(cutoff_truncate_seq),
                                &node_secret.0,
                            )
                            .await
                        } else {
                            Err(ZulufsError::StaleChainEpoch {
                                expected: ChainEpoch(0),
                                actual: ChainEpoch(0),
                            })
                        }
                    }
                    other => other,
                };
                if del_res.is_ok()
                    && let Some(raw) = kv
                        .get(cfs.state_cf, &encode_pending_chunk_redirect_key(chunk_id))
                        .await?
                {
                    let pending: PendingChunkRedirect = zulufs_common::decode_compact(&raw)?;
                    if pending.truncate_seq < cutoff_truncate_seq
                        && pending.candidate_chain != current_chain
                    {
                        del_res = match send_storage_delete(
                            transport,
                            &chain_table,
                            pending.candidate_chain,
                            chunk_id,
                            Some(cutoff_truncate_seq),
                            &node_secret.0,
                        )
                        .await
                        {
                            Err(ZulufsError::StaleChainEpoch { .. }) => {
                                if let Ok(fresh) = fetch_chain_table(
                                    placement,
                                    transport,
                                    Some(pending.candidate_chain),
                                    true,
                                )
                                .await
                                {
                                    chain_table = fresh;
                                    send_storage_delete(
                                        transport,
                                        &chain_table,
                                        pending.candidate_chain,
                                        chunk_id,
                                        Some(cutoff_truncate_seq),
                                        &node_secret.0,
                                    )
                                    .await
                                } else {
                                    Err(ZulufsError::StaleChainEpoch {
                                        expected: ChainEpoch(0),
                                        actual: ChainEpoch(0),
                                    })
                                }
                            }
                            other => other,
                        };
                    }
                }
                if del_res.is_ok() {
                    let rem = remaining_by_cutoff
                        .get_mut(&(inode_id, cutoff_truncate_seq))
                        .map(|c| {
                            *c = c.saturating_sub(1);
                            *c
                        })
                        .unwrap_or(0);
                    let prune_cutoff = (rem == 0).then_some((inode_id, 0, cutoff_truncate_seq));
                    let _ = ns
                        .propose_internal(NamespaceCmd::CompleteDeferredTask {
                            task_id,
                            prune_cutoff,
                        })
                        .await?;
                    completed += 1;
                }
            }
            DeferredReclaimTask::DeleteChunkRangeIfSeqLt {
                task_id,
                inode_id,
                stripe_seed,
                start_chunk_idx,
                end_chunk_idx_exclusive,
                cutoff_truncate_seq,
            } => {
                let mut all_ok = true;
                for chunk_idx in start_chunk_idx..end_chunk_idx_exclusive {
                    let chunk_id = ChunkId::new(inode_id, chunk_idx);
                    let Ok(current_chain) = resolve_current_chain(
                        kv.as_ref(),
                        cfs.state_cf,
                        placement,
                        transport,
                        stripe_seed,
                        chunk_id,
                        true,
                    )
                    .await
                    else {
                        all_ok = false;
                        break;
                    };
                    let mut del_res = match send_storage_delete(
                        transport,
                        &chain_table,
                        current_chain,
                        chunk_id,
                        Some(cutoff_truncate_seq),
                        &node_secret.0,
                    )
                    .await
                    {
                        Err(ZulufsError::StaleChainEpoch { .. }) => {
                            if let Ok(fresh) =
                                fetch_chain_table(placement, transport, Some(current_chain), true)
                                    .await
                            {
                                chain_table = fresh;
                                send_storage_delete(
                                    transport,
                                    &chain_table,
                                    current_chain,
                                    chunk_id,
                                    Some(cutoff_truncate_seq),
                                    &node_secret.0,
                                )
                                .await
                            } else {
                                Err(ZulufsError::StaleChainEpoch {
                                    expected: ChainEpoch(0),
                                    actual: ChainEpoch(0),
                                })
                            }
                        }
                        other => other,
                    };
                    if del_res.is_ok()
                        && let Some(raw) = kv
                            .get(cfs.state_cf, &encode_pending_chunk_redirect_key(chunk_id))
                            .await?
                    {
                        let pending: PendingChunkRedirect = zulufs_common::decode_compact(&raw)?;
                        if pending.truncate_seq < cutoff_truncate_seq
                            && pending.candidate_chain != current_chain
                        {
                            del_res = match send_storage_delete(
                                transport,
                                &chain_table,
                                pending.candidate_chain,
                                chunk_id,
                                Some(cutoff_truncate_seq),
                                &node_secret.0,
                            )
                            .await
                            {
                                Err(ZulufsError::StaleChainEpoch { .. }) => {
                                    if let Ok(fresh) = fetch_chain_table(
                                        placement,
                                        transport,
                                        Some(pending.candidate_chain),
                                        true,
                                    )
                                    .await
                                    {
                                        chain_table = fresh;
                                        send_storage_delete(
                                            transport,
                                            &chain_table,
                                            pending.candidate_chain,
                                            chunk_id,
                                            Some(cutoff_truncate_seq),
                                            &node_secret.0,
                                        )
                                        .await
                                    } else {
                                        Err(ZulufsError::StaleChainEpoch {
                                            expected: ChainEpoch(0),
                                            actual: ChainEpoch(0),
                                        })
                                    }
                                }
                                other => other,
                            };
                        }
                    }
                    if del_res.is_err() {
                        all_ok = false;
                        break;
                    }
                }
                if all_ok {
                    let rem = remaining_by_cutoff
                        .get_mut(&(inode_id, cutoff_truncate_seq))
                        .map(|c| {
                            *c = c.saturating_sub(1);
                            *c
                        })
                        .unwrap_or(0);
                    let prune_cutoff = (rem == 0).then_some((inode_id, 0, cutoff_truncate_seq));
                    let _ = ns
                        .propose_internal(NamespaceCmd::CompleteDeferredTask {
                            task_id,
                            prune_cutoff,
                        })
                        .await?;
                    completed += 1;
                }
            }
            DeferredReclaimTask::TruncateBoundaryChunk {
                task_id,
                inode_id,
                stripe_seed,
                chunk_idx,
                new_len,
                truncate_seq,
            } => {
                let chunk_id = ChunkId::new(inode_id, chunk_idx);
                let Ok(current_chain) = resolve_current_chain(
                    kv.as_ref(),
                    cfs.state_cf,
                    placement,
                    transport,
                    stripe_seed,
                    chunk_id,
                    true,
                )
                .await
                else {
                    continue;
                };
                let trunc_res = match send_storage_truncate(
                    transport,
                    &chain_table,
                    current_chain,
                    chunk_id,
                    new_len,
                    truncate_seq,
                    &node_secret.0,
                )
                .await
                {
                    Err(ZulufsError::StaleChainEpoch { .. }) => {
                        if let Ok(fresh) =
                            fetch_chain_table(placement, transport, Some(current_chain), true).await
                        {
                            chain_table = fresh;
                            send_storage_truncate(
                                transport,
                                &chain_table,
                                current_chain,
                                chunk_id,
                                new_len,
                                truncate_seq,
                                &node_secret.0,
                            )
                            .await
                        } else {
                            Err(ZulufsError::StaleChainEpoch {
                                expected: ChainEpoch(0),
                                actual: ChainEpoch(0),
                            })
                        }
                    }
                    other => other,
                };
                if trunc_res.is_ok() {
                    let _ = ns
                        .propose_internal(NamespaceCmd::CompleteDeferredTask {
                            task_id,
                            prune_cutoff: None,
                        })
                        .await?;
                    let _ = ns
                        .propose_internal(NamespaceCmd::ClearPendingZero {
                            inode_id,
                            expected_truncate_seq: truncate_seq,
                        })
                        .await;
                    completed += 1;
                }
            }
            DeferredReclaimTask::DeleteChunkOnChain {
                task_id,
                chain_id,
                chunk_id,
                cutoff_truncate_seq,
            } => {
                let chain_del_lock = ns.chunk_chain_delete_lock_for(chain_id, chunk_id);
                let _chain_del_guard = chain_del_lock.lock().await;
                if kv
                    .get(cfs.state_cf, &super::encode_u64_key(b"Q/", task_id))
                    .await?
                    .is_none()
                {
                    continue;
                }
                let attr_opt = ns
                    .fsm()
                    .load_inode(kv.as_ref(), cfs, chunk_id.inode_id)
                    .await?;
                let mut has_active_other_redirect = false;
                if let Some(attr) = attr_opt
                    && attr.truncate_seq < cutoff_truncate_seq
                {
                    let key = encode_chunk_stripe_key(CHUNK_STRIPE_KEY_TAG, chunk_id);
                    if let Some(raw) = kv.get(cfs.state_cf, &key).await? {
                        let rec: ChunkStripeRecord = zulufs_common::decode_compact(&raw)?;
                        if rec.current_chain == chain_id
                            || rec.historical_chains.contains(&chain_id)
                        {
                            let _ = ns
                                .propose_internal(NamespaceCmd::CompleteDeferredTask {
                                    task_id,
                                    prune_cutoff: None,
                                })
                                .await?;
                            completed += 1;
                            continue;
                        }
                    }
                    if let Some(raw) = kv
                        .get(cfs.state_cf, &encode_pending_chunk_redirect_key(chunk_id))
                        .await?
                    {
                        let pending: PendingChunkRedirect = zulufs_common::decode_compact(&raw)?;
                        if pending.truncate_seq == attr.truncate_seq
                            && pending.truncate_seq < cutoff_truncate_seq
                            && pending.expires_at_ms > zulufs_common::current_wall_ms()
                        {
                            if pending.candidate_chain == chain_id {
                                let _ = ns
                                    .propose_internal(NamespaceCmd::CompleteDeferredTask {
                                        task_id,
                                        prune_cutoff: None,
                                    })
                                    .await?;
                                completed += 1;
                                continue;
                            }
                            has_active_other_redirect = true;
                        }
                    }
                    match resolve_default_hrw_chain(
                        placement,
                        transport,
                        attr.stripe_seed,
                        chunk_id,
                    )
                    .await
                    {
                        Ok(def) if def == chain_id => {
                            let _ = ns
                                .propose_internal(NamespaceCmd::CompleteDeferredTask {
                                    task_id,
                                    prune_cutoff: None,
                                })
                                .await?;
                            completed += 1;
                            continue;
                        }
                        Ok(_) => {}
                        Err(_) => continue,
                    }
                }
                let (_stripe_idx, _stripe_guards) =
                    ns.lock_write_cap_freeze_stripes(&[chunk_id.inode_id]).await;
                let cur_cap_gen = super::m5_enterprise::load_inode_write_cap_gen(
                    kv.as_ref(),
                    cfs,
                    chunk_id.inode_id,
                )
                .await
                .unwrap_or(0);
                let revoke_res = if has_active_other_redirect && cur_cap_gen > 0 {
                    // An active `PendingChunkRedirect` on another chain already strictly bumped
                    // `cap_gen` above any superseded redirect's token; push fail-closed revoke at
                    // `cur_cap_gen` so superseded tokens are fenced without revoking the live
                    // redirect's own token.
                    ns.push_storage_write_cap_revoke(
                        Some((chunk_id.inode_id, cur_cap_gen)),
                        None,
                        true,
                    )
                    .await
                } else {
                    let freeze_until_ms = current_wall_ms().saturating_add(30_000);
                    let raw_gen = ns
                        .propose_internal(NamespaceCmd::FreezeInodeWriteCap {
                            inode_id: chunk_id.inode_id,
                            freeze_until_ms,
                        })
                        .await?;
                    let new_cap_gen: u64 = zulufs_common::decode_compact(&raw_gen)?;
                    let res = ns
                        .push_storage_write_cap_revoke(
                            Some((chunk_id.inode_id, new_cap_gen)),
                            None,
                            true,
                        )
                        .await;
                    ns.unfreeze_if_still_frozen(Some((chunk_id.inode_id, freeze_until_ms)))
                        .await;
                    res
                };
                drop(_stripe_guards);
                if revoke_res.is_err() {
                    continue;
                }
                let del_res = match send_storage_delete(
                    transport,
                    &chain_table,
                    chain_id,
                    chunk_id,
                    Some(cutoff_truncate_seq),
                    &node_secret.0,
                )
                .await
                {
                    Err(ZulufsError::StaleChainEpoch { .. }) => {
                        if let Ok(fresh) =
                            fetch_chain_table(placement, transport, Some(chain_id), true).await
                        {
                            chain_table = fresh;
                            send_storage_delete(
                                transport,
                                &chain_table,
                                chain_id,
                                chunk_id,
                                Some(cutoff_truncate_seq),
                                &node_secret.0,
                            )
                            .await
                        } else {
                            Err(ZulufsError::StaleChainEpoch {
                                expected: ChainEpoch(0),
                                actual: ChainEpoch(0),
                            })
                        }
                    }
                    other => other,
                };
                if del_res.is_ok() {
                    let _ = ns
                        .propose_internal(NamespaceCmd::CompleteDeferredTask {
                            task_id,
                            prune_cutoff: None,
                        })
                        .await?;
                    completed += 1;
                }
            }
        }
    }

    Ok(completed)
}
