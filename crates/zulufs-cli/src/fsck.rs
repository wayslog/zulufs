//! Online cluster-wide metadata + storage consistency checker & safe orphan chunk reclaimer (`zulufs fsck`).
//!
//! Safety protocol (`ADR-0013` / M5):
//! 1. Scans all registered `NamespaceGroup` shards (`PlacementGetShardMap` + `NsListInodes`) to collect
//!    all `live_inodes` and `graveyard_inodes`.
//! 2. Scans all `HealthyActive` `StorageTarget` nodes (`StorageListChunks`) for durable chunk records.
//! 3. Any chunk whose `inode_id` is absent from both `live_inodes` and `graveyard_inodes` is flagged as
//!    an [`OrphanChunkCandidate`].
//! 4. When `repair == true`, EVERY candidate is **double-verified** against its authoritative
//!    `inode_id.home_shard()` (`NsGetattr` returning `EntryNotFound` + re-checking `NsListInodes`
//!    live & graveyard sets) before issuing `StorageDeleteChunk` to the owning chain Head, eliminating
//!    false-positive deletion of concurrently created files!

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use zulufs_client::{RouterCache, ZulufsClient, ZulufsClientConfig};
use zulufs_common::{
    ChainEpoch, ChainId, ChunkId, ChunkVersion, GetattrReq, GetattrResp, HomeShardId, InodeId,
    ListInodesReq, ListInodesResp, Result, RpcOpCode, StorageDeleteChunkReq,
    StorageDeleteChunkResp, StorageListChunksReq, StorageListChunksResp, TargetId, TargetState,
    WIRE_FLAG_MUTATING, WireFrameHeader, ZulufsError,
};
use zulufs_transport::{DualModeConfig, DualModeTransport, EndpointAddr, TcpTransport};

/// One suspected orphan chunk detected on a `StorageTarget`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrphanChunkCandidate {
    pub target_id: TargetId,
    pub chain_id: ChainId,
    pub chunk_id: ChunkId,
    pub logical_byte_len: u32,
    pub truncate_seq: u32,
    pub repaired: bool,
}

/// Summary report emitted by [`run_online_fsck`].
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FsckReport {
    pub shards_scanned: usize,
    pub targets_scanned: usize,
    pub live_inodes: usize,
    pub graveyard_inodes: usize,
    pub storage_chunks_scanned: usize,
    pub orphan_candidates: Vec<OrphanChunkCandidate>,
    pub orphans_reclaimed: usize,
    pub repair_mode: bool,
    pub healthy: bool,
}

/// Runs an online scan (and optional double-verified `--repair` orphan chunk reclamation)
/// against a live `zulufs` cluster.
pub async fn run_online_fsck(
    meta_endpoints: Vec<EndpointAddr>,
    repair: bool,
) -> Result<FsckReport> {
    let auth = crate::cluster_admin::AdminRpcAuth::in_process_default(false)?;
    run_online_fsck_with_auth(meta_endpoints, repair, auth).await
}

/// Runs an online scan (and optional double-verified `--repair` orphan chunk reclamation)
/// against a live `zulufs` cluster using explicit operator/break-glass credentials.
pub async fn run_online_fsck_with_auth(
    meta_endpoints: Vec<EndpointAddr>,
    repair: bool,
    auth: crate::cluster_admin::AdminRpcAuth,
) -> Result<FsckReport> {
    let transport = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
    let router = RouterCache::new(Arc::clone(&transport), meta_endpoints);
    let chain_table = router.refresh_chain_table().await?;
    let shard_routes = router.refresh_shard_map().await?;

    let mut shard_ids: Vec<HomeShardId> = shard_routes.keys().copied().collect();
    if shard_ids.is_empty() {
        shard_ids.push(HomeShardId(0));
    }

    let mut live_inodes: HashSet<InodeId> = HashSet::new();
    let mut graveyard_inodes: HashSet<InodeId> = HashSet::new();
    for &sh in &shard_ids {
        let resp: ListInodesResp = router
            .call_meta_shard_authenticated(
                sh,
                RpcOpCode::NsListInodes,
                false,
                auth.role,
                &auth.secret,
                &ListInodesReq {},
            )
            .await?;
        live_inodes.extend(resp.live_inodes);
        graveyard_inodes.extend(resp.graveyard_inodes);
    }

    let mut targets_scanned = 0usize;
    let mut storage_chunks_scanned = 0usize;
    let mut orphan_candidates: Vec<OrphanChunkCandidate> = Vec::new();

    for tinfo in chain_table.targets.values() {
        if tinfo.state != TargetState::HealthyActive {
            continue;
        }
        let ep = EndpointAddr::from(tinfo.endpoint.as_str());
        let req_bytes = zulufs_common::encode_compact_bytes(&StorageListChunksReq::default())?;
        let hdr = WireFrameHeader::new(
            RpcOpCode::StorageListChunks as u16,
            0,
            transport.tcp().next_request_id(),
            ChainEpoch(chain_table.table_epoch),
            ChunkVersion::ZERO,
            0,
            0,
        );
        let resp_bytes = transport.call_rpc(&ep, hdr, req_bytes).await?;
        let list_resp: StorageListChunksResp = zulufs_common::decode_compact(&resp_bytes)?;
        targets_scanned += 1;
        storage_chunks_scanned += list_resp.chunks.len();

        for rec in list_resp.chunks {
            let ino = rec.chunk_id.inode_id;
            if !live_inodes.contains(&ino) && !graveyard_inodes.contains(&ino) {
                orphan_candidates.push(OrphanChunkCandidate {
                    target_id: list_resp.target_id,
                    chain_id: rec.chain_id,
                    chunk_id: rec.chunk_id,
                    logical_byte_len: rec.logical_byte_len,
                    truncate_seq: rec.truncate_seq,
                    repaired: false,
                });
            }
        }
    }

    let mut orphans_reclaimed = 0usize;
    if repair && !orphan_candidates.is_empty() {
        // Double-verify every candidate against its authoritative home shard before deletion!
        // Fail closed on any shard whose `NsListInodes` fails (`R1 P0-1`).
        let mut verified_shards: HashSet<HomeShardId> = HashSet::new();
        let mut failed_shards: HashSet<HomeShardId> = HashSet::new();
        let mut fresh_live: HashSet<InodeId> = HashSet::new();
        let mut fresh_graveyard: HashSet<InodeId> = HashSet::new();

        // Group verified orphan candidate indices by `(chain_id, chunk_id)` so one CRAQ head
        // delete marks all replicas cleanly and falls back to direct target delete if needed.
        let mut verified_groups: BTreeMap<(ChainId, ChunkId), Vec<usize>> = BTreeMap::new();

        for (idx, cand) in orphan_candidates.iter().enumerate() {
            let home_shard = cand.chunk_id.inode_id.home_shard();
            if verified_shards.insert(home_shard) {
                match router
                    .call_meta_shard_authenticated::<_, ListInodesResp>(
                        home_shard,
                        RpcOpCode::NsListInodes,
                        false,
                        auth.role,
                        &auth.secret,
                        &ListInodesReq {},
                    )
                    .await
                {
                    Ok(resp) => {
                        fresh_live.extend(resp.live_inodes);
                        fresh_graveyard.extend(resp.graveyard_inodes);
                    }
                    Err(_) => {
                        failed_shards.insert(home_shard);
                    }
                }
            }
            if failed_shards.contains(&home_shard) {
                continue;
            }
            if fresh_live.contains(&cand.chunk_id.inode_id)
                || fresh_graveyard.contains(&cand.chunk_id.inode_id)
            {
                continue;
            }
            let getattr_res: Result<GetattrResp> = router
                .call_meta_shard(
                    home_shard,
                    RpcOpCode::NsGetattr,
                    false,
                    &GetattrReq {
                        inode_id: cand.chunk_id.inode_id,
                    },
                )
                .await;
            if !matches!(
                getattr_res,
                Err(ZulufsError::EntryNotFound(ref msg)) if !msg.contains("is not hosted on this")
            ) {
                continue;
            }
            verified_groups
                .entry((cand.chain_id, cand.chunk_id))
                .or_default()
                .push(idx);
        }

        let delete_on_ep = |tinfo: &zulufs_common::TargetInfo,
                            chain_id: ChainId,
                            epoch: ChainEpoch,
                            chunk_id: ChunkId| {
            let transport = Arc::clone(&transport);
            let ep = EndpointAddr::from(tinfo.endpoint.as_str());
            let mut scrub_key = zulufs_common::derive_target_scrub_key(
                &auth.secret,
                tinfo.target_id,
                tinfo.host_id,
                tinfo.rack_id,
                &tinfo.endpoint,
            );
            let role = auth.role;
            async move {
                let del_req = StorageDeleteChunkReq {
                    chain_id,
                    chain_epoch: epoch,
                    chunk_id,
                    cutoff_truncate_seq: None,
                };
                let inner = match zulufs_common::encode_compact(&del_req) {
                    Ok(v) => v,
                    Err(_) => {
                        scrub_key.fill(0);
                        return false;
                    }
                };
                let mut hdr = WireFrameHeader::new(
                    RpcOpCode::StorageDeleteChunk as u16,
                    WIRE_FLAG_MUTATING | zulufs_common::WIRE_FLAG_HAS_AUTH_ENVELOPE,
                    transport.tcp().next_request_id(),
                    epoch,
                    ChunkVersion::ZERO,
                    0,
                    0,
                );
                let sealed = bytes::Bytes::from(zulufs_common::seal_authenticated_payload(
                    role,
                    &scrub_key,
                    RpcOpCode::StorageDeleteChunk as u16,
                    hdr.auth_context(),
                    zulufs_common::current_wall_ms(),
                    &inner,
                ));
                scrub_key.fill(0);
                hdr.payload_len = sealed.len() as u32;
                if let Ok(bytes) = transport.call_rpc(&ep, hdr, sealed).await
                    && let Ok(resp) =
                        zulufs_common::decode_compact::<StorageDeleteChunkResp>(&bytes)
                {
                    return resp.deleted;
                }
                false
            }
        };

        for ((chain_id, chunk_id), indices) in verified_groups {
            let mut head_deleted = false;
            if let Some(chain) = chain_table.chains.get(&chain_id)
                && let Some(head_id) = chain.head()
                && let Some(head_info) = chain_table.targets.get(&head_id)
            {
                head_deleted = delete_on_ep(head_info, chain_id, chain.chain_epoch, chunk_id).await;
            }
            if head_deleted {
                for idx in indices {
                    orphan_candidates[idx].repaired = true;
                    orphans_reclaimed += 1;
                }
                continue;
            }
            // Fallback: issue direct `StorageDeleteChunk` on each holding target (e.g. if chain
            // disappeared or orphan existed only on a replica / non-head target).
            for idx in indices {
                let tid = orphan_candidates[idx].target_id;
                let epoch = chain_table
                    .chains
                    .get(&chain_id)
                    .map_or(ChainEpoch(0), |c| c.chain_epoch);
                if let Some(tinfo) = chain_table.targets.get(&tid)
                    && delete_on_ep(tinfo, chain_id, epoch, chunk_id).await
                {
                    orphan_candidates[idx].repaired = true;
                    orphans_reclaimed += 1;
                }
            }
        }
    }

    let remaining_orphans = orphan_candidates.iter().filter(|c| !c.repaired).count();
    Ok(FsckReport {
        shards_scanned: shard_ids.len(),
        targets_scanned,
        live_inodes: live_inodes.len(),
        graveyard_inodes: graveyard_inodes.len(),
        storage_chunks_scanned,
        orphan_candidates,
        orphans_reclaimed,
        repair_mode: repair,
        healthy: remaining_orphans == 0,
    })
}

/// Formats a [`FsckReport`] as a concise human-readable table.
pub fn format_fsck_table(r: &FsckReport) -> String {
    format!(
        "ZuluFS Online FSCK Report\n\
         --------------------------\n\
         Shards scanned         : {}\n\
         Targets scanned        : {}\n\
         Live inodes            : {}\n\
         Graveyard inodes       : {}\n\
         Storage chunks scanned : {}\n\
         Orphan candidates      : {}\n\
         Orphans reclaimed      : {}\n\
         Repair mode            : {}\n\
         Cluster healthy        : {}\n",
        r.shards_scanned,
        r.targets_scanned,
        r.live_inodes,
        r.graveyard_inodes,
        r.storage_chunks_scanned,
        r.orphan_candidates.len(),
        r.orphans_reclaimed,
        r.repair_mode,
        r.healthy
    )
}

/// Connects a lightweight admin [`ZulufsClient`] for `zulufs quota` / `zulufs trash` CLI commands.
pub async fn connect_admin_client(meta_endpoints: Vec<EndpointAddr>) -> Result<Arc<ZulufsClient>> {
    ZulufsClient::connect(ZulufsClientConfig::new(meta_endpoints)).await
}
