//! Leader-following Meta RPC router, `ChainTable` epoch cache, and lazy permanent `AllocView` cache.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use parking_lot::RwLock;
use serde::Serialize;
use serde::de::DeserializeOwned;
use zulufs_common::{
    AllocView, ChainEntry, ChainEpoch, ChainId, ChainTable, ChunkId, ChunkVersion, GetAllocViewReq,
    GetAllocViewResp, GetChainTableReq, GetChainTableResp, GetChunkRoutingReq, GetChunkRoutingResp,
    InodeAttr, InodeTruncateFence, Result, RpcOpCode, WIRE_FLAG_MUTATING, WireFrameHeader,
    ZulufsError,
};
use zulufs_transport::{DualModeTransport, EndpointAddr};

use crate::hedged_reader::HedgedReader;

struct RouterState {
    meta_endpoints: Vec<EndpointAddr>,
    placement_leader: Option<EndpointAddr>,
    namespace_leader: Option<EndpointAddr>,
    chain_table: ChainTable,
    active_alloc_view_id: u32,
    /// Content-immutable `AllocView` cache keyed by `alloc_view_id` (permanent once loaded).
    alloc_views: HashMap<u32, Arc<AllocView>>,
    /// Cached sparse `ChunkStripe` overrides (`ChunkId -> ChainId`).
    chunk_overrides: HashMap<ChunkId, ChainId>,
}

/// Thread-safe topology, leader, `AllocView`, and `HedgedReader` cache shared across a `ZulufsClient`.
pub struct RouterCache {
    transport: Arc<DualModeTransport>,
    hedged_reader: Arc<HedgedReader>,
    state: RwLock<RouterState>,
}

impl RouterCache {
    pub fn new(transport: Arc<DualModeTransport>, meta_endpoints: Vec<EndpointAddr>) -> Arc<Self> {
        Arc::new(Self {
            transport,
            hedged_reader: HedgedReader::with_defaults(),
            state: RwLock::new(RouterState {
                meta_endpoints,
                placement_leader: None,
                namespace_leader: None,
                chain_table: ChainTable::default(),
                active_alloc_view_id: 1,
                alloc_views: HashMap::new(),
                chunk_overrides: HashMap::new(),
            }),
        })
    }

    pub fn transport(&self) -> &Arc<DualModeTransport> {
        &self.transport
    }

    pub fn hedged_reader(&self) -> &Arc<HedgedReader> {
        &self.hedged_reader
    }

    pub fn active_alloc_view_id(&self) -> u32 {
        self.state.read().active_alloc_view_id
    }

    pub fn chain_table(&self) -> ChainTable {
        self.state.read().chain_table.clone()
    }

    pub fn record_override_local(&self, chunk_id: ChunkId, chain_id: ChainId) {
        self.state
            .write()
            .chunk_overrides
            .insert(chunk_id, chain_id);
    }

    /// Calls a `PlacementGroup` (`is_placement = true`) or `NamespaceGroup` (`false`) RPC,
    /// automatically following `NotLeader` hints and surviving transient leader failovers.
    pub async fn call_meta<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        is_placement: bool,
        op: RpcOpCode,
        mutating: bool,
        req: &Req,
    ) -> Result<Resp> {
        let payload =
            Bytes::from(serde_json::to_vec(req).map_err(|e| ZulufsError::Codec(e.to_string()))?);
        let req_id = self.transport.tcp().next_request_id();
        let flags = if mutating { WIRE_FLAG_MUTATING } else { 0 };

        let mut last_err: Option<ZulufsError> = None;
        for attempt in 0..35u64 {
            let candidates = {
                let st = self.state.read();
                let mut list = Vec::new();
                let cached = if is_placement {
                    st.placement_leader.clone()
                } else {
                    st.namespace_leader.clone()
                };
                if let Some(c) = cached {
                    list.push(c);
                }
                for ep in &st.meta_endpoints {
                    if !list.contains(ep) {
                        list.push(ep.clone());
                    }
                }
                list
            };

            let mut retry_immediately = false;
            let mut tried_in_round: Vec<EndpointAddr> = Vec::with_capacity(candidates.len());
            for ep in candidates {
                tried_in_round.push(ep.clone());
                let hdr = WireFrameHeader::new(
                    op as u16,
                    flags,
                    req_id,
                    ChainEpoch(0),
                    ChunkVersion::ZERO,
                    0,
                    0,
                );
                match self.transport.call_rpc(&ep, hdr, payload.clone()).await {
                    Ok(bytes) => {
                        {
                            let mut st = self.state.write();
                            if is_placement {
                                st.placement_leader = Some(ep);
                            } else {
                                st.namespace_leader = Some(ep);
                            }
                        }
                        if bytes.is_empty() {
                            return serde_json::from_slice(b"null")
                                .map_err(|e| ZulufsError::Codec(e.to_string()));
                        }
                        return serde_json::from_slice(&bytes)
                            .map_err(|e| ZulufsError::Codec(e.to_string()));
                    }
                    Err(ZulufsError::NotLeader {
                        leader_addr: Some(addr),
                        ..
                    }) => {
                        let lep = EndpointAddr::from(addr.as_str());
                        let already_tried = tried_in_round.contains(&lep);
                        {
                            let mut st = self.state.write();
                            if is_placement {
                                st.placement_leader = Some(lep);
                            } else {
                                st.namespace_leader = Some(lep);
                            }
                        }
                        let nl = ZulufsError::NotLeader {
                            group_id: if is_placement { 0 } else { 1 },
                            leader_id: None,
                            leader_addr: Some(addr),
                        };
                        if !already_tried {
                            if attempt < 2 {
                                retry_immediately = true;
                            }
                            last_err = Some(nl);
                            break;
                        } else {
                            last_err.get_or_insert(nl);
                        }
                    }
                    Err(e @ ZulufsError::NotLeader { .. })
                    | Err(e @ ZulufsError::TransportClosed(_)) => {
                        last_err = Some(e);
                    }
                    Err(other) => return Err(other),
                }
            }
            if !retry_immediately {
                let backoff_ms = (40 + attempt * 10).min(100);
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
        }
        Err(last_err
            .unwrap_or_else(|| ZulufsError::TransportClosed("no meta endpoints configured".into())))
    }

    /// Refreshes the cached `ChainTable` and `active_alloc_view_id` from `PlacementGroup`.
    pub async fn refresh_chain_table(&self) -> Result<ChainTable> {
        let resp: GetChainTableResp = self
            .call_meta(
                true,
                RpcOpCode::PlacementGetChainTable,
                false,
                &GetChainTableReq { min_epoch: None },
            )
            .await?;
        let mut st = self.state.write();
        st.chain_table = resp.chain_table.clone();
        if resp.active_alloc_view_id > 0 {
            st.active_alloc_view_id = resp.active_alloc_view_id;
        }
        Ok(resp.chain_table)
    }

    /// Permanently caches immutable `AllocView` by `alloc_view_id` (fetching lazily once on miss).
    pub async fn get_or_fetch_alloc_view(&self, alloc_view_id: u32) -> Result<Arc<AllocView>> {
        if let Some(view) = self.state.read().alloc_views.get(&alloc_view_id).cloned() {
            return Ok(view);
        }
        let resp: GetAllocViewResp = self
            .call_meta(
                true,
                RpcOpCode::PlacementGetAllocView,
                false,
                &GetAllocViewReq { alloc_view_id },
            )
            .await?;
        let arc = Arc::new(resp.alloc_view);
        self.state
            .write()
            .alloc_views
            .insert(alloc_view_id, Arc::clone(&arc));
        Ok(arc)
    }

    /// Resolves `(ChainEntry, head EndpointAddr)` for `(attr, chunk_idx)`, checking sparse
    /// `ChunkStripe` overrides when `attr.has_stripe_overrides || force_refresh`.
    pub async fn resolve_chunk_target(
        &self,
        attr: &InodeAttr,
        chunk_idx: u32,
        force_refresh: bool,
    ) -> Result<(ChainEntry, EndpointAddr, Option<InodeTruncateFence>)> {
        let chunk_id = ChunkId::new(attr.inode_id, chunk_idx);
        let mut refreshed_fence = None;

        let chain_id = if attr.has_stripe_overrides || force_refresh {
            if !force_refresh {
                if let Some(cached) = self.state.read().chunk_overrides.get(&chunk_id).copied() {
                    cached
                } else {
                    let routing: GetChunkRoutingResp = self
                        .call_meta(
                            false,
                            RpcOpCode::NsGetChunkRouting,
                            false,
                            &GetChunkRoutingReq { chunk_id },
                        )
                        .await?;
                    refreshed_fence = Some(routing.truncate_fence);
                    if let Some(ov) = routing.override_chain {
                        self.state.write().chunk_overrides.insert(chunk_id, ov);
                        ov
                    } else {
                        let view = self
                            .get_or_fetch_alloc_view(attr.stripe_seed.alloc_view_id)
                            .await?;
                        attr.stripe_seed.resolve_chain(chunk_idx, &view)
                    }
                }
            } else {
                let routing: GetChunkRoutingResp = self
                    .call_meta(
                        false,
                        RpcOpCode::NsGetChunkRouting,
                        false,
                        &GetChunkRoutingReq { chunk_id },
                    )
                    .await?;
                refreshed_fence = Some(routing.truncate_fence);
                if let Some(ov) = routing.override_chain {
                    self.state.write().chunk_overrides.insert(chunk_id, ov);
                    ov
                } else {
                    let view = self
                        .get_or_fetch_alloc_view(attr.stripe_seed.alloc_view_id)
                        .await?;
                    attr.stripe_seed.resolve_chain(chunk_idx, &view)
                }
            }
        } else if let Some(cached) = self.state.read().chunk_overrides.get(&chunk_id).copied() {
            cached
        } else {
            let view = self
                .get_or_fetch_alloc_view(attr.stripe_seed.alloc_view_id)
                .await?;
            attr.stripe_seed.resolve_chain(chunk_idx, &view)
        };

        if force_refresh || self.state.read().chain_table.chains.is_empty() {
            let _ = self.refresh_chain_table().await?;
        }

        let (entry, head_ep) = self.lookup_chain_head(chain_id)?;
        Ok((entry, head_ep, refreshed_fence))
    }

    pub fn lookup_chain_head(&self, chain_id: ChainId) -> Result<(ChainEntry, EndpointAddr)> {
        let st = self.state.read();
        let entry = st
            .chain_table
            .chains
            .get(&chain_id)
            .cloned()
            .ok_or_else(|| {
                ZulufsError::EntryNotFound(format!("chain {chain_id:?} not in cache"))
            })?;
        let head_id = entry.head().ok_or(ZulufsError::TargetLeaseExpired {
            target_id: zulufs_common::TargetId(0),
        })?;
        let tinfo = st.chain_table.targets.get(&head_id).ok_or_else(|| {
            ZulufsError::EntryNotFound(format!("target {head_id:?} not in cache"))
        })?;
        Ok((entry, EndpointAddr::from(tinfo.endpoint.as_str())))
    }

    /// Selects an alternate writable virtual `ChainId` preferring the latest `active_alloc_view_id`
    /// (falling back to `birth_alloc_view_id`), rotating the starting scan index by `chunk_id` hash
    /// to avoid hotspot skew while excluding `excluded` and any `read_only_degraded` chains (`ADR-0011`, `P2-1`).
    pub async fn pick_alternate_chain(
        &self,
        birth_alloc_view_id: u32,
        chunk_id: ChunkId,
        excluded: &[ChainId],
    ) -> Result<ChainId> {
        let active_id = self.active_alloc_view_id();
        let view = match self.get_or_fetch_alloc_view(active_id).await {
            Ok(v) => v,
            Err(_) if active_id != birth_alloc_view_id => {
                self.get_or_fetch_alloc_view(birth_alloc_view_id).await?
            }
            Err(e) => return Err(e),
        };
        if view.slots.is_empty() {
            return Err(ZulufsError::NoSpaceHard {
                reason: "AllocView has zero slots".into(),
            });
        }
        let st = self.state.read();
        let excluded_members: std::collections::HashSet<zulufs_common::TargetId> = excluded
            .iter()
            .filter_map(|cid| st.chain_table.chains.get(cid))
            .flat_map(|c| c.members.iter().copied())
            .collect();
        let excluded_heads: Vec<zulufs_common::TargetId> = excluded
            .iter()
            .filter_map(|cid| st.chain_table.chains.get(cid).and_then(|c| c.head()))
            .collect();
        let start = ((chunk_id
            .inode_id
            .as_raw()
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            ^ u64::from(chunk_id.chunk_index).wrapping_mul(0xBF58_476D_1CE4_E5B9))
            as usize)
            % view.slots.len();
        let mut distinct_head_fallback: Option<ChainId> = None;
        let mut any_fallback: Option<ChainId> = None;
        for offset in 0..view.slots.len() {
            let cid = view.slots[(start + offset) % view.slots.len()];
            if excluded.contains(&cid) {
                continue;
            }
            let Some(entry) = st.chain_table.chains.get(&cid) else {
                continue;
            };
            if entry.read_only_degraded || entry.members.is_empty() {
                continue;
            }
            // Tier 1 preference: completely disjoint `members` set from all excluded chains!
            if entry.members.iter().all(|m| !excluded_members.contains(m)) {
                return Ok(cid);
            }
            // Tier 2 preference: distinct `Head` target.
            if distinct_head_fallback.is_none()
                && entry.head().is_none_or(|h| !excluded_heads.contains(&h))
            {
                distinct_head_fallback = Some(cid);
            }
            if any_fallback.is_none() {
                any_fallback = Some(cid);
            }
        }
        if let Some(cid) = distinct_head_fallback.or(any_fallback) {
            return Ok(cid);
        }
        Err(ZulufsError::NoSpaceHard {
            reason: format!("no writable alternate chain available excluding {excluded:?}"),
        })
    }
}
