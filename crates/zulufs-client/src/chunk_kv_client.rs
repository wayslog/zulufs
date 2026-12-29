//! Zero-clone weighted Rendezvous Hashing (HRW) `256-bit` `Chunk KV` client (`ADR-0005`).
//!
//! Features:
//! - `< 10 µs` offline/degraded/suspected target bypass using `RouterCache::chain_table_arc()` +
//!   local per-target circuit breaker (`DashMap<TargetId, Instant>`).
//! - Configurable `K = 1..=3` hot-prefix replicas with instant replica fallback and immediate
//!   `Ok(None)` (`CacheMiss`) on all misses/unhealthy targets so LLM TTFT never stalls.
//! - Transparent inline (`<= 64 KiB`) and zero-copy RMA window (`> 64 KiB`) transfers.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::DashMap;
use zulufs_common::{
    CHUNK_SIZE_BYTES, ChainEpoch, ChunkKvBatchGetItemReq, ChunkKvBatchGetReq, ChunkKvBatchGetResp,
    ChunkKvDeleteReq, ChunkKvDeleteResp, ChunkKvGetReq, ChunkKvGetResp, ChunkKvKey, ChunkKvPutReq,
    ChunkKvPutResp, ChunkVersion, Result, RpcOpCode, SUBBLOCK_SIZE_BYTES, TINY_KV_MAX_BYTES,
    TargetId, TargetState, WireFrameHeader, ZulufsError,
};
use zulufs_io::{AlignedBufferPool, BufClass, HopChannel};
use zulufs_transport::{DualModeTransport, EndpointAddr, ExternalRmaSlice, RmaBufferOwner};

use crate::router_cache::RouterCache;

/// Configuration for [`ChunkKvClient`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkKvClientConfig {
    /// Local circuit-breaker cooldown after a transport/RPC failure on a target.
    pub circuit_breaker_cooldown: Duration,
    /// Default hot-prefix replica factor (`1..=3`).
    pub default_replicas: u8,
}

impl Default for ChunkKvClientConfig {
    fn default() -> Self {
        Self {
            circuit_breaker_cooldown: Duration::from_secs(5),
            default_replicas: 1,
        }
    }
}

/// Client handle for the ephemeral `256-bit` `Chunk KV` data plane (`ADR-0005`).
#[derive(Clone)]
pub struct ChunkKvClient {
    router: Arc<RouterCache>,
    transport: Arc<DualModeTransport>,
    pool: Arc<AlignedBufferPool>,
    tripped_targets: Arc<DashMap<TargetId, Instant>>,
    config: ChunkKvClientConfig,
}

impl ChunkKvClient {
    pub fn new(
        router: Arc<RouterCache>,
        transport: Arc<DualModeTransport>,
        pool: Arc<AlignedBufferPool>,
        config: ChunkKvClientConfig,
    ) -> Self {
        Self {
            router,
            transport,
            pool,
            tripped_targets: Arc::new(DashMap::new()),
            config,
        }
    }

    /// Manually trips a target in the local circuit breaker (or called automatically on RPC failure).
    pub fn trip_target(&self, target_id: TargetId) {
        self.tripped_targets.insert(
            target_id,
            Instant::now() + self.config.circuit_breaker_cooldown,
        );
    }

    /// Clears a target from the local circuit breaker.
    pub fn reset_target(&self, target_id: TargetId) {
        self.tripped_targets.remove(&target_id);
    }

    /// Selects up to `limit` strictly `HealthyActive` (and non-tripped) targets for `key` using
    /// weighted Rendezvous Hashing (HRW) in `< 10 µs` with zero `ChainTable` cloning.
    pub fn select_healthy_targets(
        &self,
        key: &ChunkKvKey,
        limit: usize,
    ) -> Vec<(TargetId, EndpointAddr)> {
        let table = self.router.chain_table_arc();
        let now = Instant::now();
        let key_bytes = key.to_be_bytes();

        let mut scored: Vec<(f64, TargetId, EndpointAddr)> =
            Vec::with_capacity(table.targets.len());

        for (&tid, info) in &table.targets {
            if info.state != TargetState::HealthyActive {
                continue;
            }
            if let Some(until) = self.tripped_targets.get(&tid) {
                if *until > now {
                    continue;
                }
                drop(until);
                self.tripped_targets.remove(&tid);
            }
            let ep = EndpointAddr::from(info.endpoint.as_str());
            let score = weighted_hrw_score(&key_bytes, tid, info.capacity_bytes);
            scored.push((score, tid, ep));
        }

        // Highest weighted HRW score wins; break ties deterministically by TargetId.
        scored.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.0.cmp(&b.1.0)));
        scored
            .into_iter()
            .take(limit)
            .map(|(_, tid, ep)| (tid, ep))
            .collect()
    }

    /// Writes `data` for `key` to up to `K = replicas.clamp(1, 3)` healthy HRW targets.
    /// Returns the number of replicas successfully written.
    pub async fn put_chunk(&self, key: ChunkKvKey, data: &[u8], replicas: u8) -> Result<usize> {
        if data.is_empty() {
            return Err(ZulufsError::InvalidArgument(
                "ChunkKv put payload cannot be empty".to_owned(),
            ));
        }
        if data.len() > CHUNK_SIZE_BYTES {
            return Err(ZulufsError::InvalidArgument(format!(
                "ChunkKv put payload {} B exceeds CHUNK_SIZE_BYTES ({CHUNK_SIZE_BYTES})",
                data.len()
            )));
        }
        let target_k = usize::from(replicas.clamp(1, 3));
        let candidates = self.select_healthy_targets(&key, target_k.saturating_add(2));
        if candidates.is_empty() {
            return Ok(0);
        }

        let mut written = 0usize;
        for (tid, ep) in candidates {
            if written >= target_k {
                break;
            }
            let res = self.put_to_target(&ep, key, data).await;
            match res {
                Ok(_) => written += 1,
                Err(e @ ZulufsError::InvalidArgument(_)) => return Err(e),
                Err(_) => self.trip_target(tid),
            }
        }
        Ok(written)
    }

    /// Zero-copy DMA `Chunk KV` put exporting an externally-pinned [`ExternalRmaSlice`] (e.g.,
    /// USRBIO `/dev/shm` Write slab) directly via `RmaBufferOwner::ExternalReadOnly`.
    pub async fn put_chunk_dma(
        &self,
        key: ChunkKvKey,
        data: ExternalRmaSlice,
        replicas: u8,
    ) -> Result<usize> {
        if data.is_empty() {
            return Err(ZulufsError::InvalidArgument(
                "ChunkKv put payload cannot be empty".to_owned(),
            ));
        }
        if data.len() > CHUNK_SIZE_BYTES {
            return Err(ZulufsError::InvalidArgument(format!(
                "ChunkKv put payload {} B exceeds CHUNK_SIZE_BYTES ({CHUNK_SIZE_BYTES})",
                data.len()
            )));
        }
        let target_k = usize::from(replicas.clamp(1, 3));
        let candidates = self.select_healthy_targets(&key, target_k.saturating_add(2));
        if candidates.is_empty() {
            return Ok(0);
        }

        let mut written = 0usize;
        for (tid, ep) in candidates {
            if written >= target_k {
                break;
            }
            // P0-5: Never reuse an `ExternalRmaSlice` in-place after an unfenced failure!
            if data.has_unfenced_peers() {
                let _ = crate::file_io::drain_unfenced_if_direct_sdk(&self.transport, &data).await;
                return Err(ZulufsError::TransportClosed(
                    "refusing ChunkKvPut DMA retry on unfenced external slice".into(),
                ));
            }
            crate::file_io::record_active_peer(&ep);
            let res = self.put_dma_to_target(&ep, key, data.clone()).await;
            match res {
                Ok(_) => written += 1,
                Err(e @ ZulufsError::InvalidArgument(_)) => {
                    let _ =
                        crate::file_io::drain_unfenced_if_direct_sdk(&self.transport, &data).await;
                    return Err(e);
                }
                Err(_) => self.trip_target(tid),
            }
        }
        crate::file_io::drain_unfenced_if_direct_sdk(&self.transport, &data).await?;
        Ok(written)
    }

    /// Zero-copy DMA `Chunk KV` get landing bytes directly into `dst` (`/dev/shm` Read slab) via
    /// `RmaBufferOwner::ExternalWriteOnly`, returning `Ok(Some(len))` on hit or `Ok(None)` on miss.
    pub async fn get_chunk_into_dma(
        &self,
        key: ChunkKvKey,
        dst: ExternalRmaSlice,
        replicas: u8,
    ) -> Result<Option<usize>> {
        if dst.is_empty() {
            return Ok(None);
        }
        let target_k = usize::from(replicas.clamp(1, 3));
        let candidates = self.select_healthy_targets(&key, target_k);
        for (tid, ep) in candidates {
            // P0-5: Refuse in-place retry reuse when `dst` still has unfenced remote peers!
            if dst.has_unfenced_peers() {
                let _ = crate::file_io::drain_unfenced_if_direct_sdk(&self.transport, &dst).await;
                return Err(ZulufsError::TransportClosed(
                    "refusing ChunkKvGet DMA retry on unfenced external slice".into(),
                ));
            }
            crate::file_io::record_active_peer(&ep);
            match self.get_dma_from_target(&ep, key, dst.clone()).await {
                Ok(Some(n)) => {
                    crate::file_io::drain_unfenced_if_direct_sdk(&self.transport, &dst).await?;
                    return Ok(Some(n));
                }
                Ok(None) => continue,
                Err(e @ ZulufsError::InvalidArgument(_)) => {
                    let _ =
                        crate::file_io::drain_unfenced_if_direct_sdk(&self.transport, &dst).await;
                    return Err(e);
                }
                Err(_) => {
                    self.trip_target(tid);
                    continue;
                }
            }
        }
        crate::file_io::drain_unfenced_if_direct_sdk(&self.transport, &dst).await?;
        Ok(None)
    }

    /// Reads `key` directly into `dst`, probing up to `K = replicas.clamp(1, 3)` healthy HRW
    /// targets with instant fallback and returning `Ok(None)` (`CacheMiss`) on miss or outage.
    pub async fn get_chunk_into(
        &self,
        key: ChunkKvKey,
        dst: &mut [u8],
        replicas: u8,
    ) -> Result<Option<usize>> {
        let target_k = usize::from(replicas.clamp(1, 3));
        let candidates = self.select_healthy_targets(&key, target_k);
        for (tid, ep) in candidates {
            match self.get_from_target(&ep, key, dst.len()).await {
                Ok(Some(bytes)) => {
                    if bytes.len() > dst.len() {
                        return Err(ZulufsError::InvalidArgument(format!(
                            "ChunkKvGet payload {} B exceeds destination buffer {} B",
                            bytes.len(),
                            dst.len()
                        )));
                    }
                    dst[..bytes.len()].copy_from_slice(&bytes);
                    return Ok(Some(bytes.len()));
                }
                Ok(None) => continue,
                Err(e @ ZulufsError::InvalidArgument(_)) => return Err(e),
                Err(_) => {
                    self.trip_target(tid);
                    continue;
                }
            }
        }
        Ok(None)
    }

    /// Convenience helper returning owned `Bytes` on hit or `None` on `CacheMiss`.
    pub async fn get_chunk(
        &self,
        key: ChunkKvKey,
        max_len: usize,
        replicas: u8,
    ) -> Result<Option<Bytes>> {
        let target_k = usize::from(replicas.clamp(1, 3));
        let candidates = self.select_healthy_targets(&key, target_k);
        for (tid, ep) in candidates {
            match self.get_from_target(&ep, key, max_len).await {
                Ok(Some(bytes)) => return Ok(Some(bytes)),
                Ok(None) => continue,
                Err(e @ ZulufsError::InvalidArgument(_)) => return Err(e),
                Err(_) => {
                    self.trip_target(tid);
                    continue;
                }
            }
        }
        Ok(None)
    }

    /// Batched `Chunk KV` lookup grouping keys by primary healthy HRW target, with replica fallback.
    pub async fn batch_get_chunks(
        &self,
        keys: &[ChunkKvKey],
        max_item_len: usize,
        replicas: u8,
    ) -> Result<Vec<Option<Bytes>>> {
        let target_k = usize::from(replicas.clamp(1, 3));
        let mut results: Vec<Option<Bytes>> = vec![None; keys.len()];
        let mut grouped: HashMap<TargetId, (EndpointAddr, Vec<(usize, ChunkKvKey)>)> =
            HashMap::new();
        let mut fallback_indices: Vec<usize> = Vec::new();

        for (idx, &key) in keys.iter().enumerate() {
            let candidates = self.select_healthy_targets(&key, target_k);
            if let Some((tid, ep)) = candidates.into_iter().next() {
                grouped
                    .entry(tid)
                    .or_insert_with(|| (ep, Vec::new()))
                    .1
                    .push((idx, key));
            }
        }

        for (tid, (ep, batch_items)) in grouped {
            if max_item_len <= TINY_KV_MAX_BYTES {
                let req = ChunkKvBatchGetReq {
                    items: batch_items
                        .iter()
                        .map(|&(_, key)| ChunkKvBatchGetItemReq {
                            key,
                            rma_window: None,
                        })
                        .collect(),
                };
                match self
                    .call_target_rpc::<_, ChunkKvBatchGetResp>(
                        &ep,
                        RpcOpCode::ChunkKvBatchGet,
                        &req,
                    )
                    .await
                {
                    Ok(resp) if resp.items.len() == batch_items.len() => {
                        for ((idx, _), item_resp) in batch_items.into_iter().zip(resp.items) {
                            if item_resp.hit
                                && let Some(inline) = item_resp.inline_data
                            {
                                results[idx] = Some(Bytes::from(inline));
                            } else if target_k > 1 {
                                fallback_indices.push(idx);
                            }
                        }
                    }
                    _ => {
                        self.trip_target(tid);
                        if target_k > 1 {
                            fallback_indices.extend(batch_items.into_iter().map(|(idx, _)| idx));
                        }
                    }
                }
            } else {
                // Large items (`> 64 KiB`) use per-item RMA windows via `get_chunk`.
                for (idx, key) in batch_items {
                    results[idx] = self.get_chunk(key, max_item_len, replicas).await?;
                }
            }
        }

        for idx in fallback_indices {
            if results[idx].is_none() {
                results[idx] = self.get_chunk(keys[idx], max_item_len, replicas).await?;
            }
        }

        Ok(results)
    }

    /// Deletes `key` across up to `K = replicas.clamp(1, 3)` healthy HRW targets.
    pub async fn delete_chunk(&self, key: ChunkKvKey, replicas: u8) -> Result<bool> {
        let target_k = usize::from(replicas.clamp(1, 3));
        let candidates = self.select_healthy_targets(&key, target_k);
        let mut any_existed = false;
        for (tid, ep) in candidates {
            let req = ChunkKvDeleteReq { key };
            match self
                .call_target_rpc::<_, ChunkKvDeleteResp>(&ep, RpcOpCode::ChunkKvDelete, &req)
                .await
            {
                Ok(resp) => any_existed |= resp.existed,
                Err(_) => self.trip_target(tid),
            }
        }
        Ok(any_existed)
    }

    async fn put_to_target(
        &self,
        ep: &EndpointAddr,
        key: ChunkKvKey,
        data: &[u8],
    ) -> Result<ChunkKvPutResp> {
        if data.len() > CHUNK_SIZE_BYTES {
            return Err(ZulufsError::InvalidArgument(format!(
                "ChunkKv put payload {} B exceeds CHUNK_SIZE_BYTES ({CHUNK_SIZE_BYTES})",
                data.len()
            )));
        }
        if data.len() <= TINY_KV_MAX_BYTES {
            let req = ChunkKvPutReq {
                key,
                byte_len: data.len() as u32,
                inline_data: Some(data.to_vec()),
                rma_window: None,
                stream_offset: 0,
                total_byte_len: None,
                commit_final: None,
            };
            return self.call_target_rpc(ep, RpcOpCode::ChunkKvPut, &req).await;
        }
        if data.len() <= SUBBLOCK_SIZE_BYTES {
            return self.put_rma_window(ep, key, data, 0, None, None).await;
        }
        // `Slot2M64M` (`> 2 MiB ..= 64 MiB`): stream in `<= 2 MiB` RMA windows so control frames
        // never carry inline payloads above `64 KiB` (`R1 P0-9`).
        let total = data.len();
        let mut off = 0usize;
        let mut last_resp = None;
        while off < total {
            let step = (total - off).min(SUBBLOCK_SIZE_BYTES);
            let is_final = off + step == total;
            let resp = self
                .put_rma_window(
                    ep,
                    key,
                    &data[off..off + step],
                    off as u32,
                    Some(total as u32),
                    Some(is_final),
                )
                .await?;
            last_resp = Some(resp);
            off += step;
        }
        last_resp.ok_or_else(|| ZulufsError::InvalidArgument("empty ChunkKv payload".into()))
    }

    async fn put_rma_window(
        &self,
        ep: &EndpointAddr,
        key: ChunkKvKey,
        slice: &[u8],
        stream_offset: u32,
        total_byte_len: Option<u32>,
        commit_final: Option<bool>,
    ) -> Result<ChunkKvPutResp> {
        let mut wbuf = self
            .pool
            .alloc(HopChannel::ClientHop1, BufClass::for_len(slice.len())?)?;
        wbuf[..slice.len()].copy_from_slice(slice);
        let frozen = wbuf.freeze_len(slice.len())?;
        let hdr = WireFrameHeader::new(
            RpcOpCode::ChunkKvPut as u16,
            0,
            0,
            ChainEpoch(0),
            ChunkVersion::ZERO,
            0,
            0,
        );
        let (resp_bytes, _owner) = self
            .transport
            .call_rpc_with_rma(
                ep,
                hdr,
                RmaBufferOwner::ReadOnly(frozen),
                slice.len() as u32,
                |desc| {
                    let req = ChunkKvPutReq {
                        key,
                        byte_len: slice.len() as u32,
                        inline_data: None,
                        rma_window: Some(desc),
                        stream_offset,
                        total_byte_len,
                        commit_final,
                    };
                    zulufs_common::encode_compact_bytes(&req)
                },
            )
            .await?;
        zulufs_common::decode_compact(&resp_bytes)
    }

    async fn get_from_target(
        &self,
        ep: &EndpointAddr,
        key: ChunkKvKey,
        max_len: usize,
    ) -> Result<Option<Bytes>> {
        if max_len == 0 {
            return Ok(None);
        }
        if max_len <= TINY_KV_MAX_BYTES {
            let req = ChunkKvGetReq {
                key,
                rma_window: None,
                offset: 0,
                max_len: Some(max_len as u32),
            };
            let resp: ChunkKvGetResp = self
                .call_target_rpc(ep, RpcOpCode::ChunkKvGet, &req)
                .await?;
            if !resp.hit {
                return Ok(None);
            }
            if resp.byte_len as usize > max_len {
                return Err(ZulufsError::InvalidArgument(format!(
                    "ChunkKvGet payload {} B exceeds destination buffer {} B",
                    resp.byte_len, max_len
                )));
            }
            return Ok(resp.inline_data.map(Bytes::from));
        }

        let first_cap = max_len.min(SUBBLOCK_SIZE_BYTES);
        let Some((total, first_bytes)) = self.get_rma_window(ep, key, 0, first_cap).await? else {
            return Ok(None);
        };
        if total > max_len {
            return Err(ZulufsError::InvalidArgument(format!(
                "ChunkKvGet payload {total} B exceeds destination buffer {max_len} B"
            )));
        }
        if total <= first_cap {
            return Ok(Some(first_bytes));
        }
        let mut out = Vec::with_capacity(total);
        out.extend_from_slice(&first_bytes);
        let mut off = first_bytes.len();
        while off < total {
            let step = (total - off).min(SUBBLOCK_SIZE_BYTES);
            let Some((cur_total, chunk)) = self.get_rma_window(ep, key, off as u32, step).await?
            else {
                return Ok(None);
            };
            if cur_total != total || chunk.len() != step {
                return Ok(None);
            }
            out.extend_from_slice(&chunk);
            off += step;
        }
        Ok(Some(Bytes::from(out)))
    }

    async fn get_rma_window(
        &self,
        ep: &EndpointAddr,
        key: ChunkKvKey,
        offset: u32,
        win_len: usize,
    ) -> Result<Option<(usize, Bytes)>> {
        let rbuf = self
            .pool
            .alloc(HopChannel::ReadStaging, BufClass::for_len(win_len)?)?;
        let hdr = WireFrameHeader::new(
            RpcOpCode::ChunkKvGet as u16,
            0,
            0,
            ChainEpoch(0),
            ChunkVersion::ZERO,
            0,
            0,
        );
        let (resp_bytes, owner) = self
            .transport
            .call_rpc_with_rma(
                ep,
                hdr,
                RmaBufferOwner::WriteOnly(rbuf),
                win_len as u32,
                |desc| {
                    let req = ChunkKvGetReq {
                        key,
                        rma_window: Some(desc),
                        offset,
                        max_len: Some(win_len as u32),
                    };
                    zulufs_common::encode_compact_bytes(&req)
                },
            )
            .await?;
        let resp: ChunkKvGetResp = zulufs_common::decode_compact(&resp_bytes)?;
        if !resp.hit {
            return Ok(None);
        }
        let total = resp.byte_len as usize;
        let expected_got = total.saturating_sub(offset as usize).min(win_len);
        let bytes = match owner {
            RmaBufferOwner::WriteOnly(b) => {
                if expected_got > b.len() {
                    return Err(ZulufsError::Codec(format!(
                        "ChunkKvGetResp window len {expected_got} exceeds buffer {}",
                        b.len()
                    )));
                }
                Bytes::copy_from_slice(&b[..expected_got])
            }
            _ => unreachable!("allocated WriteOnly"),
        };
        Ok(Some((total, bytes)))
    }

    async fn put_dma_to_target(
        &self,
        ep: &EndpointAddr,
        key: ChunkKvKey,
        data: ExternalRmaSlice,
    ) -> Result<ChunkKvPutResp> {
        if data.len() <= TINY_KV_MAX_BYTES {
            let inline = data.to_vec_volatile();
            let req = ChunkKvPutReq {
                key,
                byte_len: inline.len() as u32,
                inline_data: Some(inline),
                rma_window: None,
                stream_offset: 0,
                total_byte_len: None,
                commit_final: None,
            };
            return self.call_target_rpc(ep, RpcOpCode::ChunkKvPut, &req).await;
        }
        if data.len() <= SUBBLOCK_SIZE_BYTES {
            return self.put_dma_rma_window(ep, key, data, 0, None, None).await;
        }
        let total = data.len();
        let mut off = 0usize;
        let mut last_resp = None;
        while off < total {
            let step = (total - off).min(SUBBLOCK_SIZE_BYTES);
            let is_final = off + step == total;
            let sub = data.subslice(off, step)?;
            let resp = self
                .put_dma_rma_window(ep, key, sub, off as u32, Some(total as u32), Some(is_final))
                .await?;
            last_resp = Some(resp);
            off += step;
        }
        last_resp.ok_or_else(|| ZulufsError::InvalidArgument("empty ChunkKv payload".into()))
    }

    async fn put_dma_rma_window(
        &self,
        ep: &EndpointAddr,
        key: ChunkKvKey,
        slice: ExternalRmaSlice,
        stream_offset: u32,
        total_byte_len: Option<u32>,
        commit_final: Option<bool>,
    ) -> Result<ChunkKvPutResp> {
        let len = slice.len() as u32;
        let hdr = WireFrameHeader::new(
            RpcOpCode::ChunkKvPut as u16,
            0,
            0,
            ChainEpoch(0),
            ChunkVersion::ZERO,
            0,
            0,
        );
        let (resp_bytes, _owner) = self
            .transport
            .call_rpc_with_rma(
                ep,
                hdr,
                RmaBufferOwner::ExternalReadOnly(slice),
                len,
                |desc| {
                    let req = ChunkKvPutReq {
                        key,
                        byte_len: len,
                        inline_data: None,
                        rma_window: Some(desc),
                        stream_offset,
                        total_byte_len,
                        commit_final,
                    };
                    zulufs_common::encode_compact_bytes(&req)
                },
            )
            .await?;
        zulufs_common::decode_compact(&resp_bytes)
    }

    async fn get_dma_from_target(
        &self,
        ep: &EndpointAddr,
        key: ChunkKvKey,
        dst: ExternalRmaSlice,
    ) -> Result<Option<usize>> {
        let max_len = dst.len();
        if max_len == 0 {
            return Ok(None);
        }
        if max_len <= TINY_KV_MAX_BYTES {
            let req = ChunkKvGetReq {
                key,
                rma_window: None,
                offset: 0,
                max_len: Some(max_len as u32),
            };
            let resp: ChunkKvGetResp = self
                .call_target_rpc(ep, RpcOpCode::ChunkKvGet, &req)
                .await?;
            if !resp.hit {
                return Ok(None);
            }
            if resp.byte_len as usize > max_len {
                return Err(ZulufsError::InvalidArgument(format!(
                    "ChunkKvGet payload {} B exceeds destination buffer {max_len} B",
                    resp.byte_len
                )));
            }
            let bytes = resp.inline_data.as_deref().unwrap_or(&[]);
            if bytes.len() != resp.byte_len as usize {
                return Err(ZulufsError::Codec(format!(
                    "ChunkKvGetResp inline len {} != byte_len {}",
                    bytes.len(),
                    resp.byte_len
                )));
            }
            if !bytes.is_empty() {
                dst.write_volatile_from(0, bytes)?;
            }
            return Ok(Some(bytes.len()));
        }

        let first_cap = max_len.min(SUBBLOCK_SIZE_BYTES);
        let first_sub = dst.subslice(0, first_cap)?;
        let Some((total, first_got)) = self.get_dma_rma_window(ep, key, 0, first_sub).await? else {
            return Ok(None);
        };
        if total > max_len {
            return Err(ZulufsError::InvalidArgument(format!(
                "ChunkKvGet payload {total} B exceeds destination buffer {max_len} B"
            )));
        }
        if total <= first_cap {
            return Ok(Some(first_got));
        }
        let mut off = first_got;
        while off < total {
            let step = (total - off).min(SUBBLOCK_SIZE_BYTES);
            let sub = dst.subslice(off, step)?;
            let Some((cur_total, got)) = self.get_dma_rma_window(ep, key, off as u32, sub).await?
            else {
                return Ok(None);
            };
            if cur_total != total || got != step {
                return Ok(None);
            }
            off += got;
        }
        Ok(Some(total))
    }

    async fn get_dma_rma_window(
        &self,
        ep: &EndpointAddr,
        key: ChunkKvKey,
        offset: u32,
        dst: ExternalRmaSlice,
    ) -> Result<Option<(usize, usize)>> {
        let win_len = dst.len();
        let hdr = WireFrameHeader::new(
            RpcOpCode::ChunkKvGet as u16,
            0,
            0,
            ChainEpoch(0),
            ChunkVersion::ZERO,
            0,
            0,
        );
        let (resp_bytes, _owner) = self
            .transport
            .call_rpc_with_rma(
                ep,
                hdr,
                RmaBufferOwner::ExternalWriteOnly(dst),
                win_len as u32,
                |desc| {
                    let req = ChunkKvGetReq {
                        key,
                        rma_window: Some(desc),
                        offset,
                        max_len: Some(win_len as u32),
                    };
                    zulufs_common::encode_compact_bytes(&req)
                },
            )
            .await?;
        let resp: ChunkKvGetResp = zulufs_common::decode_compact(&resp_bytes)?;
        if !resp.hit {
            return Ok(None);
        }
        let total = resp.byte_len as usize;
        let expected_got = total.saturating_sub(offset as usize).min(win_len);
        Ok(Some((total, expected_got)))
    }

    async fn call_target_rpc<Req: serde::Serialize, Resp: serde::de::DeserializeOwned>(
        &self,
        ep: &EndpointAddr,
        op: RpcOpCode,
        req: &Req,
    ) -> Result<Resp> {
        let payload = zulufs_common::encode_compact_bytes(req)?;
        let hdr = WireFrameHeader::new(
            op as u16,
            0,
            0,
            ChainEpoch(0),
            ChunkVersion::ZERO,
            payload.len() as u32,
            0,
        );
        let resp_bytes = self.transport.call_rpc(ep, hdr, payload).await?;
        zulufs_common::decode_compact(&resp_bytes)
    }
}

#[inline]
fn weighted_hrw_score(key_bytes: &[u8; 32], target_id: TargetId, capacity_bytes: u64) -> f64 {
    let mut buf = [0u8; 36];
    buf[..32].copy_from_slice(key_bytes);
    buf[32..36].copy_from_slice(&target_id.0.to_le_bytes());
    let h = xxhash_rust::xxh3::xxh3_64(&buf);
    // Map top 53 bits strictly into (0, 1) avoiding both ln(0) = -inf and ln(1) = 0 (`R1 P2-1`).
    let u = (((h >> 11) as f64) + 0.5) / ((1u64 << 53) as f64);
    let weight = (capacity_bytes.max(1) as f64).max(1.0);
    -weight / u.ln()
}
