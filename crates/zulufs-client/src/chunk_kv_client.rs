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
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::DashMap;
use zulufs_common::{
    CHUNK_SIZE_BYTES, ChainEpoch, ChunkKvBatchGetItemReq, ChunkKvBatchGetReq, ChunkKvBatchGetResp,
    ChunkKvDeleteReq, ChunkKvDeleteResp, ChunkKvGetReq, ChunkKvGetResp, ChunkKvKey, ChunkKvPutReq,
    ChunkKvPutResp, ChunkVersion, Result, RpcOpCode, SUBBLOCK_SIZE_BYTES, TINY_KV_MAX_BYTES,
    TargetId, TargetState, WireFrameHeader, ZulufsError, ephemeral_block_xxh3_64,
    verify_ephemeral_block_xxh3_64,
};
use zulufs_io::{AlignedBufferPool, BufClass, FixedBufMut, HopChannel};
use zulufs_transport::{DualModeTransport, EndpointAddr, ExternalRmaSlice, RmaBufferOwner};

use crate::router_cache::RouterCache;

/// Maximum worst-case raw inline payload bytes requested in a single `ChunkKvBatchGet` RPC so
/// compact binary wire frames (`1-Byte` versioned codec + raw `opt_bytes` slices) always remain
/// well under TCP Control frame limits (`< 4 MiB`).
const MAX_BATCH_INLINE_BYTES_PER_RPC: usize = 512 * 1024;
/// Upper bound on items per inline `ChunkKvBatchGet` RPC to bound per-frame struct overhead.
const MAX_BATCH_ITEMS_PER_RPC: usize = 256;
/// Bounded Window-0 retry backoff when a target's multi-window `ChunkKvPut` staging area
/// (`<= 128 MiB`) is momentarily saturated by concurrent `16–64 MiB` writers (`[P1-R3-1]`).
const WINDOW0_BUSY_INITIAL_BACKOFF: Duration = Duration::from_millis(1);
const WINDOW0_BUSY_MAX_BACKOFF: Duration = Duration::from_millis(8);
const DEFAULT_WINDOW0_BUSY_MAX_WAIT: Duration = Duration::from_secs(5);
/// Extra healthy HRW spillover candidates beyond `K = replicas.clamp(1, 3)` tried when a primary
/// target is transiently `Busy` or exhausted without tripping its circuit breaker. Shared
/// uniformly across puts, reads, batch reads, and deletes so any client can read or delete a
/// spilled-over block using the same `replicas` setting.
const SPILLOVER_CANDIDATE_EXTRA: usize = 2;

#[inline]
fn hrw_candidate_limit(replicas: u8) -> usize {
    usize::from(replicas.clamp(1, 3)).saturating_add(SPILLOVER_CANDIDATE_EXTRA)
}

enum TargetOpErr {
    LocalPool(ZulufsError),
    Remote(ZulufsError),
}

/// Monotonic per-put multi-window RMA stream identifier preventing concurrent multi-window puts
/// for the same key from colliding in `StorageRpcServer::chunk_kv_staging` (`R2 P0-1`).
static NEXT_KV_STREAM_ID: AtomicU64 = AtomicU64::new(1);

fn next_kv_stream_id() -> u64 {
    loop {
        let id = NEXT_KV_STREAM_ID.fetch_add(1, Ordering::Relaxed);
        if id != 0 {
            return id;
        }
    }
}

/// Configuration for [`ChunkKvClient`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkKvClientConfig {
    /// Local circuit-breaker cooldown after a transport/RPC failure on a target.
    pub circuit_breaker_cooldown: Duration,
    /// Default hot-prefix replica factor (`1..=3`).
    pub default_replicas: u8,
    /// Maximum wall-clock duration to retry Window 0 of a multi-window `ChunkKvPut` when a
    /// target returns `ZulufsError::Busy` under transient staging saturation (`[P1-R3-1]`).
    pub window0_busy_max_wait: Duration,
}

impl Default for ChunkKvClientConfig {
    fn default() -> Self {
        Self {
            circuit_breaker_cooldown: Duration::from_secs(5),
            default_replicas: 1,
            window0_busy_max_wait: DEFAULT_WINDOW0_BUSY_MAX_WAIT,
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

    /// Returns a cloned handle with a custom Window-0 `Busy` retry ceiling.
    pub fn with_window0_busy_max_wait(mut self, max_wait: Duration) -> Self {
        self.config.window0_busy_max_wait = max_wait;
        self
    }

    /// Returns the number of targets currently tripped in the local circuit breaker.
    pub fn active_tripped_target_count(&self) -> usize {
        let now = Instant::now();
        self.tripped_targets
            .iter()
            .filter(|entry| *entry.value() > now)
            .count()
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

    /// Writes `data` for `key` to up to `K = replicas.clamp(1, 3)` healthy HRW targets without
    /// a per-request TTL. Returns the number of replicas successfully written.
    pub async fn put_chunk(&self, key: ChunkKvKey, data: &[u8], replicas: u8) -> Result<usize> {
        self.put_chunk_with_ttl(key, data, replicas, None).await
    }

    /// Writes `data` for `key` with an optional `ttl_ms` (bounded by each target's configured
    /// `max_ttl_ms` ceiling) to up to `K = replicas.clamp(1, 3)` healthy HRW targets.
    /// Returns the number of replicas successfully written.
    pub async fn put_chunk_with_ttl(
        &self,
        key: ChunkKvKey,
        data: &[u8],
        replicas: u8,
        ttl_ms: Option<u64>,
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
        if ttl_ms == Some(0) {
            return Err(ZulufsError::InvalidArgument(
                "ChunkKv put ttl_ms must be > 0".to_owned(),
            ));
        }
        let target_k = usize::from(replicas.clamp(1, 3));
        let candidates = self.select_healthy_targets(&key, hrw_candidate_limit(replicas));
        if candidates.is_empty() {
            return Ok(0);
        }

        let mut written = 0usize;
        for (tid, ep) in candidates {
            if written >= target_k {
                break;
            }
            let res = self.put_to_target(&ep, key, data, ttl_ms).await;
            match res {
                Ok(_) => written += 1,
                Err(TargetOpErr::LocalPool(e)) => return Err(e),
                Err(TargetOpErr::Remote(e @ ZulufsError::InvalidArgument(_))) => return Err(e),
                Err(TargetOpErr::Remote(
                    ZulufsError::Busy(_) | ZulufsError::BufferPoolExhausted { .. },
                )) => {
                    // Transient remote staging or buffer-pool pressure: fall through to the next
                    // healthy HRW candidate without blacklisting a healthy target (`[P1-R3-1]`).
                }
                Err(TargetOpErr::Remote(_)) => self.trip_target(tid),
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
        self.put_chunk_dma_with_ttl(key, data, replicas, None).await
    }

    /// Zero-copy DMA `Chunk KV` put with an optional per-entry `ttl_ms` (bounded by each target's
    /// configured `max_ttl_ms` ceiling), exporting `data` directly via `RmaBufferOwner::ExternalReadOnly`.
    pub async fn put_chunk_dma_with_ttl(
        &self,
        key: ChunkKvKey,
        data: ExternalRmaSlice,
        replicas: u8,
        ttl_ms: Option<u64>,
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
        if ttl_ms == Some(0) {
            return Err(ZulufsError::InvalidArgument(
                "ChunkKv put ttl_ms must be > 0".to_owned(),
            ));
        }
        let target_k = usize::from(replicas.clamp(1, 3));
        let candidates = self.select_healthy_targets(&key, hrw_candidate_limit(replicas));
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
            let res = self.put_dma_to_target(&ep, key, data.clone(), ttl_ms).await;
            match res {
                Ok(_) => written += 1,
                Err(e @ ZulufsError::InvalidArgument(_)) => {
                    let _ =
                        crate::file_io::drain_unfenced_if_direct_sdk(&self.transport, &data).await;
                    return Err(e);
                }
                Err(ZulufsError::Busy(_) | ZulufsError::BufferPoolExhausted { .. }) => {
                    // Transient staging or buffer-pool pressure: fall through to the next healthy
                    // HRW candidate without blacklisting a healthy target (`[P1-R3-1]`).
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
        let candidates = self.select_healthy_targets(&key, hrw_candidate_limit(replicas));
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
                Err(ZulufsError::Busy(_) | ZulufsError::BufferPoolExhausted { .. }) => continue,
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
    /// targets plus spillover candidates with instant fallback and returning `Ok(None)`
    /// (`CacheMiss`) on miss or outage.
    pub async fn get_chunk_into(
        &self,
        key: ChunkKvKey,
        dst: &mut [u8],
        replicas: u8,
    ) -> Result<Option<usize>> {
        let candidates = self.select_healthy_targets(&key, hrw_candidate_limit(replicas));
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
                Err(TargetOpErr::LocalPool(ZulufsError::BufferPoolExhausted { .. })) => break,
                Err(TargetOpErr::LocalPool(e)) => return Err(e),
                Err(TargetOpErr::Remote(e @ ZulufsError::InvalidArgument(_))) => return Err(e),
                Err(TargetOpErr::Remote(
                    ZulufsError::Busy(_) | ZulufsError::BufferPoolExhausted { .. },
                )) => continue,
                Err(TargetOpErr::Remote(_)) => {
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
        self.get_chunk_with_policy(key, max_len, replicas, false)
            .await
    }

    async fn get_chunk_skip_oversized(
        &self,
        key: ChunkKvKey,
        max_len: usize,
        replicas: u8,
    ) -> Result<Option<Bytes>> {
        self.get_chunk_with_policy(key, max_len, replicas, true)
            .await
    }

    async fn get_chunk_with_policy(
        &self,
        key: ChunkKvKey,
        max_len: usize,
        replicas: u8,
        skip_oversized: bool,
    ) -> Result<Option<Bytes>> {
        self.get_chunk_with_policy_skipping(key, max_len, replicas, skip_oversized, None)
            .await
    }

    async fn get_chunk_with_policy_skipping(
        &self,
        key: ChunkKvKey,
        max_len: usize,
        replicas: u8,
        skip_oversized: bool,
        skip_target: Option<TargetId>,
    ) -> Result<Option<Bytes>> {
        let candidates = self.select_healthy_targets(&key, hrw_candidate_limit(replicas));
        for (tid, ep) in candidates {
            if skip_target == Some(tid) {
                continue;
            }
            match self
                .get_from_target_with_policy(&ep, key, max_len, skip_oversized)
                .await
            {
                Ok(Some(bytes)) => return Ok(Some(bytes)),
                Ok(None) => continue,
                Err(TargetOpErr::LocalPool(ZulufsError::BufferPoolExhausted { .. })) => break,
                Err(TargetOpErr::LocalPool(e)) => return Err(e),
                Err(TargetOpErr::Remote(e @ ZulufsError::InvalidArgument(_))) => return Err(e),
                Err(TargetOpErr::Remote(
                    ZulufsError::Busy(_) | ZulufsError::BufferPoolExhausted { .. },
                )) => continue,
                Err(TargetOpErr::Remote(_)) => {
                    self.trip_target(tid);
                    continue;
                }
            }
        }
        Ok(None)
    }

    /// Batched `Chunk KV` lookup grouping keys by primary healthy HRW target, with replica and
    /// non-tripping spillover fallback.
    pub async fn batch_get_chunks(
        &self,
        keys: &[ChunkKvKey],
        max_item_len: usize,
        replicas: u8,
    ) -> Result<Vec<Option<Bytes>>> {
        if keys.is_empty() || max_item_len == 0 {
            return Ok(vec![None; keys.len()]);
        }
        type BatchGetItem = (usize, ChunkKvKey, bool);
        let candidate_limit = hrw_candidate_limit(replicas);
        let mut results: Vec<Option<Bytes>> = vec![None; keys.len()];
        let mut grouped: HashMap<TargetId, (EndpointAddr, Vec<BatchGetItem>)> = HashMap::new();
        let mut fallback_indices: Vec<(usize, TargetId)> = Vec::new();

        for (idx, &key) in keys.iter().enumerate() {
            let candidates = self.select_healthy_targets(&key, candidate_limit);
            let has_fallback = candidates.len() > 1;
            if let Some((tid, ep)) = candidates.into_iter().next() {
                grouped
                    .entry(tid)
                    .or_insert_with(|| (ep, Vec::new()))
                    .1
                    .push((idx, key, has_fallback));
            }
        }

        for (tid, (ep, batch_items)) in grouped {
            if max_item_len <= TINY_KV_MAX_BYTES {
                let max_per_rpc = (MAX_BATCH_INLINE_BYTES_PER_RPC / max_item_len.max(1))
                    .clamp(1, MAX_BATCH_ITEMS_PER_RPC);
                let mut target_failed = false;
                for chunk in batch_items.chunks(max_per_rpc) {
                    if target_failed {
                        fallback_indices.extend(
                            chunk
                                .iter()
                                .filter(|&&(_, _, has_fallback)| has_fallback)
                                .map(|&(idx, _, _)| (idx, tid)),
                        );
                        continue;
                    }
                    let req = ChunkKvBatchGetReq {
                        items: chunk
                            .iter()
                            .map(|&(_, key, _)| ChunkKvBatchGetItemReq {
                                key,
                                rma_window: None,
                            })
                            .collect(),
                        max_item_len: Some(max_item_len as u32),
                    };
                    match self
                        .call_target_rpc::<_, ChunkKvBatchGetResp>(
                            &ep,
                            RpcOpCode::ChunkKvBatchGet,
                            &req,
                        )
                        .await
                    {
                        Ok(resp) if resp.items.len() == chunk.len() => {
                            for (pos, (&(idx, key, has_fallback), item_resp)) in
                                chunk.iter().zip(resp.items).enumerate()
                            {
                                if item_resp.hit {
                                    if let Some(inline) = item_resp.inline_data {
                                        if inline.len() != item_resp.byte_len as usize {
                                            self.trip_target(tid);
                                            target_failed = true;
                                            fallback_indices.extend(
                                                chunk[pos..]
                                                    .iter()
                                                    .filter(|&&(_, _, rem_fallback)| rem_fallback)
                                                    .map(|&(rem_idx, _, _)| (rem_idx, tid)),
                                            );
                                            break;
                                        } else if inline.len() <= max_item_len {
                                            results[idx] = Some(Bytes::from(inline));
                                        }
                                    } else if (item_resp.byte_len as usize) <= max_item_len {
                                        // Valid hit skipped only due to server batch byte budget -> fetch directly,
                                        // skipping cleanly if concurrently overwritten with an oversized value (`R2 P2-1`).
                                        results[idx] = self
                                            .get_chunk_skip_oversized(key, max_item_len, replicas)
                                            .await?;
                                    }
                                    // Oversized stored value (`byte_len > max_item_len`): skip cleanly
                                    // without tripping circuit breaker or overflowing USRBIO slabs.
                                } else if has_fallback {
                                    fallback_indices.push((idx, tid));
                                }
                            }
                        }
                        Err(e @ ZulufsError::InvalidArgument(_)) => return Err(e),
                        Err(ZulufsError::Busy(_) | ZulufsError::BufferPoolExhausted { .. }) => {
                            fallback_indices.extend(
                                chunk
                                    .iter()
                                    .filter(|&&(_, _, has_fallback)| has_fallback)
                                    .map(|&(idx, _, _)| (idx, tid)),
                            );
                        }
                        _ => {
                            self.trip_target(tid);
                            target_failed = true;
                            fallback_indices.extend(
                                chunk
                                    .iter()
                                    .filter(|&&(_, _, has_fallback)| has_fallback)
                                    .map(|&(idx, _, _)| (idx, tid)),
                            );
                        }
                    }
                }
            } else {
                // Large items (`> 64 KiB`) use per-item RMA windows via `get_chunk_skip_oversized` (`R2 P2-1`).
                for (idx, key, _) in batch_items {
                    results[idx] = self
                        .get_chunk_skip_oversized(key, max_item_len, replicas)
                        .await?;
                }
            }
        }

        for (idx, tried_tid) in fallback_indices {
            if results[idx].is_none() {
                results[idx] = self
                    .get_chunk_with_policy_skipping(
                        keys[idx],
                        max_item_len,
                        replicas,
                        true,
                        Some(tried_tid),
                    )
                    .await?;
            }
        }

        Ok(results)
    }

    /// Deletes `key` across up to `K = replicas.clamp(1, 3)` healthy HRW targets plus spillover
    /// candidates so non-tripping spillover writes are also removed.
    pub async fn delete_chunk(&self, key: ChunkKvKey, replicas: u8) -> Result<bool> {
        let candidates = self.select_healthy_targets(&key, hrw_candidate_limit(replicas));
        let mut any_existed = false;
        for (tid, ep) in candidates {
            let req = ChunkKvDeleteReq { key };
            match self
                .call_target_rpc::<_, ChunkKvDeleteResp>(&ep, RpcOpCode::ChunkKvDelete, &req)
                .await
            {
                Ok(resp) => any_existed |= resp.existed,
                Err(ZulufsError::Busy(_) | ZulufsError::BufferPoolExhausted { .. }) => {}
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
        ttl_ms: Option<u64>,
    ) -> std::result::Result<ChunkKvPutResp, TargetOpErr> {
        if data.len() > CHUNK_SIZE_BYTES {
            return Err(TargetOpErr::Remote(ZulufsError::InvalidArgument(format!(
                "ChunkKv put payload {} B exceeds CHUNK_SIZE_BYTES ({CHUNK_SIZE_BYTES})",
                data.len()
            ))));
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
                stream_id: None,
                expected_xxh3_64: None,
                ttl_ms,
            };
            return self
                .call_target_rpc(ep, RpcOpCode::ChunkKvPut, &req)
                .await
                .map_err(TargetOpErr::Remote);
        }
        if data.len() <= SUBBLOCK_SIZE_BYTES {
            return self
                .put_rma_window(ep, key, data, 0, None, None, None, None, ttl_ms)
                .await;
        }
        // `Slot2M64M` (`> 2 MiB ..= 64 MiB`): stream in `<= 2 MiB` RMA windows tagged with a
        // unique `stream_id` and whole-payload `expected_xxh3_64` on commit so concurrent
        // writers on one client can never splice torn tensors (`R1 P0-9`, `R2 P0-1`).
        let stream_id = next_kv_stream_id();
        let whole_digest = ephemeral_block_xxh3_64(data);
        let total = data.len();
        let mut off = 0usize;
        let mut last_resp = None;
        let mut window0_deadline: Option<Instant> = None;
        let mut window0_backoff = WINDOW0_BUSY_INITIAL_BACKOFF;
        while off < total {
            let step = (total - off).min(SUBBLOCK_SIZE_BYTES);
            let is_final = off + step == total;
            let res = self
                .put_rma_window(
                    ep,
                    key,
                    &data[off..off + step],
                    off as u32,
                    Some(total as u32),
                    Some(is_final),
                    Some(stream_id),
                    is_final.then_some(whole_digest),
                    ttl_ms,
                )
                .await;
            let resp = match res {
                Ok(resp) => resp,
                Err(TargetOpErr::Remote(ZulufsError::Busy(msg))) if off == 0 => {
                    let deadline = *window0_deadline
                        .get_or_insert_with(|| Instant::now() + self.config.window0_busy_max_wait);
                    let now = Instant::now();
                    if now >= deadline {
                        return Err(TargetOpErr::Remote(ZulufsError::Busy(msg)));
                    }
                    let sleep_dur = window0_backoff.min(deadline.saturating_duration_since(now));
                    tokio::time::sleep(sleep_dur).await;
                    window0_backoff = window0_backoff
                        .saturating_mul(2)
                        .min(WINDOW0_BUSY_MAX_BACKOFF);
                    continue;
                }
                Err(err) => return Err(err),
            };
            last_resp = Some(resp);
            off += step;
        }
        last_resp.ok_or_else(|| {
            TargetOpErr::Remote(ZulufsError::InvalidArgument("empty ChunkKv payload".into()))
        })
    }

    async fn alloc_rma_buf_with_backoff(
        &self,
        channel: HopChannel,
        class: BufClass,
        max_wait: Duration,
    ) -> Result<FixedBufMut> {
        let mut deadline: Option<Instant> = None;
        let mut backoff = WINDOW0_BUSY_INITIAL_BACKOFF;
        loop {
            match self.pool.alloc(channel, class) {
                Ok(buf) => return Ok(buf),
                Err(err @ ZulufsError::BufferPoolExhausted { .. }) => {
                    let dl = *deadline.get_or_insert_with(|| Instant::now() + max_wait);
                    let now = Instant::now();
                    if now >= dl {
                        return Err(err);
                    }
                    let sleep_dur = backoff.min(dl.saturating_duration_since(now));
                    tokio::time::sleep(sleep_dur).await;
                    backoff = backoff.saturating_mul(2).min(WINDOW0_BUSY_MAX_BACKOFF);
                }
                Err(err) => return Err(err),
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn put_rma_window(
        &self,
        ep: &EndpointAddr,
        key: ChunkKvKey,
        slice: &[u8],
        stream_offset: u32,
        total_byte_len: Option<u32>,
        commit_final: Option<bool>,
        stream_id: Option<u64>,
        expected_xxh3_64: Option<u64>,
        ttl_ms: Option<u64>,
    ) -> std::result::Result<ChunkKvPutResp, TargetOpErr> {
        crate::file_io::record_active_peer(ep);
        let class = BufClass::for_len(slice.len()).map_err(TargetOpErr::LocalPool)?;
        let mut wbuf = self
            .alloc_rma_buf_with_backoff(
                HopChannel::ClientHop1,
                class,
                self.config.window0_busy_max_wait,
            )
            .await
            .map_err(TargetOpErr::LocalPool)?;
        wbuf[..slice.len()].copy_from_slice(slice);
        let frozen = wbuf
            .freeze_len(slice.len())
            .map_err(TargetOpErr::LocalPool)?;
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
                        stream_id,
                        expected_xxh3_64,
                        ttl_ms,
                    };
                    zulufs_common::encode_compact_bytes(&req)
                },
            )
            .await
            .map_err(TargetOpErr::Remote)?;
        zulufs_common::decode_compact(&resp_bytes).map_err(TargetOpErr::Remote)
    }

    async fn get_from_target(
        &self,
        ep: &EndpointAddr,
        key: ChunkKvKey,
        max_len: usize,
    ) -> std::result::Result<Option<Bytes>, TargetOpErr> {
        self.get_from_target_with_policy(ep, key, max_len, false)
            .await
    }

    async fn get_from_target_with_policy(
        &self,
        ep: &EndpointAddr,
        key: ChunkKvKey,
        max_len: usize,
        skip_oversized: bool,
    ) -> std::result::Result<Option<Bytes>, TargetOpErr> {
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
                .await
                .map_err(TargetOpErr::Remote)?;
            if !resp.hit {
                return Ok(None);
            }
            if resp.byte_len as usize > max_len {
                if skip_oversized {
                    return Ok(None);
                }
                return Err(TargetOpErr::Remote(ZulufsError::InvalidArgument(format!(
                    "ChunkKvGet payload {} B exceeds destination buffer {} B",
                    resp.byte_len, max_len
                ))));
            }
            let Some(inline) = resp.inline_data else {
                return Ok(None);
            };
            if inline.len() != resp.byte_len as usize {
                return Err(TargetOpErr::Remote(ZulufsError::Codec(format!(
                    "ChunkKvGetResp inline len {} != byte_len {}",
                    inline.len(),
                    resp.byte_len
                ))));
            }
            if let Some(expected_digest) = resp.xxh3_64_digest
                && verify_ephemeral_block_xxh3_64(&inline, expected_digest).is_err()
            {
                return Ok(None);
            }
            return Ok(Some(Bytes::from(inline)));
        }

        let first_cap = max_len.min(SUBBLOCK_SIZE_BYTES);
        let Some((total, first_digest, first_bytes)) =
            self.get_rma_window(ep, key, 0, first_cap).await?
        else {
            return Ok(None);
        };
        if total > max_len {
            if skip_oversized {
                return Ok(None);
            }
            return Err(TargetOpErr::Remote(ZulufsError::InvalidArgument(format!(
                "ChunkKvGet payload {total} B exceeds destination buffer {max_len} B"
            ))));
        }
        if total <= first_cap {
            if let Some(expected_digest) = first_digest
                && verify_ephemeral_block_xxh3_64(&first_bytes, expected_digest).is_err()
            {
                return Ok(None);
            }
            return Ok(Some(first_bytes));
        }
        // Multi-window RMA (`> 2 MiB ..= 64 MiB`): require whole-block `xxh3_64` consistency
        // across all windows so concurrent overwrites can NEVER produce torn tensors (`ADR-0005`).
        let Some(expected_digest) = first_digest else {
            return Ok(None);
        };
        let mut out = Vec::with_capacity(total);
        out.extend_from_slice(&first_bytes);
        let mut off = first_bytes.len();
        while off < total {
            let step = (total - off).min(SUBBLOCK_SIZE_BYTES);
            let Some((cur_total, cur_digest, chunk)) =
                self.get_rma_window(ep, key, off as u32, step).await?
            else {
                return Ok(None);
            };
            if cur_total != total || chunk.len() != step || cur_digest != Some(expected_digest) {
                return Ok(None);
            }
            out.extend_from_slice(&chunk);
            off += step;
        }
        if verify_ephemeral_block_xxh3_64(&out, expected_digest).is_err() {
            return Ok(None);
        }
        Ok(Some(Bytes::from(out)))
    }

    async fn get_rma_window(
        &self,
        ep: &EndpointAddr,
        key: ChunkKvKey,
        offset: u32,
        win_len: usize,
    ) -> std::result::Result<Option<(usize, Option<u64>, Bytes)>, TargetOpErr> {
        crate::file_io::record_active_peer(ep);
        let class = BufClass::for_len(win_len).map_err(TargetOpErr::LocalPool)?;
        let rbuf = self
            .alloc_rma_buf_with_backoff(
                HopChannel::ReadStaging,
                class,
                self.config
                    .window0_busy_max_wait
                    .min(Duration::from_millis(50)),
            )
            .await
            .map_err(TargetOpErr::LocalPool)?;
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
            .await
            .map_err(TargetOpErr::Remote)?;
        let resp: ChunkKvGetResp =
            zulufs_common::decode_compact(&resp_bytes).map_err(TargetOpErr::Remote)?;
        if !resp.hit {
            return Ok(None);
        }
        let total = resp.byte_len as usize;
        let expected_got = total.saturating_sub(offset as usize).min(win_len);
        let bytes = match owner {
            RmaBufferOwner::WriteOnly(b) => {
                if expected_got > b.len() {
                    return Err(TargetOpErr::Remote(ZulufsError::Codec(format!(
                        "ChunkKvGetResp window len {expected_got} exceeds buffer {}",
                        b.len()
                    ))));
                }
                Bytes::copy_from_slice(&b[..expected_got])
            }
            _ => unreachable!("allocated WriteOnly"),
        };
        Ok(Some((total, resp.xxh3_64_digest, bytes)))
    }

    async fn put_dma_to_target(
        &self,
        ep: &EndpointAddr,
        key: ChunkKvKey,
        data: ExternalRmaSlice,
        ttl_ms: Option<u64>,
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
                stream_id: None,
                expected_xxh3_64: None,
                ttl_ms,
            };
            return self.call_target_rpc(ep, RpcOpCode::ChunkKvPut, &req).await;
        }
        if data.len() <= SUBBLOCK_SIZE_BYTES {
            return self
                .put_dma_rma_window(ep, key, data, 0, None, None, None, None, ttl_ms)
                .await;
        }
        let stream_id = next_kv_stream_id();
        let whole_digest = ephemeral_xxh3_64_volatile(&data, data.len())?;
        let total = data.len();
        let mut off = 0usize;
        let mut last_resp = None;
        let mut window0_deadline: Option<Instant> = None;
        let mut window0_backoff = WINDOW0_BUSY_INITIAL_BACKOFF;
        while off < total {
            let step = (total - off).min(SUBBLOCK_SIZE_BYTES);
            let is_final = off + step == total;
            let sub = data.subslice(off, step)?;
            let res = self
                .put_dma_rma_window(
                    ep,
                    key,
                    sub,
                    off as u32,
                    Some(total as u32),
                    Some(is_final),
                    Some(stream_id),
                    is_final.then_some(whole_digest),
                    ttl_ms,
                )
                .await;
            let resp = match res {
                Ok(resp) => resp,
                Err(ZulufsError::Busy(msg)) if off == 0 => {
                    if data.has_unfenced_peers() {
                        return Err(ZulufsError::Busy(msg));
                    }
                    let deadline = *window0_deadline
                        .get_or_insert_with(|| Instant::now() + self.config.window0_busy_max_wait);
                    let now = Instant::now();
                    if now >= deadline {
                        return Err(ZulufsError::Busy(msg));
                    }
                    let sleep_dur = window0_backoff.min(deadline.saturating_duration_since(now));
                    tokio::time::sleep(sleep_dur).await;
                    window0_backoff = window0_backoff
                        .saturating_mul(2)
                        .min(WINDOW0_BUSY_MAX_BACKOFF);
                    continue;
                }
                Err(err) => return Err(err),
            };
            last_resp = Some(resp);
            off += step;
        }
        last_resp.ok_or_else(|| ZulufsError::InvalidArgument("empty ChunkKv payload".into()))
    }

    #[allow(clippy::too_many_arguments)]
    async fn put_dma_rma_window(
        &self,
        ep: &EndpointAddr,
        key: ChunkKvKey,
        slice: ExternalRmaSlice,
        stream_offset: u32,
        total_byte_len: Option<u32>,
        commit_final: Option<bool>,
        stream_id: Option<u64>,
        expected_xxh3_64: Option<u64>,
        ttl_ms: Option<u64>,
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
                        stream_id,
                        expected_xxh3_64,
                        ttl_ms,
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
            if let Some(expected_digest) = resp.xxh3_64_digest
                && verify_ephemeral_block_xxh3_64(bytes, expected_digest).is_err()
            {
                return Ok(None);
            }
            if !bytes.is_empty() {
                dst.write_volatile_from(0, bytes)?;
            }
            return Ok(Some(bytes.len()));
        }

        let first_cap = max_len.min(SUBBLOCK_SIZE_BYTES);
        let first_sub = dst.subslice(0, first_cap)?;
        let Some((total, first_digest, first_got)) =
            self.get_dma_rma_window(ep, key, 0, first_sub).await?
        else {
            return Ok(None);
        };
        if total > max_len {
            return Err(ZulufsError::InvalidArgument(format!(
                "ChunkKvGet payload {total} B exceeds destination buffer {max_len} B"
            )));
        }
        if total <= first_cap {
            if let Some(expected_digest) = first_digest
                && ephemeral_xxh3_64_volatile(&dst, first_got)? != expected_digest
            {
                return Ok(None);
            }
            return Ok(Some(first_got));
        }
        let Some(expected_digest) = first_digest else {
            return Ok(None);
        };
        let mut off = first_got;
        while off < total {
            let step = (total - off).min(SUBBLOCK_SIZE_BYTES);
            let sub = dst.subslice(off, step)?;
            let Some((cur_total, cur_digest, got)) =
                self.get_dma_rma_window(ep, key, off as u32, sub).await?
            else {
                return Ok(None);
            };
            if cur_total != total || got != step || cur_digest != Some(expected_digest) {
                return Ok(None);
            }
            off += got;
        }
        if ephemeral_xxh3_64_volatile(&dst, total)? != expected_digest {
            return Ok(None);
        }
        Ok(Some(total))
    }

    async fn get_dma_rma_window(
        &self,
        ep: &EndpointAddr,
        key: ChunkKvKey,
        offset: u32,
        dst: ExternalRmaSlice,
    ) -> Result<Option<(usize, Option<u64>, usize)>> {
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
        Ok(Some((total, resp.xxh3_64_digest, expected_got)))
    }

    async fn call_target_rpc<Req: serde::Serialize, Resp: serde::de::DeserializeOwned>(
        &self,
        ep: &EndpointAddr,
        op: RpcOpCode,
        req: &Req,
    ) -> Result<Resp> {
        crate::file_io::record_active_peer(ep);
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

/// Computes `xxh3_64` over `[0 .. len)` of an [`ExternalRmaSlice`] in streaming `4 KiB` stack
/// chunks using volatile loads (zero heap allocations, safe for shared `/dev/shm` slabs).
fn ephemeral_xxh3_64_volatile(slice: &ExternalRmaSlice, len: usize) -> Result<u64> {
    let mut hasher = xxhash_rust::xxh3::Xxh3::new();
    let mut scratch = [0u8; 4096];
    let mut off = 0usize;
    while off < len {
        let step = (len - off).min(scratch.len());
        slice.read_volatile_into(off, &mut scratch[..step])?;
        hasher.update(&scratch[..step]);
        off += step;
    }
    Ok(hasher.digest())
}
