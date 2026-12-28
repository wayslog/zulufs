//! `50 µs` micro-batched `Version Arbiter` for CRAQ `Read-Any` dirty sub-block queries (`ADR-0003`).
//!
//! Batches concurrent `CraqQueryCommittedVersion` queries destined for the same
//! `(tail_endpoint, chain_id, chain_epoch)` over a `50 µs` coalescing window (up to `64` chunks
//! per batch), cutting RPC overhead while preserving linearizability.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex as SyncMutex;
use tokio::sync::oneshot;
use zulufs_common::{
    ChainEpoch, ChainId, ChunkId, ChunkVersion, CraqCommittedVersionItem,
    CraqQueryCommittedVersionReq, CraqQueryCommittedVersionResp, Result, RpcOpCode,
    WireFrameHeader, ZulufsError,
};
use zulufs_transport::{DualModeTransport, EndpointAddr};

const BATCH_COALESCE_WINDOW: Duration = Duration::from_micros(50);
const MAX_BATCH_CHUNKS: usize = 64;

type BatchKey = (String, ChainId, ChainEpoch);

struct PendingQuery {
    chunk_id: ChunkId,
    tx: oneshot::Sender<Result<CraqCommittedVersionItem>>,
}

struct ActiveBatch {
    batch_id: u64,
    queries: Vec<PendingQuery>,
}

/// Micro-batching `VersionArbiter` client querying `Tail` for authoritative committed versions.
#[derive(Default)]
pub struct VersionArbiterBatcher {
    batches: Arc<SyncMutex<HashMap<BatchKey, ActiveBatch>>>,
    next_batch_id: AtomicU64,
}

impl VersionArbiterBatcher {
    pub fn new() -> Self {
        Self::default()
    }

    /// Queries `tail_ep` for `(chain_id, chain_epoch, chunk_id)`'s authoritative committed version,
    /// automatically micro-batching concurrent callers within a `50 µs` window (up to `64` items).
    pub async fn query_committed_version(
        &self,
        transport: Arc<DualModeTransport>,
        tail_ep: EndpointAddr,
        chain_id: ChainId,
        chain_epoch: ChainEpoch,
        chunk_id: ChunkId,
    ) -> Result<CraqCommittedVersionItem> {
        let (tx, rx) = oneshot::channel();
        let key: BatchKey = (tail_ep.as_str().to_owned(), chain_id, chain_epoch);

        let flush_now: Option<Vec<PendingQuery>> = {
            let mut map = self.batches.lock();
            if let Some(batch) = map.get_mut(&key) {
                batch.queries.push(PendingQuery { chunk_id, tx });
                if batch.queries.len() >= MAX_BATCH_CHUNKS {
                    map.remove(&key).map(|b| b.queries)
                } else {
                    None
                }
            } else {
                let batch_id = self.next_batch_id.fetch_add(1, Ordering::Relaxed);
                map.insert(
                    key.clone(),
                    ActiveBatch {
                        batch_id,
                        queries: vec![PendingQuery { chunk_id, tx }],
                    },
                );
                // Spawn the 50 µs flush timer for this newly opened micro-batch (`P2-1` tagged by `batch_id`).
                let batches_bg = Arc::clone(&self.batches);
                let transport_bg = Arc::clone(&transport);
                let tail_bg = tail_ep.clone();
                let key_bg = key.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(BATCH_COALESCE_WINDOW).await;
                    let taken = {
                        let mut g = batches_bg.lock();
                        if g.get(&key_bg).is_some_and(|b| b.batch_id == batch_id) {
                            g.remove(&key_bg).map(|b| b.queries)
                        } else {
                            None
                        }
                    };
                    if let Some(queries) = taken
                        && !queries.is_empty()
                    {
                        flush_batch(transport_bg, tail_bg, chain_id, chain_epoch, queries).await;
                    }
                });
                None
            }
        };

        if let Some(queries) = flush_now {
            tokio::spawn(async move {
                flush_batch(transport, tail_ep, chain_id, chain_epoch, queries).await;
            });
        }

        rx.await.map_err(|_| {
            ZulufsError::TransportClosed("VersionArbiterBatcher response channel closed".into())
        })?
    }
}

async fn flush_batch(
    transport: Arc<DualModeTransport>,
    tail_ep: EndpointAddr,
    chain_id: ChainId,
    chain_epoch: ChainEpoch,
    queries: Vec<PendingQuery>,
) {
    let mut unique_ids = Vec::with_capacity(queries.len());
    for q in &queries {
        if !unique_ids.contains(&q.chunk_id) {
            unique_ids.push(q.chunk_id);
        }
    }
    let req = CraqQueryCommittedVersionReq {
        chain_id,
        chain_epoch,
        chunk_ids: unique_ids,
    };
    let payload = match zulufs_common::encode_compact(&req) {
        Ok(b) => Bytes::from(b),
        Err(e) => {
            let msg = e.to_string();
            for q in queries {
                let _ = q.tx.send(Err(ZulufsError::Codec(msg.clone())));
            }
            return;
        }
    };
    let hdr = WireFrameHeader::new(
        RpcOpCode::CraqQueryCommittedVersion as u16,
        0,
        0,
        chain_epoch,
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(chain_id, chain_epoch, false);

    match transport.call_rpc(&tail_ep, hdr, payload).await {
        Ok(raw) => match zulufs_common::decode_compact::<CraqQueryCommittedVersionResp>(&raw) {
            Ok(resp) => {
                let by_id: HashMap<ChunkId, CraqCommittedVersionItem> =
                    resp.items.into_iter().map(|it| (it.chunk_id, it)).collect();
                for q in queries {
                    let item =
                        by_id
                            .get(&q.chunk_id)
                            .cloned()
                            .unwrap_or(CraqCommittedVersionItem {
                                chunk_id: q.chunk_id,
                                committed_version: ChunkVersion::ZERO,
                                logical_byte_len: 0,
                                truncate_seq: 0,
                                exists: false,
                                is_tombstone: false,
                                redirect_target: None,
                            });
                    let _ = q.tx.send(Ok(item));
                }
            }
            Err(e) => {
                let msg = e.to_string();
                for q in queries {
                    let _ = q.tx.send(Err(ZulufsError::Codec(msg.clone())));
                }
            }
        },
        Err(err) => {
            let wire = zulufs_common::WireRpcError::from(&err);
            for q in queries {
                let _ = q.tx.send(Err(ZulufsError::from(wire.clone())));
            }
        }
    }
}
