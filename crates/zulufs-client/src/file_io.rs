//! Data-plane file I/O helpers (`pwrite`, `pread`, `ExclusiveBuffered` `<= 64 KiB` coalescing,
//! bounded `<= 2 MiB` sliding-window RMA with client-originated `4 KiB` `CRC32C` vectors,
//! `pending_zero_offset` drain & read zero-masking, `StaleTruncateSeq` refresh-and-retry,
//! and ordered partial-chunk `NoSpaceSoftWatermark` freeze -> hydrate -> override -> tombstone).

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use zulufs_common::{
    CRC_BLOCK_SIZE_BYTES, ChainId, ChunkId, ChunkVersion, CraqHydrateRedirectReq,
    CraqHydrateRedirectResp, DrainPendingZeroReq, GetattrReq, GetattrResp, InodeAttr, InodeId,
    InodeTruncateFence, RecordChunkStripeOverrideReq, ReserveChunksReq, ReserveChunksResp, Result,
    RpcOpCode, SUBBLOCK_SIZE_BYTES, StorageDeleteChunkReq, StorageTombstoneRedirectedReq,
    StorageWriteChunkReq, StorageWriteChunkResp, TINY_KV_MAX_BYTES, TargetState,
    WIRE_FLAG_MUTATING, WireFrameHeader, WireWriteChecksums, WriteBufferMode, ZulufsError,
    crc32c_block_4k, crc32c_exact,
};
use zulufs_io::{AlignedBufferPool, BufClass, HopChannel};
use zulufs_transport::{EndpointAddr, RmaBufferOwner};

use crate::router_cache::RouterCache;
use crate::session_agent::SessionAgent;

static NEXT_STREAM_ID: AtomicU64 = AtomicU64::new(1);

/// Request-scoped hook recording every storage [`EndpointAddr`] BEFORE dispatching/spawning any
/// storage RPC so USRBIO timeout/crash quarantine drains every attributed peer (`P1-2`, `P2-2`).
pub type PeerRecorder = Arc<dyn Fn(&EndpointAddr) + Send + Sync>;

tokio::task_local! {
    static ACTIVE_PEER_RECORDER: PeerRecorder;
}

/// Runs `fut` with `recorder` installed as the task-local pre-dispatch storage peer recorder.
pub async fn with_peer_recorder<F: Future>(recorder: PeerRecorder, fut: F) -> F::Output {
    ACTIVE_PEER_RECORDER.scope(recorder, fut).await
}

/// Records `ep` into the active task-local [`PeerRecorder`] if one is installed.
pub(crate) fn record_active_peer(ep: &EndpointAddr) {
    let _ = ACTIVE_PEER_RECORDER.try_with(|rec| rec(ep));
}

/// Computes end-to-end client-originated `CRC32C` vectors (`ADR-0002`) matching `WriteChecksums`.
pub(crate) fn compute_wire_write_checksums(offset: u32, data: &[u8]) -> WireWriteChecksums {
    if data.is_empty() {
        return WireWriteChecksums::default();
    }
    let off = offset as usize;
    let end = off + data.len();
    let first_block = off / CRC_BLOCK_SIZE_BYTES;
    let last_block = (end - 1) / CRC_BLOCK_SIZE_BYTES;

    if first_block == last_block {
        if off.is_multiple_of(CRC_BLOCK_SIZE_BYTES) && data.len() == CRC_BLOCK_SIZE_BYTES {
            return WireWriteChecksums {
                head_edge_crc32c: None,
                interior_block_crc32c: vec![crc32c_block_4k(data)],
                tail_edge_crc32c: None,
            };
        }
        if !off.is_multiple_of(CRC_BLOCK_SIZE_BYTES) {
            return WireWriteChecksums {
                head_edge_crc32c: Some(crc32c_exact(data)),
                interior_block_crc32c: Vec::new(),
                tail_edge_crc32c: None,
            };
        }
        return WireWriteChecksums {
            head_edge_crc32c: None,
            interior_block_crc32c: Vec::new(),
            tail_edge_crc32c: Some(crc32c_exact(data)),
        };
    }

    let head_len = if !off.is_multiple_of(CRC_BLOCK_SIZE_BYTES) {
        CRC_BLOCK_SIZE_BYTES - (off % CRC_BLOCK_SIZE_BYTES)
    } else {
        0
    };
    let head_edge_crc32c = (head_len > 0).then(|| crc32c_exact(&data[..head_len]));
    let rem = &data[head_len..];
    let full_blocks = rem.len() / CRC_BLOCK_SIZE_BYTES;
    let mut interior_block_crc32c = Vec::with_capacity(full_blocks);
    for i in 0..full_blocks {
        let blk = &rem[i * CRC_BLOCK_SIZE_BYTES..(i + 1) * CRC_BLOCK_SIZE_BYTES];
        interior_block_crc32c.push(crc32c_block_4k(blk));
    }
    let tail_rem = &rem[full_blocks * CRC_BLOCK_SIZE_BYTES..];
    let tail_edge_crc32c = (!tail_rem.is_empty()).then(|| crc32c_exact(tail_rem));

    WireWriteChecksums {
        head_edge_crc32c,
        interior_block_crc32c,
        tail_edge_crc32c,
    }
}

/// Flushes any locally buffered `<= 64 KiB` small-file write for `inode_id` to `StorageRpcServer`,
/// serializing against concurrent `pwrite` via the per-inode `io_lock`.
pub(crate) async fn flush_local_small_buffer(
    router: &Arc<RouterCache>,
    session: &Arc<SessionAgent>,
    pool: &Arc<AlignedBufferPool>,
    inode_id: InodeId,
    downgrade_to_direct: bool,
) -> Result<(u64, u32)> {
    let io_lock = session.inode_io_lock(inode_id);
    let _guard = io_lock.lock().await;
    flush_local_small_buffer_locked(router, session, pool, inode_id, downgrade_to_direct).await
}

/// Same as [`flush_local_small_buffer`], assuming the caller already holds `session.inode_io_lock(inode_id)`.
pub(crate) async fn flush_local_small_buffer_locked(
    router: &Arc<RouterCache>,
    session: &Arc<SessionAgent>,
    pool: &Arc<AlignedBufferPool>,
    inode_id: InodeId,
    downgrade_to_direct: bool,
) -> Result<(u64, u32)> {
    let snapshot = session.with_inode_state_mut(inode_id, |st| {
        if downgrade_to_direct {
            st.write_mode = WriteBufferMode::DirectUnbuffered;
        }
        (
            st.buffered_small.clone(),
            st.attr.clone(),
            st.truncate_fence.clone(),
        )
    });
    let Some((buf_opt, mut attr, mut fence)) = snapshot else {
        if downgrade_to_direct {
            session.mark_pending_revocation(inode_id);
        }
        let ga: GetattrResp = router
            .call_meta_shard(
                inode_id.home_shard(),
                RpcOpCode::NsGetattr,
                false,
                &GetattrReq { inode_id },
            )
            .await?;
        return Ok((ga.attr.size, ga.attr.truncate_seq));
    };

    if let Some(buf) = buf_opt
        && !buf.is_empty()
    {
        // Enforce `2.5 s` local write-lease self-lock before flushing buffered RAM to storage
        // (`ADR-0006` `R4 P0-1`), and preserve `st.buffered_small` until storage write commits!
        if !session.is_locally_writable_for(inode_id.home_shard()) {
            return Err(ZulufsError::ClientLeaseExpired {
                session_id: session.session_id(),
            });
        }
        if fence.pending_zero_offset.is_some() {
            let _: () = router
                .call_meta_shard(
                    inode_id.home_shard(),
                    RpcOpCode::NsDrainPendingZero,
                    true,
                    &DrainPendingZeroReq { inode_id },
                )
                .await?;
            fence.pending_zero_offset = None;
            attr.pending_zero_offset = None;
            session.with_inode_state_mut(inode_id, |st| {
                st.truncate_fence.pending_zero_offset = None;
                st.attr.pending_zero_offset = None;
            });
        }
        if !attr.alloc_map.is_allocated(0) {
            let res: ReserveChunksResp = router
                .call_meta_shard(
                    inode_id.home_shard(),
                    RpcOpCode::NsReserveChunks,
                    true,
                    &ReserveChunksReq {
                        inode_id,
                        target_chunk_idx: 0,
                        sparse: false,
                    },
                )
                .await?;
            attr.alloc_map = res.alloc_map;
        }
        write_chunk_with_enospc_fallback(router, pool, &mut attr, &mut fence, 0, 0, &buf).await?;
        session.with_inode_state_mut(inode_id, |st| {
            st.buffered_small = None;
            if attr.truncate_seq != st.attr.truncate_seq {
                st.persisted_size = attr.size;
                st.attr.size = attr.size;
            }
            st.attr.alloc_map = attr.alloc_map.clone();
            st.attr.has_stripe_overrides = attr.has_stripe_overrides;
            st.attr.truncate_seq = attr.truncate_seq;
            st.attr.pending_zero_offset = attr.pending_zero_offset;
            st.truncate_fence = fence.clone();
            st.persisted_size = st.persisted_size.max(buf.len() as u64);
            st.attr.size = st.attr.size.max(st.persisted_size);
            st.dirty_size_reported = false;
        });
    }

    let (sz, tseq) = session
        .get_inode_state(inode_id)
        .map_or((attr.size, attr.truncate_seq), |s| {
            (s.persisted_size.max(s.attr.size), s.attr.truncate_seq)
        });
    Ok((sz, tseq))
}

/// Writes `data` into `(attr, chunk_idx)` at chunk-relative `offset`, handling `StaleChainEpoch`,
/// `ChunkRedirectedRefreshMeta`, `StaleTruncateSeq` (refreshing `getattr` + draining
/// `pending_zero_offset`), sliding `<= 2 MiB` RMA windows, and ordered `NoSpaceSoftWatermark`
/// freeze (`CHUNK_STATE_WRITE_FROZEN`) -> hydrate -> override -> tombstone (`ADR-0011`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_chunk_with_enospc_fallback(
    router: &Arc<RouterCache>,
    pool: &Arc<AlignedBufferPool>,
    attr: &mut InodeAttr,
    fence: &mut InodeTruncateFence,
    chunk_idx: u32,
    offset: u32,
    data: &[u8],
) -> Result<StorageWriteChunkResp> {
    write_chunk_with_enospc_fallback_inner(router, pool, attr, fence, chunk_idx, offset, data, true)
        .await
}

/// Variant allowing `CheckpointWriter`'s shared `RwLock::read()` fast path to disable inline
/// cross-chain redirects (`allow_redirect = false`) so it upgrades to `RwLock::write()` and
/// drains sibling sub-block writes on `chunk_idx` BEFORE freezing/hydrating (`A-P0-2`)!
#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_chunk_with_enospc_fallback_inner(
    router: &Arc<RouterCache>,
    pool: &Arc<AlignedBufferPool>,
    attr: &mut InodeAttr,
    fence: &mut InodeTruncateFence,
    chunk_idx: u32,
    offset: u32,
    data: &[u8],
    allow_redirect: bool,
) -> Result<StorageWriteChunkResp> {
    let chunk_id = ChunkId::new(attr.inode_id, chunk_idx);
    let mut force_refresh = false;
    let mut excluded_chains: Vec<ChainId> = Vec::new();
    let mut seen_uncommitted_targets: std::collections::HashSet<ChainId> =
        std::collections::HashSet::new();
    let mut last_err = ZulufsError::StaleChainEpoch {
        expected: zulufs_common::ChainEpoch(0),
        actual: zulufs_common::ChainEpoch(0),
    };

    for _attempt in 0..6 {
        let (chain_entry, head_ep, refreshed_fence) = router
            .resolve_chunk_target(attr, chunk_idx, force_refresh)
            .await?;
        if let Some(rf) = refreshed_fence {
            *fence = rf;
        }
        let min_valid_truncate_seq = fence.min_valid_truncate_seq(chunk_idx);
        let res = send_chunk_write(
            router,
            pool,
            chain_entry.chain_id,
            chain_entry.chain_epoch,
            &head_ep,
            chunk_id,
            offset,
            data,
            attr.truncate_seq,
            min_valid_truncate_seq,
        )
        .await;

        match res {
            Ok(resp) => return Ok(resp),
            Err(e @ ZulufsError::StaleChainEpoch { .. })
            | Err(e @ ZulufsError::TransportClosed(_))
            | Err(e @ ZulufsError::TargetLeaseExpired { .. }) => {
                last_err = e;
                force_refresh = true;
                continue;
            }
            Err(e @ ZulufsError::ChunkRedirectedRefreshMeta { new_chain_id, .. }) => {
                if !allow_redirect {
                    return Err(e);
                }
                // If `force_refresh` was ALREADY true and Meta still routes to `chain_entry.chain_id`
                // while storage reports `new_chain_id: None` (`CHUNK_STATE_WRITE_FROZEN` left behind
                // by a crashed/aborted prior redirect before CAS override), resume server-driven
                // destination-Head `CraqHydrateRedirect` recovery!
                if force_refresh && new_chain_id.is_none() {
                    match execute_server_driven_redirect(
                        router,
                        pool,
                        attr,
                        fence,
                        &chain_entry,
                        &head_ep,
                        chunk_id,
                        offset,
                        data,
                        min_valid_truncate_seq,
                        &mut excluded_chains,
                        &mut seen_uncommitted_targets,
                        false, // already frozen
                    )
                    .await
                    {
                        Ok(Some(resp)) => return Ok(resp),
                        Ok(None) => {
                            last_err = e;
                            force_refresh = true;
                            continue;
                        }
                        Err(err @ ZulufsError::StaleTruncateSeq { .. }) => {
                            last_err = err;
                            refresh_after_stale_truncate_seq(router, attr, fence, chunk_idx)
                                .await?;
                            force_refresh = true;
                            continue;
                        }
                        Err(err @ ZulufsError::StaleChainEpoch { .. })
                        | Err(err @ ZulufsError::ChunkRedirectedRefreshMeta { .. })
                        | Err(err @ ZulufsError::TargetLeaseExpired { .. })
                        | Err(err @ ZulufsError::TransportClosed(_)) => {
                            last_err = err;
                            force_refresh = true;
                            continue;
                        }
                        Err(err) => return Err(err),
                    }
                }
                last_err = e;
                force_refresh = true;
                continue;
            }
            Err(e @ ZulufsError::StaleTruncateSeq { .. }) => {
                // Another client truncated this file: refresh `getattr`, drain `pending_zero_offset`
                // if active, re-reserve `chunk_idx` if `alloc_map` was trimmed, and retry cleanly!
                last_err = e;
                refresh_after_stale_truncate_seq(router, attr, fence, chunk_idx).await?;
                continue;
            }
            Err(e @ ZulufsError::NoSpaceSoftWatermark { .. }) => {
                if !allow_redirect {
                    return Err(e);
                }
                // Unified server-driven destination-Head `CraqHydrateRedirect` (`P0-6`, `P1-5`, `A-P0-3`):
                // ALWAYS send `freeze_only = true` (even on `read_only_degraded` chains!) so if
                // `old_chain` heals mid-redirect, concurrent writers still see `WRITE_FROZEN` and
                // cannot lose acknowledged writes!
                match execute_server_driven_redirect(
                    router,
                    pool,
                    attr,
                    fence,
                    &chain_entry,
                    &head_ep,
                    chunk_id,
                    offset,
                    data,
                    min_valid_truncate_seq,
                    &mut excluded_chains,
                    &mut seen_uncommitted_targets,
                    true,
                )
                .await
                {
                    Ok(Some(resp)) => return Ok(resp),
                    Ok(None) => {
                        force_refresh = true;
                        continue;
                    }
                    Err(e @ ZulufsError::StaleTruncateSeq { .. }) => {
                        last_err = e;
                        refresh_after_stale_truncate_seq(router, attr, fence, chunk_idx).await?;
                        force_refresh = true;
                        continue;
                    }
                    Err(e @ ZulufsError::StaleChainEpoch { .. })
                    | Err(e @ ZulufsError::ChunkRedirectedRefreshMeta { .. })
                    | Err(e @ ZulufsError::TargetLeaseExpired { .. })
                    | Err(e @ ZulufsError::TransportClosed(_)) => {
                        last_err = e;
                        force_refresh = true;
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }
            Err(e) => return Err(e),
        }
    }

    Err(last_err)
}

async fn refresh_after_stale_truncate_seq(
    router: &Arc<RouterCache>,
    attr: &mut InodeAttr,
    fence: &mut InodeTruncateFence,
    chunk_idx: u32,
) -> Result<()> {
    let ga: GetattrResp = router
        .call_meta_shard(
            attr.inode_id.home_shard(),
            RpcOpCode::NsGetattr,
            false,
            &GetattrReq {
                inode_id: attr.inode_id,
            },
        )
        .await?;
    *attr = ga.attr;
    *fence = ga.truncate_fence;
    if fence.pending_zero_offset.is_some() {
        let _: () = router
            .call_meta_shard(
                attr.inode_id.home_shard(),
                RpcOpCode::NsDrainPendingZero,
                true,
                &DrainPendingZeroReq {
                    inode_id: attr.inode_id,
                },
            )
            .await?;
        fence.pending_zero_offset = None;
        attr.pending_zero_offset = None;
    }
    if !attr.alloc_map.is_allocated(chunk_idx) {
        let sparse = chunk_idx > attr.alloc_map.reserved_upper_bound();
        let res: ReserveChunksResp = router
            .call_meta_shard(
                attr.inode_id.home_shard(),
                RpcOpCode::NsReserveChunks,
                true,
                &ReserveChunksReq {
                    inode_id: attr.inode_id,
                    target_chunk_idx: chunk_idx,
                    sparse,
                },
            )
            .await?;
        attr.alloc_map = res.alloc_map;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn send_chunk_write(
    router: &Arc<RouterCache>,
    pool: &Arc<AlignedBufferPool>,
    chain_id: ChainId,
    chain_epoch: zulufs_common::ChainEpoch,
    head_ep: &zulufs_transport::EndpointAddr,
    chunk_id: ChunkId,
    offset: u32,
    data: &[u8],
    truncate_seq: u32,
    min_valid_truncate_seq: u32,
) -> Result<StorageWriteChunkResp> {
    let transport = router.transport();
    record_active_peer(head_ep);

    // Small writes (`<= 64 KiB`) travel inline over the Control lane with client-originated CRCs.
    if data.len() <= TINY_KV_MAX_BYTES {
        let req = StorageWriteChunkReq {
            chain_id,
            chain_epoch,
            chunk_id,
            offset,
            len: data.len() as u32,
            truncate_seq,
            min_valid_truncate_seq,
            commit_immediately: true,
            stream_id: 0,
            stream_base_offset: None,
            checksums: compute_wire_write_checksums(offset, data),
            inline_data: Some(data.to_vec()),
            rma_window: None,
        };
        let payload =
            Bytes::from(serde_json::to_vec(&req).map_err(|e| ZulufsError::Codec(e.to_string()))?);
        let hdr = WireFrameHeader::new(
            RpcOpCode::StorageWriteChunk as u16,
            WIRE_FLAG_MUTATING,
            0,
            chain_epoch,
            ChunkVersion::ZERO,
            0,
            0,
        )
        .with_chain_scope(chain_id, chain_epoch, false);
        let resp_bytes = transport.call_rpc(head_ep, hdr, payload).await?;
        return serde_json::from_slice(&resp_bytes).map_err(|e| ZulufsError::Codec(e.to_string()));
    }

    // Medium writes (`64 KiB < len <= 2 MiB`): single server-initiated RMA ReadOnly window.
    if data.len() <= SUBBLOCK_SIZE_BYTES {
        let checksums = compute_wire_write_checksums(offset, data);
        let mut buf = pool.alloc(HopChannel::ClientHop1, BufClass::for_len(data.len())?)?;
        buf[..data.len()].copy_from_slice(data);
        let frozen = buf.freeze_len(data.len())?;
        let hdr = WireFrameHeader::new(
            RpcOpCode::StorageWriteChunk as u16,
            WIRE_FLAG_MUTATING,
            0,
            chain_epoch,
            ChunkVersion::ZERO,
            0,
            0,
        )
        .with_chain_scope(chain_id, chain_epoch, false);
        let (resp_bytes, _owner) = transport
            .call_rpc_with_rma(
                head_ep,
                hdr,
                RmaBufferOwner::ReadOnly(frozen),
                data.len() as u32,
                |desc| {
                    let req = StorageWriteChunkReq {
                        chain_id,
                        chain_epoch,
                        chunk_id,
                        offset,
                        len: data.len() as u32,
                        truncate_seq,
                        min_valid_truncate_seq,
                        commit_immediately: true,
                        stream_id: 0,
                        stream_base_offset: None,
                        checksums: checksums.clone(),
                        inline_data: None,
                        rma_window: Some(desc),
                    };
                    serde_json::to_vec(&req)
                        .map(Bytes::from)
                        .map_err(|e| ZulufsError::Codec(e.to_string()))
                },
            )
            .await?;
        return serde_json::from_slice(&resp_bytes).map_err(|e| ZulufsError::Codec(e.to_string()));
    }

    // Large writes (`> 2 MiB`, up to `64 MiB`): stream in `<= 2 MiB` bounded RMA windows tagged
    // with a unique `stream_id` and exact subblock offsets + client-originated `CRC32C` vectors.
    let stream_id = NEXT_STREAM_ID.fetch_add(1, Ordering::Relaxed);
    let mut sent = 0usize;
    let mut final_resp = None;
    while sent < data.len() {
        let step = (data.len() - sent).min(SUBBLOCK_SIZE_BYTES);
        let is_last = sent + step == data.len();
        let slice = &data[sent..sent + step];
        let sub_off = offset + sent as u32;
        let checksums = compute_wire_write_checksums(sub_off, slice);
        let mut buf = pool.alloc(HopChannel::ClientHop1, BufClass::for_len(step)?)?;
        buf[..step].copy_from_slice(slice);
        let frozen = buf.freeze_len(step)?;
        let hdr = WireFrameHeader::new(
            RpcOpCode::StorageStreamSubblock as u16,
            WIRE_FLAG_MUTATING,
            0,
            chain_epoch,
            ChunkVersion::ZERO,
            0,
            0,
        )
        .with_chain_scope(chain_id, chain_epoch, false);
        let (resp_bytes, _owner) = transport
            .call_rpc_with_rma(
                head_ep,
                hdr,
                RmaBufferOwner::ReadOnly(frozen),
                step as u32,
                |desc| {
                    let req = StorageWriteChunkReq {
                        chain_id,
                        chain_epoch,
                        chunk_id,
                        offset: sub_off,
                        len: step as u32,
                        truncate_seq,
                        min_valid_truncate_seq,
                        commit_immediately: is_last,
                        stream_id,
                        stream_base_offset: Some(offset),
                        checksums: checksums.clone(),
                        inline_data: None,
                        rma_window: Some(desc),
                    };
                    serde_json::to_vec(&req)
                        .map(Bytes::from)
                        .map_err(|e| ZulufsError::Codec(e.to_string()))
                },
            )
            .await?;
        if is_last {
            final_resp = Some(
                serde_json::from_slice::<StorageWriteChunkResp>(&resp_bytes)
                    .map_err(|e| ZulufsError::Codec(e.to_string()))?,
            );
        }
        sent += step;
    }

    final_resp.ok_or_else(|| ZulufsError::Codec("missing final StorageStreamSubblock resp".into()))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_chunk_with_refresh(
    router: &Arc<RouterCache>,
    pool: &Arc<AlignedBufferPool>,
    attr: &InodeAttr,
    fence: &InodeTruncateFence,
    chunk_idx: u32,
    offset: u32,
    len: u32,
) -> Result<Vec<u8>> {
    let chunk_id = ChunkId::new(attr.inode_id, chunk_idx);
    let min_seq = fence.min_valid_truncate_seq(chunk_idx);
    let mut force_refresh = false;
    let mut last_err = ZulufsError::StaleChainEpoch {
        expected: zulufs_common::ChainEpoch(0),
        actual: zulufs_common::ChainEpoch(0),
    };

    for _attempt in 0..4 {
        let (chain_entry, _head_ep, refreshed_fence) = router
            .resolve_chunk_target(attr, chunk_idx, force_refresh)
            .await?;
        let eff_min_seq = refreshed_fence
            .as_ref()
            .map_or(min_seq, |f| f.min_valid_truncate_seq(chunk_idx));
        let ct = router.chain_table();
        match router
            .hedged_reader()
            .read_chunk_hedged(
                router.transport(),
                pool,
                &ct,
                &chain_entry,
                chunk_id,
                offset,
                len,
                eff_min_seq,
            )
            .await
        {
            Ok(bytes) => return Ok(bytes),
            Err(ZulufsError::ChunkNotFound(_)) => return Ok(Vec::new()),
            Err(e @ ZulufsError::StaleChainEpoch { .. })
            | Err(e @ ZulufsError::ChunkRedirectedRefreshMeta { .. })
            | Err(e @ ZulufsError::TransportClosed(_))
            | Err(e @ ZulufsError::TargetLeaseExpired { .. }) => {
                last_err = e;
                force_refresh = true;
            }
            Err(e) => return Err(e),
        }
    }
    Err(last_err)
}

/// Executes unified server-driven destination-`Head` cross-chain redirect (`CraqHydrateRedirect`
/// `0x050F`): `freeze_only` -> destination-`Head` hydrate+splice -> CAS `NsRecordChunkStripeOverride`
/// (with `observed_truncate_seq` fence & orphan cleanup on conflict) -> synchronous tombstone of ALL
/// surviving `old_chain.members` -> resilient continuation write for `> 2 MiB` remainder!
#[allow(clippy::too_many_arguments)]
async fn execute_server_driven_redirect(
    router: &Arc<RouterCache>,
    pool: &Arc<AlignedBufferPool>,
    attr: &mut InodeAttr,
    fence: &mut InodeTruncateFence,
    old_entry: &zulufs_common::ChainEntry,
    old_head_ep: &EndpointAddr,
    chunk_id: ChunkId,
    offset: u32,
    data: &[u8],
    min_valid_truncate_seq: u32,
    excluded_chains: &mut Vec<ChainId>,
    seen_uncommitted_targets: &mut std::collections::HashSet<ChainId>,
    do_freeze: bool,
) -> Result<Option<StorageWriteChunkResp>> {
    let old_chain = old_entry.chain_id;
    if !excluded_chains.contains(&old_chain) {
        excluded_chains.push(old_chain);
    }

    if do_freeze {
        send_tombstone(
            router,
            old_chain,
            old_entry.chain_epoch,
            old_head_ep,
            chunk_id,
            old_chain,
            true,
        )
        .await?;
    }

    let _ = router.refresh_chain_table().await;
    // First hop hydrates existing bytes from `old_head_ep` + splices up to `2 MiB` patch atomically!
    let first_len = data.len().min(SUBBLOCK_SIZE_BYTES);
    let first_patch = &data[..first_len];

    let mut hydrated: Option<(
        ChainId,
        zulufs_common::ChainEntry,
        EndpointAddr,
        StorageWriteChunkResp,
    )> = None;
    for _alt_try in 0..6 {
        let new_chain = router
            .pick_alternate_chain(attr.stripe_seed.alloc_view_id, chunk_id, excluded_chains)
            .await?;
        let (new_entry, new_ep) = router.lookup_chain_head(new_chain)?;
        match send_hydrate_redirect(
            router,
            pool,
            old_chain,
            old_head_ep,
            old_entry.chain_epoch,
            new_chain,
            new_entry.chain_epoch,
            &new_ep,
            chunk_id,
            offset,
            first_patch,
            attr.truncate_seq,
            min_valid_truncate_seq,
        )
        .await
        {
            Ok(hresp) => {
                hydrated = Some((
                    new_chain,
                    new_entry,
                    new_ep,
                    StorageWriteChunkResp {
                        chunk_id: hresp.chunk_id,
                        version: hresp.version,
                        tier: hresp.tier,
                        logical_byte_len: hresp.logical_byte_len,
                        committed: hresp.committed,
                    },
                ));
                break;
            }
            Err(ZulufsError::ChunkRedirectedRefreshMeta {
                new_chain_id: Some(existing_chain),
                ..
            }) if existing_chain == new_chain => {
                // First encounter: another live writer may have just hydrated `new_chain` and be
                // committing `NsRecordChunkStripeOverride`; refresh Meta once (`P1-7`).
                // Second encounter after `force_refresh` confirmed Meta still has no override:
                // prior writer crashed before CAS commit -> exclude `new_chain` and try another
                // healthy chain so clients never livelock (`A-P1-1`)!
                if seen_uncommitted_targets.insert(new_chain) {
                    return Ok(None);
                }
                excluded_chains.push(new_chain);
            }
            Err(ZulufsError::NoSpaceSoftWatermark { .. })
            | Err(ZulufsError::ChunkRedirectedRefreshMeta { .. }) => {
                excluded_chains.push(new_chain);
            }
            Err(ZulufsError::StaleChainEpoch { .. })
            | Err(ZulufsError::TransportClosed(_))
            | Err(ZulufsError::TargetLeaseExpired { .. }) => {
                let _ = router.refresh_chain_table().await;
            }
            Err(e) => return Err(e),
        }
    }

    let Some((new_chain, new_entry, new_ep, mut write_resp)) = hydrated else {
        return Ok(None);
    };

    let cleanup_orphan = |new_chain: ChainId,
                          new_epoch: zulufs_common::ChainEpoch,
                          new_ep: EndpointAddr| async move {
        let del_req = StorageDeleteChunkReq {
            chain_id: new_chain,
            chain_epoch: new_epoch,
            chunk_id,
            cutoff_truncate_seq: None,
        };
        if let Ok(payload) = serde_json::to_vec(&del_req) {
            let hdr = WireFrameHeader::new(
                RpcOpCode::StorageDeleteChunk as u16,
                WIRE_FLAG_MUTATING,
                0,
                new_epoch,
                ChunkVersion::ZERO,
                0,
                0,
            )
            .with_chain_scope(new_chain, new_epoch, false);
            let _ = router
                .transport()
                .call_rpc(&new_ep, hdr, Bytes::from(payload))
                .await;
        }
    };

    // CAS commit `NsRecordChunkStripeOverride` fenced by `observed_truncate_seq` (`P0-4`, `P1-1`).
    match router
        .call_meta_shard::<_, ()>(
            chunk_id.inode_id.home_shard(),
            RpcOpCode::NsRecordChunkStripeOverride,
            true,
            &RecordChunkStripeOverrideReq {
                chunk_id,
                old_chain_id: Some(old_chain),
                new_chain_id: new_chain,
                observed_truncate_seq: Some(attr.truncate_seq),
            },
        )
        .await
    {
        Ok(()) => {}
        Err(ZulufsError::ChunkRedirectedRefreshMeta {
            new_chain_id: Some(actual_chain),
            ..
        }) if actual_chain != new_chain => {
            // Concurrent writer won onto `actual_chain`: best-effort delete our orphaned chunk on
            // `new_chain` before refreshing routing and retrying on `actual_chain` (`R3 P0-3`).
            cleanup_orphan(new_chain, new_entry.chain_epoch, new_ep).await;
            router.record_override_local(chunk_id, actual_chain);
            return Ok(None);
        }
        Err(e @ ZulufsError::StaleTruncateSeq { .. }) => {
            // Concurrent `truncate` advanced `truncate_seq`: clean up our orphan on `new_chain`
            // and propagate `StaleTruncateSeq` so caller refreshes `getattr` (`P0-4`).
            cleanup_orphan(new_chain, new_entry.chain_epoch, new_ep).await;
            return Err(e);
        }
        Err(e) => return Err(e),
    }

    attr.has_stripe_overrides = true;
    router.record_override_local(chunk_id, new_chain);

    // P1-7: Run synchronous `RedirectedTombstone` to ALL surviving members of `old_chain`
    // IMMEDIATELY after `NsRecordChunkStripeOverride` commits (BEFORE writing any `> 2 MiB`
    // remainder), retrying on `StaleChainEpoch` with a fresh `ChainTable` so stale members
    // cannot keep serving pre-redirect bytes!
    for _tomb_round in 0..3 {
        let ct = router.chain_table();
        let (old_ep_epoch, old_members) = ct
            .chains
            .get(&old_chain)
            .map(|c| (c.chain_epoch, c.members.clone()))
            .unwrap_or_else(|| (old_entry.chain_epoch, old_entry.members.clone()));
        let mut need_refresh = false;
        for tid in old_members {
            if let Some(tinfo) = ct.targets.get(&tid)
                && !matches!(
                    tinfo.state,
                    TargetState::TransientSuspect | TargetState::EvictedRebuilding
                )
            {
                let ep = EndpointAddr::from(tinfo.endpoint.as_str());
                if let Err(ZulufsError::StaleChainEpoch { .. }) = send_tombstone(
                    router,
                    old_chain,
                    old_ep_epoch,
                    &ep,
                    chunk_id,
                    new_chain,
                    false,
                )
                .await
                {
                    need_refresh = true;
                }
            }
        }
        if !need_refresh {
            break;
        }
        let _ = router.refresh_chain_table().await;
    }

    // If the original write exceeded `2 MiB`, write the remaining bytes onto `new_chain` via the
    // resilient fallback path so epoch changes / ENOSPC on `new_chain` are handled cleanly (`P1-7`)!
    if data.len() > first_len {
        write_resp = Box::pin(write_chunk_with_enospc_fallback(
            router,
            pool,
            attr,
            fence,
            chunk_id.chunk_index,
            offset + first_len as u32,
            &data[first_len..],
        ))
        .await?;
    }

    Ok(Some(write_resp))
}

#[allow(clippy::too_many_arguments)]
async fn send_hydrate_redirect(
    router: &Arc<RouterCache>,
    pool: &Arc<AlignedBufferPool>,
    old_chain_id: ChainId,
    old_head_ep: &EndpointAddr,
    old_chain_epoch: zulufs_common::ChainEpoch,
    new_chain_id: ChainId,
    new_chain_epoch: zulufs_common::ChainEpoch,
    new_head_ep: &EndpointAddr,
    chunk_id: ChunkId,
    patch_offset: u32,
    patch_data: &[u8],
    truncate_seq: u32,
    min_valid_truncate_seq: u32,
) -> Result<CraqHydrateRedirectResp> {
    record_active_peer(new_head_ep);
    let checksums = compute_wire_write_checksums(patch_offset, patch_data);
    let hdr = WireFrameHeader::new(
        RpcOpCode::CraqHydrateRedirect as u16,
        WIRE_FLAG_MUTATING,
        0,
        new_chain_epoch,
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(new_chain_id, new_chain_epoch, false);

    let resp_bytes = if patch_data.len() <= TINY_KV_MAX_BYTES {
        let req = CraqHydrateRedirectReq {
            old_chain_id,
            old_head_endpoint: old_head_ep.as_str().to_owned(),
            old_chain_epoch,
            new_chain_id,
            new_chain_epoch,
            chunk_id,
            patch_offset,
            patch_len: patch_data.len() as u32,
            truncate_seq,
            min_valid_truncate_seq,
            checksums,
            inline_data: Some(patch_data.to_vec()),
            rma_window: None,
        };
        let payload =
            Bytes::from(serde_json::to_vec(&req).map_err(|e| ZulufsError::Codec(e.to_string()))?);
        router
            .transport()
            .call_rpc(new_head_ep, hdr, payload)
            .await?
    } else {
        let mut buf = pool.alloc(HopChannel::ClientHop1, BufClass::for_len(patch_data.len())?)?;
        buf[..patch_data.len()].copy_from_slice(patch_data);
        let frozen = buf.freeze_len(patch_data.len())?;
        let (bytes, _owner) = router
            .transport()
            .call_rpc_with_rma(
                new_head_ep,
                hdr,
                RmaBufferOwner::ReadOnly(frozen),
                patch_data.len() as u32,
                |win| {
                    let req = CraqHydrateRedirectReq {
                        old_chain_id,
                        old_head_endpoint: old_head_ep.as_str().to_owned(),
                        old_chain_epoch,
                        new_chain_id,
                        new_chain_epoch,
                        chunk_id,
                        patch_offset,
                        patch_len: patch_data.len() as u32,
                        truncate_seq,
                        min_valid_truncate_seq,
                        checksums: checksums.clone(),
                        inline_data: None,
                        rma_window: Some(win),
                    };
                    serde_json::to_vec(&req)
                        .map(Bytes::from)
                        .map_err(|e| ZulufsError::Codec(e.to_string()))
                },
            )
            .await?;
        bytes
    };

    serde_json::from_slice(&resp_bytes).map_err(|e| ZulufsError::Codec(e.to_string()))
}

async fn send_tombstone(
    router: &Arc<RouterCache>,
    chain_id: ChainId,
    chain_epoch: zulufs_common::ChainEpoch,
    head_ep: &EndpointAddr,
    chunk_id: ChunkId,
    new_chain_id: ChainId,
    freeze_only: bool,
) -> Result<()> {
    record_active_peer(head_ep);
    let req = StorageTombstoneRedirectedReq {
        chain_id,
        chain_epoch,
        chunk_id,
        new_chain_id,
        freeze_only,
    };
    let payload =
        Bytes::from(serde_json::to_vec(&req).map_err(|e| ZulufsError::Codec(e.to_string()))?);
    let hdr = WireFrameHeader::new(
        RpcOpCode::StorageTombstoneRedirected as u16,
        0,
        0,
        chain_epoch,
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(chain_id, chain_epoch, false);
    let _ = router.transport().call_rpc(head_ep, hdr, payload).await?;
    Ok(())
}
