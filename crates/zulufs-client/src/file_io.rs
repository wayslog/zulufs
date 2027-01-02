//! Data-plane file I/O helpers (`pwrite`, `pread`, `ExclusiveBuffered` `<= 64 KiB` coalescing,
//! bounded `<= 2 MiB` sliding-window RMA with client-originated `4 KiB` `CRC32C` vectors,
//! `pending_zero_offset` drain & read zero-masking, `StaleTruncateSeq` refresh-and-retry,
//! and ordered partial-chunk `NoSpaceSoftWatermark` freeze -> hydrate -> override -> tombstone).

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use zulufs_common::{
    CRC_BLOCK_SIZE_BYTES, ChainEpoch, ChainId, ChunkId, ChunkVersion, CraqHydrateRedirectReq,
    CraqHydrateRedirectResp, DrainPendingZeroReq, GetattrReq, GetattrResp, InodeAttr, InodeId,
    InodeTruncateFence, RecordChunkStripeOverrideReq, ReserveChunksReq, ReserveChunksResp,
    ReserveChunksV2Req, ReserveChunksV2Resp, Result, RpcOpCode, SUBBLOCK_SIZE_BYTES,
    StorageTombstoneRedirectedReq, StorageWriteChunkReq, StorageWriteChunkResp, TINY_KV_MAX_BYTES,
    WIRE_FLAG_HAS_WRITE_CAP, WIRE_FLAG_MUTATING, WireFrameHeader, WireWriteChecksums,
    WriteBufferMode, WriteCapToken, ZulufsError, crc32c_block_4k, crc32c_exact,
};
use zulufs_io::{AlignedBufferPool, BufClass, FixedBufSlice, HopChannel};
use zulufs_transport::{DualModeTransport, EndpointAddr, ExternalRmaSlice, RmaBufferOwner};

use crate::hedged_reader::DmaReadOutcome;
use crate::router_cache::RouterCache;
use crate::session_agent::SessionAgent;

static NEXT_STREAM_ID: AtomicU64 = AtomicU64::new(1);

/// Request-scoped hook recording every storage [`EndpointAddr`] BEFORE dispatching/spawning any
/// storage RPC so USRBIO timeout/crash quarantine drains every attributed peer (`P1-2`, `P2-2`).
pub type PeerRecorder = Arc<dyn Fn(&EndpointAddr) + Send + Sync>;

/// Request-scoped hook registering a `watch::Receiver<bool>` barrier that resolves to `true` once
/// a spawned DMA task has dropped its DMA future (and any `ExternalRmaSlice` /
/// `ExportCancelGuard`) so USRBIO timeout/abort/disconnect awaits task stop before fencing or
/// recycling `/dev/shm` slabs (`ADR-0004`).
pub type DmaBarrierRegistrar = Arc<dyn Fn(tokio::sync::watch::Receiver<bool>) + Send + Sync>;

tokio::task_local! {
    static ACTIVE_PEER_RECORDER: PeerRecorder;
    static ACTIVE_DETACHED_DMA_RECORDER: PeerRecorder;
    static ACTIVE_DMA_BARRIER_REG: DmaBarrierRegistrar;
}

/// Runs `fut` with `recorder` installed as the task-local pre-dispatch storage peer recorder.
pub async fn with_peer_recorder<F: Future>(recorder: PeerRecorder, fut: F) -> F::Output {
    ACTIVE_PEER_RECORDER.scope(recorder, fut).await
}

/// Returns the active task-local [`PeerRecorder`] so un-aborted spawned subtasks can propagate it.
pub fn current_peer_recorder() -> Option<PeerRecorder> {
    ACTIVE_PEER_RECORDER.try_with(Arc::clone).ok()
}

/// Runs `fut` with `recorder` installed to capture peers still running detached primary DMA tasks.
pub async fn with_detached_dma_recorder<F: Future>(recorder: PeerRecorder, fut: F) -> F::Output {
    ACTIVE_DETACHED_DMA_RECORDER.scope(recorder, fut).await
}

/// Returns the active detached-DMA [`PeerRecorder`] for propagation into un-aborted subtasks.
pub fn current_detached_dma_recorder() -> Option<PeerRecorder> {
    ACTIVE_DETACHED_DMA_RECORDER.try_with(Arc::clone).ok()
}

/// Runs `fut` with `registrar` installed to track spawned DMA task stop barriers.
pub async fn with_dma_barrier_registrar<F: Future>(
    registrar: DmaBarrierRegistrar,
    fut: F,
) -> F::Output {
    ACTIVE_DMA_BARRIER_REG.scope(registrar, fut).await
}

/// Returns the active task-local [`DmaBarrierRegistrar`] so spawned subtasks can propagate it.
pub fn current_dma_barrier_registrar() -> Option<DmaBarrierRegistrar> {
    ACTIVE_DMA_BARRIER_REG.try_with(Arc::clone).ok()
}

/// Registers a `dma_stopped` watch receiver with the active USRBIO task barrier (if any).
pub fn register_active_dma_barrier(rx: tokio::sync::watch::Receiver<bool>) {
    let _ = ACTIVE_DMA_BARRIER_REG.try_with(|reg| reg(rx));
}

/// Records `ep` into the active task-local [`PeerRecorder`] if one is installed.
pub(crate) fn record_active_peer(ep: &EndpointAddr) {
    let _ = ACTIVE_PEER_RECORDER.try_with(|rec| rec(ep));
}

/// Records `ep` as having an in-flight detached DMA task still referencing the caller's `/dev/shm` slab.
pub(crate) fn record_detached_dma_peer(ep: &EndpointAddr) {
    let _ = ACTIVE_DETACHED_DMA_RECORDER.try_with(|rec| rec(ep));
}

/// Ensures unfenced peers attached to an [`ExternalRmaSlice`] are either reported to the owning
/// `UsrbioDaemon`'s quarantine queue (when `ACTIVE_PEER_RECORDER` is installed) or drained inline
/// before returning to a direct SDK caller, clearing ONLY the exact tokens whose peers completed
/// `request_qp_drain_fence` (`P0-5`, `ADR-0004`).
pub(crate) async fn drain_unfenced_if_direct_sdk(
    transport: &Arc<DualModeTransport>,
    slice: &ExternalRmaSlice,
) -> Result<()> {
    if !slice.has_unfenced_peers() {
        return Ok(());
    }
    let entries = slice.snapshot_unfenced_peer_entries();
    if entries.is_empty() {
        return Ok(());
    }
    let mut unique_peers: Vec<EndpointAddr> = Vec::new();
    for (_, peer) in &entries {
        if !unique_peers.contains(peer) {
            unique_peers.push(peer.clone());
        }
    }
    if current_peer_recorder().is_some() {
        for peer in unique_peers {
            record_detached_dma_peer(&peer);
        }
        return Ok(());
    }
    let mut first_err: Option<ZulufsError> = None;
    for peer in unique_peers {
        match transport.request_qp_drain_fence(&peer).await {
            Ok(_token) => {
                for (tok_id, ep) in &entries {
                    if ep == &peer {
                        slice.clear_unfenced_peer(*tok_id);
                    }
                }
            }
            Err(err) => {
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }
    }
    if let Some(err) = first_err {
        return Err(err);
    }
    Ok(())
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

/// Computes end-to-end `4 KiB` / edge `CRC32C` vectors directly over an [`ExternalRmaSlice`]
/// (e.g., `/dev/shm` USRBIO slab) via streaming `4 KiB` stack volatile reads — **0 heap copies**!
pub(crate) fn compute_wire_write_checksums_external(
    offset: u32,
    slice: &ExternalRmaSlice,
    len: usize,
) -> Result<WireWriteChecksums> {
    if len == 0 {
        return Ok(WireWriteChecksums::default());
    }
    if len > slice.len() {
        return Err(ZulufsError::InvalidArgument(format!(
            "checksum len {len} exceeds ExternalRmaSlice len {}",
            slice.len()
        )));
    }
    let off = offset as usize;
    let end = off + len;
    let first_block = off / CRC_BLOCK_SIZE_BYTES;
    let last_block = (end - 1) / CRC_BLOCK_SIZE_BYTES;

    if first_block == last_block {
        let crc = slice.crc32c_volatile(0, len)?;
        if off.is_multiple_of(CRC_BLOCK_SIZE_BYTES) && len == CRC_BLOCK_SIZE_BYTES {
            return Ok(WireWriteChecksums {
                head_edge_crc32c: None,
                interior_block_crc32c: vec![crc],
                tail_edge_crc32c: None,
            });
        }
        if !off.is_multiple_of(CRC_BLOCK_SIZE_BYTES) {
            return Ok(WireWriteChecksums {
                head_edge_crc32c: Some(crc),
                interior_block_crc32c: Vec::new(),
                tail_edge_crc32c: None,
            });
        }
        return Ok(WireWriteChecksums {
            head_edge_crc32c: None,
            interior_block_crc32c: Vec::new(),
            tail_edge_crc32c: Some(crc),
        });
    }

    let head_len = if !off.is_multiple_of(CRC_BLOCK_SIZE_BYTES) {
        CRC_BLOCK_SIZE_BYTES - (off % CRC_BLOCK_SIZE_BYTES)
    } else {
        0
    };
    let head_edge_crc32c = if head_len > 0 {
        Some(slice.crc32c_volatile(0, head_len)?)
    } else {
        None
    };
    let rem_len = len - head_len;
    let full_blocks = rem_len / CRC_BLOCK_SIZE_BYTES;
    let mut interior_block_crc32c = Vec::with_capacity(full_blocks);
    for i in 0..full_blocks {
        let blk_off = head_len + i * CRC_BLOCK_SIZE_BYTES;
        interior_block_crc32c.push(slice.crc32c_volatile(blk_off, CRC_BLOCK_SIZE_BYTES)?);
    }
    let tail_off = head_len + full_blocks * CRC_BLOCK_SIZE_BYTES;
    let tail_len = len - tail_off;
    let tail_edge_crc32c = if tail_len > 0 {
        Some(slice.crc32c_volatile(tail_off, tail_len)?)
    } else {
        None
    };

    Ok(WireWriteChecksums {
        head_edge_crc32c,
        interior_block_crc32c,
        tail_edge_crc32c,
    })
}

fn write_frame_header(
    op_code: RpcOpCode,
    chain_id: ChainId,
    chain_epoch: ChainEpoch,
    has_write_cap: bool,
) -> WireFrameHeader {
    let flags = WIRE_FLAG_MUTATING
        | if has_write_cap {
            WIRE_FLAG_HAS_WRITE_CAP
        } else {
            0
        };
    WireFrameHeader::new(
        op_code as u16,
        flags,
        0,
        chain_epoch,
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(chain_id, chain_epoch, false)
}

fn encode_write_payload<T: serde::Serialize>(
    write_cap: Option<WriteCapToken>,
    req: &T,
) -> Result<Bytes> {
    let inner = zulufs_common::encode_compact(req)?;
    match write_cap {
        Some(cap) => Ok(Bytes::from(zulufs_common::prepend_write_cap(&cap, &inner))),
        None => Ok(Bytes::from(inner)),
    }
}

fn is_write_cap_refreshable_error(err: &ZulufsError) -> bool {
    matches!(err, ZulufsError::PermissionDenied(msg) if msg.contains("write capability"))
}

/// Calls `NsReserveChunksV2` (`0x0343`), caches any returned signed [`WriteCapToken`], and falls
/// back transparently to legacy V1 `NsReserveChunks` (`0x0311`) only on servers that do not
/// implement the V2 op-code.
pub(crate) async fn reserve_chunks_v2_or_v1(
    router: &Arc<RouterCache>,
    session: &Arc<SessionAgent>,
    inode_id: InodeId,
    target_chunk_idx: u32,
    sparse: bool,
    min_write_end: u64,
) -> Result<ReserveChunksV2Resp> {
    Box::pin(async move {
        let req_v2 = ReserveChunksV2Req {
            inode_id,
            target_chunk_idx,
            sparse,
            min_write_end: (min_write_end > 0).then_some(min_write_end),
        };
        let mut needs_legacy_fallback = false;
        for busy_try in 0..40u8 {
            match router
                .call_meta_shard::<_, ReserveChunksV2Resp>(
                    inode_id.home_shard(),
                    RpcOpCode::NsReserveChunksV2,
                    true,
                    &req_v2,
                )
                .await
            {
                Ok(resp) => {
                    if let Some(cap) = resp.write_cap {
                        session.clear_legacy_no_write_cap_shard(inode_id.home_shard());
                        session.set_write_cap(cap);
                    }
                    return Ok(resp);
                }
                Err(ZulufsError::Busy(ref msg))
                    if msg.contains("write capability revocation") && busy_try < 39 =>
                {
                    let delay_ms = (15 + u64::from(busy_try) * 5).min(100);
                    tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                }
                Err(ref e) if SessionAgent::is_unsupported_meta_opcode_error(e) => {
                    needs_legacy_fallback = true;
                    break;
                }
                Err(e) => return Err(e),
            }
        }
        debug_assert!(needs_legacy_fallback);
        session.mark_legacy_no_write_cap_shard(inode_id.home_shard());
        let legacy: ReserveChunksResp = router
            .call_meta_shard(
                inode_id.home_shard(),
                RpcOpCode::NsReserveChunks,
                true,
                &ReserveChunksReq {
                    inode_id,
                    target_chunk_idx,
                    sparse,
                },
            )
            .await?;
        Ok(ReserveChunksV2Resp {
            alloc_map: legacy.alloc_map,
            truncate_seq: legacy.truncate_seq,
            size: legacy.size,
            pending_zero_offset: legacy.pending_zero_offset,
            paid_byte_limit: None,
            write_cap: None,
        })
    })
    .await
}

async fn ensure_active_write_cap(
    router: &Arc<RouterCache>,
    session: &Arc<SessionAgent>,
    attr: &mut InodeAttr,
    fence: &mut InodeTruncateFence,
    chunk_idx: u32,
    expected_chain: ChainId,
    write_end: u64,
) -> Result<Option<WriteCapToken>> {
    Box::pin(async move {
        let chunk_id = ChunkId::new(attr.inode_id, chunk_idx);
        if let Some(cap) = session.valid_write_cap_for(
            chunk_id,
            Some(expected_chain),
            attr.truncate_seq,
            write_end,
        ) {
            return Ok(Some(cap));
        }
        if session.is_legacy_no_write_cap_shard(attr.inode_id.home_shard()) {
            return Ok(None);
        }
        for attempt in 0..4u8 {
            let sparse = !attr.alloc_map.is_allocated(chunk_idx)
                && chunk_idx > attr.alloc_map.reserved_upper_bound();
            let res = reserve_chunks_v2_or_v1(
                router,
                session,
                attr.inode_id,
                chunk_idx,
                sparse,
                write_end,
            )
            .await?;
            if !res.alloc_map.is_allocated(chunk_idx) {
                return Err(ZulufsError::Codec(format!(
                    "NsReserveChunksV2 response omitted requested chunk {chunk_idx} for {:?}",
                    attr.inode_id
                )));
            }
            if res.paid_byte_limit.is_some_and(|lim| write_end > lim) {
                return Err(ZulufsError::QuotaExceeded(format!(
                    "directory quota paid_byte_limit {:?} is below write end {write_end} for {:?}",
                    res.paid_byte_limit, attr.inode_id
                )));
            }
            if res.truncate_seq != attr.truncate_seq {
                if attempt == 3 {
                    return Err(ZulufsError::StaleTruncateSeq {
                        expected_min: attr.truncate_seq,
                        actual: res.truncate_seq,
                    });
                }
                refresh_after_stale_truncate_seq(
                    router, session, attr, fence, chunk_idx, write_end,
                )
                .await?;
                if let Some(cap) = session.valid_write_cap_for(
                    chunk_id,
                    Some(expected_chain),
                    attr.truncate_seq,
                    write_end,
                ) {
                    return Ok(Some(cap));
                }
                if session.is_legacy_no_write_cap_shard(attr.inode_id.home_shard()) {
                    return Ok(None);
                }
                continue;
            }
            attr.alloc_map = res.alloc_map;
            attr.size = res.size;
            attr.pending_zero_offset = res.pending_zero_offset;
            session.set_paid_byte_limit(attr.inode_id, res.paid_byte_limit);
            session.clear_reopened_growth_unverified(attr.inode_id);
            return Ok(res.write_cap);
        }
        Ok(session.valid_write_cap_for(
            chunk_id,
            Some(expected_chain),
            attr.truncate_seq,
            write_end,
        ))
    })
    .await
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
        let buf_end = buf.len() as u64;
        let mut last_reserved_limit: Option<(u32, Option<u64>)> = None;
        for trunc_attempt in 0..4u8 {
            let needs_cap = !session.is_legacy_no_write_cap_shard(inode_id.home_shard())
                && session
                    .valid_write_cap_for(
                        ChunkId::new(inode_id, 0),
                        None,
                        attr.truncate_seq,
                        buf_end,
                    )
                    .is_none();
            let needs_reserve = !attr.alloc_map.is_allocated(0)
                || session.exceeds_paid_byte_limit(inode_id, buf_end)
                || (buf_end > attr.size && session.is_reopened_growth_unverified(inode_id))
                || needs_cap;
            if !needs_reserve {
                break;
            }
            let res = reserve_chunks_v2_or_v1(router, session, inode_id, 0, false, buf_end).await?;
            if !res.alloc_map.is_allocated(0) {
                return Err(ZulufsError::Codec(format!(
                    "NsReserveChunksV2 response omitted requested chunk 0 for {:?}",
                    inode_id
                )));
            }
            if res.paid_byte_limit.is_some_and(|lim| buf_end > lim) {
                return Err(ZulufsError::QuotaExceeded(format!(
                    "directory quota paid_byte_limit {:?} is below flush end {buf_end} for {inode_id:?}",
                    res.paid_byte_limit
                )));
            }
            attr.alloc_map = res.alloc_map;
            session.set_paid_byte_limit(inode_id, res.paid_byte_limit);
            session.clear_reopened_growth_unverified(inode_id);
            last_reserved_limit = Some((res.truncate_seq, res.paid_byte_limit));
            if res.truncate_seq != attr.truncate_seq {
                let ga: GetattrResp = router
                    .call_meta_shard(
                        inode_id.home_shard(),
                        RpcOpCode::NsGetattr,
                        false,
                        &GetattrReq { inode_id },
                    )
                    .await?;
                attr = ga.attr;
                fence = ga.truncate_fence;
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
                }
                if attr.truncate_seq != res.truncate_seq {
                    session.set_paid_byte_limit(inode_id, attr.quota_root_ino.map(|_| attr.size));
                    last_reserved_limit = None;
                    if trunc_attempt == 3 {
                        return Err(ZulufsError::StaleTruncateSeq {
                            expected_min: attr.truncate_seq,
                            actual: res.truncate_seq,
                        });
                    }
                    continue;
                }
            }
            break;
        }
        Box::pin(write_chunk_with_enospc_fallback(
            router, session, pool, &mut attr, &mut fence, 0, 0, &buf,
        ))
        .await?;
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
        if let Some((tseq, lim)) = last_reserved_limit
            && attr.truncate_seq == tseq
        {
            session.set_paid_byte_limit(inode_id, lim);
        }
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
    session: &Arc<SessionAgent>,
    pool: &Arc<AlignedBufferPool>,
    attr: &mut InodeAttr,
    fence: &mut InodeTruncateFence,
    chunk_idx: u32,
    offset: u32,
    data: &[u8],
) -> Result<StorageWriteChunkResp> {
    write_chunk_with_enospc_fallback_inner(
        router, session, pool, attr, fence, chunk_idx, offset, data, true,
    )
    .await
}

enum RedirectRecoveryOutcome {
    Committed(StorageWriteChunkResp),
    Retry(ZulufsError),
}

#[allow(clippy::too_many_arguments)]
async fn run_redirect_recovery_attempt(
    router: &Arc<RouterCache>,
    session: &Arc<SessionAgent>,
    pool: &Arc<AlignedBufferPool>,
    attr: &mut InodeAttr,
    fence: &mut InodeTruncateFence,
    chunk_idx: u32,
    chain_entry: &zulufs_common::ChainEntry,
    head_ep: &EndpointAddr,
    chunk_id: ChunkId,
    offset: u32,
    data: &[u8],
    min_valid_truncate_seq: u32,
    write_cap: Option<WriteCapToken>,
    excluded_chains: &mut Vec<ChainId>,
    seen_uncommitted_targets: &mut std::collections::HashSet<ChainId>,
    do_freeze: bool,
    fallback_err: ZulufsError,
) -> Result<RedirectRecoveryOutcome> {
    Box::pin(async move {
        match execute_server_driven_redirect(
            router,
            session,
            pool,
            attr,
            fence,
            chain_entry,
            head_ep,
            chunk_id,
            offset,
            data,
            min_valid_truncate_seq,
            write_cap,
            excluded_chains,
            seen_uncommitted_targets,
            do_freeze,
        )
        .await
        {
            Ok(Some(resp)) => Ok(RedirectRecoveryOutcome::Committed(resp)),
            Ok(None) => Ok(RedirectRecoveryOutcome::Retry(fallback_err)),
            Err(err @ ZulufsError::StaleTruncateSeq { .. }) => {
                let write_end = u64::from(chunk_idx)
                    .saturating_mul(zulufs_common::CHUNK_SIZE_BYTES as u64)
                    .saturating_add(u64::from(offset))
                    .saturating_add(data.len() as u64);
                refresh_after_stale_truncate_seq(
                    router, session, attr, fence, chunk_idx, write_end,
                )
                .await?;
                Ok(RedirectRecoveryOutcome::Retry(err))
            }
            Err(err) if is_write_cap_refreshable_error(&err) => {
                let write_end = u64::from(chunk_idx)
                    .saturating_mul(zulufs_common::CHUNK_SIZE_BYTES as u64)
                    .saturating_add(u64::from(offset))
                    .saturating_add(data.len() as u64);
                session.clear_legacy_no_write_cap_shard(attr.inode_id.home_shard());
                session.invalidate_chunk_write_cap(chunk_id);
                refresh_after_stale_truncate_seq(
                    router, session, attr, fence, chunk_idx, write_end,
                )
                .await?;
                Ok(RedirectRecoveryOutcome::Retry(err))
            }
            Err(err @ ZulufsError::StaleChainEpoch { .. })
            | Err(err @ ZulufsError::ChunkRedirectedRefreshMeta { .. })
            | Err(err @ ZulufsError::TargetLeaseExpired { .. })
            | Err(err @ ZulufsError::TransportClosed(_)) => Ok(RedirectRecoveryOutcome::Retry(err)),
            Err(err) => Err(err),
        }
    })
    .await
}

/// Variant allowing `CheckpointWriter`'s shared `RwLock::read()` fast path to disable inline
/// cross-chain redirects (`allow_redirect = false`) so it upgrades to `RwLock::write()` and
/// drains sibling sub-block writes on `chunk_idx` BEFORE freezing/hydrating (`A-P0-2`)!
#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_chunk_with_enospc_fallback_inner(
    router: &Arc<RouterCache>,
    session: &Arc<SessionAgent>,
    pool: &Arc<AlignedBufferPool>,
    attr: &mut InodeAttr,
    fence: &mut InodeTruncateFence,
    chunk_idx: u32,
    offset: u32,
    data: &[u8],
    allow_redirect: bool,
) -> Result<StorageWriteChunkResp> {
    Box::pin(async move {
        let chunk_id = ChunkId::new(attr.inode_id, chunk_idx);
        let write_end = u64::from(chunk_idx)
            .saturating_mul(zulufs_common::CHUNK_SIZE_BYTES as u64)
            .saturating_add(u64::from(offset))
            .saturating_add(data.len() as u64);
        let mut force_refresh = false;
        let mut cap_retries = 0u8;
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
            let active_cap = ensure_active_write_cap(
                router,
                session,
                attr,
                fence,
                chunk_idx,
                chain_entry.chain_id,
                write_end,
            )
            .await?;
            if let Some(ref cap) = active_cap
                && cap.chain_id != ChainId(0)
                && cap.chain_id != chain_entry.chain_id
            {
                router.record_override_local(chunk_id, cap.chain_id);
                attr.has_stripe_overrides = true;
                force_refresh = true;
                continue;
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
                active_cap,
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
                        match run_redirect_recovery_attempt(
                            router,
                            session,
                            pool,
                            attr,
                            fence,
                            chunk_idx,
                            &chain_entry,
                            &head_ep,
                            chunk_id,
                            offset,
                            data,
                            min_valid_truncate_seq,
                            active_cap,
                            &mut excluded_chains,
                            &mut seen_uncommitted_targets,
                            false, // already frozen
                            e,
                        )
                        .await?
                        {
                            RedirectRecoveryOutcome::Committed(resp) => return Ok(resp),
                            RedirectRecoveryOutcome::Retry(err) => {
                                last_err = err;
                                force_refresh = true;
                                continue;
                            }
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
                    refresh_after_stale_truncate_seq(
                        router, session, attr, fence, chunk_idx, write_end,
                    )
                    .await?;
                    continue;
                }
                Err(e) if is_write_cap_refreshable_error(&e) && cap_retries < 2 => {
                    cap_retries += 1;
                    last_err = e;
                    session.clear_legacy_no_write_cap_shard(attr.inode_id.home_shard());
                    session.invalidate_chunk_write_cap(chunk_id);
                    refresh_after_stale_truncate_seq(
                        router, session, attr, fence, chunk_idx, write_end,
                    )
                    .await?;
                    force_refresh = true;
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
                    match run_redirect_recovery_attempt(
                        router,
                        session,
                        pool,
                        attr,
                        fence,
                        chunk_idx,
                        &chain_entry,
                        &head_ep,
                        chunk_id,
                        offset,
                        data,
                        min_valid_truncate_seq,
                        active_cap,
                        &mut excluded_chains,
                        &mut seen_uncommitted_targets,
                        true,
                        e,
                    )
                    .await?
                    {
                        RedirectRecoveryOutcome::Committed(resp) => return Ok(resp),
                        RedirectRecoveryOutcome::Retry(err) => {
                            last_err = err;
                            force_refresh = true;
                            continue;
                        }
                    }
                }
                Err(e) => return Err(e),
            }
        }

        Err(last_err)
    })
    .await
}

async fn refresh_after_stale_truncate_seq(
    router: &Arc<RouterCache>,
    session: &Arc<SessionAgent>,
    attr: &mut InodeAttr,
    fence: &mut InodeTruncateFence,
    chunk_idx: u32,
    write_end: u64,
) -> Result<()> {
    Box::pin(async move {
        for trunc_attempt in 0..4u8 {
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
            session.set_paid_byte_limit(attr.inode_id, attr.quota_root_ino.map(|_| attr.size));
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
            let needs_cap = !session.is_legacy_no_write_cap_shard(attr.inode_id.home_shard())
                && session
                    .valid_write_cap_for(
                        ChunkId::new(attr.inode_id, chunk_idx),
                        None,
                        attr.truncate_seq,
                        write_end,
                    )
                    .is_none();
            if !attr.alloc_map.is_allocated(chunk_idx)
                || session.exceeds_paid_byte_limit(attr.inode_id, write_end)
                || needs_cap
            {
                let sparse = !attr.alloc_map.is_allocated(chunk_idx)
                    && chunk_idx > attr.alloc_map.reserved_upper_bound();
                let res = reserve_chunks_v2_or_v1(
                    router,
                    session,
                    attr.inode_id,
                    chunk_idx,
                    sparse,
                    write_end,
                )
                .await?;
                if !res.alloc_map.is_allocated(chunk_idx) {
                    return Err(ZulufsError::Codec(format!(
                        "NsReserveChunksV2 response omitted requested chunk {chunk_idx} for {:?}",
                        attr.inode_id
                    )));
                }
                if res.paid_byte_limit.is_some_and(|lim| write_end > lim) {
                    return Err(ZulufsError::QuotaExceeded(format!(
                        "directory quota paid_byte_limit {:?} is below write end {write_end} for {:?}",
                        res.paid_byte_limit, attr.inode_id
                    )));
                }
                if res.truncate_seq != attr.truncate_seq {
                    if trunc_attempt == 3 {
                        return Err(ZulufsError::StaleTruncateSeq {
                            expected_min: attr.truncate_seq,
                            actual: res.truncate_seq,
                        });
                    }
                    continue;
                }
                attr.alloc_map = res.alloc_map;
                attr.size = res.size;
                attr.pending_zero_offset = res.pending_zero_offset;
                session.set_paid_byte_limit(attr.inode_id, res.paid_byte_limit);
                session.clear_reopened_growth_unverified(attr.inode_id);
            }
            break;
        }
        Ok(())
    })
    .await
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
    write_cap: Option<WriteCapToken>,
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
        let payload = encode_write_payload(write_cap, &req)?;
        let hdr = write_frame_header(
            RpcOpCode::StorageWriteChunk,
            chain_id,
            chain_epoch,
            write_cap.is_some(),
        );
        let resp_bytes = transport.call_rpc(head_ep, hdr, payload).await?;
        return zulufs_common::decode_compact(&resp_bytes);
    }

    // Medium writes (`64 KiB < len <= 2 MiB`): single server-initiated RMA ReadOnly window.
    if data.len() <= SUBBLOCK_SIZE_BYTES {
        let checksums = compute_wire_write_checksums(offset, data);
        let mut buf = pool.alloc(HopChannel::ClientHop1, BufClass::for_len(data.len())?)?;
        buf[..data.len()].copy_from_slice(data);
        let frozen = buf.freeze_len(data.len())?;
        let hdr = write_frame_header(
            RpcOpCode::StorageWriteChunk,
            chain_id,
            chain_epoch,
            write_cap.is_some(),
        );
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
                    encode_write_payload(write_cap, &req)
                },
            )
            .await?;
        return zulufs_common::decode_compact(&resp_bytes);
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
        let hdr = write_frame_header(
            RpcOpCode::StorageStreamSubblock,
            chain_id,
            chain_epoch,
            write_cap.is_some(),
        );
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
                    encode_write_payload(write_cap, &req)
                },
            )
            .await?;
        if is_last {
            final_resp = Some(zulufs_common::decode_compact::<StorageWriteChunkResp>(
                &resp_bytes,
            )?);
        }
        sent += step;
    }

    final_resp.ok_or_else(|| ZulufsError::Codec("missing final StorageStreamSubblock resp".into()))
}

/// Zero-copy pinned chunk write exporting a caller-owned `FixedBufSlice` (`<= 2 MiB`, e.g.,
/// from `CheckpointWriter`) directly via `RmaBufferOwner::ReadOnly` without an extra copy into
/// a second `AlignedBufferPool` buffer (`P1-3`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_chunk_pinned_with_enospc_fallback_inner(
    router: &Arc<RouterCache>,
    session: &Arc<SessionAgent>,
    pool: &Arc<AlignedBufferPool>,
    attr: &mut InodeAttr,
    fence: &mut InodeTruncateFence,
    chunk_idx: u32,
    offset: u32,
    data: FixedBufSlice,
    allow_redirect: bool,
) -> Result<StorageWriteChunkResp> {
    Box::pin(async move {
        if data.len() <= TINY_KV_MAX_BYTES || data.len() > SUBBLOCK_SIZE_BYTES {
            return write_chunk_with_enospc_fallback_inner(
                router,
                session,
                pool,
                attr,
                fence,
                chunk_idx,
                offset,
                &data,
                allow_redirect,
            )
            .await;
        }

        let chunk_id = ChunkId::new(attr.inode_id, chunk_idx);
        let write_end = u64::from(chunk_idx)
            .saturating_mul(zulufs_common::CHUNK_SIZE_BYTES as u64)
            .saturating_add(u64::from(offset))
            .saturating_add(data.len() as u64);
        let mut force_refresh = false;
        let mut cap_retries = 0u8;
        let mut excluded_chains: Vec<ChainId> = Vec::new();
        let mut seen_uncommitted_targets: std::collections::HashSet<ChainId> =
            std::collections::HashSet::new();
        let mut last_err = ZulufsError::StaleChainEpoch {
            expected: zulufs_common::ChainEpoch(0),
            actual: zulufs_common::ChainEpoch(0),
        };
        let checksums = compute_wire_write_checksums(offset, &data);

        for _attempt in 0..6 {
            let (chain_entry, head_ep, refreshed_fence) = router
                .resolve_chunk_target(attr, chunk_idx, force_refresh)
                .await?;
            if let Some(rf) = refreshed_fence {
                *fence = rf;
            }
            let active_cap = ensure_active_write_cap(
                router,
                session,
                attr,
                fence,
                chunk_idx,
                chain_entry.chain_id,
                write_end,
            )
            .await?;
            if let Some(ref cap) = active_cap
                && cap.chain_id != ChainId(0)
                && cap.chain_id != chain_entry.chain_id
            {
                router.record_override_local(chunk_id, cap.chain_id);
                attr.has_stripe_overrides = true;
                force_refresh = true;
                continue;
            }
            let min_seq = fence.min_valid_truncate_seq(chunk_idx);
            record_active_peer(&head_ep);

            let hdr = write_frame_header(
                RpcOpCode::StorageWriteChunk,
                chain_entry.chain_id,
                chain_entry.chain_epoch,
                active_cap.is_some(),
            );
            let send_res = router
                .transport()
                .call_rpc_with_rma(
                    &head_ep,
                    hdr,
                    RmaBufferOwner::ReadOnly(data.clone()),
                    data.len() as u32,
                    |desc| {
                        let req = StorageWriteChunkReq {
                            chain_id: chain_entry.chain_id,
                            chain_epoch: chain_entry.chain_epoch,
                            chunk_id,
                            offset,
                            len: data.len() as u32,
                            truncate_seq: attr.truncate_seq,
                            min_valid_truncate_seq: min_seq,
                            commit_immediately: true,
                            stream_id: 0,
                            stream_base_offset: None,
                            checksums: checksums.clone(),
                            inline_data: None,
                            rma_window: Some(desc),
                        };
                        encode_write_payload(active_cap, &req)
                    },
                )
                .await
                .and_then(|(resp_bytes, _owner)| {
                    zulufs_common::decode_compact::<StorageWriteChunkResp>(&resp_bytes)
                });

            match send_res {
                Ok(resp) => return Ok(resp),
                Err(e @ ZulufsError::StaleTruncateSeq { .. }) => {
                    last_err = e;
                    refresh_after_stale_truncate_seq(
                        router, session, attr, fence, chunk_idx, write_end,
                    )
                    .await?;
                    force_refresh = true;
                }
                Err(e) if is_write_cap_refreshable_error(&e) && cap_retries < 2 => {
                    cap_retries += 1;
                    last_err = e;
                    session.clear_legacy_no_write_cap_shard(attr.inode_id.home_shard());
                    session.invalidate_chunk_write_cap(chunk_id);
                    refresh_after_stale_truncate_seq(
                        router, session, attr, fence, chunk_idx, write_end,
                    )
                    .await?;
                    force_refresh = true;
                }
                Err(e @ ZulufsError::ChunkRedirectedRefreshMeta { new_chain_id, .. }) => {
                    if !allow_redirect {
                        return Err(e);
                    }
                    if force_refresh && new_chain_id.is_none() {
                        match run_redirect_recovery_attempt(
                            router,
                            session,
                            pool,
                            attr,
                            fence,
                            chunk_idx,
                            &chain_entry,
                            &head_ep,
                            chunk_id,
                            offset,
                            &data,
                            min_seq,
                            active_cap,
                            &mut excluded_chains,
                            &mut seen_uncommitted_targets,
                            false, // already frozen
                            e,
                        )
                        .await?
                        {
                            RedirectRecoveryOutcome::Committed(resp) => return Ok(resp),
                            RedirectRecoveryOutcome::Retry(err) => {
                                last_err = err;
                                force_refresh = true;
                            }
                        }
                    } else {
                        last_err = e;
                        force_refresh = true;
                    }
                }
                Err(e @ ZulufsError::StaleChainEpoch { .. })
                | Err(e @ ZulufsError::TransportClosed(_))
                | Err(e @ ZulufsError::TargetLeaseExpired { .. }) => {
                    last_err = e;
                    force_refresh = true;
                }
                Err(e @ ZulufsError::NoSpaceSoftWatermark { .. }) => {
                    if !allow_redirect {
                        return Err(e);
                    }
                    match run_redirect_recovery_attempt(
                        router,
                        session,
                        pool,
                        attr,
                        fence,
                        chunk_idx,
                        &chain_entry,
                        &head_ep,
                        chunk_id,
                        offset,
                        &data,
                        min_seq,
                        active_cap,
                        &mut excluded_chains,
                        &mut seen_uncommitted_targets,
                        true,
                        e,
                    )
                    .await?
                    {
                        RedirectRecoveryOutcome::Committed(resp) => return Ok(resp),
                        RedirectRecoveryOutcome::Retry(err) => {
                            last_err = err;
                            force_refresh = true;
                        }
                    }
                }
                Err(e) => return Err(e),
            }
        }

        Err(last_err)
    })
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_chunk_pinned_with_enospc_fallback(
    router: &Arc<RouterCache>,
    session: &Arc<SessionAgent>,
    pool: &Arc<AlignedBufferPool>,
    attr: &mut InodeAttr,
    fence: &mut InodeTruncateFence,
    chunk_idx: u32,
    offset: u32,
    data: FixedBufSlice,
) -> Result<StorageWriteChunkResp> {
    write_chunk_pinned_with_enospc_fallback_inner(
        router, session, pool, attr, fence, chunk_idx, offset, data, true,
    )
    .await
}

/// Zero-copy DMA chunk write exporting an [`ExternalRmaSlice`] (e.g., USRBIO `/dev/shm` Write
/// slab) directly via `RmaBufferOwner::ExternalReadOnly` (`0` heap or `AlignedBufferPool` copies
/// on the `> 64 KiB` hot path!).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_chunk_dma_with_enospc_fallback(
    router: &Arc<RouterCache>,
    session: &Arc<SessionAgent>,
    pool: &Arc<AlignedBufferPool>,
    attr: &mut InodeAttr,
    fence: &mut InodeTruncateFence,
    chunk_idx: u32,
    offset: u32,
    data: ExternalRmaSlice,
) -> Result<StorageWriteChunkResp> {
    Box::pin(async move {
        let chunk_id = ChunkId::new(attr.inode_id, chunk_idx);
        let write_end = u64::from(chunk_idx)
            .saturating_mul(zulufs_common::CHUNK_SIZE_BYTES as u64)
            .saturating_add(u64::from(offset))
            .saturating_add(data.len() as u64);
        let mut force_refresh = false;
        let mut cap_retries = 0u8;
        let mut excluded_chains: Vec<ChainId> = Vec::new();
        let mut seen_uncommitted_targets: std::collections::HashSet<ChainId> =
            std::collections::HashSet::new();
        let mut last_err = ZulufsError::StaleChainEpoch {
            expected: zulufs_common::ChainEpoch(0),
            actual: zulufs_common::ChainEpoch(0),
        };

        for attempt in 0..6 {
            // P0-5: NEVER reuse an `ExternalRmaSlice` in-place across retries if an earlier attempt
            // left any unfenced remote peer!
            if data.has_unfenced_peers() {
                let _ = drain_unfenced_if_direct_sdk(router.transport(), &data).await;
                return Err(if attempt > 0 {
                    last_err
                } else {
                    ZulufsError::TransportClosed(
                        "refusing DMA write on unfenced external slice".into(),
                    )
                });
            }
            let (chain_entry, head_ep, refreshed_fence) = router
                .resolve_chunk_target(attr, chunk_idx, force_refresh)
                .await?;
            if let Some(rf) = refreshed_fence {
                *fence = rf;
            }
            let active_cap = ensure_active_write_cap(
                router,
                session,
                attr,
                fence,
                chunk_idx,
                chain_entry.chain_id,
                write_end,
            )
            .await?;
            if let Some(ref cap) = active_cap
                && cap.chain_id != ChainId(0)
                && cap.chain_id != chain_entry.chain_id
            {
                router.record_override_local(chunk_id, cap.chain_id);
                attr.has_stripe_overrides = true;
                force_refresh = true;
                continue;
            }
            let min_seq = fence.min_valid_truncate_seq(chunk_idx);

            match send_chunk_write_dma(
                router,
                chain_entry.chain_id,
                chain_entry.chain_epoch,
                &head_ep,
                chunk_id,
                offset,
                data.clone(),
                attr.truncate_seq,
                min_seq,
                active_cap,
            )
            .await
            {
                Ok(resp) => {
                    drain_unfenced_if_direct_sdk(router.transport(), &data).await?;
                    return Ok(resp);
                }
                Err(e @ ZulufsError::StaleTruncateSeq { .. }) => {
                    last_err = e;
                    refresh_after_stale_truncate_seq(
                        router, session, attr, fence, chunk_idx, write_end,
                    )
                    .await?;
                    force_refresh = true;
                }
                Err(e) if is_write_cap_refreshable_error(&e) && cap_retries < 2 => {
                    cap_retries += 1;
                    last_err = e;
                    session.clear_legacy_no_write_cap_shard(attr.inode_id.home_shard());
                    session.invalidate_chunk_write_cap(chunk_id);
                    refresh_after_stale_truncate_seq(
                        router, session, attr, fence, chunk_idx, write_end,
                    )
                    .await?;
                    force_refresh = true;
                }
                Err(e @ ZulufsError::ChunkRedirectedRefreshMeta { new_chain_id, .. }) => {
                    if force_refresh && new_chain_id.is_none() {
                        let bytes = data.to_vec_volatile();
                        match run_redirect_recovery_attempt(
                            router,
                            session,
                            pool,
                            attr,
                            fence,
                            chunk_idx,
                            &chain_entry,
                            &head_ep,
                            chunk_id,
                            offset,
                            &bytes,
                            min_seq,
                            active_cap,
                            &mut excluded_chains,
                            &mut seen_uncommitted_targets,
                            false, // already frozen
                            e,
                        )
                        .await
                        {
                            Ok(RedirectRecoveryOutcome::Committed(resp)) => {
                                drain_unfenced_if_direct_sdk(router.transport(), &data).await?;
                                return Ok(resp);
                            }
                            Ok(RedirectRecoveryOutcome::Retry(err)) => {
                                last_err = err;
                                force_refresh = true;
                            }
                            Err(err) => {
                                let _ =
                                    drain_unfenced_if_direct_sdk(router.transport(), &data).await;
                                return Err(err);
                            }
                        }
                    } else {
                        last_err = e;
                        force_refresh = true;
                    }
                }
                Err(e @ ZulufsError::StaleChainEpoch { .. })
                | Err(e @ ZulufsError::TransportClosed(_))
                | Err(e @ ZulufsError::TargetLeaseExpired { .. }) => {
                    last_err = e;
                    force_refresh = true;
                }
                Err(e @ ZulufsError::NoSpaceSoftWatermark { .. }) => {
                    // Rare ENOSPC redirect path: materialize once for cross-chain hydration.
                    let bytes = data.to_vec_volatile();
                    match run_redirect_recovery_attempt(
                        router,
                        session,
                        pool,
                        attr,
                        fence,
                        chunk_idx,
                        &chain_entry,
                        &head_ep,
                        chunk_id,
                        offset,
                        &bytes,
                        min_seq,
                        active_cap,
                        &mut excluded_chains,
                        &mut seen_uncommitted_targets,
                        true,
                        e,
                    )
                    .await
                    {
                        Ok(RedirectRecoveryOutcome::Committed(resp)) => {
                            drain_unfenced_if_direct_sdk(router.transport(), &data).await?;
                            return Ok(resp);
                        }
                        Ok(RedirectRecoveryOutcome::Retry(err)) => {
                            last_err = err;
                            force_refresh = true;
                        }
                        Err(err) => {
                            let _ = drain_unfenced_if_direct_sdk(router.transport(), &data).await;
                            return Err(err);
                        }
                    }
                }
                Err(e) => {
                    let _ = drain_unfenced_if_direct_sdk(router.transport(), &data).await;
                    return Err(e);
                }
            }
        }

        let _ = drain_unfenced_if_direct_sdk(router.transport(), &data).await;
        Err(last_err)
    })
    .await
}

#[allow(clippy::too_many_arguments)]
async fn send_chunk_write_dma(
    router: &Arc<RouterCache>,
    chain_id: ChainId,
    chain_epoch: zulufs_common::ChainEpoch,
    head_ep: &EndpointAddr,
    chunk_id: ChunkId,
    offset: u32,
    data: ExternalRmaSlice,
    truncate_seq: u32,
    min_valid_truncate_seq: u32,
    write_cap: Option<WriteCapToken>,
) -> Result<StorageWriteChunkResp> {
    let transport = router.transport();
    record_active_peer(head_ep);

    if data.len() <= TINY_KV_MAX_BYTES {
        let inline = data.to_vec_volatile();
        let req = StorageWriteChunkReq {
            chain_id,
            chain_epoch,
            chunk_id,
            offset,
            len: inline.len() as u32,
            truncate_seq,
            min_valid_truncate_seq,
            commit_immediately: true,
            stream_id: 0,
            stream_base_offset: None,
            checksums: compute_wire_write_checksums(offset, &inline),
            inline_data: Some(inline),
            rma_window: None,
        };
        let payload = encode_write_payload(write_cap, &req)?;
        let hdr = write_frame_header(
            RpcOpCode::StorageWriteChunk,
            chain_id,
            chain_epoch,
            write_cap.is_some(),
        );
        let resp_bytes = transport.call_rpc(head_ep, hdr, payload).await?;
        return zulufs_common::decode_compact(&resp_bytes);
    }

    if data.len() <= SUBBLOCK_SIZE_BYTES {
        let len = data.len() as u32;
        let checksums = compute_wire_write_checksums_external(offset, &data, data.len())?;
        let hdr = write_frame_header(
            RpcOpCode::StorageWriteChunk,
            chain_id,
            chain_epoch,
            write_cap.is_some(),
        );
        let (resp_bytes, _owner) = transport
            .call_rpc_with_rma(
                head_ep,
                hdr,
                RmaBufferOwner::ExternalReadOnly(data),
                len,
                |desc| {
                    let req = StorageWriteChunkReq {
                        chain_id,
                        chain_epoch,
                        chunk_id,
                        offset,
                        len,
                        truncate_seq,
                        min_valid_truncate_seq,
                        commit_immediately: true,
                        stream_id: 0,
                        stream_base_offset: None,
                        checksums: checksums.clone(),
                        inline_data: None,
                        rma_window: Some(desc),
                    };
                    encode_write_payload(write_cap, &req)
                },
            )
            .await?;
        return zulufs_common::decode_compact(&resp_bytes);
    }

    let stream_id = NEXT_STREAM_ID.fetch_add(1, Ordering::Relaxed);
    let total = data.len();
    let mut sent = 0usize;
    let mut final_resp = None;
    while sent < total {
        let step = (total - sent).min(SUBBLOCK_SIZE_BYTES);
        let is_last = sent + step == total;
        let sub = data.subslice(sent, step)?;
        let sub_off = offset + sent as u32;
        let checksums = compute_wire_write_checksums_external(sub_off, &sub, step)?;
        let hdr = write_frame_header(
            RpcOpCode::StorageStreamSubblock,
            chain_id,
            chain_epoch,
            write_cap.is_some(),
        );
        let (resp_bytes, _owner) = transport
            .call_rpc_with_rma(
                head_ep,
                hdr,
                RmaBufferOwner::ExternalReadOnly(sub),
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
                    encode_write_payload(write_cap, &req)
                },
            )
            .await?;
        if is_last {
            final_resp = Some(zulufs_common::decode_compact::<StorageWriteChunkResp>(
                &resp_bytes,
            )?);
        }
        sent += step;
    }
    final_resp.ok_or_else(|| ZulufsError::Codec("missing final StorageStreamSubblock resp".into()))
}

/// Zero-copy DMA chunk read landing directly into `dst` (`/dev/shm` Read slab) on the primary path.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_chunk_into_dma_with_refresh(
    router: &Arc<RouterCache>,
    pool: &Arc<AlignedBufferPool>,
    attr: &InodeAttr,
    fence: &InodeTruncateFence,
    chunk_idx: u32,
    offset: u32,
    dst: ExternalRmaSlice,
) -> Result<DmaReadOutcome> {
    let chunk_id = ChunkId::new(attr.inode_id, chunk_idx);
    let min_seq = fence.min_valid_truncate_seq(chunk_idx);
    let mut force_refresh = false;
    let mut last_err = ZulufsError::StaleChainEpoch {
        expected: zulufs_common::ChainEpoch(0),
        actual: zulufs_common::ChainEpoch(0),
    };

    for attempt in 0..4 {
        let (chain_entry, _head_ep, refreshed_fence) = router
            .resolve_chunk_target(attr, chunk_idx, force_refresh)
            .await?;
        let eff_min_seq = refreshed_fence
            .as_ref()
            .map_or(min_seq, |f| f.min_valid_truncate_seq(chunk_idx));
        let ct = router.chain_table();
        let res = if attempt == 0 && !dst.has_unfenced_peers() {
            router
                .hedged_reader()
                .read_chunk_hedged_into_dma(
                    router.transport(),
                    pool,
                    &ct,
                    &chain_entry,
                    chunk_id,
                    offset,
                    dst.clone(),
                    eff_min_seq,
                )
                .await
        } else {
            // Retries after a prior attempt touched `dst` stage cleanly into `AlignedBufferPool`
            // so late DMA from attempt 0 can never race with retry bytes!
            router
                .hedged_reader()
                .read_chunk_hedged(
                    router.transport(),
                    pool,
                    &ct,
                    &chain_entry,
                    chunk_id,
                    offset,
                    dst.len() as u32,
                    eff_min_seq,
                )
                .await
                .map(DmaReadOutcome::FallbackBytes)
        };
        match res {
            Ok(outcome) => return Ok(outcome),
            Err(ZulufsError::ChunkNotFound(_)) => {
                // On `attempt > 0` or whenever a hedged secondary won while the primary DMA task
                // was detached (`dst.has_unfenced_peers()`), NEVER return `DirectInPlace(0)`,
                // which would trigger `libc::EBUSY` or bypass Read-slab quarantine in `UsrbioDaemon`!
                return Ok(if attempt == 0 && !dst.has_unfenced_peers() {
                    DmaReadOutcome::DirectInPlace(0)
                } else {
                    DmaReadOutcome::FallbackBytes(Vec::new())
                });
            }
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

#[allow(clippy::too_many_arguments)]
async fn authorize_chunk_redirect_or_legacy(
    router: &Arc<RouterCache>,
    chunk_id: ChunkId,
    old_chain_id: ChainId,
    new_chain_id: ChainId,
    observed_truncate_seq: u32,
    min_write_end: Option<u64>,
    fallback_write_cap: Option<WriteCapToken>,
) -> Result<Option<WriteCapToken>> {
    let req = zulufs_common::AuthorizeChunkRedirectReq {
        chunk_id,
        old_chain_id,
        new_chain_id,
        observed_truncate_seq,
        min_write_end,
    };
    for busy_try in 0..40u8 {
        match router
            .call_meta_shard::<_, zulufs_common::AuthorizeChunkRedirectResp>(
                chunk_id.inode_id.home_shard(),
                RpcOpCode::NsAuthorizeChunkRedirect,
                true,
                &req,
            )
            .await
        {
            Ok(resp) => return Ok(Some(resp.write_cap)),
            Err(ZulufsError::Busy(ref msg))
                if (msg.contains("write capability revocation")
                    || msg.contains("expired redirect candidate"))
                    && busy_try < 39 =>
            {
                let delay_ms = (15 + u64::from(busy_try) * 5).min(100);
                tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
            }
            Err(ref e) if SessionAgent::is_unsupported_meta_opcode_error(e) => {
                return Ok(fallback_write_cap);
            }
            Err(e) => return Err(e),
        }
    }
    Err(ZulufsError::Busy(
        "authorize_chunk_redirect exceeded write capability revocation retries".into(),
    ))
}

/// Executes unified server-driven destination-`Head` cross-chain redirect (`CraqHydrateRedirect`
/// `0x050F`): `freeze_only` -> `NsAuthorizeChunkRedirect` -> destination-`Head` hydrate+splice ->
/// CAS `NsRecordChunkStripeOverride` (with `observed_truncate_seq` fence & orphan cleanup on conflict)
/// -> synchronous tombstone of ALL surviving `old_chain.members` -> resilient continuation write
/// for `> 2 MiB` remainder!
#[allow(clippy::too_many_arguments)]
async fn execute_server_driven_redirect(
    router: &Arc<RouterCache>,
    session: &Arc<SessionAgent>,
    pool: &Arc<AlignedBufferPool>,
    attr: &mut InodeAttr,
    fence: &mut InodeTruncateFence,
    old_entry: &zulufs_common::ChainEntry,
    old_head_ep: &EndpointAddr,
    chunk_id: ChunkId,
    offset: u32,
    data: &[u8],
    min_valid_truncate_seq: u32,
    write_cap: Option<WriteCapToken>,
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
            write_cap,
        )
        .await?;
    }

    let _ = router.refresh_chain_table().await;
    // First hop hydrates existing bytes from `old_head_ep` + splices up to `2 MiB` patch atomically!
    let first_len = data.len().min(SUBBLOCK_SIZE_BYTES);
    let first_patch = &data[..first_len];
    let first_write_end = u64::from(chunk_id.chunk_index)
        .saturating_mul(zulufs_common::CHUNK_SIZE_BYTES as u64)
        .saturating_add(u64::from(offset))
        .saturating_add(first_len as u64);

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
        let redirect_cap = match authorize_chunk_redirect_or_legacy(
            router,
            chunk_id,
            old_chain,
            new_chain,
            attr.truncate_seq,
            Some(first_write_end),
            write_cap,
        )
        .await
        {
            Ok(cap) => cap,
            Err(ZulufsError::ChunkRedirectedRefreshMeta {
                new_chain_id: Some(actual_chain),
                ..
            }) => {
                router.record_override_local(chunk_id, actual_chain);
                session.invalidate_chunk_write_cap(chunk_id);
                return Ok(None);
            }
            Err(ZulufsError::NoSpaceSoftWatermark { .. }) => {
                excluded_chains.push(new_chain);
                continue;
            }
            Err(e) => return Err(e),
        };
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
            redirect_cap,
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

    let Some((new_chain, _new_entry, _new_ep, mut write_resp)) = hydrated else {
        return Ok(None);
    };

    // CAS commit `NsRecordChunkStripeOverride` fenced by `observed_truncate_seq` (`P0-4`, `P1-1`).
    // Meta synchronously executes `StoragePeer`-authenticated `RedirectedTombstone` on `old_chain`
    // upon commit (with durable `DeferredReclaimTask::TombstoneRedirected` fallback), and cleans
    // up any orphaned chunk on `new_chain` if we lose a concurrent redirect or truncate race.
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
            router.record_override_local(chunk_id, actual_chain);
            return Ok(None);
        }
        Err(e @ ZulufsError::StaleTruncateSeq { .. }) => {
            return Err(e);
        }
        Err(e) => return Err(e),
    }

    attr.has_stripe_overrides = true;
    router.record_override_local(chunk_id, new_chain);
    session.invalidate_chunk_write_cap(chunk_id);

    // If the original write exceeded `2 MiB`, write the remaining bytes onto `new_chain` via the
    // resilient fallback path so epoch changes / ENOSPC on `new_chain` are handled cleanly (`P1-7`)!
    if data.len() > first_len {
        write_resp = Box::pin(write_chunk_with_enospc_fallback(
            router,
            session,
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
    write_cap: Option<WriteCapToken>,
) -> Result<CraqHydrateRedirectResp> {
    record_active_peer(new_head_ep);
    let checksums = compute_wire_write_checksums(patch_offset, patch_data);
    let hdr = write_frame_header(
        RpcOpCode::CraqHydrateRedirect,
        new_chain_id,
        new_chain_epoch,
        write_cap.is_some(),
    );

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
        let payload = encode_write_payload(write_cap, &req)?;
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
                    encode_write_payload(write_cap, &req)
                },
            )
            .await?;
        bytes
    };

    zulufs_common::decode_compact(&resp_bytes)
}

#[allow(clippy::too_many_arguments)]
async fn send_tombstone(
    router: &Arc<RouterCache>,
    chain_id: ChainId,
    chain_epoch: zulufs_common::ChainEpoch,
    head_ep: &EndpointAddr,
    chunk_id: ChunkId,
    new_chain_id: ChainId,
    freeze_only: bool,
    write_cap: Option<WriteCapToken>,
) -> Result<()> {
    record_active_peer(head_ep);
    let req = StorageTombstoneRedirectedReq {
        chain_id,
        chain_epoch,
        chunk_id,
        new_chain_id,
        freeze_only,
    };
    let payload = encode_write_payload(write_cap, &req)?;
    let hdr = write_frame_header(
        RpcOpCode::StorageTombstoneRedirected,
        chain_id,
        chain_epoch,
        write_cap.is_some(),
    );
    let _ = router.transport().call_rpc(head_ep, hdr, payload).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use zulufs_transport::{
        DualModeConfig, SimulatedRdmaBackend, TcpTransport, UnregisteredExternalRegion,
    };

    #[tokio::test]
    async fn drain_unfenced_if_direct_sdk_clears_drained_tokens_and_preserves_usrbio_quarantine() {
        let tcp = TcpTransport::new();
        let cfg = DualModeConfig::default();
        let sim_rdma = SimulatedRdmaBackend::new(Arc::clone(&tcp), cfg.rdma_rpc_timeout);
        let transport = DualModeTransport::with_rma(tcp, sim_rdma.clone(), cfg);

        let backing = Arc::new(parking_lot::Mutex::new(vec![0u8; 4096]));
        let ptr = backing.lock().as_mut_ptr();
        // SAFETY: `backing` stays alive for the test duration.
        let region = unsafe {
            UnregisteredExternalRegion::new(
                ptr,
                4096,
                Arc::clone(&backing) as Arc<dyn std::any::Any + Send + Sync>,
            )
        };
        let slice = ExternalRmaSlice::new(region, 0, 4096, None).unwrap();
        let ep = EndpointAddr::from("127.0.0.1:49991");
        let _tok = slice.record_unfenced_peer(ep.clone());
        assert!(slice.has_unfenced_peers());

        // 1. With USRBIO peer/detached recorders installed, `drain_unfenced_if_direct_sdk`
        //    delegates to the daemon's quarantine queue and leaves `slice.has_unfenced_peers()`
        //    set until the daemon fences & recycles the slab!
        let recorded = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let rec_c = Arc::clone(&recorded);
        with_peer_recorder(
            Arc::new(|_| {}),
            with_detached_dma_recorder(
                Arc::new(move |p| rec_c.lock().push(p.clone())),
                drain_unfenced_if_direct_sdk(&transport, &slice),
            ),
        )
        .await
        .expect("usrbio recorder path succeeds");
        assert_eq!(recorded.lock().as_slice(), std::slice::from_ref(&ep));
        assert!(slice.has_unfenced_peers());
        assert_eq!(sim_rdma.total_fences(), 0);

        // 2. Direct SDK caller (no USRBIO recorder): drains QP inline and clears drained tokens
        //    so the caller's registered buffer is reusable cleanly!
        drain_unfenced_if_direct_sdk(&transport, &slice)
            .await
            .expect("direct SDK inline drain succeeds");
        assert!(!slice.has_unfenced_peers());
        assert_eq!(sim_rdma.total_fences(), 1);
    }

    #[tokio::test]
    async fn hedged_dma_aborts_stalled_primary_and_handles_sparse_chunk_not_found() {
        use std::pin::Pin;
        use std::sync::atomic::AtomicBool;
        use std::time::Duration;
        use zulufs_common::{
            AllocView, ChainEntry, ChainEpoch, ChainTable, ChunkAllocMap, DurabilityPolicy,
            FileType, HostId, RackId, SliceSeq, SlotTier, StorageReadChunkReq,
            StorageReadChunkResp, StripeSeed, TargetId, TargetInfo,
        };
        use zulufs_io::BufferPoolConfig;
        use zulufs_transport::{RmaWriteSource, RpcContext, RpcHandler};

        use crate::hedged_reader::{HedgedReader, HedgedReaderConfig};

        struct StallingPrimaryHandler {
            release: Arc<tokio::sync::Notify>,
            late_rma_rejected: Arc<AtomicBool>,
        }

        impl RpcHandler for StallingPrimaryHandler {
            fn handle_rpc(
                &self,
                ctx: RpcContext,
                payload: Bytes,
            ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
                Box::pin(async move {
                    if RpcOpCode::from_u16(ctx.header.op_code) != Some(RpcOpCode::StorageReadChunk)
                    {
                        return Err(ZulufsError::InvalidArgument("unexpected op".into()));
                    }
                    let req: StorageReadChunkReq = zulufs_common::decode_compact(&payload)?;
                    self.release.notified().await;
                    let poison = vec![0xDEu8; req.len as usize];
                    let cs = compute_wire_write_checksums(req.offset, &poison);
                    if let Some(win) = req.rma_window {
                        let rma_res = ctx
                            .rma
                            .rma_write_to_remote(
                                ctx.peer_instance_id,
                                win,
                                0,
                                RmaWriteSource::Inline(Bytes::from(poison)),
                            )
                            .await;
                        if rma_res.is_err() {
                            self.late_rma_rejected.store(true, Ordering::Release);
                        }
                        rma_res?;
                        let resp = StorageReadChunkResp {
                            chunk_id: req.chunk_id,
                            committed_version: ChunkVersion::new(ChainEpoch(1), SliceSeq(1)),
                            tier: SlotTier::TinyKv,
                            logical_byte_len: req.len,
                            bytes_read: req.len,
                            inline_data: None,
                            checksums: Some(cs),
                        };
                        Ok(zulufs_common::encode_compact_bytes(&resp).unwrap())
                    } else {
                        let resp = StorageReadChunkResp {
                            chunk_id: req.chunk_id,
                            committed_version: ChunkVersion::new(ChainEpoch(1), SliceSeq(1)),
                            tier: SlotTier::TinyKv,
                            logical_byte_len: req.len,
                            bytes_read: req.len,
                            inline_data: Some(poison),
                            checksums: Some(cs),
                        };
                        Ok(zulufs_common::encode_compact_bytes(&resp).unwrap())
                    }
                })
            }
        }

        struct FastSecondaryHandler {
            return_not_found: Arc<AtomicBool>,
        }

        impl RpcHandler for FastSecondaryHandler {
            fn handle_rpc(
                &self,
                ctx: RpcContext,
                payload: Bytes,
            ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
                Box::pin(async move {
                    if RpcOpCode::from_u16(ctx.header.op_code) != Some(RpcOpCode::StorageReadChunk)
                    {
                        return Err(ZulufsError::InvalidArgument("unexpected op".into()));
                    }
                    let req: StorageReadChunkReq = zulufs_common::decode_compact(&payload)?;
                    if self.return_not_found.load(Ordering::Acquire) {
                        return Err(ZulufsError::ChunkNotFound(req.chunk_id));
                    }
                    let good = vec![0x42u8; req.len as usize];
                    let cs = compute_wire_write_checksums(req.offset, &good);
                    if let Some(win) = req.rma_window {
                        ctx.rma
                            .rma_write_to_remote(
                                ctx.peer_instance_id,
                                win,
                                0,
                                RmaWriteSource::Inline(Bytes::from(good)),
                            )
                            .await?;
                        let resp = StorageReadChunkResp {
                            chunk_id: req.chunk_id,
                            committed_version: ChunkVersion::new(ChainEpoch(1), SliceSeq(1)),
                            tier: SlotTier::TinyKv,
                            logical_byte_len: req.len,
                            bytes_read: req.len,
                            inline_data: None,
                            checksums: Some(cs),
                        };
                        Ok(zulufs_common::encode_compact_bytes(&resp).unwrap())
                    } else {
                        let resp = StorageReadChunkResp {
                            chunk_id: req.chunk_id,
                            committed_version: ChunkVersion::new(ChainEpoch(1), SliceSeq(1)),
                            tier: SlotTier::TinyKv,
                            logical_byte_len: req.len,
                            bytes_read: req.len,
                            inline_data: Some(good),
                            checksums: Some(cs),
                        };
                        Ok(zulufs_common::encode_compact_bytes(&resp).unwrap())
                    }
                })
            }
        }

        let release_primary = Arc::new(tokio::sync::Notify::new());
        let late_rma_rejected = Arc::new(AtomicBool::new(false));
        let return_not_found = Arc::new(AtomicBool::new(false));

        let primary_srv_tcp = TcpTransport::new();
        let p_ep = primary_srv_tcp
            .bind_and_serve(
                "127.0.0.1:0",
                Arc::new(StallingPrimaryHandler {
                    release: Arc::clone(&release_primary),
                    late_rma_rejected: Arc::clone(&late_rma_rejected),
                }),
                None,
            )
            .await
            .unwrap();

        let secondary_srv_tcp = TcpTransport::new();
        let h_ep = secondary_srv_tcp
            .bind_and_serve(
                "127.0.0.1:0",
                Arc::new(FastSecondaryHandler {
                    return_not_found: Arc::clone(&return_not_found),
                }),
                None,
            )
            .await
            .unwrap();

        let client_tcp = TcpTransport::new();
        let cfg = DualModeConfig::default();
        let sim_rdma = SimulatedRdmaBackend::new(Arc::clone(&client_tcp), cfg.rdma_rpc_timeout);
        let transport = DualModeTransport::with_rma(client_tcp, sim_rdma, cfg);
        let pool = Arc::new(AlignedBufferPool::new(BufferPoolConfig::default()).unwrap());

        let mut ct = ChainTable {
            table_epoch: 1,
            ..ChainTable::default()
        };
        ct.targets.insert(
            TargetId(1),
            TargetInfo {
                target_id: TargetId(1),
                host_id: HostId(1),
                rack_id: RackId(1),
                endpoint: p_ep.as_str().to_owned(),
                state: zulufs_common::TargetState::HealthyActive,
                capacity_bytes: 1_000_000,
                free_bytes: 900_000,
                boot_instance_id: 1,
            },
        );
        ct.targets.insert(
            TargetId(2),
            TargetInfo {
                target_id: TargetId(2),
                host_id: HostId(2),
                rack_id: RackId(2),
                endpoint: h_ep.as_str().to_owned(),
                state: zulufs_common::TargetState::HealthyActive,
                capacity_bytes: 1_000_000,
                free_bytes: 900_000,
                boot_instance_id: 2,
            },
        );
        ct.chains.insert(
            ChainId(1),
            ChainEntry {
                chain_id: ChainId(1),
                chain_epoch: ChainEpoch(1),
                members: vec![TargetId(1), TargetId(2)],
                tail_learner: None,
                read_only_degraded: false,
                last_serving: vec![TargetId(1), TargetId(2)],
            },
        );
        let alloc_view = AllocView {
            alloc_view_id: 1,
            slots: Box::new([ChainId(1); 2048]),
        };

        let ino = InodeId::new(zulufs_common::HomeShardId(0), 777).unwrap();
        let mut alloc_map = ChunkAllocMap::default();
        alloc_map.mark_allocated(0);
        let attr = InodeAttr {
            inode_id: ino,
            file_type: FileType::Regular,
            mode: 0o644,
            uid: 0,
            gid: 0,
            nlink: 1,
            size: 256 * 1024,
            atime_ns: 0,
            mtime_ns: 0,
            ctime_ns: 0,
            durability: DurabilityPolicy::DurableCraq3,
            data_generation: 1,
            truncate_seq: 0,
            pending_zero_offset: None,
            stripe_seed: StripeSeed {
                alloc_view_id: 1,
                stripe_width: 1,
                flags: 0,
                seed: 1,
            },
            has_stripe_overrides: false,
            symlink_target: None,
            quota_root_ino: None,
            alloc_map,
        };
        let fence = InodeTruncateFence::default();

        // Helper running `read_chunk_into_dma_with_refresh` with USRBIO recorders + barrier tracking.
        // Uses a fresh `HedgedReader` (`rr_cursor = 0`) per case so `p_ep` (`TargetId(1)`) is
        // deterministically picked as primary and `h_ep` (`TargetId(2)`) as hedged secondary.
        let run_case = |len: usize, sentinel: u8, recycled_fill: u8| {
            let transport = Arc::clone(&transport);
            let ct = ct.clone();
            let alloc_view = alloc_view.clone();
            let pool = Arc::clone(&pool);
            let attr = attr.clone();
            let fence = fence.clone();
            let p_ep = p_ep.clone();
            let release_primary = Arc::clone(&release_primary);
            async move {
                let hedged_reader = HedgedReader::new(HedgedReaderConfig {
                    min_hedge_delay: Duration::from_millis(15),
                    max_hedge_delay: Duration::from_millis(25),
                    token_refill_reads: 1,
                    token_max_burst: 16,
                });
                let router =
                    RouterCache::for_test_with_topology(transport, hedged_reader, ct, alloc_view);
                let backing = Arc::new(parking_lot::Mutex::new(vec![sentinel; len]));
                let ptr = backing.lock().as_mut_ptr();
                // SAFETY: `backing` remains allocated for the entire test case.
                let region = unsafe {
                    UnregisteredExternalRegion::new(
                        ptr,
                        len,
                        Arc::clone(&backing) as Arc<dyn std::any::Any + Send + Sync>,
                    )
                };
                let dst = ExternalRmaSlice::new(region, 0, len, None).unwrap();
                let detached = Arc::new(parking_lot::Mutex::new(Vec::<EndpointAddr>::new()));
                let detached_c = Arc::clone(&detached);
                let barriers = Arc::new(parking_lot::Mutex::new(Vec::<
                    tokio::sync::watch::Receiver<bool>,
                >::new()));
                let barriers_c = Arc::clone(&barriers);

                let outcome = with_dma_barrier_registrar(
                    Arc::new(move |rx| barriers_c.lock().push(rx)),
                    with_peer_recorder(
                        Arc::new(|_| {}),
                        with_detached_dma_recorder(
                            Arc::new(move |ep| detached_c.lock().push(ep.clone())),
                            read_chunk_into_dma_with_refresh(
                                &router,
                                &pool,
                                &attr,
                                &fence,
                                0,
                                0,
                                dst.clone(),
                            ),
                        ),
                    ),
                )
                .await
                .expect("hedged DMA read must succeed without error");

                assert!(
                    dst.has_unfenced_peers(),
                    "stalled primary must be recorded as unfenced on dst"
                );
                assert!(
                    detached.lock().contains(&p_ep),
                    "detached DMA recorder must capture stalled primary {p_ep:?}"
                );
                let registered_barriers = barriers.lock().clone();
                assert!(
                    !registered_barriers.is_empty(),
                    "read_chunk_hedged_into_dma must register a DMA-stopped barrier"
                );
                for rx in &registered_barriers {
                    assert!(
                        *rx.borrow(),
                        "aborted primary DMA task must already be stopped before returning"
                    );
                }

                // Simulate slab reuse after fence and release the stalled primary server: the
                // aborted primary task MUST NOT write poison `0xDE` into the recycled slab!
                backing.lock().fill(recycled_fill);
                release_primary.notify_waiters();
                tokio::time::sleep(Duration::from_millis(50)).await;
                assert!(
                    backing.lock().iter().all(|&b| b == recycled_fill),
                    "aborted primary DMA task corrupted recycled /dev/shm slab!"
                );
                outcome
            }
        };

        // (a1) <= 64 KiB inline path: secondary wins with FallbackBytes; aborted primary cannot
        //      overwrite recycled slab via late inline write!
        let out_inline = run_case(32 * 1024, 0x11, 0x99).await;
        assert_eq!(
            out_inline,
            DmaReadOutcome::FallbackBytes(vec![0x42; 32 * 1024])
        );

        // (a2) > 64 KiB RMA path: secondary wins with FallbackBytes; aborted primary's
        //      ExportCancelGuard revokes the window before late server RMA write arrives!
        late_rma_rejected.store(false, Ordering::Release);
        let out_rma = run_case(128 * 1024, 0x22, 0x88).await;
        assert_eq!(
            out_rma,
            DmaReadOutcome::FallbackBytes(vec![0x42; 128 * 1024])
        );
        assert!(
            late_rma_rejected.load(Ordering::Acquire),
            "revoked RMA window must reject late server RMA write after primary abort"
        );

        // (b) Sparse ChunkNotFound on hedged secondary MUST return `FallbackBytes(Vec::new())`
        //     (NEVER `DirectInPlace(0)`, which would trigger spurious `EBUSY` in `UsrbioDaemon`!).
        return_not_found.store(true, Ordering::Release);
        let out_sparse_inline = run_case(32 * 1024, 0x33, 0x77).await;
        assert_eq!(out_sparse_inline, DmaReadOutcome::FallbackBytes(Vec::new()));

        let out_sparse_rma = run_case(128 * 1024, 0x44, 0x66).await;
        assert_eq!(out_sparse_rma, DmaReadOutcome::FallbackBytes(Vec::new()));

        // (c) Outer cancellation (`tokio::time::timeout` / `EPOLLHUP`) while stalled primary is
        //     in-flight MUST trigger `DetachedPrimaryDmaGuard::drop`, abort the primary task,
        //     resolve every registered DMA barrier to `Ok(true)`, revoke the RMA window, and
        //     prevent late server RMA writes from corrupting the recycled `/dev/shm` slab.
        {
            late_rma_rejected.store(false, Ordering::Release);
            let len = 128 * 1024;
            let hedged_reader = HedgedReader::new(HedgedReaderConfig {
                min_hedge_delay: Duration::from_secs(5),
                max_hedge_delay: Duration::from_secs(5),
                token_refill_reads: 1,
                token_max_burst: 16,
            });
            let router = RouterCache::for_test_with_topology(
                Arc::clone(&transport),
                hedged_reader,
                ct.clone(),
                alloc_view.clone(),
            );
            let backing = Arc::new(parking_lot::Mutex::new(vec![0x55u8; len]));
            let ptr = backing.lock().as_mut_ptr();
            // SAFETY: `backing` remains allocated for the entire cancellation sub-case.
            let region = unsafe {
                UnregisteredExternalRegion::new(
                    ptr,
                    len,
                    Arc::clone(&backing) as Arc<dyn std::any::Any + Send + Sync>,
                )
            };
            let dst = ExternalRmaSlice::new(region, 0, len, None).unwrap();
            let detached = Arc::new(parking_lot::Mutex::new(Vec::<EndpointAddr>::new()));
            let detached_c = Arc::clone(&detached);
            let barriers = Arc::new(parking_lot::Mutex::new(Vec::<
                tokio::sync::watch::Receiver<bool>,
            >::new()));
            let barriers_c = Arc::clone(&barriers);

            let timed_out = tokio::time::timeout(
                Duration::from_millis(25),
                with_dma_barrier_registrar(
                    Arc::new(move |rx| barriers_c.lock().push(rx)),
                    with_peer_recorder(
                        Arc::new(|_| {}),
                        with_detached_dma_recorder(
                            Arc::new(move |ep| detached_c.lock().push(ep.clone())),
                            read_chunk_into_dma_with_refresh(
                                &router,
                                &pool,
                                &attr,
                                &fence,
                                0,
                                0,
                                dst.clone(),
                            ),
                        ),
                    ),
                ),
            )
            .await;
            assert!(
                timed_out.is_err(),
                "outer timeout must cancel stalled DMA read"
            );

            let registered_barriers = barriers.lock().clone();
            assert!(
                !registered_barriers.is_empty(),
                "in-flight stalled DMA read must register a DMA-stopped barrier"
            );
            assert!(
                dst.has_unfenced_peers(),
                "cancelled primary DMA read must record unfenced peer on dst"
            );
            assert!(
                detached.lock().contains(&p_ep),
                "cancelled primary DMA read must record detached peer"
            );
            for mut rx in registered_barriers {
                let stopped =
                    tokio::time::timeout(Duration::from_secs(2), rx.wait_for(|&done| done))
                        .await
                        .expect("DMA-stopped barrier must resolve promptly after outer cancel")
                        .expect(
                            "DMA-stopped barrier must resolve to Ok(true), never dropped false",
                        );
                assert!(*stopped);
            }

            backing.lock().fill(0xAA);
            release_primary.notify_waiters();
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(
                backing.lock().iter().all(|&b| b == 0xAA),
                "outer-cancelled primary DMA task corrupted recycled /dev/shm slab!"
            );
            assert!(
                late_rma_rejected.load(Ordering::Acquire),
                "revoked RMA window must reject late server RMA write after outer cancel"
            );
        }

        // (d) Deterministic unpolled-primary abort: poll `read_chunk_hedged_into_dma` once on
        //     this current-thread runtime (spawning `primary_handle` without polling it) and
        //     immediately drop it. The barrier MUST still resolve to `Ok(true)` (never `Err` /
        //     `false`) because `DmaStoppedSignal` wraps `dma_done_tx` before `tokio::spawn`.
        {
            let len = 32 * 1024;
            let hedged_reader = HedgedReader::new(HedgedReaderConfig {
                min_hedge_delay: Duration::from_secs(5),
                max_hedge_delay: Duration::from_secs(5),
                token_refill_reads: 1,
                token_max_burst: 16,
            });
            let chain_entry = ct.chains.get(&ChainId(1)).unwrap().clone();
            let backing = Arc::new(parking_lot::Mutex::new(vec![0x33u8; len]));
            let ptr = backing.lock().as_mut_ptr();
            // SAFETY: `backing` remains allocated for the entire unpolled-abort sub-case.
            let region = unsafe {
                UnregisteredExternalRegion::new(
                    ptr,
                    len,
                    Arc::clone(&backing) as Arc<dyn std::any::Any + Send + Sync>,
                )
            };
            let dst = ExternalRmaSlice::new(region, 0, len, None).unwrap();
            let barriers = Arc::new(parking_lot::Mutex::new(Vec::<
                tokio::sync::watch::Receiver<bool>,
            >::new()));
            let barriers_c = Arc::clone(&barriers);
            {
                let mut fut = std::pin::pin!(with_dma_barrier_registrar(
                    Arc::new(move |rx| barriers_c.lock().push(rx)),
                    hedged_reader.read_chunk_hedged_into_dma(
                        &transport,
                        &pool,
                        &ct,
                        &chain_entry,
                        ChunkId::new(ino, 0),
                        0,
                        dst.clone(),
                        0,
                    ),
                ));
                let waker = std::task::Waker::noop();
                let mut cx = std::task::Context::from_waker(waker);
                assert!(fut.as_mut().poll(&mut cx).is_pending());
                // Drop `fut` immediately before yielding -> aborts unpolled `primary_handle`!
            }
            let registered_barriers = barriers.lock().clone();
            assert_eq!(registered_barriers.len(), 1);
            assert!(dst.has_unfenced_peers());
            for mut rx in registered_barriers {
                let stopped =
                    tokio::time::timeout(Duration::from_secs(2), rx.wait_for(|&done| done))
                        .await
                        .expect("unpolled primary abort barrier must resolve promptly")
                        .expect("unpolled primary abort barrier must resolve to Ok(true)");
                assert!(*stopped);
            }
        }
    }
}
