//! Data-plane file I/O helpers (`pwrite`, `pread`, `ExclusiveBuffered` `<= 64 KiB` coalescing,
//! bounded `<= 2 MiB` sliding-window RMA with client-originated `4 KiB` `CRC32C` vectors,
//! `pending_zero_offset` drain & read zero-masking, `StaleTruncateSeq` refresh-and-retry,
//! and ordered partial-chunk `NoSpaceSoftWatermark` freeze -> hydrate -> override -> tombstone).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use zulufs_common::{
    CHUNK_SIZE_BYTES, CRC_BLOCK_SIZE_BYTES, ChainId, ChunkId, ChunkVersion, DrainPendingZeroReq,
    GetattrReq, GetattrResp, InodeAttr, InodeId, InodeTruncateFence, RecordChunkStripeOverrideReq,
    ReserveChunksReq, ReserveChunksResp, Result, RpcOpCode, SUBBLOCK_SIZE_BYTES,
    StorageReadChunkReq, StorageReadChunkResp, StorageTombstoneRedirectedReq, StorageWriteChunkReq,
    StorageWriteChunkResp, TINY_KV_MAX_BYTES, WIRE_FLAG_MUTATING, WireFrameHeader,
    WireWriteChecksums, WriteBufferMode, ZulufsError, crc32c_block_4k, crc32c_exact,
};
use zulufs_io::{AlignedBufferPool, BufClass, HopChannel};
use zulufs_transport::RmaBufferOwner;

use crate::router_cache::RouterCache;
use crate::session_agent::SessionAgent;

static NEXT_STREAM_ID: AtomicU64 = AtomicU64::new(1);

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
            .call_meta(false, RpcOpCode::NsGetattr, false, &GetattrReq { inode_id })
            .await?;
        return Ok((ga.attr.size, ga.attr.truncate_seq));
    };

    if let Some(buf) = buf_opt
        && !buf.is_empty()
    {
        // Enforce `2.5 s` local write-lease self-lock before flushing buffered RAM to storage
        // (`ADR-0006` `R4 P0-1`), and preserve `st.buffered_small` until storage write commits!
        if !session.is_locally_writable() {
            return Err(ZulufsError::ClientLeaseExpired {
                session_id: session.session_id(),
            });
        }
        if fence.pending_zero_offset.is_some() {
            let _: () = router
                .call_meta(
                    false,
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
                .call_meta(
                    false,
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
    let chunk_id = ChunkId::new(attr.inode_id, chunk_idx);
    let mut force_refresh = false;
    let mut excluded_chains: Vec<ChainId> = Vec::new();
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
                // If `force_refresh` was ALREADY true and Meta still routes to `chain_entry.chain_id`
                // while storage reports `new_chain_id: None` (`CHUNK_STATE_WRITE_FROZEN` left behind
                // by a crashed/aborted prior redirect before Step 4), resume Steps 2–5 recovery!
                if force_refresh && new_chain_id.is_none() {
                    let old_chain = chain_entry.chain_id;
                    if !excluded_chains.contains(&old_chain) {
                        excluded_chains.push(old_chain);
                    }
                    let prior = match send_chunk_read(
                        router,
                        pool,
                        old_chain,
                        chain_entry.chain_epoch,
                        &head_ep,
                        chunk_id,
                        0,
                        CHUNK_SIZE_BYTES as u32,
                        min_valid_truncate_seq,
                    )
                    .await
                    {
                        Ok(bytes) => bytes,
                        Err(ZulufsError::ChunkNotFound(_)) => Vec::new(),
                        Err(re) => return Err(re),
                    };
                    let new_end = (offset as usize).saturating_add(data.len());
                    let merged_len = prior.len().max(new_end);
                    let mut merged = vec![0u8; merged_len];
                    merged[..prior.len()].copy_from_slice(&prior);
                    merged[offset as usize..new_end].copy_from_slice(data);

                    let _ = router.refresh_chain_table().await;
                    let mut step3_ok = None;
                    for _alt_try in 0..6 {
                        let new_chain = router
                            .pick_alternate_chain(attr.stripe_seed.alloc_view_id, &excluded_chains)
                            .await?;
                        let (new_entry, new_ep) = router.lookup_chain_head(new_chain)?;
                        match send_chunk_write(
                            router,
                            pool,
                            new_chain,
                            new_entry.chain_epoch,
                            &new_ep,
                            chunk_id,
                            0,
                            &merged,
                            attr.truncate_seq,
                            min_valid_truncate_seq,
                        )
                        .await
                        {
                            Ok(wresp) => {
                                step3_ok = Some((new_chain, wresp));
                                break;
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
                            Err(we) => return Err(we),
                        }
                    }
                    let Some((new_chain, write_resp)) = step3_ok else {
                        last_err = e;
                        continue;
                    };
                    let _: () = router
                        .call_meta(
                            false,
                            RpcOpCode::NsRecordChunkStripeOverride,
                            true,
                            &RecordChunkStripeOverrideReq {
                                chunk_id,
                                old_chain_id: Some(old_chain),
                                new_chain_id: new_chain,
                            },
                        )
                        .await?;
                    attr.has_stripe_overrides = true;
                    router.record_override_local(chunk_id, new_chain);
                    let new_head = router
                        .lookup_chain_head(new_chain)
                        .ok()
                        .and_then(|(ce, _)| ce.head());
                    if chain_entry.head() != new_head {
                        let _ = send_tombstone(
                            router,
                            old_chain,
                            chain_entry.chain_epoch,
                            &head_ep,
                            chunk_id,
                            new_chain,
                            false,
                        )
                        .await;
                    }
                    return Ok(write_resp);
                }
                last_err = e;
                force_refresh = true;
                continue;
            }
            Err(e @ ZulufsError::StaleTruncateSeq { .. }) => {
                // Another client truncated this file: refresh `getattr`, drain `pending_zero_offset`
                // if active, re-reserve `chunk_idx` if `alloc_map` was trimmed, and retry cleanly!
                last_err = e;
                let ga: GetattrResp = router
                    .call_meta(
                        false,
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
                        .call_meta(
                            false,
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
                        .call_meta(
                            false,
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
                continue;
            }
            Err(ZulufsError::NoSpaceSoftWatermark { .. }) => {
                // Ordered partial-chunk ENOSPC fallback (`ADR-0011`):
                let old_chain = chain_entry.chain_id;
                if !excluded_chains.contains(&old_chain) {
                    excluded_chains.push(old_chain);
                }

                // 1. Freeze `old_chain` writes (`CHUNK_STATE_WRITE_FROZEN`: rejects writes while
                //    keeping reads allowed so Step 2 hydration succeeds!). If another writer already
                //    finalized a redirect or epoch bumped, refresh routing and retry cleanly.
                match send_tombstone(
                    router,
                    old_chain,
                    chain_entry.chain_epoch,
                    &head_ep,
                    chunk_id,
                    old_chain,
                    true,
                )
                .await
                {
                    Ok(()) => {}
                    Err(e @ ZulufsError::StaleChainEpoch { .. })
                    | Err(e @ ZulufsError::ChunkRedirectedRefreshMeta { .. }) => {
                        last_err = e;
                        force_refresh = true;
                        continue;
                    }
                    Err(e) => return Err(e),
                }

                // 2. Read existing `[0..old_len)` from `old_chain` and merge new bytes.
                let prior = match send_chunk_read(
                    router,
                    pool,
                    old_chain,
                    chain_entry.chain_epoch,
                    &head_ep,
                    chunk_id,
                    0,
                    CHUNK_SIZE_BYTES as u32,
                    min_valid_truncate_seq,
                )
                .await
                {
                    Ok(bytes) => bytes,
                    Err(ZulufsError::ChunkNotFound(_)) => Vec::new(),
                    Err(e) => return Err(e),
                };

                let new_end = (offset as usize).saturating_add(data.len());
                let merged_len = prior.len().max(new_end);
                let mut merged = vec![0u8; merged_len];
                merged[..prior.len()].copy_from_slice(&prior);
                merged[offset as usize..new_end].copy_from_slice(data);

                // 3. Refresh ChainTable, pick a writable alternate chain excluding all failed/degraded
                //    chains, and hydrate the merged chunk onto `new_chain` (retrying on stale epoch /
                //    transient transport error so `old_chain` is never stranded in `WRITE_FROZEN`).
                let _ = router.refresh_chain_table().await;
                let mut alt_written = None;
                for _alt_try in 0..6 {
                    let new_chain = router
                        .pick_alternate_chain(attr.stripe_seed.alloc_view_id, &excluded_chains)
                        .await?;
                    let (new_entry, new_ep) = router.lookup_chain_head(new_chain)?;
                    match send_chunk_write(
                        router,
                        pool,
                        new_chain,
                        new_entry.chain_epoch,
                        &new_ep,
                        chunk_id,
                        0,
                        &merged,
                        attr.truncate_seq,
                        min_valid_truncate_seq,
                    )
                    .await
                    {
                        Ok(wresp) => {
                            alt_written = Some((new_chain, wresp));
                            break;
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
                let Some((new_chain, write_resp)) = alt_written else {
                    force_refresh = true;
                    continue;
                };

                // 4. Commit ChunkStripe override on NamespaceGroup (`has_stripe_overrides = true`).
                let _: () = router
                    .call_meta(
                        false,
                        RpcOpCode::NsRecordChunkStripeOverride,
                        true,
                        &RecordChunkStripeOverrideReq {
                            chunk_id,
                            old_chain_id: Some(old_chain),
                            new_chain_id: new_chain,
                        },
                    )
                    .await?;
                attr.has_stripe_overrides = true;
                router.record_override_local(chunk_id, new_chain);

                // 5. Finalize `CHUNK_STATE_REDIRECTED_TOMBSTONE` on `old_chain` (pointing to
                //    `new_chain` and reclaiming old slots), skipping only if `old_chain` and
                //    `new_chain` share the exact same Head target.
                let new_head = router
                    .lookup_chain_head(new_chain)
                    .ok()
                    .and_then(|(e, _)| e.head());
                if chain_entry.head() != new_head {
                    let _ = send_tombstone(
                        router,
                        old_chain,
                        chain_entry.chain_epoch,
                        &head_ep,
                        chunk_id,
                        new_chain,
                        false,
                    )
                    .await;
                }

                return Ok(write_resp);
            }
            Err(e) => return Err(e),
        }
    }

    Err(last_err)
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
        let (chain_entry, head_ep, refreshed_fence) = router
            .resolve_chunk_target(attr, chunk_idx, force_refresh)
            .await?;
        let eff_min_seq = refreshed_fence
            .as_ref()
            .map_or(min_seq, |f| f.min_valid_truncate_seq(chunk_idx));
        match send_chunk_read(
            router,
            pool,
            chain_entry.chain_id,
            chain_entry.chain_epoch,
            &head_ep,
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
async fn send_chunk_read(
    router: &Arc<RouterCache>,
    pool: &Arc<AlignedBufferPool>,
    chain_id: ChainId,
    chain_epoch: zulufs_common::ChainEpoch,
    head_ep: &zulufs_transport::EndpointAddr,
    chunk_id: ChunkId,
    offset: u32,
    len: u32,
    min_valid_truncate_seq: u32,
) -> Result<Vec<u8>> {
    let transport = router.transport();
    let mut out = Vec::new();
    let mut read_off = 0u32;

    while read_off < len {
        let step = (len - read_off).min(SUBBLOCK_SIZE_BYTES as u32);
        let rbuf = pool.alloc(HopChannel::ReadStaging, BufClass::for_len(step as usize)?)?;
        let hdr = WireFrameHeader::new(
            RpcOpCode::StorageReadChunk as u16,
            0,
            0,
            chain_epoch,
            ChunkVersion::ZERO,
            0,
            0,
        )
        .with_chain_scope(chain_id, chain_epoch, true);
        let (resp_bytes, owner) = transport
            .call_rpc_with_rma(
                head_ep,
                hdr,
                RmaBufferOwner::WriteOnly(rbuf),
                step,
                |desc| {
                    let req = StorageReadChunkReq {
                        chain_id,
                        chain_epoch,
                        chunk_id,
                        offset: offset + read_off,
                        len: step,
                        min_valid_truncate_seq,
                        rma_window: Some(desc),
                    };
                    serde_json::to_vec(&req)
                        .map(Bytes::from)
                        .map_err(|e| ZulufsError::Codec(e.to_string()))
                },
            )
            .await?;
        let resp: StorageReadChunkResp =
            serde_json::from_slice(&resp_bytes).map_err(|e| ZulufsError::Codec(e.to_string()))?;
        let got = resp.bytes_read as usize;
        if got > 0 {
            match owner {
                RmaBufferOwner::WriteOnly(b) => out.extend_from_slice(&b[..got]),
                RmaBufferOwner::ReadOnly(_) => unreachable!("allocated WriteOnly"),
            }
        }
        if (got as u32) < step {
            break;
        }
        read_off = read_off.saturating_add(step);
    }

    Ok(out)
}

async fn send_tombstone(
    router: &Arc<RouterCache>,
    chain_id: ChainId,
    chain_epoch: zulufs_common::ChainEpoch,
    head_ep: &zulufs_transport::EndpointAddr,
    chunk_id: ChunkId,
    new_chain_id: ChainId,
    freeze_only: bool,
) -> Result<()> {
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
