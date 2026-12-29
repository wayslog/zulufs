//! Verified durable read path (cold-SST `.await` epoch re-verification, `active_dma_pins`,
//! `1.0x` single-I/O `CRC32C` verification, and strict `(logical_byte_len, subblock_valid_bitmap)`
//! masking) plus `4 KiB`-aligned Ephemeral FIFO spill ring with whole-block `xxh3_64` verification.

use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use zulufs_common::{
    CHUNK_SIZE_BYTES, CHUNK_STATE_REDIRECTED_TOMBSTONE, CRC_BLOCK_SIZE_BYTES, ChainId,
    ChunkVersion, Result, SUBBLOCK_SIZE_BYTES, SUBBLOCKS_PER_CHUNK, SlotTier, ZulufsError,
    ephemeral_block_xxh3_64, is_ephemeral_expired, monotonic_now_ms,
    verify_ephemeral_block_xxh3_64,
};
use zulufs_io::{AlignedBufferPool, BufClass, FixedBufMut, HopChannel, WriteFixedFuture};
use zulufs_kv::KvEngine;

use crate::engine::meta_store::{EphemeralEntryMeta, EphemeralKey};
use crate::worker::slice_state::{
    LocalSlice, WorkerIoEnv, align_up_4k, resolve_subblock_unit, subslot_256k_data_offset,
    unit_2m_data_offset, validate_chunk_range,
};
use crate::worker::types::{
    ChunkDmaReadLease, EphemeralCaller, EphemeralReadOutcome, EphemeralReadReq, EphemeralWriteReq,
    EphemeralWriteResp, PinnedEphemeralReadOutcome, PinnedReadResp, PinnedReadSegment,
    ReadRangeReq, ReadRangeResp,
};

const MAX_EPOCH_READ_RETRIES: usize = 3;

/// Reads `[req.offset, req.offset + req.len)` from committed `Clean(v)` data of `req.chunk_id`
/// directly into pinned [`zulufs_io::FixedBufSlice`] segments (`0` heap bounce copies on
/// `SubSlot256K`, `Medium2M`, and `Large64M`), strictly masked against `(logical_byte_len,
/// subblock_valid_bitmap)` and verified against in-RAM `4 KiB` `CRC32C`s.
pub(crate) async fn read_range_pinned<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    chain_id: ChainId,
    req: ReadRangeReq,
    min_valid_truncate_seq: u32,
    hop: HopChannel,
) -> Result<PinnedReadResp> {
    read_range_pinned_impl(
        shared,
        slice,
        chain_id,
        req,
        min_valid_truncate_seq,
        hop,
        true,
    )
    .await
}

async fn read_range_pinned_impl<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    chain_id: ChainId,
    req: ReadRangeReq,
    min_valid_truncate_seq: u32,
    hop: HopChannel,
    pin_multi_segments: bool,
) -> Result<PinnedReadResp> {
    let _ = validate_chunk_range(req.offset, req.len as usize)?;
    shared.tick_worker(slice.worker_id);

    // ADR-0001 / ADR-0010 cold-SST `.await` epoch verification loop.
    let (meta, _dma_lease) =
        acquire_epoch_verified_meta_and_pin(shared, slice, chain_id, req.chunk_id).await?;

    if (meta.state_flags & CHUNK_STATE_REDIRECTED_TOMBSTONE) != 0 {
        let new_chain_id = shared
            .meta_store
            .get_redirect_hint(&*shared.kv, chain_id, req.chunk_id)
            .await?;
        return Err(ZulufsError::ChunkRedirectedRefreshMeta {
            chunk_id: req.chunk_id,
            new_chain_id,
        });
    }

    // Whole-tail-chunk pre-truncate fence: chunks older than `min_valid_truncate_seq` are dead
    // awaiting background `Graveyard` deletion and must read as empty zero-holes.
    if meta.truncate_seq < min_valid_truncate_seq {
        shared
            .counters
            .durable_reads
            .fetch_add(1, Ordering::Relaxed);
        return Ok(PinnedReadResp::empty(
            req.chunk_id,
            ChunkVersion::ZERO,
            SlotTier::Empty,
            0,
            meta.truncate_seq,
        ));
    }

    // Uncommitted v==1 chunks (`committed_version == ZERO`) expose clean empty state consistently.
    if meta.committed_version == ChunkVersion::ZERO {
        shared
            .counters
            .durable_reads
            .fetch_add(1, Ordering::Relaxed);
        return Ok(PinnedReadResp::empty(
            req.chunk_id,
            ChunkVersion::ZERO,
            SlotTier::Empty,
            0,
            meta.truncate_seq,
        ));
    }

    let logical_len = meta.logical_byte_len;
    let start = (req.offset as usize).min(logical_len as usize);
    let end = (req.offset as usize)
        .saturating_add(req.len as usize)
        .min(logical_len as usize);

    if start >= end || meta.tier == SlotTier::Empty {
        shared
            .counters
            .durable_reads
            .fetch_add(1, Ordering::Relaxed);
        return Ok(PinnedReadResp::empty(
            req.chunk_id,
            meta.committed_version,
            meta.tier,
            logical_len,
            meta.truncate_seq,
        ));
    }

    let out_len = end - start;
    let mut segments = Vec::new();
    let mut total_len = 0usize;
    match meta.tier {
        SlotTier::TinyKv => {
            let (_hdr, payload) = shared
                .tiny_kv
                .get_verified(&*shared.kv, chain_id, req.chunk_id, meta.committed_version)
                .await?
                .ok_or(ZulufsError::ChunkNotFound(req.chunk_id))?;
            let clamped_end = end.min(payload.len());
            if start < clamped_end {
                let sl = payload.slice(start..clamped_end);
                total_len = sl.len();
                segments.push(PinnedReadSegment::Inline(sl));
            }
        }
        SlotTier::SubSlot256K => {
            let addr = meta
                .single_slot_addr
                .ok_or_else(|| ZulufsError::Codec("SubSlot256K missing single_slot_addr".into()))?;
            let aligned_start = (start / CRC_BLOCK_SIZE_BYTES) * CRC_BLOCK_SIZE_BYTES;
            let aligned_end = align_up_4k(end);
            let read_len = aligned_end - aligned_start;

            let seg = {
                let mut st = slice.state.lock().await;
                shared
                    .get_or_open_segment(&mut st, addr.segment_id, hop)
                    .await?
            };
            let rbuf = crate::engine::segment::alloc_with_backpressure(
                &shared.pool,
                hop,
                BufClass::for_len(read_len)?,
            )
            .await?;
            let rbuf = seg
                .read_blocks_verified(
                    subslot_256k_data_offset(addr) + aligned_start as u64,
                    rbuf,
                    read_len,
                )
                .await?;
            let inner_off = start - aligned_start;
            let frozen = rbuf.freeze_len(read_len)?;
            total_len = out_len;
            segments.push(PinnedReadSegment::PoolSlice {
                buf: frozen,
                offset: inner_off,
                len: out_len,
            });
        }
        SlotTier::Medium2M | SlotTier::Large64M => {
            let first_sb = start / SUBBLOCK_SIZE_BYTES;
            let last_sb = ((end - 1) / SUBBLOCK_SIZE_BYTES).min(SUBBLOCKS_PER_CHUNK - 1);
            segments.reserve(last_sb - first_sb + 1);

            for sb in first_sb..=last_sb {
                let sb_start = sb * SUBBLOCK_SIZE_BYTES;
                let sb_end = sb_start + SUBBLOCK_SIZE_BYTES;
                let req_sb_start = start.max(sb_start);
                let req_sb_end = end.min(sb_end);
                let sb_len = req_sb_end - req_sb_start;

                // Strict `(logical_byte_len, subblock_valid_bitmap)` masking: sparse/unwritten
                // sub-blocks emit `ZeroFill` with 0 disk I/O and 0 recycled-slot bleed!
                if (meta.subblock_valid_bitmap & (1u32 << sb)) == 0 {
                    segments.push(PinnedReadSegment::ZeroFill { len: sb_len });
                    total_len += sb_len;
                    continue;
                }
                let Some((seg_id, unit_2m)) = resolve_subblock_unit(&meta, sb) else {
                    segments.push(PinnedReadSegment::ZeroFill { len: sb_len });
                    total_len += sb_len;
                    continue;
                };

                let off_in_sb = req_sb_start - sb_start;
                let end_in_sb = req_sb_end - sb_start;
                let aligned_start = (off_in_sb / CRC_BLOCK_SIZE_BYTES) * CRC_BLOCK_SIZE_BYTES;
                let aligned_end = align_up_4k(end_in_sb);
                let read_len = aligned_end - aligned_start;

                let seg = {
                    let mut st = slice.state.lock().await;
                    shared.get_or_open_segment(&mut st, seg_id, hop).await?
                };
                let rbuf = match crate::engine::segment::alloc_with_backpressure(
                    &shared.pool,
                    hop,
                    BufClass::for_len(read_len)?,
                )
                .await
                {
                    Ok(buf) => buf,
                    Err(ZulufsError::BufferPoolExhausted { .. })
                        if segments
                            .iter()
                            .any(|s| matches!(s, PinnedReadSegment::PoolSlice { .. })) =>
                    {
                        // Self-pressure release on huge multi-subblock reads: detach earlier
                        // `PoolSlice` segments in this same call to free their `ReadStaging` pages
                        // before retrying allocation so a single wide read can never self-deadlock.
                        for s in &mut segments {
                            if let PinnedReadSegment::PoolSlice { buf, offset, len } = s {
                                *s = PinnedReadSegment::Inline(Bytes::copy_from_slice(
                                    &buf[*offset..*offset + *len],
                                ));
                            }
                        }
                        crate::engine::segment::alloc_with_backpressure(
                            &shared.pool,
                            hop,
                            BufClass::for_len(read_len)?,
                        )
                        .await?
                    }
                    Err(other) => return Err(other),
                };
                let rbuf = seg
                    .read_blocks_verified(
                        unit_2m_data_offset(unit_2m) + aligned_start as u64,
                        rbuf,
                        read_len,
                    )
                    .await?;
                let inner_off = off_in_sb - aligned_start;
                if pin_multi_segments || first_sb == last_sb {
                    let frozen = rbuf.freeze_len(read_len)?;
                    segments.push(PinnedReadSegment::PoolSlice {
                        buf: frozen,
                        offset: inner_off,
                        len: sb_len,
                    });
                } else {
                    segments.push(PinnedReadSegment::Inline(Bytes::copy_from_slice(
                        &rbuf[inner_off..inner_off + sb_len],
                    )));
                }
                total_len += sb_len;
            }
        }
        SlotTier::Empty | SlotTier::EphemeralFifo4K => {}
    }

    shared
        .counters
        .durable_reads
        .fetch_add(1, Ordering::Relaxed);
    Ok(PinnedReadResp {
        chunk_id: req.chunk_id,
        committed_version: meta.committed_version,
        tier: meta.tier,
        logical_byte_len: logical_len,
        truncate_seq: meta.truncate_seq,
        segments,
        total_len,
    })
}

/// Reads `[req.offset, req.offset + req.len)` from committed `Clean(v)` data of `req.chunk_id`,
/// strictly masked against `(logical_byte_len, subblock_valid_bitmap)` and verified against
/// in-RAM `4 KiB` `CRC32C`s (`1.0x` single-I/O disk reads) or `TinyKvHeader` CRCs.
pub(crate) async fn read_range<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    chain_id: ChainId,
    req: ReadRangeReq,
    min_valid_truncate_seq: u32,
    hop: HopChannel,
) -> Result<ReadRangeResp> {
    let pinned = read_range_pinned_impl(
        shared,
        slice,
        chain_id,
        req,
        min_valid_truncate_seq,
        hop,
        false,
    )
    .await?;
    Ok(pinned.into_read_range_resp())
}

/// Snapshots `chunk_mutation_epoch`, reads `LocalChunkMeta` (sync `Poll::Ready` on `BlockCache` hit,
/// async on cold SST miss), and re-verifies `epoch == epoch_before` before incrementing `active_dma_pins`.
pub(crate) async fn acquire_epoch_verified_meta_and_pin<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    chain_id: ChainId,
    chunk_id: zulufs_common::ChunkId,
) -> Result<(zulufs_common::LocalChunkMeta, ChunkDmaReadLease)> {
    let scoped = (chain_id, chunk_id);
    for attempt in 0..MAX_EPOCH_READ_RETRIES {
        let (epoch_before, dirty_cached) = {
            let sync = slice.sync_state.lock();
            (
                sync.chunk_epoch(scoped),
                sync.active_dirty.get(&scoped).cloned(),
            )
        };

        let meta_opt = match dirty_cached {
            Some(m) => Some(m),
            None => {
                shared
                    .meta_store
                    .get_chunk_meta(&*shared.kv, chain_id, chunk_id)
                    .await?
            }
        };

        let mut sync = slice.sync_state.lock();
        let epoch_after = sync.chunk_epoch(scoped);
        if epoch_after != epoch_before {
            shared
                .counters
                .cold_sst_epoch_conflicts
                .fetch_add(1, Ordering::Relaxed);
            if attempt + 1 == MAX_EPOCH_READ_RETRIES {
                return Err(ZulufsError::ChunkEpochConflict {
                    chunk_id,
                    expected: epoch_before,
                    actual: epoch_after,
                });
            }
            continue;
        }

        let Some(meta) = meta_opt else {
            return Err(ZulufsError::ChunkNotFound(chunk_id));
        };
        let pin_counter = sync.pin_counter(scoped);
        let lease = ChunkDmaReadLease::acquire(
            chain_id,
            chunk_id,
            pin_counter,
            Arc::downgrade(&slice.sync_state),
        );
        return Ok((meta, lease));
    }

    Err(ZulufsError::ChunkNotFound(chunk_id))
}

/// Maximum bounded wait for a transiently busy ephemeral spill staging buffer (`AdminBg` /
/// `ClientHop1`), e.g. when cancelled or concurrent `write_fixed` I/Os are still completing.
const EPHEMERAL_BUF_ALLOC_WAIT: Duration = Duration::from_secs(2);

/// Allocates a DMA-aligned staging buffer for ephemeral NVMe spill writes without touching
/// CRAQ forwarding/commit reserves (`ChainHop2` / `TailHop3`) or `ReadStaging`.
///
/// Prefers `HopChannel::AdminBg` (preventing self-deadlock when `Tier0DramRing::with_pool`
/// shares `StorageTarget`'s pool on `ClientHop1`), falls back to `HopChannel::ClientHop1` when
/// `AdminBg` is transiently saturated (e.g. concurrent spills or a just-cancelled `write_fixed`
/// still draining on the I/O worker), and retries with capped async backoff if both channels are
/// transiently full. Fails immediately if neither channel has any configured page quota.
async fn alloc_ephemeral_write_buf(
    pool: &AlignedBufferPool,
    class: BufClass,
) -> Result<FixedBufMut> {
    let has_admin = pool.quotas().quota_for(HopChannel::AdminBg) > 0;
    let has_client = pool.quotas().quota_for(HopChannel::ClientHop1) > 0;
    if !has_admin && !has_client {
        return Err(ZulufsError::BufferPoolExhausted {
            channel: HopChannel::AdminBg.as_str(),
        });
    }
    let primary_channel = if has_admin {
        HopChannel::AdminBg
    } else {
        HopChannel::ClientHop1
    };
    let try_once = || {
        if has_admin {
            match pool.alloc(HopChannel::AdminBg, class) {
                Ok(buf) => return Ok(buf),
                Err(ZulufsError::BufferPoolExhausted { .. }) if has_client => {}
                Err(err) => return Err(err),
            }
        }
        pool.alloc(HopChannel::ClientHop1, class)
    };

    let deadline = tokio::time::Instant::now() + EPHEMERAL_BUF_ALLOC_WAIT;
    let mut yields = 0u8;
    let mut sleep_ms = 1u64;
    loop {
        match try_once() {
            Ok(buf) => return Ok(buf),
            Err(ZulufsError::BufferPoolExhausted { .. }) => {
                let now = tokio::time::Instant::now();
                if now >= deadline {
                    return Err(ZulufsError::BufferPoolExhausted {
                        channel: primary_channel.as_str(),
                    });
                }
                if yields < 8 {
                    yields += 1;
                    tokio::task::yield_now().await;
                } else {
                    let wait = Duration::from_millis(sleep_ms).min(deadline - now);
                    tokio::time::sleep(wait).await;
                    sleep_ms = (sleep_ms * 2).min(4);
                }
            }
            Err(err) => return Err(err),
        }
    }
}

/// Cancel-safe RAII rollback guard for reserved `Slot2M64M` ephemeral units while `slice.state`
/// is released across lock-free NVMe I/O (`R2 P1-1`).
///
/// If dropped while an OS `write_fixed` is still in-flight, the cleanup task awaits the in-flight
/// I/O completion before returning the reserved `2 MiB` units to `ephemeral_large_alloc` so a
/// subsequent spill can never race on the same physical disk offset.
struct EphemeralLargeReserveGuard {
    slice: Rc<LocalSlice>,
    extents: Vec<zulufs_common::ExtentRun>,
    inflight_write: Option<WriteFixedFuture>,
}

impl Drop for EphemeralLargeReserveGuard {
    fn drop(&mut self) {
        let inflight = self.inflight_write.take();
        if self.extents.is_empty() {
            return;
        }
        let extents = std::mem::take(&mut self.extents);
        let slice = Rc::clone(&self.slice);
        if let Some(write_fut) = inflight {
            tokio::task::spawn_local(async move {
                let _ = write_fut.await;
                let mut st = slice.state.lock().await;
                st.ephemeral_large_alloc.abort_reserved_units(&extents);
            });
            return;
        }
        if let Some(mut st) = slice.state.try_lock() {
            st.ephemeral_large_alloc.abort_reserved_units(&extents);
        } else {
            tokio::task::spawn_local(async move {
                let mut st = slice.state.lock().await;
                st.ephemeral_large_alloc.abort_reserved_units(&extents);
            });
        }
    }
}

/// Writes an `Ephemeral1NoFsync` block into either:
/// - `< 2 MiB`: the slice's `4 KiB`-aligned `Fifo4K` ring (`ephemeral_segment_path(slice_id, 0)`), OR
/// - `>= 2 MiB`: the slice's segregated `Slot2M64M` ephemeral file (`ephemeral_segment_path(slice_id, 1+)`)
///   written in `<= 2 MiB` `BufClass::Size2M` chunked I/Os.
///
/// Both paths incur `0` `RocksDB` WAL writes and store a whole-block `xxh3_64` anti-`NaN` digest.
pub(crate) async fn write_ephemeral<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &Rc<LocalSlice>,
    req: EphemeralWriteReq,
) -> Result<EphemeralWriteResp> {
    if req.data.is_empty() {
        return Err(ZulufsError::InvalidArgument(
            "ephemeral write payload cannot be empty".to_owned(),
        ));
    }
    if req.data.len() > CHUNK_SIZE_BYTES {
        return Err(ZulufsError::InvalidArgument(format!(
            "ephemeral payload {} B exceeds 64 MiB CHUNK_SIZE_BYTES limit",
            req.data.len()
        )));
    }
    if req.ttl_ms == Some(0) {
        return Err(ZulufsError::InvalidArgument(
            "ephemeral write ttl_ms must be > 0".to_owned(),
        ));
    }

    let digest = ephemeral_block_xxh3_64(&req.data);
    // Drop already-expired ephemeral blocks without incurring SSD flash writes (only applies to
    // absolute deadlines such as background spills of already-published DRAM entries).
    if req.ttl_ms.is_none() && is_ephemeral_expired(req.expires_at_ms, monotonic_now_ms()) {
        {
            let mut st = slice.state.lock().await;
            st.ephemeral_ring.remove_entry(&req.key);
            st.ephemeral_large_alloc.remove(&req.key);
        }
        let _ = shared
            .meta_store
            .delete_ephemeral_meta(&*shared.kv, &req.key)
            .await;
        return Ok(EphemeralWriteResp {
            slice_id: slice.slice_id,
            physical_offset: 0,
            byte_len: req.data.len() as u32,
            xxh3_64_digest: digest,
            expires_at_ms: req.expires_at_ms,
            nvme_token: None,
            evicted_keys: Vec::new(),
        });
    }

    if req.data.len() < SUBBLOCK_SIZE_BYTES {
        let aligned_len = align_up_4k(req.data.len());
        let mut wbuf =
            alloc_ephemeral_write_buf(&shared.pool, BufClass::for_len(aligned_len)?).await?;
        wbuf[..aligned_len].fill(0);
        wbuf[..req.data.len()].copy_from_slice(&req.data);
        let wslice = wbuf.freeze_len(aligned_len)?;

        let (file, slot, evicted) = {
            let mut st = slice.state.lock().await;
            let _ = st.ephemeral_large_alloc.remove(&req.key);
            let (slot, evicted) = st.ephemeral_ring.allocate_contiguous(req.data.len())?;
            let file = shared.get_or_open_ephemeral_file(&mut st)?;
            (file, slot, evicted)
        };

        // NoFsync direct write to segregated Ephemeral FIFO ring segment (seg 0).
        file.write_fixed(slot.physical_offset, &wslice, aligned_len)
            .await?;

        for &(ev_key, _) in &evicted {
            if ev_key != req.key {
                let _ = shared
                    .meta_store
                    .delete_ephemeral_meta(&*shared.kv, &ev_key)
                    .await;
            }
        }

        let (installed, entry, expires_at_ms) = {
            let mut st = slice.state.lock().await;
            let expires_at_ms = req.ttl_ms.map_or(req.expires_at_ms, |ms| {
                monotonic_now_ms().saturating_add(ms)
            });
            let entry = EphemeralEntryMeta::Fifo4K {
                segment_id: slot.segment_id,
                ring_generation_block: slot.ring_generation_block,
                physical_offset: slot.physical_offset,
                byte_len: req.data.len() as u32,
                block_count_4k: slot.block_count_4k,
                xxh3_64_digest: digest,
                expires_at_ms,
            };
            let ok = st.ephemeral_ring.record_entry(req.key, entry.clone());
            if ok {
                // Re-remove any concurrent `Slot2M64M` entry installed while `write_fixed` was
                // awaiting so ring wrap can never resurrect stale large-tier data (`R3 P1-2`).
                let _ = st.ephemeral_large_alloc.remove(&req.key);
            }
            (ok, entry, expires_at_ms)
        };
        if installed {
            // WAL-bypass `ephemeral_meta` CF write (`0` WAL writes, `O(1)` `truncate_cf` on startup).
            shared
                .meta_store
                .put_ephemeral_meta(&*shared.kv, &req.key, &entry)
                .await?;
        }
        shared
            .counters
            .ephemeral_writes
            .fetch_add(1, Ordering::Relaxed);

        return Ok(EphemeralWriteResp {
            slice_id: slice.slice_id,
            physical_offset: slot.physical_offset,
            byte_len: entry.byte_len(),
            xxh3_64_digest: digest,
            expires_at_ms,
            nvme_token: installed.then_some(
                crate::engine::slot_allocator::EphemeralFifoRing::token_for_gen(
                    slot.ring_generation_block,
                ),
            ),
            evicted_keys: evicted,
        });
    }

    // Large ephemeral path (`>= 2 MiB`, up to `64 MiB`): two-phase reserve -> write -> commit
    // on segregated `Slot2M64M` file (seg 1+) so readers never see unwritten disk units (`R1 P0-2`).
    // Arm a cancel-safe RAII rollback guard BEFORE releasing `slice.state.lock()` so dropping the
    // future mid-I/O or while re-acquiring `slice.state` can never leak `2 MiB` units (`R2 P1-1`).
    let (file, seg_id, evicted, mut reserve_guard) = {
        let mut st = slice.state.lock().await;
        let (seg_id, extents, evicted) = st.ephemeral_large_alloc.reserve_units(req.data.len())?;
        let mut guard = EphemeralLargeReserveGuard {
            slice: Rc::clone(slice),
            extents,
            inflight_write: None,
        };
        let file = match shared.get_or_open_ephemeral_large_file(&mut st, seg_id) {
            Ok(f) => f,
            Err(e) => {
                let extents = std::mem::take(&mut guard.extents);
                st.ephemeral_large_alloc.abort_reserved_units(&extents);
                return Err(e);
            }
        };
        (file, seg_id, evicted, guard)
    };

    let units = crate::engine::slot_allocator::expand_extent_runs(&reserve_guard.extents);
    let mut first_off = 0u64;
    let mut data_pos = 0usize;
    let write_res: Result<()> = async {
        for (idx, (_, unit_2m)) in units.into_iter().flatten().enumerate() {
            let chunk_len = (req.data.len() - data_pos).min(SUBBLOCK_SIZE_BYTES);
            let aligned_len = align_up_4k(chunk_len);
            let mut wbuf =
                alloc_ephemeral_write_buf(&shared.pool, BufClass::for_len(aligned_len)?).await?;
            wbuf[..aligned_len].fill(0);
            wbuf[..chunk_len].copy_from_slice(&req.data[data_pos..data_pos + chunk_len]);
            let wslice = wbuf.freeze_len(aligned_len)?;
            let phys_off = u64::from(unit_2m) * SUBBLOCK_SIZE_BYTES as u64;
            if idx == 0 {
                first_off = phys_off;
            }
            reserve_guard.inflight_write = Some(file.write_fixed(phys_off, &wslice, aligned_len));
            let res = reserve_guard
                .inflight_write
                .as_mut()
                .expect("inflight_write set")
                .await;
            reserve_guard.inflight_write = None;
            res?;
            data_pos += chunk_len;
        }
        Ok(())
    }
    .await;

    if let Err(err) = write_res {
        let mut st = slice.state.lock().await;
        let extents = std::mem::take(&mut reserve_guard.extents);
        st.ephemeral_large_alloc.abort_reserved_units(&extents);
        return Err(err);
    }

    for &(ev_key, _) in &evicted {
        if ev_key != req.key {
            let _ = shared
                .meta_store
                .delete_ephemeral_meta(&*shared.kv, &ev_key)
                .await;
        }
    }

    let (entry, nvme_token, expires_at_ms) = {
        let mut st = slice.state.lock().await;
        let extents = std::mem::take(&mut reserve_guard.extents);
        let _ = st.ephemeral_ring.remove_entry(&req.key);
        let expires_at_ms = req.ttl_ms.map_or(req.expires_at_ms, |ms| {
            monotonic_now_ms().saturating_add(ms)
        });
        let (entry, nvme_token) = st.ephemeral_large_alloc.commit_entry(
            req.key,
            seg_id,
            extents,
            req.data.len(),
            digest,
            expires_at_ms,
        );
        (entry, nvme_token, expires_at_ms)
    };

    shared
        .meta_store
        .put_ephemeral_meta(&*shared.kv, &req.key, &entry)
        .await?;
    shared
        .counters
        .ephemeral_writes
        .fetch_add(1, Ordering::Relaxed);

    Ok(EphemeralWriteResp {
        slice_id: slice.slice_id,
        physical_offset: first_off,
        byte_len: entry.byte_len(),
        xxh3_64_digest: digest,
        expires_at_ms,
        nvme_token: Some(nvme_token),
        evicted_keys: evicted,
    })
}

/// Reads an `Ephemeral1NoFsync` block (`Fifo4K` or `Slot2M64M`) and verifies its whole-block
/// `xxh3_64` anti-`NaN` digest (`CacheMiss` on `ChunkKv`, `EIO` error on `PosixScratch`).
pub(crate) async fn read_ephemeral<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    req: EphemeralReadReq,
) -> Result<EphemeralReadOutcome> {
    match read_ephemeral_pinned(shared, slice, req).await? {
        PinnedEphemeralReadOutcome::HitPinned {
            buf,
            xxh3_64_digest,
            expires_at_ms,
        } => Ok(EphemeralReadOutcome::Hit {
            data: Bytes::copy_from_slice(&buf),
            xxh3_64_digest,
            expires_at_ms,
        }),
        PinnedEphemeralReadOutcome::HitBytes {
            data,
            xxh3_64_digest,
            expires_at_ms,
        } => Ok(EphemeralReadOutcome::Hit {
            data,
            xxh3_64_digest,
            expires_at_ms,
        }),
        PinnedEphemeralReadOutcome::CacheMiss => Ok(EphemeralReadOutcome::CacheMiss),
    }
}

pub(crate) async fn read_ephemeral_pinned<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    req: EphemeralReadReq,
) -> Result<PinnedEphemeralReadOutcome> {
    let now_ms = monotonic_now_ms();
    let mut expired_to_delete = false;
    let found = {
        let mut st = slice.state.lock().await;
        if let Some(entry) = st.ephemeral_ring.get_live(&req.key) {
            if entry.is_expired_at(now_ms) {
                st.ephemeral_ring.remove_entry(&req.key);
                expired_to_delete = true;
                None
            } else {
                let file = shared.get_or_open_ephemeral_file(&mut st)?;
                Some((file, entry))
            }
        } else if let Some(entry) = st.ephemeral_large_alloc.get(&req.key) {
            if entry.is_expired_at(now_ms) {
                st.ephemeral_large_alloc.remove(&req.key);
                expired_to_delete = true;
                None
            } else {
                let seg_id = match &entry {
                    EphemeralEntryMeta::Slot2M64M { segment_id, .. } => *segment_id,
                    EphemeralEntryMeta::Fifo4K { .. } => unreachable!(),
                };
                let file = shared.get_or_open_ephemeral_large_file(&mut st, seg_id)?;
                Some((file, entry))
            }
        } else {
            None
        }
    };
    if expired_to_delete {
        let _ = shared
            .meta_store
            .delete_ephemeral_meta(&*shared.kv, &req.key)
            .await;
    }
    let Some((file, entry)) = found else {
        return Ok(PinnedEphemeralReadOutcome::CacheMiss);
    };

    let expected_digest = entry.xxh3_64_digest();
    let expires_at_ms = entry.expires_at_ms();
    let outcome = match &entry {
        &EphemeralEntryMeta::Fifo4K {
            physical_offset,
            byte_len,
            block_count_4k,
            ..
        } => {
            let read_len = (block_count_4k as usize) * CRC_BLOCK_SIZE_BYTES;
            let rbuf = crate::engine::segment::alloc_with_backpressure(
                &shared.pool,
                HopChannel::ReadStaging,
                BufClass::for_len(read_len)?,
            )
            .await?;
            let (rbuf, read_res) = file.read_fixed(physical_offset, rbuf, read_len).await;
            let n = read_res?;
            shared
                .counters
                .ephemeral_reads
                .fetch_add(1, Ordering::Relaxed);
            if n < byte_len as usize {
                return match req.caller {
                    EphemeralCaller::ChunkKv => Ok(PinnedEphemeralReadOutcome::CacheMiss),
                    EphemeralCaller::PosixScratch => Err(ZulufsError::EphemeralDigestMismatch {
                        expected: expected_digest,
                        actual: 0,
                    }),
                };
            }
            let frozen = rbuf.freeze_len(byte_len as usize)?;
            match verify_ephemeral_block_xxh3_64(&frozen, expected_digest) {
                Ok(()) => Ok(PinnedEphemeralReadOutcome::HitPinned {
                    buf: frozen,
                    xxh3_64_digest: expected_digest,
                    expires_at_ms,
                }),
                Err(err) => Err(err),
            }
        }
        EphemeralEntryMeta::Slot2M64M {
            extents, byte_len, ..
        } => {
            let total_len = *byte_len as usize;
            let mut out = Vec::with_capacity(total_len);
            for (_, unit_2m) in crate::engine::slot_allocator::expand_extent_runs(extents)
                .into_iter()
                .flatten()
            {
                let want = (total_len - out.len()).min(SUBBLOCK_SIZE_BYTES);
                if want == 0 {
                    break;
                }
                let read_len = align_up_4k(want);
                let rbuf = crate::engine::segment::alloc_with_backpressure(
                    &shared.pool,
                    HopChannel::ReadStaging,
                    BufClass::for_len(read_len)?,
                )
                .await?;
                let phys_off = u64::from(unit_2m) * SUBBLOCK_SIZE_BYTES as u64;
                let (rbuf, read_res) = file.read_fixed(phys_off, rbuf, read_len).await;
                let n = read_res?;
                if n < want {
                    return match req.caller {
                        EphemeralCaller::ChunkKv => Ok(PinnedEphemeralReadOutcome::CacheMiss),
                        EphemeralCaller::PosixScratch => {
                            Err(ZulufsError::EphemeralDigestMismatch {
                                expected: expected_digest,
                                actual: 0,
                            })
                        }
                    };
                }
                out.extend_from_slice(&rbuf[..want]);
            }
            shared
                .counters
                .ephemeral_reads
                .fetch_add(1, Ordering::Relaxed);
            let payload = Bytes::from(out);
            match verify_ephemeral_block_xxh3_64(&payload, expected_digest) {
                Ok(()) => Ok(PinnedEphemeralReadOutcome::HitBytes {
                    data: payload,
                    xxh3_64_digest: expected_digest,
                    expires_at_ms,
                }),
                Err(err) => Err(err),
            }
        }
    };

    match outcome {
        Ok(hit) => Ok(hit),
        Err(err) => {
            shared
                .counters
                .ephemeral_digest_mismatches
                .fetch_add(1, Ordering::Relaxed);
            match req.caller {
                EphemeralCaller::ChunkKv => {
                    // Only evict if the currently stored metadata still matches the exact entry
                    // that failed verification, preventing a stale torn read from clobbering a
                    // concurrently overwritten valid entry for `req.key`.
                    let removed = {
                        let mut st = slice.state.lock().await;
                        let mut did_remove = false;
                        if st.ephemeral_ring.get_live(&req.key).as_ref() == Some(&entry) {
                            st.ephemeral_ring.remove_entry(&req.key);
                            did_remove = true;
                        }
                        if st.ephemeral_large_alloc.get(&req.key).as_ref() == Some(&entry) {
                            st.ephemeral_large_alloc.remove(&req.key);
                            did_remove = true;
                        }
                        did_remove
                    };
                    if removed {
                        let _ = shared
                            .meta_store
                            .delete_ephemeral_meta(&*shared.kv, &req.key)
                            .await;
                    }
                    Ok(PinnedEphemeralReadOutcome::CacheMiss)
                }
                EphemeralCaller::PosixScratch => Err(err),
            }
        }
    }
}

/// Deletes an ephemeral block (`Fifo4K` or `Slot2M64M`) from RAM allocators and `ephemeral_meta` CF.
pub(crate) async fn delete_ephemeral<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    key: EphemeralKey,
) -> Result<bool> {
    let existed = {
        let mut st = slice.state.lock().await;
        let a = st.ephemeral_ring.remove_entry(&key).is_some();
        let b = st.ephemeral_large_alloc.remove(&key).is_some();
        a || b
    };
    let _ = shared
        .meta_store
        .delete_ephemeral_meta(&*shared.kv, &key)
        .await;
    Ok(existed)
}

/// Deletes an ephemeral block (`Fifo4K` or `Slot2M64M`) only if its stored `expires_at_ms` is
/// already expired at `now_ms`, preventing lazy read-time expiry cleanup from clobbering a
/// concurrently written fresh live entry.
pub(crate) async fn delete_ephemeral_if_expired<K: KvEngine>(
    shared: &WorkerIoEnv<K>,
    slice: &LocalSlice,
    key: EphemeralKey,
    now_ms: u64,
) -> Result<bool> {
    let removed = {
        let mut st = slice.state.lock().await;
        let mut did_remove = false;
        if st
            .ephemeral_ring
            .get_live(&key)
            .is_some_and(|e| e.is_expired_at(now_ms))
        {
            st.ephemeral_ring.remove_entry(&key);
            did_remove = true;
        }
        if st
            .ephemeral_large_alloc
            .get(&key)
            .is_some_and(|e| e.is_expired_at(now_ms))
        {
            st.ephemeral_large_alloc.remove(&key);
            did_remove = true;
        }
        did_remove
    };
    if removed {
        let _ = shared
            .meta_store
            .delete_ephemeral_meta(&*shared.kv, &key)
            .await;
    }
    Ok(removed)
}
