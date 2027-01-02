//! Epoch-fenced CRAQ replication pipeline (`Head -> Mid -> Tail` + `4b` `250 ms` CB) and
//! server-driven destination-`Head` `CraqHydrateRedirect` (`ADR-0003`, `ADR-0011`, `ADR-0012`).

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use zulufs_common::{
    CHUNK_SIZE_BYTES, CHUNK_STATE_REDIRECTED_TOMBSTONE, CHUNK_STATE_WRITE_FROZEN, ChainEpoch,
    ChainId, ChunkId, ChunkVersion, CraqCommitCleanReq, CraqCommitCleanResp, CraqFetchChunkRawReq,
    CraqFetchChunkRawResp, CraqForwardDeleteReq, CraqForwardDeleteResp, CraqForwardTruncateReq,
    CraqForwardTruncateResp, CraqForwardWriteReq, CraqForwardWriteResp, CraqHydrateRedirectReq,
    CraqHydrateRedirectResp, DetachTailLearnerReq, DetachTailLearnerResp, Result, RmaWindowDesc,
    RpcOpCode, SUBBLOCK_SIZE_BYTES, StorageDeleteChunkReq, StorageDeleteChunkResp,
    StoragePeerSender, StorageTruncateChunkReq, StorageTruncateChunkResp, StorageWriteChunkReq,
    StorageWriteChunkResp, TINY_KV_MAX_BYTES, TargetId, WireFrameHeader, WireWriteChecksums,
    ZulufsError,
};
use zulufs_io::{BufClass, FixedBufSlice, HopChannel};
use zulufs_kv::KvEngine;
use zulufs_transport::{DualModeTransport, EndpointAddr, RmaBufferOwner, RpcContext};

use crate::craq::chain_healing::ensure_chain_spliced;
use crate::craq::replica_fsm::{ChunkHeadCoordinator, SubblockLockGuard, compute_safe_lock_mask};
use crate::rpc_server::StorageRpcServer;
use crate::worker::slice_state::touched_subblock_mask;
use crate::worker::{DurableWriteReq, StorageTarget, WriteChecksums};

/// Synchronous `4b. TailSyncing` forward circuit-breaker timeout (`ADR-0012`).
pub const TAIL_LEARNER_CB_TIMEOUT: Duration = Duration::from_millis(250);

/// Validates that an authenticated CRAQ peer RPC sender is strictly the immediate upstream
/// chain member (or `Tail` when `my_tid` is the `4b. TailSyncing` learner).
fn authorize_upstream_craq_sender(
    sender: Option<StoragePeerSender>,
    members: &[TargetId],
    tail_learner: Option<TargetId>,
    my_tid: TargetId,
    op_name: &str,
) -> Result<()> {
    let Some(s) = sender else {
        return Ok(());
    };
    if tail_learner == Some(my_tid) {
        let ok = members
            .last()
            .copied()
            .is_some_and(|tail_tid| s == StoragePeerSender::Target(tail_tid));
        if !ok {
            return Err(ZulufsError::PermissionDenied(format!(
                "{op_name} to 4b learner rejected unauthorized sender {s:?}"
            )));
        }
        return Ok(());
    }
    if let Some(pos) = members.iter().position(|&t| t == my_tid) {
        let ok = pos > 0 && s == StoragePeerSender::Target(members[pos - 1]);
        if !ok {
            return Err(ZulufsError::PermissionDenied(format!(
                "{op_name} rejected unauthorized sender {s:?} (expected immediate upstream)"
            )));
        }
    }
    Ok(())
}

/// Converts local [`WriteChecksums`] to wire [`WireWriteChecksums`].
pub fn local_to_wire_checksums(cs: &WriteChecksums) -> WireWriteChecksums {
    WireWriteChecksums {
        head_edge_crc32c: cs.head_edge_crc32c,
        interior_block_crc32c: cs.interior_block_crc32c.clone(),
        tail_edge_crc32c: cs.tail_edge_crc32c,
    }
}

/// Converts wire [`WireWriteChecksums`] to local [`WriteChecksums`].
pub fn wire_to_local_checksums(
    w: &WireWriteChecksums,
    offset: u32,
    data: &[u8],
) -> Result<WriteChecksums> {
    if data.is_empty() {
        return Ok(WriteChecksums::compute(offset, data));
    }
    if w.head_edge_crc32c.is_none()
        && w.interior_block_crc32c.is_empty()
        && w.tail_edge_crc32c.is_none()
    {
        return Err(ZulufsError::InvalidArgument(
            "non-empty durable write requires client-originated CRC32C checksums (ADR-0002)".into(),
        ));
    }
    Ok(WriteChecksums {
        head_edge_crc32c: w.head_edge_crc32c,
        interior_block_crc32c: w.interior_block_crc32c.clone(),
        tail_edge_crc32c: w.tail_edge_crc32c,
    })
}

/// Zero-copy write payload carried across `StorageRpcServer` and `CRAQ` `Head -> Mid -> Tail`
/// hops without bouncing through intermediate `Vec<u8>` heap copies (`ADR-0015`).
#[derive(Clone)]
pub enum PinnedWriteBuf {
    /// Directly pinned `AlignedBufferPool` `FixedBufSlice` populated via `rma_read_into_pinned`.
    Pinned(FixedBufSlice),
    /// Small inline (`<= 64 KiB`) or multi-subblock assembled `Bytes`.
    Bytes(Bytes),
}

impl PinnedWriteBuf {
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        match self {
            Self::Pinned(b) => &b[..],
            Self::Bytes(b) => &b[..],
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.as_slice().len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn as_pinned(&self) -> Option<&FixedBufSlice> {
        match self {
            Self::Pinned(b) => Some(b),
            Self::Bytes(_) => None,
        }
    }

    /// Consumes `self` into `(Bytes, Option<FixedBufSlice>)` without retaining an extra caller ref.
    #[inline]
    pub fn into_parts(self) -> (Bytes, Option<FixedBufSlice>) {
        match self {
            Self::Pinned(b) => (Bytes::from_owner(b.clone()), Some(b)),
            Self::Bytes(b) => (b, None),
        }
    }

    /// Converts into a [`Bytes`] view with **0 payload copies** (backed directly by `FixedBufSlice`
    /// via `Bytes::from_owner` when pinned!).
    #[inline]
    pub fn to_bytes(&self) -> Bytes {
        match self {
            Self::Pinned(b) => Bytes::from_owner(b.clone()),
            Self::Bytes(b) => b.clone(),
        }
    }
}

impl std::ops::Deref for PinnedWriteBuf {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

/// Sends a payload-carrying CRAQ RPC enforcing strict wire size discipline (`P1-6`):
/// `inline_data` is permitted ONLY for `<= 64 KiB` (`TINY_KV_MAX_BYTES`); all `> 64 KiB ..= 2 MiB`
/// payloads travel strictly via `RmaBufferOwner::ReadOnly` (`BufClass::Size2M`).
/// When `data` is [`PinnedWriteBuf::Pinned`], reuses the existing pinned `FixedBufSlice` directly
/// over `Peer-Cluster PD` with **0 copies** (`ADR-0015`)!
pub async fn send_craq_pinned_rpc<F>(
    transport: &Arc<DualModeTransport>,
    pool: &zulufs_io::AlignedBufferPool,
    hop: HopChannel,
    peer_ep: &EndpointAddr,
    header: WireFrameHeader,
    data: &PinnedWriteBuf,
    build_payload: F,
) -> Result<Bytes>
where
    F: Fn(Option<Vec<u8>>, Option<RmaWindowDesc>) -> Result<Bytes>,
{
    let slice = data.as_slice();
    if slice.len() <= TINY_KV_MAX_BYTES {
        let payload = build_payload(Some(slice.to_vec()), None)?;
        return transport.call_rpc(peer_ep, header, payload).await;
    }
    if slice.len() > SUBBLOCK_SIZE_BYTES {
        return Err(ZulufsError::InvalidArgument(format!(
            "CRAQ single-hop payload {} B exceeds 2 MiB SUBBLOCK_SIZE_BYTES",
            slice.len()
        )));
    }
    let frozen = match data {
        PinnedWriteBuf::Pinned(buf) => buf.clone(),
        PinnedWriteBuf::Bytes(b) => {
            let mut pinned = crate::engine::segment::alloc_with_backpressure(
                pool,
                hop,
                BufClass::for_len(b.len())?,
            )
            .await?;
            pinned[..b.len()].copy_from_slice(b);
            pinned.freeze_len(b.len())?
        }
    };
    let (resp_bytes, _owner) = transport
        .call_rpc_with_rma(
            peer_ep,
            header,
            RmaBufferOwner::ReadOnly(frozen),
            slice.len() as u32,
            |win| build_payload(None, Some(win)),
        )
        .await?;
    Ok(resp_bytes)
}

/// Sends a payload-carrying CRAQ RPC enforcing strict wire size discipline (`P1-6`):
/// `inline_data` is permitted ONLY for `<= 64 KiB` (`TINY_KV_MAX_BYTES`); all `> 64 KiB ..= 2 MiB`
/// payloads travel strictly via client-exported `RmaBufferOwner::ReadOnly` (`BufClass::Size2M`).
pub async fn send_craq_payload_rpc<F>(
    transport: &Arc<DualModeTransport>,
    pool: &zulufs_io::AlignedBufferPool,
    hop: HopChannel,
    peer_ep: &EndpointAddr,
    header: WireFrameHeader,
    data: &[u8],
    build_payload: F,
) -> Result<Bytes>
where
    F: Fn(Option<Vec<u8>>, Option<RmaWindowDesc>) -> Result<Bytes>,
{
    if data.len() <= TINY_KV_MAX_BYTES {
        let payload = build_payload(Some(data.to_vec()), None)?;
        return transport.call_rpc(peer_ep, header, payload).await;
    }
    if data.len() > SUBBLOCK_SIZE_BYTES {
        return Err(ZulufsError::InvalidArgument(format!(
            "CRAQ single-hop payload {} B exceeds 2 MiB SUBBLOCK_SIZE_BYTES",
            data.len()
        )));
    }
    let mut pinned =
        crate::engine::segment::alloc_with_backpressure(pool, hop, BufClass::for_len(data.len())?)
            .await?;
    pinned[..data.len()].copy_from_slice(data);
    let frozen = pinned.freeze_len(data.len())?;
    let (resp_bytes, _owner) = transport
        .call_rpc_with_rma(
            peer_ep,
            header,
            RmaBufferOwner::ReadOnly(frozen),
            data.len() as u32,
            |win| build_payload(None, Some(win)),
        )
        .await?;
    Ok(resp_bytes)
}

/// Fetches payload bytes for an incoming CRAQ RPC directly into a pinned `AlignedBufferPool`
/// `FixedBufSlice` via `rma_read_into_pinned` (`0` intermediate heap bounce copies, `ADR-0015`).
pub async fn receive_craq_payload_pinned(
    ctx: &RpcContext,
    pool: &zulufs_io::AlignedBufferPool,
    hop: HopChannel,
    len: u32,
    inline_data: &Option<Vec<u8>>,
    rma_window: Option<RmaWindowDesc>,
) -> Result<PinnedWriteBuf> {
    let n = len as usize;
    if n > SUBBLOCK_SIZE_BYTES {
        return Err(ZulufsError::InvalidArgument(format!(
            "CRAQ hop payload len {n} exceeds 2 MiB limit"
        )));
    }
    if let Some(inline) = inline_data {
        if inline.len() > TINY_KV_MAX_BYTES {
            return Err(ZulufsError::InvalidArgument(format!(
                "CRAQ inline_data {} B exceeds 64 KiB TINY_KV_MAX_BYTES limit",
                inline.len()
            )));
        }
        if inline.len() != n {
            return Err(ZulufsError::InvalidArgument(format!(
                "CRAQ inline_data len {} != declared len {n}",
                inline.len()
            )));
        }
        return Ok(PinnedWriteBuf::Bytes(Bytes::copy_from_slice(inline)));
    }
    if n == 0 {
        return Ok(PinnedWriteBuf::Bytes(Bytes::new()));
    }
    let win = rma_window.ok_or_else(|| {
        ZulufsError::InvalidArgument("CRAQ hop requires inline_data or rma_window".into())
    })?;
    let dst =
        crate::engine::segment::alloc_with_backpressure(pool, hop, BufClass::for_len(n)?).await?;
    let filled = ctx
        .rma
        .rma_read_into_pinned(ctx.peer_instance_id, win, 0, dst, len)
        .await?;
    Ok(PinnedWriteBuf::Pinned(filled.freeze_len(n)?))
}

/// Fetches payload bytes for an incoming RPC carrying either `inline_data` (`<= 64 KiB`) or `rma_window`.
pub async fn receive_craq_payload(
    ctx: &RpcContext,
    len: u32,
    inline_data: &Option<Vec<u8>>,
    rma_window: Option<RmaWindowDesc>,
) -> Result<Bytes> {
    let n = len as usize;
    if n > SUBBLOCK_SIZE_BYTES {
        return Err(ZulufsError::InvalidArgument(format!(
            "CRAQ hop payload len {n} exceeds 2 MiB limit"
        )));
    }
    if let Some(inline) = inline_data {
        if inline.len() > TINY_KV_MAX_BYTES {
            return Err(ZulufsError::InvalidArgument(format!(
                "CRAQ inline_data {} B exceeds 64 KiB TINY_KV_MAX_BYTES limit",
                inline.len()
            )));
        }
        if inline.len() != n {
            return Err(ZulufsError::InvalidArgument(format!(
                "CRAQ inline_data len {} != declared len {n}",
                inline.len()
            )));
        }
        return Ok(Bytes::copy_from_slice(inline));
    }
    if n == 0 {
        return Ok(Bytes::new());
    }
    let win = rma_window.ok_or_else(|| {
        ZulufsError::InvalidArgument("CRAQ hop requires inline_data or rma_window".into())
    })?;
    ctx.rma
        .rma_read_from_remote(ctx.peer_instance_id, win, 0, len)
        .await
}

/// Fetches `[offset..offset+len)` (or entire chunk when `len == u32::MAX`) from a peer replica in
/// `<= 2 MiB` steps via `CraqFetchChunkRaw` into a zero-copy [`crate::worker::PinnedReadResp`],
/// preserving single-step `<= 2 MiB` RMA pulls directly in `PinnedReadSegment::PoolSlice` without
/// a `Vec<u8>` bounce copy (`P1-3`), while verifying end-to-end `CRC32C` checksums and cross-step
/// `(committed_version, truncate_seq)` snapshot consistency (`B-P0-6`)!
#[allow(clippy::too_many_arguments)]
pub(crate) async fn fetch_chunk_raw_pinned_from_peer(
    transport: &Arc<DualModeTransport>,
    pool: &zulufs_io::AlignedBufferPool,
    hop: HopChannel,
    peer_ep: &EndpointAddr,
    chain_id: ChainId,
    chain_epoch: ChainEpoch,
    chunk_id: ChunkId,
    start_offset: u32,
    requested_len: u32,
    min_valid_truncate_seq: u32,
) -> Result<(CraqFetchChunkRawResp, crate::worker::PinnedReadResp)> {
    fetch_chunk_raw_pinned_from_peer_bounded(
        transport,
        pool,
        hop,
        peer_ep,
        chain_id,
        chain_epoch,
        chunk_id,
        start_offset,
        requested_len,
        min_valid_truncate_seq,
        CHUNK_SIZE_BYTES,
        false,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn fetch_chunk_raw_pinned_from_peer_bounded(
    transport: &Arc<DualModeTransport>,
    pool: &zulufs_io::AlignedBufferPool,
    hop: HopChannel,
    peer_ep: &EndpointAddr,
    chain_id: ChainId,
    chain_epoch: ChainEpoch,
    chunk_id: ChunkId,
    start_offset: u32,
    requested_len: u32,
    min_valid_truncate_seq: u32,
    max_bytes: usize,
    quota_exceeded_on_cap: bool,
) -> Result<(CraqFetchChunkRawResp, crate::worker::PinnedReadResp)> {
    Box::pin(async move {
    use crate::worker::{PinnedReadResp, PinnedReadSegment};

    const MAX_FETCH_STEPS: usize = (CHUNK_SIZE_BYTES / SUBBLOCK_SIZE_BYTES) + 32;
    let hard_cap = max_bytes.min(CHUNK_SIZE_BYTES);
    let cap_err = |detail: String| {
        if quota_exceeded_on_cap {
            ZulufsError::QuotaExceeded(detail)
        } else {
            ZulufsError::PermissionDenied(format!(
                "write capability reserved watermark exceeded during hydrate: {detail}"
            ))
        }
    };

    'snapshot_loop: for _snapshot_try in 0..4 {
        let mut out = Vec::new();
        let mut cur_off = start_offset;
        let mut remaining = requested_len;
        let mut first_ver: Option<(ChunkVersion, u32)> = None;
        let mut is_first_step = true;
        let mut last_meta;
        let mut steps = 0usize;

        loop {
            steps += 1;
            if steps > MAX_FETCH_STEPS {
                return Err(ZulufsError::InvalidArgument(
                    "CraqFetchChunkRaw exceeded maximum step count".into(),
                ));
            }
            let step = remaining.min(SUBBLOCK_SIZE_BYTES as u32);
            let hdr = WireFrameHeader::new(
                RpcOpCode::CraqFetchChunkRaw as u16,
                0,
                0,
                chain_epoch,
                ChunkVersion::ZERO,
                0,
                0,
            )
            .with_chain_scope(chain_id, chain_epoch, true);

            enum StepData {
                Inline(Vec<u8>),
                Pinned(zulufs_io::FixedBufSlice),
            }
            impl StepData {
                fn as_slice(&self) -> &[u8] {
                    match self {
                        Self::Inline(v) => v.as_slice(),
                        Self::Pinned(b) => b.as_ref(),
                    }
                }
            }

            let (resp, step_data) = if step as usize <= TINY_KV_MAX_BYTES {
                let req = CraqFetchChunkRawReq {
                    chain_id,
                    chain_epoch,
                    chunk_id,
                    offset: cur_off,
                    len: step,
                    min_valid_truncate_seq,
                    rma_window: None,
                };
                let payload = Bytes::from(zulufs_common::encode_compact(&req)?);
                let raw = transport.call_rpc(peer_ep, hdr, payload).await?;
                let mut resp: CraqFetchChunkRawResp = zulufs_common::decode_compact(&raw)?;
                let bytes = resp.inline_data.take().unwrap_or_default();
                if bytes.len() > step as usize {
                    return Err(ZulufsError::Codec(format!(
                        "CraqFetchChunkRaw inline_data {} exceeds requested step {step}",
                        bytes.len()
                    )));
                }
                (resp, StepData::Inline(bytes))
            } else {
                let dst_buf = pool.alloc(hop, BufClass::for_len(step as usize)?)?;
                let (raw, owner) = transport
                    .call_rpc_with_rma(
                        peer_ep,
                        hdr,
                        RmaBufferOwner::WriteOnly(dst_buf),
                        step,
                        |win| {
                            let req = CraqFetchChunkRawReq {
                                chain_id,
                                chain_epoch,
                                chunk_id,
                                offset: cur_off,
                                len: step,
                                min_valid_truncate_seq,
                                rma_window: Some(win),
                            };
                            zulufs_common::encode_compact_bytes(&req)
                        },
                    )
                    .await?;
                let resp: CraqFetchChunkRawResp = zulufs_common::decode_compact(&raw)?;
                let RmaBufferOwner::WriteOnly(filled) = owner else {
                    unreachable!("WriteOnly owner returned");
                };
                let got = resp.bytes_read as usize;
                if got > step as usize || got > filled.len() {
                    return Err(ZulufsError::Codec(format!(
                        "CraqFetchChunkRaw bytes_read {got} exceeds window len {}",
                        filled.len()
                    )));
                }
                let frozen = filled.freeze_len(got)?;
                (resp, StepData::Pinned(frozen))
            };

            let step_ver = (resp.committed_version, resp.truncate_seq);
            match first_ver {
                None => first_ver = Some(step_ver),
                Some(fv) if fv != step_ver => {
                    // Concurrent commit mutated the chunk mid-pull: discard torn partial buffer
                    // and retry from `start_offset` (`B-P0-6`)!
                    continue 'snapshot_loop;
                }
                Some(_) => {}
            }

            let step_slice = step_data.as_slice();
            if step_slice.len() != resp.bytes_read as usize {
                return Err(ZulufsError::Codec(format!(
                    "CraqFetchChunkRaw payload len {} != bytes_read {}",
                    step_slice.len(),
                    resp.bytes_read
                )));
            }
            let logical_len = resp.logical_byte_len;
            if logical_len as usize > CHUNK_SIZE_BYTES {
                return Err(ZulufsError::InvalidArgument(format!(
                    "CraqFetchChunkRaw logical_byte_len {logical_len} exceeds 64 MiB chunk boundary"
                )));
            }
            if logical_len as usize > hard_cap {
                return Err(cap_err(format!(
                    "CraqFetchChunkRaw logical_byte_len {logical_len} exceeds cap {hard_cap} for {chunk_id:?}"
                )));
            }
            let step_end = (cur_off as usize)
                .checked_add(step_slice.len())
                .ok_or_else(|| {
                    ZulufsError::InvalidArgument("CraqFetchChunkRaw offset overflow".into())
                })?;
            if step_end > CHUNK_SIZE_BYTES {
                return Err(ZulufsError::InvalidArgument(format!(
                    "CraqFetchChunkRaw step end {step_end} exceeds 64 MiB chunk boundary"
                )));
            }
            if step_end > hard_cap {
                return Err(cap_err(format!(
                    "CraqFetchChunkRaw step end {step_end} exceeds cap {hard_cap} for {chunk_id:?}"
                )));
            }
            if out.len().saturating_add(step_slice.len()) > hard_cap {
                return Err(cap_err(format!(
                    "CraqFetchChunkRaw buffered length exceeds cap {hard_cap} for {chunk_id:?}"
                )));
            }
            if !step_slice.is_empty() {
                let local_cs = wire_to_local_checksums(&resp.checksums, cur_off, step_slice)?;
                local_cs.verify(cur_off, step_slice)?;
            }

            let bytes_read = resp.bytes_read;
            let next_off = cur_off.saturating_add(bytes_read);
            let done_after_step = bytes_read == 0
                || next_off >= logical_len
                || (requested_len != u32::MAX && remaining.saturating_sub(bytes_read) == 0);

            // P1-3 zero-copy fast path: single-step `<= 2 MiB` RMA pull stays in `PoolSlice`!
            if is_first_step && done_after_step {
                let pinned_resp = match step_data {
                    StepData::Pinned(frozen) => {
                        let len = frozen.len();
                        let segments = if len == 0 {
                            Vec::new()
                        } else {
                            vec![PinnedReadSegment::PoolSlice {
                                buf: frozen,
                                offset: 0,
                                len,
                            }]
                        };
                        PinnedReadResp {
                            chunk_id,
                            committed_version: resp.committed_version,
                            tier: resp.tier,
                            logical_byte_len: resp.logical_byte_len,
                            truncate_seq: resp.truncate_seq,
                            total_len: len,
                            segments,
                        }
                    }
                    StepData::Inline(v) => PinnedReadResp::from_bytes(
                        chunk_id,
                        resp.committed_version,
                        resp.tier,
                        resp.logical_byte_len,
                        resp.truncate_seq,
                        Bytes::from(v),
                    ),
                };
                return Ok((resp, pinned_resp));
            }

            if !step_slice.is_empty() {
                out.extend_from_slice(step_slice);
            }
            is_first_step = false;
            last_meta = resp;
            cur_off = next_off;
            if bytes_read == 0 || cur_off >= logical_len {
                let pinned_resp = PinnedReadResp::from_bytes(
                    chunk_id,
                    last_meta.committed_version,
                    last_meta.tier,
                    last_meta.logical_byte_len,
                    last_meta.truncate_seq,
                    Bytes::from(out),
                );
                return Ok((last_meta, pinned_resp));
            }
            if requested_len != u32::MAX {
                remaining = remaining.saturating_sub(bytes_read);
                if remaining == 0 {
                    let pinned_resp = PinnedReadResp::from_bytes(
                        chunk_id,
                        last_meta.committed_version,
                        last_meta.tier,
                        last_meta.logical_byte_len,
                        last_meta.truncate_seq,
                        Bytes::from(out),
                    );
                    return Ok((last_meta, pinned_resp));
                }
            }
        }
    }

    Err(ZulufsError::TransportClosed(
        "concurrent chunk mutation prevented consistent multi-step CraqFetchChunkRaw snapshot"
            .into(),
    ))
    })
    .await
}

/// Fetches raw chunk bytes from a peer (`CraqFetchChunkRaw = 0x050E`), delegating to the
/// pinned single-step zero-copy reader (`fetch_chunk_raw_pinned_from_peer`).
#[allow(clippy::too_many_arguments)]
pub async fn fetch_chunk_raw_from_peer(
    transport: &Arc<DualModeTransport>,
    pool: &zulufs_io::AlignedBufferPool,
    hop: HopChannel,
    peer_ep: &EndpointAddr,
    chain_id: ChainId,
    chain_epoch: ChainEpoch,
    chunk_id: ChunkId,
    start_offset: u32,
    requested_len: u32,
    min_valid_truncate_seq: u32,
) -> Result<(CraqFetchChunkRawResp, Bytes)> {
    fetch_chunk_raw_from_peer_bounded(
        transport,
        pool,
        hop,
        peer_ep,
        chain_id,
        chain_epoch,
        chunk_id,
        start_offset,
        requested_len,
        min_valid_truncate_seq,
        CHUNK_SIZE_BYTES,
        false,
    )
    .await
}

/// Bounded variant of [`fetch_chunk_raw_from_peer`] rejecting oversized `logical_byte_len` or
/// buffered lengths before allocation/appending.
#[allow(clippy::too_many_arguments)]
pub async fn fetch_chunk_raw_from_peer_bounded(
    transport: &Arc<DualModeTransport>,
    pool: &zulufs_io::AlignedBufferPool,
    hop: HopChannel,
    peer_ep: &EndpointAddr,
    chain_id: ChainId,
    chain_epoch: ChainEpoch,
    chunk_id: ChunkId,
    start_offset: u32,
    requested_len: u32,
    min_valid_truncate_seq: u32,
    max_bytes: usize,
    quota_exceeded_on_cap: bool,
) -> Result<(CraqFetchChunkRawResp, Bytes)> {
    let (meta, pinned) = fetch_chunk_raw_pinned_from_peer_bounded(
        transport,
        pool,
        hop,
        peer_ep,
        chain_id,
        chain_epoch,
        chunk_id,
        start_offset,
        requested_len,
        min_valid_truncate_seq,
        max_bytes,
        quota_exceeded_on_cap,
    )
    .await?;
    Ok((meta, pinned.to_bytes()))
}

impl<K: KvEngine> StorageRpcServer<K> {
    /// Executes a client write on `Head` from a pinned [`PinnedWriteBuf`] (`FixedBufSlice` or
    /// `Bytes`):
    /// - Single-replica chains without `tail_learner` commit directly locally.
    /// - Multi-replica chains run `Head -> Mid -> Tail` (`ClientHop1 -> ChainHop2 -> TailHop3`)
    ///   strictly after `SpliceGate`, RAM `CRC32C` verification, and safe sub-block locking!
    pub(crate) async fn replicate_write_as_head_pinned(
        &self,
        req: &StorageWriteChunkReq,
        data: PinnedWriteBuf,
        checksums: WriteChecksums,
    ) -> Result<StorageWriteChunkResp> {
        self.replicate_write_as_head_inner(req, data, checksums, false)
            .await
    }

    /// Replicates a multi-part `StorageStreamSubblock` assembly directly from its pinned
    /// `<= 2 MiB` [`PinnedWriteBuf`] segments without flattening or cloning a `<= 64 MiB`
    /// `Vec<u8>` (`P1-3`), reusing each segment's already-verified [`WriteChecksums`].
    pub(crate) async fn replicate_stream_parts_as_head(
        &self,
        req: &StorageWriteChunkReq,
        base_offset: u32,
        parts: &mut [(usize, PinnedWriteBuf, WriteChecksums)],
    ) -> Result<StorageWriteChunkResp> {
        self.validate_head_write(req.chain_id, req.chain_epoch)?;
        ensure_chain_spliced(self, req.chain_id, req.chain_epoch).await?;

        let _multi_hop_guard = self
            .head_coord()
            .lock_subblocks(req.chain_id, req.chunk_id, u32::MAX)
            .await;

        if parts.is_empty() {
            return self
                .replicate_single_hop_write_as_head(
                    req.chain_id,
                    req.chain_epoch,
                    req.chunk_id,
                    base_offset,
                    PinnedWriteBuf::Bytes(Bytes::new()),
                    req.truncate_seq,
                    req.min_valid_truncate_seq,
                    WriteChecksums::default(),
                    req.commit_immediately,
                    true,
                )
                .await;
        }

        let mut last_resp = None;
        let num_parts = parts.len();
        for (idx, (rel_off, part, part_cs)) in parts.iter_mut().enumerate() {
            let is_last_part = idx + 1 == num_parts;
            let part_off = base_offset.saturating_add(*rel_off as u32);
            let part_len = part.len();
            if part_len == 0 {
                continue;
            }
            let sb_rem = SUBBLOCK_SIZE_BYTES - (part_off as usize % SUBBLOCK_SIZE_BYTES);
            if part_len <= sb_rem && part_len <= SUBBLOCK_SIZE_BYTES {
                // Detach non-2MiB-aligned pinned stream segments before writing so partial
                // overwrites never hold an extra ClientHop1 page ref while allocating a shadow
                // buffer; full 2 MiB aligned segments remain zero-copy (`can_reuse_pinned`).
                let is_full_aligned_2m = part_off.is_multiple_of(SUBBLOCK_SIZE_BYTES as u32)
                    && part_len == SUBBLOCK_SIZE_BYTES;
                if !is_full_aligned_2m && let PinnedWriteBuf::Pinned(slice) = part {
                    *part = PinnedWriteBuf::Bytes(Bytes::copy_from_slice(slice));
                }
                let resp = self
                    .replicate_single_hop_write_as_head(
                        req.chain_id,
                        req.chain_epoch,
                        req.chunk_id,
                        part_off,
                        part.clone(),
                        req.truncate_seq,
                        req.min_valid_truncate_seq,
                        part_cs.clone(),
                        req.commit_immediately || !is_last_part,
                        true,
                    )
                    .await?;
                last_resp = Some(resp);
            } else {
                // Part straddles a 2 MiB boundary: detach into heap `Bytes` before splitting
                // into aligned sub-block hops so no straddling slice retains a hidden pool pin.
                let bytes = match part {
                    PinnedWriteBuf::Pinned(slice) => {
                        let detached = Bytes::copy_from_slice(slice);
                        *part = PinnedWriteBuf::Bytes(detached.clone());
                        detached
                    }
                    PinnedWriteBuf::Bytes(b) => b.clone(),
                };
                let mut cur = 0usize;
                while cur < bytes.len() {
                    let cur_off = part_off.saturating_add(cur as u32);
                    let rem_sb = SUBBLOCK_SIZE_BYTES - (cur_off as usize % SUBBLOCK_SIZE_BYTES);
                    let step = (bytes.len() - cur).min(rem_sb).min(SUBBLOCK_SIZE_BYTES);
                    let sub = PinnedWriteBuf::Bytes(bytes.slice(cur..cur + step));
                    let cs = WriteChecksums::compute(cur_off, sub.as_slice());
                    let is_final = is_last_part && (cur + step == bytes.len());
                    let resp = self
                        .replicate_single_hop_write_as_head(
                            req.chain_id,
                            req.chain_epoch,
                            req.chunk_id,
                            cur_off,
                            sub,
                            req.truncate_seq,
                            req.min_valid_truncate_seq,
                            cs,
                            req.commit_immediately || !is_final,
                            true,
                        )
                        .await?;
                    last_resp = Some(resp);
                    cur += step;
                }
            }
        }
        last_resp.ok_or_else(|| {
            ZulufsError::InvalidArgument("StorageStreamSubblock produced empty commit".into())
        })
    }

    async fn replicate_write_as_head_inner(
        &self,
        req: &StorageWriteChunkReq,
        data: PinnedWriteBuf,
        checksums: WriteChecksums,
        already_locked_full: bool,
    ) -> Result<StorageWriteChunkResp> {
        self.validate_head_write(req.chain_id, req.chain_epoch)?;
        checksums.verify(req.offset, data.as_slice())?;

        // B-P0-5 / R7 P0-2: Ensure `Epoch E+1` splice handshake completed and route ALL chains
        // (including single-replica chains!) through `head_coord` locking, post-NVMe version
        // stamping, and unconditional `tail_4b_gate` + `validate_tail_not_4b_sealed` fencing!
        ensure_chain_spliced(self, req.chain_id, req.chain_epoch).await?;

        // Split writes > 2 MiB into sequential `<= 2 MiB` CRAQ hops so every wire hop satisfies
        // `<= 2 MiB` `BufClass::Size2M` discipline (`P1-6`), locking `u32::MAX` across the multi-hop
        // sequence and committing every hop cleanly across `Tail -> Mid -> Head` (`B-P0-1`: zero
        // stale `v0` hydration on Hop 2, zero Head/Tail commit divergence).
        let mut cur_off = req.offset;
        let mut cursor = 0usize;
        let total = data.len();
        let multi_hop = total > SUBBLOCK_SIZE_BYTES
            || (total > 0
                && (req.offset as usize % SUBBLOCK_SIZE_BYTES) + total > SUBBLOCK_SIZE_BYTES);
        let (mut single_data_opt, multi_bytes) = if multi_hop {
            let detached = match data {
                PinnedWriteBuf::Pinned(slice) => Bytes::copy_from_slice(&slice),
                PinnedWriteBuf::Bytes(b) => b,
            };
            (None, Some(detached))
        } else {
            (Some(data), None)
        };
        let _multi_hop_guard = if multi_hop && !already_locked_full {
            Some(
                self.head_coord()
                    .lock_subblocks(req.chain_id, req.chunk_id, u32::MAX)
                    .await,
            )
        } else {
            None
        };
        let locked_full = already_locked_full || _multi_hop_guard.is_some();
        let mut last_resp;

        loop {
            let step_len = if total == 0 {
                0
            } else {
                // Align step to 2 MiB sub-block boundary when splitting large writes!
                let sb_rem = SUBBLOCK_SIZE_BYTES - (cur_off as usize % SUBBLOCK_SIZE_BYTES);
                (total - cursor).min(sb_rem).min(SUBBLOCK_SIZE_BYTES)
            };
            let step_data = if step_len == 0 {
                PinnedWriteBuf::Bytes(Bytes::new())
            } else if !multi_hop {
                single_data_opt.take().expect("single hop data present")
            } else {
                let bytes = multi_bytes.as_ref().expect("multi hop bytes present");
                PinnedWriteBuf::Bytes(bytes.slice(cursor..cursor + step_len))
            };
            let step_cs = if total <= SUBBLOCK_SIZE_BYTES && cursor == 0 {
                checksums.clone()
            } else {
                WriteChecksums::compute(cur_off, step_data.as_slice())
            };
            let is_final_hop = cursor + step_len >= total;
            let resp = self
                .replicate_single_hop_write_as_head(
                    req.chain_id,
                    req.chain_epoch,
                    req.chunk_id,
                    cur_off,
                    step_data,
                    req.truncate_seq,
                    req.min_valid_truncate_seq,
                    step_cs,
                    req.commit_immediately || !is_final_hop,
                    locked_full,
                )
                .await?;
            last_resp = resp;
            cursor += step_len;
            cur_off = cur_off.saturating_add(step_len as u32);
            if is_final_hop {
                break;
            }
        }

        Ok(last_resp)
    }

    #[allow(clippy::too_many_arguments)]
    async fn replicate_single_hop_write_as_head(
        &self,
        chain_id: ChainId,
        chain_epoch: ChainEpoch,
        chunk_id: ChunkId,
        offset: u32,
        data: PinnedWriteBuf,
        truncate_seq: u32,
        min_valid_truncate_seq: u32,
        checksums: WriteChecksums,
        commit_immediately: bool,
        already_locked_full: bool,
    ) -> Result<StorageWriteChunkResp> {
        // P0-3 / B-P0-4: Acquire sub-block lock and re-verify `compute_safe_lock_mask` until
        // stable, forcing `u32::MAX` whenever an `O_TRUNC` (`min_valid_truncate_seq`) supersedes
        // pre-truncate metadata so replacement serializes cleanly across the chain!
        let mut lock_guard = None;
        let active_fresh = if already_locked_full {
            self.validate_head_write(chain_id, chain_epoch)?;
            let fresh_meta = self
                .target()
                .meta_store()
                .get_chunk_meta(&**self.target().kv(), chain_id, chunk_id)
                .await?;
            fresh_meta.filter(|m| m.truncate_seq >= min_valid_truncate_seq)
        } else {
            let prior_meta = self
                .target()
                .meta_store()
                .get_chunk_meta(&**self.target().kv(), chain_id, chunk_id)
                .await?;
            let supersedes_prior = prior_meta
                .as_ref()
                .is_some_and(|m| m.truncate_seq < min_valid_truncate_seq);
            let active_prior = prior_meta
                .as_ref()
                .filter(|m| m.truncate_seq >= min_valid_truncate_seq);
            let mut lock_mask =
                compute_safe_lock_mask(active_prior, offset, data.len(), supersedes_prior);
            loop {
                let guard = self
                    .head_coord()
                    .lock_subblocks(chain_id, chunk_id, lock_mask)
                    .await;
                self.validate_head_write(chain_id, chain_epoch)?;
                let fresh_meta = self
                    .target()
                    .meta_store()
                    .get_chunk_meta(&**self.target().kv(), chain_id, chunk_id)
                    .await?;
                let supersedes_fresh = fresh_meta
                    .as_ref()
                    .is_some_and(|m| m.truncate_seq < min_valid_truncate_seq);
                let active = fresh_meta
                    .as_ref()
                    .filter(|m| m.truncate_seq >= min_valid_truncate_seq);
                let needed = compute_safe_lock_mask(active, offset, data.len(), supersedes_fresh);
                if (needed & !lock_mask) == 0 {
                    lock_guard = Some(guard);
                    break fresh_meta.filter(|m| m.truncate_seq >= min_valid_truncate_seq);
                }
                drop(guard);
                lock_mask |= needed;
            }
        };

        let is_tiny_v1 =
            active_fresh.is_none() && (offset as usize + data.len()) <= TINY_KV_MAX_BYTES;
        let sb_mask = touched_subblock_mask(offset, data.len()).max(1);
        let (members_pre, tail_learner_pre) =
            self.chain_members_and_learner(chain_id, chain_epoch)?;
        let retain_for_forward = members_pre.len() > 1 || tail_learner_pre.is_some();

        // 1. Persist local `Dirty(assigned_version)` on `Head` (`HopChannel::ClientHop1`), stamping
        //    `(assigned_version, prev_chunk_version)` strictly AFTER slot allocation and NVMe I/O
        //    succeed so local `ENOSPC`/`EIO` leaves `0` version holes (`P0-2`).
        //    Also guard against caller cancellation across the worker dispatch boundary:
        //    - If cancelled before stamping, `stamp_gate` flips to `Cancelled` so the worker
        //      never stamps a version or persists a `Dirty` shadow.
        //    - If cancelled (or local KV commit fails) after stamping, reconcile the abandoned
        //      version and reseed `head_coord` before allowing subsequent writes.
        let (cancel_next_peer, cancel_tail_ep) =
            match self.chain_members_and_learner(chain_id, chain_epoch) {
                Ok((members, _)) => {
                    let next_peer = members
                        .get(1)
                        .and_then(|&t| self.target_endpoint(t).ok().map(|ep| (t, ep)));
                    let tail_ep = members
                        .last()
                        .filter(|&&t| t != self.target_id())
                        .and_then(|&t| self.target_endpoint(t).ok());
                    (next_peer, tail_ep)
                }
                Err(_) => (None, None),
            };
        let stamp_gate = Arc::new(parking_lot::Mutex::new(HeadStampGateState::Pending));
        let stamp_gate_c = Arc::clone(&stamp_gate);
        let head_coord = Arc::clone(self.head_coord());
        let stamper: Arc<crate::worker::slice_write::HeadVersionStamper> =
            Arc::new(move |eff_committed: ChunkVersion, alloc_seq: u64| {
                let mut gate = stamp_gate_c.lock();
                if matches!(*gate, HeadStampGateState::Cancelled) {
                    return Err(ZulufsError::TransportClosed(
                        "Head write cancelled before version stamping".into(),
                    ));
                }
                let pair = head_coord.stamp_next_version(
                    chain_id,
                    chunk_id,
                    chain_epoch,
                    eff_committed,
                    alloc_seq,
                    truncate_seq,
                    min_valid_truncate_seq,
                );
                *gate = HeadStampGateState::Stamped(pair.0);
                Ok(pair)
            });
        let (data_bytes, pinned_opt) = data.into_parts();
        let wreq = DurableWriteReq {
            chain_id,
            chunk_id,
            chain_epoch,
            offset,
            data: data_bytes,
            truncate_seq,
            min_valid_truncate_seq,
            checksums: checksums.clone(),
            commit_immediately: false,
            hop_channel: HopChannel::ClientHop1,
            assigned_version: None,
        };
        let mut cancel_guard = HeadLocalWriteCancelGuard {
            stamp_gate: Arc::clone(&stamp_gate),
            target: Arc::clone(self.target()),
            head_coord: Arc::clone(self.head_coord()),
            peer_client: Arc::clone(self.peer_client()),
            peer_signer: self.storage_peer_auth_snapshot().1,
            next_peer: cancel_next_peer.clone(),
            tail_ep: cancel_tail_ep.clone(),
            chain_id,
            chain_epoch,
            chunk_id,
            min_valid_truncate_seq,
            lock_guard: lock_guard.take(),
            armed: true,
        };
        let write_res = self
            .target()
            .write_durable_with_head_stamper(wreq, stamper, pinned_opt, retain_for_forward)
            .await;
        lock_guard = cancel_guard.disarm();
        let (local_dirty, prev_chunk_version, ret_bytes, ret_pinned) = match write_res {
            Ok(quad) => quad,
            Err(err) => {
                let stamped_ver = match *stamp_gate.lock() {
                    HeadStampGateState::Stamped(ver) => Some(ver),
                    HeadStampGateState::Pending | HeadStampGateState::Cancelled => None,
                };
                if let Some(abandoned_ver) = stamped_ver {
                    if let Some((next_tid, ref next_ep)) = cancel_next_peer {
                        self.rollback_whole_chain_from_head(
                            next_tid,
                            next_ep,
                            chain_id,
                            chain_epoch,
                            chunk_id,
                            min_valid_truncate_seq,
                            lock_guard.take(),
                            abandoned_ver,
                        )
                        .await;
                    } else {
                        self.rollback_single_replica_head(chain_id, chunk_id, lock_guard.take())
                            .await;
                    }
                }
                return Err(err);
            }
        };
        let assigned_version = local_dirty.version;
        let data = match ret_pinned {
            Some(p) => PinnedWriteBuf::Pinned(p),
            None => PinnedWriteBuf::Bytes(ret_bytes),
        };

        // 2. Forward to downstream peer (next member or `tail_learner` if Head == Tail).
        let (members, tail_learner) = self.chain_members_and_learner(chain_id, chain_epoch)?;
        let next_peer_opt = members.get(1).copied();

        let (final_committed_ver, final_tier, final_len, committed) =
            if let Some(next_tid) = next_peer_opt {
                self.validate_head_write(chain_id, chain_epoch)?;
                let next_ep = self.target_endpoint(next_tid)?;
                let wire_cs = local_to_wire_checksums(&checksums);
                let (auth_flag, peer_signer_snap) = self.storage_peer_auth_snapshot();
                let fwd_hdr = WireFrameHeader::new(
                    RpcOpCode::CraqForwardWrite as u16,
                    auth_flag,
                    0,
                    chain_epoch,
                    assigned_version,
                    0,
                    0,
                )
                .with_chain_scope(chain_id, chain_epoch, false);
                let resp_bytes = match send_craq_pinned_rpc(
                self.peer_client(),
                self.target().pool(),
                HopChannel::ClientHop1,
                &next_ep,
                fwd_hdr,
                &data,
                |inline_data, rma_window| {
                    let fwd_req = CraqForwardWriteReq {
                        chain_id,
                        chain_epoch,
                        chunk_id,
                        assigned_version,
                        prev_chunk_version,
                        offset,
                        len: data.len() as u32,
                        subblock_mask: sb_mask,
                        truncate_seq,
                        min_valid_truncate_seq,
                        checksums: wire_cs.clone(),
                        is_tiny_v1,
                        commit_immediately,
                        inline_data,
                        rma_window,
                    };
                    let inner = zulufs_common::encode_compact_bytes(&fwd_req)?;
                    Ok(crate::rpc_server::StorageRpcServer::<K>::seal_storage_peer_bytes_with_seed(
                        peer_signer_snap.as_ref(),
                        next_tid,
                        RpcOpCode::CraqForwardWrite as u16,
                        fwd_hdr.auth_context(),
                        &inner,
                    ))
                },
            )
            .await
            {
                Ok(b) => b,
                Err(
                    e @ ZulufsError::NoSpaceSoftWatermark { .. }
                    | e @ ZulufsError::NoSpaceHard { .. }
                    | e @ ZulufsError::StaleTruncateSeq { .. }
                    | e @ ZulufsError::ChunkRedirectedRefreshMeta { .. }
                    | e @ ZulufsError::InvalidArgument(_),
                ) => {
                    self.rollback_whole_chain_from_head(
                        next_tid,
                        &next_ep,
                        chain_id,
                        chain_epoch,
                        chunk_id,
                        min_valid_truncate_seq,
                        lock_guard.take(),
                        assigned_version,
                    )
                    .await;
                    return Err(e);
                }
                Err(e) => return Err(e),
            };
                let fwd_resp: CraqForwardWriteResp = zulufs_common::decode_compact(&resp_bytes)?;

                if commit_immediately && !fwd_resp.committed {
                    // Downstream Tail timed out or was rolled back by a sibling failure: drive
                    // authoritative Tail-ceiling rollback across Tail -> Mid -> Head (`B-P0-1`)!
                    self.rollback_whole_chain_from_head(
                        next_tid,
                        &next_ep,
                        chain_id,
                        chain_epoch,
                        chunk_id,
                        min_valid_truncate_seq,
                        lock_guard.take(),
                        assigned_version,
                    )
                    .await;
                    return Err(ZulufsError::TransportClosed(
                        "CRAQ downstream write did not commit cleanly".into(),
                    ));
                }

                if commit_immediately && fwd_resp.committed {
                    let clean = self
                        .target()
                        .commit_clean_up_to_scoped(
                            chain_id,
                            chunk_id,
                            fwd_resp.committed_version,
                            HopChannel::ClientHop1,
                        )
                        .await?;
                    (
                        clean.committed_version,
                        clean.tier,
                        clean.logical_byte_len,
                        true,
                    )
                } else {
                    (
                        assigned_version,
                        local_dirty.tier,
                        local_dirty.logical_byte_len,
                        false,
                    )
                }
            } else if commit_immediately {
                // Single active member (`Head == Tail`, with or without `tail_learner`): ALWAYS hold
                // `tail_4b_gate` read guard and validate `validate_tail_not_4b_sealed` across commit +
                // optional `4b` forward so `E_old -> E_4b -> E_promoted` can never lose a write (`R7 P0-1`)!
                let _tail_4b_rg = self.tail_4b_gate(chain_id).read_owned().await;
                if let Err(e) = self.validate_tail_not_4b_sealed(chain_id, chain_epoch, true) {
                    drop(_tail_4b_rg);
                    self.rollback_single_replica_head(chain_id, chunk_id, lock_guard.take())
                        .await;
                    return Err(e);
                }
                let clean = match self
                    .target()
                    .commit_clean_up_to_scoped(
                        chain_id,
                        chunk_id,
                        assigned_version,
                        HopChannel::ClientHop1,
                    )
                    .await
                {
                    Ok(c) if c.committed_version >= assigned_version => c,
                    Ok(_) => {
                        drop(_tail_4b_rg);
                        self.rollback_single_replica_head(chain_id, chunk_id, lock_guard.take())
                            .await;
                        return Err(ZulufsError::TransportClosed(
                            "single-replica CRAQ write did not commit cleanly".into(),
                        ));
                    }
                    Err(e) => {
                        drop(_tail_4b_rg);
                        self.rollback_single_replica_head(chain_id, chunk_id, lock_guard.take())
                            .await;
                        return Err(e);
                    }
                };
                if let Some(learner_tid) = tail_learner {
                    self.forward_write_to_4b_learner_cb(
                        learner_tid,
                        chain_id,
                        chain_epoch,
                        chunk_id,
                        assigned_version,
                        prev_chunk_version,
                        offset,
                        &data,
                        sb_mask,
                        truncate_seq,
                        min_valid_truncate_seq,
                        &checksums,
                        is_tiny_v1,
                    )
                    .await;
                }
                (
                    clean.committed_version,
                    clean.tier,
                    clean.logical_byte_len,
                    true,
                )
            } else {
                (
                    assigned_version,
                    local_dirty.tier,
                    local_dirty.logical_byte_len,
                    false,
                )
            };

        Ok(StorageWriteChunkResp {
            chunk_id,
            version: final_committed_ver,
            tier: final_tier,
            logical_byte_len: final_len,
            committed,
        })
    }

    /// Handles `CraqForwardWrite` (`0x0508`) on `Mid`, `Tail`, and `4b. TailSyncing` learner!
    pub(crate) async fn handle_craq_forward_write(
        &self,
        ctx: &RpcContext,
        payload: Bytes,
    ) -> Result<Bytes> {
        let (sender, pending_nonce, payload) =
            self.peel_storage_peer_auth_unrecorded(ctx, payload).await?;
        let req: CraqForwardWriteReq = zulufs_common::decode_compact(&payload)?;
        let (members, tail_learner) =
            self.chain_members_and_learner(req.chain_id, req.chain_epoch)?;
        let my_tid = self.target_id();
        authorize_upstream_craq_sender(sender, &members, tail_learner, my_tid, "CraqForwardWrite")?;
        self.commit_peer_auth_nonce(pending_nonce)?;
        let recv_hop = if tail_learner == Some(my_tid) {
            HopChannel::AdminBg
        } else if members.last() == Some(&my_tid) {
            HopChannel::TailHop3
        } else {
            HopChannel::ChainHop2
        };
        let recv_pool = self
            .target()
            .pool_for_slice(self.target().slice_for_chunk(req.chunk_id))?;
        let data = receive_craq_payload_pinned(
            ctx,
            &recv_pool,
            recv_hop,
            req.len,
            &req.inline_data,
            req.rma_window,
        )
        .await?;
        let checksums = wire_to_local_checksums(&req.checksums, req.offset, data.as_slice())?;
        checksums.verify(req.offset, data.as_slice())?;

        // Role A: `4b. TailSyncing` learner receiving synchronous forward from `Tail` (`R3 P0-4`).
        if tail_learner == Some(my_tid) {
            self.validate_member_or_learner(req.chain_id, req.chain_epoch)?;
            let local_meta = self
                .target()
                .meta_store()
                .get_chunk_meta(&**self.target().kv(), req.chain_id, req.chunk_id)
                .await?;
            let local_committed = local_meta
                .as_ref()
                .filter(|m| m.truncate_seq >= req.min_valid_truncate_seq)
                .map_or(ChunkVersion::ZERO, |m| m.committed_version);

            // R3 P0-4: If `prev_version > local_committed` (or non-zero prev while local is missing),
            // pull the full authoritative chunk at `>= assigned_version` from `Tail` so intermediate
            // writes are never lost and the 250ms CB never livelocks!
            if req.prev_chunk_version > local_committed
                || (req.prev_chunk_version != ChunkVersion::ZERO
                    && local_committed == ChunkVersion::ZERO)
            {
                let tail_tid = *members.last().ok_or(ZulufsError::StaleChainEpoch {
                    expected: req.chain_epoch,
                    actual: req.chain_epoch,
                })?;
                let tail_ep = self.target_endpoint(tail_tid)?;
                let (raw_meta, full_bytes) = fetch_chunk_raw_from_peer(
                    self.peer_client(),
                    self.target().pool(),
                    HopChannel::AdminBg,
                    &tail_ep,
                    req.chain_id,
                    req.chain_epoch,
                    req.chunk_id,
                    0,
                    u32::MAX,
                    req.min_valid_truncate_seq,
                )
                .await?;
                let installed = self
                    .target()
                    .install_full_chunk_snapshot_scoped(
                        req.chain_id,
                        req.chunk_id,
                        raw_meta.committed_version,
                        raw_meta.truncate_seq,
                        &full_bytes,
                        HopChannel::AdminBg,
                    )
                    .await?;
                let resp = CraqForwardWriteResp {
                    chunk_id: req.chunk_id,
                    committed_version: installed.committed_version,
                    clean_subblock_mask: u32::MAX,
                    tier: installed.tier,
                    logical_byte_len: installed.logical_byte_len,
                    committed: true,
                };
                return Ok(Bytes::from(zulufs_common::encode_compact(&resp)?));
            }

            // Consume `data` by value on `4b` learner so `write_blocks_with_crcs` drops the last
            // `AdminBg` `FixedBufSlice` ref immediately after NVMe write finishes!
            let (data_bytes, pinned_opt) = data.into_parts();
            let wreq = DurableWriteReq {
                chain_id: req.chain_id,
                chunk_id: req.chunk_id,
                chain_epoch: req.chain_epoch,
                offset: req.offset,
                data: data_bytes,
                truncate_seq: req.truncate_seq,
                min_valid_truncate_seq: req.min_valid_truncate_seq,
                checksums,
                commit_immediately: true,
                hop_channel: HopChannel::AdminBg,
                assigned_version: Some((req.assigned_version, req.prev_chunk_version)),
            };
            let wresp = self.target().write_durable_pinned(wreq, pinned_opt).await?;
            let resp = CraqForwardWriteResp {
                chunk_id: req.chunk_id,
                committed_version: wresp.version,
                clean_subblock_mask: req.subblock_mask,
                tier: wresp.tier,
                logical_byte_len: wresp.logical_byte_len,
                committed: true,
            };
            return Ok(Bytes::from(zulufs_common::encode_compact(&resp)?));
        }

        // Role B: Active chain member (`Mid` or `Tail`).
        self.validate_replica_admin(req.chain_id, req.chain_epoch)?;
        // B-P0-5: Ensure `Mid` (and `Tail`) completed `Epoch E+1` splice handshake BEFORE staging
        // any new-epoch `dsh/` so prior-epoch aborted shadows on `Mid` never cause ghost commits!
        ensure_chain_spliced(self, req.chain_id, req.chain_epoch).await?;
        let Some(pos) = members.iter().position(|&t| t == my_tid) else {
            return Err(ZulufsError::StaleChainEpoch {
                expected: req.chain_epoch,
                actual: req.chain_epoch,
            });
        };
        let is_tail = pos + 1 == members.len();
        let hop = if is_tail {
            HopChannel::TailHop3
        } else {
            HopChannel::ChainHop2
        };

        // B-P0-2 / R7 P0-1: Refuse staging new writes on `Tail` if `E_4b` is sealed or epoch moved!
        if is_tail {
            self.validate_tail_not_4b_sealed(req.chain_id, req.chain_epoch, false)?;
        }

        // Persist local `Dirty(assigned_version)` BEFORE forwarding downstream or committing!
        // On `Tail`, snapshot `tail_learner_data` (if any) and move `data` by value into
        // `write_durable_pinned` so `TailHop3` releases its `2 MiB` page immediately inside
        // `write_blocks_with_crcs` (preventing both single-page CRC starvation and out-of-order
        // `tail_queue` waiter deadlock!).
        // On `Mid`, transfer ownership via `write_durable_pinned_returning` so shadow allocation
        // can detach the pinned ingestion page under pressure without a duplicate stack ref.
        let (tail_learner_data, data_for_mid, local_dirty) = if is_tail {
            let learner_copy = if tail_learner.is_some() {
                Some(Bytes::copy_from_slice(data.as_slice()))
            } else {
                None
            };
            let (data_bytes, pinned_opt) = data.into_parts();
            let wreq = DurableWriteReq {
                chain_id: req.chain_id,
                chunk_id: req.chunk_id,
                chain_epoch: req.chain_epoch,
                offset: req.offset,
                data: data_bytes,
                truncate_seq: req.truncate_seq,
                min_valid_truncate_seq: req.min_valid_truncate_seq,
                checksums: checksums.clone(),
                commit_immediately: false,
                hop_channel: hop,
                assigned_version: Some((req.assigned_version, req.prev_chunk_version)),
            };
            let ld = self.target().write_durable_pinned(wreq, pinned_opt).await?;
            (learner_copy, None, ld)
        } else {
            let (data_bytes, pinned_opt) = data.into_parts();
            let wreq = DurableWriteReq {
                chain_id: req.chain_id,
                chunk_id: req.chunk_id,
                chain_epoch: req.chain_epoch,
                offset: req.offset,
                data: data_bytes,
                truncate_seq: req.truncate_seq,
                min_valid_truncate_seq: req.min_valid_truncate_seq,
                checksums: checksums.clone(),
                commit_immediately: false,
                hop_channel: hop,
                assigned_version: Some((req.assigned_version, req.prev_chunk_version)),
            };
            let (ld, ret_bytes, ret_pinned) = self
                .target()
                .write_durable_pinned_returning(wreq, pinned_opt)
                .await?;
            let retained = match ret_pinned {
                Some(p) => PinnedWriteBuf::Pinned(p),
                None => PinnedWriteBuf::Bytes(ret_bytes),
            };
            (None, Some(retained), ld)
        };

        if is_tail {
            if !req.commit_immediately {
                // B-P2-3: Caller staged a dirty write without immediate CommitClean; keep shadow
                // uncommitted on `Tail` until a subsequent `commit_immediately` or `CraqCommitClean`.
                let resp = CraqForwardWriteResp {
                    chunk_id: req.chunk_id,
                    committed_version: ChunkVersion::ZERO,
                    clean_subblock_mask: 0,
                    tier: local_dirty.tier,
                    logical_byte_len: local_dirty.logical_byte_len,
                    committed: false,
                };
                return Ok(Bytes::from(zulufs_common::encode_compact(&resp)?));
            }
            // Tail: strictly ordered prefix-complete CommitClean retirement!
            let fresh = self
                .target()
                .meta_store()
                .get_chunk_meta(&**self.target().kv(), req.chain_id, req.chunk_id)
                .await?;
            let eff_committed = fresh
                .as_ref()
                .filter(|m| m.truncate_seq >= req.min_valid_truncate_seq)
                .map_or(ChunkVersion::ZERO, |m| m.committed_version);

            let ready = self.tail_queue().enqueue_and_drain_contiguous(
                req.chain_id,
                req.chunk_id,
                eff_committed,
                req.assigned_version,
                req.prev_chunk_version,
                req.subblock_mask,
                req.truncate_seq,
                req.min_valid_truncate_seq,
            );
            let (committed_ver, clean_mask, tier, logical_len, committed) = match ready {
                Ok((target_ver, mask)) => {
                    let _tail_4b_rg = self.tail_4b_gate(req.chain_id).read_owned().await;
                    if let Err(e) =
                        self.validate_tail_not_4b_sealed(req.chain_id, req.chain_epoch, false)
                    {
                        let _ = self
                            .target()
                            .rollback_specific_dirty_version_scoped(
                                req.chain_id,
                                req.chunk_id,
                                req.assigned_version,
                            )
                            .await;
                        return Err(e);
                    }
                    let clean = self
                        .target()
                        .commit_clean_up_to_scoped(
                            req.chain_id,
                            req.chunk_id,
                            target_ver,
                            HopChannel::TailHop3,
                        )
                        .await?;
                    self.tail_queue().mark_committed_and_notify(
                        req.chain_id,
                        req.chunk_id,
                        clean.committed_version,
                    );
                    // Synchronous `4b` forwarding with `250 ms` CB (`P0-5`, `P1-4`, `B-P0-2`)!
                    if let (Some(learner_tid), Some(learner_bytes)) =
                        (tail_learner, tail_learner_data.as_deref())
                    {
                        self.forward_write_to_4b_learner_cb(
                            learner_tid,
                            req.chain_id,
                            req.chain_epoch,
                            req.chunk_id,
                            req.assigned_version,
                            req.prev_chunk_version,
                            req.offset,
                            learner_bytes,
                            req.subblock_mask,
                            req.truncate_seq,
                            req.min_valid_truncate_seq,
                            &checksums,
                            req.is_tiny_v1,
                        )
                        .await;
                    }
                    (
                        clean.committed_version,
                        mask,
                        clean.tier,
                        clean.logical_byte_len,
                        true,
                    )
                }
                Err(mut wait_notify) => {
                    // Out-of-order concurrent disjoint `2 MiB` sub-block arrived at `Tail` ahead
                    // of its predecessor: pin+enable Notify BEFORE checking DB/queue, and actively
                    // drain any newly contiguous prefix so waiters never stall (`P0-2`)!
                    let wait_deadline = std::time::Instant::now() + Duration::from_secs(5);
                    loop {
                        self.validate_replica_admin(req.chain_id, req.chain_epoch)?;
                        let cur_notify = Arc::clone(&wait_notify);
                        let mut notified = std::pin::pin!(cur_notify.notified());
                        notified.as_mut().enable();

                        // R5 P2-1: Check `cur_committed >= req.assigned_version` BEFORE checking
                        // `is_4b_epoch_sealed` so an already-committed write is never misreported
                        // as `StaleChainEpoch` if `E_4b` sealed right after a sibling retired it!
                        let cur = self
                            .target()
                            .meta_store()
                            .get_chunk_meta(&**self.target().kv(), req.chain_id, req.chunk_id)
                            .await?;
                        let cur_committed = cur
                            .as_ref()
                            .filter(|m| m.truncate_seq >= req.min_valid_truncate_seq)
                            .map_or(ChunkVersion::ZERO, |m| m.committed_version);
                        if let Some(m) = cur
                            && cur_committed >= req.assigned_version
                        {
                            let _tail_4b_rg = if tail_learner.is_some() {
                                Some(self.tail_4b_gate(req.chain_id).read_owned().await)
                            } else {
                                None
                            };
                            if let (Some(learner_tid), Some(learner_bytes)) =
                                (tail_learner, tail_learner_data.as_deref())
                                && !self.is_4b_epoch_sealed(req.chain_id, req.chain_epoch)
                            {
                                self.forward_write_to_4b_learner_cb(
                                    learner_tid,
                                    req.chain_id,
                                    req.chain_epoch,
                                    req.chunk_id,
                                    req.assigned_version,
                                    req.prev_chunk_version,
                                    req.offset,
                                    learner_bytes,
                                    req.subblock_mask,
                                    req.truncate_seq,
                                    req.min_valid_truncate_seq,
                                    &checksums,
                                    req.is_tiny_v1,
                                )
                                .await;
                            }
                            break (
                                m.committed_version,
                                req.subblock_mask,
                                m.tier,
                                m.logical_byte_len,
                                true,
                            );
                        }
                        if let Err(e) =
                            self.validate_tail_not_4b_sealed(req.chain_id, req.chain_epoch, false)
                        {
                            let _ = self
                                .target()
                                .rollback_specific_dirty_version_scoped(
                                    req.chain_id,
                                    req.chunk_id,
                                    req.assigned_version,
                                )
                                .await;
                            return Err(e);
                        }
                        if let Some((target_ver, _mask)) = self.tail_queue().try_drain_contiguous(
                            req.chain_id,
                            req.chunk_id,
                            cur_committed,
                            req.min_valid_truncate_seq,
                        ) {
                            let _tail_4b_rg = self.tail_4b_gate(req.chain_id).read_owned().await;
                            if let Err(e) = self.validate_tail_not_4b_sealed(
                                req.chain_id,
                                req.chain_epoch,
                                false,
                            ) {
                                let _ = self
                                    .target()
                                    .rollback_specific_dirty_version_scoped(
                                        req.chain_id,
                                        req.chunk_id,
                                        req.assigned_version,
                                    )
                                    .await;
                                return Err(e);
                            }
                            let clean = self
                                .target()
                                .commit_clean_up_to_scoped(
                                    req.chain_id,
                                    req.chunk_id,
                                    target_ver,
                                    HopChannel::TailHop3,
                                )
                                .await?;
                            self.tail_queue().mark_committed_and_notify(
                                req.chain_id,
                                req.chunk_id,
                                clean.committed_version,
                            );
                            if clean.committed_version >= req.assigned_version {
                                if let (Some(learner_tid), Some(learner_bytes)) =
                                    (tail_learner, tail_learner_data.as_deref())
                                {
                                    self.forward_write_to_4b_learner_cb(
                                        learner_tid,
                                        req.chain_id,
                                        req.chain_epoch,
                                        req.chunk_id,
                                        req.assigned_version,
                                        req.prev_chunk_version,
                                        req.offset,
                                        learner_bytes,
                                        req.subblock_mask,
                                        req.truncate_seq,
                                        req.min_valid_truncate_seq,
                                        &checksums,
                                        req.is_tiny_v1,
                                    )
                                    .await;
                                }
                                break (
                                    clean.committed_version,
                                    req.subblock_mask,
                                    clean.tier,
                                    clean.logical_byte_len,
                                    true,
                                );
                            }
                            continue;
                        }
                        // If our shadow was rolled back by a whole-chain rollback (`B-P0-2`),
                        // exit immediately instead of sleeping until the 5 s deadline!
                        let shadow_still_present = self
                            .target()
                            .meta_store()
                            .scan_dirty_shadows_for_chunk(
                                &**self.target().kv(),
                                req.chain_id,
                                req.chunk_id,
                            )
                            .await?
                            .iter()
                            .any(|d| d.version == req.assigned_version);
                        if !shadow_still_present {
                            break (
                                cur_committed,
                                0,
                                local_dirty.tier,
                                local_dirty.logical_byte_len,
                                false,
                            );
                        }
                        let rem =
                            wait_deadline.saturating_duration_since(std::time::Instant::now());
                        if rem.is_zero() {
                            break (
                                cur_committed,
                                0,
                                local_dirty.tier,
                                local_dirty.logical_byte_len,
                                false,
                            );
                        }
                        let _ = tokio::time::timeout(rem.min(Duration::from_millis(50)), notified)
                            .await;
                        if let Some(n) = self.tail_queue().waiter_for_version(
                            req.chain_id,
                            req.chunk_id,
                            req.assigned_version,
                        ) {
                            wait_notify = n;
                        }
                    }
                }
            };

            let resp = CraqForwardWriteResp {
                chunk_id: req.chunk_id,
                committed_version: committed_ver,
                clean_subblock_mask: clean_mask,
                tier,
                logical_byte_len: logical_len,
                committed,
            };
            return Ok(Bytes::from(zulufs_common::encode_compact(&resp)?));
        }

        // Mid: forward to `members[pos + 1]`, then commit prefix-complete clean on ACK!
        let data = data_for_mid.expect("Mid retains data for downstream CRAQ forwarding");
        let next_tid = members[pos + 1];
        self.validate_replica_admin(req.chain_id, req.chain_epoch)?;
        let next_ep = self.target_endpoint(next_tid)?;
        let (auth_flag, peer_signer_snap) = self.storage_peer_auth_snapshot();
        let fwd_hdr = WireFrameHeader::new(
            RpcOpCode::CraqForwardWrite as u16,
            auth_flag,
            0,
            req.chain_epoch,
            req.assigned_version,
            0,
            0,
        )
        .with_chain_scope(req.chain_id, req.chain_epoch, false);
        let resp_bytes = match send_craq_pinned_rpc(
            self.peer_client(),
            self.target().pool(),
            HopChannel::ChainHop2,
            &next_ep,
            fwd_hdr,
            &data,
            |inline_data, rma_window| {
                let mut next_req = req.clone();
                next_req.inline_data = inline_data;
                next_req.rma_window = rma_window;
                let inner = zulufs_common::encode_compact_bytes(&next_req)?;
                Ok(
                    crate::rpc_server::StorageRpcServer::<K>::seal_storage_peer_bytes_with_seed(
                        peer_signer_snap.as_ref(),
                        next_tid,
                        RpcOpCode::CraqForwardWrite as u16,
                        fwd_hdr.auth_context(),
                        &inner,
                    ),
                )
            },
        )
        .await
        {
            Ok(b) => b,
            Err(
                e @ ZulufsError::NoSpaceSoftWatermark { .. }
                | e @ ZulufsError::NoSpaceHard { .. }
                | e @ ZulufsError::StaleTruncateSeq { .. }
                | e @ ZulufsError::ChunkRedirectedRefreshMeta { .. }
                | e @ ZulufsError::InvalidArgument(_),
            ) => {
                // B-P0-2: Downstream definitely rejected `req.assigned_version` (e.g., Tail ENOSPC):
                // immediately roll back THIS exact shadow on `Mid` so it can never ghost-commit!
                let _ = self
                    .target()
                    .rollback_specific_dirty_version_scoped(
                        req.chain_id,
                        req.chunk_id,
                        req.assigned_version,
                    )
                    .await;
                return Err(e);
            }
            Err(e) => return Err(e),
        };
        let downstream: CraqForwardWriteResp = zulufs_common::decode_compact(&resp_bytes)?;

        if downstream.committed && downstream.committed_version != ChunkVersion::ZERO {
            let _ = self
                .target()
                .commit_clean_up_to_scoped(
                    req.chain_id,
                    req.chunk_id,
                    downstream.committed_version,
                    HopChannel::ChainHop2,
                )
                .await?;
        } else if req.commit_immediately && !downstream.committed {
            let _ = self
                .target()
                .rollback_specific_dirty_version_scoped(
                    req.chain_id,
                    req.chunk_id,
                    req.assigned_version,
                )
                .await;
        }
        Ok(resp_bytes)
    }

    /// Synchronous `250 ms` circuit-breaker forward from `Tail` to `4b. TailSyncing` learner (`P0-5`, `P1-2`).
    /// Uses `HopChannel::AdminBg` and detaches asynchronously via `PlacementDetachTailLearner` (`0x020C`)
    /// so slow/stalled learners NEVER starve `TailHop3` or block foreground writes!
    #[allow(clippy::too_many_arguments)]
    async fn forward_write_to_4b_learner_cb(
        &self,
        learner_tid: TargetId,
        chain_id: ChainId,
        chain_epoch: ChainEpoch,
        chunk_id: ChunkId,
        assigned_version: ChunkVersion,
        prev_chunk_version: ChunkVersion,
        offset: u32,
        data: &[u8],
        subblock_mask: u32,
        truncate_seq: u32,
        min_valid_truncate_seq: u32,
        checksums: &WriteChecksums,
        is_tiny_v1: bool,
    ) {
        if self.is_4b_learner_detached(chain_id, chain_epoch, learner_tid) {
            return;
        }
        let Ok(learner_ep) = self.target_endpoint(learner_tid) else {
            self.spawn_detach_slow_4b_learner(
                chain_id,
                chain_epoch,
                learner_tid,
                "learner endpoint missing",
            );
            return;
        };
        let wire_cs = local_to_wire_checksums(checksums);
        let (auth_flag, peer_signer_snap) = self.storage_peer_auth_snapshot();
        let hdr = WireFrameHeader::new(
            RpcOpCode::CraqForwardWrite as u16,
            auth_flag,
            0,
            chain_epoch,
            assigned_version,
            0,
            0,
        )
        .with_chain_scope(chain_id, chain_epoch, false);
        let fut = send_craq_payload_rpc(
            self.peer_client(),
            self.target().pool(),
            HopChannel::AdminBg,
            &learner_ep,
            hdr,
            data,
            |inline_data, rma_window| {
                let fwd = CraqForwardWriteReq {
                    chain_id,
                    chain_epoch,
                    chunk_id,
                    assigned_version,
                    prev_chunk_version,
                    offset,
                    len: data.len() as u32,
                    subblock_mask,
                    truncate_seq,
                    min_valid_truncate_seq,
                    checksums: wire_cs.clone(),
                    is_tiny_v1,
                    commit_immediately: true,
                    inline_data,
                    rma_window,
                };
                let inner = zulufs_common::encode_compact_bytes(&fwd)?;
                Ok(
                    crate::rpc_server::StorageRpcServer::<K>::seal_storage_peer_bytes_with_seed(
                        peer_signer_snap.as_ref(),
                        learner_tid,
                        RpcOpCode::CraqForwardWrite as u16,
                        hdr.auth_context(),
                        &inner,
                    ),
                )
            },
        );
        match tokio::time::timeout(TAIL_LEARNER_CB_TIMEOUT, fut).await {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => {
                self.spawn_detach_slow_4b_learner(
                    chain_id,
                    chain_epoch,
                    learner_tid,
                    &format!("4b forward error: {e}"),
                );
            }
            Err(_) => {
                self.spawn_detach_slow_4b_learner(
                    chain_id,
                    chain_epoch,
                    learner_tid,
                    "4b forward exceeded 250ms CB timeout",
                );
            }
        }
    }

    pub(crate) async fn detach_slow_4b_learner(
        &self,
        chain_id: ChainId,
        learner_target: TargetId,
        reason: &str,
    ) {
        let req = DetachTailLearnerReq {
            chain_id,
            learner_target,
            reason: reason.to_owned(),
        };
        let _ = self
            .call_meta_leader_public::<_, DetachTailLearnerResp>(
                RpcOpCode::PlacementDetachTailLearner,
                &req,
            )
            .await;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HeadStampGateState {
    Pending,
    Cancelled,
    Stamped(ChunkVersion),
}

struct HeadLocalWriteCancelGuard<K: KvEngine> {
    stamp_gate: Arc<parking_lot::Mutex<HeadStampGateState>>,
    target: Arc<StorageTarget<K>>,
    head_coord: Arc<ChunkHeadCoordinator>,
    peer_client: Arc<DualModeTransport>,
    peer_signer: Option<(TargetId, crate::rpc_server::ZeroizingKey)>,
    next_peer: Option<(TargetId, EndpointAddr)>,
    tail_ep: Option<EndpointAddr>,
    chain_id: ChainId,
    chain_epoch: ChainEpoch,
    chunk_id: ChunkId,
    min_valid_truncate_seq: u32,
    lock_guard: Option<SubblockLockGuard>,
    armed: bool,
}

impl<K: KvEngine> HeadLocalWriteCancelGuard<K> {
    fn disarm(&mut self) -> Option<SubblockLockGuard> {
        self.armed = false;
        self.lock_guard.take()
    }
}

impl<K: KvEngine> Drop for HeadLocalWriteCancelGuard<K> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let stamped_ver = {
            let mut gate = self.stamp_gate.lock();
            match *gate {
                HeadStampGateState::Pending => {
                    *gate = HeadStampGateState::Cancelled;
                    return;
                }
                HeadStampGateState::Cancelled => return,
                HeadStampGateState::Stamped(ver) => ver,
            }
        };
        let lock_guard = self.lock_guard.take();
        let target = Arc::clone(&self.target);
        let head_coord = Arc::clone(&self.head_coord);
        let peer_client = Arc::clone(&self.peer_client);
        let peer_signer = self.peer_signer.take();
        let next_peer = self.next_peer.take();
        let tail_ep = self.tail_ep.take();
        let chain_id = self.chain_id;
        let chain_epoch = self.chain_epoch;
        let chunk_id = self.chunk_id;
        let min_valid_truncate_seq = self.min_valid_truncate_seq;
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                if let Some((next_tid, ref next_ep)) = next_peer {
                    reconcile_head_with_downstream(
                        &target,
                        &head_coord,
                        &peer_client,
                        peer_signer.as_ref(),
                        next_tid,
                        next_ep,
                        tail_ep.as_ref(),
                        chain_id,
                        chain_epoch,
                        chunk_id,
                        min_valid_truncate_seq,
                        lock_guard,
                        stamped_ver,
                        true,
                    )
                    .await;
                } else {
                    reconcile_single_replica_head_inner(
                        &target,
                        &head_coord,
                        chain_id,
                        chunk_id,
                        lock_guard,
                        true,
                    )
                    .await;
                }
            });
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn send_chain_rollback_uncommitted_with_client(
    peer_client: &Arc<DualModeTransport>,
    peer_signer: Option<&(TargetId, crate::rpc_server::ZeroizingKey)>,
    next_tid: TargetId,
    next_ep: &EndpointAddr,
    chain_id: ChainId,
    chain_epoch: ChainEpoch,
    chunk_id: ChunkId,
    committed_ceiling: ChunkVersion,
) -> Result<ChunkVersion> {
    let req = CraqCommitCleanReq {
        chain_id,
        chain_epoch,
        chunk_id,
        committed_version: committed_ceiling,
        clean_subblock_mask: 0,
        rollback_uncommitted_above: true,
    };
    let mut hdr = WireFrameHeader::new(
        RpcOpCode::CraqCommitClean as u16,
        0,
        0,
        chain_epoch,
        committed_ceiling,
        0,
        0,
    )
    .with_chain_scope(chain_id, chain_epoch, false);
    let inner = zulufs_common::encode_compact(&req)?;
    let payload = if let Some((sender_tid, seed)) = peer_signer {
        hdr.flags |= zulufs_common::WIRE_FLAG_HAS_AUTH_ENVELOPE;
        Bytes::from(zulufs_common::seal_storage_peer_payload(
            StoragePeerSender::Target(*sender_tid),
            seed.as_bytes(),
            next_tid,
            hdr.op_code,
            hdr.auth_context(),
            zulufs_common::current_wall_ms(),
            &inner,
        ))
    } else {
        Bytes::from(inner)
    };
    let raw = peer_client.call_rpc(next_ep, hdr, payload).await?;
    let resp: CraqCommitCleanResp = zulufs_common::decode_compact(&raw)?;
    Ok(resp.committed_version)
}

async fn reconcile_single_replica_head_inner<K: KvEngine>(
    target: &StorageTarget<K>,
    head_coord: &ChunkHeadCoordinator,
    chain_id: ChainId,
    chunk_id: ChunkId,
    lock_guard: Option<SubblockLockGuard>,
    acquire_full_if_none: bool,
) {
    let _full_guard = match lock_guard {
        Some(g) => Some(head_coord.upgrade_to_full(g).await),
        None if acquire_full_if_none => Some(
            head_coord
                .lock_subblocks(chain_id, chunk_id, u32::MAX)
                .await,
        ),
        None => None,
    };
    let local_committed = target
        .rollback_uncommitted_above_local_scoped(chain_id, chunk_id, ChunkVersion::ZERO)
        .await
        .map_or(ChunkVersion::ZERO, |(_, v)| v);
    let cur_tseq = target
        .meta_store()
        .get_chunk_meta(&**target.kv(), chain_id, chunk_id)
        .await
        .ok()
        .flatten()
        .map_or(0, |m| m.truncate_seq);
    head_coord.reseed_version(chain_id, chunk_id, local_committed, cur_tseq);
}

#[allow(clippy::too_many_arguments)]
async fn reconcile_head_with_downstream<K: KvEngine>(
    target: &StorageTarget<K>,
    head_coord: &ChunkHeadCoordinator,
    peer_client: &Arc<DualModeTransport>,
    peer_signer: Option<&(TargetId, crate::rpc_server::ZeroizingKey)>,
    next_tid: TargetId,
    next_ep: &EndpointAddr,
    tail_ep: Option<&EndpointAddr>,
    chain_id: ChainId,
    chain_epoch: ChainEpoch,
    chunk_id: ChunkId,
    min_valid_truncate_seq: u32,
    lock_guard: Option<SubblockLockGuard>,
    failed_version: ChunkVersion,
    acquire_full_if_none: bool,
) {
    let _full_guard = if let Some(g) = lock_guard {
        if failed_version != ChunkVersion::ZERO {
            let wakeup_ceiling = ChunkVersion::new(
                failed_version.epoch,
                zulufs_common::SliceSeq(failed_version.seq.0.saturating_sub(1)),
            );
            let _ = send_chain_rollback_uncommitted_with_client(
                peer_client,
                peer_signer,
                next_tid,
                next_ep,
                chain_id,
                chain_epoch,
                chunk_id,
                wakeup_ceiling,
            )
            .await;
        }
        Some(head_coord.upgrade_to_full(g).await)
    } else if acquire_full_if_none {
        if failed_version != ChunkVersion::ZERO {
            let wakeup_ceiling = ChunkVersion::new(
                failed_version.epoch,
                zulufs_common::SliceSeq(failed_version.seq.0.saturating_sub(1)),
            );
            let _ = send_chain_rollback_uncommitted_with_client(
                peer_client,
                peer_signer,
                next_tid,
                next_ep,
                chain_id,
                chain_epoch,
                chunk_id,
                wakeup_ceiling,
            )
            .await;
        }
        Some(
            head_coord
                .lock_subblocks(chain_id, chunk_id, u32::MAX)
                .await,
        )
    } else {
        None
    };
    match send_chain_rollback_uncommitted_with_client(
        peer_client,
        peer_signer,
        next_tid,
        next_ep,
        chain_id,
        chain_epoch,
        chunk_id,
        ChunkVersion::ZERO,
    )
    .await
    {
        Ok(tail_committed) => {
            if tail_committed != ChunkVersion::ZERO {
                match target
                    .commit_clean_up_to_scoped(
                        chain_id,
                        chunk_id,
                        tail_committed,
                        HopChannel::ClientHop1,
                    )
                    .await
                {
                    Ok(_)
                    | Err(ZulufsError::ChunkNotFound(_))
                    | Err(ZulufsError::InvalidArgument(_)) => {}
                    Err(_) => {}
                }
            }
            let _ = target
                .rollback_dirty_above_scoped(chain_id, chunk_id, tail_committed)
                .await;
            // R6 P0-2: If `Head` still trails `tail_committed` (e.g., an earlier sibling
            // committed on `Tail` without committing on `Head`), repair from `Tail` snapshot!
            let local_after = target
                .meta_store()
                .get_chunk_meta(&**target.kv(), chain_id, chunk_id)
                .await
                .ok()
                .flatten();
            let local_ver = local_after
                .as_ref()
                .map_or(ChunkVersion::ZERO, |m| m.committed_version);
            if local_ver < tail_committed
                && let Some(tail_ep) = tail_ep
                && let Ok((raw_meta, bytes)) = fetch_chunk_raw_from_peer(
                    peer_client,
                    target.pool(),
                    HopChannel::AdminBg,
                    tail_ep,
                    chain_id,
                    chain_epoch,
                    chunk_id,
                    0,
                    u32::MAX,
                    0,
                )
                .await
            {
                let _ = target
                    .install_full_chunk_snapshot_scoped(
                        chain_id,
                        chunk_id,
                        raw_meta.committed_version,
                        raw_meta.truncate_seq,
                        &bytes,
                        HopChannel::AdminBg,
                    )
                    .await;
            }
            let cur_meta = target
                .meta_store()
                .get_chunk_meta(&**target.kv(), chain_id, chunk_id)
                .await
                .ok()
                .flatten();
            let cur_ver = cur_meta
                .as_ref()
                .map_or(ChunkVersion::ZERO, |m| m.committed_version);
            let cur_tseq = cur_meta.as_ref().map_or(0, |m| m.truncate_seq);
            head_coord.reseed_version(chain_id, chunk_id, cur_ver.max(tail_committed), cur_tseq);
        }
        Err(_) => {
            // Downstream unreachable/stale-epoch: remove our definitely-uncommitted shadow,
            // and reseed `head_coord` only if no other local shadows remain.
            let _ = target
                .rollback_specific_dirty_version_scoped(chain_id, chunk_id, failed_version)
                .await;
            let remaining_dsh = target
                .meta_store()
                .scan_dirty_shadows_for_chunk(&**target.kv(), chain_id, chunk_id)
                .await
                .unwrap_or_default();
            if remaining_dsh.is_empty() {
                let cur_meta = target
                    .meta_store()
                    .get_chunk_meta(&**target.kv(), chain_id, chunk_id)
                    .await
                    .ok()
                    .flatten();
                let local_ver = cur_meta
                    .as_ref()
                    .filter(|m| m.truncate_seq >= min_valid_truncate_seq)
                    .map_or(ChunkVersion::ZERO, |m| m.committed_version);
                let local_tseq = cur_meta.as_ref().map_or(0, |m| m.truncate_seq);
                head_coord.reseed_version(chain_id, chunk_id, local_ver, local_tseq);
            }
        }
    }
}

impl<K: KvEngine> StorageRpcServer<K> {
    #[allow(clippy::too_many_arguments)]
    async fn send_chain_rollback_uncommitted(
        &self,
        next_tid: TargetId,
        next_ep: &EndpointAddr,
        chain_id: ChainId,
        chain_epoch: ChainEpoch,
        chunk_id: ChunkId,
        committed_ceiling: ChunkVersion,
    ) -> Result<ChunkVersion> {
        let peer_signer = self.storage_peer_auth_snapshot().1;
        send_chain_rollback_uncommitted_with_client(
            self.peer_client(),
            peer_signer.as_ref(),
            next_tid,
            next_ep,
            chain_id,
            chain_epoch,
            chunk_id,
            committed_ceiling,
        )
        .await
    }

    /// Cleans up uncommitted shadows and reseeds `head_coord` on a single-replica (`Head == Tail`)
    /// failure, atomically upgrading any partial sub-block lock to `u32::MAX` first so concurrent
    /// disjoint-2 MiB siblings drain without leaving predecessor gaps (`R8 P0-1`).
    async fn rollback_single_replica_head(
        &self,
        chain_id: ChainId,
        chunk_id: ChunkId,
        lock_guard: Option<SubblockLockGuard>,
    ) {
        reconcile_single_replica_head_inner(
            self.target(),
            self.head_coord(),
            chain_id,
            chunk_id,
            lock_guard,
            false,
        )
        .await;
    }

    /// Drives authoritative `Tail`-ceiling rollback across `Tail -> Mid -> Head` (`B-P0-1`, `R6 P0-2`):
    /// 1. When partial `lock_guard` is held (siblings may be in flight), sends a wakeup probe with
    ///    ceiling `failed_version - 1` so parked waiters `>= failed_version` wake without touching
    ///    any earlier in-flight sibling `< failed_version`.
    /// 2. Atomically upgrades `lock_guard` via `upgrade_to_full` (blocking newcomers while active
    ///    siblings drain).
    /// 3. Executes the final `Tail`-authoritative reconciliation (`committed_version = ZERO`):
    ///    commits local shadows `<= tail_committed`, rolls back strictly `> tail_committed`,
    ///    repairs from `Tail` snapshot if `local_ver < tail_committed`, and reseeds `head_coord`.
    #[allow(clippy::too_many_arguments)]
    async fn rollback_whole_chain_from_head(
        &self,
        next_tid: TargetId,
        next_ep: &EndpointAddr,
        chain_id: ChainId,
        chain_epoch: ChainEpoch,
        chunk_id: ChunkId,
        min_valid_truncate_seq: u32,
        lock_guard: Option<SubblockLockGuard>,
        failed_version: ChunkVersion,
    ) {
        let tail_ep = self
            .chain_members_and_learner(chain_id, chain_epoch)
            .ok()
            .and_then(|(members, _)| {
                members
                    .last()
                    .copied()
                    .filter(|&tid| tid != self.target_id())
            })
            .and_then(|tail_tid| self.target_endpoint(tail_tid).ok());
        let peer_signer = self.storage_peer_auth_snapshot().1;
        reconcile_head_with_downstream(
            self.target(),
            self.head_coord(),
            self.peer_client(),
            peer_signer.as_ref(),
            next_tid,
            next_ep,
            tail_ep.as_ref(),
            chain_id,
            chain_epoch,
            chunk_id,
            min_valid_truncate_seq,
            lock_guard,
            failed_version,
            false,
        )
        .await;
    }

    /// Handles explicit `CraqCommitClean` (`0x0509`), including `Tail`-authoritative whole-chain
    /// uncommitted-shadow rollback (`req.rollback_uncommitted_above == true`, `B-P0-1`) forwarded
    /// `Mid -> Tail` with commit-then-rollback reconciliation on the return path!
    pub(crate) async fn handle_craq_commit_clean(
        &self,
        ctx: &RpcContext,
        payload: Bytes,
    ) -> Result<Bytes> {
        let (sender, pending_nonce, payload) =
            self.peel_storage_peer_auth_unrecorded(ctx, payload).await?;
        let req: CraqCommitCleanReq = zulufs_common::decode_compact(&payload)?;
        self.validate_replica_admin(req.chain_id, req.chain_epoch)?;
        let (members, tail_learner) =
            self.chain_members_and_learner(req.chain_id, req.chain_epoch)?;
        let pos = members.iter().position(|&t| t == self.target_id()).ok_or(
            ZulufsError::StaleChainEpoch {
                expected: req.chain_epoch,
                actual: req.chain_epoch,
            },
        )?;
        if let Some(s) = sender {
            let ok = pos > 0 && s == StoragePeerSender::Target(members[pos - 1]);
            if !ok {
                return Err(ZulufsError::PermissionDenied(format!(
                    "CraqCommitClean rejected unauthorized sender {s:?} (expected immediate upstream)"
                )));
            }
        }
        self.commit_peer_auth_nonce(pending_nonce)?;
        let committed_version = if req.rollback_uncommitted_above {
            if let Some(&next_tid) = members.get(pos + 1) {
                let next_ep = self.target_endpoint(next_tid)?;
                let tail_committed = self
                    .send_chain_rollback_uncommitted(
                        next_tid,
                        &next_ep,
                        req.chain_id,
                        req.chain_epoch,
                        req.chunk_id,
                        req.committed_version,
                    )
                    .await?;
                if tail_committed != ChunkVersion::ZERO {
                    match self
                        .target()
                        .commit_clean_up_to_scoped(
                            req.chain_id,
                            req.chunk_id,
                            tail_committed,
                            HopChannel::ChainHop2,
                        )
                        .await
                    {
                        Ok(_)
                        | Err(ZulufsError::ChunkNotFound(_))
                        | Err(ZulufsError::InvalidArgument(_)) => {}
                        Err(e) => return Err(e),
                    }
                }
                // R6 P0-2: Respect `req.committed_version` floor during pre-upgrade wakeup probes
                // so earlier in-flight siblings `< failed_version` are NEVER deleted on `Mid`!
                let effective_ceiling = tail_committed.max(req.committed_version);
                let _ = self
                    .target()
                    .rollback_dirty_above_scoped(req.chain_id, req.chunk_id, effective_ceiling)
                    .await?;
                // On the final authoritative pass (`req.committed_version == ZERO`), if `Mid`
                // still trails `tail_committed`, pull & install authoritative snapshot from `Tail`!
                if req.committed_version == ChunkVersion::ZERO
                    && tail_committed != ChunkVersion::ZERO
                {
                    let local_ver = self
                        .target()
                        .meta_store()
                        .get_chunk_meta(&**self.target().kv(), req.chain_id, req.chunk_id)
                        .await?
                        .map_or(ChunkVersion::ZERO, |m| m.committed_version);
                    if local_ver < tail_committed
                        && let Some(&tail_tid) = members.last()
                    {
                        let tail_ep = self.target_endpoint(tail_tid)?;
                        let (raw_meta, bytes) = fetch_chunk_raw_from_peer(
                            self.peer_client(),
                            self.target().pool(),
                            HopChannel::AdminBg,
                            &tail_ep,
                            req.chain_id,
                            req.chain_epoch,
                            req.chunk_id,
                            0,
                            u32::MAX,
                            0,
                        )
                        .await?;
                        let _ = self
                            .target()
                            .install_full_chunk_snapshot_scoped(
                                req.chain_id,
                                req.chunk_id,
                                raw_meta.committed_version,
                                raw_meta.truncate_seq,
                                &bytes,
                                HopChannel::AdminBg,
                            )
                            .await?;
                    }
                }
                if req.committed_version == ChunkVersion::ZERO {
                    self.tail_queue().reset_chunk(req.chain_id, req.chunk_id);
                } else {
                    self.tail_queue()
                        .prune_above(req.chain_id, req.chunk_id, effective_ceiling);
                }
                tail_committed
            } else {
                // R6 P0-2: Read `local_committed` and roll back strictly `> local_committed.max(req.committed_version)`
                // atomically under `slice.state.lock()` on `Tail`!
                let (_dropped, local_committed) = self
                    .target()
                    .rollback_uncommitted_above_local_scoped(
                        req.chain_id,
                        req.chunk_id,
                        req.committed_version,
                    )
                    .await?;
                if req.committed_version == ChunkVersion::ZERO {
                    self.tail_queue().reset_chunk(req.chain_id, req.chunk_id);
                } else {
                    self.tail_queue().prune_above(
                        req.chain_id,
                        req.chunk_id,
                        local_committed.max(req.committed_version),
                    );
                }
                local_committed
            }
        } else if let Some(&next_tid) = members.get(pos + 1) {
            ensure_chain_spliced(self, req.chain_id, req.chain_epoch).await?;
            let next_ep = self.target_endpoint(next_tid)?;
            let hdr = WireFrameHeader::new(
                RpcOpCode::CraqCommitClean as u16,
                0,
                0,
                req.chain_epoch,
                req.committed_version,
                0,
                0,
            )
            .with_chain_scope(req.chain_id, req.chain_epoch, false);
            let (hdr, sealed_payload) = self.seal_storage_peer_frame(next_tid, hdr, payload);
            let raw = self
                .peer_client()
                .call_rpc(&next_ep, hdr, sealed_payload)
                .await?;
            let downstream: CraqCommitCleanResp = zulufs_common::decode_compact(&raw)?;
            let target_ver = if downstream.committed_version != ChunkVersion::ZERO {
                downstream.committed_version
            } else {
                req.committed_version
            };
            let clean = self
                .target()
                .commit_clean_up_to_scoped(
                    req.chain_id,
                    req.chunk_id,
                    target_ver,
                    HopChannel::ChainHop2,
                )
                .await?;
            clean.committed_version
        } else {
            // R5 P1-2 / R7 P0-1: Unconditionally enforce `ensure_chain_spliced`, `tail_4b_gate`,
            // `validate_tail_not_4b_sealed`, and optional `4b` reconciliation on `Tail`!
            ensure_chain_spliced(self, req.chain_id, req.chain_epoch).await?;
            let _tail_4b_rg = self.tail_4b_gate(req.chain_id).read_owned().await;
            self.validate_tail_not_4b_sealed(req.chain_id, req.chain_epoch, false)?;
            let clean = self
                .target()
                .commit_clean_up_to_scoped(
                    req.chain_id,
                    req.chunk_id,
                    req.committed_version,
                    HopChannel::TailHop3,
                )
                .await?;
            self.tail_queue().mark_committed_and_notify(
                req.chain_id,
                req.chunk_id,
                clean.committed_version,
            );
            if let Some(learner_tid) = tail_learner {
                // Trigger gap-fill snapshot install on `4b` learner under `250 ms` CB (`prev == committed_version`
                // forces full-chunk pull from `Tail` whenever `learner` trails `clean.committed_version`)!
                let empty_cs = WriteChecksums::compute(0, &[]);
                self.forward_write_to_4b_learner_cb(
                    learner_tid,
                    req.chain_id,
                    req.chain_epoch,
                    req.chunk_id,
                    clean.committed_version,
                    clean.committed_version,
                    0,
                    &[],
                    u32::MAX,
                    clean.truncate_seq,
                    clean.truncate_seq,
                    &empty_cs,
                    false,
                )
                .await;
            }
            clean.committed_version
        };
        let resp = CraqCommitCleanResp {
            applied: true,
            committed_version,
        };
        Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
    }

    /// Replicates `StorageTruncateChunk` (`Head -> Mid -> Tail` + `4b` `250 ms` CB).
    pub(crate) async fn replicate_truncate_as_head(
        &self,
        req: &StorageTruncateChunkReq,
    ) -> Result<StorageTruncateChunkResp> {
        // P1-3: Block `read_only_degraded` and stale/non-Head truncate requests!
        self.validate_head_write(req.chain_id, req.chain_epoch)?;
        // B-P0-5 / R7 P0-2: Ensure splice completed and route single-replica chains through
        // `head_coord` + `tail_4b_gate` + `validate_tail_not_4b_sealed`!
        ensure_chain_spliced(self, req.chain_id, req.chain_epoch).await?;

        let _guard = self
            .head_coord()
            .lock_subblocks(req.chain_id, req.chunk_id, u32::MAX)
            .await;
        // Re-validate lease/epoch under lock (`P1-3`).
        self.validate_head_write(req.chain_id, req.chain_epoch)?;
        let (members, tail_learner) =
            self.chain_members_and_learner(req.chain_id, req.chain_epoch)?;

        let mut active_dsh = self
            .target()
            .meta_store()
            .scan_dirty_shadows_for_chunk(&**self.target().kv(), req.chain_id, req.chunk_id)
            .await?;
        // B-P0-1: Under `u32::MAX` lock, zero sibling writes are active on `Head`; reconcile any
        // leftover dirty shadows against authoritative `Tail` before stamping `Truncate`!
        if !active_dsh.is_empty() {
            if let Some(&next_tid) = members.get(1)
                && let Ok(next_ep) = self.target_endpoint(next_tid)
            {
                self.rollback_whole_chain_from_head(
                    next_tid,
                    &next_ep,
                    req.chain_id,
                    req.chain_epoch,
                    req.chunk_id,
                    0,
                    None,
                    ChunkVersion::ZERO,
                )
                .await;
            } else if members.len() <= 1 {
                let _ = self
                    .target()
                    .rollback_uncommitted_above_local_scoped(
                        req.chain_id,
                        req.chunk_id,
                        ChunkVersion::ZERO,
                    )
                    .await;
            }
            active_dsh = self
                .target()
                .meta_store()
                .scan_dirty_shadows_for_chunk(&**self.target().kv(), req.chain_id, req.chunk_id)
                .await?;
        }
        let fresh = self
            .target()
            .meta_store()
            .get_chunk_meta(&**self.target().kv(), req.chain_id, req.chunk_id)
            .await?;
        if fresh.is_none() && active_dsh.is_empty() {
            return Err(ZulufsError::ChunkNotFound(req.chunk_id));
        }
        // B-P2-2: Check tombstone/frozen BEFORE stamping `head_coord` so failed staging leaves 0 version holes!
        if let Some(ref m) = fresh
            && (m.state_flags & (CHUNK_STATE_REDIRECTED_TOMBSTONE | CHUNK_STATE_WRITE_FROZEN)) != 0
        {
            let new_chain_id = self
                .target()
                .meta_store()
                .get_redirect_hint(&**self.target().kv(), req.chain_id, req.chunk_id)
                .await?;
            return Err(ZulufsError::ChunkRedirectedRefreshMeta {
                chunk_id: req.chunk_id,
                new_chain_id,
            });
        }
        if let Some(ref m) = fresh
            && active_dsh.is_empty()
            && ((req.truncate_seq > 0 && req.truncate_seq <= m.truncate_seq)
                || req.new_len >= m.logical_byte_len)
        {
            return Ok(StorageTruncateChunkResp {
                old_len: m.logical_byte_len,
                new_len: m.logical_byte_len,
                freed_2m_subblocks: 0,
                zeroed_4k_sectors: 0,
            });
        }
        let old_len = fresh.as_ref().map_or(0, |m| m.logical_byte_len);
        let old_sb_count = fresh
            .as_ref()
            .map_or(0, |m| m.subblock_valid_bitmap.count_ones());
        let eff_committed = fresh
            .as_ref()
            .map_or(ChunkVersion::ZERO, |m| m.committed_version);
        let fresh_tseq = fresh.as_ref().map_or(0, |m| m.truncate_seq);
        let alloc_seq = self
            .target()
            .allocate_slice_seq_for_chunk(req.chunk_id)
            .await?;
        let (assigned_version, prev_chunk_version) = self.head_coord().stamp_next_version(
            req.chain_id,
            req.chunk_id,
            req.chain_epoch,
            eff_committed,
            alloc_seq,
            req.truncate_seq,
            0,
        );

        if let Err(err) = self
            .target()
            .stage_dirty_truncate_scoped(
                req.chain_id,
                req.chunk_id,
                assigned_version,
                prev_chunk_version,
                req.new_len,
                req.truncate_seq,
                0,
            )
            .await
        {
            self.head_coord()
                .reseed_version(req.chain_id, req.chunk_id, eff_committed, fresh_tseq);
            return Err(err);
        }

        if let Some(&next_tid) = members.get(1) {
            let next_ep = self.target_endpoint(next_tid)?;
            let fwd = CraqForwardTruncateReq {
                chain_id: req.chain_id,
                chain_epoch: req.chain_epoch,
                chunk_id: req.chunk_id,
                assigned_version,
                prev_chunk_version,
                new_len: req.new_len,
                truncate_seq: req.truncate_seq,
                min_valid_truncate_seq: 0,
            };
            let hdr = WireFrameHeader::new(
                RpcOpCode::CraqForwardTruncate as u16,
                0,
                0,
                req.chain_epoch,
                assigned_version,
                0,
                0,
            )
            .with_chain_scope(req.chain_id, req.chain_epoch, false);
            let inner = Bytes::from(zulufs_common::encode_compact(&fwd)?);
            let (hdr, fwd_payload) = self.seal_storage_peer_frame(next_tid, hdr, inner);
            let raw = match self
                .peer_client()
                .call_rpc(&next_ep, hdr, fwd_payload)
                .await
            {
                Ok(b) => b,
                Err(
                    e @ ZulufsError::NoSpaceSoftWatermark { .. }
                    | e @ ZulufsError::NoSpaceHard { .. }
                    | e @ ZulufsError::StaleTruncateSeq { .. }
                    | e @ ZulufsError::ChunkRedirectedRefreshMeta { .. }
                    | e @ ZulufsError::InvalidArgument(_)
                    | e @ ZulufsError::ChunkNotFound(_),
                ) => {
                    self.rollback_whole_chain_from_head(
                        next_tid,
                        &next_ep,
                        req.chain_id,
                        req.chain_epoch,
                        req.chunk_id,
                        0,
                        None,
                        assigned_version,
                    )
                    .await;
                    return Err(e);
                }
                Err(e) => return Err(e),
            };
            let resp: CraqForwardTruncateResp = zulufs_common::decode_compact(&raw)?;
            let _ = self
                .target()
                .commit_clean_up_to_scoped(
                    req.chain_id,
                    req.chunk_id,
                    resp.committed_version,
                    HopChannel::ClientHop1,
                )
                .await?;
            Ok(StorageTruncateChunkResp {
                old_len,
                new_len: resp.new_len,
                freed_2m_subblocks: resp.freed_2m_subblocks,
                zeroed_4k_sectors: resp.zeroed_4k_sectors,
            })
        } else {
            let _tail_4b_rg = self.tail_4b_gate(req.chain_id).read_owned().await;
            if let Err(e) = self.validate_tail_not_4b_sealed(req.chain_id, req.chain_epoch, true) {
                let _ = self
                    .target()
                    .rollback_specific_dirty_version_scoped(
                        req.chain_id,
                        req.chunk_id,
                        assigned_version,
                    )
                    .await;
                self.head_coord().reseed_version(
                    req.chain_id,
                    req.chunk_id,
                    eff_committed,
                    fresh_tseq,
                );
                return Err(e);
            }
            let clean = match self
                .target()
                .commit_clean_up_to_scoped(
                    req.chain_id,
                    req.chunk_id,
                    assigned_version,
                    HopChannel::ClientHop1,
                )
                .await
            {
                Ok(c) if c.committed_version >= assigned_version => c,
                Ok(c) => {
                    let _ = self
                        .target()
                        .rollback_specific_dirty_version_scoped(
                            req.chain_id,
                            req.chunk_id,
                            assigned_version,
                        )
                        .await;
                    self.head_coord().reseed_version(
                        req.chain_id,
                        req.chunk_id,
                        eff_committed,
                        fresh_tseq,
                    );
                    return Err(ZulufsError::InvalidArgument(format!(
                        "CRAQ single-member truncate predecessor gap at {assigned_version:?} (committed {:?})",
                        c.committed_version
                    )));
                }
                Err(e) => {
                    let _ = self
                        .target()
                        .rollback_specific_dirty_version_scoped(
                            req.chain_id,
                            req.chunk_id,
                            assigned_version,
                        )
                        .await;
                    self.head_coord().reseed_version(
                        req.chain_id,
                        req.chunk_id,
                        eff_committed,
                        fresh_tseq,
                    );
                    return Err(e);
                }
            };
            let freed_2m_subblocks =
                old_sb_count.saturating_sub(clean.subblock_valid_bitmap.count_ones());
            if let Some(learner_tid) = tail_learner {
                self.forward_truncate_to_4b_learner_cb(
                    learner_tid,
                    &CraqForwardTruncateReq {
                        chain_id: req.chain_id,
                        chain_epoch: req.chain_epoch,
                        chunk_id: req.chunk_id,
                        assigned_version,
                        prev_chunk_version,
                        new_len: req.new_len,
                        truncate_seq: req.truncate_seq,
                        min_valid_truncate_seq: 0,
                    },
                )
                .await;
            }
            Ok(StorageTruncateChunkResp {
                old_len,
                new_len: clean.logical_byte_len,
                freed_2m_subblocks,
                zeroed_4k_sectors: 0,
            })
        }
    }

    pub(crate) async fn handle_craq_forward_truncate(
        &self,
        ctx: &RpcContext,
        payload: Bytes,
    ) -> Result<Bytes> {
        let (sender, pending_nonce, payload) =
            self.peel_storage_peer_auth_unrecorded(ctx, payload).await?;
        let req: CraqForwardTruncateReq = zulufs_common::decode_compact(&payload)?;
        let (members, tail_learner) =
            self.chain_members_and_learner(req.chain_id, req.chain_epoch)?;
        let my_tid = self.target_id();
        authorize_upstream_craq_sender(
            sender,
            &members,
            tail_learner,
            my_tid,
            "CraqForwardTruncate",
        )?;
        self.commit_peer_auth_nonce(pending_nonce)?;

        if tail_learner == Some(my_tid) {
            self.validate_member_or_learner(req.chain_id, req.chain_epoch)?;
            let local_meta = self
                .target()
                .meta_store()
                .get_chunk_meta(&**self.target().kv(), req.chain_id, req.chunk_id)
                .await?;
            let local_committed = local_meta
                .as_ref()
                .filter(|m| m.truncate_seq >= req.min_valid_truncate_seq)
                .map_or(ChunkVersion::ZERO, |m| m.committed_version);
            // P1-2: Gap-fill `4b` learner from `Tail` when `prev_chunk_version` trails local state!
            if req.prev_chunk_version > local_committed
                || (req.prev_chunk_version != ChunkVersion::ZERO
                    && local_committed == ChunkVersion::ZERO)
            {
                let tail_tid = *members.last().ok_or(ZulufsError::StaleChainEpoch {
                    expected: req.chain_epoch,
                    actual: req.chain_epoch,
                })?;
                let tail_ep = self.target_endpoint(tail_tid)?;
                match fetch_chunk_raw_from_peer(
                    self.peer_client(),
                    self.target().pool(),
                    HopChannel::AdminBg,
                    &tail_ep,
                    req.chain_id,
                    req.chain_epoch,
                    req.chunk_id,
                    0,
                    u32::MAX,
                    req.min_valid_truncate_seq,
                )
                .await
                {
                    Ok((raw_meta, full_bytes)) => {
                        let installed = self
                            .target()
                            .install_full_chunk_snapshot_scoped(
                                req.chain_id,
                                req.chunk_id,
                                raw_meta.committed_version,
                                raw_meta.truncate_seq,
                                &full_bytes,
                                HopChannel::AdminBg,
                            )
                            .await?;
                        let resp = CraqForwardTruncateResp {
                            old_len: installed.logical_byte_len,
                            new_len: installed.logical_byte_len,
                            freed_2m_subblocks: 0,
                            zeroed_4k_sectors: 0,
                            committed_version: installed.committed_version,
                        };
                        return Ok(Bytes::from(zulufs_common::encode_compact(&resp)?));
                    }
                    Err(ZulufsError::ChunkNotFound(_)) => {
                        let _ = self
                            .target()
                            .delete_chunk_if_seq_lt_scoped(req.chain_id, req.chunk_id, None)
                            .await?;
                        let resp = CraqForwardTruncateResp {
                            old_len: 0,
                            new_len: 0,
                            freed_2m_subblocks: 0,
                            zeroed_4k_sectors: 0,
                            committed_version: req.assigned_version,
                        };
                        return Ok(Bytes::from(zulufs_common::encode_compact(&resp)?));
                    }
                    Err(e) => return Err(e),
                }
            }
            self.target()
                .stage_dirty_truncate_scoped(
                    req.chain_id,
                    req.chunk_id,
                    req.assigned_version,
                    req.prev_chunk_version,
                    req.new_len,
                    req.truncate_seq,
                    req.min_valid_truncate_seq,
                )
                .await?;
            let clean = self
                .target()
                .commit_clean_up_to_scoped(
                    req.chain_id,
                    req.chunk_id,
                    req.assigned_version,
                    HopChannel::AdminBg,
                )
                .await?;
            let resp = CraqForwardTruncateResp {
                old_len: clean.logical_byte_len,
                new_len: clean.logical_byte_len,
                freed_2m_subblocks: 0,
                zeroed_4k_sectors: 0,
                committed_version: clean.committed_version,
            };
            return Ok(Bytes::from(zulufs_common::encode_compact(&resp)?));
        }

        self.validate_replica_admin(req.chain_id, req.chain_epoch)?;
        // B-P0-5: Ensure `Mid`/`Tail` completed `Epoch E+1` splice before staging `Truncate`!
        ensure_chain_spliced(self, req.chain_id, req.chain_epoch).await?;
        let Some(pos) = members.iter().position(|&t| t == my_tid) else {
            return Err(ZulufsError::StaleChainEpoch {
                expected: req.chain_epoch,
                actual: req.chain_epoch,
            });
        };
        let is_tail = pos + 1 == members.len();
        let hop = if is_tail {
            HopChannel::TailHop3
        } else {
            HopChannel::ChainHop2
        };

        if is_tail {
            self.validate_tail_not_4b_sealed(req.chain_id, req.chain_epoch, false)?;
        }

        self.target()
            .stage_dirty_truncate_scoped(
                req.chain_id,
                req.chunk_id,
                req.assigned_version,
                req.prev_chunk_version,
                req.new_len,
                req.truncate_seq,
                req.min_valid_truncate_seq,
            )
            .await?;

        if is_tail {
            let _tail_4b_rg = self.tail_4b_gate(req.chain_id).read_owned().await;
            if let Err(e) = self.validate_tail_not_4b_sealed(req.chain_id, req.chain_epoch, false) {
                let _ = self
                    .target()
                    .rollback_specific_dirty_version_scoped(
                        req.chain_id,
                        req.chunk_id,
                        req.assigned_version,
                    )
                    .await;
                return Err(e);
            }
            let pre_meta = self
                .target()
                .meta_store()
                .get_chunk_meta(&**self.target().kv(), req.chain_id, req.chunk_id)
                .await?;
            let pre_len = pre_meta.as_ref().map_or(0, |m| m.logical_byte_len);
            let old_sb_count = pre_meta
                .as_ref()
                .map_or(0, |m| m.subblock_valid_bitmap.count_ones());
            let clean = self
                .target()
                .commit_clean_up_to_scoped(req.chain_id, req.chunk_id, req.assigned_version, hop)
                .await?;
            // B-P0-1: Verify `req.assigned_version` was actually retired (no predecessor gap)!
            if clean.committed_version < req.assigned_version {
                let _ = self
                    .target()
                    .rollback_specific_dirty_version_scoped(
                        req.chain_id,
                        req.chunk_id,
                        req.assigned_version,
                    )
                    .await;
                return Err(ZulufsError::InvalidArgument(format!(
                    "CRAQ Tail truncate predecessor gap at {:?} (committed {:?})",
                    req.assigned_version, clean.committed_version
                )));
            }
            self.tail_queue().mark_committed_and_notify(
                req.chain_id,
                req.chunk_id,
                clean.committed_version,
            );
            let freed_2m_subblocks =
                old_sb_count.saturating_sub(clean.subblock_valid_bitmap.count_ones());
            if let Some(learner_tid) = tail_learner {
                self.forward_truncate_to_4b_learner_cb(learner_tid, &req)
                    .await;
            }
            let resp = CraqForwardTruncateResp {
                old_len: pre_len,
                new_len: clean.logical_byte_len,
                freed_2m_subblocks,
                zeroed_4k_sectors: 0,
                committed_version: clean.committed_version,
            };
            return Ok(Bytes::from(zulufs_common::encode_compact(&resp)?));
        }

        let next_tid = members[pos + 1];
        let next_ep = self.target_endpoint(next_tid)?;
        let hdr = WireFrameHeader::new(
            RpcOpCode::CraqForwardTruncate as u16,
            0,
            0,
            req.chain_epoch,
            req.assigned_version,
            0,
            0,
        )
        .with_chain_scope(req.chain_id, req.chain_epoch, false);
        let (hdr, sealed_payload) = self.seal_storage_peer_frame(next_tid, hdr, payload);
        let raw = match self
            .peer_client()
            .call_rpc(&next_ep, hdr, sealed_payload)
            .await
        {
            Ok(b) => b,
            Err(
                e @ ZulufsError::NoSpaceSoftWatermark { .. }
                | e @ ZulufsError::NoSpaceHard { .. }
                | e @ ZulufsError::StaleTruncateSeq { .. }
                | e @ ZulufsError::ChunkRedirectedRefreshMeta { .. }
                | e @ ZulufsError::InvalidArgument(_)
                | e @ ZulufsError::ChunkNotFound(_),
            ) => {
                let _ = self
                    .target()
                    .rollback_specific_dirty_version_scoped(
                        req.chain_id,
                        req.chunk_id,
                        req.assigned_version,
                    )
                    .await;
                return Err(e);
            }
            Err(e) => return Err(e),
        };
        let downstream: CraqForwardTruncateResp = zulufs_common::decode_compact(&raw)?;
        let _ = self
            .target()
            .commit_clean_up_to_scoped(
                req.chain_id,
                req.chunk_id,
                downstream.committed_version,
                hop,
            )
            .await?;
        Ok(raw)
    }

    async fn forward_truncate_to_4b_learner_cb(
        &self,
        learner_tid: TargetId,
        req: &CraqForwardTruncateReq,
    ) {
        if self.is_4b_learner_detached(req.chain_id, req.chain_epoch, learner_tid) {
            return;
        }
        let Ok(learner_ep) = self.target_endpoint(learner_tid) else {
            self.spawn_detach_slow_4b_learner(
                req.chain_id,
                req.chain_epoch,
                learner_tid,
                "learner endpoint missing",
            );
            return;
        };
        let Ok(payload) = zulufs_common::encode_compact(req) else {
            return;
        };
        let hdr = WireFrameHeader::new(
            RpcOpCode::CraqForwardTruncate as u16,
            0,
            0,
            req.chain_epoch,
            req.assigned_version,
            0,
            0,
        )
        .with_chain_scope(req.chain_id, req.chain_epoch, false);
        let (hdr, sealed_payload) =
            self.seal_storage_peer_frame(learner_tid, hdr, Bytes::from(payload));
        if !matches!(
            tokio::time::timeout(
                TAIL_LEARNER_CB_TIMEOUT,
                self.peer_client()
                    .call_rpc(&learner_ep, hdr, sealed_payload),
            )
            .await,
            Ok(Ok(_))
        ) {
            self.spawn_detach_slow_4b_learner(
                req.chain_id,
                req.chain_epoch,
                learner_tid,
                "4b forward truncate exceeded 250ms CB or failed",
            );
        }
    }

    /// Replicates `StorageDeleteChunk` (`Head -> Mid -> Tail` + `4b` `250 ms` CB).
    pub(crate) async fn replicate_delete_as_head(
        &self,
        req: &StorageDeleteChunkReq,
    ) -> Result<StorageDeleteChunkResp> {
        self.replicate_delete_as_head_inner(req, false).await
    }

    async fn replicate_delete_as_head_inner(
        &self,
        req: &StorageDeleteChunkReq,
        already_locked_full: bool,
    ) -> Result<StorageDeleteChunkResp> {
        // B-P0-5 / R7 P0-2: Ensure splice completed and route ALL chains (including single-replica)
        // through `head_coord` + `tail_4b_gate` + `validate_tail_not_4b_sealed`!
        ensure_chain_spliced(self, req.chain_id, req.chain_epoch).await?;

        let _guard = if already_locked_full {
            None
        } else {
            Some(
                self.head_coord()
                    .lock_subblocks(req.chain_id, req.chunk_id, u32::MAX)
                    .await,
            )
        };
        // Re-validate lease + Head membership at exact epoch under lock (`P1-3`).
        self.validate_replica_admin(req.chain_id, req.chain_epoch)?;
        let (members, tail_learner) =
            self.chain_members_and_learner(req.chain_id, req.chain_epoch)?;
        if members.first() != Some(&self.target_id()) {
            return Err(ZulufsError::StaleChainEpoch {
                expected: req.chain_epoch,
                actual: req.chain_epoch,
            });
        }

        let mut active_dsh = self
            .target()
            .meta_store()
            .scan_dirty_shadows_for_chunk(&**self.target().kv(), req.chain_id, req.chunk_id)
            .await?;
        // B-P0-1: Under `u32::MAX` lock, reconcile any leftover dirty shadows against `Tail` first!
        if !active_dsh.is_empty() {
            if let Some(&next_tid) = members.get(1)
                && let Ok(next_ep) = self.target_endpoint(next_tid)
            {
                self.rollback_whole_chain_from_head(
                    next_tid,
                    &next_ep,
                    req.chain_id,
                    req.chain_epoch,
                    req.chunk_id,
                    0,
                    None,
                    ChunkVersion::ZERO,
                )
                .await;
            } else if members.len() <= 1 {
                let _ = self
                    .target()
                    .rollback_uncommitted_above_local_scoped(
                        req.chain_id,
                        req.chunk_id,
                        ChunkVersion::ZERO,
                    )
                    .await;
            }
            active_dsh = self
                .target()
                .meta_store()
                .scan_dirty_shadows_for_chunk(&**self.target().kv(), req.chain_id, req.chunk_id)
                .await?;
        }
        let fresh = self
            .target()
            .meta_store()
            .get_chunk_meta(&**self.target().kv(), req.chain_id, req.chunk_id)
            .await?;
        if fresh.is_none() && active_dsh.is_empty() {
            return Ok(StorageDeleteChunkResp { deleted: false });
        }
        // B-P2-2: Check conditional-delete tombstone fence BEFORE stamping `head_coord`!
        if req.cutoff_truncate_seq.is_some()
            && let Some(ref m) = fresh
            && (m.state_flags & CHUNK_STATE_REDIRECTED_TOMBSTONE) != 0
        {
            let new_chain_id = self
                .target()
                .meta_store()
                .get_redirect_hint(&**self.target().kv(), req.chain_id, req.chunk_id)
                .await?;
            return Err(ZulufsError::ChunkRedirectedRefreshMeta {
                chunk_id: req.chunk_id,
                new_chain_id,
            });
        }
        if let Some(ref m) = fresh
            && active_dsh.is_empty()
            && req.cutoff_truncate_seq.is_some_and(|c| m.truncate_seq >= c)
        {
            return Ok(StorageDeleteChunkResp { deleted: false });
        }
        let eff_committed = fresh
            .as_ref()
            .map_or(ChunkVersion::ZERO, |m| m.committed_version);
        let alloc_seq = self
            .target()
            .allocate_slice_seq_for_chunk(req.chunk_id)
            .await?;
        let fresh_tseq = fresh.as_ref().map_or(0, |m| m.truncate_seq);
        let (assigned_version, prev_chunk_version) = self.head_coord().stamp_next_version(
            req.chain_id,
            req.chunk_id,
            req.chain_epoch,
            eff_committed,
            alloc_seq,
            fresh_tseq,
            0,
        );

        if let Err(err) = self
            .target()
            .stage_dirty_delete_scoped(
                req.chain_id,
                req.chunk_id,
                assigned_version,
                prev_chunk_version,
                req.cutoff_truncate_seq,
            )
            .await
        {
            self.head_coord()
                .reseed_version(req.chain_id, req.chunk_id, eff_committed, fresh_tseq);
            return Err(err);
        }

        if let Some(&next_tid) = members.get(1) {
            let next_ep = self.target_endpoint(next_tid)?;
            let fwd = CraqForwardDeleteReq {
                chain_id: req.chain_id,
                chain_epoch: req.chain_epoch,
                chunk_id: req.chunk_id,
                assigned_version,
                prev_chunk_version,
                cutoff_truncate_seq: req.cutoff_truncate_seq,
            };
            let hdr = WireFrameHeader::new(
                RpcOpCode::CraqForwardDelete as u16,
                0,
                0,
                req.chain_epoch,
                assigned_version,
                0,
                0,
            )
            .with_chain_scope(req.chain_id, req.chain_epoch, false);
            let inner = Bytes::from(zulufs_common::encode_compact(&fwd)?);
            let (hdr, fwd_payload) = self.seal_storage_peer_frame(next_tid, hdr, inner);
            let raw = match self
                .peer_client()
                .call_rpc(&next_ep, hdr, fwd_payload)
                .await
            {
                Ok(b) => b,
                Err(
                    e @ ZulufsError::NoSpaceSoftWatermark { .. }
                    | e @ ZulufsError::NoSpaceHard { .. }
                    | e @ ZulufsError::StaleTruncateSeq { .. }
                    | e @ ZulufsError::ChunkRedirectedRefreshMeta { .. }
                    | e @ ZulufsError::InvalidArgument(_)
                    | e @ ZulufsError::ChunkNotFound(_),
                ) => {
                    self.rollback_whole_chain_from_head(
                        next_tid,
                        &next_ep,
                        req.chain_id,
                        req.chain_epoch,
                        req.chunk_id,
                        0,
                        None,
                        assigned_version,
                    )
                    .await;
                    return Err(e);
                }
                Err(e) => return Err(e),
            };
            let resp: CraqForwardDeleteResp = zulufs_common::decode_compact(&raw)?;
            let _ = self
                .target()
                .commit_clean_up_to_scoped(
                    req.chain_id,
                    req.chunk_id,
                    resp.committed_version,
                    HopChannel::ClientHop1,
                )
                .await?;
            if resp.deleted {
                self.head_coord()
                    .reseed_version(req.chain_id, req.chunk_id, ChunkVersion::ZERO, 0);
            }
            Ok(StorageDeleteChunkResp {
                deleted: resp.deleted,
            })
        } else {
            let _tail_4b_rg = self.tail_4b_gate(req.chain_id).read_owned().await;
            if let Err(e) = self.validate_tail_not_4b_sealed(req.chain_id, req.chain_epoch, false) {
                let _ = self
                    .target()
                    .rollback_specific_dirty_version_scoped(
                        req.chain_id,
                        req.chunk_id,
                        assigned_version,
                    )
                    .await;
                self.head_coord().reseed_version(
                    req.chain_id,
                    req.chunk_id,
                    eff_committed,
                    fresh_tseq,
                );
                return Err(e);
            }
            if let Err(e) = self
                .target()
                .commit_clean_up_to_scoped(
                    req.chain_id,
                    req.chunk_id,
                    assigned_version,
                    HopChannel::ClientHop1,
                )
                .await
            {
                let _ = self
                    .target()
                    .rollback_specific_dirty_version_scoped(
                        req.chain_id,
                        req.chunk_id,
                        assigned_version,
                    )
                    .await;
                self.head_coord().reseed_version(
                    req.chain_id,
                    req.chunk_id,
                    eff_committed,
                    fresh_tseq,
                );
                return Err(e);
            }
            let dsh_stuck = self
                .target()
                .meta_store()
                .scan_dirty_shadows_for_chunk(&**self.target().kv(), req.chain_id, req.chunk_id)
                .await?
                .iter()
                .any(|d| d.version == assigned_version);
            if dsh_stuck {
                let _ = self
                    .target()
                    .rollback_specific_dirty_version_scoped(
                        req.chain_id,
                        req.chunk_id,
                        assigned_version,
                    )
                    .await;
                self.head_coord().reseed_version(
                    req.chain_id,
                    req.chunk_id,
                    eff_committed,
                    fresh_tseq,
                );
                return Err(ZulufsError::InvalidArgument(format!(
                    "CRAQ single-member delete predecessor gap at {assigned_version:?}"
                )));
            }
            let actually_deleted = self
                .target()
                .meta_store()
                .get_chunk_meta(&**self.target().kv(), req.chain_id, req.chunk_id)
                .await?
                .is_none();
            if actually_deleted {
                self.head_coord()
                    .reseed_version(req.chain_id, req.chunk_id, ChunkVersion::ZERO, 0);
                self.tail_queue().reset_chunk(req.chain_id, req.chunk_id);
            }
            if let Some(learner_tid) = tail_learner {
                self.forward_delete_to_4b_learner_cb(
                    learner_tid,
                    &CraqForwardDeleteReq {
                        chain_id: req.chain_id,
                        chain_epoch: req.chain_epoch,
                        chunk_id: req.chunk_id,
                        assigned_version,
                        prev_chunk_version,
                        cutoff_truncate_seq: req.cutoff_truncate_seq,
                    },
                )
                .await;
            }
            Ok(StorageDeleteChunkResp {
                deleted: actually_deleted,
            })
        }
    }

    pub(crate) async fn handle_craq_forward_delete(
        &self,
        ctx: &RpcContext,
        payload: Bytes,
    ) -> Result<Bytes> {
        let (sender, pending_nonce, payload) =
            self.peel_storage_peer_auth_unrecorded(ctx, payload).await?;
        let req: CraqForwardDeleteReq = zulufs_common::decode_compact(&payload)?;
        let (members, tail_learner) =
            self.chain_members_and_learner(req.chain_id, req.chain_epoch)?;
        let my_tid = self.target_id();
        authorize_upstream_craq_sender(
            sender,
            &members,
            tail_learner,
            my_tid,
            "CraqForwardDelete",
        )?;
        self.commit_peer_auth_nonce(pending_nonce)?;

        if tail_learner == Some(my_tid) {
            self.validate_member_or_learner(req.chain_id, req.chain_epoch)?;
            // B-P1-2: Enforce monotonic version guard on `4b` learner so a delayed/reordered
            // `CraqForwardDelete(v2)` can never delete a newer recreated chunk `v3`!
            let local_meta = self
                .target()
                .meta_store()
                .get_chunk_meta(&**self.target().kv(), req.chain_id, req.chunk_id)
                .await?;
            if local_meta
                .as_ref()
                .is_some_and(|m| req.assigned_version < m.committed_version)
            {
                let resp = CraqForwardDeleteResp {
                    deleted: false,
                    committed_version: req.assigned_version,
                };
                return Ok(Bytes::from(zulufs_common::encode_compact(&resp)?));
            }
            let deleted = self
                .target()
                .delete_chunk_if_seq_lt_scoped(req.chain_id, req.chunk_id, req.cutoff_truncate_seq)
                .await?;
            let resp = CraqForwardDeleteResp {
                deleted,
                committed_version: req.assigned_version,
            };
            return Ok(Bytes::from(zulufs_common::encode_compact(&resp)?));
        }

        self.validate_replica_admin(req.chain_id, req.chain_epoch)?;
        // B-P0-5: Ensure `Mid`/`Tail` completed `Epoch E+1` splice before staging `Delete`!
        ensure_chain_spliced(self, req.chain_id, req.chain_epoch).await?;
        let Some(pos) = members.iter().position(|&t| t == my_tid) else {
            return Err(ZulufsError::StaleChainEpoch {
                expected: req.chain_epoch,
                actual: req.chain_epoch,
            });
        };
        let is_tail = pos + 1 == members.len();
        let hop = if is_tail {
            HopChannel::TailHop3
        } else {
            HopChannel::ChainHop2
        };

        if is_tail {
            self.validate_tail_not_4b_sealed(req.chain_id, req.chain_epoch, false)?;
        }

        self.target()
            .stage_dirty_delete_scoped(
                req.chain_id,
                req.chunk_id,
                req.assigned_version,
                req.prev_chunk_version,
                req.cutoff_truncate_seq,
            )
            .await?;

        if is_tail {
            let _tail_4b_rg = self.tail_4b_gate(req.chain_id).read_owned().await;
            if let Err(e) = self.validate_tail_not_4b_sealed(req.chain_id, req.chain_epoch, false) {
                let _ = self
                    .target()
                    .rollback_specific_dirty_version_scoped(
                        req.chain_id,
                        req.chunk_id,
                        req.assigned_version,
                    )
                    .await;
                return Err(e);
            }
            let _ = self
                .target()
                .commit_clean_up_to_scoped(req.chain_id, req.chunk_id, req.assigned_version, hop)
                .await?;
            // B-P0-1: Verify `dsh/req.assigned_version` was actually retired (no predecessor gap)!
            let dsh_stuck = self
                .target()
                .meta_store()
                .scan_dirty_shadows_for_chunk(&**self.target().kv(), req.chain_id, req.chunk_id)
                .await?
                .iter()
                .any(|d| d.version == req.assigned_version);
            if dsh_stuck {
                let _ = self
                    .target()
                    .rollback_specific_dirty_version_scoped(
                        req.chain_id,
                        req.chunk_id,
                        req.assigned_version,
                    )
                    .await;
                return Err(ZulufsError::InvalidArgument(format!(
                    "CRAQ Tail delete predecessor gap at {:?}",
                    req.assigned_version
                )));
            }
            let actually_deleted = self
                .target()
                .meta_store()
                .get_chunk_meta(&**self.target().kv(), req.chain_id, req.chunk_id)
                .await?
                .is_none();
            if actually_deleted {
                // B-P0-3: Clear stale `last_committed` in `TailCommitQueue` on Delete!
                self.tail_queue().reset_chunk(req.chain_id, req.chunk_id);
            }
            if let Some(learner_tid) = tail_learner {
                self.forward_delete_to_4b_learner_cb(learner_tid, &req)
                    .await;
            }
            let resp = CraqForwardDeleteResp {
                deleted: actually_deleted,
                committed_version: req.assigned_version,
            };
            return Ok(Bytes::from(zulufs_common::encode_compact(&resp)?));
        }

        let next_tid = members[pos + 1];
        let next_ep = self.target_endpoint(next_tid)?;
        let hdr = WireFrameHeader::new(
            RpcOpCode::CraqForwardDelete as u16,
            0,
            0,
            req.chain_epoch,
            req.assigned_version,
            0,
            0,
        )
        .with_chain_scope(req.chain_id, req.chain_epoch, false);
        let (hdr, sealed_payload) = self.seal_storage_peer_frame(next_tid, hdr, payload);
        let raw = match self
            .peer_client()
            .call_rpc(&next_ep, hdr, sealed_payload)
            .await
        {
            Ok(b) => b,
            Err(
                e @ ZulufsError::NoSpaceSoftWatermark { .. }
                | e @ ZulufsError::NoSpaceHard { .. }
                | e @ ZulufsError::StaleTruncateSeq { .. }
                | e @ ZulufsError::ChunkRedirectedRefreshMeta { .. }
                | e @ ZulufsError::InvalidArgument(_)
                | e @ ZulufsError::ChunkNotFound(_),
            ) => {
                let _ = self
                    .target()
                    .rollback_specific_dirty_version_scoped(
                        req.chain_id,
                        req.chunk_id,
                        req.assigned_version,
                    )
                    .await;
                return Err(e);
            }
            Err(e) => return Err(e),
        };
        let downstream: CraqForwardDeleteResp = zulufs_common::decode_compact(&raw)?;
        let _ = self
            .target()
            .commit_clean_up_to_scoped(
                req.chain_id,
                req.chunk_id,
                downstream.committed_version,
                hop,
            )
            .await?;
        Ok(raw)
    }

    async fn forward_delete_to_4b_learner_cb(
        &self,
        learner_tid: TargetId,
        req: &CraqForwardDeleteReq,
    ) {
        if self.is_4b_learner_detached(req.chain_id, req.chain_epoch, learner_tid) {
            return;
        }
        let Ok(learner_ep) = self.target_endpoint(learner_tid) else {
            self.spawn_detach_slow_4b_learner(
                req.chain_id,
                req.chain_epoch,
                learner_tid,
                "learner endpoint missing",
            );
            return;
        };
        let Ok(payload) = zulufs_common::encode_compact(req) else {
            return;
        };
        let hdr = WireFrameHeader::new(
            RpcOpCode::CraqForwardDelete as u16,
            0,
            0,
            req.chain_epoch,
            req.assigned_version,
            0,
            0,
        )
        .with_chain_scope(req.chain_id, req.chain_epoch, false);
        let (hdr, sealed_payload) =
            self.seal_storage_peer_frame(learner_tid, hdr, Bytes::from(payload));
        if !matches!(
            tokio::time::timeout(
                TAIL_LEARNER_CB_TIMEOUT,
                self.peer_client()
                    .call_rpc(&learner_ep, hdr, sealed_payload),
            )
            .await,
            Ok(Ok(_))
        ) {
            self.spawn_detach_slow_4b_learner(
                req.chain_id,
                req.chain_epoch,
                learner_tid,
                "4b forward delete exceeded 250ms CB or failed",
            );
        }
    }

    /// Server-driven destination-`Head` cross-chain hydration (`CraqHydrateRedirect = 0x050F`,
    /// `P0-6`, `R3 P0-3`, `P0-5`):
    /// - Runs `ensure_chain_spliced` before locking & CAS check.
    /// - Refuses re-hydration with `ChunkRedirectedRefreshMeta` if `(new_chain_id, chunk_id)`
    ///   ALREADY exists locally with valid `truncate_seq` and non-zero `committed_version`!
    /// - Holds `u32::MAX` lock across the entire hydration + multi-hop replication!
    pub(crate) async fn handle_craq_hydrate_redirect(
        &self,
        ctx: &RpcContext,
        payload: Bytes,
    ) -> Result<Bytes> {
        Box::pin(async move {
            let (cap, inner) = self.peel_write_cap(ctx, payload)?;
            let req: CraqHydrateRedirectReq = zulufs_common::decode_compact(&inner)?;
            let patch_end_u32 = req
                .patch_offset
                .checked_add(req.patch_len)
                .ok_or_else(|| ZulufsError::InvalidArgument("hydrate patch overflow".into()))?;
            if patch_end_u32 as usize > CHUNK_SIZE_BYTES {
                return Err(ZulufsError::InvalidArgument(
                    "hydrate patch exceeds 64 MiB chunk boundary".into(),
                ));
            }
            let _revoke_gate_guard = self.write_cap_revoke_gate.read().await;
            self.enforce_write_cap(
                cap.as_ref(),
                req.new_chain_id,
                req.chunk_id,
                true,
                req.truncate_seq,
                patch_end_u32,
            )?;
            self.validate_head_write(req.new_chain_id, req.new_chain_epoch)?;
            if req.old_chain_id == req.new_chain_id {
                return Err(ZulufsError::InvalidArgument(
                    "hydrate redirect old_chain_id must differ from new_chain_id".into(),
                ));
            }
            let old_endpoint_allowed = |ct: &zulufs_common::ChainTable| -> bool {
                ct.chains.get(&req.old_chain_id).is_some_and(|entry| {
                    entry.members.iter().any(|tid| {
                        ct.targets.get(tid).is_some_and(|info| {
                            info.state != zulufs_common::TargetState::EvictedRebuilding
                                && info.endpoint == req.old_head_endpoint
                        })
                    })
                })
            };
            if !old_endpoint_allowed(&self.chain_table_snapshot()) {
                if self.has_meta_endpoints() {
                    let _ = self.refresh_chain_table().await;
                }
                if !old_endpoint_allowed(&self.chain_table_snapshot()) {
                    return Err(ZulufsError::PermissionDenied(format!(
                        "hydrate redirect old_head_endpoint {:?} is not an active member of {:?}",
                        req.old_head_endpoint, req.old_chain_id
                    )));
                }
            }
            let chunk_start = u64::from(req.chunk_id.chunk_index)
                .checked_mul(CHUNK_SIZE_BYTES as u64)
                .ok_or_else(|| {
                    ZulufsError::InvalidArgument("chunk_index * CHUNK_SIZE_BYTES overflow".into())
                })?;
            let max_old_bytes = match cap.as_ref() {
                Some(c) => c
                    .paid_byte_limit
                    .saturating_sub(chunk_start)
                    .min(CHUNK_SIZE_BYTES as u64) as usize,
                None => CHUNK_SIZE_BYTES,
            };
            let is_finite_cap = cap.as_ref().is_some_and(|c| !c.is_unlimited());

            // Fetch and verify patch bytes directly into a pinned pool buffer (`P1-3`) BEFORE acquiring
            // the chunk lock.
            let patch_pinned = receive_craq_payload_pinned(
                ctx,
                self.target().pool(),
                HopChannel::ClientHop1,
                req.patch_len,
                &req.inline_data,
                req.rma_window,
            )
            .await?;
            let patch_bytes = patch_pinned.as_slice();
            let patch_cs = wire_to_local_checksums(&req.checksums, req.patch_offset, patch_bytes)?;
            patch_cs.verify(req.patch_offset, patch_bytes)?;

            // B-P1-1: Ensure `new_chain` completed its Epoch splice unconditionally (including
            // single-member degraded chains) BEFORE checking destination CAS!
            ensure_chain_spliced(self, req.new_chain_id, req.new_chain_epoch).await?;

            // Serialize hydration per `(new_chain_id, chunk_id)` on `u32::MAX` across the FULL
            // replication (`R3 P0-3`, `P0-5`).
            let _lock = self
                .head_coord()
                .lock_subblocks(req.new_chain_id, req.chunk_id, u32::MAX)
                .await;

            // R3 P0-3 / B-P1-1: If destination chunk ALREADY exists locally with valid `truncate_seq`
            // and non-zero `committed_version`:
            // - If a self-pointing in-progress hydration marker (`rhnt == new_chain_id`) is present,
            //   the previous multi-hop `CraqHydrateRedirect` crashed/failed mid-way -> clean up the
            //   torn partial chunk while holding `_lock` and proceed cleanly with fresh hydration!
            // - Otherwise a prior hydration finished cleanly -> refuse with `ChunkRedirectedRefreshMeta`!
            let in_progress_self_hint = self
                .target()
                .meta_store()
                .get_redirect_hint(&**self.target().kv(), req.new_chain_id, req.chunk_id)
                .await?
                == Some(req.new_chain_id);
            if let Some(existing) = self
                .target()
                .meta_store()
                .get_chunk_meta(&**self.target().kv(), req.new_chain_id, req.chunk_id)
                .await?
                && existing.truncate_seq >= req.min_valid_truncate_seq
                && existing.committed_version != ChunkVersion::ZERO
            {
                if in_progress_self_hint {
                    let del_req = StorageDeleteChunkReq {
                        chain_id: req.new_chain_id,
                        chain_epoch: req.new_chain_epoch,
                        chunk_id: req.chunk_id,
                        cutoff_truncate_seq: None,
                    };
                    self.replicate_delete_as_head_inner(&del_req, true).await?;
                    self.target()
                        .meta_store()
                        .delete_redirect_hint_direct(
                            &**self.target().kv(),
                            req.new_chain_id,
                            req.chunk_id,
                            self.target().config().sync_wal,
                        )
                        .await?;
                } else {
                    return Err(ZulufsError::ChunkRedirectedRefreshMeta {
                        chunk_id: req.chunk_id,
                        new_chain_id: Some(req.new_chain_id),
                    });
                }
            }

            // Pull existing committed bytes from `old_head_endpoint` (`ChunkNotFound` => empty chunk).
            let old_ep = EndpointAddr::from(req.old_head_endpoint.as_str());
            let old_bytes = match fetch_chunk_raw_from_peer_bounded(
                self.peer_client(),
                self.target().pool(),
                HopChannel::AdminBg,
                &old_ep,
                req.old_chain_id,
                req.old_chain_epoch,
                req.chunk_id,
                0,
                u32::MAX,
                req.min_valid_truncate_seq,
                max_old_bytes,
                is_finite_cap,
            )
            .await
            {
                Ok((_meta, bytes)) => bytes.to_vec(),
                Err(ZulufsError::ChunkNotFound(_)) => Vec::new(),
                Err(e) => return Err(e),
            };

            let patch_end = (req.patch_offset as usize)
                .checked_add(patch_bytes.len())
                .ok_or_else(|| ZulufsError::InvalidArgument("hydrate patch overflow".into()))?;
            if patch_end > CHUNK_SIZE_BYTES {
                return Err(ZulufsError::InvalidArgument(
                    "hydrate patch exceeds 64 MiB chunk boundary".into(),
                ));
            }

            let final_len = old_bytes.len().max(patch_end);
            self.enforce_write_cap(
                cap.as_ref(),
                req.new_chain_id,
                req.chunk_id,
                true,
                req.truncate_seq,
                final_len as u32,
            )?;
            let mut merged = vec![0u8; final_len];
            merged[..old_bytes.len()].copy_from_slice(&old_bytes);
            merged[req.patch_offset as usize..patch_end].copy_from_slice(patch_bytes);

            let merged_bytes = Bytes::from(merged);
            let full_cs = WriteChecksums::compute(0, &merged_bytes);
            let needs_multihop_marker = merged_bytes.len() > SUBBLOCK_SIZE_BYTES;
            if needs_multihop_marker {
                self.target()
                    .meta_store()
                    .put_redirect_hint_direct(
                        &**self.target().kv(),
                        req.new_chain_id,
                        req.chunk_id,
                        req.new_chain_id,
                        self.target().config().sync_wal,
                    )
                    .await?;
            }
            let synth_req = StorageWriteChunkReq {
                chain_id: req.new_chain_id,
                chain_epoch: req.new_chain_epoch,
                chunk_id: req.chunk_id,
                offset: 0,
                len: merged_bytes.len() as u32,
                truncate_seq: req.truncate_seq,
                min_valid_truncate_seq: req.min_valid_truncate_seq,
                commit_immediately: true,
                stream_id: 0,
                stream_base_offset: None,
                checksums: local_to_wire_checksums(&full_cs),
                inline_data: None,
                rma_window: None,
            };
            let wresp = match self
                .replicate_write_as_head_inner(
                    &synth_req,
                    PinnedWriteBuf::Bytes(merged_bytes),
                    full_cs,
                    true,
                )
                .await
            {
                Ok(r) => {
                    if needs_multihop_marker {
                        self.target()
                            .meta_store()
                            .delete_redirect_hint_direct(
                                &**self.target().kv(),
                                req.new_chain_id,
                                req.chunk_id,
                                self.target().config().sync_wal,
                            )
                            .await?;
                    }
                    r
                }
                Err(err) => {
                    // B-P0-1 / B-P1-1: Multi-hop hydration failed mid-way: while STILL holding
                    // `u32::MAX` lock on `(new_chain_id, chunk_id)`, clean up any partially committed
                    // hops; if cleanup fails (e.g. crash/transport drop), keep `rhnt == new_chain_id`
                    // on disk so the next retry cleanly deletes the torn partial chunk!
                    let del_req = StorageDeleteChunkReq {
                        chain_id: req.new_chain_id,
                        chain_epoch: req.new_chain_epoch,
                        chunk_id: req.chunk_id,
                        cutoff_truncate_seq: None,
                    };
                    if self
                        .replicate_delete_as_head_inner(&del_req, true)
                        .await
                        .is_ok()
                        && needs_multihop_marker
                    {
                        let _ = self
                            .target()
                            .meta_store()
                            .delete_redirect_hint_direct(
                                &**self.target().kv(),
                                req.new_chain_id,
                                req.chunk_id,
                                self.target().config().sync_wal,
                            )
                            .await;
                    }
                    return Err(err);
                }
            };
            let resp = CraqHydrateRedirectResp {
                chunk_id: wresp.chunk_id,
                version: wresp.version,
                tier: wresp.tier,
                logical_byte_len: wresp.logical_byte_len,
                committed: wresp.committed,
            };
            Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use zulufs_common::{ChainEntry, ChainTable, HostId, InodeId, RackId, TargetInfo, TargetState};
    use zulufs_io::IoDriver;
    use zulufs_kv::MemoryEngine;

    use super::*;
    use crate::engine::segment::StorageTargetConfig;
    use crate::rpc_server::StorageRpcServerConfig;
    use crate::worker::ReadRangeReq;

    async fn spawn_test_replica(
        tid: u32,
    ) -> (Arc<StorageRpcServer<MemoryEngine>>, tempfile::TempDir) {
        let td = tempfile::tempdir().expect("tempdir");
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
        tcfg.target_id = TargetId(tid);
        tcfg.virtual_slices = 4;
        tcfg.workers = 2;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        tcfg.buffer_pool_config.super_region_bytes = 16 * 1024 * 1024;
        let kv = Arc::new(MemoryEngine::new());
        let driver = IoDriver::with_default_portable().expect("portable driver");
        let target = Arc::new(
            StorageTarget::open_with_kv(tcfg, kv, driver)
                .await
                .expect("open target"),
        );
        let scfg = StorageRpcServerConfig {
            target_id: TargetId(tid),
            host_id: HostId(tid),
            bind_addr: "127.0.0.1:0".into(),
            meta_endpoints: Vec::new(),
            boot_instance_id: 3000 + u64::from(tid),
            heartbeat_interval: Duration::from_secs(60),
        };
        let srv = StorageRpcServer::start(scfg, target)
            .await
            .expect("start server");
        (srv, td)
    }

    #[tokio::test]
    async fn replicate_write_as_head_cancellation_while_slice_blocked_leaves_clean_state() {
        let (r1, _d1) = spawn_test_replica(1).await;
        let (r2, _d2) = spawn_test_replica(2).await;
        let (r3, _d3) = spawn_test_replica(3).await;
        let all = [&r1, &r2, &r3];

        let mut ct = ChainTable {
            table_epoch: 1,
            ..ChainTable::default()
        };
        for srv in &all {
            let tid = srv.target_id();
            ct.targets.insert(
                tid,
                TargetInfo {
                    target_id: tid,
                    host_id: HostId(tid.0),
                    rack_id: RackId(tid.0 as u16),
                    endpoint: srv.endpoint().as_str().to_owned(),
                    state: TargetState::HealthyActive,
                    capacity_bytes: 1_000_000_000,
                    free_bytes: 900_000_000,
                    boot_instance_id: 3000 + u64::from(tid.0),
                },
            );
        }
        ct.chains.insert(
            ChainId(1),
            ChainEntry {
                chain_id: ChainId(1),
                chain_epoch: ChainEpoch(1),
                last_serving: vec![TargetId(1), TargetId(2), TargetId(3)],
                members: vec![TargetId(1), TargetId(2), TargetId(3)],
                tail_learner: None,
                read_only_degraded: false,
            },
        );
        for srv in &all {
            srv.set_test_lease_and_table(ct.clone());
        }

        let chunk_id = ChunkId::new(InodeId::from_raw(88_801), 0);
        let slice_id = chunk_id.virtual_slice(4);

        let v1_data = Bytes::from(vec![0x11u8; 96_000]);
        let v1_cs = WriteChecksums::compute(0, &v1_data);
        let v1_req = StorageWriteChunkReq {
            chain_id: ChainId(1),
            chain_epoch: ChainEpoch(1),
            chunk_id,
            offset: 0,
            len: v1_data.len() as u32,
            truncate_seq: 1,
            min_valid_truncate_seq: 0,
            commit_immediately: true,
            stream_id: 0,
            stream_base_offset: None,
            checksums: local_to_wire_checksums(&v1_cs),
            inline_data: None,
            rma_window: None,
        };
        let v1_resp = r1
            .replicate_write_as_head_pinned(&v1_req, PinnedWriteBuf::Bytes(v1_data), v1_cs)
            .await
            .expect("initial v1 write");
        assert!(v1_resp.committed);

        // Block Head's owning slice lock, start replicate_write_as_head_pinned, abort it while
        // parked inside write_durable_with_head_stamper, then release the lock and verify clean state.
        let (entered, release) = r1.target().block_slice_for_test(slice_id);
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("slice lock acquired on Head");

        let v2_data = Bytes::from(vec![0x22u8; 96_000]);
        let v2_cs = WriteChecksums::compute(0, &v2_data);
        let v2_req = StorageWriteChunkReq {
            chain_id: ChainId(1),
            chain_epoch: ChainEpoch(1),
            chunk_id,
            offset: 0,
            len: v2_data.len() as u32,
            truncate_seq: 1,
            min_valid_truncate_seq: 0,
            commit_immediately: true,
            stream_id: 0,
            stream_base_offset: None,
            checksums: local_to_wire_checksums(&v2_cs),
            inline_data: None,
            rma_window: None,
        };
        let head_c = Arc::clone(&r1);
        let cancel_task = tokio::spawn(async move {
            let _ = head_c
                .replicate_write_as_head_pinned(&v2_req, PinnedWriteBuf::Bytes(v2_data), v2_cs)
                .await;
        });
        tokio::time::sleep(Duration::from_millis(25)).await;
        cancel_task.abort();
        let _ = cancel_task.await;

        release.notify_one();
        let _ = r1.target().probe_workers_liveness().await;

        let head_dsh = r1
            .target()
            .meta_store()
            .scan_dirty_shadows_for_chunk(&**r1.target().kv(), ChainId(1), chunk_id)
            .await
            .expect("scan Head dsh");
        assert!(
            head_dsh.is_empty(),
            "aborted replicate_write_as_head must not leave Dirty shadows: {head_dsh:?}"
        );
        let verify = r1.target().verify_bitmaps_online().await.expect("verify");
        assert!(
            verify.is_consistent(),
            "bitmap mismatches after aborted replicate_write_as_head: {:?}",
            verify.mismatches
        );

        let v3_data = Bytes::from(vec![0x33u8; 96_000]);
        let v3_cs = WriteChecksums::compute(0, &v3_data);
        let v3_req = StorageWriteChunkReq {
            chain_id: ChainId(1),
            chain_epoch: ChainEpoch(1),
            chunk_id,
            offset: 0,
            len: v3_data.len() as u32,
            truncate_seq: 1,
            min_valid_truncate_seq: 0,
            commit_immediately: true,
            stream_id: 0,
            stream_base_offset: None,
            checksums: local_to_wire_checksums(&v3_cs),
            inline_data: None,
            rma_window: None,
        };
        let v3_resp = r1
            .replicate_write_as_head_pinned(&v3_req, PinnedWriteBuf::Bytes(v3_data.clone()), v3_cs)
            .await
            .expect("subsequent replicate_write_as_head must commit cleanly");
        assert!(v3_resp.committed);

        for srv in &all {
            let rd = srv
                .target()
                .read_range_scoped(
                    ChainId(1),
                    ReadRangeReq {
                        chunk_id,
                        offset: 0,
                        len: v3_data.len() as u32,
                    },
                    0,
                )
                .await
                .expect("read from replica");
            assert_eq!(rd.committed_version, v3_resp.version);
            assert_eq!(&rd.data[..], &v3_data[..]);
        }

        for srv in &all {
            srv.shutdown();
        }
    }
}
