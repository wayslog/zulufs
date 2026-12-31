//! Double-buffered `CheckpointWriter` pipeline (`ADR-0003`, `ADR-0006`):
//! - Coalesces small writes (`<= 64 KiB` whole files land in write-once `v == 1` `TinyKV`).
//! - Aggregates streaming writes into aligned `2 MiB` sub-blocks with double buffering and
//!   concurrent pipelined flushing (`max_in_flight_subblocks = 4`), so disjoint `2 MiB` sub-blocks
//!   saturate `Head -> Mid -> Tail` in parallel without client-side stalls!
//! - Coordinates per-chunk redirects safely via per-chunk mutexes and upfront `NsReserveChunks`.
//! - Supports `flush_chain()` -> `seal_and_atomic_rename(dst_parent, dst_name)` for atomic
//!   AI checkpoint publication.

use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::{Mutex as AsyncMutex, RwLock as AsyncRwLock, Semaphore};
use tokio::task::JoinSet;
use zulufs_common::{
    CHUNK_SIZE_BYTES, CheckedUnlinkReq, CloseFileReq, CommitWriteBarrierReq, InodeAttr, InodeId,
    InodeTruncateFence, Result, RpcOpCode, SUBBLOCK_SIZE_BYTES, SealAndAtomicRenameReq, UnlinkReq,
    ZulufsError,
};
use zulufs_io::{AlignedBufferPool, BufClass, FixedBufMut, FixedBufSlice, HopChannel};

use crate::coherence::{CoherenceBus, MutationOrigin};
use crate::file_io::{
    write_chunk_pinned_with_enospc_fallback, write_chunk_pinned_with_enospc_fallback_inner,
    write_chunk_with_enospc_fallback, write_chunk_with_enospc_fallback_inner,
};
use crate::router_cache::RouterCache;
use crate::session_agent::SessionAgent;

/// Default maximum concurrent in-flight `2 MiB` sub-block pipeline flushes per writer.
pub const DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS: usize = 4;

/// Staging buffer for [`CheckpointWriter`] preferring zero-copy pinned `FixedBufMut` (`P1-3`).
enum CkptActiveBuf {
    Pinned { buf: FixedBufMut, len: usize },
    Heap(Vec<u8>),
    Empty,
}

impl CkptActiveBuf {
    fn len(&self) -> usize {
        match self {
            Self::Pinned { len, .. } => *len,
            Self::Heap(v) => v.len(),
            Self::Empty => 0,
        }
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

enum CkptFlushBuf {
    Pinned(FixedBufSlice),
    Heap(Vec<u8>),
}

impl CkptFlushBuf {
    fn len(&self) -> usize {
        match self {
            Self::Pinned(s) => s.len(),
            Self::Heap(v) => v.len(),
        }
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Double-buffered high-throughput `2 MiB` sub-block pipelined checkpoint writer.
pub struct CheckpointWriter {
    router: Arc<RouterCache>,
    session: Arc<SessionAgent>,
    pool: Arc<AlignedBufferPool>,
    coherence: Arc<CoherenceBus>,
    origin: MutationOrigin,
    tmp_parent: InodeId,
    tmp_name: String,
    inode_id: InodeId,
    handle_id: u64,
    shared_meta: Arc<AsyncMutex<(InodeAttr, InodeTruncateFence)>>,
    /// Per-chunk `RwLock`: disjoint sub-block fast writes acquire `read()` concurrently, while a
    /// redirect retry acquires `write()` to drain sibling sub-blocks cleanly (`P1-9`).
    chunk_locks: Arc<parking_lot::Mutex<HashMap<u32, Arc<AsyncRwLock<()>>>>>,
    inflight_sem: Arc<Semaphore>,
    tasks: JoinSet<Result<u64>>,
    /// Active double-buffer staging incoming bytes directly into a pinned `FixedBufMut` (`P1-3`).
    active_buf: CkptActiveBuf,
    /// Logical file byte offset of `active_buf[0]`.
    buf_file_offset: u64,
    /// Total logical bytes written through this writer so far.
    total_written: u64,
    /// Highest sub-block end offset confirmed persisted on storage by completed tasks.
    completed_end: u64,
    /// Highest chunk index already reserved via `NsReserveChunks`.
    reserved_chunks: u32,
    /// Set to `true` after any unrecoverable write/dispatch/flush failure (`P1-9`).
    poisoned: bool,
}

impl CheckpointWriter {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        router: Arc<RouterCache>,
        session: Arc<SessionAgent>,
        pool: Arc<AlignedBufferPool>,
        coherence: Arc<CoherenceBus>,
        origin: MutationOrigin,
        tmp_parent: InodeId,
        tmp_name: String,
        handle_id: u64,
        attr: InodeAttr,
        fence: InodeTruncateFence,
        max_in_flight_subblocks: usize,
    ) -> Self {
        let inode_id = attr.inode_id;
        let reserved_chunks = attr.alloc_map.reserved_upper_bound();
        Self {
            router,
            session,
            pool,
            coherence,
            origin,
            tmp_parent,
            tmp_name,
            inode_id,
            handle_id,
            shared_meta: Arc::new(AsyncMutex::new((attr, fence))),
            chunk_locks: Arc::new(parking_lot::Mutex::new(HashMap::new())),
            inflight_sem: Arc::new(Semaphore::new(max_in_flight_subblocks.max(1))),
            tasks: JoinSet::new(),
            active_buf: CkptActiveBuf::Empty,
            buf_file_offset: 0,
            total_written: 0,
            completed_end: 0,
            reserved_chunks,
            poisoned: false,
        }
    }

    #[inline]
    pub fn inode_id(&self) -> InodeId {
        self.inode_id
    }

    #[inline]
    pub fn total_written(&self) -> u64 {
        self.total_written
    }

    fn ensure_writable_and_healthy(&self) -> Result<()> {
        if self.poisoned {
            return Err(ZulufsError::InvalidArgument(
                "CheckpointWriter poisoned after prior error; call abort()".into(),
            ));
        }
        if !self
            .session
            .is_locally_writable_for(self.inode_id.home_shard())
        {
            return Err(ZulufsError::ClientLeaseExpired {
                session_id: self.session.session_id(),
            });
        }
        if self.session.is_quota_fenced(self.inode_id) {
            return Err(ZulufsError::QuotaExceeded(format!(
                "inode {:?} is fenced after exceeding directory quota; close or truncate before further writes",
                self.inode_id
            )));
        }
        Ok(())
    }

    async fn on_write_or_flush_error(&mut self, saw_quota_exceeded: bool) {
        self.poisoned = true;
        if saw_quota_exceeded {
            while let Some(res) = self.tasks.join_next().await {
                if let Ok(Ok(end)) = res {
                    self.completed_end = self.completed_end.max(end);
                }
            }
            self.session.mark_quota_fenced(self.inode_id);
            if self.completed_end > 0 {
                let obs_tseq = {
                    let g = self.shared_meta.lock().await;
                    g.0.truncate_seq
                };
                let completed = self.completed_end;
                self.session.with_inode_state_mut(self.inode_id, |st| {
                    if st.attr.truncate_seq == obs_tseq && completed > st.persisted_size {
                        st.persisted_size = completed;
                        st.dirty_size_reported = false;
                    }
                });
            }
        }
    }

    fn ensure_active_buf(&mut self) {
        if matches!(self.active_buf, CkptActiveBuf::Empty) {
            self.active_buf = match self.pool.alloc(HopChannel::ClientHop1, BufClass::Size2M) {
                Ok(buf) => CkptActiveBuf::Pinned { buf, len: 0 },
                Err(_) => CkptActiveBuf::Heap(Vec::with_capacity(SUBBLOCK_SIZE_BYTES)),
            };
        }
    }

    fn take_active_for_flush(&mut self) -> Result<CkptFlushBuf> {
        let taken = std::mem::replace(&mut self.active_buf, CkptActiveBuf::Empty);
        match taken {
            CkptActiveBuf::Pinned { buf, len } => Ok(CkptFlushBuf::Pinned(buf.freeze_len(len)?)),
            CkptActiveBuf::Heap(v) => Ok(CkptFlushBuf::Heap(v)),
            CkptActiveBuf::Empty => Ok(CkptFlushBuf::Heap(Vec::new())),
        }
    }

    /// Appends `data` into the double-buffered `2 MiB` pipeline, dispatching full aligned `2 MiB`
    /// sub-blocks asynchronously into the concurrent CRAQ write pipeline (`<= max_in_flight_subblocks`).
    pub async fn write(&mut self, mut data: &[u8]) -> Result<()> {
        self.ensure_writable_and_healthy()?;
        while !data.is_empty() {
            self.ensure_active_buf();
            // Limit `active_buf` to the end of the current `2 MiB` sub-block boundary so every
            // dispatched flush is strictly sub-block-aligned (maximizing disjoint CRAQ parallelism!).
            let cur_pos = self.buf_file_offset + self.active_buf.len() as u64;
            let sb_rem = SUBBLOCK_SIZE_BYTES - (cur_pos as usize % SUBBLOCK_SIZE_BYTES);
            let take = data.len().min(sb_rem);
            match &mut self.active_buf {
                CkptActiveBuf::Pinned { buf, len } => {
                    buf[*len..*len + take].copy_from_slice(&data[..take]);
                    *len += take;
                }
                CkptActiveBuf::Heap(v) => v.extend_from_slice(&data[..take]),
                CkptActiveBuf::Empty => unreachable!("initialized by ensure_active_buf"),
            }
            data = &data[take..];

            let next_pos = self.buf_file_offset + self.active_buf.len() as u64;
            if (next_pos as usize).is_multiple_of(SUBBLOCK_SIZE_BYTES)
                && !self.active_buf.is_empty()
            {
                let flush_buf = self.take_active_for_flush()?;
                let flush_off = self.buf_file_offset;
                if let Err(err) = self.dispatch_subblock(flush_off, flush_buf).await {
                    self.on_write_or_flush_error(matches!(err, ZulufsError::QuotaExceeded(_)))
                        .await;
                    return Err(err);
                }
                self.buf_file_offset = next_pos;
                self.total_written = next_pos;
            } else {
                self.total_written = next_pos;
            }
        }
        Ok(())
    }

    async fn ensure_chunk_reserved(&mut self, chunk_idx: u32, write_end: u64) -> Result<()> {
        let (is_alloc_meta, cur_tseq) = {
            let g = self.shared_meta.lock().await;
            (g.0.alloc_map.is_allocated(chunk_idx), g.0.truncate_seq)
        };
        let is_alloc = chunk_idx < self.reserved_chunks || is_alloc_meta;
        let needs_cap = !self
            .session
            .is_legacy_no_write_cap_shard(self.inode_id.home_shard())
            && self
                .session
                .valid_write_cap_for(
                    zulufs_common::ChunkId::new(self.inode_id, chunk_idx),
                    None,
                    cur_tseq,
                    write_end,
                )
                .is_none();
        if is_alloc
            && !self
                .session
                .exceeds_paid_byte_limit(self.inode_id, write_end)
            && !needs_cap
        {
            return Ok(());
        }
        let res = crate::file_io::reserve_chunks_v2_or_v1(
            &self.router,
            &self.session,
            self.inode_id,
            chunk_idx,
            false,
            write_end,
        )
        .await?;
        if !res.alloc_map.is_allocated(chunk_idx) {
            return Err(ZulufsError::Codec(format!(
                "NsReserveChunksV2 response omitted requested chunk {chunk_idx} for {:?}",
                self.inode_id
            )));
        }
        if res.paid_byte_limit.is_some_and(|lim| write_end > lim) {
            return Err(ZulufsError::QuotaExceeded(format!(
                "directory quota paid_byte_limit {:?} is below checkpoint write end {write_end} for {:?}",
                res.paid_byte_limit, self.inode_id
            )));
        }
        if let zulufs_common::ChunkAllocMap::Dense { chunk_count } = res.alloc_map {
            self.reserved_chunks = self.reserved_chunks.max(chunk_count);
        }
        {
            let mut g = self.shared_meta.lock().await;
            if res.truncate_seq != g.0.truncate_seq {
                g.1.pending_zero_offset = res.pending_zero_offset;
            }
            g.0.alloc_map = res.alloc_map.clone();
            g.0.truncate_seq = res.truncate_seq;
            g.0.pending_zero_offset = res.pending_zero_offset;
        }
        self.session.with_inode_state_mut(self.inode_id, |st| {
            st.attr.alloc_map = res.alloc_map;
            st.attr.truncate_seq = res.truncate_seq;
        });
        self.session
            .set_paid_byte_limit(self.inode_id, res.paid_byte_limit);
        self.session.clear_reopened_growth_unverified(self.inode_id);
        Ok(())
    }

    async fn dispatch_subblock(&mut self, file_offset: u64, buf: CkptFlushBuf) -> Result<()> {
        self.ensure_writable_and_healthy()?;
        if buf.is_empty() {
            return Ok(());
        }
        let chunk_idx = (file_offset / CHUNK_SIZE_BYTES as u64) as u32;
        let chunk_off = (file_offset % CHUNK_SIZE_BYTES as u64) as u32;
        let end_off = file_offset + buf.len() as u64;
        self.ensure_chunk_reserved(chunk_idx, end_off).await?;

        // Reap any completed tasks early to surface errors fast.
        while let Some(res) = self.tasks.try_join_next() {
            let end = res.map_err(|e| ZulufsError::Io(std::io::Error::other(e.to_string())))??;
            self.completed_end = self.completed_end.max(end);
        }

        let permit = Arc::clone(&self.inflight_sem)
            .acquire_owned()
            .await
            .map_err(|_| {
                ZulufsError::TransportClosed("CheckpointWriter semaphore closed".into())
            })?;

        let router = Arc::clone(&self.router);
        let session = Arc::clone(&self.session);
        let pool = Arc::clone(&self.pool);
        let shared_meta = Arc::clone(&self.shared_meta);
        let chunk_locks = Arc::clone(&self.chunk_locks);

        self.tasks.spawn(async move {
            let _permit = permit;
            let clock = {
                let mut m = chunk_locks.lock();
                Arc::clone(
                    m.entry(chunk_idx)
                        .or_insert_with(|| Arc::new(AsyncRwLock::new(()))),
                )
            };

            // Fast path: disjoint `2 MiB` sub-blocks on the SAME chunk hold `read()` concurrently
            // with `allow_redirect = false` so normal writes execute in parallel, while any ENOSPC
            // or redirect drops `read()`, acquires `write()` to drain ALL sibling sub-block writes
            // on `chunk_idx`, and executes redirect/retry exclusively (`P1-9`, `A-P0-2`)!
            let (res, fast_attr, fast_fence) = {
                let _rg = clock.read().await;
                let (mut attr, mut fence) = {
                    let g = shared_meta.lock().await;
                    (g.0.clone(), g.1.clone())
                };
                let r = match &buf {
                    CkptFlushBuf::Pinned(slice) => {
                        write_chunk_pinned_with_enospc_fallback_inner(
                            &router,
                            &session,
                            &pool,
                            &mut attr,
                            &mut fence,
                            chunk_idx,
                            chunk_off,
                            slice.clone(),
                            false,
                        )
                        .await
                    }
                    CkptFlushBuf::Heap(vec) => {
                        write_chunk_with_enospc_fallback_inner(
                            &router, &session, &pool, &mut attr, &mut fence, chunk_idx, chunk_off,
                            vec, false,
                        )
                        .await
                    }
                };
                (r, attr, fence)
            };

            // If ENOSPC or redirect occurred, acquire exclusive `write()` lock on `chunk_idx` to
            // drain all sibling sub-blocks before freezing/hydrating/retrying (`A-P0-2`)!
            if matches!(
                res,
                Err(ZulufsError::NoSpaceSoftWatermark { .. })
                    | Err(ZulufsError::ChunkRedirectedRefreshMeta { .. })
            ) {
                let _wg = clock.write().await;
                let (mut a2, mut f2) = {
                    let g = shared_meta.lock().await;
                    (g.0.clone(), g.1.clone())
                };
                let _ = match buf {
                    CkptFlushBuf::Pinned(slice) => {
                        write_chunk_pinned_with_enospc_fallback(
                            &router, &session, &pool, &mut a2, &mut f2, chunk_idx, chunk_off, slice,
                        )
                        .await?
                    }
                    CkptFlushBuf::Heap(vec) => {
                        write_chunk_with_enospc_fallback(
                            &router, &session, &pool, &mut a2, &mut f2, chunk_idx, chunk_off, &vec,
                        )
                        .await?
                    }
                };
                let mut g = shared_meta.lock().await;
                g.0.has_stripe_overrides |= a2.has_stripe_overrides;
                if a2.truncate_seq > g.0.truncate_seq {
                    g.0.truncate_seq = a2.truncate_seq;
                    g.1 = f2;
                }
                if a2.stripe_seed.alloc_view_id > g.0.stripe_seed.alloc_view_id {
                    g.0.stripe_seed = a2.stripe_seed;
                }
            } else {
                let _ = res?;
                // A-P2-4: Propagate any refreshed `truncate_seq`/`fence`/`alloc_view_id` learned
                // inside the `clock.read()` fast path back into `shared_meta`!
                let mut g = shared_meta.lock().await;
                g.0.has_stripe_overrides |= fast_attr.has_stripe_overrides;
                if fast_attr.truncate_seq > g.0.truncate_seq {
                    g.0.truncate_seq = fast_attr.truncate_seq;
                    g.1 = fast_fence;
                }
                if fast_attr.stripe_seed.alloc_view_id > g.0.stripe_seed.alloc_view_id {
                    g.0.stripe_seed = fast_attr.stripe_seed;
                }
            }
            Ok(end_off)
        });
        Ok(())
    }

    /// Flushes any trailing buffered bytes, drains all concurrent in-flight `2 MiB` pipeline
    /// tasks, updates `SessionAgent.persisted_size`, and commits `CommitWriteBarrier`.
    pub async fn flush_chain(&mut self) -> Result<u64> {
        self.ensure_writable_and_healthy()?;
        if !self.active_buf.is_empty() {
            let tail = self.take_active_for_flush()?;
            let off = self.buf_file_offset;
            let next_off = off + tail.len() as u64;
            if let Err(err) = self.dispatch_subblock(off, tail).await {
                self.on_write_or_flush_error(matches!(err, ZulufsError::QuotaExceeded(_)))
                    .await;
                return Err(err);
            }
            self.buf_file_offset = next_off;
            self.total_written = self.total_written.max(next_off);
        }
        let mut max_end = self.total_written;
        let mut first_err: Option<ZulufsError> = None;
        let mut saw_quota_err = false;
        while let Some(res) = self.tasks.join_next().await {
            match res.map_err(|e| ZulufsError::Io(std::io::Error::other(e.to_string()))) {
                Ok(Ok(e)) => {
                    self.completed_end = self.completed_end.max(e);
                    max_end = max_end.max(e);
                }
                Ok(Err(e)) | Err(e) => {
                    if matches!(e, ZulufsError::QuotaExceeded(_)) {
                        saw_quota_err = true;
                    }
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            }
        }
        if let Some(err) = first_err {
            self.on_write_or_flush_error(saw_quota_err).await;
            return Err(err);
        }
        self.ensure_writable_and_healthy()?;
        let obs_tseq = {
            let g = self.shared_meta.lock().await;
            g.0.truncate_seq
        };
        let prev_persisted = self.session.with_inode_state_mut(self.inode_id, |st| {
            let prev = (
                st.attr.truncate_seq,
                st.persisted_size,
                st.dirty_size_reported,
            );
            let did_bump = if st.attr.truncate_seq == obs_tseq && max_end > st.persisted_size {
                st.persisted_size = max_end;
                st.dirty_size_reported = false;
                true
            } else {
                false
            };
            (prev, did_bump)
        });
        let committed_attr: InodeAttr = match self
            .router
            .call_meta_shard(
                self.inode_id.home_shard(),
                RpcOpCode::NsCommitWriteBarrier,
                true,
                &CommitWriteBarrierReq {
                    inode_id: self.inode_id,
                    session_id: self.session.session_id(),
                    min_size: max_end,
                    observed_truncate_seq: obs_tseq,
                },
            )
            .await
        {
            Ok(attr) => attr,
            Err(e) => {
                self.poisoned = true;
                if matches!(e, ZulufsError::QuotaExceeded(_)) {
                    self.session.mark_quota_fenced(self.inode_id);
                } else if let Some(((prev_tseq, prev_sz, prev_rep), true)) = prev_persisted {
                    self.session.with_inode_state_mut(self.inode_id, |st| {
                        if st.attr.truncate_seq == prev_tseq && st.persisted_size == max_end {
                            st.persisted_size = prev_sz;
                            st.dirty_size_reported = prev_rep;
                        }
                    });
                }
                return Err(e);
            }
        };
        self.session
            .ack_committed_write_barrier(self.inode_id, &committed_attr, obs_tseq);
        self.coherence
            .on_data_mutated(self.origin, self.inode_id)
            .await;
        Ok(max_end)
    }

    async fn seal_and_atomic_rename_inner(
        &mut self,
        dst_parent: InodeId,
        dst_name: &str,
    ) -> Result<InodeAttr> {
        self.ensure_writable_and_healthy()?;
        let final_size = self.flush_chain().await?;
        self.ensure_writable_and_healthy()?;
        let obs_tseq = {
            let g = self.shared_meta.lock().await;
            g.0.truncate_seq
        };
        let req = SealAndAtomicRenameReq {
            session_id: self.session.session_id(),
            handle_id: self.handle_id,
            tmp_parent: self.tmp_parent,
            tmp_name: self.tmp_name.clone(),
            dst_parent,
            dst_name: dst_name.to_owned(),
            final_size,
            observed_truncate_seq: obs_tseq,
        };
        let mut attr_opt: Option<InodeAttr> = None;
        let split_deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        for attempt in 0..512u16 {
            if attempt > 0 {
                let backoff_ms = u64::from(attempt).saturating_mul(5).min(40);
                tokio::time::sleep(std::time::Duration::from_millis(backoff_ms)).await;
            }
            let dst_shard = self
                .router
                .resolve_dir_partition_shard(dst_parent, dst_name, attempt > 0)
                .await
                .unwrap_or_else(|_| dst_parent.home_shard());
            match self
                .router
                .call_meta_shard(dst_shard, RpcOpCode::NsSealAndAtomicRename, true, &req)
                .await
            {
                Ok(a) => {
                    attr_opt = Some(a);
                    break;
                }
                Err(ZulufsError::StaleDirPartitionEpoch { .. })
                    if attempt < 63 || std::time::Instant::now() < split_deadline =>
                {
                    self.router.invalidate_dir_meta(self.tmp_parent);
                    self.router.invalidate_dir_meta(dst_parent);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        attr_opt.ok_or_else(|| {
            ZulufsError::Busy("ckpt finish exceeded dir partition epoch retries".into())
        })
    }

    /// Flushes the entire pipeline (`flush_chain`) and atomically seals + renames the `.tmp`
    /// checkpoint file into `(dst_parent, dst_name)` via `NsSealAndAtomicRename`.
    ///
    /// On any failure (`EDQUOT`, poisoned state, invalid destination, etc.), automatically aborts
    /// and cleans up the `.tmp` handle, `.tmp` dentry, uncharged storage blocks, and session state
    /// before returning the error.
    pub async fn seal_and_atomic_rename(
        mut self,
        dst_parent: InodeId,
        dst_name: &str,
    ) -> Result<InodeAttr> {
        let attr = match self
            .seal_and_atomic_rename_inner(dst_parent, dst_name)
            .await
        {
            Ok(a) => a,
            Err(err) => {
                let _ = self.abort().await;
                return Err(err);
            }
        };
        // Bump `CoherenceBus` BEFORE dropping `writer_handles` to `0` (`R5 P2-1`)!
        self.coherence
            .on_entry_renamed(
                self.origin,
                self.tmp_parent,
                &self.tmp_name,
                dst_parent,
                dst_name,
                Some(self.inode_id),
            )
            .await;
        self.session.release_inode_handle(self.inode_id, true);
        Ok(attr)
    }

    /// Aborts an in-progress or poisoned `CheckpointWriter`, cancelling in-flight tasks, unlinking
    /// the `.tmp` file, reclaiming uncharged/aborted storage chunks, closing the `.tmp` handle,
    /// and releasing session handle refcount (`P1-9`).
    pub async fn abort(mut self) -> Result<()> {
        self.tasks.abort_all();
        while self.tasks.join_next().await.is_some() {}
        self.session.with_inode_state_mut(self.inode_id, |st| {
            if st.writer_handles <= 1 {
                st.buffered_small = None;
                st.persisted_size = st.attr.size;
                st.dirty_size_reported = true;
            }
        });
        let obs_tseq = {
            let g = self.shared_meta.lock().await;
            g.0.truncate_seq
        };
        let unlink_req = CheckedUnlinkReq {
            req: UnlinkReq {
                parent: self.tmp_parent,
                name: self.tmp_name.clone(),
            },
            caller_uid: 0,
            expected_inode: self.inode_id,
        };
        let split_deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        let mut dentry_removed = false;
        let mut cleanup_ok = false;
        let mut last_unlink_err: Option<ZulufsError> = None;
        for attempt in 0..512u16 {
            if attempt > 0 {
                let backoff_ms = u64::from(attempt).saturating_mul(5).min(40);
                tokio::time::sleep(std::time::Duration::from_millis(backoff_ms)).await;
            }
            let unlink_shard = self
                .router
                .resolve_dir_partition_shard(self.tmp_parent, &self.tmp_name, attempt > 0)
                .await
                .unwrap_or_else(|_| self.tmp_parent.home_shard());
            match self
                .router
                .call_meta_shard::<_, ()>(
                    unlink_shard,
                    RpcOpCode::NsUnlinkChecked,
                    true,
                    &unlink_req,
                )
                .await
            {
                Ok(()) | Err(ZulufsError::EntryNotFound(_)) => {
                    dentry_removed = true;
                    cleanup_ok = true;
                    last_unlink_err = None;
                    break;
                }
                Err(ZulufsError::LockConflict(ref msg))
                    if msg.starts_with("DENTRY_GUARD_MISMATCH:") =>
                {
                    // The temporary dentry was replaced by a different inode while this writer
                    // remained open; leave the replacement untouched and do not emit an eviction
                    // event for its name.
                    dentry_removed = false;
                    cleanup_ok = true;
                    last_unlink_err = None;
                    break;
                }
                Err(ZulufsError::StaleDirPartitionEpoch { .. })
                    if attempt < 63 || std::time::Instant::now() < split_deadline =>
                {
                    self.router.invalidate_dir_meta(self.tmp_parent);
                    continue;
                }
                Err(e) => {
                    last_unlink_err = Some(e);
                    break;
                }
            }
        }
        if !self.session.is_paused() {
            let close_req = CloseFileReq {
                inode_id: self.inode_id,
                session_id: self.session.session_id(),
                handle_id: self.handle_id,
                write: true,
                final_size: None,
                observed_truncate_seq: obs_tseq,
            };
            // Never issue destructive `NsTruncate(0)` here: if another hard link references
            // `self.inode_id`, truncating to 0 would wipe live committed data. Using
            // `NsCloseFilePendingTrim` atomically reclaims uncommitted tail chunks beyond
            // committed `attr.size` (including under `--trash-hours > 0`) while preserving
            // committed data reachable through surviving links.
            let need_pending_trim = self.reserved_chunks > 0 || self.total_written > 0;
            let (close_res, used_pending_trim) = if need_pending_trim {
                let res = self
                    .router
                    .call_meta_shard::<_, ()>(
                        self.inode_id.home_shard(),
                        RpcOpCode::NsCloseFilePendingTrim,
                        true,
                        &close_req,
                    )
                    .await;
                if res
                    .as_ref()
                    .is_err_and(SessionAgent::is_unsupported_meta_opcode_error)
                {
                    let fb = self
                        .router
                        .call_meta_shard::<_, ()>(
                            self.inode_id.home_shard(),
                            RpcOpCode::NsCloseFile,
                            true,
                            &close_req,
                        )
                        .await;
                    (fb, false)
                } else {
                    (res, true)
                }
            } else {
                let res = self
                    .router
                    .call_meta_shard::<_, ()>(
                        self.inode_id.home_shard(),
                        RpcOpCode::NsCloseFile,
                        true,
                        &close_req,
                    )
                    .await;
                (res, false)
            };
            if let Err(ref close_err) = close_res
                && !SessionAgent::is_terminal_close_error(close_err)
            {
                self.session
                    .enqueue_pending_close_async(close_req, used_pending_trim)
                    .await;
            }
        }
        self.session.release_inode_handle(self.inode_id, true);
        if dentry_removed {
            self.coherence
                .on_entry_removed(
                    self.origin,
                    self.tmp_parent,
                    &self.tmp_name,
                    Some(self.inode_id),
                    false,
                )
                .await;
        }
        if cleanup_ok {
            Ok(())
        } else {
            Err(last_unlink_err.unwrap_or_else(|| {
                ZulufsError::Busy("ckpt abort exceeded dir partition epoch retries".into())
            }))
        }
    }
}
