//! Layer 3 distributed client SDK (`ZulufsClient`):
//! - Leader-following Meta RPC routing (`RouterCache`) + lazy permanent `AllocView` cache
//! - Node-aggregated `ClientSessionLease` (`1 s` heartbeat, `2.5 s` self-lock, `< 2 ms`
//!   `FlushWriteBuffer` & `< 5 ms` `RevokeWriteBuffer` callbacks)
//! - Full POSIX metadata operations, `ExclusiveBuffered` `<= 64 KiB` `v == 1` `TinyKV` coalescing,
//!   bounded `<= 2 MiB` sliding-window RMA for `4 MiB..64 MiB` chunks, `fsync` `CommitWriteBarrier`,
//!   `SealAndAtomicRename`, `pending_zero_offset` drain & read zero-masking, and `ENOSPC` fallback.

pub mod ckpt_writer;
pub mod file_io;
pub mod hedged_reader;
pub mod router_cache;
pub mod session_agent;

use std::sync::Arc;
use std::time::Duration;

use zulufs_common::{
    CHUNK_SIZE_BYTES, CheckUnsupportedOpReq, CloseFileReq, CommitWriteBarrierReq, CreateReq,
    DrainPendingZeroReq, FlockMode, FlockReq, GetattrReq, GetattrResp, InodeAttr, InodeAttrResp,
    InodeId, LinkReq, LookupReq, MkdirReq, OpenFileReq, OpenFileResp, ReaddirReq, ReaddirResp,
    ReadlinkReq, ReadlinkResp, RenameReq, ReserveChunksReq, ReserveChunksResp, Result, RmdirReq,
    RpcOpCode, SealAndAtomicRenameReq, SetattrReq, SymlinkReq, TINY_KV_MAX_BYTES, TruncateReq,
    UnlinkReq, UnsupportedOpKind, WriteBufferMode, ZulufsError,
};
use zulufs_io::{AlignedBufferPool, BufferPoolConfig};
use zulufs_transport::{DualModeConfig, DualModeTransport, EndpointAddr, TcpTransport};

pub use ckpt_writer::{CheckpointWriter, DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS};
pub use hedged_reader::{HedgedReader, HedgedReaderConfig, HedgedReaderStats};
pub use router_cache::RouterCache;
pub use session_agent::{LocalInodeState, SessionAgent};

/// Configuration for [`ZulufsClient`].
#[derive(Debug, Clone)]
pub struct ZulufsClientConfig {
    pub meta_endpoints: Vec<EndpointAddr>,
    pub heartbeat_interval: Duration,
    pub buffer_pool: BufferPoolConfig,
}

impl ZulufsClientConfig {
    pub fn new(meta_endpoints: Vec<EndpointAddr>) -> Self {
        Self {
            meta_endpoints,
            heartbeat_interval: Duration::from_secs(1),
            buffer_pool: BufferPoolConfig::default(),
        }
    }
}

/// Handle returned by [`ZulufsClient::create`] and [`ZulufsClient::open`].
#[derive(Debug, Clone)]
pub struct FileHandle {
    pub inode_id: InodeId,
    pub handle_id: u64,
    pub writable: bool,
    pub write_mode: WriteBufferMode,
}

/// End-to-end `zulufs` distributed client.
pub struct ZulufsClient {
    router: Arc<RouterCache>,
    session: Arc<SessionAgent>,
    pool: Arc<AlignedBufferPool>,
}

impl ZulufsClient {
    /// Connects a new [`ZulufsClient`] using default `TcpTransport` (`DualModeTransport::tcp_only`).
    pub async fn connect(config: ZulufsClientConfig) -> Result<Arc<Self>> {
        let transport = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
        Self::connect_with_transport(config, transport).await
    }

    /// Connects a [`ZulufsClient`] with an explicit [`DualModeTransport`] (e.g., with RDMA /
    /// `SimulatedRdmaBackend` for `< 500 ms` failover testing).
    pub async fn connect_with_transport(
        config: ZulufsClientConfig,
        transport: Arc<DualModeTransport>,
    ) -> Result<Arc<Self>> {
        let pool = Arc::new(AlignedBufferPool::new(config.buffer_pool)?);
        let router = RouterCache::new(transport, config.meta_endpoints);
        let _ = router.refresh_chain_table().await;
        let session = SessionAgent::start(Arc::clone(&router), config.heartbeat_interval).await?;

        let r_cb = Arc::clone(&router);
        let s_cb = Arc::clone(&session);
        let p_cb = Arc::clone(&pool);
        session.set_flush_callback(Arc::new(move |ino, revoke| {
            let r = Arc::clone(&r_cb);
            let s = Arc::clone(&s_cb);
            let p = Arc::clone(&p_cb);
            Box::pin(
                async move { file_io::flush_local_small_buffer(&r, &s, &p, ino, revoke).await },
            )
        }));

        Ok(Arc::new(Self {
            router,
            session,
            pool,
        }))
    }

    #[inline]
    pub fn router(&self) -> &Arc<RouterCache> {
        &self.router
    }

    #[inline]
    pub fn session(&self) -> &Arc<SessionAgent> {
        &self.session
    }

    #[inline]
    pub fn session_id(&self) -> u64 {
        self.session.session_id()
    }

    /// Creates a double-buffered `2 MiB` pipelined [`CheckpointWriter`] writing into
    /// `(tmp_parent, tmp_name)` for high-throughput burst checkpoints (`ADR-0003`, `ADR-0006`).
    /// Requests `DirectUnbuffered` from Meta (`expected_size > 64 KiB`) so `CheckpointWriter`'s
    /// private `active_buf` never conflicts with `ExclusiveBuffered` callbacks (`P1-9`).
    pub async fn create_checkpoint_writer(
        &self,
        tmp_parent: InodeId,
        tmp_name: &str,
        mode: u32,
        expected_size: Option<u64>,
        max_in_flight_subblocks: usize,
    ) -> Result<CheckpointWriter> {
        let direct_hint = Some(
            expected_size
                .unwrap_or(CHUNK_SIZE_BYTES as u64)
                .max(TINY_KV_MAX_BYTES as u64 + 1),
        );
        let (fh, attr) = self.create(tmp_parent, tmp_name, mode, direct_hint).await?;
        self.session.with_inode_state_mut(fh.inode_id, |st| {
            st.write_mode = WriteBufferMode::DirectUnbuffered;
        });
        let fence = self
            .session
            .get_inode_state(fh.inode_id)
            .map(|s| s.truncate_fence)
            .unwrap_or_default();
        Ok(CheckpointWriter::new(
            Arc::clone(&self.router),
            Arc::clone(&self.session),
            Arc::clone(&self.pool),
            tmp_parent,
            tmp_name.to_owned(),
            fh.handle_id,
            attr,
            fence,
            max_in_flight_subblocks,
        ))
    }

    /// Shuts down background heartbeat and callback listeners cleanly.
    pub fn shutdown(&self) {
        self.session.shutdown();
    }

    // =========================================================================
    // POSIX Metadata Operations
    // =========================================================================

    pub async fn mkdir(&self, parent: InodeId, name: &str, mode: u32) -> Result<InodeAttr> {
        let resp: InodeAttrResp = self
            .router
            .call_meta(
                false,
                RpcOpCode::NsMkdir,
                true,
                &MkdirReq {
                    parent,
                    name: name.to_owned(),
                    mode,
                    uid: 0,
                    gid: 0,
                },
            )
            .await?;
        Ok(resp.attr)
    }

    pub async fn create(
        &self,
        parent: InodeId,
        name: &str,
        mode: u32,
        expected_size: Option<u64>,
    ) -> Result<(FileHandle, InodeAttr)> {
        let handle_id = self.session.alloc_handle_id();
        let alloc_view_id = self.router.active_alloc_view_id();
        let resp: OpenFileResp = self
            .router
            .call_meta(
                false,
                RpcOpCode::NsCreate,
                true,
                &CreateReq {
                    parent,
                    name: name.to_owned(),
                    mode,
                    uid: 0,
                    gid: 0,
                    session_id: self.session.session_id(),
                    handle_id,
                    callback_endpoint: Some(self.session.callback_endpoint()),
                    expected_size,
                    alloc_view_id,
                },
            )
            .await?;
        let ino = resp.attr.inode_id;
        let io_lock = self.session.inode_io_lock(ino);
        let _io_guard = io_lock.lock().await;
        let effective_mode = if self.session.take_pending_revocation(ino) {
            WriteBufferMode::DirectUnbuffered
        } else {
            resp.write_mode
        };
        self.session.upsert_inode_state(LocalInodeState {
            persisted_size: resp.attr.size,
            attr: resp.attr.clone(),
            truncate_fence: resp.truncate_fence,
            write_mode: effective_mode,
            buffered_small: None,
            dirty_size_reported: true,
            open_handles: 1,
        });
        Ok((
            FileHandle {
                inode_id: ino,
                handle_id,
                writable: true,
                write_mode: effective_mode,
            },
            resp.attr,
        ))
    }

    pub async fn open(
        &self,
        inode_id: InodeId,
        write: bool,
        trunc: bool,
        expected_size: Option<u64>,
    ) -> Result<(FileHandle, OpenFileResp)> {
        let handle_id = self.session.alloc_handle_id();
        let resp: OpenFileResp = self
            .router
            .call_meta(
                false,
                RpcOpCode::NsOpenFile,
                true,
                &OpenFileReq {
                    inode_id,
                    session_id: self.session.session_id(),
                    handle_id,
                    write,
                    trunc,
                    callback_endpoint: Some(self.session.callback_endpoint()),
                    expected_size,
                },
            )
            .await?;
        // Preserve any existing unflushed `buffered_small` on same-client re-open (dropping it
        // ONLY on `trunc == true`) and track open handle count so `close()` cleans up cleanly.
        let io_lock = self.session.inode_io_lock(inode_id);
        let _io_guard = io_lock.lock().await;
        let pre_revoked = if write {
            self.session.take_pending_revocation(inode_id)
        } else {
            self.session.has_pending_revocation(inode_id)
        };
        let resp_mode = if pre_revoked {
            WriteBufferMode::DirectUnbuffered
        } else {
            resp.write_mode
        };
        let updated = self.session.with_inode_state_mut(inode_id, |st| {
            let had_handles = st.open_handles > 0;
            st.open_handles = st.open_handles.saturating_add(1);
            st.truncate_fence = resp.truncate_fence.clone();
            // Never revert a local `DirectUnbuffered` downgrade (applied by a concurrent
            // `ClientRevokeWriteBuffer` callback) back to `ExclusiveBuffered` (`R5 P2-2`).
            if !(had_handles
                && st.write_mode == WriteBufferMode::DirectUnbuffered
                && matches!(resp_mode, WriteBufferMode::ExclusiveBuffered { .. }))
            {
                st.write_mode = resp_mode;
            }
            let seq_changed = resp.attr.truncate_seq != st.attr.truncate_seq;
            if trunc || seq_changed {
                st.buffered_small = None;
                st.attr = resp.attr.clone();
                st.persisted_size = resp.attr.size;
                st.dirty_size_reported = true;
            } else {
                let buf_len = st.buffered_small.as_ref().map_or(0, Vec::len) as u64;
                st.attr = resp.attr.clone();
                st.persisted_size = st.persisted_size.max(resp.attr.size);
                st.attr.size = st.attr.size.max(st.persisted_size).max(buf_len);
            }
        });
        if updated.is_none() {
            self.session.upsert_inode_state(LocalInodeState {
                persisted_size: resp.attr.size,
                attr: resp.attr.clone(),
                truncate_fence: resp.truncate_fence.clone(),
                write_mode: resp_mode,
                buffered_small: None,
                dirty_size_reported: true,
                open_handles: 1,
            });
        }
        Ok((
            FileHandle {
                inode_id,
                handle_id,
                writable: write,
                write_mode: resp_mode,
            },
            resp,
        ))
    }

    pub async fn close(&self, handle: &FileHandle) -> Result<()> {
        let (final_size, obs_seq) = if handle.writable {
            let (sz, seq) = file_io::flush_local_small_buffer(
                &self.router,
                &self.session,
                &self.pool,
                handle.inode_id,
                false,
            )
            .await?;
            (Some(sz), seq)
        } else {
            let seq = self
                .session
                .get_inode_state(handle.inode_id)
                .map_or(0, |s| s.attr.truncate_seq);
            (None, seq)
        };
        let _: () = self
            .router
            .call_meta(
                false,
                RpcOpCode::NsCloseFile,
                true,
                &CloseFileReq {
                    inode_id: handle.inode_id,
                    session_id: self.session.session_id(),
                    handle_id: handle.handle_id,
                    write: handle.writable,
                    final_size,
                    observed_truncate_seq: obs_seq,
                },
            )
            .await?;
        self.session.release_inode_handle(handle.inode_id);
        Ok(())
    }

    pub async fn lookup(&self, parent: InodeId, name: &str) -> Result<InodeAttr> {
        let resp: InodeAttrResp = self
            .router
            .call_meta(
                false,
                RpcOpCode::NsLookup,
                false,
                &LookupReq {
                    parent,
                    name: name.to_owned(),
                },
            )
            .await?;
        Ok(resp.attr)
    }

    pub async fn getattr(&self, inode_id: InodeId) -> Result<GetattrResp> {
        self.router
            .call_meta(false, RpcOpCode::NsGetattr, false, &GetattrReq { inode_id })
            .await
    }

    pub async fn setattr(&self, req: SetattrReq) -> Result<InodeAttr> {
        let ino = req.inode_id;
        let has_size = req.size.is_some();
        if let Some(sz) = req.size {
            let flush_res = file_io::flush_local_small_buffer(
                &self.router,
                &self.session,
                &self.pool,
                ino,
                false,
            )
            .await;
            if sz > 0 {
                flush_res?;
            }
        }
        let attr: InodeAttr = self
            .router
            .call_meta(false, RpcOpCode::NsSetattr, true, &req)
            .await?;
        if has_size && let Ok(ga) = self.getattr(ino).await {
            let io_lock = self.session.inode_io_lock(ino);
            let _io_guard = io_lock.lock().await;
            self.session.with_inode_state_mut(ino, |st| {
                st.persisted_size = ga.attr.size;
                st.attr = ga.attr;
                st.truncate_fence = ga.truncate_fence;
                st.buffered_small = None;
                st.dirty_size_reported = true;
            });
        }
        Ok(attr)
    }

    pub async fn unlink(&self, parent: InodeId, name: &str) -> Result<()> {
        self.router
            .call_meta(
                false,
                RpcOpCode::NsUnlink,
                true,
                &UnlinkReq {
                    parent,
                    name: name.to_owned(),
                },
            )
            .await
    }

    pub async fn rmdir(&self, parent: InodeId, name: &str) -> Result<()> {
        self.router
            .call_meta(
                false,
                RpcOpCode::NsRmdir,
                true,
                &RmdirReq {
                    parent,
                    name: name.to_owned(),
                },
            )
            .await
    }

    pub async fn truncate(&self, inode_id: InodeId, new_size: u64) -> Result<InodeAttr> {
        // Flush own local small buffer and RELEASE `io_lock` BEFORE sending `NsTruncate` so an
        // inbound `ClientRevokeWriteBuffer` callback from Meta on this same client never deadlocks!
        let flush_res = file_io::flush_local_small_buffer(
            &self.router,
            &self.session,
            &self.pool,
            inode_id,
            false,
        )
        .await;
        if new_size > 0 {
            flush_res?;
        }
        let attr: InodeAttr = self
            .router
            .call_meta(
                false,
                RpcOpCode::NsTruncate,
                true,
                &TruncateReq { inode_id, new_size },
            )
            .await?;
        if let Ok(ga) = self.getattr(inode_id).await {
            let io_lock = self.session.inode_io_lock(inode_id);
            let _io_guard = io_lock.lock().await;
            self.session.with_inode_state_mut(inode_id, |st| {
                st.persisted_size = ga.attr.size;
                st.attr = ga.attr;
                st.truncate_fence = ga.truncate_fence;
                st.buffered_small = None;
                st.dirty_size_reported = true;
            });
        }
        Ok(attr)
    }

    pub async fn readdir(
        &self,
        parent: InodeId,
        cursor: Option<u64>,
        limit: usize,
    ) -> Result<ReaddirResp> {
        self.readdir_with_epoch(parent, None, cursor, limit).await
    }

    pub async fn readdir_with_epoch(
        &self,
        parent: InodeId,
        partition_epoch: Option<u64>,
        cursor: Option<u64>,
        limit: usize,
    ) -> Result<ReaddirResp> {
        self.router
            .call_meta(
                false,
                RpcOpCode::NsReaddir,
                false,
                &ReaddirReq {
                    parent,
                    partition_epoch,
                    cursor,
                    limit,
                },
            )
            .await
    }

    pub async fn rename(
        &self,
        src_parent: InodeId,
        src_name: &str,
        dst_parent: InodeId,
        dst_name: &str,
    ) -> Result<()> {
        self.router
            .call_meta(
                false,
                RpcOpCode::NsRename,
                true,
                &RenameReq {
                    src_parent,
                    src_name: src_name.to_owned(),
                    dst_parent,
                    dst_name: dst_name.to_owned(),
                },
            )
            .await
    }

    pub async fn symlink(
        &self,
        parent: InodeId,
        name: &str,
        target_path: &str,
    ) -> Result<InodeAttr> {
        let resp: InodeAttrResp = self
            .router
            .call_meta(
                false,
                RpcOpCode::NsSymlink,
                true,
                &SymlinkReq {
                    parent,
                    name: name.to_owned(),
                    target_path: target_path.to_owned(),
                    uid: 0,
                    gid: 0,
                },
            )
            .await?;
        Ok(resp.attr)
    }

    pub async fn readlink(&self, inode_id: InodeId) -> Result<String> {
        let resp: ReadlinkResp = self
            .router
            .call_meta(
                false,
                RpcOpCode::NsReadlink,
                false,
                &ReadlinkReq { inode_id },
            )
            .await?;
        Ok(resp.target_path)
    }

    pub async fn link(
        &self,
        inode_id: InodeId,
        new_parent: InodeId,
        new_name: &str,
    ) -> Result<InodeAttr> {
        self.router
            .call_meta(
                false,
                RpcOpCode::NsLink,
                true,
                &LinkReq {
                    inode_id,
                    new_parent,
                    new_name: new_name.to_owned(),
                },
            )
            .await
    }

    pub async fn flock(
        &self,
        inode_id: InodeId,
        owner_id: u64,
        mode: FlockMode,
        nonblocking: bool,
    ) -> Result<()> {
        if !matches!(mode, FlockMode::Unlock) && !self.session.is_locally_writable() {
            return Err(ZulufsError::ClientLeaseExpired {
                session_id: self.session.session_id(),
            });
        }
        self.router
            .call_meta(
                false,
                RpcOpCode::NsFlock,
                true,
                &FlockReq {
                    inode_id,
                    session_id: self.session.session_id(),
                    owner_id,
                    mode,
                    nonblocking,
                },
            )
            .await
    }

    pub async fn check_unsupported_op(&self, kind: UnsupportedOpKind) -> Result<()> {
        self.router
            .call_meta(
                false,
                RpcOpCode::NsCheckUnsupportedOp,
                false,
                &CheckUnsupportedOpReq { kind },
            )
            .await
    }

    /// Flushes local buffered writes and commits an explicit `fsync` `CommitWriteBarrier` on Meta.
    pub async fn fsync(&self, handle: &FileHandle) -> Result<InodeAttr> {
        let (flushed_size, obs_seq) = file_io::flush_local_small_buffer(
            &self.router,
            &self.session,
            &self.pool,
            handle.inode_id,
            false,
        )
        .await?;
        let attr: InodeAttr = self
            .router
            .call_meta(
                false,
                RpcOpCode::NsCommitWriteBarrier,
                true,
                &CommitWriteBarrierReq {
                    inode_id: handle.inode_id,
                    session_id: self.session.session_id(),
                    min_size: flushed_size,
                    observed_truncate_seq: obs_seq,
                },
            )
            .await?;
        self.session.with_inode_state_mut(handle.inode_id, |st| {
            st.attr.size = st.attr.size.max(attr.size);
            st.dirty_size_reported = true;
        });
        Ok(attr)
    }

    /// Flushes `.tmp` checkpoint writes and atomically seals + renames to destination in 1 Raft commit.
    pub async fn seal_and_atomic_rename(
        &self,
        handle: &FileHandle,
        tmp_parent: InodeId,
        tmp_name: &str,
        dst_parent: InodeId,
        dst_name: &str,
    ) -> Result<InodeAttr> {
        let (final_size, obs_seq) = file_io::flush_local_small_buffer(
            &self.router,
            &self.session,
            &self.pool,
            handle.inode_id,
            false,
        )
        .await?;
        let res: InodeAttr = self
            .router
            .call_meta(
                false,
                RpcOpCode::NsSealAndAtomicRename,
                true,
                &SealAndAtomicRenameReq {
                    session_id: self.session.session_id(),
                    handle_id: handle.handle_id,
                    tmp_parent,
                    tmp_name: tmp_name.to_owned(),
                    dst_parent,
                    dst_name: dst_name.to_owned(),
                    final_size,
                    observed_truncate_seq: obs_seq,
                },
            )
            .await?;
        self.session.release_inode_handle(handle.inode_id);
        Ok(res)
    }

    // =========================================================================
    // Data-Plane Read / Write (`0 B` inline on Meta)
    // =========================================================================

    /// Writes `data` at file byte `offset` using `ExclusiveBuffered` small-file coalescing
    /// (`<= 64 KiB` -> `v == 1` `TinyKV`) or bounded `<= 2 MiB` RMA windows, serialized per-inode
    /// against concurrent `FlushWriteBuffer` / `RevokeWriteBuffer` callbacks.
    pub async fn pwrite(&self, handle: &FileHandle, offset: u64, data: &[u8]) -> Result<usize> {
        if !handle.writable {
            return Err(ZulufsError::InvalidArgument(
                "file handle not opened for writing".into(),
            ));
        }
        if !self.session.is_locally_writable() {
            return Err(ZulufsError::ClientLeaseExpired {
                session_id: self.session.session_id(),
            });
        }
        if data.is_empty() {
            return Ok(0);
        }

        let ino = handle.inode_id;
        let io_lock = self.session.inode_io_lock(ino);
        let _io_guard = io_lock.lock().await;

        let state = match self.session.get_inode_state(ino) {
            Some(s) if !matches!(s.write_mode, WriteBufferMode::DirectUnbuffered) => s,
            _ => {
                let ga = self.getattr(ino).await?;
                // Update existing map entry in place so concurrent `close()` `open_handles`
                // decrements are NEVER clobbered by a stale clone (`R4 P2-2`).
                if let Some(updated) = self.session.with_inode_state_mut(ino, |prev| {
                    let seq_changed = prev.attr.truncate_seq != ga.attr.truncate_seq;
                    if seq_changed {
                        prev.buffered_small = None;
                        prev.persisted_size = ga.attr.size;
                        prev.dirty_size_reported = true;
                    } else {
                        prev.persisted_size = prev.persisted_size.max(ga.attr.size);
                    }
                    prev.attr = ga.attr.clone();
                    prev.truncate_fence = ga.truncate_fence.clone();
                    prev.clone()
                }) {
                    updated
                } else {
                    let st = LocalInodeState {
                        persisted_size: ga.attr.size,
                        attr: ga.attr,
                        truncate_fence: ga.truncate_fence,
                        write_mode: handle.write_mode,
                        buffered_small: None,
                        dirty_size_reported: true,
                        open_handles: 1,
                    };
                    self.session.upsert_inode_state(st.clone());
                    st
                }
            }
        };

        // Drain any active `pending_zero_offset` BEFORE writing (`ADR-0009`).
        if state.truncate_fence.pending_zero_offset.is_some() {
            let _: () = self
                .router
                .call_meta(
                    false,
                    RpcOpCode::NsDrainPendingZero,
                    true,
                    &DrainPendingZeroReq { inode_id: ino },
                )
                .await?;
            self.session.with_inode_state_mut(ino, |st| {
                st.truncate_fence.pending_zero_offset = None;
                st.attr.pending_zero_offset = None;
            });
        }

        let end = offset
            .checked_add(data.len() as u64)
            .ok_or_else(|| ZulufsError::InvalidArgument("pwrite offset overflow".into()))?;

        // Re-check `write_mode` under `io_lock` after `.await` so a concurrent `RevokeWriteBuffer`
        // callback can NEVER race into re-buffering data after downgrade to `DirectUnbuffered`!
        let coalesced = self
            .session
            .with_inode_state_mut(ino, |st| {
                let can_coalesce_small = matches!(
                    st.write_mode,
                    WriteBufferMode::ExclusiveBuffered { holder_session }
                        if holder_session == self.session.session_id()
                ) && end <= TINY_KV_MAX_BYTES as u64
                    && st.persisted_size == 0
                    && st.attr.size <= TINY_KV_MAX_BYTES as u64
                    && (st.buffered_small.is_some() || st.attr.size == 0);
                if can_coalesce_small {
                    let buf = st.buffered_small.get_or_insert_with(Vec::new);
                    if buf.len() < end as usize {
                        buf.resize(end as usize, 0);
                    }
                    buf[offset as usize..end as usize].copy_from_slice(data);
                    if end > st.attr.size {
                        st.attr.size = end;
                    }
                    // Do NOT advance `persisted_size` or mark `dirty_size_reported = false` for
                    // unflushed RAM bytes — `SessionHeartbeat` must NEVER inflate Meta EOF ahead
                    // of durable storage persistence!
                    true
                } else {
                    false
                }
            })
            .unwrap_or(false);

        if coalesced {
            return Ok(data.len());
        }

        // Flush any prior small buffer first before transitioning to direct/large chunk writes.
        let _ = file_io::flush_local_small_buffer_locked(
            &self.router,
            &self.session,
            &self.pool,
            ino,
            false,
        )
        .await?;

        let mut cur_state = self
            .session
            .get_inode_state(ino)
            .ok_or_else(|| ZulufsError::EntryNotFound(format!("{ino:?}")))?;

        let mut written = 0usize;
        while written < data.len() {
            let file_off = offset + written as u64;
            let chunk_idx = (file_off / CHUNK_SIZE_BYTES as u64) as u32;
            let chunk_off = (file_off % CHUNK_SIZE_BYTES as u64) as u32;
            let step = (data.len() - written).min(CHUNK_SIZE_BYTES - chunk_off as usize);
            let slice = &data[written..written + step];

            if !cur_state.attr.alloc_map.is_allocated(chunk_idx) {
                let sparse = chunk_idx > cur_state.attr.alloc_map.reserved_upper_bound();
                let res: ReserveChunksResp = self
                    .router
                    .call_meta(
                        false,
                        RpcOpCode::NsReserveChunks,
                        true,
                        &ReserveChunksReq {
                            inode_id: ino,
                            target_chunk_idx: chunk_idx,
                            sparse,
                        },
                    )
                    .await?;
                cur_state.attr.alloc_map = res.alloc_map;
                if res.truncate_seq != cur_state.attr.truncate_seq {
                    let ga = self.getattr(ino).await?;
                    cur_state.attr = ga.attr;
                    cur_state.truncate_fence = ga.truncate_fence;
                    if cur_state.truncate_fence.pending_zero_offset.is_some() {
                        let _: () = self
                            .router
                            .call_meta(
                                false,
                                RpcOpCode::NsDrainPendingZero,
                                true,
                                &DrainPendingZeroReq { inode_id: ino },
                            )
                            .await?;
                        cur_state.truncate_fence.pending_zero_offset = None;
                        cur_state.attr.pending_zero_offset = None;
                    }
                }
            }

            let _ = file_io::write_chunk_with_enospc_fallback(
                &self.router,
                &self.pool,
                &mut cur_state.attr,
                &mut cur_state.truncate_fence,
                chunk_idx,
                chunk_off,
                slice,
            )
            .await?;

            written += step;
        }

        self.session.with_inode_state_mut(ino, |st| {
            let seq_changed = cur_state.attr.truncate_seq != st.attr.truncate_seq;
            if seq_changed {
                st.buffered_small = None;
                st.persisted_size = cur_state.attr.size;
                st.attr.size = cur_state.attr.size;
                st.dirty_size_reported = true;
            }
            st.attr.alloc_map = cur_state.attr.alloc_map;
            st.attr.has_stripe_overrides = cur_state.attr.has_stripe_overrides;
            st.attr.truncate_seq = cur_state.attr.truncate_seq;
            st.attr.pending_zero_offset = cur_state.attr.pending_zero_offset;
            st.truncate_fence = cur_state.truncate_fence;
            if end > st.persisted_size {
                st.persisted_size = end;
                st.dirty_size_reported = false;
            }
            if end > st.attr.size {
                st.attr.size = end;
            }
        });

        Ok(data.len())
    }

    /// Reads `[offset, offset + len)` from `inode_id` (clamped to `attr.size` merged with own
    /// unreported storage-persisted `persisted_size`), applying `min_valid_truncate_seq` and
    /// chunk-scoped `pending_zero_offset` read-time zero-masking.
    pub async fn pread(&self, inode_id: InodeId, offset: u64, len: usize) -> Result<Vec<u8>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        // Serve directly from own local `ExclusiveBuffered` write buffer if present!
        if let Some(st) = self.session.get_inode_state(inode_id)
            && let Some(ref buf) = st.buffered_small
        {
            let start = (offset as usize).min(buf.len());
            let end = (offset as usize).saturating_add(len).min(buf.len());
            return Ok(buf[start..end].to_vec());
        }

        let ga = self.getattr(inode_id).await?;
        let attr = ga.attr;
        let fence = ga.truncate_fence;

        let effective_size = match self.session.get_inode_state(inode_id) {
            Some(local) if local.attr.truncate_seq == attr.truncate_seq => {
                attr.size.max(local.persisted_size)
            }
            _ => attr.size,
        };

        if offset >= effective_size {
            return Ok(Vec::new());
        }
        let read_end = offset.saturating_add(len as u64).min(effective_size);
        let total = (read_end - offset) as usize;
        let mut out = vec![0u8; total];

        let mut done = 0usize;
        while done < total {
            let file_off = offset + done as u64;
            let chunk_idx = (file_off / CHUNK_SIZE_BYTES as u64) as u32;
            let chunk_off = (file_off % CHUNK_SIZE_BYTES as u64) as u32;
            let step = (total - done).min(CHUNK_SIZE_BYTES - chunk_off as usize);

            if attr.alloc_map.is_allocated(chunk_idx) {
                let got = file_io::read_chunk_with_refresh(
                    &self.router,
                    &self.pool,
                    &attr,
                    &fence,
                    chunk_idx,
                    chunk_off,
                    step as u32,
                )
                .await?;
                let copy_len = got.len().min(step);
                out[done..done + copy_len].copy_from_slice(&got[..copy_len]);
            }
            done += step;
        }

        // Mask ONLY the straddled boundary chunk's unzeroed tail `[pz .. next_chunk_boundary)`
        // to `0x00` so valid post-truncate writes in higher chunks are never blanked!
        if let Some(pz) = fence.pending_zero_offset {
            let pz_chunk_end =
                ((pz / CHUNK_SIZE_BYTES as u64) + 1).saturating_mul(CHUNK_SIZE_BYTES as u64);
            let mask_start = pz.max(offset);
            let mask_end = read_end.min(pz_chunk_end);
            if mask_end > mask_start {
                let from = (mask_start - offset) as usize;
                let to = (mask_end - offset) as usize;
                out[from..to].fill(0);
            }
        }

        Ok(out)
    }
}
