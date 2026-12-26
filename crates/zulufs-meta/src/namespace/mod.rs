//! `NamespaceGroup` (`gid = HomeShardId + 1`) Raft service with:
//! - Linearizable reads & quorum-verified `SessionHeartbeat` ACKs (`P1-2`)
//! - Leader-election `3.5 s` in-RAM grace seeding (`P0-4`)
//! - Non-blocking Leader callbacks (`FlushWriteBuffer`, `RevokeWriteBuffer`, `DrainPendingZero`)
//!   executed strictly OUTSIDE `RaftStateMachine::apply()` (`P0-1`).

pub mod fsm;
pub mod fsm_leases;
pub mod graveyard_gc;
pub mod types;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use openraft::{BasicNode, Raft};
use parking_lot::Mutex;
use zulufs_common::{
    CHUNK_SIZE_BYTES, ChainEpoch, CheckUnsupportedOpReq, ChunkId, ChunkStripeRecord, ChunkVersion,
    CloseFileReq, CommitWriteBarrierReq, CreateReq, DirMeta, DrainPendingZeroReq, FileType,
    FlockMode, FlockReq, FlushWriteBufferReq, FlushWriteBufferResp, GetChunkRoutingReq,
    GetChunkRoutingResp, GetattrReq, GetattrResp, InodeAttr, InodeAttrResp, InodeId, LinkReq,
    LookupDentryResp, LookupReq, MkdirReq, OpenFileReq, OpenFileResp, ReaddirReq, ReaddirResp,
    ReadlinkReq, ReadlinkResp, RecordChunkStripeOverrideReq, RenameReq, ReserveChunksReq,
    ReserveChunksResp, RevokeWriteBufferReq, RevokeWriteBufferResp, RmdirReq, RpcOpCode,
    SealAndAtomicRenameReq, SessionHeartbeatReq, SessionHeartbeatResp, SetattrReq, SymlinkReq,
    TruncateReq, UnlinkReq, UnsupportedOpKind, WireFrameHeader, WriteBufferMode, ZulufsError,
    dir_name_hash16,
};
use zulufs_kv::{CHUNK_STRIPE_KEY_TAG, DirIndexStore, KvEngine, encode_chunk_stripe_key};
use zulufs_transport::{DualModeTransport, EndpointAddr};

pub use fsm::NamespaceFsm;
pub use types::*;

use crate::namespace::graveyard_gc::{
    fetch_chain_table, resolve_current_chain, send_storage_truncate,
};
use crate::placement::PlacementService;
use crate::raft_adaptor::{
    GroupCfHandles, MetaRaftRequest, MetaRaftResponse, MetaTypeConfig, namespace_group_id,
};

fn now_wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

struct LeaderSessionLeases {
    epoch_origin: Instant,
    seeded_term: u64,
    expiries_ms: HashMap<u64, u64>,
}

impl LeaderSessionLeases {
    fn new() -> Self {
        Self {
            epoch_origin: Instant::now(),
            seeded_term: 0,
            expiries_ms: HashMap::new(),
        }
    }

    fn now_mono_ms(&self) -> u64 {
        self.epoch_origin.elapsed().as_millis() as u64
    }
}

/// High-level `NamespaceGroup` Raft service.
pub struct NamespaceService<K: KvEngine + DirIndexStore> {
    raft: Raft<MetaTypeConfig>,
    kv: Arc<K>,
    cfs: GroupCfHandles,
    fsm: Arc<NamespaceFsm>,
    transport: Arc<DualModeTransport>,
    placement: Arc<PlacementService>,
    leases: Mutex<LeaderSessionLeases>,
    /// Serializes `session_heartbeat` lease renewals against `sweep_expired_sessions_once`
    /// expiry sweeps so an ACK can never race an in-flight `ExpireClientSession` (`ADR-0006`).
    lease_op_lock: tokio::sync::Mutex<()>,
}

impl<K: KvEngine + DirIndexStore> NamespaceService<K> {
    pub fn new(
        raft: Raft<MetaTypeConfig>,
        kv: Arc<K>,
        cfs: GroupCfHandles,
        fsm: Arc<NamespaceFsm>,
        transport: Arc<DualModeTransport>,
        placement: Arc<PlacementService>,
    ) -> Arc<Self> {
        Arc::new(Self {
            raft,
            kv,
            cfs,
            fsm,
            transport,
            placement,
            leases: Mutex::new(LeaderSessionLeases::new()),
            lease_op_lock: tokio::sync::Mutex::new(()),
        })
    }

    pub fn raft(&self) -> &Raft<MetaTypeConfig> {
        &self.raft
    }

    pub fn kv(&self) -> &Arc<K> {
        &self.kv
    }

    pub fn cfs(&self) -> GroupCfHandles {
        self.cfs
    }

    pub fn fsm(&self) -> &Arc<NamespaceFsm> {
        &self.fsm
    }

    pub fn is_leader(&self) -> bool {
        let metrics = self.raft.metrics();
        let m = metrics.borrow();
        m.current_leader == Some(m.id)
    }

    fn not_leader_err(&self) -> ZulufsError {
        let m = self.raft.metrics().borrow().clone();
        let leader_id = m.current_leader;
        let leader_addr = leader_id.and_then(|lid| {
            m.membership_config
                .membership()
                .get_node(&lid)
                .map(|n: &BasicNode| n.addr.clone())
        });
        ZulufsError::NotLeader {
            group_id: namespace_group_id(self.fsm.config().home_shard),
            leader_id,
            leader_addr,
        }
    }

    async fn ensure_term_seeded(&self) -> zulufs_common::Result<u64> {
        let term = self.raft.metrics().borrow().current_term;
        let needs_seed = self.leases.lock().seeded_term != term;
        if needs_seed {
            let persisted_sessions = self
                .kv
                .scan_prefix(self.cfs.state_cf, PREFIX_SESSION)
                .await?;
            let grace = self.fsm.config().session_grace_ms;
            let mut leases = self.leases.lock();
            let now_ms = leases.now_mono_ms();
            if leases.seeded_term != term {
                leases.seeded_term = term;
                leases.expiries_ms.clear();
                for (_k, v) in persisted_sessions {
                    if let Ok(rec) = serde_json::from_slice::<ClientSessionRecord>(&v) {
                        leases
                            .expiries_ms
                            .insert(rec.session_id, now_ms.saturating_add(grace));
                    }
                }
            }
            return Ok(now_ms);
        }
        Ok(self.leases.lock().now_mono_ms())
    }

    /// Verifies linearizable leadership AND seeds a full `3.5 s` in-RAM grace window for all
    /// persisted `ClientSessionLease`s on Leader term transitions (`ADR-0006`).
    async fn ensure_linearizable_leader(&self) -> zulufs_common::Result<u64> {
        self.raft
            .ensure_linearizable()
            .await
            .map_err(|_| self.not_leader_err())?;
        self.ensure_term_seeded().await
    }

    fn touch_session_lease(&self, session_id: u64, anchor_ms: u64) {
        let grace = self.fsm.config().session_grace_ms;
        let new_exp = anchor_ms.saturating_add(grace);
        let mut leases = self.leases.lock();
        let entry = leases.expiries_ms.entry(session_id).or_insert(0);
        if new_exp > *entry {
            *entry = new_exp;
        }
    }

    /// Refreshes an ALREADY-ACTIVE session's coordinator lease expiry without ever re-inserting
    /// an expired/evicted zombie session (`ADR-0006` `R5 P1-1`).
    fn refresh_existing_session_lease(&self, session_id: u64, anchor_ms: u64) {
        let grace = self.fsm.config().session_grace_ms;
        let new_exp = anchor_ms.saturating_add(grace);
        let mut leases = self.leases.lock();
        if let Some(entry) = leases.expiries_ms.get_mut(&session_id)
            && new_exp > *entry
        {
            *entry = new_exp;
        }
    }

    pub(crate) async fn propose_internal(
        &self,
        cmd: NamespaceCmd,
    ) -> zulufs_common::Result<Vec<u8>> {
        let payload = serde_json::to_vec(&cmd).map_err(|e| ZulufsError::Codec(e.to_string()))?;
        let req = MetaRaftRequest {
            proposed_ts_ms: now_wall_ms(),
            payload,
        };
        let write_resp = self
            .raft
            .client_write(req)
            .await
            .map_err(|_| self.not_leader_err())?;
        match write_resp.data {
            MetaRaftResponse::Ok(bytes) => Ok(bytes),
            MetaRaftResponse::Err(werr) => Err(ZulufsError::from(werr)),
        }
    }

    pub async fn bootstrap_root(&self) -> zulufs_common::Result<()> {
        let _ = self.propose_internal(NamespaceCmd::BootstrapRoot).await?;
        Ok(())
    }

    pub async fn mkdir(&self, req: MkdirReq) -> zulufs_common::Result<InodeAttrResp> {
        let raw = self.propose_internal(NamespaceCmd::Mkdir(req)).await?;
        serde_json::from_slice(&raw).map_err(|e| ZulufsError::Codec(e.to_string()))
    }

    pub async fn create(&self, req: CreateReq) -> zulufs_common::Result<OpenFileResp> {
        let sess_id = req.session_id;
        let raw = self.propose_internal(NamespaceCmd::Create(req)).await?;
        {
            let _op_guard = self.lease_op_lock.lock().await;
            let now_ms = self.ensure_term_seeded().await?;
            self.touch_session_lease(sess_id, now_ms);
        }
        serde_json::from_slice(&raw).map_err(|e| ZulufsError::Codec(e.to_string()))
    }

    /// Executes `OpenFile` with non-blocking Leader-side `FlushWriteBuffer` / `RevokeWriteBuffer`
    /// callbacks strictly OUTSIDE `RaftStateMachine::apply()`, retrying cleanly if a concurrent
    /// writer acquired `ExclusiveBuffered` between the pre-check and `OpenWrite` commit (`ADR-0006`).
    pub async fn open_file(&self, req: OpenFileReq) -> zulufs_common::Result<OpenFileResp> {
        let now_ms = self.ensure_linearizable_leader().await?;

        if !req.write {
            let open_st = self
                .fsm
                .load_open_state(self.kv.as_ref(), self.cfs, req.inode_id)
                .await?;
            let mut flushed_barrier: Option<(u64, u32)> = None;
            if let WriteBufferMode::ExclusiveBuffered { holder_session }
            | WriteBufferMode::Revoking { holder_session } = open_st.write_mode
                && holder_session != req.session_id
            {
                flushed_barrier = self
                    .flush_or_expire_holder(req.inode_id, holder_session, false)
                    .await?;
            }
            let raw = self
                .propose_internal(NamespaceCmd::OpenRead {
                    inode_id: req.inode_id,
                    session_id: req.session_id,
                    handle_id: req.handle_id,
                    callback_endpoint: req.callback_endpoint,
                    flushed_barrier,
                })
                .await?;
            {
                let _op_guard = self.lease_op_lock.lock().await;
                let post_ms = self.leases.lock().now_mono_ms();
                self.touch_session_lease(req.session_id, post_ms.max(now_ms));
            }
            return serde_json::from_slice(&raw).map_err(|e| ZulufsError::Codec(e.to_string()));
        }

        // Write open: loop to close any TOCTOU window where another session acquired
        // `ExclusiveBuffered` between pre-check and Raft `OpenWrite` commit!
        let mut revoked_flushed: Option<(u64, u32)> = None;
        let mut revoked_holder: Option<u64> = None;
        for _attempt in 0..6 {
            let open_st = self
                .fsm
                .load_open_state(self.kv.as_ref(), self.cfs, req.inode_id)
                .await?;
            if let WriteBufferMode::ExclusiveBuffered { holder_session }
            | WriteBufferMode::Revoking { holder_session } = open_st.write_mode
                && holder_session != req.session_id
                && revoked_holder != Some(holder_session)
            {
                let _ = self
                    .propose_internal(NamespaceCmd::BeginBufferRevoke {
                        inode_id: req.inode_id,
                        holder_session,
                    })
                    .await?;
                revoked_flushed = self
                    .flush_or_expire_holder(req.inode_id, holder_session, true)
                    .await?;
                revoked_holder = Some(holder_session);
            }

            match self
                .propose_internal(NamespaceCmd::OpenWrite {
                    inode_id: req.inode_id,
                    session_id: req.session_id,
                    handle_id: req.handle_id,
                    trunc: req.trunc,
                    callback_endpoint: req.callback_endpoint.clone(),
                    expected_size: req.expected_size,
                    revoked_flushed,
                    revoked_holder,
                })
                .await
            {
                Ok(raw) => {
                    {
                        let _op_guard = self.lease_op_lock.lock().await;
                        let post_ms = self.leases.lock().now_mono_ms();
                        self.touch_session_lease(req.session_id, post_ms.max(now_ms));
                    }
                    return serde_json::from_slice(&raw)
                        .map_err(|e| ZulufsError::Codec(e.to_string()));
                }
                Err(ZulufsError::LockConflict(msg))
                    if msg.starts_with("BUFFER_REVOKE_REQUIRED:") =>
                {
                    if let Some(sid_str) = msg.strip_prefix("BUFFER_REVOKE_REQUIRED:")
                        && let Ok(holder_session) = sid_str.parse::<u64>()
                    {
                        let _ = self
                            .propose_internal(NamespaceCmd::BeginBufferRevoke {
                                inode_id: req.inode_id,
                                holder_session,
                            })
                            .await?;
                        revoked_flushed = self
                            .flush_or_expire_holder(req.inode_id, holder_session, true)
                            .await?;
                        revoked_holder = Some(holder_session);
                        continue;
                    }
                    return Err(ZulufsError::LockConflict(msg));
                }
                Err(e) => return Err(e),
            }
        }
        Err(ZulufsError::LockConflict(
            "exceeded OpenWrite buffer revocation retries".into(),
        ))
    }

    async fn revoke_active_buffer_holder(
        &self,
        inode_id: InodeId,
    ) -> zulufs_common::Result<(Option<(u64, u32)>, Option<u64>)> {
        let _ = self.ensure_linearizable_leader().await?;
        let open_st = self
            .fsm
            .load_open_state(self.kv.as_ref(), self.cfs, inode_id)
            .await?;
        if let WriteBufferMode::ExclusiveBuffered { holder_session }
        | WriteBufferMode::Revoking { holder_session } = open_st.write_mode
        {
            let _ = self
                .propose_internal(NamespaceCmd::BeginBufferRevoke {
                    inode_id,
                    holder_session,
                })
                .await?;
            let flushed = self
                .flush_or_expire_holder(inode_id, holder_session, true)
                .await?;
            return Ok((flushed, Some(holder_session)));
        }
        Ok((None, None))
    }

    /// Calls `FlushWriteBuffer` (`revoke == false`) or `RevokeWriteBuffer` (`revoke == true`)
    /// on `holder_session`'s Raft-persisted `callback_endpoint` OUTSIDE `apply()`. If the holder
    /// is unreachable/crashed, awaits `holder_session`'s `3.5 s` coordinator lease expiry and
    /// sweeps `ExpireClientSession(holder_session)` cleanly without blocking any other clients!
    async fn flush_or_expire_holder(
        &self,
        inode_id: InodeId,
        holder_session: u64,
        revoke: bool,
    ) -> zulufs_common::Result<Option<(u64, u32)>> {
        let holder_rec = self
            .fsm
            .load_session(self.kv.as_ref(), self.cfs, holder_session)
            .await?;

        if let Some(ref cb_ep) = holder_rec.callback_endpoint {
            let ep = EndpointAddr::from(cb_ep.as_str());
            let (op, payload) = if revoke {
                (
                    RpcOpCode::ClientRevokeWriteBuffer,
                    serde_json::to_vec(&RevokeWriteBufferReq { inode_id })
                        .map_err(|e| ZulufsError::Codec(e.to_string()))?,
                )
            } else {
                (
                    RpcOpCode::ClientFlushWriteBuffer,
                    serde_json::to_vec(&FlushWriteBufferReq { inode_id })
                        .map_err(|e| ZulufsError::Codec(e.to_string()))?,
                )
            };
            let hdr =
                WireFrameHeader::new(op as u16, 0, 0, ChainEpoch(0), ChunkVersion::ZERO, 0, 0);
            if let Ok(resp_bytes) = tokio::time::timeout(
                Duration::from_millis(500),
                self.transport.call_rpc(&ep, hdr, Bytes::from(payload)),
            )
            .await
            .unwrap_or_else(|_| Err(ZulufsError::TransportClosed("callback timeout".into())))
            {
                if revoke {
                    if let Ok(r) = serde_json::from_slice::<RevokeWriteBufferResp>(&resp_bytes) {
                        return Ok(Some((r.flushed_size, r.observed_truncate_seq)));
                    }
                } else if let Ok(r) = serde_json::from_slice::<FlushWriteBufferResp>(&resp_bytes) {
                    return Ok(Some((r.flushed_size, r.observed_truncate_seq)));
                }
            }
        }

        // Unreachable/crashed buffer holder: wait until its `3.5 s` coordinator grace expires,
        // re-checking open_st (in case holder closed normally) and leadership each tick!
        let mut retry_ticks = 0u32;
        loop {
            if !self.is_leader() {
                return Err(self.not_leader_err());
            }
            let open_st = self
                .fsm
                .load_open_state(self.kv.as_ref(), self.cfs, inode_id)
                .await?;
            let still_holder = matches!(
                open_st.write_mode,
                WriteBufferMode::ExclusiveBuffered { holder_session: h }
                    | WriteBufferMode::Revoking { holder_session: h }
                    if h == holder_session
            );
            if !still_holder {
                return Ok(None);
            }
            let rem_ms = {
                let leases = self.leases.lock();
                let now_ms = leases.now_mono_ms();
                leases
                    .expiries_ms
                    .get(&holder_session)
                    .map_or(0, |&exp| exp.saturating_sub(now_ms))
            };
            if rem_ms == 0 {
                let _op_guard = self.lease_op_lock.lock().await;
                let now_ms = self.ensure_linearizable_leader().await?;
                let still_expired = {
                    let leases = self.leases.lock();
                    leases
                        .expiries_ms
                        .get(&holder_session)
                        .is_none_or(|&exp| now_ms >= exp)
                };
                if !still_expired {
                    continue;
                }
                let _ = self
                    .propose_internal(NamespaceCmd::ExpireClientSession {
                        session_id: holder_session,
                    })
                    .await?;
                {
                    let mut leases = self.leases.lock();
                    if leases
                        .expiries_ms
                        .get(&holder_session)
                        .is_some_and(|&exp| exp <= now_ms)
                    {
                        leases.expiries_ms.remove(&holder_session);
                    }
                }
                return Ok(None);
            }
            tokio::time::sleep(Duration::from_millis(rem_ms.min(50))).await;
            retry_ticks = retry_ticks.saturating_add(1);
            if retry_ticks.is_multiple_of(5)
                && let Some(ref cb_ep) = holder_rec.callback_endpoint
            {
                let ep = EndpointAddr::from(cb_ep.as_str());
                let (op, payload) = if revoke {
                    (
                        RpcOpCode::ClientRevokeWriteBuffer,
                        serde_json::to_vec(&RevokeWriteBufferReq { inode_id })
                            .map_err(|e| ZulufsError::Codec(e.to_string()))?,
                    )
                } else {
                    (
                        RpcOpCode::ClientFlushWriteBuffer,
                        serde_json::to_vec(&FlushWriteBufferReq { inode_id })
                            .map_err(|e| ZulufsError::Codec(e.to_string()))?,
                    )
                };
                let hdr =
                    WireFrameHeader::new(op as u16, 0, 0, ChainEpoch(0), ChunkVersion::ZERO, 0, 0);
                if let Ok(resp_bytes) = tokio::time::timeout(
                    Duration::from_millis(250),
                    self.transport.call_rpc(&ep, hdr, Bytes::from(payload)),
                )
                .await
                .unwrap_or_else(|_| Err(ZulufsError::TransportClosed("callback timeout".into())))
                {
                    if revoke {
                        if let Ok(r) = serde_json::from_slice::<RevokeWriteBufferResp>(&resp_bytes)
                        {
                            return Ok(Some((r.flushed_size, r.observed_truncate_seq)));
                        }
                    } else if let Ok(r) =
                        serde_json::from_slice::<FlushWriteBufferResp>(&resp_bytes)
                    {
                        return Ok(Some((r.flushed_size, r.observed_truncate_seq)));
                    }
                }
            }
        }
    }

    pub async fn close_file(&self, req: CloseFileReq) -> zulufs_common::Result<()> {
        let sess_id = req.session_id;
        let _ = self.propose_internal(NamespaceCmd::CloseFile(req)).await?;
        {
            let _op_guard = self.lease_op_lock.lock().await;
            let now_ms = self.ensure_term_seeded().await?;
            self.refresh_existing_session_lease(sess_id, now_ms);
        }
        Ok(())
    }

    pub async fn lookup(&self, req: LookupReq) -> zulufs_common::Result<InodeAttrResp> {
        let resp = self.lookup_dentry(req.clone()).await?;
        let attr = resp.attr.ok_or(ZulufsError::EntryNotFound(req.name))?;
        Ok(InodeAttrResp {
            file_type: attr.file_type,
            attr,
            parent_dir_partition_epoch: resp.parent_dir_partition_epoch,
        })
    }

    /// Partition-epoch-tagged lookup (`NsLookupDentry`) returning the parent directory's
    /// authoritative `parent_dir_partition_epoch` on BOTH hits and `None` (`ENOENT`) misses.
    pub async fn lookup_dentry(&self, req: LookupReq) -> zulufs_common::Result<LookupDentryResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let parent_attr = self
            .fsm
            .load_inode(self.kv.as_ref(), self.cfs, req.parent)
            .await?
            .ok_or_else(|| ZulufsError::EntryNotFound(format!("{:?}", req.parent)))?;
        if parent_attr.file_type != FileType::Directory {
            return Err(ZulufsError::NotADirectory(format!("{:?}", req.parent)));
        }
        let parent_dir_partition_epoch = self
            .fsm
            .load_dir_meta(self.kv.as_ref(), self.cfs, req.parent)
            .await?
            .map_or(1, |dm| dm.max_partition_epoch());
        let h16 = dir_name_hash16(req.name.as_bytes());
        let Some(entry) = self
            .kv
            .get_dentry(self.cfs.dir_cf, req.parent, h16, req.name.as_bytes())
            .await?
        else {
            return Ok(LookupDentryResp {
                attr: None,
                parent_dir_partition_epoch,
            });
        };
        let attr = self
            .fsm
            .load_inode(self.kv.as_ref(), self.cfs, entry.inode_id)
            .await?;
        Ok(LookupDentryResp {
            attr,
            parent_dir_partition_epoch,
        })
    }

    pub async fn getattr(&self, req: GetattrReq) -> zulufs_common::Result<GetattrResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let attr = self
            .fsm
            .load_inode(self.kv.as_ref(), self.cfs, req.inode_id)
            .await?
            .ok_or_else(|| ZulufsError::EntryNotFound(format!("{:?}", req.inode_id)))?;
        let fence = self
            .fsm
            .load_truncate_fence(self.kv.as_ref(), self.cfs, req.inode_id)
            .await?;
        let open_st = self
            .fsm
            .load_open_state(self.kv.as_ref(), self.cfs, req.inode_id)
            .await?;
        let dir_partition_epoch = if attr.file_type == FileType::Directory {
            self.fsm
                .load_dir_meta(self.kv.as_ref(), self.cfs, req.inode_id)
                .await?
                .map_or(1, |dm| dm.max_partition_epoch())
        } else {
            0
        };
        Ok(GetattrResp {
            alloc_map: attr.alloc_map.clone(),
            attr,
            truncate_fence: fence,
            writer_count: open_st.total_writer_handles().min(u32::MAX as usize) as u32,
            dir_partition_epoch,
        })
    }

    pub async fn setattr(&self, req: SetattrReq) -> zulufs_common::Result<InodeAttr> {
        let (mut revoked_flushed, mut revoked_holder) = if req.size.is_some() {
            self.revoke_active_buffer_holder(req.inode_id).await?
        } else {
            (None, None)
        };
        for _attempt in 0..6 {
            match self
                .propose_internal(NamespaceCmd::Setattr {
                    req: req.clone(),
                    revoked_flushed,
                    revoked_holder,
                })
                .await
            {
                Ok(raw) => {
                    return serde_json::from_slice(&raw)
                        .map_err(|e| ZulufsError::Codec(e.to_string()));
                }
                Err(ZulufsError::LockConflict(msg)) => {
                    if let Some(rest) = msg.strip_prefix("BUFFER_REVOKE_REQUIRED:")
                        && let Ok(holder_session) = rest.parse::<u64>()
                    {
                        let _ = self
                            .propose_internal(NamespaceCmd::BeginBufferRevoke {
                                inode_id: req.inode_id,
                                holder_session,
                            })
                            .await?;
                        revoked_flushed = self
                            .flush_or_expire_holder(req.inode_id, holder_session, true)
                            .await?;
                        revoked_holder = Some(holder_session);
                        continue;
                    }
                    return Err(ZulufsError::LockConflict(msg));
                }
                Err(e) => return Err(e),
            }
        }
        Err(ZulufsError::LockConflict(
            "exceeded Setattr buffer revocation retries".into(),
        ))
    }

    pub async fn unlink(&self, req: UnlinkReq) -> zulufs_common::Result<()> {
        let _ = self.propose_internal(NamespaceCmd::Unlink(req)).await?;
        Ok(())
    }

    pub async fn rmdir(&self, req: RmdirReq) -> zulufs_common::Result<()> {
        let _ = self.propose_internal(NamespaceCmd::Rmdir(req)).await?;
        Ok(())
    }

    pub async fn truncate(&self, req: TruncateReq) -> zulufs_common::Result<InodeAttr> {
        let (mut revoked_flushed, mut revoked_holder) =
            self.revoke_active_buffer_holder(req.inode_id).await?;
        for _attempt in 0..6 {
            match self
                .propose_internal(NamespaceCmd::Truncate {
                    req: req.clone(),
                    revoked_flushed,
                    revoked_holder,
                })
                .await
            {
                Ok(raw) => {
                    return serde_json::from_slice(&raw)
                        .map_err(|e| ZulufsError::Codec(e.to_string()));
                }
                Err(ZulufsError::LockConflict(msg)) => {
                    if let Some(rest) = msg.strip_prefix("BUFFER_REVOKE_REQUIRED:")
                        && let Ok(holder_session) = rest.parse::<u64>()
                    {
                        let _ = self
                            .propose_internal(NamespaceCmd::BeginBufferRevoke {
                                inode_id: req.inode_id,
                                holder_session,
                            })
                            .await?;
                        revoked_flushed = self
                            .flush_or_expire_holder(req.inode_id, holder_session, true)
                            .await?;
                        revoked_holder = Some(holder_session);
                        continue;
                    }
                    return Err(ZulufsError::LockConflict(msg));
                }
                Err(e) => return Err(e),
            }
        }
        Err(ZulufsError::LockConflict(
            "exceeded Truncate buffer revocation retries".into(),
        ))
    }

    /// Synchronous `< 1 ms` `pending_zero_offset` drain barrier executed OUTSIDE `apply()` (`ADR-0009`).
    pub async fn drain_pending_zero(&self, req: DrainPendingZeroReq) -> zulufs_common::Result<()> {
        let _ = self.ensure_linearizable_leader().await?;
        let Some(attr) = self
            .fsm
            .load_inode(self.kv.as_ref(), self.cfs, req.inode_id)
            .await?
        else {
            return Ok(());
        };
        let fence = self
            .fsm
            .load_truncate_fence(self.kv.as_ref(), self.cfs, req.inode_id)
            .await?;
        let Some(pz) = fence.pending_zero_offset else {
            return Ok(());
        };

        let chunk_idx = (pz / CHUNK_SIZE_BYTES as u64) as u32;
        let new_len = (pz % CHUNK_SIZE_BYTES as u64) as u32;
        let chunk_id = ChunkId::new(req.inode_id, chunk_idx);

        // Resolve current chain (fetching from PlacementGroup Leader if local follower lags);
        // NEVER silently clear `pending_zero_offset` if ChainTable or AllocView is missing!
        let target_chain = resolve_current_chain(
            self.kv.as_ref(),
            self.cfs.state_cf,
            &self.placement,
            &self.transport,
            attr.stripe_seed,
            chunk_id,
            attr.has_stripe_overrides,
        )
        .await?;
        let chain_table =
            fetch_chain_table(&self.placement, &self.transport, Some(target_chain), false).await?;
        let first_res = send_storage_truncate(
            &self.transport,
            &chain_table,
            target_chain,
            chunk_id,
            new_len,
            attr.truncate_seq,
        )
        .await;
        if let Err(first_err) = first_res {
            let fresh_ct =
                fetch_chain_table(&self.placement, &self.transport, Some(target_chain), true)
                    .await
                    .unwrap_or(chain_table);
            let retry_res = send_storage_truncate(
                &self.transport,
                &fresh_ct,
                target_chain,
                chunk_id,
                new_len,
                attr.truncate_seq,
            )
            .await;
            if let Err(err) = retry_res {
                let final_err = match err {
                    ZulufsError::TransportClosed(msg) => ZulufsError::Io(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        format!(
                            "drain_pending_zero downstream storage error (initial: {first_err}): {msg}"
                        ),
                    )),
                    other => other,
                };
                return Err(final_err);
            }
        }
        let _ = self
            .propose_internal(NamespaceCmd::ClearPendingZero {
                inode_id: req.inode_id,
                expected_truncate_seq: attr.truncate_seq,
            })
            .await?;
        Ok(())
    }

    pub async fn readdir(&self, req: ReaddirReq) -> zulufs_common::Result<ReaddirResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let dm: DirMeta = self
            .fsm
            .load_dir_meta(self.kv.as_ref(), self.cfs, req.parent)
            .await?
            .ok_or_else(|| ZulufsError::NotADirectory(format!("{:?}", req.parent)))?;
        let part = dm
            .partitions
            .first()
            .ok_or_else(|| ZulufsError::InvalidArgument("directory has no partition".into()))?;
        if let Some(expected_ep) = req.partition_epoch
            && expected_ep != part.partition_epoch
        {
            return Err(ZulufsError::StaleDirPartitionEpoch {
                expected: part.partition_epoch,
                actual: expected_ep,
            });
        }
        let page = self
            .kv
            .list_dir(
                self.cfs.dir_cf,
                req.parent,
                part.start_hash..=part.end_hash,
                req.cursor.unwrap_or(0),
                req.limit.max(1),
            )
            .await?;
        Ok(ReaddirResp {
            partition_epoch: part.partition_epoch,
            entries: page.entries,
            next_cursor: page.next_cursor,
            local_dentry_count: dm.local_dentry_count,
        })
    }

    pub async fn rename(&self, req: RenameReq) -> zulufs_common::Result<()> {
        let _ = self.propose_internal(NamespaceCmd::Rename(req)).await?;
        Ok(())
    }

    pub async fn symlink(&self, req: SymlinkReq) -> zulufs_common::Result<InodeAttrResp> {
        let raw = self.propose_internal(NamespaceCmd::Symlink(req)).await?;
        serde_json::from_slice(&raw).map_err(|e| ZulufsError::Codec(e.to_string()))
    }

    pub async fn readlink(&self, req: ReadlinkReq) -> zulufs_common::Result<ReadlinkResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let attr = self
            .fsm
            .load_inode(self.kv.as_ref(), self.cfs, req.inode_id)
            .await?
            .ok_or_else(|| ZulufsError::EntryNotFound(format!("{:?}", req.inode_id)))?;
        if attr.file_type != FileType::Symlink {
            return Err(ZulufsError::InvalidArgument(
                "inode is not a symlink".into(),
            ));
        }
        let target = attr
            .symlink_target
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .unwrap_or_default();
        Ok(ReadlinkResp {
            target_path: target,
        })
    }

    pub async fn link(&self, req: LinkReq) -> zulufs_common::Result<InodeAttr> {
        let raw = self.propose_internal(NamespaceCmd::Link(req)).await?;
        serde_json::from_slice(&raw).map_err(|e| ZulufsError::Codec(e.to_string()))
    }

    pub async fn reserve_chunks(
        &self,
        req: ReserveChunksReq,
    ) -> zulufs_common::Result<ReserveChunksResp> {
        let raw = self
            .propose_internal(NamespaceCmd::ReserveChunks(req))
            .await?;
        serde_json::from_slice(&raw).map_err(|e| ZulufsError::Codec(e.to_string()))
    }

    pub async fn record_chunk_stripe_override(
        &self,
        req: RecordChunkStripeOverrideReq,
    ) -> zulufs_common::Result<()> {
        let _ = self
            .propose_internal(NamespaceCmd::RecordChunkStripeOverride(req))
            .await?;
        Ok(())
    }

    pub async fn get_chunk_routing(
        &self,
        req: GetChunkRoutingReq,
    ) -> zulufs_common::Result<GetChunkRoutingResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let key = encode_chunk_stripe_key(CHUNK_STRIPE_KEY_TAG, req.chunk_id);
        let override_chain = match self.kv.get(self.cfs.state_cf, &key).await? {
            Some(raw) => {
                let rec: ChunkStripeRecord =
                    serde_json::from_slice(&raw).map_err(|e| ZulufsError::Codec(e.to_string()))?;
                Some(rec.current_chain)
            }
            None => None,
        };
        let truncate_fence = self
            .fsm
            .load_truncate_fence(self.kv.as_ref(), self.cfs, req.chunk_id.inode_id)
            .await?;
        Ok(GetChunkRoutingResp {
            override_chain,
            truncate_fence,
        })
    }

    pub async fn commit_write_barrier(
        &self,
        req: CommitWriteBarrierReq,
    ) -> zulufs_common::Result<InodeAttr> {
        let sess_id = req.session_id;
        let raw = self
            .propose_internal(NamespaceCmd::CommitWriteBarrier(req))
            .await?;
        {
            let _op_guard = self.lease_op_lock.lock().await;
            let now_ms = self.ensure_term_seeded().await?;
            self.refresh_existing_session_lease(sess_id, now_ms);
        }
        serde_json::from_slice(&raw).map_err(|e| ZulufsError::Codec(e.to_string()))
    }

    pub async fn seal_and_atomic_rename(
        &self,
        req: SealAndAtomicRenameReq,
    ) -> zulufs_common::Result<InodeAttr> {
        let sess_id = req.session_id;
        let raw = self
            .propose_internal(NamespaceCmd::SealAndAtomicRename(req))
            .await?;
        {
            let _op_guard = self.lease_op_lock.lock().await;
            let now_ms = self.ensure_term_seeded().await?;
            self.refresh_existing_session_lease(sess_id, now_ms);
        }
        serde_json::from_slice(&raw).map_err(|e| ZulufsError::Codec(e.to_string()))
    }

    /// Quorum-verified `SessionHeartbeat`: serializes with `sweep_expired_sessions_once` under
    /// `lease_op_lock` and stays on the read-only `ensure_linearizable()` fast path when
    /// `reported_sizes` is empty and the persisted `callback_endpoint` already matches!
    pub async fn session_heartbeat(
        &self,
        req: SessionHeartbeatReq,
    ) -> zulufs_common::Result<SessionHeartbeatResp> {
        let _op_guard = self.lease_op_lock.lock().await;
        let t_recv = self.ensure_linearizable_leader().await?;
        // Reject zombie sessions whose lease was already expired & evicted (`ADR-0006` `R4 P0-1`,
        // `R6 P1-1`): check both Raft-replicated eviction tombstone `Z/{sid}` and active lease map.
        if self
            .kv
            .get(self.cfs.state_cf, &encode_u64_key(b"Z/", req.session_id))
            .await?
            .is_some()
            || (req.callback_endpoint.is_none()
                && !self.leases.lock().expiries_ms.contains_key(&req.session_id))
        {
            return Err(ZulufsError::ClientLeaseExpired {
                session_id: req.session_id,
            });
        }
        let cb_changed = if let Some(ref ep) = req.callback_endpoint {
            let sess = self
                .fsm
                .load_session(self.kv.as_ref(), self.cfs, req.session_id)
                .await?;
            sess.callback_endpoint.as_deref() != Some(ep.as_str())
        } else {
            false
        };
        if !req.reported_sizes.is_empty() || cb_changed {
            let _ = self
                .propose_internal(NamespaceCmd::ReportSessionState {
                    session_id: req.session_id,
                    callback_endpoint: req.callback_endpoint,
                    reported_sizes: req.reported_sizes,
                })
                .await?;
        }
        self.touch_session_lease(req.session_id, t_recv);
        Ok(SessionHeartbeatResp {
            heartbeat_seq: req.heartbeat_seq,
        })
    }

    pub async fn flock(&self, req: FlockReq) -> zulufs_common::Result<()> {
        let sess_id = req.session_id;
        let is_unlock = matches!(req.mode, FlockMode::Unlock);
        let _ = self.propose_internal(NamespaceCmd::Flock(req)).await?;
        {
            let _op_guard = self.lease_op_lock.lock().await;
            let now_ms = self.ensure_term_seeded().await?;
            if is_unlock {
                self.refresh_existing_session_lease(sess_id, now_ms);
            } else {
                // Any non-evicted session that acquires a persisted `InodeLock` MUST be tracked
                // in `leases.expiries_ms` so `sweep_expired_sessions_once` bounds its lifetime!
                self.touch_session_lease(sess_id, now_ms);
            }
        }
        Ok(())
    }

    pub fn check_unsupported_op(&self, req: CheckUnsupportedOpReq) -> zulufs_common::Result<()> {
        match req.kind {
            UnsupportedOpKind::ByteRangeWriteLock => Err(ZulufsError::UnsupportedOperation(
                "POSIX byte-range fcntl write locks are unsupported by zulufs; use whole-file flock (ADR-0006)".into(),
            )),
            UnsupportedOpKind::SharedWritableMmap => Err(ZulufsError::UnsupportedOperation(
                "cross-node shared writable mmap (MAP_SHARED | PROT_WRITE) is unsupported by zulufs (ADR-0006)".into(),
            )),
            UnsupportedOpKind::MultiNodeAppend => Err(ZulufsError::UnsupportedOperation(
                "multi-node concurrent O_APPEND is unsupported by zulufs (ADR-0006)".into(),
            )),
        }
    }

    /// Sweeps any `ClientSessionLease` whose Leader-anchored `3.5 s` coordinator grace window elapsed.
    pub async fn sweep_expired_sessions_once(&self) -> zulufs_common::Result<usize> {
        let _op_guard = self.lease_op_lock.lock().await;
        let Ok(now_ms) = self.ensure_linearizable_leader().await else {
            return Ok(0);
        };
        let expired: Vec<u64> = {
            let leases = self.leases.lock();
            leases
                .expiries_ms
                .iter()
                .filter_map(|(&sid, &exp)| (now_ms >= exp).then_some(sid))
                .collect()
        };
        let mut swept = 0usize;
        for sid in expired {
            if self
                .propose_internal(NamespaceCmd::ExpireClientSession { session_id: sid })
                .await
                .is_ok()
            {
                let mut leases = self.leases.lock();
                if leases
                    .expiries_ms
                    .get(&sid)
                    .is_some_and(|&exp| exp <= now_ms)
                {
                    leases.expiries_ms.remove(&sid);
                }
                swept += 1;
            }
        }
        Ok(swept)
    }

    /// Manually triggers one `Graveyard` & `DeferredReclaimTask` pass (also run periodically in background).
    pub async fn run_graveyard_pass(&self) -> zulufs_common::Result<usize> {
        graveyard_gc::run_reclaim_pass(self, &self.placement, &self.transport).await
    }
}
