//! `NamespaceGroup` (`gid = HomeShardId + 1`) Raft service with:
//! - Linearizable reads & quorum-verified `SessionHeartbeat` ACKs (`P1-2`)
//! - Leader-election `3.5 s` in-RAM grace seeding (`P0-4`)
//! - Non-blocking Leader callbacks (`FlushWriteBuffer`, `RevokeWriteBuffer`, `DrainPendingZero`)
//!   executed strictly OUTSIDE `RaftStateMachine::apply()` (`P0-1`).

pub mod dir_partition;
pub mod fsm;
pub mod fsm_leases;
pub mod graveyard_gc;
pub mod m5_enterprise;
pub mod types;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use openraft::{BasicNode, Raft};
use parking_lot::Mutex;
use zulufs_common::{
    CHUNK_SIZE_BYTES, ChainEpoch, CheckUnsupportedOpReq, CheckedRenameReq, CheckedRmdirReq,
    CheckedSealAndAtomicRenameReq, CheckedUnlinkReq, ChunkId, ChunkStripeRecord, ChunkVersion,
    CloseFileReq, CommitWriteBarrierReq, CreateReq, DirMeta, DrainPendingZeroReq, ExpectedDentry,
    FileType, FlockMode, FlockReq, FlushWriteBufferReq, FlushWriteBufferResp, GetChunkRoutingReq,
    GetChunkRoutingResp, GetattrReq, GetattrResp, InodeAttr, InodeAttrResp, InodeId, LinkReq,
    LookupDentryResp, LookupReq, MkdirReq, OpenFileReq, OpenFileResp, ReaddirReq, ReaddirResp,
    ReadlinkReq, ReadlinkResp, RecordChunkStripeOverrideReq, RenameReq, ReserveChunksReq,
    ReserveChunksResp, RevokeWriteBufferReq, RevokeWriteBufferResp, RmdirReq, RpcOpCode,
    SealAndAtomicRenameReq, SessionHeartbeatReq, SessionHeartbeatResp, SetattrReq, SymlinkReq,
    TruncateReq, UnlinkReq, UnsupportedOpKind, VerifyWriterHandleReq, VerifyWriterHandleResp,
    WireFrameHeader, WriteBufferMode, ZulufsError, dir_name_hash16,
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
    /// Monotonic shard-local saga sequence counter for globally unique cross-shard `op_id`/`intent_id` (`R1 P0-5`).
    next_saga_seq: std::sync::atomic::AtomicU64,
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
        // Seed `next_saga_seq` with a 31-bit restart/leader-unique salt shifted above 16-bit local
        // sequence counter so leader failover or restart never collides with persisted remote
        // `b"V/"`/`b"N/I/"`/`b"N/R/"` dedup keys (`R2 P0-2`).
        static SAGA_BOOT_GEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let boot_gen = SAGA_BOOT_GEN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let now_nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0u128, |d| d.as_nanos());
        let mut seed_buf = Vec::with_capacity(34);
        seed_buf.extend_from_slice(&fsm.config().home_shard.0.to_le_bytes());
        seed_buf.extend_from_slice(&std::process::id().to_le_bytes());
        seed_buf.extend_from_slice(&boot_gen.to_le_bytes());
        seed_buf.extend_from_slice(&now_nanos.to_le_bytes());
        let boot_salt =
            (zulufs_common::ephemeral_block_xxh3_64(&seed_buf) & 0x7FFF_FFFF).max(1) << 16;
        Arc::new(Self {
            raft,
            kv,
            cfs,
            fsm,
            transport,
            placement,
            leases: Mutex::new(LeaderSessionLeases::new()),
            lease_op_lock: tokio::sync::Mutex::new(()),
            next_saga_seq: std::sync::atomic::AtomicU64::new(boot_salt),
        })
    }

    fn alloc_saga_id(&self) -> u64 {
        let seq = self
            .next_saga_seq
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // Reserve top bit of low-48 for coordinator-minted sagas so they never collide with
        // FSM `counters.next_outbox_op_id` (`R1 P0-5`).
        m5_enterprise::make_scoped_op_id(
            self.fsm.config().home_shard,
            (1u64 << 47) | (seq & 0x0000_7FFF_FFFF_FFFF),
        )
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
        let leader_id = m.current_leader.filter(|&lid| lid != m.id);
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
                    if let Ok(rec) = zulufs_common::decode_compact::<ClientSessionRecord>(&v) {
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
        let payload = zulufs_common::encode_compact(&cmd)?;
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
        zulufs_common::decode_compact(&raw)
    }

    pub async fn create(&self, req: CreateReq) -> zulufs_common::Result<OpenFileResp> {
        let sess_id = req.session_id;
        let raw = self.propose_internal(NamespaceCmd::Create(req)).await?;
        {
            let _op_guard = self.lease_op_lock.lock().await;
            let now_ms = self.ensure_term_seeded().await?;
            self.touch_session_lease(sess_id, now_ms);
        }
        zulufs_common::decode_compact(&raw)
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
            return zulufs_common::decode_compact(&raw);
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
                    return zulufs_common::decode_compact(&raw);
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
                    zulufs_common::encode_compact(&RevokeWriteBufferReq { inode_id })?,
                )
            } else {
                (
                    RpcOpCode::ClientFlushWriteBuffer,
                    zulufs_common::encode_compact(&FlushWriteBufferReq { inode_id })?,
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
                    if let Ok(r) =
                        zulufs_common::decode_compact::<RevokeWriteBufferResp>(&resp_bytes)
                    {
                        return Ok(Some((r.flushed_size, r.observed_truncate_seq)));
                    }
                } else if let Ok(r) =
                    zulufs_common::decode_compact::<FlushWriteBufferResp>(&resp_bytes)
                {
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
                        zulufs_common::encode_compact(&RevokeWriteBufferReq { inode_id })?,
                    )
                } else {
                    (
                        RpcOpCode::ClientFlushWriteBuffer,
                        zulufs_common::encode_compact(&FlushWriteBufferReq { inode_id })?,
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
                        if let Ok(r) =
                            zulufs_common::decode_compact::<RevokeWriteBufferResp>(&resp_bytes)
                        {
                            return Ok(Some((r.flushed_size, r.observed_truncate_seq)));
                        }
                    } else if let Ok(r) =
                        zulufs_common::decode_compact::<FlushWriteBufferResp>(&resp_bytes)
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
        let self_shard = self.fsm.config().home_shard;
        let h16 = dir_name_hash16(req.name.as_bytes());
        let dm = if req.parent.home_shard() == self_shard {
            let parent_attr = self
                .fsm
                .load_inode(self.kv.as_ref(), self.cfs, req.parent)
                .await?
                .ok_or_else(|| ZulufsError::EntryNotFound(format!("{:?}", req.parent)))?;
            if parent_attr.file_type != FileType::Directory {
                return Err(ZulufsError::NotADirectory(format!("{:?}", req.parent)));
            }
            self.fsm
                .load_dir_meta(self.kv.as_ref(), self.cfs, req.parent)
                .await?
        } else {
            let Some(dm) = self
                .fsm
                .load_dir_meta(self.kv.as_ref(), self.cfs, req.parent)
                .await?
            else {
                return Err(ZulufsError::StaleDirPartitionEpoch {
                    expected: 2,
                    actual: 1,
                });
            };
            Some(dm)
        };
        let parent_dir_partition_epoch = dm.as_ref().map_or(1, |d| d.max_partition_epoch());
        if let Some(ref d) = dm
            && !d
                .partitions
                .iter()
                .any(|p| p.owner_shard == self_shard && p.contains(h16))
        {
            return Err(ZulufsError::StaleDirPartitionEpoch {
                expected: parent_dir_partition_epoch,
                actual: 0,
            });
        }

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
        let attr = if entry.inode_id.home_shard() == self_shard {
            self.fsm
                .load_inode(self.kv.as_ref(), self.cfs, entry.inode_id)
                .await?
        } else {
            let ga: GetattrResp = self
                .call_remote_shard(
                    entry.inode_id.home_shard(),
                    RpcOpCode::NsGetattr,
                    false,
                    &GetattrReq {
                        inode_id: entry.inode_id,
                    },
                )
                .await?;
            Some(ga.attr)
        };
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
                    let attr: InodeAttr = zulufs_common::decode_compact(&raw)?;
                    if (req.mode.is_some() || req.uid.is_some())
                        && attr.file_type == FileType::Directory
                        && let Some(d) = self
                            .fsm
                            .load_dir_owner_mode(self.kv.as_ref(), self.cfs, attr.inode_id)
                            .await?
                    {
                        let _ = self
                            .sync_dir_owner_mode_to_remote_partitions(
                                attr.inode_id,
                                d.uid,
                                d.mode,
                                d.version,
                            )
                            .await;
                    }
                    return Ok(attr);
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

    async fn fetch_inode_attr_any_shard(
        &self,
        inode_id: InodeId,
    ) -> zulufs_common::Result<InodeAttr> {
        if inode_id.home_shard() == self.fsm.config().home_shard {
            self.fsm
                .load_inode(self.kv.as_ref(), self.cfs, inode_id)
                .await?
                .ok_or_else(|| ZulufsError::EntryNotFound(format!("inode {inode_id:?} not found")))
        } else {
            let resp: GetattrResp = self
                .call_remote_shard(
                    inode_id.home_shard(),
                    RpcOpCode::NsGetattr,
                    false,
                    &GetattrReq { inode_id },
                )
                .await?;
            Ok(resp.attr)
        }
    }

    pub async fn get_dir_owner_mode(
        &self,
        req: zulufs_common::GetDirOwnerModeReq,
    ) -> zulufs_common::Result<zulufs_common::GetDirOwnerModeResp> {
        let _ = self.ensure_linearizable_leader().await?;
        if let Some(dom) = self
            .fsm
            .load_dir_owner_mode(self.kv.as_ref(), self.cfs, req.dir_ino)
            .await?
        {
            return Ok(zulufs_common::GetDirOwnerModeResp {
                uid: dom.uid,
                mode: dom.mode,
                version: dom.version,
            });
        }
        // Legacy fallback for directories created before `BootstrapRoot`/`Mkdir` staged `A/`:
        // re-check `A/` after `I/` so a concurrent `Setattr` can never pair old `(uid, mode)`
        // with a newly incremented version.
        let attr = self
            .fsm
            .load_inode(self.kv.as_ref(), self.cfs, req.dir_ino)
            .await?
            .ok_or_else(|| {
                ZulufsError::EntryNotFound(format!("dir inode {:?} not found", req.dir_ino))
            })?;
        if let Some(dom) = self
            .fsm
            .load_dir_owner_mode(self.kv.as_ref(), self.cfs, req.dir_ino)
            .await?
        {
            return Ok(zulufs_common::GetDirOwnerModeResp {
                uid: dom.uid,
                mode: dom.mode,
                version: dom.version,
            });
        }
        Ok(zulufs_common::GetDirOwnerModeResp {
            uid: attr.uid,
            mode: attr.mode,
            version: 0,
        })
    }

    async fn fetch_dir_owner_mode_any_shard(
        &self,
        dir_ino: InodeId,
    ) -> zulufs_common::Result<zulufs_common::GetDirOwnerModeResp> {
        let req = zulufs_common::GetDirOwnerModeReq { dir_ino };
        if dir_ino.home_shard() == self.fsm.config().home_shard {
            self.get_dir_owner_mode(req).await
        } else {
            self.call_remote_shard(
                dir_ino.home_shard(),
                RpcOpCode::NsGetDirOwnerMode,
                false,
                &req,
            )
            .await
        }
    }

    pub async fn sync_dir_owner_mode(
        &self,
        req: zulufs_common::SyncDirOwnerModeReq,
    ) -> zulufs_common::Result<()> {
        let _ = self
            .propose_internal(NamespaceCmd::SyncDirOwnerMode(req))
            .await?;
        Ok(())
    }

    async fn ensure_remote_dir_owner_mode_synced(
        &self,
        parent_ino: InodeId,
    ) -> zulufs_common::Result<()> {
        if parent_ino.home_shard() == self.fsm.config().home_shard {
            return Ok(());
        }
        let dom = self.fetch_dir_owner_mode_any_shard(parent_ino).await?;
        if self
            .fsm
            .load_dir_owner_mode(self.kv.as_ref(), self.cfs, parent_ino)
            .await?
            .is_some_and(|cur| cur.version >= dom.version)
        {
            return Ok(());
        }
        self.sync_dir_owner_mode(zulufs_common::SyncDirOwnerModeReq {
            dir_ino: parent_ino,
            uid: dom.uid,
            mode: dom.mode,
            version: dom.version,
        })
        .await
    }

    async fn resolve_remote_target_uid(
        &self,
        target_ino: InodeId,
    ) -> zulufs_common::Result<Option<(InodeId, u32)>> {
        if target_ino.home_shard() == self.fsm.config().home_shard {
            return Ok(None);
        }
        let attr = self.fetch_inode_attr_any_shard(target_ino).await?;
        Ok(Some((target_ino, attr.uid)))
    }

    async fn sync_dir_owner_mode_to_remote_partitions(
        &self,
        dir_ino: InodeId,
        uid: u32,
        mode: u32,
        version: u64,
    ) -> zulufs_common::Result<()> {
        let self_shard = self.fsm.config().home_shard;
        let Some(dm) = self
            .fsm
            .load_dir_meta(self.kv.as_ref(), self.cfs, dir_ino)
            .await?
        else {
            return Ok(());
        };
        let mut remote_shards: Vec<zulufs_common::HomeShardId> = dm
            .partitions
            .iter()
            .map(|p| p.owner_shard)
            .filter(|&sh| sh != self_shard)
            .collect();
        remote_shards.sort_by_key(|s| s.0);
        remote_shards.dedup();
        let req = zulufs_common::SyncDirOwnerModeReq {
            dir_ino,
            uid,
            mode,
            version,
        };
        for sh in remote_shards {
            let _: () = self
                .call_remote_shard(sh, RpcOpCode::NsSyncDirOwnerMode, true, &req)
                .await?;
        }
        Ok(())
    }

    async fn unfreeze_split_shards(
        &self,
        dir_ino: InodeId,
        frozen_shards: &[zulufs_common::HomeShardId],
    ) {
        let self_shard = self.fsm.config().home_shard;
        for &fsh in frozen_shards {
            let un = zulufs_common::UnfreezePartitionReq { dir_ino };
            if fsh == self_shard {
                let _ = self.unfreeze_partition(un).await;
            } else {
                let _: zulufs_common::Result<()> = self
                    .call_remote_shard(fsh, RpcOpCode::NsUnfreezePartition, true, &un)
                    .await;
            }
        }
    }

    pub async fn unlink(&self, req: UnlinkReq) -> zulufs_common::Result<()> {
        let _ = self.propose_internal(NamespaceCmd::Unlink(req)).await?;
        Ok(())
    }

    pub async fn unlink_checked(&self, req: CheckedUnlinkReq) -> zulufs_common::Result<()> {
        let _ = self.ensure_linearizable_leader().await?;
        let self_shard = self.fsm.config().home_shard;
        self.ensure_remote_dir_owner_mode_synced(req.req.parent)
            .await?;
        let h16 = dir_name_hash16(req.req.name.as_bytes());
        let mut remote_target_uid = None;
        if let Some(entry) = self
            .kv
            .get_dentry(
                self.cfs.dir_cf,
                req.req.parent,
                h16,
                req.req.name.as_bytes(),
            )
            .await?
        {
            if req.req.parent.home_shard() != self_shard
                || entry.inode_id.home_shard() != self_shard
            {
                let parent_attr = self.fetch_inode_attr_any_shard(req.req.parent).await?;
                let target_attr = self.fetch_inode_attr_any_shard(entry.inode_id).await?;
                fsm::check_fsm_sticky_delete(req.caller_uid, &parent_attr, &target_attr)?;
            }
            remote_target_uid = self.resolve_remote_target_uid(entry.inode_id).await?;
        }
        let _ = self
            .propose_internal(NamespaceCmd::UnlinkChecked {
                req,
                remote_target_uid,
            })
            .await?;
        Ok(())
    }

    pub async fn rmdir(&self, req: RmdirReq) -> zulufs_common::Result<()> {
        self.rmdir_inner(req, None).await
    }

    pub async fn rmdir_checked(&self, req: CheckedRmdirReq) -> zulufs_common::Result<()> {
        self.rmdir_inner(req.req, Some((req.caller_uid, req.expected_inode)))
            .await
    }

    async fn rmdir_inner(
        &self,
        req: RmdirReq,
        checked: Option<(u32, InodeId)>,
    ) -> zulufs_common::Result<()> {
        let _ = self.ensure_linearizable_leader().await?;
        let self_shard = self.fsm.config().home_shard;
        let h16 = dir_name_hash16(req.name.as_bytes());
        let entry = self
            .kv
            .get_dentry(self.cfs.dir_cf, req.parent, h16, req.name.as_bytes())
            .await?
            .ok_or_else(|| ZulufsError::EntryNotFound(req.name.clone()))?;
        if let Some((caller_uid, expected_inode)) = checked
            && entry.inode_id != expected_inode
        {
            let parent_attr = self.fetch_inode_attr_any_shard(req.parent).await?;
            let entry_attr = self.fetch_inode_attr_any_shard(entry.inode_id).await?;
            fsm::check_fsm_sticky_delete(caller_uid, &parent_attr, &entry_attr)?;
            return Err(ZulufsError::LockConflict(format!(
                "{} rmdir '{}' inode changed ({:?} != {:?})",
                fsm::DENTRY_GUARD_MISMATCH_PREFIX,
                req.name,
                entry.inode_id,
                expected_inode
            )));
        }
        if entry.file_type != FileType::Directory {
            return Err(ZulufsError::NotADirectory(req.name));
        }

        let target_dm: DirMeta = if entry.inode_id.home_shard() == self_shard {
            self.fsm
                .load_dir_meta(self.kv.as_ref(), self.cfs, entry.inode_id)
                .await?
                .ok_or_else(|| ZulufsError::EntryNotFound(req.name.clone()))?
        } else {
            let resp: zulufs_common::GetDirMetaResp = self
                .call_remote_shard(
                    entry.inode_id.home_shard(),
                    RpcOpCode::NsGetDirMeta,
                    false,
                    &zulufs_common::GetDirMetaReq {
                        dir_ino: entry.inode_id,
                    },
                )
                .await?;
            resp.dir_meta
        };

        if entry.inode_id.home_shard() == self_shard
            && target_dm.partitions.len() <= 1
            && target_dm
                .partitions
                .iter()
                .all(|p| p.owner_shard == self_shard)
        {
            let cmd = match checked {
                Some((caller_uid, expected_inode)) => {
                    self.ensure_remote_dir_owner_mode_synced(req.parent).await?;
                    if req.parent.home_shard() != self_shard {
                        let parent_attr = self.fetch_inode_attr_any_shard(req.parent).await?;
                        let target_attr = self.fetch_inode_attr_any_shard(entry.inode_id).await?;
                        fsm::check_fsm_sticky_delete(caller_uid, &parent_attr, &target_attr)?;
                    }
                    let remote_target_uid = self.resolve_remote_target_uid(entry.inode_id).await?;
                    NamespaceCmd::RmdirChecked {
                        req: CheckedRmdirReq {
                            req,
                            caller_uid,
                            expected_inode,
                        },
                        remote_target_uid,
                    }
                }
                None => NamespaceCmd::Rmdir(req),
            };
            let _ = self.propose_internal(cmd).await?;
            return Ok(());
        }

        let expected_partition_epoch = target_dm.max_partition_epoch();
        let mut shards: Vec<zulufs_common::HomeShardId> =
            target_dm.partitions.iter().map(|p| p.owner_shard).collect();
        shards.sort_by_key(|s| s.0);
        shards.dedup();
        let lease_ms = 3_000u64;
        let start_ms = now_wall_ms();
        let mut frozen_shards: Vec<zulufs_common::HomeShardId> = Vec::new();
        let mut min_until_ms = u64::MAX;

        for &sh in &shards {
            let freeze_req = zulufs_common::FreezeEmptyPartitionReq {
                dir_ino: entry.inode_id,
                lease_ms,
            };
            let res: zulufs_common::Result<zulufs_common::FreezeEmptyPartitionResp> =
                if sh == self_shard {
                    self.freeze_empty_partition(freeze_req).await
                } else {
                    self.call_remote_shard(sh, RpcOpCode::NsFreezeEmptyPartition, true, &freeze_req)
                        .await
                };
            match res {
                Ok(resp) => {
                    frozen_shards.push(sh);
                    min_until_ms = min_until_ms.min(resp.frozen_until_ms);
                }
                Err(err) => {
                    self.unfreeze_split_shards(entry.inode_id, &frozen_shards)
                        .await;
                    return Err(err);
                }
            }
        }

        // Re-verify `target_dm`'s partition epoch on its home shard AFTER freezing all known
        // partitions so a concurrent split cannot sneak new entries onto an unfrozen shard (`R2 P1-5`).
        let latest_target_dm = match self.fetch_dir_meta_any_shard(entry.inode_id).await {
            Ok(dm) => dm,
            Err(err) => {
                self.unfreeze_split_shards(entry.inode_id, &frozen_shards)
                    .await;
                return Err(err);
            }
        };
        let epoch_changed = latest_target_dm.max_partition_epoch() != expected_partition_epoch;
        let elapsed = now_wall_ms().saturating_sub(start_ms);
        if epoch_changed
            || elapsed.saturating_add(500) >= lease_ms
            || now_wall_ms().saturating_add(500) >= min_until_ms
        {
            self.unfreeze_split_shards(entry.inode_id, &frozen_shards)
                .await;
            if epoch_changed {
                return Err(ZulufsError::StaleDirPartitionEpoch {
                    expected: latest_target_dm.max_partition_epoch(),
                    actual: expected_partition_epoch,
                });
            }
            return Err(ZulufsError::Busy(
                "split-directory rmdir freeze lease margin < 500 ms".into(),
            ));
        }

        let cmd = match checked {
            Some((caller_uid, _)) => {
                if let Err(err) = self.ensure_remote_dir_owner_mode_synced(req.parent).await {
                    self.unfreeze_split_shards(entry.inode_id, &frozen_shards)
                        .await;
                    return Err(err);
                }
                let parent_attr = match self.fetch_inode_attr_any_shard(req.parent).await {
                    Ok(attr) => attr,
                    Err(err) => {
                        self.unfreeze_split_shards(entry.inode_id, &frozen_shards)
                            .await;
                        return Err(err);
                    }
                };
                let target_attr = match self.fetch_inode_attr_any_shard(entry.inode_id).await {
                    Ok(attr) => attr,
                    Err(err) => {
                        self.unfreeze_split_shards(entry.inode_id, &frozen_shards)
                            .await;
                        return Err(err);
                    }
                };
                if let Err(err) =
                    fsm::check_fsm_sticky_delete(caller_uid, &parent_attr, &target_attr)
                {
                    self.unfreeze_split_shards(entry.inode_id, &frozen_shards)
                        .await;
                    return Err(err);
                }
                let remote_target_uid = if entry.inode_id.home_shard() != self_shard {
                    Some((entry.inode_id, target_attr.uid))
                } else {
                    None
                };
                NamespaceCmd::RmdirSplitDirChecked {
                    parent: req.parent,
                    name: req.name,
                    target_dir_ino: entry.inode_id,
                    partition_shards: shards,
                    expected_partition_epoch,
                    caller_uid,
                    remote_target_uid,
                }
            }
            None => NamespaceCmd::RmdirSplitDir {
                parent: req.parent,
                name: req.name,
                target_dir_ino: entry.inode_id,
                partition_shards: shards,
                expected_partition_epoch,
            },
        };
        if let Err(err) = self.propose_internal(cmd).await {
            self.unfreeze_split_shards(entry.inode_id, &frozen_shards)
                .await;
            return Err(err);
        }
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
                    return zulufs_common::decode_compact(&raw);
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
        let self_shard = self.fsm.config().home_shard;
        let dm: DirMeta = self
            .fsm
            .load_dir_meta(self.kv.as_ref(), self.cfs, req.parent)
            .await?
            .ok_or_else(|| ZulufsError::NotADirectory(format!("{:?}", req.parent)))?;
        let owned: Vec<_> = dm
            .partitions
            .iter()
            .filter(|p| p.owner_shard == self_shard)
            .copied()
            .collect();
        if owned.is_empty() {
            return Err(ZulufsError::StaleDirPartitionEpoch {
                expected: dm.max_partition_epoch().saturating_add(1),
                actual: req.partition_epoch.unwrap_or(0),
            });
        }
        let part = if let Some((s, e)) = req.hash_range {
            owned
                .iter()
                .find(|p| p.start_hash == s && p.end_hash == e)
                .copied()
                .ok_or(ZulufsError::StaleDirPartitionEpoch {
                    expected: dm.max_partition_epoch(),
                    actual: req.partition_epoch.unwrap_or(0),
                })?
        } else {
            owned[0]
        };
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
        self.rename_inner(req, None).await
    }

    pub async fn rename_checked(&self, req: CheckedRenameReq) -> zulufs_common::Result<()> {
        let guard = fsm_leases::RenameGuard {
            caller_uid: req.caller_uid,
            expected_src_inode: req.expected_src_inode,
            expected_dst: req.expected_dst,
            remote_src_uid: None,
            remote_dst_uid: None,
        };
        self.rename_inner(req.req, Some(guard)).await
    }

    async fn rename_inner(
        &self,
        req: RenameReq,
        checked: Option<fsm_leases::RenameGuard>,
    ) -> zulufs_common::Result<()> {
        let _ = self.ensure_linearizable_leader().await?;
        let self_shard = self.fsm.config().home_shard;
        let src_h16 = dir_name_hash16(req.src_name.as_bytes());
        let dst_h16 = dir_name_hash16(req.dst_name.as_bytes());

        let src_dm = self.fetch_dir_meta_any_shard(req.src_parent).await?;
        let dst_dm = self.fetch_dir_meta_any_shard(req.dst_parent).await?;
        let src_part_shard = src_dm
            .shard_for_hash16(src_h16)
            .unwrap_or(req.src_parent.home_shard());
        let dst_part_shard = dst_dm
            .shard_for_hash16(dst_h16)
            .unwrap_or(req.dst_parent.home_shard());
        let checked_inodes_local = match checked {
            None => true,
            Some(ref g) => {
                g.expected_src_inode.home_shard() == self_shard
                    && match g.expected_dst {
                        ExpectedDentry::Absent => true,
                        ExpectedDentry::Inode(id) => id.home_shard() == self_shard,
                    }
            }
        };

        if src_part_shard == self_shard
            && dst_part_shard == self_shard
            && req.src_parent.home_shard() == self_shard
            && req.dst_parent.home_shard() == self_shard
            && checked_inodes_local
        {
            let cmd = match checked {
                Some(g) => NamespaceCmd::RenameChecked {
                    req: CheckedRenameReq {
                        req,
                        caller_uid: g.caller_uid,
                        expected_src_inode: g.expected_src_inode,
                        expected_dst: g.expected_dst,
                    },
                    remote_src_uid: None,
                    remote_dst_uid: None,
                },
                None => NamespaceCmd::Rename(req),
            };
            let _ = self.propose_internal(cmd).await?;
            return Ok(());
        }

        let src_entry = if src_part_shard == self_shard {
            self.kv
                .get_dentry(
                    self.cfs.dir_cf,
                    req.src_parent,
                    src_h16,
                    req.src_name.as_bytes(),
                )
                .await?
                .ok_or_else(|| ZulufsError::EntryNotFound(req.src_name.clone()))?
        } else {
            let lresp: LookupDentryResp = self
                .call_remote_shard(
                    src_part_shard,
                    RpcOpCode::NsLookupDentry,
                    false,
                    &LookupReq {
                        parent: req.src_parent,
                        name: req.src_name.clone(),
                    },
                )
                .await?;
            let attr = lresp
                .attr
                .ok_or_else(|| ZulufsError::EntryNotFound(req.src_name.clone()))?;
            zulufs_common::DirEntry {
                inode_id: attr.inode_id,
                file_type: attr.file_type,
                name: Bytes::from(req.src_name.clone()),
            }
        };
        let dst_parent_attr_for_guard = if let Some(ref g) = checked {
            let src_parent_attr = self.fetch_inode_attr_any_shard(req.src_parent).await?;
            let src_attr = self.fetch_inode_attr_any_shard(src_entry.inode_id).await?;
            fsm::check_fsm_sticky_delete(g.caller_uid, &src_parent_attr, &src_attr)?;
            if src_entry.inode_id != g.expected_src_inode {
                return Err(ZulufsError::LockConflict(format!(
                    "{} rename src '{}' inode changed ({:?} != {:?})",
                    fsm::DENTRY_GUARD_MISMATCH_PREFIX,
                    req.src_name,
                    src_entry.inode_id,
                    g.expected_src_inode
                )));
            }
            if req.dst_parent == req.src_parent {
                Some(src_parent_attr)
            } else {
                Some(self.fetch_inode_attr_any_shard(req.dst_parent).await?)
            }
        } else {
            None
        };

        if src_entry.file_type == FileType::Directory {
            let mut cursor = req.dst_parent;
            let mut steps = 0usize;
            loop {
                if cursor == src_entry.inode_id {
                    return Err(ZulufsError::InvalidArgument(
                        "cross-shard rename cycle detected".into(),
                    ));
                }
                if cursor == InodeId::ROOT {
                    break;
                }
                let cdm = self.fetch_dir_meta_any_shard(cursor).await?;
                if cdm.parent_ino == cursor {
                    break;
                }
                if steps > 256 {
                    return Err(ZulufsError::InvalidArgument(
                        "cross-shard rename ancestor cycle depth exceeded".into(),
                    ));
                }
                cursor = cdm.parent_ino;
                steps += 1;
            }
        }

        // Pre-verify any existing destination entry across shards (POSIX type match + remote/split
        // directory emptiness check, `R1 P0-4`) BEFORE installing destination dentry!
        let existing_dst: Option<(InodeId, FileType)> = if dst_part_shard == self_shard {
            self.kv
                .get_dentry(
                    self.cfs.dir_cf,
                    req.dst_parent,
                    dst_h16,
                    req.dst_name.as_bytes(),
                )
                .await?
                .map(|d| (d.inode_id, d.file_type))
        } else {
            let lresp: LookupDentryResp = self
                .call_remote_shard(
                    dst_part_shard,
                    RpcOpCode::NsLookupDentry,
                    false,
                    &LookupReq {
                        parent: req.dst_parent,
                        name: req.dst_name.clone(),
                    },
                )
                .await?;
            lresp.attr.map(|a| (a.inode_id, a.file_type))
        };
        if let Some(ref g) = checked {
            let dst_parent_attr = dst_parent_attr_for_guard
                .as_ref()
                .expect("dst parent attr loaded for checked rename");
            match (existing_dst, g.expected_dst) {
                (Some((ov_ino, _)), expected) => {
                    let ov_attr = self.fetch_inode_attr_any_shard(ov_ino).await?;
                    fsm::check_fsm_sticky_delete(g.caller_uid, dst_parent_attr, &ov_attr)?;
                    if expected != ExpectedDentry::Inode(ov_ino) {
                        return Err(ZulufsError::LockConflict(format!(
                            "{} rename dst '{}' changed (actual={ov_ino:?}, expected={expected:?})",
                            fsm::DENTRY_GUARD_MISMATCH_PREFIX,
                            req.dst_name
                        )));
                    }
                }
                (None, ExpectedDentry::Absent) => {}
                (None, ExpectedDentry::Inode(exp)) => {
                    return Err(ZulufsError::LockConflict(format!(
                        "{} rename dst '{}' disappeared (expected={exp:?})",
                        fsm::DENTRY_GUARD_MISMATCH_PREFIX,
                        req.dst_name
                    )));
                }
            }
        }
        if let Some((ov_ino, ov_ft)) = existing_dst {
            if ov_ino == src_entry.inode_id {
                return Ok(());
            }
            match (src_entry.file_type, ov_ft) {
                (FileType::Directory, FileType::Directory) => {
                    let ov_dm = self.fetch_dir_meta_any_shard(ov_ino).await?;
                    if ov_dm.local_dentry_count > 0 || ov_dm.partitions.len() > 1 {
                        return Err(ZulufsError::DirectoryNotEmpty(req.dst_name));
                    }
                }
                (FileType::Directory, _) => return Err(ZulufsError::NotADirectory(req.dst_name)),
                (_, FileType::Directory) => return Err(ZulufsError::IsADirectory(req.dst_name)),
                _ => {}
            }
        }

        let intent_id = self.alloc_saga_id();
        if let Some(g) = checked.as_ref() {
            let auth_req = zulufs_common::CrossShardRenameCommitReq {
                action: zulufs_common::CrossShardRenameAction::AuthorizeSrcChecked {
                    intent_id,
                    src_parent: req.src_parent,
                    src_name: req.src_name.clone(),
                    expected_inode: src_entry.inode_id,
                    caller_uid: g.caller_uid,
                },
            };
            let _: zulufs_common::CrossShardRenameCommitResp = if src_part_shard == self_shard {
                self.cross_shard_rename_commit(auth_req).await?
            } else {
                self.call_remote_shard(
                    src_part_shard,
                    RpcOpCode::NsCrossShardRenameCommit,
                    true,
                    &auth_req,
                )
                .await?
            };
        }
        let intent = RenameIntentRecord {
            intent_id,
            src_parent: req.src_parent,
            src_name: req.src_name.clone(),
            src_partition_shard: src_part_shard,
            dst_parent: req.dst_parent,
            dst_name: req.dst_name.clone(),
            dst_partition_shard: dst_part_shard,
            moved_inode: src_entry.inode_id,
            moved_file_type: src_entry.file_type,
            expires_at_ms: now_wall_ms().saturating_add(5_000),
        };
        let _ = self
            .propose_internal(NamespaceCmd::RecordRenameIntent(intent))
            .await?;

        let install_req = zulufs_common::CrossShardRenameCommitReq {
            action: match checked.as_ref() {
                Some(g) => zulufs_common::CrossShardRenameAction::InstallDstChecked {
                    intent_id,
                    dst_parent: req.dst_parent,
                    dst_name: req.dst_name.clone(),
                    entry: src_entry.clone(),
                    caller_uid: g.caller_uid,
                    expected_dst: g.expected_dst,
                },
                None => zulufs_common::CrossShardRenameAction::InstallDst {
                    intent_id,
                    dst_parent: req.dst_parent,
                    dst_name: req.dst_name.clone(),
                    entry: src_entry.clone(),
                },
            },
        };
        let install_res: zulufs_common::Result<zulufs_common::CrossShardRenameCommitResp> =
            if dst_part_shard == self_shard {
                self.cross_shard_rename_commit(install_req).await
            } else {
                self.call_remote_shard(
                    dst_part_shard,
                    RpcOpCode::NsCrossShardRenameCommit,
                    true,
                    &install_req,
                )
                .await
            };
        if let Err(err) = install_res {
            let _ = self
                .propose_internal(NamespaceCmd::ClearRenameIntent { intent_id })
                .await;
            return Err(err);
        }

        let remove_req = zulufs_common::CrossShardRenameCommitReq {
            action: match checked.as_ref() {
                Some(g) => zulufs_common::CrossShardRenameAction::RemoveSrcChecked {
                    intent_id,
                    src_parent: req.src_parent,
                    src_name: req.src_name.clone(),
                    expected_inode: src_entry.inode_id,
                    caller_uid: g.caller_uid,
                },
                None => zulufs_common::CrossShardRenameAction::RemoveSrc {
                    intent_id,
                    src_parent: req.src_parent,
                    src_name: req.src_name.clone(),
                    expected_inode: src_entry.inode_id,
                },
            },
        };
        let _: zulufs_common::CrossShardRenameCommitResp = if src_part_shard == self_shard {
            self.cross_shard_rename_commit(remove_req).await?
        } else {
            self.call_remote_shard(
                src_part_shard,
                RpcOpCode::NsCrossShardRenameCommit,
                true,
                &remove_req,
            )
            .await?
        };

        if src_entry.file_type == FileType::Directory {
            let upd_op_id = self.alloc_saga_id();
            let upd = zulufs_common::ApplyOutboxOpReq {
                item: zulufs_common::CrossShardOutboxItem {
                    op_id: upd_op_id,
                    target_shard: src_entry.inode_id.home_shard(),
                    op: zulufs_common::CrossShardOutboxOp::UpdateDirParent {
                        dir_ino: src_entry.inode_id,
                        new_parent: req.dst_parent,
                    },
                },
            };
            if src_entry.inode_id.home_shard() == self_shard {
                self.apply_outbox_op(upd).await?;
            } else {
                let _: () = self
                    .call_remote_shard(
                        src_entry.inode_id.home_shard(),
                        RpcOpCode::NsApplyOutboxOp,
                        true,
                        &upd,
                    )
                    .await?;
            }
        }

        let _ = self
            .propose_internal(NamespaceCmd::ClearRenameIntent { intent_id })
            .await?;
        Ok(())
    }

    pub async fn symlink(&self, req: SymlinkReq) -> zulufs_common::Result<InodeAttrResp> {
        let raw = self.propose_internal(NamespaceCmd::Symlink(req)).await?;
        zulufs_common::decode_compact(&raw)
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
        let _ = self.ensure_linearizable_leader().await?;
        let self_shard = self.fsm.config().home_shard;
        let dst_h16 = dir_name_hash16(req.new_name.as_bytes());
        let dst_dm = self.fetch_dir_meta_any_shard(req.new_parent).await?;
        let dst_part_shard = dst_dm
            .shard_for_hash16(dst_h16)
            .unwrap_or(req.new_parent.home_shard());
        if req.inode_id.home_shard() == self_shard
            && dst_part_shard == self_shard
            && req.new_parent.home_shard() == self_shard
        {
            let raw = self.propose_internal(NamespaceCmd::Link(req)).await?;
            return zulufs_common::decode_compact(&raw);
        }

        let ga: GetattrResp = if req.inode_id.home_shard() == self_shard {
            self.getattr(GetattrReq {
                inode_id: req.inode_id,
            })
            .await?
        } else {
            self.call_remote_shard(
                req.inode_id.home_shard(),
                RpcOpCode::NsGetattr,
                false,
                &GetattrReq {
                    inode_id: req.inode_id,
                },
            )
            .await?
        };
        if ga.attr.file_type == FileType::Directory {
            return Err(ZulufsError::IsADirectory(req.new_name));
        }

        let op_id = self.alloc_saga_id();
        let inc_req = zulufs_common::ApplyOutboxOpReq {
            item: zulufs_common::CrossShardOutboxItem {
                op_id,
                target_shard: req.inode_id.home_shard(),
                op: zulufs_common::CrossShardOutboxOp::IncrementNlink {
                    inode_id: req.inode_id,
                },
            },
        };
        if req.inode_id.home_shard() == self_shard {
            self.apply_outbox_op(inc_req).await?;
        } else {
            let _: () = self
                .call_remote_shard(
                    req.inode_id.home_shard(),
                    RpcOpCode::NsApplyOutboxOp,
                    true,
                    &inc_req,
                )
                .await?;
        }

        let ins_req = zulufs_common::CrossShardRenameCommitReq {
            action: zulufs_common::CrossShardRenameAction::InsertLink {
                dst_parent: req.new_parent,
                dst_name: req.new_name.clone(),
                entry: zulufs_common::DirEntry {
                    inode_id: req.inode_id,
                    file_type: ga.attr.file_type,
                    name: Bytes::from(req.new_name),
                },
            },
        };
        let ins_res: zulufs_common::Result<zulufs_common::CrossShardRenameCommitResp> =
            if dst_part_shard == self_shard {
                self.cross_shard_rename_commit(ins_req).await
            } else {
                self.call_remote_shard(
                    dst_part_shard,
                    RpcOpCode::NsCrossShardRenameCommit,
                    true,
                    &ins_req,
                )
                .await
            };

        if let Err(err) = ins_res {
            let dec_op_id = self.alloc_saga_id();
            let dec_req = zulufs_common::ApplyOutboxOpReq {
                item: zulufs_common::CrossShardOutboxItem {
                    op_id: dec_op_id,
                    target_shard: req.inode_id.home_shard(),
                    op: zulufs_common::CrossShardOutboxOp::DecrementNlink {
                        inode_id: req.inode_id,
                        quota_root_ino: ga.attr.quota_root_ino,
                    },
                },
            };
            if req.inode_id.home_shard() == self_shard {
                let _ = self.apply_outbox_op(dec_req).await;
            } else {
                let _: zulufs_common::Result<()> = self
                    .call_remote_shard(
                        req.inode_id.home_shard(),
                        RpcOpCode::NsApplyOutboxOp,
                        true,
                        &dec_req,
                    )
                    .await;
            }
            return Err(err);
        }

        let mut updated = ga.attr;
        updated.nlink = updated.nlink.saturating_add(1);
        Ok(updated)
    }

    pub async fn reserve_chunks(
        &self,
        req: ReserveChunksReq,
    ) -> zulufs_common::Result<ReserveChunksResp> {
        let raw = self
            .propose_internal(NamespaceCmd::ReserveChunks(req))
            .await?;
        zulufs_common::decode_compact(&raw)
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
                let rec: ChunkStripeRecord = zulufs_common::decode_compact(&raw)?;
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
        zulufs_common::decode_compact(&raw)
    }

    pub async fn seal_and_atomic_rename(
        &self,
        req: SealAndAtomicRenameReq,
    ) -> zulufs_common::Result<InodeAttr> {
        self.seal_and_atomic_rename_inner(req, None).await
    }

    pub async fn seal_and_atomic_rename_checked(
        &self,
        req: CheckedSealAndAtomicRenameReq,
    ) -> zulufs_common::Result<InodeAttr> {
        let guard = fsm_leases::RenameGuard {
            caller_uid: req.caller_uid,
            expected_src_inode: req.expected_tmp_inode,
            expected_dst: req.expected_dst,
            remote_src_uid: None,
            remote_dst_uid: None,
        };
        self.seal_and_atomic_rename_inner(req.req, Some(guard))
            .await
    }

    async fn seal_and_atomic_rename_inner(
        &self,
        req: SealAndAtomicRenameReq,
        checked: Option<fsm_leases::RenameGuard>,
    ) -> zulufs_common::Result<InodeAttr> {
        let _ = self.ensure_linearizable_leader().await?;
        let self_shard = self.fsm.config().home_shard;
        let src_h16 = dir_name_hash16(req.tmp_name.as_bytes());
        let dst_h16 = dir_name_hash16(req.dst_name.as_bytes());
        let src_dm = self.fetch_dir_meta_any_shard(req.tmp_parent).await?;
        let dst_dm = self.fetch_dir_meta_any_shard(req.dst_parent).await?;
        let src_part_shard = src_dm
            .shard_for_hash16(src_h16)
            .unwrap_or(req.tmp_parent.home_shard());
        let dst_part_shard = dst_dm
            .shard_for_hash16(dst_h16)
            .unwrap_or(req.dst_parent.home_shard());
        let checked_inodes_local = match checked {
            None => true,
            Some(ref g) => {
                g.expected_src_inode.home_shard() == self_shard
                    && match g.expected_dst {
                        ExpectedDentry::Absent => true,
                        ExpectedDentry::Inode(id) => id.home_shard() == self_shard,
                    }
            }
        };

        if src_part_shard == self_shard
            && dst_part_shard == self_shard
            && req.tmp_parent.home_shard() == self_shard
            && req.dst_parent.home_shard() == self_shard
            && checked_inodes_local
        {
            let sess_id = req.session_id;
            let cmd = match checked {
                Some(g) => NamespaceCmd::SealAndAtomicRenameChecked {
                    req: CheckedSealAndAtomicRenameReq {
                        req,
                        caller_uid: g.caller_uid,
                        expected_tmp_inode: g.expected_src_inode,
                        expected_dst: g.expected_dst,
                    },
                    remote_tmp_uid: None,
                    remote_dst_uid: None,
                },
                None => NamespaceCmd::SealAndAtomicRename(req),
            };
            let raw = self.propose_internal(cmd).await?;
            {
                let _op_guard = self.lease_op_lock.lock().await;
                let now_ms = self.ensure_term_seeded().await?;
                self.refresh_existing_session_lease(sess_id, now_ms);
            }
            return zulufs_common::decode_compact(&raw);
        }

        // Cross-shard / split-directory `SealAndAtomicRename` (`R2 P1-4`):
        // 1. Resolve `.tmp` inode on `src_part_shard`.
        let tmp_ino = if src_part_shard == self_shard {
            self.kv
                .get_dentry(
                    self.cfs.dir_cf,
                    req.tmp_parent,
                    src_h16,
                    req.tmp_name.as_bytes(),
                )
                .await?
                .ok_or_else(|| ZulufsError::EntryNotFound(req.tmp_name.clone()))?
                .inode_id
        } else {
            let lresp: LookupDentryResp = self
                .call_remote_shard(
                    src_part_shard,
                    RpcOpCode::NsLookupDentry,
                    false,
                    &LookupReq {
                        parent: req.tmp_parent,
                        name: req.tmp_name.clone(),
                    },
                )
                .await?;
            lresp
                .attr
                .ok_or_else(|| ZulufsError::EntryNotFound(req.tmp_name.clone()))?
                .inode_id
        };
        if let Some(ref g) = checked {
            let tmp_parent_attr = self.fetch_inode_attr_any_shard(req.tmp_parent).await?;
            let tmp_attr = self.fetch_inode_attr_any_shard(tmp_ino).await?;
            fsm::check_fsm_sticky_delete(g.caller_uid, &tmp_parent_attr, &tmp_attr)?;
            if tmp_ino != g.expected_src_inode {
                return Err(ZulufsError::LockConflict(format!(
                    "{} seal tmp '{}' inode changed ({:?} != {:?})",
                    fsm::DENTRY_GUARD_MISMATCH_PREFIX,
                    req.tmp_name,
                    tmp_ino,
                    g.expected_src_inode
                )));
            }
        }

        // 2. Read-only validation on `tmp_ino.home_shard()` without consuming the writer handle
        //    so a failed rename remains retryable with the same `(session_id, handle_id)`.
        let verify_req = VerifyWriterHandleReq {
            inode_id: tmp_ino,
            session_id: req.session_id,
            handle_id: req.handle_id,
        };
        let verify_resp: VerifyWriterHandleResp = if tmp_ino.home_shard() == self_shard {
            self.verify_writer_handle(verify_req).await?
        } else {
            self.call_remote_shard(
                tmp_ino.home_shard(),
                RpcOpCode::NsVerifyWriterHandle,
                false,
                &verify_req,
            )
            .await?
        };
        if verify_resp.attr.file_type == FileType::Directory {
            return Err(ZulufsError::IsADirectory(req.tmp_name));
        }
        if verify_resp.attr.file_type != FileType::Regular {
            return Err(ZulufsError::InvalidArgument(format!(
                "'{}' is not a regular file",
                req.tmp_name
            )));
        }
        if !verify_resp.owns_writer {
            return Err(ZulufsError::StaleHandle(format!(
                "writer handle ({}, {}) is not open on {:?}",
                req.session_id, req.handle_id, tmp_ino
            )));
        }

        // 2b. Durably advance `size` and charge quota BEFORE exposing `dst_name`, while leaving
        //     the writer handle open (`CommitWriteBarrier` is idempotent on retry).
        let barrier_req = CommitWriteBarrierReq {
            inode_id: tmp_ino,
            session_id: req.session_id,
            min_size: req.final_size,
            observed_truncate_seq: req.observed_truncate_seq,
        };
        if tmp_ino.home_shard() == self_shard {
            let _ = self.commit_write_barrier(barrier_req).await?;
        } else {
            let _: InodeAttr = self
                .call_remote_shard(
                    tmp_ino.home_shard(),
                    RpcOpCode::NsCommitWriteBarrier,
                    true,
                    &barrier_req,
                )
                .await?;
        }

        // 3. Execute crash-safe cross-shard `RenameIntent` saga. If this fails, the writer handle
        //    is still open on `tmp_ino.home_shard()` so the caller can retry safely.
        let rename_req = RenameReq {
            src_parent: req.tmp_parent,
            src_name: req.tmp_name,
            dst_parent: req.dst_parent,
            dst_name: req.dst_name,
        };
        if let Some(g) = checked {
            self.rename_checked(CheckedRenameReq {
                req: rename_req,
                caller_uid: g.caller_uid,
                expected_src_inode: g.expected_src_inode,
                expected_dst: g.expected_dst,
            })
            .await?;
        } else {
            self.rename(rename_req).await?;
        }

        // 4. Consume the writer handle via legacy `CloseFileReq` after `rename` succeeds.
        let close_req = CloseFileReq {
            inode_id: tmp_ino,
            session_id: req.session_id,
            handle_id: req.handle_id,
            write: true,
            final_size: Some(req.final_size),
            observed_truncate_seq: req.observed_truncate_seq,
        };
        if tmp_ino.home_shard() == self_shard {
            self.close_file(close_req).await?;
        } else {
            let _: () = self
                .call_remote_shard(
                    tmp_ino.home_shard(),
                    RpcOpCode::NsCloseFile,
                    true,
                    &close_req,
                )
                .await?;
        }

        // 5. Return sealed `InodeAttr` from `tmp_ino.home_shard()`.
        let ga: GetattrResp = if tmp_ino.home_shard() == self_shard {
            self.getattr(GetattrReq { inode_id: tmp_ino }).await?
        } else {
            self.call_remote_shard(
                tmp_ino.home_shard(),
                RpcOpCode::NsGetattr,
                false,
                &GetattrReq { inode_id: tmp_ino },
            )
            .await?
        };
        Ok(ga.attr)
    }

    /// Linearizable read-only verification that `req.session_id` has not been evicted and owns
    /// open writer handle `(req.session_id, req.handle_id)` on `req.inode_id`.
    pub async fn verify_writer_handle(
        &self,
        req: VerifyWriterHandleReq,
    ) -> zulufs_common::Result<VerifyWriterHandleResp> {
        let _ = self.ensure_linearizable_leader().await?;
        fsm_leases::ensure_session_not_evicted(self.kv.as_ref(), self.cfs, req.session_id).await?;
        let attr = self
            .fsm
            .load_inode(self.kv.as_ref(), self.cfs, req.inode_id)
            .await?
            .ok_or_else(|| ZulufsError::EntryNotFound(format!("{:?}", req.inode_id)))?;
        let open_st = self
            .fsm
            .load_open_state(self.kv.as_ref(), self.cfs, req.inode_id)
            .await?;
        let owns_writer = open_st
            .writer_handles
            .get(&req.session_id)
            .is_some_and(|handles| handles.contains(&req.handle_id));
        Ok(VerifyWriterHandleResp { attr, owns_writer })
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

    // =========================================================================
    // M5 Multi-Raft Sharding, Freeze-Ship-Switch, Outbox, Quota, Trash & Fsck
    // =========================================================================

    pub(crate) async fn call_remote_shard<
        Req: serde::Serialize,
        Resp: serde::de::DeserializeOwned,
    >(
        &self,
        target_shard: zulufs_common::HomeShardId,
        op: RpcOpCode,
        mutating: bool,
        req: &Req,
    ) -> zulufs_common::Result<Resp> {
        let routes = self.placement.snapshot_shard_routes();
        let eps = routes.get(&target_shard).ok_or_else(|| {
            ZulufsError::EntryNotFound(format!(
                "no registered endpoints for NamespaceGroup shard {target_shard:?}"
            ))
        })?;
        let payload = Bytes::from(zulufs_common::encode_compact(req)?);
        let flags = if mutating {
            zulufs_common::WIRE_FLAG_MUTATING
        } else {
            0
        };
        let mut last_err =
            ZulufsError::TransportClosed(format!("shard {target_shard:?} unreachable"));
        let mut leader_hint: Option<EndpointAddr> = None;
        for attempt in 0..4u8 {
            let mut candidates: Vec<EndpointAddr> = Vec::with_capacity(eps.len() + 1);
            if let Some(ref lh) = leader_hint {
                candidates.push(lh.clone());
            }
            for ep_str in eps {
                let ep = EndpointAddr::from(ep_str.as_str());
                if !candidates.contains(&ep) {
                    candidates.push(ep);
                }
            }
            for ep in candidates {
                let hdr = WireFrameHeader::new(
                    op as u16,
                    flags,
                    self.transport.tcp().next_request_id(),
                    ChainEpoch(0),
                    ChunkVersion::ZERO,
                    payload.len() as u32,
                    0,
                )
                .with_target_shard(target_shard);
                match self.transport.call_rpc(&ep, hdr, payload.clone()).await {
                    Ok(bytes) => {
                        return zulufs_common::decode_compact_or_empty_unit(&bytes);
                    }
                    Err(ZulufsError::NotLeader {
                        leader_addr: Some(addr),
                        ..
                    }) => {
                        let lep = EndpointAddr::from(addr.as_str());
                        if eps.iter().any(|s| s == lep.as_str()) {
                            leader_hint = Some(lep);
                        }
                        last_err = ZulufsError::NotLeader {
                            group_id: u32::from(target_shard.0) + 1,
                            leader_id: None,
                            leader_addr: Some(addr),
                        };
                    }
                    Err(e @ ZulufsError::NotLeader { .. })
                    | Err(e @ ZulufsError::TransportClosed(_)) => {
                        last_err = e;
                    }
                    // Authoritative domain errors (`DirectoryNotEmpty`, `AlreadyExists`, `QuotaExceeded`, etc.)
                    // must return immediately without being masked by follower `NotLeader` (`R1 P1-4`)!
                    Err(other) => return Err(other),
                }
            }
            if attempt < 3 {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
        Err(last_err)
    }

    async fn fetch_dir_meta_any_shard(&self, dir_ino: InodeId) -> zulufs_common::Result<DirMeta> {
        if dir_ino.home_shard() == self.fsm.config().home_shard {
            self.fsm
                .load_dir_meta(self.kv.as_ref(), self.cfs, dir_ino)
                .await?
                .ok_or_else(|| ZulufsError::EntryNotFound(format!("dir {dir_ino:?} not found")))
        } else {
            let resp: zulufs_common::GetDirMetaResp = self
                .call_remote_shard(
                    dir_ino.home_shard(),
                    RpcOpCode::NsGetDirMeta,
                    false,
                    &zulufs_common::GetDirMetaReq { dir_ino },
                )
                .await?;
            Ok(resp.dir_meta)
        }
    }

    pub async fn get_dir_meta(
        &self,
        req: zulufs_common::GetDirMetaReq,
    ) -> zulufs_common::Result<zulufs_common::GetDirMetaResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let dir_meta = self
            .fsm
            .load_dir_meta(self.kv.as_ref(), self.cfs, req.dir_ino)
            .await?
            .ok_or_else(|| {
                ZulufsError::EntryNotFound(format!("dir {:?} not found", req.dir_ino))
            })?;
        Ok(zulufs_common::GetDirMetaResp { dir_meta })
    }

    pub async fn pre_shard_dir(
        &self,
        req: zulufs_common::PreShardDirReq,
    ) -> zulufs_common::Result<zulufs_common::GetDirMetaResp> {
        let raw = self
            .propose_internal(NamespaceCmd::PreShardDir(req.clone()))
            .await?;
        let dir_meta: DirMeta = zulufs_common::decode_compact(&raw)?;
        let self_shard = self.fsm.config().home_shard;
        let dom = self.fetch_dir_owner_mode_any_shard(req.dir_ino).await?;
        let sync_req = zulufs_common::SyncDirOwnerModeReq {
            dir_ino: req.dir_ino,
            uid: dom.uid,
            mode: dom.mode,
            version: dom.version,
        };
        let mut synced_shards = std::collections::BTreeSet::new();
        for part in &dir_meta.partitions {
            if part.owner_shard != self_shard {
                if synced_shards.insert(part.owner_shard.0) {
                    let _: () = self
                        .call_remote_shard(
                            part.owner_shard,
                            RpcOpCode::NsSyncDirOwnerMode,
                            true,
                            &sync_req,
                        )
                        .await?;
                }
                let install = zulufs_common::InstallPartitionEntriesReq {
                    dir_ino: req.dir_ino,
                    parent_ino: dir_meta.parent_ino,
                    partition: *part,
                    quota_root_ino: dir_meta.quota_root_ino,
                    entries: Vec::new(),
                };
                let _: DirMeta = self
                    .call_remote_shard(
                        part.owner_shard,
                        RpcOpCode::NsInstallPartitionEntries,
                        true,
                        &install,
                    )
                    .await?;
            }
        }
        Ok(zulufs_common::GetDirMetaResp { dir_meta })
    }

    pub async fn split_dir_subrange(
        &self,
        req: zulufs_common::SplitDirSubrangeReq,
    ) -> zulufs_common::Result<zulufs_common::SplitDirSubrangeResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let self_shard = self.fsm.config().home_shard;
        if req.dest_shard == self_shard {
            return Err(ZulufsError::InvalidArgument(
                "dest_shard must differ from current partition owner shard".into(),
            ));
        }
        let dm = self
            .fsm
            .load_dir_meta(self.kv.as_ref(), self.cfs, req.dir_ino)
            .await?
            .ok_or_else(|| {
                ZulufsError::EntryNotFound(format!("dir {:?} not found", req.dir_ino))
            })?;
        let owned = dm
            .partitions
            .iter()
            .find(|p| p.owner_shard == self_shard && p.end_hash > p.start_hash)
            .copied()
            .ok_or_else(|| {
                ZulufsError::InvalidArgument(format!(
                    "shard {self_shard:?} has no splittable partition for {:?}",
                    req.dir_ino
                ))
            })?;
        let mid = owned.start_hash + (owned.end_hash - owned.start_hash) / 2;
        let freeze_start = mid + 1;
        let freeze_end = owned.end_hash;

        let frozen_dm = self
            .freeze_subrange(zulufs_common::FreezeSubrangeReq {
                dir_ino: req.dir_ino,
                freeze_start,
                freeze_end,
                dest_shard: req.dest_shard,
                lease_ms: 10_000,
            })
            .await?;
        let next_epoch = frozen_dm.max_partition_epoch().saturating_add(1);

        let mut shipped_entries = Vec::new();
        let mut cursor = 0u64;
        loop {
            let page = self
                .kv
                .list_dir(
                    self.cfs.dir_cf,
                    req.dir_ino,
                    freeze_start..=freeze_end,
                    cursor,
                    1024,
                )
                .await?;
            shipped_entries.extend(page.entries);
            match page.next_cursor {
                Some(next) => cursor = next,
                None => break,
            }
        }
        let migrated_names: Vec<String> = shipped_entries
            .iter()
            .filter_map(|e| std::str::from_utf8(&e.name).ok().map(ToOwned::to_owned))
            .collect();
        let migrated_count = shipped_entries.len() as u64;

        let new_left = zulufs_common::DirectoryPartitionRange {
            start_hash: owned.start_hash,
            end_hash: mid,
            owner_shard: self_shard,
            partition_epoch: next_epoch,
        };
        let new_right = zulufs_common::DirectoryPartitionRange {
            start_hash: freeze_start,
            end_hash: freeze_end,
            owner_shard: req.dest_shard,
            partition_epoch: next_epoch,
        };

        let install_req = zulufs_common::InstallPartitionEntriesReq {
            dir_ino: req.dir_ino,
            parent_ino: dm.parent_ino,
            partition: new_right,
            quota_root_ino: dm.quota_root_ino,
            entries: shipped_entries,
        };
        let _: DirMeta = self
            .call_remote_shard(
                req.dest_shard,
                RpcOpCode::NsInstallPartitionEntries,
                true,
                &install_req,
            )
            .await?;

        // Sync versioned directory `(uid, mode, version)` to `dest_shard` BEFORE committing the
        // split so sticky-bit guards never observe a missing owner/mode row once clients route there.
        let dom = self.fetch_dir_owner_mode_any_shard(req.dir_ino).await?;
        let sync_req = zulufs_common::SyncDirOwnerModeReq {
            dir_ino: req.dir_ino,
            uid: dom.uid,
            mode: dom.mode,
            version: dom.version,
        };
        let _: () = self
            .call_remote_shard(
                req.dest_shard,
                RpcOpCode::NsSyncDirOwnerMode,
                true,
                &sync_req,
            )
            .await?;

        let updated_dm = self
            .commit_partition_split(zulufs_common::CommitPartitionSplitReq {
                dir_ino: req.dir_ino,
                new_local_partition: new_left,
                shipped_partition: new_right,
                migrated_names,
            })
            .await?;

        // Re-check after `dest_shard` enters `dm.partitions` so concurrent `chmod`/`chown`
        // that raced before the split committed is propagated monotonically.
        if let Ok(dom_after) = self.fetch_dir_owner_mode_any_shard(req.dir_ino).await
            && dom_after.version > dom.version
        {
            let sync_after = zulufs_common::SyncDirOwnerModeReq {
                dir_ino: req.dir_ino,
                uid: dom_after.uid,
                mode: dom_after.mode,
                version: dom_after.version,
            };
            let _: zulufs_common::Result<()> = self
                .call_remote_shard(
                    req.dest_shard,
                    RpcOpCode::NsSyncDirOwnerMode,
                    true,
                    &sync_after,
                )
                .await;
        }

        Ok(zulufs_common::SplitDirSubrangeResp {
            dir_meta: updated_dm,
            migrated_entries: migrated_count,
        })
    }

    pub async fn freeze_subrange(
        &self,
        req: zulufs_common::FreezeSubrangeReq,
    ) -> zulufs_common::Result<DirMeta> {
        let raw = self
            .propose_internal(NamespaceCmd::FreezeSubrange(req))
            .await?;
        zulufs_common::decode_compact(&raw)
    }

    pub async fn install_partition_entries(
        &self,
        req: zulufs_common::InstallPartitionEntriesReq,
    ) -> zulufs_common::Result<DirMeta> {
        let raw = self
            .propose_internal(NamespaceCmd::InstallPartitionEntries(req))
            .await?;
        zulufs_common::decode_compact(&raw)
    }

    pub async fn commit_partition_split(
        &self,
        req: zulufs_common::CommitPartitionSplitReq,
    ) -> zulufs_common::Result<DirMeta> {
        let raw = self
            .propose_internal(NamespaceCmd::CommitPartitionSplit(req))
            .await?;
        zulufs_common::decode_compact(&raw)
    }

    pub async fn apply_outbox_op(
        &self,
        req: zulufs_common::ApplyOutboxOpReq,
    ) -> zulufs_common::Result<()> {
        let _ = self
            .propose_internal(NamespaceCmd::ApplyOutboxOp(req))
            .await?;
        Ok(())
    }

    pub async fn freeze_empty_partition(
        &self,
        req: zulufs_common::FreezeEmptyPartitionReq,
    ) -> zulufs_common::Result<zulufs_common::FreezeEmptyPartitionResp> {
        let raw = self
            .propose_internal(NamespaceCmd::FreezeEmptyPartition(req))
            .await?;
        zulufs_common::decode_compact(&raw)
    }

    pub async fn unfreeze_partition(
        &self,
        req: zulufs_common::UnfreezePartitionReq,
    ) -> zulufs_common::Result<()> {
        let _ = self
            .propose_internal(NamespaceCmd::UnfreezePartition(req))
            .await?;
        Ok(())
    }

    pub async fn set_dir_quota(
        &self,
        req: zulufs_common::SetDirQuotaReq,
    ) -> zulufs_common::Result<zulufs_common::DirQuota> {
        let dir_ino = req.dir_ino;
        let raw = self
            .propose_internal(NamespaceCmd::SetDirQuota(req))
            .await?;
        let quota: zulufs_common::DirQuota = zulufs_common::decode_compact(&raw)?;
        // Propagate `quota_root_ino` to all remote partitions of an already-split directory (`R1 P1-2`).
        let self_shard = self.fsm.config().home_shard;
        if let Ok(Some(dm)) = self
            .fsm
            .load_dir_meta(self.kv.as_ref(), self.cfs, dir_ino)
            .await
        {
            let mut remote_shards: Vec<zulufs_common::HomeShardId> = dm
                .partitions
                .iter()
                .map(|p| p.owner_shard)
                .filter(|&sh| sh != self_shard)
                .collect();
            remote_shards.sort_by_key(|s| s.0);
            remote_shards.dedup();
            for sh in remote_shards {
                let op_id = self.alloc_saga_id();
                let prop_req = zulufs_common::ApplyOutboxOpReq {
                    item: zulufs_common::CrossShardOutboxItem {
                        op_id,
                        target_shard: sh,
                        op: zulufs_common::CrossShardOutboxOp::SetPartitionQuotaRoot {
                            dir_ino,
                            quota_root_ino: Some(dir_ino),
                        },
                    },
                };
                let _: zulufs_common::Result<()> = self
                    .call_remote_shard(sh, RpcOpCode::NsApplyOutboxOp, true, &prop_req)
                    .await;
            }
        }
        Ok(quota)
    }

    pub async fn get_dir_quota(
        &self,
        req: zulufs_common::GetDirQuotaReq,
    ) -> zulufs_common::Result<zulufs_common::GetDirQuotaResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let quota = m5_enterprise::load_dir_quota(self.kv.as_ref(), self.cfs, req.dir_ino).await?;
        Ok(zulufs_common::GetDirQuotaResp { quota })
    }

    pub async fn list_trash(&self) -> zulufs_common::Result<zulufs_common::ListTrashResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let rows = self.kv.scan_prefix(self.cfs.state_cf, PREFIX_TRASH).await?;
        let mut items = Vec::with_capacity(rows.len());
        for (_k, v) in rows {
            if let Ok(rec) = zulufs_common::decode_compact::<zulufs_common::TrashRecord>(&v) {
                items.push(rec);
            }
        }
        Ok(zulufs_common::ListTrashResp { items })
    }

    pub async fn restore_trash(
        &self,
        req: zulufs_common::RestoreTrashReq,
    ) -> zulufs_common::Result<zulufs_common::TrashRecord> {
        let raw = self
            .propose_internal(NamespaceCmd::RestoreTrash(req))
            .await?;
        zulufs_common::decode_compact(&raw)
    }

    pub async fn purge_trash(
        &self,
        req: zulufs_common::PurgeTrashReq,
    ) -> zulufs_common::Result<zulufs_common::PurgeTrashResp> {
        let raw = self.propose_internal(NamespaceCmd::PurgeTrash(req)).await?;
        zulufs_common::decode_compact(&raw)
    }

    pub async fn list_inodes(&self) -> zulufs_common::Result<zulufs_common::ListInodesResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let mut live_inodes = Vec::new();
        for (k, _v) in self.kv.scan_prefix(self.cfs.state_cf, PREFIX_INODE).await? {
            if k.len() == 10 {
                live_inodes.push(InodeId::from_raw(u64::from_be_bytes(
                    k[2..10].try_into().expect("8"),
                )));
            }
        }
        let mut graveyard_inodes = Vec::new();
        for (k, _v) in self
            .kv
            .scan_prefix(self.cfs.state_cf, PREFIX_GRAVEYARD)
            .await?
        {
            if k.len() == 10 {
                graveyard_inodes.push(InodeId::from_raw(u64::from_be_bytes(
                    k[2..10].try_into().expect("8"),
                )));
            }
        }
        Ok(zulufs_common::ListInodesResp {
            live_inodes,
            graveyard_inodes,
        })
    }

    pub async fn cross_shard_rename_commit(
        &self,
        req: zulufs_common::CrossShardRenameCommitReq,
    ) -> zulufs_common::Result<zulufs_common::CrossShardRenameCommitResp> {
        let cmd = match &req.action {
            zulufs_common::CrossShardRenameAction::InstallDstChecked {
                intent_id,
                dst_parent,
                dst_name,
                ..
            } => {
                let _ = self.ensure_linearizable_leader().await?;
                if self
                    .kv
                    .get(
                        self.cfs.state_cf,
                        &m5_enterprise::rename_dedup_key(false, *intent_id),
                    )
                    .await?
                    .is_some()
                {
                    return Ok(zulufs_common::CrossShardRenameCommitResp { overwritten: None });
                }
                self.ensure_remote_dir_owner_mode_synced(*dst_parent)
                    .await?;
                let h16 = dir_name_hash16(dst_name.as_bytes());
                let remote_target_uid = if let Some(ov) = self
                    .kv
                    .get_dentry(self.cfs.dir_cf, *dst_parent, h16, dst_name.as_bytes())
                    .await?
                {
                    self.resolve_remote_target_uid(ov.inode_id).await?
                } else {
                    None
                };
                NamespaceCmd::CrossShardRenameCommitChecked {
                    req,
                    remote_target_uid,
                }
            }
            zulufs_common::CrossShardRenameAction::RemoveSrcChecked {
                intent_id,
                src_parent,
                src_name,
                expected_inode,
                caller_uid,
            } => {
                let _ = self.ensure_linearizable_leader().await?;
                if self
                    .kv
                    .get(
                        self.cfs.state_cf,
                        &m5_enterprise::rename_dedup_key(true, *intent_id),
                    )
                    .await?
                    .is_some()
                {
                    return Ok(zulufs_common::CrossShardRenameCommitResp { overwritten: None });
                }
                let pre_authorized = match self
                    .kv
                    .get(
                        self.cfs.state_cf,
                        &m5_enterprise::rename_src_auth_key(*intent_id),
                    )
                    .await?
                {
                    Some(raw) => zulufs_common::decode_compact::<RenameSrcAuthRecord>(&raw)
                        .is_ok_and(|rec| {
                            rec.intent_id == *intent_id
                                && rec.src_parent == *src_parent
                                && rec.src_name == *src_name
                                && rec.expected_inode == *expected_inode
                                && rec.caller_uid == *caller_uid
                        }),
                    None => false,
                };
                let remote_target_uid = if pre_authorized {
                    None
                } else {
                    self.ensure_remote_dir_owner_mode_synced(*src_parent)
                        .await?;
                    let h16 = dir_name_hash16(src_name.as_bytes());
                    if let Some(cur) = self
                        .kv
                        .get_dentry(self.cfs.dir_cf, *src_parent, h16, src_name.as_bytes())
                        .await?
                        && cur.inode_id == *expected_inode
                    {
                        self.resolve_remote_target_uid(cur.inode_id).await?
                    } else {
                        None
                    }
                };
                NamespaceCmd::CrossShardRenameCommitChecked {
                    req,
                    remote_target_uid,
                }
            }
            zulufs_common::CrossShardRenameAction::AuthorizeSrcChecked {
                intent_id,
                src_parent,
                src_name,
                ..
            } => {
                let _ = self.ensure_linearizable_leader().await?;
                if self
                    .kv
                    .get(
                        self.cfs.state_cf,
                        &m5_enterprise::rename_dedup_key(true, *intent_id),
                    )
                    .await?
                    .is_some()
                {
                    return Ok(zulufs_common::CrossShardRenameCommitResp { overwritten: None });
                }
                self.ensure_remote_dir_owner_mode_synced(*src_parent)
                    .await?;
                let h16 = dir_name_hash16(src_name.as_bytes());
                let remote_target_uid = if let Some(cur) = self
                    .kv
                    .get_dentry(self.cfs.dir_cf, *src_parent, h16, src_name.as_bytes())
                    .await?
                {
                    self.resolve_remote_target_uid(cur.inode_id).await?
                } else {
                    None
                };
                NamespaceCmd::CrossShardRenameCommitChecked {
                    req,
                    remote_target_uid,
                }
            }
            zulufs_common::CrossShardRenameAction::InstallDst { .. }
            | zulufs_common::CrossShardRenameAction::RemoveSrc { .. }
            | zulufs_common::CrossShardRenameAction::InsertLink { .. } => {
                NamespaceCmd::CrossShardRenameCommit(req)
            }
        };
        let raw = self.propose_internal(cmd).await?;
        zulufs_common::decode_compact(&raw)
    }

    pub async fn run_outbox_delivery_pass(&self) -> zulufs_common::Result<usize> {
        if !self.is_leader() {
            return Ok(0);
        }
        let rows = self
            .kv
            .scan_prefix(self.cfs.state_cf, PREFIX_OUTBOX)
            .await?;
        let mut delivered = 0usize;
        for (_k, v) in rows {
            let Ok(item) = zulufs_common::decode_compact::<zulufs_common::CrossShardOutboxItem>(&v)
            else {
                continue;
            };
            let op_id = item.op_id;
            let target = item.target_shard;
            let req = zulufs_common::ApplyOutboxOpReq { item };
            let res: zulufs_common::Result<()> = if target == self.fsm.config().home_shard {
                self.apply_outbox_op(req).await
            } else {
                self.call_remote_shard(target, RpcOpCode::NsApplyOutboxOp, true, &req)
                    .await
            };
            if res.is_ok() {
                let _ = self
                    .propose_internal(NamespaceCmd::CompleteOutboxItem { op_id })
                    .await;
                delivered += 1;
            }
        }
        Ok(delivered)
    }

    pub async fn sweep_expired_freezes_and_trash(&self) -> zulufs_common::Result<usize> {
        if !self.is_leader() {
            return Ok(0);
        }
        let now_ms = now_wall_ms();
        let mut swept = 0usize;
        for (_k, v) in self
            .kv
            .scan_prefix(self.cfs.state_cf, PREFIX_SPLIT_INTENT)
            .await?
        {
            if let Ok(intent) = zulufs_common::decode_compact::<SplitIntentRecord>(&v)
                && now_ms >= intent.expires_at_ms
            {
                let _ = self
                    .propose_internal(NamespaceCmd::ExpireSplitFreeze {
                        dir_ino: intent.dir_ino,
                    })
                    .await;
                swept += 1;
            }
        }
        // Sweep expired cross-shard `RenameIntentRecord`s (`b"M/"`, `R1 P1-6`):
        // if destination already holds `moved_inode`, roll forward `RemoveSrc` + `UpdateDirParent`;
        // otherwise simply clear the aborted intent.
        let self_shard = self.fsm.config().home_shard;
        for (_k, v) in self
            .kv
            .scan_prefix(self.cfs.state_cf, PREFIX_RENAME_INTENT)
            .await?
        {
            if let Ok(intent) = zulufs_common::decode_compact::<RenameIntentRecord>(&v)
                && now_ms >= intent.expires_at_ms
            {
                let dst_h16 = dir_name_hash16(intent.dst_name.as_bytes());
                let dst_installed = if intent.dst_partition_shard == self_shard {
                    self.kv
                        .get_dentry(
                            self.cfs.dir_cf,
                            intent.dst_parent,
                            dst_h16,
                            intent.dst_name.as_bytes(),
                        )
                        .await
                        .ok()
                        .flatten()
                        .is_some_and(|e| e.inode_id == intent.moved_inode)
                } else {
                    self.call_remote_shard::<_, LookupDentryResp>(
                        intent.dst_partition_shard,
                        RpcOpCode::NsLookupDentry,
                        false,
                        &LookupReq {
                            parent: intent.dst_parent,
                            name: intent.dst_name.clone(),
                        },
                    )
                    .await
                    .ok()
                    .and_then(|r| r.attr)
                    .is_some_and(|a| a.inode_id == intent.moved_inode)
                };

                let mut can_clear = true;
                if dst_installed {
                    let rm_req = zulufs_common::CrossShardRenameCommitReq {
                        action: zulufs_common::CrossShardRenameAction::RemoveSrc {
                            intent_id: intent.intent_id,
                            src_parent: intent.src_parent,
                            src_name: intent.src_name.clone(),
                            expected_inode: intent.moved_inode,
                        },
                    };
                    let rm_ok = if intent.src_partition_shard == self_shard {
                        self.cross_shard_rename_commit(rm_req).await.is_ok()
                    } else {
                        self.call_remote_shard::<_, zulufs_common::CrossShardRenameCommitResp>(
                            intent.src_partition_shard,
                            RpcOpCode::NsCrossShardRenameCommit,
                            true,
                            &rm_req,
                        )
                        .await
                        .is_ok()
                    };
                    can_clear &= rm_ok;
                    if rm_ok && intent.moved_file_type == FileType::Directory {
                        let upd_req = zulufs_common::ApplyOutboxOpReq {
                            item: zulufs_common::CrossShardOutboxItem {
                                op_id: self.alloc_saga_id(),
                                target_shard: intent.moved_inode.home_shard(),
                                op: zulufs_common::CrossShardOutboxOp::UpdateDirParent {
                                    dir_ino: intent.moved_inode,
                                    new_parent: intent.dst_parent,
                                },
                            },
                        };
                        let upd_ok = if intent.moved_inode.home_shard() == self_shard {
                            self.apply_outbox_op(upd_req).await.is_ok()
                        } else {
                            self.call_remote_shard::<_, ()>(
                                intent.moved_inode.home_shard(),
                                RpcOpCode::NsApplyOutboxOp,
                                true,
                                &upd_req,
                            )
                            .await
                            .is_ok()
                        };
                        can_clear &= upd_ok;
                    }
                }
                if can_clear {
                    let _ = self
                        .propose_internal(NamespaceCmd::ClearRenameIntent {
                            intent_id: intent.intent_id,
                        })
                        .await;
                    swept += 1;
                }
            }
        }
        for (_k, v) in self
            .kv
            .scan_prefix(self.cfs.state_cf, PREFIX_RENAME_SRC_AUTH)
            .await?
        {
            if let Ok(rec) = zulufs_common::decode_compact::<RenameSrcAuthRecord>(&v)
                && now_ms >= rec.expires_at_ms
            {
                let _ = self
                    .propose_internal(NamespaceCmd::ClearRenameSrcAuth {
                        intent_id: rec.intent_id,
                    })
                    .await;
                swept += 1;
            }
        }
        let has_expired_trash = self
            .kv
            .scan_prefix(self.cfs.state_cf, PREFIX_TRASH)
            .await?
            .into_iter()
            .any(|(_k, v)| {
                zulufs_common::decode_compact::<zulufs_common::TrashRecord>(&v)
                    .is_ok_and(|r| now_ms >= r.expires_at_ms)
            });
        if has_expired_trash
            && let Ok(resp) = self
                .purge_trash(zulufs_common::PurgeTrashReq { op_id: None })
                .await
        {
            swept += resp.purged as usize;
        }
        Ok(swept)
    }
}
