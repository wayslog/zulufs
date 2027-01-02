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
pub(crate) mod schema;
pub mod types;

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use openraft::{BasicNode, Raft};
use parking_lot::Mutex;
use zulufs_common::{
    CHUNK_SIZE_BYTES, ChainEpoch, CheckUnsupportedOpReq, CheckedRenameReq, CheckedRmdirReq,
    CheckedSealAndAtomicRenameReq, CheckedUnlinkReq, ChunkId, ChunkStripeRecord, ChunkVersion,
    CloseFileReq, CommitWriteBarrierReq, CreateReq, DirMeta, DrainPendingZeroReq, ExpectedDentry,
    FencedInodeNotice, FileType, FlockMode, FlockReq, FlushWriteBufferReq, FlushWriteBufferResp,
    GetChunkRoutingReq, GetChunkRoutingResp, GetattrReq, GetattrResp, InodeAttr, InodeAttrResp,
    InodeId, LinkReq, LookupDentryResp, LookupReq, MkdirReq, OpenFileReq, OpenFileResp, ReaddirReq,
    ReaddirResp, ReadlinkReq, ReadlinkResp, RecordChunkStripeOverrideReq, RenameReq,
    ReserveChunksReq, ReserveChunksResp, ReserveChunksV2Resp, RevokeWriteBufferReq,
    RevokeWriteBufferResp, RmdirReq, RpcOpCode, SealAndAtomicRenameReq, SessionHeartbeatReq,
    SessionHeartbeatResp, SessionHeartbeatV2Resp, SetattrReq, SymlinkReq, TruncateReq, UnlinkReq,
    UnsupportedOpKind, VerifyWriterHandleReq, VerifyWriterHandleResp, WireFrameHeader,
    WriteBufferMode, ZulufsError, dir_name_hash16,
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

const DIR_RENAME_LOCK_LEASE_MS: u64 = 10_000;
const DIR_RENAME_LOCK_RENEW_INTERVAL: Duration = Duration::from_millis(2_500);

enum DirChainCheck {
    Acyclic(Vec<InodeId>),
    Cycle,
    DepthExceeded,
    ParentGone,
}

enum DirLockVerify {
    Locked(Vec<InodeId>),
    Cycle,
    DepthExceeded,
    ParentGone,
}

enum SrcPresenceCheck {
    PresentOnFencedShard,
    Absent,
    ShardChanged,
}

enum CompensateCycleOutcome {
    Compensated(Vec<InodeId>),
    DstAlreadyGone(Vec<InodeId>),
    CannotCompensate,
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

const SAGA_FAILOVER_GRACE: Duration = Duration::from_millis(1_500);

struct SagaTracker {
    reserved_next: u64,
    reserved_end: u64,
    reserved_term: u64,
    observed_term: u64,
    term_observed_at: Instant,
    term_base_saga_seq: u64,
    ever_allocated_outbox_saga: bool,
    in_flight_outbox_sagas: BTreeSet<u64>,
    known_outbox_targets: BTreeSet<zulufs_common::HomeShardId>,
    pushed_watermarks: HashMap<zulufs_common::HomeShardId, (u64, u64)>,
}

struct SagaSeqGuard<'a> {
    tracker: &'a Mutex<SagaTracker>,
    seq47: u64,
}

impl Drop for SagaSeqGuard<'_> {
    fn drop(&mut self) {
        self.tracker
            .lock()
            .in_flight_outbox_sagas
            .remove(&self.seq47);
    }
}

#[derive(Clone, Copy)]
struct SplitBackoffEntry {
    retry_not_before: Option<Instant>,
    min_mutation_seq: u64,
    reload_gen: u64,
    local_partition_count: usize,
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
    /// 64-way striped mutex serializing per-inode `CF/` write-cap freeze/revoke/commit/unfreeze
    /// cycles. Lock ordering invariant: ALWAYS acquire before `lease_op_lock`, sorted ascending.
    write_cap_freeze_stripes: Arc<[tokio::sync::Mutex<()>; 64]>,
    /// Serializes background automatic `Directory Partition` splits on this shard (`ADR-0008`).
    auto_split_lock: tokio::sync::Mutex<()>,
    /// Coalesces concurrent remote `Quota Grant` batch requests on this shard (`ADR-0016`).
    quota_grant_lock: tokio::sync::Mutex<()>,
    /// Per-quota-root locks serializing `Quota Grant` allocations, `< 10%` headroom recalls, and
    /// FIFO trash eviction without blocking unrelated quota roots (`PRRT_kwDOWc4Yj87KWAj9`).
    quota_coord_locks: Mutex<HashMap<InodeId, Arc<tokio::sync::Mutex<()>>>>,
    /// Serializes concurrent `run_outbox_delivery_pass` executions so background sweeps and
    /// foreground flushes never send duplicate `NsApplyOutboxOp` batches or race watermark pushes.
    outbox_delivery_lock: tokio::sync::Mutex<()>,
    /// Serializes Raft-persisted `ReserveSagaSeqBatch` refills across leader term transitions.
    saga_alloc_lock: tokio::sync::Mutex<()>,
    /// Strictly monotonic Raft-backed shard-local saga sequence + watermark tracker (`ADR-0016`).
    saga_tracker: Mutex<SagaTracker>,
    /// Short lease duration (`DEFAULT_REDIRECT_CANDIDATE_LEASE_MS`) for `b"CR/"` redirect candidates.
    redirect_candidate_lease_ms: std::sync::atomic::AtomicU64,
    /// Per-chunk rate-limit window bounding redirect candidate supersessions and storage revoke fan-out.
    redirect_supersede_windows: parking_lot::Mutex<HashMap<ChunkId, (Instant, u8)>>,
    /// Per-`(ChainId, ChunkId)` async mutex serializing foreground and background GC
    /// `DeleteChunkOnChain` execution against redirect candidate reuse.
    #[allow(clippy::type_complexity)]
    chunk_chain_delete_locks:
        Mutex<HashMap<(zulufs_common::ChainId, ChunkId), Arc<tokio::sync::Mutex<()>>>>,
    /// Unexpired per-inode `(min_cap_gen, retention_until_ms)` revocations rehydrated onto fresh
    /// storage targets during `PlacementGetPeerAuthKey`.
    recent_inode_revocations: parking_lot::Mutex<HashMap<InodeId, (u64, u64)>>,
    /// `(raft_current_term, fsm_reload_gen)` at which durable `b"CG/"` revocation floors were last
    /// hydrated into `recent_inode_revocations`, preventing repeated full-prefix scans per RPC.
    revocation_cache_hydrated_key: parking_lot::Mutex<Option<(u64, u64)>>,
    /// Bounds concurrent cross-shard fan-out inside `NsGetDirQuota` queries.
    quota_query_fanout_sem: Arc<tokio::sync::Semaphore>,
    /// Per-quota-root rotation cursor for initial remote trash fan-out so slow lower-numbered
    /// shards hitting the initial fan-out deadline never permanently starve healthy later shards.
    quota_trash_fanout_cursors: Mutex<HashMap<InodeId, usize>>,
    /// Per-directory auto-split scan/probe backoff preventing `O(N^2)` multi-partition dentry
    /// counts or `NsGetShardLoad` storms when a directory cannot currently split.
    split_backoff: Mutex<HashMap<InodeId, SplitBackoffEntry>>,
    /// Tracks active foreground `restore_trash(op_id)` executions on this leader so concurrent
    /// duplicate RPCs return `Busy` while retries after a failed/interrupted RPC immediately
    /// probe & fence any residual `b"HI/{op_id}"` without waiting for `expires_at_ms`.
    in_flight_trash_restores: Mutex<HashSet<u64>>,
    /// Per-pass item budget for quota-pressure trash scans (`DEFAULT_MAX_QUOTA_TRASH_SCAN_ITEMS`).
    quota_trash_scan_item_budget: AtomicUsize,
    /// Per-quota-root cap on checkpointed pending hardlink groups (`MAX_CHECKPOINT_HARDLINK_INODES`).
    quota_trash_checkpoint_hardlink_cap: AtomicUsize,
    /// Per-quota-root resumable scan checkpoints so non-evictable hardlink prefixes never starve
    /// younger evictable Trash Entries across bounded scan passes (`PRRT_kwDOWc4Yj87KaBO3`).
    quota_trash_scan_checkpoints: Mutex<HashMap<InodeId, QuotaTrashScanCheckpoint>>,
    /// Resumable `(leader_term, Option<(expires_at_ms, op_id)>)` cursor for bounded
    /// `reconcile_unresolved_trash_quota_roots` passes, guarded by an async mutex so concurrent
    /// `list_quota_trash` and background sweep calls advance monotonically without racing or
    /// regressing the cursor (`PRRT_kwDOWc4Yj87KjD_b`).
    unresolved_trash_reconcile_cursor: tokio::sync::Mutex<(u64, Option<TrashCursorKey>)>,
    /// Per-pass inspection budget for `reconcile_unresolved_trash_quota_roots`
    /// (`DEFAULT_UNRESOLVED_TRASH_INSPECT_BUDGET`).
    unresolved_trash_inspect_budget: AtomicUsize,
    /// Per-call page budget for `resolve_and_verify_hardlink_group` (`DEFAULT_HARDLINK_VERIFY_MAX_PAGES`).
    hardlink_verify_max_pages: AtomicUsize,
    /// Per-page item limit for `resolve_and_verify_hardlink_group` (`MAX_QUOTA_TRASH_PAGE_LIMIT`).
    hardlink_verify_page_limit: AtomicUsize,
    /// Per-quota-root memory cap on accumulated verified links before spilling to per-shard counts
    /// and cursors (`MAX_CHECKPOINT_VERIFY_LINKS`).
    hardlink_verify_link_cap: AtomicUsize,
    /// TTL (in ms) for quota-pressure trash scan checkpoints and stalled in-flight hardlink progress.
    quota_trash_checkpoint_ttl_ms: AtomicU64,
    /// Highest shard-level `WriteCapToken` revocation epoch durably acknowledged by all active
    /// non-evicted storage targets during this leader's lifetime (starts at `0` on boot/failover).
    acked_shard_write_cap_epoch: AtomicU64,
    /// Cluster-internal HMAC secret used to authenticate shard-to-shard Namespace RPCs (`ADR-0015`).
    node_secret: [u8; 32],
}

type TrashCursorKey = (u64, u64);
type TrashShardRangeMap = HashMap<zulufs_common::HomeShardId, (TrashCursorKey, TrashCursorKey)>;

#[derive(Clone)]
struct HardlinkVerifyProgress {
    completed_shards: HashSet<zulufs_common::HomeShardId>,
    shard_cursors: HashMap<zulufs_common::HomeShardId, TrashCursorKey>,
    verified_ranges: TrashShardRangeMap,
    shard_verified_counts: HashMap<zulufs_common::HomeShardId, usize>,
    oldest_verified_key: Option<(u64, u16, u64)>,
    links_spilled: bool,
    accumulated_links: HashMap<u64, zulufs_common::QuotaTrashSummary>,
    updated_at: Instant,
}

impl Default for HardlinkVerifyProgress {
    fn default() -> Self {
        Self {
            completed_shards: HashSet::new(),
            shard_cursors: HashMap::new(),
            verified_ranges: HashMap::new(),
            shard_verified_counts: HashMap::new(),
            oldest_verified_key: None,
            links_spilled: false,
            accumulated_links: HashMap::new(),
            updated_at: Instant::now(),
        }
    }
}

impl HardlinkVerifyProgress {
    fn spill_accumulated_links(&mut self) {
        if !self.links_spilled {
            self.links_spilled = true;
            for item in self.accumulated_links.drain().map(|(_, v)| v) {
                *self
                    .shard_verified_counts
                    .entry(item.trash_shard)
                    .or_insert(0) += 1;
                let k = (item.expires_at_ms, item.trash_shard.0, item.op_id);
                self.oldest_verified_key =
                    Some(self.oldest_verified_key.map_or(k, |cur| cur.min(k)));
            }
        } else {
            self.accumulated_links.clear();
        }
    }

    fn record_verified_link(&mut self, item: zulufs_common::QuotaTrashSummary, link_cap: usize) {
        if self.links_spilled {
            *self
                .shard_verified_counts
                .entry(item.trash_shard)
                .or_insert(0) += 1;
            let k = (item.expires_at_ms, item.trash_shard.0, item.op_id);
            self.oldest_verified_key = Some(self.oldest_verified_key.map_or(k, |cur| cur.min(k)));
        } else {
            self.accumulated_links.insert(item.op_id, item);
            if self.accumulated_links.len() > link_cap {
                self.spill_accumulated_links();
            }
        }
    }

    fn verified_count(&self) -> usize {
        if self.links_spilled {
            self.shard_verified_counts.values().copied().sum()
        } else {
            self.accumulated_links.len()
        }
    }
}

#[derive(Clone)]
struct HardlinkPurgeProgress {
    completed_shards: HashSet<zulufs_common::HomeShardId>,
    shard_cursors: HashMap<zulufs_common::HomeShardId, TrashCursorKey>,
    shard_ranges: TrashShardRangeMap,
    updated_at: Instant,
}

impl Default for HardlinkPurgeProgress {
    fn default() -> Self {
        Self::new(HashMap::new())
    }
}

impl HardlinkPurgeProgress {
    fn new(shard_ranges: TrashShardRangeMap) -> Self {
        Self {
            completed_shards: HashSet::new(),
            shard_cursors: HashMap::new(),
            shard_ranges,
            updated_at: Instant::now(),
        }
    }
}

enum SpilledPurgeStep {
    Finished {
        purged_any: bool,
    },
    Partial {
        purged_any: bool,
        made_progress: bool,
        blocked_by_err: bool,
    },
}

#[derive(Clone)]
struct PendingHardlinkGroup {
    oldest_key: (u64, u16, u64),
    count: usize,
    shard_ranges: TrashShardRangeMap,
    inline_links: Option<Vec<zulufs_common::QuotaTrashSummary>>,
    loaded_from_checkpoint: bool,
    verify_progress: Option<HardlinkVerifyProgress>,
    purge_progress: Option<HardlinkPurgeProgress>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InodeQuotaMeta {
    Active { size: u64, nlink: u32 },
    GoneOrOtherQuota,
    TransientErr,
}

#[allow(clippy::large_enum_variant)]
enum VerifiedHardlinkGroup {
    Ready {
        links: Vec<zulufs_common::QuotaTrashSummary>,
        size: u64,
    },
    ReadyRange {
        shard_ranges: TrashShardRangeMap,
    },
    NotReady(Option<PendingHardlinkGroup>),
    DropInode,
    Defer {
        progress: Option<HardlinkVerifyProgress>,
        made_progress: bool,
        blocked_by_err: bool,
    },
}

struct QuotaTrashScanCheckpoint {
    term: u64,
    cursors: HashMap<zulufs_common::HomeShardId, TrashCursorKey>,
    wave_start_cursors: HashMap<zulufs_common::HomeShardId, TrashCursorKey>,
    overflow_oldest_key: Option<(u64, u16, u64)>,
    pending_hardlinks: HashMap<InodeId, PendingHardlinkGroup>,
    updated_at: Instant,
}

const DEFAULT_MAX_QUOTA_TRASH_SCAN_ITEMS: usize = 8_192;
const MAX_CHECKPOINT_HARDLINK_INODES: usize = 65_536;
const MAX_CHECKPOINT_VERIFY_LINKS: usize = MAX_CHECKPOINT_HARDLINK_INODES;
const DEFAULT_HARDLINK_VERIFY_MAX_PAGES: usize = 256;
const QUOTA_TRASH_SCAN_CHECKPOINT_TTL: Duration = Duration::from_secs(30);
const DEFAULT_UNRESOLVED_TRASH_INSPECT_BUDGET: usize = 4_096;
const UNRESOLVED_TRASH_RECONCILE_DEADLINE: Duration = Duration::from_millis(500);
const UNRESOLVED_TRASH_RPC_TIMEOUT: Duration = Duration::from_millis(250);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TrashReclaimOutcome {
    Satisfied,
    MadePartialProgress,
    ScannedPrefix,
    Exhausted,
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
        Self::new_with_auth(
            raft,
            kv,
            cfs,
            fsm,
            transport,
            placement,
            zulufs_common::default_node_auth_secret(),
        )
    }

    pub fn new_with_auth(
        raft: Raft<MetaTypeConfig>,
        kv: Arc<K>,
        cfs: GroupCfHandles,
        fsm: Arc<NamespaceFsm>,
        transport: Arc<DualModeTransport>,
        placement: Arc<PlacementService>,
        node_secret: [u8; 32],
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
            write_cap_freeze_stripes: Arc::new(std::array::from_fn(
                |_| tokio::sync::Mutex::new(()),
            )),
            auto_split_lock: tokio::sync::Mutex::new(()),
            quota_grant_lock: tokio::sync::Mutex::new(()),
            quota_coord_locks: Mutex::new(HashMap::new()),
            outbox_delivery_lock: tokio::sync::Mutex::new(()),
            saga_alloc_lock: tokio::sync::Mutex::new(()),
            saga_tracker: Mutex::new(SagaTracker {
                reserved_next: 0,
                reserved_end: 0,
                reserved_term: 0,
                observed_term: 0,
                term_observed_at: Instant::now(),
                term_base_saga_seq: 1,
                ever_allocated_outbox_saga: false,
                in_flight_outbox_sagas: BTreeSet::new(),
                known_outbox_targets: BTreeSet::new(),
                pushed_watermarks: HashMap::new(),
            }),
            redirect_candidate_lease_ms: std::sync::atomic::AtomicU64::new(
                DEFAULT_REDIRECT_CANDIDATE_LEASE_MS,
            ),
            redirect_supersede_windows: parking_lot::Mutex::new(HashMap::new()),
            chunk_chain_delete_locks: Mutex::new(HashMap::new()),
            recent_inode_revocations: parking_lot::Mutex::new(HashMap::new()),
            revocation_cache_hydrated_key: parking_lot::Mutex::new(None),
            quota_query_fanout_sem: Arc::new(tokio::sync::Semaphore::new(8)),
            quota_trash_fanout_cursors: Mutex::new(HashMap::new()),
            split_backoff: Mutex::new(HashMap::new()),
            in_flight_trash_restores: Mutex::new(HashSet::new()),
            quota_trash_scan_item_budget: AtomicUsize::new(DEFAULT_MAX_QUOTA_TRASH_SCAN_ITEMS),
            quota_trash_checkpoint_hardlink_cap: AtomicUsize::new(MAX_CHECKPOINT_HARDLINK_INODES),
            quota_trash_scan_checkpoints: Mutex::new(HashMap::new()),
            unresolved_trash_reconcile_cursor: tokio::sync::Mutex::new((0, None)),
            unresolved_trash_inspect_budget: AtomicUsize::new(
                DEFAULT_UNRESOLVED_TRASH_INSPECT_BUDGET,
            ),
            hardlink_verify_max_pages: AtomicUsize::new(DEFAULT_HARDLINK_VERIFY_MAX_PAGES),
            hardlink_verify_page_limit: AtomicUsize::new(zulufs_common::MAX_QUOTA_TRASH_PAGE_LIMIT),
            hardlink_verify_link_cap: AtomicUsize::new(MAX_CHECKPOINT_VERIFY_LINKS),
            quota_trash_checkpoint_ttl_ms: AtomicU64::new(
                QUOTA_TRASH_SCAN_CHECKPOINT_TTL.as_millis() as u64,
            ),
            acked_shard_write_cap_epoch: AtomicU64::new(0),
            node_secret,
        })
    }

    #[doc(hidden)]
    pub fn set_quota_trash_scan_item_budget(&self, max_items: usize) {
        self.quota_trash_scan_item_budget
            .store(max_items.max(1), Ordering::Relaxed);
    }

    #[doc(hidden)]
    pub fn set_quota_trash_checkpoint_hardlink_cap_for_test(&self, cap: usize) {
        self.quota_trash_checkpoint_hardlink_cap
            .store(cap.max(1), Ordering::Relaxed);
    }

    #[doc(hidden)]
    pub fn set_unresolved_trash_inspect_budget_for_test(&self, max_inspect: usize) {
        self.unresolved_trash_inspect_budget
            .store(max_inspect.max(1), Ordering::Relaxed);
    }

    #[doc(hidden)]
    pub fn set_hardlink_verify_budget_for_test(&self, max_pages: usize, page_limit: usize) {
        self.hardlink_verify_max_pages
            .store(max_pages.max(1), Ordering::Relaxed);
        self.hardlink_verify_page_limit.store(
            page_limit.clamp(1, zulufs_common::MAX_QUOTA_TRASH_PAGE_LIMIT),
            Ordering::Relaxed,
        );
    }

    #[doc(hidden)]
    pub fn set_hardlink_verify_link_cap_for_test(&self, cap: usize) {
        self.hardlink_verify_link_cap
            .store(cap.max(1), Ordering::Relaxed);
    }

    fn quota_trash_checkpoint_ttl(&self) -> Duration {
        Duration::from_millis(
            self.quota_trash_checkpoint_ttl_ms
                .load(Ordering::Relaxed)
                .max(1),
        )
    }

    #[doc(hidden)]
    pub fn set_quota_trash_checkpoint_ttl_for_test(&self, ttl: Duration) {
        self.quota_trash_checkpoint_ttl_ms.store(
            ttl.as_millis().clamp(1, u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
    }

    #[doc(hidden)]
    pub fn has_quota_trash_checkpoint_for_test(&self, qroot: InodeId) -> bool {
        self.quota_trash_scan_checkpoints
            .lock()
            .contains_key(&qroot)
    }

    #[doc(hidden)]
    pub fn has_in_flight_hardlink_checkpoint_for_test(&self, qroot: InodeId, ino: InodeId) -> bool {
        self.quota_trash_scan_checkpoints
            .lock()
            .get(&qroot)
            .and_then(|cp| cp.pending_hardlinks.get(&ino))
            .is_some_and(|g| g.verify_progress.is_some() || g.purge_progress.is_some())
    }

    #[doc(hidden)]
    pub fn has_in_flight_purge_checkpoint_for_test(&self, qroot: InodeId, ino: InodeId) -> bool {
        self.quota_trash_scan_checkpoints
            .lock()
            .get(&qroot)
            .and_then(|cp| cp.pending_hardlinks.get(&ino))
            .is_some_and(|g| g.purge_progress.is_some())
    }

    fn prev_trash_cursor_key(k: TrashCursorKey) -> Option<TrashCursorKey> {
        if k.1 > 0 {
            Some((k.0, k.1 - 1))
        } else if k.0 > 0 {
            Some((k.0 - 1, u64::MAX))
        } else {
            None
        }
    }

    fn wave_cursor_before_global_key(
        shard: zulufs_common::HomeShardId,
        global_key: (u64, u16, u64),
    ) -> Option<TrashCursorKey> {
        if shard.0 < global_key.1 {
            Some((global_key.0, u64::MAX))
        } else if shard.0 == global_key.1 {
            Self::prev_trash_cursor_key((global_key.0, global_key.2))
        } else {
            Self::prev_trash_cursor_key((global_key.0, 0))
        }
    }

    async fn alloc_persisted_saga_seq(
        &self,
        outbox_target: Option<zulufs_common::HomeShardId>,
    ) -> zulufs_common::Result<u64> {
        let cur_term = self.raft.metrics().borrow().current_term;
        {
            let mut st = self.saga_tracker.lock();
            if cur_term > 0 && st.reserved_term == cur_term && st.reserved_next < st.reserved_end {
                let seq47 = st.reserved_next & 0x0000_7FFF_FFFF_FFFF;
                st.reserved_next = st.reserved_next.saturating_add(1);
                if let Some(target) = outbox_target {
                    st.ever_allocated_outbox_saga = true;
                    st.in_flight_outbox_sagas.insert(seq47);
                    st.known_outbox_targets.insert(target);
                }
                return Ok(seq47);
            }
        }
        let _alloc_guard = self.saga_alloc_lock.lock().await;
        let term_now = self.raft.metrics().borrow().current_term;
        {
            let mut st = self.saga_tracker.lock();
            if term_now > 0 && st.reserved_term == term_now && st.reserved_next < st.reserved_end {
                let seq47 = st.reserved_next & 0x0000_7FFF_FFFF_FFFF;
                st.reserved_next = st.reserved_next.saturating_add(1);
                if let Some(target) = outbox_target {
                    st.ever_allocated_outbox_saga = true;
                    st.in_flight_outbox_sagas.insert(seq47);
                    st.known_outbox_targets.insert(target);
                }
                return Ok(seq47);
            }
        }
        let raw = self
            .propose_internal(NamespaceCmd::ReserveSagaSeqBatch { count: 256 })
            .await?;
        let (start, end): (u64, u64) = zulufs_common::decode_compact(&raw)?;
        let committed_term = self.raft.metrics().borrow().current_term;
        let mut st = self.saga_tracker.lock();
        let seq47 = start & 0x0000_7FFF_FFFF_FFFF;
        st.reserved_next = start.saturating_add(1);
        st.reserved_end = end;
        st.reserved_term = committed_term;
        if let Some(target) = outbox_target {
            st.ever_allocated_outbox_saga = true;
            st.in_flight_outbox_sagas.insert(seq47);
            st.known_outbox_targets.insert(target);
        }
        Ok(seq47)
    }

    async fn alloc_saga_id(&self) -> zulufs_common::Result<u64> {
        let seq47 = self.alloc_persisted_saga_seq(None).await?;
        // Reserve top bit of low-48 for coordinator-minted sagas so they never collide with
        // FSM `counters.next_outbox_op_id` (`R1 P0-5`).
        Ok(m5_enterprise::make_scoped_op_id(
            self.fsm.config().home_shard,
            (1u64 << 47) | seq47,
        ))
    }

    async fn begin_outbox_saga(
        &self,
        target_shard: zulufs_common::HomeShardId,
    ) -> zulufs_common::Result<(u64, SagaSeqGuard<'_>)> {
        let seq47 = self.alloc_persisted_saga_seq(Some(target_shard)).await?;
        let op_id =
            m5_enterprise::make_scoped_op_id(self.fsm.config().home_shard, (1u64 << 47) | seq47);
        Ok((
            op_id,
            SagaSeqGuard {
                tracker: &self.saga_tracker,
                seq47,
            },
        ))
    }

    async fn current_sender_ack_watermark(
        &self,
    ) -> zulufs_common::Result<zulufs_common::OutboxAckWatermark> {
        // Snapshot in-RAM saga state and persisted counters BEFORE scanning `b"ML/"` -> `b"U/"`
        // (opposite to the monotonic `in_flight -> ML/ -> U/ -> acked` lifecycle) so a concurrent
        // `ClearLinkIntent { stage_rollback_outbox: true }` commit can NEVER slip between scans!
        let counters = self.fsm.load_counters(self.kv.as_ref(), self.cfs).await?;
        let cur_term = self.raft.metrics().borrow().current_term;
        let mut acked_saga_seq = {
            let mut st = self.saga_tracker.lock();
            if cur_term > 0 && st.observed_term != cur_term {
                st.observed_term = cur_term;
                st.term_observed_at = Instant::now();
                let base = if st.reserved_term == cur_term && st.reserved_next > 0 {
                    // `ReserveSagaSeqBatch` already ran in `cur_term` before first watermark poll:
                    // recover the pre-batch base (`end - 256`).
                    st.reserved_end.saturating_sub(256).max(1)
                } else {
                    counters.next_saga_seq.max(1)
                };
                st.term_base_saga_seq = base;
            }
            let in_failover_grace =
                st.term_base_saga_seq > 1 && st.term_observed_at.elapsed() < SAGA_FAILOVER_GRACE;
            if in_failover_grace {
                0
            } else if let Some(&min_active) = st.in_flight_outbox_sagas.first() {
                min_active.saturating_sub(1)
            } else if st.reserved_term == cur_term && st.reserved_next > 0 {
                (st.reserved_next & 0x0000_7FFF_FFFF_FFFF).saturating_sub(1)
            } else {
                (counters.next_saga_seq & 0x0000_7FFF_FFFF_FFFF).saturating_sub(1)
            }
        };

        let self_shard = self.fsm.config().home_shard;
        let mut min_pending_seq: Option<u64> = None;
        let mut min_pending_link_saga_seq: Option<u64> = None;
        for (_k, v) in self
            .kv
            .scan_prefix(self.cfs.state_cf, PREFIX_LINK_INTENT)
            .await?
        {
            if let Ok(li) = zulufs_common::decode_compact::<LinkIntentRecord>(&v) {
                for op_id in [li.inc_op_id, li.dec_op_id] {
                    let (sh, is_saga, seq) = m5_enterprise::decode_scoped_op_id(op_id);
                    if sh == self_shard {
                        if is_saga {
                            min_pending_link_saga_seq =
                                Some(min_pending_link_saga_seq.map_or(seq, |m| m.min(seq)));
                        } else {
                            min_pending_seq = Some(min_pending_seq.map_or(seq, |m| m.min(seq)));
                        }
                    }
                }
            }
        }

        let pending_rows = self
            .kv
            .scan_prefix(self.cfs.state_cf, PREFIX_OUTBOX)
            .await?;
        for (k, v) in pending_rows {
            if k.len() == 10 {
                let op_id = u64::from_be_bytes(k[2..10].try_into().expect("8"));
                let (_sh, is_saga, seq) = m5_enterprise::decode_scoped_op_id(op_id);
                if is_saga {
                    min_pending_link_saga_seq =
                        Some(min_pending_link_saga_seq.map_or(seq, |m| m.min(seq)));
                } else {
                    min_pending_seq = Some(min_pending_seq.map_or(seq, |m| m.min(seq)));
                }
            }
            if let Ok(item) = schema::decode_persisted_outbox_item(&v)
                && let zulufs_common::CrossShardOutboxOp::RollbackIncrementNlink {
                    inc_op_id, ..
                } = item.op
            {
                let (inc_sh, inc_is_saga, inc_seq) = m5_enterprise::decode_scoped_op_id(inc_op_id);
                if inc_sh == self_shard {
                    if inc_is_saga {
                        min_pending_link_saga_seq =
                            Some(min_pending_link_saga_seq.map_or(inc_seq, |m| m.min(inc_seq)));
                    } else {
                        min_pending_seq = Some(min_pending_seq.map_or(inc_seq, |m| m.min(inc_seq)));
                    }
                }
            }
        }
        let allocated_outbox_max = counters.next_outbox_op_id.saturating_sub(1);
        let acked_outbox_seq = match min_pending_seq {
            Some(m) => m.saturating_sub(1).min(allocated_outbox_max),
            None => allocated_outbox_max,
        };
        if let Some(min_li_seq) = min_pending_link_saga_seq {
            acked_saga_seq = acked_saga_seq.min(min_li_seq.saturating_sub(1));
        }
        Ok(zulufs_common::OutboxAckWatermark {
            sender_shard: self_shard,
            acked_outbox_seq,
            acked_saga_seq,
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
        m.running_state.is_ok() && m.current_leader == Some(m.id)
    }

    pub(crate) fn not_leader_err(&self) -> ZulufsError {
        let m = self.raft.metrics().borrow().clone();
        let leader_id = m
            .running_state
            .is_ok()
            .then_some(m.current_leader)
            .flatten()
            .filter(|&lid| lid != m.id);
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

    #[inline]
    fn is_local_not_leader(&self, err: &ZulufsError) -> bool {
        matches!(
            err,
            ZulufsError::NotLeader { group_id, .. }
                if *group_id == namespace_group_id(self.fsm.config().home_shard)
        )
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

    pub(crate) async fn propose_quota_aware(
        &self,
        cmd: NamespaceCmd,
    ) -> zulufs_common::Result<Vec<u8>> {
        let target_bound = match &cmd {
            NamespaceCmd::ReportSessionState { reported_sizes, .. } => {
                reported_sizes.len().max(1).saturating_add(1)
            }
            NamespaceCmd::Rename(_)
            | NamespaceCmd::RenameChecked { .. }
            | NamespaceCmd::SealAndAtomicRename(_)
            | NamespaceCmd::SealAndAtomicRenameChecked { .. } => 2,
            _ => 1,
        };
        let max_total_attempts = 8usize.saturating_mul(target_bound).min(4096);
        let mut grant_attempts_by_root: HashMap<InodeId, u8> = HashMap::new();
        let mut home_reclaim_by_root: HashMap<InodeId, u8> = HashMap::new();
        self.topup_chunk_reservation_headroom(&cmd).await;
        for _attempt in 0..max_total_attempts {
            match self.propose_internal(cmd.clone()).await {
                Ok(bytes) => return Ok(bytes),
                Err(ZulufsError::QuotaExceeded(msg)) => {
                    if let Some((qroot, def_b, def_i, pref_b)) =
                        m5_enterprise::parse_quota_grant_needed(&msg)
                    {
                        let tries = grant_attempts_by_root.entry(qroot).or_insert(0);
                        if *tries >= 8 {
                            break;
                        }
                        *tries += 1;
                        self.acquire_remote_quota_grant(qroot, def_b, def_i, pref_b, &cmd)
                            .await?;
                        continue;
                    }
                    if let Some((qroot, need_b, need_i)) =
                        m5_enterprise::parse_home_quota_exceeded(&msg)
                    {
                        let tries = home_reclaim_by_root.entry(qroot).or_insert(0);
                        if *tries < 8 {
                            *tries += 1;
                            if self
                                .reclaim_home_quota_headroom(qroot, need_b, need_i)
                                .await?
                            {
                                continue;
                            }
                        }
                    }
                    return Err(ZulufsError::QuotaExceeded(msg));
                }
                Err(other) => return Err(other),
            }
        }
        Err(ZulufsError::QuotaExceeded(
            "exceeded quota grant acquisition retries".into(),
        ))
    }

    pub async fn bootstrap_root(&self) -> zulufs_common::Result<()> {
        let _ = self.propose_internal(NamespaceCmd::BootstrapRoot).await?;
        Ok(())
    }

    pub async fn mkdir(&self, req: MkdirReq) -> zulufs_common::Result<InodeAttrResp> {
        let raw = self.propose_quota_aware(NamespaceCmd::Mkdir(req)).await?;
        zulufs_common::decode_compact(&raw)
    }

    pub async fn create(&self, req: CreateReq) -> zulufs_common::Result<OpenFileResp> {
        let sess_id = req.session_id;
        let raw = self.propose_quota_aware(NamespaceCmd::Create(req)).await?;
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
            let raw = match self
                .propose_quota_aware(NamespaceCmd::OpenRead {
                    inode_id: req.inode_id,
                    session_id: req.session_id,
                    handle_id: req.handle_id,
                    callback_endpoint: req.callback_endpoint.clone(),
                    flushed_barrier,
                    mark_over_quota_pending_trim: false,
                })
                .await
            {
                Ok(bytes) => bytes,
                Err(err)
                    if flushed_barrier.is_some()
                        && !matches!(
                            err,
                            ZulufsError::ClientLeaseExpired { .. } | ZulufsError::EntryNotFound(_)
                        )
                        && !self.is_local_not_leader(&err) =>
                {
                    // Innocent reader open (`O_RDONLY`) must succeed at committed `attr.size`
                    // (`0` overdraft) even if the dirty writer exceeded quota or a remote quota
                    // root shard is unreachable, marking `crashed_writer_pending_trim` for
                    // uncharged flushed tail chunks!
                    self.propose_internal(NamespaceCmd::OpenRead {
                        inode_id: req.inode_id,
                        session_id: req.session_id,
                        handle_id: req.handle_id,
                        callback_endpoint: req.callback_endpoint,
                        flushed_barrier: None,
                        mark_over_quota_pending_trim: true,
                    })
                    .await?
                }
                Err(e) => return Err(e),
            };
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
        let mut mark_over_quota_pending_trim = false;
        let mut forced_cap_freeze = false;
        for _attempt in 0..8 {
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

            let need_freeze = std::mem::take(&mut forced_cap_freeze)
                || (req.trunc
                    && self
                        .fsm
                        .load_inode(self.kv.as_ref(), self.cfs, req.inode_id)
                        .await?
                        .is_some_and(|a| {
                            a.quota_root_ino.is_some()
                                && (a.size > 0 || a.alloc_map.reserved_upper_bound() > 0)
                        }));
            let _stripe_guard = if need_freeze {
                Some(
                    self.write_cap_freeze_stripes[(req.inode_id.as_raw() as usize) & 63]
                        .lock()
                        .await,
                )
            } else {
                None
            };
            let frozen = if need_freeze {
                match self.freeze_and_revoke_inodes(&[req.inode_id], 30_000).await {
                    Ok(f) => f,
                    Err(e) => {
                        self.finish_revoked_buffer_on_error(
                            req.inode_id,
                            revoked_holder,
                            revoked_flushed,
                        )
                        .await;
                        return Err(e);
                    }
                }
            } else {
                Vec::new()
            };

            match self
                .propose_quota_aware(NamespaceCmd::OpenWrite {
                    inode_id: req.inode_id,
                    session_id: req.session_id,
                    handle_id: req.handle_id,
                    trunc: req.trunc,
                    callback_endpoint: req.callback_endpoint.clone(),
                    expected_size: req.expected_size,
                    revoked_flushed,
                    revoked_holder,
                    mark_over_quota_pending_trim,
                })
                .await
            {
                Ok(raw) => {
                    self.unfreeze_inodes_if_still_frozen(&frozen).await;
                    drop(_stripe_guard);
                    {
                        let _op_guard = self.lease_op_lock.lock().await;
                        let post_ms = self.leases.lock().now_mono_ms();
                        self.touch_session_lease(req.session_id, post_ms.max(now_ms));
                    }
                    return zulufs_common::decode_compact(&raw);
                }
                Err(ZulufsError::StaleHandle(ref msg))
                    if msg.starts_with("WRITE_CAP_REVOKE_REQUIRED:") =>
                {
                    self.unfreeze_inodes_if_still_frozen(&frozen).await;
                    forced_cap_freeze = true;
                    continue;
                }
                Err(ZulufsError::QuotaExceeded(_)) if !req.trunc && revoked_flushed.is_some() => {
                    self.unfreeze_inodes_if_still_frozen(&frozen).await;
                    // Existing file `OpenWrite(!trunc)` must succeed at committed `attr.size`
                    // (`0` overdraft), clear `WriteBufferMode::Revoking`, and schedule tail-chunk
                    // trim on final writer close!
                    revoked_flushed = None;
                    mark_over_quota_pending_trim = true;
                    continue;
                }
                Err(ZulufsError::LockConflict(msg))
                    if msg.starts_with("BUFFER_REVOKE_REQUIRED:") =>
                {
                    self.unfreeze_inodes_if_still_frozen(&frozen).await;
                    drop(_stripe_guard);
                    if let Some(sid_str) = msg.strip_prefix("BUFFER_REVOKE_REQUIRED:")
                        && let Ok(holder_session) = sid_str.parse::<u64>()
                    {
                        if let Err(e) = self
                            .propose_internal(NamespaceCmd::BeginBufferRevoke {
                                inode_id: req.inode_id,
                                holder_session,
                            })
                            .await
                        {
                            self.finish_revoked_buffer_on_error(
                                req.inode_id,
                                revoked_holder,
                                revoked_flushed,
                            )
                            .await;
                            return Err(e);
                        }
                        match self
                            .flush_or_expire_holder(req.inode_id, holder_session, true)
                            .await
                        {
                            Ok(flushed) => {
                                revoked_flushed = flushed;
                                revoked_holder = Some(holder_session);
                                continue;
                            }
                            Err(e) => {
                                self.finish_revoked_buffer_on_error(
                                    req.inode_id,
                                    Some(holder_session),
                                    None,
                                )
                                .await;
                                return Err(e);
                            }
                        }
                    }
                    self.finish_revoked_buffer_on_error(
                        req.inode_id,
                        revoked_holder,
                        revoked_flushed,
                    )
                    .await;
                    return Err(ZulufsError::LockConflict(msg));
                }
                Err(e) => {
                    self.unfreeze_inodes_if_still_frozen(&frozen).await;
                    self.finish_revoked_buffer_on_error(
                        req.inode_id,
                        revoked_holder,
                        revoked_flushed,
                    )
                    .await;
                    return Err(e);
                }
            }
        }
        self.finish_revoked_buffer_on_error(req.inode_id, revoked_holder, revoked_flushed)
            .await;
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
            match tokio::time::timeout(
                Duration::from_millis(500),
                self.transport.call_rpc(&ep, hdr, Bytes::from(payload)),
            )
            .await
            .unwrap_or_else(|_| Err(ZulufsError::TransportClosed("callback timeout".into())))
            {
                Ok(resp_bytes) => {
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
                Err(
                    ZulufsError::QuotaExceeded(_)
                    | ZulufsError::NoSpaceHard { .. }
                    | ZulufsError::NoSpaceSoftWatermark { .. },
                ) => {
                    // Holder is alive, already downgraded `DirectUnbuffered` when `revoke == true`,
                    // and flushed 0 bytes beyond committed `attr.size` because chunk reservation
                    // hit EDQUOT/ENOSPC.
                    return Ok(None);
                }
                Err(_) => {}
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
                if self.expire_client_session_safely(holder_session).await? {
                    return Ok(None);
                }
                continue;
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
                match tokio::time::timeout(
                    Duration::from_millis(250),
                    self.transport.call_rpc(&ep, hdr, Bytes::from(payload)),
                )
                .await
                .unwrap_or_else(|_| Err(ZulufsError::TransportClosed("callback timeout".into())))
                {
                    Ok(resp_bytes) => {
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
                    Err(
                        ZulufsError::QuotaExceeded(_)
                        | ZulufsError::NoSpaceHard { .. }
                        | ZulufsError::NoSpaceSoftWatermark { .. },
                    ) => {
                        return Ok(None);
                    }
                    Err(_) => {}
                }
            }
        }
    }

    async fn inode_needs_write_cap_revoke_on_writer_exit(
        &self,
        ino: InodeId,
    ) -> zulufs_common::Result<bool> {
        if m5_enterprise::load_inode_quota_reserved_bytes(self.kv.as_ref(), self.cfs, ino).await?
            > 0
        {
            return Ok(true);
        }
        let Some(attr) = self.fsm.load_inode(self.kv.as_ref(), self.cfs, ino).await? else {
            return Ok(false);
        };
        if attr.nlink == 0 {
            return Ok(true);
        }
        let kept = attr.size.div_ceil(CHUNK_SIZE_BYTES as u64) as u32;
        let has_over = match &attr.alloc_map {
            zulufs_common::ChunkAllocMap::Dense { chunk_count } => *chunk_count > kept,
            zulufs_common::ChunkAllocMap::Sparse(bm) => bm.max().is_some_and(|m| m >= kept),
        };
        Ok(has_over)
    }

    pub(crate) async fn lock_write_cap_freeze_stripes<'a>(
        &'a self,
        inodes: &[InodeId],
    ) -> (
        std::collections::BTreeSet<usize>,
        Vec<tokio::sync::MutexGuard<'a, ()>>,
    ) {
        let indices: std::collections::BTreeSet<usize> = inodes
            .iter()
            .map(|ino| (ino.as_raw() as usize) & 63)
            .collect();
        let mut guards = Vec::with_capacity(indices.len());
        for &idx in &indices {
            guards.push(self.write_cap_freeze_stripes[idx].lock().await);
        }
        (indices, guards)
    }

    async fn freeze_and_revoke_inodes(
        &self,
        inodes: &[InodeId],
        ttl_ms: u64,
    ) -> zulufs_common::Result<Vec<(InodeId, u64)>> {
        let mut frozen = Vec::with_capacity(inodes.len());
        for &ino in inodes {
            let freeze_until_ms = now_wall_ms().saturating_add(ttl_ms);
            let raw_gen = match self
                .propose_internal(NamespaceCmd::FreezeInodeWriteCap {
                    inode_id: ino,
                    freeze_until_ms,
                })
                .await
            {
                Ok(raw) => raw,
                Err(err) => {
                    self.unfreeze_inodes_if_still_frozen(&frozen).await;
                    return Err(err);
                }
            };
            let new_gen: u64 = match zulufs_common::decode_compact(&raw_gen) {
                Ok(g) => g,
                Err(err) => {
                    self.unfreeze_inodes_if_still_frozen(&frozen).await;
                    return Err(err);
                }
            };
            frozen.push((ino, freeze_until_ms));
            if let Err(err) = self
                .push_storage_write_cap_revoke(Some((ino, new_gen)), None, true)
                .await
            {
                self.unfreeze_inodes_if_still_frozen(&frozen).await;
                return Err(err);
            }
        }
        Ok(frozen)
    }

    async fn unfreeze_inodes_if_still_frozen(&self, frozen: &[(InodeId, u64)]) {
        for &(ino, our_exp) in frozen {
            self.unfreeze_if_still_frozen(Some((ino, our_exp))).await;
        }
    }

    async fn session_inode_needs_freeze_on_expire(
        &self,
        session_id: u64,
        ino: InodeId,
    ) -> zulufs_common::Result<bool> {
        let open_st = self
            .fsm
            .load_open_state(self.kv.as_ref(), self.cfs, ino)
            .await?;
        if open_st.writer_handles.contains_key(&session_id) {
            return Ok(true);
        }
        let cur_qr =
            m5_enterprise::load_inode_quota_reserved_bytes(self.kv.as_ref(), self.cfs, ino).await?;
        if cur_qr == 0 {
            return Ok(false);
        }
        Ok(self
            .fsm
            .load_inode(self.kv.as_ref(), self.cfs, ino)
            .await?
            .is_some_and(|attr| attr.nlink == 0))
    }

    /// Freezes and fail-closed revokes active writer capabilities (and unlinked quota orphans)
    /// for `session_id` under ascending `write_cap_freeze_stripes` BEFORE acquiring
    /// `lease_op_lock` and committing `ExpireClientSession`, ensuring no reservation is refunded
    /// or chunk deleted while a stale `WriteCapToken` remains accepted on storage.
    async fn expire_client_session_safely(&self, session_id: u64) -> zulufs_common::Result<bool> {
        let mut staged_freeze_exp: std::collections::BTreeMap<InodeId, u64> =
            std::collections::BTreeMap::new();
        let mut revoked_inodes: std::collections::BTreeMap<InodeId, (u64, u64)> =
            std::collections::BTreeMap::new();
        let res: zulufs_common::Result<bool> = async {
            for _attempt in 0..4u8 {
                let now_ms = self.ensure_linearizable_leader().await?;
                let still_expired = {
                    let leases = self.leases.lock();
                    leases
                        .expiries_ms
                        .get(&session_id)
                        .is_none_or(|&exp| now_ms >= exp)
                };
                if !still_expired {
                    return Ok(false);
                }
                let sess = self
                    .fsm
                    .load_session(self.kv.as_ref(), self.cfs, session_id)
                    .await?;
                let mut candidates = Vec::new();
                for &ino in &sess.open_inodes {
                    if self
                        .session_inode_needs_freeze_on_expire(session_id, ino)
                        .await?
                    {
                        candidates.push(ino);
                    }
                }
                // Lock ordering invariant: acquire `write_cap_freeze_stripes` strictly BEFORE `lease_op_lock`.
                let (locked_stripes, _stripe_guards) =
                    self.lock_write_cap_freeze_stripes(&candidates).await;
                let wall_now = now_wall_ms();
                let mut to_revoke = Vec::new();
                for ino in candidates {
                    if !self
                        .session_inode_needs_freeze_on_expire(session_id, ino)
                        .await?
                    {
                        continue;
                    }
                    let freeze_active = match revoked_inodes.get(&ino).copied() {
                        Some((rev_gen, exp)) if wall_now.saturating_add(2_000) < exp => {
                            let cur_exp = m5_enterprise::load_inode_write_cap_freeze(
                                self.kv.as_ref(),
                                self.cfs,
                                ino,
                            )
                            .await?;
                            let cur_gen = m5_enterprise::load_inode_write_cap_gen(
                                self.kv.as_ref(),
                                self.cfs,
                                ino,
                            )
                            .await?;
                            cur_exp == Some(exp) && cur_gen == rev_gen
                        }
                        _ => false,
                    };
                    if !freeze_active {
                        to_revoke.push(ino);
                    }
                }
                for ino in to_revoke {
                    let freeze_until_ms = now_wall_ms().saturating_add(30_000);
                    let raw_gen = self
                        .propose_internal(NamespaceCmd::FreezeInodeWriteCap {
                            inode_id: ino,
                            freeze_until_ms,
                        })
                        .await?;
                    let new_gen: u64 = zulufs_common::decode_compact(&raw_gen)?;
                    staged_freeze_exp.insert(ino, freeze_until_ms);
                    self.push_storage_write_cap_revoke(Some((ino, new_gen)), None, true)
                        .await?;
                    revoked_inodes.insert(ino, (new_gen, freeze_until_ms));
                }

                // Re-check expiry, writer set, and KV freeze/gen invariants under `lease_op_lock`.
                let mut need_retry = false;
                let commit_res = {
                    let _op_guard = self.lease_op_lock.lock().await;
                    let locked_now_ms = self.ensure_linearizable_leader().await?;
                    let locked_expired = {
                        let leases = self.leases.lock();
                        leases
                            .expiries_ms
                            .get(&session_id)
                            .is_none_or(|&exp| locked_now_ms >= exp)
                    };
                    if !locked_expired {
                        return Ok(false);
                    }
                    let locked_sess = self
                        .fsm
                        .load_session(self.kv.as_ref(), self.cfs, session_id)
                        .await?;
                    let locked_wall = now_wall_ms();
                    for &ino in &locked_sess.open_inodes {
                        if !self
                            .session_inode_needs_freeze_on_expire(session_id, ino)
                            .await?
                        {
                            continue;
                        }
                        let stripe_idx = (ino.as_raw() as usize) & 63;
                        if !locked_stripes.contains(&stripe_idx) {
                            need_retry = true;
                            break;
                        }
                        let Some(&(rev_gen, _)) = revoked_inodes.get(&ino) else {
                            need_retry = true;
                            break;
                        };
                        let cur_exp = m5_enterprise::load_inode_write_cap_freeze(
                            self.kv.as_ref(),
                            self.cfs,
                            ino,
                        )
                        .await?;
                        let cur_gen = m5_enterprise::load_inode_write_cap_gen(
                            self.kv.as_ref(),
                            self.cfs,
                            ino,
                        )
                        .await?;
                        if !cur_exp.is_some_and(|exp| locked_wall.saturating_add(1_000) < exp)
                            || cur_gen != rev_gen
                        {
                            need_retry = true;
                            break;
                        }
                    }
                    if need_retry {
                        None
                    } else {
                        match self
                            .propose_internal(NamespaceCmd::ExpireClientSession { session_id })
                            .await
                        {
                            Ok(_) => {
                                let mut leases = self.leases.lock();
                                if leases
                                    .expiries_ms
                                    .get(&session_id)
                                    .is_some_and(|&exp| exp <= locked_now_ms)
                                {
                                    leases.expiries_ms.remove(&session_id);
                                }
                                Some(true)
                            }
                            Err(ZulufsError::StaleHandle(ref msg))
                                if msg.starts_with("WRITE_CAP_REVOKE_REQUIRED:") =>
                            {
                                revoked_inodes.clear();
                                None
                            }
                            Err(e) => return Err(e),
                        }
                    }
                };
                if let Some(done) = commit_res {
                    return Ok(done);
                }
            }
            Err(ZulufsError::Busy(
                "session expiry write-capability revocation contended; retry".into(),
            ))
        }
        .await;

        if !staged_freeze_exp.is_empty() {
            let inodes: Vec<InodeId> = staged_freeze_exp.keys().copied().collect();
            let (_indices, _guards) = self.lock_write_cap_freeze_stripes(&inodes).await;
            for (ino, our_exp) in staged_freeze_exp {
                let cur_exp =
                    m5_enterprise::load_inode_write_cap_freeze(self.kv.as_ref(), self.cfs, ino)
                        .await
                        .ok()
                        .flatten();
                if cur_exp == Some(our_exp) {
                    let _ = self
                        .propose_internal(NamespaceCmd::UnfreezeInodeWriteCap { inode_id: ino })
                        .await;
                }
            }
        }
        res
    }

    async fn finish_revoked_buffer_on_error(
        &self,
        inode_id: InodeId,
        revoked_holder: Option<u64>,
        revoked_flushed: Option<(u64, u32)>,
    ) {
        let Some(holder_session) = revoked_holder else {
            return;
        };
        if self
            .propose_quota_aware(NamespaceCmd::FinishBufferRevoke {
                inode_id,
                holder_session,
                revoked_flushed,
                skip_over_quota: false,
            })
            .await
            .is_err()
        {
            let _ = self
                .propose_internal(NamespaceCmd::FinishBufferRevoke {
                    inode_id,
                    holder_session,
                    revoked_flushed,
                    skip_over_quota: true,
                })
                .await;
        }
    }

    async fn freeze_and_revoke_before_close_if_reserved(
        &self,
        ino: InodeId,
        forced: bool,
    ) -> zulufs_common::Result<Option<(InodeId, u64)>> {
        if !forced
            && !self
                .inode_needs_write_cap_revoke_on_writer_exit(ino)
                .await?
        {
            return Ok(None);
        }
        let freeze_until_ms = now_wall_ms().saturating_add(30_000);
        let raw_gen = self
            .propose_internal(NamespaceCmd::FreezeInodeWriteCap {
                inode_id: ino,
                freeze_until_ms,
            })
            .await?;
        let new_gen: u64 = zulufs_common::decode_compact(&raw_gen)?;
        if let Err(err) = self
            .push_storage_write_cap_revoke(Some((ino, new_gen)), None, true)
            .await
        {
            let _ = self
                .propose_internal(NamespaceCmd::UnfreezeInodeWriteCap { inode_id: ino })
                .await;
            return Err(err);
        }
        Ok(Some((ino, freeze_until_ms)))
    }

    pub(crate) async fn unfreeze_if_still_frozen(&self, frozen: Option<(InodeId, u64)>) {
        if let Some((ino, our_exp)) = frozen
            && m5_enterprise::load_inode_write_cap_freeze(self.kv.as_ref(), self.cfs, ino)
                .await
                .ok()
                .flatten()
                == Some(our_exp)
        {
            let _ = self
                .propose_internal(NamespaceCmd::UnfreezeInodeWriteCap { inode_id: ino })
                .await;
        }
    }

    pub async fn close_file(&self, req: CloseFileReq) -> zulufs_common::Result<()> {
        let sess_id = req.session_id;
        let ino = req.inode_id;
        let mut forced_freeze = false;
        let mut close_res: Option<zulufs_common::Result<()>> = None;
        for _attempt in 0..4u8 {
            let forced = std::mem::take(&mut forced_freeze);
            let _stripe_guard = if req.write || forced {
                Some(
                    self.write_cap_freeze_stripes[(ino.as_raw() as usize) & 63]
                        .lock()
                        .await,
                )
            } else {
                None
            };
            let frozen = if req.write || forced {
                self.freeze_and_revoke_before_close_if_reserved(ino, forced)
                    .await?
            } else {
                None
            };
            match self
                .propose_quota_aware(NamespaceCmd::CloseFile {
                    req: req.clone(),
                    mark_pending_trim: false,
                })
                .await
            {
                Ok(_) => {
                    self.unfreeze_if_still_frozen(frozen).await;
                    close_res = Some(Ok(()));
                    break;
                }
                Err(ZulufsError::StaleHandle(ref msg))
                    if msg.starts_with("WRITE_CAP_REVOKE_REQUIRED:") =>
                {
                    self.unfreeze_if_still_frozen(frozen).await;
                    forced_freeze = true;
                }
                Err(err)
                    if req.write
                        && req.final_size.is_some()
                        && !matches!(err, ZulufsError::ClientLeaseExpired { .. })
                        && !self.is_local_not_leader(&err) =>
                {
                    // POSIX/FUSE `close(2)` is single-shot even when returning `EDQUOT` or encountering
                    // a remote quota-root shard outage: close the writer handle at committed `attr.size`,
                    // retire any `nlink == 0` `OrphanInode` to `GraveyardInode`, mark
                    // `crashed_writer_pending_trim` for uncharged tail chunks, refresh the active
                    // session lease, and return `Err(err)`!
                    let fallback_res = self
                        .propose_internal(NamespaceCmd::CloseFile {
                            req: CloseFileReq {
                                final_size: None,
                                ..req.clone()
                            },
                            mark_pending_trim: true,
                        })
                        .await;
                    match fallback_res {
                        Ok(_) => {
                            self.unfreeze_if_still_frozen(frozen).await;
                            close_res = Some(Err(err));
                            break;
                        }
                        Err(ZulufsError::StaleHandle(ref msg))
                            if msg.starts_with("WRITE_CAP_REVOKE_REQUIRED:") =>
                        {
                            self.unfreeze_if_still_frozen(frozen).await;
                            forced_freeze = true;
                        }
                        Err(e2) => {
                            self.unfreeze_if_still_frozen(frozen).await;
                            return Err(e2);
                        }
                    }
                }
                Err(e) => {
                    self.unfreeze_if_still_frozen(frozen).await;
                    return Err(e);
                }
            }
        }
        let close_res = close_res.ok_or_else(|| {
            ZulufsError::Busy("close write-capability revocation contended; retry".into())
        })?;
        {
            let _op_guard = self.lease_op_lock.lock().await;
            let now_ms = self.ensure_term_seeded().await?;
            self.refresh_existing_session_lease(sess_id, now_ms);
        }
        close_res
    }

    /// Closes a writer handle whose client flush failed ambiguously, forcing
    /// `crashed_writer_pending_trim = true` so unreported allocated chunks are scheduled for
    /// `cutoff_seq`-fenced tail deletion before `alloc_map` is trimmed (`0x033D`).
    pub async fn close_file_pending_trim(&self, req: CloseFileReq) -> zulufs_common::Result<()> {
        let sess_id = req.session_id;
        let ino = req.inode_id;
        let mut forced_freeze = false;
        let mut committed = false;
        for _attempt in 0..4u8 {
            let forced = std::mem::take(&mut forced_freeze);
            let _stripe_guard = if req.write || forced {
                Some(
                    self.write_cap_freeze_stripes[(ino.as_raw() as usize) & 63]
                        .lock()
                        .await,
                )
            } else {
                None
            };
            let frozen = if req.write || forced {
                self.freeze_and_revoke_before_close_if_reserved(ino, forced)
                    .await?
            } else {
                None
            };
            match self
                .propose_internal(NamespaceCmd::CloseFile {
                    req: CloseFileReq {
                        final_size: None,
                        ..req.clone()
                    },
                    mark_pending_trim: true,
                })
                .await
            {
                Ok(_) => {
                    self.unfreeze_if_still_frozen(frozen).await;
                    committed = true;
                    break;
                }
                Err(ZulufsError::StaleHandle(ref msg))
                    if msg.starts_with("WRITE_CAP_REVOKE_REQUIRED:") =>
                {
                    self.unfreeze_if_still_frozen(frozen).await;
                    forced_freeze = true;
                }
                Err(err) => {
                    self.unfreeze_if_still_frozen(frozen).await;
                    return Err(err);
                }
            }
        }
        if !committed {
            return Err(ZulufsError::Busy(
                "close write-capability revocation contended; retry".into(),
            ));
        }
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
        let parent_dir_partition_epoch = dm
            .as_ref()
            .map_or(1, |d| d.shard_max_partition_epoch(self_shard));
        let global_max_epoch = dm.as_ref().map_or(1, |d| d.max_partition_epoch());
        if let Some(ref d) = dm {
            if let Some((i_start, i_end)) = d.installing_subrange
                && h16 >= i_start
                && h16 <= i_end
            {
                return Err(ZulufsError::StaleDirPartitionEpoch {
                    expected: global_max_epoch.saturating_add(1),
                    actual: 0,
                });
            }
            if !d
                .partitions
                .iter()
                .any(|p| p.owner_shard == self_shard && p.contains(h16))
            {
                return Err(ZulufsError::StaleDirPartitionEpoch {
                    expected: global_max_epoch,
                    actual: 0,
                });
            }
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
            match self
                .call_remote_shard::<_, GetattrResp>(
                    entry.inode_id.home_shard(),
                    RpcOpCode::NsGetattr,
                    false,
                    &GetattrReq {
                        inode_id: entry.inode_id,
                    },
                )
                .await
            {
                Ok(ga) => Some(ga.attr),
                Err(ZulufsError::EntryNotFound(ref msg))
                    if !Self::is_shard_routing_not_found(msg) =>
                {
                    None
                }
                Err(other) => return Err(other),
            }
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
        if let Some(sz) = req.size {
            m5_enterprise::validate_file_size_limit(sz)?;
        }
        let prev_cap_gen = if req.size.is_some() {
            m5_enterprise::load_inode_write_cap_gen(self.kv.as_ref(), self.cfs, req.inode_id)
                .await
                .unwrap_or(0)
        } else {
            0
        };
        let (mut revoked_flushed, mut revoked_holder) = if req.size.is_some() {
            self.revoke_active_buffer_holder(req.inode_id).await?
        } else {
            (None, None)
        };
        let mut forced_cap_freeze = false;
        for _attempt in 0..8 {
            let need_freeze = std::mem::take(&mut forced_cap_freeze)
                || if let Some(sz) = req.size {
                    let cur_qr = m5_enterprise::load_inode_quota_reserved_bytes(
                        self.kv.as_ref(),
                        self.cfs,
                        req.inode_id,
                    )
                    .await
                    .unwrap_or(0);
                    self.fsm
                        .load_inode(self.kv.as_ref(), self.cfs, req.inode_id)
                        .await?
                        .is_some_and(|a| a.quota_root_ino.is_some() && (sz < a.size || cur_qr > 0))
                } else {
                    false
                };
            let _stripe_guard = if need_freeze {
                Some(
                    self.write_cap_freeze_stripes[(req.inode_id.as_raw() as usize) & 63]
                        .lock()
                        .await,
                )
            } else {
                None
            };
            let frozen = if need_freeze {
                match self.freeze_and_revoke_inodes(&[req.inode_id], 30_000).await {
                    Ok(f) => f,
                    Err(e) => {
                        self.finish_revoked_buffer_on_error(
                            req.inode_id,
                            revoked_holder,
                            revoked_flushed,
                        )
                        .await;
                        return Err(e);
                    }
                }
            } else {
                Vec::new()
            };
            match self
                .propose_quota_aware(NamespaceCmd::Setattr {
                    req: req.clone(),
                    revoked_flushed,
                    revoked_holder,
                })
                .await
            {
                Ok(raw) => {
                    self.unfreeze_inodes_if_still_frozen(&frozen).await;
                    drop(_stripe_guard);
                    let attr: InodeAttr = zulufs_common::decode_compact(&raw)?;
                    if req.size.is_some()
                        && frozen.is_empty()
                        && let Ok(new_gen) = m5_enterprise::load_inode_write_cap_gen(
                            self.kv.as_ref(),
                            self.cfs,
                            req.inode_id,
                        )
                        .await
                        && new_gen > prev_cap_gen
                    {
                        let _ = self
                            .push_storage_write_cap_revoke(
                                Some((req.inode_id, new_gen)),
                                None,
                                false,
                            )
                            .await;
                    }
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
                Err(ZulufsError::StaleHandle(ref msg))
                    if msg.starts_with("WRITE_CAP_REVOKE_REQUIRED:") =>
                {
                    self.unfreeze_inodes_if_still_frozen(&frozen).await;
                    forced_cap_freeze = true;
                }
                Err(ZulufsError::LockConflict(msg)) => {
                    self.unfreeze_inodes_if_still_frozen(&frozen).await;
                    drop(_stripe_guard);
                    if let Some(rest) = msg.strip_prefix("BUFFER_REVOKE_REQUIRED:")
                        && let Ok(holder_session) = rest.parse::<u64>()
                    {
                        if let Err(e) = self
                            .propose_internal(NamespaceCmd::BeginBufferRevoke {
                                inode_id: req.inode_id,
                                holder_session,
                            })
                            .await
                        {
                            self.finish_revoked_buffer_on_error(
                                req.inode_id,
                                revoked_holder,
                                revoked_flushed,
                            )
                            .await;
                            return Err(e);
                        }
                        match self
                            .flush_or_expire_holder(req.inode_id, holder_session, true)
                            .await
                        {
                            Ok(flushed) => {
                                revoked_flushed = flushed;
                                revoked_holder = Some(holder_session);
                                continue;
                            }
                            Err(e) => {
                                self.finish_revoked_buffer_on_error(
                                    req.inode_id,
                                    Some(holder_session),
                                    None,
                                )
                                .await;
                                return Err(e);
                            }
                        }
                    }
                    self.finish_revoked_buffer_on_error(
                        req.inode_id,
                        revoked_holder,
                        revoked_flushed,
                    )
                    .await;
                    return Err(ZulufsError::LockConflict(msg));
                }
                Err(e) => {
                    self.unfreeze_inodes_if_still_frozen(&frozen).await;
                    self.finish_revoked_buffer_on_error(
                        req.inode_id,
                        revoked_holder,
                        revoked_flushed,
                    )
                    .await;
                    return Err(e);
                }
            }
        }
        self.finish_revoked_buffer_on_error(req.inode_id, revoked_holder, revoked_flushed)
            .await;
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
        self.ensure_local_resource_shard("get_dir_owner_mode", req.dir_ino.home_shard())?;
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
        frozen_shards: &[(zulufs_common::HomeShardId, u64)],
    ) {
        let self_shard = self.fsm.config().home_shard;
        for &(fsh, until_ms) in frozen_shards {
            let un = zulufs_common::UnfreezePartitionReq {
                dir_ino,
                expected_frozen_until_ms: Some(until_ms),
            };
            if fsh == self_shard {
                let _ = self.unfreeze_partition(un).await;
            } else {
                let _: zulufs_common::Result<()> = self
                    .call_remote_shard(fsh, RpcOpCode::NsUnfreezePartition, true, &un)
                    .await;
            }
        }
    }

    async fn propose_unlink_with_cap_revocation(
        &self,
        parent: InodeId,
        name: &str,
        trash_retention_ms: u64,
        cmd: NamespaceCmd,
    ) -> zulufs_common::Result<()> {
        if trash_retention_ms > 0 {
            let _ = self.propose_internal(cmd).await?;
            return Ok(());
        }
        let self_shard = self.fsm.config().home_shard;
        let h16 = dir_name_hash16(name.as_bytes());
        let mut forced_ino: Option<InodeId> = None;
        for _attempt in 0..4u8 {
            let mut frozen_ino: Option<(InodeId, u64)> = None;
            let cand_ino = if let Some(ino) = forced_ino.take() {
                Some(ino)
            } else if let Ok(Some(entry)) = self
                .kv
                .get_dentry(self.cfs.dir_cf, parent, h16, name.as_bytes())
                .await
                && entry.file_type == FileType::Regular
                && entry.inode_id.home_shard() == self_shard
                && let Ok(Some(attr)) = self
                    .fsm
                    .load_inode(self.kv.as_ref(), self.cfs, entry.inode_id)
                    .await
                && attr.nlink <= 1
                && attr.quota_root_ino.is_some()
            {
                Some(entry.inode_id)
            } else {
                None
            };
            let _stripe_guard = if let Some(ino) = cand_ino {
                Some(
                    self.write_cap_freeze_stripes[(ino.as_raw() as usize) & 63]
                        .lock()
                        .await,
                )
            } else {
                None
            };
            if let Some(ino) = cand_ino {
                let freeze_until_ms = now_wall_ms().saturating_add(30_000);
                let raw_gen = self
                    .propose_internal(NamespaceCmd::FreezeInodeWriteCap {
                        inode_id: ino,
                        freeze_until_ms,
                    })
                    .await?;
                let new_gen: u64 = zulufs_common::decode_compact(&raw_gen)?;
                frozen_ino = Some((ino, freeze_until_ms));
                if let Err(err) = self
                    .push_storage_write_cap_revoke(Some((ino, new_gen)), None, true)
                    .await
                {
                    self.unfreeze_if_still_frozen(frozen_ino).await;
                    return Err(err);
                }
            }
            match self.propose_internal(cmd.clone()).await {
                Ok(_) => {
                    self.unfreeze_if_still_frozen(frozen_ino).await;
                    return Ok(());
                }
                Err(ZulufsError::StaleHandle(ref msg))
                    if msg.starts_with("WRITE_CAP_REVOKE_REQUIRED:") =>
                {
                    self.unfreeze_if_still_frozen(frozen_ino).await;
                    if let Some(raw_id) = msg
                        .strip_prefix("WRITE_CAP_REVOKE_REQUIRED:")
                        .and_then(|s| s.parse::<u64>().ok())
                    {
                        forced_ino = Some(InodeId::from_raw(raw_id));
                    }
                }
                Err(e) => {
                    self.unfreeze_if_still_frozen(frozen_ino).await;
                    return Err(e);
                }
            }
        }
        Err(ZulufsError::Busy(
            "unlink write-capability revocation contended; retry".into(),
        ))
    }

    pub async fn unlink(&self, req: UnlinkReq) -> zulufs_common::Result<()> {
        fsm::validate_name(&req.name)?;
        let trash_retention_ms = self.fsm.config().trash_retention_ms;
        let mut resolved_for_inode = None;
        let mut resolved_quota_root_ino = None;
        let mut resolved_quota_bytes = None;
        if trash_retention_ms > 0 {
            let _ = self.ensure_linearizable_leader().await?;
            let self_shard = self.fsm.config().home_shard;
            let h16 = dir_name_hash16(req.name.as_bytes());
            if let Some(entry) = self
                .kv
                .get_dentry(self.cfs.dir_cf, req.parent, h16, req.name.as_bytes())
                .await?
                && entry.file_type != FileType::Directory
                && entry.inode_id.home_shard() != self_shard
                && let Ok(Ok(usage)) = tokio::time::timeout(
                    Duration::from_millis(500),
                    self.fetch_remote_inode_quota_usage(entry.inode_id),
                )
                .await
            {
                resolved_for_inode = Some(entry.inode_id);
                resolved_quota_root_ino = usage.quota_root_ino;
                resolved_quota_bytes = Some(
                    usage
                        .total_quota_bytes()
                        .min(m5_enterprise::MAX_QUOTA_FILE_SIZE_BYTES),
                );
            }
        }
        let parent = req.parent;
        let name = req.name.clone();
        self.propose_unlink_with_cap_revocation(
            parent,
            &name,
            trash_retention_ms,
            NamespaceCmd::Unlink {
                req,
                trash_retention_ms,
                resolved_for_inode,
                resolved_quota_root_ino,
                resolved_quota_bytes,
            },
        )
        .await
    }

    pub async fn unlink_checked(&self, req: CheckedUnlinkReq) -> zulufs_common::Result<()> {
        let _ = self.ensure_linearizable_leader().await?;
        let self_shard = self.fsm.config().home_shard;
        self.ensure_remote_dir_owner_mode_synced(req.req.parent)
            .await?;
        let h16 = dir_name_hash16(req.req.name.as_bytes());
        let mut remote_target_uid = None;
        let trash_retention_ms = self.fsm.config().trash_retention_ms;
        let mut resolved_for_inode = None;
        let mut resolved_quota_root_ino = None;
        let mut resolved_quota_bytes = None;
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
                if trash_retention_ms > 0 && entry.inode_id.home_shard() != self_shard {
                    resolved_for_inode = Some(entry.inode_id);
                    if let Ok(Ok(usage)) = tokio::time::timeout(
                        Duration::from_millis(500),
                        self.fetch_remote_inode_quota_usage(entry.inode_id),
                    )
                    .await
                    {
                        resolved_quota_root_ino = usage.quota_root_ino;
                        resolved_quota_bytes = Some(
                            usage
                                .total_quota_bytes()
                                .min(m5_enterprise::MAX_QUOTA_FILE_SIZE_BYTES),
                        );
                    } else {
                        resolved_quota_root_ino = target_attr.quota_root_ino;
                        resolved_quota_bytes =
                            Some(if target_attr.file_type == FileType::Regular {
                                target_attr.size
                            } else {
                                0
                            });
                    }
                }
            }
            remote_target_uid = self.resolve_remote_target_uid(entry.inode_id).await?;
        }
        let parent = req.req.parent;
        let name = req.req.name.clone();
        self.propose_unlink_with_cap_revocation(
            parent,
            &name,
            trash_retention_ms,
            NamespaceCmd::UnlinkChecked {
                req,
                remote_target_uid,
                trash_retention_ms,
                resolved_for_inode,
                resolved_quota_root_ino,
                resolved_quota_bytes,
            },
        )
        .await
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
        fsm::validate_name(&req.name)?;
        let _ = self.ensure_linearizable_leader().await?;
        let self_shard = self.fsm.config().home_shard;
        let h16 = dir_name_hash16(req.name.as_bytes());
        let parent_dm = self
            .fsm
            .load_existing_parent_dir_meta(self.kv.as_ref(), self.cfs, req.parent)
            .await?;
        dir_partition::validate_partition_writable(self_shard, &parent_dm, h16, now_wall_ms())?;
        let mut entry = self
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

        let mut target_dm: DirMeta = self
            .fetch_dir_meta_any_shard(entry.inode_id)
            .await
            .map_err(|e| match e {
                ZulufsError::EntryNotFound(ref msg) if !Self::is_shard_routing_not_found(msg) => {
                    ZulufsError::EntryNotFound(req.name.clone())
                }
                other => other,
            })?;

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
                            req: req.clone(),
                            caller_uid,
                            expected_inode,
                        },
                        remote_target_uid,
                    }
                }
                None => NamespaceCmd::Rmdir(req.clone()),
            };
            match self.propose_internal(cmd).await {
                Ok(_) => return Ok(()),
                Err(ZulufsError::StaleDirPartitionEpoch { .. }) => {
                    let refreshed_parent_dm = self
                        .fsm
                        .load_existing_parent_dir_meta(self.kv.as_ref(), self.cfs, req.parent)
                        .await?;
                    dir_partition::validate_partition_writable(
                        self_shard,
                        &refreshed_parent_dm,
                        h16,
                        now_wall_ms(),
                    )?;
                    entry = self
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
                    target_dm = self
                        .fetch_dir_meta_any_shard(entry.inode_id)
                        .await
                        .map_err(|e| match e {
                            ZulufsError::EntryNotFound(ref msg)
                                if !Self::is_shard_routing_not_found(msg) =>
                            {
                                ZulufsError::EntryNotFound(req.name.clone())
                            }
                            other => other,
                        })?;
                }
                Err(e) => return Err(e),
            }
        }

        let expected_partition_epoch = target_dm.max_partition_epoch();
        let mut shards: Vec<zulufs_common::HomeShardId> =
            target_dm.partitions.iter().map(|p| p.owner_shard).collect();
        let target_home = entry.inode_id.home_shard();
        if !shards.contains(&target_home) {
            shards.push(target_home);
        }
        shards.sort_by_key(|s| s.0);
        shards.dedup();
        let lease_ms = 3_000u64;
        let start_ms = now_wall_ms();
        let start_instant = Instant::now();
        let mut frozen_shards: Vec<(zulufs_common::HomeShardId, u64)> = Vec::new();
        let mut min_until_ms = u64::MAX;

        for &sh in &shards {
            let mut expected_for_shard: Vec<zulufs_common::DirectoryPartitionRange> = target_dm
                .partitions
                .iter()
                .copied()
                .filter(|p| p.owner_shard == sh)
                .collect();
            if expected_for_shard.is_empty() && sh == target_home {
                expected_for_shard = target_dm.partitions.clone();
            }
            let freeze_req = zulufs_common::FreezeEmptyPartitionReq {
                dir_ino: entry.inode_id,
                lease_ms,
                expected_partitions: expected_for_shard,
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
                    frozen_shards.push((sh, resp.frozen_until_ms));
                    min_until_ms = min_until_ms.min(resp.frozen_until_ms);
                }
                Err(err) => {
                    self.unfreeze_split_shards(entry.inode_id, &frozen_shards)
                        .await;
                    return Err(err);
                }
            }
        }

        // Re-verify `target_dm`'s full partition table + active split/installing fences on its
        // home shard AFTER freezing all known partitions so a concurrent lower-epoch sibling split
        // cannot sneak new entries onto an unfrozen shard (`R2 P1-5`, `R5 Blocking 3`).
        let latest_target_dm = match self.fetch_dir_meta_any_shard(entry.inode_id).await {
            Ok(dm) => dm,
            Err(err) => {
                self.unfreeze_split_shards(entry.inode_id, &frozen_shards)
                    .await;
                return Err(err);
            }
        };
        let check_ms = now_wall_ms();
        let partitions_changed = latest_target_dm.partitions != target_dm.partitions;
        let not_deleting =
            !latest_target_dm.deleting || check_ms >= latest_target_dm.freeze_lease_expires_ms;
        let split_in_flight = (latest_target_dm.frozen_subrange.is_some()
            && check_ms < latest_target_dm.freeze_lease_expires_ms)
            || latest_target_dm.installing_subrange.is_some()
            || latest_target_dm.staging_partition.is_some();
        let elapsed = start_instant.elapsed().as_millis() as u64;
        if partitions_changed
            || not_deleting
            || split_in_flight
            || elapsed.saturating_add(500) >= lease_ms
            || check_ms.saturating_add(500) >= min_until_ms
        {
            self.unfreeze_split_shards(entry.inode_id, &frozen_shards)
                .await;
            if partitions_changed {
                return Err(ZulufsError::StaleDirPartitionEpoch {
                    expected: latest_target_dm
                        .max_partition_epoch()
                        .max(expected_partition_epoch)
                        .saturating_add(1),
                    actual: expected_partition_epoch,
                });
            }
            return Err(ZulufsError::Busy(
                "split-directory rmdir raced with active split or freeze lease margin < 500 ms"
                    .into(),
            ));
        }
        let bounded_freeze_until_ms = min_until_ms.min(start_ms.saturating_add(lease_ms));

        let has_remote_drop_shard = shards.iter().any(|&sh| sh != self_shard);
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
                    expected_partitions: target_dm.partitions,
                    freeze_expires_at_ms: bounded_freeze_until_ms,
                    caller_uid,
                    remote_target_uid,
                }
            }
            None => NamespaceCmd::RmdirSplitDir {
                parent: req.parent,
                name: req.name,
                target_dir_ino: entry.inode_id,
                partition_shards: shards,
                expected_partitions: target_dm.partitions,
                freeze_expires_at_ms: bounded_freeze_until_ms,
            },
        };
        if let Err(err) = self.propose_internal(cmd).await {
            if Self::is_authoritative_uncommitted_dentry_err(&err) {
                self.unfreeze_split_shards(entry.inode_id, &frozen_shards)
                    .await;
            }
            return Err(err);
        }
        if has_remote_drop_shard {
            self.flush_pending_outbox_best_effort().await;
        }
        Ok(())
    }

    pub async fn truncate(&self, req: TruncateReq) -> zulufs_common::Result<InodeAttr> {
        m5_enterprise::validate_file_size_limit(req.new_size)?;
        let prev_cap_gen =
            m5_enterprise::load_inode_write_cap_gen(self.kv.as_ref(), self.cfs, req.inode_id)
                .await
                .unwrap_or(0);
        let (mut revoked_flushed, mut revoked_holder) =
            self.revoke_active_buffer_holder(req.inode_id).await?;
        let mut forced_cap_freeze = false;
        for _attempt in 0..8 {
            let need_freeze = std::mem::take(&mut forced_cap_freeze) || {
                let cur_qr = m5_enterprise::load_inode_quota_reserved_bytes(
                    self.kv.as_ref(),
                    self.cfs,
                    req.inode_id,
                )
                .await
                .unwrap_or(0);
                self.fsm
                    .load_inode(self.kv.as_ref(), self.cfs, req.inode_id)
                    .await?
                    .is_some_and(|a| {
                        a.quota_root_ino.is_some() && (req.new_size < a.size || cur_qr > 0)
                    })
            };
            let _stripe_guard = if need_freeze {
                Some(
                    self.write_cap_freeze_stripes[(req.inode_id.as_raw() as usize) & 63]
                        .lock()
                        .await,
                )
            } else {
                None
            };
            let frozen = if need_freeze {
                match self.freeze_and_revoke_inodes(&[req.inode_id], 30_000).await {
                    Ok(f) => f,
                    Err(e) => {
                        self.finish_revoked_buffer_on_error(
                            req.inode_id,
                            revoked_holder,
                            revoked_flushed,
                        )
                        .await;
                        return Err(e);
                    }
                }
            } else {
                Vec::new()
            };
            match self
                .propose_quota_aware(NamespaceCmd::Truncate {
                    req: req.clone(),
                    revoked_flushed,
                    revoked_holder,
                })
                .await
            {
                Ok(raw) => {
                    self.unfreeze_inodes_if_still_frozen(&frozen).await;
                    drop(_stripe_guard);
                    if frozen.is_empty()
                        && let Ok(new_gen) = m5_enterprise::load_inode_write_cap_gen(
                            self.kv.as_ref(),
                            self.cfs,
                            req.inode_id,
                        )
                        .await
                        && new_gen > prev_cap_gen
                    {
                        let _ = self
                            .push_storage_write_cap_revoke(
                                Some((req.inode_id, new_gen)),
                                None,
                                false,
                            )
                            .await;
                    }
                    return zulufs_common::decode_compact(&raw);
                }
                Err(ZulufsError::StaleHandle(ref msg))
                    if msg.starts_with("WRITE_CAP_REVOKE_REQUIRED:") =>
                {
                    self.unfreeze_inodes_if_still_frozen(&frozen).await;
                    forced_cap_freeze = true;
                }
                Err(ZulufsError::LockConflict(msg)) => {
                    self.unfreeze_inodes_if_still_frozen(&frozen).await;
                    drop(_stripe_guard);
                    if let Some(rest) = msg.strip_prefix("BUFFER_REVOKE_REQUIRED:")
                        && let Ok(holder_session) = rest.parse::<u64>()
                    {
                        if let Err(e) = self
                            .propose_internal(NamespaceCmd::BeginBufferRevoke {
                                inode_id: req.inode_id,
                                holder_session,
                            })
                            .await
                        {
                            self.finish_revoked_buffer_on_error(
                                req.inode_id,
                                revoked_holder,
                                revoked_flushed,
                            )
                            .await;
                            return Err(e);
                        }
                        match self
                            .flush_or_expire_holder(req.inode_id, holder_session, true)
                            .await
                        {
                            Ok(flushed) => {
                                revoked_flushed = flushed;
                                revoked_holder = Some(holder_session);
                                continue;
                            }
                            Err(e) => {
                                self.finish_revoked_buffer_on_error(
                                    req.inode_id,
                                    Some(holder_session),
                                    None,
                                )
                                .await;
                                return Err(e);
                            }
                        }
                    }
                    self.finish_revoked_buffer_on_error(
                        req.inode_id,
                        revoked_holder,
                        revoked_flushed,
                    )
                    .await;
                    return Err(ZulufsError::LockConflict(msg));
                }
                Err(e) => {
                    self.unfreeze_inodes_if_still_frozen(&frozen).await;
                    self.finish_revoked_buffer_on_error(
                        req.inode_id,
                        revoked_holder,
                        revoked_flushed,
                    )
                    .await;
                    return Err(e);
                }
            }
        }
        self.finish_revoked_buffer_on_error(req.inode_id, revoked_holder, revoked_flushed)
            .await;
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
            &self.node_secret,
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
                &self.node_secret,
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
            .load_existing_parent_dir_meta(self.kv.as_ref(), self.cfs, req.parent)
            .await?;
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
        if let Some((i_start, i_end)) = dm.installing_subrange
            && part.start_hash <= i_end
            && part.end_hash >= i_start
        {
            return Err(ZulufsError::StaleDirPartitionEpoch {
                expected: dm.max_partition_epoch().saturating_add(1),
                actual: req.partition_epoch.unwrap_or(0),
            });
        }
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
        fsm::validate_name(&req.src_name)?;
        fsm::validate_name(&req.dst_name)?;
        let _ = self.ensure_linearizable_leader().await?;
        let self_shard = self.fsm.config().home_shard;
        let src_h16 = dir_name_hash16(req.src_name.as_bytes());
        let dst_h16 = dir_name_hash16(req.dst_name.as_bytes());

        let mut src_dm = self.fetch_dir_meta_any_shard(req.src_parent).await?;
        let mut dst_dm = self.fetch_dir_meta_any_shard(req.dst_parent).await?;
        let mut src_part_shard = src_dm
            .shard_for_hash16(src_h16)
            .unwrap_or(req.src_parent.home_shard());
        let mut dst_part_shard = dst_dm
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
            let src_home_local = self
                .kv
                .get_dentry(
                    self.cfs.dir_cf,
                    req.src_parent,
                    src_h16,
                    req.src_name.as_bytes(),
                )
                .await?
                .is_none_or(|d| d.inode_id.home_shard() == self_shard);
            let dst_home_local = self
                .kv
                .get_dentry(
                    self.cfs.dir_cf,
                    req.dst_parent,
                    dst_h16,
                    req.dst_name.as_bytes(),
                )
                .await?
                .is_none_or(|d| d.inode_id.home_shard() == self_shard);
            if src_home_local && dst_home_local {
                let cmd = match checked.as_ref() {
                    Some(g) => NamespaceCmd::RenameChecked {
                        req: CheckedRenameReq {
                            req: req.clone(),
                            caller_uid: g.caller_uid,
                            expected_src_inode: g.expected_src_inode,
                            expected_dst: g.expected_dst,
                        },
                        remote_src_uid: None,
                        remote_dst_uid: None,
                    },
                    None => NamespaceCmd::Rename(req.clone()),
                };
                match self
                    .propose_local_rename_with_cap_revocation(
                        req.src_parent,
                        &req.src_name,
                        req.dst_parent,
                        &req.dst_name,
                        &src_dm,
                        &dst_dm,
                        false,
                        cmd,
                    )
                    .await
                {
                    Ok(_) => return Ok(()),
                    Err(ZulufsError::StaleDirPartitionEpoch { .. }) => {
                        // Fall through: refresh `src_dm`/`dst_dm` and either re-validate partition
                        // writability (returning `StaleDirPartitionEpoch` on an active split) or
                        // execute the cross-shard `RenameIntent` saga!
                        src_dm = self.fetch_dir_meta_any_shard(req.src_parent).await?;
                        dst_dm = self.fetch_dir_meta_any_shard(req.dst_parent).await?;
                        src_part_shard = src_dm
                            .shard_for_hash16(src_h16)
                            .unwrap_or(req.src_parent.home_shard());
                        dst_part_shard = dst_dm
                            .shard_for_hash16(dst_h16)
                            .unwrap_or(req.dst_parent.home_shard());
                    }
                    Err(e) => return Err(e),
                }
            }
        }

        const MAX_OV_ATTEMPTS: u8 = 8;
        let is_ov_target_mismatch = |err: &ZulufsError| -> bool {
            matches!(
                err,
                ZulufsError::StaleHandle(msg)
                    if msg.starts_with(dir_partition::RENAME_OV_TARGET_MISMATCH_PREFIX)
            )
        };
        let unfreeze_ov_dir = |ov_ino: InodeId, frozen: Vec<(zulufs_common::HomeShardId, u64)>| async move {
            for (fsh, until_ms) in frozen {
                let un = zulufs_common::UnfreezePartitionReq {
                    dir_ino: ov_ino,
                    expected_frozen_until_ms: Some(until_ms),
                };
                if fsh == self_shard {
                    let _ = self.unfreeze_partition(un).await;
                } else {
                    let _: zulufs_common::Result<()> = self
                        .call_remote_shard(fsh, RpcOpCode::NsUnfreezePartition, true, &un)
                        .await;
                }
            }
        };
        let release_dir_locks = |intent_id: u64, locked: Vec<InodeId>| async move {
            self.release_dir_rename_locks(intent_id, &locked).await;
        };

        struct CommittedRenameIntent {
            intent_id: u64,
            src_entry: zulufs_common::DirEntry,
            locked_dirs: Vec<InodeId>,
            needs_parent_update: bool,
            lock_renewed_at: Instant,
            lock_exp_ms: Option<u64>,
            orig_src_shard: zulufs_common::HomeShardId,
            observed_parent_gen: Option<u64>,
        }
        let mut committed_intent_opt: Option<CommittedRenameIntent> = None;
        for ov_attempt in 0..MAX_OV_ATTEMPTS {
            if ov_attempt > 0 {
                src_dm = self.fetch_dir_meta_any_shard(req.src_parent).await?;
                dst_dm = self.fetch_dir_meta_any_shard(req.dst_parent).await?;
                src_part_shard = src_dm
                    .shard_for_hash16(src_h16)
                    .unwrap_or(req.src_parent.home_shard());
                dst_part_shard = dst_dm
                    .shard_for_hash16(dst_h16)
                    .unwrap_or(req.dst_parent.home_shard());
            }

            if src_dm.quota_root_ino != dst_dm.quota_root_ino {
                return Err(ZulufsError::UnsupportedOperation(
                    "cross-shard rename across distinct directory quota domains is unsupported"
                        .into(),
                ));
            }

            // Pre-validate BOTH `src_part_shard` and `dst_part_shard` partition writability
            // BEFORE committing `InstallDst` so cascading splits also re-route cleanly via
            // `StaleDirPartitionEpoch` without leaving dual dentries!
            let pre_now_ms = now_wall_ms();
            let src_part_dm = self
                .fetch_partition_shard_dir_meta(req.src_parent, src_part_shard, &src_dm)
                .await?;
            let dst_part_dm = self
                .fetch_partition_shard_dir_meta(req.dst_parent, dst_part_shard, &dst_dm)
                .await?;
            dir_partition::validate_partition_writable(
                src_part_shard,
                &src_part_dm,
                src_h16,
                pre_now_ms,
            )?;
            dir_partition::validate_partition_writable(
                dst_part_shard,
                &dst_part_dm,
                dst_h16,
                pre_now_ms,
            )?;

            let src_entry = if src_part_shard == self_shard {
                let local_sdm = self
                    .fsm
                    .load_existing_parent_dir_meta(self.kv.as_ref(), self.cfs, req.src_parent)
                    .await?;
                dir_partition::validate_partition_writable(
                    self_shard,
                    &local_sdm,
                    src_h16,
                    now_wall_ms(),
                )?;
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

            if req.src_parent == req.dst_parent && req.src_name == req.dst_name {
                if let Some(ref g) = checked
                    && g.expected_dst != ExpectedDentry::Inode(src_entry.inode_id)
                {
                    return Err(ZulufsError::LockConflict(format!(
                        "{} rename dst '{}' changed (actual={:?}, expected={:?})",
                        fsm::DENTRY_GUARD_MISMATCH_PREFIX,
                        req.dst_name,
                        src_entry.inode_id,
                        g.expected_dst
                    )));
                }
                return Ok(());
            }

            let intent_id = self.alloc_saga_id().await?;
            let mut locked_dirs: Vec<InodeId> = Vec::new();
            let mut lock_renewed_at = Instant::now();
            let (observed_parent, observed_parent_gen) =
                if src_entry.file_type == FileType::Directory {
                    if req.src_parent != req.dst_parent {
                        match self
                            .acquire_and_verify_dir_rename_locks(
                                intent_id,
                                src_entry.inode_id,
                                req.dst_parent,
                                DIR_RENAME_LOCK_LEASE_MS,
                            )
                            .await?
                        {
                            DirLockVerify::Locked(dirs) => {
                                locked_dirs = dirs;
                                lock_renewed_at = Instant::now();
                            }
                            DirLockVerify::Cycle => {
                                return Err(ZulufsError::InvalidArgument(
                                    "cross-shard rename cycle detected".into(),
                                ));
                            }
                            DirLockVerify::DepthExceeded => {
                                return Err(ZulufsError::InvalidArgument(
                                    "cross-shard rename ancestor cycle depth exceeded".into(),
                                ));
                            }
                            DirLockVerify::ParentGone => {
                                return Err(ZulufsError::EntryNotFound(format!(
                                    "{:?}",
                                    req.dst_parent
                                )));
                            }
                        }
                    } else {
                        locked_dirs = self
                            .acquire_same_parent_dir_rename_locks(
                                intent_id,
                                src_entry.inode_id,
                                req.dst_parent,
                                DIR_RENAME_LOCK_LEASE_MS,
                            )
                            .await?;
                        lock_renewed_at = Instant::now();
                    }
                    let (mdm, pgen) =
                        match self.fetch_dir_meta_and_parent_gen(src_entry.inode_id).await {
                            Ok(v) => v,
                            Err(e) => {
                                release_dir_locks(intent_id, locked_dirs).await;
                                return Err(e);
                            }
                        };
                    (Some(mdm.parent_ino), Some(pgen))
                } else {
                    (None, None)
                };
            let needs_parent_update = src_entry.file_type == FileType::Directory
                && (req.src_parent != req.dst_parent || observed_parent != Some(req.dst_parent));

            // Pre-verify any existing destination entry across shards (POSIX type match +
            // `FreezeEmptyPartition` fencing across all partition shards & `ov_ino.home_shard()`)
            // BEFORE installing destination dentry!
            let existing_dst_res: zulufs_common::Result<Option<(InodeId, FileType)>> =
                if dst_part_shard == self_shard {
                    self.kv
                        .get_dentry(
                            self.cfs.dir_cf,
                            req.dst_parent,
                            dst_h16,
                            req.dst_name.as_bytes(),
                        )
                        .await
                        .map(|opt| opt.map(|d| (d.inode_id, d.file_type)))
                } else {
                    self.call_remote_shard::<_, LookupDentryResp>(
                        dst_part_shard,
                        RpcOpCode::NsLookupDentry,
                        false,
                        &LookupReq {
                            parent: req.dst_parent,
                            name: req.dst_name.clone(),
                        },
                    )
                    .await
                    .map(|lresp| lresp.attr.map(|a| (a.inode_id, a.file_type)))
                };
            let existing_dst = match existing_dst_res {
                Ok(v) => v,
                Err(e) => {
                    release_dir_locks(intent_id, locked_dirs).await;
                    return Err(e);
                }
            };
            if let Some(ref g) = checked {
                let dst_parent_attr = dst_parent_attr_for_guard
                    .as_ref()
                    .expect("dst parent attr loaded for checked rename");
                match (existing_dst, g.expected_dst) {
                    (Some((ov_ino, _)), expected) => {
                        let ov_attr = match self.fetch_inode_attr_any_shard(ov_ino).await {
                            Ok(attr) => attr,
                            Err(e) => {
                                release_dir_locks(intent_id, locked_dirs).await;
                                return Err(e);
                            }
                        };
                        if let Err(e) =
                            fsm::check_fsm_sticky_delete(g.caller_uid, dst_parent_attr, &ov_attr)
                        {
                            release_dir_locks(intent_id, locked_dirs).await;
                            return Err(e);
                        }
                        if expected != ExpectedDentry::Inode(ov_ino) {
                            release_dir_locks(intent_id, locked_dirs).await;
                            return Err(ZulufsError::LockConflict(format!(
                                "{} rename dst '{}' changed (actual={ov_ino:?}, expected={expected:?})",
                                fsm::DENTRY_GUARD_MISMATCH_PREFIX,
                                req.dst_name
                            )));
                        }
                    }
                    (None, ExpectedDentry::Absent) => {}
                    (None, ExpectedDentry::Inode(exp)) => {
                        release_dir_locks(intent_id, locked_dirs).await;
                        return Err(ZulufsError::LockConflict(format!(
                            "{} rename dst '{}' disappeared (expected={exp:?})",
                            fsm::DENTRY_GUARD_MISMATCH_PREFIX,
                            req.dst_name
                        )));
                    }
                }
            }
            let mut overwritten_dir_freeze: Option<zulufs_common::OverwrittenDirFreeze> = None;
            let mut frozen_ov_state: Option<(InodeId, Vec<(zulufs_common::HomeShardId, u64)>)> =
                None;
            if let Some((ov_ino, ov_ft)) = existing_dst {
                if ov_ino == src_entry.inode_id {
                    release_dir_locks(intent_id, locked_dirs).await;
                    return Ok(());
                }
                match (src_entry.file_type, ov_ft) {
                    (FileType::Directory, FileType::Directory) => {
                        let ov_dm = match self.fetch_dir_meta_any_shard(ov_ino).await {
                            Ok(dm) => dm,
                            Err(ZulufsError::EntryNotFound(ref msg))
                                if !Self::is_shard_routing_not_found(msg)
                                    && ov_attempt + 1 < MAX_OV_ATTEMPTS =>
                            {
                                release_dir_locks(intent_id, locked_dirs).await;
                                continue;
                            }
                            Err(err) => {
                                release_dir_locks(intent_id, locked_dirs).await;
                                return Err(err);
                            }
                        };
                        if ov_dm.local_dentry_count > 0 {
                            release_dir_locks(intent_id, locked_dirs).await;
                            return Err(ZulufsError::DirectoryNotEmpty(req.dst_name));
                        }
                        let expected_partition_epoch = ov_dm.max_partition_epoch();
                        let ov_home = ov_ino.home_shard();
                        let mut freeze_shards: Vec<zulufs_common::HomeShardId> =
                            ov_dm.partitions.iter().map(|p| p.owner_shard).collect();
                        if !freeze_shards.contains(&ov_home) {
                            freeze_shards.push(ov_home);
                        }
                        freeze_shards.sort_by_key(|s| s.0);
                        freeze_shards.dedup();
                        let lease_ms = 3_000u64;
                        let start_ms = now_wall_ms();
                        let start_instant = Instant::now();
                        let mut frozen_shards: Vec<(zulufs_common::HomeShardId, u64)> = Vec::new();
                        let mut min_until_ms = u64::MAX;
                        let mut ov_disappeared = false;

                        for &sh in &freeze_shards {
                            let mut expected_for_shard: Vec<
                                zulufs_common::DirectoryPartitionRange,
                            > = ov_dm
                                .partitions
                                .iter()
                                .copied()
                                .filter(|p| p.owner_shard == sh)
                                .collect();
                            if expected_for_shard.is_empty() && sh == ov_home {
                                expected_for_shard = ov_dm.partitions.clone();
                            }
                            let freeze_req = zulufs_common::FreezeEmptyPartitionReq {
                                dir_ino: ov_ino,
                                lease_ms,
                                expected_partitions: expected_for_shard,
                            };
                            let res: zulufs_common::Result<
                                zulufs_common::FreezeEmptyPartitionResp,
                            > = if sh == self_shard {
                                self.freeze_empty_partition(freeze_req).await
                            } else {
                                self.call_remote_shard(
                                    sh,
                                    RpcOpCode::NsFreezeEmptyPartition,
                                    true,
                                    &freeze_req,
                                )
                                .await
                            };
                            match res {
                                Ok(resp) => {
                                    frozen_shards.push((sh, resp.frozen_until_ms));
                                    min_until_ms = min_until_ms.min(resp.frozen_until_ms);
                                }
                                Err(ZulufsError::EntryNotFound(ref msg))
                                    if !Self::is_shard_routing_not_found(msg)
                                        && ov_attempt + 1 < MAX_OV_ATTEMPTS =>
                                {
                                    unfreeze_ov_dir(ov_ino, frozen_shards.clone()).await;
                                    ov_disappeared = true;
                                    break;
                                }
                                Err(err) => {
                                    unfreeze_ov_dir(ov_ino, frozen_shards).await;
                                    release_dir_locks(intent_id, locked_dirs).await;
                                    return Err(err);
                                }
                            }
                        }
                        if ov_disappeared {
                            release_dir_locks(intent_id, locked_dirs).await;
                            continue;
                        }

                        let latest_ov_dm = match self.fetch_dir_meta_any_shard(ov_ino).await {
                            Ok(dm) => dm,
                            Err(ZulufsError::EntryNotFound(ref msg))
                                if !Self::is_shard_routing_not_found(msg)
                                    && ov_attempt + 1 < MAX_OV_ATTEMPTS =>
                            {
                                unfreeze_ov_dir(ov_ino, frozen_shards).await;
                                release_dir_locks(intent_id, locked_dirs).await;
                                continue;
                            }
                            Err(err) => {
                                unfreeze_ov_dir(ov_ino, frozen_shards).await;
                                release_dir_locks(intent_id, locked_dirs).await;
                                return Err(err);
                            }
                        };
                        let check_ms = now_wall_ms();
                        let partitions_changed = latest_ov_dm.partitions != ov_dm.partitions;
                        let not_deleting = !latest_ov_dm.deleting
                            || check_ms >= latest_ov_dm.freeze_lease_expires_ms;
                        let split_in_flight = (latest_ov_dm.frozen_subrange.is_some()
                            && check_ms < latest_ov_dm.freeze_lease_expires_ms)
                            || latest_ov_dm.installing_subrange.is_some()
                            || latest_ov_dm.staging_partition.is_some();
                        let elapsed = start_instant.elapsed().as_millis() as u64;
                        if partitions_changed
                            || not_deleting
                            || split_in_flight
                            || elapsed.saturating_add(500) >= lease_ms
                            || check_ms.saturating_add(500) >= min_until_ms
                        {
                            unfreeze_ov_dir(ov_ino, frozen_shards).await;
                            release_dir_locks(intent_id, locked_dirs).await;
                            if partitions_changed {
                                return Err(ZulufsError::StaleDirPartitionEpoch {
                                    expected: latest_ov_dm
                                        .max_partition_epoch()
                                        .max(expected_partition_epoch)
                                        .saturating_add(1),
                                    actual: expected_partition_epoch,
                                });
                            }
                            return Err(ZulufsError::Busy(
                                "overwritten directory rename raced with active split or freeze lease margin < 500 ms"
                                    .into(),
                            ));
                        }
                        let bounded_freeze_until_ms =
                            min_until_ms.min(start_ms.saturating_add(lease_ms));
                        overwritten_dir_freeze = Some(zulufs_common::OverwrittenDirFreeze {
                            ov_ino,
                            partition_shards: freeze_shards,
                            expected_partitions: ov_dm.partitions,
                            freeze_expires_at_ms: bounded_freeze_until_ms,
                        });
                        frozen_ov_state = Some((ov_ino, frozen_shards));
                    }
                    (FileType::Directory, _) => {
                        release_dir_locks(intent_id, locked_dirs).await;
                        return Err(ZulufsError::NotADirectory(req.dst_name));
                    }
                    (_, FileType::Directory) => {
                        release_dir_locks(intent_id, locked_dirs).await;
                        return Err(ZulufsError::IsADirectory(req.dst_name));
                    }
                    _ => {}
                }
            }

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
                let auth_res: zulufs_common::Result<zulufs_common::CrossShardRenameCommitResp> =
                    if src_part_shard == self_shard {
                        self.cross_shard_rename_commit(auth_req).await
                    } else {
                        self.call_remote_shard(
                            src_part_shard,
                            RpcOpCode::NsCrossShardRenameCommit,
                            true,
                            &auth_req,
                        )
                        .await
                    };
                if let Err(e) = auth_res {
                    if let Some((ov_ino, frozen_shards)) = frozen_ov_state {
                        unfreeze_ov_dir(ov_ino, frozen_shards).await;
                    }
                    release_dir_locks(intent_id, locked_dirs).await;
                    return Err(e);
                }
            }

            let is_checked = checked.is_some();
            let clear_src_auth = |intent_id: u64, src_shard: zulufs_common::HomeShardId| async move {
                if !is_checked {
                    return;
                }
                if src_shard == self_shard {
                    if self.is_leader() {
                        let _ = self
                            .propose_internal(NamespaceCmd::ClearRenameSrcAuth { intent_id })
                            .await;
                    }
                } else {
                    let clear_req = zulufs_common::CrossShardRenameCommitReq {
                        action: zulufs_common::CrossShardRenameAction::ClearSrcAuth { intent_id },
                    };
                    let _: zulufs_common::Result<zulufs_common::CrossShardRenameCommitResp> = self
                        .call_remote_shard(
                            src_shard,
                            RpcOpCode::NsCrossShardRenameCommit,
                            true,
                            &clear_req,
                        )
                        .await;
                }
            };

            let mut dir_lock_expires_at_ms: Option<u64> = None;
            if !locked_dirs.is_empty() {
                let renew_start_ms = now_wall_ms();
                let renew_start = Instant::now();
                let renew_res = self
                    .renew_dir_rename_locks(intent_id, &locked_dirs, DIR_RENAME_LOCK_LEASE_MS)
                    .await;
                if renew_res.is_err()
                    || renew_start.elapsed() >= Duration::from_millis(DIR_RENAME_LOCK_LEASE_MS / 2)
                {
                    clear_src_auth(intent_id, src_part_shard).await;
                    if let Some((ov_ino, frozen_shards)) = frozen_ov_state {
                        unfreeze_ov_dir(ov_ino, frozen_shards).await;
                    }
                    release_dir_locks(intent_id, locked_dirs).await;
                    return Err(ZulufsError::Busy(
                        "cross-shard directory rename lock expired before commit".into(),
                    ));
                }
                lock_renewed_at = renew_start;
                dir_lock_expires_at_ms =
                    Some(renew_start_ms.saturating_add(DIR_RENAME_LOCK_LEASE_MS));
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
                expires_at_ms: now_wall_ms().saturating_add(if !locked_dirs.is_empty() {
                    DIR_RENAME_LOCK_LEASE_MS
                } else {
                    5_000
                }),
                observed_parent,
                observed_parent_gen,
                locked_dirs: locked_dirs.clone(),
            };
            if let Err(e) = self
                .propose_internal(NamespaceCmd::RecordRenameIntent(intent.clone()))
                .await
            {
                clear_src_auth(intent_id, src_part_shard).await;
                if let Some((ov_ino, frozen_shards)) = frozen_ov_state {
                    unfreeze_ov_dir(ov_ino, frozen_shards).await;
                }
                release_dir_locks(intent_id, locked_dirs).await;
                return Err(e);
            }

            let install_dir_lock_exp = if req.src_parent != req.dst_parent {
                dir_lock_expires_at_ms
            } else {
                None
            };
            let install_req = zulufs_common::CrossShardRenameCommitReq {
                action: match checked.as_ref() {
                    Some(g) => zulufs_common::CrossShardRenameAction::InstallDstChecked {
                        intent_id,
                        dst_parent: req.dst_parent,
                        dst_name: req.dst_name.clone(),
                        entry: src_entry.clone(),
                        caller_uid: g.caller_uid,
                        expected_dst: g.expected_dst,
                        overwritten_dir_freeze,
                        dir_lock_expires_at_ms: install_dir_lock_exp,
                    },
                    None => zulufs_common::CrossShardRenameAction::InstallDst {
                        intent_id,
                        dst_parent: req.dst_parent,
                        dst_name: req.dst_name.clone(),
                        entry: src_entry.clone(),
                        overwritten_dir_freeze,
                        dir_lock_expires_at_ms: install_dir_lock_exp,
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
            match install_res {
                Ok(resp)
                    if resp
                        .overwritten
                        .as_ref()
                        .is_some_and(|ov| ov.inode_id == src_entry.inode_id) =>
                {
                    if self.is_leader() {
                        let _ = self
                            .propose_internal(NamespaceCmd::ClearRenameIntent {
                                intent_id,
                                stage_parent_update_outbox: false,
                            })
                            .await;
                    }
                    if src_part_shard != self_shard {
                        clear_src_auth(intent_id, src_part_shard).await;
                    }
                    if let Some((ov_ino, frozen_shards)) = frozen_ov_state {
                        unfreeze_ov_dir(ov_ino, frozen_shards).await;
                    }
                    release_dir_locks(intent_id, locked_dirs).await;
                    return Ok(());
                }
                Ok(_) => {
                    committed_intent_opt = Some(CommittedRenameIntent {
                        intent_id,
                        src_entry,
                        locked_dirs,
                        needs_parent_update,
                        lock_renewed_at,
                        lock_exp_ms: dir_lock_expires_at_ms,
                        orig_src_shard: src_part_shard,
                        observed_parent_gen,
                    });
                    break;
                }
                Err(err) => {
                    // Strict safety ordering:
                    // - On ambiguous errors, NEVER clear `b"M/{intent_id}"`, NEVER unfreeze
                    //   `ov_ino`, and NEVER release `b"DL/"` locks before `b"NI/{intent_id}" = [2u8]`
                    //   is persisted (leases fence delayed packets until expiration).
                    // - On authoritative uncommitted domain rejections, run `AbortRenameInstall`:
                    //   ONLY after `Ok(resp)` with `resp.overwritten.is_none()` (`[2u8]` durable
                    //   on `dst_part_shard`) do we clear `b"M/{intent_id}"`, unfreeze `ov_ino`,
                    //   and release `b"DL/"` locks.
                    let mismatch = is_ov_target_mismatch(&err);
                    let map_return_err = |e: ZulufsError| -> ZulufsError {
                        if is_ov_target_mismatch(&e) {
                            ZulufsError::Busy(
                                "cross-shard rename destination changed concurrently".into(),
                            )
                        } else {
                            e
                        }
                    };
                    if Self::is_authoritative_uncommitted_dentry_err(&err) && self.is_leader() {
                        let abort_req = zulufs_common::CrossShardRenameCommitReq {
                            action: zulufs_common::CrossShardRenameAction::AbortRenameInstall {
                                intent_id,
                                dst_parent: req.dst_parent,
                                dst_name: req.dst_name.clone(),
                                expected_inode: src_entry.inode_id,
                            },
                        };
                        let abort_res: zulufs_common::Result<
                            zulufs_common::CrossShardRenameCommitResp,
                        > = if dst_part_shard == self_shard {
                            self.cross_shard_rename_commit(abort_req).await
                        } else {
                            self.call_remote_shard(
                                dst_part_shard,
                                RpcOpCode::NsCrossShardRenameCommit,
                                true,
                                &abort_req,
                            )
                            .await
                        };
                        match abort_res {
                            Ok(resp) if resp.overwritten.is_some() => {
                                // `InstallDst` actually committed before the error: roll forward!
                                committed_intent_opt = Some(CommittedRenameIntent {
                                    intent_id,
                                    src_entry,
                                    locked_dirs,
                                    needs_parent_update,
                                    lock_renewed_at,
                                    lock_exp_ms: dir_lock_expires_at_ms,
                                    orig_src_shard: src_part_shard,
                                    observed_parent_gen,
                                });
                                break;
                            }
                            Ok(_) => {
                                if self.is_leader() {
                                    let _ = self
                                        .propose_internal(NamespaceCmd::ClearRenameIntent {
                                            intent_id,
                                            stage_parent_update_outbox: false,
                                        })
                                        .await;
                                }
                                if src_part_shard != self_shard {
                                    clear_src_auth(intent_id, src_part_shard).await;
                                }
                                if let Some((ov_ino, frozen_shards)) = frozen_ov_state {
                                    unfreeze_ov_dir(ov_ino, frozen_shards).await;
                                }
                                release_dir_locks(intent_id, locked_dirs).await;
                                if mismatch && ov_attempt + 1 < MAX_OV_ATTEMPTS {
                                    continue;
                                }
                                return Err(map_return_err(err));
                            }
                            Err(_) => {
                                return Err(map_return_err(err));
                            }
                        }
                    } else {
                        return Err(map_return_err(err));
                    }
                }
            }
        }
        let CommittedRenameIntent {
            intent_id,
            src_entry,
            mut locked_dirs,
            needs_parent_update,
            mut lock_renewed_at,
            mut lock_exp_ms,
            orig_src_shard,
            observed_parent_gen,
        } = committed_intent_opt.ok_or_else(|| {
            ZulufsError::Busy("cross-shard rename destination changed concurrently".into())
        })?;

        let mut cur_src_shard = orig_src_shard;
        let mut observed_src_partitions: Vec<zulufs_common::HomeShardId> = vec![orig_src_shard];
        let mut removed_src = false;
        let mut force_lock_recheck = false;
        let remove_deadline = Instant::now() + Duration::from_secs(25);
        for rm_attempt in 0..512u16 {
            if rm_attempt > 0 {
                let backoff_ms = u64::from(rm_attempt).saturating_mul(10).clamp(15, 50);
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                if let Ok(refreshed_sdm) = self.fetch_dir_meta_any_shard(req.src_parent).await {
                    cur_src_shard = refreshed_sdm
                        .shard_for_hash16(src_h16)
                        .unwrap_or(req.src_parent.home_shard());
                    for p in &refreshed_sdm.partitions {
                        if !observed_src_partitions.contains(&p.owner_shard) {
                            observed_src_partitions.push(p.owner_shard);
                        }
                    }
                    if cur_src_shard == self_shard
                        && refreshed_sdm.freeze_lease_expires_ms > 0
                        && now_wall_ms() >= refreshed_sdm.freeze_lease_expires_ms
                    {
                        let _ = self
                            .propose_internal(NamespaceCmd::ExpireSplitFreeze {
                                dir_ino: req.src_parent,
                            })
                            .await;
                        self.flush_pending_outbox_best_effort().await;
                    }
                }
            }
            if !locked_dirs.is_empty()
                && (force_lock_recheck
                    || lock_renewed_at.elapsed() >= DIR_RENAME_LOCK_RENEW_INTERVAL)
            {
                force_lock_recheck = false;
                let renew_start_ms = now_wall_ms();
                let renew_res = self
                    .renew_dir_rename_locks(intent_id, &locked_dirs, DIR_RENAME_LOCK_LEASE_MS)
                    .await;
                if renew_res.is_ok() {
                    lock_renewed_at = Instant::now();
                    let new_exp = renew_start_ms.saturating_add(DIR_RENAME_LOCK_LEASE_MS);
                    lock_exp_ms = Some(new_exp);
                    if self.is_leader() {
                        let _ = self
                            .propose_internal(NamespaceCmd::RenewRenameIntent {
                                intent_id,
                                new_expires_at_ms: new_exp,
                                locked_dirs: Some(locked_dirs.clone()),
                            })
                            .await;
                    }
                } else {
                    locked_dirs.clear();
                    let acq_start_ms = now_wall_ms();
                    if req.src_parent == req.dst_parent {
                        match self
                            .acquire_same_parent_dir_rename_locks(
                                intent_id,
                                src_entry.inode_id,
                                req.dst_parent,
                                DIR_RENAME_LOCK_LEASE_MS,
                            )
                            .await
                        {
                            Ok(new_locked) => {
                                locked_dirs = new_locked;
                                lock_renewed_at = Instant::now();
                                let new_exp = acq_start_ms.saturating_add(DIR_RENAME_LOCK_LEASE_MS);
                                lock_exp_ms = Some(new_exp);
                                if self.is_leader() {
                                    let _ = self
                                        .propose_internal(NamespaceCmd::RenewRenameIntent {
                                            intent_id,
                                            new_expires_at_ms: new_exp,
                                            locked_dirs: Some(locked_dirs.clone()),
                                        })
                                        .await;
                                }
                            }
                            Err(ZulufsError::Busy(_)) if Instant::now() < remove_deadline => {
                                tokio::time::sleep(Duration::from_millis(50)).await;
                                continue;
                            }
                            Err(e) => return Err(e),
                        }
                    } else {
                        match self
                            .acquire_and_verify_dir_rename_locks_inner(
                                intent_id,
                                src_entry.inode_id,
                                req.dst_parent,
                                DIR_RENAME_LOCK_LEASE_MS,
                                false,
                            )
                            .await
                        {
                            Ok(DirLockVerify::Locked(new_locked)) => {
                                locked_dirs = new_locked;
                                lock_renewed_at = Instant::now();
                                let new_exp = acq_start_ms.saturating_add(DIR_RENAME_LOCK_LEASE_MS);
                                lock_exp_ms = Some(new_exp);
                                if self.is_leader() {
                                    let _ = self
                                        .propose_internal(NamespaceCmd::RenewRenameIntent {
                                            intent_id,
                                            new_expires_at_ms: new_exp,
                                            locked_dirs: Some(locked_dirs.clone()),
                                        })
                                        .await;
                                }
                            }
                            Ok(
                                outcome @ (DirLockVerify::Cycle
                                | DirLockVerify::DepthExceeded
                                | DirLockVerify::ParentGone),
                            ) => {
                                return self
                                    .abort_cyclic_dir_rename_in_coordinator(
                                        intent_id,
                                        &req,
                                        src_entry.inode_id,
                                        &observed_src_partitions,
                                        checked.is_some(),
                                        observed_parent_gen,
                                        outcome,
                                    )
                                    .await;
                            }
                            Err(ZulufsError::Busy(_)) if Instant::now() < remove_deadline => {
                                tokio::time::sleep(Duration::from_millis(50)).await;
                                continue;
                            }
                            Err(e) => return Err(e),
                        }
                    }
                }
            } else if src_entry.file_type == FileType::Directory && locked_dirs.is_empty() {
                force_lock_recheck = false;
                // Never issue `RemoveSrc` while directory rename locks are unheld after an earlier
                // transient `Busy` re-acquire failure.
                let acq_start_ms = now_wall_ms();
                if req.src_parent == req.dst_parent {
                    match self
                        .acquire_same_parent_dir_rename_locks(
                            intent_id,
                            src_entry.inode_id,
                            req.dst_parent,
                            DIR_RENAME_LOCK_LEASE_MS,
                        )
                        .await
                    {
                        Ok(new_locked) => {
                            locked_dirs = new_locked;
                            lock_renewed_at = Instant::now();
                            let new_exp = acq_start_ms.saturating_add(DIR_RENAME_LOCK_LEASE_MS);
                            lock_exp_ms = Some(new_exp);
                            if self.is_leader() {
                                let _ = self
                                    .propose_internal(NamespaceCmd::RenewRenameIntent {
                                        intent_id,
                                        new_expires_at_ms: new_exp,
                                        locked_dirs: Some(locked_dirs.clone()),
                                    })
                                    .await;
                            }
                        }
                        Err(ZulufsError::Busy(_)) if Instant::now() < remove_deadline => {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            continue;
                        }
                        Err(e) => return Err(e),
                    }
                } else {
                    match self
                        .acquire_and_verify_dir_rename_locks_inner(
                            intent_id,
                            src_entry.inode_id,
                            req.dst_parent,
                            DIR_RENAME_LOCK_LEASE_MS,
                            false,
                        )
                        .await
                    {
                        Ok(DirLockVerify::Locked(new_locked)) => {
                            locked_dirs = new_locked;
                            lock_renewed_at = Instant::now();
                            let new_exp = acq_start_ms.saturating_add(DIR_RENAME_LOCK_LEASE_MS);
                            lock_exp_ms = Some(new_exp);
                            if self.is_leader() {
                                let _ = self
                                    .propose_internal(NamespaceCmd::RenewRenameIntent {
                                        intent_id,
                                        new_expires_at_ms: new_exp,
                                        locked_dirs: Some(locked_dirs.clone()),
                                    })
                                    .await;
                            }
                        }
                        Ok(
                            outcome @ (DirLockVerify::Cycle
                            | DirLockVerify::DepthExceeded
                            | DirLockVerify::ParentGone),
                        ) => {
                            return self
                                .abort_cyclic_dir_rename_in_coordinator(
                                    intent_id,
                                    &req,
                                    src_entry.inode_id,
                                    &observed_src_partitions,
                                    checked.is_some(),
                                    observed_parent_gen,
                                    outcome,
                                )
                                .await;
                        }
                        Err(ZulufsError::Busy(_)) if Instant::now() < remove_deadline => {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            continue;
                        }
                        Err(e) => return Err(e),
                    }
                }
            }
            if src_entry.file_type == FileType::Directory && req.src_parent != req.dst_parent {
                let other_shards: Vec<zulufs_common::HomeShardId> = observed_src_partitions
                    .iter()
                    .copied()
                    .filter(|&s| s != cur_src_shard)
                    .collect();
                if !other_shards.is_empty() {
                    match self
                        .probe_rename_src_state_across_shards(intent_id, &other_shards)
                        .await
                    {
                        Ok(zulufs_common::RenameSrcDedupState::Removed) => {
                            removed_src = true;
                            break;
                        }
                        Ok(zulufs_common::RenameSrcDedupState::Aborted) => {
                            return Err(ZulufsError::Busy(
                                "cross-shard rename aborted concurrently by recovery sweep".into(),
                            ));
                        }
                        Ok(zulufs_common::RenameSrcDedupState::Absent) => {}
                        Err(_) if Instant::now() < remove_deadline => continue,
                        Err(e) => return Err(e),
                    }
                }
            }
            let remove_req = zulufs_common::CrossShardRenameCommitReq {
                action: match checked.as_ref() {
                    Some(g) => zulufs_common::CrossShardRenameAction::RemoveSrcChecked {
                        intent_id,
                        src_parent: req.src_parent,
                        src_name: req.src_name.clone(),
                        expected_inode: src_entry.inode_id,
                        caller_uid: g.caller_uid,
                        dir_lock_expires_at_ms: lock_exp_ms,
                    },
                    None => zulufs_common::CrossShardRenameAction::RemoveSrc {
                        intent_id,
                        src_parent: req.src_parent,
                        src_name: req.src_name.clone(),
                        expected_inode: src_entry.inode_id,
                        dir_lock_expires_at_ms: lock_exp_ms,
                    },
                },
            };
            let rm_res: zulufs_common::Result<zulufs_common::CrossShardRenameCommitResp> =
                if cur_src_shard == self_shard {
                    self.cross_shard_rename_commit(remove_req).await
                } else {
                    self.call_remote_shard(
                        cur_src_shard,
                        RpcOpCode::NsCrossShardRenameCommit,
                        true,
                        &remove_req,
                    )
                    .await
                };
            match rm_res {
                Ok(_) => {
                    removed_src = true;
                    break;
                }
                Err(ZulufsError::StaleDirPartitionEpoch { .. })
                    if rm_attempt < 31 || Instant::now() < remove_deadline =>
                {
                    continue;
                }
                Err(ZulufsError::Busy(_))
                    if src_entry.file_type == FileType::Directory
                        && Instant::now() < remove_deadline =>
                {
                    force_lock_recheck = true;
                    continue;
                }
                Err(ZulufsError::StaleHandle(_)) => {
                    return Err(ZulufsError::Busy(
                        "cross-shard rename aborted concurrently by recovery sweep".into(),
                    ));
                }
                Err(e) => return Err(e),
            }
        }
        if !removed_src {
            return Err(ZulufsError::Busy(
                "cross-shard rename RemoveSrc exceeded partition split retries".into(),
            ));
        }

        let stage_parent_update = needs_parent_update;
        if stage_parent_update && !locked_dirs.is_empty() {
            if self
                .renew_dir_rename_locks(intent_id, &locked_dirs, DIR_RENAME_LOCK_LEASE_MS)
                .await
                .is_ok()
            {
                lock_renewed_at = Instant::now();
            } else {
                locked_dirs.clear();
                let acq_start_ms = now_wall_ms();
                match self
                    .acquire_and_verify_dir_rename_locks_inner(
                        intent_id,
                        src_entry.inode_id,
                        req.dst_parent,
                        DIR_RENAME_LOCK_LEASE_MS,
                        false,
                    )
                    .await
                {
                    Ok(DirLockVerify::Locked(new_locked)) => {
                        let new_exp = acq_start_ms.saturating_add(DIR_RENAME_LOCK_LEASE_MS);
                        locked_dirs = new_locked;
                        lock_renewed_at = Instant::now();
                        if self.is_leader() {
                            let _ = self
                                .propose_internal(NamespaceCmd::RenewRenameIntent {
                                    intent_id,
                                    new_expires_at_ms: new_exp,
                                    locked_dirs: Some(locked_dirs.clone()),
                                })
                                .await;
                        }
                    }
                    Ok(
                        outcome @ (DirLockVerify::Cycle
                        | DirLockVerify::DepthExceeded
                        | DirLockVerify::ParentGone),
                    ) => {
                        let dst_matches = self
                            .check_dentry_matches_any_shard(
                                req.dst_parent,
                                &req.dst_name,
                                src_entry.inode_id,
                            )
                            .await?;
                        if !dst_matches {
                            if self.is_leader() {
                                let _ = self
                                    .propose_internal(NamespaceCmd::ClearRenameIntent {
                                        intent_id,
                                        stage_parent_update_outbox: false,
                                    })
                                    .await;
                            }
                            return Ok(());
                        }
                        if matches!(outcome, DirLockVerify::Cycle) {
                            match self
                                .try_compensate_post_remove_src_cycle(
                                    intent_id,
                                    req.src_parent,
                                    &req.src_name,
                                    req.dst_parent,
                                    &req.dst_name,
                                    src_entry.inode_id,
                                    observed_parent_gen,
                                    true,
                                )
                                .await
                            {
                                Ok(CompensateCycleOutcome::Compensated(comp_locks)) => {
                                    if self.is_leader()
                                        && self
                                            .propose_internal(NamespaceCmd::ClearRenameIntent {
                                                intent_id,
                                                stage_parent_update_outbox: false,
                                            })
                                            .await
                                            .is_ok()
                                    {
                                        let mut to_release = locked_dirs;
                                        to_release.extend(comp_locks);
                                        to_release.sort_by_key(|ino| ino.as_raw());
                                        to_release.dedup();
                                        if !to_release.is_empty() {
                                            self.release_dir_rename_locks(intent_id, &to_release)
                                                .await;
                                        }
                                    }
                                    return Err(ZulufsError::InvalidArgument(
                                        "cross-shard rename cycle detected after lock expiry; compensated back to source"
                                            .into(),
                                    ));
                                }
                                Ok(CompensateCycleOutcome::DstAlreadyGone(comp_locks)) => {
                                    if self.is_leader()
                                        && self
                                            .propose_internal(NamespaceCmd::ClearRenameIntent {
                                                intent_id,
                                                stage_parent_update_outbox: false,
                                            })
                                            .await
                                            .is_ok()
                                    {
                                        let mut to_release = locked_dirs;
                                        to_release.extend(comp_locks);
                                        to_release.sort_by_key(|ino| ino.as_raw());
                                        to_release.dedup();
                                        if !to_release.is_empty() {
                                            self.release_dir_rename_locks(intent_id, &to_release)
                                                .await;
                                        }
                                    }
                                    return Ok(());
                                }
                                Ok(CompensateCycleOutcome::CannotCompensate) | Err(_) => {}
                            }
                        }
                        // Preserve durable `b"M/"` saga until parent update or compensation succeeds.
                        return Err(ZulufsError::Busy(
                            "cross-shard rename pending parent-update recovery after lock expiry"
                                .into(),
                        ));
                    }
                    Err(e) => return Err(e),
                }
            }
        }
        let _ = self
            .propose_internal(NamespaceCmd::ClearRenameIntent {
                intent_id,
                stage_parent_update_outbox: stage_parent_update,
            })
            .await?;
        let mut has_pending_parent_update = false;
        if stage_parent_update {
            for flush_attempt in 0..5u8 {
                if flush_attempt > 0 {
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    if !locked_dirs.is_empty()
                        && lock_renewed_at.elapsed() >= DIR_RENAME_LOCK_RENEW_INTERVAL
                        && self
                            .renew_dir_rename_locks(
                                intent_id,
                                &locked_dirs,
                                DIR_RENAME_LOCK_LEASE_MS,
                            )
                            .await
                            .is_ok()
                    {
                        lock_renewed_at = Instant::now();
                    }
                }
                self.flush_pending_outbox_best_effort().await;
                has_pending_parent_update =
                    match self.kv.scan_prefix(self.cfs.state_cf, PREFIX_OUTBOX).await {
                        Ok(rows) => rows.into_iter().any(|(_k, v)| {
                            schema::decode_persisted_outbox_item(&v).is_ok_and(|item| {
                                matches!(
                                    item.op,
                                    zulufs_common::CrossShardOutboxOp::UpdateDirParent {
                                        dir_ino,
                                        ..
                                    } if dir_ino == src_entry.inode_id
                                )
                            })
                        }),
                        Err(_) => true,
                    };
                if !has_pending_parent_update {
                    break;
                }
            }
        }
        if !locked_dirs.is_empty() && !has_pending_parent_update {
            self.release_dir_rename_locks(intent_id, &locked_dirs).await;
        }
        Ok(())
    }

    pub async fn symlink(&self, req: SymlinkReq) -> zulufs_common::Result<InodeAttrResp> {
        let raw = self.propose_quota_aware(NamespaceCmd::Symlink(req)).await?;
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
        fsm::validate_name(&req.new_name)?;
        let _ = self.ensure_linearizable_leader().await?;
        let self_shard = self.fsm.config().home_shard;
        let dst_h16 = dir_name_hash16(req.new_name.as_bytes());
        let dst_dm = self.fetch_dir_meta_any_shard(req.new_parent).await?;
        let dst_part_shard = dst_dm
            .shard_for_hash16(dst_h16)
            .unwrap_or(req.new_parent.home_shard());
        if req.inode_id.home_shard() == self_shard && dst_part_shard == self_shard {
            let raw = self.propose_internal(NamespaceCmd::Link(req)).await?;
            return zulufs_common::decode_compact(&raw);
        }
        let dst_part_dm = self
            .fetch_partition_shard_dir_meta(req.new_parent, dst_part_shard, &dst_dm)
            .await?;
        dir_partition::validate_partition_writable(
            dst_part_shard,
            &dst_part_dm,
            dst_h16,
            now_wall_ms(),
        )?;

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
        if ga.attr.nlink == 0 {
            return Err(ZulufsError::EntryNotFound(format!(
                "cannot hardlink unlinked inode {:?}",
                req.inode_id
            )));
        }
        if ga.attr.file_type == FileType::Directory {
            return Err(ZulufsError::IsADirectory(req.new_name));
        }
        if ga.attr.quota_root_ino != dst_dm.quota_root_ino {
            return Err(ZulufsError::UnsupportedOperation(
                "cannot hard-link inode across distinct directory quota domains".into(),
            ));
        }

        let target_sh = req.inode_id.home_shard();
        let intent_id = self.alloc_saga_id().await?;
        let (inc_op_id, _inc_guard) = self.begin_outbox_saga(target_sh).await?;
        // Pre-reserve the compensating `RollbackIncrementNlink` saga sequence AND persist
        // `LinkIntentRecord` (`b"ML/{intent_id}"`, `ADR-0013`) BEFORE `IncrementNlink` so
        // `InsertLink` errors, leader step-downs, and `SIGKILL` crashes all converge cleanly!
        let (dec_op_id, _dec_guard) = self.begin_outbox_saga(target_sh).await?;
        let link_intent = LinkIntentRecord {
            intent_id,
            inc_op_id,
            dec_op_id,
            inode_id: req.inode_id,
            quota_root_ino: ga.attr.quota_root_ino,
            new_parent: req.new_parent,
            new_name: req.new_name.clone(),
            dst_partition_shard: dst_part_shard,
            tried_dst_shards: vec![dst_part_shard],
            expires_at_ms: now_wall_ms().saturating_add(5_000),
        };
        let _ = self
            .propose_internal(NamespaceCmd::RecordLinkIntent(link_intent.clone()))
            .await?;

        let wm = self.current_sender_ack_watermark().await.ok();
        let inc_req = zulufs_common::ApplyOutboxOpReq {
            item: zulufs_common::CrossShardOutboxItem {
                op_id: inc_op_id,
                target_shard: target_sh,
                op: zulufs_common::CrossShardOutboxOp::IncrementNlink {
                    inode_id: req.inode_id,
                },
            },
            sender_acked_watermark: wm,
        };
        let inc_res: zulufs_common::Result<()> = if target_sh == self_shard {
            self.apply_outbox_op(inc_req).await
        } else {
            self.call_remote_shard(target_sh, RpcOpCode::NsApplyOutboxOp, true, &inc_req)
                .await
        };
        if let Err(inc_err) = inc_res {
            self.rollback_aborted_link_intent(
                intent_id,
                inc_op_id,
                dec_op_id,
                target_sh,
                req.inode_id,
                ga.attr.quota_root_ino,
            )
            .await;
            return Err(inc_err);
        }

        let mut cur_dst_shard = dst_part_shard;
        let mut recorded_dst_shards = vec![dst_part_shard];
        let mut ins_res: zulufs_common::Result<zulufs_common::CrossShardRenameCommitResp> =
            Err(ZulufsError::Busy(
                "cross-shard link InsertLink exceeded partition split retries".into(),
            ));
        for ins_attempt in 0..16u8 {
            if let Err(leader_err) = self.ensure_linearizable_leader().await {
                ins_res = Err(leader_err);
                break;
            }
            if ins_attempt > 0 {
                tokio::time::sleep(Duration::from_millis(15)).await;
                if let Ok(refreshed_dm) = self.fetch_dir_meta_any_shard(req.new_parent).await {
                    cur_dst_shard = refreshed_dm
                        .shard_for_hash16(dst_h16)
                        .unwrap_or(req.new_parent.home_shard());
                    if !recorded_dst_shards.contains(&cur_dst_shard) {
                        if let Err(rec_err) = self
                            .propose_internal(NamespaceCmd::UpdateLinkIntentDst {
                                intent_id,
                                dst_partition_shard: cur_dst_shard,
                            })
                            .await
                        {
                            ins_res = Err(rec_err);
                            break;
                        }
                        recorded_dst_shards.push(cur_dst_shard);
                    }
                }
            }
            let ins_req = zulufs_common::CrossShardRenameCommitReq {
                action: zulufs_common::CrossShardRenameAction::InsertLink {
                    intent_id,
                    dst_parent: req.new_parent,
                    dst_name: req.new_name.clone(),
                    entry: zulufs_common::DirEntry {
                        inode_id: req.inode_id,
                        file_type: ga.attr.file_type,
                        name: Bytes::from(req.new_name.clone()),
                    },
                },
            };
            let step_res = if cur_dst_shard == self_shard {
                self.cross_shard_rename_commit(ins_req).await
            } else {
                self.call_remote_shard(
                    cur_dst_shard,
                    RpcOpCode::NsCrossShardRenameCommit,
                    true,
                    &ins_req,
                )
                .await
            };
            match step_res {
                Ok(resp) => {
                    ins_res = Ok(resp);
                    break;
                }
                Err(e @ ZulufsError::StaleDirPartitionEpoch { .. }) if ins_attempt < 15 => {
                    ins_res = Err(e);
                    continue;
                }
                Err(e) => {
                    ins_res = Err(e);
                    break;
                }
            }
        }

        if let Err(err) = ins_res {
            // Probe & durably fence `b"NL/{intent_id}" = [2u8]` via `AbortLink` across EVERY
            // destination shard in `recorded_dst_shards` (covering ambiguous transport failures,
            // authoritative errors, and exhausted split retries): if `InsertLink` actually
            // committed on any attempted shard, `AbortLink` returns `overwritten: Some(_)` so we
            // NEVER falsely decrement `nlink` on a live hardlink, and otherwise every attempted
            // destination shard is fenced against delayed in-flight `InsertLink` packets!
            let mut already_installed = false;
            let mut all_fenced = true;
            for &dsh in &recorded_dst_shards {
                let abort_req = zulufs_common::CrossShardRenameCommitReq {
                    action: zulufs_common::CrossShardRenameAction::AbortLink {
                        intent_id,
                        dst_parent: req.new_parent,
                        dst_name: req.new_name.clone(),
                        expected_inode: req.inode_id,
                    },
                };
                let abort_res: zulufs_common::Result<zulufs_common::CrossShardRenameCommitResp> =
                    if dsh == self_shard && self.is_leader() {
                        match self.cross_shard_rename_commit(abort_req.clone()).await {
                            Ok(r) => Ok(r),
                            Err(ZulufsError::NotLeader { .. }) => {
                                self.call_remote_shard(
                                    dsh,
                                    RpcOpCode::NsCrossShardRenameCommit,
                                    true,
                                    &abort_req,
                                )
                                .await
                            }
                            Err(e) => Err(e),
                        }
                    } else {
                        self.call_remote_shard(
                            dsh,
                            RpcOpCode::NsCrossShardRenameCommit,
                            true,
                            &abort_req,
                        )
                        .await
                    };
                match abort_res {
                    Ok(resp) if resp.overwritten.is_some() => {
                        already_installed = true;
                        break;
                    }
                    Ok(_) => {}
                    Err(_) => {
                        all_fenced = false;
                    }
                }
            }

            if already_installed {
                if self.is_leader() {
                    let _ = self
                        .propose_internal(NamespaceCmd::ClearLinkIntent {
                            intent_id,
                            stage_rollback_outbox: false,
                            required_fenced_shards: None,
                        })
                        .await;
                }
                let mut updated = ga.attr;
                updated.nlink = updated.nlink.saturating_add(1);
                return Ok(updated);
            }

            if all_fenced {
                self.rollback_aborted_link_intent(
                    intent_id,
                    inc_op_id,
                    dec_op_id,
                    target_sh,
                    req.inode_id,
                    ga.attr.quota_root_ino,
                )
                .await;
            }
            return Err(err);
        }

        let _ = self
            .propose_internal(NamespaceCmd::ClearLinkIntent {
                intent_id,
                stage_rollback_outbox: false,
                required_fenced_shards: None,
            })
            .await;

        let mut updated = ga.attr;
        updated.nlink = updated.nlink.saturating_add(1);
        Ok(updated)
    }

    async fn rollback_aborted_link_intent(
        &self,
        intent_id: u64,
        inc_op_id: u64,
        dec_op_id: u64,
        target_sh: zulufs_common::HomeShardId,
        inode_id: InodeId,
        quota_root_ino: Option<InodeId>,
    ) {
        let self_shard = self.fsm.config().home_shard;
        let dec_wm = if self.is_leader() {
            self.current_sender_ack_watermark().await.ok()
        } else {
            None
        };
        let dec_req = zulufs_common::ApplyOutboxOpReq {
            item: zulufs_common::CrossShardOutboxItem {
                op_id: dec_op_id,
                target_shard: target_sh,
                op: zulufs_common::CrossShardOutboxOp::RollbackIncrementNlink {
                    inode_id,
                    inc_op_id,
                    quota_root_ino,
                },
            },
            sender_acked_watermark: dec_wm,
        };
        let mut rb_ok = false;
        for rb_attempt in 0..8u8 {
            rb_ok = if target_sh == self_shard && self.is_leader() {
                match self.apply_outbox_op(dec_req.clone()).await {
                    Ok(()) => true,
                    Err(ZulufsError::NotLeader { .. }) => self
                        .call_remote_shard::<_, ()>(
                            target_sh,
                            RpcOpCode::NsApplyOutboxOp,
                            true,
                            &dec_req,
                        )
                        .await
                        .is_ok(),
                    Err(_) => false,
                }
            } else {
                self.call_remote_shard::<_, ()>(
                    target_sh,
                    RpcOpCode::NsApplyOutboxOp,
                    true,
                    &dec_req,
                )
                .await
                .is_ok()
            };
            if rb_ok {
                break;
            }
            if rb_attempt < 7 {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
        if self.is_leader() {
            let _ = self
                .propose_internal(NamespaceCmd::ClearLinkIntent {
                    intent_id,
                    stage_rollback_outbox: !rb_ok,
                    required_fenced_shards: None,
                })
                .await;
            if !rb_ok {
                self.flush_pending_outbox_best_effort().await;
            }
        }
    }

    pub async fn reserve_chunks(
        &self,
        req: ReserveChunksReq,
    ) -> zulufs_common::Result<ReserveChunksResp> {
        let raw = self
            .propose_quota_aware(NamespaceCmd::ReserveChunks(req))
            .await?;
        zulufs_common::decode_compact(&raw)
    }

    pub(crate) fn node_secret(&self) -> [u8; 32] {
        self.node_secret
    }

    pub async fn current_shard_write_cap_epoch(&self) -> zulufs_common::Result<u64> {
        m5_enterprise::load_shard_write_cap_epoch(self.kv.as_ref(), self.cfs).await
    }

    pub async fn linearizable_shard_write_cap_epoch(&self) -> zulufs_common::Result<u64> {
        let _ = self.ensure_linearizable_leader().await?;
        self.current_shard_write_cap_epoch().await
    }

    pub async fn current_write_cap_revocation_snapshot(
        &self,
    ) -> zulufs_common::Result<(u64, Vec<(InodeId, u64, u64)>)> {
        let epoch = self.current_shard_write_cap_epoch().await?;
        let now_ms = now_wall_ms();
        let cur_term = self.raft.metrics().borrow().current_term;
        let cur_reload = self.fsm.reload_gen.load(Ordering::Acquire);
        let needs_hydrate =
            *self.revocation_cache_hydrated_key.lock() != Some((cur_term, cur_reload));
        if needs_hydrate {
            // Hydrate unexpired durable `b"CG/"` revocation floors once per leader term / snapshot
            // reload so repeated `PlacementGetPeerAuthKey` calls never re-scan RocksDB.
            let legacy_retention_until_ms =
                now_ms.saturating_add(m5_enterprise::INODE_WRITE_CAP_REVOKE_RETENTION_MS);
            let rows = self
                .kv
                .scan_prefix(self.cfs.state_cf, PREFIX_INODE_WRITE_CAP_GEN)
                .await?;
            let mut map = self.recent_inode_revocations.lock();
            map.retain(|_, (_, exp)| *exp > now_ms);
            for (k, v) in rows {
                if k.len() == 11
                    && let Some((cap_gen, exp_opt)) =
                        m5_enterprise::decode_inode_write_cap_gen_record(&v)
                    && cap_gen > 0
                {
                    let exp_ms = match exp_opt {
                        Some(exp) if exp <= now_ms => continue,
                        Some(exp) => exp,
                        None => legacy_retention_until_ms,
                    };
                    let ino =
                        InodeId::from_raw(u64::from_be_bytes(k[3..11].try_into().expect("8")));
                    map.entry(ino)
                        .and_modify(|(cur_gen, cur_exp)| {
                            *cur_gen = (*cur_gen).max(cap_gen);
                            *cur_exp = (*cur_exp).max(exp_ms);
                        })
                        .or_insert((cap_gen, exp_ms));
                }
            }
            drop(map);
            *self.revocation_cache_hydrated_key.lock() = Some((cur_term, cur_reload));
        }
        let floors = {
            let mut map = self.recent_inode_revocations.lock();
            map.retain(|_, (_, exp)| *exp > now_ms);
            map.iter()
                .filter(|(_, (cap_gen, _))| *cap_gen > 0)
                .map(|(&ino, &(cap_gen, exp_ms))| (ino, cap_gen, exp_ms))
                .collect()
        };
        Ok((epoch, floors))
    }

    pub async fn linearizable_write_cap_revocation_snapshot(
        &self,
    ) -> zulufs_common::Result<(u64, Vec<(InodeId, u64, u64)>)> {
        let _ = self.ensure_linearizable_leader().await?;
        self.current_write_cap_revocation_snapshot().await
    }

    pub(crate) fn has_raft_membership(&self) -> bool {
        self.raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .voter_ids()
            .next()
            .is_some()
    }

    async fn ensure_shard_write_cap_epoch_pushed(
        &self,
        fail_closed: bool,
    ) -> zulufs_common::Result<()> {
        let cur_epoch = self.current_shard_write_cap_epoch().await?;
        if cur_epoch == 0 || self.acked_shard_write_cap_epoch.load(Ordering::Acquire) >= cur_epoch {
            return Ok(());
        }
        let all_acked = self
            .push_storage_write_cap_revoke(None, Some(cur_epoch), fail_closed)
            .await?;
        if all_acked {
            self.acked_shard_write_cap_epoch
                .fetch_max(cur_epoch, Ordering::AcqRel);
        }
        Ok(())
    }

    pub async fn flush_pending_shard_write_cap_epoch(&self) -> zulufs_common::Result<()> {
        if !self.is_leader() {
            return Ok(());
        }
        self.ensure_shard_write_cap_epoch_pushed(false).await
    }

    async fn push_storage_write_cap_revoke(
        &self,
        inode_min: Option<(InodeId, u64)>,
        shard_epoch: Option<u64>,
        fail_closed: bool,
    ) -> zulufs_common::Result<bool> {
        Box::pin(async move {
        let mut chain_table = if self.placement.is_leader() {
            self.placement.fsm().snapshot_chain_table().0
        } else {
            match fetch_chain_table(&self.placement, &self.transport, None, fail_closed).await {
                Ok(ct) => ct,
                Err(e) => {
                    if self.placement.placement_rpc_candidates().is_empty() {
                        self.placement.fsm().snapshot_chain_table().0
                    } else if fail_closed {
                        return Err(e);
                    } else {
                        return Ok(false);
                    }
                }
            }
        };
        let now_ms = now_wall_ms();
        let retention_until_ms = now_ms.saturating_add(180_000);
        if let Some((ino, min_gen)) = inode_min
            && min_gen > 0
        {
            let mut map = self.recent_inode_revocations.lock();
            if map.len() >= 4096 {
                map.retain(|_, (_, exp)| *exp > now_ms);
            }
            map.entry(ino)
                .and_modify(|(g, exp)| {
                    *g = (*g).max(min_gen);
                    *exp = (*exp).max(retention_until_ms);
                })
                .or_insert((min_gen, retention_until_ms));
        }
        if chain_table.targets.is_empty() {
            return Ok(true);
        }
        let req = zulufs_common::StorageRevokeWriteCapReq {
            shard_id: self.fsm.config().home_shard,
            inode_min_cap_gen: inode_min,
            min_shard_cap_epoch: shard_epoch,
            retention_until_ms,
        };
        let inner = zulufs_common::encode_compact(&req)?;
        let meta_seed = graveyard_gc::ZeroizingSecret(
            zulufs_common::derive_meta_storage_signing_seed(&self.node_secret),
        );
        let mut refreshed_once = false;
        let mut all_acked = true;
        let mut targets: Vec<_> = chain_table
            .targets
            .values()
            .filter(|t| t.state != zulufs_common::TargetState::EvictedRebuilding)
            .cloned()
            .collect();
        let mut idx = 0usize;
        while idx < targets.len() {
            let tinfo = targets[idx].clone();
            let ep = EndpointAddr::from(tinfo.endpoint.as_str());
            let mut hdr = WireFrameHeader::new(
                RpcOpCode::StorageRevokeWriteCap as u16,
                zulufs_common::WIRE_FLAG_HAS_AUTH_ENVELOPE,
                0,
                zulufs_common::ChainEpoch(chain_table.table_epoch),
                zulufs_common::ChunkVersion::ZERO,
                0,
                0,
            );
            let sealed = zulufs_common::seal_storage_peer_payload(
                zulufs_common::StoragePeerSender::Meta,
                &meta_seed.0,
                tinfo.target_id,
                RpcOpCode::StorageRevokeWriteCap as u16,
                hdr.auth_context(),
                now_wall_ms(),
                &inner,
            );
            hdr.payload_len = sealed.len() as u32;
            let res = tokio::time::timeout(
                Duration::from_secs(3),
                self.transport.call_rpc(&ep, hdr, Bytes::from(sealed)),
            )
            .await;
            match res {
                Ok(Ok(_)) => {
                    idx += 1;
                }
                Ok(Err(ZulufsError::UnsupportedOperation(_))) => {
                    tracing::warn!(
                        target_id = tinfo.target_id.0,
                        "StorageTarget does not support StorageRevokeWriteCap; skipping for rolling upgrade"
                    );
                    idx += 1;
                }
                Ok(Err(ZulufsError::InvalidArgument(ref msg)))
                    if msg.contains("unknown storage op_code")
                        || msg.contains("unsupported StorageRpcServer op_code") =>
                {
                    tracing::warn!(
                        target_id = tinfo.target_id.0,
                        "StorageTarget does not support StorageRevokeWriteCap; skipping for rolling upgrade"
                    );
                    idx += 1;
                }
                Ok(Err(err)) => {
                    if !refreshed_once {
                        let fresh_opt = if self.placement.is_leader() {
                            Some(self.placement.fsm().snapshot_chain_table().0)
                        } else {
                            fetch_chain_table(&self.placement, &self.transport, None, true)
                                .await
                                .ok()
                        };
                        if let Some(fresh) = fresh_opt {
                            refreshed_once = true;
                            chain_table = fresh;
                            targets = chain_table
                                .targets
                                .values()
                                .filter(|t| {
                                    t.state != zulufs_common::TargetState::EvictedRebuilding
                                })
                                .cloned()
                                .collect();
                            all_acked = true;
                            idx = 0;
                            continue;
                        }
                    }
                    if fail_closed {
                        return Err(err);
                    }
                    all_acked = false;
                    idx += 1;
                }
                Err(_) => {
                    if !refreshed_once {
                        let fresh_opt = if self.placement.is_leader() {
                            Some(self.placement.fsm().snapshot_chain_table().0)
                        } else {
                            fetch_chain_table(&self.placement, &self.transport, None, true)
                                .await
                                .ok()
                        };
                        if let Some(fresh) = fresh_opt {
                            refreshed_once = true;
                            chain_table = fresh;
                            targets = chain_table
                                .targets
                                .values()
                                .filter(|t| {
                                    t.state != zulufs_common::TargetState::EvictedRebuilding
                                })
                                .cloned()
                                .collect();
                            all_acked = true;
                            idx = 0;
                            continue;
                        }
                    }
                    if fail_closed {
                        return Err(ZulufsError::TransportClosed(format!(
                            "StorageRevokeWriteCap timed out on {:?} ({})",
                            tinfo.target_id, tinfo.endpoint
                        )));
                    }
                    all_acked = false;
                    idx += 1;
                }
            }
        }
        Ok(all_acked)
        })
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn propose_local_rename_with_cap_revocation(
        &self,
        src_parent: InodeId,
        src_name: &str,
        dst_parent: InodeId,
        dst_name: &str,
        src_dm: &zulufs_common::DirMeta,
        dst_dm: &zulufs_common::DirMeta,
        is_seal: bool,
        cmd: NamespaceCmd,
    ) -> zulufs_common::Result<Vec<u8>> {
        Box::pin(async move {
            let src_h16 = dir_name_hash16(src_name.as_bytes());
            let dst_h16 = dir_name_hash16(dst_name.as_bytes());
            let mut forced_inos: std::collections::BTreeSet<InodeId> =
                std::collections::BTreeSet::new();
            for _attempt in 0..6u8 {
                let mut cand_set = forced_inos.clone();
                if let Ok(Some(de)) = self
                    .kv
                    .get_dentry(self.cfs.dir_cf, src_parent, src_h16, src_name.as_bytes())
                    .await
                    && let Ok(Some(attr)) = self
                        .fsm
                        .load_inode(self.kv.as_ref(), self.cfs, de.inode_id)
                        .await
                    && attr.file_type == FileType::Regular
                    && (src_dm.quota_root_ino != dst_dm.quota_root_ino
                        || attr.quota_root_ino != dst_dm.quota_root_ino
                        || (is_seal && attr.quota_root_ino.is_some()))
                {
                    cand_set.insert(de.inode_id);
                }
                if let Ok(Some(dst_de)) = self
                    .kv
                    .get_dentry(self.cfs.dir_cf, dst_parent, dst_h16, dst_name.as_bytes())
                    .await
                    && let Ok(Some(dst_attr)) = self
                        .fsm
                        .load_inode(self.kv.as_ref(), self.cfs, dst_de.inode_id)
                        .await
                    && dst_attr.file_type == FileType::Regular
                    && dst_attr.nlink <= 1
                    && dst_attr.quota_root_ino.is_some()
                {
                    cand_set.insert(dst_de.inode_id);
                }
                let cands: Vec<InodeId> = cand_set.into_iter().collect();
                let _stripe_guards = self.lock_write_cap_freeze_stripes(&cands).await;
                let frozen = self.freeze_and_revoke_inodes(&cands, 30_000).await?;
                match self.propose_quota_aware(cmd.clone()).await {
                    Ok(raw) => {
                        self.unfreeze_inodes_if_still_frozen(&frozen).await;
                        return Ok(raw);
                    }
                    Err(ZulufsError::StaleHandle(ref msg))
                        if msg.starts_with("WRITE_CAP_REVOKE_REQUIRED:") =>
                    {
                        self.unfreeze_inodes_if_still_frozen(&frozen).await;
                        if let Some(raw_id) = msg
                            .strip_prefix("WRITE_CAP_REVOKE_REQUIRED:")
                            .and_then(|s| s.parse::<u64>().ok())
                        {
                            forced_inos.insert(InodeId::from_raw(raw_id));
                        }
                    }
                    Err(e) => {
                        self.unfreeze_inodes_if_still_frozen(&frozen).await;
                        return Err(e);
                    }
                }
            }
            Err(ZulufsError::Busy(
                "local rename write-capability revocation contended; retry".into(),
            ))
        })
        .await
    }

    pub async fn reserve_chunks_v2(
        &self,
        req: zulufs_common::ReserveChunksV2Req,
    ) -> zulufs_common::Result<ReserveChunksV2Resp> {
        let inode_id = req.inode_id;
        let target_chunk_idx = req.target_chunk_idx;
        let raw = self
            .propose_quota_aware(NamespaceCmd::ReserveChunksV2(req))
            .await?;
        let (mut resp, cap_gen, shard_cap_epoch, stripe_seed, override_current_chain): (
            ReserveChunksV2Resp,
            u64,
            u64,
            zulufs_common::StripeSeed,
            Option<zulufs_common::ChainId>,
        ) = zulufs_common::decode_compact(&raw)?;
        let authorized_chain = match override_current_chain {
            Some(c) => c,
            None => match graveyard_gc::resolve_default_hrw_chain(
                &self.placement,
                &self.transport,
                stripe_seed,
                ChunkId::new(inode_id, target_chunk_idx),
            )
            .await
            {
                Ok(c) => c,
                Err(ZulufsError::EntryNotFound(_))
                    if self.placement.fsm().snapshot_chain_table().1 == 0 =>
                {
                    zulufs_common::ChainId(0)
                }
                Err(e) => return Err(e),
            },
        };
        let cap_key = graveyard_gc::ZeroizingSecret(zulufs_common::derive_write_cap_signing_seed(
            &self.node_secret,
        ));
        let now_ms = zulufs_common::current_wall_ms();
        resp.write_cap = Some(match resp.paid_byte_limit {
            Some(lim) => zulufs_common::WriteCapToken::sign_with_flags(
                &cap_key.0,
                inode_id,
                target_chunk_idx,
                authorized_chain,
                resp.truncate_seq,
                cap_gen,
                shard_cap_epoch,
                0,
                lim,
                now_ms.saturating_add(zulufs_common::DEFAULT_FINITE_WRITE_CAP_TTL_MS),
            ),
            None => {
                let alloc_limit = u64::from(resp.alloc_map.reserved_upper_bound())
                    .saturating_mul(CHUNK_SIZE_BYTES as u64)
                    .max(resp.size);
                zulufs_common::WriteCapToken::sign_with_flags(
                    &cap_key.0,
                    inode_id,
                    target_chunk_idx,
                    authorized_chain,
                    resp.truncate_seq,
                    cap_gen,
                    shard_cap_epoch,
                    zulufs_common::WRITE_CAP_FLAG_UNLIMITED,
                    alloc_limit,
                    now_ms.saturating_add(zulufs_common::DEFAULT_UNLIMITED_WRITE_CAP_TTL_MS),
                )
            }
        });
        Ok(resp)
    }

    fn ensure_local_resource_shard(
        &self,
        op: &str,
        expected: zulufs_common::HomeShardId,
    ) -> zulufs_common::Result<()> {
        let local = self.fsm.config().home_shard;
        if expected != local {
            return Err(ZulufsError::InvalidArgument(format!(
                "{op} expected home shard {expected:?}, but local shard is {local:?}"
            )));
        }
        Ok(())
    }

    pub fn redirect_candidate_lease_ms(&self) -> u64 {
        self.redirect_candidate_lease_ms
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn set_redirect_candidate_lease_ms_for_test(&self, lease_ms: u64) {
        self.redirect_candidate_lease_ms
            .store(lease_ms.max(1), std::sync::atomic::Ordering::Release);
    }

    /// Expires abandoned `b"CR/"` redirect candidates whose lease has elapsed, pushes best-effort
    /// storage write-cap revocations, and leaves durable `DeleteChunkOnChain` tasks for GC.
    pub async fn sweep_expired_pending_redirects(&self) -> zulufs_common::Result<usize> {
        if !self.is_leader() {
            return Ok(0);
        }
        let now_ms = now_wall_ms();
        let rows = self
            .kv
            .scan_prefix(self.cfs.state_cf, PREFIX_PENDING_CHUNK_REDIRECT)
            .await?;
        let mut has_expired = false;
        for (k, v) in rows {
            if k.len() == 15
                && let Ok(pending) = zulufs_common::decode_compact::<PendingChunkRedirect>(&v)
                && pending.expires_at_ms <= now_ms
            {
                has_expired = true;
                break;
            }
        }
        if !has_expired {
            return Ok(0);
        }
        let raw = self
            .propose_internal(NamespaceCmd::ExpirePendingChunkRedirects { now_ms })
            .await?;
        let bumped: Vec<(InodeId, u64)> = zulufs_common::decode_compact(&raw)?;
        for &(ino, new_gen) in &bumped {
            let _ = self
                .push_storage_write_cap_revoke(Some((ino, new_gen)), None, false)
                .await;
        }
        Ok(bumped.len())
    }

    pub async fn authorize_chunk_redirect(
        &self,
        req: zulufs_common::AuthorizeChunkRedirectReq,
    ) -> zulufs_common::Result<zulufs_common::AuthorizeChunkRedirectResp> {
        if req.new_chain_id == zulufs_common::ChainId(0) || req.old_chain_id == req.new_chain_id {
            return Err(ZulufsError::InvalidArgument(
                "authorize_chunk_redirect requires non-zero new_chain_id != old_chain_id".into(),
            ));
        }
        let mut ct = if self.placement.is_leader() {
            self.placement.fsm().snapshot_chain_table().0
        } else {
            fetch_chain_table(
                &self.placement,
                &self.transport,
                Some(req.new_chain_id),
                false,
            )
            .await?
        };
        let needs_refresh = !ct.chains.contains_key(&req.old_chain_id)
            || ct
                .chains
                .get(&req.new_chain_id)
                .is_none_or(|e| e.read_only_degraded || e.members.is_empty());
        if needs_refresh
            && let Ok(fresh) = fetch_chain_table(
                &self.placement,
                &self.transport,
                Some(req.new_chain_id),
                true,
            )
            .await
        {
            ct = fresh;
        }
        if !ct.chains.contains_key(&req.old_chain_id) {
            return Err(ZulufsError::InvalidArgument(format!(
                "authorize_chunk_redirect unknown old_chain_id {:?}",
                req.old_chain_id
            )));
        }
        let Some(new_entry) = ct.chains.get(&req.new_chain_id) else {
            return Err(ZulufsError::InvalidArgument(format!(
                "authorize_chunk_redirect unknown new_chain_id {:?}",
                req.new_chain_id
            )));
        };
        if new_entry.read_only_degraded || new_entry.members.is_empty() {
            return Err(ZulufsError::NoSpaceSoftWatermark {
                slice_id: zulufs_common::SliceId(0),
                available_bytes: 0,
                required_bytes: 0,
            });
        }
        let attr = self
            .fsm
            .load_inode(self.kv.as_ref(), self.cfs, req.chunk_id.inode_id)
            .await?
            .ok_or_else(|| ZulufsError::EntryNotFound(format!("{:?}", req.chunk_id.inode_id)))?;
        let default_chain = graveyard_gc::resolve_default_hrw_chain(
            &self.placement,
            &self.transport,
            attr.stripe_seed,
            req.chunk_id,
        )
        .await?;
        let lease_ms = self.redirect_candidate_lease_ms().max(1);
        let is_candidate_switch = if let Ok(Some(raw_cr)) = self
            .kv
            .get(
                self.cfs.state_cf,
                &encode_pending_chunk_redirect_key(req.chunk_id),
            )
            .await
            && let Ok(pending) = zulufs_common::decode_compact::<PendingChunkRedirect>(&raw_cr)
        {
            pending.expires_at_ms > now_wall_ms() && pending.candidate_chain != req.new_chain_id
        } else {
            false
        };
        if is_candidate_switch {
            const MAX_REDIRECT_SUPERSEDES_PER_WINDOW: u8 = 2;
            let window = Duration::from_millis(lease_ms.max(1_000));
            let now_inst = Instant::now();
            let mut wins = self.redirect_supersede_windows.lock();
            if wins.len() >= 4096 {
                wins.retain(|_, (started, _)| now_inst.duration_since(*started) < window);
            }
            let entry = wins.entry(req.chunk_id).or_insert((now_inst, 0));
            if now_inst.duration_since(entry.0) >= window {
                *entry = (now_inst, 1);
            } else if entry.1 >= MAX_REDIRECT_SUPERSEDES_PER_WINDOW {
                return Err(ZulufsError::Busy(format!(
                    "redirect candidate supersession rate-limited for {:?}; retry after lease window",
                    req.chunk_id
                )));
            } else {
                entry.1 = entry.1.saturating_add(1);
            }
        }
        let new_chain_lock = self.chunk_chain_delete_lock_for(req.new_chain_id, req.chunk_id);
        let new_chain_guard = new_chain_lock.try_lock().map_err(|_| {
            ZulufsError::Busy(format!(
                "candidate chain {:?} cleanup in progress for {:?}; retry or select another chain",
                req.new_chain_id, req.chunk_id
            ))
        })?;
        let raw = self
            .propose_quota_aware(NamespaceCmd::AuthorizeChunkRedirect {
                req: req.clone(),
                default_chain,
                lease_ms,
            })
            .await?;
        drop(new_chain_guard);
        type AuthorizeRedirectOutcome = (
            Option<u64>,
            u64,
            u32,
            u64,
            u64,
            Option<u64>,
            Option<(zulufs_common::ChainId, u32, u64)>,
            u64,
            bool,
        );
        let (
            paid_byte_limit,
            alloc_limit,
            truncate_seq,
            cap_gen,
            shard_cap_epoch,
            bumped_cap_gen,
            superseded,
            candidate_expires_at_ms,
            aborted_expired,
        ): AuthorizeRedirectOutcome = zulufs_common::decode_compact(&raw)?;
        if let Some(new_gen) = bumped_cap_gen {
            self.push_storage_write_cap_revoke(Some((req.chunk_id.inode_id, new_gen)), None, true)
                .await?;
        }
        if let Some((old_cand, cutoff, task_id)) = superseded {
            let old_chain_lock = self.chunk_chain_delete_lock_for(old_cand, req.chunk_id);
            let _old_chain_guard = old_chain_lock.lock().await;
            let q_key = encode_u64_key(b"Q/", task_id);
            if self
                .kv
                .get(self.cfs.state_cf, &q_key)
                .await
                .ok()
                .flatten()
                .is_some()
            {
                let del_ok = match graveyard_gc::send_storage_delete(
                    &self.transport,
                    &ct,
                    old_cand,
                    req.chunk_id,
                    Some(cutoff),
                    &self.node_secret,
                )
                .await
                {
                    Ok(()) => true,
                    Err(ZulufsError::StaleChainEpoch { .. }) => {
                        if let Ok(fresh) = fetch_chain_table(
                            &self.placement,
                            &self.transport,
                            Some(old_cand),
                            true,
                        )
                        .await
                        {
                            graveyard_gc::send_storage_delete(
                                &self.transport,
                                &fresh,
                                old_cand,
                                req.chunk_id,
                                Some(cutoff),
                                &self.node_secret,
                            )
                            .await
                            .is_ok()
                        } else {
                            false
                        }
                    }
                    Err(_) => false,
                };
                if del_ok {
                    let _ = self
                        .propose_internal(NamespaceCmd::CompleteDeferredTask {
                            task_id,
                            prune_cutoff: None,
                        })
                        .await;
                }
            }
        }
        if aborted_expired {
            return Err(ZulufsError::Busy(
                "expired redirect candidate aborted; retry".into(),
            ));
        }
        let cap_key = graveyard_gc::ZeroizingSecret(zulufs_common::derive_write_cap_signing_seed(
            &self.node_secret,
        ));
        let write_cap = match paid_byte_limit {
            Some(lim) => zulufs_common::WriteCapToken::sign_with_flags(
                &cap_key.0,
                req.chunk_id.inode_id,
                req.chunk_id.chunk_index,
                req.new_chain_id,
                truncate_seq,
                cap_gen,
                shard_cap_epoch,
                zulufs_common::WRITE_CAP_FLAG_REDIRECT_HYDRATE,
                lim,
                candidate_expires_at_ms,
            ),
            None => zulufs_common::WriteCapToken::sign_with_flags(
                &cap_key.0,
                req.chunk_id.inode_id,
                req.chunk_id.chunk_index,
                req.new_chain_id,
                truncate_seq,
                cap_gen,
                shard_cap_epoch,
                zulufs_common::WRITE_CAP_FLAG_UNLIMITED
                    | zulufs_common::WRITE_CAP_FLAG_REDIRECT_HYDRATE,
                alloc_limit,
                candidate_expires_at_ms,
            ),
        };
        Ok(zulufs_common::AuthorizeChunkRedirectResp {
            write_cap,
            paid_byte_limit,
            truncate_seq,
        })
    }

    async fn cleanup_orphan_redirect_chain(
        &self,
        chain_id: zulufs_common::ChainId,
        chunk_id: ChunkId,
        cutoff_truncate_seq: u32,
    ) {
        let mut ct_opt = if self.placement.is_leader() {
            Some(self.placement.fsm().snapshot_chain_table().0)
        } else {
            fetch_chain_table(&self.placement, &self.transport, Some(chain_id), false)
                .await
                .ok()
        };
        if let Some(ref ct) = ct_opt
            && !ct.chains.contains_key(&chain_id)
            && !self.placement.is_leader()
            && let Ok(fresh) =
                fetch_chain_table(&self.placement, &self.transport, Some(chain_id), true).await
        {
            ct_opt = Some(fresh);
        }
        let mut del_ok = false;
        if let Some(mut ct) = ct_opt {
            if !ct.chains.contains_key(&chain_id) {
                return;
            }
            match graveyard_gc::send_storage_delete(
                &self.transport,
                &ct,
                chain_id,
                chunk_id,
                Some(cutoff_truncate_seq),
                &self.node_secret,
            )
            .await
            {
                Ok(()) => del_ok = true,
                Err(ZulufsError::StaleChainEpoch { .. }) => {
                    if let Ok(fresh) =
                        fetch_chain_table(&self.placement, &self.transport, Some(chain_id), true)
                            .await
                    {
                        ct = fresh;
                        del_ok = graveyard_gc::send_storage_delete(
                            &self.transport,
                            &ct,
                            chain_id,
                            chunk_id,
                            Some(cutoff_truncate_seq),
                            &self.node_secret,
                        )
                        .await
                        .is_ok();
                    }
                }
                Err(_) => {}
            }
        }
        if !del_ok {
            let _ = self
                .propose_internal(NamespaceCmd::StageDeferredReclaimTask(
                    DeferredReclaimTask::DeleteChunkOnChain {
                        task_id: 0,
                        chain_id,
                        chunk_id,
                        cutoff_truncate_seq,
                    },
                ))
                .await;
        }
    }

    pub async fn record_chunk_stripe_override(
        &self,
        req: RecordChunkStripeOverrideReq,
    ) -> zulufs_common::Result<()> {
        Box::pin(async move {
            let has_storage_chains = if self.placement.is_leader() {
                let ct = self.placement.fsm().snapshot_chain_table().0;
                !ct.chains.is_empty() || !ct.targets.is_empty()
            } else {
                match fetch_chain_table(&self.placement, &self.transport, None, false).await {
                    Ok(ct) => !ct.chains.is_empty() || !ct.targets.is_empty(),
                    Err(_) => !self.placement.placement_rpc_candidates().is_empty(),
                }
            };
            let cmd = if has_storage_chains {
                NamespaceCmd::RecordAuthorizedChunkStripeOverride(req.clone())
            } else {
                NamespaceCmd::RecordChunkStripeOverride(req.clone())
            };
            match self.propose_quota_aware(cmd).await {
                Ok(_) => {
                    if let Some(old_chain) = req.old_chain_id
                        && old_chain != req.new_chain_id
                    {
                        let ct_opt = if self.placement.is_leader() {
                            Some(self.placement.fsm().snapshot_chain_table().0)
                        } else {
                            fetch_chain_table(
                                &self.placement,
                                &self.transport,
                                Some(old_chain),
                                false,
                            )
                            .await
                            .ok()
                        };
                        if let Some(ct) = ct_opt {
                            match graveyard_gc::send_storage_tombstone(
                                &self.transport,
                                &ct,
                                old_chain,
                                req.chunk_id,
                                req.new_chain_id,
                                &self.node_secret,
                            )
                            .await
                            {
                                Ok(()) => {}
                                Err(ZulufsError::StaleChainEpoch { .. }) => {
                                    if let Ok(fresh) = fetch_chain_table(
                                        &self.placement,
                                        &self.transport,
                                        Some(old_chain),
                                        true,
                                    )
                                    .await
                                    {
                                        let _ = graveyard_gc::send_storage_tombstone(
                                            &self.transport,
                                            &fresh,
                                            old_chain,
                                            req.chunk_id,
                                            req.new_chain_id,
                                            &self.node_secret,
                                        )
                                        .await;
                                    }
                                }
                                Err(_) => {}
                            }
                        }
                    }
                    Ok(())
                }
                Err(e @ ZulufsError::ChunkRedirectedRefreshMeta { new_chain_id, .. }) => {
                    let cr_key = encode_pending_chunk_redirect_key(req.chunk_id);
                    if let Ok(Some(cr_raw)) = self.kv.get(self.cfs.state_cf, &cr_key).await
                        && let Ok(pending) =
                            zulufs_common::decode_compact::<PendingChunkRedirect>(&cr_raw)
                        && now_wall_ms() >= pending.expires_at_ms
                    {
                        let _ = self.sweep_expired_pending_redirects().await;
                    }
                    if new_chain_id != Some(req.new_chain_id)
                        && Some(req.new_chain_id) != req.old_chain_id
                        && let Some(obs_seq) = req.observed_truncate_seq
                        && let Ok(Some(attr)) = self
                            .fsm
                            .load_inode(self.kv.as_ref(), self.cfs, req.chunk_id.inode_id)
                            .await
                        && attr.truncate_seq == obs_seq
                    {
                        let key = encode_chunk_stripe_key(CHUNK_STRIPE_KEY_TAG, req.chunk_id);
                        let stripe_safe = match self.kv.get(self.cfs.state_cf, &key).await {
                            Ok(Some(raw)) => zulufs_common::decode_compact::<ChunkStripeRecord>(
                                &raw,
                            )
                            .is_ok_and(|rec| {
                                rec.current_chain != req.new_chain_id
                                    && !rec.historical_chains.contains(&req.new_chain_id)
                            }),
                            Ok(None) => true,
                            Err(_) => false,
                        };
                        if stripe_safe
                            && matches!(
                                graveyard_gc::resolve_default_hrw_chain(
                                    &self.placement,
                                    &self.transport,
                                    attr.stripe_seed,
                                    req.chunk_id,
                                )
                                .await,
                                Ok(def) if def != req.new_chain_id
                            )
                        {
                            self.cleanup_orphan_redirect_chain(
                                req.new_chain_id,
                                req.chunk_id,
                                obs_seq.saturating_add(1),
                            )
                            .await;
                        }
                    }
                    Err(e)
                }
                Err(
                    e @ ZulufsError::StaleTruncateSeq {
                        expected_min,
                        actual,
                    },
                ) => {
                    if actual < expected_min {
                        self.cleanup_orphan_redirect_chain(
                            req.new_chain_id,
                            req.chunk_id,
                            expected_min,
                        )
                        .await;
                    }
                    Err(e)
                }
                Err(e) => Err(e),
            }
        })
        .await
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
            .propose_quota_aware(NamespaceCmd::CommitWriteBarrier(req))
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
        fsm::validate_name(&req.tmp_name)?;
        fsm::validate_name(&req.dst_name)?;
        let _ = self.ensure_linearizable_leader().await?;
        let self_shard = self.fsm.config().home_shard;
        let src_h16 = dir_name_hash16(req.tmp_name.as_bytes());
        let dst_h16 = dir_name_hash16(req.dst_name.as_bytes());
        let mut src_dm = self.fetch_dir_meta_any_shard(req.tmp_parent).await?;
        let mut dst_dm = self.fetch_dir_meta_any_shard(req.dst_parent).await?;
        let mut src_part_shard = src_dm
            .shard_for_hash16(src_h16)
            .unwrap_or(req.tmp_parent.home_shard());
        let mut dst_part_shard = dst_dm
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
            let src_home_local = self
                .kv
                .get_dentry(
                    self.cfs.dir_cf,
                    req.tmp_parent,
                    src_h16,
                    req.tmp_name.as_bytes(),
                )
                .await?
                .is_none_or(|d| d.inode_id.home_shard() == self_shard);
            let dst_home_local = self
                .kv
                .get_dentry(
                    self.cfs.dir_cf,
                    req.dst_parent,
                    dst_h16,
                    req.dst_name.as_bytes(),
                )
                .await?
                .is_none_or(|d| d.inode_id.home_shard() == self_shard);
            if src_home_local && dst_home_local {
                let sess_id = req.session_id;
                let cmd = match checked.as_ref() {
                    Some(g) => NamespaceCmd::SealAndAtomicRenameChecked {
                        req: CheckedSealAndAtomicRenameReq {
                            req: req.clone(),
                            caller_uid: g.caller_uid,
                            expected_tmp_inode: g.expected_src_inode,
                            expected_dst: g.expected_dst,
                        },
                        remote_tmp_uid: None,
                        remote_dst_uid: None,
                    },
                    None => NamespaceCmd::SealAndAtomicRename(req.clone()),
                };
                match self
                    .propose_local_rename_with_cap_revocation(
                        req.tmp_parent,
                        &req.tmp_name,
                        req.dst_parent,
                        &req.dst_name,
                        &src_dm,
                        &dst_dm,
                        true,
                        cmd,
                    )
                    .await
                {
                    Ok(raw) => {
                        let attr: InodeAttr = zulufs_common::decode_compact(&raw)?;
                        {
                            let _op_guard = self.lease_op_lock.lock().await;
                            let now_ms = self.ensure_term_seeded().await?;
                            self.refresh_existing_session_lease(sess_id, now_ms);
                        }
                        return Ok(attr);
                    }
                    Err(ZulufsError::StaleDirPartitionEpoch { .. }) => {
                        src_dm = self.fetch_dir_meta_any_shard(req.tmp_parent).await?;
                        dst_dm = self.fetch_dir_meta_any_shard(req.dst_parent).await?;
                        src_part_shard = src_dm
                            .shard_for_hash16(src_h16)
                            .unwrap_or(req.tmp_parent.home_shard());
                        dst_part_shard = dst_dm
                            .shard_for_hash16(dst_h16)
                            .unwrap_or(req.dst_parent.home_shard());
                    }
                    Err(e) => return Err(e),
                }
            }
        }

        // Cross-shard / split-directory / remote-home `SealAndAtomicRename`:
        // Pre-validate quota domain, partition writability, `.tmp` file type (`Regular`), and
        // non-directory destination BEFORE closing `req.handle_id` so retryable or invalid requests
        // never prematurely close the caller's open writer handle!
        if src_dm.quota_root_ino != dst_dm.quota_root_ino {
            return Err(ZulufsError::UnsupportedOperation(
                "cross-shard seal_and_atomic_rename across distinct directory quota domains is unsupported"
                    .into(),
            ));
        }
        let pre_now_ms = now_wall_ms();
        let src_part_dm = self
            .fetch_partition_shard_dir_meta(req.tmp_parent, src_part_shard, &src_dm)
            .await?;
        let dst_part_dm = self
            .fetch_partition_shard_dir_meta(req.dst_parent, dst_part_shard, &dst_dm)
            .await?;
        dir_partition::validate_partition_writable(
            src_part_shard,
            &src_part_dm,
            src_h16,
            pre_now_ms,
        )?;
        dir_partition::validate_partition_writable(
            dst_part_shard,
            &dst_part_dm,
            dst_h16,
            pre_now_ms,
        )?;

        // 1. Resolve `.tmp` entry on `src_part_shard` and verify `FileType::Regular` + non-dir `dst`.
        let (tmp_ino, tmp_ft) = if src_part_shard == self_shard {
            let local_sdm = self
                .fsm
                .load_existing_parent_dir_meta(self.kv.as_ref(), self.cfs, req.tmp_parent)
                .await?;
            dir_partition::validate_partition_writable(
                self_shard,
                &local_sdm,
                src_h16,
                now_wall_ms(),
            )?;
            let d = self
                .kv
                .get_dentry(
                    self.cfs.dir_cf,
                    req.tmp_parent,
                    src_h16,
                    req.tmp_name.as_bytes(),
                )
                .await?
                .ok_or_else(|| ZulufsError::EntryNotFound(req.tmp_name.clone()))?;
            (d.inode_id, d.file_type)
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
            let a = lresp
                .attr
                .ok_or_else(|| ZulufsError::EntryNotFound(req.tmp_name.clone()))?;
            (a.inode_id, a.file_type)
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
        if tmp_ft == FileType::Directory {
            return Err(ZulufsError::IsADirectory(req.tmp_name));
        }
        if tmp_ft != FileType::Regular {
            return Err(ZulufsError::InvalidArgument(format!(
                "'{}' is not a regular file",
                req.tmp_name
            )));
        }
        let existing_dst_ft = if dst_part_shard == self_shard {
            let local_ddm = self
                .fsm
                .load_existing_parent_dir_meta(self.kv.as_ref(), self.cfs, req.dst_parent)
                .await?;
            dir_partition::validate_partition_writable(
                self_shard,
                &local_ddm,
                dst_h16,
                now_wall_ms(),
            )?;
            self.kv
                .get_dentry(
                    self.cfs.dir_cf,
                    req.dst_parent,
                    dst_h16,
                    req.dst_name.as_bytes(),
                )
                .await?
                .map(|d| d.file_type)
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
            lresp.attr.map(|a| a.file_type)
        };
        if existing_dst_ft == Some(FileType::Directory) {
            return Err(ZulufsError::IsADirectory(req.dst_name));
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
        //     the writer handle open (`CommitWriteBarrier` is idempotent on retry) so an `EDQUOT`
        //     error never prematurely closes a borrowed caller `FileHandle`.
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
            final_size: None,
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
        self.ensure_local_resource_shard("verify_writer_handle", req.inode_id.home_shard())?;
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
        let resp = self.session_heartbeat_v2(req).await?;
        Ok(SessionHeartbeatResp {
            heartbeat_seq: resp.heartbeat_seq,
        })
    }

    pub async fn session_heartbeat_v2(
        &self,
        req: SessionHeartbeatReq,
    ) -> zulufs_common::Result<SessionHeartbeatV2Resp> {
        let (t_recv, cb_changed) = {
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
            self.touch_session_lease(req.session_id, t_recv);
            if req.reported_sizes.is_empty() && !cb_changed {
                return Ok(SessionHeartbeatV2Resp {
                    heartbeat_seq: req.heartbeat_seq,
                    fenced_inodes: Vec::new(),
                });
            }
            (t_recv, cb_changed)
        };

        // Coalesce duplicate `(inode_id, observed_truncate_seq)` entries to their maximum reported
        // `size` outside `lease_op_lock` so slow remote `Quota Grant` / Trash eviction RPCs never
        // head-of-line block sibling nodes' `SessionHeartbeat`s or double-count per-inode deltas.
        let mut coalesced_sizes: Vec<zulufs_common::ReportedInodeSize> =
            Vec::with_capacity(req.reported_sizes.len());
        let mut pos_by_ino_seq: HashMap<(InodeId, u32), usize> = HashMap::new();
        for rep in req.reported_sizes {
            let key = (rep.inode_id, rep.observed_truncate_seq);
            if let Some(&idx) = pos_by_ino_seq.get(&key) {
                coalesced_sizes[idx].size = coalesced_sizes[idx].size.max(rep.size);
            } else {
                pos_by_ino_seq.insert(key, coalesced_sizes.len());
                coalesced_sizes.push(rep);
            }
        }

        let mut fenced_inodes: Vec<FencedInodeNotice> = Vec::new();
        if !coalesced_sizes.is_empty() || cb_changed {
            const HEARTBEAT_PRIMARY_QUOTA_BUDGET: Duration = Duration::from_millis(400);
            const HEARTBEAT_TOTAL_QUOTA_BUDGET: Duration = Duration::from_millis(550);
            const HEARTBEAT_FALLBACK_ROOT_BUDGET: Duration = Duration::from_millis(120);
            let hb_start = Instant::now();
            let primary_deadline = hb_start + HEARTBEAT_PRIMARY_QUOTA_BUDGET;
            let total_deadline = hb_start + HEARTBEAT_TOTAL_QUOTA_BUDGET;

            match tokio::time::timeout_at(
                tokio::time::Instant::from_std(primary_deadline),
                self.propose_quota_aware(NamespaceCmd::ReportSessionState {
                    session_id: req.session_id,
                    callback_endpoint: req.callback_endpoint.clone(),
                    reported_sizes: coalesced_sizes.clone(),
                    skip_over_quota: false,
                }),
            )
            .await
            {
                Ok(Ok(raw)) => {
                    if !raw.is_empty() {
                        fenced_inodes = zulufs_common::decode_compact(&raw)?;
                    }
                }
                Ok(Err(e @ ZulufsError::ClientLeaseExpired { .. })) => return Err(e),
                Ok(Err(e)) if self.is_local_not_leader(&e) => return Err(e),
                Ok(Err(_)) | Err(_) => {
                    // Genuine `EDQUOT` or remote quota-root shard unavailability on one or more
                    // dirty open files must NEVER kill the compute node's `ClientSessionLease` on
                    // a healthy shard (which would drop healthy files and `flock` locks across the
                    // entire node!). Order multi-inode reports by progressive delta ascending,
                    // opportunistically pre-fetch fitting grants/trash headroom per quota root
                    // within strict heartbeat deadlines, and commit `skip_over_quota: true` so
                    // `callback_endpoint` and within-quota sizes persist while over-quota/ungranted
                    // files stay at committed `attr.size` (`0` overdraft) with
                    // `crashed_writer_pending_trim = true`.
                    let mut fallback_sizes = coalesced_sizes;
                    if fallback_sizes.len() > 1 {
                        let self_shard = self.fsm.config().home_shard;
                        // Sort same-inode reports by `size` ascending first so progressive deltas
                        // across multiple reports of the same `inode_id` never double-count.
                        fallback_sizes.sort_by_key(|r| (r.inode_id.as_raw(), r.size));
                        let mut sim_base: HashMap<InodeId, (u64, u32, Option<InodeId>)> =
                            HashMap::new();
                        let mut owns_writer_cache: HashMap<InodeId, bool> = HashMap::new();
                        let mut annotated: Vec<(
                            u64,
                            Option<InodeId>,
                            zulufs_common::ReportedInodeSize,
                        )> = Vec::with_capacity(fallback_sizes.len());
                        for rep in fallback_sizes {
                            if let std::collections::hash_map::Entry::Vacant(e) =
                                owns_writer_cache.entry(rep.inode_id)
                            {
                                let owns = self
                                    .fsm
                                    .load_open_state(self.kv.as_ref(), self.cfs, rep.inode_id)
                                    .await
                                    .is_ok_and(|st| {
                                        st.writer_handles
                                            .get(&req.session_id)
                                            .is_some_and(|h| !h.is_empty())
                                    });
                                e.insert(owns);
                            }
                            if !*owns_writer_cache.get(&rep.inode_id).unwrap_or(&false) {
                                continue;
                            }
                            if let std::collections::hash_map::Entry::Vacant(e) =
                                sim_base.entry(rep.inode_id)
                                && let Some(attr) = self
                                    .fsm
                                    .load_inode(self.kv.as_ref(), self.cfs, rep.inode_id)
                                    .await?
                            {
                                e.insert((attr.size, attr.truncate_seq, attr.quota_root_ino));
                            }
                            let (delta, qroot) = match sim_base.get_mut(&rep.inode_id) {
                                Some((cur_sz, tseq, qr))
                                    if rep.observed_truncate_seq == *tseq && rep.size > *cur_sz =>
                                {
                                    let d = rep.size - *cur_sz;
                                    *cur_sz = rep.size;
                                    (d, *qr)
                                }
                                Some((_, _, qr)) => (0, *qr),
                                None => (0, None),
                            };
                            annotated.push((delta, qroot, rep));
                        }
                        annotated.sort_by_key(|(delta, _, rep)| {
                            (*delta, rep.inode_id.as_raw(), rep.size)
                        });
                        let mut deltas_by_root: HashMap<InodeId, Vec<u64>> = HashMap::new();
                        for &(delta, qroot_opt, _) in &annotated {
                            if delta > 0
                                && let Some(qr) = qroot_opt
                            {
                                deltas_by_root.entry(qr).or_default().push(delta);
                            }
                        }
                        fallback_sizes = annotated.into_iter().map(|(_, _, r)| r).collect();
                        let probe_cmd = NamespaceCmd::ReportSessionState {
                            session_id: req.session_id,
                            callback_endpoint: req.callback_endpoint.clone(),
                            reported_sizes: fallback_sizes.clone(),
                            skip_over_quota: true,
                        };
                        for (qr, deltas) in deltas_by_root {
                            let Some(rem_total) =
                                total_deadline.checked_duration_since(Instant::now())
                            else {
                                break;
                            };
                            let root_deadline =
                                Instant::now() + rem_total.min(HEARTBEAT_FALLBACK_ROOT_BUDGET);
                            let mut cum = 0u64;
                            for d in deltas {
                                let Some(rem_root) =
                                    root_deadline.checked_duration_since(Instant::now())
                                else {
                                    break;
                                };
                                cum = cum.saturating_add(d);
                                if qr.home_shard() != self_shard {
                                    if !matches!(
                                        tokio::time::timeout(
                                            rem_root,
                                            self.acquire_remote_quota_grant(
                                                qr, cum, 0, 0, &probe_cmd,
                                            ),
                                        )
                                        .await,
                                        Ok(Ok(()))
                                    ) {
                                        break;
                                    }
                                } else {
                                    let fits = match m5_enterprise::load_dir_quota(
                                        self.kv.as_ref(),
                                        self.cfs,
                                        qr,
                                    )
                                    .await
                                    {
                                        Ok(Some(q)) if q.max_bytes > 0 => {
                                            if q.used_bytes.saturating_add(cum) <= q.max_bytes {
                                                true
                                            } else {
                                                let Some(rem_h) = root_deadline
                                                    .checked_duration_since(Instant::now())
                                                else {
                                                    break;
                                                };
                                                matches!(
                                                    tokio::time::timeout(
                                                        rem_h,
                                                        self.reclaim_home_quota_headroom(
                                                            qr, cum, 0,
                                                        ),
                                                    )
                                                    .await,
                                                    Ok(Ok(true))
                                                )
                                            }
                                        }
                                        Ok(_) => true,
                                        Err(_) => false,
                                    };
                                    if !fits {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                    let raw = self
                        .propose_internal(NamespaceCmd::ReportSessionState {
                            session_id: req.session_id,
                            callback_endpoint: req.callback_endpoint,
                            reported_sizes: fallback_sizes,
                            skip_over_quota: true,
                        })
                        .await?;
                    if !raw.is_empty() {
                        fenced_inodes = zulufs_common::decode_compact(&raw)?;
                    }
                }
            }
        }

        {
            let _op_guard = self.lease_op_lock.lock().await;
            if self
                .kv
                .get(self.cfs.state_cf, &encode_u64_key(b"Z/", req.session_id))
                .await?
                .is_some()
            {
                return Err(ZulufsError::ClientLeaseExpired {
                    session_id: req.session_id,
                });
            }
            let post_ms = self.leases.lock().now_mono_ms().max(t_recv);
            self.touch_session_lease(req.session_id, post_ms);
        }
        Ok(SessionHeartbeatV2Resp {
            heartbeat_seq: req.heartbeat_seq,
            fenced_inodes,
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
        let expired: Vec<u64> = {
            let _op_guard = self.lease_op_lock.lock().await;
            let Ok(now_ms) = self.ensure_linearizable_leader().await else {
                return Ok(0);
            };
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
                .expire_client_session_safely(sid)
                .await
                .unwrap_or(false)
            {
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

    pub(crate) async fn call_remote_shard_with<
        Req: serde::Serialize,
        Resp: serde::de::DeserializeOwned,
    >(
        placement: &PlacementService,
        transport: &Arc<DualModeTransport>,
        node_secret: &[u8; 32],
        target_shard: zulufs_common::HomeShardId,
        op: RpcOpCode,
        mutating: bool,
        req: &Req,
    ) -> zulufs_common::Result<Resp> {
        let mut routes = placement
            .resolve_shard_routes(Some(target_shard), false)
            .await;
        if !routes.contains_key(&target_shard) {
            routes = placement
                .resolve_shard_routes(Some(target_shard), true)
                .await;
        }
        let mut eps = routes
            .get(&target_shard)
            .ok_or_else(|| {
                ZulufsError::EntryNotFound(format!(
                    "no registered endpoints for NamespaceGroup shard {target_shard:?}"
                ))
            })?
            .clone();
        let payload = Bytes::from(zulufs_common::encode_compact(req)?);
        // Authenticate and response-seal EVERY Meta-to-Meta RPC (including NsCommitWriteBarrier,
        // NsCloseFile, NsGetAttr, NsGetDirMeta/V2, etc.) so on-path attackers cannot tamper with
        // internal cross-shard control-plane traffic.
        let use_cluster_auth = true;
        let flags = if mutating {
            zulufs_common::WIRE_FLAG_MUTATING
        } else {
            0
        };
        let mut last_err =
            ZulufsError::TransportClosed(format!("shard {target_shard:?} unreachable"));
        let mut leader_hint: Option<EndpointAddr> = None;
        for attempt in 0..4u8 {
            if attempt == 1 && matches!(last_err, ZulufsError::TransportClosed(_)) {
                let refreshed = placement
                    .resolve_shard_routes(Some(target_shard), true)
                    .await;
                if let Some(fresh_eps) = refreshed.get(&target_shard)
                    && !fresh_eps.is_empty()
                {
                    eps = fresh_eps.clone();
                }
            }
            let mut candidates: Vec<EndpointAddr> = Vec::with_capacity(eps.len() + 1);
            if let Some(ref lh) = leader_hint {
                candidates.push(lh.clone());
            }
            for ep_str in &eps {
                let ep = EndpointAddr::from(ep_str.as_str());
                if !candidates.contains(&ep) {
                    candidates.push(ep);
                }
            }
            for ep in candidates {
                let mut hdr = WireFrameHeader::new(
                    op as u16,
                    if use_cluster_auth {
                        flags | zulufs_common::WIRE_FLAG_HAS_AUTH_ENVELOPE
                    } else {
                        flags
                    },
                    transport.tcp().next_request_id(),
                    ChainEpoch(0),
                    ChunkVersion::ZERO,
                    0,
                    0,
                )
                .with_target_shard(target_shard);
                let hdr_ctx = hdr.auth_context();
                let (frame_payload, req_nonce_opt) = if use_cluster_auth {
                    let req_nonce = zulufs_common::random_auth_nonce();
                    let req_ts_ms = zulufs_common::current_wall_ms();
                    let sealed = Bytes::from(zulufs_common::seal_authenticated_payload_with_nonce(
                        zulufs_common::ControlAuthRole::ClusterNode,
                        node_secret,
                        op as u16,
                        hdr_ctx,
                        req_ts_ms,
                        req_nonce,
                        &payload,
                    ));
                    (sealed, Some(req_nonce))
                } else {
                    (payload.clone(), None)
                };
                hdr.payload_len = frame_payload.len() as u32;
                match transport.call_rpc(&ep, hdr, frame_payload).await {
                    Ok(bytes) => {
                        return if let Some(req_nonce) = req_nonce_opt {
                            let (_responder_id, inner) =
                                zulufs_common::open_authenticated_admin_response(
                                    &bytes,
                                    node_secret,
                                    zulufs_common::ControlAuthRole::ClusterNode,
                                    op as u16,
                                    hdr_ctx,
                                    &req_nonce,
                                )?;
                            zulufs_common::decode_compact_or_empty_unit(inner)
                        } else {
                            zulufs_common::decode_compact_or_empty_unit(&bytes)
                        };
                    }
                    Err(ZulufsError::NotLeader {
                        leader_addr: Some(addr),
                        ..
                    }) => {
                        let lep = EndpointAddr::from(addr.as_str());
                        if lep != ep && eps.iter().any(|s| s == lep.as_str()) {
                            leader_hint = Some(lep);
                        } else if leader_hint.as_ref() == Some(&ep) {
                            leader_hint = None;
                        }
                        last_err = ZulufsError::NotLeader {
                            group_id: u32::from(target_shard.0) + 1,
                            leader_id: None,
                            leader_addr: (addr != ep.as_str()).then_some(addr),
                        };
                    }
                    Err(e @ ZulufsError::NotLeader { .. })
                    | Err(e @ ZulufsError::TransportClosed(_)) => {
                        if leader_hint.as_ref() == Some(&ep) {
                            leader_hint = None;
                        }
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
        Self::call_remote_shard_with(
            &self.placement,
            &self.transport,
            &self.node_secret,
            target_shard,
            op,
            mutating,
            req,
        )
        .await
    }

    async fn fetch_dir_meta_any_shard(&self, dir_ino: InodeId) -> zulufs_common::Result<DirMeta> {
        self.fetch_dir_meta_and_parent_gen(dir_ino)
            .await
            .map(|(dm, _)| dm)
    }

    async fn fetch_remote_dir_meta_compat(
        &self,
        shard: zulufs_common::HomeShardId,
        dir_ino: InodeId,
    ) -> zulufs_common::Result<zulufs_common::GetDirMetaResp> {
        let req = zulufs_common::GetDirMetaReq { dir_ino };
        match self
            .call_remote_shard::<_, zulufs_common::GetDirMetaResp>(
                shard,
                RpcOpCode::NsGetDirMetaV2,
                false,
                &req,
            )
            .await
        {
            Ok(resp) => Ok(resp),
            Err(ZulufsError::UnsupportedOperation(_)) => {
                let v1: zulufs_common::GetDirMetaV1Resp = self
                    .call_remote_shard(shard, RpcOpCode::NsGetDirMeta, false, &req)
                    .await?;
                Ok(zulufs_common::GetDirMetaResp {
                    dir_meta: v1.dir_meta.into(),
                    parent_gen: 0,
                })
            }
            Err(ZulufsError::InvalidArgument(ref msg))
                if msg.contains("unknown op_code")
                    || msg.contains("unsupported MetaServer RPC op_code") =>
            {
                let v1: zulufs_common::GetDirMetaV1Resp = self
                    .call_remote_shard(shard, RpcOpCode::NsGetDirMeta, false, &req)
                    .await?;
                Ok(zulufs_common::GetDirMetaResp {
                    dir_meta: v1.dir_meta.into(),
                    parent_gen: 0,
                })
            }
            Err(other) => Err(other),
        }
    }

    async fn fetch_dir_meta_and_parent_gen(
        &self,
        dir_ino: InodeId,
    ) -> zulufs_common::Result<(DirMeta, u64)> {
        if dir_ino.home_shard() == self.fsm.config().home_shard {
            let dm = self
                .fsm
                .load_dir_meta(self.kv.as_ref(), self.cfs, dir_ino)
                .await?
                .ok_or_else(|| ZulufsError::EntryNotFound(format!("dir {dir_ino:?} not found")))?;
            let pgen =
                m5_enterprise::load_dir_parent_gen(self.kv.as_ref(), self.cfs, dir_ino).await?;
            Ok((dm, pgen))
        } else {
            let resp = self
                .fetch_remote_dir_meta_compat(dir_ino.home_shard(), dir_ino)
                .await?;
            Ok((resp.dir_meta, resp.parent_gen))
        }
    }

    async fn fetch_partition_shard_dir_meta(
        &self,
        dir_ino: InodeId,
        part_shard: zulufs_common::HomeShardId,
        home_dm: &DirMeta,
    ) -> zulufs_common::Result<DirMeta> {
        if part_shard == dir_ino.home_shard() {
            return Ok(home_dm.clone());
        }
        if part_shard == self.fsm.config().home_shard {
            return self
                .fsm
                .load_existing_parent_dir_meta(self.kv.as_ref(), self.cfs, dir_ino)
                .await;
        }
        match self.fetch_remote_dir_meta_compat(part_shard, dir_ino).await {
            Ok(resp) => Ok(resp.dir_meta),
            Err(ZulufsError::EntryNotFound(_)) => Err(ZulufsError::StaleDirPartitionEpoch {
                expected: home_dm.max_partition_epoch().saturating_add(1),
                actual: home_dm.max_partition_epoch(),
            }),
            Err(other) => Err(other),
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
        let parent_gen =
            m5_enterprise::load_dir_parent_gen(self.kv.as_ref(), self.cfs, req.dir_ino).await?;
        Ok(zulufs_common::GetDirMetaResp {
            dir_meta,
            parent_gen,
        })
    }

    async fn ensure_remote_shards_registered(
        &self,
        remote_shards: &std::collections::BTreeSet<zulufs_common::HomeShardId>,
        op_label: &str,
    ) -> zulufs_common::Result<()> {
        if remote_shards.is_empty() {
            return Ok(());
        }
        let mut routes = self.placement.resolve_shard_routes(None, false).await;
        let missing_any =
            |r: &std::collections::BTreeMap<zulufs_common::HomeShardId, Vec<String>>| {
                remote_shards
                    .iter()
                    .any(|sh| !r.get(sh).is_some_and(|eps| !eps.is_empty()))
            };
        if missing_any(&routes) {
            routes = self.placement.resolve_shard_routes(None, true).await;
        }
        for &sh in remote_shards {
            if !routes.get(&sh).is_some_and(|eps| !eps.is_empty()) {
                return Err(ZulufsError::InvalidArgument(format!(
                    "{op_label} target shard {sh:?} is not registered in placement routes"
                )));
            }
        }
        Ok(())
    }

    pub async fn pre_shard_dir(
        &self,
        req: zulufs_common::PreShardDirReq,
    ) -> zulufs_common::Result<zulufs_common::GetDirMetaResp> {
        self.ensure_local_resource_shard("pre_shard_dir", req.dir_ino.home_shard())?;
        let _ = self.ensure_linearizable_leader().await?;
        let self_shard = self.fsm.config().home_shard;
        let planned = dir_partition::build_and_validate_pre_shard_partitions(&req.shard_ids, 1)?;
        let remote_targets: std::collections::BTreeSet<zulufs_common::HomeShardId> = planned
            .iter()
            .filter_map(|p| (p.owner_shard != self_shard).then_some(p.owner_shard))
            .collect();
        self.ensure_remote_shards_registered(&remote_targets, "pre-shard")
            .await?;
        let dom_before_version = self
            .fetch_dir_owner_mode_any_shard(req.dir_ino)
            .await
            .map_or(0, |d| d.version);
        let raw = self
            .propose_internal(NamespaceCmd::PreShardDir(req.clone()))
            .await?;
        let dir_meta: DirMeta = zulufs_common::decode_compact(&raw)?;
        let mut remote_shards = std::collections::BTreeSet::new();
        for part in &dir_meta.partitions {
            if part.owner_shard != self_shard {
                remote_shards.insert(part.owner_shard.0);
            }
        }
        if !remote_shards.is_empty() {
            // `apply_pre_shard_dir` atomically staged durable `InstallPreShardedPartition` outbox
            // items in `b"U/"`. Converge foreground delivery with bounded retries so healthy
            // callers see immediately usable partitions, while crashes or outages recover via
            // background `run_outbox_delivery_pass`.
            let mut last_pending_err: Option<ZulufsError> = None;
            for attempt in 0..8u8 {
                if attempt > 0 {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                let _ = self.run_outbox_delivery_pass().await;
                if !self.has_pending_pre_shard_outbox(req.dir_ino).await? {
                    last_pending_err = None;
                    break;
                }
                last_pending_err = Some(ZulufsError::TransportClosed(format!(
                    "InstallPreShardedPartition outbox delivery still pending for {:?}",
                    req.dir_ino
                )));
            }
            if let Some(err) = last_pending_err {
                return Err(err);
            }
            if let Ok(dom_after) = self.fetch_dir_owner_mode_any_shard(req.dir_ino).await
                && dom_after.version > dom_before_version
            {
                let sync_after = zulufs_common::SyncDirOwnerModeReq {
                    dir_ino: req.dir_ino,
                    uid: dom_after.uid,
                    mode: dom_after.mode,
                    version: dom_after.version,
                };
                for sh in remote_shards {
                    let _: zulufs_common::Result<()> = self
                        .call_remote_shard(
                            zulufs_common::HomeShardId(sh),
                            RpcOpCode::NsSyncDirOwnerMode,
                            true,
                            &sync_after,
                        )
                        .await;
                }
            }
        }
        let parent_gen =
            m5_enterprise::load_dir_parent_gen(self.kv.as_ref(), self.cfs, req.dir_ino).await?;
        Ok(zulufs_common::GetDirMetaResp {
            dir_meta,
            parent_gen,
        })
    }

    async fn has_pending_pre_shard_outbox(&self, dir_ino: InodeId) -> zulufs_common::Result<bool> {
        for (_k, v) in self
            .kv
            .scan_prefix(self.cfs.state_cf, PREFIX_OUTBOX)
            .await?
        {
            if let Ok(item) = schema::decode_persisted_outbox_item(&v)
                && matches!(
                    item.op,
                    zulufs_common::CrossShardOutboxOp::InstallPreShardedPartition {
                        dir_ino: target_dir,
                        ..
                    } if target_dir == dir_ino
                )
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    #[inline]
    fn is_shard_routing_not_found(msg: &str) -> bool {
        msg.contains("NamespaceGroup shard") || msg.contains("no registered endpoints")
    }

    /// Returns `true` iff `err` is an authoritative FSM pre-commit rejection proving that
    /// `InstallDst` / `RestoreTrashDentry` discarded its `KvWriteBatch` without committing.
    fn is_authoritative_uncommitted_dentry_err(err: &ZulufsError) -> bool {
        match err {
            ZulufsError::AlreadyExists(_)
            | ZulufsError::DirectoryNotEmpty(_)
            | ZulufsError::NotADirectory(_)
            | ZulufsError::IsADirectory(_)
            | ZulufsError::InvalidArgument(_)
            | ZulufsError::Busy(_)
            | ZulufsError::StaleHandle(_)
            | ZulufsError::PermissionDenied(_)
            | ZulufsError::LockConflict(_)
            | ZulufsError::StaleDirPartitionEpoch { .. } => true,
            ZulufsError::EntryNotFound(msg) => !Self::is_shard_routing_not_found(msg),
            _ => false,
        }
    }

    pub async fn split_dir_subrange(
        &self,
        req: zulufs_common::SplitDirSubrangeReq,
    ) -> zulufs_common::Result<zulufs_common::SplitDirSubrangeResp> {
        let _guard = self.auto_split_lock.lock().await;
        self.split_dir_subrange_specific(req.dir_ino, None, req.dest_shard)
            .await
    }

    async fn split_dir_subrange_specific(
        &self,
        dir_ino: InodeId,
        specific_range: Option<(u16, u16)>,
        dest_shard: zulufs_common::HomeShardId,
    ) -> zulufs_common::Result<zulufs_common::SplitDirSubrangeResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let self_shard = self.fsm.config().home_shard;
        if dest_shard == self_shard {
            return Err(ZulufsError::InvalidArgument(
                "dest_shard must differ from current partition owner shard".into(),
            ));
        }
        let dm = self
            .fsm
            .load_dir_meta(self.kv.as_ref(), self.cfs, dir_ino)
            .await?
            .ok_or_else(|| ZulufsError::EntryNotFound(format!("dir {dir_ino:?} not found")))?;
        if dm.installing_subrange.is_some() || dm.staging_partition.is_some() {
            return Err(ZulufsError::Busy(
                "directory has an active partition installation in progress".into(),
            ));
        }
        let now_ms = now_wall_ms();
        if dm.deleting && now_ms < dm.freeze_lease_expires_ms {
            return Err(ZulufsError::Busy(
                "directory has an active deletion lease".into(),
            ));
        }
        if dm.frozen_subrange.is_some() && now_ms < dm.freeze_lease_expires_ms {
            let matches_dest = self
                .kv
                .get(self.cfs.state_cf, &encode_ino_key(b"W/", dir_ino))
                .await?
                .and_then(|raw| schema::decode_persisted_split_intent(&raw).ok())
                .is_some_and(|intent| {
                    intent.dir_ino == dir_ino
                        && Some((intent.freeze_start, intent.freeze_end)) == dm.frozen_subrange
                        && intent.dest_shard == dest_shard
                });
            if !matches_dest {
                return Err(ZulufsError::Busy(
                    "directory has an active freeze lease".into(),
                ));
            }
        }
        let dest_set = std::collections::BTreeSet::from([dest_shard]);
        self.ensure_remote_shards_registered(&dest_set, "split_dir_subrange")
            .await?;
        let owned = if let Some((s, e)) = specific_range {
            dm.partitions
                .iter()
                .find(|p| {
                    p.owner_shard == self_shard
                        && p.start_hash == s
                        && p.end_hash == e
                        && p.end_hash > p.start_hash
                })
                .copied()
        } else {
            let local_splittable: Vec<_> = dm
                .partitions
                .iter()
                .filter(|p| p.owner_shard == self_shard && p.end_hash > p.start_hash)
                .copied()
                .collect();
            if local_splittable.len() <= 1 {
                local_splittable.first().copied()
            } else {
                let mut best = local_splittable[0];
                let mut best_cnt = 0u64;
                for p in local_splittable {
                    let cnt = self
                        .count_partition_entries(dir_ino, p.start_hash, p.end_hash)
                        .await?;
                    if cnt >= best_cnt {
                        best_cnt = cnt;
                        best = p;
                    }
                }
                Some(best)
            }
        }
        .ok_or_else(|| {
            ZulufsError::InvalidArgument(format!(
                "shard {self_shard:?} has no splittable partition for {dir_ino:?}"
            ))
        })?;
        if self_shard != dir_ino.home_shard() {
            let home_dm = self.fetch_dir_meta_any_shard(dir_ino).await?;
            let home_confirmed = home_dm.partitions.iter().any(|p| {
                p.owner_shard == self_shard
                    && p.start_hash == owned.start_hash
                    && p.end_hash == owned.end_hash
            });
            if !home_confirmed {
                return Err(ZulufsError::Busy(format!(
                    "partition [{}, {}] on shard {self_shard:?} is not yet confirmed on home shard {:?}",
                    owned.start_hash,
                    owned.end_hash,
                    dir_ino.home_shard()
                )));
            }
        }
        let mid = owned.start_hash + (owned.end_hash - owned.start_hash) / 2;
        let freeze_start = mid + 1;
        let freeze_end = owned.end_hash;

        let (frozen_dm, next_epoch) = match self
            .freeze_subrange(zulufs_common::FreezeSubrangeReq {
                dir_ino,
                freeze_start,
                freeze_end,
                dest_shard,
                lease_ms: 20_000,
            })
            .await
        {
            Ok(fdm) => {
                let ep = fdm.max_partition_epoch().saturating_add(1);
                (fdm, ep)
            }
            Err(ZulufsError::Busy(msg)) => {
                // Caller holds `auto_split_lock` as linearizable leader: if a matching Step-1
                // `SplitIntentRecord` (`b"W/{dir_ino}"`) for `(freeze_start, freeze_end, dest_shard)`
                // is already active with sufficient lease remaining, drive that exact split intent
                // (`intent.shipped_epoch`) forward; otherwise reject with `Busy`!
                let now_ms = now_wall_ms();
                let cur_dm_opt = self
                    .fsm
                    .load_dir_meta(self.kv.as_ref(), self.cfs, dir_ino)
                    .await?;
                let intent_opt = self
                    .kv
                    .get(self.cfs.state_cf, &encode_ino_key(b"W/", dir_ino))
                    .await?
                    .and_then(|raw| schema::decode_persisted_split_intent(&raw).ok());
                if let (Some(cur_dm), Some(intent)) = (cur_dm_opt, intent_opt)
                    && !(cur_dm.deleting && now_ms < cur_dm.freeze_lease_expires_ms)
                    && cur_dm.installing_subrange.is_none()
                    && cur_dm.staging_partition.is_none()
                    && cur_dm.frozen_subrange == Some((freeze_start, freeze_end))
                    && cur_dm.partitions.iter().any(|p| {
                        p.owner_shard == self_shard
                            && p.start_hash == owned.start_hash
                            && p.end_hash == owned.end_hash
                    })
                    && intent.dir_ino == dir_ino
                    && intent.freeze_start == freeze_start
                    && intent.freeze_end == freeze_end
                    && intent.dest_shard == dest_shard
                    && intent.shipped_epoch > 0
                    && cur_dm.freeze_lease_expires_ms > now_ms.saturating_add(1_000)
                    && intent.expires_at_ms > now_ms.saturating_add(1_000)
                {
                    (cur_dm, intent.shipped_epoch)
                } else {
                    return Err(ZulufsError::Busy(msg));
                }
            }
            Err(other) => return Err(other),
        };

        let new_left = zulufs_common::DirectoryPartitionRange {
            start_hash: owned.start_hash,
            end_hash: mid,
            owner_shard: self_shard,
            partition_epoch: next_epoch,
        };
        let new_right = zulufs_common::DirectoryPartitionRange {
            start_hash: freeze_start,
            end_hash: freeze_end,
            owner_shard: dest_shard,
            partition_epoch: next_epoch,
        };

        // Stream shipped entries in bounded `<= 1,024`-entry pages so RaftAppendEntries frames
        // stay well below `MAX_CONTROL_FRAME_BYTES` (`4 MiB`) even when splitting `65,536+` entries!
        let mut migrated_count = 0u64;
        let mut cursor = 0u64;
        let mut first_page = true;
        loop {
            let page = self
                .kv
                .list_dir(
                    self.cfs.dir_cf,
                    dir_ino,
                    freeze_start..=freeze_end,
                    cursor,
                    1024,
                )
                .await?;
            let is_final = page.next_cursor.is_none();
            migrated_count = migrated_count.saturating_add(page.entries.len() as u64);
            if first_page || !page.entries.is_empty() || is_final {
                let latest_qroot = self
                    .fsm
                    .load_dir_meta(self.kv.as_ref(), self.cfs, dir_ino)
                    .await?
                    .and_then(|d| d.quota_root_ino)
                    .or(frozen_dm.quota_root_ino)
                    .or(dm.quota_root_ino);
                let install_req = zulufs_common::InstallPartitionEntriesReq {
                    dir_ino,
                    parent_ino: dm.parent_ino,
                    partition: new_right,
                    quota_root_ino: latest_qroot,
                    entries: page.entries,
                    append_batch: !first_page,
                    final_batch: is_final,
                };
                let _: DirMeta = self
                    .call_remote_shard(
                        dest_shard,
                        RpcOpCode::NsInstallPartitionEntries,
                        true,
                        &install_req,
                    )
                    .await?;
                first_page = false;
            }
            match page.next_cursor {
                Some(next) => cursor = next,
                None => break,
            }
        }

        // Sync versioned directory `(uid, mode, version)` to `dest_shard` BEFORE committing the
        // split so sticky-bit guards never observe a missing owner/mode row once clients route there.
        let dom = self.fetch_dir_owner_mode_any_shard(dir_ino).await?;
        let sync_req = zulufs_common::SyncDirOwnerModeReq {
            dir_ino,
            uid: dom.uid,
            mode: dom.mode,
            version: dom.version,
        };
        let _: () = self
            .call_remote_shard(dest_shard, RpcOpCode::NsSyncDirOwnerMode, true, &sync_req)
            .await?;

        let updated_dm = self
            .commit_partition_split(zulufs_common::CommitPartitionSplitReq {
                dir_ino,
                new_local_partition: new_left,
                shipped_partition: new_right,
                migrated_names: Vec::new(),
                delete_by_shipped_range: true,
            })
            .await?;

        let _ = self.run_outbox_delivery_pass().await;

        // Re-check after `dest_shard` enters `dm.partitions` so concurrent `chmod`/`chown`
        // that raced before the split committed is propagated monotonically.
        if let Ok(dom_after) = self.fetch_dir_owner_mode_any_shard(dir_ino).await
            && dom_after.version > dom.version
        {
            let sync_after = zulufs_common::SyncDirOwnerModeReq {
                dir_ino,
                uid: dom_after.uid,
                mode: dom_after.mode,
                version: dom_after.version,
            };
            let _: zulufs_common::Result<()> = self
                .call_remote_shard(dest_shard, RpcOpCode::NsSyncDirOwnerMode, true, &sync_after)
                .await;
        }

        Ok(zulufs_common::SplitDirSubrangeResp {
            dir_meta: updated_dm,
            migrated_entries: migrated_count,
        })
    }

    async fn count_partition_entries(
        &self,
        dir_ino: InodeId,
        start_hash: u16,
        end_hash: u16,
    ) -> zulufs_common::Result<u64> {
        let mut total = 0u64;
        let mut cursor = 0u64;
        loop {
            let page = self
                .kv
                .list_dir(
                    self.cfs.dir_cf,
                    dir_ino,
                    start_hash..=end_hash,
                    cursor,
                    1024,
                )
                .await?;
            total = total.saturating_add(page.entries.len() as u64);
            match page.next_cursor {
                Some(next) => cursor = next,
                None => break,
            }
        }
        Ok(total)
    }

    /// Queries this shard's dentry load for automatic `Directory Partition` split placement (`0x0337`).
    pub async fn get_shard_load(
        &self,
        req: zulufs_common::GetShardLoadReq,
    ) -> zulufs_common::Result<zulufs_common::GetShardLoadResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let self_shard = self.fsm.config().home_shard;
        let (dir_local_dentries, dir_partition_count) = if let Some(dir_ino) = req.dir_ino
            && let Some(dm) = self
                .fsm
                .load_dir_meta(self.kv.as_ref(), self.cfs, dir_ino)
                .await?
        {
            let pcnt = dm
                .partitions
                .iter()
                .filter(|p| p.owner_shard == self_shard)
                .count() as u32;
            (dm.local_dentry_count, pcnt)
        } else {
            (0, 0)
        };
        Ok(zulufs_common::GetShardLoadResp {
            shard_id: self_shard,
            total_dentries: self.fsm.total_local_dentries(),
            dir_local_dentries,
            dir_partition_count,
        })
    }

    /// Background watcher pass on the `Namespace Group` leader that triggers `Freeze-Ship-Switch`
    /// half-splitting to the least-loaded `Namespace Group` whenever a `Directory Partition`
    /// reaches `local_dentry_count >= split_threshold` (`65,536`, `ADR-0008`).
    pub async fn run_auto_split_pass(&self) -> zulufs_common::Result<usize> {
        let threshold = self.fsm.config().split_threshold;
        if !self.is_leader() || threshold == 0 {
            return Ok(0);
        }
        let Ok(_guard) = self.auto_split_lock.try_lock() else {
            return Ok(0);
        };
        let candidates = self.fsm.take_split_candidates();
        if candidates.is_empty() {
            return Ok(0);
        }

        struct CandidateDrainGuard<'a> {
            fsm: &'a NamespaceFsm,
            candidates: Vec<InodeId>,
            next_idx: usize,
            in_flight: Option<InodeId>,
        }
        impl Drop for CandidateDrainGuard<'_> {
            fn drop(&mut self) {
                if let Some(cur) = self.in_flight.take() {
                    self.fsm.requeue_split_candidate(cur);
                }
                for &dir_ino in &self.candidates[self.next_idx..] {
                    self.fsm.requeue_split_candidate(dir_ino);
                }
            }
        }

        let mut drain_guard = CandidateDrainGuard {
            fsm: self.fsm.as_ref(),
            candidates,
            next_idx: 0,
            in_flight: None,
        };

        let self_shard = self.fsm.config().home_shard;
        let cur_reload_gen = self.fsm.reload_generation();
        let routes = self.placement.resolve_shard_routes(None, false).await;
        let other_shards: Vec<zulufs_common::HomeShardId> = routes
            .keys()
            .copied()
            .filter(|&sh| sh != self_shard)
            .collect();
        if other_shards.is_empty() {
            if self.is_leader() {
                let retry_at = Instant::now() + Duration::from_millis(200);
                let mut bo = self.split_backoff.lock();
                for &dir_ino in &drain_guard.candidates {
                    bo.insert(
                        dir_ino,
                        SplitBackoffEntry {
                            retry_not_before: Some(retry_at),
                            min_mutation_seq: 0,
                            reload_gen: cur_reload_gen,
                            local_partition_count: 0,
                        },
                    );
                }
            }
            return Ok(0);
        }

        let mut splits_executed = 0usize;
        while drain_guard.next_idx < drain_guard.candidates.len() {
            let dir_ino = drain_guard.candidates[drain_guard.next_idx];
            drain_guard.next_idx += 1;
            drain_guard.in_flight = Some(dir_ino);

            if !self.is_leader() {
                self.fsm.requeue_split_candidate(dir_ino);
                drain_guard.in_flight = None;
                continue;
            }
            let cur_mut_seq = self.fsm.dir_mutation_seq(dir_ino);
            let dm = match self
                .fsm
                .load_dir_meta(self.kv.as_ref(), self.cfs, dir_ino)
                .await
            {
                Ok(Some(dm)) => dm,
                Ok(None) => {
                    self.split_backoff.lock().remove(&dir_ino);
                    drain_guard.in_flight = None;
                    continue;
                }
                Err(_) => {
                    self.fsm.requeue_split_candidate(dir_ino);
                    drain_guard.in_flight = None;
                    continue;
                }
            };
            let now_ms = now_wall_ms();
            if ((dm.deleting || dm.frozen_subrange.is_some())
                && now_ms < dm.freeze_lease_expires_ms)
                || dm.installing_subrange.is_some()
                || dm.staging_partition.is_some()
            {
                self.fsm.requeue_split_candidate(dir_ino);
                drain_guard.in_flight = None;
                continue;
            }
            let local_owned: Vec<_> = dm
                .partitions
                .iter()
                .filter(|p| p.owner_shard == self_shard)
                .copied()
                .collect();
            let local_part_cnt = local_owned.len();
            if local_owned.is_empty() || dm.local_dentry_count < threshold {
                self.split_backoff.lock().remove(&dir_ino);
                drain_guard.in_flight = None;
                continue;
            }
            {
                let mut bo = self.split_backoff.lock();
                if let Some(&entry) = bo.get(&dir_ino) {
                    if entry.reload_gen != cur_reload_gen
                        || (entry.local_partition_count != 0
                            && entry.local_partition_count != local_part_cnt)
                    {
                        bo.remove(&dir_ino);
                    } else {
                        if cur_mut_seq < entry.min_mutation_seq {
                            // Multiple local partitions each below `threshold`: wait until future
                            // positive/rename mutations advance `cur_mut_seq >= min_mutation_seq`
                            // (`post_commit` re-notifies).
                            drain_guard.in_flight = None;
                            continue;
                        }
                        if entry.retry_not_before.is_some_and(|t| Instant::now() < t) {
                            drop(bo);
                            self.fsm.requeue_split_candidate(dir_ino);
                            drain_guard.in_flight = None;
                            continue;
                        }
                    }
                }
            }
            let (target_part, part_count) = if local_owned.len() == 1 {
                if local_owned[0].end_hash <= local_owned[0].start_hash {
                    self.split_backoff.lock().insert(
                        dir_ino,
                        SplitBackoffEntry {
                            retry_not_before: None,
                            min_mutation_seq: u64::MAX,
                            reload_gen: cur_reload_gen,
                            local_partition_count: local_part_cnt,
                        },
                    );
                    drain_guard.in_flight = None;
                    continue;
                }
                (local_owned[0], dm.local_dentry_count)
            } else {
                let mut best_opt = None;
                let mut best_cnt = 0u64;
                let mut count_err = false;
                for p in local_owned {
                    if p.end_hash <= p.start_hash {
                        continue;
                    }
                    match self
                        .count_partition_entries(dir_ino, p.start_hash, p.end_hash)
                        .await
                    {
                        Ok(cnt) => {
                            if cnt >= best_cnt {
                                best_cnt = cnt;
                                best_opt = Some(p);
                            }
                        }
                        Err(_) => {
                            count_err = true;
                            break;
                        }
                    }
                }
                if count_err {
                    if self.is_leader() {
                        self.split_backoff.lock().insert(
                            dir_ino,
                            SplitBackoffEntry {
                                retry_not_before: Some(Instant::now() + Duration::from_millis(200)),
                                min_mutation_seq: 0,
                                reload_gen: cur_reload_gen,
                                local_partition_count: local_part_cnt,
                            },
                        );
                    }
                    self.fsm.requeue_split_candidate(dir_ino);
                    drain_guard.in_flight = None;
                    continue;
                }
                match best_opt {
                    Some(p) => (p, best_cnt),
                    None => {
                        self.split_backoff.lock().insert(
                            dir_ino,
                            SplitBackoffEntry {
                                retry_not_before: None,
                                min_mutation_seq: u64::MAX,
                                reload_gen: cur_reload_gen,
                                local_partition_count: local_part_cnt,
                            },
                        );
                        drain_guard.in_flight = None;
                        continue;
                    }
                }
            };
            if part_count < threshold {
                let needed_growth = threshold - part_count;
                let next_check_seq = cur_mut_seq.saturating_add(needed_growth);
                self.split_backoff.lock().insert(
                    dir_ino,
                    SplitBackoffEntry {
                        retry_not_before: None,
                        min_mutation_seq: next_check_seq,
                        reload_gen: cur_reload_gen,
                        local_partition_count: local_part_cnt,
                    },
                );
                drain_guard.in_flight = None;
                continue;
            }

            // Guard cascading splits on non-home shards until the upstream split has committed its
            // `CommitPartitionSplit` and `UpdateDirPartitionTable` on `dir_ino.home_shard()` (`R5 Blocking 2`).
            if self_shard != dir_ino.home_shard() {
                let home_confirmed =
                    self.fetch_dir_meta_any_shard(dir_ino)
                        .await
                        .is_ok_and(|home_dm| {
                            home_dm.partitions.iter().any(|p| {
                                p.owner_shard == self_shard
                                    && p.start_hash == target_part.start_hash
                                    && p.end_hash == target_part.end_hash
                            })
                        });
                if !home_confirmed {
                    if self.is_leader() {
                        self.split_backoff.lock().insert(
                            dir_ino,
                            SplitBackoffEntry {
                                retry_not_before: Some(Instant::now() + Duration::from_millis(200)),
                                min_mutation_seq: 0,
                                reload_gen: cur_reload_gen,
                                local_partition_count: local_part_cnt,
                            },
                        );
                    }
                    self.fsm.requeue_split_candidate(dir_ino);
                    drain_guard.in_flight = None;
                    continue;
                }
            }

            let ship_est = part_count / 2;
            let mut candidate_loads = Vec::with_capacity(other_shards.len());
            for &sh in &other_shards {
                if let Ok(load) = self
                    .call_remote_shard::<_, zulufs_common::GetShardLoadResp>(
                        sh,
                        RpcOpCode::NsGetShardLoad,
                        false,
                        &zulufs_common::GetShardLoadReq {
                            dir_ino: Some(dir_ino),
                        },
                    )
                    .await
                {
                    let improves_balance = load.dir_partition_count == 0
                        || (load.dir_local_dentries.saturating_add(ship_est) < part_count
                            && load.dir_local_dentries.saturating_add(ship_est) < threshold);
                    if improves_balance {
                        candidate_loads.push(load);
                    }
                }
            }
            let Some(best_dest) = candidate_loads
                .into_iter()
                .min_by_key(|l| (l.total_dentries, l.dir_local_dentries, l.shard_id.0))
            else {
                if self.is_leader() {
                    self.split_backoff.lock().insert(
                        dir_ino,
                        SplitBackoffEntry {
                            retry_not_before: Some(Instant::now() + Duration::from_millis(200)),
                            min_mutation_seq: 0,
                            reload_gen: cur_reload_gen,
                            local_partition_count: local_part_cnt,
                        },
                    );
                }
                self.fsm.requeue_split_candidate(dir_ino);
                drain_guard.in_flight = None;
                continue;
            };

            match self
                .split_dir_subrange_specific(
                    dir_ino,
                    Some((target_part.start_hash, target_part.end_hash)),
                    best_dest.shard_id,
                )
                .await
            {
                Ok(_) => {
                    self.split_backoff.lock().remove(&dir_ino);
                    splits_executed = splits_executed.saturating_add(1);
                }
                Err(_) => {
                    if self.is_leader() {
                        self.split_backoff.lock().insert(
                            dir_ino,
                            SplitBackoffEntry {
                                retry_not_before: Some(Instant::now() + Duration::from_millis(200)),
                                min_mutation_seq: 0,
                                reload_gen: cur_reload_gen,
                                local_partition_count: local_part_cnt,
                            },
                        );
                    }
                    self.fsm.requeue_split_candidate(dir_ino);
                }
            }
            drain_guard.in_flight = None;
        }
        Ok(splits_executed)
    }

    /// Periodically verifies that this `Namespace Group` leader's shard + current Raft membership
    /// endpoints are registered in `PlacementGroup`.
    pub async fn ensure_shard_registered_once(&self) -> zulufs_common::Result<()> {
        if !self.is_leader() {
            return Ok(());
        }
        let self_shard = self.fsm.config().home_shard;
        let eps: Vec<String> = {
            let m = self.raft.metrics().borrow().clone();
            m.membership_config
                .membership()
                .nodes()
                .map(|(_id, n)| n.addr.clone())
                .filter(|a| !a.is_empty())
                .collect()
        };
        if eps.is_empty() {
            return Ok(());
        }
        let routes = self
            .placement
            .resolve_shard_routes(Some(self_shard), false)
            .await;
        if routes.get(&self_shard) != Some(&eps) {
            let _ = self
                .placement
                .register_shard_anywhere(
                    zulufs_common::PlacementRegisterShardReq {
                        shard_id: self_shard,
                        endpoints: eps,
                    },
                    2,
                )
                .await;
        }
        Ok(())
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
        self.ensure_local_resource_shard("apply_outbox_op", req.item.target_shard)?;
        let is_qroot_op = matches!(
            req.item.op,
            zulufs_common::CrossShardOutboxOp::SetPartitionQuotaRoot { .. }
        );
        let pre_target_ino = match req.item.op {
            zulufs_common::CrossShardOutboxOp::DecrementNlink { inode_id, .. }
            | zulufs_common::CrossShardOutboxOp::RollbackIncrementNlink { inode_id, .. } => {
                Some(inode_id)
            }
            _ => None,
        };
        let mut forced_inos: std::collections::BTreeSet<InodeId> =
            std::collections::BTreeSet::new();
        let mut applied = false;
        for _attempt in 0..4u8 {
            let mut cand_set = forced_inos.clone();
            if let Some(ino) = pre_target_ino
                && let Ok(Some(attr)) = self.fsm.load_inode(self.kv.as_ref(), self.cfs, ino).await
                && attr.file_type == FileType::Regular
                && attr.nlink <= 1
                && attr.quota_root_ino.is_some()
            {
                cand_set.insert(ino);
            }
            let cands: Vec<InodeId> = cand_set.into_iter().collect();
            let _stripe_guards = self.lock_write_cap_freeze_stripes(&cands).await;
            let frozen = self.freeze_and_revoke_inodes(&cands, 30_000).await?;
            match self
                .propose_internal(NamespaceCmd::ApplyOutboxOp(req.clone()))
                .await
            {
                Ok(_) => {
                    self.unfreeze_inodes_if_still_frozen(&frozen).await;
                    applied = true;
                    break;
                }
                Err(ZulufsError::StaleHandle(ref msg))
                    if msg.starts_with("WRITE_CAP_REVOKE_REQUIRED:") =>
                {
                    self.unfreeze_inodes_if_still_frozen(&frozen).await;
                    if let Some(raw_id) = msg
                        .strip_prefix("WRITE_CAP_REVOKE_REQUIRED:")
                        .and_then(|s| s.parse::<u64>().ok())
                    {
                        forced_inos.insert(InodeId::from_raw(raw_id));
                    }
                }
                Err(e) => {
                    self.unfreeze_inodes_if_still_frozen(&frozen).await;
                    return Err(e);
                }
            }
        }
        if !applied {
            return Err(ZulufsError::Busy(
                "apply_outbox_op write-capability revocation contended; retry".into(),
            ));
        }
        if is_qroot_op {
            self.ensure_shard_write_cap_epoch_pushed(true).await?;
        }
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

    pub(crate) fn chunk_chain_delete_lock_for(
        &self,
        chain_id: zulufs_common::ChainId,
        chunk_id: ChunkId,
    ) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = self.chunk_chain_delete_locks.lock();
        if map.len() > 4096 {
            map.retain(|_, v| Arc::strong_count(v) > 1);
        }
        Arc::clone(
            map.entry((chain_id, chunk_id))
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    fn quota_coord_lock_for(&self, qroot: InodeId) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = self.quota_coord_locks.lock();
        if map.len() >= 256 {
            map.retain(|_, lock| Arc::strong_count(lock) > 1);
        }
        Arc::clone(
            map.entry(qroot)
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    #[inline]
    fn is_quota_request_impossible(
        q: &zulufs_common::DirQuota,
        need_bytes: u64,
        need_inodes: u64,
    ) -> bool {
        (q.max_bytes > 0 && need_bytes > q.max_bytes)
            || (q.max_inodes > 0 && need_inodes > q.max_inodes)
    }

    pub async fn set_dir_quota(
        &self,
        req: zulufs_common::SetDirQuotaReq,
    ) -> zulufs_common::Result<zulufs_common::DirQuota> {
        self.ensure_local_resource_shard("set_dir_quota", req.dir_ino.home_shard())?;
        let coord_lock = self.quota_coord_lock_for(req.dir_ino);
        let _coord_guard = coord_lock.lock().await;
        let dir_ino = req.dir_ino;
        let raw = self
            .propose_internal(NamespaceCmd::SetDirQuota(req))
            .await?;
        let quota: zulufs_common::DirQuota = zulufs_common::decode_compact(&raw)?;

        // Push the home shard's committed `CE/epoch` immediately so local writers are fenced
        // even if a remote shard is unreachable during the sync loop below.
        let _ = self.ensure_shard_write_cap_epoch_pushed(false).await;

        // `apply_set_dir_quota` atomically staged `SetPartitionQuotaRoot` items in `b"U/"` and
        // bumped `QuotaRootLedger.quota_epoch`. Converge outbox propagation AND remote grant
        // recalls with bounded retries; return `Err` if any remote shard remains unreachable
        // (while background `run_outbox_delivery_pass` + `run_quota_epoch_sync_pass` continue
        // durable compensation automatically).
        let mut last_sync_err: Option<ZulufsError> = None;
        for attempt in 0..8u8 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            let _ = self.run_outbox_delivery_pass().await;
            let has_pending_qroot_outbox = self.has_pending_quota_root_outbox(dir_ino).await?;
            match self.sync_quota_epoch_for_root_locked(dir_ino).await {
                Ok(()) if !has_pending_qroot_outbox => {
                    last_sync_err = None;
                    break;
                }
                Ok(()) => {
                    last_sync_err = Some(ZulufsError::TransportClosed(format!(
                        "SetPartitionQuotaRoot outbox delivery still pending for {dir_ino:?}"
                    )));
                }
                Err(e) => {
                    last_sync_err = Some(e);
                }
            }
        }
        if let Some(err) = last_sync_err {
            return Err(err);
        }
        self.ensure_shard_write_cap_epoch_pushed(true).await?;
        let refreshed = m5_enterprise::load_dir_quota(self.kv.as_ref(), self.cfs, dir_ino)
            .await?
            .unwrap_or(quota);
        Ok(refreshed)
    }

    async fn has_pending_quota_root_outbox(&self, dir_ino: InodeId) -> zulufs_common::Result<bool> {
        for (_k, v) in self
            .kv
            .scan_prefix(self.cfs.state_cf, PREFIX_OUTBOX)
            .await?
        {
            if let Ok(item) = schema::decode_persisted_outbox_item(&v)
                && matches!(
                    item.op,
                    zulufs_common::CrossShardOutboxOp::SetPartitionQuotaRoot {
                        dir_ino: target_dir,
                        ..
                    } if target_dir == dir_ino
                )
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub async fn get_dir_quota(
        &self,
        req: zulufs_common::GetDirQuotaReq,
    ) -> zulufs_common::Result<zulufs_common::GetDirQuotaResp> {
        self.ensure_local_resource_shard("get_dir_quota", req.dir_ino.home_shard())?;
        let _ = self.ensure_linearizable_leader().await?;
        let coord_lock = self.quota_coord_lock_for(req.dir_ino);
        let _coord_guard = coord_lock.lock().await;
        let Some(mut quota) =
            m5_enterprise::load_dir_quota(self.kv.as_ref(), self.cfs, req.dir_ino).await?
        else {
            return Ok(zulufs_common::GetDirQuotaResp { quota: None });
        };
        let ledger =
            m5_enterprise::load_quota_ledger(self.kv.as_ref(), self.cfs, req.dir_ino).await?;
        let self_shard = self.fsm.config().home_shard;
        let mut adj_bytes: i128 = 0;
        let mut adj_inodes: i128 = 0;
        const MAX_GET_DIR_QUOTA_CONCURRENCY: usize = 4;
        const GET_DIR_QUOTA_FANOUT_DEADLINE: Duration = Duration::from_millis(1500);
        const GET_DIR_QUOTA_PER_SHARD_TIMEOUT: Duration = Duration::from_millis(300);
        let remote_shards: Vec<zulufs_common::HomeShardId> = ledger
            .grants_by_shard
            .keys()
            .copied()
            .filter(|&sh| sh != self_shard)
            .collect();
        if !remote_shards.is_empty() {
            let _fanout_permit = self.quota_query_fanout_sem.try_acquire().map_err(|_| {
                ZulufsError::Busy(
                    "get_dir_quota cross-shard fan-out concurrency limit reached; retry".into(),
                )
            })?;
            let fanout_deadline = Instant::now() + GET_DIR_QUOTA_FANOUT_DEADLINE;
            let mut join_set: tokio::task::JoinSet<(
                zulufs_common::HomeShardId,
                Option<zulufs_common::GetQuotaGrantStatusResp>,
            )> = tokio::task::JoinSet::new();
            let mut next_idx = 0usize;
            while next_idx < remote_shards.len() || !join_set.is_empty() {
                while join_set.len() < MAX_GET_DIR_QUOTA_CONCURRENCY
                    && next_idx < remote_shards.len()
                {
                    let Some(rem) = fanout_deadline.checked_duration_since(Instant::now()) else {
                        join_set.abort_all();
                        return Err(ZulufsError::Busy(
                            "get_dir_quota cross-shard reconciliation deadline exceeded; retry"
                                .into(),
                        ));
                    };
                    let sh = remote_shards[next_idx];
                    next_idx += 1;
                    let rpc_timeout = rem.min(GET_DIR_QUOTA_PER_SHARD_TIMEOUT);
                    let placement = Arc::clone(&self.placement);
                    let transport = Arc::clone(&self.transport);
                    let node_secret = self.node_secret;
                    let dir_ino = req.dir_ino;
                    join_set.spawn(async move {
                        let res =
                            tokio::time::timeout(
                                rpc_timeout,
                                Self::call_remote_shard_with::<
                                    _,
                                    zulufs_common::GetQuotaGrantStatusResp,
                                >(
                                    &placement,
                                    &transport,
                                    &node_secret,
                                    sh,
                                    RpcOpCode::NsGetQuotaGrantStatus,
                                    false,
                                    &zulufs_common::GetQuotaGrantStatusReq {
                                        quota_root_ino: dir_ino,
                                    },
                                ),
                            )
                            .await;
                        let st = match res {
                            Ok(Ok(st)) => Some(st),
                            _ => None,
                        };
                        (sh, st)
                    });
                }
                let Some(rem) = fanout_deadline.checked_duration_since(Instant::now()) else {
                    join_set.abort_all();
                    return Err(ZulufsError::Busy(
                        "get_dir_quota cross-shard reconciliation deadline exceeded; retry".into(),
                    ));
                };
                match tokio::time::timeout(rem, join_set.join_next()).await {
                    Ok(Some(Ok((sh, Some(st))))) => {
                        let acked_for_sh = ledger.acked_recalls_by_shard.get(&sh);
                        let applied_seq = ledger
                            .applied_recall_seq_by_shard
                            .get(&sh)
                            .copied()
                            .unwrap_or(0);
                        let mut unapplied_rec_b = 0u64;
                        let mut unapplied_rec_i = 0u64;
                        let mut unapplied_ub: i128 = 0;
                        let mut unapplied_ui: i128 = 0;
                        for d in &st.pending_recalls {
                            let already_applied = (d.recall_seq > 0 && d.recall_seq <= applied_seq)
                                || acked_for_sh.is_some_and(|v| v.contains(&d.recall_id));
                            if !already_applied {
                                unapplied_rec_b = unapplied_rec_b.saturating_add(d.recalled_bytes);
                                unapplied_rec_i = unapplied_rec_i.saturating_add(d.recalled_inodes);
                                unapplied_ub =
                                    unapplied_ub.saturating_add(i128::from(d.net_unlimited_bytes));
                                unapplied_ui =
                                    unapplied_ui.saturating_add(i128::from(d.net_unlimited_inodes));
                            }
                        }
                        if st.initialized || !st.pending_recalls.is_empty() {
                            let eff_avail_b = st.avail_bytes.saturating_add(unapplied_rec_b);
                            let eff_avail_i = st.avail_inodes.saturating_add(unapplied_rec_i);
                            let eff_ub = i128::from(st.net_used_bytes).saturating_add(unapplied_ub);
                            let eff_ui =
                                i128::from(st.net_used_inodes).saturating_add(unapplied_ui);
                            // Accumulate signed adjustments across all remote shards in `i128` before
                            // clamping once to `u64` so cross-shard `bounded <-> unlimited` transitions
                            // never suffer premature per-shard saturation!
                            adj_bytes = adj_bytes
                                .saturating_add(eff_ub.saturating_sub(i128::from(eff_avail_b)));
                            adj_inodes = adj_inodes
                                .saturating_add(eff_ui.saturating_sub(i128::from(eff_avail_i)));
                        }
                    }
                    Ok(Some(Ok((sh, None)))) => {
                        join_set.abort_all();
                        return Err(ZulufsError::Busy(format!(
                            "get_dir_quota remote grant-holder reconciliation failed for {sh:?}; retry"
                        )));
                    }
                    Ok(Some(Err(_))) => {
                        join_set.abort_all();
                        return Err(ZulufsError::Busy(
                            "get_dir_quota remote grant-holder task failed; retry".into(),
                        ));
                    }
                    Ok(None) => break,
                    Err(_) => {
                        join_set.abort_all();
                        return Err(ZulufsError::Busy(
                            "get_dir_quota cross-shard reconciliation deadline exceeded; retry"
                                .into(),
                        ));
                    }
                }
            }
        }
        quota.used_bytes = i128::from(quota.used_bytes)
            .saturating_add(adj_bytes)
            .clamp(0, i128::from(u64::MAX)) as u64;
        quota.used_inodes = i128::from(quota.used_inodes)
            .saturating_add(adj_inodes)
            .clamp(0, i128::from(u64::MAX)) as u64;
        Ok(zulufs_common::GetDirQuotaResp { quota: Some(quota) })
    }

    pub async fn get_quota_grant_status(
        &self,
        req: zulufs_common::GetQuotaGrantStatusReq,
    ) -> zulufs_common::Result<zulufs_common::GetQuotaGrantStatusResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let g =
            m5_enterprise::load_quota_grant(self.kv.as_ref(), self.cfs, req.quota_root_ino).await?;
        Ok(zulufs_common::GetQuotaGrantStatusResp {
            initialized: g.initialized,
            quota_epoch: g.quota_epoch,
            avail_bytes: g.avail_bytes,
            avail_inodes: g.avail_inodes,
            net_used_bytes: g.net_used_bytes,
            net_used_inodes: g.net_used_inodes,
            pending_recalls: g.pending_ack_recalls.values().cloned().collect(),
        })
    }

    pub async fn recall_quota_grant(
        &self,
        req: zulufs_common::RecallQuotaGrantReq,
    ) -> zulufs_common::Result<zulufs_common::RecallQuotaGrantResp> {
        let raw = self
            .propose_internal(NamespaceCmd::RecallQuotaGrant(req))
            .await?;
        let mut resp: zulufs_common::RecallQuotaGrantResp = zulufs_common::decode_compact(&raw)?;
        self.ensure_shard_write_cap_epoch_pushed(true).await?;
        let pre_outbox = self
            .kv
            .scan_prefix(self.cfs.state_cf, PREFIX_OUTBOX)
            .await?
            .len();
        if pre_outbox > 0 {
            let delivered = self.run_outbox_delivery_pass().await.unwrap_or(0);
            let post_outbox = self
                .kv
                .scan_prefix(self.cfs.state_cf, PREFIX_OUTBOX)
                .await
                .map_or(pre_outbox, |r| r.len());
            let drained = pre_outbox.saturating_sub(post_outbox);
            resp.flushed_outbox_items = delivered.max(drained) as u64;
        }
        Ok(resp)
    }

    async fn quota_detach_targets_for_cmd(
        &self,
        cmd: &NamespaceCmd,
    ) -> (Vec<InodeId>, Vec<InodeId>) {
        let mut inodes = Vec::new();
        let mut dirs = Vec::new();
        match cmd {
            NamespaceCmd::Mkdir(r) => dirs.push(r.parent),
            NamespaceCmd::Create(r) => dirs.push(r.parent),
            NamespaceCmd::Symlink(r) => dirs.push(r.parent),
            NamespaceCmd::OpenRead { inode_id, .. }
            | NamespaceCmd::OpenWrite { inode_id, .. }
            | NamespaceCmd::FinishBufferRevoke { inode_id, .. } => {
                inodes.push(*inode_id);
            }
            NamespaceCmd::CloseFile { req: r, .. } => inodes.push(r.inode_id),
            NamespaceCmd::Setattr { req: r, .. } => inodes.push(r.inode_id),
            NamespaceCmd::Truncate { req: r, .. } => inodes.push(r.inode_id),
            NamespaceCmd::ReserveChunks(r) => inodes.push(r.inode_id),
            NamespaceCmd::ReserveChunksV2(r) => inodes.push(r.inode_id),
            NamespaceCmd::AuthorizeChunkRedirect { req: r, .. } => inodes.push(r.chunk_id.inode_id),
            NamespaceCmd::RecordChunkStripeOverride(r)
            | NamespaceCmd::RecordAuthorizedChunkStripeOverride(r) => {
                inodes.push(r.chunk_id.inode_id);
            }
            NamespaceCmd::CommitWriteBarrier(r) => inodes.push(r.inode_id),
            NamespaceCmd::ReportSessionState { reported_sizes, .. } => {
                for rep in reported_sizes {
                    if !inodes.contains(&rep.inode_id) {
                        inodes.push(rep.inode_id);
                    }
                }
            }
            NamespaceCmd::Rename(r)
            | NamespaceCmd::RenameChecked {
                req: CheckedRenameReq { req: r, .. },
                ..
            } => {
                dirs.push(r.src_parent);
                if r.dst_parent != r.src_parent {
                    dirs.push(r.dst_parent);
                }
                for (p, name) in [(r.src_parent, &r.src_name), (r.dst_parent, &r.dst_name)] {
                    let h16 = zulufs_common::dir_name_hash16(name.as_bytes());
                    if let Ok(Some(de)) = self
                        .kv
                        .get_dentry(self.cfs.dir_cf, p, h16, name.as_bytes())
                        .await
                        && !inodes.contains(&de.inode_id)
                    {
                        inodes.push(de.inode_id);
                    }
                }
            }
            NamespaceCmd::SealAndAtomicRename(r)
            | NamespaceCmd::SealAndAtomicRenameChecked {
                req: CheckedSealAndAtomicRenameReq { req: r, .. },
                ..
            } => {
                dirs.push(r.tmp_parent);
                if r.dst_parent != r.tmp_parent {
                    dirs.push(r.dst_parent);
                }
                for (p, name) in [(r.tmp_parent, &r.tmp_name), (r.dst_parent, &r.dst_name)] {
                    let h16 = zulufs_common::dir_name_hash16(name.as_bytes());
                    if let Ok(Some(de)) = self
                        .kv
                        .get_dentry(self.cfs.dir_cf, p, h16, name.as_bytes())
                        .await
                        && !inodes.contains(&de.inode_id)
                    {
                        inodes.push(de.inode_id);
                    }
                }
            }
            _ => {}
        }
        (inodes, dirs)
    }

    async fn topup_chunk_reservation_headroom(&self, cmd: &NamespaceCmd) {
        let self_shard = self.fsm.config().home_shard;
        let target: Option<(InodeId, u64, bool)> = match cmd {
            NamespaceCmd::Create(req) => {
                if let Some(sz) = req.expected_size
                    && sz > 0
                    && let Ok(chunks) = m5_enterprise::validate_expected_size_chunks(sz)
                    && let Ok(Some(dm)) = self
                        .fsm
                        .load_dir_meta(self.kv.as_ref(), self.cfs, req.parent)
                        .await
                    && let Some(qroot) = dm.quota_root_ino
                {
                    let desired =
                        u64::from(chunks).saturating_mul(zulufs_common::CHUNK_SIZE_BYTES as u64);
                    Some((qroot, desired, false))
                } else {
                    None
                }
            }
            NamespaceCmd::OpenWrite {
                inode_id,
                trunc,
                expected_size,
                ..
            } => {
                let expected_chunks = expected_size.and_then(|sz| {
                    if sz > 0 {
                        m5_enterprise::validate_expected_size_chunks(sz).ok()
                    } else {
                        None
                    }
                });
                let attr = self
                    .fsm
                    .load_inode(self.kv.as_ref(), self.cfs, *inode_id)
                    .await
                    .ok()
                    .flatten();
                let open_st = self
                    .fsm
                    .load_open_state(self.kv.as_ref(), self.cfs, *inode_id)
                    .await
                    .ok();
                if let (Some(attr), Some(open_st)) = (attr, open_st)
                    && let Some(qroot) = attr.quota_root_ino
                {
                    let cur_qr = if *trunc {
                        0
                    } else {
                        m5_enterprise::load_inode_quota_reserved_bytes(
                            self.kv.as_ref(),
                            self.cfs,
                            *inode_id,
                        )
                        .await
                        .unwrap_or(0)
                    };
                    let base_sz = if *trunc { 0 } else { attr.size };
                    let base_upper = if *trunc {
                        0
                    } else {
                        attr.alloc_map.reserved_upper_bound()
                    };
                    let explicit_growth = expected_size.is_some_and(|sz| sz > base_sz);
                    let (desired, allow_from_zero) = if let Some(need) = expected_chunks
                        && need > base_upper
                        && matches!(attr.alloc_map, zulufs_common::ChunkAllocMap::Dense { .. })
                    {
                        (
                            u64::from(need)
                                .saturating_mul(zulufs_common::CHUNK_SIZE_BYTES as u64)
                                .saturating_sub(base_sz)
                                .saturating_sub(cur_qr),
                            false,
                        )
                    } else if explicit_growth {
                        (
                            m5_enterprise::inode_max_writable_tail_bytes(&attr.alloc_map, base_sz)
                                .saturating_sub(cur_qr),
                            false,
                        )
                    } else if !*trunc && open_st.total_writer_handles() == 0 {
                        (
                            m5_enterprise::inode_max_writable_tail_bytes(
                                &attr.alloc_map,
                                attr.size,
                            )
                            .saturating_sub(cur_qr),
                            true,
                        )
                    } else {
                        (0, false)
                    };
                    Some((qroot, desired, allow_from_zero))
                } else {
                    None
                }
            }
            NamespaceCmd::ReserveChunks(req) => {
                if let Ok(Some(attr)) = self
                    .fsm
                    .load_inode(self.kv.as_ref(), self.cfs, req.inode_id)
                    .await
                    && let Some(qroot) = attr.quota_root_ino
                {
                    let cur_qr = m5_enterprise::load_inode_quota_reserved_bytes(
                        self.kv.as_ref(),
                        self.cfs,
                        req.inode_id,
                    )
                    .await
                    .unwrap_or(0);
                    let chunk_bytes = zulufs_common::CHUNK_SIZE_BYTES as u64;
                    let chunk_end = u64::from(req.target_chunk_idx)
                        .saturating_add(1)
                        .saturating_mul(chunk_bytes);
                    let existing_upper_end = u64::from(attr.alloc_map.reserved_upper_bound())
                        .saturating_mul(chunk_bytes);
                    let desired = chunk_end
                        .max(existing_upper_end)
                        .saturating_sub(attr.size.saturating_add(cur_qr));
                    Some((qroot, desired, false))
                } else {
                    None
                }
            }
            NamespaceCmd::ReserveChunksV2(req) => {
                if let Ok(Some(attr)) = self
                    .fsm
                    .load_inode(self.kv.as_ref(), self.cfs, req.inode_id)
                    .await
                    && let Some(qroot) = attr.quota_root_ino
                {
                    let cur_qr = m5_enterprise::load_inode_quota_reserved_bytes(
                        self.kv.as_ref(),
                        self.cfs,
                        req.inode_id,
                    )
                    .await
                    .unwrap_or(0);
                    let chunk_bytes = zulufs_common::CHUNK_SIZE_BYTES as u64;
                    let chunk_end = u64::from(req.target_chunk_idx)
                        .saturating_add(1)
                        .saturating_mul(chunk_bytes);
                    let existing_upper_end = u64::from(attr.alloc_map.reserved_upper_bound())
                        .saturating_mul(chunk_bytes);
                    let paid = attr.size.saturating_add(cur_qr);
                    let desired = if req.min_write_end.is_some_and(|m| m <= attr.size) {
                        0
                    } else {
                        chunk_end.max(existing_upper_end).saturating_sub(paid)
                    };
                    Some((qroot, desired, false))
                } else {
                    None
                }
            }
            NamespaceCmd::RecordChunkStripeOverride(req) => {
                if let Ok(Some(attr)) = self
                    .fsm
                    .load_inode(self.kv.as_ref(), self.cfs, req.chunk_id.inode_id)
                    .await
                    && let Some(qroot) = attr.quota_root_ino
                    && !attr.alloc_map.is_allocated(req.chunk_id.chunk_index)
                {
                    let cur_qr = m5_enterprise::load_inode_quota_reserved_bytes(
                        self.kv.as_ref(),
                        self.cfs,
                        req.chunk_id.inode_id,
                    )
                    .await
                    .unwrap_or(0);
                    let chunk_bytes = zulufs_common::CHUNK_SIZE_BYTES as u64;
                    let chunk_end = u64::from(req.chunk_id.chunk_index)
                        .saturating_add(1)
                        .saturating_mul(chunk_bytes);
                    let existing_upper_end = u64::from(attr.alloc_map.reserved_upper_bound())
                        .saturating_mul(chunk_bytes);
                    let desired = chunk_end
                        .max(existing_upper_end)
                        .saturating_sub(attr.size.saturating_add(cur_qr));
                    Some((qroot, desired, false))
                } else {
                    None
                }
            }
            NamespaceCmd::Rename(req)
            | NamespaceCmd::RenameChecked {
                req: CheckedRenameReq { req, .. },
                ..
            } => {
                let src_dm = self
                    .fsm
                    .load_dir_meta(self.kv.as_ref(), self.cfs, req.src_parent)
                    .await
                    .ok()
                    .flatten();
                let dst_dm = self
                    .fsm
                    .load_dir_meta(self.kv.as_ref(), self.cfs, req.dst_parent)
                    .await
                    .ok()
                    .flatten();
                if let (Some(src_dm), Some(dst_dm)) = (src_dm, dst_dm)
                    && src_dm.quota_root_ino != dst_dm.quota_root_ino
                    && let Some(dst_qr) = dst_dm.quota_root_ino
                {
                    let h16 = zulufs_common::dir_name_hash16(req.src_name.as_bytes());
                    if let Ok(Some(src_entry)) = self
                        .kv
                        .get_dentry(
                            self.cfs.dir_cf,
                            req.src_parent,
                            h16,
                            req.src_name.as_bytes(),
                        )
                        .await
                        && let Ok(Some(src_attr)) = self
                            .fsm
                            .load_inode(self.kv.as_ref(), self.cfs, src_entry.inode_id)
                            .await
                        && let Ok(src_open) = self
                            .fsm
                            .load_open_state(self.kv.as_ref(), self.cfs, src_entry.inode_id)
                            .await
                        && src_attr.file_type == FileType::Regular
                        && src_open.total_writer_handles() > 0
                    {
                        let desired = m5_enterprise::inode_max_writable_tail_bytes(
                            &src_attr.alloc_map,
                            src_attr.size,
                        );
                        Some((dst_qr, desired, false))
                    } else {
                        None
                    }
                } else {
                    None
                }
            }
            _ => None,
        };
        let Some((qroot, desired_bytes, allow_from_zero)) = target else {
            return;
        };
        if desired_bytes == 0 {
            return;
        }
        if qroot.home_shard() != self_shard {
            if let Ok(cur) =
                m5_enterprise::load_quota_grant(self.kv.as_ref(), self.cfs, qroot).await
                && ((!cur.initialized && allow_from_zero)
                    || (cur.initialized
                        && !cur.unquoted
                        && !cur.max_bytes_unlimited
                        && (allow_from_zero || cur.avail_bytes > 0)
                        && cur.avail_bytes < desired_bytes))
            {
                if allow_from_zero {
                    let _ = tokio::time::timeout(
                        Duration::from_millis(250),
                        self.acquire_remote_quota_grant(qroot, 0, 0, desired_bytes, cmd),
                    )
                    .await;
                } else {
                    let _ = self
                        .acquire_remote_quota_grant(qroot, 0, 0, desired_bytes, cmd)
                        .await;
                }
            }
        } else if let Ok(Some(q)) =
            m5_enterprise::load_dir_quota(self.kv.as_ref(), self.cfs, qroot).await
            && q.max_bytes > 0
        {
            let rem = q.max_bytes.saturating_sub(q.used_bytes);
            let target_b = desired_bytes.min(q.max_bytes);
            if rem > 0 && rem < target_b {
                let coord_lock = self.quota_coord_lock_for(qroot);
                let _coord_guard = coord_lock.lock().await;
                let _ = self
                    .recall_remote_grants_with_extra_locked(qroot, None, None, true, 0, 0)
                    .await;
            }
        }
    }

    async fn acquire_remote_quota_grant(
        &self,
        qroot: InodeId,
        need_bytes: u64,
        need_inodes: u64,
        pref_bytes: u64,
        cmd: &NamespaceCmd,
    ) -> zulufs_common::Result<()> {
        let _grant_guard = self.quota_grant_lock.lock().await;
        let _ = self.ensure_linearizable_leader().await?;
        let cur = m5_enterprise::load_quota_grant(self.kv.as_ref(), self.cfs, qroot).await?;
        if cur.initialized
            && (cur.unquoted
                || ((cur.max_bytes_unlimited || cur.avail_bytes >= need_bytes.max(pref_bytes))
                    && (cur.max_inodes_unlimited || cur.avail_inodes >= need_inodes)))
        {
            return Ok(());
        }
        let min_bytes = if cur.initialized && cur.max_bytes_unlimited {
            0
        } else if cur.initialized {
            need_bytes.saturating_sub(cur.avail_bytes)
        } else {
            need_bytes
        };
        let preferred_req = if cur.initialized && cur.max_bytes_unlimited {
            0
        } else if cur.initialized {
            pref_bytes.saturating_sub(cur.avail_bytes).max(min_bytes)
        } else {
            pref_bytes.max(min_bytes)
        };
        let min_inodes = if cur.initialized && cur.max_inodes_unlimited {
            0
        } else if cur.initialized {
            need_inodes.saturating_sub(cur.avail_inodes)
        } else {
            need_inodes
        };
        let prev_avail = (cur.avail_bytes, cur.avail_inodes);
        let prev_epoch = cur.quota_epoch;
        let confirmed_grant_ids: Vec<u64> = cur
            .pending_confirm_grant_ids
            .iter()
            .take(m5_enterprise::MAX_CONFIRMED_GRANT_IDS_PER_RPC)
            .copied()
            .collect();
        let grant_id = self.alloc_saga_id().await?;
        let req = zulufs_common::AcquireQuotaGrantReq {
            grant_id,
            requester_shard: self.fsm.config().home_shard,
            quota_root_ino: qroot,
            min_bytes,
            min_inodes,
            preferred_bytes: preferred_req,
            confirmed_grant_ids: confirmed_grant_ids.clone(),
        };
        let resp: zulufs_common::AcquireQuotaGrantResp = match self
            .call_remote_shard(
                qroot.home_shard(),
                RpcOpCode::NsAcquireQuotaGrant,
                true,
                &req,
            )
            .await
        {
            Ok(r) => r,
            Err(ZulufsError::QuotaExceeded(msg)) => {
                // If peer outbox flushing during `NsAcquireQuotaGrant` delivered a `DecrementNlink`
                // credit directly into our local `QuotaGrantRecord.avail_*` (or updated epoch),
                // let `propose_quota_aware` retry with the newly credited local allowance!
                let after =
                    m5_enterprise::load_quota_grant(self.kv.as_ref(), self.cfs, qroot).await?;
                if after.initialized
                    && (after.unquoted
                        || after.avail_bytes > prev_avail.0
                        || after.avail_inodes > prev_avail.1
                        || after.quota_epoch > prev_epoch)
                {
                    return Ok(());
                }
                return Err(ZulufsError::QuotaExceeded(msg));
            }
            Err(other) => return Err(other),
        };
        if !resp.has_quota && resp.quota_epoch == 0 {
            let (detach_inodes, detach_dirs) = self.quota_detach_targets_for_cmd(cmd).await;
            let _ = self
                .propose_internal(NamespaceCmd::DetachDeletedQuotaRoot {
                    resp,
                    confirmed_grant_ids,
                    detach_inodes,
                    detach_dirs,
                })
                .await?;
        } else {
            let _ = self
                .propose_internal(NamespaceCmd::InstallQuotaGrantConfirmed {
                    resp,
                    confirmed_grant_ids,
                })
                .await?;
        }
        Ok(())
    }

    /// Home-shard `Quota Grant` allocator (`0x0339`, `ADR-0016`): recalls idle remote grants when
    /// root headroom `< 10%` or insufficient, evicts oldest `Trash Entry` items (`FIFO`) on quota
    /// pressure, and commits `AllocateQuotaGrant`.
    pub async fn acquire_quota_grant(
        &self,
        req: zulufs_common::AcquireQuotaGrantReq,
    ) -> zulufs_common::Result<zulufs_common::AcquireQuotaGrantResp> {
        self.ensure_local_resource_shard("acquire_quota_grant", req.quota_root_ino.home_shard())?;
        let coord_lock = self.quota_coord_lock_for(req.quota_root_ino);
        let mut _coord_guard = coord_lock.lock().await;
        let _ = self.ensure_linearizable_leader().await?;

        // Reconcile any shards (including `req.requester_shard`!) that have not yet synced to
        // `ledger.quota_epoch` after a prior `SetDirQuota` (`bounded <-> unlimited` or tightened
        // limit), ensuring `req.requester_shard` NEVER installs a new-epoch grant on top of
        // un-flushed old-epoch `avail_*` / `net_used_*` deltas!
        {
            let ledger =
                m5_enterprise::load_quota_ledger(self.kv.as_ref(), self.cfs, req.quota_root_ino)
                    .await?;
            let self_shard = self.fsm.config().home_shard;
            let requester_needs_sync = ledger.grants_by_shard.contains_key(&req.requester_shard)
                && ledger
                    .synced_epoch_by_shard
                    .get(&req.requester_shard)
                    .copied()
                    .unwrap_or(0)
                    < ledger.quota_epoch;
            let any_needs_sync = ledger.grants_by_shard.keys().any(|&sh| {
                sh != self_shard
                    && ledger.synced_epoch_by_shard.get(&sh).copied().unwrap_or(0)
                        < ledger.quota_epoch
            });
            if any_needs_sync {
                let sync_res = self
                    .sync_quota_epoch_for_root_locked(req.quota_root_ino)
                    .await;
                if requester_needs_sync {
                    sync_res?;
                }
            }
        }
        // Re-load ledger after epoch sync: fast-reject out-of-order shard-scoped `grant_id`s and
        // reconcile any dropped prior unconfirmed grant belonging to `req.requester_shard` BEFORE
        // allocating a newer grant so `evicted_grant_watermark` can never leapfrog a skipped grant!
        {
            let ledger =
                m5_enterprise::load_quota_ledger(self.kv.as_ref(), self.cfs, req.quota_root_ino)
                    .await?;
            let self_shard = self.fsm.config().home_shard;
            let is_cached = ledger.issued_grants.contains_key(&req.grant_id);
            let shard_scoped_grant = (req.grant_id >> 48) == u64::from(req.requester_shard.0);
            if !is_cached && shard_scoped_grant {
                let max_seen = ledger
                    .max_grant_id_by_shard
                    .get(&req.requester_shard)
                    .copied()
                    .unwrap_or(0);
                if req.grant_id <= max_seen {
                    return Err(ZulufsError::StaleHandle(format!(
                        "stale out-of-order quota grant_id {} <= {} for shard {:?}",
                        req.grant_id, max_seen, req.requester_shard
                    )));
                }
            }
            if req.requester_shard != self_shard && !is_cached {
                let has_stale_unconfirmed_for_requester =
                    ledger
                        .unconfirmed_grants
                        .iter()
                        .any(|(&gid, &(gsh, _, _))| {
                            gsh == req.requester_shard
                                && gid != req.grant_id
                                && !req.confirmed_grant_ids.contains(&gid)
                        });
                if has_stale_unconfirmed_for_requester {
                    self.recall_remote_grants_targets_locked(
                        req.quota_root_ino,
                        &[req.requester_shard],
                        u64::MAX,
                        u64::MAX,
                        true,
                    )
                    .await?;
                }
            }
        }

        let active_shards = self
            .placement
            .resolve_shard_routes(None, false)
            .await
            .len()
            .max(2);

        if let Some(q) =
            m5_enterprise::load_dir_quota(self.kv.as_ref(), self.cfs, req.quota_root_ino).await?
            && !Self::is_quota_request_impossible(&q, req.min_bytes, req.min_inodes)
        {
            let rem_b = q.max_bytes.saturating_sub(q.used_bytes);
            let rem_i = q.max_inodes.saturating_sub(q.used_inodes);
            let low_b = q.max_bytes > 0
                && (rem_b < req.min_bytes
                    || rem_b < req.preferred_bytes
                    || u128::from(rem_b) * 10 < u128::from(q.max_bytes));
            let low_i = q.max_inodes > 0
                && (rem_i < req.min_inodes || u128::from(rem_i) * 10 < u128::from(q.max_inodes));
            if low_b || low_i {
                let _ = self
                    .recall_remote_grants_locked(
                        req.quota_root_ino,
                        Some(req.requester_shard),
                        0,
                        0,
                    )
                    .await;
            }
            if let Some(q2) =
                m5_enterprise::load_dir_quota(self.kv.as_ref(), self.cfs, req.quota_root_ino)
                    .await?
            {
                if req.min_bytes == 0
                    && req.min_inodes == 0
                    && req.preferred_bytes > 0
                    && q2.max_bytes > 0
                    && q2.used_bytes >= q2.max_bytes
                {
                    return Err(ZulufsError::QuotaExceeded(
                        "quota top-up skipped: no free bytes remaining".into(),
                    ));
                }
                let rem_b2 = q2.max_bytes.saturating_sub(q2.used_bytes);
                let rem_i2 = q2.max_inodes.saturating_sub(q2.used_inodes);
                let def_b = if q2.max_bytes > 0 {
                    req.min_bytes.saturating_sub(rem_b2)
                } else {
                    0
                };
                let def_i = if q2.max_inodes > 0 {
                    req.min_inodes.saturating_sub(rem_i2)
                } else {
                    0
                };
                if def_b > 0 || def_i > 0 {
                    // Snapshot `req.requester_shard`'s pre-existing `(avail_bytes, avail_inodes)`
                    // floor, flush its pending outboxes / unconfirmed grants WITHOUT stripping its
                    // already-installed allowance (since `req.min_*` only requests the incremental
                    // shortfall `need - cur.avail_*`!), then recall idle grants + flush outboxes
                    // across all other peer shards!
                    let self_shard = self.fsm.config().home_shard;
                    let mut requester_floor: (u64, u64) = if req.requester_shard != self_shard {
                        match self
                            .call_remote_shard::<_, zulufs_common::GetQuotaGrantStatusResp>(
                                req.requester_shard,
                                RpcOpCode::NsGetQuotaGrantStatus,
                                false,
                                &zulufs_common::GetQuotaGrantStatusReq {
                                    quota_root_ino: req.quota_root_ino,
                                },
                            )
                            .await
                        {
                            Ok(st) if st.initialized => (st.avail_bytes, st.avail_inodes),
                            Ok(_) => (0, 0),
                            Err(_) => (u64::MAX, u64::MAX),
                        }
                    } else {
                        (u64::MAX, u64::MAX)
                    };
                    if req.requester_shard != self_shard {
                        let _ = self
                            .recall_remote_grants_targets_locked(
                                req.quota_root_ino,
                                &[req.requester_shard],
                                requester_floor.0,
                                requester_floor.1,
                                false,
                            )
                            .await;
                    }
                    let _ = self
                        .recall_remote_grants_with_extra_locked(
                            req.quota_root_ino,
                            Some(req.requester_shard),
                            None,
                            true,
                            0,
                            0,
                        )
                        .await;
                    let mut q3 = m5_enterprise::load_dir_quota(
                        self.kv.as_ref(),
                        self.cfs,
                        req.quota_root_ino,
                    )
                    .await?
                    .unwrap_or(q2);
                    let mut need_trash_b = if q3.max_bytes > 0 && req.min_bytes > 0 {
                        q3.used_bytes
                            .saturating_add(req.min_bytes)
                            .saturating_sub(q3.max_bytes)
                    } else {
                        0
                    };
                    let mut need_trash_i = if q3.max_inodes > 0 && req.min_inodes > 0 {
                        q3.used_inodes
                            .saturating_add(req.min_inodes)
                            .saturating_sub(q3.max_inodes)
                    } else {
                        0
                    };
                    // If peer outbox flushing delivered a `DecrementNlink` credit directly into
                    // `req.requester_shard`'s `avail_*` above `requester_floor`, reclaim only that
                    // surplus back to `qroot.home_shard()` before evicting any `Trash Entry`!
                    if (need_trash_b > 0 || need_trash_i > 0)
                        && req.requester_shard != self_shard
                        && requester_floor != (u64::MAX, u64::MAX)
                    {
                        let _ = self
                            .recall_remote_grants_targets_locked(
                                req.quota_root_ino,
                                &[req.requester_shard],
                                requester_floor.0,
                                requester_floor.1,
                                false,
                            )
                            .await;
                        q3 = m5_enterprise::load_dir_quota(
                            self.kv.as_ref(),
                            self.cfs,
                            req.quota_root_ino,
                        )
                        .await?
                        .unwrap_or(q3);
                        need_trash_b = if q3.max_bytes > 0 && req.min_bytes > 0 {
                            q3.used_bytes
                                .saturating_add(req.min_bytes)
                                .saturating_sub(q3.max_bytes)
                        } else {
                            0
                        };
                        need_trash_i = if q3.max_inodes > 0 && req.min_inodes > 0 {
                            q3.used_inodes
                                .saturating_add(req.min_inodes)
                                .saturating_sub(q3.max_inodes)
                        } else {
                            0
                        };
                    }
                    for _pass in 0..8u8 {
                        if need_trash_b == 0 && need_trash_i == 0 {
                            break;
                        }
                        match Box::pin(self.reclaim_quota_pressure_trash_locked(
                            req.quota_root_ino,
                            need_trash_b,
                            need_trash_i,
                            req.min_bytes,
                            req.min_inodes,
                            Some((req.requester_shard, requester_floor.0, requester_floor.1)),
                        ))
                        .await?
                        {
                            TrashReclaimOutcome::Satisfied | TrashReclaimOutcome::Exhausted => {
                                break;
                            }
                            TrashReclaimOutcome::MadePartialProgress
                            | TrashReclaimOutcome::ScannedPrefix => {
                                drop(_coord_guard);
                                tokio::task::yield_now().await;
                                _coord_guard = coord_lock.lock().await;
                                let _ = self.ensure_linearizable_leader().await?;
                                let ledger = m5_enterprise::load_quota_ledger(
                                    self.kv.as_ref(),
                                    self.cfs,
                                    req.quota_root_ino,
                                )
                                .await?;
                                if ledger
                                    .synced_epoch_by_shard
                                    .get(&req.requester_shard)
                                    .copied()
                                    .unwrap_or(0)
                                    < ledger.quota_epoch
                                {
                                    self.sync_quota_epoch_for_root_locked(req.quota_root_ino)
                                        .await?;
                                }
                                if req.requester_shard != self_shard
                                    && let Ok(st) = self
                                        .call_remote_shard::<_, zulufs_common::GetQuotaGrantStatusResp>(
                                            req.requester_shard,
                                            RpcOpCode::NsGetQuotaGrantStatus,
                                            false,
                                            &zulufs_common::GetQuotaGrantStatusReq {
                                                quota_root_ino: req.quota_root_ino,
                                            },
                                        )
                                        .await
                                {
                                    if st.initialized {
                                        requester_floor.0 = requester_floor.0.min(st.avail_bytes);
                                        requester_floor.1 = requester_floor.1.min(st.avail_inodes);
                                    } else {
                                        requester_floor = (0, 0);
                                    }
                                }
                                let Some(q_next) = m5_enterprise::load_dir_quota(
                                    self.kv.as_ref(),
                                    self.cfs,
                                    req.quota_root_ino,
                                )
                                .await?
                                else {
                                    break;
                                };
                                if Self::is_quota_request_impossible(
                                    &q_next,
                                    req.min_bytes,
                                    req.min_inodes,
                                ) {
                                    break;
                                }
                                need_trash_b = if q_next.max_bytes > 0 && req.min_bytes > 0 {
                                    q_next
                                        .used_bytes
                                        .saturating_add(req.min_bytes)
                                        .saturating_sub(q_next.max_bytes)
                                } else {
                                    0
                                };
                                need_trash_i = if q_next.max_inodes > 0 && req.min_inodes > 0 {
                                    q_next
                                        .used_inodes
                                        .saturating_add(req.min_inodes)
                                        .saturating_sub(q_next.max_inodes)
                                } else {
                                    0
                                };
                            }
                        }
                    }
                }
            }
        }

        let raw = self
            .propose_internal(NamespaceCmd::AllocateQuotaGrant {
                req,
                active_shard_count: active_shards,
            })
            .await?;
        zulufs_common::decode_compact(&raw)
    }

    async fn reclaim_home_quota_headroom(
        &self,
        qroot: InodeId,
        op_need_bytes: u64,
        op_need_inodes: u64,
    ) -> zulufs_common::Result<bool> {
        let coord_lock = self.quota_coord_lock_for(qroot);
        let mut _coord_guard = coord_lock.lock().await;
        let _ = self.ensure_linearizable_leader().await?;
        let q_pre = m5_enterprise::load_dir_quota(self.kv.as_ref(), self.cfs, qroot).await?;
        if q_pre
            .as_ref()
            .is_some_and(|q| Self::is_quota_request_impossible(q, op_need_bytes, op_need_inodes))
        {
            return Ok(false);
        }
        let (rec_b, rec_i) = self
            .recall_remote_grants_with_extra_locked(qroot, None, None, true, 0, 0)
            .await?;
        let mut any_freed = rec_b > 0 || rec_i > 0;
        let Some(q) = m5_enterprise::load_dir_quota(self.kv.as_ref(), self.cfs, qroot).await?
        else {
            return Ok(any_freed);
        };
        // Compute true remaining deficit directly from committed `DirQuota` AFTER recall + peer
        // outbox drain so any synchronously delivered `DecrementNlink` / `AdjustQuota` credit lets
        // `propose_quota_aware` retry immediately without spurious `EDQUOT`!
        let mut still_def_b = if q.max_bytes > 0 {
            q.used_bytes
                .saturating_add(op_need_bytes)
                .saturating_sub(q.max_bytes)
        } else {
            0
        };
        let mut still_def_i = if q.max_inodes > 0 {
            q.used_inodes
                .saturating_add(op_need_inodes)
                .saturating_sub(q.max_inodes)
        } else {
            0
        };
        if still_def_b == 0 && still_def_i == 0 {
            return Ok(true);
        }
        for _pass in 0..8u8 {
            if still_def_b == 0 && still_def_i == 0 {
                return Ok(true);
            }
            let outcome = Box::pin(self.reclaim_quota_pressure_trash_locked(
                qroot,
                still_def_b,
                still_def_i,
                op_need_bytes,
                op_need_inodes,
                None,
            ))
            .await?;
            match outcome {
                TrashReclaimOutcome::Satisfied => return Ok(true),
                TrashReclaimOutcome::Exhausted => break,
                TrashReclaimOutcome::MadePartialProgress | TrashReclaimOutcome::ScannedPrefix => {
                    if outcome == TrashReclaimOutcome::MadePartialProgress {
                        any_freed = true;
                    }
                    drop(_coord_guard);
                    tokio::task::yield_now().await;
                    _coord_guard = coord_lock.lock().await;
                    let _ = self.ensure_linearizable_leader().await?;
                    let Some(q_next) =
                        m5_enterprise::load_dir_quota(self.kv.as_ref(), self.cfs, qroot).await?
                    else {
                        return Ok(true);
                    };
                    if Self::is_quota_request_impossible(&q_next, op_need_bytes, op_need_inodes) {
                        break;
                    }
                    still_def_b = if q_next.max_bytes > 0 {
                        q_next
                            .used_bytes
                            .saturating_add(op_need_bytes)
                            .saturating_sub(q_next.max_bytes)
                    } else {
                        0
                    };
                    still_def_i = if q_next.max_inodes > 0 {
                        q_next
                            .used_inodes
                            .saturating_add(op_need_inodes)
                            .saturating_sub(q_next.max_inodes)
                    } else {
                        0
                    };
                }
            }
        }
        if any_freed {
            return Ok(true);
        }
        // Re-check `DirQuota` in case a concurrent background TTL `sweep_expired_freezes_and_trash`
        // or peer outbox delivery satisfied `(op_need_bytes, op_need_inodes)` while we were scanning!
        if let Some(q_after) =
            m5_enterprise::load_dir_quota(self.kv.as_ref(), self.cfs, qroot).await?
        {
            let ok_b = q_after.max_bytes == 0
                || q_after.used_bytes.saturating_add(op_need_bytes) <= q_after.max_bytes;
            let ok_i = q_after.max_inodes == 0
                || q_after.used_inodes.saturating_add(op_need_inodes) <= q_after.max_inodes;
            if ok_b && ok_i {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn recall_remote_grants_locked(
        &self,
        qroot: InodeId,
        exclude_shard: Option<zulufs_common::HomeShardId>,
        keep_max_bytes: u64,
        keep_max_inodes: u64,
    ) -> zulufs_common::Result<(u64, u64)> {
        self.recall_remote_grants_with_extra_locked(
            qroot,
            exclude_shard,
            None,
            false,
            keep_max_bytes,
            keep_max_inodes,
        )
        .await
    }

    async fn recall_remote_grants_with_extra_locked(
        &self,
        qroot: InodeId,
        exclude_shard: Option<zulufs_common::HomeShardId>,
        extra_shard: Option<zulufs_common::HomeShardId>,
        flush_all_peer_outboxes: bool,
        keep_max_bytes: u64,
        keep_max_inodes: u64,
    ) -> zulufs_common::Result<(u64, u64)> {
        if flush_all_peer_outboxes {
            self.flush_pending_outbox_best_effort().await;
        }
        let (mut total_b, mut total_i, peer_outboxes_flushed) = self
            .recall_remote_grants_single_pass_locked(
                qroot,
                exclude_shard,
                extra_shard,
                flush_all_peer_outboxes,
                keep_max_bytes,
                keep_max_inodes,
            )
            .await?;
        // If a peer shard (`Shard 2`) flushed outbox credits (`DecrementNlink`) to another remote
        // grant-holding shard (`Shard 1`) AFTER `Shard 1` was already visited in Pass 1, run one
        // quick follow-up recall pass across grant-holding shards so newly credited `avail_*` on
        // `Shard 1` is immediately reclaimed by `qroot.home_shard()` without spurious `EDQUOT`!
        if flush_all_peer_outboxes && peer_outboxes_flushed > 0 {
            let (b2, i2, _) = self
                .recall_remote_grants_single_pass_locked(
                    qroot,
                    exclude_shard,
                    extra_shard,
                    false,
                    keep_max_bytes,
                    keep_max_inodes,
                )
                .await?;
            total_b = total_b.saturating_add(b2);
            total_i = total_i.saturating_add(i2);
        }
        Ok((total_b, total_i))
    }

    /// Strictly recalls and syncs all remote shards participating in `qroot` whose
    /// `synced_epoch_by_shard < ledger.quota_epoch`, returning `Err` if any remote shard cannot
    /// be reconciled yet.
    async fn sync_quota_epoch_for_root_locked(&self, qroot: InodeId) -> zulufs_common::Result<()> {
        let ledger = m5_enterprise::load_quota_ledger(self.kv.as_ref(), self.cfs, qroot).await?;
        let self_shard = self.fsm.config().home_shard;
        let mut unsynced: Vec<zulufs_common::HomeShardId> = ledger
            .grants_by_shard
            .keys()
            .copied()
            .filter(|&sh| {
                sh != self_shard
                    && ledger.synced_epoch_by_shard.get(&sh).copied().unwrap_or(0)
                        < ledger.quota_epoch
            })
            .collect();
        if let Ok(Some(dm)) = self
            .fsm
            .load_dir_meta(self.kv.as_ref(), self.cfs, qroot)
            .await
        {
            for p in &dm.partitions {
                if p.owner_shard != self_shard
                    && ledger
                        .synced_epoch_by_shard
                        .get(&p.owner_shard)
                        .copied()
                        .unwrap_or(0)
                        < ledger.quota_epoch
                    && !unsynced.contains(&p.owner_shard)
                {
                    unsynced.push(p.owner_shard);
                }
            }
        }
        if unsynced.is_empty() {
            return Ok(());
        }
        self.recall_remote_grants_targets_locked(qroot, &unsynced, 0, 0, true)
            .await
            .map(|_| ())
    }

    /// Background leader compensatory sweep reconciling any `QuotaRootLedger` (`b"KL/"`) that still
    /// has remote shards at `< ledger.quota_epoch` after an interrupted `SetDirQuota` (`ADR-0016`).
    pub async fn run_quota_epoch_sync_pass(&self) -> zulufs_common::Result<usize> {
        if !self.is_leader() {
            return Ok(0);
        }
        let self_shard = self.fsm.config().home_shard;
        let rows = self
            .kv
            .scan_prefix(self.cfs.state_cf, PREFIX_QUOTA_LEDGER)
            .await?;
        let mut candidates: Vec<InodeId> = Vec::new();
        for (k, v) in rows {
            if k.len() == 11
                && let Ok(ledger) = zulufs_common::decode_compact::<QuotaRootLedger>(&v)
            {
                let qroot = InodeId::from_raw(u64::from_be_bytes(k[3..11].try_into().expect("8")));
                let needs_sync = ledger.grants_by_shard.keys().any(|&sh| {
                    sh != self_shard
                        && ledger.synced_epoch_by_shard.get(&sh).copied().unwrap_or(0)
                            < ledger.quota_epoch
                });
                if needs_sync {
                    candidates.push(qroot);
                }
            }
        }
        let mut synced_roots = 0usize;
        for qroot in candidates {
            let coord_lock = self.quota_coord_lock_for(qroot);
            let _coord_guard = coord_lock.lock().await;
            if self.ensure_linearizable_leader().await.is_err() {
                break;
            }
            if self.sync_quota_epoch_for_root_locked(qroot).await.is_ok() {
                synced_roots += 1;
            }
        }
        Ok(synced_roots)
    }

    async fn recall_remote_grants_single_pass_locked(
        &self,
        qroot: InodeId,
        exclude_shard: Option<zulufs_common::HomeShardId>,
        extra_shard: Option<zulufs_common::HomeShardId>,
        flush_all_peer_outboxes: bool,
        keep_max_bytes: u64,
        keep_max_inodes: u64,
    ) -> zulufs_common::Result<(u64, u64, u64)> {
        let ledger = m5_enterprise::load_quota_ledger(self.kv.as_ref(), self.cfs, qroot).await?;
        let self_shard = self.fsm.config().home_shard;
        let mut targets: Vec<zulufs_common::HomeShardId> = ledger
            .grants_by_shard
            .keys()
            .copied()
            .filter(|&sh| sh != self_shard && Some(sh) != exclude_shard)
            .collect();
        if let Some(ex) = extra_shard
            && ex != self_shard
            && Some(ex) != exclude_shard
            && !targets.contains(&ex)
        {
            targets.push(ex);
        }
        if flush_all_peer_outboxes {
            let routes = self.placement.resolve_shard_routes(None, false).await;
            for &sh in routes.keys() {
                if sh != self_shard && Some(sh) != exclude_shard && !targets.contains(&sh) {
                    targets.push(sh);
                }
            }
        }
        self.recall_remote_grants_targets_locked(
            qroot,
            &targets,
            keep_max_bytes,
            keep_max_inodes,
            false,
        )
        .await
    }

    async fn recall_remote_grants_targets_locked(
        &self,
        qroot: InodeId,
        targets: &[zulufs_common::HomeShardId],
        keep_max_bytes: u64,
        keep_max_inodes: u64,
        strict: bool,
    ) -> zulufs_common::Result<(u64, u64, u64)> {
        let start_term = self.raft.metrics().borrow().current_term;
        let cur_quota = m5_enterprise::load_dir_quota(self.kv.as_ref(), self.cfs, qroot).await?;
        let has_quota = cur_quota.is_some();
        let max_bytes_unlimited = cur_quota.is_none_or(|q| q.max_bytes == 0);
        let max_inodes_unlimited = cur_quota.is_none_or(|q| q.max_inodes == 0);
        let ledger = m5_enterprise::load_quota_ledger(self.kv.as_ref(), self.cfs, qroot).await?;
        let mut total_b = 0u64;
        let mut total_i = 0u64;
        let mut total_flushed_outbox = 0u64;
        let mut first_err: Option<ZulufsError> = None;
        for &sh in targets {
            if self.raft.metrics().borrow().current_term != start_term {
                return Err(self.not_leader_err());
            }
            let unconfirmed: Vec<zulufs_common::UnconfirmedGrantSpec> = ledger
                .unconfirmed_grants
                .iter()
                .filter_map(|(&gid, &(gsh, gb, gi))| {
                    (gsh == sh).then_some(zulufs_common::UnconfirmedGrantSpec {
                        grant_id: gid,
                        granted_bytes: gb,
                        granted_inodes: gi,
                    })
                })
                .collect();
            let uninstalled_ids: Vec<u64> = unconfirmed.iter().map(|u| u.grant_id).collect();
            let acked_recall_ids = ledger
                .acked_recalls_by_shard
                .get(&sh)
                .cloned()
                .unwrap_or_default();
            let applied_seq = ledger
                .applied_recall_seq_by_shard
                .get(&sh)
                .copied()
                .unwrap_or(0);
            let epoch_unsynced =
                ledger.synced_epoch_by_shard.get(&sh).copied().unwrap_or(0) < ledger.quota_epoch;
            let recall_id = self.alloc_saga_id().await?;
            let rreq = zulufs_common::RecallQuotaGrantReq {
                recall_id,
                quota_root_ino: qroot,
                expected_quota_epoch: ledger.quota_epoch,
                keep_max_bytes,
                keep_max_inodes,
                has_quota,
                max_bytes_unlimited,
                max_inodes_unlimited,
                unconfirmed_grants: unconfirmed,
                acked_recall_ids: acked_recall_ids.clone(),
            };
            match self
                .call_remote_shard::<_, zulufs_common::RecallQuotaGrantResp>(
                    sh,
                    RpcOpCode::NsRecallQuotaGrant,
                    true,
                    &rreq,
                )
                .await
            {
                Ok(rresp) => {
                    if self.raft.metrics().borrow().current_term != start_term {
                        return Err(self.not_leader_err());
                    }
                    total_flushed_outbox =
                        total_flushed_outbox.saturating_add(rresp.flushed_outbox_items);
                    let is_unapplied = |d: &zulufs_common::PendingRecalledDelta| {
                        !(d.recall_seq > 0 && d.recall_seq <= applied_seq)
                            && !acked_recall_ids.contains(&d.recall_id)
                    };
                    let has_unapplied_pending = rresp.pending_recalls.iter().any(is_unapplied);
                    if epoch_unsynced
                        || has_unapplied_pending
                        || rresp.recalled_bytes > 0
                        || rresp.recalled_inodes > 0
                        || rresp.net_unlimited_bytes != 0
                        || rresp.net_unlimited_inodes != 0
                        || !uninstalled_ids.is_empty()
                        || !acked_recall_ids.is_empty()
                        || (has_quota && !ledger.grants_by_shard.contains_key(&sh))
                    {
                        let newly_recalled_b: u64 = if !rresp.pending_recalls.is_empty() {
                            rresp
                                .pending_recalls
                                .iter()
                                .filter(|d| is_unapplied(d))
                                .fold(0u64, |acc, d| acc.saturating_add(d.recalled_bytes))
                        } else {
                            rresp.recalled_bytes
                        };
                        let newly_recalled_i: u64 = if !rresp.pending_recalls.is_empty() {
                            rresp
                                .pending_recalls
                                .iter()
                                .filter(|d| is_unapplied(d))
                                .fold(0u64, |acc, d| acc.saturating_add(d.recalled_inodes))
                        } else {
                            rresp.recalled_inodes
                        };
                        let _ = self
                            .propose_internal(NamespaceCmd::ReleaseRecalledQuota {
                                recall_id,
                                shard_id: sh,
                                quota_root_ino: qroot,
                                quota_epoch: ledger.quota_epoch,
                                recalled_bytes: rresp.recalled_bytes,
                                recalled_inodes: rresp.recalled_inodes,
                                flushed_unlimited_bytes: rresp.net_unlimited_bytes,
                                flushed_unlimited_inodes: rresp.net_unlimited_inodes,
                                uninstalled_grant_ids: uninstalled_ids,
                                pending_recalls: rresp.pending_recalls,
                                response_seq: rresp.response_seq,
                            })
                            .await?;
                        total_b = total_b.saturating_add(newly_recalled_b);
                        total_i = total_i.saturating_add(newly_recalled_i);
                    }
                }
                Err(e) if strict => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
                Err(_) => {}
            }
        }
        if let Some(err) = first_err {
            return Err(err);
        }
        Ok((total_b, total_i, total_flushed_outbox))
    }

    /// Internal `ClusterNode` RPC (`0x0342`) returning an inode's authoritative quota root,
    /// link count, committed size, and `b"KB/{ino}"` chunk reservation bytes (`ADR-0015`, `ADR-0016`).
    pub async fn get_inode_quota_usage(
        &self,
        req: zulufs_common::GetInodeQuotaUsageReq,
    ) -> zulufs_common::Result<zulufs_common::GetInodeQuotaUsageResp> {
        self.ensure_local_resource_shard("get_inode_quota_usage", req.inode_id.home_shard())?;
        let _ = self.ensure_linearizable_leader().await?;
        let attr = self
            .fsm
            .load_inode(self.kv.as_ref(), self.cfs, req.inode_id)
            .await?
            .ok_or_else(|| ZulufsError::EntryNotFound(format!("{:?}", req.inode_id)))?;
        let quota_reserved_bytes = if attr.file_type == FileType::Regular {
            m5_enterprise::load_inode_quota_reserved_bytes(self.kv.as_ref(), self.cfs, req.inode_id)
                .await?
        } else {
            0
        };
        Ok(zulufs_common::GetInodeQuotaUsageResp {
            file_type: attr.file_type,
            quota_root_ino: attr.quota_root_ino,
            nlink: attr.nlink,
            size: attr.size,
            quota_reserved_bytes,
        })
    }

    async fn fetch_remote_inode_quota_usage(
        &self,
        inode_id: InodeId,
    ) -> zulufs_common::Result<zulufs_common::GetInodeQuotaUsageResp> {
        match self
            .call_remote_shard::<_, zulufs_common::GetInodeQuotaUsageResp>(
                inode_id.home_shard(),
                RpcOpCode::NsGetInodeQuotaUsage,
                false,
                &zulufs_common::GetInodeQuotaUsageReq { inode_id },
            )
            .await
        {
            Ok(resp) => Ok(resp),
            Err(ZulufsError::UnsupportedOperation(_)) => {
                let ga: GetattrResp = self
                    .call_remote_shard(
                        inode_id.home_shard(),
                        RpcOpCode::NsGetattr,
                        false,
                        &GetattrReq { inode_id },
                    )
                    .await?;
                Ok(zulufs_common::GetInodeQuotaUsageResp {
                    file_type: ga.attr.file_type,
                    quota_root_ino: ga.attr.quota_root_ino,
                    nlink: ga.attr.nlink,
                    size: ga.attr.size,
                    quota_reserved_bytes: 0,
                })
            }
            Err(ZulufsError::InvalidArgument(ref msg))
                if msg.contains("unknown op_code")
                    || msg.contains("unsupported MetaServer RPC op_code") =>
            {
                let ga: GetattrResp = self
                    .call_remote_shard(
                        inode_id.home_shard(),
                        RpcOpCode::NsGetattr,
                        false,
                        &GetattrReq { inode_id },
                    )
                    .await?;
                Ok(zulufs_common::GetInodeQuotaUsageResp {
                    file_type: ga.attr.file_type,
                    quota_root_ino: ga.attr.quota_root_ino,
                    nlink: ga.attr.nlink,
                    size: ga.attr.size,
                    quota_reserved_bytes: 0,
                })
            }
            Err(e) => Err(e),
        }
    }

    async fn reconcile_unresolved_trash_quota_roots(&self, max_items: usize) {
        if !self.is_leader() || max_items == 0 {
            return;
        }
        if self.fsm.unresolved_trash_entries_after(None, 1).is_empty() {
            if let Ok(mut guard) = self.unresolved_trash_reconcile_cursor.try_lock() {
                *guard = (0, None);
            }
            return;
        }
        let deadline = Instant::now() + UNRESOLVED_TRASH_RECONCILE_DEADLINE;
        let Ok(mut cursor_guard) = tokio::time::timeout(
            UNRESOLVED_TRASH_RECONCILE_DEADLINE,
            self.unresolved_trash_reconcile_cursor.lock(),
        )
        .await
        else {
            return;
        };
        if !self.is_leader() {
            *cursor_guard = (0, None);
            return;
        }
        let self_shard = self.fsm.config().home_shard;
        let cur_term = self.raft.metrics().borrow().current_term;
        let start_cursor = if cursor_guard.0 == cur_term {
            cursor_guard.1
        } else {
            None
        };
        let max_inspect = self
            .unresolved_trash_inspect_budget
            .load(Ordering::Relaxed)
            .max(1);
        let mut unreachable_shards = HashSet::new();
        let mut cursor = start_cursor;
        let mut wrapped = false;
        let mut reconciled = 0usize;
        let mut inspected = 0usize;
        let mut lost_leadership = false;
        let mut stopped_early = false;
        let mut done_ring = false;
        while reconciled < max_items
            && inspected < max_inspect
            && !lost_leadership
            && !stopped_early
            && !done_ring
        {
            if deadline.checked_duration_since(Instant::now()).is_none() {
                break;
            }
            let page = self.fsm.unresolved_trash_entries_after(cursor, 128);
            if page.is_empty() {
                if !wrapped && start_cursor.is_some() {
                    wrapped = true;
                    cursor = None;
                    *cursor_guard = (cur_term, None);
                    continue;
                }
                *cursor_guard = (cur_term, None);
                break;
            }
            let fetched_len = page.len();
            for (exp_ms, op_id) in page {
                // Check wraparound, budget, and deadline strictly before advancing `cursor`
                // so uninspected entries are never skipped across passes.
                if wrapped && start_cursor.is_some_and(|sc| (exp_ms, op_id) > sc) {
                    done_ring = true;
                    *cursor_guard = (cur_term, None);
                    break;
                }
                if reconciled >= max_items || inspected >= max_inspect {
                    stopped_early = true;
                    break;
                }
                let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                    stopped_early = true;
                    break;
                };
                let resolved = match self
                    .kv
                    .get(self.cfs.state_cf, &encode_u64_key(b"H/", op_id))
                    .await
                {
                    Ok(None) => {
                        // Record was already purged or restored; clear the stale unresolved marker.
                        Some((None, 0))
                    }
                    Ok(Some(raw)) => match schema::decode_persisted_trash_record(&raw) {
                        Ok(rec) => {
                            let home_shard = rec.inode_id.home_shard();
                            if home_shard == self_shard {
                                match self
                                    .fsm
                                    .load_inode(self.kv.as_ref(), self.cfs, rec.inode_id)
                                    .await
                                {
                                    Ok(Some(attr)) => {
                                        match m5_enterprise::effective_inode_quota_bytes(
                                            self.kv.as_ref(),
                                            self.cfs,
                                            &attr,
                                        )
                                        .await
                                        {
                                            Ok(qbytes) => Some((attr.quota_root_ino, qbytes)),
                                            Err(_) => None,
                                        }
                                    }
                                    Ok(None) => Some((None, 0)),
                                    Err(_) => None,
                                }
                            } else if unreachable_shards.contains(&home_shard) {
                                None
                            } else {
                                let rpc_budget = remaining.min(UNRESOLVED_TRASH_RPC_TIMEOUT);
                                match tokio::time::timeout(
                                    rpc_budget,
                                    self.fetch_remote_inode_quota_usage(rec.inode_id),
                                )
                                .await
                                {
                                    Ok(Ok(usage)) => Some((
                                        usage.quota_root_ino,
                                        usage
                                            .total_quota_bytes()
                                            .min(m5_enterprise::MAX_QUOTA_FILE_SIZE_BYTES),
                                    )),
                                    Ok(Err(ZulufsError::EntryNotFound(ref msg)))
                                        if !Self::is_shard_routing_not_found(msg) =>
                                    {
                                        Some((None, 0))
                                    }
                                    Ok(Err(_)) => {
                                        unreachable_shards.insert(home_shard);
                                        None
                                    }
                                    Err(_) => {
                                        // Do not mark shard unreachable or advance cursor when the
                                        // pass deadline truncated this RPC below the full timeout.
                                        if rpc_budget < UNRESOLVED_TRASH_RPC_TIMEOUT {
                                            stopped_early = true;
                                            break;
                                        }
                                        unreachable_shards.insert(home_shard);
                                        None
                                    }
                                }
                            }
                        }
                        Err(_) => None,
                    },
                    Err(_) => None,
                };
                if let Some((quota_root_ino, quota_bytes)) = resolved {
                    match self
                        .propose_internal(NamespaceCmd::ReconcileTrashQuotaRoot {
                            op_id,
                            quota_root_ino,
                            quota_bytes,
                        })
                        .await
                    {
                        Ok(_) => reconciled += 1,
                        Err(e) if self.is_local_not_leader(&e) => {
                            lost_leadership = true;
                            break;
                        }
                        Err(_) => {}
                    }
                }
                inspected += 1;
                cursor = Some((exp_ms, op_id));
                *cursor_guard = (cur_term, cursor);
            }
            if lost_leadership || stopped_early || done_ring {
                break;
            }
            if fetched_len < 128 {
                if !wrapped && start_cursor.is_some() {
                    wrapped = true;
                    cursor = None;
                    *cursor_guard = (cur_term, None);
                    continue;
                }
                *cursor_guard = (cur_term, None);
                break;
            }
        }
        if lost_leadership {
            *cursor_guard = (0, None);
        }
    }

    /// Lists `Trash Entry` summaries belonging to `req.quota_root_ino` in FIFO expiration order (`0x033C`),
    /// bounded to `<= MAX_QUOTA_TRASH_PAGE_LIMIT` (`2,048`) items per page with `(expires_at_ms, op_id)` cursor.
    pub async fn list_quota_trash(
        &self,
        req: zulufs_common::ListQuotaTrashReq,
    ) -> zulufs_common::Result<zulufs_common::ListQuotaTrashResp> {
        let _ = self.ensure_linearizable_leader().await?;
        self.reconcile_unresolved_trash_quota_roots(128).await;
        let self_shard = self.fsm.config().home_shard;
        let cap = req
            .limit
            .clamp(1, zulufs_common::MAX_QUOTA_TRASH_PAGE_LIMIT);
        let mut items = Vec::with_capacity(cap.min(256));
        let mut scan_cursor = req.after;
        while items.len() < cap {
            let batch_scan =
                (cap - items.len()).clamp(64, zulufs_common::MAX_QUOTA_TRASH_PAGE_LIMIT * 2);
            let indexed = self.fsm.trash_entries_for_quota_root_page(
                req.quota_root_ino,
                scan_cursor,
                batch_scan,
            );
            if indexed.is_empty() {
                break;
            }
            let fetched_len = indexed.len();
            for (exp_ms, op_id) in indexed {
                scan_cursor = Some((exp_ms, op_id));
                if self
                    .kv
                    .get(self.cfs.state_cf, &encode_u64_key3(b"HI/", op_id))
                    .await?
                    .is_some()
                {
                    continue;
                }
                if let Some(raw) = self
                    .kv
                    .get(self.cfs.state_cf, &encode_u64_key(b"H/", op_id))
                    .await?
                    && let Ok(rec) = schema::decode_persisted_trash_record(&raw)
                {
                    let mut qbytes = rec.quota_bytes;
                    let mut verified_nlink = None;
                    if rec.inode_id.home_shard() == self_shard {
                        let Some(attr) = self
                            .fsm
                            .load_inode(self.kv.as_ref(), self.cfs, rec.inode_id)
                            .await?
                        else {
                            continue;
                        };
                        if attr.quota_root_ino != Some(req.quota_root_ino) {
                            continue;
                        }
                        qbytes = m5_enterprise::effective_inode_quota_bytes(
                            self.kv.as_ref(),
                            self.cfs,
                            &attr,
                        )
                        .await?;
                        verified_nlink = Some(attr.nlink.max(1));
                    }
                    items.push(zulufs_common::QuotaTrashSummary {
                        trash_shard: self_shard,
                        op_id: rec.op_id,
                        inode_id: rec.inode_id,
                        file_type: rec.file_type,
                        expires_at_ms: exp_ms,
                        quota_bytes: qbytes,
                        verified_nlink,
                    });
                    if items.len() >= cap {
                        break;
                    }
                }
            }
            if items.len() >= cap || fetched_len < batch_scan {
                break;
            }
        }
        Ok(zulufs_common::ListQuotaTrashResp { items })
    }

    /// Recalls newly-credited remote `Quota Grant`s (either on specific `targets_only` shards or
    /// cluster-wide with peer outbox flushing) while preserving `preserve_requester`'s pre-existing
    /// grant floor, then refreshes `(def_bytes, def_inodes)` from committed `DirQuota`.
    #[allow(clippy::too_many_arguments)]
    async fn recall_and_refresh_quota_deficit_locked(
        &self,
        qroot: InodeId,
        targets_only: Option<&[zulufs_common::HomeShardId]>,
        track_b: bool,
        track_i: bool,
        need_headroom_b: u64,
        need_headroom_i: u64,
        preserve_requester: Option<(zulufs_common::HomeShardId, u64, u64)>,
        def_bytes: &mut u64,
        def_inodes: &mut u64,
    ) -> bool {
        let prev_def_b = *def_bytes;
        let prev_def_i = *def_inodes;
        let self_shard = self.fsm.config().home_shard;
        let mut rec_b = 0u64;
        let mut rec_i = 0u64;
        match targets_only {
            Some(targets) => {
                for &sh in targets {
                    if sh != self_shard {
                        let (keep_b, keep_i) = match preserve_requester {
                            Some((req_sh, kb, ki)) if req_sh == sh => (kb, ki),
                            _ => (0, 0),
                        };
                        let (rb, ri, _) = self
                            .recall_remote_grants_targets_locked(
                                qroot,
                                &[sh],
                                keep_b,
                                keep_i,
                                false,
                            )
                            .await
                            .unwrap_or((0, 0, 0));
                        rec_b = rec_b.saturating_add(rb);
                        rec_i = rec_i.saturating_add(ri);
                    }
                }
            }
            None => match preserve_requester {
                Some((req_sh, kb, ki)) if req_sh != self_shard => {
                    let (rb1, ri1, _) = self
                        .recall_remote_grants_targets_locked(qroot, &[req_sh], kb, ki, false)
                        .await
                        .unwrap_or((0, 0, 0));
                    let (rb2, ri2) = self
                        .recall_remote_grants_with_extra_locked(
                            qroot,
                            Some(req_sh),
                            None,
                            true,
                            0,
                            0,
                        )
                        .await
                        .unwrap_or((0, 0));
                    let (rb3, ri3) = if (kb, ki) != (u64::MAX, u64::MAX) {
                        let (b, i, _) = self
                            .recall_remote_grants_targets_locked(qroot, &[req_sh], kb, ki, false)
                            .await
                            .unwrap_or((0, 0, 0));
                        (b, i)
                    } else {
                        (0, 0)
                    };
                    rec_b = rb1.saturating_add(rb2).saturating_add(rb3);
                    rec_i = ri1.saturating_add(ri2).saturating_add(ri3);
                }
                _ => {
                    let (rb, ri) = self
                        .recall_remote_grants_with_extra_locked(qroot, None, None, true, 0, 0)
                        .await
                        .unwrap_or((0, 0));
                    rec_b = rb;
                    rec_i = ri;
                }
            },
        }
        *def_bytes = def_bytes.saturating_sub(rec_b);
        *def_inodes = def_inodes.saturating_sub(rec_i);

        if let Ok(q_opt) = m5_enterprise::load_dir_quota(self.kv.as_ref(), self.cfs, qroot).await {
            match q_opt {
                Some(cur_q) => {
                    *def_bytes = if track_b && cur_q.max_bytes > 0 {
                        cur_q
                            .used_bytes
                            .saturating_add(need_headroom_b)
                            .saturating_sub(cur_q.max_bytes)
                    } else {
                        0
                    };
                    *def_inodes = if track_i && cur_q.max_inodes > 0 {
                        cur_q
                            .used_inodes
                            .saturating_add(need_headroom_i)
                            .saturating_sub(cur_q.max_inodes)
                    } else {
                        0
                    };
                }
                None => {
                    *def_bytes = 0;
                    *def_inodes = 0;
                }
            }
        }
        rec_b > 0 || rec_i > 0 || *def_bytes < prev_def_b || *def_inodes < prev_def_i
    }

    pub(crate) fn quota_trash_scan_page_budget(
        num_shards: usize,
        max_scan_items: usize,
    ) -> (usize, usize) {
        let shards = num_shards.max(1);
        let items = max_scan_items.max(1);
        let per_shard_page_limit =
            (items / shards).clamp(16, zulufs_common::MAX_QUOTA_TRASH_PAGE_LIMIT);
        let max_scan_pages = shards
            .saturating_add(16)
            .max(shards.saturating_mul(4).min(128));
        (per_shard_page_limit, max_scan_pages)
    }

    const MAX_QUOTA_TRASH_SCAN_DURATION: Duration = Duration::from_secs(2);
    const INITIAL_QUOTA_TRASH_FANOUT_BUDGET: Duration = Duration::from_millis(1_250);
    const REMOTE_QUOTA_TRASH_RPC_TIMEOUT: Duration = Duration::from_millis(750);
    const MAX_CONCURRENT_QUOTA_TRASH_FETCHES: usize = 32;

    async fn list_remote_quota_trash_bounded(
        &self,
        shard: zulufs_common::HomeShardId,
        lreq: &zulufs_common::ListQuotaTrashReq,
        timeout: Duration,
    ) -> zulufs_common::Result<zulufs_common::ListQuotaTrashResp> {
        match tokio::time::timeout(
            timeout,
            self.call_remote_shard(shard, RpcOpCode::NsListQuotaTrash, false, lreq),
        )
        .await
        {
            Ok(res) => res,
            Err(_) => Err(ZulufsError::TransportClosed(format!(
                "NsListQuotaTrash to shard {shard:?} timed out after {} ms",
                timeout.as_millis()
            ))),
        }
    }

    fn is_shard_unreachable_err(err: &ZulufsError) -> bool {
        matches!(
            err,
            ZulufsError::TransportClosed(_) | ZulufsError::NotLeader { .. } | ZulufsError::Io(_)
        ) || matches!(
            err,
            ZulufsError::EntryNotFound(msg) if Self::is_shard_routing_not_found(msg)
        )
    }

    async fn fetch_quota_inode_meta(
        &self,
        qroot: InodeId,
        ino: InodeId,
        unreachable_shards: &mut HashSet<zulufs_common::HomeShardId>,
    ) -> InodeQuotaMeta {
        let self_shard = self.fsm.config().home_shard;
        if ino.home_shard() == self_shard {
            match self.fsm.load_inode(self.kv.as_ref(), self.cfs, ino).await {
                Ok(Some(attr)) if attr.quota_root_ino == Some(qroot) => {
                    match m5_enterprise::effective_inode_quota_bytes(
                        self.kv.as_ref(),
                        self.cfs,
                        &attr,
                    )
                    .await
                    {
                        Ok(size) => InodeQuotaMeta::Active {
                            size,
                            nlink: attr.nlink.max(1),
                        },
                        Err(_) => InodeQuotaMeta::TransientErr,
                    }
                }
                Ok(Some(_)) | Ok(None) => InodeQuotaMeta::GoneOrOtherQuota,
                Err(_) => InodeQuotaMeta::TransientErr,
            }
        } else {
            let remote_shard = ino.home_shard();
            if unreachable_shards.contains(&remote_shard) {
                return InodeQuotaMeta::TransientErr;
            }
            match tokio::time::timeout(
                Self::REMOTE_QUOTA_TRASH_RPC_TIMEOUT,
                self.fetch_remote_inode_quota_usage(ino),
            )
            .await
            {
                Ok(Ok(usage)) => {
                    if usage.quota_root_ino != Some(qroot) {
                        InodeQuotaMeta::GoneOrOtherQuota
                    } else {
                        InodeQuotaMeta::Active {
                            size: usage
                                .total_quota_bytes()
                                .min(m5_enterprise::MAX_QUOTA_FILE_SIZE_BYTES),
                            nlink: usage.nlink.max(1),
                        }
                    }
                }
                Ok(Err(ZulufsError::EntryNotFound(ref msg)))
                    if !Self::is_shard_routing_not_found(msg) =>
                {
                    InodeQuotaMeta::GoneOrOtherQuota
                }
                Ok(Err(err)) => {
                    if Self::is_shard_unreachable_err(&err) {
                        unreachable_shards.insert(remote_shard);
                    }
                    InodeQuotaMeta::TransientErr
                }
                Err(_) => {
                    unreachable_shards.insert(remote_shard);
                    InodeQuotaMeta::TransientErr
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn resolve_and_verify_hardlink_group(
        &self,
        qroot: InodeId,
        ino: InodeId,
        group: &PendingHardlinkGroup,
        purged_op_ids: &HashSet<u64>,
        unreachable_shards: &mut HashSet<zulufs_common::HomeShardId>,
        inline_budget: usize,
        scan_start: Instant,
        max_verify_duration: Duration,
        force_fresh_meta: bool,
    ) -> VerifiedHardlinkGroup {
        let self_shard = self.fsm.config().home_shard;
        let mut live_by_op: HashMap<u64, zulufs_common::QuotaTrashSummary> = HashMap::new();
        let mut saved_progress: Option<HardlinkVerifyProgress> = None;
        let mut made_progress = false;

        let verify_local_item = |op_id: u64| async move {
            match self
                .kv
                .get(self.cfs.state_cf, &encode_u64_key(b"H/", op_id))
                .await
            {
                Ok(Some(_)) => {}
                Ok(None) => return Ok(false),
                Err(e) => return Err(e),
            }
            match self
                .kv
                .get(self.cfs.state_cf, &encode_u64_key3(b"HI/", op_id))
                .await
            {
                Ok(None) => Ok(true),
                Ok(Some(_)) => Ok(false),
                Err(e) => Err(e),
            }
        };

        if let Some(ref cached) = group.inline_links
            && !group.loaded_from_checkpoint
            && group.verify_progress.is_none()
        {
            for item in cached {
                if purged_op_ids.contains(&item.op_id) {
                    continue;
                }
                if item.trash_shard == self_shard {
                    match verify_local_item(item.op_id).await {
                        Ok(true) => {
                            live_by_op.insert(item.op_id, item.clone());
                        }
                        Ok(false) => {}
                        Err(_) => {
                            return VerifiedHardlinkGroup::Defer {
                                progress: group.verify_progress.clone(),
                                made_progress: false,
                                blocked_by_err: true,
                            };
                        }
                    }
                } else {
                    live_by_op.insert(item.op_id, item.clone());
                }
            }
        } else {
            let verify_link_cap = self.hardlink_verify_link_cap.load(Ordering::Relaxed).max(1);
            let mut progress = group.verify_progress.clone().unwrap_or_default();
            progress
                .accumulated_links
                .retain(|op_id, _| !purged_op_ids.contains(op_id));
            progress
                .completed_shards
                .retain(|sh| group.shard_ranges.contains_key(sh));
            progress
                .shard_cursors
                .retain(|sh, _| group.shard_ranges.contains_key(sh));
            progress
                .shard_verified_counts
                .retain(|sh, _| group.shard_ranges.contains_key(sh));
            for (&shard, &(cur_min, cur_max)) in &group.shard_ranges {
                if let Some(&(prev_min, prev_max)) = progress.verified_ranges.get(&shard) {
                    if cur_min < prev_min {
                        progress.completed_shards.remove(&shard);
                        progress.shard_cursors.remove(&shard);
                        progress.shard_verified_counts.remove(&shard);
                        progress
                            .accumulated_links
                            .retain(|_, it| it.trash_shard != shard);
                    } else if cur_max > prev_max && progress.completed_shards.remove(&shard) {
                        progress.shard_cursors.insert(shard, prev_max);
                    }
                }
            }
            progress.verified_ranges = group.shard_ranges.clone();

            let max_pages = self
                .hardlink_verify_max_pages
                .load(Ordering::Relaxed)
                .max(1);
            let page_limit = self
                .hardlink_verify_page_limit
                .load(Ordering::Relaxed)
                .clamp(1, zulufs_common::MAX_QUOTA_TRASH_PAGE_LIMIT);
            let mut pages_used = 0usize;

            let mut shards: Vec<(zulufs_common::HomeShardId, (TrashCursorKey, TrashCursorKey))> =
                group.shard_ranges.iter().map(|(&s, &r)| (s, r)).collect();
            shards.sort_by_key(|(s, _)| s.0);
            for (shard, (min_key, max_key)) in shards {
                if progress.completed_shards.contains(&shard) {
                    continue;
                }
                if scan_start.elapsed() >= max_verify_duration || pages_used >= max_pages {
                    if made_progress {
                        progress.updated_at = Instant::now();
                    }
                    return VerifiedHardlinkGroup::Defer {
                        progress: (group.verify_progress.is_some() || made_progress)
                            .then_some(progress),
                        made_progress,
                        blocked_by_err: false,
                    };
                }
                if shard == self_shard
                    && let Some(ref cached) = group.inline_links
                    && !progress.shard_cursors.contains_key(&self_shard)
                {
                    let mut verified_indices = Vec::with_capacity(cached.len());
                    for (idx, item) in cached.iter().enumerate() {
                        if item.trash_shard != self_shard || purged_op_ids.contains(&item.op_id) {
                            continue;
                        }
                        match verify_local_item(item.op_id).await {
                            Ok(true) => {
                                verified_indices.push(idx);
                            }
                            Ok(false) => {}
                            Err(_) => {
                                if made_progress {
                                    progress.updated_at = Instant::now();
                                }
                                return VerifiedHardlinkGroup::Defer {
                                    progress: (group.verify_progress.is_some() || made_progress)
                                        .then_some(progress),
                                    made_progress,
                                    blocked_by_err: true,
                                };
                            }
                        }
                    }
                    for idx in verified_indices {
                        progress.record_verified_link(cached[idx].clone(), verify_link_cap);
                    }
                    progress.completed_shards.insert(shard);
                    progress.shard_cursors.remove(&shard);
                    made_progress = true;
                    continue;
                }
                let mut after = progress
                    .shard_cursors
                    .get(&shard)
                    .copied()
                    .or_else(|| Self::prev_trash_cursor_key(min_key));
                while pages_used < max_pages {
                    let page_start_after = after;
                    if scan_start.elapsed() >= max_verify_duration {
                        if made_progress {
                            progress.updated_at = Instant::now();
                        }
                        return VerifiedHardlinkGroup::Defer {
                            progress: (group.verify_progress.is_some() || made_progress)
                                .then_some(progress),
                            made_progress,
                            blocked_by_err: false,
                        };
                    }
                    if shard != self_shard && unreachable_shards.contains(&shard) {
                        if made_progress {
                            progress.updated_at = Instant::now();
                        }
                        return VerifiedHardlinkGroup::Defer {
                            progress: (group.verify_progress.is_some() || made_progress)
                                .then_some(progress),
                            made_progress,
                            blocked_by_err: true,
                        };
                    }
                    let lreq = zulufs_common::ListQuotaTrashReq {
                        quota_root_ino: qroot,
                        limit: page_limit,
                        after,
                    };
                    let res = if shard == self_shard {
                        self.list_quota_trash(lreq).await
                    } else {
                        let timeout = max_verify_duration
                            .saturating_sub(scan_start.elapsed())
                            .max(Duration::from_millis(1))
                            .min(Self::REMOTE_QUOTA_TRASH_RPC_TIMEOUT);
                        self.list_remote_quota_trash_bounded(shard, &lreq, timeout)
                            .await
                    };
                    let resp = match res {
                        Ok(resp) => resp,
                        Err(ref err) => {
                            if shard != self_shard && Self::is_shard_unreachable_err(err) {
                                unreachable_shards.insert(shard);
                            }
                            if made_progress {
                                progress.updated_at = Instant::now();
                            }
                            return VerifiedHardlinkGroup::Defer {
                                progress: (group.verify_progress.is_some() || made_progress)
                                    .then_some(progress),
                                made_progress,
                                blocked_by_err: true,
                            };
                        }
                    };
                    pages_used += 1;
                    let items = resp.items;
                    if items.is_empty() {
                        progress.completed_shards.insert(shard);
                        progress.shard_cursors.remove(&shard);
                        made_progress = true;
                        break;
                    }
                    let fetched = items.len();
                    let mut last_ok_key = after;
                    let mut exceeded = false;
                    for item in items {
                        let k = (item.expires_at_ms, item.op_id);
                        if k > max_key {
                            exceeded = true;
                            break;
                        }
                        if item.inode_id == ino && !purged_op_ids.contains(&item.op_id) {
                            if progress.links_spilled && shard == self_shard {
                                match verify_local_item(item.op_id).await {
                                    Ok(true) => {
                                        progress.record_verified_link(item, verify_link_cap);
                                    }
                                    Ok(false) => {}
                                    Err(_) => {
                                        if last_ok_key != page_start_after {
                                            if let Some(ok_k) = last_ok_key {
                                                progress.shard_cursors.insert(shard, ok_k);
                                            }
                                            made_progress = true;
                                        }
                                        if made_progress {
                                            progress.updated_at = Instant::now();
                                        }
                                        return VerifiedHardlinkGroup::Defer {
                                            progress: (group.verify_progress.is_some()
                                                || made_progress)
                                                .then_some(progress),
                                            made_progress,
                                            blocked_by_err: true,
                                        };
                                    }
                                }
                            } else {
                                progress.record_verified_link(item, verify_link_cap);
                            }
                        }
                        last_ok_key = Some(k);
                    }
                    if exceeded || fetched < page_limit || last_ok_key.is_some_and(|k| k >= max_key)
                    {
                        progress.completed_shards.insert(shard);
                        progress.shard_cursors.remove(&shard);
                        made_progress = true;
                        break;
                    }
                    if last_ok_key != page_start_after {
                        made_progress = true;
                    }
                    after = last_ok_key;
                    if let Some(ok_k) = last_ok_key {
                        progress.shard_cursors.insert(shard, ok_k);
                    }
                }
                if !progress.completed_shards.contains(&shard) {
                    if made_progress {
                        progress.updated_at = Instant::now();
                    }
                    return VerifiedHardlinkGroup::Defer {
                        progress: (group.verify_progress.is_some() || made_progress)
                            .then_some(progress),
                        made_progress,
                        blocked_by_err: false,
                    };
                }
            }
            if progress.links_spilled {
                let verified_count = progress.verified_count();
                return match self
                    .fetch_quota_inode_meta(qroot, ino, unreachable_shards)
                    .await
                {
                    InodeQuotaMeta::GoneOrOtherQuota => VerifiedHardlinkGroup::DropInode,
                    InodeQuotaMeta::TransientErr => {
                        if made_progress {
                            progress.updated_at = Instant::now();
                        }
                        VerifiedHardlinkGroup::Defer {
                            progress: (group.verify_progress.is_some() || made_progress)
                                .then_some(progress),
                            made_progress,
                            blocked_by_err: true,
                        }
                    }
                    InodeQuotaMeta::Active { nlink, .. } => {
                        let mut active_ranges: TrashShardRangeMap = group
                            .shard_ranges
                            .iter()
                            .filter(|(sh, _)| {
                                progress.shard_verified_counts.get(sh).copied().unwrap_or(0) > 0
                            })
                            .map(|(&sh, &r)| (sh, r))
                            .collect();
                        if active_ranges.is_empty() && verified_count > 0 {
                            active_ranges = group.shard_ranges.clone();
                        }
                        if verified_count > 0 && verified_count as u32 >= nlink {
                            VerifiedHardlinkGroup::ReadyRange {
                                shard_ranges: active_ranges,
                            }
                        } else if verified_count == 0 {
                            VerifiedHardlinkGroup::NotReady(None)
                        } else {
                            VerifiedHardlinkGroup::NotReady(Some(PendingHardlinkGroup {
                                oldest_key: progress
                                    .oldest_verified_key
                                    .unwrap_or(group.oldest_key),
                                count: verified_count,
                                shard_ranges: active_ranges,
                                inline_links: None,
                                loaded_from_checkpoint: false,
                                verify_progress: None,
                                purge_progress: None,
                            }))
                        }
                    }
                };
            }
            let local_ops: Vec<u64> = progress
                .accumulated_links
                .iter()
                .filter_map(|(&op_id, item)| (item.trash_shard == self_shard).then_some(op_id))
                .collect();
            for op_id in local_ops {
                match verify_local_item(op_id).await {
                    Ok(true) => {}
                    Ok(false) => {
                        progress.accumulated_links.remove(&op_id);
                    }
                    Err(_) => {
                        if made_progress {
                            progress.updated_at = Instant::now();
                        }
                        return VerifiedHardlinkGroup::Defer {
                            progress: (group.verify_progress.is_some() || made_progress)
                                .then_some(progress),
                            made_progress,
                            blocked_by_err: true,
                        };
                    }
                }
            }
            if made_progress {
                progress.updated_at = Instant::now();
            }
            saved_progress = Some(progress.clone());
            live_by_op = progress.accumulated_links;
        }

        let mut live_links: Vec<zulufs_common::QuotaTrashSummary> =
            live_by_op.into_values().collect();
        live_links.sort_by_key(|x| (x.expires_at_ms, x.trash_shard.0, x.op_id));

        // Reuse pre-verified `verified_nlink` on in-pass inline groups (`0` extra `NsGetattr` RPCs).
        // Always fetch authoritative inode metadata when `force_fresh_meta`, loaded from checkpoint,
        // spilled, or if any link lacks `verified_nlink`.
        let inode_meta = if !force_fresh_meta
            && !group.loaded_from_checkpoint
            && group.inline_links.is_some()
            && !live_links.is_empty()
            && live_links.iter().all(|x| x.verified_nlink.is_some())
        {
            let last = live_links.last().expect("non-empty");
            let size = if last.file_type == FileType::Regular {
                last.quota_bytes
            } else {
                0
            };
            InodeQuotaMeta::Active {
                size,
                nlink: last.verified_nlink.expect("all verified").max(1),
            }
        } else {
            self.fetch_quota_inode_meta(qroot, ino, unreachable_shards)
                .await
        };
        match inode_meta {
            InodeQuotaMeta::GoneOrOtherQuota => VerifiedHardlinkGroup::DropInode,
            InodeQuotaMeta::TransientErr => VerifiedHardlinkGroup::Defer {
                progress: if group.verify_progress.is_some() || made_progress {
                    saved_progress
                } else {
                    None
                },
                made_progress,
                blocked_by_err: true,
            },
            InodeQuotaMeta::Active { size, nlink } => {
                if !live_links.is_empty() && live_links.len() as u32 >= nlink {
                    VerifiedHardlinkGroup::Ready {
                        links: live_links,
                        size,
                    }
                } else if live_links.is_empty() {
                    VerifiedHardlinkGroup::NotReady(None)
                } else {
                    let first = &live_links[0];
                    let oldest_key = (first.expires_at_ms, first.trash_shard.0, first.op_id);
                    let mut shard_ranges: TrashShardRangeMap = HashMap::new();
                    for item in &live_links {
                        let k = (item.expires_at_ms, item.op_id);
                        shard_ranges
                            .entry(item.trash_shard)
                            .and_modify(|(mn, mx)| {
                                if k < *mn {
                                    *mn = k;
                                }
                                if k > *mx {
                                    *mx = k;
                                }
                            })
                            .or_insert((k, k));
                    }
                    let count = live_links.len();
                    let inline_links = if count <= inline_budget {
                        Some(live_links)
                    } else {
                        None
                    };
                    VerifiedHardlinkGroup::NotReady(Some(PendingHardlinkGroup {
                        oldest_key,
                        count,
                        shard_ranges,
                        inline_links,
                        loaded_from_checkpoint: false,
                        verify_progress: None,
                        purge_progress: None,
                    }))
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn purge_spilled_hardlink_group_step(
        &self,
        qroot: InodeId,
        ino: InodeId,
        purge_prog: &mut HardlinkPurgeProgress,
        purged_op_ids: &mut HashSet<u64>,
        unreachable_shards: &mut HashSet<zulufs_common::HomeShardId>,
        scan_start: Instant,
        max_verify_duration: Duration,
    ) -> SpilledPurgeStep {
        let self_shard = self.fsm.config().home_shard;
        let max_pages = self
            .hardlink_verify_max_pages
            .load(Ordering::Relaxed)
            .max(1);
        let page_limit = self
            .hardlink_verify_page_limit
            .load(Ordering::Relaxed)
            .clamp(1, zulufs_common::MAX_QUOTA_TRASH_PAGE_LIMIT);
        let mut pages_used = 0usize;
        let mut purged_any = false;
        let mut made_progress = false;

        let mut shards: Vec<(zulufs_common::HomeShardId, (TrashCursorKey, TrashCursorKey))> =
            purge_prog
                .shard_ranges
                .iter()
                .map(|(&s, &r)| (s, r))
                .collect();
        shards.sort_by_key(|(s, _)| s.0);
        for (shard, (min_key, max_key)) in shards {
            if purge_prog.completed_shards.contains(&shard) {
                continue;
            }
            if scan_start.elapsed() >= max_verify_duration || pages_used >= max_pages {
                if made_progress || purged_any {
                    purge_prog.updated_at = Instant::now();
                }
                return SpilledPurgeStep::Partial {
                    purged_any,
                    made_progress,
                    blocked_by_err: false,
                };
            }
            let mut after = purge_prog
                .shard_cursors
                .get(&shard)
                .copied()
                .or_else(|| Self::prev_trash_cursor_key(min_key));
            while pages_used < max_pages {
                let page_start_after = after;
                if scan_start.elapsed() >= max_verify_duration {
                    if made_progress || purged_any {
                        purge_prog.updated_at = Instant::now();
                    }
                    return SpilledPurgeStep::Partial {
                        purged_any,
                        made_progress,
                        blocked_by_err: false,
                    };
                }
                if shard != self_shard && unreachable_shards.contains(&shard) {
                    if made_progress || purged_any {
                        purge_prog.updated_at = Instant::now();
                    }
                    return SpilledPurgeStep::Partial {
                        purged_any,
                        made_progress,
                        blocked_by_err: true,
                    };
                }
                let lreq = zulufs_common::ListQuotaTrashReq {
                    quota_root_ino: qroot,
                    limit: page_limit,
                    after,
                };
                let res = if shard == self_shard {
                    self.list_quota_trash(lreq).await
                } else {
                    let timeout = max_verify_duration
                        .saturating_sub(scan_start.elapsed())
                        .max(Duration::from_millis(1))
                        .min(Self::REMOTE_QUOTA_TRASH_RPC_TIMEOUT);
                    self.list_remote_quota_trash_bounded(shard, &lreq, timeout)
                        .await
                };
                let resp = match res {
                    Ok(resp) => resp,
                    Err(ref err) => {
                        if shard != self_shard && Self::is_shard_unreachable_err(err) {
                            unreachable_shards.insert(shard);
                        }
                        if made_progress || purged_any {
                            purge_prog.updated_at = Instant::now();
                        }
                        return SpilledPurgeStep::Partial {
                            purged_any,
                            made_progress,
                            blocked_by_err: true,
                        };
                    }
                };
                pages_used += 1;
                let items = resp.items;
                if items.is_empty() {
                    purge_prog.completed_shards.insert(shard);
                    purge_prog.shard_cursors.remove(&shard);
                    made_progress = true;
                    break;
                }
                let fetched = items.len();
                let mut last_ok_key = after;
                let mut exceeded = false;
                for item in items {
                    let k = (item.expires_at_ms, item.op_id);
                    if k > max_key {
                        exceeded = true;
                        break;
                    }
                    if item.inode_id == ino && !purged_op_ids.contains(&item.op_id) {
                        if shard != self_shard && unreachable_shards.contains(&shard) {
                            if last_ok_key != page_start_after {
                                if let Some(ok_k) = last_ok_key {
                                    purge_prog.shard_cursors.insert(shard, ok_k);
                                }
                                made_progress = true;
                            }
                            if made_progress || purged_any {
                                purge_prog.updated_at = Instant::now();
                            }
                            return SpilledPurgeStep::Partial {
                                purged_any,
                                made_progress,
                                blocked_by_err: true,
                            };
                        }
                        let preq = zulufs_common::PurgeTrashReq {
                            op_id: Some(item.op_id),
                        };
                        let pres = if shard == self_shard {
                            self.purge_trash(preq).await
                        } else {
                            self.call_remote_shard::<_, zulufs_common::PurgeTrashResp>(
                                shard,
                                RpcOpCode::NsPurgeTrash,
                                true,
                                &preq,
                            )
                            .await
                        };
                        match pres {
                            Ok(r) => {
                                if r.purged > 0 {
                                    purged_any = true;
                                }
                                purged_op_ids.insert(item.op_id);
                            }
                            Err(ref err) => {
                                if shard != self_shard && Self::is_shard_unreachable_err(err) {
                                    unreachable_shards.insert(shard);
                                }
                                if last_ok_key != page_start_after {
                                    if let Some(ok_k) = last_ok_key {
                                        purge_prog.shard_cursors.insert(shard, ok_k);
                                    }
                                    made_progress = true;
                                }
                                if made_progress || purged_any {
                                    purge_prog.updated_at = Instant::now();
                                }
                                return SpilledPurgeStep::Partial {
                                    purged_any,
                                    made_progress,
                                    blocked_by_err: true,
                                };
                            }
                        }
                    }
                    last_ok_key = Some(k);
                }
                if exceeded || fetched < page_limit || last_ok_key.is_some_and(|k| k >= max_key) {
                    purge_prog.completed_shards.insert(shard);
                    purge_prog.shard_cursors.remove(&shard);
                    made_progress = true;
                    break;
                }
                if last_ok_key != page_start_after {
                    made_progress = true;
                }
                after = last_ok_key;
                if let Some(ok_k) = last_ok_key {
                    purge_prog.shard_cursors.insert(shard, ok_k);
                }
            }
            if !purge_prog.completed_shards.contains(&shard) {
                if made_progress || purged_any {
                    purge_prog.updated_at = Instant::now();
                }
                return SpilledPurgeStep::Partial {
                    purged_any,
                    made_progress,
                    blocked_by_err: false,
                };
            }
        }

        if purge_prog
            .shard_ranges
            .keys()
            .all(|sh| purge_prog.completed_shards.contains(sh))
        {
            SpilledPurgeStep::Finished { purged_any }
        } else {
            if made_progress || purged_any {
                purge_prog.updated_at = Instant::now();
            }
            SpilledPurgeStep::Partial {
                purged_any,
                made_progress,
                blocked_by_err: false,
            }
        }
    }

    /// Global cluster-wide FIFO `Trash Entry` -> `Graveyard Inode` eviction for `qroot` (`ADR-0016`).
    async fn reclaim_quota_pressure_trash_locked(
        &self,
        qroot: InodeId,
        mut def_bytes: u64,
        mut def_inodes: u64,
        need_headroom_b: u64,
        need_headroom_i: u64,
        preserve_requester: Option<(zulufs_common::HomeShardId, u64, u64)>,
    ) -> zulufs_common::Result<TrashReclaimOutcome> {
        if def_bytes == 0 && def_inodes == 0 {
            return Ok(TrashReclaimOutcome::Satisfied);
        }
        let track_b = def_bytes > 0;
        let track_i = def_inodes > 0;
        if let Some(ref q) =
            m5_enterprise::load_dir_quota(self.kv.as_ref(), self.cfs, qroot).await?
            && (Self::is_quota_request_impossible(q, need_headroom_b, need_headroom_i)
                || (track_b && q.max_bytes > 0 && def_bytes > q.used_bytes)
                || (track_i && q.max_inodes > 0 && def_inodes > q.used_inodes))
        {
            return Ok(TrashReclaimOutcome::Exhausted);
        }
        let self_shard = self.fsm.config().home_shard;
        let routes = self.placement.resolve_shard_routes(None, false).await;
        let mut all_shards: Vec<zulufs_common::HomeShardId> = routes.keys().copied().collect();
        if !all_shards.contains(&self_shard) {
            all_shards.push(self_shard);
        }
        all_shards.sort_by_key(|s| s.0);
        all_shards.dedup();

        let max_verify_duration = Self::MAX_QUOTA_TRASH_SCAN_DURATION.saturating_mul(2);
        let max_scan_items = self
            .quota_trash_scan_item_budget
            .load(Ordering::Relaxed)
            .max(1);
        let checkpoint_hardlink_cap = self
            .quota_trash_checkpoint_hardlink_cap
            .load(Ordering::Relaxed)
            .max(1);
        let inline_budget = max_scan_items;
        let (per_shard_page_limit, max_scan_pages) =
            Self::quota_trash_scan_page_budget(all_shards.len(), max_scan_items);
        let checkpoint_ttl = self.quota_trash_checkpoint_ttl();
        let cur_term = self.raft.metrics().borrow().current_term;
        let checkpoint = {
            let mut guard = self.quota_trash_scan_checkpoints.lock();
            if guard.len() > 64 {
                guard.retain(|_, cp| cp.updated_at.elapsed() < checkpoint_ttl);
            }
            guard
                .remove(&qroot)
                .filter(|cp| cp.term == cur_term && cp.updated_at.elapsed() < checkpoint_ttl)
        };
        let prev_checkpoint_updated_at = checkpoint.as_ref().map(|cp| cp.updated_at);
        let initial_saved_cursors: HashMap<zulufs_common::HomeShardId, TrashCursorKey> = checkpoint
            .as_ref()
            .map(|cp| cp.cursors.clone())
            .unwrap_or_default();
        let wave_start_cursors: HashMap<zulufs_common::HomeShardId, TrashCursorKey> = checkpoint
            .as_ref()
            .map(|cp| cp.wave_start_cursors.clone())
            .unwrap_or_default();
        let overflow_oldest_key: Option<(u64, u16, u64)> =
            checkpoint.as_ref().and_then(|cp| cp.overflow_oldest_key);
        let mut scanned_items: usize = 0;
        let mut fetched_pages: usize = 0;

        struct ShardTrashStream {
            shard: zulufs_common::HomeShardId,
            buf: VecDeque<zulufs_common::QuotaTrashSummary>,
            cursor: Option<(u64, u64)>,
            consumed_cursor: Option<(u64, u64)>,
            exhausted: bool,
            failed: bool,
        }
        let mut streams: Vec<ShardTrashStream> = all_shards
            .into_iter()
            .map(|shard| {
                let saved_cursor = initial_saved_cursors.get(&shard).copied();
                ShardTrashStream {
                    shard,
                    buf: VecDeque::new(),
                    cursor: saved_cursor,
                    consumed_cursor: saved_cursor,
                    exhausted: false,
                    failed: false,
                }
            })
            .collect();

        let mut inode_meta: HashMap<InodeId, InodeQuotaMeta> = HashMap::new();
        let mut pending_hardlinks: HashMap<InodeId, PendingHardlinkGroup> = checkpoint
            .map(|cp| cp.pending_hardlinks)
            .unwrap_or_default();
        pending_hardlinks.retain(|_, g| {
            let verify_expired = g
                .verify_progress
                .as_ref()
                .is_some_and(|vp| vp.updated_at.elapsed() >= checkpoint_ttl);
            let purge_expired = g
                .purge_progress
                .as_ref()
                .is_some_and(|pp| pp.updated_at.elapsed() >= checkpoint_ttl);
            !verify_expired && !purge_expired
        });
        let mut total_inline_hardlinks: usize = pending_hardlinks
            .values()
            .filter_map(|g| g.inline_links.as_ref().map(Vec::len))
            .sum();
        let mut seen_op_ids: HashSet<u64> = pending_hardlinks
            .values()
            .filter_map(|g| g.inline_links.as_ref())
            .flat_map(|grp| grp.iter().map(|it| it.op_id))
            .collect();
        let save_checkpoint = |streams: &[ShardTrashStream],
                               pending: &HashMap<InodeId, PendingHardlinkGroup>,
                               refresh_timestamp: bool| {
            let updated_at = if refresh_timestamp {
                Instant::now()
            } else {
                prev_checkpoint_updated_at.unwrap_or_else(Instant::now)
            };
            if updated_at.elapsed() >= checkpoint_ttl {
                return;
            }
            let cursors: HashMap<zulufs_common::HomeShardId, TrashCursorKey> = streams
                .iter()
                .filter_map(|s| s.consumed_cursor.map(|c| (s.shard, c)))
                .collect();
            let mut sorted_groups: Vec<(InodeId, &PendingHardlinkGroup)> = pending
                .iter()
                .filter(|(_, g)| {
                    let verify_expired = g
                        .verify_progress
                        .as_ref()
                        .is_some_and(|vp| vp.updated_at.elapsed() >= checkpoint_ttl);
                    let purge_expired = g
                        .purge_progress
                        .as_ref()
                        .is_some_and(|pp| pp.updated_at.elapsed() >= checkpoint_ttl);
                    !verify_expired && !purge_expired
                })
                .map(|(&ino, g)| (ino, g))
                .collect();
            let has_active_in_flight = sorted_groups
                .iter()
                .any(|(_, g)| g.verify_progress.is_some() || g.purge_progress.is_some());
            if (!refresh_timestamp && !has_active_in_flight)
                || (cursors.is_empty() && !has_active_in_flight)
            {
                return;
            }
            sorted_groups.sort_by_key(|(ino, g)| {
                (
                    g.purge_progress.is_none(),
                    g.verify_progress.is_none(),
                    g.oldest_key,
                    ino.as_raw(),
                )
            });
            let mut capped_pending: HashMap<InodeId, PendingHardlinkGroup> = HashMap::new();
            let mut remaining_inline = inline_budget;
            let mut remaining_verify_links =
                self.hardlink_verify_link_cap.load(Ordering::Relaxed).max(1);
            let mut next_overflow_oldest = overflow_oldest_key;
            for (idx, (ino, grp)) in sorted_groups.into_iter().enumerate() {
                if idx >= checkpoint_hardlink_cap
                    && grp.purge_progress.is_none()
                    && grp.verify_progress.is_none()
                {
                    next_overflow_oldest = Some(
                        next_overflow_oldest.map_or(grp.oldest_key, |cur| cur.min(grp.oldest_key)),
                    );
                    continue;
                }
                let inline_links = match grp.inline_links {
                    Some(ref links) if links.len() <= remaining_inline => {
                        remaining_inline -= links.len();
                        Some(links.clone())
                    }
                    _ => None,
                };
                let verify_progress = grp.verify_progress.as_ref().map(|vp| {
                    if !vp.links_spilled && vp.accumulated_links.len() <= remaining_verify_links {
                        remaining_verify_links -= vp.accumulated_links.len();
                        vp.clone()
                    } else {
                        let mut spilled = vp.clone();
                        spilled.spill_accumulated_links();
                        spilled
                    }
                });
                let purge_progress = grp.purge_progress.clone();
                capped_pending.insert(
                    ino,
                    PendingHardlinkGroup {
                        oldest_key: grp.oldest_key,
                        count: grp.count,
                        shard_ranges: grp.shard_ranges.clone(),
                        inline_links,
                        loaded_from_checkpoint: true,
                        verify_progress,
                        purge_progress,
                    },
                );
            }
            let mut guard = self.quota_trash_scan_checkpoints.lock();
            if guard.len() >= 64 {
                guard.retain(|_, cp| cp.updated_at.elapsed() < checkpoint_ttl);
            }
            guard.insert(
                qroot,
                QuotaTrashScanCheckpoint {
                    term: cur_term,
                    cursors,
                    wave_start_cursors: wave_start_cursors.clone(),
                    overflow_oldest_key: next_overflow_oldest,
                    pending_hardlinks: capped_pending,
                    updated_at,
                },
            );
        };
        let mut purged_op_ids: HashSet<u64> = HashSet::new();
        let mut freed_any = false;
        let mut any_unblocked_verify_progress = false;
        let mut stalled_in_pass: HashSet<InodeId> = HashSet::new();
        let mut unreachable_shards: HashSet<zulufs_common::HomeShardId> = HashSet::new();
        let mut did_fallback_recall = false;
        let mut initial_fill_done = false;

        let mut in_flight: Vec<(bool, (u64, u16, u64), InodeId)> = pending_hardlinks
            .iter()
            .filter(|(_, g)| g.purge_progress.is_some() || g.verify_progress.is_some())
            .map(|(&ino, g)| (g.purge_progress.is_none(), g.oldest_key, ino))
            .collect();
        if !in_flight.is_empty() {
            let pre_scan_start = Instant::now();
            let pre_scan_deadline = Self::MAX_QUOTA_TRASH_SCAN_DURATION;
            in_flight.sort_unstable();
            let mut budget_deferred_in_flight = false;
            for (_, _, ino) in in_flight {
                if pre_scan_start.elapsed() >= pre_scan_deadline || budget_deferred_in_flight {
                    break;
                }
                let Some(grp) = pending_hardlinks.get(&ino).cloned() else {
                    continue;
                };
                if let Some(mut pp) = grp.purge_progress {
                    match Box::pin(self.purge_spilled_hardlink_group_step(
                        qroot,
                        ino,
                        &mut pp,
                        &mut purged_op_ids,
                        &mut unreachable_shards,
                        pre_scan_start,
                        pre_scan_deadline,
                    ))
                    .await
                    {
                        SpilledPurgeStep::Finished { purged_any } => {
                            if let Some(old) = pending_hardlinks.remove(&ino)
                                && let Some(ref old_links) = old.inline_links
                            {
                                total_inline_hardlinks =
                                    total_inline_hardlinks.saturating_sub(old_links.len());
                            }
                            inode_meta.remove(&ino);
                            if purged_any {
                                freed_any = true;
                            }
                            if Box::pin(self.recall_and_refresh_quota_deficit_locked(
                                qroot,
                                Some(&[ino.home_shard()]),
                                track_b,
                                track_i,
                                need_headroom_b,
                                need_headroom_i,
                                preserve_requester,
                                &mut def_bytes,
                                &mut def_inodes,
                            ))
                            .await
                            {
                                freed_any = true;
                            }
                            if def_bytes == 0 && def_inodes == 0 {
                                return Ok(TrashReclaimOutcome::Satisfied);
                            }
                        }
                        SpilledPurgeStep::Partial {
                            purged_any,
                            made_progress,
                            blocked_by_err,
                        } => {
                            if let Some(entry) = pending_hardlinks.get_mut(&ino) {
                                entry.purge_progress = Some(pp);
                            }
                            if purged_any {
                                freed_any = true;
                            }
                            if blocked_by_err || (!made_progress && !purged_any) {
                                stalled_in_pass.insert(ino);
                            } else {
                                any_unblocked_verify_progress = true;
                                budget_deferred_in_flight = true;
                            }
                        }
                    }
                    continue;
                }
                match Box::pin(self.resolve_and_verify_hardlink_group(
                    qroot,
                    ino,
                    &grp,
                    &purged_op_ids,
                    &mut unreachable_shards,
                    inline_budget,
                    pre_scan_start,
                    pre_scan_deadline,
                    true,
                ))
                .await
                {
                    VerifiedHardlinkGroup::Ready { links, .. } => {
                        if let Some(old) = pending_hardlinks.remove(&ino)
                            && let Some(ref old_links) = old.inline_links
                        {
                            total_inline_hardlinks =
                                total_inline_hardlinks.saturating_sub(old_links.len());
                        }
                        inode_meta.remove(&ino);
                        for link_it in links {
                            let preq = zulufs_common::PurgeTrashReq {
                                op_id: Some(link_it.op_id),
                            };
                            let purged_ok = if link_it.trash_shard == self_shard {
                                self.purge_trash(preq).await.is_ok_and(|r| r.purged > 0)
                            } else {
                                self.call_remote_shard::<_, zulufs_common::PurgeTrashResp>(
                                    link_it.trash_shard,
                                    RpcOpCode::NsPurgeTrash,
                                    true,
                                    &preq,
                                )
                                .await
                                .is_ok_and(|r| r.purged > 0)
                            };
                            purged_op_ids.insert(link_it.op_id);
                            if purged_ok {
                                freed_any = true;
                            }
                        }
                        if Box::pin(self.recall_and_refresh_quota_deficit_locked(
                            qroot,
                            Some(&[ino.home_shard()]),
                            track_b,
                            track_i,
                            need_headroom_b,
                            need_headroom_i,
                            preserve_requester,
                            &mut def_bytes,
                            &mut def_inodes,
                        ))
                        .await
                        {
                            freed_any = true;
                        }
                        if def_bytes == 0 && def_inodes == 0 {
                            return Ok(TrashReclaimOutcome::Satisfied);
                        }
                    }
                    VerifiedHardlinkGroup::ReadyRange { shard_ranges } => {
                        let mut pp = HardlinkPurgeProgress::new(shard_ranges);
                        if let Some(entry) = pending_hardlinks.get_mut(&ino) {
                            entry.verify_progress = None;
                            if let Some(old_links) = entry.inline_links.take() {
                                total_inline_hardlinks =
                                    total_inline_hardlinks.saturating_sub(old_links.len());
                            }
                        }
                        match Box::pin(self.purge_spilled_hardlink_group_step(
                            qroot,
                            ino,
                            &mut pp,
                            &mut purged_op_ids,
                            &mut unreachable_shards,
                            pre_scan_start,
                            pre_scan_deadline,
                        ))
                        .await
                        {
                            SpilledPurgeStep::Finished { purged_any } => {
                                pending_hardlinks.remove(&ino);
                                inode_meta.remove(&ino);
                                if purged_any {
                                    freed_any = true;
                                }
                                if Box::pin(self.recall_and_refresh_quota_deficit_locked(
                                    qroot,
                                    Some(&[ino.home_shard()]),
                                    track_b,
                                    track_i,
                                    need_headroom_b,
                                    need_headroom_i,
                                    preserve_requester,
                                    &mut def_bytes,
                                    &mut def_inodes,
                                ))
                                .await
                                {
                                    freed_any = true;
                                }
                                if def_bytes == 0 && def_inodes == 0 {
                                    return Ok(TrashReclaimOutcome::Satisfied);
                                }
                            }
                            SpilledPurgeStep::Partial {
                                purged_any,
                                made_progress: _,
                                blocked_by_err,
                            } => {
                                if let Some(entry) = pending_hardlinks.get_mut(&ino) {
                                    entry.purge_progress = Some(pp);
                                }
                                if purged_any {
                                    freed_any = true;
                                }
                                if blocked_by_err {
                                    stalled_in_pass.insert(ino);
                                } else {
                                    any_unblocked_verify_progress = true;
                                    budget_deferred_in_flight = true;
                                }
                            }
                        }
                    }
                    VerifiedHardlinkGroup::DropInode | VerifiedHardlinkGroup::NotReady(None) => {
                        if let Some(old) = pending_hardlinks.remove(&ino)
                            && let Some(ref old_links) = old.inline_links
                        {
                            total_inline_hardlinks =
                                total_inline_hardlinks.saturating_sub(old_links.len());
                        }
                    }
                    VerifiedHardlinkGroup::NotReady(Some(updated)) => {
                        let new_len = updated.inline_links.as_ref().map_or(0, Vec::len);
                        if let Some(old) = pending_hardlinks.insert(ino, updated)
                            && let Some(ref old_links) = old.inline_links
                        {
                            total_inline_hardlinks =
                                total_inline_hardlinks.saturating_sub(old_links.len());
                        }
                        total_inline_hardlinks = total_inline_hardlinks.saturating_add(new_len);
                    }
                    VerifiedHardlinkGroup::Defer {
                        progress,
                        made_progress,
                        blocked_by_err,
                    } => {
                        if let Some(vp) = progress
                            && let Some(entry) = pending_hardlinks.get_mut(&ino)
                            && (entry.verify_progress.is_some() || made_progress)
                        {
                            entry.verify_progress = Some(vp);
                        }
                        if blocked_by_err || !made_progress {
                            stalled_in_pass.insert(ino);
                        } else {
                            any_unblocked_verify_progress = true;
                            budget_deferred_in_flight = true;
                        }
                    }
                }
            }
            if def_bytes == 0 && def_inodes == 0 {
                return Ok(TrashReclaimOutcome::Satisfied);
            }
            if budget_deferred_in_flight {
                save_checkpoint(&streams, &pending_hardlinks, true);
                return Ok(if freed_any {
                    TrashReclaimOutcome::MadePartialProgress
                } else {
                    TrashReclaimOutcome::ScannedPrefix
                });
            }
        }
        let scan_start = Instant::now();
        loop {
            if def_bytes == 0 && def_inodes == 0 {
                break;
            }
            if scanned_items >= max_scan_items
                || scan_start.elapsed() >= Self::MAX_QUOTA_TRASH_SCAN_DURATION
            {
                if scanned_items > 0 || any_unblocked_verify_progress {
                    save_checkpoint(&streams, &pending_hardlinks, true);
                    return Ok(if freed_any {
                        TrashReclaimOutcome::MadePartialProgress
                    } else {
                        TrashReclaimOutcome::ScannedPrefix
                    });
                }
                if pending_hardlinks
                    .values()
                    .any(|g| g.verify_progress.is_some() || g.purge_progress.is_some())
                {
                    save_checkpoint(&streams, &pending_hardlinks, false);
                }
                return Ok(if freed_any {
                    TrashReclaimOutcome::MadePartialProgress
                } else {
                    TrashReclaimOutcome::Exhausted
                });
            }
            let mut plan: Vec<(zulufs_common::QuotaTrashSummary, u64, u64)> = Vec::new();
            let mut plan_free_b = 0u64;
            let mut plan_free_i = 0u64;
            let mut budget_hit = false;

            let evict_plan = loop {
                if plan_free_b >= def_bytes && plan_free_i >= def_inodes {
                    break plan;
                }
                if scanned_items >= max_scan_items
                    || scan_start.elapsed() >= Self::MAX_QUOTA_TRASH_SCAN_DURATION
                {
                    budget_hit = true;
                    break plan;
                }
                // Refill any non-exhausted shard stream whose local page buffer is empty,
                // scaling page limits with shard count so >128-shard clusters never starve and
                // total prefetched RAM stays bounded. Fetch local KV first and fan out remote
                // shards concurrently with per-call timeouts so one slow group never stalls the
                // entire initial scan past the 2s budget (`PRRT_kwDOWc4Yj87KoOWC`).
                let mut local_refill_idx: Option<usize> = None;
                let mut remote_refill_indices: Vec<usize> = Vec::new();
                for (idx, st) in streams.iter_mut().enumerate() {
                    if st.buf.is_empty() && !st.exhausted {
                        if st.shard != self_shard && unreachable_shards.contains(&st.shard) {
                            st.exhausted = true;
                            st.failed = true;
                            continue;
                        }
                        if st.shard == self_shard {
                            local_refill_idx = Some(idx);
                        } else {
                            remote_refill_indices.push(idx);
                        }
                    }
                }
                let req_limit = if initial_fill_done {
                    per_shard_page_limit.min(max_scan_items.saturating_sub(scanned_items).max(1))
                } else {
                    per_shard_page_limit
                };
                if let Some(idx) = local_refill_idx {
                    let st = &mut streams[idx];
                    if fetched_pages >= max_scan_pages
                        || scan_start.elapsed() >= Self::MAX_QUOTA_TRASH_SCAN_DURATION
                    {
                        budget_hit = true;
                    } else {
                        let lreq = zulufs_common::ListQuotaTrashReq {
                            quota_root_ino: qroot,
                            limit: req_limit,
                            after: st.cursor,
                        };
                        let mut page_opt = None;
                        for try_idx in 0..2u8 {
                            if try_idx > 0 {
                                if fetched_pages >= max_scan_pages
                                    || scan_start.elapsed() >= Self::MAX_QUOTA_TRASH_SCAN_DURATION
                                {
                                    break;
                                }
                                tokio::time::sleep(Duration::from_millis(5)).await;
                            }
                            fetched_pages += 1;
                            if let Ok(resp) = self.list_quota_trash(lreq).await {
                                page_opt = Some(resp.items);
                                break;
                            }
                        }
                        match page_opt {
                            Some(items) => {
                                if let Some(last) = items.last() {
                                    st.cursor = Some((last.expires_at_ms, last.op_id));
                                }
                                if items.len() < req_limit {
                                    st.exhausted = true;
                                }
                                st.buf.extend(items);
                                if st.buf.is_empty() {
                                    st.exhausted = true;
                                }
                            }
                            None => {
                                st.exhausted = true;
                                st.failed = true;
                            }
                        }
                    }
                }
                let mut initial_fanout_offset = 0usize;
                if !initial_fill_done && !remote_refill_indices.is_empty() {
                    initial_fanout_offset = self
                        .quota_trash_fanout_cursors
                        .lock()
                        .get(&qroot)
                        .copied()
                        .unwrap_or(0)
                        % remote_refill_indices.len();
                    if initial_fanout_offset > 0 {
                        remote_refill_indices.rotate_left(initial_fanout_offset);
                    }
                }
                if !budget_hit && !remote_refill_indices.is_empty() {
                    let refill_deadline = scan_start
                        + if initial_fill_done {
                            Self::MAX_QUOTA_TRASH_SCAN_DURATION
                        } else {
                            Self::INITIAL_QUOTA_TRASH_FANOUT_BUDGET
                        };
                    let mut join_set: tokio::task::JoinSet<(
                        usize,
                        bool,
                        Option<Vec<zulufs_common::QuotaTrashSummary>>,
                        bool,
                    )> = tokio::task::JoinSet::new();
                    let mut spawned_indices: HashSet<usize> = HashSet::new();
                    let mut next_remote = 0usize;
                    let mut stopped_by_deadline = false;
                    let mut stopped_by_pages = false;

                    loop {
                        while join_set.len() < Self::MAX_CONCURRENT_QUOTA_TRASH_FETCHES
                            && next_remote < remote_refill_indices.len()
                        {
                            if Instant::now() >= refill_deadline {
                                stopped_by_deadline = true;
                                break;
                            }
                            if fetched_pages >= max_scan_pages {
                                stopped_by_pages = true;
                                break;
                            }
                            let idx = remote_refill_indices[next_remote];
                            next_remote += 1;
                            let remaining_unstarted =
                                remote_refill_indices.len().saturating_sub(next_remote);
                            fetched_pages += 1;
                            let allow_retry = fetched_pages + remaining_unstarted < max_scan_pages;
                            if allow_retry {
                                fetched_pages += 1;
                            }
                            let shard = streams[idx].shard;
                            let lreq = zulufs_common::ListQuotaTrashReq {
                                quota_root_ino: qroot,
                                limit: req_limit,
                                after: streams[idx].cursor,
                            };
                            let placement = Arc::clone(&self.placement);
                            let transport = Arc::clone(&self.transport);
                            let node_secret = self.node_secret;
                            spawned_indices.insert(idx);
                            join_set.spawn(async move {
                                let max_tries = if allow_retry { 2u8 } else { 1u8 };
                                let mut used_retry = false;
                                let mut page_opt = None;
                                let mut last_unreachable = false;
                                for try_idx in 0..max_tries {
                                    let rem =
                                        refill_deadline.saturating_duration_since(Instant::now());
                                    if rem.is_zero() {
                                        if try_idx == 0 {
                                            last_unreachable = true;
                                        }
                                        break;
                                    }
                                    if try_idx > 0 {
                                        if rem <= Duration::from_millis(5) {
                                            break;
                                        }
                                        tokio::time::sleep(Duration::from_millis(5)).await;
                                        used_retry = true;
                                    }
                                    let attempt_timeout = refill_deadline
                                        .saturating_duration_since(Instant::now())
                                        .min(Self::REMOTE_QUOTA_TRASH_RPC_TIMEOUT);
                                    if attempt_timeout.is_zero() {
                                        if try_idx == 0 {
                                            last_unreachable = true;
                                        }
                                        break;
                                    }
                                    match tokio::time::timeout(
                                        attempt_timeout,
                                        Self::call_remote_shard_with::<
                                            _,
                                            zulufs_common::ListQuotaTrashResp,
                                        >(
                                            &placement,
                                            &transport,
                                            &node_secret,
                                            shard,
                                            RpcOpCode::NsListQuotaTrash,
                                            false,
                                            &lreq,
                                        ),
                                    )
                                    .await
                                    {
                                        Ok(Ok(resp)) => {
                                            page_opt = Some(resp.items);
                                            break;
                                        }
                                        Ok(Err(ref err)) => {
                                            last_unreachable = Self::is_shard_unreachable_err(err);
                                        }
                                        Err(_) => {
                                            last_unreachable = true;
                                            break;
                                        }
                                    }
                                }
                                (idx, allow_retry && !used_retry, page_opt, last_unreachable)
                            });
                        }

                        if join_set.is_empty() {
                            break;
                        }
                        if let Some(joined) = join_set.join_next().await
                            && let Ok((idx, refund_retry, page_opt, last_unreachable)) = joined
                        {
                            spawned_indices.remove(&idx);
                            if refund_retry {
                                fetched_pages = fetched_pages.saturating_sub(1);
                            }
                            let st = &mut streams[idx];
                            match page_opt {
                                Some(items) => {
                                    if let Some(last) = items.last() {
                                        st.cursor = Some((last.expires_at_ms, last.op_id));
                                    }
                                    if items.len() < req_limit {
                                        st.exhausted = true;
                                    }
                                    st.buf.extend(items);
                                    if st.buf.is_empty() {
                                        st.exhausted = true;
                                    }
                                }
                                None => {
                                    if last_unreachable {
                                        unreachable_shards.insert(st.shard);
                                    }
                                    st.exhausted = true;
                                    st.failed = true;
                                }
                            }
                        }
                        if stopped_by_deadline || stopped_by_pages {
                            while let Some(joined) = join_set.join_next().await {
                                if let Ok((idx, refund_retry, page_opt, last_unreachable)) = joined
                                {
                                    spawned_indices.remove(&idx);
                                    if refund_retry {
                                        fetched_pages = fetched_pages.saturating_sub(1);
                                    }
                                    let st = &mut streams[idx];
                                    match page_opt {
                                        Some(items) => {
                                            if let Some(last) = items.last() {
                                                st.cursor = Some((last.expires_at_ms, last.op_id));
                                            }
                                            if items.len() < req_limit {
                                                st.exhausted = true;
                                            }
                                            st.buf.extend(items);
                                            if st.buf.is_empty() {
                                                st.exhausted = true;
                                            }
                                        }
                                        None => {
                                            if last_unreachable {
                                                unreachable_shards.insert(st.shard);
                                            }
                                            st.exhausted = true;
                                            st.failed = true;
                                        }
                                    }
                                }
                            }
                            break;
                        }
                    }
                    for idx in spawned_indices {
                        streams[idx].exhausted = true;
                        streams[idx].failed = true;
                    }
                    if next_remote < remote_refill_indices.len() {
                        if !initial_fill_done && stopped_by_deadline && !stopped_by_pages {
                            let next_cursor = (initial_fanout_offset + next_remote.max(1))
                                % remote_refill_indices.len();
                            {
                                let mut cursors = self.quota_trash_fanout_cursors.lock();
                                if cursors.len() >= 4096 {
                                    cursors.clear();
                                }
                                cursors.insert(qroot, next_cursor);
                            }
                            for &idx in &remote_refill_indices[next_remote..] {
                                streams[idx].exhausted = true;
                                streams[idx].failed = true;
                            }
                        } else {
                            budget_hit = true;
                        }
                    } else if !initial_fill_done && initial_fanout_offset > 0 {
                        self.quota_trash_fanout_cursors.lock().remove(&qroot);
                    }
                }
                if budget_hit {
                    // Only break with a non-empty `plan` if every shard already completed its
                    // initial fill, preserving strict global FIFO eviction order.
                    if !initial_fill_done {
                        plan.clear();
                    }
                    break plan;
                }
                initial_fill_done = true;

                // Pop the globally oldest FIFO item across all active shard streams.
                let mut best_idx: Option<usize> = None;
                for (idx, st) in streams.iter().enumerate() {
                    if let Some(front) = st.buf.front() {
                        let key = (front.expires_at_ms, front.trash_shard.0, front.op_id);
                        let better = match best_idx {
                            None => true,
                            Some(bi) => {
                                let bf = streams[bi].buf.front().expect("non-empty");
                                key < (bf.expires_at_ms, bf.trash_shard.0, bf.op_id)
                            }
                        };
                        if better {
                            best_idx = Some(idx);
                        }
                    }
                }

                let Some(win_idx) = best_idx else {
                    if !did_fallback_recall {
                        did_fallback_recall = true;
                        if self
                            .recall_and_refresh_quota_deficit_locked(
                                qroot,
                                None,
                                track_b,
                                track_i,
                                need_headroom_b,
                                need_headroom_i,
                                preserve_requester,
                                &mut def_bytes,
                                &mut def_inodes,
                            )
                            .await
                        {
                            freed_any = true;
                        }
                        if def_bytes == 0 && def_inodes == 0 {
                            return Ok(TrashReclaimOutcome::Satisfied);
                        }
                        if plan_free_b >= def_bytes && plan_free_i >= def_inodes {
                            break plan;
                        }
                    }
                    // If concurrent TTL/manual `purge_trash` purged a sibling hardlink mid-scan,
                    // or a group spilled/came from checkpoint, re-verify buffered `pending_hardlinks`
                    // against live trash state and fresh `attr.nlink` before giving up.
                    if !pending_hardlinks.is_empty() {
                        let mut cand_inos: Vec<(bool, (u64, u16, u64), InodeId)> =
                            pending_hardlinks
                                .iter()
                                .map(|(&ino, grp)| {
                                    (grp.purge_progress.is_none(), grp.oldest_key, ino)
                                })
                                .collect();
                        cand_inos.sort_unstable();
                        for (_, _, ino) in cand_inos {
                            if scan_start.elapsed() >= max_verify_duration {
                                break;
                            }
                            if stalled_in_pass.contains(&ino) {
                                continue;
                            }
                            let Some(grp) = pending_hardlinks.get(&ino).cloned() else {
                                continue;
                            };
                            if let Some(mut pp) = grp.purge_progress {
                                match Box::pin(self.purge_spilled_hardlink_group_step(
                                    qroot,
                                    ino,
                                    &mut pp,
                                    &mut purged_op_ids,
                                    &mut unreachable_shards,
                                    scan_start,
                                    max_verify_duration,
                                ))
                                .await
                                {
                                    SpilledPurgeStep::Finished { purged_any } => {
                                        if let Some(old) = pending_hardlinks.remove(&ino)
                                            && let Some(ref old_links) = old.inline_links
                                        {
                                            total_inline_hardlinks = total_inline_hardlinks
                                                .saturating_sub(old_links.len());
                                        }
                                        inode_meta.remove(&ino);
                                        if purged_any {
                                            freed_any = true;
                                        }
                                        if Box::pin(self.recall_and_refresh_quota_deficit_locked(
                                            qroot,
                                            Some(&[ino.home_shard()]),
                                            track_b,
                                            track_i,
                                            need_headroom_b,
                                            need_headroom_i,
                                            preserve_requester,
                                            &mut def_bytes,
                                            &mut def_inodes,
                                        ))
                                        .await
                                        {
                                            freed_any = true;
                                        }
                                        if def_bytes == 0 && def_inodes == 0 {
                                            return Ok(TrashReclaimOutcome::Satisfied);
                                        }
                                    }
                                    SpilledPurgeStep::Partial {
                                        purged_any,
                                        made_progress,
                                        blocked_by_err,
                                    } => {
                                        if let Some(entry) = pending_hardlinks.get_mut(&ino) {
                                            entry.purge_progress = Some(pp);
                                        }
                                        if purged_any {
                                            freed_any = true;
                                        }
                                        if blocked_by_err || (!made_progress && !purged_any) {
                                            stalled_in_pass.insert(ino);
                                        } else {
                                            any_unblocked_verify_progress = true;
                                        }
                                    }
                                }
                                continue;
                            }
                            match Box::pin(self.resolve_and_verify_hardlink_group(
                                qroot,
                                ino,
                                &grp,
                                &purged_op_ids,
                                &mut unreachable_shards,
                                inline_budget,
                                scan_start,
                                max_verify_duration,
                                true,
                            ))
                            .await
                            {
                                VerifiedHardlinkGroup::Ready { links, size } => {
                                    if let Some(old) = pending_hardlinks.remove(&ino)
                                        && let Some(ref old_links) = old.inline_links
                                    {
                                        total_inline_hardlinks =
                                            total_inline_hardlinks.saturating_sub(old_links.len());
                                    }
                                    inode_meta.remove(&ino);
                                    let last_pos = links.len().saturating_sub(1);
                                    for (pos, link_it) in links.into_iter().enumerate() {
                                        let (fb, fi) = if pos == last_pos {
                                            (size, 1u64)
                                        } else {
                                            (0, 0)
                                        };
                                        plan.push((link_it, fb, fi));
                                    }
                                    plan_free_b = plan_free_b.saturating_add(size);
                                    plan_free_i = plan_free_i.saturating_add(1);
                                    if plan_free_b >= def_bytes && plan_free_i >= def_inodes {
                                        break;
                                    }
                                }
                                VerifiedHardlinkGroup::ReadyRange { shard_ranges } => {
                                    let mut pp = HardlinkPurgeProgress::new(shard_ranges);
                                    if let Some(entry) = pending_hardlinks.get_mut(&ino) {
                                        entry.verify_progress = None;
                                        if let Some(old_links) = entry.inline_links.take() {
                                            total_inline_hardlinks = total_inline_hardlinks
                                                .saturating_sub(old_links.len());
                                        }
                                    }
                                    match Box::pin(self.purge_spilled_hardlink_group_step(
                                        qroot,
                                        ino,
                                        &mut pp,
                                        &mut purged_op_ids,
                                        &mut unreachable_shards,
                                        scan_start,
                                        max_verify_duration,
                                    ))
                                    .await
                                    {
                                        SpilledPurgeStep::Finished { purged_any } => {
                                            pending_hardlinks.remove(&ino);
                                            inode_meta.remove(&ino);
                                            if purged_any {
                                                freed_any = true;
                                            }
                                            if Box::pin(
                                                self.recall_and_refresh_quota_deficit_locked(
                                                    qroot,
                                                    Some(&[ino.home_shard()]),
                                                    track_b,
                                                    track_i,
                                                    need_headroom_b,
                                                    need_headroom_i,
                                                    preserve_requester,
                                                    &mut def_bytes,
                                                    &mut def_inodes,
                                                ),
                                            )
                                            .await
                                            {
                                                freed_any = true;
                                            }
                                            if def_bytes == 0 && def_inodes == 0 {
                                                return Ok(TrashReclaimOutcome::Satisfied);
                                            }
                                        }
                                        SpilledPurgeStep::Partial {
                                            purged_any,
                                            made_progress: _,
                                            blocked_by_err,
                                        } => {
                                            if let Some(entry) = pending_hardlinks.get_mut(&ino) {
                                                entry.purge_progress = Some(pp);
                                            }
                                            if purged_any {
                                                freed_any = true;
                                            }
                                            if blocked_by_err {
                                                stalled_in_pass.insert(ino);
                                            } else {
                                                any_unblocked_verify_progress = true;
                                            }
                                        }
                                    }
                                }
                                VerifiedHardlinkGroup::DropInode
                                | VerifiedHardlinkGroup::NotReady(None) => {
                                    if let Some(old) = pending_hardlinks.remove(&ino)
                                        && let Some(ref old_links) = old.inline_links
                                    {
                                        total_inline_hardlinks =
                                            total_inline_hardlinks.saturating_sub(old_links.len());
                                    }
                                }
                                VerifiedHardlinkGroup::NotReady(Some(updated)) => {
                                    let new_len = updated.inline_links.as_ref().map_or(0, Vec::len);
                                    if let Some(old) = pending_hardlinks.insert(ino, updated)
                                        && let Some(ref old_links) = old.inline_links
                                    {
                                        total_inline_hardlinks =
                                            total_inline_hardlinks.saturating_sub(old_links.len());
                                    }
                                    total_inline_hardlinks =
                                        total_inline_hardlinks.saturating_add(new_len);
                                }
                                VerifiedHardlinkGroup::Defer {
                                    progress,
                                    made_progress,
                                    blocked_by_err,
                                } => {
                                    if let Some(vp) = progress
                                        && let Some(entry) = pending_hardlinks.get_mut(&ino)
                                        && (entry.verify_progress.is_some() || made_progress)
                                    {
                                        entry.verify_progress = Some(vp);
                                    }
                                    if blocked_by_err || !made_progress {
                                        stalled_in_pass.insert(ino);
                                    } else {
                                        any_unblocked_verify_progress = true;
                                    }
                                }
                            }
                        }
                        if !plan.is_empty() {
                            break plan;
                        }
                        if def_bytes == 0 && def_inodes == 0 {
                            return Ok(TrashReclaimOutcome::Satisfied);
                        }
                        if any_unblocked_verify_progress {
                            save_checkpoint(&streams, &pending_hardlinks, true);
                            return Ok(if freed_any {
                                TrashReclaimOutcome::MadePartialProgress
                            } else {
                                TrashReclaimOutcome::ScannedPrefix
                            });
                        }
                    }
                    if let Some(ov_key) = overflow_oldest_key {
                        let mut next_cursors: HashMap<zulufs_common::HomeShardId, TrashCursorKey> =
                            HashMap::new();
                        for st in &streams {
                            let rewound = Self::wave_cursor_before_global_key(st.shard, ov_key);
                            let bound = if st.failed {
                                // Transient RPC failure before true EOF: never advance past `consumed_cursor`
                                // (so unscanned entries `< ov_key` are not skipped) and still cap at `rewound`
                                // (so overflow hardlinks `>= ov_key` remain covered if this shard scanned past `ov_key`).
                                match (rewound, st.consumed_cursor) {
                                    (Some(r), Some(c)) => Some(r.min(c)),
                                    _ => None,
                                }
                            } else {
                                rewound
                            };
                            let eff = match (bound, wave_start_cursors.get(&st.shard).copied()) {
                                (Some(b), Some(w)) => Some(b.max(w)),
                                (Some(b), None) => Some(b),
                                (None, w) => w,
                            };
                            if let Some(c) = eff {
                                next_cursors.insert(st.shard, c);
                            }
                        }
                        if next_cursors != wave_start_cursors {
                            let mut guard = self.quota_trash_scan_checkpoints.lock();
                            if guard.len() >= 64 {
                                guard.retain(|_, cp| cp.updated_at.elapsed() < checkpoint_ttl);
                            }
                            guard.insert(
                                qroot,
                                QuotaTrashScanCheckpoint {
                                    term: cur_term,
                                    cursors: next_cursors.clone(),
                                    wave_start_cursors: next_cursors,
                                    overflow_oldest_key: None,
                                    pending_hardlinks: HashMap::new(),
                                    updated_at: Instant::now(),
                                },
                            );
                            return Ok(if freed_any {
                                TrashReclaimOutcome::MadePartialProgress
                            } else {
                                TrashReclaimOutcome::ScannedPrefix
                            });
                        }
                    }
                    if pending_hardlinks
                        .values()
                        .any(|g| g.verify_progress.is_some() || g.purge_progress.is_some())
                    {
                        save_checkpoint(&streams, &pending_hardlinks, false);
                    }
                    return Ok(if freed_any {
                        TrashReclaimOutcome::MadePartialProgress
                    } else {
                        TrashReclaimOutcome::Exhausted
                    });
                };

                let it = streams[win_idx].buf.pop_front().expect("non-empty");
                let cur_key = (it.expires_at_ms, it.op_id);
                streams[win_idx].consumed_cursor = Some(cur_key);
                scanned_items += 1;
                if initial_saved_cursors
                    .get(&it.trash_shard)
                    .is_some_and(|&saved| cur_key <= saved)
                {
                    continue;
                }
                if purged_op_ids.contains(&it.op_id) || !seen_op_ids.insert(it.op_id) {
                    continue;
                }

                // Lazy FIFO candidate resolution (fail closed on transient errors):
                // 1) `verified_nlink.is_some()`: pre-verified on `trash_shard == home_shard`;
                // 2) `home == self_shard`: direct local KV `load_inode`;
                // 3) `verified_nlink.is_none() && home != self_shard`: on-demand remote `NsGetattr`.
                let meta = if let Some(nlink) = it.verified_nlink {
                    let size = if it.file_type == FileType::Regular {
                        it.quota_bytes
                    } else {
                        0
                    };
                    let m = InodeQuotaMeta::Active {
                        size,
                        nlink: nlink.max(1),
                    };
                    inode_meta.insert(it.inode_id, m);
                    m
                } else if let Some(&cached) = inode_meta.get(&it.inode_id) {
                    cached
                } else {
                    let m = self
                        .fetch_quota_inode_meta(qroot, it.inode_id, &mut unreachable_shards)
                        .await;
                    if m != InodeQuotaMeta::TransientErr {
                        inode_meta.insert(it.inode_id, m);
                    }
                    m
                };

                let InodeQuotaMeta::Active { size: sz, nlink } = meta else {
                    continue;
                };
                if nlink <= 1 {
                    plan_free_b = plan_free_b.saturating_add(sz);
                    plan_free_i = plan_free_i.saturating_add(1);
                    plan.push((it, sz, 1));
                } else {
                    let ino = it.inode_id;
                    let item_oldest = (it.expires_at_ms, it.trash_shard.0, it.op_id);
                    let group_count = {
                        let group = pending_hardlinks.entry(ino).or_insert_with(|| {
                            let mut ranges = HashMap::new();
                            ranges.insert(it.trash_shard, (cur_key, cur_key));
                            PendingHardlinkGroup {
                                oldest_key: item_oldest,
                                count: 0,
                                shard_ranges: ranges,
                                inline_links: if total_inline_hardlinks < inline_budget {
                                    Some(Vec::new())
                                } else {
                                    None
                                },
                                loaded_from_checkpoint: false,
                                verify_progress: None,
                                purge_progress: None,
                            }
                        });
                        if item_oldest < group.oldest_key {
                            group.oldest_key = item_oldest;
                        }
                        group.count = group.count.saturating_add(1);
                        group
                            .shard_ranges
                            .entry(it.trash_shard)
                            .and_modify(|(mn, mx)| {
                                if cur_key < *mn {
                                    *mn = cur_key;
                                }
                                if cur_key > *mx {
                                    *mx = cur_key;
                                }
                            })
                            .or_insert((cur_key, cur_key));
                        if let Some(ref mut links) = group.inline_links {
                            if total_inline_hardlinks < inline_budget {
                                links.push(it);
                                total_inline_hardlinks += 1;
                            } else {
                                total_inline_hardlinks =
                                    total_inline_hardlinks.saturating_sub(links.len());
                                group.inline_links = None;
                            }
                        }
                        group.count
                    };
                    if group_count as u32 >= nlink
                        && !stalled_in_pass.contains(&ino)
                        && pending_hardlinks
                            .get(&ino)
                            .is_some_and(|g| g.purge_progress.is_none())
                    {
                        let Some(grp) = pending_hardlinks.get(&ino).cloned() else {
                            continue;
                        };
                        match Box::pin(self.resolve_and_verify_hardlink_group(
                            qroot,
                            ino,
                            &grp,
                            &purged_op_ids,
                            &mut unreachable_shards,
                            inline_budget,
                            scan_start,
                            max_verify_duration,
                            false,
                        ))
                        .await
                        {
                            VerifiedHardlinkGroup::Ready { links, size } => {
                                if let Some(old) = pending_hardlinks.remove(&ino)
                                    && let Some(ref old_links) = old.inline_links
                                {
                                    total_inline_hardlinks =
                                        total_inline_hardlinks.saturating_sub(old_links.len());
                                }
                                let last_pos = links.len().saturating_sub(1);
                                for (pos, link_it) in links.into_iter().enumerate() {
                                    let (fb, fi) = if pos == last_pos {
                                        (size, 1u64)
                                    } else {
                                        (0, 0)
                                    };
                                    plan.push((link_it, fb, fi));
                                }
                                plan_free_b = plan_free_b.saturating_add(size);
                                plan_free_i = plan_free_i.saturating_add(1);
                            }
                            VerifiedHardlinkGroup::ReadyRange { shard_ranges } => {
                                let mut pp = HardlinkPurgeProgress::new(shard_ranges);
                                if let Some(entry) = pending_hardlinks.get_mut(&ino) {
                                    entry.verify_progress = None;
                                    if let Some(old_links) = entry.inline_links.take() {
                                        total_inline_hardlinks =
                                            total_inline_hardlinks.saturating_sub(old_links.len());
                                    }
                                }
                                match Box::pin(self.purge_spilled_hardlink_group_step(
                                    qroot,
                                    ino,
                                    &mut pp,
                                    &mut purged_op_ids,
                                    &mut unreachable_shards,
                                    scan_start,
                                    max_verify_duration,
                                ))
                                .await
                                {
                                    SpilledPurgeStep::Finished { purged_any } => {
                                        pending_hardlinks.remove(&ino);
                                        inode_meta.remove(&ino);
                                        if purged_any {
                                            freed_any = true;
                                        }
                                        if Box::pin(self.recall_and_refresh_quota_deficit_locked(
                                            qroot,
                                            Some(&[ino.home_shard()]),
                                            track_b,
                                            track_i,
                                            need_headroom_b,
                                            need_headroom_i,
                                            preserve_requester,
                                            &mut def_bytes,
                                            &mut def_inodes,
                                        ))
                                        .await
                                        {
                                            freed_any = true;
                                        }
                                        if def_bytes == 0 && def_inodes == 0 {
                                            return Ok(TrashReclaimOutcome::Satisfied);
                                        }
                                    }
                                    SpilledPurgeStep::Partial {
                                        purged_any,
                                        made_progress: _,
                                        blocked_by_err,
                                    } => {
                                        if let Some(entry) = pending_hardlinks.get_mut(&ino) {
                                            entry.purge_progress = Some(pp);
                                        }
                                        if purged_any {
                                            freed_any = true;
                                        }
                                        if blocked_by_err {
                                            stalled_in_pass.insert(ino);
                                        } else {
                                            any_unblocked_verify_progress = true;
                                            budget_hit = true;
                                            break plan;
                                        }
                                    }
                                }
                            }
                            VerifiedHardlinkGroup::DropInode
                            | VerifiedHardlinkGroup::NotReady(None) => {
                                if let Some(old) = pending_hardlinks.remove(&ino)
                                    && let Some(ref old_links) = old.inline_links
                                {
                                    total_inline_hardlinks =
                                        total_inline_hardlinks.saturating_sub(old_links.len());
                                }
                            }
                            VerifiedHardlinkGroup::NotReady(Some(updated)) => {
                                let new_len = updated.inline_links.as_ref().map_or(0, Vec::len);
                                if let Some(old) = pending_hardlinks.insert(ino, updated)
                                    && let Some(ref old_links) = old.inline_links
                                {
                                    total_inline_hardlinks =
                                        total_inline_hardlinks.saturating_sub(old_links.len());
                                }
                                total_inline_hardlinks =
                                    total_inline_hardlinks.saturating_add(new_len);
                            }
                            VerifiedHardlinkGroup::Defer {
                                progress,
                                made_progress,
                                blocked_by_err,
                            } => {
                                if let Some(vp) = progress
                                    && let Some(entry) = pending_hardlinks.get_mut(&ino)
                                    && (entry.verify_progress.is_some() || made_progress)
                                {
                                    entry.verify_progress = Some(vp);
                                }
                                if blocked_by_err || !made_progress {
                                    stalled_in_pass.insert(ino);
                                } else {
                                    any_unblocked_verify_progress = true;
                                }
                            }
                        }
                    }
                }
            };

            if evict_plan.is_empty() {
                if (budget_hit && scanned_items > 0) || any_unblocked_verify_progress {
                    save_checkpoint(&streams, &pending_hardlinks, true);
                    return Ok(if freed_any {
                        TrashReclaimOutcome::MadePartialProgress
                    } else {
                        TrashReclaimOutcome::ScannedPrefix
                    });
                }
                if pending_hardlinks
                    .values()
                    .any(|g| g.verify_progress.is_some() || g.purge_progress.is_some())
                {
                    save_checkpoint(&streams, &pending_hardlinks, false);
                }
                return Ok(if freed_any {
                    TrashReclaimOutcome::MadePartialProgress
                } else {
                    TrashReclaimOutcome::Exhausted
                });
            }

            for (it, fb, fi) in evict_plan {
                if def_bytes == 0 && def_inodes == 0 {
                    break;
                }
                let preq = zulufs_common::PurgeTrashReq {
                    op_id: Some(it.op_id),
                };
                let purged_ok = if it.trash_shard == self_shard {
                    self.purge_trash(preq).await.is_ok_and(|r| r.purged > 0)
                } else {
                    self.call_remote_shard::<_, zulufs_common::PurgeTrashResp>(
                        it.trash_shard,
                        RpcOpCode::NsPurgeTrash,
                        true,
                        &preq,
                    )
                    .await
                    .is_ok_and(|r| r.purged > 0)
                };
                purged_op_ids.insert(it.op_id);
                if purged_ok {
                    freed_any = true;
                }
                // Intermediate links of a multi-hardlink inode (`fb == 0 && fi == 0`) only
                // decrement `nlink > 0`; recall & re-verify headroom once the final link drops
                // `nlink` to `0` (even when `!purged_ok` because a concurrent TTL/manual
                // `purge_trash` beat `NsPurgeTrash`!).
                if fb > 0 || fi > 0 {
                    let ino_home = it.inode_id.home_shard();
                    if self
                        .recall_and_refresh_quota_deficit_locked(
                            qroot,
                            Some(&[ino_home]),
                            track_b,
                            track_i,
                            need_headroom_b,
                            need_headroom_i,
                            preserve_requester,
                            &mut def_bytes,
                            &mut def_inodes,
                        )
                        .await
                    {
                        freed_any = true;
                    }
                }
            }

            if def_bytes == 0 && def_inodes == 0 {
                break;
            }
            if budget_hit {
                if scanned_items > 0 || any_unblocked_verify_progress {
                    save_checkpoint(&streams, &pending_hardlinks, true);
                    return Ok(if freed_any {
                        TrashReclaimOutcome::MadePartialProgress
                    } else {
                        TrashReclaimOutcome::ScannedPrefix
                    });
                }
                if pending_hardlinks
                    .values()
                    .any(|g| g.verify_progress.is_some() || g.purge_progress.is_some())
                {
                    save_checkpoint(&streams, &pending_hardlinks, false);
                }
                return Ok(if freed_any {
                    TrashReclaimOutcome::MadePartialProgress
                } else {
                    TrashReclaimOutcome::Exhausted
                });
            }
            let any_stream_remaining = streams.iter().any(|s| !s.buf.is_empty() || !s.exhausted);
            if any_stream_remaining
                || !pending_hardlinks.is_empty()
                || !did_fallback_recall
                || overflow_oldest_key.is_some()
            {
                continue;
            }
            break;
        }
        Ok(if def_bytes == 0 && def_inodes == 0 {
            TrashReclaimOutcome::Satisfied
        } else if freed_any {
            TrashReclaimOutcome::MadePartialProgress
        } else {
            TrashReclaimOutcome::Exhausted
        })
    }

    pub async fn list_trash(&self) -> zulufs_common::Result<zulufs_common::ListTrashResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let rows = self.kv.scan_prefix(self.cfs.state_cf, PREFIX_TRASH).await?;
        let mut items = Vec::with_capacity(rows.len());
        for (_k, v) in rows {
            if let Ok(rec) = schema::decode_persisted_trash_record(&v) {
                items.push(rec);
            }
        }
        items.sort_by_key(|r| (r.expires_at_ms, r.op_id));
        Ok(zulufs_common::ListTrashResp { items })
    }

    /// Restores a `Trash Entry` back to its original parent directory, transparently routing across
    /// `Namespace Group`s if the parent directory split post-unlink (`ADR-0008`, `ADR-0016`).
    pub async fn restore_trash(
        &self,
        req: zulufs_common::RestoreTrashReq,
    ) -> zulufs_common::Result<zulufs_common::TrashRecord> {
        let _ = self.ensure_linearizable_leader().await?;
        struct TrashRestoreFlightGuard<'a> {
            set: &'a Mutex<HashSet<u64>>,
            op_id: u64,
        }
        impl Drop for TrashRestoreFlightGuard<'_> {
            fn drop(&mut self) {
                self.set.lock().remove(&self.op_id);
            }
        }
        {
            let mut active = self.in_flight_trash_restores.lock();
            if !active.insert(req.op_id) {
                return Err(ZulufsError::Busy(format!(
                    "trash item {} restore already in progress",
                    req.op_id
                )));
            }
        }
        let _flight_guard = TrashRestoreFlightGuard {
            set: &self.in_flight_trash_restores,
            op_id: req.op_id,
        };
        let self_shard = self.fsm.config().home_shard;
        let raw_rec = self
            .kv
            .get(self.cfs.state_cf, &encode_u64_key(b"H/", req.op_id))
            .await?
            .ok_or_else(|| {
                ZulufsError::EntryNotFound(format!("trash item {} not found", req.op_id))
            })?;
        let rec: zulufs_common::TrashRecord = schema::decode_persisted_trash_record(&raw_rec)?;
        let h16 = dir_name_hash16(rec.original_name.as_bytes());

        // If an earlier interrupted cross-shard `TrashRestoreIntentRecord` (`b"HI/{op_id}"`) is
        // still persisted (expired OR not yet expired after an ambiguous transport/leader failure),
        // probe & fence its `intent_id` on `prev.target_partition_shard` via `AbortTrashRestore`
        // BEFORE starting a new attempt!
        if let Some(prev_raw) = self
            .kv
            .get(self.cfs.state_cf, &encode_u64_key3(b"HI/", rec.op_id))
            .await?
            && let Ok(prev) = zulufs_common::decode_compact::<TrashRestoreIntentRecord>(&prev_raw)
        {
            let abort_prev = zulufs_common::CrossShardRenameCommitReq {
                action: zulufs_common::CrossShardRenameAction::AbortTrashRestore {
                    trash_shard: self_shard,
                    op_id: prev.op_id,
                    intent_id: prev.intent_id,
                    parent: prev.original_parent,
                    name: prev.original_name.clone(),
                    expected_inode: prev.inode_id,
                    expected_file_type: prev.file_type,
                },
            };
            let prev_res = if prev.target_partition_shard == self_shard {
                self.cross_shard_rename_commit(abort_prev).await
            } else {
                self.call_remote_shard::<_, zulufs_common::CrossShardRenameCommitResp>(
                    prev.target_partition_shard,
                    RpcOpCode::NsCrossShardRenameCommit,
                    true,
                    &abort_prev,
                )
                .await
            };
            match prev_res {
                Ok(resp) if resp.overwritten.is_some() => {
                    let _ = self
                        .propose_internal(NamespaceCmd::CompleteCrossShardTrashRestore {
                            op_id: rec.op_id,
                        })
                        .await?;
                    return Ok(rec);
                }
                Ok(_) => {
                    let _ = self
                        .propose_internal(NamespaceCmd::ClearTrashRestoreIntent {
                            op_id: rec.op_id,
                            expected_intent_id: Some(prev.intent_id),
                        })
                        .await?;
                }
                Err(e) => return Err(e),
            }
        }

        for attempt in 0..8u8 {
            let parent_dm = self.fetch_dir_meta_any_shard(rec.original_parent).await?;
            let target_shard = parent_dm
                .shard_for_hash16(h16)
                .unwrap_or(rec.original_parent.home_shard());

            if target_shard == self_shard {
                match self
                    .propose_internal(NamespaceCmd::RestoreTrash(req.clone()))
                    .await
                {
                    Ok(raw) => {
                        return zulufs_common::decode_compact(&raw);
                    }
                    Err(ZulufsError::StaleDirPartitionEpoch { .. }) if attempt < 7 => {
                        tokio::time::sleep(Duration::from_millis(15)).await;
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }

            let intent_id = self.alloc_saga_id().await?;
            let intent = TrashRestoreIntentRecord {
                op_id: rec.op_id,
                intent_id,
                target_partition_shard: target_shard,
                original_parent: rec.original_parent,
                original_name: rec.original_name.clone(),
                inode_id: rec.inode_id,
                file_type: rec.file_type,
                expires_at_ms: now_wall_ms().saturating_add(5_000),
            };
            let _ = self
                .propose_internal(NamespaceCmd::RecordTrashRestoreIntent(intent))
                .await?;

            let install_req = zulufs_common::CrossShardRenameCommitReq {
                action: zulufs_common::CrossShardRenameAction::RestoreTrashDentry {
                    trash_shard: self_shard,
                    op_id: rec.op_id,
                    intent_id,
                    parent: rec.original_parent,
                    name: rec.original_name.clone(),
                    entry: zulufs_common::DirEntry {
                        inode_id: rec.inode_id,
                        file_type: rec.file_type,
                        name: Bytes::from(rec.original_name.clone()),
                    },
                },
            };
            match self
                .call_remote_shard::<_, zulufs_common::CrossShardRenameCommitResp>(
                    target_shard,
                    RpcOpCode::NsCrossShardRenameCommit,
                    true,
                    &install_req,
                )
                .await
            {
                Ok(_) => {
                    let _ = self
                        .propose_internal(NamespaceCmd::CompleteCrossShardTrashRestore {
                            op_id: rec.op_id,
                        })
                        .await?;
                    return Ok(rec);
                }
                Err(err) => {
                    // Before clearing `b"HI/{op_id}"` on any authoritative domain error or
                    // `StaleDirPartitionEpoch` retry, probe & write `[2u8]` to `b"HR/"` on
                    // `target_shard` via `AbortTrashRestore` (`R5 Blocking 4`)!
                    if Self::is_authoritative_uncommitted_dentry_err(&err) && self.is_leader() {
                        let abort_req = zulufs_common::CrossShardRenameCommitReq {
                            action: zulufs_common::CrossShardRenameAction::AbortTrashRestore {
                                trash_shard: self_shard,
                                op_id: rec.op_id,
                                intent_id,
                                parent: rec.original_parent,
                                name: rec.original_name.clone(),
                                expected_inode: rec.inode_id,
                                expected_file_type: rec.file_type,
                            },
                        };
                        match self
                            .call_remote_shard::<_, zulufs_common::CrossShardRenameCommitResp>(
                                target_shard,
                                RpcOpCode::NsCrossShardRenameCommit,
                                true,
                                &abort_req,
                            )
                            .await
                        {
                            Ok(resp) if resp.overwritten.is_some() => {
                                let _ = self
                                    .propose_internal(
                                        NamespaceCmd::CompleteCrossShardTrashRestore {
                                            op_id: rec.op_id,
                                        },
                                    )
                                    .await?;
                                return Ok(rec);
                            }
                            Ok(_) => {
                                if self.is_leader() {
                                    let _ = self
                                        .propose_internal(NamespaceCmd::ClearTrashRestoreIntent {
                                            op_id: rec.op_id,
                                            expected_intent_id: Some(intent_id),
                                        })
                                        .await;
                                }
                                if matches!(err, ZulufsError::StaleDirPartitionEpoch { .. })
                                    && attempt < 7
                                {
                                    tokio::time::sleep(Duration::from_millis(15)).await;
                                    continue;
                                }
                                return Err(err);
                            }
                            Err(_) => {
                                return Err(err);
                            }
                        }
                    }
                    return Err(err);
                }
            }
        }
        Err(ZulufsError::Busy(
            "restore_trash exceeded partition split retries".into(),
        ))
    }

    pub async fn purge_trash(
        &self,
        req: zulufs_common::PurgeTrashReq,
    ) -> zulufs_common::Result<zulufs_common::PurgeTrashResp> {
        let targeted_single = req.op_id.is_some();
        let self_shard = self.fsm.config().home_shard;
        let max_batches = if targeted_single { 1usize } else { 64usize };
        let mut total_purged = 0u64;
        for _batch_idx in 0..max_batches {
            let mut forced_inos: std::collections::BTreeSet<InodeId> =
                std::collections::BTreeSet::new();
            let mut raw_opt: Option<Vec<u8>> = None;
            for _attempt in 0..64u8 {
                let mut cand_set = forced_inos.clone();
                let op_ids: Vec<u64> = if let Some(op_id) = req.op_id {
                    vec![op_id]
                } else {
                    self.fsm
                        .expired_trash_op_ids(now_wall_ms().saturating_add(5_000))
                        .into_iter()
                        .map(|(_, op_id)| op_id)
                        .take(256)
                        .collect()
                };
                for op_id in op_ids {
                    if let Ok(Some(raw_rec)) = self
                        .kv
                        .get(self.cfs.state_cf, &encode_u64_key(b"H/", op_id))
                        .await
                        && let Ok(rec) = schema::decode_persisted_trash_record(&raw_rec)
                        && rec.inode_id.home_shard() == self_shard
                        && rec.file_type == FileType::Regular
                        && let Ok(Some(attr)) = self
                            .fsm
                            .load_inode(self.kv.as_ref(), self.cfs, rec.inode_id)
                            .await
                        && attr.nlink <= 1
                        && attr.quota_root_ino.is_some()
                    {
                        cand_set.insert(rec.inode_id);
                    }
                }
                let cands: Vec<InodeId> = cand_set.into_iter().collect();
                let _stripe_guards = self.lock_write_cap_freeze_stripes(&cands).await;
                let frozen = self.freeze_and_revoke_inodes(&cands, 30_000).await?;
                match self
                    .propose_internal(NamespaceCmd::PurgeTrash(req.clone()))
                    .await
                {
                    Ok(raw) => {
                        self.unfreeze_inodes_if_still_frozen(&frozen).await;
                        raw_opt = Some(raw);
                        break;
                    }
                    Err(ZulufsError::StaleHandle(ref msg))
                        if msg.starts_with("WRITE_CAP_REVOKE_REQUIRED:") =>
                    {
                        self.unfreeze_inodes_if_still_frozen(&frozen).await;
                        if let Some(raw_id) = msg
                            .strip_prefix("WRITE_CAP_REVOKE_REQUIRED:")
                            .and_then(|s| s.parse::<u64>().ok())
                        {
                            forced_inos.insert(InodeId::from_raw(raw_id));
                        }
                    }
                    Err(e) => {
                        self.unfreeze_inodes_if_still_frozen(&frozen).await;
                        return Err(e);
                    }
                }
            }
            let raw = raw_opt.ok_or_else(|| {
                ZulufsError::Busy("purge_trash write-capability revocation contended; retry".into())
            })?;
            let batch_resp: zulufs_common::PurgeTrashResp = zulufs_common::decode_compact(&raw)?;
            total_purged = total_purged.saturating_add(batch_resp.purged);
            if targeted_single || batch_resp.purged < 256 {
                break;
            }
        }
        if total_purged > 0 {
            let _ = self.run_outbox_delivery_pass().await;
        } else if targeted_single {
            self.flush_pending_outbox_best_effort().await;
        }
        Ok(zulufs_common::PurgeTrashResp {
            purged: total_purged,
        })
    }

    pub async fn prune_outbox_dedup(
        &self,
        req: zulufs_common::PruneOutboxDedupReq,
    ) -> zulufs_common::Result<zulufs_common::PruneOutboxDedupResp> {
        let raw = self
            .propose_internal(NamespaceCmd::PruneOutboxDedup(req))
            .await?;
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

    async fn flush_pending_outbox_best_effort(&self) {
        if self
            .kv
            .scan_prefix(self.cfs.state_cf, PREFIX_OUTBOX)
            .await
            .is_ok_and(|rows| !rows.is_empty())
        {
            let _ = self.run_outbox_delivery_pass().await;
        }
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
                if let Some(existing_state) = self
                    .kv
                    .get(
                        self.cfs.state_cf,
                        &m5_enterprise::rename_dedup_key(false, *intent_id),
                    )
                    .await?
                {
                    if existing_state.as_ref() == [1u8] {
                        return Ok(zulufs_common::CrossShardRenameCommitResp { overwritten: None });
                    }
                    if existing_state.as_ref() == [2u8] {
                        return Err(ZulufsError::StaleHandle(
                            "cross-shard rename intent expired and aborted".into(),
                        ));
                    }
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
                dir_lock_expires_at_ms: _,
            } => {
                let _ = self.ensure_linearizable_leader().await?;
                if let Some(existing_state) = self
                    .kv
                    .get(
                        self.cfs.state_cf,
                        &m5_enterprise::rename_dedup_key(true, *intent_id),
                    )
                    .await?
                {
                    if existing_state.as_ref() == [1u8] {
                        return Ok(zulufs_common::CrossShardRenameCommitResp { overwritten: None });
                    }
                    if existing_state.as_ref() == [2u8] {
                        return Err(ZulufsError::StaleHandle(
                            "cross-shard rename RemoveSrc fenced by prior abort".into(),
                        ));
                    }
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
                if let Some(existing_state) = self
                    .kv
                    .get(
                        self.cfs.state_cf,
                        &m5_enterprise::rename_dedup_key(true, *intent_id),
                    )
                    .await?
                {
                    if existing_state.as_ref() == [1u8] {
                        return Ok(zulufs_common::CrossShardRenameCommitResp { overwritten: None });
                    }
                    if existing_state.as_ref() == [2u8] {
                        return Err(ZulufsError::StaleHandle(
                            "cross-shard rename AuthorizeSrc fenced by prior abort".into(),
                        ));
                    }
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
            | zulufs_common::CrossShardRenameAction::InsertLink { .. }
            | zulufs_common::CrossShardRenameAction::RestoreTrashDentry { .. }
            | zulufs_common::CrossShardRenameAction::AbortLink { .. }
            | zulufs_common::CrossShardRenameAction::AbortRenameInstall { .. }
            | zulufs_common::CrossShardRenameAction::ClearSrcAuth { .. }
            | zulufs_common::CrossShardRenameAction::AbortRenameSrc { .. }
            | zulufs_common::CrossShardRenameAction::AbortTrashRestore { .. }
            | zulufs_common::CrossShardRenameAction::ReattachDirLink { .. }
            | zulufs_common::CrossShardRenameAction::RevertDirDst { .. } => {
                NamespaceCmd::CrossShardRenameCommit(req)
            }
        };
        let raw = self.propose_internal(cmd).await?;
        let resp: zulufs_common::CrossShardRenameCommitResp = zulufs_common::decode_compact(&raw)?;
        if resp.overwritten.is_some() {
            self.flush_pending_outbox_best_effort().await;
        }
        Ok(resp)
    }

    pub async fn dir_rename_lock(
        &self,
        req: zulufs_common::DirRenameLockReq,
    ) -> zulufs_common::Result<()> {
        self.ensure_local_resource_shard("dir_rename_lock", req.dir_ino.home_shard())?;
        let _ = self
            .propose_internal(NamespaceCmd::DirRenameLock(req))
            .await?;
        Ok(())
    }

    async fn send_dir_rename_lock(
        &self,
        dir_ino: InodeId,
        intent_id: u64,
        action: zulufs_common::DirRenameLockAction,
    ) -> zulufs_common::Result<()> {
        let lreq = zulufs_common::DirRenameLockReq {
            dir_ino,
            intent_id,
            action,
        };
        if dir_ino.home_shard() == self.fsm.config().home_shard {
            self.dir_rename_lock(lreq).await
        } else {
            self.call_remote_shard::<_, ()>(
                dir_ino.home_shard(),
                RpcOpCode::NsDirRenameLock,
                true,
                &lreq,
            )
            .await
        }
    }

    async fn release_dir_rename_locks(&self, intent_id: u64, dirs: &[InodeId]) {
        for &dir_ino in dirs {
            let _ = self
                .send_dir_rename_lock(
                    dir_ino,
                    intent_id,
                    zulufs_common::DirRenameLockAction::Release,
                )
                .await;
        }
    }

    async fn acquire_same_parent_dir_rename_locks(
        &self,
        intent_id: u64,
        moved_dir: InodeId,
        _parent_dir: InodeId,
        lease_ms: u64,
    ) -> zulufs_common::Result<Vec<InodeId>> {
        if moved_dir == InodeId::ROOT {
            return Ok(Vec::new());
        }
        self.send_dir_rename_lock(
            moved_dir,
            intent_id,
            zulufs_common::DirRenameLockAction::Acquire { lease_ms },
        )
        .await?;
        Ok(vec![moved_dir])
    }

    async fn renew_dir_rename_locks(
        &self,
        intent_id: u64,
        dirs: &[InodeId],
        lease_ms: u64,
    ) -> zulufs_common::Result<()> {
        for &dir_ino in dirs {
            self.send_dir_rename_lock(
                dir_ino,
                intent_id,
                zulufs_common::DirRenameLockAction::Renew { lease_ms },
            )
            .await?;
        }
        Ok(())
    }

    async fn collect_dir_rename_chain(
        &self,
        moved_dir: InodeId,
        dst_parent: InodeId,
    ) -> zulufs_common::Result<DirChainCheck> {
        let mut targets: Vec<InodeId> = Vec::new();
        let mut cursor = dst_parent;
        let mut reached_root = false;
        for _ in 0..4096 {
            if cursor == moved_dir {
                return Ok(DirChainCheck::Cycle);
            }
            if cursor == InodeId::ROOT {
                reached_root = true;
                break;
            }
            targets.push(cursor);
            let cdm = match self.fetch_dir_meta_any_shard(cursor).await {
                Ok(dm) => dm,
                Err(ZulufsError::EntryNotFound(ref msg))
                    if !Self::is_shard_routing_not_found(msg) =>
                {
                    return Ok(DirChainCheck::ParentGone);
                }
                Err(e) => return Err(e),
            };
            if cdm.parent_ino == cursor {
                reached_root = true;
                break;
            }
            cursor = cdm.parent_ino;
        }
        if !reached_root {
            return Ok(DirChainCheck::DepthExceeded);
        }
        if moved_dir != InodeId::ROOT {
            targets.push(moved_dir);
        }
        targets.sort_by_key(|ino| ino.as_raw());
        targets.dedup();
        Ok(DirChainCheck::Acyclic(targets))
    }

    async fn acquire_and_verify_dir_rename_locks(
        &self,
        intent_id: u64,
        moved_dir: InodeId,
        dst_parent: InodeId,
        lease_ms: u64,
    ) -> zulufs_common::Result<DirLockVerify> {
        self.acquire_and_verify_dir_rename_locks_inner(
            intent_id, moved_dir, dst_parent, lease_ms, true,
        )
        .await
    }

    async fn acquire_and_verify_dir_rename_locks_inner(
        &self,
        intent_id: u64,
        moved_dir: InodeId,
        dst_parent: InodeId,
        lease_ms: u64,
        release_on_failure: bool,
    ) -> zulufs_common::Result<DirLockVerify> {
        let targets = match self.collect_dir_rename_chain(moved_dir, dst_parent).await? {
            DirChainCheck::Acyclic(t) => t,
            DirChainCheck::Cycle => return Ok(DirLockVerify::Cycle),
            DirChainCheck::DepthExceeded => return Ok(DirLockVerify::DepthExceeded),
            DirChainCheck::ParentGone => return Ok(DirLockVerify::ParentGone),
        };
        let mut locked: Vec<InodeId> = Vec::with_capacity(targets.len());
        for dir_ino in targets {
            if let Err(e) = self
                .send_dir_rename_lock(
                    dir_ino,
                    intent_id,
                    zulufs_common::DirRenameLockAction::Acquire { lease_ms },
                )
                .await
            {
                if release_on_failure {
                    self.release_dir_rename_locks(intent_id, &locked).await;
                }
                return Err(e);
            }
            locked.push(dir_ino);
        }
        let mut verify_cursor = dst_parent;
        let mut verify_reached_root = false;
        for _ in 0..4096 {
            if verify_cursor == moved_dir {
                if release_on_failure {
                    self.release_dir_rename_locks(intent_id, &locked).await;
                }
                return Ok(DirLockVerify::Cycle);
            }
            if verify_cursor == InodeId::ROOT {
                verify_reached_root = true;
                break;
            }
            if !locked.contains(&verify_cursor) {
                if release_on_failure {
                    self.release_dir_rename_locks(intent_id, &locked).await;
                }
                return Err(ZulufsError::Busy(
                    "cross-shard rename ancestor chain changed concurrently".into(),
                ));
            }
            let cdm = match self.fetch_dir_meta_any_shard(verify_cursor).await {
                Ok(dm) => dm,
                Err(ZulufsError::EntryNotFound(ref msg))
                    if !Self::is_shard_routing_not_found(msg) =>
                {
                    if release_on_failure {
                        self.release_dir_rename_locks(intent_id, &locked).await;
                    }
                    return Ok(DirLockVerify::ParentGone);
                }
                Err(e) => {
                    if release_on_failure {
                        self.release_dir_rename_locks(intent_id, &locked).await;
                    }
                    return Err(e);
                }
            };
            if cdm.parent_ino == verify_cursor {
                verify_reached_root = true;
                break;
            }
            verify_cursor = cdm.parent_ino;
        }
        if !verify_reached_root {
            if release_on_failure {
                self.release_dir_rename_locks(intent_id, &locked).await;
            }
            return Ok(DirLockVerify::DepthExceeded);
        }
        Ok(DirLockVerify::Locked(locked))
    }

    async fn revert_cyclic_rename_dst(
        &self,
        dst_parent: InodeId,
        dst_name: &str,
        moved_inode: InodeId,
    ) -> zulufs_common::Result<()> {
        let revert_intent_id = self.alloc_saga_id().await?;
        let dst_h16 = dir_name_hash16(dst_name.as_bytes());
        let self_shard = self.fsm.config().home_shard;
        for attempt in 0..16u16 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let dst_dm = match self.fetch_dir_meta_any_shard(dst_parent).await {
                Ok(dm) => dm,
                Err(ZulufsError::EntryNotFound(ref msg))
                    if !Self::is_shard_routing_not_found(msg) =>
                {
                    return Ok(());
                }
                Err(e) => return Err(e),
            };
            let dst_shard = dst_dm
                .shard_for_hash16(dst_h16)
                .unwrap_or(dst_parent.home_shard());
            let rm_req = zulufs_common::CrossShardRenameCommitReq {
                action: zulufs_common::CrossShardRenameAction::RemoveSrc {
                    intent_id: revert_intent_id,
                    src_parent: dst_parent,
                    src_name: dst_name.to_owned(),
                    expected_inode: moved_inode,
                    dir_lock_expires_at_ms: None,
                },
            };
            let res: zulufs_common::Result<zulufs_common::CrossShardRenameCommitResp> =
                if dst_shard == self_shard {
                    self.cross_shard_rename_commit(rm_req).await
                } else {
                    self.call_remote_shard(
                        dst_shard,
                        RpcOpCode::NsCrossShardRenameCommit,
                        true,
                        &rm_req,
                    )
                    .await
                };
            match res {
                Ok(_) => return Ok(()),
                Err(ZulufsError::EntryNotFound(ref msg))
                    if !Self::is_shard_routing_not_found(msg) =>
                {
                    return Ok(());
                }
                Err(ZulufsError::StaleDirPartitionEpoch { .. }) if attempt + 1 < 16 => continue,
                Err(e) => return Err(e),
            }
        }
        Err(ZulufsError::Busy(
            "revert_cyclic_rename_dst exceeded partition split retries".into(),
        ))
    }

    async fn send_abort_rename_src_to_shard(
        &self,
        target_shard: zulufs_common::HomeShardId,
        intent_id: u64,
        src_parent: InodeId,
        src_name: &str,
        moved_inode: InodeId,
    ) -> zulufs_common::Result<zulufs_common::CrossShardRenameCommitResp> {
        let abort_req = zulufs_common::CrossShardRenameCommitReq {
            action: zulufs_common::CrossShardRenameAction::AbortRenameSrc {
                intent_id,
                src_parent,
                src_name: src_name.to_owned(),
                expected_inode: moved_inode,
            },
        };
        if target_shard == self.fsm.config().home_shard {
            self.cross_shard_rename_commit(abort_req).await
        } else {
            self.call_remote_shard(
                target_shard,
                RpcOpCode::NsCrossShardRenameCommit,
                true,
                &abort_req,
            )
            .await
        }
    }

    pub async fn probe_rename_src_state(
        &self,
        req: zulufs_common::ProbeRenameSrcStateReq,
    ) -> zulufs_common::Result<zulufs_common::ProbeRenameSrcStateResp> {
        let _ = self.ensure_linearizable_leader().await?;
        let state = match self
            .kv
            .get(
                self.cfs.state_cf,
                &m5_enterprise::rename_dedup_key(true, req.intent_id),
            )
            .await?
        {
            Some(v) if v.as_ref() == [1u8] => zulufs_common::RenameSrcDedupState::Removed,
            Some(v) if v.as_ref() == [2u8] => zulufs_common::RenameSrcDedupState::Aborted,
            _ => zulufs_common::RenameSrcDedupState::Absent,
        };
        Ok(zulufs_common::ProbeRenameSrcStateResp { state })
    }

    async fn probe_rename_src_state_on_shard(
        &self,
        target_shard: zulufs_common::HomeShardId,
        intent_id: u64,
    ) -> zulufs_common::Result<zulufs_common::RenameSrcDedupState> {
        let req = zulufs_common::ProbeRenameSrcStateReq { intent_id };
        let resp = if target_shard == self.fsm.config().home_shard {
            self.probe_rename_src_state(req).await?
        } else {
            self.call_remote_shard(target_shard, RpcOpCode::NsProbeRenameSrcState, false, &req)
                .await?
        };
        Ok(resp.state)
    }

    async fn probe_rename_src_state_across_shards(
        &self,
        intent_id: u64,
        shards: &[zulufs_common::HomeShardId],
    ) -> zulufs_common::Result<zulufs_common::RenameSrcDedupState> {
        let mut seen: Vec<zulufs_common::HomeShardId> = Vec::with_capacity(shards.len());
        let mut saw_aborted = false;
        for &shard in shards {
            if seen.contains(&shard) {
                continue;
            }
            seen.push(shard);
            match self
                .probe_rename_src_state_on_shard(shard, intent_id)
                .await?
            {
                zulufs_common::RenameSrcDedupState::Removed => {
                    return Ok(zulufs_common::RenameSrcDedupState::Removed);
                }
                zulufs_common::RenameSrcDedupState::Aborted => {
                    saw_aborted = true;
                }
                zulufs_common::RenameSrcDedupState::Absent => {}
            }
        }
        Ok(if saw_aborted {
            zulufs_common::RenameSrcDedupState::Aborted
        } else {
            zulufs_common::RenameSrcDedupState::Absent
        })
    }

    async fn check_dentry_matches_any_shard(
        &self,
        parent: InodeId,
        name: &str,
        expected_inode: InodeId,
    ) -> zulufs_common::Result<bool> {
        let dm = match self.fetch_dir_meta_any_shard(parent).await {
            Ok(dm) => dm,
            Err(ZulufsError::EntryNotFound(ref msg)) if !Self::is_shard_routing_not_found(msg) => {
                return Ok(false);
            }
            Err(e) => return Err(e),
        };
        let eff_shard = dm
            .shard_for_hash16(dir_name_hash16(name.as_bytes()))
            .unwrap_or(parent.home_shard());
        let lreq = LookupReq {
            parent,
            name: name.to_owned(),
        };
        let lres = if eff_shard == self.fsm.config().home_shard {
            self.lookup_dentry(lreq).await
        } else {
            self.call_remote_shard::<_, LookupDentryResp>(
                eff_shard,
                RpcOpCode::NsLookupDentry,
                false,
                &lreq,
            )
            .await
        };
        match lres {
            Ok(resp) => Ok(resp
                .attr
                .as_ref()
                .is_some_and(|a| a.inode_id == expected_inode)),
            Err(ZulufsError::EntryNotFound(ref msg)) if !Self::is_shard_routing_not_found(msg) => {
                Ok(false)
            }
            Err(e) => Err(e),
        }
    }

    async fn revert_cyclic_rename_dst_locked(
        &self,
        lock_intent_id: u64,
        dst_parent: InodeId,
        dst_name: &str,
        moved_inode: InodeId,
        dir_lock_expires_at_ms: u64,
    ) -> zulufs_common::Result<()> {
        let revert_intent_id = self.alloc_saga_id().await?;
        let dst_h16 = dir_name_hash16(dst_name.as_bytes());
        let self_shard = self.fsm.config().home_shard;
        for attempt in 0..16u16 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let dst_dm = match self.fetch_dir_meta_any_shard(dst_parent).await {
                Ok(dm) => dm,
                Err(ZulufsError::EntryNotFound(ref msg))
                    if !Self::is_shard_routing_not_found(msg) =>
                {
                    return Ok(());
                }
                Err(e) => return Err(e),
            };
            let dst_shard = dst_dm
                .shard_for_hash16(dst_h16)
                .unwrap_or(dst_parent.home_shard());
            let rm_req = zulufs_common::CrossShardRenameCommitReq {
                action: zulufs_common::CrossShardRenameAction::RevertDirDst {
                    intent_id: revert_intent_id,
                    lock_intent_id,
                    src_parent: dst_parent,
                    src_name: dst_name.to_owned(),
                    expected_inode: moved_inode,
                    dir_lock_expires_at_ms,
                },
            };
            let res: zulufs_common::Result<zulufs_common::CrossShardRenameCommitResp> =
                if dst_shard == self_shard {
                    self.cross_shard_rename_commit(rm_req).await
                } else {
                    self.call_remote_shard(
                        dst_shard,
                        RpcOpCode::NsCrossShardRenameCommit,
                        true,
                        &rm_req,
                    )
                    .await
                };
            match res {
                Ok(_) => return Ok(()),
                Err(ZulufsError::EntryNotFound(ref msg))
                    if !Self::is_shard_routing_not_found(msg) =>
                {
                    return Ok(());
                }
                Err(ZulufsError::StaleDirPartitionEpoch { .. }) if attempt + 1 < 16 => continue,
                Err(e) => return Err(e),
            }
        }
        Err(ZulufsError::Busy(
            "revert_cyclic_rename_dst_locked exceeded partition split retries".into(),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn try_compensate_post_remove_src_cycle(
        &self,
        intent_id: u64,
        src_parent: InodeId,
        src_name: &str,
        dst_parent: InodeId,
        dst_name: &str,
        moved_inode: InodeId,
        expected_parent_gen: Option<u64>,
        extend_intent_expiry: bool,
    ) -> zulufs_common::Result<CompensateCycleOutcome> {
        let mut comp_targets = match self
            .collect_dir_rename_chain(moved_inode, src_parent)
            .await?
        {
            DirChainCheck::Acyclic(chain_dirs) => chain_dirs,
            DirChainCheck::Cycle | DirChainCheck::DepthExceeded | DirChainCheck::ParentGone => {
                return Ok(CompensateCycleOutcome::CannotCompensate);
            }
        };
        if dst_parent != InodeId::ROOT && !comp_targets.contains(&dst_parent) {
            comp_targets.push(dst_parent);
        }
        comp_targets.sort_by_key(|ino| ino.as_raw());
        comp_targets.dedup();

        let lock_start_ms = now_wall_ms();
        let mut acquired: Vec<InodeId> = Vec::with_capacity(comp_targets.len());
        for &dir_ino in &comp_targets {
            if let Err(e) = self
                .send_dir_rename_lock(
                    dir_ino,
                    intent_id,
                    zulufs_common::DirRenameLockAction::Acquire {
                        lease_ms: DIR_RENAME_LOCK_LEASE_MS,
                    },
                )
                .await
            {
                if !acquired.is_empty() {
                    self.release_dir_rename_locks(intent_id, &acquired).await;
                }
                return Err(e);
            }
            acquired.push(dir_ino);
        }

        // Re-verify `src_parent -> ROOT` under lock so concurrent renames cannot introduce a cycle.
        let mut verify_cursor = src_parent;
        let mut verify_reached_root = false;
        for _ in 0..4096 {
            if verify_cursor == moved_inode {
                self.release_dir_rename_locks(intent_id, &comp_targets)
                    .await;
                return Ok(CompensateCycleOutcome::CannotCompensate);
            }
            if verify_cursor == InodeId::ROOT {
                verify_reached_root = true;
                break;
            }
            if !comp_targets.contains(&verify_cursor) {
                self.release_dir_rename_locks(intent_id, &comp_targets)
                    .await;
                return Err(ZulufsError::Busy(
                    "compensation ancestor chain changed concurrently".into(),
                ));
            }
            let cdm = match self.fetch_dir_meta_any_shard(verify_cursor).await {
                Ok(dm) => dm,
                Err(ZulufsError::EntryNotFound(ref msg))
                    if !Self::is_shard_routing_not_found(msg) =>
                {
                    self.release_dir_rename_locks(intent_id, &comp_targets)
                        .await;
                    return Ok(CompensateCycleOutcome::CannotCompensate);
                }
                Err(e) => {
                    self.release_dir_rename_locks(intent_id, &comp_targets)
                        .await;
                    return Err(e);
                }
            };
            if cdm.parent_ino == verify_cursor {
                verify_reached_root = true;
                break;
            }
            verify_cursor = cdm.parent_ino;
        }
        if !verify_reached_root {
            self.release_dir_rename_locks(intent_id, &comp_targets)
                .await;
            return Ok(CompensateCycleOutcome::CannotCompensate);
        }

        let mut lock_exp_ms = lock_start_ms.saturating_add(DIR_RENAME_LOCK_LEASE_MS);
        if self.is_leader() {
            let _ = self
                .propose_internal(NamespaceCmd::RenewRenameIntent {
                    intent_id,
                    new_expires_at_ms: if extend_intent_expiry { lock_exp_ms } else { 0 },
                    locked_dirs: Some(comp_targets.clone()),
                })
                .await;
        }

        let dst_matches = match self
            .check_dentry_matches_any_shard(dst_parent, dst_name, moved_inode)
            .await
        {
            Ok(v) => v,
            Err(e) => {
                self.release_dir_rename_locks(intent_id, &comp_targets)
                    .await;
                return Err(e);
            }
        };
        if !dst_matches {
            return Ok(CompensateCycleOutcome::DstAlreadyGone(comp_targets));
        }

        let (mv_dm, mv_pgen) = match self.fetch_dir_meta_and_parent_gen(moved_inode).await {
            Ok(v) => v,
            Err(ZulufsError::EntryNotFound(ref msg)) if !Self::is_shard_routing_not_found(msg) => {
                self.release_dir_rename_locks(intent_id, &comp_targets)
                    .await;
                return Ok(CompensateCycleOutcome::CannotCompensate);
            }
            Err(e) => {
                self.release_dir_rename_locks(intent_id, &comp_targets)
                    .await;
                return Err(e);
            }
        };
        if mv_dm.parent_ino != src_parent || expected_parent_gen.is_some_and(|g| g != mv_pgen) {
            self.release_dir_rename_locks(intent_id, &comp_targets)
                .await;
            return Ok(CompensateCycleOutcome::CannotCompensate);
        }

        let reattach_intent_id = match self.alloc_saga_id().await {
            Ok(id) => id,
            Err(e) => {
                self.release_dir_rename_locks(intent_id, &comp_targets)
                    .await;
                return Err(e);
            }
        };
        let src_h16 = dir_name_hash16(src_name.as_bytes());
        let self_shard = self.fsm.config().home_shard;
        let mut reattached = false;
        let mut reattach_sent = false;
        for attempt in 0..16u16 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            if now_wall_ms().saturating_add(1_000) >= lock_exp_ms {
                let renew_start_ms = now_wall_ms();
                if let Err(e) = self
                    .renew_dir_rename_locks(intent_id, &comp_targets, DIR_RENAME_LOCK_LEASE_MS)
                    .await
                {
                    if !reattach_sent {
                        self.release_dir_rename_locks(intent_id, &comp_targets)
                            .await;
                    }
                    return Err(e);
                }
                lock_exp_ms = renew_start_ms.saturating_add(DIR_RENAME_LOCK_LEASE_MS);
                if self.is_leader() {
                    let _ = self
                        .propose_internal(NamespaceCmd::RenewRenameIntent {
                            intent_id,
                            new_expires_at_ms: if extend_intent_expiry { lock_exp_ms } else { 0 },
                            locked_dirs: Some(comp_targets.clone()),
                        })
                        .await;
                }
            }
            let src_dm = match self.fetch_dir_meta_any_shard(src_parent).await {
                Ok(dm) => dm,
                Err(ZulufsError::EntryNotFound(ref msg))
                    if !Self::is_shard_routing_not_found(msg) =>
                {
                    self.release_dir_rename_locks(intent_id, &comp_targets)
                        .await;
                    return Ok(CompensateCycleOutcome::CannotCompensate);
                }
                Err(e) => {
                    if !reattach_sent {
                        self.release_dir_rename_locks(intent_id, &comp_targets)
                            .await;
                    }
                    return Err(e);
                }
            };
            let src_shard = src_dm
                .shard_for_hash16(src_h16)
                .unwrap_or(src_parent.home_shard());
            let link_req = zulufs_common::CrossShardRenameCommitReq {
                action: zulufs_common::CrossShardRenameAction::ReattachDirLink {
                    intent_id: reattach_intent_id,
                    lock_intent_id: intent_id,
                    dst_parent: src_parent,
                    dst_name: src_name.to_owned(),
                    entry: zulufs_common::DirEntry {
                        inode_id: moved_inode,
                        file_type: FileType::Directory,
                        name: bytes::Bytes::from(src_name.to_owned()),
                    },
                    dir_lock_expires_at_ms: lock_exp_ms,
                },
            };
            reattach_sent = true;
            let res: zulufs_common::Result<zulufs_common::CrossShardRenameCommitResp> =
                if src_shard == self_shard {
                    self.cross_shard_rename_commit(link_req).await
                } else {
                    self.call_remote_shard(
                        src_shard,
                        RpcOpCode::NsCrossShardRenameCommit,
                        true,
                        &link_req,
                    )
                    .await
                };
            match res {
                Ok(_) => {
                    reattached = true;
                    break;
                }
                Err(ZulufsError::AlreadyExists(_)) => {
                    let lreq = LookupReq {
                        parent: src_parent,
                        name: src_name.to_owned(),
                    };
                    let lres = if src_shard == self_shard {
                        self.lookup_dentry(lreq).await
                    } else {
                        self.call_remote_shard::<_, LookupDentryResp>(
                            src_shard,
                            RpcOpCode::NsLookupDentry,
                            false,
                            &lreq,
                        )
                        .await
                    };
                    match lres {
                        Ok(r) if r.attr.as_ref().is_some_and(|a| a.inode_id == moved_inode) => {
                            reattached = true;
                            break;
                        }
                        Ok(_) => {
                            self.release_dir_rename_locks(intent_id, &comp_targets)
                                .await;
                            return Ok(CompensateCycleOutcome::CannotCompensate);
                        }
                        Err(ZulufsError::EntryNotFound(ref msg))
                            if !Self::is_shard_routing_not_found(msg) =>
                        {
                            self.release_dir_rename_locks(intent_id, &comp_targets)
                                .await;
                            return Ok(CompensateCycleOutcome::CannotCompensate);
                        }
                        Err(e) => {
                            // Retain `comp_targets` on ambiguous error.
                            return Err(e);
                        }
                    }
                }
                Err(ZulufsError::EntryNotFound(ref msg))
                    if !Self::is_shard_routing_not_found(msg) =>
                {
                    self.release_dir_rename_locks(intent_id, &comp_targets)
                        .await;
                    return Ok(CompensateCycleOutcome::CannotCompensate);
                }
                Err(ZulufsError::StaleDirPartitionEpoch { .. }) if attempt + 1 < 16 => {
                    reattach_sent = false;
                    continue;
                }
                Err(e) => {
                    // Retain `comp_targets` on ambiguous error.
                    return Err(e);
                }
            }
        }
        if !reattached {
            // Retain `comp_targets` if retry loop exhausted after sending ReattachDirLink.
            if !reattach_sent {
                self.release_dir_rename_locks(intent_id, &comp_targets)
                    .await;
            }
            return Err(ZulufsError::Busy(
                "try_compensate_post_remove_src_cycle exceeded partition split retries".into(),
            ));
        }

        if now_wall_ms().saturating_add(1_000) >= lock_exp_ms {
            let renew_start_ms = now_wall_ms();
            self.renew_dir_rename_locks(intent_id, &comp_targets, DIR_RENAME_LOCK_LEASE_MS)
                .await?;
            lock_exp_ms = renew_start_ms.saturating_add(DIR_RENAME_LOCK_LEASE_MS);
            if self.is_leader() {
                let _ = self
                    .propose_internal(NamespaceCmd::RenewRenameIntent {
                        intent_id,
                        new_expires_at_ms: if extend_intent_expiry { lock_exp_ms } else { 0 },
                        locked_dirs: Some(comp_targets.clone()),
                    })
                    .await;
            }
        }
        self.revert_cyclic_rename_dst_locked(
            intent_id,
            dst_parent,
            dst_name,
            moved_inode,
            lock_exp_ms,
        )
        .await?;
        Ok(CompensateCycleOutcome::Compensated(comp_targets))
    }

    async fn abort_rename_src(
        &self,
        intent_id: u64,
        src_parent: InodeId,
        src_name: &str,
        moved_inode: InodeId,
        known_src_shards: &[zulufs_common::HomeShardId],
    ) -> zulufs_common::Result<(bool, Option<zulufs_common::HomeShardId>)> {
        let src_h16 = dir_name_hash16(src_name.as_bytes());
        for attempt in 0..16u16 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let src_dm = match self.fetch_dir_meta_any_shard(src_parent).await {
                Ok(dm) => dm,
                Err(ZulufsError::EntryNotFound(ref msg))
                    if !Self::is_shard_routing_not_found(msg) =>
                {
                    let state = self
                        .probe_rename_src_state_across_shards(intent_id, known_src_shards)
                        .await?;
                    return Ok((state == zulufs_common::RenameSrcDedupState::Removed, None));
                }
                Err(e) => return Err(e),
            };
            let src_shard = src_dm
                .shard_for_hash16(src_h16)
                .unwrap_or(src_parent.home_shard());
            let mut probe_shards: Vec<zulufs_common::HomeShardId> = Vec::new();
            for &s in known_src_shards {
                if s != src_shard && !probe_shards.contains(&s) {
                    probe_shards.push(s);
                }
            }
            for p in &src_dm.partitions {
                if p.owner_shard != src_shard && !probe_shards.contains(&p.owner_shard) {
                    probe_shards.push(p.owner_shard);
                }
            }
            if !probe_shards.is_empty()
                && self
                    .probe_rename_src_state_across_shards(intent_id, &probe_shards)
                    .await?
                    == zulufs_common::RenameSrcDedupState::Removed
            {
                return Ok((true, None));
            }
            match self
                .send_abort_rename_src_to_shard(
                    src_shard,
                    intent_id,
                    src_parent,
                    src_name,
                    moved_inode,
                )
                .await
            {
                Ok(resp) => return Ok((resp.overwritten.is_some(), Some(src_shard))),
                Err(ZulufsError::EntryNotFound(ref msg))
                    if !Self::is_shard_routing_not_found(msg) =>
                {
                    return Ok((false, None));
                }
                Err(ZulufsError::StaleDirPartitionEpoch { .. }) if attempt + 1 < 16 => continue,
                Err(e) => return Err(e),
            }
        }
        Err(ZulufsError::Busy(
            "abort_rename_src exceeded partition split retries".into(),
        ))
    }

    async fn check_src_still_has_moved_on_fenced_shard(
        &self,
        src_parent: InodeId,
        src_name: &str,
        moved_inode: InodeId,
        fallback_shard: zulufs_common::HomeShardId,
        fenced_shard: Option<zulufs_common::HomeShardId>,
    ) -> zulufs_common::Result<SrcPresenceCheck> {
        let Some(f_shard) = fenced_shard else {
            return Ok(SrcPresenceCheck::Absent);
        };
        let src_h16 = dir_name_hash16(src_name.as_bytes());
        let sdm = match self.fetch_dir_meta_any_shard(src_parent).await {
            Ok(dm) => dm,
            Err(ZulufsError::EntryNotFound(ref msg)) if !Self::is_shard_routing_not_found(msg) => {
                return Ok(SrcPresenceCheck::Absent);
            }
            Err(e) => return Err(e),
        };
        let eff_src_shard = sdm.shard_for_hash16(src_h16).unwrap_or(fallback_shard);
        if eff_src_shard != f_shard {
            return Ok(SrcPresenceCheck::ShardChanged);
        }
        let lreq = LookupReq {
            parent: src_parent,
            name: src_name.to_owned(),
        };
        let lres = if eff_src_shard == self.fsm.config().home_shard {
            self.lookup_dentry(lreq).await
        } else {
            self.call_remote_shard::<_, LookupDentryResp>(
                eff_src_shard,
                RpcOpCode::NsLookupDentry,
                false,
                &lreq,
            )
            .await
        };
        match lres {
            Ok(resp)
                if resp
                    .attr
                    .as_ref()
                    .is_some_and(|a| a.inode_id == moved_inode) =>
            {
                Ok(SrcPresenceCheck::PresentOnFencedShard)
            }
            Ok(_) => Ok(SrcPresenceCheck::Absent),
            Err(ZulufsError::EntryNotFound(ref msg)) if !Self::is_shard_routing_not_found(msg) => {
                Ok(SrcPresenceCheck::Absent)
            }
            Err(e) => Err(e),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn abort_cyclic_dir_rename_in_coordinator(
        &self,
        intent_id: u64,
        req: &RenameReq,
        moved_inode: InodeId,
        src_shards: &[zulufs_common::HomeShardId],
        has_checked_guard: bool,
        expected_parent_gen: Option<u64>,
        outcome: DirLockVerify,
    ) -> zulufs_common::Result<()> {
        let mut src_missing_or_removed = false;
        for abort_attempt in 0..4u8 {
            let (src_already_removed, fenced_shard) = self
                .abort_rename_src(
                    intent_id,
                    req.src_parent,
                    &req.src_name,
                    moved_inode,
                    src_shards,
                )
                .await?;
            if src_already_removed {
                src_missing_or_removed = true;
                break;
            }
            let fallback = src_shards
                .last()
                .copied()
                .unwrap_or_else(|| req.src_parent.home_shard());
            match self
                .check_src_still_has_moved_on_fenced_shard(
                    req.src_parent,
                    &req.src_name,
                    moved_inode,
                    fallback,
                    fenced_shard,
                )
                .await?
            {
                SrcPresenceCheck::PresentOnFencedShard => {
                    self.revert_cyclic_rename_dst(req.dst_parent, &req.dst_name, moved_inode)
                        .await?;
                    break;
                }
                SrcPresenceCheck::Absent => {
                    src_missing_or_removed = true;
                    break;
                }
                SrcPresenceCheck::ShardChanged => {
                    if abort_attempt + 1 < 4 {
                        continue;
                    }
                    return Err(ZulufsError::Busy(
                        "cross-shard rename abort interrupted by concurrent partition split".into(),
                    ));
                }
            }
        }
        if src_missing_or_removed {
            let dst_matches = self
                .check_dentry_matches_any_shard(req.dst_parent, &req.dst_name, moved_inode)
                .await?;
            if !dst_matches {
                if self.is_leader() {
                    let _ = self
                        .propose_internal(NamespaceCmd::ClearRenameIntent {
                            intent_id,
                            stage_parent_update_outbox: false,
                        })
                        .await;
                }
                if has_checked_guard {
                    self.clear_remote_src_auth(intent_id, src_shards).await;
                }
                return Ok(());
            }
            if matches!(outcome, DirLockVerify::Cycle) {
                match self
                    .try_compensate_post_remove_src_cycle(
                        intent_id,
                        req.src_parent,
                        &req.src_name,
                        req.dst_parent,
                        &req.dst_name,
                        moved_inode,
                        expected_parent_gen,
                        true,
                    )
                    .await
                {
                    Ok(CompensateCycleOutcome::Compensated(comp_locks)) => {
                        if self.is_leader()
                            && self
                                .propose_internal(NamespaceCmd::ClearRenameIntent {
                                    intent_id,
                                    stage_parent_update_outbox: false,
                                })
                                .await
                                .is_ok()
                        {
                            if has_checked_guard {
                                self.clear_remote_src_auth(intent_id, src_shards).await;
                            }
                            if !comp_locks.is_empty() {
                                self.release_dir_rename_locks(intent_id, &comp_locks).await;
                            }
                        }
                        return Err(ZulufsError::InvalidArgument(
                            "cross-shard rename cycle detected after lock expiry; compensated back to source"
                                .into(),
                        ));
                    }
                    Ok(CompensateCycleOutcome::DstAlreadyGone(comp_locks)) => {
                        if self.is_leader()
                            && self
                                .propose_internal(NamespaceCmd::ClearRenameIntent {
                                    intent_id,
                                    stage_parent_update_outbox: false,
                                })
                                .await
                                .is_ok()
                        {
                            if has_checked_guard {
                                self.clear_remote_src_auth(intent_id, src_shards).await;
                            }
                            if !comp_locks.is_empty() {
                                self.release_dir_rename_locks(intent_id, &comp_locks).await;
                            }
                        }
                        return Ok(());
                    }
                    Ok(CompensateCycleOutcome::CannotCompensate) | Err(_) => {}
                }
            }
            // Preserve durable `b"M/"` saga until parent update or atomic compensation succeeds.
            return Err(ZulufsError::Busy(
                "cross-shard rename pending parent-update recovery after lock expiry".into(),
            ));
        }
        if self.is_leader() {
            let _ = self
                .propose_internal(NamespaceCmd::ClearRenameIntent {
                    intent_id,
                    stage_parent_update_outbox: false,
                })
                .await;
        }
        if has_checked_guard {
            self.clear_remote_src_auth(intent_id, src_shards).await;
        }
        match outcome {
            DirLockVerify::ParentGone => {
                Err(ZulufsError::EntryNotFound(format!("{:?}", req.dst_parent)))
            }
            DirLockVerify::Cycle | DirLockVerify::DepthExceeded => {
                Err(ZulufsError::InvalidArgument(
                    "cross-shard rename cycle detected after lock expiry".into(),
                ))
            }
            DirLockVerify::Locked(_) => unreachable!(),
        }
    }

    async fn clear_remote_src_auth(&self, intent_id: u64, shards: &[zulufs_common::HomeShardId]) {
        let self_shard = self.fsm.config().home_shard;
        let mut seen = Vec::with_capacity(shards.len());
        for &shard in shards {
            if seen.contains(&shard) {
                continue;
            }
            seen.push(shard);
            if shard == self_shard {
                if self.is_leader() {
                    let _ = self
                        .propose_internal(NamespaceCmd::ClearRenameSrcAuth { intent_id })
                        .await;
                }
            } else {
                let clear_req = zulufs_common::CrossShardRenameCommitReq {
                    action: zulufs_common::CrossShardRenameAction::ClearSrcAuth { intent_id },
                };
                let _: zulufs_common::Result<zulufs_common::CrossShardRenameCommitResp> = self
                    .call_remote_shard(shard, RpcOpCode::NsCrossShardRenameCommit, true, &clear_req)
                    .await;
            }
        }
    }

    pub async fn confirm_partition_split(
        &self,
        req: zulufs_common::ConfirmPartitionSplitReq,
    ) -> zulufs_common::Result<()> {
        let _ = self
            .propose_internal(NamespaceCmd::ConfirmPartitionSplit(req))
            .await?;
        Ok(())
    }

    pub async fn run_outbox_delivery_pass(&self) -> zulufs_common::Result<usize> {
        if !self.is_leader() {
            return Ok(0);
        }
        let _delivery_guard = self.outbox_delivery_lock.lock().await;
        if !self.is_leader() {
            return Ok(0);
        }
        let rows = self
            .kv
            .scan_prefix(self.cfs.state_cf, PREFIX_OUTBOX)
            .await?;
        let mut delivered = 0usize;
        if !rows.is_empty() {
            let pre_wm = self.current_sender_ack_watermark().await.ok();
            let mut failed_targets: HashSet<zulufs_common::HomeShardId> = HashSet::new();
            for (_k, v) in rows {
                let Ok(mut item) = schema::decode_persisted_outbox_item(&v) else {
                    continue;
                };
                let op_id = item.op_id;
                let target = item.target_shard;
                self.saga_tracker.lock().known_outbox_targets.insert(target);
                if failed_targets.contains(&target) {
                    continue;
                }
                let mut release_existing_parent_locks: Option<(u64, Vec<InodeId>)> = None;
                let mut temp_parent_locks: Option<(u64, Vec<InodeId>)> = None;
                let mut active_parent_lock: Option<(u64, u64)> = None;
                if let zulufs_common::CrossShardOutboxOp::UpdateDirParent {
                    dir_ino,
                    new_parent,
                    lock_intent_id,
                    ..
                } = item.op
                {
                    match self.collect_dir_rename_chain(dir_ino, new_parent).await {
                        Ok(
                            DirChainCheck::Cycle
                            | DirChainCheck::DepthExceeded
                            | DirChainCheck::ParentGone,
                        ) => {
                            if let Some(lid) = lock_intent_id {
                                let mut to_release = Vec::new();
                                for ino in [dir_ino, new_parent] {
                                    if ino != InodeId::ROOT && !to_release.contains(&ino) {
                                        to_release.push(ino);
                                    }
                                }
                                if !to_release.is_empty() {
                                    self.release_dir_rename_locks(lid, &to_release).await;
                                }
                            }
                            if self
                                .propose_internal(NamespaceCmd::CompleteOutboxItem { op_id })
                                .await
                                .is_ok()
                            {
                                delivered += 1;
                            } else {
                                failed_targets.insert(target);
                            }
                            continue;
                        }
                        Err(_) => {
                            failed_targets.insert(target);
                            continue;
                        }
                        Ok(DirChainCheck::Acyclic(chain_dirs)) => {
                            if !chain_dirs.is_empty() {
                                let mut renewed_existing = false;
                                if let Some(lid) = lock_intent_id {
                                    let lock_start_ms = now_wall_ms();
                                    if self
                                        .renew_dir_rename_locks(
                                            lid,
                                            &chain_dirs,
                                            DIR_RENAME_LOCK_LEASE_MS,
                                        )
                                        .await
                                        .is_ok()
                                    {
                                        match self
                                            .collect_dir_rename_chain(dir_ino, new_parent)
                                            .await
                                        {
                                            Ok(DirChainCheck::Acyclic(verified))
                                                if verified
                                                    .iter()
                                                    .all(|d| chain_dirs.contains(d)) =>
                                            {
                                                renewed_existing = true;
                                                active_parent_lock = Some((
                                                    lid,
                                                    lock_start_ms
                                                        .saturating_add(DIR_RENAME_LOCK_LEASE_MS),
                                                ));
                                                release_existing_parent_locks =
                                                    Some((lid, chain_dirs));
                                            }
                                            Ok(
                                                DirChainCheck::Cycle
                                                | DirChainCheck::DepthExceeded
                                                | DirChainCheck::ParentGone,
                                            ) => {
                                                self.release_dir_rename_locks(lid, &chain_dirs)
                                                    .await;
                                                if self
                                                    .propose_internal(
                                                        NamespaceCmd::CompleteOutboxItem { op_id },
                                                    )
                                                    .await
                                                    .is_ok()
                                                {
                                                    delivered += 1;
                                                } else {
                                                    failed_targets.insert(target);
                                                }
                                                continue;
                                            }
                                            Ok(DirChainCheck::Acyclic(_)) => {
                                                self.release_dir_rename_locks(lid, &chain_dirs)
                                                    .await;
                                            }
                                            Err(_) => {
                                                failed_targets.insert(target);
                                                continue;
                                            }
                                        }
                                    } else {
                                        // Release any partially-extended prefix locks under `lid`
                                        // before acquiring under `temp_id` to prevent livelock.
                                        self.release_dir_rename_locks(lid, &chain_dirs).await;
                                    }
                                }
                                if !renewed_existing {
                                    let temp_id = match self.alloc_saga_id().await {
                                        Ok(id) => id,
                                        Err(_) => {
                                            failed_targets.insert(target);
                                            continue;
                                        }
                                    };
                                    let temp_start_ms = now_wall_ms();
                                    match self
                                        .acquire_and_verify_dir_rename_locks(
                                            temp_id,
                                            dir_ino,
                                            new_parent,
                                            DIR_RENAME_LOCK_LEASE_MS,
                                        )
                                        .await
                                    {
                                        Ok(DirLockVerify::Locked(tlocked)) => {
                                            active_parent_lock = Some((
                                                temp_id,
                                                temp_start_ms
                                                    .saturating_add(DIR_RENAME_LOCK_LEASE_MS),
                                            ));
                                            temp_parent_locks = Some((temp_id, tlocked));
                                        }
                                        Ok(
                                            DirLockVerify::Cycle
                                            | DirLockVerify::DepthExceeded
                                            | DirLockVerify::ParentGone,
                                        ) => {
                                            if self
                                                .propose_internal(
                                                    NamespaceCmd::CompleteOutboxItem { op_id },
                                                )
                                                .await
                                                .is_ok()
                                            {
                                                delivered += 1;
                                            } else {
                                                failed_targets.insert(target);
                                            }
                                            continue;
                                        }
                                        Err(_) => {
                                            failed_targets.insert(target);
                                            continue;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                if let (
                    zulufs_common::CrossShardOutboxOp::UpdateDirParent {
                        lock_intent_id,
                        dir_lock_expires_at_ms,
                        ..
                    },
                    Some((owner_id, exp_ms)),
                ) = (&mut item.op, active_parent_lock)
                {
                    *lock_intent_id = Some(owner_id);
                    *dir_lock_expires_at_ms = Some(exp_ms);
                }
                let req = zulufs_common::ApplyOutboxOpReq {
                    item,
                    sender_acked_watermark: pre_wm,
                };
                let res: zulufs_common::Result<()> = if target == self.fsm.config().home_shard {
                    self.apply_outbox_op(req).await
                } else {
                    self.call_remote_shard(target, RpcOpCode::NsApplyOutboxOp, true, &req)
                        .await
                };
                let completed = if res.is_ok() {
                    if self
                        .propose_internal(NamespaceCmd::CompleteOutboxItem { op_id })
                        .await
                        .is_ok()
                    {
                        delivered += 1;
                        true
                    } else {
                        failed_targets.insert(target);
                        false
                    }
                } else {
                    failed_targets.insert(target);
                    false
                };
                if let Some((temp_id, tlocked)) = temp_parent_locks {
                    self.release_dir_rename_locks(temp_id, &tlocked).await;
                }
                if completed && let Some((lid, chain_dirs)) = release_existing_parent_locks {
                    self.release_dir_rename_locks(lid, &chain_dirs).await;
                }
            }
        }

        // Monotonically push updated sender-ACK watermarks to prune acknowledged `b"V/"` dedup keys (`ADR-0016`)!
        let has_peer_targets = {
            let st = self.saga_tracker.lock();
            !st.known_outbox_targets.is_empty() || st.ever_allocated_outbox_saga
        } || self.placement.snapshot_shard_routes().len() > 1;
        if has_peer_targets
            && let Ok(post_wm) = self.current_sender_ack_watermark().await
            && (post_wm.acked_outbox_seq > 0 || post_wm.acked_saga_seq > 0)
        {
            let self_shard = self.fsm.config().home_shard;
            {
                let peer_routes = self.placement.snapshot_shard_routes();
                let mut st = self.saga_tracker.lock();
                for &sh in peer_routes.keys() {
                    if sh != self_shard {
                        st.known_outbox_targets.insert(sh);
                    }
                }
            }
            let targets_to_prune: Vec<zulufs_common::HomeShardId> = {
                let st = self.saga_tracker.lock();
                st.known_outbox_targets
                    .iter()
                    .copied()
                    .filter(|t| {
                        let prev = st.pushed_watermarks.get(t).copied().unwrap_or((0, 0));
                        post_wm.acked_outbox_seq > prev.0 || post_wm.acked_saga_seq > prev.1
                    })
                    .collect()
            };
            for target in targets_to_prune {
                let preq = zulufs_common::PruneOutboxDedupReq { watermark: post_wm };
                let ok = if target == self_shard {
                    self.prune_outbox_dedup(preq).await.is_ok()
                } else {
                    self.call_remote_shard::<_, zulufs_common::PruneOutboxDedupResp>(
                        target,
                        RpcOpCode::NsPruneOutboxDedup,
                        true,
                        &preq,
                    )
                    .await
                    .is_ok()
                };
                if ok {
                    let mut st = self.saga_tracker.lock();
                    let entry = st.pushed_watermarks.entry(target).or_insert((0, 0));
                    entry.0 = entry.0.max(post_wm.acked_outbox_seq);
                    entry.1 = entry.1.max(post_wm.acked_saga_seq);
                }
            }
        }
        Ok(delivered)
    }

    pub async fn sweep_expired_freezes_and_trash(&self) -> zulufs_common::Result<usize> {
        if !self.is_leader() {
            return Ok(0);
        }
        self.reconcile_unresolved_trash_quota_roots(128).await;
        let now_ms = now_wall_ms();
        let mut swept = 0usize;
        let mut expired_splits = 0usize;
        for (_k, v) in self
            .kv
            .scan_prefix(self.cfs.state_cf, PREFIX_SPLIT_INTENT)
            .await?
        {
            if let Ok(intent) = schema::decode_persisted_split_intent(&v)
                && now_ms >= intent.expires_at_ms
            {
                let _ = self
                    .propose_internal(NamespaceCmd::ExpireSplitFreeze {
                        dir_ino: intent.dir_ino,
                    })
                    .await;
                swept += 1;
                expired_splits += 1;
            }
        }
        if expired_splits > 0 {
            self.flush_pending_outbox_best_effort().await;
        }
        // Sweep expired cross-shard `RenameIntentRecord`s (`b"M/"`, `R1 P1-6`):
        // if destination already holds `moved_inode`, roll forward `RemoveSrc` + `UpdateDirParent`;
        // otherwise simply clear the aborted intent.
        let self_shard = self.fsm.config().home_shard;
        let mut staged_rename_parent_outbox = false;
        let mut cleared_dir_intents: Vec<(u64, InodeId, InodeId, Vec<InodeId>)> = Vec::new();
        for (_k, v) in self
            .kv
            .scan_prefix(self.cfs.state_cf, PREFIX_RENAME_INTENT)
            .await?
        {
            if let Ok(intent) = schema::decode_persisted_rename_intent(&v)
                && now_ms >= intent.expires_at_ms
            {
                let dst_h16 = dir_name_hash16(intent.dst_name.as_bytes());
                let src_h16 = dir_name_hash16(intent.src_name.as_bytes());
                let probe_dst_dedup_and_fence = || async {
                    let abort_req = zulufs_common::CrossShardRenameCommitReq {
                        action: zulufs_common::CrossShardRenameAction::AbortRenameInstall {
                            intent_id: intent.intent_id,
                            dst_parent: intent.dst_parent,
                            dst_name: intent.dst_name.clone(),
                            expected_inode: intent.moved_inode,
                        },
                    };
                    let res = if intent.dst_partition_shard == self_shard {
                        self.cross_shard_rename_commit(abort_req).await
                    } else {
                        self.call_remote_shard::<_, zulufs_common::CrossShardRenameCommitResp>(
                            intent.dst_partition_shard,
                            RpcOpCode::NsCrossShardRenameCommit,
                            true,
                            &abort_req,
                        )
                        .await
                    };
                    match res {
                        Ok(resp) => Some(resp.overwritten.is_some()),
                        Err(ZulufsError::EntryNotFound(ref msg))
                            if !Self::is_shard_routing_not_found(msg) =>
                        {
                            Some(false)
                        }
                        Err(_) => None,
                    }
                };
                let (dst_still_matches, dst_ever_committed) =
                    match self.fetch_dir_meta_any_shard(intent.dst_parent).await {
                        Ok(dm) => {
                            let eff_dst_shard = dm
                                .shard_for_hash16(dst_h16)
                                .unwrap_or(intent.dst_partition_shard);
                            let lookup_req = LookupReq {
                                parent: intent.dst_parent,
                                name: intent.dst_name.clone(),
                            };
                            let dst_lookup = if eff_dst_shard == self_shard {
                                self.lookup_dentry(lookup_req).await
                            } else {
                                self.call_remote_shard::<_, LookupDentryResp>(
                                    eff_dst_shard,
                                    RpcOpCode::NsLookupDentry,
                                    false,
                                    &lookup_req,
                                )
                                .await
                            };
                            match dst_lookup {
                                Ok(resp)
                                    if resp
                                        .attr
                                        .as_ref()
                                        .is_some_and(|a| a.inode_id == intent.moved_inode) =>
                                {
                                    // Always probe & fence `b"NI/{intent_id}"` even for distinct
                                    // same-parent directory slots so delayed `InstallDst` packets
                                    // (which carry `dir_lock_expires_at_ms: None`) can never create
                                    // duplicate directory dentries after subsequent renames.
                                    match probe_dst_dedup_and_fence().await {
                                        Some(committed) => (committed, committed),
                                        None => continue,
                                    }
                                }
                                Ok(_) => {
                                    // `dst_name` is absent or holds a different inode: probe & fence
                                    // `b"NI/{intent_id}"` on `intent.dst_partition_shard` so post-commit
                                    // `unlink(dst_name)` / overwrite / secondary directory rename STILL
                                    // rolls forward `RemoveSrc` without clobbering `DirMeta.parent_ino`,
                                    // while pre-commit delayed `InstallDst` packets are fenced (`[2u8]`)!
                                    match probe_dst_dedup_and_fence().await {
                                        Some(committed) => (false, committed),
                                        None => continue,
                                    }
                                }
                                Err(ZulufsError::EntryNotFound(ref msg))
                                    if !Self::is_shard_routing_not_found(msg) =>
                                {
                                    match probe_dst_dedup_and_fence().await {
                                        Some(committed) => (false, committed),
                                        None => continue,
                                    }
                                }
                                // Retain `b"M/{intent_id}"` on ANY ambiguous error (`StaleDirPartitionEpoch`,
                                // `TransportClosed`, `NotLeader`, `Io`, etc.) and retry on the next sweep tick!
                                Err(_) => continue,
                            }
                        }
                        Err(ZulufsError::EntryNotFound(ref msg))
                            if !Self::is_shard_routing_not_found(msg) =>
                        {
                            match probe_dst_dedup_and_fence().await {
                                Some(committed) => (false, committed),
                                None => continue,
                            }
                        }
                        Err(_) => continue,
                    };

                let mut sweep_acquired_locks: Vec<InodeId> = Vec::new();
                let mut sweep_lock_exp_ms: Option<u64> = None;
                if dst_ever_committed
                    && dst_still_matches
                    && intent.moved_file_type == FileType::Directory
                    && intent.src_parent != intent.dst_parent
                {
                    let sweep_lock_start_ms = now_wall_ms();
                    match self
                        .acquire_and_verify_dir_rename_locks_inner(
                            intent.intent_id,
                            intent.moved_inode,
                            intent.dst_parent,
                            DIR_RENAME_LOCK_LEASE_MS,
                            false,
                        )
                        .await
                    {
                        Ok(DirLockVerify::Locked(acquired)) => {
                            sweep_acquired_locks = acquired;
                            sweep_lock_exp_ms =
                                Some(sweep_lock_start_ms.saturating_add(DIR_RENAME_LOCK_LEASE_MS));
                        }
                        Ok(
                            outcome @ (DirLockVerify::Cycle
                            | DirLockVerify::DepthExceeded
                            | DirLockVerify::ParentGone),
                        ) => {
                            let Ok((src_already_removed, fenced_shard)) = self
                                .abort_rename_src(
                                    intent.intent_id,
                                    intent.src_parent,
                                    &intent.src_name,
                                    intent.moved_inode,
                                    &[intent.src_partition_shard],
                                )
                                .await
                            else {
                                continue;
                            };
                            if src_already_removed {
                                if matches!(outcome, DirLockVerify::Cycle) {
                                    match self
                                        .try_compensate_post_remove_src_cycle(
                                            intent.intent_id,
                                            intent.src_parent,
                                            &intent.src_name,
                                            intent.dst_parent,
                                            &intent.dst_name,
                                            intent.moved_inode,
                                            intent.observed_parent_gen,
                                            false,
                                        )
                                        .await
                                    {
                                        Ok(CompensateCycleOutcome::Compensated(comp_locks))
                                        | Ok(CompensateCycleOutcome::DstAlreadyGone(comp_locks)) => {
                                            if self
                                                .propose_internal(NamespaceCmd::ClearRenameIntent {
                                                    intent_id: intent.intent_id,
                                                    stage_parent_update_outbox: false,
                                                })
                                                .await
                                                .is_ok()
                                            {
                                                let mut all_locks = intent.locked_dirs;
                                                all_locks.extend(comp_locks);
                                                all_locks.sort_by_key(|ino| ino.as_raw());
                                                all_locks.dedup();
                                                if !all_locks.is_empty() {
                                                    self.release_dir_rename_locks(
                                                        intent.intent_id,
                                                        &all_locks,
                                                    )
                                                    .await;
                                                }
                                                swept += 1;
                                            }
                                        }
                                        Ok(CompensateCycleOutcome::CannotCompensate) | Err(_) => {}
                                    }
                                }
                                // Keep `b"M/"` durable if post-RemoveSrc cycle could not be compensated.
                                continue;
                            }
                            match self
                                .check_src_still_has_moved_on_fenced_shard(
                                    intent.src_parent,
                                    &intent.src_name,
                                    intent.moved_inode,
                                    intent.src_partition_shard,
                                    fenced_shard,
                                )
                                .await
                            {
                                Ok(SrcPresenceCheck::PresentOnFencedShard) => {
                                    if self
                                        .revert_cyclic_rename_dst(
                                            intent.dst_parent,
                                            &intent.dst_name,
                                            intent.moved_inode,
                                        )
                                        .await
                                        .is_err()
                                    {
                                        continue;
                                    }
                                }
                                Ok(SrcPresenceCheck::Absent) => {
                                    // `dst_still_matches` is true and `src` is already gone: keep `b"M/"`
                                    // durable until the cycle breaks or compensation becomes possible.
                                    continue;
                                }
                                Ok(SrcPresenceCheck::ShardChanged) | Err(_) => continue,
                            }
                            if self
                                .propose_internal(NamespaceCmd::ClearRenameIntent {
                                    intent_id: intent.intent_id,
                                    stage_parent_update_outbox: false,
                                })
                                .await
                                .is_ok()
                            {
                                self.release_dir_rename_locks(
                                    intent.intent_id,
                                    &intent.locked_dirs,
                                )
                                .await;
                                swept += 1;
                            }
                            continue;
                        }
                        Err(_) => continue,
                    }
                }
                let mut can_clear = true;
                if dst_ever_committed {
                    let eff_src_opt = match self.fetch_dir_meta_any_shard(intent.src_parent).await {
                        Ok(dm) => {
                            let eff_shard = dm
                                .shard_for_hash16(src_h16)
                                .unwrap_or(intent.src_partition_shard);
                            Some((eff_shard, dm.partitions))
                        }
                        Err(ZulufsError::EntryNotFound(ref msg))
                            if !Self::is_shard_routing_not_found(msg) =>
                        {
                            None
                        }
                        Err(_) => continue,
                    };
                    let rm_ok = if let Some((eff_src_shard, src_partitions)) = eff_src_opt {
                        let pre_probe_res: Option<
                            zulufs_common::Result<zulufs_common::CrossShardRenameCommitResp>,
                        > = if intent.moved_file_type == FileType::Directory
                            && intent.src_parent != intent.dst_parent
                        {
                            let mut other_src_shards: Vec<zulufs_common::HomeShardId> = Vec::new();
                            if intent.src_partition_shard != eff_src_shard {
                                other_src_shards.push(intent.src_partition_shard);
                            }
                            for p in &src_partitions {
                                if p.owner_shard != eff_src_shard
                                    && !other_src_shards.contains(&p.owner_shard)
                                {
                                    other_src_shards.push(p.owner_shard);
                                }
                            }
                            if other_src_shards.is_empty() {
                                None
                            } else {
                                match self
                                    .probe_rename_src_state_across_shards(
                                        intent.intent_id,
                                        &other_src_shards,
                                    )
                                    .await
                                {
                                    Ok(zulufs_common::RenameSrcDedupState::Removed) => Some(Ok(
                                        zulufs_common::CrossShardRenameCommitResp {
                                            overwritten: None,
                                        },
                                    )),
                                    Ok(zulufs_common::RenameSrcDedupState::Aborted) => {
                                        Some(Err(ZulufsError::StaleHandle(
                                            "cross-shard rename RemoveSrc fenced by prior abort on historical shard"
                                                .into(),
                                        )))
                                    }
                                    Ok(zulufs_common::RenameSrcDedupState::Absent) => None,
                                    Err(_) => continue,
                                }
                            }
                        } else {
                            None
                        };
                        let rm_res = if let Some(probed) = pre_probe_res {
                            probed
                        } else {
                            let rm_req = zulufs_common::CrossShardRenameCommitReq {
                                action: zulufs_common::CrossShardRenameAction::RemoveSrc {
                                    intent_id: intent.intent_id,
                                    src_parent: intent.src_parent,
                                    src_name: intent.src_name.clone(),
                                    expected_inode: intent.moved_inode,
                                    dir_lock_expires_at_ms: sweep_lock_exp_ms,
                                },
                            };
                            if eff_src_shard == self_shard {
                                self.cross_shard_rename_commit(rm_req).await
                            } else {
                                self.call_remote_shard::<_, zulufs_common::CrossShardRenameCommitResp>(
                                    eff_src_shard,
                                    RpcOpCode::NsCrossShardRenameCommit,
                                    true,
                                    &rm_req,
                                )
                                .await
                            }
                        };
                        match rm_res {
                            Ok(_) => {
                                if dst_still_matches
                                    && intent.moved_file_type == FileType::Directory
                                    && intent.src_parent != intent.dst_parent
                                {
                                    let lreq = LookupReq {
                                        parent: intent.src_parent,
                                        name: intent.src_name.clone(),
                                    };
                                    let src_lres = if eff_src_shard == self_shard {
                                        self.lookup_dentry(lreq).await
                                    } else {
                                        self.call_remote_shard::<_, LookupDentryResp>(
                                            eff_src_shard,
                                            RpcOpCode::NsLookupDentry,
                                            false,
                                            &lreq,
                                        )
                                        .await
                                    };
                                    match src_lres {
                                        Ok(resp)
                                            if resp.attr.as_ref().is_some_and(|a| {
                                                a.inode_id == intent.moved_inode
                                            }) =>
                                        {
                                            // Finish interrupted post-RemoveSrc compensation:
                                            // source was re-attached while `b"NR/" == [1u8]`.
                                            let revert_res = if let Some(exp) = sweep_lock_exp_ms {
                                                self.revert_cyclic_rename_dst_locked(
                                                    intent.intent_id,
                                                    intent.dst_parent,
                                                    &intent.dst_name,
                                                    intent.moved_inode,
                                                    exp,
                                                )
                                                .await
                                            } else {
                                                self.revert_cyclic_rename_dst(
                                                    intent.dst_parent,
                                                    &intent.dst_name,
                                                    intent.moved_inode,
                                                )
                                                .await
                                            };
                                            if revert_res.is_err() {
                                                continue;
                                            }
                                            if self
                                                .propose_internal(NamespaceCmd::ClearRenameIntent {
                                                    intent_id: intent.intent_id,
                                                    stage_parent_update_outbox: false,
                                                })
                                                .await
                                                .is_ok()
                                            {
                                                let mut all_locks = intent.locked_dirs;
                                                all_locks
                                                    .extend(sweep_acquired_locks.iter().copied());
                                                all_locks.sort_by_key(|ino| ino.as_raw());
                                                all_locks.dedup();
                                                if !all_locks.is_empty() {
                                                    self.release_dir_rename_locks(
                                                        intent.intent_id,
                                                        &all_locks,
                                                    )
                                                    .await;
                                                }
                                                swept += 1;
                                            }
                                            continue;
                                        }
                                        Ok(_) => {}
                                        Err(ZulufsError::EntryNotFound(ref msg))
                                            if !Self::is_shard_routing_not_found(msg) => {}
                                        Err(_) => continue,
                                    }
                                }
                                true
                            }
                            Err(ZulufsError::StaleHandle(_)) => {
                                if dst_still_matches {
                                    let Ok((src_already_removed, fenced_shard)) = self
                                        .abort_rename_src(
                                            intent.intent_id,
                                            intent.src_parent,
                                            &intent.src_name,
                                            intent.moved_inode,
                                            &[intent.src_partition_shard],
                                        )
                                        .await
                                    else {
                                        continue;
                                    };
                                    if !src_already_removed {
                                        match self
                                            .check_src_still_has_moved_on_fenced_shard(
                                                intent.src_parent,
                                                &intent.src_name,
                                                intent.moved_inode,
                                                intent.src_partition_shard,
                                                fenced_shard,
                                            )
                                            .await
                                        {
                                            Ok(SrcPresenceCheck::PresentOnFencedShard) => {
                                                if self
                                                    .revert_cyclic_rename_dst(
                                                        intent.dst_parent,
                                                        &intent.dst_name,
                                                        intent.moved_inode,
                                                    )
                                                    .await
                                                    .is_err()
                                                {
                                                    continue;
                                                }
                                            }
                                            Ok(SrcPresenceCheck::Absent) => {
                                                // `dst_still_matches` is true and `src` is gone: keep `b"M/"` durable.
                                                continue;
                                            }
                                            Ok(SrcPresenceCheck::ShardChanged) | Err(_) => continue,
                                        }
                                    } else {
                                        continue;
                                    }
                                }
                                if self
                                    .propose_internal(NamespaceCmd::ClearRenameIntent {
                                        intent_id: intent.intent_id,
                                        stage_parent_update_outbox: false,
                                    })
                                    .await
                                    .is_ok()
                                {
                                    let mut all_locks = intent.locked_dirs;
                                    all_locks.extend(sweep_acquired_locks.iter().copied());
                                    all_locks.sort_by_key(|ino| ino.as_raw());
                                    all_locks.dedup();
                                    if !all_locks.is_empty() {
                                        self.release_dir_rename_locks(intent.intent_id, &all_locks)
                                            .await;
                                    }
                                    swept += 1;
                                }
                                continue;
                            }
                            Err(_) => false,
                        }
                    } else {
                        true
                    };
                    can_clear &= rm_ok;
                }
                if can_clear {
                    let stage_parent_update = dst_ever_committed
                        && dst_still_matches
                        && intent.moved_file_type == FileType::Directory;
                    if self
                        .propose_internal(NamespaceCmd::ClearRenameIntent {
                            intent_id: intent.intent_id,
                            stage_parent_update_outbox: stage_parent_update,
                        })
                        .await
                        .is_ok()
                    {
                        staged_rename_parent_outbox |= stage_parent_update;
                        if intent.moved_file_type == FileType::Directory {
                            let mut combined_locks = intent.locked_dirs;
                            combined_locks.extend(sweep_acquired_locks.iter().copied());
                            combined_locks.sort_by_key(|ino| ino.as_raw());
                            combined_locks.dedup();
                            cleared_dir_intents.push((
                                intent.intent_id,
                                intent.moved_inode,
                                intent.dst_parent,
                                combined_locks,
                            ));
                        }
                        swept += 1;
                    }
                }
            }
        }
        if staged_rename_parent_outbox {
            self.flush_pending_outbox_best_effort().await;
        }
        if !cleared_dir_intents.is_empty() {
            let pending_parent_dirs: Option<HashSet<InodeId>> = self
                .kv
                .scan_prefix(self.cfs.state_cf, PREFIX_OUTBOX)
                .await
                .ok()
                .map(|rows| {
                    rows.into_iter()
                        .filter_map(|(_k, v)| schema::decode_persisted_outbox_item(&v).ok())
                        .filter_map(|item| match item.op {
                            zulufs_common::CrossShardOutboxOp::UpdateDirParent {
                                dir_ino, ..
                            } => Some(dir_ino),
                            _ => None,
                        })
                        .collect()
                });
            if let Some(pending_dirs) = pending_parent_dirs {
                for (intent_id, moved_ino, dst_parent, mut candidates) in cleared_dir_intents {
                    if pending_dirs.contains(&moved_ino) {
                        continue;
                    }
                    if moved_ino != InodeId::ROOT {
                        candidates.push(moved_ino);
                    }
                    let mut cursor = dst_parent;
                    for _ in 0..4096 {
                        if cursor == InodeId::ROOT {
                            break;
                        }
                        candidates.push(cursor);
                        let Ok(cdm) = self.fetch_dir_meta_any_shard(cursor).await else {
                            break;
                        };
                        if cdm.parent_ino == cursor {
                            break;
                        }
                        cursor = cdm.parent_ino;
                    }
                    candidates.sort_by_key(|ino| ino.as_raw());
                    candidates.dedup();
                    self.release_dir_rename_locks(intent_id, &candidates).await;
                }
            }
        }
        // Sweep expired cross-shard `TrashRestoreIntentRecord`s (`b"HI/"`):
        // probe & fence `b"HR/{trash_shard}{eff_id}"` on `intent.target_partition_shard` via
        // `AbortTrashRestore`: if `[1u8]` was already committed (`overwritten.is_some()`), roll
        // forward `CompleteCrossShardTrashRestore` (100% accurate even after post-restore
        // rename/unlink/split); otherwise `[2u8]` is durably persisted to fence delayed
        // `RestoreTrashDentry` packets before clearing `b"HI/{op_id}"` (`R5 Blocking 4`).
        for (_k, v) in self
            .kv
            .scan_prefix(self.cfs.state_cf, PREFIX_TRASH_RESTORE_INTENT)
            .await?
        {
            if let Ok(intent) = zulufs_common::decode_compact::<TrashRestoreIntentRecord>(&v)
                && now_ms >= intent.expires_at_ms
            {
                let abort_req = zulufs_common::CrossShardRenameCommitReq {
                    action: zulufs_common::CrossShardRenameAction::AbortTrashRestore {
                        trash_shard: self_shard,
                        op_id: intent.op_id,
                        intent_id: intent.intent_id,
                        parent: intent.original_parent,
                        name: intent.original_name.clone(),
                        expected_inode: intent.inode_id,
                        expected_file_type: intent.file_type,
                    },
                };
                let abort_res = if intent.target_partition_shard == self_shard {
                    self.cross_shard_rename_commit(abort_req).await
                } else {
                    self.call_remote_shard::<_, zulufs_common::CrossShardRenameCommitResp>(
                        intent.target_partition_shard,
                        RpcOpCode::NsCrossShardRenameCommit,
                        true,
                        &abort_req,
                    )
                    .await
                };
                match abort_res {
                    Ok(resp) if resp.overwritten.is_some() => {
                        let _ = self
                            .propose_internal(NamespaceCmd::CompleteCrossShardTrashRestore {
                                op_id: intent.op_id,
                            })
                            .await;
                        swept += 1;
                    }
                    Ok(_) => {
                        let _ = self
                            .propose_internal(NamespaceCmd::ClearTrashRestoreIntent {
                                op_id: intent.op_id,
                                expected_intent_id: Some(intent.intent_id),
                            })
                            .await;
                        swept += 1;
                    }
                    Err(_) => {
                        // Transient transport / leader-election / routing error: retain `b"HI/"`.
                    }
                }
            }
        }
        // Sweep expired cross-shard `LinkIntentRecord`s (`b"ML/"`, `ADR-0013`):
        // probe/fence `b"NL/{intent_id}"` across all candidate destination shards via `AbortLink`;
        // if `InsertLink` already committed, simply clear `b"ML/"`, otherwise atomically stage
        // `RollbackIncrementNlink` into `b"U/"` and deliver it!
        let mut staged_link_rollbacks = false;
        for (_k, v) in self
            .kv
            .scan_prefix(self.cfs.state_cf, PREFIX_LINK_INTENT)
            .await?
        {
            if let Ok(intent) = zulufs_common::decode_compact::<LinkIntentRecord>(&v)
                && now_ms >= intent.expires_at_ms
            {
                let dst_h16 = dir_name_hash16(intent.new_name.as_bytes());
                let eff_dst_shard = self
                    .fetch_dir_meta_any_shard(intent.new_parent)
                    .await
                    .ok()
                    .and_then(|dm| dm.shard_for_hash16(dst_h16))
                    .unwrap_or(intent.dst_partition_shard);
                let mut shards_to_fence = intent.tried_dst_shards.clone();
                if !shards_to_fence.contains(&intent.dst_partition_shard) {
                    shards_to_fence.push(intent.dst_partition_shard);
                }
                if !shards_to_fence.contains(&eff_dst_shard) {
                    shards_to_fence.push(eff_dst_shard);
                }
                let mut already_committed = false;
                let mut all_fenced = true;
                let mut fenced_shards: Vec<zulufs_common::HomeShardId> = Vec::new();
                for dsh in shards_to_fence {
                    let abort_req = zulufs_common::CrossShardRenameCommitReq {
                        action: zulufs_common::CrossShardRenameAction::AbortLink {
                            intent_id: intent.intent_id,
                            dst_parent: intent.new_parent,
                            dst_name: intent.new_name.clone(),
                            expected_inode: intent.inode_id,
                        },
                    };
                    let res = if dsh == self_shard {
                        self.cross_shard_rename_commit(abort_req).await
                    } else {
                        self.call_remote_shard::<_, zulufs_common::CrossShardRenameCommitResp>(
                            dsh,
                            RpcOpCode::NsCrossShardRenameCommit,
                            true,
                            &abort_req,
                        )
                        .await
                    };
                    match res {
                        Ok(resp) if resp.overwritten.is_some() => {
                            already_committed = true;
                            break;
                        }
                        Ok(_) => {
                            fenced_shards.push(dsh);
                        }
                        Err(_) => {
                            all_fenced = false;
                        }
                    }
                }
                if already_committed {
                    let _ = self
                        .propose_internal(NamespaceCmd::ClearLinkIntent {
                            intent_id: intent.intent_id,
                            stage_rollback_outbox: false,
                            required_fenced_shards: None,
                        })
                        .await;
                    swept += 1;
                } else if all_fenced
                    && self
                        .propose_internal(NamespaceCmd::ClearLinkIntent {
                            intent_id: intent.intent_id,
                            stage_rollback_outbox: true,
                            required_fenced_shards: Some(fenced_shards),
                        })
                        .await
                        .is_ok()
                {
                    staged_link_rollbacks = true;
                    swept += 1;
                }
            }
        }
        if staged_link_rollbacks {
            self.flush_pending_outbox_best_effort().await;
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
        // Check `O(1)` timestamp-ordered trash index head (`0` KV prefix scans on steady-state ticks!).
        if self
            .fsm
            .earliest_trash_expiry_ms()
            .is_some_and(|earliest_ms| now_ms >= earliest_ms)
            && let Ok(resp) = self
                .purge_trash(zulufs_common::PurgeTrashReq { op_id: None })
                .await
        {
            swept += resp.purged as usize;
        }
        Ok(swept)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zulufs_kv::MemoryEngine;

    #[test]
    fn quota_trash_scan_page_budget_avoids_starvation_and_bounds_prefetch() {
        for shards in [1usize, 2, 4, 16, 128, 256, 512] {
            let (per_shard_limit, max_scan_pages) =
                NamespaceService::<MemoryEngine>::quota_trash_scan_page_budget(shards, 8_192);
            assert!(
                max_scan_pages >= shards,
                "max_scan_pages={max_scan_pages} must visit all {shards} shards without starvation"
            );
            assert!(
                per_shard_limit <= zulufs_common::MAX_QUOTA_TRASH_PAGE_LIMIT,
                "per_shard_limit={per_shard_limit} exceeded MAX_QUOTA_TRASH_PAGE_LIMIT"
            );
            assert!(
                per_shard_limit.saturating_mul(shards) <= 8_192usize.max(16 * shards),
                "total prefetched items {} exceeded bound for {shards} shards",
                per_shard_limit * shards
            );
        }
    }
}
