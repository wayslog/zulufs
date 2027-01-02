//! Leader-following Meta RPC router, `ChainTable` epoch cache, and lazy permanent `AllocView` cache.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::watch;
use zulufs_common::{
    AllocView, ChainEntry, ChainEpoch, ChainId, ChainTable, ChunkId, ChunkVersion, DirMeta,
    GetAllocViewReq, GetAllocViewResp, GetChainTableReq, GetChainTableResp, GetChunkRoutingReq,
    GetChunkRoutingResp, GetDirMetaReq, GetDirMetaResp, HomeShardId, InodeAttr, InodeId,
    InodeTruncateFence, PlacementGetShardMapResp, Result, RpcOpCode, WIRE_FLAG_MUTATING,
    WireFrameHeader, WireRpcError, ZulufsError, dir_name_hash16,
};
use zulufs_transport::{DualModeTransport, EndpointAddr};

use crate::hedged_reader::HedgedReader;

/// Default `Negative Dentry` TTL (`5 s`; set to `Duration::ZERO` to disable).
pub const DEFAULT_NEGATIVE_DENTRY_TTL: Duration = Duration::from_secs(5);
const MAX_NEGATIVE_DENTRY_ENTRIES: usize = 65_536;
const MAX_KNOWN_DIR_ENTRIES: usize = 32_768;

#[derive(Debug, Clone, Copy)]
struct NegativeDentryEntry {
    shard: HomeShardId,
    dir_partition_epoch: u64,
    expires_at: Instant,
    seq: u64,
}

struct NegativeDentryState {
    ttl: Duration,
    dir_epoch_floors: HashMap<InodeId, u64>,
    shard_epochs: HashMap<(InodeId, HomeShardId), u64>,
    entries: HashMap<(InodeId, String), NegativeDentryEntry>,
    fifo: VecDeque<((InodeId, String), u64)>,
    next_seq: u64,
    known_dirs: HashMap<(InodeId, String), InodeId>,
}

impl NegativeDentryState {
    fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            dir_epoch_floors: HashMap::new(),
            shard_epochs: HashMap::new(),
            entries: HashMap::new(),
            fifo: VecDeque::new(),
            next_seq: 1,
            known_dirs: HashMap::new(),
        }
    }

    fn current_shard_epoch(&self, parent: InodeId, shard: HomeShardId) -> u64 {
        let floor = self.dir_epoch_floors.get(&parent).copied().unwrap_or(1);
        self.shard_epochs
            .get(&(parent, shard))
            .copied()
            .unwrap_or(floor)
            .max(floor)
    }

    fn observe_shard_epoch(&mut self, parent: InodeId, shard: HomeShardId, epoch: u64) {
        if epoch == 0 {
            return;
        }
        let prev = self.current_shard_epoch(parent, shard);
        self.shard_epochs
            .entry((parent, shard))
            .and_modify(|e| *e = (*e).max(epoch))
            .or_insert(epoch.max(prev));
        if epoch > prev {
            self.entries.retain(|(p, _), ent| {
                !(*p == parent && ent.shard == shard && ent.dir_partition_epoch < epoch)
            });
        }
    }

    fn observe_dir_epoch_all_shards(&mut self, parent: InodeId, epoch: u64) {
        if epoch == 0 {
            return;
        }
        let floor = self.dir_epoch_floors.entry(parent).or_insert(1);
        if epoch > *floor {
            *floor = epoch;
        }
        for ((p, _sh), ep) in &mut self.shard_epochs {
            if *p == parent && *ep < epoch {
                *ep = epoch;
            }
        }
        self.entries
            .retain(|(p, _), ent| *p != parent || ent.dir_partition_epoch >= epoch);
    }

    fn check_negative(
        &mut self,
        parent: InodeId,
        name: &str,
        expected_shard: Option<HomeShardId>,
    ) -> bool {
        if self.ttl.is_zero() {
            return false;
        }
        let Some(exp_sh) = expected_shard else {
            return false;
        };
        let key = (parent, name.to_owned());
        if let Some(&ent) = self.entries.get(&key) {
            let cur_epoch = self.current_shard_epoch(parent, ent.shard);
            if exp_sh == ent.shard
                && Instant::now() < ent.expires_at
                && ent.dir_partition_epoch == cur_epoch
            {
                return true;
            }
            self.entries.remove(&key);
        }
        false
    }

    fn evict_unowned_shards(&mut self, parent: InodeId, active_shards: &[HomeShardId]) {
        self.entries
            .retain(|(p, _), ent| *p != parent || active_shards.contains(&ent.shard));
    }

    fn insert_negative(&mut self, parent: InodeId, shard: HomeShardId, name: &str, epoch: u64) {
        if self.ttl.is_zero() {
            return;
        }
        let eff_epoch = epoch.max(1);
        self.observe_shard_epoch(parent, shard, eff_epoch);
        if eff_epoch < self.current_shard_epoch(parent, shard) {
            return;
        }
        let now = Instant::now();
        if self.entries.len() >= MAX_NEGATIVE_DENTRY_ENTRIES {
            self.entries.retain(|_, e| e.expires_at > now);
            while self.entries.len() >= MAX_NEGATIVE_DENTRY_ENTRIES {
                let Some((k, seq)) = self.fifo.pop_front() else {
                    break;
                };
                if self.entries.get(&k).is_some_and(|e| e.seq == seq) {
                    self.entries.remove(&k);
                }
            }
        }
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1).max(1);
        let key = (parent, name.to_owned());
        self.entries.insert(
            key.clone(),
            NegativeDentryEntry {
                shard,
                dir_partition_epoch: eff_epoch,
                expires_at: now + self.ttl,
                seq,
            },
        );
        self.fifo.push_back((key, seq));
        let compact_threshold = self.entries.len().max(512) * 2;
        if self.fifo.len() > compact_threshold {
            let entries = &self.entries;
            self.fifo
                .retain(|(k, s)| entries.get(k).is_some_and(|e| e.seq == *s));
        }
    }

    fn invalidate_name(&mut self, parent: InodeId, name: &str) {
        self.entries.remove(&(parent, name.to_owned()));
    }

    fn purge_dir(&mut self, dir_ino: InodeId) {
        self.entries.retain(|(p, _), _| *p != dir_ino);
        self.dir_epoch_floors.remove(&dir_ino);
        self.shard_epochs.retain(|(p, _), _| *p != dir_ino);
    }
}

/// Snapshot metrics for `Negative Dentry` caching (`import torch` ENOENT storm reduction).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NegativeDentryStats {
    pub lookup_meta_rpcs: u64,
    pub negative_dentry_hits: u64,
    pub cached_entries: usize,
}

struct RouterState {
    meta_endpoints: Vec<EndpointAddr>,
    placement_leader: Option<EndpointAddr>,
    namespace_leaders: HashMap<HomeShardId, EndpointAddr>,
    shard_routes: BTreeMap<HomeShardId, Vec<EndpointAddr>>,
    dir_partition_cache: HashMap<InodeId, DirMeta>,
    chain_table: ChainTable,
    chain_table_arc: Arc<ChainTable>,
    active_alloc_view_id: u32,
    /// Content-immutable `AllocView` cache keyed by `alloc_view_id` (permanent once loaded).
    alloc_views: HashMap<u32, Arc<AllocView>>,
    /// Cached sparse `ChunkStripe` overrides (`ChunkId -> ChainId`).
    chunk_overrides: HashMap<ChunkId, ChainId>,
}

type LookupFlightOutcome = std::result::Result<InodeAttr, WireRpcError>;
type LookupFlightMap =
    HashMap<(InodeId, String), (u64, watch::Receiver<Option<LookupFlightOutcome>>)>;

/// Decision returned by [`RouterCache::begin_lookup_singleflight`].
pub enum LookupFlightDecision {
    Leader(LookupFlightGuard),
    Follower(watch::Receiver<Option<LookupFlightOutcome>>),
}

/// RAII singleflight leader guard ensuring waiters are ALWAYS unblocked even on cancellation.
pub struct LookupFlightGuard {
    key: (InodeId, String),
    flight_id: u64,
    map: Arc<Mutex<LookupFlightMap>>,
    tx: Option<watch::Sender<Option<LookupFlightOutcome>>>,
}

impl LookupFlightGuard {
    pub fn finish(mut self, outcome: LookupFlightOutcome) {
        let mut map = self.map.lock();
        if map
            .get(&self.key)
            .is_some_and(|(id, _)| *id == self.flight_id)
        {
            map.remove(&self.key);
        }
        drop(map);
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(outcome));
        }
    }
}

impl Drop for LookupFlightGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            let mut map = self.map.lock();
            if map
                .get(&self.key)
                .is_some_and(|(id, _)| *id == self.flight_id)
            {
                map.remove(&self.key);
            }
            drop(map);
            let _ = tx.send(None);
        }
    }
}

/// Thread-safe topology, leader, `AllocView`, `NegativeDentry`, and `HedgedReader` cache.
pub struct RouterCache {
    transport: Arc<DualModeTransport>,
    hedged_reader: Arc<HedgedReader>,
    state: RwLock<RouterState>,
    neg_dentry: Mutex<NegativeDentryState>,
    in_flight_lookups: Arc<Mutex<LookupFlightMap>>,
    next_flight_id: AtomicU64,
    /// Monotonic local namespace mutation sequence closing `lookup` vs `create` TOCTOU (`P1-5`).
    mutation_seq: AtomicU64,
    lookup_meta_rpcs: AtomicU64,
    negative_dentry_hits: AtomicU64,
}

impl RouterCache {
    pub fn new(transport: Arc<DualModeTransport>, meta_endpoints: Vec<EndpointAddr>) -> Arc<Self> {
        Self::with_negative_dentry_ttl(transport, meta_endpoints, DEFAULT_NEGATIVE_DENTRY_TTL)
    }

    pub fn with_negative_dentry_ttl(
        transport: Arc<DualModeTransport>,
        meta_endpoints: Vec<EndpointAddr>,
        negative_dentry_ttl: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            transport,
            hedged_reader: HedgedReader::with_defaults(),
            state: RwLock::new(RouterState {
                meta_endpoints,
                placement_leader: None,
                namespace_leaders: HashMap::new(),
                shard_routes: BTreeMap::new(),
                dir_partition_cache: HashMap::new(),
                chain_table: ChainTable::default(),
                chain_table_arc: Arc::new(ChainTable::default()),
                active_alloc_view_id: 1,
                alloc_views: HashMap::new(),
                chunk_overrides: HashMap::new(),
            }),
            neg_dentry: Mutex::new(NegativeDentryState::new(negative_dentry_ttl)),
            in_flight_lookups: Arc::new(Mutex::new(HashMap::new())),
            next_flight_id: AtomicU64::new(1),
            mutation_seq: AtomicU64::new(1),
            lookup_meta_rpcs: AtomicU64::new(0),
            negative_dentry_hits: AtomicU64::new(0),
        })
    }

    #[inline]
    pub fn mutation_seq(&self) -> u64 {
        self.mutation_seq.load(Ordering::Acquire)
    }

    #[inline]
    pub fn bump_mutation_seq(&self) -> u64 {
        self.mutation_seq.fetch_add(1, Ordering::AcqRel) + 1
    }

    pub fn check_negative_dentry(&self, parent: InodeId, name: &str) -> bool {
        let expected_shard = self
            .state
            .read()
            .dir_partition_cache
            .get(&parent)
            .and_then(|dm| dm.shard_for_hash16(dir_name_hash16(name.as_bytes())));
        let hit = self
            .neg_dentry
            .lock()
            .check_negative(parent, name, expected_shard);
        if hit {
            self.negative_dentry_hits.fetch_add(1, Ordering::Relaxed);
        }
        hit
    }

    /// Returns `true` if `dir_partition_cache` currently holds [`DirMeta`] for `parent` AND a
    /// negative dentry candidate exists when `DirMeta` is absent (so `lookup` can refresh `DirMeta`
    /// without burning a `NsLookupDentry` RPC on untouched sibling shards).
    pub fn needs_dir_meta_for_negative_candidate(&self, parent: InodeId, name: &str) -> bool {
        if self.state.read().dir_partition_cache.contains_key(&parent) {
            return false;
        }
        let neg = self.neg_dentry.lock();
        !neg.ttl.is_zero() && neg.entries.contains_key(&(parent, name.to_owned()))
    }

    pub fn record_lookup_meta_rpc(&self) {
        self.lookup_meta_rpcs.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_negative_dentry_hit(&self) {
        self.negative_dentry_hits.fetch_add(1, Ordering::Relaxed);
    }

    /// Joins or leads a per-`(parent, name)` singleflight lookup so simultaneous cold
    /// `import torch` workers coalesce into a single Meta RPC instead of a thundering herd.
    pub fn begin_lookup_singleflight(&self, parent: InodeId, name: &str) -> LookupFlightDecision {
        let key = (parent, name.to_owned());
        let mut map = self.in_flight_lookups.lock();
        if let Some((_, rx)) = map.get(&key) {
            return LookupFlightDecision::Follower(rx.clone());
        }
        let flight_id = self.next_flight_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = watch::channel(None);
        map.insert(key.clone(), (flight_id, rx));
        LookupFlightDecision::Leader(LookupFlightGuard {
            key,
            flight_id,
            map: Arc::clone(&self.in_flight_lookups),
            tx: Some(tx),
        })
    }

    /// Raises the observed `dir_partition_epoch` floor across all shards of `parent`.
    pub fn observe_dir_partition_epoch(&self, parent: InodeId, epoch: u64) {
        self.neg_dentry
            .lock()
            .observe_dir_epoch_all_shards(parent, epoch);
        if epoch > 0 {
            let mut st = self.state.write();
            if st
                .dir_partition_cache
                .get(&parent)
                .is_some_and(|dm| dm.max_partition_epoch() < epoch)
            {
                st.dir_partition_cache.remove(&parent);
            }
        }
    }

    /// Raises the observed `dir_partition_epoch` for a specific `(parent, shard)` partition owner
    /// without invalidating lower-epoch sibling partitions on `K >= 3` unbalanced split trees.
    pub fn observe_shard_dir_partition_epoch(
        &self,
        parent: InodeId,
        shard: HomeShardId,
        epoch: u64,
    ) {
        self.neg_dentry
            .lock()
            .observe_shard_epoch(parent, shard, epoch);
        if epoch > 0 {
            let mut st = self.state.write();
            let stale_cached = st
                .dir_partition_cache
                .get(&parent)
                .is_some_and(|dm| dm.shard_max_partition_epoch(shard) < epoch);
            if stale_cached {
                st.dir_partition_cache.remove(&parent);
            }
        }
    }

    /// Returns `true` when `dir_partition_cache` lacks `dir_ino` or has a global max epoch `< observed_max_epoch`.
    pub fn needs_dir_meta_refresh(&self, dir_ino: InodeId, observed_max_epoch: u64) -> bool {
        if observed_max_epoch == 0 {
            return false;
        }
        self.state
            .read()
            .dir_partition_cache
            .get(&dir_ino)
            .is_none_or(|dm| dm.max_partition_epoch() < observed_max_epoch)
    }

    /// Inserts a negative dentry ONLY if `mutation_seq` has not changed since before `NsLookupDentry`.
    pub fn record_negative_dentry_if_unchanged(
        &self,
        parent: InodeId,
        shard: HomeShardId,
        name: &str,
        dir_partition_epoch: u64,
        pre_mutation_seq: u64,
    ) {
        let mut neg = self.neg_dentry.lock();
        neg.observe_shard_epoch(parent, shard, dir_partition_epoch);
        if self.mutation_seq.load(Ordering::Acquire) == pre_mutation_seq {
            neg.insert_negative(parent, shard, name, dir_partition_epoch);
        }
    }

    pub fn invalidate_negative_name(&self, parent: InodeId, name: &str) {
        let mut neg = self.neg_dentry.lock();
        self.mutation_seq.fetch_add(1, Ordering::AcqRel);
        neg.invalidate_name(parent, name);
        // Detach any pre-mutation in-flight singleflight lookup so post-create callers never
        // coalesce onto a stale pre-create ENOENT!
        self.in_flight_lookups
            .lock()
            .remove(&(parent, name.to_owned()));
    }

    pub fn purge_negative_dir(&self, dir_ino: InodeId) {
        let mut neg = self.neg_dentry.lock();
        self.mutation_seq.fetch_add(1, Ordering::AcqRel);
        neg.purge_dir(dir_ino);
        self.in_flight_lookups
            .lock()
            .retain(|(p, _), _| *p != dir_ino);
    }

    pub fn record_known_dir(&self, parent: InodeId, name: &str, dir_ino: InodeId) {
        let mut neg = self.neg_dentry.lock();
        if neg.known_dirs.len() >= MAX_KNOWN_DIR_ENTRIES {
            neg.known_dirs.clear();
        }
        neg.known_dirs.insert((parent, name.to_owned()), dir_ino);
    }

    pub fn take_known_dir(&self, parent: InodeId, name: &str) -> Option<InodeId> {
        self.neg_dentry
            .lock()
            .known_dirs
            .remove(&(parent, name.to_owned()))
    }

    pub fn negative_dentry_stats(&self) -> NegativeDentryStats {
        let cached_entries = self.neg_dentry.lock().entries.len();
        NegativeDentryStats {
            lookup_meta_rpcs: self.lookup_meta_rpcs.load(Ordering::Relaxed),
            negative_dentry_hits: self.negative_dentry_hits.load(Ordering::Relaxed),
            cached_entries,
        }
    }

    pub fn transport(&self) -> &Arc<DualModeTransport> {
        &self.transport
    }

    pub fn hedged_reader(&self) -> &Arc<HedgedReader> {
        &self.hedged_reader
    }

    pub fn active_alloc_view_id(&self) -> u32 {
        self.state.read().active_alloc_view_id
    }

    pub fn chain_table(&self) -> ChainTable {
        self.state.read().chain_table.clone()
    }

    pub fn record_override_local(&self, chunk_id: ChunkId, chain_id: ChainId) {
        self.state
            .write()
            .chunk_overrides
            .insert(chunk_id, chain_id);
    }

    /// Calls a `PlacementGroup` (`is_placement = true`) or default `NamespaceGroup(HomeShardId(0))`
    /// (`false`) RPC, automatically following `NotLeader` hints and surviving transient failovers.
    pub async fn call_meta<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        is_placement: bool,
        op: RpcOpCode,
        mutating: bool,
        req: &Req,
    ) -> Result<Resp> {
        if is_placement {
            self.call_meta_inner(None, op, mutating, None, req).await
        } else {
            self.call_meta_shard(HomeShardId(0), op, mutating, req)
                .await
        }
    }

    /// Calls a `PlacementGroup` or `NamespaceGroup` RPC signed with a v2 nonce-bound
    /// `HMAC-SHA256` control-plane authentication envelope (reusing one nonce across `NotLeader`
    /// redirect retries for at-most-once execution).
    pub async fn call_meta_authenticated<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        is_placement: bool,
        op: RpcOpCode,
        mutating: bool,
        role: zulufs_common::ControlAuthRole,
        secret: &[u8; 32],
        req: &Req,
    ) -> Result<Resp> {
        let target_shard = (!is_placement).then_some(HomeShardId(0));
        self.call_meta_inner(target_shard, op, mutating, Some((role, secret)), req)
            .await
    }

    /// Calls a `NamespaceGroup` RPC routed explicitly to `shard` via `WireFrameHeader::with_target_shard`
    /// and `PlacementGroup`'s `shard_routes`, refreshing the shard map when `shard` is not yet cached
    /// or if a cached endpoint no longer hosts `shard`.
    pub async fn call_meta_shard<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        shard: HomeShardId,
        op: RpcOpCode,
        mutating: bool,
        req: &Req,
    ) -> Result<Resp> {
        let missing_non_zero_route = shard != HomeShardId(0) && {
            let st = self.state.read();
            !st.shard_routes.contains_key(&shard)
        };
        if missing_non_zero_route {
            let _ = self.refresh_shard_map().await;
        }
        match self
            .call_meta_inner(Some(shard), op, mutating, None, req)
            .await
        {
            Ok(resp) => Ok(resp),
            Err(ZulufsError::EntryNotFound(msg)) if msg.contains("is not hosted on this") => {
                let _ = self.refresh_shard_map().await;
                self.call_meta_inner(Some(shard), op, mutating, None, req)
                    .await
            }
            Err(err @ ZulufsError::TransportClosed(_)) => {
                let prev_routes = self.state.read().shard_routes.get(&shard).cloned();
                if let Ok(fresh) = self.refresh_shard_map().await
                    && fresh.get(&shard) != prev_routes.as_ref()
                    && fresh.contains_key(&shard)
                {
                    return self
                        .call_meta_inner(Some(shard), op, mutating, None, req)
                        .await;
                }
                Err(err)
            }
            Err(other) => Err(other),
        }
    }

    /// Calls a shard-routed `NamespaceGroup` RPC signed with a v2 nonce-bound `HMAC-SHA256`
    /// control-plane authentication envelope (reusing one nonce across redirect retries).
    pub async fn call_meta_shard_authenticated<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        shard: HomeShardId,
        op: RpcOpCode,
        mutating: bool,
        role: zulufs_common::ControlAuthRole,
        secret: &[u8; 32],
        req: &Req,
    ) -> Result<Resp> {
        let missing_non_zero_route = shard != HomeShardId(0) && {
            let st = self.state.read();
            !st.shard_routes.contains_key(&shard)
        };
        if missing_non_zero_route {
            let _ = self.refresh_shard_map().await;
        }
        match self
            .call_meta_inner(Some(shard), op, mutating, Some((role, secret)), req)
            .await
        {
            Ok(resp) => Ok(resp),
            Err(ZulufsError::EntryNotFound(msg)) if msg.contains("is not hosted on this") => {
                let _ = self.refresh_shard_map().await;
                self.call_meta_inner(Some(shard), op, mutating, Some((role, secret)), req)
                    .await
            }
            Err(err @ ZulufsError::TransportClosed(_)) => {
                let prev_routes = self.state.read().shard_routes.get(&shard).cloned();
                if let Ok(fresh) = self.refresh_shard_map().await
                    && fresh.get(&shard) != prev_routes.as_ref()
                    && fresh.contains_key(&shard)
                {
                    return self
                        .call_meta_inner(Some(shard), op, mutating, Some((role, secret)), req)
                        .await;
                }
                Err(err)
            }
            Err(other) => Err(other),
        }
    }

    async fn call_meta_inner<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        target_shard: Option<HomeShardId>,
        op: RpcOpCode,
        mutating: bool,
        auth: Option<(zulufs_common::ControlAuthRole, &[u8; 32])>,
        req: &Req,
    ) -> Result<Resp> {
        let inner_payload = zulufs_common::encode_compact_bytes(req)?;
        let req_id = self.transport.tcp().next_request_id();
        let mut flags = if mutating { WIRE_FLAG_MUTATING } else { 0 };
        let nonce = auth.map(|_| zulufs_common::random_auth_nonce());
        if auth.is_some() {
            flags |= zulufs_common::WIRE_FLAG_HAS_AUTH_ENVELOPE;
        }
        let is_placement = target_shard.is_none();
        let allow_unconfigured_placement_discovery = is_placement
            && auth.is_none()
            && !mutating
            && matches!(
                op,
                RpcOpCode::PlacementGetShardMap
                    | RpcOpCode::PlacementGetChainTable
                    | RpcOpCode::PlacementGetAllocView
            );

        let mut last_err: Option<ZulufsError> = None;
        let mut followed_redirects: Vec<EndpointAddr> = Vec::new();
        for attempt in 0..35u64 {
            let candidates = {
                let st = self.state.read();
                let mut list = Vec::new();
                let mut has_shard_route = false;
                if let Some(sh) = target_shard {
                    if let Some(c) = st.namespace_leaders.get(&sh) {
                        list.push(c.clone());
                    }
                    if let Some(eps) = st.shard_routes.get(&sh)
                        && !eps.is_empty()
                    {
                        has_shard_route = true;
                        for ep in eps {
                            if !list.contains(ep) {
                                list.push(ep.clone());
                            }
                        }
                    }
                } else if let Some(c) = st.placement_leader.clone()
                    && (auth.is_none() || st.meta_endpoints.contains(&c))
                {
                    list.push(c);
                }
                if !has_shard_route {
                    for ep in &st.meta_endpoints {
                        if !list.contains(ep) {
                            list.push(ep.clone());
                        }
                    }
                }
                list
            };

            let mut retry_immediately = false;
            let mut saw_not_hosted = false;
            let mut saw_hosting_not_leader = false;
            let mut unconfigured_discovery_hint: Option<EndpointAddr> = None;
            let mut tried_in_round: Vec<EndpointAddr> = Vec::with_capacity(candidates.len());
            for ep in candidates {
                tried_in_round.push(ep.clone());
                let mut hdr = WireFrameHeader::new(
                    op as u16,
                    flags,
                    req_id,
                    ChainEpoch(0),
                    ChunkVersion::ZERO,
                    0,
                    0,
                );
                if let Some(sh) = target_shard {
                    hdr = hdr.with_target_shard(sh);
                }
                let hdr_ctx = hdr.auth_context();
                let payload = match (auth, nonce) {
                    (Some((role, secret)), Some(n)) => {
                        Bytes::from(zulufs_common::seal_authenticated_payload_with_nonce(
                            role,
                            secret,
                            op as u16,
                            hdr_ctx,
                            zulufs_common::current_wall_ms(),
                            n,
                            &inner_payload,
                        ))
                    }
                    _ => inner_payload.clone(),
                };
                match self.transport.call_rpc(&ep, hdr, payload).await {
                    Ok(bytes) => {
                        let body = match (auth, nonce) {
                            (Some((role, secret)), Some(n)) => {
                                let (_responder_id, verified) =
                                    zulufs_common::open_authenticated_admin_response(
                                        &bytes, secret, role, op as u16, hdr_ctx, &n,
                                    )?;
                                verified
                            }
                            _ => bytes.as_ref(),
                        };
                        let decoded: Resp = zulufs_common::decode_compact_or_empty_unit(body)?;
                        {
                            let mut st = self.state.write();
                            if let Some(sh) = target_shard {
                                st.namespace_leaders.insert(sh, ep);
                            } else {
                                st.placement_leader = Some(ep);
                            }
                        }
                        return Ok(decoded);
                    }
                    Err(ZulufsError::NotLeader {
                        leader_addr: Some(addr),
                        ..
                    }) => {
                        saw_hosting_not_leader = true;
                        let lep = EndpointAddr::from(addr.as_str());
                        let is_self_redirect = lep == ep;
                        let moved = !is_self_redirect;
                        let already_tried = is_self_redirect || tried_in_round.contains(&lep);
                        let is_known_endpoint = if moved {
                            let mut st = self.state.write();
                            if let Some(sh) = target_shard {
                                let allowed = st.meta_endpoints.contains(&lep)
                                    || st
                                        .shard_routes
                                        .get(&sh)
                                        .is_some_and(|eps| eps.contains(&lep));
                                if allowed && !already_tried {
                                    st.namespace_leaders.insert(sh, lep.clone());
                                } else if already_tried
                                    && (st.namespace_leaders.get(&sh) == Some(&ep)
                                        || st.namespace_leaders.get(&sh) == Some(&lep))
                                {
                                    st.namespace_leaders.remove(&sh);
                                }
                                allowed
                            } else {
                                let allowed = st.meta_endpoints.contains(&lep);
                                if allowed && !already_tried {
                                    st.placement_leader = Some(lep.clone());
                                } else if already_tried
                                    && (st.placement_leader.as_ref() == Some(&ep)
                                        || st.placement_leader.as_ref() == Some(&lep))
                                {
                                    st.placement_leader = None;
                                }
                                allowed
                            }
                        } else {
                            let mut st = self.state.write();
                            if let Some(sh) = target_shard {
                                if st.namespace_leaders.get(&sh) == Some(&ep) {
                                    st.namespace_leaders.remove(&sh);
                                }
                            } else if st.placement_leader.as_ref() == Some(&ep) {
                                st.placement_leader = None;
                            }
                            false
                        };
                        let nl = ZulufsError::NotLeader {
                            group_id: if is_placement {
                                0
                            } else {
                                target_shard.map_or(1, |s| u32::from(s.0) + 1)
                            },
                            leader_id: None,
                            leader_addr: (!is_self_redirect).then_some(addr),
                        };
                        if is_known_endpoint && !already_tried && !followed_redirects.contains(&lep)
                        {
                            followed_redirects.push(lep);
                            retry_immediately = true;
                            last_err = Some(nl);
                            break;
                        } else {
                            if !is_known_endpoint
                                && allow_unconfigured_placement_discovery
                                && !already_tried
                                && !followed_redirects.contains(&lep)
                                && unconfigured_discovery_hint.is_none()
                            {
                                unconfigured_discovery_hint = Some(lep);
                            }
                            last_err.get_or_insert(nl);
                        }
                    }
                    Err(e @ ZulufsError::NotLeader { .. }) => {
                        {
                            let mut st = self.state.write();
                            if let Some(sh) = target_shard {
                                if st.namespace_leaders.get(&sh) == Some(&ep) {
                                    st.namespace_leaders.remove(&sh);
                                }
                            } else if st.placement_leader.as_ref() == Some(&ep) {
                                st.placement_leader = None;
                            }
                        }
                        saw_hosting_not_leader = true;
                        last_err = Some(e);
                    }
                    Err(e @ ZulufsError::TransportClosed(_)) => {
                        {
                            let mut st = self.state.write();
                            if let Some(sh) = target_shard {
                                if st.namespace_leaders.get(&sh) == Some(&ep) {
                                    st.namespace_leaders.remove(&sh);
                                }
                            } else if st.placement_leader.as_ref() == Some(&ep) {
                                st.placement_leader = None;
                            }
                        }
                        // Never overwrite an authoritative `"is not hosted on this MetaServer"`
                        // error with a trailing dead seed's `TransportClosed` when no candidate
                        // in this round actually hosted `target_shard`!
                        if !(saw_not_hosted && !saw_hosting_not_leader) {
                            last_err = Some(e);
                        }
                    }
                    Err(ZulufsError::EntryNotFound(msg))
                        if target_shard.is_some() && msg.contains("is not hosted on this") =>
                    {
                        saw_not_hosted = true;
                        if let Some(sh) = target_shard {
                            self.state.write().namespace_leaders.remove(&sh);
                        }
                        last_err = Some(ZulufsError::EntryNotFound(msg));
                    }
                    Err(other) => return Err(other),
                }
            }
            if !retry_immediately
                && let Some(hint_ep) = unconfigured_discovery_hint
                && !followed_redirects.contains(&hint_ep)
            {
                followed_redirects.push(hint_ep.clone());
                let hdr = WireFrameHeader::new(
                    op as u16,
                    flags,
                    self.transport.tcp().next_request_id(),
                    ChainEpoch(0),
                    ChunkVersion::ZERO,
                    0,
                    0,
                );
                match self
                    .transport
                    .call_rpc(&hint_ep, hdr, inner_payload.clone())
                    .await
                {
                    Ok(bytes) => {
                        match zulufs_common::decode_compact_or_empty_unit::<Resp>(bytes.as_ref()) {
                            Ok(decoded) => {
                                self.state.write().placement_leader = Some(hint_ep);
                                return Ok(decoded);
                            }
                            Err(e) => {
                                last_err = Some(e);
                            }
                        }
                    }
                    Err(e) => {
                        last_err = Some(e);
                    }
                }
            }
            if saw_not_hosted && !saw_hosting_not_leader {
                break;
            }
            if !retry_immediately {
                let backoff_ms = (40 + attempt * 10).min(100);
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
        }
        Err(last_err
            .unwrap_or_else(|| ZulufsError::TransportClosed("no meta endpoints configured".into())))
    }

    /// Applies an authoritative `PlacementGetShardMapResp` to the cached shard route map.
    pub fn apply_shard_map(
        &self,
        resp: PlacementGetShardMapResp,
    ) -> BTreeMap<HomeShardId, Vec<EndpointAddr>> {
        let mut routes: BTreeMap<HomeShardId, Vec<EndpointAddr>> = BTreeMap::new();
        for (sh, eps) in resp.shard_routes {
            routes.insert(
                sh,
                eps.into_iter()
                    .map(|s| EndpointAddr::from(s.as_str()))
                    .collect(),
            );
        }
        self.state.write().shard_routes = routes.clone();
        routes
    }

    /// Refreshes the Multi-Raft `HomeShardId -> Vec<EndpointAddr>` route map from `PlacementGroup`.
    pub async fn refresh_shard_map(&self) -> Result<BTreeMap<HomeShardId, Vec<EndpointAddr>>> {
        let resp: PlacementGetShardMapResp = self
            .call_meta_inner(None, RpcOpCode::PlacementGetShardMap, false, None, &())
            .await?;
        Ok(self.apply_shard_map(resp))
    }

    /// Returns cached or freshly fetched [`DirMeta`] for `dir_ino` from `dir_ino.home_shard()`.
    pub async fn get_or_fetch_dir_meta(
        &self,
        dir_ino: InodeId,
        force_refresh: bool,
    ) -> Result<DirMeta> {
        if !force_refresh
            && let Some(cached) = self.state.read().dir_partition_cache.get(&dir_ino).cloned()
        {
            return Ok(cached);
        }
        let req = GetDirMetaReq { dir_ino };
        let resp: GetDirMetaResp = match self
            .call_meta_shard::<_, GetDirMetaResp>(
                dir_ino.home_shard(),
                RpcOpCode::NsGetDirMetaV2,
                false,
                &req,
            )
            .await
        {
            Ok(r) => r,
            Err(ZulufsError::UnsupportedOperation(_)) => {
                let v1: zulufs_common::GetDirMetaV1Resp = self
                    .call_meta_shard(dir_ino.home_shard(), RpcOpCode::NsGetDirMeta, false, &req)
                    .await?;
                GetDirMetaResp {
                    dir_meta: v1.dir_meta.into(),
                    parent_gen: 0,
                }
            }
            Err(ZulufsError::InvalidArgument(ref msg))
                if msg.contains("unknown op_code")
                    || msg.contains("unsupported MetaServer RPC op_code") =>
            {
                let v1: zulufs_common::GetDirMetaV1Resp = self
                    .call_meta_shard(dir_ino.home_shard(), RpcOpCode::NsGetDirMeta, false, &req)
                    .await?;
                GetDirMetaResp {
                    dir_meta: v1.dir_meta.into(),
                    parent_gen: 0,
                }
            }
            Err(other) => return Err(other),
        };
        {
            let mut active_shards: Vec<HomeShardId> = Vec::new();
            for p in &resp.dir_meta.partitions {
                if !active_shards.contains(&p.owner_shard) {
                    active_shards.push(p.owner_shard);
                }
            }
            let mut neg = self.neg_dentry.lock();
            if active_shards.is_empty() {
                neg.observe_shard_epoch(dir_ino, dir_ino.home_shard(), 1);
            } else {
                for &sh in &active_shards {
                    let sh_ep = resp.dir_meta.shard_max_partition_epoch(sh);
                    neg.observe_shard_epoch(dir_ino, sh, sh_ep);
                }
                neg.evict_unowned_shards(dir_ino, &active_shards);
            }
        }
        let mut state = self.state.write();
        let should_replace = state
            .dir_partition_cache
            .get(&dir_ino)
            .is_none_or(|cur| cur.max_partition_epoch() <= resp.dir_meta.max_partition_epoch());
        if should_replace {
            state
                .dir_partition_cache
                .insert(dir_ino, resp.dir_meta.clone());
        }
        drop(state);
        Ok(resp.dir_meta)
    }

    /// Evicts cached [`DirMeta`] for `dir_ino` (e.g. after split or `StaleDirPartitionEpoch`).
    pub fn invalidate_dir_meta(&self, dir_ino: InodeId) {
        self.state.write().dir_partition_cache.remove(&dir_ino);
    }

    /// Resolves the authoritative partition `HomeShardId` owning `(parent, name)` (`xxh3` 16-bit hash).
    pub async fn resolve_dir_partition_shard(
        &self,
        parent: InodeId,
        name: &str,
        force_refresh: bool,
    ) -> Result<HomeShardId> {
        let dm = self.get_or_fetch_dir_meta(parent, force_refresh).await?;
        let h16 = dir_name_hash16(name.as_bytes());
        Ok(dm.shard_for_hash16(h16).unwrap_or(parent.home_shard()))
    }

    /// Refreshes the cached `ChainTable` and `active_alloc_view_id` from `PlacementGroup`.
    pub async fn refresh_chain_table(&self) -> Result<ChainTable> {
        let resp: GetChainTableResp = self
            .call_meta(
                true,
                RpcOpCode::PlacementGetChainTable,
                false,
                &GetChainTableReq { min_epoch: None },
            )
            .await?;
        let mut st = self.state.write();
        st.chain_table = resp.chain_table.clone();
        st.chain_table_arc = Arc::new(resp.chain_table.clone());
        if resp.active_alloc_view_id > 0 {
            st.active_alloc_view_id = resp.active_alloc_view_id;
        }
        Ok(resp.chain_table)
    }

    /// Zero-clone `Arc<ChainTable>` snapshot for `< 10 µs` hot-path `ChunkKv` HRW routing (`ADR-0005`).
    #[inline]
    pub fn chain_table_arc(&self) -> Arc<ChainTable> {
        Arc::clone(&self.state.read().chain_table_arc)
    }

    /// Permanently caches immutable `AllocView` by `alloc_view_id` (fetching lazily once on miss).
    pub async fn get_or_fetch_alloc_view(&self, alloc_view_id: u32) -> Result<Arc<AllocView>> {
        if let Some(view) = self.state.read().alloc_views.get(&alloc_view_id).cloned() {
            return Ok(view);
        }
        let resp: GetAllocViewResp = self
            .call_meta(
                true,
                RpcOpCode::PlacementGetAllocView,
                false,
                &GetAllocViewReq { alloc_view_id },
            )
            .await?;
        let arc = Arc::new(resp.alloc_view);
        self.state
            .write()
            .alloc_views
            .insert(alloc_view_id, Arc::clone(&arc));
        Ok(arc)
    }

    /// Resolves `(ChainEntry, head EndpointAddr)` for `(attr, chunk_idx)`, checking sparse
    /// `ChunkStripe` overrides when `attr.has_stripe_overrides || force_refresh`.
    pub async fn resolve_chunk_target(
        &self,
        attr: &InodeAttr,
        chunk_idx: u32,
        force_refresh: bool,
    ) -> Result<(ChainEntry, EndpointAddr, Option<InodeTruncateFence>)> {
        let chunk_id = ChunkId::new(attr.inode_id, chunk_idx);
        let mut refreshed_fence = None;

        let chain_id = if attr.has_stripe_overrides || force_refresh {
            if !force_refresh {
                if let Some(cached) = self.state.read().chunk_overrides.get(&chunk_id).copied() {
                    cached
                } else {
                    let routing: GetChunkRoutingResp = self
                        .call_meta_shard(
                            attr.inode_id.home_shard(),
                            RpcOpCode::NsGetChunkRouting,
                            false,
                            &GetChunkRoutingReq { chunk_id },
                        )
                        .await?;
                    refreshed_fence = Some(routing.truncate_fence);
                    if let Some(ov) = routing.override_chain {
                        self.state.write().chunk_overrides.insert(chunk_id, ov);
                        ov
                    } else {
                        let view = self
                            .get_or_fetch_alloc_view(attr.stripe_seed.alloc_view_id)
                            .await?;
                        attr.stripe_seed.resolve_chain(chunk_idx, &view)
                    }
                }
            } else {
                let routing: GetChunkRoutingResp = self
                    .call_meta_shard(
                        attr.inode_id.home_shard(),
                        RpcOpCode::NsGetChunkRouting,
                        false,
                        &GetChunkRoutingReq { chunk_id },
                    )
                    .await?;
                refreshed_fence = Some(routing.truncate_fence);
                if let Some(ov) = routing.override_chain {
                    self.state.write().chunk_overrides.insert(chunk_id, ov);
                    ov
                } else {
                    let view = self
                        .get_or_fetch_alloc_view(attr.stripe_seed.alloc_view_id)
                        .await?;
                    attr.stripe_seed.resolve_chain(chunk_idx, &view)
                }
            }
        } else if let Some(cached) = self.state.read().chunk_overrides.get(&chunk_id).copied() {
            cached
        } else {
            let view = self
                .get_or_fetch_alloc_view(attr.stripe_seed.alloc_view_id)
                .await?;
            attr.stripe_seed.resolve_chain(chunk_idx, &view)
        };

        if force_refresh || self.state.read().chain_table.chains.is_empty() {
            let _ = self.refresh_chain_table().await?;
        }

        let (entry, head_ep) = self.lookup_chain_head(chain_id)?;
        Ok((entry, head_ep, refreshed_fence))
    }

    pub fn lookup_chain_head(&self, chain_id: ChainId) -> Result<(ChainEntry, EndpointAddr)> {
        let st = self.state.read();
        let entry = st
            .chain_table
            .chains
            .get(&chain_id)
            .cloned()
            .ok_or_else(|| {
                ZulufsError::EntryNotFound(format!("chain {chain_id:?} not in cache"))
            })?;
        let head_id = entry.head().ok_or(ZulufsError::TargetLeaseExpired {
            target_id: zulufs_common::TargetId(0),
        })?;
        let tinfo = st.chain_table.targets.get(&head_id).ok_or_else(|| {
            ZulufsError::EntryNotFound(format!("target {head_id:?} not in cache"))
        })?;
        Ok((entry, EndpointAddr::from(tinfo.endpoint.as_str())))
    }

    /// Selects an alternate writable virtual `ChainId` preferring the latest `active_alloc_view_id`
    /// (falling back to `birth_alloc_view_id`), rotating the starting scan index by `chunk_id` hash
    /// to avoid hotspot skew while excluding `excluded` and any `read_only_degraded` chains (`ADR-0011`, `P2-1`).
    pub async fn pick_alternate_chain(
        &self,
        birth_alloc_view_id: u32,
        chunk_id: ChunkId,
        excluded: &[ChainId],
    ) -> Result<ChainId> {
        let active_id = self.active_alloc_view_id();
        let view = match self.get_or_fetch_alloc_view(active_id).await {
            Ok(v) => v,
            Err(_) if active_id != birth_alloc_view_id => {
                self.get_or_fetch_alloc_view(birth_alloc_view_id).await?
            }
            Err(e) => return Err(e),
        };
        if view.slots.is_empty() {
            return Err(ZulufsError::NoSpaceHard {
                reason: "AllocView has zero slots".into(),
            });
        }
        let st = self.state.read();
        let excluded_members: std::collections::HashSet<zulufs_common::TargetId> = excluded
            .iter()
            .filter_map(|cid| st.chain_table.chains.get(cid))
            .flat_map(|c| c.members.iter().copied())
            .collect();
        let excluded_heads: Vec<zulufs_common::TargetId> = excluded
            .iter()
            .filter_map(|cid| st.chain_table.chains.get(cid).and_then(|c| c.head()))
            .collect();
        let start = ((chunk_id
            .inode_id
            .as_raw()
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            ^ u64::from(chunk_id.chunk_index).wrapping_mul(0xBF58_476D_1CE4_E5B9))
            as usize)
            % view.slots.len();
        let mut distinct_head_fallback: Option<ChainId> = None;
        let mut any_fallback: Option<ChainId> = None;
        for offset in 0..view.slots.len() {
            let cid = view.slots[(start + offset) % view.slots.len()];
            if excluded.contains(&cid) {
                continue;
            }
            let Some(entry) = st.chain_table.chains.get(&cid) else {
                continue;
            };
            if entry.read_only_degraded || entry.members.is_empty() {
                continue;
            }
            // Tier 1 preference: completely disjoint `members` set from all excluded chains!
            if entry.members.iter().all(|m| !excluded_members.contains(m)) {
                return Ok(cid);
            }
            // Tier 2 preference: distinct `Head` target.
            if distinct_head_fallback.is_none()
                && entry.head().is_none_or(|h| !excluded_heads.contains(&h))
            {
                distinct_head_fallback = Some(cid);
            }
            if any_fallback.is_none() {
                any_fallback = Some(cid);
            }
        }
        if let Some(cid) = distinct_head_fallback.or(any_fallback) {
            return Ok(cid);
        }
        Err(ZulufsError::NoSpaceHard {
            reason: format!("no writable alternate chain available excluding {excluded:?}"),
        })
    }

    #[cfg(test)]
    pub(crate) fn for_test_with_topology(
        transport: Arc<DualModeTransport>,
        hedged_reader: Arc<HedgedReader>,
        chain_table: ChainTable,
        alloc_view: AllocView,
    ) -> Arc<Self> {
        let view_id = alloc_view.alloc_view_id;
        let mut alloc_views = HashMap::new();
        alloc_views.insert(view_id, Arc::new(alloc_view));
        Arc::new(Self {
            transport,
            hedged_reader,
            state: RwLock::new(RouterState {
                meta_endpoints: Vec::new(),
                placement_leader: None,
                namespace_leaders: HashMap::new(),
                shard_routes: BTreeMap::new(),
                dir_partition_cache: HashMap::new(),
                chain_table_arc: Arc::new(chain_table.clone()),
                chain_table,
                active_alloc_view_id: view_id,
                alloc_views,
                chunk_overrides: HashMap::new(),
            }),
            neg_dentry: Mutex::new(NegativeDentryState::new(DEFAULT_NEGATIVE_DENTRY_TTL)),
            in_flight_lookups: Arc::new(Mutex::new(HashMap::new())),
            next_flight_id: AtomicU64::new(1),
            mutation_seq: AtomicU64::new(1),
            lookup_meta_rpcs: AtomicU64::new(0),
            negative_dentry_hits: AtomicU64::new(0),
        })
    }
}
