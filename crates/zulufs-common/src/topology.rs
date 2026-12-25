//! Cluster topology, five-state target lifecycle, weighted `AllocView`, non-overlapping leases,
//! and directory hash-range partitions.

use std::collections::{BTreeMap, HashSet};

use serde::{Deserialize, Serialize};

use crate::error::{Result, ZulufsError};
use crate::ids::{ChainEpoch, ChainId, HomeShardId, HostId, RackId, TargetId};

/// Fixed slot count of a content-immutable free-capacity-weighted [`AllocView`].
pub const ALLOC_VIEW_SLOTS: usize = 2048;

/// Default local read-serving duration for a `Storage Target` lease (`1.5 s < 2.5 s`).
pub const DEFAULT_TARGET_LEASE_LOCAL_MS: u64 = 1_500;
/// Default coordinator grace window before reconfiguring a `Storage Target` (`2.5 s`).
pub const DEFAULT_TARGET_LEASE_COORDINATOR_GRACE_MS: u64 = 2_500;

/// Default local buffered-write duration for a `ClientSessionLease` (`2.5 s < 3.5 s`).
pub const DEFAULT_CLIENT_SESSION_LOCAL_MS: u64 = 2_500;
/// Default coordinator revocation grace window for a `ClientSessionLease` (`3.5 s`).
pub const DEFAULT_CLIENT_SESSION_COORDINATOR_GRACE_MS: u64 = 3_500;

/// Fault-isolation lifecycle state of a single NVMe `Storage Target` (ADR-0012).
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TargetState {
    HealthyActive = 0,
    DegradedSlow = 1,
    TransientSuspect = 2,
    ProbationCatchUp = 3,
    TailSyncing = 4,
    EvictedRebuilding = 5,
}

impl TryFrom<u8> for TargetState {
    type Error = ZulufsError;

    fn try_from(value: u8) -> Result<Self> {
        match value {
            0 => Ok(Self::HealthyActive),
            1 => Ok(Self::DegradedSlow),
            2 => Ok(Self::TransientSuspect),
            3 => Ok(Self::ProbationCatchUp),
            4 => Ok(Self::TailSyncing),
            5 => Ok(Self::EvictedRebuilding),
            other => Err(ZulufsError::Codec(format!(
                "unknown TargetState tag {other}"
            ))),
        }
    }
}

/// Metadata tracked by `Placement Group` for one physical NVMe `Storage Target`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetInfo {
    pub target_id: TargetId,
    pub host_id: HostId,
    pub rack_id: RackId,
    pub endpoint: String,
    pub state: TargetState,
    pub capacity_bytes: u64,
    pub free_bytes: u64,
    pub boot_instance_id: u64,
}

/// Permanent virtual `CRAQ Chain` membership record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainEntry {
    pub chain_id: ChainId,
    pub chain_epoch: ChainEpoch,
    /// Ordered chain replicas from `Head` (`members[0]`) to `Tail` (`members[last]`).
    pub members: Vec<TargetId>,
    /// Optional non-voting `Tail Learner` draining residual deltas before promotion.
    pub tail_learner: Option<TargetId>,
    /// True when the chain is reduced to a single surviving replica (`min_write_replicas = 2`).
    pub read_only_degraded: bool,
    /// Last set of active serving targets before full/partial outage (`LASTSRV` lineage, `ADR-0012`).
    #[serde(default)]
    pub last_serving: Vec<TargetId>,
}

impl ChainEntry {
    /// Returns the active `Head` target, if any.
    #[inline]
    pub fn head(&self) -> Option<TargetId> {
        self.members.first().copied()
    }

    /// Returns the active `Tail` target, if any.
    #[inline]
    pub fn tail(&self) -> Option<TargetId> {
        self.members.last().copied()
    }

    /// Validates that all active members (and any `tail_learner`) exist in `targets` and sit on
    /// strictly distinct physical [`HostId`]s.
    pub fn validate_distinct_hosts(&self, targets: &BTreeMap<TargetId, TargetInfo>) -> Result<()> {
        if self.members.is_empty() && self.last_serving.is_empty() {
            return Err(ZulufsError::InvalidArgument(format!(
                "chain {:?} has no active members and no last_serving lineage",
                self.chain_id
            )));
        }

        let mut seen_targets = HashSet::with_capacity(self.members.len() + 1);
        let mut seen_hosts = HashSet::with_capacity(self.members.len() + 1);

        for target_id in self.members.iter().copied().chain(self.tail_learner) {
            if !seen_targets.insert(target_id) {
                return Err(ZulufsError::InvalidArgument(format!(
                    "duplicate target {:?} in chain {:?}",
                    target_id, self.chain_id
                )));
            }
            let info = targets.get(&target_id).ok_or_else(|| {
                ZulufsError::InvalidArgument(format!(
                    "target {:?} in chain {:?} missing from target map",
                    target_id, self.chain_id
                ))
            })?;
            if !seen_hosts.insert(info.host_id) {
                return Err(ZulufsError::InvalidArgument(format!(
                    "chain {:?} places multiple targets on host {:?}",
                    self.chain_id, info.host_id
                )));
            }
        }

        Ok(())
    }
}

/// Content-immutable free-capacity-weighted allocation view (`2,048` virtual chain slots).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllocView {
    pub alloc_view_id: u32,
    pub slots: Box<[ChainId; ALLOC_VIEW_SLOTS]>,
}

impl AllocView {
    /// Encoded binary size (`4 + 2048 * 4 = 8196 B`).
    pub const ENCODED_LEN: usize = 4 + ALLOC_VIEW_SLOTS * 4;

    /// Builds a deterministic weighted [`AllocView`] using Hamilton largest-remainder apportionment.
    pub fn build_weighted(alloc_view_id: u32, chains: &[(ChainId, u64)]) -> Result<Self> {
        if chains.is_empty() {
            return Err(ZulufsError::InvalidArgument(
                "cannot build AllocView from empty chain list".to_owned(),
            ));
        }

        let mut normalized: Vec<(ChainId, u64)> = chains.to_vec();
        normalized.sort_by_key(|(id, _)| *id);
        for window in normalized.windows(2) {
            if window[0].0 == window[1].0 {
                return Err(ZulufsError::InvalidArgument(format!(
                    "duplicate chain {:?} in AllocView input",
                    window[0].0
                )));
            }
        }

        let total_weight: u128 = normalized.iter().map(|(_, w)| u128::from(*w)).sum();
        if total_weight == 0 {
            return Err(ZulufsError::InvalidArgument(
                "cannot build AllocView with zero total weight".to_owned(),
            ));
        }

        let total_slots = ALLOC_VIEW_SLOTS as u128;
        let mut counts = Vec::with_capacity(normalized.len());
        let mut remainders = Vec::with_capacity(normalized.len());
        let mut assigned: usize = 0;

        for (idx, &(chain_id, weight)) in normalized.iter().enumerate() {
            let scaled = u128::from(weight) * total_slots;
            let base = (scaled / total_weight) as usize;
            let rem = scaled % total_weight;
            counts.push((chain_id, base));
            remainders.push((rem, chain_id, idx));
            assigned += base;
        }

        let leftover = ALLOC_VIEW_SLOTS.saturating_sub(assigned);
        remainders.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        for &(_, _, idx) in remainders.iter().take(leftover) {
            counts[idx].1 += 1;
        }

        let mut slots = Vec::with_capacity(ALLOC_VIEW_SLOTS);
        for (chain_id, count) in counts {
            for _ in 0..count {
                slots.push(chain_id);
            }
        }
        debug_assert_eq!(slots.len(), ALLOC_VIEW_SLOTS);

        let boxed: Box<[ChainId; ALLOC_VIEW_SLOTS]> = slots
            .into_boxed_slice()
            .try_into()
            .expect("slot vector has exact ALLOC_VIEW_SLOTS length");

        Ok(Self {
            alloc_view_id,
            slots: boxed,
        })
    }

    /// Encodes this [`AllocView`] deterministically into bytes.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(Self::ENCODED_LEN);
        out.extend_from_slice(&self.alloc_view_id.to_be_bytes());
        for chain_id in self.slots.iter() {
            out.extend_from_slice(&chain_id.0.to_be_bytes());
        }
        out
    }

    /// Decodes an [`AllocView`] from its binary encoding.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != Self::ENCODED_LEN {
            return Err(ZulufsError::Codec(format!(
                "AllocView expects {} bytes, got {}",
                Self::ENCODED_LEN,
                bytes.len()
            )));
        }
        let alloc_view_id = u32::from_be_bytes(bytes[0..4].try_into().expect("slice len is 4"));
        let mut slots = Vec::with_capacity(ALLOC_VIEW_SLOTS);
        for chunk in bytes[4..].as_chunks::<4>().0 {
            let id = u32::from_be_bytes(*chunk);
            slots.push(ChainId(id));
        }
        let boxed: Box<[ChainId; ALLOC_VIEW_SLOTS]> = slots
            .into_boxed_slice()
            .try_into()
            .expect("slot vector has exact ALLOC_VIEW_SLOTS length");
        Ok(Self {
            alloc_view_id,
            slots: boxed,
        })
    }
}

impl Serialize for AllocView {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.encode())
    }
}

impl<'de> Deserialize<'de> for AllocView {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let bytes = Vec::<u8>::deserialize(deserializer)?;
        Self::decode(&bytes).map_err(serde::de::Error::custom)
    }
}

/// Versioned cluster-wide directory of `Storage Target`s and permanent virtual `CRAQ Chain`s.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ChainTable {
    pub table_epoch: u64,
    pub targets: BTreeMap<TargetId, TargetInfo>,
    pub chains: BTreeMap<ChainId, ChainEntry>,
    pub active_alloc_view_id: u32,
}

impl ChainTable {
    /// Validates cross-host placement across every chain in the table.
    pub fn validate(&self) -> Result<()> {
        for entry in self.chains.values() {
            entry.validate_distinct_hosts(&self.targets)?;
        }
        Ok(())
    }
}

/// Shared non-overlapping monotonic lease window invariant (`0 < local < coordinator_grace`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct LeaseWindow {
    send_monotonic_ms: u64,
    local_duration_ms: u64,
    coordinator_grace_ms: u64,
}

impl LeaseWindow {
    fn validate(name: &str, local_duration_ms: u64, coordinator_grace_ms: u64) -> Result<()> {
        if local_duration_ms == 0 || local_duration_ms >= coordinator_grace_ms {
            return Err(ZulufsError::InvalidArgument(format!(
                "{name} requires 0 < local_duration_ms ({local_duration_ms}) < coordinator_grace_ms ({coordinator_grace_ms})"
            )));
        }
        Ok(())
    }

    #[inline]
    const fn local_deadline_ms(self) -> u64 {
        self.send_monotonic_ms
            .saturating_add(self.local_duration_ms)
    }

    #[inline]
    const fn coordinator_expiry_ms(self) -> u64 {
        self.send_monotonic_ms
            .saturating_add(self.coordinator_grace_ms)
    }
}

/// Causally anchored, non-overlapping liveness lease for a `Storage Target`.
///
/// Enforces the invariant `0 < local_read_duration_ms < coordinator_grace_ms` (default `1.5 s < 2.5 s`)
/// so a partitioned replica stops serving Read-Any strictly before the coordinator reconfigures its chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TargetLeaseAnchor {
    target_id: TargetId,
    boot_instance_id: u64,
    send_monotonic_ms: u64,
    local_read_duration_ms: u64,
    coordinator_grace_ms: u64,
}

impl TargetLeaseAnchor {
    /// Constructs a validated non-overlapping [`TargetLeaseAnchor`].
    pub fn new(
        target_id: TargetId,
        boot_instance_id: u64,
        send_monotonic_ms: u64,
        local_read_duration_ms: u64,
        coordinator_grace_ms: u64,
    ) -> Result<Self> {
        LeaseWindow::validate(
            "TargetLeaseAnchor",
            local_read_duration_ms,
            coordinator_grace_ms,
        )?;
        Ok(Self {
            target_id,
            boot_instance_id,
            send_monotonic_ms,
            local_read_duration_ms,
            coordinator_grace_ms,
        })
    }

    /// Constructs a [`TargetLeaseAnchor`] using the standard `1.5 s < 2.5 s` durations.
    pub const fn with_defaults(
        target_id: TargetId,
        boot_instance_id: u64,
        send_monotonic_ms: u64,
    ) -> Self {
        Self {
            target_id,
            boot_instance_id,
            send_monotonic_ms,
            local_read_duration_ms: DEFAULT_TARGET_LEASE_LOCAL_MS,
            coordinator_grace_ms: DEFAULT_TARGET_LEASE_COORDINATOR_GRACE_MS,
        }
    }

    #[inline]
    const fn window(&self) -> LeaseWindow {
        LeaseWindow {
            send_monotonic_ms: self.send_monotonic_ms,
            local_duration_ms: self.local_read_duration_ms,
            coordinator_grace_ms: self.coordinator_grace_ms,
        }
    }

    #[inline]
    pub const fn target_id(&self) -> TargetId {
        self.target_id
    }

    #[inline]
    pub const fn boot_instance_id(&self) -> u64 {
        self.boot_instance_id
    }

    #[inline]
    pub const fn send_monotonic_ms(&self) -> u64 {
        self.send_monotonic_ms
    }

    #[inline]
    pub const fn local_read_duration_ms(&self) -> u64 {
        self.local_read_duration_ms
    }

    #[inline]
    pub const fn coordinator_grace_ms(&self) -> u64 {
        self.coordinator_grace_ms
    }

    /// Local monotonic deadline after which Read-Any must be refused.
    #[inline]
    pub const fn local_read_deadline_ms(&self) -> u64 {
        self.window().local_deadline_ms()
    }

    /// Coordinator monotonic deadline after which chain reconfiguration is safe.
    #[inline]
    pub const fn coordinator_expiry_ms(&self) -> u64 {
        self.window().coordinator_expiry_ms()
    }

    /// Returns `true` if local Read-Any serving is still permitted at `now_monotonic_ms`.
    #[inline]
    pub const fn is_locally_readable_at(&self, now_monotonic_ms: u64) -> bool {
        now_monotonic_ms < self.local_read_deadline_ms()
    }

    /// Returns `true` if the coordinator's reconfiguration grace window has elapsed.
    #[inline]
    pub const fn is_coordinator_expired_at(&self, now_monotonic_ms: u64) -> bool {
        now_monotonic_ms >= self.coordinator_expiry_ms()
    }
}

/// Causally anchored, non-overlapping node-aggregated `ClientSessionLease` anchor.
///
/// Enforces `0 < local_write_duration_ms < coordinator_grace_ms` (default `2.5 s < 3.5 s`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ClientSessionLeaseAnchor {
    session_id: u64,
    send_monotonic_ms: u64,
    local_write_duration_ms: u64,
    coordinator_grace_ms: u64,
}

impl ClientSessionLeaseAnchor {
    /// Constructs a validated non-overlapping [`ClientSessionLeaseAnchor`].
    pub fn new(
        session_id: u64,
        send_monotonic_ms: u64,
        local_write_duration_ms: u64,
        coordinator_grace_ms: u64,
    ) -> Result<Self> {
        LeaseWindow::validate(
            "ClientSessionLeaseAnchor",
            local_write_duration_ms,
            coordinator_grace_ms,
        )?;
        Ok(Self {
            session_id,
            send_monotonic_ms,
            local_write_duration_ms,
            coordinator_grace_ms,
        })
    }

    /// Constructs a [`ClientSessionLeaseAnchor`] using the standard `2.5 s < 3.5 s` durations.
    pub const fn with_defaults(session_id: u64, send_monotonic_ms: u64) -> Self {
        Self {
            session_id,
            send_monotonic_ms,
            local_write_duration_ms: DEFAULT_CLIENT_SESSION_LOCAL_MS,
            coordinator_grace_ms: DEFAULT_CLIENT_SESSION_COORDINATOR_GRACE_MS,
        }
    }

    #[inline]
    const fn window(&self) -> LeaseWindow {
        LeaseWindow {
            send_monotonic_ms: self.send_monotonic_ms,
            local_duration_ms: self.local_write_duration_ms,
            coordinator_grace_ms: self.coordinator_grace_ms,
        }
    }

    #[inline]
    pub const fn session_id(&self) -> u64 {
        self.session_id
    }

    #[inline]
    pub const fn send_monotonic_ms(&self) -> u64 {
        self.send_monotonic_ms
    }

    #[inline]
    pub const fn local_write_duration_ms(&self) -> u64 {
        self.local_write_duration_ms
    }

    #[inline]
    pub const fn coordinator_grace_ms(&self) -> u64 {
        self.coordinator_grace_ms
    }

    /// Local monotonic deadline after which buffered writes must self-lock.
    #[inline]
    pub const fn local_write_deadline_ms(&self) -> u64 {
        self.window().local_deadline_ms()
    }

    /// Coordinator monotonic deadline after which session handles/locks may be revoked.
    #[inline]
    pub const fn coordinator_expiry_ms(&self) -> u64 {
        self.window().coordinator_expiry_ms()
    }

    /// Returns `true` if local buffered writing is still permitted at `now_monotonic_ms`.
    #[inline]
    pub const fn is_locally_writable_at(&self, now_monotonic_ms: u64) -> bool {
        now_monotonic_ms < self.local_write_deadline_ms()
    }

    /// Returns `true` if the `NamespaceGroup` revocation window has elapsed.
    #[inline]
    pub const fn is_coordinator_expired_at(&self, now_monotonic_ms: u64) -> bool {
        now_monotonic_ms >= self.coordinator_expiry_ms()
    }
}

/// Mutually exclusive 16-bit `xxh3(filename)` hash interval owned by one `Namespace Group`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DirectoryPartitionRange {
    pub start_hash: u16,
    pub end_hash: u16,
    pub owner_shard: HomeShardId,
    pub partition_epoch: u64,
}

impl DirectoryPartitionRange {
    /// Creates a validated inclusive `[start_hash..=end_hash]` directory partition range.
    pub fn new(
        start_hash: u16,
        end_hash: u16,
        owner_shard: HomeShardId,
        partition_epoch: u64,
    ) -> Result<Self> {
        if start_hash > end_hash {
            return Err(ZulufsError::InvalidArgument(format!(
                "DirectoryPartitionRange start_hash ({start_hash:#06x}) > end_hash ({end_hash:#06x})"
            )));
        }
        Ok(Self {
            start_hash,
            end_hash,
            owner_shard,
            partition_epoch,
        })
    }

    /// Creates the default unsplit `[0x0000..=0xFFFF]` partition for a directory.
    #[inline]
    pub const fn full_directory(owner_shard: HomeShardId, partition_epoch: u64) -> Self {
        Self {
            start_hash: 0x0000,
            end_hash: 0xFFFF,
            owner_shard,
            partition_epoch,
        }
    }

    /// Returns `true` if `hash16` falls within this partition's inclusive interval.
    #[inline]
    pub const fn contains(&self, hash16: u16) -> bool {
        hash16 >= self.start_hash && hash16 <= self.end_hash
    }

    /// Splits this partition into two disjoint halves, bumping `partition_epoch` by 1.
    pub fn split_half(&self, right_owner: HomeShardId) -> Result<(Self, Self)> {
        if self.start_hash == self.end_hash {
            return Err(ZulufsError::InvalidArgument(format!(
                "cannot split single-point DirectoryPartitionRange at {:#06x}",
                self.start_hash
            )));
        }
        let mid = self.start_hash + (self.end_hash - self.start_hash) / 2;
        let next_epoch = self.partition_epoch.saturating_add(1);
        let left = Self {
            start_hash: self.start_hash,
            end_hash: mid,
            owner_shard: self.owner_shard,
            partition_epoch: next_epoch,
        };
        let right = Self {
            start_hash: mid + 1,
            end_hash: self.end_hash,
            owner_shard: right_owner,
            partition_epoch: next_epoch,
        };
        Ok((left, right))
    }
}
