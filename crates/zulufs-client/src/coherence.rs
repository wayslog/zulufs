//! Origin-tagged async cross-plane `USRBIO <-> FUSE` invalidation bus (`ADR-0004`, `#D066`).
//!
//! - `MutationOrigin::Fuse`: invalidates ONLY in-process caches (`NegativeDentryCache`,
//!   `L1DiskCache`, `last_local_mutation_epoch`, in-process metadata listeners) and **NEVER**
//!   dispatches `FUSE_NOTIFY_INVAL_*` back onto `/dev/fuse` (preventing Linux kernel `i_rwsem`
//!   `D`-state self-deadlocks).
//! - `MutationOrigin::Usrbio` & `MutationOrigin::RemoteCallback`: invalidates in-process caches
//!   synchronously AND awaits registered async [`FuseInvalidator`]s (which run `/dev/fuse`
//!   writes on a dedicated non-Tokio OS thread with a bounded oneshot timeout).
//! - Tracks a monotonic `coherence_epoch` + bounded `last_local_mutation_epoch` map with a
//!   monotonic `evicted_max_epoch` floor (`P1-3`) so LRU eviction can never cause a stale `L1` hit.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::{Mutex, RwLock};
use zulufs_common::InodeId;

use crate::l1_disk_cache::L1DiskCache;
use crate::router_cache::RouterCache;

const MAX_MUTATION_EPOCH_ENTRIES: usize = 65_536;

/// Source plane of a mutation (governs whether `/dev/fuse` kernel notify frames are emitted).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MutationOrigin {
    Fuse,
    Usrbio,
    RemoteCallback,
}

/// Async kernel VFS invalidation sink implemented by `zulufs-fuse` (and test recorders).
pub trait FuseInvalidator: Send + Sync {
    fn invalidate_entry(
        &self,
        parent: InodeId,
        name: String,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;

    fn invalidate_inode(
        &self,
        inode: InodeId,
        offset: i64,
        len: i64,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
}

/// Optional synchronous in-process hook (e.g., `UsrbioClientBridge` read-metadata cache)
/// invalidated on EVERY mutation origin (`Fuse`, `Usrbio`, `RemoteCallback`).
pub trait LocalCacheInvalidator: Send + Sync {
    fn on_inode_invalidated(&self, inode: InodeId);
    fn on_entry_invalidated(&self, parent: InodeId, name: &str);
}

struct MutationEpochTable {
    map: HashMap<InodeId, u64>,
    order: VecDeque<(InodeId, u64)>,
    evicted_max_epoch: u64,
}

impl MutationEpochTable {
    fn new() -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
            evicted_max_epoch: 0,
        }
    }

    fn record(&mut self, ino: InodeId, epoch: u64) {
        self.map.insert(ino, epoch);
        self.order.push_back((ino, epoch));
        let compact_threshold = self.map.len().max(512) * 2;
        if self.order.len() > compact_threshold {
            let map = &self.map;
            self.order
                .retain(|(k, ep)| map.get(k).copied() == Some(*ep));
        }
        while self.map.len() > MAX_MUTATION_EPOCH_ENTRIES {
            let Some((k, ep)) = self.order.pop_front() else {
                break;
            };
            if self.map.get(&k).copied() == Some(ep) {
                self.map.remove(&k);
                self.evicted_max_epoch = self.evicted_max_epoch.max(ep);
            }
        }
    }

    fn last_epoch(&self, ino: InodeId) -> u64 {
        self.map
            .get(&ino)
            .copied()
            .unwrap_or(self.evicted_max_epoch)
    }
}

/// Node-shared cross-plane coherence coordinator owned by `ZulufsClient`.
pub struct CoherenceBus {
    router: Arc<RouterCache>,
    l1_cache: Option<Arc<L1DiskCache>>,
    coherence_epoch: AtomicU64,
    mutation_epochs: Mutex<MutationEpochTable>,
    fuse_invalidators: RwLock<Vec<Arc<dyn FuseInvalidator>>>,
    local_invalidators: RwLock<Vec<Arc<dyn LocalCacheInvalidator>>>,
}

impl CoherenceBus {
    pub fn new(router: Arc<RouterCache>, l1_cache: Option<Arc<L1DiskCache>>) -> Arc<Self> {
        Arc::new(Self {
            router,
            l1_cache,
            coherence_epoch: AtomicU64::new(1),
            mutation_epochs: Mutex::new(MutationEpochTable::new()),
            fuse_invalidators: RwLock::new(Vec::new()),
            local_invalidators: RwLock::new(Vec::new()),
        })
    }

    pub fn register_fuse_invalidator(&self, inv: Arc<dyn FuseInvalidator>) {
        self.fuse_invalidators.write().push(inv);
    }

    pub fn register_local_invalidator(&self, inv: Arc<dyn LocalCacheInvalidator>) {
        self.local_invalidators.write().push(inv);
    }

    /// Captures the current daemon-local monotonic coherence epoch (called BEFORE Meta `open()`).
    #[inline]
    pub fn current_epoch(&self) -> u64 {
        self.coherence_epoch.load(Ordering::Acquire)
    }

    /// Returns the last mutation epoch for `ino`, falling back to `evicted_max_epoch` (`P1-3`).
    #[inline]
    pub fn last_mutation_epoch(&self, ino: InodeId) -> u64 {
        self.mutation_epochs.lock().last_epoch(ino)
    }

    /// Increments `coherence_epoch` WHILE holding `mutation_epochs` lock AFTER mutation commit (`P2-3`).
    fn bump_inode_epoch(&self, ino: InodeId) -> u64 {
        let mut tbl = self.mutation_epochs.lock();
        let next = self.coherence_epoch.fetch_add(1, Ordering::AcqRel) + 1;
        tbl.record(ino, next);
        next
    }

    fn notify_local_inode(&self, ino: InodeId) {
        let list = self.local_invalidators.read().clone();
        for l in list {
            l.on_inode_invalidated(ino);
        }
    }

    fn notify_local_entry(&self, parent: InodeId, name: &str) {
        let list = self.local_invalidators.read().clone();
        for l in list {
            l.on_entry_invalidated(parent, name);
        }
    }

    async fn dispatch_fuse_entry(&self, origin: MutationOrigin, parent: InodeId, name: &str) {
        if origin == MutationOrigin::Fuse {
            return;
        }
        let sinks = self.fuse_invalidators.read().clone();
        for sink in sinks {
            sink.invalidate_entry(parent, name.to_owned()).await;
        }
    }

    async fn dispatch_fuse_inode(
        &self,
        origin: MutationOrigin,
        inode: InodeId,
        offset: i64,
        len: i64,
    ) {
        if origin == MutationOrigin::Fuse {
            return;
        }
        let sinks = self.fuse_invalidators.read().clone();
        for sink in sinks {
            sink.invalidate_inode(inode, offset, len).await;
        }
    }

    /// Called after creating a dentry (`create`, `mkdir`, `symlink`, `link`).
    pub async fn on_entry_created(
        &self,
        origin: MutationOrigin,
        parent: InodeId,
        name: &str,
        child_inode: InodeId,
        is_dir: bool,
    ) {
        self.router.invalidate_negative_name(parent, name);
        if is_dir {
            self.router.record_known_dir(parent, name, child_inode);
        }
        let _ = self.bump_inode_epoch(child_inode);
        self.notify_local_entry(parent, name);
        self.notify_local_inode(child_inode);
        self.dispatch_fuse_entry(origin, parent, name).await;
    }

    /// Called after removing a dentry (`unlink`, `rmdir`).
    pub async fn on_entry_removed(
        &self,
        origin: MutationOrigin,
        parent: InodeId,
        name: &str,
        removed_inode: Option<InodeId>,
        is_rmdir: bool,
    ) {
        self.router.invalidate_negative_name(parent, name);
        let tracked_dir = self.router.take_known_dir(parent, name);
        let dir_ino = if is_rmdir {
            removed_inode.or(tracked_dir)
        } else {
            removed_inode
        };
        if is_rmdir && let Some(dino) = dir_ino {
            self.router.purge_negative_dir(dino);
        }
        if let Some(ino) = dir_ino {
            let _ = self.bump_inode_epoch(ino);
            if let Some(ref l1) = self.l1_cache {
                l1.invalidate_inode(ino);
            }
            self.notify_local_inode(ino);
        }
        self.notify_local_entry(parent, name);
        self.dispatch_fuse_entry(origin, parent, name).await;
        if let Some(ino) = dir_ino {
            self.dispatch_fuse_inode(origin, ino, 0, 0).await;
        }
    }

    /// Called after `rename` or `seal_and_atomic_rename`.
    pub async fn on_entry_renamed(
        &self,
        origin: MutationOrigin,
        src_parent: InodeId,
        src_name: &str,
        dst_parent: InodeId,
        dst_name: &str,
        moved_inode: Option<InodeId>,
    ) {
        self.router.invalidate_negative_name(src_parent, src_name);
        self.router.invalidate_negative_name(dst_parent, dst_name);
        if let Some(old_dst_dir) = self.router.take_known_dir(dst_parent, dst_name) {
            self.router.purge_negative_dir(old_dst_dir);
        }
        if let Some(moved_dir) = self.router.take_known_dir(src_parent, src_name) {
            self.router
                .record_known_dir(dst_parent, dst_name, moved_dir);
        }
        if let Some(ino) = moved_inode {
            let _ = self.bump_inode_epoch(ino);
            if let Some(ref l1) = self.l1_cache {
                l1.invalidate_inode(ino);
            }
            self.notify_local_inode(ino);
        }
        self.notify_local_entry(src_parent, src_name);
        self.notify_local_entry(dst_parent, dst_name);
        self.dispatch_fuse_entry(origin, src_parent, src_name).await;
        self.dispatch_fuse_entry(origin, dst_parent, dst_name).await;
        if let Some(ino) = moved_inode {
            self.dispatch_fuse_inode(origin, ino, 0, 0).await;
        }
    }

    /// Called after data or metadata mutation on `inode` (`pwrite`, `truncate`, `setattr`,
    /// `open(trunc=true)`, writable `close`, `fsync`, `FlushWriteBuffer`, `RevokeWriteBuffer`).
    pub async fn on_data_mutated(&self, origin: MutationOrigin, inode: InodeId) {
        let _ = self.bump_inode_epoch(inode);
        if let Some(ref l1) = self.l1_cache {
            l1.invalidate_inode(inode);
        }
        self.notify_local_inode(inode);
        self.dispatch_fuse_inode(origin, inode, 0, 0).await;
    }
}
