//! Open FUSE file/directory handle table, distributed `flock` owner tracking, serializable
//! graceful-handoff snapshot hook (M5), and dynamic directory-depth / multi-hardlink parent
//! topology tracking (`#D064`, `P1-6`, `P2-2`).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use zulufs_client::FileHandle;
use zulufs_common::{DirEntry, InodeId};

/// Open regular-file handle tracked by `ZulufsVfs`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenFileEntry {
    pub fh: u64,
    pub file_handle: FileHandle,
    pub open_flags: u32,
    pub lock_owner: Option<u64>,
    pub holds_flock: bool,
    pub unlinked: bool,
}

/// Open directory handle holding a consistent `partition_epoch` snapshot of entries.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenDirEntry {
    pub dh: u64,
    pub parent: InodeId,
    pub partition_epoch: u64,
    pub entries: Vec<DirEntry>,
}

/// Complete serializable handle-table snapshot exported during M5 planned `SIGHUP` graceful
/// handoff (`ADR-0007`, `R2 P0-1`), preserving full `FileHandle`s, `open_dirs`, and `#D064` parent maps!
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HandleTableSnapshot {
    pub next_fh: u64,
    pub open_files: Vec<OpenFileEntry>,
    #[serde(default)]
    pub open_dirs: Vec<OpenDirEntry>,
    #[serde(default)]
    pub dir_parent: Vec<(InodeId, InodeId)>,
    #[serde(default)]
    pub inode_parents: Vec<(InodeId, Vec<(InodeId, String)>)>,
}

/// Thread-safe FUSE handle table + dynamic `#D064` parent-link topology tracker.
pub struct HandleTable {
    next_fh: AtomicU64,
    files: Mutex<HashMap<u64, OpenFileEntry>>,
    dirs: Mutex<HashMap<u64, OpenDirEntry>>,
    /// Dynamic directory parent links (`dir_ino -> parent_dir_ino`) for `O(depth)` `#D064` checks.
    dir_parent: RwLock<HashMap<InodeId, InodeId>>,
    /// Multi-hardlink parent tracking (`ino -> {(parent_dir_ino, name)}`, `P2-2`).
    inode_parents: RwLock<HashMap<InodeId, HashSet<(InodeId, String)>>>,
}

impl Default for HandleTable {
    fn default() -> Self {
        Self::new()
    }
}

impl HandleTable {
    pub fn new() -> Self {
        let mut dir_parent = HashMap::new();
        dir_parent.insert(InodeId::ROOT, InodeId::ROOT);
        Self {
            next_fh: AtomicU64::new(1),
            files: Mutex::new(HashMap::new()),
            dirs: Mutex::new(HashMap::new()),
            dir_parent: RwLock::new(dir_parent),
            inode_parents: RwLock::new(HashMap::new()),
        }
    }

    pub fn insert_file(&self, file_handle: FileHandle, open_flags: u32) -> u64 {
        let fh = self.next_fh.fetch_add(1, Ordering::AcqRel);
        self.files.lock().insert(
            fh,
            OpenFileEntry {
                fh,
                file_handle,
                open_flags,
                lock_owner: None,
                holds_flock: false,
                unlinked: false,
            },
        );
        fh
    }

    pub fn get_file(&self, fh: u64) -> Option<OpenFileEntry> {
        self.files.lock().get(&fh).cloned()
    }

    pub fn update_file_flock(&self, fh: u64, owner: u64, holds_flock: bool) {
        if let Some(ent) = self.files.lock().get_mut(&fh) {
            ent.lock_owner = if holds_flock { Some(owner) } else { None };
            ent.holds_flock = holds_flock;
        }
    }

    pub fn mark_inode_unlinked(&self, ino: InodeId) {
        let mut map = self.files.lock();
        for ent in map.values_mut() {
            if ent.file_handle.inode_id == ino {
                ent.unlinked = true;
            }
        }
    }

    pub fn remove_file(&self, fh: u64) -> Option<OpenFileEntry> {
        self.files.lock().remove(&fh)
    }

    pub fn open_file_count(&self) -> usize {
        self.files.lock().len()
    }

    pub fn insert_dir(&self, parent: InodeId, partition_epoch: u64, entries: Vec<DirEntry>) -> u64 {
        let dh = self.next_fh.fetch_add(1, Ordering::AcqRel);
        self.dirs.lock().insert(
            dh,
            OpenDirEntry {
                dh,
                parent,
                partition_epoch,
                entries,
            },
        );
        dh
    }

    pub fn get_dir(&self, dh: u64) -> Option<OpenDirEntry> {
        self.dirs.lock().get(&dh).cloned()
    }

    pub fn remove_dir(&self, dh: u64) -> Option<OpenDirEntry> {
        self.dirs.lock().remove(&dh)
    }

    /// Exports a complete serializable snapshot of open handles & `#D064` parent topology (`ADR-0007`).
    pub fn export_snapshot(&self) -> HandleTableSnapshot {
        let open_files: Vec<OpenFileEntry> = self.files.lock().values().cloned().collect();
        let open_dirs: Vec<OpenDirEntry> = self.dirs.lock().values().cloned().collect();
        let dir_parent: Vec<(InodeId, InodeId)> = self
            .dir_parent
            .read()
            .iter()
            .map(|(&k, &v)| (k, v))
            .collect();
        let inode_parents: Vec<(InodeId, Vec<(InodeId, String)>)> = self
            .inode_parents
            .read()
            .iter()
            .map(|(&k, set)| (k, set.iter().cloned().collect()))
            .collect();
        HandleTableSnapshot {
            next_fh: self.next_fh.load(Ordering::Acquire),
            open_files,
            open_dirs,
            dir_parent,
            inode_parents,
        }
    }

    /// Restores a complete [`HandleTableSnapshot`] onto a standby Mount Daemon (`ADR-0007`, `R2 P0-1`).
    pub fn import_snapshot(&self, snap: HandleTableSnapshot) {
        self.next_fh.store(snap.next_fh.max(1), Ordering::Release);
        {
            let mut files = self.files.lock();
            files.clear();
            for ent in snap.open_files {
                files.insert(ent.fh, ent);
            }
        }
        {
            let mut dirs = self.dirs.lock();
            dirs.clear();
            for ent in snap.open_dirs {
                dirs.insert(ent.dh, ent);
            }
        }
        {
            let mut dp = self.dir_parent.write();
            dp.clear();
            dp.insert(InodeId::ROOT, InodeId::ROOT);
            for (k, v) in snap.dir_parent {
                dp.insert(k, v);
            }
        }
        {
            let mut ip = self.inode_parents.write();
            ip.clear();
            for (k, list) in snap.inode_parents {
                ip.insert(k, list.into_iter().collect());
            }
        }
    }

    // --- Dynamic `#D064` Parent-Link & Depth Topology Tracking ---

    pub fn record_entry(&self, parent: InodeId, name: &str, child: InodeId, is_dir: bool) {
        if is_dir && child != InodeId::ROOT {
            self.dir_parent.write().insert(child, parent);
        }
        self.inode_parents
            .write()
            .entry(child)
            .or_default()
            .insert((parent, name.to_owned()));
    }

    pub fn remove_entry(&self, parent: InodeId, name: &str, child: Option<InodeId>, is_dir: bool) {
        let mut parents = self.inode_parents.write();
        if let Some(c) = child {
            if let Some(set) = parents.get_mut(&c) {
                set.remove(&(parent, name.to_owned()));
                if set.is_empty() {
                    parents.remove(&c);
                }
            }
            if is_dir && c != InodeId::ROOT {
                self.dir_parent.write().remove(&c);
            }
        } else {
            let mut empty_keys = Vec::new();
            for (&ino, set) in parents.iter_mut() {
                set.remove(&(parent, name.to_owned()));
                if set.is_empty() {
                    empty_keys.push(ino);
                }
            }
            for k in empty_keys {
                parents.remove(&k);
                if is_dir && k != InodeId::ROOT {
                    self.dir_parent.write().remove(&k);
                }
            }
        }
    }

    pub fn record_rename(
        &self,
        src_parent: InodeId,
        src_name: &str,
        dst_parent: InodeId,
        dst_name: &str,
        moved_ino: InodeId,
        is_dir: bool,
    ) {
        if is_dir && moved_ino != InodeId::ROOT {
            self.dir_parent.write().insert(moved_ino, dst_parent);
        }
        let mut parents = self.inode_parents.write();
        let set = parents.entry(moved_ino).or_default();
        set.remove(&(src_parent, src_name.to_owned()));
        set.insert((dst_parent, dst_name.to_owned()));
    }

    /// Computes dynamic depth of directory `dir_ino` below `InodeId::ROOT` (`0` for `ROOT`).
    /// Returns `None` (fail-closed -> `EACCES`) if ancestry is unknown or cyclic!
    pub fn compute_dir_depth(&self, dir_ino: InodeId) -> Option<usize> {
        if dir_ino == InodeId::ROOT {
            return Some(0);
        }
        let map = self.dir_parent.read();
        let mut cur = dir_ino;
        let mut depth = 0usize;
        for _ in 0..4096 {
            let &parent = map.get(&cur)?;
            if parent == cur {
                return (cur == InodeId::ROOT).then_some(depth);
            }
            depth += 1;
            if parent == InodeId::ROOT {
                return Some(depth);
            }
            cur = parent;
        }
        None
    }

    /// Computes the minimum dynamic depth across ALL known parent directories referencing `ino`.
    /// Returns `None` (fail-closed -> `EACCES`) if `ino` has no tracked parent or any parent depth is unknown!
    pub fn min_parent_depth_for_inode(&self, ino: InodeId) -> Option<usize> {
        let parents = self.inode_parents.read();
        let set = parents.get(&ino)?;
        if set.is_empty() {
            return None;
        }
        let mut min_depth: Option<usize> = None;
        for (parent_ino, _name) in set {
            let d = self.compute_dir_depth(*parent_ino)?;
            min_depth = Some(min_depth.map_or(d, |cur| cur.min(d)));
        }
        min_depth
    }
}
