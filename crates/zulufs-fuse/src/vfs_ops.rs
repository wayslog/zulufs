//! Full-semantics platform-independent POSIX VFS (`ZulufsVfs`) over `ZulufsClient` (`ADR-0004`,
//! `ADR-0006`, `#D064`).
//!
//! All mutations emitted by `ZulufsVfs` carry `MutationOrigin::Fuse` so in-process caches
//! (`NegativeDentryCache`, `L1DiskCache`, `UsrbioClientBridge`) invalidate immediately WITHOUT
//! writing `FUSE_NOTIFY_INVAL_*` back onto `/dev/fuse` (preventing Linux kernel `i_rwsem` deadlock!).

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use zulufs_client::{MutationOrigin, ZulufsClient};
use zulufs_common::{
    DirEntry, FileType, FlockMode, InodeAttr, InodeId, Result, SetattrReq, ZulufsError,
};

use crate::handle_table::HandleTable;
use crate::posix_ext::{
    check_fcntl_byte_range_lock, validate_readlink_target, validate_symlink_in_parent,
};

/// POSIX caller credentials supplied by FUSE `Context` (or tests).
#[derive(Debug, Clone, Copy, Default)]
pub struct VfsContext {
    pub uid: u32,
    pub gid: u32,
    pub pid: u32,
}

/// Configuration for [`ZulufsVfs`].
#[derive(Debug, Clone)]
pub struct ZulufsVfsConfig {
    /// Canonical host mountpoint path (used to validate in-mount absolute symlinks if any).
    pub mountpoint_prefix: Option<PathBuf>,
    pub entry_timeout: Duration,
    pub attr_timeout: Duration,
    pub negative_entry_timeout: Duration,
}

impl Default for ZulufsVfsConfig {
    fn default() -> Self {
        Self {
            mountpoint_prefix: None,
            entry_timeout: Duration::from_secs(1),
            attr_timeout: Duration::from_secs(1),
            negative_entry_timeout: Duration::from_secs(5),
        }
    }
}

/// Outcome of `ZulufsVfs::lookup`, distinguishing cached negative hits (for kernel negative
/// dentry caching with `Entry { inode: 0, entry_timeout }`) from found inodes.
#[derive(Debug, Clone)]
pub enum VfsLookupOutcome {
    Found(InodeAttr),
    Negative { entry_timeout: Duration },
}

/// Mutable attribute fields for `ZulufsVfs::setattr`.
#[derive(Debug, Clone, Default)]
pub struct VfsSetattr {
    pub mode: Option<u32>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub size: Option<u64>,
    pub atime_ns: Option<i64>,
    pub mtime_ns: Option<i64>,
}

/// Synthetic `statfs` summary for POSIX tools (`df`, `uv`, HuggingFace cache).
#[derive(Debug, Clone, Copy)]
pub struct VfsStatfs {
    pub blocks: u64,
    pub bfree: u64,
    pub bavail: u64,
    pub files: u64,
    pub ffree: u64,
    pub bsize: u32,
    pub namelen: u32,
    pub frsize: u32,
}

/// Platform-independent POSIX VFS engine shared by the Linux `fuse-backend-rs` adapter and tests.
pub struct ZulufsVfs {
    client: Arc<ZulufsClient>,
    handles: Arc<HandleTable>,
    config: ZulufsVfsConfig,
}

impl ZulufsVfs {
    pub fn new(client: Arc<ZulufsClient>, config: ZulufsVfsConfig) -> Arc<Self> {
        Arc::new(Self {
            client,
            handles: Arc::new(HandleTable::new()),
            config,
        })
    }

    #[inline]
    pub fn client(&self) -> &Arc<ZulufsClient> {
        &self.client
    }

    #[inline]
    pub fn handles(&self) -> &Arc<HandleTable> {
        &self.handles
    }

    #[inline]
    pub fn config(&self) -> &ZulufsVfsConfig {
        &self.config
    }

    pub async fn lookup(&self, parent: InodeId, name: &str) -> Result<VfsLookupOutcome> {
        match self.client.lookup(parent, name).await {
            Ok(attr) => {
                self.handles.record_entry(
                    parent,
                    name,
                    attr.inode_id,
                    attr.file_type == FileType::Directory,
                );
                Ok(VfsLookupOutcome::Found(attr))
            }
            Err(ZulufsError::EntryNotFound(_)) => Ok(VfsLookupOutcome::Negative {
                entry_timeout: self.config.negative_entry_timeout,
            }),
            Err(e) => Err(e),
        }
    }

    pub async fn getattr(&self, inode_id: InodeId) -> Result<InodeAttr> {
        Ok(self.client.getattr(inode_id).await?.attr)
    }

    pub async fn setattr(&self, inode_id: InodeId, set: VfsSetattr) -> Result<InodeAttr> {
        self.client
            .setattr_with_origin(
                SetattrReq {
                    inode_id,
                    mode: set.mode,
                    uid: set.uid,
                    gid: set.gid,
                    atime_ns: set.atime_ns,
                    mtime_ns: set.mtime_ns,
                    size: set.size,
                },
                MutationOrigin::Fuse,
            )
            .await
    }

    pub async fn mkdir(
        &self,
        ctx: VfsContext,
        parent: InodeId,
        name: &str,
        mode: u32,
    ) -> Result<InodeAttr> {
        let attr = self
            .client
            .mkdir_as(parent, name, mode, ctx.uid, ctx.gid, MutationOrigin::Fuse)
            .await?;
        self.handles.record_entry(parent, name, attr.inode_id, true);
        Ok(attr)
    }

    pub async fn create(
        &self,
        ctx: VfsContext,
        parent: InodeId,
        name: &str,
        mode: u32,
        open_flags: u32,
    ) -> Result<(u64, InodeAttr)> {
        let (file_handle, attr) = self
            .client
            .create_as(
                parent,
                name,
                mode,
                ctx.uid,
                ctx.gid,
                None,
                MutationOrigin::Fuse,
            )
            .await?;
        self.handles
            .record_entry(parent, name, attr.inode_id, false);
        let fh = self.handles.insert_file(file_handle, open_flags);
        Ok((fh, attr))
    }

    pub async fn open(
        &self,
        inode_id: InodeId,
        write: bool,
        trunc: bool,
        open_flags: u32,
    ) -> Result<(u64, InodeAttr)> {
        let (file_handle, resp) = self
            .client
            .open_with_origin(inode_id, write, trunc, None, MutationOrigin::Fuse)
            .await?;
        let fh = self.handles.insert_file(file_handle, open_flags);
        Ok((fh, resp.attr))
    }

    pub async fn read(&self, fh: u64, offset: u64, len: usize) -> Result<Vec<u8>> {
        let entry = self
            .handles
            .get_file(fh)
            .ok_or_else(|| ZulufsError::StaleHandle(format!("unknown fh {fh}")))?;
        self.client
            .pread_handle(&entry.file_handle, offset, len)
            .await
    }

    pub async fn write(&self, fh: u64, offset: u64, data: &[u8]) -> Result<usize> {
        let entry = self
            .handles
            .get_file(fh)
            .ok_or_else(|| ZulufsError::StaleHandle(format!("unknown fh {fh}")))?;
        self.client
            .pwrite_with_origin(&entry.file_handle, offset, data, MutationOrigin::Fuse)
            .await
    }

    pub async fn flush(&self, fh: u64) -> Result<()> {
        self.flush_with_owner(fh, None).await
    }

    pub async fn flush_with_owner(&self, fh: u64, lock_owner: Option<u64>) -> Result<()> {
        let entry = self
            .handles
            .get_file(fh)
            .ok_or_else(|| ZulufsError::StaleHandle(format!("unknown fh {fh}")))?;
        if entry.file_handle.writable {
            let _ = self
                .client
                .fsync_with_origin(&entry.file_handle, MutationOrigin::Fuse)
                .await?;
        }
        if let Some(owner) = lock_owner
            && entry.holds_flock
            && entry.lock_owner == Some(owner)
        {
            let _ = self
                .client
                .flock(entry.file_handle.inode_id, owner, FlockMode::Unlock, true)
                .await;
            self.handles.update_file_flock(fh, owner, false);
        }
        Ok(())
    }

    pub async fn fsync(&self, fh: u64, _datasync: bool) -> Result<InodeAttr> {
        let entry = self
            .handles
            .get_file(fh)
            .ok_or_else(|| ZulufsError::StaleHandle(format!("unknown fh {fh}")))?;
        self.client
            .fsync_with_origin(&entry.file_handle, MutationOrigin::Fuse)
            .await
    }

    pub async fn release(&self, fh: u64) -> Result<()> {
        let Some(entry) = self.handles.remove_file(fh) else {
            return Ok(());
        };
        if entry.holds_flock
            && let Some(owner) = entry.lock_owner
        {
            let _ = self
                .client
                .flock(entry.file_handle.inode_id, owner, FlockMode::Unlock, true)
                .await;
        }
        self.client
            .close_with_origin(&entry.file_handle, MutationOrigin::Fuse)
            .await
    }

    pub async fn opendir(&self, parent: InodeId) -> Result<u64> {
        let mut all_entries = Vec::new();
        let mut cursor = None;
        let partition_epoch = loop {
            let resp = self.client.readdir(parent, cursor, 1024).await?;
            let epoch = resp.partition_epoch;
            for ent in &resp.entries {
                if let Ok(name) = std::str::from_utf8(&ent.name) {
                    self.handles.record_entry(
                        parent,
                        name,
                        ent.inode_id,
                        ent.file_type == FileType::Directory,
                    );
                }
            }
            all_entries.extend(resp.entries);
            match resp.next_cursor {
                Some(next) => cursor = Some(next),
                None => break epoch,
            }
        };
        Ok(self
            .handles
            .insert_dir(parent, partition_epoch, all_entries))
    }

    pub fn readdir(
        &self,
        dh: u64,
        offset: u64,
        max_entries: usize,
    ) -> Result<Vec<(u64, DirEntry)>> {
        let entry = self
            .handles
            .get_dir(dh)
            .ok_or_else(|| ZulufsError::StaleHandle(format!("unknown dh {dh}")))?;
        let start = offset as usize;
        if start >= entry.entries.len() {
            return Ok(Vec::new());
        }
        let end = start.saturating_add(max_entries).min(entry.entries.len());
        Ok(entry.entries[start..end]
            .iter()
            .enumerate()
            .map(|(i, d)| ((start + i + 1) as u64, d.clone()))
            .collect())
    }

    pub async fn readdirplus(
        &self,
        dh: u64,
        offset: u64,
        max_entries: usize,
    ) -> Result<Vec<(u64, DirEntry, InodeAttr)>> {
        let slice = self.readdir(dh, offset, max_entries)?;
        let mut out = Vec::with_capacity(slice.len());
        for (next_off, de) in slice {
            if let Ok(ga) = self.client.getattr(de.inode_id).await {
                out.push((next_off, de, ga.attr));
            }
        }
        Ok(out)
    }

    pub fn releasedir(&self, dh: u64) {
        let _ = self.handles.remove_dir(dh);
    }

    pub async fn unlink(&self, parent: InodeId, name: &str) -> Result<()> {
        let removed = self.client.lookup(parent, name).await.ok();
        let removed_ino = removed.as_ref().map(|a| a.inode_id);
        self.client
            .unlink_with_origin(parent, name, removed_ino, MutationOrigin::Fuse)
            .await?;
        if let Some(ino) = removed_ino {
            self.handles.mark_inode_unlinked(ino);
        }
        self.handles.remove_entry(parent, name, removed_ino, false);
        Ok(())
    }

    pub async fn rmdir(&self, parent: InodeId, name: &str) -> Result<()> {
        let removed = self.client.lookup(parent, name).await.ok();
        let removed_ino = removed.as_ref().map(|a| a.inode_id);
        self.client
            .rmdir_with_origin(parent, name, removed_ino, MutationOrigin::Fuse)
            .await?;
        self.handles.remove_entry(parent, name, removed_ino, true);
        Ok(())
    }

    pub async fn rename(
        &self,
        src_parent: InodeId,
        src_name: &str,
        dst_parent: InodeId,
        dst_name: &str,
    ) -> Result<()> {
        let src_attr = self.client.lookup(src_parent, src_name).await?;
        // Enforce `#D064`: moving a symlink into a shallower directory MUST NOT allow it to escape!
        if src_attr.file_type == FileType::Symlink {
            let target = self.client.readlink(src_attr.inode_id).await?;
            validate_symlink_in_parent(
                &self.handles,
                dst_parent,
                &target,
                self.config.mountpoint_prefix.as_deref(),
            )?;
        }
        self.client
            .rename_with_origin(
                src_parent,
                src_name,
                dst_parent,
                dst_name,
                Some(src_attr.inode_id),
                MutationOrigin::Fuse,
            )
            .await?;
        // Evict any overwritten destination entry from `HandleTable` parent tracking before
        // recording the moved inode's new link.
        self.handles.remove_entry(dst_parent, dst_name, None, true);
        self.handles.record_rename(
            src_parent,
            src_name,
            dst_parent,
            dst_name,
            src_attr.inode_id,
            src_attr.file_type == FileType::Directory,
        );
        Ok(())
    }

    pub async fn symlink(
        &self,
        ctx: VfsContext,
        parent: InodeId,
        name: &str,
        target: &str,
    ) -> Result<InodeAttr> {
        validate_symlink_in_parent(
            &self.handles,
            parent,
            target,
            self.config.mountpoint_prefix.as_deref(),
        )?;
        let attr = self
            .client
            .symlink_as(parent, name, target, ctx.uid, ctx.gid, MutationOrigin::Fuse)
            .await?;
        self.handles
            .record_entry(parent, name, attr.inode_id, false);
        Ok(attr)
    }

    pub async fn readlink(&self, inode_id: InodeId) -> Result<String> {
        let target = self.client.readlink(inode_id).await?;
        validate_readlink_target(
            &self.handles,
            inode_id,
            &target,
            self.config.mountpoint_prefix.as_deref(),
        )?;
        Ok(target)
    }

    pub async fn link(
        &self,
        inode_id: InodeId,
        new_parent: InodeId,
        new_name: &str,
    ) -> Result<InodeAttr> {
        // Enforce `#D064`: hardlinking a deep symlink into a shallower directory MUST be validated (`P1-6`)!
        let existing = self.client.getattr(inode_id).await?.attr;
        if existing.file_type == FileType::Symlink {
            let target = self.client.readlink(inode_id).await?;
            validate_symlink_in_parent(
                &self.handles,
                new_parent,
                &target,
                self.config.mountpoint_prefix.as_deref(),
            )?;
        }
        let attr = self
            .client
            .link_with_origin(inode_id, new_parent, new_name, MutationOrigin::Fuse)
            .await?;
        self.handles
            .record_entry(new_parent, new_name, inode_id, false);
        Ok(attr)
    }

    pub async fn flock(
        &self,
        fh: u64,
        owner: u64,
        mode: FlockMode,
        nonblocking: bool,
    ) -> Result<()> {
        let entry = self
            .handles
            .get_file(fh)
            .ok_or_else(|| ZulufsError::StaleHandle(format!("unknown fh {fh}")))?;
        self.client
            .flock(entry.file_handle.inode_id, owner, mode, nonblocking)
            .await?;
        self.handles
            .update_file_flock(fh, owner, !matches!(mode, FlockMode::Unlock));
        Ok(())
    }

    /// Handles POSIX `fcntl(F_SETLK)` — allows whole-file delegation to `flock` and rejects
    /// overlapping sub-file byte-range locks with `EOPNOTSUPP` (`ADR-0006`).
    pub async fn setlk(
        &self,
        fh: u64,
        owner: u64,
        start: u64,
        end: u64,
        mode: FlockMode,
        nonblocking: bool,
    ) -> Result<()> {
        check_fcntl_byte_range_lock(start, end)?;
        self.flock(fh, owner, mode, nonblocking).await
    }

    pub fn statfs(&self) -> VfsStatfs {
        VfsStatfs {
            blocks: 1024 * 1024 * 256,
            bfree: 1024 * 1024 * 200,
            bavail: 1024 * 1024 * 200,
            files: 100_000_000,
            ffree: 99_000_000,
            bsize: 65536,
            namelen: 255,
            frsize: 4096,
        }
    }
}
