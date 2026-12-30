//! Linux `/dev/fuse` `fuse-backend-rs` driver running `FuseSession` reader loops on dedicated
//! OS threads (`std::thread::Builder`) and kernel `FUSE_NOTIFY_INVAL_INODE (2)` /
//! `FUSE_NOTIFY_INVAL_ENTRY (3)` writes on a dedicated non-Tokio OS notifier thread
//! (`ADR-0004`, `ADR-0006`, `P0-3`, `P0-4`, `P0-5`, `P1-7`).

use std::ffi::CStr;
use std::fs::File;
use std::future::Future;
use std::io;
use std::mem::ManuallyDrop;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fuse_backend_rs::abi::fuse_abi::{
    CreateIn, FsOptions, OpenOptions, SetattrValid, stat64, statvfs64,
};
use fuse_backend_rs::api::filesystem::{
    Context, DirEntry as FuseDirEntry, Entry, FileLock, FileSystem, ROOT_ID, ZeroCopyReader,
    ZeroCopyWriter,
};
use fuse_backend_rs::api::server::Server;
use fuse_backend_rs::transport::FuseSession;
use tokio::runtime::Handle;
use tokio::sync::oneshot;
use zulufs_client::FuseInvalidator;
use zulufs_common::{FileType, FlockMode, InodeAttr, InodeId, Result, ZulufsError};
use zulufs_usrbio::error_to_errno;

use crate::notify_wire::{encode_fuse_notify_inval_entry, encode_fuse_notify_inval_inode};
use crate::vfs_ops::{VfsContext, VfsLookupOutcome, VfsSetattr, ZulufsVfs};

// Compile-time guarantee that `InodeId::ROOT` maps identically to Linux FUSE `ROOT_ID == 1`!
const _: () = assert!(InodeId::ROOT.as_raw() == ROOT_ID);

fn to_io_err(err: ZulufsError) -> io::Error {
    io::Error::from_raw_os_error(error_to_errno(&err))
}

fn attr_to_stat64(attr: &InodeAttr) -> stat64 {
    // SAFETY: `stat64` is a plain POD C struct safe to zero-initialize.
    let mut st: stat64 = unsafe { std::mem::zeroed() };
    st.st_ino = attr.inode_id.as_raw();
    let ftype_bits = match attr.file_type {
        FileType::Regular => libc::S_IFREG,
        FileType::Directory => libc::S_IFDIR,
        FileType::Symlink => libc::S_IFLNK,
    };
    st.st_mode = ftype_bits | (attr.mode & 0o7777);
    st.st_nlink = attr.nlink as _;
    st.st_uid = attr.uid;
    st.st_gid = attr.gid;
    st.st_size = attr.size as _;
    st.st_blksize = 65536;
    st.st_blocks = attr.size.div_ceil(512) as _;
    st.st_atime = attr.atime_ns.div_euclid(1_000_000_000);
    st.st_atime_nsec = attr.atime_ns.rem_euclid(1_000_000_000);
    st.st_mtime = attr.mtime_ns.div_euclid(1_000_000_000);
    st.st_mtime_nsec = attr.mtime_ns.rem_euclid(1_000_000_000);
    st.st_ctime = attr.ctime_ns.div_euclid(1_000_000_000);
    st.st_ctime_nsec = attr.ctime_ns.rem_euclid(1_000_000_000);
    st
}

fn file_type_to_dt(ft: FileType) -> u32 {
    match ft {
        FileType::Regular => libc::DT_REG as u32,
        FileType::Directory => libc::DT_DIR as u32,
        FileType::Symlink => libc::DT_LNK as u32,
    }
}

fn ctx_to_vfs(ctx: &Context) -> VfsContext {
    VfsContext {
        uid: ctx.uid,
        gid: ctx.gid,
        pid: ctx.pid as u32,
    }
}

fn cstr_to_str(s: &CStr) -> io::Result<&str> {
    s.to_str()
        .map_err(|_| io::Error::from_raw_os_error(libc::EINVAL))
}

enum KernelNotifyMsg {
    InvalEntry {
        parent: u64,
        name: String,
        done_tx: oneshot::Sender<()>,
    },
    InvalInode {
        ino: u64,
        off: i64,
        len: i64,
        done_tx: oneshot::Sender<()>,
    },
    Shutdown,
}

/// Async [`FuseInvalidator`] dispatching positive Linux `FUSE_NOTIFY_INVAL_INODE (2)` /
/// `FUSE_NOTIFY_INVAL_ENTRY (3)` frames on a dedicated non-Tokio OS thread (`P0-3`, `P0-4`).
pub struct KernelFuseNotifier {
    tx: mpsc::Sender<KernelNotifyMsg>,
    notify_timeout: Duration,
}

impl KernelFuseNotifier {
    pub fn start(fuse_fd: OwnedFd) -> (Arc<Self>, JoinHandle<()>) {
        Self::try_start_with_exit_hook(fuse_fd, || {}).expect("spawn zulufs-fuse-notify thread")
    }

    pub(crate) fn try_start_with_exit_hook(
        fuse_fd: OwnedFd,
        on_exit: impl FnOnce() + Send + 'static,
    ) -> io::Result<(Arc<Self>, JoinHandle<()>)> {
        struct ExitHook<F: FnOnce()>(Option<F>);
        impl<F: FnOnce()> Drop for ExitHook<F> {
            fn drop(&mut self) {
                if let Some(f) = self.0.take() {
                    f();
                }
            }
        }

        let (tx, rx) = mpsc::channel::<KernelNotifyMsg>();
        let handle = std::thread::Builder::new()
            .name("zulufs-fuse-notify".into())
            .spawn(move || {
                // Declare `_exit_hook` before `fuse_fd` so even on panic unwind `fuse_fd` closes
                // strictly before `on_exit` runs.
                let _exit_hook = ExitHook(Some(on_exit));
                let fuse_fd = fuse_fd;
                let raw_fd = fuse_fd.as_raw_fd();
                while let Ok(msg) = rx.recv() {
                    match msg {
                        KernelNotifyMsg::InvalEntry {
                            parent,
                            name,
                            done_tx,
                        } => {
                            let frame = encode_fuse_notify_inval_entry(parent, &name);
                            write_fuse_notify(raw_fd, &frame);
                            let _ = done_tx.send(());
                        }
                        KernelNotifyMsg::InvalInode {
                            ino,
                            off,
                            len,
                            done_tx,
                        } => {
                            let frame = encode_fuse_notify_inval_inode(ino, off, len);
                            write_fuse_notify(raw_fd, &frame);
                            let _ = done_tx.send(());
                        }
                        KernelNotifyMsg::Shutdown => break,
                    }
                }
                drop(fuse_fd);
            })?;
        Ok((
            Arc::new(Self {
                tx,
                notify_timeout: Duration::from_millis(200),
            }),
            handle,
        ))
    }

    pub fn shutdown(&self) {
        let _ = self.tx.send(KernelNotifyMsg::Shutdown);
    }
}

fn write_fuse_notify(fuse_fd: libc::c_int, frame: &[u8]) {
    // SAFETY: `fuse_fd` is an open `/dev/fuse` fd owned by the notifier thread; `frame` is valid.
    let rc = unsafe { libc::write(fuse_fd, frame.as_ptr().cast::<libc::c_void>(), frame.len()) };
    if rc < 0 {
        let err = io::Error::last_os_error();
        // Kernel returns `ENOENT` when the entry/inode wasn't cached in dcache/icache (benign!).
        if err.raw_os_error() != Some(libc::ENOENT) {
            tracing::debug!(error = %err, "FUSE kernel notify returned non-ENOENT status");
        }
    }
}

impl FuseInvalidator for KernelFuseNotifier {
    fn invalidate_entry(
        &self,
        parent: InodeId,
        name: String,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            let (done_tx, done_rx) = oneshot::channel();
            if self
                .tx
                .send(KernelNotifyMsg::InvalEntry {
                    parent: parent.as_raw(),
                    name,
                    done_tx,
                })
                .is_ok()
            {
                let _ = tokio::time::timeout(self.notify_timeout, done_rx).await;
            }
        })
    }

    fn invalidate_inode(
        &self,
        inode: InodeId,
        offset: i64,
        len: i64,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            let (done_tx, done_rx) = oneshot::channel();
            if self
                .tx
                .send(KernelNotifyMsg::InvalInode {
                    ino: inode.as_raw(),
                    off: offset,
                    len,
                    done_tx,
                })
                .is_ok()
            {
                let _ = tokio::time::timeout(self.notify_timeout, done_rx).await;
            }
        })
    }
}

/// `fuse-backend-rs` `FileSystem` implementation backed by [`ZulufsVfs`] on a multi-threaded Tokio handle.
pub struct ZulufsFuseFs {
    vfs: Arc<ZulufsVfs>,
    rt: Handle,
}

impl ZulufsFuseFs {
    pub fn new(vfs: Arc<ZulufsVfs>, rt: Handle) -> Arc<Self> {
        Arc::new(Self { vfs, rt })
    }

    /// Writes `data` directly to `handle` at `offset` without allocating an intermediate staging
    /// `Vec<u8>` when the transport layer already owns a contiguous request buffer (e.g.
    /// `FUSE_OVER_IO_URING` per-CPU payload arenas).
    pub(crate) fn write_bytes(
        &self,
        _ctx: &Context,
        _inode: u64,
        handle: u64,
        offset: u64,
        data: &[u8],
    ) -> io::Result<usize> {
        self.rt
            .block_on(self.vfs.write(handle, offset, data))
            .map_err(to_io_err)
    }

    fn make_entry(&self, attr: &InodeAttr) -> Entry {
        Entry {
            inode: attr.inode_id.as_raw(),
            generation: attr.data_generation,
            attr: attr_to_stat64(attr),
            attr_flags: 0,
            attr_timeout: self.vfs.config().attr_timeout,
            entry_timeout: self.vfs.config().entry_timeout,
        }
    }
}

impl FileSystem for ZulufsFuseFs {
    type Inode = u64;
    type Handle = u64;

    fn init(&self, capable: FsOptions) -> io::Result<FsOptions> {
        let mut opts = FsOptions::empty();
        for opt in [
            FsOptions::ASYNC_READ,
            FsOptions::BIG_WRITES,
            FsOptions::MAX_PAGES,
            FsOptions::PARALLEL_DIROPS,
            FsOptions::DO_READDIRPLUS,
            FsOptions::READDIRPLUS_AUTO,
            FsOptions::FLOCK_LOCKS,
            FsOptions::POSIX_LOCKS,
        ] {
            if capable.contains(opt) {
                opts |= opt;
            }
        }
        Ok(opts)
    }

    fn lookup(&self, _ctx: &Context, parent: u64, name: &CStr) -> io::Result<Entry> {
        let name = cstr_to_str(name)?;
        match self
            .rt
            .block_on(self.vfs.lookup(InodeId::from_raw(parent), name))
            .map_err(to_io_err)?
        {
            VfsLookupOutcome::Found(attr) => Ok(self.make_entry(&attr)),
            VfsLookupOutcome::Negative { entry_timeout } => Ok(Entry {
                inode: 0,
                entry_timeout,
                ..Entry::default()
            }),
        }
    }

    fn getattr(
        &self,
        _ctx: &Context,
        inode: u64,
        _handle: Option<u64>,
    ) -> io::Result<(stat64, Duration)> {
        let attr = self
            .rt
            .block_on(self.vfs.getattr(InodeId::from_raw(inode)))
            .map_err(to_io_err)?;
        Ok((attr_to_stat64(&attr), self.vfs.config().attr_timeout))
    }

    fn setattr(
        &self,
        _ctx: &Context,
        inode: u64,
        attr: stat64,
        _handle: Option<u64>,
        valid: SetattrValid,
    ) -> io::Result<(stat64, Duration)> {
        let now_ns = || -> i64 {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos().min(i64::MAX as u128) as i64)
                .unwrap_or(0)
        };
        let atime_ns = if valid.contains(SetattrValid::ATIME_NOW) {
            Some(now_ns())
        } else if valid.contains(SetattrValid::ATIME) {
            Some(
                attr.st_atime
                    .saturating_mul(1_000_000_000)
                    .saturating_add(attr.st_atime_nsec),
            )
        } else {
            None
        };
        let mtime_ns = if valid.contains(SetattrValid::MTIME_NOW) {
            Some(now_ns())
        } else if valid.contains(SetattrValid::MTIME) {
            Some(
                attr.st_mtime
                    .saturating_mul(1_000_000_000)
                    .saturating_add(attr.st_mtime_nsec),
            )
        } else {
            None
        };
        let set = VfsSetattr {
            mode: valid
                .contains(SetattrValid::MODE)
                .then_some(attr.st_mode & 0o7777),
            uid: valid.contains(SetattrValid::UID).then_some(attr.st_uid),
            gid: valid.contains(SetattrValid::GID).then_some(attr.st_gid),
            size: valid
                .contains(SetattrValid::SIZE)
                .then_some(attr.st_size as u64),
            atime_ns,
            mtime_ns,
        };
        let out = self
            .rt
            .block_on(self.vfs.setattr(InodeId::from_raw(inode), set))
            .map_err(to_io_err)?;
        Ok((attr_to_stat64(&out), self.vfs.config().attr_timeout))
    }

    fn readlink(&self, _ctx: &Context, inode: u64) -> io::Result<Vec<u8>> {
        let target = self
            .rt
            .block_on(self.vfs.readlink(InodeId::from_raw(inode)))
            .map_err(to_io_err)?;
        Ok(target.into_bytes())
    }

    fn symlink(
        &self,
        ctx: &Context,
        linkname: &CStr,
        parent: u64,
        name: &CStr,
    ) -> io::Result<Entry> {
        let target = cstr_to_str(linkname)?;
        let name = cstr_to_str(name)?;
        let attr = self
            .rt
            .block_on(
                self.vfs
                    .symlink(ctx_to_vfs(ctx), InodeId::from_raw(parent), name, target),
            )
            .map_err(to_io_err)?;
        Ok(self.make_entry(&attr))
    }

    fn mkdir(
        &self,
        ctx: &Context,
        parent: u64,
        name: &CStr,
        mode: u32,
        umask: u32,
    ) -> io::Result<Entry> {
        let name = cstr_to_str(name)?;
        let attr = self
            .rt
            .block_on(self.vfs.mkdir(
                ctx_to_vfs(ctx),
                InodeId::from_raw(parent),
                name,
                (mode & 0o7777) & !umask,
            ))
            .map_err(to_io_err)?;
        Ok(self.make_entry(&attr))
    }

    fn unlink(&self, _ctx: &Context, parent: u64, name: &CStr) -> io::Result<()> {
        let name = cstr_to_str(name)?;
        self.rt
            .block_on(self.vfs.unlink(InodeId::from_raw(parent), name))
            .map_err(to_io_err)
    }

    fn rmdir(&self, _ctx: &Context, parent: u64, name: &CStr) -> io::Result<()> {
        let name = cstr_to_str(name)?;
        self.rt
            .block_on(self.vfs.rmdir(InodeId::from_raw(parent), name))
            .map_err(to_io_err)
    }

    fn rename(
        &self,
        _ctx: &Context,
        olddir: u64,
        oldname: &CStr,
        newdir: u64,
        newname: &CStr,
        flags: u32,
    ) -> io::Result<()> {
        if flags != 0 {
            return Err(io::Error::from_raw_os_error(libc::EINVAL));
        }
        let oldname = cstr_to_str(oldname)?;
        let newname = cstr_to_str(newname)?;
        self.rt
            .block_on(self.vfs.rename(
                InodeId::from_raw(olddir),
                oldname,
                InodeId::from_raw(newdir),
                newname,
            ))
            .map_err(to_io_err)
    }

    fn link(
        &self,
        _ctx: &Context,
        inode: u64,
        newparent: u64,
        newname: &CStr,
    ) -> io::Result<Entry> {
        let newname = cstr_to_str(newname)?;
        let attr = self
            .rt
            .block_on(self.vfs.link(
                InodeId::from_raw(inode),
                InodeId::from_raw(newparent),
                newname,
            ))
            .map_err(to_io_err)?;
        Ok(self.make_entry(&attr))
    }

    fn open(
        &self,
        _ctx: &Context,
        inode: u64,
        flags: u32,
        _fuse_flags: u32,
    ) -> io::Result<(Option<u64>, OpenOptions, Option<u32>)> {
        let acc = (flags as i32) & libc::O_ACCMODE;
        let write = acc == libc::O_WRONLY || acc == libc::O_RDWR;
        let trunc = ((flags as i32) & libc::O_TRUNC) != 0;
        let (fh, _attr) = self
            .rt
            .block_on(self.vfs.open(InodeId::from_raw(inode), write, trunc, flags))
            .map_err(to_io_err)?;
        Ok((Some(fh), OpenOptions::empty(), None))
    }

    fn create(
        &self,
        ctx: &Context,
        parent: u64,
        name: &CStr,
        args: CreateIn,
    ) -> io::Result<(Entry, Option<u64>, OpenOptions, Option<u32>)> {
        let name = cstr_to_str(name)?;
        let (fh, attr) = self
            .rt
            .block_on(self.vfs.create(
                ctx_to_vfs(ctx),
                InodeId::from_raw(parent),
                name,
                (args.mode & 0o7777) & !args.umask,
                args.flags,
            ))
            .map_err(to_io_err)?;
        Ok((self.make_entry(&attr), Some(fh), OpenOptions::empty(), None))
    }

    fn read(
        &self,
        _ctx: &Context,
        _inode: u64,
        handle: u64,
        w: &mut dyn ZeroCopyWriter,
        size: u32,
        offset: u64,
        _lock_owner: Option<u64>,
        _flags: u32,
    ) -> io::Result<usize> {
        let data = self
            .rt
            .block_on(self.vfs.read(handle, offset, size as usize))
            .map_err(to_io_err)?;
        w.write_all(&data)?;
        Ok(data.len())
    }

    fn write(
        &self,
        ctx: &Context,
        inode: u64,
        handle: u64,
        r: &mut dyn ZeroCopyReader,
        size: u32,
        offset: u64,
        _lock_owner: Option<u64>,
        _delayed_write: bool,
        _flags: u32,
        _fuse_flags: u32,
    ) -> io::Result<usize> {
        let mut buf = vec![0u8; size as usize];
        let mut read_n = 0usize;
        while read_n < buf.len() {
            let n = r.read(&mut buf[read_n..])?;
            if n == 0 {
                break;
            }
            read_n += n;
        }
        self.write_bytes(ctx, inode, handle, offset, &buf[..read_n])
    }

    fn flush(&self, _ctx: &Context, _inode: u64, handle: u64, lock_owner: u64) -> io::Result<()> {
        self.rt
            .block_on(self.vfs.flush_with_owner(handle, Some(lock_owner)))
            .map_err(to_io_err)
    }

    fn fsync(&self, _ctx: &Context, _inode: u64, datasync: bool, handle: u64) -> io::Result<()> {
        let _ = self
            .rt
            .block_on(self.vfs.fsync(handle, datasync))
            .map_err(to_io_err)?;
        Ok(())
    }

    fn release(
        &self,
        _ctx: &Context,
        _inode: u64,
        _flags: u32,
        handle: u64,
        _flush: bool,
        _flock_release: bool,
        _lock_owner: Option<u64>,
    ) -> io::Result<()> {
        self.rt
            .block_on(self.vfs.release(handle))
            .map_err(to_io_err)
    }

    fn statfs(&self, _ctx: &Context, _inode: u64) -> io::Result<statvfs64> {
        let s = self.vfs.statfs();
        // SAFETY: `statvfs64` is a plain POD C struct safe to zero-initialize.
        let mut out: statvfs64 = unsafe { std::mem::zeroed() };
        out.f_blocks = s.blocks;
        out.f_bfree = s.bfree;
        out.f_bavail = s.bavail;
        out.f_files = s.files;
        out.f_ffree = s.ffree;
        out.f_bsize = s.bsize as _;
        out.f_namemax = s.namelen as _;
        out.f_frsize = s.frsize as _;
        Ok(out)
    }

    fn opendir(
        &self,
        _ctx: &Context,
        inode: u64,
        _flags: u32,
    ) -> io::Result<(Option<u64>, OpenOptions)> {
        let dh = self
            .rt
            .block_on(self.vfs.opendir(InodeId::from_raw(inode)))
            .map_err(to_io_err)?;
        Ok((Some(dh), OpenOptions::empty()))
    }

    fn readdir(
        &self,
        _ctx: &Context,
        _inode: u64,
        handle: u64,
        _size: u32,
        offset: u64,
        add_entry: &mut dyn FnMut(FuseDirEntry) -> io::Result<usize>,
    ) -> io::Result<()> {
        let items = self.vfs.readdir(handle, offset, 256).map_err(to_io_err)?;
        for (next_off, de) in items {
            let entry = FuseDirEntry {
                ino: de.inode_id.as_raw(),
                offset: next_off,
                type_: file_type_to_dt(de.file_type),
                name: de.name.as_ref(),
            };
            if add_entry(entry)? == 0 {
                break;
            }
        }
        Ok(())
    }

    fn readdirplus(
        &self,
        _ctx: &Context,
        _inode: u64,
        handle: u64,
        _size: u32,
        offset: u64,
        add_entry: &mut dyn FnMut(FuseDirEntry, Entry) -> io::Result<usize>,
    ) -> io::Result<()> {
        let items = self
            .rt
            .block_on(self.vfs.readdirplus(handle, offset, 128))
            .map_err(to_io_err)?;
        for (next_off, de, attr) in items {
            let fde = FuseDirEntry {
                ino: de.inode_id.as_raw(),
                offset: next_off,
                type_: file_type_to_dt(de.file_type),
                name: de.name.as_ref(),
            };
            if add_entry(fde, self.make_entry(&attr))? == 0 {
                break;
            }
        }
        Ok(())
    }

    fn releasedir(&self, _ctx: &Context, _inode: u64, _flags: u32, handle: u64) -> io::Result<()> {
        self.vfs.releasedir(handle);
        Ok(())
    }

    fn getlk(
        &self,
        _ctx: &Context,
        _inode: u64,
        _handle: u64,
        _owner: u64,
        _lock: FileLock,
        _flags: u32,
    ) -> io::Result<FileLock> {
        Err(io::Error::from_raw_os_error(libc::EOPNOTSUPP))
    }

    fn setlk(
        &self,
        _ctx: &Context,
        _inode: u64,
        handle: u64,
        owner: u64,
        lock: FileLock,
        _flags: u32,
    ) -> io::Result<()> {
        let mode = match lock.lock_type as i32 {
            libc::F_RDLCK => FlockMode::Shared,
            libc::F_WRLCK => FlockMode::Exclusive,
            libc::F_UNLCK => FlockMode::Unlock,
            _ => return Err(io::Error::from_raw_os_error(libc::EINVAL)),
        };
        self.rt
            .block_on(
                self.vfs
                    .setlk(handle, owner, lock.start, lock.end, mode, true),
            )
            .map_err(to_io_err)
    }

    fn setlkw(
        &self,
        ctx: &Context,
        inode: u64,
        handle: u64,
        owner: u64,
        lock: FileLock,
        flags: u32,
    ) -> io::Result<()> {
        self.setlk(ctx, inode, handle, owner, lock, flags)
    }
}

/// Pre-constructed Linux `FuseSession` created during the `Start-Before-Drain` pre-warm window
/// while the outgoing Mount Daemon is still serving `/dev/fuse` (`R4 P0-1`), preventing any
/// `canonicalize()`/`is_dir()` self-deadlock on the mountpoint during the `< 50 ms` cutover!
pub struct StandbyFuseSession {
    session: FuseSession,
    allow_other: bool,
}

impl StandbyFuseSession {
    pub fn prepare_during_prewarm(mountpoint: &Path) -> Result<Self> {
        Self::prepare_during_prewarm_with_options(mountpoint, false)
    }

    pub fn prepare_during_prewarm_with_options(
        mountpoint: &Path,
        allow_other: bool,
    ) -> Result<Self> {
        let mut session = FuseSession::new(mountpoint, "zulufs", "zulufs", false).map_err(|e| {
            ZulufsError::Io(io::Error::other(format!("FuseSession::new failed: {e}")))
        })?;
        session.set_allow_other(allow_other);
        Ok(Self {
            session,
            allow_other,
        })
    }
}

enum FuseTransportRuntime {
    FuseDev {
        session: ManuallyDrop<FuseSession>,
        detached: bool,
        worker_threads: Vec<JoinHandle<()>>,
    },
    Uring(crate::fuse_uring::FuseUringRuntime),
}

/// Live handle to a mounted Linux `/dev/fuse` or `6.14+` `FUSE_OVER_IO_URING` filesystem and its
/// dedicated OS worker threads.
pub struct FuseMountHandle {
    notifier: Arc<KernelFuseNotifier>,
    notify_thread: Option<JoinHandle<()>>,
    transport: FuseTransportRuntime,
}

impl FuseMountHandle {
    pub(crate) fn from_uring_runtime(
        notifier: Arc<KernelFuseNotifier>,
        notify_thread: JoinHandle<()>,
        runtime: crate::fuse_uring::FuseUringRuntime,
    ) -> Self {
        Self {
            notifier,
            notify_thread: Some(notify_thread),
            transport: FuseTransportRuntime::Uring(runtime),
        }
    }

    /// Returns `true` when this mount is backed by Linux `6.14+` per-CPU `FUSE_OVER_IO_URING`.
    pub fn is_uring(&self) -> bool {
        matches!(self.transport, FuseTransportRuntime::Uring(_))
    }

    /// Number of active worker threads (`/dev/fuse` channels or per-CPU `io_uring` queues).
    pub fn worker_count(&self) -> usize {
        match &self.transport {
            FuseTransportRuntime::FuseDev { worker_threads, .. } => worker_threads.len(),
            FuseTransportRuntime::Uring(runtime) => runtime.queue_count(),
        }
    }

    /// Returns the first fatal runtime transport error observed on a `FUSE_OVER_IO_URING` mount,
    /// or `None` if healthy (or when running over standard `/dev/fuse`).
    pub fn fatal_error(&self) -> Option<Arc<ZulufsError>> {
        match &self.transport {
            FuseTransportRuntime::FuseDev { .. } => None,
            FuseTransportRuntime::Uring(runtime) => runtime.fatal_error(),
        }
    }

    /// Waits until a `FUSE_OVER_IO_URING` mount encounters a fatal runtime transport error.
    /// Cancel-safe for use in `tokio::select!`.
    pub async fn wait_fatal_error(&self) -> Arc<ZulufsError> {
        match &self.transport {
            FuseTransportRuntime::FuseDev { .. } => std::future::pending().await,
            FuseTransportRuntime::Uring(runtime) => runtime.wait_fatal_error().await,
        }
    }

    fn stop_threads(&mut self) {
        self.notifier.shutdown();
        match &mut self.transport {
            FuseTransportRuntime::FuseDev {
                session,
                worker_threads,
                ..
            } => {
                let _ = session.wake();
                for w in worker_threads.drain(..) {
                    let _ = w.join();
                }
            }
            FuseTransportRuntime::Uring(runtime) => {
                runtime.stop_and_join();
            }
        }
        if let Some(nt) = self.notify_thread.take() {
            let _ = nt.join();
        }
    }

    /// Clones `/dev/fuse` FD for registration with `zulufs-fd-holder` (`ADR-0007`).
    /// Hard-rejected on `FUSE_OVER_IO_URING` mounts because per-CPU rings cannot transfer across `exec`.
    pub fn try_clone_fuse_fd(&self) -> Result<OwnedFd> {
        let session = match &self.transport {
            FuseTransportRuntime::FuseDev { session, .. } => session,
            FuseTransportRuntime::Uring(_) => {
                return Err(ZulufsError::InvalidArgument(
                    "--fuse-uring mounts cannot register /dev/fuse with zulufs-fd-holder (ADR-0007)"
                        .into(),
                ));
            }
        };
        let f = session
            .get_fuse_file()
            .ok_or_else(|| ZulufsError::Io(io::Error::other("FuseSession missing /dev/fuse fd")))?
            .try_clone()?;
        Ok(OwnedFd::from(f))
    }

    /// Detaches `/dev/fuse` for `< 50 ms` `SIGHUP` graceful handoff WITHOUT calling `umount()`!
    /// Swaps the session's inner file to `/dev/null` so the outgoing daemon releases its `/dev/fuse`
    /// descriptor immediately and `FuseSession::drop` never unmounts the live mountpoint (`R4 P2-2`).
    pub fn detach_for_handoff(mut self) -> Result<OwnedFd> {
        if self.is_uring() {
            return Err(ZulufsError::InvalidArgument(
                "--fuse-uring mounts cannot detach /dev/fuse for live SIGHUP handoff (ADR-0007)"
                    .into(),
            ));
        }
        self.stop_threads();
        let cloned = self.try_clone_fuse_fd()?;
        let devnull = File::open("/dev/null")?;
        if let FuseTransportRuntime::FuseDev {
            session, detached, ..
        } = &mut self.transport
        {
            session.set_fuse_file(devnull);
            *detached = true;
        }
        Ok(cloned)
    }

    pub fn unmount(mut self) -> Result<()> {
        self.stop_threads();
        match &mut self.transport {
            FuseTransportRuntime::FuseDev { session, .. } => session
                .umount()
                .map_err(|e| ZulufsError::Io(io::Error::other(format!("FUSE umount failed: {e}")))),
            FuseTransportRuntime::Uring(runtime) => runtime.umount(),
        }
    }
}

impl Drop for FuseMountHandle {
    fn drop(&mut self) {
        self.stop_threads();
        match &mut self.transport {
            FuseTransportRuntime::FuseDev {
                session, detached, ..
            } => {
                if !*detached {
                    // SAFETY: `session` is never accessed again and is dropped at most once when `!detached`.
                    unsafe {
                        ManuallyDrop::drop(session);
                    }
                }
            }
            FuseTransportRuntime::Uring(runtime) => {
                let _ = runtime.umount();
            }
        }
    }
}

fn spawn_fuse_workers(
    vfs: Arc<ZulufsVfs>,
    session: FuseSession,
    threads: usize,
    rt: Handle,
) -> Result<FuseMountHandle> {
    let notify_fd = session
        .get_fuse_file()
        .ok_or_else(|| {
            ZulufsError::Io(io::Error::other("mounted FuseSession missing /dev/fuse fd"))
        })?
        .try_clone()?;
    let (notifier, notify_thread) = KernelFuseNotifier::start(OwnedFd::from(notify_fd));
    let client_for_coherence = Arc::clone(vfs.client());

    let fs = ZulufsFuseFs::new(vfs, rt);
    let server = Arc::new(Server::new(fs));
    let mut worker_threads = Vec::with_capacity(threads.max(1));
    let mut handle = FuseMountHandle {
        notifier,
        notify_thread: Some(notify_thread),
        transport: FuseTransportRuntime::FuseDev {
            session: ManuallyDrop::new(session),
            detached: false,
            worker_threads: Vec::new(),
        },
    };
    for idx in 0..threads.max(1) {
        let mut chan = match &handle.transport {
            FuseTransportRuntime::FuseDev { session, .. } => {
                session.new_channel().map_err(|e| {
                    ZulufsError::Io(io::Error::other(format!("FuseSession::new_channel: {e}")))
                })?
            }
            FuseTransportRuntime::Uring(_) => unreachable!(),
        };
        let srv = Arc::clone(&server);
        let h = std::thread::Builder::new()
            .name(format!("zulufs-fuse-worker-{idx}"))
            .spawn(move || {
                while let Ok(Some((reader, writer))) = chan.get_request() {
                    let _ = srv.handle_message(reader, writer.into(), None, None);
                }
            })
            .map_err(|err| {
                if let FuseTransportRuntime::FuseDev {
                    worker_threads: ref mut wt,
                    ..
                } = handle.transport
                {
                    *wt = std::mem::take(&mut worker_threads);
                }
                ZulufsError::Io(err)
            })?;
        worker_threads.push(h);
    }
    if let FuseTransportRuntime::FuseDev {
        worker_threads: ref mut wt,
        ..
    } = handle.transport
    {
        *wt = worker_threads;
    }

    // Register notifier ONLY once all worker threads have spawned so partial-startup errors
    // cleanly drop `handle` (stopping started threads & unmounting) with zero leaked Arcs!
    client_for_coherence
        .coherence()
        .register_fuse_invalidator(Arc::clone(&handle.notifier) as Arc<dyn FuseInvalidator>);

    Ok(handle)
}

/// Mounts `vfs` onto `mountpoint` via `/dev/fuse` (`fuse-backend-rs`), spawns `threads` dedicated
/// OS worker threads (NEVER Tokio workers, `P1-7`), and registers [`KernelFuseNotifier`] on
/// `vfs.client().coherence()`.
pub fn mount_and_serve_fuse(
    vfs: Arc<ZulufsVfs>,
    mountpoint: &Path,
    threads: usize,
    rt: Handle,
) -> Result<FuseMountHandle> {
    mount_and_serve_fuse_with_options(vfs, mountpoint, threads, false, rt)
}

/// Escapes special path characters matching Linux `fs/seq_file.c:mangle_path` in `/proc/self/mountinfo`.
pub(crate) fn mangle_mountinfo_path(path: &Path) -> Vec<u8> {
    let mut out = Vec::with_capacity(path.as_os_str().as_bytes().len());
    for &b in path.as_os_str().as_bytes() {
        match b {
            b' ' => out.extend_from_slice(br"\040"),
            b'\t' => out.extend_from_slice(br"\011"),
            b'\n' => out.extend_from_slice(br"\012"),
            b'\\' => out.extend_from_slice(br"\134"),
            _ => out.push(b),
        }
    }
    out
}

/// Parses `/proc/self/mountinfo` and returns `true` iff the topmost FUSE mount (`maj == 0`,
/// `fs_type` `fuse` or `fuse.*`) at `mountpoint` has the exact `default_permissions` superblock
/// mount option enabled.
pub fn mountinfo_has_fuse_default_permissions(mountinfo: &[u8], mountpoint: &Path) -> bool {
    let target = mangle_mountinfo_path(mountpoint);
    let mut matched_has_default_perms = None;
    for line in mountinfo.split(|&b| b == b'\n') {
        if line.is_empty() {
            continue;
        }
        let Some(sep_pos) = line.windows(3).position(|w| w == b" - ") else {
            continue;
        };
        let left = &line[..sep_pos];
        let right = &line[sep_pos + 3..];
        let mut right_fields = right.split(|&b| b == b' ');
        let Some(fs_type) = right_fields.next() else {
            continue;
        };
        let _source = right_fields.next();
        let Some(super_opts) = right_fields.next() else {
            continue;
        };
        if fs_type != b"fuse" && !fs_type.starts_with(b"fuse.") {
            continue;
        }
        let mut left_fields = left.split(|&b| b == b' ');
        let _mount_id = left_fields.next();
        let _parent_id = left_fields.next();
        let Some(maj_min) = left_fields.next() else {
            continue;
        };
        let _root = left_fields.next();
        let Some(mp_field) = left_fields.next() else {
            continue;
        };
        if mp_field != target.as_slice() || !maj_min.starts_with(b"0:") {
            continue;
        }
        matched_has_default_perms = Some(
            super_opts
                .split(|&b| b == b',')
                .any(|opt| opt == b"default_permissions"),
        );
    }
    matched_has_default_perms.unwrap_or(false)
}

/// Fail-closed verification that `/proc/self/mountinfo` reports kernel `default_permissions` on
/// the topmost FUSE mount at `mountpoint` without invoking `stat()` on the mountpoint.
pub(crate) fn verify_fuse_mount_default_permissions(mountpoint: &Path) -> Result<()> {
    let data = std::fs::read("/proc/self/mountinfo").map_err(ZulufsError::Io)?;
    if !mountinfo_has_fuse_default_permissions(&data, mountpoint) {
        return Err(ZulufsError::PermissionDenied(format!(
            "refusing to serve FUSE mount {} with allow_other without kernel default_permissions",
            mountpoint.display()
        )));
    }
    Ok(())
}

/// Mounts `vfs` onto `mountpoint` via `/dev/fuse` with explicit `allow_other` FUSE option (needed
/// for Kubernetes non-root Pods accessing bind-mounted subpaths under the root-owned `Mount Daemon`
/// FUSE mount). `fuse-backend-rs` passes `default_permissions` on mount so the Linux VFS enforces
/// POSIX UID/GID/supplementary-group (`fsGroup`)/mode/sticky-bit checks; when `allow_other` is
/// `true`, this function verifies `default_permissions` fail-closed against `/proc/self/mountinfo`
/// before serving requests.
pub fn mount_and_serve_fuse_with_options(
    vfs: Arc<ZulufsVfs>,
    mountpoint: &Path,
    threads: usize,
    allow_other: bool,
    rt: Handle,
) -> Result<FuseMountHandle> {
    let mut session = FuseSession::new(mountpoint, "zulufs", "zulufs", false)
        .map_err(|e| ZulufsError::Io(io::Error::other(format!("FuseSession::new failed: {e}"))))?;
    session.set_allow_other(allow_other);
    session.mount().map_err(|e| {
        ZulufsError::Io(io::Error::other(format!("FuseSession::mount failed: {e}")))
    })?;
    if allow_other && let Err(err) = verify_fuse_mount_default_permissions(session.mountpoint()) {
        let _ = session.umount();
        return Err(err);
    }
    spawn_fuse_workers(vfs, session, threads, rt)
}

/// Adopts an already-mounted `/dev/fuse` FD claimed from `zulufs-fd-holder` onto a pre-warmed
/// [`StandbyFuseSession`], verifying kernel `default_permissions` when `allow_other` is enabled
/// and enforcing `O_NONBLOCK` (`F_GETFL`/`F_SETFL | O_NONBLOCK`) before attaching worker channels
/// (`ADR-0007`, `R4 P0-1`).
pub fn adopt_and_serve_fuse(
    vfs: Arc<ZulufsVfs>,
    mut prepared: StandbyFuseSession,
    fuse_fd: OwnedFd,
    threads: usize,
    rt: Handle,
) -> Result<FuseMountHandle> {
    if prepared.allow_other {
        // Reading `/proc/self/mountinfo` does not `stat()` the mountpoint, avoiding self-deadlock.
        verify_fuse_mount_default_permissions(prepared.session.mountpoint())?;
    }
    let raw = fuse_fd.as_raw_fd();
    // SAFETY: `fcntl(F_GETFL/F_SETFL)` modifies file status flags on the owned `/dev/fuse` fd.
    unsafe {
        let flags = libc::fcntl(raw, libc::F_GETFL);
        if flags < 0 {
            return Err(ZulufsError::Io(io::Error::last_os_error()));
        }
        if libc::fcntl(raw, libc::F_SETFL, flags | libc::O_NONBLOCK) < 0 {
            return Err(ZulufsError::Io(io::Error::last_os_error()));
        }
    }
    prepared.session.set_fuse_file(File::from(fuse_fd));
    spawn_fuse_workers(vfs, prepared.session, threads, rt)
}

#[cfg(test)]
mod tests {
    use super::mountinfo_has_fuse_default_permissions;
    use std::path::Path;

    #[test]
    fn mountinfo_default_permissions_checks_exact_token_escapes_and_overmounts() {
        let ok_mountinfo = b"\
51 29 0:42 / /var/lib/zulufs/mnt rw,nosuid,nodev - fuse.zulufs zulufs rw,user_id=0,group_id=0,default_permissions,allow_other\n";
        assert!(mountinfo_has_fuse_default_permissions(
            ok_mountinfo,
            Path::new("/var/lib/zulufs/mnt")
        ));

        let missing_default_perms = b"\
51 29 0:42 / /var/lib/zulufs/mnt rw,nosuid,nodev - fuse.zulufs zulufs rw,user_id=0,group_id=0,allow_other\n";
        assert!(!mountinfo_has_fuse_default_permissions(
            missing_default_perms,
            Path::new("/var/lib/zulufs/mnt")
        ));

        // Overmount where earlier entry has default_permissions but topmost entry lacks it -> false.
        let overmount_downgrade = b"\
51 29 0:42 / /mnt/zulufs rw,nosuid - fuse.zulufs zulufs rw,default_permissions,allow_other\n\
52 29 0:54 / /mnt/zulufs rw,nosuid - fuse zulufs rw,allow_other\n";
        assert!(!mountinfo_has_fuse_default_permissions(
            overmount_downgrade,
            Path::new("/mnt/zulufs")
        ));

        // Overmount where earlier entry lacks default_permissions but topmost entry enables it -> true.
        let overmount_upgrade = b"\
51 29 0:42 / /mnt/zulufs rw,nosuid - fuse.zulufs zulufs rw,allow_other\n\
52 29 0:54 / /mnt/zulufs rw,nosuid - fuse.zulufs zulufs rw,default_permissions,allow_other\n";
        assert!(mountinfo_has_fuse_default_permissions(
            overmount_upgrade,
            Path::new("/mnt/zulufs")
        ));

        // Escaped mountpoint path (\040, \011, \134).
        let escaped = b"\
53 29 0:61 / /mnt/dir\\040with\\011tab\\134slash rw,nosuid - fuse.zulufs zulufs rw,default_permissions,allow_other\n";
        assert!(mountinfo_has_fuse_default_permissions(
            escaped,
            Path::new("/mnt/dir with\ttab\\slash")
        ));

        // Exact token matching must reject substring decoys.
        let decoy_tokens = b"\
54 29 0:62 / /mnt/decoy rw,nosuid - fuse.zulufs zulufs rw,no_default_permissions,default_permissions_extra,allow_other\n";
        assert!(!mountinfo_has_fuse_default_permissions(
            decoy_tokens,
            Path::new("/mnt/decoy")
        ));

        // Non-FUSE fstype or non-zero major device must be rejected.
        let wrong_fs_and_dev = b"\
55 29 0:77 / /mnt/ext4 rw,relatime - ext4 /dev/vdb rw,default_permissions\n\
56 29 254:9 / /mnt/nonzero rw,nosuid - fuse.zulufs zulufs rw,default_permissions,allow_other\n";
        assert!(!mountinfo_has_fuse_default_permissions(
            wrong_fs_and_dev,
            Path::new("/mnt/ext4")
        ));
        assert!(!mountinfo_has_fuse_default_permissions(
            wrong_fs_and_dev,
            Path::new("/mnt/nonzero")
        ));
    }
}
