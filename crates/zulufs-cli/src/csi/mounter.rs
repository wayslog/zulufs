//! Host bind-mount abstraction (`MountOps`) and production Linux `mount(2)` / `umount2(2)`
//! implementation with `/proc/self/mountinfo` idempotency detection.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use zulufs_common::{Result, ZulufsError};

/// Per-volume Linux VFS bind-mount flags honored by `csi.zulufs.io`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BindMountOptions {
    pub readonly: bool,
    pub noexec: bool,
    pub nosuid: bool,
    pub nodev: bool,
    pub noatime: bool,
    pub nodiratime: bool,
    pub relatime: bool,
    pub strictatime: bool,
}

impl BindMountOptions {
    /// Constructs options with only `readonly` toggled.
    pub const fn with_readonly(readonly: bool) -> Self {
        Self {
            readonly,
            noexec: false,
            nosuid: false,
            nodev: false,
            noatime: false,
            nodiratime: false,
            relatime: false,
            strictatime: false,
        }
    }

    /// Returns `true` if any per-volume flag requires an `MS_BIND | MS_REMOUNT`.
    pub const fn needs_remount(self) -> bool {
        self.readonly
            || self.noexec
            || self.nosuid
            || self.nodev
            || self.noatime
            || self.nodiratime
            || self.relatime
            || self.strictatime
    }

    /// Returns `true` if any flag other than `readonly` is requested.
    pub const fn has_non_readonly_flags(self) -> bool {
        self.noexec
            || self.nosuid
            || self.nodev
            || self.noatime
            || self.nodiratime
            || self.relatime
            || self.strictatime
    }
}

/// Result of validating CSI `MountVolume.mount_flags`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ParsedCsiMountFlags {
    pub options: BindMountOptions,
    pub explicit_rw: bool,
}

/// Validates and parses CSI `MountVolume.mount_flags` (supporting comma-separated entries).
///
/// Rejects empty tokens, conflicting flags (`ro`+`rw`, multiple atime modes), and any unsupported
/// flag (including `nosymfollow`, because USRBIO resolves in-volume symlinks).
pub fn parse_csi_mount_flags(
    raw_flags: &[String],
) -> std::result::Result<ParsedCsiMountFlags, String> {
    let mut parsed = ParsedCsiMountFlags::default();
    for entry in raw_flags {
        if entry.is_empty() {
            return Err("unsupported empty mount_flag".into());
        }
        for tok in entry.split(',') {
            if tok.is_empty() {
                return Err(format!("unsupported empty mount_flag segment in '{entry}'"));
            }
            match tok {
                "ro" => parsed.options.readonly = true,
                "rw" => parsed.explicit_rw = true,
                "noexec" => parsed.options.noexec = true,
                "nosuid" => parsed.options.nosuid = true,
                "nodev" => parsed.options.nodev = true,
                "noatime" => parsed.options.noatime = true,
                "nodiratime" => parsed.options.nodiratime = true,
                "relatime" => parsed.options.relatime = true,
                "strictatime" => parsed.options.strictatime = true,
                other => {
                    return Err(format!("unsupported mount_flag '{other}'"));
                }
            }
        }
    }
    if parsed.options.readonly && parsed.explicit_rw {
        return Err("conflicting mount_flags 'ro' and 'rw'".into());
    }
    let atime_count = u8::from(parsed.options.noatime)
        + u8::from(parsed.options.relatime)
        + u8::from(parsed.options.strictatime);
    if atime_count > 1 {
        return Err(
            "conflicting atime mount_flags: specify at most one of noatime, relatime, or strictatime"
                .into(),
        );
    }
    Ok(parsed)
}

/// Returns `true` if `actual_opts` parsed from `/proc/self/mountinfo` satisfies `requested`.
pub fn mount_options_match(actual_opts: &[String], requested: BindMountOptions) -> bool {
    if mount_options_is_readonly(actual_opts) != requested.readonly {
        return false;
    }
    if requested.noexec && !actual_opts.iter().any(|o| o == "noexec") {
        return false;
    }
    if requested.nosuid && !actual_opts.iter().any(|o| o == "nosuid") {
        return false;
    }
    if requested.nodev && !actual_opts.iter().any(|o| o == "nodev") {
        return false;
    }
    if requested.nodiratime && !actual_opts.iter().any(|o| o == "nodiratime") {
        return false;
    }
    if requested.noatime && !actual_opts.iter().any(|o| o == "noatime") {
        return false;
    }
    if requested.relatime && !actual_opts.iter().any(|o| o == "relatime") {
        return false;
    }
    if requested.strictatime
        && actual_opts
            .iter()
            .any(|o| o == "noatime" || o == "relatime")
    {
        return false;
    }
    true
}

/// Host mount operations required by [`crate::csi::CsiNodeService`] to bind-mount volume subpaths
/// from the node-shared `Mount Daemon` FUSE mountpoint and per-Pod `usrbio.sock` listeners.
pub trait MountOps: Send + Sync {
    /// Returns `true` if `target` is currently an active mountpoint.
    fn is_mountpoint(&self, target: &Path) -> Result<bool>;

    /// Returns `true` if `target` is an active mountpoint backed by the same underlying directory
    /// or file inode as `source`. Used to prevent binding from an unrelated host mountpoint (e.g.
    /// `/` or another tenant's staging path) and to verify mount identity across plugin restarts.
    fn is_bind_mount_of(&self, source: &Path, target: &Path) -> Result<bool>;

    /// Returns `Some(true)` if `target` is actively mounted read-only (`ro`), `Some(false)` if
    /// mounted read-write (`rw`), or `None` if `target` is not mounted or mount flags are unknown.
    fn mount_is_readonly(&self, target: &Path) -> Result<Option<bool>> {
        let _ = target;
        Ok(None)
    }

    /// Returns `Some(true)` if `target` is actively mounted matching `options`, `Some(false)` if
    /// mounted with conflicting options, or `None` if unmounted or unknown.
    fn mount_matches_options(
        &self,
        target: &Path,
        options: BindMountOptions,
    ) -> Result<Option<bool>> {
        if !options.has_non_readonly_flags() {
            return Ok(self
                .mount_is_readonly(target)?
                .map(|actual_ro| actual_ro == options.readonly));
        }
        let _ = target;
        Ok(None)
    }

    /// Marks `target` as `MS_SLAVE` (Linux mount propagation) so child submounts (such as per-Pod
    /// `usrbio.sock` file bind-mounts) never propagate into a shared peer group across sibling
    /// RWX Pods. No-op by default for non-Linux / in-memory test mounters.
    fn make_slave(&self, target: &Path) -> Result<()> {
        let _ = target;
        Ok(())
    }

    /// Bind-mounts `source` (directory or regular/socket file) onto `target`.
    /// When `readonly` is `true`, remounts `target` read-only (`MS_BIND | MS_REMOUNT | MS_RDONLY`)
    /// while preserving existing per-mount VFS flags.
    /// Must be idempotent when `target` is already mounted.
    fn bind_mount(&self, source: &Path, target: &Path, readonly: bool) -> Result<()>;

    /// Bind-mounts `source` onto `target` and enforces per-volume [`BindMountOptions`] via
    /// `MS_BIND | MS_REMOUNT` when needed.
    fn bind_mount_with_options(
        &self,
        source: &Path,
        target: &Path,
        options: BindMountOptions,
    ) -> Result<()> {
        if options.has_non_readonly_flags() {
            return Err(ZulufsError::UnsupportedOperation(
                "per-volume bind mount flags are not supported by this mounter".into(),
            ));
        }
        self.bind_mount(source, target, options.readonly)
    }

    /// Unmounts `target`. Must be idempotent if `target` is already unmounted or absent.
    fn unmount(&self, target: &Path) -> Result<()>;

    /// Lazily detaches `target` (`MNT_DETACH | UMOUNT_NOFOLLOW` on Linux) when a normal unmount
    /// fails because a dead/aborted FUSE mount prevents child submount traversal (`ENOTCONN`).
    /// Must be idempotent if `target` is already unmounted or absent.
    fn detach_unmount(&self, target: &Path) -> Result<()> {
        self.unmount(target)
    }

    /// Returns `true` if `target` is a stale/aborted mountpoint (e.g. Linux FUSE returning
    /// `ENOTCONN` after an unexpected `Mount Daemon` crash). Probes `read_dir` on non-symlink
    /// directories too so an aborted FUSE superblock is detected immediately even while Linux
    /// `icache` still caches `stat`/`lstat` attributes within `attr_timeout`.
    fn is_stale_mount(&self, target: &Path) -> bool {
        match std::fs::symlink_metadata(target) {
            Err(e) => e.raw_os_error() == Some(libc::ENOTCONN),
            Ok(meta) if meta.is_dir() => matches!(
                std::fs::read_dir(target),
                Err(e) if e.raw_os_error() == Some(libc::ENOTCONN)
            ),
            Ok(_) => false,
        }
    }
}

/// Returns the default platform [`MountOps`] implementation (`LinuxMounter` on Linux,
/// [`UnsupportedMounter`] on non-Linux hosts).
pub fn default_platform_mounter() -> Arc<dyn MountOps> {
    #[cfg(target_os = "linux")]
    {
        Arc::new(LinuxMounter)
    }
    #[cfg(not(target_os = "linux"))]
    {
        Arc::new(UnsupportedMounter)
    }
}

/// Fallback [`MountOps`] on non-Linux operating systems where Linux `mount --bind` is unavailable.
#[derive(Debug, Default, Clone, Copy)]
pub struct UnsupportedMounter;

impl MountOps for UnsupportedMounter {
    fn is_mountpoint(&self, _target: &Path) -> Result<bool> {
        Ok(false)
    }

    fn is_bind_mount_of(&self, _source: &Path, _target: &Path) -> Result<bool> {
        Ok(false)
    }

    fn bind_mount(&self, _source: &Path, _target: &Path, _readonly: bool) -> Result<()> {
        Err(ZulufsError::UnsupportedOperation(
            "Linux mount --bind is only supported on Linux worker nodes".into(),
        ))
    }

    fn unmount(&self, _target: &Path) -> Result<()> {
        Err(ZulufsError::UnsupportedOperation(
            "Linux umount is only supported on Linux worker nodes".into(),
        ))
    }
}

/// Unescapes octal escape sequences (`\040`, `\011`, `\012`, `\134`, etc.) used in
/// Linux `/proc/self/mountinfo` path fields.
pub fn unescape_mountinfo_path(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\'
            && i + 3 < bytes.len()
            && (b'0'..=b'3').contains(&bytes[i + 1])
            && (b'0'..=b'7').contains(&bytes[i + 2])
            && (b'0'..=b'7').contains(&bytes[i + 3])
        {
            let val =
                ((bytes[i + 1] - b'0') << 6) | ((bytes[i + 2] - b'0') << 3) | (bytes[i + 3] - b'0');
            out.push(val);
            i += 4;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub(crate) fn normalize_path(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for comp in path.components() {
        normalized.push(comp.as_os_str());
    }
    if normalized.as_os_str().is_empty() {
        path.to_path_buf()
    } else {
        normalized
    }
}

fn normalize_mount_path(path: &Path) -> String {
    normalize_path(path).to_string_lossy().into_owned()
}

/// Resolves symlinks in `target`'s parent directory ONLY, preserving `target`'s final path
/// component verbatim so a trailing symlink (e.g. `<target_path>/usrbio.sock -> .`) is NEVER
/// followed into a mounted parent directory during `/proc/self/mountinfo` lookups.
///
/// If `target`'s immediate parent cannot be canonicalized (for example, when the parent is a dead
/// aborted FUSE mount returning `ENOTCONN`), walks up to the deepest canonicalizable ancestor so
/// symlinked host prefixes (e.g. `/var/lib/kubelet -> /data/kubelet`) still match
/// `/proc/self/mountinfo` without ever following `target`'s trailing component.
pub fn canonicalize_mount_target_parent_only(target: &Path) -> Option<PathBuf> {
    let norm = normalize_path(target);
    let file_name = norm.file_name()?;
    let parent = norm.parent()?;
    if let Ok(canon_parent) = parent.canonicalize() {
        return Some(canon_parent.join(file_name));
    }
    let mut tail = vec![file_name.to_os_string()];
    let mut cur = parent;
    while let Some(seg) = cur.file_name() {
        tail.push(seg.to_os_string());
        let Some(next) = cur.parent() else {
            break;
        };
        if let Ok(mut canon_anc) = next.canonicalize() {
            for part in tail.iter().rev() {
                canon_anc.push(part);
            }
            return Some(canon_anc);
        }
        cur = next;
    }
    None
}

/// Parses Linux `/proc/self/mountinfo` content and returns the VFS per-mount options (field 6,
/// 0-indexed column 5, e.g. `["ro", "nosuid", "nodev", "relatime"]`) for the topmost (last)
/// matching mount entry at `target` (or `canonical_target`), or `None` if not mounted.
pub fn parse_mountinfo_entry_options(
    mountinfo: &str,
    target: &Path,
    canonical_target: Option<&Path>,
) -> Option<Vec<String>> {
    let want = normalize_mount_path(target);
    let want_canon = canonical_target.map(normalize_mount_path);
    let mut matched: Option<Vec<String>> = None;
    for line in mountinfo.lines() {
        let mut fields = line.split(' ');
        // mountinfo format:
        // 0:mount_id 1:parent_id 2:major:minor 3:root 4:mount_point 5:mount_options ...
        let Some(raw_mp) = fields.nth(4) else {
            continue;
        };
        let opts_raw = fields.next().unwrap_or("");
        let decoded = unescape_mountinfo_path(raw_mp);
        let norm = normalize_mount_path(Path::new(&decoded));
        if norm == want || want_canon.as_deref() == Some(norm.as_str()) {
            matched = Some(
                opts_raw
                    .split(',')
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .collect(),
            );
        }
    }
    matched
}

/// Returns `true` if the parsed `/proc/self/mountinfo` VFS option list includes `ro`.
pub fn mount_options_is_readonly(options: &[String]) -> bool {
    options.iter().any(|opt| opt == "ro")
}

/// Parses Linux `/proc/self/mountinfo` content and returns `true` if `target` (or `canonical_target`
/// when provided) appears as an active mount point (field 5, 0-indexed column 4).
pub fn parse_mountinfo_has_target(
    mountinfo: &str,
    target: &Path,
    canonical_target: Option<&Path>,
) -> bool {
    parse_mountinfo_entry_options(mountinfo, target, canonical_target).is_some()
}

/// Production Linux [`MountOps`] using `libc::mount(MS_BIND)` / `libc::umount2` and
/// `/proc/self/mountinfo`.
#[cfg(target_os = "linux")]
#[derive(Debug, Default, Clone, Copy)]
pub struct LinuxMounter;

#[cfg(target_os = "linux")]
impl LinuxMounter {
    fn path_to_cstring(path: &Path) -> Result<std::ffi::CString> {
        use std::os::unix::ffi::OsStrExt;
        std::ffi::CString::new(path.as_os_str().as_bytes()).map_err(|_| {
            ZulufsError::InvalidArgument(format!(
                "mount path contains NUL byte: {}",
                path.display()
            ))
        })
    }

    fn open_nofollow_path_fd(path: &Path) -> Result<std::os::fd::OwnedFd> {
        use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
        let c_path = Self::path_to_cstring(path)?;
        // SAFETY: `c_path` is a valid NUL-terminated C string. `O_PATH | O_NOFOLLOW | O_CLOEXEC`
        // opens a path-only fd without following a trailing symlink.
        let fd = unsafe {
            libc::open(
                c_path.as_ptr(),
                libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::ELOOP) {
                return Err(ZulufsError::PermissionDenied(format!(
                    "refusing symlink at mount path {}",
                    path.display()
                )));
            }
            return Err(ZulufsError::Io(err));
        }
        // SAFETY: `fd` is a newly opened valid file descriptor owned exclusively here.
        let owned = unsafe { OwnedFd::from_raw_fd(fd) };
        // SAFETY: `libc::stat` is a plain POD C struct safe to zero-initialize.
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: `owned` is a valid open descriptor and `st` is writable stack memory.
        let rc = unsafe { libc::fstat(owned.as_raw_fd(), &mut st) };
        if rc != 0 {
            return Err(ZulufsError::Io(std::io::Error::last_os_error()));
        }
        // On Linux, `open(O_PATH | O_NOFOLLOW)` succeeds on a symlink and opens the symlink
        // itself rather than returning `ELOOP`; explicitly reject `S_IFLNK` via `fstat`.
        if (st.st_mode & libc::S_IFMT) == libc::S_IFLNK {
            return Err(ZulufsError::PermissionDenied(format!(
                "refusing symlink at mount path {}",
                path.display()
            )));
        }
        Ok(owned)
    }

    fn proc_fd_cstring(fd: &std::os::fd::OwnedFd) -> std::ffi::CString {
        use std::os::fd::AsRawFd;
        std::ffi::CString::new(format!("/proc/self/fd/{}", fd.as_raw_fd()))
            .expect("/proc/self/fd/<num> never contains NUL")
    }

    fn read_mount_options(target: &Path) -> Result<Option<Vec<String>>> {
        // Never follow a trailing symlink (e.g. `usrbio.sock -> .`) into a mounted parent.
        // Do NOT propagate `Err(_)` here so `ENOENT`/`ENOTCONN` still inspect `/proc/self/mountinfo`.
        if matches!(std::fs::symlink_metadata(target), Ok(ref m) if m.file_type().is_symlink()) {
            return Ok(None);
        }
        let mountinfo = std::fs::read_to_string("/proc/self/mountinfo")?;
        let parent_canon = canonicalize_mount_target_parent_only(target);
        Ok(parse_mountinfo_entry_options(
            &mountinfo,
            target,
            parent_canon.as_deref(),
        ))
    }

    pub fn mount_options_to_vfs_flags(options: &[String]) -> libc::c_ulong {
        let mut flags: libc::c_ulong = 0;
        let mut has_relatime_or_noatime = false;
        for opt in options {
            match opt.as_str() {
                "ro" => flags |= libc::MS_RDONLY,
                "nosuid" => flags |= libc::MS_NOSUID,
                "nodev" => flags |= libc::MS_NODEV,
                "noexec" => flags |= libc::MS_NOEXEC,
                "sync" => flags |= libc::MS_SYNCHRONOUS,
                "noatime" => {
                    flags |= libc::MS_NOATIME;
                    has_relatime_or_noatime = true;
                }
                "nodiratime" => flags |= libc::MS_NODIRATIME,
                "relatime" => {
                    flags |= libc::MS_RELATIME;
                    has_relatime_or_noatime = true;
                }
                "strictatime" => flags |= libc::MS_STRICTATIME,
                "nosymfollow" => flags |= libc::MS_NOSYMFOLLOW,
                _ => {}
            }
        }
        // Linux `/proc/self/mountinfo` omits `"strictatime"` from printed options; omitting
        // `MS_STRICTATIME` on remount silently downgrades strictatime mounts to relatime.
        if !options.is_empty() && !has_relatime_or_noatime {
            flags |= libc::MS_STRICTATIME;
        }
        flags
    }

    /// Merges requested per-volume [`BindMountOptions`] onto existing VFS mount flags, clearing
    /// conflicting atime bits before applying `noatime`, `relatime`, or `strictatime`.
    pub fn apply_bind_mount_options(
        existing_vfs_flags: libc::c_ulong,
        options: BindMountOptions,
    ) -> libc::c_ulong {
        let mut flags = existing_vfs_flags;
        if options.readonly {
            flags |= libc::MS_RDONLY;
        }
        if options.noexec {
            flags |= libc::MS_NOEXEC;
        }
        if options.nosuid {
            flags |= libc::MS_NOSUID;
        }
        if options.nodev {
            flags |= libc::MS_NODEV;
        }
        if options.nodiratime {
            flags |= libc::MS_NODIRATIME;
        }
        if options.noatime || options.relatime || options.strictatime {
            flags &= !(libc::MS_NOATIME | libc::MS_RELATIME | libc::MS_STRICTATIME);
            if options.noatime {
                flags |= libc::MS_NOATIME;
            } else if options.relatime {
                flags |= libc::MS_RELATIME;
            } else if options.strictatime {
                flags |= libc::MS_STRICTATIME;
            }
        }
        flags
    }
}

#[cfg(target_os = "linux")]
impl MountOps for LinuxMounter {
    fn is_mountpoint(&self, target: &Path) -> Result<bool> {
        Ok(Self::read_mount_options(target)?.is_some())
    }

    fn is_bind_mount_of(&self, source: &Path, target: &Path) -> Result<bool> {
        use std::os::unix::fs::MetadataExt;
        if !self.is_mountpoint(target)? {
            return Ok(false);
        }
        let Ok(src_meta) = std::fs::symlink_metadata(source) else {
            return Ok(false);
        };
        if src_meta.file_type().is_symlink() {
            return Ok(false);
        }
        let Ok(tgt_meta) = std::fs::symlink_metadata(target) else {
            return Ok(false);
        };
        if tgt_meta.file_type().is_symlink() {
            return Ok(false);
        }
        Ok(src_meta.dev() == tgt_meta.dev() && src_meta.ino() == tgt_meta.ino())
    }

    fn mount_is_readonly(&self, target: &Path) -> Result<Option<bool>> {
        Ok(Self::read_mount_options(target)?.map(|opts| mount_options_is_readonly(&opts)))
    }

    fn mount_matches_options(
        &self,
        target: &Path,
        options: BindMountOptions,
    ) -> Result<Option<bool>> {
        Ok(Self::read_mount_options(target)?.map(|opts| mount_options_match(&opts, options)))
    }

    fn make_slave(&self, target: &Path) -> Result<()> {
        let fd = Self::open_nofollow_path_fd(target)?;
        let c_fd = Self::proc_fd_cstring(&fd);
        // SAFETY: `c_fd` is a valid NUL-terminated `/proc/self/fd/<fd>` path backed by a live
        // `O_PATH | O_NOFOLLOW` descriptor verified not to be a symlink.
        let rc = unsafe {
            libc::mount(
                std::ptr::null(),
                c_fd.as_ptr(),
                std::ptr::null(),
                libc::MS_SLAVE,
                std::ptr::null(),
            )
        };
        drop(fd);
        if rc != 0 {
            return Err(ZulufsError::Io(std::io::Error::last_os_error()));
        }
        Ok(())
    }

    fn bind_mount(&self, source: &Path, target: &Path, readonly: bool) -> Result<()> {
        self.bind_mount_with_options(source, target, BindMountOptions::with_readonly(readonly))
    }

    fn bind_mount_with_options(
        &self,
        source: &Path,
        target: &Path,
        options: BindMountOptions,
    ) -> Result<()> {
        let already_mounted = self.is_mountpoint(target)?;
        let c_target = Self::path_to_cstring(target)?;

        if !already_mounted {
            let src_fd = Self::open_nofollow_path_fd(source)?;
            let tgt_fd = Self::open_nofollow_path_fd(target)?;
            let c_src = Self::proc_fd_cstring(&src_fd);
            let c_tgt = Self::proc_fd_cstring(&tgt_fd);
            // SAFETY: `c_src` and `c_tgt` are valid NUL-terminated `/proc/self/fd/<fd>` paths
            // backed by live `O_PATH | O_NOFOLLOW` descriptors verified not to be symlinks.
            let rc = unsafe {
                libc::mount(
                    c_src.as_ptr(),
                    c_tgt.as_ptr(),
                    std::ptr::null(),
                    libc::MS_BIND,
                    std::ptr::null(),
                )
            };
            drop(tgt_fd);
            drop(src_fd);
            if rc != 0 {
                return Err(ZulufsError::Io(std::io::Error::last_os_error()));
            }
        }

        if options.needs_remount() {
            // Open a FRESH `O_PATH | O_NOFOLLOW` fd on `target` AFTER `MS_BIND` so Linux VFS
            // `traverse_mounts()` lands on the newly mounted child `vfsmount` root rather than
            // the underlying covered dentry (which would otherwise fail `MS_REMOUNT` with `EINVAL`).
            let remount_fd = match Self::open_nofollow_path_fd(target) {
                Ok(fd) => fd,
                Err(err) => {
                    if !already_mounted {
                        // SAFETY: `c_target` is a valid NUL-terminated C string.
                        let _ = unsafe { libc::umount2(c_target.as_ptr(), libc::UMOUNT_NOFOLLOW) };
                    }
                    return Err(err);
                }
            };
            let existing_flags = match Self::read_mount_options(target) {
                Ok(opts) => opts
                    .map(|o| Self::mount_options_to_vfs_flags(&o))
                    .unwrap_or(0),
                Err(err) => {
                    drop(remount_fd);
                    if !already_mounted {
                        // SAFETY: `c_target` is a valid NUL-terminated C string.
                        let _ = unsafe { libc::umount2(c_target.as_ptr(), libc::UMOUNT_NOFOLLOW) };
                    }
                    return Err(err);
                }
            };
            let remount_flags = Self::apply_bind_mount_options(existing_flags, options)
                | libc::MS_BIND
                | libc::MS_REMOUNT;
            let c_remount = Self::proc_fd_cstring(&remount_fd);
            // SAFETY: `c_remount` is a valid NUL-terminated `/proc/self/fd/<fd>` path backed by
            // the live `remount_fd` pointing at the newly mounted child vfsmount.
            let rc = unsafe {
                libc::mount(
                    std::ptr::null(),
                    c_remount.as_ptr(),
                    std::ptr::null(),
                    remount_flags,
                    std::ptr::null(),
                )
            };
            drop(remount_fd);
            if rc != 0 {
                let err = std::io::Error::last_os_error();
                if !already_mounted {
                    // Roll back the mount so we never expose a mount missing requested flags
                    // (e.g. `ro`, `noexec`, `nosuid`, `nodev`).
                    // SAFETY: `c_target` is a valid NUL-terminated C string.
                    let _ = unsafe { libc::umount2(c_target.as_ptr(), libc::UMOUNT_NOFOLLOW) };
                }
                return Err(ZulufsError::Io(err));
            }
        }

        Ok(())
    }

    fn unmount(&self, target: &Path) -> Result<()> {
        if !self.is_mountpoint(target)? {
            return Ok(());
        }
        let c_target = Self::path_to_cstring(target)?;
        // SAFETY: `c_target` is a valid NUL-terminated C string.
        let rc = unsafe { libc::umount2(c_target.as_ptr(), libc::UMOUNT_NOFOLLOW) };
        if rc != 0 {
            let err = std::io::Error::last_os_error();
            if matches!(err.raw_os_error(), Some(libc::EINVAL) | Some(libc::ENOENT)) {
                return Ok(());
            }
            return Err(ZulufsError::Io(err));
        }
        Ok(())
    }

    fn detach_unmount(&self, target: &Path) -> Result<()> {
        if !self.is_mountpoint(target)? {
            return Ok(());
        }
        let c_target = Self::path_to_cstring(target)?;
        // SAFETY: `c_target` is a valid NUL-terminated C string.
        let rc =
            unsafe { libc::umount2(c_target.as_ptr(), libc::MNT_DETACH | libc::UMOUNT_NOFOLLOW) };
        if rc != 0 {
            let err = std::io::Error::last_os_error();
            if matches!(err.raw_os_error(), Some(libc::EINVAL) | Some(libc::ENOENT)) {
                return Ok(());
            }
            return Err(ZulufsError::Io(err));
        }
        Ok(())
    }
}

/// Helper to build a deterministic path inside `pod_socket_dir` from a normalized `target_path` so
/// `NodeUnpublishVolume` can locate and remove the host-local USRBIO listener even across restarts
/// or trailing-slash differences.
pub(crate) fn deterministic_pod_socket_path(pod_socket_dir: &Path, target_path: &Path) -> PathBuf {
    let normalized = normalize_path(target_path);
    let hash = zulufs_common::ephemeral_block_xxh3_64(normalized.as_os_str().as_encoded_bytes());
    pod_socket_dir.join(format!("{hash:016x}.sock"))
}
