//! Host bind-mount abstraction (`MountOps`) and production Linux `mount(2)` / `umount2(2)`
//! implementation with `/proc/self/mountinfo` idempotency detection.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use zulufs_common::{Result, ZulufsError};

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

    /// Bind-mounts `source` (directory or regular/socket file) onto `target`.
    /// When `readonly` is `true`, remounts `target` read-only (`MS_BIND | MS_REMOUNT | MS_RDONLY`)
    /// while preserving existing per-mount VFS flags.
    /// Must be idempotent when `target` is already mounted.
    fn bind_mount(&self, source: &Path, target: &Path, readonly: bool) -> Result<()>;

    /// Unmounts `target`. Must be idempotent if `target` is already unmounted or absent.
    fn unmount(&self, target: &Path) -> Result<()>;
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

    fn read_mount_options(target: &Path) -> Result<Option<Vec<String>>> {
        let mountinfo = std::fs::read_to_string("/proc/self/mountinfo")?;
        let canon = target.canonicalize().ok();
        Ok(parse_mountinfo_entry_options(
            &mountinfo,
            target,
            canon.as_deref(),
        ))
    }

    fn mount_options_to_vfs_flags(options: &[String]) -> libc::c_ulong {
        let mut flags: libc::c_ulong = 0;
        for opt in options {
            match opt.as_str() {
                "ro" => flags |= libc::MS_RDONLY,
                "nosuid" => flags |= libc::MS_NOSUID,
                "nodev" => flags |= libc::MS_NODEV,
                "noexec" => flags |= libc::MS_NOEXEC,
                "sync" => flags |= libc::MS_SYNCHRONOUS,
                "noatime" => flags |= libc::MS_NOATIME,
                "nodiratime" => flags |= libc::MS_NODIRATIME,
                "relatime" => flags |= libc::MS_RELATIME,
                "strictatime" => flags |= libc::MS_STRICTATIME,
                _ => {}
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
        let Ok(src_meta) = std::fs::metadata(source) else {
            return Ok(false);
        };
        let Ok(tgt_meta) = std::fs::metadata(target) else {
            return Ok(false);
        };
        Ok(src_meta.dev() == tgt_meta.dev() && src_meta.ino() == tgt_meta.ino())
    }

    fn mount_is_readonly(&self, target: &Path) -> Result<Option<bool>> {
        Ok(Self::read_mount_options(target)?.map(|opts| mount_options_is_readonly(&opts)))
    }

    fn bind_mount(&self, source: &Path, target: &Path, readonly: bool) -> Result<()> {
        let already_mounted = self.is_mountpoint(target)?;
        let c_target = Self::path_to_cstring(target)?;

        if !already_mounted {
            let c_source = Self::path_to_cstring(source)?;
            // SAFETY: `c_source` and `c_target` are valid NUL-terminated C strings; `fstype` and
            // `data` are NULL as required for `MS_BIND` bind-mounts.
            let rc = unsafe {
                libc::mount(
                    c_source.as_ptr(),
                    c_target.as_ptr(),
                    std::ptr::null(),
                    libc::MS_BIND,
                    std::ptr::null(),
                )
            };
            if rc != 0 {
                return Err(ZulufsError::Io(std::io::Error::last_os_error()));
            }
        }

        if readonly {
            // Preserve existing per-mount VFS flags (e.g. `MS_NOSUID`/`MS_NODEV`/`MS_RELATIME`)
            // so remounting read-only neither strips hardening flags nor fails with `EPERM` when
            // locked flags exist in restricted namespaces.
            let existing_flags = Self::read_mount_options(target)?
                .map(|opts| Self::mount_options_to_vfs_flags(&opts))
                .unwrap_or(0);
            let remount_flags = existing_flags | libc::MS_BIND | libc::MS_REMOUNT | libc::MS_RDONLY;
            // SAFETY: `c_target` is a valid NUL-terminated C string; NULL `source`/`fstype`/`data`
            // are standard for `MS_BIND | MS_REMOUNT | MS_RDONLY`.
            let rc = unsafe {
                libc::mount(
                    std::ptr::null(),
                    c_target.as_ptr(),
                    std::ptr::null(),
                    remount_flags,
                    std::ptr::null(),
                )
            };
            if rc != 0 {
                let err = std::io::Error::last_os_error();
                if !already_mounted {
                    // Roll back the writable mount so we never expose a read-write mount when
                    // read-only was requested.
                    // SAFETY: `c_target` is a valid NUL-terminated C string.
                    let _ = unsafe { libc::umount2(c_target.as_ptr(), 0) };
                }
                return Err(ZulufsError::Io(err));
            }
        }

        Ok(())
    }

    fn unmount(&self, target: &Path) -> Result<()> {
        let c_target = Self::path_to_cstring(target)?;
        // SAFETY: `c_target` is a valid NUL-terminated C string.
        let rc = unsafe { libc::umount2(c_target.as_ptr(), 0) };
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
