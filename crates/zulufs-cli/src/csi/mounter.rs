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

    /// Bind-mounts `source` (directory or regular/socket file) onto `target`.
    /// When `readonly` is `true`, remounts `target` read-only (`MS_BIND | MS_REMOUNT | MS_RDONLY`).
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

/// Parses Linux `/proc/self/mountinfo` content and returns `true` if `target` (or `canonical_target`
/// when provided) appears as an active mount point (field 5, 0-indexed column 4).
pub fn parse_mountinfo_has_target(
    mountinfo: &str,
    target: &Path,
    canonical_target: Option<&Path>,
) -> bool {
    let want = normalize_mount_path(target);
    let want_canon = canonical_target.map(normalize_mount_path);
    for line in mountinfo.lines() {
        let mut fields = line.split(' ');
        // mountinfo format:
        // 0:mount_id 1:parent_id 2:major:minor 3:root 4:mount_point 5:mount_options ...
        let Some(raw_mp) = fields.nth(4) else {
            continue;
        };
        let decoded = unescape_mountinfo_path(raw_mp);
        let norm = normalize_mount_path(Path::new(&decoded));
        if norm == want || want_canon.as_deref() == Some(norm.as_str()) {
            return true;
        }
    }
    false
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
}

#[cfg(target_os = "linux")]
impl MountOps for LinuxMounter {
    fn is_mountpoint(&self, target: &Path) -> Result<bool> {
        let mountinfo = std::fs::read_to_string("/proc/self/mountinfo")?;
        let canon = target.canonicalize().ok();
        Ok(parse_mountinfo_has_target(
            &mountinfo,
            target,
            canon.as_deref(),
        ))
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
            // Linux requires a separate remount syscall to make a bind-mount read-only.
            // SAFETY: `c_target` is a valid NUL-terminated C string; NULL `source`/`fstype`/`data`
            // are standard for `MS_BIND | MS_REMOUNT | MS_RDONLY`.
            let rc = unsafe {
                libc::mount(
                    std::ptr::null(),
                    c_target.as_ptr(),
                    std::ptr::null(),
                    libc::MS_BIND | libc::MS_REMOUNT | libc::MS_RDONLY,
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
