//! Linux `6.14+` `FUSE_OVER_IO_URING` startup validation & `ADR-0007` mutual-exclusion guards.
//!
//! Because kernel `FUSE_OVER_IO_URING` (`fs/fuse/dev_uring.c`) binds per-CPU `io_uring`
//! submission/completion rings directly to the hosting process's `mm_struct`, live `/dev/fuse`
//! FD handoff via `zulufs-fd-holder` (`SCM_RIGHTS`) and `SIGHUP` `Start-Before-Drain` sockets are
//! mutually exclusive with `--fuse-uring`. Simultaneous flags MUST be hard-rejected at startup.

use std::path::Path;

use zulufs_common::{Result, ZulufsError};

use crate::uring_proto::FuseUringConfig;

/// Parsed `(major, minor)` kernel release pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct KernelVersion {
    pub major: u32,
    pub minor: u32,
}

impl KernelVersion {
    pub const MIN_FUSE_URING: Self = Self {
        major: 6,
        minor: 14,
    };

    pub const fn supports_fuse_uring(self) -> bool {
        self.major > Self::MIN_FUSE_URING.major
            || (self.major == Self::MIN_FUSE_URING.major
                && self.minor >= Self::MIN_FUSE_URING.minor)
    }
}

/// Parses a `uname -r` release string (e.g. `"6.14.2-generic"` -> `KernelVersion { 6, 14 }`).
pub fn parse_kernel_release(release: &str) -> Option<KernelVersion> {
    let mut parts = release.split('.');
    let major_str = parts.next()?;
    let minor_str = parts.next()?;
    let major = major_str.parse::<u32>().ok()?;
    let minor_digits: String = minor_str
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    let minor = minor_digits.parse::<u32>().ok()?;
    Some(KernelVersion { major, minor })
}

/// Probes host Linux kernel version via `libc::uname` to determine whether `FUSE_URING` (`>= 6.14`)
/// is supported. Always returns `Ok(None)` on non-Linux OSes.
pub fn probe_linux_fuse_uring_support() -> Result<Option<KernelVersion>> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `libc::utsname` is a plain POD C struct safe to zero-initialize and pass to `uname`.
        let mut uts: libc::utsname = unsafe { std::mem::zeroed() };
        // SAFETY: `&mut uts` is a valid writable `utsname` buffer.
        if unsafe { libc::uname(&mut uts) } != 0 {
            return Err(ZulufsError::Io(std::io::Error::last_os_error()));
        }
        // SAFETY: `uts.release` is a NUL-terminated C string populated by `uname`.
        let cstr = unsafe { std::ffi::CStr::from_ptr(uts.release.as_ptr()) };
        let rel = cstr.to_string_lossy();
        Ok(parse_kernel_release(&rel))
    }
    #[cfg(not(target_os = "linux"))]
    {
        Ok(None)
    }
}

/// Hard-enforces `ADR-0007` mutual exclusion between `--fuse-uring` and `--fd-holder-sock`
/// (live `/dev/fuse` FD handoff), and verifies Linux `>= 6.14` when `--fuse-uring` is enabled.
pub fn validate_fuse_uring_options(fuse_uring: bool, fd_holder_sock: Option<&Path>) -> Result<()> {
    if fuse_uring && fd_holder_sock.is_some() {
        return Err(ZulufsError::InvalidArgument(
            "--fuse-uring and --fd-holder-sock are mutually exclusive (ADR-0007): FUSE_URING binds per-CPU io_uring queues to process mm_struct and cannot transfer /dev/fuse FD across exec".into(),
        ));
    }
    if fuse_uring {
        match probe_linux_fuse_uring_support()? {
            Some(ver) if ver.supports_fuse_uring() => Ok(()),
            Some(ver) => Err(ZulufsError::UnsupportedOperation(format!(
                "--fuse-uring requires Linux >= 6.14 (detected {}.{})",
                ver.major, ver.minor
            ))),
            None => Err(ZulufsError::UnsupportedOperation(
                "--fuse-uring is only supported on Linux >= 6.14".into(),
            )),
        }
    } else {
        Ok(())
    }
}

/// Validates complete `zulufs-mount` CLI combinations when `--fuse-uring` is requested:
/// - Rejects `--fd-holder-sock`, `--standby-upgrade-sock`, and `--outgoing-upgrade-sock` (`ADR-0007`).
/// - Requires `--mountpoint` so `--fuse-uring` never silently runs without mounting FUSE.
/// - Validates per-CPU `queue_depth` bounds (`1..=1024`).
/// - Verifies host Linux kernel release `>= 6.14`.
pub fn validate_fuse_uring_mount_options(
    fuse_uring: bool,
    mountpoint: Option<&Path>,
    fd_holder_sock: Option<&Path>,
    standby_upgrade_sock: Option<&Path>,
    outgoing_upgrade_sock: Option<&Path>,
    queue_depth: u32,
) -> Result<()> {
    if !fuse_uring {
        return Ok(());
    }
    if fd_holder_sock.is_some() {
        return validate_fuse_uring_options(true, fd_holder_sock);
    }
    if standby_upgrade_sock.is_some() || outgoing_upgrade_sock.is_some() {
        return Err(ZulufsError::InvalidArgument(
            "--fuse-uring is mutually exclusive with --standby-upgrade-sock and --outgoing-upgrade-sock (ADR-0007): FUSE_OVER_IO_URING rings cannot be transferred across SIGHUP upgrades".into(),
        ));
    }
    if mountpoint.is_none() {
        return Err(ZulufsError::InvalidArgument(
            "--fuse-uring requires --mountpoint".into(),
        ));
    }
    FuseUringConfig::with_queue_depth(queue_depth).validate()?;
    validate_fuse_uring_options(true, None)
}
