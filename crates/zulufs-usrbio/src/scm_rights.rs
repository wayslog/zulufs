//! Cross-platform UNIX domain socket `SCM_RIGHTS` FD passing, `FD_CLOEXEC`, and
//! `SIGPIPE`-safe non-blocking doorbell helpers (`ADR-0004`, `ADR-0007`).

use std::mem::{size_of, zeroed};
use std::os::fd::{FromRawFd, OwnedFd, RawFd};
use std::path::PathBuf;
use std::ptr;

use serde::{Deserialize, Serialize};
use zulufs_common::{Result, ZulufsError};

use crate::ring_abi::{
    DEFAULT_CQ_CAPACITY, DEFAULT_READ_SLABS, DEFAULT_SLAB_SIZE, DEFAULT_SQ_CAPACITY,
    DEFAULT_WRITE_SLABS,
};

/// Negotiated ring geometry sent during UNIX socket handshake.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRingConfig {
    pub sq_capacity: u32,
    pub cq_capacity: u32,
    pub read_slab_count: u32,
    pub write_slab_count: u32,
    pub slab_size: u32,
}

impl Default for SessionRingConfig {
    fn default() -> Self {
        Self {
            sq_capacity: DEFAULT_SQ_CAPACITY,
            cq_capacity: DEFAULT_CQ_CAPACITY,
            read_slab_count: DEFAULT_READ_SLABS,
            write_slab_count: DEFAULT_WRITE_SLABS,
            slab_size: DEFAULT_SLAB_SIZE,
        }
    }
}

/// Client-to-daemon handshake request on a freshly connected UNIX domain socket.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HandshakeReq {
    pub client_pid: u32,
    pub mount_subpath: String,
    pub kv_namespace_id: u64,
    pub ring_config: SessionRingConfig,
}

/// Daemon-to-client handshake response accompanied by `SCM_RIGHTS` `shm_fd` (when `accepted`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HandshakeResp {
    pub accepted: bool,
    pub upgrading: bool,
    pub error_message: Option<String>,
    pub session_id: u64,
    pub daemon_epoch: u32,
    pub ring_config: SessionRingConfig,
}

/// Metadata exported with `shm_fd` over `SCM_RIGHTS` during standby pre-warm (`ADR-0004`/`ADR-0007`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrewarmSessionMeta {
    pub session_id: u64,
    pub peer_uid: u32,
    pub peer_gid: u32,
    pub supplementary_gids: Vec<u32>,
    pub mount_subpath: String,
    pub kv_namespace_id: u64,
    pub readonly: bool,
    pub bound_scope: bool,
    pub ring_config: SessionRingConfig,
}

/// Hard partition separating Read slabs from Write slabs so a write burst can never starve reads.
/// Defined in pure-`serde` `scm_rights` (zero `tokio`) so `--no-default-features` stays lean (`R2 P0-2`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SlabPoolKind {
    Read,
    Write,
}

/// Daemon-side lifecycle state of one shared-memory slab.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SlabState {
    Free { last_generation: u32 },
    LeasedToClient { generation: u32 },
    InFlight { generation: u32 },
    CompletedAwaitingClientRelease { generation: u32 },
    Quarantined { generation: u32, quarantine_id: u64 },
}

/// Serializable snapshot of a session's `SlabAllocator` transferred at cutover (`ADR-0007`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlabAllocatorSnapshot {
    pub read_slab_count: u32,
    pub write_slab_count: u32,
    pub states: Vec<SlabState>,
}

/// Cursor snapshot transferred alongside live `session_sock_fd` at cutover (`ADR-0007`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HandoffSessionCursor {
    pub session_id: u64,
    pub client_pid: u32,
    pub peer_uid: u32,
    pub peer_gid: u32,
    pub supplementary_gids: Vec<u32>,
    pub next_session_id: u64,
    pub mount_subpath: String,
    pub kv_namespace_id: u64,
    pub readonly: bool,
    pub bound_scope: bool,
    pub listener_key: Option<PathBuf>,
    pub ring_config: SessionRingConfig,
    pub sq_head: u64,
    pub cq_tail: u64,
    pub free_write_tail: u64,
    pub return_read_head: u64,
    pub allocator_snapshot: SlabAllocatorSnapshot,
}

/// Bound per-Pod UNIX listener metadata transferred alongside its listening socket FD via
/// `SCM_RIGHTS` during `SIGHUP` cutover so single-file bind-mounted `<target_path>/usrbio.sock`
/// keeps the exact same kernel `S_IFSOCK` inode across live upgrades (`ADR-0005`, `ADR-0007`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HandoffBoundListenerMeta {
    pub sock_path: PathBuf,
    pub mount_subpath: String,
    pub kv_namespace_id: u64,
    pub readonly: bool,
}

/// Marks `fd` with `FD_CLOEXEC`.
pub fn set_cloexec(fd: RawFd) -> Result<()> {
    // SAFETY: `fcntl(F_GETFD / F_SETFD)` operates solely on the open descriptor flags.
    unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFD);
        if flags < 0 {
            return Err(ZulufsError::Io(std::io::Error::last_os_error()));
        }
        if libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) < 0 {
            return Err(ZulufsError::Io(std::io::Error::last_os_error()));
        }
    }
    Ok(())
}

/// Disables `SIGPIPE` on macOS sockets (`SO_NOSIGPIPE`); Linux uses `MSG_NOSIGNAL` per send.
pub fn configure_socket_nosigpipe(sock_fd: RawFd) {
    #[cfg(target_os = "macos")]
    {
        let on: libc::c_int = 1;
        // SAFETY: `sock_fd` is an open UNIX stream socket and `&on` is a valid `c_int`.
        unsafe {
            let _ = libc::setsockopt(
                sock_fd,
                libc::SOL_SOCKET,
                libc::SO_NOSIGPIPE,
                (&on as *const libc::c_int).cast::<libc::c_void>(),
                size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = sock_fd;
    }
}

/// Sends a single non-blocking `SIGPIPE`-safe 1-byte doorbell on `sock_fd`.
/// Treats `EAGAIN`/`EWOULDBLOCK` as already-signaled (`P1-1`, `P2-2`).
pub fn ring_doorbell_nonblocking(sock_fd: RawFd) {
    let byte: u8 = 1;
    #[cfg(target_os = "linux")]
    let flags = libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL;
    #[cfg(not(target_os = "linux"))]
    let flags = libc::MSG_DONTWAIT;

    // SAFETY: `sock_fd` is an open socket and `&byte` is 1 readable byte.
    unsafe {
        let _ = libc::send(
            sock_fd,
            (&byte as *const u8).cast::<libc::c_void>(),
            1,
            flags,
        );
    }
}

/// Drains all queued non-blocking doorbell bytes from `sock_fd`.
/// Returns `Ok(true)` if peer closed (EOF), `Ok(false)` otherwise.
pub fn drain_doorbell_nonblocking(sock_fd: RawFd) -> Result<bool> {
    let mut buf = [0u8; 64];
    loop {
        // SAFETY: `sock_fd` is an open socket and `buf` is valid writable storage.
        let n = unsafe {
            libc::recv(
                sock_fd,
                buf.as_mut_ptr().cast::<libc::c_void>(),
                buf.len(),
                libc::MSG_DONTWAIT,
            )
        };
        if n > 0 {
            continue;
        }
        if n == 0 {
            return Ok(true);
        }
        let err = std::io::Error::last_os_error();
        match err.raw_os_error() {
            Some(libc::EAGAIN) | Some(libc::EINTR) => return Ok(false),
            #[cfg(target_os = "linux")]
            Some(code) if code == libc::EWOULDBLOCK => return Ok(false),
            _ => return Err(ZulufsError::Io(err)),
        }
    }
}

/// Sends `payload` (must be non-empty) together with an optional file descriptor via `SCM_RIGHTS`.
pub fn send_with_fd(sock_fd: RawFd, payload: &[u8], fd: Option<RawFd>) -> Result<()> {
    if payload.is_empty() {
        return Err(ZulufsError::InvalidArgument(
            "SCM_RIGHTS payload must be non-empty".into(),
        ));
    }
    let mut iov = libc::iovec {
        iov_base: payload.as_ptr().cast_mut().cast::<libc::c_void>(),
        iov_len: payload.len(),
    };

    // SAFETY: `CMSG_SPACE(size_of::<RawFd>())` fits in a 64-byte aligned buffer on all 64-bit Unixes.
    let cmsg_space = unsafe { libc::CMSG_SPACE(size_of::<RawFd>() as u32) as usize };
    let mut cmsg_buf = vec![0u64; cmsg_space.div_ceil(size_of::<u64>())];

    // SAFETY: `msghdr` is a plain C struct zero-initialized before setting pointers.
    let mut msg: libc::msghdr = unsafe { zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;

    if let Some(raw_fd) = fd {
        msg.msg_control = cmsg_buf.as_mut_ptr().cast::<libc::c_void>();
        msg.msg_controllen = cmsg_space as _;
        // SAFETY: `msg_control` is properly aligned and sized `cmsg_space` bytes.
        unsafe {
            let cmsg = libc::CMSG_FIRSTHDR(&msg);
            if cmsg.is_null() {
                return Err(ZulufsError::Codec("CMSG_FIRSTHDR returned null".into()));
            }
            (*cmsg).cmsg_level = libc::SOL_SOCKET;
            (*cmsg).cmsg_type = libc::SCM_RIGHTS;
            (*cmsg).cmsg_len = libc::CMSG_LEN(size_of::<RawFd>() as u32) as _;
            ptr::copy_nonoverlapping(
                (&raw_fd as *const RawFd).cast::<u8>(),
                libc::CMSG_DATA(cmsg),
                size_of::<RawFd>(),
            );
            msg.msg_controllen = (*cmsg).cmsg_len;
        }
    }

    #[cfg(target_os = "linux")]
    let flags = libc::MSG_NOSIGNAL;
    #[cfg(not(target_os = "linux"))]
    let flags = 0;

    loop {
        // SAFETY: `msg` and its `iov`/`cmsg_buf` remain live for the duration of `sendmsg`.
        let n = unsafe { libc::sendmsg(sock_fd, &msg, flags) };
        if n < 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            return Err(ZulufsError::Io(err));
        }
        if (n as usize) != payload.len() {
            return Err(ZulufsError::TransportClosed(format!(
                "short SCM_RIGHTS sendmsg: sent {n} of {} bytes",
                payload.len()
            )));
        }
        return Ok(());
    }
}

/// Receives a control message + optional `OwnedFd` via `SCM_RIGHTS`, enforcing `FD_CLOEXEC`
/// on both Linux (`MSG_CMSG_CLOEXEC`) and macOS (`fcntl(FD_CLOEXEC)`).
pub fn recv_with_fd(sock_fd: RawFd, max_payload: usize) -> Result<(Vec<u8>, Option<OwnedFd>)> {
    let mut payload = vec![0u8; max_payload];
    let mut iov = libc::iovec {
        iov_base: payload.as_mut_ptr().cast::<libc::c_void>(),
        iov_len: payload.len(),
    };
    // SAFETY: `CMSG_SPACE` computes control buffer space for one `RawFd`.
    let cmsg_space = unsafe { libc::CMSG_SPACE(size_of::<RawFd>() as u32) as usize };
    let mut cmsg_buf = vec![0u64; cmsg_space.div_ceil(size_of::<u64>())];

    // SAFETY: `msghdr` is a plain C struct zero-initialized before setting pointers.
    let mut msg: libc::msghdr = unsafe { zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg_buf.as_mut_ptr().cast::<libc::c_void>();
    msg.msg_controllen = cmsg_space as _;

    #[cfg(target_os = "linux")]
    let flags = libc::MSG_CMSG_CLOEXEC;
    #[cfg(not(target_os = "linux"))]
    let flags = 0;

    let n = loop {
        // SAFETY: `msg` and backing buffers stay live across `recvmsg`.
        let rc = unsafe { libc::recvmsg(sock_fd, &mut msg, flags) };
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            return Err(ZulufsError::Io(err));
        }
        break rc as usize;
    };

    if n == 0 {
        return Err(ZulufsError::TransportClosed(
            "peer closed UNIX socket during SCM_RIGHTS recv".into(),
        ));
    }
    payload.truncate(n);

    let mut received_fd: Option<OwnedFd> = None;
    let mut ctrunc_err = false;
    let mut cloexec_err: Option<ZulufsError> = None;
    // SAFETY: `msg` was populated by `recvmsg` and `cmsg_buf` is still live.
    unsafe {
        if (msg.msg_flags & libc::MSG_CTRUNC) != 0 {
            ctrunc_err = true;
        }
        let min_cmsg_len = libc::CMSG_LEN(size_of::<RawFd>() as u32) as usize;
        let hdr_len = libc::CMSG_LEN(0) as usize;
        let mut cmsg = libc::CMSG_FIRSTHDR(&msg);
        while !cmsg.is_null() {
            if (*cmsg).cmsg_level == libc::SOL_SOCKET && (*cmsg).cmsg_type == libc::SCM_RIGHTS {
                let cmsg_len = (*cmsg).cmsg_len as usize;
                if cmsg_len >= min_cmsg_len {
                    let data_bytes = cmsg_len.saturating_sub(hdr_len);
                    let fd_count = data_bytes / size_of::<RawFd>();
                    let base = libc::CMSG_DATA(cmsg);
                    for i in 0..fd_count {
                        let mut raw_fd: RawFd = -1;
                        ptr::copy_nonoverlapping(
                            base.add(i * size_of::<RawFd>()),
                            (&mut raw_fd as *mut RawFd).cast::<u8>(),
                            size_of::<RawFd>(),
                        );
                        if raw_fd >= 0 {
                            let owned = OwnedFd::from_raw_fd(raw_fd);
                            if received_fd.is_none() && !ctrunc_err && cloexec_err.is_none() {
                                if let Err(e) = set_cloexec(raw_fd) {
                                    cloexec_err = Some(e);
                                    continue;
                                }
                                received_fd = Some(owned);
                            }
                            // Any excess FDs (or FDs from a truncated/failed cmsg) are dropped & closed cleanly!
                        }
                    }
                }
            }
            cmsg = libc::CMSG_NXTHDR(&msg, cmsg);
        }
    }

    if ctrunc_err {
        return Err(ZulufsError::Codec(
            "SCM_RIGHTS control message truncated (MSG_CTRUNC)".into(),
        ));
    }
    if let Some(err) = cloexec_err {
        return Err(err);
    }

    Ok((payload, received_fd))
}

/// Sends a length-prefixed `[len: u32 LE][payload]` message with an optional `SCM_RIGHTS` FD
/// over a `SOCK_STREAM` UNIX socket so back-to-back messages never coalesce on Linux.
pub fn send_framed_with_fd(sock_fd: RawFd, payload: &[u8], fd: Option<RawFd>) -> Result<()> {
    let len = u32::try_from(payload.len())
        .map_err(|_| ZulufsError::InvalidArgument("framed SCM_RIGHTS payload > u32::MAX".into()))?;
    let mut framed = Vec::with_capacity(4 + payload.len());
    framed.extend_from_slice(&len.to_le_bytes());
    framed.extend_from_slice(payload);
    send_with_fd(sock_fd, &framed, fd)
}

/// Receives a length-prefixed `[len: u32 LE][payload]` message + optional `SCM_RIGHTS` FD
/// without ever reading past the frame boundary on Linux or macOS `SOCK_STREAM` sockets.
pub fn recv_framed_with_fd(
    sock_fd: RawFd,
    max_payload: usize,
) -> Result<(Vec<u8>, Option<OwnedFd>)> {
    let mut received_fd: Option<OwnedFd> = None;

    let mut hdr = Vec::with_capacity(4);
    while hdr.len() < 4 {
        let (chunk, fd_opt) = recv_with_fd(sock_fd, 4 - hdr.len())?;
        if received_fd.is_none() {
            received_fd = fd_opt;
        }
        hdr.extend_from_slice(&chunk);
    }
    let len = u32::from_le_bytes(hdr[0..4].try_into().expect("4")) as usize;
    if len > max_payload {
        return Err(ZulufsError::Codec(format!(
            "framed SCM_RIGHTS payload length {len} exceeds max_payload {max_payload}"
        )));
    }

    let mut payload = Vec::with_capacity(len);
    while payload.len() < len {
        let (chunk, fd_opt) = recv_with_fd(sock_fd, len - payload.len())?;
        if received_fd.is_none() {
            received_fd = fd_opt;
        }
        payload.extend_from_slice(&chunk);
    }
    Ok((payload, received_fd))
}
