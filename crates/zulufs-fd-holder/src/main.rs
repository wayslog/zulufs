//! Standalone `< 300`-line `zulufs-fd-holder` sidecar (`ADR-0007`) depending ONLY on `libc`.
//! Holds `/dev/fuse` across `< 50 ms` `SIGHUP` upgrades; immediately closes it on unexpected
//! `POLLHUP` (`SIGKILL`) or `2,000 ms` claim timeout to eliminate `TASK_UNINTERRUPTIBLE` hangs.

use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd, RawFd};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::time::{Duration, Instant};
use std::{env, fs, io, mem, path::Path, process::ExitCode, ptr};

const FD_SZ: usize = mem::size_of::<RawFd>();
#[cfg(target_os = "linux")]
const FLAGS: (libc::c_int, libc::c_int) = (libc::MSG_NOSIGNAL, libc::MSG_CMSG_CLOEXEC);
#[cfg(not(target_os = "linux"))]
const FLAGS: (libc::c_int, libc::c_int) = (0, 0);

type Frame = (u8, Vec<u8>, Option<OwnedFd>);

#[derive(Default)]
struct State {
    fuse_fd: Option<OwnedFd>,
    liveness: Option<OwnedFd>,
    mark: Option<(u32, String, Instant)>,
}

impl State {
    fn abort(&mut self) {
        (self.fuse_fd, self.liveness) = (None, None);
        let _ = self.mark.take().map(|(_, p, _)| fs::remove_file(p));
    }
    fn arm(&mut self, p: &[u8]) -> u8 {
        if self.fuse_fd.is_some()
            && p.len() > 4
            && let Ok(path) = String::from_utf8(p[4..].to_vec())
        {
            let crc = u32::from_le_bytes([p[0], p[1], p[2], p[3]]);
            self.mark = Some((crc, path, Instant::now() + Duration::from_millis(2_000)));
            return 0;
        }
        1
    }
}

fn crc32c(bytes: &[u8]) -> u32 {
    !bytes.iter().fold(!0u32, |mut c, &b| {
        c ^= u32::from(b);
        for _ in 0..8 {
            c = (c >> 1) ^ (0x82F6_3B78 & (c & 1).wrapping_neg());
        }
        c
    })
}

fn retry_eintr(mut f: impl FnMut() -> isize) -> io::Result<isize> {
    loop {
        let r = f();
        if r >= 0 {
            return Ok(r);
        }
        let e = io::Error::last_os_error();
        if e.raw_os_error() != Some(libc::EINTR) {
            return Err(e);
        }
    }
}

fn setopt<T>(fd: RawFd, opt: libc::c_int, val: &T) {
    let sz = mem::size_of::<T>() as libc::socklen_t;
    // SAFETY: `val` is a valid stack reference of size `sz` for `setsockopt`.
    unsafe {
        let _ = libc::setsockopt(fd, libc::SOL_SOCKET, opt, ptr::from_ref(val).cast(), sz);
    }
}

fn tune_fd(fd: RawFd, stream: bool) {
    // SAFETY: `fcntl(F_GETFD/F_SETFD)` only updates `FD_CLOEXEC` on an open descriptor.
    unsafe {
        let f = libc::fcntl(fd, libc::F_GETFD);
        if f >= 0 {
            let _ = libc::fcntl(fd, libc::F_SETFD, f | libc::FD_CLOEXEC);
        }
    }
    if stream {
        // SAFETY: `libc::timeval` is POD and valid when zero-initialized.
        let mut tv: libc::timeval = unsafe { mem::zeroed() };
        tv.tv_usec = 200_000;
        setopt(fd, libc::SO_RCVTIMEO, &tv);
        setopt(fd, libc::SO_SNDTIMEO, &tv);
        #[cfg(target_os = "macos")]
        setopt(fd, libc::SO_NOSIGPIPE, &1i32);
    }
}

fn init_msg(iov: &mut libc::iovec, n_fds: usize) -> (Vec<u64>, usize, libc::msghdr) {
    // SAFETY: `CMSG_SPACE` computes control buffer size for `n_fds` FDs; `msghdr` is POD.
    let (space, mut msg): (usize, libc::msghdr) = unsafe {
        (
            libc::CMSG_SPACE((n_fds * FD_SZ) as u32) as usize,
            mem::zeroed(),
        )
    };
    msg.msg_iov = iov;
    msg.msg_iovlen = 1;
    (vec![0u64; space.div_ceil(8)], space, msg)
}

fn send_reply(sock: RawFd, status: u8, fd: Option<RawFd>) -> io::Result<()> {
    let mut b = [status];
    let mut iov = libc::iovec {
        iov_base: b.as_mut_ptr().cast(),
        iov_len: 1,
    };
    let (mut cbuf, space, mut msg) = init_msg(&mut iov, 1);
    if let Some(raw) = fd {
        msg.msg_control = cbuf.as_mut_ptr().cast();
        msg.msg_controllen = space as _;
        // SAFETY: `msg_control` is aligned and sized `space` bytes for one `RawFd`.
        unsafe {
            let cm = libc::CMSG_FIRSTHDR(&msg);
            if !cm.is_null() {
                (*cm).cmsg_level = libc::SOL_SOCKET;
                (*cm).cmsg_type = libc::SCM_RIGHTS;
                (*cm).cmsg_len = libc::CMSG_LEN(FD_SZ as u32) as _;
                ptr::copy_nonoverlapping(ptr::from_ref(&raw).cast(), libc::CMSG_DATA(cm), FD_SZ);
                msg.msg_controllen = (*cm).cmsg_len;
            }
        }
    }
    // SAFETY: `msg` and backing buffers stay live across `sendmsg`.
    retry_eintr(|| unsafe { libc::sendmsg(sock, &msg, FLAGS.0) }).map(|_| ())
}

fn recv_msg(sock: RawFd) -> io::Result<Option<Frame>> {
    let mut buf = [0u8; 4099];
    let mut iov = libc::iovec {
        iov_base: buf.as_mut_ptr().cast(),
        iov_len: buf.len(),
    };
    let (mut cbuf, space, mut msg) = init_msg(&mut iov, 4);
    msg.msg_control = cbuf.as_mut_ptr().cast();
    msg.msg_controllen = space as _;
    // SAFETY: `msg` and backing buffers stay live across `recvmsg`.
    let n = retry_eintr(|| unsafe { libc::recvmsg(sock, &mut msg, FLAGS.1) })? as usize;
    if n == 0 {
        return Ok(None);
    }
    let mut got_fd = None;
    // SAFETY: Control headers came from `recvmsg` in `cbuf`; wrap all FDs in `OwnedFd`.
    unsafe {
        let hlen = libc::CMSG_LEN(0) as usize;
        let mut cm = libc::CMSG_FIRSTHDR(&msg);
        while !cm.is_null() {
            let clen = (*cm).cmsg_len as usize;
            let ok = (*cm).cmsg_level == libc::SOL_SOCKET && (*cm).cmsg_type == libc::SCM_RIGHTS;
            if ok && clen >= hlen + FD_SZ {
                let base = libc::CMSG_DATA(cm);
                for i in 0..(clen - hlen) / FD_SZ {
                    let mut raw: RawFd = -1;
                    ptr::copy_nonoverlapping(
                        base.add(i * FD_SZ),
                        ptr::from_mut(&mut raw).cast(),
                        FD_SZ,
                    );
                    if raw >= 0 {
                        tune_fd(raw, false);
                        got_fd.get_or_insert(OwnedFd::from_raw_fd(raw));
                    }
                }
            }
            cm = libc::CMSG_NXTHDR(&msg, cm);
        }
    }
    let plen = if n >= 3 {
        u16::from_le_bytes([buf[1], buf[2]]) as usize
    } else {
        4100
    };
    if (msg.msg_flags & libc::MSG_CTRUNC) != 0 || 3 + plen > n {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "bad frame"));
    }
    Ok(Some((buf[0], buf[3..3 + plen].to_vec(), got_fd)))
}

fn handle_client(st: &mut State, stream: UnixStream) {
    let raw = stream.as_raw_fd();
    tune_fd(raw, true);
    let Ok(Some((op, payload, fd_opt))) = recv_msg(raw) else {
        return;
    };
    match op {
        1 if fd_opt.is_some() => {
            st.fuse_fd = fd_opt;
            st.mark = None;
            let _ = send_reply(raw, 0, None);
            st.liveness = Some(OwnedFd::from(stream));
        }
        3 => {
            let valid = st.mark.as_ref().and_then(|(crc, path, dl)| {
                let ok = Instant::now() <= *dl && std::str::from_utf8(&payload).ok() == Some(path);
                (ok && fs::read(path).is_ok_and(|b| crc32c(&b) == *crc)).then(|| path.clone())
            });
            if let (Some(path), Some(fuse)) = (valid, st.fuse_fd.as_ref()) {
                let _ = fs::remove_file(&path);
                if send_reply(raw, 0, Some(fuse.as_raw_fd())).is_ok() {
                    let _retired = st.liveness.replace(OwnedFd::from(stream));
                    st.mark = None;
                    return;
                }
            }
            let _ = send_reply(raw, 1, None);
        }
        _ => {
            let _ = send_reply(raw, if op == 2 { st.arm(&payload) } else { 1 }, None);
        }
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().collect();
    let flag = |k: &str| {
        args.iter().enumerate().find_map(|(i, a)| {
            a.strip_prefix(k)?.strip_prefix('=').or_else(|| {
                (a == k)
                    .then(|| args.get(i + 1).map(String::as_str))
                    .flatten()
            })
        })
    };
    let pos1 = args
        .get(1)
        .map(String::as_str)
        .filter(|s| !s.starts_with('-'));
    let Some(sock) = flag("--sock").or(pos1) else {
        return ExitCode::FAILURE;
    };
    let _ = Path::new(sock)
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(fs::create_dir_all);
    let _ = fs::remove_file(sock);
    let Ok(listener) = UnixListener::bind(sock) else {
        return ExitCode::FAILURE;
    };
    let _ = fs::set_permissions(sock, fs::Permissions::from_mode(0o600));
    tune_fd(listener.as_raw_fd(), false);
    let _ = listener.set_nonblocking(true);
    let _ = flag("--ready-file").map(|rf| fs::write(rf, b"READY\n"));
    let (mut st, lfd) = (State::default(), listener.as_raw_fd());
    let pfd = |fd, events| libc::pollfd {
        fd,
        events,
        revents: 0,
    };
    loop {
        let now = Instant::now();
        if st.mark.as_ref().is_some_and(|(_, _, dl)| now >= *dl) {
            st.abort();
        }
        let ms: libc::c_int = st.mark.as_ref().map_or(-1, |(_, _, dl)| {
            dl.saturating_duration_since(now)
                .as_millis()
                .clamp(1, i32::MAX as u128) as _
        });
        let live = st.liveness.as_ref().map_or(-1, AsRawFd::as_raw_fd);
        let mut pfds = [
            pfd(lfd, libc::POLLIN),
            pfd(live, libc::POLLIN | libc::POLLHUP),
        ];
        // SAFETY: `pfds` points to `1` or `2` valid `pollfd` structs.
        if unsafe { libc::poll(pfds.as_mut_ptr(), if live >= 0 { 2 } else { 1 }, ms) } < 0 {
            if io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            break;
        }
        if live >= 0 && pfds[1].revents != 0 {
            match recv_msg(live) {
                Ok(Some((op, p, _))) => {
                    let _ = send_reply(live, if op == 2 { st.arm(&p) } else { 1 }, None);
                }
                Ok(None) | Err(_) => {
                    st.liveness = None;
                    if st.mark.is_none() {
                        st.abort();
                    }
                }
            }
        }
        if (pfds[0].revents & libc::POLLIN) != 0 {
            while let Ok((stream, _)) = listener.accept() {
                let _ = stream.set_nonblocking(false);
                handle_client(&mut st, stream);
            }
        }
    }
    let _ = listener.into_raw_fd();
    ExitCode::SUCCESS
}
