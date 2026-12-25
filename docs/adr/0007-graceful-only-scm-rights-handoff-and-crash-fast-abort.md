---
status: accepted
---

# Graceful-only `SCM_RIGHTS` FUSE handoff and immediate crash abort on unexpected Mount Daemon exit

`zulufs-fd-holder` retains and hands back the `/dev/fuse` file descriptor via `SCM_RIGHTS` **strictly during planned graceful upgrades (`Start-Before-Drain`)**: the successor Mount Daemon starts first in standby mode to finish slow RDMA `ibv_reg_mr` pinning (`0.8–2.5 s`) on both its internal buffer pool and duplicated active client `USRBIO Session` `shm_fd` arenas (`4–8+ GiB`, pre-synced via `SCM_RIGHTS` while the outgoing daemon continues serving at `0 ms` pause), metadata/storage pre-connections, and `Chain Table` warm-up before signaling the outgoing Mount Daemon to drain in-flight `fpq->processing` and `USRBIO` queues, set `RING_FLAG_DAEMON_UPGRADING` on `/dev/shm` rings (fallback for clients mid-handshake), renew `ClientSessionLease`, serialize open `fh`/directory-cursor/lock-session state, hand over live `USRBIO` `session_sock_fd`s + ring cursors, and write a clean handoff marker (`< 50 ms` cutover, safely inside the `3.5 s` `ClientSessionLease`). Until the clean handoff marker is written, `session_sock_fd` remains held exclusively by the outgoing daemon; if the Mount Daemon exits unexpectedly (`SIGKILL`, OOMKill, or panic) without a clean handoff marker, any standby process immediately unmaps pre-warmed arenas and `zulufs-fd-holder` immediately closes its `/dev/fuse` descriptor so the Linux kernel runs `fuse_abort_conn()`. `SCM_RIGHTS` hot-handoff is disabled when mounted in Linux 6.14 `FUSE_URING` mode.

## Considered Options

- **Keeping `/dev/fuse` open in `fd-holder` across unexpected crashes**: requests already read into the crashed daemon sit permanently in the Linux kernel's `fpq->processing` list with no kernel replay API, trapping affected PyTorch worker threads in unkillable `TASK_UNINTERRUPTIBLE` (`D`) state until a physical host reboot.
- **Claiming `SCM_RIGHTS` hot-upgrade compatibility with Linux 6.14 `FUSE_URING`**: `fs/fuse/dev_uring.c` binds `fc->ring` queues permanently to active `URING_CMD` SQEs inside the dying process's private `io_uring` instance, which cannot be re-adopted by a new process via `/dev/fuse`.

## Consequences

- Planned rolling client upgrades (`kubectl rollout restart` launching a standby successor before cutover) complete in `< 50 ms` without `ENOTCONN` interruptions, `ClientSessionLease` expirations, or PyTorch `USRBIO` disconnects, while unexpected daemon crashes fail fast with recoverable I/O errors instead of wedging GPU hosts in `D`-state deadlocks.
- Deployments choose explicitly per mount between standard `/dev/fuse` (hot-upgradable via `fd-holder`) and Linux 6.14+ `FUSE_URING` (maximum FUSE IOPS, upgraded during node maintenance windows).
