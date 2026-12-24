---
status: accepted
---

# Graceful-only `SCM_RIGHTS` FUSE handoff and immediate crash abort on unexpected Mount Daemon exit

`zulufs-fd-holder` retains and hands back the `/dev/fuse` file descriptor via `SCM_RIGHTS` **strictly during planned graceful upgrades (`SIGHUP`)** after the outgoing Mount Daemon drains in-flight `fpq->processing` and `USRBIO` queues, serializes open `fh`/directory-cursor/lock-session state, and writes a clean handoff marker. If the Mount Daemon exits unexpectedly (`SIGKILL`, OOMKill, or panic) without a clean handoff marker, `zulufs-fd-holder` immediately closes its `/dev/fuse` descriptor so the Linux kernel runs `fuse_abort_conn()`. `SCM_RIGHTS` hot-handoff is disabled when mounted in Linux 6.14 `FUSE_URING` mode.

## Considered Options

- **Keeping `/dev/fuse` open in `fd-holder` across unexpected crashes**: requests already read into the crashed daemon sit permanently in the Linux kernel's `fpq->processing` list with no kernel replay API, trapping affected PyTorch worker threads in unkillable `TASK_UNINTERRUPTIBLE` (`D`) state until a physical host reboot.
- **Claiming `SCM_RIGHTS` hot-upgrade compatibility with Linux 6.14 `FUSE_URING`**: `fs/fuse/dev_uring.c` binds `fc->ring` queues permanently to active `URING_CMD` SQEs inside the dying process's private `io_uring` instance, which cannot be re-adopted by a new process via `/dev/fuse`.

## Consequences

- Planned rolling client upgrades (`kubectl rollout restart` sending `SIGHUP`) complete seamlessly without `ENOTCONN` interruptions, while unexpected daemon crashes fail fast with recoverable I/O errors instead of wedging GPU hosts in `D`-state deadlocks.
- Deployments choose explicitly per mount between standard `/dev/fuse` (hot-upgradable via `fd-holder`) and Linux 6.14+ `FUSE_URING` (maximum FUSE IOPS, upgraded during node maintenance windows).
