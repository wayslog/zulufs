//! CPU topology discovery, thread-local worker identity, and OS thread affinity pinning.

use std::cell::Cell;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};

use zulufs_common::{Result, ZulufsError};

static NEXT_AUTO_WORKER_ID: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    /// Thread-local worker/core index used by per-core lock-free buffer shards.
    static WORKER_ID: Cell<Option<usize>> = const { Cell::new(None) };
    /// Explicit core ID pinned via [`pin_current_thread`], if any.
    static PINNED_CORE_ID: Cell<Option<usize>> = const { Cell::new(None) };
}

/// Returns the number of logical CPU cores available to this process (always `>= 1`).
#[inline]
pub fn available_cores() -> usize {
    std::thread::available_parallelism()
        .map(NonZeroUsize::get)
        .unwrap_or(1)
}

/// Returns the calling thread's stable worker ID (`0..available_cores()`, or the core ID
/// explicitly set via [`pin_current_thread`]).
///
/// Threads that have not explicitly called [`pin_current_thread`] are lazily assigned a
/// deterministic round-robin worker ID on first access so multi-threaded callers naturally
/// distribute across per-core lock-free shards.
#[inline]
pub fn current_worker_id() -> usize {
    WORKER_ID.with(|cell| {
        if let Some(id) = cell.get() {
            id
        } else {
            let cores = available_cores();
            let assigned = NEXT_AUTO_WORKER_ID.fetch_add(1, Ordering::Relaxed) % cores;
            cell.set(Some(assigned));
            assigned
        }
    })
}

/// Returns the core ID explicitly pinned on the calling thread, if [`pin_current_thread`] was called.
#[inline]
pub fn pinned_core_id() -> Option<usize> {
    PINNED_CORE_ID.with(Cell::get)
}

/// Returns the logical CPU IDs currently permitted by the OS affinity mask (always non-empty).
///
/// On Linux, queries `sched_getaffinity(0, ...)` so containers with non-zero cgroup cpusets
/// (e.g. CPUs `2,3`) pin workers onto permitted cores instead of failing with `EINVAL` on core `0`.
/// On non-Linux platforms, returns `0..available_cores()`.
pub fn allowed_cores() -> Vec<usize> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `cpu_set_t` is a POD C bitset; zero-initializing it is valid.
        let mut cpuset: libc::cpu_set_t = unsafe { std::mem::zeroed() };
        // SAFETY: Passing a valid mutable pointer to `cpuset` and its exact byte size to
        // `sched_getaffinity(0, ...)` is sound on Linux.
        let rc = unsafe {
            libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut cpuset)
        };
        if rc == 0 {
            let mut cores = Vec::new();
            for cpu in 0..(libc::CPU_SETSIZE as usize) {
                // SAFETY: `cpu < CPU_SETSIZE` and `cpuset` was populated by `sched_getaffinity`.
                if unsafe { libc::CPU_ISSET(cpu, &cpuset) } {
                    cores.push(cpu);
                }
            }
            if !cores.is_empty() {
                return cores;
            }
        }
    }
    (0..available_cores()).collect()
}

/// Pins the calling OS thread to `core_id` and sets the thread-local worker ID to `core_id`.
///
/// - On Linux, invokes `libc::sched_setaffinity(0, ...)` to bind the thread to `core_id`.
/// - On macOS and other non-Linux platforms, safely records `core_id` as the thread-local
///   worker identity without invoking unsupported affinity syscalls.
pub fn pin_current_thread(core_id: usize) -> Result<()> {
    let allowed = allowed_cores();
    if !allowed.contains(&core_id) {
        return Err(ZulufsError::InvalidArgument(format!(
            "core_id {core_id} is not in allowed_cores ({allowed:?})"
        )));
    }

    pin_os_thread(core_id)?;

    WORKER_ID.with(|cell| cell.set(Some(core_id)));
    PINNED_CORE_ID.with(|cell| cell.set(Some(core_id)));
    Ok(())
}

/// Pins a numbered runtime slice worker (`0..W`) onto a deterministic permitted CPU core
/// (`allowed_cores()[worker_id % allowed.len()]`) while preserving `current_worker_id() == worker_id`.
///
/// Unlike [`pin_current_thread`], this supports `W > available_cores()` cleanly and respects
/// Linux cgroup cpusets. If the OS refuses `sched_setaffinity` (e.g. restricted sandbox), logs a
/// warning, still assigns `current_worker_id() == worker_id`, and returns `None`.
pub fn pin_worker_thread_best_effort(worker_id: usize) -> Option<usize> {
    WORKER_ID.with(|cell| cell.set(Some(worker_id)));
    let allowed = allowed_cores();
    let core_id = allowed[worker_id % allowed.len()];
    match pin_os_thread(core_id) {
        Ok(()) => {
            PINNED_CORE_ID.with(|cell| cell.set(Some(core_id)));
            Some(core_id)
        }
        Err(err) => {
            tracing::warn!(
                worker_id,
                core_id,
                error = %err,
                "failed to set OS CPU affinity for slice worker; continuing unpinned"
            );
            PINNED_CORE_ID.with(|cell| cell.set(None));
            None
        }
    }
}

#[cfg(target_os = "linux")]
fn pin_os_thread(core_id: usize) -> Result<()> {
    if core_id >= libc::CPU_SETSIZE as usize {
        return Err(ZulufsError::InvalidArgument(format!(
            "core_id {core_id} exceeds CPU_SETSIZE ({})",
            libc::CPU_SETSIZE
        )));
    }

    // SAFETY: `cpu_set_t` is a POD C bitset; zeroing it with `std::mem::zeroed` and initializing
    // it with `CPU_ZERO` / `CPU_SET` for a validated `core_id < CPU_SETSIZE` before calling
    // `sched_setaffinity(0, sizeof(cpu_set_t), &cpuset)` is sound on Linux.
    let rc = unsafe {
        let mut cpuset: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut cpuset);
        libc::CPU_SET(core_id, &mut cpuset);
        libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &cpuset)
    };

    if rc != 0 {
        return Err(ZulufsError::Io(std::io::Error::last_os_error()));
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn pin_os_thread(_core_id: usize) -> Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn available_cores_is_at_least_one() {
        assert!(available_cores() >= 1);
    }

    #[test]
    fn pin_current_thread_updates_worker_id_and_rejects_out_of_range() {
        let handle = std::thread::spawn(|| {
            let allowed = allowed_cores();
            let valid_core = allowed[0];
            pin_current_thread(valid_core).expect("pin allowed core");
            assert_eq!(current_worker_id(), valid_core);
            assert_eq!(pinned_core_id(), Some(valid_core));

            let invalid_core = allowed.iter().copied().max().unwrap_or(0) + 1;
            let err = pin_current_thread(invalid_core).expect_err("out of range core_id must fail");
            assert!(matches!(err, ZulufsError::InvalidArgument(_)));
        });
        handle.join().expect("thread join");
    }

    #[test]
    fn unpinned_threads_get_stable_worker_ids() {
        let handle = std::thread::spawn(|| {
            let first = current_worker_id();
            let second = current_worker_id();
            assert_eq!(first, second);
            assert!(first < available_cores());
        });
        handle.join().expect("thread join");
    }

    #[test]
    fn pin_worker_thread_best_effort_supports_worker_ids_above_core_count() {
        let handle = std::thread::spawn(|| {
            let allowed = allowed_cores();
            assert!(!allowed.is_empty());
            let worker_id = allowed.len() + 3;
            let pinned = pin_worker_thread_best_effort(worker_id);
            assert_eq!(current_worker_id(), worker_id);
            if let Some(core_id) = pinned {
                assert_eq!(core_id, allowed[worker_id % allowed.len()]);
                assert_eq!(pinned_core_id(), Some(core_id));
            }
        });
        handle.join().expect("thread join");
    }
}
