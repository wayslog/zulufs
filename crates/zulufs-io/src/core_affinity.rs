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

/// Pins the calling OS thread to `core_id` and sets the thread-local worker ID to `core_id`.
///
/// - On Linux, invokes `libc::sched_setaffinity(0, ...)` to bind the thread to `core_id`.
/// - On macOS and other non-Linux platforms, safely records `core_id` as the thread-local
///   worker identity without invoking unsupported affinity syscalls.
pub fn pin_current_thread(core_id: usize) -> Result<()> {
    let cores = available_cores();
    if core_id >= cores {
        return Err(ZulufsError::InvalidArgument(format!(
            "core_id {core_id} out of range (available_cores = {cores})"
        )));
    }

    pin_os_thread(core_id)?;

    WORKER_ID.with(|cell| cell.set(Some(core_id)));
    PINNED_CORE_ID.with(|cell| cell.set(Some(core_id)));
    Ok(())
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
            let cores = available_cores();
            pin_current_thread(0).expect("pin core 0");
            assert_eq!(current_worker_id(), 0);
            assert_eq!(pinned_core_id(), Some(0));

            let err = pin_current_thread(cores).expect_err("out of range core_id must fail");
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
}
