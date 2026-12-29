//! Thread-local, zero-atomic, cancel-safe async mutex (`!Send`, `!Sync`) for per-slice
//! `SliceState` owned exclusively by one pinned slice worker (`ADR-0010`).

use std::cell::{Cell, RefCell, UnsafeCell};
use std::collections::VecDeque;
use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

/// Single-threaded async mutual exclusion primitive (`!Send`, `!Sync`).
///
/// Because each virtual allocation slice (`0..V`) is claimed exclusively (`M:1`) by one pinned
/// worker thread running a `current_thread` runtime + `LocalSet`, `LocalAsyncMutex` eliminates
/// all atomic CAS instructions, OS futexes, and cross-core cache-line bouncing while still
/// safely serializing concurrent local `.await` tasks targeting the same virtual slice.
pub(crate) struct LocalAsyncMutex<T> {
    locked: Cell<bool>,
    next_waiter_id: Cell<u64>,
    waiters: RefCell<VecDeque<(u64, Waker)>>,
    value: UnsafeCell<T>,
}

impl<T> LocalAsyncMutex<T> {
    pub(crate) fn new(value: T) -> Self {
        Self {
            locked: Cell::new(false),
            next_waiter_id: Cell::new(1),
            waiters: RefCell::new(VecDeque::new()),
            value: UnsafeCell::new(value),
        }
    }

    /// Attempts to acquire the local lock synchronously without suspending.
    #[inline]
    pub(crate) fn try_lock(&self) -> Option<LocalAsyncMutexGuard<'_, T>> {
        if self.locked.get() {
            None
        } else {
            self.locked.set(true);
            Some(LocalAsyncMutexGuard { mutex: self })
        }
    }

    /// Asynchronously acquires exclusive access on the owning worker's `LocalSet`.
    #[inline]
    pub(crate) fn lock(&self) -> LocalLockFuture<'_, T> {
        let id = self.next_waiter_id.get();
        self.next_waiter_id.set(id.wrapping_add(1).max(1));
        LocalLockFuture {
            mutex: self,
            waiter_id: id,
            registered: false,
        }
    }

    fn unlock(&self) {
        debug_assert!(self.locked.get(), "LocalAsyncMutex::unlock when not locked");
        self.locked.set(false);
        // Drain and wake all local waiters so cancellation of the head waiter can NEVER orphan
        // subsequent waiters. On a single-threaded LocalSet there is zero cross-core contention.
        let mut to_wake = VecDeque::new();
        std::mem::swap(&mut to_wake, &mut *self.waiters.borrow_mut());
        for (_, waker) in to_wake {
            waker.wake();
        }
    }

    fn remove_waiter(&self, waiter_id: u64) {
        self.waiters.borrow_mut().retain(|(id, _)| *id != waiter_id);
    }
}

/// Cancel-safe lock acquisition future returned by [`LocalAsyncMutex::lock`].
pub(crate) struct LocalLockFuture<'a, T> {
    mutex: &'a LocalAsyncMutex<T>,
    waiter_id: u64,
    registered: bool,
}

impl<'a, T> Future for LocalLockFuture<'a, T> {
    type Output = LocalAsyncMutexGuard<'a, T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if !self.mutex.locked.get() {
            if self.registered {
                self.mutex.remove_waiter(self.waiter_id);
                self.registered = false;
            }
            self.mutex.locked.set(true);
            return Poll::Ready(LocalAsyncMutexGuard { mutex: self.mutex });
        }

        let mut waiters = self.mutex.waiters.borrow_mut();
        if let Some((_, existing)) = waiters.iter_mut().find(|(id, _)| *id == self.waiter_id) {
            existing.clone_from(cx.waker());
        } else {
            waiters.push_back((self.waiter_id, cx.waker().clone()));
        }
        drop(waiters);
        self.registered = true;
        Poll::Pending
    }
}

impl<T> Drop for LocalLockFuture<'_, T> {
    fn drop(&mut self) {
        if self.registered {
            self.mutex.remove_waiter(self.waiter_id);
        }
    }
}

/// RAII exclusive guard for [`LocalAsyncMutex<T>`].
pub(crate) struct LocalAsyncMutexGuard<'a, T> {
    mutex: &'a LocalAsyncMutex<T>,
}

impl<T> Deref for LocalAsyncMutexGuard<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &Self::Target {
        // SAFETY: `LocalAsyncMutex` is `!Send + !Sync` and `self.mutex.locked == true` is
        // uniquely held by this guard on the owning thread until `Drop`.
        unsafe { &*self.mutex.value.get() }
    }
}

impl<T> DerefMut for LocalAsyncMutexGuard<'_, T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        // SAFETY: `LocalAsyncMutex` is `!Send + !Sync` and `self.mutex.locked == true` is
        // uniquely held by this guard on the owning thread until `Drop`.
        unsafe { &mut *self.mutex.value.get() }
    }
}

impl<T> Drop for LocalAsyncMutexGuard<'_, T> {
    fn drop(&mut self) {
        self.mutex.unlock();
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;
    use std::time::Duration;

    use super::*;

    #[test]
    fn local_async_mutex_serializes_tasks_and_survives_head_waiter_cancellation() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build current_thread runtime");
        let local = tokio::task::LocalSet::new();

        local.block_on(&rt, async {
            let mu = Rc::new(LocalAsyncMutex::new(0usize));

            // Hold guard while spawning two waiters; cancel the first waiter and verify the
            // second waiter still wakes and acquires cleanly without hanging.
            let mut guard = mu.lock().await;
            assert!(mu.try_lock().is_none());
            *guard = 1;

            let mu1 = Rc::clone(&mu);
            let t1 = tokio::task::spawn_local(async move {
                let mut g = mu1.lock().await;
                *g += 10;
            });

            let mu2 = Rc::clone(&mu);
            let t2 = tokio::task::spawn_local(async move {
                let mut g = mu2.lock().await;
                *g += 100;
            });

            // Let both waiters register in `waiters`.
            tokio::task::yield_now().await;
            tokio::task::yield_now().await;

            // Cancel the head waiter before releasing the lock.
            t1.abort();
            let _ = t1.await;

            drop(guard);

            tokio::time::timeout(Duration::from_secs(2), t2)
                .await
                .expect("second waiter must not hang after head waiter cancellation")
                .expect("t2 join");

            assert_eq!(*mu.try_lock().expect("try_lock after unlock"), 101);
        });
    }
}
