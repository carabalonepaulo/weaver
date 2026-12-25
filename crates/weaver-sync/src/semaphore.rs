//! Counting semaphore (port of `async/semaphore.odin`).
//!
//! `release` hands the permit directly to the longest-waiting task (writing
//! its grant cell) instead of returning it to the counter, so a granted permit
//! cannot be stolen by a late `try_acquire`. FIFO order is preserved. The RAII
//! [`Permit`] releases on drop (the Odin `guard(sem)`).
//!
//! Acquiring is an [`Operation`]: `sem.acquire().wait(ctx)` to block or
//! `select!(ctx, p = sem.acquire() => ...)`.
//!
//! Cancellation safety: if a task is granted a permit and then force-unwound
//! before resuming, the operation's `Drop` passes the permit on.

use std::cell::UnsafeCell;
use std::ops::Deref;
use std::sync::{Arc, Mutex};

use weaver_sync_core::{
    Complete,
    Deliver, Operation, WaitQueue, WaiterId, Waker, lock, wake_waiter,
};

struct SemWaiter {
    waker: Waker,
    case: u32,
    /// Written `true` by `release` when the waiter is granted.
    granted: Deliver<bool>,
}

struct SemState {
    permits: usize,
    waiters: WaitQueue<SemWaiter>,
}

struct SemInner {
    state: Mutex<SemState>,
}

#[derive(Clone)]
pub struct Semaphore {
    inner: Arc<SemInner>,
}

impl Semaphore {
    pub fn new(permits: usize) -> Semaphore {
        assert!(permits > 0, "semaphore count must be positive");
        Semaphore {
            inner: Arc::new(SemInner {
                state: Mutex::new(SemState {
                    permits,
                    waiters: WaitQueue::new(),
                }),
            }),
        }
    }

    pub fn available(&self) -> usize {
        lock(&self.inner.state).permits
    }

    fn release_inner(&self) {
        let wake = {
            let mut st = lock(&self.inner.state);
            if let Some((_, waiter)) = st.waiters.pop_front() {
                let prev = waiter.granted.write(true);
                debug_assert!(prev.is_none());
                Some((waiter.waker, waiter.case))
            } else {
                st.permits += 1;
                None
            }
        };
        if let Some((waker, case)) = wake {
            wake_waiter(&waker, case, true);
        }
    }

    /// Non-blocking acquire.
    pub fn try_acquire(&self) -> Option<Permit<'_>> {
        let mut st = lock(&self.inner.state);
        if st.permits > 0 {
            st.permits -= 1;
            drop(st);
            Some(Permit { sem: self })
        } else {
            None
        }
    }

    /// Returns the operation that takes a permit, parking while none is
    /// available (FIFO). Output is a RAII [`Permit`].
    pub fn acquire(&self) -> Acquire<'_> {
        Acquire {
            sem: self,
            out: UnsafeCell::new(None),
            granted: UnsafeCell::new(None),
            owned: false,
            id: None,
        }
    }
}

/// RAII permit: releases the semaphore on drop.
pub struct Permit<'a> {
    sem: &'a Semaphore,
}

impl Permit<'_> {
    pub fn semaphore(&self) -> &Semaphore {
        self.sem
    }
}

impl Deref for Permit<'_> {
    type Target = Semaphore;
    fn deref(&self) -> &Semaphore {
        self.sem
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        self.sem.release_inner();
    }
}

/// Operation that acquires a permit (see [`Semaphore::acquire`]).
pub struct Acquire<'a> {
    sem: &'a Semaphore,
    out: UnsafeCell<Option<()>>,
    /// Unclaimed direct grant written by `release` (`Some(true)`).
    granted: UnsafeCell<Option<bool>>,
    /// Operation currently holds a permit that will be handed out by
    /// `take_output` (or released on drop if `take_output` never runs).
    owned: bool,
    id: Option<WaiterId>,
}

impl Acquire<'_> {
    fn claim_granted(&mut self) -> bool {
        let granted = unsafe { &mut *self.granted.get() };
        if *granted == Some(true) {
            *granted = None;
            self.owned = true;
            *self.out.get_mut() = Some(());
            true
        } else {
            false
        }
    }
}

impl<'a> Operation for Acquire<'a> {
    type Output = Permit<'a>;

    fn try_ready(&mut self) -> bool {
        if self.out.get_mut().is_some() {
            return true;
        }
        if self.claim_granted() {
            return true;
        }
        let mut st = lock(&self.sem.inner.state);
        if st.permits > 0 {
            st.permits -= 1;
            drop(st);
            self.owned = true;
            *self.out.get_mut() = Some(());
            return true;
        }
        false
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        if self.out.get_mut().is_some() {
            return false;
        }
        if self.claim_granted() {
            return false;
        }
        let mut st = lock(&self.sem.inner.state);
        if st.permits > 0 {
            st.permits -= 1;
            drop(st);
            self.owned = true;
            *self.out.get_mut() = Some(());
            return false;
        }
        self.id = Some(st.waiters.push_back(SemWaiter {
            waker: waker.clone(),
            case,
            granted: Deliver::new(&self.granted),
        }));
        true
    }

    fn complete(&mut self, ok: bool) -> Complete {
        if self.out.get_mut().is_some() {
            return Complete::Ready;
        }
        if ok {
            let _ = self.claim_granted();
        }
        Complete::Ready
    }

    fn unregister(&mut self) {
        if let Some(id) = self.id.take() {
            lock(&self.sem.inner.state).waiters.remove(id);
        }
    }

    fn take_output(&mut self) -> Permit<'a> {
        let () = self
            .out
            .get_mut()
            .take()
            .expect("semaphore operation output missing");
        self.owned = false;
        Permit { sem: self.sem }
    }
}

impl Drop for Acquire<'_> {
    fn drop(&mut self) {
        self.unregister();
        let has_grant = unsafe { *self.granted.get() } == Some(true);
        if self.owned || has_grant {
            self.owned = false;
            unsafe {
                *self.granted.get() = None;
            }
            self.sem.release_inner();
        }
    }
}
