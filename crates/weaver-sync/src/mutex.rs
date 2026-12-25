//! Blocking mutex for weaver tasks (RAII guard, FIFO direct handoff).
//!
//! The data is protected by our own ownership flag while parked waiters use
//! weaver parking, so waiting for the lock never blocks an OS worker thread.
//! `MutexGuard` releases on drop and hands ownership straight to the
//! longest-waiting task; a task cancelled between grant and resume passes the
//! ownership on (drop guard), so no wakeup is lost.
//!
//! Locking is an [`Operation`]: `m.lock().wait(ctx)` to block, or
//! `select!(ctx, g = m.lock() => ...)` to combine with other waits.

use std::cell::UnsafeCell;
use std::ops::{Deref, DerefMut};
use std::sync::Mutex as StdMutex;

use weaver_sync_core::{
    Complete,
    Deliver, Operation, WaitQueue, WaiterId, Waker, lock, wake_waiter,
};

struct MutexWaiter {
    waker: Waker,
    case: u32,
    granted: Deliver<bool>,
}

struct MutexState {
    locked: bool,
    waiters: WaitQueue<MutexWaiter>,
}

pub struct Mutex<T> {
    state: StdMutex<MutexState>,
    value: UnsafeCell<T>,
}

// Safety: access to `value` is only handed out through `MutexGuard`, which is
// created only by winning the `locked` flag above; T: Send is the same bound
// std::sync::Mutex uses.
unsafe impl<T: Send> Send for Mutex<T> {}
unsafe impl<T: Send> Sync for Mutex<T> {}

impl<T> Mutex<T> {
    pub fn new(value: T) -> Mutex<T> {
        Mutex {
            state: StdMutex::new(MutexState {
                locked: false,
                waiters: WaitQueue::new(),
            }),
            value: UnsafeCell::new(value),
        }
    }

    pub fn into_inner(self) -> T {
        self.value.into_inner()
    }

    pub fn get_mut(&mut self) -> &mut T {
        self.value.get_mut()
    }

    /// Non-blocking lock attempt.
    pub fn try_lock(&self) -> Option<MutexGuard<'_, T>> {
        let mut st = lock(&self.state);
        if st.locked {
            return None;
        }
        st.locked = true;
        drop(st);
        Some(MutexGuard { mutex: self })
    }

    /// Returns the operation that locks the mutex, parking the current task
    /// while another task holds it. FIFO: the longest-waiting task is granted
    /// ownership on release.
    pub fn lock(&self) -> Lock<'_, T> {
        Lock {
            mutex: self,
            out: UnsafeCell::new(None),
            granted: UnsafeCell::new(None),
            owned: false,
            id: None,
        }
    }
}

/// Called with the state lock held while the mutex stays `locked = true`:
/// hands ownership to the longest waiter, or unlocks when nobody waits.
/// Returns the waker/case to notify after dropping the lock.
fn handoff(st: &mut MutexState) -> Option<(Waker, u32)> {
    if let Some((_, waiter)) = st.waiters.pop_front() {
        let prev = waiter.granted.write(true);
        debug_assert!(prev.is_none());
        Some((waiter.waker, waiter.case))
    } else {
        st.locked = false;
        None
    }
}

/// Operation that locks a mutex (see [`Mutex::lock`]).
pub struct Lock<'a, T> {
    mutex: &'a Mutex<T>,
    out: UnsafeCell<Option<()>>,
    /// Unclaimed ownership grant written during handoff (`Some(true)`).
    granted: UnsafeCell<Option<bool>>,
    owned: bool,
    id: Option<WaiterId>,
}

impl<T> Lock<'_, T> {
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

impl<'a, T> Operation for Lock<'a, T> {
    type Output = MutexGuard<'a, T>;

    fn try_ready(&mut self) -> bool {
        if self.out.get_mut().is_some() {
            return true;
        }
        if self.claim_granted() {
            return true;
        }
        let mut st = lock(&self.mutex.state);
        if !st.locked {
            st.locked = true;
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
        let mut st = lock(&self.mutex.state);
        if !st.locked {
            st.locked = true;
            drop(st);
            self.owned = true;
            *self.out.get_mut() = Some(());
            return false;
        }
        self.id = Some(st.waiters.push_back(MutexWaiter {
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
            lock(&self.mutex.state).waiters.remove(id);
        }
    }

    fn take_output(&mut self) -> MutexGuard<'a, T> {
        let () = self
            .out
            .get_mut()
            .take()
            .expect("mutex operation output missing");
        self.owned = false;
        MutexGuard { mutex: self.mutex }
    }
}

impl<T> Drop for Lock<'_, T> {
    fn drop(&mut self) {
        self.unregister();
        let has_grant = unsafe { *self.granted.get() } == Some(true);
        if self.owned || has_grant {
            self.owned = false;
            unsafe {
                *self.granted.get() = None;
            }
            let wake = {
                let mut st = lock(&self.mutex.state);
                handoff(&mut st)
            };
            if let Some((waker, case)) = wake {
                wake_waiter(&waker, case, true);
            }
        }
    }
}

/// RAII guard: releases the mutex (direct handoff to the next waiter) on drop.
pub struct MutexGuard<'a, T> {
    mutex: &'a Mutex<T>,
}

impl<T> Deref for MutexGuard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        unsafe { &*self.mutex.value.get() }
    }
}

impl<T> DerefMut for MutexGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        unsafe { &mut *self.mutex.value.get() }
    }
}

impl<T> Drop for MutexGuard<'_, T> {
    fn drop(&mut self) {
        let wake = {
            let mut st = lock(&self.mutex.state);
            handoff(&mut st)
        };
        if let Some((waker, case)) = wake {
            wake_waiter(&waker, case, true);
        }
    }
}
