//! Unbuffered broadcast signal (port of `async/signal.odin`).
//!
//! `emit` wakes every waiter currently registered; emissions are never
//! buffered (an emit with no waiters is dropped). `close` wakes current and
//! future waiters with `false`.
//!
//! Waiter registration is lock-free: [`WakeAllList`] (atomic waiter nodes +
//! SegQueue) and an `AtomicBool` for `closed`.

use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use weaver_sync_core::{Complete, Operation, WaiterNode, Waker, WakeAllList};

struct SignalInner {
    closed: AtomicBool,
    waiters: WakeAllList,
}

#[derive(Clone)]
pub struct Signal {
    inner: Arc<SignalInner>,
}

impl Signal {
    pub fn new() -> Signal {
        Signal {
            inner: Arc::new(SignalInner {
                closed: AtomicBool::new(false),
                waiters: WakeAllList::new(),
            }),
        }
    }

    /// Wakes every current waiter. No-op when nobody is waiting.
    pub fn emit(&self) {
        if !self.inner.closed.load(Ordering::Acquire) {
            self.inner.waiters.wake_all(true);
        }
    }

    /// Closes the signal: current and future waits return `false`.
    pub fn close(&self) {
        if self.inner.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        self.inner.waiters.wake_all(false);
    }

    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    /// Returns the operation that waits for an emit (`true`) or close
    /// (`false`). Ready immediately when already closed.
    pub fn wait(&self) -> SignalWait<'_> {
        SignalWait {
            inner: &self.inner,
            out: UnsafeCell::new(None),
            node: None,
        }
    }
}

impl Default for Signal {
    fn default() -> Self {
        Signal::new()
    }
}

/// Operation that waits for a signal (see [`Signal::wait`]).
pub struct SignalWait<'a> {
    inner: &'a SignalInner,
    out: UnsafeCell<Option<bool>>,
    node: Option<Arc<WaiterNode>>,
}

impl Operation for SignalWait<'_> {
    type Output = bool;

    fn try_ready(&mut self) -> bool {
        if self.out.get_mut().is_some() {
            return true;
        }
        if self.inner.closed.load(Ordering::Acquire) {
            *self.out.get_mut() = Some(false);
            return true;
        }
        false
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        if self.out.get_mut().is_some() {
            return false;
        }
        if self.inner.closed.load(Ordering::Acquire) {
            *self.out.get_mut() = Some(false);
            return false;
        }
        let node = self.inner.waiters.register(waker.clone(), case);
        // Re-check after publishing the waiter: if close happened after the
        // first check and its wake_all already ran, cancel our node (tombstone
        // dropped by compaction) and retry through try_ready. If cancel fails
        // the node was claimed by a wake in flight, which will wake us.
        if self.inner.closed.load(Ordering::Acquire) {
            if node.cancel() {
                *self.out.get_mut() = Some(false);
                return false;
            }
            return true;
        }
        self.node = Some(node);
        true
    }

    fn complete(&mut self, ok: bool) -> Complete {
        if self.out.get_mut().is_none() {
            *self.out.get_mut() = Some(ok);
        }
        Complete::Ready
    }

    fn unregister(&mut self) {
        if let Some(node) = self.node.take() {
            let _ = node.cancel();
        }
    }

    fn take_output(&mut self) -> bool {
        self.out
            .get_mut()
            .take()
            .expect("signal operation output missing")
    }
}

impl Drop for SignalWait<'_> {
    fn drop(&mut self) {
        self.unregister();
    }
}
