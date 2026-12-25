//! Wait group: `add` before spawning work, `done` when it finishes; `wait`
//! returns an [`Operation`] that completes when the count reaches zero.
//!
//! `count` is an `AtomicUsize` and waiters live in a [`WakeAllList`] (reusable
//! slot table).

use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use weaver_sync_core::{Complete, Operation, WaiterNode, WakeAllList, Waker};

struct WaitGroupInner {
    count: AtomicUsize,
    waiters: WakeAllList,
}

#[derive(Clone)]
pub struct WaitGroup {
    inner: Arc<WaitGroupInner>,
}

impl WaitGroup {
    pub fn new() -> WaitGroup {
        WaitGroup {
            inner: Arc::new(WaitGroupInner {
                count: AtomicUsize::new(0),
                waiters: WakeAllList::new(),
            }),
        }
    }

    pub fn add(&self, n: usize) {
        if n > 0 {
            self.inner.count.fetch_add(n, Ordering::AcqRel);
        }
    }

    pub fn done(&self) {
        let previous = self.inner.count.fetch_sub(1, Ordering::AcqRel);
        assert!(previous > 0, "wait group count is already zero");
        if previous == 1 {
            self.inner.waiters.wake_all(true);
        }
    }

    /// Returns the operation that completes when the count reaches zero
    /// (ready immediately when it is already zero).
    pub fn wait(&self) -> WaitGroupWait<'_> {
        WaitGroupWait {
            inner: &self.inner,
            out: UnsafeCell::new(None),
            node: None,
        }
    }
}

impl Default for WaitGroup {
    fn default() -> Self {
        WaitGroup::new()
    }
}

/// Operation that waits for a wait group (see [`WaitGroup::wait`]).
pub struct WaitGroupWait<'a> {
    inner: &'a WaitGroupInner,
    out: UnsafeCell<Option<()>>,
    node: Option<WaiterNode<'a>>,
}

impl Operation for WaitGroupWait<'_> {
    type Output = ();

    fn try_ready(&mut self) -> bool {
        if self.out.get_mut().is_some() {
            return true;
        }
        if self.inner.count.load(Ordering::Acquire) == 0 {
            *self.out.get_mut() = Some(());
            return true;
        }
        false
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        if self.out.get_mut().is_some() {
            return false;
        }
        if self.inner.count.load(Ordering::Acquire) == 0 {
            *self.out.get_mut() = Some(());
            return false;
        }
        let mut node = self.inner.waiters.register(waker.clone(), case);
        // Re-check after publishing: `done` may have hit zero and woken
        // everyone before our push. Cancel the node and retry; if cancel fails
        // the node was claimed by the done wake (in flight).
        if self.inner.count.load(Ordering::Acquire) == 0 {
            if node.cancel() {
                *self.out.get_mut() = Some(());
                return false;
            }
            return true;
        }
        self.node = Some(node);
        true
    }

    fn complete(&mut self, ok: bool) -> Complete {
        if ok && self.out.get_mut().is_none() {
            *self.out.get_mut() = Some(());
        }
        Complete::Ready
    }

    fn unregister(&mut self) {
        if let Some(mut node) = self.node.take() {
            let _ = node.cancel();
        }
    }

    fn take_output(&mut self) -> () {
        self.out
            .get_mut()
            .take()
            .expect("wait group operation output missing")
    }
}

impl Drop for WaitGroupWait<'_> {
    fn drop(&mut self) {
        self.unregister();
    }
}
