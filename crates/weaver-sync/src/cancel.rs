//! Cooperative cancellation token with parent/child hierarchy.
//!
//! Unlike the Odin version (`trigger` == destroy the resource), the token
//! keeps its state after cancellation: clones share the flag, waiting after
//! cancellation returns immediately, and dropping a token does not cancel
//! anything (cancellation is explicit via [`CancelToken::cancel`]).
//!
//! Child tokens ([`CancelToken::child_token`]) are cancelled when their
//! parent is cancelled, but cancelling a child does not cancel its parent or
//! siblings. Cancelling a token also runs callbacks registered with
//! [`CancelToken::on_cancel`] (used by scopes to force-cancel their child
//! tasks).
//!
//! `cancelled` is an `AtomicBool`; waiters live in a [`WakeAllList`] (a
//! reusable slot table, so waiting/cancelling allocates nothing once warm).
//! The rarely-touched descendant/callback registry stays behind its own
//! `Mutex`.

use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use weaver_sync_core::{Complete, Operation, WaiterNode, WakeAllList, Waker, lock};

type Callback = Box<dyn FnOnce() + Send + 'static>;

struct Descendants {
    children: Vec<Weak<TokenInner>>,
    callbacks: Vec<Callback>,
    /// Next child count at which dead weak references are pruned. Doubling
    /// this after each prune keeps the amortized cost O(1) per spawned child
    /// while bounding the memory held by long-lived parents.
    prune_at: usize,
}

struct TokenInner {
    cancelled: AtomicBool,
    waiters: WakeAllList,
    descendants: Mutex<Descendants>,
}

fn new_inner() -> Arc<TokenInner> {
    Arc::new(TokenInner {
        cancelled: AtomicBool::new(false),
        waiters: WakeAllList::new(),
        descendants: Mutex::new(Descendants {
            children: Vec::new(),
            callbacks: Vec::new(),
            prune_at: 64,
        }),
    })
}

#[derive(Clone)]
pub struct CancelToken {
    inner: Arc<TokenInner>,
}

impl CancelToken {
    pub fn new() -> CancelToken {
        CancelToken { inner: new_inner() }
    }

    /// Triggers the token (and all its descendants): wakes every current and
    /// future waiter and runs cancellation callbacks. Idempotent.
    pub fn cancel(&self) {
        // Only one canceller propagates; waiters of self are woken here.
        if self.inner.cancelled.swap(true, Ordering::AcqRel) {
            return;
        }
        // Walk self and its descendants without allocating when there are no
        // children (the common case): the work stack only grows on demand.
        let mut stack: Vec<Arc<TokenInner>> = Vec::new();
        let mut current = self.inner.clone();
        let mut first = true;
        loop {
            if !first && current.cancelled.swap(true, Ordering::AcqRel) {
                match stack.pop() {
                    Some(next) => {
                        current = next;
                        continue;
                    }
                    None => break,
                }
            }
            first = false;

            current.waiters.wake_all(true);

            let (callbacks, children) = {
                let mut descendants = lock(&current.descendants);
                let callbacks = std::mem::take(&mut descendants.callbacks);
                let children = std::mem::take(&mut descendants.children);
                descendants.prune_at = 64;
                let mut upgraded = Vec::with_capacity(children.len());
                for weak in children {
                    if let Some(child) = weak.upgrade() {
                        upgraded.push(child);
                    }
                }
                (callbacks, upgraded)
            };
            for callback in callbacks {
                callback();
            }
            if !children.is_empty() {
                stack.extend(children);
            }
            match stack.pop() {
                Some(next) => current = next,
                None => break,
            }
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::Acquire)
    }

    /// Creates a token that is cancelled when `self` is cancelled (or
    /// immediately if `self` already is). Cancelling the child does not
    /// cancel the parent.
    pub fn child_token(&self) -> CancelToken {
        let child = new_inner();
        let parent_cancelled = {
            let mut descendants = lock(&self.inner.descendants);
            if self.inner.cancelled.load(Ordering::Acquire) {
                true
            } else {
                if descendants.children.len() >= descendants.prune_at {
                    descendants.children.retain(|weak| weak.strong_count() > 0);
                    descendants.prune_at = (descendants.children.len().saturating_mul(2)).max(64);
                }
                descendants.children.push(Arc::downgrade(&child));
                false
            }
        };
        if parent_cancelled {
            child.cancelled.store(true, Ordering::Release);
        }
        CancelToken { inner: child }
    }

    /// Registers a callback run once when the token is cancelled (immediately
    /// if it already is). Used by the runtime's scopes to force-cancel child
    /// tasks; not meant as a general user API.
    #[doc(hidden)]
    pub fn on_cancel(&self, callback: impl FnOnce() + Send + 'static) {
        let mut callback = Some(Box::new(callback) as Callback);
        let run_now = {
            let mut descendants = lock(&self.inner.descendants);
            if self.inner.cancelled.load(Ordering::Acquire) {
                true
            } else {
                descendants.callbacks.push(callback.take().expect("callback"));
                false
            }
        };
        if run_now {
            callback.take().expect("callback")();
        }
    }

    /// Returns the operation that completes when the token is cancelled
    /// (ready immediately when it already is).
    pub fn cancelled(&self) -> Cancelled<'_> {
        Cancelled {
            inner: &self.inner,
            out: UnsafeCell::new(None),
            node: None,
        }
    }
}

impl Default for CancelToken {
    fn default() -> Self {
        CancelToken::new()
    }
}

/// Operation that waits for cancellation (see [`CancelToken::cancelled`]).
pub struct Cancelled<'a> {
    inner: &'a TokenInner,
    out: UnsafeCell<Option<()>>,
    node: Option<WaiterNode<'a>>,
}

impl Operation for Cancelled<'_> {
    type Output = ();

    fn try_ready(&mut self) -> bool {
        if self.out.get_mut().is_some() {
            return true;
        }
        if self.inner.cancelled.load(Ordering::Acquire) {
            *self.out.get_mut() = Some(());
            return true;
        }
        false
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        if self.out.get_mut().is_some() {
            return false;
        }
        if self.inner.cancelled.load(Ordering::Acquire) {
            *self.out.get_mut() = Some(());
            return false;
        }
        let mut node = self.inner.waiters.register(waker.clone(), case);
        // Re-check after publishing: cancel may have run wake_all before our
        // push. Cancel our node and retry; if cancel fails the node was already
        // claimed by the cancellation wake (in flight).
        if self.inner.cancelled.load(Ordering::Acquire) {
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
            .expect("cancel operation output missing")
    }
}

impl Drop for Cancelled<'_> {
    fn drop(&mut self) {
        self.unregister();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dead_child_tokens_are_pruned() {
        let parent = CancelToken::new();
        for _ in 0..5000 {
            let child = parent.child_token();
            drop(child);
        }
        let len = lock(&parent.inner.descendants).children.len();
        assert!(len <= 64, "dead children retained: {len}");
    }

    #[test]
    fn live_children_survive_pruning_and_are_cancelled() {
        let parent = CancelToken::new();
        let live: Vec<CancelToken> = (0..10).map(|_| parent.child_token()).collect();
        for _ in 0..5000 {
            let dead = parent.child_token();
            drop(dead);
        }
        {
            let d = lock(&parent.inner.descendants);
            assert!(
                d.children.len() <= 64,
                "children list not pruned: {}",
                d.children.len()
            );
        }
        parent.cancel();
        for child in &live {
            assert!(child.is_cancelled());
        }
        assert!(lock(&parent.inner.descendants).children.is_empty());
    }
}
