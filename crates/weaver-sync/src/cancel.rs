//! Cooperative cancellation token.
//!
//! Unlike the Odin version (`trigger` == destroy the resource), the token
//! keeps its state after cancellation: clones share the flag, waiting after
//! cancellation returns immediately, and dropping a token does not cancel
//! anything (cancellation is explicit via [`CancelToken::cancel`]).
//!
//! A token is a direct, user-owned handle: there is no implicit propagation or
//! parent/child hierarchy. To observe several cancellation sources, race their
//! [`CancelToken::cancelled`] operations in `select!`.
//!
//! `cancelled` is an `AtomicBool`; waiters live in a [`WakeAllList`] (a
//! reusable slot table, so waiting/cancelling allocates nothing once warm).

use std::cell::UnsafeCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use weaver_sync_core::{Complete, Operation, WaiterNode, WakeAllList, Waker};

struct TokenInner {
    cancelled: AtomicBool,
    waiters: WakeAllList,
}

#[derive(Clone)]
pub struct CancelToken {
    inner: Arc<TokenInner>,
}

impl CancelToken {
    pub fn new() -> CancelToken {
        CancelToken {
            inner: Arc::new(TokenInner {
                cancelled: AtomicBool::new(false),
                waiters: WakeAllList::new(),
            }),
        }
    }

    /// Triggers the token: wakes every current and future waiter. Idempotent.
    pub fn cancel(&self) {
        if self.inner.cancelled.swap(true, Ordering::AcqRel) {
            return;
        }
        self.inner.waiters.wake_all(true);
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::Acquire)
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
    fn cancel_is_idempotent_and_visible_to_clones() {
        let token = CancelToken::new();
        let clone = token.clone();
        assert!(!clone.is_cancelled());
        token.cancel();
        assert!(clone.is_cancelled());
        // Further cancels (on any clone) are idempotent no-ops.
        token.cancel();
        clone.cancel();
        assert!(token.is_cancelled());
    }
}
