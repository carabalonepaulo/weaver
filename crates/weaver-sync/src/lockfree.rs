//! Experimental lock-free unbounded MPMC channel.
//!
//! Prototype for the "lock-free waiters" investigation: the item buffer is a
//! `crossbeam_queue::SegQueue<T>` and receiver waiters are heap-allocated
//! `Arc<RecvNode<T>>` nodes pushed into another `SegQueue`.
//!
//! * The handoff value lives in the **node** (not in a waiting task's stack
//!   cell): the sender claims a `Waiting` receiver with a CAS, writes the
//!   value into the node, marks it `Done` and wakes it. Because the node is
//!   `Arc`-owned by both sides, an operation can cancel/return while a
//!   claimed sender still holds the node — no stack-cell handshake spin.
//! * A sender scans waiters first (direct handoff, which preserves the
//!   "handoff cannot be stolen" property), otherwise pushes into the buffer
//!   and re-checks the waiters: if a receiver registered in between, the
//!   sender pops the **oldest** buffered value and hands it to that receiver.
//!   A receiver that publishes its node then sees buffered data/close tries to
//!   cancel the node; if the cancel fails a sender already claimed it and will
//!   deliver the value into the node.
//! * Cancelled nodes are tombstones; the waiter queue compacts every 64
//!   registrations, skipping tombstones when claiming.
//!
//! Bounded channels (which also need parked senders + slot reservation) are
//! not part of this prototype.

use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;

use crossbeam_queue::SegQueue;
use weaver_sync_core::{Complete, Operation, Waker, wake_waiter};

use crate::SendError;

const WAITING: u8 = 0;
const CLAIMED: u8 = 1;
const CANCELLED: u8 = 2;
const DONE: u8 = 3;

const SEND_CLOSED: u8 = 1;
const RECV_CLOSED: u8 = 2;

struct RecvNode<T> {
    waker: Waker,
    case: u32,
    state: AtomicU8,
    /// Value delivered by a direct handoff (written by the claimer before
    /// `DONE`, read by the receiver after waking).
    handoff: UnsafeCell<Option<T>>,
}

// Safety: `handoff` is only written by the single thread that wins the
// `Waiting -> Claimed` CAS and only read after the node is observed `Done`
// (Release store / wake Acquire ordering), or by the receiver when it won
// `Waiting -> Cancelled` (no claimer exists).
unsafe impl<T: Send> Send for RecvNode<T> {}
unsafe impl<T: Send> Sync for RecvNode<T> {}

impl<T> RecvNode<T> {
    fn cancel(&self) -> bool {
        self.state
            .compare_exchange(WAITING, CANCELLED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }
}

struct RecvWaiters<T> {
    queue: SegQueue<Arc<RecvNode<T>>>,
    registrations: AtomicUsize,
}

impl<T> RecvWaiters<T> {
    fn new() -> RecvWaiters<T> {
        RecvWaiters {
            queue: SegQueue::new(),
            registrations: AtomicUsize::new(0),
        }
    }

    fn push(&self, node: Arc<RecvNode<T>>) {
        self.queue.push(node);
        let n = self.registrations.fetch_add(1, Ordering::Relaxed);
        if n % 64 == 63 {
            self.compact();
        }
    }

    fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    /// Pops and claims the first `Waiting` node (FIFO; tombstones skipped).
    fn claim_one(&self) -> Option<Arc<RecvNode<T>>> {
        while let Some(node) = self.queue.pop() {
            if node
                .state
                .compare_exchange(WAITING, CLAIMED, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Some(node);
            }
        }
        None
    }

    /// Claims every `Waiting` node and wakes it with `ok = false` (closed).
    fn wake_all_closed(&self) {
        while let Some(node) = self.queue.pop() {
            if node
                .state
                .compare_exchange(WAITING, CLAIMED, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                node.state.store(DONE, Ordering::Release);
                wake_waiter(&node.waker, node.case, false);
            }
        }
    }

    /// Keeps waiting nodes in FIFO order, drops cancelled tombstones.
    fn compact(&self) {
        let mut keep = Vec::new();
        while let Some(node) = self.queue.pop() {
            if node.state.load(Ordering::Acquire) == WAITING {
                keep.push(node);
            }
        }
        for node in keep {
            self.queue.push(node);
        }
    }
}

struct LockFreeInner<T> {
    buffer: SegQueue<T>,
    recv_waiters: RecvWaiters<T>,
    flags: AtomicU8,
    senders: AtomicUsize,
    receivers: AtomicUsize,
}

impl<T> LockFreeInner<T> {
    fn close_sends(&self) {
        if self.flags.fetch_or(SEND_CLOSED, Ordering::AcqRel) & SEND_CLOSED != 0 {
            return;
        }
        self.recv_waiters.wake_all_closed();
    }

    fn close_recvs(&self) {
        if self.flags.fetch_or(RECV_CLOSED, Ordering::AcqRel) & RECV_CLOSED != 0 {
            return;
        }
        self.recv_waiters.wake_all_closed();
        while self.buffer.pop().is_some() {}
    }

    fn is_send_closed(&self) -> bool {
        self.flags.load(Ordering::Acquire) & (SEND_CLOSED | RECV_CLOSED) != 0
    }

    fn is_recv_closed(&self) -> bool {
        self.flags.load(Ordering::Acquire) & (SEND_CLOSED | RECV_CLOSED) != 0
    }
}

/// Lock-free unbounded channel pair.
pub fn unbounded<T>() -> (LockFreeSender<T>, LockFreeReceiver<T>) {
    let inner = Arc::new(LockFreeInner {
        buffer: SegQueue::new(),
        recv_waiters: RecvWaiters::new(),
        flags: AtomicU8::new(0),
        senders: AtomicUsize::new(1),
        receivers: AtomicUsize::new(1),
    });
    (
        LockFreeSender {
            inner: inner.clone(),
        },
        LockFreeReceiver { inner },
    )
}

pub struct LockFreeSender<T> {
    inner: Arc<LockFreeInner<T>>,
}

impl<T> Clone for LockFreeSender<T> {
    fn clone(&self) -> Self {
        self.inner.senders.fetch_add(1, Ordering::Relaxed);
        LockFreeSender {
            inner: self.inner.clone(),
        }
    }
}

impl<T> Drop for LockFreeSender<T> {
    fn drop(&mut self) {
        if self.inner.senders.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.inner.close_sends();
        }
    }
}

impl<T> LockFreeSender<T> {
    pub fn send(&self, value: T) -> LfSend<'_, T> {
        LfSend {
            inner: &self.inner,
            value: UnsafeCell::new(Some(value)),
            out: UnsafeCell::new(None),
        }
    }

    pub fn close(&self) {
        self.inner.close_sends();
    }
}

/// Operation that sends a value on the lock-free channel.
pub struct LfSend<'a, T> {
    inner: &'a LockFreeInner<T>,
    value: UnsafeCell<Option<T>>,
    out: UnsafeCell<Option<Result<(), SendError<T>>>>,
}

impl<T> Operation for LfSend<'_, T> {
    type Output = Result<(), SendError<T>>;

    fn try_ready(&mut self) -> bool {
        if self.out.get_mut().is_some() {
            return true;
        }
        if self.inner.is_send_closed() {
            let v = self.value.get_mut().take().expect("send value");
            *self.out.get_mut() = Some(Err(SendError(v)));
            return true;
        }

        // Direct handoff to the oldest parked receiver.
        if let Some(node) = self.inner.recv_waiters.claim_one() {
            let v = self.value.get_mut().take().expect("send value");
            unsafe {
                *node.handoff.get() = Some(v);
            }
            node.state.store(DONE, Ordering::Release);
            wake_waiter(&node.waker, node.case, true);
            *self.out.get_mut() = Some(Ok(()));
            return true;
        }

        // No parked receiver: buffer the value, then re-check waiters to close
        // the lost-wake race with a receiver that registered after our scan.
        let v = self.value.get_mut().take().expect("send value");
        self.inner.buffer.push(v);
        if !self.inner.recv_waiters.is_empty() {
            // Hand the oldest buffered value to the receiver.
            if let Some(w) = self.inner.buffer.pop() {
                if let Some(node) = self.inner.recv_waiters.claim_one() {
                    unsafe {
                        *node.handoff.get() = Some(w);
                    }
                    node.state.store(DONE, Ordering::Release);
                    wake_waiter(&node.waker, node.case, true);
                } else {
                    // Everyone cancelled meanwhile: put the value back.
                    self.inner.buffer.push(w);
                }
            }
            // If pop returned None another fast receiver took the value; the
            // waiting nodes simply stay parked for future sends.
        }
        *self.out.get_mut() = Some(Ok(()));
        true
    }

    fn register(&mut self, _waker: &Waker, _case: u32) -> bool {
        // Unbounded sends never park.
        true
    }

    fn complete(&mut self, _ok: bool) -> Complete {
        if self.out.get_mut().is_some() {
            return Complete::Ready;
        }
        let out = match self.value.get_mut().take() {
            Some(v) => Err(SendError(v)),
            None => Ok(()),
        };
        *self.out.get_mut() = Some(out);
        Complete::Ready
    }

    fn unregister(&mut self) {}

    fn take_output(&mut self) -> Result<(), SendError<T>> {
        self.out
            .get_mut()
            .take()
            .expect("lockfree send output missing")
    }
}

impl<T> Drop for LfSend<'_, T> {
    fn drop(&mut self) {
        self.unregister();
    }
}

pub struct LockFreeReceiver<T> {
    inner: Arc<LockFreeInner<T>>,
}

impl<T> Clone for LockFreeReceiver<T> {
    fn clone(&self) -> Self {
        self.inner.receivers.fetch_add(1, Ordering::Relaxed);
        LockFreeReceiver {
            inner: self.inner.clone(),
        }
    }
}

impl<T> Drop for LockFreeReceiver<T> {
    fn drop(&mut self) {
        if self.inner.receivers.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.inner.close_recvs();
        }
    }
}

impl<T> LockFreeReceiver<T> {
    pub fn try_recv(&self) -> Option<T> {
        self.inner.buffer.pop()
    }

    pub fn recv(&self) -> LfRecv<'_, T> {
        LfRecv {
            inner: &self.inner,
            out: UnsafeCell::new(None),
            node: None,
        }
    }
}

/// Operation that receives a value from the lock-free channel.
pub struct LfRecv<'a, T> {
    inner: &'a LockFreeInner<T>,
    out: UnsafeCell<Option<Option<T>>>,
    node: Option<Arc<RecvNode<T>>>,
}

impl<T> Operation for LfRecv<'_, T> {
    type Output = Option<T>;

    fn try_ready(&mut self) -> bool {
        if self.out.get_mut().is_some() {
            return true;
        }
        if let Some(v) = self.inner.buffer.pop() {
            *self.out.get_mut() = Some(Some(v));
            return true;
        }
        if self.inner.is_recv_closed() {
            *self.out.get_mut() = Some(None);
            return true;
        }
        false
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        if self.out.get_mut().is_some() {
            return false;
        }
        if let Some(v) = self.inner.buffer.pop() {
            *self.out.get_mut() = Some(Some(v));
            return false;
        }
        if self.inner.is_recv_closed() {
            *self.out.get_mut() = Some(None);
            return false;
        }

        let node = Arc::new(RecvNode {
            waker: waker.clone(),
            case,
            state: AtomicU8::new(WAITING),
            handoff: UnsafeCell::new(None),
        });
        self.inner.recv_waiters.push(node.clone());
        self.node = Some(node.clone());

        // Re-check after publishing the waiter: a sender that scanned waiters
        // before our push and then buffered a value (or a close) will see the
        // node in its own re-check. If data/close is already visible here we
        // detach (retry through try_ready) unless a sender claimed the node.
        if !self.inner.buffer.is_empty() || self.inner.is_recv_closed() {
            if node.cancel() {
                self.node = None;
                return false;
            }
            // Claimed by a sender/close: the wake is in flight.
            return true;
        }
        true
    }

    fn complete(&mut self, ok: bool) -> Complete {
        if self.out.get_mut().is_some() {
            return Complete::Ready;
        }
        if ok {
            if let Some(node) = &self.node {
                let v = unsafe { (*node.handoff.get()).take() };
                if v.is_some() {
                    *self.out.get_mut() = Some(v);
                    return Complete::Ready;
                }
            }
            if let Some(v) = self.inner.buffer.pop() {
                *self.out.get_mut() = Some(Some(v));
                return Complete::Ready;
            }
            *self.out.get_mut() = Some(None);
        } else {
            if let Some(v) = self.inner.buffer.pop() {
                *self.out.get_mut() = Some(Some(v));
            } else {
                *self.out.get_mut() = Some(None);
            }
        }
        Complete::Ready
    }

    fn unregister(&mut self) {
        if let Some(node) = &self.node {
            let _ = node.cancel();
        }
    }

    fn take_output(&mut self) -> Option<T> {
        self.out
            .get_mut()
            .take()
            .expect("lockfree recv output missing")
    }
}

impl<T> Drop for LfRecv<'_, T> {
    fn drop(&mut self) {
        self.unregister();
    }
}
