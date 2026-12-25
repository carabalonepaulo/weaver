//! Lock-free waiter list for broadcast (wake-all) primitives.
//!
//! Waiters are heap-allocated nodes (`Arc<WaiterNode>`) pushed into a
//! `crossbeam_queue::SegQueue` (lock-free MPMC queue, epoch-reclaimed blocks).
//! Each node carries an atomic state:
//!
//! ```text
//! Waiting --claim(wake_all)--> Claimed --> (wake + notify) --> Done
//!    |
//!    +--cancel(unregister)--> Cancelled
//! ```
//!
//! * `wake_all(ok)` pops every queued node; `Waiting -> Claimed` wins the
//!   right to call the waker; `Cancelled` nodes are skipped.
//! * `cancel()` (`Waiting -> Cancelled`) lets an operation that is being
//!   unregistered (select loser, timeout, forced unwind) detach logically.
//!   If the CAS fails the node was already claimed (a wake is in flight) —
//!   harmless: the wake event is rejected as stale if the task moved on.
//! * Memory safety: the queue holds an `Arc` ref and the wake side keeps its
//!   popped `Arc` alive while touching the waker, so an operation can return
//!   and drop its own handle immediately (no stack-cell handoff here: these
//!   primitives deliver only the `ok` flag through the wake event).
//! * Cancelled nodes are tombstones until popped. `register` compacts
//!   periodically (every 64 registrations) to drop them, bounding memory even
//!   for a primitive that is never woken.
//!
//! FIFO ordering of waiters is not preserved (and is not needed for wake-all:
//! `emit`/`done`/`cancel` wake everyone with the same `ok`).

use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;

use crossbeam_queue::SegQueue;

use crate::{Waker, wake_waiter};

const WAITING: u8 = 0;
const CLAIMED: u8 = 1;
const CANCELLED: u8 = 2;
const DONE: u8 = 3;

/// One registered waiter of a wake-all primitive.
pub struct WaiterNode {
    waker: Waker,
    case: u32,
    state: AtomicU8,
}

impl WaiterNode {
    /// Logically detaches this waiter. Returns `true` if it was still
    /// `Waiting` (no wake will happen); `false` if a wake already claimed it.
    pub fn cancel(&self) -> bool {
        self.state
            .compare_exchange(WAITING, CANCELLED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }
}

/// Lock-free waiter registry for primitives that wake every current waiter
/// with the same `ok` flag.
pub struct WakeAllList {
    queue: SegQueue<Arc<WaiterNode>>,
    registrations: AtomicUsize,
}

impl Default for WakeAllList {
    fn default() -> Self {
        WakeAllList::new()
    }
}

impl WakeAllList {
    pub fn new() -> WakeAllList {
        WakeAllList {
            queue: SegQueue::new(),
            registrations: AtomicUsize::new(0),
        }
    }

    /// Registers a waiter and returns its node (the operation keeps it to
    /// cancel on unregister). The node starts `Waiting`.
    pub fn register(&self, waker: Waker, case: u32) -> Arc<WaiterNode> {
        let node = Arc::new(WaiterNode {
            waker,
            case,
            state: AtomicU8::new(WAITING),
        });
        self.queue.push(node.clone());

        // Periodic compaction: drop tombstones so a never-woken primitive
        // cannot accumulate cancelled nodes forever.
        let n = self.registrations.fetch_add(1, Ordering::Relaxed);
        if n % 64 == 63 {
            self.compact();
        }
        node
    }

    /// Wakes every currently registered waiter with `ok` (each waiter is
    /// claimed exactly once even with concurrent `wake_all` callers).
    pub fn wake_all(&self, ok: bool) {
        while let Some(node) = self.queue.pop() {
            if node
                .state
                .compare_exchange(WAITING, CLAIMED, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                wake_waiter(&node.waker, node.case, ok);
                node.state.store(DONE, Ordering::Release);
            }
        }
    }

    /// Drops cancelled tombstones and re-queues still-waiting nodes.
    ///
    /// Concurrent with `wake_all`: each node is popped by exactly one thread,
    /// so whoever pops it owns it; the re-pushed `Waiting` nodes are simply
    /// visible to the next `wake_all`. A waiter that cancels right after the
    /// `load` check below leaves one more tombstone for the next compaction.
    pub fn compact(&self) {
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

    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WakeEvent;
    use std::sync::atomic::AtomicUsize;

    struct CountWake(AtomicUsize);

    impl crate::Wake for CountWake {
        fn wake(&self, _event: WakeEvent) -> bool {
            self.0.fetch_add(1, Ordering::SeqCst);
            true
        }
    }

    fn waker(counter: &Arc<CountWake>) -> Waker {
        Waker::new(counter.clone())
    }

    #[test]
    fn wake_all_wakes_waiting_and_skips_cancelled() {
        let counter = Arc::new(CountWake(AtomicUsize::new(0)));
        let list = WakeAllList::new();

        let a = list.register(waker(&counter), 0);
        let b = list.register(waker(&counter), 1);
        let c = list.register(waker(&counter), 2);
        assert!(b.cancel());

        list.wake_all(true);
        assert_eq!(counter.0.load(Ordering::SeqCst), 2);
        // Claimed nodes are done; cancelling afterwards is a no-op.
        assert!(!a.cancel());
        assert!(!c.cancel());
        // A cancelled node never wakes.
        assert!(!b.cancel());
        assert!(list.is_empty());
    }

    #[test]
    fn cancel_and_compact_reclaim_tombstones() {
        let counter = Arc::new(CountWake(AtomicUsize::new(0)));
        let list = WakeAllList::new();
        let nodes: Vec<_> = (0..200).map(|i| list.register(waker(&counter), i)).collect();
        for node in &nodes {
            assert!(node.cancel());
        }
        list.compact();
        assert!(list.is_empty());
        list.wake_all(true);
        assert_eq!(counter.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn wake_all_twice_wakes_each_waiter_once() {
        let counter = Arc::new(CountWake(AtomicUsize::new(0)));
        let list = WakeAllList::new();
        let _node = list.register(waker(&counter), 0);
        list.wake_all(true);
        list.wake_all(false);
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);
    }
}
