//! Waiter list for broadcast (wake-all) primitives.
//!
//! Waiters live in a reusable slot table owned by the primitive:
//!
//! ```text
//! register --> slot[index] = Some(Entry { waker, case })
//! cancel   --> slot[index] = None, generation += 1, index -> free list
//! wake_all --> takes every occupied slot, generation += 1, index -> free list
//! ```
//!
//! A [`WaiterNode`] is just an `(index, generation)` handle borrowed from the
//! list that registered it. Because slots are recycled through a free list,
//! steady-state waiting allocates nothing: the per-list vectors only grow to
//! the peak number of concurrent waiters.
//!
//! Semantics preserved from the previous lock-free node queue:
//! * `wake_all(ok)` claims every currently registered waiter exactly once;
//!   each claimed waiter is woken with `ok` outside the lock.
//! * `cancel()` succeeds only while the waiter is still waiting. If it
//!   returns `false`, a `wake_all` already claimed the waiter (a wake is in
//!   flight) — the waiter will observe it or reject it as stale.
//! * Dropping a handle without an explicit `cancel` cancels it (a forgotten
//!   waiter can never leak its slot or keep the waker alive).
//! * Concurrent `wake_all` calls never wake the same waiting node twice: the
//!   slot is emptied atomically under the list lock.
//! * FIFO order is not preserved (not needed for wake-all primitives).

use std::sync::Mutex;

use crate::{WakeList, Waker, lock};

struct Entry {
    waker: Waker,
    case: u32,
}

struct Slot {
    generation: u32,
    entry: Option<Entry>,
    /// Position of this slot's index in `Inner::active` while occupied.
    active_pos: usize,
}

struct Inner {
    slots: Vec<Slot>,
    free: Vec<u32>,
    active: Vec<u32>,
}

/// Handle for one registered wake-all waiter (see [`WakeAllList::register`]).
pub struct WaiterNode<'a> {
    list: &'a WakeAllList,
    index: u32,
    generation: u32,
    armed: bool,
}

impl WaiterNode<'_> {
    /// Logically detaches this waiter. Returns `true` if it was still
    /// waiting (no wake will happen); `false` if a wake already claimed it.
    pub fn cancel(&mut self) -> bool {
        let was_armed = self.armed;
        self.armed = false;
        was_armed && self.list.remove_if(self.index, self.generation)
    }
}

impl Drop for WaiterNode<'_> {
    fn drop(&mut self) {
        let _ = self.cancel();
    }
}

/// Waiter registry for primitives that wake every current waiter with the
/// same `ok` flag.
pub struct WakeAllList {
    inner: Mutex<Inner>,
}

impl Default for WakeAllList {
    fn default() -> Self {
        WakeAllList::new()
    }
}

impl WakeAllList {
    pub fn new() -> WakeAllList {
        WakeAllList {
            inner: Mutex::new(Inner {
                slots: Vec::new(),
                free: Vec::new(),
                active: Vec::new(),
            }),
        }
    }

    /// Registers a waiter and returns its handle (the operation keeps it to
    /// cancel on unregister; dropping it also cancels).
    pub fn register(&self, waker: Waker, case: u32) -> WaiterNode<'_> {
        let mut inner = lock(&self.inner);
        let index = match inner.free.pop() {
            Some(index) => index,
            None => {
                let index = inner.slots.len() as u32;
                inner.slots.push(Slot {
                    generation: 1,
                    entry: None,
                    active_pos: 0,
                });
                index
            }
        };
        let generation = inner.slots[index as usize].generation;
        let active_pos = inner.active.len();
        let slot = &mut inner.slots[index as usize];
        slot.entry = Some(Entry { waker, case });
        slot.active_pos = active_pos;
        inner.active.push(index);
        WaiterNode {
            list: self,
            index,
            generation,
            armed: true,
        }
    }

    /// Removes the occupied slot `index` from the active list and frees it.
    /// Caller holds the lock and already checked the generation.
    fn free_slot(inner: &mut Inner, index: u32) -> Option<Entry> {
        let slot = &mut inner.slots[index as usize];
        let entry = slot.entry.take()?;
        slot.generation = slot.generation.wrapping_add(1);
        let pos = slot.active_pos;
        let last = inner
            .active
            .pop()
            .expect("wake-all active list out of sync");
        if pos < inner.active.len() {
            inner.active[pos] = last;
            inner.slots[last as usize].active_pos = pos;
        } else {
            debug_assert_eq!(last, index);
        }
        inner.free.push(index);
        Some(entry)
    }

    fn remove_if(&self, index: u32, generation: u32) -> bool {
        let mut inner = lock(&self.inner);
        let matches = inner
            .slots
            .get(index as usize)
            .is_some_and(|slot| slot.generation == generation && slot.entry.is_some());
        if matches {
            let _ = Self::free_slot(&mut inner, index);
        }
        matches
    }

    /// Wakes every currently registered waiter with `ok` (each waiter is
    /// claimed exactly once even with concurrent `wake_all` callers).
    pub fn wake_all(&self, ok: bool) {
        let mut wakes = WakeList::new();
        {
            let mut inner = lock(&self.inner);
            loop {
                // free_slot removes `index` from `active`; always take the last
                // entry so that pop is O(1) and never leaves a gap.
                let Some(&index) = inner.active.last() else {
                    break;
                };
                if let Some(entry) = Self::free_slot(&mut inner, index) {
                    wakes.push_select(entry.waker, entry.case, ok);
                }
            }
        }
        wakes.run();
    }

    pub fn is_empty(&self) -> bool {
        lock(&self.inner).active.is_empty()
    }

    /// Number of allocated slots (peak concurrent waiters; reused afterwards).
    #[cfg(test)]
    fn slot_count(&self) -> usize {
        lock(&self.inner).slots.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Wake, WakeEvent};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountWake(AtomicUsize);

    impl Wake for CountWake {
        fn wake(self: Arc<Self>, _epoch: u32, _event: WakeEvent) -> bool {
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

        let mut a = list.register(waker(&counter), 0);
        let mut b = list.register(waker(&counter), 1);
        let mut c = list.register(waker(&counter), 2);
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
    fn slots_are_reused_after_cancel_and_wake() {
        let counter = Arc::new(CountWake(AtomicUsize::new(0)));
        let list = WakeAllList::new();

        for i in 0..64 {
            let mut node = list.register(waker(&counter), i);
            assert!(node.cancel());
        }
        assert!(list.is_empty());
        assert_eq!(list.slot_count(), 1, "one slot reused for every waiter");

        // Keep all 64 handles alive so they are concurrently registered.
        let _nodes: Vec<_> = (0..64)
            .map(|i| list.register(waker(&counter), i))
            .collect();
        assert!(!list.is_empty());
        assert_eq!(list.slot_count(), 64);
        list.wake_all(true);
        assert!(list.is_empty());
        assert_eq!(counter.0.load(Ordering::SeqCst), 64);

        // All 64 slots go back to the free list and are reused.
        for i in 0..64 {
            let mut node = list.register(waker(&counter), i);
            assert!(node.cancel());
        }
        assert!(list.is_empty());
        assert_eq!(list.slot_count(), 64);
    }

    #[test]
    fn stale_generation_handle_does_not_cancel_reused_slot() {
        let counter = Arc::new(CountWake(AtomicUsize::new(0)));
        let list = WakeAllList::new();

        let first = list.register(waker(&counter), 0);
        let stale_index = first.index;
        let stale_generation = first.generation;
        std::mem::forget(first);
        list.wake_all(true);
        let mut live = list.register(waker(&counter), 1);
        assert_eq!(live.index, stale_index);
        assert_ne!(live.generation, stale_generation);
        // A stale (index, generation) pair must not touch the new occupant.
        assert!(!list.remove_if(stale_index, stale_generation));
        assert!(!list.is_empty());
        assert!(live.cancel());
        assert!(list.is_empty());
    }

    #[test]
    fn dropping_a_handle_cancels_its_waiter() {
        let counter = Arc::new(CountWake(AtomicUsize::new(0)));
        let list = WakeAllList::new();
        let node = list.register(waker(&counter), 0);
        assert!(!list.is_empty());
        drop(node);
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

    #[test]
    fn concurrent_register_cancel_and_wake_all() {
        use std::sync::atomic::Ordering;
        use std::thread;

        let counter = Arc::new(CountWake(AtomicUsize::new(0)));
        let list = Arc::new(WakeAllList::new());
        let threads = 4u32;
        let rounds = 500u32;
        let registrations = (threads * rounds) as usize;

        let mut handles = Vec::new();
        for t in 0..threads {
            let list = list.clone();
            let counter = counter.clone();
            handles.push(thread::spawn(move || {
                for round in 0..rounds {
                    let mut node = list.register(waker(&counter), round);
                    if (round + t) % 2 == 0 {
                        let _ = node.cancel();
                    }
                    // Otherwise the handle is dropped (auto-cancel) while
                    // other threads may be running wake_all concurrently.
                    if round % 3 == 0 {
                        list.wake_all(true);
                    }
                }
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
        list.wake_all(true);
        assert!(list.is_empty());
        // Each wake_all claims a waiter at most once, so total wakes can
        // never exceed the number of registrations.
        assert!(counter.0.load(Ordering::SeqCst) <= registrations);
    }
}
