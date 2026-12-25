//! Ring-buffer broadcaster with per-receiver cursors (port of
//! `async/broadcaster.odin`).
//!
//! `subscribe` returns a [`Subscription`] starting at the current position;
//! every subscription reads values independently and reports how many it
//! missed while away (`missed`). The ring owns a `T` per slot, so overwritten
//! and remaining values are dropped through `T: Drop` automatically (the Odin
//! `drop` callback is gone). Delivery clones the ring value per receiver, so
//! `T: Clone`.
//!
//! Receiving is an [`Operation`]: `sub.recv().wait(ctx)` or `select!`.

use std::cell::UnsafeCell;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use weaver_sync_core::{
    Complete,
    Operation, WaitQueue, WaiterId, Waker, lock, wake_waiter,
};

use crate::Closed;

struct Waiter {
    waker: Waker,
    case: u32,
}

struct ReceiverSlot {
    cursor: u64,
    waiters: WaitQueue<Waiter>,
}

struct BcState<T> {
    cap: usize,
    ring: Vec<Option<T>>,
    total: u64,
    closed: bool,
    broadcasters: usize,
    next_rx: u64,
    receivers: HashMap<u64, ReceiverSlot>,
}

impl<T: Clone> BcState<T> {
    /// Reads the next value for receiver `rx_id`, advancing its cursor.
    fn try_recv(&mut self, rx_id: u64) -> Result<Option<(T, usize)>, Closed> {
        let Some(slot) = self.receivers.get_mut(&rx_id) else {
            return Err(Closed);
        };
        if self.closed {
            return Err(Closed);
        }
        if slot.cursor == self.total {
            return Ok(None);
        }
        let cap = self.cap as u64;
        let lag = self.total - slot.cursor;
        let missed = if lag > cap {
            slot.cursor = self.total - cap;
            lag - cap
        } else {
            0
        };
        let idx = (slot.cursor % cap) as usize;
        let value = self.ring[idx]
            .as_ref()
            .expect("broadcaster ring slot empty for live cursor")
            .clone();
        slot.cursor += 1;
        Ok(Some((value, missed as usize)))
    }
}

struct BcInner<T> {
    state: Mutex<BcState<T>>,
}

struct WakeAction {
    waker: Waker,
    case: u32,
    ok: bool,
}

fn run_wakes(actions: Vec<WakeAction>) {
    for action in actions {
        wake_waiter(&action.waker, action.case, action.ok);
    }
}

pub struct Broadcaster<T: Clone> {
    inner: Arc<BcInner<T>>,
}

impl<T: Clone> Clone for Broadcaster<T> {
    fn clone(&self) -> Self {
        lock(&self.inner.state).broadcasters += 1;
        Broadcaster {
            inner: self.inner.clone(),
        }
    }
}

impl<T: Clone> Drop for Broadcaster<T> {
    fn drop(&mut self) {
        let mut actions = Vec::new();
        {
            let mut st = lock(&self.inner.state);
            st.broadcasters -= 1;
            if st.broadcasters == 0 {
                st.closed = true;
                for slot in st.receivers.values_mut() {
                    slot.waiters.drain_into(|_, waiter| {
                        actions.push(WakeAction {
                            waker: waiter.waker,
                            case: waiter.case,
                            ok: false,
                        });
                    });
                }
            }
        }
        run_wakes(actions);
    }
}

impl<T: Clone> Broadcaster<T> {
    /// `cap` is the ring capacity: how many of the most recent values a late
    /// or slow receiver can still read.
    pub fn new(cap: usize) -> Broadcaster<T> {
        assert!(cap > 0, "broadcaster capacity must be greater than zero");
        let mut ring = Vec::with_capacity(cap);
        for _ in 0..cap {
            ring.push(None);
        }
        Broadcaster {
            inner: Arc::new(BcInner {
                state: Mutex::new(BcState {
                    cap,
                    ring,
                    total: 0,
                    closed: false,
                    broadcasters: 1,
                    next_rx: 1,
                    receivers: HashMap::new(),
                }),
            }),
        }
    }

    /// Subscribes a new receiver at the current broadcast position.
    pub fn subscribe(&self) -> Subscription<T> {
        let mut st = lock(&self.inner.state);
        let rx_id = st.next_rx;
        st.next_rx += 1;
        let cursor = st.total;
        st.receivers.insert(
            rx_id,
            ReceiverSlot {
                cursor,
                waiters: WaitQueue::new(),
            },
        );
        drop(st);
        Subscription {
            inner: self.inner.clone(),
            rx_id,
        }
    }

    /// Broadcasts a value: overwrites the oldest ring slot (dropping it) and
    /// wakes every parked subscription.
    pub fn send(&self, value: T) {
        let mut actions = Vec::new();
        {
            let mut st = lock(&self.inner.state);
            if st.closed {
                return;
            }
            let idx = (st.total % st.cap as u64) as usize;
            st.ring[idx] = Some(value);
            st.total += 1;
            for slot in st.receivers.values_mut() {
                slot.waiters.drain_into(|_, waiter| {
                    actions.push(WakeAction {
                        waker: waiter.waker,
                        case: waiter.case,
                        ok: true,
                    });
                });
            }
        }
        run_wakes(actions);
    }
}

pub struct Subscription<T: Clone> {
    inner: Arc<BcInner<T>>,
    rx_id: u64,
}

impl<T: Clone> Subscription<T> {
    fn detach(&mut self) {
        let mut actions = Vec::new();
        {
            let mut st = lock(&self.inner.state);
            if let Some(mut slot) = st.receivers.remove(&self.rx_id) {
                slot.waiters.drain_into(|_, waiter| {
                    actions.push(WakeAction {
                        waker: waiter.waker,
                        case: waiter.case,
                        ok: false,
                    });
                });
            }
        }
        run_wakes(actions);
    }

    /// Non-blocking receive.
    pub fn try_recv(&self) -> Result<Option<(T, usize)>, Closed> {
        let mut st = lock(&self.inner.state);
        st.try_recv(self.rx_id)
    }

    /// Returns the operation that receives the next value, parking until one
    /// is broadcast. `missed` counts values lost to ring overwrites. Output is
    /// `Err(Closed)` when unsubscribed or when all broadcasters are gone.
    pub fn recv(&self) -> BroadcastRecv<'_, T> {
        BroadcastRecv {
            inner: &self.inner,
            rx_id: self.rx_id,
            out: UnsafeCell::new(None),
            id: None,
        }
    }
}

impl<T: Clone> Drop for Subscription<T> {
    fn drop(&mut self) {
        self.detach();
    }
}

/// Operation that receives from a broadcast subscription (see
/// [`Subscription::recv`]).
pub struct BroadcastRecv<'a, T: Clone> {
    inner: &'a BcInner<T>,
    rx_id: u64,
    out: UnsafeCell<Option<Result<(T, usize), Closed>>>,
    id: Option<WaiterId>,
}

impl<T: Clone> BroadcastRecv<'_, T> {
    fn try_fill(&mut self) -> bool {
        if self.out.get_mut().is_some() {
            return true;
        }
        let mut st = lock(&self.inner.state);
        match st.try_recv(self.rx_id) {
            Ok(Some(res)) => {
                *self.out.get_mut() = Some(Ok(res));
                true
            }
            Ok(None) => {
                if st.closed {
                    *self.out.get_mut() = Some(Err(Closed));
                    true
                } else {
                    false
                }
            }
            Err(closed) => {
                *self.out.get_mut() = Some(Err(closed));
                true
            }
        }
    }
}

impl<T: Clone> Operation for BroadcastRecv<'_, T> {
    type Output = Result<(T, usize), Closed>;

    fn try_ready(&mut self) -> bool {
        self.try_fill()
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        if self.out.get_mut().is_some() {
            return false;
        }
        let mut st = lock(&self.inner.state);
        // Re-check under the same lock (send may have raced try_ready).
        match st.try_recv(self.rx_id) {
            Ok(Some(res)) => {
                *self.out.get_mut() = Some(Ok(res));
                return false;
            }
            Ok(None) => {
                if st.closed {
                    *self.out.get_mut() = Some(Err(Closed));
                    return false;
                }
            }
            Err(closed) => {
                *self.out.get_mut() = Some(Err(closed));
                return false;
            }
        }
        let Some(slot) = st.receivers.get_mut(&self.rx_id) else {
            *self.out.get_mut() = Some(Err(Closed));
            return false;
        };
        self.id = Some(slot.waiters.push_back(Waiter {
            waker: waker.clone(),
            case,
        }));
        true
    }

    fn complete(&mut self, ok: bool) -> Complete {
        if self.out.get_mut().is_some() {
            return Complete::Ready;
        }
        if !ok {
            *self.out.get_mut() = Some(Err(Closed));
            return Complete::Ready;
        }
        // The wake guarantees a fresh value for this receiver's cursor.
        self.try_fill();
        Complete::Ready
    }

    fn unregister(&mut self) {
        if let Some(id) = self.id.take() {
            let mut st = lock(&self.inner.state);
            if let Some(slot) = st.receivers.get_mut(&self.rx_id) {
                slot.waiters.remove(id);
            }
        }
    }

    fn take_output(&mut self) -> Result<(T, usize), Closed> {
        self.out
            .get_mut()
            .take()
            .expect("broadcaster operation output missing")
    }
}

impl<T: Clone> Drop for BroadcastRecv<'_, T> {
    fn drop(&mut self) {
        self.unregister();
    }
}
