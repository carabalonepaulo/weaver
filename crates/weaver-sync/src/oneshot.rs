//! One-shot mailbox: a single value is sent once and received once.
//!
//! RAII version of `async/oneshot.odin`: the sender consumes itself on `send`,
//! the value lives in the shared state, receiving is an [`Operation`]
//! (`rx.recv().wait(ctx)` or `select!`), and dropping the sender without
//! sending wakes parked receivers with `Closed`.

use std::cell::UnsafeCell;
use std::sync::{Arc, Mutex};

use weaver_sync_core::{
    Complete, Operation, WaitQueue, WaiterId, WakeList, Waker, lock,
};

use crate::Closed;

struct Waiter {
    waker: Waker,
    case: u32,
}

struct OneShotState<T> {
    value: Option<T>,
    sent: bool,
    closed: bool,
    waiters: WaitQueue<Waiter>,
}

struct OneShotInner<T> {
    state: Mutex<OneShotState<T>>,
}

/// Creates a one-shot pair.
pub fn oneshot<T>() -> (OneShotSender<T>, OneShotReceiver<T>) {
    let inner = Arc::new(OneShotInner {
        state: Mutex::new(OneShotState {
            value: None,
            sent: false,
            closed: false,
            waiters: WaitQueue::new(),
        }),
    });
    (
        OneShotSender {
            inner: Some(inner.clone()),
        },
        OneShotReceiver { inner },
    )
}

pub struct OneShotSender<T> {
    inner: Option<Arc<OneShotInner<T>>>,
}

impl<T> OneShotSender<T> {
    /// Sends the single value; consumes the sender. Fails with the value back
    /// if the receiver is already gone.
    pub fn send(mut self, value: T) -> Result<(), T> {
        let inner = self.inner.take().expect("sender already consumed");
        let mut wakes = WakeList::new();
        {
            let mut st = lock(&inner.state);
            if st.closed || st.sent {
                return Err(value);
            }
            st.sent = true;
            st.value = Some(value);
            // Drain in place so the wait queue keeps its capacity for reuse.
            st.waiters.drain_into(|_, waiter| {
                wakes.push_select(waiter.waker, waiter.case, true);
            });
        }
        wakes.run();
        Ok(())
    }

    /// True once sent or the receiver is gone.
    pub fn is_consumed(&self) -> bool {
        match &self.inner {
            Some(inner) => {
                let st = lock(&inner.state);
                st.sent || st.closed
            }
            None => true,
        }
    }
}

impl<T> Drop for OneShotSender<T> {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            let mut wakes = WakeList::new();
            {
                let mut st = lock(&inner.state);
                if st.sent {
                    return;
                }
                st.closed = true;
                st.waiters.drain_into(|_, waiter| {
                    wakes.push_select(waiter.waker, waiter.case, false);
                });
            }
            wakes.run();
        }
    }
}

pub struct OneShotReceiver<T> {
    inner: Arc<OneShotInner<T>>,
}

impl<T> Drop for OneShotReceiver<T> {
    fn drop(&mut self) {
        let mut wakes = WakeList::new();
        {
            let mut st = lock(&self.inner.state);
            if !st.sent {
                st.closed = true;
            }
            st.value.take();
            st.waiters.drain_into(|_, waiter| {
                wakes.push_select(waiter.waker, waiter.case, false);
            });
        }
        wakes.run();
    }
}

impl<T> OneShotReceiver<T> {
    /// Non-blocking receive.
    pub fn try_recv(&self) -> Result<T, Closed> {
        let mut st = lock(&self.inner.state);
        if let Some(value) = st.value.take() {
            return Ok(value);
        }
        Err(Closed)
    }

    /// Returns the operation that receives the value. Output is `Err(Closed)`
    /// when the sender was dropped without sending or the value was taken.
    pub fn recv(&self) -> OneShotRecv<'_, T> {
        OneShotRecv {
            inner: &self.inner,
            out: UnsafeCell::new(None),
            id: None,
        }
    }
}

/// Operation that receives the one-shot value (see [`OneShotReceiver::recv`]).
pub struct OneShotRecv<'a, T> {
    inner: &'a OneShotInner<T>,
    out: UnsafeCell<Option<Result<T, Closed>>>,
    id: Option<WaiterId>,
}

impl<T> OneShotRecv<'_, T> {
    fn fill_from_state(&mut self) -> bool {
        let mut st = lock(&self.inner.state);
        if let Some(value) = st.value.take() {
            *self.out.get_mut() = Some(Ok(value));
            return true;
        }
        if st.closed || st.sent {
            *self.out.get_mut() = Some(Err(Closed));
            return true;
        }
        false
    }
}

impl<T> Operation for OneShotRecv<'_, T> {
    type Output = Result<T, Closed>;

    fn try_ready(&mut self) -> bool {
        if self.out.get_mut().is_some() {
            return true;
        }
        self.fill_from_state()
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        if self.out.get_mut().is_some() {
            return false;
        }
        let mut st = lock(&self.inner.state);
        if let Some(value) = st.value.take() {
            *self.out.get_mut() = Some(Ok(value));
            return false;
        }
        if st.closed || st.sent {
            *self.out.get_mut() = Some(Err(Closed));
            return false;
        }
        self.id = Some(st.waiters.push_back(Waiter {
            waker: waker.clone(),
            case,
        }));
        true
    }

    fn complete(&mut self, ok: bool) -> Complete {
        if self.out.get_mut().is_some() {
            return Complete::Ready;
        }
        if ok {
            self.fill_from_state();
        } else if self.out.get_mut().is_none() {
            *self.out.get_mut() = Some(Err(Closed));
        }
        Complete::Ready
    }

    fn unregister(&mut self) {
        if let Some(id) = self.id.take() {
            lock(&self.inner.state).waiters.remove(id);
        }
    }

    fn take_output(&mut self) -> Result<T, Closed> {
        self.out
            .get_mut()
            .take()
            .expect("oneshot operation output missing")
    }
}

impl<T> Drop for OneShotRecv<'_, T> {
    fn drop(&mut self) {
        self.unregister();
    }
}
