//! MPMC channel with optional capacity (port of `async/chan.odin`).
//!
//! `unbounded` sends never park; `bounded(cap)` parks senders on a full buffer
//! and receivers keep the buffer full by pulling a parked sender's value in
//! (Go `hchan` semantics). Delivery to a parked receiver is a direct handoff:
//! the sender writes the value straight into the receiver's output cell
//! (inside its [`Recv`] operation) before waking it, so a woken receiver is
//! guaranteed its value.
//!
//! Both directions are [`Operation`]s:
//! `rx.recv().wait(ctx)` / `tx.send(v).wait(ctx)` to block,
//! `select!(ctx, v = rx.recv() => ..., _ = tx.send(v) => ...)` to select.

use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex};

use weaver_sync_core::{
    Complete,
    Deliver, Operation, WaitQueue, WaiterId, Waker, lock, wake_waiter,
};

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

struct RecvWaiter<T> {
    waker: Waker,
    case: u32,
    /// Delivers the `Recv` output `Option<T>` into the operation's slot
    /// (`Some(v)` for a value, `None` for closed).
    cell: Deliver<Option<T>>,
}

struct SendWaiter<T> {
    waker: Waker,
    case: u32,
    /// The parked `Send` operation's value lives in its own stack cell until a
    /// receiver pulls it into the buffer.
    cell: Deliver<T>,
}

struct ChanState<T> {
    items: VecDeque<T>,
    cap: Option<usize>,
    senders: usize,
    receivers: usize,
    /// No more sends (explicit close or all senders dropped). Receivers may
    /// still drain buffered items, then get `None`.
    send_closed: bool,
    /// No receivers left; buffered items are dropped and sends fail.
    recv_closed: bool,
    recv_waiters: WaitQueue<RecvWaiter<T>>,
    send_waiters: WaitQueue<SendWaiter<T>>,
}

impl<T> ChanState<T> {
    /// Keeps a bounded buffer full: after a dequeue, pull the longest-parked
    /// sender's value into the buffer and wake it.
    fn fill(&mut self, actions: &mut Vec<WakeAction>) {
        if self.cap.is_none() {
            return;
        }
        if let Some((_, sender)) = self.send_waiters.pop_front() {
            if let Some(value) = sender.cell.take() {
                self.items.push_back(value);
                actions.push(WakeAction {
                    waker: sender.waker,
                    case: sender.case,
                    ok: true,
                });
            }
        }
    }

    fn close_sends(&mut self, actions: &mut Vec<WakeAction>) {
        if self.send_closed {
            return;
        }
        self.send_closed = true;

        // Parked receivers only exist when the buffer is empty, so they wake
        // with a loss (None). The close wake writes the output directly.
        self.recv_waiters.drain_into(|_, waiter| {
            waiter.cell.write(None);
            actions.push(WakeAction {
                waker: waiter.waker,
                case: waiter.case,
                ok: false,
            });
        });

        // Parked bounded senders fail with their value back in their cell.
        self.send_waiters.drain_into(|_, waiter| {
            actions.push(WakeAction {
                waker: waiter.waker,
                case: waiter.case,
                ok: false,
            });
        });
    }
}

struct ChanInner<T> {
    state: Mutex<ChanState<T>>,
}

impl<T> ChanInner<T> {
    fn new(cap: Option<usize>) -> Arc<ChanInner<T>> {
        Arc::new(ChanInner {
            state: Mutex::new(ChanState {
                items: VecDeque::new(),
                cap,
                senders: 1,
                receivers: 1,
                send_closed: false,
                recv_closed: false,
                recv_waiters: WaitQueue::new(),
                send_waiters: WaitQueue::new(),
            }),
        })
    }
}

/// Creates an unbounded channel (sends never park).
pub fn unbounded<T>() -> (Sender<T>, Receiver<T>) {
    channel(None)
}

/// Creates a bounded channel: sends park while the buffer is full.
pub fn bounded<T>(cap: usize) -> (Sender<T>, Receiver<T>) {
    assert!(cap > 0, "bounded channel capacity must be positive");
    channel(Some(cap))
}

fn channel<T>(cap: Option<usize>) -> (Sender<T>, Receiver<T>) {
    let inner = ChanInner::new(cap);
    (
        Sender {
            inner: inner.clone(),
        },
        Receiver { inner },
    )
}

/// Sending on a closed channel returns the value back.
pub struct SendError<T>(pub T);

impl<T> fmt::Debug for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SendError(..)")
    }
}

impl<T> fmt::Display for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("channel closed")
    }
}

impl<T> std::error::Error for SendError<T> {}

pub struct Sender<T> {
    inner: Arc<ChanInner<T>>,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        lock(&self.inner.state).senders += 1;
        Sender {
            inner: self.inner.clone(),
        }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        let mut actions = Vec::new();
        {
            let mut st = lock(&self.inner.state);
            st.senders -= 1;
            if st.senders == 0 {
                st.close_sends(&mut actions);
            }
        }
        run_wakes(actions);
    }
}

impl<T> Sender<T> {
    /// Returns the operation that sends `value`: direct handoff to the
    /// longest-parked receiver, else buffered (unbounded, or bounded with
    /// room), else parks until a receiver makes room (or the channel closes).
    ///
    /// `tx.send(v).wait(ctx)` blocks; `select!` can wait on it too. If another
    /// arm wins the select, the operation is dropped and the value with it.
    pub fn send(&self, value: T) -> Send<'_, T> {
        Send {
            inner: &self.inner,
            value: UnsafeCell::new(Some(value)),
            out: UnsafeCell::new(None),
            id: None,
        }
    }

    /// Closes the sending side: further sends fail, parked receivers wake with
    /// `None`, and receivers may still drain buffered values before `None`.
    pub fn close(&self) {
        let mut actions = Vec::new();
        {
            let mut st = lock(&self.inner.state);
            st.close_sends(&mut actions);
        }
        run_wakes(actions);
    }
}

/// Operation that sends a value (see [`Sender::send`]).
pub struct Send<'a, T> {
    inner: &'a ChanInner<T>,
    /// The value lives here until delivered; a parked receiver pulls it out.
    value: UnsafeCell<Option<T>>,
    out: UnsafeCell<Option<Result<(), SendError<T>>>>,
    id: Option<WaiterId>,
}

impl<T> Operation for Send<'_, T> {
    type Output = Result<(), SendError<T>>;

    fn try_ready(&mut self) -> bool {
        if self.out.get_mut().is_some() {
            return true;
        }
        let mut actions = Vec::new();
        {
            let mut st = lock(&self.inner.state);
            if st.send_closed || st.recv_closed {
                let v = self.value.get_mut().take().unwrap();
                *self.out.get_mut() = Some(Err(SendError(v)));
                return true;
            }

            // Direct handoff to the longest-parked receiver.
            if let Some((_, waiter)) = st.recv_waiters.pop_front() {
                let v = self.value.get_mut().take().unwrap();
                let prev = waiter.cell.write(Some(v));
                debug_assert!(prev.is_none());
                actions.push(WakeAction {
                    waker: waiter.waker,
                    case: waiter.case,
                    ok: true,
                });
                drop(st);
                run_wakes(actions);
                *self.out.get_mut() = Some(Ok(()));
                return true;
            }

            let full = st.cap.is_some_and(|cap| st.items.len() >= cap);
            if !full {
                st.items.push_back(self.value.get_mut().take().unwrap());
                *self.out.get_mut() = Some(Ok(()));
                return true;
            }
        }
        false
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        if self.out.get_mut().is_some() {
            return false;
        }
        let mut st = lock(&self.inner.state);
        let full = st.cap.is_some_and(|cap| st.items.len() >= cap);
        if st.send_closed
            || st.recv_closed
            || !full
            || !st.recv_waiters.is_empty()
        {
            // Condition changed during registration: retry the try pass.
            return false;
        }
        self.id = Some(st.send_waiters.push_back(SendWaiter {
            waker: waker.clone(),
            case,
            cell: Deliver::new(&self.value),
        }));
        true
    }

    fn complete(&mut self, _ok: bool) -> Complete {
        if self.out.get_mut().is_some() {
            return Complete::Ready;
        }
        // A receiver consumed our value (cell empty) -> sent. Otherwise we
        // were woken with a loss (closed): return the value.
        let out = match self.value.get_mut().take() {
            None => Ok(()),
            Some(v) => Err(SendError(v)),
        };
        *self.out.get_mut() = Some(out);
        Complete::Ready
    }

    fn unregister(&mut self) {
        if let Some(id) = self.id.take() {
            lock(&self.inner.state).send_waiters.remove(id);
        }
    }

    fn take_output(&mut self) -> Result<(), SendError<T>> {
        self.out
            .get_mut()
            .take()
            .expect("send operation output missing")
    }
}

impl<T> Drop for Send<'_, T> {
    fn drop(&mut self) {
        self.unregister();
    }
}

pub struct Receiver<T> {
    inner: Arc<ChanInner<T>>,
}

impl<T> Clone for Receiver<T> {
    fn clone(&self) -> Self {
        lock(&self.inner.state).receivers += 1;
        Receiver {
            inner: self.inner.clone(),
        }
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        let mut actions = Vec::new();
        {
            let mut st = lock(&self.inner.state);
            st.receivers -= 1;
            if st.receivers == 0 {
                st.recv_closed = true;
                st.items.clear();
                st.recv_waiters.drain_into(|_, waiter| {
                    waiter.cell.write(None);
                    actions.push(WakeAction {
                        waker: waiter.waker,
                        case: waiter.case,
                        ok: false,
                    });
                });
                st.send_waiters.drain_into(|_, waiter| {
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
}

impl<T> Receiver<T> {
    /// Non-blocking receive.
    pub fn try_recv(&self) -> Option<T> {
        let mut actions = Vec::new();
        let value = {
            let mut st = lock(&self.inner.state);
            let value = st.items.pop_front();
            if value.is_some() {
                st.fill(&mut actions);
            }
            value
        };
        run_wakes(actions);
        value
    }

    /// Returns the operation that receives a value, parking while the channel
    /// is empty. Output `None` means the channel is closed (and drained).
    ///
    /// `rx.recv().wait(ctx)` blocks; `select!` can wait on it too.
    pub fn recv(&self) -> Recv<'_, T> {
        Recv {
            inner: &self.inner,
            out: UnsafeCell::new(None),
            id: None,
        }
    }
}

/// Operation that receives a value (see [`Receiver::recv`]).
pub struct Recv<'a, T> {
    inner: &'a ChanInner<T>,
    out: UnsafeCell<Option<Option<T>>>,
    id: Option<WaiterId>,
}

impl<T> Operation for Recv<'_, T> {
    type Output = Option<T>;

    fn try_ready(&mut self) -> bool {
        if self.out.get_mut().is_some() {
            return true;
        }
        let mut actions = Vec::new();
        let mut st = lock(&self.inner.state);
        if let Some(value) = st.items.pop_front() {
            st.fill(&mut actions);
            *self.out.get_mut() = Some(Some(value));
            drop(st);
            run_wakes(actions);
            return true;
        }
        if st.send_closed || st.recv_closed {
            *self.out.get_mut() = Some(None);
            return true;
        }
        false
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        if self.out.get_mut().is_some() {
            return false;
        }
        let mut actions = Vec::new();
        let mut st = lock(&self.inner.state);
        if let Some(value) = st.items.pop_front() {
            st.fill(&mut actions);
            *self.out.get_mut() = Some(Some(value));
            drop(st);
            run_wakes(actions);
            return false;
        }
        if st.send_closed || st.recv_closed {
            *self.out.get_mut() = Some(None);
            return false;
        }
        let cell = Deliver::new(&self.out);
        self.id = Some(st.recv_waiters.push_back(RecvWaiter {
            waker: waker.clone(),
            case,
            cell,
        }));
        true
    }

    fn complete(&mut self, _ok: bool) -> Complete {
        // Direct handoff (or close) already wrote the cell before waking.
        Complete::Ready
    }

    fn unregister(&mut self) {
        if let Some(id) = self.id.take() {
            lock(&self.inner.state).recv_waiters.remove(id);
        }
    }

    fn take_output(&mut self) -> Option<T> {
        self.out
            .get_mut()
            .take()
            .expect("recv operation output missing")
    }
}

impl<T> Drop for Recv<'_, T> {
    fn drop(&mut self) {
        self.unregister();
    }
}
