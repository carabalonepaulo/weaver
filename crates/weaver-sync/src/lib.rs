//! Blocking-style synchronization primitives for weaver tasks.
//!
//! Every blocking action is an [`Operation`](weaver_sync_core::Operation): a
//! primitive's verb method returns a lightweight operation value (`rx.recv()`,
//! `tx.send(v)`, `sem.acquire()`, `token.cancelled()`, `sig.wait()`, ...)
//! that can either block the current task with `.wait(ctx)` or be used as an
//! arm of `select!`. Operations are stack values owned by one task; they
//! register their waiter in the primitive's own queue (no per-operation heap
//! allocation).
//!
//! Cancellation safety: every operation unregisters its waiter on `Drop` (the
//! forced unwind path) and releases any granted resource (semaphore permit /
//! mutex ownership) before the stack frame goes away.

mod broadcaster;
mod cancel;
mod chan;
pub mod lockfree;
mod mutex;
mod oneshot;
mod semaphore;
mod signal;
mod wait_group;

pub use broadcaster::{BroadcastRecv, Broadcaster, Subscription};
pub use cancel::{Cancelled, CancelToken};
pub use chan::{Recv, Receiver, Send, SendError, Sender, bounded, unbounded};
pub use mutex::{Lock, Mutex, MutexGuard};
pub use oneshot::{OneShotReceiver, OneShotRecv, OneShotSender, oneshot};
pub use semaphore::{Acquire, Permit, Semaphore};
pub use signal::{Signal, SignalWait};
pub use wait_group::{WaitGroup, WaitGroupWait};

use std::fmt;

/// The other side was closed / cancelled / unsubscribed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Closed;

impl fmt::Display for Closed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("channel closed")
    }
}

impl std::error::Error for Closed {}

pub use weaver_sync_core as core;
