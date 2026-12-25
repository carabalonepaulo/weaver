//! Contract between the runtime and the synchronization primitives.
//!
//! * [`Wake`]/[`Waker`]: a cloneable handle that wakes the task parked for a
//!   specific park attempt. Wakes carry a [`WakeEvent`]: `Plain { ok }` for
//!   ordinary waits and `Select { case, ok }` for `select!` branches. The
//!   runtime rejects wakes from stale attempts and keeps the first delivery.
//! * [`Park`]: what a primitive calls to suspend the current task. `park`
//!   runs a registration closure with a fresh waker; the closure locks the
//!   primitive, re-checks its condition and either registers the waker
//!   (`ParkAction::Park`) or aborts the attempt (`ParkAction::Cancel`) when
//!   the condition already became true. This closes the race between
//!   "checked condition" and "went to sleep" across threads.
//! * [`Operation`]/[`select`]: every blocking primitive action is an
//!   operation value (`rx.recv()`, `sem.acquire()`, ...). `Operation::wait`
//!   blocks the task with a one-arm select; `select!` in the facade crate is
//!   the multi-arm surface. Operations implement readiness, registration,
//!   completion and output extraction; the waiter lives in the primitive's
//!   queue, never inside the operation.
//! * [`WaitQueue`]: FIFO waiter registry with stable ids so a cancelled task
//!   can unregister its waiter from its `Drop`/unwind path.

mod completion;
mod wait_list;
mod wake_list;

pub use completion::{Claimable, Completion};
pub use wait_list::{WakeAllList, WaiterNode};
pub use wake_list::WakeList;

use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};

/// Locks a primitive's mutex, ignoring poisoning: a panicking `Drop` of a
/// user value must not permanently brick the primitive.
pub fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WakeEvent {
    None,
    Plain { ok: bool },
    Select { case: u32, ok: bool },
}

impl WakeEvent {
    pub fn ok(self) -> bool {
        match self {
            WakeEvent::Plain { ok } | WakeEvent::Select { ok, .. } => ok,
            WakeEvent::None => false,
        }
    }
}

/// Target of a wake performed by a primitive or a timer.
///
/// `self: Arc<Self>` lets a task waker schedule the task (cloning the `Arc`)
/// without a separate heap-allocated waker object per park attempt.
pub trait Wake: Send + Sync + 'static {
    /// Records `event` for the park attempt `epoch` and makes the task
    /// runnable. Returns `false` when the waker is stale (the attempt already
    /// ended) or the attempt was already notified (first delivery wins).
    fn wake(self: Arc<Self>, epoch: u32, event: WakeEvent) -> bool;
}

/// Cloneable, type-erased waker for one park attempt.
///
/// Cloning a `Waker` only bumps the target's refcount; the park attempt epoch
/// is stored inline here rather than in a per-attempt allocation.
#[derive(Clone)]
pub struct Waker {
    target: Arc<dyn Wake>,
    epoch: u32,
}

impl Waker {
    /// Waker bound to epoch 0 (used by standalone primitives and tests). The
    /// runtime creates wakers with [`Waker::with_epoch`].
    pub fn new(wake: Arc<dyn Wake>) -> Waker {
        Waker::with_epoch(wake, 0)
    }

    pub fn with_epoch(wake: Arc<dyn Wake>, epoch: u32) -> Waker {
        Waker {
            target: wake,
            epoch,
        }
    }

    /// Park-attempt epoch this waker was created for.
    pub fn epoch(&self) -> u32 {
        self.epoch
    }

    pub fn wake(&self, event: WakeEvent) -> bool {
        self.target.clone().wake(self.epoch, event)
    }
}

impl fmt::Debug for Waker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Waker")
    }
}

/// Wakes a waiter registered for a select arm `case` (a blocking `.wait_on(ctx)`
/// uses case 0). Always delivered as a `Select` wake: the engine completes the
/// winning operation and extracts its output.
pub fn wake_waiter(waker: &Waker, case: u32, ok: bool) -> bool {
    waker.wake(WakeEvent::Select { case, ok })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParkAction {
    /// The condition is still false and the waker was registered: suspend.
    Park,
    /// The condition is already true (or the attempt is being abandoned):
    /// do not suspend, return to the caller to re-check.
    Cancel,
}

/// Suspension capability used by primitives (`&mut dyn Park`).
pub trait Park {
    /// Runs one park attempt.
    ///
    /// `register` receives a fresh [`Waker`] bound to this attempt and is
    /// called without any task-internal lock held. Returns `true` when the
    /// attempt was woken (possibly during registration, before suspending) or
    /// `false` when `register` returned [`ParkAction::Cancel`]. After `true`,
    /// [`Park::take_event`] returns the wake event.
    fn park(&mut self, register: &mut dyn FnMut(Waker) -> ParkAction) -> bool;

    /// Consumes the event of the last completed park attempt.
    fn take_event(&mut self) -> WakeEvent;
}

/// Raw write target into a waiter's output slot (a stack cell in the parked
/// task or a `select!` branch slot). The waking side writes the output before
/// waking, so a woken waiter is guaranteed its handoff by construction.
///
/// Safety: the slot must stay alive and writable until the waiter is
/// unregistered (removed from the wait queue, normally by the waking side or
/// by the waiter's guard on unwind), and accesses must be synchronized through
/// the primitive's mutex (write before wake, read after wake).
pub struct Deliver<T> {
    ptr: *mut Option<T>,
}

unsafe impl<T: Send> Send for Deliver<T> {}

impl<T> Deliver<T> {
    pub fn new(slot: &std::cell::UnsafeCell<Option<T>>) -> Deliver<T> {
        Deliver { ptr: slot.get() }
    }

    /// Replaces the slot contents. Returns the previous value (should be
    /// `None`; a `Some` means a second delivery, which is a bug).
    pub fn write(&self, value: T) -> Option<T> {
        unsafe { (*self.ptr).replace(value) }
    }

    pub fn is_some(&self) -> bool {
        unsafe { (*self.ptr).is_some() }
    }

    /// Consumes and returns the slot contents (used by bounded-channel
    /// receivers pulling a parked sender's value into the buffer).
    pub fn take(&self) -> Option<T> {
        unsafe { (*self.ptr).take() }
    }
}

pub type WaiterId = u64;

/// FIFO waiter registry with stable ids.
pub struct WaitQueue<T> {
    next_id: u64,
    entries: VecDeque<(WaiterId, T)>,
}

impl<T> Default for WaitQueue<T> {
    fn default() -> Self {
        WaitQueue::new()
    }
}

impl<T> WaitQueue<T> {
    pub fn new() -> WaitQueue<T> {
        WaitQueue {
            next_id: 1,
            entries: VecDeque::new(),
        }
    }

    pub fn push_back(&mut self, value: T) -> WaiterId {
        let id = self.next_id;
        self.next_id += 1;
        self.entries.push_back((id, value));
        id
    }

    pub fn pop_front(&mut self) -> Option<(WaiterId, T)> {
        self.entries.pop_front()
    }

    pub fn remove(&mut self, id: WaiterId) -> Option<T> {
        let pos = self.entries.iter().position(|(i, _)| *i == id)?;
        self.entries.remove(pos).map(|(_, v)| v)
    }

    pub fn drain_into(&mut self, mut f: impl FnMut(WaiterId, T)) {
        while let Some((id, value)) = self.entries.pop_front() {
            f(id, value);
        }
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }
}

/// Result of [`Operation::complete`] after a wake selected `case` as the
/// winner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Complete {
    /// The operation produced its output: the select engine returns the case.
    Ready,
    /// The wake was not a final result (e.g. a readiness hint for a syscall
    /// that may still `WouldBlock`). The engine unregisters the arm, loops
    /// back to the try pass, and registers again if it is still pending.
    Pending,
}

/// A waitable operation: the thing a primitive returns from its verb methods
/// (`rx.recv()`, `sem.acquire()`, `token.cancelled()`, `sleep(d)`, ...).
///
/// An `Operation` is a small, single-owner value living on the waiting task's
/// stack. It does **not** hold subscribers: [`Operation::register`] registers
/// *this* operation's waiter (waker + output cell pointer) inside the
/// primitive's own waiter queue. It is consumed by [`Operation::wait_on`] or
/// dropped when another arm wins a `select!`.
///
/// Every operation owns its output slot. Wake-side handlers either write the
/// output directly before waking (direct handoff, e.g. channel receive) or
/// wake with `ok` and let [`Operation::complete`] produce the output. On
/// forced cancellation an operation is dropped while still parked; `Drop` must
/// call [`Operation::unregister`] (and release any granted resource).
pub trait Operation: Sized {
    type Output;

    /// Blocks the current task on an explicit park capability and returns the
    /// output. Implemented as the select engine with a single arm: blocking
    /// and `select!` share exactly the same registration/handoff path.
    ///
    /// This is the low-level, runtime-agnostic entry point (`weaver` exposes
    /// the implicit `OperationExt::wait()` that fetches the current task's
    /// park internally).
    fn wait_on(mut self, ctx: &mut dyn Park) -> Self::Output {
        {
            let mut arm: &mut dyn OperationDyn = &mut self;
            select(ctx, std::slice::from_mut(&mut arm));
        }
        self.take_output()
    }

    /// Non-blocking try: if the operation is ready now, fills its output and
    /// returns `true`.
    fn try_ready(&mut self) -> bool;

    /// Registers this operation's waiter in the primitive for `case`, with
    /// `waker` bound to the current park attempt. Returns `false` when the
    /// operation became ready/closed during registration (the engine retries
    /// its try pass).
    fn register(&mut self, waker: &Waker, case: u32) -> bool;

    /// Completes a winning wake. Must fill the output (returning
    /// [`Complete::Ready`]) or return [`Complete::Pending`] to make the select
    /// engine loop and re-poll/re-register (readiness-style retry with
    /// [`Operation::try_ready`] doing the actual retry). Idempotent when the
    /// wake side already wrote the output (direct handoff).
    fn complete(&mut self, ok: bool) -> Complete;

    /// Removes this operation's waiter from the primitive if it is still
    /// registered. Must not touch already-delivered output.
    fn unregister(&mut self);

    /// Consumes the output after `try_ready` returned `true`, `register`
    /// returned `false`, or `complete` was called.
    fn take_output(&mut self) -> Self::Output;
}

/// Type-erased operation used inside the select engine.
pub trait OperationDyn {
    fn try_ready(&mut self) -> bool;
    fn register(&mut self, waker: &Waker, case: u32) -> bool;
    fn complete(&mut self, ok: bool) -> Complete;
    fn unregister(&mut self);
}

impl<O: Operation> OperationDyn for O {
    fn try_ready(&mut self) -> bool {
        Operation::try_ready(self)
    }
    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        Operation::register(self, waker, case)
    }
    fn complete(&mut self, ok: bool) -> Complete {
        Operation::complete(self, ok)
    }
    fn unregister(&mut self) {
        Operation::unregister(self)
    }
}

/// Select engine: tries operations in order, parks, and returns the index of
/// the winner. `arms` must be non-empty.
pub fn select(ctx: &mut dyn Park, arms: &mut [&mut dyn OperationDyn]) -> usize {
    assert!(!arms.is_empty(), "select! needs at least one arm");
    loop {
        for (i, arm) in arms.iter_mut().enumerate() {
            if arm.try_ready() {
                return i;
            }
        }

        let woke = ctx.park(&mut |waker| {
            for (i, arm) in arms.iter_mut().enumerate() {
                if !arm.register(&waker, i as u32) {
                    for prev in arms[..i].iter_mut() {
                        prev.unregister();
                    }
                    return ParkAction::Cancel;
                }
            }
            ParkAction::Park
        });

        if !woke {
            continue;
        }

        match ctx.take_event() {
            WakeEvent::Select { case, ok } => {
                let case = case as usize;
                if case >= arms.len() {
                    for arm in arms.iter_mut() {
                        arm.unregister();
                    }
                    continue;
                }
                for arm in arms.iter_mut() {
                    arm.unregister();
                }
                match arms[case].complete(ok) {
                    Complete::Ready => return case,
                    Complete::Pending => continue,
                }
            }
            _ => {
                // Spurious/plain wake: not an operation result, retry.
                for arm in arms.iter_mut() {
                    arm.unregister();
                }
            }
        }
    }
}
