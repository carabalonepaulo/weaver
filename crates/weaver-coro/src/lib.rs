//! Stackful cooperative coroutines for Rust (x86_64 Windows and Linux).
//!
//! Port of the Odin `coro` package: FXSAVE-based context switch with the `ret`
//! trick, OS-backed stacks with a guard page, a stack pool, and pooled stack
//! reset. On top of that, Rust gets something Odin could not offer:
//!
//! * **RAII cancellation.** [`Coro::cancel`] resumes a suspended coroutine
//!   with `resume_unwind` and a private payload. The unwinder runs every
//!   destructor on the coroutine's stack (the payload is caught by the
//!   trampoline, so it never invokes the panic hook and never crosses the
//!   context switch). The result is recorded as [`Outcome::Cancelled`].
//! * **Drop cancels.** Dropping a suspended [`Coro`] forces the same unwind,
//!   so stacks are never abandoned with live frames.
//! * **Pools recycle only stacks**, never execution state: `acquire` always
//!   returns a fresh logical coroutine.
//!
//! The crate knows nothing about scheduling: `resume`/`suspend` is all it
//! offers. A runtime drives it and uses [`Context`] as the explicit
//! suspension capability handed to each task.
//!
//! ## Interior mutability and `noalias`
//!
//! A suspended coroutine's control block is mutated by the coroutine itself
//! while the resumer is blocked inside the context switch. All fields that can
//! change across a suspension live in `UnsafeCell`, and `resume`/`cancel`/
//! `status`/`take_outcome` take `&self`: rustc only emits `noalias` for
//! references to `Freeze` types, so keeping the control block non-`Freeze` is
//! what makes the cross-stack mutation sound in the face of LLVM optimization
//! (a `&mut self` method holding `noalias` across the switch let release
//! builds read stale state).

mod pool;
mod sys;
#[cfg(test)]
mod tests;

pub use pool::{Pool, PoolOptions};

use core::cell::{Cell, UnsafeCell};
use core::marker::PhantomData;
use core::ptr;
use std::any::Any;
use std::fmt;
use std::panic::{self, AssertUnwindSafe};

pub const DEFAULT_STACK_RESERVE: usize = 1024 * 1024;
pub const DEFAULT_STACK_COMMIT: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Suspended,
    Running,
    Dead,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    InvalidArgument,
    OutOfMemory,
    InvalidState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Options {
    pub stack_reserve: usize,
    pub stack_commit: usize,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            stack_reserve: DEFAULT_STACK_RESERVE,
            stack_commit: DEFAULT_STACK_COMMIT,
        }
    }
}

/// How a coroutine finished. Taken exactly once with [`Coro::take_outcome`].
pub enum Outcome {
    Completed,
    Cancelled,
    Panicked(Box<dyn Any + Send + 'static>),
}

impl fmt::Debug for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Outcome::Completed => f.write_str("Completed"),
            Outcome::Cancelled => f.write_str("Cancelled"),
            Outcome::Panicked(_) => f.write_str("Panicked(..)"),
        }
    }
}

/// Private payload used by forced cancellation. Caught by the trampoline;
/// never escapes to the caller and never triggers the panic hook.
struct CancelPayload;

/// Boxed coroutine entry closure (see [`Pool::acquire_entry`]).
pub type Entry = Box<dyn FnOnce(Context) + Send + 'static>;

thread_local! {
    /// Coroutine currently running on this thread (null on the root stack).
    static CURRENT: Cell<*mut Coro> = const { Cell::new(ptr::null_mut()) };
    /// Saved context of the normal thread stack (root).
    static ROOT_CTX: UnsafeCell<sys::Ctx> = const { UnsafeCell::new(sys::Ctx::ZERO) };
}

// IMPORTANT: these three helpers must stay `#[inline(never)]`.
//
// A coroutine can resume on a different worker thread than the one it
// suspended on, and LLVM is allowed to cache the address of a thread-local
// across an opaque call because a normal function invocation stays on one
// thread. If a TLS address computed before `switch_ctx` were reused after the
// switch, it would point at the *old* thread's TLS. Keeping each TLS access
// inside its own non-inlined function forces a fresh TLS lookup on whichever
// thread is running when the call executes.
#[inline(never)]
fn current() -> *mut Coro {
    CURRENT.with(|c| c.get())
}

#[inline(never)]
fn set_current(co: *mut Coro) {
    CURRENT.with(|c| c.set(co));
}

#[inline(never)]
fn root_ctx_ptr() -> *mut sys::Ctx {
    ROOT_CTX.with(|c| c.get())
}

/// True when the calling thread is currently executing inside a coroutine.
pub fn in_coroutine() -> bool {
    !current().is_null()
}

/// Returns the opaque runtime data slot of the currently running coroutine.
///
/// Returns null when called outside a coroutine or when the coroutine has no
/// user data set. Runtimes use this to attach their per-task state to the
/// coroutine, so it follows the coroutine across thread migrations.
#[inline(never)]
pub fn current_user_data() -> *mut () {
    // Keep the TLS access in this non-inlined helper (same reason as
    // `current`): callers may suspend and resume on another thread, so the
    // thread-local address must be looked up afresh on every call.
    CURRENT.with(|cell| {
        let co = cell.get();
        if co.is_null() {
            ptr::null_mut()
        } else {
            // SAFETY: `co` is the coroutine currently running on this thread;
            // only the running coroutine (or its owner while suspended) touches
            // the slot.
            unsafe { *(*co).user_data.get() }
        }
    })
}

/// Sets the current coroutine's opaque runtime data slot.
///
/// Panics when called outside a coroutine. Intended for the runtime driving
/// the coroutine; the slot is cleared when the shell is reused from a pool.
#[inline(never)]
pub fn set_current_user_data(data: *mut ()) {
    CURRENT.with(|cell| {
        let co = cell.get();
        if co.is_null() {
            panic!("weaver-coro: set_current_user_data called outside a coroutine");
        }
        // SAFETY: see `current_user_data`.
        unsafe {
            *(*co).user_data.get() = data;
        }
    });
}

/// True when a panic payload is weaver's private forced-cancellation payload.
/// Runtimes that need to run cleanup code with `catch_unwind` around a
/// suspension point use this to re-throw cancellation instead of swallowing
/// it as a user panic.
pub fn is_cancel_payload(payload: &(dyn Any + Send)) -> bool {
    payload.is::<CancelPayload>()
}

/// Suspension capability, passed by value to the coroutine entry closure.
///
/// It is `!Send` and only constructible by the trampoline. A coroutine only
/// suspends through this token; when resumed with forced cancellation,
/// [`Context::suspend`] starts an unwind instead of returning.
pub struct Context {
    _not_send: PhantomData<*mut ()>,
}

impl Context {
    fn new() -> Context {
        Context {
            _not_send: PhantomData,
        }
    }

    /// Suspends the current coroutine until the owner resumes it.
    ///
    /// If the owner resumed it to cancel, this starts a forced unwind with a
    /// private payload: destructors of every live frame on the coroutine's
    /// stack run, and the trampoline records [`Outcome::Cancelled`].
    ///
    /// Calling `suspend` again after swallowing the cancellation payload
    /// (for example inside `catch_unwind`) starts the unwind again.
    pub fn suspend(&mut self) {
        unsafe { suspend_raw() }
    }

    /// True once the owner requested cancellation for this coroutine.
    pub fn is_cancelled(&self) -> bool {
        let co = current();
        !co.is_null() && unsafe { (*co).is_cancel_requested() }
    }
}

/// A stackful coroutine. Heap-allocated (the handle is `Box<Coro>`) because
/// the context switch needs a stable address.
///
/// `Coro` is `Send`: a suspended coroutine can be moved to another thread and
/// resumed there. The entry closure is required to be `Send`, so everything
/// that can live on the coroutine's stack is `Send` as well.
pub struct Coro {
    ctx: UnsafeCell<sys::Ctx>,
    prev: UnsafeCell<*mut Coro>,
    stack: Option<sys::Stack>,
    entry: UnsafeCell<Option<Entry>>,
    state: UnsafeCell<State>,
    cancel_pending: UnsafeCell<bool>,
    outcome: UnsafeCell<Option<Outcome>>,
    /// Opaque slot for the runtime driving this coroutine (e.g. its task
    /// context pointer). Untouched by coro itself and cleared on reset.
    user_data: UnsafeCell<*mut ()>,
}

// The coroutine owns its stack exclusively while suspended; the entry is Send.
unsafe impl Send for Coro {}

impl Coro {
    pub fn new<F>(f: F) -> Result<Box<Coro>, Error>
    where
        F: FnOnce(Context) + Send + 'static,
    {
        Coro::with_options(f, Options::default())
    }

    pub fn with_options<F>(f: F, opts: Options) -> Result<Box<Coro>, Error>
    where
        F: FnOnce(Context) + Send + 'static,
    {
        let stack = sys::stack_create(opts.stack_reserve, opts.stack_commit)?;
        Ok(Coro::from_stack_entry(stack, Box::new(f)))
    }

    pub(crate) fn from_stack_entry(stack: sys::Stack, entry: Entry) -> Box<Coro> {
        let mut coro = Box::new(Coro::empty(Some(stack)));
        coro.reset(entry);
        coro
    }

    /// Constructs a reusable coroutine shell with no entry yet. The caller
    /// must call [`Coro::reset`] before resuming it.
    pub(crate) fn empty(stack: Option<sys::Stack>) -> Coro {
        Coro {
            ctx: UnsafeCell::new(sys::Ctx::ZERO),
            prev: UnsafeCell::new(ptr::null_mut()),
            stack,
            entry: UnsafeCell::new(None),
            state: UnsafeCell::new(State::Dead),
            cancel_pending: UnsafeCell::new(false),
            outcome: UnsafeCell::new(None),
            user_data: UnsafeCell::new(ptr::null_mut()),
        }
    }

    /// Reinitializes a coroutine shell for a new entry closure. Used when a
    /// pooled `Box<Coro>` shell is reused.
    pub(crate) fn reset(&mut self, entry: Entry) {
        let stack = self.stack.expect("coroutine reset without a stack");
        *self.ctx.get_mut() = sys::Ctx::ZERO;
        *self.prev.get_mut() = ptr::null_mut();
        *self.entry.get_mut() = Some(entry);
        *self.state.get_mut() = State::Suspended;
        *self.cancel_pending.get_mut() = false;
        *self.outcome.get_mut() = None;
        *self.user_data.get_mut() = ptr::null_mut();

        let co_ptr: *mut Coro = self as *mut Coro;
        let stack_copy = stack;
        let tramp: extern "C" fn(*mut Coro) -> ! = trampoline;
        unsafe {
            sys::init_ctx(
                &mut *self.ctx.get(),
                &stack_copy,
                tramp as usize,
                co_ptr as *mut core::ffi::c_void,
            );
        }
    }

    /// Clears per-run state before the shell is parked in a pool.
    pub(crate) fn clear_for_pool(&mut self) {
        *self.entry.get_mut() = None;
        *self.outcome.get_mut() = None;
        *self.cancel_pending.get_mut() = false;
        *self.user_data.get_mut() = ptr::null_mut();
    }

    pub(crate) fn put_stack(&mut self, stack: sys::Stack) {
        debug_assert!(self.stack.is_none());
        self.stack = Some(stack);
    }

    pub fn status(&self) -> State {
        unsafe { *self.state.get() }
    }

    pub fn is_cancel_requested(&self) -> bool {
        unsafe { *self.cancel_pending.get() }
    }

    /// Resumes a suspended coroutine until it suspends again or finishes.
    pub fn resume(&self) -> Result<State, Error> {
        if self.status() != State::Suspended {
            return Err(Error::InvalidState);
        }
        let co = self as *const Coro as *mut Coro;
        unsafe {
            resume_raw(co);
            Ok((*co).status())
        }
    }

    /// Resumes a suspended coroutine with forced cancellation.
    ///
    /// The suspended `Context::suspend` starts an unwind: every destructor of
    /// live frames runs, the private payload is caught by the trampoline, and
    /// the outcome becomes [`Outcome::Cancelled`]. A coroutine that never
    /// started never runs its entry body (the closure's captures are dropped).
    ///
    /// Cancellation is delivered at the suspended point; a coroutine that
    /// swallows the payload and never suspends again cannot be interrupted.
    pub fn cancel(&self) -> Result<State, Error> {
        if self.status() != State::Suspended {
            return Err(Error::InvalidState);
        }
        let co = self as *const Coro as *mut Coro;
        unsafe {
            *(*co).cancel_pending.get() = true;
            resume_raw(co);
            Ok((*co).status())
        }
    }

    /// Takes the finish outcome, if the coroutine is dead and it was not
    /// taken yet.
    pub fn take_outcome(&self) -> Option<Outcome> {
        unsafe { (*self.outcome.get()).take() }
    }

    pub(crate) fn take_stack(&mut self) -> Option<sys::Stack> {
        self.stack.take()
    }

    pub(crate) fn ctx_limit(&self) -> usize {
        unsafe { (*self.ctx.get()).grown_limit() }
    }

    #[cfg(test)]
    pub(crate) fn stack_initial_limit(&self) -> usize {
        self.stack.as_ref().map_or(0, |s| s.initial_limit)
    }
}

impl Drop for Coro {
    fn drop(&mut self) {
        if self.status() == State::Suspended && self.stack.is_some() {
            // Never abandon live frames: force the unwind so destructors run
            // before the stack goes away.
            let co: *mut Coro = self;
            unsafe {
                *(*co).cancel_pending.get() = true;
                resume_raw(co);
            }
        }
        if let Some(stack) = self.stack.take() {
            sys::stack_destroy(stack);
        }
    }
}

unsafe fn resume_raw(co: *mut Coro) {
    debug_assert!(!co.is_null());
    unsafe {
        *(*co).state.get() = State::Running;
        let prev = current();
        *(*co).prev.get() = prev;
        set_current(co);

        let from = if prev.is_null() {
            root_ctx_ptr()
        } else {
            (*prev).ctx.get()
        };
        sys::switch_ctx(from, (*co).ctx.get());

        set_current(prev);
        if !prev.is_null() {
            *(*prev).state.get() = State::Running;
        }
    }
}

unsafe fn suspend_raw() {
    let co = current();
    if co.is_null() {
        panic!("Context::suspend called outside of a coroutine");
    }
    // Suspending while an unwind is in progress would pause an active panic
    // mid-stack and switch to the resuming context/thread, which is not
    // supported (and under forced cancellation would unwind again on top of
    // the first panic). Fail fast instead; blocking operations are not allowed
    // in `Drop` during unwinding.
    if std::thread::panicking() {
        panic!("weaver: cannot suspend a coroutine while unwinding (blocking operation in Drop?)");
    }
    unsafe {
        if *(*co).cancel_pending.get() {
            panic::resume_unwind(Box::new(CancelPayload));
        }

        let prev = *(*co).prev.get();
        *(*co).state.get() = State::Suspended;
        set_current(prev);

        let to = if prev.is_null() {
            root_ctx_ptr()
        } else {
            (*prev).ctx.get()
        };
        sys::switch_ctx((*co).ctx.get(), to);

        set_current(co);
        if *(*co).cancel_pending.get() {
            panic::resume_unwind(Box::new(CancelPayload));
        }
    }
}

/// Entry point of every coroutine stack. Entered via `ret` from the context
/// switch, with `co` in the first argument register (see `sys::init_ctx`).
///
/// The whole entry body runs inside `catch_unwind`, so no unwind ever crosses
/// the switch boundary: panics and cancellation payloads are converted into an
/// [`Outcome`] here, then control switches back to the resumer.
extern "C" fn trampoline(co: *mut Coro) -> ! {
    unsafe {
        let cancel_before_start = *(*co).cancel_pending.get();
        let entry = (*(*co).entry.get()).take();

        let result = panic::catch_unwind(AssertUnwindSafe(move || {
            if cancel_before_start {
                // Cancelled before it ever ran: drop the captures, never call
                // the entry body.
                drop(entry);
            } else if let Some(entry) = entry {
                entry(Context::new());
            }
        }));

        let outcome = match result {
            Ok(()) => {
                if *(*co).cancel_pending.get() {
                    Outcome::Cancelled
                } else {
                    Outcome::Completed
                }
            }
            Err(payload) => {
                if payload.is::<CancelPayload>() {
                    Outcome::Cancelled
                } else {
                    Outcome::Panicked(payload)
                }
            }
        };

        *(*co).outcome.get() = Some(outcome);
        *(*co).state.get() = State::Dead;

        let prev = *(*co).prev.get();
        let to = if prev.is_null() {
            root_ctx_ptr()
        } else {
            (*prev).ctx.get()
        };
        sys::switch_ctx((*co).ctx.get(), to);
        core::hint::unreachable_unchecked()
    }
}
