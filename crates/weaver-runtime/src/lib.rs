//! weaver runtime: M:N coroutine scheduler.
//!
//! Phase 2: workers share a global run queue (a single mutex-protected deque
//! plus condvar); every task is `Send` and may run on any worker between
//! suspensions. Later phases add per-worker rings and work stealing without
//! changing the contract seen by primitives.
//!
//! * Each running task's internal context is attached to its coroutine (via
//!   the coroutine's opaque user-data slot). Free functions and
//!   [`OperationExt::wait`] resolve the current task from the running
//!   coroutine, so ordinary functions and traits can block cooperatively
//!   without threading a context parameter. The context is not part of the
//!   public API; calling those functions outside a task panics.
//! * A park attempt has an epoch. Wakers are bound to the epoch of the attempt
//!   they were registered for, so late wakes from primitives that raced with
//!   resumption are rejected instead of turning into spurious notifications.
//! * Forced cancellation: tasks are cancelled by resuming the suspended
//!   coroutine with `Coro::cancel`, which unwinds the stack (all destructors
//!   run) and reports `Outcome::Cancelled` to the join cell. Blocking while
//!   unwinding (for example suspending inside `Drop`) is not supported; the
//!   runtime detects it when a suspension is attempted and panics/aborts.

use std::any::Any;
use std::cell::{RefCell, UnsafeCell};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::fmt;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};

use crossbeam_deque::{Steal, Stealer, Worker as DequeWorker};
use parking::{Parker, Unparker};
use weaver_coro as coro;
use weaver_coro::{Coro, Outcome};
use weaver_sync_core::{
    Complete, Operation, Park, ParkAction, WaitQueue, WaiterId, Wake, WakeEvent, WakeList, Waker,
    lock, wake_waiter,
};

mod blocking;
use blocking::BlockingPool;

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub enum JoinError {
    Cancelled,
    Panicked(Box<dyn Any + Send + 'static>),
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JoinError::Cancelled => f.write_str("task was cancelled"),
            JoinError::Panicked(_) => f.write_str("task panicked"),
        }
    }
}

impl std::error::Error for JoinError {}

// ---------------------------------------------------------------------------
// Task state
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
enum Phase {
    /// Executing on a worker; its `Coro` is taken out of `Task::coro`.
    Running = 0,
    /// Inside `Context::park`: the registration closure is running. Wakes set
    /// the event but must not enqueue (the coroutine is still on a worker).
    Parking = 1,
    /// Switching out / switched out, not yet observed by the worker that
    /// suspended it. Wakes only set the event; that worker enqueues it once
    /// the coroutine has actually suspended.
    Parked = 2,
    /// Suspended and idle; `Task::coro` holds the suspended coroutine. Wakes
    /// enqueue the task directly.
    Suspended = 3,
    /// In a run queue.
    Queued = 4,
    /// Suspended in `yield_now`; the worker requeues it at the back.
    Yielding = 5,
    /// Finished; wakes are ignored.
    Finished = 6,
}

// Packed task state word: phase (bits 0..8), event code (bits 8..16),
// epoch (bits 16..48). Every transition is a CAS on this single word, so a
// waker's epoch check, the "first delivery wins" rule and the phase change are
// one atomic operation (no per-task mutex).
const EVENT_SHIFT: u32 = 8;
const EPOCH_SHIFT: u32 = 16;
const PHASE_MASK: u64 = 0xFF;
const EVENT_MASK: u64 = 0xFF;
const EPOCH_MASK: u64 = 0xFFFF_FFFF;

const EV_NONE: u8 = 0;
const EV_HAS: u8 = 1;
const EV_CASE_SHIFT: u8 = 1;
const EV_CASE_MASK: u8 = 0x1F;
const EV_OK_BIT: u8 = 0x40;
const EV_PLAIN_CASE: u8 = 31;

fn pack_state(phase: Phase, event: u8, epoch: u32) -> u64 {
    (phase as u64) | ((event as u64) << EVENT_SHIFT) | ((epoch as u64) << EPOCH_SHIFT)
}

fn unpack_state(state: u64) -> (Phase, u8, u32) {
    let phase = match (state & PHASE_MASK) as u8 {
        0 => Phase::Running,
        1 => Phase::Parking,
        2 => Phase::Parked,
        3 => Phase::Suspended,
        4 => Phase::Queued,
        5 => Phase::Yielding,
        _ => Phase::Finished,
    };
    let event = ((state >> EVENT_SHIFT) & EVENT_MASK) as u8;
    let epoch = ((state >> EPOCH_SHIFT) & EPOCH_MASK) as u32;
    (phase, event, epoch)
}

fn encode_ok(ok: bool) -> u8 {
    if ok { EV_OK_BIT } else { 0 }
}

fn encode_event(event: WakeEvent) -> u8 {
    match event {
        WakeEvent::None => EV_NONE,
        WakeEvent::Plain { ok } => EV_HAS | (EV_PLAIN_CASE << EV_CASE_SHIFT) | encode_ok(ok),
        WakeEvent::Select { case, ok } => {
            let case = (case & EV_CASE_MASK as u32) as u8;
            EV_HAS | (case << EV_CASE_SHIFT) | encode_ok(ok)
        }
    }
}

fn decode_event(ev: u8) -> WakeEvent {
    if ev == EV_NONE {
        return WakeEvent::None;
    }
    let ok = ev & EV_OK_BIT != 0;
    let case = (ev >> EV_CASE_SHIFT) & EV_CASE_MASK;
    if case == EV_PLAIN_CASE {
        WakeEvent::Plain { ok }
    } else {
        WakeEvent::Select {
            case: case as u32,
            ok,
        }
    }
}

/// Runs a callback when dropped (call or unwind, including a coroutine that is
/// cancelled before its entry closure ever runs and merely drops it).
struct DoneGuard<'a>(Option<Box<dyn FnOnce() + Send + 'a>>);

impl Drop for DoneGuard<'_> {
    fn drop(&mut self) {
        if let Some(callback) = self.0.take() {
            callback();
        }
    }
}

/// Moves a raw pointer to a non-`Send` payload through the `Send`-bound entry
/// closure of a pinned (`spawn_local`) task. The payload is only ever touched
/// on the task's home worker; the scheduler guarantees pinned tasks never
/// leave that worker.
struct SendPtr<T>(*mut T);

unsafe impl<T> Send for SendPtr<T> {}

impl<T> SendPtr<T> {
    /// Whole-struct consumption so closures capture `SendPtr<T>` itself
    /// (which is `Send`) rather than the bare raw-pointer field.
    fn take(self) -> *mut T {
        self.0
    }
}

/// Heap payload of a pinned task: everything that may be non-`Send`.
struct LocalPayload<F, R> {
    f: F,
    entry_task: Arc<Task>,
    entry_join: Arc<JoinCell<R>>,
    on_done: Option<Box<dyn FnOnce() + Send + 'static>>,
}

/// Inline completion hook of a task: an erased `Arc<JoinCell<R>>` plus
/// monomorphized `complete`/`drop` functions. Stored in the `Task` so a spawn
/// does not allocate a boxed closure just to report the join result.
struct FinishHook {
    data: *const (),
    complete: unsafe fn(*const (), Outcome),
    drop_data: unsafe fn(*const ()),
}

// SAFETY: for a normal task the erased payload is `Arc<JoinCell<R>>` with
// `R: Send`. For a pinned task (`join_local`) `R` may be `!Send`; the hook is
// created on the task's home worker and only ever dereferenced on that worker
// (the pointer is merely moved inside `Task`, never accessed from another
// thread), matching the existing `SendErased` contract for local payloads.
unsafe impl Send for FinishHook {}

unsafe fn finish_join_complete<R>(data: *const (), outcome: Outcome) {
    // SAFETY: `data` came from `Arc::into_raw` of an `Arc<JoinCell<R>>` and is
    // kept alive by the hook until after `complete` returns.
    let join = unsafe { &*(data as *const JoinCell<R>) };
    match outcome {
        Outcome::Completed => join.complete_stored(),
        Outcome::Cancelled => join.finish(Err(JoinError::Cancelled)),
        Outcome::Panicked(payload) => join.finish(Err(JoinError::Panicked(payload))),
    }
}

unsafe fn finish_join_drop<R>(data: *const ()) {
    // SAFETY: reconstructs the `Arc` whose strong reference was stored by
    // `FinishHook::join`.
    drop(unsafe { Arc::from_raw(data as *const JoinCell<R>) });
}

/// Drops the erased `JoinCell` reference even if the hook body panics.
struct FinishHookGuard {
    data: *const (),
    drop_data: unsafe fn(*const ()),
}

impl Drop for FinishHookGuard {
    fn drop(&mut self) {
        // SAFETY: `data` is the pointer stored in the hook, dropped once.
        unsafe { (self.drop_data)(self.data) }
    }
}

impl FinishHook {
    fn join<R: Send>(join: Arc<JoinCell<R>>) -> FinishHook {
        FinishHook {
            data: Arc::into_raw(join) as *const (),
            complete: finish_join_complete::<R>,
            drop_data: finish_join_drop::<R>,
        }
    }

    /// Pinned tasks may have `!Send` results; the hook only runs on the home
    /// worker (see the safety note on `impl Send for FinishHook`).
    fn join_local<R>(join: Arc<JoinCell<R>>) -> FinishHook {
        FinishHook {
            data: Arc::into_raw(join) as *const (),
            complete: finish_join_complete::<R>,
            drop_data: finish_join_drop::<R>,
        }
    }

    fn finish(self, outcome: Outcome) {
        let guard = FinishHookGuard {
            data: self.data,
            drop_data: self.drop_data,
        };
        // SAFETY: `complete` is monomorphized for the same `R` as `data`.
        unsafe {
            (self.complete)(self.data, outcome);
        }
        drop(guard);
    }
}

struct Task {
    id: u64,
    rt: Arc<RuntimeInner>,
    /// `Some(worker)` for pinned (`spawn_local`) tasks: they only ever run on
    /// that worker and live in its non-stealable local queue. `None` for
    /// migratable tasks.
    home: Option<usize>,
    /// Packed (phase, event, epoch); see [`pack_state`].
    state: AtomicU64,
    /// Cancellation request flag (kept separate: it must survive phase
    /// transitions until it is delivered).
    cancel_requested: AtomicBool,
    /// Only touched by the worker that currently owns the task. Exclusive
    /// access is guaranteed by the state machine: a task in a run queue or
    /// running is owned by exactly one worker; while parked nobody touches it.
    coro: UnsafeCell<Option<Box<Coro>>>,
    on_finish: Mutex<Option<FinishHook>>,
    /// Scopes currently open on this task's stack. Cancellation is deferred
    /// until every active scope has zero live children (so borrowed data
    /// cannot be dropped while scoped children still use it).
    scopes: Mutex<Vec<Weak<ScopeData>>>,
}

// Safety: cross-thread access to `Task` goes through atomics, the run queues
// (which establish happens-before for the `coro` ownership handoff), and
// short-lived internal mutexes; `coro` is only accessed by the unique owner.
unsafe impl Sync for Task {}

impl Task {
    fn take_coro(&self) -> Option<Box<Coro>> {
        unsafe { (*self.coro.get()).take() }
    }

    fn store_coro(&self, coro: Box<Coro>) {
        unsafe {
            *self.coro.get() = Some(coro);
        }
    }
}

impl Wake for Task {
    fn wake(self: Arc<Self>, epoch: u32, event: WakeEvent) -> bool {
        let enc = encode_event(event);
        if enc == EV_NONE {
            return false;
        }
        loop {
            let s = self.state.load(Ordering::Acquire);
            let (phase, ev, state_epoch) = unpack_state(s);
            // Stale waker from an older park attempt, or first delivery won.
            if state_epoch != epoch || ev != EV_NONE {
                return false;
            }
            match phase {
                Phase::Parking | Phase::Parked => {
                    // The task cannot be enqueued yet (the coroutine is still
                    // on a worker or switching out); the park/worker observes
                    // the event. In Parking, park itself turns this into an
                    // early wake without suspending.
                    let new = pack_state(phase, enc, state_epoch);
                    if self
                        .state
                        .compare_exchange_weak(s, new, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        return true;
                    }
                }
                Phase::Suspended => {
                    // Suspended and idle: claim the wake and enqueue.
                    let new = pack_state(Phase::Queued, enc, state_epoch);
                    if self
                        .state
                        .compare_exchange_weak(s, new, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        self.rt.schedule(self.clone());
                        return true;
                    }
                }
                _ => return false,
            }
        }
    }
}

/// Cross-thread task injection queue.
///
/// Worker-local scheduling pushes to the worker's own deque (no lock); tasks
/// woken or spawned from other threads (blocking pool, driver threads, the
/// main thread, other workers for pinned tasks) go through one of these
/// queues. The queue is a `VecDeque` under a short mutex so its buffer is
/// reused: pushing/popping in steady state never allocates (unlike block-based
/// lock-free queues, which allocate a new block after the queue drains).
struct InjectQueue {
    queue: Mutex<VecDeque<Arc<Task>>>,
}

impl InjectQueue {
    fn new() -> InjectQueue {
        InjectQueue {
            queue: Mutex::new(VecDeque::new()),
        }
    }

    fn push(&self, task: Arc<Task>) {
        lock(&self.queue).push_back(task);
    }

    fn is_empty(&self) -> bool {
        lock(&self.queue).is_empty()
    }

    /// Pops one task. When `local` is given, also moves a batch of following
    /// tasks into that worker's local deque so a burst crosses the lock once.
    fn steal(&self, local: Option<&DequeWorker<Arc<Task>>>) -> Option<Arc<Task>> {
        const BATCH: usize = 32;
        let mut queue = lock(&self.queue);
        // Return the oldest queued task (FIFO order is observable, e.g. spawn
        // order); move the following ones into the worker's local deque so a
        // burst crosses the lock once.
        let first = queue.pop_front()?;
        if let Some(local) = local {
            let extra = queue.len().min(BATCH - 1);
            for _ in 0..extra {
                if let Some(task) = queue.pop_front() {
                    local.push(task);
                }
            }
        }
        Some(first)
    }
}

// ---------------------------------------------------------------------------
// Timers
// ---------------------------------------------------------------------------

struct TimerEntry {
    deadline: Instant,
    id: u64,
    waker: Waker,
    event: WakeEvent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct TimerKey {
    deadline: Instant,
    id: u64,
    index: u32,
    generation: u32,
}

struct TimerSlot {
    generation: u32,
    entry: Option<TimerEntry>,
}

/// Timer storage: a reusable slot table (one slot per peak concurrent timer)
/// plus a min-heap of `(deadline, id, slot generation)` keys. Cancelled
/// timers are removed from their slot immediately; their heap key becomes
/// stale and is skipped lazily when it reaches the top. The heap compacts
/// itself when stale keys outnumber live slots by too much.
struct TimerState {
    next_id: u64,
    slots: Vec<TimerSlot>,
    free: Vec<u32>,
    heap: BinaryHeap<Reverse<TimerKey>>,
    active: usize,
}

impl TimerState {
    fn new() -> TimerState {
        TimerState {
            next_id: 1,
            slots: Vec::new(),
            free: Vec::new(),
            heap: BinaryHeap::new(),
            active: 0,
        }
    }

    /// Inserts an entry and its heap key. Returns the slot handle.
    fn insert(&mut self, entry: TimerEntry) -> (u32, u32) {
        let (index, generation) = match self.free.pop() {
            Some(index) => (index, self.slots[index as usize].generation),
            None => {
                let index = self.slots.len() as u32;
                self.slots.push(TimerSlot {
                    generation: 1,
                    entry: None,
                });
                (index, 1)
            }
        };
        let key = TimerKey {
            deadline: entry.deadline,
            id: entry.id,
            index,
            generation,
        };
        self.slots[index as usize].entry = Some(entry);
        self.active += 1;
        self.heap.push(Reverse(key));
        if self.heap.len() > self.active.saturating_mul(2).saturating_add(64) {
            self.rebuild_heap();
        }
        (index, generation)
    }

    fn slot_is_live(&self, key: &TimerKey) -> bool {
        self.slots
            .get(key.index as usize)
            .is_some_and(|slot| slot.generation == key.generation && slot.entry.is_some())
    }

    /// Frees the occupied slot `index` and returns its entry.
    fn take_slot(&mut self, index: u32) -> Option<TimerEntry> {
        let slot = &mut self.slots[index as usize];
        let entry = slot.entry.take()?;
        slot.generation = slot.generation.wrapping_add(1);
        self.active -= 1;
        self.free.push(index);
        Some(entry)
    }

    /// Drops stale heap keys, re-queuing one key per live slot.
    fn rebuild_heap(&mut self) {
        let mut keys = Vec::with_capacity(self.active);
        for (index, slot) in self.slots.iter().enumerate() {
            if let Some(entry) = &slot.entry {
                keys.push(Reverse(TimerKey {
                    deadline: entry.deadline,
                    id: entry.id,
                    index: index as u32,
                    generation: slot.generation,
                }));
            }
        }
        self.heap = BinaryHeap::from(keys);
    }
}

#[derive(Clone, Copy, Debug)]
struct TimerReg {
    index: u32,
    generation: u32,
}

// ---------------------------------------------------------------------------
// Worker-local scheduling context (TLS)
// ---------------------------------------------------------------------------

struct WorkerLocal {
    local: DequeWorker<Arc<Task>>,
    /// Pinned (`spawn_local`) tasks owned by this worker. Never stealable.
    local_tasks: RefCell<VecDeque<Arc<Task>>>,
    parker: Parker,
    index: usize,
    /// Per-worker coroutine stack pool (stacks are recycled by the worker
    /// that finishes the task; no shared lock on spawn/finish from workers).
    pool: RefCell<coro::Pool>,
}

thread_local! {
    static WORKER: std::cell::Cell<*const WorkerLocal> =
        const { std::cell::Cell::new(std::ptr::null()) };
}

/// The current thread's worker context, if this thread is a weaver worker.
/// The pointer is installed by `worker_main` for the duration of the worker
/// loop; coroutines running on that worker access it on the same OS thread.
fn current_worker() -> Option<&'static WorkerLocal> {
    WORKER.with(|cell| {
        let ptr = cell.get();
        if ptr.is_null() {
            None
        } else {
            Some(unsafe { &*ptr })
        }
    })
}

struct WorkerTlsGuard;

impl Drop for WorkerTlsGuard {
    fn drop(&mut self) {
        WORKER.with(|cell| cell.set(std::ptr::null()));
    }
}

// ---------------------------------------------------------------------------
// Runtime inner
// ---------------------------------------------------------------------------

struct RuntimeInner {
    injector: InjectQueue,
    stealers: Vec<Stealer<Arc<Task>>>,
    /// Per-worker injector for wakeups of pinned tasks coming from other
    /// threads; only the owning worker drains its injector.
    remote_injectors: Vec<InjectQueue>,
    unparkers: Vec<Unparker>,
    /// Bit i set = worker i is parked/idle (workers are capped at 64).
    idle_mask: AtomicU64,
    timers: Mutex<TimerState>,
    start: Instant,
    /// Nanoseconds since `start` of the earliest live timer, or u64::MAX.
    /// Only ever lowered by `add_timer` (fetch_min) and recomputed by
    /// `fire_due_timers`; a stale earlier value merely causes an early wake.
    next_timer_at: AtomicU64,
    tasks: Mutex<HashMap<u64, Weak<Task>>>,
    live: AtomicUsize,
    next_id: AtomicU64,
    /// Fallback pool for spawns from threads that are not weaver workers
    /// (main / external threads). Workers use their local `WorkerLocal::pool`.
    fallback_pool: Mutex<coro::Pool>,
    pool_opts: coro::PoolOptions,
    blocking: BlockingPool,
    shutting_down: AtomicBool,
}

impl RuntimeInner {
    fn spawn_blocking<F, R>(self: &Arc<Self>, f: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let join = Arc::new(JoinCell::<R>::new());
        let job_join = join.clone();
        self.blocking.spawn(move || {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
            match result {
                Ok(value) => job_join.finish(Ok(value)),
                Err(payload) => job_join.finish(Err(JoinError::Panicked(payload))),
            }
        });
        JoinHandle {
            join,
            task: Weak::new(),
        }
    }

    fn acquire_coro(&self, entry: coro::Entry) -> Box<Coro> {
        if let Some(worker) = current_worker() {
            worker
                .pool
                .borrow_mut()
                .acquire_entry(entry)
                .expect("weaver: failed to allocate coroutine stack")
        } else {
            lock(&self.fallback_pool)
                .acquire_entry(entry)
                .expect("weaver: failed to allocate coroutine stack")
        }
    }

    fn now_ticks(&self) -> u64 {
        self.start.elapsed().as_nanos() as u64
    }

    fn ticks_at(&self, instant: Instant) -> u64 {
        if instant <= self.start {
            0
        } else {
            (instant - self.start).as_nanos() as u64
        }
    }

    /// Adds a task to a run queue (see [`RuntimeInner::schedule`]): the current worker's local deque when
    /// called from a worker (fast path, keeps the work local), otherwise the
    /// global injector, waking one idle worker.
    ///
    /// Pinned (`spawn_local`) tasks always go to their home worker: directly
    /// into its non-stealable local queue when already there, otherwise into
    /// that worker's remote injector (and only that worker is unparked).
    fn schedule(self: &Arc<Self>, task: Arc<Task>) {
        if let Some(home) = task.home {
            if let Some(worker) = current_worker() {
                if worker.index == home {
                    worker.local_tasks.borrow_mut().push_back(task);
                    return;
                }
            }
            self.remote_injectors[home].push(task);
            self.unpark_worker(home);
            return;
        }

        if let Some(worker) = current_worker() {
            worker.local.push(task);
            return;
        }
        self.injector.push(task);
        self.unpark_one();
    }

    fn unpark_worker(&self, index: usize) {
        let bit = 1u64 << index;
        let previous = self.idle_mask.fetch_and(!bit, Ordering::AcqRel);
        if previous & bit != 0 {
            if let Some(unparker) = self.unparkers.get(index) {
                unparker.unpark();
            }
        }
    }

    fn unpark_one(&self) {
        let mut mask = self.idle_mask.load(Ordering::Acquire);
        while mask != 0 {
            let idx = mask.trailing_zeros() as usize;
            let new = mask & !(1u64 << idx);
            match self.idle_mask.compare_exchange_weak(
                mask,
                new,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    if let Some(unparker) = self.unparkers.get(idx) {
                        unparker.unpark();
                    }
                    return;
                }
                Err(actual) => mask = actual,
            }
        }
    }

    fn unpark_all(&self) {
        for unparker in &self.unparkers {
            unparker.unpark();
        }
    }

    fn add_timer(&self, deadline: Instant, waker: Waker, event: WakeEvent) -> TimerReg {
        let (index, generation) = {
            let mut timers = lock(&self.timers);
            let id = timers.next_id;
            timers.next_id += 1;
            let entry = TimerEntry {
                deadline,
                id,
                waker,
                event,
            };
            timers.insert(entry)
        };

        let ticks = self.ticks_at(deadline);
        let previous = self.next_timer_at.fetch_min(ticks, Ordering::AcqRel);
        if ticks < previous {
            // A new earlier deadline: wake an idle worker so it recomputes its
            // park timeout.
            self.unpark_one();
        }
        TimerReg { index, generation }
    }

    fn cancel_timer(&self, reg: TimerReg) -> bool {
        let mut timers = lock(&self.timers);
        let live = timers
            .slots
            .get(reg.index as usize)
            .is_some_and(|slot| slot.generation == reg.generation && slot.entry.is_some());
        if live {
            let _ = timers.take_slot(reg.index);
        }
        live
        // The heap key becomes stale and is skipped when it reaches the top;
        // a stale earlier `next_timer_at` only causes an early wake, where
        // `fire_due_timers` recomputes the real next deadline.
    }

    fn timers_due(&self) -> bool {
        self.now_ticks() >= self.next_timer_at.load(Ordering::Acquire)
    }

    fn fire_due_timers(&self) {
        let now = Instant::now();
        let mut wakes = WakeList::new();
        {
            let mut timers = lock(&self.timers);
            while let Some(&Reverse(key)) = timers.heap.peek() {
                if key.deadline > now {
                    break;
                }
                timers.heap.pop();
                if !timers.slot_is_live(&key) {
                    continue;
                }
                if let Some(entry) = timers.take_slot(key.index) {
                    wakes.push(entry.waker, entry.event);
                }
            }
            // Next live deadline: skip stale keys sitting at the top.
            let next = loop {
                match timers.heap.peek() {
                    Some(&Reverse(key)) => {
                        if timers.slot_is_live(&key) {
                            break self.ticks_at(key.deadline);
                        }
                        timers.heap.pop();
                    }
                    None => break u64::MAX,
                }
            };
            self.next_timer_at.store(next, Ordering::Release);
        }
        wakes.run();
    }

    fn active_scopes(&self, task: &Arc<Task>) -> Vec<Arc<ScopeData>> {
        lock(&task.scopes)
            .iter()
            .filter_map(|weak| weak.upgrade())
            .collect()
    }

    /// True when cancellation of `task` may be delivered right now: every
    /// scope open on its stack has zero live children (so unwinding its
    /// frames cannot invalidate data borrowed by scoped children).
    fn can_deliver_cancel(&self, task: &Arc<Task>) -> bool {
        let scopes = self.active_scopes(task);
        scopes.iter().all(|scope| scope.pending() == 0)
    }

    fn request_cancel(self: &Arc<Self>, task: &Arc<Task>) {
        let (phase, _, _) = unpack_state(task.state.load(Ordering::Acquire));
        if phase == Phase::Finished {
            return;
        }
        task.cancel_requested.store(true, Ordering::Release);

        // Cancel every open scope: its token cancels (waking cooperative
        // waits on clones of the scope token) and its live children are
        // force-cancelled. The parent task itself is only delivered the
        // cancellation once all its scopes have zero live children.
        for scope in self.active_scopes(task) {
            scope.cancel();
        }
        self.maybe_finish_cancel(task);
    }

    fn maybe_finish_cancel(self: &Arc<Self>, task: &Arc<Task>) {
        if !task.cancel_requested.load(Ordering::Acquire) {
            return;
        }
        if !self.can_deliver_cancel(task) {
            return;
        }
        loop {
            let s = task.state.load(Ordering::Acquire);
            let (phase, event, epoch) = unpack_state(s);
            match phase {
                Phase::Finished | Phase::Queued => return,
                Phase::Suspended => {
                    let new = pack_state(Phase::Queued, event, epoch);
                    if task
                        .state
                        .compare_exchange_weak(s, new, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        self.schedule(task.clone());
                        return;
                    }
                }
                // Running/Parking/Parked/Yielding: the worker checks
                // cancel_requested + can_deliver_cancel at resume/suspend.
                _ => return,
            }
        }
    }

    fn spawn_task<F, R>(self: &Arc<Self>, f: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        // SAFETY: 'static closure and result.
        unsafe { self.spawn_task_raw(f, None, &mut |_| {}) }
    }

    /// Core task creation with lifetime-erased closure/result.
    ///
    /// SAFETY: the caller guarantees that the task finishes and its hook and
    /// result (which may borrow `'a`) are no longer used before `'a` ends.
    /// `spawn_task` passes `'a = 'static`; `Scope::spawn` relies on the scope
    /// waiting for all children (cancelling and draining them on unwind
    /// before the parent can drop the borrowed data).
    unsafe fn spawn_task_raw<'a, F, R>(
        self: &Arc<Self>,
        f: F,
        on_done: Option<Box<dyn FnOnce() + Send + 'a>>,
        on_created: &mut dyn FnMut(&Arc<Task>),
    ) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'a,
        R: Send + 'a,
    {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let join = Arc::new(JoinCell::<R>::new());
        let task = Arc::new(Task {
            id,
            rt: self.clone(),
            home: None,
            state: AtomicU64::new(pack_state(Phase::Queued, EV_NONE, 0)),
            cancel_requested: AtomicBool::new(false),
            coro: UnsafeCell::new(None),
            // Completion hook stored inline (no boxed closure per spawn).
            on_finish: Mutex::new(Some(FinishHook::join::<R>(join.clone()))),
            scopes: Mutex::new(Vec::new()),
        });

        let entry_task = task.clone();
        let entry_join = join.clone();
        let done_guard = DoneGuard(on_done);
        let entry: Box<dyn FnOnce(coro::Context) + Send + 'a> =
            Box::new(move |coro_ctx: coro::Context| {
                // Runs on drop at the end of this body or during unwind; if the
                // coroutine is cancelled before starting, the closure itself is
                // dropped and the guard still runs.
                let _on_done = done_guard;
                let mut ctx = Context::new(entry_task.clone(), coro_ctx);
                // Install the internal Context in the coroutine's opaque slot
                // so the runtime free functions can reach the current task.
                // `ctx` is not moved after this point while `f` runs.
                coro::set_current_user_data((&mut ctx as *mut Context).cast::<()>());
                // Declared after `ctx`: drops first (even on unwind), clearing
                // the slot while the Context is still alive.
                let _user_data_guard = UserDataGuard;
                let value = f();
                // Publish the value; completion (done + wake) happens in
                // finish_task once the coroutine is dead.
                entry_join.store(Ok(value));
            });

        on_created(&task);

        let coro = {
            // Entry is boxed exactly once and handed to the pool as-is; the
            // pool reuses the `Box<Coro>` shell across spawns.
            // SAFETY: the coroutine dies (dropping the enclosed closure) before
            // 'a ends (see function contract).
            let entry_static: coro::Entry = unsafe { std::mem::transmute(entry) };
            self.acquire_coro(entry_static)
        };
        task.store_coro(coro);

        lock(&self.tasks).insert(id, Arc::downgrade(&task));
        self.live.fetch_add(1, Ordering::SeqCst);
        self.schedule(task.clone());

        JoinHandle {
            join,
            task: Arc::downgrade(&task),
        }
    }

    /// Creates a pinned (`spawn_local`) task on the current worker. Closure
    /// and result need not be `Send`; the task never leaves its home worker
    /// (it lives in the worker's non-stealable local queue / remote injector).
    unsafe fn spawn_task_local_raw<F, R>(
        self: &Arc<Self>,
        f: F,
        on_done: Option<Box<dyn FnOnce() + Send + 'static>>,
    ) -> JoinHandle<R>
    where
        F: FnOnce() -> R + 'static,
        R: 'static,
    {
        let home = current_worker()
            .expect("weaver: spawn_local must be called from a task running on a worker")
            .index;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let join = Arc::new(JoinCell::<R>::new());
        let task = Arc::new(Task {
            id,
            rt: self.clone(),
            home: Some(home),
            state: AtomicU64::new(pack_state(Phase::Queued, EV_NONE, 0)),
            cancel_requested: AtomicBool::new(false),
            coro: UnsafeCell::new(None),
            // Pinned tasks may have !Send results; this hook is only ever run
            // on the home worker.
            on_finish: Mutex::new(Some(FinishHook::join_local::<R>(join.clone()))),
            scopes: Mutex::new(Vec::new()),
        });

        let payload = Box::new(LocalPayload {
            f,
            entry_task: task.clone(),
            entry_join: join.clone(),
            on_done,
        });
        let raw = SendPtr(Box::into_raw(payload));
        let entry: coro::Entry = Box::new(move |coro_ctx: coro::Context| {
            // SAFETY: pinned task: the scheduler only resumes it on its home
            // worker and the payload is consumed exactly once here.
            let payload = unsafe { Box::from_raw(raw.take()) };
            let LocalPayload {
                f,
                entry_task,
                entry_join,
                on_done,
            } = *payload;
            let _on_done = DoneGuard(on_done);
            let mut ctx = Context::new(entry_task, coro_ctx);
            coro::set_current_user_data((&mut ctx as *mut Context).cast::<()>());
            let _user_data_guard = UserDataGuard;
            let value = f();
            entry_join.store(Ok(value));
        });

        let coro = self.acquire_coro(entry);
        task.store_coro(coro);

        lock(&self.tasks).insert(id, Arc::downgrade(&task));
        self.live.fetch_add(1, Ordering::SeqCst);
        self.schedule(task.clone());

        JoinHandle {
            join,
            task: Arc::downgrade(&task),
        }
    }
}

fn run_task(rt: &Arc<RuntimeInner>, task: &Arc<Task>) {
    // Claim the task: Queued -> Running (event/epoch preserved).
    loop {
        let s = task.state.load(Ordering::Acquire);
        let (phase, event, epoch) = unpack_state(s);
        if phase != Phase::Queued {
            // Stale queue entry (task already running/finished) — defensive.
            debug_assert_eq!(
                phase,
                Phase::Queued,
                "worker popped task not in Queued phase"
            );
            if phase == Phase::Finished || phase != Phase::Queued {
                return;
            }
        }
        let new = pack_state(Phase::Running, event, epoch);
        if task
            .state
            .compare_exchange_weak(s, new, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            break;
        }
    }

    let coro = match task.take_coro() {
        Some(coro) => coro,
        None => return,
    };
    if coro::in_coroutine() {
        panic!("worker tried to run task {} while CURRENT is set", task.id);
    }
    if coro.status() != coro::State::Suspended {
        panic!(
            "worker tried to run task {} in coro state {:?}",
            task.id,
            coro.status()
        );
    }

    let cancel = task.cancel_requested.load(Ordering::Acquire) && rt.can_deliver_cancel(task);
    let status = if cancel { coro.cancel() } else { coro.resume() };
    let state = match status {
        Ok(state) => state,
        Err(_) => {
            finish_task(rt, task, coro);
            return;
        }
    };

    match state {
        coro::State::Suspended => {
            if task.cancel_requested.load(Ordering::Acquire) && rt.can_deliver_cancel(task) {
                // The coroutine parked and all open scopes are drained: force
                // the unwind right away.
                let _ = coro.cancel();
                finish_task(rt, task, coro);
                return;
            }
            // Transition based on the phase the park/yield left behind. A
            // waker may concurrently set the event on Parked, so retry CAS.
            loop {
                let s = task.state.load(Ordering::Acquire);
                let (phase, event, epoch) = unpack_state(s);
                match phase {
                    Phase::Parked => {
                        if event != EV_NONE {
                            let new = pack_state(Phase::Queued, event, epoch);
                            if task
                                .state
                                .compare_exchange_weak(s, new, Ordering::AcqRel, Ordering::Acquire)
                                .is_ok()
                            {
                                task.store_coro(coro);
                                rt.schedule(task.clone());
                                break;
                            }
                        } else {
                            let new = pack_state(Phase::Suspended, EV_NONE, epoch);
                            if task
                                .state
                                .compare_exchange_weak(s, new, Ordering::AcqRel, Ordering::Acquire)
                                .is_ok()
                            {
                                task.store_coro(coro);
                                // Close the lost-cancellation race: a request
                                // that saw Parked did not enqueue; re-check now
                                // that the task is safely Suspended.
                                if task.cancel_requested.load(Ordering::Acquire)
                                    && rt.can_deliver_cancel(task)
                                {
                                    rt.maybe_finish_cancel(task);
                                }
                                break;
                            }
                        }
                    }
                    Phase::Yielding => {
                        let new = pack_state(Phase::Queued, event, epoch);
                        if task
                            .state
                            .compare_exchange_weak(s, new, Ordering::AcqRel, Ordering::Acquire)
                            .is_ok()
                        {
                            task.store_coro(coro);
                            rt.schedule(task.clone());
                            break;
                        }
                    }
                    other => {
                        panic!("task {} suspended in unexpected phase {:?}", task.id, other);
                    }
                }
            }
        }
        coro::State::Dead => finish_task(rt, task, coro),
        coro::State::Running => {
            let (phase, event, epoch) = unpack_state(task.state.load(Ordering::Acquire));
            panic!(
                "resume returned while task still running: task={} phase={:?} event={} epoch={} in_coroutine={}",
                task.id,
                phase,
                event,
                epoch,
                coro::in_coroutine()
            );
        }
    }
}

fn finish_task(rt: &Arc<RuntimeInner>, task: &Arc<Task>, coro: Box<Coro>) {
    let outcome = coro.take_outcome().unwrap_or(Outcome::Completed);

    // Mark finished and invalidate any stale waker epoch.
    loop {
        let s = task.state.load(Ordering::Acquire);
        let (_, _, epoch) = unpack_state(s);
        let new = pack_state(Phase::Finished, EV_NONE, epoch.wrapping_add(1));
        if task
            .state
            .compare_exchange_weak(s, new, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            break;
        }
    }

    if let Some(hook) = lock(&task.on_finish).take() {
        hook.finish(outcome);
    }

    if let Some(worker) = current_worker() {
        let mut pool = worker.pool.borrow_mut();
        let _ = pool.release(coro);
    } else {
        let mut pool = lock(&rt.fallback_pool);
        let _ = pool.release(coro);
    }

    lock(&rt.tasks).remove(&task.id);

    let prev = rt.live.fetch_sub(1, Ordering::SeqCst);
    if prev == 1 && rt.shutting_down.load(Ordering::Acquire) {
        rt.unpark_all();
    }
}

/// Pops the next task for this worker: own local deque (FIFO), then the global
/// injector, then steals a batch from another worker's deque.
fn next_task(rt: &Arc<RuntimeInner>, worker: &WorkerLocal) -> Option<Arc<Task>> {
    // Pinned tasks owned by this worker (never stolen by others).
    if let Some(task) = worker.local_tasks.borrow_mut().pop_front() {
        return Some(task);
    }
    while let Some(task) = rt.remote_injectors[worker.index].steal(None) {
        worker.local_tasks.borrow_mut().push_back(task);
    }
    if let Some(task) = worker.local_tasks.borrow_mut().pop_front() {
        return Some(task);
    }

    if let Some(task) = worker.local.pop() {
        return Some(task);
    }
    if let Some(task) = rt.injector.steal(Some(&worker.local)) {
        return Some(task);
    }
    let n = rt.stealers.len();
    if n > 1 {
        let start = (worker.index + 1) % n;
        for k in 0..n - 1 {
            let i = (start + k) % n;
            if i == worker.index {
                continue;
            }
            loop {
                match rt.stealers[i].steal_batch_and_pop(&worker.local) {
                    Steal::Success(task) => return Some(task),
                    Steal::Retry => continue,
                    Steal::Empty => break,
                }
            }
        }
    }
    None
}

fn worker_main(rt: Arc<RuntimeInner>, index: usize, local: DequeWorker<Arc<Task>>, parker: Parker) {
    let worker = Box::new(WorkerLocal {
        local,
        local_tasks: RefCell::new(VecDeque::new()),
        parker,
        index,
        pool: RefCell::new(coro::Pool::new(rt.pool_opts)),
    });
    let ptr = &*worker as *const WorkerLocal;
    WORKER.with(|cell| cell.set(ptr));
    let _tls_guard = WorkerTlsGuard;
    let bit = 1u64 << index;

    loop {
        if rt.shutting_down.load(Ordering::Acquire) && rt.live.load(Ordering::Acquire) == 0 {
            break;
        }
        if rt.timers_due() {
            rt.fire_due_timers();
        }
        if let Some(task) = next_task(&rt, &worker) {
            run_task(&rt, &task);
            continue;
        }
        if rt.shutting_down.load(Ordering::Acquire) && rt.live.load(Ordering::Acquire) == 0 {
            break;
        }

        // Publish idle before the final re-check; a scheduler that sees the
        // bit clears it and unparks this worker (Parker keeps a token, so an
        // unpark racing with our park makes it return immediately).
        rt.idle_mask.fetch_or(bit, Ordering::Release);
        if !worker.local_tasks.borrow().is_empty()
            || !worker.local.is_empty()
            || !rt.injector.is_empty()
            || !rt.remote_injectors[index].is_empty()
            || rt.timers_due()
        {
            rt.idle_mask.fetch_and(!bit, Ordering::AcqRel);
            continue;
        }
        if rt.shutting_down.load(Ordering::Acquire) && rt.live.load(Ordering::Acquire) == 0 {
            rt.idle_mask.fetch_and(!bit, Ordering::AcqRel);
            break;
        }

        let next_tick = rt.next_timer_at.load(Ordering::Acquire);
        if next_tick == u64::MAX {
            worker.parker.park();
        } else {
            let now = rt.now_ticks();
            if next_tick <= now {
                rt.idle_mask.fetch_and(!bit, Ordering::AcqRel);
                continue;
            }
            worker
                .parker
                .park_timeout(Duration::from_nanos(next_tick - now));
        }
        rt.idle_mask.fetch_and(!bit, Ordering::AcqRel);
    }
    // `_tls_guard` was declared after `worker`, so it drops first (clearing
    // the TLS pointer while the pointee is still alive).
}

// ---------------------------------------------------------------------------
// Join
// ---------------------------------------------------------------------------

struct JoinWaiter {
    waker: Waker,
    case: u32,
}

struct JoinState<R> {
    done: bool,
    result: Option<Result<R, JoinError>>,
    waiters: weaver_sync_core::WaitQueue<JoinWaiter>,
}

struct JoinCell<R> {
    state: Mutex<JoinState<R>>,
    cv: Condvar,
}

impl<R> JoinCell<R> {
    fn new() -> JoinCell<R> {
        JoinCell {
            state: Mutex::new(JoinState {
                done: false,
                result: None,
                waiters: weaver_sync_core::WaitQueue::new(),
            }),
            cv: Condvar::new(),
        }
    }

    /// Stores the result without completing the join yet.
    fn store(&self, result: Result<R, JoinError>) {
        let mut st = lock(&self.state);
        if !st.done {
            st.result = Some(result);
        }
    }

    /// Marks a previously stored result as complete and wakes joiners.
    fn complete_stored(&self) {
        let mut waiters = weaver_sync_core::WaitQueue::new();
        {
            let mut st = lock(&self.state);
            if st.done {
                return;
            }
            if st.result.is_none() {
                // Defensive: Completed without a stored value.
                st.result = Some(Err(JoinError::Cancelled));
            }
            st.done = true;
            std::mem::swap(&mut st.waiters, &mut waiters);
        }
        self.cv.notify_all();
        waiters.drain_into(|_, waiter| {
            waiter.waker.wake(WakeEvent::Select {
                case: waiter.case,
                ok: true,
            });
        });
    }

    fn finish(&self, result: Result<R, JoinError>) {
        let mut waiters = weaver_sync_core::WaitQueue::new();
        {
            let mut st = lock(&self.state);
            if st.done {
                return;
            }
            st.done = true;
            st.result = Some(result);
            std::mem::swap(&mut st.waiters, &mut waiters);
        }
        self.cv.notify_all();
        waiters.drain_into(|_, waiter| {
            waiter.waker.wake(WakeEvent::Select {
                case: waiter.case,
                ok: true,
            });
        });
    }

    fn wait_blocking(&self) -> Result<R, JoinError> {
        let mut st = lock(&self.state);
        while !st.done {
            st = self.cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
        st.result.take().expect("join result already taken")
    }
}

/// Handle to a spawned task. Dropping it detaches the task.
pub struct JoinHandle<R> {
    join: Arc<JoinCell<R>>,
    task: Weak<Task>,
}

impl<R> JoinHandle<R> {
    /// Returns the operation that waits until the target task finishes.
    /// `handle.join().wait()` blocks the current task; `select!` can wait
    /// on `handle.join()` too.
    pub fn join(self) -> Join<R> {
        Join {
            cell: self.join.clone(),
            out: UnsafeCell::new(None),
            id: None,
        }
    }

    /// Blocks the calling OS thread until the target finishes. Must not be
    /// called from inside a task (use `handle.join().wait()` there).
    pub fn wait(self) -> Result<R, JoinError> {
        self.join.wait_blocking()
    }

    /// True once the task has finished and its result is ready to collect.
    pub fn is_finished(&self) -> bool {
        lock(&self.join.state).done
    }

    /// Requests forced cancellation of the target task. It is delivered at the
    /// task's next suspension point; if the task has open scopes, their
    /// children are cancelled and drained first, and only then does the task
    /// unwind. Idempotent; a finished task ignores it.
    pub fn cancel(&self) {
        if let Some(task) = self.task.upgrade() {
            task.rt.request_cancel(&task);
        }
    }

    /// Weak reference to the underlying task, for runtime-internal helpers
    /// (cancellation, join_any).
    pub(crate) fn task(&self) -> Option<Arc<Task>> {
        self.task.upgrade()
    }
}

/// Operation that waits for a task to finish (see [`JoinHandle::join`]).
pub struct Join<R> {
    cell: Arc<JoinCell<R>>,
    out: UnsafeCell<Option<Result<R, JoinError>>>,
    id: Option<weaver_sync_core::WaiterId>,
}

impl<R> Join<R> {
    fn fill_from_state(&mut self) -> bool {
        let mut st = lock(&self.cell.state);
        if !st.done {
            return false;
        }
        let result = st.result.take().expect("join result already taken");
        drop(st);
        *self.out.get_mut() = Some(result);
        true
    }
}

impl<R> Operation for Join<R> {
    type Output = Result<R, JoinError>;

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
        let mut st = lock(&self.cell.state);
        if st.done {
            let result = st.result.take().expect("join result already taken");
            drop(st);
            *self.out.get_mut() = Some(result);
            return false;
        }
        self.id = Some(st.waiters.push_back(JoinWaiter {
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
            let _ = self.fill_from_state();
        } else if self.out.get_mut().is_none() {
            *self.out.get_mut() = Some(Err(JoinError::Cancelled));
        }
        Complete::Ready
    }

    fn unregister(&mut self) {
        if let Some(id) = self.id.take() {
            lock(&self.cell.state).waiters.remove(id);
        }
    }

    fn take_output(&mut self) -> Result<R, JoinError> {
        self.out
            .get_mut()
            .take()
            .expect("join operation output missing")
    }
}

impl<R> Drop for Join<R> {
    fn drop(&mut self) {
        self.unregister();
    }
}

/// Waits for every handle, in order, and returns their results (a panicking
/// or cancelled task yields `Err` in its slot; the remaining tasks are still
/// waited for).
pub fn join_many<T: Send + 'static>(
    handles: impl IntoIterator<Item = JoinHandle<T>>,
) -> Vec<Result<T, JoinError>> {
    let handles: Vec<JoinHandle<T>> = handles.into_iter().collect();
    let mut out = Vec::with_capacity(handles.len());
    for handle in handles {
        out.push(wait_current(handle.join()));
    }
    out
}

/// Waits until any handle finishes. The winner is swap-removed from `handles`
/// and its result returned with its index in the slice; the other handles stay
/// in the vector (with the last one moved into the winner's slot). Returns
/// `None` when `handles` is empty.
pub fn join_any<T: Send + 'static>(
    handles: &mut Vec<JoinHandle<T>>,
) -> Option<(usize, Result<T, JoinError>)> {
    loop {
        if handles.is_empty() {
            return None;
        }
        for i in 0..handles.len() {
            if handles[i].is_finished() {
                let handle = handles.swap_remove(i);
                let result = wait_current(handle.join());
                return Some((i, result));
            }
        }

        let ptr = current_ctx_ptr();
        // SAFETY: Context is private; the borrow ends before the loop repeats.
        let park = unsafe { &mut *ptr };
        let mut guard = JoinAnyGuard::<T> { cells: Vec::new() };
        let woke = Park::park(park, &mut |waker| {
            guard.cells.clear();
            for handle in handles.iter() {
                let mut st = lock(&handle.join.state);
                if st.done {
                    // Some handle finished in the meantime: release partial
                    // registrations and retry.
                    drop(st);
                    guard.clear();
                    return ParkAction::Cancel;
                }
                let id = st.waiters.push_back(JoinWaiter {
                    waker: waker.clone(),
                    case: 0,
                });
                guard.cells.push((handle.join.clone(), id));
            }
            ParkAction::Park
        });
        drop(guard);
        if woke {
            let _ = Park::take_event(park);
        }
        // Loop: the try pass above collects whichever handle finished.
    }
}

struct JoinAnyGuard<T> {
    cells: Vec<(Arc<JoinCell<T>>, WaiterId)>,
}

impl<T> JoinAnyGuard<T> {
    fn clear(&mut self) {
        for (cell, id) in self.cells.drain(..) {
            lock(&cell.state).waiters.remove(id);
        }
    }
}

impl<T> Drop for JoinAnyGuard<T> {
    fn drop(&mut self) {
        self.clear();
    }
}

// ---------------------------------------------------------------------------
// Structured scopes
// ---------------------------------------------------------------------------

struct ScopeWaiter {
    waker: Waker,
    case: u32,
}

struct ScopeState {
    pending: usize,
    children: Vec<Weak<Task>>,
    waiters: WaitQueue<ScopeWaiter>,
}

struct ScopeData {
    rt: Arc<RuntimeInner>,
    /// Set once the scope is cancelled (explicitly, by the parent being
    /// force-cancelled, or when a panic drains the scope).
    cancelled: AtomicBool,
    parent: Weak<Task>,
    state: Mutex<ScopeState>,
}

impl ScopeData {
    fn pending(&self) -> usize {
        lock(&self.state).pending
    }

    fn cancel(&self) {
        // Idempotent: the first canceller force-cancels all live scoped
        // children; later callers (or children spawned concurrently and
        // checked by `Scope::spawn`) only observe `cancelled`.
        if self.cancelled.swap(true, Ordering::AcqRel) {
            return;
        }
        self.force_cancel_children();
    }

    fn force_cancel_children(&self) {
        let children: Vec<Arc<Task>> = {
            let st = lock(&self.state);
            st.children
                .iter()
                .filter_map(|weak| weak.upgrade())
                .collect()
        };
        for child in children {
            self.rt.request_cancel(&child);
        }
        if let Some(parent) = self.parent.upgrade() {
            self.rt.maybe_finish_cancel(&parent);
        }
    }

    /// Called when a scoped child task has finished (its entry closure and
    /// captures dropped). Decrements the live count, wakes scope waiters when
    /// it reaches zero, and lets a deferred parent cancellation proceed.
    fn child_done(&self) {
        let mut waiters = WaitQueue::new();
        let zero = {
            let mut st = lock(&self.state);
            debug_assert!(st.pending > 0, "scope child count underflow");
            st.pending -= 1;
            if st.pending == 0 {
                std::mem::swap(&mut st.waiters, &mut waiters);
                true
            } else {
                false
            }
        };
        waiters.drain_into(|_, waiter| {
            wake_waiter(&waiter.waker, waiter.case, true);
        });
        if zero {
            if let Some(parent) = self.parent.upgrade() {
                self.rt.maybe_finish_cancel(&parent);
            }
        }
    }

    fn done_op(&self) -> ScopeDone<'_> {
        ScopeDone {
            data: self,
            out: UnsafeCell::new(None),
            id: None,
        }
    }
}

struct ScopeChildGuard {
    data: Arc<ScopeData>,
}

impl Drop for ScopeChildGuard {
    fn drop(&mut self) {
        self.data.child_done();
    }
}

/// Operation that completes when the scope has no live children.
struct ScopeDone<'a> {
    data: &'a ScopeData,
    out: UnsafeCell<Option<()>>,
    id: Option<WaiterId>,
}

impl Operation for ScopeDone<'_> {
    type Output = ();

    fn try_ready(&mut self) -> bool {
        if self.out.get_mut().is_some() {
            return true;
        }
        if self.data.pending() == 0 {
            *self.out.get_mut() = Some(());
            return true;
        }
        false
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        if self.out.get_mut().is_some() {
            return false;
        }
        let mut st = lock(&self.data.state);
        if st.pending == 0 {
            return false;
        }
        self.id = Some(st.waiters.push_back(ScopeWaiter {
            waker: waker.clone(),
            case,
        }));
        true
    }

    fn complete(&mut self, ok: bool) -> Complete {
        if ok && self.out.get_mut().is_none() {
            *self.out.get_mut() = Some(());
        }
        Complete::Ready
    }

    fn unregister(&mut self) {
        if let Some(id) = self.id.take() {
            lock(&self.data.state).waiters.remove(id);
        }
    }

    fn take_output(&mut self) -> () {
        self.out
            .get_mut()
            .take()
            .expect("scope operation output missing")
    }
}

impl Drop for ScopeDone<'_> {
    fn drop(&mut self) {
        self.unregister();
    }
}

struct ScopeGuard {
    data: Arc<ScopeData>,
}

impl Drop for ScopeGuard {
    fn drop(&mut self) {
        let parent = self.data.parent.upgrade();
        if let Some(parent) = &parent {
            let mut scopes = lock(&parent.scopes);
            scopes.retain(|weak| match weak.upgrade() {
                Some(scope) => !Arc::ptr_eq(&scope, &self.data),
                None => false,
            });
        }
        // Children are drained before the guard drops on every path (the
        // panic/cancel paths cancel them explicitly), so there is nothing to
        // cancel here; just let a deferred parent cancellation proceed.
        if let Some(parent) = parent {
            self.data.rt.maybe_finish_cancel(&parent);
        }
    }
}

/// Handle to a task spawned in a [`Scope`]. Dropping it detaches the task
/// from its join handle; the scope still waits for the task before returning.
pub struct ScopedJoinHandle<'scope, T> {
    handle: JoinHandle<T>,
    _scope: PhantomData<&'scope mut &'scope ()>,
}

impl<'scope, T> ScopedJoinHandle<'scope, T> {
    /// Returns the operation that waits for the task and yields its result.
    pub fn join(self) -> Join<T> {
        self.handle.join()
    }

    pub fn is_finished(&self) -> bool {
        self.handle.is_finished()
    }

    /// Requests forced cancellation of the scoped task (see
    /// [`JoinHandle::cancel`]).
    pub fn cancel(&self) {
        self.handle.cancel();
    }
}

/// A structured scope (see [`scope`]).
pub struct Scope<'scope, 'env: 'scope> {
    data: Arc<ScopeData>,
    scope: PhantomData<&'scope mut &'scope ()>,
    env: PhantomData<&'env mut &'env ()>,
}

impl<'scope, 'env: 'scope> Scope<'scope, 'env> {
    /// Spawns a task that may borrow data living for the scope. The scope
    /// waits for it (or cancels and drains it on unwind) before returning.
    pub fn spawn<F, T>(&'scope self, f: F) -> ScopedJoinHandle<'scope, T>
    where
        F: FnOnce() -> T + Send + 'scope,
        T: Send + 'scope,
    {
        {
            let mut st = lock(&self.data.state);
            st.pending += 1;
        }

        let guard_data = self.data.clone();
        let on_done: Box<dyn FnOnce() + Send + 'scope> = Box::new(move || {
            drop(ScopeChildGuard { data: guard_data });
        });
        let created_data = self.data.clone();
        let mut on_created = move |task: &Arc<Task>| {
            lock(&created_data.state)
                .children
                .push(Arc::downgrade(task));
        };

        // SAFETY: the scope waits for all children (or cancels and drains
        // them during unwinding, before the parent can unwind past the scope
        // frame) so the erased 'scope lifetimes end only after the child is
        // completely finished and its captures are dropped.
        let handle = unsafe {
            self.data
                .rt
                .spawn_task_raw(f, Some(on_done), &mut on_created)
        };

        if self.data.cancelled.load(Ordering::Acquire) {
            if let Some(task) = handle.task() {
                self.data.rt.request_cancel(&task);
            }
        }

        ScopedJoinHandle {
            handle,
            _scope: PhantomData,
        }
    }

    /// True once the scope has been cancelled.
    pub fn is_cancelled(&self) -> bool {
        self.data.cancelled.load(Ordering::Acquire)
    }

    /// Cancels the scope: every live scoped child is force-cancelled (forced
    /// unwind at its next suspension point). The scope still waits for
    /// children to finish. Cooperative cancellation is user-owned: pass a
    /// [`weaver_sync::CancelToken`] explicitly to any task that should observe
    /// cancellation cooperatively.
    pub fn cancel(&self) {
        self.data.cancel();
    }
}

// ---------------------------------------------------------------------------
// Task context (internal) and current-task free functions
// ---------------------------------------------------------------------------

/// Cloneable handle to the runtime's blocking pool (see [`blocking_handle`]).
/// Objects created inside a task (e.g. a file handle) can keep one to schedule
/// blocking-pool operations later without running on a task.
#[derive(Clone)]
pub struct BlockingHandle {
    inner: Arc<RuntimeInner>,
}

impl BlockingHandle {
    /// Runs a blocking closure on the runtime's blocking thread pool; see
    /// [`spawn_blocking`].
    pub fn spawn<F, R>(&self, f: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        self.inner.spawn_blocking(f)
    }

    /// Runs a fire-and-forget closure on the blocking pool without creating a
    /// `JoinCell`/`JoinHandle`. Panics are caught by the pool worker.
    pub fn spawn_detached<F>(&self, f: F)
    where
        F: FnOnce() + Send + 'static,
    {
        self.inner.blocking.spawn(f);
    }

    /// Queues a shared job object on the blocking pool.
    ///
    /// The job is queued as `Arc<dyn BlockingJob>` without boxing a closure,
    /// so callers that already keep their state in an `Arc` (completion slot,
    /// waker, work data) pay a single allocation for the whole job.
    pub fn spawn_job(&self, job: Arc<dyn BlockingJob>) {
        self.inner.blocking.spawn_job(job);
    }
}

/// A shared blocking job queued with [`BlockingHandle::spawn_job`].
///
/// The pool calls [`BlockingJob::claim`] on a worker before running the job; a
/// `false` return means the submitter cancelled the job while it was queued,
/// and the worker skips it. Panics inside [`BlockingJob::run`] are caught by
/// the pool worker.
pub trait BlockingJob: Send + Sync + 'static {
    /// Atomically claims the right to run the job. Returns `false` when the
    /// job was cancelled before a worker got to it.
    fn claim(&self) -> bool;

    /// Runs the job. Called at most once, only after `claim` returned `true`.
    fn run(self: Arc<Self>);
}

impl std::fmt::Debug for BlockingHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BlockingHandle")
    }
}

/// Internal per-task context. It lives on the coroutine stack for the lifetime
/// of the task and is installed in the coroutine's opaque `user_data` slot so
/// runtime free functions can reach the current task. It is deliberately not
/// part of the public API.
struct Context {
    task: Arc<Task>,
    coro_ctx: coro::Context,
}

impl Context {
    fn new(task: Arc<Task>, coro_ctx: coro::Context) -> Context {
        Context { task, coro_ctx }
    }

    fn yield_now_impl(&mut self) {
        // Running -> Yielding with a fresh epoch (stale wakers rejected).
        loop {
            let s = self.task.state.load(Ordering::Acquire);
            let (phase, _event, epoch) = unpack_state(s);
            debug_assert_eq!(phase, Phase::Running);
            let new = pack_state(Phase::Yielding, EV_NONE, epoch.wrapping_add(1));
            if self
                .task
                .state
                .compare_exchange_weak(s, new, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                break;
            }
        }
        self.coro_ctx.suspend();
        // Resumed: the worker did Queued -> Running; bump the epoch again.
        loop {
            let s = self.task.state.load(Ordering::Acquire);
            let (_phase, _event, epoch) = unpack_state(s);
            let new = pack_state(Phase::Running, EV_NONE, epoch.wrapping_add(1));
            if self
                .task
                .state
                .compare_exchange_weak(s, new, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                break;
            }
        }
    }
}

/// Clears the current coroutine's runtime context slot when a task entry exits
/// normally or by unwind.
struct UserDataGuard;

impl Drop for UserDataGuard {
    fn drop(&mut self) {
        coro::set_current_user_data(std::ptr::null_mut());
    }
}

#[cold]
#[inline(never)]
fn no_current_task() -> ! {
    panic!("weaver: no current weaver task (blocking operation outside a task?)");
}

#[inline]
fn current_ctx_ptr() -> *mut Context {
    let ptr = coro::current_user_data() as *mut Context;
    if ptr.is_null() {
        no_current_task();
    }
    ptr
}

#[inline]
fn current_rt() -> Arc<RuntimeInner> {
    let ptr = current_ctx_ptr();
    // SAFETY: while a task runs, its internal Context lives at a stable stack
    // address on the coroutine and only this task accesses it. Only the Arc is
    // cloned here; no Context borrow is held across user code.
    let ctx = unsafe { &*ptr };
    ctx.task.rt.clone()
}

#[inline]
fn current_task_arc() -> Arc<Task> {
    let ptr = current_ctx_ptr();
    // SAFETY: see `current_rt`.
    let ctx = unsafe { &*ptr };
    ctx.task.clone()
}

/// Blocks `op` using the current task's park capability.
///
/// Low-level runtime/facade helper; applications use [`OperationExt::wait`].
/// Panics when called outside a weaver task.
#[doc(hidden)]
#[inline]
pub fn wait_current<O: Operation>(op: O) -> O::Output {
    let ptr = current_ctx_ptr();
    // SAFETY: Context is private and never exposed to user code, so no other
    // reference to it exists while this blocking call runs.
    unsafe { op.wait_on(&mut *ptr) }
}

/// Runs the select engine using the current task's park capability.
#[doc(hidden)]
#[inline]
pub fn select_current(arms: &mut [&mut dyn weaver_sync_core::OperationDyn]) -> usize {
    let ptr = current_ctx_ptr();
    // SAFETY: see `wait_current`.
    unsafe { weaver_sync_core::select(&mut *ptr, arms) }
}

/// Blocking `.wait()` for every [`Operation`], using the current task's park.
pub trait OperationExt: Operation + Sized {
    /// Blocks the current task until this operation completes and returns its
    /// output.
    ///
    /// Panics if called outside a weaver task. Suspending while unwinding (for
    /// example a blocking call from `Drop` during a panic or forced
    /// cancellation) is not supported and aborts via the coroutine unwinding
    /// guard.
    #[inline]
    fn wait(self) -> Self::Output {
        wait_current(self)
    }
}

impl<O: Operation> OperationExt for O {}

/// Spawns a detached task on the current runtime. Must be called from inside a
/// weaver task; use [`Runtime::spawn`] to spawn from outside.
pub fn spawn<F, R>(f: F) -> JoinHandle<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    current_rt().spawn_task(f)
}

/// Spawns a pinned (`spawn_local`) task on the current worker. The closure and
/// result need not be `Send`; the task never leaves this worker.
pub fn spawn_local<F, R>(f: F) -> JoinHandle<R>
where
    F: FnOnce() -> R + 'static,
    R: 'static,
{
    let rt = current_rt();
    // SAFETY: pinned task; never rescheduled on another worker.
    unsafe { rt.spawn_task_local_raw(f, None) }
}

/// Runs a blocking closure on the current runtime's blocking thread pool.
pub fn spawn_blocking<F, R>(f: F) -> JoinHandle<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    current_rt().spawn_blocking(f)
}

/// Cloneable handle to the current runtime's blocking pool, for scheduling
/// blocking work after the current task is gone.
pub fn blocking_handle() -> BlockingHandle {
    BlockingHandle {
        inner: current_rt(),
    }
}

/// Returns the operation that completes after `dur`:
/// `sleep(d).wait()` parks the current task; `select! { _ = sleep(d) => ... }`
/// is a timeout arm. Cancellation-safe: the pending timer is removed when the
/// operation is dropped on unwind.
pub fn sleep(dur: Duration) -> Sleep {
    Sleep {
        rt: current_rt(),
        deadline: Instant::now() + dur,
        out: UnsafeCell::new(None),
        reg: None,
    }
}

/// Suspends the current task until the runtime schedules it again, letting
/// other tasks run (equivalent to the Odin `reschedule()`; no lost wake: the
/// task is placed at the back of the run queue).
pub fn yield_now() {
    let ptr = current_ctx_ptr();
    // SAFETY: see `wait_current`; no other reference is live here.
    unsafe { (*ptr).yield_now_impl() }
}

/// Structured scope: `f` receives the [`Scope`]. Tasks spawned with
/// [`Scope::spawn`] may borrow local data.
///
/// `scope` waits for every scoped child before returning, so borrowed data
/// stays valid. If `f` panics the scope cancels all children, waits for them,
/// then resumes unwinding. If the current task is force-cancelled while scopes
/// are open, the cancellation is deferred: scopes cancel their children and
/// the task unwinds only after all scoped children finished, so `Drop` code can
/// never free data a child still uses.
pub fn scope<'env, F, T>(f: F) -> T
where
    F: for<'scope> FnOnce(&'scope Scope<'scope, 'env>) -> T,
{
    let task = current_task_arc();
    let data = Arc::new(ScopeData {
        rt: task.rt.clone(),
        cancelled: AtomicBool::new(false),
        parent: Arc::downgrade(&task),
        state: Mutex::new(ScopeState {
            pending: 0,
            children: Vec::new(),
            waiters: WaitQueue::new(),
        }),
    });

    lock(&task.scopes).push(Arc::downgrade(&data));
    let guard = ScopeGuard { data: data.clone() };
    let scope = Scope {
        data: data.clone(),
        scope: PhantomData,
        env: PhantomData,
    };

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(&scope)));

    match result {
        Ok(value) => {
            // Wait for all scoped children before returning (borrowed data
            // stays valid until here).
            wait_current(data.done_op());
            drop(guard);
            value
        }
        Err(payload) => {
            if coro::is_cancel_payload(payload.as_ref()) {
                // Force-cancellation was delivered to this task only after all
                // scopes drained their children; just keep unwinding.
                drop(guard);
                std::panic::resume_unwind(payload);
            }
            // A user panic inside the closure: cancel and drain all children
            // before letting the parent continue unwinding.
            data.cancel();
            wait_current(data.done_op());
            drop(guard);
            std::panic::resume_unwind(payload);
        }
    }
}

impl Park for Context {
    fn park(&mut self, register: &mut dyn FnMut(Waker) -> ParkAction) -> bool {
        let task = &self.task;

        // Enter the park attempt: Running -> Parking with epoch+1 and event
        // cleared. The epoch is part of the atomic state word, so a stale
        // waker's CAS can never record an event on this attempt.
        let epoch = loop {
            let s = task.state.load(Ordering::Acquire);
            let (phase, _event, epoch) = unpack_state(s);
            debug_assert_eq!(phase, Phase::Running, "park outside Running phase");
            let new_epoch = epoch.wrapping_add(1);
            let new = pack_state(Phase::Parking, EV_NONE, new_epoch);
            if task
                .state
                .compare_exchange_weak(s, new, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                break new_epoch;
            }
        };

        // The park-attempt epoch lives inline in the Waker; the target is the
        // task itself, so creating a waker only bumps its refcount (no heap
        // allocation per park attempt).
        let waker = Waker::with_epoch(task.clone(), epoch);

        match register(waker) {
            ParkAction::Cancel => {
                // Abandon the attempt: discard any event recorded during
                // registration and invalidate the epoch.
                loop {
                    let s = task.state.load(Ordering::Acquire);
                    let (_, _, epoch) = unpack_state(s);
                    let new = pack_state(Phase::Running, EV_NONE, epoch.wrapping_add(1));
                    if task
                        .state
                        .compare_exchange_weak(s, new, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        break;
                    }
                }
                false
            }
            ParkAction::Park => {
                // Parking -> Parked unless a waker recorded the event first.
                loop {
                    let s = task.state.load(Ordering::Acquire);
                    let (phase, event, epoch) = unpack_state(s);
                    debug_assert_eq!(phase, Phase::Parking);
                    if event != EV_NONE {
                        // Woken while registering: never actually suspend. The
                        // event stays in the state word for `take_event`; bump
                        // the epoch to invalidate this attempt's waker.
                        let new = pack_state(Phase::Running, event, epoch.wrapping_add(1));
                        if task
                            .state
                            .compare_exchange_weak(s, new, Ordering::AcqRel, Ordering::Acquire)
                            .is_ok()
                        {
                            return true;
                        }
                    } else {
                        let new = pack_state(Phase::Parked, EV_NONE, epoch);
                        if task
                            .state
                            .compare_exchange_weak(s, new, Ordering::AcqRel, Ordering::Acquire)
                            .is_ok()
                        {
                            break;
                        }
                    }
                }

                // Suspend; the worker resumes us when the task is woken.
                self.coro_ctx.suspend();

                // Resumed: the worker did Queued -> Running preserving event
                // and epoch. Bump the epoch to invalidate this waker, keeping
                // the event for `take_event`.
                loop {
                    let s = task.state.load(Ordering::Acquire);
                    let (_phase, event, epoch) = unpack_state(s);
                    let new = pack_state(Phase::Running, event, epoch.wrapping_add(1));
                    if task
                        .state
                        .compare_exchange_weak(s, new, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        break;
                    }
                }
                true
            }
        }
    }

    fn take_event(&mut self) -> WakeEvent {
        loop {
            let s = self.task.state.load(Ordering::Acquire);
            let (phase, event, epoch) = unpack_state(s);
            let new = pack_state(phase, EV_NONE, epoch);
            if self
                .task
                .state
                .compare_exchange_weak(s, new, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return decode_event(event);
            }
        }
    }
}

/// Operation that completes after a duration (see [`sleep`]).
/// Blocking sleep and `select!` timeouts are the same operation.
pub struct Sleep {
    rt: Arc<RuntimeInner>,
    deadline: Instant,
    out: UnsafeCell<Option<()>>,
    reg: Option<TimerReg>,
}

impl Sleep {
    pub fn deadline(&self) -> Instant {
        self.deadline
    }
}

impl Operation for Sleep {
    type Output = ();

    fn try_ready(&mut self) -> bool {
        if self.out.get_mut().is_some() {
            return true;
        }
        if Instant::now() >= self.deadline {
            *self.out.get_mut() = Some(());
            return true;
        }
        false
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        if self.try_ready() {
            return false;
        }
        if let Some(reg) = self.reg.take() {
            self.rt.cancel_timer(reg);
        }
        self.reg = Some(self.rt.add_timer(
            self.deadline,
            waker.clone(),
            WakeEvent::Select { case, ok: true },
        ));
        true
    }

    fn complete(&mut self, ok: bool) -> Complete {
        if ok && self.out.get_mut().is_none() {
            *self.out.get_mut() = Some(());
        }
        Complete::Ready
    }

    fn unregister(&mut self) {
        if let Some(reg) = self.reg.take() {
            self.rt.cancel_timer(reg);
        }
    }

    fn take_output(&mut self) -> () {
        self.out
            .get_mut()
            .take()
            .expect("sleep operation output missing")
    }
}

impl Drop for Sleep {
    fn drop(&mut self) {
        self.unregister();
    }
}

// ---------------------------------------------------------------------------
// Runtime
// ---------------------------------------------------------------------------

pub struct RuntimeBuilder {
    worker_threads: usize,
    pool: coro::PoolOptions,
    max_blocking_threads: usize,
    blocking_keep_alive: Duration,
}

impl Default for RuntimeBuilder {
    fn default() -> Self {
        RuntimeBuilder {
            worker_threads: std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1),
            pool: coro::PoolOptions::default(),
            max_blocking_threads: 512,
            blocking_keep_alive: Duration::from_secs(10),
        }
    }
}

impl RuntimeBuilder {
    pub fn worker_threads(mut self, n: usize) -> Self {
        self.worker_threads = n;
        self
    }

    pub fn stack_size(mut self, reserve: usize, commit: usize) -> Self {
        self.pool.stack_reserve = reserve;
        self.pool.stack_commit = commit;
        self
    }

    pub fn max_idle_stacks(mut self, max_idle: usize) -> Self {
        self.pool.max_idle = max_idle;
        self
    }

    /// Maximum number of OS threads in the blocking pool (default 512).
    pub fn max_blocking_threads(mut self, n: usize) -> Self {
        self.max_blocking_threads = n.max(1);
        self
    }

    /// Idle time before a blocking-pool thread retires (default 10s).
    pub fn blocking_thread_keep_alive(mut self, keep_alive: Duration) -> Self {
        self.blocking_keep_alive = keep_alive;
        self
    }

    pub fn build(self) -> Runtime {
        assert!(
            self.worker_threads > 0,
            "weaver: worker_threads must be > 0"
        );
        assert!(
            self.worker_threads <= 64,
            "weaver: at most 64 worker threads are supported"
        );

        // Build the per-worker deques/parkers up front so the shared runtime
        // can hold their stealers/unparkers; each thread gets its own Worker
        // and Parker moved in.
        let mut worker_locals = Vec::with_capacity(self.worker_threads);
        let mut stealers = Vec::with_capacity(self.worker_threads);
        let mut unparkers = Vec::with_capacity(self.worker_threads);
        for _ in 0..self.worker_threads {
            let local = DequeWorker::new_fifo();
            stealers.push(local.stealer());
            let parker = Parker::new();
            unparkers.push(parker.unparker());
            worker_locals.push((local, parker));
        }

        let inner = Arc::new(RuntimeInner {
            injector: InjectQueue::new(),
            stealers,
            remote_injectors: (0..self.worker_threads)
                .map(|_| InjectQueue::new())
                .collect(),
            unparkers,
            idle_mask: AtomicU64::new(0),
            timers: Mutex::new(TimerState::new()),
            start: Instant::now(),
            next_timer_at: AtomicU64::new(u64::MAX),
            tasks: Mutex::new(HashMap::new()),
            live: AtomicUsize::new(0),
            next_id: AtomicU64::new(1),
            fallback_pool: Mutex::new(coro::Pool::new(self.pool)),
            pool_opts: self.pool,
            blocking: BlockingPool::new(
                self.max_blocking_threads,
                self.blocking_keep_alive,
                "weaver-blocking",
            ),
            shutting_down: AtomicBool::new(false),
        });

        let mut workers = Vec::with_capacity(self.worker_threads);
        for (i, (local, parker)) in worker_locals.into_iter().enumerate() {
            let rt = inner.clone();
            let handle = std::thread::Builder::new()
                .name(format!("weaver-worker-{i}"))
                .spawn(move || worker_main(rt, i, local, parker))
                .expect("weaver: failed to spawn worker thread");
            workers.push(handle);
        }

        Runtime {
            inner,
            workers,
            shutdown_done: false,
        }
    }
}

pub struct Runtime {
    inner: Arc<RuntimeInner>,
    workers: Vec<std::thread::JoinHandle<()>>,
    shutdown_done: bool,
}

impl Runtime {
    /// Runtime with default configuration (one worker per available core).
    pub fn new() -> Runtime {
        RuntimeBuilder::default().build()
    }

    pub fn builder() -> RuntimeBuilder {
        RuntimeBuilder::default()
    }

    /// Runs `f` as a task and blocks the calling thread until it finishes,
    /// returning its value (re-panicking if it panicked). Other tasks keep
    /// running on the worker threads.
    pub fn block_on<F, R>(&self, f: F) -> R
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let handle = self.inner.spawn_task(f);
        match handle.wait() {
            Ok(value) => value,
            Err(JoinError::Panicked(payload)) => std::panic::resume_unwind(payload),
            Err(JoinError::Cancelled) => panic!("weaver: block_on task was cancelled"),
        }
    }

    /// Spawns a task from outside any task context.
    pub fn spawn<F, R>(&self, f: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        self.inner.spawn_task(f)
    }

    /// Runs a blocking closure on the runtime's blocking thread pool (for
    /// filesystem, DNS, ...); see [`spawn_blocking`] for the task-context free
    /// function.
    pub fn spawn_blocking<F, R>(&self, f: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        self.inner.spawn_blocking(f)
    }

    /// Cancels every live task (forced unwind at the suspended point) and
    /// joins the worker threads.
    pub fn shutdown(&mut self) {
        if self.shutdown_done {
            return;
        }
        self.shutdown_done = true;

        self.inner.shutting_down.store(true, Ordering::Release);
        self.inner.blocking.shutdown();

        let tasks: Vec<Arc<Task>> = {
            let map = lock(&self.inner.tasks);
            map.values().filter_map(|weak| weak.upgrade()).collect()
        };
        for task in tasks {
            self.inner.request_cancel(&task);
        }
        self.inner.unpark_all();

        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

impl Default for Runtime {
    fn default() -> Self {
        Runtime::new()
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        self.shutdown();
    }
}
