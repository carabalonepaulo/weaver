//! Lazily-grown OS thread pool for blocking work (filesystem, DNS, ...).
//!
//! Workers are spawned on demand up to `max_threads`, retire after
//! `keep_alive` idle time, and `shutdown` drops queued jobs and lets running
//! jobs finish on detached threads. The pool only runs closures; completion
//! and waking are handled by the caller (see `RuntimeInner::spawn_blocking`).

use std::collections::VecDeque;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

use weaver_sync_core::lock;

use crate::BlockingJob;

type Job = Box<dyn FnOnce() + Send + 'static>;

/// One unit of work in the pool queue: either a boxed closure (the generic
/// `spawn_blocking`/`spawn_detached` path) or a caller-owned shared job
/// object (`BlockingHandle::spawn_job`, no extra boxing).
enum PoolWork {
    Closure(Job),
    Shared(Arc<dyn BlockingJob>),
}

struct State {
    queue: VecDeque<PoolWork>,
    threads: usize,
    idle: usize,
    shutdown: bool,
}

struct Shared {
    state: Mutex<State>,
    cv: Condvar,
}

pub(crate) struct BlockingPool {
    shared: Arc<Shared>,
    max_threads: usize,
    keep_alive: Duration,
    name: &'static str,
    next_thread: AtomicUsize,
}

impl BlockingPool {
    pub(crate) fn new(
        max_threads: usize,
        keep_alive: Duration,
        name: &'static str,
    ) -> BlockingPool {
        let max_threads = max_threads.max(1);
        BlockingPool {
            shared: Arc::new(Shared {
                state: Mutex::new(State {
                    queue: VecDeque::new(),
                    threads: 0,
                    idle: 0,
                    shutdown: false,
                }),
                cv: Condvar::new(),
            }),
            max_threads,
            keep_alive,
            name,
            next_thread: AtomicUsize::new(0),
        }
    }

    pub(crate) fn spawn(&self, job: impl FnOnce() + Send + 'static) {
        self.enqueue(PoolWork::Closure(Box::new(job)));
    }

    pub(crate) fn spawn_job(&self, job: Arc<dyn BlockingJob>) {
        self.enqueue(PoolWork::Shared(job));
    }

    fn enqueue(&self, work: PoolWork) {
        let mut state = lock(&self.shared.state);
        if state.shutdown {
            // Runtime is shutting down: drop the job (and its captures).
            return;
        }
        state.queue.push_back(work);

        let need_thread = state.idle == 0 && state.threads < self.max_threads;
        if !need_thread {
            drop(state);
            self.shared.cv.notify_one();
            return;
        }

        state.threads += 1;
        drop(state);

        let shared = self.shared.clone();
        let keep_alive = self.keep_alive;
        let n = self.next_thread.fetch_add(1, Ordering::Relaxed);
        let name = format!("{}-{n}", self.name);
        let spawned = thread::Builder::new()
            .name(name)
            .spawn(move || worker_loop(shared, keep_alive));
        if spawned.is_err() {
            // Could not spawn: undo the thread accounting; the job stays in
            // the queue and will be picked up by an existing/idle worker (or
            // dropped at shutdown).
            let mut state = lock(&self.shared.state);
            state.threads -= 1;
            drop(state);
            self.shared.cv.notify_one();
        }
    }

    pub(crate) fn shutdown(&self) {
        let mut state = lock(&self.shared.state);
        if state.shutdown {
            return;
        }
        state.shutdown = true;
        state.queue.clear();
        drop(state);
        self.shared.cv.notify_all();
    }
}

fn worker_loop(shared: Arc<Shared>, keep_alive: Duration) {
    loop {
        let job = {
            let mut state = lock(&shared.state);
            loop {
                if state.shutdown {
                    state.threads -= 1;
                    return;
                }
                if let Some(job) = state.queue.pop_front() {
                    break job;
                }
                state.idle += 1;
                let (guard, timeout) = shared
                    .cv
                    .wait_timeout(state, keep_alive)
                    .unwrap_or_else(|e| e.into_inner());
                state = guard;
                state.idle -= 1;
                if state.shutdown {
                    state.threads -= 1;
                    return;
                }
                if let Some(job) = state.queue.pop_front() {
                    break job;
                }
                if timeout.timed_out() {
                    state.threads -= 1;
                    return;
                }
            }
        };

        // The job itself catches panics to report them to its JoinCell (or the
        // waiting operation); this outer catch is just a safety net so the
        // pool thread survives even a panic in a value's Drop.
        match job {
            PoolWork::Closure(job) => {
                let _ = panic::catch_unwind(AssertUnwindSafe(job));
            }
            PoolWork::Shared(job) => {
                if job.claim() {
                    let _ = panic::catch_unwind(AssertUnwindSafe(move || job.run()));
                }
            }
        }
    }
}
