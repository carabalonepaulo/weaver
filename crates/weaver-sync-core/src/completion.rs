//! Lock-free one-shot completion cell shared between an operation and the
//! thread that finishes its work (blocking pool, reactor/driver, worker).
//!
//! Phase state machine:
//!
//! ```text
//! Pending --claim(worker)--> Claimed --finish(value)--> Done
//!    |
//!    +--cancel(drop)--> Canceled
//! ```
//!
//! The worker claims before running (so a drop before claim can cancel and
//! skip the work), writes the result once, then publishes `Done` with release
//! ordering. The operation takes the result after observing `Done` with
//! acquire ordering. If the operation is dropped after claim, the command /
//! worker still owns an `Arc` clone of the cell; the result is written there
//! and dropped safely. An optional cleanup hook runs in `Drop` if a result
//! was published but never consumed (e.g. an `Open` operation dropped after
//! claiming, whose connection handle must be closed).

use std::cell::UnsafeCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

const PENDING: u8 = 0;
const CLAIMED: u8 = 1;
const CANCELED: u8 = 2;
const DONE: u8 = 3;

/// Type-erased claim check for queued work items.
pub trait Claimable: Send + Sync {
    /// Atomically transitions `Pending -> Claimed`; returns false if the
    /// operation was cancelled first.
    fn claim(&self) -> bool;
}

/// One-shot lock-free completion cell.
pub struct Completion<T> {
    phase: AtomicU8,
    slot: UnsafeCell<Option<T>>,
    cleanup: Option<Box<dyn FnOnce(T) + Send>>,
}

// SAFETY: access to `slot` is ordered by `phase`: only the worker writes it
// once after claiming, and only the operation reads/takes it after observing
// `Done` (or `Drop` when no other references exist). `cleanup` runs only in
// `Drop`.
unsafe impl<T: Send> Send for Completion<T> {}
unsafe impl<T: Send> Sync for Completion<T> {}

impl<T> Completion<T> {
    pub fn new() -> Arc<Completion<T>> {
        Arc::new(Completion {
            phase: AtomicU8::new(PENDING),
            slot: UnsafeCell::new(None),
            cleanup: None,
        })
    }

    /// Like [`Completion::new`] with a hook run when a published result is
    /// dropped without ever being taken by the operation.
    pub fn with_cleanup(cleanup: impl FnOnce(T) + Send + 'static) -> Arc<Completion<T>> {
        Arc::new(Completion {
            phase: AtomicU8::new(PENDING),
            slot: UnsafeCell::new(None),
            cleanup: Some(Box::new(cleanup)),
        })
    }

    /// Transitions `Pending -> Claimed`; false if already cancelled.
    pub fn claim(&self) -> bool {
        self.phase
            .compare_exchange(PENDING, CLAIMED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// Transitions `Pending -> Canceled`; false if already claimed/done.
    pub fn cancel(&self) -> bool {
        self.phase
            .compare_exchange(PENDING, CANCELED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// True once the result has been published (`Done`).
    pub fn is_done(&self) -> bool {
        self.phase.load(Ordering::Acquire) == DONE
    }

    /// Publishes the result. Called once by the worker after claiming (or by
    /// the submitter when enqueueing failed).
    pub fn finish(&self, value: T) {
        // SAFETY: single writer; no reader can take the slot before the phase
        // becomes DONE.
        unsafe {
            *self.slot.get() = Some(value);
        }
        self.phase.store(DONE, Ordering::Release);
    }

    /// Takes the result if it has been published, otherwise `None`.
    pub fn take(&self) -> Option<T> {
        if self.phase.load(Ordering::Acquire) == DONE {
            // SAFETY: only the owning operation calls `take`, after `Done`;
            // the worker never touches the slot again.
            unsafe { (*self.slot.get()).take() }
        } else {
            None
        }
    }
}

impl<T: Send> Claimable for Completion<T> {
    fn claim(&self) -> bool {
        Completion::claim(self)
    }
}

impl<T> Drop for Completion<T> {
    fn drop(&mut self) {
        let value = self.slot.get_mut().take();
        if let Some(value) = value {
            if let Some(cleanup) = self.cleanup.take() {
                cleanup(value);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;

    #[test]
    fn claim_cancel_race_has_single_winner() {
        for _ in 0..200 {
            let cell = Completion::<u32>::new();
            let barrier = Barrier::new(2);
            let (claimed, cancelled) = thread::scope(|scope| {
                let b1 = &barrier;
                let c1 = &cell;
                let h1 = scope.spawn(move || {
                    b1.wait();
                    c1.claim()
                });
                let b2 = &barrier;
                let c2 = &cell;
                let h2 = scope.spawn(move || {
                    b2.wait();
                    c2.cancel()
                });
                (h1.join().unwrap(), h2.join().unwrap())
            });
            assert_ne!(claimed, cancelled, "exactly one of claim/cancel must win");
            if claimed {
                assert!(!cell.cancel());
                assert!(!cell.is_done());
            } else {
                assert!(!cell.claim());
            }
        }
    }

    #[test]
    fn cleanup_runs_only_for_unconsumed_published_result() {
        let cleanups = Arc::new(AtomicUsize::new(0));
        for i in 0..1000 {
            let c = cleanups.clone();
            let cell = Completion::with_cleanup(move |value: u32| {
                assert_eq!(value as usize % 2, i % 2);
                c.fetch_add(1, Ordering::SeqCst);
            });
            match i % 4 {
                0 => {
                    // Dropped while pending: no cleanup.
                    drop(cell);
                }
                1 => {
                    // Claimed, finished, never taken: cleanup gets the value.
                    assert!(cell.claim());
                    cell.finish(i as u32);
                    drop(cell);
                }
                2 => {
                    // Claimed, finished, consumed: no cleanup.
                    assert!(cell.claim());
                    cell.finish(i as u32);
                    assert_eq!(cell.take(), Some(i as u32));
                    assert!(cell.is_done());
                    drop(cell);
                }
                _ => {
                    // Claimed, never finished: no cleanup.
                    assert!(cell.claim());
                    drop(cell);
                }
            }
        }
        // Cases 0 and 3 (500 each) do not clean; cases 1 (250) do.
        assert_eq!(cleanups.load(Ordering::SeqCst), 250);
    }

    #[test]
    fn finish_wakes_reader_across_threads() {
        for i in 0..300u32 {
            let cell = Completion::<u32>::new();
            let producer = {
                let cell = cell.clone();
                thread::spawn(move || {
                    assert!(cell.claim());
                    cell.finish(i);
                })
            };
            let value = loop {
                if let Some(v) = cell.take() {
                    break v;
                }
                thread::yield_now();
            };
            assert_eq!(value, i);
            producer.join().unwrap();
        }
    }
}
