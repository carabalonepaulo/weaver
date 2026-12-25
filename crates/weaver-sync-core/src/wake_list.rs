//! Small stack-first batch of waiter wakes.
//!
//! Primitives collect the wakers to notify while holding their internal lock
//! and run them after unlocking. Most wake batches contain one or two waiters
//! (a single handoff), so the first two entries live inline and only larger
//! batches spill to a `Vec`. Steady-state single-waiter wakes never touch the
//! heap.

use crate::{WakeEvent, Waker};

struct WakeAction {
    waker: Waker,
    event: WakeEvent,
}

/// Stack-first list of wakes to deliver after releasing a primitive's lock.
pub struct WakeList {
    first: Option<WakeAction>,
    second: Option<WakeAction>,
    rest: Vec<WakeAction>,
}

impl Default for WakeList {
    fn default() -> Self {
        WakeList::new()
    }
}

impl WakeList {
    pub const fn new() -> WakeList {
        WakeList {
            first: None,
            second: None,
            rest: Vec::new(),
        }
    }

    pub fn push(&mut self, waker: Waker, event: WakeEvent) {
        let action = WakeAction { waker, event };
        if self.first.is_none() {
            self.first = Some(action);
        } else if self.second.is_none() {
            self.second = Some(action);
        } else {
            self.rest.push(action);
        }
    }

    /// Pushes a wake for select arm `case` with result `ok`.
    pub fn push_select(&mut self, waker: Waker, case: u32, ok: bool) {
        self.push(waker, WakeEvent::Select { case, ok });
    }

    pub fn is_empty(&self) -> bool {
        self.first.is_none()
    }

    /// Number of queued wakes (mostly useful for tests).
    pub fn len(&self) -> usize {
        self.first.is_some() as usize + self.second.is_some() as usize + self.rest.len()
    }

    /// Delivers every queued wake exactly once and consumes the list.
    pub fn run(self) {
        if let Some(action) = self.first {
            let _ = action.waker.wake(action.event);
        }
        if let Some(action) = self.second {
            let _ = action.waker.wake(action.event);
        }
        for action in self.rest {
            let _ = action.waker.wake(action.event);
        }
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

    #[test]
    fn delivers_inline_and_spilled_wakes() {
        let counter = Arc::new(CountWake(AtomicUsize::new(0)));
        let waker = || Waker::new(counter.clone());

        let mut list = WakeList::new();
        assert!(list.is_empty());
        assert_eq!(list.len(), 0);
        for i in 0..5u32 {
            list.push_select(waker(), i, true);
        }
        assert_eq!(list.len(), 5);
        list.run();
        assert_eq!(counter.0.load(Ordering::SeqCst), 5);
    }

    #[test]
    fn empty_list_is_a_noop() {
        let list = WakeList::new();
        assert!(list.is_empty());
        list.run();
    }
}
