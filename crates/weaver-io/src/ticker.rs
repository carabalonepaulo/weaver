//! Repeating timer helper built on the runtime's `ctx.sleep`.

use std::time::{Duration, Instant};

use weaver_runtime::Context;
use weaver_sync_core::Operation;

/// Repeating timer with a fixed schedule (no drift from callback time).
///
/// `tick(ctx)` blocks until the next deadline, then advances the schedule by
/// `period`. Missed periods (the task was delayed) are skipped rather than
/// fired in a burst. Cancellation works like any other blocking call through
/// forced unwind; wrap the loop in a task and cancel it, or race the body
/// against `ctx.sleep`/other operations with `select!`.
pub struct Ticker {
    period: Duration,
    next: Option<Instant>,
}

impl Ticker {
    pub fn new(period: Duration) -> Ticker {
        assert!(
            !period.is_zero(),
            "weaver: Ticker period must be non-zero"
        );
        Ticker {
            period,
            next: None,
        }
    }

    pub fn period(&self) -> Duration {
        self.period
    }

    /// Restarts the schedule: the next `tick` waits a full `period` from now.
    pub fn reset(&mut self) {
        self.next = None;
    }

    /// Waits for the next tick.
    pub fn tick(&mut self, ctx: &mut Context) {
        let now = Instant::now();
        let deadline = match self.next {
            Some(t) => t,
            None => now + self.period,
        };
        if deadline > now {
            ctx.sleep(deadline - now).wait(ctx);
        }

        let now = Instant::now();
        let mut next = deadline + self.period;
        if next <= now {
            // Fell behind: skip missed periods instead of bursting.
            let behind = now - next;
            let period_nanos = self.period.as_nanos().max(1);
            let skip = (behind.as_nanos() / period_nanos + 1).min(u32::MAX as u128) as u32;
            next = next
                .checked_add(self.period.saturating_mul(skip))
                .unwrap_or(now + self.period);
        }
        self.next = Some(next);
    }
}

impl std::fmt::Debug for Ticker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ticker")
            .field("period", &self.period)
            .field("next", &self.next)
            .finish()
    }
}
