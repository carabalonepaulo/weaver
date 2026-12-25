use std::time::{Duration, Instant};

use weaver::io::Ticker;
use weaver::prelude::*;

#[test]
fn ticker_ticks_on_schedule() {
    let rt = Runtime::builder().worker_threads(1).build();
    rt.block_on(|ctx: &mut Context| {
        let period = Duration::from_millis(10);
        let mut ticker = Ticker::new(period);
        assert_eq!(ticker.period(), period);

        let start = Instant::now();
        for _ in 0..3 {
            ticker.tick(ctx);
        }
        let elapsed = start.elapsed();
        // Three ticks: first at ~10ms, third at ~30ms (allow slack for timers).
        assert!(
            elapsed >= Duration::from_millis(25),
            "elapsed too short: {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_millis(500),
            "elapsed too long: {elapsed:?}"
        );

        ticker.reset();
        let before = Instant::now();
        ticker.tick(ctx);
        assert!(before.elapsed() >= Duration::from_millis(8));
    });
}

#[test]
fn ticker_loop_cancellable() {
    let rt = Runtime::builder().worker_threads(1).build();
    rt.block_on(|ctx: &mut Context| {
        let worker = ctx.spawn(|ctx: &mut Context| {
            let mut ticker = Ticker::new(Duration::from_millis(5));
            loop {
                ticker.tick(ctx);
            }
        });
        ctx.sleep(Duration::from_millis(18)).wait(ctx);
        worker.cancel();
        assert!(matches!(
            worker.join().wait(ctx),
            Err(JoinError::Cancelled)
        ));
    });
}
