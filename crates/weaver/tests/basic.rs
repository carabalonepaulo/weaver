use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use weaver::prelude::*;
use weaver::{Permit, select};

fn rt1() -> Runtime {
    Runtime::builder().worker_threads(1).build()
}

fn rt_n(n: usize) -> Runtime {
    Runtime::builder().worker_threads(n).build()
}

fn on1<R: Send + 'static>(f: impl FnOnce(&mut Context) -> R + Send + 'static) -> R {
    let rt = rt1();
    rt.block_on(f)
}

// ---------------------------------------------------------------------------
// spawn / join / sleep / yield
// ---------------------------------------------------------------------------

#[test]
fn spawn_join_returns_value() {
    let (a, b) = on1(|ctx: &mut Context| {
        let h = ctx.spawn(|ctx| {
            ctx.sleep(Duration::from_millis(5)).wait(ctx);
            42
        });
        let x = h.join().wait(ctx).unwrap();
        (x, ctx.spawn(|_ctx| "hi").join().wait(ctx).unwrap())
    });
    assert_eq!(a, 42);
    assert_eq!(b, "hi");
}

#[test]
fn task_panic_is_reported_by_join() {
    let rt = rt1();
    let err = rt.block_on(|ctx: &mut Context| {
        let h = ctx.spawn(|_ctx| -> i32 { panic!("boom") });
        h.join().wait(ctx).unwrap_err()
    });
    assert!(matches!(err, JoinError::Panicked(_)));

    // block_on propagates a panic from the root closure too.
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        rt.block_on(|_ctx: &mut Context| -> i32 { panic!("root boom") })
    }));
    assert!(panicked.is_err());
}

#[test]
fn yield_now_round_robin() {
    let log = Arc::new(StdMutex::new(Vec::<&'static str>::new()));
    let l = log.clone();
    let rt = rt1();
    rt.block_on(move |ctx: &mut Context| {
        let l1 = l.clone();
        let h1 = ctx.spawn(move |ctx| {
            for _ in 0..3 {
                l1.lock().unwrap().push("a");
                ctx.yield_now();
            }
        });
        let l2 = l.clone();
        let h2 = ctx.spawn(move |ctx| {
            for _ in 0..3 {
                l2.lock().unwrap().push("b");
                ctx.yield_now();
            }
        });
        h1.join().wait(ctx).unwrap();
        h2.join().wait(ctx).unwrap();
    });
    let log = log.lock().unwrap().clone();
    assert_eq!(log, vec!["a", "b", "a", "b", "a", "b"]);
}

#[test]
fn sleep_cancelled_on_runtime_shutdown_drops_timer_safely() {
    let done = Arc::new(AtomicBool::new(false));
    let d = done.clone();
    let rt = rt1();
    rt.spawn(move |ctx| {
        ctx.sleep(Duration::from_secs(3600)).wait(ctx);
        d.store(true, Ordering::SeqCst);
    });
    // Let the task park on the long timer, then shut the runtime down.
    rt.block_on(|ctx| ctx.sleep(Duration::from_millis(20)).wait(ctx));
    drop(rt);
    assert!(!done.load(Ordering::SeqCst));
}

// ---------------------------------------------------------------------------
// channel
// ---------------------------------------------------------------------------

#[test]
fn chan_basic_handoff_and_close() {
    on1(|ctx: &mut Context| {
        let (tx, rx) = unbounded::<i32>();
        let p = ctx.spawn(move |ctx| {
            for i in 0..3 {
                tx.send(i).wait(ctx).unwrap();
            }
            // tx dropped here -> channel closed after buffered values drain
        });
        let mut got = Vec::new();
        while let Some(v) = rx.recv().wait(ctx) {
            got.push(v);
        }
        assert_eq!(got, vec![0, 1, 2]);
        p.join().wait(ctx).unwrap();

        // send fails after close
        let (tx, rx) = unbounded::<i32>();
        let tx2 = tx.clone();
        tx.close();
        assert!(tx2.send(1).wait(ctx).is_err());
        assert_eq!(rx.recv().wait(ctx), None);
    });
}

#[test]
fn chan_direct_handoff_cannot_be_stolen() {
    on1(|ctx: &mut Context| {
        let (tx, rx) = unbounded::<i32>();
        let (tx_parked, rx_parked) = unbounded::<bool>();

        let consumer = ctx.spawn({
            let rx = rx.clone();
            move |ctx| {
                tx_parked.send(true).wait(ctx).unwrap();
                let v = rx.recv().wait(ctx).unwrap();
                assert_eq!(v, 1);
            }
        });

        // Wait until the consumer is parked on the channel.
        assert_eq!(rx_parked.recv().wait(ctx), Some(true));

        // A thief in the consumer's wake turn cannot steal the handoff: the
        // value goes straight into the consumer's cell, not the queue.
        let thief = ctx.spawn(move |ctx| {
            tx.send(1).wait(ctx).unwrap();
            assert!(rx.try_recv().is_none());
        });
        thief.join().wait(ctx).unwrap();
        consumer.join().wait(ctx).unwrap();
    });
}

#[test]
fn lockfree_chan_basic_handoff_and_close() {
    use weaver::sync::lockfree;
    on1(|ctx: &mut Context| {
        let (tx, rx) = lockfree::unbounded::<i32>();
        let (tx_parked, rx_parked) = unbounded::<bool>();
        let consumer = ctx.spawn({
            let rx = rx.clone();
            move |ctx: &mut Context| {
                tx_parked.send(true).wait(ctx).unwrap();
                let v = rx.recv().wait(ctx).unwrap();
                assert_eq!(v, 1);
            }
        });
        assert_eq!(rx_parked.recv().wait(ctx), Some(true));

        // Direct handoff is not stealable from the buffer.
        let thief = ctx.spawn({
            let tx = tx.clone();
            let rx = rx.clone();
            move |ctx: &mut Context| {
                tx.send(1).wait(ctx).unwrap();
                assert!(rx.try_recv().is_none());
            }
        });
        thief.join().wait(ctx).unwrap();
        consumer.join().wait(ctx).unwrap();

        tx.send(5).wait(ctx).unwrap();
        drop(tx);
        assert_eq!(rx.recv().wait(ctx), Some(5));
        assert_eq!(rx.recv().wait(ctx), None);
    });
}

// ---------------------------------------------------------------------------
// select!
// ---------------------------------------------------------------------------

#[test]
fn select_basic_chan_and_timeout() {
    let value = on1(|ctx: &mut Context| {
        let (tx, rx) = unbounded::<i32>();
        let p = ctx.spawn(move |ctx| {
            ctx.sleep(Duration::from_millis(5)).wait(ctx);
            tx.send(7).wait(ctx).unwrap();
        });
        let out = select!(ctx,
            v = rx.recv() => { v.expect("value") }
            _ = ctx.sleep(Duration::from_secs(5)) => { panic!("timeout fired instead") }
        );
        p.join().wait(ctx).unwrap();
        out
    });
    assert_eq!(value, 7);
}

#[test]
fn select_timeout_fires() {
    let hit = on1(|ctx: &mut Context| {
        let (tx, rx) = unbounded::<i32>();
        let out = select!(ctx,
            _v = rx.recv() => { "chan" }
            _ = ctx.sleep(Duration::from_millis(5)) => { "timeout" }
        );
        drop(tx);
        out
    });
    assert_eq!(hit, "timeout");
}

#[test]
fn select_cancel_beats_slow_chan() {
    let out = on1(|ctx: &mut Context| {
        let (tx, rx) = unbounded::<i32>();
        let token = CancelToken::new();
        ctx.spawn({
            let token = token.clone();
            move |ctx| {
                ctx.sleep(Duration::from_millis(10)).wait(ctx);
                token.cancel();
            }
        });
        let which = select!(ctx,
            _v = rx.recv() => { "chan" }
            _ = token.cancelled() => { "cancel" }
            _ = ctx.sleep(Duration::from_secs(5)) => { "timeout" }
        );
        drop(tx);
        which
    });
    assert_eq!(out, "cancel");
}

/// Port of Odin's `test_select_two_sends_one_turn`: both sends happen in the
/// same turn while the consumer is parked on {a, b}; the first delivery wins,
/// the loser's handoff is a phantom discarded when the branches drop.
#[test]
fn select_two_sends_one_turn() {
    on1(|ctx: &mut Context| {
        let (tx_a, rx_a) = unbounded::<i32>();
        let (tx_b, rx_b) = unbounded::<i32>();
        let (tx_c, rx_c) = unbounded::<i32>();
        let (tx_ready, rx_ready) = unbounded::<bool>();

        let consumer = ctx.spawn(move |ctx| {
            let mut x = 0;
            let mut y = 0;
            let i1 = select!(ctx,
                v = rx_a.recv() => { x = v.unwrap(); 0 }
                v = rx_b.recv() => { y = v.unwrap(); 1 }
            );
            assert_eq!(i1, 0);
            assert_eq!(x, 10);
            let _ = y;
            tx_ready.send(true).wait(ctx).unwrap();

            let z = select!(ctx,
                v = rx_c.recv() => { v.unwrap() }
            );
            assert_eq!(z, 42);
        });

        let producer = ctx.spawn(move |ctx| {
            tx_a.send(10).wait(ctx).unwrap();
            tx_b.send(20).wait(ctx).unwrap();
            assert_eq!(rx_ready.recv().wait(ctx), Some(true));
            tx_c.send(42).wait(ctx).unwrap();
        });

        consumer.join().wait(ctx).unwrap();
        producer.join().wait(ctx).unwrap();
    });
}

#[test]
fn select_send_op_on_bounded_chan() {
    on1(|ctx: &mut Context| {
        let (tx, rx) = bounded::<i32>(1);
        tx.send(1).wait(ctx).unwrap();

        // Buffer full: the second send parks a sender.
        let h = ctx.spawn({
            let tx = tx.clone();
            move |ctx| {
                tx.send(2).wait(ctx).unwrap();
            }
        });
        ctx.yield_now();

        // Send (3) is not ready (full, no receiver parked); recv wins, pulls
        // the parked sender's value into the buffer and wakes it. The losing
        // send operation is dropped along with its value.
        let which = select!(ctx,
            _ = tx.send(3) => { "send" }
            v = rx.recv() => { assert_eq!(v, Some(1)); "recv" }
        );
        assert_eq!(which, "recv");

        h.join().wait(ctx).unwrap();
        assert_eq!(rx.recv().wait(ctx), Some(2));
        tx.send(4).wait(ctx).unwrap();
        assert_eq!(rx.recv().wait(ctx), Some(4));
    });
}

#[test]
fn select_lock_op_and_join_op() {
    on1(|ctx: &mut Context| {
        let m = Arc::new(Mutex::new(10i32));
        let g = m.lock().wait(ctx);
        let h = ctx.spawn({
            let m = m.clone();
            move |ctx| {
                let mut g = m.lock().wait(ctx);
                *g += 1;
            }
        });
        ctx.yield_now();

        // The mutex is held, so the lock arm cannot win: sleep fires.
        let timed_out = select!(ctx,
            g2 = m.lock() => { let _ = g2; false }
            _ = ctx.sleep(Duration::from_millis(5)) => { true }
        );
        assert!(timed_out);
        drop(g);
        h.join().wait(ctx).unwrap();
        assert_eq!(*m.lock().wait(ctx), 11);

        // A finished task's join is immediately ready as a select arm.
        let h2 = ctx.spawn(|_ctx| 7);
        ctx.yield_now();
        let v = select!(ctx,
            r = h2.join() => { r.unwrap() }
            _ = ctx.sleep(Duration::from_secs(5)) => { panic!("timeout") }
        );
        assert_eq!(v, 7);
    });
}

// ---------------------------------------------------------------------------
// oneshot / signal / wait group / cancel
// ---------------------------------------------------------------------------

#[test]
fn oneshot_send_recv_and_closed() {
    on1(|ctx: &mut Context| {
        let (tx, rx) = oneshot::<i32>();
        let h = ctx.spawn(move |ctx| {
            ctx.yield_now();
            tx.send(123).unwrap();
        });
        assert_eq!(rx.recv().wait(ctx), Ok(123));
        // one-shot: taking twice is closed
        assert_eq!(rx.recv().wait(ctx), Err(Closed));
        h.join().wait(ctx).unwrap();

        let (tx, rx) = oneshot::<i32>();
        drop(tx);
        assert_eq!(rx.recv().wait(ctx), Err(Closed));
    });
}

#[test]
fn oneshot_select_branch() {
    on1(|ctx: &mut Context| {
        let (tx, rx) = oneshot::<i32>();
        let h = ctx.spawn(move |ctx| {
            ctx.sleep(Duration::from_millis(5)).wait(ctx);
            tx.send(5).unwrap();
        });
        let v = select!(ctx,
            r = rx.recv() => { r.expect("value") }
        );
        assert_eq!(v, 5);
        h.join().wait(ctx).unwrap();
    });
}

#[test]
fn signal_emit_wakes_all_waiters_and_close_reports_false() {
    on1(|ctx: &mut Context| {
        let sig = Signal::new();
        let (tx_parked, rx_parked) = unbounded::<()>();
        let w1 = ctx.spawn({
            let sig = sig.clone();
            let tx = tx_parked.clone();
            move |ctx| {
                tx.send(()).wait(ctx).unwrap();
                sig.wait().wait(ctx)
            }
        });
        let w2 = ctx.spawn({
            let sig = sig.clone();
            let tx = tx_parked.clone();
            move |ctx| {
                tx.send(()).wait(ctx).unwrap();
                sig.wait().wait(ctx)
            }
        });
        drop(tx_parked);
        assert_eq!(rx_parked.recv().wait(ctx), Some(()));
        assert_eq!(rx_parked.recv().wait(ctx), Some(()));

        // Emit before parking was dropped? Both are parked now.
        sig.emit();
        assert!(w1.join().wait(ctx).unwrap());
        assert!(w2.join().wait(ctx).unwrap());

        // Wait on closed signal returns false immediately.
        let sig2 = Signal::new();
        sig2.close();
        assert!(!sig2.wait().wait(ctx));
    });
}

#[test]
fn signal_lockfree_waiter_churn_and_compaction() {
    on1(|ctx: &mut Context| {
        let sig = Signal::new();
        // Each select parks on the signal and drops its waiter (tombstone)
        // when the timeout arm wins; periodic compaction must reclaim them.
        for _ in 0..4 {
            let _ = select!(ctx,
                _ = sig.wait() => { "signal" }
                _ = ctx.sleep(Duration::from_millis(1)) => { "timeout" }
            );
        }
        // The signal still works after the churn.
        let (tx_ready, rx_ready) = unbounded::<()>();
        let w = ctx.spawn({
            let sig = sig.clone();
            move |ctx: &mut Context| {
                tx_ready.send(()).wait(ctx).unwrap();
                sig.wait().wait(ctx)
            }
        });
        rx_ready.recv().wait(ctx);
        sig.emit();
        assert!(w.join().wait(ctx).unwrap());
    });
}

#[test]
fn wait_group_parks_until_done() {
    on1(|ctx: &mut Context| {
        let wg = WaitGroup::new();
        wg.add(1);
        let flag = Arc::new(AtomicBool::new(false));
        let f = flag.clone();
        let w = ctx.spawn({
            let wg = wg.clone();
            move |ctx| {
                ctx.yield_now();
                f.store(true, Ordering::SeqCst);
                wg.done();
            }
        });
        wg.wait().wait(ctx);
        assert!(flag.load(Ordering::SeqCst));
        w.join().wait(ctx).unwrap();
        // zero count returns immediately
        wg.wait().wait(ctx);
    });
}

#[test]
fn cancel_token_wait_after_cancel_and_clones_share_state() {
    on1(|ctx: &mut Context| {
        let token = CancelToken::new();
        let t2 = token.clone();
        assert!(!t2.is_cancelled());
        token.cancel();
        assert!(t2.is_cancelled());
        // wait after cancel returns immediately
        t2.cancelled().wait(ctx);
        // double cancel is idempotent
        token.cancel();

        // waiting task woken by cancel
        let t3 = CancelToken::new();
        let t3c = t3.clone();
        let w = ctx.spawn(move |ctx| {
            t3c.cancelled().wait(ctx);
            "cancelled"
        });
        ctx.yield_now();
        t3.cancel();
        assert_eq!(w.join().wait(ctx).unwrap(), "cancelled");
    });
}

// ---------------------------------------------------------------------------
// semaphore
// ---------------------------------------------------------------------------

#[test]
fn semaphore_fifo_and_permit_drop() {
    let order = Arc::new(StdMutex::new(Vec::<i32>::new()));
    let o = order.clone();
    on1(move |ctx: &mut Context| {
        let sem = Semaphore::new(1);
        let permit = sem.try_acquire().unwrap();

        let o1 = o.clone();
        let s1 = sem.clone();
        let w1 = ctx.spawn(move |ctx| {
            let _p = s1.acquire().wait(ctx);
            o1.lock().unwrap().push(1);
        });
        let o2 = o.clone();
        let s2 = sem.clone();
        let w2 = ctx.spawn(move |ctx| {
            let _p = s2.acquire().wait(ctx);
            o2.lock().unwrap().push(2);
        });

        ctx.yield_now(); // both workers park on the semaphore
        assert!(sem.try_acquire().is_none());
        drop(permit); // grants w1 directly; a thief cannot steal it
        assert!(sem.try_acquire().is_none());

        w1.join().wait(ctx).unwrap();
        w2.join().wait(ctx).unwrap();
    });
    assert_eq!(*order.lock().unwrap(), vec![1, 2]);
}

#[test]
fn semaphore_acquire_branch_cancel() {
    on1(|ctx: &mut Context| {
        let sem = Semaphore::new(1);
        let _held = sem.try_acquire().unwrap();
        let token = CancelToken::new();
        let t = token.clone();
        let s = sem.clone();
        let w = ctx.spawn(move |ctx| {
            let which = select!(ctx,
                p = s.acquire() => { let _p: Permit<'_> = p; "acquired" }
                _ = t.cancelled() => { "cancelled" }
            );
            which
        });
        ctx.yield_now();
        token.cancel();
        assert_eq!(w.join().wait(ctx).unwrap(), "cancelled");
    });
}

// ---------------------------------------------------------------------------
// broadcaster
// ---------------------------------------------------------------------------

#[test]
fn broadcaster_lag_fanout_and_late_join() {
    on1(|ctx: &mut Context| {
        let bc = Broadcaster::<i32>::new(2);
        let rx1 = bc.subscribe();
        bc.send(100);
        bc.send(200);
        bc.send(300);
        bc.send(400);
        assert_eq!(rx1.try_recv().unwrap(), Some((300, 2)));
        assert_eq!(rx1.try_recv().unwrap(), Some((400, 0)));

        // late join starts at the current position
        let rx2 = bc.subscribe();
        bc.send(500);
        assert_eq!(rx2.try_recv().unwrap(), Some((500, 0)));

        // blocking receive through select
        let rx3 = bc.subscribe();
        let s = ctx.spawn(move |ctx| {
            let (v, missed) = select!(ctx,
                r = rx3.recv() => { r.expect("value") }
            );
            (v, missed)
        });
        ctx.yield_now();
        bc.send(600);
        assert_eq!(s.join().wait(ctx).unwrap(), (600, 0));

        // dropping the last broadcaster closes subscriptions
        drop(rx1);
        let rx4 = bc.subscribe();
        drop(bc);
        assert_eq!(rx4.try_recv(), Err(Closed));
    });
}

// ---------------------------------------------------------------------------
// mutex
// ---------------------------------------------------------------------------

#[test]
fn mutex_blocks_and_hands_off_fifo() {
    let order = Arc::new(StdMutex::new(Vec::<i32>::new()));
    let o = order.clone();
    on1(move |ctx: &mut Context| {
        let m = Arc::new(Mutex::new(0i32));
        let g = m.lock().wait(ctx);
        let o1 = o.clone();
        let m1 = m.clone();
        let w1 = ctx.spawn(move |ctx| {
            let mut g = m1.lock().wait(ctx);
            *g += 1;
            o1.lock().unwrap().push(1);
            let v = *g;
            drop(g);
            v
        });
        let o2 = o.clone();
        let m2 = m.clone();
        let w2 = ctx.spawn(move |ctx| {
            let mut g = m2.lock().wait(ctx);
            *g += 10;
            o2.lock().unwrap().push(2);
            drop(g);
        });

        ctx.yield_now(); // both workers park on the mutex
        assert!(m.try_lock().is_none());
        drop(g); // hands to w1 (FIFO)

        w2.join().wait(ctx).unwrap();
        let v = w1.join().wait(ctx).unwrap();
        assert_eq!(v, 1); // w1 got the first handoff
        assert_eq!(*m.try_lock().unwrap(), 11);
    });
    assert_eq!(*order.lock().unwrap(), vec![1, 2]);
}

// ---------------------------------------------------------------------------
// multi-worker smoke
// ---------------------------------------------------------------------------

#[test]
fn multi_worker_many_tasks() {
    for workers in [2usize, 4] {
        let rt = rt_n(workers);
        let total = rt.block_on(|ctx: &mut Context| {
            let wg = WaitGroup::new();
            const N: usize = 200;
            wg.add(N);
            let counter = Arc::new(AtomicUsize::new(0));
            for _ in 0..N {
                let wg = wg.clone();
                let c = counter.clone();
                ctx.spawn(move |ctx| {
                    ctx.yield_now();
                    c.fetch_add(1, Ordering::Relaxed);
                    wg.done();
                });
            }
            wg.wait().wait(ctx);
            counter.load(Ordering::SeqCst)
        });
        assert_eq!(total, 200);
    }
}

#[test]
fn multi_worker_mutex_counter() {
    let rt = rt_n(4);
    let total = rt.block_on(|ctx: &mut Context| {
        let m = Arc::new(Mutex::new(0usize));
        let wg = WaitGroup::new();
        wg.add(80);
        for _ in 0..80 {
            let wg = wg.clone();
            let m = m.clone();
            ctx.spawn(move |ctx| {
                for _ in 0..100 {
                    {
                        let mut g = m.lock().wait(ctx);
                        *g += 1;
                    }
                    ctx.yield_now();
                }
                wg.done();
            });
        }
        wg.wait().wait(ctx);
        // Tasks may still be returning (dropping their Arc clones), so read
        // through the lock instead of try_unwrap.
        let total = *m.lock().wait(ctx);
        total
    });
    assert_eq!(total, 8000);
}

#[test]
fn multi_worker_chan_ping_pong() {
    let rt = rt_n(4);
    let rounds = rt.block_on(|ctx: &mut Context| {
        let (tx, rx) = bounded::<i32>(1);
        let (ready_tx, ready_rx) = unbounded::<()>();
        let h = ctx.spawn(move |ctx| {
            ready_tx.send(()).wait(ctx).unwrap();
            for i in 0..2000 {
                // bounded capacity 1: every other send parks until the
                // receiver takes a value.
                tx.send(i).wait(ctx).unwrap();
            }
        });
        ready_rx.recv().wait(ctx);
        let mut n = 0;
        while rx.recv().wait(ctx).is_some() {
            n += 1;
        }
        h.join().wait(ctx).unwrap();
        n
    });
    assert_eq!(rounds, 2000);
}

// ---------------------------------------------------------------------------
// spawn_local (pinned, non-Send tasks)
// ---------------------------------------------------------------------------

#[test]
fn spawn_local_runs_non_send_closure() {
    on1(|ctx: &mut Context| {
        let value = std::rc::Rc::new(std::cell::Cell::new(0i32));
        let v = value.clone();
        let h = ctx.spawn_local(move |ctx: &mut Context| {
            let rc = v.clone(); // Rc: !Send, only allowed in spawn_local
            ctx.yield_now();
            rc.set(rc.get() + 41);
            rc.get() + 1
        });
        assert_eq!(h.join().wait(ctx).unwrap(), 42);
        assert_eq!(value.get(), 41);
    });
}

#[test]
fn spawn_local_is_pinned_across_remote_wakes_and_timers() {
    let rt = rt_n(4);
    rt.block_on(|ctx: &mut Context| {
        for i in 0..40 {
            let (tx, rx) = unbounded::<i32>();
            let h = ctx.spawn_local(move |ctx: &mut Context| {
                let me = std::thread::current().id();
                let v = rx.recv().wait(ctx).unwrap();
                assert_eq!(std::thread::current().id(), me);
                ctx.sleep(Duration::from_millis(1)).wait(ctx);
                assert_eq!(std::thread::current().id(), me);
                ctx.yield_now();
                assert_eq!(std::thread::current().id(), me);
                v + 1
            });
            // Migratable sender: stolen by another worker while main parks.
            let s = ctx.spawn(move |ctx: &mut Context| {
                ctx.yield_now();
                tx.send(i + 41).wait(ctx).unwrap();
            });
            assert_eq!(h.join().wait(ctx).unwrap(), i + 42);
            s.join().wait(ctx).unwrap();
        }
    });
}

#[test]
fn spawn_local_can_be_cancelled() {
    on1(|ctx: &mut Context| {
        let dropped = Arc::new(AtomicUsize::new(0));
        let d = DropCounter(dropped.clone());
        let h = ctx.spawn_local(move |ctx: &mut Context| {
            let _d = d;
            ctx.sleep(Duration::from_secs(3600)).wait(ctx);
        });
        ctx.sleep(Duration::from_millis(10)).wait(ctx);
        h.cancel();
        assert!(matches!(h.join().wait(ctx), Err(JoinError::Cancelled)));
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
    });
}

// ---------------------------------------------------------------------------
// structured scopes + join helpers (phase 3)
// ---------------------------------------------------------------------------

#[test]
fn scope_spawn_borrows_local_data() {
    on1(|ctx: &mut Context| {
        let data = vec![1, 2, 3, 4];
        let total = ctx.scope(|s, ctx| {
            let a = s.spawn(|_ctx: &mut Context| data.iter().sum::<i32>());
            let b = s.spawn(|_ctx: &mut Context| data.iter().map(|x| x * 2).sum::<i32>());
            a.join().wait(ctx).unwrap() + b.join().wait(ctx).unwrap()
        });
        assert_eq!(total, 30);
    });
}

#[test]
fn scope_waits_for_detached_children() {
    on1(|ctx: &mut Context| {
        let done = Arc::new(AtomicUsize::new(0));
        ctx.scope(|s, _ctx: &mut Context| {
            let d1 = done.clone();
            drop(s.spawn(move |ctx: &mut Context| {
                ctx.sleep(Duration::from_millis(10)).wait(ctx);
                d1.fetch_add(1, Ordering::SeqCst);
            }));
            let d2 = done.clone();
            drop(s.spawn(move |ctx: &mut Context| {
                ctx.sleep(Duration::from_millis(5)).wait(ctx);
                d2.fetch_add(1, Ordering::SeqCst);
            }));
        });
        assert_eq!(done.load(Ordering::SeqCst), 2);
    });
}

#[test]
fn scope_cancel_cancels_children_and_runs_drops() {
    on1(|ctx: &mut Context| {
        let dropped = Arc::new(AtomicUsize::new(0));
        ctx.scope(|s, ctx| {
            let d = DropCounter(dropped.clone());
            let h = s.spawn(move |ctx: &mut Context| {
                let _d = d;
                ctx.sleep(Duration::from_secs(3600)).wait(ctx);
            });
            ctx.sleep(Duration::from_millis(10)).wait(ctx);
            s.cancel();
            let res = h.join().wait(ctx);
            assert!(matches!(res, Err(JoinError::Cancelled)));
        });
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn scope_panic_cancels_children_and_resumes_panic() {
    let dropped = Arc::new(AtomicUsize::new(0));
    let rt = rt1();
    let d = DropCounter(dropped.clone());
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = rt.block_on(move |ctx: &mut Context| {
            let d = d;
            let _: () = ctx.scope(move |s, _ctx| {
                s.spawn(move |ctx: &mut Context| {
                    let _d = d;
                    ctx.sleep(Duration::from_secs(3600)).wait(ctx);
                });
                panic!("scope boom");
            });
        });
    }));
    assert!(panicked.is_err());
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
}

#[test]
fn parent_cancel_while_in_scope_drains_children_first() {
    let log = Arc::new(StdMutex::new(Vec::<&'static str>::new()));
    let log_main = log.clone();
    on1(move |ctx: &mut Context| {
        let log_target = log_main.clone();
        let target = ctx.spawn(move |ctx: &mut Context| {
            let _parent_guard = LogDrop {
                log: log_target.clone(),
                msg: "parent-drop",
            };
            let data = String::from("borrowed-data");
            let _ = ctx.scope(|s, ctx| {
                let child_guard = LogDrop {
                    log: log_target.clone(),
                    msg: "child-drop",
                };
                let data_ref = &data;
                s.spawn(move |ctx: &mut Context| {
                    let _cg = child_guard;
                    ctx.sleep(Duration::from_secs(3600)).wait(ctx);
                    assert_eq!(data_ref.len(), 13);
                });
                ctx.sleep(Duration::from_millis(10)).wait(ctx);
                ctx.sleep(Duration::from_secs(3600)).wait(ctx);
            });
        });
        ctx.sleep(Duration::from_millis(30)).wait(ctx);
        target.cancel();
        let res = target.join().wait(ctx);
        assert!(matches!(res, Err(JoinError::Cancelled)));
    });
    assert_eq!(*log.lock().unwrap(), vec!["child-drop", "parent-drop"]);
}

#[test]
fn user_token_can_be_passed_explicitly_to_detached_task() {
    on1(|ctx: &mut Context| {
        let token = CancelToken::new();
        let child_token = token.clone();
        let h = ctx.scope(|s, ctx| {
            // Cooperative cancellation is user-owned and explicit: the
            // detached task observes it only because it was handed the token.
            let h = ctx.spawn(move |ctx: &mut Context| {
                select!(ctx,
                    _ = child_token.cancelled() => { "detached-cancelled" }
                )
            });
            s.cancel();
            token.cancel();
            h
        });
        assert_eq!(h.join().wait(ctx).unwrap(), "detached-cancelled");
    });
}

#[test]
fn scope_exit_does_not_cancel_detached_task_without_token() {
    on1(|ctx: &mut Context| {
        let h = ctx.scope(|_s, ctx| {
            ctx.spawn(|ctx: &mut Context| {
                ctx.sleep(Duration::from_millis(10)).wait(ctx);
                "ran-to-completion"
            })
        });
        assert_eq!(h.join().wait(ctx).unwrap(), "ran-to-completion");
    });
}

#[test]
fn nested_scopes_borrow_and_join() {
    on1(|ctx: &mut Context| {
        let outer = vec![1, 2, 3];
        let total = ctx.scope(|s_outer, ctx| {
            let inner = 10;
            s_outer.spawn(move |_ctx: &mut Context| inner);
            ctx.scope(|s_inner, ctx| {
                let a = s_inner.spawn(|ctx: &mut Context| {
                    ctx.yield_now();
                    inner + outer.iter().sum::<i32>()
                });
                a.join().wait(ctx).unwrap()
            })
        });
        assert_eq!(total, 16);
    });
}

#[test]
fn scope_multi_worker_borrowed_children() {
    let rt = rt_n(4);
    let total = rt.block_on(|ctx: &mut Context| {
        let data: Vec<i32> = (0..100).collect();
        ctx.scope(|s, ctx| {
            let handles: Vec<_> = (0..20)
                .map(|k| {
                    let d = &data;
                    s.spawn(move |ctx: &mut Context| {
                        ctx.yield_now();
                        d.iter().skip(k * 5).take(5).sum::<i32>()
                    })
                })
                .collect();
            let mut sum = 0;
            for h in handles {
                sum += h.join().wait(ctx).unwrap();
            }
            sum
        })
    });
    assert_eq!(total, (0..100).sum::<i32>());
}

#[test]
fn join_many_and_join_any() {
    on1(|ctx: &mut Context| {
        let handles: Vec<_> = (0..4i64)
            .map(|i| {
                ctx.spawn(move |ctx: &mut Context| {
                    ctx.sleep(Duration::from_millis(5 * (4 - i) as u64)).wait(ctx);
                    i * 10
                })
            })
            .collect();
        let results = join_many(ctx, handles);
        let values: Vec<i64> = results.into_iter().map(|r| r.unwrap()).collect();
        assert_eq!(values, vec![0, 10, 20, 30]);

        let mut handles: Vec<_> = (0..4i64)
            .map(|i| {
                ctx.spawn(move |ctx: &mut Context| {
                    ctx.sleep(Duration::from_millis(5 + i as u64 * 5)).wait(ctx);
                    i
                })
            })
            .collect();
        let (idx, res) = join_any(ctx, &mut handles).unwrap();
        assert_eq!((idx, res.unwrap()), (0, 0));
        assert_eq!(handles.len(), 3);
        let mut rest: Vec<i64> = join_many(ctx, handles)
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        rest.sort();
        assert_eq!(rest, vec![1, 2, 3]);

        let mut empty: Vec<JoinHandle<i64>> = Vec::new();
        assert!(join_any(ctx, &mut empty).is_none());
    });
}

// ---------------------------------------------------------------------------
// forced cancellation on runtime shutdown
// ---------------------------------------------------------------------------

struct LogDrop {
    log: Arc<StdMutex<Vec<&'static str>>>,
    msg: &'static str,
}

impl Drop for LogDrop {
    fn drop(&mut self) {
        self.log.lock().unwrap().push(self.msg);
    }
}

struct DropCounter(Arc<AtomicUsize>);
impl Drop for DropCounter {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn runtime_shutdown_cancels_parked_tasks_and_runs_drops() {
    let dropped = Arc::new(AtomicUsize::new(0));
    let rt = rt1();
    {
        let d = DropCounter(dropped.clone());
        rt.spawn(move |ctx| {
            let _d = d;
            let (_tx, rx) = unbounded::<()>();
            // Never woken by anyone except cancellation.
            let _ = rx.recv().wait(ctx);
        });
    }
    // Give the worker time to run the task and park it.
    rt.block_on(|ctx| ctx.sleep(Duration::from_millis(20)).wait(ctx));
    assert_eq!(dropped.load(Ordering::SeqCst), 0);
    drop(rt);
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
}

#[test]
fn runtime_shutdown_cancels_tasks_parked_on_mutex_and_sleep() {
    let dropped = Arc::new(AtomicUsize::new(0));
    let rt = rt1();
    let m = Arc::new(Mutex::new(0i32));

    // Holder: takes the mutex and sleeps forever (forced-unwound on shutdown
    // -> its MutexGuard is dropped, which hands the mutex to the waiter).
    {
        let d = DropCounter(dropped.clone());
        let m = m.clone();
        rt.spawn(move |ctx| {
            let _d = d;
            let _g = m.lock().wait(ctx);
            ctx.sleep(Duration::from_secs(3600)).wait(ctx);
        });
    }
    // Waiter: parks on the mutex.
    {
        let d = DropCounter(dropped.clone());
        let m = m.clone();
        rt.spawn(move |ctx| {
            let _d = d;
            let _g = m.lock().wait(ctx);
        });
    }

    // Let both tasks run and park, then return from block_on and drop the
    // runtime.
    rt.block_on(|ctx| ctx.sleep(Duration::from_millis(30)).wait(ctx));
    assert_eq!(dropped.load(Ordering::SeqCst), 0);
    drop(rt);
    assert_eq!(dropped.load(Ordering::SeqCst), 2);
}
