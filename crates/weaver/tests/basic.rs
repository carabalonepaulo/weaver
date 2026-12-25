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

fn on1<R: Send + 'static>(f: impl FnOnce() -> R + Send + 'static) -> R {
    let rt = rt1();
    rt.block_on(f)
}

// ---------------------------------------------------------------------------
// spawn / join / sleep / yield
// ---------------------------------------------------------------------------

#[test]
fn spawn_join_returns_value() {
    let (a, b) = on1(|| {
        let h = spawn(|| {
            sleep(Duration::from_millis(5)).wait();
            42
        });
        let x = h.join().wait().unwrap();
        (x, spawn(|| "hi").join().wait().unwrap())
    });
    assert_eq!(a, 42);
    assert_eq!(b, "hi");
}

#[test]
fn task_panic_is_reported_by_join() {
    let rt = rt1();
    let err = rt.block_on(|| {
        let h = spawn(|| -> i32 { panic!("boom") });
        h.join().wait().unwrap_err()
    });
    assert!(matches!(err, JoinError::Panicked(_)));

    // block_on propagates a panic from the root closure too.
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        rt.block_on(|| -> i32 { panic!("root boom") })
    }));
    assert!(panicked.is_err());
}

#[test]
fn yield_now_round_robin() {
    let log = Arc::new(StdMutex::new(Vec::<&'static str>::new()));
    let l = log.clone();
    let rt = rt1();
    rt.block_on(move || {
        let l1 = l.clone();
        let h1 = spawn(move || {
            for _ in 0..3 {
                l1.lock().unwrap().push("a");
                yield_now();
            }
        });
        let l2 = l.clone();
        let h2 = spawn(move || {
            for _ in 0..3 {
                l2.lock().unwrap().push("b");
                yield_now();
            }
        });
        h1.join().wait().unwrap();
        h2.join().wait().unwrap();
    });
    let log = log.lock().unwrap().clone();
    assert_eq!(log, vec!["a", "b", "a", "b", "a", "b"]);
}

#[test]
fn sleep_cancelled_on_runtime_shutdown_drops_timer_safely() {
    let done = Arc::new(AtomicBool::new(false));
    let d = done.clone();
    let rt = rt1();
    rt.spawn(move || {
        sleep(Duration::from_secs(3600)).wait();
        d.store(true, Ordering::SeqCst);
    });
    // Let the task park on the long timer, then shut the runtime down.
    rt.block_on(|| sleep(Duration::from_millis(20)).wait());
    drop(rt);
    assert!(!done.load(Ordering::SeqCst));
}

// ---------------------------------------------------------------------------
// channel
// ---------------------------------------------------------------------------

#[test]
fn chan_basic_handoff_and_close() {
    on1(|| {
        let (tx, rx) = unbounded::<i32>();
        let p = spawn(move || {
            for i in 0..3 {
                tx.send(i).wait().unwrap();
            }
            // tx dropped here -> channel closed after buffered values drain
        });
        let mut got = Vec::new();
        while let Some(v) = rx.recv().wait() {
            got.push(v);
        }
        assert_eq!(got, vec![0, 1, 2]);
        p.join().wait().unwrap();

        // send fails after close
        let (tx, rx) = unbounded::<i32>();
        let tx2 = tx.clone();
        tx.close();
        assert!(tx2.send(1).wait().is_err());
        assert_eq!(rx.recv().wait(), None);
    });
}

#[test]
fn chan_direct_handoff_cannot_be_stolen() {
    on1(|| {
        let (tx, rx) = unbounded::<i32>();
        let (tx_parked, rx_parked) = unbounded::<bool>();

        let consumer = spawn({
            let rx = rx.clone();
            move || {
                tx_parked.send(true).wait().unwrap();
                let v = rx.recv().wait().unwrap();
                assert_eq!(v, 1);
            }
        });

        // Wait until the consumer is parked on the channel.
        assert_eq!(rx_parked.recv().wait(), Some(true));

        // A thief in the consumer's wake turn cannot steal the handoff: the
        // value goes straight into the consumer's cell, not the queue.
        let thief = spawn(move || {
            tx.send(1).wait().unwrap();
            assert!(rx.try_recv().is_none());
        });
        thief.join().wait().unwrap();
        consumer.join().wait().unwrap();
    });
}

#[test]
fn lockfree_chan_basic_handoff_and_close() {
    use weaver::sync::lockfree;
    on1(|| {
        let (tx, rx) = lockfree::unbounded::<i32>();
        let (tx_parked, rx_parked) = unbounded::<bool>();
        let consumer = spawn({
            let rx = rx.clone();
            move || {
                tx_parked.send(true).wait().unwrap();
                let v = rx.recv().wait().unwrap();
                assert_eq!(v, 1);
            }
        });
        assert_eq!(rx_parked.recv().wait(), Some(true));

        // Direct handoff is not stealable from the buffer.
        let thief = spawn({
            let tx = tx.clone();
            let rx = rx.clone();
            move || {
                tx.send(1).wait().unwrap();
                assert!(rx.try_recv().is_none());
            }
        });
        thief.join().wait().unwrap();
        consumer.join().wait().unwrap();

        tx.send(5).wait().unwrap();
        drop(tx);
        assert_eq!(rx.recv().wait(), Some(5));
        assert_eq!(rx.recv().wait(), None);
    });
}

// ---------------------------------------------------------------------------
// select!
// ---------------------------------------------------------------------------

#[test]
fn select_basic_chan_and_timeout() {
    let value = on1(|| {
        let (tx, rx) = unbounded::<i32>();
        let p = spawn(move || {
            sleep(Duration::from_millis(5)).wait();
            tx.send(7).wait().unwrap();
        });
        let out = select! {v = rx.recv() => { v.expect("value") }
                    _ = sleep(Duration::from_secs(5)) => { panic!("timeout fired instead") }
        };
        p.join().wait().unwrap();
        out
    });
    assert_eq!(value, 7);
}

#[test]
fn select_timeout_fires() {
    let hit = on1(|| {
        let (tx, rx) = unbounded::<i32>();
        let out = select! {_v = rx.recv() => { "chan" }
                    _ = sleep(Duration::from_millis(5)) => { "timeout" }
        };
        drop(tx);
        out
    });
    assert_eq!(hit, "timeout");
}

#[test]
fn select_cancel_beats_slow_chan() {
    let out = on1(|| {
        let (tx, rx) = unbounded::<i32>();
        let token = CancelToken::new();
        spawn({
            let token = token.clone();
            move || {
                sleep(Duration::from_millis(10)).wait();
                token.cancel();
            }
        });
        let which = select! {_v = rx.recv() => { "chan" }
                    _ = token.cancelled() => { "cancel" }
                    _ = sleep(Duration::from_secs(5)) => { "timeout" }
        };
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
    on1(|| {
        let (tx_a, rx_a) = unbounded::<i32>();
        let (tx_b, rx_b) = unbounded::<i32>();
        let (tx_c, rx_c) = unbounded::<i32>();
        let (tx_ready, rx_ready) = unbounded::<bool>();

        let consumer = spawn(move || {
            let mut x = 0;
            let mut y = 0;
            let i1 = select! {v = rx_a.recv() => { x = v.unwrap(); 0 }
                            v = rx_b.recv() => { y = v.unwrap(); 1 }
            };
            assert_eq!(i1, 0);
            assert_eq!(x, 10);
            let _ = y;
            tx_ready.send(true).wait().unwrap();

            let z = select! {v = rx_c.recv() => { v.unwrap() }
            };
            assert_eq!(z, 42);
        });

        let producer = spawn(move || {
            tx_a.send(10).wait().unwrap();
            tx_b.send(20).wait().unwrap();
            assert_eq!(rx_ready.recv().wait(), Some(true));
            tx_c.send(42).wait().unwrap();
        });

        consumer.join().wait().unwrap();
        producer.join().wait().unwrap();
    });
}

#[test]
fn select_send_op_on_bounded_chan() {
    on1(|| {
        let (tx, rx) = bounded::<i32>(1);
        tx.send(1).wait().unwrap();

        // Buffer full: the second send parks a sender.
        let h = spawn({
            let tx = tx.clone();
            move || {
                tx.send(2).wait().unwrap();
            }
        });
        yield_now();

        // Send (3) is not ready (full, no receiver parked); recv wins, pulls
        // the parked sender's value into the buffer and wakes it. The losing
        // send operation is dropped along with its value.
        let which = select! {_ = tx.send(3) => { "send" }
                    v = rx.recv() => { assert_eq!(v, Some(1)); "recv" }
        };
        assert_eq!(which, "recv");

        h.join().wait().unwrap();
        assert_eq!(rx.recv().wait(), Some(2));
        tx.send(4).wait().unwrap();
        assert_eq!(rx.recv().wait(), Some(4));
    });
}

#[test]
fn select_lock_op_and_join_op() {
    on1(|| {
        let m = Arc::new(Mutex::new(10i32));
        let g = m.lock().wait();
        let h = spawn({
            let m = m.clone();
            move || {
                let mut g = m.lock().wait();
                *g += 1;
            }
        });
        yield_now();

        // The mutex is held, so the lock arm cannot win: sleep fires.
        let timed_out = select! {g2 = m.lock() => { let _ = g2; false }
                    _ = sleep(Duration::from_millis(5)) => { true }
        };
        assert!(timed_out);
        drop(g);
        h.join().wait().unwrap();
        assert_eq!(*m.lock().wait(), 11);

        // A finished task's join is immediately ready as a select arm.
        let h2 = spawn(|| 7);
        yield_now();
        let v = select! {r = h2.join() => { r.unwrap() }
                    _ = sleep(Duration::from_secs(5)) => { panic!("timeout") }
        };
        assert_eq!(v, 7);
    });
}

// ---------------------------------------------------------------------------
// oneshot / signal / wait group / cancel
// ---------------------------------------------------------------------------

#[test]
fn oneshot_send_recv_and_closed() {
    on1(|| {
        let (tx, rx) = oneshot::<i32>();
        let h = spawn(move || {
            yield_now();
            tx.send(123).unwrap();
        });
        assert_eq!(rx.recv().wait(), Ok(123));
        // one-shot: taking twice is closed
        assert_eq!(rx.recv().wait(), Err(Closed));
        h.join().wait().unwrap();

        let (tx, rx) = oneshot::<i32>();
        drop(tx);
        assert_eq!(rx.recv().wait(), Err(Closed));
    });
}

#[test]
fn oneshot_select_branch() {
    on1(|| {
        let (tx, rx) = oneshot::<i32>();
        let h = spawn(move || {
            sleep(Duration::from_millis(5)).wait();
            tx.send(5).unwrap();
        });
        let v = select! {r = rx.recv() => { r.expect("value") }
        };
        assert_eq!(v, 5);
        h.join().wait().unwrap();
    });
}

#[test]
fn signal_emit_wakes_all_waiters_and_close_reports_false() {
    on1(|| {
        let sig = Signal::new();
        let (tx_parked, rx_parked) = unbounded::<()>();
        let w1 = spawn({
            let sig = sig.clone();
            let tx = tx_parked.clone();
            move || {
                tx.send(()).wait().unwrap();
                sig.wait().wait()
            }
        });
        let w2 = spawn({
            let sig = sig.clone();
            let tx = tx_parked.clone();
            move || {
                tx.send(()).wait().unwrap();
                sig.wait().wait()
            }
        });
        drop(tx_parked);
        assert_eq!(rx_parked.recv().wait(), Some(()));
        assert_eq!(rx_parked.recv().wait(), Some(()));

        // Emit before parking was dropped? Both are parked now.
        sig.emit();
        assert!(w1.join().wait().unwrap());
        assert!(w2.join().wait().unwrap());

        // Wait on closed signal returns false immediately.
        let sig2 = Signal::new();
        sig2.close();
        assert!(!sig2.wait().wait());
    });
}

#[test]
fn signal_lockfree_waiter_churn_and_compaction() {
    on1(|| {
        let sig = Signal::new();
        // Each select parks on the signal and drops its waiter (tombstone)
        // when the timeout arm wins; periodic compaction must reclaim them.
        for _ in 0..4 {
            let _ = select! {_ = sig.wait() => { "signal" }
                            _ = sleep(Duration::from_millis(1)) => { "timeout" }
            };
        }
        // The signal still works after the churn.
        let (tx_ready, rx_ready) = unbounded::<()>();
        let w = spawn({
            let sig = sig.clone();
            move || {
                tx_ready.send(()).wait().unwrap();
                sig.wait().wait()
            }
        });
        rx_ready.recv().wait();
        sig.emit();
        assert!(w.join().wait().unwrap());
    });
}

#[test]
fn wait_group_parks_until_done() {
    on1(|| {
        let wg = WaitGroup::new();
        wg.add(1);
        let flag = Arc::new(AtomicBool::new(false));
        let f = flag.clone();
        let w = spawn({
            let wg = wg.clone();
            move || {
                yield_now();
                f.store(true, Ordering::SeqCst);
                wg.done();
            }
        });
        wg.wait().wait();
        assert!(flag.load(Ordering::SeqCst));
        w.join().wait().unwrap();
        // zero count returns immediately
        wg.wait().wait();
    });
}

#[test]
fn cancel_token_wait_after_cancel_and_clones_share_state() {
    on1(|| {
        let token = CancelToken::new();
        let t2 = token.clone();
        assert!(!t2.is_cancelled());
        token.cancel();
        assert!(t2.is_cancelled());
        // wait after cancel returns immediately
        t2.cancelled().wait();
        // double cancel is idempotent
        token.cancel();

        // waiting task woken by cancel
        let t3 = CancelToken::new();
        let t3c = t3.clone();
        let w = spawn(move || {
            t3c.cancelled().wait();
            "cancelled"
        });
        yield_now();
        t3.cancel();
        assert_eq!(w.join().wait().unwrap(), "cancelled");
    });
}

// ---------------------------------------------------------------------------
// semaphore
// ---------------------------------------------------------------------------

#[test]
fn semaphore_fifo_and_permit_drop() {
    let order = Arc::new(StdMutex::new(Vec::<i32>::new()));
    let o = order.clone();
    on1(move || {
        let sem = Semaphore::new(1);
        let permit = sem.try_acquire().unwrap();

        let o1 = o.clone();
        let s1 = sem.clone();
        let w1 = spawn(move || {
            let _p = s1.acquire().wait();
            o1.lock().unwrap().push(1);
        });
        let o2 = o.clone();
        let s2 = sem.clone();
        let w2 = spawn(move || {
            let _p = s2.acquire().wait();
            o2.lock().unwrap().push(2);
        });

        yield_now(); // both workers park on the semaphore
        assert!(sem.try_acquire().is_none());
        drop(permit); // grants w1 directly; a thief cannot steal it
        assert!(sem.try_acquire().is_none());

        w1.join().wait().unwrap();
        w2.join().wait().unwrap();
    });
    assert_eq!(*order.lock().unwrap(), vec![1, 2]);
}

#[test]
fn semaphore_acquire_branch_cancel() {
    on1(|| {
        let sem = Semaphore::new(1);
        let _held = sem.try_acquire().unwrap();
        let token = CancelToken::new();
        let t = token.clone();
        let s = sem.clone();
        let w = spawn(move || {
            let which = select! {p = s.acquire() => { let _p: Permit<'_> = p; "acquired" }
                            _ = t.cancelled() => { "cancelled" }
            };
            which
        });
        yield_now();
        token.cancel();
        assert_eq!(w.join().wait().unwrap(), "cancelled");
    });
}

// ---------------------------------------------------------------------------
// broadcaster
// ---------------------------------------------------------------------------

#[test]
fn broadcaster_lag_fanout_and_late_join() {
    on1(|| {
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
        let s = spawn(move || {
            let (v, missed) = select! {r = rx3.recv() => { r.expect("value") }
            };
            (v, missed)
        });
        yield_now();
        bc.send(600);
        assert_eq!(s.join().wait().unwrap(), (600, 0));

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
    on1(move || {
        let m = Arc::new(Mutex::new(0i32));
        let g = m.lock().wait();
        let o1 = o.clone();
        let m1 = m.clone();
        let w1 = spawn(move || {
            let mut g = m1.lock().wait();
            *g += 1;
            o1.lock().unwrap().push(1);
            let v = *g;
            drop(g);
            v
        });
        let o2 = o.clone();
        let m2 = m.clone();
        let w2 = spawn(move || {
            let mut g = m2.lock().wait();
            *g += 10;
            o2.lock().unwrap().push(2);
            drop(g);
        });

        yield_now(); // both workers park on the mutex
        assert!(m.try_lock().is_none());
        drop(g); // hands to w1 (FIFO)

        w2.join().wait().unwrap();
        let v = w1.join().wait().unwrap();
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
        let total = rt.block_on(|| {
            let wg = WaitGroup::new();
            const N: usize = 200;
            wg.add(N);
            let counter = Arc::new(AtomicUsize::new(0));
            for _ in 0..N {
                let wg = wg.clone();
                let c = counter.clone();
                spawn(move || {
                    yield_now();
                    c.fetch_add(1, Ordering::Relaxed);
                    wg.done();
                });
            }
            wg.wait().wait();
            counter.load(Ordering::SeqCst)
        });
        assert_eq!(total, 200);
    }
}

#[test]
fn multi_worker_mutex_counter() {
    let rt = rt_n(4);
    let total = rt.block_on(|| {
        let m = Arc::new(Mutex::new(0usize));
        let wg = WaitGroup::new();
        wg.add(80);
        for _ in 0..80 {
            let wg = wg.clone();
            let m = m.clone();
            spawn(move || {
                for _ in 0..100 {
                    {
                        let mut g = m.lock().wait();
                        *g += 1;
                    }
                    yield_now();
                }
                wg.done();
            });
        }
        wg.wait().wait();
        // Tasks may still be returning (dropping their Arc clones), so read
        // through the lock instead of try_unwrap.
        let total = *m.lock().wait();
        total
    });
    assert_eq!(total, 8000);
}

#[test]
fn multi_worker_chan_ping_pong() {
    let rt = rt_n(4);
    let rounds = rt.block_on(|| {
        let (tx, rx) = bounded::<i32>(1);
        let (ready_tx, ready_rx) = unbounded::<()>();
        let h = spawn(move || {
            ready_tx.send(()).wait().unwrap();
            for i in 0..2000 {
                // bounded capacity 1: every other send parks until the
                // receiver takes a value.
                tx.send(i).wait().unwrap();
            }
        });
        ready_rx.recv().wait();
        let mut n = 0;
        while rx.recv().wait().is_some() {
            n += 1;
        }
        h.join().wait().unwrap();
        n
    });
    assert_eq!(rounds, 2000);
}

// ---------------------------------------------------------------------------
// spawn_local (pinned, non-Send tasks)
// ---------------------------------------------------------------------------

#[test]
fn spawn_local_runs_non_send_closure() {
    on1(|| {
        let value = std::rc::Rc::new(std::cell::Cell::new(0i32));
        let v = value.clone();
        let h = spawn_local(move || {
            let rc = v.clone(); // Rc: !Send, only allowed in spawn_local
            yield_now();
            rc.set(rc.get() + 41);
            rc.get() + 1
        });
        assert_eq!(h.join().wait().unwrap(), 42);
        assert_eq!(value.get(), 41);
    });
}

#[test]
fn spawn_local_is_pinned_across_remote_wakes_and_timers() {
    let rt = rt_n(4);
    rt.block_on(|| {
        for i in 0..40 {
            let (tx, rx) = unbounded::<i32>();
            let h = spawn_local(move || {
                let me = std::thread::current().id();
                let v = rx.recv().wait().unwrap();
                assert_eq!(std::thread::current().id(), me);
                sleep(Duration::from_millis(1)).wait();
                assert_eq!(std::thread::current().id(), me);
                yield_now();
                assert_eq!(std::thread::current().id(), me);
                v + 1
            });
            // Migratable sender: stolen by another worker while main parks.
            let s = spawn(move || {
                yield_now();
                tx.send(i + 41).wait().unwrap();
            });
            assert_eq!(h.join().wait().unwrap(), i + 42);
            s.join().wait().unwrap();
        }
    });
}

#[test]
fn spawn_local_can_be_cancelled() {
    on1(|| {
        let dropped = Arc::new(AtomicUsize::new(0));
        let d = DropCounter(dropped.clone());
        let h = spawn_local(move || {
            let _d = d;
            sleep(Duration::from_secs(3600)).wait();
        });
        sleep(Duration::from_millis(10)).wait();
        h.cancel();
        assert!(matches!(h.join().wait(), Err(JoinError::Cancelled)));
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
    });
}

// ---------------------------------------------------------------------------
// structured scopes + join helpers (phase 3)
// ---------------------------------------------------------------------------

#[test]
fn scope_spawn_borrows_local_data() {
    on1(|| {
        let data = vec![1, 2, 3, 4];
        let total = scope(|s| {
            let a = s.spawn(|| data.iter().sum::<i32>());
            let b = s.spawn(|| data.iter().map(|x| x * 2).sum::<i32>());
            a.join().wait().unwrap() + b.join().wait().unwrap()
        });
        assert_eq!(total, 30);
    });
}

#[test]
fn scope_waits_for_detached_children() {
    on1(|| {
        let done = Arc::new(AtomicUsize::new(0));
        scope(|s| {
            let d1 = done.clone();
            drop(s.spawn(move || {
                sleep(Duration::from_millis(10)).wait();
                d1.fetch_add(1, Ordering::SeqCst);
            }));
            let d2 = done.clone();
            drop(s.spawn(move || {
                sleep(Duration::from_millis(5)).wait();
                d2.fetch_add(1, Ordering::SeqCst);
            }));
        });
        assert_eq!(done.load(Ordering::SeqCst), 2);
    });
}

#[test]
fn scope_cancel_cancels_children_and_runs_drops() {
    on1(|| {
        let dropped = Arc::new(AtomicUsize::new(0));
        scope(|s| {
            let d = DropCounter(dropped.clone());
            let h = s.spawn(move || {
                let _d = d;
                sleep(Duration::from_secs(3600)).wait();
            });
            sleep(Duration::from_millis(10)).wait();
            s.cancel();
            let res = h.join().wait();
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
        let _ = rt.block_on(move || {
            let d = d;
            let _: () = scope(move |s| {
                s.spawn(move || {
                    let _d = d;
                    sleep(Duration::from_secs(3600)).wait();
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
    on1(move || {
        let log_target = log_main.clone();
        let target = spawn(move || {
            let _parent_guard = LogDrop {
                log: log_target.clone(),
                msg: "parent-drop",
            };
            let data = String::from("borrowed-data");
            let _ = scope(|s| {
                let child_guard = LogDrop {
                    log: log_target.clone(),
                    msg: "child-drop",
                };
                let data_ref = &data;
                s.spawn(move || {
                    let _cg = child_guard;
                    sleep(Duration::from_secs(3600)).wait();
                    assert_eq!(data_ref.len(), 13);
                });
                sleep(Duration::from_millis(10)).wait();
                sleep(Duration::from_secs(3600)).wait();
            });
        });
        sleep(Duration::from_millis(30)).wait();
        target.cancel();
        let res = target.join().wait();
        assert!(matches!(res, Err(JoinError::Cancelled)));
    });
    assert_eq!(*log.lock().unwrap(), vec!["child-drop", "parent-drop"]);
}

#[test]
fn user_token_can_be_passed_explicitly_to_detached_task() {
    on1(|| {
        let token = CancelToken::new();
        let task_token = token.clone();
        let h = scope(|s| {
            // Cooperative cancellation is user-owned and explicit: the
            // detached task observes it only because it was handed the token.
            let h = spawn(move || {
                select! {_ = task_token.cancelled() => { "detached-cancelled" }
                }
            });
            s.cancel();
            token.cancel();
            h
        });
        assert_eq!(h.join().wait().unwrap(), "detached-cancelled");
    });
}

#[test]
fn scope_exit_does_not_cancel_detached_task_without_token() {
    on1(|| {
        let h = scope(|_s| {
            spawn(|| {
                sleep(Duration::from_millis(10)).wait();
                "ran-to-completion"
            })
        });
        assert_eq!(h.join().wait().unwrap(), "ran-to-completion");
    });
}

#[test]
fn nested_scopes_borrow_and_join() {
    on1(|| {
        let outer = vec![1, 2, 3];
        let total = scope(|s_outer| {
            let inner = 10;
            s_outer.spawn(move || inner);
            scope(|s_inner| {
                let a = s_inner.spawn(|| {
                    yield_now();
                    inner + outer.iter().sum::<i32>()
                });
                a.join().wait().unwrap()
            })
        });
        assert_eq!(total, 16);
    });
}

#[test]
fn scope_multi_worker_borrowed_children() {
    let rt = rt_n(4);
    let total = rt.block_on(|| {
        let data: Vec<i32> = (0..100).collect();
        scope(|s| {
            let handles: Vec<_> = (0..20)
                .map(|k| {
                    let d = &data;
                    s.spawn(move || {
                        yield_now();
                        d.iter().skip(k * 5).take(5).sum::<i32>()
                    })
                })
                .collect();
            let mut sum = 0;
            for h in handles {
                sum += h.join().wait().unwrap();
            }
            sum
        })
    });
    assert_eq!(total, (0..100).sum::<i32>());
}

#[test]
fn join_many_and_join_any() {
    on1(|| {
        let handles: Vec<_> = (0..4i64)
            .map(|i| {
                spawn(move || {
                    sleep(Duration::from_millis(5 * (4 - i) as u64)).wait();
                    i * 10
                })
            })
            .collect();
        let results = join_many(handles);
        let values: Vec<i64> = results.into_iter().map(|r| r.unwrap()).collect();
        assert_eq!(values, vec![0, 10, 20, 30]);

        let mut handles: Vec<_> = (0..4i64)
            .map(|i| {
                spawn(move || {
                    sleep(Duration::from_millis(5 + i as u64 * 5)).wait();
                    i
                })
            })
            .collect();
        let (idx, res) = join_any(&mut handles).unwrap();
        assert_eq!((idx, res.unwrap()), (0, 0));
        assert_eq!(handles.len(), 3);
        let mut rest: Vec<i64> = join_many(handles).into_iter().map(|r| r.unwrap()).collect();
        rest.sort();
        assert_eq!(rest, vec![1, 2, 3]);

        let mut empty: Vec<JoinHandle<i64>> = Vec::new();
        assert!(join_any(&mut empty).is_none());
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
        rt.spawn(move || {
            let _d = d;
            let (_tx, rx) = unbounded::<()>();
            // Never woken by anyone except cancellation.
            let _ = rx.recv().wait();
        });
    }
    // Give the worker time to run the task and park it.
    rt.block_on(|| sleep(Duration::from_millis(20)).wait());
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
        rt.spawn(move || {
            let _d = d;
            let _g = m.lock().wait();
            sleep(Duration::from_secs(3600)).wait();
        });
    }
    // Waiter: parks on the mutex.
    {
        let d = DropCounter(dropped.clone());
        let m = m.clone();
        rt.spawn(move || {
            let _d = d;
            let _g = m.lock().wait();
        });
    }

    // Let both tasks run and park, then return from block_on and drop the
    // runtime.
    rt.block_on(|| sleep(Duration::from_millis(30)).wait());
    assert_eq!(dropped.load(Ordering::SeqCst), 0);
    drop(rt);
    assert_eq!(dropped.load(Ordering::SeqCst), 2);
}
