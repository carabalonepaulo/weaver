// Micro-benchmarks ported from the Odin `bench/main.odin` plus multi-worker
// contention benchmarks.
//
//   cargo run --release -p weaver --example bench

use std::sync::Arc;
use std::time::{Duration, Instant};

use weaver::coro::{self as raw, Context as CoroContext};
use weaver::prelude::*;

fn report(name: &str, n: usize, elapsed: Duration, unit: &str) {
    let ns = elapsed.as_nanos() as f64 / n as f64;
    println!(
        "{name:<36} {n:>9} {unit:<10} {:>9.1} ns/op   (total {:?})",
        ns, elapsed
    );
}

fn rt(workers: usize) -> Runtime {
    Runtime::builder().worker_threads(workers).build()
}

fn coro_opts() -> raw::Options {
    raw::Options {
        stack_reserve: 64 * 1024,
        stack_commit: 4096,
    }
}

fn bench_coro_create_destroy(n: usize) {
    let opts = coro_opts();
    let start = Instant::now();
    for _ in 0..n {
        let co = raw::Coro::with_options(|_ctx: CoroContext| {}, opts).unwrap();
        assert_eq!(co.resume(), Ok(raw::State::Dead));
    }
    report("coro create+run+destroy", n, start.elapsed(), "coros");
}

fn bench_coro_pool(n: usize) {
    let mut pool = raw::Pool::new(raw::PoolOptions {
        stack_reserve: 64 * 1024,
        stack_commit: 4096,
        max_idle: 64,
    });
    let start = Instant::now();
    for _ in 0..n {
        let mut co = pool.acquire(|_ctx: CoroContext| {}).unwrap();
        assert_eq!(co.resume(), Ok(raw::State::Dead));
        assert!(pool.release(&mut co).is_ok());
    }
    report("coro pool acquire+run+release", n, start.elapsed(), "coros");
}

fn bench_coro_switches(n: usize) {
    let co = raw::Coro::with_options(
        move |mut ctx: CoroContext| {
            for _ in 0..n - 1 {
                ctx.suspend();
            }
        },
        coro_opts(),
    )
    .unwrap();
    let start = Instant::now();
    for i in 0..n {
        let expected = if i + 1 == n {
            raw::State::Dead
        } else {
            raw::State::Suspended
        };
        assert_eq!(co.resume(), Ok(expected));
    }
    assert_eq!(co.status(), raw::State::Dead);
    report("coro resume/yield pairs", n, start.elapsed(), "pairs");
}

fn bench_spawn_empty(workers: usize, n: usize) {
    let rt = rt(workers);
    let elapsed = rt.block_on(move |ctx: &mut Context| {
        let start = Instant::now();
        let mut done = 0;
        while done < n {
            let k = 256.min(n - done);
            let handles: Vec<_> = (0..k)
                .map(|_| ctx.spawn(|_ctx: &mut Context| {}))
                .collect();
            let results = join_many(ctx, handles);
            assert!(results.iter().all(|r| r.is_ok()));
            done += k;
        }
        start.elapsed()
    });
    report(
        &format!("spawn+join empty (w={workers})"),
        n,
        elapsed,
        "tasks",
    );
}

fn bench_spawn_arg(workers: usize, n: usize) {
    let rt = rt(workers);
    let elapsed = rt.block_on(move |ctx: &mut Context| {
        let start = Instant::now();
        let mut done = 0;
        while done < n {
            let k = 256.min(n - done);
            let handles: Vec<_> = (0..k)
                .map(|i| {
                    ctx.spawn(move |_ctx: &mut Context| {
                        std::hint::black_box(i);
                    })
                })
                .collect();
            let results = join_many(ctx, handles);
            assert!(results.iter().all(|r| r.is_ok()));
            done += k;
        }
        start.elapsed()
    });
    report(
        &format!("spawn+join 1 arg (w={workers})"),
        n,
        elapsed,
        "tasks",
    );
}

fn bench_chan_pingpong(workers: usize, rounds: usize, cap: Option<usize>) {
    let rt = rt(workers);
    let elapsed = rt.block_on(move |ctx: &mut Context| {
        // Two one-way channels: ping -> pong and pong -> ping.
        let (tx_ping, rx_ping) = match cap {
            Some(c) => bounded::<usize>(c),
            None => unbounded::<usize>(),
        };
        let (tx_pong, rx_pong) = match cap {
            Some(c) => bounded::<usize>(c),
            None => unbounded::<usize>(),
        };
        let start = Instant::now();
        let ping = ctx.spawn(move |ctx: &mut Context| {
            for i in 0..rounds {
                tx_ping.send(i).wait(ctx).unwrap();
                let _ = rx_pong.recv().wait(ctx);
            }
        });
        let pong = ctx.spawn(move |ctx: &mut Context| {
            for _ in 0..rounds {
                let _ = rx_ping.recv().wait(ctx);
                tx_pong.send(0).wait(ctx).unwrap();
            }
        });
        ping.join().wait(ctx).unwrap();
        pong.join().wait(ctx).unwrap();
        start.elapsed()
    });
    let label = match cap {
        Some(c) => format!("chan bounded({c}) ping-pong (w={workers})"),
        None => format!("chan unbounded ping-pong (w={workers})"),
    };
    report(&label, rounds, elapsed, "roundtrips");
}

/// Buffered throughput: producer sends N values into an unbounded channel and
/// a consumer drains them; with a large enough buffer no receiver parks, so
/// this isolates buffer probe/push/pop + send/recv bookkeeping.
fn bench_chan_burst(workers: usize, n: usize) {
    let rt = rt(workers);
    let elapsed = rt.block_on(move |ctx: &mut Context| {
        let (tx, rx) = unbounded::<usize>();
        let start = Instant::now();
        let producer = ctx.spawn(move |ctx: &mut Context| {
            for i in 0..n {
                tx.send(i).wait(ctx).unwrap();
            }
        });
        let consumer = ctx.spawn(move |ctx: &mut Context| {
            for _ in 0..n {
                rx.recv().wait(ctx).unwrap();
            }
        });
        producer.join().wait(ctx).unwrap();
        consumer.join().wait(ctx).unwrap();
        start.elapsed()
    });
    report(&format!("chan unbounded burst (w={workers})"), n, elapsed, "msgs");
}

fn bench_lockfree_burst(workers: usize, n: usize) {
    use weaver::sync::lockfree;
    let rt = rt(workers);
    let elapsed = rt.block_on(move |ctx: &mut Context| {
        let (tx, rx) = lockfree::unbounded::<usize>();
        let start = Instant::now();
        let producer = ctx.spawn(move |ctx: &mut Context| {
            for i in 0..n {
                tx.send(i).wait(ctx).unwrap();
            }
        });
        let consumer = ctx.spawn(move |ctx: &mut Context| {
            for _ in 0..n {
                rx.recv().wait(ctx).unwrap();
            }
        });
        producer.join().wait(ctx).unwrap();
        consumer.join().wait(ctx).unwrap();
        start.elapsed()
    });
    report(
        &format!("chan lockfree burst (w={workers})"),
        n,
        elapsed,
        "msgs",
    );
}

fn bench_lockfree_pingpong(workers: usize, rounds: usize) {
    use weaver::sync::lockfree;
    let rt = rt(workers);
    let elapsed = rt.block_on(move |ctx: &mut Context| {
        let (tx_ping, rx_ping) = lockfree::unbounded::<usize>();
        let (tx_pong, rx_pong) = lockfree::unbounded::<usize>();
        let start = Instant::now();
        let ping = ctx.spawn(move |ctx: &mut Context| {
            for i in 0..rounds {
                tx_ping.send(i).wait(ctx).unwrap();
                let _ = rx_pong.recv().wait(ctx);
            }
        });
        let pong = ctx.spawn(move |ctx: &mut Context| {
            for _ in 0..rounds {
                let _ = rx_ping.recv().wait(ctx);
                tx_pong.send(0).wait(ctx).unwrap();
            }
        });
        ping.join().wait(ctx).unwrap();
        pong.join().wait(ctx).unwrap();
        start.elapsed()
    });
    report(
        &format!("chan lockfree ping-pong (w={workers})"),
        rounds,
        elapsed,
        "roundtrips",
    );
}

fn bench_mutex_contention(workers: usize, tasks: usize, iters: usize) {
    let rt = rt(workers);
    let elapsed = rt.block_on(move |ctx: &mut Context| {
        let m = Arc::new(Mutex::new(0usize));
        let start = Instant::now();
        let handles: Vec<_> = (0..tasks)
            .map(|_| {
                let m = m.clone();
                ctx.spawn(move |ctx: &mut Context| {
                    for _ in 0..iters {
                        let mut g = m.lock().wait(ctx);
                        *g += 1;
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().wait(ctx).unwrap();
        }
        start.elapsed()
    });
    report(
        &format!("mutex contention (w={workers}, t={tasks})"),
        tasks * iters,
        elapsed,
        "locks",
    );
}

fn bench_semaphore_contention(workers: usize, tasks: usize, iters: usize) {
    let rt = rt(workers);
    let elapsed = rt.block_on(move |ctx: &mut Context| {
        let sem = Semaphore::new(1);
        let start = Instant::now();
        let handles: Vec<_> = (0..tasks)
            .map(|_| {
                let sem = sem.clone();
                ctx.spawn(move |ctx: &mut Context| {
                    for _ in 0..iters {
                        let permit = sem.acquire().wait(ctx);
                        drop(permit);
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().wait(ctx).unwrap();
        }
        start.elapsed()
    });
    report(
        &format!("semaphore contention (w={workers}, t={tasks})"),
        tasks * iters,
        elapsed,
        "acquires",
    );
}

/// Broadcast throughput: `waiters` tasks park on a Signal each round; the
/// coordinator emits once all are parked (single worker => deterministic
/// ordering: a waiter sends `ready` then parks before the coordinator runs).
fn bench_signal_broadcast(waiters: usize, rounds: usize) {
    let rt = rt(1);
    let elapsed = rt.block_on(move |ctx: &mut Context| {
        let sig = Signal::new();
        let (tx_ready, rx_ready) = unbounded::<()>();
        let handles: Vec<_> = (0..waiters)
            .map(|_| {
                let sig = sig.clone();
                let tx = tx_ready.clone();
                ctx.spawn(move |ctx: &mut Context| {
                    for _ in 0..rounds {
                        tx.send(()).wait(ctx).unwrap();
                        sig.wait().wait(ctx);
                    }
                })
            })
            .collect();
        drop(tx_ready);
        let start = Instant::now();
        for _ in 0..rounds {
            for _ in 0..waiters {
                rx_ready.recv().wait(ctx);
            }
            sig.emit();
        }
        for h in handles {
            h.join().wait(ctx).unwrap();
        }
        start.elapsed()
    });
    report(
        "signal emit wake-all (w=1)",
        waiters * rounds,
        elapsed,
        "wakes",
    );
}

fn main() {
    println!("== coro ==");
    bench_coro_create_destroy(20_000);
    bench_coro_pool(200_000);
    bench_coro_switches(2_000_000);

    println!("== runtime (single worker) ==");
    bench_spawn_empty(1, 100_000);
    bench_spawn_arg(1, 100_000);
    bench_chan_pingpong(1, 20_000, None);
    bench_chan_pingpong(1, 20_000, Some(1));
    bench_lockfree_pingpong(1, 20_000);
    bench_chan_burst(1, 200_000);
    bench_lockfree_burst(1, 200_000);
    bench_signal_broadcast(16, 2_000);

    println!("== runtime (multi worker) ==");
    bench_spawn_empty(4, 100_000);
    bench_spawn_arg(4, 100_000);
    bench_chan_pingpong(4, 20_000, None);
    bench_chan_pingpong(4, 20_000, Some(1));
    bench_lockfree_pingpong(4, 20_000);
    bench_chan_burst(4, 200_000);
    bench_lockfree_burst(4, 200_000);
    bench_mutex_contention(4, 8, 10_000);
    bench_semaphore_contention(4, 8, 10_000);
}
