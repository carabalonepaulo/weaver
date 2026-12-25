//! Spawn allocation + timing benchmark (run with `--release` for timings).
//!
//! Single test binary with a counting global allocator; prints one line per
//! metric so before/after comparisons are easy to diff.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use weaver::prelude::*;

struct CountingAlloc;

static ALLOCS: AtomicUsize = AtomicUsize::new(0);
static REALLOCS: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        REALLOCS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

fn allocs() -> usize {
    ALLOCS.load(Ordering::SeqCst) + REALLOCS.load(Ordering::SeqCst)
}

fn median(mut values: Vec<f64>) -> f64 {
    values.sort_by(|a, b| a.partial_cmp(b).unwrap());
    values[values.len() / 2]
}

#[test]
fn spawn_bench() {
    let rt = Runtime::builder().worker_threads(4).build();

    // ---- Allocations per ctx.spawn ----------------------------------------
    // Measured around the spawn call only: reset counters, spawn one task,
    // read the counters, then join outside the measured window. One task at a
    // time keeps scheduler queue capacities warm and avoids measuring queue
    // growth.
    let per_spawn = rt.block_on(|ctx: &mut Context| {
        for _ in 0..64 {
            ctx.spawn(|_ctx: &mut Context| {}).join().wait(ctx).unwrap();
        }
        const N: usize = 1000;
        let mut total = 0usize;
        for _ in 0..N {
            let before = allocs();
            let handle = ctx.spawn(|_ctx: &mut Context| {});
            total += allocs() - before;
            handle.join().wait(ctx).unwrap();
        }
        total as f64 / N as f64
    });
    eprintln!("alloc/ctx.spawn: {per_spawn:.2}");
    assert!(
        per_spawn <= 3.01,
        "ctx.spawn allocation regression: {per_spawn:.2} per spawn"
    );

    // ---- Allocations per runtime.spawn (from outside a task) --------------
    let mut total = 0usize;
    const N: usize = 1000;
    for _ in 0..64 {
        rt.spawn(|_ctx: &mut Context| {}).wait().unwrap();
    }
    for _ in 0..N {
        let before = allocs();
        let handle = rt.spawn(|_ctx: &mut Context| {});
        total += allocs() - before;
        handle.wait().unwrap();
    }
    let per_root_spawn = total as f64 / N as f64;
    eprintln!("alloc/runtime.spawn: {per_root_spawn:.2}");
    // Root spawns acquire from the caller-thread fallback pool, whose shells
    // migrate to worker pools on finish; one extra shell allocation is
    // expected in this one-at-a-time pattern.
    assert!(
        per_root_spawn <= 4.01,
        "runtime.spawn allocation regression: {per_root_spawn:.2} per spawn"
    );

    // ---- Allocations per ctx.scope (empty scope) --------------------------
    let per_scope = rt.block_on(|ctx: &mut Context| {
        for _ in 0..64 {
            ctx.scope(|_s, _ctx| {});
        }
        const N: usize = 1000;
        let mut total = 0usize;
        for _ in 0..N {
            let before = allocs();
            ctx.scope(|_s, _ctx| {});
            total += allocs() - before;
        }
        total as f64 / N as f64
    });
    eprintln!("alloc/ctx.scope (empty): {per_scope:.2}");
    assert!(
        per_scope <= 1.01,
        "ctx.scope allocation regression: {per_scope:.2} per scope"
    );

    // Timings below use a single-worker runtime for the sequential/batch
    // cases so coroutine stacks are recycled by the same worker that acquires
    // them (the measurement is spawn/join/scheduler overhead, not OS stack
    // creation).
    let rt1 = Runtime::builder().worker_threads(1).build();

    // ---- Timing: empty scope create/close (1 worker) ----------------------
    let scope_ns = rt1.block_on(|ctx: &mut Context| {
        for _ in 0..1_000 {
            ctx.scope(|_s, _ctx| {});
        }
        let start = Instant::now();
        for _ in 0..100_000 {
            ctx.scope(|_s, _ctx| {});
        }
        start.elapsed().as_nanos() as f64 / 100_000.0
    });
    eprintln!("empty ctx.scope (1 worker): {scope_ns:.0} ns/scope");

    // ---- Timing: sequential spawn + join (one task at a time) ------------
    const SEQ: usize = 20_000;
    let seq_ns = rt1.block_on(|ctx: &mut Context| {
        for _ in 0..2_000 {
            let _ = ctx.spawn(|_ctx: &mut Context| 1u64).join().wait(ctx).unwrap();
        }
        let start = Instant::now();
        for _ in 0..SEQ {
            let _ = ctx.spawn(|_ctx: &mut Context| 1u64).join().wait(ctx).unwrap();
        }
        start.elapsed().as_nanos() as f64 / SEQ as f64
    });
    eprintln!("spawn+join sequential (1 worker): {seq_ns:.0} ns/task");

    // ---- Timing: batch spawn + join, trivial task -------------------------
    const TASKS1: usize = 64;
    const ROUNDS: usize = 200;
    let times = rt1.block_on(|ctx: &mut Context| {
        let mut times = Vec::new();
        let mut handles = Vec::with_capacity(TASKS1);
        for _ in 0..8 {
            for _ in 0..TASKS1 {
                handles.push(ctx.spawn(|_ctx: &mut Context| 1u64));
            }
            for h in handles.drain(..) {
                let _ = h.join().wait(ctx).unwrap();
            }
        }
        for _ in 0..ROUNDS {
            let start = Instant::now();
            for _ in 0..TASKS1 {
                handles.push(ctx.spawn(|_ctx: &mut Context| 1u64));
            }
            for h in handles.drain(..) {
                let _ = h.join().wait(ctx).unwrap();
            }
            times.push(start.elapsed().as_nanos() as f64 / TASKS1 as f64);
        }
        times
    });
    eprintln!(
        "spawn+join batch64 trivial (1 worker): median {:.0} ns/task (min {:.0})",
        median(times.clone()),
        times.iter().copied().fold(f64::INFINITY, f64::min)
    );

    // ---- Timing: batch spawn + join, task yields once ---------------------
    let times = rt1.block_on(|ctx: &mut Context| {
        let mut times = Vec::new();
        let mut handles = Vec::with_capacity(TASKS1);
        for _ in 0..8 {
            for _ in 0..TASKS1 {
                handles.push(ctx.spawn(|ctx: &mut Context| {
                    ctx.yield_now();
                    1u64
                }));
            }
            for h in handles.drain(..) {
                let _ = h.join().wait(ctx).unwrap();
            }
        }
        for _ in 0..ROUNDS {
            let start = Instant::now();
            for _ in 0..TASKS1 {
                handles.push(ctx.spawn(|ctx: &mut Context| {
                    ctx.yield_now();
                    1u64
                }));
            }
            for h in handles.drain(..) {
                let _ = h.join().wait(ctx).unwrap();
            }
            times.push(start.elapsed().as_nanos() as f64 / TASKS1 as f64);
        }
        times
    });
    eprintln!(
        "spawn+join batch64 yield-once (1 worker): median {:.0} ns/task (min {:.0})",
        median(times.clone()),
        times.iter().copied().fold(f64::INFINITY, f64::min)
    );

    // ---- Timing: 4-worker throughput (includes OS stack churn) ------------
    const TASKS4: usize = 512;
    const ROUNDS4: usize = 100;
    let times = rt.block_on(|ctx: &mut Context| {
        let mut times = Vec::new();
        let mut handles = Vec::with_capacity(TASKS4);
        for _ in 0..8 {
            for _ in 0..TASKS4 {
                handles.push(ctx.spawn(|_ctx: &mut Context| 1u64));
            }
            for h in handles.drain(..) {
                let _ = h.join().wait(ctx).unwrap();
            }
        }
        for _ in 0..ROUNDS4 {
            let start = Instant::now();
            for _ in 0..TASKS4 {
                handles.push(ctx.spawn(|_ctx: &mut Context| 1u64));
            }
            for h in handles.drain(..) {
                let _ = h.join().wait(ctx).unwrap();
            }
            times.push(start.elapsed().as_nanos() as f64 / TASKS4 as f64);
        }
        times
    });
    eprintln!(
        "spawn+join batch512 trivial (4 workers): median {:.0} ns/task (min {:.0})",
        median(times.clone()),
        times.iter().copied().fold(f64::INFINITY, f64::min)
    );

    // Keep some atomics/types referenced so the compiler does not strip work.
    let _ = (AtomicU64::new(0), Duration::ZERO);
}
