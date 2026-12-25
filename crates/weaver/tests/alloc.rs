//! Steady-state allocation regression test.
//!
//! Uses a counting global allocator and a single-threaded runtime so the
//! measurement is deterministic: after warmup, ready operations, parked/woken
//! channel handoffs, wake-all signal handoffs and timer sleeps must not touch
//! the heap.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use weaver::io::fs;
use weaver::prelude::*;
use weaver::select;

struct CountingAlloc;

static ALLOCS: AtomicUsize = AtomicUsize::new(0);
static REALLOCS: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::SeqCst);
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::SeqCst);
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        REALLOCS.fetch_add(1, Ordering::SeqCst);
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

fn measure(f: impl FnOnce()) -> usize {
    let allocs = ALLOCS.load(Ordering::SeqCst);
    let reallocs = REALLOCS.load(Ordering::SeqCst);
    f();
    let allocs = ALLOCS.load(Ordering::SeqCst) - allocs;
    let reallocs = REALLOCS.load(Ordering::SeqCst) - reallocs;
    allocs + reallocs
}

#[test]
fn steady_state_operations_do_not_allocate() {
    let rt = Runtime::builder().worker_threads(1).build();
    let report = rt.block_on(|ctx: &mut Context| {
        let mut report: Vec<(&'static str, usize)> = Vec::new();

        // ---- Ready (never park) operations --------------------------------
        let mutex = Mutex::new(0u32);
        let n = measure(|| {
            for _ in 0..1000 {
                let guard = mutex.lock().wait(ctx);
                drop(guard);
            }
        });
        report.push(("ready mutex lock/unlock x1000", n));

        let sem = Semaphore::new(1000);
        let n = measure(|| {
            for _ in 0..1000 {
                let permit = sem.acquire().wait(ctx);
                drop(permit);
            }
        });
        report.push(("ready semaphore acquire x1000", n));

        let cancelled = CancelToken::new();
        cancelled.cancel();
        let n = measure(|| {
            for _ in 0..1000 {
                cancelled.cancelled().wait(ctx);
            }
        });
        report.push(("already-cancelled token wait x1000", n));

        let n = measure(|| {
            for _ in 0..200 {
                ctx.sleep(Duration::ZERO).wait(ctx);
            }
        });
        report.push(("ready sleep(Duration::ZERO) x200", n));

        let (tx, rx) = unbounded::<u32>();
        for i in 0..1000u32 {
            tx.send(i).wait(ctx).unwrap();
        }
        let n = measure(|| {
            for i in 0..1000u32 {
                assert_eq!(rx.recv().wait(ctx), Some(i));
            }
        });
        report.push(("ready channel recv x1000", n));

        // ---- Parked + woken: channel ping-pong ----------------------------
        let (tx, rx) = unbounded::<u32>();
        let (ack_tx, ack_rx) = unbounded::<u32>();
        let helper = ctx.spawn(move |ctx: &mut Context| {
            while let Some(v) = rx.recv().wait(ctx) {
                ack_tx.send(v).wait(ctx).unwrap();
                if v == u32::MAX {
                    break;
                }
            }
        });
        for i in 0..16u32 {
            tx.send(i).wait(ctx).unwrap();
            assert_eq!(ack_rx.recv().wait(ctx), Some(i));
        }
        let rounds = 1000u32;
        let n = measure(|| {
            for i in 0..rounds {
                tx.send(i).wait(ctx).unwrap();
                assert_eq!(ack_rx.recv().wait(ctx), Some(i));
            }
        });
        report.push(("channel ping-pong park/wake x1000", n));
        tx.send(u32::MAX).wait(ctx).unwrap();
        helper.join().wait(ctx).unwrap();

        // ---- Parked + woken: wake-all signal ping-pong --------------------
        const WARMUP: u32 = 16;
        const ROUNDS: u32 = 500;
        let go = Signal::new();
        let done = Signal::new();
        let ready = Signal::new();
        let helper = {
            let go = go.clone();
            let done = done.clone();
            let ready = ready.clone();
            ctx.spawn(move |ctx: &mut Context| {
                ready.emit();
                for _ in 0..(WARMUP + ROUNDS) {
                    let _ = go.wait().wait(ctx);
                    done.emit();
                }
            })
        };
        let _ = ready.wait().wait(ctx);
        for _ in 0..WARMUP {
            go.emit();
            let _ = done.wait().wait(ctx);
        }
        let n = measure(|| {
            for _ in 0..ROUNDS {
                go.emit();
                let _ = done.wait().wait(ctx);
            }
        });
        report.push(("signal ping-pong park/wake x500", n));
        helper.join().wait(ctx).unwrap();

        // ---- Parked + woken: timer sleep ----------------------------------
        ctx.sleep(Duration::from_micros(100)).wait(ctx); // warm timer slot/heap
        let n = measure(|| {
            for _ in 0..60 {
                ctx.sleep(Duration::from_micros(100)).wait(ctx);
            }
        });
        report.push(("sleep park/wake x60", n));

        // ---- Filesystem: lazy arms and submitted jobs ---------------------
        let path = std::env::temp_dir().join(format!("weaver-alloc-{}.tmp", std::process::id()));
        let data = vec![7u8; 256];
        {
            let file = fs::create(ctx, &path).wait(ctx).unwrap();
            file.write_all(&data).wait(ctx).unwrap();
            file.flush().wait(ctx).unwrap();
        }
        let mut opts = fs::OpenOptions::new();
        opts.read(true).write(true);
        let file = opts.open(ctx, &path).wait(ctx).unwrap();
        let mut buf = [0u8; 256];
        file.read(&mut buf).wait(ctx).unwrap(); // warm pool thread + job state
        assert_eq!(&buf[..], &data[..]);

        // Losing select arm: job is never built, write buffer never copied.
        let n = measure(|| {
            for _ in 0..100 {
                let out = select!(ctx,
                    r = file.read(&mut buf) => { let _ = r; 0u8 }
                    _ = file.write(&data) => { 1u8 }
                    _ = ctx.sleep(Duration::ZERO) => { 2u8 }
                );
                assert_eq!(out, 2);
            }
        });
        report.push(("fs lazy select arm x100", n));

        // Submitted read: 1 job Arc + 1 payload staging buffer per op.
        let n = measure(|| {
            for _ in 0..200 {
                let read = file.read(&mut buf).wait(ctx).unwrap();
                assert!(read <= 256);
            }
        });
        report.push(("fs file.read submitted x200", n));

        // Submitted write: 1 job Arc + 1 copied payload buffer per op.
        let n = measure(|| {
            for _ in 0..200 {
                file.write_all(&data).wait(ctx).unwrap();
            }
        });
        report.push(("fs file.write_all submitted x200", n));

        drop(file);
        let _ = std::fs::remove_file(&path);

        // ---- CancelToken::cancel without descendants ----------------------
        let n = measure(|| {
            for _ in 0..100 {
                let token = CancelToken::new();
                token.cancel();
            }
        });
        // Exactly one allocation per token (its shared inner), nothing per
        // cancel.
        report.push(("CancelToken::new + cancel x100", n));

        report
    });

    let mut failures = Vec::new();
    for (label, allocs) in &report {
        // Expected allocations:
        // * 0 for all steady-state runtime/sync operations and lazy fs arms.
        // * 100 for 100 `CancelToken::new()` (one inner Arc each, none for cancel).
        // * 2 per submitted fs op (one shared job Arc + one payload buffer).
        let expected = if label.starts_with("CancelToken::new") || label.starts_with("fs file.") {
            if label.starts_with("CancelToken::new") { 100 } else { 400 }
        } else {
            0
        };
        eprintln!("{label}: {allocs} allocs (expected {expected})");
        if *allocs != expected {
            failures.push((*label, *allocs, expected));
        }
    }
    assert!(
        failures.is_empty(),
        "unexpected steady-state allocations (label, got, expected): {failures:?}"
    );
}
