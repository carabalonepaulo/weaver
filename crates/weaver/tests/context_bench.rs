//! Timing microbenchmarks for the implicit current-task context.
//!
//! Run against two commits to compare the cost of explicit `Context`
//! (`wait(ctx)`, `select!(ctx, ...)`) versus coroutine-local implicit context
//! (`wait()`, `select! { ... }`):
//!
//! ```text
//! cargo test --release -p weaver --test context_bench -- --nocapture
//! ```

use std::time::{Duration, Instant};

use weaver::prelude::*;
use weaver::select;

fn report(label: &str, mut values: Vec<f64>) {
    values.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let median = values[values.len() / 2];
    let min = values[0];
    eprintln!("{label}: median {median:.1} ns/op (min {min:.1})");
}

#[test]
fn context_bench() {
    let rt = Runtime::builder().worker_threads(1).build();

    // 1. Ready mutex lock/unlock: operation ready on the try pass.
    let mut samples = Vec::new();
    for _ in 0..9 {
        let ns = rt.block_on(|| {
            let m = Mutex::new(0u32);
            for _ in 0..10_000 {
                let g = m.lock().wait();
                drop(g);
            }
            const N: u64 = 300_000;
            let start = Instant::now();
            for _ in 0..N {
                let g = m.lock().wait();
                drop(g);
            }
            start.elapsed().as_nanos() as f64 / N as f64
        });
        samples.push(ns);
    }
    report("ready mutex lock/unlock", samples);

    // 2. Ready channel receive (prefilled buffer).
    let mut samples = Vec::new();
    for _ in 0..9 {
        let ns = rt.block_on(|| {
            let (tx, rx) = unbounded::<u32>();
            const N: u32 = 200_000;
            for i in 0..N {
                tx.send(i).wait().unwrap();
            }
            let start = Instant::now();
            for _ in 0..N {
                let _ = rx.recv().wait().unwrap();
            }
            start.elapsed().as_nanos() as f64 / N as f64
        });
        samples.push(ns);
    }
    report("ready channel recv", samples);

    // 3. Multi-arm select where the first arm is ready.
    let mut samples = Vec::new();
    for _ in 0..9 {
        let ns = rt.block_on(|| {
            let (tx1, rx1) = unbounded::<u32>();
            let (tx2, rx2) = unbounded::<u32>();
            const N: u32 = 100_000;
            for i in 0..N {
                tx1.send(i).wait().unwrap();
                tx2.send(i).wait().unwrap();
            }
            let start = Instant::now();
            for _ in 0..N {
                let picked = select! { a = rx1.recv() => { a } b = rx2.recv() => { b } };
                let _ = picked;
            }
            start.elapsed().as_nanos() as f64 / N as f64
        });
        samples.push(ns);
    }
    report("select! 2 ready arms", samples);

    // 4. Channel ping-pong: both tasks park and wake twice per round.
    let mut samples = Vec::new();
    for _ in 0..9 {
        let ns = rt.block_on(|| {
            let (tx, rx) = unbounded::<u32>();
            let (ack_tx, ack_rx) = unbounded::<u32>();
            let helper = spawn(move || {
                while let Some(v) = rx.recv().wait() {
                    ack_tx.send(v).wait().unwrap();
                    if v == u32::MAX {
                        break;
                    }
                }
            });
            for i in 0..2_000u32 {
                tx.send(i).wait().unwrap();
                let _ = ack_rx.recv().wait().unwrap();
            }
            const N: u32 = 50_000;
            let start = Instant::now();
            for i in 0..N {
                tx.send(i).wait().unwrap();
                let _ = ack_rx.recv().wait().unwrap();
            }
            let elapsed = start.elapsed();
            tx.send(u32::MAX).wait().unwrap();
            helper.join().wait().unwrap();
            elapsed.as_nanos() as f64 / N as f64
        });
        samples.push(ns);
    }
    report("channel ping-pong (2 park/wake per round)", samples);

    // 5. Ready timer operation (deadline already passed).
    let mut samples = Vec::new();
    for _ in 0..9 {
        let ns = rt.block_on(|| {
            for _ in 0..2_000 {
                sleep(Duration::ZERO).wait();
            }
            const N: u64 = 100_000;
            let start = Instant::now();
            for _ in 0..N {
                sleep(Duration::ZERO).wait();
            }
            start.elapsed().as_nanos() as f64 / N as f64
        });
        samples.push(ns);
    }
    report("ready sleep(0).wait()", samples);
}
