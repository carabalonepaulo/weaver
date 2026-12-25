// Yield / migration stress: N tasks yield M times on W workers.
//
//   cargo run --release -p weaver --example sched -- <workers> <tasks> <yields>

use std::sync::atomic::{AtomicUsize, Ordering};
use weaver::prelude::*;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let workers: usize = args.get(1).map(|s| s.parse().unwrap()).unwrap_or(2);
    let tasks: usize = args.get(2).map(|s| s.parse().unwrap()).unwrap_or(2);
    let yields: usize = args.get(3).map(|s| s.parse().unwrap()).unwrap_or(100);
    eprintln!("start workers={workers} tasks={tasks} yields={yields}");
    let rt = Runtime::builder().worker_threads(workers).build();
    let total = rt.block_on(move |ctx: &mut Context| {
        let counter = std::sync::Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..tasks {
            let c = counter.clone();
            handles.push(ctx.spawn(move |ctx: &mut Context| {
                for _ in 0..yields {
                    ctx.yield_now();
                }
                c.fetch_add(1, Ordering::SeqCst);
            }));
        }
        for handle in handles {
            handle.join().wait(ctx).unwrap();
        }
        counter.load(Ordering::SeqCst)
    });
    eprintln!("done {total}");
}
