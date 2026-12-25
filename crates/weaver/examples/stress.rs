// Bounded-channel ping-pong stress: producer sends N values, main receives.
//
//   cargo run --release -p weaver --example stress -- <workers> <n>

use weaver::prelude::*;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let workers: usize = args.get(1).map(|s| s.parse().unwrap()).unwrap_or(4);
    let n: usize = args.get(2).map(|s| s.parse().unwrap()).unwrap_or(10_000);
    eprintln!("start workers={workers} n={n}");
    let rt = Runtime::builder().worker_threads(workers).build();
    let got = rt.block_on(move |ctx: &mut Context| {
        let (tx, rx) = bounded::<i32>(1);
        let h = ctx.spawn(move |ctx: &mut Context| {
            for i in 0..n {
                tx.send(i as i32).wait(ctx).unwrap();
            }
        });
        let mut count = 0usize;
        while rx.recv().wait(ctx).is_some() {
            count += 1;
        }
        h.join().wait(ctx).unwrap();
        count
    });
    eprintln!("done {got}");
}
