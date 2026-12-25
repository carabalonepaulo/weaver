//! `#[weaver::main]` example: a blocking-style `main` wrapped in a runtime.

use weaver::prelude::*;

#[weaver::main(worker_threads = 2)]
fn main(ctx: &mut Context) {
    let (tx, rx) = unbounded::<u32>();
    let producer = ctx.spawn(move |ctx: &mut Context| {
        for i in 1..=4 {
            tx.send(i).wait(ctx).unwrap();
        }
    });
    let consumer = ctx.spawn(move |ctx: &mut Context| {
        let mut sum = 0;
        while let Some(v) = rx.recv().wait(ctx) {
            sum += v;
        }
        sum
    });
    producer.join().wait(ctx).unwrap();
    println!("sum = {}", consumer.join().wait(ctx).unwrap());
}
