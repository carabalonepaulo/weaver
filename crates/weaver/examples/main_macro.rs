//! `#[weaver::main]` example: a blocking-style `main` wrapped in a runtime.

use weaver::prelude::*;

#[weaver::main(worker_threads = 2)]
fn main() {
    let (tx, rx) = unbounded::<u32>();
    let producer = spawn(move || {
        for i in 1..=4 {
            tx.send(i).wait().unwrap();
        }
    });
    let consumer = spawn(move || {
        let mut sum = 0;
        while let Some(v) = rx.recv().wait() {
            sum += v;
        }
        sum
    });
    producer.join().wait().unwrap();
    println!("sum = {}", consumer.join().wait().unwrap());
}
