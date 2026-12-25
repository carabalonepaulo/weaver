//! `#[weaver::main]` expansion tests.

use weaver::prelude::*;

#[weaver::main]
fn trivial() -> u32 {
    42
}

#[weaver::main]
fn no_param() -> usize {
    9
}

#[weaver::main]
fn with_runtime() -> u32 {
    let (tx, rx) = unbounded::<u32>();
    let producer = spawn(move || {
        for i in 0..4 {
            tx.send(i).wait().unwrap();
        }
    });
    let mut sum = 0;
    while let Some(v) = rx.recv().wait() {
        sum += v;
    }
    producer.join().wait().unwrap();
    let blocking = spawn_blocking(|| 5u32).join().wait().unwrap();
    sum + blocking
}

#[weaver::main(worker_threads = 2, max_blocking_threads = 8)]
fn with_options() -> Result<u32, &'static str> {
    let a = spawn(|| 1u32);
    let b = spawn(|| 2u32);
    let total = a.join().wait().unwrap() + b.join().wait().unwrap();
    if total == 3 {
        Ok(total)
    } else {
        Err("bad sum")
    }
}

#[weaver::main(crate = "weaver")]
fn explicit_crate_path() -> u8 {
    3
}

#[test]
fn main_macro_variants() {
    assert_eq!(trivial(), 42);
    assert_eq!(no_param(), 9);
    assert_eq!(with_runtime(), 6 + 5);
    assert_eq!(with_options(), Ok(3));
    assert_eq!(explicit_crate_path(), 3);
}
