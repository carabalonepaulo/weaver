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
fn with_ctx(ctx: &mut Context) -> u32 {
    let (tx, rx) = unbounded::<u32>();
    let producer = ctx.spawn(move |ctx: &mut Context| {
        for i in 0..4 {
            tx.send(i).wait(ctx).unwrap();
        }
    });
    let mut sum = 0;
    while let Some(v) = rx.recv().wait(ctx) {
        sum += v;
    }
    producer.join().wait(ctx).unwrap();
    let blocking = ctx.spawn_blocking(|| 5u32).join().wait(ctx).unwrap();
    sum + blocking
}

#[weaver::main(worker_threads = 2, max_blocking_threads = 8)]
fn with_options(ctx: &mut Context) -> Result<u32, &'static str> {
    let a = ctx.spawn(|_ctx: &mut Context| 1u32);
    let b = ctx.spawn(|_ctx: &mut Context| 2u32);
    let total = a.join().wait(ctx).unwrap() + b.join().wait(ctx).unwrap();
    if total == 3 { Ok(total) } else { Err("bad sum") }
}

#[allow(unused_mut)]
#[weaver::main]
fn mut_ctx(mut ctx: &mut Context) -> i32 {
    ctx.yield_now();
    7
}

#[weaver::main(crate = "weaver")]
fn explicit_crate_path() -> u8 {
    3
}

#[test]
fn main_macro_variants() {
    assert_eq!(trivial(), 42);
    assert_eq!(no_param(), 9);
    assert_eq!(with_ctx(), 6 + 5);
    assert_eq!(with_options(), Ok(3));
    assert_eq!(mut_ctx(), 7);
    assert_eq!(explicit_crate_path(), 3);
}
