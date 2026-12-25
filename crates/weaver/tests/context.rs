//! Current-task context tests: implicit blocking from plain traits/functions
//! and the cold panic outside a weaver task.

use std::time::Duration;

use weaver::prelude::*;

trait Doubler {
    fn double(&self, x: u32) -> u32;
}

struct SlowDoubler;

impl Doubler for SlowDoubler {
    // A normal trait method without any context parameter can block
    // cooperatively because the runtime resolves the current task internally.
    fn double(&self, x: u32) -> u32 {
        sleep(Duration::from_millis(1)).wait();
        spawn_blocking(move || x * 2).join().wait().unwrap()
    }
}

#[test]
fn plain_trait_method_can_block() {
    let rt = Runtime::builder().worker_threads(2).build();
    let out = rt.block_on(|| {
        let d = SlowDoubler;
        let first = d.double(21);
        // Also works after a suspend/migration point.
        let second = spawn(move || d.double(5)).join().wait().unwrap();
        first + second
    });
    assert_eq!(out, 42 + 10);
}

#[test]
fn wait_and_spawn_outside_a_task_panic() {
    let (_tx, rx) = unbounded::<u32>();
    let wait = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = rx.recv().wait();
    }));
    assert!(wait.is_err(), "wait() outside a task must panic");

    let spawn = std::panic::catch_unwind(|| {
        let _ = weaver::spawn(|| 1u32);
    });
    assert!(spawn.is_err(), "spawn() outside a task must panic");
}
