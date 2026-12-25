//! # weaver
//!
//! Stackful coroutines for Rust with a M:N runtime, normal traits and
//! blocking-style primitives — no `async`/`await`.
//!
//! ```ignore
//! use weaver::prelude::*;
//!
//! let rt = Runtime::builder().worker_threads(1).build();
//! let (a, b) = rt.block_on(|ctx: &mut Context| {
//!     let (tx, rx) = unbounded::<i32>();
//!     let producer = ctx.spawn(move |ctx: &mut Context| {
//!         for i in 0..3 { tx.send(i).wait(ctx).unwrap(); }
//!         42
//!     });
//!     let consumer = ctx.spawn(move |ctx: &mut Context| {
//!         let mut sum = 0;
//!         while let Some(v) = rx.recv().wait(ctx) { sum += v; }
//!         sum
//!     });
//!     (producer.join().wait(ctx), consumer.join().wait(ctx))
//! });
//! assert_eq!(a.unwrap(), 42);
//! assert_eq!(b.unwrap(), 3);
//! # let _ = rt;
//! ```
//!
//! ## Operations and `select!`
//!
//! Every blocking action is an [`Operation`]: the primitive's verb method
//! returns a lightweight operation value (`rx.recv()`, `tx.send(v)`,
//! `sem.acquire()`, `token.cancelled()`, `sig.wait()`, `ctx.sleep(d)`, ...)
//! that either blocks the task with `.wait(ctx)` or becomes an arm of
//! `select!`:
//!
//! ```ignore
//! // blocking
//! let v = rx.recv().wait(ctx);
//! let permit = sem.acquire().wait(ctx);
//! let _ = ctx.sleep(Duration::from_millis(10)).wait(ctx);
//!
//! // select!
//! let out = select!(ctx,
//!     v = rx.recv() => { v.expect("value") }
//!     _ = token.cancelled() => { "cancelled" }
//!     _ = ctx.sleep(Duration::from_millis(50)) => { "timeout" }
//! );
//! ```
//!
//! Blocking `.wait(ctx)` is literally the select engine with one arm, so
//! blocking and `select!` share the same registration/handoff path. Arms are
//! separated by their body block (no commas needed). Branch expressions are
//! evaluated once; bodies are inlined, not closures, so `return`, `break` and
//! `continue` work as expected. Supports up to 16 arms.

pub use weaver_coro as coro;
pub use weaver_io as io;
pub use weaver_runtime::{
    BlockingHandle, Context, Join, JoinError, JoinHandle, Runtime, RuntimeBuilder, Scope,
    ScopedJoinHandle, Sleep, join_any, join_many,
};
pub use weaver_sync as sync;
pub use weaver_macros::main;
pub use weaver_sync_core as sync_core;
pub use weaver_sync_core::{Complete, Operation};

pub use weaver_sync::{
    Acquire, BroadcastRecv, Broadcaster, Cancelled, CancelToken, Closed, Lock, Mutex,
    MutexGuard, OneShotRecv, OneShotReceiver, OneShotSender, Permit, Recv, Receiver, Send,
    SendError, Sender, Semaphore, Signal, SignalWait, Subscription, WaitGroup, WaitGroupWait,
    bounded, oneshot, unbounded,
};

/// Common imports.
pub mod prelude {
    pub use weaver_runtime::{
        Context, JoinError, JoinHandle, Runtime, RuntimeBuilder, Scope, ScopedJoinHandle, join_any,
        join_many,
    };
    pub use weaver_sync::{
        Broadcaster, CancelToken, Closed, Mutex, Semaphore, Signal, WaitGroup, bounded,
        oneshot, unbounded,
    };
    pub use weaver_sync_core::{Complete, Operation};
}

#[doc(hidden)]
pub mod __private {
    pub use weaver_sync_core::{Operation, OperationDyn, Park, ParkAction, Waker, select};
}

#[doc(hidden)]
#[macro_export]
macro_rules! __weaver_select_parse {
    (@parse $ctx:expr, [$($idx:tt)*], [$($acc:tt)*], ) => {
        $crate::__weaver_select_emit!($ctx, [$($acc)*])
    };
    (@parse $ctx:expr, [$idx:tt $($rest_idx:tt)*], [$($acc:tt)*], $var:pat = $branch:expr => $body:block $($rest:tt)*) => {
        $crate::__weaver_select_parse!(
            @parse $ctx, [$($rest_idx)*],
            [$($acc)* [ $idx [$var] [$branch] [$body] ]],
            $($rest)*
        )
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __weaver_select_emit {
    ($ctx:expr, [ $( [ $idx:tt [$var:pat] [$branch:expr] [$body:block] ] )* ]) => {{
        let mut __weaver_branches = Some(( $( $branch, )* ));
        let __weaver_winner = {
            let __weaver_tuple = __weaver_branches.as_mut().unwrap();
            let mut __weaver_arms = [
                $( &mut __weaver_tuple.$idx as &mut dyn $crate::__private::OperationDyn, )*
            ];
            $crate::__private::select($ctx, &mut __weaver_arms)
        };
        match __weaver_winner {
            $(
                $idx => {
                    #[allow(unused_variables)]
                    let $var = {
                        let __weaver_tuple = __weaver_branches.as_mut().unwrap();
                        $crate::__private::Operation::take_output(&mut __weaver_tuple.$idx)
                    };
                    // Drop the operations (releasing any borrows they hold on
                    // locals, e.g. `&mut buf` from a read operation) before
                    // running the winning body.
                    drop(__weaver_branches);
                    $body
                }
            )*
            _ => unreachable!("select! winner out of range"),
        }
    }};
}

/// Waits until one operation is ready (in order) and runs its body with the
/// operation output bound to the arm pattern. See the crate docs for syntax.
#[macro_export]
macro_rules! select {
    ($ctx:expr $(,)?) => {
        compile_error!("select! requires at least one arm")
    };
    ($ctx:expr, $($arms:tt)+) => {
        $crate::__weaver_select_parse!(
            @parse $ctx, [0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15],
            [], $($arms)+
        )
    };
}
