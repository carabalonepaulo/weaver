# weaver

`weaver` is a stackful coroutine runtime for Rust with an M:N work-stealing
scheduler and blocking-style primitives built on a small `Operation`
abstraction. There is no `async`/`await`: tasks are plain functions that
suspend inside blocking calls, and concurrency is expressed with ordinary
traits, closures and a `select!` macro.

The runtime provides migratable tasks (`Send`) and pinned `spawn_local` tasks,
cooperative cancellation via user-owned `CancelToken`s and forced cancellation
via unwind, structured scopes, timers, a blocking thread pool, non-blocking
sockets driven by a dedicated reactor thread, and a filesystem API backed by
the blocking pool.

## Workspace

| Crate | Purpose |
|---|---|
| `weaver-coro` | Stackful coroutines: stack pool with guard pages, context switching, migration, forced cancellation. |
| `weaver-sync-core` | `Operation` contract, `Park`/`Waker` wake protocol, wait queues and the `select` engine. |
| `weaver-sync` | Channels, oneshot, broadcast, signal, semaphore, mutex, wait group and `CancelToken`. |
| `weaver-runtime` | `Runtime`, work-stealing scheduler, timers, spawn/join/scope and the blocking pool. |
| `weaver-io` | Socket operations on a `polling` reactor, filesystem operations on the blocking pool, and `Ticker`. |
| `weaver-macros` | The `#[weaver::main]` entry-point attribute macro. |
| `weaver` | Facade crate: prelude, re-exports and the `select!` macro. |

## Quick start

```rust
use weaver::prelude::*;
use weaver::select;

fn main() {
    let rt = Runtime::builder().worker_threads(2).build();

    let total = rt.block_on(|| {
        let (tx, rx) = unbounded::<i32>();

        let producer = spawn(move || {
            for i in 0..4 {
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
        consumer.join().wait().unwrap()
    });

    assert_eq!(total, 6);
}
```

## Core concepts

### Coroutines, tasks and the current task

- A task is a stackful coroutine that can suspend inside a blocking call and
  resume on any worker thread. Tasks are `Send` by default; `spawn_local`
  creates a pinned task that may capture `!Send` data and never migrates.
- There is no `Context` parameter to thread through functions. The runtime
  attaches the internal task context to the running coroutine, so
  `Operation::wait()`, `spawn`, `sleep`, `scope` and friends use the current
  task. Any function or trait method can block cooperatively.
- Calling runtime free functions or `.wait()` outside a weaver task panics;
  this check is always present (the cold panic path is out of line).
- The current-task pointer is internal runtime bookkeeping tied to the
  coroutine, not an application context. Don't rely on your own `thread_local!`
  state across a suspension point: the task may resume on a different worker
  thread.
- Don't block in `Drop` while unwinding (panic or forced cancellation). The
  runtime detects a suspension attempt while unwinding and fails fast.

### Operations and `select!`

Every blocking action returns a lightweight `Operation` value:

```rust
let v = rx.recv().wait();           // block until a value (or None)
let permit = sem.acquire().wait();  // acquire a semaphore permit
let _ = sleep(Duration::from_millis(10)).wait();
let _ = token.cancelled().wait();
```

`.wait()` is the select engine with a single arm. In `select!`, operations are
evaluated once and raced; the first ready arm wins, its output is bound to the
pattern and its body runs:

```rust
let result = select! {
    v = rx.recv() => { format!("value: {v:?}") }
    _ = token.cancelled() => { "cancelled".to_string() }
    _ = sleep(Duration::from_millis(100)) => { "timeout".to_string() }
};
```

- Arms are separated by their body block (no commas). Bodies are inlined, so
  `return`, `break` and `continue` work as expected; up to 16 arms.
- Branch operations are dropped before the winning body runs, so an arm may
  borrow locals (for example `n = stream.read(&mut buf) => { &buf[..n] }`).
- Implementing a custom primitive: implement `weaver::Operation` with
  `try_ready`, `register`, `complete` (returns `Complete::Ready`, or
  `Complete::Pending` to let the engine re-poll and re-register on a readiness
  hint), `unregister` and `take_output`. `Operation::wait_on(&mut dyn Park)` is
  the low-level explicit-park entry point; applications use `OperationExt::wait()`.

### Entry point macro

`#[weaver::main]` wraps a blocking-style entry point in a default runtime:

```rust
use weaver::prelude::*;

#[weaver::main]
fn main() -> std::io::Result<()> {
    let data = weaver::io::fs::read("hello.txt").wait()?;
    println!("{} bytes", data.len());
    Ok(())
}
```

The annotated function takes no parameters; the generated synchronous function
keeps its name, visibility and return type and runs the body with
`Runtime::block_on` (so the return type must be `Send + 'static`). Options:
`worker_threads = N`, `max_blocking_threads = N` and `crate = "path"` (alternate
path to the `weaver` crate). `async fn` and parameters are rejected: weaver
entry points are ordinary blocking-style functions.

### Cancellation and scopes

- **`CancelToken`**: cooperative cancellation flag (a direct user-owned
  handle, no hierarchy). `token.cancel()` wakes current and future
  `token.cancelled()` waiters. Race it with an operation using `select!`; to
  observe two cancellation sources, race two `token.cancelled()` arms.
- **Forced cancellation**: `JoinHandle::cancel()` (and `ScopedJoinHandle::cancel`)
  resumes the target task with a forced unwind, even if it is parked; drops run
  normally. Dropping a suspended coroutine cancels it as well.
- Tasks and scopes don't carry a cancellation token. Cooperative cancellation
  is user-owned: create a `CancelToken`, pass it explicitly to tasks/operations
  that should observe it, and cancel it yourself.
- **Scopes**: `scope(|scope| { ... })` creates child tasks that may borrow from
  the scope's environment. The scope waits for all children before returning
  and force-cancels/drains them if the parent is cancelled or panics.
  `Scope::spawn` closures take no arguments.
- `join_many(handles)` waits for every handle in order; `join_any(&mut handles)`
  waits for the first one and removes it from the vector.

### Blocking work and timers

- `spawn_blocking(f)` (inside a task) and `Runtime::spawn_blocking(f)` run
  closures on a lazily grown OS thread pool (`RuntimeBuilder::max_blocking_threads`,
  `blocking_thread_keep_alive`). The returned `JoinHandle` completes on a
  `JoinCell`; canceling the wait does not abort a running closure.
- `blocking_handle()` returns a cloneable `BlockingHandle` that can schedule
  blocking closures after the task is gone.
- `sleep(d)` returns a timer operation; there is no per-task timer thread.
  `yield_now()` reschedules the current task.

## Synchronization primitives

| Primitive | Description |
|---|---|
| `unbounded::<T>()` / `bounded::<T>(cap)` | Multi-producer/multi-consumer channels. `send(v)` and `recv()` return operations; closing the sender side wakes receivers. |
| `oneshot::<T>()` | Single-value, single-use channel (`send(v)`, `recv()`). |
| `Broadcaster<T>` | Fan-out where each subscriber has its own cursor (`subscribe()`, `recv()`). |
| `Signal` | One-shot broadcast wake-up that stays signalled (`notify()`, `wait()`). |
| `Semaphore` | Counting semaphore; `acquire()` returns a `Permit` released on drop. |
| `Mutex<T>` | Blocking mutex; `lock()` returns a guard whose `Drop` releases the lock. |
| `WaitGroup` | Counter with `add(n)`, `done()` and a `wait()` operation. |
| `CancelToken` | Cooperative cancellation flag (`cancel`/`is_cancelled`/`cancelled()`) with reusable wake-all waiters. |

## IO

### Sockets (`weaver::io`)

`weaver-io` registers sockets in a `polling` reactor driven by one dedicated
thread (`weaver-reactor`). Socket operations are single-syscall operations:

- `TcpListener::{bind, accept, try_accept, readable, local_addr}`
- `TcpStream::{connect, connect_addr, read, write, try_read, try_write,
  read_exact, write_all, readable, writable, shutdown, try_clone, set_nodelay,
  nodelay, peer_addr, local_addr}`
- `UdpSocket::{bind, recv_from, send_to, try_recv_from, try_send_to, readable,
  writable, local_addr}`

`accept()`, `read(&mut buf)`, `write(&[u8])`, `recv_from(&mut buf)` and
`send_to(&[u8], addr)` return operations, blocking via `.wait()` or racing
directly in `select!`:

```rust
use weaver::io::{TcpListener, TcpStream};
use weaver::prelude::*;
use weaver::select;

let listener = TcpListener::bind("127.0.0.1:0").unwrap();
let addr = listener.local_addr().unwrap();

let server = spawn(move || {
    let (stream, _peer) = listener.accept().wait().unwrap();
    let mut buf = [0u8; 4];
    let n = stream.read(&mut buf).wait().unwrap();
    stream.write_all(&buf[..n]).unwrap();
});

let client = TcpStream::connect(addr).unwrap();
client.write_all(b"ping").unwrap();

let mut reply = [0u8; 4];
let n = select! {
    n = client.read(&mut reply) => { n.unwrap() }
    _ = sleep(Duration::from_secs(5)) => { panic!("timeout") }
};
assert_eq!(&reply[..n], b"ping");
```

- `read_exact` and `write_all` are composite blocking helpers. Their
  `_with_cancel` variants take a `&CancelToken` and race each step against
  `token.cancelled()`, returning `ErrorKind::Interrupted` on cancel.
- `bind` and `connect` resolve DNS on the blocking pool; `connect_addr` accepts
  an already-resolved `SocketAddr`.
- Multiple operations may wait on the same socket concurrently (same or
  different directions); `readable()`/`writable()` remain as low-level
  readiness operations.

### Filesystem (`weaver::io::fs`)

Filesystem operations run on the runtime blocking pool and are exposed as
operations too:

```rust
use weaver::io::fs;

let data = fs::read("hello.txt").wait()?;
// or:
select! {
    r = fs::read("hello.txt") => { let bytes = r?; }
    _ = sleep(Duration::from_secs(1)) => { /* timeout */ }
};
```

- Free functions (`read`, `read_to_string`, `write`, `open`, `create`,
  `metadata`, `create_dir_all`, `remove_file`, `rename`, `copy`, `read_dir`,
  ...) return `Operation` values that schedule the blocking job lazily on the
  first `wait`/`select!` registration.
- `File` and `DirEntry` store a `BlockingHandle`, so `file.read(&mut buf)`,
  `file.write(data)`, `file.seek(pos)`, `file.metadata()`, `entry.metadata()`
  etc. return operations directly.
- Cancellation: operations are submitted lazily on the first `register`
  (when waited or selected). An operation dropped before registration never
  submits a job. Once submitted, dropping it before a pool worker claims the
  job skips the job; a job already claimed cannot be aborted, so it finishes on
  its pool thread and its result is dropped there (write-like operations may
  still complete after a timeout/cancel).

### Ticker

`weaver::io::Ticker` is a fixed-schedule repeating timer built on `sleep`:
the first tick happens after `period`, subsequent ticks keep the schedule
without drift, and missed periods are skipped instead of bursting. Use
`ticker.tick()` in a task; cancel it by cancelling the task or by racing in
`select!`.
