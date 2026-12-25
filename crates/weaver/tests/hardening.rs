use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use weaver::io::fs;
use weaver::io::net::{Shutdown, TcpListener, TcpStream};
use weaver::prelude::*;
use weaver::select;

static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "weaver-hardening-{}-{}-{}",
        tag,
        std::process::id(),
        n
    ))
}

#[test]
fn fs_stress_cancel_timeout_and_recovery() {
    let dir = temp_dir("fs-stress");
    std::fs::create_dir_all(&dir).unwrap();
    let rt = Runtime::builder()
        .worker_threads(4)
        .max_blocking_threads(8)
        .build();
    rt.block_on({
        let dir = dir.clone();
        move |ctx: &mut Context| {
            let mut handles = Vec::new();
            for task in 0..16u32 {
                let dir = dir.clone();
                handles.push(ctx.spawn(move |ctx: &mut Context| {
                    let path = dir.join(format!("task-{task}.txt"));
                    let mut state = 0x1234_5678u32 ^ task;
                    for i in 0..20u32 {
                        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                        let contents = format!("{task}-{i}");
                        match state % 4 {
                            0 => {
                                fs::write(ctx, &path, contents.as_bytes())
                                    .wait(ctx)
                                    .unwrap();
                            }
                            1 => {
                                // Lazy write arm that may never be registered.
                                let _ = select!(ctx,
                                    r = fs::write(ctx, &path, contents.as_bytes()) => { let _ = r; }
                                    _ = ctx.sleep(Duration::ZERO) => {}
                                );
                            }
                            2 => {
                                // Submitted job may win, time out, or be dropped.
                                let _ = select!(ctx,
                                    r = fs::read(ctx, &path) => { let _ = r; }
                                    _ = ctx.sleep(Duration::from_millis(1)) => {}
                                );
                            }
                            _ => {
                                let _ = fs::try_exists(ctx, &path).wait(ctx);
                            }
                        }
                    }
                }));
            }
            for handle in handles {
                handle.join().wait(ctx).unwrap();
            }

            // The worker pool and filesystem API remain healthy.
            let probe = dir.join("probe.txt");
            fs::write(ctx, &probe, b"ok").wait(ctx).unwrap();
            assert_eq!(fs::read(ctx, &probe).wait(ctx).unwrap(), b"ok");
        }
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn fs_saturated_pool_cancels_queued_jobs() {
    let dir = temp_dir("fs-saturated");
    std::fs::create_dir_all(&dir).unwrap();
    let rt = Runtime::builder()
        .worker_threads(2)
        .max_blocking_threads(1)
        .build();
    rt.block_on({
        let dir = dir.clone();
        move |ctx: &mut Context| {
            // Occupy the only blocking thread so fs jobs stay queued.
            let busy = ctx.spawn_blocking(|| {
                std::thread::sleep(Duration::from_millis(250));
            });
            ctx.sleep(Duration::from_millis(20)).wait(ctx);

            for i in 0..12u32 {
                let file = dir.join(format!("queued-{i}.txt"));
                let timed_out = select!(ctx,
                    _w = fs::write(ctx, &file, b"nope") => { false }
                    _ = ctx.sleep(Duration::from_millis(2)) => { true }
                );
                assert!(timed_out, "queue timeout should win while the pool is busy");
            }

            busy.join().wait(ctx).unwrap();
            // Let the pool worker drain the cancelled queued jobs.
            ctx.sleep(Duration::from_millis(80)).wait(ctx);
            for i in 0..12u32 {
                let file = dir.join(format!("queued-{i}.txt"));
                assert!(!file.exists(), "cancelled queued fs job must be skipped");
            }
        }
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn select_tokens_and_scope_shutdown_stress() {
    let rt = Runtime::builder().worker_threads(4).build();
    rt.block_on(|ctx: &mut Context| {
        for round in 0..20u32 {
            let (tx, rx) = unbounded::<u32>();
            let token = CancelToken::new();
            let mut handles = Vec::new();
            for task in 0..8u32 {
                let tx = tx.clone();
                let rx = rx.clone();
                let token = token.clone();
                handles.push(ctx.spawn(move |ctx: &mut Context| {
                    let mut state = 0x9e37_79b9u32 ^ round ^ task.wrapping_mul(7919);
                    for i in 0..12u32 {
                        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                        match state % 5 {
                            0 => {
                                let _ = tx.send(i).wait(ctx);
                            }
                            1 => {
                                let _ = select!(ctx,
                                    v = rx.recv() => { let _ = v; }
                                    _ = ctx.sleep(Duration::ZERO) => {}
                                );
                            }
                            2 => {
                                let _ = select!(ctx,
                                    v = rx.recv() => { let _ = v; }
                                    _ = token.cancelled() => {}
                                    _ = ctx.sleep(Duration::from_millis(1)) => {}
                                );
                            }
                            3 => {
                                ctx.yield_now();
                            }
                            _ => {
                                let _ = tx.send(i).wait(ctx);
                            }
                        }
                    }
                }));
            }
            drop(tx);
            drop(rx);
            if round % 2 == 0 {
                token.cancel();
            }
            for handle in handles {
                handle.join().wait(ctx).unwrap();
            }
        }

        // Repeatedly force-cancel tasks parked on timers/selects.
        for round in 0..60u32 {
            let task = ctx.spawn(move |ctx: &mut Context| {
                let _ = round;
                loop {
                    let _ = select!(ctx,
                        _ = ctx.sleep(Duration::from_millis(2)) => {}
                        _ = ctx.sleep(Duration::from_millis(3)) => {}
                    );
                }
            });
            ctx.yield_now();
            task.cancel();
            assert!(matches!(
                task.join().wait(ctx),
                Err(JoinError::Cancelled)
            ));
        }

        // Scoped children cancelled/dropped under load drain cleanly.
        for round in 0..20u32 {
            let result = ctx.scope(|scope, ctx: &mut Context| {
                for i in 0..6u32 {
                    scope.spawn(move |ctx: &mut Context| {
                        let _ = select!(ctx,
                            _ = ctx.sleep(Duration::from_millis((i % 3) as u64 + 1)) => {}
                            _ = ctx.sleep(Duration::from_millis(50)) => {}
                        );
                        round + i
                    });
                }
                ctx.yield_now();
                round
            });
            assert_eq!(result, round);
        }
    });
}

#[test]
fn tcp_echo_load_with_timeouts_and_cancelled_reads() {
    let rt = Runtime::builder().worker_threads(4).build();
    rt.block_on(|ctx: &mut Context| {
        let listener = TcpListener::bind(ctx, ("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let clients = 24u32;

        let server = ctx.spawn(move |ctx: &mut Context| {
            let mut handlers = Vec::new();
            for _ in 0..clients {
                let (stream, _) = listener.accept().wait(ctx).unwrap();
                handlers.push(ctx.spawn(move |ctx: &mut Context| {
                    let mut buf = [0u8; 32];
                    loop {
                        let n = select!(ctx,
                            n = stream.read(&mut buf) => { n.unwrap() }
                            _ = ctx.sleep(Duration::from_secs(5)) => { panic!("server read timeout") }
                        );
                        if n == 0 {
                            break;
                        }
                        stream.write_all(ctx, &buf[..n]).unwrap();
                    }
                }));
            }
            for handle in handlers {
                handle.join().wait(ctx).unwrap();
            }
        });

        let mut client_handles = Vec::new();
        for client in 0..clients {
            client_handles.push(ctx.spawn(move |ctx: &mut Context| {
                let stream = TcpStream::connect(ctx, addr).unwrap();
                for j in 0..4u32 {
                    // Occasionally race the write against an immediate timer
                    // (lazy arms must not corrupt stream state).
                    if j == 2 {
                        let _ = select!(ctx,
                            r = stream.write(b"") => { let _ = r; }
                            _ = ctx.sleep(Duration::ZERO) => {}
                        );
                    }
                    let msg = format!("client-{client}-{j}");
                    stream.write_all(ctx, msg.as_bytes()).unwrap();
                    let mut data = vec![0u8; msg.len()];
                    let n = select!(ctx,
                        n = stream.read(&mut data) => { n.unwrap() }
                        _ = ctx.sleep(Duration::from_secs(5)) => { panic!("client read timeout") }
                    );
                    assert_eq!(n, msg.len());
                    assert_eq!(&data[..n], msg.as_bytes());
                }

                // Race a pending read against an already-ready timer: no
                // readiness waiter should be left behind.
                let mut tmp = [0u8; 1];
                let _ = select!(ctx,
                    _n = stream.read(&mut tmp) => {}
                    _ = ctx.sleep(Duration::ZERO) => {}
                );
                // Also register a real read waiter and cancel it via timeout.
                let _ = select!(ctx,
                    _n = stream.read(&mut tmp) => {}
                    _ = ctx.sleep(Duration::from_millis(1)) => {}
                );
                stream.shutdown(Shutdown::Write).unwrap();
                client
            }));
        }

        for (i, handle) in client_handles.into_iter().enumerate() {
            assert_eq!(handle.join().wait(ctx).unwrap(), i as u32);
        }
        server.join().wait(ctx).unwrap();
    });
}

#[test]
fn runtime_shutdown_with_pending_blocking_work_does_not_hang() {
    let dir = temp_dir("shutdown");
    std::fs::create_dir_all(&dir).unwrap();
    let rt = Runtime::builder()
        .worker_threads(2)
        .max_blocking_threads(2)
        .build();
    let finished = Arc::new(AtomicUsize::new(0));
    rt.block_on({
        let dir = dir.clone();
        let finished = finished.clone();
        move |ctx: &mut Context| {
            for task in 0..8u32 {
                let dir = dir.clone();
                ctx.spawn(move |ctx: &mut Context| {
                    for i in 0..10u32 {
                        let path = dir.join(format!("pending-{task}-{i}.txt"));
                        let _ = fs::write(ctx, &path, b"x").wait(ctx);
                    }
                });
            }
            let f = finished.clone();
            ctx.spawn_blocking(move || {
                std::thread::sleep(Duration::from_millis(150));
                f.fetch_add(1, Ordering::SeqCst);
            });
            ctx.sleep(Duration::from_millis(10)).wait(ctx);
        }
    });

    let start = Instant::now();
    drop(rt);
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "runtime shutdown waited too long: {:?}",
        start.elapsed()
    );
    // The already-running detached blocking job still finishes.
    let deadline = Instant::now() + Duration::from_secs(2);
    while finished.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(finished.load(Ordering::SeqCst), 1);
    let _ = std::fs::remove_dir_all(&dir);
}
