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
        move || {
            let mut handles = Vec::new();
            for task in 0..16u32 {
                let dir = dir.clone();
                handles.push(spawn(move || {
                    let path = dir.join(format!("task-{task}.txt"));
                    let mut state = 0x1234_5678u32 ^ task;
                    for i in 0..20u32 {
                        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                        let contents = format!("{task}-{i}");
                        match state % 4 {
                            0 => {
                                fs::write(&path, contents.as_bytes())
                                    .wait()
                                    .unwrap();
                            }
                            1 => {
                                // Lazy write arm that may never be registered.
                                let _ = select! {r = fs::write(&path, contents.as_bytes()) => { let _ = r; }
                                    _ = sleep(Duration::ZERO) => {}
};
                            }
                            2 => {
                                // Submitted job may win, time out, or be dropped.
                                let _ = select! {r = fs::read(&path) => { let _ = r; }
                                    _ = sleep(Duration::from_millis(1)) => {}
};
                            }
                            _ => {
                                let _ = fs::try_exists(&path).wait();
                            }
                        }
                    }
                }));
            }
            for handle in handles {
                handle.join().wait().unwrap();
            }

            // The worker pool and filesystem API remain healthy.
            let probe = dir.join("probe.txt");
            fs::write(&probe, b"ok").wait().unwrap();
            assert_eq!(fs::read(&probe).wait().unwrap(), b"ok");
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
        move || {
            // Occupy the only blocking thread so fs jobs stay queued.
            let busy = spawn_blocking(|| {
                std::thread::sleep(Duration::from_millis(250));
            });
            sleep(Duration::from_millis(20)).wait();

            for i in 0..12u32 {
                let file = dir.join(format!("queued-{i}.txt"));
                let timed_out = select! {_w = fs::write(&file, b"nope") => { false }
                                    _ = sleep(Duration::from_millis(2)) => { true }
                };
                assert!(timed_out, "queue timeout should win while the pool is busy");
            }

            busy.join().wait().unwrap();
            // Let the pool worker drain the cancelled queued jobs.
            sleep(Duration::from_millis(80)).wait();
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
    rt.block_on(|| {
        for round in 0..20u32 {
            let (tx, rx) = unbounded::<u32>();
            let token = CancelToken::new();
            let mut handles = Vec::new();
            for task in 0..8u32 {
                let tx = tx.clone();
                let rx = rx.clone();
                let token = token.clone();
                handles.push(spawn(move || {
                    let mut state = 0x9e37_79b9u32 ^ round ^ task.wrapping_mul(7919);
                    for i in 0..12u32 {
                        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                        match state % 5 {
                            0 => {
                                let _ = tx.send(i).wait();
                            }
                            1 => {
                                let _ = select! {v = rx.recv() => { let _ = v; }
                                    _ = sleep(Duration::ZERO) => {}
};
                            }
                            2 => {
                                let _ = select! {v = rx.recv() => { let _ = v; }
                                    _ = token.cancelled() => {}
                                    _ = sleep(Duration::from_millis(1)) => {}
};
                            }
                            3 => {
                                yield_now();
                            }
                            _ => {
                                let _ = tx.send(i).wait();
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
                handle.join().wait().unwrap();
            }
        }

        // Repeatedly force-cancel tasks parked on timers/selects.
        for round in 0..60u32 {
            let task = spawn(move || {
                let _ = round;
                loop {
                    let _ = select! {_ = sleep(Duration::from_millis(2)) => {}
                                            _ = sleep(Duration::from_millis(3)) => {}
                    };
                }
            });
            yield_now();
            task.cancel();
            assert!(matches!(task.join().wait(), Err(JoinError::Cancelled)));
        }

        // Scoped children cancelled/dropped under load drain cleanly.
        for round in 0..20u32 {
            let result = scope(|scope| {
                for i in 0..6u32 {
                    scope.spawn(move || {
                        let _ = select! {_ = sleep(Duration::from_millis((i % 3) as u64 + 1)) => {}
                                                    _ = sleep(Duration::from_millis(50)) => {}
                        };
                        round + i
                    });
                }
                yield_now();
                round
            });
            assert_eq!(result, round);
        }
    });
}

#[test]
fn tcp_echo_load_with_timeouts_and_cancelled_reads() {
    let rt = Runtime::builder().worker_threads(4).build();
    rt.block_on(|| {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let clients = 24u32;

        let server = spawn(move || {
            let mut handlers = Vec::new();
            for _ in 0..clients {
                let (stream, _) = listener.accept().wait().unwrap();
                handlers.push(spawn(move || {
                    let mut buf = [0u8; 32];
                    loop {
                        let n = select! {n = stream.read(&mut buf) => { n.unwrap() }
                            _ = sleep(Duration::from_secs(5)) => { panic!("server read timeout") }
};
                        if n == 0 {
                            break;
                        }
                        stream.write_all(&buf[..n]).unwrap();
                    }
                }));
            }
            for handle in handlers {
                handle.join().wait().unwrap();
            }
        });

        let mut client_handles = Vec::new();
        for client in 0..clients {
            client_handles.push(spawn(move || {
                let stream = TcpStream::connect(addr).unwrap();
                for j in 0..4u32 {
                    // Occasionally race the write against an immediate timer
                    // (lazy arms must not corrupt stream state).
                    if j == 2 {
                        let _ = select! {r = stream.write(b"") => { let _ = r; }
                            _ = sleep(Duration::ZERO) => {}
};
                    }
                    let msg = format!("client-{client}-{j}");
                    stream.write_all(msg.as_bytes()).unwrap();
                    let mut data = vec![0u8; msg.len()];
                    let n = select! {n = stream.read(&mut data) => { n.unwrap() }
                        _ = sleep(Duration::from_secs(5)) => { panic!("client read timeout") }
};
                    assert_eq!(n, msg.len());
                    assert_eq!(&data[..n], msg.as_bytes());
                }

                // Race a pending read against an already-ready timer: no
                // readiness waiter should be left behind.
                let mut tmp = [0u8; 1];
                let _ = select! {_n = stream.read(&mut tmp) => {}
                    _ = sleep(Duration::ZERO) => {}
};
                // Also register a real read waiter and cancel it via timeout.
                let _ = select! {_n = stream.read(&mut tmp) => {}
                    _ = sleep(Duration::from_millis(1)) => {}
};
                stream.shutdown(Shutdown::Write).unwrap();
                client
            }));
        }

        for (i, handle) in client_handles.into_iter().enumerate() {
            assert_eq!(handle.join().wait().unwrap(), i as u32);
        }
        server.join().wait().unwrap();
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
        move || {
            for task in 0..8u32 {
                let dir = dir.clone();
                spawn(move || {
                    for i in 0..10u32 {
                        let path = dir.join(format!("pending-{task}-{i}.txt"));
                        let _ = fs::write(&path, b"x").wait();
                    }
                });
            }
            let f = finished.clone();
            spawn_blocking(move || {
                std::thread::sleep(Duration::from_millis(150));
                f.fetch_add(1, Ordering::SeqCst);
            });
            sleep(Duration::from_millis(10)).wait();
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
