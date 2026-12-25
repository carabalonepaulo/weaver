use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use weaver::io::fs;
use weaver::prelude::*;
use weaver::select;

fn on1<R: Send + 'static>(f: impl FnOnce(&mut Context) -> R + Send + 'static) -> R {
    let rt = Runtime::builder().worker_threads(1).build();
    rt.block_on(f)
}

static TEMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "weaver-io-test-{}-{}-{}",
        tag,
        std::process::id(),
        n
    ))
}

#[test]
fn spawn_blocking_returns_value_and_reports_panic() {
    on1(|ctx: &mut Context| {
        let v = ctx
            .spawn_blocking(|| {
                std::thread::sleep(Duration::from_millis(5));
                42
            })
            .join()
            .wait(ctx)
            .unwrap();
        assert_eq!(v, 42);

        let err = ctx
            .spawn_blocking(|| -> i32 { panic!("block boom") })
            .join()
            .wait(ctx)
            .unwrap_err();
        assert!(matches!(err, JoinError::Panicked(_)));
    });
}

#[test]
fn spawn_blocking_select_with_timeout() {
    on1(|ctx: &mut Context| {
        let h = ctx.spawn_blocking(|| {
            std::thread::sleep(Duration::from_millis(60));
            7
        });
        let which = select!(ctx,
            v = h.join() => { format!("done {:?}", v.map(|x| x).unwrap()) }
            _ = ctx.sleep(Duration::from_millis(5)) => { "timeout".to_string() }
        );
        assert_eq!(which, "timeout");
    });
}

#[test]
fn spawn_blocking_cancel_while_waiting() {
    let rt = Runtime::builder()
        .worker_threads(1)
        .max_blocking_threads(4)
        .build();
    let done = Arc::new(AtomicUsize::new(0));
    let finished = rt.block_on({
        let done = done.clone();
        move |ctx: &mut Context| {
            let d = done.clone();
            let target = ctx.spawn(move |ctx: &mut Context| {
                let _ = ctx
                    .spawn_blocking(move || {
                        std::thread::sleep(Duration::from_millis(40));
                        d.fetch_add(1, Ordering::SeqCst);
                    })
                    .join()
                    .wait(ctx);
            });
            ctx.sleep(Duration::from_millis(10)).wait(ctx);
            target.cancel();
            let res = target.join().wait(ctx);
            assert!(matches!(res, Err(JoinError::Cancelled)));
            // Job is still running on its blocking thread (cancellation does
            // not abort an in-flight syscall); runtime shutdown must not wait
            // for detached blocking jobs.
            done.load(Ordering::SeqCst)
        }
    });
    assert_eq!(finished, 0);
    drop(rt);
    // Give the detached blocking job time to finish cleanly.
    std::thread::sleep(Duration::from_millis(60));
    assert_eq!(done.load(Ordering::SeqCst), 1);
}

#[test]
fn fs_roundtrip_and_metadata() {
    let dir = temp_dir("roundtrip");
    on1({
        let dir = dir.clone();
        move |ctx: &mut Context| {
            fs::create_dir_all(ctx, &dir).wait(ctx).unwrap();
            let file = dir.join("hello.txt");
            fs::write(ctx, &file, b"hello world").wait(ctx).unwrap();
            assert_eq!(
                fs::read(ctx, &file).wait(ctx).unwrap(),
                b"hello world"
            );
            assert_eq!(
                fs::read_to_string(ctx, &file).wait(ctx).unwrap(),
                "hello world"
            );
            assert!(fs::try_exists(ctx, &file).wait(ctx).unwrap());

            let meta = fs::metadata(ctx, &file).wait(ctx).unwrap();
            assert!(meta.is_file());
            assert_eq!(meta.len(), 11);

            // Open with write+read, overwrite, seek back and read.
            let mut opts = fs::OpenOptions::new();
            opts.read(true).write(true).truncate(true);
            let f = opts.open(ctx, &file).wait(ctx).unwrap();
            f.write_all(b"abcdef").wait(ctx).unwrap();
            assert_eq!(f.seek(fs::SeekFrom::Start(2)).wait(ctx).unwrap(), 2);
            let mut buf = [0u8; 3];
            let n = f.read(&mut buf).wait(ctx).unwrap();
            assert_eq!(n, 3);
            assert_eq!(&buf, b"cde");
            f.seek(fs::SeekFrom::Start(0)).wait(ctx).unwrap();
            assert_eq!(f.read_to_end().wait(ctx).unwrap(), b"abcdef");
            assert_eq!(f.metadata().wait(ctx).unwrap().len(), 6);
            f.sync_all().wait(ctx).unwrap();

            // Rename, copy, remove.
            let file2 = dir.join("renamed.txt");
            fs::rename(ctx, &file, &file2).wait(ctx).unwrap();
            let file3 = dir.join("copy.txt");
            assert_eq!(fs::copy(ctx, &file2, &file3).wait(ctx).unwrap(), 6);
            fs::remove_file(ctx, &file).wait(ctx).unwrap_err(); // already renamed
            fs::remove_file(ctx, &file3).wait(ctx).unwrap();
        }
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn fs_read_dir_and_cleanup() {
    let dir = temp_dir("readdir");
    on1({
        let dir = dir.clone();
        move |ctx: &mut Context| {
            fs::create_dir_all(ctx, &dir).wait(ctx).unwrap();
            fs::write(ctx, dir.join("a.txt"), b"a").wait(ctx).unwrap();
            fs::write(ctx, dir.join("b.txt"), b"b").wait(ctx).unwrap();
            fs::create_dir(ctx, dir.join("sub")).wait(ctx).unwrap();

            let mut entries: Vec<String> = fs::read_dir(ctx, &dir)
                .wait(ctx)
                .unwrap()
                .into_iter()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .collect();
            entries.sort();
            assert_eq!(entries, vec!["a.txt", "b.txt", "sub"]);

            let sub = fs::read_dir(ctx, &dir)
                .wait(ctx)
                .unwrap()
                .into_iter()
                .find(|e| e.file_name() == "sub")
                .unwrap();
            assert!(sub.file_type().is_dir());

            fs::remove_dir_all(ctx, &dir).wait(ctx).unwrap();
            assert!(!fs::try_exists(ctx, &dir).wait(ctx).unwrap());
        }
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn fs_open_missing_returns_error() {
    let missing = temp_dir("missing").join("nope.txt");
    on1(move |ctx: &mut Context| {
        let err = fs::open(ctx, &missing).wait(ctx).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
    });
}

#[test]
fn fs_select_read_succeeds_and_timeout_zero_wins() {
    let dir = temp_dir("select");
    on1({
        let dir = dir.clone();
        move |ctx: &mut Context| {
            fs::create_dir_all(ctx, &dir).wait(ctx).unwrap();
            let file = dir.join("data.txt");
            fs::write(ctx, &file, b"payload").wait(ctx).unwrap();

            let got = select!(ctx,
                r = fs::read(ctx, &file) => { r.unwrap() }
                _ = ctx.sleep(Duration::from_secs(5)) => { panic!("unexpected timeout") }
            );
            assert_eq!(got, b"payload");

            // Timeout arm already ready wins before the lazy read arm is
            // ever registered; no blocking job is submitted.
            let timed_out = select!(ctx,
                _r = fs::read(ctx, &file) => { false }
                _ = ctx.sleep(Duration::ZERO) => { true }
            );
            assert!(timed_out);

            // Same for a write arm: an unregistered lazy op has no effect.
            let lazy_file = dir.join("lazy.txt");
            let timed_out = select!(ctx,
                _w = fs::write(ctx, &lazy_file, b"nope") => { false }
                _ = ctx.sleep(Duration::ZERO) => { true }
            );
            assert!(timed_out);
            assert!(!lazy_file.exists());

            // File ops don't need ctx at creation and work as select arms.
            let f = fs::open(ctx, &file).wait(ctx).unwrap();
            let mut buf = [0u8; 7];
            let n = select!(ctx,
                n = f.read(&mut buf) => { n.unwrap() }
                _ = ctx.sleep(Duration::from_secs(5)) => { panic!("unexpected timeout") }
            );
            assert_eq!(n, 7);
            assert_eq!(&buf, b"payload");
        }
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn fs_dropped_op_skips_unclaimed_job() {
    let rt = Runtime::builder()
        .worker_threads(1)
        .max_blocking_threads(1)
        .build();
    let dir = temp_dir("skip");
    let file = dir.join("should-not-exist.txt");
    rt.block_on({
        let dir = dir.clone();
        let file = file.clone();
        move |ctx: &mut Context| {
            fs::create_dir_all(ctx, &dir).wait(ctx).unwrap();

            // Occupy the single blocking thread so the next job stays queued.
            let busy = ctx.spawn_blocking(|| {
                std::thread::sleep(Duration::from_millis(80));
            });
            ctx.sleep(Duration::from_millis(10)).wait(ctx);

            // Both arms park: the write op is registered/submitted to the
            // busy pool, then the timeout wins and drops it while the job is
            // still queued; the worker must skip the closure when claimed
            // later fails its CAS Pending -> Claimed.
            let timed_out = select!(ctx,
                _w = fs::write(ctx, &file, b"nope") => { false }
                _ = ctx.sleep(Duration::from_millis(10)) => { true }
            );
            assert!(timed_out);
            busy.join().wait(ctx).unwrap();

            // Queued cancelled job is picked and skipped right after `busy`.
            ctx.sleep(Duration::from_millis(30)).wait(ctx);
            assert!(!file.exists(), "cancelled queued fs job should be skipped");
        }
    });
    let _ = std::fs::remove_dir_all(&dir);
}
