use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use weaver::io::fs;
use weaver::prelude::*;
use weaver::select;

fn on1<R: Send + 'static>(f: impl FnOnce() -> R + Send + 'static) -> R {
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
    on1(|| {
        let v = spawn_blocking(|| {
            std::thread::sleep(Duration::from_millis(5));
            42
        })
        .join()
        .wait()
        .unwrap();
        assert_eq!(v, 42);

        let err = spawn_blocking(|| -> i32 { panic!("block boom") })
            .join()
            .wait()
            .unwrap_err();
        assert!(matches!(err, JoinError::Panicked(_)));
    });
}

#[test]
fn spawn_blocking_select_with_timeout() {
    on1(|| {
        let h = spawn_blocking(|| {
            std::thread::sleep(Duration::from_millis(60));
            7
        });
        let which = select! {v = h.join() => { format!("done {:?}", v.map(|x| x).unwrap()) }
                    _ = sleep(Duration::from_millis(5)) => { "timeout".to_string() }
        };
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
        move || {
            let d = done.clone();
            let target = spawn(move || {
                let _ = spawn_blocking(move || {
                    std::thread::sleep(Duration::from_millis(40));
                    d.fetch_add(1, Ordering::SeqCst);
                })
                .join()
                .wait();
            });
            sleep(Duration::from_millis(10)).wait();
            target.cancel();
            let res = target.join().wait();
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
        move || {
            fs::create_dir_all(&dir).wait().unwrap();
            let file = dir.join("hello.txt");
            fs::write(&file, b"hello world").wait().unwrap();
            assert_eq!(fs::read(&file).wait().unwrap(), b"hello world");
            assert_eq!(fs::read_to_string(&file).wait().unwrap(), "hello world");
            assert!(fs::try_exists(&file).wait().unwrap());

            let meta = fs::metadata(&file).wait().unwrap();
            assert!(meta.is_file());
            assert_eq!(meta.len(), 11);

            // Open with write+read, overwrite, seek back and read.
            let mut opts = fs::OpenOptions::new();
            opts.read(true).write(true).truncate(true);
            let f = opts.open(&file).wait().unwrap();
            f.write_all(b"abcdef").wait().unwrap();
            assert_eq!(f.seek(fs::SeekFrom::Start(2)).wait().unwrap(), 2);
            let mut buf = [0u8; 3];
            let n = f.read(&mut buf).wait().unwrap();
            assert_eq!(n, 3);
            assert_eq!(&buf, b"cde");
            f.seek(fs::SeekFrom::Start(0)).wait().unwrap();
            assert_eq!(f.read_to_end().wait().unwrap(), b"abcdef");
            assert_eq!(f.metadata().wait().unwrap().len(), 6);
            f.sync_all().wait().unwrap();

            // Rename, copy, remove.
            let file2 = dir.join("renamed.txt");
            fs::rename(&file, &file2).wait().unwrap();
            let file3 = dir.join("copy.txt");
            assert_eq!(fs::copy(&file2, &file3).wait().unwrap(), 6);
            fs::remove_file(&file).wait().unwrap_err(); // already renamed
            fs::remove_file(&file3).wait().unwrap();
        }
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn fs_read_dir_and_cleanup() {
    let dir = temp_dir("readdir");
    on1({
        let dir = dir.clone();
        move || {
            fs::create_dir_all(&dir).wait().unwrap();
            fs::write(dir.join("a.txt"), b"a").wait().unwrap();
            fs::write(dir.join("b.txt"), b"b").wait().unwrap();
            fs::create_dir(dir.join("sub")).wait().unwrap();

            let mut entries: Vec<String> = fs::read_dir(&dir)
                .wait()
                .unwrap()
                .into_iter()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .collect();
            entries.sort();
            assert_eq!(entries, vec!["a.txt", "b.txt", "sub"]);

            let sub = fs::read_dir(&dir)
                .wait()
                .unwrap()
                .into_iter()
                .find(|e| e.file_name() == "sub")
                .unwrap();
            assert!(sub.file_type().is_dir());

            fs::remove_dir_all(&dir).wait().unwrap();
            assert!(!fs::try_exists(&dir).wait().unwrap());
        }
    });
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn fs_open_missing_returns_error() {
    let missing = temp_dir("missing").join("nope.txt");
    on1(move || {
        let err = fs::open(&missing).wait().unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
    });
}

#[test]
fn fs_select_read_succeeds_and_timeout_zero_wins() {
    let dir = temp_dir("select");
    on1({
        let dir = dir.clone();
        move || {
            fs::create_dir_all(&dir).wait().unwrap();
            let file = dir.join("data.txt");
            fs::write(&file, b"payload").wait().unwrap();

            let got = select! {r = fs::read(&file) => { r.unwrap() }
                            _ = sleep(Duration::from_secs(5)) => { panic!("unexpected timeout") }
            };
            assert_eq!(got, b"payload");

            // Timeout arm already ready wins before the lazy read arm is
            // ever registered; no blocking job is submitted.
            let timed_out = select! {_r = fs::read(&file) => { false }
                            _ = sleep(Duration::ZERO) => { true }
            };
            assert!(timed_out);

            // Same for a write arm: an unregistered lazy op has no effect.
            let lazy_file = dir.join("lazy.txt");
            let timed_out = select! {_w = fs::write(&lazy_file, b"nope") => { false }
                            _ = sleep(Duration::ZERO) => { true }
            };
            assert!(timed_out);
            assert!(!lazy_file.exists());

            // File ops don't need ctx at creation and work as select arms.
            let f = fs::open(&file).wait().unwrap();
            let mut buf = [0u8; 7];
            let n = select! {n = f.read(&mut buf) => { n.unwrap() }
                            _ = sleep(Duration::from_secs(5)) => { panic!("unexpected timeout") }
            };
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
        move || {
            fs::create_dir_all(&dir).wait().unwrap();

            // Occupy the single blocking thread so the next job stays queued.
            let busy = spawn_blocking(|| {
                std::thread::sleep(Duration::from_millis(80));
            });
            sleep(Duration::from_millis(10)).wait();

            // Both arms park: the write op is registered/submitted to the
            // busy pool, then the timeout wins and drops it while the job is
            // still queued; the worker must skip the closure when claimed
            // later fails its CAS Pending -> Claimed.
            let timed_out = select! {_w = fs::write(&file, b"nope") => { false }
                            _ = sleep(Duration::from_millis(10)) => { true }
            };
            assert!(timed_out);
            busy.join().wait().unwrap();

            // Queued cancelled job is picked and skipped right after `busy`.
            sleep(Duration::from_millis(30)).wait();
            assert!(!file.exists(), "cancelled queued fs job should be skipped");
        }
    });
    let _ = std::fs::remove_dir_all(&dir);
}
