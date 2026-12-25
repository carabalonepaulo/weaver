//! Filesystem operations on the blocking pool, exposed as `Operation`s.
//!
//! Every function/method returns an [`FsOp`] / [`FileRead`] operation. The
//! actual `std::fs` call is submitted to the runtime's blocking thread pool
//! lazily, on the first `Operation::register` (when `.wait` or `select!`
//! actually parks), so an arm that never parked never runs:
//!
//! ```ignore
//! // blocking style
//! let data: Vec<u8> = fs::read(ctx, path).wait(ctx)?;
//!
//! // select with timeout / cancellation
//! select!(ctx,
//!     r = fs::read(ctx, path) => { let data = r?; ... }
//!     _ = token.cancelled() => { ... }
//!     _ = ctx.sleep(timeout) => { ... }
//! );
//! ```
//!
//! `File` and `DirEntry` keep a [`BlockingHandle`], so their operations don't
//! need `ctx` at creation: `file.read(&mut buf)` / `file.write(data)` return
//! operations directly (blocking form via `.wait(ctx)`).
//!
//! Cancellation semantics:
//! * An operation dropped before ever being registered never submits a job.
//! * Once submitted, dropping the operation tries `Pending -> Canceled`; a
//!   job not yet claimed by a pool worker is skipped. This covers `select!`
//!   losers, timeout and token cancellation.
//! * A job already claimed cannot be aborted: it finishes on its thread and
//!   its result is written into the heap-owned completion cell and dropped
//!   there. Write-like operations may therefore still take effect after a
//!   timeout/cancel (documented blocking-pool caveat).
//!
//! For v1 `File::read` / `File::write` / `File::write_all` copy slices
//! to/from owned buffers so the blocking closure can be `'static`;
//! `read_to_end`/`read_to_string` avoid the extra copy. A dedicated fs
//! backend (io_uring) can refine this later without changing the API.

use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use weaver_runtime::{BlockingHandle, Context};
use weaver_sync_core::{Claimable, Complete, Completion, Operation, Waker, wake_waiter};

pub use std::fs::{FileType, Metadata, Permissions};
pub use std::io::SeekFrom;

type FsOutcome<T> = std::result::Result<io::Result<T>, Box<dyn std::any::Any + Send + 'static>>;

/// Operation for a blocking-pool filesystem job with output `io::Result<T>`.
pub struct FsOp<T> {
    completion: Arc<Completion<FsOutcome<T>>>,
    submit: Option<Box<dyn FnOnce((Waker, u32)) -> bool + Send>>,
    out: Option<io::Result<T>>,
    panic: Option<Box<dyn std::any::Any + Send + 'static>>,
}

impl<T> FsOp<T> {
    fn pull(&mut self) -> bool {
        if self.out.is_some() || self.panic.is_some() {
            return true;
        }
        match self.completion.take() {
            Some(Ok(result)) => {
                self.out = Some(result);
                true
            }
            Some(Err(payload)) => {
                self.panic = Some(payload);
                true
            }
            None => false,
        }
    }
}

impl<T> Drop for FsOp<T> {
    fn drop(&mut self) {
        if self.out.is_none() && self.panic.is_none() {
            // Best effort: an unclaimed job is skipped by the pool worker; a
            // claimed one finishes and its result is dropped with the cell.
            self.completion.cancel();
        }
    }
}

impl<T> Operation for FsOp<T> {
    type Output = io::Result<T>;

    fn try_ready(&mut self) -> bool {
        self.pull()
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        if self.out.is_some() || self.panic.is_some() {
            return false;
        }
        if let Some(submit) = self.submit.take() {
            return submit((waker.clone(), case));
        }
        // Re-registration after submit: the runtime only delivers Select
        // wakes, so this is not expected; keep waiting on the submitted job.
        true
    }

    fn complete(&mut self, ok: bool) -> Complete {
        if self.pull() {
            return Complete::Ready;
        }
        if !ok {
            self.out = Some(Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "operation cancelled",
            )));
            return Complete::Ready;
        }
        Complete::Pending
    }

    fn unregister(&mut self) {}

    fn take_output(&mut self) -> io::Result<T> {
        if let Some(payload) = self.panic.take() {
            std::panic::resume_unwind(payload);
        }
        self.out.take().expect("fs operation output missing")
    }
}

fn fs_op<T, F>(handle: &BlockingHandle, f: F) -> FsOp<T>
where
    T: Send + 'static,
    F: FnOnce() -> io::Result<T> + Send + 'static,
{
    let completion = Completion::<FsOutcome<T>>::new();
    let completion_submit = completion.clone();
    let handle = handle.clone();
    let submit = Box::new(move |wake: (Waker, u32)| {
        let completion_run = completion_submit.clone();
        let claim: Arc<dyn Claimable> = completion_submit.clone();
        handle.spawn_detached(move || {
            if !claim.claim() {
                return;
            }
            let outcome = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
                Ok(result) => Ok(result),
                Err(payload) => Err(payload),
            };
            completion_run.finish(outcome);
            let _ = wake_waiter(&wake.0, wake.1, true);
        });
        true
    });
    FsOp {
        completion,
        submit: Some(submit),
        out: None,
        panic: None,
    }
}

fn lock_file(file: &Mutex<std::fs::File>) -> std::sync::MutexGuard<'_, std::fs::File> {
    file.lock().unwrap_or_else(|e| e.into_inner())
}

/// An opened file. Methods submit jobs to the blocking pool using the stored
/// [`BlockingHandle`] and return operations (blocking form: `.wait(ctx)`).
pub struct File {
    inner: Arc<Mutex<std::fs::File>>,
    handle: BlockingHandle,
}

impl std::fmt::Debug for File {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("File")
    }
}

impl File {
    fn from_std(handle: BlockingHandle, file: std::fs::File) -> File {
        File {
            inner: Arc::new(Mutex::new(file)),
            handle,
        }
    }

    /// Operation that reads up to `buf.len()` bytes into `buf`; blocking form:
    /// `file.read(&mut buf).wait(ctx)?`.
    pub fn read<'a>(&self, buf: &'a mut [u8]) -> FileRead<'a> {
        let inner = self.inner.clone();
        let len = buf.len();
        let data = fs_op(&self.handle, move || {
            let mut tmp = vec![0u8; len];
            let n = io::Read::read(&mut *lock_file(&inner), &mut tmp)?;
            tmp.truncate(n);
            Ok(tmp)
        });
        FileRead { buf, data }
    }

    pub fn read_to_end(&self) -> FsOp<Vec<u8>> {
        let inner = self.inner.clone();
        fs_op(&self.handle, move || {
            let mut out = Vec::new();
            io::Read::read_to_end(&mut *lock_file(&inner), &mut out)?;
            Ok(out)
        })
    }

    pub fn read_to_string(&self) -> FsOp<String> {
        let inner = self.inner.clone();
        fs_op(&self.handle, move || {
            let mut out = String::new();
            io::Read::read_to_string(&mut *lock_file(&inner), &mut out)?;
            Ok(out)
        })
    }

    pub fn write(&self, buf: &[u8]) -> FsOp<usize> {
        let inner = self.inner.clone();
        let data = buf.to_vec();
        fs_op(&self.handle, move || {
            io::Write::write(&mut *lock_file(&inner), &data)
        })
    }

    pub fn write_all(&self, buf: &[u8]) -> FsOp<()> {
        let inner = self.inner.clone();
        let data = buf.to_vec();
        fs_op(&self.handle, move || {
            io::Write::write_all(&mut *lock_file(&inner), &data)
        })
    }

    pub fn flush(&self) -> FsOp<()> {
        let inner = self.inner.clone();
        fs_op(&self.handle, move || {
            io::Write::flush(&mut *lock_file(&inner))
        })
    }

    pub fn seek(&self, pos: SeekFrom) -> FsOp<u64> {
        let inner = self.inner.clone();
        fs_op(&self.handle, move || {
            io::Seek::seek(&mut *lock_file(&inner), pos)
        })
    }

    pub fn sync_all(&self) -> FsOp<()> {
        let inner = self.inner.clone();
        fs_op(&self.handle, move || lock_file(&inner).sync_all())
    }

    pub fn sync_data(&self) -> FsOp<()> {
        let inner = self.inner.clone();
        fs_op(&self.handle, move || lock_file(&inner).sync_data())
    }

    pub fn set_len(&self, size: u64) -> FsOp<()> {
        let inner = self.inner.clone();
        fs_op(&self.handle, move || lock_file(&inner).set_len(size))
    }

    pub fn metadata(&self) -> FsOp<Metadata> {
        let inner = self.inner.clone();
        fs_op(&self.handle, move || lock_file(&inner).metadata())
    }

    pub fn try_clone(&self) -> FsOp<File> {
        let inner = self.inner.clone();
        let handle = self.handle.clone();
        let job_handle = handle.clone();
        fs_op(&handle, move || {
            let cloned = lock_file(&inner).try_clone()?;
            Ok(File::from_std(job_handle, cloned))
        })
    }
}

/// Operation returned by [`File::read`]; copies the job's bytes into the
/// borrowed buffer when the output is taken.
pub struct FileRead<'a> {
    buf: &'a mut [u8],
    data: FsOp<Vec<u8>>,
}

impl Operation for FileRead<'_> {
    type Output = io::Result<usize>;

    fn try_ready(&mut self) -> bool {
        self.data.try_ready()
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        self.data.register(waker, case)
    }

    fn complete(&mut self, ok: bool) -> Complete {
        self.data.complete(ok)
    }

    fn unregister(&mut self) {
        self.data.unregister();
    }

    fn take_output(&mut self) -> io::Result<usize> {
        match self.data.take_output() {
            Ok(bytes) => {
                let n = bytes.len();
                if n > 0 {
                    self.buf[..n].copy_from_slice(&bytes);
                }
                Ok(n)
            }
            Err(err) => Err(err),
        }
    }
}

/// Builder for opening files (mirrors `std::fs::OpenOptions`).
#[derive(Clone, Debug)]
pub struct OpenOptions {
    inner: std::fs::OpenOptions,
}

impl Default for OpenOptions {
    fn default() -> Self {
        OpenOptions::new()
    }
}

impl OpenOptions {
    pub fn new() -> OpenOptions {
        OpenOptions {
            inner: std::fs::OpenOptions::new(),
        }
    }

    pub fn read(&mut self, read: bool) -> &mut Self {
        self.inner.read(read);
        self
    }

    pub fn write(&mut self, write: bool) -> &mut Self {
        self.inner.write(write);
        self
    }

    pub fn append(&mut self, append: bool) -> &mut Self {
        self.inner.append(append);
        self
    }

    pub fn truncate(&mut self, truncate: bool) -> &mut Self {
        self.inner.truncate(truncate);
        self
    }

    pub fn create(&mut self, create: bool) -> &mut Self {
        self.inner.create(create);
        self
    }

    pub fn create_new(&mut self, create_new: bool) -> &mut Self {
        self.inner.create_new(create_new);
        self
    }

    pub fn open<P: AsRef<Path>>(&self, ctx: &Context, path: P) -> FsOp<File> {
        let opts = self.inner.clone();
        let path = path.as_ref().to_path_buf();
        let handle = ctx.blocking_handle();
        let job_handle = handle.clone();
        fs_op(&handle, move || {
            let file = opts.open(path)?;
            Ok(File::from_std(job_handle, file))
        })
    }
}

// ---------------------------------------------------------------------------
// Free functions
// ---------------------------------------------------------------------------

pub fn open<P: AsRef<Path>>(ctx: &Context, path: P) -> FsOp<File> {
    let path = path.as_ref().to_path_buf();
    let handle = ctx.blocking_handle();
    let job_handle = handle.clone();
    fs_op(&handle, move || {
        let file = std::fs::File::open(path)?;
        Ok(File::from_std(job_handle, file))
    })
}

pub fn create<P: AsRef<Path>>(ctx: &Context, path: P) -> FsOp<File> {
    let path = path.as_ref().to_path_buf();
    let handle = ctx.blocking_handle();
    let job_handle = handle.clone();
    fs_op(&handle, move || {
        let file = std::fs::File::create(path)?;
        Ok(File::from_std(job_handle, file))
    })
}

pub fn read<P: AsRef<Path>>(ctx: &Context, path: P) -> FsOp<Vec<u8>> {
    let path = path.as_ref().to_path_buf();
    fs_op(&ctx.blocking_handle(), move || std::fs::read(path))
}

pub fn read_to_string<P: AsRef<Path>>(ctx: &Context, path: P) -> FsOp<String> {
    let path = path.as_ref().to_path_buf();
    fs_op(&ctx.blocking_handle(), move || std::fs::read_to_string(path))
}

pub fn write<P: AsRef<Path>, C: AsRef<[u8]>>(
    ctx: &Context,
    path: P,
    contents: C,
) -> FsOp<()> {
    let path = path.as_ref().to_path_buf();
    let contents = contents.as_ref().to_vec();
    fs_op(&ctx.blocking_handle(), move || {
        std::fs::write(path, contents)
    })
}

pub fn metadata<P: AsRef<Path>>(ctx: &Context, path: P) -> FsOp<Metadata> {
    let path = path.as_ref().to_path_buf();
    fs_op(&ctx.blocking_handle(), move || std::fs::metadata(path))
}

pub fn symlink_metadata<P: AsRef<Path>>(ctx: &Context, path: P) -> FsOp<Metadata> {
    let path = path.as_ref().to_path_buf();
    fs_op(&ctx.blocking_handle(), move || {
        std::fs::symlink_metadata(path)
    })
}

pub fn try_exists<P: AsRef<Path>>(ctx: &Context, path: P) -> FsOp<bool> {
    let path = path.as_ref().to_path_buf();
    fs_op(&ctx.blocking_handle(), move || path.try_exists())
}

pub fn canonicalize<P: AsRef<Path>>(ctx: &Context, path: P) -> FsOp<PathBuf> {
    let path = path.as_ref().to_path_buf();
    fs_op(&ctx.blocking_handle(), move || std::fs::canonicalize(path))
}

pub fn read_link<P: AsRef<Path>>(ctx: &Context, path: P) -> FsOp<PathBuf> {
    let path = path.as_ref().to_path_buf();
    fs_op(&ctx.blocking_handle(), move || std::fs::read_link(path))
}

pub fn create_dir<P: AsRef<Path>>(ctx: &Context, path: P) -> FsOp<()> {
    let path = path.as_ref().to_path_buf();
    fs_op(&ctx.blocking_handle(), move || std::fs::create_dir(path))
}

pub fn create_dir_all<P: AsRef<Path>>(ctx: &Context, path: P) -> FsOp<()> {
    let path = path.as_ref().to_path_buf();
    fs_op(&ctx.blocking_handle(), move || {
        std::fs::create_dir_all(path)
    })
}

pub fn remove_file<P: AsRef<Path>>(ctx: &Context, path: P) -> FsOp<()> {
    let path = path.as_ref().to_path_buf();
    fs_op(&ctx.blocking_handle(), move || std::fs::remove_file(path))
}

pub fn remove_dir<P: AsRef<Path>>(ctx: &Context, path: P) -> FsOp<()> {
    let path = path.as_ref().to_path_buf();
    fs_op(&ctx.blocking_handle(), move || std::fs::remove_dir(path))
}

pub fn remove_dir_all<P: AsRef<Path>>(ctx: &Context, path: P) -> FsOp<()> {
    let path = path.as_ref().to_path_buf();
    fs_op(&ctx.blocking_handle(), move || {
        std::fs::remove_dir_all(path)
    })
}

pub fn rename<P: AsRef<Path>, Q: AsRef<Path>>(
    ctx: &Context,
    from: P,
    to: Q,
) -> FsOp<()> {
    let from = from.as_ref().to_path_buf();
    let to = to.as_ref().to_path_buf();
    fs_op(&ctx.blocking_handle(), move || std::fs::rename(from, to))
}

pub fn copy<P: AsRef<Path>, Q: AsRef<Path>>(
    ctx: &Context,
    from: P,
    to: Q,
) -> FsOp<u64> {
    let from = from.as_ref().to_path_buf();
    let to = to.as_ref().to_path_buf();
    fs_op(&ctx.blocking_handle(), move || std::fs::copy(from, to))
}

pub fn hard_link<P: AsRef<Path>, Q: AsRef<Path>>(
    ctx: &Context,
    original: P,
    link: Q,
) -> FsOp<()> {
    let original = original.as_ref().to_path_buf();
    let link = link.as_ref().to_path_buf();
    fs_op(&ctx.blocking_handle(), move || {
        std::fs::hard_link(original, link)
    })
}

pub fn set_permissions<P: AsRef<Path>>(
    ctx: &Context,
    path: P,
    perm: Permissions,
) -> FsOp<()> {
    let path = path.as_ref().to_path_buf();
    fs_op(&ctx.blocking_handle(), move || {
        std::fs::set_permissions(path, perm)
    })
}

/// One directory entry (owned; `metadata()` submits another blocking-pool job).
#[derive(Clone, Debug)]
pub struct DirEntry {
    path: PathBuf,
    file_name: OsString,
    file_type: FileType,
    handle: BlockingHandle,
}

impl DirEntry {
    pub fn path(&self) -> PathBuf {
        self.path.clone()
    }

    pub fn file_name(&self) -> OsString {
        self.file_name.clone()
    }

    pub fn file_type(&self) -> FileType {
        self.file_type
    }

    pub fn metadata(&self) -> FsOp<Metadata> {
        let path = self.path.clone();
        let handle = self.handle.clone();
        fs_op(&handle, move || std::fs::metadata(path))
    }
}

/// Reads all entries of `path` on the blocking pool (directory order).
pub fn read_dir<P: AsRef<Path>>(ctx: &Context, path: P) -> FsOp<Vec<DirEntry>> {
    let path = path.as_ref().to_path_buf();
    let handle = ctx.blocking_handle();
    let job_handle = handle.clone();
    fs_op(&handle, move || {
        let mut entries = Vec::new();
        for entry in std::fs::read_dir(path)? {
            let entry = entry?;
            let file_type = entry.file_type()?;
            entries.push(DirEntry {
                path: entry.path(),
                file_name: entry.file_name(),
                file_type,
                handle: job_handle.clone(),
            });
        }
        Ok(entries)
    })
}
