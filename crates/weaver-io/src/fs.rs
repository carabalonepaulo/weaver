//! Filesystem operations on the blocking pool, exposed as `Operation`s.
//!
//! Every function/method returns an operation value that describes the work
//! inline. Nothing is allocated for the job machinery at construction: the
//! work data (path, file handle, borrowed buffer, ...) lives in the operation
//! itself. The first `Operation::register` (when `.wait` or `select!` actually
//! parks) builds the shared job (one `Arc` holding work data, completion slot
//! and waker) and queues it on the blocking pool, so an arm that never parked
//! never runs and never allocates the job state:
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
//! operations directly (blocking form via `.wait(ctx)`). Borrowed write
//! buffers are copied into owned job data only when the operation registers,
//! not when it is constructed.
//!
//! Cancellation semantics:
//! * An operation dropped before ever being registered never submits a job.
//! * Once submitted, dropping the operation tries `Pending -> Canceled`; a
//!   job not yet claimed by a pool worker is skipped. This covers `select!`
//!   losers, timeout and token cancellation.
//! * A job already claimed cannot be aborted: it finishes on its thread, its
//!   result is written into the job's completion slot and dropped there when
//!   the operation is gone. Write-like operations may therefore still take
//!   effect after a timeout/cancel (documented blocking-pool caveat).
//!
//! `File::read` copies the bytes read by the job into the caller's buffer;
//! the job keeps an owned staging buffer so a cancelled-but-claimed read can
//! never write into a stack frame that is gone. `read_to_end`/`read_to_string`
//! avoid the extra copy.

use std::any::Any;
use std::cell::UnsafeCell;
use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};

use weaver_runtime::{BlockingHandle, BlockingJob, Context};
use weaver_sync_core::{Complete, Operation, Waker, wake_waiter};

pub use std::fs::{FileType, Metadata, Permissions};
pub use std::io::SeekFrom;

type FsOutcome<T> = std::result::Result<io::Result<T>, Box<dyn Any + Send + 'static>>;

const PENDING: u8 = 0;
const CLAIMED: u8 = 1;
const CANCELED: u8 = 2;
const DONE: u8 = 3;

/// Owned work executed on a blocking-pool worker.
trait FsWork: Send + 'static {
    type Output: Send + 'static;
    fn run(self) -> io::Result<Self::Output>;
}

/// Work described by a closure created at registration time.
struct FnJob<F>(F);

impl<F, T> FsWork for FnJob<F>
where
    F: FnOnce() -> io::Result<T> + Send + 'static,
    T: Send + 'static,
{
    type Output = T;
    fn run(self) -> io::Result<T> {
        (self.0)()
    }
}

/// Operation-side description of a filesystem job.
///
/// The descriptor lives inline in the operation until registration. It may
/// borrow caller data (for example a write buffer); `make_job` turns it into
/// `'static` owned work when the operation actually parks.
trait FsDescriptor {
    type Output: Send + 'static;
    type Job: FsWork<Output = Self::Output>;
    fn make_job(self, handle: &BlockingHandle) -> Self::Job;
}

struct MakeJob<F>(F);

impl<F, J> FsDescriptor for MakeJob<F>
where
    F: FnOnce(&BlockingHandle) -> J,
    J: FsWork,
{
    type Output = J::Output;
    type Job = J;
    fn make_job(self, handle: &BlockingHandle) -> J {
        (self.0)(handle)
    }
}

/// Shared state of one submitted job: phase, result slot, owned work data and
/// the waker of the waiting operation, all in a single allocation.
struct FsJob<W: FsWork> {
    phase: AtomicU8,
    slot: UnsafeCell<Option<FsOutcome<W::Output>>>,
    work: UnsafeCell<Option<W>>,
    wake: UnsafeCell<Option<(Waker, u32)>>,
}

// SAFETY: `phase` orders every access to the UnsafeCell fields, as in
// `weaver_sync_core::Completion`: the operation writes `work` and `wake`
// before queueing the job; only the single worker that wins `claim` reads
// `work`, writes `slot`, publishes `DONE` (Release) and then takes `wake`.
// The operation reads/takes `slot` only after observing `DONE` (Acquire) and
// drops the job if it is cancelled before a worker claims it.
unsafe impl<W: FsWork> Send for FsJob<W> {}
unsafe impl<W: FsWork> Sync for FsJob<W> {}

impl<W: FsWork> FsJob<W> {
    fn claim(&self) -> bool {
        self.phase
            .compare_exchange(PENDING, CLAIMED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }
}

impl<W: FsWork> BlockingJob for FsJob<W> {
    fn claim(&self) -> bool {
        FsJob::claim(self)
    }

    fn run(self: Arc<Self>) {
        // SAFETY: only the worker that won `PENDING -> CLAIMED` runs and takes
        // the work; the waker is written before the job is queued.
        let Some(work) = (unsafe { (*self.work.get()).take() }) else {
            return;
        };
        let outcome = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            work.run()
        })) {
            Ok(result) => Ok(result),
            Err(payload) => Err(payload),
        };
        // SAFETY: single writer; the result is only read after `DONE`.
        unsafe {
            *self.slot.get() = Some(outcome);
        }
        self.phase.store(DONE, Ordering::Release);
        // SAFETY: written once before queueing and taken once by the runner.
        let wake = unsafe { (*self.wake.get()).take() };
        if let Some((waker, case)) = wake {
            let _ = wake_waiter(&waker, case, true);
        }
    }
}

/// Operation for a blocking-pool filesystem job whose type parameters are
/// hidden behind `impl Operation` in the public API.
struct JobOp<D: FsDescriptor> {
    desc: Option<D>,
    handle: BlockingHandle,
    job: Option<Arc<FsJob<D::Job>>>,
    out: Option<io::Result<D::Output>>,
    panic: Option<Box<dyn Any + Send + 'static>>,
}

impl<D: FsDescriptor> JobOp<D> {
    fn new(handle: BlockingHandle, desc: D) -> JobOp<D> {
        JobOp {
            desc: Some(desc),
            handle,
            job: None,
            out: None,
            panic: None,
        }
    }

    fn pull(&mut self) -> bool {
        if self.out.is_some() || self.panic.is_some() {
            return true;
        }
        let Some(job) = self.job.as_ref() else {
            return false;
        };
        if job.phase.load(Ordering::Acquire) != DONE {
            return false;
        }
        // SAFETY: `DONE` was stored with Release by the single runner, which
        // never touches the slot again; only this operation takes the result.
        let outcome = unsafe { (*job.slot.get()).take() };
        match outcome {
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

impl<D: FsDescriptor> Drop for JobOp<D> {
    fn drop(&mut self) {
        // Best effort: an unclaimed job is skipped by the pool worker; a
        // claimed one finishes and its result is dropped with the job.
        if let Some(job) = &self.job {
            let _ = job.phase.compare_exchange(
                PENDING,
                CANCELED,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        }
    }
}

impl<D: FsDescriptor> Operation for JobOp<D> {
    type Output = io::Result<D::Output>;

    fn try_ready(&mut self) -> bool {
        self.pull()
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        if self.out.is_some() || self.panic.is_some() {
            return false;
        }
        if self.job.is_some() {
            // Re-registration after submit: the runtime only delivers Select
            // wakes, so this is not expected; keep waiting on the submitted
            // job.
            return true;
        }
        let desc = self.desc.take().expect("fs operation already submitted");
        let work = desc.make_job(&self.handle);
        let job = Arc::new(FsJob {
            phase: AtomicU8::new(PENDING),
            slot: UnsafeCell::new(None),
            work: UnsafeCell::new(Some(work)),
            wake: UnsafeCell::new(Some((waker.clone(), case))),
        });
        self.job = Some(job.clone());
        self.handle.spawn_job(job);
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

    fn take_output(&mut self) -> io::Result<D::Output> {
        if let Some(payload) = self.panic.take() {
            std::panic::resume_unwind(payload);
        }
        self.out.take().expect("fs operation output missing")
    }
}

fn job_op<F, J>(handle: BlockingHandle, make: F) -> JobOp<MakeJob<F>>
where
    F: FnOnce(&BlockingHandle) -> J,
    J: FsWork,
{
    JobOp::new(handle, MakeJob(make))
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
    ///
    /// The job reads into an owned staging buffer (allocated by the worker,
    /// sized to `buf.len()`) and the bytes are copied into `buf` when the
    /// output is taken.
    pub fn read<'a>(&self, buf: &'a mut [u8]) -> FileRead<'a> {
        let desc = ReadInto {
            file: self.inner.clone(),
            len: buf.len(),
        };
        FileRead {
            buf,
            op: JobOp::new(self.handle.clone(), desc),
        }
    }

    pub fn read_to_end(&self) -> impl Operation<Output = io::Result<Vec<u8>>> + use<> {
        let inner = self.inner.clone();
        job_op(self.handle.clone(), move |_| {
            FnJob(move || {
                let mut out = Vec::new();
                io::Read::read_to_end(&mut *lock_file(&inner), &mut out)?;
                Ok(out)
            })
        })
    }

    pub fn read_to_string(&self) -> impl Operation<Output = io::Result<String>> + use<> {
        let inner = self.inner.clone();
        job_op(self.handle.clone(), move |_| {
            FnJob(move || {
                let mut out = String::new();
                io::Read::read_to_string(&mut *lock_file(&inner), &mut out)?;
                Ok(out)
            })
        })
    }

    /// Operation that writes `buf`. The bytes are copied into the job only
    /// when the operation registers (parks), not when it is constructed.
    pub fn write<'a>(&self, buf: &'a [u8]) -> impl Operation<Output = io::Result<usize>> + use<'a> {
        let inner = self.inner.clone();
        job_op(self.handle.clone(), move |_| {
            let data = buf.to_vec();
            FnJob(move || io::Write::write(&mut *lock_file(&inner), &data))
        })
    }

    /// Operation that writes all of `buf`; the bytes are copied into the job
    /// only when the operation registers (parks).
    pub fn write_all<'a>(&self, buf: &'a [u8]) -> impl Operation<Output = io::Result<()>> + use<'a> {
        let inner = self.inner.clone();
        job_op(self.handle.clone(), move |_| {
            let data = buf.to_vec();
            FnJob(move || io::Write::write_all(&mut *lock_file(&inner), &data))
        })
    }

    pub fn flush(&self) -> impl Operation<Output = io::Result<()>> + use<> {
        let inner = self.inner.clone();
        job_op(self.handle.clone(), move |_| {
            FnJob(move || io::Write::flush(&mut *lock_file(&inner)))
        })
    }

    pub fn seek(&self, pos: SeekFrom) -> impl Operation<Output = io::Result<u64>> + use<> {
        let inner = self.inner.clone();
        job_op(self.handle.clone(), move |_| {
            FnJob(move || io::Seek::seek(&mut *lock_file(&inner), pos))
        })
    }

    pub fn sync_all(&self) -> impl Operation<Output = io::Result<()>> + use<> {
        let inner = self.inner.clone();
        job_op(self.handle.clone(), move |_| {
            FnJob(move || lock_file(&inner).sync_all())
        })
    }

    pub fn sync_data(&self) -> impl Operation<Output = io::Result<()>> + use<> {
        let inner = self.inner.clone();
        job_op(self.handle.clone(), move |_| {
            FnJob(move || lock_file(&inner).sync_data())
        })
    }

    pub fn set_len(&self, size: u64) -> impl Operation<Output = io::Result<()>> + use<> {
        let inner = self.inner.clone();
        job_op(self.handle.clone(), move |_| {
            FnJob(move || lock_file(&inner).set_len(size))
        })
    }

    pub fn metadata(&self) -> impl Operation<Output = io::Result<Metadata>> + use<> {
        let inner = self.inner.clone();
        job_op(self.handle.clone(), move |_| {
            FnJob(move || lock_file(&inner).metadata())
        })
    }

    pub fn try_clone(&self) -> impl Operation<Output = io::Result<File>> + use<> {
        let inner = self.inner.clone();
        job_op(self.handle.clone(), move |handle| {
            let handle = handle.clone();
            FnJob(move || {
                let cloned = lock_file(&inner).try_clone()?;
                Ok(File::from_std(handle, cloned))
            })
        })
    }
}

// --- Derived operations that keep their own non-generic type ----------------

struct ReadInto {
    file: Arc<Mutex<std::fs::File>>,
    len: usize,
}

struct ReadIntoJob {
    file: Arc<Mutex<std::fs::File>>,
    len: usize,
}

impl FsDescriptor for ReadInto {
    type Output = Vec<u8>;
    type Job = ReadIntoJob;
    fn make_job(self, _handle: &BlockingHandle) -> ReadIntoJob {
        ReadIntoJob {
            file: self.file,
            len: self.len,
        }
    }
}

impl FsWork for ReadIntoJob {
    type Output = Vec<u8>;
    fn run(self) -> io::Result<Vec<u8>> {
        let mut tmp = vec![0u8; self.len];
        let n = io::Read::read(&mut *lock_file(&self.file), &mut tmp)?;
        tmp.truncate(n);
        Ok(tmp)
    }
}

/// Operation returned by [`File::read`]; copies the job's bytes into the
/// borrowed buffer when the output is taken.
pub struct FileRead<'a> {
    buf: &'a mut [u8],
    op: JobOp<ReadInto>,
}

impl Operation for FileRead<'_> {
    type Output = io::Result<usize>;

    fn try_ready(&mut self) -> bool {
        self.op.try_ready()
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        self.op.register(waker, case)
    }

    fn complete(&mut self, ok: bool) -> Complete {
        self.op.complete(ok)
    }

    fn unregister(&mut self) {
        self.op.unregister();
    }

    fn take_output(&mut self) -> io::Result<usize> {
        match self.op.take_output() {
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

    pub fn open<P: AsRef<Path>>(
        &self,
        ctx: &Context,
        path: P,
    ) -> impl Operation<Output = io::Result<File>> + use<P> {
        let opts = self.inner.clone();
        let path = path.as_ref().to_path_buf();
        job_op(ctx.blocking_handle(), move |handle| {
            let handle = handle.clone();
            FnJob(move || {
                let file = opts.open(path)?;
                Ok(File::from_std(handle, file))
            })
        })
    }
}

// ---------------------------------------------------------------------------
// Free functions
// ---------------------------------------------------------------------------

pub fn open<P: AsRef<Path>>(
    ctx: &Context,
    path: P,
) -> impl Operation<Output = io::Result<File>> + use<P> {
    let path = path.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |handle| {
        let handle = handle.clone();
        FnJob(move || {
            let file = std::fs::File::open(path)?;
            Ok(File::from_std(handle, file))
        })
    })
}

pub fn create<P: AsRef<Path>>(
    ctx: &Context,
    path: P,
) -> impl Operation<Output = io::Result<File>> + use<P> {
    let path = path.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |handle| {
        let handle = handle.clone();
        FnJob(move || {
            let file = std::fs::File::create(path)?;
            Ok(File::from_std(handle, file))
        })
    })
}

pub fn read<P: AsRef<Path>>(
    ctx: &Context,
    path: P,
) -> impl Operation<Output = io::Result<Vec<u8>>> + use<P> {
    let path = path.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |_| {
        FnJob(move || std::fs::read(path))
    })
}

pub fn read_to_string<P: AsRef<Path>>(
    ctx: &Context,
    path: P,
) -> impl Operation<Output = io::Result<String>> + use<P> {
    let path = path.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |_| {
        FnJob(move || std::fs::read_to_string(path))
    })
}

/// Operation that writes `contents` to `path`. The contents are copied into
/// owned job data only when the operation registers (parks).
pub fn write<P: AsRef<Path>, C: AsRef<[u8]>>(
    ctx: &Context,
    path: P,
    contents: C,
) -> impl Operation<Output = io::Result<()>> + use<P, C> {
    let path = path.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |_| {
        let contents = contents.as_ref().to_vec();
        FnJob(move || std::fs::write(path, contents))
    })
}

pub fn metadata<P: AsRef<Path>>(
    ctx: &Context,
    path: P,
) -> impl Operation<Output = io::Result<Metadata>> + use<P> {
    let path = path.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |_| {
        FnJob(move || std::fs::metadata(path))
    })
}

pub fn symlink_metadata<P: AsRef<Path>>(
    ctx: &Context,
    path: P,
) -> impl Operation<Output = io::Result<Metadata>> + use<P> {
    let path = path.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |_| {
        FnJob(move || std::fs::symlink_metadata(path))
    })
}

pub fn try_exists<P: AsRef<Path>>(
    ctx: &Context,
    path: P,
) -> impl Operation<Output = io::Result<bool>> + use<P> {
    let path = path.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |_| {
        FnJob(move || path.try_exists())
    })
}

pub fn canonicalize<P: AsRef<Path>>(
    ctx: &Context,
    path: P,
) -> impl Operation<Output = io::Result<PathBuf>> + use<P> {
    let path = path.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |_| {
        FnJob(move || std::fs::canonicalize(path))
    })
}

pub fn read_link<P: AsRef<Path>>(
    ctx: &Context,
    path: P,
) -> impl Operation<Output = io::Result<PathBuf>> + use<P> {
    let path = path.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |_| {
        FnJob(move || std::fs::read_link(path))
    })
}

pub fn create_dir<P: AsRef<Path>>(
    ctx: &Context,
    path: P,
) -> impl Operation<Output = io::Result<()>> + use<P> {
    let path = path.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |_| {
        FnJob(move || std::fs::create_dir(path))
    })
}

pub fn create_dir_all<P: AsRef<Path>>(
    ctx: &Context,
    path: P,
) -> impl Operation<Output = io::Result<()>> + use<P> {
    let path = path.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |_| {
        FnJob(move || std::fs::create_dir_all(path))
    })
}

pub fn remove_file<P: AsRef<Path>>(
    ctx: &Context,
    path: P,
) -> impl Operation<Output = io::Result<()>> + use<P> {
    let path = path.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |_| {
        FnJob(move || std::fs::remove_file(path))
    })
}

pub fn remove_dir<P: AsRef<Path>>(
    ctx: &Context,
    path: P,
) -> impl Operation<Output = io::Result<()>> + use<P> {
    let path = path.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |_| {
        FnJob(move || std::fs::remove_dir(path))
    })
}

pub fn remove_dir_all<P: AsRef<Path>>(
    ctx: &Context,
    path: P,
) -> impl Operation<Output = io::Result<()>> + use<P> {
    let path = path.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |_| {
        FnJob(move || std::fs::remove_dir_all(path))
    })
}

pub fn rename<P: AsRef<Path>, Q: AsRef<Path>>(
    ctx: &Context,
    from: P,
    to: Q,
) -> impl Operation<Output = io::Result<()>> + use<P, Q> {
    let from = from.as_ref().to_path_buf();
    let to = to.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |_| {
        FnJob(move || std::fs::rename(from, to))
    })
}

pub fn copy<P: AsRef<Path>, Q: AsRef<Path>>(
    ctx: &Context,
    from: P,
    to: Q,
) -> impl Operation<Output = io::Result<u64>> + use<P, Q> {
    let from = from.as_ref().to_path_buf();
    let to = to.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |_| {
        FnJob(move || std::fs::copy(from, to))
    })
}

pub fn hard_link<P: AsRef<Path>, Q: AsRef<Path>>(
    ctx: &Context,
    original: P,
    link: Q,
) -> impl Operation<Output = io::Result<()>> + use<P, Q> {
    let original = original.as_ref().to_path_buf();
    let link = link.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |_| {
        FnJob(move || std::fs::hard_link(original, link))
    })
}

pub fn set_permissions<P: AsRef<Path>>(
    ctx: &Context,
    path: P,
    perm: Permissions,
) -> impl Operation<Output = io::Result<()>> + use<P> {
    let path = path.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |_| {
        FnJob(move || std::fs::set_permissions(path, perm))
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

    pub fn metadata(&self) -> impl Operation<Output = io::Result<Metadata>> + use<> {
        let path = self.path.clone();
        job_op(self.handle.clone(), move |_| {
            FnJob(move || std::fs::metadata(path))
        })
    }
}

/// Reads all entries of `path` on the blocking pool (directory order).
pub fn read_dir<P: AsRef<Path>>(
    ctx: &Context,
    path: P,
) -> impl Operation<Output = io::Result<Vec<DirEntry>>> + use<P> {
    let path = path.as_ref().to_path_buf();
    job_op(ctx.blocking_handle(), move |handle| {
        let job_handle = handle.clone();
        FnJob(move || {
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
    })
}
