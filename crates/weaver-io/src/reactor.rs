//! Readiness reactor backed by `polling`, with one dedicated driver thread.
//!
//! The driver thread blocks in `Poller::wait(None)`. Registrations are
//! **per source** (raw fd/socket), because `polling`/`epoll`/`IOCP` allow only
//! one poller entry per handle (`add` twice on the same source fails with
//! `AlreadyExists`). Each source entry owns:
//!
//! * one poller key and the armed interest (`readable`/`writable`),
//! * a waiter list per direction, so any number of operations (including
//!   concurrent `select!` arms or reader/writer tasks) can wait on the same
//!   socket at once.
//!
//! Registrations are oneshot (`Poller::add` default): when the poller reports
//! an event, the reactor wakes every waiter of the signaled direction(s) and
//! re-arms the interest for waiters in the other direction (if any) before
//! releasing the source lock. A readiness wake only means "retry the syscall":
//! callers loop `try_* -> WouldBlock -> wait`, so a spurious wake simply
//! re-registers.
//!
//! Locking order is always `registry` (global) then `SourceReg::state`. The
//! reactor only reaches a raw handle through `modify_raw` while holding both
//! locks and while the entry is still registered; an operation's `unregister`
//! removes the entry (and `poller.delete`s it through the borrowed source)
//! under the same locks before the borrowed source can be dropped.

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread;
use std::time::Duration;

use polling::{Event, Events, Poller};
use weaver_sync_core::{Complete, Operation, Waker, lock, wake_waiter};

#[cfg(unix)]
pub(crate) type RawKey = std::os::fd::RawFd;
#[cfg(windows)]
pub(crate) type RawKey = std::os::windows::io::RawSocket;

/// A socket-like source that can be registered in a `polling::Poller`.
///
/// `polling` implements `AsRawSource` for `&T` and `AsSource` for `T`, so the
/// trait wraps those bounds to keep `Readiness` generic over the underlying
/// std socket type on both Unix and Windows.
pub(crate) trait PollSource {
    fn raw_key(&self) -> RawKey;
    fn poller_add(&self, poller: &Poller, event: Event) -> io::Result<()>;
    fn poller_modify(&self, poller: &Poller, event: Event) -> io::Result<()>;
    fn poller_delete(&self, poller: &Poller) -> io::Result<()>;
}

#[cfg(unix)]
impl<T> PollSource for T
where
    T: std::os::fd::AsFd + std::os::fd::AsRawFd,
{
    fn raw_key(&self) -> RawKey {
        self.as_raw_fd()
    }

    fn poller_add(&self, poller: &Poller, event: Event) -> io::Result<()> {
        // SAFETY: the registration is deleted in `unregister`/`Drop` while the
        // borrowed source is still alive.
        unsafe { poller.add(self, event) }
    }

    fn poller_modify(&self, poller: &Poller, event: Event) -> io::Result<()> {
        poller.modify(self, event)
    }

    fn poller_delete(&self, poller: &Poller) -> io::Result<()> {
        poller.delete(self)
    }
}

#[cfg(windows)]
impl<T> PollSource for T
where
    T: std::os::windows::io::AsSocket + std::os::windows::io::AsRawSocket,
{
    fn raw_key(&self) -> RawKey {
        self.as_raw_socket()
    }

    fn poller_add(&self, poller: &Poller, event: Event) -> io::Result<()> {
        // SAFETY: see the Unix impl.
        unsafe { poller.add(self, event) }
    }

    fn poller_modify(&self, poller: &Poller, event: Event) -> io::Result<()> {
        poller.modify(self, event)
    }

    fn poller_delete(&self, poller: &Poller) -> io::Result<()> {
        poller.delete(self)
    }
}

/// Re-arms interest on a source known only by its raw handle.
///
/// Safety: the caller must hold the registration's state lock and the entry
/// must still be present in the registry, which guarantees the source is alive
/// (every waiter corresponds to a live `Readiness` borrowing the source, and
/// `unregister` takes the same locks before the source can be dropped).
#[cfg(unix)]
fn modify_raw(poller: &Poller, raw: RawKey, event: Event) -> io::Result<()> {
    use std::os::fd::BorrowedFd;
    // SAFETY: see above.
    let fd = unsafe { BorrowedFd::borrow_raw(raw) };
    poller.modify(fd, event)
}

/// See the Unix version.
#[cfg(windows)]
fn modify_raw(poller: &Poller, raw: RawKey, event: Event) -> io::Result<()> {
    use std::os::windows::io::BorrowedSocket;
    // SAFETY: see above.
    let socket = unsafe { BorrowedSocket::borrow_raw(raw) };
    poller.modify(socket, event)
}

struct WaiterEntry {
    id: u64,
    waker: Waker,
    case: u32,
}

#[derive(Default)]
struct RegState {
    read: Vec<WaiterEntry>,
    write: Vec<WaiterEntry>,
    read_armed: bool,
    write_armed: bool,
    in_poller: bool,
}

struct SourceReg {
    raw: RawKey,
    key: usize,
    state: Mutex<RegState>,
}

#[derive(Default)]
struct Registry {
    by_raw: HashMap<RawKey, Arc<SourceReg>>,
    by_key: HashMap<usize, Arc<SourceReg>>,
}

struct Reactor {
    poller: Poller,
    registry: Mutex<Registry>,
    next_key: AtomicUsize,
    next_waiter: AtomicU64,
}

static REACTOR: OnceLock<&'static Reactor> = OnceLock::new();

fn reactor() -> &'static Reactor {
    *REACTOR.get_or_init(|| {
        let reactor: &'static Reactor = Box::leak(Box::new(Reactor {
            poller: Poller::new().expect("weaver io: failed to create polling::Poller"),
            registry: Mutex::new(Registry::default()),
            next_key: AtomicUsize::new(1),
            next_waiter: AtomicU64::new(1),
        }));
        thread::Builder::new()
            .name("weaver-reactor".to_string())
            .spawn(move || reactor_loop(reactor))
            .expect("weaver io: failed to spawn reactor thread");
        reactor
    })
}

fn reactor_loop(reactor: &'static Reactor) {
    let mut events = Events::new();
    loop {
        events.clear();
        match reactor.poller.wait(&mut events, None) {
            Ok(_) => {}
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => {
                // Never spin hot if the poller is in a bad state.
                thread::sleep(Duration::from_millis(1));
                continue;
            }
        }
        for event in events.iter() {
            let error_like =
                event.is_err().unwrap_or(false) || event.is_interrupt();
            reactor.handle_event(event.key, event.readable, event.writable, error_like);
        }
    }
}

fn remove_id(list: &mut Vec<WaiterEntry>, id: u64) -> bool {
    if let Some(pos) = list.iter().position(|entry| entry.id == id) {
        list.remove(pos);
        true
    } else {
        false
    }
}

impl Reactor {
    fn register<S: PollSource>(
        &self,
        source: &S,
        readable: bool,
        writable: bool,
        waker: Waker,
        case: u32,
    ) -> io::Result<u64> {
        debug_assert!(
            readable ^ writable,
            "Readiness waits on exactly one direction"
        );
        let raw = source.raw_key();
        let added_to_poller;
        let result;

        {
            let mut registry = lock(&self.registry);
            let reg = match registry.by_raw.get(&raw) {
                Some(reg) => reg.clone(),
                None => {
                    let mut key = self.next_key.fetch_add(1, Ordering::Relaxed);
                    if key == usize::MAX {
                        // Reserved by polling for notify(); skip it once.
                        key = self.next_key.fetch_add(1, Ordering::Relaxed);
                    }
                    let reg = Arc::new(SourceReg {
                        raw,
                        key,
                        state: Mutex::new(RegState::default()),
                    });
                    registry.by_raw.insert(raw, reg.clone());
                    registry.by_key.insert(key, reg.clone());
                    reg
                }
            };

            let mut state = lock(&reg.state);
            let id = self.next_waiter.fetch_add(1, Ordering::Relaxed);
            let was_in_poller = state.in_poller;
            let was_read_armed = state.read_armed;
            let was_write_armed = state.write_armed;
            let entry = WaiterEntry {
                id,
                waker,
                case,
            };
            let first_armed = if writable {
                state.write.push(entry);
                let first = !was_write_armed;
                state.write_armed = true;
                first
            } else {
                state.read.push(entry);
                let first = !was_read_armed;
                state.read_armed = true;
                first
            };

            let event = Event::new(reg.key, state.read_armed, state.write_armed);
            let attempt = if !was_in_poller {
                match source.poller_add(&self.poller, event) {
                    Ok(()) => {
                        state.in_poller = true;
                        Ok(())
                    }
                    Err(err) => Err(err),
                }
            } else if first_armed {
                source.poller_modify(&self.poller, event)
            } else {
                Ok(())
            };

            match attempt {
                Ok(()) => {
                    added_to_poller = !was_in_poller;
                    result = Ok(id);
                }
                Err(err) => {
                    if writable {
                        state.write.pop();
                        state.write_armed = was_write_armed;
                    } else {
                        state.read.pop();
                        state.read_armed = was_read_armed;
                    }
                    if !was_in_poller {
                        state.read_armed = false;
                        state.write_armed = false;
                        state.in_poller = false;
                        registry.by_raw.remove(&raw);
                        registry.by_key.remove(&reg.key);
                    }
                    added_to_poller = false;
                    result = Err(err);
                }
            }
        }

        if added_to_poller {
            // Wake the driver so a registration racing with it parking is not
            // missed (e.g. IOCP/AFD poll registration).
            let _ = self.poller.notify();
        }
        result
    }

    fn unregister<S: PollSource>(&self, source: &S, id: u64) {
        let raw = source.raw_key();
        let mut wake = Vec::new();

        {
            let mut registry = lock(&self.registry);
            let Some(reg) = registry.by_raw.get(&raw).cloned() else {
                return;
            };
            let mut state = lock(&reg.state);

            let removed = remove_id(&mut state.read, id) || remove_id(&mut state.write, id);

            if state.read.is_empty() && state.write.is_empty() {
                // Also reached when the reactor already drained the waiter on
                // an event (then this call is the one that cleans up the
                // poller entry, using the borrowed source).
                if state.in_poller {
                    let _ = source.poller_delete(&self.poller);
                    state.in_poller = false;
                }
                state.read_armed = false;
                state.write_armed = false;
                registry.by_raw.remove(&raw);
                registry.by_key.remove(&reg.key);
            } else if removed {
                // A direction became empty: disarm it if it was still armed
                // so the poller does not keep signaling nobody.
                let mut changed = false;
                if state.read.is_empty() && state.read_armed {
                    state.read_armed = false;
                    changed = true;
                }
                if state.write.is_empty() && state.write_armed {
                    state.write_armed = false;
                    changed = true;
                }
                if changed && state.in_poller {
                    let event = Event::new(reg.key, state.read_armed, state.write_armed);
                    if source.poller_modify(&self.poller, event).is_err() {
                        wake.append(&mut state.read);
                        wake.append(&mut state.write);
                        state.read_armed = false;
                        state.write_armed = false;
                    }
                }
            }
        }

        for entry in wake {
            let _ = wake_waiter(&entry.waker, entry.case, true);
        }
    }

    fn handle_event(&self, key: usize, readable: bool, writable: bool, error_like: bool) {
        let mut wake = Vec::new();

        {
            let registry = lock(&self.registry);
            let Some(reg) = registry.by_key.get(&key).cloned() else {
                return;
            };
            let mut state = lock(&reg.state);

            let signal_read = readable || error_like;
            let signal_write = writable || error_like;
            if signal_read {
                wake.append(&mut state.read);
                state.read_armed = false;
            }
            if signal_write {
                wake.append(&mut state.write);
                state.write_armed = false;
            }

            // The poller entry is oneshot: whatever was not signaled was still
            // disarmed by the event, so re-arm the directions that still have
            // waiters before waking anyone.
            let remaining_read = !state.read.is_empty();
            let remaining_write = !state.write.is_empty();
            if remaining_read || remaining_write {
                state.read_armed = remaining_read;
                state.write_armed = remaining_write;
                let event = Event::new(reg.key, remaining_read, remaining_write);
                if modify_raw(&self.poller, reg.raw, event).is_err() {
                    // Could not re-arm: wake the remaining waiters so they
                    // retry the syscall (and surface any real error).
                    wake.append(&mut state.read);
                    wake.append(&mut state.write);
                    state.read_armed = false;
                    state.write_armed = false;
                }
            } else {
                state.read_armed = false;
                state.write_armed = false;
            }
        }

        for entry in wake {
            let _ = wake_waiter(&entry.waker, entry.case, true);
        }
    }
}

/// Operation that completes when `source` is readable/writable.
///
/// Any number of operations may wait on the same source concurrently (same or
/// different directions); each one registers its own waiter id in the source's
/// per-direction waiter list. `unregister`/`Drop` removes only this waiter
/// (and deletes the poller entry when it was the last one), covering losing
/// `select!` arms and forced cancellation.
pub(crate) struct Readiness<'a, S: PollSource> {
    source: &'a S,
    readable: bool,
    writable: bool,
    waiter: Option<u64>,
    error: Option<io::Error>,
    out: Option<io::Result<()>>,
}

impl<'a, S: PollSource> Readiness<'a, S> {
    pub(crate) fn new(source: &'a S, readable: bool, writable: bool) -> Readiness<'a, S> {
        Readiness {
            source,
            readable,
            writable,
            waiter: None,
            error: None,
            out: None,
        }
    }
}

impl<S: PollSource> Operation for Readiness<'_, S> {
    type Output = io::Result<()>;

    fn try_ready(&mut self) -> bool {
        if self.out.is_some() {
            return true;
        }
        if let Some(err) = self.error.take() {
            self.out = Some(Err(err));
            return true;
        }
        false
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        if self.out.is_some() {
            return false;
        }
        if self.waiter.is_some() {
            self.unregister();
        }
        match reactor().register(
            self.source,
            self.readable,
            self.writable,
            waker.clone(),
            case,
        ) {
            Ok(id) => {
                self.waiter = Some(id);
                true
            }
            Err(err) => {
                self.error = Some(err);
                false
            }
        }
    }

    fn complete(&mut self, ok: bool) -> Complete {
        if self.out.is_some() {
            return Complete::Ready;
        }
        let result = if ok {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "io readiness wait cancelled",
            ))
        };
        self.out = Some(result);
        Complete::Ready
    }

    fn unregister(&mut self) {
        if let Some(id) = self.waiter.take() {
            reactor().unregister(self.source, id);
        }
    }

    fn take_output(&mut self) -> io::Result<()> {
        self.out
            .take()
            .expect("readiness operation output missing")
    }
}

impl<S: PollSource> Drop for Readiness<'_, S> {
    fn drop(&mut self) {
        // Forced cancellation or a losing `select!` arm: remove this waiter
        // (and the poller entry if it was the last one) before the borrowed
        // source can go away.
        self.unregister();
    }
}
