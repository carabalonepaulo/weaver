//! Non-blocking sockets driven by the `polling` reactor, exposed as
//! single-syscall `Operation`s.
//!
//! Operation-first: `listener.accept()`, `stream.read(&mut buf)`,
//! `stream.write(&buf)`, `udp.recv_from(&mut buf)` and `udp.send_to(&buf, addr)`
//! return lightweight operation values. Use `.wait(ctx)` for blocking style or
//! put them directly in `select!` to race against `ctx.sleep(d)` (timeout),
//! `token.cancelled()` or another operation:
//!
//! ```ignore
//! let n = stream.read(&mut buf).wait(ctx)?;
//!
//! select!(ctx,
//!     n = stream.read(&mut buf) => { handle(&buf[..n]); }
//!     _ = token.cancelled() => { break; }
//!     _ = ctx.sleep(timeout) => { /* timed out */ }
//! );
//! ```
//!
//! Each operation tries the syscall in `try_ready`; on `WouldBlock` it waits
//! for readiness through [`Readiness`] and the select engine retries it
//! (`Complete::Pending`). Multi-syscall helpers (`read_exact`, `write_all`) stay
//! blocking-style methods taking `&mut Context`; the `_with_cancel` variants
//! also take a `&CancelToken` and race each step against `token.cancelled()`.
//!
//! `bind`/`connect` are blocking-style because DNS resolution
//! (`ToSocketAddrs`) runs on the blocking pool; `connect_addr` is the
//! blocking-style form for an already-resolved `SocketAddr`.
//!
//! The reactor registers one poller entry per source (raw handle) and keeps a
//! waiter list per direction, so concurrent waits on the same socket (e.g.
//! reader + writer tasks, or `readable()` and `writable()` in the same
//! `select!`) are supported.

use std::io;
use std::net::{SocketAddr, ToSocketAddrs};

use socket2::{Domain, Protocol, Socket, Type};
use weaver_runtime::{Context, JoinError};
use weaver_sync::CancelToken;
use weaver_sync_core::{Complete, Operation, Waker};

use crate::reactor::{PollSource, Readiness};

pub use std::net::Shutdown;

fn retryable(err: &io::Error) -> bool {
    err.kind() == io::ErrorKind::WouldBlock || err.kind() == io::ErrorKind::Interrupted
}

fn cancelled_error() -> io::Error {
    io::Error::new(io::ErrorKind::Interrupted, "operation cancelled")
}

fn eof_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::UnexpectedEof,
        "failed to fill whole buffer",
    )
}

fn write_zero_error() -> io::Error {
    io::Error::new(io::ErrorKind::WriteZero, "failed to write whole buffer")
}

/// Extracts an error stored by a readiness registration failure.
fn readiness_error<S: PollSource>(readiness: &mut Readiness<'_, S>) -> Option<io::Error> {
    if !readiness.try_ready() {
        return None;
    }
    match readiness.take_output() {
        Ok(()) => None,
        Err(err) => Some(err),
    }
}

fn resolve<A: ToSocketAddrs + Send + 'static>(
    ctx: &mut Context,
    addr: A,
) -> io::Result<Vec<SocketAddr>> {
    match ctx
        .spawn_blocking(move || addr.to_socket_addrs().map(|it| it.collect::<Vec<_>>()))
        .join()
        .wait(ctx)
    {
        Ok(result) => result,
        Err(JoinError::Panicked(payload)) => std::panic::resume_unwind(payload),
        Err(JoinError::Cancelled) => Err(io::Error::other("address resolution cancelled")),
    }
}

fn no_addresses() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "could not resolve to any addresses",
    )
}

/// Races a single operation against `cancel.cancelled()` using the select
/// engine directly (this crate sits below the `select!` macro).
fn wait_or_cancel<O: Operation>(
    ctx: &mut Context,
    mut op: O,
    cancel: &CancelToken,
) -> Result<O::Output, io::Error> {
    let mut cancelled = cancel.cancelled();
    let winner = {
        let mut arms: [&mut dyn weaver_sync_core::OperationDyn; 2] =
            [&mut op, &mut cancelled];
        weaver_sync_core::select(ctx, &mut arms)
    };
    if winner == 0 {
        Ok(op.take_output())
    } else {
        let _ = cancelled.take_output();
        Err(cancelled_error())
    }
}

// ---------------------------------------------------------------------------
// TcpListener
// ---------------------------------------------------------------------------

pub struct TcpListener {
    inner: std::net::TcpListener,
}

impl TcpListener {
    pub fn bind<A: ToSocketAddrs + Send + 'static>(ctx: &mut Context, addr: A) -> io::Result<Self> {
        let addrs = resolve(ctx, addr)?;
        let mut last_error = None;
        for addr in addrs {
            match std::net::TcpListener::bind(addr) {
                Ok(listener) => {
                    listener.set_nonblocking(true)?;
                    return Ok(TcpListener { inner: listener });
                }
                Err(err) => last_error = Some(err),
            }
        }
        Err(last_error.unwrap_or_else(no_addresses))
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }

    pub fn try_accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let (stream, addr) = self.inner.accept()?;
        stream.set_nonblocking(true)?;
        Ok((TcpStream { inner: stream }, addr))
    }

    /// Operation that accepts one connection (single `accept` syscall retried
    /// on readiness). Blocking form: `listener.accept().wait(ctx)`.
    pub fn accept(&self) -> Accept<'_> {
        Accept {
            listener: self,
            readiness: Readiness::new(&self.inner, true, false),
            out: None,
        }
    }

    /// Raw readability wait (escape hatch; prefer [`TcpListener::accept`]).
    pub fn readable(&self) -> impl Operation<Output = io::Result<()>> + '_ {
        Readiness::new(&self.inner, true, false)
    }
}

impl std::fmt::Debug for TcpListener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TcpListener")
            .field("local_addr", &self.local_addr().ok())
            .finish()
    }
}

/// Operation returned by [`TcpListener::accept`].
pub struct Accept<'a> {
    listener: &'a TcpListener,
    readiness: Readiness<'a, std::net::TcpListener>,
    out: Option<io::Result<(TcpStream, SocketAddr)>>,
}

impl Operation for Accept<'_> {
    type Output = io::Result<(TcpStream, SocketAddr)>;

    fn try_ready(&mut self) -> bool {
        if self.out.is_some() {
            return true;
        }
        if let Some(err) = readiness_error(&mut self.readiness) {
            self.out = Some(Err(err));
            return true;
        }
        match self.listener.try_accept() {
            Err(err) if retryable(&err) => false,
            res => {
                self.out = Some(res);
                true
            }
        }
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        self.readiness.register(waker, case)
    }

    fn complete(&mut self, _ok: bool) -> Complete {
        Complete::Pending
    }

    fn unregister(&mut self) {
        self.readiness.unregister();
    }

    fn take_output(&mut self) -> io::Result<(TcpStream, SocketAddr)> {
        self.out.take().expect("accept operation output missing")
    }
}

// ---------------------------------------------------------------------------
// TcpStream
// ---------------------------------------------------------------------------

pub struct TcpStream {
    inner: std::net::TcpStream,
}

impl TcpStream {
    /// Resolves `addr` on the blocking pool and connects (blocking style).
    pub fn connect<A: ToSocketAddrs + Send + 'static>(
        ctx: &mut Context,
        addr: A,
    ) -> io::Result<Self> {
        let addrs = resolve(ctx, addr)?;
        let mut last_error = None;
        for addr in addrs {
            match Self::connect_addr(ctx, addr) {
                Ok(stream) => return Ok(stream),
                Err(err) => last_error = Some(err),
            }
        }
        Err(last_error.unwrap_or_else(no_addresses))
    }

    /// Connects to an already-resolved address (blocking style; nonblocking
    /// connect + readiness wait on writable + `take_error`).
    pub fn connect_addr(ctx: &mut Context, addr: SocketAddr) -> io::Result<Self> {
        let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
        socket.set_nonblocking(true)?;
        match socket.connect(&addr.into()) {
            Ok(()) => {}
            Err(err) if retryable(&err) => {
                Readiness::new(&socket, false, true).wait(ctx)?;
                if let Some(err) = socket.take_error()? {
                    return Err(err);
                }
            }
            Err(err) => return Err(err),
        }
        let inner: std::net::TcpStream = socket.into();
        inner.set_nonblocking(true)?;
        Ok(TcpStream { inner })
    }

    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.inner.peer_addr()
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }

    pub fn try_clone(&self) -> io::Result<TcpStream> {
        let inner = self.inner.try_clone()?;
        inner.set_nonblocking(true)?;
        Ok(TcpStream { inner })
    }

    pub fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        self.inner.set_nodelay(nodelay)
    }

    pub fn nodelay(&self) -> io::Result<bool> {
        self.inner.nodelay()
    }

    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        self.inner.shutdown(how)
    }

    pub fn try_read(&self, buf: &mut [u8]) -> io::Result<usize> {
        let mut stream = &self.inner;
        io::Read::read(&mut stream, buf)
    }

    pub fn try_write(&self, buf: &[u8]) -> io::Result<usize> {
        let mut stream = &self.inner;
        io::Write::write(&mut stream, buf)
    }

    /// Operation that reads into `buf` (single `read` syscall retried on
    /// readiness). Blocking form: `stream.read(&mut buf).wait(ctx)`.
    pub fn read<'a, 'b>(&'a self, buf: &'b mut [u8]) -> Read<'a, 'b> {
        Read {
            stream: self,
            buf,
            readiness: Readiness::new(&self.inner, true, false),
            out: None,
        }
    }

    /// Operation that writes from `buf` (single `write` syscall retried on
    /// readiness). May write fewer bytes; the body receives `io::Result<usize>`.
    pub fn write<'a, 'b>(&'a self, buf: &'b [u8]) -> Write<'a, 'b> {
        Write {
            stream: self,
            buf,
            readiness: Readiness::new(&self.inner, false, true),
            out: None,
        }
    }

    /// Reads until `buf` is filled (composite helper, blocking style).
    pub fn read_exact(&self, ctx: &mut Context, buf: &mut [u8]) -> io::Result<()> {
        let mut off = 0;
        while off < buf.len() {
            match self.read(&mut buf[off..]).wait(ctx)? {
                0 => return Err(eof_error()),
                n => off += n,
            }
        }
        Ok(())
    }

    /// `read_exact` with cooperative cancellation: each step races the read
    /// operation against `cancel.cancelled()`; returns `ErrorKind::Interrupted`
    /// when the token is cancelled (bytes already read stay in `buf`).
    pub fn read_exact_with_cancel(
        &self,
        ctx: &mut Context,
        buf: &mut [u8],
        cancel: &CancelToken,
    ) -> io::Result<()> {
        let mut off = 0;
        while off < buf.len() {
            if cancel.is_cancelled() {
                return Err(cancelled_error());
            }
            let n = match wait_or_cancel(ctx, self.read(&mut buf[off..]), cancel) {
                Ok(result) => result?,
                Err(err) => return Err(err),
            };
            if n == 0 {
                return Err(eof_error());
            }
            off += n;
        }
        Ok(())
    }

    /// Writes all of `buf` (composite helper, blocking style).
    pub fn write_all(&self, ctx: &mut Context, buf: &[u8]) -> io::Result<()> {
        let mut off = 0;
        while off < buf.len() {
            match self.write(&buf[off..]).wait(ctx)? {
                0 => return Err(write_zero_error()),
                n => off += n,
            }
        }
        Ok(())
    }

    /// `write_all` with cooperative cancellation: each step races the write
    /// operation against `cancel.cancelled()`. Bytes already written are not
    /// rolled back.
    pub fn write_all_with_cancel(
        &self,
        ctx: &mut Context,
        buf: &[u8],
        cancel: &CancelToken,
    ) -> io::Result<()> {
        let mut off = 0;
        while off < buf.len() {
            if cancel.is_cancelled() {
                return Err(cancelled_error());
            }
            let n = match wait_or_cancel(ctx, self.write(&buf[off..]), cancel) {
                Ok(result) => result?,
                Err(err) => return Err(err),
            };
            if n == 0 {
                return Err(write_zero_error());
            }
            off += n;
        }
        Ok(())
    }

    /// Raw readability wait (escape hatch; prefer [`TcpStream::read`]).
    pub fn readable(&self) -> impl Operation<Output = io::Result<()>> + '_ {
        Readiness::new(&self.inner, true, false)
    }

    /// Raw writability wait (escape hatch; prefer [`TcpStream::write`]).
    pub fn writable(&self) -> impl Operation<Output = io::Result<()>> + '_ {
        Readiness::new(&self.inner, false, true)
    }
}

impl std::fmt::Debug for TcpStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TcpStream")
            .field("local_addr", &self.local_addr().ok())
            .field("peer_addr", &self.peer_addr().ok())
            .finish()
    }
}

/// Operation returned by [`TcpStream::read`].
pub struct Read<'a, 'b> {
    stream: &'a TcpStream,
    buf: &'b mut [u8],
    readiness: Readiness<'a, std::net::TcpStream>,
    out: Option<io::Result<usize>>,
}

impl Operation for Read<'_, '_> {
    type Output = io::Result<usize>;

    fn try_ready(&mut self) -> bool {
        if self.out.is_some() {
            return true;
        }
        if let Some(err) = readiness_error(&mut self.readiness) {
            self.out = Some(Err(err));
            return true;
        }
        match self.stream.try_read(&mut *self.buf) {
            Err(err) if retryable(&err) => false,
            res => {
                self.out = Some(res);
                true
            }
        }
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        self.readiness.register(waker, case)
    }

    fn complete(&mut self, _ok: bool) -> Complete {
        Complete::Pending
    }

    fn unregister(&mut self) {
        self.readiness.unregister();
    }

    fn take_output(&mut self) -> io::Result<usize> {
        self.out.take().expect("read operation output missing")
    }
}

/// Operation returned by [`TcpStream::write`].
pub struct Write<'a, 'b> {
    stream: &'a TcpStream,
    buf: &'b [u8],
    readiness: Readiness<'a, std::net::TcpStream>,
    out: Option<io::Result<usize>>,
}

impl Operation for Write<'_, '_> {
    type Output = io::Result<usize>;

    fn try_ready(&mut self) -> bool {
        if self.out.is_some() {
            return true;
        }
        if let Some(err) = readiness_error(&mut self.readiness) {
            self.out = Some(Err(err));
            return true;
        }
        match self.stream.try_write(self.buf) {
            Err(err) if retryable(&err) => false,
            res => {
                self.out = Some(res);
                true
            }
        }
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        self.readiness.register(waker, case)
    }

    fn complete(&mut self, _ok: bool) -> Complete {
        Complete::Pending
    }

    fn unregister(&mut self) {
        self.readiness.unregister();
    }

    fn take_output(&mut self) -> io::Result<usize> {
        self.out.take().expect("write operation output missing")
    }
}

// ---------------------------------------------------------------------------
// UdpSocket
// ---------------------------------------------------------------------------

pub struct UdpSocket {
    inner: std::net::UdpSocket,
}

impl UdpSocket {
    pub fn bind<A: ToSocketAddrs + Send + 'static>(ctx: &mut Context, addr: A) -> io::Result<Self> {
        let addrs = resolve(ctx, addr)?;
        let mut last_error = None;
        for addr in addrs {
            match std::net::UdpSocket::bind(addr) {
                Ok(socket) => {
                    socket.set_nonblocking(true)?;
                    return Ok(UdpSocket { inner: socket });
                }
                Err(err) => last_error = Some(err),
            }
        }
        Err(last_error.unwrap_or_else(no_addresses))
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }

    pub fn try_send_to(&self, buf: &[u8], addr: SocketAddr) -> io::Result<usize> {
        self.inner.send_to(buf, addr)
    }

    pub fn try_recv_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        self.inner.recv_from(buf)
    }

    /// Operation that sends one datagram and returns the number of bytes sent.
    pub fn send_to<'a, 'b>(&'a self, buf: &'b [u8], addr: SocketAddr) -> SendTo<'a, 'b> {
        SendTo {
            socket: self,
            buf,
            addr,
            readiness: Readiness::new(&self.inner, false, true),
            out: None,
        }
    }

    /// Operation that receives one datagram into `buf`.
    pub fn recv_from<'a, 'b>(&'a self, buf: &'b mut [u8]) -> RecvFrom<'a, 'b> {
        RecvFrom {
            socket: self,
            buf,
            readiness: Readiness::new(&self.inner, true, false),
            out: None,
        }
    }

    /// Raw readability wait (escape hatch; prefer [`UdpSocket::recv_from`]).
    pub fn readable(&self) -> impl Operation<Output = io::Result<()>> + '_ {
        Readiness::new(&self.inner, true, false)
    }

    /// Raw writability wait (escape hatch; prefer [`UdpSocket::send_to`]).
    pub fn writable(&self) -> impl Operation<Output = io::Result<()>> + '_ {
        Readiness::new(&self.inner, false, true)
    }
}

impl std::fmt::Debug for UdpSocket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UdpSocket")
            .field("local_addr", &self.local_addr().ok())
            .finish()
    }
}

/// Operation returned by [`UdpSocket::recv_from`].
pub struct RecvFrom<'a, 'b> {
    socket: &'a UdpSocket,
    buf: &'b mut [u8],
    readiness: Readiness<'a, std::net::UdpSocket>,
    out: Option<io::Result<(usize, SocketAddr)>>,
}

impl Operation for RecvFrom<'_, '_> {
    type Output = io::Result<(usize, SocketAddr)>;

    fn try_ready(&mut self) -> bool {
        if self.out.is_some() {
            return true;
        }
        if let Some(err) = readiness_error(&mut self.readiness) {
            self.out = Some(Err(err));
            return true;
        }
        match self.socket.try_recv_from(&mut *self.buf) {
            Err(err) if retryable(&err) => false,
            res => {
                self.out = Some(res);
                true
            }
        }
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        self.readiness.register(waker, case)
    }

    fn complete(&mut self, _ok: bool) -> Complete {
        Complete::Pending
    }

    fn unregister(&mut self) {
        self.readiness.unregister();
    }

    fn take_output(&mut self) -> io::Result<(usize, SocketAddr)> {
        self.out
            .take()
            .expect("recv_from operation output missing")
    }
}

/// Operation returned by [`UdpSocket::send_to`].
pub struct SendTo<'a, 'b> {
    socket: &'a UdpSocket,
    buf: &'b [u8],
    addr: SocketAddr,
    readiness: Readiness<'a, std::net::UdpSocket>,
    out: Option<io::Result<usize>>,
}

impl Operation for SendTo<'_, '_> {
    type Output = io::Result<usize>;

    fn try_ready(&mut self) -> bool {
        if self.out.is_some() {
            return true;
        }
        if let Some(err) = readiness_error(&mut self.readiness) {
            self.out = Some(Err(err));
            return true;
        }
        match self.socket.try_send_to(self.buf, self.addr) {
            Err(err) if retryable(&err) => false,
            res => {
                self.out = Some(res);
                true
            }
        }
    }

    fn register(&mut self, waker: &Waker, case: u32) -> bool {
        self.readiness.register(waker, case)
    }

    fn complete(&mut self, _ok: bool) -> Complete {
        Complete::Pending
    }

    fn unregister(&mut self) {
        self.readiness.unregister();
    }

    fn take_output(&mut self) -> io::Result<usize> {
        self.out.take().expect("send_to operation output missing")
    }
}
