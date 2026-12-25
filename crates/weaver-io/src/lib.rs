//! IO for weaver.
//!
//! * [`net`]: single-syscall socket operations as `Operation`s
//!   (`TcpListener::accept`, `TcpStream::read`/`write`, `UdpSocket::recv_from`/
//!   `send_to`), driven by a dedicated `polling` reactor thread. Blocking form
//!   is `.wait()`; timeout/cancellation by racing with `sleep`/
//!   `token.cancelled()` or `sleep` in `select!`. Composite helpers
//!   (`read_exact`, `write_all`) block on the current task and have
//!   `_with_cancel` variants taking a `&CancelToken`. DNS runs on the blocking
//!   pool.
//! * [`fs`]: blocking-pool backed filesystem operations exposed as
//!   `Operation`s (function/method return types plus the named `FileRead`
//!   operation). Operation construction allocates no job machinery; the job is
//!   built and submitted lazily on the first `register`, in a single `Arc`
//!   that holds work data, completion slot and waker. Dropping an op before
//!   the job is claimed skips it (best effort), while a running syscall
//!   finishes on its thread and its result is dropped there.
//! * [`Ticker`]: fixed-schedule repeating timer helper over `sleep`.

pub mod fs;
pub mod net;
mod reactor;
mod ticker;

pub use fs::{DirEntry, File, FileRead, OpenOptions};
pub use net::{
    Accept, Read, RecvFrom, SendTo, Shutdown, TcpListener, TcpStream, UdpSocket, Write,
};
pub use ticker::Ticker;
