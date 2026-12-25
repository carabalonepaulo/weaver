//! IO for weaver.
//!
//! * [`net`]: single-syscall socket operations as `Operation`s
//!   (`TcpListener::accept`, `TcpStream::read`/`write`, `UdpSocket::recv_from`/
//!   `send_to`), driven by a dedicated `polling` reactor thread. Blocking form
//!   is `.wait(ctx)`; timeout/cancellation by racing with `ctx.sleep`/
//!   `token.cancelled()` in `select!`. Composite helpers (`read_exact`,
//!   `write_all`) take `ctx` and have `_with_cancel` variants taking a
//!   `&CancelToken`. DNS runs on the blocking pool.
//! * [`fs`]: blocking-pool backed filesystem operations exposed as
//!   `Operation`s (`FsOp<T>`/`FileRead`). Jobs are submitted eagerly when the
//!   operation is created; dropping an op before the job is claimed skips the
//!   closure (best effort), while a running syscall finishes on its thread and
//!   its result is dropped there.
//! * [`Ticker`]: fixed-schedule repeating timer helper over `ctx.sleep`.

pub mod fs;
pub mod net;
mod reactor;
mod ticker;

pub use fs::{DirEntry, File, FileRead, FsOp, OpenOptions};
pub use net::{
    Accept, Read, RecvFrom, SendTo, Shutdown, TcpListener, TcpStream, UdpSocket, Write,
};
pub use ticker::Ticker;
