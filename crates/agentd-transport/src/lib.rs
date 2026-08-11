//! Local IPC transport for agentd: Unix domain sockets, Windows named pipes,
//! or TCP, one API.
//!
//! Everything here lives in its own crate so both `agentd-daemon` (async,
//! `tokio`) and `agentd-client` (blocking, `std`) can share the same endpoint
//! and stream abstractions without depending on each other.
//!
//! Two parallel stream surfaces:
//! - [`Listener`]/[`Stream`] — async, `tokio`-based, used by the daemon.
//! - [`ClientStream`] — blocking, `std::io::{Read, Write}`, used by the client.
//!   Both `std::net::TcpStream` and `std::os::unix::net::UnixStream` implement
//!   those exact traits, so client code never touches the concrete type.
//!
//! Backends by platform:
//! - Unix: UDS (`tokio::net::Unix*`, `std::os::unix::net::UnixStream`).
//! - Windows: named pipes (`tokio::net::windows::named_pipe`), with the pipe
//!   name derived deterministically from the endpoint path.
//! - Any platform (opt-in): TCP.

use std::path::Path;

mod client_stream;
pub mod discovery;
mod endpoint;
mod listener;

pub use client_stream::ClientStream;
pub use discovery::{data_dir, default_endpoint, endpoint_file_path, load_endpoint, save_endpoint};
pub use endpoint::Endpoint;
pub use listener::{Listener, Stream};

#[cfg(windows)]
mod windows;

/// Probe whether a live server endpoint answers on the given path.
///
/// On Unix this is a filesystem existence check. On Windows it performs one
/// non-blocking named-pipe open and treats `ERROR_PIPE_BUSY` as live, since a
/// busy published instance proves a server is listening.
pub fn is_socket_path(path: &Path) -> bool {
    #[cfg(unix)]
    {
        path.exists()
    }
    #[cfg(windows)]
    {
        windows::is_socket_path(path)
    }
}

/// Remove a stale server endpoint artifact, if any.
///
/// Unix: unlinks the socket file. Windows: no-op — a named pipe has no
/// filesystem node, so nothing persists after the owning process exits.
pub fn remove_socket(path: &Path) {
    #[cfg(unix)]
    {
        let _ = std::fs::remove_file(path);
    }
    #[cfg(windows)]
    {
        let _ = windows::remove_socket(path);
    }
}
