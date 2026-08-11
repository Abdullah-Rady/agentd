use crate::Endpoint;
use std::io::{self, Read, Write};

/// Blocking client-side stream, one enum across backends.
///
/// This is the abstraction that lets the client stay transport-agnostic:
/// `std::net::TcpStream`, `std::os::unix::net::UnixStream`, and the Windows
/// pipe file all implement `std::io::Read` and `std::io::Write`, so code
/// written against those traits works for every backend unchanged.
pub enum ClientStream {
    Tcp(std::net::TcpStream),
    #[cfg(unix)]
    Unix(std::os::unix::net::UnixStream),
    #[cfg(windows)]
    Pipe(std::fs::File),
}

impl ClientStream {
    pub fn connect(endpoint: &Endpoint) -> io::Result<Self> {
        match endpoint {
            Endpoint::Tcp(addr) => {
                let stream = std::net::TcpStream::connect(addr)?;
                stream.set_nodelay(true)?;
                Ok(ClientStream::Tcp(stream))
            }
            #[cfg(unix)]
            Endpoint::Unix(path) => {
                let stream = std::os::unix::net::UnixStream::connect(path)?;
                Ok(ClientStream::Unix(stream))
            }
            #[cfg(windows)]
            Endpoint::WindowsPipe(path) => {
                let pipe_name = crate::windows::path_to_pipe_name(path);
                // The daemon's pipe is single-instance and republished only
                // after the previous connection resolves, so a second client
                // can hit ERROR_PIPE_BUSY while an earlier connection is still
                // draining. Retry until a free instance appears (mirrors the
                // async PipeStream::connect loop).
                loop {
                    match std::fs::OpenOptions::new()
                        .read(true)
                        .write(true)
                        .open(&pipe_name)
                    {
                        Ok(file) => return Ok(ClientStream::Pipe(file)),
                        Err(e)
                            if e.raw_os_error()
                                == Some(
                                    windows_sys::Win32::Foundation::ERROR_PIPE_BUSY as i32,
                                ) =>
                        {
                            std::thread::sleep(std::time::Duration::from_millis(50));
                        }
                        Err(e) => return Err(e),
                    }
                }
            }
        }
    }

    /// Duplicate the handle so a background reader thread can own one half
    /// while the caller keeps the other.
    pub fn try_clone(&self) -> io::Result<Self> {
        match self {
            ClientStream::Tcp(s) => s.try_clone().map(ClientStream::Tcp),
            #[cfg(unix)]
            ClientStream::Unix(s) => s.try_clone().map(ClientStream::Unix),
            #[cfg(windows)]
            ClientStream::Pipe(f) => f.try_clone().map(ClientStream::Pipe),
        }
    }

    /// Set a read timeout for blocking reads, when the backend supports it.
    /// Windows pipe files expose no socket-style timeouts, so this is a no-op
    /// there.
    pub fn set_read_timeout(&self, timeout: Option<std::time::Duration>) -> io::Result<()> {
        match self {
            ClientStream::Tcp(s) => s.set_read_timeout(timeout),
            #[cfg(unix)]
            ClientStream::Unix(s) => s.set_read_timeout(timeout),
            #[cfg(windows)]
            ClientStream::Pipe(_) => Ok(()),
        }
    }
}

impl Read for ClientStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            ClientStream::Tcp(s) => s.read(buf),
            #[cfg(unix)]
            ClientStream::Unix(s) => s.read(buf),
            #[cfg(windows)]
            ClientStream::Pipe(f) => f.read(buf),
        }
    }
}

impl Write for ClientStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            ClientStream::Tcp(s) => s.write(buf),
            #[cfg(unix)]
            ClientStream::Unix(s) => s.write(buf),
            #[cfg(windows)]
            ClientStream::Pipe(f) => f.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            ClientStream::Tcp(s) => s.flush(),
            #[cfg(unix)]
            ClientStream::Unix(s) => s.flush(),
            #[cfg(windows)]
            ClientStream::Pipe(f) => f.flush(),
        }
    }
}
