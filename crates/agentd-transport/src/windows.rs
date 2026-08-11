use crate::Endpoint;
use sha2::{Digest, Sha256};
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::windows::named_pipe::{
    ClientOptions, NamedPipeClient, NamedPipeServer, ServerOptions,
};

/// Convert a filesystem path to a Windows named pipe path.
///
/// e.g. `C:\Users\me\.agentd\agentd.sock` -> `\\.\pipe\agentd-<sha256[..16]>`
///
/// The pipe name is a deterministic digest of the normalized path so both the
/// daemon (bind) and the client (connect) derive the same name from the same
/// discovery value without an extra handshake.
pub fn path_to_pipe_name(path: &Path) -> String {
    let stem: String = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("agentd")
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_'))
        .take(32)
        .collect();
    let stem = if stem.is_empty() { "agentd" } else { &stem };
    let normalized = path
        .to_string_lossy()
        .replace('\\', "/")
        .to_ascii_lowercase();
    let digest = Sha256::digest(normalized.as_bytes());
    let hash = hex::encode(digest);
    format!(r"\\.\pipe\{}-{}", stem, &hash[..16])
}

/// Async listener wrapping a named-pipe server, exposing an accept loop that
/// matches the Unix/TCP listener interface.
pub struct PipeListener {
    path: PathBuf,
    pipe_name: String,
    current_server: NamedPipeServer,
}

impl PipeListener {
    pub fn bind(path: &Path) -> io::Result<Self> {
        let pipe_name = path_to_pipe_name(path);
        match ServerOptions::new()
            .first_pipe_instance(true)
            .create(&pipe_name)
        {
            Ok(server) => Ok(Self {
                path: path.to_path_buf(),
                pipe_name,
                current_server: server,
            }),
            Err(e)
                if e.raw_os_error()
                    == Some(windows_sys::Win32::Foundation::ERROR_ACCESS_DENIED as i32) =>
            {
                eprintln!(
                    "[agentd-transport] Named pipe {} busy (access denied), retrying without first_pipe_instance",
                    pipe_name
                );
                std::thread::sleep(std::time::Duration::from_millis(200));
                let server = ServerOptions::new().create(&pipe_name)?;
                Ok(Self {
                    path: path.to_path_buf(),
                    pipe_name,
                    current_server: server,
                })
            }
            Err(e) => Err(e),
        }
    }

    /// Accept the next connection, republishing a fresh pipe instance so the
    /// listener can serve multiple clients.
    pub async fn accept(&mut self) -> io::Result<PipeStream> {
        self.current_server.connect().await?;
        let connected = std::mem::replace(
            &mut self.current_server,
            ServerOptions::new().create(&self.pipe_name)?,
        );
        Ok(PipeStream::Server(connected))
    }

    /// The endpoint this listener was bound to.
    pub fn endpoint(&self) -> Endpoint {
        Endpoint::WindowsPipe(self.path.clone())
    }
}

/// Async stream wrapping either an accepted server pipe or an outgoing client
/// pipe.
pub enum PipeStream {
    Server(NamedPipeServer),
    Client(NamedPipeClient),
}

impl PipeStream {
    pub async fn connect(path: &Path) -> io::Result<Self> {
        let pipe_name = path_to_pipe_name(path);
        loop {
            match ClientOptions::new().open(&pipe_name) {
                Ok(client) => return Ok(PipeStream::Client(client)),
                Err(e)
                    if e.raw_os_error()
                        == Some(windows_sys::Win32::Foundation::ERROR_PIPE_BUSY as i32) =>
                {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
                Err(e) => return Err(e),
            }
        }
    }
}

impl AsyncRead for PipeStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            PipeStream::Server(s) => Pin::new(s).poll_read(cx, buf),
            PipeStream::Client(c) => Pin::new(c).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for PipeStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            PipeStream::Server(s) => Pin::new(s).poll_write(cx, buf),
            PipeStream::Client(c) => Pin::new(c).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            PipeStream::Server(s) => Pin::new(s).poll_flush(cx),
            PipeStream::Client(c) => Pin::new(c).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            PipeStream::Server(s) => Pin::new(s).poll_shutdown(cx),
            PipeStream::Client(c) => Pin::new(c).poll_shutdown(cx),
        }
    }
}

/// Probe whether a live server endpoint answers on the given path.
///
/// One non-blocking named-pipe open; `ERROR_PIPE_BUSY` means every published
/// instance is occupied, which still proves a server is listening. Do not
/// treat a busy pipe as absent and race a second daemon against it.
pub fn is_socket_path(path: &Path) -> bool {
    let pipe_name = path_to_pipe_name(path);
    match ClientOptions::new().open(&pipe_name) {
        Ok(_) => true,
        Err(error)
            if error.raw_os_error()
                == Some(windows_sys::Win32::Foundation::ERROR_PIPE_BUSY as i32) =>
        {
            true
        }
        Err(_) => false,
    }
}

/// Best-effort "remove" of a stale endpoint artifact. Windows named pipes have
/// no filesystem node, so nothing persists after the owning process exits.
pub fn remove_socket(path: &Path) {
    let pipe_name = path_to_pipe_name(path);
    if ClientOptions::new().open(&pipe_name).is_ok() {
        eprintln!(
            "[agentd-transport] Named pipe {} still open, will be replaced by new server",
            pipe_name
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    static PIPE_TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

    #[test]
    fn pipe_name_is_stable_and_normalized() {
        let a = path_to_pipe_name(Path::new(r"C:\Temp\Agentd\server.sock"));
        let b = path_to_pipe_name(Path::new("c:/temp/agentd/server.sock"));
        assert_eq!(a, b, "pipe names should be normalized consistently");
        assert!(
            a.starts_with(r"\\.\pipe\server-"),
            "unexpected pipe name: {}",
            a
        );
        assert_eq!(
            a.len(),
            r"\\.\pipe\".len() + "server".len() + 1 + 16
        );
    }

    #[test]
    fn pipe_name_falls_back_when_stem_is_empty() {
        let name = path_to_pipe_name(Path::new("..."));
        assert!(
            name.starts_with(r"\\.\pipe\agentd-"),
            "unexpected pipe name: {}",
            name
        );
    }

    #[tokio::test]
    async fn pipe_listener_roundtrips_bytes() {
        let path = std::env::temp_dir().join(format!(
            "agentd-pipe-probe-{}-{}.sock",
            std::process::id(),
            PIPE_TEST_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let mut listener = PipeListener::bind(&path).expect("bind named pipe");

        let server = tokio::spawn(async move {
            let mut stream = listener.accept().await.expect("accept");
            let mut buf = [0u8; 4];
            stream.read_exact(&mut buf).await.expect("read");
            stream.write_all(b"pong").await.expect("write");
            buf
        });

        let mut client = PipeStream::connect(&path).await.expect("connect");
        client.write_all(b"ping").await.expect("write");
        client.flush().await.expect("flush");
        let mut reply = [0u8; 4];
        client.read_exact(&mut reply).await.expect("read reply");

        assert_eq!(&server.await.expect("server task"), b"ping");
        assert_eq!(&reply, b"pong");
    }

    #[tokio::test]
    async fn busy_pipe_is_reported_as_a_live_socket_path() {
        let path = std::env::temp_dir().join(format!(
            "agentd-busy-pipe-probe-{}-{}.sock",
            std::process::id(),
            PIPE_TEST_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _listener = PipeListener::bind(&path).expect("bind named pipe");
        let _client = PipeStream::connect(&path).await.expect("occupy named pipe");

        assert!(
            is_socket_path(&path),
            "a busy named pipe must still be recognized as a live server endpoint"
        );
    }
}
