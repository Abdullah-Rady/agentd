use crate::Endpoint;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// Async server-side listener, one enum across backends.
///
/// `accept` takes `&mut self` because the Windows named-pipe listener must
/// republish a fresh pipe instance on every accept.
pub enum Listener {
    Tcp(tokio::net::TcpListener),
    #[cfg(unix)]
    Unix(tokio::net::UnixListener),
    #[cfg(windows)]
    Pipe(crate::windows::PipeListener),
}

impl Listener {
    pub async fn bind(endpoint: &Endpoint) -> io::Result<Self> {
        match endpoint {
            Endpoint::Tcp(addr) => {
                let listener = tokio::net::TcpListener::bind(addr).await?;
                Ok(Listener::Tcp(listener))
            }
            #[cfg(unix)]
            Endpoint::Unix(path) => {
                let listener = tokio::net::UnixListener::bind(path)?;
                Ok(Listener::Unix(listener))
            }
            #[cfg(windows)]
            Endpoint::WindowsPipe(path) => {
                let listener = crate::windows::PipeListener::bind(path)?;
                Ok(Listener::Pipe(listener))
            }
        }
    }

    /// Accept the next connection.
    pub async fn accept(&mut self) -> io::Result<Stream> {
        match self {
            Listener::Tcp(listener) => {
                let (stream, _) = listener.accept().await?;
                Ok(Stream::Tcp(stream))
            }
            #[cfg(unix)]
            Listener::Unix(listener) => {
                let (stream, _) = listener.accept().await?;
                Ok(Stream::Unix(stream))
            }
            #[cfg(windows)]
            Listener::Pipe(listener) => listener.accept().await.map(Stream::Pipe),
        }
    }

    /// The actual bound endpoint. For TCP this reports the OS-assigned port
    /// when bound with port 0; for UDS/pipes it is the bind path.
    pub fn local_endpoint(&self) -> io::Result<Endpoint> {
        match self {
            Listener::Tcp(listener) => Ok(Endpoint::Tcp(listener.local_addr()?)),
            #[cfg(unix)]
            Listener::Unix(listener) => {
                let addr = listener.local_addr()?;
                let path = addr
                    .as_pathname()
                    .ok_or_else(|| io::Error::other("unix listener has no pathname"))?
                    .to_path_buf();
                Ok(Endpoint::Unix(path))
            }
            #[cfg(windows)]
            Listener::Pipe(listener) => Ok(listener.endpoint()),
        }
    }
}

/// Async stream, one enum across backends. Implements `AsyncRead`/`AsyncWrite`
/// so `tokio::io::split` and the protocol codec work unchanged.
pub enum Stream {
    Tcp(tokio::net::TcpStream),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
    #[cfg(windows)]
    Pipe(crate::windows::PipeStream),
}

impl Stream {
    /// Connect to a server endpoint. On Windows this retries on
    /// `ERROR_PIPE_BUSY` until a free pipe instance appears.
    pub async fn connect(endpoint: &Endpoint) -> io::Result<Self> {
        match endpoint {
            Endpoint::Tcp(addr) => {
                let stream = tokio::net::TcpStream::connect(addr).await?;
                stream.set_nodelay(true)?;
                Ok(Stream::Tcp(stream))
            }
            #[cfg(unix)]
            Endpoint::Unix(path) => {
                let stream = tokio::net::UnixStream::connect(path).await?;
                Ok(Stream::Unix(stream))
            }
            #[cfg(windows)]
            Endpoint::WindowsPipe(path) => {
                let stream = crate::windows::PipeStream::connect(path).await?;
                Ok(Stream::Pipe(stream))
            }
        }
    }

    /// Split into owned read/write halves for concurrent use.
    pub fn into_split(self) -> (tokio::io::ReadHalf<Self>, tokio::io::WriteHalf<Self>) {
        tokio::io::split(self)
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Stream::Tcp(s) => Pin::new(s).poll_read(cx, buf),
            #[cfg(unix)]
            Stream::Unix(s) => Pin::new(s).poll_read(cx, buf),
            #[cfg(windows)]
            Stream::Pipe(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Stream::Tcp(s) => Pin::new(s).poll_write(cx, buf),
            #[cfg(unix)]
            Stream::Unix(s) => Pin::new(s).poll_write(cx, buf),
            #[cfg(windows)]
            Stream::Pipe(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Stream::Tcp(s) => Pin::new(s).poll_flush(cx),
            #[cfg(unix)]
            Stream::Unix(s) => Pin::new(s).poll_flush(cx),
            #[cfg(windows)]
            Stream::Pipe(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Stream::Tcp(s) => Pin::new(s).poll_shutdown(cx),
            #[cfg(unix)]
            Stream::Unix(s) => Pin::new(s).poll_shutdown(cx),
            #[cfg(windows)]
            Stream::Pipe(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn tcp_listener_roundtrips_bytes() {
        let endpoint = Endpoint::tcp_ephemeral();
        let mut listener = Listener::bind(&endpoint).await.expect("bind");
        let bound = listener.local_endpoint().expect("local endpoint");

        let server = tokio::spawn(async move {
            let mut stream = listener.accept().await.expect("accept");
            let mut buf = [0u8; 4];
            stream.read_exact(&mut buf).await.expect("read");
            stream.write_all(b"pong").await.expect("write");
            buf
        });

        let mut client = Stream::connect(&bound).await.expect("connect");
        client.write_all(b"ping").await.expect("write");
        client.flush().await.expect("flush");
        let mut reply = [0u8; 4];
        client.read_exact(&mut reply).await.expect("read reply");

        assert_eq!(&server.await.expect("server task"), b"ping");
        assert_eq!(&reply, b"pong");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_listener_roundtrips_bytes() {
        let dir = std::env::temp_dir().join(format!("agentd-transport-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("round-trip.sock");
        crate::remove_socket(&path);

        let mut listener = Listener::bind(&Endpoint::Unix(path.clone()))
            .await
            .expect("bind");
        assert!(crate::is_socket_path(&path), "bound socket path exists");

        let server = tokio::spawn(async move {
            let mut stream = listener.accept().await.expect("accept");
            let mut buf = [0u8; 5];
            stream.read_exact(&mut buf).await.expect("read");
            stream.write_all(b"pong\n").await.expect("write");
            buf
        });

        let mut client = Stream::connect(&Endpoint::Unix(path.clone()))
            .await
            .expect("connect");
        client.write_all(b"ping\n").await.expect("write");
        let mut reply = [0u8; 5];
        client.read_exact(&mut reply).await.expect("read");

        assert_eq!(&server.await.expect("server task"), b"ping\n");
        assert_eq!(&reply, b"pong\n");

        crate::remove_socket(&path);
        assert!(
            !crate::is_socket_path(&path),
            "remove_socket unlinks the path"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
