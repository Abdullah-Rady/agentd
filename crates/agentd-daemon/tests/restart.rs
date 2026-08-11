//! Graceful shutdown -> restart on the same endpoint. The daemon is a
//! stop-and-restart model (no in-place reload): a `Shutdown` request winds the
//! accept loop down, the process exits, and the next daemon rebinds the same
//! endpoint. This locks in that cycle for the fixed-path backends (UDS on Unix,
//! named pipe on Windows) — mirroring what `main.rs` does in production
//! (remove stale socket under the lock, then bind).

use agentd_daemon::config::Config;
use agentd_daemon::server::Daemon;
use agentd_daemon::transport::{Endpoint, Stream, remove_socket};
use agentd_protocol::{ReplyKind, Request, RequestKind, decode_reply, encode_request};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

async fn bind_and_ping(endpoint: &Endpoint, cfg: Arc<Config>, dir: std::path::PathBuf) -> Endpoint {
    // Production main.rs unlinks the stale socket artifact before bind (no-op
    // on Windows where pipes leave nothing behind).
    if let Some(path) = endpoint.path_name() {
        remove_socket(path);
    }
    let daemon = Daemon::bind(endpoint, cfg, dir).await.unwrap();
    let bound = daemon.local_endpoint();
    tokio::spawn(async move { daemon.run().await });
    bound
}

async fn ping(bound: &Endpoint) -> bool {
    let mut stream = match Stream::connect(bound).await {
        Ok(s) => s,
        Err(_) => return false,
    };
    let line = encode_request(&Request {
        id: 1,
        kind: RequestKind::Ping,
    })
    .unwrap();
    stream.write_all(line.as_bytes()).await.unwrap();
    let mut reader = BufReader::new(stream);
    let mut buf = String::new();
    if reader.read_line(&mut buf).await.unwrap_or(0) == 0 {
        return false;
    }
    matches!(
        decode_reply(&buf).map(|r| r.kind),
        Ok(ReplyKind::Pong)
    )
}

async fn request_shutdown(bound: &Endpoint) {
    let mut stream = Stream::connect(bound).await.unwrap();
    let line = encode_request(&Request {
        id: 1,
        kind: RequestKind::Shutdown,
    })
    .unwrap();
    stream.write_all(line.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    // Give the daemon a moment to drain and wind down the accept loop.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
}

#[tokio::test]
async fn graceful_shutdown_then_restart_on_same_endpoint() {
    let dir = std::env::temp_dir().join(format!("agentd-reload-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = Arc::new(Config::default());
    let endpoint = Endpoint::default_for_dir(&dir);

    // Life 1: bind, ping, then graceful Shutdown.
    let bound = bind_and_ping(&endpoint, Arc::clone(&cfg), dir.clone()).await;
    assert!(ping(&bound).await, "life 1 should answer ping");
    request_shutdown(&bound).await;

    // Life 2: rebind the SAME endpoint on a fresh daemon and ping again.
    let bound2 = bind_and_ping(&endpoint, cfg, dir.clone()).await;
    assert_eq!(bound2, bound, "restart must rebind the same endpoint");
    assert!(ping(&bound2).await, "life 2 should answer ping after restart");

    std::fs::remove_dir_all(&dir).ok();
}
