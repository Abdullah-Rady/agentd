use agentd_daemon::server::Daemon;
use agentd_protocol::{ReplyKind, Request, RequestKind, decode_reply, encode_request};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

#[tokio::test]
async fn ping_roundtrips_over_tcp() {
    let dir = std::env::temp_dir().join(format!("agentd-ping-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = std::sync::Arc::new(agentd_daemon::config::Config::default());
    let daemon = Daemon::bind("127.0.0.1:0", cfg, dir.clone()).await.unwrap();
    let addr = daemon.local_addr();
    let _handle = tokio::spawn(async move { daemon.run().await });

    let mut stream = TcpStream::connect(addr).await.unwrap();
    let line = encode_request(&Request {
        id: 1,
        kind: RequestKind::Ping,
    })
    .unwrap();
    stream.write_all(line.as_bytes()).await.unwrap();

    let mut reader = BufReader::new(stream);
    let mut buf = String::new();
    let n = reader.read_line(&mut buf).await.unwrap();
    assert!(n > 0, "expected a reply line");
    let reply = decode_reply(&buf).unwrap();
    assert_eq!(reply.id, 1);
    assert!(matches!(reply.kind, ReplyKind::Pong));
}
