use agentd_daemon::server::Daemon;
use agentd_protocol::{ReplyKind, Request, RequestKind, decode_reply, encode_request};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

#[tokio::test]
async fn session_create_list_open_roundtrip() {
    let dir = std::env::temp_dir().join(format!("agentd-session-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = std::sync::Arc::new(agentd_daemon::config::Config::default());
    let daemon = Daemon::bind("127.0.0.1:0", cfg, dir.clone()).await.unwrap();
    let addr = daemon.local_addr();
    tokio::spawn(async move { daemon.run().await });

    let s = TcpStream::connect(addr).await.unwrap();
    let (reader, mut writer) = s.into_split();
    let mut r = BufReader::new(reader);

    async fn send(
        writer: &mut tokio::net::tcp::OwnedWriteHalf,
        r: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
        req: Request,
    ) -> agentd_protocol::Reply {
        let line = encode_request(&req).unwrap();
        writer.write_all(line.as_bytes()).await.unwrap();
        let mut buf = String::new();
        r.read_line(&mut buf).await.unwrap();
        decode_reply(&buf).unwrap()
    }

    let created = send(
        &mut writer,
        &mut r,
        Request {
            id: 1,
            kind: RequestKind::CreateSession {
                name: "build".into(),
                project: "proj".into(),
            },
        },
    )
    .await;
    let session_id = match created.kind {
        ReplyKind::SessionCreated { meta } => {
            assert_eq!(meta.name, "build");
            meta.id
        }
        _ => panic!("expected SessionCreated, got {created:?}"),
    };

    let listed = send(
        &mut writer,
        &mut r,
        Request {
            id: 2,
            kind: RequestKind::ListSessions,
        },
    )
    .await;
    match listed.kind {
        ReplyKind::SessionList { sessions } => assert!(sessions.iter().any(|m| m.id == session_id)),
        _ => panic!("expected SessionList"),
    }

    let opened = send(
        &mut writer,
        &mut r,
        Request {
            id: 3,
            kind: RequestKind::OpenSession {
                session_id: session_id.clone(),
            },
        },
    )
    .await;
    match opened.kind {
        ReplyKind::SessionOpened { meta } => assert_eq!(meta.id, session_id),
        _ => panic!("expected SessionOpened"),
    }

    assert!(
        dir.join("sessions.json").exists(),
        "sessions.json should be persisted to disk"
    );

    std::fs::remove_dir_all(&dir).ok();
}
