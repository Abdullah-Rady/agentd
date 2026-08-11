use agentd_daemon::server::Daemon;
use agentd_daemon::session::SessionManager;
use agentd_daemon::transport::{Endpoint, Stream};
use agentd_protocol::{Reply, ReplyKind, Request, RequestKind, decode_reply, encode_request};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

async fn send(
    writer: &mut tokio::io::WriteHalf<Stream>,
    r: &mut BufReader<tokio::io::ReadHalf<Stream>>,
    req: Request,
) -> Reply {
    let line = encode_request(&req).unwrap();
    writer.write_all(line.as_bytes()).await.unwrap();
    let mut buf = String::new();
    r.read_line(&mut buf).await.unwrap();
    decode_reply(&buf).unwrap()
}

#[tokio::test]
async fn session_create_list_open_roundtrip() {
    let dir = std::env::temp_dir().join(format!("agentd-session-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = std::sync::Arc::new(agentd_daemon::config::Config::default());
    let daemon = Daemon::bind(&Endpoint::tcp_ephemeral(), cfg, dir.clone())
        .await
        .unwrap();
    let endpoint = daemon.local_endpoint();
    tokio::spawn(async move { daemon.run().await });

    let s = Stream::connect(&endpoint).await.unwrap();
    let (reader, mut writer) = s.into_split();
    let mut r = BufReader::new(reader);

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

#[tokio::test]
async fn session_persistence_reloads_from_disk() {
    let dir =
        std::env::temp_dir().join(format!("agentd-session-reload-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = std::sync::Arc::new(agentd_daemon::config::Config::default());
    let daemon = Daemon::bind(&Endpoint::tcp_ephemeral(), cfg, dir.clone())
        .await
        .unwrap();
    let endpoint = daemon.local_endpoint();
    tokio::spawn(async move { daemon.run().await });

    let s = Stream::connect(&endpoint).await.unwrap();
    let (reader, mut writer) = s.into_split();
    let mut r = BufReader::new(reader);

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
        ReplyKind::SessionCreated { meta } => meta.id,
        _ => panic!("expected SessionCreated, got {created:?}"),
    };

    drop(writer);
    drop(r);

    let fresh = SessionManager::load(dir.clone());
    let reloaded = fresh.list().await;
    let meta = reloaded
        .iter()
        .find(|m| m.id == session_id)
        .unwrap_or_else(|| panic!("session {session_id} not reloaded from disk: {reloaded:?}"));
    assert_eq!(meta.name, "build");
    assert_eq!(meta.project, "proj");

    std::fs::remove_dir_all(&dir).ok();
}
