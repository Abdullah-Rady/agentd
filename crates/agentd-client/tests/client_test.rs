use agentd_client::AgentdClient;
use agentd_daemon::transport::Endpoint;
use agentd_protocol::{ReplyKind, RequestKind};
use std::sync::Arc;

#[test]
fn client_pings_and_creates_session() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dir = std::env::temp_dir().join(format!("agentd-client-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let daemon = rt
        .block_on(agentd_daemon::server::Daemon::bind(
            &Endpoint::tcp_ephemeral(),
            Arc::new(agentd_daemon::config::Config::default()),
            dir.clone(),
        ))
        .unwrap();
    let endpoint = daemon.local_endpoint();
    std::thread::spawn(move || rt.block_on(daemon.run()));
    std::thread::sleep(std::time::Duration::from_millis(50));

    let client = AgentdClient::connect(&endpoint).unwrap();
    assert!(matches!(
        client.request(RequestKind::Ping).unwrap(),
        ReplyKind::Pong
    ));

    match client
        .request(RequestKind::CreateSession {
            name: "app".into(),
            project: "proj".into(),
        })
        .unwrap()
    {
        ReplyKind::SessionCreated { meta } => assert_eq!(meta.name, "app"),
        _ => panic!("expected SessionCreated"),
    }

    std::fs::remove_dir_all(&dir).ok();
}

/// Sequential clients against a single named-pipe instance: the daemon only
/// republishes the pipe after the previous connection resolves, so the second
/// client hits the ERROR_PIPE_BUSY window and must wait for it. This locks in
/// the blocking client's retry loop.
#[cfg(windows)]
#[test]
fn two_clients_share_one_named_pipe_daemon() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dir = std::env::temp_dir().join(format!("agentd-pipe-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let endpoint = Endpoint::WindowsPipe(dir.join("agentd.sock"));
    let daemon = rt
        .block_on(agentd_daemon::server::Daemon::bind(
            &endpoint,
            Arc::new(agentd_daemon::config::Config::default()),
            dir.clone(),
        ))
        .unwrap();
    std::thread::spawn(move || rt.block_on(daemon.run()));
    std::thread::sleep(std::time::Duration::from_millis(100));

    let c1 = AgentdClient::connect(&endpoint).unwrap();
    assert!(matches!(
        c1.request(RequestKind::Ping).unwrap(),
        ReplyKind::Pong
    ));
    let c2 = AgentdClient::connect(&endpoint).unwrap();
    assert!(matches!(
        c2.request(RequestKind::Ping).unwrap(),
        ReplyKind::Pong
    ));

    std::fs::remove_dir_all(&dir).ok();
}
