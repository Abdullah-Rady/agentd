use agentd_client::AgentdClient;
use agentd_protocol::{ReplyKind, RequestKind};
use std::sync::Arc;

#[test]
fn client_pings_and_creates_session() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dir = std::env::temp_dir().join(format!("agentd-client-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let daemon = rt
        .block_on(agentd_daemon::server::Daemon::bind(
            "127.0.0.1:0",
            Arc::new(agentd_daemon::config::Config::default()),
            dir.clone(),
        ))
        .unwrap();
    let addr = daemon.local_addr();
    std::thread::spawn(move || rt.block_on(daemon.run()));
    std::thread::sleep(std::time::Duration::from_millis(50));

    let client = AgentdClient::connect(&addr.to_string()).unwrap();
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
