use std::sync::Arc;
use std::time::Duration;

use agentd_client::AgentdClient;
use agentd_core::Task;
use agentd_daemon::config::Config;
use agentd_daemon::embedding::MockEmbedding;
use agentd_daemon::provider::{MockProvider, ProviderOutcome};
use agentd_daemon::server::Daemon;
use agentd_daemon::state::DaemonState;
use agentd_daemon::transport::Endpoint;
use agentd_protocol::{Event, ReplyKind, RequestKind};

fn temp_dir() -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("agentd-e2e-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn full_dag_with_app_tool_and_events() {
    let dir = temp_dir();
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = Arc::new(Config::default());

    // Deterministic provider: first call makes the agent request the
    // app-registered `app_echo` tool, second call returns text so the node
    // completes. Empty-key real provider would fail fast, so inject the mock.
    let provider: Arc<dyn agentd_daemon::provider::Provider> = Arc::new(MockProvider::new(
        vec![
            ProviderOutcome::ToolCall(vec![agentd_core::ToolCall {
                id: 1,
                name: "app_echo".into(),
                input: serde_json::json!({"text": "hi"}),
            }]),
            ProviderOutcome::Text("echoed".into()),
        ],
        ProviderOutcome::Text("done".into()),
    ));
    let embedder: Arc<dyn agentd_daemon::embedding::EmbeddingBackend> =
        Arc::new(MockEmbedding::new(384));

    let rt = tokio::runtime::Runtime::new().unwrap();
    let state = rt.block_on(DaemonState::shared_with(
        cfg,
        dir.clone(),
        provider,
        embedder,
    ));
    let daemon = rt
        .block_on(Daemon::bind_state(&Endpoint::tcp_ephemeral(), state))
        .unwrap();
    let endpoint = daemon.local_endpoint();
    std::thread::spawn(move || {
        let _ = rt.block_on(daemon.run());
    });

    let mut client = AgentdClient::connect(&endpoint).unwrap();
    client
        .request(RequestKind::CreateSession {
            name: "app".into(),
            project: "proj".into(),
        })
        .unwrap();

    // register an app tool that echoes
    let name = "app_echo".to_string();
    match client
        .request(RequestKind::RegisterTool {
            def: agentd_core::ToolDef::new(&name, "echo", serde_json::json!({"type":"object"})),
        })
        .unwrap()
    {
        ReplyKind::ToolRegistered { name: n } => assert_eq!(n, name),
        _ => panic!("register failed"),
    }

    let events = client.events();
    let gid = match client
        .request(RequestKind::SubmitTaskGraph {
            session_id: "s-1".into(),
            tasks: vec![Task::new("t1", "use the tool", vec![], 2)],
        })
        .unwrap()
    {
        ReplyKind::GraphAccepted { graph_id } => graph_id,
        _ => panic!("submit failed"),
    };

    // pump: read events, answer the ToolCallRequest, until graph finished
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut finished = false;
    let mut saw_graph_updated = false;
    while std::time::Instant::now() < deadline {
        match events.recv_timeout(Duration::from_millis(200)) {
            Ok(Event::ToolCallRequest { call_id, tool, .. }) => {
                assert_eq!(tool, name);
                client
                    .request(RequestKind::ToolCallResult {
                        call_id,
                        output: "echoed".into(),
                    })
                    .unwrap();
            }
            Ok(Event::GraphUpdated { graph_id, .. }) if graph_id == gid => {
                saw_graph_updated = true;
            }
            Ok(_) => {}
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            Err(_) => {
                // check status
                if let ReplyKind::GraphStatus { status, nodes, .. } = client
                    .request(RequestKind::GraphStatus {
                        graph_id: gid.clone(),
                    })
                    .unwrap()
                    && status == agentd_core::GraphStatus::Finished
                    && nodes.iter().all(|n| n.report.is_some())
                {
                    finished = true;
                    break;
                }
            }
        }
    }
    assert!(
        saw_graph_updated,
        "GraphUpdated must arrive for graph {gid}"
    );
    assert!(finished, "graph did not finish in time");
    std::fs::remove_dir_all(&dir).ok();
}
