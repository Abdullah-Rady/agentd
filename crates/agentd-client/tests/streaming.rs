use std::sync::Arc;
use std::time::Duration;

use agentd_client::AgentdClient;
use agentd_core::Task;
use agentd_daemon::config::Config;
use agentd_daemon::embedding::MockEmbedding;
use agentd_daemon::provider::{MockProvider, ProviderEvent};
use agentd_daemon::server::Daemon;
use agentd_daemon::state::DaemonState;
use agentd_daemon::transport::Endpoint;
use agentd_protocol::{Event, ReplyKind, RequestKind};

#[test]
fn worker_turn_events_stream_text() {
    let dir = std::env::temp_dir().join(format!("agentd-stream-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = Arc::new(Config::default());

    // Stream-aware mock: two text deltas + Done in one provider round-trip.
    // The agent must surface them to the client as a non-empty WorkerTurn.
    let provider: Arc<dyn agentd_daemon::provider::Provider> = Arc::new(MockProvider::with_stream(
        vec![
            ProviderEvent::TextDelta("hello ".into()),
            ProviderEvent::TextDelta("world".into()),
            ProviderEvent::Done,
        ],
        ProviderEvent::Done,
    ));
    let embedder: Arc<dyn agentd_daemon::embedding::EmbeddingBackend> =
        Arc::new(MockEmbedding::new(16));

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
    let gid = match client
        .request(RequestKind::SubmitTaskGraph {
            session_id: "s1".into(),
            tasks: vec![Task::new("t1", "write hello", vec![], 2)],
        })
        .unwrap()
    {
        ReplyKind::GraphAccepted { graph_id } => graph_id,
        _ => panic!("submit failed"),
    };

    let events = client.events();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut saw_delta = false;
    let mut saw_done = false;
    while std::time::Instant::now() < deadline {
        match events.recv_timeout(Duration::from_millis(200)) {
            Ok(Event::WorkerTurn { text_delta, .. }) => {
                assert!(!text_delta.is_empty(), "delta must not be empty");
                saw_delta = true;
            }
            Ok(Event::GraphUpdated { graph_id, .. }) => {
                let _ = graph_id;
            }
            Ok(_) => {}
            Err(_) => {
                if let ReplyKind::GraphStatus { status, nodes, .. } = client
                    .request(RequestKind::GraphStatus {
                        graph_id: gid.clone(),
                    })
                    .unwrap()
                    && status == agentd_core::GraphStatus::Finished
                    && nodes.iter().all(|n| n.report.is_some())
                {
                    saw_done = true;
                    break;
                }
            }
        }
    }
    assert!(saw_delta, "client must receive WorkerTurn text deltas");
    assert!(saw_done, "graph eventually finishes");
    std::fs::remove_dir_all(&dir).ok();
}
