use std::sync::Arc;
use std::time::Duration;

use agentd_client::AgentdClient;
use agentd_core::{GraphStatus, MemoryEntry, MemoryKind, MemoryScope, NodeState, Task};
use agentd_daemon::config::Config;
use agentd_daemon::embedding::MockEmbedding;
use agentd_daemon::provider::{MockProvider, ProviderOutcome};
use agentd_daemon::server::Daemon;
use agentd_daemon::state::DaemonState;
use agentd_daemon::transport::Endpoint;
use agentd_protocol::{ReplyKind, RequestKind};

fn temp_dir(tag: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("agentd-{tag}-{}", std::process::id()))
}

/// Boot a daemon on its own runtime, returning (runtime, endpoint). The runtime
/// is returned so the caller can `shutdown_background()` it to simulate a
/// crash: that aborts the accept loop and any in-flight node mid-run, leaving
/// only what was persisted to `dir` behind.
fn boot_daemon(
    dir: &std::path::Path,
    cfg: Arc<Config>,
) -> (tokio::runtime::Runtime, Endpoint) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let state = rt.block_on(DaemonState::shared_with(
        cfg,
        dir.to_path_buf(),
        Arc::new(MockProvider::new(
            vec![],
            ProviderOutcome::Text("ok".into()),
        )),
        Arc::new(MockEmbedding::new(384)),
    ));
    let daemon = rt
        .block_on(Daemon::bind_state(&Endpoint::tcp_ephemeral(), state))
        .unwrap();
    let endpoint = daemon.local_endpoint();
    rt.spawn(async move {
        let _ = daemon.run().await;
    });
    (rt, endpoint)
}

#[test]
fn memory_survives_and_graph_resumes_across_restart() {
    let dir = temp_dir("restart");
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = Arc::new(Config::default());

    // ---- first daemon life: store memory, submit graph, then crash ----
    let (rt1, endpoint1) = boot_daemon(&dir, Arc::clone(&cfg));
    let c1 = AgentdClient::connect(&endpoint1).unwrap();
    c1.request(RequestKind::MemoryStore {
        session_id: "s1".into(),
        entry: MemoryEntry::new(
            "the deploy password rotation is monthly".into(),
            MemoryKind::Fact,
            MemoryScope::Global,
            vec!["deploy".into()],
        ),
    })
    .unwrap();
    let graph_id = match c1
        .request(RequestKind::SubmitTaskGraph {
            session_id: "s1".into(),
            tasks: vec![Task::new("a", "A", vec![], 2)],
        })
        .unwrap()
    {
        ReplyKind::GraphAccepted { graph_id } => graph_id,
        _ => panic!("submit failed"),
    };
    rt1.shutdown_background();

    // ---- second daemon life: same data dir, memory + graph must be back ----
    let (rt2, endpoint2) = boot_daemon(&dir, cfg);
    let c2 = AgentdClient::connect(&endpoint2).unwrap();

    match c2
        .request(RequestKind::MemoryQuery {
            session_id: "s1".into(),
            text: "deploy password".into(),
            limit: 5,
        })
        .unwrap()
    {
        ReplyKind::MemoryResults { entries } => assert!(
            entries.iter().any(|e| e.content.contains("rotation")),
            "memory persisted: {entries:?}"
        ),
        _ => panic!("query failed"),
    }

    // graph should be auto-resumed and finish shortly
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut finished = false;
    while std::time::Instant::now() < deadline {
        if let ReplyKind::GraphStatus { status, nodes, .. } = c2
            .request(RequestKind::GraphStatus {
                graph_id: graph_id.clone(),
            })
            .unwrap()
            && status == GraphStatus::Finished
            && nodes.iter().all(|n| n.state == NodeState::Done)
        {
            finished = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        finished,
        "graph {graph_id} should resume and finish after restart"
    );

    rt2.shutdown_background();
    std::fs::remove_dir_all(&dir).ok();
}
