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
use agentd_protocol::{ReplyKind, RequestKind};

#[test]
fn three_sessions_run_graphs_parallel_without_starvation() {
    let dir = std::env::temp_dir().join(format!("agentd-conc-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let max_concurrency = 6;
    let cfg = Config {
        max_concurrency,
        per_session_quota: 2,
        ..Config::default()
    };

    let rt = tokio::runtime::Runtime::new().unwrap();
    let state = rt.block_on(DaemonState::shared_with(
        Arc::new(cfg),
        dir.clone(),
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

    let mut clients = Vec::new();
    for i in 0..3 {
        let c = AgentdClient::connect(&endpoint).unwrap();
        let sid = format!("s{i}");
        c.request(RequestKind::CreateSession {
            name: format!("app{i}"),
            project: format!("proj{i}"),
        })
        .unwrap();
        for j in 0..3 {
            let tasks = (0..4)
                .map(|k| Task::new(&format!("t{j}-{k}"), &format!("task {j}-{k}"), vec![], 2))
                .collect();
            match c
                .request(RequestKind::SubmitTaskGraph {
                    session_id: sid.clone(),
                    tasks,
                })
                .unwrap()
            {
                ReplyKind::GraphAccepted { .. } => {}
                _ => panic!("submit failed"),
            }
        }
        clients.push(c);
    }

    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let mut all_finished = false;
    while std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(200));
        if let ReplyKind::Stats {
            running_graphs,
            done_graphs,
            peak_in_flight,
        } = clients[0].request(RequestKind::Stats).unwrap()
            && running_graphs == 0
            && done_graphs == 9
            && peak_in_flight == 6
        {
            all_finished = true;
            break;
        }
    }
    assert!(all_finished, "9 graphs should finish; no starvation");
    let peak = if let ReplyKind::Stats { peak_in_flight, .. } =
        clients[0].request(RequestKind::Stats).unwrap()
    {
        peak_in_flight
    } else {
        0
    };
    assert_eq!(
        peak, max_concurrency,
        "scheduler must have run {max_concurrency} nodes concurrently, not serialized"
    );
    rt.shutdown_background();
    std::fs::remove_dir_all(&dir).ok();
}
