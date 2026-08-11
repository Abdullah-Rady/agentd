use agentd_core::{NodeState, Task};
use agentd_daemon::coordinator::Coordinator;
use agentd_daemon::provider::{MockProvider, Provider, ProviderOutcome};
use agentd_daemon::tool_callbacks::ToolCallbackRegistry;
use agentd_daemon::tools::ToolRegistry;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread")]
async fn reloaded_graph_resumes_queued_work() {
    let dir = std::env::temp_dir().join(format!("agentd-resume-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("graphs")).unwrap();

    let provider: Arc<dyn Provider> = Arc::new(MockProvider::new(
        vec![],
        ProviderOutcome::Text("ok".into()),
    ));
    let tools = Arc::new(ToolRegistry::new());
    let coord1 = Coordinator::new(
        Arc::clone(&provider),
        Arc::clone(&tools),
        Arc::new(ToolCallbackRegistry::new()),
        Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new())),
        4,
        2,
        dir.clone(),
    );
    let gid = coord1
        .submit(
            "s1".into(),
            vec![
                Task::new("a", "A", vec![], 2),
                Task::new("b", "B", vec!["a".into()], 2),
            ],
        )
        .await
        .unwrap();
    // simulate a crash mid-run: a is Running, b is Queued
    {
        let inner = coord1.debug_mut();
        let mut graphs = tokio::task::block_in_place(move || inner.graphs.blocking_write());
        let g = graphs.get_mut(&gid).unwrap();
        g.node_mut("a").unwrap().state = NodeState::Running;
    }
    coord1.persist_now(&gid).await;

    drop(coord1);
    let coord2 = Coordinator::new(
        provider,
        tools,
        Arc::new(ToolCallbackRegistry::new()),
        Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new())),
        4,
        2,
        dir.clone(),
    );
    tokio::spawn({
        let c = coord2.clone();
        async move {
            let _ = c.run_loop().await;
        }
    });
    tokio::time::sleep(Duration::from_millis(400)).await;

    let (_, nodes) = coord2.snapshot(&gid).await.expect("graph reloaded");
    assert!(
        nodes.iter().all(|n| n.state == NodeState::Done),
        "resumed graph completes: {nodes:?}"
    );
    std::fs::remove_dir_all(&dir).ok();
}
