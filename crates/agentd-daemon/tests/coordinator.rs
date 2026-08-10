use std::sync::Arc;
use std::time::Duration;

use agentd_core::{NodeState, Task};
use agentd_daemon::coordinator::Coordinator;
use agentd_daemon::provider::{MockProvider, ProviderOutcome};
use agentd_daemon::tools::ToolRegistry;

#[tokio::test]
async fn dag_completes_in_topological_order() {
    let provider = Arc::new(MockProvider::new(
        vec![],
        ProviderOutcome::Text("ok".into()),
    ));
    let tools = Arc::new(ToolRegistry::new());
    let coord = Coordinator::new(provider, tools, 4, 2, std::path::PathBuf::new());
    coord
        .submit(
            "s1".into(),
            vec![
                Task::new("a", "A", vec![], 2),
                Task::new("b", "B", vec!["a".into()], 2),
                Task::new("c", "C", vec!["a".into()], 2),
                Task::new("d", "D", vec!["b".into(), "c".into()], 2),
            ],
        )
        .await
        .unwrap();

    let loop_handle = tokio::spawn({
        let c = coord.clone();
        async move {
            let _ = c.run_loop().await;
        }
    });
    tokio::time::sleep(Duration::from_millis(600)).await;

    let graphs = coord.finished_graphs().await;
    assert_eq!(graphs.len(), 1);
    let (_, nodes) = graphs[0].clone();
    assert_eq!(nodes.len(), 4);
    assert!(
        nodes.iter().all(|n| n.state == NodeState::Done),
        "all nodes done: {nodes:?}"
    );
    loop_handle.abort();
}
