use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use agentd_core::{GraphStatus, NodeState, Task};
use agentd_daemon::coordinator::Coordinator;
use agentd_daemon::provider::{
    MockProvider, Provider, ProviderEvent, ProviderOutcome, ProviderRequest,
};
use agentd_daemon::tool_callbacks::ToolCallbackRegistry;
use agentd_daemon::tools::ToolRegistry;
use async_trait::async_trait;
use futures::stream::{self, BoxStream};

static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);

fn temp_dir() -> PathBuf {
    let n = NEXT_DIR.fetch_add(1, Ordering::SeqCst);
    std::env::temp_dir().join(format!("agentd-coord-{}-{n}", std::process::id()))
}

/// Provider whose `complete_stream` blocks until released. Lets a test hold a
/// node in `Running` long enough to `cancel()` it mid-flight.
struct BlockingProvider {
    entered: Arc<AtomicBool>,
    release: Arc<tokio::sync::Notify>,
}

#[async_trait]
impl Provider for BlockingProvider {
    async fn complete(&self, _req: &ProviderRequest) -> anyhow::Result<ProviderOutcome> {
        Ok(ProviderOutcome::Text("ok".into()))
    }

    async fn complete_stream(
        &self,
        _req: &ProviderRequest,
    ) -> anyhow::Result<BoxStream<'static, anyhow::Result<ProviderEvent>>> {
        self.entered.store(true, Ordering::SeqCst);
        self.release.notified().await;
        Ok(Box::pin(stream::iter(vec![
            Ok(ProviderEvent::TextDelta("ok".into())),
            Ok(ProviderEvent::Done),
        ])))
    }

    fn name(&self) -> &str {
        "blocking"
    }
}

#[tokio::test]
async fn cancel_during_run_keeps_node_cancelled() {
    let entered = Arc::new(AtomicBool::new(false));
    let release = Arc::new(tokio::sync::Notify::new());
    let provider = Arc::new(BlockingProvider {
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    });
    let tools = Arc::new(ToolRegistry::new());
    let dir = temp_dir();
    let coord = Coordinator::new(
        provider,
        tools,
        Arc::new(ToolCallbackRegistry::new()),
        Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new())),
        4,
        2,
        dir.clone(),
    );
    let graph_id = coord
        .submit("s1".into(), vec![Task::new("a", "A", vec![], 0)])
        .await
        .unwrap();
    tokio::spawn({
        let c = coord.clone();
        async move {
            let _ = c.run_loop().await;
        }
    });
    while !entered.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let (status, nodes) = coord.snapshot(&graph_id).await.unwrap();
    assert_eq!(nodes[0].state, NodeState::Running, "node must be running");
    assert_ne!(status, GraphStatus::Cancelled);

    coord.cancel(&graph_id).await.unwrap();
    release.notify_one();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let (status, nodes) = coord.snapshot(&graph_id).await.unwrap();
    assert_eq!(
        nodes[0].state,
        NodeState::Cancelled,
        "cancelled node must not be overwritten to Done: {nodes:?}"
    );
    assert_eq!(status, GraphStatus::Cancelled);
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn dag_completes_in_topological_order() {
    let provider = Arc::new(MockProvider::new(
        vec![],
        ProviderOutcome::Text("ok".into()),
    ));
    let tools = Arc::new(ToolRegistry::new());
    let dir = temp_dir();
    let coord = Coordinator::new(
        provider,
        tools,
        Arc::new(ToolCallbackRegistry::new()),
        Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new())),
        4,
        2,
        dir.clone(),
    );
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
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn failed_parent_blocks_descendants_transitively() {
    let provider = Arc::new(MockProvider::new(
        vec![ProviderOutcome::Error("boom".into())],
        ProviderOutcome::Text("ok".into()),
    ));
    let tools = Arc::new(ToolRegistry::new());
    let dir = temp_dir();
    let coord = Coordinator::new(
        provider,
        tools,
        Arc::new(ToolCallbackRegistry::new()),
        Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new())),
        4,
        2,
        dir.clone(),
    );
    coord
        .submit(
            "s1".into(),
            vec![
                Task::new("a", "A", vec![], 0),
                Task::new("b", "B", vec!["a".into()], 0),
                Task::new("c", "C", vec!["a".into()], 0),
                Task::new("d", "D", vec!["b".into(), "c".into()], 0),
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
    assert_eq!(graphs.len(), 1, "graph must reach Finished: {graphs:?}");
    let (_, nodes) = graphs[0].clone();
    let state = |tid: &str| nodes.iter().find(|n| n.task_id == tid).unwrap().state;
    assert_eq!(state("a"), NodeState::Failed, "root failed: {nodes:?}");
    assert_eq!(
        state("b"),
        NodeState::Blocked,
        "direct dep blocked: {nodes:?}"
    );
    assert_eq!(
        state("c"),
        NodeState::Blocked,
        "direct dep blocked: {nodes:?}"
    );
    assert_eq!(
        state("d"),
        NodeState::Blocked,
        "transitive descendant blocked: {nodes:?}"
    );
    let a = nodes.iter().find(|n| n.task_id == "a").unwrap();
    assert_eq!(a.failure_reason.as_deref(), Some("boom"));
    loop_handle.abort();
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn mixed_success_and_failure_deps_block_descendant() {
    // Regression: a node whose deps are a MIX of Done and Failed/Blocked is
    // neither runnable (not all deps Done) nor Blocked (not all deps terminal),
    // so the old all-terminal rule left it Queued forever and the graph hung.
    // Correct rule: ANY Failed/Blocked/Cancelled dep means the node can never run.
    //
    //   a (Error, root) --fails--> b --+--\
    //                                    d (deps: b Blocked, c Done) => Blocked
    //                                    e (deps: a Failed, c Done)  => Blocked
    //   c (Text, root) --succeeds-------+--/
    let provider = Arc::new(MockProvider::new(
        vec![ProviderOutcome::Error("boom".into())],
        ProviderOutcome::Text("ok".into()),
    ));
    let tools = Arc::new(ToolRegistry::new());
    let dir = temp_dir();
    let coord = Coordinator::new(
        provider,
        tools,
        Arc::new(ToolCallbackRegistry::new()),
        Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new())),
        4,
        2,
        dir.clone(),
    );
    coord
        .submit(
            "s1".into(),
            vec![
                Task::new("a", "A", vec![], 0),
                Task::new("b", "B", vec!["a".into()], 0),
                Task::new("c", "C", vec![], 0),
                Task::new("d", "D", vec!["b".into(), "c".into()], 0),
                Task::new("e", "E", vec!["a".into(), "c".into()], 0),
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
    assert_eq!(graphs.len(), 1, "graph must reach Finished: {graphs:?}");
    let (_, nodes) = graphs[0].clone();
    let state = |tid: &str| nodes.iter().find(|n| n.task_id == tid).unwrap().state;
    assert_eq!(state("a"), NodeState::Failed, "root failed: {nodes:?}");
    assert_eq!(
        state("c"),
        NodeState::Done,
        "independent root done: {nodes:?}"
    );
    assert_eq!(
        state("b"),
        NodeState::Blocked,
        "child of failed root blocked: {nodes:?}"
    );
    assert_eq!(
        state("d"),
        NodeState::Blocked,
        "mixed Blocked+Done deps must block: {nodes:?}"
    );
    assert_eq!(
        state("e"),
        NodeState::Blocked,
        "mixed Failed+Done deps must block: {nodes:?}"
    );
    loop_handle.abort();
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn concurrency_limits_hold_across_many_graphs() {
    let provider = Arc::new(MockProvider::new(
        vec![],
        ProviderOutcome::Text("ok".into()),
    ));
    let tools = Arc::new(ToolRegistry::new());
    let dir = temp_dir();
    let coord = Coordinator::new(
        provider,
        tools,
        Arc::new(ToolCallbackRegistry::new()),
        Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new())),
        2,
        2,
        dir.clone(),
    );
    for s in ["s1", "s2"] {
        for gi in 0..3 {
            coord
                .submit(
                    s.into(),
                    (0..6)
                        .map(|i| Task::new(&format!("{s}-{gi}-{i}"), "T", vec![], 2))
                        .collect(),
                )
                .await
                .unwrap();
        }
    }

    let loop_handle = tokio::spawn({
        let c = coord.clone();
        async move {
            let _ = c.run_loop().await;
        }
    });
    tokio::time::sleep(Duration::from_millis(2000)).await;

    assert!(
        coord.peak_in_flight() <= 2,
        "peak in flight {} exceeded global max_concurrency and per-session quota (both 2)",
        coord.peak_in_flight()
    );
    assert_eq!(
        coord.finished_graphs().await.len(),
        6,
        "all six graphs must finish"
    );
    loop_handle.abort();
    std::fs::remove_dir_all(&dir).ok();
}
