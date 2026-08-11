use agentd_core::{GraphStatus, MemoryEntry, MemoryKind, MemoryScope, NodeState, Task};
use agentd_daemon::coordinator::Coordinator;
use agentd_daemon::embedding::{EmbeddingBackend, MockEmbedding};
use agentd_daemon::memory::MemoryStore;
use agentd_daemon::provider::{MockProvider, ProviderOutcome};
use agentd_daemon::tools::ToolRegistry;
use async_trait::async_trait;
use std::sync::Arc;
use std::time::Duration;

/// Embedder that always bails (e.g. empty api_key at runtime). Exercises the
/// keyword/tag fallback in `MemoryStore::query` and proves a failing embed can
/// never wedge a running node.
struct FailingEmbedding;

#[async_trait]
impl EmbeddingBackend for FailingEmbedding {
    async fn embed(&self, _texts: &[String]) -> anyhow::Result<Vec<Vec<f32>>> {
        anyhow::bail!("embedding unavailable")
    }
    fn dim(&self) -> usize {
        16
    }
}

#[tokio::test]
async fn embed_failure_does_not_wedge_graph() {
    let dir = std::env::temp_dir().join(format!("agentd-memi-fail-{}", std::process::id()));
    let store = Arc::new(MemoryStore::load(&dir));
    let embedder = Arc::new(FailingEmbedding);
    let provider = Arc::new(MockProvider::new(
        vec![],
        ProviderOutcome::Text("ok".into()),
    ));
    let tools = Arc::new(ToolRegistry::new());
    let coord = Coordinator::with_memory(
        provider,
        tools,
        4,
        2,
        dir.clone(),
        Arc::clone(&store),
        embedder,
    );
    tokio::spawn({
        let c = coord.clone();
        async move {
            let _ = c.run_loop().await;
        }
    });
    let graph_id = coord
        .submit("s1".into(), vec![Task::new("a", "A", vec![], 2)])
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;

    let (status, nodes) = coord.snapshot(&graph_id).await.unwrap();
    assert_eq!(
        status,
        GraphStatus::Finished,
        "graph must finish despite embedder failure: {nodes:?}"
    );
    assert_eq!(
        nodes[0].state,
        NodeState::Done,
        "node must reach Done via keyword/tag fallback: {nodes:?}"
    );
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn memory_surfaces_into_task_prompt() {
    let dir = std::env::temp_dir().join(format!("agentd-memi-{}", std::process::id()));
    let store = Arc::new(MemoryStore::load(&dir));
    let e = MemoryEntry::new(
        "user prefers tabs over spaces".into(),
        MemoryKind::Preference,
        MemoryScope::Global,
        vec![],
    );
    store.store(e.clone()).await.unwrap();
    let embedder = Arc::new(MockEmbedding::new(16));
    store
        .set_vector(
            &e.id,
            embedder
                .embed(std::slice::from_ref(&e.content))
                .await
                .unwrap()[0]
                .clone(),
        )
        .await;

    // Capture the prompt the provider receives.
    let captured = Arc::new(std::sync::Mutex::new(String::new()));
    let provider = Arc::new(MockProvider::with_hook(
        vec![],
        ProviderOutcome::Text("ok".into()),
        {
            let captured = Arc::clone(&captured);
            move |req: &agentd_daemon::provider::ProviderRequest| {
                *captured.lock().unwrap() = req
                    .messages
                    .iter()
                    .map(|m| m.content.clone())
                    .collect::<Vec<_>>()
                    .join("\n");
            }
        },
    ));
    let tools = Arc::new(ToolRegistry::new());
    let coord = Coordinator::with_memory(
        provider,
        tools,
        4,
        2,
        dir.clone(),
        Arc::clone(&store),
        embedder,
    );
    tokio::spawn({
        let c = coord.clone();
        async move {
            let _ = c.run_loop().await;
        }
    });
    coord
        .submit("s1".into(), vec![Task::new("a", "prefs", vec![], 2)])
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;

    let text = captured.lock().unwrap().clone();
    assert!(
        text.contains("tabs over spaces"),
        "memory should be injected: {text}"
    );
    std::fs::remove_dir_all(&dir).ok();
}
