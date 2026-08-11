use crate::config::Config;
use crate::coordinator::{Coordinator, EventSink};
use crate::embedding::EmbeddingBackend;
use crate::memory::MemoryStore;
use crate::provider::{OpenAiCompatibleProvider, Provider};
use crate::session::SessionManager;
use crate::tool_callbacks::ToolCallbackRegistry;
use crate::tools::{
    BashTool, HttpGetTool, MemoryQueryTool, MemoryStoreTool, ReadFileTool, ToolRegistry,
    WriteFileTool,
};
use agentd_protocol::Event;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

/// Routes coordinator-emitted graph events to the connection that owns the
/// graph via the shared `ToolCallbackRegistry` (which holds the graph→conn
/// map). Kept separate from `DaemonState` so the coordinator can hold it
/// without a reference cycle.
struct GraphEventRouter {
    callbacks: Arc<ToolCallbackRegistry>,
}

#[async_trait::async_trait]
impl EventSink for GraphEventRouter {
    async fn emit_graph(&self, graph_id: &str, ev: Event) {
        let _ = self.callbacks.route_graph_event(graph_id, ev).await;
    }
}

pub struct DaemonState {
    pub sessions: SessionManager,
    pub tools: Arc<ToolRegistry>,
    pub cfg: Arc<Config>,
    pub coordinator: Coordinator,
    pub embedder: Arc<dyn EmbeddingBackend>,
    pub callbacks: Arc<ToolCallbackRegistry>,
    pub registered_tools: Arc<RwLock<HashMap<String, u64>>>, // tool name -> owner conn id
    pub memory: Arc<MemoryStore>,
}

impl DaemonState {
    pub async fn new(cfg: Arc<Config>, dir: std::path::PathBuf) -> Self {
        let provider: Arc<dyn Provider> = Arc::new(OpenAiCompatibleProvider::new(
            cfg.provider_base_url.clone(),
            cfg.api_key.clone(),
            cfg.model.clone(),
        ));
        let embedder: Arc<dyn EmbeddingBackend> = Arc::new(crate::embedding::OpenAiEmbedding::new(
            cfg.embedding_base_url
                .as_deref()
                .unwrap_or(&cfg.provider_base_url)
                .to_string(),
            cfg.embedding_api_key
                .as_deref()
                .unwrap_or(&cfg.api_key)
                .to_string(),
            cfg.embedding_model
                .clone()
                .unwrap_or_else(|| "text-embedding-3-small".into()),
            1536,
        ));
        Self::new_with(cfg, dir, provider, embedder).await
    }

    /// Constructor with explicit provider + embedder. The e2e/integration
    /// tests inject a `MockProvider` + `MockEmbedding` here so the daemon runs
    /// without network access; the default `new` uses the real OpenAI backend.
    pub async fn new_with(
        cfg: Arc<Config>,
        dir: std::path::PathBuf,
        provider: Arc<dyn Provider>,
        embedder: Arc<dyn EmbeddingBackend>,
    ) -> Self {
        let tools = Arc::new(ToolRegistry::new());
        tools.register(Arc::new(BashTool)).await;
        tools.register(Arc::new(ReadFileTool)).await;
        tools.register(Arc::new(WriteFileTool)).await;
        tools.register(Arc::new(HttpGetTool::default())).await;

        let memory = Arc::new(MemoryStore::load(&dir));
        memory.set_embedder(Arc::clone(&embedder)).await;
        tools
            .register(Arc::new(MemoryStoreTool::new(Arc::clone(&memory))))
            .await;
        tools
            .register(Arc::new(MemoryQueryTool::new(
                Arc::clone(&memory),
                Arc::clone(&embedder),
            )))
            .await;
        let callbacks = Arc::new(ToolCallbackRegistry::new());
        let router = Arc::new(GraphEventRouter {
            callbacks: Arc::clone(&callbacks),
        });
        let registered_tools = Arc::new(RwLock::new(HashMap::new()));
        let coordinator = Coordinator::new_inner(
            provider,
            Arc::clone(&tools),
            Arc::clone(&callbacks),
            Arc::clone(&registered_tools),
            router,
            cfg.max_concurrency,
            cfg.per_session_quota,
            dir.clone(),
            Arc::clone(&memory),
            Arc::clone(&embedder),
        );
        tokio::spawn({
            let c = coordinator.clone();
            async move {
                let _ = c.run_loop().await;
            }
        });

        Self {
            sessions: SessionManager::load(dir),
            tools,
            cfg,
            coordinator,
            embedder,
            callbacks,
            registered_tools,
            memory,
        }
    }
    pub async fn shared(cfg: Arc<Config>, dir: std::path::PathBuf) -> Arc<Self> {
        Arc::new(Self::new(cfg, dir).await)
    }
    pub async fn shared_with(
        cfg: Arc<Config>,
        dir: std::path::PathBuf,
        provider: Arc<dyn Provider>,
        embedder: Arc<dyn EmbeddingBackend>,
    ) -> Arc<Self> {
        Arc::new(Self::new_with(cfg, dir, provider, embedder).await)
    }
}
