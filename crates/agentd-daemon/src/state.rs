use crate::config::Config;
use crate::coordinator::Coordinator;
use crate::embedding::EmbeddingBackend;
use crate::provider::{OpenAiCompatibleProvider, Provider};
use crate::session::SessionManager;
use crate::tool_callbacks::ToolCallbackRegistry;
use crate::tools::{BashTool, HttpGetTool, ReadFileTool, ToolRegistry, WriteFileTool};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

pub struct DaemonState {
    pub sessions: SessionManager,
    pub tools: Arc<ToolRegistry>,
    pub cfg: Arc<Config>,
    pub coordinator: Coordinator,
    pub embedder: Arc<dyn EmbeddingBackend>,
    pub callbacks: Arc<ToolCallbackRegistry>,
    pub registered_tools: Arc<RwLock<HashMap<String, u64>>>, // tool name -> owner conn id
}

impl DaemonState {
    pub async fn new(cfg: Arc<Config>, dir: std::path::PathBuf) -> Self {
        let tools = Arc::new(ToolRegistry::new());
        tools.register(Arc::new(BashTool)).await;
        tools.register(Arc::new(ReadFileTool)).await;
        tools.register(Arc::new(WriteFileTool)).await;
        tools.register(Arc::new(HttpGetTool::default())).await;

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
            cfg.api_key.clone(),
            cfg.embedding_model
                .clone()
                .unwrap_or_else(|| "text-embedding-3-small".into()),
            1536,
        ));
        let callbacks = Arc::new(ToolCallbackRegistry::new());
        let registered_tools = Arc::new(RwLock::new(HashMap::new()));
        let coordinator = Coordinator::new(
            provider,
            Arc::clone(&tools),
            Arc::clone(&callbacks),
            Arc::clone(&registered_tools),
            cfg.max_concurrency,
            cfg.per_session_quota,
            dir.clone(),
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
        }
    }
    pub async fn shared(cfg: Arc<Config>, dir: std::path::PathBuf) -> Arc<Self> {
        Arc::new(Self::new(cfg, dir).await)
    }
}
