use crate::config::Config;
use crate::coordinator::Coordinator;
use crate::provider::{MockProvider, Provider, ProviderOutcome};
use crate::session::SessionManager;
use crate::tools::{BashTool, HttpGetTool, ReadFileTool, ToolRegistry, WriteFileTool};
use std::sync::Arc;

pub struct DaemonState {
    pub sessions: SessionManager,
    pub tools: Arc<ToolRegistry>,
    pub cfg: Arc<Config>,
    pub coordinator: Coordinator,
}

impl DaemonState {
    pub async fn new(cfg: Arc<Config>, dir: std::path::PathBuf) -> Self {
        let tools = Arc::new(ToolRegistry::new());
        tools.register(Arc::new(BashTool)).await;
        tools.register(Arc::new(ReadFileTool)).await;
        tools.register(Arc::new(WriteFileTool)).await;
        tools.register(Arc::new(HttpGetTool::default())).await;

        let provider: Arc<dyn Provider> = Arc::new(MockProvider::new(
            vec![],
            ProviderOutcome::Text("mock".into()),
        ));
        let coordinator = Coordinator::new(
            provider,
            Arc::clone(&tools),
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
        }
    }
    pub async fn shared(cfg: Arc<Config>, dir: std::path::PathBuf) -> Arc<Self> {
        Arc::new(Self::new(cfg, dir).await)
    }
}
