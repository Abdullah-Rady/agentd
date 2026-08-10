use crate::config::Config;
use crate::session::SessionManager;
use crate::tools::{BashTool, HttpGetTool, ReadFileTool, ToolRegistry, WriteFileTool};
use std::sync::Arc;

pub struct DaemonState {
    pub sessions: SessionManager,
    pub tools: ToolRegistry,
    pub cfg: Arc<Config>,
}

impl DaemonState {
    pub async fn new(cfg: Arc<Config>, dir: std::path::PathBuf) -> Self {
        let tools = ToolRegistry::new();
        tools.register(Arc::new(BashTool)).await;
        tools.register(Arc::new(ReadFileTool)).await;
        tools.register(Arc::new(WriteFileTool)).await;
        tools.register(Arc::new(HttpGetTool::default())).await;
        Self {
            sessions: SessionManager::load(dir),
            tools,
            cfg,
        }
    }
    pub async fn shared(cfg: Arc<Config>, dir: std::path::PathBuf) -> Arc<Self> {
        Arc::new(Self::new(cfg, dir).await)
    }
}
