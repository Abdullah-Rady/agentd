use crate::config::Config;
use crate::session::SessionManager;
use std::sync::Arc;

pub struct DaemonState {
    pub sessions: SessionManager,
    pub cfg: Arc<Config>,
}

impl DaemonState {
    pub fn new(cfg: Arc<Config>, dir: std::path::PathBuf) -> Self {
        Self {
            sessions: SessionManager::load(dir),
            cfg,
        }
    }
    pub fn shared(cfg: Arc<Config>, dir: std::path::PathBuf) -> Arc<Self> {
        Arc::new(Self::new(cfg, dir))
    }
}
