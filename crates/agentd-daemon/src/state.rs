use crate::config::Config;
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Default)]
pub struct DaemonState {
    // Session/graph/memory/tool state is added in later tasks.
    pub _marker: (),
}

impl DaemonState {
    pub fn new(_cfg: Arc<Config>) -> Self {
        Self::default()
    }
    pub fn shared(cfg: Arc<Config>) -> Arc<RwLock<Self>> {
        Arc::new(RwLock::new(Self::new(cfg)))
    }
}
