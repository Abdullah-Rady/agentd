use crate::persistence;
use agentd_core::SessionMeta;
use anyhow::Result;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

pub struct SessionManager {
    dir: std::path::PathBuf,
    sessions: Arc<RwLock<HashMap<String, SessionMeta>>>,
}

impl SessionManager {
    pub fn load(dir: std::path::PathBuf) -> Self {
        let metas = persistence::load_sessions(&dir);
        let sessions = metas.into_iter().map(|m| (m.id.clone(), m)).collect();
        Self {
            dir,
            sessions: Arc::new(RwLock::new(sessions)),
        }
    }

    pub async fn create(&self, name: String, project: String) -> Result<SessionMeta> {
        let mut map = self.sessions.write().await;
        let meta = SessionMeta::new(name, project);
        map.insert(meta.id.clone(), meta.clone());
        self.persist(&map).await?;
        Ok(meta)
    }

    pub async fn list(&self) -> Vec<SessionMeta> {
        let map = self.sessions.read().await;
        let mut v: Vec<_> = map.values().cloned().collect();
        v.sort_by_key(|m| std::cmp::Reverse(m.created_at));
        v
    }

    pub async fn open(&self, id: &str) -> Result<SessionMeta> {
        let map = self.sessions.read().await;
        map.get(id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("session not found: {id}"))
    }

    async fn persist(&self, map: &HashMap<String, SessionMeta>) -> Result<()> {
        let v: Vec<_> = map.values().cloned().collect();
        persistence::save_sessions(&self.dir, &v)
    }
}
