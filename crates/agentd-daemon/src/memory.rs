use crate::embedding::EmbeddingBackend;
use agentd_core::{MemoryEntry, MemoryScope};
use anyhow::Result;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::RwLock;

fn cosine(a: &[f32], b: &[f32]) -> f32 {
    let dot: f32 = a.iter().zip(b).map(|(x, y)| x * y).sum();
    let na: f32 = a.iter().map(|x| x * x).sum::<f32>().sqrt();
    let nb: f32 = b.iter().map(|x| x * x).sum::<f32>().sqrt();
    if na == 0.0 || nb == 0.0 {
        0.0
    } else {
        dot / (na * nb)
    }
}

pub struct MemoryStore {
    entries: RwLock<Vec<MemoryEntry>>,
    vectors: RwLock<HashMap<String, Vec<f32>>>,
    embedder: RwLock<Option<Arc<dyn EmbeddingBackend>>>,
    /// Directory `store` persists to on every write. Empty means in-memory only
    /// (used by tests that never expect disk durability).
    dir: PathBuf,
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::load(std::path::PathBuf::new().as_path())
    }
}

impl MemoryStore {
    pub fn load(dir: &Path) -> Self {
        let entries = std::fs::read_to_string(dir.join("facts.json"))
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();
        let vectors = std::fs::read_to_string(dir.join("vectors.json"))
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();
        Self {
            entries: RwLock::new(entries),
            vectors: RwLock::new(vectors),
            embedder: RwLock::new(None),
            dir: dir.to_path_buf(),
        }
    }

    /// Register the backend used to embed entries on `store`. Callers can set
    /// this once and let `store` embed + set the vector in a single call.
    pub async fn set_embedder(&self, embedder: Arc<dyn EmbeddingBackend>) {
        *self.embedder.write().await = Some(embedder);
    }

    pub async fn store(&self, entry: MemoryEntry) -> Result<String> {
        let id = entry.id.clone();
        // Embedding is best-effort on write: if the backend fails (no api_key,
        // timeout, malformed reply) we still store the entry WITHOUT a vector.
        // Recall then falls back to keyword/tag matching for that entry (see
        // `query`), so memory never depends on the embedding service being up.
        if let Some(embedder) = self.embedder.read().await.clone() {
            if let Ok(vecs) = embedder.embed(std::slice::from_ref(&entry.content)).await {
                if let Some(v) = vecs.first() {
                    self.vectors.write().await.insert(id.clone(), v.clone());
                }
            }
        }
        self.entries.write().await.push(entry);
        // Durable memory: crash-safe via tmp+rename, so a daemon restart (or
        // the daemon dying mid-run) never loses a stored fact.
        if !self.dir.as_os_str().is_empty() {
            self.persist(&self.dir).await?;
        }
        Ok(id)
    }

    pub async fn find(&self, memory_id: &str) -> Option<MemoryEntry> {
        self.entries
            .read()
            .await
            .iter()
            .find(|e| e.id == memory_id)
            .cloned()
    }

    pub async fn query(
        &self,
        embedder: &dyn EmbeddingBackend,
        project: &str,
        text: &str,
        limit: usize,
    ) -> Result<Vec<MemoryEntry>> {
        let entries = self.entries.read().await;
        // Embedding is best-effort: if the backend fails (no api_key, timeout,
        // malformed reply) fall back to keyword/tag-only matching instead of
        // bailing. A caller that queries mid-task must never wedge on an
        // embedding outage — a failed `embed` must not take the whole node down.
        let qv: Option<Vec<f32>> = match embedder.embed(&[text.to_string()]).await {
            Ok(v) if !v.is_empty() => Some(v[0].clone()),
            _ => None,
        };
        let vectors = self.vectors.read().await;
        let mut scored: Vec<(f32, MemoryEntry)> = Vec::new();
        for e in entries.iter() {
            let visible = match &e.scope {
                MemoryScope::Global => true,
                MemoryScope::Project(p) => p == project,
            };
            if !visible {
                continue;
            }
            // keyword/tag always-match
            let kw = text.to_lowercase();
            let tag_hit = e
                .tags
                .iter()
                .any(|t| kw.contains(&t.to_lowercase()) || t.to_lowercase().contains(&kw));
            let cos = match &qv {
                Some(qv) => vectors.get(&e.id).map(|v| cosine(qv, v)).unwrap_or(0.0),
                None => 0.0,
            };
            let score = if tag_hit { cos.max(0.5) + 1.0 } else { cos };
            scored.push((score, e.clone()));
        }
        scored.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
        Ok(scored.into_iter().take(limit).map(|(_, e)| e).collect())
    }

    pub async fn persist(&self, dir: &Path) -> Result<()> {
        std::fs::create_dir_all(dir)?;
        let entries = self.entries.read().await;
        let tmp = dir.join("facts.json.tmp");
        std::fs::write(&tmp, serde_json::to_string_pretty(&*entries)?)?;
        std::fs::rename(&tmp, dir.join("facts.json"))?;
        drop(entries);
        let vectors = self.vectors.read().await;
        let tmp = dir.join("vectors.json.tmp");
        std::fs::write(&tmp, serde_json::to_string_pretty(&*vectors)?)?;
        std::fs::rename(&tmp, dir.join("vectors.json"))?;
        Ok(())
    }

    pub async fn set_vector(&self, id: &str, vec: Vec<f32>) {
        self.vectors.write().await.insert(id.to_string(), vec);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::embedding::MockEmbedding;
    use agentd_core::MemoryKind;

    #[tokio::test]
    async fn persist_roundtrip() {
        let dir = std::env::temp_dir().join(format!("agentd-mem-unit-{}", std::process::id()));
        let store = MemoryStore::load(&dir);
        let e = MemoryEntry::new(
            "remember this".into(),
            MemoryKind::Fact,
            MemoryScope::Global,
            vec![],
        );
        let id = store.store(e).await.unwrap();
        store.set_vector(&id, vec![0.1, 0.2, 0.3]).await;
        store.persist(&dir).await.unwrap();

        let reloaded = MemoryStore::load(&dir);
        let found = reloaded.find(&id).await;
        assert!(found.is_some());
        assert_eq!(found.unwrap().content, "remember this");
        assert_eq!(
            reloaded.vectors.read().await.get(&id),
            Some(&vec![0.1, 0.2, 0.3])
        );

        let embedder = MockEmbedding::new(16);
        let hits = reloaded
            .query(&embedder, "any", "remember this", 5)
            .await
            .unwrap();
        assert!(!hits.is_empty());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn cosine_is_sane() {
        assert_eq!(cosine(&[1.0, 0.0], &[1.0, 0.0]), 1.0);
        assert!(cosine(&[1.0, 0.0], &[0.0, 1.0]) < 0.001);
        assert_eq!(cosine(&[0.0, 0.0], &[1.0, 1.0]), 0.0);
    }
}
