use anyhow::Result;
use async_trait::async_trait;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

#[async_trait]
pub trait EmbeddingBackend: Send + Sync {
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>>;
    fn dim(&self) -> usize;
}

pub struct MockEmbedding {
    dim: usize,
}

impl MockEmbedding {
    pub fn new(dim: usize) -> Self {
        Self { dim }
    }
}

#[async_trait]
impl EmbeddingBackend for MockEmbedding {
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        Ok(texts
            .iter()
            .map(|t| {
                let mut hasher = DefaultHasher::new();
                t.hash(&mut hasher);
                let seed = hasher.finish();
                (0..self.dim)
                    .map(|i| {
                        let mut h = DefaultHasher::new();
                        (seed, i as u64).hash(&mut h);
                        (h.finish() % 1000) as f32 / 1000.0
                    })
                    .collect()
            })
            .collect())
    }
    fn dim(&self) -> usize {
        self.dim
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn mock_embedding_is_deterministic() {
        let e = MockEmbedding::new(4);
        let a = e.embed(&["hello".into()]).await.unwrap();
        let b = e.embed(&["hello".into()]).await.unwrap();
        assert_eq!(a, b);
        assert_eq!(a[0].len(), 4);
    }

    #[tokio::test]
    async fn mock_embedding_distinguishes_texts() {
        let e = MockEmbedding::new(8);
        let a = e.embed(&["apple".into()]).await.unwrap();
        let b = e.embed(&["banana".into()]).await.unwrap();
        assert_ne!(a, b);
    }
}
