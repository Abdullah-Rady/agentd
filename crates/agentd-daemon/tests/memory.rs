use agentd_core::{MemoryEntry, MemoryKind, MemoryScope};
use agentd_daemon::embedding::{EmbeddingBackend, MockEmbedding};
use agentd_daemon::memory::MemoryStore;

#[tokio::test]
async fn store_query_and_scope_isolation() {
    let dir = std::env::temp_dir().join(format!("agentd-mem-{}", std::process::id()));
    let store = MemoryStore::load(&dir);
    let e = MemoryEntry::new(
        "the sky is blue".into(),
        MemoryKind::Fact,
        MemoryScope::Project("proj".into()),
        vec!["nature".into()],
    );
    store.store(e.clone()).await.unwrap();

    let embedder = MockEmbedding::new(16);
    let hits = store
        .query(&embedder, "proj", "sky color", 5)
        .await
        .unwrap();
    assert!(!hits.is_empty(), "should recall the stored fact");
    assert_eq!(hits[0].content, "the sky is blue");

    let other = store
        .query(&embedder, "other-proj", "sky color", 5)
        .await
        .unwrap();
    assert!(
        other.is_empty(),
        "scope isolation: other project sees nothing"
    );

    let found = store.find(&hits[0].id).await;
    assert!(found.is_some());
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn tag_query_always_finds() {
    let dir = std::env::temp_dir().join(format!("agentd-mem-tag-{}", std::process::id()));
    let store = MemoryStore::load(&dir);
    let embedder = MockEmbedding::new(16);
    let tagged = MemoryEntry::new(
        "deployment runbook".into(),
        MemoryKind::Learned,
        MemoryScope::Project("proj".into()),
        vec!["deploy".into()],
    );
    let untagged = MemoryEntry::new(
        "what is the deploy process".into(),
        MemoryKind::Learned,
        MemoryScope::Project("proj".into()),
        vec![],
    );
    let tagged_id = store.store(tagged).await.unwrap();
    store.store(untagged).await.unwrap();
    let hits = store
        .query(&embedder, "proj", "what is the deploy process", 5)
        .await
        .unwrap();
    assert_eq!(
        hits[0].id, tagged_id,
        "tag boost must outrank the exact-text untagged match"
    );
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn set_vector_ranks_matching_first() {
    let dir = std::env::temp_dir().join(format!("agentd-mem-vec-{}", std::process::id()));
    let store = MemoryStore::load(&dir);
    let embedder = MockEmbedding::new(16);
    let a = MemoryEntry::new(
        "the sky is blue".into(),
        MemoryKind::Fact,
        MemoryScope::Project("proj".into()),
        vec![],
    );
    let b = MemoryEntry::new(
        "rust ownership and borrowing".into(),
        MemoryKind::Fact,
        MemoryScope::Project("proj".into()),
        vec![],
    );
    let a_id = store.store(a.clone()).await.unwrap();
    let b_id = store.store(b.clone()).await.unwrap();
    for e in [&a, &b] {
        let vec = embedder
            .embed(std::slice::from_ref(&e.content))
            .await
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        store.set_vector(&e.id, vec).await;
    }

    let query_text = a.content.clone();
    let hits = store
        .query(&embedder, "proj", &query_text, 5)
        .await
        .unwrap();
    assert_eq!(hits.len(), 2, "both visible entries returned");
    assert_eq!(
        hits[0].id, a_id,
        "exact-text match (cosine 1.0) ranks first"
    );
    assert_eq!(hits[1].id, b_id);
    std::fs::remove_dir_all(&dir).ok();
}
