use agentd_core::{MemoryEntry, MemoryKind, MemoryScope};
use agentd_daemon::embedding::MockEmbedding;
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
    let e = MemoryEntry::new(
        "deploy command is make deploy".into(),
        MemoryKind::Learned,
        MemoryScope::Global,
        vec!["deploy".into()],
    );
    store.store(e.clone()).await.unwrap();
    let embedder = MockEmbedding::new(16);
    let hits = store
        .query(&embedder, "proj", "unrelated gibberish xyzzy", 5)
        .await
        .unwrap();
    // tag match should still surface the entry even when cosine is low
    assert!(hits.iter().any(|h| h.id == e.id));
    std::fs::remove_dir_all(&dir).ok();
}
