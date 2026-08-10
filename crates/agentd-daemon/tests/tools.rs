use agentd_daemon::memory::MemoryStore;
use agentd_daemon::tools::{BashTool, ReadFileTool, ToolContext, ToolRegistry};
use std::sync::Arc;

#[tokio::test]
async fn read_file_tool_reads_disk() {
    let dir = std::env::temp_dir().join(format!("agentd-tool-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("a.txt"), "hello agentd").unwrap();

    let reg = ToolRegistry::new();
    reg.register(Arc::new(ReadFileTool)).await;
    let tool = reg.get("read_file").await.expect("read_file registered");
    let ctx = ToolContext {
        session_id: "s1".into(),
        project: "proj".into(),
        memory: Arc::new(MemoryStore::load(&dir)),
    };
    let out = tool
        .execute(serde_json::json!({"path": dir.join("a.txt")}), &ctx)
        .await
        .unwrap();
    assert_eq!(out, "hello agentd");
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn registry_returns_defs() {
    let reg = ToolRegistry::new();
    reg.register(Arc::new(BashTool)).await;
    let defs = reg.defs().await;
    assert!(defs.iter().any(|d| d.name == "bash"));
}
