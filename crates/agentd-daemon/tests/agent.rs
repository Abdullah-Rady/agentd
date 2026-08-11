use agentd_core::ToolCall;
use agentd_daemon::agent::Agent;
use agentd_daemon::memory::MemoryStore;
use agentd_daemon::provider::{MockProvider, ProviderOutcome};
use agentd_daemon::tools::{ReadFileTool, ToolRegistry};
use std::sync::Arc;

#[tokio::test]
async fn agent_runs_provider_until_text() {
    let provider = Arc::new(MockProvider::new(
        vec![
            ProviderOutcome::ToolCall(vec![ToolCall {
                id: 1,
                name: "read_file".into(),
                input: serde_json::json!({"path":"x"}),
            }]),
            ProviderOutcome::Text("done reading".into()),
        ],
        ProviderOutcome::Text("default".into()),
    ));
    let tools = ToolRegistry::new();
    tools.register(Arc::new(ReadFileTool)).await;
    let store = Arc::new(MemoryStore::load(std::path::Path::new("")));
    let agent = Agent {
        provider,
        tools: Arc::new(tools),
        memory: store,
        project: "proj".into(),
    };

    let mut tool_results = Vec::new();
    let final_text = agent
        .run_turn("system".into(), "task".into(), &mut |call: &ToolCall| {
            tool_results.push(call.name.clone());
            Box::pin(futures::future::ready(Some("file contents".into())))
        })
        .await
        .unwrap();

    assert_eq!(tool_results, vec!["read_file".to_string()]);
    assert_eq!(final_text, "done reading");
}
