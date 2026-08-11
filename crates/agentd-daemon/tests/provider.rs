use agentd_core::ToolCall;
use agentd_daemon::provider::{MockProvider, Provider, ProviderOutcome, ProviderRequest};

#[tokio::test]
async fn mock_provider_plays_script() {
    let p = MockProvider::new(
        vec![ProviderOutcome::ToolCall(vec![ToolCall {
            id: 1,
            name: "read_file".into(),
            input: serde_json::json!({"path":"a"}),
        }])],
        ProviderOutcome::Text("final answer".into()),
    );
    let req = ProviderRequest {
        system: String::new(),
        messages: vec![],
        tools: vec![],
    };
    assert!(matches!(
        p.complete(&req).await.unwrap(),
        ProviderOutcome::ToolCall(_)
    ));
    assert!(matches!(
        p.complete(&req).await.unwrap(),
        ProviderOutcome::Text(_)
    ));
    // exhausted: falls back to default
    assert!(
        matches!(p.complete(&req).await.unwrap(), ProviderOutcome::Text(t) if t == "final answer")
    );
}

#[tokio::test]
async fn mock_provider_propagates_error_outcome() {
    let p = MockProvider::new(
        vec![ProviderOutcome::Error("boom".into())],
        ProviderOutcome::Text("ok".into()),
    );
    let req = ProviderRequest {
        system: String::new(),
        messages: vec![],
        tools: vec![],
    };
    let err = p.complete(&req).await.unwrap_err();
    assert!(err.to_string().contains("boom"));
    // error does not consume the fallback default
    assert!(matches!(p.complete(&req).await.unwrap(), ProviderOutcome::Text(t) if t == "ok"));
}
