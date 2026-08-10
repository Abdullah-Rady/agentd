use agentd_daemon::provider::{OpenAiCompatibleProvider, Provider, ProviderRequest};

#[tokio::test]
async fn empty_key_fails_fast_without_network() {
    let p =
        OpenAiCompatibleProvider::new("http://127.0.0.1:9/v1".into(), String::new(), "m".into());
    let req = ProviderRequest {
        system: "".into(),
        messages: vec![],
        tools: vec![],
    };
    let err = p.complete(&req).await.expect_err("should error");
    assert!(
        err.to_string().contains("api_key"),
        "error should mention missing key: {err}"
    );
}
