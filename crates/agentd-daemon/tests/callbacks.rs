use agentd_core::{GraphStatus, Message, MessageRole, NodeState, Task, ToolCall};
use agentd_daemon::coordinator::Coordinator;
use agentd_daemon::provider::{Provider, ProviderOutcome, ProviderRequest};
use agentd_daemon::tool_callbacks::ToolCallbackRegistry;
use agentd_daemon::tools::ToolRegistry;
use agentd_protocol::Event;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{RwLock, mpsc, oneshot};

/// First `complete` returns an app-tool call; every later call echoes the most
/// recent user message back as text, so the tool's output lands in the report.
struct ToolThenEcho;

#[async_trait::async_trait]
impl Provider for ToolThenEcho {
    async fn complete(&self, req: &ProviderRequest) -> anyhow::Result<ProviderOutcome> {
        let user_msgs: Vec<&Message> = req
            .messages
            .iter()
            .filter(|m| m.role == MessageRole::User)
            .collect();
        if user_msgs.len() <= 1 {
            Ok(ProviderOutcome::ToolCall(vec![ToolCall {
                id: 1,
                name: "app_tool".into(),
                input: serde_json::json!({"k":"v"}),
            }]))
        } else {
            Ok(ProviderOutcome::Text(
                user_msgs.last().unwrap().content.clone(),
            ))
        }
    }
    fn name(&self) -> &str {
        "tool-then-echo"
    }
}

#[tokio::test]
async fn callback_roundtrip() {
    let reg = ToolCallbackRegistry::new();
    let (tx, mut rx) = mpsc::channel(16);
    reg.register_conn(1, tx).await;

    let (otx, orx) = oneshot::channel();
    reg.insert_pending(1, 42, otx).await;
    reg.request_tool(1, 42, "my_tool".into(), serde_json::json!({"k":"v"}))
        .await
        .unwrap();

    let ev = rx.recv().await.unwrap();
    match ev {
        Event::ToolCallRequest {
            call_id,
            tool,
            input,
        } => {
            assert_eq!(call_id, 42);
            assert_eq!(tool, "my_tool");
            assert_eq!(input["k"], "v");
        }
        _ => panic!("expected ToolCallRequest"),
    }
    assert!(reg.complete(42, "result text".into()).await);
    assert_eq!(orx.await.unwrap(), "result text");
}

/// A conn that drops mid-call must resolve its pending oneshot so the awaiting
/// agent does not hang forever. Regression test for the review finding
/// "Agent hangs forever when app disconnects mid-tool-call".
#[tokio::test]
async fn deregister_conn_resolves_pending_oneshot() {
    let reg = ToolCallbackRegistry::new();
    let (tx, _rx) = mpsc::channel::<Event>(16);
    reg.register_conn(7, tx).await;

    let (otx, orx) = oneshot::channel();
    reg.insert_pending(7, 100, otx).await;
    assert!(
        reg.request_tool(7, 100, "t".into(), serde_json::json!({}))
            .await
            .is_ok()
    );

    reg.deregister_conn(7).await;

    assert!(
        orx.await.is_err(),
        "dropped conn must resolve the awaiting oneshot"
    );
    assert!(
        reg.conn_event_channel(7).await.is_none(),
        "conn must be deregistered"
    );
}

#[tokio::test]
async fn coordinator_agent_calls_app_registered_tool() {
    let callbacks = Arc::new(ToolCallbackRegistry::new());
    let registered_tools: Arc<RwLock<HashMap<String, u64>>> = Arc::new(RwLock::new(HashMap::new()));
    registered_tools.write().await.insert("app_tool".into(), 1);
    let (tx, mut rx) = mpsc::channel::<Event>(16);
    callbacks.register_conn(1, tx).await;

    let provider = Arc::new(ToolThenEcho);
    let tools = Arc::new(ToolRegistry::new());
    let dir = std::env::temp_dir().join(format!("agentd-cb-{}", std::process::id()));
    let coord = Coordinator::new(
        provider,
        tools,
        Arc::clone(&callbacks),
        Arc::clone(&registered_tools),
        4,
        2,
        dir.clone(),
    );
    let gid = coord
        .submit("s1".into(), vec![Task::new("t1", "do it", vec![], 2)])
        .await
        .unwrap();

    let loop_handle = tokio::spawn({
        let c = coord.clone();
        async move {
            let _ = c.run_loop().await;
        }
    });

    let ev = rx.recv().await.unwrap();
    let call_id = match ev {
        Event::ToolCallRequest {
            call_id,
            tool,
            input,
        } => {
            assert_eq!(tool, "app_tool");
            assert_eq!(input["k"], "v");
            call_id
        }
        _ => panic!("expected ToolCallRequest"),
    };
    assert!(callbacks.complete(call_id, "app result".into()).await);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut finished = false;
    while tokio::time::Instant::now() < deadline {
        if let Some((status, nodes)) = coord.snapshot(&gid).await {
            let done = nodes.iter().all(|n| n.state == NodeState::Done);
            let all_terminal = nodes.iter().all(|n| {
                matches!(
                    n.state,
                    NodeState::Done | NodeState::Failed | NodeState::Blocked | NodeState::Cancelled
                )
            });
            if all_terminal {
                assert_eq!(status, GraphStatus::Finished);
                if done {
                    let report = nodes[0].report.clone().unwrap_or_default();
                    assert!(
                        report.contains("app result"),
                        "agent must fold app-tool output into the final report: {report:?}"
                    );
                    finished = true;
                }
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(finished, "graph must finish with the app tool result");
    loop_handle.abort();
    std::fs::remove_dir_all(&dir).ok();
}

/// End-to-end hang regression: the app dies (conn dropped) after receiving the
/// ToolCallRequest but before replying. The awaiting node must reach a terminal
/// state instead of running forever, and the in_flight slot/quota must release.
#[tokio::test]
async fn node_fails_not_hangs_when_app_conn_drops_mid_call() {
    let callbacks = Arc::new(ToolCallbackRegistry::new());
    let registered_tools: Arc<RwLock<HashMap<String, u64>>> = Arc::new(RwLock::new(HashMap::new()));
    registered_tools.write().await.insert("app_tool".into(), 1);
    let (tx, mut rx) = mpsc::channel::<Event>(16);
    callbacks.register_conn(1, tx).await;

    let provider = Arc::new(ToolThenEcho);
    let tools = Arc::new(ToolRegistry::new());
    let dir = std::env::temp_dir().join(format!("agentd-cb-drop-{}", std::process::id()));
    let coord = Coordinator::new(
        provider,
        tools,
        Arc::clone(&callbacks),
        Arc::clone(&registered_tools),
        4,
        2,
        dir.clone(),
    );
    let gid = coord
        .submit("s1".into(), vec![Task::new("t1", "do it", vec![], 2)])
        .await
        .unwrap();

    let loop_handle = tokio::spawn({
        let c = coord.clone();
        async move {
            let _ = c.run_loop().await;
        }
    });

    let ev = rx.recv().await.unwrap();
    let _call_id = match ev {
        Event::ToolCallRequest { call_id, .. } => call_id,
        _ => panic!("expected ToolCallRequest"),
    };

    // App dies without replying: drop the conn. The pending oneshot for
    // call_id must resolve so the awaiting node completes (fails) instead of
    // hanging, and in_flight must drop back to 0.
    callbacks.deregister_conn(1).await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut terminal = false;
    while tokio::time::Instant::now() < deadline {
        if let Some((status, nodes)) = coord.snapshot(&gid).await {
            let all_terminal = nodes.iter().all(|n| {
                matches!(
                    n.state,
                    NodeState::Done | NodeState::Failed | NodeState::Blocked | NodeState::Cancelled
                )
            });
            if all_terminal {
                terminal = true;
                assert_eq!(status, GraphStatus::Finished);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        terminal,
        "graph must reach a terminal state after the app conn drops mid-tool-call (no hang)"
    );
    assert_eq!(
        coord.debug_in_flight().await.get("s1").copied(),
        Some(0),
        "in_flight slot must be released"
    );
    loop_handle.abort();
    std::fs::remove_dir_all(&dir).ok();
}
