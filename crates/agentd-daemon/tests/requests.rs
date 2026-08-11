use agentd_core::ToolCall;
use agentd_daemon::agent::Agent;
use agentd_daemon::memory::MemoryStore;
use agentd_daemon::provider::{MockProvider, ProviderOutcome};
use agentd_daemon::tools::ToolRegistry;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

#[tokio::test]
async fn send_message_is_injected_between_turns() {
    let (interrupt_tx, interrupt_rx) = tokio::sync::mpsc::channel::<String>(8);
    let inject = interrupt_tx.clone();
    let sent = Arc::new(AtomicBool::new(false));
    let hook_sent = Arc::clone(&sent);
    let provider = Arc::new(MockProvider::with_hook(
        vec![
            ProviderOutcome::Text("first".into()),
            ProviderOutcome::Text("second".into()),
        ],
        ProviderOutcome::Text("done".into()),
        // Inject the soft interrupt while the first provider reply is being
        // produced: it lands in the channel and the agent folds it in before
        // returning, so the turn resumes with a fresh provider answer.
        move |_req| {
            if !hook_sent.swap(true, Ordering::SeqCst) {
                let _ = inject.try_send("please include the number 42".into());
            }
        },
    ));
    let tools = Arc::new(ToolRegistry::new());
    let store = Arc::new(MemoryStore::load(&std::path::PathBuf::new()));
    let agent = Agent {
        provider,
        tools,
        memory: store,
        project: "proj".into(),
    };

    let task = tokio::spawn(async move {
        agent
            .run_turn_interruptible(
                "s1".into(),
                "sys".into(),
                "task".into(),
                &mut |_call: &ToolCall| Box::pin(futures::future::ready(None)),
                &mut |_delta: &str| {},
                interrupt_rx,
            )
            .await
    });
    let final_text = task.await.unwrap().unwrap();
    assert!(
        final_text == "second" || final_text == "done",
        "agent resumes after interrupt: {final_text}"
    );
}
