//! End-to-end demo of the agentd harness.
//!
//! Runs a real daemon in-process with a scripted mock provider + mock embedding
//! (no API keys, no network), then drives it over the socket exactly like an
//! external app would:
//!
//!   1. connect + ping
//!   2. create a session
//!   3. register an app-provided tool (`demo_add`)
//!   4. submit a 4-node DAG (a -> {b, c} -> d)
//!   5. watch WorkerTurn streaming events + answer the app-tool callback
//!   6. poll GraphStatus until finished, print every node's report
//!   7. write + query memory, watch it surface into a later task's prompt
//!
//! Run:  cargo run --example demo -p agentd-client

use std::sync::Arc;
use std::time::Duration;

use agentd_client::AgentdClient;
use agentd_core::{Message, MessageRole, MemoryEntry, MemoryKind, MemoryScope, Task, ToolCall, ToolDef};
use agentd_daemon::config::Config;
use agentd_daemon::embedding::MockEmbedding;
use agentd_daemon::provider::{MockProvider, ProviderOutcome};
use agentd_daemon::server::Daemon;
use agentd_daemon::state::DaemonState;
use agentd_daemon::transport::Endpoint;
use agentd_protocol::{Event, ReplyKind, RequestKind};

/// The provider the DAG nodes will use. A real deployment replaces this with
/// `OpenAiCompatibleProvider` (wired automatically when you run the daemon with
/// a config.toml); here we script a deterministic mock so the demo needs no key.
fn mock_provider() -> Arc<MockProvider> {
    // The agent loop calls the provider once per round. Task "a" should use the
    // app tool: its prompt mentions "add". The provider script:
    //   1. call demo_add(20, 22)
    //   2. final text for node a
    //   3. final text for node b
    //   4. final text for node c
    //   5. final text for node d
    Arc::new(MockProvider::new(
        vec![
            ProviderOutcome::ToolCall(vec![ToolCall {
                id: 1,
                name: "demo_add".into(),
                input: serde_json::json!({ "a": 20, "b": 22 }),
            }]),
            ProviderOutcome::Text("node-a done: 20 + 22 = 42".into()),
            ProviderOutcome::Text("node-b done: analyzed the input".into()),
            ProviderOutcome::Text("node-c done: drafted the follow-up".into()),
            ProviderOutcome::Text("node-d done: everything merged".into()),
        ],
        ProviderOutcome::Text("(fallback)".into()),
    ))
}

fn main() {
    let dir = std::env::temp_dir().join(format!("agentd-demo-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let cfg = Arc::new(Config::default());
    let rt = tokio::runtime::Runtime::new().unwrap();
    let state = Arc::new(rt.block_on(DaemonState::new_with(
        Arc::clone(&cfg),
        dir.clone(),
        mock_provider(),
        Arc::new(MockEmbedding::new(384)),
    )));
    let daemon = rt.block_on(Daemon::bind_state(&Endpoint::tcp_ephemeral(), state)).unwrap();
    let endpoint = daemon.local_endpoint();
    std::thread::spawn(move || {
        let _ = rt.block_on(daemon.run());
    });

    let mut client = AgentdClient::connect(&endpoint).expect("connect");

    // --- 1. ping ---
    assert!(matches!(client.request(RequestKind::Ping).unwrap(), ReplyKind::Pong));
    println!("1. connected + pinged daemon at {endpoint}");

    // --- 2. session ---
    let session_id = match client
        .request(RequestKind::CreateSession {
            name: "demo".into(),
            project: "demo-project".into(),
        })
        .unwrap()
    {
        ReplyKind::SessionCreated { meta } => {
            println!("2. created session `{}` (id {})", meta.name, meta.id);
            meta.id
        }
        _ => panic!("create session failed"),
    };

    // --- 3. app tool ---
    let tool = ToolDef::new(
        "demo_add",
        "Add two integers (an app-provided capability)",
        serde_json::json!({
            "type": "object",
            "properties": {
                "a": { "type": "integer" },
                "b": { "type": "integer" }
            },
            "required": ["a", "b"]
        }),
    );
    match client.request(RequestKind::RegisterTool { def: tool }).unwrap() {
        ReplyKind::ToolRegistered { name } => println!("3. registered app tool `{name}`"),
        _ => panic!("register failed"),
    }

    // --- 4. DAG ---
    // a -> {b, c} -> d. Task a's prompt tells it to use demo_add.
    let mut task_a = Task::new("a", "compute", vec![], 2);
    task_a.prompt = "Use the demo_add tool to add 20 and 22.".into();
    let mut task_b = Task::new("b", "analyze", vec!["a".into()], 2);
    task_b.prompt = "Summarize the parent's result.".into();
    let mut task_c = Task::new("c", "draft", vec!["a".into()], 2);
    task_c.prompt = "Draft a follow-up sentence.".into();
    let mut task_d = Task::new("d", "merge", vec!["b".into(), "c".into()], 2);
    task_d.prompt = "Combine both parents' reports into one final answer.".into();

    let graph_id = match client
        .request(RequestKind::SubmitTaskGraph {
            session_id: session_id.clone(),
            tasks: vec![task_a, task_b, task_c, task_d],
        })
        .unwrap()
    {
        ReplyKind::GraphAccepted { graph_id } => {
            println!("4. submitted 4-node DAG a -> {{b,c}} -> d (graph {graph_id})");
            graph_id
        }
        _ => panic!("submit failed"),
    };

    // --- 5. pump events: stream deltas + answer the tool callback ---
    let events = client.events();
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let mut streamed = 0usize;
    let mut tool_calls_answered = 0usize;
    let mut finished = false;

    println!("5. watching events...");
    while std::time::Instant::now() < deadline {
        match events.recv_timeout(Duration::from_millis(200)) {
            Ok(Event::WorkerTurn { text_delta, .. }) => {
                streamed += 1;
                if streamed <= 10 {
                    println!("   [stream] {text_delta}");
                }
            }
            Ok(Event::ToolCallRequest { call_id, tool, input }) => {
                tool_calls_answered += 1;
                let a = input["a"].as_i64().unwrap_or(0);
                let b = input["b"].as_i64().unwrap_or(0);
                let result = format!("{}", a + b);
                println!("   [app-tool] `{tool}`({input}) -> answered {result}");
                client
                    .request(RequestKind::ToolCallResult { call_id, output: result })
                    .unwrap();
            }
            Ok(Event::GraphUpdated { graph_id: gid, node_deltas }) => {
                if gid == graph_id && !node_deltas.is_empty() {
                    println!(
                        "   [graph] {} {:?} -> {:?}",
                        gid, node_deltas[0].from, node_deltas[0].to
                    );
                }
            }
            Ok(_) => {}
            Err(_) => {
                if let ReplyKind::GraphStatus { status, nodes, .. } = client
                    .request(RequestKind::GraphStatus { graph_id: graph_id.clone() })
                    .unwrap()
                {
                    if status == agentd_core::GraphStatus::Finished {
                        println!("6. graph finished. Node reports:");
                        for n in nodes {
                            println!(
                                "   {:<4} {:?}  {}",
                                n.task_id,
                                n.state,
                                n.report.clone().unwrap_or_default()
                            );
                        }
                        finished = true;
                        break;
                    }
                }
            }
        }
    }

    assert!(streamed > 0, "no WorkerTurn events received");
    assert_eq!(tool_calls_answered, 1, "app tool should have been called once");
    assert!(finished, "graph did not finish within 30s");
    println!("   ({streamed} stream deltas, {tool_calls_answered} app-tool call)");

    // --- 7. memory: store a fact, then query it ---
    let fact = MemoryEntry::new(
        "the demo project uses tabs, not spaces".into(),
        MemoryKind::Preference,
        MemoryScope::Global,
        vec!["style".into()],
    );
    let mem_id = match client
        .request(RequestKind::MemoryStore {
            session_id: session_id.clone(),
            entry: fact,
        })
        .unwrap()
    {
        ReplyKind::MemoryStored { memory_id } => {
            println!("7. stored memory {memory_id}");
            memory_id
        }
        _ => panic!("memory store failed"),
    };
    match client
        .request(RequestKind::MemoryQuery {
            session_id: session_id.clone(),
            text: "what is the indentation style?".into(),
            limit: 5,
        })
        .unwrap()
    {
        ReplyKind::MemoryResults { entries } => {
            println!(
                "   query -> {} hit(s): {}",
                entries.len(),
                entries
                    .iter()
                    .map(|e| e.content.as_str())
                    .collect::<Vec<_>>()
                    .join(" | ")
            );
            assert!(entries.iter().any(|e| e.id == mem_id), "stored fact should recall");
        }
        _ => panic!("memory query failed"),
    }

    // --- 8. clean shutdown ---
    client.request(RequestKind::Shutdown).unwrap();
    println!("8. daemon shut down cleanly. Demo complete.");
    let _ = std::fs::remove_dir_all(&dir);
}

// silence unused-import lint for Message/MessageRole in this demo (kept for
// reference in case the demo is extended to show interrupt delivery)
#[allow(dead_code)]
fn _unused(_m: Message, _r: MessageRole) {}
