use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use agentd_core::{GraphStatus, NodeState, Task, TaskGraph, ToolCall};
use agentd_protocol::{Event, NodeDelta, NodeStatus};
use anyhow::{Result, anyhow};
use tokio::sync::RwLock;

use crate::agent::{Agent, BoxFuture};
use crate::embedding::{EmbeddingBackend, MockEmbedding};
use crate::memory::MemoryStore;
use crate::provider::Provider;
use crate::tool_callbacks::ToolCallbackRegistry;
use crate::tools::ToolRegistry;

/// Receives graph-scoped events emitted by the coordinator. The coordinator
/// knows the graph but not the connection that owns it, so attribution is
/// delegated here. `DaemonState` routes to the graph's owning conn; standalone
/// coordinator tests use `NoopEventSink`.
#[async_trait::async_trait]
pub trait EventSink: Send + Sync {
    async fn emit_graph(&self, graph_id: &str, ev: Event);
}

/// Discard graph events. Used by standalone coordinator construction paths
/// that have no daemon/conns to route to.
pub struct NoopEventSink;

#[async_trait::async_trait]
impl EventSink for NoopEventSink {
    async fn emit_graph(&self, _graph_id: &str, _ev: Event) {}
}

#[derive(Clone)]
pub struct Coordinator {
    inner: Arc<CoordInner>,
}

pub struct CoordInner {
    provider: Arc<dyn Provider>,
    tools: Arc<ToolRegistry>,
    callbacks: Arc<ToolCallbackRegistry>,
    registered_tools: Arc<RwLock<HashMap<String, u64>>>, // tool name -> owner conn id
    event_sink: Arc<dyn EventSink>,
    pub graphs: RwLock<HashMap<String, TaskGraph>>,
    in_flight: RwLock<HashMap<String, usize>>, // session_id -> active nodes
    quota: usize,
    max_concurrency: usize,
    peak_in_flight: AtomicUsize,
    dir: PathBuf,
    memory: Arc<MemoryStore>,
    embedder: Arc<dyn EmbeddingBackend>,
    /// Active soft-interrupt channels keyed `"{session_id}:{graph_id}:{task_id}"`.
    /// Inserted when a node starts running, removed when it completes.
    /// `SendMessage` pushes into the matching channel. The session id is part
    /// of the key so two graphs whose task ids collide can never route a
    /// message to an arbitrary worker.
    interrupts: RwLock<HashMap<String, tokio::sync::mpsc::Sender<String>>>,
    /// memory_ids surfaced per `run_node` call. Test-support capture (the
    /// coordinator cannot attribute events to a conn id, so the integration
    /// test asserts through this instead of a wire event).
    pub last_memory_events: Arc<std::sync::Mutex<Vec<Vec<String>>>>,
}

impl Coordinator {
    pub fn new(
        provider: Arc<dyn Provider>,
        tools: Arc<ToolRegistry>,
        callbacks: Arc<ToolCallbackRegistry>,
        registered_tools: Arc<RwLock<HashMap<String, u64>>>,
        max_concurrency: usize,
        quota: usize,
        dir: PathBuf,
    ) -> Self {
        Self::new_inner(
            provider,
            tools,
            callbacks,
            registered_tools,
            Arc::new(NoopEventSink),
            max_concurrency,
            quota,
            dir.clone(),
            Arc::new(MemoryStore::load(&dir)),
            Arc::new(MockEmbedding::new(384)),
        )
    }

    /// Constructor with an explicit memory store + embedder. Owns its own
    /// (empty) tool-callback registry and registered-tools map, so it is
    /// suitable for standalone coordinator tests.
    pub fn with_memory(
        provider: Arc<dyn Provider>,
        tools: Arc<ToolRegistry>,
        max_concurrency: usize,
        quota: usize,
        dir: PathBuf,
        memory: Arc<MemoryStore>,
        embedder: Arc<dyn EmbeddingBackend>,
    ) -> Self {
        Self::new_inner(
            provider,
            tools,
            Arc::new(ToolCallbackRegistry::new()),
            Arc::new(RwLock::new(HashMap::new())),
            Arc::new(NoopEventSink),
            max_concurrency,
            quota,
            dir,
            memory,
            embedder,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_inner(
        provider: Arc<dyn Provider>,
        tools: Arc<ToolRegistry>,
        callbacks: Arc<ToolCallbackRegistry>,
        registered_tools: Arc<RwLock<HashMap<String, u64>>>,
        event_sink: Arc<dyn EventSink>,
        max_concurrency: usize,
        quota: usize,
        dir: PathBuf,
        memory: Arc<MemoryStore>,
        embedder: Arc<dyn EmbeddingBackend>,
    ) -> Self {
        let graphs = load_graphs(&dir);
        Self {
            inner: Arc::new(CoordInner {
                provider,
                tools,
                callbacks,
                registered_tools,
                event_sink,
                graphs: RwLock::new(graphs),
                in_flight: RwLock::new(HashMap::new()),
                quota,
                max_concurrency,
                peak_in_flight: AtomicUsize::new(0),
                dir,
                memory,
                embedder,
                interrupts: RwLock::new(HashMap::new()),
                last_memory_events: Arc::new(std::sync::Mutex::new(Vec::new())),
            }),
        }
    }

    /// Highest simultaneous node count ever scheduled across all sessions.
    pub fn peak_in_flight(&self) -> usize {
        self.inner.peak_in_flight.load(Ordering::SeqCst)
    }

    /// Global daemon-level graph counters: (graphs still in flight, graphs
    /// finished). Cancelled graphs count toward neither.
    pub async fn stats(&self) -> (usize, usize) {
        let graphs = self.inner.graphs.read().await;
        let mut running = 0;
        let mut done = 0;
        for g in graphs.values() {
            match g.status {
                GraphStatus::Pending | GraphStatus::Running => running += 1,
                GraphStatus::Finished => done += 1,
                GraphStatus::Cancelled => {}
            }
        }
        (running, done)
    }

    /// Force a graph to disk immediately. Used by tests to simulate a crash
    /// mid-run; `run_loop` also persists on every transition.
    pub async fn persist_now(&self, graph_id: &str) {
        self.persist_graph(graph_id).await;
    }

    /// Test-support access to inner state (crash simulation in integration
    /// tests). Public because integration tests link the crate without
    /// `cfg(test)`.
    pub fn debug_mut(&self) -> &CoordInner {
        &self.inner
    }

    /// Test-support snapshot of per-session in-flight node counts. Public for
    /// the same reason as `debug_mut`.
    pub async fn debug_in_flight(&self) -> HashMap<String, usize> {
        self.inner.in_flight.read().await.clone()
    }

    /// Push a soft-interrupt message to an active worker's agent loop. For v1
    /// `worker_id` is the task id; channels are keyed
    /// `"{session_id}:{graph_id}:{task_id}"`, so the matching channel is found
    /// by session prefix + worker suffix. Errors if no worker with that id is
    /// currently running in that session.
    pub async fn send_message(
        &self,
        session_id: &str,
        worker_id: &str,
        text: String,
    ) -> Result<()> {
        let tx = {
            let interrupts = self.inner.interrupts.read().await;
            let prefix = format!("{session_id}:");
            let suffix = format!(":{worker_id}");
            interrupts
                .iter()
                .find(|(k, _)| k.starts_with(&prefix) && k.ends_with(&suffix))
                .map(|(_, tx)| tx.clone())
        };
        let tx =
            tx.ok_or_else(|| anyhow!("no active worker {worker_id} in session {session_id}"))?;
        tx.try_send(text)
            .map_err(|e| anyhow!("worker {worker_id} interrupt queue full: {e}"))?;
        Ok(())
    }

    pub async fn submit(&self, session_id: String, tasks: Vec<Task>) -> Result<String> {
        let graph = TaskGraph::new(session_id.clone(), tasks)?;
        let id = graph.id.clone();
        self.inner.graphs.write().await.insert(id.clone(), graph);
        self.persist_graph(&id).await;
        Ok(id)
    }

    pub async fn snapshot(&self, graph_id: &str) -> Option<(GraphStatus, Vec<NodeStatus>)> {
        let graphs = self.inner.graphs.read().await;
        let g = graphs.get(graph_id)?;
        let nodes = g
            .nodes
            .iter()
            .map(|n| NodeStatus {
                task_id: n.task_id.clone(),
                state: n.state,
                report: n.report.clone(),
                failure_reason: n.failure_reason.clone(),
            })
            .collect();
        Some((g.status, nodes))
    }

    pub async fn cancel(&self, graph_id: &str) -> Result<()> {
        let mut deltas = Vec::new();
        {
            let mut graphs = self.inner.graphs.write().await;
            let g = graphs
                .get_mut(graph_id)
                .ok_or_else(|| anyhow!("graph not found"))?;
            if g.status == GraphStatus::Finished {
                return Ok(());
            }
            for n in g.nodes.iter_mut() {
                if matches!(
                    n.state,
                    NodeState::Queued | NodeState::Ready | NodeState::Running
                ) {
                    deltas.push(NodeDelta {
                        task_id: n.task_id.clone(),
                        from: n.state,
                        to: NodeState::Cancelled,
                    });
                    n.state = NodeState::Cancelled;
                }
            }
            g.status = GraphStatus::Cancelled;
        }
        self.persist_graph(graph_id).await;
        if !deltas.is_empty() {
            self.emit_graph_updated(graph_id, deltas).await;
        }
        Ok(())
    }

    pub async fn finished_graphs(&self) -> Vec<(String, Vec<NodeStatus>)> {
        let graphs = self.inner.graphs.read().await;
        graphs
            .iter()
            .filter(|(_, g)| g.status == GraphStatus::Finished)
            .map(|(id, g)| {
                (
                    id.clone(),
                    g.nodes
                        .iter()
                        .map(|n| NodeStatus {
                            task_id: n.task_id.clone(),
                            state: n.state,
                            report: n.report.clone(),
                            failure_reason: n.failure_reason.clone(),
                        })
                        .collect(),
                )
            })
            .collect()
    }

    pub async fn run_loop(&self) -> Result<()> {
        loop {
            self.tick().await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Send a graph-scoped event through the event sink (routes to the graph's
    /// owning connection in the daemon; dropped elsewhere).
    async fn emit_graph_event(&self, graph_id: &str, ev: Event) {
        self.inner.event_sink.emit_graph(graph_id, ev).await;
    }

    async fn emit_graph_updated(&self, graph_id: &str, node_deltas: Vec<NodeDelta>) {
        self.emit_graph_event(
            graph_id,
            Event::GraphUpdated {
                graph_id: graph_id.to_string(),
                node_deltas,
            },
        )
        .await;
    }

    async fn tick(&self) {
        let mut graphs = self.inner.graphs.write().await;
        // collect runnable nodes
        let mut scheduled: Vec<(String, String, String)> = Vec::new(); // (graph_id, session_id, task_id)
        let mut scheduled_deltas: Vec<(String, String, NodeState, NodeState)> = Vec::new();
        for (gid, g) in graphs.iter_mut() {
            if g.status != GraphStatus::Running && g.status != GraphStatus::Pending {
                continue;
            }
            let candidate: Option<String> = g
                .nodes
                .iter()
                .filter(|n| n.state == NodeState::Queued)
                .find(|n| {
                    g.deps_of(&n.task_id).iter().all(|d| {
                        g.node(d)
                            .map(|dn| dn.state == NodeState::Done)
                            .unwrap_or(false)
                    })
                })
                .map(|n| n.task_id.clone());
            let Some(tid) = candidate else {
                continue;
            };

            // Enforce limits at scheduling time with CURRENT counts so that
            // one node per graph can never over-subscribe global concurrency
            // or the per-session quota.
            let mut in_flight = self.inner.in_flight.write().await;
            let total: usize = in_flight.values().sum();
            if total >= self.inner.max_concurrency {
                continue;
            }
            let session_used = in_flight.get(&g.session_id).copied().unwrap_or(0);
            if session_used >= self.inner.quota {
                continue;
            }
            *in_flight.entry(g.session_id.clone()).or_insert(0) += 1;
            let new_total: usize = in_flight.values().sum();
            self.inner
                .peak_in_flight
                .fetch_max(new_total, Ordering::SeqCst);
            drop(in_flight);

            if let Some(n) = g.node_mut(&tid) {
                n.state = NodeState::Ready;
                scheduled_deltas.push((
                    gid.clone(),
                    tid.clone(),
                    NodeState::Queued,
                    NodeState::Ready,
                ));
            }
            scheduled.push((gid.clone(), g.session_id.clone(), tid));
        }
        // Release the graph write lock before emitting events, and rely on the
        // event sink being non-blocking (`try_send`, drop-on-full) so a slow
        // conn can never stall the scheduler.
        drop(graphs);
        if scheduled.is_empty() {
            return;
        }

        let mut by_graph: HashMap<String, Vec<NodeDelta>> = HashMap::new();
        for (gid, task_id, from, to) in scheduled_deltas {
            by_graph
                .entry(gid)
                .or_default()
                .push(NodeDelta { task_id, from, to });
        }
        for (gid, deltas) in by_graph {
            self.emit_graph_updated(&gid, deltas).await;
        }

        for (gid, session_id, task_id) in scheduled {
            let graph_id = gid.clone();
            let task_id2 = task_id.clone();
            let agent = Agent {
                provider: Arc::clone(&self.inner.provider),
                tools: Arc::clone(&self.inner.tools),
                memory: Arc::clone(&self.inner.memory),
                project: session_id.clone(),
            };
            let this = self.clone();
            tokio::spawn(async move {
                let _ = this.run_node(graph_id, task_id2, agent, session_id).await;
            });
        }
    }

    async fn run_node(
        &self,
        graph_id: String,
        task_id: String,
        agent: Agent,
        session_id: String,
    ) -> Result<()> {
        {
            let mut graphs = self.inner.graphs.write().await;
            if let Some(g) = graphs.get_mut(&graph_id)
                && let Some(node) = g.node_mut(&task_id)
            {
                node.state = NodeState::Running;
            }
        }
        self.emit_graph_updated(
            &graph_id,
            vec![NodeDelta {
                task_id: task_id.clone(),
                from: NodeState::Ready,
                to: NodeState::Running,
            }],
        )
        .await;

        let task_prompt = {
            let graphs = self.inner.graphs.read().await;
            let g = graphs.get(&graph_id).ok_or_else(|| anyhow!("graph gone"))?;
            let task = g.task(&task_id).ok_or_else(|| anyhow!("task gone"))?;
            let parents: Vec<String> = g
                .deps_of(&task_id)
                .iter()
                .filter_map(|d| g.node(d).and_then(|n| n.report.clone()))
                .collect();
            let mut prompt = task.prompt.clone();
            if !parents.is_empty() {
                prompt.push_str("\n\nParent results:\n");
                for (i, p) in parents.iter().enumerate() {
                    prompt.push_str(&format!("{}. {}\n", i + 1, p));
                }
            }
            prompt
        };

        // Best-effort memory retrieval. Never `?` out of run_node before the
        // cleanup below: an embedding failure here would otherwise leave the
        // node stuck Running forever, leak its in_flight slot, and wedge the
        // graph. `MemoryStore::query` already falls back to keyword/tag-only
        // matching when embedding fails; this guard is belt-and-braces for any
        // other query error.
        let hits = self
            .inner
            .memory
            .query(&*self.inner.embedder, &session_id, &task_prompt, 5)
            .await
            .unwrap_or_default();
        let memory_ids: Vec<String> = hits.iter().map(|e| e.id.clone()).collect();
        if !memory_ids.is_empty() {
            self.inner
                .last_memory_events
                .lock()
                .unwrap()
                .push(memory_ids.clone());
            self.emit_graph_event(
                &graph_id,
                Event::MemoryInjected {
                    session_id: session_id.clone(),
                    memory_ids,
                },
            )
            .await;
        }
        let prompt = {
            let mut p = task_prompt;
            if !hits.is_empty() {
                let mut kb = String::from("Relevant knowledge:\n");
                for (i, e) in hits.iter().enumerate() {
                    kb.push_str(&format!("{}. {}\n", i + 1, e.content));
                }
                p = format!("{kb}\n{p}");
            }
            p
        };

        let callbacks = Arc::clone(&self.inner.callbacks);
        let registered_tools = Arc::clone(&self.inner.registered_tools);
        let mut resolver = |call: &ToolCall| {
            resolve_app_tool(Arc::clone(&callbacks), Arc::clone(&registered_tools), call)
        };

        let (interrupt_tx, interrupt_rx) = tokio::sync::mpsc::channel::<String>(16);
        let interrupt_key = format!("{session_id}:{graph_id}:{task_id}");
        self.inner
            .interrupts
            .write()
            .await
            .insert(interrupt_key.clone(), interrupt_tx);

        // Route each provider round's text to the graph's owning connection as
        // a `WorkerTurn`. Fire-and-forget through the event sink (which uses
        // `try_send`, dropping on a full channel) so streaming can never stall
        // the node. One event per provider round-trip, not per token.
        let sink = Arc::clone(&self.inner.event_sink);
        let delta_graph_id = graph_id.clone();
        let delta_session_id = session_id.clone();
        let delta_worker_id = task_id.clone();
        let mut on_delta = move |text: &str| {
            if text.is_empty() {
                return;
            }
            let sink = Arc::clone(&sink);
            let graph_id = delta_graph_id.clone();
            let session_id = delta_session_id.clone();
            let worker_id = delta_worker_id.clone();
            let text = text.to_string();
            tokio::spawn(async move {
                sink.emit_graph(
                    &graph_id,
                    Event::WorkerTurn {
                        session_id,
                        worker_id,
                        text_delta: text,
                    },
                )
                .await;
            });
        };

        let result = agent
            .run_turn_interruptible(
                session_id.clone(),
                "You are a task worker.".into(),
                prompt,
                &mut resolver,
                &mut on_delta,
                interrupt_rx,
            )
            .await;

        self.inner.interrupts.write().await.remove(&interrupt_key);

        let mut node_deltas: Vec<NodeDelta> = Vec::new();
        {
            let mut graphs = self.inner.graphs.write().await;
            *self
                .inner
                .in_flight
                .write()
                .await
                .entry(session_id.clone())
                .or_insert(1) -= 1;
            let mut became_failed = false;
            if let Some(g) = graphs.get_mut(&graph_id) {
                let max_retries = g.task(&task_id).map(|t| t.max_retries).unwrap_or(0);
                if let Some(node) = g.node_mut(&task_id) {
                    // A `cancel()` that raced this run already marked the node
                    // Cancelled. It wins: never overwrite it to Done/Failed or
                    // re-run it — that would emit a false Running->Done delta
                    // and resurrect a cancelled node.
                    if node.state == NodeState::Cancelled {
                        node_deltas.clear();
                    } else {
                        match result {
                            Ok(report) => {
                                node.state = NodeState::Done;
                                node.report = Some(report);
                                node_deltas.push(NodeDelta {
                                    task_id: task_id.clone(),
                                    from: NodeState::Running,
                                    to: NodeState::Done,
                                });
                            }
                            Err(e) => {
                                if node.retries < max_retries {
                                    node.retries += 1;
                                    node.state = NodeState::Queued;
                                    node_deltas.push(NodeDelta {
                                        task_id: task_id.clone(),
                                        from: NodeState::Running,
                                        to: NodeState::Queued,
                                    });
                                } else {
                                    node.state = NodeState::Failed;
                                    node.failure_reason = Some(e.to_string());
                                    became_failed = true;
                                    node_deltas.push(NodeDelta {
                                        task_id: task_id.clone(),
                                        from: NodeState::Running,
                                        to: NodeState::Failed,
                                    });
                                }
                            }
                        }
                    }
                }
            }
            if became_failed {
                node_deltas.extend(self.propagate_blocked(&mut graphs, &graph_id));
            }
        }
        if !node_deltas.is_empty() {
            self.emit_graph_updated(&graph_id, node_deltas).await;
        }
        self.check_finished(&graph_id).await;
        self.persist_graph(&graph_id).await;
        Ok(())
    }

    /// Transitive blocking: any node with at least one dependency that can
    /// never run (Failed/Blocked/Cancelled) can never run either, so mark it
    /// Blocked — regardless of whether its other deps are terminal yet. A
    /// mixed dep set like [Done, Failed] means the node can never run, even
    /// though it is not eligible to be scheduled. Repeat to closure so
    /// descendants of blocked nodes are blocked too. Returns the resulting
    /// node deltas so the caller can emit them as `GraphUpdated`.
    fn propagate_blocked(
        &self,
        graphs: &mut HashMap<String, TaskGraph>,
        graph_id: &str,
    ) -> Vec<NodeDelta> {
        let Some(g) = graphs.get_mut(graph_id) else {
            return Vec::new();
        };
        let before: HashMap<String, NodeState> = g
            .nodes
            .iter()
            .map(|n| (n.task_id.clone(), n.state))
            .collect();
        reblock_never_runnable(g)
            .into_iter()
            .map(|tid| NodeDelta {
                task_id: tid.clone(),
                from: before[&tid],
                to: NodeState::Blocked,
            })
            .collect()
    }

    async fn check_finished(&self, graph_id: &str) {
        let mut became_finished = false;
        {
            let mut graphs = self.inner.graphs.write().await;
            if let Some(g) = graphs.get_mut(graph_id) {
                if g.status == GraphStatus::Cancelled {
                    return;
                }
                let all_terminal = g.nodes.iter().all(|n| {
                    matches!(
                        n.state,
                        NodeState::Done
                            | NodeState::Failed
                            | NodeState::Blocked
                            | NodeState::Cancelled
                    )
                });
                if all_terminal && g.status != GraphStatus::Finished {
                    g.status = GraphStatus::Finished;
                    became_finished = true;
                }
            }
        }
        if became_finished {
            self.emit_graph_updated(graph_id, Vec::new()).await;
        }
    }

    async fn persist_graph(&self, graph_id: &str) {
        let graphs = self.inner.graphs.read().await;
        if let Some(g) = graphs.get(graph_id) {
            let path = self
                .inner
                .dir
                .join("graphs")
                .join(format!("{graph_id}.json"));
            if let Some(p) = path.parent() {
                std::fs::create_dir_all(p).ok();
            }
            let tmp = path.with_extension("json.tmp");
            if let Ok(s) = serde_json::to_string_pretty(g) {
                let _ = std::fs::write(&tmp, s);
                let _ = std::fs::rename(tmp, path);
            }
        }
    }
}

/// Resolve an app-registered tool: look up the owning connection for `call`,
/// register a pending oneshot under a fresh call id, send the app an
/// `Event::ToolCallRequest`, then await the `ToolCallResult` roundtrip.
/// Returns a `'static` future (all captured data is owned).
fn resolve_app_tool(
    callbacks: Arc<ToolCallbackRegistry>,
    registered_tools: Arc<RwLock<HashMap<String, u64>>>,
    call: &ToolCall,
) -> BoxFuture<'static, Option<String>> {
    let name = call.name.clone();
    let input = call.input.clone();
    Box::pin(async move {
        let owner = {
            let regs = registered_tools.read().await;
            regs.get(&name).copied()
        };
        let owner = owner?;
        let call_id = callbacks.next_call_id();
        let (tx, rx) = tokio::sync::oneshot::channel();
        callbacks.insert_pending(owner, call_id, tx).await;
        if callbacks
            .request_tool(owner, call_id, name, input)
            .await
            .is_err()
        {
            callbacks.remove_pending(call_id).await;
            return Some("tool owner disconnected".into());
        }
        // Belt and braces on top of deregister_conn cleanup: if the owner conn
        // dies without the registry noticing, or the app never replies, this
        // bounds the worst-case hang.
        match tokio::time::timeout(Duration::from_secs(120), rx).await {
            Ok(Ok(out)) => Some(out),
            Ok(Err(_)) => Some("tool call dropped".into()),
            Err(_) => Some("tool call timed out".into()),
        }
    })
}

/// Transitive blocking for a single graph: any node whose deps include a node
/// that can never run (Failed/Blocked/Cancelled) is itself Blocked, repeated
/// to closure so descendants of blocked nodes are blocked too. Shared between
/// the live scheduler (`Coordinator::propagate_blocked`) and graph loading, so
/// a persisted graph reloads into the same shape it had in memory. Returns the
/// task ids blocked, in the order they were blocked.
fn reblock_never_runnable(g: &mut TaskGraph) -> Vec<String> {
    let mut blocked = Vec::new();
    loop {
        let newly_blocked: Vec<String> = g
            .nodes
            .iter()
            .filter(|n| matches!(n.state, NodeState::Queued | NodeState::Ready))
            .filter(|n| {
                let deps = g.deps_of(&n.task_id);
                !deps.is_empty()
                    && deps.iter().any(|d| {
                        g.node(d)
                            .map(|dn| {
                                matches!(
                                    dn.state,
                                    NodeState::Failed | NodeState::Blocked | NodeState::Cancelled
                                )
                            })
                            .unwrap_or(false)
                    })
            })
            .map(|n| n.task_id.clone())
            .collect();
        if newly_blocked.is_empty() {
            return blocked;
        }
        for tid in newly_blocked {
            if let Some(n) = g.node_mut(&tid) {
                n.state = NodeState::Blocked;
            }
            blocked.push(tid);
        }
    }
}

/// Terminal-state normalization applied after load: a node that was `Running`
/// when the process died is reset to `Queued` so the scheduler can re-run it;
/// nodes whose deps can never run are re-blocked; and if every node is now
/// terminal the graph is Finished (otherwise it would be stuck forever — the
/// live `check_finished` never fires for a graph that resumes all-terminal).
/// A graph the user cancelled stays Cancelled — it is neither resurrected as
/// Finished nor counted as done.
fn normalize_loaded(g: &mut TaskGraph) {
    for n in g.nodes.iter_mut() {
        if n.state == NodeState::Running {
            n.state = NodeState::Queued;
        }
    }
    reblock_never_runnable(g);
    let all_terminal = g.nodes.iter().all(|n| {
        matches!(
            n.state,
            NodeState::Done | NodeState::Failed | NodeState::Blocked | NodeState::Cancelled
        )
    });
    if all_terminal && g.status != GraphStatus::Finished && g.status != GraphStatus::Cancelled {
        g.status = GraphStatus::Finished;
    }
}

/// Load every persisted graph from `<dir>/graphs/*.json`, applying
/// `normalize_loaded` to each.
fn load_graphs(dir: &Path) -> HashMap<String, TaskGraph> {
    let mut loaded = HashMap::new();
    let entries = match std::fs::read_dir(dir.join("graphs")) {
        Ok(entries) => entries,
        Err(_) => return loaded,
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let Ok(s) = std::fs::read_to_string(&path) else {
            continue;
        };
        let Ok(mut g) = serde_json::from_str::<TaskGraph>(&s) else {
            continue;
        };
        normalize_loaded(&mut g);
        loaded.insert(g.id.clone(), g);
    }
    loaded
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::{MockProvider, ProviderOutcome};
    use agentd_core::Task;

    fn write_graph(dir: &Path, g: &TaskGraph) {
        std::fs::create_dir_all(dir.join("graphs")).unwrap();
        let path = dir.join("graphs").join(format!("{}.json", g.id));
        let tmp = path.with_extension("json.tmp");
        std::fs::write(&tmp, serde_json::to_string_pretty(g).unwrap()).unwrap();
        std::fs::rename(tmp, path).unwrap();
    }

    #[tokio::test]
    async fn send_message_routes_by_session_then_worker() {
        let dir = std::env::temp_dir().join(format!("agentd-coord-sendmsg-{}", std::process::id()));
        let coord = Coordinator::new(
            Arc::new(MockProvider::new(vec![], ProviderOutcome::Text("x".into()))),
            Arc::new(ToolRegistry::new()),
            Arc::new(ToolCallbackRegistry::new()),
            Arc::new(RwLock::new(HashMap::new())),
            4,
            2,
            dir.clone(),
        );
        let (tx_a, mut rx_a) = tokio::sync::mpsc::channel::<String>(16);
        let (tx_b, mut rx_b) = tokio::sync::mpsc::channel::<String>(16);
        {
            let mut interrupts = coord.inner.interrupts.write().await;
            // Same worker id in two different sessions: the old key scheme
            // "{graph_id}:{task_id}" could not distinguish them and both sends
            // hit the same arbitrary worker. Keys are now session-scoped.
            interrupts.insert("sA:g1:w1".into(), tx_a);
            interrupts.insert("sB:g1:w1".into(), tx_b);
        }
        coord.send_message("sA", "w1", "to-a".into()).await.unwrap();
        coord.send_message("sB", "w1", "to-b".into()).await.unwrap();
        assert_eq!(rx_a.try_recv(), Ok("to-a".into()));
        assert_eq!(rx_b.try_recv(), Ok("to-b".into()));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn load_normalizes_all_terminal_pending_graph_to_finished() {
        let dir = std::env::temp_dir().join(format!("agentd-load-finished-{}", std::process::id()));
        let mut g = TaskGraph::new(
            "s".into(),
            vec![
                Task::new("a", "A", vec![], 0),
                Task::new("b", "B", vec!["a".into()], 0),
            ],
        )
        .unwrap();
        for n in g.nodes.iter_mut() {
            n.state = NodeState::Done;
        }
        // Stuck state: every node terminal, but the graph never flipped to
        // Finished (crash before `check_finished` persisted the transition).
        g.status = GraphStatus::Pending;
        write_graph(&dir, &g);

        let loaded = load_graphs(&dir);
        let lg = loaded.get(&g.id).unwrap();
        assert_eq!(lg.status, GraphStatus::Finished);
        assert!(lg.nodes.iter().all(|n| n.state == NodeState::Done));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn load_keeps_cancelled_graph_cancelled_not_finished() {
        let dir =
            std::env::temp_dir().join(format!("agentd-load-cancelled-{}", std::process::id()));
        let mut g = TaskGraph::new(
            "s".into(),
            vec![
                Task::new("a", "A", vec![], 0),
                Task::new("b", "B", vec!["a".into()], 0),
            ],
        )
        .unwrap();
        // A user-cancelled graph: `cancel()` marked every non-terminal node
        // Cancelled and persisted status Cancelled.
        for n in g.nodes.iter_mut() {
            n.state = NodeState::Cancelled;
        }
        g.status = GraphStatus::Cancelled;
        write_graph(&dir, &g);

        // Reload through the real startup path (`load_graphs` runs inside
        // `Coordinator::new_inner`), so normalization + stats are exercised.
        let coordinator = Coordinator::new(
            Arc::new(MockProvider::new(vec![], ProviderOutcome::Text("x".into()))),
            Arc::new(ToolRegistry::new()),
            Arc::new(ToolCallbackRegistry::new()),
            Arc::new(RwLock::new(HashMap::new())),
            1,
            1,
            dir.clone(),
        );
        let lg = coordinator
            .debug_mut()
            .graphs
            .read()
            .await
            .get(&g.id)
            .unwrap()
            .clone();
        // Must NOT be resurrected as Finished.
        assert_eq!(lg.status, GraphStatus::Cancelled);
        assert!(lg.nodes.iter().all(|n| n.state == NodeState::Cancelled));

        // And stats must not count a cancelled graph as done (or running).
        let (running, done) = coordinator.stats().await;
        assert_eq!(running, 0);
        assert_eq!(done, 0);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn load_reblocks_nodes_whose_dep_failed() {
        let dir = std::env::temp_dir().join(format!("agentd-load-reblock-{}", std::process::id()));
        let mut g = TaskGraph::new(
            "s".into(),
            vec![
                Task::new("a", "A", vec![], 0),
                Task::new("b", "B", vec!["a".into()], 0),
                Task::new("c", "C", vec!["b".into()], 0),
            ],
        )
        .unwrap();
        g.node_mut("a").unwrap().state = NodeState::Failed;
        g.node_mut("b").unwrap().state = NodeState::Ready;
        g.node_mut("c").unwrap().state = NodeState::Running;
        g.status = GraphStatus::Running;
        write_graph(&dir, &g);

        let loaded = load_graphs(&dir);
        let lg = loaded.get(&g.id).unwrap();
        // a stays Failed; b (dep a failed) is Blocked; c (dep b blocked) is
        // Blocked too — its Running state was reset and it can never run.
        assert_eq!(lg.node("a").unwrap().state, NodeState::Failed);
        assert_eq!(lg.node("b").unwrap().state, NodeState::Blocked);
        assert_eq!(lg.node("c").unwrap().state, NodeState::Blocked);
        // Every node terminal => graph resolves to Finished on reload.
        assert_eq!(lg.status, GraphStatus::Finished);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn load_resets_running_node_to_queued_and_keeps_graph_running() {
        let dir = std::env::temp_dir().join(format!("agentd-load-running-{}", std::process::id()));
        let mut g = TaskGraph::new(
            "s".into(),
            vec![
                Task::new("a", "A", vec![], 0),
                Task::new("b", "B", vec!["a".into()], 0),
            ],
        )
        .unwrap();
        g.node_mut("a").unwrap().state = NodeState::Done;
        g.node_mut("b").unwrap().state = NodeState::Running;
        g.status = GraphStatus::Running;
        write_graph(&dir, &g);

        let loaded = load_graphs(&dir);
        let lg = loaded.get(&g.id).unwrap();
        assert_eq!(lg.node("b").unwrap().state, NodeState::Queued);
        assert_eq!(lg.status, GraphStatus::Running);
        std::fs::remove_dir_all(&dir).ok();
    }
}
