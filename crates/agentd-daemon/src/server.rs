use crate::config::Config;
use crate::state::DaemonState;
use agentd_protocol::{
    Event, Reply, ReplyKind, Request, RequestKind, decode_request, encode_event, encode_reply,
};
use agentd_transport::{Endpoint, Listener, Stream};
use anyhow::Result;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

pub struct Daemon {
    listener: Listener,
    state: Arc<DaemonState>,
    shutdown: Arc<tokio::sync::Notify>,
    next_conn: AtomicU64,
}

/// Level-gated diagnostic logging. `[level] msg` lines go to stderr only when
/// `RUST_LOG` contains the level (e.g. `RUST_LOG=info`) or `AGENTD_VERBOSE` is
/// set. No logging crate — just an env-guarded `eprintln!`.
pub fn log(level: &str, msg: &str) {
    if std::env::var("RUST_LOG")
        .map(|l| l.contains(level))
        .unwrap_or(false)
        || std::env::var("AGENTD_VERBOSE").is_ok()
    {
        eprintln!("[{level}] {msg}");
    }
}

impl Daemon {
    pub async fn bind(endpoint: &Endpoint, cfg: Arc<Config>, dir: std::path::PathBuf) -> Result<Self> {
        Self::bind_state(endpoint, DaemonState::shared(cfg, dir).await).await
    }

    /// Bind over a pre-built state. Tests inject a mock provider via
    /// `DaemonState::shared_with` and pass the state here.
    pub async fn bind_state(endpoint: &Endpoint, state: Arc<DaemonState>) -> Result<Self> {
        let listener = Listener::bind(endpoint).await?;
        Ok(Self {
            listener,
            state,
            shutdown: Arc::new(tokio::sync::Notify::new()),
            next_conn: AtomicU64::new(1),
        })
    }

    /// The actual bound endpoint. For TCP this carries the OS-assigned port
    /// (bound with port 0); for UDS/pipes it is the bind path.
    pub fn local_endpoint(&self) -> Endpoint {
        self.listener
            .local_endpoint()
            .expect("listener reports its local endpoint")
    }

    /// A handle that stops the accept loop when notified, so a signal handler
    /// or supervisor can ask the daemon to stop gracefully.
    pub fn shutdown_handle(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.shutdown)
    }

    pub async fn run(mut self) -> Result<()> {
        let shutdown = Arc::clone(&self.shutdown);
        loop {
            tokio::select! {
                accepted = self.listener.accept() => {
                    let stream = match accepted {
                        Ok(stream) => stream,
                        Err(e) => {
                            log("error", &format!("accept failed: {e}"));
                            return Err(e.into());
                        }
                    };
                    let state = Arc::clone(&self.state);
                    let conn_id = self.next_conn.fetch_add(1, Ordering::Relaxed);
                    let shutdown = Arc::clone(&shutdown);
                    tokio::spawn(async move {
                        if let Err(e) = handle_conn(stream, state, conn_id, shutdown).await {
                            log("error", &format!("conn error: {e}"));
                        }
                    });
                }
                _ = shutdown.notified() => {
                    log("info", "shutdown requested, stopping accept loop");
                    break;
                }
            }
        }
        Ok(())
    }
}

async fn handle_conn(
    stream: Stream,
    state: Arc<DaemonState>,
    conn_id: u64,
    shutdown: Arc<tokio::sync::Notify>,
) -> Result<()> {
    let (reader, mut writer) = stream.into_split();
    let mut lines = BufReader::new(reader).lines();
    let (event_tx, mut event_rx) = mpsc::channel::<Event>(64);
    state.callbacks.register_conn(conn_id, event_tx).await;

    // Capture the loop result so cleanup below runs unconditionally — even
    // when a read or write fails (RST/abrupt kill). Using `?` here would skip
    // deregister_conn + registered_tools.retain and leak the conn's state.
    let result: Result<()> = loop {
        tokio::select! {
            line = lines.next_line() => match line {
                Ok(Some(line)) => {
                    if line.trim().is_empty() {
                        continue;
                    }
                    let request = match decode_request(&line) {
                        Ok(r) => r,
                        Err(e) => {
                            let reply = Reply {
                                id: 0,
                                kind: ReplyKind::Err {
                                    code: agentd_protocol::ErrorCode::InvalidRequest,
                                    message: e.to_string(),
                                },
                            };
                            match encode_reply(&reply) {
                                Ok(encoded) => match writer.write_all(encoded.as_bytes()).await {
                                    Ok(()) => continue,
                                    Err(e) => break Err(e.into()),
                                },
                                Err(e) => break Err(e.into()),
                            }
                        }
                    };
                    let shutdown_requested = matches!(request.kind, RequestKind::Shutdown);
                    let reply = handle_request(request, &state, conn_id).await;
                    match encode_reply(&reply) {
                        Ok(encoded) => match writer.write_all(encoded.as_bytes()).await {
                            Ok(()) => {
                                if shutdown_requested {
                                    // Ack the socket first, then wake the accept
                                    // loop so it stops accepting new connections.
                                    log("info", "shutdown acknowledged, notifying accept loop");
                                    shutdown.notify_one();
                                }
                            }
                            Err(e) => break Err(e.into()),
                        },
                        Err(e) => break Err(e.into()),
                    }
                }
                Ok(None) => break Ok(()),
                Err(e) => break Err(e.into()),
            },
            ev = event_rx.recv() => match ev {
                Some(ev) => {
                    match encode_event(&ev) {
                        Ok(encoded) => match writer.write_all(encoded.as_bytes()).await {
                            Ok(()) => {}
                            Err(e) => break Err(e.into()),
                        },
                        Err(e) => break Err(e.into()),
                    }
                }
                None => break Ok(()),
            },
        }
    };

    cleanup_conn(&state, conn_id).await;
    result
}

/// Unregister a connection's event channel, resolve/drop all pending tool-call
/// oneshots it owns, and remove every tool name it registered. Runs on every
/// disconnect path (graceful EOF or I/O error) — see `handle_conn`.
async fn cleanup_conn(state: &Arc<DaemonState>, conn_id: u64) {
    state.callbacks.deregister_conn(conn_id).await;
    let mut regs = state.registered_tools.write().await;
    regs.retain(|_, owner| *owner != conn_id);
}

async fn handle_request(req: Request, state: &Arc<DaemonState>, conn_id: u64) -> Reply {
    match req.kind {
        RequestKind::Ping => Reply {
            id: req.id,
            kind: ReplyKind::Pong,
        },
        RequestKind::CreateSession { name, project } => {
            match state.sessions.create(name, project).await {
                Ok(meta) => Reply {
                    id: req.id,
                    kind: ReplyKind::SessionCreated { meta },
                },
                Err(e) => err(req.id, agentd_protocol::ErrorCode::InvalidRequest, e),
            }
        }
        RequestKind::ListSessions => Reply {
            id: req.id,
            kind: ReplyKind::SessionList {
                sessions: state.sessions.list().await,
            },
        },
        RequestKind::OpenSession { session_id } => match state.sessions.open(&session_id).await {
            Ok(meta) => Reply {
                id: req.id,
                kind: ReplyKind::SessionOpened { meta },
            },
            Err(_) => err(
                req.id,
                agentd_protocol::ErrorCode::NotFound,
                anyhow::anyhow!("session not found"),
            ),
        },
        RequestKind::SubmitTaskGraph { session_id, tasks } => {
            match state.coordinator.submit(session_id, tasks).await {
                Ok(graph_id) => {
                    // Attribute the graph to this conn so the coordinator's
                    // graph-scoped events (GraphUpdated, MemoryInjected) route
                    // here and only here.
                    state.callbacks.bind_graph(graph_id.clone(), conn_id).await;
                    Reply {
                        id: req.id,
                        kind: ReplyKind::GraphAccepted { graph_id },
                    }
                }
                Err(e) => err(req.id, agentd_protocol::ErrorCode::InvalidGraph, e),
            }
        }
        RequestKind::GraphStatus { graph_id } => {
            match state.coordinator.snapshot(&graph_id).await {
                Some((status, nodes)) => Reply {
                    id: req.id,
                    kind: ReplyKind::GraphStatus {
                        graph_id,
                        status,
                        nodes,
                    },
                },
                None => err(
                    req.id,
                    agentd_protocol::ErrorCode::NotFound,
                    anyhow::anyhow!("graph not found"),
                ),
            }
        }
        RequestKind::CancelGraph { graph_id } => match state.coordinator.cancel(&graph_id).await {
            Ok(()) => Reply {
                id: req.id,
                kind: ReplyKind::CancelAck { graph_id },
            },
            Err(e) => err(req.id, agentd_protocol::ErrorCode::NotFound, e),
        },
        RequestKind::RegisterTool { def } => {
            state
                .registered_tools
                .write()
                .await
                .insert(def.name.clone(), conn_id);
            Reply {
                id: req.id,
                kind: ReplyKind::ToolRegistered { name: def.name },
            }
        }
        RequestKind::ToolCallResult { call_id, output } => {
            state.callbacks.complete(call_id, output).await;
            Reply {
                id: req.id,
                kind: ReplyKind::ToolCallResultAck { call_id },
            }
        }
        RequestKind::SendMessage {
            session_id,
            worker_id,
            text,
        } => match state
            .coordinator
            .send_message(&session_id, &worker_id, text)
            .await
        {
            Ok(()) => Reply {
                id: req.id,
                kind: ReplyKind::SendMessageAck { session_id },
            },
            Err(e) => err(req.id, agentd_protocol::ErrorCode::NotFound, e),
        },
        RequestKind::MemoryStore { entry, .. } => match state.memory.store(entry).await {
            Ok(memory_id) => Reply {
                id: req.id,
                kind: ReplyKind::MemoryStored { memory_id },
            },
            Err(e) => err(req.id, agentd_protocol::ErrorCode::InvalidRequest, e),
        },
        RequestKind::MemoryQuery {
            session_id,
            text,
            limit,
        } => {
            let project = session_project(state, &session_id).await;
            match state
                .memory
                .query(&*state.embedder, &project, &text, limit)
                .await
            {
                Ok(entries) => Reply {
                    id: req.id,
                    kind: ReplyKind::MemoryResults { entries },
                },
                Err(e) => err(req.id, agentd_protocol::ErrorCode::InvalidRequest, e),
            }
        }
        RequestKind::Stats => {
            let (running_graphs, done_graphs) = state.coordinator.stats().await;
            let peak_in_flight = state.coordinator.peak_in_flight();
            Reply {
                id: req.id,
                kind: ReplyKind::Stats {
                    running_graphs,
                    done_graphs,
                    peak_in_flight,
                },
            }
        }
        RequestKind::Shutdown => Reply {
            id: req.id,
            kind: ReplyKind::ShutdownAck,
        },
        _ => err(
            req.id,
            agentd_protocol::ErrorCode::Unsupported,
            anyhow::anyhow!("not implemented yet"),
        ),
    }
}

fn err(id: u64, code: agentd_protocol::ErrorCode, e: anyhow::Error) -> Reply {
    Reply {
        id,
        kind: ReplyKind::Err {
            code,
            message: e.to_string(),
        },
    }
}

/// Resolve the project scope for a `MemoryQuery`. Uses the session's project
/// when the session exists; otherwise falls back to the session_id itself,
/// mirroring the coordinator, which seeds agent memory with `project =
/// session_id`. So querying against an unknown/not-yet-created session still
/// surfaces anything stored under that session id.
async fn session_project(state: &DaemonState, session_id: &str) -> String {
    match state.sessions.open(session_id).await {
        Ok(meta) => meta.project,
        Err(_) => session_id.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agentd_protocol::Event;
    use std::sync::Arc;

    #[tokio::test]
    async fn cleanup_conn_releases_all_conn_state() {
        let dir = std::env::temp_dir().join(format!("agentd-cleanup-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let state = Arc::new(
            crate::state::DaemonState::new(Arc::new(Config::default()), dir.clone()).await,
        );

        let conn_id = 1;
        let (event_tx, _event_rx) = mpsc::channel::<Event>(16);
        state.callbacks.register_conn(conn_id, event_tx).await;
        state
            .registered_tools
            .write()
            .await
            .insert("app_tool".into(), conn_id);
        let (otx, orx) = tokio::sync::oneshot::channel();
        state.callbacks.insert_pending(conn_id, 99, otx).await;

        cleanup_conn(&state, conn_id).await;

        assert!(
            state.callbacks.conn_event_channel(conn_id).await.is_none(),
            "conn event channel must be unregistered"
        );
        assert!(
            !state.registered_tools.read().await.contains_key("app_tool"),
            "conn's registered tool must be removed"
        );
        assert!(
            orx.await.is_err(),
            "cleanup must resolve the conn's pending oneshots"
        );
        std::fs::remove_dir_all(&dir).ok();
    }
}
