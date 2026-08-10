use crate::config::Config;
use crate::state::DaemonState;
use agentd_protocol::{
    Event, Reply, ReplyKind, Request, RequestKind, decode_request, encode_event, encode_reply,
};
use anyhow::Result;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

pub struct Daemon {
    listener: TcpListener,
    state: Arc<DaemonState>,
    next_conn: AtomicU64,
}

impl Daemon {
    pub async fn bind(addr: &str, cfg: Arc<Config>, dir: std::path::PathBuf) -> Result<Self> {
        let listener = TcpListener::bind(addr).await?;
        Ok(Self {
            listener,
            state: DaemonState::shared(cfg, dir).await,
            next_conn: AtomicU64::new(1),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.listener.local_addr().unwrap()
    }

    pub async fn run(self) -> Result<()> {
        loop {
            let (stream, _) = self.listener.accept().await?;
            let state = Arc::clone(&self.state);
            let conn_id = self.next_conn.fetch_add(1, Ordering::Relaxed);
            tokio::spawn(async move {
                if let Err(e) = handle_conn(stream, state, conn_id).await {
                    eprintln!("conn error: {e}");
                }
            });
        }
    }
}

async fn handle_conn(stream: TcpStream, state: Arc<DaemonState>, conn_id: u64) -> Result<()> {
    let (reader, mut writer) = stream.into_split();
    let mut lines = BufReader::new(reader).lines();
    let (event_tx, mut event_rx) = mpsc::channel::<Event>(64);
    state.callbacks.register_conn(conn_id, event_tx).await;

    let result: Result<()> = loop {
        tokio::select! {
            line = lines.next_line() => match line? {
                Some(line) => {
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
                            writer.write_all(encode_reply(&reply)?.as_bytes()).await?;
                            continue;
                        }
                    };
                    let reply = handle_request(request, &state, conn_id).await;
                    writer.write_all(encode_reply(&reply)?.as_bytes()).await?;
                }
                None => break Ok(()),
            },
            ev = event_rx.recv() => match ev {
                Some(ev) => {
                    writer.write_all(encode_event(&ev)?.as_bytes()).await?;
                }
                None => break Ok(()),
            },
        }
    };

    state.callbacks.deregister_conn(conn_id).await;
    {
        let mut regs = state.registered_tools.write().await;
        regs.retain(|_, owner| *owner != conn_id);
    }
    result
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
                Ok(graph_id) => Reply {
                    id: req.id,
                    kind: ReplyKind::GraphAccepted { graph_id },
                },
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
