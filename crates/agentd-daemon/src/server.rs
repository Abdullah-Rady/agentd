use crate::config::Config;
use crate::state::DaemonState;
use agentd_protocol::{Reply, ReplyKind, Request, RequestKind, decode_request, encode_reply};
use anyhow::Result;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

pub struct Daemon {
    listener: TcpListener,
    state: Arc<tokio::sync::RwLock<DaemonState>>,
}

impl Daemon {
    pub async fn bind(addr: &str) -> Result<Self> {
        let listener = TcpListener::bind(addr).await?;
        Ok(Self {
            listener,
            state: DaemonState::shared(Arc::new(Config::default())),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.listener.local_addr().unwrap()
    }

    pub async fn run(self) -> Result<()> {
        loop {
            let (stream, _) = self.listener.accept().await?;
            let state = Arc::clone(&self.state);
            tokio::spawn(async move {
                if let Err(e) = handle_conn(stream, state).await {
                    eprintln!("conn error: {e}");
                }
            });
        }
    }
}

async fn handle_conn(
    mut stream: TcpStream,
    state: Arc<tokio::sync::RwLock<DaemonState>>,
) -> Result<()> {
    let (reader, mut writer) = stream.split();
    let mut lines = BufReader::new(reader).lines();
    while let Some(line) = lines.next_line().await? {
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
        let reply = handle_request(request, &state).await;
        writer.write_all(encode_reply(&reply)?.as_bytes()).await?;
    }
    Ok(())
}

async fn handle_request(req: Request, _state: &Arc<tokio::sync::RwLock<DaemonState>>) -> Reply {
    match req.kind {
        RequestKind::Ping => Reply {
            id: req.id,
            kind: ReplyKind::Pong,
        },
        _ => Reply {
            id: req.id,
            kind: ReplyKind::Err {
                code: agentd_protocol::ErrorCode::Unsupported,
                message: "not implemented yet".into(),
            },
        },
    }
}
