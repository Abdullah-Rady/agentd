use agentd_transport::{ClientStream, Endpoint};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};

use agentd_protocol::{
    Event, Reply, ReplyKind, Request, RequestKind, decode_event, decode_reply, encode_request,
};
use anyhow::{Result, anyhow};

pub struct AgentdClient {
    stream: Mutex<ClientStream>,
    next_id: AtomicU64,
    pending: Arc<Mutex<HashMap<u64, mpsc::Sender<Reply>>>>,
    events: Option<mpsc::Receiver<Event>>,
}

impl AgentdClient {
    /// Connect to a daemon at an explicit endpoint (TCP addr, UDS path, or
    /// Windows pipe path).
    pub fn connect(endpoint: &Endpoint) -> Result<Self> {
        let stream = ClientStream::connect(endpoint)?;
        let reader = stream.try_clone()?;
        let pending: Arc<Mutex<HashMap<u64, mpsc::Sender<Reply>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let (event_tx, event_rx) = mpsc::channel();
        let pending_for_thread = Arc::clone(&pending);
        std::thread::spawn(move || {
            let mut lines = BufReader::new(reader).lines();
            while let Some(Ok(line)) = lines.next() {
                if let Ok(r) = decode_reply(&line) {
                    if let Some(tx) = pending_for_thread.lock().unwrap().remove(&r.id) {
                        let _ = tx.send(r);
                    }
                } else if let Ok(ev) = decode_event(&line) {
                    let _ = event_tx.send(ev);
                }
            }
        });
        Ok(Self {
            stream: Mutex::new(stream),
            next_id: AtomicU64::new(1),
            pending,
            events: Some(event_rx),
        })
    }

    /// Connect to the platform-default daemon for the data dir, resolving the
    /// endpoint from the discovery file written by `agentd` at startup. This is
    /// the one-liner for apps that just want "talk to the local daemon".
    pub fn connect_default() -> Result<Self> {
        let dir = agentd_transport::data_dir();
        let endpoint = agentd_transport::load_endpoint(&dir)?;
        Self::connect(&endpoint)
    }

    pub fn request(&self, kind: RequestKind) -> Result<ReplyKind> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel();
        self.pending.lock().unwrap().insert(id, tx);
        let req = Request { id, kind };
        let line = encode_request(&req)?;
        let mut stream = self.stream.lock().unwrap();
        stream.write_all(line.as_bytes())?;
        stream.flush()?;
        drop(stream);
        let reply = rx
            .recv_timeout(std::time::Duration::from_secs(120))
            .map_err(|_| anyhow!("timed out waiting for reply {id}"))?;
        Ok(reply.kind)
    }

    pub fn events(&mut self) -> mpsc::Receiver<Event> {
        self.events.take().expect("events already taken")
    }
}
