use agentd_protocol::Event;
use anyhow::Result;
use std::collections::HashMap;
use tokio::sync::{RwLock, mpsc, oneshot};

pub struct ToolCallbackRegistry {
    pending: RwLock<HashMap<u64, oneshot::Sender<String>>>,
    conn_events: RwLock<HashMap<u64, mpsc::Sender<Event>>>,
    next_id: std::sync::atomic::AtomicU64,
}

impl Default for ToolCallbackRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ToolCallbackRegistry {
    pub fn new() -> Self {
        Self {
            pending: RwLock::new(HashMap::new()),
            conn_events: RwLock::new(HashMap::new()),
            next_id: Default::default(),
        }
    }
    pub fn next_call_id(&self) -> u64 {
        self.next_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }
    pub async fn register_conn(&self, conn_id: u64, tx: mpsc::Sender<Event>) {
        self.conn_events.write().await.insert(conn_id, tx);
    }
    pub async fn deregister_conn(&self, conn_id: u64) {
        self.conn_events.write().await.remove(&conn_id);
    }
    pub async fn insert_pending(&self, call_id: u64, tx: oneshot::Sender<String>) {
        self.pending.write().await.insert(call_id, tx);
    }
    pub async fn request_tool(
        &self,
        conn_id: u64,
        call_id: u64,
        tool: String,
        input: serde_json::Value,
    ) -> Result<()> {
        let tx = self
            .conn_events
            .read()
            .await
            .get(&conn_id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("connection gone"))?;
        tx.send(Event::ToolCallRequest {
            call_id,
            tool,
            input,
        })
        .await?;
        Ok(())
    }
    pub async fn complete(&self, call_id: u64, output: String) -> bool {
        if let Some(tx) = self.pending.write().await.remove(&call_id) {
            tx.send(output).is_ok()
        } else {
            false
        }
    }
    /// Clone of a connection's event-channel sender, if it is still registered.
    pub async fn conn_event_channel(&self, conn_id: u64) -> Option<mpsc::Sender<Event>> {
        self.conn_events.read().await.get(&conn_id).cloned()
    }
}
