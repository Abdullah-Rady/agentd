use agentd_protocol::Event;
use anyhow::Result;
use std::collections::{HashMap, HashSet};
use tokio::sync::{RwLock, mpsc, oneshot};

pub struct ToolCallbackRegistry {
    /// call_id -> (owner conn_id, tx)
    pending: RwLock<HashMap<u64, (u64, oneshot::Sender<String>)>>,
    /// conn_id -> call_ids that conn still owes a reply for
    pending_conns: RwLock<HashMap<u64, HashSet<u64>>>,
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
            pending_conns: RwLock::new(HashMap::new()),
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
    /// Drop a connection and every pending tool-call oneshot it owns. The
    /// awaiting agent's receiver resolves with `Err` instead of hanging
    /// forever (leaking its in_flight slot / session quota).
    pub async fn deregister_conn(&self, conn_id: u64) {
        self.conn_events.write().await.remove(&conn_id);
        let call_ids = self.pending_conns.write().await.remove(&conn_id);
        if let Some(call_ids) = call_ids {
            let mut pending = self.pending.write().await;
            for call_id in call_ids {
                pending.remove(&call_id);
            }
        }
    }
    pub async fn insert_pending(&self, conn_id: u64, call_id: u64, tx: oneshot::Sender<String>) {
        self.pending.write().await.insert(call_id, (conn_id, tx));
        self.pending_conns
            .write()
            .await
            .entry(conn_id)
            .or_default()
            .insert(call_id);
    }
    /// Remove a pending entry without resolving it. Used when the owner conn is
    /// already gone so `request_tool` fails, so the map does not leak the entry.
    pub async fn remove_pending(&self, call_id: u64) {
        let Some((conn_id, _)) = self.pending.write().await.remove(&call_id) else {
            return;
        };
        let mut pending_conns = self.pending_conns.write().await;
        if let Some(call_ids) = pending_conns.get_mut(&conn_id) {
            call_ids.remove(&call_id);
            if call_ids.is_empty() {
                pending_conns.remove(&conn_id);
            }
        }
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
        let Some((conn_id, tx)) = self.pending.write().await.remove(&call_id) else {
            return false;
        };
        {
            let mut pending_conns = self.pending_conns.write().await;
            if let Some(call_ids) = pending_conns.get_mut(&conn_id) {
                call_ids.remove(&call_id);
                if call_ids.is_empty() {
                    pending_conns.remove(&conn_id);
                }
            }
        }
        tx.send(output).is_ok()
    }
    /// Clone of a connection's event-channel sender, if it is still registered.
    pub async fn conn_event_channel(&self, conn_id: u64) -> Option<mpsc::Sender<Event>> {
        self.conn_events.read().await.get(&conn_id).cloned()
    }
    /// Send an event to one connection's channel, if it is still registered.
    pub async fn route_event_to_conn(&self, conn_id: u64, ev: Event) -> Result<()> {
        let tx = self
            .conn_events
            .read()
            .await
            .get(&conn_id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("connection gone"))?;
        tx.send(ev).await?;
        Ok(())
    }
    /// Send an event to every registered connection. Used for events the
    /// daemon cannot attribute to a single owner conn (e.g. memory injection
    /// during a graph run).
    pub async fn broadcast_event(&self, ev: Event) {
        let conns = self.conn_events.read().await;
        for tx in conns.values() {
            let _ = tx.send(ev.clone()).await;
        }
    }
}
