use crate::memory::MemoryStore;
use agentd_core::ToolDef;
use anyhow::Result;
use async_trait::async_trait;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::RwLock;

pub struct ToolContext {
    pub session_id: String,
    pub project: String,
    pub memory: Arc<MemoryStore>,
}

#[async_trait]
pub trait Tool: Send + Sync {
    fn def(&self) -> ToolDef;
    async fn execute(&self, input: Value, ctx: &ToolContext) -> Result<String>;
}

pub struct ToolRegistry {
    tools: RwLock<Vec<Arc<dyn Tool>>>,
}

impl Default for ToolRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ToolRegistry {
    pub fn new() -> Self {
        Self {
            tools: RwLock::new(Vec::new()),
        }
    }
    pub async fn register(&self, tool: Arc<dyn Tool>) {
        self.tools.write().await.push(tool);
    }
    pub async fn get(&self, name: &str) -> Option<Arc<dyn Tool>> {
        self.tools
            .read()
            .await
            .iter()
            .find(|t| t.def().name == name)
            .cloned()
    }
    pub async fn defs(&self) -> Vec<ToolDef> {
        self.tools.read().await.iter().map(|t| t.def()).collect()
    }
}

// ---- built-ins ----

#[derive(Default)]
pub struct BashTool;
#[async_trait]
impl Tool for BashTool {
    fn def(&self) -> ToolDef {
        ToolDef::new(
            "bash",
            "Run a shell command",
            json!({"type":"object","properties":{"cmd":{"type":"string"}},"required":["cmd"]}),
        )
    }
    async fn execute(&self, input: Value, _ctx: &ToolContext) -> Result<String> {
        let cmd = input["cmd"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("cmd required"))?;
        let out = tokio::process::Command::new("sh")
            .arg("-c")
            .arg(cmd)
            .output()
            .await?;
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    }
}

#[derive(Default)]
pub struct ReadFileTool;
#[async_trait]
impl Tool for ReadFileTool {
    fn def(&self) -> ToolDef {
        ToolDef::new(
            "read_file",
            "Read a file from disk",
            json!({"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}),
        )
    }
    async fn execute(&self, input: Value, _ctx: &ToolContext) -> Result<String> {
        let path = input["path"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("path required"))?;
        Ok(std::fs::read_to_string(path)?)
    }
}

#[derive(Default)]
pub struct WriteFileTool;
#[async_trait]
impl Tool for WriteFileTool {
    fn def(&self) -> ToolDef {
        ToolDef::new(
            "write_file",
            "Write a file to disk",
            json!({"type":"object","properties":{"path":{"type":"string"},"content":{"type":"string"}},"required":["path","content"]}),
        )
    }
    async fn execute(&self, input: Value, _ctx: &ToolContext) -> Result<String> {
        let path = input["path"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("path required"))?;
        let content = input["content"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("content required"))?;
        std::fs::write(path, content)?;
        Ok(format!("wrote {}", path))
    }
}

pub struct HttpGetTool {
    client: reqwest::Client,
}
impl Default for HttpGetTool {
    fn default() -> Self {
        Self {
            client: reqwest::Client::new(),
        }
    }
}
#[async_trait]
impl Tool for HttpGetTool {
    fn def(&self) -> ToolDef {
        ToolDef::new(
            "http_get",
            "Fetch a URL",
            json!({"type":"object","properties":{"url":{"type":"string"}},"required":["url"]}),
        )
    }
    async fn execute(&self, input: Value, _ctx: &ToolContext) -> Result<String> {
        let url = input["url"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("url required"))?;
        Ok(self.client.get(url).send().await?.text().await?)
    }
}

pub struct MemoryStoreTool {
    memory: Arc<MemoryStore>,
}
impl MemoryStoreTool {
    pub fn new(memory: Arc<MemoryStore>) -> Self {
        Self { memory }
    }
}
#[async_trait]
impl Tool for MemoryStoreTool {
    fn def(&self) -> ToolDef {
        ToolDef::new(
            "memory_store",
            "Save a fact to long-term memory",
            json!({"type":"object","properties":{"content":{"type":"string"},"tags":{"type":"array","items":{"type":"string"}}},"required":["content"]}),
        )
    }
    async fn execute(&self, input: Value, _ctx: &ToolContext) -> Result<String> {
        let content = input["content"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("content required"))?;
        let tags = input["tags"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|t| t.as_str().map(String::from))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let entry = agentd_core::MemoryEntry::new(
            content.to_string(),
            agentd_core::MemoryKind::Learned,
            agentd_core::MemoryScope::Global,
            tags,
        );
        let id = self.memory.store(entry).await?;
        Ok(format!("saved memory {id}"))
    }
}

pub struct MemoryQueryTool {
    memory: Arc<MemoryStore>,
    embedder: Arc<dyn crate::embedding::EmbeddingBackend>,
}
impl MemoryQueryTool {
    pub fn new(
        memory: Arc<MemoryStore>,
        embedder: Arc<dyn crate::embedding::EmbeddingBackend>,
    ) -> Self {
        Self { memory, embedder }
    }
}
#[async_trait]
impl Tool for MemoryQueryTool {
    fn def(&self) -> ToolDef {
        ToolDef::new(
            "memory_query",
            "Search long-term memory",
            json!({"type":"object","properties":{"query":{"type":"string"}},"required":["query"]}),
        )
    }
    async fn execute(&self, input: Value, ctx: &ToolContext) -> Result<String> {
        let query = input["query"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("query required"))?;
        let hits = self
            .memory
            .query(&*self.embedder, &ctx.project, query, 5)
            .await?;
        let s = hits
            .iter()
            .map(|e| format!("[{}] {}", e.kind_short(), e.content))
            .collect::<Vec<_>>()
            .join("\n");
        Ok(if s.is_empty() {
            "(no memory found)".into()
        } else {
            s
        })
    }
}
