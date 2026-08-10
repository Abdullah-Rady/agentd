use agentd_core::{Message, ToolCall, ToolDef};
use anyhow::Result;
use async_trait::async_trait;
use std::collections::VecDeque;
use std::sync::Mutex;

#[derive(Debug, Clone)]
pub struct ProviderRequest {
    pub system: String,
    pub messages: Vec<Message>,
    pub tools: Vec<ToolDef>,
}

#[derive(Debug, Clone)]
pub enum ProviderOutcome {
    Text(String),
    ToolCall(ToolCall),
}

#[async_trait]
pub trait Provider: Send + Sync {
    async fn complete(&self, req: &ProviderRequest) -> Result<ProviderOutcome>;
    fn name(&self) -> &str;
}

pub struct MockProvider {
    script: Mutex<VecDeque<ProviderOutcome>>,
    default: ProviderOutcome,
}

impl MockProvider {
    pub fn new(script: Vec<ProviderOutcome>, default: ProviderOutcome) -> Self {
        Self {
            script: Mutex::new(script.into()),
            default,
        }
    }
}

#[async_trait]
impl Provider for MockProvider {
    async fn complete(&self, _req: &ProviderRequest) -> Result<ProviderOutcome> {
        let mut q = self.script.lock().unwrap();
        Ok(q.pop_front().unwrap_or_else(|| self.default.clone()))
    }
    fn name(&self) -> &str {
        "mock"
    }
}
