use agentd_core::{Message, MessageRole, ToolCall, ToolDef};
use anyhow::{Result, anyhow};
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
    /// Simulated provider failure; `complete` returns it as an `Err`.
    Error(String),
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
        match q.pop_front().unwrap_or_else(|| self.default.clone()) {
            ProviderOutcome::Error(msg) => Err(anyhow!("{msg}")),
            other => Ok(other),
        }
    }
    fn name(&self) -> &str {
        "mock"
    }
}

pub struct OpenAiCompatibleProvider {
    base_url: String,
    api_key: String,
    model: String,
    client: reqwest::Client,
}

impl OpenAiCompatibleProvider {
    pub fn new(base_url: String, api_key: String, model: String) -> Self {
        Self {
            base_url,
            api_key,
            model,
            client: reqwest::Client::new(),
        }
    }
}

#[async_trait]
impl Provider for OpenAiCompatibleProvider {
    async fn complete(&self, req: &ProviderRequest) -> Result<ProviderOutcome> {
        if self.api_key.is_empty() {
            anyhow::bail!(
                "provider api_key is not configured (set [provider] api_key in config.toml)"
            );
        }
        let url = format!("{}/chat/completions", self.base_url.trim_end_matches('/'));
        let tools: Vec<serde_json::Value> = req.tools.iter().map(|t| serde_json::json!({
            "type": "function",
            "function": { "name": t.name, "description": t.description, "parameters": t.params_schema },
        })).collect();
        let messages: Vec<serde_json::Value> = req
            .messages
            .iter()
            .map(|m| {
                serde_json::json!({
                    "role": match m.role {
                        MessageRole::System => "system",
                        MessageRole::User => "user",
                        MessageRole::Assistant => "assistant",
                        MessageRole::Tool => "tool",
                    },
                    "content": m.content,
                })
            })
            .collect();
        let mut body = serde_json::json!({ "model": self.model, "messages": messages });
        if !tools.is_empty() {
            body["tools"] = serde_json::json!(tools);
        }
        let resp = self
            .client
            .post(&url)
            .bearer_auth(&self.api_key)
            .json(&body)
            .send()
            .await?
            .error_for_status()?
            .json::<serde_json::Value>()
            .await?;
        let choice = resp["choices"][0]["message"].clone();
        if let Some(calls) = choice["tool_calls"].as_array()
            && let Some(call) = calls.first()
        {
            let name = call["function"]["name"].as_str().unwrap_or("").to_string();
            let input = call["function"]["arguments"]
                .as_str()
                .and_then(|a| serde_json::from_str(a).ok())
                .unwrap_or_else(|| serde_json::json!({}));
            return Ok(ProviderOutcome::ToolCall(agentd_core::ToolCall {
                id: 0,
                name,
                input,
            }));
        }
        let text = choice["content"].as_str().unwrap_or("").to_string();
        Ok(ProviderOutcome::Text(text))
    }
    fn name(&self) -> &str {
        "openai-compatible"
    }
}
