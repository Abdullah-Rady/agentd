use agentd_core::{Message, MessageRole, ToolCall, ToolDef};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone)]
pub struct ProviderRequest {
    pub system: String,
    pub messages: Vec<Message>,
    pub tools: Vec<ToolDef>,
}

#[derive(Debug, Clone)]
pub enum ProviderOutcome {
    Text(String),
    ToolCall(Vec<ToolCall>),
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
    hook: Arc<dyn Fn(&ProviderRequest) + Send + Sync>,
}

impl MockProvider {
    pub fn new(script: Vec<ProviderOutcome>, default: ProviderOutcome) -> Self {
        Self {
            script: Mutex::new(script.into()),
            default,
            hook: Arc::new(|_| {}),
        }
    }
    /// Same as `new`, but observes every request the provider receives.
    /// `hook` is called before the script is consumed.
    pub fn with_hook(
        script: Vec<ProviderOutcome>,
        default: ProviderOutcome,
        hook: impl Fn(&ProviderRequest) + Send + Sync + 'static,
    ) -> Self {
        Self {
            script: Mutex::new(script.into()),
            default,
            hook: Arc::new(hook),
        }
    }
}

#[async_trait]
impl Provider for MockProvider {
    async fn complete(&self, req: &ProviderRequest) -> Result<ProviderOutcome> {
        (self.hook)(req);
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
    /// Fallback ids for tool_calls whose `id` field is absent or non-numeric.
    call_counter: std::sync::atomic::AtomicU64,
}

impl OpenAiCompatibleProvider {
    pub fn new(base_url: String, api_key: String, model: String) -> Self {
        Self {
            base_url,
            api_key,
            model,
            client: reqwest::Client::new(),
            call_counter: std::sync::atomic::AtomicU64::new(0),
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
            && !calls.is_empty()
        {
            return Ok(ProviderOutcome::ToolCall(parse_tool_calls(
                &choice,
                &self.call_counter,
            )));
        }
        let text = choice["content"].as_str().unwrap_or("").to_string();
        Ok(ProviderOutcome::Text(text))
    }
    fn name(&self) -> &str {
        "openai-compatible"
    }
}

/// Parse `message.tool_calls` from an OpenAI-compatible response. Every call's
/// `id` is preserved when it parses as a number; otherwise (e.g. `call_abc123`)
/// the shared counter supplies a fallback id so call_id correlation still works.
fn parse_tool_calls(
    choice: &serde_json::Value,
    counter: &std::sync::atomic::AtomicU64,
) -> Vec<ToolCall> {
    choice["tool_calls"]
        .as_array()
        .map(|calls| {
            calls
                .iter()
                .map(|call| {
                    let id = call["id"]
                        .as_str()
                        .and_then(|s| s.parse::<u64>().ok())
                        .unwrap_or_else(|| {
                            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                        });
                    let name = call["function"]["name"].as_str().unwrap_or("").to_string();
                    let input = call["function"]["arguments"]
                        .as_str()
                        .and_then(|a| serde_json::from_str(a).ok())
                        .unwrap_or_else(|| serde_json::json!({}));
                    ToolCall { id, name, input }
                })
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_multiple_tool_calls_and_preserves_ids() {
        let choice = serde_json::json!({
            "tool_calls": [
                { "id": "7", "function": { "name": "a", "arguments": "{\"x\":1}" } },
                { "id": "8", "function": { "name": "b", "arguments": "not-json" } },
            ]
        });
        let calls = parse_tool_calls(&choice, &std::sync::atomic::AtomicU64::new(0));
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].id, 7);
        assert_eq!(calls[0].name, "a");
        assert_eq!(calls[0].input["x"], 1);
        assert_eq!(calls[1].id, 8);
        assert_eq!(calls[1].name, "b");
        assert_eq!(calls[1].input, serde_json::json!({}));
    }

    #[test]
    fn non_numeric_ids_fall_back_to_counter() {
        let choice = serde_json::json!({
            "tool_calls": [
                { "id": "call_abc", "function": { "name": "a", "arguments": "{}" } },
                { "function": { "name": "b", "arguments": "{}" } },
            ]
        });
        let counter = std::sync::atomic::AtomicU64::new(10);
        let calls = parse_tool_calls(&choice, &counter);
        assert_eq!(calls[0].id, 10);
        assert_eq!(calls[1].id, 11);
    }

    #[test]
    fn no_tool_calls_is_empty() {
        let calls = parse_tool_calls(
            &serde_json::json!({"content": "hi"}),
            &std::sync::atomic::AtomicU64::new(0),
        );
        assert!(calls.is_empty());
    }
}
