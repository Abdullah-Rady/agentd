use agentd_core::{Message, MessageRole, ToolCall, ToolDef};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use futures::stream::{self, BoxStream};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Read timeout for provider HTTP calls. An upstream that never terminates an
/// SSE stream (or just stalls) must not hang a node forever holding its slot.
const HTTP_TIMEOUT: Duration = Duration::from_secs(120);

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

/// One element of a streamed provider response.
#[derive(Debug, Clone)]
pub enum ProviderEvent {
    TextDelta(String),
    ToolCall(Vec<ToolCall>),
    Done,
}

#[async_trait]
pub trait Provider: Send + Sync {
    async fn complete(&self, req: &ProviderRequest) -> Result<ProviderOutcome>;

    /// Stream the provider's response as deltas. Default implementation wraps
    /// a single `complete()` round-trip into one delta + `Done`, so existing
    /// impls keep working without implementing streaming.
    async fn complete_stream(
        &self,
        req: &ProviderRequest,
    ) -> Result<BoxStream<'static, Result<ProviderEvent>>> {
        let outcome = self.complete(req).await?;
        let mut events = Vec::new();
        match outcome {
            ProviderOutcome::Text(t) => events.push(ProviderEvent::TextDelta(t)),
            ProviderOutcome::ToolCall(calls) => events.push(ProviderEvent::ToolCall(calls)),
            ProviderOutcome::Error(msg) => return Err(anyhow!("{msg}")),
        }
        events.push(ProviderEvent::Done);
        Ok(Box::pin(stream::iter(events.into_iter().map(Ok))))
    }

    fn name(&self) -> &str;
}

pub struct MockProvider {
    script: Mutex<VecDeque<ProviderOutcome>>,
    default: ProviderOutcome,
    stream_script: Mutex<VecDeque<ProviderEvent>>,
    hook: Arc<dyn Fn(&ProviderRequest) + Send + Sync>,
}

impl MockProvider {
    pub fn new(script: Vec<ProviderOutcome>, default: ProviderOutcome) -> Self {
        Self {
            script: Mutex::new(script.into()),
            default,
            stream_script: Mutex::new(VecDeque::new()),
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
            stream_script: Mutex::new(VecDeque::new()),
            hook: Arc::new(hook),
        }
    }
    /// Stream-aware mock. `complete_stream` replays `script` as deltas; once
    /// exhausted it falls back to `complete()` with `default` as the steady
    /// state. `complete` (non-stream) uses the same `default`, so mixed
    /// callers still work.
    pub fn with_stream(script: Vec<ProviderEvent>, default: ProviderEvent) -> Self {
        let default = match default {
            ProviderEvent::TextDelta(t) => ProviderOutcome::Text(t),
            ProviderEvent::ToolCall(calls) => ProviderOutcome::ToolCall(calls),
            ProviderEvent::Done => ProviderOutcome::Text(String::new()),
        };
        Self {
            script: Mutex::new(VecDeque::new()),
            default,
            stream_script: Mutex::new(script.into()),
            hook: Arc::new(|_| {}),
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

    async fn complete_stream(
        &self,
        req: &ProviderRequest,
    ) -> Result<BoxStream<'static, Result<ProviderEvent>>> {
        (self.hook)(req);
        {
            let mut q = self.stream_script.lock().unwrap();
            if !q.is_empty() {
                let events: Vec<ProviderEvent> = q.drain(..).collect();
                return Ok(Box::pin(stream::iter(events.into_iter().map(Ok))));
            }
        }
        // No streaming script configured (or exhausted): fall back to the
        // single-round behavior, preserving pre-streaming mock semantics.
        let outcome = self.complete(req).await?;
        let mut events = Vec::new();
        match outcome {
            ProviderOutcome::Text(t) => events.push(ProviderEvent::TextDelta(t)),
            ProviderOutcome::ToolCall(calls) => events.push(ProviderEvent::ToolCall(calls)),
            ProviderOutcome::Error(msg) => return Err(anyhow!("{msg}")),
        }
        events.push(ProviderEvent::Done);
        Ok(Box::pin(stream::iter(events.into_iter().map(Ok))))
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
            client: reqwest::Client::builder()
                .timeout(HTTP_TIMEOUT)
                .build()
                .expect("reqwest client build"),
            call_counter: std::sync::atomic::AtomicU64::new(0),
        }
    }

    fn build_body(&self, req: &ProviderRequest, stream: bool) -> serde_json::Value {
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
        if stream {
            body["stream"] = serde_json::json!(true);
        }
        if !tools.is_empty() {
            body["tools"] = serde_json::json!(tools);
        }
        body
    }

    /// Parse a buffered SSE response body into provider events. Lines prefixed
    /// `data: ` carry either `[DONE]` or a chunk whose `choices[0].delta`
    /// holds `content` (string, may be null) and/or `tool_calls` fragments.
    /// Tool-call arguments accumulate by `index` until the stream ends.
    /// Chunks with a missing/null/empty `choices` array are skipped — they are
    /// legal SSE heartbeat/keep-alive lines and must not panic the parse.
    fn parse_sse(&self, text: &str) -> Vec<ProviderEvent> {
        let mut events = Vec::new();
        let mut arg_bufs: Vec<String> = Vec::new();
        let mut name_bufs: Vec<String> = Vec::new();
        let mut id_bufs: Vec<Option<u64>> = Vec::new();
        for line in text.lines() {
            let line = line.trim_start();
            if !line.starts_with("data:") {
                continue;
            }
            let data = line[5..].trim_start();
            if data == "[DONE]" {
                break;
            }
            let Ok(v) = serde_json::from_str::<serde_json::Value>(data) else {
                continue;
            };
            let Some(choice) = v["choices"].as_array().and_then(|a| a.first()) else {
                continue;
            };
            let Some(delta) = choice.get("delta").and_then(|d| d.as_object()) else {
                continue;
            };
            if let Some(content) = delta.get("content").and_then(serde_json::Value::as_str)
                && !content.is_empty()
            {
                events.push(ProviderEvent::TextDelta(content.to_string()));
            }
            let Some(calls) = delta
                .get("tool_calls")
                .and_then(serde_json::Value::as_array)
            else {
                continue;
            };
            for call in calls {
                let index = call["index"].as_u64().unwrap_or(0) as usize;
                while arg_bufs.len() <= index {
                    arg_bufs.push(String::new());
                    name_bufs.push(String::new());
                    id_bufs.push(None);
                }
                if let Some(id) = call["id"].as_str() {
                    id_bufs[index] = id.parse::<u64>().ok();
                }
                if let Some(name) = call["function"]["name"].as_str() {
                    name_bufs[index] = name.to_string();
                }
                if let Some(args) = call["function"]["arguments"].as_str() {
                    arg_bufs[index].push_str(args);
                }
            }
        }
        let calls: Vec<ToolCall> = arg_bufs
            .iter()
            .enumerate()
            .filter(|(_, args)| !args.is_empty())
            .map(|(i, args)| ToolCall {
                id: id_bufs[i].unwrap_or_else(|| {
                    self.call_counter
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                }),
                name: name_bufs[i].clone(),
                input: serde_json::from_str(args).unwrap_or_else(|_| serde_json::json!({})),
            })
            .collect();
        if !calls.is_empty() {
            events.push(ProviderEvent::ToolCall(calls));
        }
        events.push(ProviderEvent::Done);
        events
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
        let resp = self
            .client
            .post(&url)
            .bearer_auth(&self.api_key)
            .json(&self.build_body(req, false))
            .send()
            .await?
            .error_for_status()?;
        let body = resp.text().await?;
        Ok(parse_chat_response(&body, &self.call_counter)?)
    }

    /// POST with `"stream": true` and parse the buffered SSE response into
    /// `TextDelta`/`ToolCall`/`Done` events. If the upstream ignores streaming
    /// and returns a normal JSON body, fall back to parsing it like `complete`
    /// — one delta + `Done`.
    async fn complete_stream(
        &self,
        req: &ProviderRequest,
    ) -> Result<BoxStream<'static, Result<ProviderEvent>>> {
        if self.api_key.is_empty() {
            anyhow::bail!(
                "provider api_key is not configured (set [provider] api_key in config.toml)"
            );
        }
        let url = format!("{}/chat/completions", self.base_url.trim_end_matches('/'));
        let resp = self
            .client
            .post(&url)
            .bearer_auth(&self.api_key)
            .json(&self.build_body(req, true))
            .send()
            .await?
            .error_for_status()?;
        // Distinguish SSE from a JSON body by content-type when the server
        // provides it, else by the first non-whitespace byte. A substring
        // `contains("data:")` check misroutes a JSON body that merely mentions
        // "data:" (a field value) into the SSE parser, producing an empty round
        // that trips the agent loop guard.
        let is_event_stream = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(|ct| ct.contains("text/event-stream"))
            .unwrap_or(false);
        let text = resp.text().await?;
        let trimmed = text.trim_start();
        let events = if is_event_stream || trimmed.starts_with("data:") {
            self.parse_sse(&text)
        } else {
            let mut evs = vec![match parse_chat_response(&text, &self.call_counter)? {
                ProviderOutcome::Text(t) => ProviderEvent::TextDelta(t),
                ProviderOutcome::ToolCall(calls) => ProviderEvent::ToolCall(calls),
                ProviderOutcome::Error(msg) => return Err(anyhow!("{msg}")),
            }];
            evs.push(ProviderEvent::Done);
            evs
        };
        Ok(Box::pin(stream::iter(events.into_iter().map(Ok))))
    }

    fn name(&self) -> &str {
        "openai-compatible"
    }
}

/// Parse one `choices[0]` element into a `ProviderOutcome`. Access is via
/// `.get()` so a missing/null `message` field cannot panic the parse.
fn parse_choice_value(
    choice: &serde_json::Value,
    counter: &std::sync::atomic::AtomicU64,
) -> ProviderOutcome {
    if let Some(calls) = choice.get("tool_calls").and_then(|v| v.as_array())
        && !calls.is_empty()
    {
        return ProviderOutcome::ToolCall(parse_tool_calls(choice, counter));
    }
    let text = choice
        .get("content")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    ProviderOutcome::Text(text)
}

/// Parse a non-stream chat-completions response body. `choices` missing,
/// null, non-array, or empty is an error — NOT a panic. Indexing the raw JSON
/// with `["choices"][0]` panics on any of those shapes, which killed the
/// spawned node task and leaked its slot.
fn parse_chat_response(
    body: &str,
    counter: &std::sync::atomic::AtomicU64,
) -> Result<ProviderOutcome> {
    let v: serde_json::Value = serde_json::from_str(body)?;
    let choice = v["choices"]
        .as_array()
        .and_then(|a| a.first())
        .ok_or_else(|| anyhow!("missing choices"))?;
    let message = choice
        .get("message")
        .ok_or_else(|| anyhow!("missing message"))?;
    Ok(parse_choice_value(message, counter))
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

    #[test]
    fn parse_chat_response_missing_choices_is_error_not_panic() {
        let err = parse_chat_response("{}", &std::sync::atomic::AtomicU64::new(0)).unwrap_err();
        assert!(err.to_string().contains("missing choices"));
    }

    #[test]
    fn parse_chat_response_empty_choices_is_error_not_panic() {
        let err = parse_chat_response(r#"{"choices":[]}"#, &std::sync::atomic::AtomicU64::new(0))
            .unwrap_err();
        assert!(err.to_string().contains("missing choices"));
    }

    #[test]
    fn parse_chat_response_parses_text_message() {
        let out = parse_chat_response(
            r#"{"choices":[{"message":{"content":"hi"}}]}"#,
            &std::sync::atomic::AtomicU64::new(0),
        )
        .unwrap();
        assert!(matches!(out, ProviderOutcome::Text(t) if t == "hi"));
    }

    #[test]
    fn parse_sse_skips_chunks_with_missing_or_empty_choices() {
        let p = OpenAiCompatibleProvider::new("http://x".into(), "k".into(), "m".into());
        let sse = concat!(
            "data: {}\n",
            "data: {\"choices\":[]}\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n",
            "data: [DONE]\n",
        );
        let events = p.parse_sse(sse);
        match events.as_slice() {
            [ProviderEvent::TextDelta(t), ProviderEvent::Done] => assert_eq!(t, "ok"),
            other => panic!("unexpected events: {other:?}"),
        }
    }

    #[test]
    fn parse_sse_splits_content_deltas_and_accumulates_tool_calls() {
        let p = OpenAiCompatibleProvider::new("http://x".into(), "k".into(), "m".into());
        let sse = concat!(
            "data: {\"choices\":[{\"delta\":{\"content\":\"hel\"}}]}\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"lo\"}}]}\n",
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"function\":{\"name\":\"bash\",\"arguments\":\"{\\\"cmd\\\":\\\"ls\\\"}\"}}]}}]}\n",
            "data: [DONE]\n",
        );
        let events = p.parse_sse(sse);
        match events.as_slice() {
            [
                ProviderEvent::TextDelta(a),
                ProviderEvent::TextDelta(b),
                ProviderEvent::ToolCall(calls),
                ProviderEvent::Done,
            ] => {
                assert_eq!(a, "hel");
                assert_eq!(b, "lo");
                assert_eq!(calls.len(), 1);
                assert_eq!(calls[0].name, "bash");
                assert_eq!(calls[0].input["cmd"], "ls");
            }
            other => panic!("unexpected events: {other:?}"),
        }
    }

    #[test]
    fn parse_sse_fragmented_tool_call_arguments_concatenate() {
        let p = OpenAiCompatibleProvider::new("http://x".into(), "k".into(), "m".into());
        let sse = concat!(
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"5\",\"function\":{\"name\":\"bash\",\"arguments\":\"{\\\"cmd\\\":\\\"ech\"}}]}}]}\n",
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"o hi\\\"}\"}}]}}]}\n",
            "data: [DONE]\n",
        );
        let events = p.parse_sse(sse);
        match events.as_slice() {
            [ProviderEvent::ToolCall(calls), ProviderEvent::Done] => {
                assert_eq!(calls.len(), 1);
                assert_eq!(calls[0].id, 5);
                assert_eq!(calls[0].input["cmd"], "echo hi");
            }
            other => panic!("unexpected events: {other:?}"),
        }
    }
}
