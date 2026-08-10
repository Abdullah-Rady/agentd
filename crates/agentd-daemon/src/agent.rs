use std::sync::Arc;

use agentd_core::{Message, MessageRole, ToolCall};
use anyhow::{Result, anyhow};

use crate::memory::MemoryStore;
use crate::provider::{Provider, ProviderOutcome, ProviderRequest};
use crate::tools::{ToolContext, ToolRegistry};

pub type BoxFuture<'a, T> = futures::future::BoxFuture<'a, T>;

pub struct Agent {
    pub provider: Arc<dyn Provider>,
    pub tools: Arc<ToolRegistry>,
    pub memory: Arc<MemoryStore>,
    pub project: String,
}

impl Agent {
    /// Run one full agent turn: provider → tools → provider … until Text.
    /// `resolve_external` handles app-registered tools (returns tool output text
    /// via an async resolver so the whole turn future stays `Send`). The
    /// resolver must return a `'static` future — eliding to `'_` would make the
    /// trait object higher-ranked (`for<'a> FnMut(&'a ToolCall) -> BoxFuture<'a>`),
    /// which closures returning `BoxFuture`s cannot satisfy.
    pub async fn run_turn(
        &self,
        system: String,
        task_prompt: String,
        resolve_external: &mut (dyn FnMut(&ToolCall) -> BoxFuture<'static, Option<String>> + Send),
    ) -> Result<String> {
        let mut messages = vec![
            Message::new(MessageRole::System, system),
            Message::new(MessageRole::User, task_prompt),
        ];
        let defs = self.tools.defs().await;
        let mut loop_guard = 0u32;
        loop {
            loop_guard += 1;
            if loop_guard > 20 {
                return Err(anyhow!("agent loop exceeded 20 iterations"));
            }
            let req = ProviderRequest {
                system: String::new(),
                messages: messages.clone(),
                tools: defs.clone(),
            };
            match self.provider.complete(&req).await? {
                ProviderOutcome::Text(t) => return Ok(t),
                ProviderOutcome::Error(msg) => return Err(anyhow!("{msg}")),
                ProviderOutcome::ToolCall(calls) => {
                    for call in calls {
                        let output = if let Some(out) = resolve_external(&call).await {
                            out
                        } else if let Some(tool) = self.tools.get(&call.name).await {
                            let ctx = ToolContext {
                                session_id: String::new(),
                                project: self.project.clone(),
                                memory: Arc::clone(&self.memory),
                            };
                            match tool.execute(call.input.clone(), &ctx).await {
                                Ok(out) => out,
                                Err(e) => format!("tool error: {e}"),
                            }
                        } else {
                            format!("unknown tool: {}", call.name)
                        };
                        messages.push(Message::new(
                            MessageRole::User,
                            format!("[tool {} returned] {}", call.name, output),
                        ));
                    }
                }
            }
        }
    }
}
