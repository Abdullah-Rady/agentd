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
        let (_tx, rx) = tokio::sync::mpsc::channel::<String>(8);
        self.run_turn_interruptible(String::new(), system, task_prompt, resolve_external, rx)
            .await
    }

    /// Like `run_turn`, but `session_id` feeds the tool context and incoming
    /// `SendMessage` soft interrupts are folded in between provider calls.
    /// Interrupts are drained non-blocking between provider calls and before a
    /// final Text is returned; if any arrived, they are appended as User
    /// messages and the provider is asked again.
    pub async fn run_turn_interruptible(
        &self,
        session_id: String,
        system: String,
        task_prompt: String,
        resolve_external: &mut (dyn FnMut(&ToolCall) -> BoxFuture<'static, Option<String>> + Send),
        mut interrupts: tokio::sync::mpsc::Receiver<String>,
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
                ProviderOutcome::Text(t) => {
                    if drain_interrupts(&mut interrupts, &mut messages).await {
                        continue;
                    }
                    return Ok(t);
                }
                ProviderOutcome::Error(msg) => return Err(anyhow!("{msg}")),
                ProviderOutcome::ToolCall(calls) => {
                    for call in calls {
                        let output = if let Some(out) = resolve_external(&call).await {
                            out
                        } else if let Some(tool) = self.tools.get(&call.name).await {
                            let ctx = ToolContext {
                                session_id: session_id.clone(),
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
                    drain_interrupts(&mut interrupts, &mut messages).await;
                }
            }
        }
    }
}

/// Fold queued `SendMessage` soft interrupts into the turn as User messages.
/// Returns true when at least one interrupt was consumed, so the caller can
/// re-run the provider with the interrupt in context. Non-blocking: a turn
/// never stalls on the interrupt channel.
async fn drain_interrupts(
    interrupts: &mut tokio::sync::mpsc::Receiver<String>,
    messages: &mut Vec<Message>,
) -> bool {
    let mut received = false;
    while let Ok(text) = interrupts.try_recv() {
        received = true;
        messages.push(Message::new(
            MessageRole::User,
            format!("[interrupt from user/app] {text}"),
        ));
    }
    received
}
