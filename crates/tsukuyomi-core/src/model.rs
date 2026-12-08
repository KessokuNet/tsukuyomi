//! The model: one prepared request in, one assistant turn out.
//!
//! Deliberately thinner than anything provider-shaped. The loop prepares the request with
//! rig's own [`prepare_request`](rig_agent::run::prepare::prepare_request), so a `Model`
//! never builds a prompt, a tool list or a policy: it transports a request and hands back
//! what the provider said. That is what lets the whole loop be tested offline — the stub
//! in `crates/tsukuyomi` is a match on the request's history — and what keeps provider
//! choice (and its credentials) out of the loop.

use async_trait::async_trait;
use rig_core::completion::message::UserContent;
use rig_core::completion::{AssistantContent, CompletionRequest, Usage};
use rig_core::message::{AssistantMessage, ToolName};

use crate::error::{Error, Result};

/// One assistant turn, as a provider returned it.
#[derive(Debug, Clone)]
pub struct ModelReply {
    /// The turn's origin and stop reason, without its content.
    pub head: AssistantMessage,
    /// What the model said and called, in provider order.
    pub content: Vec<AssistantContent>,
    /// The tokens this call reported.
    pub usage: Usage,
    /// The provider's own response payload, kept for accounting and debugging (rig
    /// stores it per call, and it is what makes a run's state grow).
    pub raw: serde_json::Value,
}

impl ModelReply {
    /// A turn that only speaks.
    pub fn text(text: impl Into<String>) -> Self {
        let content = vec![AssistantContent::text(text)];
        Self {
            head: AssistantMessage::new(content.clone()),
            content,
            usage: Usage::default(),
            raw: serde_json::Value::Null,
        }
    }

    /// A turn that calls one tool.
    pub fn tool_call(
        id: impl Into<String>,
        name: &str,
        arguments: serde_json::Value,
    ) -> Result<Self> {
        let name = ToolName::new(name).map_err(|_| Error::ToolName {
            tool: String::new(),
            reason: "a tool name may not be empty".to_string(),
        })?;
        let content = vec![AssistantContent::tool_call(id, name, arguments)];
        Ok(Self {
            head: AssistantMessage::new(content.clone()),
            content,
            usage: Usage::default(),
            raw: serde_json::Value::Null,
        })
    }

    /// A turn that calls several tools, in order, each `(id, name, arguments)`.
    pub fn tool_calls(calls: Vec<(&str, &str, serde_json::Value)>) -> Result<Self> {
        let mut content = Vec::with_capacity(calls.len());
        for (id, name, arguments) in calls {
            let tool_name = ToolName::new(name).map_err(|_| Error::ToolName {
                tool: name.to_string(),
                reason: "a tool name may not be empty".to_string(),
            })?;
            content.push(AssistantContent::tool_call(id, tool_name, arguments));
        }
        Ok(Self {
            head: AssistantMessage::new(content.clone()),
            content,
            usage: Usage::default(),
            raw: serde_json::Value::Null,
        })
    }

    /// The same turn with the tokens it costs.
    pub fn with_usage(mut self, usage: Usage) -> Self {
        self.usage = usage;
        self
    }
}

/// The way to a model.
#[async_trait]
pub trait Model: Send + Sync {
    /// Answer one prepared request.
    async fn complete(&self, request: CompletionRequest) -> Result<ModelReply>;
}

/// Whether `request` already carries a tool result, i.e. the model is being asked for a
/// turn *after* tools ran. Test stubs key on this to stay deterministic.
pub fn has_tool_result(request: &CompletionRequest) -> bool {
    request.chat_history.iter().any(|message| {
        matches!(
            message.as_ref(),
            rig_core::completion::Message::User { content }
                if content
                    .iter()
                    .any(|part| matches!(part, UserContent::ToolResult(_)))
        )
    })
}
