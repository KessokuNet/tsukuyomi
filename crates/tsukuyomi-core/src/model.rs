//! The model: one prepared request in, one assistant turn out — and, when someone is
//! watching, the turn's fragments as the provider produces them.
//!
//! Deliberately thinner than anything provider-shaped. The loop prepares the request with
//! rig's own [`prepare_request`](rig_agent::run::prepare::prepare_request), so a `Model`
//! never builds a prompt, a tool list or a policy: it transports a request and hands back
//! what the provider said. That is what lets the whole loop be tested offline — the stub
//! in `crates/tsukuyomi` is a match on the request's history — and what keeps provider
//! choice (and its credentials) out of the loop.
//!
//! # Streaming
//!
//! [`Model::stream`] is the same call with a sink for [`Delta`]s: text, reasoning and
//! tool-argument fragments leave as the provider writes them, and the call still returns the
//! whole [`ModelReply`], which is the only thing the loop settles. A delta is never read back:
//! the turn that is saved is the reply, so a fragment a sink drops or a client never sees
//! cannot change what the store holds. A model that cannot stream keeps the default, which
//! answers with [`Model::complete`] and hands its content to the sink as one fragment per
//! part — what that model produced, at the moment it produced it.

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

/// One fragment of a model's reply, in the order the provider produced it.
///
/// `part` is the fragment's position in the reply's content, so the fragments of one tool
/// call share it and two calls of one reply never do.
#[derive(Debug, Clone, PartialEq)]
pub enum Delta {
    /// Answer text grew.
    Text(String),
    /// Reasoning grew.
    Reasoning(String),
    /// A tool call opened under `name`. Nothing has run: this is the model writing.
    ToolCall {
        /// The call's position in the reply.
        part: usize,
        /// The tool it names.
        name: String,
    },
    /// A tool call's argument JSON grew by `json`, a fragment that need not parse alone.
    Arguments {
        /// The call's position in the reply.
        part: usize,
        /// The fragment.
        json: String,
    },
    /// A tool call was written in full: its identity and its arguments as the reply holds
    /// them. Still not a call that has run.
    ToolCalled {
        /// The call's position in the reply.
        part: usize,
        /// The call's id, as the reply and the tool result carry it.
        id: String,
        /// The tool it names.
        name: String,
        /// The arguments, as the model sent them.
        arguments: String,
    },
}

impl Delta {
    /// The fragments of `content` arriving whole: one per text or reasoning part, and the
    /// three of a tool call (opened, its arguments, written).
    pub fn whole(content: &[AssistantContent]) -> Vec<Self> {
        let mut deltas = Vec::new();
        for (part, content) in content.iter().enumerate() {
            match content {
                AssistantContent::Text(text) if !text.text.is_empty() => {
                    deltas.push(Self::Text(text.text.clone()));
                }
                AssistantContent::Reasoning(reasoning) if !reasoning.text.is_empty() => {
                    deltas.push(Self::Reasoning(reasoning.text.clone()));
                }
                AssistantContent::ToolCall(call) => {
                    let name = call.function.name.to_string();
                    let arguments = call.function.raw_arguments();
                    deltas.push(Self::ToolCall {
                        part,
                        name: name.clone(),
                    });
                    deltas.push(Self::Arguments {
                        part,
                        json: arguments.clone(),
                    });
                    deltas.push(Self::ToolCalled {
                        part,
                        id: call.id.to_string(),
                        name,
                        arguments,
                    });
                }
                _ => {}
            }
        }
        deltas
    }
}

/// Where a streamed call's fragments go. `Sync` because the call holds it across awaits.
pub type Sink<'a> = &'a (dyn Fn(Delta) + Send + Sync);

/// The way to a model.
#[async_trait]
pub trait Model: Send + Sync {
    /// Answer one prepared request.
    async fn complete(&self, request: CompletionRequest) -> Result<ModelReply>;

    /// Answer one prepared request, handing each fragment to `deltas` as it is produced.
    ///
    /// The reply is the same one [`Model::complete`] would return; the fragments are a view
    /// of it, never a second source. The default streams nothing a provider did not give
    /// it: it completes, then hands over the reply's parts whole.
    async fn stream(&self, request: CompletionRequest, deltas: Sink<'_>) -> Result<ModelReply> {
        let reply = self.complete(request).await?;
        for delta in Delta::whole(&reply.content) {
            deltas(delta);
        }
        Ok(reply)
    }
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
