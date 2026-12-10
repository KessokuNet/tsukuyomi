//! Every transport is an A2A session: a [`Wire`] is one, and the hub is behind all of them.
//!
//! A2A's `contextId` is the channel. A Discord channel, a Slack channel, a web page, an API
//! caller's session and the terminal are each a context, each context is one task in the
//! [`Hub`](crate::channels::Hub), and that task's turns run one at a time while every other context runs beside
//! it. What differs between the surfaces is only how a message reaches the A2A boundary:
//!
//! * a **chat platform** (the terminal, Discord; Slack and the web page next) holds a
//!   [`Wire`] in process and calls it as the [`RequestHandler`] it is: it builds a
//!   `SendMessageRequest`, the wire answers with a `Message`, and the platform renders it;
//! * a **remote agent** reaches the same trait over HTTP, through the SDK's own JSON-RPC and
//!   REST bindings ([`crate::platforms::a2a`]), which own the wire format so this module
//!   never parses it.
//!
//! Each platform gets its own wire, named after it (see [`crate::platforms`]).
//!
//! # A wire is a namespace
//!
//! A wire's contexts live under its name: `contextId: "kaguya"` on the `terminal` wire is the
//! conversation `terminal:kaguya`, and `contextId: "discord:#1"` on the HTTP wire is
//! `a2a:discord:#1` — not the Discord channel. A caller names a context only inside its own
//! wire, so a remote agent cannot speak into a chat by guessing its key. Crossing contexts is
//! reading another one, which is a tool's job, never a key two wires share.
//!
//! # A message is not a task
//!
//! `docs/a2a-native.md` decided it and this is where it holds: a `message/send` is one turn
//! and is answered with a `Message`, never a `Task`. That is why this is a [`RequestHandler`]
//! of its own and not the SDK's `DefaultRequestHandler`, which writes a `submitted` task for
//! every send before its executor runs — a task row per chat message that never leaves
//! `submitted`, the exact shape the design rejects. Tasks are children, and children are not
//! built yet: until they are, the task methods say there is no such task, push notifications
//! are refused, and the card says so.
//!
//! The reply is the turn's [`Answer`]. A batch is one turn, so two sends that waited
//! together resolve with the same `Message` and the same `messageId` — a messenger that
//! renders answers keyed by that id shows the turn once. A send whose `messageId` the context
//! already answered gets that answer again, and no turn: the platform's id is the dedupe key.

use std::sync::Arc;

use a2a::{
    A2AError, AgentCard, CancelTaskRequest, DeleteTaskPushNotificationConfigRequest,
    GetExtendedAgentCardRequest, GetTaskPushNotificationConfigRequest, GetTaskRequest,
    ListTaskPushNotificationConfigsRequest, ListTaskPushNotificationConfigsResponse,
    ListTasksRequest, ListTasksResponse, Message, Part, PartContent, Role, SendMessageRequest,
    SendMessageResponse, StreamResponse, SubscribeToTaskRequest, Task, TaskPushNotificationConfig,
};
use a2a_server::{RequestHandler, ServiceParams};
use async_trait::async_trait;
use futures::stream::{self, BoxStream};

use crate::channels::{Answer, Arrival, ContextId, Inbox};

/// The metadata key a trusted wire reads the sender from: `{"from": "discord:@2545…"}`.
///
/// A2A's `Message` has no sender, and on an open wire a field the caller writes is not an
/// identity, so only a wire the process built for its own messenger reads it.
pub const FROM: &str = "from";

/// The longest `contextId` a wire takes, in bytes: a key, not a document.
const LONGEST_CONTEXT: usize = 512;

/// One transport's A2A session: its namespace, and the hub every wire shares.
pub struct Wire {
    hub: Arc<dyn Inbox>,
    namespace: Arc<str>,
    trusted: bool,
}

impl Wire {
    /// A wire for a messenger this process runs: it says who a message is from (`from` in
    /// the message's metadata), and that is believed.
    pub fn trusted(hub: Arc<dyn Inbox>, namespace: impl Into<Arc<str>>) -> Self {
        Self::new(hub, namespace.into(), true)
    }

    /// A wire for callers the process does not run: the HTTP endpoint. What a caller says
    /// about who it is is not read; authentication happens in front of it
    /// ([`crate::platforms::a2a`]).
    pub fn open(hub: Arc<dyn Inbox>, namespace: impl Into<Arc<str>>) -> Self {
        Self::new(hub, namespace.into(), false)
    }

    fn new(hub: Arc<dyn Inbox>, namespace: Arc<str>, trusted: bool) -> Self {
        debug_assert!(
            !namespace.is_empty() && !namespace.contains(':'),
            "a wire's namespace is one word, and the separator is the wire's to add"
        );
        Self {
            hub,
            namespace,
            trusted,
        }
    }

    /// The conversation a `contextId` on this wire names.
    pub fn context(&self, wire_context: &str) -> Result<ContextId, A2AError> {
        if wire_context.is_empty()
            || wire_context.len() > LONGEST_CONTEXT
            || wire_context.chars().any(char::is_control)
        {
            return Err(A2AError::invalid_params(format!(
                "a contextId is 1 to {LONGEST_CONTEXT} bytes with no control characters"
            )));
        }
        Ok(ContextId::new(format!("{}:{wire_context}", self.namespace)))
    }

    /// One `message/send`: the message becomes an arrival in its context, and the turn that
    /// consumes it is the answer.
    async fn answer(&self, request: SendMessageRequest) -> Result<Message, A2AError> {
        let message = request.message;
        if message.role != Role::User {
            return Err(A2AError::invalid_params(
                "a message sent to the agent has role ROLE_USER",
            ));
        }
        if let Some(task) = message.task_id.as_deref() {
            // Tasks are children, and none exists yet: no message can continue one.
            return Err(A2AError::task_not_found(task));
        }
        if message.message_id.trim().is_empty() {
            return Err(A2AError::invalid_params(
                "a message has a messageId: it is the dedupe key",
            ));
        }
        let wire_context = message
            .context_id
            .clone()
            .unwrap_or_else(a2a::new_context_id);
        let context = self.context(&wire_context)?;

        let arrival = Arrival {
            person: self.sender(&message),
            text: text(&message)?,
            // Namespaced like the context, so it is an address: the agent can answer or react
            // to it, and two wires' ids never collide.
            message_id: Some(format!("{}:{}", self.namespace, message.message_id)),
        };
        let slot = self
            .hub
            .ask(context.clone(), arrival)
            .await
            .map_err(|error| {
                tracing::warn!(%error, "a send was refused");
                A2AError::unsupported_operation("the agent is shutting down")
            })?;
        let answer = slot
            .await
            .map_err(|_| {
                tracing::error!(%context, "a context's task ended before it answered");
                A2AError::internal("the context ended before it answered")
            })?
            .map_err(|reason| A2AError::internal(reason.to_string()))?;
        Ok(reply(&answer, wire_context))
    }

    /// Who a message is from, when this wire is one that may say.
    fn sender(&self, message: &Message) -> Option<String> {
        if !self.trusted {
            return None;
        }
        message
            .metadata
            .as_ref()?
            .get(FROM)?
            .as_str()
            .map(str::to_string)
    }
}

/// A message's parts as the text a turn is shown: text verbatim, data as its JSON.
///
/// Files — raw bytes or a URL — are refused rather than dropped: a turn that silently lost
/// an attachment would answer a message nobody sent.
fn text(message: &Message) -> Result<String, A2AError> {
    let mut lines = Vec::with_capacity(message.parts.len());
    for part in &message.parts {
        match &part.content {
            PartContent::Text(text) => lines.push(text.clone()),
            PartContent::Data(value) => lines.push(value.to_string()),
            PartContent::Raw(_) | PartContent::Url(_) => {
                return Err(A2AError::content_type_not_supported());
            }
        }
    }
    let text = lines.join("\n");
    if text.trim().is_empty() {
        return Err(A2AError::invalid_params("the message says nothing"));
    }
    Ok(text)
}

/// The turn's answer as the `Message` a send resolves with.
fn reply(answer: &Answer, wire_context: String) -> Message {
    let mut message = Message::new(Role::Agent, vec![Part::text(answer.text.clone())]);
    message.message_id = answer.message_id.clone();
    message.context_id = Some(wire_context);
    message
}

#[async_trait]
impl RequestHandler for Wire {
    async fn send_message(
        &self,
        _params: &ServiceParams,
        request: SendMessageRequest,
    ) -> Result<SendMessageResponse, A2AError> {
        self.answer(request).await.map(SendMessageResponse::Message)
    }

    /// The same turn, as a stream of one `Message`: an answer is one exchange, and only a
    /// task — a child — has updates to stream.
    async fn send_streaming_message(
        &self,
        _params: &ServiceParams,
        request: SendMessageRequest,
    ) -> Result<BoxStream<'static, Result<StreamResponse, A2AError>>, A2AError> {
        let message = self.answer(request).await?;
        Ok(Box::pin(stream::once(async move {
            Ok(StreamResponse::Message(message))
        })))
    }

    async fn get_task(
        &self,
        _params: &ServiceParams,
        request: GetTaskRequest,
    ) -> Result<Task, A2AError> {
        Err(A2AError::task_not_found(&request.id))
    }

    async fn list_tasks(
        &self,
        _params: &ServiceParams,
        _request: ListTasksRequest,
    ) -> Result<ListTasksResponse, A2AError> {
        Ok(ListTasksResponse {
            tasks: Vec::new(),
            next_page_token: String::new(),
            page_size: 0,
            total_size: 0,
        })
    }

    async fn cancel_task(
        &self,
        _params: &ServiceParams,
        request: CancelTaskRequest,
    ) -> Result<Task, A2AError> {
        Err(A2AError::task_not_found(&request.id))
    }

    async fn subscribe_to_task(
        &self,
        _params: &ServiceParams,
        request: SubscribeToTaskRequest,
    ) -> Result<BoxStream<'static, Result<StreamResponse, A2AError>>, A2AError> {
        Err(A2AError::task_not_found(&request.id))
    }

    async fn create_push_config(
        &self,
        _params: &ServiceParams,
        _request: TaskPushNotificationConfig,
    ) -> Result<TaskPushNotificationConfig, A2AError> {
        Err(A2AError::push_notification_not_supported())
    }

    async fn get_push_config(
        &self,
        _params: &ServiceParams,
        _request: GetTaskPushNotificationConfigRequest,
    ) -> Result<TaskPushNotificationConfig, A2AError> {
        Err(A2AError::push_notification_not_supported())
    }

    async fn list_push_configs(
        &self,
        _params: &ServiceParams,
        _request: ListTaskPushNotificationConfigsRequest,
    ) -> Result<ListTaskPushNotificationConfigsResponse, A2AError> {
        Err(A2AError::push_notification_not_supported())
    }

    async fn delete_push_config(
        &self,
        _params: &ServiceParams,
        _request: DeleteTaskPushNotificationConfigRequest,
    ) -> Result<(), A2AError> {
        Err(A2AError::push_notification_not_supported())
    }

    async fn get_extended_agent_card(
        &self,
        _params: &ServiceParams,
        _request: GetExtendedAgentCardRequest,
    ) -> Result<AgentCard, A2AError> {
        Err(A2AError::extended_card_not_configured())
    }
}
