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
//!
//! # A stream is the one exception the protocol forces
//!
//! `message/stream` carries the turn as it happens — the model's text, reasoning and
//! tool-argument fragments — and A2A lets a stream carry more than one event only as a task
//! and its updates: a `Message` answer is exactly one `Message`, and then the stream closes.
//! So a streamed turn is framed as a task that exists for that stream alone ([`framed`]):
//! never stored, never a child, gone when the stream ends. A `message/send` is untouched by
//! this and still answers with the `Message`.

use std::collections::HashMap;
use std::sync::Arc;

use a2a::{
    A2AError, AgentCard, Artifact, CancelTaskRequest, DeleteTaskPushNotificationConfigRequest,
    GetExtendedAgentCardRequest, GetTaskPushNotificationConfigRequest, GetTaskRequest,
    ListTaskPushNotificationConfigsRequest, ListTaskPushNotificationConfigsResponse,
    ListTasksRequest, ListTasksResponse, Message, Part, PartContent, Role, SendMessageRequest,
    SendMessageResponse, StreamResponse, SubscribeToTaskRequest, Task, TaskArtifactUpdateEvent,
    TaskPushNotificationConfig, TaskState, TaskStatus, TaskStatusUpdateEvent,
};
use a2a_server::{RequestHandler, ServiceParams};
use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::{self, BoxStream};

use crate::channels::{Answer, Arrival, ContextId, Inbox, Watch};
use crate::streaming::{Framer, TurnEvent};

/// The metadata key a trusted wire reads the sender from: `{"from": "discord:@2545…"}`.
///
/// A2A's `Message` has no sender, and on an open wire a field the caller writes is not an
/// identity, so only a wire the process built for its own messenger reads it.
pub const FROM: &str = "from";

/// The metadata key a trusted wire reads `false` from when a message was overheard rather
/// than meant for the bot: `{"addressed": false}`. Absent, a message is meant for it.
pub const ADDRESSED: &str = "addressed";

/// The longest `contextId` a wire takes, in bytes: a key, not a document.
const LONGEST_CONTEXT: usize = 512;

/// One transport's A2A session: its namespace, and the hub every wire shares.
pub struct Wire {
    hub: Arc<dyn Inbox>,
    namespace: Arc<str>,
    trusted: bool,
    /// Where arrivals go first when this wire carries them: the bus, when
    /// one is wired in (see [`Wire::with_bus`]). `None` asks the hub
    /// directly — the open wires, and every test without a bus.
    bus: Option<Arc<crate::ingress::Bus>>,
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
            bus: None,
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

    /// Another wire onto the same hub, under `namespace`, as open as this one is.
    ///
    /// How one listener serves two protocols without letting either name the other's
    /// conversations: the HTTP endpoint's `/v1` routes take `openai:` contexts beside the
    /// A2A bindings' `a2a:` ones.
    pub fn sibling(&self, namespace: impl Into<Arc<str>>) -> Self {
        // A sibling is a different surface (the openai wire beside a2a):
        // it never inherits the bus. Publish-first is for arrival wires
        // with nobody waiting; the sibling's caller waits on this
        // connection, and inheriting the bus would put the bus-watch
        // refusal onto its streaming.
        Self::new(Arc::clone(&self.hub), namespace.into(), self.trusted)
    }

    /// Publish-first, for the wires that carry arrivals nobody is waiting on
    /// (the chat gateways this process runs): an arrival goes to the bus
    /// before it goes to the hub, so the record-before-ack rule holds and a
    /// crash redelivers instead of losing it. The HTTP endpoint never takes
    /// this — its caller is waiting on the same connection for the answer.
    pub fn with_bus(mut self, bus: Arc<crate::ingress::Bus>) -> Self {
        self.bus = Some(bus);
        self
    }

    /// Publish `arrival` to the bus for `context`, when this wire has one.
    ///
    /// An error here is loud and final for this send: the arrival is not
    /// handed to the hub behind the bus's back. Queue first, DB second —
    /// a bypass would reopen the crash window the bus exists to close.
    async fn publish(&self, context: &ContextId, arrival: &Arrival) -> Result<(), A2AError> {
        let Some(bus) = &self.bus else {
            return Ok(());
        };
        let envelope = crate::ingress::Envelope::new(context.as_str(), arrival);
        bus.publish(&envelope).await.map_err(|error| {
            tracing::error!(%error, context = %context, "an arrival was not published to the bus; it is refused rather than bypassed");
            A2AError::internal("the bus did not keep this arrival")
        })
    }

    /// Hand `arrival` to the context `wire_context` names on this wire, and watch its turn.
    pub async fn watch(&self, wire_context: &str, arrival: Arrival) -> Result<Watch, A2AError> {
        let context = self.context(wire_context)?;
        if self.bus.is_some() {
            // A watched turn needs its fragments from the hub side; on a bus
            // wire the consumer is the sole hand-over, and following cannot
            // carry fragments. Refuse loudly rather than enqueue a second
            // arrival behind the bus's back. Chat gateways never watch;
            // the streaming wires are the open ones above.
            return Err(A2AError::unsupported_operation(
                "a bus wire cannot stream locally; use message/send",
            ));
        }
        self.hub.watch(context, arrival).await.map_err(|error| {
            tracing::warn!(%error, "a send was refused");
            A2AError::unsupported_operation("the agent is shutting down")
        })
    }

    /// A send's message as an arrival in its context, checked: what `message/send` and
    /// `message/stream` both start from.
    fn arrival(&self, message: Message) -> Result<(String, Arrival), A2AError> {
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
        // Checked here, so a stream is refused before it opens rather than after.
        self.context(&wire_context)?;
        let arrival = Arrival {
            person: self.sender(&message),
            addressed: self.addressed(&message),
            text: text(&message)?,
            // Namespaced like the context, so it is an address: the agent can answer or react
            // to it, and two wires' ids never collide.
            message_id: Some(format!("{}:{}", self.namespace, message.message_id)),
        };
        Ok((wire_context, arrival))
    }

    /// One `message/stream`: the same turn, watched, framed the way A2A lets a stream carry
    /// more than one event — see [`framed`].
    async fn stream(
        &self,
        request: SendMessageRequest,
    ) -> Result<BoxStream<'static, Result<StreamResponse, A2AError>>, A2AError> {
        let asked = request.message.clone();
        let (wire_context, arrival) = self.arrival(request.message)?;
        let watch = self.watch(&wire_context, arrival).await?;
        Ok(framed(watch, wire_context, asked))
    }

    /// One `message/send`: the message becomes an arrival in its context, and the turn that
    /// consumes it is the answer.
    async fn answer(&self, request: SendMessageRequest) -> Result<Message, A2AError> {
        let (wire_context, arrival) = self.arrival(request.message)?;
        let context = self.context(&wire_context)?;
        // Publish-first on a bus wire: the arrival goes on the stream, the
        // consumer records it and is the sole hand-over to the hub, and this
        // send follows that id — the answer it waits on is the turn the
        // consumer's hand-over woke, with no second arrival enqueued.
        // Without a bus this is the direct ask it always was (the open
        // wires, tests).
        let slot = if self.bus.is_some() {
            let id = arrival.message_id.clone().unwrap_or_default();
            let slot = self.hub
                .follow(context.clone(), &id)
                .await
                .map_err(|error| {
                    tracing::warn!(%error, "a send was refused");
                    A2AError::unsupported_operation("the agent is shutting down")
                })?;
            // Follow BEFORE publishing: registered in the context task
            // before the consumer can hand the arrival over, so the turn
            // carrying this id always finds its waiter. A publish failure
            // abandons the follow (its sender drops with this send's error
            // return; the task tolerates a dead sender).
            self.publish(&context, &arrival).await?;
            slot
        } else {
            self.hub
                .ask(context.clone(), arrival)
                .await
                .map_err(|error| {
                    tracing::warn!(%error, "a send was refused");
                    A2AError::unsupported_operation("the agent is shutting down")
                })?
        };
        let answer = slot
            .await
            .map_err(|_| {
                tracing::error!(%context, "a context's task ended before it answered");
                A2AError::internal("the context ended before it answered")
            })?
            .map_err(|reason| A2AError::internal(reason.to_string()))?;
        Ok(reply(&answer, wire_context))
    }

    /// Whether a message is meant for the bot. Only a wire the process built for its own
    /// messenger may say it was overheard; to anyone else's, every message is meant for it.
    fn addressed(&self, message: &Message) -> bool {
        !self.trusted
            || message
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.get(ADDRESSED))
                .and_then(serde_json::Value::as_bool)
                != Some(false)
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

/// The artifact a streamed turn's answer text grows in.
pub use crate::streaming::ANSWER;
/// The artifact a streamed turn's reasoning grows in.
pub use crate::streaming::REASONING;

/// A watched turn as an A2A stream.
///
/// A2A allows a stream exactly one shape besides a lone `Message`: a `Task`, then its status
/// and artifact updates (§3.1.2 — "a Message answer is exactly one Message and then close";
/// the SDK's own handler refuses anything after one). Fragments are therefore framed as the
/// updates of a task that exists only for this stream:
///
/// * a `Task` in `working`, its id minted here, carrying the caller's message as history;
/// * the answer text as chunks of the [`ANSWER`] artifact — each model call's first chunk
///   replaces what an earlier call wrote (`append: false`), so text a model wrote before a
///   tool batch does not stay glued to the answer that followed it;
/// * reasoning as chunks of the [`REASONING`] artifact, and each tool call's arguments as an
///   artifact of its own (`call-<model call>-<part>`, named after the tool), its last chunk
///   the arguments the model settled on, with the call's id in its metadata. A call's
///   artifact is the model writing; it says nothing about the tool having run;
/// * then the answer whole, as the [`ANSWER`] artifact's last chunk, and a `completed` status
///   whose message is the turn's answer — the same `Message`, `messageId` and text a
///   `message/send` resolves with. A turn that failed ends `failed`, its reason the status
///   message.
///
/// The task is not stored and is no child: `GetTask` on its id says there is no such task,
/// as for any other id, because the work ended with the stream. The streamed answer is the
/// settled answer, so a caller that reads only the last event has the whole reply.
fn framed(
    watch: Watch,
    wire_context: String,
    asked: Message,
) -> BoxStream<'static, Result<StreamResponse, A2AError>> {
    let task_id = crate::id().to_string();
    let Watch {
        mut fragments,
        reply: answered,
    } = watch;
    let opened = StreamResponse::Task(Task {
        id: task_id.clone(),
        context_id: wire_context.clone(),
        status: status(TaskState::Working, None),
        artifacts: None,
        history: Some(vec![asked]),
        metadata: None,
    });

    // The canonical interpretation lives in `crate::streaming`: fragments
    // become `TurnEvent`s there and `StreamResponse`s here, once. This
    // wire renders; it does not interpret.
    let mut framer = Framer::new();
    let task_id_for_deltas = task_id.clone();
    let context_for_deltas = wire_context.clone();
    let deltas = stream::poll_fn(move |cx| fragments.poll_recv(cx))
        .flat_map(move |fragment| stream::iter(framer.frame(fragment)))
        .map(move |event| render(&event, &task_id_for_deltas, &context_for_deltas));

    let ended = stream::once(async move {
        let update = |state, message| {
            Ok(StreamResponse::StatusUpdate(TaskStatusUpdateEvent {
                task_id: task_id.clone(),
                context_id: wire_context.clone(),
                status: status(state, Some(message)),
                metadata: None,
            }))
        };
        match answered.await {
            Ok(Ok(answer)) => {
                let mut message = reply(&answer, wire_context.clone());
                message.task_id = Some(task_id.clone());
                // The answer whole, as the answer artifact's last chunk —
                // rendered from the same `Finished` event every wire sees.
                let whole = render(
                    &TurnEvent::Finished { answer: answer.clone() },
                    &task_id,
                    &wire_context,
                );
                vec![whole, update(TaskState::Completed, message)]
            }
            Ok(Err(reason)) => {
                let mut message = Message::new(Role::Agent, vec![Part::text(reason.to_string())]);
                message.context_id = Some(wire_context.clone());
                message.task_id = Some(task_id.clone());
                vec![update(TaskState::Failed, message)]
            }
            Err(_) => {
                tracing::error!(context = %wire_context, "a context's task ended before it answered");
                vec![Err(A2AError::internal(
                    "the context ended before it answered",
                ))]
            }
        }
    })
    .flat_map(stream::iter);

    Box::pin(
        stream::once(async move { Ok(opened) })
            .chain(deltas)
            .chain(ended),
    )
}

/// A task status at `state`, saying `message`.
fn status(state: TaskState, message: Option<Message>) -> TaskStatus {
    TaskStatus {
        state,
        message,
        timestamp: None,
    }
}

/// An artifact update of the stream's task.
fn artifact(
    task_id: &str,
    context_id: &str,
    artifact: Artifact,
    append: bool,
    last_chunk: bool,
) -> StreamResponse {
    StreamResponse::ArtifactUpdate(TaskArtifactUpdateEvent {
        task_id: task_id.to_string(),
        context_id: context_id.to_string(),
        artifact,
        append: Some(append),
        last_chunk: Some(last_chunk),
        metadata: None,
    })
}

/// Render one canonical turn event as A2A. `Finished` renders the whole
/// answer as the answer artifact's closing chunk; `Failed` never reaches
/// here (the wire ends failed runs itself, with the reason as the status
/// message), and renders as the answer artifact closing empty.
fn render(
    event: &TurnEvent,
    task_id: &str,
    context_id: &str,
) -> Result<StreamResponse, A2AError> {
    match event {
        TurnEvent::Chunk {
            artifact: kind,
            text,
            append,
            last,
            call_id,
        } => {
            let metadata = call_id.as_ref().map(|id| {
                HashMap::from([
                    ("callId".to_string(), serde_json::Value::String(id.clone())),
                    (
                        "tool".to_string(),
                        serde_json::Value::String(kind.name()),
                    ),
                ])
            });
            Ok(artifact(
                task_id,
                context_id,
                Artifact {
                    artifact_id: kind.id(),
                    name: Some(kind.name()),
                    description: None,
                    parts: vec![Part::text(text.clone())],
                    metadata,
                    extensions: None,
                },
                *append,
                *last,
            ))
        }
        TurnEvent::Finished { answer } => Ok(artifact(
            task_id,
            context_id,
            Artifact {
                artifact_id: ANSWER.to_string(),
                name: Some(ANSWER.to_string()),
                description: None,
                parts: vec![Part::text(answer.text.clone())],
                metadata: None,
                extensions: None,
            },
            false,
            true,
        )),
        TurnEvent::Failed { reason } => Ok(artifact(
            task_id,
            context_id,
            Artifact {
                artifact_id: ANSWER.to_string(),
                name: Some(ANSWER.to_string()),
                description: None,
                parts: vec![Part::text(reason.clone())],
                metadata: None,
                extensions: None,
            },
            false,
            true,
        )),
    }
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

    /// The same turn, watched: its fragments as the model produces them, then its answer,
    /// framed as [`framed`] says.
    async fn send_streaming_message(
        &self,
        _params: &ServiceParams,
        request: SendMessageRequest,
    ) -> Result<BoxStream<'static, Result<StreamResponse, A2AError>>, A2AError> {
        self.stream(request).await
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
