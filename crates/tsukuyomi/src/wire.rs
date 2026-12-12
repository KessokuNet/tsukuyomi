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
//! `submitted`, the exact shape the design rejects. Tasks are spawned
//! subagent sessions ([`crate::tasks`]): a wire with tasks serves
//! `tasks/get`, `tasks/cancel` and push configs over the same rows; a wire
//! without answers not-found, as before.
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
    A2AError, AgentCard, Artifact, AuthenticationInfo, CancelTaskRequest,
    DeleteTaskPushNotificationConfigRequest,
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

use crate::channels::{Answer, Arrival, CompactError, ContextId, Inbox, Watch};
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
    /// The task runner behind the task methods, when this wire has one:
    /// a wire without tasks answers not-found, as before.
    tasks: Option<Arc<crate::tasks::TaskTools>>,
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
            tasks: None,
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

    /// Serve tasks on this wire: `tasks/get`, `tasks/cancel` and the push
    /// config methods read and stop the same rows the `task` tool drives.
    pub fn with_tasks(mut self, tasks: Arc<crate::tasks::TaskTools>) -> Self {
        self.tasks = Some(tasks);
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

    /// Compact the conversation `wire_context` names on this wire, between
    /// turns: the manual trigger the HTTP endpoint's `/v1/responses/compact`
    /// asks for, through the hub to the agent that runs the turns.
    pub async fn compact(
        &self,
        wire_context: &str,
    ) -> Result<tsukuyomi_core::Compacted, CompactError> {
        let context = self
            .context(wire_context)
            .map_err(|error| CompactError::Failed(error.to_string()))?;
        self.hub.compact(context).await
    }

    /// Cancel the turn running in the conversation `wire_context` names on
    /// this wire: answers whether a live turn was flagged to stop at its
    /// next boundary. With no turn live, a run left checkpointed and
    /// waiting is cleared by the hub instead, and this answers `false` —
    /// the caller, which knows which response it cancelled, settles its
    /// own record of that.
    pub async fn cancel(&self, wire_context: &str) -> Result<bool, A2AError> {
        let context = self.context(wire_context)?;
        Ok(self.hub.cancel(context).await)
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
            // Tasks are spawned sessions ([`crate::tasks`]); no message continues one.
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
            offered: Vec::new(),
            tool_answers: Vec::new(),
        };
        Ok((wire_context, arrival))
    }

    /// One `message/stream`: the same turn, watched, framed the way A2A lets a stream carry
    /// more than one event — see [`framed`].
    async fn stream(
        &self,
        request: SendMessageRequest,
    ) -> Result<BoxStream<'static, Result<StreamResponse, A2AError>>, A2AError> {
        output_modes(&request)?;
        let asked = request.message.clone();
        let (wire_context, arrival) = self.arrival(request.message)?;
        let watch = self.watch(&wire_context, arrival).await?;
        Ok(framed(watch, wire_context, asked))
    }

    /// One `message/send`: the message becomes an arrival in its context, and the turn that
    /// consumes it is the answer.
    async fn answer(&self, request: SendMessageRequest) -> Result<Message, A2AError> {
        output_modes(&request)?;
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

/// Whether a send's `acceptedOutputModes` can be answered: this wire answers
/// in `text/plain` only (the card's `defaultOutputModes`), so modes naming
/// nothing else — or the `*/*` / `text/*` wildcards — are the only ones it can
/// honour (spec §3.2.2: agents should tailor output to the modes named).
fn output_modes(request: &SendMessageRequest) -> Result<(), A2AError> {
    let Some(modes) = request
        .configuration
        .as_ref()
        .and_then(|configuration| configuration.accepted_output_modes.as_ref())
    else {
        return Ok(());
    };
    let honourable = modes.iter().any(|mode| {
        let mode = mode.trim().to_ascii_lowercase();
        mode == "text/plain" || mode == "*/*" || mode == "text/*"
    });
    if modes.is_empty() || honourable {
        Ok(())
    } else {
        Err(A2AError::content_type_not_supported())
    }
}

/// A negative `historyLength` is not a count (spec §3.2.4, §6.5's validation
/// example); reject it rather than returning some default amount.
fn check_history_length(history_length: Option<i32>) -> Result<(), A2AError> {
    match history_length {
        Some(length) if length < 0 => Err(A2AError::invalid_params(format!(
            "historyLength must be non-negative, got {length}"
        ))),
        _ => Ok(()),
    }
}

/// One task row's state word projected to A2A's. `pub(crate)`: the push
/// delivery in `tasks.rs` renders the same projection.
pub(crate) fn task_state(state: &str) -> TaskState {
    match state {
        "starting" => TaskState::Submitted,
        "waiting" => TaskState::InputRequired,
        "done" => TaskState::Completed,
        "failed" => TaskState::Failed,
        "stopped" => TaskState::Canceled,
        _ => TaskState::Working,
    }
}

/// One task row as an A2A `Task`: state projected, the answer (when it
/// has one) as the single artifact — the native shape in
/// `docs/a2a-native.md`, over the same rows the `task` tool drives.
///
/// `history_length` follows spec §3.2.4 (`0` omits history, `n` keeps the
/// most recent `n`; validated by the caller); `include_artifacts` follows
/// §3.1.4 (`false` omits the field entirely). A failed task carries its
/// reason as the status message, as a failed stream's final status does.
fn render_task(
    task: &tsukuyomi_store::Task,
    history_length: Option<i32>,
    include_artifacts: bool,
) -> Task {
    let state = task_state(&task.state);
    let artifacts = include_artifacts.then(|| {
        task.result
            .as_ref()
            .map(|result| {
                vec![Artifact {
                    artifact_id: format!("{}:result", task.id),
                    name: Some("result".to_string()),
                    description: None,
                    parts: vec![Part::text(result.clone())],
                    metadata: None,
                    extensions: None,
                }]
            })
            .unwrap_or_default()
    });
    let status_message = match (&task.error, &state) {
        (Some(error), TaskState::Failed) => {
            let mut message = Message::new(Role::Agent, vec![Part::text(error.clone())]);
            message.context_id = Some(task.context.clone());
            message.task_id = Some(task.id.clone());
            Some(message)
        }
        _ => None,
    };
    let history = match history_length {
        Some(0) => None,
        _ => Some(vec![{
        let mut message = Message::new(Role::User, vec![Part::text(task.brief.clone())]);
        message.context_id = Some(task.context.clone());
        // A forked task carries its parent's reference: history[0] is the
        // brief, and the parent rides in metadata for the caller that
        // wants the chain (native shape: `<parent>/<sub>` + history).
        if let Some(parent) = &task.parent {
            let mut metadata = HashMap::new();
            metadata.insert(
                "referenceTaskIds".to_string(),
                serde_json::json!([parent]),
            );
            message.metadata = Some(metadata);
        }
        message
    }])
    };
    Task {
        id: task.id.clone(),
        context_id: task.context.clone(),
        status: TaskStatus {
            state,
            message: status_message,
            timestamp: None,
        },
        artifacts,
        history,
        metadata: None,
    }
}

/// One push registration as the wire's config shape, `authentication`
/// restored from its stored scheme/credentials when the caller named one.
fn push_config(push: tsukuyomi_store::tasks::Push) -> TaskPushNotificationConfig {
    TaskPushNotificationConfig {
        id: Some(push.id),
        task_id: push.task,
        url: push.url,
        token: push.token,
        authentication: push.auth_scheme.map(|scheme| AuthenticationInfo {
            scheme,
            credentials: push.auth_credentials,
        }),
        tenant: None,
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
        let Some(tasks) = &self.tasks else {
            return Err(A2AError::task_not_found(&request.id));
        };
        check_history_length(request.history_length)?;
        let task = tasks
            .task_row(&request.id)
            .await
            .map_err(|error| A2AError::internal(error.to_string()))?
            .ok_or_else(|| A2AError::task_not_found(&request.id))?;
        Ok(render_task(&task, request.history_length, true))
    }

    async fn list_tasks(
        &self,
        _params: &ServiceParams,
        request: ListTasksRequest,
    ) -> Result<ListTasksResponse, A2AError> {
        // Spec §3.1.4: `pageSize` defaults to 50 and must be 1–100 when
        // named; a negative `historyLength` is invalid (§6.5). The page
        // token is an offset into the filtered, most-recent-first list —
        // opaque to the caller, as a cursor must be.
        let page_size = match request.page_size {
            None => 50,
            Some(size) if (1..=100).contains(&size) => size,
            Some(size) => {
                return Err(A2AError::invalid_params(format!(
                    "pageSize must be between 1 and 100 inclusive, got {size}"
                )))
            }
        };
        check_history_length(request.history_length)?;
        let offset = match request.page_token.as_deref() {
            None | Some("") => 0,
            Some(token) => token.parse::<usize>().map_err(|_| {
                A2AError::invalid_params(format!("pageToken is not a cursor: {token}"))
            })?,
        };
        let Some(tasks) = &self.tasks else {
            return Ok(ListTasksResponse {
                tasks: Vec::new(),
                next_page_token: String::new(),
                page_size: 0,
                total_size: 0,
            });
        };
        let rows = tasks
            .all_rows()
            .await
            .map_err(|error| A2AError::internal(error.to_string()))?;
        // Filter by the request's context/status, then most recently
        // started first (the store lists oldest first).
        let mut rows: Vec<_> = rows
            .into_iter()
            .filter(|row| {
                request.context_id.as_deref().is_none_or(|context| row.context == context)
                    && request
                        .status
                        .as_ref()
                        .is_none_or(|status| task_state(&row.state) == *status)
            })
            .collect();
        rows.reverse();
        let total = rows.len();
        let page: Vec<Task> = rows
            .into_iter()
            .skip(offset)
            .take(page_size as usize)
            .map(|row| {
                render_task(
                    &row,
                    request.history_length,
                    request.include_artifacts.unwrap_or(false),
                )
            })
            .collect();
        let shown = offset + page.len();
        Ok(ListTasksResponse {
            tasks: page,
            next_page_token: if shown < total {
                shown.to_string()
            } else {
                String::new()
            },
            page_size,
            total_size: total as i32,
        })
    }

    async fn cancel_task(
        &self,
        _params: &ServiceParams,
        request: CancelTaskRequest,
    ) -> Result<Task, A2AError> {
        let Some(tasks) = &self.tasks else {
            return Err(A2AError::task_not_found(&request.id));
        };
        // Spec §3.1.5: a task already in a terminal state is not
        // cancelable — stopping it would rewrite a completed task as
        // canceled. Look first, so an unknown id is also not-found
        // rather than the store's settle failure.
        let existing = tasks
            .task_row(&request.id)
            .await
            .map_err(|error| A2AError::internal(error.to_string()))?
            .ok_or_else(|| A2AError::task_not_found(&request.id))?;
        if task_state(&existing.state).is_terminal() {
            return Err(A2AError::task_not_cancelable(&request.id));
        }
        let task = tasks
            .stop(&request.id)
            .await
            .map_err(|error| A2AError::internal(error.to_string()))?;
        Ok(render_task(&task, None, true))
    }

    async fn subscribe_to_task(
        &self,
        _params: &ServiceParams,
        request: SubscribeToTaskRequest,
    ) -> Result<BoxStream<'static, Result<StreamResponse, A2AError>>, A2AError> {
        // A known, non-terminal task streams its current shape once, then
        // closes: the poll-based tail is the `/trace` shape, not a second
        // stream interpretation here. Unknown tasks say not-found, and a
        // terminal one says unsupported (spec §3.1.6), as for a message
        // sent to a finished task.
        let Some(tasks) = &self.tasks else {
            return Err(A2AError::task_not_found(&request.id));
        };
        let task = tasks
            .task_row(&request.id)
            .await
            .map_err(|error| A2AError::internal(error.to_string()))?
            .ok_or_else(|| A2AError::task_not_found(&request.id))?;
        if task_state(&task.state).is_terminal() {
            return Err(A2AError::unsupported_operation(format!(
                "task {} is already in a terminal state",
                request.id
            )));
        }
        let task = render_task(&task, None, true);
        let stream = futures::stream::once(async move { Ok(StreamResponse::Task(task)) });
        Ok(Box::pin(stream))
    }

    async fn create_push_config(
        &self,
        _params: &ServiceParams,
        request: TaskPushNotificationConfig,
    ) -> Result<TaskPushNotificationConfig, A2AError> {
        let Some(tasks) = &self.tasks else {
            return Err(A2AError::push_notification_not_supported());
        };
        // Spec §3.1.7: the task must exist, the URL is required, and an
        // `AuthenticationInfo`'s scheme is required when it is named.
        if request.url.trim().is_empty() {
            return Err(A2AError::invalid_params("a push config needs a url"));
        }
        if let Some(authentication) = &request.authentication
            && authentication.scheme.trim().is_empty()
        {
            return Err(A2AError::invalid_params(
                "authentication needs a scheme",
            ));
        }
        if tasks
            .task_row(&request.task_id)
            .await
            .map_err(|error| A2AError::internal(error.to_string()))?
            .is_none()
        {
            return Err(A2AError::task_not_found(&request.task_id));
        }
        let push = tasks
            .register_push(
                &request.task_id,
                &request.url,
                request.token.as_deref(),
                request
                    .authentication
                    .as_ref()
                    .map(|authentication| authentication.scheme.as_str()),
                request
                    .authentication
                    .as_ref()
                    .and_then(|authentication| authentication.credentials.as_deref()),
            )
            .await
            .map_err(|error| A2AError::internal(error.to_string()))?;
        Ok(push_config(push))
    }

    async fn get_push_config(
        &self,
        _params: &ServiceParams,
        request: GetTaskPushNotificationConfigRequest,
    ) -> Result<TaskPushNotificationConfig, A2AError> {
        let Some(tasks) = &self.tasks else {
            return Err(A2AError::push_notification_not_supported());
        };
        let pushes = tasks
            .pushes(&request.task_id)
            .await
            .map_err(|error| A2AError::internal(error.to_string()))?;
        // Spec §3.1.8: a config that is not there is TaskNotFound, not an
        // internal failure.
        let Some(push) = pushes.into_iter().find(|push| push.id == request.id) else {
            return Err(A2AError::task_not_found(&request.id));
        };
        Ok(push_config(push))
    }

    async fn list_push_configs(
        &self,
        _params: &ServiceParams,
        request: ListTaskPushNotificationConfigsRequest,
    ) -> Result<ListTaskPushNotificationConfigsResponse, A2AError> {
        let Some(tasks) = &self.tasks else {
            return Err(A2AError::push_notification_not_supported());
        };
        // Spec §3.1.9: listing a task that is not there is TaskNotFound.
        // Pagination is optional there; it is honoured when asked for
        // (`pageSize`/`pageToken`, the token an offset like tasks/list).
        if let Some(size) = request.page_size
            && size < 0
        {
            return Err(A2AError::invalid_params(format!(
                "pageSize must not be negative, got {size}"
            )));
        }
        if tasks
            .task_row(&request.task_id)
            .await
            .map_err(|error| A2AError::internal(error.to_string()))?
            .is_none()
        {
            return Err(A2AError::task_not_found(&request.task_id));
        }
        let pushes = tasks
            .pushes(&request.task_id)
            .await
            .map_err(|error| A2AError::internal(error.to_string()))?;
        let total = pushes.len();
        let offset = match request.page_token.as_deref() {
            None | Some("") => 0,
            Some(token) => token.parse::<usize>().map_err(|_| {
                A2AError::invalid_params(format!("pageToken is not a cursor: {token}"))
            })?,
        };
        let take = match request.page_size {
            Some(size) if size > 0 => size as usize,
            _ => usize::MAX,
        };
        let configs: Vec<TaskPushNotificationConfig> = pushes
            .into_iter()
            .skip(offset)
            .take(take)
            .map(push_config)
            .collect();
        let shown = offset + configs.len();
        Ok(ListTaskPushNotificationConfigsResponse {
            next_page_token: (shown < total).then(|| shown.to_string()),
            configs,
        })
    }

    async fn delete_push_config(
        &self,
        _params: &ServiceParams,
        request: DeleteTaskPushNotificationConfigRequest,
    ) -> Result<(), A2AError> {
        let Some(tasks) = &self.tasks else {
            return Err(A2AError::push_notification_not_supported());
        };
        // Spec §3.1.10: deletion is idempotent and scoped to its task —
        // deleting again, or naming a config of another task, removes
        // nothing and still succeeds; a task that is not there is
        // TaskNotFound, and an empty config id names nothing to delete.
        if request.id.trim().is_empty() {
            return Err(A2AError::invalid_params(
                "a push config deletion needs the config's id",
            ));
        }
        if tasks
            .task_row(&request.task_id)
            .await
            .map_err(|error| A2AError::internal(error.to_string()))?
            .is_none()
        {
            return Err(A2AError::task_not_found(&request.task_id));
        }
        let pushes = tasks
            .pushes(&request.task_id)
            .await
            .map_err(|error| A2AError::internal(error.to_string()))?;
        if pushes.iter().any(|push| push.id == request.id) {
            tasks
                .remove_push(&request.id)
                .await
                .map_err(|error| A2AError::internal(error.to_string()))?;
        }
        Ok(())
    }

    async fn get_extended_agent_card(
        &self,
        _params: &ServiceParams,
        _request: GetExtendedAgentCardRequest,
    ) -> Result<AgentCard, A2AError> {
        // The card declares `extendedAgentCard: false`, so spec §3.3.4
        // wants UnsupportedOperation here; the not-configured error is
        // for an agent that declares one and has none configured.
        Err(A2AError::unsupported_operation(
            "this agent does not offer an extended agent card",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(state: &str) -> tsukuyomi_store::Task {
        tsukuyomi_store::Task {
            id: "child:1".to_string(),
            context: "discord:#x".to_string(),
            parent: None,
            brief: "the brief".to_string(),
            profile: None,
            model: "offline/offline".to_string(),
            state: state.to_string(),
            outcome: None,
            result: Some("the answer".to_string()),
            error: Some("it broke".to_string()),
        }
    }

    /// The wire contract a polling client reads: `historyLength: 0` omits
    /// history (§3.2.4), artifacts are omitted unless asked for (§3.1.4),
    /// and a failed task's reason rides its status message.
    #[test]
    fn a_rendered_task_honours_history_length_and_include_artifacts() {
        let task = row("failed");
        let bare = render_task(&task, Some(0), false);
        assert!(bare.history.is_none());
        assert!(bare.artifacts.is_none());
        let message = bare.status.message.expect("the failure reason");
        assert_eq!(message.task_id.as_deref(), Some("child:1"));

        let full = render_task(&task, None, true);
        assert_eq!(full.history.expect("history").len(), 1);
        assert_eq!(full.artifacts.expect("artifacts").len(), 1);
    }
}
