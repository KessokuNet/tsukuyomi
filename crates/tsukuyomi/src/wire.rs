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
//! `docs/a2a-native.md` decided it and this is where it holds: a `message/send` without a
//! `taskId` is one turn and is answered with a `Message`, never a `Task`. That is why this is a
//! [`RequestHandler`] of its own and not the SDK's `DefaultRequestHandler`, which writes a
//! `submitted` task for every send before its executor runs — a task row per chat message that
//! never leaves `submitted`, the exact shape the design rejects. Tasks are spawned
//! subagent sessions ([`crate::tasks`]): a wire with tasks serves `tasks/get`, `tasks/cancel`
//! and push configs over the same rows, and a `message/send` carrying a `taskId` steers that
//! running task instead of running a turn — answered with the task itself, refused when it has
//! ended. A wire without tasks answers not-found, as before.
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
//! never stored, never a child, gone when the stream ends. A plain `message/send` is
//! untouched by this and still answers with the `Message`; a streamed send carrying a
//! `taskId` is refused (steering is send-only, see [`Wire::stream`]).

use std::collections::HashMap;
use std::sync::Arc;

use a2a::{
    A2AError, AgentCard, Artifact, AuthenticationInfo, CancelTaskRequest,
    DeleteTaskPushNotificationConfigRequest, GetExtendedAgentCardRequest,
    GetTaskPushNotificationConfigRequest, GetTaskRequest, ListTaskPushNotificationConfigsRequest,
    ListTaskPushNotificationConfigsResponse, ListTasksRequest, ListTasksResponse, Message, Part,
    PartContent, Role, SendMessageRequest, SendMessageResponse, StreamResponse,
    SubscribeToTaskRequest, Task, TaskArtifactUpdateEvent, TaskPushNotificationConfig, TaskState,
    TaskStatus, TaskStatusUpdateEvent,
};
use a2a_server::{RequestHandler, ServiceParams};
use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::{self, BoxStream};

use crate::channels::{
    ADDRESSED_METADATA_KEY, Answer, CompactError, ContextId, Inbox, Message as Canonical,
    PERSON_METADATA_KEY, Watch,
};
use crate::streaming::{Framer, TurnEvent};

/// The metadata key a trusted wire reads the sender from: `{"from": "discord:@2545…"}`.
///
/// A2A's `Message` has no sender, and on an open wire a field the caller writes is not an
/// identity, so only a wire the process built for its own messenger reads it.
pub const FROM: &str = PERSON_METADATA_KEY;

/// The metadata key a trusted wire reads `false` from when a message was overheard rather
/// than meant for the bot: `{"addressed": false}`. Absent, a message is meant for it.
pub const ADDRESSED: &str = ADDRESSED_METADATA_KEY;

/// The longest `contextId` a wire takes, in bytes: a key, not a document.
const LONGEST_CONTEXT: usize = 512;

/// One transport's A2A session: its namespace, and the hub every wire shares.
#[derive(Clone)]
pub struct Wire {
    hub: Arc<dyn Inbox>,
    namespace: Arc<str>,
    trusted: bool,
    /// Where arrivals go first when this wire carries them: the bus, when
    /// one is wired in (see [`Wire::with_bus`]). `None` asks the hub
    /// directly — the open wires, every test without a bus, and the trusted
    /// wires under `db_poll`, which record ingress in-process instead (see
    /// [`Wire::run_turn`]).
    bus: Option<Arc<crate::ingress::Bus>>,
    /// The task runner behind the task methods and send-steering, when
    /// this wire has one: a wire without tasks answers not-found, as before.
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

    /// Serve tasks on this wire: `tasks/get`, `tasks/cancel`, a
    /// `message/send` carrying a `taskId` (steering, see [`Wire::answer`])
    /// and the push config methods read, steer and stop the same rows the
    /// `task` tool drives.
    pub fn with_tasks(mut self, tasks: Arc<crate::tasks::TaskTools>) -> Self {
        self.tasks = Some(tasks);
        self
    }

    /// Publish `arrival` to the bus for `context`, when this wire has one.
    ///
    /// An error here is loud and final for this send: the arrival is not
    /// handed to the hub behind the bus's back. Queue first, DB second —
    /// a bypass would reopen the crash window the bus exists to close.
    async fn publish(&self, context: &ContextId, message: &Canonical) -> Result<(), A2AError> {
        let Some(bus) = &self.bus else {
            return Ok(());
        };
        let envelope = crate::ingress::Envelope::new(context.as_str(), message);
        bus.publish(&envelope).await.map_err(|error| {
            tracing::error!(%error, context = %context, "an arrival was not published to the bus; it is refused rather than bypassed");
            A2AError::internal("the bus did not keep this arrival")
        })
    }

    /// Hand `arrival` to the context `wire_context` names on this wire, and watch its turn.
    ///
    /// Deliberately unrecorded: a watched send is an open wire's, its caller
    /// waiting on this connection (the same reason a sibling never inherits
    /// the bus — see [`Wire::sibling`]), so it is never a platform arrival a
    /// reconnect backfills from.
    pub async fn watch(&self, wire_context: &str, message: Canonical) -> Result<Watch, A2AError> {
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
        self.hub.watch(context, message).await.map_err(|error| {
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

    /// Soft-compact the conversation `wire_context` names on this wire,
    /// with no model call: run the ephemeral soft pass over its projection
    /// (see [`Hub::compact_soft`]). The soft twin of
    /// [`Wire::compact`].
    pub async fn compact_soft(
        &self,
        wire_context: &str,
    ) -> Result<tsukuyomi_core::SoftCompacted, CompactError> {
        let context = self
            .context(wire_context)
            .map_err(|error| CompactError::Failed(error.to_string()))?;
        self.hub.compact_soft(context).await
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

    /// Flag the turn running in the conversation `wire_context` names on
    /// this wire to stop at its next boundary, synchronously, and answer
    /// whether a live turn was flagged. For a caller that learns the turn
    /// is unwanted from a drop (see [`Wire::cancel`] for the full cancel,
    /// which also clears a checkpointed run left waiting).
    pub fn flag_cancel(&self, wire_context: &str) -> bool {
        match self.context(wire_context) {
            Ok(context) => self.hub.flag_cancel(&context),
            Err(_) => false,
        }
    }

    /// The newest stored arrival id of each conversation on this wire, as
    /// `(conversation, message_id)` pairs, asked through the hub: where a
    /// reconnecting platform resumes from. Scoped to this wire's namespace,
    /// so a platform can only ever resume its own conversations. Empty when
    /// nothing is stored yet (a first run) or no store stands behind the
    /// hub.
    pub async fn newest_arrivals(&self) -> Vec<(String, String)> {
        self.hub
            .newest_arrivals(&format!("{}:", self.namespace))
            .await
    }

    /// A send's SDK message as the canonical internal message, checked: what
    /// `message/send` and `message/stream` both start from. The conversion is
    /// field-by-field (`role`, `parts`, ids, extension metadata); everything
    /// else about the SDK message is dropped, as before. A `taskId` is
    /// carried through, beside the wire context: which door it opens
    /// (steering, in [`Wire::answer`]; refused, in [`Wire::stream`]) is the
    /// caller's to decide, not the conversion's.
    fn canonical(&self, message: Message) -> Result<(String, Canonical, Option<String>), A2AError> {
        if message.role != Role::User {
            return Err(A2AError::invalid_params(
                "a message sent to the agent has role ROLE_USER",
            ));
        }
        let task_id = message.task_id.clone();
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
        let mut canonical = Canonical {
            role: crate::channels::Role::User,
            parts: parts(&message)?,
            // Namespaced like the context, so it is an address: the agent can answer or react
            // to it, and two wires' ids never collide.
            message_id: Some(format!("{}:{}", self.namespace, message.message_id)),
            context_id: Some(self.context(&wire_context)?),
            task_id: task_id.clone(),
            reference_task_ids: message.reference_task_ids.clone().unwrap_or_default(),
            metadata: Default::default(),
            extensions: message.extensions.clone().unwrap_or_default(),
            offered: Vec::new(),
            tool_answers: Vec::new(),
            withheld: Vec::new(),
            history: Vec::new(),
        };
        if canonical.text().trim().is_empty() {
            return Err(A2AError::invalid_params("the message says nothing"));
        }
        // Only a wire the process built for its own messenger may say who a
        // message is from, or that it was merely overheard; to anyone else's,
        // a caller-written `from` is not an identity and every message is
        // meant for the bot.
        if self.trusted
            && let Some(metadata) = &message.metadata
        {
            if let Some(from) = metadata.get(FROM).and_then(serde_json::Value::as_str) {
                canonical = canonical.by(from.to_string());
            }
            if metadata.get(ADDRESSED).and_then(serde_json::Value::as_bool) == Some(false) {
                canonical = canonical.overheard();
            }
        }
        Ok((wire_context, canonical, task_id))
    }

    /// One `message/stream`: the same turn, watched, framed the way A2A lets a stream carry
    /// more than one event — see [`framed`].
    async fn stream(
        &self,
        request: SendMessageRequest,
    ) -> Result<BoxStream<'static, Result<StreamResponse, A2AError>>, A2AError> {
        output_modes(&request)?;
        let asked = request.message.clone();
        let (wire_context, canonical, task_id) = self.canonical(request.message)?;
        if let Some(task) = &task_id {
            // Steering is `message/send`-only: a stream cannot hand a
            // message to a task already working and then watch it answer
            // in the same breath. Follow the task instead.
            return Err(A2AError::unsupported_operation(format!(
                "steering task {task} is message/send only; follow it with tasks/get or tasks/subscribe, or the parent's task wait, for its end"
            )));
        }
        let watch = self.watch(&wire_context, canonical).await?;
        Ok(framed(watch, wire_context, asked))
    }

    /// One `message/send`: without a `taskId`, the message becomes an arrival in its
    /// context and the turn that consumes it is the answer, a `Message`. With one, it
    /// steers that running task — the task's own conversation is the destination, so a
    /// `contextId` on the same message names nothing and reroutes nothing — and the
    /// answer is the task itself, re-read after the steer lands.
    async fn answer(&self, request: SendMessageRequest) -> Result<SendMessageResponse, A2AError> {
        output_modes(&request)?;
        let (wire_context, canonical, task_id) = self.canonical(request.message)?;
        if let Some(id) = &task_id {
            let Some(tasks) = &self.tasks else {
                return Err(A2AError::task_not_found(id));
            };
            let row = tasks
                .task_row(id)
                .await
                .map_err(|error| A2AError::internal(error.to_string()))?
                .ok_or_else(|| A2AError::task_not_found(id))?;
            if task_state(&row.state).is_terminal() {
                // As `subscribe_to_task` refuses a terminal task: a message
                // sent to a finished task gets no continuation, and no
                // silent one either — steering it would start an orphan
                // turn in its conversation.
                return Err(A2AError::unsupported_operation(format!(
                    "task {id} has ended ({}): a message cannot continue it; start a new task",
                    row.state
                )));
            }
            tasks
                .steer(id, canonical)
                .await
                .map_err(|error| A2AError::unsupported_operation(error.to_string()))?;
            let row = tasks
                .task_row(id)
                .await
                .map_err(|error| A2AError::internal(error.to_string()))?
                .ok_or_else(|| A2AError::task_not_found(id))?;
            let bucket = tasks.bucket_artifacts(&row).await;
            return Ok(SendMessageResponse::Task(render_task(
                &row, None, true, bucket,
            )));
        }
        let answer = self.run_turn(&wire_context, canonical).await?;
        Ok(SendMessageResponse::Message(reply(&answer, wire_context)))
    }

    /// Hand a canonical message built in-process (a chat platform's) to the
    /// context `wire_context` names on this wire, and answer it with the
    /// turn's `Message`: the door `answer` uses after the SDK conversion,
    /// without the conversion. The message brings its context and id from
    /// here: the context is this wire's namespacing of `wire_context`, and an
    /// id it brings is namespaced likewise (one it lacks is minted), so two
    /// wires' ids never collide.
    pub async fn deliver(
        &self,
        wire_context: &str,
        message: Canonical,
    ) -> Result<Message, A2AError> {
        let answer = self.hand_over(wire_context, message).await?;
        Ok(reply(&answer, wire_context.to_string()))
    }

    /// [`Wire::deliver`] without the SDK rendering: the turn's canonical
    /// [`Answer`], parts and all. For a chat platform in this process that
    /// renders answers itself (Discord, attaching the answer's file parts);
    /// the A2A `Message` a `deliver` answers with cannot carry inline file
    /// bytes to it, so it would lose them on the way.
    pub(crate) async fn deliver_answered(
        &self,
        wire_context: &str,
        message: Canonical,
    ) -> Result<Arc<Answer>, A2AError> {
        Ok(Arc::new(self.hand_over(wire_context, message).await?))
    }

    /// The checks and namespacing both deliveries share, and the turn.
    async fn hand_over(
        &self,
        wire_context: &str,
        mut message: Canonical,
    ) -> Result<Answer, A2AError> {
        if message.role != crate::channels::Role::User {
            return Err(A2AError::invalid_params(
                "a message sent to the agent has role ROLE_USER",
            ));
        }
        if let Some(task) = &message.task_id {
            // In-process chat deliveries never continue a task: steering
            // is the wire's `message/send` door (`answer`, above), and a
            // chat platform handing over here carries no task to steer.
            return Err(A2AError::task_not_found(task));
        }
        if message.text().trim().is_empty() {
            return Err(A2AError::invalid_params("the message says nothing"));
        }
        message.context_id = Some(self.context(wire_context)?);
        // Namespaced like the context, as a converted send's id is: the
        // platform's own id (`#1/2` on Discord) becomes the address the
        // agent answers (`discord:#1/2`), and two wires' ids never collide.
        message.message_id = Some(match message.message_id.take() {
            Some(id) => format!("{}:{}", self.namespace, id),
            None => format!("{}:{}", self.namespace, crate::id()),
        });
        let answer = self.run_turn(wire_context, message).await?;
        Ok(answer)
    }

    /// The turn consuming `message` in `wire_context`, publish-first on a bus
    /// wire as [`Wire::answer`] always was, a direct ask without one.
    async fn run_turn(&self, wire_context: &str, message: Canonical) -> Result<Answer, A2AError> {
        let context = self.context(wire_context)?;
        if self.bus.is_some() {
            // Publish-first on a bus wire: the arrival goes on the stream,
            // the consumer records it and is the sole hand-over to the hub,
            // and this send follows that id — the answer it waits on is the
            // turn the consumer's hand-over woke, with no second arrival
            // enqueued. The consumer records and settles this one; the wire
            // must not also record it, or a settled row would be reset to
            // `received` behind the consumer's back.
            let id = message.message_id.clone().unwrap_or_default();
            let slot = self
                .hub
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
            self.publish(&context, &message).await?;
            let answer = slot
                .await
                .map_err(|_| {
                    tracing::error!(%context, "a context's task ended before it answered");
                    A2AError::internal("the context ended before it answered")
                })?
                .map_err(|reason| A2AError::internal(reason.to_string()))?;
            return Ok((*answer).clone());
        }
        // No bus (the `db_poll` backend, or one that would not connect):
        // the direct wire records the ingress row in-process, mirroring
        // the bus consumer — record before dispatch, settle after the
        // outcome is known. That row is the cursor a reconnecting platform
        // backfills from, so without it a restart would backfill nothing
        // however much the judge processed before it went down. A
        // recording failure refuses the send before dispatch, loudly like
        // a publish failure; the cursor has not advanced, so the platform
        // redelivers this message on its next reconnect. With no store
        // behind the hub nothing is recorded (`None`) and nothing is
        // settled — the ask is exactly what it always was.
        let recorded = match self.hub.record_arrival(&context, &message).await {
            Ok(recorded) => recorded,
            Err(error) => {
                tracing::error!(%error, context = %context, "an arrival was not recorded; it is refused rather than dispatched unrecorded");
                return Err(A2AError::internal("the arrival could not be recorded"));
            }
        };
        let result = async {
            let slot = self
                .hub
                .ask(context.clone(), message)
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
            Ok::<Answer, A2AError>((*answer).clone())
        }
        .await;
        // Settle after the outcome, never instead of it: an answer already
        // obtained stands even if settling it fails (logged), and a failed
        // row stays behind the backfill cursor for a restart to retry.
        if let Some(key) = &recorded {
            let state = if result.is_ok() { "settled" } else { "failed" };
            if let Err(error) = self.hub.settle_arrival(key, state).await {
                tracing::warn!(%error, context = %context, "a recorded arrival could not be settled; its outcome stands");
            }
        }
        result
    }
}

/// An SDK message's parts as canonical parts: text verbatim, data as data,
/// a file — raw bytes or a URL, with its filename and media type — as a
/// canonical file part. Nothing is dropped silently: an image file reaches
/// the model as image content at turn start (`crate::agent`), any other
/// file as the `[file: …]` line naming it, exactly as a platform's own
/// attachments travelling straight to [`Wire::deliver`] do — and raw bytes
/// past [`MAX_INLINE_FILE_BYTES`](crate::channels::MAX_INLINE_FILE_BYTES)
/// are refused by name, the one bound this ingress imposes.
fn parts(message: &Message) -> Result<Vec<crate::channels::Part>, A2AError> {
    let mut converted = Vec::with_capacity(message.parts.len());
    for part in &message.parts {
        let content = match &part.content {
            PartContent::Text(text) => crate::channels::PartContent::Text(text.clone()),
            PartContent::Data(value) => crate::channels::PartContent::Data(value.clone()),
            PartContent::Raw(bytes) => {
                if bytes.len() > crate::channels::MAX_INLINE_FILE_BYTES {
                    return Err(A2AError::invalid_params(format!(
                        "a file part is {} bytes, over the {}-byte inline limit",
                        bytes.len(),
                        crate::channels::MAX_INLINE_FILE_BYTES
                    )));
                }
                crate::channels::PartContent::File(crate::channels::FilePart {
                    name: part.filename.clone(),
                    mime_type: part.media_type.clone(),
                    source: crate::channels::FileSource::Bytes(bytes.clone()),
                })
            }
            PartContent::Url(url) => {
                crate::channels::PartContent::File(crate::channels::FilePart {
                    name: part.filename.clone(),
                    mime_type: part.media_type.clone(),
                    source: crate::channels::FileSource::Uri(url.clone()),
                })
            }
        };
        converted.push(crate::channels::Part {
            content,
            metadata: part.metadata.clone().unwrap_or_default(),
        });
    }
    Ok(converted)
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
fn render(event: &TurnEvent, task_id: &str, context_id: &str) -> Result<StreamResponse, A2AError> {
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
                    ("tool".to_string(), serde_json::Value::String(kind.name())),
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

/// The largest bucket artifact inlined into a task's returns, in bytes:
/// 256 KiB of bytes is about 350 KiB of base64 on the wire, which a polling
/// or webhook client can reasonably be handed whole. Above it (or when the
/// bytes cannot be read back) the artifact still renders — its name and
/// metadata ride along — but without its bytes, and its metadata says so.
/// There are no presigned URLs to point at instead: the bucket has no
/// publishing surface (see `tsukuyomi_store::artifacts`).
pub(crate) const INLINE_ARTIFACT_BYTES: usize = 256 * 1024;

/// One bucket artifact as an A2A `Artifact`: the row is its name, description
/// (its `about`) and metadata; `bytes`, when the store could read them back
/// hash-verified and they fit [`INLINE_ARTIFACT_BYTES`], become its one part —
/// JSON content as a data part, a text artifact's row text as a text part,
/// anything else as a file part (this SDK's `raw` part, base64 on the wire)
/// with the artifact's name and content type on it. Past the cap, or with no
/// bytes to read, the part is a text part saying the bytes are not included
/// and the metadata carries `bytesOmitted` with the reason — a caller is
/// never handed an empty part pretending to be the file.
pub(crate) fn bucket_artifact(
    row: &tsukuyomi_store::model::Artifact,
    bytes: Option<&[u8]>,
) -> Artifact {
    let artifact_id = row
        .id
        .as_ref()
        .map(record_id)
        .unwrap_or_else(|| "artifact:?".to_string());
    let content_type = row
        .content_type
        .clone()
        .unwrap_or_else(|| "application/octet-stream".to_string());
    let size = usize::try_from(row.size).unwrap_or(0);
    let inlined = bytes.is_some_and(|held| held.len() <= INLINE_ARTIFACT_BYTES)
        && size <= INLINE_ARTIFACT_BYTES;
    let mut omitted: Option<String> = None;
    let mut part = if inlined {
        let held = bytes.expect("inlined implies bytes");
        if is_json(&content_type)
            && let Ok(value) = serde_json::from_slice::<serde_json::Value>(held)
        {
            Part::data(value)
        } else if let Some(text) = &row.text {
            Part::text(text.clone())
        } else {
            Part::raw(held.to_vec())
        }
    } else {
        omitted = Some(if bytes.is_none() {
            "the artifact's bytes could not be read back".to_string()
        } else {
            format!("over the {INLINE_ARTIFACT_BYTES}-byte inline cap")
        });
        Part::text(format!(
            "{artifact_id} ({}, {size} bytes of {content_type}): not included",
            row.name.as_deref().unwrap_or("(no name)"),
        ))
    };
    if inlined {
        part = part.with_media_type(content_type.clone());
    }
    if let Some(name) = &row.name {
        part = part.with_filename(name.clone());
    }
    let mut metadata: HashMap<String, serde_json::Value> = HashMap::from([
        (
            "sha256".to_string(),
            serde_json::Value::String(row.sha256.clone()),
        ),
        ("size".to_string(), serde_json::json!(row.size)),
        (
            "contentType".to_string(),
            serde_json::Value::String(content_type),
        ),
        ("inline".to_string(), serde_json::Value::Bool(inlined)),
    ]);
    if let Some(source) = &row.source {
        metadata.insert(
            "source".to_string(),
            serde_json::Value::String(source.clone()),
        );
    }
    if let Some(by) = &row.by {
        metadata.insert("by".to_string(), serde_json::Value::String(by.clone()));
    }
    if let Some(reason) = omitted {
        metadata.insert(
            "bytesOmitted".to_string(),
            serde_json::Value::String(reason),
        );
    }
    Artifact {
        artifact_id,
        name: row.name.clone(),
        description: row.about.clone(),
        parts: vec![part],
        metadata: Some(metadata),
        extensions: None,
    }
}

/// Whether a content type names JSON: `application/json`, a `+json` suffix,
/// parameters (`; charset=…`) aside.
fn is_json(content_type: &str) -> bool {
    let bare = content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    bare == "application/json" || bare.ends_with("+json")
}

/// A record id as the string ids spell it (`artifact:<key>`): the typed
/// `RecordId` has no `Display`, and artifact ids have string keys.
fn record_id(id: &surrealdb::types::RecordId) -> String {
    match &id.key {
        surrealdb::types::RecordIdKey::String(key) => format!("{}:{key}", id.table),
        other => format!("{}:{other:?}", id.table),
    }
}

/// One task row as an A2A `Task`: state projected, its artifacts — the bucket
/// artifacts its conversation carried (`bucket`, fetched by the caller, which
/// is why this stays synchronous), or, when none link, the answer (when it has
/// one) as the single synthetic `<id>:result` artifact — the native shape in
/// `docs/a2a-native.md`, over the same rows the `task` tool drives.
///
/// `history_length` follows spec §3.2.4 (`0` omits history, `n` keeps the
/// most recent `n`; validated by the caller); `include_artifacts` follows
/// §3.1.4 (`false` omits the field entirely, `bucket` then unread). A failed
/// task carries its reason as the status message, as a failed stream's final
/// status does.
fn render_task(
    task: &tsukuyomi_store::Task,
    history_length: Option<i32>,
    include_artifacts: bool,
    bucket: Vec<Artifact>,
) -> Task {
    let state = task_state(&task.state);
    let artifacts = include_artifacts.then(|| {
        if !bucket.is_empty() {
            bucket
        } else {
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
        }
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
                metadata.insert("referenceTaskIds".to_string(), serde_json::json!([parent]));
                message.metadata = Some(metadata);
            }
            message
        }]),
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
        self.answer(request).await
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
        let bucket = tasks.bucket_artifacts(&task).await;
        Ok(render_task(&task, request.history_length, true, bucket))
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
                )));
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
                request
                    .context_id
                    .as_deref()
                    .is_none_or(|context| row.context == context)
                    && request
                        .status
                        .as_ref()
                        .is_none_or(|status| task_state(&row.state) == *status)
            })
            .collect();
        rows.reverse();
        let total = rows.len();
        let include_artifacts = request.include_artifacts.unwrap_or(false);
        let mut page: Vec<Task> = Vec::new();
        for row in rows.into_iter().skip(offset).take(page_size as usize) {
            // Bucket artifacts are fetched only when the caller asked for
            // artifacts at all (§3.1.4): listing without them reads no bytes.
            let bucket = if include_artifacts {
                tasks.bucket_artifacts(&row).await
            } else {
                Vec::new()
            };
            page.push(render_task(
                &row,
                request.history_length,
                include_artifacts,
                bucket,
            ));
        }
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
        let bucket = tasks.bucket_artifacts(&task).await;
        Ok(render_task(&task, None, true, bucket))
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
        let bucket = tasks.bucket_artifacts(&task).await;
        let task = render_task(&task, None, true, bucket);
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
            return Err(A2AError::invalid_params("authentication needs a scheme"));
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

    /// A file on the wire becomes a canonical file part — bytes or URL, with
    /// its name and type — so an image reaches the turn as image content
    /// exactly as a platform's own attachment does. Raw bytes past the
    /// inline bound are refused by name, never silently dropped.
    #[test]
    fn a_wire_file_part_becomes_a_canonical_file_part() {
        let message = Message::new(
            Role::User,
            vec![
                Part::text("look"),
                Part::raw(b"hi".to_vec())
                    .with_filename("x.png")
                    .with_media_type("image/png"),
                Part::url("https://example.invalid/y.gif")
                    .with_filename("y.gif")
                    .with_media_type("image/gif"),
            ],
        );
        let converted = parts(&message).expect("files are converted, not refused");
        assert_eq!(converted.len(), 3);
        assert_eq!(
            converted[0].content,
            crate::channels::PartContent::Text("look".into())
        );
        assert_eq!(
            converted[1].content,
            crate::channels::PartContent::File(crate::channels::FilePart {
                name: Some("x.png".into()),
                mime_type: Some("image/png".into()),
                source: crate::channels::FileSource::Bytes(b"hi".to_vec()),
            })
        );
        assert_eq!(
            converted[2].content,
            crate::channels::PartContent::File(crate::channels::FilePart {
                name: Some("y.gif".into()),
                mime_type: Some("image/gif".into()),
                source: crate::channels::FileSource::Uri("https://example.invalid/y.gif".into()),
            })
        );
        let oversize = Message::new(
            Role::User,
            vec![Part::raw(vec![
                0u8;
                crate::channels::MAX_INLINE_FILE_BYTES + 1
            ])],
        );
        let refused = parts(&oversize).expect_err("over-cap raw bytes are refused");
        assert!(refused.to_string().contains("over the"), "{refused}");
    }

    /// The wire contract a polling client reads: `historyLength: 0` omits
    /// history (§3.2.4), artifacts are omitted unless asked for (§3.1.4),
    /// and a failed task's reason rides its status message.
    #[test]
    fn a_rendered_task_honours_history_length_and_include_artifacts() {
        let task = row("failed");
        let bare = render_task(&task, Some(0), false, Vec::new());
        assert!(bare.history.is_none());
        assert!(bare.artifacts.is_none());
        let message = bare.status.message.expect("the failure reason");
        assert_eq!(message.task_id.as_deref(), Some("child:1"));

        let full = render_task(&task, None, true, Vec::new());
        assert_eq!(full.history.expect("history").len(), 1);
        assert_eq!(full.artifacts.expect("artifacts").len(), 1);
    }

    /// The one critical contract of bucket artifacts on the wire: a file put
    /// during a task's turn and linked to its conversation's latest entry is
    /// what `tasks/get` renders — as a text part from the row's text — instead
    /// of the synthetic result artifact, and `includeArtifacts: false` still
    /// omits the field (§3.1.4). In-memory only: the embedded engine carries
    /// the shipped schema, bucket redefined on its memory backend, as the
    /// store's own artifact test does.
    // The embedded engine's schema sync recurses deeper than a test thread's
    // default stack; run the body on a thread with room for it.
    #[test]
    fn a_linked_bucket_artifact_is_what_the_wire_renders() {
        std::thread::Builder::new()
            .stack_size(64 << 20)
            .spawn(|| {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("a runtime");
                runtime.block_on(a_linked_bucket_artifact_is_what_the_wire_renders_async());
            })
            .expect("spawn the test thread")
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
    }

    async fn a_linked_bucket_artifact_is_what_the_wire_renders_async() {
        use surrealdb::types::RecordId;
        use tsukuyomi_store::{Artifacts, Put};

        let db = surrealdb::engine::any::connect("memory")
            .await
            .expect("an in-memory database");
        db.use_ns("tsukuyomi")
            .use_db("kaguya")
            .await
            .expect("selecting the test database");
        crate::schema::bootstrap(&db, "kaguya")
            .await
            .expect("a database");
        // As in tests/artifacts.rs: an embedded engine has no global
        // bucket, so sync with the memory backend substituted (0029).
        crate::schema::sync_memory_bucket(&db)
            .await
            .expect("applying the schema");
        let artifacts = Artifacts::new(db.clone());

        // The task's conversation, with its brief as the first entry: what a
        // put during the task's first turn finds as the latest entry.
        let key = "discord:#x/01TEST";
        let mut made = db
            .query(
                "(CREATE ONLY type::record('conversation', rand::ulid()) SET key = $key RETURN VALUE id);",
            )
            .bind(("key", key.to_string()))
            .await
            .expect("the conversation");
        let conversation: Vec<RecordId> = made.take(0).expect("the conversation row");
        let conversation = conversation.into_iter().next().expect("a conversation id");
        let mut made = db
            .query(
                "CREATE ONLY type::record('entry', rand::ulid()) CONTENT { conversation: $c, seq: 0, role: 'user', text: $t } RETURN VALUE id;",
            )
            .bind(("c", conversation))
            .bind(("t", "the brief".to_string()))
            .await
            .expect("the brief entry");
        let entries: Vec<RecordId> = made.take(0).expect("the entry row");
        let entry = entries.into_iter().next().expect("an entry id");

        // Put, then link — twice, because a retried put after a crash links again.
        let kept = artifacts
            .put(Put {
                bytes: b"hello artifact",
                name: Some("notes.txt"),
                about: Some("the findings"),
                source: Some(key),
                by: Some("bot"),
                ..Default::default()
            })
            .await
            .expect("kept");
        let artifact_record = kept.artifact.id.clone().expect("a kept artifact has an id");
        let latest = artifacts
            .latest_entry(key)
            .await
            .expect("the latest entry")
            .expect("the brief is there");
        assert_eq!(latest, entry);
        artifacts
            .link(entry.clone(), artifact_record.clone())
            .await
            .expect("linked");
        artifacts
            .link(entry.clone(), artifact_record)
            .await
            .expect("linked again, idempotently");

        let carried = artifacts
            .for_conversation(key)
            .await
            .expect("the conversation's artifacts");
        assert_eq!(carried.len(), 1, "one artifact, linked once");
        let got = artifacts
            .get(&record_id(carried[0].id.as_ref().expect("an id"))["artifact:".len()..])
            .await
            .expect("readable")
            .expect("there");
        assert_eq!(got.bytes, b"hello artifact", "hash-verified by the store");

        // Rendered: the bucket artifact, as a text part from the row's text.
        let rendered = bucket_artifact(&carried[0], Some(&got.bytes));
        let task = row("done");
        let with_bucket = render_task(&task, None, true, vec![rendered.clone()]);
        let artifacts = with_bucket.artifacts.expect("artifacts when asked for");
        assert_eq!(artifacts.len(), 1);
        assert_eq!(artifacts[0].artifact_id, rendered.artifact_id);
        assert_eq!(artifacts[0].name.as_deref(), Some("notes.txt"));
        match &artifacts[0].parts[0].content {
            PartContent::Text(text) => assert_eq!(text, "hello artifact"),
            other => panic!("a text artifact renders as a text part, got {other:?}"),
        }
        // No bucket artifacts link: the synthetic result artifact as before.
        let synthetic = render_task(&task, None, true, Vec::new());
        let artifacts = synthetic.artifacts.expect("artifacts when asked for");
        assert_eq!(artifacts[0].artifact_id, "child:1:result");
        // includeArtifacts=false omits the field entirely, bucket or not (§3.1.4).
        let omitted = render_task(&task, None, false, vec![rendered]);
        assert!(omitted.artifacts.is_none());
    }

    /// What a no-bus send did to the hub's ingress door, in order: the
    /// record-before-dispatch discipline a reconnecting platform's
    /// backfill cursor depends on (before this, a `db_poll` restart
    /// backfilled nothing, because no ingress row ever stood).
    struct RecordingInbox {
        log: Arc<std::sync::Mutex<Vec<String>>>,
        key: Option<serde_json::Value>,
        fail_turn: bool,
        fail_record: bool,
    }

    #[async_trait]
    impl Inbox for RecordingInbox {
        async fn ask(
            &self,
            _context: ContextId,
            _message: Canonical,
        ) -> Result<tokio::sync::oneshot::Receiver<crate::channels::Reply>, crate::channels::Error>
        {
            self.log.lock().unwrap().push("ask".into());
            let (tx, rx) = tokio::sync::oneshot::channel();
            let reply = if self.fail_turn {
                Err(Arc::<str>::from("the turn failed"))
            } else {
                Ok(Arc::new(Answer::new("a1", "the answer")))
            };
            let _ = tx.send(reply);
            Ok(rx)
        }

        async fn watch(
            &self,
            _context: ContextId,
            _message: Canonical,
        ) -> Result<Watch, crate::channels::Error> {
            Err(crate::channels::Error::Closed {
                context: "recording".into(),
            })
        }

        async fn follow(
            &self,
            _context: ContextId,
            _message_id: &str,
        ) -> Result<tokio::sync::oneshot::Receiver<crate::channels::Reply>, crate::channels::Error>
        {
            Err(crate::channels::Error::Closed {
                context: "recording".into(),
            })
        }

        async fn record_arrival(
            &self,
            _context: &ContextId,
            _message: &Canonical,
        ) -> tsukuyomi_core::Result<Option<serde_json::Value>> {
            self.log.lock().unwrap().push("record".into());
            if self.fail_record {
                return Err(tsukuyomi_core::Error::Tool("the store is down".into()));
            }
            Ok(self.key.clone())
        }

        async fn settle_arrival(
            &self,
            _key: &serde_json::Value,
            state: &str,
        ) -> tsukuyomi_core::Result<()> {
            self.log.lock().unwrap().push(format!("settle:{state}"));
            Ok(())
        }
    }

    fn recording_wire(
        key: Option<serde_json::Value>,
        fail_turn: bool,
        fail_record: bool,
    ) -> (Wire, Arc<std::sync::Mutex<Vec<String>>>) {
        let log = Arc::new(std::sync::Mutex::new(Vec::new()));
        let inbox = Arc::new(RecordingInbox {
            log: Arc::clone(&log),
            key,
            fail_turn,
            fail_record,
        });
        (Wire::trusted(inbox, "discord"), log)
    }

    /// The db_poll restart bug, pinned at the wire: without a bus, a send
    /// records its arrival before dispatch and settles it after the
    /// outcome (`settled` on an answer, `failed` on a turn error), so the
    /// store cursor a reconnect backfills from exists; with no store
    /// behind the hub nothing is settled; and a recording that fails
    /// refuses the send before anything is dispatched.
    #[tokio::test]
    async fn a_no_bus_send_records_before_dispatch_and_settles_after_its_outcome() {
        let key = serde_json::json!(["discord:#room", "discord:1"]);
        let send = || Canonical::say("hello").identified("1");

        let (wire, log) = recording_wire(Some(key.clone()), false, false);
        let answer = wire.deliver("#room", send()).await.expect("answered");
        match &answer.parts[0].content {
            PartContent::Text(text) => assert_eq!(text, "the answer"),
            other => panic!("the answer part: {other:?}"),
        }
        assert_eq!(
            *log.lock().unwrap(),
            ["record", "ask", "settle:settled"],
            "recorded before dispatch, settled after the answer"
        );

        let (wire, log) = recording_wire(Some(key.clone()), true, false);
        assert!(
            wire.deliver("#room", send()).await.is_err(),
            "a failed turn"
        );
        assert_eq!(
            *log.lock().unwrap(),
            ["record", "ask", "settle:failed"],
            "a turn error settles the row failed, behind the cursor"
        );

        let (wire, log) = recording_wire(None, false, false);
        wire.deliver("#room", send())
            .await
            .expect("answered with no store behind the hub");
        assert_eq!(
            *log.lock().unwrap(),
            ["record", "ask"],
            "no store: nothing recorded, nothing settled, the ask unchanged"
        );

        let (wire, log) = recording_wire(Some(key), false, true);
        assert!(
            wire.deliver("#room", send()).await.is_err(),
            "an arrival that cannot be recorded is refused"
        );
        assert_eq!(
            *log.lock().unwrap(),
            ["record"],
            "refused before dispatch: the hub was never asked"
        );
    }
}
